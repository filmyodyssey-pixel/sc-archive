import json
import os
import random
import time
import threading
import signal
import functools
import sys
import uuid
from email.utils import parsedate_to_datetime
from datetime import datetime, timedelta, timezone
from curl_cffi import requests as cffi_requests

# =====================================================
# CONFIG — driven by YAML env vars
# =====================================================
SHARD_ID = int(os.environ.get("SHARD_ID", "1"))
if not (1 <= SHARD_ID <= 8):
    raise SystemExit(
        f"Invalid SHARD_ID={SHARD_ID}. daily.py handles shards 1–8 only. "
        f"Use daily9.py for shard 9."
    )

MODE = os.environ.get("MODE", "daily").lower()
if MODE not in ("daily", "advance"):
    raise SystemExit(f"Invalid MODE={MODE}. Use 'daily' or 'advance'.")

CUTOFF_MINUTES = int(os.environ.get("CUTOFF_MINUTES", "210"))

API_TIMEOUT = 15
HARD_TIMEOUT = 20
MAX_ATTEMPTS_PER_VENUE = 4       # initial request + 3 retries
CONSECUTIVE_VENUE_FAILURE_LIMIT = 3
COOLDOWN_SECONDS = 50
BASE_DELAY = 1.0
MAX_DELAY = 2.0
RETRY_BACKOFF_MAX = 8.0

IST = timezone(timedelta(hours=5, minutes=30))

DATE_CODE = os.environ.get("DATE_CODE") or datetime.now(IST).strftime("%Y%m%d")
BASE_DIR  = os.environ.get("BASE_DIR")  or os.path.join("daily", "data", DATE_CODE)

try:
    TARGET_DATE = datetime.strptime(DATE_CODE, "%Y%m%d").replace(tzinfo=IST)
except Exception:
    TARGET_DATE = datetime.now(IST)

LOG_DIR = os.path.join(BASE_DIR, "logs")
os.makedirs(LOG_DIR, exist_ok=True)

DETAILED_FILE = f"{BASE_DIR}/detailed{SHARD_ID}.json"
SUMMARY_FILE  = f"{BASE_DIR}/movie_summary{SHARD_ID}.json"
LOG_FILE      = f"{LOG_DIR}/bms{SHARD_ID}.log"

VENUES_FILE   = f"venues{SHARD_ID}.json"
IDENTITY_DIR = os.path.join(BASE_DIR, "identity_registry", f"shard-{SHARD_ID}")
IDENTITIES_FILE = os.path.join(IDENTITY_DIR, "identities.json")

# =====================================================
# HEADER OPTIONS
#   XFF / X-Real-IP disabled — they don't change source IP,
#   and loopback/reserved values are a strong bot signal.
# =====================================================
USE_XFF       = False
USE_X_REAL_IP = False

EXTRA_HEADERS = {
    "Referer":         "https://in.bookmyshow.com/",
    "Origin":          "https://in.bookmyshow.com",
    "Accept":          "application/json, text/plain, */*",
    "Accept-Language": "en-IN,en;q=0.9",
}

# =====================================================
# LOGGING
# =====================================================
def log(msg):
    ts = datetime.now(IST).strftime("%H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line + "\n")

# =====================================================
# HARD TIMEOUT (main-thread only; no-op elsewhere)
# =====================================================
class TimeoutError(Exception):
    pass

class ShardAbort(Exception):
    """Shard is doomed (403 / Blocked HTML after full retries) — needs full restart."""
    pass

def _timeout_handler(signum, frame):
    raise TimeoutError("Hard timeout hit")

def hard_timeout(seconds):
    def deco(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            if not hasattr(signal, "SIGALRM") or \
               threading.current_thread() is not threading.main_thread():
                return fn(*args, **kwargs)
            signal.signal(signal.SIGALRM, _timeout_handler)
            signal.alarm(seconds)
            try:
                return fn(*args, **kwargs)
            finally:
                signal.alarm(0)
        return wrapper
    return deco

# =====================================================
# SESSION / IDENTITY AUDIT REGISTRY
# A registry entry is an audit label for this process-local HTTP session.
# Cookies and other session secrets are deliberately never persisted.
# No synthetic client IPs or identity switching are used.
# =====================================================
thread_local = threading.local()
_registry_lock = threading.Lock()

class Identity:
    def __init__(self):
        self.session = cffi_requests.Session(impersonate="safari")
        self.identity_id = f"S{SHARD_ID}-{uuid.uuid4().hex[:10]}"
        self.created_at = datetime.now(IST).isoformat(timespec="seconds")
        self.total_requests = 0
        self.total_successes = 0
        self.total_failures = 0
        self.venues_seen = set()
        self.successful_venues = set()
        self.failed_venues = set()
        self.last_used = None
        self.last_status = "created"
        self.last_error = None
        self.last_venue = None
        self._persist()
        log(f"Session started | identity_id={self.identity_id} | shard={SHARD_ID}")

    def headers(self):
        return dict(EXTRA_HEADERS)

    def record(self, venue_code, status, error=None, success=False):
        self.total_requests += 1
        self.last_used = datetime.now(IST).isoformat(timespec="seconds")
        self.last_status = str(status)
        self.last_error = str(error)[:240] if error else None
        self.last_venue = str(venue_code)
        self.venues_seen.add(str(venue_code))
        if success:
            self.total_successes += 1
            self.successful_venues.add(str(venue_code))
        else:
            self.total_failures += 1
            self.failed_venues.add(str(venue_code))
        self._persist()

    def _persist(self):
        with _registry_lock:
            os.makedirs(IDENTITY_DIR, exist_ok=True)
            try:
                with open(IDENTITIES_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if not isinstance(data, dict) or not isinstance(data.get("identities"), list):
                    data = {"identities": []}
            except (FileNotFoundError, json.JSONDecodeError):
                data = {"identities": []}

            success_rate = round(self.total_successes / self.total_requests * 100, 2) if self.total_requests else 0.0
            record = {
                "identity_id": self.identity_id,
                "found_by_shard": SHARD_ID,
                "created_at": self.created_at,
                "last_used": self.last_used,
                "last_venue": self.last_venue,
                "venues_used": len(self.venues_seen),
                "successful_venues": len(self.successful_venues),
                "failed_venues": len(self.failed_venues),
                "total_requests": self.total_requests,
                "total_successes": self.total_successes,
                "total_failures": self.total_failures,
                "success_rate": success_rate,
                "last_status": self.last_status,
                "last_error": self.last_error,
                "session_scope": "process-local; session secrets not persisted"
            }
            rows = data["identities"]
            for i, old in enumerate(rows):
                if old.get("identity_id") == self.identity_id:
                    rows[i] = record
                    break
            else:
                rows.append(record)

            tmp = IDENTITIES_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            os.replace(tmp, IDENTITIES_FILE)


def get_identity():
    if not hasattr(thread_local, "identity"):
        thread_local.identity = Identity()
    return thread_local.identity

# =====================================================
# FETCH API + SERIAL RETRY CONTROL
# Retries for transient failures stay on the same session and finish before
# the next venue begins. Access-denied / rate-limit responses are not bypassed.
# =====================================================
@hard_timeout(HARD_TIMEOUT)
def fetch_api_raw(venue_code):
    ident = get_identity()
    url = (
        "https://in.bookmyshow.com/api/v2/mobile/showtimes/byvenue"
        f"?venueCode={venue_code}&dateCode={DATE_CODE}"
    )
    try:
        r = ident.session.get(
            url, timeout=API_TIMEOUT, impersonate="safari",
            headers=ident.headers()
        )
    except Exception as e:
        ident.record(venue_code, "network_error", f"{type(e).__name__}: {e}")
        raise RuntimeError(f"Request error: {type(e).__name__}") from e

    if r.status_code == 403:
        ident.record(venue_code, 403, "Access denied")
        raise ShardAbort(f"HTTP 403 for venue {venue_code}; stopping rather than switching identities")
    if r.status_code == 429:
        retry_after = r.headers.get("Retry-After")
        ident.record(venue_code, 429, f"Rate limited; Retry-After={retry_after}")
        raise RateLimitError(retry_after)
    if r.status_code >= 500:
        ident.record(venue_code, r.status_code, "Server error")
        raise TransientFetchError(f"HTTP {r.status_code}")
    if r.status_code != 200:
        ident.record(venue_code, r.status_code, f"HTTP {r.status_code}")
        raise RuntimeError(f"HTTP {r.status_code}")

    text = r.text.strip()
    if not text.startswith("{"):
        ident.record(venue_code, "unexpected_content", "Response was not JSON")
        raise RuntimeError("Unexpected non-JSON response")
    try:
        payload = r.json()
    except Exception as e:
        ident.record(venue_code, "invalid_json", str(e))
        raise TransientFetchError("Invalid JSON response") from e

    ident.record(venue_code, 200, success=True)
    return payload


class TransientFetchError(RuntimeError):
    pass


class RateLimitError(RuntimeError):
    def __init__(self, retry_after=None):
        self.retry_after = retry_after
        super().__init__("HTTP 429 rate limited")


def retry_after_seconds(value):
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        try:
            dt = parsedate_to_datetime(value)
            return max(0.0, (dt - datetime.now(dt.tzinfo or IST)).total_seconds())
        except Exception:
            return None


def fetch_with_retry(venue_code):
    last_error = None
    for attempt in range(1, MAX_ATTEMPTS_PER_VENUE + 1):
        try:
            return fetch_api_raw(venue_code)
        except ShardAbort:
            raise
        except RateLimitError as e:
            wait = retry_after_seconds(e.retry_after)
            if wait is None:
                wait = 60.0
            log(f"⏸️ Rate limited for {venue_code}; respecting server wait of {wait:.1f}s")
            time.sleep(wait)
            raise
        except Exception as e:
            last_error = e
            if attempt >= MAX_ATTEMPTS_PER_VENUE:
                raise
            delay = min((2 ** (attempt - 1)) + random.uniform(0, 0.5), RETRY_BACKOFF_MAX)
            log(f"Retry {attempt}/{MAX_ATTEMPTS_PER_VENUE - 1} for {venue_code} in {delay:.1f}s")
            time.sleep(delay)
    raise last_error or RuntimeError("Fetch failed")

# =====================================================
# TIME HELPERS
# =====================================================
def minutes_left(show_time_str):
    try:
        now = datetime.now(IST)
        t = datetime.strptime(show_time_str, "%I:%M %p")
        t = t.replace(
            year=TARGET_DATE.year,
            month=TARGET_DATE.month,
            day=TARGET_DATE.day,
            tzinfo=IST,
        )
        return (t - now).total_seconds() / 60
    except Exception:
        return 9999

# =====================================================
# PARSER
# =====================================================
def parse_payload(data):
    out = []
    sd = data.get("ShowDetails", [])
    if not sd:
        return out

    venue       = sd[0].get("Venues", {})
    venue_name  = venue.get("VenueName", "")
    venue_add   = venue.get("VenueAdd", "")
    chain       = venue.get("VenueCompName", "Unknown")

    for ev in sd[0].get("Event", []):
        title = ev.get("EventTitle", "Unknown")
        for ch in ev.get("ChildEvents", []):
            dim  = ch.get("EventDimension", "").strip()
            lang = ch.get("EventLanguage", "").strip()
            suffix = " | ".join(x for x in (dim, lang) if x)
            movie = f"{title} [{suffix}]" if suffix else title

            for sh in ch.get("ShowTimes", []):
                if sh.get("ShowDateCode") != DATE_CODE:
                    continue
                total = sold = avail = gross = 0
                for cat in sh.get("Categories", []):
                    seats = int(cat.get("MaxSeats", 0))
                    free  = int(cat.get("SeatsAvail", 0))
                    price = float(cat.get("CurPrice", 0))
                    total += seats
                    avail += free
                    sold  += seats - free
                    gross += (seats - free) * price

                out.append({
                    "movie":      movie,
                    "venue":      venue_name,
                    "address":    venue_add,
                    "chain":      chain,
                    "time":       sh.get("ShowTime", ""),
                    "audi":       sh.get("Attributes", "") or "",
                    "session_id": str(sh.get("SessionId", "")),
                    "totalSeats": total,
                    "available":  avail,
                    "sold":       sold,
                    "gross":      round(gross, 2)
                })
    return out

# =====================================================
# STABLE SHOW KEY
# =====================================================
def show_key(r):
    return (r["venue"], r["time"], r["session_id"], r["audi"])

# =====================================================
# MAIN
# =====================================================
if __name__ == "__main__":
    log("🚀 BMS DAILY TRACKER STARTED (curl_cffi + Safari impersonation)")
    log(f"   SHARD_ID                = {SHARD_ID}")
    log(f"   MODE                    = {MODE}")
    log(f"   DATE_CODE               = {DATE_CODE}")
    log(f"   BASE_DIR                = {BASE_DIR}")
    log(f"   CUTOFF_MINUTES          = {CUTOFF_MINUTES}")
    log(f"   VENUES_FILE             = {VENUES_FILE}")
    log(f"   MAX_ATTEMPTS/VENUE      = {MAX_ATTEMPTS_PER_VENUE}")
    log(f"   IDENTITY_REGISTRY       = {IDENTITIES_FILE}")
    log(f"   CONSECUTIVE_FAILURES    = {CONSECUTIVE_VENUE_FAILURE_LIMIT}")

    with open(VENUES_FILE, "r", encoding="utf-8") as f:
        venues = json.load(f)

    fetched       = []
    failed        = []
    failure_count = 0

    for i, vcode in enumerate(venues, 1):
        log(f"[{i}/{len(venues)}] {vcode}")

        delay = min(BASE_DELAY + failure_count * 0.2, MAX_DELAY)
        time.sleep(random.uniform(delay, delay + 0.3))

        try:
            raw = fetch_with_retry(vcode)
            for r in parse_payload(raw):
                mins = minutes_left(r["time"])
                if mins <= CUTOFF_MINUTES:
                    r["minsLeft"] = round(mins, 1)
                    r["city"]     = venues[vcode].get("City", "Unknown")
                    r["state"]    = venues[vcode].get("State", "Unknown")
                    r["source"]   = "BMS"
                    r["date"]     = DATE_CODE
                    fetched.append(r)
            failure_count = 0

        except ShardAbort as e:
            log(f"💀 SHARD ABORT: {e}")
            log(f"💀 Shard {SHARD_ID} is doomed — exiting with code 42 "
                f"so the workflow can restart this shard from scratch.")
            sys.exit(42)

        except Exception as e:
            failed.append(vcode)
            failure_count += 1
            log(f"❌ {vcode} failed | {type(e).__name__} | {str(e)[:160]}")
            if failure_count >= CONSECUTIVE_VENUE_FAILURE_LIMIT:
                log(f"⛔ {failure_count} consecutive venue failures; pausing {COOLDOWN_SECONDS}s")
                time.sleep(COOLDOWN_SECONDS)
                failure_count = 0

    if failed:
        log(f"⚠️ FINAL FAILED VENUES: {len(failed)}")
        log(f"FAILED LIST: {failed}")

    # =====================================================
    # FINAL DETAILED
    # =====================================================
    if MODE == "advance":
        detailed = fetched
        log(f"🆕 FRESH WRITE (advance) | Shows={len(detailed)}")
    else:
        if os.path.exists(DETAILED_FILE):
            with open(DETAILED_FILE, "r", encoding="utf-8") as f:
                old_rows = json.load(f)
        else:
            old_rows = []

        old_map = {show_key(r): r for r in old_rows}
        new_map = {}

        for r in fetched:
            key = show_key(r)
            if key in old_map:
                old_map[key].update({
                    "totalSeats": r["totalSeats"],
                    "available":  r["available"],
                    "sold":       r["sold"],
                    "gross":      r["gross"],
                    "minsLeft":   r.get("minsLeft")
                })
                new_map[key] = old_map[key]
            else:
                new_map[key] = r

        for key, r in old_map.items():
            if key not in new_map:
                new_map[key] = r

        detailed = list(new_map.values())
        log(f"🔀 MERGED (daily) | old={len(old_rows)} fresh={len(fetched)} "
            f"final={len(detailed)}")

    # =====================================================
    # SUMMARY
    # =====================================================
    summary = {}
    for r in detailed:
        movie = r["movie"]
        city  = r["city"]
        venue = r["venue"]
        total = r["totalSeats"]
        sold  = r["sold"]
        gross = r["gross"]
        occ   = (sold / total * 100) if total else 0

        if movie not in summary:
            summary[movie] = {
                "shows": 0, "gross": 0.0, "sold": 0, "totalSeats": 0,
                "venues": set(), "cities": set(),
                "fastfilling": 0, "housefull": 0
            }
        m = summary[movie]
        m["shows"]      += 1
        m["gross"]      += gross
        m["sold"]       += sold
        m["totalSeats"] += total
        m["venues"].add(venue)
        m["cities"].add(city)
        if occ >= 98:
            m["housefull"]   += 1
        elif occ >= 50:
            m["fastfilling"] += 1

    final_summary = {
        movie: {
            "shows":       m["shows"],
            "gross":       round(m["gross"], 2),
            "sold":        m["sold"],
            "totalSeats":  m["totalSeats"],
            "venues":      len(m["venues"]),
            "cities":      len(m["cities"]),
            "fastfilling": m["fastfilling"],
            "housefull":   m["housefull"],
            "occupancy":   round((m["sold"] / m["totalSeats"]) * 100, 2)
                           if m["totalSeats"] else 0.0
        }
        for movie, m in summary.items()
    }

    # =====================================================
    # SAVE
    # =====================================================
    with open(DETAILED_FILE, "w", encoding="utf-8") as f:
        json.dump(detailed, f, indent=2, ensure_ascii=False)
    with open(SUMMARY_FILE, "w", encoding="utf-8") as f:
        json.dump(final_summary, f, indent=2, ensure_ascii=False)

    log(f"✅ DONE | Shows={len(detailed)} | Movies={len(final_summary)}")
        
