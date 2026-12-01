import json
import os
import random
import time
import threading
import signal
import functools
import sys
from datetime import datetime, timedelta, timezone
from curl_cffi import requests as cffi_requests

# =====================================================
# CONFIG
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

API_TIMEOUT             = 15
HARD_TIMEOUT            = 20
MAX_ATTEMPTS_PER_VENUE  = 5
IDENTITY_ROTATE_EVERY   = 600
FAILURE_THRESHOLD       = 5

# FIX: streak is counted on ATTEMPT-level failures (initial + retries),
# across all venues. Any SUCCESS resets the streak. Rotation only fires
# when the streak hits this threshold — and only BETWEEN attempts,
# never mid-request.
FAILURE_ROTATE_THRESHOLD = 3

COOLDOWN_SECONDS        = 50
BASE_DELAY              = 1.0
MAX_DELAY               = 2.0
RETRY_BACKOFF_MAX       = 4.0
ROTATE_PAUSE_MIN        = 1.5
ROTATE_PAUSE_MAX        = 3.0

# FIX: doom is only declared after this many DISTINCT venues each fully
# exhaust their retries with a confirmed 403/block.
DOOM_VENUE_THRESHOLD    = 2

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
PROGRESS_FILE = f"{BASE_DIR}/progress{SHARD_ID}.json"

VENUES_FILE   = f"venues{SHARD_ID}.json"

# =====================================================
# HEADER OPTIONS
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
# HARD TIMEOUT
# =====================================================
class TimeoutError(Exception):
    pass

class ShardAbort(Exception):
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
# IDENTITY
# =====================================================
thread_local    = threading.local()
request_counter = 0

RESERVED_IP_BLOCKS = [
    (0,   0),   (10,  10),  (100, 64),
    (127, 127), (169, 169), (172, 16),
    (172, 31),  (192, 0),   (192, 168),
    (198, 18),  (224, 255),
]

def random_public_ip():
    while True:
        a = random.randint(1, 223)
        if any(lo <= a <= hi for lo, hi in RESERVED_IP_BLOCKS):
            continue
        return (
            f"{a}.{random.randint(0, 255)}"
            f".{random.randint(0, 255)}.{random.randint(1, 254)}"
        )

class Identity:
    def __init__(self):
        self.session = cffi_requests.Session(impersonate="safari")
        self.ip      = random_public_ip()

    def headers(self):
        h = dict(EXTRA_HEADERS)
        if USE_XFF:
            h["X-Forwarded-For"] = self.ip
        if USE_X_REAL_IP:
            h["X-Real-IP"] = self.ip
        return h or None


def get_identity():
    global request_counter
    if not hasattr(thread_local, "identity"):
        thread_local.identity = Identity()
        log(f"🧠 New identity (client_ip={thread_local.identity.ip})")
    request_counter += 1
    if request_counter % IDENTITY_ROTATE_EVERY == 0:
        rotate_identity(f"periodic every {IDENTITY_ROTATE_EVERY}")
    return thread_local.identity


def rotate_identity(reason=""):
    if hasattr(thread_local, "identity"):
        del thread_local.identity
    log(f"🔄 Identity rotated ({reason})")


# =====================================================
# FIX: ATTEMPT-level failure streak.
#   - Counted on every attempt (initial + retries), across all venues.
#   - A SUCCESS resets the streak to 0.
#   - When streak hits FAILURE_ROTATE_THRESHOLD, we mark a pending rotation.
#   - The pending rotation is APPLIED between attempts (never mid-request),
#     so the next retry goes out on a fresh identity.
#   - Crucially: when rotation fires mid-venue, we do NOT reset the
#     venue's attempt counter — the venue still gets its full 5 shots,
#     just split across identities. This is what keeps a failing venue
#     from burning a single good identity, while still respecting
#     "rotate on attempt streak".
# =====================================================
_attempt_failure_streak = 0
_pending_rotation       = False

def _note_attempt_failure():
    global _attempt_failure_streak, _pending_rotation
    _attempt_failure_streak += 1
    if _attempt_failure_streak >= FAILURE_ROTATE_THRESHOLD:
        _pending_rotation = True

def _note_attempt_success():
    global _attempt_failure_streak, _pending_rotation
    _attempt_failure_streak = 0
    _pending_rotation       = False

def _apply_pending_rotation_if_any():
    """Call this ONLY between attempts — never inside a request."""
    global _attempt_failure_streak, _pending_rotation
    if _pending_rotation:
        log(f"🔁 {_attempt_failure_streak} attempt failures in a row "
            f"– rotating identity")
        rotate_identity("attempt failure streak")
        _attempt_failure_streak = 0
        _pending_rotation       = False
        time.sleep(random.uniform(ROTATE_PAUSE_MIN, ROTATE_PAUSE_MAX))

# =====================================================
# FETCH API
# =====================================================
@hard_timeout(HARD_TIMEOUT)
def fetch_api_raw(venue_code):
    ident = get_identity()
    url = (
        "https://in.bookmyshow.com/api/v2/mobile/showtimes/byvenue"
        f"?venueCode={venue_code}&dateCode={DATE_CODE}"
    )
    kwargs = dict(timeout=API_TIMEOUT, impersonate="safari")
    headers = ident.headers()
    if headers:
        kwargs["headers"] = headers

    try:
        r = ident.session.get(url, **kwargs)
    except Exception as e:
        raise RuntimeError(f"Request error: {type(e).__name__}") from e

    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}")

    text = r.text.strip()
    if not text.startswith("{"):
        snippet = text[:200].replace("\n", " ")
        raise RuntimeError(f"Blocked / HTML (snippet: {snippet})")
    return r.json()


def is_doom_error(err):
    s = str(err).lower()
    return "403" in s or "blocked" in s


class _VenueExhausted(Exception):
    def __init__(self, venue_code, err, doom):
        self.venue_code = venue_code
        self.err        = err
        self.doom       = doom
        super().__init__(f"{venue_code}: {MAX_ATTEMPTS_PER_VENUE}/"
                         f"{MAX_ATTEMPTS_PER_VENUE} retries exhausted — {err}")


def fetch_with_retry(venue_code):
    """
    FIX: rotation is applied BETWEEN attempts, driven by the attempt-level
    failure streak. A success anywhere resets the streak. Attempts are
    never reset by a rotation, so the venue still gets MAX_ATTEMPTS shots
    total; the rotation just spreads them across identities when the
    streak demands it.
    """
    last_err = None
    for attempt in range(1, MAX_ATTEMPTS_PER_VENUE + 1):
        # Apply any pending rotation BEFORE this attempt goes out.
        _apply_pending_rotation_if_any()

        try:
            payload = fetch_api_raw(venue_code)
            _note_attempt_success()
            return payload
        except Exception as e:
            last_err = e
            _note_attempt_failure()

            if attempt >= MAX_ATTEMPTS_PER_VENUE:
                break

            delay = min((2 ** attempt) + random.uniform(0, 1), RETRY_BACKOFF_MAX)
            log(f"🔄 Retry {attempt}/{MAX_ATTEMPTS_PER_VENUE} for "
                f"{venue_code} in {delay:.1f}s")
            time.sleep(delay)

    raise _VenueExhausted(venue_code, last_err, is_doom_error(last_err))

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
# PROGRESS PERSISTENCE (resume after exit 42)
# =====================================================
def load_progress():
    if not os.path.exists(PROGRESS_FILE):
        return set(), []
    try:
        with open(PROGRESS_FILE, "r", encoding="utf-8") as f:
            p = json.load(f)
        return set(p.get("done", [])), p.get("fetched", [])
    except Exception:
        return set(), []

def save_progress(done_set, fetched_list):
    tmp = PROGRESS_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"done": sorted(done_set), "fetched": fetched_list},
                  f, ensure_ascii=False)
    os.replace(tmp, PROGRESS_FILE)

def clear_progress():
    try:
        os.remove(PROGRESS_FILE)
    except FileNotFoundError:
        pass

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
    log(f"   USE_XFF                 = {USE_XFF}")
    log(f"   MAX_ATTEMPTS/VENUE      = {MAX_ATTEMPTS_PER_VENUE}")
    log(f"   FAILURE_ROTATE_THRESHOLD= {FAILURE_ROTATE_THRESHOLD} (attempt streak)")
    log(f"   DOOM_VENUE_THRESHOLD    = {DOOM_VENUE_THRESHOLD}")

    with open(VENUES_FILE, "r", encoding="utf-8") as f:
        venues = json.load(f)

    done_venues, fetched = load_progress()
    if done_venues:
        log(f"♻️ RESUMING from progress: {len(done_venues)} venues already done")

    failed           = []
    venue_fail_count = 0
    doom_venues_hit  = set()

    todo = [v for v in venues if v not in done_venues]

    for idx, vcode in enumerate(todo, 1):
        total_i = len(done_venues) + idx
        log(f"[{total_i}/{len(venues)}] {vcode}")

        delay = min(BASE_DELAY + venue_fail_count * 0.2, MAX_DELAY)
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

            venue_fail_count = 0
            done_venues.add(vcode)
            save_progress(done_venues, fetched)

        except _VenueExhausted as e:
            failed.append(vcode)
            venue_fail_count += 1

            if e.doom:
                doom_venues_hit.add(vcode)
                log(f"⛔ {vcode} doom on this identity "
                    f"({len(doom_venues_hit)}/{DOOM_VENUE_THRESHOLD})")

                if len(doom_venues_hit) >= DOOM_VENUE_THRESHOLD:
                    log(f"💀 SHARD ABORT: {len(doom_venues_hit)} venues "
                        f"confirmed-blocked — {e}")
                    log(f"💀 Shard {SHARD_ID} is doomed — exiting with code 42 "
                        f"so the workflow can restart this shard from scratch.")
                    sys.exit(42)
            else:
                log(f"❌ {vcode} exhausted retries (non-doom) | {e.err}")

            # FIX: after a venue is fully done, apply any pending rotation
            # (it will fire if the attempt-streak is still at threshold —
            # e.g. the last attempt also failed and no success reset it).
            _apply_pending_rotation_if_any()

            if venue_fail_count >= FAILURE_THRESHOLD:
                log(f"⛔ {venue_fail_count} consecutive venue failures – "
                    f"cooling down {COOLDOWN_SECONDS}s")
                time.sleep(COOLDOWN_SECONDS)
                rotate_identity("after cooldown")
                venue_fail_count = 0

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

    clear_progress()

    log(f"✅ DONE | Shows={len(detailed)} | Movies={len(final_summary)}")
