"""
Southwest fare monitor — sale-cycle aware, routes configured in ROUTES.

What gets searched is a short list (ROUTES below): origin, destination, the
weekdays to depart on, and either one-way or a round trip of N nights. Each
route keeps its own price history, so switching a route between one-way and
round trip, or adding one, never mixes its baseline with another's.

Schedule:
  - Tuesday AM PT: Checks the advance sale window (21–70 days out)

Southwest drops fares every Tuesday and they revert Thursday, so the scan has
to run weekly on Tuesday. Sampling any less often than weekly would alias a
weekly signal: a date whose sale price swings $49/$69 week to week would be
observed at only half its sale events, with no way to tell which half — which
would also drag the historical baseline upward and corrupt the LLM comparison.

The Wednesday "last-minute" tier (7–14 days out) was removed. It was built on
the assumption that Southwest's Wanna Get Away Wednesday promo produced real
discounts on this route; in practice it never surfaced a deal worth acting on,
and it cost ~26 searches per billing cycle.

Uses SERPAPI for fares and Google Gemini Flash for evaluation.

Repo structure:
  sfo-san-fare-monitor/
  ├── fare_monitor/
  │   ├── __init__.py
  │   ├── monitor.py          ← this file
  │   ├── fare_history.db     ← auto-created, .gitignore it
  │   └── reports/            ← generated reports land here
  ├── .github/workflows/
  │   └── fare-monitor.yml    ← cron trigger
  └── requirements.txt        ← google-search-results, google-genai
"""

import os
import json
import sqlite3
import smtplib
import time
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta, date, timezone
from pathlib import Path
from enum import Enum

# ── Config ────────────────────────────────────────────────────────────────────

# What to search. Edit this list to change routes; nothing else needs to change.
#   days:   weekdays to depart on (Mon=0 ... Sun=6)
#   nights: None for one-way, or a number for a round trip of that many nights
#   price_guidance: starting benchmarks for this route; history outweighs them
#                   once a few weeks have accumulated
#   only_if_cheaper_than (optional): a backup airport. Its fares are flagged
#                   only when they beat the named route's cheapest fare on the
#                   same date by at least min_saving dollars
# Order is priority: when quota is short, later routes are dropped first.
#
# Every departure date is one search, round trip or not, and the whole sweep
# shares a ~250/month free SerpApi plan with swa-checker. Keep the total near
# WEEKLY_SEARCH_TARGET (the run warns when it goes over).
#
# 2026-12: moved from SFO -> SAN round trips to one-way outbounds from Florida.
# Both airports had a Southwest nonstop every day in a sampled January week;
# days were picked for price (Tue/Wed cheapest, Sun dearest). Returns are
# priced by hand when an outbound looks good.
ROUTES = [
    {
        "origin": "MCO", "destination": "SAN",
        "days": {0, 1, 2, 3},   # Mon-Thu
        "nights": None,
        "price_guidance": (
            "One-way Southwest nonstop, Google Flights calendar for Jan-Feb 2027 "
            "(seen 2026-12-08): fares sit on fixed steps — $129, $144, $159, $169, "
            "$179, $199, then $209+. $129 was the floor (only a few Feb Tue/Wed); "
            "$144 is the most common Mon-Thu price, so $144 alone is not a deal. "
            "Excellent: $129 or less. Good: $144 on a date that usually prices "
            "higher. Average: $144-$199. Not worth flagging: over $199."
        ),
    },
    {
        "origin": "TPA", "destination": "SAN",
        "days": {1},            # Tue
        "nights": None,
        # TPA is 30-40 min further than MCO from Davenport, so it has to earn it.
        "only_if_cheaper_than": {"route": "MCO-SAN:OW", "min_saving": 50},
        "price_guidance": (
            "One-way Southwest nonstop, Google Flights calendar for Jan-Feb 2027 "
            "(seen 2026-12-08): fares step $109, $129, $154, $169, $184, $204+. "
            "$109 is both the floor and the usual price on most days, Tuesdays "
            "included, so $109 alone is not a deal. Excellent: under $109 (a new "
            "low). Good: $109 on a date that usually prices higher. Average: "
            "$109-$154. Not worth flagging: over $154."
        ),
    },
]

# Only nonstop Southwest flights are searched: the user only considers directs,
# and the points balance is Southwest's.
AIRLINE_CODE = "WN"
NONSTOP_ONLY = True

WEEKLY_SEARCH_TARGET = 40


def route_key(route: dict) -> str:
    """History/cache key: route plus trip shape, e.g. 'MCO-SAN:OW', 'SFO-SAN:RT2'."""
    shape = "OW" if route["nights"] is None else f"RT{route['nights']}"
    return f"{route['origin']}-{route['destination']}:{shape}"


def route_label(route: dict) -> str:
    arrow = "→" if route["nights"] is None else "↔"
    return f"{route['origin']}{arrow}{route['destination']}"


ROUTE_BY_KEY = {route_key(r): r for r in ROUTES}

# A misspelled backup rule would silently switch that airport off, so fail loudly.
for _r in ROUTES:
    _rule = _r.get("only_if_cheaper_than")
    if _rule and _rule["route"] not in ROUTE_BY_KEY:
        raise ValueError(f"{route_key(_r)}: only_if_cheaper_than names unknown route "
                         f"{_rule['route']!r}; known: {sorted(ROUTE_BY_KEY)}")
MONITOR_TITLE = " · ".join(route_label(r) for r in ROUTES)

BASE_DIR = Path(__file__).parent
DB_PATH = BASE_DIR / "fare_history.db"
REPORT_DIR = BASE_DIR / "reports"
REPORT_DIR.mkdir(exist_ok=True)
CACHE_DIR = BASE_DIR / "cache"
CACHE_DIR.mkdir(exist_ok=True)

# Set to True during development to reuse cached SERPAPI responses.
# Set to False (or use env var) for real runs.
USE_CACHE = os.environ.get("FARE_USE_CACHE", "false").lower() == "true"

# ── Budget ────────────────────────────────────────────────────────────────────
# ~36 searches per Tuesday sweep × ~4.3 Tuesdays = ~155 searches per cycle.
MONTHLY_SEARCH_BUDGET = 250

# Searches left untouched for swa-checker (southwest-tracker/swa-checker), which
# shares this SerpApi key. That repo re-prices flights already booked, so a
# missed run costs real money in unclaimed rebooking credit; this one is
# speculative shopping. When quota is tight, this monitor yields.
#
# Sized for swa-checker's worst case: flights are booked as one-ways, so each
# leg is its own search, and the itinerary list peaks around 20 legs. Its
# 18-day floor caps the practical per-run peak nearer 16, but the extra headroom
# is cheap insurance — swa-checker also runs twice a week (Tue and Wed) against
# this monitor's once, so it drains the shared pool faster than it looks.
RESERVE_FOR_OTHER_REPOS = 25

# ── LLM config ────────────────────────────────────────────────────────────────
GEMINI_MODEL = "gemini-2.5-flash"


# ── Sale tiers ────────────────────────────────────────────────────────────────

class SaleTier(Enum):
    # "last_minute" rows still exist in fare_history from before the Wednesday
    # tier was retired. The enum member is gone, so get_historical_summary()
    # simply never queries them — they stay in the DB but no longer influence
    # any baseline.
    ADVANCE = "advance"           # Tuesday scan: 21–70 days out


def get_sale_tier(run_day: int | None = None) -> SaleTier | None:
    """Determine which sale tier to scan based on the day of the week."""
    if run_day is None:
        run_day = date.today().weekday()
    if run_day == 1:    # Tuesday
        return SaleTier.ADVANCE
    return None


TIER_CONFIG = {
    SaleTier.ADVANCE: {
        "label": "Advance Sale (Tue sale)",
        "start_offset_days": 21,
        "end_offset_days": 70,
        "description": (
            "Tuesday advance sale window. Fares from 21–70 days out. "
            "Southwest typically drops prices across 2-3 months of inventory. "
            "Prices should be meaningfully lower than last-minute fares. "
            "A 'good deal' here is evaluated against a lower baseline."
        ),
    },
}


# ── Date generation ───────────────────────────────────────────────────────────

# A search is (route_key, depart_date, return_date); return_date is "" for a
# one-way, which keeps it a plain string in the DB and in set lookups.
Search = tuple[str, str, str]


def generate_search_dates(tier: SaleTier) -> list[Search]:
    """Every search for this tier, in priority order.

    Ordered by route (ROUTES order), then nearest departure first, so a caller
    that trims the list from the end drops the lowest-priority route first and,
    within a route, the dates furthest out (which have more Tuesdays left).
    """
    today = date.today()
    config = TIER_CONFIG[tier]
    start = today + timedelta(days=config["start_offset_days"])
    end = today + timedelta(days=config["end_offset_days"])

    searches = []
    for route in ROUTES:
        key = route_key(route)
        current = start
        while current <= end:
            if current.weekday() in route["days"]:
                ret = ("" if route["nights"] is None
                       else (current + timedelta(days=route["nights"])).isoformat())
                searches.append((key, current.isoformat(), ret))
            current += timedelta(days=1)

    return searches


def cache_path(search: Search) -> Path:
    key, depart, ret = search
    safe = key.replace(":", "_")
    return CACHE_DIR / f"{safe}_{depart}_{ret or 'OW'}.json"


def describe(search: Search) -> str:
    key, depart, ret = search
    label = route_label(ROUTE_BY_KEY[key]) if key in ROUTE_BY_KEY else key
    return f"{label} {depart}" + (f" → {ret}" if ret else "")


# ── Fare fetching (uses your existing SERPAPI setup) ──────────────────────────

def fetch_fares(search: Search) -> dict:
    """Fetch fares from SERPAPI Google Flights for one search."""
    key, depart_date, return_date = search
    route = ROUTE_BY_KEY[key]
    cache_file = cache_path(search)

    # Return cached result if available and caching is enabled
    if USE_CACHE and cache_file.exists():
        results = json.loads(cache_file.read_text())
    else:
        from serpapi import GoogleSearch

        params = {
            "engine": "google_flights",
            "departure_id": route["origin"],
            "arrival_id": route["destination"],
            "outbound_date": depart_date,
            "currency": "USD",
            "hl": "en",
            "type": "1" if return_date else "2",   # 1 = round trip, 2 = one-way
            "include_airlines": AIRLINE_CODE,
            "api_key": os.environ["SERPAPI_KEY"],
        }
        if return_date:
            params["return_date"] = return_date
        if NONSTOP_ONLY:
            params["stops"] = "1"                  # 1 = nonstop only
        results = GoogleSearch(params).get_dict()

        # get_dict() never raises on a non-2xx response — a rejected/out-of-quota
        # request comes back as a 200 with an "error" body, which would otherwise
        # look identical to a legitimate "no flights found" result.
        if "error" in results:
            raise RuntimeError(f"SerpApi error: {results['error']}")

        # Always write to cache so future debug runs can reuse
        cache_file.write_text(json.dumps(results, indent=2))

    best = results.get("best_flights", [])
    other = results.get("other_flights", [])

    return {
        "route": key,
        "depart_date": depart_date,
        "return_date": return_date,
        "best_flights": best,
        "other_flights": other,
        "flight_count": len(best) + len(other),
    }


def fetch_all_fares(tier: SaleTier, date_pairs: list[Search] | None = None) -> list[dict]:
    """Fetch fares for the given searches (defaults to the tier's full list).

    generate_search_dates() returns searches in priority order, so a caller
    that trims the list keeps the ones that matter most.
    """
    if date_pairs is None:
        date_pairs = generate_search_dates(tier)
    config = TIER_CONFIG[tier]
    all_results = []

    print(f"  Window: {config['label']}")
    print(f"  Searches: {len(date_pairs)}\n")

    for search in date_pairs:
        try:
            result = fetch_fares(search)
            result["tier"] = tier.value
            all_results.append(result)
            print(f"    ✓ {describe(search)}: {result['flight_count']} options")
            # A configured day with no nonstop usually means Southwest trimmed
            # the schedule; say so rather than leave a silent gap.
            if NONSTOP_ONLY and result["flight_count"] == 0:
                print(f"      ⚠️  no nonstop found — check the schedule for this day")
        except Exception as e:
            print(f"    ✗ {describe(search)}: {e}")
            print(f"  ⛔ Stopping this tier's scan early — a failed search usually "
                  f"means the SerpApi account is rate-limited or out of quota, and "
                  f"the remaining {len(date_pairs) - len(all_results) - 1} calls "
                  f"would just burn budget for nothing.")
            break

    return all_results


# ── Price history (SQLite) ────────────────────────────────────────────────────

def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fare_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            scanned_at TEXT NOT NULL,
            tier TEXT NOT NULL,
            depart_date TEXT NOT NULL,
            return_date TEXT NOT NULL,
            price INTEGER,
            airline TEXT,
            stops INTEGER,
            duration_minutes INTEGER,
            raw_json TEXT
        )
    """)
    # Route column added 2026-12 when routes became configurable. Rows from
    # before it are all SFO -> SAN 2-night round trips.
    cols = {r[1] for r in conn.execute("PRAGMA table_info(fare_history)")}
    if "route" not in cols:
        conn.execute("ALTER TABLE fare_history ADD COLUMN route TEXT")
        conn.execute("UPDATE fare_history SET route = 'SFO-SAN:RT2' WHERE route IS NULL")
    # Tracks which quota emails have gone out, so the "you're out of searches"
    # alert fires once per billing cycle rather than every Tuesday. Keyed by
    # cycle start, so it resets itself when the plan renews.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS quota_notices (
            cycle_start TEXT NOT NULL,
            kind TEXT NOT NULL,
            sent_at TEXT NOT NULL,
            PRIMARY KEY (cycle_start, kind)
        )
    """)
    conn.commit()
    return conn


def quota_notice_sent(conn: sqlite3.Connection, cycle_start: date, kind: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM quota_notices WHERE cycle_start = ? AND kind = ?",
        (cycle_start.isoformat(), kind),
    ).fetchone()
    return row is not None


def record_quota_notice(conn: sqlite3.Connection, cycle_start: date, kind: str):
    conn.execute(
        "INSERT OR REPLACE INTO quota_notices (cycle_start, kind, sent_at) VALUES (?,?,?)",
        (cycle_start.isoformat(), kind, datetime.now(timezone.utc).isoformat()),
    )
    conn.commit()


def save_fares(conn: sqlite3.Connection, all_results: list[dict]):
    """Persist today's fares for historical comparison."""
    now = datetime.now(timezone.utc).isoformat()
    rows = []
    for result in all_results:
        tier = result.get("tier", "unknown")
        for flight in result["best_flights"] + result["other_flights"]:
            price = flight.get("price")
            legs = flight.get("flights", [])
            airline = legs[0].get("airline", "Unknown") if legs else "Unknown"
            stops = max(len(legs) - 1, 0)
            duration = flight.get("total_duration", 0)

            rows.append((
                now, tier, result["route"],
                result["depart_date"], result["return_date"],
                price, airline, stops, duration,
                json.dumps(flight),
            ))

    conn.executemany(
        """INSERT INTO fare_history
           (scanned_at, tier, route, depart_date, return_date, price, airline, stops, duration_minutes, raw_json)
           VALUES (?,?,?,?,?,?,?,?,?,?)""",
        rows,
    )
    conn.commit()
    print(f"  💾 Saved {len(rows)} fare records to history.")


def get_historical_summary(conn: sqlite3.Connection, tier: SaleTier) -> dict:
    """Summary stats from past scans of this tier, one entry per configured route.

    Keyed by route_key, so a route's one-way and round-trip history never mix
    and retired routes (e.g. SFO-SAN) stay in the DB without influencing
    anything.
    """
    summary = {}
    for key in ROUTE_BY_KEY:
        rows = conn.execute("""
            SELECT
                MIN(price), ROUND(AVG(price),2), MAX(price),
                COUNT(*), COUNT(DISTINCT scanned_at),
                MIN(scanned_at), MAX(scanned_at)
            FROM fare_history
            WHERE price IS NOT NULL AND tier = ? AND route = ?
        """, (tier.value, key)).fetchone()

        buckets = conn.execute("""
            SELECT
                CAST((julianday(depart_date) - julianday(scanned_at)) / 7 AS INTEGER) as weeks_out,
                MIN(price), ROUND(AVG(price),2), MAX(price), COUNT(*)
            FROM fare_history
            WHERE price IS NOT NULL AND tier = ? AND route = ?
            GROUP BY weeks_out
            ORDER BY weeks_out
        """, (tier.value, key)).fetchall()

        summary[key] = {
            "min": rows[0], "avg": rows[1], "max": rows[2],
            "total_fares": rows[3], "scan_count": rows[4],
            "first_scan": rows[5], "last_scan": rows[6],
            "by_weeks_out": [
                {"weeks_out": b[0], "min": b[1], "avg": b[2], "max": b[3], "count": b[4]}
                for b in buckets
            ] if buckets else [],
        }

    return summary


def get_cycle_start(renewal_date: date | None) -> date:
    """First day of the current SerpApi billing cycle.

    The plan renews on a fixed day of the month (the 13th on this account),
    NOT the 1st. Counting from the 1st meant that from the 1st through the
    12th the local tally reported a fresh 250 while the real account was
    still spending down the cycle that began on the 13th — the window in
    which this monitor happily burned through an already-exhausted quota.

    Falls back to the 1st only when the renewal date is unavailable, which
    is the old (wrong) behaviour but better than refusing to run.
    """
    today = date.today()
    if renewal_date is None:
        return today.replace(day=1)

    # renewal_date is the NEXT renewal; step back one month to find the start
    # of the cycle we're currently inside.
    day = renewal_date.day
    if today.day >= day:
        return today.replace(day=min(day, 28))
    prev = (today.replace(day=1) - timedelta(days=1))
    return prev.replace(day=min(day, 28))


def get_cycle_usage(conn: sqlite3.Connection, renewal_date: date | None) -> int:
    """Count searches this script has made in the current billing cycle.

    Note this only sees searches that returned at least one flight — a search
    that came back empty inserts no rows and is invisible here. It is a floor,
    not a true count, which is why get_serpapi_remaining() takes precedence.
    """
    cycle_start = get_cycle_start(renewal_date).isoformat()
    row = conn.execute("""
        SELECT COUNT(DISTINCT COALESCE(route, '') || '|' || depart_date || '|' || return_date || '|' || scanned_at)
        FROM fare_history
        WHERE scanned_at >= ?
    """, (cycle_start,)).fetchone()
    return row[0] if row[0] else 0


def already_scanned_today(conn: sqlite3.Connection, tier: SaleTier) -> bool:
    """Check whether this tier has already been scanned today.

    Guards against a manual workflow_dispatch (or an accidental double
    schedule) re-running a full tier scan on top of one that already ran —
    the SerpApi budget doesn't reset just because someone re-triggered it.
    """
    today = date.today().isoformat()
    row = conn.execute(
        "SELECT COUNT(*) FROM fare_history WHERE tier = ? AND date(scanned_at) = ?",
        (tier.value, today),
    ).fetchone()
    return row[0] > 0


def get_serpapi_account() -> dict | None:
    """Ask SerpApi directly about quota and billing cycle.

    The local DB count in get_cycle_usage() only sees what this script has
    used and only counts searches that returned data — it's blind to usage
    from swa-checker (which shares this key) and to searches SerpApi rejected
    for being over quota. This is the only source that reflects reality.

    Does not consume a search.
    """
    from serpapi import GoogleSearch

    try:
        account = GoogleSearch({"api_key": os.environ["SERPAPI_KEY"]}).get_account()
    except Exception as e:
        print(f"  ⚠️  Could not reach SerpApi account API: {e}")
        return None

    if "error" in account:
        print(f"  ⚠️  SerpApi account API error: {account['error']}")
        return None

    return account


def parse_renewal_date(account: dict | None) -> date | None:
    """Pull plan_renewal_date out of the account payload, if present."""
    if not account:
        return None
    raw = account.get("plan_renewal_date")
    if not raw:
        return None
    try:
        return datetime.strptime(str(raw)[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


# ── LLM evaluation (Gemini Flash) ────────────────────────────────────────────

SYSTEM_PROMPT = """\
You are a personal Southwest Airlines fare analyst. You understand Southwest's
pricing rhythm deeply. Only nonstop Southwest flights were searched.

## Routes being monitored
{routes_desc}

Each fare option carries a "route" key. Evaluate every route against ITS OWN
history and benchmarks — never compare prices across routes, and never compare
a one-way fare with a round-trip one. The one exception is a backup airport
(listed under "Backup airport comparisons" in the message): flag its fares ONLY
on dates where the comparison marks it worth_it, and say how much it saves over
the main airport. On other dates, don't put the backup route in top_deals at
all, however good it looks against its own history. Where a route is one-way, the user prices
the return by hand once an outbound looks good, so judge the outbound alone.
The routes are listed in priority order; the first is the user's main airport.

## Southwest's sale cycle
- **Tuesday morning**: Southwest runs a sale on flights 21+ days out, typically
  impacting 2-3 months of fares. These "advance sale" prices are the lowest
  baseline for this route. Prices revert to normal on Thursday.
- The sale runs most Tuesdays whether or not Southwest announces it publicly.
- Crucially, the sale price for the SAME departure date varies week to week —
  a date at $49 one Tuesday may be $69 the next. So a fare being higher than
  a past observation does not mean the sale is absent; it means this week's
  discount on that date is shallower.

## You are evaluating: {tier_label}
{tier_description}

## Evaluation approach

- Compare each route against its historical advance-tier data supplied below,
  and against its starting benchmarks while that history is still thin
- Good deals: prices at or near historical lows for that route
- A fare that looks cheap in absolute terms but is average for this tier is NOT
  a deal
- The user books immediately when a good fare lands on a date that fits a trip
  they were already planning, so favour precision over volume — a false alarm
  costs them more than a missed marginal fare
- Midday/early evening departures preferred over red-eyes or early AM
- Note if shifting dates by a day or two shows meaningful savings
- Consider day-of-week patterns (some days consistently cheaper)

{price_guidance}

## Output format
Return ONLY valid JSON — no markdown fences, no commentary outside the JSON:
{{
  "should_notify": true/false,
  "tier": "{tier_value}",
  "summary": "2-3 sentence natural language summary",
  "top_deals": [
    {{
      "route": "the route key exactly as given, e.g. MCO-SAN:OW",
      "depart_date": "YYYY-MM-DD",
      "return_date": "YYYY-MM-DD, or empty string for a one-way",
      "depart_day": "Monday",
      "return_day": "Wednesday, or empty string for a one-way",
      "price": 85,
      "airline": "...",
      "outbound_departure": "HH:MM",
      "outbound_arrival": "HH:MM",
      "return_departure": "HH:MM, or empty string for a one-way",
      "return_arrival": "HH:MM, or empty string for a one-way",
      "stops": 0,
      "why_good": "short explanation relative to this tier's baseline"
    }}
  ],
  "price_landscape": {{
    "lowest_today": 999,
    "median_today": 999,
    "highest_today": 999,
    "vs_historical": "comparison to past scans, per route"
  }},
  "date_insights": "any patterns — e.g. Tuesdays are $20 cheaper than Thursdays",
  "recommendation": "specific advice: book now, wait for next week's sale, or watch a date"
}}

Set should_notify to true ONLY if there are deals genuinely worth acting on
relative to this tier's baseline. Limit top_deals to 5 max.
"""


def evaluate_with_llm(
    all_results: list[dict],
    tier: SaleTier,
    history: dict,
    price_guidance: str = "",
) -> dict:
    """Send today's fares + historical context to Gemini Flash for evaluation."""
    config = TIER_CONFIG[tier]

    def describe_route(r: dict) -> str:
        shape = "one-way" if r["nights"] is None else f"round trip, {r['nights']} nights"
        # 2024-01-01 was a Monday, so day d of the week is Jan 1 + d.
        days = ", ".join(date(2024, 1, 1 + d).strftime("%a") for d in sorted(r["days"]))
        return (f"- {route_key(r)}: {route_label(r)}, {shape}, departing {days}.\n"
                f"  Starting benchmarks: {r['price_guidance']}")

    routes_desc = "\n".join(describe_route(r) for r in ROUTES)
    system = SYSTEM_PROMPT.format(
        routes_desc=routes_desc,
        tier_label=config["label"],
        tier_description=config["description"],
        tier_value=tier.value,
        price_guidance=price_guidance,
    )

    # ── Preprocess: extract only what the LLM needs ──
    def slim_flight(flight: dict, round_trip: bool) -> dict | None:
        """Extract only evaluation-relevant fields from a SERPAPI flight."""
        price = flight.get("price")
        if price is None:
            return None

        legs = flight.get("flights", [])
        outbound = legs[0] if legs else {}
        last = legs[-1] if legs else {}

        slim = {
            "price": price,
            "airline": outbound.get("airline", "Unknown"),
            "stops": max(len(legs) - 1, 0),
            "total_duration_min": flight.get("total_duration"),
            "out_depart": outbound.get("departure_airport", {}).get("time", ""),
            "out_arrive": last.get("arrival_airport", {}).get("time", ""),
        }
        if round_trip:
            # Google Flights' round-trip results list outbound legs only; the
            # return leg needs a second (paid) lookup, so its times are unknown.
            slim["return_times"] = "not available"
        return slim

    trimmed = []
    for r in all_results:
        all_flights = r["best_flights"] + r["other_flights"]
        slimmed = [f for f in (slim_flight(f, bool(r["return_date"])) for f in all_flights) if f]
        # Sort by price — LLM only needs the cheapest options per date
        slimmed.sort(key=lambda x: x["price"])
        trimmed.append({
            "route": r["route"],
            "depart_date": r["depart_date"],
            "return_date": r["return_date"],
            "flights": slimmed[:8],  # top 8 cheapest per date pair
        })

    # Backup-airport check, computed here rather than left to the LLM's
    # arithmetic: for each date both routes were searched, the saving of the
    # backup's cheapest fare over the main route's cheapest.
    cheapest = {(t["route"], t["depart_date"]): t["flights"][0]["price"]
                for t in trimmed if t["flights"]}
    comparisons = []
    for r in ROUTES:
        rule = r.get("only_if_cheaper_than")
        if not rule:
            continue
        key = route_key(r)
        for (rk, d), price in sorted(cheapest.items()):
            main = cheapest.get((rule["route"], d))
            if rk != key or main is None:
                continue
            comparisons.append({
                "date": d, "backup_route": key, "backup_price": price,
                "main_route": rule["route"], "main_price": main,
                "saving": main - price, "min_saving": rule["min_saving"],
                "worth_it": main - price >= rule["min_saving"],
            })
    comparison_block = (
        f"\n## Backup airport comparisons (same-date cheapest fares)\n"
        f"{json.dumps(comparisons, indent=2)}\n" if comparisons else "")

    user_msg = f"""Today is {date.today().strftime('%A, %Y-%m-%d')} — this is the {config['label']} scan.

## Historical fare data for this tier ({tier.value}), by route
{json.dumps(history, indent=2)}

## Today's fare options ({len(trimmed)} searches)
{json.dumps(trimmed, indent=2)}
{comparison_block}
Evaluate each route's options against that route's own baseline."""

    # ── Gemini API call (with retry for free tier flakiness) ──
    from google import genai
    client = genai.Client(api_key=os.environ["GEMINI_API_KEY"])

    max_retries = 3
    for attempt in range(max_retries):
        try:
            response = client.models.generate_content(
                model=GEMINI_MODEL,
                contents=user_msg,
                config={
                    "system_instruction": system,
                    "temperature": 0.2,
                },
            )
            raw = response.text.strip()
            break
        except Exception as e:
            if attempt < max_retries - 1:
                wait = 30 * (attempt + 1)
                print(f"  ⚠️  Gemini error (attempt {attempt + 1}): {e}")
                print(f"      Retrying in {wait}s...")
                time.sleep(wait)
            else:
                print(f"  ❌ Gemini failed after {max_retries} attempts: {e}")
                raise

    # Clean potential markdown fences
    if raw.startswith("```"):
        raw = raw.split("\n", 1)[1].rsplit("```", 1)[0].strip()

    return json.loads(raw)


# ── Notification ──────────────────────────────────────────────────────────────

def format_report(evaluation: dict, tier: SaleTier) -> str:
    config = TIER_CONFIG[tier]
    landscape = evaluation.get("price_landscape", {})

    lines = [
        f"# ✈️ {MONITOR_TITLE} — {config['label']}",
        f"**{date.today().strftime('%A, %B %d, %Y')}**\n",
        f"## Summary\n{evaluation['summary']}\n",
    ]

    if landscape:
        lines.append(
            f"## Price Landscape\n"
            f"Today's range: **${landscape.get('lowest_today', '?')}** – "
            f"**${landscape.get('highest_today', '?')}** "
            f"(median ${landscape.get('median_today', '?')})\n"
            f"{landscape.get('vs_historical', '')}\n"
        )

    if evaluation.get("date_insights"):
        lines.append(f"## Date Patterns\n{evaluation['date_insights']}\n")

    if evaluation["top_deals"]:
        lines.append("## Top Deals\n")
        for i, deal in enumerate(evaluation["top_deals"], 1):
            ret = (f" → {deal.get('return_day', '')} {deal['return_date']}"
                   if deal.get("return_date") else " (one-way)")
            lines.append(
                f"### {i}. ${deal['price']} — {deal_route_label(deal)} "
                f"({deal.get('depart_day', '')} {deal['depart_date']}{ret})\n"
                f"- Outbound: {deal.get('outbound_departure', '?')} → "
                f"{deal.get('outbound_arrival', '?')}\n"
                + (f"- Return: {deal.get('return_departure') or '?'} → "
                   f"{deal.get('return_arrival') or '?'}\n" if deal.get("return_date") else "")
                + f"- Stops: {deal.get('stops', 0)}\n"
                f"- {deal.get('why_good', '')}\n"
            )

    lines.append(f"## Recommendation\n{evaluation['recommendation']}")
    return "\n".join(lines)


# Set when an SMTP send fails, so main() can exit non-zero. A run whose email
# never left must not show green: the scheduled backup run skips itself on a
# green "Run monitor" step, and a red run gets GitHub's own failure email,
# which arrives even when our sending account is what broke.
EMAIL_FAILED = False


def send_email(subject: str, html_body: str, fallback_text: str = "") -> bool:
    """Send one HTML email. Returns True on success.

    Shared by the fare report and the quota alerts so there is a single place
    where SMTP credentials and failure handling live.
    """
    sender_email = os.environ.get("EMAIL_SENDER")
    receiver_email = os.environ.get("EMAIL_RECIPIENT")
    password = os.environ.get("EMAIL_PASSWORD")

    if not all([sender_email, receiver_email, password]):
        print("⚠️  Email credentials not set. Skipping email send.")
        if fallback_text:
            print(fallback_text)
        return False

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = sender_email
    msg["To"] = receiver_email
    msg.attach(MIMEText(html_body, "html"))

    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
            server.login(sender_email, password)
            server.send_message(msg)
        print("📧 Email sent!")
        return True
    except Exception as e:
        global EMAIL_FAILED
        EMAIL_FAILED = True
        print(f"❌ Failed to send email: {e}")
        if fallback_text:
            print(fallback_text)
        return False


def deal_route_label(deal: dict) -> str:
    """'MCO→SAN' for a deal's route key; falls back to the raw key if the LLM
    returned one we don't know."""
    key = deal.get("route", "")
    return route_label(ROUTE_BY_KEY[key]) if key in ROUTE_BY_KEY else (key or "?")


def tier_label_for(tier_value: str) -> str:
    """Human label for a tier string coming back from the LLM.

    The LLM is told to echo the tier, but it can hallucinate — including the
    retired "last_minute" value, which is no longer a valid SaleTier and would
    raise ValueError mid-send. Degrade to a plain label instead of losing the
    whole report.
    """
    try:
        return TIER_CONFIG[SaleTier(tier_value)]["label"]
    except (ValueError, KeyError):
        return "Advance Sale (Tue sale)"


def send_report(report: str, evaluation: dict, budget_note: str = ""):
    """Send the report via email and save locally."""
    # Save markdown locally
    report_path = (
        REPORT_DIR / f"report_{date.today().isoformat()}_{evaluation['tier']}.md"
    )
    report_path.write_text(report)
    print(f"📄 Saved to {report_path}")

    # Build HTML email
    tier_label = evaluation.get("tier", "unknown")
    summary = evaluation.get("summary", "")
    landscape = evaluation.get("price_landscape", {})
    deals = evaluation.get("top_deals", [])

    deals_html = ""
    if deals:
        # The return column only appears when a deal actually has a return.
        any_return = any(d.get("return_date") for d in deals)
        rows = ""
        for d in deals:
            dates = f"{d.get('depart_day','')[:3]} {d.get('depart_date','')}"
            if d.get("return_date"):
                dates += f" → {d.get('return_day','')[:3]} {d['return_date']}"
            ret_cell = ""
            if any_return:
                ret_cell = (f"<td>{d.get('return_departure') or '?'} → {d.get('return_arrival') or '?'}</td>"
                            if d.get("return_date") else "<td>—</td>")
            rows += f"""<tr>
                <td>{deal_route_label(d)}</td>
                <td>{dates}</td>
                <td><strong>${d.get('price','?')}</strong></td>
                <td>{d.get('outbound_departure','?')} → {d.get('outbound_arrival','?')}</td>
                {ret_cell}
                <td>{d.get('why_good','')}</td>
            </tr>"""
        ret_head = "<th>Return</th>" if any_return else ""
        deals_html = f"""
        <h2>Top Deals</h2>
        <table>
            <tr><th>Route</th><th>Dates</th><th>Price</th><th>Flight</th>{ret_head}<th>Why</th></tr>
            {rows}
        </table>"""

    html_body = f"""
    <html>
    <head>
        <style>
            body {{ font-family: sans-serif; color: #333; }}
            table {{ border-collapse: collapse; width: 100%; margin: 16px 0; }}
            th, td {{ border: 1px solid #ddd; text-align: left; padding: 8px; }}
            th {{ background-color: #f2f2f2; }}
            tr:nth-child(even) {{ background-color: #f9f9f9; }}
            .landscape {{ background: #f0f7ff; padding: 12px; border-radius: 6px; margin: 12px 0; }}
        </style>
    </head>
    <body>
        <h1>✈️ {MONITOR_TITLE} — {tier_label_for(tier_label)}</h1>
        <p><em>{date.today().strftime('%A, %B %d, %Y')} · Southwest nonstops only</em></p>
        {f'<p style="background:#fff8e6;padding:10px;border-radius:6px">⚠️ {budget_note}</p>' if budget_note else ""}
        <h2>Summary</h2>
        <p>{summary}</p>
        <div class="landscape">
            <strong>Today's range:</strong> ${landscape.get('lowest_today','?')} – ${landscape.get('highest_today','?')}
            (median ${landscape.get('median_today','?')})<br>
            {landscape.get('vs_historical','')}
        </div>
        {deals_html}
        <h2>Recommendation</h2>
        <p>{evaluation.get('recommendation','')}</p>
        {f"<h2>Date Patterns</h2><p>{evaluation.get('date_insights','')}</p>" if evaluation.get('date_insights') else ""}
    </body>
    </html>
    """

    # Send email
    notify_flag = "🔔" if evaluation.get("should_notify") else "😴"
    subject = f"{notify_flag} {MONITOR_TITLE} {tier_label_for(tier_label)} — {summary[:60]}"
    send_email(subject, html_body, fallback_text=report)


# ── Quota alerts ──────────────────────────────────────────────────────────────

def google_flights_url(search: Search) -> str:
    """A Google Flights search link for one search.

    Used in the manual-search emails so the user can click straight through to
    the search this run couldn't afford to make.
    """
    from urllib.parse import quote_plus

    key, depart_date, return_date = search
    route = ROUTE_BY_KEY[key]
    q = f"Southwest nonstop flights from {route['origin']} to {route['destination']} on {depart_date}"
    q += f" through {return_date}" if return_date else " one way"
    return f"https://www.google.com/travel/flights?q={quote_plus(q)}"


def _manual_search_table(date_pairs: list[Search]) -> str:
    rows = ""
    for search in date_pairs:
        key, depart, ret = search
        dates = f"{datetime.strptime(depart, '%Y-%m-%d'):%a} {depart}"
        if ret:
            dates += f" → {datetime.strptime(ret, '%Y-%m-%d'):%a} {ret}"
        rows += (f"<tr><td>{route_label(ROUTE_BY_KEY[key])}</td><td>{dates}</td>"
                 f"<td><a href=\"{google_flights_url(search)}\">Search</a></td></tr>")
    return (f"<table><tr><th>Route</th><th>Dates</th><th>Google Flights</th></tr>{rows}</table>")


QUOTA_EMAIL_CSS = """
body { font-family: sans-serif; color: #333; }
table { border-collapse: collapse; width: 100%; margin: 16px 0; }
th, td { border: 1px solid #ddd; text-align: left; padding: 8px; }
th { background-color: #f2f2f2; }
tr:nth-child(even) { background-color: #f9f9f9; }
.alert { background: #fff4f4; border-left: 4px solid #d33; padding: 12px; margin: 12px 0; }
.note { background: #f0f7ff; padding: 12px; border-radius: 6px; margin: 12px 0; }
"""


def send_quota_exhausted_alert(remaining: int, renewal: date | None, date_pairs):
    """First-time alert: the shared SerpApi quota is gone for this cycle."""
    renewal_str = renewal.strftime("%B %-d") if renewal else "the next renewal date"
    subject = f"🚨 SerpApi quota exhausted — {MONITOR_TITLE} scan skipped (resets {renewal_str})"
    html = f"""
    <html><head><style>{QUOTA_EMAIL_CSS}</style></head><body>
      <h1>🚨 SerpApi searches exhausted</h1>
      <div class="alert">
        <strong>{remaining} searches remaining.</strong> The {MONITOR_TITLE} fare scan
        did not run. Quota resets on <strong>{renewal_str}</strong>.
      </div>
      <p>This key is shared with <em>swa-checker</em>, which re-prices your booked
      flights. Both are affected until the plan renews.</p>
      <h2>Search these manually if you want this week's fares</h2>
      <p>{len(date_pairs)} searches the scan would have covered:</p>
      {_manual_search_table(date_pairs)}
      <div class="note">
        You'll get a shorter reminder on each run until quota resets, rather than
        this full alert again.
      </div>
    </body></html>
    """
    send_email(subject, html)


def send_manual_search_reminder(remaining: int, renewal: date | None, date_pairs):
    """Follow-up on every subsequent run while quota is still exhausted."""
    renewal_str = renewal.strftime("%B %-d") if renewal else "the next renewal date"
    subject = f"✋ {MONITOR_TITLE} — search manually this week (quota resets {renewal_str})"
    html = f"""
    <html><head><style>{QUOTA_EMAIL_CSS}</style></head><body>
      <h1>✋ Manual search needed this week</h1>
      <p>SerpApi is still out of searches (<strong>{remaining} left</strong>), so
      today's scan was skipped. Quota resets on <strong>{renewal_str}</strong>.</p>
      <p>Southwest's sale runs today and reverts Thursday — if you want this
      week's fares, search these {len(date_pairs)} by hand:</p>
      {_manual_search_table(date_pairs)}
    </body></html>
    """
    send_email(subject, html)


# ── Price guidance ────────────────────────────────────────────────────────────

# Per-route benchmarks live in ROUTES; this is the rule for using them.
PRICE_GUIDANCE = """\
## Price benchmarks
Each route's starting benchmarks are listed under "Routes being monitored".
They are rough. As a route's own historical data accumulates, weight it more
heavily than those static ranges.
"""


# ── Main ──────────────────────────────────────────────────────────────────────

def run_tier(tier: SaleTier, conn: sqlite3.Connection, eval_only: bool = False):
    """Run the full pipeline for a single tier."""
    config = TIER_CONFIG[tier]
    print(f"\n{'='*60}")
    print(f"  {config['label']}")
    print(f"{'='*60}\n")

    # Same-day guard — a re-trigger shouldn't burn through another full scan on
    # top of one that already ran. It re-evaluates today's cached fares instead
    # of stopping, because the usual reason for a second run is that the first
    # swept fine and then failed before emailing (2026-11-10: the backup run
    # re-swept and drained the shared quota).
    if not eval_only and already_scanned_today(conn, tier):
        print(f"  ⚠️  {config['label']} was already scanned today — "
              f"re-evaluating today's cached fares instead of searching again.")
        eval_only = True
        # Cache files are keyed by date pair, not scan date, so a pair today's
        # (possibly trimmed) sweep skipped can still hold an earlier week's
        # prices. Only re-evaluate the pairs scanned today.
        scanned_today = set(conn.execute(
            "SELECT DISTINCT route, depart_date, return_date FROM fare_history "
            "WHERE tier = ? AND date(scanned_at) = ?",
            (tier.value, date.today().isoformat()),
        ).fetchall())
    else:
        scanned_today = None

    # Budget check
    account = get_serpapi_account() if not eval_only else None
    renewal = parse_renewal_date(account)
    used = get_cycle_usage(conn, renewal)
    local_remaining = MONTHLY_SEARCH_BUDGET - used

    real_remaining = account.get("total_searches_left") if account else None
    remaining = real_remaining if real_remaining is not None else local_remaining

    date_pairs = generate_search_dates(tier)
    expected = len(date_pairs)
    budget_note = ""
    if expected > WEEKLY_SEARCH_TARGET:
        budget_note = (f"The route settings ask for {expected} searches a week, over the "
                       f"target of {WEEKLY_SEARCH_TARGET}. At ~4.3 sweeps a month that "
                       f"leaves too little of the shared 250 for swa-checker — trim "
                       f"days or routes.")
        print(f"  ⚠️  {budget_note}")

    cycle_start = get_cycle_start(renewal)
    print(f"  📊 Cycle started {cycle_start} (renews {renewal or 'unknown'})")
    print(f"     {used} searches tracked locally this cycle; "
          f"{'unknown' if real_remaining is None else real_remaining} actually "
          f"remaining per SerpApi; {expected} needed for a full sweep")

    if not eval_only:
        # Keep a floor for swa-checker, which shares this key and guards
        # money already spent.
        spendable = remaining - RESERVE_FOR_OTHER_REPOS
        if spendable <= 0:
            print(f"  ⚠️  Only {remaining} searches left, all of which are reserved "
                  f"for swa-checker — skipping this run entirely.")
            # Alert once per billing cycle, then a shorter nudge every run after,
            # so an exhausted quota is never silent for a whole week.
            if quota_notice_sent(conn, cycle_start, "exhausted"):
                send_manual_search_reminder(remaining, renewal, date_pairs)
            else:
                send_quota_exhausted_alert(remaining, renewal, date_pairs)
                record_quota_notice(conn, cycle_start, "exhausted")
            return
        if expected > spendable:
            # Trim from the end of the priority-ordered list: the last route
            # goes first, then each route's furthest dates. A date at 70 days
            # out has six more Tuesdays to reveal a low; a date at 21 days out
            # is on its last look.
            date_pairs = date_pairs[:spendable]
            print(f"  ✂️  Trimming sweep to {len(date_pairs)} highest-priority searches "
                  f"({expected} wanted, {spendable} spendable after reserving "
                  f"{RESERVE_FOR_OTHER_REPOS} for swa-checker).")

    # Fetch (or load from cache)
    if eval_only:
        print("\n📂 Loading from cache...")
        global USE_CACHE
        USE_CACHE = True
        # The window slides a day per day, so a replay on a later date asks for
        # pairs the cache never saw — and a cache miss falls through to a live
        # search. Eval-only must never spend searches, so drop those pairs.
        cached = [p for p in date_pairs
                  if cache_path(p).exists()
                  and (scanned_today is None or p in scanned_today)]
        if len(cached) < len(date_pairs):
            print(f"  ✂️  {len(date_pairs) - len(cached)} searches not in cache"
                  f"{'' if scanned_today is None else ' or not scanned today'} — "
                  f"skipped rather than searched live.")
        date_pairs = cached
    else:
        print("\n📡 Fetching fares...")

    results = fetch_all_fares(tier, date_pairs)

    if not results:
        print("  No fare data retrieved for this tier.")
        return

    total = sum(r["flight_count"] for r in results)
    print(f"\n  Found {total} flights across {len(results)} searches.\n")

    # History
    history = get_historical_summary(conn, tier)

    # Save (skip in eval-only to avoid duplicates)
    if not eval_only:
        save_fares(conn, results)

    # Evaluate
    print("🧠 Evaluating with Gemini Flash...\n")
    evaluation = evaluate_with_llm(results, tier, history, PRICE_GUIDANCE)

    # Report
    report = format_report(evaluation, tier)
    if evaluation["should_notify"]:
        print("🔔 Deals found!\n")
    else:
        print("😴 Nothing notable.\n")
    send_report(report, evaluation, budget_note)


def main():
    import sys
    eval_only = "--eval-only" in sys.argv
    force = "--force" in sys.argv

    print(f"🛫 {MONITOR_TITLE} Fare Monitor — {datetime.now().isoformat()}")
    if eval_only:
        print("  ℹ️  Eval-only mode — skipping SERPAPI, using cached data.")

    conn = init_db()
    today_weekday = date.today().weekday()
    tier = get_sale_tier(today_weekday)

    if tier:
        run_tier(tier, conn, eval_only=eval_only)
    elif eval_only or force:
        # Off-schedule scan. This used to happen implicitly on any non-Tuesday
        # run, which meant a single stray workflow_dispatch cost a full sweep
        # of live searches. It now requires --force.
        if force and not eval_only:
            print("  ⚠️  --force: scanning off-schedule. Southwest fares revert "
                  "on Thursday, so a non-Tuesday sweep records post-sale prices "
                  "and will skew the historical baseline.")
        run_tier(SaleTier.ADVANCE, conn, eval_only=eval_only)
    else:
        print(f"  ℹ️  Not a Tuesday ({date.today():%A}) — nothing to scan. "
              f"Pass --force to sweep anyway, or --eval-only to re-evaluate cached data.")

    conn.close()

    if EMAIL_FAILED:
        print("❌ An email failed to send — exiting non-zero so the run shows as failed.")
        sys.exit(1)


if __name__ == "__main__":
    main()
