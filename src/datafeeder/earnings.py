"""Earnings calendar: next and past report dates per symbol.

Why: a swing trade whose holding window crosses an earnings report carries
gap risk; the reader (the Analyst, the person) needs the dates. Mechanism
only: which symbols and which window are always the caller's choice (there
is no default window and nothing is collected on a schedule).

The provider must have `supports_earnings` (today only `eodhd`, whose
calendar format is UNVERIFIED against the real API from this repo: the
parser is tolerant, see `EodhdProvider.parse_earnings`). Rows are stored by
`MarketStore.earnings_write` (current view `earnings`, append-only
`earnings_log`). One failing symbol or batch never stops the others.

Confirmation (2026-11-30): a stored future report the latest successful
collection did not confirm is marked, never deleted for that (`confirmed:
false` to readers). Only the source that owns a row's date marks it as gone,
and only on days it answered for: a failed or empty answer, or one holding
few of the reports stored, marks nothing (per day for a source asked a day at
a time). A report the answer places outside the stored window is marked moved,
and an enriching source never confirms it again. A report the main source
dropped that an enriching source lists on another date shows that date as
`moved_to`. `fetched_at` says nothing about this.

Readers still get an unconfirmed date, labelled (`confirmed: false`, and
`moved_to` when the answer placed that report on another date); only the
Analysts' earnings filter leaves it out.

Daily batch (D-2026-12-26-13/-19): the full calendar is fetched once a day
with `collect_calendar_daily`, which caches the day's raw answer in the
settings and reuses it for the rest of the day, so a repeat run costs no
API quota (Alpha Vantage free tier: 25 requests/day). Fallback when that
quota is gone: the Finnhub free US earnings calendar (60 calls/min) -
noted here per D-2026-12-26-13, not implemented (FINNHUB_FALLBACK).
"""
import re
from datetime import date, timedelta
from zoneinfo import ZoneInfo

from datafeeder import lists, market
from datafeeder.fetch import Response
from datafeeder.lookup import _clean

BATCH = 50          # symbols per calendar request (keeps the URL short)
ITEM_FIELDS = ("report_date", "period_end", "timing", "estimate", "actual",
               "currency", "fetched_at", "confirmed", "moved_to")
CALENDAR_FIELDS = ("symbol", "report_date", "period_end", "timing",
                   "estimate", "actual", "currency", "market_cap",
                   "num_estimates", "provider", "fetched_at", "confirmed",
                   "moved_to")
# An answer holding fewer than SUSPECT_SHARE of the reports stored for the same
# days (when SUSPECT_MIN_ROWS or more are stored) is taken as cut short and
# marks none of them as gone. A source asked a day at a time is judged for each
# day first, then over the days left (mechanism limits).
SUSPECT_MIN_ROWS = 20
SUSPECT_SHARE = 0.75
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")
# The fallback when the Alpha Vantage daily quota (25 requests/day, free
# tier) is exhausted: the Finnhub free US earnings calendar, 60 calls/min
# (D-2026-12-26-13/-19). A note only: no Finnhub adapter exists in this repo.
FINNHUB_FALLBACK = ("finnhub free US earnings calendar (60 calls/min), "
                    "used when the alphavantage quota is exhausted "
                    "(D-2026-12-26-13/-19); not implemented here")
CALENDAR_CACHE_KEY = "earnings.calendar_cache"


def check_day(text, what: str) -> str:
    """A date as YYYY-MM-DD, else ValueError naming `what`."""
    try:
        if isinstance(text, str) and _DATE_RE.match(text):
            return date.fromisoformat(text).isoformat()
    except ValueError:
        pass
    raise ValueError(f"{what} must be a date as YYYY-MM-DD")


def market_today(store, clock) -> date:
    """Today in the market clock's time zone (`datafeeder market show`)."""
    tz = ZoneInfo(market.stored_clock(store).tz)
    return clock.now().astimezone(tz).date()


def list_symbols(store, name: str) -> list[str]:
    """The active members of the list `name`; ValueError if no such list."""
    if lists.get_list(store, name) is None:
        raise ValueError(f"no list {name!r}; see: datafeeder lists list")
    return [m["symbol"] for m in lists.members(store, name)]


def item(row: dict) -> dict:
    """A stored row as the API, the MCP tool and the CLI show it."""
    return {**{k: row[k] for k in ITEM_FIELDS if k != "confirmed"},
            "confirmed": row.get("unconfirmed_since") is None}


def calendar_item(row: dict) -> dict:
    """A stored row as the calendar API and CLI show it."""
    return {**{k: row.get(k) for k in CALENDAR_FIELDS},
            "confirmed": row.get("unconfirmed_since") is None}


def upcoming(rows, day: str | None, today: str) -> tuple:
    """(confirmed, moved_to) for the next report of one symbol, `day` being
    its first stored date on or after `today` (None: none) and `rows` every
    stored row of it. `confirmed` is that row's (None without one). `moved_to`
    is that row's new date; when it has none, the earliest date from `today`
    on that another stored report was moved to and that comes before `day`
    (so a report whose old date has passed is not lost)."""
    row = next((r for r in rows if r["report_date"] == day), None)
    confirmed = None if row is None else row.get("unconfirmed_since") is None
    if row is not None and row.get("moved_to"):
        return confirmed, row["moved_to"]
    ahead = [r["moved_to"] for r in rows
             if r.get("moved_to") and r["moved_to"] >= today
             and (day is None or r["moved_to"] < day)]
    return confirmed, min(ahead, default=None)


def next_report(store, symbol: str, today: str) -> dict:
    """The next report of `symbol` as the API and the CLI show it."""
    day = store.earnings_next(symbol, today)
    confirmed, moved_to = upcoming(store.read_earnings(symbol), day, today)
    return {"next_report_date": day, "next_report_confirmed": confirmed,
            "next_report_moved_to": moved_to}


def _iter_days(start: str, end: str) -> list[str]:
    d, stop = date.fromisoformat(start), date.fromisoformat(end)
    days = []
    while d <= stop:
        days.append(d.isoformat())
        d += timedelta(days=1)
    return days


def _outside(rows, start: str, end: str) -> list:
    return [r for r in rows if not start <= r["report_date"] <= end]


def _store(store, provider, clock, inside, outside, res) -> None:
    """Write the rows inside the window and mark the stored reports the answer
    places outside it, adding to the counts of `res`. A provider marked
    `calendar_enrich_only` never moves, marks or overwrites what another
    provider stored."""
    enrich = bool(getattr(provider, "calendar_enrich_only", False))
    listed = {(r["symbol"], r["report_date"]) for r in [*inside, *outside]}
    counts = store.earnings_write(
        inside, provider.name, enrich_only=enrich,
        also={(r["symbol"], r["report_date"]) for r in outside})
    for k, v in counts.items():
        res[k] += v
    today = market_today(store, clock).isoformat()
    moved = [
        (old["symbol"], old["report_date"], r["report_date"])
        for r in outside
        for old in store.earnings_elsewhere(r["symbol"], r.get("period_end"),
                                            r["report_date"])
        if old["report_date"] > today
        and (old["symbol"], old["report_date"]) not in listed
        and (not enrich or old["provider"] == provider.name)]
    res["unconfirmed"] += store.earnings_unconfirm(moved)


def _cut_short(stored, listed) -> int | None:
    """How many of the `stored` reports the answer lists, when that is so few
    that it is taken as cut short; else None."""
    found = sum(k in listed for k in stored)
    few = (len(stored) >= SUSPECT_MIN_ROWS
           and found < SUSPECT_SHARE * len(stored))
    return found if few else None


def _mark_gone(store, res, stored, listed, by_day: bool) -> None:
    """Mark the reports of `stored` (confirmed before this collection, on days
    it answered for) that the answer's `listed` (symbol, date) lack. `by_day`:
    each day was its own answer."""
    notes = []
    if by_day:
        days = {}
        for key in stored:
            days.setdefault(key[1], []).append(key)
        short = {}
        for day, keys in sorted(days.items()):
            found = _cut_short(keys, listed)
            if found is not None:
                short[day] = f"{day} lists {found} of {len(keys)}"
        if short:
            notes.append(
                f"{len(short)} day(s) list few of the reports stored for them "
                f"({'; '.join(list(short.values())[:5])}): taken as "
                "incomplete, none of them marked as gone")
            stored = [k for k in stored if k[1] not in short]
    found = _cut_short(stored, listed)
    if found is not None:
        notes.append(
            f"the answer lists {found} of the {len(stored)} reports stored for "
            "those days: taken as incomplete, none marked as gone")
        stored = []
    res["confirmation_skipped"] = "; ".join(notes) or None
    res["unconfirmed"] += store.earnings_unconfirm(
        [(sym, day, None) for sym, day in stored if (sym, day) not in listed])


def collect(symbols, store, provider, fetcher, clock, start: str,
            end: str) -> dict:
    """Fetch the calendar of `symbols` for start..end (inclusive dates, both
    required) and store it. Rows the provider returns outside start..end
    are not stored (counted as skipped). Returns a report: requests, the
    store counts (new, revised, unchanged, moved), skipped entries, the
    symbols with and without rows, and errors (token-free text)."""
    start, end = check_day(start, "from"), check_day(end, "to")
    if start > end:
        raise ValueError("from is after to")
    if not getattr(provider, "supports_earnings", False):
        raise ValueError(f"provider {provider.name} has no earnings calendar")
    res = {"provider": provider.name, "from": start, "to": end,
           "requests": 0, "new": 0, "revised": 0, "unchanged": 0,
           "moved": 0, "skipped": 0, "unconfirmed": 0,
           "symbols_with_rows": [], "symbols_without_rows": [], "errors": []}
    good = []
    for sym in dict.fromkeys(symbols):
        try:
            provider.earnings_codes([sym])
            good.append(sym)
        except Exception as e:      # isolated: the others still run
            res["errors"].append(f"{sym}: {_clean(e, provider.name)}")
    if not good:
        return res
    seen, asked = set(), []
    if getattr(provider, "single_calendar_request", False):
        try:
            codes = provider.earnings_codes(good)
            request = provider.earnings_request(good, start, end)
            res["requests"] += 1
            text = fetcher.fetch(request).text
            rows, skipped = provider.parse_earnings(text, codes)
            asked = list(good)
            inside = [r for r in rows if start <= r["report_date"] <= end]
            res["skipped"] += skipped + len(rows) - len(inside)
            _store(store, provider, clock, inside,
                   _outside(rows, start, end), res)
            seen.update(r["symbol"] for r in inside)
        except Exception as e:
            res["errors"].append(f"{','.join(good)}: "
                                 f"{_clean(e, provider.name)}")
    elif getattr(provider, "earnings_by_day", False):
        codes = provider.earnings_codes(good)
        all_rows, outside = [], []
        any_ok = False
        for day in _iter_days(start, end):
            try:
                request = provider.earnings_day_request(day)
                res["requests"] += 1
                text = fetcher.fetch(request).text
                rows, skipped = provider.parse_earnings(
                    text, codes, report_date=day)
                any_ok = True
            except Exception as e:
                res["errors"].append(f"{day}: {_clean(e, provider.name)}")
                continue
            inside = [r for r in rows if start <= r["report_date"] <= end]
            res["skipped"] += skipped + len(rows) - len(inside)
            all_rows.extend(inside)
            outside.extend(_outside(rows, start, end))
        if any_ok:
            asked = list(good)
            _store(store, provider, clock, all_rows, outside, res)
            seen.update(r["symbol"] for r in all_rows)
    else:
        for i in range(0, len(good), BATCH):
            batch = good[i:i + BATCH]
            try:
                codes = provider.earnings_codes(batch)
                request = provider.earnings_request(batch, start, end)
                res["requests"] += 1
                text = fetcher.fetch(request).text
                rows, skipped = provider.parse_earnings(text, codes)
            except Exception as e:      # one batch failing never stops rest
                res["errors"].append(f"{','.join(batch)}: "
                                     f"{_clean(e, provider.name)}")
                continue
            asked += batch
            inside = [r for r in rows if start <= r["report_date"] <= end]
            res["skipped"] += skipped + len(rows) - len(inside)
            # only the window asked for is stored
            _store(store, provider, clock, inside,
                   _outside(rows, start, end), res)
            seen.update(r["symbol"] for r in inside)
    res["symbols_with_rows"] = [s for s in asked if s in seen]
    res["symbols_without_rows"] = [s for s in asked if s not in seen]
    return res


def collect_calendar(store, provider, fetcher, clock, start: str,
                     end: str) -> dict:
    """Fetch the full earnings calendar across all symbols for start..end
    (`--all`) from a provider with `supports_calendar_earnings`
    (`alphavantage` or `nasdaq`) and store it."""
    start, end = check_day(start, "from"), check_day(end, "to")
    if start > end:
        raise ValueError("from is after to")
    if not getattr(provider, "supports_calendar_earnings", False):
        raise ValueError(
            f"provider {provider.name} does not support full-calendar "
            "earnings report collection (--all)")
    res = {"provider": provider.name, "from": start, "to": end,
           "requests": 0, "new": 0, "revised": 0, "unchanged": 0,
           "moved": 0, "skipped": 0, "unconfirmed": 0,
           "confirmation_skipped": None, "symbols_count": 0, "errors": []}
    all_rows, outside = [], []
    answered = set()    # the days a usable, non-empty answer covered

    def take(rows, skipped):
        inside = [r for r in rows if start <= r["report_date"] <= end]
        res["skipped"] += skipped + len(rows) - len(inside)
        all_rows.extend(inside)
        outside.extend(_outside(rows, start, end))
        return inside

    if getattr(provider, "earnings_by_day", False):
        for day in _iter_days(start, end):
            try:
                request = provider.earnings_day_request(day)
                res["requests"] += 1
                text = fetcher.fetch(request).text
                rows, skipped = provider.parse_earnings(
                    text, None, report_date=day)
            except Exception as e:
                res["errors"].append(f"{day}: {_clean(e, provider.name)}")
                continue
            if take(rows, skipped):
                answered.add(day)
    else:
        try:
            request = provider.earnings_calendar_request(start, end)
            res["requests"] += 1
            text = fetcher.fetch(request).text
            rows, skipped = provider.parse_earnings(text, None)
            if take(rows, skipped):
                answered.update(_iter_days(start, end))
        except Exception as e:
            res["errors"].append(f"{start}..{end}: {_clean(e, provider.name)}")
    if all_rows or outside:
        today = market_today(store, clock).isoformat()
        stored = [k for k in store.earnings_confirmed(
            provider.name, start, end, today) if k[1] in answered]
        _store(store, provider, clock, all_rows, outside, res)
        _mark_gone(store, res, stored, {
            (r["symbol"], r["report_date"]) for r in all_rows
            if r["report_date"] > today and r["report_date"] in answered},
            by_day=bool(getattr(provider, "earnings_by_day", False)))
    res["symbols_count"] = len({r["symbol"] for r in all_rows})
    return res


class _RecordingFetcher:
    """Wraps a fetcher and keeps the text of the last successful answer."""

    def __init__(self, fetcher):
        self._fetcher, self.text = fetcher, None

    def fetch(self, request):
        response = self._fetcher.fetch(request)
        self.text = response.text
        return response


def collect_calendar_daily(store, provider, fetcher, clock, start: str,
                           end: str) -> dict:
    """The daily batch fetch of the full calendar: at most one request per day.
    The first successful single-request answer of the day (market today) is
    cached in the settings keyed by provider and window and reused for the
    rest of the day, so a repeat run costs no API quota (Alpha Vantage free
    tier: 25 requests/day, D-2026-12-26-13/-19). Providers asked a day at a
    time are not cached. Returns the `collect_calendar` report plus `cache`
    ("hit" when the cached answer was stored, "miss" otherwise). Fallback
    when the quota is gone: FINNHUB_FALLBACK (a note, not implemented)."""
    start, end = check_day(start, "from"), check_day(end, "to")
    day = market_today(store, clock).isoformat()
    key = f"{CALENDAR_CACHE_KEY}.{provider.name}.{start}..{end}"
    cached = store.get_setting(key, None)
    single = not getattr(provider, "earnings_by_day", False)
    if single and isinstance(cached, dict) and cached.get("day") == day \
            and isinstance(cached.get("text"), str):
        res = collect_calendar(store, provider, _StaticFetcher(cached["text"]),
                               clock, start, end)
        res["cache"] = "hit"
        res["requests"] = 0        # no HTTP was made: the cached answer was parsed
        return res
    recorder = _RecordingFetcher(fetcher)
    res = collect_calendar(store, provider, recorder, clock, start, end)
    res["cache"] = "miss"
    if single and not res["errors"] and recorder.text is not None:
        store.set_setting(key, {"day": day, "provider": provider.name,
                                "from": start, "to": end, "text": recorder.text},
                          actor="datafeeder", reason="daily calendar cache")
    return res


class _StaticFetcher:
    """Serves one cached answer without any HTTP."""

    def __init__(self, text):
        self.text = text

    def fetch(self, request):
        return Response(200, self.text, {})
