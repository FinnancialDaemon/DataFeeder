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
"""
import re
from datetime import date, timedelta
from zoneinfo import ZoneInfo

from datafeeder import lists, market
from datafeeder.lookup import _clean

BATCH = 50          # symbols per calendar request (keeps the URL short)
ITEM_FIELDS = ("report_date", "period_end", "timing", "estimate", "actual",
               "currency", "fetched_at")
CALENDAR_FIELDS = ("symbol", "report_date", "period_end", "timing",
                   "estimate", "actual", "currency", "market_cap",
                   "num_estimates", "provider", "fetched_at")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")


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
    return {k: row[k] for k in ITEM_FIELDS}


def calendar_item(row: dict) -> dict:
    """A stored row as the calendar API and CLI show it."""
    return {k: row.get(k) for k in CALENDAR_FIELDS}


def _iter_days(start: str, end: str) -> list[str]:
    d, stop = date.fromisoformat(start), date.fromisoformat(end)
    days = []
    while d <= stop:
        days.append(d.isoformat())
        d += timedelta(days=1)
    return days


def _writer(store, provider):
    """`earnings_write` for this provider: one marked `calendar_enrich_only`
    never moves or overwrites what another provider stored."""
    enrich = bool(getattr(provider, "calendar_enrich_only", False))
    return lambda rows: store.earnings_write(rows, provider.name,
                                             enrich_only=enrich)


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
           "moved": 0, "skipped": 0, "symbols_with_rows": [],
           "symbols_without_rows": [], "errors": []}
    good = []
    for sym in dict.fromkeys(symbols):
        try:
            provider.earnings_codes([sym])
            good.append(sym)
        except Exception as e:      # isolated: the others still run
            res["errors"].append(f"{sym}: {_clean(e, provider.name)}")
    if not good:
        return res
    write = _writer(store, provider)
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
            counts = write(inside)
            for k, v in counts.items():
                res[k] += v
            seen.update(r["symbol"] for r in inside)
        except Exception as e:
            res["errors"].append(f"{','.join(good)}: "
                                 f"{_clean(e, provider.name)}")
    elif getattr(provider, "earnings_by_day", False):
        codes = provider.earnings_codes(good)
        all_rows = []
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
        if any_ok:
            asked = list(good)
            counts = write(all_rows)
            for k, v in counts.items():
                res[k] += v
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
            rows = inside               # only the window asked for is stored
            counts = write(rows)
            for k, v in counts.items():
                res[k] += v
            seen.update(r["symbol"] for r in rows)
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
            "earnings collection (--all)")
    res = {"provider": provider.name, "from": start, "to": end,
           "requests": 0, "new": 0, "revised": 0, "unchanged": 0,
           "moved": 0, "skipped": 0, "symbols_count": 0, "errors": []}
    all_rows = []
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
            inside = [r for r in rows if start <= r["report_date"] <= end]
            res["skipped"] += skipped + len(rows) - len(inside)
            all_rows.extend(inside)
    else:
        try:
            request = provider.earnings_calendar_request(start, end)
            res["requests"] += 1
            text = fetcher.fetch(request).text
            rows, skipped = provider.parse_earnings(text, None)
            inside = [r for r in rows if start <= r["report_date"] <= end]
            res["skipped"] += skipped + len(rows) - len(inside)
            all_rows.extend(inside)
        except Exception as e:
            res["errors"].append(f"{start}..{end}: {_clean(e, provider.name)}")
    if all_rows:
        counts = _writer(store, provider)(all_rows)
        for k, v in counts.items():
            res[k] += v
    res["symbols_count"] = len({r["symbol"] for r in all_rows})
    return res
