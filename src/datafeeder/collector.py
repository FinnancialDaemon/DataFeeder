"""Collector: for each symbol, fetch daily bars (backfill, then only the new days) and a quote snapshot, and store them.

Ported from the trading system's `collect` without the news and filings steps. One failing symbol (or one failing step
of a symbol) never stops the run; the report lists what failed so the caller can show it.

Re-adjustment: when the payload overlaps stored bars and a few anchor closes differ by more than the
`bars.adjust_tolerance` setting, the whole stored history is rewritten from the payload (see `_bars`).

Incremental rule: the first run for a symbol fetches from `backfill_days` ago (or everything the provider returns when
`backfill_days` is None); later runs fetch from the last stored bar's date INCLUSIVE, so a bar stored mid-session is
fetched again and revised by the provider's final numbers (`INSERT OR REPLACE`).
"""
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

from datafeeder.errors import FeedError
from datafeeder import futures
from datafeeder import settings
from datafeeder.store import MarketStore

TIMEFRAME = "1d"


@dataclass
class Report:
    provider: str = ""
    new_bars: int = 0
    revised_bars: int = 0
    adjustments: list[str] = field(default_factory=list)   # symbols whose history the provider re-adjusted
    quotes: int = 0
    symbols_ok: int = 0
    symbols_failed: int = 0
    refused: list[str] = field(default_factory=list)       # backfill: symbols refused (history re-adjusted, no overlap, nothing stored)
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    @property
    def failed(self) -> bool:
        """Nothing worked at all (every symbol failed): the scheduler backs off. A partial failure keeps the schedule."""
        return self.symbols_failed > 0 and self.symbols_ok == 0

    def summary(self) -> str:
        return (f"{self.new_bars} new bars, {self.revised_bars} revised, {self.quotes} quotes"
                + (f"; re-adjusted: {', '.join(self.adjustments)}" if self.adjustments else "")
                + (f"; {len(self.errors)} errors: {self.errors[0][:200]}" if self.errors else ""))


def collect(symbols, store: MarketStore, provider, fetcher, clock, *, backfill_days: int | None = None,
            kinds=("bars", "quote"), timeframe: str = TIMEFRAME, skip=None) -> Report:
    """`kinds` picks what to fetch per symbol: "bars", "quote" or both (a list level fetches one kind). Each symbol of
    `symbols` is fetched once per call; callers pass a de-duplicated set.
    `skip` maps a kind ("bars"/"quote") to symbols not to fetch for that kind (already collected by a level); a symbol left
    with no step is not counted."""
    skip = skip or {}
    report = Report(provider=provider.name)
    now = clock.now()
    start = (now - timedelta(days=int(backfill_days))).date().isoformat() if backfill_days else None
    for raw in symbols:
        try:
            sym = futures.check_collectable(raw)
        except FeedError as e:
            report.errors.append(str(e))
            report.symbols_failed += 1
            continue
        failed = False
        steps = (("bars", lambda: _bars(sym, store, provider, fetcher, start, report, timeframe, now.date())),
                 ("quote", lambda: _quote(sym, store, provider, fetcher, now, report)))
        todo = [s for s in steps if s[0] in kinds and sym not in skip.get(s[0], ())
                and (s[0] != "quote" or getattr(provider, "quotes", True))]      # a bars-only provider (eodhd) has no quote step
        if not todo:
            continue
        for what, step in todo:
            try:
                step()
            except Exception as e:    # any failure of one step is isolated, whatever its type
                report.errors.append(f"{sym} {what}: {e}")
                failed = True
        if failed:
            report.symbols_failed += 1
        else:
            report.symbols_ok += 1
    return report


def _find_readjustment(stored: list[dict], fetched: dict, tolerance: float) -> dict | None:
    """Compare a few stored bars (oldest, middle, newest) with the same dates in the fetched payload. Returns the
    anchor with the largest relative close difference when it exceeds `tolerance`, else None (also None when no
    anchor date is in the payload: a since-limited provider gives no evidence either way)."""
    stored = [b for b in stored if b["ts"] in fetched]      # only dates both sides have
    if not stored:
        return None
    picks = {stored[0]["ts"], stored[len(stored) // 2]["ts"], stored[-1]["ts"]}
    worst = None
    for b in stored:
        new = fetched[b["ts"]]
        if b["ts"] not in picks or not b["close"] or not new["close"]:
            continue
        diff = abs(new["close"] - b["close"]) / abs(b["close"])
        if diff > tolerance and (worst is None or diff > worst[0]):
            worst = (diff, b, new)
    if worst is None:
        return None
    _, old, new = worst
    return {"anchor_ts": old["ts"], "old_close": old["close"], "new_close": new["close"],
            "ratio": old["close"] / new["close"], "tolerance": tolerance}


def _bars_request(provider, sym, timeframe, since, today):
    """The bars request. A provider with `range_by_days` (Yahoo: it must be told how far back to read) is told how many days
    back from `since` (an ISO date; None = everything); other providers return their whole history and are asked as before."""
    if not getattr(provider, "range_by_days", False):
        return provider.bars_request(sym, timeframe)
    days = None if since is None else max(1, (today - date.fromisoformat(since[:10])).days + 7)
    return provider.bars_request(sym, timeframe, days=days)


def _bars(sym, store, provider, fetcher, start, report, timeframe=TIMEFRAME, today=None) -> None:
    last = store.last_bar_ts(sym, timeframe)
    # First fetch: as far back as the backfill window says. Incremental: back to the oldest stored bar, so a provider that
    # reads by range still overlaps the stored history (the re-adjustment check and its rewrite need that).
    first = None if last is None else store.first_bar_ts(sym, timeframe)
    since = start if last is None else first
    window = getattr(provider, "incremental_window_days", None)
    windowed = False
    if window and last is not None:
        # Bandwidth: only the last `window` days (before the last stored bar; the +7 margin is added by `_bars_request`).
        # A re-adjustment shows in that overlap and then costs one full refetch (below).
        w = (date.fromisoformat(last[:10]) - timedelta(days=int(window))).isoformat()
        if w > first[:10]:
            since, windowed = w, True
    text = fetcher.fetch(_bars_request(provider, sym, timeframe, since, today or datetime.now(timezone.utc).date())).text
    if last is None:
        bars = provider.parse_bars(text, start)
        report.new_bars += len(bars)
        store.append_bars(sym, timeframe, bars, source=provider.name)
        return
    full = provider.parse_bars(text, None)
    bars = [b for b in full if b["ts"] >= last]
    # Re-adjustment check: only bars strictly before `last` (the last bar is legitimately revised while the day is
    # open) and only dates the payload also contains. A payload that is only a window has no overlap and is skipped.
    # Only the dates both sides have can be compared, and only three of them are (oldest, middle, newest), so list the stored
    # dates (one column, no OHLCV) inside the payload's range and read just those three bars.
    fetched = {b["ts"]: b for b in full}
    common = [d for d in store.bar_dates(sym, timeframe, min(fetched, default=last), last) if d in fetched]
    anchors = store.bars_at(sym, timeframe, {common[0], common[len(common) // 2], common[-1]}) if common else []
    event = _find_readjustment(anchors, fetched, settings.adjust_tolerance(store))
    if event is not None:
        if windowed:      # the payload was only a window: ONE full-history refetch (the same request a first fetch makes); a failure raises, nothing stored
            text = fetcher.fetch(_bars_request(provider, sym, timeframe, None, today or datetime.now(timezone.utc).date())).text
            full = provider.parse_bars(text, None)
            bars = [b for b in full if b["ts"] >= last]
        oldest = store.first_bar_ts(sym, timeframe)
        rewrite = [b for b in full if b["ts"] >= oldest]       # keeps the window the user's backfill chose
        changed = store.apply_adjustment(sym, timeframe, rewrite, provider.name, event)
        report.new_bars += sum(1 for b in bars if b["ts"] > last)
        report.revised_bars += max(0, changed - sum(1 for b in bars if b["ts"] > last))
        report.adjustments.append(f"{sym} x{event['ratio']:.4g}")
        return
    previous = {b["ts"]: b for b in store.read_bars(sym, timeframe, start=last, end=last)}
    for b in bars:
        old = previous.get(b["ts"])
        if old is not None and any(old[k] != b[k] for k in ("open", "high", "low", "close", "volume")):
            report.revised_bars += 1
    report.new_bars += sum(1 for b in bars if b["ts"] > last)
    store.append_bars(sym, timeframe, bars, source=provider.name)


def _quote(sym, store, provider, fetcher, now, report) -> None:
    q = provider.parse_quote(fetcher.fetch(provider.quote_request(sym)).text)
    if not q.get("ts"):
        q["ts"] = now.isoformat(timespec="seconds")
    store.append_quote(sym, q)
    report.quotes += 1


class _Refused(Exception):
    pass


def backfill(symbols, store: MarketStore, provider, fetcher, clock, *, days: int | None = None,
             timeframe: str = TIMEFRAME) -> Report:
    """Extend history BACKWARDS for symbols that already have bars: insert only bars strictly older than the earliest stored
    bar (`store.prepend_bars`); nothing stored is revised, overwritten or deleted, quotes are never fetched and no event is
    announced. `days` limits how far back from today (None = everything the provider returns).
    A symbol is REFUSED (reported in `errors` and `refused`, nothing written) when it has no stored bars, when the payload
    does not overlap the stored bars (nothing to verify against), or when any overlapping close differs from the stored one by
    more than `bars.adjust_tolerance` (the provider re-adjusted its history: a split; the user decides what to do)."""
    report = Report(provider=provider.name)
    today = clock.now().date()
    start = (clock.now() - timedelta(days=int(days))).date().isoformat() if days else None
    tolerance = settings.adjust_tolerance(store)
    for raw in symbols:
        sym = raw
        try:
            sym = futures.check_collectable(raw)
            _backfill_one(sym, store, provider, fetcher, start, tolerance, report, timeframe, today)
            report.symbols_ok += 1
        except _Refused as e:
            report.refused.append(sym)
            report.errors.append(f"{sym}: refused: {e}; nothing changed")
            report.symbols_failed += 1
        except Exception as e:      # one symbol never stops the others
            report.errors.append(f"{sym}: {e}")
            report.symbols_failed += 1
    return report


def _backfill_one(sym, store, provider, fetcher, start, tolerance, report, timeframe, today) -> None:
    first, last = store.first_bar_ts(sym, timeframe), store.last_bar_ts(sym, timeframe)
    if first is None:
        raise _Refused("no stored bars (use: collect once SYMBOL, which backfills a new symbol)")
    full = provider.parse_bars(fetcher.fetch(_bars_request(provider, sym, timeframe, start, today)).text, None)
    fetched = {b["ts"]: b for b in full}
    if not any(ts < first for ts in fetched):
        return                                  # the provider has nothing older: nothing to add
    stored = {b["ts"]: b for b in store.read_bars(sym, timeframe, start=first, end=last)}
    common = sorted(stored.keys() & fetched.keys())
    if not common:
        raise _Refused("the provider's data does not overlap the stored bars, so it cannot be checked against them")
    for ts in common:       # every overlapping bar, not just anchors
        old, new = stored[ts]["close"], fetched[ts]["close"]
        if old and new and abs(new - old) / abs(old) > tolerance:
            raise _Refused(f"the provider's history was re-adjusted (close on {ts} is {new:g}, stored {old:g}, ratio {old / new:.4g}, "
                           f"tolerance {tolerance:g}); a split? review it, then rebuild the symbol on purpose")
    older = [b for b in full if b["ts"] < first and (start is None or b["ts"] >= start)]
    report.new_bars += store.prepend_bars(sym, timeframe, older, source=provider.name)
