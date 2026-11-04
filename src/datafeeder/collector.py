"""Collector: for each symbol, fetch daily bars (backfill, then only the new days) and a quote snapshot, and store them.

Ported from the trading system's `collect` without the news and filings steps. One failing symbol (or one failing step
of a symbol) never stops the run; the report lists what failed so the caller can show it.

Incremental rule: the first run for a symbol fetches from `backfill_days` ago (or everything the provider returns when
`backfill_days` is None); later runs fetch from the last stored bar's date INCLUSIVE, so a bar stored mid-session is
fetched again and revised by the provider's final numbers (`INSERT OR REPLACE`).
"""
from dataclasses import dataclass, field
from datetime import timedelta

from datafeeder.errors import FeedError
from datafeeder.fetch import check_symbol
from datafeeder.store import MarketStore

TIMEFRAME = "1d"


@dataclass
class Report:
    provider: str = ""
    new_bars: int = 0
    revised_bars: int = 0
    quotes: int = 0
    symbols_ok: int = 0
    symbols_failed: int = 0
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
                + (f"; {len(self.errors)} errors: {self.errors[0][:200]}" if self.errors else ""))


def collect(symbols, store: MarketStore, provider, fetcher, clock, *, backfill_days: int | None = None) -> Report:
    report = Report(provider=provider.name)
    now = clock.now()
    start = (now - timedelta(days=int(backfill_days))).date().isoformat() if backfill_days else None
    for raw in symbols:
        try:
            sym = check_symbol(raw)
        except FeedError as e:
            report.errors.append(str(e))
            report.symbols_failed += 1
            continue
        failed = False
        for what, step in (("bars", lambda: _bars(sym, store, provider, fetcher, start, report)),
                           ("quote", lambda: _quote(sym, store, provider, fetcher, now, report))):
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


def _bars(sym, store, provider, fetcher, start, report) -> None:
    last = store.last_bar_ts(sym, TIMEFRAME)
    since = last or start
    bars = provider.parse_bars(fetcher.fetch(provider.bars_request(sym, TIMEFRAME)).text, since)
    if last is not None:
        previous = {b["ts"]: b for b in store.read_bars(sym, TIMEFRAME, start=last, end=last)}
        for b in bars:
            old = previous.get(b["ts"])
            if old is not None and any(old[k] != b[k] for k in ("open", "high", "low", "close", "volume")):
                report.revised_bars += 1
    report.new_bars += sum(1 for b in bars if last is None or b["ts"] > last)
    store.append_bars(sym, TIMEFRAME, bars)


def _quote(sym, store, provider, fetcher, now, report) -> None:
    q = provider.parse_quote(fetcher.fetch(provider.quote_request(sym)).text)
    if not q.get("ts"):
        q["ts"] = now.isoformat(timespec="seconds")
    store.append_quote(sym, q)
    report.quotes += 1
