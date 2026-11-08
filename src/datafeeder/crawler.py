"""Scheduler: a loop that runs due providers, stores new bars and quotes and records per-provider health.

Mechanism only. `providers`, `watchlist` and `levels` (lists.runnable_levels) are callables (or plain values) read on every tick, so the user's choices in
`market.db` (enabled providers, intervals, backfill window, watchlist) take effect without a restart and no policy is
held here. One failing provider (or symbol) never stops the others. Backoff state is in memory only.
"""
import random
import threading
from dataclasses import dataclass
from datetime import timedelta

from datafeeder.collector import Report, collect
from datafeeder.errors import FeedError
from datafeeder.lists import legacy_skips
from datafeeder.providers import make_provider

BACKOFF_CAP_S = 86400.0      # mechanism limit on retry spacing, not a user preference
JITTER_FRACTION = 0.1


@dataclass
class ProviderConfig:
    name: str
    adapter: str
    interval_s: float
    backfill_days: int | None = None     # None = everything the provider returns on the first run
    enabled: bool = False                # nothing is enabled until the user says so

    @classmethod
    def from_dict(cls, d: dict) -> "ProviderConfig":
        days = d.get("backfill_days")
        return cls(d["name"], d["adapter"], float(d.get("interval_s", 0)), int(days) if days else None, bool(d.get("enabled", False)))


class Scheduler:
    def __init__(self, store, fetcher, clock, providers, watchlist=None, levels=None, futures=None, *, rng=random.random):
        self.store, self.fetcher, self.clock = store, fetcher, clock
        self._providers, self._watchlist, self._levels, self._rng = providers, watchlist, levels, rng
        self._futures = futures                  # callable (or value): futures.plan(store, now) or None
        self._bars_day: dict[str, str] = {}      # futures bars: the local date they last succeeded for
        self._due: dict[str, object] = {}        # provider -> next due datetime
        self._failures: dict[str, int] = {}

    def _configs(self) -> list[ProviderConfig]:
        raw = self._providers() if callable(self._providers) else self._providers
        return [c if isinstance(c, ProviderConfig) else ProviderConfig.from_dict(c) for c in raw]

    def _watch(self) -> list[str]:
        w = self._watchlist() if callable(self._watchlist) else self._watchlist
        return list(w or [])

    def _level_plans(self) -> list[dict]:
        """The levels that collect now (lists.runnable_levels): name, provider, adapter, kind, timeframe, interval_s,
        symbols (the union of its lists, each once) and the provider's backfill window."""
        raw = self._levels() if callable(self._levels) else self._levels
        return list(raw or [])

    def due_levels(self) -> list[dict]:
        now = self.clock.now()
        return [p for p in self._level_plans() if p["interval_s"] > 0 and self._due.get(f"level:{p['name']}", now) <= now]

    def due(self) -> list[ProviderConfig]:
        now = self.clock.now()
        return [c for c in self._configs() if c.enabled and c.interval_s > 0 and self._due.get(c.name, now) <= now]

    def tick(self) -> dict[str, Report]:
        """Run every enabled provider that is due once. Returns a report per provider that ran."""
        symbols = self._watch()
        reports = {cfg.name: self.run_provider(cfg, symbols) for cfg in self.due()}
        reports.update({f"level:{p['name']}": self.run_level(p) for p in self.due_levels()})
        reports.update(self.run_futures())
        return reports

    def _futures_plan(self) -> dict | None:
        try:
            plan = self._futures(self.clock.now()) if callable(self._futures) else self._futures
        except Exception as e:      # a broken futures setting must not stop stocks; it shows up as failing health
            try:
                self.store.record_source_health("futures:plan", False, f"{type(e).__name__}: {e}", self.clock.now())
            except Exception:
                pass
            return None
        return plan or None

    def run_futures(self, force: bool = False) -> dict[str, Report]:
        """The overnight futures schedule (futures.plan). Quotes: inside the user's window, every `interval_s`. Bars: once per
        local date, from `bars_at` on, retried at the interval until one run works. `force` (collect once) ignores window and
        clock and runs both kinds now."""
        plan, out = self._futures_plan(), {}
        if plan is None:
            return out
        now = self.clock.now()
        for kind, key, kinds in (("quotes", "futures:quotes", ("quote",)), ("bars", "futures:bars", ("bars",))):
            if kind == "quotes":
                ready = plan["in_window"]
            else:
                ready = plan["bars_due"] and self._bars_day.get(key) != plan["local_date"]
            if not force and not (ready and self._due.get(key, now) <= now):
                continue
            try:
                provider = make_provider(plan["adapter"])
                rep = collect(plan["symbols"], self.store, provider, self.fetcher, self.clock,
                              backfill_days=plan.get("backfill_days"), kinds=kinds)
            except FeedError as e:
                rep = Report(symbols_failed=1, errors=[str(e)])
            rep.provider = key
            if kind == "bars" and rep.symbols_ok:      # a contract that fails (not listed yet) is reported, not retried all day for the rest
                self._bars_day[key] = plan["local_date"]
            self._finish(key, plan["interval_s"], rep, plan["symbols"], now)
            out[key] = rep
        return out

    def collect_once(self, symbols=None, level=None) -> dict[str, Report]:
        """Run now, ignoring the schedule (the CLI's `collect once`). Default: every enabled provider on the watchlist
        and every level that collects (a provider with no legacy interval is enabled for levels only and is not run on the
        watchlist). `symbols` replaces the watchlist for the provider runs and skips the levels;
        `level` runs only that level."""
        if level is not None:
            return {f"level:{p['name']}": self.run_level(p) for p in self._level_plans() if p["name"] == level}
        symbols_given = bool(symbols)
        symbols = list(symbols) if symbols else self._watch()
        reports = {c.name: self.run_provider(c, symbols, not symbols_given) for c in self._configs() if c.enabled and (c.interval_s > 0 or symbols_given)}
        if not symbols_given:
            reports.update({f"level:{p['name']}": self.run_level(p) for p in self._level_plans()})
            reports.update(self.run_futures(force=True))
        return reports

    def run_level(self, plan: dict) -> Report:
        """One cycle of a level: its symbols (already the union of its lists, each once), one kind of data."""
        now = self.clock.now()
        key = f"level:{plan['name']}"
        kinds = ("bars",) if plan["kind"] == "bars" else ("quote",)
        try:
            provider = make_provider(plan["adapter"])
            rep = collect(plan["symbols"], self.store, provider, self.fetcher, self.clock,
                          backfill_days=plan.get("backfill_days"), kinds=kinds, timeframe=plan.get("timeframe") or "1d")
        except FeedError as e:
            rep = Report(symbols_failed=1, errors=[str(e)])
        rep.provider = key
        self._finish(key, plan["interval_s"], rep, plan["symbols"], now)
        return rep

    def run_provider(self, cfg: ProviderConfig, symbols: list[str], dedupe: bool = True) -> Report:
        now = self.clock.now()
        try:
            provider = make_provider(cfg.adapter)
            skip = legacy_skips(self._level_plans(), cfg.name) if dedupe else None    # symbols a collecting level already fetches
            rep = collect(symbols, self.store, provider, self.fetcher, self.clock, backfill_days=cfg.backfill_days, skip=skip)
            rep.provider = cfg.name
        except FeedError as e:
            rep = Report(provider=cfg.name, symbols_failed=1, errors=[str(e)])
        self._finish(cfg.name, cfg.interval_s, rep, symbols, now)
        return rep

    def _finish(self, key: str, interval_s: float, rep: Report, symbols, now) -> None:
        """Schedule the next run of `key` (a provider name or `level:NAME`) and record its health under that name."""
        if rep.failed:
            self._failures[key] = self._failures.get(key, 0) + 1
            delay = min(interval_s * 2 ** self._failures[key], BACKOFF_CAP_S)
        else:
            self._failures[key] = 0
            delay = interval_s
        self._due[key] = now + timedelta(seconds=delay * (1 + JITTER_FRACTION * self._rng()))
        detail = rep.summary() if symbols else "no symbols watched (datafeeder watch add SYMBOL)"
        try:
            self.store.record_source_health(key, rep.ok, detail, now)
        except Exception:    # health reporting must not stop the run
            pass

    def run_forever(self, stop: threading.Event, poll_s: float = 1.0) -> None:
        while not stop.is_set():
            self.tick()
            stop.wait(poll_s)
