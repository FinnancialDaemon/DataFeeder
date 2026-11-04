"""Scheduler: a loop that runs due providers, stores new bars and quotes and records per-provider health.

Mechanism only. `providers` and `watchlist` are callables (or plain values) read on every tick, so the user's choices in
`market.db` (enabled providers, intervals, backfill window, watchlist) take effect without a restart and no policy is
held here. One failing provider (or symbol) never stops the others. Backoff state is in memory only.
"""
import random
import threading
from dataclasses import dataclass
from datetime import timedelta

from datafeeder.collector import Report, collect
from datafeeder.errors import FeedError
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
    def __init__(self, store, fetcher, clock, providers, watchlist=None, *, rng=random.random):
        self.store, self.fetcher, self.clock = store, fetcher, clock
        self._providers, self._watchlist, self._rng = providers, watchlist, rng
        self._due: dict[str, object] = {}        # provider -> next due datetime
        self._failures: dict[str, int] = {}

    def _configs(self) -> list[ProviderConfig]:
        raw = self._providers() if callable(self._providers) else self._providers
        return [c if isinstance(c, ProviderConfig) else ProviderConfig.from_dict(c) for c in raw]

    def _watch(self) -> list[str]:
        w = self._watchlist() if callable(self._watchlist) else self._watchlist
        return list(w or [])

    def due(self) -> list[ProviderConfig]:
        now = self.clock.now()
        return [c for c in self._configs() if c.enabled and c.interval_s > 0 and self._due.get(c.name, now) <= now]

    def tick(self) -> dict[str, Report]:
        """Run every enabled provider that is due once. Returns a report per provider that ran."""
        symbols = self._watch()
        return {cfg.name: self.run_provider(cfg, symbols) for cfg in self.due()}

    def collect_once(self, symbols=None) -> dict[str, Report]:
        """Run every enabled provider now, ignoring the schedule (the CLI's `collect once`). `symbols` replaces the
        watchlist for this run."""
        symbols = list(symbols) if symbols else self._watch()
        return {c.name: self.run_provider(c, symbols) for c in self._configs() if c.enabled}

    def run_provider(self, cfg: ProviderConfig, symbols: list[str]) -> Report:
        now = self.clock.now()
        try:
            provider = make_provider(cfg.adapter)
            rep = collect(symbols, self.store, provider, self.fetcher, self.clock, backfill_days=cfg.backfill_days)
            rep.provider = cfg.name
        except FeedError as e:
            rep = Report(provider=cfg.name, symbols_failed=1, errors=[str(e)])
        self._finish(cfg, rep, symbols, now)
        return rep

    def _finish(self, cfg: ProviderConfig, rep: Report, symbols, now) -> None:
        if rep.failed:
            self._failures[cfg.name] = self._failures.get(cfg.name, 0) + 1
            delay = min(cfg.interval_s * 2 ** self._failures[cfg.name], BACKOFF_CAP_S)
        else:
            self._failures[cfg.name] = 0
            delay = cfg.interval_s
        self._due[cfg.name] = now + timedelta(seconds=delay * (1 + JITTER_FRACTION * self._rng()))
        detail = rep.summary() if symbols else "no symbols watched (datafeeder watch add SYMBOL)"
        try:
            self.store.record_source_health(cfg.name, rep.ok, detail, now)
        except Exception:    # health reporting must not stop the run
            pass

    def run_forever(self, stop: threading.Event, poll_s: float = 1.0) -> None:
        while not stop.is_set():
            self.tick()
            stop.wait(poll_s)
