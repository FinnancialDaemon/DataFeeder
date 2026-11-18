"""Scheduler: a loop that runs due providers, stores new bars and quotes and records per-provider health.

Mechanism only. `providers`, `watchlist` and `levels` (lists.runnable_levels) are callables (or plain values) read on every tick, so the user's choices in
`market.db` (enabled providers, intervals, backfill window, watchlist) take effect without a restart and no policy is
held here. One failing provider (or symbol) never stops the others. Backoff state is in memory only.
"""
import random
import threading
from dataclasses import dataclass
from datetime import timedelta

from datafeeder import market as market_mod
from datafeeder.collector import Report, collect
from datafeeder.errors import FeedError
from datafeeder.lists import legacy_skips
from datafeeder.providers import make_provider
from datafeeder import settings as settings_mod
from datafeeder.settings import valid_interval

BACKOFF_CAP_S = 86400.0      # mechanism limit on retry spacing, not a user preference
JITTER_FRACTION = 0.1
RETRY_S = 300.0             # futures: wait before retrying a failed scheduled fetch (mechanism limit)
STAGGER_S = 2.0             # keys first seen in one tick (a restart) start this far apart instead of all at once (mechanism limit)
PRUNE_EVERY_S = 3600.0      # how often the stored quotes retention (if the user set one) is applied
MAX_TRIES = 3               # futures: attempts per scheduled slot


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
    def __init__(self, store, fetcher, clock, providers, watchlist=None, levels=None, futures=None, *, rng=random.random, market=None, stagger_s: float = 0.0):
        self.store, self.fetcher, self.clock = store, fetcher, clock
        self._providers, self._watchlist, self._levels, self._rng = providers, watchlist, levels, rng
        self._futures = futures                  # callable (or value): futures.plan(store, now) or None
        self._bars_day: dict[str, str] = {}      # futures bars: the local date they last succeeded for
        self._due: dict[str, object] = {}        # provider -> next due datetime
        self._stagger_s = stagger_s              # the daemon passes STAGGER_S; 0 (tests, `collect once`) = everything due runs at once
        self._new_keys = 0                       # keys first seen in this tick (staggered by STAGGER_S each)
        self._pruned_at = None
        self._failures: dict[str, int] = {}
        self._market = market                    # callable now -> market.Phase, or None (no market schedule: nothing is gated)
        self._last_phase: str | None = None
        self._gated: set[str] = set()            # keys whose cadence follows the market phase (quote levels, legacy providers)
        self._fut: dict[tuple[str, str], dict] = {}     # futures fetch slots: (local date, HH:MM) -> {"done", "tries", "next"}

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

    # -- the market phase (market.py): quotes follow it, bars and futures do not --------------------------------------------
    def _phase(self):
        if self._market is None:
            return None
        try:
            return self._market(self.clock.now())
        except Exception as e:      # a broken market setting must not stop collection; it shows up as failing health
            try:
                self.store.record_source_health("market:clock", False, f"{type(e).__name__}: {e}", self.clock.now())
            except Exception:
                pass
            return None

    def _cadence(self, key: str, interval_s: float, gated: bool) -> float | None:
        """The interval that applies now to `key`, or None when the market phase says paused. Ungated keys keep their interval."""
        if not gated:
            return interval_s
        self._gated.add(key)
        phase = self._phase()
        return interval_s if phase is None else market_mod.interval_for(phase, interval_s)

    def _follow_phase(self) -> None:
        """On a phase change, gated keys become due at once (standard speed restored at the lead time; the first after-hours run
        right after the close) instead of waiting out an interval that belonged to the previous phase."""
        phase = self._phase()
        if phase is None:
            return
        if self._last_phase is not None and phase.name != self._last_phase:
            for key in self._gated:
                self._due.pop(key, None)
        self._last_phase = phase.name

    def _due_at(self, key: str, now):
        """When `key` runs next. A key never scheduled yet (the first tick after a restart, or a phase change) starts
        `stagger_s` after the previous new one, so a restart does not fire every provider and level in the same second."""
        if key not in self._due:
            self._due[key] = now + timedelta(seconds=self._new_keys * self._stagger_s)
            self._new_keys += 1
        return self._due[key]

    def due_levels(self) -> list[dict]:
        now = self.clock.now()
        return [p for p in self._level_plans() if valid_interval(p["interval_s"]) and self._due_at(f"level:{p['name']}", now) <= now
                and self._cadence(f"level:{p['name']}", p["interval_s"], p["kind"] != "bars") is not None]

    def due(self) -> list[ProviderConfig]:
        now = self.clock.now()
        return [c for c in self._configs() if c.enabled and valid_interval(c.interval_s) and self._due_at(c.name, now) <= now
                and self._cadence(c.name, c.interval_s, True) is not None]

    def tick(self) -> dict[str, Report]:
        """Run every enabled provider that is due once. Returns a report per provider that ran."""
        self._follow_phase()
        self._new_keys = 0
        symbols = self._watch()
        reports: dict[str, Report] = {}
        for key, run in self._runs(symbols):
            try:
                reports.update(run())
            except Exception as e:      # one provider, level or the futures pass must never abort the rest of the tick
                reports[key] = Report(provider=key, symbols_failed=1, errors=[f"internal error ({type(e).__name__})"])
                try:
                    self._due[key] = self.clock.now() + timedelta(seconds=RETRY_S)     # do not re-run every second
                    self.store.record_source_health(key, False, f"internal error ({type(e).__name__})", self.clock.now())
                except Exception:
                    pass
        self._prune_quotes()
        return reports

    def _prune_quotes(self) -> None:
        """Apply the user's quotes retention, at most once per PRUNE_EVERY_S. With no stored retention nothing is deleted."""
        now = self.clock.now()
        if self._pruned_at is not None and (now - self._pruned_at).total_seconds() < PRUNE_EVERY_S:
            return
        self._pruned_at = now
        try:
            days = settings_mod.quotes_retention_days(self.store)
            if days is not None:
                self.store.prune_quotes((now - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S"))
        except Exception as e:      # housekeeping must not stop collection
            try:
                self.store.record_source_health("quotes:retention", False, f"{type(e).__name__}", now)
            except Exception:
                pass

    def _runs(self, symbols):
        """(key, callable returning {key: Report}) for everything due. Listing what is due can itself fail on a corrupt setting, so
        each source of work is guarded on its own."""
        for build in (lambda: [(c.name, (lambda c=c: {c.name: self.run_provider(c, symbols)})) for c in self.due()],
                      lambda: [(f"level:{p['name']}", (lambda p=p: {f"level:{p['name']}": self.run_level(p)})) for p in self.due_levels()],
                      lambda: [("futures:fetch", self.run_futures)]):
            try:
                yield from build()
            except Exception:
                continue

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
        """The scheduled futures fetches (futures.plan): at each of the user's times (local to the schedule's zone, on its weekdays)
        once per local date, both quotes and daily bars in one pass. A slot whose time has passed runs once even late (a daemon
        restart); a failed one is retried after RETRY_S, at most MAX_TRIES times. `force` (collect once) runs one pass now."""
        plan, out = self._futures_plan(), {}
        if plan is None:
            return out
        now, key = self.clock.now(), "futures:fetch"
        if force:
            slots = [(plan["local_date"], "forced")]
        else:
            self._fut = {k: v for k, v in self._fut.items() if k[0] == plan["local_date"]}      # forget past dates
            slots = [(plan["local_date"], at) for at in plan["due_times"]
                     if not self._fut.get((plan["local_date"], at), {}).get("done")
                     and self._fut.get((plan["local_date"], at), {}).get("next", now) <= now]
        for slot in slots[:1]:                      # one pass covers every slot that is due
            try:
                provider = make_provider(plan["adapter"])
                rep = collect(plan["symbols"], self.store, provider, self.fetcher, self.clock,
                              backfill_days=plan.get("backfill_days"), kinds=("bars", "quote"))
            except FeedError as e:
                rep = Report(symbols_failed=1, errors=[str(e)])
            rep.provider = key
            if not force:
                for at in plan["due_times"]:
                    st = self._fut.setdefault((plan["local_date"], at), {"done": False, "tries": 0})
                    if st["done"] or st.get("next", now) > now:
                        continue
                    st["tries"] += 1
                    if not rep.failed or st["tries"] >= MAX_TRIES:
                        st["done"] = True
                    else:
                        st["next"] = now + timedelta(seconds=RETRY_S)
            try:
                self.store.record_source_health(key, rep.ok, rep.summary(), now)
            except Exception:
                pass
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
        self._finish(key, self._cadence(key, plan["interval_s"], plan["kind"] != "bars") or plan["interval_s"], rep, plan["symbols"], now)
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
        self._finish(cfg.name, self._cadence(cfg.name, cfg.interval_s, True) or cfg.interval_s, rep, symbols, now)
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
