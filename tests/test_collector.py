"""Collector and scheduler: backfill then incremental, revisions, failure isolation, schedule and backoff."""
import json
from datetime import timedelta

import pytest

from datafeeder.clock import FakeClock
from datafeeder.collector import collect
from datafeeder.crawler import ProviderConfig, Scheduler
from datafeeder.errors import FeedError
from datafeeder.fetch import Response
from datafeeder.providers import CboeProvider
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
QUOTE = {"timestamp": "2026-01-05 12:00:00", "data": {"current_price": 11.2, "bid": 11.1, "ask": 11.3, "volume": 5,
                                                       "prev_day_close": 11, "last_trade_time": "2026-01-05T11:59:00"}}


def chart(*rows):
    return {"data": [{"date": d, "open": c - 1, "high": c + 1, "low": c - 2, "close": c, "volume": 100} for d, c in rows]}


class FakeFetcher:
    """Answers Cboe URLs from a dict symbol -> chart; a symbol mapped to an Exception raises it; absent = 404 error."""

    def __init__(self, charts, quotes=None):
        self.charts, self.quotes, self.calls = charts, quotes or {}, []

    def fetch(self, req):
        self.calls.append(req.url)
        sym = req.url.rsplit("/", 1)[1].removesuffix(".json")
        source = self.charts if "/charts/" in req.url else self.quotes
        if sym not in source:
            raise FeedError(f"{req.url}: HTTP 404")
        value = source[sym]
        if isinstance(value, Exception):
            raise value
        return Response(200, json.dumps(value), {})


@pytest.fixture
def env(tmp_path):
    clock = FakeClock()
    store = MarketStore(tmp_path / "market.db", clock)
    yield clock, store
    store.close()


def test_first_run_backfills_and_a_quote_is_stored(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2025-06-01", 5), ("2025-12-20", 9), ("2026-01-02", 10), ("2026-01-05", 11))}, {"AAA": QUOTE})
    rep = collect(["AAA"], store, CboeProvider(), f, clock, backfill_days=30)       # FakeClock is 2026-01-05
    assert (rep.new_bars, rep.revised_bars, rep.quotes, rep.symbols_ok, rep.ok) == (3, 0, 1, 1, True)
    assert [b["ts"] for b in store.read_bars("AAA")] == ["2025-12-20", "2026-01-02", "2026-01-05"]   # 2025-06-01 is before the window
    assert store.last_quote("AAA")["price"] == 11.2


def test_backfill_window_edges(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2025-12-05", 1), ("2025-12-06", 2), ("2026-01-05", 3))}, {"AAA": QUOTE})
    collect(["AAA"], store, CboeProvider(), f, clock, backfill_days=30)             # start = 2025-12-06, inclusive
    assert [b["ts"] for b in store.read_bars("AAA")] == ["2025-12-06", "2026-01-05"]


def test_no_backfill_window_takes_everything_the_provider_returns(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2015-01-02", 1), ("2026-01-05", 3))}, {"AAA": QUOTE})
    rep = collect(["AAA"], store, CboeProvider(), f, clock)
    assert rep.new_bars == 2 and len(store.read_bars("AAA")) == 2


def test_incremental_run_adds_new_days_and_revises_the_last_bar(env):
    clock, store = env
    p = CboeProvider()
    first = FakeFetcher({"AAA": chart(("2026-01-02", 10), ("2026-01-05", 11))}, {"AAA": QUOTE})
    collect(["AAA"], store, p, first, clock)
    same = collect(["AAA"], store, p, first, clock)
    assert (same.new_bars, same.revised_bars) == (0, 0)                             # nothing changed: idempotent
    later = FakeFetcher({"AAA": chart(("2026-01-02", 10), ("2026-01-05", 11.5), ("2026-01-06", 12))}, {"AAA": QUOTE})
    rep = collect(["AAA"], store, p, later, clock, backfill_days=3)                 # window ignored once bars exist
    assert (rep.new_bars, rep.revised_bars) == (1, 1)
    rows = store.read_bars("AAA")
    assert [(b["ts"], b["close"]) for b in rows] == [("2026-01-02", 10.0), ("2026-01-05", 11.5), ("2026-01-06", 12.0)]


def test_old_bars_are_never_rewritten_after_the_first_run(env):
    clock, store = env
    p = CboeProvider()
    collect(["AAA"], store, p, FakeFetcher({"AAA": chart(("2026-01-02", 10), ("2026-01-05", 11))}, {"AAA": QUOTE}), clock)
    collect(["AAA"], store, p, FakeFetcher({"AAA": chart(("2026-01-02", 99), ("2026-01-05", 11))}, {"AAA": QUOTE}), clock)
    assert store.read_bars("AAA")[0]["close"] == 10.0                               # only the last bar is refreshed


def test_one_failing_symbol_never_stops_the_run(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2026-01-05", 11)), "CCC": chart(("2026-01-05", 7)), "BBB": RuntimeError("boom")},
                    {"AAA": QUOTE, "CCC": QUOTE, "BBB": QUOTE})
    rep = collect(["AAA", "BBB", "CCC", "bad symbol"], store, CboeProvider(), f, clock)
    assert (rep.symbols_ok, rep.symbols_failed, rep.new_bars, rep.quotes) == (2, 2, 2, 3)   # BBB's quote still worked
    assert any("BBB bars: boom" in e for e in rep.errors) and any("invalid symbol" in e for e in rep.errors)
    assert not rep.ok and not rep.failed                                            # partial: schedule unchanged
    assert store.last_bar_ts("CCC") == "2026-01-05" and store.last_bar_ts("BBB") is None


def test_unreadable_data_and_bad_quote_are_errors_not_crashes(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2026-01-05", 11))}, {"AAA": {"data": {}}})
    rep = collect(["AAA"], store, CboeProvider(), f, clock)
    assert rep.new_bars == 1 and rep.quotes == 0 and any("AAA quote" in e for e in rep.errors)
    assert store.last_quote("AAA") is None


def test_a_quote_without_a_time_gets_the_collection_time(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2026-01-05", 11))}, {"AAA": {"data": {"current_price": 4.0}}})
    collect(["AAA"], store, CboeProvider(), f, clock)
    assert store.last_quote("AAA")["ts"] == "2026-01-05T14:30:00+00:00"


# ---- scheduler ---------------------------------------------------------------------------------------------------------
def cfg(**kw):
    return {"name": "cboe", "adapter": "cboe", "interval_s": 600, "backfill_days": None, "enabled": True, **kw}


def sched(env, providers, fetcher, watch=("AAA",)):
    clock, store = env
    return Scheduler(store, fetcher, clock, providers, list(watch), rng=lambda: 0.0)


def test_nothing_runs_when_nothing_is_enabled(env):
    f = FakeFetcher({"AAA": chart(("2026-01-05", 1))}, {"AAA": QUOTE})
    s = sched(env, [cfg(enabled=False)], f)
    assert s.tick() == {} and f.calls == []
    assert sched(env, [], f).tick() == {}


def test_tick_runs_when_due_then_waits_for_the_interval(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2026-01-05", 1))}, {"AAA": QUOTE})
    s = sched(env, [cfg()], f)
    assert list(s.tick()) == ["cboe"] and len(f.calls) == 2
    assert s.tick() == {}
    clock.advance(seconds=599)
    assert s.tick() == {}
    clock.advance(seconds=1)
    assert list(s.tick()) == ["cboe"]
    h = store.source_health()[0]
    assert h["source"] == "cboe" and h["ok"] and "quotes" in h["detail"]


def test_settings_are_re_read_every_tick(env):
    clock, store = env
    f = FakeFetcher({"AAA": chart(("2026-01-05", 1)), "BBB": chart(("2026-01-05", 2))}, {"AAA": QUOTE, "BBB": QUOTE})
    providers, watch = [], ["AAA"]
    s = Scheduler(store, f, clock, lambda: providers, lambda: watch, rng=lambda: 0.0)
    assert s.tick() == {}
    providers.append(cfg())
    assert s.tick()["cboe"].symbols_ok == 1
    watch.append("BBB")
    clock.advance(seconds=600)
    assert s.tick()["cboe"].symbols_ok == 2


def test_total_failure_backs_off_and_partial_failure_does_not(env):
    clock, store = env
    f = FakeFetcher({}, {})
    s = sched(env, [cfg()], f)
    assert s.tick()["cboe"].failed
    clock.advance(seconds=600)
    assert s.tick() == {}                                                           # interval doubled: not due after 600s
    clock.advance(seconds=600)
    assert s.tick()["cboe"].failed
    clock.advance(seconds=1200)
    assert s.tick() == {}                                                           # now 4x
    h = store.source_health()[0]
    assert h["ok"] is False and h["consecutive_failures"] == 2
    f.charts["AAA"], f.quotes["AAA"] = chart(("2026-01-05", 1)), QUOTE
    clock.advance(seconds=1200)
    assert s.tick()["cboe"].ok
    clock.advance(seconds=600)
    assert list(s.tick()) == ["cboe"]                                               # recovered: normal schedule again
    assert store.source_health()[0]["consecutive_failures"] == 0


def test_backoff_is_capped(env):
    clock, store = env
    s = sched(env, [cfg(interval_s=80000)], FakeFetcher({}, {}))
    s.tick(); clock.advance(seconds=80000 * 2); s.tick(); clock.advance(seconds=86400 * 1.2); s.tick()
    assert s._due["cboe"] - clock.now() <= timedelta(seconds=86400 * 1.1)


def test_unknown_adapter_is_a_failed_run_not_a_crash(env):
    s = sched(env, [cfg(adapter="nope")], FakeFetcher({}, {}))
    rep = s.tick()["cboe"]
    assert rep.failed and "unknown provider adapter" in rep.errors[0]
    assert env[1].source_health()[0]["ok"] is False


def test_empty_watchlist_is_ok_and_says_so(env):
    s = sched(env, [cfg()], FakeFetcher({}, {}), watch=[])
    assert s.tick()["cboe"].ok
    assert "no symbols watched" in env[1].source_health()[0]["detail"]


def test_collect_once_ignores_the_schedule_and_can_override_symbols(env):
    f = FakeFetcher({"AAA": chart(("2026-01-05", 1)), "ZZZ": chart(("2026-01-05", 2))}, {"AAA": QUOTE, "ZZZ": QUOTE})
    s = sched(env, [cfg(), cfg(name="other", enabled=False)], f)
    s.tick()
    assert list(s.collect_once()) == ["cboe"]                                        # not due, still runs
    assert list(s.collect_once(["ZZZ"])) == ["cboe"] and env[1].last_bar_ts("ZZZ") == "2026-01-05"


def test_provider_config_parsing():
    c = ProviderConfig.from_dict({"name": "n", "adapter": "cboe", "interval_s": "60", "backfill_days": 0})
    assert (c.interval_s, c.backfill_days, c.enabled) == (60.0, None, False)
    assert ProviderConfig.from_dict({"name": "n", "adapter": "cboe", "interval_s": 5, "backfill_days": 9, "enabled": True}).backfill_days == 9
