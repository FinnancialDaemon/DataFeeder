"""Second hardening pass: per-host spacing, quotes retention and latest_quote, collector anchors, pidfile, small API/CLI/auth items."""
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import respx

from datafeeder import cli as df_cli, daemon, settings
from datafeeder.api import FeederApp, FeederContext
from datafeeder.auth import AuthError, AuthStore
from datafeeder.clock import FakeClock
from datafeeder.collector import collect
from datafeeder.config import get_instance
from datafeeder.crawler import ProviderConfig, Scheduler
from datafeeder.errors import FeedError
from datafeeder.fetch import HttpFetcher, Request
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
T0 = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)


def bar(ts, close):
    return {"ts": ts, "open": close - 1, "high": close + 1, "low": close - 2, "close": close, "volume": 1000.0}


def quote(ts, source="cboe", price=1.0):
    return {"ts": ts, "source": source, "price": price, "bid": None, "ask": None, "volume": 1.0, "prev_close": 1.0}


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, clock=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)), clock=clock or FakeClock())
    return code, "\n".join(lines)


# ---- 6: per-host spacing -------------------------------------------------------------------------------------------
def test_min_interval_setting_has_a_labelled_example_seed_and_validates(inst):
    code, text = cli(inst, "min-interval", "show")
    assert code == 0 and "example default" in text and "not a recommendation" in text
    for bad in ("nan", "inf", "-1", "x", "99999"):
        assert cli(inst, "min-interval", "set", bad)[0] == 2
    assert cli(inst, "min-interval", "set", "2.5")[0] == 0
    assert "example" not in cli(inst, "min-interval", "show")[1]
    s = MarketStore(inst.market_db, FakeClock())
    assert settings.min_interval(s) == 2.5
    s.set_setting(settings.MIN_INTERVAL_KEY, float("nan"), actor="t", reason="t")
    assert settings.min_interval(s) == settings.EXAMPLE_MIN_INTERVAL        # a corrupt value falls back
    s.close()


def test_daemon_fetcher_uses_the_stored_spacing_closes_the_old_client_and_keeps_timing(inst):
    store = MarketStore(inst.market_db, FakeClock())
    cfg = daemon.StoreSettings(store)
    f = cfg.fetcher()
    assert f._min_interval == settings.EXAMPLE_MIN_INTERVAL
    f._last["h.test"] = 123.0
    store.set_setting(settings.MIN_INTERVAL_KEY, 7.0, actor="t", reason="t")
    g = cfg.fetcher()
    assert g is not f and g._min_interval == 7.0
    assert f.client.is_closed and not g.client.is_closed
    assert g._last["h.test"] == 123.0                                       # no burst after a rebuild
    assert cfg.fetcher() is g
    store.close()
    g.close()


def test_an_injected_client_is_not_closed_by_the_fetcher():
    c = httpx.Client()
    HttpFetcher([], client=c).close()
    assert not c.is_closed
    c.close()


def test_scheduler_staggers_the_first_runs_after_a_restart(store_kind, make_store):
    clock, store = FakeClock(), None
    store = make_store(store_kind, clock)
    ran = []
    cfgs = [ProviderConfig(n, "cboe", 3600.0, None, True) for n in ("a", "b", "c")]
    s = Scheduler(store, None, clock, cfgs, [], stagger_s=2.0, rng=lambda: 0)
    assert [c.name for c in s.due()] == ["a"]
    clock.advance(seconds=2.5)
    assert [c.name for c in s.due()] == ["a", "b"]
    clock.advance(seconds=2)
    assert [c.name for c in s.due()] == ["a", "b", "c"]
    s0 = Scheduler(store, None, FakeClock(), cfgs, [])                      # default (tests, collect once): all at once
    assert len(s0.due()) == 3


# ---- 7: quotes retention and latest_quote ----------------------------------------------------------------------------
def test_latest_quote_tracks_the_newest_quote_and_summary_uses_it(store_kind, make_store):
    store = make_store(store_kind)
    store.append_quote("AAA", quote("2026-11-03T10:00:00", price=1))
    store.append_quote("AAA", quote("2026-11-03T11:00:00", price=2))
    store.append_quote("AAA", quote("2026-11-03T09:00:00", price=0.5))      # older: must not replace
    assert store.last_quote("AAA")["price"] == 2
    store.append_quote("AAA", quote("2026-11-03T11:00:00", source="a", price=3))   # tie on ts: smaller source name wins
    assert store.last_quote("AAA")["source"] == "a"
    store.append_quote("AAA", quote("2026-11-03T11:00:00", source="zz", price=9))
    assert store.last_quote("AAA")["price"] == 3
    store.append_bars("BBB", "1d", [bar("2026-11-02", 5)])
    rows = {r["symbol"]: r for r in store.summary()}
    assert rows["AAA"]["last_quote"] == "2026-11-03T11:00:00" and rows["AAA"]["bars"] == 0
    assert rows["BBB"]["last_quote"] is None and rows["BBB"]["bars"] == 1
    assert store.last_quote("NONE") is None


def test_an_older_sqlite_file_gets_latest_quote_filled_from_its_quotes(tmp_path):
    import sqlite3
    path = tmp_path / "old.db"
    s = MarketStore(path, FakeClock())
    s.append_quote("AAA", quote("2026-11-03T10:00:00", price=1))
    s.append_quote("AAA", quote("2026-11-03T12:00:00", price=2))
    s.append_quote("BBB", quote("2026-11-03T08:00:00", price=7))
    s.close()
    db = sqlite3.connect(path)
    db.execute("DROP TABLE latest_quote")
    db.commit()
    db.close()
    s = MarketStore(path, FakeClock())
    assert s.last_quote("AAA")["price"] == 2 and s.last_quote("BBB")["price"] == 7
    s.close()


def test_prune_quotes_deletes_old_rows_but_keeps_latest_quote(store_kind, make_store):
    store = make_store(store_kind)
    store.append_quote("AAA", quote("2026-10-01T10:00:00", price=1))
    store.append_quote("AAA", quote("2026-11-02T10:00:00", price=2))
    assert store.prune_quotes("2026-10-15T00:00:00") == 1
    assert store.prune_quotes("2026-12-01T00:00:00") == 1                   # everything is older, quotes table empties
    assert store.last_quote("AAA")["price"] == 2                            # the newest stays readable


def test_nothing_is_deleted_without_a_stored_retention(store_kind, make_store):
    clock = FakeClock(T0)
    store = make_store(store_kind, clock)
    store.append_quote("AAA", quote("2000-01-01T00:00:00"))
    s = Scheduler(store, None, clock, [], [])
    s.tick()
    assert store.db.execute("SELECT COUNT(*) FROM quotes").fetchone()[0] == 1
    store.set_setting(settings.QUOTES_RETENTION_KEY, 30, actor="t", reason="t")
    clock.advance(seconds=10)
    s.tick()                                                                # within the hour: not yet applied
    assert store.db.execute("SELECT COUNT(*) FROM quotes").fetchone()[0] == 1
    clock.advance(seconds=3600)
    s.tick()
    assert store.db.execute("SELECT COUNT(*) FROM quotes").fetchone()[0] == 0
    assert store.last_quote("AAA") is not None


@pytest.mark.parametrize("bad", [0, -5, float("nan"), float("inf"), True, "30", 10 ** 9])
def test_an_invalid_stored_retention_means_keep_everything(store_kind, make_store, bad):
    store = make_store(store_kind)
    store.set_setting(settings.QUOTES_RETENTION_KEY, bad, actor="t", reason="t")
    assert settings.quotes_retention_days(store) is None


def test_quotes_retention_cli(inst):
    clock = FakeClock(T0)
    code, text = cli(inst, "quotes-retention", "show", clock=clock)
    assert code == 0 and "not set" in text and "nothing is deleted" in text
    assert cli(inst, "quotes-retention", "prune", clock=clock)[0] == 2        # no setting: refuses, deletes nothing
    for bad in ("0", "-1", "nan", "inf", "x"):
        assert cli(inst, "quotes-retention", "set", bad, clock=clock)[0] == 2
    s = MarketStore(inst.market_db, clock)
    s.append_quote("AAA", quote("2026-01-01T00:00:00"))
    s.append_quote("AAA", quote("2026-11-02T00:00:00"))
    s.close()
    assert cli(inst, "quotes-retention", "set", "30", clock=clock)[0] == 0
    code, text = cli(inst, "quotes-retention", "prune", clock=clock)
    assert code == 0 and "deleted: 1" in text
    assert cli(inst, "quotes-retention", "clear", clock=clock)[0] == 0
    assert "not set" in cli(inst, "quotes-retention", "show", clock=clock)[1]


# ---- 8: collector anchors and batched log ----------------------------------------------------------------------------
def test_write_bars_logs_only_changes_and_handles_duplicate_dates(store_kind, make_store):
    store = make_store(store_kind)
    store.append_bars("AAA", "1d", [bar("2026-01-02", 10), bar("2026-01-05", 11)])
    store.append_bars("AAA", "1d", [bar("2026-01-02", 10), bar("2026-01-05", 12), bar("2026-01-06", 13)])
    log = store.db.execute("SELECT ts, close FROM bars_log ORDER BY ts, ingest_time, " + store._SEQ).fetchall()
    assert [(r[0], r[1]) for r in log] == [("2026-01-02", 10), ("2026-01-05", 11), ("2026-01-05", 12), ("2026-01-06", 13)]
    store.append_bars("AAA", "1d", [bar("2026-01-07", 5), bar("2026-01-07", 6), bar("2026-01-07", 6)])
    assert [r[0] for r in store.db.execute("SELECT close FROM bars_log WHERE ts='2026-01-07' ORDER BY " + store._SEQ).fetchall()] == [5, 6]
    assert store.read_bars("AAA")[-1]["close"] == 6


def test_write_bars_uses_a_constant_number_of_log_reads(tmp_path):
    store = MarketStore(tmp_path / "m.db", FakeClock())
    store.append_bars("AAA", "1d", [bar(f"2026-01-{d:02d}", d) for d in range(1, 29)])
    seen = []
    store.db.set_trace_callback(seen.append)
    store.append_bars("AAA", "1d", [bar(f"2026-01-{d:02d}", d + 1) for d in range(1, 29)])
    assert len([q for q in seen if "FROM bars_log" in q and q.lstrip().startswith("SELECT")]) == 1


class _Fetcher:
    def __init__(self, rows):
        self.rows = rows

    def fetch(self, req):
        import json
        from datafeeder.fetch import Response
        return Response(200, json.dumps({"data": [{"date": d, "open": c, "high": c + 1, "low": c - 1, "close": c, "volume": 1} for d, c in self.rows]}), {})


def test_collector_reads_only_three_anchor_bars_and_still_detects_a_split(tmp_path):
    from datafeeder.providers import CboeProvider
    clock = FakeClock(T0)
    store = MarketStore(tmp_path / "m.db", clock)
    days = [f"2026-01-{d:02d}" for d in range(1, 29)]
    collect(["AAA"], store, CboeProvider(), _Fetcher([(d, 100 + i) for i, d in enumerate(days)]), clock, kinds=("bars",))
    reads = []
    real = store.read_bars
    store.read_bars = lambda *a, **k: (reads.append((a, k)), real(*a, **k))[1]
    wide = []
    real_at = store.bars_at
    store.bars_at = lambda s, t, dates: (wide.append(len(set(dates))), real_at(s, t, dates))[1]
    clock.advance(hours=24)
    rep = collect(["AAA"], store, CboeProvider(), _Fetcher([(d, (100 + i) / 4) for i, d in enumerate(days)]), clock, kinds=("bars",))
    assert rep.adjustments and wide == [3]
    assert all(k.get("start") == k.get("end") for _, k in reads)             # only single-date reads, never the history
    assert store.read_bars("AAA")[0]["close"] == 25.0                        # whole history rewritten


# ---- 9, 10: pidfile --------------------------------------------------------------------------------------------------
def _sleeper(inst, name):
    """A live process that is (name == "datafeeder") or is not a datafeeder: `python DIR/NAME`, sleeping."""
    script = inst.home / "bin" / name
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text("import time\ntime.sleep(30)\n")
    return subprocess.Popen([sys.executable, str(script)])


def _kernel_thread_pid():
    """A live pid with empty /proc/<pid>/cmdline (a kernel thread)."""
    try:
        names = os.listdir("/proc")
    except OSError:
        return None
    for name in names:
        if not name.isdigit():
            continue
        pid = int(name)
        if pid == os.getpid():
            continue
        cmdline = f"/proc/{pid}/cmdline"
        try:
            with open(cmdline, "rb") as f:
                raw = f.read()
        except OSError:
            continue
        if raw == b"" and daemon.pid_alive(pid):
            return pid
    return None


def test_a_pid_that_is_not_a_datafeeder_is_stale_and_stop_never_signals_it(inst):
    inst.run_dir.mkdir(parents=True)
    other = _sleeper(inst, "unrelated")
    try:
        inst.pidfile.write_text(str(other.pid))
        assert daemon.read_pid(inst) is None and not inst.pidfile.exists()
        inst.pidfile.write_text(str(other.pid))
        lines = []
        assert df_cli._stop(inst, lines.append) == 0 and lines == ["datafeeder is not running"]
        assert other.poll() is None                                           # still alive: not killed
    finally:
        other.kill()
        other.wait()


def test_stop_signals_a_real_datafeeder_process(inst):
    inst.run_dir.mkdir(parents=True)
    mine = _sleeper(inst, "datafeeder")
    try:
        inst.pidfile.write_text(str(mine.pid))
        assert daemon.read_pid(inst) == mine.pid
        import threading
        threading.Thread(target=mine.wait, daemon=True).start()               # reap the child, or it stays a zombie
        lines = []
        assert df_cli._stop(inst, lines.append) == 0 and lines == ["datafeeder stopped"]
        assert not inst.pidfile.exists()
    finally:
        mine.kill()
        mine.wait()


def test_read_pid_never_returns_or_signals_a_foreign_pid(inst):
    """A foreign process in the pidfile must yield None from read_pid() and
    not be signaled, even when its cmdline is empty right after Popen (the
    fork/exec window). Under the rejected empty-cmdline->True fix, read_pid()
    returned the foreign pid, which cli._stop() would then SIGTERM.

    read_pid() is polled right after Popen: under the rejected approach an
    empty cmdline is mistaken for a datafeeder and the foreign pid is returned;
    under the fix every call returns None and the child stays alive."""
    inst.run_dir.mkdir(parents=True)
    foreign = _sleeper(inst, "unrelated")
    try:
        inst.pidfile.write_text(str(foreign.pid))
        for _ in range(25):
            assert daemon.read_pid(inst) is None
            assert not inst.pidfile.exists()
            assert foreign.poll() is None  # still alive: never signaled
    finally:
        foreign.kill()
        foreign.wait()


def test_read_pid_never_returns_a_kernel_thread_pid(inst, monkeypatch):
    """A live pid with empty /proc/<pid>/cmdline (a kernel thread) is never
    returned by read_pid() and must never be signaled.

    On Linux the test uses a real empty-cmdline kernel thread found in /proc.
    On hosts without one (e.g. macOS) it falls back to monkeypatching
    daemon._cmdline_text to return "" for a real live foreign child
    (subprocess sleep). Under the rejected commit 38d865f, is_datafeeder() saw
    an empty cmdline as a datafeeder, so read_pid() returned the pid; under the
    grace-window code read_pid polls, then unlinks and returns None. In either
    case read_pid() is None, the pidfile is removed, and the child stays alive.
    """
    inst.run_dir.mkdir(parents=True)
    pid = _kernel_thread_pid()
    child = None
    if pid is None:
        child = _sleeper(inst, "unrelated")
        pid = child.pid
        monkeypatch.setattr(daemon, "_cmdline_text", lambda p: "")
    try:
        inst.pidfile.write_text(str(pid))
        assert daemon.read_pid(inst) is None
        assert not inst.pidfile.exists()
        assert daemon.pid_alive(pid)  # still alive: never signaled
    finally:
        if child is not None:
            child.kill()
            child.wait()


def test_pidfile_is_created_exclusively_and_the_loser_does_not_remove_the_winners(inst):
    inst.run_dir.mkdir(parents=True)
    winner = _sleeper(inst, "datafeeder")
    try:
        inst.pidfile.write_text(str(winner.pid))
        lines = []
        assert daemon.run_with_pidfile(inst, lines.append, handle_signals=False) == 1
        assert "already runs" in lines[0] and "pid" in lines[0]
        assert inst.pidfile.read_text() == str(winner.pid)                    # the winner's file survives the loser
    finally:
        winner.kill()
        winner.wait()


def test_release_only_removes_its_own_pid(inst):
    inst.run_dir.mkdir(parents=True)
    inst.pidfile.write_text("999999")
    daemon._release_pidfile(inst)
    assert inst.pidfile.exists()
    inst.pidfile.write_text(str(os.getpid()))
    daemon._release_pidfile(inst)
    assert not inst.pidfile.exists()


def test_claim_pidfile_uses_o_excl(inst, monkeypatch):
    inst.run_dir.mkdir(parents=True)
    flags = []
    real = os.open
    monkeypatch.setattr(daemon.os, "open", lambda p, f, *a: (flags.append(f), real(p, f, *a))[1])
    assert daemon._claim_pidfile(inst) is None
    assert flags and flags[0] & os.O_EXCL
    assert inst.pidfile.read_text() == str(os.getpid())


# ---- 16: small items -------------------------------------------------------------------------------------------------
@pytest.fixture
def api_env(tmp_path):
    clock = FakeClock(T0)
    store = MarketStore(tmp_path / "market.db", clock)
    auth_db = tmp_path / "auth.db"
    a = AuthStore(auth_db, clock)
    token = a.create("reader", ["read"], ttl="30d")[1]
    a.close()
    ctx = FeederContext(store, auth_db, clock)
    app = FeederApp(ctx)
    store.append_bars("NVDA", "1d", [bar("2026-10-01", 100)])

    def get(path, who=True):
        head = {"Authorization": f"Bearer {token}"} if who else {}
        r = app.handle("GET", path, head, b"", "10.0.0.1")
        return r.status, r.body
    yield ctx, get
    store.close()


@pytest.mark.parametrize("raw", ["٣", "²", "1e1", "-1", "", "0", " 5", "99999999"])
def test_limit_with_unicode_digits_is_422_not_500(api_env, raw):
    _, get = api_env
    assert get(f"/v1/bars/NVDA?limit={raw}")[0] == 422
    assert get(f"/v1/adjustments?limit={raw}")[0] == 422
    assert get("/v1/bars/NVDA?limit=1")[0] == 200


def test_health_reports_not_ready_when_the_scheduler_died(api_env):
    ctx, get = api_env
    assert get("/v1/health", who=False)[0] == 200                             # no check wired: ready
    ctx.ready = lambda: True
    assert get("/v1/health", who=False)[0] == 200
    ctx.ready = lambda: False
    status, body = get("/v1/health", who=False)
    assert status == 503 and body["error"]["code"] == "not_ready" if "error" in body else status == 503


def test_retry_after_nan_inf_and_negative_use_the_plain_backoff():
    sleeps = []
    f = HttpFetcher(["x.test"], client=httpx.Client(), sleep=sleeps.append)
    with respx.mock() as router:
        router.get("https://x.test/a").mock(side_effect=[
            httpx.Response(429, headers={"Retry-After": "nan"}), httpx.Response(429, headers={"Retry-After": "-5"}),
            httpx.Response(429, headers={"Retry-After": "inf"}), httpx.Response(200, text="ok")])
        assert f.fetch(Request("https://x.test/a")).text == "ok"
    assert sleeps == [1.0, 2.0, 4.0]
    f.client.close()


def test_providers_enable_without_interval_keeps_an_existing_interval(inst):
    assert cli(inst, "providers", "enable", "cboe", "--interval", "120")[0] == 0
    code, text = cli(inst, "providers", "enable", "cboe")
    assert code == 0 and "120" in text
    s = MarketStore(inst.market_db, FakeClock())
    assert settings.stored_providers(s)[0]["interval_s"] == 120.0
    s.close()
    cli(inst, "providers", "disable", "cboe")
    assert cli(inst, "providers", "enable", "cboe")[0] == 0
    s = MarketStore(inst.market_db, FakeClock())
    assert settings.stored_providers(s)[0]["interval_s"] == 120.0 and settings.stored_providers(s)[0]["enabled"]
    s.close()
    assert cli(inst, "providers", "enable", "cboe", "--interval", "30")[0] == 0     # an explicit one still changes it
    s = MarketStore(inst.market_db, FakeClock())
    assert settings.stored_providers(s)[0]["interval_s"] == 30.0
    s.close()


def test_rotate_does_not_revive_an_expired_token(store_kind, make_store):
    clock = FakeClock()
    a = AuthStore(make_store("postgres", clock).db, clock) if store_kind != "sqlite" else None
    if a is None:
        import tempfile, pathlib
        a = AuthStore(pathlib.Path(tempfile.mkdtemp()) / "a.db", clock)
    _, tok = a.create("a", ttl="1d")
    clock.advance(days=2)
    with pytest.raises(AuthError, match="expired"):
        a.rotate("a")
    with pytest.raises(AuthError):
        a.verify(tok)
    _, fresh = a.create("b", ttl="1d")
    _, new = a.rotate("b")                                                    # an active token still rotates
    assert a.verify(new).name == "b"
