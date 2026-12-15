"""The daemon: starts on a free port with a fake fetcher, serves /v1/health, collects only what the user enabled."""
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import pytest

from datafeeder import cli as df_cli, daemon, settings
from datafeeder.clock import SystemClock
from datafeeder.config import get_instance
from datafeeder.errors import FeedError
from datafeeder.fetch import HttpFetcher, Response
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
CHART = {"data": [{"date": "2026-01-02", "open": 1, "high": 2, "low": 0.5, "close": 1.5, "volume": 10}]}
QUOTE = {"data": {"current_price": 1.6, "last_trade_time": "2026-01-02T15:00:00"}}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Fetcher:
    def __init__(self):
        self.calls = []

    def fetch(self, req):
        self.calls.append(req.url)
        return Response(200, json.dumps(QUOTE if "/quotes/" in req.url else CHART), {})


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


class Running:
    def __init__(self, inst, fetcher, clock=None):
        self.clock = clock
        self.stop, self.ready, self.lines, self.code = threading.Event(), threading.Event(), [], None
        self.port = free_port()
        self.thread = threading.Thread(target=self._run, args=(inst, fetcher))

    def _run(self, inst, fetcher):
        self.code = daemon.run(inst, self.lines.append, port=self.port, fetcher=fetcher, stop=self.stop,
                               on_ready=lambda p: self.ready.set(), poll_s=0.05, handle_signals=False, clock=self.clock)

    def __enter__(self):
        self.thread.start()
        assert self.ready.wait(10)
        return self

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join(15)
        assert not self.thread.is_alive()

    def get(self, path, token=None):
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", headers={"Authorization": f"Bearer {token}"} if token else {})
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read())


def test_starts_serves_health_and_shuts_down(inst):
    with Running(inst, Fetcher()) as d:
        status, body = d.get("/v1/health")
        assert status == 200 and body["status"] == "ready" and body["provider"] == "datafeeder"
    assert d.code == 0
    assert any("datafeeder stopped" in line for line in d.lines)
    assert (inst.auth_db.stat().st_mode & 0o777) == 0o600


def test_starts_on_a_fresh_home_with_no_other_database(inst):
    assert not inst.root.exists()
    with Running(inst, Fetcher()):
        pass
    assert sorted(p.name for p in inst.root.iterdir() if p.suffix == ".db") == ["datafeeder-auth.db", "market.db"]


def test_binds_loopback_only(inst):
    with Running(inst, Fetcher()) as d:
        assert any("127.0.0.1" in line for line in d.lines)
        with socket.socket() as s:
            s.settimeout(2)
            assert s.connect_ex(("127.0.0.1", d.port)) == 0


def test_nothing_is_fetched_until_the_user_enables_a_provider(inst):
    fetcher = Fetcher()
    with Running(inst, fetcher):
        time.sleep(0.4)
    assert fetcher.calls == []


def test_an_enabled_provider_is_collected_without_restart_and_served(inst):
    fetcher = Fetcher()
    from datafeeder.clock import FakeClock
    from datetime import datetime, timezone
    monday_10am_ny = FakeClock(datetime(2026, 11, 9, 15, 0, tzinfo=timezone.utc))     # the market clock gates quotes: be inside the session
    with Running(inst, fetcher, monday_10am_ny) as d:
        other = MarketStore(inst.market_db, SystemClock())              # what the CLI does, from another connection
        other.set_setting(settings.PROVIDERS_KEY, [{"name": "cboe", "adapter": "cboe", "interval_s": 3600,
                                                    "backfill_days": None, "enabled": True}], actor="test", reason="t")
        other.set_setting(settings.WATCH_KEY, ["AAA"], actor="test", reason="t")
        other.close()
        from datafeeder.auth import AuthStore
        a = AuthStore(inst.auth_db, SystemClock())
        token = a.create("t", ["read"], ttl="30d")[1]
        a.close()
        deadline = time.time() + 10
        body = {}
        while time.time() < deadline:
            body = d.get("/v1/bars/AAA", token)[1]
            if body["bars"]:
                break
            time.sleep(0.05)
        assert body["bars"][0]["ts"] == "2026-01-02" and body["quality"] == "delayed"
        assert d.get("/v1/quotes/AAA", token)[1]["quote"]["price"] == 1.6
        assert d.get("/v1/health")[1]["providers"] == 1
    assert len(fetcher.calls) == 2


def test_the_fetcher_follows_the_allow_list_and_contact_settings(inst):
    store = MarketStore(inst.market_db, SystemClock())
    cfg = daemon.StoreSettings(store)
    f = cfg.fetcher()
    assert isinstance(f, HttpFetcher) and f.allowed == frozenset()          # nothing allowed by default
    assert cfg.fetcher() is f                                               # unchanged settings keep the same fetcher
    store.set_setting(settings.DOMAINS_KEY, ["cdn-api.cboe.com"], actor="t", reason="t")
    assert cfg.fetcher() is not f and cfg.fetcher().allowed == {"cdn-api.cboe.com"}
    g = cfg.fetcher()
    store.set_setting(settings.CONTACT_KEY, "me@mail.test", actor="t", reason="t")
    assert cfg.fetcher() is not g and "me@mail.test" in cfg.fetcher().client.headers["User-Agent"]
    with pytest.raises(FeedError):
        f.fetch(__import__("datafeeder.fetch", fromlist=["Request"]).Request("https://cdn-api.cboe.com/x"))
    store.close()


def test_a_second_daemon_on_a_taken_port_exits_1(inst):
    with Running(inst, Fetcher()) as d:
        lines = []
        other = get_instance("other", inst.home)
        assert daemon.run(other, lines.append, port=d.port, handle_signals=False) == 1
        assert "could not start" in lines[0]


def test_pidfile_guard_refuses_a_second_daemon_and_removes_a_stale_file(inst):
    inst.run_dir.mkdir(parents=True)
    script = inst.home / "datafeeder"                     # a process whose command line names datafeeder
    script.write_text("import time\ntime.sleep(30)\n")
    sleeper = subprocess.Popen([sys.executable, str(script)])
    try:
        inst.pidfile.write_text(str(sleeper.pid))
        lines = []
        assert daemon.run_with_pidfile(inst, lines.append, handle_signals=False) == 1
        assert "already runs" in lines[0]
        sleeper.kill(); sleeper.wait()
        assert daemon.read_pid(inst) is None and not inst.pidfile.exists()      # a stale pidfile is removed
    finally:
        sleeper.kill()
    inst.pidfile.write_text("not a pid")
    assert daemon.read_pid(inst) is None


@pytest.mark.skipif(
    not sys.platform.startswith("linux"),
    reason="Linux /proc/<pid>/stat zombie state",
)
def test_pid_alive_treats_linux_zombie_as_stopped():
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT)
        assert not daemon.pid_alive(proc.pid)
    finally:
        proc.wait()


def test_run_with_pidfile_writes_and_removes_the_pidfile(inst):
    stop, ready, lines = threading.Event(), threading.Event(), []
    seen = {}

    def go():
        seen["code"] = daemon.run_with_pidfile(inst, lines.append, port=free_port(), fetcher=Fetcher(), stop=stop,
                                               on_ready=lambda p: ready.set(), poll_s=0.05, handle_signals=False)
    t = threading.Thread(target=go)
    t.start()
    assert ready.wait(10)
    assert inst.pidfile.read_text() == str(os.getpid()) and daemon.read_pid(inst) == os.getpid()
    stop.set()
    t.join(15)
    assert seen["code"] == 0 and not inst.pidfile.exists()


def test_start_and_stop_a_real_background_process(temp_home):
    """`datafeeder start` / `stop` as real subprocesses: pidfile, log file, health, SIGTERM stop."""
    port = free_port()
    env = dict(os.environ, DATAFEEDER_HOME=str(temp_home))
    base = [sys.executable, "-m", "datafeeder", "--instance", "proc", "--port", str(port)]
    inst = get_instance("proc", temp_home, port)
    out = subprocess.run(base + ["start"], env=env, capture_output=True, text=True, timeout=60)
    try:
        assert out.returncode == 0 and f"up on 127.0.0.1:{port}" in out.stdout, out.stdout + out.stderr
        pid = daemon.read_pid(inst)
        assert pid and inst.logfile.exists()
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/health", timeout=5) as r:
            assert json.loads(r.read())["status"] == "ready"
        again = subprocess.run(base + ["start"], env=env, capture_output=True, text=True, timeout=60)
        assert again.returncode == 1 and "already runs" in again.stdout
        status = subprocess.run(base + ["status"], env=env, capture_output=True, text=True, timeout=60)
        assert f"running (pid {pid}" in status.stdout
    finally:
        stopped = subprocess.run(base + ["stop"], env=env, capture_output=True, text=True, timeout=60)
    assert stopped.returncode == 0 and "stopped" in stopped.stdout
    assert not daemon.pid_alive(pid) and not inst.pidfile.exists()
    with pytest.raises(urllib.error.URLError):
        urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/health", timeout=2)
    assert subprocess.run(base + ["stop"], env=env, capture_output=True, text=True, timeout=60).stdout.strip() == "datafeeder is not running"


def test_daemon_start_prunes_the_old_futures_health_rows(inst):
    store = MarketStore(inst.market_db, SystemClock())
    now = SystemClock().now()
    for s in ("futures:quotes", "futures:bars", "futures:fetch"):
        store.record_source_health(s, True, "ok", now)
    store.close()
    stop = threading.Event()
    ready = threading.Event()
    t = threading.Thread(target=daemon.run, args=(inst,), kwargs={"port": free_port(), "stop": stop, "on_ready": lambda p: ready.set(),
                                                                  "handle_signals": False, "out": lambda _t: None})
    t.start()
    assert ready.wait(10)
    stop.set()
    t.join(30)
    store = MarketStore(inst.market_db, SystemClock())
    assert [h["source"] for h in store.source_health()] == ["futures:fetch"]
