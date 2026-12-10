"""The generic event sink: strict settings, a transactional outbox, a drain loop that never blocks ingestion, no secrets out.

A fake loopback HTTP server stands in for the receiver; one end-to-end test runs the real EventHub daemon (skipped when its
binary is not at the sibling path). Store tests run on both backends (Postgres only with DATAFEEDER_TEST_PG_DSN)."""
import ast
import json
import os
import re
import socket
import subprocess
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from datafeeder import cli as df_cli, daemon, sink
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.errors import ConfigError
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
SRC = Path(__file__).resolve().parents[1] / "src" / "datafeeder"
TOKEN = "dfs_SECRET_TOKEN_VALUE_123"
LATE = datetime(2026, 2, 1, 15, 0, tzinfo=timezone.utc)      # after every bar date used below: their sessions are closed (final)


def bar(ts, close=10.0):
    return {"ts": ts, "open": close, "high": close + 1, "low": close - 1, "close": close, "volume": 5}


class Receiver:
    """Records POSTs; `behave(batch) -> (status, delay)` decides the answer."""

    def __init__(self, behave=None):
        self.posts, self.gets, self.auth = [], [], []
        self.behave = behave or (lambda batch: (200, 0))
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                outer.gets.append((self.path, self.headers.get("Authorization")))
                self._reply(200, {"status": "ready"})

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.auth.append(self.headers.get("Authorization"))
                outer.posts.append((self.path, body["events"]))
                status, delay = outer.behave(body["events"])
                time.sleep(delay)
                try:
                    self._reply(status, {"stored": len(body["events"])})
                except OSError:
                    pass

            def _reply(self, status, obj):
                data = json.dumps(obj).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/v1"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def facts(self):
        return [f for _, batch in self.posts for f in batch]

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def receiver():
    made = []

    def make(behave=None):
        made.append(Receiver(behave))
        return made[-1]

    yield make
    for r in made:
        r.stop()


@pytest.fixture
def token_file(tmp_path):
    p = tmp_path / "sink.token"
    p.write_text(TOKEN + "\n")
    p.chmod(0o600)
    return str(p)


@pytest.fixture
def store(make_store, store_kind):
    return make_store(store_kind, FakeClock(LATE))


def turn_on(store, url, token_file):
    store.set_setting(sink.URL_KEY, url, actor="t", reason="t")
    store.set_setting(sink.TOKEN_FILE_KEY, token_file, actor="t", reason="t")


def drain_all(store, clock=None, limit=50):
    d = sink.Drainer(store, clock or store.clock, idle_s=0.01, rng=lambda: 0)
    for _ in range(limit):
        if store.sink_status()["queued"] == 0:
            break
        wait = d.step()
        assert wait <= 1.0, "stuck backing off"
    return d


# ---- settings are validated strictly ----------------------------------------------------------------------------
@pytest.mark.parametrize("url", ["http://127.0.0.1:8704/v1", "http://localhost:8704", "http://[::1]:8704/v1/", "http://127.9.9.9:1/x"])
def test_loopback_http_urls_are_accepted(url):
    assert sink.check_url(url).startswith("http://")
    assert not sink.check_url(url).endswith("/")


@pytest.mark.parametrize("url", [
    "https://127.0.0.1:8704/v1", "http://192.168.1.5:8704/v1", "http://example.com:8704/v1", "http://127.0.0.1.evil.com:80/",
    "http://127.0.0.1/v1", "http://user:pw@127.0.0.1:8704/v1", "http://127.0.0.1:8704/v1?x=1", "http://127.0.0.1:8704/v1#f",
    "http://0.0.0.0:8704/v1", "http://127.0.0.1:99999/v1", "ftp://127.0.0.1:21/", "http://127.0.0.1:8704/a b", "", " http://127.0.0.1:1/",
    "http://127.0.0.1:8704/v1\n", "http://localhost.evil.com:8704", "http://2130706433:8704/v1", "file:///etc/passwd",
    "http://127.0.0.1:8704/..%2f", "http://127.0.0.1:8704/v1;x"])
def test_other_urls_are_refused(url):
    with pytest.raises(ConfigError):
        sink.check_url(url)


def test_token_file_must_be_private_regular_and_one_line(tmp_path):
    p = tmp_path / "t"
    p.write_text(TOKEN)
    p.chmod(0o644)
    with pytest.raises(ConfigError, match="chmod 600") as e:
        sink.read_token(str(p))
    assert TOKEN not in str(e.value)
    p.chmod(0o600)
    assert sink.read_token(str(p)) == TOKEN
    for bad in ("", "two words", "a\nb", "x" * 600):
        p.write_text(bad)
        with pytest.raises(ConfigError) as e:
            sink.read_token(str(p))
        assert bad.strip() == "" or bad.strip() not in str(e.value) or len(bad) < 3
    with pytest.raises(ConfigError):
        sink.read_token(str(tmp_path))
    with pytest.raises(ConfigError):
        sink.read_token(str(tmp_path / "missing"))


# ---- queueing: default off, same transaction, exact shapes ------------------------------------------------------
def test_nothing_is_queued_while_the_sink_is_off(store):
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    store.record_source_health("p", False, "x", store.clock.now())
    assert store.sink_status()["queued"] == 0 and store.sink_status()["on"] is False


def test_bar_facts_match_the_registry_keys_and_skip_history_and_revisions(store, token_file):
    turn_on(store, "http://127.0.0.1:1/v1", token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02"), bar("2026-01-05"), bar("2026-01-06")], source="p")
    rows = store.outbox_next(100)
    assert len(rows) == 1, "a first backfill announces only its newest bar"
    r = rows[0]
    assert (r["kind"], r["subject"], r["ref"], r["event_time"]) == ("bar", "AAPL", "1d:2026-01-06", "2026-01-06T21:00:00Z")
    assert json.loads(r["payload"]) == {"ts": "2026-01-06", "timeframe": "1d"}
    store.append_bars("AAPL", "1d", [bar("2026-01-06", 11.0)], source="p")        # a revision: no new fact
    store.append_bars("AAPL", "1d", [bar("2026-01-06", 11.0)], source="p")        # an unchanged refetch: none
    assert store.sink_status()["queued"] == 1
    store.append_bars("AAPL", "1d", [bar("2026-01-07"), bar("2026-01-08")], source="p")
    assert [x["ref"] for x in store.outbox_next(100)] == ["1d:2026-01-06", "1d:2026-01-07", "1d:2026-01-08"]


def test_split_and_stale_facts(store, token_file):
    turn_on(store, "http://127.0.0.1:1/v1", token_file)
    store.append_bars("NVDA", "1d", [bar("2026-01-02", 40.0)], source="p")
    store.apply_adjustment("NVDA", "1d", [bar("2026-01-02", 10.0)], "p",
                           {"anchor_ts": "2026-01-02", "old_close": 40.0, "new_close": 10.0, "ratio": 4.0, "tolerance": 0.005})
    split = [json.loads(r["payload"]) | {"subject": r["subject"], "kind": r["kind"]} for r in store.outbox_next(100) if r["kind"] == "split"]
    assert split == [{"effective": store.clock.now().strftime("%Y-%m-%d"), "ratio_from": "1", "ratio_to": "4", "subject": "NVDA", "kind": "split"}]
    store.clock.advance(seconds=5)
    store.apply_adjustment("NVDA", "1d", [bar("2026-01-02", 100.0)], "p",
                           {"anchor_ts": "2026-01-02", "old_close": 10.0, "new_close": 100.0, "ratio": 0.1, "tolerance": 0.005})
    rev = [json.loads(r["payload"]) for r in store.outbox_next(100) if r["kind"] == "split"][-1]
    assert (rev["ratio_from"], rev["ratio_to"]) == ("10", "1")

    now = store.clock.now()
    store.record_source_health("cboe", True, "ok", now)
    store.record_source_health("cboe", False, "boom", now + timedelta(seconds=1))
    store.record_source_health("cboe", False, "boom", now + timedelta(seconds=2))        # still failing: no second fact
    stale = [r for r in store.outbox_next(100) if r["kind"] == "source_stale"]
    assert len(stale) == 1 and stale[0]["subject"] == "cboe"
    p = json.loads(stale[0]["payload"])
    assert set(p) == {"provider", "last_ok"} and p["provider"] == "cboe" and p["last_ok"].startswith(now.strftime("%Y-%m-%d"))
    assert "boom" not in stale[0]["payload"], "provider detail text is outside text and never leaves"
    store.record_source_health("cboe", True, "ok", now + timedelta(seconds=3))
    store.record_source_health("cboe", False, "boom", now + timedelta(seconds=4))        # a new outage: a new fact
    assert len([r for r in store.outbox_next(100) if r["kind"] == "source_stale"]) == 2
    store.record_source_health("never", False, "x", now)                                  # never worked: last_ok empty
    assert json.loads([r for r in store.outbox_next(100) if r["subject"] == "never"][0]["payload"])["last_ok"] == ""


def test_payload_keys_are_exactly_the_registry_and_strings_are_capped():
    b, s, st = sink.bar_fact("A", "1d", "2026-01-02"), sink.split_fact("A", "1d", "2026-01-02T00:00:00.000000Z", 2.5), sink.stale_fact("p", "", "2026-01-02T00:00:00Z")
    assert set(b["payload"]) == {"ts", "timeframe"} and set(s["payload"]) == {"effective", "ratio_from", "ratio_to"}
    assert set(st["payload"]) == {"provider", "last_ok"}
    long = sink.stale_fact("p", "x\x00" * 600, "2026-01-02T00:00:00Z")
    assert len(long["payload"]["last_ok"]) == 512 and "\x00" not in long["payload"]["last_ok"]
    assert sink.bar_fact("bad subject!", "1d", "2026-01-02") is None and sink.bar_fact("A", "1d", "not a time") is None


def test_the_fact_joins_the_items_transaction(store, token_file, monkeypatch):
    turn_on(store, "http://127.0.0.1:1/v1", token_file)
    real = store._queue

    def queue_then_fail(facts, stamp):
        real(facts, stamp)
        raise RuntimeError("boom after queueing")

    monkeypatch.setattr(store, "_queue", queue_then_fail)
    with pytest.raises(RuntimeError):
        store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    assert store.read_bars("AAPL") == [] and store.sink_status()["queued"] == 0, "no bar without its fact, no fact without its bar"
    monkeypatch.undo()

    def bars_fail_after_queue(rows, stamp, source):          # the other direction: the item fails after the fact was queued
        raise RuntimeError("bars failed")

    real_up = store._upsert_bars
    calls = []

    def fail_upsert(rows):
        calls.append(1)
        real_up(rows)
        raise RuntimeError("upsert failed")

    monkeypatch.setattr(store, "_upsert_bars", fail_upsert)
    with pytest.raises(RuntimeError):
        store.append_bars("MSFT", "1d", [bar("2026-01-02")], source="p")
    assert store.read_bars("MSFT") == [] and store.sink_status()["queued"] == 0


def test_the_cap_drops_the_newest_and_counts_them(store, token_file, monkeypatch):
    monkeypatch.setattr(sink, "OUTBOX_CAP", 3)
    turn_on(store, "http://127.0.0.1:1/v1", token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    store.append_bars("AAPL", "1d", [bar(f"2026-01-{d:02d}") for d in range(3, 9)], source="p")      # 6 new facts, room for 2
    st = store.sink_status()
    assert st["queued"] == 3 and st["dropped_full"] == 4
    assert [r["ref"] for r in store.outbox_next(10)] == ["1d:2026-01-02", "1d:2026-01-03", "1d:2026-01-04"]
    assert store.read_bars("AAPL")[-1]["ts"] == "2026-01-08", "ingestion itself is never limited by the cap"


# ---- delivery -----------------------------------------------------------------------------------------------------
def test_batches_of_at_most_100_with_the_token_and_deleted_after_200(store, token_file, receiver):
    r = receiver()
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-01")], source="p")
    for i in range(5):
        store.append_bars(f"S{i}", "1d", [bar("2026-01-01")], source="p")
    store.append_bars("BIG", "1d", [bar("2026-01-01")], source="p")
    for start in range(0, 250, 50):                      # 250 more bars
        store.append_bars("AAPL", "1d", [bar((time.strftime("%Y-%m-%d", time.gmtime(86400 * (20000 + start + k))))) for k in range(50)], source="p")
    total = store.sink_status()["queued"]
    assert total > 250
    drain_all(store)
    sizes = [len(b) for _, b in r.posts]
    assert max(sizes) == 100 and sum(sizes) == total and all(p == "/v1/events" for p, _ in r.posts)
    assert set(r.auth) == {f"Bearer {TOKEN}"}
    st = store.sink_status()
    assert st["queued"] == 0 and st["delivered"] == total and st["last_ok_at"]
    assert all(set(f) == {"kind", "subject", "ref", "event_time", "payload"} for f in r.facts())


def test_failures_keep_the_facts_and_back_off(store, token_file, receiver):
    r = receiver(lambda b: (500, 0))
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    lines = []
    d = sink.Drainer(store, store.clock, out=lines.append, rng=lambda: 0)
    waits = [d.step() for _ in range(4)]
    assert waits == [1.0, 2.0, 4.0, 8.0] and store.sink_status()["queued"] == 1
    assert store.sink_status()["last_error"] == "http 500" and len(lines) == 1, "one log line per outage, not per retry"
    r.behave = lambda b: (200, 0)
    assert d.step() >= 0 and store.sink_status()["queued"] == 0 and "delivering again" in lines[-1]


def test_backoff_is_capped_and_401_and_unreachable_keep_facts(store, token_file, receiver):
    r = receiver(lambda b: (401, 0))
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    d = sink.Drainer(store, store.clock, rng=lambda: 0)
    d.step()
    assert store.sink_status()["queued"] == 1 and "401" in store.sink_status()["last_error"]
    d._fails = 50
    assert d._backoff() == sink.BACKOFF_CAP_S
    r.stop()
    d.step()
    assert store.sink_status()["last_error"] == "receiver unreachable" and store.sink_status()["queued"] == 1


def test_a_refused_fact_is_bisected_out_and_the_rest_flow(store, token_file, receiver):
    r = receiver(lambda batch: (422, 0) if any(f["ref"] == "1d:2026-01-05" for f in batch) else (200, 0))
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-01")], source="p")
    store.append_bars("AAPL", "1d", [bar(f"2026-01-0{d}") for d in (2, 3, 4, 5, 6, 7)], source="p")
    assert store.sink_status()["queued"] == 7
    drain_all(store)
    st = store.sink_status()
    assert st["queued"] == 0 and st["rejected"] == 1 and st["delivered"] == 6


def test_a_missing_or_shared_token_file_blocks_sending_not_queueing(store, token_file, receiver):
    r = receiver()
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    os.chmod(token_file, 0o644)
    d = sink.Drainer(store, store.clock, rng=lambda: 0)
    assert d.step() >= 1.0 and r.posts == [] and "chmod 600" in store.sink_status()["last_error"]
    assert store.sink_status()["queued"] == 1
    os.chmod(token_file, 0o600)
    d.step()
    assert store.sink_status()["queued"] == 0


def test_a_non_loopback_url_in_the_settings_is_never_contacted(store, token_file, monkeypatch):
    turn_on(store, "http://203.0.113.9:8704/v1", token_file)      # as if the database had been edited by hand
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    import http.client
    monkeypatch.setattr(http.client.HTTPConnection, "connect", lambda *a, **k: pytest.fail("connected"))
    sink.Drainer(store, store.clock, rng=lambda: 0).step()
    assert "loopback" in store.sink_status()["last_error"] and store.sink_status()["queued"] == 1


def test_a_hanging_receiver_never_slows_ingestion(make_store, token_file, receiver):
    store = make_store("sqlite", FakeClock())
    r = receiver(lambda b: (200, 3.0))
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-01")], source="p")
    stop = threading.Event()
    t = threading.Thread(target=sink.drain_loop, args=(store, store.clock, stop, None, 0.01), daemon=True)
    t.start()
    deadline = time.time() + 5
    while not r.posts and time.time() < deadline:
        time.sleep(0.01)
    assert r.posts, "the drain is mid-request"
    started = time.time()
    for d in range(2, 12):
        store.append_bars("AAPL", "1d", [bar(f"2026-01-{d:02d}")], source="p")
        store.record_source_health("p", d % 2 == 0, "x", store.clock.now())
    assert time.time() - started < 1.0
    stop.set()
    t.join(15)
    assert not t.is_alive()


def test_no_secret_reaches_state_status_or_log(store, token_file, receiver, tmp_path):
    r = receiver(lambda b: (500, 0))
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    lines = []
    d = sink.Drainer(store, store.clock, out=lines.append, rng=lambda: 0)
    d.step()
    r.stop()
    d.step()
    blob = json.dumps(store.sink_status()) + "\n".join(lines)
    assert TOKEN not in blob
    if store.kind == "sqlite":
        import sqlite3
        db = sqlite3.connect(str(tmp_path / "market0.db"))
        dump = "\n".join(db.iterdump())
        assert TOKEN not in dump


# ---- CLI --------------------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)), clock=FakeClock())
    return code, "\n".join(lines)


def test_cli_set_status_test_off_and_no_secret(inst, token_file, receiver):
    r = receiver()
    assert cli(inst, "sink", "status") == (0, "event sink: off (0 queued, 0 dropped, 0 rejected)")
    code, text = cli(inst, "sink", "set", "--url", r.url, "--token-file", token_file)
    assert code == 0 and "event sink on" in text and TOKEN not in text
    code, text = cli(inst, "sink", "status")
    assert code == 0 and r.url in text and "mode 600" in text and TOKEN not in text
    code, text = cli(inst, "sink", "test")
    assert code == 0 and "ok" in text and "no event sent" in text and TOKEN not in text
    assert r.gets == [("/v1/health", None)] and r.posts == [], "the test sends one health GET, no token, no event"
    assert "event sink: on" in cli(inst, "status")[1]
    store = MarketStore(inst.market_db, FakeClock(LATE))
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    store.close()
    code, text = cli(inst, "sink", "off")
    assert code == 0 and "1 queued fact(s) kept" in text
    assert cli(inst, "sink", "test")[0] == 1
    assert "event sink" not in cli(inst, "status")[1]
    assert "1 discarded" not in text and "discarded" in cli(inst, "sink", "off", "--discard")[1]
    store = MarketStore(inst.market_db, FakeClock(LATE))
    try:
        dump = json.dumps([dict(x) for x in store.db.execute("SELECT * FROM settings_history")])
        assert TOKEN not in dump
    finally:
        store.close()


def test_cli_refuses_bad_url_and_bad_token_file(inst, token_file, tmp_path):
    for url in ("https://127.0.0.1:8704/v1", "http://10.0.0.1:8704/v1", "http://127.0.0.1/v1"):
        code, text = cli(inst, "sink", "set", "--url", url, "--token-file", token_file)
        assert code == 1 and text.startswith("error:")
    os.chmod(token_file, 0o640)
    code, text = cli(inst, "sink", "set", "--url", "http://127.0.0.1:8704/v1", "--token-file", token_file)
    assert code == 1 and "chmod 600" in text and TOKEN not in text
    assert cli(inst, "sink", "set", "--url", "http://127.0.0.1:8704/v1", "--token-file", str(tmp_path / "nope"))[0] == 1
    assert "off" in cli(inst, "sink", "status")[1]


# ---- the daemon drains --------------------------------------------------------------------------------------------------
def test_the_daemon_delivers_queued_facts_and_stops_cleanly(inst, token_file, receiver):
    r = receiver()
    store = MarketStore(inst.market_db, FakeClock(LATE))
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    store.close()
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    stop, ready, lines = threading.Event(), threading.Event(), []
    t = threading.Thread(target=lambda: daemon.run(inst, lines.append, port=port, stop=stop, on_ready=lambda p: ready.set(),
                                                   poll_s=0.05, handle_signals=False))
    t.start()
    assert ready.wait(10)
    deadline = time.time() + 10
    while not r.posts and time.time() < deadline:
        time.sleep(0.05)
    stop.set()
    t.join(20)
    assert not t.is_alive() and [f["ref"] for f in r.facts()] == ["1d:2026-01-02"]
    assert TOKEN not in "\n".join(lines)


# ---- generic: nothing here names the receiver ----------------------------------------------------------------------------------
def test_the_core_knows_nothing_about_the_receiver():
    for path in SRC.glob("*.py"):
        text = path.read_text().lower()
        assert "eventhub" not in text, path.name
        for node in ast.walk(ast.parse(path.read_text())):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert not [n for n in names if n.split(".")[0] == "eventhub"], path.name


def test_the_only_network_code_added_is_loopback_checked():
    text = (SRC / "sink.py").read_text()
    assert text.count("HTTPConnection(") == 2 and text.count("check_url(") >= 3     # post + probe each follow a check_url


# ---- one end-to-end run against the real EventHub daemon -----------------------------------------------------------------------
HUB = Path("/Users/example/FinnancialDaemon/EventHub/.venv/bin/eventhub")


@pytest.mark.skipif(not HUB.exists(), reason="the EventHub binary is not at the sibling path")
def test_end_to_end_against_the_real_eventhub(inst, tmp_path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    home = tmp_path / "ehhome"
    env = {k: v for k, v in os.environ.items() if not k.startswith("EVENTHUB")} | {"EVENTHUB_HOME": str(home)}

    def hub(*a):
        return subprocess.run([str(HUB), "--port", str(port), *a], env=env, capture_output=True, text=True, timeout=30)

    pub, rd = tmp_path / "pub.token", tmp_path / "read.token"
    assert hub("tokens", "create", "datafeeder", "--ttl", "30d", "--scopes", "publish", "--source", "datafeeder", "--file", str(pub)).returncode == 0
    assert hub("tokens", "create", "reader", "--ttl", "30d", "--scopes", "read", "--file", str(rd)).returncode == 0
    assert hub("watch", "add", "AAPL").returncode == 0
    proc = subprocess.Popen([str(HUB), "--port", str(port), "run"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        url = f"http://127.0.0.1:{port}/v1"
        for _ in range(100):
            try:
                urllib.request.urlopen(f"{url}/health", timeout=1)
                break
            except OSError:
                time.sleep(0.1)
        assert cli(inst, "sink", "set", "--url", url, "--token-file", str(pub))[0] == 0
        assert cli(inst, "sink", "test")[0] == 0
        store = MarketStore(inst.market_db, FakeClock(LATE))
        store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
        store.append_bars("AAPL", "1d", [bar("2026-01-05")], source="p")
        store.append_bars("MSFT", "1d", [bar("2026-01-02")], source="p")          # not watched: hub counts it unwatched
        store.apply_adjustment("AAPL", "1d", [bar("2026-01-02", 5.0)], "p",
                               {"anchor_ts": "2026-01-02", "old_close": 10.0, "new_close": 5.0, "ratio": 2.0, "tolerance": 0.005})
        store.record_source_health("cboe", False, "private detail text", store.clock.now())
        drain_all(store)
        assert store.sink_status()["queued"] == 0 and store.sink_status()["rejected"] == 0
        drain_all(store)
        store.append_bars("AAPL", "1d", [bar("2026-01-05")], source="p")          # idempotent: nothing new anyway
        store.close()
        req = urllib.request.Request(f"{url}/events", headers={"Authorization": f"Bearer {rd.read_text().strip()}"})
        events = json.loads(urllib.request.urlopen(req, timeout=5).read())
        text = json.dumps(events)
        items = events["events"] if isinstance(events, dict) else events
        got = sorted((e["kind"], e["subject"], e["source"]) for e in items)
        assert got == [("bar", "AAPL", "datafeeder"), ("bar", "AAPL", "datafeeder"), ("source_stale", "cboe", "datafeeder"),
                       ("split", "AAPL", "datafeeder")]
        assert "private detail text" not in text and pub.read_text().strip() not in text
        status = cli(inst, "sink", "status")[1]
        assert pub.read_text().strip() not in status
    finally:
        proc.terminate()
        proc.wait(10)


# ---- provisional bars: no fact until the session has closed; event_time is the close ----------------------------------
def test_a_provisional_bar_queues_nothing_until_final_and_event_time_is_the_close(make_store, store_kind, token_file):
    clock = FakeClock(datetime(2026, 1, 5, 14, 30, tzinfo=timezone.utc))       # Monday, mid-session (NYSE closes 21:00Z)
    store = make_store(store_kind, clock)
    turn_on(store, "http://127.0.0.1:1/v1", token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-05", 10.0)], source="p")
    assert store.sink_status()["queued"] == 0, "a bar captured mid-session is provisional"
    store.append_bars("AAPL", "1d", [bar("2026-01-05", 10.5)], source="p")     # revised, still mid-session
    assert store.sink_status()["queued"] == 0
    clock.advance(hours=7)                                                      # 21:30Z, after the close
    store.append_bars("AAPL", "1d", [bar("2026-01-05", 10.7)], source="p")     # the final version
    rows = store.outbox_next(10)
    assert [(r["ref"], r["event_time"]) for r in rows] == [("1d:2026-01-05", "2026-01-05T21:00:00Z")]
    store.append_bars("AAPL", "1d", [bar("2026-01-05", 10.8)], source="p")     # a later revision: no second fact
    assert store.sink_status()["queued"] == 1


def test_a_provisional_bar_refetched_unchanged_after_the_close_is_announced(make_store, store_kind, token_file):
    clock = FakeClock(datetime(2026, 1, 5, 14, 30, tzinfo=utc_tz()))
    store = make_store(store_kind, clock)
    turn_on(store, "http://127.0.0.1:1/v1", token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02"), bar("2026-01-05")], source="p")
    assert [r["ref"] for r in store.outbox_next(10)] == ["1d:2026-01-02"], "the first backfill announces its newest FINAL bar"
    clock.advance(hours=7)
    store.append_bars("AAPL", "1d", [bar("2026-01-05")], source="p")           # same values as the provisional version
    assert [r["ref"] for r in store.outbox_next(10)] == ["1d:2026-01-02", "1d:2026-01-05"]


def test_an_early_close_sets_the_event_time(make_store, store_kind, token_file):
    clock = FakeClock(datetime(2026, 12, 26, 12, 0, tzinfo=utc_tz()))
    store = make_store(store_kind, clock)
    turn_on(store, "http://127.0.0.1:1/v1", token_file)
    store.append_bars("AAPL", "1d", [bar("2026-12-24")], source="p")           # Christmas Eve: example early close 13:00 New York
    assert store.outbox_next(10)[0]["event_time"] == "2026-12-24T18:00:00Z"


def utc_tz():
    return timezone.utc


def test_the_403_from_the_receiver_keeps_the_rows(store, token_file, receiver):
    r = receiver(lambda b: (403, 0))
    turn_on(store, r.url, token_file)
    store.append_bars("AAPL", "1d", [bar("2026-01-02")], source="p")
    d = sink.Drainer(store, store.clock, rng=lambda: 0)
    d.step()
    st = store.sink_status()
    assert st["queued"] == 1 and st["rejected"] == 0 and "403" in st["last_error"]
    r.behave = lambda b: (200, 0)
    drain_all(store)
    assert store.sink_status()["queued"] == 0 and store.sink_status()["delivered"] == 1
