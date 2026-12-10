"""The PostgreSQL backend: layout, ordering, single writer, tokens, migration both ways, CLI and daemon on Postgres.

Needs DATAFEEDER_TEST_PG_DSN (a local PostgreSQL); otherwise these tests skip with that reason. TimescaleDB tests skip
unless the extension is installed in that database. Each test uses its own schema, dropped afterwards.
"""
import itertools
import json
import os
import time
from datetime import timezone

import pytest

from conftest import needs_pg
from datafeeder import cli as df_cli
from datafeeder import dbconfig, migrate, settings
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock, SystemClock
from datafeeder.config import get_instance
from datafeeder.errors import AuthError, ConfigError

pytestmark = [pytest.mark.unit, needs_pg]
_n = itertools.count()


def bar(ts, close=10.0):
    return {"ts": ts, "open": close - 1, "high": close + 1, "low": close - 2, "close": close, "volume": 100.0}


@pytest.fixture
def pg(pg_dsn, pg_schema, monkeypatch):
    """An instance whose backend is Postgres via DATAFEEDER_DB_URL, in a throwaway schema (named from the instance)."""
    import psycopg
    name = f"dft{os.getpid()}x{next(_n)}"
    monkeypatch.setenv("DATAFEEDER_DB_URL", pg_dsn)
    inst = get_instance(name)
    yield inst
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {dbconfig.schema_name(name)} CASCADE")


def cli(inst, *argv, fetcher=None, clock=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=clock or FakeClock(), fetcher=fetcher)
    return code, "\n".join(lines)


# ---- layout ------------------------------------------------------------------------------------------------------------
def test_bars_and_quotes_keep_their_columns_and_reads_do_not_return_the_helper_column(make_store):
    s = make_store("postgres")
    cols = lambda t: [r[0] for r in s.db.execute(  # noqa: E731
        "SELECT column_name FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=? "
        "ORDER BY ordinal_position", (t,))]
    assert cols("bars") == ["symbol", "timeframe", "ts", "ts_utc", "open", "high", "low", "close", "volume"]
    assert cols("quotes") == ["symbol", "ts", "ts_utc", "source", "price", "bid", "ask", "volume", "prev_close"]
    s.append_bars("AAA", "1d", [bar("2026-01-02")])
    s.append_quote("AAA", {"ts": "2026-01-05T11:59:00", "source": "c", "price": 1.0})
    assert list(s.read_bars("AAA")[0]) == ["symbol", "timeframe", "ts", "open", "high", "low", "close", "volume"]
    assert list(s.last_quote("AAA")) == ["symbol", "ts", "source", "price", "bid", "ask", "volume", "prev_close"]
    utc = s.db.execute("SELECT ts_utc FROM bars").fetchone()[0]
    assert utc.astimezone(timezone.utc).isoformat() == "2026-01-02T00:00:00+00:00"       # the same instant (session zone aside)


def test_text_keys_sort_bytewise_like_sqlite(make_store):
    """Whatever the database collation is, symbols and times order as SQLite's binary comparison does."""
    s = make_store("postgres")
    syms = ["B-1", "BA", "B.1", "A_B", "AB", "a", "Z", "B1"]
    for sym in syms:
        s.append_bars(sym, "1d", [bar("2026-01-02")])
    assert [r["symbol"] for r in s.summary()] == sorted(syms)
    s.append_bars("Q", "1h", [bar(f"2026-01-02T{h}") for h in ("10:00:00", "09:00:00+00:00", "10:00:00.5")])
    assert [b["ts"] for b in s.read_bars("Q", "1h")] == sorted(["2026-01-02T10:00:00", "2026-01-02T09:00:00+00:00", "2026-01-02T10:00:00.5"])


def test_a_time_that_is_not_iso_is_refused_and_nothing_is_written(make_store):
    s = make_store("postgres")
    with pytest.raises(ValueError, match="ISO"):
        s.append_bars("AAA", "1d", [bar("2026-01-02"), bar("yesterday")])
    assert s.read_bars("AAA") == [] and s.db.execute("SELECT COUNT(*) FROM bars_log").fetchone()[0] == 0


def test_a_failed_transaction_rolls_back_everything(make_store):
    from datafeeder import lists
    s = make_store("postgres")
    with pytest.raises(Exception):
        with s.db:
            s.db.execute("INSERT INTO lists (name, level, description, created_at) VALUES ('a', NULL, '', 'x')")
            s.db.execute("INSERT INTO lists (name, level, description, created_at) VALUES ('a', NULL, '', 'x')")   # duplicate
    assert lists.list_lists(s) == []


def test_reopening_is_idempotent_and_keeps_data(pg_dsn, pg_schema):
    from datafeeder.pgstore import PostgresMarketStore
    a = PostgresMarketStore(pg_dsn, pg_schema, FakeClock())
    a.append_bars("AAA", "1d", [bar("2026-01-02")])
    a.close()
    b = PostgresMarketStore(pg_dsn, pg_schema, FakeClock())
    assert len(b.read_bars("AAA")) == 1
    b.close()


def test_a_readonly_store_cannot_write(pg_dsn, pg_schema, make_store):
    from datafeeder.pgstore import PostgresMarketStore
    make_store("postgres")                                              # (schema of its own; unused)
    PostgresMarketStore(pg_dsn, pg_schema, FakeClock()).close()
    ro = PostgresMarketStore(pg_dsn, pg_schema, FakeClock(), readonly=True)
    try:
        assert ro.read_bars("AAA") == []
        with pytest.raises(Exception, match="read-only"):
            ro.append_bars("AAA", "1d", [bar("2026-01-02")])
    finally:
        ro.close()


# ---- single writer -----------------------------------------------------------------------------------------------------
def test_a_second_writer_on_the_same_database_refuses_to_start(pg_dsn, pg_schema):
    from datafeeder.pgstore import PostgresMarketStore
    a = PostgresMarketStore(pg_dsn, pg_schema, FakeClock())
    a.acquire_writer_lock()
    b = PostgresMarketStore(pg_dsn, pg_schema, FakeClock())             # a reader/CLI can still open it
    with pytest.raises(ConfigError, match="only one writer"):
        b.acquire_writer_lock()
    other = PostgresMarketStore(pg_dsn, pg_schema + "_o", FakeClock())  # another schema is another lock
    other.acquire_writer_lock()
    other.db.execute(f"DROP SCHEMA {pg_schema}_o CASCADE")
    other.close()
    a.close()                                                           # released with the first writer
    b.acquire_writer_lock()
    b.close()


def test_collect_once_refuses_while_another_collector_holds_the_lock(pg):
    holder = dbconfig.open_store(pg, FakeClock(), writer=True)
    try:
        code, text = cli(pg, "collect", "once")
        assert code == 1 and "only one writer" in text
        assert cli(pg, "symbols")[0] == 0                                # plain CLI use is not a writer
    finally:
        holder.close()


# ---- tokens live in the same Postgres ----------------------------------------------------------------------------------
def test_tokens_cli_uses_postgres_and_never_leaks_the_secret(pg, tmp_path):
    f = tmp_path / "t.token"
    code, text = cli(pg, "tokens", "create", "reader", "--ttl", "30d", "--file", str(f))
    token = f.read_text().strip()
    assert code == 0 and token not in text
    assert not pg.auth_db.exists()                                      # no SQLite token file on this backend
    store = dbconfig.open_store(pg, FakeClock())
    try:
        auth = AuthStore(store.db, FakeClock())
        assert auth.verify(token, "read").name == "reader"
        with pytest.raises(AuthError):
            auth.verify(token[:-1] + ("0" if token[-1] != "0" else "1"))
        dump = " ".join(str(v) for t in ("tokens", "audit") for r in store.db.execute(f"SELECT * FROM {t}") for v in r)
        assert token.split("_", 2)[2] not in dump
    finally:
        store.close()
    code, text = cli(pg, "tokens", "list")
    assert "reader" in text and token not in text


# ---- errors hide the connection string ---------------------------------------------------------------------------------
def test_connection_errors_do_not_contain_the_password():
    from datafeeder.pgdb import PgDb
    dsn = "postgresql://u:hunter2pass@127.0.0.1:1/none?connect_timeout=2"
    with pytest.raises(ConfigError) as e:
        PgDb(dsn, "datafeeder_x")
    assert "hunter2pass" not in str(e.value) and dsn not in str(e.value)


# ---- status, use, prepare ----------------------------------------------------------------------------------------------
def test_db_status_and_use_with_a_live_server(pg, pg_dsn, monkeypatch):
    code, text = cli(pg, "db", "status")
    assert code == 0 and "backend: postgres (from DATAFEEDER_DB_URL)" in text and "connection: ok, server" in text
    assert "timescaledb:" in text and "password: not shown" in text
    monkeypatch.delenv("DATAFEEDER_DB_URL")
    code, text = cli(pg, "db", "use", "postgres", "--dsn-file", _dsn_file(pg_dsn, pg))
    assert code == 0 and "connection: ok" in text and dbconfig.resolve(pg).source == "backend.json"
    assert cli(pg, "db", "test")[0] == 0


def _dsn_file(dsn, inst):
    p = inst.home / "given.dsn"
    p.write_text(dsn)
    return str(p)


def test_prepare_creates_a_missing_database_only_when_asked(pg, pg_dsn, monkeypatch):
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
    newdb = f"dftdb{os.getpid()}"
    base = conninfo_to_dict(pg_dsn)
    dsn = " ".join(f"{k}={v}" for k, v in {**base, "dbname": newdb}.items())
    monkeypatch.setenv("DATAFEEDER_DB_URL", dsn)
    assert cli(pg, "db", "prepare")[0] == 2                              # nothing requested: nothing done
    try:
        code, text = cli(pg, "db", "prepare", "--create-database")
        assert code == 0 and "created" in text
        assert "exists" in cli(pg, "db", "prepare", "--create-database")[1]
    finally:
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            c.execute(f"DROP DATABASE IF EXISTS {newdb}")


def test_prepare_timescaledb_reports_when_the_server_lacks_it(pg):
    code, text = cli(pg, "db", "prepare", "--timescaledb")
    assert code == 0 and "timescaledb:" in text and "plain tables" in text or "installed" in text


def test_hypertables_when_timescaledb_is_installed(make_store, pg_dsn):
    s = make_store("postgres")
    if not s.db.timescale_installed():
        pytest.skip("timescaledb is not installed in the test database")
    assert s.db.use_timescale() is None
    assert set(s.db.hypertables()) == {"bars", "quotes"}
    s.append_bars("AAA", "1d", [bar("2026-01-02")])
    assert s.read_bars("AAA")[0]["close"] == 10.0


# ---- migration both ways -----------------------------------------------------------------------------------------------
def _fill(inst):
    """A sqlite instance with a bit of everything."""
    from datafeeder import lists
    clock = FakeClock()
    s = dbconfig.open_store(inst, clock, backend=dbconfig.backend_for(inst, "sqlite"))
    A = {"actor": "t", "reason": "t"}
    s.append_bars("AAA", "1d", [bar("2026-01-02", 10), bar("2026-01-05", 11)], source="cboe")
    clock.advance(hours=1)
    s.append_bars("AAA", "1d", [bar("2026-01-05", 12)], source="cboe")           # a revision: two log versions
    s.append_quote("AAA", {"ts": "2026-01-05T11:59:00", "source": "cboe", "price": 1.5, "bid": 1.4})
    s.apply_adjustment("AAA", "1d", [bar("2026-01-02", 2.5)], "cboe", {"anchor_ts": "2026-01-02", "old_close": 10.0,
                                                                         "new_close": 2.5, "ratio": 4.0, "tolerance": 0.005})
    s.record_source_health("cboe", False, "down", clock.now())
    s.set_setting(settings.PROVIDERS_KEY, [{"name": "cboe", "adapter": "cboe", "interval_s": 60, "enabled": True}], **A)
    lists.add_level(s, "scan", "cboe", "bars", None, 60, None, **A)
    lists.create_list(s, "mine", "scan", **A)
    lists.add_members(s, "mine", ["AAA", "BBB"], **A)
    lists.remove_members(s, "mine", ["BBB"], **A)
    er = {"symbol": "AAA", "report_date": "2026-01-29", "period_end": "2025-12-31", "timing": "after_market",
          "currency": "USD", "estimate": 2.35, "actual": None}
    s.earnings_write([er], "eodhd")
    s.earnings_write([dict(er, report_date="2026-02-03")], "eodhd")             # moved: earnings_log has new, new, moved
    auth = AuthStore(inst.auth_db, clock)
    _, token = auth.create("reader", ttl="30d")
    auth.verify(token, "read")
    auth.close()
    s.close()
    return token


def _dump(inst, kind):
    clock = FakeClock()
    s = dbconfig.open_store(inst, clock, backend=dbconfig.backend_for(inst, kind), readonly=True)
    a = AuthStore(dbconfig.auth_target(inst, s), clock)
    try:
        out = {t: [r for batch in s.stream_rows(t, cols, order or s._SEQ) for r in batch] for t, (cols, order) in migrate.MARKET.items()}
        out.update({t: list(map(tuple, a._db.execute(f"SELECT {', '.join(c)} FROM {t} ORDER BY {o}"))) for t, (c, o) in migrate.AUTH.items()})
        return out
    finally:
        a.close()
        s.close()


def test_migrate_sqlite_to_postgres_and_back_is_exact_and_leaves_the_source_alone(pg, monkeypatch, capsys):
    token = _fill(pg)
    before = _dump(pg, "sqlite")
    sqlite_bytes = pg.market_db.read_bytes()
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 0, text
    assert "bars: 2 rows copied, count verified" in text and "bars_log: 4 rows" in text and token not in text
    assert _dump(pg, "postgres") == before                                 # every table, every row, in order
    assert pg.market_db.read_bytes() == sqlite_bytes                       # the source is untouched
    # the copy answers like the original, including point-in-time reads and a still-valid token
    sq = dbconfig.open_store(pg, FakeClock(), backend=dbconfig.backend_for(pg, "sqlite"))
    px = dbconfig.open_store(pg, FakeClock())
    asof = FakeClock().now()
    assert px.read_bars("AAA") == sq.read_bars("AAA") and px.read_bars_asof("AAA", "1d", asof) == sq.read_bars_asof("AAA", "1d", asof)
    assert px.summary() == sq.summary() and px.last_quote("AAA") == sq.last_quote("AAA")
    auth = AuthStore(px.db, FakeClock())
    assert auth.verify(token, "read").name == "reader"
    # identity counters continue after the copied ids
    px.set_setting("x", 1, actor="t", reason="t")
    assert px.db.execute("SELECT MAX(id) FROM settings_history").fetchone()[0] == len(before["settings_history"]) + 1
    assert [r[-1] for r in before["earnings_log"]] == ["new", "new", "moved"] and len(before["earnings"]) == 1
    px.earnings_write([{"symbol": "AAA", "report_date": "2026-04-30", "period_end": "2026-03-31", "timing": "unknown",
                        "currency": None, "estimate": None, "actual": None}], "eodhd")
    assert px.db.execute("SELECT MAX(id) FROM earnings_log").fetchone()[0] == len(before["earnings_log"]) + 1
    sq.close()
    px.close()
    # a non-empty target is refused, with nothing changed
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 1 and "not empty" in text and "--replace-target" in text
    # and back, replacing the (older) sqlite content
    mid = _dump(pg, "postgres")
    code, text = cli(pg, "db", "migrate", "--from", "postgres", "--to", "sqlite")
    assert code == 1 and "not empty" in text
    code, text = cli(pg, "db", "migrate", "--from", "postgres", "--to", "sqlite", "--replace-target")
    assert code == 0, text
    assert _dump(pg, "sqlite") == mid


def test_migrate_verification_failure_writes_nothing(pg, monkeypatch):
    _fill(pg)
    from datafeeder.pgstore import PostgresMarketStore
    real = PostgresMarketStore.table_count
    monkeypatch.setattr(PostgresMarketStore, "table_count", lambda self, t: real(self, t) + (1 if t == "quotes" and
                        real(self, "bars") else 0))
    # the emptiness check sees "rows" in quotes; use replace-target so the copy itself runs and then fails verification
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres", "--replace-target")
    assert code == 1 and "verification failed" in text and "quotes" in text
    monkeypatch.undo()
    monkeypatch.setenv("DATAFEEDER_DB_URL", os.environ["DATAFEEDER_TEST_PG_DSN"])
    px = dbconfig.open_store(pg, FakeClock())
    try:
        assert px.read_bars("AAA") == [] and px.table_count("bars_log") == 0     # rolled back
    finally:
        px.close()


def test_migrate_refuses_while_the_daemon_runs(pg):
    _fill(pg)
    pg.run_dir.mkdir(parents=True)
    pg.pidfile.write_text(str(os.getpid()))                               # this process "is" the daemon
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 1 and "stop it first" in text


def test_migrate_without_a_source_database_says_so(pg):
    code, text = cli(pg, "db", "migrate", "--from", "sqlite", "--to", "postgres")
    assert code == 1 and "nothing to copy" in text


# ---- the daemon on Postgres --------------------------------------------------------------------------------------------
def test_daemon_serves_bars_from_postgres_and_a_second_daemon_refuses(pg, tmp_path):
    from test_daemon import Fetcher, Running
    f = tmp_path / "t.token"
    assert cli(pg, "tokens", "create", "reader", "--ttl", "30d", "--file", str(f), clock=SystemClock())[0] == 0
    token = f.read_text().strip()
    store = dbconfig.open_store(pg, FakeClock())
    store.append_bars("AAA", "1d", [bar("2026-01-02"), bar("2026-01-05", 11)])
    store.close()
    with Running(pg, Fetcher()) as d:
        status, body = d.get("/v1/bars/AAA", token)
        assert status == 200 and [b["close"] for b in body["bars"]] == [10.0, 11.0]
        lines = []
        from datafeeder import daemon
        code = daemon.run(pg, lines.append, port=0, fetcher=Fetcher(), stop=__import__("threading").Event(), handle_signals=False)
        assert code == 1 and any("only one writer" in x for x in lines)
        assert not pg.auth_db.exists()
    time.sleep(0.1)


# ---- hardening: lost writer lock, pool timeouts ------------------------------------------------------------------------
def test_losing_the_writer_lock_connection_is_detected(pg_dsn, pg_schema):
    import psycopg
    from datafeeder.pgstore import PostgresMarketStore
    s = PostgresMarketStore(pg_dsn, pg_schema, FakeClock())
    s.acquire_writer_lock()
    s.check_writer_lock()                                                # healthy: silent
    with psycopg.connect(pg_dsn, autocommit=True) as c:                  # the server drops the lock's session
        c.execute("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND pid <> pg_backend_pid() "
                  "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
    with pytest.raises(ConfigError, match="lost the writer lock"):
        s.check_writer_lock()
    s.close()


def test_the_daemon_exits_with_an_error_when_it_loses_the_writer_lock(pg):
    import psycopg
    from test_daemon import Fetcher, Running
    with Running(pg, Fetcher()) as d:
        with psycopg.connect(os.environ["DATAFEEDER_TEST_PG_DSN"], autocommit=True) as c:
            c.execute("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND pid <> pg_backend_pid() "
                  "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
        d.thread.join(10)
        assert not d.thread.is_alive()
    assert d.code == 1 and any("lost the writer lock" in x for x in d.lines)


def test_a_pool_timeout_is_a_clean_error_not_a_traceback(pg, monkeypatch):
    import psycopg_pool
    from datafeeder.pgdb import PgDb

    def boom(self, sql, params=()):
        raise psycopg_pool.PoolTimeout("couldn't get a connection after 30.00 sec")
    monkeypatch.setattr(PgDb, "execute", boom)
    code, text = cli(pg, "status")
    assert code == 1 and text.startswith("error:") and "Traceback" not in text


def test_pgdb_turns_an_exhausted_pool_into_a_config_error(pg_dsn, pg_schema):
    import threading
    from datafeeder.pgdb import PgDb
    db = PgDb(pg_dsn, pg_schema, pool_max=1, pool_timeout=0.3)
    try:
        with db:                                                         # holds the only connection
            t = []
            th = threading.Thread(target=lambda: t.append(_try(db)))
            th.start()
            th.join(5)
        assert isinstance(t[0], ConfigError) and "pool" in str(t[0])
    finally:
        db.close()


def _try(db):
    try:
        db.execute("SELECT 1")
    except Exception as e:
        return e
