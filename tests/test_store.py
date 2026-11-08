"""market.db: idempotent bars and quotes, revisions of the last bar, ranges and limits, settings, health, old schema."""
import sqlite3
from datetime import datetime, timezone

import pytest

from datafeeder.clock import FakeClock
from datafeeder.store import MarketStore, clean_text

pytestmark = pytest.mark.unit


LOG_COLS = "symbol, timeframe, ts, ingest_time, source, open, high, low, close, volume"


def bar(ts, close=10.0, **kw):
    return {"ts": ts, "open": close - 1, "high": close + 1, "low": close - 2, "close": close, "volume": 100.0, **kw}


@pytest.fixture
def store(store_kind, make_store):
    """The shared suite below runs on every backend (Postgres only when DATAFEEDER_TEST_PG_DSN is set)."""
    return make_store(store_kind, FakeClock())


def test_append_is_idempotent_and_the_last_bar_can_be_revised(store):
    bars = [bar("2026-01-02"), bar("2026-01-05", 11)]
    assert store.append_bars("AAA", "1d", bars) == 2
    assert store.append_bars("AAA", "1d", bars) == 2
    assert len(store.read_bars("AAA")) == 2 and store.last_bar_ts("AAA") == "2026-01-05"
    store.append_bars("AAA", "1d", [bar("2026-01-05", 12.5, volume=999.0)])             # vendor revises the last bar
    rows = store.read_bars("AAA")
    assert len(rows) == 2 and rows[-1]["close"] == 12.5 and rows[-1]["volume"] == 999.0
    assert rows[0]["close"] == 10.0                                                      # others untouched


def test_read_ranges_order_and_last_n(store):
    store.append_bars("AAA", "1d", [bar(f"2026-01-{d:02d}") for d in (9, 2, 5, 7)])      # inserted out of order
    assert [b["ts"] for b in store.read_bars("AAA")] == ["2026-01-02", "2026-01-05", "2026-01-07", "2026-01-09"]
    assert [b["ts"] for b in store.read_bars("AAA", start="2026-01-05", end="2026-01-07")] == ["2026-01-05", "2026-01-07"]
    assert [b["ts"] for b in store.read_bars("AAA", limit=2)] == ["2026-01-07", "2026-01-09"]      # the LAST two, ascending
    assert [b["ts"] for b in store.read_bars("AAA", end="2026-01-07", limit=2)] == ["2026-01-05", "2026-01-07"]
    assert store.read_bars("AAA", start="2027-01-01") == [] and store.read_bars("ZZZ") == []
    assert store.last_bar_ts("ZZZ") is None


def test_timeframes_and_symbols_do_not_mix(store):
    store.append_bars("AAA", "1d", [bar("2026-01-02")])
    store.append_bars("AAA", "1h", [bar("2026-01-02T10:00:00")])
    store.append_bars("BBB", "1d", [bar("2026-01-03")])
    assert len(store.read_bars("AAA", "1d")) == 1 and len(store.read_bars("AAA", "1h")) == 1
    assert store.last_bar_ts("BBB") == "2026-01-03"


def test_quotes_last_and_idempotent(store):
    q = {"ts": "2026-01-05T11:59:00", "source": "cboe", "price": 11.2, "bid": 11.1, "ask": 11.3, "volume": 5, "prev_close": 11}
    store.append_quote("AAA", q)
    store.append_quote("AAA", q)
    assert store.db.execute("SELECT count(*) FROM quotes").fetchone()[0] == 1
    store.append_quote("AAA", dict(q, ts="2026-01-05T12:30:00", price=11.5))
    assert store.last_quote("AAA")["price"] == 11.5
    assert store.last_quote("NOPE") is None
    store.append_quote("BBB", {"ts": "2026-01-06T10:00:00", "source": "x", "price": 1.0})                 # optional fields may be missing
    assert store.last_quote("BBB")["bid"] is None


def test_summary_matches_the_old_series_store_without_news(store):
    store.append_bars("AAA", "1d", [bar("2026-01-02"), bar("2026-01-05")])
    store.append_bars("AAA", "1h", [bar("2026-01-02T10:00:00")])                        # not counted in `bars`
    store.append_quote("AAA", {"ts": "2026-01-05T11:59:00", "source": "cboe", "price": 1.0})
    store.append_quote("QQQQ", {"ts": "2026-01-06T10:00:00", "source": "cboe", "price": 2.0})   # quote only
    assert store.summary() == [
        {"symbol": "AAA", "bars": 2, "first_bar": "2026-01-02", "last_bar": "2026-01-05", "last_quote": "2026-01-05T11:59:00"},
        {"symbol": "QQQQ", "bars": 0, "first_bar": None, "last_bar": None, "last_quote": "2026-01-06T10:00:00"}]


def test_settings_have_history_and_no_change_writes_nothing(store):
    assert store.get_setting("x", "d") == "d"
    assert store.set_setting("x", [1], actor="a", reason="r") is True
    assert store.set_setting("x", [1], actor="a", reason="r") is False
    assert store.set_setting("x", [2], actor="a", reason="r") is True
    assert store.get_setting("x") == [2]
    assert store.db.execute("SELECT count(*) FROM settings_history").fetchone()[0] == 2
    old = store.db.execute("SELECT old_value, new_value FROM settings_history ORDER BY id DESC").fetchone()
    assert (old["old_value"], old["new_value"]) == ("[1]", "[2]")
    with pytest.raises(ValueError):
        store.set_setting("x", 1, actor="", reason="r")


def test_source_health_counts_failures_and_cleans_text(store):
    t = datetime(2026, 1, 5, tzinfo=timezone.utc)
    store.record_source_health("cboe", True, "fine", t)
    store.record_source_health("cboe", False, "bad\x00\n  thing " + "x" * 500, t)
    store.record_source_health("cboe", False, "again", t)
    h = store.source_health()[0]
    assert h["ok"] is False and h["consecutive_failures"] == 2 and h["last_ok_at"].startswith("2026-01-05")
    store.record_source_health("cboe", True, "back", t)
    assert store.source_health()[0]["consecutive_failures"] == 0
    assert clean_text("a\x00b\n\n c" + "z" * 1000).startswith("a b c") and len(clean_text("x" * 1000)) == 300
    with pytest.raises(ValueError):
        store.record_source_health("c", True, "x", datetime(2026, 1, 5))                 # naive time refused


def test_naive_times_are_refused_in_settings_clock(tmp_path):
    from datafeeder.store import fmt_time
    with pytest.raises(ValueError):
        fmt_time(datetime(2026, 1, 1))
    assert fmt_time(datetime(2026, 1, 1, tzinfo=timezone.utc)) == "2026-01-01T00:00:00.000000Z"


def test_opens_a_database_written_by_the_old_series_store(tmp_path):
    """The trading system's series/market.db (bars, quotes, news tables) opens as is; data and extra tables stay."""
    path = tmp_path / "old.db"
    old = sqlite3.connect(path)
    old.executescript("""
    CREATE TABLE bars (symbol TEXT NOT NULL, timeframe TEXT NOT NULL, ts TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL,
        low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL, PRIMARY KEY (symbol, timeframe, ts));
    CREATE TABLE quotes (symbol TEXT NOT NULL, ts TEXT NOT NULL, source TEXT NOT NULL, price REAL, bid REAL, ask REAL,
        volume REAL, prev_close REAL, PRIMARY KEY (symbol, ts, source));
    CREATE TABLE news (id TEXT PRIMARY KEY, symbol TEXT NOT NULL, title TEXT NOT NULL);
    INSERT INTO bars VALUES ('NVDA','1d','2026-01-02',1,2,0.5,1.5,100);
    INSERT INTO news VALUES ('a','NVDA','headline');
    """)
    old.commit()
    old.close()
    store = MarketStore(path, FakeClock())
    assert store.read_bars("NVDA")[0]["close"] == 1.5 and store.summary()[0]["bars"] == 1
    store.close()
    check = sqlite3.connect(path)
    assert check.execute("SELECT count(*) FROM news").fetchone()[0] == 1               # left alone
    check.close()


def test_the_database_is_plain_sqlite_with_the_old_bars_schema(tmp_path):
    path = tmp_path / "market.db"
    s = MarketStore(path, FakeClock())
    s.append_bars("NVDA", "1d", [bar("2026-01-02", 5)])
    s.append_quote("NVDA", {"ts": "t", "source": "cboe", "price": 5.0})
    s.set_setting("watchlist", ["NVDA"], actor="t", reason="t")
    s.close()
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)       # a plain reader, no datafeeder code involved
    try:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        cols = [(r[1], r[2], r[5]) for r in db.execute("PRAGMA table_info(bars)")]
        assert cols == [("symbol", "TEXT", 1), ("timeframe", "TEXT", 2), ("ts", "TEXT", 3), ("open", "REAL", 0),
                        ("high", "REAL", 0), ("low", "REAL", 0), ("close", "REAL", 0), ("volume", "REAL", 0)]
        assert [r[1] for r in db.execute("PRAGMA table_info(quotes)")] == [
            "symbol", "ts", "source", "price", "bid", "ask", "volume", "prev_close"]
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"bars", "quotes", "source_health", "settings", "settings_history"} <= tables
        assert db.execute("SELECT close FROM bars WHERE symbol='NVDA'").fetchone()[0] == 5.0
    finally:
        db.close()


def _log(store):
    return [dict(r) for r in store.db.execute(f"SELECT {LOG_COLS} FROM bars_log ORDER BY {store._SEQ}")]


def test_old_db_gets_bars_log_seeded_as_migrated(tmp_path):
    path = tmp_path / "old.db"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE bars (symbol TEXT NOT NULL, timeframe TEXT NOT NULL, ts TEXT NOT NULL, open REAL NOT NULL,"
               " high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,"
               " PRIMARY KEY (symbol, timeframe, ts))")
    db.execute("INSERT INTO bars VALUES ('AAA','1d','2026-01-02',1,2,0.5,1.5,10)")
    db.commit()
    db.close()
    s = MarketStore(path, FakeClock())
    log = _log(s)
    assert len(log) == 1 and log[0]["source"] == "migrated" and log[0]["ingest_time"] == "2026-01-05T14:30:00.000000Z"
    assert s.read_bars("AAA")[0]["close"] == 1.5                                   # bars untouched
    s.close()
    s = MarketStore(path, FakeClock())                                             # reopening does not seed again
    assert len(_log(s)) == 1
    s.close()


def test_new_db_has_empty_log_and_append_logs_new_bars(store):
    assert _log(store) == []
    store.append_bars("AAA", "1d", [bar("2026-01-02")], source="cboe")
    log = _log(store)
    assert len(log) == 1 and log[0]["source"] == "cboe" and log[0]["ingest_time"] == "2026-01-05T14:30:00.000000Z"


def test_unchanged_refetch_logs_nothing_and_revision_appends_a_version(store):
    store.append_bars("AAA", "1d", [bar("2026-01-02", 10)], source="cboe")
    store.clock.advance(hours=1)
    store.append_bars("AAA", "1d", [bar("2026-01-02", 10)], source="cboe")
    assert len(_log(store)) == 1
    store.clock.advance(hours=1)
    store.append_bars("AAA", "1d", [bar("2026-01-02", 12)], source="cboe")
    log = _log(store)
    assert [r["close"] for r in log] == [10, 12] and log[1]["ingest_time"] == "2026-01-05T16:30:00.000000Z"
    assert store.read_bars("AAA")[0]["close"] == 12


def test_asof_returns_the_version_known_then(store):
    store.append_bars("AAA", "1d", [bar("2026-01-02", 10)], source="cboe")           # 14:30
    t1 = store.clock.now()
    store.clock.advance(hours=2)
    store.append_bars("AAA", "1d", [bar("2026-01-02", 12), bar("2026-01-05", 20)], source="cboe")   # 16:30
    assert [(b["ts"], b["close"]) for b in store.read_bars_asof("AAA", "1d", t1)] == [("2026-01-02", 10)]
    now = store.read_bars_asof("AAA", "1d", store.clock.now())
    assert [(b["ts"], b["close"]) for b in now] == [("2026-01-02", 12), ("2026-01-05", 20)]
    assert now[0]["source"] == "cboe" and "ingest_time" in now[0]
    assert store.read_bars_asof("AAA", "1d", datetime(2026, 1, 1, tzinfo=timezone.utc)) == []
    assert [b["ts"] for b in store.read_bars_asof("AAA", "1d", store.clock.now(), limit=1)] == ["2026-01-05"]
    assert [b["ts"] for b in store.read_bars_asof("AAA", "1d", store.clock.now(), start="2026-01-05")] == ["2026-01-05"]


def test_a_readonly_sqlite_store_creates_nothing_and_cannot_write(tmp_path):
    """Migration opens its source read-only: an old-schema file gets no new tables, no WAL switch, no byte changed."""
    import sqlite3
    from datafeeder.errors import ConfigError
    path = tmp_path / "old.db"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE bars (symbol TEXT, timeframe TEXT, ts TEXT, open REAL, high REAL, low REAL, close REAL, volume REAL)")
    con.commit()
    con.close()
    before = path.read_bytes()
    s = MarketStore(path, readonly=True)
    try:
        assert s.db.execute("SELECT COUNT(*) FROM bars").fetchone()[0] == 0
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            s.db.execute("DELETE FROM bars")
        s.check_writer_lock()                                            # no lock on SQLite: a no-op
    finally:
        s.close()
    assert path.read_bytes() == before and sorted(p.name for p in tmp_path.glob("old.db*")) == ["old.db"]
    with pytest.raises(ConfigError, match="no SQLite database"):
        MarketStore(tmp_path / "missing.db", readonly=True)
    assert not (tmp_path / "missing.db").exists()


def test_open_store_passes_readonly_to_sqlite(temp_home):
    from datafeeder import dbconfig
    from datafeeder.config import get_instance
    inst = get_instance("ro", temp_home)
    dbconfig.open_store(inst).close()
    s = dbconfig.open_store(inst, readonly=True)
    try:
        import sqlite3
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            s.db.execute("DELETE FROM bars")
    finally:
        s.close()
