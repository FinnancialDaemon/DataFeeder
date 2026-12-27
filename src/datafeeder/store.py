"""Market store: `market.db` (SQLite, WAL), the feeder's own file.

Daily bars and quote snapshots, per-provider health and the user's settings. The `bars` and `quotes` tables keep the
layout the trading system's series store had (`series/market.db`), so an existing file opens as is and the plain
SQLite file stays readable by any tool. Every write is idempotent (primary keys, INSERT OR REPLACE), so a collector
run can repeat, and a vendor revision of the last bar simply replaces it. Times of settings and health are UTC ISO
text. `ts` of a daily bar is the ISO date as the provider gave it.
"""
import json
import math
import re
import sqlite3
import threading
from datetime import date, datetime, timezone
from pathlib import Path

from datafeeder import market, sink
from datafeeder.clock import Clock, SystemClock
from datafeeder.errors import ConfigError

SCHEMA = """
CREATE TABLE IF NOT EXISTS bars (
    symbol TEXT NOT NULL, timeframe TEXT NOT NULL, ts TEXT NOT NULL,
    open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
    PRIMARY KEY (symbol, timeframe, ts)
);
CREATE TABLE IF NOT EXISTS quotes (
    symbol TEXT NOT NULL, ts TEXT NOT NULL, source TEXT NOT NULL,
    price REAL, bid REAL, ask REAL, volume REAL, prev_close REAL,
    PRIMARY KEY (symbol, ts, source)
);
CREATE TABLE IF NOT EXISTS source_health (
    source TEXT PRIMARY KEY, ok INTEGER NOT NULL, detail TEXT, at TEXT NOT NULL,
    last_ok_at TEXT, consecutive_failures INTEGER NOT NULL DEFAULT 0
);
-- The user's choices (providers, intervals, domain allow-list, watchlist, contact) live in market.db, so the feeder
-- runs without any other database; every change is a history row.
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS settings_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, actor TEXT NOT NULL, reason TEXT NOT NULL,
    key TEXT NOT NULL, old_value TEXT, new_value TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS quotes_symbol_ts ON quotes (symbol, ts);
-- The newest quote of each symbol, kept as quotes are written, so reading it never scans `quotes` (which can be pruned by the
-- user's quotes.retention_days setting; this table is not). Rebuilt from `quotes` when the table is first created.
CREATE TABLE IF NOT EXISTS latest_quote (
    symbol TEXT PRIMARY KEY, ts TEXT NOT NULL, source TEXT NOT NULL,
    price REAL, bid REAL, ask REAL, volume REAL, prev_close REAL
);
-- Point-in-time log of bars: append-only, one row per version of a bar (ts = event time, ingest_time = when this feeder
-- first stored that version). `bars` stays the current view; the log keeps first-seen values and revisions.
CREATE TABLE IF NOT EXISTS bars_log (
    symbol TEXT NOT NULL, timeframe TEXT NOT NULL, ts TEXT NOT NULL, ingest_time TEXT NOT NULL, source TEXT NOT NULL,
    open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS bars_log_key ON bars_log (symbol, timeframe, ts, ingest_time);
-- Re-adjustments the collector detected (a split makes the provider rewrite the whole history). ratio = old close / new
-- close at the anchor date: about 4.0 for a 4:1 split, about 0.1 for a 1:10 reverse split.
CREATE TABLE IF NOT EXISTS adjustment_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, timeframe TEXT NOT NULL, detected_at TEXT NOT NULL,
    source TEXT NOT NULL, anchor_ts TEXT NOT NULL, old_close REAL NOT NULL, new_close REAL NOT NULL, ratio REAL NOT NULL,
    tolerance REAL NOT NULL, bars_rewritten INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS adjustment_events_symbol ON adjustment_events (symbol, detected_at);
-- Ticker lists and levels (the user's collection plan; managed at the CLI only, see lists.py). A level is a data
-- granularity with its own provider, kind ('bars' or 'quotes') and refresh interval; a list is a named set of symbols
-- assigned to at most one level. Members are never deleted: removing one sets removed_at.
CREATE TABLE IF NOT EXISTS levels (
    name TEXT PRIMARY KEY, provider TEXT NOT NULL, kind TEXT NOT NULL, timeframe TEXT, interval_s REAL,
    max_symbols INTEGER, description TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lists (
    name TEXT PRIMARY KEY, level TEXT, description TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS list_members (
    id INTEGER PRIMARY KEY AUTOINCREMENT, list TEXT NOT NULL, symbol TEXT NOT NULL, added_at TEXT NOT NULL, removed_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS list_members_active ON list_members (list, symbol) WHERE removed_at IS NULL;
CREATE INDEX IF NOT EXISTS list_members_symbol ON list_members (symbol);
CREATE TABLE IF NOT EXISTS lists_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, actor TEXT NOT NULL, reason TEXT NOT NULL,
    subject TEXT NOT NULL, old_value TEXT, new_value TEXT
);
-- The generic event sink (sink.py): facts waiting to be posted, queued in the transaction that wrote the item, and a few
-- counters. Empty and unused while the sink is off.
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, subject TEXT NOT NULL, ref TEXT NOT NULL,
    event_time TEXT NOT NULL, payload TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE (kind, subject, ref)
);
CREATE TABLE IF NOT EXISTS sink_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
-- Symbols fetched ONCE by `datafeeder lookup` (lookup.py): never in a list or level, never collected on a schedule. `owns_bars` = 1
-- when the lookup created the bars (a purge deletes them only then); bars_first/last are NULL when it did not.
CREATE TABLE IF NOT EXISTS adhoc_symbols (
    symbol TEXT PRIMARY KEY, provider TEXT NOT NULL, first_lookup_at TEXT NOT NULL, last_lookup_at TEXT NOT NULL,
    lookups INTEGER NOT NULL, bars_first TEXT, bars_last TEXT, requests INTEGER NOT NULL, owns_bars INTEGER NOT NULL DEFAULT 0
);
-- Earnings calendar (earnings.py, `datafeeder earnings collect`): the current view, one row per (symbol, report_date); a
-- re-fetch updates it (estimates and actuals are revised; fetched_at = the last fetch that confirmed the row). timing is
-- before_market | after_market | unknown; period_end is the fiscal period end. `earnings_log` is append-only, like bars_log:
-- one row per version first seen (event 'new' or 'revised') and one per row dropped because the same period was re-dated
-- (event 'moved': the old report_date and its last values; a row that already has an actual is never dropped as moved).
-- unconfirmed_since (NULL = confirmed) and moved_to: the latest successful collection did not confirm this date (it left the
-- report out, or placed the same period at moved_to, outside the window it stored); earnings.py decides, nothing is deleted.
CREATE TABLE IF NOT EXISTS earnings (
    symbol TEXT NOT NULL, report_date TEXT NOT NULL, period_end TEXT, timing TEXT NOT NULL, currency TEXT,
    estimate REAL, actual REAL, market_cap REAL, num_estimates INTEGER, provider TEXT NOT NULL, fetched_at TEXT NOT NULL,
    unconfirmed_since TEXT, moved_to TEXT,
    PRIMARY KEY (symbol, report_date)
);
CREATE TABLE IF NOT EXISTS earnings_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, report_date TEXT NOT NULL, period_end TEXT,
    timing TEXT NOT NULL, currency TEXT, estimate REAL, actual REAL, market_cap REAL, num_estimates INTEGER,
    provider TEXT NOT NULL, fetched_at TEXT NOT NULL, event TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS earnings_log_symbol ON earnings_log (symbol, report_date, id);
CREATE INDEX IF NOT EXISTS earnings_report_date ON earnings (report_date, symbol);
-- Analyst ratings (ratings.py): append-only raw vendor rows, one row per provider revision; never an UPDATE, never a
-- delete. rating is one of the six Rating levels (ratings.py), target is the provider's price target (NULL when absent).
CREATE TABLE IF NOT EXISTS ratings (
    id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, rating TEXT NOT NULL, target REAL,
    provider TEXT NOT NULL, ts TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ratings_symbol_ts ON ratings (symbol, ts, id);
"""
# Newest quote per symbol (ties on ts: the smaller source name, as `last_quote` always chose). Plain SQL for both backends.
LATEST_QUOTE_FILL = (
    "INSERT INTO latest_quote (symbol, ts, source, price, bid, ask, volume, prev_close)"
    " SELECT symbol, ts, source, price, bid, ask, volume, prev_close FROM ("
    " SELECT symbol, ts, source, price, bid, ask, volume, prev_close,"
    " ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ts DESC, source) AS rn FROM quotes) t WHERE rn = 1")
_CTRL = re.compile(r"[\x00-\x1f\x7f]")
DETAIL_MAX = 300
BAR_COLUMNS = "symbol, timeframe, ts, open, high, low, close, volume"
BAR_FIELDS = ("ts", "open", "high", "low", "close", "volume")
QUOTE_COLUMNS = "symbol, ts, source, price, bid, ask, volume, prev_close"
QUOTE_FIELDS = ("symbol", "ts", "source", "price", "bid", "ask", "volume", "prev_close")


TABLES = ("bars", "quotes", "source_health", "settings", "settings_history", "bars_log", "adjustment_events", "levels",
          "lists", "list_members", "lists_history", "outbox", "sink_state", "adhoc_symbols", "earnings", "earnings_log",
          "ratings")
EARNINGS_COLUMNS = ("symbol", "report_date", "period_end", "timing", "currency", "estimate", "actual",
                    "market_cap", "num_estimates", "provider", "fetched_at")
EARNINGS_MARKS = ("unconfirmed_since", "moved_to")      # of the current view only, never of `earnings_log`
_EARNINGS_READ = ", ".join(EARNINGS_COLUMNS + EARNINGS_MARKS)
_EARNINGS_VALUES = ("period_end", "timing", "currency", "estimate", "actual", "market_cap", "num_estimates")
_ENRICHMENT_VALUES = ("market_cap", "num_estimates")


def _export_columns(columns, have) -> str:
    """The select list of an export: an earnings mark the source table lacks (an older database) reads as NULL."""
    return ", ".join(f"NULL AS {c}" if c in EARNINGS_MARKS and c not in have else c for c in columns)


def _table(name: str) -> str:
    if name not in TABLES:
        raise ValueError(f"unknown table {name!r}")
    return name


def valid_bar(o, h, l, c, v) -> bool:
    """True when the OHLCV numbers can be a real bar: all finite, prices above 0, volume not negative, high >= low."""
    if not all(math.isfinite(x) for x in (o, h, l, c, v)):
        return False
    return min(o, h, l, c) > 0 and v >= 0 and l <= h


def _same(a, b) -> bool:
    """Equality of two number tuples in which NaN equals NaN (a stored NaN must not look like a revision every time)."""
    return len(a) == len(b) and all(x == y or (x != x and y != y) for x, y in zip(a, b))


def fmt_time(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError("naive datetime: times must be timezone-aware")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def clean_text(text, limit: int = DETAIL_MAX) -> str:
    """Outside text as a plain one-line string: control characters and runs of spaces collapsed, length capped."""
    return " ".join(_CTRL.sub(" ", text or "").split())[:limit]


class MarketStore:
    """The SQLite backend (the default). `PostgresMarketStore` (pgstore.py) has the same public methods; `dbconfig.open_store`
    picks one. Both keep the table layout above, so everything above this class (collector, lists, API) is backend-blind."""
    _SEQ = "rowid"                 # insertion order of bars_log rows (Postgres: the `seq` identity column)
    kind = "sqlite"

    def __init__(self, path, clock: Clock | None = None, *, readonly: bool = False):
        """`readonly=True` (the migration source): the file must exist; nothing is created, switched or written."""
        self.clock = clock or SystemClock()
        self._lock = threading.RLock()
        if readonly:
            if not Path(path).exists():
                raise ConfigError(f"no SQLite database at {path}")
            self.db = sqlite3.connect(f"{Path(path).absolute().as_uri()}?mode=ro", uri=True, check_same_thread=False)
            self.db.row_factory = sqlite3.Row
            return
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path), check_same_thread=False, timeout=15.0)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        had_log = self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='bars_log'").fetchone()
        had_latest = self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='latest_quote'").fetchone()
        self.db.executescript(SCHEMA)
        for tbl in ("earnings", "earnings_log"):
            cols = {r["name"] for r in self.db.execute(f"PRAGMA table_info({tbl})").fetchall()}
            with self.db:
                if "market_cap" not in cols:
                    self.db.execute(f"ALTER TABLE {tbl} ADD COLUMN market_cap REAL")
                if "num_estimates" not in cols:
                    self.db.execute(f"ALTER TABLE {tbl} ADD COLUMN num_estimates INTEGER")
                for mark in EARNINGS_MARKS if tbl == "earnings" else ():
                    if mark not in cols:                       # existing rows start confirmed (NULL)
                        self.db.execute(f"ALTER TABLE {tbl} ADD COLUMN {mark} TEXT")
        if not had_latest:               # migration: an older file has quotes but no latest_quote table yet
            with self.db:
                self.db.execute(LATEST_QUOTE_FILL)
        if not had_log:
            # An older file: its bars have no history. Seed one row per current bar, honestly marked 'migrated' with the
            # migration time as ingest_time (the real first-seen time is unknown). A new empty file seeds nothing.
            with self.db:
                self.db.execute(
                    "INSERT INTO bars_log (symbol, timeframe, ts, ingest_time, source, open, high, low, close, volume)"
                    " SELECT symbol, timeframe, ts, ?, 'migrated', open, high, low, close, volume FROM bars",
                    (fmt_time(self.clock.now()),))

    def close(self) -> None:
        with self._lock:
            self.db.close()

    def acquire_writer_lock(self) -> None:
        """One collector per store. SQLite relies on the daemon's pidfile; Postgres takes an advisory lock (pgstore.py)."""

    def check_writer_lock(self) -> None:
        """Raises ConfigError when a held writer lock was lost (Postgres only; SQLite has none)."""

    # whole-table export/import, for `datafeeder db migrate` (migrate.py) ---------------------------------------
    def table_count(self, table: str) -> int:
        return self.db.execute(f"SELECT COUNT(*) FROM {_table(table)}").fetchone()[0]

    def stream_rows(self, table: str, columns, order: str, size: int = 5000):
        """Rows of `table` (tuples of `columns`) in `order`, in batches, without holding the table in memory. An earnings
        mark a read-only older file does not have yet reads as NULL."""
        have = {r[1] for r in self.db.execute(f"PRAGMA table_info({_table(table)})")}
        select = _export_columns(columns, have)
        cur = self.db.execute(f"SELECT {select} FROM {_table(table)} ORDER BY {order}")
        while batch := cur.fetchmany(size):
            yield [tuple(r) for r in batch]

    def import_rows(self, table: str, columns, rows) -> None:
        self.db.executemany(f"INSERT INTO {_table(table)} ({', '.join(columns)}) VALUES ({','.join('?' * len(columns))})", rows)

    def clear_table(self, table: str) -> None:
        self.db.execute(f"DELETE FROM {_table(table)}")

    def finish_import(self, tables) -> None:
        """Called once after an import (Postgres re-seats its identity counters)."""

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()

    # bars ---------------------------------------------------------------------------------------------------
    def append_bars(self, symbol: str, timeframe: str, bars: list[dict], source: str = "unknown") -> int:
        """Insert bars; an existing (symbol, timeframe, ts) is replaced (a vendor may revise the last bar). Returns rows given.
        In the same transaction each bar that is new or whose OHLCV differs from its latest logged version is appended to
        `bars_log` (ingest_time = now, source = the provider); an unchanged refetch logs nothing."""
        rows = self._rows(symbol, timeframe, bars)
        stamp = fmt_time(self.clock.now())
        with self._lock, self.db:
            self._write_bars(rows, stamp, source)
        return len(rows)

    @staticmethod
    def _rows(symbol, timeframe, bars):
        """Rows for the store. A bar that is not finite, has a non-positive price, has high < low or a negative volume is dropped, never stored (see `valid_bar`)."""
        rows = []
        for b in bars:
            try:
                o, h, l, c, v = (float(b[k]) for k in ("open", "high", "low", "close", "volume"))
            except (KeyError, TypeError, ValueError):
                continue
            if valid_bar(o, h, l, c, v):
                rows.append((symbol, timeframe, str(b["ts"]), o, h, l, c, v))
        return rows

    def _write_bars(self, rows, stamp, source) -> int:
        """Replace the current rows and log each changed version (caller holds the lock and the transaction). Returns
        how many bars were logged (new or changed)."""
        on = self._sink_on()
        fresh_symbol = bool(on and rows and self.db.execute(
            "SELECT 1 FROM bars_log WHERE symbol=? AND timeframe=? LIMIT 1", rows[0][:2]).fetchone() is None)
        self._upsert_bars(rows)
        logged, new_ts, to_log = 0, [], []
        now = self.clock.now() if on else None
        # One read for the latest logged version of every bar given (they lie in one ts range), not one query per bar.
        latest = {}
        if rows:
            lo, hi = min(r[2] for r in rows), max(r[2] for r in rows)
            for lr in self.db.execute(
                    "SELECT ts, open, high, low, close, volume, ingest_time FROM bars_log WHERE symbol=? AND timeframe=?"
                    f" AND ts>=? AND ts<=? ORDER BY ts, ingest_time, {self._SEQ}", (*rows[0][:2], lo, hi)).fetchall():
                latest[lr[0]] = tuple(lr)[1:]            # rows come oldest version first, so the last one wins
        for r in rows:
            last = latest.get(r[2])
            if last is None or not _same(tuple(last)[:5], r[3:]):
                to_log.append((*r[:3], stamp, source, *r[3:]))
                latest[r[2]] = (*r[3:], stamp)
                logged += 1
            # A bar fact goes out once, when a version is seen after the session close (final), changed or not; see sink.py.
            if on:
                close = market.session_close(self, r[2])
                if close is None:
                    if last is None:
                        new_ts.append((r, None))
                elif now >= close and (last is None or str(last[5]) < fmt_time(close)):
                    new_ts.append((r, close))
        if to_log:
            self.db.executemany(
                "INSERT INTO bars_log (symbol, timeframe, ts, ingest_time, source, open, high, low, close, volume)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)", to_log)
        if on and new_ts:
            if fresh_symbol:          # a first backfill announces only its newest bar, not years of history
                new_ts = [max(new_ts, key=lambda x: x[0][2])]
            self._queue([sink.bar_fact(r[0], r[1], r[2], None if c is None else fmt_time(c)) for r, c in new_ts], stamp)
        return logged

    def _upsert_bars(self, rows) -> None:
        self.db.executemany(
            "INSERT OR REPLACE INTO bars (symbol, timeframe, ts, open, high, low, close, volume) VALUES (?,?,?,?,?,?,?,?)", rows)

    def prepend_bars(self, symbol: str, timeframe: str, bars: list[dict], source: str = "unknown") -> int:
        """Add history BEHIND the earliest stored bar: only bars with ts strictly older than it are written; every other bar
        given is dropped, so a stored bar is never replaced or revised. A symbol with no stored bars gets nothing (a first
        backfill is `append_bars`). Each new bar is logged in `bars_log` with ingest_time = now (it was not known earlier).
        No event is queued: backfilled history is not news. Returns the number of bars added."""
        rows = self._rows(symbol, timeframe, bars)
        stamp = fmt_time(self.clock.now())
        with self._lock, self.db:
            first = self.db.execute("SELECT MIN(ts) AS ts FROM bars WHERE symbol=? AND timeframe=?", (symbol, timeframe)).fetchone()["ts"]
            if first is None:
                return 0
            rows = [r for r in rows if r[2] < first]
            if rows:
                self._upsert_bars(rows)
                self.db.executemany(
                    "INSERT INTO bars_log (symbol, timeframe, ts, ingest_time, source, open, high, low, close, volume)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?)", [(*r[:3], stamp, source, *r[3:]) for r in rows])
        return len(rows)

    def apply_adjustment(self, symbol: str, timeframe: str, bars: list[dict], source: str, event: dict) -> int:
        """One transaction: rewrite `bars` (the provider's re-adjusted history) and record the event (anchor_ts,
        old_close, new_close, ratio, tolerance). Every changed bar is appended to `bars_log`, so the old and the new
        scale both stay readable point-in-time. Returns the number of bars whose values changed."""
        rows = self._rows(symbol, timeframe, bars)
        stamp = fmt_time(self.clock.now())
        with self._lock, self.db:
            changed = self._write_bars(rows, stamp, source)
            self.db.execute(
                "INSERT INTO adjustment_events (symbol, timeframe, detected_at, source, anchor_ts, old_close, new_close, ratio,"
                " tolerance, bars_rewritten) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (symbol, timeframe, stamp, source, event["anchor_ts"], event["old_close"], event["new_close"],
                 event["ratio"], event["tolerance"], changed))
            if self._sink_on():
                self._queue([sink.split_fact(symbol, timeframe, stamp, event["ratio"])], stamp)
        return changed

    def read_adjustments(self, symbol: str | None = None, limit: int | None = None) -> list[dict]:
        """Detected re-adjustments, newest first; optionally one symbol and the last `limit` events."""
        sql, args = "SELECT * FROM adjustment_events", []
        if symbol:
            sql += " WHERE symbol=?"
            args.append(symbol)
        sql += " ORDER BY detected_at DESC, id DESC"
        if limit is not None:
            sql += " LIMIT ?"
            args.append(int(limit))
        with self._lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def read_bars_asof(self, symbol: str, timeframe: str, asof, start: str | None = None, end: str | None = None,
                       limit: int | None = None) -> list[dict]:
        """Point-in-time read: per `ts` the latest logged version with ingest_time <= asof (a datetime or the text
        fmt_time gives). Rows carry the bar fields plus `ingest_time` and `source`. Bars with no logged version that early
        are absent. Same range and limit rules as read_bars."""
        asof = fmt_time(asof) if isinstance(asof, datetime) else asof
        sql = ("SELECT l.ts, l.open, l.high, l.low, l.close, l.volume, l.ingest_time, l.source FROM bars_log l"
               f" WHERE l.symbol=? AND l.timeframe=? AND l.ts>=? AND l.ts<=? AND l.{self._SEQ} = (SELECT m.{self._SEQ} FROM bars_log m"
               f" WHERE m.symbol=l.symbol AND m.timeframe=l.timeframe AND m.ts=l.ts AND m.ingest_time<=?"
               f" ORDER BY m.ingest_time DESC, m.{self._SEQ} DESC LIMIT 1)")
        args = [symbol, timeframe, start or "", end or "￿", asof]
        if limit is None:
            sql += " ORDER BY l.ts"
        else:
            sql = f"SELECT * FROM ({sql} ORDER BY l.ts DESC LIMIT ?) t ORDER BY ts"
            args.append(int(limit))
        with self._lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def read_bars(self, symbol: str, timeframe: str = "1d", start: str | None = None, end: str | None = None,
                  limit: int | None = None) -> list[dict]:
        """Bars oldest first with the full row (symbol and timeframe included). `start` and `end` are inclusive text
        bounds on `ts`. With `limit`, the LAST `limit` bars of the range."""
        sql = f"SELECT {BAR_COLUMNS} FROM bars WHERE symbol=? AND timeframe=? AND ts>=? AND ts<=?"
        args = [symbol, timeframe, start or "", end or "￿"]
        if limit is None:
            sql += " ORDER BY ts"
        else:
            sql = f"SELECT * FROM ({sql} ORDER BY ts DESC LIMIT ?) t ORDER BY ts"
            args.append(int(limit))
        with self._lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def last_bar_ts(self, symbol: str, timeframe: str = "1d") -> str | None:
        with self._lock:
            row = self.db.execute("SELECT MAX(ts) AS ts FROM bars WHERE symbol=? AND timeframe=?", (symbol, timeframe)).fetchone()
        return row["ts"]

    def first_bar_ts(self, symbol: str, timeframe: str = "1d") -> str | None:
        with self._lock:
            row = self.db.execute("SELECT MIN(ts) AS ts FROM bars WHERE symbol=? AND timeframe=?", (symbol, timeframe)).fetchone()
        return row["ts"]

    def bar_dates(self, symbol: str, timeframe: str, start: str, end_exclusive: str) -> list[str]:
        """Only the `ts` column of the stored bars with start <= ts < end_exclusive, oldest first (no OHLCV rows read)."""
        with self._lock:
            rows = self.db.execute("SELECT ts FROM bars WHERE symbol=? AND timeframe=? AND ts>=? AND ts<? ORDER BY ts",
                                   (symbol, timeframe, start, end_exclusive)).fetchall()
        return [r["ts"] for r in rows]

    def bars_at(self, symbol: str, timeframe: str, dates) -> list[dict]:
        """The stored bars on exactly these dates (a handful: the re-adjustment anchors), oldest first."""
        dates = sorted(set(dates))
        if not dates:
            return []
        with self._lock:
            return [dict(r) for r in self.db.execute(
                f"SELECT {BAR_COLUMNS} FROM bars WHERE symbol=? AND timeframe=? AND ts IN ({','.join('?' * len(dates))}) ORDER BY ts",
                (symbol, timeframe, *dates)).fetchall()]

    def last_bar_source(self, symbol: str, timeframe: str = "1d") -> str | None:
        """The provider that stored the latest version of the newest logged bar of `symbol` (its quality is the bars' quality)."""
        with self._lock:
            row = self.db.execute("SELECT source FROM bars_log WHERE symbol=? AND timeframe=?"
                                  f" ORDER BY ts DESC, ingest_time DESC, {self._SEQ} DESC LIMIT 1", (symbol, timeframe)).fetchone()
        return row["source"] if row else None

    def bar_sources(self, symbol: str, timeframe: str, start: str, end: str) -> list[str]:
        """Every provider that logged a version of a bar of `symbol` with `start <= ts <= end` (inclusive)."""
        with self._lock:
            rows = self.db.execute("SELECT DISTINCT source FROM bars_log WHERE symbol=? AND timeframe=? AND ts>=? AND ts<=?",
                                   (symbol, timeframe, start, end)).fetchall()
        return sorted(r["source"] for r in rows)

    # quotes -------------------------------------------------------------------------------------------------
    def append_quote(self, symbol: str, q: dict) -> None:
        row = (symbol, q["ts"], q["source"], q.get("price"), q.get("bid"), q.get("ask"), q.get("volume"), q.get("prev_close"))
        with self._lock, self.db:
            self._upsert_quote(row)
            self.db.execute(
                "INSERT INTO latest_quote (symbol, ts, source, price, bid, ask, volume, prev_close) VALUES (?,?,?,?,?,?,?,?)"
                " ON CONFLICT (symbol) DO UPDATE SET ts=excluded.ts, source=excluded.source, price=excluded.price, bid=excluded.bid,"
                " ask=excluded.ask, volume=excluded.volume, prev_close=excluded.prev_close"
                " WHERE excluded.ts > latest_quote.ts OR (excluded.ts = latest_quote.ts AND excluded.source <= latest_quote.source)",
                (row[0], row[1], row[2], *row[3:]))

    def rebuild_latest_quote(self) -> None:
        """Recompute `latest_quote` from `quotes` (after a migration copy). The caller holds the transaction."""
        self.db.execute("DELETE FROM latest_quote")
        self.db.execute(LATEST_QUOTE_FILL)

    def prune_quotes(self, before_ts: str) -> int:
        """Delete stored quotes with ts < before_ts (text compare). `latest_quote` is untouched. Returns the rows deleted."""
        with self._lock, self.db:
            return self.db.execute("DELETE FROM quotes WHERE ts < ?", (before_ts,)).rowcount

    def _upsert_quote(self, row) -> None:
        self.db.execute("INSERT OR REPLACE INTO quotes (symbol, ts, source, price, bid, ask, volume, prev_close)"
                        " VALUES (?,?,?,?,?,?,?,?)", row)

    def last_quote(self, symbol: str) -> dict | None:
        with self._lock:
            row = self.db.execute(f"SELECT {QUOTE_COLUMNS} FROM latest_quote WHERE symbol=?", (symbol,)).fetchone()
        return dict(row) if row else None

    def summary(self) -> list[dict]:
        """Per symbol: daily bars, first and last bar, last quote time (the old SeriesStore.summary() without news)."""
        with self._lock:
            rows = self.db.execute(
                "SELECT s.symbol, (SELECT COUNT(*) FROM bars b WHERE b.symbol=s.symbol AND b.timeframe='1d') AS bars,"
                " (SELECT MIN(ts) FROM bars b WHERE b.symbol=s.symbol AND b.timeframe='1d') AS first_bar,"
                " (SELECT MAX(ts) FROM bars b WHERE b.symbol=s.symbol AND b.timeframe='1d') AS last_bar,"
                " (SELECT ts FROM latest_quote q WHERE q.symbol=s.symbol) AS last_quote"
                " FROM (SELECT symbol FROM bars UNION SELECT symbol FROM latest_quote) s ORDER BY s.symbol").fetchall()
        return [dict(r) for r in rows]

    # settings (the user's choices) --------------------------------------------------------------------------
    def get_setting(self, key: str, default=None):
        with self._lock:
            r = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return json.loads(r["value"]) if r else default

    def set_setting(self, key: str, value, *, actor: str, reason: str) -> bool:
        """Store a setting (JSON); returns False and writes nothing when it equals the stored value. Every change is a
        history row."""
        if not actor or not reason:
            raise ValueError("a setting change needs an actor and a reason")
        new = json.dumps(value, sort_keys=True)
        stamp = fmt_time(self.clock.now())
        with self._lock, self.db:
            r = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            if r is not None and r["value"] == new:
                return False
            self.db.execute("INSERT INTO settings (key, value, updated_at) VALUES (?,?,?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                            (key, new, stamp))
            self.db.execute("INSERT INTO settings_history (at, actor, reason, key, old_value, new_value) VALUES (?,?,?,?,?,?)",
                            (stamp, actor, reason, key, r["value"] if r else None, new))
            return True

    # provider health ----------------------------------------------------------------------------------------
    def record_source_health(self, source: str, ok: bool, detail: str, at: datetime) -> None:
        stamp = fmt_time(at)
        detail = clean_text(detail)
        with self._lock, self.db:
            prev = self.db.execute("SELECT consecutive_failures, last_ok_at FROM source_health WHERE source=?",
                                   (source,)).fetchone()
            fails = 0 if ok else (prev["consecutive_failures"] + 1 if prev else 1)
            if not ok and fails == 1 and self._sink_on():       # the transition to failing, not every failure
                self._queue([sink.stale_fact(source, prev["last_ok_at"] if prev else "", stamp)], stamp)
            last_ok = stamp if ok else (prev["last_ok_at"] if prev else None)
            self.db.execute(
                "INSERT INTO source_health (source, ok, detail, at, last_ok_at, consecutive_failures) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(source) DO UPDATE SET ok=excluded.ok, detail=excluded.detail, at=excluded.at, "
                "last_ok_at=excluded.last_ok_at, consecutive_failures=excluded.consecutive_failures",
                (source, 1 if ok else 0, detail, stamp, last_ok, fails))

    def prune_health(self, sources) -> int:
        """Delete health rows nothing writes any more (the old futures:quotes / futures:bars). Returns the rows removed."""
        with self._lock, self.db:
            return self.db.execute("DELETE FROM source_health WHERE source IN (%s)" % ",".join("?" * len(sources)),
                                   tuple(sources)).rowcount

    def source_health(self) -> list[dict]:
        with self._lock:
            return [{"source": r["source"], "ok": bool(r["ok"]), "detail": r["detail"], "at": r["at"],
                     "last_ok_at": r["last_ok_at"], "consecutive_failures": r["consecutive_failures"]}
                    for r in self.db.execute("SELECT * FROM source_health ORDER BY source")]

    # event sink: outbox and counters (sink.py holds the rules) ------------------------------------------------
    def _sink_on(self) -> bool:
        return not self._quiet and bool(self.get_setting(sink.URL_KEY))

    _quiet = False

    def no_events(self):
        """Context manager: writes inside it queue no event-sink facts (a one-time lookup is not news; see lookup.py)."""
        store = self

        class _Quiet:
            def __enter__(self):
                self.old, store._quiet = store._quiet, True

            def __exit__(self, *_exc):
                store._quiet = self.old
        return _Quiet()

    def _queue(self, facts, stamp) -> None:
        """Queue facts inside the caller's open transaction. Over the cap the newest facts are dropped and counted; a fact that
        could not be built (None) is counted as rejected."""
        good = [f for f in facts if f is not None]
        if len(good) < len(facts):
            self._sink_add("rejected", len(facts) - len(good))
        room = max(sink.OUTBOX_CAP - self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 0)
        for f in good[:room]:
            self.db.execute(
                "INSERT INTO outbox (kind, subject, ref, event_time, payload, created_at) VALUES (?,?,?,?,?,?)"
                " ON CONFLICT DO NOTHING",
                (f["kind"], f["subject"], f["ref"], f["event_time"], json.dumps(f["payload"], sort_keys=True), stamp))
        if len(good) > room:
            self._sink_add("dropped_full", len(good) - room)

    def _sink_set(self, **values) -> None:
        for k, v in values.items():
            self.db.execute("INSERT INTO sink_state (key, value) VALUES (?,?) ON CONFLICT (key) DO UPDATE SET value=excluded.value",
                            (k, str(v)))

    def _sink_add(self, key, n) -> None:
        r = self.db.execute("SELECT value FROM sink_state WHERE key=?", (key,)).fetchone()
        self._sink_set(**{key: int(r["value"]) + n if r else n})

    def outbox_next(self, limit: int) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self.db.execute(
                "SELECT id, kind, subject, ref, event_time, payload FROM outbox ORDER BY id LIMIT ?", (int(limit),)).fetchall()]

    def outbox_done(self, ids, *, delivered: int = 0, rejected: int = 0, at, error: str = "") -> None:
        """Remove rows the receiver took (or refused for good) and update the counters, in one transaction."""
        with self._lock, self.db:
            for i in range(0, len(ids), 100):
                chunk = ids[i:i + 100]
                self.db.execute(f"DELETE FROM outbox WHERE id IN ({','.join('?' * len(chunk))})", tuple(chunk))
            if delivered:
                self._sink_add("delivered", delivered)
                self._sink_set(last_ok_at=fmt_time(at), last_error="")
            if rejected:
                self._sink_add("rejected", rejected)
                self._sink_set(last_error=error[:200])

    def sink_note(self, *, error: str, at) -> None:
        with self._lock, self.db:
            self._sink_set(last_error=error[:200], last_error_at=fmt_time(at))

    def sink_status(self) -> dict:
        with self._lock:
            st = {r["key"]: r["value"] for r in self.db.execute("SELECT key, value FROM sink_state")}
            depth = self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
        return {"on": bool(self.get_setting(sink.URL_KEY)), "url": self.get_setting(sink.URL_KEY),
                "token_file": self.get_setting(sink.TOKEN_FILE_KEY), "queued": depth, "cap": sink.OUTBOX_CAP,
                "delivered": int(st.get("delivered", 0)), "dropped_full": int(st.get("dropped_full", 0)),
                "rejected": int(st.get("rejected", 0)), "last_ok_at": st.get("last_ok_at") or None,
                "last_error": st.get("last_error") or None, "last_error_at": st.get("last_error_at") or None}

    def sink_clear(self) -> int:
        with self._lock, self.db:
            n = self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
            self.db.execute("DELETE FROM outbox")
            return n

    # ad-hoc symbols (one-time lookups, lookup.py) ------------------------------------------------------------
    def adhoc_get(self, symbol: str) -> dict | None:
        with self._lock:
            row = self.db.execute("SELECT * FROM adhoc_symbols WHERE symbol=?", (symbol,)).fetchone()
        return dict(row) if row else None

    def adhoc_list(self) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self.db.execute("SELECT * FROM adhoc_symbols ORDER BY symbol").fetchall()]

    def adhoc_record(self, symbol: str, provider: str, *, owns_bars: bool, requests: int) -> dict:
        """Count one lookup of `symbol`: first/last lookup time, lookups, requests used; `owns_bars` is sticky (once the lookup
        created the bars it keeps them); bars_first/last come from the stored bars when owned, else NULL. Returns the row."""
        stamp = fmt_time(self.clock.now())
        with self._lock, self.db:
            old = self.db.execute("SELECT * FROM adhoc_symbols WHERE symbol=?", (symbol,)).fetchone()
            owns = bool(owns_bars or (old and old["owns_bars"]))
            rng = self.db.execute("SELECT MIN(ts) AS a, MAX(ts) AS b FROM bars WHERE symbol=? AND timeframe='1d'", (symbol,)).fetchone()
            first, last = (rng["a"], rng["b"]) if owns else (None, None)
            if old is None:
                self.db.execute("INSERT INTO adhoc_symbols (symbol, provider, first_lookup_at, last_lookup_at, lookups, bars_first,"
                                " bars_last, requests, owns_bars) VALUES (?,?,?,?,?,?,?,?,?)",
                                (symbol, provider, stamp, stamp, 1, first, last, int(requests), int(owns)))
            else:
                self.db.execute("UPDATE adhoc_symbols SET provider=?, last_lookup_at=?, lookups=lookups+1, bars_first=?, bars_last=?,"
                                " requests=requests+?, owns_bars=? WHERE symbol=?",
                                (provider, stamp, first, last, int(requests), int(owns), symbol))
        return self.adhoc_get(symbol)

    def adhoc_purge_counts(self, symbol: str, row: dict) -> dict:
        """What `adhoc_purge` would delete for this ad-hoc row (bars and their log and adjustments only when the lookup owns them;
        quotes only of the lookup's provider)."""
        own = bool(row["owns_bars"])
        one = lambda sql, *a: self.db.execute(sql, a).fetchone()[0]      # noqa: E731
        with self._lock:
            return {"bars": one("SELECT COUNT(*) FROM bars WHERE symbol=?", symbol) if own else 0,
                    "bars_log": one("SELECT COUNT(*) FROM bars_log WHERE symbol=?", symbol) if own else 0,
                    "adjustment_events": one("SELECT COUNT(*) FROM adjustment_events WHERE symbol=?", symbol) if own else 0,
                    "quotes": one("SELECT COUNT(*) FROM quotes WHERE symbol=? AND source=?", symbol, row["provider"]),
                    "latest_quote": one("SELECT COUNT(*) FROM latest_quote WHERE symbol=? AND source=?", symbol, row["provider"]),
                    "adhoc_symbols": 1}

    def adhoc_purge(self, symbol: str, row: dict, audit: tuple | None = None) -> dict:
        """Delete the data of ONE ad-hoc symbol in one transaction (see `adhoc_purge_counts`); the caller has checked that nothing
        maintains it. `latest_quote` is rebuilt from the quotes that remain. `audit` = (actor, reason): a `lists_history` row (subject
        `lookup:SYMBOL`, old_value = the counts as JSON) is written in the same transaction. Returns the deleted counts."""
        counts = self.adhoc_purge_counts(symbol, row)
        with self._lock, self.db:
            if row["owns_bars"]:
                for table in ("bars", "bars_log", "adjustment_events"):
                    self.db.execute(f"DELETE FROM {table} WHERE symbol=?", (symbol,))
            self.db.execute("DELETE FROM quotes WHERE symbol=? AND source=?", (symbol, row["provider"]))
            self.db.execute("DELETE FROM latest_quote WHERE symbol=?", (symbol,))
            self.db.execute(
                "INSERT INTO latest_quote (symbol, ts, source, price, bid, ask, volume, prev_close)"
                " SELECT symbol, ts, source, price, bid, ask, volume, prev_close FROM quotes WHERE symbol=?"
                " ORDER BY ts DESC, source LIMIT 1", (symbol,))
            self.db.execute("DELETE FROM adhoc_symbols WHERE symbol=?", (symbol,))
            if audit:
                self.db.execute("INSERT INTO lists_history (at, actor, reason, subject, old_value, new_value) VALUES (?,?,?,?,?,?)",
                                (fmt_time(self.clock.now()), audit[0], audit[1], f"lookup:{symbol}", json.dumps(counts, sort_keys=True), None))
        return counts

    # earnings calendar (earnings.py) ----------------------------------------------------------------------------
    @staticmethod
    def _merged_earnings_values(r: dict, old) -> tuple:
        """Values for `_EARNINGS_VALUES`: when an existing row is re-collected (for example Nasdaq enriching Alpha Vantage),
        preserve previously stored non-null metadata whenever the incoming row has None (or 'unknown' timing)."""
        if old is None:
            return (
                r.get("period_end"),
                r.get("timing") or "unknown",
                r.get("currency"),
                r.get("estimate"),
                r.get("actual"),
                r.get("market_cap"),
                r.get("num_estimates"),
            )
        timing = r.get("timing") or "unknown"
        if timing == "unknown" and old["timing"]:
            timing = old["timing"]
        return (
            r.get("period_end") if r.get("period_end") is not None else old["period_end"],
            timing,
            r.get("currency") if r.get("currency") is not None else old["currency"],
            r.get("estimate") if r.get("estimate") is not None else old["estimate"],
            r.get("actual") if r.get("actual") is not None else old["actual"],
            r.get("market_cap") if r.get("market_cap") is not None else old["market_cap"],
            r.get("num_estimates") if r.get("num_estimates") is not None else old["num_estimates"],
        )

    def earnings_write(self, rows, provider: str, *, enrich_only: bool = False, also=()) -> dict:
        """Store calendar rows ({symbol, report_date, period_end, timing, currency, estimate, actual[, market_cap, num_estimates]})
        in one transaction. A new (symbol, report_date) is inserted, a changed one updated, an unchanged one only gets a new
        fetched_at; each new or changed version is appended to `earnings_log`. Non-null metadata stored earlier is preserved
        when an incoming field is null. A stored row with the same symbol and period_end but another report_date (the company
        moved the date) that this batch does not also contain is deleted and logged as 'moved', unless it already has an
        `actual` (that report happened: a second report of the same period is never dropped); its market_cap and
        num_estimates pass to the new row. `enrich_only` (a provider that is not the source of dates): where another provider
        holds the row (same date, else same period_end) only market_cap, num_estimates and missing fields are written to it,
        its date and provider stay; such a call moves or deletes only its own rows. `also`: (symbol, report_date) pairs the
        same answer lists but does not store (outside the window): their stored rows are not taken as moved. A row this call
        writes at its own date is confirmed again (an `enrich_only` call never revives a date marked as moved away from).
        An unconfirmed row of another provider whose report an `enrich_only` call lists only on another date gets that date
        as `moved_to`.
        Returns {new, revised, unchanged, moved}."""
        stamp = fmt_time(self.clock.now())
        counts = {"new": 0, "revised": 0, "unchanged": 0, "moved": 0}
        keys = {(r["symbol"], r["report_date"]) for r in rows} | set(also)
        val_cols = ", ".join(_EARNINGS_VALUES)
        with self._lock, self.db:
            for r in rows:
                if enrich_only and self._earnings_enrich(r, provider, stamp, counts, keys):
                    continue
                old = self.db.execute(
                    f"SELECT {val_cols}, provider FROM earnings WHERE symbol=? AND report_date=?",
                    (r["symbol"], r["report_date"]),
                ).fetchone()
                vals = self._merged_earnings_values(r, old)
                moved = [o for o in self._earnings_same_period(r["symbol"], vals[0], r["report_date"])
                         if (o["symbol"], o["report_date"]) not in keys and (not enrich_only or o["provider"] == provider)]
                vals = self._carry_enrichment(vals, moved)
                n_vals = len(_EARNINGS_VALUES)
                event = (
                    "new"
                    if old is None
                    else None
                    if (tuple(old)[:n_vals] == vals and old["provider"] == provider)
                    else "revised"
                )
                full = (r["symbol"], r["report_date"], *vals, provider, stamp)
                self._earnings_upsert(full)
                kept = " AND moved_to IS NULL" if enrich_only else ""       # the main source's move stands
                self.db.execute(f"UPDATE earnings SET unconfirmed_since=NULL, moved_to=NULL WHERE symbol=? AND report_date=?{kept}",
                                (r["symbol"], r["report_date"]))
                if event:
                    self._earnings_log(full, event)
                counts[event or "unchanged"] += 1
                for o in moved:
                    self._earnings_drop(o, stamp, counts)
        return counts

    def _earnings_enrich(self, r: dict, provider: str, stamp: str, counts: dict, listed: set) -> bool:
        """Write `r` onto the row another provider holds for this report (False when there is none). `listed`: the
        (symbol, report_date) pairs of the whole answer."""
        cols = ", ".join(EARNINGS_COLUMNS)
        target = self.db.execute(f"SELECT {cols} FROM earnings WHERE symbol=? AND report_date=? AND provider<>?",
                                 (r["symbol"], r["report_date"], provider)).fetchone()
        if target is None and r.get("period_end") is not None:
            others = self.db.execute(f"SELECT {cols} FROM earnings WHERE symbol=? AND period_end=? AND provider<>?",
                                     (r["symbol"], r["period_end"], provider)).fetchall()
            day = date.fromisoformat(r["report_date"])
            target = min(others, key=lambda o: abs((date.fromisoformat(o["report_date"]) - day).days), default=None)
        if target is None:
            return False
        vals = []
        for k in _EARNINGS_VALUES:
            new, cur = r.get(k), target[k]
            if k in _ENRICHMENT_VALUES:                      # only this kind of source reports them: the newest wins
                vals.append(new if new is not None else cur)
            elif k == "timing":
                vals.append(new if cur in (None, "unknown") and new else cur or "unknown")
            else:
                vals.append(cur if cur is not None else new)
        if tuple(vals) == tuple(target[k] for k in _EARNINGS_VALUES):
            counts["unchanged"] += 1
        else:
            full = (r["symbol"], target["report_date"], *vals, target["provider"], stamp)
            self._earnings_upsert(full)
            self._earnings_log(full, "revised")
            counts["revised"] += 1
        if target["report_date"] == r["report_date"]:        # a second source lists this very date
            self.db.execute("UPDATE earnings SET unconfirmed_since=NULL WHERE symbol=? AND report_date=? AND moved_to IS NULL",
                            (r["symbol"], r["report_date"]))
        elif (r["symbol"], target["report_date"]) not in listed:  # dropped there, and listed here on another date only
            self.db.execute("UPDATE earnings SET moved_to=? WHERE symbol=? AND report_date=?"
                            " AND unconfirmed_since IS NOT NULL AND moved_to IS NULL",
                            (r["report_date"], r["symbol"], target["report_date"]))
        # an earlier row of this source for the same report would show a second date: drop it
        own = [o for o in self._earnings_same_period(r["symbol"], r.get("period_end"), target["report_date"])
               if o["provider"] == provider]
        for o in own:
            self._earnings_drop(o, stamp, counts)
        return True

    def earnings_confirmed(self, provider: str, start: str, end: str, after: str) -> list[tuple[str, str]]:
        """(symbol, report_date) of the confirmed, unreported rows of `provider` in start..end and later than `after`."""
        with self._lock:
            rows = self.db.execute(
                "SELECT symbol, report_date FROM earnings WHERE provider=? AND report_date>=? AND report_date<=?"
                " AND report_date>? AND actual IS NULL AND unconfirmed_since IS NULL ORDER BY report_date, symbol",
                (provider, start, end, after)).fetchall()
        return [(r["symbol"], r["report_date"]) for r in rows]

    def earnings_elsewhere(self, symbol: str, period_end, report_date: str) -> list[dict]:
        """The unreported rows of the same fiscal period stored under another date than `report_date`."""
        with self._lock:
            return [dict(r) for r in self._earnings_same_period(symbol, period_end, report_date)]

    def earnings_unconfirm(self, marks) -> int:
        """Mark rows ((symbol, report_date, moved_to or None) each) as not confirmed; returns how many were confirmed before.
        The first `unconfirmed_since` stays; a known `moved_to` is never erased here."""
        stamp, newly = fmt_time(self.clock.now()), 0
        with self._lock, self.db:
            for symbol, report_date, moved_to in marks:
                old = self.db.execute("SELECT unconfirmed_since FROM earnings WHERE symbol=? AND report_date=?",
                                      (symbol, report_date)).fetchone()
                if old is None:
                    continue
                newly += old["unconfirmed_since"] is None
                self.db.execute("UPDATE earnings SET unconfirmed_since=?, moved_to=COALESCE(?, moved_to)"
                                " WHERE symbol=? AND report_date=?",
                                (old["unconfirmed_since"] or stamp, moved_to, symbol, report_date))
        return newly

    def _earnings_same_period(self, symbol: str, period_end, report_date: str) -> list:
        """Unreported rows of the same fiscal period under another report date."""
        if period_end is None:
            return []
        return self.db.execute(
            f"SELECT {', '.join(EARNINGS_COLUMNS)} FROM earnings"
            " WHERE symbol=? AND period_end=? AND report_date<>? AND actual IS NULL",
            (symbol, period_end, report_date),
        ).fetchall()

    @staticmethod
    def _carry_enrichment(vals: tuple, moved: list) -> tuple:
        out = list(vals)
        for k in _ENRICHMENT_VALUES:
            i = _EARNINGS_VALUES.index(k)
            if out[i] is None:
                out[i] = next((o[k] for o in moved if o[k] is not None), None)
        return tuple(out)

    def _earnings_upsert(self, full: tuple) -> None:
        sets = ", ".join(f"{c}=excluded.{c}" for c in EARNINGS_COLUMNS[2:])
        self.db.execute(
            f"INSERT INTO earnings ({', '.join(EARNINGS_COLUMNS)}) VALUES ({','.join('?' * len(EARNINGS_COLUMNS))})"
            f" ON CONFLICT (symbol, report_date) DO UPDATE SET {sets}",
            full,
        )

    def _earnings_log(self, full: tuple, event: str) -> None:
        self.db.execute(f"INSERT INTO earnings_log ({', '.join(EARNINGS_COLUMNS)}, event)"
                        f" VALUES ({','.join('?' * (len(EARNINGS_COLUMNS) + 1))})", (*full, event))

    def _earnings_drop(self, old, stamp: str, counts: dict) -> None:
        """Delete a stored row whose report moved, keeping its last values in the log."""
        self.db.execute("DELETE FROM earnings WHERE symbol=? AND report_date=?", (old["symbol"], old["report_date"]))
        self._earnings_log((*tuple(old)[:-1], stamp), "moved")
        counts["moved"] += 1

    def read_earnings(self, symbol: str, start: str | None = None, end: str | None = None,
                      limit: int | None = None) -> list[dict]:
        """Stored calendar rows of `symbol`, report_date ascending; `start` and `end` are inclusive dates; `limit` keeps the
        first `limit` rows of the range."""
        sql = f"SELECT {_EARNINGS_READ} FROM earnings WHERE symbol=? AND report_date>=? AND report_date<=? ORDER BY report_date"
        args = [symbol, start or "", end or "\uffff"]
        if limit is not None:
            sql += " LIMIT ?"
            args.append(int(limit))
        with self._lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def read_earnings_calendar(self, start: str, end: str, limit: int | None = None) -> list[dict]:
        """All stored calendar rows with `start <= report_date <= end`, ordered by `(report_date, symbol)`."""
        sql = (
            f"SELECT {_EARNINGS_READ} FROM earnings"
            " WHERE report_date>=? AND report_date<=? ORDER BY report_date, symbol"
        )
        args: list = [start, end]
        if limit is not None:
            sql += " LIMIT ?"
            args.append(int(limit))
        with self._lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def earnings_calendar_providers(self, start: str, end: str) -> list[str]:
        with self._lock:
            rows = self.db.execute(
                "SELECT DISTINCT provider FROM earnings WHERE report_date>=? AND report_date<=?",
                (start, end),
            ).fetchall()
        return sorted(r["provider"] for r in rows)

    def earnings_next(self, symbol: str, day: str) -> str | None:
        """The first stored report_date on or after `day` (YYYY-MM-DD), else None."""
        with self._lock:
            row = self.db.execute("SELECT MIN(report_date) AS d FROM earnings WHERE symbol=? AND report_date>=?",
                                  (symbol, day)).fetchone()
        return row["d"]

    def earnings_known(self, symbol: str) -> bool:
        with self._lock:
            return self.db.execute("SELECT 1 FROM earnings WHERE symbol=? LIMIT 1", (symbol,)).fetchone() is not None

    def earnings_providers(self, symbol: str) -> list[str]:
        with self._lock:
            rows = self.db.execute("SELECT DISTINCT provider FROM earnings WHERE symbol=?", (symbol,)).fetchall()
        return sorted(r["provider"] for r in rows)

    def earnings_history(self, symbol: str) -> list[dict]:
        """The `earnings_log` rows of `symbol` in insertion order (every version and every moved date)."""
        with self._lock:
            return [dict(r) for r in self.db.execute(
                f"SELECT {', '.join(EARNINGS_COLUMNS)}, event FROM earnings_log WHERE symbol=? ORDER BY id", (symbol,)).fetchall()]

    # analyst ratings (ratings.py) -----------------------------------------------------------------------------------
    def ratings_write(self, rows, provider: str, *, ts: str | None = None) -> dict:
        """Append rating rows ({symbol, rating, target}) in one transaction; append-only: no UPDATE, no delete.
        A row identical (rating and target) to the provider's newest row of the symbol is not appended again
        (unchanged); a revision is a new row. `ts` defaults to now. Returns {appended, unchanged, skipped}."""
        stamp = ts or fmt_time(self.clock.now())
        counts = {"appended": 0, "unchanged": 0, "skipped": 0}
        with self._lock, self.db:
            for r in rows:
                sym, rating, target = str(r.get("symbol") or ""), str(r.get("rating") or ""), r.get("target")
                if not sym or not rating or len(rating) > 30:
                    counts["skipped"] += 1
                    continue
                if target is not None and (isinstance(target, bool) or not isinstance(target, (int, float))
                                           or not math.isfinite(target)):
                    counts["skipped"] += 1
                    continue
                last = self.db.execute(
                    "SELECT rating, target FROM ratings WHERE symbol=? AND provider=? ORDER BY ts DESC, id DESC LIMIT 1",
                    (sym, provider)).fetchone()
                same = (last is not None and last["rating"] == rating
                        and ((last["target"] is None and target is None)
                             or (last["target"] is not None and target is not None
                                 and last["target"] == float(target))))
                if same:
                    counts["unchanged"] += 1
                    continue
                self.db.execute(
                    "INSERT INTO ratings (symbol, rating, target, provider, ts) VALUES (?,?,?,?,?)",
                    (sym, rating, None if target is None else float(target), provider, stamp))
                counts["appended"] += 1
        return counts

    def read_ratings(self, symbol: str, limit: int | None = None) -> list[dict]:
        """The stored rating rows of `symbol`, newest first (`ts`, then `id`); with `limit`, the last `limit` of them."""
        sql = "SELECT id, symbol, rating, target, provider, ts FROM ratings WHERE symbol=?"
        args: list = [symbol]
        if limit is None:
            sql += " ORDER BY ts DESC, id DESC"
        else:
            sql = f"SELECT * FROM ({sql} ORDER BY ts DESC, id DESC LIMIT ?) t ORDER BY ts DESC, id DESC"
            args.append(int(limit))
        with self._lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]
