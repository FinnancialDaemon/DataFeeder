"""Market store on PostgreSQL (optional backend; TimescaleDB is used when installed, never required).

Same public methods and semantics as `store.MarketStore` (SQLite): the shared SQL lives there, this class only swaps what
differs (connection, upserts, the `seq` insertion order, `ts_utc`). Readers use the connection pool and a transaction per
call; the single collector is guarded by an advisory lock (`acquire_writer_lock`). Needs the `postgres` extra.
"""
from contextlib import nullcontext

from datafeeder.clock import Clock, SystemClock
from datafeeder.errors import ConfigError
from datafeeder.pgdb import IDENTITY_TABLES, PgDb, ts_utc
from datafeeder.store import MarketStore, _export_columns, _table


class PostgresMarketStore(MarketStore):
    _SEQ = "seq"
    kind = "postgres"

    def __init__(self, dsn: str, schema: str, clock: Clock | None = None, *, readonly: bool = False):
        self.clock = clock or SystemClock()
        self._lock = nullcontext()             # the database serialises writers; readers run on pooled connections
        self.schema = schema
        self.db = PgDb(dsn, schema, readonly=readonly)
        if not readonly:
            try:
                self.db.ensure_schema()
            except BaseException:
                self.db.close()
                raise

    def close(self) -> None:
        self.db.close()

    def acquire_writer_lock(self) -> None:
        if not self.db.acquire_writer_lock():
            raise ConfigError(f"another collector or daemon already writes to this PostgreSQL database (schema {self.schema}); "
                              "stop it first (only one writer per database)")

    def check_writer_lock(self) -> None:
        if not self.db.writer_lock_alive():
            raise ConfigError(f"lost the writer lock on PostgreSQL schema {self.schema} (the connection that held it ended); "
                              "another process may now write: stop and restart datafeeder")

    def _upsert_bars(self, rows) -> None:
        self.db.executemany(
            "INSERT INTO bars (symbol, timeframe, ts, ts_utc, open, high, low, close, volume) VALUES (?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT (symbol, timeframe, ts, ts_utc) DO UPDATE SET open=EXCLUDED.open, high=EXCLUDED.high,"
            " low=EXCLUDED.low, close=EXCLUDED.close, volume=EXCLUDED.volume",
            [(*r[:3], ts_utc(r[2]), *r[3:]) for r in rows])

    def _upsert_quote(self, row) -> None:
        self.db.execute(
            "INSERT INTO quotes (symbol, ts, ts_utc, source, price, bid, ask, volume, prev_close) VALUES (?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT (symbol, ts, source, ts_utc) DO UPDATE SET price=EXCLUDED.price, bid=EXCLUDED.bid,"
            " ask=EXCLUDED.ask, volume=EXCLUDED.volume, prev_close=EXCLUDED.prev_close",
            (row[0], row[1], ts_utc(row[1]), *row[2:]))

    # migration hooks ------------------------------------------------------------------------------------------
    def stream_rows(self, table, columns, order, size=5000):
        have = {r[0] for r in self.db.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = ?",
            (_table(table),)).fetchall()}
        for batch in self.db.stream(f"SELECT {_export_columns(columns, have)} FROM {_table(table)} ORDER BY {order}", size):
            yield [tuple(r) for r in batch]

    def import_rows(self, table, columns, rows) -> None:
        if table in ("bars", "quotes"):
            at = columns.index("ts")
            columns = (*columns, "ts_utc")
            rows = [(*r, ts_utc(r[at])) for r in rows]
        super().import_rows(table, columns, rows)

    def finish_import(self, tables) -> None:
        self.db.fix_sequences([t for t in tables if t in IDENTITY_TABLES])
