"""`datafeeder db migrate`: a separate, explicit, verified copy of everything from one backend to the other.

Prices, settings, ticker lists, the point-in-time log and the token tables are copied, table by table, in one transaction
per target database; each table's row count must equal the source's before that transaction commits, otherwise nothing is
written. The source is only read and stays as it was. A target that already holds rows is refused unless the caller asks
to empty it first (`replace_target`). Token secrets are copied as stored (hashes) and never printed.
"""
from datafeeder import dbconfig
from datafeeder.errors import ConfigError
from datafeeder.store import BAR_COLUMNS, QUOTE_COLUMNS

_split = lambda text: tuple(c.strip() for c in text.split(","))        # noqa: E731
BATCH = 5000

# table: (columns copied, order). `bars_log` is ordered by insertion (its tie-break), the others by key.
MARKET = {
    "bars": (_split(BAR_COLUMNS), "symbol, timeframe, ts"),
    "quotes": (_split(QUOTE_COLUMNS), "symbol, ts, source"),
    "source_health": (("source", "ok", "detail", "at", "last_ok_at", "consecutive_failures"), "source"),
    "settings": (("key", "value", "updated_at"), "key"),
    "settings_history": (("id", "at", "actor", "reason", "key", "old_value", "new_value"), "id"),
    "bars_log": (("symbol", "timeframe", "ts", "ingest_time", "source", "open", "high", "low", "close", "volume"), None),
    "adjustment_events": (("id", "symbol", "timeframe", "detected_at", "source", "anchor_ts", "old_close", "new_close",
                           "ratio", "tolerance", "bars_rewritten"), "id"),
    "levels": (("name", "provider", "kind", "timeframe", "interval_s", "max_symbols", "description", "created_at"), "name"),
    "lists": (("name", "level", "description", "created_at"), "name"),
    "list_members": (("id", "list", "symbol", "added_at", "removed_at"), "id"),
    "lists_history": (("id", "at", "actor", "reason", "subject", "old_value", "new_value"), "id"),
    "outbox": (("id", "kind", "subject", "ref", "event_time", "payload", "created_at"), "id"),
    "sink_state": (("key", "value"), "key"),
    "adhoc_symbols": (("symbol", "provider", "first_lookup_at", "last_lookup_at", "lookups", "bars_first", "bars_last", "requests",
                       "owns_bars"), "symbol"),
    "earnings": (("symbol", "report_date", "period_end", "timing", "currency", "estimate", "actual",
                  "market_cap", "num_estimates", "provider", "fetched_at", "unconfirmed_since", "moved_to"),
                 "symbol, report_date"),
    "earnings_log": (("id", "symbol", "report_date", "period_end", "timing", "currency", "estimate", "actual",
                      "market_cap", "num_estimates", "provider", "fetched_at", "event"), "id"),
}
AUTH = {
    "tokens": (("id", "name", "scopes", "secret_hash", "prev_hash", "prev_valid_until", "created_at", "expires_at",
                "revoked_at", "last_used_at", "call_count"), "id"),
    "audit": (("id", "at", "token_id", "name", "event", "detail", "ok"), "id"),
}


class _AuthIO:
    """The few table operations migration needs, over an AuthStore of either backend."""

    def __init__(self, auth):
        self.db = auth._db

    def table_count(self, table):
        return self.db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    def stream_rows(self, table, columns, order, size=BATCH):
        cur = self.db.execute(f"SELECT {', '.join(columns)} FROM {table} ORDER BY {order}")
        while batch := cur.fetchmany(size):
            yield [tuple(r) for r in batch]

    def import_rows(self, table, columns, rows):
        self.db.executemany(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({','.join('?' * len(columns))})", rows)

    def clear_table(self, table):
        self.db.execute(f"DELETE FROM {table}")

    def finish_import(self, tables):
        if hasattr(self.db, "fix_sequences"):
            self.db.fix_sequences(tables)


def _order(io, table, order):
    return order or getattr(io, "_SEQ", "rowid")


def _copy(src, dst, tables, replace, out):
    """Copy `tables` ({name: (columns, order)}) from src to dst inside the caller's transaction; returns {name: count}."""
    counts = {t: src.table_count(t) for t in tables}
    if replace:
        for t in reversed(list(tables)):
            dst.clear_table(t)
    for t, (cols, order) in tables.items():
        for batch in src.stream_rows(t, cols, _order(src, t, order), BATCH):
            dst.import_rows(t, cols, batch)
    dst.finish_import(list(tables))
    for t, n in counts.items():
        got = dst.table_count(t)
        if got != n:
            raise ConfigError(f"verification failed: table {t} has {got} rows in the target, {n} in the source; nothing was written")
        out(f"  {t}: {n} rows copied, count verified")
    return counts


def migrate(instance, clock, src_kind: str, dst_kind: str, *, replace_target: bool = False, out=print) -> dict:
    from datafeeder import daemon
    from datafeeder.auth import AuthStore
    if src_kind == dst_kind or {src_kind, dst_kind} != set(dbconfig.KINDS):
        raise ConfigError("migrate needs --from and --to to be different backends (sqlite, postgres)")
    pid = daemon.read_pid(instance)
    if pid is not None:
        raise ConfigError(f"the daemon runs (pid {pid}); stop it first so the copy is consistent: datafeeder stop")
    if src_kind == "sqlite" and not instance.market_db.exists():
        raise ConfigError(f"no SQLite database at {instance.market_db}; nothing to copy")
    source = dbconfig.open_store(instance, clock, backend=dbconfig.backend_for(instance, src_kind), readonly=True)
    target = None
    src_auth = dst_auth = None
    try:
        target = dbconfig.open_store(instance, clock, backend=dbconfig.backend_for(instance, dst_kind), writer=True)
        if src_kind == "postgres" or instance.auth_db.exists():
            src_auth = AuthStore(dbconfig.auth_target(instance, source), clock)
        dst_auth = AuthStore(dbconfig.auth_target(instance, target), clock)
        used = [t for t in MARKET if target.table_count(t)] + ([t for t in AUTH if _AuthIO(dst_auth).table_count(t)])
        if used and not replace_target:
            raise ConfigError(f"the {dst_kind} target is not empty (tables with rows: {', '.join(used)}); "
                              "nothing was copied. To empty it first and copy, add --replace-target")
        out(f"copying {src_kind} -> {dst_kind} (the {src_kind} data is only read)")
        result = {}
        with target.db:
            result.update(_copy(source, target, MARKET, replace_target, out))
            target.rebuild_latest_quote()                 # derived from quotes, not copied
        with dst_auth._db:
            if src_auth is not None:
                result.update(_copy(_AuthIO(src_auth), _AuthIO(dst_auth), AUTH, replace_target, out))
            elif replace_target:
                for t in reversed(list(AUTH)):
                    _AuthIO(dst_auth).clear_table(t)
        return result
    finally:
        for a in (src_auth, dst_auth):
            if a is not None:
                a.close()
        for s in (source, target):
            if s is not None:
                s.close()
