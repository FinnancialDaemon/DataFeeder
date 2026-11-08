"""`datafeeder db ...`: choose the storage backend (SQLite or PostgreSQL), check it and copy data between them.

    db status                                       the active backend and where it comes from (never the password)
    db use sqlite|postgres [--dsn-stdin | --dsn-file PATH] [--no-check]
                                                    switch; takes effect on the next daemon/API/MCP start
    db test [--dsn-stdin]                           connect to PostgreSQL and report (stores nothing)
    db prepare [--dsn-stdin] [--create-database] [--timescaledb]
                                                    optional, only what you ask for and the server permits
    db migrate --from sqlite --to postgres [--replace-target]   (or the reverse) a verified copy; the source is untouched

The connection string is read from stdin (never from the command line, where `ps` would show it), kept in
`<home>/secrets/postgres-<instance>.dsn` (mode 600) and never printed.
"""
import os
import sys

from datafeeder import dbconfig, migrate
from datafeeder.errors import ConfigError


def _read_dsn(args, instance):
    """The DSN from --dsn-stdin / --dsn-file, else None (the caller then uses the configured one)."""
    if getattr(args, "dsn_stdin", False):
        return dbconfig.check_dsn(sys.stdin.readline())
    if getattr(args, "dsn_file", None):
        path = os.path.expanduser(args.dsn_file)
        try:
            return dbconfig.check_dsn(open(path).read())
        except OSError as e:
            raise ConfigError(f"cannot read {path}: {e.strerror}") from None
    return None


def _configured_dsn(args, instance):
    dsn = _read_dsn(args, instance)
    if dsn:
        return dsn
    be = dbconfig.resolve(instance)
    if be.kind != "postgres":
        env = os.environ.get(dbconfig.ENV_URL, "").strip()
        if env and env.lower() not in ("sqlite", "sqlite:"):
            return dbconfig.check_dsn(env)
        return dbconfig.load_dsn(instance)
    return be.dsn


def run(args, instance, clock, out) -> int:
    cmd = args.db_cmd
    try:
        if cmd == "status":
            return _status(instance, clock, out)
        if cmd == "use":
            return _use(args, instance, out)
        if cmd == "test":
            return _test(args, instance, out)
        if cmd == "prepare":
            return _prepare(args, instance, out)
        return _migrate(args, instance, clock, out)
    except ConfigError as e:
        out(f"error: {e}")
        return 1


def _status(instance, clock, out) -> int:
    be = dbconfig.resolve(instance)
    out(f"backend: {be.kind} (from {be.source})")
    if be.kind == "sqlite":
        out(f"market database: {instance.market_db}")
        out(f"token database: {instance.auth_db}")
        return 0
    info = dbconfig.describe(be.dsn, be.schema)
    out("database: " + " ".join(f"{k}={v}" for k, v in info.items() if v is not None))
    out("password: not shown (it is in the secrets file or the environment, never in a database)")
    dbconfig.require_psycopg()
    from datafeeder.pgdb import PgDb
    try:
        db = PgDb(be.dsn, be.schema, readonly=True)
    except ConfigError as e:
        out(f"connection: FAILED ({e})")
        return 1
    try:
        out(f"connection: ok, server {db.server_version()}")
        if db.timescale_installed():
            tables = db.hypertables()
            out("timescaledb: installed; hypertables: " + (", ".join(tables) or "none yet (restart the daemon to convert)"))
        else:
            out("timescaledb: " + ("available, not installed in this database (datafeeder db prepare --timescaledb)"
                                   if db.timescale_available() else "not available (plain tables are used)"))
        if db.execute("SELECT to_regclass('bars') IS NOT NULL").fetchone()[0]:
            n = db.execute("SELECT (SELECT COUNT(*) FROM bars), (SELECT COUNT(*) FROM quotes)").fetchone()
            out(f"rows: bars {n[0]}, quotes {n[1]}")
        else:
            out("rows: schema not created yet (the first daemon start or command creates it)")
    finally:
        db.close()
    return 0


def _use(args, instance, out) -> int:
    from datafeeder import daemon
    kind = args.backend
    if kind == "postgres":
        new = _read_dsn(args, instance)
        dsn = new or dbconfig.load_dsn(instance)
        if not args.no_check:                      # test first: a bad string must not replace the one that works
            dbconfig.require_psycopg()
            from datafeeder.pgdb import PgDb
            PgDb(dsn, dbconfig.schema_name(instance.name), readonly=True).close()
            out("connection: ok")
        if new:
            dbconfig.save_dsn(instance, new)
            out(f"connection string saved to {instance.pg_dsn_file} (mode 600); it is not shown")
    dbconfig.write_choice(instance, kind)
    out(f"backend: {kind} (takes effect on the next daemon/API/MCP start)")
    if os.environ.get(dbconfig.ENV_URL, "").strip():
        out(f"note: {dbconfig.ENV_URL} is set and overrides this choice")
    if daemon.read_pid(instance) is not None:
        out("note: the daemon is running with the previous backend; restart it: datafeeder stop && datafeeder start")
    if kind == "postgres":
        out("the data stays where it was; to copy it: datafeeder db migrate --from sqlite --to postgres")
    elif instance.backend_file.exists():
        out("the PostgreSQL data is left untouched")
    return 0


def _test(args, instance, out) -> int:
    dsn = _configured_dsn(args, instance)
    dbconfig.require_psycopg()
    from datafeeder.pgdb import PgDb, admin_connection
    with admin_connection(dsn) as conn:
        out(f"connection: ok, server {conn.execute('SHOW server_version').fetchone()[0]}")
        out("timescaledb: " + ("installed" if conn.execute("SELECT 1 FROM pg_extension WHERE extname='timescaledb'").fetchone()
                               else "available" if conn.execute("SELECT 1 FROM pg_available_extensions WHERE name='timescaledb'").fetchone()
                               else "not available"))
        can = conn.execute("SELECT has_database_privilege(current_database(), 'CREATE')").fetchone()[0]
        out(f"can create schemas here: {'yes' if can else 'no'}")
    return 0


def _prepare(args, instance, out) -> int:
    if not (args.create_database or args.timescaledb):
        out("nothing to do: pass --create-database and/or --timescaledb")
        return 2
    dsn = _configured_dsn(args, instance)
    dbconfig.require_psycopg()
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict
    from datafeeder.pgdb import admin_connection
    name = conninfo_to_dict(dsn).get("dbname")
    if not name:
        raise ConfigError("the connection string names no database (dbname)")
    if args.create_database:
        try:
            with admin_connection(dsn):
                out(f"database {name}: exists")
        except ConfigError:
            with admin_connection(dsn, "postgres") as conn:
                try:
                    conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
                    out(f"database {name}: created")
                except psycopg.Error as e:
                    raise ConfigError(f"could not create database {name}: {dbconfig.scrub(str(e).strip(), dsn)}") from None
    if args.timescaledb:
        with admin_connection(dsn) as conn:
            if conn.execute("SELECT 1 FROM pg_extension WHERE extname='timescaledb'").fetchone():
                out("timescaledb: already installed")
            elif not conn.execute("SELECT 1 FROM pg_available_extensions WHERE name='timescaledb'").fetchone():
                out("timescaledb: not available on this server (plain tables are used; nothing was changed)")
            else:
                try:
                    conn.execute("CREATE EXTENSION timescaledb")
                    out("timescaledb: installed; bars and quotes become hypertables at the next start")
                except psycopg.Error as e:
                    out(f"timescaledb: not installed ({dbconfig.scrub(str(e).strip().splitlines()[0], dsn)}); plain tables are used")
    return 0


def _migrate(args, instance, clock, out) -> int:
    migrate.migrate(instance, clock, args.src, args.dst, replace_target=args.replace_target, out=out)
    out(f"done. The {args.src} data was not changed. To use the copy: datafeeder db use {args.dst}")
    return 0
