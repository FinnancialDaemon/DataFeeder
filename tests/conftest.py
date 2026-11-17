"""Shared fixtures: a temp DATAFEEDER_HOME and a no-network guard (loopback stays allowed)."""
import itertools
import os
import socket

import pytest

LOOPBACK = {"127.0.0.1", "::1", "localhost"}


@pytest.fixture(autouse=True)
def temp_home(tmp_path, monkeypatch):
    """Tests never touch the real ~/.datafeeder."""
    home = tmp_path / "datafeeder_home"
    home.mkdir()
    monkeypatch.setenv("DATAFEEDER_HOME", str(home))
    for var in ("DATAFEEDER_PORT", "DATAFEEDER_INSTANCE", "DATAFEEDER_CONTACT", "DATAFEEDER_DB_URL"):
        monkeypatch.delenv(var, raising=False)
    # PostgreSQL is the product default; the fast unit tests run on SQLite, forced here. Tests of the default itself
    # remove this variable (see tests/test_backend.py).
    monkeypatch.setenv("DATAFEEDER_DB_URL", "sqlite")
    return home


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    real_connect = socket.socket.connect

    def guarded(self, address, *args, **kwargs):
        if self.family in (socket.AF_INET, socket.AF_INET6):
            host = address[0] if isinstance(address, tuple) else address
            if host not in LOOPBACK:
                raise RuntimeError(f"network access blocked in tests: {host}")
        return real_connect(self, address, *args, **kwargs)

    monkeypatch.setattr(socket.socket, "connect", guarded)


# ---- the two storage backends ------------------------------------------------------------------------------------
# Postgres tests run only when DATAFEEDER_TEST_PG_DSN points at a reachable PostgreSQL (a local one: the no-network guard
# above lets loopback and unix sockets through); each test gets its own schema and drops it afterwards.
PG_DSN = os.environ.get("DATAFEEDER_TEST_PG_DSN", "").strip()
_schemas = itertools.count()


def pg_skip_reason():
    if not PG_DSN:
        return "set DATAFEEDER_TEST_PG_DSN to a local PostgreSQL to run the Postgres backend tests"
    try:
        import psycopg  # noqa: F401
        import psycopg_pool  # noqa: F401
    except ImportError:
        return "the postgres extra (psycopg, psycopg-pool) is not installed"
    return None


needs_pg = pytest.mark.skipif(pg_skip_reason() is not None, reason=pg_skip_reason() or "")


@pytest.fixture
def pg_dsn():
    reason = pg_skip_reason()
    if reason:
        pytest.skip(reason)
    return PG_DSN


@pytest.fixture
def pg_schema(pg_dsn):
    """A fresh schema name, dropped after the test."""
    import psycopg
    name = f"dftest_{os.getpid()}_{next(_schemas)}"
    yield name
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=needs_pg)])
def store_kind(request):
    return request.param


@pytest.fixture
def make_store(tmp_path):
    """make_store(kind, clock) -> an open store of that backend, closed (and its schema dropped) after the test."""
    from datafeeder.clock import FakeClock
    opened, schemas = [], []

    def make(kind, clock=None):
        clock = clock or FakeClock()
        if kind == "sqlite":
            from datafeeder.store import MarketStore
            s = MarketStore(tmp_path / f"market{len(opened)}.db", clock)
        else:
            from datafeeder.pgstore import PostgresMarketStore
            schemas.append(f"dftest_{os.getpid()}_{next(_schemas)}")
            s = PostgresMarketStore(PG_DSN, schemas[-1], clock)
        opened.append(s)
        return s

    yield make
    for s in opened:
        s.close()
    if schemas:
        import psycopg
        with psycopg.connect(PG_DSN, autocommit=True) as c:
            for name in schemas:
                c.execute(f"DROP SCHEMA IF EXISTS {name} CASCADE")
