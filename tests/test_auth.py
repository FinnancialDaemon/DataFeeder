"""The token store: shape, scopes, expiry, rotation grace, revocation, audit without secrets."""
from datetime import timedelta

import pytest

from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.errors import AuthError

pytestmark = pytest.mark.unit


@pytest.fixture
def env(tmp_path, store_kind, make_store):
    """The token store on each backend: its own file (SQLite) or the Postgres schema of the prices."""
    clock = FakeClock()
    if store_kind == "sqlite":
        return clock, AuthStore(tmp_path / "a.db", clock)
    return clock, AuthStore(make_store("postgres", clock).db, clock)


def test_create_verify_and_audit_never_holds_the_secret(env):
    clock, a = env
    _, token = a.create("analyst", ttl="30d")
    assert token.startswith("df_")
    assert a.verify(token, "read").name == "analyst"
    assert token.split("_")[2] not in " ".join(r.detail for r in a.audit())


def test_unknown_scope_and_bad_name_and_long_ttl_refused(env):
    _, a = env
    for kwargs in ({"name": "x", "scopes": ["admin"]}, {"name": "x", "scopes": ["read:untrusted"]}, {"name": "Bad Name"}, {"name": "x", "ttl": "200d"}, {"name": "x", "ttl": "0d"}):
        with pytest.raises(AuthError):
            a.create(**{"ttl": "30d", **kwargs})


def test_wrong_secret_scope_expiry_revoke(env):
    clock, a = env
    _, token = a.create("a", ["read"], ttl="1d")
    with pytest.raises(AuthError, match="missing scope"):
        a.verify(token, "admin")
    with pytest.raises(AuthError, match="invalid"):
        a.verify(token[:-1] + ("0" if token[-1] != "0" else "1"))
    with pytest.raises(AuthError, match="invalid"):
        a.verify("nf_" + token[3:])                             # another system's token shape is not ours
    clock.advance(days=2)
    with pytest.raises(AuthError, match="expired"):
        a.verify(token)
    _, t2 = a.create("b", ttl="30d")
    a.revoke("b")
    with pytest.raises(AuthError, match="revoked"):
        a.verify(t2)


def test_rotate_with_grace(env):
    clock, a = env
    _, old = a.create("a", ttl="30d")
    _, new = a.rotate("a", timedelta(hours=1))
    assert a.verify(new).name == "a" and a.verify(old).name == "a"
    clock.advance(hours=2)
    with pytest.raises(AuthError):
        a.verify(old)
    with pytest.raises(AuthError, match="grace too long"):
        a.rotate("a", timedelta(days=3))


def test_tokens_from_the_news_feeder_and_the_trading_system_are_not_ours(env):
    _, a = env
    _, token = a.create("x", ttl="30d")
    secret = token.split("_", 2)[2]
    for foreign in ("nf_" + token[3:], "tk_agent_" + secret):
        with pytest.raises(AuthError, match="invalid"):
            a.verify(foreign)


def test_the_token_file_is_private_and_stores_no_secret(env, tmp_path, store_kind):
    import sqlite3
    clock, a = env
    _, token = a.create("x", ttl="30d")
    if store_kind == "sqlite":
        a.close()
        assert ((tmp_path / "a.db").stat().st_mode & 0o777) == 0o600
        raw = sqlite3.connect(tmp_path / "a.db")
        rows = list(raw.execute("SELECT * FROM tokens")) + list(raw.execute("SELECT * FROM audit"))
        raw.close()
    else:
        rows = [tuple(r) for t in ("tokens", "audit") for r in a._db.execute(f"SELECT * FROM {t}")]
    dump = " ".join(str(v) for row in rows for v in row)
    assert token.split("_", 2)[2] not in dump and token not in dump


def test_audit_limit_returns_the_newest_rows_oldest_first(env):
    clock, a = env
    _, token = a.create("analyst", ttl="30d")
    for i in range(5):
        clock.advance(seconds=1)
        a.verify(token, "read")
    everything = a.audit()
    last3 = a.audit(limit=3)
    assert [r.id for r in last3] == [r.id for r in everything][-3:]


def test_create_requires_ttl_no_library_default(env):
    _, a = env
    with pytest.raises(TypeError):
        a.create("x")
    with pytest.raises(AuthError):
        a.create("x", ttl=None)
    assert not hasattr(__import__("datafeeder.auth", fromlist=["x"]), "DEFAULT_TTL")


def test_ttl_none_says_ttl_is_required(env):
    _, a = env
    with pytest.raises(AuthError, match="ttl is required"):
        a.create("x", ttl=None)
