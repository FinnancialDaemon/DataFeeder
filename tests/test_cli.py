"""The `datafeeder` command line, with a fake fetcher (no network)."""
import inspect
import json
import os
import sqlite3

import pytest

from datafeeder import cli as df_cli, settings
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.errors import FeedError
from datafeeder.fetch import Response
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit


def chart(*rows):
    return {"data": [{"date": d, "open": c * 0.9, "high": c + 1, "low": c * 0.5, "close": c, "volume": 100} for d, c in rows]}


QUOTE = {"timestamp": "2026-01-05 12:00:00", "data": {"current_price": 11.2, "bid": 11.1, "ask": 11.3, "volume": 5,
                                                       "prev_day_close": 11, "last_trade_time": "2026-01-05T11:59:00"}}


class FakeFetcher:
    def __init__(self, fail_for=(), rows=(("2026-01-02", 10), ("2026-01-05", 11))):
        self.fail_for, self.rows, self.calls = fail_for, rows, []

    def fetch(self, req):
        self.calls.append(req.url)
        if any(f in req.url for f in self.fail_for):
            raise FeedError(f"{req.url}: HTTP 404")
        return Response(200, json.dumps(QUOTE if "/quotes/" in req.url else chart(*self.rows)), {})


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=FakeClock(), fetcher=fetcher)
    return code, "\n".join(lines)


def stored(inst, getter=settings.stored_providers):
    store = MarketStore(inst.market_db, FakeClock())
    try:
        return getter(store)
    finally:
        store.close()


def test_nothing_is_enabled_by_default_and_examples_are_labelled(inst):
    code, text = cli(inst, "providers", "list")
    assert code == 0 and "example, not a recommendation" in text and "cboe" in text and "cdn-api.cboe.com" in text
    assert "enabled " not in text.replace("not adopted", "")
    assert stored(inst) == [] and stored(inst, settings.stored_domains) == [] and stored(inst, settings.stored_watch) == []
    assert cli(inst, "collect", "once")[0] == 2                                    # no provider enabled: refuses


def test_enable_needs_an_interval_the_user_chooses(inst):
    code, text = cli(inst, "providers", "enable", "cboe")        # no interval: enabled for levels only
    assert code == 0 and "levels only" in text and stored(inst)[0]["interval_s"] == 0 and stored(inst)[0]["enabled"]
    assert cli(inst, "providers", "disable", "cboe")[0] == 0
    assert cli(inst, "providers", "enable", "cboe", "--interval", "0")[0] == 2
    assert cli(inst, "providers", "enable", "cboe", "--interval", "60", "--backfill-days", "0")[0] == 2
    assert cli(inst, "providers", "enable", "nope", "--interval", "60")[0] == 2
    code, text = cli(inst, "providers", "enable", "cboe", "--interval", "120")
    assert code == 0 and "domains list" in text
    row = stored(inst)[0]
    assert row == {"name": "cboe", "adapter": "cboe", "enabled": True, "interval_s": 120.0, "backfill_days": None}
    assert cli(inst, "providers", "enable", "cboe", "--interval", "300", "--backfill-days", "90")[0] == 0
    row = stored(inst)[0]
    assert row["interval_s"] == 300.0 and row["backfill_days"] == 90
    assert "cboe" in cli(inst, "providers", "list")[1].split("not adopted")[0]
    assert "90d" in cli(inst, "providers", "list")[1]
    assert cli(inst, "providers", "enable", "cboe", "--interval", "300")[0] == 0
    assert stored(inst)[0]["backfill_days"] == 90                                    # re-enabling keeps the stored window
    assert cli(inst, "providers", "disable", "cboe")[0] == 0 and stored(inst)[0]["enabled"] is False
    assert cli(inst, "providers", "disable", "ghost")[0] == 2


def test_domains_allow_deny(inst):
    assert cli(inst, "domains", "allow", "cdn-api.cboe.com")[0] == 0
    assert "cdn-api.cboe.com" in cli(inst, "domains", "list")[1].splitlines()[0]
    assert "no change" in cli(inst, "domains", "allow", "CDN-API.cboe.com")[1]
    for bad in ("http://bad/x", "a b", "x:80", ""):
        assert cli(inst, "domains", "allow", bad)[0] == 2
    cli(inst, "domains", "deny", "cdn-api.cboe.com")
    assert "allowed (0)" in cli(inst, "domains", "list")[1]


def test_watch_add_rm_list(inst):
    assert "no watched symbols" in cli(inst, "watch", "list")[1]
    assert cli(inst, "watch", "add", "nvda", "SOXX", "brk-b")[0] == 0
    assert stored(inst, settings.stored_watch) == ["BRK-B", "NVDA", "SOXX"]
    assert cli(inst, "watch", "list")[1].splitlines() == ["BRK-B", "NVDA", "SOXX"]
    assert "no change" in cli(inst, "watch", "add", "NVDA")[1]
    assert cli(inst, "watch", "add", "GOOD", "bad symbol")[0] == 2
    assert "GOOD" not in stored(inst, settings.stored_watch)                          # nothing half applied
    assert cli(inst, "watch", "rm", "NVDA", "SOXX")[0] == 0 and stored(inst, settings.stored_watch) == ["BRK-B"]
    assert cli(inst, "watch", "rm", "NVDA")[0] == 2 and cli(inst, "watch", "rm", "../x")[0] == 2


def test_contact_set_show(inst):
    assert "placeholder" in cli(inst, "contact", "show")[1]
    assert cli(inst, "contact", "set", "noreply@example.com")[0] == 2
    assert cli(inst, "contact", "set", "me@mail.test")[0] == 0
    assert "me@mail.test (stored)" in cli(inst, "contact", "show")[1]


def test_collect_once_bars_symbols_quote_and_status(inst):
    cli(inst, "providers", "enable", "cboe", "--interval", "60")
    assert cli(inst, "collect", "once", fetcher=FakeFetcher())[0] == 2               # nothing watched
    cli(inst, "watch", "add", "AAA")
    fetcher = FakeFetcher()
    code, text = cli(inst, "collect", "once", fetcher=fetcher)
    assert code == 0 and "2 new bars" in text and "1 quotes" in text and len(fetcher.calls) == 2
    code, text = cli(inst, "collect", "once", fetcher=fetcher)
    assert "0 new bars, 0 revised" in text                                           # idempotent
    code, text = cli(inst, "bars", "AAA")
    assert code == 0 and text.splitlines()[0].startswith("2026-01-02") and len(text.splitlines()) == 2
    assert cli(inst, "bars", "AAA", "--limit", "1")[1].startswith("2026-01-05")
    assert cli(inst, "bars", "AAA", "--start", "2026-01-05")[1].count("\n") == 0
    assert "no stored bars" in cli(inst, "bars", "ZZZ")[1] and cli(inst, "bars", "bad sym")[0] == 2
    code, text = cli(inst, "symbols")
    assert "AAA" in text and "2 bars" in text and "2026-01-02" in text and "2026-01-05T11:59:00" in text
    code, text = cli(inst, "quote", "aaa")
    assert code == 0 and "11.2" in text and "cboe" in text
    assert cli(inst, "quote", "ZZZ")[0] == 1
    status = cli(inst, "status")[1]
    assert "2 daily bars in 1 symbols" in status and "enabled providers: cboe" in status and "ok" in status
    assert "no contact set" in status and "daemon: not running" in status


def test_collect_once_says_so_when_nothing_is_collectable(inst):
    cli(inst, "providers", "enable", "cboe")                                         # no interval: levels only, not the watchlist
    cli(inst, "watch", "add", "AAA")
    code, text = cli(inst, "collect", "once", fetcher=FakeFetcher())
    assert code == 2 and "nothing to collect" in text and "--interval" in text


def test_collect_once_with_explicit_symbols_ignores_the_watchlist(inst):
    cli(inst, "providers", "enable", "cboe", "--interval", "60")
    f = FakeFetcher()
    assert cli(inst, "collect", "once", "ZZZ", "yyy", fetcher=f)[0] == 0
    assert sorted(set(u.rsplit("/", 1)[1] for u in f.calls)) == ["YYY.json", "ZZZ.json"]
    assert cli(inst, "collect", "once", "bad symbol", fetcher=f)[0] == 2


def test_one_failing_symbol_does_not_fail_the_run_but_all_failing_does(inst):
    cli(inst, "providers", "enable", "cboe", "--interval", "60")
    cli(inst, "watch", "add", "AAA", "BBB")
    code, text = cli(inst, "collect", "once", fetcher=FakeFetcher(fail_for=("BBB",)))
    assert code == 0 and "error" in text and "BBB" in text
    assert "FAILING" in cli(inst, "status")[1]
    assert cli(inst, "collect", "once", fetcher=FakeFetcher(fail_for=("AAA", "BBB")))[0] == 1


def test_the_domain_allow_list_refuses_by_default(inst):
    """Without a fake fetcher the real HttpFetcher runs: with no allowed domain it refuses before any request."""
    cli(inst, "providers", "enable", "cboe", "--interval", "60")
    code, text = cli(inst, "collect", "once", "AAA")
    assert code == 1 and "domain not allowed: cdn-api.cboe.com" in text


def test_main_needs_no_init_and_dispatches(temp_home, capsys):
    assert df_cli.main(["--instance", "paper", "providers", "list"]) == 0
    assert "not adopted yet" in capsys.readouterr().out
    assert df_cli.main(["--instance", "paper", "status"]) == 0
    assert (temp_home / "instances" / "paper" / "market.db").exists()
    assert df_cli.main(["--instance", "BAD NAME", "status"]) == 1


def test_home_flag_with_a_trading_style_home(tmp_path, capsys):
    home = tmp_path / ".trading"
    assert df_cli.main(["--home", str(home), "--instance", "paper", "watch", "add", "NVDA"]) == 0
    db = home / "instances" / "paper" / "market.db"
    assert db.exists()
    con = sqlite3.connect(db)
    assert con.execute("SELECT value FROM settings WHERE key='watchlist'").fetchone()[0] == '["NVDA"]'
    con.close()


def test_cli_places_no_orders():
    assert "place_order" not in inspect.getsource(df_cli)


def test_tokens_create_list_rotate_revoke_audit(inst):
    code, text = cli(inst, "tokens", "create", "analyst", "--ttl", "30d")
    token = text.splitlines()[0]
    assert code == 0 and token.startswith("df_")
    assert "analyst" in cli(inst, "tokens", "list")[1] and token not in cli(inst, "tokens", "list")[1]
    assert "scopes=read" in cli(inst, "tokens", "list")[1]
    assert cli(inst, "tokens", "create", "analyst", "--ttl", "30d")[0] == 1                           # active name exists
    assert cli(inst, "tokens", "create", "x", "--ttl", "30d", "--scopes", "read:untrusted")[0] == 1   # not a datafeeder scope
    code, text = cli(inst, "tokens", "rotate", "analyst")
    assert code == 0 and text.splitlines()[0] != token and text.startswith("df_")
    assert cli(inst, "tokens", "revoke", "analyst")[0] == 0
    assert "revoked" in cli(inst, "tokens", "list")[1]
    assert cli(inst, "tokens", "audit")[0] == 0
    assert (inst.auth_db.stat().st_mode & 0o777) == 0o600


def test_tokens_create_requires_ttl(inst):
    for extra in ([], ["--file", str(inst.home / "secrets" / "n.token")]):
        code, out = cli(inst, "tokens", "create", "nottl", *extra)
        assert code != 0 and "--ttl" in out and len(out.strip().splitlines()) == 1
    assert not inst.auth_db.exists()                                                       # a usage error never opens storage
    assert "nottl" not in cli(inst, "tokens", "list")[1] and not (inst.home / "secrets" / "n.token").exists()
    for blank in ("", "  "):                                                                # blank is the same usage error, no storage
        code, out = cli(inst, "tokens", "create", "nottl", "--ttl", blank)
        assert code == 2 and "--ttl" in out
    assert cli(inst, "tokens", "create", "nottl", "--ttl", "91d")[0] == 1                      # the 90 day maximum stays
    assert cli(inst, "tokens", "create", "nottl", "--ttl", "90d")[0] == 0

def test_tokens_create_file_writes_mode_600_and_prints_no_token(inst):
    path = inst.home / "secrets" / "mcp.token"
    code, out = cli(inst, "tokens", "create", "mcp", "--ttl", "30d", "--file", str(path))
    assert code == 0 and "df_" not in out and str(path) in out
    token = path.read_text().strip()
    assert token.startswith("df_") and len(token.split()) == 1
    assert (path.stat().st_mode & 0o777) == 0o600
    code, out = cli(inst, "tokens", "create", "mcp2", "--ttl", "30d", "--file", str(path))            # never overwrites
    assert code == 1 and "already exists" in out
    assert path.read_text().strip() == token
    code, out = cli(inst, "tokens", "list")
    assert "mcp " in out and "mcp2" not in out
    assert token.split("_", 2)[2] not in cli(inst, "tokens", "audit")[1]


def test_settings_changes_are_in_the_history_table(inst):
    cli(inst, "domains", "allow", "cdn-api.cboe.com")
    cli(inst, "watch", "add", "NVDA")
    con = sqlite3.connect(inst.market_db)
    rows = con.execute("SELECT actor, reason, key FROM settings_history ORDER BY id").fetchall()
    con.close()
    assert rows == [("user:cli", "domains allow cdn-api.cboe.com", "allowed_domains"), ("user:cli", "watch add NVDA", "watchlist")]


def test_adjust_tolerance_show_set(inst):
    assert "example default" in cli(inst, "adjust-tolerance", "show")[1]
    assert cli(inst, "adjust-tolerance", "set", "2")[0] == 2 and cli(inst, "adjust-tolerance", "set", "abc")[0] == 2
    assert cli(inst, "adjust-tolerance", "set", "0.01")[0] == 0
    out = cli(inst, "adjust-tolerance", "show")[1]
    assert "0.01" in out and "example" not in out


# ---- a reader that closes the pipe early (`datafeeder ... | head`) -------------------------------------------------------
def test_a_broken_pipe_is_quiet_and_not_an_error(tmp_path):
    def closed(text=""):
        raise BrokenPipeError(32, "Broken pipe")
    assert df_cli.main(["--home", str(tmp_path), "market", "holidays", "examples"], out=closed) == 0


def test_a_real_pipe_closed_by_head_prints_no_traceback(tmp_path):
    import os
    import subprocess
    import sys
    from pathlib import Path
    src = Path(df_cli.__file__).resolve().parents[1]
    env = {**os.environ, "PYTHONPATH": str(src), "DATAFEEDER_DB_URL": "sqlite"}
    # head -1 exits after one line while the producer still has many to write (the examples list is long)
    r = subprocess.run(f"{sys.executable} -m datafeeder --home {tmp_path} market holidays examples | head -1",
                       shell=True, env=env, capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout.count("\n") == 1 and "Traceback" not in r.stderr and "BrokenPipe" not in r.stderr, r.stderr


@pytest.mark.parametrize("bad", ["inf", "nan", "1e12", "-3", "0", "abc"])
def test_intervals_must_be_finite_positive_and_bounded(inst, bad):
    code, text = cli(inst, "levels", "add", "lv", "--provider", "cboe", "--kind", "quotes", "--interval", bad)
    assert code != 0 and "interval" in text


@pytest.mark.parametrize("bad", ["inf", "nan", "1e12", "-3", "0"])
def test_providers_enable_refuses_unusable_intervals(inst, bad):
    code, text = cli(inst, "providers", "enable", "cboe", "--interval", bad)
    assert code == 2 and "interval" in text
    assert stored(inst) == []


def test_providers_enable_accepts_a_sane_interval(inst):
    assert cli(inst, "providers", "enable", "cboe", "--interval", "600")[0] == 0


def test_watch_accepts_cboe_index_symbols(inst):
    assert cli(inst, "watch", "add", "_vix", "NVDA")[0] == 0
    assert stored(inst, settings.stored_watch) == ["NVDA", "_VIX"]
    for bad in ("_", "__X", "_VIX/x", "_ABCDEFG"):
        assert cli(inst, "watch", "add", bad)[0] == 2, bad


# ---- token CLI convention: rotate --file, audit --user --json -----------------------------------------------------------
def test_tokens_rotate_file_writes_only_the_file(inst, tmp_path):
    cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d")
    path = tmp_path / "new.token"
    code, out = cli(inst, "tokens", "rotate", "ann.datafeeder", "--grace", "1h", "--file", str(path))
    assert code == 0 and out.strip() == str(path) and "df_" not in out
    assert path.read_text().startswith("df_") and (path.stat().st_mode & 0o777) == 0o600


def test_tokens_rotate_file_refusals_commit_nothing(inst, tmp_path):
    _, first = cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d")
    first = first.splitlines()[0]
    existing = tmp_path / "there"
    existing.write_text("keep")
    link = tmp_path / "link"
    link.symlink_to(tmp_path / "target")
    for target in (str(existing), str(link), ""):
        code, out = cli(inst, "tokens", "rotate", "ann.datafeeder", "--file", target)
        assert code == 1 and "df_" not in out
    assert existing.read_text() == "keep" and not (tmp_path / "target").exists()
    code, out = cli(inst, "tokens", "rotate", "ann.datafeeder", "--grace", "2d", "--file", str(tmp_path / "x"))
    assert code == 1 and not (tmp_path / "x").exists()
    from datafeeder.auth import AuthStore
    a = AuthStore(inst.auth_db, FakeClock())
    assert a.verify(first)                      # no rotation was committed: the first secret still works
    a.close()


def test_tokens_rotate_file_failed_write_rolls_back(inst, tmp_path):
    _, first = cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d")
    first = first.splitlines()[0]
    (tmp_path / "afile").write_text("x")
    code, out = cli(inst, "tokens", "rotate", "ann.datafeeder", "--file", str(tmp_path / "afile" / "f"))
    assert code == 1
    code, out = cli(inst, "tokens", "audit", "--user", "ann", "--json")
    assert json.loads(out)[0]["name"] == "ann.datafeeder"
    from datafeeder.auth import AuthStore
    a = AuthStore(inst.auth_db, FakeClock())
    assert a.verify(first) and not [r for r in a.audit() if r.event == "rotate"]
    a.close()


def test_tokens_audit_user_json(inst):
    cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d")
    cli(inst, "tokens", "create", "ann.hub", "--ttl", "30d")
    cli(inst, "tokens", "create", "bob.datafeeder", "--ttl", "30d")
    code, out = cli(inst, "tokens", "audit", "--user", "ann", "--json")
    rows = json.loads(out)
    assert code == 0 and [r["name"] for r in rows] == ["ann.datafeeder", "ann.hub"]
    assert set(rows[0]) == {"name", "status", "expires", "calls", "last_used"}
    assert rows[0]["status"] == "active" and rows[0]["calls"] == 0 and rows[0]["last_used"] is None
    assert "secret" not in out and "hash" not in out and "df_" not in out
    assert json.loads(cli(inst, "tokens", "audit", "--user", "nobody", "--json")[1]) == []
    assert cli(inst, "tokens", "audit", "--user", "Bad Name", "--json")[0] != 0
    assert cli(inst, "tokens", "audit", "--json")[0] != 0                      # --json needs --user


# ---- hardening of --file and audit flags --------------------------------------------------------------------------------
def _real(tmp_path):
    return tmp_path.resolve()


def test_rotate_file_refuses_dotdot_and_symlinked_ancestors(inst, tmp_path):
    base = _real(tmp_path)
    cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d")
    (base / "real").mkdir()
    (base / "ln").symlink_to(base / "real")
    for bad in (str(base / "real" / ".." / "f"), str(base / "ln" / "f"), str(base / "ln" / "sub" / "f")):
        code, out = cli(inst, "tokens", "rotate", "ann.datafeeder", "--file", bad)
        assert code == 1 and "df_" not in out
    assert not (base / "real" / "f").exists() and not (base / "real" / "sub").exists()


def test_rotate_file_new_parents_are_0700_and_file_is_fsynced(inst, tmp_path, monkeypatch):
    base = _real(tmp_path)
    cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d")
    synced = []
    real_fsync = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (synced.append(fd), real_fsync(fd))[1])
    old = os.umask(0)
    try:
        code, _ = cli(inst, "tokens", "rotate", "ann.datafeeder", "--file", str(base / "a" / "b" / "f"))
    finally:
        os.umask(old)
    assert code == 0 and synced
    for d in (base / "a", base / "a" / "b"):
        assert (d.stat().st_mode & 0o777) == 0o700


def _rotate_with(inst, tmp_path, monkeypatch, fake):
    from datafeeder.auth import AuthStore
    cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d")
    real = AuthStore.rotate
    monkeypatch.setattr(AuthStore, "rotate", lambda self, sel, grace=None, deliver=None: fake(real, self, sel, grace, deliver))
    path = _real(tmp_path) / "out.token"
    return cli(inst, "tokens", "rotate", "ann.datafeeder", "--file", str(path)), path


def test_rotate_file_unlinked_when_commit_failed_and_old_secret_still_live(inst, tmp_path, monkeypatch):
    def fake(real, self, sel, grace, deliver):
        deliver("df_" + "0" * 16 + "_" + "0" * 64)
        raise RuntimeError("commit failed")                  # nothing was changed in the database
    with pytest.raises(RuntimeError):
        _rotate_with(inst, tmp_path, monkeypatch, fake)
    assert not (_real(tmp_path) / "out.token").exists()


def test_rotate_file_kept_when_commit_outcome_is_unknown_and_secret_changed(inst, tmp_path, monkeypatch):
    def fake(real, self, sel, grace, deliver):
        result = real(self, sel, grace, deliver)             # committed ...
        raise RuntimeError("connection lost")                # ... then an error
    (code, out), path = _rotate_with(inst, tmp_path, monkeypatch, fake)
    assert code == 1 and path.exists() and "kept" in out and str(path) in out and "df_" not in out


def test_rotate_file_unlinked_when_the_write_itself_fails_and_foreign_file_untouched(inst, tmp_path, monkeypatch):
    def fake(real, self, sel, grace, deliver):
        path = _real(tmp_path) / "out.token"
        path.write_text("other process")                     # appears after our pre-check: O_EXCL must fail
        deliver("x")
    (code, out), path = _rotate_with(inst, tmp_path, monkeypatch, fake)
    assert code == 1 and path.read_text() == "other process"


def test_audit_json_rejects_failed_and_limit(inst):
    for extra in (["--failed"], ["--limit", "5"]):
        code, out = cli(inst, "tokens", "audit", "--user", "ann", "--json", *extra)
        assert code == 2 and "usage" in out


def test_create_file_same_path_hardening(inst, tmp_path, monkeypatch):
    base = _real(tmp_path)
    (base / "real").mkdir()
    (base / "ln").symlink_to(base / "real")
    for bad in (str(base / "real" / ".." / "f"), str(base / "ln" / "f"), ""):
        code, out = cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d", "--file", bad)
        assert code == 1 and "df_" not in out
    assert "ann" not in cli(inst, "tokens", "list")[1]
    old = os.umask(0)
    try:
        code, out = cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d", "--file", str(base / "a" / "b" / "f"))
    finally:
        os.umask(old)
    assert code == 0 and (base / "a").stat().st_mode & 0o777 == 0o700 and (base / "a" / "b" / "f").stat().st_mode & 0o777 == 0o600


def test_create_file_write_failure_creates_no_token_and_foreign_file_untouched(inst, tmp_path):
    base = _real(tmp_path)
    (base / "afile").write_text("x")
    code, out = cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d", "--file", str(base / "afile" / "f"))
    assert code == 1 and "ann" not in cli(inst, "tokens", "list")[1]
    code, out = cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d", "--file", str(base / "afile"))
    assert code == 1 and (base / "afile").read_text() == "x" and "ann" not in cli(inst, "tokens", "list")[1]


def test_create_file_kept_when_outcome_unknown(inst, tmp_path, monkeypatch):
    from datafeeder.auth import AuthStore
    real = AuthStore.create

    def fake(self, name, scopes=("read",), *, ttl, deliver=None):
        real(self, name, scopes, ttl=ttl, deliver=deliver)
        raise RuntimeError("connection lost")
    monkeypatch.setattr(AuthStore, "create", fake)
    path = _real(tmp_path) / "c.token"
    code, out = cli(inst, "tokens", "create", "ann.datafeeder", "--ttl", "30d", "--file", str(path))
    assert code == 1 and path.exists() and "kept" in out
