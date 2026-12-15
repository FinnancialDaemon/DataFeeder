"""install.sh and setup.sh: offline, in temp dirs, with a fake HOME. No real pip, no network, no daemon."""
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
FAKE_PY = """#!/bin/sh
# stub python 3.12: logs every call; `-m venv DIR` makes DIR/bin/python as another stub
echo "$0 $*" >> "$STUB_LOG"
case "$1" in
  -c) echo "${STUB_VERSION:-3.12}" ;;
  -m) if [ "$2" = venv ]; then mkdir -p "$3/bin"; cp "$0" "$3/bin/python"; chmod +x "$3/bin/python"; fi ;;
esac
exit 0
"""


def sh(args, cwd, env=None, stdin=None):
    e = {"PATH": "/usr/bin:/bin", **(env or {})}
    return subprocess.run(["bash", *map(str, args)], cwd=cwd, env=e, input=stdin, text=True, capture_output=True, timeout=120)


@pytest.fixture
def root(tmp_path):
    r = tmp_path / "repo"
    r.mkdir()
    for f in ("install.sh", "setup.sh", "requirements.lock", "requirements-mcp.lock", "requirements-postgres.lock"):
        shutil.copy(REPO / f, r / f)
    return r


@pytest.fixture
def stub(tmp_path):
    p = tmp_path / "fakepy" / "python3.12"
    p.parent.mkdir()
    p.write_text(FAKE_PY)
    p.chmod(0o755)
    return p


@pytest.fixture
def env(tmp_path):
    home = tmp_path / "fakehome"
    home.mkdir()
    return {"HOME": str(home), "STUB_LOG": str(tmp_path / "stub.log")}


def log(env):
    p = Path(env["STUB_LOG"])
    return p.read_text().splitlines() if p.exists() else []


def test_scripts_are_valid_bash():
    for name in ("install.sh", "setup.sh"):
        assert subprocess.run(["bash", "-n", str(REPO / name)]).returncode == 0
        assert os.access(REPO / name, os.X_OK)
        assert "set -euo pipefail" in (REPO / name).read_text()


# ---- install.sh ------------------------------------------------------------------------------------------------
def test_install_help_and_unknown_option(root, env):
    r = sh(["install.sh", "-h"], root, env)
    assert r.returncode == 0 and "--no-mcp" in r.stdout and "--dry-run" in r.stdout
    r = sh(["install.sh", "--bogus"], root, env)
    assert r.returncode == 2 and "unknown option" in r.stderr


def test_install_missing_python_gives_hint(root, env, tmp_path):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    tools = ("bash", "sh", "env", "dirname", "basename", "uname",
             "mkdir", "rm", "cat", "sed", "grep", "tr", "head")
    for tool in tools:
        found = shutil.which(tool)
        if found:
            (bindir / tool).symlink_to(found)
    # PATH has no python3.12, so install.sh must refuse with the hint
    r = sh(["install.sh"], root, {**env, "PATH": str(bindir)})
    assert r.returncode == 1
    assert "brew install python@3.12" in r.stderr and "apt install python3.12" in r.stderr
    assert not (root / ".venv").exists()


def test_install_wrong_python_version(root, env, stub):
    r = sh(["install.sh", "--python", stub], root, {**env, "STUB_VERSION": "3.11"})
    assert r.returncode == 1 and "3.12 is required" in r.stderr and not (root / ".venv").exists()


def test_install_dry_run_changes_nothing(root, env, stub):
    r = sh(["install.sh", "--dry-run", "--python", stub], root, env)
    assert r.returncode == 0 and "dry run" in r.stdout and "requirements.lock" in r.stdout
    assert not (root / ".venv").exists()
    assert not any(" -m pip" in line or " -m venv" in line for line in log(env))


def test_install_steps_and_mcp_flags(root, env, stub):
    r = sh(["install.sh", "--python", stub], root, env)
    assert r.returncode == 0, r.stderr
    out = r.stdout
    assert "requirements-mcp.lock" in out and ".[mcp,postgres]" in out and "./setup.sh" in out
    assert out.index("requirements.lock") < out.index("requirements-mcp.lock") < out.index("pip check") or "check" in out
    assert "sudo" not in out and (root / ".venv/bin/python").exists()
    assert not Path(env["HOME"], ".datafeeder").exists()           # the data home is never created
    # --no-mcp and --with-tests, on a fresh copy
    shutil.rmtree(root / ".venv")
    r = sh(["install.sh", "--python", stub, "--no-mcp", "--with-tests"], root, env)
    assert r.returncode == 0
    assert "requirements-mcp.lock" not in r.stdout.split("Left alone")[0] and ".[postgres,test]" in r.stdout
    assert "MCP packages (--no-mcp)" in r.stdout


def test_install_is_idempotent(root, env, stub):
    assert sh(["install.sh", "--python", stub], root, env).returncode == 0
    marker = root / ".venv/bin/python"
    marker.write_text(marker.read_text() + "# mine\n")          # a re-run must not recreate the venv
    before = log(env)
    r = sh(["install.sh", "--python", stub], root, env)
    assert r.returncode == 0 and ".venv exists: kept" in r.stdout
    assert "# mine" in marker.read_text()
    assert not [x for x in log(env)[len(before):] if " -m venv" in x]


# ---- setup.sh ---------------------------------------------------------------------------------------------------
@pytest.fixture
def ready(root):
    """A repo copy whose .venv/bin/{python,datafeeder} run this test environment's datafeeder."""
    b = root / ".venv" / "bin"
    b.mkdir(parents=True)
    (b / "python").write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
    (b / "datafeeder").write_text(f'#!/bin/sh\nexec "{sys.executable}" -m datafeeder "$@"\n')
    for f in b.iterdir():
        f.chmod(0o755)
    return root


@pytest.fixture
def senv(env, tmp_path):
    return {**env, "PYTHONPATH": str(REPO / "src"), "DATAFEEDER_DB_URL": "sqlite"}     # the flows below run on SQLite; PostgreSQL is the default


def cli(ready, senv, home, *args):
    return sh(["setup.sh", "--home", home, *args], ready, senv)


def df(ready, senv, home, *args):
    r = subprocess.run([str(ready / ".venv/bin/datafeeder"), "--home", str(home), *args], env={"PATH": "/usr/bin:/bin", **senv},
                       capture_output=True, text=True)
    return r.stdout


def test_setup_requires_install(root, senv, tmp_path):
    r = sh(["setup.sh", "--home", tmp_path / "h", "--non-interactive"], root, senv)
    assert r.returncode == 1 and "install.sh" in r.stderr


def test_setup_help_and_unknown(ready, senv):
    assert "--non-interactive" in sh(["setup.sh", "-h"], ready, senv).stdout
    r = sh(["setup.sh", "--nope"], ready, senv)
    assert r.returncode == 2 and "unknown option" in r.stderr


def test_setup_without_flags_changes_nothing(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive")
    assert r.returncode == 0 and "nothing was changed" in r.stdout
    assert "enabled providers: none" in r.stdout and "watched: 0" in r.stdout
    assert not (home / "secrets").exists()
    assert "Domains" not in r.stdout                           # no questions asked
    assert "allowed (0)" in df(ready, senv, home, "domains", "list")


def test_setup_noninteractive_applies_settings(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--allow-domain", "CDN-API.cboe.com", "--enable-provider", "cboe:3600:400",
            "--watch", "nvda", "--watch", "SOXX", "--contact", "me@example.com", "--token-file")
    assert r.returncode == 0, r.stdout + r.stderr
    assert "cdn-api.cboe.com" in df(ready, senv, home, "domains", "list")
    prov = df(ready, senv, home, "providers", "list")
    assert "cboe" in prov and "enabled" in prov and "3600s" in prov and "400d" in prov
    assert df(ready, senv, home, "watch", "list").split() == ["NVDA", "SOXX"]
    assert "me@example.com" in df(ready, senv, home, "contact", "show")
    tok = home / "secrets" / "datafeeder.token"
    assert tok.exists() and stat.S_IMODE(tok.stat().st_mode) == 0o600
    secret = tok.read_text().strip()
    assert secret and secret not in r.stdout + r.stderr          # a token is never printed
    assert " bars SYMBOL" in r.stdout and "collect once" in r.stdout


def test_setup_token_never_overwritten(ready, senv, tmp_path):
    home, tok = tmp_path / "h", tmp_path / "x" / "t.token"
    assert cli(ready, senv, home, "--non-interactive", "--token-file", tok).returncode == 0
    first = tok.read_text()
    r = cli(ready, senv, home, "--non-interactive", "--token-file", tok)
    assert r.returncode == 0 and "already exists" in r.stdout and tok.read_text() == first


def test_setup_is_rerunnable(ready, senv, tmp_path):
    home = tmp_path / "h"
    args = ("--non-interactive", "--allow-domain", "cdn-api.cboe.com", "--enable-provider", "cboe:60", "--watch", "NVDA")
    assert cli(ready, senv, home, *args).returncode == 0
    r = cli(ready, senv, home, *args)
    assert r.returncode == 0 and r.stdout.count("(no change)") >= 3


@pytest.mark.parametrize("args,msg", [
    (["--allow-domain", "https://cdn-api.cboe.com/x"], "bare host"),
    (["--allow-domain", "a b"], "bare host"),
    (["--enable-provider", "cboe"], "NAME:SECONDS"),
    (["--enable-provider", "cboe:abc"], "SECONDS"),
    (["--enable-provider", "cboe:0"], "SECONDS"),
    (["--enable-provider", "cboe:60:x"], "BACKFILL_DAYS"),
    (["--enable-provider", "cboe:60:0"], "BACKFILL_DAYS"),
    (["--watch", "1BAD"], "symbol"),
    (["--contact", "nobody"], "e-mail"),
    (["--token-name", "Bad Name", "--token-file"], "token name"),
])
def test_setup_rejects_bad_input_without_partial_change(ready, senv, tmp_path, args, msg):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--allow-domain", "cdn-api.cboe.com", "--watch", "NVDA", *args)
    assert r.returncode == 2 and msg in r.stderr and "nothing was changed" in r.stderr
    assert not home.exists() or (not (home / "secrets").exists() and "allowed (0)" in df(ready, senv, home, "domains", "list"))


def test_setup_register_mcp_prints_command(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--instance", "paper", "--register-mcp")
    assert r.returncode == 0
    line = next(x for x in r.stdout.splitlines() if x.startswith("command: claude mcp add datafeeder --"))
    assert f"{ready}/.venv/bin/datafeeder --home {home} --instance paper mcp --token-file {home}/secrets/datafeeder.token" in line
    assert not (home / "secrets" / "datafeeder.token").exists()   # printing the command creates no token


def test_setup_interactive_via_stdin(ready, senv, tmp_path):
    home = tmp_path / "h"
    answers = "\ncdn-api.cboe.com\ncboe:600:30\nnvda soxx\nme@example.com\ndefault\nn\nn\nn\n"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin=answers)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "example, not a recommendation" in r.stdout
    assert df(ready, senv, home, "watch", "list").split() == ["NVDA", "SOXX"]
    assert "enabled" in df(ready, senv, home, "providers", "list")
    assert (home / "secrets" / "datafeeder.token").exists()


def test_setup_interactive_empty_answers_skip_everything(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="\n" * 14)
    assert r.returncode == 0 and "nothing was changed" in r.stdout
    assert "enabled providers: none" in r.stdout and not (home / "secrets").exists()
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="")      # EOF counts as empty
    assert r.returncode == 0


def test_setup_interactive_invalid_answer_rejected(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="\nbad/host\n\nNVDA\n\n\n\n\n\n")
    assert r.returncode == 2 and "bare host" in r.stderr
    assert df(ready, senv, home, "watch", "list").strip().startswith("no watched")


# ---- the optional PostgreSQL backend -----------------------------------------------------------------------------
def test_install_postgres_extra_is_installed_by_default_and_can_be_skipped(root, env, stub):
    r = sh(["install.sh", "--python", stub], root, env)
    assert r.returncode == 0 and "requirements-postgres.lock" in r.stdout.split("Left alone")[0] and ".[mcp,postgres]" in r.stdout
    assert any("requirements-postgres.lock" in line for line in log(env))
    shutil.rmtree(root / ".venv")
    r = sh(["install.sh", "--python", stub, "--no-postgres"], root, env)
    assert r.returncode == 0 and "requirements-postgres.lock" not in r.stdout.split("Left alone")[0]
    assert "--no-postgres" in r.stdout.split("Left alone")[1] and ".[mcp]" in r.stdout
    shutil.rmtree(root / ".venv")
    r = sh(["install.sh", "--python", stub, "--with-postgres"], root, env)          # still accepted (a no-op)
    assert r.returncode == 0 and ".[mcp,postgres]" in r.stdout and "sudo" not in r.stdout
    assert "--no-postgres" in sh(["install.sh", "-h"], root, env).stdout
    assert not Path(env["HOME"], ".datafeeder").exists()


def test_setup_help_lists_the_backend_options(ready, senv):
    out = sh(["setup.sh", "-h"], ready, senv).stdout
    for flag in ("--backend", "--pg-dsn-file", "--pg-create-database", "--pg-timescaledb", "--db-migrate"):
        assert flag in out


def test_setup_backend_sqlite_is_explicit_and_default_changes_nothing(ready, senv, tmp_path):
    home = tmp_path / "h"
    assert cli(ready, senv, home, "--non-interactive").returncode == 0
    assert not (home / "instances" / "default" / "backend.json").exists()          # not choosing writes nothing
    senv = {k: v for k, v in senv.items() if k != "DATAFEEDER_DB_URL"}               # the real resolution, no forced SQLite
    r = cli(ready, senv, home, "--non-interactive", "--backend", "sqlite")
    assert r.returncode == 0 and "backend: sqlite (from backend.json)" in r.stdout
    assert cli(ready, senv, home, "--non-interactive", "--backend", "sqlite").returncode == 0     # re-runnable


@pytest.mark.parametrize("args,msg", [
    (["--backend", "mysql"], "not valid"),
    (["--backend", "sqlite", "--pg-create-database"], "need --backend postgres"),
    (["--db-migrate"], "need --backend postgres"),
    (["--backend", "postgres"], "needs --pg-dsn-file"),
    (["--backend", "postgres", "--pg-dsn-file", "/nonexistent/x.dsn"], "not a file"),
])
def test_setup_backend_validation_changes_nothing(ready, senv, tmp_path, args, msg):
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--watch", "NVDA", *args)
    assert r.returncode == 2 and msg in r.stderr and "nothing was changed" in r.stderr
    assert not (home / "instances").exists() and not (home / "secrets").exists()


def test_setup_postgres_bad_shape_is_rejected_without_echoing_it(ready, senv, tmp_path):
    f = tmp_path / "x.dsn"
    f.write_text("hunter2-not-a-dsn\n")
    r = cli(ready, senv, tmp_path / "h", "--non-interactive", "--backend", "postgres", "--pg-dsn-file", f)
    assert r.returncode == 2 and "hunter2" not in r.stdout + r.stderr


def test_setup_postgres_unreachable_stops_before_changing_anything_and_hides_the_password(ready, senv, tmp_path):
    f = tmp_path / "x.dsn"
    f.write_text("postgresql://u:hunter2@127.0.0.1:1/db?connect_timeout=2\n")
    home = tmp_path / "h"
    r = cli(ready, senv, home, "--non-interactive", "--backend", "postgres", "--pg-dsn-file", f, "--watch", "NVDA")
    assert r.returncode == 1 and "cannot use that PostgreSQL connection" in r.stderr
    assert "hunter2" not in r.stdout + r.stderr
    assert not (home / "instances" / "default" / "backend.json").exists()          # still SQLite
    assert not list((home / "secrets").glob("*.dsn")) if (home / "secrets").exists() else True
    assert "NVDA" not in df(ready, senv, home, "watch", "list")


def test_setup_interactive_postgres_answer_without_a_dsn_skips(ready, senv, tmp_path):
    home = tmp_path / "h"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin="postgres\n" + "\n" * 14)
    assert r.returncode == 0 and "left as it is" in r.stdout and not (home / "instances" / "default" / "backend.json").exists()


def test_setup_interactive_postgres_password_is_never_printed(ready, senv, tmp_path):
    home = tmp_path / "h"
    dsn = "postgresql://u:hunter2@127.0.0.1:1/db?connect_timeout=2"
    r = sh(["setup.sh", "--home", home], ready, senv, stdin=f"postgres\n{dsn}\nn\nn\nn\n" + "\n" * 14)
    assert r.returncode == 1 and "hunter2" not in r.stdout + r.stderr


def test_setup_postgres_full_flow(ready, senv, tmp_path, pg_dsn):
    """Against a real local PostgreSQL (DATAFEEDER_TEST_PG_DSN): choose, test, switch, migrate, re-run."""
    import psycopg
    inst = f"dfs{os.getpid()}"
    home = tmp_path / "h"
    f = tmp_path / "pg.dsn"
    f.write_text(pg_dsn + "\n")
    base = ("--non-interactive", "--instance", inst, "--backend", "postgres", "--pg-dsn-file", f)
    penv = {k: v for k, v in senv.items() if k != "DATAFEEDER_DB_URL"}   # after the switch the real resolution applies, no forced SQLite
    try:
        # data first in SQLite, then switch and copy it
        assert cli(ready, senv, home, "--non-interactive", "--instance", inst, "--watch", "NVDA").returncode == 0
        r = cli(ready, penv, home, *base, "--db-migrate")
        assert r.returncode == 0, r.stdout + r.stderr
        assert "backend: postgres (from backend.json)" in r.stdout and "settings:" in r.stdout and "count verified" in r.stdout
        assert stat.S_IMODE((home / "secrets" / f"postgres-{inst}.dsn").stat().st_mode) == 0o600
        out = subprocess.run([str(ready / ".venv/bin/datafeeder"), "--home", str(home), "--instance", inst, "watch", "list"],
                             env={"PATH": "/usr/bin:/bin", **penv}, capture_output=True, text=True).stdout
        assert out.split() == ["NVDA"]                                              # now read from PostgreSQL
        r = cli(ready, penv, home, *base)                                           # re-running is fine
        assert r.returncode == 0
        assert cli(ready, penv, home, "--non-interactive", "--instance", inst, "--backend", "sqlite").returncode == 0
    finally:
        with psycopg.connect(pg_dsn, autocommit=True) as c:
            c.execute(f"DROP SCHEMA IF EXISTS datafeeder_{inst} CASCADE")
