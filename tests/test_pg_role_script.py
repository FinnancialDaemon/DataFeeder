"""The DBA role script (scripts/create_pg_role.sql): exists, holds no secret, keeps the least-privilege shape.

Static checks need no Postgres. The live check runs the script with psql against DATAFEEDER_TEST_PG_DSN and skips otherwise.
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "create_pg_role.sql"
pytestmark = pytest.mark.unit


def code():
    """The script without comments."""
    return "\n".join(re.sub(r"--.*", "", ln) for ln in SCRIPT.read_text().splitlines())


def test_script_exists_and_requires_parameters():
    text = SCRIPT.read_text()
    assert SCRIPT.is_file()
    for var in ("role", "dbname"):
        assert f":{{?{var}}}" in text and f":'{var}'" in text
    assert "\\set ON_ERROR_STOP on" in text


def test_optional_switches_are_opt_in():
    text, c = SCRIPT.read_text(), code()
    for var in ("set_password", "skip_create_db", "with_timescaledb", "connlimit"):
        assert f":{{?{var}}}" in c
    # CREATE DATABASE sits inside the skip_create_db branch; the password prompt inside set_password
    m = re.search(r"\\if :\{\?skip_create_db\}\s*\\else(.*?)\\endif", c, re.S)
    assert m and "CREATE DATABASE" in m.group(1)
    m = re.search(r"\\if :\{\?set_password\}(.*?)\\endif", c, re.S)
    assert m and "\\password :role" in m.group(1)
    assert "NOINHERIT" not in c
    assert "skip_create_db" in text.split("\\set ON_ERROR_STOP")[0]    # documented in the header


def test_no_password_literal():
    text = SCRIPT.read_text()
    assert not re.search(r"(?i)\bpassword\s+('|\$)", text)          # PASSWORD 'x' / PASSWORD $$x$$
    assert not re.search(r"(?i)encrypted\s+password", text)
    assert not re.search(r"postgres(ql)?://\S*:\S*@", text)           # a DSN with credentials
    assert "\\password :role" in text                                 # prompted, never supplied


def test_least_privilege_and_idempotent_shape():
    c = code()
    assert re.search(r"NOSUPERUSER NOCREATEDB NOCREATEROLE", c)
    assert "NOREPLICATION" in c and "NOBYPASSRLS" in c
    assert not re.search(r"(?i)(?<!NO)\b(SUPERUSER|CREATEDB|CREATEROLE|REPLICATION)\b", c)
    assert not re.search(r"(?i)\bALL PRIVILEGES\b|\bGRANT\b[^;\n]*\bON SCHEMA public\b", c)
    assert "GRANT CONNECT, CREATE ON DATABASE" in c
    # every CREATE is guarded by NOT EXISTS; identifiers are quoted with %I, never pasted
    creates = re.findall(r"(?is)SELECT\s+(?:format\()?'CREATE [^;]*?\\gexec", c)
    assert len(creates) == 3 and all("NOT EXISTS" in s for s in creates)
    assert "%I" in c and "(:'connlimit')::int" in c          # numbers are cast, names quoted


def test_script_valid_for_the_backend_needs():
    """What the script grants must cover what the backend does: it creates schemas (CREATE on database)."""
    pgdb = (SCRIPT.parent.parent / "src" / "datafeeder" / "pgdb.py").read_text()
    assert "CREATE SCHEMA" in pgdb and "CREATE ON DATABASE" in code()


@pytest.mark.skipif(not (os.environ.get("DATAFEEDER_TEST_PG_DSN") and shutil.which("psql")),
                    reason="set DATAFEEDER_TEST_PG_DSN (a superuser local server) and have psql to run the role script")
def test_script_runs_twice_against_postgres():
    dsn = os.environ["DATAFEEDER_TEST_PG_DSN"]
    role, db = f"dfrole_{os.getpid()}", f"dfroledb_{os.getpid()}"
    run = lambda *a: subprocess.run(["psql", "-X", dsn, "-v", f"role={role}", "-v", f"dbname={db}", *a],
                                    capture_output=True, text=True)
    try:
        for _ in range(2):
            r = run("-f", str(SCRIPT))
            assert r.returncode == 0, r.stderr
        q = run("-Atc", f"SELECT rolsuper, rolcreatedb, rolcanlogin FROM pg_roles WHERE rolname='{role}'")
        assert q.stdout.strip() == "f|f|t"
    finally:
        run("-c", f"DROP DATABASE IF EXISTS {db}")
        run("-c", f"DROP ROLE IF EXISTS {role}")
