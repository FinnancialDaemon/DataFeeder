-- DataFeeder: DBA script that creates the PostgreSQL role the optional backend connects as. Idempotent.
--
-- Run as a superuser (or a role with CREATEROLE and, for the extension step, superuser), from the shell:
--
--   psql -X -h HOST -U postgres -d postgres \
--        -v role=datafeeder -v dbname=datafeeder -v set_password=1 \
--        -f scripts/create_pg_role.sql
--
-- Variables (psql -v NAME=VALUE):
--   role              required  name of the login role DataFeeder uses
--   dbname            required  database it connects to (created, owned by the current user, if missing)
--   skip_create_db    optional  any value: do not create the database (it must already exist); the grants still apply
--   set_password      optional  any value: prompt for the role's password (hidden, sent already hashed). Never put the
--                               password in a variable, a file or the command line; the script never contains one.
--   with_timescaledb  optional  any value: CREATE EXTENSION timescaledb in dbname (needs superuser; the role cannot do it)
--   connlimit         optional  CONNECTION LIMIT of the role (default 20; the pool uses at most 8, plus the writer lock)
--
-- What DataFeeder needs, from src/datafeeder/pgdb.py and dbcmd.py:
--   * LOGIN and CONNECT on the database.
--   * CREATE on the database: it creates one schema per instance (datafeeder_<instance>) and then owns it. Ownership of
--     the schema and its tables covers every DDL (CREATE TABLE/INDEX IF NOT EXISTS) and DML it runs, and
--     create_hypertable() (which needs table ownership) when the timescaledb extension is installed.
--   * Advisory locks (pg_try_advisory_lock, pg_advisory_xact_lock) need no privilege.
--   * Nothing else: not superuser, not CREATEDB/CREATEROLE/REPLICATION/BYPASSRLS, no rights on other schemas, and no
--     rights on `public` (this script does not grant any). `datafeeder db prepare --create-database` is therefore not
--     usable by this role; this script creates the database instead.
-- To run `datafeeder db prepare --timescaledb` yourself instead, use a superuser DSN; the role cannot create the extension.
--
-- To pre-create a schema for a role without CREATE on the database, drop the database grant below and run, as the DBA:
--   CREATE SCHEMA datafeeder_<instance> AUTHORIZATION <role>;

\set ON_ERROR_STOP on
\set QUIET on

\if :{?role}
\else
  \echo 'error: pass -v role=NAME'
  \quit
\endif
\if :{?dbname}
\else
  \echo 'error: pass -v dbname=NAME'
  \quit
\endif
\if :{?connlimit}
\else
  \set connlimit 20
\endif

-- 1. the role: created if missing, attributes (re)asserted every run; no password here
SELECT format('CREATE ROLE %I', :'role')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT %s',
              :'role', (:'connlimit')::int) \gexec

-- 2. the database (not inside a transaction, hence \gexec) and the role's rights on it
\if :{?skip_create_db}
\else
  SELECT format('CREATE DATABASE %I', :'dbname')
   WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'dbname') \gexec
\endif
SELECT format('GRANT CONNECT, CREATE ON DATABASE %I TO %I', :'dbname', :'role') \gexec

-- 3. password, only when asked: psql prompts without echo and sends a hash, so it is in no file, variable or log
\if :{?set_password}
  \password :role
\endif

-- 4. TimescaleDB, only when asked (superuser); DataFeeder detects it and makes bars and quotes hypertables at next start
\if :{?with_timescaledb}
  \connect :dbname
  SELECT 'CREATE EXTENSION timescaledb'
   WHERE EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb')
     AND NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') \gexec
\endif

\unset QUIET
\echo 'done: role' :role 'can connect to' :dbname 'and create its own schemas there.'
\echo 'Next, on the DataFeeder host: datafeeder db use postgres --dsn-stdin   (the string is read from stdin, never argv)'
