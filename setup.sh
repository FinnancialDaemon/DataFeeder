#!/usr/bin/env bash
# DataFeeder setup wizard: a guided, re-runnable wrapper over the `datafeeder` CLI (.venv/bin/datafeeder).
# Mechanism here, politics yours: no question has a default, an empty answer skips the step, and with no
# flags in --non-interactive mode nothing is changed. Never prints a token.
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: ./setup.sh [--home DIR] [--instance NAME] [--port N] [--non-interactive] [steps...]

Pass-through (default: the program's own default, DATAFEEDER_HOME or ~/.datafeeder):
  --home DIR  --instance NAME  --port N

  --non-interactive            ask nothing; do only the steps given by the flags below
Steps (each repeatable flag may be given several times):
  --backend sqlite|postgres    choose the storage backend (PostgreSQL is the default if you never choose, and then needs a
                               connection string; SQLite is the explicit opt-in). Done first, because the settings below are
                               stored in the active backend
  --pg-dsn-file PATH           postgres: file holding the connection string (one line; copied to <home>/secrets, mode
                               600; never printed). Without it the saved one is used, or the wizard asks (hidden input)
  --pg-create-database         postgres: create the database named in the connection string if it is missing
  --pg-timescaledb             postgres: CREATE EXTENSION timescaledb if the server has it (optional)
  --db-migrate                 postgres: copy the existing SQLite data into PostgreSQL (verified; SQLite is kept)
  --allow-domain HOST          let the fetcher reach HOST (the real Cboe host is cdn-api.cboe.com)
  --enable-provider NAME:SECONDS[:BACKFILL_DAYS]
                               enable a provider (see: datafeeder providers list); the interval is yours
  --watch SYMBOL               collect this symbol
  --contact EMAIL              the address sent in the User-Agent
  --token-file [PATH]          create an API token and write it to PATH (mode 600, never overwritten);
                               without PATH: <home>/secrets/datafeeder.token
  --token-name NAME            name of that token (default: trading)
  --start                      start the daemon and check /v1/health
  --register-mcp               print the `claude mcp add datafeeder ...` command
  --register-mcp-run           also run it, if `claude` is on PATH
  --collect-once               fetch once NOW; the one step that touches the network
  -h, --help                   this text
USAGE
}

die() { echo "error: $*" >&2; exit 2; }

HOME_ARG=""; INSTANCE_ARG=""; PORT_ARG=""; NONINT=0
DOMAINS=(); PROVIDERS=(); SYMS=(); CONTACT=""; TOKEN_FILE=""; TOKEN_DEFAULT=0; TOKEN_NAME="trading"
BACKEND=""; PG_DSN_FILE=""; PG_DSN=""; PG_CREATE=0; PG_TS=0; PG_MIGRATE=0
START=0; REG=0; REG_RUN=0; COLLECT=0; TOKEN_REQ=0
while [ $# -gt 0 ]; do
  case "$1" in
    --home) [ $# -ge 2 ] || die "--home needs a directory"; HOME_ARG="$2"; shift ;;
    --instance) [ $# -ge 2 ] || die "--instance needs a name"; INSTANCE_ARG="$2"; shift ;;
    --port) [ $# -ge 2 ] || die "--port needs a number"; PORT_ARG="$2"; shift ;;
    --non-interactive) NONINT=1 ;;
    --backend) [ $# -ge 2 ] || die "--backend needs sqlite or postgres"; BACKEND="$2"; shift ;;
    --pg-dsn-file) [ $# -ge 2 ] || die "--pg-dsn-file needs a path"; PG_DSN_FILE="$2"; shift ;;
    --pg-create-database) PG_CREATE=1 ;;
    --pg-timescaledb) PG_TS=1 ;;
    --db-migrate) PG_MIGRATE=1 ;;
    --allow-domain) [ $# -ge 2 ] || die "--allow-domain needs a host"; DOMAINS+=("$2"); shift ;;
    --enable-provider) [ $# -ge 2 ] || die "--enable-provider needs NAME:SECONDS[:BACKFILL_DAYS]"; PROVIDERS+=("$2"); shift ;;
    --watch) [ $# -ge 2 ] || die "--watch needs a symbol"; SYMS+=("$2"); shift ;;
    --contact) [ $# -ge 2 ] || die "--contact needs an e-mail address"; CONTACT="$2"; shift ;;
    --token-file)
      TOKEN_REQ=1
      if [ $# -ge 2 ] && [ "${2#-}" = "$2" ]; then TOKEN_FILE="$2"; shift; else TOKEN_DEFAULT=1; fi ;;
    --token-name) [ $# -ge 2 ] || die "--token-name needs a name"; TOKEN_NAME="$2"; shift ;;
    --start) START=1 ;;
    --register-mcp) REG=1 ;;
    --register-mcp-run) REG=1; REG_RUN=1 ;;
    --collect-once) COLLECT=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "error: unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="$ROOT/.venv"
DF_BIN="$VENV/bin/datafeeder"
if [ ! -x "$DF_BIN" ]; then
  echo "error: $DF_BIN not found; run ./install.sh first" >&2
  exit 1
fi

G=()   # global CLI options, placed before the command
[ -n "$HOME_ARG" ] && G+=(--home "$HOME_ARG")
[ -n "$INSTANCE_ARG" ] && G+=(--instance "$INSTANCE_ARG")
[ -n "$PORT_ARG" ] && G+=(--port "$PORT_ARG")
df() { "$DF_BIN" ${G[@]+"${G[@]}"} "$@"; }

# the home the program will use (for the default token path); resolved the way the program does
if [ -n "$HOME_ARG" ]; then H="$HOME_ARG"; else H="${DATAFEEDER_HOME:-$HOME/.datafeeder}"; fi
case "$H" in "~"*) H="$HOME${H#\~}" ;; esac
case "$H" in /*) ;; *) H="$PWD/$H" ;; esac
DEFAULT_TOKEN="$H/secrets/datafeeder.token"
INST="${INSTANCE_ARG:-${DATAFEEDER_INSTANCE:-default}}"
SAVED_DSN="$H/secrets/postgres-$INST.dsn"

lower() { printf '%s' "$1" | tr '[:upper:]' '[:lower:]'; }
ask() {  # ask "prompt" -> REPLY (empty at EOF)
  local p="$1"
  printf '%s ' "$p" >&2
  REPLY=""
  read -r REPLY || true
  printf '\n' >&2 2>/dev/null || true
}
ask_secret() {  # like ask, but the typed text is not echoed (a connection string holds a password)
  printf '%s ' "$1" >&2
  REPLY=""
  if [ -t 0 ]; then read -rs REPLY || true; else read -r REPLY || true; fi
  printf '\n' >&2 2>/dev/null || true
}
yes() { case "$1" in y|Y|yes|YES|Yes) return 0 ;; *) return 1 ;; esac; }

if [ "$NONINT" -eq 0 ]; then
  echo "DataFeeder setup. Every question may be left empty: an empty answer skips that step."
  echo "Nothing is chosen for you; shipped examples are shown only as examples."
  echo
  ask "Storage backend: 'postgres' (the default when you choose nothing; needs a connection string) or 'sqlite' (explicit opt-in) (empty = skip):"
  BACKEND="$(lower "$REPLY")"
  if [ "$BACKEND" = "postgres" ] || [ "$BACKEND" = "postgresql" ]; then
    BACKEND=postgres
    ask_secret "PostgreSQL connection string, postgresql://USER:PASSWORD@HOST:5432/DBNAME (input hidden; empty = use the saved one, or skip):"
    PG_DSN="$REPLY"
    if [ -n "$PG_DSN" ] || [ -e "$SAVED_DSN" ]; then
      ask "Create the database if it is missing? Needs a role that may (y/N):"; yes "$REPLY" && PG_CREATE=1
      ask "Enable the TimescaleDB extension if the server has it? Optional (y/N):"; yes "$REPLY" && PG_TS=1
      ask "Copy the data now in SQLite into PostgreSQL? Verified, SQLite is kept (y/N):"; yes "$REPLY" && PG_MIGRATE=1
    fi
  fi
  echo
  echo "--- shipped examples (example, not a recommendation) ---"
  df providers list || true
  df domains list || true
  echo
  ask "Domains the fetcher may reach (host names separated by spaces; empty = skip):"
  for d in $REPLY; do DOMAINS+=("$d"); done
  ask "Providers to enable, as NAME:SECONDS[:BACKFILL_DAYS] separated by spaces (empty = skip):"
  for d in $REPLY; do PROVIDERS+=("$d"); done
  ask "Symbols to collect, separated by spaces (empty = skip):"
  for d in $REPLY; do SYMS+=("$d"); done
  ask "Contact e-mail sent in the User-Agent (empty = skip):"
  CONTACT="$REPLY"
  ask "Token file for a reader such as the trading system (a path; 'default' = $DEFAULT_TOKEN; empty = skip):"
  if [ "$REPLY" = "default" ]; then TOKEN_REQ=1; TOKEN_DEFAULT=1; elif [ -n "$REPLY" ]; then TOKEN_REQ=1; TOKEN_FILE="$REPLY"; fi
  ask "Start the daemon now? (y/N, empty = no):"; yes "$REPLY" && START=1
  ask "Print the command that registers the MCP server with Claude Code? (y/N):"; yes "$REPLY" && REG=1
  if [ "$REG" -eq 1 ]; then ask "Run that command too, if claude is installed? (y/N):"; yes "$REPLY" && REG_RUN=1; fi
  ask "Collect once now? This is the only step that uses the network. (y/N):"; yes "$REPLY" && COLLECT=1
fi
[ -z "$TOKEN_FILE" ] && TOKEN_FILE="$DEFAULT_TOKEN"   # only used when a token is requested or MCP is registered
case "$TOKEN_FILE" in "~"*) TOKEN_FILE="$HOME${TOKEN_FILE#\~}" ;; esac

# ---- validate everything before changing anything -----------------------------------------------------------
HOST_RE='^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$'
SYM_RE='^[A-Z][A-Z0-9.-]{0,9}$'
NAME_RE='^[a-z][a-z0-9_-]{0,31}$'
NUM_RE='^[0-9]+(\.[0-9]+)?$'
DAYS_RE='^[0-9]+$'
MAIL_RE='^[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+$'
bad=0
fail() { echo "error: $*" >&2; bad=1; }
upper() { printf '%s' "$1" | tr '[:lower:]' '[:upper:]'; }

NDOM=(); for d in ${DOMAINS[@]+"${DOMAINS[@]}"}; do
  l="$(lower "$d")"
  [[ "$l" =~ $HOST_RE ]] || { fail "domain '$d' is not a bare host name (for example cdn-api.cboe.com; no scheme, path or port)"; continue; }
  NDOM+=("$l"); done
NPROV=(); for p in ${PROVIDERS[@]+"${PROVIDERS[@]}"}; do
  IFS=: read -r pn ps pd extra <<<"$p"
  if [ -n "${extra:-}" ] || [ -z "${ps:-}" ]; then fail "provider '$p': expected NAME:SECONDS[:BACKFILL_DAYS]"; continue; fi
  [[ "$pn" =~ $NAME_RE ]] || { fail "provider '$p': bad name '$pn'"; continue; }
  if ! [[ "$ps" =~ $NUM_RE ]] || ! awk "BEGIN{exit !($ps > 0)}"; then fail "provider '$p': SECONDS must be a positive number"; continue; fi
  if [ -n "${pd:-}" ]; then
    if ! [[ "$pd" =~ $DAYS_RE ]] || [ "$pd" -le 0 ]; then fail "provider '$p': BACKFILL_DAYS must be a positive whole number"; continue; fi
  fi
  NPROV+=("$p"); done
NSYM=(); for s in ${SYMS[@]+"${SYMS[@]}"}; do
  u="$(upper "$s")"
  [[ "$u" =~ $SYM_RE ]] || { fail "symbol '$s' is not valid (letters, digits, '.' or '-', up to 10 characters, starting with a letter)"; continue; }
  NSYM+=("$u"); done
if [ -n "$CONTACT" ] && ! [[ "$CONTACT" =~ $MAIL_RE ]]; then fail "contact '$CONTACT' is not an e-mail address"; fi
[[ "$TOKEN_NAME" =~ $NAME_RE ]] || fail "token name '$TOKEN_NAME' is not valid (lowercase letters, digits, - and _)"
if [ -n "$PORT_ARG" ] && ! [[ "$PORT_ARG" =~ ^[0-9]+$ ]]; then fail "--port must be a number"; fi
case "$BACKEND" in
  ""|sqlite|postgres) ;;
  postgresql) BACKEND=postgres ;;
  *) fail "backend '$BACKEND' is not valid (sqlite or postgres)" ;;
esac
if [ "$BACKEND" != "postgres" ] && { [ -n "$PG_DSN_FILE" ] || [ "$PG_CREATE" -eq 1 ] || [ "$PG_TS" -eq 1 ] || [ "$PG_MIGRATE" -eq 1 ]; }; then
  fail "the --pg-* and --db-migrate options need --backend postgres"
fi
if [ "$BACKEND" = "postgres" ]; then
  if [ -n "$PG_DSN_FILE" ]; then
    case "$PG_DSN_FILE" in "~"*) PG_DSN_FILE="$HOME${PG_DSN_FILE#\~}" ;; esac
    if [ -f "$PG_DSN_FILE" ]; then PG_DSN="$(head -n1 "$PG_DSN_FILE" | tr -d '\r')"; else fail "--pg-dsn-file: $PG_DSN_FILE is not a file"; fi
  fi
  if [ -z "$PG_DSN" ] && [ ! -e "$SAVED_DSN" ] && [ "$bad" -eq 0 ]; then
    if [ "$NONINT" -eq 0 ]; then echo "no connection string given: the storage backend is left as it is."; BACKEND=""
    else fail "--backend postgres needs --pg-dsn-file (or a saved $SAVED_DSN)"; fi
  fi
  if [ -n "$PG_DSN" ] && ! [[ "$PG_DSN" =~ ^postgres(ql)?:// || "$PG_DSN" =~ [a-z]+= ]]; then
    fail "the PostgreSQL connection string must be a postgresql:// URL or host=... dbname=... pairs (it is not shown here)"; fi
fi
[ "$bad" -eq 0 ] || { echo "nothing was changed." >&2; exit 2; }

# ---- apply ---------------------------------------------------------------------------------------------------
changed=0
step() { echo "== $*"; changed=1; }
if [ "$BACKEND" = "sqlite" ]; then
  step "storage backend: sqlite"; df db use sqlite
elif [ "$BACKEND" = "postgres" ]; then
  step "storage backend: postgres"
  dsn_in() {  # the connection string goes to the CLI on stdin only: never on a command line, never printed
    if [ -n "$PG_DSN" ]; then printf '%s\n' "$PG_DSN"; else head -n1 "$SAVED_DSN"; fi
  }
  PREP=(); [ "$PG_CREATE" -eq 1 ] && PREP+=(--create-database); [ "$PG_TS" -eq 1 ] && PREP+=(--timescaledb)
  if [ ${#PREP[@]} -gt 0 ]; then
    dsn_in | df db prepare --dsn-stdin "${PREP[@]}" || { echo "error: PostgreSQL preparation failed (see above); nothing else was changed" >&2; exit 1; }
  fi
  dsn_in | df db test --dsn-stdin || { echo "error: cannot use that PostgreSQL connection; nothing else was changed" >&2; exit 1; }
  if [ -n "$PG_DSN" ]; then dsn_in | df db use postgres --dsn-stdin; else df db use postgres; fi
  if [ "$PG_MIGRATE" -eq 1 ]; then
    if [ -e "$H/instances/$INST/market.db" ]; then df db migrate --from sqlite --to postgres || { echo "error: migration failed or the target is not empty (nothing was lost; SQLite is untouched)" >&2; exit 1; }
    else echo "no SQLite data to copy ($H/instances/$INST/market.db does not exist)"; fi
  fi
fi
for d in ${NDOM[@]+"${NDOM[@]}"}; do step "allow domain $d"; df domains allow "$d"; done
for p in ${NPROV[@]+"${NPROV[@]}"}; do
  IFS=: read -r pn ps pd <<<"$p"
  step "enable provider $pn"
  if [ -n "${pd:-}" ]; then df providers enable "$pn" --interval "$ps" --backfill-days "$pd"
  else df providers enable "$pn" --interval "$ps"; fi
done
if [ ${#NSYM[@]} -gt 0 ]; then step "watch ${NSYM[*]}"; df watch add "${NSYM[@]}"; fi
if [ -n "$CONTACT" ]; then step "contact"; df contact set "$CONTACT"; fi

if [ "$TOKEN_REQ" -eq 1 ]; then
  step "token '$TOKEN_NAME'"
  if [ -e "$TOKEN_FILE" ]; then
    echo "skipped: $TOKEN_FILE already exists (never overwritten; remove it or use 'tokens rotate' to renew)"
  else
    df tokens create "$TOKEN_NAME" --ttl 30d --file "$TOKEN_FILE"
  fi
fi

port_of() {  # the port this instance listens on, as the program resolves it
  DF_I="$INSTANCE_ARG" DF_P="$PORT_ARG" "$VENV/bin/python" -c '
import os, sys
from datafeeder import config
p = os.environ.get("DF_P")
print(config.get_instance(os.environ.get("DF_I") or None, sys.argv[1] or None, int(p) if p else None).port)' "$HOME_ARG"
}
PORT="$(port_of 2>/dev/null || echo 8703)"

if [ "$START" -eq 1 ]; then
  step "start the daemon"
  df start || { echo "error: the daemon did not start (if it already runs, 'datafeeder stop' first)" >&2; exit 1; }
  if curl -fsS --max-time 5 "http://127.0.0.1:$PORT/v1/health" >/dev/null 2>&1; then
    echo "health: ok (http://127.0.0.1:$PORT/v1/health)"
  else
    echo "error: /v1/health did not answer on port $PORT" >&2; exit 1
  fi
fi

BIN_CMD="$DF_BIN"; [ ${#G[@]} -gt 0 ] && BIN_CMD="$DF_BIN ${G[*]}"
MCP_ARGS=(); MCP_ARGS+=(${G[@]+"${G[@]}"}); MCP_ARGS+=(mcp --token-file "$TOKEN_FILE")
if [ "$REG" -eq 1 ]; then
  step "register the MCP server"
  echo "command: claude mcp add datafeeder -- $DF_BIN ${MCP_ARGS[*]}"
  if ! "$VENV/bin/python" -c 'import mcp' >/dev/null 2>&1; then echo "note: the mcp package is not installed in .venv (./install.sh without --no-mcp)"; fi
  if [ ! -e "$TOKEN_FILE" ]; then echo "note: $TOKEN_FILE does not exist yet (use --token-file)"; fi
  if [ "$REG_RUN" -eq 1 ]; then
    if command -v claude >/dev/null 2>&1; then claude mcp add datafeeder -- "$DF_BIN" "${MCP_ARGS[@]}"
    else echo "claude is not on PATH; run the command above where it is installed"; fi
  fi
fi

if [ "$COLLECT" -eq 1 ]; then
  step "collect once (network)"
  df collect once || echo "collect reported a failure (see above); settings are unchanged"
fi

[ "$changed" -eq 1 ] || echo "No step was selected: nothing was changed."
echo
echo "== summary"
df db status || true
df status || true
echo
echo "Next commands:"
echo "  run the daemon:   $BIN_CMD start        (stop: $BIN_CMD stop; foreground: $BIN_CMD run)"
echo "  collect once:     $BIN_CMD collect once"
echo "  read bars:        $BIN_CMD bars SYMBOL --limit 5     (REST: curl -H \"Authorization: Bearer \$TOKEN\" http://127.0.0.1:$PORT/v1/bars/SYMBOL)"
echo "  re-run this wizard any time: ./setup.sh"
