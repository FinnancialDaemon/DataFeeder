# DataFeeder

A standalone service for market prices: it collects daily bars and quote snapshots from the providers you enable, stores
them in PostgreSQL (TimescaleDB where the server has it; the default backend, needs a connection string) or, as an explicit opt-in, in its own SQLite database (`market.db`, `datafeeder db use sqlite`); see `docs/datafeeder.md`) and serves them over a small **read-only REST API** and, for agents, an
**MCP server with a skill**.

**That is all it does.** No news (that is [NewsFeeder](../NewsFeeder)), no indicators, scores, charts or analysis, no orders.
The layout is three separate projects:

- **NewsFeeder**: financial news in, REST out (port 8701).
- **DataFeeder** (this repo): market prices in, REST out (port 8703).
- **The agentic analyst**: reads both over REST and determines the score.

DataFeeder imports nothing from the trading system or NewsFeeder (a test enforces it) and calls no other component.

## Install and run

    ./install.sh            # .venv from the lock files + the package (MCP included; --no-mcp, --with-tests, --dry-run)
    ./setup.sh              # guided wizard over the CLI: asks each question, an empty answer skips it, no defaults

Both are safe to re-run; details and flags in `docs/install.md`. Scripted setup (nothing is enabled unless you say so):

    ./setup.sh --non-interactive --allow-domain cdn-api.cboe.com --enable-provider cboe:3600:400 \
               --watch NVDA --watch SOXX --token-file --start --register-mcp

Or by hand with the CLI (`.venv/bin/datafeeder`):

    datafeeder providers list                          # nothing is enabled by default; an example is listed
    datafeeder domains allow cdn-api.cboe.com          # you decide which hosts may be fetched
    datafeeder providers enable cboe --interval 3600 --backfill-days 400
    datafeeder watch add NVDA SOXX                     # the symbols to collect
    datafeeder watch add _VIX                          # Cboe index: leading underscore + 1-6 letters (delayed; volume 0)
    datafeeder collect once                            # fetch now and print the report
    datafeeder lookup AAPL [--days N]                  # ONE retrieval of the delayed quote + history (default eodhd); no subscription, never scheduled
    datafeeder earnings collect AAPL --from 2026-01-01 --to 2026-06-30   # earnings report dates (eodhd; window required, never scheduled)
    datafeeder earnings show AAPL                      # stored report dates and the next one
    datafeeder lookup list                             # the ad-hoc symbols; `lookup purge AAPL --yes` deletes what a lookup wrote
    datafeeder collect backfill --days 3650 NVDA       # add OLDER bars to a symbol already stored (revises nothing; refuses a split re-adjustment)
    datafeeder bars NVDA --limit 5 ; datafeeder symbols ; datafeeder quote NVDA
    datafeeder start                                   # background daemon on 127.0.0.1:8703
    datafeeder tokens create analyst --ttl 30d                   # shown once; send it as a Bearer token
    curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8703/v1/bars/NVDA?limit=20"

    # for an agent (read-only tools over the same API; see docs/mcp.md)
    datafeeder tokens create mcp --ttl 30d --file ~/.datafeeder/secrets/mcp.token
    claude mcp add datafeeder -- $PWD/.venv/bin/datafeeder mcp

Tests: `./install.sh --with-tests && .venv/bin/pytest` (no network).

Options (also as env vars): `--home` / `DATAFEEDER_HOME` (default `~/.datafeeder`), `--instance` /
`DATAFEEDER_INSTANCE` (default `default`), `--port` / `DATAFEEDER_PORT` (default 8703; 8803 for instance `live`).
`python -m datafeeder --instance paper --home DIR --port N` runs the daemon in the foreground.

Equity-index futures (ES, NQ first; YM and any root you add) are a second instrument type: symbols `ES:FUT:2026-12` (a raw contract, the only thing stored) and
`ES:FUT:front` (resolved on read by a roll rule you set). Raw quotes and daily bars fetched at a few local times a day that you set (the example seed: 18:15 and 08:00 New York; no overnight polling); data quality is `unofficial` or `delayed`, never
real time. Nothing is enabled or defaulted. The one futures adapter, `yahoo`, is an unofficial example that serves the front contract only and whose terms forbid automated access (personal research, your own risk; see `docs/datafeeder.md`). Manage it with `datafeeder futures ...`. RTY and M2K are not supported (an existing install removes them with `datafeeder futures rm RTY` and `datafeeder futures rm M2K`; stored data is kept).

Quotes follow a **market clock** you can edit (`datafeeder market show|set|holidays ...`; example seed: standard interval from 60 min before the 09:30 New York open until 16:00, hourly until 20:00, then paused; weekends and the listed NYSE holidays are paused). Storage: PostgreSQL is the default backend (set a connection string with `datafeeder db use postgres --dsn-stdin`); SQLite is an explicit opt-in (`datafeeder db use sqlite`).

## Docs
- `docs/install.md`: `install.sh` and `setup.sh` (flags, what they do and never do, uninstall, MCP registration).
- `docs/datafeeder.md`: design, decisions, status, what is not done.
- `docs/datafeeder_api.md`: the REST contract for consumers (routes, fields, auth, errors).
- `docs/mcp.md` and `skills/datafeeder/SKILL.md`: the MCP server for agents and the skill that teaches reading it.
- `CLAUDE.md` (`AGENTS.md` points to it): rules and layout for coding agents working on this repo.

## Principles
Mechanism here, politics yours: which providers run, how often, how far back the first run reaches, which domains may be
fetched and which symbols are collected are your choices, stored in `market.db`; nothing is enabled by default. Free
Cboe data is delayed about 15 minutes: research grade, not for execution; every API answer says so in `quality`.
