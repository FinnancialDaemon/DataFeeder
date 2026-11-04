# DataFeeder

A standalone service for market prices: it collects daily bars and quote snapshots from the providers you enable, stores
them in its own SQLite database (`market.db`) and serves them over a small **read-only REST API** and, for agents, an
**MCP server with a skill**.

**That is all it does.** No news (that is [NewsFeeder](../NewsFeeder)), no indicators, scores, charts or analysis, no orders.
The layout is three separate projects:

- **NewsFeeder**: financial news in, REST out (port 8701).
- **DataFeeder** (this repo): market prices in, REST out (port 8703).
- **The agentic analyst**: reads both over REST and determines the score.

DataFeeder imports nothing from the trading system or NewsFeeder (a test enforces it) and calls no other component.

## Install and run

    python3.12 -m venv .venv
    .venv/bin/pip install -r requirements.lock && .venv/bin/pip install -e .
    .venv/bin/pip install -r requirements-mcp.lock && .venv/bin/pip install -e '.[mcp]'   # optional: the agent tools
    .venv/bin/pip install -e '.[test]' && .venv/bin/pytest                                  # tests, no network

    datafeeder providers list                          # nothing is enabled by default; an example is listed
    datafeeder domains allow cdn-api.cboe.com          # you decide which hosts may be fetched
    datafeeder providers enable cboe --interval 3600 --backfill-days 400
    datafeeder watch add NVDA SOXX                     # the symbols to collect
    datafeeder collect once                            # fetch now and print the report
    datafeeder bars NVDA --limit 5 ; datafeeder symbols ; datafeeder quote NVDA
    datafeeder start                                   # background daemon on 127.0.0.1:8703
    datafeeder tokens create analyst                   # shown once; send it as a Bearer token
    curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8703/v1/bars/NVDA?limit=20"

    # for an agent (read-only tools over the same API; see docs/mcp.md)
    datafeeder tokens create mcp --file ~/.datafeeder/secrets/mcp.token
    claude mcp add datafeeder -- $PWD/.venv/bin/datafeeder mcp

Options (also as env vars): `--home` / `DATAFEEDER_HOME` (default `~/.datafeeder`), `--instance` /
`DATAFEEDER_INSTANCE` (default `default`), `--port` / `DATAFEEDER_PORT` (default 8703; 8803 for instance `live`).
`python -m datafeeder --instance paper --home DIR --port N` runs the daemon in the foreground.

## Docs
- `docs/datafeeder.md`: design, decisions, status, what is not done.
- `docs/datafeeder_api.md`: the REST contract for consumers (routes, fields, auth, errors).
- `docs/mcp.md` and `skills/datafeeder/SKILL.md`: the MCP server for agents and the skill that teaches reading it.
- `CLAUDE.md` (`AGENTS.md` points to it): rules and layout for coding agents working on this repo.

## Principles
Mechanism here, politics yours: which providers run, how often, how far back the first run reaches, which domains may be
fetched and which symbols are collected are your choices, stored in `market.db`; nothing is enabled by default. Free
Cboe data is delayed about 15 minutes: research grade, not for execution; every API answer says so in `quality`.
