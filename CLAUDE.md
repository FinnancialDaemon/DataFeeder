# DataFeeder

Standalone market-prices service: collects daily bars and quote snapshots from the providers the user enables, stores them
in its own SQLite `market.db`, serves them over a **read-only REST API** (`/v1`, default port 8703) and to agents over an
**MCP server and skill** (`datafeeder mcp`). It does nothing else: no news, no indicators, no scores, no charts, no analysis, no orders.

Read first: `README.md`, `docs/datafeeder.md` (design, decisions, status), `docs/datafeeder_api.md` (REST contract),
`docs/mcp.md` (MCP server and skill). If a doc and the code disagree, the code wins; fix the doc.
Its sibling is NewsFeeder (`~/FinnancialDaemon/NewsFeeder`, news only); same structure and rules. The trading system
(`~/agentic_trading`) runs this program as a process (`bin/trading data ...`) and reads bars over REST with a token in
`<home>/secrets/datafeeder.token`; it never imports it. Not covered yet: bonds/yields, FX, futures, crypto, BMV stocks
(an instrument type plus providers is the planned next step; ask before changing the symbol format).

## Layout
- `src/datafeeder/`: `api.py` (REST), `auth.py` (`df_...` tokens, `datafeeder-auth.db`), `crawler.py` (scheduler),
  `collector.py` (bars backfill then incremental, quote), `lists.py` (ticker lists and levels: the user's collection plan, CLI-managed, REST/MCP read-only), `providers.py` (adapters behind a small interface; `cboe` only),
  `fetch.py` (HTTP fetcher with domain allow-list, symbol check, contact), `store.py` (`market.db`), `settings.py`, `cli.py`,
  `daemon.py`, `mcp_server.py` (agent tools), `config.py`, `clock.py`, `errors.py`.
- `install.sh` (venv from the lock files, package, `pip check`) and `setup.sh` (wizard over the CLI; same interface as NewsFeeder's), repo root; `docs/install.md`.
- `skills/datafeeder/SKILL.md`: how an agent should read prices.
- `tests/`: pytest, no network (a guard blocks everything but loopback).

## Environment
- Python 3.12, always in `.venv` (never install into system Python): `python3.12 -m venv .venv`,
  `.venv/bin/pip install -r requirements.lock -r requirements-mcp.lock && .venv/bin/pip install -e '.[test,mcp]'`.
- `./install.sh` then `./setup.sh` do the above (`docs/install.md`). Run tests with `.venv/bin/pytest` (fast, all offline). Dependencies are pinned; ask before adding one and pin it
  in `pyproject.toml` and the lock files.
- Data lives outside the repo: `DATAFEEDER_HOME` (default `~/.datafeeder`), instance via `--instance`. Tests use a temp
  home; never point tests or experiments at a real home you care about. Secrets (tokens) stay outside the repo.

## Rules (do not weaken without asking)
- **Standalone:** import nothing from the trading system, NewsFeeder or any other project (a test enforces it); call no other component.
- **Read-only API:** no write route, ever. What is collected (providers, intervals, backfill window, domains, watchlist, contact)
  is changed only by the person at the CLI and is stored in `market.db`, never as constants in code. Nothing is enabled by
  default and there is no default interval (a provider's `--interval` is optional: it only schedules the legacy watchlist; levels have their own); shipped examples are labelled "example, not a recommendation".
- **Mechanism vs politics:** this repo provides mechanism; the user decides which providers, intervals, domains and symbols.
- **Data quality is stated:** every response carries `quality` (`delayed` for Cboe data, else `n/a`). Delayed data is research
  grade, not for execution. Never present it as real time.
- **Collector stays deterministic:** no LLM in the storing path. One failing symbol or provider never stops the others.
- **MCP:** every tool is one GET route; a test requires a tool or a written reason per REST route. Never add a tool that
  writes, handles tokens or changes settings. The token never appears in a result, error or log.
- The `mcp` package is an optional extra; the core must run (and its tests pass) without importing it.
- `market.db` keeps the `bars` and `quotes` layout of the trading system's old series store; do not change those tables.
- `install.sh`/`setup.sh`: idempotent, no sudo, no system pip, never print a token, never enable or choose anything for the user (an empty answer skips); the only network step is the explicit `--collect-once`. Tests: `tests/test_install_setup.py` (stubbed python, temp home).
- Keep `docs/datafeeder_api.md` in sync with `api.py`; every change ships with tests.

## Working style
Short, decision-oriented answers with a recommended option; say what was not verified. Do not commit or push unless asked.
