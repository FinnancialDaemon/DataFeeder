# DataFeeder

Standalone market-prices service: collects daily bars and quote snapshots from the providers the user enables, stores them
in PostgreSQL (TimescaleDB where available; **the default backend since 2026-11-16**, one backend per instance, needs a connection string: a new instance without one fails with a message, never a silent SQLite) or, as an explicit opt-in (`datafeeder db use sqlite`; also the fast unit tests), in its own SQLite `market.db`; serves them over a **read-only REST API** (`/v1`, default port 8703) and to agents over an
**MCP server and skill** (`datafeeder mcp`). It does nothing else: no news, no indicators, no scores, no charts, no analysis, no orders.

Read first: `README.md`, `docs/datafeeder.md` (design, decisions, status), `docs/datafeeder_api.md` (REST contract),
`docs/mcp.md` (MCP server and skill). If a doc and the code disagree, the code wins; fix the doc.
Its sibling is NewsFeeder (`~/FinnancialDaemon/NewsFeeder`, news only); same structure and rules. The trading system
(`~/agentic_trading`) runs this program as a process (`bin/trading data ...`) and reads bars over REST with a token in
`<home>/secrets/datafeeder.token`; it never imports it. Futures are covered (equity-index: `ROOT:FUT:YYYY-MM` raw contracts and the read-time alias
`ROOT:FUT:front`; stock symbols unchanged; the only futures adapter, `yahoo`, is unofficial, front contract only, and nothing is enabled by default). Not covered yet: bonds/yields, FX, crypto, BMV stocks
(an instrument type plus providers is the planned next step; ask before changing the symbol format).

**Built 2026-11-18:** `datafeeder collect backfill [--days N] [--provider NAME] SYMBOL...` extends history backwards for symbols already stored (only bars older than the earliest; never revises a stored bar, no quotes, no sink events; refuses a symbol whose overlap was re-adjusted beyond `bars.adjust_tolerance`); `collector.backfill`, `MarketStore.prepend_bars`, `tests/test_backfill.py`. Not yet run against the real home.

**Built 2026-11-20:** `datafeeder lists seed etfs_reference [--provider P] [--days N] [--no-backfill]`: installs the labelled example list (`lists.EXAMPLE_LISTS`, 34 reference ETFs from trading's `design_docs/screener_explorer.md` 7; no level, editable; re-running leaves an existing list untouched), then fetches daily bars for each active member (new symbol: collect bars; stored: `backfill`) and names every symbol with no bars; exit 1 if any (or any error). `tests/test_seed_lists.py`. Not yet run against real providers or the real home.

**Built 2026-11-20:** adapter `yahoo_equity` (`YahooEquityProvider`: US stocks and ETFs on Yahoo's unofficial chart endpoint, plain split-adjusted `close`, unfinished session bar dropped, off by default, example label; Yahoo terms forbid automated access: personal research, own risk). The futures `yahoo` adapter is unchanged. Adapters with `range_by_days` get the days from the collector (`collector._bars_request`). `bars` has no provider in its key: two providers on one symbol share rows (see `docs/datafeeder.md`). `tests/test_yahoo_equity.py`; not run against the real endpoint from this repo.

**Built 2026-11-20 (written from memory, NO network, never run against the real API):** adapter `tiingo` (`TiingoProvider`, US stocks and ETFs, daily bars from `/tiingo/daily/{t}/prices` and a quote from `/iex/{t}`, quality `official`, off by default, host `api.tiingo.com`). The key is read per request from `<home>/secrets/tiingo.token` (mode 600, one line; `providers.set_secrets_dir` is set by the CLI for `--home`) and goes only in the `Authorization` header (`Request.headers` is hidden from repr; never in an error or log; tested). Bars are derived from Tiingo's RAW OHLCV and `splitFactor` into split-adjusted, not dividend-adjusted prices (like Cboe); anything off-shape refuses. `Request.retry_rate_limit=False` makes HTTP 429 a clear error with no retry. Suggested `min-interval` for the free tier: 75 s. **Bandwidth (free plan 1 GB/month, ~256 bytes/row):** `TiingoProvider.incremental_window_days = 14` (optional provider attribute; absent/None = unchanged): an incremental run requests only the last 14 days before the last stored bar (+7 margin), and only if the overlap shows a re-adjustment does the collector do ONE full-history refetch for that symbol (a failure leaves stored data intact and is reported); tests in `tests/test_tiingo.py`. One provider per symbol still holds (`bars` has no provider in its key). `tests/test_tiingo.py`; details in `docs/datafeeder.md` (Providers).

**Built 2026-11-20 (recorded-shape tests, NO network from this repo; shapes probed live by the user with a paid key):** adapter `eodhd` (`EodhdProvider`, US stocks, ETFs and index series `_VIX` -> `VIX.INDX`, DAILY BARS ONLY (quotes raise a clear FeedError), quality `official`, off by default, host `eodhd.com`). The key is in the URL (`api_token`), so it is a `Request.secret_params` entry (hidden from repr, merged only at send; `fetch.py` silences the httpx/httpcore request log; never in an error, log or `bars_log`; tested). Prices from RAW `close` plus `/api/splits` (price / later splits' new/old, split-adjusted, NOT dividend-adjusted; `adjusted_close` never used; malformed splits refuse). Two calls per stock are bundled by the fetcher (`Request.companions`/`bundle_as`); indices make one. `incremental_window_days = 14` and one full refetch on a split like Tiingo; bar dated today before 16:30 NY dropped; 429 no retry; 402/403 "plan or key refused". Token `<home>/secrets/eodhd.token` (mode 600). `tests/test_eodhd.py`; details in `docs/datafeeder.md` (Providers). Unverified: 402/403 bodies (class-share `BRK-B.US` and the quote shape were verified live by the user 2026-11-20).

**Built 2026-11-20:** one-time ticker lookup `datafeeder lookup SYMBOL [--days N] [--provider NAME]` (`lookup.py`, `EodhdProvider.lookup_quote_request`/`parse_lookup_quote`, table `adhoc_symbols`, `lookup list|purge SYMBOL... [--yes]`, `GET /v1/lookup`, MCP `list_lookups`; `tests/test_lookup.py`): one delayed quote plus history written to the DB, no list/level/watchlist/schedule/sink involvement, collision refusal for bars (other provider, list member, watchlist). Starting a lookup is CLI-only (the API stays read-only). Never run against the real API from this repo. Details: `docs/datafeeder.md` (One-time ticker lookup).

**Built 2026-11-21 (NO network; the EODHD calendar format is UNVERIFIED, never run against the real API):** earnings calendar (`earnings.py`, `EodhdProvider.earnings_request`/`parse_earnings`, tables `earnings` + append-only `earnings_log` on both backends and in `db migrate`): `datafeeder earnings collect (SYMBOL...|--list NAME) (--from D --to D | --days-back M --days-ahead N)` (no default window, never scheduled, writer lock) and `earnings show SYMBOL [--from D] [--to D]`; read-only `GET /v1/earnings?symbol=&from=[&to=]` (to <= from + 366 days, 404 for a symbol with nothing stored, `next_report_date`) and MCP `get_earnings`. `tests/test_earnings.py`. Details: `docs/datafeeder.md` (Earnings calendar).

## Layout
- `src/datafeeder/`: `api.py` (REST), `auth.py` (`df_...` tokens, `datafeeder-auth.db`), `crawler.py` (scheduler),
  `collector.py` (bars backfill then incremental, quote), `futures.py` (futures symbols, specs, `front` alias, fetch schedule: a few local times a day; settings only, no tables), `market.py` (the market clock: pure `phase_at` standard|afterhours|paused with DST and holidays, plus its stored settings `market.*`; `datafeeder market ...`; quotes of levels and the legacy watchlist follow it, bars levels and futures do not), `lists.py` (ticker lists and levels: the user's collection plan, CLI-managed, REST/MCP read-only), `providers.py` (adapters behind a small interface; `cboe` for stocks, `yahoo` for the futures front contract only, `yahoo_equity`, `tiingo` and `eodhd` for US stocks and ETFs),
  `fetch.py` (HTTP fetcher with domain allow-list, symbol check, contact), `store.py` (`market.db`, SQLite store), `settings.py`, `cli.py`,
  storage backend (optional Postgres): `dbconfig.py` (which backend, DSN secrecy, `open_store`), `pgdb.py` + `pgstore.py` (Postgres store; imported only when active), `migrate.py`, `dbcmd.py` (`datafeeder db ...`),
  `sink.py` (generic event sink: fact builders, URL/token checks, drain loop; outbox tables live in the store), `daemon.py`, `mcp_server.py` (agent tools), `config.py`, `clock.py`, `errors.py`.
- `install.sh` (venv from the lock files, package, `pip check`) and `setup.sh` (wizard over the CLI; same interface as NewsFeeder's), repo root; `docs/install.md`.
- `skills/datafeeder/SKILL.md`: how an agent should read prices.
- `tests/`: pytest, no network (a guard blocks everything but loopback).

## Environment
- Python 3.12, always in `.venv` (never install into system Python): `python3.12 -m venv .venv`,
  `.venv/bin/pip install -r requirements.lock -r requirements-mcp.lock && .venv/bin/pip install -e '.[test,mcp]'`
  (also `-r requirements-postgres.lock` and the `postgres` extra: PostgreSQL is the default backend, `./install.sh` installs them unless `--no-postgres`; the test suite forces SQLite via `DATAFEEDER_DB_URL=sqlite` in `tests/conftest.py`, Postgres tests need `DATAFEEDER_TEST_PG_DSN`).
- `./install.sh` then `./setup.sh` do the above (`docs/install.md`). Run tests with `.venv/bin/pytest` (fast, all offline). Dependencies are pinned; ask before adding one and pin it
  in `pyproject.toml` and the lock files.
- Data lives outside the repo: `DATAFEEDER_HOME` (default `~/.datafeeder`), instance via `--instance`. Tests use a temp
  home; never point tests or experiments at a real home you care about. Secrets (tokens) stay outside the repo.

## Rules (do not weaken without asking)
- **Standalone:** import nothing from the trading system, NewsFeeder or any other project (a test enforces it, `eventhub` included); call no other component, with ONE exception: the generic **event sink** (`sink.py`): two settings, a loopback `http` URL and a mode-600 token-file path, set only by `datafeeder sink set` (default OFF), plus the local `outbox`. The core never names the receiver and never imports it. The sink posts facts (ids, times, symbols only; no outside text) to that URL and nothing else; the token is read from its file per request and never stored, printed, logged or put in an error, argv or API output; a non-loopback URL is refused.
- **Read-only API:** no write route, ever. What is collected (providers, intervals, backfill window, domains, watchlist, contact)
  is changed only by the person at the CLI and is stored in `market.db`, never as constants in code. Futures instruments, roll days and the fetch schedule
  are the same kind of setting (`datafeeder futures ...`) with no default; `front` is an error until roll days are set. Nothing is enabled by
  default and there is no default interval (a provider's `--interval` is optional: it only schedules the legacy watchlist; levels have their own); shipped examples are labelled "example, not a recommendation".
- **Mechanism vs politics:** this repo provides mechanism; the user decides which providers, intervals, domains and symbols.
- **Data quality is stated:** every response carries `quality` (`delayed` for Cboe data, `unofficial` for free sources without an exchange licence such as `yahoo` and `yahoo_equity`, `official` for `tiingo` and `eodhd`, else `n/a`; a mixed answer takes the worst by `QUALITY_RANK`). Delayed and
  unofficial data are research grade, not for execution. Never present them as real time. Futures data is raw (no computed change or gap fields), its quality is capped at `delayed` (a `realtime` provider is reported `delayed`), and the futures schedule interval is at least 60 s.
- **Collector stays deterministic:** no LLM in the storing path. One failing symbol or provider never stops the others.
- **MCP:** every tool is one GET route; a test requires a tool or a written reason per REST route. Never add a tool that
  writes, handles tokens or changes settings. The token never appears in a result, error or log.
- The `mcp` package is an optional extra; the core must run (and its tests pass) without importing it.
- `market.db` (SQLite, opt-in or an existing instance) keeps the `bars` and `quotes` layout of the trading system's old series store; do not change those tables.
  PostgreSQL keeps the same columns and semantics (types may differ; the only addition is the hidden `ts_utc` key column and `bars_log.seq`).
- **One storage backend per instance, never both.** `datafeeder db use` / `DATAFEEDER_DB_URL` choose it; data moves only by the explicit,
  verified `db migrate`. Every store feature must work on both (the shared tests run on both). The Postgres DSN lives only in `<home>/secrets/`
  (mode 600) or the environment: never in a database, repo, log, error, API output, command line or script output. One writer per Postgres
  database (advisory lock). `psycopg` is an optional extra: the core and its tests must run without importing it.
- Postgres tests need `DATAFEEDER_TEST_PG_DSN` (local server, throwaway schemas) and skip otherwise; never point them at data you care about.
- `install.sh`/`setup.sh`: idempotent, no sudo, no system pip, never print a token or a DSN, never enable or choose anything for the user (an empty answer skips, which keeps the backend as it is); the only network steps are the explicit `--collect-once` and, only if the user chooses PostgreSQL, the connection to their own server. Tests: `tests/test_install_setup.py` (stubbed python, temp home).
- **Event sink rules (tested, `tests/test_sink.py`):** facts are queued inside the transaction that writes the item (bars, splits, provider-health transitions) and only while the sink is on; the drain thread never holds the store lock during network I/O and never blocks ingestion; the outbox is capped (10,000; newest dropped, counted, shown in `status`); payload keys are exactly the receiver's registry keys. Do not add publishing anywhere else.
- **Index symbols (2026-11-18):** `fetch.SYMBOL_RE` also accepts Cboe indices `_` + 1-6 letters (`_VIX`); zero volume kept, zero bid/ask stored as none; USTECH/NDX not on Cboe, no mapping. Not yet run against the real daemon.
- Keep `docs/datafeeder_api.md` in sync with `api.py`; every change ships with tests.

## Working style
Short, decision-oriented answers with a recommended option; say what was not verified. Do not commit or push unless asked.
