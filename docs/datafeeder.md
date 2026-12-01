# datafeeder: price collection, store and read-only API (design note)

Contract for other components (routes, fields, auth, errors): **`docs/datafeeder_api.md`**. MCP: `docs/mcp.md`.
Status (2026-11-16): PostgreSQL is now the default backend (SQLite opt-in); market clock and twice-a-night futures fetches added. Built 2026-11-08: 400+ offline tests (shared suites run on SQLite and PostgreSQL), futures added (one unofficial front-only adapter, `yahoo`, off by default),  checked once against the real Cboe endpoint (section "Real-endpoint check").

## Scope (decision 2026-11-04)
datafeeder **only gets market prices**: it fetches daily bars and quote snapshots from the providers the user enables,
stores them and serves them over a read-only REST API. That is all. Out of scope, by decision: news, headlines and
filings (NewsFeeder), indicators, scores, charts, any analysis, and anything that decides or places an order.
Extension 2026-11-21: the **earnings calendar** (report dates, timing, estimate/actual as the provider states them; no
analysis), collected only on the person's explicit command; see "Earnings calendar" below.

```
  news sources --> NewsFeeder (news.db, REST :8701) ------\
                                                           >--> agentic analyst --> score / proposals
  Cboe (IBKR, OpenBB later) --> datafeeder (market.db, REST :8703) --/
```

The code is the price half of the trading system's old `trading.feeds` (`providers.py`, `series.py`, `collector.py`), ported
and cut down: news, headlines, filings, SEC pacing and `trading.core.errors` are gone; the store, the provider interface,
the scheduler, the API, the tokens and the MCP server are new (modelled on NewsFeeder).

## Standalone decisions
- **No dependency on any other project.** It imports nothing from `trading` or `newsfeeder` (a test enforces it) and calls no
  other component. It has its own small token store (`datafeeder-auth.db`), clock and errors.
- **Settings live in `market.db`** (tables `settings`, `settings_history`), like NewsFeeder's `news.db`: the daemon must run
  without the trading engine's database. They are still user state, never constants in code.
- **Same layout and ports pattern as NewsFeeder:** home `DATAFEEDER_HOME` (default `~/.datafeeder`), instance
  `--instance` / `DATAFEEDER_INSTANCE` (default `default`), files `<home>/instances/<name>/market.db`, `datafeeder-auth.db`,
  `run/datafeeder.pid`, `logs/datafeeder.log`. `--home ~/.trading --instance paper` works (the same home the trading system and
  NewsFeeder use). Port base 8700 (8800 for instance `live`) + 3 = **8703 / 8803**, loopback only.
- **Mechanism vs politics.** The mechanism is the fetcher, parsers, store, scheduler, API. The politics, all in `market.db`:
  which providers are enabled and, for the legacy watchlist only, how often (`interval_s`, optional, no default; without it the provider serves levels only), how far back the first run reaches
  (`backfill_days`, optional; unset means everything the provider returns), which hosts may be fetched, which symbols are
  collected, the contact address. Nothing is enabled by default. The shipped `cboe` entry is labelled "example, not a
  recommendation" and adopted only by `providers enable`.

## Storage: `market.db` (SQLite, WAL), own file
(Since 2026-11-16 PostgreSQL is the default backend and SQLite the explicit opt-in; this section describes the SQLite layout, which the Postgres store mirrors; see the next section but one.)
- `bars (symbol, timeframe, ts, open, high, low, close, volume)` primary key `(symbol, timeframe, ts)`: **the exact layout of
  the old series store**, so an existing `series/market.db` opens as is (a test opens one with a `news` table and leaves it
  alone). `ts` of a daily bar is the ISO date as the provider gave it. Writes are `INSERT OR REPLACE`, so the same fetch can
  repeat and a revision of the last bar replaces it.
- `bars_log (symbol, timeframe, ts, ingest_time, source, open, high, low, close, volume)`, append-only, index on
  `(symbol, timeframe, ts, ingest_time)`: the point-in-time record (`ts` = event time, `ingest_time` = when this feeder
  first stored that version, from the Clock). `append_bars` writes it in the same transaction as `bars`, only when the bar
  is new or its OHLCV differs from the latest logged version, so unchanged refetches add nothing and a vendor revision adds
  a second version. `read_bars_asof` / REST `asof=` return, per `ts`, the latest version with `ingest_time <= asof`.
  `bars` stays the current view (layout unchanged). Migration: the table is created on open (`IF NOT EXISTS`); when the file
  had no `bars_log` yet, each existing bar is seeded once with `source='migrated'` and `ingest_time` = the migration time.
  That is the honest choice: the real first-seen time of old bars is unknown and is not invented, so an `asof` earlier than
  the migration sees nothing of them. Only bars stored by this version onward have true first-seen times.
- `adjustment_events (id, symbol, timeframe, detected_at, source, anchor_ts, old_close, new_close, ratio, tolerance,
  bars_rewritten)`: new table (`IF NOT EXISTS`), read-only over `GET /v1/adjustments`. Cboe bars are split-adjusted and Cboe
  rewrites the whole history after a split, while the collector fetches from the last stored bar. So on an incremental run the
  collector parses the full payload, compares the closes of up to three stored anchor bars (oldest, middle, newest before the
  last bar) that the payload also contains, and when one differs by more than the setting `bars.adjust_tolerance` it rewrites
  the stored history from the payload (from the oldest stored date on) in one transaction, logs every changed bar to
  `bars_log` (source = provider) and records an event; `ratio` = old/new close (4.0 for a 4:1 split). No overlap (a
  since-limited provider) means no check. The tolerance is user state in `market.db` (`datafeeder adjust-tolerance show|set`,
  with history); until set, the labelled example 0.005 is used. Limit: a split exactly on a day when only one bar is stored,
  or stored bars older than a provider's window, cannot be checked or repaired. Intraday revision of the last bar is never an event.
- `quotes (symbol, ts, source, price, bid, ask, volume, prev_close)` primary key `(symbol, ts, source)`: old layout. `ts` is the
  provider's own time text (Cboe gives the exchange's local time with no zone); when the provider gives none, the
  collection time is used. `source` is the provider adapter name and decides the `quality` of a quote.
- `source_health (source, ok, detail, at, last_ok_at, consecutive_failures)`: last result per provider (one row per provider
  name); `detail` is a short cleaned summary.
- `settings`, `settings_history`: the user's choices and a row for every change (actor `user:cli`, reason).
- Plain SQLite: any tool can read it (a test reads it with a bare `sqlite3` connection). No live mount on a cloud drive.

## PostgreSQL backend, the default (built 2026-11-08, made the default 2026-11-16; `dbconfig.py`, `pgdb.py`, `pgstore.py`, `migrate.py`, `dbcmd.py`)
- **One backend per instance, never both.** PostgreSQL (with TimescaleDB where the server has it) is the default and needs a connection string; SQLite is an explicit opt-in (`db use sqlite`) and what the fast unit tests run on. A new instance (no `backend.json`, no `market.db`) without a DSN fails with a message that says how to set one, never a silent SQLite; an existing instance that has a `market.db` and no recorded choice keeps running on SQLite (shown as such in `db status`) until `db migrate --from sqlite --to postgres`. Two implementations of the same store interface (`MarketStore` for SQLite,
  `PostgresMarketStore`); no ORM. The code above the store (collector, lists, API, auth) is backend-blind: `pgdb.PgDb` gives
  psycopg the small surface the SQLite code uses (`?` placeholders, rows by name, `with db:` as one transaction).
- **Extra, not core:** `psycopg[binary]` 3 and `psycopg-pool`, pinned in `pyproject.toml` (`[postgres]`) and
  `requirements-postgres.lock`; `./install.sh` installs them by default (`--no-postgres` skips them; `--with-postgres` is accepted and ignored). The SQLite path and the unit tests import neither (a test enforces it).
- **Choosing:** `datafeeder db use sqlite|postgres` writes `<instance>/backend.json` (outside any database); with no file the default applies (see above). The environment
  variable `DATAFEEDER_DB_URL` overrides it (`postgresql://...` or `sqlite`), for tests and containers. It takes effect at the next
  daemon/API/MCP start (the daemon says so when it is running). `datafeeder db status` shows the backend, its source, host,
  port, database, user and schema, server version, TimescaleDB state and row counts; never the password.
- **Connection string:** `<home>/secrets/postgres-<instance>.dsn`, mode 600 (a looser file is refused), or `DATAFEEDER_DB_URL`.
  `db use postgres --dsn-stdin` (or `--dsn-file PATH`) reads it from stdin or a file, tests the connection first, then saves it;
  it is never in a database, the repo, a log, an error, the API, or a command line. Errors pass through `dbconfig.scrub`.
- **Schema per instance:** tables live in schema `datafeeder_<instance>` of the database, so instances do not collide.
  Same tables and columns as SQLite with Postgres types (`REAL` is `DOUBLE PRECISION`; text keys use `COLLATE "C"` so ordering and
  range reads match SQLite's bytewise comparison). Differences, all invisible to reads: `bars` and `quotes` carry one extra
  column `ts_utc` (the instant of `ts`, a date being midnight UTC) that is part of their key and never returned; it exists so
  TimescaleDB can partition them. A `ts` that is not an ISO date/time is refused on Postgres (SQLite stores any text).
  `bars_log` has an identity column `seq` that plays the role of SQLite's `rowid` (insertion order breaks ties), so `asof` reads
  give the same answers on both. If the `timescaledb` extension is installed in the database, `bars` and `quotes` become hypertables
  (chunks of 1 year and 1 month) at the next start; otherwise they are plain tables. The extension is detected, never required, and
  only `db prepare --timescaledb` (on request) creates it.
- **Tokens:** with Postgres the `tokens` and `audit` tables are in the same schema; with SQLite they stay in
  `datafeeder-auth.db`. Same code, same rules (hash only, audit without secrets).
- **Single writer:** the daemon and `collect once` take a Postgres advisory lock (per database and schema) on a dedicated
  connection; a second one exits 1 with "only one writer". The lock is released when the process ends. Settings commands at
  the CLI are not collectors and run alongside a daemon, as with SQLite. The API serves through the connection pool and calls
  only read methods (plus token audit).
- **Migration:** `datafeeder db migrate --from sqlite --to postgres` (or the reverse) is a separate, explicit copy of every
  table (prices, log, settings, lists, tokens), one transaction per target database, with a per-table row-count check before
  commit (a mismatch writes nothing). The source is only read. A target holding rows is refused unless `--replace-target`
  (which empties the target's tables first). Refused while the daemon runs.
- **Optional server steps:** `db prepare --create-database` (when the database named in the string is missing and the role may
  create it) and `--timescaledb`. No role is created; that is the DBA's job. Nothing here installs PostgreSQL.
- **Role for the DBA (`scripts/create_pg_role.sql`):** psql script, idempotent, run as a superuser: `psql -X -h HOST -U postgres -d postgres -v role=datafeeder -v dbname=datafeeder -v set_password=1 [-v skip_create_db=1] [-v with_timescaledb=1] [-v connlimit=20] -f scripts/create_pg_role.sql`.
  It creates a plain login role (no superuser, createdb, createrole, replication or bypassrls), the database if missing, and grants
  only CONNECT and CREATE on that database: the backend creates schema `datafeeder_<instance>` itself and then owns it, which covers all
  its DDL/DML and `create_hypertable`. Advisory locks need no privilege. No rights on `public`. The password is prompted by
  `\password` (hidden, sent hashed; opt-in with `set_password=1`); the script holds none and never prints one. The role cannot create the TimescaleDB
  extension (not trusted): `-v with_timescaledb=1` has the superuser do it. Then `datafeeder db use postgres --dsn-stdin`.
  Test: `tests/test_pg_role_script.py` (static lint always; a live double run with psql only with `DATAFEEDER_TEST_PG_DSN` as superuser).
- **Tests:** the shared store, auth, lists and collector suites run on both backends. Postgres tests need
  `DATAFEEDER_TEST_PG_DSN` (a local server; each test uses its own schema) and otherwise skip with that reason. Hypertable tests
  also skip unless TimescaleDB is installed in that database.

## Providers (`providers.py`)
A provider is a small class: `name`, `quality`, `timeframes`, `bars_request`, `parse_bars`, `quote_request`, `parse_quote`.
It does **no I/O**: it builds `Request`s and parses text. Adding IBKR or OpenBB later means writing such a class and
putting it in `ADAPTERS`; nothing else changes. `cboe` (stocks), `yahoo` (futures front contract), `yahoo_equity` (US stocks and ETFs, unofficial) `tiingo` (US stocks and ETFs, official API, key in `secrets/`) and `eodhd` (US stocks, ETFs and index series, official paid API, key in `secrets/`) ship.
- **cboe:** `https://cdn-api.cboe.com/api/global/delayed_quotes/{charts/historical,quotes}/SYMBOL.json`. Free, about 15
  minutes delayed, research grade, `quality: "delayed"`. The historical file reaches back to 2004 for large caps, hence the
  `backfill_days` window. Malformed rows are skipped, not trusted. A quote without a positive price is an error.
- **yahoo_equity** (`YahooEquityProvider`, US stocks and ETFs, daily bars and quotes, quality `unofficial`; added 2026-11-20 by the user's decision, because Cboe has bars for only some ETFs): the same undocumented chart endpoint
  (`query1.finance.yahoo.com/v8/finance/chart/SYMBOL?range=R&interval=1d&events=div|split`), a separate adapter so the futures `yahoo` behaviour is unchanged. Shape checked live 2026-11-20 (XLK): `meta{symbol, instrumentType, exchangeTimezoneName}`,
  `timestamp[]` (epoch seconds, the open of the New York session), `indicators.quote[0]{open,high,low,close,volume}`, `indicators.adjclose[0]`, `events{dividends,splits}`. Shipped example, off by default ("example, not a recommendation");
  allow `query1.finance.yahoo.com` to use it. **Terms caveat (same as `yahoo`): Yahoo's terms forbid automated access or collection without permission; personal research use, at the user's own risk, can break without notice.**
  - **Prices:** the plain `close` (split-adjusted, NOT dividend-adjusted), which is how Cboe bars are stored. `adjclose` is never used. Bar date = the New York date of the timestamp. A row with any null or non-finite field is skipped, then `good_bar()` applies. `since` is inclusive, like Cboe.
  - **Live session:** the bar dated today in New York before 16:30 New York is dropped (the session is not finished). The Cboe path keeps and refetches the live bar instead; this adapter does not, so the stored last bar is always a finished session (early-close days: it appears after 16:30 too).
  - **Symbols:** checked with `check_symbol`; futures-form symbols and indices (`_VIX`) are refused with a clear error; a dot becomes a dash on the wire (`BRK.B` -> `BRK-B`). A response whose `instrumentType` is not ETF or EQUITY, or whose `meta.symbol` is not the one asked, is refused (never mislabelled).
  - **Range:** chosen by the days requested: <= 5 years `5y`, <= 10 years `10y`, else (or no limit) `max`. The collector passes the days (adapter attribute `range_by_days`): first fetch = the backfill window; incremental fetch = back to the oldest stored bar (so the re-adjustment check overlaps; this is up to a few thousand rows per symbol per run); `collect backfill` = its `--days`.
  - **Quote:** `range=1d`; `price`/`ts` from `meta.regularMarketPrice`/`regularMarketTime`, `volume` from `regularMarketVolume`, `prev_close` from `previousClose` (else `chartPreviousClose`); no bid/ask. `source` is the provider's stored name.
  - **Mixing providers:** `bars` is keyed `(symbol, timeframe, ts)` with no provider, so two providers collecting one symbol write the SAME rows: the later write replaces the earlier for a date (`bars_log` keeps both versions with their `source`; `bar_sources` lists them). Collect a symbol from one provider; if Cboe bars exist for a symbol, a `yahoo_equity` run revises them (and the re-adjustment guard may rewrite the history if closes differ beyond `bars.adjust_tolerance`). `backfill` never overwrites stored bars, so it is the safe way to add older history from the other provider.
- **tiingo** (`TiingoProvider`, US stocks and ETFs, daily bars and a quote, quality `official`; added 2026-11-20): Tiingo's documented API on `api.tiingo.com` with the person's own free key. Off by default, shipped example ("example, not a recommendation"); `datafeeder domains allow api.tiingo.com` and enable it to use it. **Written from memory with no network: nothing here was run against the real API.** Unverified, encoded defensively (a response that does not match refuses with a `FeedError` and nothing is stored):
  - **Endpoints:** bars `GET /tiingo/daily/{ticker}/prices?startDate=YYYY-MM-DD&format=json` (JSON list of `{date, open, high, low, close, volume, adjOpen, adjHigh, adjLow, adjClose, adjVolume, divCash, splitFactor}`); quote `GET /iex/{ticker}` (a one-element list: `last` else `tngoLast`, `prevClose`, `timestamp`, `volume`; no bid/ask stored). The quote path is the less certain one: if it does not match, the quote step reports an error and the bars step still works (a bars-only level never touches it). Free-tier limits (from memory): about 50 requests/hour, 1000/day, 500 unique symbols/month.
  - **The key (secret):** read at every request from `<home>/secrets/tiingo.token` (the instance's home, e.g. `~/.findaemon/datafeeder/secrets/tiingo.token`), a regular file, mode 600 (a file readable by group or others is refused, like the sink token), exactly one printable line. Install it yourself, the feeder never creates it: `umask 077; mkdir -p <home>/secrets; read -rs K && printf '%s\n' "$K" > <home>/secrets/tiingo.token; unset K` (then `ls -l` must show `-rw-------`). It travels only in the `Authorization: Token <key>` header: never in the URL, a log, an error, `bars_log`, status or API output (`Request.headers` is hidden from `repr`; tested). Rotating = replace the file.
  - **Prices stored:** split-adjusted, NOT dividend-adjusted, which is how `cboe` and `yahoo_equity` bars are stored (the re-adjustment guard and `backfill` compare closes across sources). So the adapter ignores `adj*` and `divCash` and uses Tiingo's RAW `open/high/low/close/volume`: price = raw / P, volume = raw x P, where P is the product of the `splitFactor` of every strictly LATER row in the response (a 2-for-1 split has `splitFactor` 2 on its first post-split day; the rows before it are halved; a reverse split has a factor below 1). A row with unusable prices still contributes its split. A missing, non-numeric, non-finite or non-positive `splitFactor`, an unexpected date shape or a row that is not an object refuses the whole response. A later split arrives as an adjusted payload and the collector's existing re-adjustment check (`bars.adjust_tolerance`) rewrites the history and announces a `split`, same as for Cboe.
  - **Bars:** date = the `YYYY-MM-DD` of the ISO `date` (accepted: `...T00:00:00[.000]Z`, `+00:00` or a bare date; anything else refuses), no time-zone shifting; a null or non-finite field skips the row, then `good_bar()`; `since` is inclusive; the bar dated today in New York before 16:30 is dropped (as `yahoo_equity`).
  - **Window:** the adapter has `range_by_days`: the collector passes the days; `startDate` = today minus those days; no days = `startDate=1970-01-01` (the full history; Tiingo's own default window is not trusted). Incremental runs read only the last 14 days before the last stored bar plus the collector's 7-day margin, and make ONE full-history refetch only if the overlap shows a re-adjustment such as a split (see the bandwidth bullet).
  - **Bandwidth budget and incremental window:** the free plan allows 1 GB of bandwidth a month; a row is about 256 bytes and an old ETF has about 7000 rows (~1.8 MB per full read), so re-reading the whole history of 25 ETFs on every incremental run would use ~1.2 GB a month. The adapter therefore has `incremental_window_days = 14` (an optional provider attribute; Cboe, Yahoo and any provider without it behave as before, reading back to the oldest stored bar). For a symbol that already has bars, the collector requests `startDate` = last stored bar minus 14 days minus the 7-day margin (about 3 weeks, a few KB), and the re-adjustment check runs on those overlapping dates only. If the overlap shows a re-adjustment (closes differ by more than `bars.adjust_tolerance`), the collector makes ONE full-history refetch for that symbol (the request a first fetch makes), rewrites the history and records the adjustment event exactly as before; never more than one refetch per symbol per run. If that refetch fails the error is reported for the symbol and the stored data is untouched. A split older than the window that the window cannot see is caught at the next run only if the overlap differs; `backfill` or a manual full read remains the check for that.
  - **Symbols:** `check_symbol`; futures forms and indices (`_VIX`) are refused with a clear error; `BRK.B` is sent as `BRK-B` (unverified). The quote's `ticker`, if present, must match the one asked.
  - **Rate limit:** the shared `HttpFetcher` honours `fetch.min_interval` per host. Suggested example value for the free tier: `datafeeder min-interval set 75` (50 requests/hour is one every 72 s; the value applies to every host, so Cboe and Yahoo calls slow down too). The 1000/day and 500 symbols/month limits are the person's to watch. An HTTP 429 from Tiingo is raised at once as `...: HTTP 429, rate limit reached; not retried` (the adapter's requests set `retry_rate_limit=False`; other providers keep the retry with backoff); that symbol fails for the run and the others continue (each remaining request also hits 429 until the quota resets).
  - **Mixing providers per symbol:** possible and silent: `bars` has no provider in its key, so `tiingo`, `cboe` and `yahoo_equity` bars for one symbol land in the same rows and the later write replaces the earlier date (`bars_log` keeps every version with its `source`; `bar_sources` lists them; tested). Rule kept: **one provider per symbol.** Use `backfill` (never overwrites) to add older history from another provider. Closes of two providers can differ slightly for the same day, and a difference above `bars.adjust_tolerance` is read as a re-adjustment.
  - **Quality:** `official` (a documented API with a key, not an exchange licence): ranked like `n/a` when an answer mixes sources, so it never hides `delayed` or `unofficial`. The free IEX quote is not a consolidated real-time price; treat it as research grade.
- **Provider attributes and fetcher notes (2026-11-20 review):** `quotes = False` on a provider (eodhd) makes the collector skip the quote step (not a failure; the default is True). A split dated after today in New York is ignored by eodhd (future-dated). `HttpFetcher` caps a response at `MAX_BYTES` (5 MB) unless the `Request` sets `max_bytes`; Tiingo and EODHD full-history requests use `LARGE_BYTES` (16 MB, a stock with ~15,000 rows is ~4 MB). A 401/402/403 on a request that carries a key (query secret or header) adds `(plan or key refused)`, never the key. `fetch.py` sets the `httpx` and `httpcore` loggers to WARNING process-wide, so no INFO request line (with the EODHD `api_token`) reaches a log. Providers hold per-request state (`_asked` in the futures `yahoo` adapter, `_index` in eodhd, set by `bars_request` and read by `parse_bars`), so the crawler and collector must stay single-threaded.
- **eodhd** (`EodhdProvider`, US stocks, ETFs and index series, daily BARS ONLY, quality `official`; added 2026-11-20): EODHD's documented paid API on `eodhd.com` with the person's own key (plan: 100,000 calls/day, 1,000/min, 1 call per eod or splits request). Off by default, shipped example ("example, not a recommendation"); `datafeeder domains allow eodhd.com` and enable it to use it. Shapes were probed live 2026-11-20 with the user's key; this repo's tests are recorded-shape fixtures with no network, and the adapter has not run against the real API from here.
  - **Endpoints:** bars `GET https://eodhd.com/api/eod/{CODE}?api_token=KEY&fmt=json&from=YYYY-MM-DD` (JSON list of `{date 'YYYY-MM-DD', open, high, low, close, adjusted_close, volume}`; `close`/OHLC are RAW, e.g. NVDA 2024-06-07 close 1208.88 and 2024-06-10 close 121.79 after the 10:1 split); splits `GET /api/splits/{CODE}?api_token=KEY&fmt=json&from=...` (`[{"date":"2024-06-10","split":"10.000000/1.000000"}]`, new/old). One request from `from=1990-01-01` returns the whole history (XLK 7021 rows from 1998-12-22, VIX from 1990-01-02; no pagination seen).
  - **Prices stored:** split-adjusted, NOT dividend-adjusted (like `cboe`, `yahoo_equity`, `tiingo`). `adjusted_close` (split AND dividend adjusted) is never used. The adapter divides prices of rows dated BEFORE a split by the product of the later splits' new/old (volume multiplied), so reverse splits (`1.000000/8.000000`) work; a malformed split string, row or date refuses the whole response (nothing stored). A stock answer without its splits part is refused.
  - **Symbols:** `AAPL` -> `AAPL.US`, `BRK.B` -> `BRK-B.US` (unverified). Index symbols `_X` (`_VIX`, `_GSPC`, `_NDX`) -> `X.INDX`: no splits call, volume 0 for VIX is kept. Futures forms are refused with "stocks, ETFs and indices only".
  - **The key (secret) is in the URL:** EODHD authenticates with the `api_token` query parameter only. It is read at every request from `<home>/secrets/eodhd.token` (same checks as the Tiingo file: regular file, mode 600, one printable token on one line; install it yourself, `umask 077; mkdir -p <home>/secrets; read -rs K && printf '%s\n' "$K" > <home>/secrets/eodhd.token; unset K`). It travels as `Request.secret_params`: not part of the request's `repr`, added only when the request is sent; errors name the URL without its query; `fetch.py` raises the `httpx`/`httpcore` log levels to WARNING because httpx logs request URLs at INFO. Tested: never in an error, log, report or `bars_log`.
  - **Two calls per stock:** the eod call and the splits call are bundled by the fetcher (`Request.companions`/`bundle_as`; the adapter's `parse_bars` reads `{"eod": ..., "splits": ...}`). Indices make one call.
  - **Window:** `incremental_window_days = 14` like Tiingo: an incremental run fetches only the last 14 days (+7 margin) and the splits since that start; a split in the overlap shows as a re-adjustment and triggers ONE full refetch (`from=1990-01-01`; a failure leaves stored data intact and is reported). The first fetch uses the backfill window (days), or `from=1990-01-01` when none.
  - **Live bar:** EODHD's index series includes today's in-progress row (VIX before the close). A bar dated today in New York before 16:30 NY is dropped (as `yahoo_equity`, `tiingo`).
  - **Errors:** HTTP 429 is a clear error with no retry (no retry storm); HTTP 401/402/403 read `...: HTTP 403 (plan or key refused)`. `datafeeder min-interval` applies per host to each call (a stock is two calls); at the plan's 1,000/min a small interval is enough.
  - **Not in this adapter:** quotes (`/real-time`, delayed 15-20 min; shape not verified: `quote_request` raises a clear `FeedError`), intraday, news (`/news`, `/sentiments`: 5 calls per request) and fundamentals.
  - **One provider per symbol:** `bars` has no provider in its key; mixing `eodhd` with `cboe`, `yahoo_equity` or `tiingo` on one symbol shares rows (see the Tiingo note). Use `backfill` to add older history from another provider.
  - **License (user's plan):** personal, non-commercial use; storing is allowed; redistribution or display to others is not. Quality `official` as for `tiingo`.
- **yahoo** (`YahooFrontProvider`, futures only, quality `unofficial`): Yahoo's undocumented chart endpoint on `query1.finance.yahoo.com`; no new dependency (no yfinance library).
  Serves the **front contract only**. Added by the user's explicit decision 2026-11-09, with this caveat: Yahoo's terms (legal.yahoo.com) forbid automated access or collection without permission, so it is for personal
  research at the user's own risk and can break without notice. Nothing is enabled by default; it is a shipped example, "example, not a recommendation". Allow `query1.finance.yahoo.com` to use it.
  Roots verified live 2026-11-08: ES NQ YM NIY NKD MES MNQ MYM (US CME/CBOT, plus Nikkei 225 via CME NIY/NKD). EMD and IPC return only 1 daily bar (not supported). No Korea/KOSPI, Europe, Hong Kong,
  India, Australia, Taiwan, Canada or Brazil index futures exist on Yahoo (about 60 tickers probed, all 404); spot indexes such as ^KS11 and ^N225 exist but are not futures and are not served.
  Yahoo names the front month only in `meta.shortName` ("Dec 26" / "Dec-2026"); its roll is silent. The adapter raises FeedError "front contract mismatch" unless the requested contract equals Yahoo's front, and also when the name has no month.
  So use `contracts = 1`, and set roll days to match Yahoo's roll, or the front contract fails loudly each cycle (it never mislabels). Bars use `range=5d` only, because Yahoo's history is a continuous series stitched across contracts:
  bars within about 5 sessions after a Yahoo roll may carry the previous contract's prices (known limitation). Bar dates are the exchange-local (New York) date Yahoo stamps; the last bar is the live session.
  Quotes: price, volume, prev_close; bid and ask null; `ts` is UTC.
- **Host:** the trading system used `cdn.cboe.com` and followed redirects. On 2026-11-04 that host answers 307 and points to
  `cdn-api.cboe.com`, so the adapter uses the new host directly and the user allows `cdn-api.cboe.com`. Redirects are
  deliberately not followed (they would bypass the allow-list); a 3xx error names the redirect target host.

## One-time ticker lookup (2026-11-20; `lookup.py`, `datafeeder lookup`)
`datafeeder lookup SYMBOL [--days N] [--provider NAME]` is ONE explicit retrieval of the current quote and the history, written to the
database. It is not a subscription: the symbol joins no list or level, the legacy watchlist is untouched, the scheduler and
`collect once` never pick it up, and no event-sink fact is queued. Default history = everything the provider returns, `--days N`
narrows it; default provider `eodhd` (any adapter name; the provider need not be enabled; the stored domain allow-list still applies).
- **Quote:** `EodhdProvider.lookup_quote_request` (`GET /api/real-time/{CODE}`, flag `supports_lookup_quote`; the scheduled path keeps
  `quotes = False`). DELAYED (US stocks about 15 minutes): stored with source `eodhd`, reported as delayed everywhere, never execution
  grade. Strict parser: finite price above 0, integer epoch timestamp, the answer must name the asked code; an index has no volume
  (stored NULL). Malformed = refused, nothing stored. Shape probed live by the user 2026-11-20; this repo never ran it.
- **Bars:** the collector's own incremental path (`collector._bars`), so a same-provider re-lookup is idempotent and a split in the
  overlap triggers the usual re-adjustment rewrite. Bars are keyed without a provider, so the lookup refuses to write bars (quote only,
  reason reported) when another provider already holds bars for the symbol, or it is an active list member or on the legacy watchlist.
- **Table `adhoc_symbols`** (both backends, in `db migrate`): symbol, provider, first/last_lookup_at, lookups, bars_first/last, requests,
  `owns_bars` (1 only when the lookup created the bars; sticky). `GET /v1/lookup` and the MCP tool `list_lookups` list them with
  `last_bar`, `looked_up_at`, live `maintained`. There is NO REST/MCP way to start a lookup (the API stays read-only).
- **Purge:** `datafeeder lookup purge SYMBOL... [--dry-run|--yes]` (flags after the symbols): without `--yes` it only prints the counts (`--dry-run` is only for `lookup purge`; passing `--dry-run` to `datafeeder lookup SYMBOL` is refused with exit code 2 without fetching or writing anything; `lookup list` only reads, so it accepts the flag and lists as usual).
  Deletes only for symbols in `adhoc_symbols` and not maintained by a list or the watchlist; bars, `bars_log` and adjustment events only
  when `owns_bars`; quotes only of the lookup's provider; one `lists_history` row per symbol (subject `lookup:SYMBOL`). `lookup list`
  shows the ad-hoc symbols. `list` and `purge` are verbs only in lowercase as the first word.
- 401/402/403 give the existing "plan or key refused" text plus a hint that the subscription may have lapsed; the token is never in output.

## Earnings calendar (2026-11-21; `earnings.py`, `datafeeder earnings`)
Next and past earnings report dates per stock, so a reader can tell whether a swing trade's holding window crosses a report (gap risk).
Mechanism only: the person chooses the symbols and the window every time; there is **no default window and no schedule** (the daemon
never collects earnings).
- **CLI:** `datafeeder earnings collect (SYMBOL... | --list NAME | --all) (--from D --to D | --days-back M --days-ahead N) [--provider NAME] [--json]`
  (exactly one complete pair; `--days-*` count from today in the market clock's time zone; takes the writer lock like `collect`),
  `datafeeder earnings show SYMBOL [--from D] [--to D]` (stored rows plus the next report date; read-only), and
  `datafeeder earnings calendar (--from D --to D | --days-back M --days-ahead N) [--limit N] [--json]` (all stored rows in the window).
  `--list` uses the list's active members; `--all` collects the full calendar across all symbols from `alphavantage` (default for `--all`, 3-month forward CSV in one call, key in `<home>/secrets/alphavantage.token`, domain `www.alphavantage.co`) or `nasdaq` (day-by-day JSON with `market_cap` and `num_estimates`, free/unofficial, domain `api.nasdaq.com`).
  **Main source and enrichment (2026-11-27):** `nasdaq` is marked `calendar_enrich_only`: where another provider holds the report (same date, else the same
  `period_end`), it writes only `market_cap`, `num_estimates` and missing fields; that row keeps its date, provider, estimate and timing. Where no other provider has the
  report, its row is stored; it moves or deletes only its own rows. When the main source later stores another date for the same period, the old row is logged as
  `moved` and its `market_cap` and `num_estimates` pass to the new row. Null never replaces a stored value.
  **Before the first collection** allow both hosts (`datafeeder domains allow www.alphavantage.co`, `datafeeder domains allow api.nasdaq.com`) and save the
  Alpha Vantage key. Response shapes checked on 2026-11-27 with one public sample each (Alpha Vantage `demo` key: timings are `pre-market`, `post-market` or empty;
  Nasdaq answers `rows: null` on a closed day); never run through these adapters against the real service with the person's key.
  Default provider for per-symbol collection is `eodhd`; the provider need not be enabled, but its token file, the domain allow-list and `min-interval` apply as for bars. Exit 1 when any symbol or
  batch failed (the others are still stored), 2 for a usage error.
- **Provider:** `EodhdProvider.earnings_request` = `GET https://eodhd.com/api/calendar/earnings?api_token=…&fmt=json&symbols=A.US,B.US&from=&to=`
  (token in `secret_params`, never logged; 429 not retried), up to `earnings.BATCH` (50) symbols per request. Symbols map like bars
  (`BRK.B` and `BRK-B` -> `BRK-B.US`, both get the rows); an index (`_VIX`) or a futures symbol is refused per symbol.
  **UNVERIFIED:** the answer shape below is EODHD's documented one; this repo never called the real endpoint. The parser is tolerant:
  `{"type": "Earnings", ..., "earnings": [{code, report_date, date (fiscal period end), before_after_market, currency, actual,
  estimate, difference, percent}]}` or a bare list; an entry with no valid `report_date`, a code not asked for or not an object is
  skipped (counted); an odd `date`, number or currency becomes null; timing `AfterMarket`/`BeforeMarket` (also `amc`/`bmo`, spaces
  and case ignored) maps to `after_market`/`before_market`, anything else to `unknown`. A non-JSON answer or one without a list is
  refused (nothing stored). Check against the real account: run `earnings collect AAPL --days-back 120 --days-ahead 120` and compare
  `earnings show AAPL` with EODHD's site.
- **Tables (both backends, in `db migrate`):** `earnings` (current view, key `symbol, report_date`: period_end, timing, currency,
  estimate, actual, market_cap, num_estimates, provider, fetched_at, unconfirmed_since, moved_to) and the append-only `earnings_log` (same columns plus `event`), following the
  bars/bars_log pattern: a re-fetch updates the row (estimates and actuals are revised) and logs a version only when a value changed
  (`new`, `revised`); an unchanged re-fetch only refreshes `fetched_at`. A stored row with the same `period_end` but another
  `report_date` (the company moved the date) is removed from `earnings` and logged as `moved`, unless that row already has an
  `actual` (that report happened; a second report of the same period is never dropped). Rows the provider returns outside
  `from..to` (used only to detect moves, see Confirmation) are not stored (counted as skipped; EODHD documents that `symbols` filters the date window, unverified here).
- **Confirmation (2026-11-30):** a report that moved beyond the collected window, or was cancelled, stays stored at its old date; it is
  **marked** (`unconfirmed_since`, and `moved_to` when known), never deleted for that, and readers see `confirmed: false`. `fetched_at` is not
  the signal (an enrichment restamps another source's row only when it changes something). Rules:
  only rows later than the market's today with no `actual`; only after a `--all` collection, and only the source that owns a row's date marks it as
  gone, on days its answer covered. A failed or empty answer marks nothing (for `nasdaq`, per day: a failed or empty day marks nothing on it); an
  answer listing fewer than 75% of the reports stored for those days (the stored ones it still lists, not its row count), when 20 or more are
  stored, is taken as cut short: none of them is marked as gone and the report says `confirmation_skipped` (it stays skipped while answers stay that
  short). For `nasdaq` each day with 20 or more stored is judged on its own first, then the days left together. A report the answer places outside
  the stored window under the same `period_end` is marked `moved_to` (also in a per-symbol collection, and even in a short answer). The source that
  owns the date listing it again confirms it. A second source listing the very same date confirms a row the main source left out, never one marked
  `moved_to` (nor does `nasdaq` revive its own row once so marked). When the main source left a report out and the second source lists that period
  only on another date, the row shows that date as `moved_to`. A per-symbol collection does
  not mark absent reports, and rows of a provider that is no longer collected are never marked. The report counts `unconfirmed` (newly marked).
  Readers keep showing a marked date, labelled: items carry `confirmed` and `moved_to`; `/v1/earnings` and `earnings show` also say whether
  the next report is confirmed and the new date when known (`next_report_confirmed`, `next_report_moved_to`).
- **Read:** `GET /v1/earnings?symbol=&from=&to=` (one symbol; MCP tool `get_earnings`) and `GET /v1/earnings/calendar?from=&to=[&limit=]` (all symbols in a date range, up to 93 days; read scope; see `docs/datafeeder_api.md`).

## Fetching (`fetch.py`)
`HttpFetcher`: GET only, **domain allow-list** (exact host match, case-insensitive, nothing allowed by default; refused before
any request with a message saying how to allow it), User-Agent with the user's contact, retries with backoff 1s/2s/4s and
`Retry-After` (capped at 30s) on 429/502/503/504 and timeouts, 5 MB size cap, no redirect following. Error text carries the
URL but never the query string. The symbol check (`^[A-Z][A-Z0-9.-]{0,9}$`) runs before a symbol enters a URL.

## Collection (`collector.py`) and scheduling (`crawler.py`)
- Per provider run, per symbol: bars, then a quote. First run: from `today - backfill_days` (or everything). Later runs:
  from the **last stored bar's date inclusive**, so a bar captured mid-session is fetched again and revised by the final
  numbers. (The old code fetched strictly after the last bar and never revised it; this is a deliberate change.) Older
  bars are never rewritten. The report counts new bars, revised bars and quotes.
- **Backward backfill (2026-11-18; `collector.backfill`, `MarketStore.prepend_bars`, `datafeeder collect backfill [--days N] [--provider NAME] SYMBOL...`).**
  A symbol is backfilled only on its first run, so a symbol first collected with a short window keeps it. `collect backfill`
  extends history BACKWARDS for symbols that already have bars: it fetches the provider's history and inserts only bars with
  `ts` strictly older than the earliest stored bar. It never revises, overwrites or deletes a stored bar and never fetches or
  writes quotes. New bars go to `bars_log` with `ingest_time` = now (they were not known earlier, so an as-of read before the
  run does not see them) and `source` = the provider (quality as the provider states). No event is queued for the sink
  (backfilled history is not news). `--days N` limits how far back from today (default: all the provider returns).
  **Refused per symbol, nothing written:** no stored bars (use `collect once`); the payload does not overlap the stored bars
  (nothing to verify against); or ANY overlapping close differs from the stored one by more than `bars.adjust_tolerance` (the
  provider re-adjusted, e.g. a split: reviewing it is the user's call, the command never rewrites). The provider is the
  single enabled one or `--provider NAME`; the domain allow-list and `fetch.min_interval` apply; exit 1 when any symbol failed
  or was refused, 2 on a usage error. Works on both backends (shared tests).
- One failing symbol, or one failing step of a symbol, never stops the run; errors are listed in the report. Unexpected
  exception types are isolated too.
- The scheduler lives in the daemon. Each tick (1 s) re-reads providers, watchlist, domains and contact from `market.db`, so
  a CLI change applies without a restart. A provider runs when due (`interval_s`, plus up to 10% jitter). If **every** symbol
  failed, the next run backs off exponentially (x2 per consecutive total failure, capped at 24 h); a partial failure keeps
  the schedule. The result is written to `source_health`. An empty watchlist is a successful no-op that says so.

## Market clock (decision 2026-11-16; `market.py`, `datafeeder market ...`)
- **Phases** (a pure function `phase_at(now, clock, holidays)`, zone via `zoneinfo`, so DST is followed; an operator in Mexico City, UTC-6 all year, never has fixed local hours): `standard` from (open - lead) until close, the level's own interval applies;
  `afterhours` from close until the after-hours end, one run per after-hours interval (after-day prices); `paused` otherwise (overnight, weekends, full holidays), nothing runs and nothing is marked FAILING. Early-close days use their own close.
- **Stored settings (user state, `settings` table; the numbers are labelled "example, not a recommendation" seeds used only until stored):** `market.tz` (America/New_York), `market.open` (09:30), `market.close` (16:00), `market.lead_minutes` (60, so standard speed resumes 08:30 New York), `market.afterhours_interval_s` (3600), `market.afterhours_end` (20:00), and `market.holidays` (a list of `{day, kind closed|early, close, name}`; until stored, the shipped NYSE 2026-2027 example list applies, and the first `holidays add|rm` copies it into the stored list; `holidays reset` drops it). A setting is a JSON row, so it works on both backends with history; a holiday list as a setting rather than a table was chosen to avoid a schema change.
- **What follows it:** quote levels (`kind quotes`) and the legacy watchlist providers (which fetch bars and a quote together). Bars levels and futures keep their own schedules. On a phase change the gated sources become due at once (the first run at the lead time, the first after-hours run right after the close). `collect once` ignores the phase. A broken market setting fails open (collection continues) and shows as a failing `market:clock` health row.
- **CLI:** `market show`, `market set [--tz] [--open] [--close] [--lead-minutes] [--afterhours-interval] [--afterhours-end]`, `market holidays list|examples|add DATE --kind closed|early [--close HH:MM] [--name T]|rm DATE|reset`. `status` shows the current phase and the next change.
- **Example holiday list** (NYSE, checked by tests against the observed-date rules and the Easter computation, not against nyse.com; verify before relying on it): closed 2026-01-01, 01-19, 02-16, 04-03, 05-25, 06-19, 07-03, 09-07, 11-26, 12-25 and 2027-01-01, 01-18, 02-15, 03-26, 05-31, 06-18, 07-05, 09-06, 11-25, 12-24; 13:00 early closes 2026-11-27, 2026-12-24, 2027-11-26.

## Ticker lists and levels (decision 2026-11-05; `lists.py`)
- **Lists** are named sets of symbols (`favorites`, `portfolios`, `semis`, ...); one symbol can be in several. **Levels** are data
  granularities: `(provider, kind bars|quotes, timeframe, interval_s, max_symbols)`. Each list is assigned to at most one level
  (or none: then it is not collected). All of it is user state in `market.db` (tables `levels`, `lists`, `list_members`,
  `lists_history`, every change an audit row), managed **only at the CLI** (`lists ...`, `levels ...`); REST and MCP only read
  (`/v1/lists`, `/v1/lists/{name}`, `/v1/levels`).
- **Dedupe rule:** per level, the symbols collected are the union of the active members of all lists on that level, each fetched
  once per cycle. A symbol in lists of *different* levels is collected at each of them, because the levels differ in data kind or
  rate (daily bars at `scan`, delayed quotes at `hot`); that is by design, not a duplicate. Two levels with the same provider
  and kind would fetch the same data twice; avoid that by putting the symbol on one of them.
- **Cap:** `max_symbols` of a level is checked on `lists add`, `lists set-level` and `levels set --max-symbols`, counting the
  union (a symbol shared by two lists counts once). A refused change applies nothing.
- **Seed lists (2026-11-20):** `lists seed NAME [--provider P] [--days N] [--no-backfill]` installs a shipped example list
  (`lists.EXAMPLE_LISTS`; today `etfs_reference`: 34 reference ETFs, labelled "example, not a recommendation", no level, so nothing
  is collected on a schedule). It is idempotent: an existing list is left as the user has it. Then, unless `--no-backfill`, it
  fetches daily bars for each active member (no stored bars: `collect` bars only, no quotes; stored: backward `backfill`) and
  prints `no bars for N: SYM ...` for every symbol the provider returned nothing for; exit 1 if any, or any error. Fetching
  needs one enabled provider (`--provider` if several; with `--no-backfill` nothing is fetched and a given `--provider` is ignored, with a one-line note; the fetching form takes the Postgres single-writer lock like `collect`, so it refuses while the daemon runs; `yahoo_equity` covers ETFs Cboe lacks, with the terms caveat above, and reads by `--days`: no `--days` asks Yahoo for `range=max`). Source of the set: trading's `design_docs/screener_explorer.md` 7.
- **Removal keeps history:** `lists remove` sets `removed_at` (row kept); `lists rm` soft-removes all members and drops the list;
  `lists rename` moves the history with the list. Stored bars and quotes are never deleted by any of these.
- **Scheduling:** each level runs on its own `interval_s` (jitter and backoff as for providers), with its provider's adapter
  and backfill window, fetching one kind: a `bars` level fetches bars (with `bars_log` and split detection), a `quotes` level
  fetches quotes. A level collects only when it has its own interval, its provider is stored **and enabled** (the provider's
  `enabled` flag is the master switch; `providers enable NAME` needs no `--interval`, which applies to the legacy watchlist only) and it has symbols.
  **De-duplication with the legacy list:** the legacy watchlist skips, per provider, any symbol that is a member of a list on a collecting level of that provider, for the kind that level collects (`1d` bars level: legacy bars; quotes level: legacy quotes); the other kind is still collected. `collect once SYMBOL...` fetches what you name. `levels list` and `/v1/levels` WARN (never refuse) when two collecting levels share provider, kind and symbols: fetched twice. Health is
  recorded under the source name `level:NAME`. `collect once` runs the watchlist and every collecting level; `--level NAME` runs one.
- **Examples:** `levels examples` shows `scan` (bars), `frequent` and `hot` (quotes, cap 100, a later provider may be TWS/IBKR),
  labelled "example, not a recommendation", with no interval; `levels adopt NAME` copies one. Nothing is enabled by default.
- **Legacy flat watchlist:** kept as it was (setting `watchlist`, `watch ...`, collected by each enabled provider on its own
  interval, bars and quote), so existing homes and the 5-symbol live setup are unchanged. It appears in lists as the read-only
  reserved list `default`. `lists adopt-watch NAME` moves it into a real list when the user is ready. There is no automatic copy,
  so there is a single source of truth and nothing is fetched twice by accident.

## Equity-index futures (decision 2026-11-08; `futures.py`)
Purpose: the overnight moves of ES and NQ (YM addable) hint at the next US stock open. datafeeder only stores the raw numbers; the analyst computes any change.
- **Index symbols (2026-11-18).** Cboe indices are written `_` + 1-6 uppercase letters (`_VIX`), the path Cboe's CDN serves (the plain `VIX` answers 403); one rule (`fetch.SYMBOL_RE`) covers CLI, lists, collector, REST and MCP. The `cboe` adapter fetches them like any symbol: bars have volume 0 (kept), the quote has bid/ask 0.0 (stored as none), data is `delayed`. `USTECH` and `NDX` are not on Cboe (403); no mapping is invented. Example: `datafeeder lists add indices _VIX`.
- **Symbols.** `ES:FUT:2026-12` is a raw contract; `ES:FUT:front` is an alias resolved ON READ and never stored or collected. Stock symbols and `check_symbol` are unchanged;
  futures symbols cannot go in `watch` or `lists` (the collector accepts a contract, refuses the alias). The alias is the current front contract's own bars, not a continuous or back-adjusted series.
- **Storage.** Raw contracts in the existing `bars` and `quotes` tables (symbol is plain text): no schema change, so both backends and `db migrate` work as is. Instruments, roll days and the schedule
  are settings (`futures.instruments`, `futures.roll_days`, `futures.schedule`; every change a `settings_history` row), CLI only (`datafeeder futures ...`), read-only through `GET /v1/futures` and the
  `list_futures` tool.
- **Specs are data.** Root, month cycle, multiplier, expiry rule (`third_friday`, `second_friday`, the mechanism list `EXPIRY_RULES`), how many upcoming contracts to collect, time zone (decides "today" for expiry and roll) and a
  session text. `futures examples` ships ES, NQ, YM, MES, MNQ, MYM (`third_friday`) and NIY, NKD (`second_friday`; multipliers 500 yen / 5 USD, from memory) on the quarterly Mar/Jun/Sep/Dec cycle, "example, not a recommendation"; check all against CME. Any root can be added.
- **Roll rule.** The next contract is front once `today >= expiry - roll_days`. `roll_days` is a CLI setting with no default; unset gives 409 `front_unresolved` with a message telling the person what to run.
- **Schedule (changed 2026-11-16: no overnight polling).** `futures schedule set --provider NAME [--tz ZONE] [--at HH:MM[=days]]...`: one fetch (quotes and daily bars together) at each local time, once per local date on that time's weekdays, in the stated IANA zone (DST-aware). With no `--at` and no `--tz` the labelled example seed is stored: 18:15 Sun-Thu (after the Globex evening open) and 08:00 Mon-Fri (pre-open), America/New_York; both are editable by running the command again. A slot whose time has passed runs once even late (daemon restart); a failed run retries after 5 minutes, at most 3 tries per slot. `collect once` ignores the times. Health row: `futures:fetch`. A schedule saved in the old window format (`interval_s`, `start`, `end`, `bars_at`) reads as the example times (`migrated: true`) until set again; the old `futures:quotes` / `futures:bars` health rows are no longer written and the daemon deletes them on start. Contracts collected: the next `contracts` of each instrument whose expiry is today or later.
- **RTY and M2K are not supported** (removed 2026-11-16): the Yahoo adapter cannot name its front month. It is out of the shipped examples and the adapter's roots. An install that adopted it removes it with `datafeeder futures rm RTY` or `datafeeder futures rm M2K` (stored bars and quotes are kept).
- **Provider and quality.** Adapters that set `futures = True` can serve contracts (`ES:FUT:2026-12` is translated by the adapter; `futures.month_code` helps). Quality is stated honestly: `unofficial` (new value: free
  source with no licence or guarantee) or `delayed`; never real time or execution grade. A mixed answer reports the worst; futures bars take the quality of the provider in `bars_log`.
- **Provider investigation (2026-11-08, gentle one-off checks with curl; nothing enabled).**
  - Yahoo chart endpoint (`query1.finance.yahoo.com/v8/finance/chart/ES=F`, `ESZ26.CME`, `NQZ26.CME`): HTTP 200 with daily OHLCV and `regularMarketPrice`/`regularMarketTime`. Undocumented, no official API; Yahoo's terms limit
    automated access and the yfinance project says personal use only ([Yahoo terms](https://legal.yahoo.com/xw/en/yahoo/terms/otos/index.html)); the daily close is not guaranteed to be the official settlement; overnight bars could not be tested
    (market closed at the time; a `1d`/`5m` request returned no timestamps). Not adopted at the time; since added as the `yahoo` adapter (see Providers).
  - Stooq (`stooq.com/q/d/l/?s=es.f&i=d`): answers with a JavaScript proof-of-work page; unusable by a plain HTTP client.
  - CME Group's own delayed-quotes JSON: the first request was answered "IP blocked, scraping prohibited by the Data Terms of Use"; CME forbids automated access. Not usable. Do not retry it.
  - Conclusion (2026-11-08): no free source is acceptable. Yahoo was rejected for its terms. **Update 2026-11-09: the unofficial `yahoo` front-only adapter was added by the user's explicit decision, with the terms caveat above.** Nothing is enabled by default and
    no futures host is in the example allow-list. Tests use a fake adapter and canned Yahoo text. IBKR or a licensed feed remains the intended provider (the interface is ready).
- **Not done.** Exchange holidays and half days are not modelled (the window runs on the weekdays given); no continuous or roll-adjusted series; a provider's daily bar may not be the official settlement; the time zone
  lookup needs the system tz database (`zoneinfo`; no `tzdata` dependency was added); expiry is by rule, not a calendar of listed contracts; only the `third_friday` and `second_friday` rules exist (`second_friday` is an approximation: CME's last trading day is the business day before; holidays not modelled; check against CME); no retention policy for overnight quotes.

## Event sink (publisher side; decision 2026-11-09, built 2026-11-10; `sink.py`, `store.py`, `daemon.py`)
DataFeeder can tell one local receiver "something new happened". The core is generic: it knows a URL and a token file, not
what listens (EventHub is the intended receiver, but nothing here names or imports it; a test enforces that).
- **Settings, CLI only, default OFF:** `datafeeder sink set --url U --token-file P`, `sink off [--discard]`, `sink status`, `sink test`.
  Stored as settings `sink.url` and `sink.token_file` (history rows as every setting; the path is stored, the token never is).
  The URL must be plain `http`, a loopback host (`127.0.0.0/8`, `::1`, `localhost`), with an explicit port, no user info/query/fragment;
  it is the base (`http://127.0.0.1:8704/v1`), re-validated before every request. The token file must be a regular file, mode 600,
  one printable line; it is read for each request and never stored, printed, logged or put in an error, argv or API output.
  `sink test` does one `GET <url>/health` without the token and sends no event. `setup.sh` is untouched: it adopts no default.
- **Facts** (source name `datafeeder`, bound to the token by the receiver; keys exactly as EventHub's seed registry):
  `bar` (subject symbol, ref `TIMEFRAME:TS`, payload `ts`, `timeframe`) for each bar first logged (revisions and unchanged refetches announce nothing; the very first backfill of a symbol announces only its newest bar, not the history);
  `split` (subject symbol, ref `TIMEFRAME:detected_at`, payload `effective`, `ratio_from`, `ratio_to`) when the collector re-adjusts a history: `effective` is the UTC day the re-adjustment was DETECTED here, not the exchange date (unknown to this feeder), and the ratio is the measured old/new close written `1:x` or `x:1`, not rounded to a nice split;
  `source_stale` (subject and payload `provider`, ref the onset time, payload `last_ok`, empty when it never worked) once per transition from working to failing, not per failure; provider detail text never leaves. Strings are capped at 512 characters; no outside text.
- **Outbox** (tables `outbox`, `sink_state`; both backends; included in `db migrate`): facts are inserted in the same transaction as the bar, split or health row, so a fact is never lost and never invented, and only while the sink is on. Unique on `(kind, subject, ref)`.
  Cap 10,000 rows: beyond it the NEWEST facts are dropped (older ones are kept, ingestion is unaffected) and counted in `dropped_full`, shown by `sink status` and `datafeeder status`. A fact the receiver could never take (a subject it would refuse) is counted in `rejected`.
- **Drain** (a daemon thread, re-reading the settings each cycle so the CLI takes effect without a restart): posts the oldest rows, at most 100 per request, `{"events": [...]}` with the bearer token; deletes them after a 200 (the receiver dedupes on `(source, kind, ref, subject)`, so a retry is safe). Network error, timeout (5 s), 5xx, 401, 429: keep everything, back off 1 s doubling to 300 s, one log line per outage. 400/413/422 refuses the whole batch on the EventHub side, so the batch is bisected down to the offending fact, which is deleted and counted in `rejected`. 403 (like 401) is a token/scope problem, not a bad fact: the rows are kept and retried with backoff. **Bar facts are queued only when the bar is final** (its session closed on the user's market clock; early closes honoured) and carry `event_time` = that close, not midnight of the date; a bar stored mid-session queues nothing until a version is seen after the close, so a replay by `event_time` cannot look ahead. The store lock is never held during network I/O.
- **Not done:** no recovery event, no per-kind switch, no per-fact age limit in the outbox, the outbox is not exposed on the REST API or MCP.
- **Tests:** `tests/test_sink.py` (fake loopback receiver; store tests run on both backends; one end-to-end run against the real EventHub daemon when its binary exists at the sibling path). Mutation checks run by hand, each caught: token appended to an error text, host check removed, store lock held during the POST, commit inside the queue step (breaks the shared transaction), a stale fact on every failure.

## REST API, tokens, MCP
See `datafeeder_api.md` and `mcp.md`. Same machinery as NewsFeeder: stdlib HTTP server on loopback, `Bearer df_<id>_<secret>`
tokens (only the SHA-256 of the secret is stored, file mode 600, max 90 days, rotation with grace, audit table), per-token rate
limit 120/min, failed-attempt lockout per address (10/min), no exception text to clients, request logging off, bind beyond
loopback refused without TLS. One scope, `read` (prices are numbers, not untrusted text).

## Real-endpoint check (2026-11-04)
Throwaway home; `domains allow cdn-api.cboe.com`, `providers enable cboe --interval 300 --backfill-days 400`, `watch add NVDA
SOXX`, `collect once`: 552 bars (276 per symbol, 2025-09-30 to 2026-11-03) and 2 quotes; a second run stored 0 new, 0 revised.
Daemon started, REST read with curl and a token from `tokens create --file`, all routes and refusals behaved as documented.
Finding: `cdn.cboe.com` now redirects (307) to `cdn-api.cboe.com` (see Providers).

## Not done
- PostgreSQL: hypertable conversion is written to the TimescaleDB API but was only run against plain PostgreSQL; no role
  creation; no read replica routing; a database shared by several instances is separated by schema only.
- No intraday timeframes, no adjusted prices, no corporate-action handling; `timeframe` is `1d` only.
- Only the Cboe delayed adapter for stocks (futures: only the unofficial front-only `yahoo` adapter, see the futures section). Not verified for `yahoo`: sustained rate limits, behaviour across a real Yahoo roll, history adjustment at rolls, holidays. IBKR and OpenBB adapters are the next ones (interface ready); they will need credentials,
  which must live outside the repo (a `secrets/` file read per use, as NewsFeeder does for Finnhub).
- No retention or archive policy for `quotes` (one row per collection per symbol; small at hourly intervals). Retention would be
  a user setting, not a constant.
- No TLS option for the daemon; no pagination (a single-symbol request with no `limit` returns every stored bar; use `limit`,
  `start` or `end`; batch is capped at 200,000 rows per answer).
- Trading hours and holidays are modelled by the market clock (next section) for quotes only; bars levels and futures do not follow it.
- `quality` of bars is inferred from the providers that have run (bars carry no per-row source); with several providers
  of different quality mixed in one store this will need a `source` column (a later, additive schema change).
- The first run of a very large watchlist is sequential and unpaced (`HttpFetcher(min_interval=...)` exists but no setting
  drives it yet); fine for a few dozen symbols.

### Futures: review notes (2026-11-08)
- Collected contracts are the next `contracts` ones plus every contract up to today's front one (when roll days are set), so `front` always reads a collected contract.
- Futures bar `quality` is the worst quality among the providers that logged the bars returned (point-in-time log), not the newest bar's.
- A futures slot is done for the local date once at least one contract succeeded (or after 3 tries); a contract that fails is reported in health, not retried all day.
- Futures `quality` is capped at `delayed`: a provider that declares `realtime` is reported as `delayed` for futures (never real time, never execution grade); unknown or `n/a` counts as `unofficial`.

### Hardening ported from NewsFeeder (2026-11-08)
- `db migrate` opens a SQLite source read-only (`MarketStore(path, readonly=True)`: the file must exist, nothing is created, switched to WAL or written).
- Postgres: waiting for a pooled connection times out after 30 s with a clean `ConfigError` (not a traceback); the daemon checks before each tick that its writer-lock session is alive and, if it was lost, prints `error: lost the writer lock ...`, stops and exits 1; the CLI turns `psycopg_pool` errors into `error: PostgreSQL: ...`.


## Settings added 2026-11-18

- `fetch.min_interval` (`datafeeder min-interval show|set SECONDS`): least seconds between requests to one host; example seed 1.0 until set (labelled, not a recommendation).
- `quotes.retention_days` (`datafeeder quotes-retention show|set DAYS|clear|prune`): no default; nothing is deleted until set. The newest quote per symbol lives in `latest_quote` (SQLite and PostgreSQL; created and filled from `quotes` on first open, schema_version unchanged) and is never pruned.
- After a restart the scheduler starts new providers/levels 2 s apart instead of all at once.
