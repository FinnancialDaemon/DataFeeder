# datafeeder: price collection, store and read-only API (design note)

Contract for other components (routes, fields, auth, errors): **`docs/datafeeder_api.md`**. MCP: `docs/mcp.md`.
Status (2026-11-04): built, 159+ offline tests, checked once against the real Cboe endpoint (section "Real-endpoint check").

## Scope (decision 2026-11-04)
datafeeder **only gets market prices**: it fetches daily bars and quote snapshots from the providers the user enables,
stores them and serves them over a read-only REST API. That is all. Out of scope, by decision: news, headlines and
filings (NewsFeeder), indicators, scores, charts, any analysis, and anything that decides or places an order.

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
  which providers run and how often (`interval_s`, required, no default), how far back the first run reaches
  (`backfill_days`, optional; unset means everything the provider returns), which hosts may be fetched, which symbols are
  collected, the contact address. Nothing is enabled by default. The shipped `cboe` entry is labelled "example, not a
  recommendation" and adopted only by `providers enable`.

## Storage: `market.db` (SQLite, WAL), own file
- `bars (symbol, timeframe, ts, open, high, low, close, volume)` primary key `(symbol, timeframe, ts)`: **the exact layout of
  the old series store**, so an existing `series/market.db` opens as is (a test opens one with a `news` table and leaves it
  alone). `ts` of a daily bar is the ISO date as the provider gave it. Writes are `INSERT OR REPLACE`, so the same fetch can
  repeat and a revision of the last bar replaces it.
- `quotes (symbol, ts, source, price, bid, ask, volume, prev_close)` primary key `(symbol, ts, source)`: old layout. `ts` is the
  provider's own time text (Cboe gives the exchange's local time with no zone); when the provider gives none, the
  collection time is used. `source` is the provider adapter name and decides the `quality` of a quote.
- `source_health (source, ok, detail, at, last_ok_at, consecutive_failures)`: last result per provider (one row per provider
  name); `detail` is a short cleaned summary.
- `settings`, `settings_history`: the user's choices and a row for every change (actor `user:cli`, reason).
- Plain SQLite: any tool can read it (a test reads it with a bare `sqlite3` connection). No live mount on a cloud drive.

## Providers (`providers.py`)
A provider is a small class: `name`, `quality`, `timeframes`, `bars_request`, `parse_bars`, `quote_request`, `parse_quote`.
It does **no I/O**: it builds `Request`s and parses text. Adding IBKR or OpenBB later means writing such a class and
putting it in `ADAPTERS`; nothing else changes. Only `cboe` ships.
- **cboe:** `https://cdn-api.cboe.com/api/global/delayed_quotes/{charts/historical,quotes}/SYMBOL.json`. Free, about 15
  minutes delayed, research grade, `quality: "delayed"`. The historical file reaches back to 2004 for large caps, hence the
  `backfill_days` window. Malformed rows are skipped, not trusted. A quote without a positive price is an error.
- **Host:** the trading system used `cdn.cboe.com` and followed redirects. On 2026-11-04 that host answers 307 and points to
  `cdn-api.cboe.com`, so the adapter uses the new host directly and the user allows `cdn-api.cboe.com`. Redirects are
  deliberately not followed (they would bypass the allow-list); a 3xx error names the redirect target host.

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
- One failing symbol, or one failing step of a symbol, never stops the run; errors are listed in the report. Unexpected
  exception types are isolated too.
- The scheduler lives in the daemon. Each tick (1 s) re-reads providers, watchlist, domains and contact from `market.db`, so
  a CLI change applies without a restart. A provider runs when due (`interval_s`, plus up to 10% jitter). If **every** symbol
  failed, the next run backs off exponentially (x2 per consecutive total failure, capped at 24 h); a partial failure keeps
  the schedule. The result is written to `source_health`. An empty watchlist is a successful no-op that says so.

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
- No intraday timeframes, no adjusted prices, no corporate-action handling; `timeframe` is `1d` only.
- Only the Cboe delayed adapter. IBKR and OpenBB adapters are the next ones (interface ready); they will need credentials,
  which must live outside the repo (a `secrets/` file read per use, as NewsFeeder does for Finnhub).
- No retention or archive policy for `quotes` (one row per collection per symbol; small at hourly intervals). Retention would be
  a user setting, not a constant.
- No TLS option for the daemon; no pagination (a single-symbol request with no `limit` returns every stored bar; use `limit`,
  `start` or `end`; batch is capped at 200,000 rows per answer).
- Trading hours and holidays are not modelled: the scheduler collects at its interval regardless; the provider simply returns
  no new day.
- `quality` of bars is inferred from the providers that have run (bars carry no per-row source); with several providers
  of different quality mixed in one store this will need a `source` column (a later, additive schema change).
- The first run of a very large watchlist is sequential and unpaced (`HttpFetcher(min_interval=...)` exists but no setting
  drives it yet); fine for a few dozen symbols.
