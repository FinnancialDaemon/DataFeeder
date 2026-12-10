# datafeeder REST API v1: the contract for other components

Audience: any component that reads prices from datafeeder: the analyst, the trading system, skills, a future dashboard.
datafeeder is a standalone project; it imports nothing from the trading system and never calls it. Design background:
`docs/datafeeder.md`. If this file and the code disagree, the code wins; fix this file
(`src/datafeeder/api.py`, `store.py`, `auth.py`, `daemon.py`, `config.py`).

The API is read-only. There is no write route (every other method is 405). Its shape follows NewsFeeder's API
(`/v1`, envelope, errors, tokens); only the routes and the token prefix differ.

## 1. Reaching it

| Item | Value |
|---|---|
| Host | `127.0.0.1` (the daemon always binds loopback) |
| Port | `--port N`, else env `DATAFEEDER_PORT`, else **8703** (**8803** for an instance named `live`) |
| Base URL | `http://127.0.0.1:8703/v1` |
| TLS | None on loopback. `make_server` refuses a non-loopback bind without a TLS context (`ConfigError`); the daemon has no option to give one. Use a private tunnel. |
| Format | JSON, `Content-Type: application/json`, every response `Cache-Control: no-store` |
| Start / stop | `datafeeder start` / `datafeeder stop` (background, pidfile + log), `datafeeder run` or `python -m datafeeder` (foreground), `python -m datafeeder --instance paper --home DIR [--port N]`. |
| Data location | `--home DIR` or env `DATAFEEDER_HOME` (default `~/.datafeeder`); `--instance NAME` or env `DATAFEEDER_INSTANCE` (default `default`). Files: `<home>/instances/<name>/market.db`, `datafeeder-auth.db`, `run/datafeeder.pid`, `logs/datafeeder.log`; with the optional PostgreSQL backend (`datafeeder db use postgres`, see `datafeeder.md`) prices and tokens are in that database instead and the API contract is unchanged. |
| Liveness | `GET /v1/health` returns `"status": "ready"`. The daemon exits 1 if its database (`market.db`, or PostgreSQL when chosen) cannot be opened, if another collector holds the PostgreSQL write lock, or the port is taken, and refuses to start when its pidfile names a live process. |

A caller should not use a proxy for loopback.

## 2. Authentication

Send `Authorization: Bearer <token>`. Tokens belong to datafeeder (`datafeeder-auth.db`, mode 600): made by the person at
the machine with `datafeeder tokens create NAME --ttl 30d [--file PATH]` (shown once, or written to a mode-600 file), managed
with `tokens list|revoke|rotate|audit`. Shape `df_<id>_<secret>`; only a SHA-256 of the secret is stored. The only scope is
`read`; prices are not untrusted text. Maximum lifetime 90 days; `ttl` is required (no default). No network route makes a token.

| Route | Scope required |
|---|---|
| `GET /v1/health` | none (public) |
| every other route | `read` |

Tokens from another system (`nf_...` NewsFeeder, `tk_...` trading) are not recognised: **401**.

| Situation | Status | `code` |
|---|---|---|
| no `Authorization: Bearer` header | 401 | `unauthenticated` |
| malformed, unknown or wrong-secret token | 401 | `unauthenticated` ("invalid token") |
| revoked or expired token | 401 | `unauthenticated` ("token revoked" / "token expired") |
| valid token without the scope | 403 | `forbidden` |

## 3. Request rules common to all routes

- Only GET. Any other method on a known path: **405** `method_not_allowed` with `Allow: GET`. Unknown path: **404** `not_found`.
- A request body is never used. Declared `Content-Length` over 4096 bytes: **413**; a bad one: **400** (HTTP layer only).
- Unknown query parameters are refused: **422** `unknown_parameter` (routes with no parameters refuse any).
- Symbols: trimmed, upper-cased, must match `^[A-Z][A-Z0-9.-]{0,9}$` (stock symbols, unchanged) or be a Cboe INDEX symbol `^_[A-Z]{1,6}$` (`_VIX`; a leading underscore and 1-6 letters, nothing else: `_`, `__X`, digits, dots and longer names stay refused), else **422** `invalid_field`. (Lower case in the request is accepted and normalised.)
  Futures symbols are the other accepted form: `ROOT:FUT:YYYY-MM` (a raw contract, e.g. `ES:FUT:2026-12`) and `ROOT:FUT:front` (an alias, see
  `GET /v1/bars/{symbol}`); root 1-6 characters (letter, then letters or digits), month 01-12. The colons may be sent percent-encoded (`%3A`; the MCP tools do).
- Dates (`start`, `end`): exactly `YYYY-MM-DD` and a real calendar date; both inclusive; `start` after `end` is 422.
- `timeframe`: only `1d`; anything else is 422 (the parameter is optional, default `1d`).
- `limit`: whole number 1 to **5000**, optional (no default); when given, the response holds the **last N** bars of the range.
- `asof` (bars routes only): optional ISO UTC instant `YYYY-MM-DDTHH:MM:SS[.ffffff]Z` (or `+00:00`); anything else (date only, other offset, no zone) is 422 `invalid_field`. Absent = current behaviour, unchanged. See the point-in-time notes under `GET /v1/bars/{symbol}`.
- Any unexpected server error: **500** `internal_error`, reason "internal error", no detail.

## 4. Routes

### GET /v1/health (public)

No parameters (a query string is ignored). Response:

```json
{"as_of": "...", "provider": "datafeeder", "quality": "n/a", "status": "ready", "providers": 1, "failing": 0}
```

If the daemon's scheduler thread has died the route answers `503` with error code `not_ready` instead (the process is up but not collecting).

`providers` = number of providers with a health row (one that has run at least once), `failing` = how many are not ok. No
symbol, provider name or error text.

### GET /v1/adjustments

Parameters: `symbol` (optional), `limit` (optional, 1-5000, the newest N). Re-adjustments the collector detected, newest first.
Cboe daily bars are split-adjusted and Cboe rewrites the whole history after a split; the collector compares a few stored
anchor closes with the provider's current figures and, when one differs by more than the `bars.adjust_tolerance` setting,
rewrites the symbol's history (old versions stay in the point-in-time log, readable with `asof`):

```json
{"adjustments": [{"symbol": "NVDA", "timeframe": "1d", "detected_at": "2026-11-05T14:30:00.000000Z", "source": "cboe",
  "anchor_ts": "2026-01-02", "old_close": 100.0, "new_close": 25.0, "ratio": 4.0, "tolerance": 0.005, "bars_rewritten": 252}]}
```

`ratio` = old close / new close at the anchor date: about 4.0 for a 4:1 split, about 0.1 for a 1:10 reverse split.
`bars_rewritten` counts bars whose values changed (new bars included). Bars dated before `detected_at` that you read earlier
were on the old scale. The check only runs when the provider's payload overlaps stored bars; a provider that returns only a
window (since-limited) is skipped, so no event is recorded for it. Ordinary same-day revisions of the last bar are not events.
The tolerance is set by the person at the CLI (`datafeeder adjust-tolerance set 0.005`); until then an example default of
0.005 (0.5%, "example, not a recommendation") is used.

### GET /v1/symbols

No parameters. One row per symbol that has bars or a quote, sorted by symbol (`bars` counts timeframe `1d`):

```json
{"symbols": [{"symbol": "NVDA", "bars": 276, "first_bar": "2025-09-30", "last_bar": "2026-11-03", "last_quote": "2026-11-04T15:59:59"}]}
```

`first_bar`, `last_bar` are `null` for a symbol with only quotes; `last_quote` is `null` with no quote. `last_quote` is the
provider's time text as stored.

### GET /v1/bars/{symbol}

| Parameter | Type | Rule |
|---|---|---|
| `timeframe` | `1d` | optional, default `1d` |
| `start`, `end` | `YYYY-MM-DD` | optional, inclusive bounds on `ts` |
| `limit` | int 1-5000 | optional; returns the LAST N bars of the range |
| `asof` | UTC instant | optional; point-in-time view (below) |

```json
{"symbol": "NVDA", "timeframe": "1d", "bars": [{"ts": "2026-11-02", "open": 207.57, "high": 209.98, "low": 201.66, "close": 202.06, "volume": 119272174.0}]}
```

Bars are ascending by `ts`, which is the stored text (the ISO date for `1d`). A symbol with no bars is **200** with
`"bars": []` (check `/v1/symbols`). With no `limit`, every stored bar in the range is returned.

**Point-in-time (`asof`).** Every stored version of a bar is kept in an append-only log (`bars_log`: `ts` = event time,
`ingest_time` = when this feeder first stored that version, `source` = provider). With `asof=T` each `ts` returns the latest
version with `ingest_time <= T`; bars first stored after `T` are absent. The response then also carries `"asof"` (the
normalised instant) and `"point_in_time": true`, and each bar has `ingest_time` and `source`. Without `asof` the response
is exactly as before (current values, no extra fields). A version is logged only when the bar is new or its OHLCV changed.
Rows of a database that predates the log are seeded once with `source: "migrated"` and `ingest_time` = the migration time,
so their true first-seen time is unknown: an `asof` earlier than the migration returns nothing for them (history is not
fabricated). `asof` only filters the log; it is a read, and no route writes.

**Futures (`ROOT:FUT:YYYY-MM`, `ROOT:FUT:front`).** Equity-index futures (ES, NQ, YM, any root the person configures) are stored as raw
contracts in the same `bars` and `quotes` tables; the alias is never stored. A raw contract reads exactly like a stock symbol and needs
no configuration (data of a removed instrument stays readable). `ROOT:FUT:front` is resolved **on read** to the raw contract that is the
front one today (the date at the instrument's time zone), by the person's roll rule: the next contract takes over `roll_days` days before
the current one's expiry (`futures.roll_days`, set at the CLI, **no default**). The reply names what it used:
`"symbol": "ES:FUT:front"` (as asked), `"resolved_symbol": "ES:FUT:2026-12"`, `"resolved_on": "2026-11-09"`, `"roll_days": 8`,
`"resolved_expiry": "2026-12-18"`; the same four extra fields appear on `GET /v1/quotes/{symbol}` for an alias (a raw contract or a
stock adds nothing). The alias is **not a continuous or back-adjusted series**: it returns the bars of the current front contract
only, so bars across a roll are not comparable and a past date does not show the contract that was front then. Alias errors: **409**
`front_unresolved` when no roll days are set (the person must run `futures roll-days set N`; name a contract meanwhile), **404**
`not_found` when the root is not a configured instrument. Futures data is raw: no change, gap or indicator fields. Its `quality` is
`unofficial` or `delayed` (section 5), never real time. Quotes and daily bars arrive only at the local times the person scheduled (two a night in the example seed); daily bars
are what the provider returns as daily bars, which is not necessarily the official settlement.

### GET /v1/bars (batch)

| Parameter | Type | Rule |
|---|---|---|
| `symbols` | comma list | required, 1 to **100** symbols, each valid; an empty entry (`A,,B`) is 422; duplicates are collapsed |
| `timeframe`, `start`, `end`, `limit`, `asof` | as above | `limit` applies **per symbol** |

```json
{"timeframe": "1d", "bars": {"NVDA": [{"ts": "...", "open": 0, "high": 0, "low": 0, "close": 0, "volume": 0}], "ZZZ": []}}
```

Keys appear in request order (after upper-casing and de-duplicating). A symbol with nothing stored maps to `[]`. Futures aliases are
keyed as asked and, when any is present, the answer adds `"resolved": {"ES:FUT:front": "ES:FUT:2026-12"}`; an unresolvable alias fails the
whole request (409 / 404 as above). If the
answer would exceed **200,000** bars in total the request is **422** `invalid_field` (narrow it with `start`/`limit`).

### GET /v1/quotes/{symbol}

No parameters. The most recent stored quote (latest `ts`):

```json
{"quote": {"symbol": "NVDA", "ts": "2026-11-04T15:59:59", "source": "cboe", "price": 201.41, "bid": 201.4, "ask": 201.5, "volume": 147949632.0, "prev_close": 206.69}}
```

`bid`, `ask`, `volume`, `prev_close` may be `null`. No stored quote: **404** `not_found`. `ts` is the provider's time text (for
Cboe the exchange's local time without a zone), not UTC.

### GET /v1/futures

The futures set-up the person chose at the CLI (`datafeeder futures ...`), read-only. No parameters.

```json
{"instruments": [{"root": "ES", "months": [3, 6, 9, 12], "multiplier": 50.0, "expiry_rule": "third_friday", "contracts": 2,
   "tz": "America/New_York", "session": "...", "name": "...",
   "contracts_collected": [{"symbol": "ES:FUT:2026-12", "year": 2026, "month": 12, "expiry": "2026-12-18"}],
   "front": {"symbol": "ES:FUT:2026-12", "expiry": "2026-12-18", "resolved_on": "2026-11-09"}}],
 "roll_days": 8, "front_resolvable": true,
 "schedule": {"provider": "...", "tz": "America/New_York", "fetches": [{"at": "08:00", "days": [0, 1, 2, 3, 4]}, {"at": "18:15", "days": [0, 1, 2, 3, 6]}]},
 "collecting": true, "not_collecting_because": [], "data_quality": "unofficial", "quality": "n/a"}
```

`roll_days` is `null` (and `front_resolvable` false, every `front` null) until the person sets it; `schedule` is `null` until set (nothing is
collected). `fetches` are the local times (in `tz`) at which one fetch of quotes and daily bars runs, each with its weekdays (Monday 0). A schedule saved in the older window format adds `"migrated": true` and reads as the example times. `contracts_collected` are the next `contracts` contracts
whose expiry is today or later. `collecting` is true only with a schedule, a stored and enabled provider whose adapter serves futures, and at
least one instrument; otherwise `not_collecting_because` says why. `data_quality` is the quality of the schedule's provider; `quality` of
this configuration answer is `n/a`. Multipliers, cycles and sessions are the person's data (the shipped ones are labelled "example, not a recommendation").

### GET /v1/lists

The user's named ticker lists (managed only at the CLI: `datafeeder lists ...`). No parameters.

```json
{"lists": [{"name": "favorites", "level": "hot", "description": "...", "created_at": "2026-11-05T...Z", "legacy": false, "members": 12}],
 "quality": "n/a"}
```

`level` is the level the list is assigned to, or `null` (a list with no level is not collected). `members` counts active
members. The reserved list `default` (`legacy: true`, `created_at: null`) is the older flat watchlist (`datafeeder watch ...`);
it appears only while it is not empty, is collected on each enabled provider's own interval (bars and quote; a provider enabled without `--interval` does not collect it), skips any symbol and kind a collecting level of the same provider already collects, and is changed with
`watch`, not `lists`. A symbol may be in several lists.

### GET /v1/lists/{name}

One list. Optional `history=true|false` (default false; anything else is 422). 404 `not_found` for an unknown or malformed name.

```json
{"list": {"name": "semis", "level": "scan", "description": "", "created_at": "...", "legacy": false},
 "symbols": ["AMD"],
 "members": [{"symbol": "AMD", "added_at": "...", "removed_at": null}], "quality": "n/a"}
```

`symbols` are the active members. `members` has the same active ones; with `history=true` it also lists members that were
removed (`removed_at` set), oldest first per symbol, so you can see when a symbol entered and left a list.

### GET /v1/lookup

The symbols the person fetched **once** with `datafeeder lookup SYMBOL` (CLI only: there is no write route and no REST way to start a
lookup). They are in no list or level and are never collected on a schedule. No parameters.

```json
{"lookups": [{"symbol": "AAPL", "provider": "eodhd", "first_lookup_at": "...", "last_lookup_at": "...", "looked_up_at": "...",
              "lookups": 1, "requests": 3, "bars_first": "1990-01-02", "bars_last": "2026-11-19", "last_bar": "2026-11-19",
              "owns_bars": true, "maintained": false, "quote_delayed": true,
              "last_quote": {"ts": "...", "source": "eodhd", "price": 344.61}}],
 "note": "delayed (US stocks about 15 minutes), not real time, not for execution; one-time retrievals, not maintained", "quality": "delayed"}
```

`maintained` is live: `false` while nothing refreshes the symbol, `true` (with `maintained_by`) once a list or the watchlist collects it. Compare `last_bar` and `looked_up_at` with today before using ad-hoc symbols.
`last_bar` is read live from the stored bars; `bars_first`/`bars_last` are `null` when the bars are not the lookup's own (another
provider or a list already held them: the lookup then wrote only the quote). Read the data with `/v1/bars/{symbol}` and
`/v1/quotes/{symbol}`; the quote is delayed. `quality` is at least `delayed` whenever any row exists.

### GET /v1/earnings

Stored earnings report dates of ONE stock (to see whether a holding window crosses a report: gap risk). Collecting is CLI-only
(`datafeeder earnings collect`, see `docs/datafeeder.md`); this route only reads what was stored. Parameters: `symbol` (required,
a stock symbol; a futures symbol is 422), `from` (required, YYYY-MM-DD), `to` (optional, YYYY-MM-DD, at most `from` + 366 days,
which is also the default when omitted; `to` before `from` or beyond that is 422). Unknown parameters are 422. A symbol with no
stored earnings at all is **404** `not_found`. At most 400 items (a 367-day window cannot hold more for one symbol).

```json
{"as_of": "...", "provider": "datafeeder", "quality": "official",
 "symbol": "AAPL", "from": "2025-10-01", "to": "2026-06-30",
 "items": [{"report_date": "2025-10-30", "period_end": "2025-09-30", "timing": "after_market", "estimate": 1.77, "actual": 1.85,
            "currency": "USD", "fetched_at": "2026-01-05T12:00:00.000000Z", "confirmed": true, "moved_to": null},
           {"report_date": "2026-01-29", "period_end": "2025-12-31", "timing": "after_market", "estimate": 2.35, "actual": null,
            "currency": "USD", "fetched_at": "2026-01-05T12:00:00.000000Z", "confirmed": true, "moved_to": null}],
 "next_report_date": "2026-01-29", "next_report_confirmed": true, "next_report_moved_to": null}
```

`items` are ordered by `report_date` (the announcement day; `period_end` is the fiscal period end). `timing` is `before_market`,
`after_market` or `unknown`. `estimate`, `actual`, `period_end` and `currency` may be `null`. `next_report_date` is the first stored
`report_date` on or after today in the market clock's time zone, independent of the window, or `null`. Only what the person
`confirmed` is false when the latest successful calendar collection did not confirm that date (the report was moved beyond the
collected window or cancelled; see `docs/datafeeder.md`, Confirmation): do not rely on it. `moved_to` is the date the collection then
placed that report at (`null` when unknown or confirmed); it is not stored as a report and is not confirmed. `next_report_date` still
counts an unconfirmed row: `next_report_confirmed` is that row's `confirmed` (`null` without a date), and `next_report_moved_to` is its
`moved_to`; when it has none, the earliest date from today on that another stored report was moved to and that comes before
`next_report_date` (or any, when that is `null`: the old date has passed and only the new one is known). Only what the person
collected is stored: an empty `items` is not proof that no report falls in the window; check `fetched_at` (dates can move: a
re-fetch replaces a re-dated report). `quality` is that of the providers that wrote the rows (`official` for `eodhd` and `alphavantage`, `unofficial` for `nasdaq`).
**The EODHD earnings-calendar format is unverified** against the real API from this repo (tolerant parser; see `docs/datafeeder.md`).

### GET /v1/earnings/calendar

All stored earnings calendar rows across all symbols for `from..to` (both required, `YYYY-MM-DD`, `to` at most `from` + 93 days; optional `limit` 1-5000, default 5000), ordered by `(report_date, symbol)`. Used by the Stage-1 earnings calendar filter. `truncated` is true when the window holds more rows than `limit` (the latest dates are the ones left out). `confirmed` is false for a row the latest successful collection did not confirm (still stored at its old date; the earnings filter leaves it out), and `moved_to` is then the new date when known (else `null`).

```json
{"as_of": "...", "provider": "datafeeder", "quality": "unofficial",
 "from": "2026-11-25", "to": "2026-12-16", "providers": ["alphavantage"], "count": 1, "truncated": false,
 "items": [{"symbol": "AAPL", "report_date": "2026-12-03", "period_end": "2026-10-31", "timing": "after_market",
            "estimate": 2.35, "actual": null, "currency": "USD", "market_cap": 3400000000000.0, "num_estimates": 18,
            "provider": "alphavantage", "fetched_at": "2026-11-25T12:00:00.000000Z", "confirmed": true, "moved_to": null}]}
```

### GET /v1/levels

The collection levels (data granularities) and, for each, what is collected. No parameters.

```json
{"levels": [{"name": "scan", "provider": "cboe", "kind": "bars", "timeframe": "1d", "interval_s": 3600.0, "max_symbols": null,
             "description": "...", "created_at": "...", "lists": ["favorites", "semis"], "symbols": ["AMD", "NVDA"],
             "symbol_count": 2, "collecting": true, "not_collecting_because": [], "quality": "delayed"}],
 "legacy_watchlist": ["SOXX"], "warnings": [], "quality": "delayed"}
```

`symbols` is the **effective collection set**: the union of the active members of every list assigned to the level, each symbol
once, however many lists hold it. `kind` is `bars` (daily bars) or `quotes` (quote snapshots); `interval_s` and `max_symbols` are
`null` when the user has set none. `collecting` is true only when the level has its own interval, its provider is stored and enabled
(`providers enable NAME`; the provider's own `--interval` is not needed) and it has symbols; otherwise `not_collecting_because` lists the reasons. A symbol in lists of **different** levels is collected
at each of those levels (different kind or rate, not a duplicate). Top-level `quality` is `delayed` when a collecting level uses
a delayed provider. `legacy_watchlist` is the flat watchlist, collected on the provider's own interval; it skips symbols (per provider, and per kind: a `1d` bars level covers legacy bars, a quotes level covers legacy quotes) that a collecting level already fetches, so nothing is fetched twice. `warnings` lists collecting levels with the same provider and kind that share symbols (those are fetched twice; a warning, not a refusal).

## 5. Response shapes

Every JSON body, success or error, carries:

| Field | Meaning |
|---|---|
| `as_of` | server time of the answer (ISO, UTC offset) |
| `provider` | always `"datafeeder"` |
| `quality` | `"delayed"` for data from a delayed provider (Cboe), `"unofficial"` for a free source with no exchange licence or guarantee, else `"n/a"`. For a quote, the quality of its `source`; for stock bars and symbols, `"delayed"` when any provider that has run is a delayed one. For futures bars it is the quality of the provider recorded in the point-in-time log (`bars_log.source`) for the newest bar, worst of that and the last quote's source, and never better than `"delayed"` for futures (a provider declaring `realtime` is reported `delayed`) and `"unofficial"` when the provider is unknown. An answer that mixes sources (batch, `/v1/symbols`) takes the worst: `unofficial` over `delayed` over `n/a`. Errors, health, configuration: `"n/a"`. |

`official` (the `tiingo` and `eodhd` adapters: a documented API with the person's key; ranked with `n/a`, so any `delayed` or `unofficial` source in an answer wins) can also appear as a quote's `quality`. `delayed` means about 15 minutes late. `unofficial` means a free source that may be late, incomplete or not the official settlement (the `yahoo` futures adapter reports it).
Both are research grade, not for execution; neither is real time.

## 6. Errors

Every refusal has the same body, plus `as_of`, `provider`, `quality`:

```json
{"code": "forbidden", "reason": "missing scope: read", "rule": "datafeeder tokens", "as_of": "...", "provider": "datafeeder", "quality": "n/a"}
```

`reason` is for people and may change; `code` is the stable key. No exception text, path or SQL ever appears.

| Status | `code` | When |
|---|---|---|
| 400 | `bad_request` | bad `Content-Length` (HTTP layer; body has no `as_of`) |
| 401 | `unauthenticated` | missing, malformed, unknown, wrong, revoked or expired token |
| 403 | `forbidden` | token lacks `read` |
| 404 | `not_found` | unknown route, no stored quote, or a futures alias for a root that is not configured |
| 409 | `front_unresolved` | `ROOT:FUT:front` asked while no roll days are set (the person sets them at the CLI) |
| 405 | `method_not_allowed` | any method other than GET (header `Allow: GET`) |
| 413 | `body_too_large` | declared body over 4096 bytes (HTTP layer; body has no `as_of`) |
| 422 | `invalid_field` | bad symbol (stock or futures form)/date/limit/timeframe/symbols list, `start` after `end`, batch over 200,000 bars |
| 422 | `unknown_parameter` | a query parameter the route does not take |
| 429 | `too_many_failures` | 10 failed token attempts from one address in a minute |
| 429 | `rate_limited` | more than 120 requests per minute from one token |
| 500 | `internal_error` | unexpected error, reason always "internal error" |

## 7. Rate limits and audit

- Per token: 120 requests per sliding minute; over it, 429 `rate_limited`. Health is not counted. Use the batch route.
- Per client address and presented token (its first 24 characters, which hold the public id, never the secret): after 10 failed verifications within a minute, 429 `too_many_failures` for that token until the window passes. A call with no token is refused with 401 and is not counted, and a wrong token from one client does not block other clients (loopback is one address for all). A 403 is not a failed attempt.
- Audit: every authenticated call writes a row in `datafeeder-auth.db` (token id, endpoint template such as `GET /v1/bars/{symbol}`, HTTP status). Health calls are not audited. Request logging is disabled so headers never reach a log.

## 8. Examples

```bash
TOKEN=$(cat <path to the token file>)
BASE=http://127.0.0.1:8703/v1

curl -s $BASE/health
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/symbols"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars/NVDA?limit=60"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars/NVDA?start=2026-01-01&end=2026-03-31"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars?symbols=NVDA,SOXX,SPY&limit=250"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars/NVDA?limit=5&asof=2026-11-03T12:00:00Z"   # point-in-time
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/quotes/NVDA"
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars/ES:FUT:2026-12?limit=5"      # a raw futures contract
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars/ES:FUT:front?limit=5"        # resolved on read; 409 until roll days are set
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/futures"

# refusals
curl -s "$BASE/symbols"                                          # 401 unauthenticated
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars/NVDA?timeframe=1h"   # 422 invalid_field
curl -s -H "Authorization: Bearer $TOKEN" "$BASE/bars/NVDA?foo=1"          # 422 unknown_parameter
curl -s -X POST -H "Authorization: Bearer $TOKEN" "$BASE/bars/NVDA"        # 405 method_not_allowed
```

## 9. Trust

- Everything returned is numeric or structural (symbols, dates, prices, volumes, source names the user chose). There is no free
  text from outside in any field, hence no untrusted marking.
- Delayed data is research grade, not for execution; always read `quality` and the quote `ts`.
- datafeeder holds no trading power and no broker credentials and calls no other component. Prices never become an order:
  whoever consumes them decides what to do.
- datafeeder does no analysis: no indicators, no scores, no adjustment of prices.

## 10. Settings in the database

What is collected is the user's choice, stored in the database (`market.db` on SQLite) (tables `settings` and `settings_history`; never in code),
re-read by the scheduler on every tick (no restart needed):

| Key | Content |
|---|---|
| `providers` | list of `{name, adapter, interval_s, backfill_days (or null), enabled}` |
| `allowed_domains` | hosts the fetcher may reach (empty = nothing fetched) |
| `watchlist` | symbols to collect (legacy flat list, shown as the list `default`) |
| `contact` | e-mail address put in the User-Agent (env `DATAFEEDER_CONTACT` overrides) |
| `futures.instruments` | `{ROOT: {root, months, multiplier, expiry_rule, contracts, tz, session, name}}` (none by default) |
| `futures.roll_days` | whole number 0-90: front rolls to the next contract this many days before expiry (unset by default) |
| `futures.schedule` | `{provider, tz, fetches: [{at, days}]}`: the local fetch times (unset by default; `schedule set` without `--at` stores the labelled example 18:15 / 08:00 New York) |
| `market.tz`, `market.open`, `market.close`, `market.lead_minutes`, `market.afterhours_interval_s`, `market.afterhours_end` | the market clock for quotes (see `datafeeder.md`); unset = labelled example seed (America/New_York, 09:30, 16:00, 60, 3600, 20:00) |
| `market.holidays` | `[{day, kind, close, name}]`; unset = the shipped NYSE 2026-2027 example list |

Lists and levels have their own tables in `market.db` (`levels`, `lists`, `list_members`, `lists_history`), also CLI-only:
a level is `(name, provider, kind bars|quotes, timeframe, interval_s, max_symbols, description)`; a list is `(name, level, description)`
with members that are never deleted (removing sets `removed_at`). Nothing ships enabled: the example levels (`scan`, `frequent`,
`hot`; "example, not a recommendation") have no interval and are adopted with `levels adopt NAME`.

**Who writes: the person at the CLI** (`datafeeder providers|domains|watch|lists|levels|futures|contact ...`, actor `user:cli`, every change a
`settings_history` row). **There is no write API by design.** Nothing is enabled by default and there is no default interval;
the shipped example (`cboe`) is labelled "example, not a recommendation".

## 11. How to add a symbol

1. `datafeeder lists create NAME` / `lists add NAME SYMBOL...` / `lists set-level NAME LEVEL` (with a level that has an interval and an
   enabled provider; see `levels examples`), or the older `datafeeder watch add SYMBOL...`
2. Make sure a provider is enabled (`--interval` only for the legacy watchlist) and its host is allowed (`providers enable cboe --interval S`,
   `domains allow cdn-api.cboe.com`).
3. `datafeeder collect once SYMBOL` (or wait for the next tick), then `datafeeder bars SYMBOL`, `GET /v1/bars/SYMBOL`.

## 11b. How to add a futures instrument

1. `datafeeder futures adopt ES` (a shipped example, "example, not a recommendation") or `futures add ROOT --months 3,6,9,12 --multiplier 50
   --expiry-rule third_friday --contracts 2 --tz America/New_York [--session TEXT]`; any root can be added (YM, ...). Check the spec against the exchange.
2. `datafeeder futures roll-days set N` (needed only to read `ROOT:FUT:front`; collection names raw contracts).
3. Enable a provider whose adapter serves futures and allow its host (`providers enable NAME`, `domains allow HOST`). No such provider is shipped or enabled.
4. `datafeeder futures schedule set --provider NAME [--tz America/New_York] [--at 18:15=sun,mon,tue,wed,thu --at 08:00=mon,tue,wed,thu,fri]` (without `--at` the labelled example times are stored).
5. `datafeeder futures list` shows the contracts collected, today's front and why it is idle if it is; `collect once` fetches now regardless of the times;
   then `GET /v1/bars/ES:FUT:front`. Futures symbols cannot be put in `watch` or `lists`.

## 12. Stability

This is **v1**. Within `/v1` changes are additive only: new routes, new optional query parameters, new response fields.
Existing routes, parameters, field names, `code` values and status codes will not be removed or change meaning; a breaking
change would be `/v2`. Consumers must ignore response fields they do not know. `reason` text is not part of the contract.
The token shape is not part of the contract; treat a token as an opaque string. The `/v1/earnings` route (2026-11-21) is additive. The futures symbol forms, the `/v1/futures` route, the `resolved*` fields, the `resolved` map, the 409 `front_unresolved` code and the `unofficial` quality value are additive
(stock symbols and their responses are unchanged); readers must treat an unknown `quality` value as no better than `unofficial`. Planned additive changes: more `timeframe`
values, a per-bar `source`.
