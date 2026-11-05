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
| Data location | `--home DIR` or env `DATAFEEDER_HOME` (default `~/.datafeeder`); `--instance NAME` or env `DATAFEEDER_INSTANCE` (default `default`). Files: `<home>/instances/<name>/market.db`, `datafeeder-auth.db`, `run/datafeeder.pid`, `logs/datafeeder.log`. |
| Liveness | `GET /v1/health` returns `"status": "ready"`. The daemon exits 1 if `market.db` cannot be opened or the port is taken, and refuses to start when its pidfile names a live process. |

A caller should not use a proxy for loopback.

## 2. Authentication

Send `Authorization: Bearer <token>`. Tokens belong to datafeeder (`datafeeder-auth.db`, mode 600): made by the person at
the machine with `datafeeder tokens create NAME [--ttl 30d] [--file PATH]` (shown once, or written to a mode-600 file), managed
with `tokens list|revoke|rotate|audit`. Shape `df_<id>_<secret>`; only a SHA-256 of the secret is stored. The only scope is
`read`; prices are not untrusted text. Maximum lifetime 90 days (default 30). No network route makes a token.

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
- Symbols: trimmed, upper-cased, must match `^[A-Z][A-Z0-9.-]{0,9}$`, else **422** `invalid_field`. (Lower case in the request is accepted and normalised.)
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

### GET /v1/bars (batch)

| Parameter | Type | Rule |
|---|---|---|
| `symbols` | comma list | required, 1 to **100** symbols, each valid; an empty entry (`A,,B`) is 422; duplicates are collapsed |
| `timeframe`, `start`, `end`, `limit`, `asof` | as above | `limit` applies **per symbol** |

```json
{"timeframe": "1d", "bars": {"NVDA": [{"ts": "...", "open": 0, "high": 0, "low": 0, "close": 0, "volume": 0}], "ZZZ": []}}
```

Keys appear in request order (after upper-casing and de-duplicating). A symbol with nothing stored maps to `[]`. If the
answer would exceed **200,000** bars in total the request is **422** `invalid_field` (narrow it with `start`/`limit`).

### GET /v1/quotes/{symbol}

No parameters. The most recent stored quote (latest `ts`):

```json
{"quote": {"symbol": "NVDA", "ts": "2026-11-04T15:59:59", "source": "cboe", "price": 201.41, "bid": 201.4, "ask": 201.5, "volume": 147949632.0, "prev_close": 206.69}}
```

`bid`, `ask`, `volume`, `prev_close` may be `null`. No stored quote: **404** `not_found`. `ts` is the provider's time text (for
Cboe the exchange's local time without a zone), not UTC.

## 5. Response shapes

Every JSON body, success or error, carries:

| Field | Meaning |
|---|---|
| `as_of` | server time of the answer (ISO, UTC offset) |
| `provider` | always `"datafeeder"` |
| `quality` | `"delayed"` for data from a delayed provider (Cboe), else `"n/a"`. For a quote, the quality of its `source`; for bars and symbols, `"delayed"` when any provider that has run is a delayed one (bars store no per-row source). Errors, health: `"n/a"`. |

`delayed` means about 15 minutes late: research grade, not for execution.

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
| 404 | `not_found` | unknown route, or no stored quote |
| 405 | `method_not_allowed` | any method other than GET (header `Allow: GET`) |
| 413 | `body_too_large` | declared body over 4096 bytes (HTTP layer; body has no `as_of`) |
| 422 | `invalid_field` | bad symbol/date/limit/timeframe/symbols list, `start` after `end`, batch over 200,000 bars |
| 422 | `unknown_parameter` | a query parameter the route does not take |
| 429 | `too_many_failures` | 10 failed token attempts from one address in a minute |
| 429 | `rate_limited` | more than 120 requests per minute from one token |
| 500 | `internal_error` | unexpected error, reason always "internal error" |

## 7. Rate limits and audit

- Per token: 120 requests per sliding minute; over it, 429 `rate_limited`. Health is not counted. Use the batch route.
- Per client address: after 10 failed token attempts within a minute, 429 `too_many_failures` until the window passes. A 403 is not a failed attempt.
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

## 10. Settings in `market.db`

What is collected is the user's choice, stored in `market.db` (tables `settings` and `settings_history`; never in code),
re-read by the scheduler on every tick (no restart needed):

| Key | Content |
|---|---|
| `providers` | list of `{name, adapter, interval_s, backfill_days (or null), enabled}` |
| `allowed_domains` | hosts the fetcher may reach (empty = nothing fetched) |
| `watchlist` | symbols to collect |
| `contact` | e-mail address put in the User-Agent (env `DATAFEEDER_CONTACT` overrides) |

**Who writes: the person at the CLI** (`datafeeder providers|domains|watch|contact ...`, actor `user:cli`, every change a
`settings_history` row). **There is no write API by design.** Nothing is enabled by default and there is no default interval;
the shipped example (`cboe`) is labelled "example, not a recommendation".

## 11. How to add a symbol

1. `datafeeder watch add SYMBOL...`
2. Make sure a provider is enabled with an interval and its host is allowed (`providers enable cboe --interval S`,
   `domains allow cdn-api.cboe.com`).
3. `datafeeder collect once SYMBOL` (or wait for the next tick), then `datafeeder bars SYMBOL`, `GET /v1/bars/SYMBOL`.

## 12. Stability

This is **v1**. Within `/v1` changes are additive only: new routes, new optional query parameters, new response fields.
Existing routes, parameters, field names, `code` values and status codes will not be removed or change meaning; a breaking
change would be `/v2`. Consumers must ignore response fields they do not know. `reason` text is not part of the contract.
The token shape is not part of the contract; treat a token as an opaque string. Planned additive changes: more `timeframe`
values, a per-bar `source`.
