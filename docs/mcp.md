# datafeeder MCP server and skill

`datafeeder mcp` is an MCP server on stdio for agents that need to **read** the stored prices. It is a thin wrapper over
the REST API (`datafeeder_api.md`): every tool is one GET route, so it can do nothing the REST API cannot, and the REST API
has no write route. Providers, domains, the watchlist, ticker lists, levels and tokens are CLI-only and are not reachable by any agent.

Code: `src/datafeeder/mcp_server.py` (server), `src/datafeeder/cli.py` (`mcp` command). Skill: `skills/datafeeder/SKILL.md`.
Tests: `tests/test_mcp_server.py` (mocked HTTP, the real API on loopback, and a real stdio subprocess).

## Install and token

    .venv/bin/pip install -e '.[mcp]'                       # adds the pinned `mcp` package (core works without it)
    datafeeder start                                         # the daemon the tools talk to
    datafeeder tokens create mcp --ttl 30d --file ~/.datafeeder/secrets/mcp.token     # mode 600, not printed; max 90 days

The server reads the token once from the file (`--token-file`, default `<home>/secrets/mcp.token`), sends it only in
the `Authorization` header, and never returns it or puts it in an error. It talks to `http://127.0.0.1:<instance port>`
(`--api-url` to override). Keep the token file outside any repo. Rotate or renew it with `tokens rotate`; the file is
not overwritten by `tokens create --file`, remove it first.

## Register it with an agent host

Claude Code (`.mcp.json` or `claude mcp add`):

    claude mcp add datafeeder -- /path/to/DataFeeder/.venv/bin/datafeeder mcp

For a non-default home or instance add `--home DIR --instance NAME` **before** `mcp`:
`datafeeder --home ~/.trading --instance paper mcp`. Copy `skills/datafeeder/` into the host's skills folder so the
agent learns how to read the results.

## Tools

| Tool | REST route | Arguments |
|---|---|---|
| `get_bars` | `GET /v1/bars/{symbol}` | `symbol`, `timeframe` (`1d`), `start`, `end` (YYYY-MM-DD), `limit` 1-5000 (last N), `asof` (UTC `YYYY-MM-DDTHH:MM:SSZ`, point-in-time view) |
| `get_many_bars` | `GET /v1/bars` | `symbols` (list of 1-100), same range arguments incl. `asof`; `limit` is per symbol |
| `get_quote` | `GET /v1/quotes/{symbol}` | `symbol` |
| `list_symbols` | `GET /v1/symbols` | none |
| `get_adjustments` | `GET /v1/adjustments` | `symbol` (optional), `limit` 1-5000 |
| `list_lists` | `GET /v1/lists` | none |
| `get_list` | `GET /v1/lists/{name}` | `name`, `history` (bool: also removed members) |
| `list_levels` | `GET /v1/levels` | none |
| `list_futures` | `GET /v1/futures` | none (instruments, collected contracts, today's front, roll days, schedule) |
| `list_lookups` | `GET /v1/lookup` | none (symbols fetched once with `datafeeder lookup`: `last_bar`, `looked_up_at`, live `maintained`) |
| `get_earnings` | `GET /v1/earnings` | `symbol`, `from_date` (YYYY-MM-DD, required), `to_date` (optional, at most 366 days later; the default) |
| `get_datafeeder_health` | `GET /v1/health` | none |

Symbols accept stock tickers and futures: `ES:FUT:2026-12` (a stored raw contract) and `ES:FUT:front` (resolved on read to the current front
contract; the reply's `resolved_symbol` says which; refused with `front_unresolved` until the person sets roll days at the CLI). The colons are
percent-encoded in the path by the tool. Futures data has `quality` `unofficial` (e.g. the `yahoo` adapter, front contract only) or `delayed`, never real time.

A test checks that every REST route has a tool or a written reason in `NOT_EXPOSED` (currently none is hidden), so a new
route cannot appear unnoticed.

## Safety properties

- Read-only: no tool writes; none touches providers, domains, the watchlist, lists, levels, tokens or `market.db` directly.
- Prices are numbers, so nothing needs quarantine today. The only key marked untrusted is a provider-health `detail`
  (`{"untrusted": true, "text": ...}`); no route returns one yet, the marking is there so a future route cannot leak it bare.
- Arguments are validated twice: by the tool (limit range, dates, symbol list size, timeframe via the schema) and by the
  REST API (symbols, ranges, unknown parameters). Path parts are URL-quoted, so a symbol cannot change the route.
- The token never appears in results or errors; errors carry only HTTP status, `code`, `reason` and `rule`.
- stdout belongs to the protocol; CLI messages from `datafeeder mcp` go to stderr.
- Rate and failure limits of the REST API apply (120 requests a minute per token).
- Every reply carries `quality` and `as_of`; the server instructions and the skill say delayed data is not for execution.

## Not done

- No streaming or subscriptions: an agent polls (and the data only changes at the collection interval).
- No intraday timeframes; the tools accept only `1d`.
