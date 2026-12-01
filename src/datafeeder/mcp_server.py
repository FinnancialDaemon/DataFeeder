"""MCP stdio server for agents that read market prices from datafeeder (`datafeeder mcp`).

A thin, read-only wrapper over the REST API (docs/datafeeder_api.md): every tool is one GET route. There is no tool that
changes anything (the REST API has no write route; providers, domains, the watchlist, lists, levels and tokens are CLI-only). Prices
are numbers, so the only text marked untrusted is a provider-health `detail` (no current route returns one; the
marking is kept so a future route cannot leak it bare). The token is read once from a file, sent only in the
Authorization header and never appears in a result or an error. stdout belongs to the protocol: no prints.

Needs the optional dependency `mcp` (pip install -e '.[mcp]'); the rest of datafeeder works without it.
"""
import json
import re
from typing import Literal
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote

import httpx

TIMEOUT = 10.0
UNTRUSTED_KEYS = frozenset({"detail"})
MAX_LIMIT = 5000
MAX_SYMBOLS = 100
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")


@dataclass(frozen=True)
class Tool:
    name: str
    path: str            # REST path template (all GET)


TOOLS = (
    Tool("get_bars", "/v1/bars/{symbol}"),
    Tool("get_many_bars", "/v1/bars"),
    Tool("get_quote", "/v1/quotes/{symbol}"),
    Tool("list_symbols", "/v1/symbols"),
    Tool("get_adjustments", "/v1/adjustments"),
    Tool("list_lists", "/v1/lists"),
    Tool("get_list", "/v1/lists/{name}"),
    Tool("list_levels", "/v1/levels"),
    Tool("list_futures", "/v1/futures"),
    Tool("list_lookups", "/v1/lookup"),
    Tool("get_earnings", "/v1/earnings"),
    Tool("get_datafeeder_health", "/v1/health"),
)
BY_NAME = {t.name: t for t in TOOLS}

# REST routes with no tool, with the reason (a test checks that every route has a tool or is listed here).
NOT_EXPOSED: dict = {
    "/v1/earnings/calendar": "Market-wide earnings calendar window for the deterministic Stage-1 earnings filter (`analysts radar earnings`), not an agent tool (agents check one symbol's report dates with get_earnings).",
}

def mark_untrusted(value, key=None):
    """Wrap every text under an UNTRUSTED_KEYS key as {"untrusted": true, "text": ...}."""
    if isinstance(value, dict):
        return {k: mark_untrusted(v, k) for k, v in value.items()}
    if isinstance(value, list):
        return [mark_untrusted(v, key) for v in value]
    if key in UNTRUSTED_KEYS and isinstance(value, str) and value:
        return {"untrusted": True, "text": value}
    return value


def _tool_error(message):
    from mcp.server.mcpserver.exceptions import ToolError
    return ToolError(message)


class RestClient:
    """Thin GET caller holding the token; its errors never contain it."""

    def __init__(self, base_url, token, transport=None):
        self._base = base_url.rstrip("/")
        self._token = token
        self._transport = transport

    def get(self, path, params=None):
        headers = {"Authorization": f"Bearer {self._token}"}
        try:
            with httpx.Client(timeout=TIMEOUT, transport=self._transport, trust_env=False) as client:
                response = client.get(self._base + path, headers=headers, params=params)
        except httpx.HTTPError as e:
            raise _tool_error(f"datafeeder unreachable ({e.__class__.__name__})") from None
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if not isinstance(payload, dict):
            payload = {"reason": f"unexpected reply (HTTP {response.status_code})"}
        if response.status_code >= 400:
            refusal = {k: payload.get(k) for k in ("code", "reason", "rule")}
            raise _tool_error(f"datafeeder refused (HTTP {response.status_code}): {json.dumps(refusal)}")
        return payload


def read_token(path):
    try:
        token = Path(path).read_text().strip()
    except OSError as e:
        raise SystemExit(f"mcp: cannot read token file ({e.__class__.__name__})") from None
    if not token:
        raise SystemExit("mcp: token file is empty")
    if len(token.split()) != 1:
        raise SystemExit("mcp: the token file must hold exactly one token on one line")
    return token


def _limit(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= MAX_LIMIT:
        raise _tool_error(f"limit must be a whole number from 1 to {MAX_LIMIT}")
    return value


def _day(value, name):
    if value is None:
        return None
    if not isinstance(value, str) or not DATE_RE.match(value):
        raise _tool_error(f"{name} must be a date as YYYY-MM-DD")
    return value


ASOF_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|\+00:00)\Z")


def _asof(value):
    if value is None:
        return None
    if not isinstance(value, str) or not ASOF_RE.match(value):
        raise _tool_error("asof must be a UTC time as YYYY-MM-DDTHH:MM:SSZ")
    return value


def _need(name):
    raise _tool_error(f"{name} is required (YYYY-MM-DD)")


def _path(template, **parts):
    return template.format(**{k: quote(str(v), safe="") for k, v in parts.items()})


def build_server(rest: RestClient, name: str = "datafeeder"):
    from mcp.server.mcpserver import MCPServer
    server = MCPServer(name, instructions=(
        "Read-only access to stored market prices: daily OHLCV bars and the last quote snapshot per symbol. Every reply "
        "carries `quality` (\"delayed\" for delayed data such as Cboe, about 15 minutes late: research grade, not for "
        "execution) and `as_of`. An empty bar list means nothing is stored for that symbol, not that it has no market. "
        "Futures (ES, NQ, ...) use symbols like ES:FUT:2026-12 (a contract) or ES:FUT:front (resolved on read to the current "
        "front contract; see list_futures); their `quality` is `unofficial` or `delayed`, never real time. "
        "Earnings report dates the person collected are read with get_earnings (only what was collected is there). "
        "There are no indicators, scores or news here and no tool changes anything."))

    def go(tool_name, *, query=None, **parts):
        t = BY_NAME[tool_name]
        params = {k: v for k, v in (query or {}).items() if v is not None}
        return json.dumps(mark_untrusted(rest.get(_path(t.path, **parts), params or None)))

    @server.tool()
    def get_bars(symbol: str, timeframe: Literal["1d"] = "1d", start: str | None = None, end: str | None = None,
                 limit: int | None = None, asof: str | None = None) -> str:
        """Stored bars of one symbol (e.g. NVDA, or a futures contract ES:FUT:2026-12, or ES:FUT:front for the current front
        contract: the reply names it in `resolved_symbol`; front is an error when the person has not set roll days), oldest first: ts (ISO date for 1d), open, high, low, close, volume.
        `start` and `end` are inclusive dates YYYY-MM-DD. With `limit` (1-5000) you get the LAST `limit` bars of the
        range. With `asof` (UTC time YYYY-MM-DDTHH:MM:SSZ) you get the point-in-time view: the latest version of each bar
        this feeder had stored by then, with its `ingest_time` and `source`; bars first stored later are absent. Only
        timeframe 1d exists. An unknown symbol gives an empty list. Returns JSON text."""
        return go("get_bars", symbol=symbol, query={"timeframe": timeframe, "start": _day(start, "start"),
                                                    "end": _day(end, "end"), "limit": _limit(limit),
                                                    "asof": _asof(asof)})

    @server.tool()
    def get_many_bars(symbols: list[str], timeframe: Literal["1d"] = "1d", start: str | None = None,
                      end: str | None = None, limit: int | None = None, asof: str | None = None) -> str:
        """Bars of 1-100 symbols in one call: {"bars": {"NVDA": [...], "SOXX": [...]}}; same range rules as get_bars
        (`limit` applies per symbol; `asof` as in get_bars). A symbol with nothing stored maps to an empty list. Returns JSON text."""
        if not isinstance(symbols, list) or not 1 <= len(symbols) <= MAX_SYMBOLS or not all(isinstance(s, str) and s.strip() for s in symbols):
            raise _tool_error(f"symbols must be a list of 1 to {MAX_SYMBOLS} non-empty symbols")
        if any("," in s for s in symbols):
            raise _tool_error("each symbol is one entry: no commas inside a symbol")
        return go("get_many_bars", query={"symbols": ",".join(s.strip() for s in symbols), "timeframe": timeframe,
                                          "start": _day(start, "start"), "end": _day(end, "end"), "limit": _limit(limit),
                                          "asof": _asof(asof)})

    @server.tool()
    def get_quote(symbol: str) -> str:
        """The last stored quote snapshot of one symbol (stock, ES:FUT:2026-12 or ES:FUT:front; futures quotes are
        stored in `quotes` with `unofficial` or `delayed` quality): ts, source, price, bid, ask, volume, prev_close. Delayed data
        is labelled in `quality`. A symbol with no quote is an error (not found). Returns JSON text."""
        return go("get_quote", symbol=symbol)

    @server.tool()
    def list_symbols() -> str:
        """Every symbol with stored data: number of daily bars, first and last bar date, last quote time. Use it to see
        what is covered and how fresh it is. Returns JSON text."""
        return go("list_symbols")

    @server.tool()
    def get_adjustments(symbol: str | None = None, limit: int | None = None) -> str:
        """Re-adjustments the feeder detected (a split makes the provider rewrite a symbol's whole history), newest
        first: symbol, detected_at, anchor_ts, old_close, new_close, ratio (old/new close: about 4.0 for a 4:1 split,
        about 0.1 for a 1:10 reverse split), tolerance, bars_rewritten. Use it to know that bars before detected_at
        were on another scale (asof reads show the old version). Optional `symbol` and `limit` (1-5000). Returns JSON text."""
        return go("get_adjustments", query={"symbol": symbol, "limit": _limit(limit)})

    @server.tool()
    def list_lists() -> str:
        """The user's named ticker lists (favorites, portfolios, semis, ...): name, the level it is assigned to (or null),
        description and member count. `default` (legacy: true) is the older flat watchlist. A symbol may be in several
        lists. Returns JSON text."""
        return go("list_lists")

    @server.tool()
    def get_list(name: str, history: bool = False) -> str:
        """One list: its active `symbols`, and `members` with added_at (and removed_at when `history` is true, which also
        returns members that were removed). Unknown list is an error (not found). Returns JSON text."""
        return go("get_list", name=name, query={"history": "true" if history else None})

    @server.tool()
    def list_levels() -> str:
        """The collection levels (data granularities): provider, kind (bars or quotes), timeframe, interval_s, max_symbols,
        the lists assigned to it and `symbols`, the union of those lists collected once per cycle. `collecting` says whether
        it runs now; if not, `not_collecting_because` says why (no level interval, provider not enabled, no symbols). `warnings` lists collecting levels that fetch the same data twice. A symbol in
        lists of different levels is collected at each level (different kind or rate). Returns JSON text."""
        return go("list_levels")

    @server.tool()
    def list_futures() -> str:
        """The futures set-up the person chose at the CLI: per root (ES, NQ, ...) its contract spec (months, multiplier, expiry
        rule, time zone, session text), the contracts being collected with their expiry dates and, when roll days are set, today's
        front contract; `roll_days` (null = not set, so `ROOT:FUT:front` is refused), the fetch `schedule`, `collecting` and why not.
        Futures symbols: `ES:FUT:2026-12` is a stored raw contract; `ES:FUT:front` is resolved on read to the current front contract
        (the reply says which one) and is NOT a continuous series. Futures data is `unofficial` or `delayed`, never real time and not
        for execution. Returns JSON text."""
        return go("list_futures")

    @server.tool()
    def list_lookups() -> str:
        """Symbols the person fetched ONCE with `datafeeder lookup` (not in any list or level): last_bar, looked_up_at,
        maintained=false (nobody refreshes them), delayed quotes. Read their bars with get_bars. Starting a lookup is CLI-only."""
        return go("list_lookups")

    @server.tool()
    def get_earnings(symbol: str, from_date: str, to_date: str | None = None) -> str:
        """Stored earnings report dates of ONE stock (e.g. NVDA), to check whether a holding window crosses a report (gap risk).
        `from_date` (YYYY-MM-DD) is required; `to_date` is optional, at most 366 days later (the default). Items, by report_date:
        report_date, period_end (fiscal period end), timing (before_market | after_market | unknown), estimate, actual, currency,
        fetched_at, confirmed (false: the latest collection did not confirm that date, moved or cancelled; say so), moved_to
        (the date that report was then placed at, when known; itself not confirmed).
        `next_report_date` is the first stored report on or after today, or null; `next_report_confirmed` false: say that date
        is not confirmed; `next_report_moved_to`: a new date known for the next report (of that row, or of an earlier report
        moved before it), say it too, also when `next_report_date` is null. Only what the person collected
        (`datafeeder earnings collect`) is stored: an empty window is not proof of no report, and a symbol with nothing stored
        is an error (not found); check fetched_at for staleness. Dates can move. Returns JSON text."""
        return go("get_earnings", query={"symbol": symbol, "from": _day(from_date, "from_date") or _need("from_date"),
                                         "to": _day(to_date, "to_date")})

    @server.tool()
    def get_datafeeder_health() -> str:
        """Is the feeder up: status, how many providers have run, how many are failing. Returns JSON text."""
        return go("get_datafeeder_health")

    return server


def run_stdio(api_url, token_file, *, transport=None, serve=True):
    """Build the server from a token file and the API URL; serve it on stdio (serve=False returns it, for tests)."""
    token = read_token(token_file)
    server = build_server(RestClient(api_url, token, transport=transport))
    if not serve:
        return server
    server.run("stdio")
    return 0
