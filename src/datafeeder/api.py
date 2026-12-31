"""datafeeder REST API v1 (docs/datafeeder.md, docs/datafeeder_api.md): read-only market prices, served from `market.db`.

`FeederApp(ctx).handle(method, path, headers, body, client)` is the whole API as a function (testable without a socket);
`make_server(ctx)` puts it behind a stdlib HTTP server. Rules that no route can bypass:
  * there is NO write route: every route is GET, anything else is 405 (handlers only call store readers);
  * a route's scope (`read`) is checked before its handler runs, through `AuthStore.verify`;
  * every refusal is `{code, reason, rule}` (same shape as NewsFeeder's); every response carries `as_of`, `provider`
    (always "datafeeder") and `quality` ("delayed" for data from a delayed provider, else "n/a"); every authenticated
    call is audited (token id, endpoint, status);
  * failed-token attempts are throttled per address, calls per token; no exception text reaches a client;
  * unknown query parameters are refused; a bind beyond loopback is refused without TLS.
The store, the clock and the auth database are injected.
"""
from __future__ import annotations

import ipaddress
import json
import re
import ssl
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from datafeeder import earnings as earnings_mod
from datafeeder import futures as futures_mod
from datafeeder import lists as lists_mod
from datafeeder import lookup as lookup_mod
from datafeeder.auth import AuthStore
from datafeeder.clock import Clock
from datafeeder.errors import AuthError, ConfigError
from datafeeder.fetch import SYMBOL_RE
from datafeeder.providers import ADAPTERS, quality_of
from datafeeder.store import fmt_time

API_PREFIX = "/v1"
PROVIDER = "datafeeder"
SCOPE = "read"
MAX_BODY = 4 * 1024                # no route takes a body; anything bigger is refused unread
REQUEST_TIMEOUT = 10
RATE_PER_MINUTE = 120              # per token
FAILURES_PER_MINUTE = 10           # failed token attempts per client address before it is blocked for the window
TIMEFRAMES = ("1d",)
MAX_LIMIT = 5000
MAX_BATCH_SYMBOLS = 100
MAX_BATCH_BARS = 200_000           # rows in one batch answer; over it the caller must narrow with start/limit
BAR_PARAMS = {"timeframe", "start", "end", "limit", "asof"}
BAR_FIELDS = ("ts", "open", "high", "low", "close", "volume")
QUOTE_FIELDS = ("symbol", "ts", "source", "price", "bid", "ask", "volume", "prev_close")
ADJUSTMENT_FIELDS = ("symbol", "timeframe", "detected_at", "source", "anchor_ts", "old_close", "new_close", "ratio",
                     "tolerance", "bars_rewritten")
SYMBOL_ROW_FIELDS = ("symbol", "bars", "first_bar", "last_bar", "last_quote")
EARNINGS_FIELDS = earnings_mod.ITEM_FIELDS
EARNINGS_CALENDAR_FIELDS = earnings_mod.CALENDAR_FIELDS
MAX_EARNINGS_DAYS = 366            # widest from..to window of /v1/earnings (also the default when `to` is omitted)
MAX_EARNINGS_ITEMS = 400           # row cap (a 367-day window holds at most 367 report dates of one symbol)
MAX_EARNINGS_CALENDAR_DAYS = 93    # widest from..to window of /v1/earnings/calendar
MAX_EARNINGS_CALENDAR_LIMIT = 5000
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")
RULE = "datafeeder request validation"


class ApiError(Exception):
    """An answer the API gives instead of a result: HTTP status plus the structured refusal."""

    def __init__(self, status: int, code: str, reason: str, rule: str, extra: dict | None = None):
        super().__init__(reason)
        self.status, self.code, self.reason, self.rule, self.extra = status, code, reason, rule, extra or {}

    def body(self) -> dict:
        return {"code": self.code, "reason": self.reason, "rule": self.rule, **self.extra}


def _fail(status, code, reason, rule, **extra):
    raise ApiError(status, code, reason, rule, extra)


@dataclass
class Response:
    status: int
    body: dict | None = None
    headers: dict = field(default_factory=dict)


MAX_WINDOW_KEYS = 4096      # mechanism bound on remembered throttle keys


class _Window:
    """Counts events per key inside a sliding window, on the injected clock."""

    def __init__(self, clock: Clock, seconds: int = 60):
        self.clock, self.seconds = clock, seconds
        self._hits: dict = defaultdict(deque)
        self._lock = threading.Lock()

    def _trim(self, key):
        edge = self.clock.now() - timedelta(seconds=self.seconds)
        hits = self._hits[key]
        while hits and hits[0] <= edge:
            hits.popleft()
        return hits

    def count(self, key) -> int:
        with self._lock:
            if key not in self._hits:
                return 0
            hits = self._trim(key)
            if not hits:
                del self._hits[key]
            return len(hits)

    def add(self, key) -> int:
        with self._lock:
            hits = self._trim(key)
            hits.append(self.clock.now())
            if len(self._hits) > MAX_WINDOW_KEYS:      # keys never repeat for random tokens: forget the expired ones
                for k in [k for k in self._hits if k != key and not self._trim(k)]:
                    del self._hits[k]
            return len(hits)


@dataclass
class FeederContext:
    """What the API needs, injected: a MarketStore (opened by the daemon), the auth database, the clock."""
    store: object
    auth_db: object
    clock: Clock
    rate_per_minute: int = RATE_PER_MINUTE
    failures_per_minute: int = FAILURES_PER_MINUTE
    ready: object = None          # optional callable() -> bool: False when the scheduler thread died (the daemon sets it)


@dataclass(frozen=True)
class Route:
    method: str
    template: str
    handler: str
    scope: str | None            # None = public
    pattern: re.Pattern = field(default=None, compare=False, repr=False)

    def describe(self) -> dict:
        return {"method": self.method, "path": self.template, "scope": self.scope}


def _route(method, template, handler, scope) -> Route:
    regex = re.sub(r"\{(\w+)\}", lambda m: f"(?P<{m.group(1)}>[^/]+)", template)
    return Route(method, template, handler, scope, re.compile(f"^{regex}$"))


P = API_PREFIX
ROUTES = (        # all GET: the API has no write route
    _route("GET", f"{P}/health", "health", None),
    _route("GET", f"{P}/symbols", "symbols", SCOPE),
    _route("GET", f"{P}/bars", "many_bars", SCOPE),
    _route("GET", f"{P}/bars/{{symbol}}", "bars", SCOPE),
    _route("GET", f"{P}/quotes/{{symbol}}", "quote", SCOPE),
    _route("GET", f"{P}/adjustments", "adjustments", SCOPE),
    _route("GET", f"{P}/lists", "lists", SCOPE),
    _route("GET", f"{P}/lists/{{name}}", "list_one", SCOPE),
    _route("GET", f"{P}/levels", "levels", SCOPE),
    _route("GET", f"{P}/futures", "futures", SCOPE),
    _route("GET", f"{P}/lookup", "lookups", SCOPE),
    _route("GET", f"{P}/earnings", "earnings", SCOPE),
    _route("GET", f"{P}/earnings/calendar", "earnings_calendar", SCOPE),
)
QUALITY_RANK = {"realtime": 0, "official": 1, "n/a": 1, "delayed": 2, "unofficial": 3}     # worst wins when one answer mixes sources


def _futures_quality(q: str) -> str:
    """A futures answer is never better than `delayed`, whatever the provider declares (no real time, no execution grade);
    an unknown provider or `n/a` counts as `unofficial`."""
    return q if q in ("delayed", "unofficial") else "delayed" if q == "realtime" else "unofficial"


def _worst(qualities) -> str:
    return max(qualities, key=lambda q: QUALITY_RANK.get(q, QUALITY_RANK["unofficial"]), default="n/a")


def _unknown(query, allowed):
    extra = sorted(set(query) - set(allowed))
    if extra:
        _fail(422, "unknown_parameter", f"unknown parameter: {', '.join(extra)}", RULE)


def _symbol(value: str) -> str:
    """A stock symbol (unchanged rule) or a futures symbol: ROOT:FUT:YYYY-MM (a raw contract) or ROOT:FUT:front (alias)."""
    symbol = value.strip().upper()
    future = futures_mod.normalize(value)
    if future is not None:
        return future
    if not SYMBOL_RE.match(symbol):
        _fail(422, "invalid_field", "symbol must be 1-10 characters: a letter, then letters, digits, '.' or '-', or a Cboe index: '_' and 1-6 letters (_VIX) "
              "(or a futures symbol: ROOT:FUT:YYYY-MM or ROOT:FUT:front)", RULE)
    return symbol


def _day(query, name):
    raw = query.get(name)
    if raw is None:
        return None
    try:
        if not DATE_RE.match(raw):
            raise ValueError
        date.fromisoformat(raw)
    except ValueError:
        _fail(422, "invalid_field", f"{name} must be a date as YYYY-MM-DD", RULE)
    return raw


ASOF_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|\+00:00)\Z")


def _asof(query):
    """`asof`: an ISO UTC instant (YYYY-MM-DDTHH:MM:SS[.ffffff]Z or +00:00), normalised to the store's time text."""
    raw = query.get("asof")
    if raw is None:
        return None
    try:
        if not ASOF_RE.match(raw):
            raise ValueError
        return fmt_time(datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc))
    except ValueError:
        _fail(422, "invalid_field", "asof must be a UTC time as YYYY-MM-DDTHH:MM:SSZ", RULE)


def _bar_args(query) -> dict:
    """Validated timeframe/start/end/limit of the two bars routes."""
    timeframe = query.get("timeframe", "1d")
    if timeframe not in TIMEFRAMES:
        _fail(422, "invalid_field", f"timeframe must be one of {', '.join(TIMEFRAMES)}", RULE)
    start, end = _day(query, "start"), _day(query, "end")
    if start and end and start > end:
        _fail(422, "invalid_field", "start is after end", RULE)
    limit = None
    if "limit" in query:
        raw = query["limit"]
        if not (raw.isascii() and raw.isdecimal()) or not 1 <= int(raw) <= MAX_LIMIT:
            _fail(422, "invalid_field", f"limit must be a whole number from 1 to {MAX_LIMIT}", RULE)
        limit = int(raw)
    return {"timeframe": timeframe, "start": start, "end": end, "limit": limit, "asof": _asof(query)}


def _bar(row) -> dict:
    return {k: row[k] for k in BAR_FIELDS + (("ingest_time", "source") if "ingest_time" in row else ())}


def _read(store, symbol, a):
    if a["asof"] is not None:
        return store.read_bars_asof(symbol, a["timeframe"], a["asof"], a["start"], a["end"], a["limit"])
    return store.read_bars(symbol, a["timeframe"], a["start"], a["end"], a["limit"])


def _pit(a) -> dict:
    return {"asof": a["asof"], "point_in_time": True} if a["asof"] is not None else {}


class FeederApp:
    def __init__(self, ctx: FeederContext):
        self.ctx = ctx
        self._rate = _Window(ctx.clock)
        self._failures = _Window(ctx.clock)

    @staticmethod
    def route_table() -> list[dict]:
        return [r.describe() for r in ROUTES]

    # ---- entry point ------------------------------------------------------------------------------
    def handle(self, method: str, raw_path: str, headers: dict, body: bytes = b"", client: str = "-") -> Response:
        headers = {k.lower(): v for k, v in headers.items()}
        url = urlparse(raw_path)
        query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        try:
            route, params = self._match(method, url.path)
            if len(body) > MAX_BODY:
                _fail(413, "body_too_large", f"bodies are limited to {MAX_BODY} bytes", "datafeeder size limits")
            response = self._run(route, params, query, headers, client)
        except ApiError as e:
            response = Response(e.status, e.body())
            if e.status == 405:
                response.headers["Allow"] = response.body.pop("allow")
        except Exception:  # noqa: BLE001 - deliberately generic: no exception text, path or SQL reaches a client
            response = Response(500, {"code": "internal_error", "reason": "internal error", "rule": "-"})
        return self._decorate(response)

    def _decorate(self, response: Response) -> Response:
        if response.body is not None:
            response.body = {"as_of": self.ctx.clock.now().isoformat(), "provider": PROVIDER, "quality": "n/a",
                             **response.body}
        response.headers.setdefault("Cache-Control", "no-store")
        return response

    def _match(self, method, path):
        allowed = []
        for route in ROUTES:
            m = route.pattern.match(path)
            if m:
                if route.method == method:
                    return route, {k: unquote(v) for k, v in m.groupdict().items()}
                allowed.append(route.method)
        if allowed:
            _fail(405, "method_not_allowed", f"{method} is not allowed here (the datafeeder API is read-only)",
                  "datafeeder routes", allow=", ".join(allowed))
        _fail(404, "not_found", "no such route", "datafeeder routes")

    # ---- authentication, rate limit, audit ----------------------------------------------------------
    def _run(self, route, params, query, headers, client) -> Response:
        if route.scope is None:
            return self._call(route, params, query)
        token = self._bearer(headers)
        if token is None:      # a call with no token is not a guess at a secret: refused, never counted, never throttled
            _fail(401, "unauthenticated", "a bearer token is required", "datafeeder tokens")
        # The throttle counts failed verifications per (address, presented token prefix), so on loopback one client with a wrong
        # token cannot lock out the others (they present other tokens). The prefix holds the public id, never the secret.
        key = f"{client}|{token[:24]}"
        if self._failures.count(key) >= self.ctx.failures_per_minute:
            _fail(429, "too_many_failures", "too many failed attempts with this token; wait a minute",
                  "datafeeder tokens")
        store = AuthStore(self.ctx.auth_db, self.ctx.clock)
        try:
            info = self._verify(store, token, route, key)
            status = 500
            try:
                if self._rate.add(info.id) > self.ctx.rate_per_minute:
                    _fail(429, "rate_limited", "too many requests for this token; wait a minute", "datafeeder rate limits")
                response = self._call(route, params, query)
                status = response.status
                return response
            except ApiError as e:
                status = e.status
                raise
            finally:
                store.audit_call(info, f"{route.method} {route.template}", status)
        finally:
            store.close()

    @staticmethod
    def _bearer(headers):
        scheme, _, value = headers.get("authorization", "").partition(" ")
        return value.strip() if scheme.lower() == "bearer" and value.strip() else None

    def _verify(self, store, token, route, client):
        try:
            return store.verify(token, required_scope=route.scope)
        except AuthError as e:
            message = str(e)
            if message.startswith("missing scope"):
                store.audit_denied(e, f"{route.method} {route.template}", 403)
                _fail(403, "forbidden", message, "datafeeder tokens")
            if message in ("token revoked", "token expired"):
                _fail(401, "unauthenticated", message, "datafeeder tokens")
            self._failures.add(client)
            _fail(401, "unauthenticated", message, "datafeeder tokens")

    def _call(self, route, params, query) -> Response:
        result = getattr(self, f"_h_{route.handler}")(params, query)
        return result if isinstance(result, Response) else Response(200, result)

    # ---- handlers ---------------------------------------------------------------------------------
    def _quality(self, source=None) -> str:
        """"The quality of the data. A quote knows its source; bars do not store one, so they take the worst quality (QUALITY_RANK:
        unofficial over delayed over official/n/a) of the providers that have run; "n/a" when none has."""
        if source is not None:
            return quality_of(source)
        names = {r["source"] for r in self.ctx.store.source_health()}
        qualities = {quality_of(n) for n in names if n in ADAPTERS}
        for n in names:                  # a level's health row is "level:NAME"; its quality is its provider's
            level = lists_mod.get_level(self.ctx.store, n[6:]) if n.startswith("level:") else None
            adapter = lists_mod.provider_adapter(self.ctx.store, level["provider"]) if level else None
            if adapter:
                qualities.add(quality_of(adapter))
        return _worst(sorted(qualities))      # QUALITY_RANK: worst wins; "n/a" only when no provider has run

    def _future_quality(self, stored: str) -> str:
        """Quality of a futures symbol's data: its provider's, never better than `unofficial` when the provider is unknown."""
        store = self.ctx.store
        sources = [s for s in (store.last_bar_source(stored, "1d"), (store.last_quote(stored) or {}).get("source")) if s]
        return _worst([_futures_quality(quality_of(s)) for s in sources] or ["unofficial"])

    def _resolve(self, symbol: str) -> tuple[str, dict]:
        """(the symbol to read from the store, extra response fields). A futures alias is resolved now, on read; nothing is stored under it."""
        if not futures_mod.is_future(symbol):
            return symbol, {}
        try:
            r = futures_mod.resolve(self.ctx.store, symbol, self.ctx.clock.now())
        except futures_mod.FrontUnresolved as e:
            _fail(409, e.code, str(e), "datafeeder futures roll rule")
        except futures_mod.FuturesError as e:
            _fail(404 if e.code == "not_found" else 422, e.code, str(e), "datafeeder futures instruments")
        if r["alias"] is None:
            return r["symbol"], {}
        return r["symbol"], {"resolved_symbol": r["symbol"], "resolved_on": r["resolved_on"], "roll_days": r["roll_days"],
                             "resolved_expiry": r["expiry"]}

    def _bars_quality(self, stored: str, rows) -> str:
        """Stocks: as before. Futures: the worst quality among the providers that logged the bars returned (so an old range
        written by an unofficial source is not relabelled by newer bars from a better one); no rows: the newest source."""
        if not futures_mod.is_future(stored):
            return self._quality()
        if not rows:
            return self._future_quality(stored)
        sources = self.ctx.store.bar_sources(stored, "1d", rows[0]["ts"], rows[-1]["ts"])
        return _worst([_futures_quality(quality_of(s)) for s in sources] or ["unofficial"])

    def _h_health(self, params, query):
        """Public liveness: no symbol, no provider name, no error text."""
        if self.ctx.ready is not None and not self.ctx.ready():
            _fail(503, "not_ready", "the scheduler is not running", "datafeeder liveness")
        rows = self.ctx.store.source_health()
        failing = sum(1 for r in rows if not r.get("ok", True))
        return {"status": "ready", "providers": len(rows), "failing": failing}

    def _h_symbols(self, params, query):
        _unknown(query, set())
        rows = [{k: r.get(k) for k in SYMBOL_ROW_FIELDS} for r in self.ctx.store.summary()]
        return {"symbols": rows, "quality": _worst([self._quality()] + [self._future_quality(r["symbol"]) for r in rows
                                                                         if futures_mod.is_future(r["symbol"])])}

    def _h_bars(self, params, query):
        _unknown(query, BAR_PARAMS)
        symbol = _symbol(params["symbol"])
        a = _bar_args(query)
        stored, extra = self._resolve(symbol)
        rows = _read(self.ctx.store, stored, a)
        return {"symbol": symbol, **extra, "timeframe": a["timeframe"], **_pit(a), "bars": [_bar(r) for r in rows],
                "quality": self._bars_quality(stored, rows)}

    def _h_many_bars(self, params, query):
        _unknown(query, BAR_PARAMS | {"symbols"})
        raw = query.get("symbols", "")
        parts = [p for p in raw.split(",")]
        if not raw.strip() or any(not p.strip() for p in parts):
            _fail(422, "invalid_field", "symbols must be a comma-separated list of symbols (no empty entries)", RULE)
        symbols = list(dict.fromkeys(_symbol(p) for p in parts))
        if len(symbols) > MAX_BATCH_SYMBOLS:
            _fail(422, "invalid_field", f"at most {MAX_BATCH_SYMBOLS} symbols per request", RULE)
        a = _bar_args(query)
        out, total, resolved, qualities = {}, 0, {}, [self._quality()]
        for sym in symbols:
            stored, extra = self._resolve(sym)
            if extra:
                resolved[sym] = stored
            rows = _read(self.ctx.store, stored, a)
            if futures_mod.is_future(sym):
                qualities.append(self._bars_quality(stored, rows))
            out[sym] = [_bar(r) for r in rows]
            total += len(out[sym])
            if total > MAX_BATCH_BARS:
                _fail(422, "invalid_field", f"the answer would exceed {MAX_BATCH_BARS} bars; narrow it with start, end or limit", RULE)
        body = {"timeframe": a["timeframe"], **_pit(a), "bars": out, "quality": _worst(qualities)}
        if resolved:
            body["resolved"] = resolved
        return body

    def _h_adjustments(self, params, query):
        _unknown(query, {"symbol", "limit"})
        symbol = _symbol(query["symbol"]) if "symbol" in query else None
        extra = {}
        if symbol is not None:
            symbol, extra = self._resolve(symbol)
        limit = None
        if "limit" in query:
            raw = query["limit"]
            if not (raw.isascii() and raw.isdecimal()) or not 1 <= int(raw) <= MAX_LIMIT:
                _fail(422, "invalid_field", f"limit must be a whole number from 1 to {MAX_LIMIT}", RULE)
            limit = int(raw)
        rows = self.ctx.store.read_adjustments(symbol, limit)
        return {**extra, "adjustments": [{k: r[k] for k in ADJUSTMENT_FIELDS} for r in rows], "quality": "n/a"}

    def _h_quote(self, params, query):
        _unknown(query, set())
        symbol = _symbol(params["symbol"])
        stored, extra = self._resolve(symbol)
        q = self.ctx.store.last_quote(stored)
        if q is None:
            _fail(404, "not_found", "no stored quote for this symbol", "datafeeder resources")
        quality = quality_of(q.get("source"))
        if futures_mod.is_future(stored):
            quality = _futures_quality(quality)
        return {**({"symbol": symbol, **extra} if extra else {}), "quote": {k: q.get(k) for k in QUOTE_FIELDS}, "quality": quality}

    def _h_lookups(self, params, query):
        """The symbols fetched once by `datafeeder lookup` (the CLI does the fetching; this route only lists them): each with
        `last_bar`, `looked_up_at` and `maintained: false`; their quote is delayed."""
        _unknown(query, set())
        store = self.ctx.store
        rows = lookup_mod.list_adhoc(store)
        qualities = [quality_of(lists_mod.provider_adapter(store, r["provider"]) or "") for r in rows] + (["delayed"] if rows else [])
        return {"lookups": rows, "note": lookup_mod.DELAYED_NOTE + "; one-time retrievals, not maintained",
                "quality": _worst(qualities)}

    def _h_earnings(self, params, query):
        """Stored earnings report dates of ONE stock: `symbol` and `from` required, `to` optional (at most from + 366 days, the
        default). `next_report_date` = the first stored report_date on or after today (market time zone), whatever the window,
        also when the latest collection did not confirm it: `next_report_confirmed` and `next_report_moved_to` say so
        (`earnings.upcoming`).
        A symbol with no stored earnings reports at all is 404. Collecting is CLI-only (`datafeeder earnings collect`)."""
        _unknown(query, {"symbol", "from", "to"})
        if "symbol" not in query:
            _fail(422, "missing_field", "symbol is required", RULE)
        symbol = _symbol(query["symbol"])
        if futures_mod.is_future(symbol):
            _fail(422, "invalid_field", "earnings reports exist for stocks only, not for futures symbols", RULE)
        start, end = _day(query, "from"), _day(query, "to")
        if start is None:
            _fail(422, "missing_field", "from is required (YYYY-MM-DD)", RULE)
        try:
            widest = (date.fromisoformat(start) + timedelta(days=MAX_EARNINGS_DAYS)).isoformat()
        except OverflowError:       # from near year 9999
            widest = date.max.isoformat()
        if end is None:
            end = widest
        elif end < start:
            _fail(422, "invalid_field", "from is after to", RULE)
        elif end > widest:
            _fail(422, "invalid_field", f"to may be at most {MAX_EARNINGS_DAYS} days after from", RULE)
        store = self.ctx.store
        if not store.earnings_known(symbol):
            _fail(404, "not_found", "no stored earnings reports for this symbol", "datafeeder resources")
        rows = store.read_earnings(symbol, start, end, MAX_EARNINGS_ITEMS)
        today = earnings_mod.market_today(store, self.ctx.clock).isoformat()
        qualities = [quality_of(lists_mod.provider_adapter(store, n) or (n if n in ADAPTERS else ""))
                     for n in store.earnings_providers(symbol)]
        return {"symbol": symbol, "from": start, "to": end, "items": [earnings_mod.item(r) for r in rows],
                **earnings_mod.next_report(store, symbol, today), "quality": _worst(qualities)}

    def _h_earnings_calendar(self, params, query):
        """Stored earnings calendar rows across all symbols for `from..to` (both required, at most 93 days apart)."""
        _unknown(query, {"from", "to", "limit"})
        start, end = _day(query, "from"), _day(query, "to")
        if start is None:
            _fail(422, "missing_field", "from is required (YYYY-MM-DD)", RULE)
        if end is None:
            _fail(422, "missing_field", "to is required (YYYY-MM-DD)", RULE)
        if end < start:
            _fail(422, "invalid_field", "from is after to", RULE)
        try:
            widest = (date.fromisoformat(start) + timedelta(days=MAX_EARNINGS_CALENDAR_DAYS)).isoformat()
        except OverflowError:
            widest = date.max.isoformat()
        if end > widest:
            _fail(422, "invalid_field", f"to may be at most {MAX_EARNINGS_CALENDAR_DAYS} days after from", RULE)
        limit = MAX_EARNINGS_CALENDAR_LIMIT
        if "limit" in query:
            raw = query["limit"]
            if not (raw.isascii() and raw.isdecimal()) or not 1 <= int(raw) <= MAX_EARNINGS_CALENDAR_LIMIT:
                _fail(422, "invalid_field", f"limit must be a whole number from 1 to {MAX_EARNINGS_CALENDAR_LIMIT}", RULE)
            limit = int(raw)
        store = self.ctx.store
        rows = store.read_earnings_calendar(start, end, limit + 1)      # one extra row: was the answer cut?
        truncated, rows = len(rows) > limit, rows[:limit]
        providers = store.earnings_calendar_providers(start, end)
        qualities = [quality_of(lists_mod.provider_adapter(store, n) or (n if n in ADAPTERS else "")) for n in providers]
        items = [earnings_mod.calendar_item(r) for r in rows]
        return {"from": start, "to": end, "providers": providers, "count": len(items),
                "truncated": truncated, "items": items, "quality": _worst(qualities)}

    def _h_futures(self, params, query):
        """The futures configuration the person set at the CLI, with each root's collected contracts and today's front contract."""
        _unknown(query, set())
        return {**futures_mod.overview(self.ctx.store, self.ctx.clock.now()), "quality": "n/a"}


    # lists and levels: read-only views of the user's collection plan (changed only at the CLI)
    def _h_lists(self, params, query):
        _unknown(query, set())
        store = self.ctx.store
        rows = [{"name": r["name"], "level": r["level"], "description": r["description"], "created_at": r["created_at"],
                 "legacy": r["legacy"], "members": len(lists_mod.members(store, r["name"]))}
                for r in lists_mod.list_lists(store)]
        return {"lists": rows, "quality": "n/a"}

    def _h_list_one(self, params, query):
        _unknown(query, {"history"})
        history = query.get("history", "false")
        if history not in ("true", "false"):
            _fail(422, "invalid_field", "history must be true or false", RULE)
        name = params["name"]
        row = lists_mod.get_list(self.ctx.store, name) if lists_mod.NAME_RE.match(name) else None
        if row is None:
            _fail(404, "not_found", "no such list", "datafeeder resources")
        return {"list": {k: row[k] for k in ("name", "level", "description", "created_at", "legacy")},
                "symbols": [m["symbol"] for m in lists_mod.members(self.ctx.store, name)],
                "members": lists_mod.members(self.ctx.store, name, history == "true"), "quality": "n/a"}

    def _h_levels(self, params, query):
        _unknown(query, set())
        store = self.ctx.store
        views = [lists_mod.level_view(store, lv) for lv in lists_mod.list_levels(store)]
        qualities = {v["quality"] for v in views if v["collecting"]}
        return {"levels": views, "legacy_watchlist": [m["symbol"] for m in lists_mod.members(store, lists_mod.LEGACY)],
                "warnings": lists_mod.overlap_warnings(store),
                "quality": _worst(sorted(qualities))}


# ---- HTTP server ---------------------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "datafeeder"
    timeout = REQUEST_TIMEOUT

    def log_message(self, fmt, *args):  # headers (and tokens) must never reach a log
        pass

    def _send(self, status, body, headers=None):
        data = json.dumps(body, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def handle_one_request(self):
        try:
            super().handle_one_request()
        except (ConnectionError, TimeoutError):
            self.close_connection = True
        except Exception:  # noqa: BLE001
            try:
                self._send(500, {"code": "internal_error", "reason": "internal error", "rule": "-"})
            except OSError:
                pass
            self.close_connection = True

    def _dispatch(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if length < 0:
            return self._send(400, {"code": "bad_request", "reason": "bad Content-Length", "rule": "datafeeder size limits"})
        if length > MAX_BODY:
            return self._send(413, {"code": "body_too_large", "reason": f"bodies are limited to {MAX_BODY} bytes",
                                    "rule": "datafeeder size limits"})
        body = self.rfile.read(length) if length else b""
        response = self.server.app.handle(self.command, self.path, dict(self.headers), body, self.client_address[0])
        self._send(response.status, response.body, response.headers)

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = _dispatch


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class _Server(ThreadingHTTPServer):
    request_queue_size = 64


def make_server(ctx: FeederContext, host: str = "127.0.0.1", port: int = 0,
                tls: ssl.SSLContext | None = None) -> ThreadingHTTPServer:
    """Create (not start) the API server. Beyond loopback it refuses to start without TLS."""
    if not _is_loopback(host) and tls is None:
        raise ConfigError(f"refusing to bind {host}: the datafeeder API is plain HTTP on loopback only; give a TLS context "
                          "or put it behind a private tunnel")
    server = _Server((host, port), Handler)
    server.daemon_threads = True
    server.app = FeederApp(ctx)
    if tls is not None:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    return server
