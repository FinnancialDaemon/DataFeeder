"""Provider adapters: turn one configured provider into HTTP requests and its responses into bars and quotes.

Mechanism only. Which providers are enabled, their intervals and backfill windows, and the symbols collected are user
politics held in `market.db` (settings); nothing here is enabled by default. `EXAMPLE_PROVIDERS` is a shipped list,
example, not a recommendation, adopted only when the user enables an entry.

An adapter does no network I/O: it builds `Request`s and parses text (the `HttpFetcher` does the I/O, behind the
domain allow-list). To add IBKR, OpenBB or any other source later, write a class with the `Provider` interface and put
it in `ADAPTERS`; the store, collector, scheduler, API and CLI do not change.

Bars are `{"ts", "open", "high", "low", "close", "volume"}` with `ts` the ISO date for daily bars. A quote is
`{"ts", "source", "price", "bid", "ask", "volume", "prev_close"}`.
"""
import json
from typing import Protocol

from datafeeder.errors import FeedError
from datafeeder.fetch import Request, check_symbol

EXAMPLE_LABEL = "example, not a recommendation"


class Provider(Protocol):
    name: str                 # adapter name, also the `source` stored on a quote
    quality: str              # "delayed", "unofficial", "realtime" or "n/a": what the API reports for this provider's data
    # Optional class attribute `futures = True`: the adapter also serves futures contracts (`ES:FUT:2026-12`, see futures.py).
    # `unofficial` = a free source with no exchange licence or guarantee (may be delayed, incomplete or not the official
    # settlement); like `delayed`, it is research grade and never execution grade.
    timeframes: tuple         # the bar timeframes it can give

    def bars_request(self, symbol: str, timeframe: str) -> Request: ...
    def parse_bars(self, text: str, since: str | None = None) -> list[dict]: ...
    def quote_request(self, symbol: str) -> Request: ...
    def parse_quote(self, text: str) -> dict: ...


# ---- Cboe delayed quotes (free, about 15 minutes late; research grade, not for execution) -------------------------
# Checked live 2026-11-04: cdn.cboe.com answers 307 and points to cdn-api.cboe.com, so the adapter uses that host directly.
CBOE = "https://cdn-api.cboe.com/api/global/delayed_quotes"
CBOE_HOST = "cdn-api.cboe.com"


def parse_cboe_bars(payload: dict, since: str | None = None) -> list[dict]:
    """Cboe historical chart JSON -> bars with ts = the date, oldest first; only dates ON or after `since` when given
    (inclusive, so a bar stored mid-session is fetched again and revised)."""
    bars = []
    for row in payload.get("data") or []:
        try:
            ts = str(row["date"])
            if since and ts < since:
                continue
            bars.append({"ts": ts, "open": float(row["open"]), "high": float(row["high"]), "low": float(row["low"]),
                         "close": float(row["close"]), "volume": float(row.get("volume") or 0)})
        except (KeyError, TypeError, ValueError, AttributeError):
            continue    # a malformed row is skipped, not trusted
    return sorted(bars, key=lambda b: b["ts"])


def parse_cboe_quote(payload: dict) -> dict:
    d = payload.get("data") or {}
    price = d.get("current_price")
    if isinstance(price, bool) or not isinstance(price, (int, float)) or price <= 0:
        raise FeedError("quote has no usable price")
    ts = d.get("last_trade_time") or payload.get("timestamp") or ""
    return {"ts": str(ts), "source": "cboe", "price": float(price), "bid": _num(d.get("bid")), "ask": _num(d.get("ask")),
            "volume": _num(d.get("volume")), "prev_close": _num(d.get("prev_day_close"))}


def _num(value):
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _json(text: str, what: str) -> dict:
    try:
        payload = json.loads(text)
    except ValueError as e:
        raise FeedError(f"unreadable {what}") from e
    if not isinstance(payload, dict):
        raise FeedError(f"unreadable {what}")
    return payload


class CboeProvider:
    name = "cboe"
    quality = "delayed"
    timeframes = ("1d",)

    def bars_request(self, symbol: str, timeframe: str = "1d") -> Request:
        if timeframe not in self.timeframes:
            raise FeedError(f"cboe gives no {timeframe} bars")
        return Request(f"{CBOE}/charts/historical/{check_symbol(symbol)}.json")

    def parse_bars(self, text: str, since: str | None = None) -> list[dict]:
        return parse_cboe_bars(_json(text, "price data"), since)

    def quote_request(self, symbol: str) -> Request:
        return Request(f"{CBOE}/quotes/{check_symbol(symbol)}.json")

    def parse_quote(self, text: str) -> dict:
        return parse_cboe_quote(_json(text, "quote"))


ADAPTERS = {"cboe": CboeProvider}
# Shipped examples (example, not a recommendation). Nothing is enabled until the user adopts one with an interval.
EXAMPLE_PROVIDERS = (
    {"name": "cboe", "adapter": "cboe", "hosts": [CBOE_HOST], "quality": "delayed"},
)
EXAMPLE_ALLOWED_DOMAINS = (CBOE_HOST,)


def make_provider(adapter: str) -> Provider:
    try:
        return ADAPTERS[adapter]()
    except KeyError:
        raise FeedError(f"unknown provider adapter {adapter!r}; known: {', '.join(sorted(ADAPTERS))}") from None


def quality_of(adapter: str) -> str:
    cls = ADAPTERS.get(adapter)
    return cls.quality if cls else "n/a"
