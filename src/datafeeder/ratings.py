"""Provider ticker ratings as raw, append-only vendor input (never facts).

Design: Blueprints/docs/ratings_design_2026-12-26.md; owner decisions
D-86/D-87 and D-2026-12-26-1/-2/-3/-5 (2026-12-26). The scale and the
`Rating` enum are fixed now; the live provider binding is later
(D-2026-12-26-2): `RATINGS_ADAPTERS` starts empty and an adapter is
registered explicitly, nothing is enabled by default (the shipped
`ExampleRatingsProvider` is an example, not a recommendation). Rows
are stored append-only by `MarketStore.ratings_write` (a provider
revision is a new row, never an UPDATE, never a delete); the
current/30/90/365-session aggregates are computed by code from the
raw rows, always with the row count. ETFs are rated too (D-87).
Ratings are vendor input like news: they never enter a screen, a
thesis, a grade, a score, a portfolio or a gate.
"""
import math
import re
from datetime import date, timedelta, timezone
from enum import Enum
from typing import Protocol

from datafeeder import market
from datafeeder.errors import FeedError
from datafeeder.fetch import Request
from datafeeder.lookup import _clean
from datafeeder.providers import _valid_calendar_symbol

LEVELS = ("strong_buy", "buy", "neutral", "hold", "sell", "strong_sell")
WINDOWS = (("current", 0), ("30", 30), ("90", 90), ("365", 365))
RATING_MAX = 30


class Rating(str, Enum):
    """The six levels, stored verbatim as their lowercase value (D-86)."""

    STRONG_BUY = "strong_buy"
    BUY = "buy"
    NEUTRAL = "neutral"
    HOLD = "hold"
    SELL = "sell"
    STRONG_SELL = "strong_sell"


# The provider's word "regular" maps to hold (D-2026-12-26-1).
_ALIASES = {"regular": Rating.HOLD}


def parse_rating(value) -> Rating:
    """A provider rating word as a `Rating` (spaces, dashes and case are
    normalised); ValueError when unknown (an unknown word is never guessed)."""
    if not isinstance(value, str):
        raise ValueError(f"not a rating: {value!r}")
    key = re.sub(r"[\s_-]+", "_", value.strip().lower()).strip("_")
    if key in _ALIASES:
        return _ALIASES[key]
    try:
        return Rating(key)
    except ValueError:
        raise ValueError(f"unknown rating {value!r}") from None


class RatingsProvider(Protocol):
    """A ratings feed adapter: builds the `Request`, parses the answer
    into rows {rating, target} plus a skipped count. Bound later (D-20)."""

    name: str

    def ratings_request(self, symbol: str) -> Request: ...

    def parse_ratings(self, text: str,
                      symbol: str) -> tuple[list[dict], int]: ...


# Empty on purpose: the live binding happens later (D-2026-12-26-2), an
# adapter is registered explicitly with `register_ratings_adapter`.
RATINGS_ADAPTERS: dict[str, type] = {}


def register_ratings_adapter(name: str, cls: type) -> None:
    RATINGS_ADAPTERS[name] = cls


def make_ratings_provider(name: str) -> RatingsProvider:
    try:
        return RATINGS_ADAPTERS[name]()
    except KeyError:
        known = ", ".join(sorted(RATINGS_ADAPTERS)) or "none"
        raise FeedError(f"no ratings provider {name!r} bound "
                        f"(registered: {known})") from None


class ExampleRatingsProvider:
    """EXAMPLE, NOT A RECOMMENDATION: the shape a bound adapter has.
    Inert and not registered by default (D-2026-12-26-2)."""

    name = "example"

    def ratings_request(self, symbol: str) -> Request:
        raise FeedError("the example ratings provider is not bound "
                        "(EXAMPLE, NOT A RECOMMENDATION)")

    def parse_ratings(self, text: str, symbol: str) -> tuple[list[dict], int]:
        raise FeedError("the example ratings provider is not bound "
                        "(EXAMPLE, NOT A RECOMMENDATION)")


def check_ratings_symbol(symbol: str) -> str:
    """A stock or ETF symbol (ratings cover ETFs too, D-87); an index or a
    futures symbol is refused."""
    s = _valid_calendar_symbol(symbol)
    if s is None:
        raise FeedError(f"not a stock or ETF symbol: {symbol!r}")
    return s


def collect(symbol, store, provider, fetcher, *,
            ts: str | None = None) -> dict:
    """Fetch the ratings of one symbol from `provider` and append them to the
    store (one failing symbol never stops the others). Returns a report:
    requests, appended, unchanged, skipped, errors (token-free text)."""
    res = {"symbol": None, "provider": provider.name, "requests": 0,
           "appended": 0, "unchanged": 0, "skipped": 0, "errors": []}
    try:
        sym = check_ratings_symbol(symbol)
        res["symbol"] = sym
        request = provider.ratings_request(sym)
        res["requests"] += 1
        text = fetcher.fetch(request).text
        rows, skipped = provider.parse_ratings(text, sym)
        res["skipped"] += skipped
        good = []
        for r in rows:
            try:
                rating = parse_rating(r.get("rating")).value
            except ValueError:
                res["skipped"] += 1    # unknown level: skipped, not stored
                continue
            target = r.get("target")
            if target is not None and (isinstance(target, bool)
                                       or not isinstance(target, (int, float))
                                       or not math.isfinite(target)):
                target = None
            good.append({"symbol": sym, "rating": rating, "target": target})
        counts = store.ratings_write(good, provider.name, ts=ts)
        res["appended"] = counts["appended"]
        res["unchanged"] = counts["unchanged"]
        res["skipped"] += counts["skipped"]
    except Exception as e:
        res["errors"].append(_clean(e, provider.name))
    return res


def session_start(store, day: str, sessions: int) -> str:
    """The date of the session `sessions` trading sessions back from `day`
    (counting `day` itself; weekends and stored closed holidays are not
    sessions)."""
    d = date.fromisoformat(day)
    closed = {h.day for h in market.stored_holidays(store)
              if h.kind == "closed"}
    n = 0
    while True:
        if d.weekday() < 5 and d.isoformat() not in closed:
            n += 1
            if n >= sessions:
                return d.isoformat()
        d -= timedelta(days=1)


def aggregate(store, symbol: str, asof: str | None = None) -> dict:
    """Counts per level over the current snapshot (the newest row of each
    provider) and the 30/90/365-session windows, computed from the raw rows;
    every window carries its row count (D-2026-12-26-3). `asof` is a YYYY-MM-DD
    (default: today UTC)."""
    sym = check_ratings_symbol(symbol)
    if asof is None:
        asof = store.clock.now().astimezone(timezone.utc).date().isoformat()
    rows = store.read_ratings(sym)          # newest first
    current: dict[str, dict] = {}
    for r in rows:
        current.setdefault(r["provider"], r)
    windows = {}
    for name, sessions in WINDOWS:
        if sessions == 0:
            win = list(current.values())
        else:
            start = session_start(store, asof, sessions)
            win = [r for r in rows if start <= r["ts"][:10] <= asof]
        counts = {level: 0 for level in LEVELS}
        for r in win:
            counts[r["rating"]] = counts.get(r["rating"], 0) + 1
        windows[name] = {"counts": counts, "rows": len(win)}
    return {"symbol": sym, "asof": asof, "windows": windows}
