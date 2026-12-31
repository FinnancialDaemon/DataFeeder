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
import calendar
import csv
import io
import json
import math
import os
import re
import stat
from datetime import datetime, timedelta, timezone
from typing import Protocol
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from datafeeder.config import datafeeder_home
from datafeeder.errors import FeedError
from datafeeder.fetch import LARGE_BYTES, Request, check_symbol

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
            bar = {"ts": ts, "open": float(row["open"]), "high": float(row["high"]), "low": float(row["low"]),
                   "close": float(row["close"]), "volume": float(row.get("volume") or 0)}
            if not good_bar(bar):
                continue    # NaN/inf, a price at or below 0, high < low: skipped, not trusted
            bars.append(bar)
        except (KeyError, TypeError, ValueError, AttributeError):
            continue    # a malformed row is skipped, not trusted
    return sorted(bars, key=lambda b: b["ts"])


def parse_cboe_quote(payload: dict) -> dict:
    d = payload.get("data") or {}
    price = d.get("current_price")
    if isinstance(price, bool) or not isinstance(price, (int, float)) or not math.isfinite(price) or price <= 0:
        raise FeedError("quote has no usable price")
    ts = d.get("last_trade_time") or payload.get("timestamp") or ""
    return {"ts": str(ts), "source": "cboe", "price": float(price), "bid": _pos(d.get("bid")), "ask": _pos(d.get("ask")),
            "volume": _num(d.get("volume")), "prev_close": _num(d.get("prev_day_close"))}


def good_bar(b: dict) -> bool:
    """Finite OHLCV, prices above 0, volume not negative, high >= low (the same test the store applies)."""
    o, h, l, c, v = (b[k] for k in ("open", "high", "low", "close", "volume"))
    return all(math.isfinite(x) for x in (o, h, l, c, v)) and min(o, h, l, c) > 0 and v >= 0 and l <= h


def _num(value):
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def _pos(value):
    """A bid or ask only when above 0: indices (`_VIX`) report 0.0 for both, which means no market, not a price."""
    n = _num(value)
    return n if n is not None and n > 0 else None


def _json(text: str, what: str) -> dict:
    try:
        payload = json.loads(text)
    except ValueError as e:
        raise FeedError(f"unreadable {what}") from e
    if not isinstance(payload, dict):
        raise FeedError(f"unreadable {what}")
    return payload


class CboeProvider:
    """Stocks, ETFs and Cboe indices. An index symbol is written `_VIX` (the CDN path); its bars have volume 0 (kept) and
    its quote has no bid/ask (None). Data is delayed either way. USTECH and NDX do not exist on Cboe: no mapping."""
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


# ---- Yahoo Finance chart endpoint: index futures, FRONT contract only (free, unofficial, undocumented) ----------------
# Checked live 2026-11-08/09: only US-listed CME/CBOT continuous `ROOT=F` tickers exist for index futures (no Korea, Europe,
# Hong Kong, India...). The response names the front month only in `meta.shortName` ("Dec 26" or "Dec-2026"); there is no
# expiry field, and the roll is silent. So the adapter serves a raw contract (`ES:FUT:2026-12`) ONLY while the response says
# that contract is the one Yahoo calls front, and raises FeedError otherwise (a wrong label must never be stored).
# Yahoo's terms forbid automated access without permission: personal research use, at the user's own risk, can break any time.
YAHOO_HOST = "query1.finance.yahoo.com"
YAHOO_CHART = f"https://{YAHOO_HOST}/v8/finance/chart"
YAHOO_ROOTS = ("ES", "NQ", "YM", "NIY", "NKD", "MES", "MNQ", "MYM")   # verified to return daily bars and intraday
_MONTHS = {m: i for i, m in enumerate(("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"), 1)}
_NAME_MONTH_RE = re.compile(r"\b(" + "|".join(_MONTHS) + r")[a-z]*[ -]+(\d{4}|\d{2})\b", re.IGNORECASE)


class YahooFrontProvider:
    name = "yahoo"
    quality = "unofficial"
    timeframes = ("1d",)
    futures = True

    def __init__(self):
        self._asked: tuple[int, int] | None = None      # the contract of the last request; the parsers check the answer against it

    def _ticker(self, symbol: str) -> str:
        from datafeeder import futures      # lazy: futures imports this module
        p = futures.parse(symbol)
        if p is None or p["alias"]:
            raise FeedError(f"yahoo serves futures contracts only (ROOT:FUT:YYYY-MM), not {symbol!r}")
        if p["root"] not in YAHOO_ROOTS:
            raise FeedError(f"yahoo has no front-month ticker for {p['root']} (known: {', '.join(YAHOO_ROOTS)})")
        self._asked = (p["year"], p["month"])
        return f"{p['root']}=F"

    def bars_request(self, symbol: str, timeframe: str = "1d") -> Request:
        if timeframe not in self.timeframes:
            raise FeedError(f"yahoo gives no {timeframe} bars here")
        # A short window on purpose: the history is Yahoo's continuous series stitched across contracts, so a long one
        # would store older contracts' prices under this contract's label.
        return Request(f"{YAHOO_CHART}/{self._ticker(symbol)}", {"range": "5d", "interval": "1d"})

    def quote_request(self, symbol: str) -> Request:
        return Request(f"{YAHOO_CHART}/{self._ticker(symbol)}", {"range": "1d", "interval": "1d"})

    def _result(self, text: str) -> dict:
        chart = _json(text, "yahoo data").get("chart") or {}
        results = chart.get("result")
        if not results or not isinstance(results[0], dict) or not isinstance(results[0].get("meta"), dict):
            raise FeedError("yahoo gave no data" + (f": {chart['error'].get('description')}" if isinstance(chart.get("error"), dict) else ""))
        res = results[0]
        self._check_contract(res["meta"])
        return res

    def _check_contract(self, meta: dict) -> None:
        if self._asked is None:
            raise FeedError("yahoo response parsed before a request")
        m = _NAME_MONTH_RE.search(str(meta.get("shortName") or meta.get("longName") or ""))
        if not m:
            raise FeedError("yahoo does not say which contract month is front; refusing to label the data")
        year = int(m.group(2))
        served = (year + 2000 if year < 100 else year, _MONTHS[m.group(1).lower()[:3]])
        if served != self._asked:
            raise FeedError(f"front contract mismatch: asked for {self._asked[0]:04d}-{self._asked[1]:02d}, "
                            f"yahoo serves {served[0]:04d}-{served[1]:02d} (yahoo gives the front contract only)")

    def parse_bars(self, text: str, since: str | None = None) -> list[dict]:
        res = self._result(text)
        tz = _tz(res["meta"])
        try:
            stamps, q = res["timestamp"], res["indicators"]["quote"][0]
            rows = zip(stamps, q["open"], q["high"], q["low"], q["close"], q["volume"])
        except (KeyError, TypeError, IndexError):
            raise FeedError("unreadable yahoo price data") from None
        bars = {}
        for t, o, h, l, c, v in rows:
            if not all(_is_num(x) for x in (t, o, h, l, c)):
                continue       # a null bar is skipped, not trusted
            ts = datetime.fromtimestamp(t, tz).date().isoformat()
            if since and ts < since:
                continue
            bar = {"ts": ts, "open": float(o), "high": float(h), "low": float(l), "close": float(c),
                   "volume": float(v) if _is_num(v) else 0.0}
            if good_bar(bar):
                bars[ts] = bar
        return [bars[k] for k in sorted(bars)]

    def parse_quote(self, text: str) -> dict:
        meta = self._result(text)["meta"]
        price, when = meta.get("regularMarketPrice"), meta.get("regularMarketTime")
        if not _is_num(price) or not math.isfinite(price) or price <= 0 or not _is_num(when) or not math.isfinite(when):
            raise FeedError("quote has no usable price")
        return {"ts": datetime.fromtimestamp(when, timezone.utc).isoformat(timespec="seconds"), "source": self.name,
                "price": float(price), "bid": None, "ask": None, "volume": _num(meta.get("regularMarketVolume")),
                "prev_close": _num(meta.get("chartPreviousClose"))}


# ---- Yahoo Finance chart endpoint: US stocks and ETFs, daily bars (free, unofficial, undocumented) ---------------------
# Added 2026-11-20 by the user's decision (extend Yahoo to ETFs because Cboe has bars for only some of them). A separate
# adapter on purpose: `YahooFrontProvider` above (futures front contract) is unchanged. Shape checked live 2026-11-20
# (XLK, range=10y, interval=1d, events=div|split): chart.result[0] has meta{symbol, instrumentType 'ETF',
# exchangeTimezoneName}, timestamp[] (epoch seconds, the OPEN of the New York session), indicators.quote[0]{open, high, low,
# close, volume}, indicators.adjclose[0].adjclose and events{dividends, splits}.
# Prices are the plain `close` (split-adjusted, NOT dividend-adjusted), which is how Cboe bars are stored; `adjclose` is
# never used (mixing the two would look like a re-adjustment at every dividend). Same terms caveat as `yahoo`: Yahoo's
# terms forbid automated access without permission; personal research use, at the user's own risk, can break any time.
YAHOO_EQUITY_TYPES = ("ETF", "EQUITY")
YAHOO_SESSION_DONE = (16, 30)          # New York time: a bar dated today before this is a session still in progress
_NY = ZoneInfo("America/New_York")


def yahoo_range(days: int | None) -> str:
    """The `range` that covers `days` calendar days back: <= 5 years '5y', <= 10 years '10y', else (or no limit) 'max'."""
    if days is None:
        return "max"
    return "5y" if days <= 5 * 365 else "10y" if days <= 10 * 365 else "max"


class YahooEquityProvider:
    """Daily bars and quotes for US stocks and ETFs from Yahoo's chart endpoint. Refuses futures-form symbols, indices
    (`_VIX`), and any response whose `instrumentType` is not ETF or EQUITY. The bar still in progress (dated today in New
    York before 16:30) is dropped; the Cboe adapter keeps it and refetches it, this one waits for the finished session."""
    name = "yahoo_equity"
    quality = "unofficial"
    timeframes = ("1d",)
    range_by_days = True      # the collector passes `days=` to bars_request, so the first fetch asks for what the backfill needs

    def __init__(self, now=None):
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._asked: str | None = None      # the Yahoo ticker of the last request; the parsers check the answer against it

    def _ticker(self, symbol: str) -> str:
        from datafeeder import futures      # lazy: futures imports this module
        if futures.parse(symbol) is not None:
            raise FeedError(f"yahoo_equity serves stocks and ETFs only, not the futures symbol {symbol!r}")
        s = check_symbol(symbol)
        if s.startswith("_"):
            raise FeedError(f"yahoo_equity serves stocks and ETFs only, not the index symbol {symbol!r}")
        self._asked = s.replace(".", "-")       # Yahoo writes class shares with a dash (BRK-B)
        return self._asked

    def bars_request(self, symbol: str, timeframe: str = "1d", days: int | None = None) -> Request:
        if timeframe not in self.timeframes:
            raise FeedError(f"yahoo_equity gives no {timeframe} bars here")
        rng = yahoo_range(days)
        # range=max makes Yahoo return MONTHLY bars whatever `interval` says (found 2026-11-20); explicit period bounds keep them daily
        window = {"period1": "0", "period2": "9999999999"} if rng == "max" else {"range": rng}
        return Request(f"{YAHOO_CHART}/{self._ticker(symbol)}", {**window, "interval": "1d", "events": "div|split"})

    def quote_request(self, symbol: str) -> Request:
        return Request(f"{YAHOO_CHART}/{self._ticker(symbol)}", {"range": "1d", "interval": "1d"})

    def _result(self, text: str) -> dict:
        chart = _json(text, "yahoo data").get("chart") or {}
        results = chart.get("result")
        if not results or not isinstance(results[0], dict) or not isinstance(results[0].get("meta"), dict):
            raise FeedError("yahoo gave no data" + (f": {chart['error'].get('description')}" if isinstance(chart.get("error"), dict) else ""))
        res = results[0]
        meta = res["meta"]
        if meta.get("instrumentType") not in YAHOO_EQUITY_TYPES:
            raise FeedError(f"yahoo_equity serves stocks and ETFs only; yahoo says {meta.get('instrumentType')!r} for {meta.get('symbol')!r}")
        if self._asked is not None and str(meta.get("symbol") or "").upper() != self._asked:
            raise FeedError(f"yahoo answered for {meta.get('symbol')!r}, asked for {self._asked}; refusing to label the data")
        return res

    def parse_bars(self, text: str, since: str | None = None) -> list[dict]:
        res = self._result(text)
        if res["meta"].get("dataGranularity") != "1d":
            raise FeedError(f"yahoo gave {res['meta'].get('dataGranularity')!r} bars, not daily; refusing to store them as daily")
        tz = _tz(res["meta"])
        try:
            stamps, q = res["timestamp"], res["indicators"]["quote"][0]
            rows = list(zip(stamps, q["open"], q["high"], q["low"], q["close"], q["volume"]))
        except (KeyError, TypeError, IndexError):
            raise FeedError("unreadable yahoo price data") from None
        now = self._now().astimezone(_NY)
        today = now.date().isoformat()
        session_over = (now.hour, now.minute) >= YAHOO_SESSION_DONE
        bars = {}
        for t, o, h, l, c, v in rows:
            if not all(_is_num(x) and math.isfinite(x) for x in (t, o, h, l, c, v)):
                continue       # a null or non-finite field: the bar is skipped, not trusted
            ts = datetime.fromtimestamp(t, tz).date().isoformat()
            if since and ts < since:
                continue
            if ts == today and not session_over:
                continue       # the session is still in progress: wait for the finished bar
            bar = {"ts": ts, "open": float(o), "high": float(h), "low": float(l), "close": float(c), "volume": float(v)}
            if good_bar(bar):
                bars[ts] = bar
        return [bars[k] for k in sorted(bars)]

    def parse_quote(self, text: str) -> dict:
        meta = self._result(text)["meta"]
        price, when = meta.get("regularMarketPrice"), meta.get("regularMarketTime")
        if not _is_num(price) or not math.isfinite(price) or price <= 0 or not _is_num(when) or not math.isfinite(when):
            raise FeedError("quote has no usable price")
        prev = _num(meta.get("previousClose"))
        return {"ts": datetime.fromtimestamp(when, timezone.utc).isoformat(timespec="seconds"), "source": self.name,
                "price": float(price), "bid": None, "ask": None, "volume": _num(meta.get("regularMarketVolume")),
                "prev_close": prev if prev is not None else _num(meta.get("chartPreviousClose"))}

# ---- Tiingo: US stocks and ETFs, daily bars and a quote (official API, free key; the key is a secret) ---------------------
# Written 2026-11-20 FROM MEMORY, no network: nothing below is verified against the real API (see docs/datafeeder.md). It is
# coded defensively: a response that does not match the expected shape raises FeedError and nothing is stored.
# Bars: GET /tiingo/daily/{ticker}/prices?startDate=YYYY-MM-DD&format=json, header `Authorization: Token <key>`, answers a JSON list
# of {date 'YYYY-MM-DDT00:00:00.000Z', open, high, low, close, volume, adjOpen..adjVolume, divCash, splitFactor}. The stored bars are
# split-adjusted and NOT dividend-adjusted (how Cboe and yahoo_equity are stored), so the adapter takes Tiingo's RAW
# open/high/low/close/volume and divides prices by (multiplies volume by) the product of the `splitFactor` of every LATER row; the
# adj* fields and divCash are never used. Quote: GET /iex/{ticker}, a one-element list (last or tngoLast, prevClose, timestamp, volume).
# Free tier (from memory): ~50 requests/hour, 1000/day, 500 unique symbols/month: set `datafeeder min-interval set 75` (example: 3600/50
# = 72 s plus margin; it applies to every host) and the adapter surfaces HTTP 429 at once instead of retrying.
TIINGO_HOST = "api.tiingo.com"
TIINGO_URL = f"https://{TIINGO_HOST}"
TIINGO_TOKEN_FILE = "tiingo.token"
TIINGO_FIRST_START = "1970-01-01"        # an old start: the first fetch is the full history, not the API's default window
_TIINGO_TOKEN_MAX = 512
_TIINGO_TOKEN_RE = re.compile(r"^[\x21-\x7e]+\Z")
_TIINGO_DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})(?:T00:00:00(?:\.0+)?(?:Z|\+00:00))?\Z")
_SECRETS_DIR = None        # set by the CLI for --home; None = <DATAFEEDER_HOME>/secrets


def set_secrets_dir(path) -> None:
    """Where secret files (the Tiingo token) are read from; the CLI sets it from the instance's home."""
    global _SECRETS_DIR
    _SECRETS_DIR = path


def _read_secret_token(kind: str, filename: str, path=None) -> str:
    """The key in `<home>/secrets/<filename>`: a regular file, mode 600 (group/other access refused, as for the sink token), one
    printable line. Read at every request, never kept. Errors name the file and never contain its content."""
    path = path or (_SECRETS_DIR if _SECRETS_DIR is not None else datafeeder_home() / "secrets") / filename
    where = f"the {kind} token file {path}"
    try:
        st = os.stat(path)
    except OSError:
        raise FeedError(f"{where} was not found (put your key there, one line, then chmod 600)") from None
    if not stat.S_ISREG(st.st_mode):
        raise FeedError(f"{where} is not a regular file")
    if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise FeedError(f"{where} must not be readable by group or others (chmod 600)")
    try:
        with open(path, "r", encoding="ascii") as f:
            text = f.read(_TIINGO_TOKEN_MAX + 8)
    except (OSError, ValueError):
        raise FeedError(f"{where} cannot be read as plain text") from None
    token = text.strip()
    if not token or len(token) > _TIINGO_TOKEN_MAX or not _TIINGO_TOKEN_RE.match(token):
        raise FeedError(f"{where} must hold exactly one token on one line")
    return token


def read_tiingo_token(path=None) -> str:
    return _read_secret_token("tiingo", TIINGO_TOKEN_FILE, path)


class TiingoProvider:
    """Daily bars and quotes for US stocks and ETFs from Tiingo (see the block comment above). Refuses futures-form symbols and
    indices (`_VIX`). The bar still in progress (dated today in New York before 16:30) is dropped, as `yahoo_equity` does."""
    name = "tiingo"
    quality = "official"
    timeframes = ("1d",)
    range_by_days = True      # the collector passes `days=`: the first fetch asks for the backfill window, later ones overlap the stored bars
    incremental_window_days = 14      # bandwidth (free plan 1 GB/month): an incremental run reads only the last 14 days, not the whole history

    def __init__(self, now=None, token_file=None):
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._token_file = token_file
        self._asked: str | None = None      # the Tiingo ticker of the last request; the quote parser checks the answer against it

    def _ticker(self, symbol: str) -> str:
        from datafeeder import futures      # lazy: futures imports this module
        if futures.parse(symbol) is not None:
            raise FeedError(f"tiingo serves stocks and ETFs only, not the futures symbol {symbol!r}")
        s = check_symbol(symbol)
        if s.startswith("_"):
            raise FeedError(f"tiingo serves stocks and ETFs only, not the index symbol {symbol!r}")
        self._asked = s.replace(".", "-")       # class shares are written with a dash (BRK-B); from memory, unverified
        return self._asked

    def _headers(self) -> dict:
        return {"Authorization": f"Token {read_tiingo_token(self._token_file)}"}

    def bars_request(self, symbol: str, timeframe: str = "1d", days: int | None = None) -> Request:
        if timeframe not in self.timeframes:
            raise FeedError(f"tiingo gives no {timeframe} bars here")
        ticker = self._ticker(symbol)
        if days is None:
            start = TIINGO_FIRST_START
        else:
            start = (self._now().astimezone(timezone.utc).date() - timedelta(days=int(days))).isoformat()
        return Request(f"{TIINGO_URL}/tiingo/daily/{ticker}/prices", {"format": "json", "startDate": start},
                       self._headers(), retry_rate_limit=False, max_bytes=LARGE_BYTES)

    def quote_request(self, symbol: str) -> Request:
        return Request(f"{TIINGO_URL}/iex/{self._ticker(symbol)}", {}, self._headers(), retry_rate_limit=False)

    def parse_bars(self, text: str, since: str | None = None) -> list[dict]:
        try:
            payload = json.loads(text)
        except ValueError:
            raise FeedError("unreadable tiingo price data") from None
        if not isinstance(payload, list):
            raise FeedError("unreadable tiingo price data (not a list)")
        parsed = []       # (date, o, h, l, c, v, splitFactor): the factors need EVERY row, usable or not
        for r in payload:
            if not isinstance(r, dict):
                raise FeedError("unreadable tiingo price data (a row is not an object)")
            missing = [k for k in ("date", "open", "high", "low", "close", "volume", "splitFactor") if k not in r]
            if missing:
                raise FeedError(f"tiingo price data lacks the field {missing[0]!r} (expected date, open, high, low, close, volume, "
                                "splitFactor); refusing to store it")
            m = _TIINGO_DATE_RE.match(r["date"]) if isinstance(r["date"], str) else None
            try:
                ts = datetime.strptime(m.group(1), "%Y-%m-%d").date().isoformat() if m else None
            except ValueError:
                ts = None
            if ts is None:
                raise FeedError("tiingo gave a date in an unexpected format; refusing to store it")
            sf = r["splitFactor"]
            if not _is_num(sf) or not math.isfinite(sf) or sf <= 0:
                raise FeedError("tiingo gave an unusable splitFactor; cannot split-adjust, refusing to store the data")
            parsed.append((ts, r["open"], r["high"], r["low"], r["close"], r["volume"], float(sf)))
        parsed.sort(key=lambda x: x[0])
        now = self._now().astimezone(_NY)
        today = now.date().isoformat()
        session_over = (now.hour, now.minute) >= YAHOO_SESSION_DONE
        bars, later = {}, 1.0                     # `later`: product of the splitFactors of the rows after the current one
        for ts, o, h, l, c, v, sf in reversed(parsed):
            factor, later = later, later * sf
            if not all(_is_num(x) and math.isfinite(x) for x in (o, h, l, c, v)):
                continue       # a null or non-finite field: the bar is skipped, not trusted
            if (since and ts < since) or (ts == today and not session_over):
                continue       # before `since`, or the session is still in progress (wait for the finished bar)
            bar = {"ts": ts, "open": o / factor, "high": h / factor, "low": l / factor, "close": c / factor, "volume": v * factor}
            if good_bar(bar):
                bars[ts] = bar
        return [bars[k] for k in sorted(bars)]

    def parse_quote(self, text: str) -> dict:
        try:
            payload = json.loads(text)
        except ValueError:
            raise FeedError("unreadable tiingo quote") from None
        if not isinstance(payload, list) or len(payload) != 1 or not isinstance(payload[0], dict):
            raise FeedError("unreadable tiingo quote (expected a one-element list)")
        q = payload[0]
        if q.get("ticker") is not None and (not isinstance(q["ticker"], str) or q["ticker"].upper() != self._asked):
            raise FeedError(f"tiingo answered for {q['ticker']!r}, asked for {self._asked}; refusing to label the data")
        price = next((q[k] for k in ("last", "tngoLast") if _is_num(q.get(k)) and math.isfinite(q[k]) and q[k] > 0), None)
        if price is None:
            raise FeedError("quote has no usable price")
        try:
            when = datetime.fromisoformat(q["timestamp"])
            if when.tzinfo is None:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise FeedError("quote has no usable timestamp") from None
        return {"ts": when.astimezone(timezone.utc).isoformat(timespec="seconds"), "source": self.name, "price": float(price),
                "bid": None, "ask": None, "volume": _num(q.get("volume")), "prev_close": _num(q.get("prevClose"))}


# ---- EODHD: US stocks, ETFs and index series, daily bars (official paid API; the key is a secret IN THE URL) ------------------
# Shapes probed live 2026-11-20 with a paid key (not by this repo's tests): GET https://eodhd.com/api/eod/{CODE}?api_token=KEY&fmt=json
# &from=YYYY-MM-DD answers a JSON list of {date 'YYYY-MM-DD', open, high, low, close, adjusted_close, volume}. open/high/low/close are
# RAW; `adjusted_close` is split AND dividend adjusted and is never used (the store wants split-adjusted only, like Cboe). The adapter
# computes split-adjusted prices from the raw rows and GET /api/splits/{CODE}?api_token=KEY&fmt=json&from=... -> [{date, split
# 'new/old'}]: price / P, volume * P, P = product of new/old of every split dated AFTER the row. Indexes (`_VIX` -> `VIX.INDX`) have no
# splits and no second call. The auth is the `api_token` query parameter, so the token is a `Request.secret_params` entry (hidden from
# repr, never in an error) and the httpx request log is silenced in fetch.py. Two calls per stock (eod + splits) are bundled by the
# fetcher (`Request.companions`) into one text {"eod": ..., "splits": ...} that `parse_bars` reads. Plan limits (user's): 100,000 calls/day,
# 1,000/min, 1 call per request. Bars only: quotes (/real-time, delayed, shape not verified), intraday, news and fundamentals are not here.
EODHD_HOST = "eodhd.com"
EODHD_URL = f"https://{EODHD_HOST}/api"
EODHD_TOKEN_FILE = "eodhd.token"
EODHD_FIRST_START = "1990-01-01"        # verified: one request from here returns the whole history (XLK from 1998, VIX from 1990)
_EODHD_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")
_EODHD_SPLIT_RE = re.compile(r"^(\d+(?:\.\d+)?)/(\d+(?:\.\d+)?)\Z")
_EODHD_INDEX_RE = re.compile(r"^_([A-Z]{1,6})\Z")


def read_eodhd_token(path=None) -> str:
    return _read_secret_token("eodhd", EODHD_TOKEN_FILE, path)


def _eodhd_date(value) -> str:
    try:
        if isinstance(value, str) and _EODHD_DATE_RE.match(value):
            return datetime.strptime(value, "%Y-%m-%d").date().isoformat()
    except ValueError:
        pass
    raise FeedError("eodhd gave a date in an unexpected format; refusing to store it")


def _eodhd_json(text, what):
    try:
        return json.loads(text)
    except (ValueError, TypeError):
        raise FeedError(f"unreadable eodhd {what}") from None


class EodhdProvider:
    """Daily bars for US stocks, ETFs and index series (`_VIX`) from EODHD (see the block comment above). Refuses futures-form
    symbols; quotes are not implemented. The bar still in progress (dated today in New York before 16:30; EODHD's index series
    includes it) is dropped, as `yahoo_equity` and `tiingo` do."""
    name = "eodhd"
    quality = "official"
    timeframes = ("1d",)
    range_by_days = True
    quotes = False                    # bars only: the collector skips the quote step (not a failure)
    supports_earnings = True          # the earnings calendar (`datafeeder earnings collect`); never part of the bars path
    supports_lookup_quote = True      # ONLY the one-time `datafeeder lookup` reads /real-time; the scheduled path never does
    incremental_window_days = 14      # an incremental run reads only the last 14 days (+ the splits since); a split in the overlap = one full refetch

    def __init__(self, now=None, token_file=None):
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._token_file = token_file
        self._index = False      # whether the last request was an index (an index answer has no splits part)
        self._asked_code = None  # the code of the last lookup quote request (the answer must name the same instrument)

    def _code(self, symbol: str) -> tuple[str, bool]:
        from datafeeder import futures      # lazy: futures imports this module
        if futures.parse(symbol) is not None:
            raise FeedError(f"eodhd serves stocks, ETFs and indices only, not the futures symbol {symbol!r}")
        s = check_symbol(symbol)
        m = _EODHD_INDEX_RE.match(s)
        if m:
            return f"{m.group(1)}.INDX", True
        return f"{s.replace('.', '-')}.US", False       # class shares: BRK.B -> BRK-B.US (unverified)

    def bars_request(self, symbol: str, timeframe: str = "1d", days: int | None = None) -> Request:
        if timeframe not in self.timeframes:
            raise FeedError(f"eodhd gives no {timeframe} bars here")
        code, index = self._code(symbol)
        token = read_eodhd_token(self._token_file)
        self._index = index
        start = EODHD_FIRST_START if days is None else (self._now().astimezone(timezone.utc).date() - timedelta(days=int(days))).isoformat()
        params = {"fmt": "json", "from": start}
        secret = {"api_token": token}
        companions = {} if index else {"splits": Request(f"{EODHD_URL}/splits/{code}", dict(params), secret_params=dict(secret),
                                                         retry_rate_limit=False, max_bytes=LARGE_BYTES)}
        return Request(f"{EODHD_URL}/eod/{code}", params, secret_params=secret, retry_rate_limit=False, companions=companions, bundle_as="eod",
                       max_bytes=LARGE_BYTES)

    def quote_request(self, symbol: str) -> Request:
        raise FeedError("eodhd gives bars only here (quotes are not implemented); use another provider for quotes")

    def lookup_quote_request(self, symbol: str) -> Request:
        """The quote of the one-time lookup (`datafeeder lookup`): GET /api/real-time/{CODE}. Delayed (US stocks about 15 minutes)."""
        code, index = self._code(symbol)
        token = read_eodhd_token(self._token_file)
        self._asked_code, self._index = code, index
        return Request(f"{EODHD_URL}/real-time/{code}", {"fmt": "json"}, secret_params={"api_token": token}, retry_rate_limit=False)

    def parse_lookup_quote(self, text: str) -> dict:
        """Shape probed live 2026-11-20: {code, timestamp (epoch s), gmtoffset, open, high, low, close, volume, previousClose, change,
        change_p}. Strict: a finite price above 0, an integer epoch timestamp, a finite volume and previousClose when present; anything
        else, or an answer for another instrument, is refused (nothing stored). An index has no volume (EODHD says 0): stored as None."""
        q = _eodhd_json(text, "quote")
        if not isinstance(q, dict):
            raise FeedError("unreadable eodhd quote (not an object)")
        if self._asked_code is not None and q.get("code") != self._asked_code:
            raise FeedError(f"eodhd answered for {str(q.get('code'))[:20]!r}, asked for {self._asked_code}; refusing to label the data")
        price, stamp = q.get("close"), q.get("timestamp")
        if not _is_num(price) or not math.isfinite(price) or price <= 0:
            raise FeedError("eodhd quote has no usable price")
        if not isinstance(stamp, int) or isinstance(stamp, bool) or stamp <= 0:
            raise FeedError("eodhd quote has no usable timestamp")
        try:
            when = datetime.fromtimestamp(stamp, timezone.utc)
        except (OverflowError, OSError, ValueError):
            raise FeedError("eodhd quote has no usable timestamp") from None
        out = {}
        for key, name, low in (("volume", "volume", 0), ("previousClose", "prev_close", 0)):
            v = q.get(key)
            if v is None:
                out[name] = None
            elif not _is_num(v) or not math.isfinite(v) or v < low or (key == "previousClose" and v <= 0):
                raise FeedError(f"eodhd quote has an unusable {key}; refusing to store it")
            else:
                out[name] = float(v)
        if self._index:
            out["volume"] = None
        return {"ts": when.isoformat(timespec="seconds"), "source": self.name, "price": float(price), "bid": None, "ask": None,
                "volume": out["volume"], "prev_close": out["prev_close"]}

    def parse_quote(self, text: str) -> dict:
        raise FeedError("eodhd gives bars only here (quotes are not implemented)")

    # earnings calendar (`datafeeder earnings collect`, earnings.py) ------------------------------------------------------
    def earnings_codes(self, symbols) -> dict[str, list[str]]:
        """EODHD code -> the symbols asked for under it (BRK.B and BRK-B both map to BRK-B.US, the bars mapping). An index or
        a futures symbol has no earnings reports: FeedError."""
        codes: dict[str, list[str]] = {}
        for raw in symbols:
            code, index = self._code(raw)
            if index:
                raise FeedError(f"{raw}: an index has no earnings calendar")
            sym = check_symbol(raw)
            if sym not in codes.setdefault(code, []):
                codes[code].append(sym)
        return codes

    def earnings_request(self, symbols, start: str, end: str) -> Request:
        """GET /api/calendar/earnings?symbols=A.US,B.US&from=&to=&fmt=json (shape UNVERIFIED against the real API; see
        parse_earnings). `start` and `end` are inclusive dates YYYY-MM-DD chosen by the caller (no default window)."""
        codes = self.earnings_codes(symbols)
        token = read_eodhd_token(self._token_file)
        params = {"fmt": "json", "symbols": ",".join(codes), "from": _eodhd_date(start), "to": _eodhd_date(end)}
        return Request(f"{EODHD_URL}/calendar/earnings", params, secret_params={"api_token": token}, retry_rate_limit=False)

    def parse_earnings(self, text: str, codes: dict) -> tuple[list[dict], int]:
        """The calendar answer as rows {symbol, report_date, period_end, timing, currency, estimate, actual}, plus how many
        entries were skipped. Expected (documented, NOT verified from this repo): {"type": "Earnings", ..., "earnings": [{code,
        report_date, date (fiscal period end), before_after_market, currency, actual, estimate, difference, percent}]}; a bare
        list is accepted too. Tolerant per entry: an entry that is not an object, has no valid report_date or names a code not
        asked for is skipped (counted); an unreadable period_end, number or currency becomes null; an unknown timing is
        `unknown`. An answer that is not JSON or has no list is refused (nothing stored)."""
        payload = _eodhd_json(text, "earnings reports")
        items = payload.get("earnings") if isinstance(payload, dict) else payload
        if not isinstance(items, list):
            raise FeedError("unreadable eodhd earnings reports (no list of earnings reports in the answer)")
        wanted = {str(k).upper(): v for k, v in codes.items()}
        rows, skipped = [], 0
        for item in items:
            syms = wanted.get(str(item.get("code", "")).strip().upper()) if isinstance(item, dict) else None
            report = _opt_date(item.get("report_date")) if syms else None
            if not syms or report is None:
                skipped += 1
                continue
            cur = item.get("currency")
            for sym in syms:
                rows.append({"symbol": sym, "report_date": report, "period_end": _opt_date(item.get("date")),
                             "timing": earnings_timing(item.get("before_after_market")),
                             "currency": cur.upper() if isinstance(cur, str) and _CURRENCY_RE.match(cur) else None,
                             "estimate": _opt_num(item.get("estimate")), "actual": _opt_num(item.get("actual"))})
        return rows, skipped

    @staticmethod
    def _ratios(raw) -> list[tuple[str, float]]:
        payload = _eodhd_json(raw, "splits") if isinstance(raw, str) else raw
        if not isinstance(payload, list):
            raise FeedError("unreadable eodhd splits (not a list)")
        out = []
        for r in payload:
            if not isinstance(r, dict) or "date" not in r or "split" not in r:
                raise FeedError("unreadable eodhd splits (a row lacks date or split); refusing to store the data")
            m = _EODHD_SPLIT_RE.match(r["split"]) if isinstance(r["split"], str) else None
            new, old = (float(m.group(1)), float(m.group(2))) if m else (0.0, 0.0)
            if not m or not (new > 0 and old > 0 and math.isfinite(new) and math.isfinite(old)):
                raise FeedError("eodhd gave an unusable split ratio; cannot split-adjust, refusing to store the data")
            out.append((_eodhd_date(r["date"]), new / old))
        return sorted(out)

    def parse_bars(self, text: str, since: str | None = None) -> list[dict]:
        env = _eodhd_json(text, "price data")
        if not isinstance(env, dict) or not isinstance(env.get("eod"), str):
            raise FeedError("unreadable eodhd price data (expected the fetcher's bundle)")
        payload = _eodhd_json(env["eod"], "price data")
        if not isinstance(payload, list):
            raise FeedError("unreadable eodhd price data (not a list)")
        raw_splits = env.get("splits")
        if raw_splits is None and not self._index:
            raise FeedError("eodhd answer lacks the splits part; cannot split-adjust a stock, refusing to store the data")
        ratios = self._ratios(raw_splits) if raw_splits is not None else []
        parsed = []
        for r in payload:
            if not isinstance(r, dict):
                raise FeedError("unreadable eodhd price data (a row is not an object)")
            missing = [k for k in ("date", "open", "high", "low", "close", "volume") if k not in r]
            if missing:
                raise FeedError(f"eodhd price data lacks the field {missing[0]!r} (expected date, open, high, low, close, volume); "
                                "refusing to store it")
            parsed.append((_eodhd_date(r["date"]), r["open"], r["high"], r["low"], r["close"], r["volume"]))
        now = self._now().astimezone(_NY)
        today = now.date().isoformat()
        session_over = (now.hour, now.minute) >= YAHOO_SESSION_DONE
        bars = {}
        for ts, o, h, l, c, v in parsed:
            if not all(_is_num(x) and math.isfinite(x) for x in (o, h, l, c, v)):
                continue       # a null or non-finite field: the bar is skipped, not trusted
            if (since and ts < since) or (ts == today and not session_over):
                continue
            factor = 1.0       # product of the new/old of every split dated AFTER this row
            for d, ratio in ratios:
                if ts < d <= today:        # a split dated after today (New York) has not happened yet
                    factor *= ratio
            bar = {"ts": ts, "open": o / factor, "high": h / factor, "low": l / factor, "close": c / factor, "volume": v * factor}
            if good_bar(bar):
                bars[ts] = bar
        return [bars[k] for k in sorted(bars)]


_CURRENCY_RE = re.compile(r"^[A-Za-z]{3}\Z")
_TIMING_WORDS = {
    "aftermarket": "after_market",
    "afterclose": "after_market",
    "afterhours": "after_market",
    "postmarket": "after_market",
    "timeafterhours": "after_market",
    "amc": "after_market",
    "beforemarket": "before_market",
    "beforeopen": "before_market",
    "premarket": "before_market",
    "timepremarket": "before_market",
    "bmo": "before_market",
    "timenotsupplied": "unknown",
}
_MCAP_UNITS = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}
_MCAP_RE = re.compile(r"^\$?\s*([+-]?\d+(?:\.\d+)?)\s*([KMBTkmbt])?\Z")
_QUARTER_END_RE = re.compile(r"^([A-Za-z]{3})[/\s-]+(\d{4})\Z")


def earnings_timing(value) -> str:
    """A provider's report timing as before_market | after_market | unknown (anything not recognised is unknown)."""
    if not isinstance(value, str):
        return "unknown"
    return _TIMING_WORDS.get(re.sub(r"[\s_-]+", "", value).lower(), "unknown")


def _opt_date(value) -> str | None:
    try:
        return _eodhd_date(value)
    except FeedError:
        return None


def _opt_num(value) -> float | None:
    """A finite number (or a numeric string) as float; anything else None (tolerant: an odd value is not stored)."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        v = float(value) if isinstance(value, (int, float, str)) else None
    except ValueError:
        return None
    return v if v is not None and math.isfinite(v) else None


def _opt_int(value) -> int | None:
    """A non-negative integer (or integer string); anything else None."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, str):
        s = value.strip().replace(",", "")
        if s.isascii() and s.isdecimal():
            return int(s)
    return None


def parse_eps_forecast(value) -> float | None:
    """Parse an EPS number or currency string like '$1.23', '($0.15)', '-$0.15' or 'N/A' into float | None."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(value) else None
    if not isinstance(value, str):
        return None
    s = value.strip()
    if not s or s.upper() in ("N/A", "NA", "-", "--", "NULL", "NONE"):
        return None
    neg = s.startswith("(") and s.endswith(")")
    if neg:
        s = s[1:-1].strip()
    if s.startswith("-"):
        neg = not neg
        s = s[1:].strip()
    elif s.startswith("+"):
        s = s[1:].strip()
    s = s.lstrip("$").strip().replace(",", "")
    v = _opt_num(s)
    if v is None:
        return None
    return -v if neg and v != 0 else v


def parse_market_cap(value) -> float | None:
    """Parse market cap like '$1,234,567,890', '$12.3B', '$450M', or numeric USD into a positive float | None."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(value) and value > 0 else None
    if not isinstance(value, str):
        return None
    s = value.strip().replace(",", "")
    if not s or s.upper() in ("N/A", "NA", "-", "--", "NULL", "NONE"):
        return None
    m = _MCAP_RE.match(s)
    if not m:
        return None
    v = _opt_num(m.group(1))
    if v is None or v <= 0:
        return None
    unit = (m.group(2) or "").upper()
    res = v * _MCAP_UNITS.get(unit, 1.0)
    return res if math.isfinite(res) and res > 0 else None


def parse_fiscal_period_end(value) -> str | None:
    """Accept YYYY-MM-DD or Nasdaq's 'MMM/YYYY' (e.g. 'Nov/2026' -> '2026-11-30')."""
    d = _opt_date(value)
    if d is not None or not isinstance(value, str):
        return d
    m = _QUARTER_END_RE.match(value.strip())
    if not m:
        return None
    mon = _MONTHS.get(m.group(1).lower())
    year = int(m.group(2))
    if mon is None or not 1900 <= year <= 9999:
        return None
    last_day = calendar.monthrange(year, mon)[1]
    return f"{year:04d}-{mon:02d}-{last_day:02d}"


def _stock_earnings_codes(provider_name: str, symbols) -> dict[str, list[str]]:
    """Map stock symbols (both raw and dot-to-dash form) to the requested symbols; refuse indices and futures."""
    from datafeeder import futures
    codes: dict[str, list[str]] = {}
    for raw in symbols:
        if futures.parse(raw) is not None:
            raise FeedError(f"{provider_name} serves stock earnings reports only, not the futures symbol {raw!r}")
        sym = check_symbol(raw)
        if sym.startswith("_"):
            raise FeedError(f"{raw}: an index has no earnings calendar")
        for key in (sym, sym.replace(".", "-")):
            if sym not in codes.setdefault(key, []):
                codes[key].append(sym)
    return codes


def _valid_calendar_symbol(raw: str) -> str | None:
    """Return canonical stock symbol if valid for the store (not an index or futures), else None."""
    from datafeeder import futures
    s = (raw or "").strip().upper()
    if not s or s.startswith("_") or futures.parse(s) is not None:
        return None
    try:
        return check_symbol(s)
    except FeedError:
        return None


# ---- Alpha Vantage: 3-month forward earnings calendar CSV (official API; key in `<home>/secrets/alphavantage.token`) ---------
# Tested live 2026-11-25: GET https://www.alphavantage.co/query?function=EARNINGS_CALENDAR&horizon=3month&apikey=... returns the
# full 3-month forward calendar across all symbols in ONE CSV response with header:
# symbol,name,reportDate,fiscalDateEnding,estimate,currency[,timeOfTheDay].
# Primary earnings provider per D-2026-12-26-13/-19 (free tier 25 requests/day, so the daily batch in earnings.py caches the
# day's answer); the fallback when that quota is exhausted is the Finnhub free US calendar (60 calls/min) - a note only, no
# adapter here (earnings.FINNHUB_FALLBACK). The key is read from a file path only, never printed or stored.
ALPHAVANTAGE_HOST = "www.alphavantage.co"
ALPHAVANTAGE_URL = f"https://{ALPHAVANTAGE_HOST}/query"
ALPHAVANTAGE_TOKEN_FILE = "alphavantage.token"


def read_alphavantage_token(path=None) -> str:
    return _read_secret_token("alphavantage", ALPHAVANTAGE_TOKEN_FILE, path)


class AlphaVantageProvider:
    """Forward earnings calendar from Alpha Vantage (CSV, one request for all symbols over a 3-month horizon)."""
    name = "alphavantage"
    quality = "official"
    timeframes = ()
    supports_earnings = True
    supports_calendar_earnings = True
    single_calendar_request = True

    def __init__(self, token_file=None):
        self._token_file = token_file

    def bars_request(self, symbol: str, timeframe: str = "1d") -> Request:
        raise FeedError("alphavantage serves the earnings calendar only here")

    def parse_bars(self, text: str, since: str | None = None) -> list[dict]:
        raise FeedError("alphavantage serves the earnings calendar only here")

    def quote_request(self, symbol: str) -> Request:
        raise FeedError("alphavantage serves the earnings calendar only here")

    def parse_quote(self, text: str) -> dict:
        raise FeedError("alphavantage serves the earnings calendar only here")

    def earnings_codes(self, symbols) -> dict[str, list[str]]:
        return _stock_earnings_codes(self.name, symbols)

    def earnings_calendar_request(self, start: str, end: str) -> Request:
        _eodhd_date(start)
        _eodhd_date(end)
        token = read_alphavantage_token(self._token_file)
        return Request(ALPHAVANTAGE_URL, {"function": "EARNINGS_CALENDAR", "horizon": "3month"},
                       secret_params={"apikey": token}, retry_rate_limit=False, max_bytes=LARGE_BYTES)

    def earnings_request(self, symbols, start: str, end: str) -> Request:
        self.earnings_codes(symbols)
        return self.earnings_calendar_request(start, end)

    def parse_earnings(self, text: str, codes: dict | None = None) -> tuple[list[dict], int]:
        """Parse Alpha Vantage EARNINGS_CALENDAR CSV. When `codes` is None (`--all`), keep every valid stock symbol."""
        if not isinstance(text, str):
            raise FeedError("unreadable alphavantage earnings reports")
        clean = text.lstrip("\ufeff").strip()
        if not clean or clean.startswith("{") or clean.startswith("<"):
            raise FeedError("unreadable alphavantage earnings reports (expected CSV with symbol,reportDate)")
        reader = csv.DictReader(io.StringIO(clean))
        fields = [f.strip() for f in (reader.fieldnames or ()) if isinstance(f, str)]
        if "symbol" not in fields or "reportDate" not in fields:
            raise FeedError("unreadable alphavantage earnings reports (expected CSV with symbol,reportDate)")
        wanted = {str(k).upper(): v for k, v in codes.items()} if codes is not None else None
        rows, skipped = [], 0
        for item in reader:
            if not isinstance(item, dict):
                skipped += 1
                continue
            raw_sym = (item.get("symbol") or "").strip().upper()
            if wanted is not None:
                syms = wanted.get(raw_sym) or wanted.get(raw_sym.replace(".", "-"))
            else:
                valid = _valid_calendar_symbol(raw_sym)
                syms = [valid] if valid else None
            report = _opt_date((item.get("reportDate") or "").strip()) if syms else None
            if not syms or report is None:
                skipped += 1
                continue
            cur = (item.get("currency") or "").strip().upper()
            period_end = _opt_date((item.get("fiscalDateEnding") or "").strip())
            est = parse_eps_forecast(item.get("estimate"))
            timing = earnings_timing(item.get("timeOfTheDay") or item.get("timing"))
            for sym in syms:
                rows.append({
                    "symbol": sym,
                    "report_date": report,
                    "period_end": period_end,
                    "timing": timing,
                    "currency": cur if _CURRENCY_RE.match(cur) else None,
                    "estimate": est,
                    "actual": None,
                    "market_cap": None,
                    "num_estimates": None,
                })
        return rows, skipped


# ---- Nasdaq: daily earnings calendar JSON with marketCap and noOfEsts (free, unofficial, no API key) -------------------------
# Tested live 2026-11-25: GET https://api.nasdaq.com/api/calendar/earnings?date=YYYY-MM-DD returns JSON with `data.rows`:
# [{symbol, name, time ('time-after-hours'|'time-pre-market'|'time-not-supplied'), epsForecast ('$1.23'|'($0.15)'),
#   noOfEsts, marketCap ('$1,234,567,890'|'$12.3B'), fiscalQuarterEnding ('Nov/2026')}].
NASDAQ_HOST = "api.nasdaq.com"
NASDAQ_URL = f"https://{NASDAQ_HOST}/api/calendar/earnings"
NASDAQ_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
}


class NasdaqProvider:
    """Daily earnings calendar from Nasdaq (includes market cap and analyst estimate count)."""
    name = "nasdaq"
    quality = "unofficial"
    timeframes = ()
    supports_earnings = True
    supports_calendar_earnings = True
    earnings_by_day = True
    # Never the owner of a report date another provider stored: it only adds market cap, estimate count and missing fields.
    calendar_enrich_only = True

    def __init__(self):
        self._last_day: str | None = None

    def bars_request(self, symbol: str, timeframe: str = "1d") -> Request:
        raise FeedError("nasdaq serves the earnings calendar only here")

    def parse_bars(self, text: str, since: str | None = None) -> list[dict]:
        raise FeedError("nasdaq serves the earnings calendar only here")

    def quote_request(self, symbol: str) -> Request:
        raise FeedError("nasdaq serves the earnings calendar only here")

    def parse_quote(self, text: str) -> dict:
        raise FeedError("nasdaq serves the earnings calendar only here")

    def earnings_codes(self, symbols) -> dict[str, list[str]]:
        return _stock_earnings_codes(self.name, symbols)

    def earnings_day_request(self, day: str) -> Request:
        d = _eodhd_date(day)
        self._last_day = d
        return Request(NASDAQ_URL, {"date": d}, headers=dict(NASDAQ_HEADERS), retry_rate_limit=False, max_bytes=LARGE_BYTES)

    def earnings_request(self, symbols, start: str, end: str) -> Request:
        self.earnings_codes(symbols)
        _eodhd_date(end)
        return self.earnings_day_request(start)

    def parse_earnings(self, text: str, codes: dict | None = None, *,
                       report_date: str | None = None) -> tuple[list[dict], int]:
        """Parse Nasdaq calendar JSON for one date (`report_date` or the last requested day). `codes=None` keeps all valid symbols."""
        payload = _json(text, "nasdaq earnings reports")
        data = payload.get("data")
        if isinstance(data, dict):
            items = data.get("rows")
            if items is None and ("rows" in data or "asOf" in data or "headers" in data):
                items = []
        else:
            items = payload.get("rows")
        if not isinstance(items, list):
            raise FeedError("unreadable nasdaq earnings reports (no rows list in the answer)")
        default_day = _opt_date(report_date) if report_date else self._last_day
        wanted = {str(k).upper(): v for k, v in codes.items()} if codes is not None else None
        rows, skipped = [], 0
        for item in items:
            if not isinstance(item, dict):
                skipped += 1
                continue
            # Nasdaq writes class shares with a slash (BF/B); the store uses a dot
            raw_sym = str(item.get("symbol") or "").strip().upper().replace("/", ".")
            if wanted is not None:
                syms = wanted.get(raw_sym) or wanted.get(raw_sym.replace(".", "-"))
            else:
                valid = _valid_calendar_symbol(raw_sym)
                syms = [valid] if valid else None
            report = _opt_date(item.get("report_date") or item.get("reportDate") or item.get("date")) or default_day
            if not syms or report is None:
                skipped += 1
                continue
            period_end = parse_fiscal_period_end(item.get("fiscalQuarterEnding") or item.get("period_end"))
            timing = earnings_timing(item.get("time") or item.get("timing"))
            est = parse_eps_forecast(item.get("epsForecast") if "epsForecast" in item else item.get("estimate"))
            act = parse_eps_forecast(item.get("eps") if "eps" in item else item.get("actual"))
            mcap = parse_market_cap(item.get("marketCap") if "marketCap" in item else item.get("market_cap"))
            n_est = _opt_int(item.get("noOfEsts") if "noOfEsts" in item else item.get("num_estimates"))
            cur_raw = item.get("currency")
            cur = cur_raw.upper() if isinstance(cur_raw, str) and _CURRENCY_RE.match(cur_raw) else "USD"
            for sym in syms:
                rows.append({
                    "symbol": sym,
                    "report_date": report,
                    "period_end": period_end,
                    "timing": timing,
                    "currency": cur,
                    "estimate": est,
                    "actual": act,
                    "market_cap": mcap,
                    "num_estimates": n_est,
                })
        return rows, skipped


def _is_num(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def _tz(meta: dict):
    try:
        return ZoneInfo(meta["exchangeTimezoneName"])
    except (KeyError, TypeError, ValueError, ZoneInfoNotFoundError):
        offset = meta.get("gmtoffset")
        return timezone(timedelta(seconds=offset)) if _is_num(offset) else timezone.utc


ADAPTERS = {
    "cboe": CboeProvider,
    "yahoo": YahooFrontProvider,
    "yahoo_equity": YahooEquityProvider,
    "tiingo": TiingoProvider,
    "eodhd": EodhdProvider,
    "alphavantage": AlphaVantageProvider,
    "nasdaq": NasdaqProvider,
}
# Shipped examples (example, not a recommendation). Nothing is enabled until the user adopts one with an interval.
EXAMPLE_PROVIDERS = (
    {"name": "cboe", "adapter": "cboe", "hosts": [CBOE_HOST], "quality": "delayed"},
    {"name": "yahoo", "adapter": "yahoo", "hosts": [YAHOO_HOST], "quality": "unofficial"},
    {"name": "yahoo_equity", "adapter": "yahoo_equity", "hosts": [YAHOO_HOST], "quality": "unofficial"},
    {"name": "tiingo", "adapter": "tiingo", "hosts": [TIINGO_HOST], "quality": "official"},
    {"name": "eodhd", "adapter": "eodhd", "hosts": [EODHD_HOST], "quality": "official"},
    {"name": "alphavantage", "adapter": "alphavantage", "hosts": [ALPHAVANTAGE_HOST], "quality": "official"},
    {"name": "nasdaq", "adapter": "nasdaq", "hosts": [NASDAQ_HOST], "quality": "unofficial"},
)
EXAMPLE_ALLOWED_DOMAINS = (CBOE_HOST, YAHOO_HOST, TIINGO_HOST, EODHD_HOST, ALPHAVANTAGE_HOST, NASDAQ_HOST)


def make_provider(adapter: str) -> Provider:
    try:
        return ADAPTERS[adapter]()
    except KeyError:
        raise FeedError(f"unknown provider adapter {adapter!r}; known: {', '.join(sorted(ADAPTERS))}") from None


def quality_of(adapter: str) -> str:
    cls = ADAPTERS.get(adapter)
    return cls.quality if cls else "n/a"
