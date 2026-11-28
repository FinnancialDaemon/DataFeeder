"""yahoo_equity adapter: US stocks and ETFs on Yahoo's unofficial chart endpoint. Recorded-shape fixtures, no network.

Shape verified live 2026-11-20 (XLK, range=10y, interval=1d, events=div|split); the fixture is that shape, trimmed."""
import json
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from datafeeder import providers
from datafeeder.clock import FakeClock
from datafeeder.collector import backfill, collect
from datafeeder.errors import FeedError
from datafeeder.fetch import Response
from datafeeder.providers import YahooEquityProvider, YahooFrontProvider, make_provider

pytestmark = pytest.mark.unit
NY = ZoneInfo("America/New_York")


def ny(y, m, d, h=9, mi=30):
    return int(datetime(y, m, d, h, mi, tzinfo=NY).timestamp())


# Sessions: Fri 2026-01-02, Mon 01-05, Tue 01-06 (null row), Wed 01-07, Thu 01-08 (the last one may be live).
STAMPS = [ny(2026, 1, 2), ny(2026, 1, 5), ny(2026, 1, 6), ny(2026, 1, 7), ny(2026, 1, 8)]


def chart(symbol="XLK", instrument="ETF", stamps=None, **meta):
    stamps = STAMPS if stamps is None else stamps
    n = len(stamps)
    base = [10.0 + i for i in range(n)]
    q = {"open": [b for b in base], "high": [b + 2 for b in base], "low": [b - 1 for b in base],
         "close": [b + 1 for b in base], "volume": [1000 + i for i in range(n)]}
    if n > 2:
        for k in q:
            q[k][2] = None
    return json.dumps({"chart": {"error": None, "result": [{
        "meta": {"symbol": symbol, "instrumentType": instrument, "exchangeTimezoneName": "America/New_York", "dataGranularity": "1d",
                 "regularMarketPrice": 150.5, "regularMarketTime": ny(2026, 1, 8, 15, 59), "regularMarketVolume": 4_200_000,
                 "previousClose": 149.0, "chartPreviousClose": 148.0, **meta},
        "timestamp": stamps,
        "events": {"dividends": {}, "splits": {}},
        "indicators": {"quote": [q], "adjclose": [{"adjclose": [x * 0.5 for x in q["close"] if x is not None] + [None] * (n - 4)}]}}]}})


def at(y, m, d, h, mi=0):
    return lambda: datetime(y, m, d, h, mi, tzinfo=NY).astimezone(timezone.utc)


def prov(now=at(2026, 1, 9, 12), name=None):
    p = YahooEquityProvider(now=now)
    if name:
        p.name = name
    return p


# ---- identity and registry ----------------------------------------------------------------------------------------------
def test_identity_registry_and_example():
    p = make_provider("yahoo_equity")
    assert isinstance(p, YahooEquityProvider)
    assert (p.name, p.quality, p.timeframes) == ("yahoo_equity", "unofficial", ("1d",))
    assert not getattr(p, "futures", False)
    assert providers.ADAPTERS["yahoo_equity"] is YahooEquityProvider
    assert providers.quality_of("yahoo_equity") == "unofficial"
    ex = {e["name"]: e for e in providers.EXAMPLE_PROVIDERS}
    assert ex["yahoo_equity"] == {"name": "yahoo_equity", "adapter": "yahoo_equity",
                                  "hosts": ["query1.finance.yahoo.com"], "quality": "unofficial"}
    assert "enabled" not in ex["yahoo_equity"] and "interval_s" not in ex["yahoo_equity"]
    assert providers.EXAMPLE_ALLOWED_DOMAINS == ("cdn-api.cboe.com", "query1.finance.yahoo.com", "api.tiingo.com", "eodhd.com",
                                                 "www.alphavantage.co", "api.nasdaq.com")


def test_the_futures_adapter_is_untouched():
    f = YahooFrontProvider()
    assert f.name == "yahoo" and f.futures is True
    req = f.bars_request("ES:FUT:2026-12")
    assert req.url.endswith("/ES=F") and req.params == {"range": "5d", "interval": "1d"}


# ---- requests -----------------------------------------------------------------------------------------------------------
def test_bars_request_range_follows_the_days_asked():
    p = prov()
    r = p.bars_request("xlk", "1d")
    assert r.url == "https://query1.finance.yahoo.com/v8/finance/chart/XLK"
    assert r.params == {"period1": "0", "period2": "9999999999", "interval": "1d", "events": "div|split"}           # no days: everything
    for days, rng in ((30, "5y"), (365 * 5, "5y"), (365 * 5 + 1, "10y"), (365 * 10, "10y"), (365 * 10 + 1, "max"), (None, "max")):
        got = p.bars_request("XLK", "1d", days=days).params
        assert (got["range"] if rng != "max" else (got["period1"], "range" in got)) == (rng if rng != "max" else ("0", False)), days


def test_quote_request_and_class_dot_symbols():
    p = prov()
    r = p.quote_request("XLK")
    assert r.url.endswith("/chart/XLK") and r.params == {"range": "1d", "interval": "1d"}
    assert p.bars_request("BRK.B").url.endswith("/chart/BRK-B")                 # Yahoo writes class shares with a dash


def test_timeframe_and_symbol_refusals():
    p = prov()
    with pytest.raises(FeedError, match="no 1h bars"):
        p.bars_request("XLK", "1h")
    for bad in ("ES:FUT:2026-12", "ES:FUT:front", "_VIX", "bad symbol", "", "^GSPC", "ES=F"):
        with pytest.raises(FeedError):
            p.bars_request(bad)
        with pytest.raises(FeedError):
            p.quote_request(bad)
    with pytest.raises(FeedError, match="stocks and ETFs only"):
        p.bars_request("ES:FUT:2026-12")


# ---- bars ---------------------------------------------------------------------------------------------------------------
def test_bars_use_plain_close_ny_dates_and_skip_null_rows():
    p = prov()
    p.bars_request("XLK")
    bars = p.parse_bars(chart())
    assert [b["ts"] for b in bars] == ["2026-01-02", "2026-01-05", "2026-01-07", "2026-01-08"]     # 01-06 is the null row
    assert bars[0] == {"ts": "2026-01-02", "open": 10.0, "high": 12.0, "low": 9.0, "close": 11.0, "volume": 1000.0}
    assert bars[3]["close"] == 15.0, "the plain close, not adjclose (which the fixture halves)"


def test_the_date_is_the_new_york_date_not_utc():
    # 21:00 UTC-day-before-looking stamps: an open at 00:30 NY is the previous UTC day, 19:30 NY is already the next UTC day.
    p = prov()
    p.bars_request("XLK")
    late = int(datetime(2026, 1, 5, 19, 30, tzinfo=NY).timestamp())      # 2026-01-06 00:30 UTC
    early = int(datetime(2026, 1, 7, 0, 30, tzinfo=NY).timestamp())      # 2026-01-07 05:30 UTC (same day)
    assert [b["ts"] for b in p.parse_bars(chart(stamps=[late, early]))] == ["2026-01-05", "2026-01-07"]


def test_since_is_inclusive_like_cboe():
    p = prov()
    p.bars_request("XLK")
    assert [b["ts"] for b in p.parse_bars(chart(), since="2026-01-05")] == ["2026-01-05", "2026-01-07", "2026-01-08"]
    assert p.parse_bars(chart(), since="2027-01-01") == []


def test_bad_rows_are_skipped_and_good_bar_applies():
    p = prov()
    p.bars_request("XLK")
    doc = json.loads(chart())
    q = doc["chart"]["result"][0]["indicators"]["quote"][0]
    q["volume"][0] = None                 # a null volume is skipped (any null field), not stored as 0
    q["close"][1] = float("nan")          # json.dumps writes NaN; json.loads reads it: non-finite is skipped
    q["high"][3], q["low"][3] = 1.0, 5.0  # high < low
    q["open"][4] = -3                     # a price at or below 0
    assert p.parse_bars(json.dumps(doc)) == []


def test_in_progress_bar_is_dropped_before_the_close_and_kept_after():
    # The Cboe path keeps a live bar and refetches it (since is inclusive); this adapter drops it instead (stated in the docs).
    for now, kept in ((at(2026, 1, 8, 11), False), (at(2026, 1, 8, 16, 29), False), (at(2026, 1, 8, 16, 30), True),
                      (at(2026, 1, 8, 23), True), (at(2026, 1, 9, 9), True)):
        p = prov(now)
        p.bars_request("XLK")
        got = [b["ts"] for b in p.parse_bars(chart())]
        assert ("2026-01-08" in got) is kept, now()
        assert got[:3] == ["2026-01-02", "2026-01-05", "2026-01-07"]


def test_unreadable_data_is_a_feed_error():
    p = prov()
    p.bars_request("XLK")
    for junk in ("<html>", "[1]", "", json.dumps({"chart": {"result": None, "error": {"description": "No data found"}}}),
                 json.dumps({"chart": {"result": [{"meta": {"instrumentType": "ETF"}, "indicators": {}}]}})):
        with pytest.raises(FeedError):
            p.parse_bars(junk)
    with pytest.raises(FeedError, match="No data found"):
        p.parse_bars(json.dumps({"chart": {"result": None, "error": {"description": "No data found"}}}))


# ---- instrument type and symbol check ------------------------------------------------------------------------------------
def test_etf_and_equity_are_accepted_others_refused():
    for ok in ("ETF", "EQUITY"):
        p = prov()
        p.bars_request("XLK")
        assert p.parse_bars(chart(instrument=ok))
    for bad in ("FUTURE", "INDEX", "MUTUALFUND", "CRYPTOCURRENCY", "CURRENCY", None):
        p = prov()
        p.bars_request("XLK")
        meta = {"instrumentType": bad} if bad else {}
        text = chart(instrument=bad or "X")
        if bad is None:
            doc = json.loads(text)
            del doc["chart"]["result"][0]["meta"]["instrumentType"]
            text = json.dumps(doc)
        with pytest.raises(FeedError, match="stocks and ETFs only"):
            p.parse_bars(text)
        with pytest.raises(FeedError, match="stocks and ETFs only"):
            p.quote_request("XLK") and p.parse_quote(text)


def test_response_for_another_symbol_is_refused():
    p = prov()
    p.bars_request("XLK")
    with pytest.raises(FeedError, match="asked for XLK"):
        p.parse_bars(chart(symbol="XLF"))
    p.bars_request("BRK.B")
    assert p.parse_bars(chart(symbol="BRK-B"))


# ---- quote --------------------------------------------------------------------------------------------------------------
def test_quote_has_the_cboe_keys():
    p = prov(name="yahoo_equity")
    p.quote_request("XLK")
    q = p.parse_quote(chart())
    cboe = providers.parse_cboe_quote({"data": {"current_price": 1}, "timestamp": "T"})
    assert set(q) == set(cboe) == {"ts", "source", "price", "bid", "ask", "volume", "prev_close"}
    assert q == {"ts": datetime.fromtimestamp(ny(2026, 1, 8, 15, 59), timezone.utc).isoformat(timespec="seconds"),
                 "source": "yahoo_equity", "price": 150.5, "bid": None, "ask": None, "volume": 4_200_000.0, "prev_close": 149.0}


def test_quote_source_follows_a_renamed_provider_and_bad_prices_fail():
    p = prov(name="my_yahoo")
    p.quote_request("XLK")
    assert p.parse_quote(chart())["source"] == "my_yahoo"
    for bad in (0, -1, "x", True, None, float("nan")):
        with pytest.raises(FeedError, match="no usable price"):
            p.parse_quote(chart(regularMarketPrice=bad))
    with pytest.raises(FeedError, match="no usable price"):
        p.parse_quote(chart(regularMarketTime=None))
    assert p.parse_quote(chart(previousClose=None, chartPreviousClose=None))["prev_close"] is None


# ---- collector, backfill and the store with a provider that is not called cboe -------------------------------------------
class Fetcher:
    def __init__(self, text_by_symbol):
        self.texts, self.requests = text_by_symbol, []

    def fetch(self, req):
        self.requests.append(req)
        sym = req.url.rsplit("/", 1)[1]
        return Response(200, self.texts[sym], {})


@pytest.fixture
def clock():
    return FakeClock(datetime(2026, 1, 9, 17, 0, tzinfo=timezone.utc))      # Fri 12:00 NY


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


def test_first_collect_uses_range_by_backfill_days_and_stores_under_the_provider_name(store, clock):
    f = Fetcher({"XLK": chart()})
    rep = collect(["XLK"], store, prov(name="yahoo_equity"), f, clock, backfill_days=400, kinds=("bars",))
    assert rep.ok and rep.new_bars == 4
    assert f.requests[0].params == {"range": "5y", "interval": "1d", "events": "div|split"}
    assert store.last_bar_source("XLK") == "yahoo_equity"
    # incremental: the range covers back to the oldest stored bar, so the re-adjustment check has its overlap
    f2 = Fetcher({"XLK": chart()})
    assert collect(["XLK"], store, prov(), f2, clock, kinds=("bars",)).ok
    assert f2.requests[0].params["range"] == "5y"


def test_first_collect_without_days_asks_for_max(store, clock):
    f = Fetcher({"XLK": chart()})
    collect(["XLK"], store, prov(), f, clock, kinds=("bars",))
    assert f.requests[0].params["period1"] == "0" and "range" not in f.requests[0].params


def test_collect_quote_through_the_collector(store, clock):
    f = Fetcher({"XLK": chart()})
    rep = collect(["XLK"], store, prov(name="yahoo_equity"), f, clock, kinds=("quote",))
    assert rep.ok and rep.quotes == 1 and f.requests[0].params == {"range": "1d", "interval": "1d"}
    assert store.last_quote("XLK")["source"] == "yahoo_equity"


def test_futures_form_symbol_fails_in_the_collector_with_a_clear_error(store, clock):
    rep = collect(["ES:FUT:2026-12"], store, prov(), Fetcher({}), clock, kinds=("bars",))
    assert rep.symbols_failed == 1 and "stocks and ETFs only" in rep.errors[0]


def test_backfill_with_yahoo_equity_extends_history_and_picks_range(store, clock):
    collect(["XLK"], store, prov(), Fetcher({"XLK": chart()}), clock, kinds=("bars",))
    stamps = [ny(2025, 12, 29), ny(2025, 12, 30)] + STAMPS
    doc = json.loads(chart(stamps=stamps))
    base = [5.0, 6.0] + [10.0 + j for j in range(5)]            # the overlapping bars equal the stored ones
    q = {"open": base, "high": [b + 2 for b in base], "low": [b - 1 for b in base], "close": [b + 1 for b in base],
         "volume": [900.0, 901.0] + [1000.0 + j for j in range(5)]}
    for k in q:
        q[k] = list(q[k])
        q[k][4] = None                                           # the 01-06 null row
    doc["chart"]["result"][0]["indicators"]["quote"] = [q]
    f = Fetcher({"XLK": json.dumps(doc)})
    rep = backfill(["XLK"], store, prov(name="yahoo_equity"), f, clock, days=2000)
    assert rep.ok and rep.new_bars == 2, rep.errors
    assert f.requests[0].params["range"] == "10y"
    assert [b["ts"] for b in store.read_bars("XLK")][:2] == ["2025-12-29", "2025-12-30"]


def test_two_providers_for_one_symbol_share_one_bars_row(store, clock):
    """Documented behaviour, not a bug of this adapter: `bars` is keyed (symbol, timeframe, ts) with no provider, so a later
    write from another provider REPLACES the same date's row; `bars_log` keeps both versions with their source."""
    from datafeeder.providers import CboeProvider
    cboe = {"data": [{"date": "2026-01-05", "open": 10, "high": 12, "low": 9, "close": 11, "volume": 5}]}
    collect(["XLK"], store, CboeProvider(), type("F", (), {"fetch": lambda s, r: Response(200, json.dumps(cboe), {})})(),
            clock, kinds=("bars",))
    collect(["XLK"], store, prov(name="yahoo_equity"), Fetcher({"XLK": chart()}), clock, kinds=("bars",))
    rows = {b["ts"]: b for b in store.read_bars("XLK")}
    assert rows["2026-01-05"]["close"] == 12.0                  # yahoo_equity's value replaced Cboe's 11
    assert store.bar_sources("XLK", "1d", "2026-01-05", "2026-01-05") == ["cboe", "yahoo_equity"]
    assert store.last_bar_source("XLK") == "yahoo_equity"


def test_monthly_granularity_is_refused_not_stored_as_daily():
    # range=max made Yahoo answer with monthly bars (2026-11-20); they must never be stored as daily bars
    p = prov()
    p.bars_request("XLK")
    with pytest.raises(FeedError, match="not daily"):
        p.parse_bars(chart(dataGranularity="1mo"))
