"""Cboe parsing (fixtures from the trading system's tests), the adapter interface and the HTTP fetcher (no network)."""
import json

import httpx
import pytest
import respx

from datafeeder import providers
from datafeeder.errors import FeedError
from datafeeder.fetch import HttpFetcher, Request, check_symbol, resolve_contact, user_agent, valid_contact
from datafeeder.providers import CboeProvider, make_provider, parse_cboe_bars, parse_cboe_quote

pytestmark = pytest.mark.unit

CHART = {"data": [{"date": "2026-01-02", "open": 10, "high": 11, "low": 9, "close": 10.5, "volume": 100},
                  {"date": "2026-01-05", "open": 10.5, "high": 12, "low": 10, "close": 11, "volume": 120},
                  {"date": "bad", "open": "x"}]}
QUOTE = {"timestamp": "2026-01-05 12:00:00", "data": {"current_price": 11.2, "bid": 11.1, "ask": 11.3, "volume": 5,
                                                       "prev_day_close": 11, "last_trade_time": "2026-01-05T11:59:00"}}


def test_cboe_bars_skip_malformed_rows_and_sort():
    bars = parse_cboe_bars(CHART)
    assert [b["ts"] for b in bars] == ["2026-01-02", "2026-01-05"]            # the malformed row is skipped
    assert bars[0] == {"ts": "2026-01-02", "open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "volume": 100.0}
    shuffled = {"data": list(reversed(CHART["data"]))}
    assert [b["ts"] for b in parse_cboe_bars(shuffled)] == ["2026-01-02", "2026-01-05"]


def test_cboe_since_is_inclusive_so_the_last_bar_is_refetched():
    assert [b["ts"] for b in parse_cboe_bars(CHART, since="2026-01-02")] == ["2026-01-02", "2026-01-05"]
    assert [b["ts"] for b in parse_cboe_bars(CHART, since="2026-01-03")] == ["2026-01-05"]
    assert parse_cboe_bars(CHART, since="2027-01-01") == []


def test_cboe_bars_tolerate_junk_payloads():
    assert parse_cboe_bars({}) == [] and parse_cboe_bars({"data": None}) == []
    assert parse_cboe_bars({"data": ["x", 3, None, {"date": "2026-01-02"}]}) == []
    assert parse_cboe_bars({"data": [{"date": "2026-01-02", "open": 1, "high": 1, "low": 1, "close": 1}]})[0]["volume"] == 0.0


def test_cboe_quote():
    q = parse_cboe_quote(QUOTE)
    assert q == {"ts": "2026-01-05T11:59:00", "source": "cboe", "price": 11.2, "bid": 11.1, "ask": 11.3, "volume": 5.0,
                 "prev_close": 11.0}
    assert parse_cboe_quote({"timestamp": "T", "data": {"current_price": 3}})["ts"] == "T"      # falls back to the payload time
    for bad in ({"data": {}}, {}, {"data": {"current_price": 0}}, {"data": {"current_price": -1}},
                {"data": {"current_price": "11"}}, {"data": {"current_price": True}}):
        with pytest.raises(FeedError):
            parse_cboe_quote(bad)
    assert parse_cboe_quote({"data": {"current_price": 3, "bid": "n/a"}})["bid"] is None


def test_adapter_builds_requests_with_validated_symbols_and_parses_text():
    p = CboeProvider()
    assert p.bars_request("nvda").url == "https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/NVDA.json"
    assert p.quote_request(" brk-b ").url.endswith("/quotes/BRK-B.json")
    for bad in ("", "../x", "AAPL/../../y", "A B", "A" * 11):
        with pytest.raises(FeedError):
            p.bars_request(bad)
        with pytest.raises(FeedError):
            p.quote_request(bad)
    with pytest.raises(FeedError, match="1h"):
        p.bars_request("NVDA", "1h")
    assert len(p.parse_bars(json.dumps(CHART))) == 2 and p.parse_quote(json.dumps(QUOTE))["price"] == 11.2
    for junk in ("<html>", "[1,2]", ""):
        with pytest.raises(FeedError):
            p.parse_bars(junk)
        with pytest.raises(FeedError):
            p.parse_quote(junk)


def test_registry_and_examples_are_labelled_and_none_is_enabled():
    assert set(providers.ADAPTERS) == {"cboe", "yahoo", "yahoo_equity", "tiingo", "eodhd", "alphavantage", "nasdaq"}
    assert all("enabled" not in e and "interval_s" not in e for e in providers.EXAMPLE_PROVIDERS)   # no default interval
    assert "example, not a recommendation" == providers.EXAMPLE_LABEL
    assert providers.EXAMPLE_ALLOWED_DOMAINS == ("cdn-api.cboe.com", "query1.finance.yahoo.com", "api.tiingo.com", "eodhd.com",
                                                 "www.alphavantage.co", "api.nasdaq.com")
    assert providers.quality_of("cboe") == "delayed" and providers.quality_of("yahoo") == "unofficial" and providers.quality_of("ibkr") == "n/a"
    with pytest.raises(FeedError, match="unknown provider adapter"):
        make_provider("nope")


def test_the_interface_admits_another_provider():
    class Fake:
        name, quality, timeframes = "fake", "realtime", ("1d",)

        def bars_request(self, symbol, timeframe="1d"): return Request("https://x.test/b")
        def parse_bars(self, text, since=None): return []
        def quote_request(self, symbol): return Request("https://x.test/q")
        def parse_quote(self, text): return {"ts": "t", "source": "fake", "price": 1.0}
    providers.ADAPTERS["fake"] = Fake
    try:
        assert providers.make_provider("fake").quality == "realtime" and providers.quality_of("fake") == "realtime"
    finally:
        del providers.ADAPTERS["fake"]


def test_symbol_and_contact_rules(monkeypatch):
    assert check_symbol(" brk-b ") == "BRK-B"
    assert valid_contact("me@mail.test") and not valid_contact("noreply@example.com") and not valid_contact("x")
    assert resolve_contact("me@mail.test") == ("me@mail.test", "stored")
    assert resolve_contact("")[1] == "placeholder"
    monkeypatch.setenv("DATAFEEDER_CONTACT", "env@mail.test")
    assert resolve_contact("me@mail.test") == ("env@mail.test", "env")
    assert "env@mail.test" in user_agent("me@mail.test")


# ---- the fetcher -----------------------------------------------------------------------------------------------------
def fetcher(allowed=("x.test",), **kw):
    sleeps = []
    return HttpFetcher(allowed, client=httpx.Client(), sleep=sleeps.append, **kw), sleeps


def test_domain_allow_list_blocks_before_any_request():
    f, _ = fetcher(allowed=())
    with respx.mock(assert_all_called=False) as router:
        route = router.get(url__regex=r".*").respond(text="x")
        with pytest.raises(FeedError, match="domain not allowed: cdn-api.cboe.com"):
            f.fetch(Request("https://cdn-api.cboe.com/api/global/delayed_quotes/quotes/NVDA.json"))
        assert not route.called
    f, _ = fetcher(allowed=["CDN-API.cboe.com"])                     # case-insensitive
    with respx.mock() as router:
        router.get("https://cdn-api.cboe.com/a").respond(text="ok")
        assert f.fetch(Request("https://cdn-api.cboe.com/a")).text == "ok"
        with pytest.raises(FeedError, match="not allowed"):
            f.fetch(Request("https://evil.cdn-api.cboe.com/a"))      # a subdomain is another host
        with pytest.raises(FeedError, match="not allowed"):
            f.fetch(Request("https://cdn-api.cboe.com.evil.test/a"))


@respx.mock
def test_redirects_are_not_followed_and_name_the_target_host():
    respx.get("https://x.test/a").respond(302, headers={"Location": "https://evil.test/b"})
    f, _ = fetcher()
    with pytest.raises(FeedError, match=r"HTTP 302 \(redirects to host evil.test; not followed\)"):
        f.fetch(Request("https://x.test/a"))


@respx.mock
def test_transient_errors_retry_with_backoff_then_succeed_or_give_up():
    route = respx.get("https://x.test/a").mock(side_effect=[
        httpx.Response(503), httpx.Response(429, headers={"Retry-After": "3"}), httpx.Response(200, text="ok")])
    f, sleeps = fetcher()
    assert f.fetch(Request("https://x.test/a")).text == "ok" and route.call_count == 3
    assert sleeps == [1.0, 3.0]                                  # backoff, then Retry-After honoured
    route.mock(return_value=httpx.Response(503))
    route.reset()
    with pytest.raises(FeedError, match="HTTP 503"):
        f.fetch(Request("https://x.test/a"))
    assert route.call_count == 4                                 # 1 try + 3 retries, bounded
    route.mock(return_value=httpx.Response(403))
    route.reset()
    with pytest.raises(FeedError, match="HTTP 403"):
        f.fetch(Request("https://x.test/a"))
    assert route.call_count == 1                                 # not transient: no retry


@respx.mock
def test_retry_after_is_capped_and_timeouts_are_retried():
    respx.get("https://x.test/a").mock(side_effect=[httpx.Response(503, headers={"Retry-After": "9999"}), httpx.ReadTimeout("slow"),
                                                     httpx.Response(200, text="ok")])
    f, sleeps = fetcher()
    assert f.fetch(Request("https://x.test/a")).text == "ok"
    assert sleeps == [30.0, 2.0]


@respx.mock
def test_size_cap_and_network_errors_hide_the_query_string():
    respx.get("https://x.test/big").respond(content=b"x" * 5_000_001)
    f, _ = fetcher()
    with pytest.raises(FeedError, match="too large"):
        f.fetch(Request("https://x.test/big"))
    respx.get("https://x.test/big").respond(content=b"x" * 6_000_000)
    assert len(f.fetch(Request("https://x.test/big", max_bytes=16_000_000)).text) == 6_000_000        # per-request override
    with pytest.raises(FeedError, match="too large"):
        f.fetch(Request("https://x.test/big"))
    respx.get("https://x.test/err").mock(side_effect=httpx.ConnectError("boom key=SECRET"))
    with pytest.raises(FeedError) as e:
        f.fetch(Request("https://x.test/err", params={"apikey": "SECRET"}))
    assert "SECRET" not in str(e.value)


def test_user_agent_carries_the_contact(monkeypatch):
    f = HttpFetcher(["x.test"], contact="me@mail.test")
    assert "me@mail.test" in f.client.headers["User-Agent"] and f.client.follow_redirects is False


# ---- yahoo (front contract only); fixture shaped like the real chart JSON, trimmed -----------------------------------
import json as _json
from datetime import datetime as _dt, timezone as _tz_utc
from datafeeder.providers import YahooFrontProvider


def _chart(name="E-Mini S&P 500 Dec 26", **meta):
    stamps = [1793682000, 1793768400, 1793854800, 1793941200, 1794190252]     # daily bars at 00:00 New York, last one live
    return _json.dumps({"chart": {"error": None, "result": [{
        "meta": {"symbol": "ES=F", "shortName": name, "instrumentType": "FUTURE", "exchangeTimezoneName": "America/New_York",
                 "gmtoffset": -18000, "regularMarketPrice": 7430.75, "regularMarketTime": 1794190252,
                 "regularMarketVolume": 78824, "chartPreviousClose": 7402.0, **meta},
        "timestamp": stamps,
        "indicators": {"quote": [{"open": [1, 2, None, 4, 5], "high": [2, 3, None, 5, 6], "low": [0.5, 1, None, 3, 4],
                                  "close": [1.5, 2.5, None, 4.5, 5.5], "volume": [10, 20, None, 40, 50]}]}}]}})


def test_yahoo_serves_only_the_contract_yahoo_calls_front():
    p = YahooFrontProvider()
    req = p.bars_request("ES:FUT:2026-12")
    assert req.url == "https://query1.finance.yahoo.com/v8/finance/chart/ES=F" and req.params["range"] == "5d"
    bars = p.parse_bars(_chart())
    assert [b["close"] for b in bars] == [1.5, 2.5, 4.5, 5.5]               # the null bar is skipped
    assert bars[0]["ts"] == "2026-11-03" and bars == sorted(bars, key=lambda b: b["ts"])   # New York date, not UTC
    assert [b["ts"] for b in p.parse_bars(_chart(), since="2026-11-05")] == ["2026-11-06", "2026-11-08"]   # 11-05 is the null bar


def test_yahoo_refuses_a_mismatched_or_unnamed_contract():
    p = YahooFrontProvider()
    p.bars_request("ES:FUT:2027-03")
    with pytest.raises(FeedError, match="front contract mismatch: asked for 2027-03, yahoo serves 2026-12"):
        p.parse_bars(_chart())
    p.quote_request("ES:FUT:2026-12")
    for name in ("Nikkei/USD Futures,Dec-2026", "E-Mini S&P 500 Dec 26"):          # both name formats occur
        p.parse_quote(_chart(name))
    with pytest.raises(FeedError, match="does not say which contract"):
        p.parse_quote(_chart("E-Mini S&P 500"))
    with pytest.raises(FeedError, match="before a request"):
        YahooFrontProvider().parse_quote(_chart())


def test_yahoo_quote_and_input_checks():
    p = YahooFrontProvider()
    p.quote_request("ES:FUT:2026-12")
    q = p.parse_quote(_chart())
    assert q["source"] == "yahoo" and q["price"] == 7430.75 and q["prev_close"] == 7402.0 and q["bid"] is None
    assert q["ts"] == _dt.fromtimestamp(1794190252, _tz_utc.utc).isoformat(timespec="seconds")
    with pytest.raises(FeedError, match="no usable price"):
        p.parse_quote(_chart(regularMarketPrice=None))
    for bad in ("AAPL", "ES:FUT:front", "XX:FUT:2026-12"):
        with pytest.raises(FeedError):
            p.quote_request(bad)
    with pytest.raises(FeedError, match="no data"):
        p.parse_bars(_json.dumps({"chart": {"result": None, "error": {"description": "No data found"}}}))
    with pytest.raises(FeedError, match="unreadable"):
        p.parse_bars("not json")


def test_yahoo_is_a_futures_adapter_and_roots_are_listed():
    assert YahooFrontProvider.futures is True
    assert {"ES", "NQ", "YM", "NIY", "NKD"} <= set(providers.YAHOO_ROOTS)


def test_bad_ohlc_rows_are_dropped_by_the_parser_and_the_store(tmp_path):
    from datafeeder.clock import FakeClock
    from datafeeder.store import MarketStore
    nan, inf = float("nan"), float("inf")
    good = {"date": "2026-01-02", "open": 10, "high": 11, "low": 9, "close": 10.5, "volume": 100}
    rows = [good,
            {**good, "date": "2026-01-05", "close": nan}, {**good, "date": "2026-01-06", "high": inf},
            {**good, "date": "2026-01-07", "close": 0}, {**good, "date": "2026-01-08", "low": -1},
            {**good, "date": "2026-01-09", "high": 8, "low": 9}, {**good, "date": "2026-01-12", "volume": -5},
            {**good, "date": "2026-01-13", "volume": nan}]
    bars = parse_cboe_bars({"data": rows})
    assert [b["ts"] for b in bars] == ["2026-01-02"]
    store = MarketStore(tmp_path / "m.db", FakeClock())
    try:
        bad = [{"ts": "2026-01-05", "open": 1.0, "high": 2.0, "low": 1.0, "close": nan, "volume": 1.0},
               {"ts": "2026-01-06", "open": 1.0, "high": 1.0, "low": 2.0, "close": 1.0, "volume": 1.0},
               {"ts": "2026-01-07", "open": 1.0, "high": 2.0, "low": 1.0, "close": 1.5, "volume": 1.0}]
        store.append_bars("X", "1d", bad)          # no IntegrityError on the NaN row; the others are judged one by one
        assert [b["ts"] for b in store.read_bars("X")] == ["2026-01-07"]
    finally:
        store.close()


def test_yahoo_bars_and_quotes_reject_non_finite_values():
    import math
    from datafeeder.providers import good_bar, parse_cboe_quote
    assert good_bar({"open": 1.0, "high": 2.0, "low": 1.0, "close": 1.5, "volume": 0.0})
    assert not good_bar({"open": 1.0, "high": 2.0, "low": 1.0, "close": math.nan, "volume": 0.0})
    with pytest.raises(FeedError):
        parse_cboe_quote({"data": {"current_price": float("nan")}})


def test_nan_aware_equality_so_a_stored_nan_is_not_a_revision():
    from datafeeder.store import _same
    nan = float("nan")
    assert _same((1.0, nan), (1.0, nan)) and not _same((1.0, nan), (1.0, 2.0)) and not _same((1.0,), (1.0, 2.0))


# ---- Cboe INDEX symbols (`_VIX`): same adapter, a leading underscore; shapes checked live 2026-11-18 (one read-only GET) ----
INDEX_CHART = {"timestamp": "2026-11-18 20:09:31", "data": [
    {"date": "1990-01-02", "volume": "0.0", "open": "17.240000", "high": "17.240000", "low": "17.240000", "close": "17.240000"},
    {"date": "1990-01-03", "volume": "0.0", "open": "18.190000", "high": "18.190000", "low": "18.190000", "close": "18.190000"}]}
INDEX_QUOTE = {"timestamp": "2026-11-18 20:31:39", "data": {
    "symbol": "^VIX", "security_type": "index", "current_price": 24.54, "bid": 0.0, "ask": 0.0, "bid_size": 0, "ask_size": 0,
    "prev_day_close": 25.46, "volume": 0, "last_trade_time": "2026-11-18T15:16:31"}, "symbol": "_VIX"}


@pytest.mark.parametrize("good,norm", [("_VIX", "_VIX"), ("_vix", "_VIX"), ("_A", "_A"), ("_ABCDEF", "_ABCDEF")])
def test_index_symbols_are_accepted(good, norm):
    assert check_symbol(good) == norm


@pytest.mark.parametrize("bad", ["_", "__X", "_VIX/../x", "_VIX.X", "_V-IX", "_ABCDEFG", "_1VIX", "_VIX1", "_VIX3M", "VIX_", "_ VIX", "%5FVIX"])
def test_index_rule_does_not_loosen_anything_else(bad):
    with pytest.raises(FeedError):
        check_symbol(bad)


def test_cboe_index_requests_use_the_underscore_path():
    p = CboeProvider()
    assert p.bars_request("_VIX").url == "https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/_VIX.json"
    assert p.quote_request("_vix").url == "https://cdn-api.cboe.com/api/global/delayed_quotes/quotes/_VIX.json"


def test_cboe_index_bars_with_zero_volume_are_kept():
    bars = CboeProvider().parse_bars(json.dumps(INDEX_CHART))
    assert [b["ts"] for b in bars] == ["1990-01-02", "1990-01-03"] and all(b["volume"] == 0.0 for b in bars)
    assert bars[0]["close"] == 17.24


def test_cboe_index_quote_has_no_fake_bid_ask():
    q = CboeProvider().parse_quote(json.dumps(INDEX_QUOTE))
    assert q["price"] == 24.54 and q["prev_close"] == 25.46 and q["volume"] == 0.0
    assert q["bid"] is None and q["ask"] is None          # a zero bid/ask is "no market", never a price
    assert CboeProvider.quality == "delayed"
