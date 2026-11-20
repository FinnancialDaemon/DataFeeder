"""tiingo adapter: US stocks and ETFs from Tiingo's official API. Recorded-SHAPE fixtures written from memory, no network.

NOT verified against the real API from this repo (written 2026-11-20 without network): endpoints, field names, the date format, the
IEX quote fields, the class-share ticker form and the free-tier limits are from memory. The tests pin what the adapter does with
that shape and that anything else is refused loudly, never stored as a guess."""
import json
import os
import stat
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
import pytest

from datafeeder import providers
from datafeeder.clock import FakeClock
from datafeeder.collector import backfill, collect
from datafeeder.errors import FeedError
from datafeeder.fetch import HttpFetcher, Request, Response
from datafeeder.providers import TiingoProvider, make_provider

pytestmark = pytest.mark.unit
NY = ZoneInfo("America/New_York")
SECRET = "tk_SUPER_SECRET_0123456789abcdef"


def iso(d):
    return f"{d}T00:00:00.000Z"


def row(d, o, h, l, c, v, split=1.0, div=0.0, **extra):
    """One Tiingo daily row (raw OHLCV plus the adj* fields the adapter must ignore)."""
    def k(x, f):
        return None if x is None else x * f
    return {"date": iso(d), "open": o, "high": h, "low": l, "close": c, "volume": v,
            "adjOpen": k(o, 0.9), "adjHigh": k(h, 0.9), "adjLow": k(l, 0.9), "adjClose": k(c, 0.9), "adjVolume": k(v, 3),
            "divCash": div, "splitFactor": split, **extra}


# Fri 01-02, Mon 01-05, Tue 01-06 (null close), Wed 01-07 (a 2-for-1 split: the raw price halves), Thu 01-08 (maybe live).
def rows():
    return [row("2026-01-02", 100.0, 104.0, 98.0, 100.0, 1000),
            row("2026-01-05", 101.0, 105.0, 99.0, 102.0, 1100),
            row("2026-01-06", 102.0, 106.0, 100.0, None, 1200),
            row("2026-01-07", 52.0, 54.0, 50.0, 52.0, 2400, split=2.0),
            row("2026-01-08", 53.0, 55.0, 51.0, 54.0, 2500)]


def doc(rs=None):
    return json.dumps(rows() if rs is None else rs)


def days_before(n, today="2026-01-09"):
    return (datetime.fromisoformat(today) - timedelta(days=n)).date().isoformat()


def at(y, m, d, h, mi=0):
    return lambda: datetime(y, m, d, h, mi, tzinfo=NY).astimezone(timezone.utc)


def write_token(path, text=SECRET + "\n", mode=0o600):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    os.chmod(path, mode)
    return path


@pytest.fixture
def tok(tmp_path):
    return write_token(tmp_path / "secrets" / "tiingo.token")


@pytest.fixture(autouse=True)
def default_secrets_dir(monkeypatch):
    monkeypatch.setattr(providers, "_SECRETS_DIR", None)


def prov(tok, now=at(2026, 1, 9, 12), name=None):
    p = TiingoProvider(now=now, token_file=tok)
    if name:
        p.name = name
    return p


# ---- identity, registry, example ------------------------------------------------------------------------------------
def test_identity_registry_and_example():
    p = make_provider("tiingo")
    assert isinstance(p, TiingoProvider)
    assert (p.name, p.quality, p.timeframes) == ("tiingo", "official", ("1d",))
    assert not getattr(p, "futures", False) and p.range_by_days is True
    assert providers.ADAPTERS["tiingo"] is TiingoProvider
    assert providers.quality_of("tiingo") == "official"
    ex = {e["name"]: e for e in providers.EXAMPLE_PROVIDERS}
    assert ex["tiingo"] == {"name": "tiingo", "adapter": "tiingo", "hosts": ["api.tiingo.com"], "quality": "official"}
    assert "enabled" not in ex["tiingo"] and "interval_s" not in ex["tiingo"]
    assert "api.tiingo.com" in providers.EXAMPLE_ALLOWED_DOMAINS


# ---- the token ------------------------------------------------------------------------------------------------------
def test_token_goes_only_in_the_authorization_header(tok):
    r = prov(tok).bars_request("AAPL", "1d", days=30)
    assert r.headers == {"Authorization": f"Token {SECRET}"}
    assert SECRET not in r.url and SECRET not in repr(r.params) and SECRET not in repr(r)
    q = prov(tok).quote_request("AAPL")
    assert q.headers == {"Authorization": f"Token {SECRET}"} and SECRET not in repr(q) and SECRET not in q.url


def test_default_token_path_is_secrets_tiingo_token_under_the_home(temp_home):
    write_token(temp_home / "secrets" / "tiingo.token")
    assert TiingoProvider().bars_request("AAPL").headers["Authorization"] == f"Token {SECRET}"
    other = temp_home.parent / "elsewhere"
    write_token(other / "tiingo.token", "other_token_value_1\n")
    providers.set_secrets_dir(other)               # what the CLI does for --home
    assert TiingoProvider().bars_request("AAPL").headers["Authorization"] == "Token other_token_value_1"


def test_token_is_read_per_request(tok):
    p = prov(tok)
    assert p.bars_request("AAPL").headers["Authorization"].endswith(SECRET)
    write_token(tok, "second_token_value_22\n")
    assert p.bars_request("AAPL").headers["Authorization"] == "Token second_token_value_22"


@pytest.mark.parametrize("content,mode,why", [
    (SECRET, 0o644, "group or others"),
    (SECRET, 0o640, "group or others"),
    (SECRET, 0o604, "group or others"),
    ("", 0o600, "one token"),
    ("   \n", 0o600, "one token"),
    (SECRET + "\nsecond_line_token\n", 0o600, "one token"),
    ("has space inside", 0o600, "one token"),
    ("x" * 600, 0o600, "one token"),
    ("tokén", 0o600, "plain text"),
])
def test_bad_token_files_are_refused_without_leaking_content(tmp_path, content, mode, why):
    path = tmp_path / "tiingo.token"
    path.write_bytes(content.encode("utf-8"))
    os.chmod(path, mode)
    with pytest.raises(FeedError, match=why) as e:
        TiingoProvider(token_file=path).bars_request("AAPL")
    for frag in ("SUPER_SECRET", "second_line_token", "has space", "xxxxxxxx"):
        assert frag not in str(e.value)


def test_missing_token_file_and_directory_and_symlink_message(tmp_path):
    with pytest.raises(FeedError, match="tiingo.token") as e:
        TiingoProvider(token_file=tmp_path / "secrets" / "tiingo.token").bars_request("AAPL")
    assert "chmod 600" in str(e.value) and "not found" in str(e.value)
    d = tmp_path / "adir"
    d.mkdir()
    with pytest.raises(FeedError, match="regular file"):
        TiingoProvider(token_file=d).quote_request("AAPL")


def test_the_token_never_appears_in_any_error_log_or_report(tok, tmp_path, caplog, capsys):
    import logging
    caplog.set_level(logging.DEBUG)
    p = prov(tok)
    bad_texts = ["<html>", "", "{}", '{"detail":"Invalid token."}', "[1]", "[{}]", json.dumps([row("not-a-date", 1, 2, 1, 1, 1)]),
                 json.dumps([row("2026-01-02", 1, 2, 1, 1, 1, split=0)]), json.dumps([{"date": iso("2026-01-02")}])]
    p.bars_request("AAPL")
    errors = []
    for t in bad_texts:
        try:
            p.parse_bars(t)
        except FeedError as e:
            errors.append(str(e))
    for t in ("<html>", "[]", "[{}]", json.dumps([{"ticker": "MSFT", "last": 1, "timestamp": "2026-01-08T20:59:59Z"}])):
        p.quote_request("AAPL")
        try:
            p.parse_quote(t)
        except FeedError as e:
            errors.append(str(e))
    for sym in ("_VIX", "ES:FUT:2026-12", "bad symbol"):
        try:
            p.bars_request(sym)
        except FeedError as e:
            errors.append(str(e))
    assert errors and all(SECRET not in e for e in errors)
    # through the collector, with a fetcher that fails the way httpx errors do
    class Boom:
        def fetch(self, req):
            raise FeedError(f"{req.url}: HTTP 401")
    store_dir = tmp_path / "s.db"
    from datafeeder.store import MarketStore
    clock = FakeClock(datetime(2026, 1, 9, 17, 0, tzinfo=timezone.utc))
    s = MarketStore(store_dir, clock)
    rep = collect(["AAPL"], s, p, Boom(), clock)
    assert rep.errors and SECRET not in rep.summary() and all(SECRET not in e for e in rep.errors)
    s.close()
    assert SECRET not in caplog.text and SECRET not in capsys.readouterr().out + capsys.readouterr().err


# ---- requests -------------------------------------------------------------------------------------------------------
def test_bars_request_url_and_window(tok):
    p = prov(tok, now=at(2026, 1, 9, 12))                      # Fri 2026-01-09, 17:00 UTC
    r = p.bars_request("aapl", "1d", days=30)
    assert r.url == "https://api.tiingo.com/tiingo/daily/AAPL/prices"
    assert r.params == {"format": "json", "startDate": "2025-12-10"}
    # no days: an old start, so the first fetch is the full history and never the API's own (short) default
    assert p.bars_request("AAPL").params == {"format": "json", "startDate": "1970-01-01"}
    assert "endDate" not in r.params and "token" not in r.params


def test_class_share_dot_becomes_a_dash_and_other_refusals(tok):
    p = prov(tok)
    assert p.bars_request("BRK.B").url.endswith("/daily/BRK-B/prices")
    assert p.quote_request("BF.B").url.endswith("/iex/BF-B")
    with pytest.raises(FeedError, match="no 1h bars"):
        p.bars_request("AAPL", "1h")
    for bad in ("_VIX", "^GSPC", "bad symbol", "", "ES=F"):
        with pytest.raises(FeedError):
            p.bars_request(bad)
        with pytest.raises(FeedError):
            p.quote_request(bad)
    with pytest.raises(FeedError, match="stocks and ETFs only"):
        p.bars_request("_VIX")
    for fut in ("ES:FUT:2026-12", "ES:FUT:front"):
        with pytest.raises(FeedError, match="stocks and ETFs only"):
            p.bars_request(fut)
        with pytest.raises(FeedError, match="stocks and ETFs only"):
            p.quote_request(fut)


def test_quote_request_url(tok):
    r = prov(tok).quote_request("aapl")
    assert r.url == "https://api.tiingo.com/iex/AAPL" and r.params == {}


def test_requests_do_not_ask_the_collector_to_retry_a_rate_limit(tok):
    p = prov(tok)
    assert p.bars_request("AAPL").retry_rate_limit is False and p.quote_request("AAPL").retry_rate_limit is False
    assert Request("http://x").retry_rate_limit is True          # every other provider keeps the old behaviour


# ---- bars -----------------------------------------------------------------------------------------------------------
def test_bars_are_split_adjusted_from_raw_prices_and_ignore_dividends(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    bars = p.parse_bars(doc(), None)
    assert [b["ts"] for b in bars] == ["2026-01-02", "2026-01-05", "2026-01-07", "2026-01-08"]     # 01-06 has a null close
    # rows before the split are divided by the 2-for-1 factor (volume multiplied); the split day and later are raw
    assert bars[0] == {"ts": "2026-01-02", "open": 50.0, "high": 52.0, "low": 49.0, "close": 50.0, "volume": 2000.0}
    assert bars[1] == {"ts": "2026-01-05", "open": 50.5, "high": 52.5, "low": 49.5, "close": 51.0, "volume": 2200.0}
    assert bars[2] == {"ts": "2026-01-07", "open": 52.0, "high": 54.0, "low": 50.0, "close": 52.0, "volume": 2400.0}
    assert bars[3]["close"] == 54.0
    assert all(b["close"] not in (r["adjClose"] for r in rows()) for b in bars), "adjClose (dividend-adjusted) is never used"


def test_a_dividend_changes_nothing(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    plain = [row("2026-01-02", 10, 12, 9, 11, 100), row("2026-01-05", 11, 13, 10, 12, 100)]
    with_div = [dict(plain[0], divCash=0.5), dict(plain[1])]
    assert p.parse_bars(doc(plain), None) == p.parse_bars(doc(with_div), None)


def test_cumulative_factor_over_several_and_reverse_splits(tok):
    p = prov(tok)
    p.bars_request("XYZ")
    rs = [row("2026-01-02", 800.0, 800.0, 800.0, 800.0, 10),
          row("2026-01-05", 400.0, 400.0, 400.0, 400.0, 10, split=2.0),       # 2-for-1: the price halves on this day
          row("2026-01-06", 100.0, 100.0, 100.0, 100.0, 10, split=4.0),       # 4-for-1
          row("2026-01-07", 100.0, 100.0, 100.0, 100.0, 10),
          row("2026-01-08", 1000.0, 1000.0, 1000.0, 1000.0, 10, split=0.1)]   # 1-for-10 reverse split: the price rises tenfold
    closes = {b["ts"]: b["close"] for b in p.parse_bars(doc(rs), None)}
    # factor of a row = product of the splitFactors of strictly LATER rows: 2*4*0.1, 4*0.1, 0.1, 0.1, 1
    assert closes == pytest.approx({"2026-01-02": 1000.0, "2026-01-05": 1000.0, "2026-01-06": 1000.0, "2026-01-07": 1000.0,
                                    "2026-01-08": 1000.0}), "a flat split-adjusted series is flat"


def test_a_skipped_row_still_contributes_its_split(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    rs = [row("2026-01-02", 100, 100, 100, 100, 10),
          row("2026-01-05", None, None, None, None, None, split=2.0),        # unusable prices, but the split is real
          row("2026-01-06", 50, 50, 50, 50, 10)]
    assert [b["close"] for b in p.parse_bars(doc(rs), None)] == [50.0, 50.0]


def test_since_filters_after_the_factors_are_known(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    got = p.parse_bars(doc(), since="2026-01-05")                    # inclusive, like Cboe; the 01-07 split is in the window
    assert [b["ts"] for b in got] == ["2026-01-05", "2026-01-07", "2026-01-08"] and got[0]["close"] == 51.0
    got = p.parse_bars(doc(), since="2026-01-02")
    assert got[0]["ts"] == "2026-01-02"
    assert p.parse_bars(doc(), since="2027-01-01") == []


def test_dates_come_from_the_iso_string_without_tz_shifting(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    for stamp in ("2026-01-05T00:00:00.000Z", "2026-01-05T00:00:00Z", "2026-01-05T00:00:00+00:00", "2026-01-05"):
        r = dict(row("2026-01-05", 10, 12, 9, 11, 5), date=stamp)
        assert [b["ts"] for b in p.parse_bars(doc([r]), None)] == ["2026-01-05"], stamp


@pytest.mark.parametrize("stamp", ["2026-01-05T19:00:00.000-05:00", "01/05/2026", "20260105", "2026-13-40T00:00:00.000Z",
                                   "2026-01-05T12:00:00.000Z", 20260105, None, ""])
def test_an_unexpected_date_shape_refuses_the_whole_response(tok, stamp):
    p = prov(tok)
    p.bars_request("AAPL")
    with pytest.raises(FeedError, match="date"):
        p.parse_bars(doc([row("2026-01-02", 1, 2, 1, 1, 1), dict(row("2026-01-05", 10, 12, 9, 11, 5), date=stamp)]), None)


def test_bad_rows_are_skipped_and_good_bar_applies(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    ok = row("2026-01-02", 10, 12, 9, 11, 5)
    bad = [dict(ok, date=iso("2026-01-05"), volume=None),                                   # null volume
           dict(ok, date=iso("2026-01-06"), close=float("nan")),                           # NaN (json.dumps writes it, loads reads it)
           dict(ok, date=iso("2026-01-07"), high=1.0, low=5.0),                            # high < low
           dict(ok, date=iso("2026-01-08"), open=-3),                                      # price <= 0
           dict(ok, date=iso("2026-01-09"), close="12"),                                   # a string is not a number here
           dict(ok, date=iso("2026-01-12"), open=True),                                    # a bool is not a number
           dict(ok, date=iso("2026-01-13"), volume=float("inf"))]
    assert [b["ts"] for b in p.parse_bars(doc([ok] + bad), None)] == ["2026-01-02"]


def test_a_bad_or_missing_split_factor_refuses_loudly(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    good = row("2026-01-02", 10, 12, 9, 11, 5)
    for sf in (0, -1, None, "2", True, float("nan"), float("inf")):
        with pytest.raises(FeedError, match="splitFactor"):
            p.parse_bars(doc([good, dict(row("2026-01-05", 10, 12, 9, 11, 5), splitFactor=sf)]), None)
    missing = dict(row("2026-01-05", 10, 12, 9, 11, 5))
    del missing["splitFactor"]
    with pytest.raises(FeedError, match="splitFactor"):
        p.parse_bars(doc([good, missing]), None)


def test_a_response_that_does_not_match_the_shape_is_refused(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    ok = row("2026-01-02", 10, 12, 9, 11, 5)
    for junk in ("<html>", "", "null", "{}", '{"detail":"Not found."}', '"x"', "42", "[1]", "[null]", '["a"]',
                 json.dumps([ok, 5]), json.dumps([{"date": iso("2026-01-02"), "close": 1}]),
                 json.dumps([{k: v for k, v in ok.items() if k != "close"}]),
                 json.dumps([{k: v for k, v in ok.items() if k != "volume"}]),
                 json.dumps([{k: v for k, v in ok.items() if k != "date"}])):
        with pytest.raises(FeedError):
            p.parse_bars(junk, None)
    assert p.parse_bars("[]", None) == []                           # a window with no sessions is not an error


def test_in_progress_bar_is_dropped_before_the_close_and_kept_after(tok):
    for now, kept in ((at(2026, 1, 8, 11), False), (at(2026, 1, 8, 16, 29), False), (at(2026, 1, 8, 16, 30), True),
                      (at(2026, 1, 8, 23), True), (at(2026, 1, 9, 9), True)):
        p = prov(tok, now)
        p.bars_request("AAPL")
        got = [b["ts"] for b in p.parse_bars(doc(), None)]
        assert ("2026-01-08" in got) is kept, now()
        assert got[:3] == ["2026-01-02", "2026-01-05", "2026-01-07"]


def test_the_split_of_the_dropped_live_bar_still_counts_for_earlier_rows(tok):
    p = prov(tok, at(2026, 1, 8, 11))
    p.bars_request("AAPL")
    rs = [row("2026-01-07", 100, 100, 100, 100, 10), row("2026-01-08", 50, 50, 50, 50, 10, split=2.0)]
    assert [(b["ts"], b["close"]) for b in p.parse_bars(doc(rs), None)] == [("2026-01-07", 50.0)]


# ---- quote ----------------------------------------------------------------------------------------------------------
def iex(**kw):
    d = {"ticker": "AAPL", "timestamp": "2026-01-08T20:59:59.123Z", "lastSaleTimestamp": "2026-01-08T20:59:58.000Z", "last": 150.5,
         "tngoLast": 150.4, "prevClose": 149.0, "open": 149.5, "high": 151.0, "low": 148.0, "volume": 4_200_000}
    d.update(kw)
    return json.dumps([d])


def test_quote_has_the_cboe_keys(tok):
    p = prov(tok)
    p.quote_request("AAPL")
    q = p.parse_quote(iex())
    cboe = providers.parse_cboe_quote({"data": {"current_price": 1}, "timestamp": "T"})
    assert set(q) == set(cboe)
    assert q == {"ts": "2026-01-08T20:59:59+00:00", "source": "tiingo", "price": 150.5, "bid": None, "ask": None,
                 "volume": 4_200_000.0, "prev_close": 149.0}


def test_quote_price_falls_back_to_tngolast_and_bad_prices_fail(tok):
    p = prov(tok, name="my_tiingo")
    p.quote_request("AAPL")
    assert p.parse_quote(iex(last=None))["price"] == 150.4 and p.parse_quote(iex())["source"] == "my_tiingo"
    for bad in (0, -1, "x", True, None, float("nan")):
        with pytest.raises(FeedError, match="no usable price"):
            p.parse_quote(iex(last=bad, tngoLast=bad))
    assert p.parse_quote(iex(prevClose=None))["prev_close"] is None


def test_quote_timestamp_must_be_a_real_aware_time(tok):
    p = prov(tok)
    p.quote_request("AAPL")
    assert p.parse_quote(iex(timestamp="2026-01-08T15:59:59-05:00"))["ts"] == "2026-01-08T20:59:59+00:00"
    for bad in (None, "", "yesterday", 5, "2026-01-08T20:59:59"):
        with pytest.raises(FeedError, match="timestamp"):
            p.parse_quote(iex(timestamp=bad))


def test_quote_shape_and_ticker_checks(tok):
    p = prov(tok)
    p.quote_request("BRK.B")
    assert p.parse_quote(iex(ticker="BRK-B"))["price"] == 150.5
    for junk in ("<html>", "", "{}", "[]", "[1]", '{"detail":"x"}', json.dumps([json.loads(iex()[1:-1]), json.loads(iex()[1:-1])])):
        with pytest.raises(FeedError):
            p.parse_quote(junk)
    with pytest.raises(FeedError, match="asked for BRK-B"):
        p.parse_quote(iex(ticker="MSFT"))
    p.quote_request("AAPL")
    assert p.parse_quote(iex())                               # ticker is case-insensitive
    assert p.parse_quote(iex(ticker="aapl"))


# ---- 429 and the fetcher --------------------------------------------------------------------------------------------
def fetcher_for(handler, sleeps, **kw):
    client = httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False)
    return HttpFetcher(["api.tiingo.com", "other.example"], client=client, sleep=sleeps.append, **kw)


def test_http_429_is_a_clear_error_with_no_retry(tok):
    calls, sleeps = [], []

    def handler(request):
        calls.append(request)
        return httpx.Response(429, headers={"Retry-After": "5"}, text="You have run over your hourly request allocation")

    f = fetcher_for(handler, sleeps)
    with pytest.raises(FeedError, match="rate limit") as e:
        f.fetch(prov(tok).bars_request("AAPL", days=10))
    assert len(calls) == 1 and sleeps == [], "no retry, no backoff sleep"
    assert calls[0].headers["authorization"] == f"Token {SECRET}"
    assert "HTTP 429" in str(e.value) and SECRET not in str(e.value) and "startDate" not in str(e.value)


def test_other_providers_keep_retrying_429():
    calls, sleeps = [], []

    def handler(request):
        calls.append(1)
        return httpx.Response(429 if len(calls) < 3 else 200, text="ok")

    f = fetcher_for(handler, sleeps)
    assert f.fetch(Request("https://other.example/x")).text == "ok" and len(calls) == 3 and len(sleeps) == 2


def test_401_is_a_plain_error_without_the_token(tok):
    f = fetcher_for(lambda r: httpx.Response(401, text='{"detail":"Invalid token."}'), [])
    with pytest.raises(FeedError, match="HTTP 401") as e:
        f.fetch(prov(tok).quote_request("AAPL"))
    assert SECRET not in str(e.value)


def test_per_host_min_interval_applies_to_tiingo_requests(tok, monkeypatch):
    sleeps, clockv = [], [1000.0]
    monkeypatch.setattr("datafeeder.fetch.time.monotonic", lambda: clockv[0])
    f = fetcher_for(lambda r: httpx.Response(200, text="[]"), sleeps, min_interval=75.0)
    p = prov(tok)
    f.fetch(p.bars_request("AAPL"))
    f.fetch(p.bars_request("MSFT"))
    assert sleeps == [75.0]


# ---- collector, backfill and the store -------------------------------------------------------------------------------
class Fetcher:
    def __init__(self, by_symbol):
        self.texts, self.requests = by_symbol, []

    def fetch(self, req):
        self.requests.append(req)
        sym = req.url.split("/daily/")[1].split("/")[0] if "/daily/" in req.url else req.url.rsplit("/", 1)[1]
        return Response(200, self.texts[sym], {})


@pytest.fixture
def clock():
    return FakeClock(datetime(2026, 1, 9, 17, 0, tzinfo=timezone.utc))      # Fri 12:00 NY


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


def test_first_collect_uses_the_backfill_window_then_incremental_overlaps(store, clock, tok):
    f = Fetcher({"AAPL": doc()})
    rep = collect(["AAPL"], store, prov(tok), f, clock, backfill_days=400, kinds=("bars",))
    assert rep.ok and rep.new_bars == 4, rep.errors
    assert f.requests[0].params == {"format": "json", "startDate": days_before(407)}      # the window plus the collector's 7-day margin
    assert store.last_bar_source("AAPL") == "tiingo"
    assert [b["close"] for b in store.read_bars("AAPL")] == [50.0, 51.0, 52.0, 54.0]
    f2 = Fetcher({"AAPL": doc()})
    rep = collect(["AAPL"], store, prov(tok), f2, clock, kinds=("bars",))
    assert rep.ok and rep.new_bars == 0 and rep.adjustments == [], rep.errors
    # back to the oldest stored bar (2026-01-02) minus the collector's 7-day margin, so the re-adjustment check has its overlap
    assert f2.requests[0].params["startDate"] == days_before(14)


def test_first_collect_without_days_asks_for_everything(store, clock, tok):
    f = Fetcher({"AAPL": doc()})
    collect(["AAPL"], store, prov(tok), f, clock, kinds=("bars",))
    assert f.requests[0].params["startDate"] == "1970-01-01"


def test_a_later_split_triggers_the_existing_readjustment_check_not_a_silent_mix(store, clock, tok):
    pre = [row("2026-01-02", 100, 100, 100, 100, 10), row("2026-01-05", 102, 102, 102, 102, 10), row("2026-01-06", 104, 104, 104, 104, 10)]
    collect(["AAPL"], store, prov(tok), Fetcher({"AAPL": doc(pre)}), clock, kinds=("bars",))
    post = pre[:2] + [row("2026-01-06", 52, 52, 52, 52, 20, split=2.0)]       # the 2-for-1 happened on 01-06
    rep = collect(["AAPL"], store, prov(tok), Fetcher({"AAPL": doc(post)}), clock, kinds=("bars",))
    assert rep.ok and len(rep.adjustments) == 1 and rep.adjustments[0].startswith("AAPL x"), rep.errors
    assert [b["close"] for b in store.read_bars("AAPL")] == [50.0, 51.0, 52.0]


def test_collect_quote_through_the_collector(store, clock, tok):
    f = Fetcher({"AAPL": iex()})
    rep = collect(["AAPL"], store, prov(tok), f, clock, kinds=("quote",))
    assert rep.ok and rep.quotes == 1, rep.errors
    assert store.last_quote("AAPL")["source"] == "tiingo" and store.last_quote("AAPL")["price"] == 150.5


def test_index_and_futures_symbols_fail_in_the_collector_with_a_clear_error(store, clock, tok):
    rep = collect(["ES:FUT:2026-12", "_VIX"], store, prov(tok), Fetcher({}), clock, kinds=("bars",))
    assert rep.symbols_failed == 2 and all("stocks and ETFs only" in e for e in rep.errors), rep.errors


def test_backfill_with_tiingo_extends_history(store, clock, tok):
    collect(["AAPL"], store, prov(tok), Fetcher({"AAPL": doc()}), clock, kinds=("bars",))
    older = [row("2025-12-29", 40, 40, 40, 40, 10), row("2025-12-30", 45, 45, 45, 45, 10)] + rows()
    f = Fetcher({"AAPL": doc(older)})
    rep = backfill(["AAPL"], store, prov(tok), f, clock, days=2000)
    assert rep.ok and rep.new_bars == 2, rep.errors
    assert f.requests[0].params["startDate"] == days_before(2007)
    got = store.read_bars("AAPL")
    assert [b["ts"] for b in got][:2] == ["2025-12-29", "2025-12-30"] and got[0]["close"] == 20.0     # /2 for the later split


def test_two_providers_for_one_symbol_share_one_bars_row(store, clock, tok):
    """Documented behaviour, not a bug of this adapter: `bars` is keyed (symbol, timeframe, ts) with no provider."""
    from datafeeder.providers import CboeProvider
    cboe = {"data": [{"date": "2026-01-05", "open": 10, "high": 12, "low": 9, "close": 11, "volume": 5}]}
    collect(["AAPL"], store, CboeProvider(), type("F", (), {"fetch": lambda s, r: Response(200, json.dumps(cboe), {})})(),
            clock, kinds=("bars",))
    collect(["AAPL"], store, prov(tok), Fetcher({"AAPL": doc()}), clock, kinds=("bars",))
    assert {b["ts"]: b for b in store.read_bars("AAPL")}["2026-01-05"]["close"] == 51.0       # tiingo's value replaced Cboe's 11
    assert store.bar_sources("AAPL", "1d", "2026-01-05", "2026-01-05") == ["cboe", "tiingo"]


def test_the_cli_points_the_provider_at_the_home_of_the_instance(tmp_path):
    from datafeeder import cli
    home = tmp_path / "otherhome"
    cli._main(["--home", str(home), "--instance", "t", "status"], lambda *_: None)
    assert providers._SECRETS_DIR == home / "secrets"


# ---- incremental window (bandwidth): a windowed provider reads only the last days, one full refetch on a split ---------------
PRE = ([row(d, 100, 100, 100, 100, 10) for d in ("2025-11-03", "2025-12-01")]
       + [row(f"2026-01-{d:02d}", 100 + d, 100 + d, 100 + d, 100 + d, 10) for d in (2, 5, 6, 7)])


def seeded(store, clock, tok):
    collect(["AAPL"], store, prov(tok), Fetcher({"AAPL": doc(PRE)}), clock, kinds=("bars",))
    assert len(store.read_bars("AAPL")) == 6


class SeqFetcher(Fetcher):
    """Answers by the requested startDate: the full history for 1970-01-01, the window text otherwise; can fail the full one."""
    def __init__(self, window, full, fail_full=False):
        super().__init__({})
        self.window, self.full, self.fail_full = window, full, fail_full

    def fetch(self, req):
        self.requests.append(req)
        if req.params["startDate"] == "1970-01-01":
            if self.fail_full:
                raise FeedError("boom")
            return Response(200, self.full, {})
        return Response(200, self.window, {})


def test_window_attribute_only_on_tiingo():
    from datafeeder.providers import CboeProvider, YahooEquityProvider
    assert TiingoProvider.incremental_window_days == 14
    for cls in (CboeProvider, YahooEquityProvider):
        assert getattr(cls, "incremental_window_days", None) is None


def test_no_split_run_sends_only_the_window_and_stores_new_bars(store, clock, tok):
    seeded(store, clock, tok)
    new = PRE + [row("2026-01-08", 120, 120, 120, 120, 10)]
    f = SeqFetcher(doc(new), doc(new))
    rep = collect(["AAPL"], store, prov(tok), f, clock, kinds=("bars",))
    assert rep.ok and rep.new_bars == 1 and rep.adjustments == [], rep.errors
    assert len(f.requests) == 1
    # last stored bar 2026-01-07, window 14 days, plus the collector's 7-day margin
    assert f.requests[0].params["startDate"] == "2025-12-17"
    assert f.requests[0].params["startDate"] > "1970-01-01"      # far fewer bytes than the full history
    assert [b["close"] for b in store.read_bars("AAPL")][-1] == 120.0


def test_a_split_in_the_stored_history_triggers_exactly_one_full_refetch(store, clock, tok):
    seeded(store, clock, tok)
    full = [row(d, 50, 50, 50, 50, 20) for d in ("2025-11-03", "2025-12-01", "2026-01-02", "2026-01-05", "2026-01-06", "2026-01-07")]
    f = SeqFetcher(doc(full[2:]), doc(full))
    rep = collect(["AAPL"], store, prov(tok), f, clock, kinds=("bars",))
    assert rep.ok and len(rep.adjustments) == 1 and rep.adjustments[0].startswith("AAPL x"), rep.errors
    assert [r.params["startDate"] for r in f.requests] == ["2025-12-17", "1970-01-01"]
    closes = [b["close"] for b in store.read_bars("AAPL")]
    assert closes == [50.0] * 6      # rewritten at the new scale (window of the stored history kept)


def test_a_failed_refetch_keeps_the_data_and_reports(store, clock, tok):
    seeded(store, clock, tok)
    before = [b["close"] for b in store.read_bars("AAPL")]
    half = [row(d, 50, 50, 50, 50, 20) for d in ("2026-01-05", "2026-01-06", "2026-01-07")]
    f = SeqFetcher(doc(half), "", fail_full=True)
    rep = collect(["AAPL"], store, prov(tok), f, clock, kinds=("bars",))
    assert not rep.ok and any("AAPL bars" in e and "boom" in e for e in rep.errors)
    assert len(f.requests) == 2 and rep.adjustments == []
    assert [b["close"] for b in store.read_bars("AAPL")] == before


def test_first_fetch_is_unchanged_with_a_window_provider(store, clock, tok):
    f = Fetcher({"AAPL": doc(PRE)})
    rep = collect(["AAPL"], store, prov(tok), f, clock, backfill_days=400, kinds=("bars",))
    assert rep.ok and len(f.requests) == 1
    assert f.requests[0].params["startDate"] == days_before(407)


def test_a_provider_without_the_attribute_still_reads_back_to_the_oldest_bar(store, clock, tok):
    p = prov(tok)
    seeded(store, clock, tok)
    p2 = TiingoProvider(now=p._now, token_file=tok)
    p2.incremental_window_days = None
    f = Fetcher({"AAPL": doc(PRE)})
    collect(["AAPL"], store, p2, f, clock, kinds=("bars",))
    assert f.requests[0].params["startDate"] == "2025-10-27"      # oldest stored 2025-11-03 minus 7: unchanged behaviour


@pytest.mark.parametrize("status", [401, 403])
def test_tiingo_key_refusal_has_the_hint_without_the_token(tok, status):
    f = fetcher_for(lambda r: httpx.Response(status, text="no"), [])
    with pytest.raises(FeedError, match=f"HTTP {status}.*plan or key refused") as e:
        f.fetch(prov(tok).quote_request("AAPL"))
    assert SECRET not in str(e.value)


def test_tiingo_history_payload_over_5mb_passes_with_the_override(tok):
    f = fetcher_for(lambda r: httpx.Response(200, text="[" + " " * 6_000_000 + "]"), [])
    assert f.fetch(prov(tok).bars_request("AAPL", days=None)).text
    with pytest.raises(FeedError, match="too large"):
        f.fetch(Request("https://other.example/x"))
