"""eodhd adapter: US stocks, ETFs and index series from EODHD's official API. Recorded-SHAPE fixtures, no network.

Shapes were probed live on 2026-11-20 with the user's paid key (by the person who wrote the task; this repo never ran against the
real API): /api/eod/{CODE} gives [{date, open, high, low, close, adjusted_close, volume}] with RAW OHLC (`adjusted_close` is split AND
dividend adjusted and is never used), /api/splits/{CODE} gives [{date, split 'new/old'}]. NOT verified: the quote shape (not
implemented), the class-share code form (`BRK-B.US`), the HTTP 402/403 bodies. The tests pin what the adapter does with that shape and
that anything else is refused loudly. The token is in the URL query (EODHD has no header option): it must never leak."""
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
import pytest

from datafeeder import providers
from datafeeder.clock import FakeClock
from datafeeder.collector import backfill, collect
from datafeeder.errors import FeedError
from datafeeder.fetch import HttpFetcher, Request
from datafeeder.providers import EodhdProvider, make_provider

pytestmark = pytest.mark.unit
NY = ZoneInfo("America/New_York")
SECRET = "eo_SECRET_0123456789"      # 20 printable characters; the real one has 23


def row(d, o, h, l, c, v, adj=None):
    """One EODHD EOD row: RAW OHLC plus the adjusted_close the adapter must ignore."""
    return {"date": d, "open": o, "high": h, "low": l, "close": c, "adjusted_close": adj if adj is not None else (c * 0.9 if c else c),
            "volume": v}


# Fri 01-02, Mon 01-05, Tue 01-06 (null close), Wed 01-07 (2-for-1: the raw price halves), Thu 01-08.
def rows():
    return [row("2026-01-02", 100.0, 104.0, 98.0, 100.0, 1000),
            row("2026-01-05", 101.0, 105.0, 99.0, 102.0, 1100),
            row("2026-01-06", 102.0, 106.0, 100.0, None, 1200),
            row("2026-01-07", 52.0, 54.0, 50.0, 52.0, 2400),
            row("2026-01-08", 53.0, 55.0, 51.0, 54.0, 2500)]


def splits(*pairs):
    return [{"date": d, "split": s} for d, s in pairs]


def env(rs=None, sp=None):
    """The text the fetcher hands the adapter for a stock: the eod and splits answers bundled."""
    return json.dumps({"eod": json.dumps(rows() if rs is None else rs),
                       "splits": json.dumps(splits(("2026-01-07", "2.000000/1.000000")) if sp is None else sp)})


def env_index(rs):
    return json.dumps({"eod": json.dumps(rs)})


def at(y, m, d, h, mi=0):
    return lambda: datetime(y, m, d, h, mi, tzinfo=NY).astimezone(timezone.utc)


def days_before(n, today="2026-01-09"):
    return (datetime.fromisoformat(today) - timedelta(days=n)).date().isoformat()


def write_token(path, text=SECRET + "\n", mode=0o600):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    os.chmod(path, mode)
    return path


@pytest.fixture
def tok(tmp_path):
    return write_token(tmp_path / "secrets" / "eodhd.token")


@pytest.fixture(autouse=True)
def default_secrets_dir(monkeypatch):
    monkeypatch.setattr(providers, "_SECRETS_DIR", None)


def prov(tok, now=at(2026, 1, 9, 12)):
    return EodhdProvider(now=now, token_file=tok)


def full_params(req):
    return {**req.params, **req.secret_params}


# ---- identity, registry, example ------------------------------------------------------------------------------------
def test_identity_registry_and_example():
    p = make_provider("eodhd")
    assert isinstance(p, EodhdProvider)
    assert (p.name, p.quality, p.timeframes) == ("eodhd", "official", ("1d",))
    assert not getattr(p, "futures", False) and p.range_by_days is True and p.incremental_window_days == 14
    assert providers.ADAPTERS["eodhd"] is EodhdProvider and providers.quality_of("eodhd") == "official"
    ex = {e["name"]: e for e in providers.EXAMPLE_PROVIDERS}
    assert ex["eodhd"] == {"name": "eodhd", "adapter": "eodhd", "hosts": ["eodhd.com"], "quality": "official"}
    assert "enabled" not in ex["eodhd"] and "interval_s" not in ex["eodhd"]
    assert "eodhd.com" in providers.EXAMPLE_ALLOWED_DOMAINS


# ---- the token ------------------------------------------------------------------------------------------------------
def test_token_is_a_secret_query_parameter_hidden_from_repr(tok):
    p = prov(tok)
    for r in (p.bars_request("AAPL", "1d", days=30), p.bars_request("AAPL"), p.bars_request("_VIX", days=30)):
        assert r.secret_params == {"api_token": SECRET}
        assert "api_token" not in r.params and SECRET not in r.url and SECRET not in repr(r) and SECRET not in str(r.params)
        assert SECRET not in repr(r.companions) and SECRET not in repr(r.headers)
    assert SECRET not in repr(p.bars_request("AAPL").companions)


def test_default_token_path_is_secrets_eodhd_token_under_the_home(temp_home):
    write_token(temp_home / "secrets" / "eodhd.token")
    assert EodhdProvider().bars_request("AAPL").secret_params == {"api_token": SECRET}
    other = temp_home.parent / "elsewhere"
    write_token(other / "eodhd.token", "other_token_value_1\n")
    providers.set_secrets_dir(other)
    assert EodhdProvider().bars_request("AAPL").secret_params == {"api_token": "other_token_value_1"}


def test_token_is_read_per_request(tok):
    p = prov(tok)
    assert p.bars_request("AAPL").secret_params["api_token"] == SECRET
    write_token(tok, "second_token_value_22\n")
    assert p.bars_request("AAPL").secret_params["api_token"] == "second_token_value_22"


@pytest.mark.parametrize("content,mode,why", [
    (SECRET, 0o644, "group or others"), (SECRET, 0o640, "group or others"), (SECRET, 0o604, "group or others"),
    ("", 0o600, "one token"), ("   \n", 0o600, "one token"), (SECRET + "\nsecond_line\n", 0o600, "one token"),
    ("has space inside", 0o600, "one token"), ("x" * 600, 0o600, "one token"), ("tokén", 0o600, "plain text"),
])
def test_bad_token_files_are_refused_without_leaking_content(tmp_path, content, mode, why):
    path = tmp_path / "eodhd.token"
    path.write_bytes(content.encode("utf-8"))
    os.chmod(path, mode)
    with pytest.raises(FeedError, match=why) as e:
        EodhdProvider(token_file=path).bars_request("AAPL")
    assert "eodhd token file" in str(e.value)
    if content.strip() and len(content) < 100:
        assert content.strip().split()[0] not in str(e.value)


def test_missing_token_file_directory(tmp_path):
    with pytest.raises(FeedError, match="eodhd.token") as e:
        EodhdProvider(token_file=tmp_path / "secrets" / "eodhd.token").bars_request("AAPL")
    assert "chmod 600" in str(e.value) and "not found" in str(e.value)
    d = tmp_path / "adir"
    d.mkdir()
    with pytest.raises(FeedError, match="regular file"):
        EodhdProvider(token_file=d).bars_request("AAPL")


def test_the_token_never_appears_in_any_error_log_or_report(tok, tmp_path, caplog, capsys):
    caplog.set_level(logging.DEBUG)
    p = prov(tok)
    errors = []
    p.bars_request("AAPL")
    for t in ["<html>", "", "{}", '{"eod": "[]"}', json.dumps({"eod": "<html>", "splits": "[]"}),
              json.dumps({"eod": "[1]", "splits": "[]"}), json.dumps({"eod": json.dumps([row("bad", 1, 2, 1, 1, 1)]), "splits": "[]"}),
              json.dumps({"eod": json.dumps(rows()), "splits": json.dumps(splits(("2026-01-07", "oops")))}),
              json.dumps({"eod": json.dumps([{"date": "2026-01-02"}]), "splits": "[]"})]:
        try:
            p.parse_bars(t)
        except FeedError as e:
            errors.append(str(e))
    for sym in ("ES:FUT:2026-12", "bad symbol"):
        try:
            p.bars_request(sym)
        except FeedError as e:
            errors.append(str(e))
    try:
        p.quote_request("AAPL")
    except FeedError as e:
        errors.append(str(e))
    assert errors and all(SECRET not in e for e in errors)

    class Boom:
        def fetch(self, req):
            raise FeedError(f"{req.url}: HTTP 403")

    from datafeeder.store import MarketStore
    clock = FakeClock(datetime(2026, 1, 9, 17, 0, tzinfo=timezone.utc))
    s = MarketStore(tmp_path / "s.db", clock)
    rep = collect(["AAPL"], s, p, Boom(), clock, kinds=("bars",))
    assert rep.errors and SECRET not in rep.summary() and all(SECRET not in e for e in rep.errors)
    s.close()
    out = capsys.readouterr()
    assert SECRET not in caplog.text and SECRET not in out.out + out.err


def test_a_real_fetch_never_logs_or_raises_the_token(tok, caplog):
    """httpx logs every request URL at INFO, and the URL carries the token: the fetcher module must silence that."""
    caplog.set_level(logging.DEBUG)
    f = fetcher_for(lambda r: httpx.Response(200, text="[]"), [])
    f.fetch(prov(tok).bars_request("_VIX", days=10))
    logging.getLogger("httpx").info("probe: should be dropped only if the level is raised")
    assert SECRET not in caplog.text
    assert logging.getLogger("httpx").level >= logging.WARNING and logging.getLogger("httpcore").level >= logging.WARNING


# ---- requests -------------------------------------------------------------------------------------------------------
def test_stock_requests_eod_plus_splits(tok):
    p = prov(tok, now=at(2026, 1, 9, 12))
    r = p.bars_request("aapl", "1d", days=30)
    assert r.url == "https://eodhd.com/api/eod/AAPL.US"
    assert r.params == {"fmt": "json", "from": "2025-12-10"}
    assert full_params(r) == {"fmt": "json", "from": "2025-12-10", "api_token": SECRET}
    assert r.bundle_as == "eod" and set(r.companions) == {"splits"}
    s = r.companions["splits"]
    assert s.url == "https://eodhd.com/api/splits/AAPL.US" and s.params == {"fmt": "json", "from": "2025-12-10"}
    assert s.secret_params == {"api_token": SECRET} and SECRET not in repr(s)
    assert r.retry_rate_limit is False and s.retry_rate_limit is False
    assert "to" not in r.params


def test_no_days_asks_for_the_full_history(tok):
    r = prov(tok).bars_request("XLK")
    assert r.params["from"] == "1990-01-01" and r.companions["splits"].params["from"] == "1990-01-01"


def test_index_maps_to_indx_and_has_no_splits_call(tok):
    p = prov(tok)
    for sym, code in (("_VIX", "VIX.INDX"), ("_GSPC", "GSPC.INDX"), ("_NDX", "NDX.INDX")):
        r = p.bars_request(sym, days=30)
        assert r.url == f"https://eodhd.com/api/eod/{code}" and r.companions == {} and r.bundle_as == "eod"
        assert r.params == {"fmt": "json", "from": "2025-12-10"}


def test_class_share_dot_becomes_a_dash_and_refusals(tok):
    p = prov(tok)
    assert p.bars_request("BRK.B").url == "https://eodhd.com/api/eod/BRK-B.US"
    assert p.bars_request("BRK.B").companions["splits"].url == "https://eodhd.com/api/splits/BRK-B.US"
    with pytest.raises(FeedError, match="no 1h bars"):
        p.bars_request("AAPL", "1h")
    for bad in ("^GSPC", "bad symbol", "", "ES=F", "_", "__X", "_TOOLONGX"):
        with pytest.raises(FeedError):
            p.bars_request(bad)
    for fut in ("ES:FUT:2026-12", "ES:FUT:front"):
        with pytest.raises(FeedError, match="stocks, ETFs and indices only"):
            p.bars_request(fut)


def test_quotes_are_not_implemented_and_say_so(tok):
    p = prov(tok)
    with pytest.raises(FeedError, match="bars only"):
        p.quote_request("AAPL")
    with pytest.raises(FeedError, match="bars only"):
        p.parse_quote("[]")


# ---- bars -----------------------------------------------------------------------------------------------------------
def test_bars_are_split_adjusted_from_raw_prices_and_ignore_adjusted_close(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    bars = {b["ts"]: b for b in p.parse_bars(env())}
    assert sorted(bars) == ["2026-01-02", "2026-01-05", "2026-01-07", "2026-01-08"]       # the null-close row is skipped
    assert bars["2026-01-02"] == {"ts": "2026-01-02", "open": 50.0, "high": 52.0, "low": 49.0, "close": 50.0, "volume": 2000.0}
    assert bars["2026-01-05"]["close"] == 51.0 and bars["2026-01-05"]["volume"] == 2200.0
    assert bars["2026-01-07"]["close"] == 52.0 and bars["2026-01-07"]["volume"] == 2400.0     # the split day itself is post-split
    assert bars["2026-01-08"]["close"] == 54.0


def test_recorded_nvda_shape_ten_for_one(tok):
    p = prov(tok)
    p.bars_request("NVDA")
    rs = [row("2024-06-06", 1208.0, 1209.0, 1190.0, 1209.0, 100), row("2024-06-07", 1210.0, 1220.0, 1200.0, 1208.88, 100),
          row("2024-06-10", 120.37, 123.1, 117.01, 121.79, 1000)]
    out = p.parse_bars(env(rs, splits(("2024-06-10", "10.000000/1.000000"))))
    assert [round(b["close"], 3) for b in out] == [120.9, 120.888, 121.79] and out[0]["volume"] == 1000.0


def test_cumulative_factor_over_several_and_reverse_splits(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    rs = [row("2026-01-02", 800, 800, 800, 800, 10), row("2026-01-05", 100, 100, 100, 100, 80),
          row("2026-01-06", 50, 50, 50, 50, 160), row("2026-01-07", 100, 100, 100, 100, 80)]
    sp = splits(("2026-01-05", "8.000000/1.000000"), ("2026-01-06", "2.000000/1.000000"), ("2026-01-07", "1.000000/2.000000"))
    got = {b["ts"]: b for b in p.parse_bars(env(rs, sp))}
    # factors of LATER splits: 01-02 8*2*0.5=8, 01-05 2*0.5=1, 01-06 0.5, 01-07 none
    assert [got[k]["close"] for k in sorted(got)] == [100.0, 100.0, 100.0, 100.0]
    assert [got[k]["volume"] for k in sorted(got)] == [80.0, 80.0, 80.0, 80.0]


def test_reverse_split_one_for_eight(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    rs = [row("2026-01-02", 10, 10, 10, 10, 800), row("2026-01-05", 80, 80, 80, 80, 100)]
    out = p.parse_bars(env(rs, splits(("2026-01-05", "1.000000/8.000000"))))
    assert [b["close"] for b in out] == [80.0, 80.0] and [b["volume"] for b in out] == [100.0, 100.0]


def test_unsorted_splits_and_rows_are_handled(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    rs = [row("2026-01-07", 52, 52, 52, 52, 10), row("2026-01-02", 100, 100, 100, 100, 10)]
    out = p.parse_bars(env(rs, splits(("2026-01-07", "2/1"), ("2025-06-01", "3/1"))))
    assert [(b["ts"], b["close"]) for b in out] == [("2026-01-02", 50.0), ("2026-01-07", 52.0)]


def test_no_splits_means_raw_equals_stored_and_dividends_change_nothing(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    rs = [row("2026-01-02", 10, 11, 9, 10, 5, adj=7.0), row("2026-01-05", 10, 11, 9, 10, 5, adj=9.9)]
    assert [b["close"] for b in p.parse_bars(env(rs, []))] == [10.0, 10.0]


def test_since_filters_after_the_factors_are_known(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    out = p.parse_bars(env(), since="2026-01-05")
    assert [b["ts"] for b in out] == ["2026-01-05", "2026-01-07", "2026-01-08"] and out[0]["close"] == 51.0


def test_index_rows_have_no_splits_and_zero_volume_is_kept(tok):
    p = prov(tok)
    p.bars_request("_VIX")
    out = p.parse_bars(env_index([row("2026-01-02", 15.0, 16.0, 14.5, 15.5, 0), row("2026-01-05", 15.5, 17.0, 15.0, 16.0, 0)]))
    assert [(b["ts"], b["close"], b["volume"]) for b in out] == [("2026-01-02", 15.5, 0.0), ("2026-01-05", 16.0, 0.0)]


def test_a_stock_answer_without_a_splits_part_is_refused(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    with pytest.raises(FeedError, match="splits"):
        p.parse_bars(json.dumps({"eod": json.dumps(rows())}))
    with pytest.raises(FeedError, match="splits"):
        p.parse_bars(json.dumps({"eod": json.dumps(rows()), "splits": None}))


@pytest.mark.parametrize("bad", ["oops", "", "10", "10/", "/1", "0/1", "1/0", "-2/1", "a/b", "2/1/1", "nan/1", "inf/1", "1e3/1", "2 /1", None, 5, {"x": 1}])
def test_a_malformed_split_refuses_the_whole_response(tok, bad):
    p = prov(tok)
    p.bars_request("AAPL")
    with pytest.raises(FeedError, match="split"):
        p.parse_bars(env(sp=[{"date": "2026-01-07", "split": bad}]))


def test_a_malformed_split_row_or_date_refuses(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    for sp in ([{"split": "2/1"}], [{"date": "2026-01-07"}], [{"date": "07/01/2026", "split": "2/1"}], [1], {"date": "2026-01-07"}, "x"):
        with pytest.raises(FeedError):
            p.parse_bars(env(sp=sp))
    with pytest.raises(FeedError):
        p.parse_bars(json.dumps({"eod": json.dumps(rows()), "splits": "<html>"}))


@pytest.mark.parametrize("stamp", ["2026-01-02T00:00:00.000Z", "02/01/2026", "20260102", "2026-13-01", "2026-02-30", "", None, 20260102])
def test_an_unexpected_date_shape_refuses_the_whole_response(tok, stamp):
    p = prov(tok)
    p.bars_request("AAPL")
    with pytest.raises(FeedError, match="date"):
        p.parse_bars(env([row("2026-01-02", 1, 2, 1, 1, 1), {**row("2026-01-05", 1, 2, 1, 1, 1), "date": stamp}]))


def test_a_response_that_does_not_match_the_shape_is_refused(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    bad = ["<html>", "", "{}", "[]", "[1]", json.dumps({"eod": "{}", "splits": "[]"}), json.dumps({"eod": "<html>", "splits": "[]"}),
           json.dumps({"eod": json.dumps([1]), "splits": "[]"}), json.dumps({"eod": json.dumps([{}]), "splits": "[]"}),
           json.dumps({"eod": json.dumps([{"date": "2026-01-02", "open": 1, "high": 1, "low": 1, "volume": 1}]), "splits": "[]"})]
    for t in bad:
        with pytest.raises(FeedError):
            p.parse_bars(t)


def test_bad_rows_are_skipped_and_good_bar_applies(tok):
    p = prov(tok)
    p.bars_request("AAPL")
    rs = [row("2026-01-02", 10, 11, 9, 10, 5), row("2026-01-05", 10, 11, 9, 10, None), row("2026-01-06", float("nan"), 11, 9, 10, 5),
          row("2026-01-07", 10, 8, 9, 10, 5), row("2026-01-08", 10, 11, 9, 10, 5)]
    out = p.parse_bars(env(rs, []).replace("NaN", "null"))
    assert [b["ts"] for b in out] == ["2026-01-02", "2026-01-08"]


def test_in_progress_bar_is_dropped_before_1630_ny_and_kept_after(tok):
    rs = [row("2026-01-08", 10, 11, 9, 10, 5), row("2026-01-09", 10, 11, 9, 10, 5)]
    for hour, mi, kept in ((9, 30, 1), (16, 29, 1), (16, 30, 2), (20, 0, 2)):
        p = prov(tok, now=at(2026, 1, 9, hour, mi))
        p.bars_request("AAPL")
        assert len(p.parse_bars(env(rs, []))) == kept
        p.bars_request("_VIX")
        assert len(p.parse_bars(env_index(rs))) == kept
    p = prov(tok, now=at(2026, 1, 10, 3))       # the next calendar day in UTC terms and NY: today's rule uses New York
    p.bars_request("AAPL")
    assert len(p.parse_bars(env(rs, []))) == 2


def test_the_split_of_the_dropped_live_bar_still_counts_for_earlier_rows(tok):
    p = prov(tok, now=at(2026, 1, 9, 12))
    p.bars_request("AAPL")
    rs = [row("2026-01-08", 100, 100, 100, 100, 10), row("2026-01-09", 50, 50, 50, 50, 20)]
    out = p.parse_bars(env(rs, splits(("2026-01-09", "2/1"))))
    assert [(b["ts"], b["close"]) for b in out] == [("2026-01-08", 50.0)]


# ---- fetcher: 402/403/429, bundling, secret params, no leaks -----------------------------------------------------------
def fetcher_for(handler, sleeps, **kw):
    client = httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False)
    return HttpFetcher(["eodhd.com", "other.example"], client=client, sleep=sleeps.append, **kw)


def test_secret_params_are_sent_and_companions_are_bundled(tok):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, text=json.dumps(rows()) if "/api/eod/" in request.url.path else json.dumps(splits(("2026-01-07", "2/1"))))

    f = fetcher_for(handler, [])
    r = prov(tok).bars_request("AAPL", days=10)
    resp = f.fetch(r)
    assert [x.url.path for x in seen] == ["/api/eod/AAPL.US", "/api/splits/AAPL.US"]
    assert all(x.url.params["api_token"] == SECRET and x.url.params["fmt"] == "json" for x in seen)
    assert set(json.loads(resp.text)) == {"eod", "splits"}
    assert len(prov(tok).parse_bars(resp.text)) == 4


def test_index_fetch_is_one_call_and_still_enveloped(tok):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, text=json.dumps([row("2026-01-02", 15, 16, 14, 15, 0)]))

    p = prov(tok)
    resp = fetcher_for(handler, []).fetch(p.bars_request("_VIX", days=10))
    assert len(seen) == 1 and set(json.loads(resp.text)) == {"eod"}
    assert p.parse_bars(resp.text)[0]["close"] == 15.0


def test_http_429_is_a_clear_error_with_no_retry(tok):
    calls, sleeps = [], []

    def handler(request):
        calls.append(request)
        return httpx.Response(429, headers={"Retry-After": "5"}, text="Too Many Requests")

    with pytest.raises(FeedError, match="rate limit") as e:
        fetcher_for(handler, sleeps).fetch(prov(tok).bars_request("AAPL", days=10))
    assert len(calls) == 1 and sleeps == []
    assert "HTTP 429" in str(e.value) and SECRET not in str(e.value) and "api_token" not in str(e.value)


@pytest.mark.parametrize("status", [402, 403])
def test_plan_or_key_refused(tok, status):
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(status, text="Forbidden")

    with pytest.raises(FeedError, match=f"HTTP {status}.*plan or key refused") as e:
        fetcher_for(handler, []).fetch(prov(tok).bars_request("AAPL"))
    assert len(calls) == 1 and SECRET not in str(e.value) and "api_token" not in str(e.value)


def test_a_failing_companion_fails_the_request_without_the_token(tok):
    def handler(request):
        return httpx.Response(200, text="[]") if "/eod/" in request.url.path else httpx.Response(403, text="no")

    with pytest.raises(FeedError, match="splits.*plan or key refused|HTTP 403") as e:
        fetcher_for(handler, []).fetch(prov(tok).bars_request("AAPL"))
    assert SECRET not in str(e.value)


def test_transport_errors_never_carry_the_query(tok):
    def handler(request):
        raise httpx.ConnectError("boom " + str(request.url))

    with pytest.raises(FeedError) as e:
        fetcher_for(handler, []).fetch(prov(tok).bars_request("AAPL"))
    assert SECRET not in str(e.value) and SECRET not in repr(e.value) and "api_token" not in str(e.value)


def test_other_requests_are_unchanged_by_the_new_fields():
    r = Request("http://x")
    assert r.secret_params == {} and r.companions == {} and r.bundle_as is None and r.retry_rate_limit is True
    seen = []
    f = fetcher_for(lambda q: (seen.append(q), httpx.Response(200, text="plain"))[1], [])
    assert f.fetch(Request("https://other.example/x", {"a": "1"})).text == "plain" and seen[0].url.params["a"] == "1"


def test_companion_host_must_be_allowed(tok):
    f = HttpFetcher(["other.example"], client=httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, text="[]"))))
    with pytest.raises(FeedError, match="domain not allowed"):
        f.fetch(prov(tok).bars_request("AAPL"))


def test_per_host_min_interval_applies_to_each_eodhd_call(tok, monkeypatch):
    sleeps = []
    monkeypatch.setattr("datafeeder.fetch.time.monotonic", lambda: 1000.0)
    f = fetcher_for(lambda r: httpx.Response(200, text="[]"), sleeps, min_interval=1.0)
    f.fetch(prov(tok).bars_request("AAPL"))        # eod then splits: the second waits
    assert sleeps == [1.0]


# ---- collector, backfill and the store (through the real fetcher on a mock transport) -----------------------------------------
class Server:
    """A mock EODHD: eod rows and splits per code; records every request (path and query, token stripped for display)."""
    def __init__(self, eod, sp=None, fail=None):
        self.eod, self.sp, self.fail, self.requests = eod, sp or {}, fail, []

    def __call__(self, request):
        self.requests.append(request)
        kind, code = request.url.path.split("/")[2:4]
        if self.fail and self.fail(request):
            return httpx.Response(403, text="boom")
        if kind == "eod":
            return httpx.Response(200, text=json.dumps(self.eod[code]))
        return httpx.Response(200, text=json.dumps(self.sp.get(code, [])))

    def froms(self, kind="eod"):
        return [r.url.params["from"] for r in self.requests if f"/{kind}/" in r.url.path]


@pytest.fixture
def clock():
    return FakeClock(datetime(2026, 1, 9, 17, 0, tzinfo=timezone.utc))      # Fri 12:00 NY


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


def run(server, store, clock, tok, symbols=("AAPL",), **kw):
    return collect(list(symbols), store, prov(tok), fetcher_for(server, []), clock, kinds=("bars",), **kw)


def test_first_collect_uses_the_backfill_window_then_incremental_window(store, clock, tok):
    s = Server({"AAPL.US": rows()}, {"AAPL.US": splits(("2026-01-07", "2/1"))})
    rep = run(s, store, clock, tok, backfill_days=400)
    assert rep.ok and rep.new_bars == 4, rep.errors
    assert s.froms() == [days_before(407)] and s.froms("splits") == [days_before(407)]
    assert store.last_bar_source("AAPL") == "eodhd"
    assert [b["close"] for b in store.read_bars("AAPL")] == [50.0, 51.0, 52.0, 54.0]


def test_first_collect_without_days_asks_for_everything(store, clock, tok):
    s = Server({"XLK.US": rows()})
    run(s, store, clock, tok, symbols=("XLK",))
    assert s.froms() == ["1990-01-01"] and s.froms("splits") == ["1990-01-01"]


def test_index_through_the_collector_is_one_call_per_run(store, clock, tok):
    s = Server({"VIX.INDX": [row("2026-01-02", 15, 16, 14, 15, 0), row("2026-01-05", 16, 17, 15, 16, 0), row("2026-01-09", 17, 18, 16, 17, 0)]})
    rep = run(s, store, clock, tok, symbols=("_VIX",))
    assert rep.ok and rep.new_bars == 2, rep.errors          # 2026-01-09 is today, 12:00 NY: dropped
    assert [r.url.path for r in s.requests] == ["/api/eod/VIX.INDX"]


def test_futures_symbols_fail_in_the_collector_with_a_clear_error(store, clock, tok):
    rep = run(Server({}), store, clock, tok, symbols=("ES:FUT:2026-12",))
    assert rep.symbols_failed == 1 and all("stocks, ETFs and indices only" in e or "futures" in e for e in rep.errors), rep.errors


PRE = ([row(d, 100, 100, 100, 100, 10) for d in ("2025-11-03", "2025-12-01")]
       + [row(f"2026-01-{d:02d}", 100 + d, 100 + d, 100 + d, 100 + d, 10) for d in (2, 5, 6, 7)])


def seeded(store, clock, tok):
    run(Server({"AAPL.US": PRE}), store, clock, tok)
    assert len(store.read_bars("AAPL")) == 6


def test_no_split_run_sends_only_the_window_and_the_splits_since_it(store, clock, tok):
    seeded(store, clock, tok)
    new = PRE + [row("2026-01-08", 120, 120, 120, 120, 10)]
    s = Server({"AAPL.US": new})
    rep = run(s, store, clock, tok)
    assert rep.ok and rep.new_bars == 1 and rep.adjustments == [], rep.errors
    # last stored bar 2026-01-07, window 14 days, plus the collector's 7-day margin; one eod and one splits call
    assert s.froms() == ["2025-12-17"] and s.froms("splits") == ["2025-12-17"] and len(s.requests) == 2
    assert [b["close"] for b in store.read_bars("AAPL")][-1] == 120.0


def test_a_split_in_the_overlap_triggers_exactly_one_full_refetch(store, clock, tok):
    seeded(store, clock, tok)
    window_rows = [r for r in PRE if r["date"] >= "2025-12-17"]
    # the 2-for-1 happened on 2026-01-02: the eod rows stay RAW, only the splits list changes what the adapter stores
    raw = [row(d, 50, 50, 50, 50, 20) if d >= "2026-01-02" else row(d, 100, 100, 100, 100, 10) for d in ("2025-11-03", "2025-12-01", "2026-01-02", "2026-01-05", "2026-01-06", "2026-01-07")]
    s = Server({"AAPL.US": raw}, {"AAPL.US": splits(("2026-01-02", "2/1"))})
    rep = run(s, store, clock, tok)
    assert rep.ok and len(rep.adjustments) == 1 and rep.adjustments[0].startswith("AAPL x"), rep.errors
    assert s.froms() == ["2025-12-17", "1990-01-01"] and s.froms("splits") == ["2025-12-17", "1990-01-01"]
    assert [b["close"] for b in store.read_bars("AAPL")] == [50.0] * 6
    assert window_rows


def test_a_failed_refetch_keeps_the_data_and_reports(store, clock, tok):
    seeded(store, clock, tok)
    before = [b["close"] for b in store.read_bars("AAPL")]
    raw = [row(d, 50, 50, 50, 50, 20) for d in ("2026-01-02", "2026-01-05", "2026-01-06", "2026-01-07")]
    s = Server({"AAPL.US": raw}, {"AAPL.US": splits(("2026-01-02", "2/1"))}, fail=lambda r: r.url.params["from"] == "1990-01-01")
    rep = run(s, store, clock, tok)
    assert not rep.ok and any("AAPL bars" in e for e in rep.errors) and all(SECRET not in e for e in rep.errors)
    assert rep.adjustments == [] and [b["close"] for b in store.read_bars("AAPL")] == before


def test_backfill_with_eodhd_extends_history(store, clock, tok):
    run(Server({"AAPL.US": rows()}, {"AAPL.US": splits(("2026-01-07", "2/1"))}), store, clock, tok)
    older = [row("2025-12-29", 80, 80, 80, 80, 10), row("2025-12-30", 90, 90, 90, 90, 10)] + rows()
    s = Server({"AAPL.US": older}, {"AAPL.US": splits(("2026-01-07", "2/1"))})
    rep = backfill(["AAPL"], store, prov(tok), fetcher_for(s, []), clock, days=2000)
    assert rep.ok and rep.new_bars == 2, rep.errors
    assert s.froms() == [days_before(2007)]
    got = store.read_bars("AAPL")
    assert [b["ts"] for b in got][:2] == ["2025-12-29", "2025-12-30"] and got[0]["close"] == 40.0


def test_the_cli_points_the_provider_at_the_home_of_the_instance(tmp_path):
    from datafeeder import cli
    home = tmp_path / "otherhome"
    cli._main(["--home", str(home), "--instance", "t", "status"], lambda *_: None)
    assert providers._SECRETS_DIR == home / "secrets"


def test_window_attribute_still_only_on_the_windowed_adapters():
    from datafeeder.providers import CboeProvider, YahooEquityProvider
    for cls in (CboeProvider, YahooEquityProvider):
        assert getattr(cls, "incremental_window_days", None) is None


# ---- review fixes (2026-11-20) -------------------------------------------------------------------------------------------
def test_a_future_dated_split_is_ignored_but_a_split_dated_today_counts(tok):
    p = prov(tok, now=at(2026, 1, 9, 12))
    p.bars_request("AAPL")
    rs = [row("2026-01-07", 100, 100, 100, 100, 10), row("2026-01-08", 100, 100, 100, 100, 10)]
    out = p.parse_bars(env(rs, splits(("2026-02-01", "4/1"))))      # announced for the future: no bar is adjusted yet
    assert [b["close"] for b in out] == [100.0, 100.0]
    out = p.parse_bars(env(rs, splits(("2026-01-09", "2/1"), ("2026-02-01", "4/1"))))      # today's is valid, the future one is not
    assert [b["close"] for b in out] == [50.0, 50.0]


def test_collect_with_eodhd_stores_bars_and_reports_no_failure(tok, tmp_path):
    from datafeeder.fetch import Response
    from datafeeder.store import MarketStore
    calls = []

    class F:
        def fetch(self, req):
            calls.append(req.url)
            return Response(200, env(), {})

    clock = FakeClock(at(2026, 1, 9, 12)())
    store = MarketStore(tmp_path / "m.db", clock)
    rep = collect(["AAPL"], store, prov(tok), F(), clock)
    assert rep.symbols_failed == 0 and rep.symbols_ok == 1 and not rep.errors and rep.new_bars > 0
    assert calls and all("/iex/" not in u and "quote" not in u for u in calls)
    store.close()


def test_eodhd_declares_no_quotes_others_default_to_quotes():
    assert EodhdProvider.quotes is False
    assert all(getattr(c, "quotes", True) for n, c in providers.ADAPTERS.items() if n != "eodhd")


def test_401_has_the_key_refused_hint_without_the_token(tok):
    with pytest.raises(FeedError, match="HTTP 401.*plan or key refused") as e:
        fetcher_for(lambda r: httpx.Response(401, text="Unauthorized"), []).fetch(prov(tok).bars_request("AAPL"))
    assert SECRET not in str(e.value) and "api_token" not in str(e.value)


def test_large_history_payload_passes_for_eodhd_requests_only(tok):
    big = "[" + " " * 6_000_000 + "]"
    f = fetcher_for(lambda r: httpx.Response(200, text=big), [])
    assert f.fetch(prov(tok).bars_request("_VIX")).text            # index: one call, the override applies
    with pytest.raises(FeedError, match="too large"):
        f.fetch(Request("https://other.example/x"))
