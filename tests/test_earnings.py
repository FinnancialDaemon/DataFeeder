"""Earnings calendar: next and past report dates per symbol (EODHD).

Provider request and parser, the store on both backends (current rows plus
the append-only `earnings_log`), `datafeeder earnings collect|show`, the
read-only REST route `GET /v1/earnings` and the MCP tool `get_earnings`.

The EODHD calendar shape used here is the documented one, NOT verified
against the real API from this repo. No network: respx and fake fetchers.
"""
import json
import os
from datetime import datetime, timezone

import httpx
import pytest
import respx

from datafeeder import api as df_api, cli as df_cli, dbconfig, earnings
from datafeeder import lists, mcp_server, providers
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.errors import FeedError
from datafeeder.fetch import HttpFetcher, Response
from datafeeder.providers import EodhdProvider

pytestmark = pytest.mark.unit
SECRET = "eo_SECRET_0123456789"
NOW = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)    # NY: 2026-01-05
URL = "https://eodhd.com/api/calendar/earnings"


def row(code, report, period, timing="AfterMarket", est=2.35, act=None,
        cur="USD"):
    return {"code": code, "report_date": report, "date": period,
            "before_after_market": timing, "currency": cur,
            "actual": act, "estimate": est, "difference": None,
            "percent": None}


AAPL_PAST = row("AAPL.US", "2025-10-30", "2025-09-30", est=1.77, act=1.85)
AAPL_NEXT = row("AAPL.US", "2026-01-29", "2025-12-31")
BRK_NEXT = row("BRK-B.US", "2026-02-28", "2025-12-31", "BeforeMarket", 4.1)


def cal(*rows):
    return {"type": "Earnings", "description": "Earnings",
            "from": "2025-10-01", "to": "2026-03-31", "earnings": list(rows)}


def write_token(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(SECRET + "\n")
    os.chmod(path, 0o600)
    return path


@pytest.fixture
def tok(tmp_path):
    return write_token(tmp_path / "secrets" / "eodhd.token")


@pytest.fixture(autouse=True)
def default_secrets_dir(monkeypatch):
    monkeypatch.setattr(providers, "_SECRETS_DIR", None)


@pytest.fixture
def clock():
    return FakeClock(NOW)


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


def prov(tok):
    return EodhdProvider(now=lambda: NOW, token_file=tok)


class Fetcher:
    """Serves one EODHD calendar answer (or fails), records the requests."""

    def __init__(self, payload=None, text=None, fail=None):
        self.payload = payload if payload is not None else cal(
            AAPL_PAST, AAPL_NEXT)
        self.text, self.fail, self.requests = text, fail, []

    def fetch(self, req):
        self.requests.append(req)
        assert SECRET not in req.url and SECRET not in repr(req)
        if self.fail:
            raise FeedError(f"{req.url}: HTTP {self.fail} (plan or key "
                            "refused)")
        assert req.url == URL, req.url
        body = self.text if self.text is not None else json.dumps(
            self.payload)
        return Response(200, body, {})


def parse(tok, payload, symbols=("AAPL",)):
    p = prov(tok)
    return p.parse_earnings(json.dumps(payload), p.earnings_codes(symbols))


# ---- request and parser -------------------------------------------------
def test_request_shape_and_the_token_stays_secret(tok):
    p = prov(tok)
    r = p.earnings_request(["AAPL", "BRK.B"], "2025-10-01", "2026-03-31")
    assert r.url == URL
    assert r.params == {"fmt": "json", "symbols": "AAPL.US,BRK-B.US",
                        "from": "2025-10-01", "to": "2026-03-31"}
    assert r.secret_params == {"api_token": SECRET}
    assert SECRET not in repr(r) and r.retry_rate_limit is False
    assert p.supports_earnings is True


def test_parse_normal_response(tok):
    rows, skipped = parse(tok, cal(AAPL_PAST, AAPL_NEXT))
    assert skipped == 0
    assert rows == [
        {"symbol": "AAPL", "report_date": "2025-10-30",
         "period_end": "2025-09-30", "timing": "after_market",
         "currency": "USD", "estimate": 1.77, "actual": 1.85},
        {"symbol": "AAPL", "report_date": "2026-01-29",
         "period_end": "2025-12-31", "timing": "after_market",
         "currency": "USD", "estimate": 2.35, "actual": None}]


def test_parse_empty_list_and_a_bare_list(tok):
    assert parse(tok, cal()) == ([], 0)
    assert parse(tok, {"type": "Earnings", "earnings": []}) == ([], 0)
    rows, _ = parse(tok, [AAPL_NEXT])           # tolerant: a top-level list
    assert [r["report_date"] for r in rows] == ["2026-01-29"]


def test_parse_null_fields(tok):
    nulls = {"code": "AAPL.US", "report_date": "2026-01-29", "date": None,
             "before_after_market": None, "currency": None, "actual": None,
             "estimate": None, "difference": None, "percent": None}
    rows, skipped = parse(tok, cal(nulls, {"code": "AAPL.US",
                                           "report_date": "2026-04-30"}))
    assert skipped == 0
    assert rows[0] == {"symbol": "AAPL", "report_date": "2026-01-29",
                       "period_end": None, "timing": "unknown",
                       "currency": None, "estimate": None, "actual": None}
    assert rows[1]["timing"] == "unknown" and rows[1]["estimate"] is None


@pytest.mark.parametrize("raw,want", [
    ("AfterMarket", "after_market"), ("BeforeMarket", "before_market"),
    ("after market", "after_market"), ("BMO", "before_market"),
    ("amc", "after_market"), ("DuringMarket", "unknown"), ("", "unknown"),
    (7, "unknown"), (None, "unknown")])
def test_timing_strings(tok, raw, want):
    rows, _ = parse(tok, cal(row("AAPL.US", "2026-01-29", "2025-12-31",
                                 timing=raw)))
    assert rows[0]["timing"] == want


def test_odd_values_are_tolerated_or_skipped_never_stored_wrong(tok):
    bad = [row("AAPL.US", "29/01/2026", "2025-12-31"),      # bad date: skip
           row("ZZZZ.US", "2026-01-29", "2025-12-31"),      # not asked: skip
           "not an object",
           row("AAPL.US", "2026-04-30", "garbage", est="2.5",
               act=float("nan"), cur="dollars")]
    rows, skipped = parse(tok, cal(*bad))
    assert skipped == 3
    assert rows == [{"symbol": "AAPL", "report_date": "2026-04-30",
                     "period_end": None, "timing": "after_market",
                     "currency": None, "estimate": 2.5, "actual": None}]


@pytest.mark.parametrize("text", ["<html>", '{"type": "Earnings"}', "3",
                                  '{"earnings": "x"}'])
def test_unreadable_answers_are_refused(tok, text):
    p = prov(tok)
    with pytest.raises(FeedError, match="eodhd earnings"):
        p.parse_earnings(text, p.earnings_codes(["AAPL"]))


def test_symbol_mapping_round_trip(tok):
    p = prov(tok)
    codes = p.earnings_codes(["BRK.B", "BRK-B", "aapl"])
    assert codes == {"BRK-B.US": ["BRK.B", "BRK-B"], "AAPL.US": ["AAPL"]}
    rows, _ = p.parse_earnings(json.dumps(cal(BRK_NEXT, AAPL_NEXT)), codes)
    assert sorted(r["symbol"] for r in rows) == ["AAPL", "BRK-B", "BRK.B"]
    low = dict(BRK_NEXT, code="brk-b.us")                # case-insensitive
    rows, _ = p.parse_earnings(json.dumps(cal(low)), {"BRK-B.US": ["BRK.B"]})
    assert rows[0]["symbol"] == "BRK.B"
    for bad in ("_VIX", "ES:FUT:2026-12", "bad symbol"):
        with pytest.raises(FeedError):
            p.earnings_codes([bad])


# ---- over HTTP (respx): the real fetcher, allow-list and errors ---------
def http_fetcher(allowed=("eodhd.com",)):
    return HttpFetcher(list(allowed), sleep=lambda s: None)


@respx.mock
def test_collect_over_http_normal_response(store, tok, clock):
    route = respx.get(URL).respond(json=cal(AAPL_PAST, AAPL_NEXT, BRK_NEXT))
    res = earnings.collect(["AAPL", "BRK.B", "SPY"], store, prov(tok),
                           http_fetcher(), clock, "2025-10-01", "2026-03-31")
    assert route.call_count == 1 and res["requests"] == 1
    q = dict(route.calls[0].request.url.params)
    assert q == {"fmt": "json", "symbols": "AAPL.US,BRK-B.US,SPY.US",
                 "from": "2025-10-01", "to": "2026-03-31",
                 "api_token": SECRET}
    assert res["new"] == 3 and res["errors"] == []
    assert res["symbols_without_rows"] == ["SPY"]
    assert [r["report_date"] for r in store.read_earnings("AAPL")] == [
        "2025-10-30", "2026-01-29"]
    assert store.read_earnings("BRK.B")[0]["timing"] == "before_market"


@respx.mock
def test_collect_over_http_empty_list(store, tok, clock):
    respx.get(URL).respond(json=cal())
    res = earnings.collect(["AAPL"], store, prov(tok), http_fetcher(),
                           clock, "2025-10-01", "2026-03-31")
    assert res["new"] == 0 and res["errors"] == []
    assert res["symbols_without_rows"] == ["AAPL"]
    assert store.read_earnings("AAPL") == []


@respx.mock
@pytest.mark.parametrize("status", [402, 403, 500])
def test_collect_over_http_error_names_it_never_the_token(store, tok, clock,
                                                          status):
    respx.get(URL).respond(status)
    res = earnings.collect(["AAPL"], store, prov(tok), http_fetcher(),
                           clock, "2025-10-01", "2026-03-31")
    text = " ".join(res["errors"])
    assert f"HTTP {status}" in text and SECRET not in text
    assert "api_token" not in text and store.read_earnings("AAPL") == []


def test_collect_domain_not_allowed(store, tok, clock):
    res = earnings.collect(["AAPL"], store, prov(tok), http_fetcher(()),
                           clock, "2025-10-01", "2026-03-31")
    assert "domain not allowed" in res["errors"][0]
    assert SECRET not in res["errors"][0]


def test_collect_bad_symbol_does_not_stop_the_others(store, tok, clock):
    f = Fetcher()
    res = earnings.collect(["_VIX", "AAPL"], store, prov(tok), f, clock,
                           "2025-10-01", "2026-03-31")
    assert len(f.requests) == 1 and res["new"] == 2
    assert any("_VIX" in e for e in res["errors"])


def test_collect_batches_many_symbols(store, tok, clock, monkeypatch):
    monkeypatch.setattr(earnings, "BATCH", 2)
    f = Fetcher()
    res = earnings.collect(["AAPL", "MSFT", "NVDA"], store, prov(tok), f,
                           clock, "2025-10-01", "2026-03-31")
    assert [r.params["symbols"] for r in f.requests] == [
        "AAPL.US,MSFT.US", "NVDA.US"]
    assert res["requests"] == 2


def test_collect_refuses_a_reversed_window(store, tok, clock):
    with pytest.raises(ValueError):
        earnings.collect(["AAPL"], store, prov(tok), Fetcher(), clock,
                         "2026-03-31", "2025-10-01")


# ---- the store: revisable rows, a version log, moved dates ---------------
def put(store, *rows, provider="eodhd"):
    return store.earnings_write([dict(r) for r in rows], provider)


def mk(report, period="2025-12-31", est=2.35, act=None, timing="after_market",
       symbol="AAPL"):
    return {"symbol": symbol, "report_date": report, "period_end": period,
            "timing": timing, "currency": "USD", "estimate": est,
            "actual": act}


def test_refetch_updates_and_logs_only_changes(store, clock):
    assert put(store, mk("2026-01-29")) == {
        "new": 1, "revised": 0, "unchanged": 0, "moved": 0}
    first = store.read_earnings("AAPL")[0]
    clock.advance(days=1)
    assert put(store, mk("2026-01-29"))["unchanged"] == 1
    again = store.read_earnings("AAPL")[0]
    assert again["fetched_at"] > first["fetched_at"]
    assert len(store.earnings_history("AAPL")) == 1
    clock.advance(days=30)
    assert put(store, mk("2026-01-29", act=2.4))["revised"] == 1
    cur = store.read_earnings("AAPL")[0]
    assert cur["actual"] == 2.4 and cur["estimate"] == 2.35
    log = store.earnings_history("AAPL")
    assert [(r["event"], r["actual"]) for r in log] == [
        ("new", None), ("revised", 2.4)]


def test_a_moved_report_date_replaces_the_old_one(store, clock):
    put(store, mk("2026-01-29"), mk("2025-10-30", "2025-09-30", act=1.8))
    clock.advance(days=1)
    res = put(store, mk("2026-02-03"))
    assert res["moved"] == 1 and res["new"] == 1
    assert [r["report_date"] for r in store.read_earnings("AAPL")] == [
        "2025-10-30", "2026-02-03"]
    events = [(r["event"], r["report_date"])
              for r in store.earnings_history("AAPL")]
    assert ("moved", "2026-01-29") in events


def test_read_range_next_date_and_known(store, clock):
    put(store, mk("2025-10-30", "2025-09-30", act=1.8), mk("2026-01-29"),
        mk("2026-04-30", "2026-03-31"))
    assert [r["report_date"] for r in store.read_earnings(
        "AAPL", "2026-01-01", "2026-03-31")] == ["2026-01-29"]
    assert store.earnings_next("AAPL", "2026-01-05") == "2026-01-29"
    assert store.earnings_next("AAPL", "2026-01-29") == "2026-01-29"
    assert store.earnings_next("AAPL", "2026-05-01") is None
    assert store.earnings_known("AAPL") and not store.earnings_known("MSFT")
    assert store.earnings_providers("AAPL") == ["eodhd"]


def test_earnings_tables_are_migrated():
    from datafeeder import migrate, store as store_mod
    for t in ("earnings", "earnings_log"):
        assert t in migrate.MARKET and t in store_mod.TABLES


# ---- CLI ----------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    write_token(temp_home / "secrets" / "eodhd.token")
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst,
                      out=lambda t="": lines.append(str(t)),
                      clock=FakeClock(NOW), fetcher=fetcher)
    return code, "\n".join(lines)


WINDOW = ("--from", "2025-10-01", "--to", "2026-03-31")


@pytest.mark.parametrize("argv", [
    (), ("--from", "2025-10-01"), ("--to", "2026-03-31"),
    ("--days-back", "30"), ("--days-ahead", "30"),
    ("--from", "2025-10-01", "--to", "2026-03-31", "--days-back", "3",
     "--days-ahead", "3"),
    ("--days-back", "-1", "--days-ahead", "3"),
    ("--from", "2026-03-31", "--to", "2025-10-01"),
    ("--from", "2026-13-01", "--to", "2026-12-31")])
def test_cli_collect_has_no_default_window(inst, argv):
    f = Fetcher()
    code, text = cli(inst, "earnings", "collect", "AAPL", *argv, fetcher=f)
    assert code == 2 and "error" in text and f.requests == []


def test_cli_collect_and_show(inst):
    code, text = cli(inst, "earnings", "collect", "AAPL", *WINDOW,
                     fetcher=Fetcher())
    assert code == 0, text
    assert "2 new" in text and SECRET not in text
    code, text = cli(inst, "earnings", "show", "AAPL")
    assert code == 0
    assert "2025-10-30" in text and "2026-01-29" in text
    assert "after_market" in text and "next report: 2026-01-29" in text
    code, text = cli(inst, "earnings", "show", "AAPL", "--from",
                     "2026-01-01")
    assert "2025-10-30" not in text and "2026-01-29" in text
    code, text = cli(inst, "earnings", "show", "MSFT")
    assert code == 0 and "no stored earnings" in text


def test_cli_collect_relative_window(inst):
    f = Fetcher()
    code, _ = cli(inst, "earnings", "collect", "AAPL", "--days-back", "10",
                  "--days-ahead", "90", fetcher=f)
    assert code == 0
    assert f.requests[0].params["from"] == "2025-12-26"
    assert f.requests[0].params["to"] == "2026-04-05"


def test_cli_collect_from_a_list(inst):
    cli(inst, "lists", "create", "mine")
    cli(inst, "lists", "add", "mine", "AAPL", "BRK.B")
    f = Fetcher(cal(AAPL_NEXT, BRK_NEXT))
    code, text = cli(inst, "earnings", "collect", "--list", "mine", *WINDOW,
                     fetcher=f)
    assert code == 0, text
    assert f.requests[0].params["symbols"] == "AAPL.US,BRK-B.US"
    assert cli(inst, "earnings", "collect", "--list", "nope", *WINDOW,
               fetcher=Fetcher())[0] == 2
    assert cli(inst, "earnings", "collect", "AAPL", "--list", "mine",
               *WINDOW, fetcher=Fetcher())[0] == 2
    assert cli(inst, "earnings", "collect", *WINDOW,
               fetcher=Fetcher())[0] == 2


def test_cli_collect_failure_exit_code(inst):
    code, text = cli(inst, "earnings", "collect", "AAPL", *WINDOW,
                     fetcher=Fetcher(fail=403))
    assert code == 1 and "403" in text and SECRET not in text


def test_cli_collect_takes_the_writer_lock_and_show_does_not(inst,
                                                             monkeypatch):
    seen = []
    real = dbconfig.open_store

    def spy(instance, clock=None, **kw):
        seen.append(kw.get("writer", False))
        return real(instance, clock, **kw)
    monkeypatch.setattr(dbconfig, "open_store", spy)
    cli(inst, "earnings", "collect", "AAPL", *WINDOW, fetcher=Fetcher())
    cli(inst, "earnings", "show", "AAPL")
    assert seen == [True, False]


# ---- REST ---------------------------------------------------------------
@pytest.fixture
def app(store, clock, tmp_path):
    put(store, mk("2025-10-30", "2025-09-30", est=1.77, act=1.85),
        mk("2026-01-29"), mk("2027-01-28", "2026-12-31"))
    auth = AuthStore(tmp_path / "auth.db", clock)
    secret = auth.create("reader", ["read"], ttl="30d")[1]
    auth.close()
    a = df_api.FeederApp(df_api.FeederContext(store, tmp_path / "auth.db",
                                              clock))
    a.hdr = {"Authorization": f"Bearer {secret}"}
    return a


def test_api_earnings_shape(app):
    r = app.handle("GET", "/v1/earnings?symbol=aapl&from=2025-10-01"
                   "&to=2026-06-30", app.hdr)
    assert r.status == 200, r.body
    b = r.body
    assert b["symbol"] == "AAPL" and b["next_report_date"] == "2026-01-29"
    assert b["from"] == "2025-10-01" and b["to"] == "2026-06-30"
    assert b["quality"] == "official" and b["provider"] == "datafeeder"
    assert [set(i) for i in b["items"]] == [set(df_api.EARNINGS_FIELDS)] * 2
    assert b["items"][0] == {
        "report_date": "2025-10-30", "period_end": "2025-09-30",
        "timing": "after_market", "estimate": 1.77, "actual": 1.85,
        "currency": "USD", "fetched_at": b["items"][0]["fetched_at"],
        "confirmed": True, "moved_to": None}


def test_api_to_defaults_to_366_days_and_is_capped(app):
    r = app.handle("GET", "/v1/earnings?symbol=AAPL&from=2026-01-28",
                   app.hdr)
    assert r.body["to"] == "2027-01-29"
    assert [i["report_date"] for i in r.body["items"]] == [
        "2026-01-29", "2027-01-28"]
    over = app.handle("GET", "/v1/earnings?symbol=AAPL&from=2026-01-01"
                      "&to=2027-01-03", app.hdr)
    assert over.status == 422
    back = app.handle("GET", "/v1/earnings?symbol=AAPL&from=2026-01-01"
                      "&to=2025-01-03", app.hdr)
    assert back.status == 422


@pytest.mark.parametrize("query,status", [
    ("from=2026-01-01", 422), ("symbol=AAPL", 422),
    ("symbol=AAPL&from=2026-1-1", 422), ("symbol=AAPL&from=2026-01-01&x=1",
                                         422),
    ("symbol=ES:FUT:front&from=2026-01-01", 422),
    ("symbol=MSFT&from=2026-01-01", 404)])
def test_api_earnings_refusals(app, query, status):
    r = app.handle("GET", f"/v1/earnings?{query}", app.hdr)
    assert r.status == status and r.body["code"]


def test_api_earnings_is_read_only_and_needs_a_token(app):
    path = "/v1/earnings?symbol=AAPL&from=2026-01-01"
    assert app.handle("POST", path, app.hdr, b"{}").status == 405
    assert app.handle("GET", path, {}).status == 401
    route = [r for r in df_api.ROUTES if r.template == "/v1/earnings"][0]
    assert route.scope == "read" and route.method == "GET"


# ---- MCP ----------------------------------------------------------------
def test_mcp_get_earnings_is_one_get_route():
    import asyncio
    from mcp import Client
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["params"] = dict(request.url.params)
        return httpx.Response(200, json={"symbol": "AAPL", "items": [],
                                         "next_report_date": None})
    rest = mcp_server.RestClient("http://feeder.test", "df_x_" + "b" * 64,
                                 transport=httpx.MockTransport(handler))

    async def go(args):
        async with Client(mcp_server.build_server(rest)) as client:
            return await client.call_tool("get_earnings", args)
    res = asyncio.run(go({"symbol": "AAPL", "from_date": "2026-01-01"}))
    assert not res.is_error
    assert seen == {"path": "/v1/earnings",
                    "params": {"symbol": "AAPL", "from": "2026-01-01"}}
    asyncio.run(go({"symbol": "AAPL", "from_date": "2026-01-01",
                    "to_date": "2026-06-30"}))
    assert seen["params"]["to"] == "2026-06-30"
    bad = asyncio.run(go({"symbol": "AAPL", "from_date": "Jan 1"}))
    assert bad.is_error
    assert mcp_server.BY_NAME["get_earnings"].path == "/v1/earnings"


def test_list_members_are_the_symbols_of_a_list(store):
    lists.create_list(store, "x", None, "", actor="t", reason="t")
    lists.add_members(store, "x", ["AAPL"], actor="t", reason="t")
    assert earnings.list_symbols(store, "x") == ["AAPL"]
    with pytest.raises(ValueError):
        earnings.list_symbols(store, "nope")


# ---- review 2026-11-21: edge cases ---------------------------------------
def test_a_reported_row_is_never_dropped_as_moved(store, clock):
    """Two reports in one fiscal period (a release, then a later report):
    the one that already has an `actual` happened; a later fetch with a
    narrower window that returns only the other must not delete it."""
    put(store, mk("2026-02-10", act=2.4))
    clock.advance(days=40)
    res = put(store, mk("2026-03-15"))
    assert res["moved"] == 0 and res["new"] == 1
    assert [r["report_date"] for r in store.read_earnings("AAPL")] == [
        "2026-02-10", "2026-03-15"]


def test_moved_only_touches_its_own_symbol(store, clock):
    put(store, mk("2026-01-29"), mk("2026-01-29", symbol="MSFT"),
        mk("2026-01-30", symbol="BRK.B"))
    clock.advance(days=1)
    res = put(store, mk("2026-02-03"))
    assert res["moved"] == 1
    assert [r["report_date"] for r in store.read_earnings("MSFT")] == [
        "2026-01-29"]
    assert [r["report_date"] for r in store.read_earnings("BRK.B")] == [
        "2026-01-30"]


def test_two_dates_of_one_period_in_the_same_batch_are_both_kept(store):
    res = put(store, mk("2026-01-29"), mk("2026-02-03"))
    assert res == {"new": 2, "revised": 0, "unchanged": 0, "moved": 0}
    assert len(store.read_earnings("AAPL")) == 2


def test_collect_stores_only_the_requested_window(store, tok, clock):
    """Whatever the provider returns outside from..to (EODHD's history for
    a symbol) is not stored: it was not asked for and must not trigger the
    moved-date rule either."""
    f = Fetcher(cal(AAPL_PAST, AAPL_NEXT))
    res = earnings.collect(["AAPL"], store, prov(tok), f, clock,
                           "2026-01-01", "2026-03-31")
    assert [r["report_date"] for r in store.read_earnings("AAPL")] == [
        "2026-01-29"]
    assert res["new"] == 1 and res["skipped"] == 1


def test_collect_honours_min_interval_between_batches(store, tok, clock,
                                                      monkeypatch):
    monkeypatch.setattr(earnings, "BATCH", 1)
    waits = []
    respx_mock = respx.mock(assert_all_called=False)
    with respx_mock:
        respx_mock.get(URL).respond(json=cal())
        f = HttpFetcher(["eodhd.com"], sleep=waits.append, min_interval=75)
        res = earnings.collect(["AAPL", "MSFT"], store, prov(tok), f, clock,
                               "2026-01-01", "2026-03-31")
    assert res["requests"] == 2 and len(waits) == 1 and waits[0] > 70


def test_next_report_date_uses_the_market_day(store):
    late = FakeClock(datetime(2026, 1, 29, 3, 0, tzinfo=timezone.utc))
    assert earnings.market_today(store, late).isoformat() == "2026-01-28"


def test_api_far_future_from_is_not_a_server_error(app):
    r = app.handle("GET", "/v1/earnings?symbol=AAPL&from=9999-12-01",
                   app.hdr)
    assert r.status == 200, r.body
    assert r.body["to"] == "9999-12-31" and r.body["items"] == []


def test_cli_huge_relative_window_is_a_usage_error(inst):
    f = Fetcher()
    code, text = cli(inst, "earnings", "collect", "AAPL", "--days-back",
                     "0", "--days-ahead", "99999999", fetcher=f)
    assert code == 2 and "error" in text and f.requests == []


def test_cli_show_refuses_a_reversed_window(inst):
    code, text = cli(inst, "earnings", "show", "AAPL", "--from",
                     "2026-03-31", "--to", "2026-01-01")
    assert code == 2 and "error" in text


# ---- AlphaVantageProvider, NasdaqProvider, enrichment merge & calendar API -
AV_SECRET = "av_SECRET_9876543210"
AV_CSV = (
    "symbol,name,reportDate,fiscalDateEnding,estimate,currency,timeOfTheDay\n"
    "AAPL,Apple Inc,2026-01-29,2025-12-31,2.35,USD,after-hours\n"
    "MSFT,Microsoft Corp,2026-01-28,2025-12-31,3.12,USD,after-market\n"
    "BRK-B,Berkshire,2026-02-28,2025-12-31,4.10,USD,pre-market\n"
    "_VIX,VIX Index,2026-01-15,2025-12-31,0,USD,\n"
    "OUT,Outside Window,2026-06-01,2026-03-31,1.00,USD,\n"
    "BAD,Bad Date,29/01/2026,2025-12-31,1.00,USD,\n"
)

NASDAQ_DAY_JSON = {
    "data": {
        "asOf": "Wed, Jan 29, 2026",
        "rows": [
            {
                "symbol": "AAPL",
                "name": "Apple Inc.",
                "time": "time-after-hours",
                "epsForecast": "$2.40",
                "noOfEsts": "18",
                "marketCap": "$3,450,000,000,000",
                "fiscalQuarterEnding": "Dec/2025",
            },
            {
                "symbol": "SMCI",
                "name": "Super Micro",
                "time": "time-pre-market",
                "epsForecast": "($0.15)",
                "noOfEsts": 7,
                "marketCap": "$12.5B",
                "fiscalQuarterEnding": "Nov/2026",
            },
            {
                "symbol": "TINY",
                "name": "Tiny Co",
                "time": "time-not-supplied",
                "epsForecast": "N/A",
                "noOfEsts": "N/A",
                "marketCap": "$450M",
                "fiscalQuarterEnding": "Feb/2024",
            },
            {
                "symbol": "_VIX",
                "name": "Index",
                "time": "time-not-supplied",
                "epsForecast": "N/A",
                "noOfEsts": "0",
                "marketCap": "N/A",
                "fiscalQuarterEnding": "Dec/2025",
            },
        ],
    }
}


@pytest.fixture
def av_tok(tmp_path):
    p = tmp_path / "secrets" / "alphavantage.token"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(AV_SECRET + "\n")
    os.chmod(p, 0o600)
    return p


def test_alphavantage_token_and_request_never_leak_secret(av_tok, tmp_path):
    from datafeeder.providers import AlphaVantageProvider, read_alphavantage_token

    missing = tmp_path / "secrets" / "missing.token"
    with pytest.raises(FeedError, match="missing.token"):
        read_alphavantage_token(missing)

    open_tok = tmp_path / "secrets" / "open_av.token"
    open_tok.write_text(AV_SECRET + "\n")
    os.chmod(open_tok, 0o644)
    with pytest.raises(FeedError, match="chmod 600") as exc:
        read_alphavantage_token(open_tok)
    assert AV_SECRET not in str(exc.value)

    p = AlphaVantageProvider(token_file=av_tok)
    req = p.earnings_calendar_request("2026-01-01", "2026-03-31")
    assert req.url == "https://www.alphavantage.co/query"
    assert req.params == {"function": "EARNINGS_CALENDAR", "horizon": "3month"}
    assert req.secret_params == {"apikey": AV_SECRET}
    assert AV_SECRET not in repr(req) and AV_SECRET not in req.url
    for fn in (p.bars_request, p.parse_bars, p.quote_request, p.parse_quote):
        with pytest.raises(FeedError, match="earnings calendar only"):
            fn("AAPL")


def test_alphavantage_csv_parsing_and_timing_mapping(av_tok):
    from datafeeder.providers import AlphaVantageProvider, earnings_timing

    assert earnings_timing("after-close") == "after_market"
    assert earnings_timing("after-hours") == "after_market"
    assert earnings_timing("pre-market") == "before_market"
    assert earnings_timing("before-open") == "before_market"
    assert earnings_timing("time-after-hours") == "after_market"
    assert earnings_timing("time-pre-market") == "before_market"
    assert earnings_timing("time-not-supplied") == "unknown"

    p = AlphaVantageProvider(token_file=av_tok)
    rows_all, skipped_all = p.parse_earnings("\ufeff" + AV_CSV, None)
    assert skipped_all == 2  # _VIX and BAD
    by_sym = {r["symbol"]: r for r in rows_all}
    assert set(by_sym) == {"AAPL", "MSFT", "BRK-B", "OUT"}
    assert by_sym["AAPL"] == {
        "symbol": "AAPL",
        "report_date": "2026-01-29",
        "period_end": "2025-12-31",
        "timing": "after_market",
        "currency": "USD",
        "estimate": 2.35,
        "actual": None,
        "market_cap": None,
        "num_estimates": None,
    }
    assert by_sym["BRK-B"]["timing"] == "before_market"

    codes = p.earnings_codes(["AAPL", "BRK.B"])
    rows_sub, skipped_sub = p.parse_earnings(AV_CSV, codes)
    assert [r["symbol"] for r in rows_sub] == ["AAPL", "BRK.B"]
    assert skipped_sub == 4

    for bad_csv in ("", '{"Note": "rate limit"}', "<html>", "col1,col2\n1,2"):
        with pytest.raises(FeedError, match="unreadable alphavantage"):
            p.parse_earnings(bad_csv, None)


@respx.mock
def test_alphavantage_collect_and_collect_calendar_and_error_scrubbing(
    store, av_tok, clock, inst,
):
    from datafeeder.providers import AlphaVantageProvider

    p = AlphaVantageProvider(token_file=av_tok)
    respx.get("https://www.alphavantage.co/query").respond(200, text=AV_CSV)
    f = HttpFetcher(["www.alphavantage.co"], sleep=lambda s: None)

    r1 = earnings.collect(
        ["AAPL", "BRK.B"], store, p, f, clock, "2026-01-01", "2026-03-31",
    )
    assert r1["requests"] == 1 and r1["new"] == 2 and r1["errors"] == []
    assert r1["symbols_with_rows"] == ["AAPL", "BRK.B"]

    r2 = earnings.collect_calendar(
        store, p, f, clock, "2026-01-01", "2026-03-31",
    )
    assert r2["requests"] == 1 and r2["new"] == 2  # MSFT + BRK-B
    assert r2["unchanged"] == 1  # AAPL
    assert r2["symbols_count"] == 3
    assert store.read_earnings("OUT") == []

    # HTTP error never leaks the token
    respx.get("https://www.alphavantage.co/query").respond(500, text="err")
    r_err = earnings.collect_calendar(
        store, p, f, clock, "2026-01-01", "2026-03-31",
    )
    assert r_err["errors"] and AV_SECRET not in " ".join(r_err["errors"])

    # CLI: datafeeder earnings collect --all --provider alphavantage
    av_file = inst.secrets_dir / "alphavantage.token"
    av_file.write_text(AV_SECRET + "\n")
    os.chmod(av_file, 0o600)
    providers.set_secrets_dir(inst.secrets_dir)
    respx.get("https://www.alphavantage.co/query").respond(200, text=AV_CSV)
    code, text = cli(
        inst, "earnings", "collect", "--all", "--provider", "alphavantage",
        "--from", "2026-01-01", "--to", "2026-03-31", "--json", fetcher=f,
    )
    assert code == 0 and AV_SECRET not in text
    rep = json.loads(text)
    assert rep["provider"] == "alphavantage" and rep["symbols_count"] == 3


def test_nasdaq_parsing_helpers_and_response():
    from datafeeder.providers import (
        NasdaqProvider,
        parse_eps_forecast,
        parse_fiscal_period_end,
        parse_market_cap,
    )

    assert parse_market_cap("$1,234,567,890") == 1234567890.0
    assert parse_market_cap("$12.5B") == 12.5e9
    assert parse_market_cap("$450M") == 450e6
    assert parse_market_cap("$2.5T") == 2.5e12
    assert parse_market_cap("$800K") == 800e3
    assert parse_market_cap("N/A") is None
    assert parse_market_cap("0") is None
    assert parse_market_cap(-5) is None

    assert parse_eps_forecast("$2.40") == 2.40
    assert parse_eps_forecast("($0.15)") == -0.15
    assert parse_eps_forecast("-$0.15") == -0.15
    assert parse_eps_forecast("N/A") is None
    assert parse_eps_forecast("--") is None

    assert parse_fiscal_period_end("Dec/2025") == "2025-12-31"
    assert parse_fiscal_period_end("Nov/2026") == "2026-11-30"
    assert parse_fiscal_period_end("Feb/2024") == "2024-02-29"
    assert parse_fiscal_period_end("2025-09-30") == "2025-09-30"
    assert parse_fiscal_period_end("bad") is None

    p = NasdaqProvider()
    req = p.earnings_day_request("2026-01-29")
    assert req.url == "https://api.nasdaq.com/api/calendar/earnings"
    assert req.params == {"date": "2026-01-29"}
    rows, skipped = p.parse_earnings(json.dumps(NASDAQ_DAY_JSON), None)
    assert skipped == 1  # _VIX skipped
    by_sym = {r["symbol"]: r for r in rows}
    assert by_sym["AAPL"] == {
        "symbol": "AAPL",
        "report_date": "2026-01-29",
        "period_end": "2025-12-31",
        "timing": "after_market",
        "currency": "USD",
        "estimate": 2.40,
        "actual": None,
        "market_cap": 3450000000000.0,
        "num_estimates": 18,
    }
    assert by_sym["SMCI"]["estimate"] == -0.15
    assert by_sym["SMCI"]["market_cap"] == 12.5e9
    assert by_sym["SMCI"]["num_estimates"] == 7
    assert by_sym["SMCI"]["period_end"] == "2026-11-30"
    assert by_sym["SMCI"]["timing"] == "before_market"
    assert by_sym["TINY"]["estimate"] is None
    assert by_sym["TINY"]["num_estimates"] is None
    assert by_sym["TINY"]["market_cap"] == 450e6
    assert by_sym["TINY"]["period_end"] == "2024-02-29"
    assert by_sym["TINY"]["timing"] == "unknown"

    # Null rows when data.asOf is present means empty day, not error
    empty_day = {"data": {"asOf": "Sun, Jan 25, 2026", "rows": None}}
    assert p.parse_earnings(json.dumps(empty_day), None,
                            report_date="2026-01-25") == ([], 0)
    with pytest.raises(FeedError, match="unreadable nasdaq"):
        p.parse_earnings('{"data": {}}', None, report_date="2026-01-25")


@respx.mock
def test_nasdaq_collect_calendar_and_cli(store, clock, inst):
    from datafeeder.providers import NasdaqProvider

    def handler(request):
        d = request.url.params.get("date")
        if d == "2026-01-29":
            return httpx.Response(200, json=NASDAQ_DAY_JSON)
        return httpx.Response(200, json={"data": {"asOf": d, "rows": []}})

    respx.get("https://api.nasdaq.com/api/calendar/earnings").mock(
        side_effect=handler,
    )
    f = HttpFetcher(["api.nasdaq.com"], sleep=lambda s: None)
    p = NasdaqProvider()
    res = earnings.collect_calendar(
        store, p, f, clock, "2026-01-28", "2026-01-29",
    )
    assert res["requests"] == 2 and res["new"] == 3 and res["errors"] == []
    assert res["symbols_count"] == 3

    code, text = cli(
        inst, "earnings", "collect", "--all", "--provider", "nasdaq",
        "--from", "2026-01-28", "--to", "2026-01-29", "--json", fetcher=f,
    )
    assert code == 0
    rep = json.loads(text)
    assert rep["provider"] == "nasdaq" and rep["new"] == 3
    code2, text2 = cli(
        inst, "earnings", "collect", "--all", "--provider", "nasdaq",
        "--from", "2026-01-28", "--to", "2026-01-29", "--json", fetcher=f,
    )
    assert code2 == 0 and json.loads(text2)["unchanged"] == 3


def test_enrichment_merge_between_alphavantage_and_nasdaq(store, clock):
    # First collect from Alpha Vantage (has timing, estimate, period_end,
    # currency, but market_cap=None and num_estimates=None)
    av_row = {
        "symbol": "AAPL",
        "report_date": "2026-01-29",
        "period_end": "2025-12-31",
        "timing": "after_market",
        "currency": "USD",
        "estimate": 2.35,
        "actual": None,
        "market_cap": None,
        "num_estimates": None,
    }
    assert store.earnings_write([av_row], "alphavantage")["new"] == 1

    # Enrich with Nasdaq (adds market_cap & num_estimates, even if timing is
    # unknown or period_end is None)
    nq_row = {
        "symbol": "AAPL",
        "report_date": "2026-01-29",
        "period_end": None,
        "timing": "unknown",
        "currency": None,
        "estimate": None,
        "actual": None,
        "market_cap": 3.45e12,
        "num_estimates": 18,
    }
    assert store.earnings_write([nq_row], "nasdaq")["revised"] == 1
    row1 = store.read_earnings("AAPL")[0]
    assert row1["market_cap"] == 3.45e12
    assert row1["num_estimates"] == 18
    assert row1["estimate"] == 2.35
    assert row1["period_end"] == "2025-12-31"
    assert row1["timing"] == "after_market"
    assert row1["currency"] == "USD"
    assert row1["provider"] == "nasdaq"

    # Re-collecting Alpha Vantage (where market_cap and num_estimates are None)
    # must NOT wipe the enriched market_cap or num_estimates back to None!
    assert store.earnings_write([av_row], "alphavantage")["revised"] == 1
    row2 = store.read_earnings("AAPL")[0]
    assert row2["market_cap"] == 3.45e12
    assert row2["num_estimates"] == 18
    assert row2["estimate"] == 2.35
    assert row2["period_end"] == "2025-12-31"
    assert row2["timing"] == "after_market"
    assert row2["provider"] == "alphavantage"


def test_api_and_cli_earnings_calendar_endpoint(app, store, inst):
    store.earnings_write([
        {
            "symbol": "NVDA",
            "report_date": "2026-02-18",
            "period_end": "2026-01-31",
            "timing": "after_market",
            "currency": "USD",
            "estimate": 0.85,
            "actual": None,
            "market_cap": 3.1e12,
            "num_estimates": 24,
        },
    ], "nasdaq")

    r = app.handle(
        "GET", "/v1/earnings/calendar?from=2026-01-01&to=2026-03-01", app.hdr,
    )
    assert r.status == 200, r.body
    b = r.body
    assert b["from"] == "2026-01-01" and b["to"] == "2026-03-01"
    assert b["count"] == 2
    assert set(b["providers"]) == {"eodhd", "nasdaq"}
    assert b["quality"] == "unofficial"  # worst of official + unofficial
    assert [i["symbol"] for i in b["items"]] == ["AAPL", "NVDA"]
    assert all(
        set(i) == set(df_api.EARNINGS_CALENDAR_FIELDS) for i in b["items"]
    )
    nvda = b["items"][1]
    assert nvda["market_cap"] == 3.1e12 and nvda["num_estimates"] == 24

    # limit parameter
    r_lim = app.handle(
        "GET", "/v1/earnings/calendar?from=2026-01-01&to=2026-03-01&limit=1",
        app.hdr,
    )
    assert r_lim.status == 200 and r_lim.body["count"] == 1

    # Validation errors: missing from/to, from > to, > 93 days range, bad limit
    for bad_q in (
        "from=2026-01-01",
        "to=2026-01-15",
        "from=2026-02-01&to=2026-01-01",
        "from=2026-01-01&to=2026-04-05",  # 94 days > 93
        "from=2026-01-01&to=2026-02-01&limit=0",
        "from=2026-01-01&to=2026-02-01&limit=5001",
        "from=2026-01-01&to=2026-02-01&extra=1",
    ):
        resp = app.handle("GET", f"/v1/earnings/calendar?{bad_q}", app.hdr)
        assert resp.status == 422, (bad_q, resp.body)

    # Auth and method checks
    path = "/v1/earnings/calendar?from=2026-01-01&to=2026-02-01"
    assert app.handle("GET", path, {}).status == 401
    assert app.handle("POST", path, app.hdr, b"{}").status == 405

    # CLI: datafeeder earnings calendar --from ... --to ... --json
    cli(inst, "earnings", "collect", "AAPL", *WINDOW, fetcher=Fetcher())
    c_cal, t_cal = cli(
        inst, "earnings", "calendar", "--from", "2026-01-01",
        "--to", "2026-03-01", "--json",
    )
    assert c_cal == 0
    cal_data = json.loads(t_cal)
    assert cal_data["count"] == 1
    assert cal_data["items"][0]["symbol"] == "AAPL"
    assert cli(
        inst, "earnings", "calendar", "--from", "2026-01-01",
        "--to", "2026-03-01", "--limit", "0",
    )[0] == 2

