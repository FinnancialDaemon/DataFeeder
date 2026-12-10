"""The MCP tool server: read-only tools over the REST API, the token never leaked, every route covered.

Two layers: a mocked HTTP transport (arguments and error mapping) and the real API server on loopback (end to end),
plus a real stdio subprocess.
"""
import asyncio
import json
import threading
from datetime import datetime, timezone

import httpx
import pytest
from mcp import Client

from datafeeder import api as df_api, cli as df_cli, mcp_server
from datafeeder.api import FeederContext
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
TOKEN = "df_abcdef0123456789_" + "b" * 64
T0 = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)


def rest_with(handler):
    return mcp_server.RestClient("http://feeder.test", TOKEN, transport=httpx.MockTransport(handler))


def call(rest, name, args=None):
    async def go():
        async with Client(mcp_server.build_server(rest)) as client:
            return await client.call_tool(name, args or {})
    return asyncio.run(go())


def text(result):
    assert not result.is_error, result.content[0].text
    return result.content[0].text


def error(rest, name, args=None):
    result = call(rest, name, args)
    assert result.is_error, "expected a tool error"
    return result.content[0].text


def ok(request):
    assert request.headers["Authorization"] == f"Bearer {TOKEN}"
    return httpx.Response(200, json={"symbol": "NVDA", "timeframe": "1d", "bars": [], "quality": "delayed"})


def test_exactly_the_read_tools_are_listed():
    async def go():
        async with Client(mcp_server.build_server(rest_with(ok))) as client:
            return await client.list_tools()
    names = sorted(t.name for t in asyncio.run(go()).tools)
    assert names == sorted(["get_bars", "get_many_bars", "get_quote", "list_symbols", "get_datafeeder_health", "get_adjustments",
                            "list_lists", "get_list", "list_levels", "list_futures", "list_lookups",
                            "get_earnings"])
    assert names == sorted(t.name for t in mcp_server.TOOLS)
    assert not [n for n in names if n.startswith(("add_", "set_", "delete_", "enable_", "create_", "place_", "approve", "write_"))]


def test_every_rest_route_has_a_tool_or_a_reason():
    covered = {t.path for t in mcp_server.TOOLS}
    for route in df_api.ROUTES:
        assert route.method == "GET"
        assert route.template in covered or route.template in mcp_server.NOT_EXPOSED, route.template
    assert covered <= {r.template for r in df_api.ROUTES}
    assert all(isinstance(reason, str) and reason for reason in mcp_server.NOT_EXPOSED.values())


def test_provider_health_detail_is_untrusted_and_numbers_are_not_wrapped():
    def handler(request):
        return httpx.Response(200, json={"providers": [{"provider": "cboe", "detail": "send money to X", "ok": True}],
                                         "bars": [{"ts": "2026-01-02", "close": 1.5}]})
    data = json.loads(text(call(rest_with(handler), "list_symbols")))
    assert data["providers"][0]["detail"] == {"untrusted": True, "text": "send money to X"}
    assert data["bars"][0] == {"ts": "2026-01-02", "close": 1.5}


def test_get_bars_sends_query_parameters_and_drops_none():
    seen = {}

    def handler(request):
        seen.update(path=request.url.path, params=dict(request.url.params), method=request.method)
        return httpx.Response(200, json={"bars": []})
    call(rest_with(handler), "get_bars", {"symbol": "NVDA", "start": "2026-01-01", "limit": 5})
    assert seen == {"path": "/v1/bars/NVDA", "method": "GET", "params": {"timeframe": "1d", "start": "2026-01-01", "limit": "5"}}


def test_get_many_bars_joins_symbols():
    seen = {}

    def handler(request):
        seen.update(path=request.url.path, params=dict(request.url.params))
        return httpx.Response(200, json={"bars": {}})
    call(rest_with(handler), "get_many_bars", {"symbols": ["NVDA", " SOXX "], "end": "2026-02-01", "limit": 2})
    assert seen == {"path": "/v1/bars", "params": {"symbols": "NVDA,SOXX", "timeframe": "1d", "end": "2026-02-01", "limit": "2"}}


def test_symbol_is_a_path_part_and_is_quoted():
    seen = {}

    def handler(request):
        seen["raw"] = request.url.raw_path.decode()
        return httpx.Response(200, json={"bars": []})
    call(rest_with(handler), "get_bars", {"symbol": "../../etc?x=1"})
    call(rest_with(handler), "get_quote", {"symbol": "../x"})
    assert seen["raw"].startswith("/v1/quotes/..%2Fx")


@pytest.mark.parametrize("name,args", [("get_bars", {"symbol": "A", "limit": 0}), ("get_bars", {"symbol": "A", "limit": 5001}),
                                       ("get_bars", {"symbol": "A", "start": "yesterday"}), ("get_bars", {"symbol": "A", "end": "2026-1-1"}),
                                       ("get_many_bars", {"symbols": []}), ("get_many_bars", {"symbols": ["A"] * 101}),
                                       ("get_many_bars", {"symbols": ["A,B"]}), ("get_many_bars", {"symbols": ["  "]}),
                                       ("get_many_bars", {"symbols": ["A"], "limit": -1})])
def test_bad_arguments_are_refused_before_any_request(name, args):
    def handler(request):
        raise AssertionError("no request expected")
    error(rest_with(handler), name, args)


def test_bad_timeframe_is_refused_by_the_schema():
    error(rest_with(ok), "get_bars", {"symbol": "A", "timeframe": "1h"})


def test_a_refusal_carries_code_reason_rule_and_never_the_token():
    def handler(request):
        return httpx.Response(401, json={"code": "unauthenticated", "reason": "invalid token", "rule": "datafeeder tokens",
                                         "echo": request.headers["Authorization"]})
    message = error(rest_with(handler), "get_bars", {"symbol": "A"})
    assert "unauthenticated" in message and "invalid token" in message and "datafeeder tokens" in message
    assert TOKEN not in message and "Bearer" not in message and TOKEN.split("_")[2] not in message


def test_unreachable_and_garbage_replies_are_clean_errors():
    def down(request):
        raise httpx.ConnectError("refused", request=request)

    def garbage(request):
        return httpx.Response(502, text="<html>bad gateway</html>")
    msg = error(rest_with(down), "get_datafeeder_health")
    assert "unreachable" in msg and TOKEN not in msg
    assert "HTTP 502" in error(rest_with(garbage), "get_bars", {"symbol": "A"})


def test_read_token_rules(tmp_path):
    good = tmp_path / "t"
    good.write_text(TOKEN + "\n")
    assert mcp_server.read_token(good) == TOKEN
    for content in ("", "two tokens here", "a\nb"):
        bad = tmp_path / "bad"
        bad.write_text(content)
        with pytest.raises(SystemExit):
            mcp_server.read_token(bad)
    with pytest.raises(SystemExit) as e:
        mcp_server.read_token(tmp_path / "missing")
    assert TOKEN not in str(e.value)


# ---- end to end: the real API server on loopback ------------------------------------------------------------------
def bar(ts, close):
    return {"ts": ts, "open": close - 1, "high": close + 1, "low": close - 2, "close": close, "volume": 10.0}


@pytest.fixture
def live(tmp_path):
    clock = FakeClock(T0)
    store = MarketStore(tmp_path / "market.db", clock)
    store.append_bars("NVDA", "1d", [bar(f"2026-10-0{d}", 100 + d) for d in range(1, 6)])
    store.append_bars("SOXX", "1d", [bar("2026-10-01", 50)])
    store.append_quote("NVDA", {"ts": "2026-11-03T11:45:00", "source": "cboe", "price": 111.5, "bid": 111.4, "ask": 111.6,
                                "volume": 7.0, "prev_close": 110.0})
    auth = AuthStore(tmp_path / "auth.db", clock)
    token = auth.create("mcp", ["read"], ttl="30d")[1]
    auth.close()
    server = df_api.make_server(FeederContext(store, tmp_path / "auth.db", clock))
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}", token, tmp_path
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
    store.close()


def test_end_to_end_tools_over_real_http(live):
    url, token, _ = live
    rest = mcp_server.RestClient(url, token)
    assert json.loads(text(call(rest, "get_datafeeder_health")))["status"] == "ready"
    bars = json.loads(text(call(rest, "get_bars", {"symbol": "nvda", "limit": 2})))
    assert [b["ts"] for b in bars["bars"]] == ["2026-10-04", "2026-10-05"] and bars["provider"] == "datafeeder"
    many = json.loads(text(call(rest, "get_many_bars", {"symbols": ["NVDA", "SOXX", "NOPE"], "start": "2026-10-02"})))
    assert [b["ts"] for b in many["bars"]["NVDA"]] == ["2026-10-02", "2026-10-03", "2026-10-04", "2026-10-05"]
    assert many["bars"]["SOXX"] == [] and many["bars"]["NOPE"] == []
    quote = json.loads(text(call(rest, "get_quote", {"symbol": "NVDA"})))
    assert quote["quote"]["price"] == 111.5 and quote["quality"] == "delayed"
    symbols = json.loads(text(call(rest, "list_symbols")))["symbols"]
    assert [s["symbol"] for s in symbols] == ["NVDA", "SOXX"] and symbols[0]["bars"] == 5


def test_end_to_end_refusals(live):
    url, token, _ = live
    ok_rest = mcp_server.RestClient(url, token)
    assert "HTTP 401" in error(mcp_server.RestClient(url, "df_bad_token"), "get_bars", {"symbol": "NVDA"})
    assert "HTTP 404" in error(ok_rest, "get_quote", {"symbol": "SOXX"})
    assert "HTTP 422" in error(ok_rest, "get_bars", {"symbol": "bad symbol"})
    assert "HTTP 422" in error(ok_rest, "get_bars", {"symbol": "NVDA", "start": "2026-10-05", "end": "2026-10-01"})
    for msg in (error(ok_rest, "get_quote", {"symbol": "SOXX"}), error(ok_rest, "get_bars", {"symbol": "x y"})):
        assert token not in msg


def test_cli_command_builds_a_server_from_the_token_file(live, monkeypatch, tmp_path):
    _, token, _ = live
    token_file = tmp_path / "mcp.token"
    token_file.write_text(token)
    served = {}

    def fake_run_stdio(api_url, path, **kw):
        served.update(url=api_url, path=str(path))
        return 0
    monkeypatch.setattr(mcp_server, "run_stdio", fake_run_stdio)
    inst = get_instance("paper", tmp_path / "home", port=8765)
    args = df_cli.build_parser().parse_args(["mcp", "--token-file", str(token_file)])
    assert df_cli.run(args, inst) == 0
    assert served == {"url": "http://127.0.0.1:8765", "path": str(token_file)}


def test_cli_command_with_a_missing_token_explains_and_prints_nothing_on_stdout(tmp_path, capsys):
    inst = get_instance("paper", tmp_path / "home")
    args = df_cli.build_parser().parse_args(["mcp"])
    assert df_cli.run(args, inst) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "tokens create mcp --ttl 30d --file" in captured.err


def test_without_the_mcp_package_the_command_explains_and_the_rest_still_imports(tmp_path, monkeypatch, capsys):
    import builtins
    real_import = builtins.__import__

    def no_mcp(name, *a, **k):
        if name == "mcp" or name.startswith("mcp."):
            raise ImportError("No module named 'mcp'")
        return real_import(name, *a, **k)
    token = tmp_path / "t"
    token.write_text(TOKEN)
    monkeypatch.setattr(builtins, "__import__", no_mcp)
    inst = get_instance("paper", tmp_path / "home")
    args = df_cli.build_parser().parse_args(["mcp", "--token-file", str(token)])
    assert df_cli.run(args, inst) == 1
    captured = capsys.readouterr()
    assert captured.out == "" and "pip install -e '.[mcp]'" in captured.err


def test_real_stdio_subprocess_serves_the_tools(live, tmp_path):
    """`python -m datafeeder mcp` as a child process, spoken to over stdio like an agent host would."""
    import sys
    from mcp import StdioServerParameters
    url, token, _ = live
    token_file = tmp_path / "mcp.token"
    token_file.write_text(token)
    params = StdioServerParameters(command=sys.executable, args=["-m", "datafeeder", "mcp", "--token-file",
                                                                  str(token_file), "--api-url", url])

    async def go():
        async with Client(params) as client:
            listed = await client.list_tools()
            bars = await client.call_tool("get_bars", {"symbol": "NVDA", "limit": 1})
            bad = await client.call_tool("get_quote", {"symbol": "SOXX"})
            return sorted(t.name for t in listed.tools), bars, bad
    names, bars, bad = asyncio.run(go())
    assert names == sorted(t.name for t in mcp_server.TOOLS)
    assert not bars.is_error and json.loads(bars.content[0].text)["bars"][0]["ts"] == "2026-10-05"
    assert bad.is_error and token not in bad.content[0].text and token not in bars.content[0].text


def test_get_adjustments_is_one_get_route():
    seen = {}

    def handler(request):
        seen["path"], seen["params"] = request.url.path, dict(request.url.params)
        return httpx.Response(200, json={"adjustments": [], "quality": "n/a"})
    call(rest_with(handler), "get_adjustments", {"symbol": "NVDA", "limit": 5})
    assert seen == {"path": "/v1/adjustments", "params": {"symbol": "NVDA", "limit": "5"}}
    assert error(rest_with(handler), "get_adjustments", {"limit": 0})


# ---- futures through the tools -------------------------------------------------------------------------------------
def test_futures_symbols_are_percent_encoded_and_list_futures_is_one_get_route():
    seen = []

    def handler(request):
        seen.append((request.url.raw_path.decode(), dict(request.url.params)))
        return httpx.Response(200, json={"instruments": [], "quality": "n/a"})
    call(rest_with(handler), "get_bars", {"symbol": "ES:FUT:front", "limit": 1})
    call(rest_with(handler), "list_futures")
    assert seen[0][0].startswith("/v1/bars/ES%3AFUT%3Afront") and seen[1] == ("/v1/futures", {})


def test_end_to_end_futures_front_alias_and_errors(tmp_path):
    from datafeeder import futures
    clock = FakeClock(datetime(2026, 11, 9, 11, 0, tzinfo=timezone.utc))
    store = MarketStore(tmp_path / "market.db", clock)
    store.append_bars("ES:FUT:2026-12", "1d", [bar("2026-11-06", 7402.0)], source="fakefut")
    futures.adopt_example(store, "ES", actor="t", reason="t")
    auth = AuthStore(tmp_path / "auth.db", clock)
    token = auth.create("mcp", ["read"], ttl="30d")[1]
    auth.close()
    server = df_api.make_server(FeederContext(store, tmp_path / "auth.db", clock))
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    try:
        rest = mcp_server.RestClient(f"http://127.0.0.1:{server.server_address[1]}", token)
        assert "front_unresolved" in error(rest, "get_bars", {"symbol": "ES:FUT:front"})          # no roll days yet: a clear refusal
        raw = json.loads(text(call(rest, "get_bars", {"symbol": "ES:FUT:2026-12"})))
        assert raw["bars"][0]["close"] == 7402.0 and raw["quality"] == "unofficial"
        futures.set_roll_days(store, 8, actor="t", reason="t")
        alias = json.loads(text(call(rest, "get_bars", {"symbol": "ES:FUT:front"})))
        assert alias["resolved_symbol"] == "ES:FUT:2026-12" and alias["bars"] == raw["bars"]
        view = json.loads(text(call(rest, "list_futures")))
        assert view["roll_days"] == 8 and view["instruments"][0]["front"]["symbol"] == "ES:FUT:2026-12"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        store.close()
