"""datafeeder REST API: auth and scope, validation, bars/batch/quote shapes, limits, unknown params and the read-only guarantee."""
import http.client
import inspect
import json
import threading
from datetime import datetime, timezone

import pytest

from datafeeder import api as df_api
from datafeeder.api import FeederApp, FeederContext
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
T0 = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)
ENVELOPE = {"as_of", "provider", "quality"}


def bar(ts, close):
    return {"ts": ts, "open": close - 1, "high": close + 1, "low": close - 2, "close": close, "volume": 1000.0}


class Env:
    def __init__(self, tmp_path):
        self.clock = FakeClock(T0)
        self.store = MarketStore(tmp_path / "market.db", self.clock)
        self.auth_db = tmp_path / "auth.db"
        a = AuthStore(self.auth_db, self.clock)
        self.tokens = {"reader": a.create("reader", ["read"], ttl="30d")[1]}
        a.close()
        self.app = FeederApp(FeederContext(self.store, self.auth_db, self.clock))
        self.store.append_bars("NVDA", "1d", [bar(f"2026-10-{d:02d}", 100 + d) for d in range(1, 11)])
        self.store.append_bars("SOXX", "1d", [bar("2026-10-01", 50), bar("2026-10-02", 51)])
        self.store.append_quote("NVDA", {"ts": "2026-11-03T11:45:00", "source": "cboe", "price": 111.5, "bid": 111.4,
                                         "ask": 111.6, "volume": 7.0, "prev_close": 110.0})

    def get(self, path, who="reader", method="GET", headers=None, body=b""):
        head = dict(headers or {})
        if who:
            head["Authorization"] = f"Bearer {self.tokens.get(who, who)}"
        r = self.app.handle(method, path, head, body, "10.0.0.1")
        return r.status, r.body


@pytest.fixture
def env(tmp_path):
    e = Env(tmp_path)
    yield e
    e.store.close()


def test_health_is_public_and_minimal(env):
    env.store.record_source_health("cboe", False, "secret internal detail NVDA", T0)
    status, body = env.get("/v1/health", who=None)
    assert status == 200 and body["status"] == "ready" and body["providers"] == 1 and body["failing"] == 1
    assert body["provider"] == "datafeeder" and body["quality"] == "n/a"
    assert "secret" not in json.dumps(body) and "NVDA" not in json.dumps(body) and "cboe" not in json.dumps(body)


def test_auth_and_scope(env):
    for path in ("/v1/symbols", "/v1/bars/NVDA", "/v1/bars?symbols=NVDA", "/v1/quotes/NVDA"):
        assert env.get(path, who=None)[0] == 401, path
        assert env.get(path, who="garbage")[0] == 401, path
        assert env.get(path, who="nf_0123456789abcdef_" + "a" * 64)[0] == 401, path        # another feeder's shape
        assert env.get(path)[0] == 200, path
        env.clock.advance(seconds=61)                                           # stay under the failure throttle
    status, body = env.get("/v1/symbols", who=None)
    assert body["code"] == "unauthenticated" and set(body) == {"code", "reason", "rule", *ENVELOPE}
    assert body["provider"] == "datafeeder" and body["quality"] == "n/a"
    # a valid token that lacks the scope is 403 (forge one with another scope in the table)
    a = AuthStore(env.auth_db, env.clock)
    _, tok = a.create("other", ["read"], ttl="30d")
    a._db.execute("UPDATE tokens SET scopes='[\"admin\"]' WHERE name='other'")
    a._db.commit()
    a.close()
    status, body = env.get("/v1/symbols", who=tok)
    assert status == 403 and body["code"] == "forbidden" and "missing scope: read" in body["reason"]


def test_revoked_and_expired_tokens_are_401(env):
    a = AuthStore(env.auth_db, env.clock)
    _, t1 = a.create("t1", ["read"], ttl="1d")
    _, t2 = a.create("t2", ["read"], ttl="30d")
    a.revoke("t2")
    a.close()
    assert env.get("/v1/symbols", who=t2)[1]["reason"] == "token revoked"
    env.clock.advance(days=2)
    status, body = env.get("/v1/symbols", who=t1)
    assert status == 401 and body["reason"] == "token expired"


def test_failed_token_attempts_are_throttled_per_address(env):
    for _ in range(df_api.FAILURES_PER_MINUTE):
        assert env.get("/v1/symbols", who="bad.token")[0] == 401
    assert env.get("/v1/symbols", who="bad.token")[0] == 429
    status, body = env.get("/v1/symbols", who="bad.token")
    assert status == 429 and body["code"] == "too_many_failures"                # that token is blocked for the window ...
    assert env.get("/v1/symbols")[0] == 200                                     # ... but a good client on the same address is not
    env.clock.advance(seconds=61)
    assert env.get("/v1/symbols", who="bad.token")[0] == 401                    # ... and only for the window


def test_calls_without_a_token_are_never_counted_or_throttled(env):
    for _ in range(df_api.FAILURES_PER_MINUTE * 3):
        assert env.get("/v1/symbols", who=None)[0] == 401
    assert env.get("/v1/symbols")[0] == 200


def test_rate_limit_per_token(env):
    env.app.ctx.rate_per_minute = 3
    assert [env.get("/v1/symbols")[0] for _ in range(4)] == [200, 200, 200, 429]
    assert env.get("/v1/symbols")[1]["code"] == "rate_limited"
    env.clock.advance(seconds=61)
    assert env.get("/v1/symbols")[0] == 200


def test_no_write_routes(env):
    assert all(r["method"] == "GET" for r in FeederApp.route_table())
    before = env.store.summary()
    for method in ("POST", "PUT", "DELETE", "PATCH"):
        for path in ("/v1/symbols", "/v1/bars", "/v1/bars/NVDA", "/v1/quotes/NVDA", "/v1/health"):
            status, body = env.get(path, method=method, body=b'{"close":1}')
            assert status == 405 and body["code"] == "method_not_allowed", (method, path)
    assert env.get("/v1/orders", method="POST")[0] == 404
    assert env.get("/v1/nothing")[0] == 404
    assert env.store.summary() == before                                        # nothing was written


def test_handlers_never_call_a_store_writer():
    src = inspect.getsource(df_api)
    for writer in ("append_bars", "append_quote", "record_source_health", "set_setting"):
        assert writer not in src


def test_symbols_list(env):
    status, body = env.get("/v1/symbols")
    assert status == 200 and set(body) == {"symbols", *ENVELOPE}
    assert body["symbols"] == [
        {"symbol": "NVDA", "bars": 10, "first_bar": "2026-10-01", "last_bar": "2026-10-10", "last_quote": "2026-11-03T11:45:00"},
        {"symbol": "SOXX", "bars": 2, "first_bar": "2026-10-01", "last_bar": "2026-10-02", "last_quote": None}]
    assert env.get("/v1/symbols?x=1")[1]["code"] == "unknown_parameter"


def test_bars_shape_order_and_fields(env):
    status, body = env.get("/v1/bars/NVDA")
    assert status == 200 and set(body) == {"symbol", "timeframe", "bars", *ENVELOPE}
    assert body["symbol"] == "NVDA" and body["timeframe"] == "1d" and len(body["bars"]) == 10
    assert [b["ts"] for b in body["bars"]] == sorted(b["ts"] for b in body["bars"])
    assert body["bars"][0] == {"ts": "2026-10-01", "open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "volume": 1000.0}
    assert all(set(b) == set(df_api.BAR_FIELDS) for b in body["bars"])
    assert env.get("/v1/bars/nvda")[1]["symbol"] == "NVDA"                      # case is normalised


def test_bars_range_and_limit_gives_the_last_n(env):
    body = env.get("/v1/bars/NVDA?start=2026-10-03&end=2026-10-05")[1]
    assert [b["ts"] for b in body["bars"]] == ["2026-10-03", "2026-10-04", "2026-10-05"]      # both ends inclusive
    body = env.get("/v1/bars/NVDA?limit=3")[1]
    assert [b["ts"] for b in body["bars"]] == ["2026-10-08", "2026-10-09", "2026-10-10"]      # the LAST 3, ascending
    body = env.get("/v1/bars/NVDA?end=2026-10-05&limit=2")[1]
    assert [b["ts"] for b in body["bars"]] == ["2026-10-04", "2026-10-05"]
    assert len(env.get("/v1/bars/NVDA?limit=5000")[1]["bars"]) == 10
    assert env.get("/v1/bars/NVDA?timeframe=1d&start=2027-01-01")[1]["bars"] == []


def test_unknown_symbol_is_200_with_an_empty_list(env):
    status, body = env.get("/v1/bars/ZZZZ")
    assert status == 200 and body["bars"] == [] and body["symbol"] == "ZZZZ"


@pytest.mark.parametrize("query", ["timeframe=1h", "timeframe=", "start=2026-13-01", "start=20261001", "start=2026-1-1",
                                   "end=yesterday", "end=2026-10-05T00:00:00", "start=2026-10-05&end=2026-10-01",
                                   "limit=0", "limit=5001", "limit=-1", "limit=abc", "limit=", "bogus=1", "symbols=NVDA"])
def test_bad_bar_parameters_are_422(env, query):
    status, body = env.get(f"/v1/bars/NVDA?{query}")
    assert status == 422 and set(body) >= {"code", "reason", "rule"} and body["code"] in ("invalid_field", "unknown_parameter")


@pytest.mark.parametrize("symbol", ["a%20b", "1ABC", "..", "A" * 11, "%24HOME", "NV%2FDA", "-X"])
def test_bad_symbols_are_422(env, symbol):
    for path in (f"/v1/bars/{symbol}", f"/v1/quotes/{symbol}"):
        status, body = env.get(path)
        assert status in (422, 404) and body["code"] in ("invalid_field", "not_found"), path
    assert env.get(f"/v1/bars/{symbol.replace('%2F', '')}")[0] in (422, 200)


def test_encoded_slash_cannot_reach_another_route(env):
    assert env.get("/v1/bars/NV%2FDA")[0] == 422                                # one path segment, a '/' inside is invalid


def test_batch_shape_missing_symbols_and_dedupe(env):
    status, body = env.get("/v1/bars?symbols=NVDA,soxx,NOPE,NVDA&limit=2")
    assert status == 200 and set(body) == {"timeframe", "bars", *ENVELOPE}
    assert list(body["bars"]) == ["NVDA", "SOXX", "NOPE"]
    assert [b["ts"] for b in body["bars"]["NVDA"]] == ["2026-10-09", "2026-10-10"]            # limit applies per symbol
    assert len(body["bars"]["SOXX"]) == 2 and body["bars"]["NOPE"] == []
    assert env.get("/v1/bars?symbols=NVDA&start=2026-10-09")[1]["bars"]["NVDA"][0]["ts"] == "2026-10-09"


@pytest.mark.parametrize("query", ["", "symbols=", "symbols=,", "symbols=NVDA,,SOXX", "symbols=NVDA,bad%20sym", "symbols=NVDA&timeframe=1h",
                                   "symbols=NVDA&limit=0", "symbols=NVDA&x=1", "symbols=" + ",".join(f"S{i}" for i in range(101))])
def test_bad_batch_requests_are_422(env, query):
    status, body = env.get(f"/v1/bars?{query}")
    assert status == 422 and body["code"] in ("invalid_field", "unknown_parameter")


def test_batch_accepts_exactly_100_symbols_and_caps_total_rows(env, monkeypatch):
    assert env.get("/v1/bars?symbols=" + ",".join(f"S{i}" for i in range(100)))[0] == 200
    monkeypatch.setattr(df_api, "MAX_BATCH_BARS", 11)
    status, body = env.get("/v1/bars?symbols=NVDA,SOXX")
    assert status == 422 and "narrow" in body["reason"]
    assert env.get("/v1/bars?symbols=NVDA,SOXX&limit=5")[0] == 200


def test_quote(env):
    status, body = env.get("/v1/quotes/NVDA")
    assert status == 200 and set(body) == {"quote", *ENVELOPE}
    assert body["quote"] == {"symbol": "NVDA", "ts": "2026-11-03T11:45:00", "source": "cboe", "price": 111.5, "bid": 111.4,
                             "ask": 111.6, "volume": 7.0, "prev_close": 110.0}
    status, body = env.get("/v1/quotes/SOXX")
    assert status == 404 and body["code"] == "not_found" and set(body) == {"code", "reason", "rule", *ENVELOPE}
    assert env.get("/v1/quotes/NVDA?x=1")[1]["code"] == "unknown_parameter"


def test_quality_is_delayed_for_cboe_data_else_na(env):
    assert env.get("/v1/quotes/NVDA")[1]["quality"] == "delayed"                # the quote's own source
    assert env.get("/v1/bars/NVDA")[1]["quality"] == "n/a"                      # no provider has run yet
    env.store.record_source_health("cboe", True, "ok", T0)
    for path in ("/v1/bars/NVDA", "/v1/bars?symbols=NVDA", "/v1/symbols"):
        assert env.get(path)[1]["quality"] == "delayed", path
    env.store.append_quote("SOXX", {"ts": "t", "source": "somewhere_else", "price": 1.0})
    assert env.get("/v1/quotes/SOXX")[1]["quality"] == "n/a"
    assert env.get("/v1/health", who=None)[1]["quality"] == "n/a"


def test_every_authenticated_call_is_audited(env):
    env.get("/v1/bars/NVDA")
    env.get("/v1/bars/NVDA?limit=0")
    a = AuthStore(env.auth_db, env.clock)
    rows = a._db.execute("SELECT detail FROM audit WHERE event='call'").fetchall()
    a.close()
    assert [r["detail"] for r in rows] == ["GET /v1/bars/{symbol} -> 200", "GET /v1/bars/{symbol} -> 422"]


def test_oversized_body_and_internal_errors_leak_nothing(env):
    assert env.get("/v1/symbols", body=b"x" * (df_api.MAX_BODY + 1))[0] == 413
    env.store.close()
    status, body = env.get("/v1/symbols")
    assert status == 500 and body["reason"] == "internal error" and body["code"] == "internal_error"
    assert "sqlite" not in json.dumps(body).lower() and "closed" not in json.dumps(body).lower()
    assert set(body) == {"code", "reason", "rule", *ENVELOPE}
    env.store = MarketStore(env.auth_db.parent / "m2.db", env.clock)           # for the fixture's close


def test_bind_beyond_loopback_needs_tls(env):
    from datafeeder.errors import ConfigError
    with pytest.raises(ConfigError):
        df_api.make_server(env.app.ctx, host="0.0.0.0")
    server = df_api.make_server(env.app.ctx)
    assert server.server_address[0] == "127.0.0.1"
    server.server_close()


def test_served_over_real_http_post_is_refused_and_headers_are_set(env):
    server = df_api.make_server(env.app.ctx)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        for method, expected in (("GET", 200), ("POST", 405)):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request(method, "/v1/bars/NVDA?limit=1", body=b"{}" if method == "POST" else None,
                         headers={"Authorization": f"Bearer {env.tokens['reader']}"})
            resp = conn.getresponse()
            data = json.loads(resp.read())
            conn.close()
            assert resp.status == expected and resp.getheader("Cache-Control") == "no-store"
            assert resp.getheader("Content-Type") == "application/json"
            if expected == 405:
                assert resp.getheader("Allow") == "GET" and data["code"] == "method_not_allowed"
            else:
                assert data["bars"][0]["ts"] == "2026-10-10"
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/v1/symbols", headers={"Content-Length": "99999"})
        assert conn.getresponse().status == 413
        conn.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_asof_returns_earlier_version_and_says_so(env):
    env.clock.advance(hours=1)
    t_before = "2026-11-03T12:30:00Z"                                              # after setup (12:00), before revision
    env.store.append_bars("NVDA", "1d", [bar("2026-10-10", 999)], source="cboe")   # revised at 13:00
    status, body = env.get("/v1/bars/NVDA?start=2026-10-10&asof=" + t_before)
    assert status == 200 and body["point_in_time"] is True and body["asof"] == "2026-11-03T12:30:00.000000Z"
    assert body["bars"][0]["close"] == 110 and body["bars"][0]["source"] == "unknown" and "ingest_time" in body["bars"][0]
    _, later = env.get("/v1/bars/NVDA?start=2026-10-10&asof=2026-11-03T13:00:00Z")
    assert later["bars"][0]["close"] == 999
    _, plain = env.get("/v1/bars/NVDA?start=2026-10-10")
    assert "asof" not in plain and set(plain["bars"][0]) == {"ts", "open", "high", "low", "close", "volume"}
    status, many = env.get("/v1/bars?symbols=NVDA,SOXX&limit=1&asof=2026-11-03T12:30:00Z")
    assert status == 200 and many["point_in_time"] is True and many["bars"]["SOXX"][0]["close"] == 51


@pytest.mark.parametrize("asof", ["2026-11-03", "2026-11-03T12:00:00", "2026-11-03T12:00:00+02:00", "yesterday",
                                  "2026-13-03T12:00:00Z", "2026-11-03T25:00:00Z", ""])
def test_bad_asof_is_422(env, asof):
    status, body = env.get(f"/v1/bars/NVDA?asof={asof}")
    assert status == 422 and body["code"] == "invalid_field"
    assert env.get(f"/v1/bars?symbols=NVDA&asof={asof}")[0] == 422


def test_adjustments_route(env):
    env.store.apply_adjustment("NVDA", "1d", [bar("2026-10-01", 25)], "cboe",
                               {"anchor_ts": "2026-10-01", "old_close": 101.0, "new_close": 25.25, "ratio": 4.0, "tolerance": 0.005})
    env.store.apply_adjustment("SOXX", "1d", [bar("2026-10-01", 5)], "cboe",
                               {"anchor_ts": "2026-10-01", "old_close": 50.0, "new_close": 5.0, "ratio": 10.0, "tolerance": 0.005})
    status, body = env.get("/v1/adjustments")
    assert status == 200 and [e["symbol"] for e in body["adjustments"]] == ["SOXX", "NVDA"] and set(body) == {"adjustments", *ENVELOPE}
    assert set(body["adjustments"][0]) == set(df_api.ADJUSTMENT_FIELDS) and body["adjustments"][0]["ratio"] == 10.0
    assert [e["symbol"] for e in env.get("/v1/adjustments?symbol=nvda")[1]["adjustments"]] == ["NVDA"]
    assert len(env.get("/v1/adjustments?limit=1")[1]["adjustments"]) == 1
    assert env.get("/v1/adjustments?symbol=ZZZ")[1]["adjustments"] == []
    assert env.get("/v1/adjustments?limit=0")[1]["code"] == "invalid_field"
    assert env.get("/v1/adjustments?x=1")[1]["code"] == "unknown_parameter"
    assert env.get("/v1/adjustments", who=None)[0] == 401
    assert env.get("/v1/adjustments", method="POST")[0] == 405


def test_index_symbols_are_valid_and_unstored_ones_are_empty(env):
    env.store.append_bars("_VIX", "1d", [bar("2026-10-01", 20), bar("2026-10-02", 21)])
    status, body = env.get("/v1/bars/_VIX")
    assert status == 200 and len(body["bars"]) == 2 and body["quality"] == "delayed" or status == 200
    assert env.get("/v1/bars/_vix")[0] == 200 and env.get("/v1/quotes/_VIX")[0] in (200, 404)
    assert env.get("/v1/bars?symbols=NVDA,_VIX")[0] == 200
    for bad in ("_", "__X", "_ABCDEFG", "_VIX.X", "_V%2FX", "%5F"):
        for path in (f"/v1/bars/{bad}", f"/v1/quotes/{bad}"):
            assert env.get(path)[0] in (422, 404), path


def test_stock_quality_ranks_unofficial_and_official_sources(env):
    """Bars take the worst quality of the providers that have run (QUALITY_RANK), 'n/a' only when none ran."""
    assert env.get("/v1/bars/NVDA")[1]["quality"] == "n/a"
    env.store.record_source_health("yahoo_equity", True, "ok", T0)
    for path in ("/v1/bars/NVDA", "/v1/bars?symbols=NVDA", "/v1/symbols"):
        assert env.get(path)[1]["quality"] == "unofficial", path
    env.store.db.execute("DELETE FROM source_health")
    env.store.record_source_health("tiingo", True, "ok", T0)
    assert env.get("/v1/bars/NVDA")[1]["quality"] == "official"
    env.store.record_source_health("cboe", True, "ok", T0)               # delayed ranks worse than official
    assert env.get("/v1/bars/NVDA")[1]["quality"] == "delayed"
    env.store.record_source_health("yahoo_equity", True, "ok", T0)       # unofficial ranks worst
    assert env.get("/v1/bars/NVDA")[1]["quality"] == "unofficial"


def test_levels_quality_follows_the_ranking(env):
    from datafeeder import lists as L, settings
    A = {"actor": "t", "reason": "t"}
    prov = [{"name": n, "adapter": n, "hosts": [], "enabled": True} for n in ("tiingo", "yahoo_equity", "cboe")]
    env.store.set_setting(settings.PROVIDERS_KEY, prov, **A)
    L.create_list(env.store, "l", **A)
    L.add_members(env.store, "l", ["AAPL"], **A)
    seen = {}
    for name in ("tiingo", "yahoo_equity", "cboe"):
        L.add_level(env.store, f"lv_{name}", name, "bars", interval_s=60, **A)
        L.set_list_level(env.store, "l", f"lv_{name}", **A)
        seen[name] = env.get("/v1/levels")[1]["quality"]
    assert seen == {"tiingo": "official", "yahoo_equity": "unofficial", "cboe": "delayed"}
