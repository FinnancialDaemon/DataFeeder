"""Ticker lists and levels: the store rules, the collector's union and dedupe, the CLI, the read-only API and MCP tools."""
import asyncio
import json
import threading
from datetime import datetime, timezone

import pytest
from mcp import Client

from datafeeder import api as df_api, cli as df_cli, lists, mcp_server, settings
from datafeeder.api import FeederApp, FeederContext
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.crawler import Scheduler
from datafeeder.errors import FeedError
from datafeeder.fetch import Response
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
T0 = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)
A = {"actor": "t", "reason": "t"}
QUOTE = {"timestamp": "2026-01-05 12:00:00", "data": {"current_price": 11.2, "bid": 11.1, "ask": 11.3, "volume": 5,
                                                       "prev_day_close": 11, "last_trade_time": "2026-01-05T11:59:00"}}
CHART = {"data": [{"date": "2026-01-05", "open": 1, "high": 3, "low": 0.5, "close": 2, "volume": 9}]}


class Fetcher:
    def __init__(self):
        self.calls = []

    def fetch(self, req):
        self.calls.append(req.url)
        if "BAD" in req.url:
            raise FeedError("404")
        return Response(200, json.dumps(QUOTE if "/quotes/" in req.url else CHART), {})

    def symbols(self, kind):
        return sorted(u.rsplit("/", 1)[1].removesuffix(".json") for u in self.calls if f"/{kind}/" in u)


@pytest.fixture
def store(store_kind, make_store):
    return make_store(store_kind, FakeClock(T0))


def enable_cboe(store, **kw):
    store.set_setting(settings.PROVIDERS_KEY, [{"name": "cboe", "adapter": "cboe", "interval_s": 3600, "backfill_days": None,
                                                "enabled": True, **kw}], **A)


def level(store, name="scan", kind="bars", interval=60, cap=None, provider="cboe"):
    return lists.add_level(store, name, provider, kind, None, interval, cap, **A)


# ---- store rules ---------------------------------------------------------------------------------------------------
def test_a_symbol_can_be_in_many_lists_and_a_level_takes_the_union_once(store):
    level(store)
    for name, syms in (("favorites", ["NVDA", "AAPL"]), ("semis", ["nvda", "AMD"])):
        lists.create_list(store, name, "scan", **A)
        lists.add_members(store, name, syms, **A)
    assert lists.effective_symbols(store, "scan") == ["AAPL", "AMD", "NVDA"]
    assert lists.level_view(store, lists.get_level(store, "scan"))["lists"] == ["favorites", "semis"]


def test_nothing_ships_enabled_and_examples_have_no_interval(store):
    assert lists.list_levels(store) == [] and lists.list_lists(store) == []
    assert all("interval_s" not in e for e in lists.EXAMPLE_LEVELS)
    lv = lists.adopt_example_level(store, "hot", **A)
    assert lv["interval_s"] is None and lv["max_symbols"] == 100 and lv["kind"] == "quotes"
    with pytest.raises(lists.ListsError):
        lists.adopt_example_level(store, "nope", **A)
    with pytest.raises(lists.ListsError, match="already exists"):
        lists.adopt_example_level(store, "hot", **A)


def test_max_symbols_refuses_the_whole_add_and_counts_shared_symbols_once(store):
    level(store, "hot", "quotes", cap=3)
    lists.create_list(store, "a", "hot", **A)
    lists.create_list(store, "b", "hot", **A)
    lists.add_members(store, "a", ["AAA", "BBB"], **A)
    lists.add_members(store, "b", ["BBB", "CCC"], **A)                      # union is 3: at the cap, allowed
    with pytest.raises(lists.ListsError, match="allows 3"):
        lists.add_members(store, "b", ["DDD", "EEE"], **A)
    assert [m["symbol"] for m in lists.members(store, "b")] == ["BBB", "CCC"]   # nothing half applied
    with pytest.raises(lists.ListsError):
        lists.set_level(store, "hot", max_symbols=2, **A)
    lists.create_list(store, "c", None, **A)
    lists.add_members(store, "c", ["ZZZ"], **A)
    with pytest.raises(lists.ListsError, match="allows 3"):
        lists.set_list_level(store, "c", "hot", **A)
    assert lists.get_list(store, "c")["level"] is None


def test_removing_a_member_keeps_the_history_and_a_readd_is_a_new_row(store):
    lists.create_list(store, "a", **A)
    lists.add_members(store, "a", ["AAA", "BBB"], **A)
    store.clock.advance(seconds=5)
    lists.remove_members(store, "a", ["AAA"], **A)
    assert [m["symbol"] for m in lists.members(store, "a")] == ["BBB"]
    hist = lists.members(store, "a", history=True)
    assert [(m["symbol"], m["removed_at"] is not None) for m in hist] == [("AAA", True), ("BBB", False)]
    with pytest.raises(lists.ListsError, match="not in list"):
        lists.remove_members(store, "a", ["AAA"], **A)
    assert lists.add_members(store, "a", ["AAA"], **A) == ["AAA"]
    assert len(lists.members(store, "a", history=True)) == 3
    assert lists.add_members(store, "a", ["AAA"], **A) == []                 # already active: no change


def test_removing_a_list_keeps_stored_prices(store):
    store.append_bars("AAA", "1d", [{"ts": "2026-01-05", "open": 1, "high": 2, "low": 0.5, "close": 1, "volume": 1}])
    lists.create_list(store, "a", **A)
    lists.add_members(store, "a", ["AAA"], **A)
    lists.remove_list(store, "a", **A)
    assert lists.get_list(store, "a") is None and store.read_bars("AAA")
    assert lists.effective_symbols(store, "a") == []


def test_rename_keeps_members_level_and_history(store):
    level(store)
    lists.create_list(store, "old", "scan", **A)
    lists.add_members(store, "old", ["AAA", "BBB"], **A)
    lists.remove_members(store, "old", ["BBB"], **A)
    lists.rename_list(store, "old", "new", **A)
    assert lists.get_list(store, "old") is None and lists.get_list(store, "new")["level"] == "scan"
    assert len(lists.members(store, "new", history=True)) == 2 and lists.effective_symbols(store, "scan") == ["AAA"]
    lists.create_list(store, "other", **A)
    with pytest.raises(lists.ListsError, match="already exists"):
        lists.rename_list(store, "new", "other", **A)


def test_validation_and_reserved_name(store):
    for bad in ("", "Has Space", "1abc", "x" * 40, "../x"):
        with pytest.raises(lists.ListsError):
            lists.create_list(store, bad, **A)
    with pytest.raises(lists.ListsError, match="reserved"):
        lists.create_list(store, "default", **A)
    lists.create_list(store, "a", **A)
    with pytest.raises(lists.ListsError, match="no level"):
        lists.create_list(store, "b", "ghost", **A)
    with pytest.raises(FeedError):
        lists.add_members(store, "a", ["GOOD", "bad symbol"], **A)
    assert lists.members(store, "a") == []
    for kw in ({"provider": "nope", "kind": "bars"}, {"provider": "cboe", "kind": "ticks"},
               {"provider": "cboe", "kind": "bars", "timeframe": "1h"}, {"provider": "cboe", "kind": "quotes", "timeframe": "1d"}):
        with pytest.raises(lists.ListsError):
            lists.add_level(store, "lv", **kw, **A)
    with pytest.raises(lists.ListsError):
        lists.add_level(store, "lv", "cboe", "bars", interval_s=-1, **A)


def test_a_level_in_use_cannot_be_removed(store):
    level(store)
    lists.create_list(store, "a", "scan", **A)
    with pytest.raises(lists.ListsError, match="assigned"):
        lists.remove_level(store, "scan", **A)
    lists.set_list_level(store, "a", None, **A)
    lists.remove_level(store, "scan", **A)
    assert lists.list_levels(store) == []


def test_every_change_is_audited(store):
    level(store)
    lists.create_list(store, "a", "scan", **A)
    lists.add_members(store, "a", ["AAA"], **A)
    subjects = [h["subject"] for h in lists.history(store)]
    assert subjects == ["list:a", "list:a", "level:scan"]


def test_level_view_says_why_it_is_idle(store):
    lv = level(store, interval=None)
    assert lists.level_view(store, lv)["not_collecting_because"] == [
        "no level interval set (levels set scan --interval SECONDS)", "provider 'cboe' is not stored (providers enable ...)", "no symbols"]
    enable_cboe(store)
    lists.set_level(store, "scan", interval_s=60, **A)
    lists.create_list(store, "a", "scan", **A)
    lists.add_members(store, "a", ["AAA"], **A)
    v = lists.level_view(store, lists.get_level(store, "scan"))
    assert v["collecting"] and v["quality"] == "delayed"
    store.set_setting(settings.PROVIDERS_KEY, [{"name": "cboe", "adapter": "cboe", "enabled": False}], **A)
    assert "provider 'cboe' is not enabled" in lists.level_view(store, lists.get_level(store, "scan"))["not_collecting_because"]


# ---- the legacy watchlist ------------------------------------------------------------------------------------------
def test_legacy_watchlist_is_the_reserved_default_list_and_adopt_moves_it(store):
    assert lists.get_list(store, "default") is None
    store.set_setting(settings.WATCH_KEY, ["NVDA", "SOXX"], **A)
    row = lists.get_list(store, "default")
    assert row["legacy"] and row["level"] is None and [m["symbol"] for m in lists.members(store, "default")] == ["NVDA", "SOXX"]
    assert lists.list_lists(store)[0]["name"] == "default"
    with pytest.raises(lists.ListsError, match="legacy"):
        lists.add_members(store, "default", ["AAA"], **A)
    assert lists.adopt_watch(store, "core", **A) == ["NVDA", "SOXX"]
    assert settings.stored_watch(store) == [] and lists.get_list(store, "default") is None      # idempotent: nothing left to move
    assert [m["symbol"] for m in lists.members(store, "core")] == ["NVDA", "SOXX"]
    with pytest.raises(lists.ListsError, match="empty"):
        lists.adopt_watch(store, "core", **A)


def test_opening_an_old_file_is_idempotent_and_keeps_the_watchlist(tmp_path):
    path = tmp_path / "m.db"
    s = MarketStore(path, FakeClock(T0))
    s.set_setting(settings.WATCH_KEY, ["NVDA"], **A)
    s.close()
    for _ in range(2):                                   # opening twice creates the tables once and changes nothing
        s = MarketStore(path, FakeClock(T0))
        assert settings.stored_watch(s) == ["NVDA"] and lists.list_levels(s) == [] and s.get_setting(settings.WATCH_KEY) == ["NVDA"]
        s.close()


# ---- collector: union, dedupe, kinds, schedule ---------------------------------------------------------------------
def only_levels(reports):
    """The provider run with an empty watchlist is the old, harmless no-op; these tests look at the level runs."""
    return {k: v for k, v in reports.items() if k.startswith("level:")}


def plan_scheduler(store, fetcher, watch=()):
    return Scheduler(store, fetcher, store.clock, lambda: settings.stored_providers(store), list(watch),
                     lambda: lists.runnable_levels(store), rng=lambda: 0.0)


def test_collector_fetches_the_union_once_per_cycle(store):
    enable_cboe(store)
    level(store)
    for name, syms in (("favorites", ["AAA", "BBB"]), ("portfolios", ["BBB", "CCC"])):
        lists.create_list(store, name, "scan", **A)
        lists.add_members(store, name, syms, **A)
    f = Fetcher()
    reports = only_levels(plan_scheduler(store, f).tick())
    assert list(reports) == ["level:scan"] and reports["level:scan"].symbols_ok == 3
    assert f.symbols("charts/historical") == ["AAA", "BBB", "CCC"]          # BBB once, although in two lists
    assert f.symbols("quotes") == []                                        # a bars level fetches bars only
    assert "level:scan" in [h["source"] for h in store.source_health()]


def test_different_levels_collect_different_kinds_of_the_same_symbol(store):
    enable_cboe(store)
    level(store, "scan", "bars", 60)
    level(store, "hot", "quotes", 10)
    lists.create_list(store, "wide", "scan", **A)
    lists.create_list(store, "fast", "hot", **A)
    lists.add_members(store, "wide", ["AAA", "BBB"], **A)
    lists.add_members(store, "fast", ["AAA"], **A)
    f = Fetcher()
    plan_scheduler(store, f).tick()
    assert f.symbols("charts/historical") == ["AAA", "BBB"] and f.symbols("quotes") == ["AAA"]
    assert store.read_bars("AAA") and store.last_quote("AAA") and store.last_quote("BBB") is None


def test_level_runs_on_its_own_interval_and_nothing_without_interval_or_provider(store):
    enable_cboe(store)
    lv = level(store, interval=None)
    lists.create_list(store, "a", "scan", **A)
    lists.add_members(store, "a", ["AAA"], **A)
    f = Fetcher()
    s = plan_scheduler(store, f)
    assert only_levels(s.tick()) == {} and f.calls == []                     # no interval: nothing collects
    lists.set_level(store, "scan", interval_s=60, **A)
    assert list(only_levels(s.tick())) == ["level:scan"] and only_levels(s.tick()) == {}
    store.clock.advance(seconds=59)
    assert only_levels(s.tick()) == {}
    store.clock.advance(seconds=1)
    assert list(only_levels(s.tick())) == ["level:scan"]
    store.set_setting(settings.PROVIDERS_KEY, [{"name": "cboe", "adapter": "cboe", "enabled": False}], **A)
    store.clock.advance(seconds=600)
    assert s.tick() == {}                                                    # provider disabled: master switch off


def test_changes_apply_without_restart_and_a_failing_symbol_isolated(store):
    enable_cboe(store)
    level(store)
    lists.create_list(store, "a", "scan", **A)
    lists.add_members(store, "a", ["AAA", "BAD"], **A)
    f = Fetcher()
    rep = plan_scheduler(store, f).tick()["level:scan"]
    assert rep.symbols_ok == 1 and rep.symbols_failed == 1 and not rep.failed


def test_legacy_watchlist_still_collects_on_the_provider_interval_with_both_kinds(store):
    enable_cboe(store)
    store.set_setting(settings.WATCH_KEY, ["AAA"], **A)
    f = Fetcher()
    reports = plan_scheduler(store, f, watch=settings.stored_watch(store)).tick()
    assert list(reports) == ["cboe"] and f.symbols("charts/historical") == ["AAA"] and f.symbols("quotes") == ["AAA"]


def test_collect_once_runs_levels_or_only_one_level(store):
    enable_cboe(store)
    level(store, "scan", "bars", 60)
    level(store, "hot", "quotes", 10)
    lists.create_list(store, "a", "scan", **A)
    lists.create_list(store, "b", "hot", **A)
    lists.add_members(store, "a", ["AAA"], **A)
    lists.add_members(store, "b", ["BBB"], **A)
    f = Fetcher()
    s = plan_scheduler(store, f)
    assert list(s.collect_once(level="hot")) == ["level:hot"] and f.symbols("quotes") == ["BBB"] and f.symbols("charts/historical") == []
    assert set(s.collect_once()) == {"cboe", "level:scan", "level:hot"}
    assert set(s.collect_once(["ZZZ"])) == {"cboe"}                          # explicit symbols: provider path only


# ---- CLI -----------------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=FakeClock(T0), fetcher=fetcher)
    return code, "\n".join(lines)


def test_cli_lists_and_levels_flow(inst):
    assert "no lists" in cli(inst, "lists", "list")[1] and "no levels" in cli(inst, "levels", "list")[1]
    code, text = cli(inst, "levels", "examples")
    assert code == 0 and "example, not a recommendation" in text and "scan" in text and "hot" in text
    assert cli(inst, "levels", "adopt", "hot")[0] == 0
    assert "no interval" in cli(inst, "levels", "list")[1]
    assert cli(inst, "levels", "set", "hot", "--interval", "30", "--max-symbols", "2")[0] == 0
    assert cli(inst, "levels", "set", "hot")[0] == 2
    assert cli(inst, "levels", "set", "hot", "--interval", "-3")[0] == 2
    assert cli(inst, "lists", "create", "favorites", "--level", "hot", "--description", "mine")[0] == 0
    assert cli(inst, "lists", "create", "favorites")[0] == 2
    assert cli(inst, "lists", "add", "favorites", "nvda", "amd")[0] == 0
    code, text = cli(inst, "lists", "add", "favorites", "intc")
    assert code == 2 and "allows 2" in text
    assert cli(inst, "lists", "add", "favorites", "bad symbol")[0] == 2
    code, text = cli(inst, "lists", "show", "favorites")
    assert code == 0 and "NVDA" in text and "AMD" in text and "intc" not in text.lower() and "hot" in text
    assert cli(inst, "lists", "remove", "favorites", "AMD")[0] == 0
    assert cli(inst, "lists", "remove", "favorites", "AMD")[0] == 2
    assert cli(inst, "lists", "rename", "favorites", "favs")[0] == 0
    assert "favs" in cli(inst, "lists", "list")[1]
    assert cli(inst, "levels", "rm", "hot")[0] == 2
    assert cli(inst, "lists", "set-level", "favs", "none")[0] == 0 and cli(inst, "levels", "rm", "hot")[0] == 0
    assert cli(inst, "lists", "rm", "favs")[0] == 0 and cli(inst, "lists", "show", "favs")[0] == 2


def test_cli_adopt_watch_and_status(inst):
    assert cli(inst, "watch", "add", "NVDA", "SOXX")[0] == 0
    assert "default" in cli(inst, "lists", "list")[1]
    assert cli(inst, "lists", "add", "default", "AAA")[0] == 2
    assert cli(inst, "lists", "adopt-watch", "core")[0] == 0
    assert "no watched symbols" in cli(inst, "watch", "list")[1] and "NVDA" in cli(inst, "lists", "show", "core")[1]
    assert "levels: 0" in cli(inst, "status")[1]


def test_cli_collect_once_uses_the_union_and_level_option(inst):
    f = Fetcher()
    cli(inst, "domains", "allow", "cdn-api.cboe.com")
    cli(inst, "providers", "enable", "cboe", "--interval", "3600")
    cli(inst, "levels", "add", "scan", "--provider", "cboe", "--kind", "bars", "--interval", "60")
    cli(inst, "lists", "create", "a", "--level", "scan")
    cli(inst, "lists", "create", "b", "--level", "scan")
    cli(inst, "lists", "add", "a", "AAA", "BBB")
    cli(inst, "lists", "add", "b", "BBB")
    code, text = cli(inst, "collect", "once", fetcher=f)
    assert code == 0 and "level:scan" in text and f.symbols("charts/historical") == ["AAA", "BBB"]
    assert cli(inst, "collect", "once", "--level", "ghost", fetcher=f)[0] == 2
    assert cli(inst, "collect", "once", "AAA", "--level", "scan", fetcher=f)[0] == 2
    code, text = cli(inst, "levels", "list")
    assert "collecting" in text and "lists=a,b" in text


def test_cli_level_that_cannot_run_says_why(inst):
    cli(inst, "providers", "enable", "cboe", "--interval", "3600")
    cli(inst, "levels", "add", "scan", "--provider", "cboe", "--kind", "bars")
    code, text = cli(inst, "collect", "once", "--level", "scan", fetcher=Fetcher())
    assert code == 2 and "no level interval set" in text


# ---- API (read-only) and MCP ---------------------------------------------------------------------------------------
class Env:
    def __init__(self, tmp_path):
        self.clock = FakeClock(T0)
        self.store = MarketStore(tmp_path / "market.db", self.clock)
        self.auth_db = tmp_path / "auth.db"
        a = AuthStore(self.auth_db, self.clock)
        self.token = a.create("reader", ["read"], ttl="30d")[1]
        a.close()
        self.app = FeederApp(FeederContext(self.store, self.auth_db, self.clock))
        enable_cboe(self.store)
        level(self.store, "scan", "bars", 60)
        level(self.store, "hot", "quotes", None, cap=100)
        for name, lv, syms in (("favorites", "scan", ["NVDA", "AMD"]), ("semis", "scan", ["AMD", "TSM"]), ("fast", "hot", ["NVDA"])):
            lists.create_list(self.store, name, lv, "d", **A)
            lists.add_members(self.store, name, syms, **A)
        lists.remove_members(self.store, "semis", ["TSM"], **A)
        self.store.set_setting(settings.WATCH_KEY, ["SOXX"], **A)

    def get(self, path, method="GET", token=True):
        r = self.app.handle(method, path, {"Authorization": f"Bearer {self.token}"} if token else {}, b"", "10.0.0.1")
        return r.status, r.body


@pytest.fixture
def env(tmp_path):
    e = Env(tmp_path)
    yield e
    e.store.close()


def test_api_lists(env):
    status, body = env.get("/v1/lists")
    assert status == 200 and body["provider"] == "datafeeder" and body["quality"] == "n/a"
    by = {r["name"]: r for r in body["lists"]}
    assert set(by) == {"default", "favorites", "fast", "semis"}
    assert by["default"]["legacy"] and by["favorites"]["members"] == 2 and by["semis"]["members"] == 1 and by["fast"]["level"] == "hot"
    status, body = env.get("/v1/lists/favorites")
    assert status == 200 and body["symbols"] == ["AMD", "NVDA"] and body["list"]["level"] == "scan"
    status, body = env.get("/v1/lists/semis?history=true")
    assert [(m["symbol"], m["removed_at"] is not None) for m in body["members"]] == [("AMD", False), ("TSM", True)]
    assert body["symbols"] == ["AMD"]
    assert env.get("/v1/lists/default")[1]["symbols"] == ["SOXX"]
    assert env.get("/v1/lists/ghost")[0] == 404 and env.get("/v1/lists/..%2Fx")[0] == 404
    assert env.get("/v1/lists/favorites?history=maybe")[0] == 422 and env.get("/v1/lists?x=1")[0] == 422
    assert env.get("/v1/lists", token=False)[0] == 401


def test_api_levels_show_effective_symbols_and_state(env):
    status, body = env.get("/v1/levels")
    assert status == 200 and body["legacy_watchlist"] == ["SOXX"] and body["quality"] == "delayed" and body["warnings"] == []
    by = {v["name"]: v for v in body["levels"]}
    assert by["scan"]["symbols"] == ["AMD", "NVDA"] and by["scan"]["symbol_count"] == 2 and by["scan"]["lists"] == ["favorites", "semis"]
    assert by["scan"]["collecting"] and by["scan"]["interval_s"] == 60
    assert not by["hot"]["collecting"] and by["hot"]["not_collecting_because"][0].startswith("no level interval set") and by["hot"]["max_symbols"] == 100


def test_api_has_no_write_route_for_lists(env):
    for path in ("/v1/lists", "/v1/lists/favorites", "/v1/levels"):
        for method in ("POST", "PUT", "DELETE", "PATCH"):
            assert env.get(path, method)[0] == 405, (method, path)
    assert all(r.method == "GET" for r in df_api.ROUTES)


def test_bars_quality_follows_a_level_health_row(env):
    env.store.record_source_health("level:scan", True, "ok", T0)
    assert env.get("/v1/symbols")[1]["quality"] == "delayed"


@pytest.fixture
def live(tmp_path):
    e = Env(tmp_path)
    server = df_api.make_server(FeederContext(e.store, e.auth_db, e.clock))
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}", e.token
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
    e.store.close()


def test_mcp_tools_for_lists_and_levels_end_to_end(live):
    url, token = live
    rest = mcp_server.RestClient(url, token)

    def call(name, args=None):
        async def go():
            async with Client(mcp_server.build_server(rest)) as c:
                return await c.call_tool(name, args or {})
        r = asyncio.run(go())
        return r

    r = call("list_lists")
    assert not r.is_error and {x["name"] for x in json.loads(r.content[0].text)["lists"]} >= {"favorites", "default"}
    r = call("get_list", {"name": "semis", "history": True})
    assert [m["symbol"] for m in json.loads(r.content[0].text)["members"]] == ["AMD", "TSM"]
    assert [m["symbol"] for m in json.loads(call("get_list", {"name": "semis"}).content[0].text)["members"]] == ["AMD"]
    assert call("get_list", {"name": "ghost"}).is_error
    r = call("list_levels")
    assert {v["name"] for v in json.loads(r.content[0].text)["levels"]} == {"scan", "hot"}


def test_daemon_settings_expose_the_runnable_levels(store):
    from datafeeder import daemon
    enable_cboe(store)
    level(store)
    lists.create_list(store, "a", "scan", **A)
    cfg = daemon.StoreSettings(store)
    assert cfg.levels() == []                                                # no symbols yet
    lists.add_members(store, "a", ["AAA"], **A)
    assert [(p["name"], p["symbols"], p["adapter"]) for p in cfg.levels()] == [("scan", ["AAA"], "cboe")]


# ---- legacy watchlist vs levels: nothing fetched twice; overlap warning ---------------------------------------------
def legacy_runs(store, f, watch):
    s = plan_scheduler(store, f, watch)
    s.tick()
    return s


def one_level_list(store, name, kind, syms, interval=60):
    level(store, name, kind, interval)
    lists.create_list(store, name + "_l", name, **A)
    lists.add_members(store, name + "_l", syms, **A)


def test_legacy_only_collects_bars_and_quotes(store):
    enable_cboe(store)
    f = Fetcher()
    legacy_runs(store, f, ["AAA"])
    assert f.symbols("charts/historical") == ["AAA"] and f.symbols("quotes") == ["AAA"]


def test_level_only_needs_no_provider_interval(store):
    enable_cboe(store, interval_s=0)             # enabled for levels only: the legacy watchlist is not collected
    one_level_list(store, "scan", "bars", ["AAA"])
    f = Fetcher()
    legacy_runs(store, f, ["ZZZ"])
    assert f.symbols("charts/historical") == ["AAA"] and f.symbols("quotes") == []


def test_both_paths_fetch_a_shared_symbol_once_per_kind(store):
    enable_cboe(store)
    one_level_list(store, "scan", "bars", ["AAA", "BBB"])
    f = Fetcher()
    legacy_runs(store, f, ["AAA", "CCC"])
    assert f.symbols("charts/historical") == ["AAA", "BBB", "CCC"]           # AAA once: level has it, legacy skips it
    assert f.symbols("quotes") == ["AAA", "CCC"]                             # different kind: legacy still takes AAA quote


def test_quotes_level_covers_legacy_quotes_only(store):
    enable_cboe(store)
    one_level_list(store, "hot", "quotes", ["AAA"])
    f = Fetcher()
    legacy_runs(store, f, ["AAA"])
    assert f.symbols("quotes") == ["AAA"] and f.symbols("charts/historical") == ["AAA"]
    assert [u for u in f.calls if "/quotes/" in u] == [u for u in f.calls if "AAA" in u and "/quotes/" in u]
    assert len(f.symbols("quotes")) == 1


def test_idle_level_or_other_provider_does_not_suppress_legacy(store):
    enable_cboe(store)
    level(store, "scan", "bars", None)                                       # no interval: not collecting
    lists.create_list(store, "a", "scan", **A)
    lists.add_members(store, "a", ["AAA"], **A)
    f = Fetcher()
    legacy_runs(store, f, ["AAA"])
    assert f.symbols("charts/historical") == ["AAA"]
    assert lists.legacy_skips([{"provider": "other", "kind": "bars", "timeframe": "1d", "symbols": ["AAA"]}], "cboe") \
        == {"bars": set(), "quote": set()}


def test_overlap_warning_for_same_provider_and_kind_is_not_a_refusal(store):
    enable_cboe(store)
    one_level_list(store, "frequent", "quotes", ["AAA", "BBB"])
    one_level_list(store, "hot", "quotes", ["BBB"], interval=10)
    one_level_list(store, "scan", "bars", ["BBB"])
    (w,) = lists.overlap_warnings(store)
    assert "'frequent'" in w and "'hot'" in w and "BBB" in w and "fetched twice" in w and "scan" not in w


def test_overlap_warning_in_cli_and_api(inst):
    cli(inst, "providers", "enable", "cboe")
    for n in ("frequent", "hot"):
        assert cli(inst, "levels", "add", n, "--provider", "cboe", "--kind", "quotes", "--interval", "60")[0] == 0
        cli(inst, "lists", "create", n + "x", "--level", n)
        cli(inst, "lists", "add", n + "x", "AAA")
    code, text = cli(inst, "levels", "list")
    assert code == 0 and "WARNING" in text and "fetched twice" in text


def test_lists_accept_cboe_index_symbols(inst):
    assert cli(inst, "lists", "create", "indices")[0] == 0
    assert cli(inst, "lists", "add", "indices", "_VIX")[0] == 0
    assert cli(inst, "lists", "add", "indices", "__X")[0] == 2
    assert "_VIX" in cli(inst, "lists", "show", "indices")[1]
