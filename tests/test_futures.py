"""Equity-index futures: symbols, specs, the front alias, the overnight schedule, collection, store and API reads (both backends),
and the CLI. A fake provider stands in for a live one: no live futures provider is enabled anywhere."""
import itertools
import json
import os
from datetime import date, datetime, timezone

import pytest

from datafeeder import api as df_api, cli as df_cli, dbconfig, futures, providers, settings
from datafeeder.api import FeederApp, FeederContext
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.collector import collect
from datafeeder.config import get_instance
from datafeeder.crawler import Scheduler
from datafeeder.errors import FeedError
from datafeeder.fetch import Request, Response

pytestmark = pytest.mark.unit
NY = "America/New_York"


def utc(y, mo, d, h, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=timezone.utc)


# Sun 2026-11-08 19:00 ET (EST, UTC-5) is Mon 00:00 UTC; Mon 06:00 ET is 11:00 UTC; Mon 12:00 ET is 17:00 UTC.
SUN_EVENING, MON_MORNING, MON_NOON, MON_EVENING = utc(2026, 11, 9, 0), utc(2026, 11, 9, 11), utc(2026, 11, 9, 17), utc(2026, 11, 10, 0)
SAT_EVENING = utc(2026, 11, 8, 1)          # Sat 2026-11-07 20:00 ET


class FakeFutures:
    """A stand-in adapter: JSON in, bars and a quote out. Quality is honestly 'unofficial'."""
    name, quality, timeframes, futures = "fakefut", "unofficial", ("1d",), True

    def bars_request(self, symbol, timeframe="1d"):
        return Request(f"https://fake.test/bars/{futures.normalize(symbol)}")

    def parse_bars(self, text, since=None):
        return [b for b in json.loads(text) if not since or b["ts"] >= since]

    def quote_request(self, symbol):
        return Request(f"https://fake.test/quote/{futures.normalize(symbol)}")

    def parse_quote(self, text):
        q = json.loads(text)
        return {"ts": q["ts"], "source": self.name, "price": q["price"], "bid": None, "ask": None, "volume": None, "prev_close": None}


@pytest.fixture(autouse=True)
def fake_adapter(monkeypatch):
    monkeypatch.setitem(providers.ADAPTERS, "fakefut", FakeFutures)


class Fetcher:
    def __init__(self, fail=()):
        self.calls, self.fail = [], fail

    def fetch(self, req):
        self.calls.append(req.url)
        if any(f in req.url for f in self.fail):
            raise FeedError(f"{req.url}: HTTP 500")
        symbol = req.url.rsplit("/", 1)[1]
        if "/quote/" in req.url:
            return Response(200, json.dumps({"ts": "2026-11-09T01:00:00-05:00", "price": 7400.25}))
        return Response(200, json.dumps([bar("2026-11-05", 7390.0), bar("2026-11-06", 7402.0)]))


def bar(ts, close):
    return {"ts": ts, "open": close - 5, "high": close + 5, "low": close - 9, "close": close, "volume": 1000.0}


@pytest.fixture
def store(store_kind, make_store):
    return make_store(store_kind, FakeClock(MON_MORNING))


def configure(store, *, roll=8, schedule=True, roots=("ES", "NQ"), enable=True):
    kw = {"actor": "test", "reason": "test"}
    for r in roots:
        if r not in futures.instruments(store):
            futures.adopt_example(store, r, **kw)
    if roll is not None:
        futures.set_roll_days(store, roll, **kw)
    if enable:
        store.set_setting(settings.PROVIDERS_KEY, [{"name": "fakefut", "adapter": "fakefut", "interval_s": 0, "enabled": True,
                                                    "backfill_days": None}], **kw)
    if schedule:
        futures.set_schedule(store, futures.make_schedule("fakefut", 600, "18:00", "09:30", NY, futures.parse_days("sun,mon,tue,wed,thu"),
                                                          "18:10"), **kw)


# ---- symbols, specs, front -------------------------------------------------------------------------------------------
def test_symbol_forms_and_stock_symbols_untouched():
    assert futures.normalize("es:fut:2026-12") == "ES:FUT:2026-12"
    assert futures.normalize(" ES:FUT:FRONT ") == "ES:FUT:front"
    assert futures.parse("ES:FUT:2026-12") == {"root": "ES", "year": 2026, "month": 12, "alias": False}
    for bad in ("ES:FUT:2026-13", "ES:FUT:2026-00", "ES:FUT:", "ES:OPT:2026-12", "ES:FUT:26-12", "ES:FUT:next", "1ES:FUT:2026-12", "NVDA", "ES=F"):
        assert futures.normalize(bad) is None, bad
    from datafeeder.fetch import check_symbol
    assert check_symbol("NVDA") == "NVDA"
    with pytest.raises(FeedError):
        check_symbol("ES:FUT:2026-12")          # the stock check is unchanged: futures never enter watch/lists through it


def test_collector_accepts_contracts_but_never_the_alias():
    assert futures.check_collectable("es:fut:2026-12") == "ES:FUT:2026-12"
    assert futures.check_collectable("nvda") == "NVDA"
    with pytest.raises(FeedError, match="alias"):
        futures.check_collectable("ES:FUT:front")


def test_expiry_is_the_third_friday_and_upcoming_skips_expired():
    spec = futures.validate_spec(futures.EXAMPLE_INSTRUMENTS[0])
    assert futures.expiry(spec, 2026, 12) == date(2026, 12, 18) and futures.expiry(spec, 2027, 3) == date(2027, 3, 19)
    assert [c["symbol"] for c in futures.upcoming(spec, date(2026, 11, 8))] == ["ES:FUT:2026-12", "ES:FUT:2027-03"]
    assert futures.upcoming(spec, date(2026, 12, 18))[0]["symbol"] == "ES:FUT:2026-12"        # on the expiry day it is still listed
    assert futures.upcoming(spec, date(2026, 12, 19))[0]["symbol"] == "ES:FUT:2027-03"


def test_front_rolls_n_days_before_expiry():
    spec = futures.validate_spec(futures.EXAMPLE_INSTRUMENTS[0])
    assert futures.front_contract(spec, date(2026, 12, 9), 8)["symbol"] == "ES:FUT:2026-12"      # 9 days to go
    assert futures.front_contract(spec, date(2026, 12, 10), 8)["symbol"] == "ES:FUT:2027-03"     # exactly 8 days to go: rolled
    assert futures.front_contract(spec, date(2026, 12, 17), 0)["symbol"] == "ES:FUT:2026-12"
    assert futures.front_contract(spec, date(2026, 12, 18), 0)["symbol"] == "ES:FUT:2027-03"
    assert futures.front_contract(spec, date(2026, 12, 25), 0)["symbol"] == "ES:FUT:2027-03"


def test_spec_validation_is_loud():
    good = dict(futures.EXAMPLE_INSTRUMENTS[0])
    for change in ({"root": "1X"}, {"months": []}, {"months": [13]}, {"multiplier": 0}, {"expiry_rule": "nth_tuesday"},
                   {"contracts": 0}, {"contracts": 99}, {"tz": "Mars/Base"}):
        with pytest.raises(futures.FuturesError):
            futures.validate_spec({**good, **change})
    assert futures.validate_spec({**good, "months": [12, 3, 3, 9, 6]})["months"] == [3, 6, 9, 12]


def test_overnight_window():
    s = futures.make_schedule("p", 600, "18:00", "09:30", NY, futures.parse_days("sun,mon,tue,wed,thu"))
    assert futures.in_window(SUN_EVENING, s) and futures.in_window(MON_MORNING, s) and futures.in_window(MON_EVENING, s)
    assert not futures.in_window(MON_NOON, s)
    assert not futures.in_window(SAT_EVENING, s)                       # Saturday evening starts no window
    assert not futures.in_window(utc(2026, 11, 7, 11), s)              # Saturday morning follows a Friday evening: not a start day
    assert futures.in_window(utc(2026, 11, 9, 14, 29), s) and not futures.in_window(utc(2026, 11, 9, 14, 30), s)      # 09:29 in, 09:30 out
    assert futures.in_window(utc(2026, 11, 9, 23, 0), s)               # Mon 18:00 ET sharp
    with pytest.raises(futures.FuturesError):
        futures.make_schedule("p", 0, "18:00", "09:30", NY, [0])
    with pytest.raises(futures.FuturesError):
        futures.make_schedule("p", 60, "18:00", "18:00", NY, [0])
    with pytest.raises(futures.FuturesError):
        futures.parse_days("sun,funday")


def test_window_follows_daylight_saving():
    s = futures.make_schedule("p", 600, "18:00", "09:30", NY, [0, 1, 2, 3, 4])
    assert futures.in_window(utc(2026, 7, 7, 22, 30), s) and not futures.in_window(utc(2026, 7, 7, 21, 30), s)       # EDT: 18:00 ET = 22:00 UTC
    assert futures.in_window(utc(2026, 12, 8, 23, 30), s) and not futures.in_window(utc(2026, 12, 8, 22, 30), s)     # EST: 18:00 ET = 23:00 UTC


# ---- settings on both backends ---------------------------------------------------------------------------------------
def test_settings_roundtrip_has_no_defaults(store):
    assert futures.instruments(store) == {} and futures.roll_days(store) is None and futures.schedule(store) is None
    configure(store, roots=("ES", "YM"))
    assert sorted(futures.instruments(store)) == ["ES", "YM"] and futures.roll_days(store) == 8
    assert futures.schedule(store)["bars_at"] == "18:10"
    with pytest.raises(futures.FuturesError, match="already exists"):
        futures.adopt_example(store, "ES", actor="t", reason="t")
    futures.set_instrument(store, "es", {"contracts": 3}, actor="t", reason="t")
    assert futures.instruments(store)["ES"]["contracts"] == 3
    futures.remove_instrument(store, "YM", actor="t", reason="t")
    assert sorted(futures.instruments(store)) == ["ES"]
    futures.add_instrument(store, {**futures.EXAMPLE_INSTRUMENTS[3], "root": "MES"}, actor="t", reason="t")      # any root is addable
    assert "MES" in futures.instruments(store)
    hist = store.db.execute("SELECT COUNT(*) FROM settings_history WHERE key LIKE 'futures.%'").fetchone()[0]
    assert hist >= 6


def test_resolve_errors_and_alias(store):
    now = MON_MORNING
    with pytest.raises(futures.UnknownInstrument):
        futures.resolve(store, "ES:FUT:front", now)
    configure(store, roll=None, schedule=False)
    with pytest.raises(futures.FrontUnresolved, match="roll days"):
        futures.resolve(store, "ES:FUT:front", now)
    assert futures.resolve(store, "ES:FUT:2026-12", now) == {"symbol": "ES:FUT:2026-12", "alias": None}      # a raw contract needs no roll rule
    futures.set_roll_days(store, 8, actor="t", reason="t")
    r = futures.resolve(store, "ES:FUT:front", now)
    assert r["symbol"] == "ES:FUT:2026-12" and r["resolved_on"] == "2026-11-09" and r["roll_days"] == 8 and r["expiry"] == "2026-12-18"
    futures.set_roll_days(store, 60, actor="t", reason="t")
    assert futures.resolve(store, "ES:FUT:front", now)["symbol"] == "ES:FUT:2027-03"       # the rule is a setting, read each time
    with pytest.raises(futures.FuturesError):
        futures.set_roll_days(store, -1, actor="t", reason="t")


def test_status_says_why_nothing_is_collected(store):
    assert futures.plan(store, MON_MORNING) is None
    assert "no schedule set" in " ".join(futures.status(store, MON_MORNING)["not_collecting_because"])
    configure(store, schedule=True, enable=False)
    assert "not stored" in " ".join(futures.status(store, MON_MORNING)["not_collecting_because"])
    store.set_setting(settings.PROVIDERS_KEY, [{"name": "fakefut", "adapter": "cboe", "interval_s": 0, "enabled": True}], actor="t", reason="t")
    assert "does not serve futures" in " ".join(futures.status(store, MON_MORNING)["not_collecting_because"])
    configure(store, schedule=False)
    st = futures.status(store, MON_MORNING)
    assert st["collecting"] and st["symbols"] == ["ES:FUT:2026-12", "ES:FUT:2027-03", "NQ:FUT:2026-12", "NQ:FUT:2027-03"]
    assert st["quality"] == "unofficial"


# ---- collection ------------------------------------------------------------------------------------------------------
def scheduler(store, clock, fetcher):
    return Scheduler(store, fetcher, clock, lambda: settings.stored_providers(store), futures=lambda now: futures.plan(store, now))


def test_quotes_only_inside_the_window_at_the_users_interval(store):
    clock, f = FakeClock(MON_NOON), Fetcher()
    store.clock = clock
    configure(store, schedule=True)
    s = scheduler(store, clock, f)
    assert s.tick() == {} and f.calls == []                                 # Monday noon ET: outside the window
    clock.advance(hours=-6)                                                  # Monday 06:00 ET
    reports = s.tick()
    assert set(reports) == {"futures:quotes"} and reports["futures:quotes"].quotes == 4
    assert sorted(set(c.rsplit("/", 1)[1] for c in f.calls)) == ["ES:FUT:2026-12", "ES:FUT:2027-03", "NQ:FUT:2026-12", "NQ:FUT:2027-03"]
    assert store.last_quote("ES:FUT:2026-12")["source"] == "fakefut"
    assert s.tick() == {}                                                    # not due again yet
    clock.advance(seconds=700)
    assert set(s.tick()) == {"futures:quotes"}
    assert {h["source"]: h["ok"] for h in store.source_health()}["futures:quotes"] is True


def test_daily_bars_run_once_per_local_day_after_bars_at(store):
    clock, f = FakeClock(SUN_EVENING), Fetcher()                             # Sun 19:00 ET: bars_at is 18:10, already past
    store.clock = clock
    configure(store)
    s = scheduler(store, clock, f)
    first = s.tick()
    assert set(first) == {"futures:quotes", "futures:bars"} and first["futures:bars"].new_bars == 8
    assert [b["ts"] for b in store.read_bars("ES:FUT:2026-12")] == ["2026-11-05", "2026-11-06"]
    assert store.read_bars("ES:FUT:front") == []                              # the alias is never stored
    clock.advance(seconds=700)
    assert "futures:bars" not in s.tick()                                    # same local date: done
    clock.advance(hours=24)
    assert "futures:bars" in s.tick()                                        # next local date


def test_bars_wait_until_bars_at_and_failed_bars_retry(store):
    clock, f = FakeClock(utc(2026, 11, 8, 22, 5)), Fetcher(fail=("/bars/",))     # Sun 17:05 ET: before the window and before bars_at
    store.clock = clock
    configure(store)
    s = scheduler(store, clock, f)
    assert s.tick() == {}
    clock.advance(minutes=60)                                                # 18:05 ET: in window, before 18:10
    assert set(s.tick()) == {"futures:quotes"}
    clock.advance(minutes=6)                                                 # 18:11 ET: bars_at has passed
    rep = s.tick()["futures:bars"]
    assert rep.failed and store.read_bars("ES:FUT:2026-12") == []
    clock.advance(minutes=1)
    assert "futures:bars" not in s.tick()                                    # failed: backed off, not hammered
    f.fail = ()
    clock.advance(hours=2)
    assert s.tick()["futures:bars"].new_bars == 8                            # retried later and then succeeded
    clock.advance(minutes=30)
    assert "futures:bars" not in s.tick()                                    # done for this local date


def test_one_failing_contract_never_stops_the_others(store):
    clock, f = FakeClock(MON_MORNING), Fetcher(fail=("ES:FUT:2026-12",))
    store.clock = clock
    configure(store)
    rep = scheduler(store, clock, f).tick()["futures:quotes"]
    assert rep.quotes == 3 and rep.symbols_failed == 1 and len(rep.errors) == 1


def test_collect_once_runs_futures_regardless_of_the_window(store):
    clock, f = FakeClock(MON_NOON), Fetcher()
    store.clock = clock
    configure(store)
    reports = scheduler(store, clock, f).collect_once()
    assert set(reports) == {"futures:quotes", "futures:bars"} and reports["futures:quotes"].quotes == 4
    assert futures.plan(store, MON_NOON)["in_window"] is False


def test_expired_contracts_are_no_longer_collected(store):
    configure(store)
    assert "ES:FUT:2026-12" in futures.plan(store, utc(2026, 12, 18, 12))["symbols"]
    assert futures.plan(store, utc(2026, 12, 19, 12))["symbols"][:1] == ["ES:FUT:2027-03"]


def test_collect_function_stores_contract_symbols_and_stocks_unchanged(store):
    clock, f = FakeClock(MON_MORNING), Fetcher()
    rep = collect(["ES:FUT:2026-12"], store, FakeFutures(), f, clock)
    assert rep.ok and rep.new_bars == 2 and rep.quotes == 1
    rep = collect(["ES:FUT:front"], store, FakeFutures(), f, clock)
    assert rep.symbols_failed == 1 and "alias" in rep.errors[0]
    assert store.last_bar_source("ES:FUT:2026-12") == "fakefut" and store.last_bar_source("NOPE") is None


# ---- REST ------------------------------------------------------------------------------------------------------------
@pytest.fixture
def api(store, tmp_path):
    clock = store.clock = FakeClock(MON_MORNING)
    auth_db = tmp_path / "auth.db"
    a = AuthStore(auth_db, clock)
    token = a.create("reader", ["read"])[1]
    a.close()
    app = FeederApp(FeederContext(store, auth_db, clock))

    def get(path, method="GET"):
        r = app.handle(method, path, {"Authorization": f"Bearer {token}"}, b"", "10.0.0.1")
        return r.status, r.body
    get.store, get.clock = store, clock
    return get


def seed(store):
    store.append_bars("ES:FUT:2026-12", "1d", [bar("2026-11-05", 7390.0), bar("2026-11-06", 7402.0)], source="fakefut")
    store.append_bars("ES:FUT:2027-03", "1d", [bar("2026-11-06", 7500.0)], source="fakefut")
    store.append_quote("ES:FUT:2026-12", {"ts": "2026-11-09T05:55:00-05:00", "source": "fakefut", "price": 7410.5})
    store.append_bars("NVDA", "1d", [bar("2026-11-06", 200.0)], source="cboe")


def test_raw_contract_reads_need_no_roll_rule_and_say_unofficial(api):
    seed(api.store)
    status, body = api("/v1/bars/ES:FUT:2026-12")
    assert status == 200 and body["symbol"] == "ES:FUT:2026-12" and len(body["bars"]) == 2
    assert body["quality"] == "unofficial" and "resolved_symbol" not in body
    assert api("/v1/bars/es%3Afut%3A2026-12")[1]["symbol"] == "ES:FUT:2026-12"          # MCP sends the colons percent-encoded
    status, body = api("/v1/quotes/ES:FUT:2026-12")
    assert status == 200 and body["quote"]["price"] == 7410.5 and body["quality"] == "unofficial"
    assert api("/v1/bars/ES:FUT:2030-06")[1]["bars"] == []                               # nothing stored is an empty list, like a stock
    assert api("/v1/quotes/ES:FUT:2030-06")[0] == 404


def test_front_alias_resolves_on_read_and_is_labelled(api):
    seed(api.store)
    configure(api.store, schedule=False)
    status, body = api("/v1/bars/ES:FUT:front?limit=1")
    assert status == 200 and body["symbol"] == "ES:FUT:front" and body["resolved_symbol"] == "ES:FUT:2026-12"
    assert body["resolved_on"] == "2026-11-09" and body["roll_days"] == 8 and body["resolved_expiry"] == "2026-12-18"
    assert body["bars"][0]["ts"] == "2026-11-06" and body["bars"][0]["close"] == 7402.0
    futures.set_roll_days(api.store, 60, actor="t", reason="t")                           # the rule is read at each request
    assert api("/v1/bars/ES:FUT:front")[1]["resolved_symbol"] == "ES:FUT:2027-03"
    q = api("/v1/quotes/ES:FUT:front")
    assert q[0] == 404                                                                    # the new front has no quote stored yet
    status, body = api("/v1/bars?symbols=ES:FUT:front,ES:FUT:2026-12,NVDA")
    assert status == 200 and body["resolved"] == {"ES:FUT:front": "ES:FUT:2027-03"} and set(body["bars"]) == {"ES:FUT:front", "ES:FUT:2026-12", "NVDA"}
    assert body["quality"] == "unofficial"                                               # worst of the mix
    assert api.store.read_bars("ES:FUT:front") == []


def test_front_without_roll_days_is_a_clear_error(api):
    seed(api.store)
    configure(api.store, roll=None, schedule=False)
    for path in ("/v1/bars/ES:FUT:front", "/v1/quotes/ES:FUT:front", "/v1/bars?symbols=ES:FUT:front"):
        status, body = api(path)
        assert status == 409 and body["code"] == "front_unresolved" and "roll days" in body["reason"], path
    assert api("/v1/bars/ES:FUT:2026-12")[0] == 200


def test_front_for_an_unconfigured_root_is_404_and_bad_forms_are_422(api):
    status, body = api("/v1/bars/ES:FUT:front")
    assert status == 404 and body["code"] == "not_found"
    for bad in ("ES:FUT:2026-13", "ES:FUT:", "ES:FUT:soon", "ES:FUT:2026-12:x"):
        assert api(f"/v1/bars/{bad}")[0] in (404, 422), bad
    assert api("/v1/bars/ES:FUT:2026-13")[0] == 422
    assert api("/v1/bars?symbols=ES:FUT:soon")[0] == 422


def test_stock_responses_keep_their_shape_and_quality(api):
    seed(api.store)
    api.store.append_quote("NVDA", {"ts": "2026-11-09T05:55:00", "source": "cboe", "price": 200.0})
    api.store.record_source_health("cboe", True, "ok", MON_MORNING)
    status, body = api("/v1/quotes/NVDA")
    assert set(body) == {"as_of", "provider", "quality", "quote"} and body["quality"] == "delayed"
    status, body = api("/v1/bars/NVDA")
    assert set(body) == {"as_of", "provider", "quality", "symbol", "timeframe", "bars"} and body["quality"] == "delayed"
    status, body = api("/v1/symbols")
    assert {r["symbol"] for r in body["symbols"]} >= {"NVDA", "ES:FUT:2026-12"} and body["quality"] == "unofficial"


def test_futures_route_shows_the_users_setup_read_only(api):
    status, body = api("/v1/futures")
    assert status == 200 and body["instruments"] == [] and body["roll_days"] is None and body["front_resolvable"] is False
    assert body["schedule"] is None and body["collecting"] is False
    configure(api.store)
    status, body = api("/v1/futures")
    es = next(i for i in body["instruments"] if i["root"] == "ES")
    assert es["front"] == {"symbol": "ES:FUT:2026-12", "expiry": "2026-12-18", "resolved_on": "2026-11-09"}
    assert [c["symbol"] for c in es["contracts_collected"]] == ["ES:FUT:2026-12", "ES:FUT:2027-03"] and es["multiplier"] == 50.0
    assert body["roll_days"] == 8 and body["schedule"]["start"] == "18:00" and body["collecting"] and body["data_quality"] == "unofficial"
    assert api("/v1/futures?x=1")[0] == 422
    for method in ("POST", "PUT", "DELETE", "PATCH"):
        assert api("/v1/futures", method)[0] == 405
    assert not {"change", "gap", "return", "pct", "ema", "sma", "rsi"} & set(json.dumps(body).lower().replace('"', " ").split())


def test_no_computed_fields_in_bars_or_quotes(api):
    seed(api.store)
    assert set(api("/v1/bars/ES:FUT:2026-12")[1]["bars"][0]) == set(df_api.BAR_FIELDS)
    assert set(api("/v1/quotes/ES:FUT:2026-12")[1]["quote"]) == set(df_api.QUOTE_FIELDS)


# ---- CLI (both backends) ---------------------------------------------------------------------------------------------
_n = itertools.count()


@pytest.fixture(params=["sqlite", "postgres"])
def inst(request, temp_home, monkeypatch):
    if request.param == "sqlite":
        yield get_instance("paper", temp_home)
        return
    from conftest import pg_skip_reason
    if pg_skip_reason():
        pytest.skip(pg_skip_reason())
    import psycopg
    name = f"dft{os.getpid()}f{next(_n)}"
    monkeypatch.setenv("DATAFEEDER_DB_URL", os.environ["DATAFEEDER_TEST_PG_DSN"])
    inst = get_instance(name)
    yield inst
    with psycopg.connect(os.environ["DATAFEEDER_TEST_PG_DSN"], autocommit=True) as c:
        c.execute(f"DROP SCHEMA IF EXISTS {dbconfig.schema_name(name)} CASCADE")


def cli(inst, *argv, clock=None, fetcher=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=clock or FakeClock(MON_MORNING), fetcher=fetcher)
    return code, "\n".join(lines)


def test_cli_nothing_is_set_by_default_and_examples_are_labelled(inst):
    code, text = cli(inst, "futures", "list")
    assert code == 0 and "no futures instruments" in text and "roll days: not set" in text and "schedule: not set" in text
    code, text = cli(inst, "futures", "examples")
    assert "example, not a recommendation" in text and all(r in text for r in ("ES", "NQ", "YM", "RTY"))
    assert cli(inst, "futures", "roll-days", "show")[1] == "roll days: not set"
    code, text = cli(inst, "futures", "resolve", "ES:FUT:front")
    assert code == 2 and "no futures instrument" in text


def test_cli_manage_instruments_roll_days_and_schedule(inst):
    assert cli(inst, "futures", "adopt", "ES")[0] == 0 and cli(inst, "futures", "adopt", "NQ")[0] == 0
    assert cli(inst, "futures", "adopt", "ES")[0] == 2                                   # already there
    code, text = cli(inst, "futures", "add", "YM", "--months", "3,6,9,12", "--multiplier", "5", "--expiry-rule", "third_friday",
                     "--contracts", "1", "--tz", NY, "--session", "Sun-Fri")
    assert code == 0, text
    with pytest.raises(SystemExit):
        cli(inst, "futures", "add", "RTY", "--months", "3")                               # every spec flag is required: no defaults
    code, text = cli(inst, "futures", "set", "YM", "--contracts", "2")
    assert code == 0 and "YM" in cli(inst, "futures", "list")[1]
    assert cli(inst, "futures", "set", "YM")[0] == 2
    assert cli(inst, "futures", "set", "ZZ", "--contracts", "2")[0] == 2
    assert cli(inst, "futures", "roll-days", "set", "8")[0] == 0 and cli(inst, "futures", "roll-days", "show")[1] == "roll days: 8"
    assert cli(inst, "futures", "roll-days", "set", "500")[0] == 2
    code, text = cli(inst, "futures", "resolve", "es:fut:front")
    assert code == 0 and "ES:FUT:front -> ES:FUT:2026-12" in text
    code, text = cli(inst, "futures", "schedule", "set", "--provider", "fakefut", "--interval", "600", "--start", "18:00", "--end", "09:30",
                     "--tz", NY, "--days", "sun,mon,tue,wed,thu", "--bars-at", "18:10")
    assert code == 0 and "quotes every 600s from 18:00 to 09:30" in text
    assert cli(inst, "futures", "schedule", "set", "--provider", "fakefut", "--interval", "600", "--start", "25:00", "--end", "09:30",
               "--tz", NY, "--days", "sun")[0] == 2
    code, text = cli(inst, "futures", "list")
    assert "idle:" in text and "not stored" in text                                      # the provider is not enabled: nothing collects
    assert cli(inst, "futures", "rm", "YM")[0] == 0 and cli(inst, "futures", "rm", "YM")[0] == 2
    assert cli(inst, "futures", "schedule", "clear")[0] == 0 and "not set" in cli(inst, "futures", "schedule", "show")[1]


def test_cli_collect_once_and_reads_with_the_fake_provider(inst):
    cli(inst, "futures", "adopt", "ES")
    cli(inst, "futures", "roll-days", "set", "8")
    cli(inst, "providers", "enable", "cboe")                                              # a stock provider cannot serve futures
    store = dbconfig.open_store(inst, FakeClock(MON_MORNING))
    store.set_setting(settings.PROVIDERS_KEY, [{"name": "fakefut", "adapter": "fakefut", "interval_s": 0, "enabled": True,
                                                "backfill_days": None}], actor="t", reason="t")
    store.close()
    cli(inst, "futures", "schedule", "set", "--provider", "fakefut", "--interval", "600", "--start", "18:00", "--end", "09:30",
        "--tz", NY, "--days", "sun,mon", "--bars-at", "18:10")
    code, text = cli(inst, "collect", "once", fetcher=Fetcher())
    assert code == 0 and "futures:quotes" in text and "2 quotes" in text and "futures:bars" in text, text
    code, text = cli(inst, "bars", "ES:FUT:front")
    assert code == 0 and "ES:FUT:front -> ES:FUT:2026-12" in text and "7402.0000" in text
    assert "7400.25" in cli(inst, "quote", "ES:FUT:2026-12")[1]
    assert cli(inst, "watch", "add", "ES:FUT:2026-12")[0] == 2                            # futures never enter the stock watchlist
    assert cli(inst, "collect", "once", "ES:FUT:front", fetcher=Fetcher())[0] == 2
    assert "ES:FUT:2026-12" in cli(inst, "symbols")[1]


def test_a_broken_futures_setting_shows_as_health_and_does_not_stop_the_tick(store):
    clock, f = FakeClock(MON_MORNING), Fetcher()
    store.clock = clock
    configure(store)
    store.set_setting(futures.INSTRUMENTS_KEY, {"ES": {**futures.EXAMPLE_INSTRUMENTS[0], "tz": "Mars/Base"}}, actor="t", reason="t")
    assert scheduler(store, clock, f).tick() == {}
    health = {h["source"]: h for h in store.source_health()}
    assert health["futures:plan"]["ok"] is False and "Mars/Base" in health["futures:plan"]["detail"]


def test_cli_status_mentions_futures(inst):
    cli(inst, "futures", "adopt", "ES")
    code, text = cli(inst, "status")
    assert code == 0 and "futures: ES; roll days not set; idle:" in text


# ---- defects found in review (each failed before its fix) --------------------------------------------------------------
def test_front_works_with_a_large_roll_and_a_monthly_cycle():
    spec = futures.validate_spec({**futures.EXAMPLE_INSTRUMENTS[0], "months": list(range(1, 13))})
    assert futures.front_contract(spec, date(2026, 1, 1), 90)["symbol"] == "ES:FUT:2026-04"


def test_the_front_contract_is_always_collected(store):
    configure(store, roll=8, schedule=True, roots=())
    futures.add_instrument(store, {**futures.EXAMPLE_INSTRUMENTS[0], "contracts": 1}, actor="t", reason="t")
    now = utc(2026, 12, 12, 15)                                              # inside the roll window: front is 2027-03
    assert futures.resolve(store, "ES:FUT:front", now)["symbol"] == "ES:FUT:2027-03"
    assert "ES:FUT:2027-03" in futures.status(store, now)["symbols"]
    row = futures.overview(store, now)["instruments"][0]
    assert row["front"]["symbol"] in [c["symbol"] for c in row["contracts_collected"]]


def test_bars_quality_follows_the_sources_of_the_rows_returned(api):
    s = api.store
    s.append_bars("ES:FUT:2026-12", "1d", [bar("2026-11-05", 7390.0)], source="fakefut")          # unofficial
    s.append_bars("ES:FUT:2026-12", "1d", [bar("2026-11-06", 7402.0)], source="cboe")             # delayed, newer
    assert api("/v1/bars/ES:FUT:2026-12?end=2026-11-05")[1]["quality"] == "unofficial"
    assert api("/v1/bars/ES:FUT:2026-12?start=2026-11-06")[1]["quality"] == "delayed"
    assert api("/v1/bars/ES:FUT:2026-12")[1]["quality"] == "unofficial"                            # worst of the rows


def test_adjustments_resolve_the_alias(api):
    configure(api.store, schedule=False)
    status, body = api("/v1/adjustments?symbol=ES:FUT:front")
    assert status == 200 and body["resolved_symbol"] == "ES:FUT:2026-12" and body["adjustments"] == []


def test_partial_bars_failure_does_not_refetch_the_successes_all_day(store):
    clock, f = FakeClock(SUN_EVENING), Fetcher(fail=("NQ:FUT:2027-03",))
    store.clock = clock
    configure(store)
    s = scheduler(store, clock, f)
    s.tick()
    n = sum("/bars/" in c for c in f.calls)
    clock.advance(minutes=30)
    s.tick()
    assert sum("/bars/" in c for c in f.calls) == n


# ---- user decisions on the review risks --------------------------------------------------------------------------------
def test_schedule_interval_has_a_minimum_of_60_seconds():
    days = futures.parse_days("sun,mon")
    with pytest.raises(futures.FuturesError, match="60"):
        futures.make_schedule("p", 59, "18:00", "09:30", NY, days)
    assert futures.make_schedule("p", 60, "18:00", "09:30", NY, days)["interval_s"] == 60.0


def test_daily_bars_respect_the_days_setting(store):
    clock, f = FakeClock(utc(2026, 11, 8, 2)), Fetcher()                      # Sat 2026-11-07 21:00 ET; days are sun..thu
    store.clock = clock
    configure(store)
    s = scheduler(store, clock, f)
    assert futures.schedule(store)["days"] == [0, 1, 2, 3, 6] and "futures:bars" not in s.tick()
    clock.advance(hours=22)                                                   # Sun 19:00 ET: a day in the list
    assert "futures:bars" in s.tick()


def test_a_realtime_provider_is_capped_at_delayed_for_futures(api, monkeypatch):
    class Rt(FakeFutures):
        name, quality = "rtfut", "realtime"
    monkeypatch.setitem(providers.ADAPTERS, "rtfut", Rt)
    api.store.append_bars("ES:FUT:2026-12", "1d", [bar("2026-11-06", 7402.0)], source="rtfut")
    api.store.append_quote("ES:FUT:2026-12", {"ts": "2026-11-09T05:55:00-05:00", "source": "rtfut", "price": 7410.5})
    assert api("/v1/bars/ES:FUT:2026-12")[1]["quality"] == "delayed"
    assert api("/v1/quotes/ES:FUT:2026-12")[1]["quality"] == "delayed"
    assert api("/v1/symbols")[1]["quality"] == "delayed"
