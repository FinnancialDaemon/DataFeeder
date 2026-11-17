"""The market clock: the pure phase function (DST, holidays, early closes), its stored settings, the scheduler gating quotes by phase,
and the CLI. No network; Postgres-specific checks skip without DATAFEEDER_TEST_PG_DSN."""
import json
from datetime import date, datetime, timedelta, timezone

import pytest

from datafeeder import cli as df_cli, market, providers, settings
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.crawler import ProviderConfig, Scheduler
from datafeeder.fetch import Request, Response
from conftest import needs_pg

pytestmark = pytest.mark.unit
C = market.EXAMPLE_CLOCK
H = market.EXAMPLE_HOLIDAYS


def utc(y, mo, d, h, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=timezone.utc)


@pytest.fixture
def store(store_kind, make_store):
    return make_store(store_kind, FakeClock(utc(2026, 11, 9, 15, 0)))


def phase(now, clock=C, holidays=H):
    return market.phase_at(now, clock, holidays)


# ---- pure phase function ---------------------------------------------------------------------------------------------
def test_a_normal_winter_day_in_new_york():           # Mon 2026-11-09, EST = UTC-5
    assert phase(utc(2026, 11, 9, 13, 29)).name == "paused"                         # 08:29
    p = phase(utc(2026, 11, 9, 13, 30))                                              # 08:30: lead before the 09:30 open
    assert p.name == "standard" and p.next_phase == "afterhours" and p.next_change == utc(2026, 11, 9, 21, 0)
    assert phase(utc(2026, 11, 9, 20, 59)).name == "standard"
    p = phase(utc(2026, 11, 9, 21, 0))                                               # 16:00 close
    assert p.name == "afterhours" and p.next_phase == "paused" and p.next_change == utc(2026, 11, 10, 1, 0)   # 20:00
    assert phase(utc(2026, 11, 10, 1, 0)).name == "paused"
    p = phase(utc(2026, 11, 10, 1, 30))
    assert p.name == "paused" and p.next_change == utc(2026, 11, 10, 13, 30) and p.next_phase == "standard"      # Tue 08:30


def test_it_follows_daylight_saving_never_a_fixed_local_hour():
    assert phase(utc(2026, 7, 6, 12, 29)).name == "paused" and phase(utc(2026, 7, 6, 12, 30)).name == "standard"      # EDT: 08:30 = 12:30 UTC
    assert phase(utc(2026, 7, 6, 19, 59)).name == "standard" and phase(utc(2026, 7, 6, 20, 0)).name == "afterhours"
    # The week the US clocks change (Sun 2026-11-01): Mon 11-02 is already EST.
    assert phase(utc(2026, 11, 2, 13, 29)).name == "paused" and phase(utc(2026, 11, 2, 13, 30)).name == "standard"
    # Mexico City is UTC-6 all year: an operator there sees the same UTC instants as 07:30 local in winter and 06:30 in summer.
    assert phase(utc(2026, 11, 9, 13, 30)).local_now.hour == 8


def test_weekends_and_full_holidays_are_paused_all_day():
    assert all(phase(utc(2026, 11, 7, h)).name == "paused" for h in range(2, 24, 3))        # Saturday (after Friday's 20:00 ET end)
    assert all(phase(utc(2026, 11, 8, h)).name == "paused" for h in range(0, 24, 3))        # Sunday
    assert all(phase(utc(2026, 11, 26, h)).name == "paused" for h in range(2, 24, 2))       # Thanksgiving (a Thursday)
    p = phase(utc(2026, 11, 26, 18))
    assert p.next_change == utc(2026, 11, 27, 13, 30) and p.next_phase == "standard"        # the day after: early close, lead 08:30
    p = phase(utc(2026, 11, 6, 22))                                                          # Fri after the close: afterhours until 20:00
    assert p.name == "afterhours" and p.next_change == utc(2026, 11, 7, 1, 0)
    assert phase(utc(2026, 11, 7, 2)).next_change == utc(2026, 11, 9, 13, 30)               # then the weekend: next is Monday 08:30


def test_an_early_close_day_uses_its_own_close():
    assert phase(utc(2026, 11, 27, 17, 59)).name == "standard"                              # 12:59
    p = phase(utc(2026, 11, 27, 18, 0))                                                      # 13:00 early close
    assert p.name == "afterhours" and p.next_change == utc(2026, 11, 28, 1, 0)
    assert phase(utc(2026, 11, 27, 13, 30)).name == "standard"                               # the lead is unchanged


def test_no_afterhours_when_the_end_is_not_after_an_early_close():
    c = market.MarketClock("America/New_York", "09:30", "16:00", 60, 3600, "16:30")
    hol = [market.Holiday("2026-11-27", "early", "17:00")]
    assert phase(utc(2026, 11, 27, 22, 30), c, hol).name == "paused"                         # 17:30 > the 16:30 end


def test_other_zones_and_lead_edge_cases():
    c = market.MarketClock("Europe/Madrid", "09:00", "17:30", 0, 1800, "19:00")
    assert phase(utc(2026, 11, 9, 7, 59), c, []).name == "paused" and phase(utc(2026, 11, 9, 8, 0), c, []).name == "standard"
    with pytest.raises(market.MarketError):
        market.phase_at(datetime(2026, 11, 9, 12), C, [])                                    # naive time refused


def test_validation_is_loud():
    bad = [dict(tz="Mars/Base"), dict(open="9:30"), dict(close="09:00"), dict(lead_minutes=-1), dict(lead_minutes=571),
           dict(lead_minutes=True), dict(afterhours_interval_s=59), dict(afterhours_end="16:00"), dict(open="25:00")]
    for change in bad:
        with pytest.raises(market.MarketError):
            market.validate_clock(market.MarketClock(**{**C.__dict__, **change}))
    for h in (market.Holiday("2026-02-30", "closed"), market.Holiday("26-01-01", "closed"), market.Holiday("2026-01-02", "early", None),
              market.Holiday("2026-01-02", "closed", "13:00"), market.Holiday("2026-01-02", "half")):
        with pytest.raises(market.MarketError):
            market.validate_holiday(h)


def _easter(y):                                          # anonymous Gregorian algorithm
    a, b, c = y % 19, y // 100, y % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month, day = divmod(h + l - 7 * m + 114, 31)
    return date(y, month, day + 1)


def _nth_weekday(y, m, weekday, n):
    d = date(y, m, 1)
    d += timedelta(days=(weekday - d.weekday()) % 7)
    return d + timedelta(weeks=n - 1)


def _observed(d):
    return d - timedelta(days=1) if d.weekday() == 5 else d + timedelta(days=1) if d.weekday() == 6 else d


def test_the_example_holidays_match_the_nyse_rules():
    closed = {h.day: h for h in H if h.kind == "closed"}
    for y in (2026, 2027):
        last_monday_may = max(d for d in (date(y, 5, 1) + timedelta(days=i) for i in range(31)) if d.month == 5 and d.weekday() == 0)
        expected = {
            _nth_weekday(y, 1, 0, 3), _nth_weekday(y, 2, 0, 3), _easter(y) - timedelta(days=2), last_monday_may,
            _observed(date(y, 6, 19)), _observed(date(y, 7, 4)), _nth_weekday(y, 9, 0, 1), _nth_weekday(y, 11, 3, 4),
            _observed(date(y, 12, 25)), date(y, 1, 1)}
        got = {date.fromisoformat(d) for d in closed if d.startswith(str(y))}
        assert got == expected, (y, sorted(got ^ expected))
    assert all(date.fromisoformat(d).weekday() < 5 for d in closed)                         # never on a weekend
    early = {h.day for h in H if h.kind == "early"}
    assert early == {"2026-11-27", "2026-12-24", "2027-11-26"} and all(h.close == "13:00" for h in H if h.kind == "early")
    assert not early & set(closed)
    assert all(date.fromisoformat(d) == _nth_weekday(date.fromisoformat(d).year, 11, 3, 4) + timedelta(days=1) or d.endswith("12-24") for d in early)


# ---- stored settings (both backends) ---------------------------------------------------------------------------------
def test_stored_clock_seeds_validation_and_history(store):
    assert market.stored_clock(store) == C and set(market.clock_sources(store).values()) == {"example seed"}
    merged = market.set_clock(store, {"tz": "America/Mexico_City", "lead_minutes": 30}, actor="t", reason="t")
    assert merged.tz == "America/Mexico_City" and market.stored_clock(store).lead_minutes == 30 and market.stored_clock(store).open == "09:30"
    assert market.clock_sources(store)["tz"] == "stored" and market.clock_sources(store)["open"] == "example seed"
    with pytest.raises(market.MarketError):
        market.set_clock(store, {"close": "09:00"}, actor="t", reason="t")
    with pytest.raises(market.MarketError):
        market.set_clock(store, {"bogus": 1}, actor="t", reason="t")
    assert market.stored_clock(store).close == "16:00"                                      # a refused change stored nothing
    store.set_setting("market.open", "nonsense", actor="t", reason="t")                    # a corrupt value falls back to the seed
    assert market.stored_clock(store) == C


def test_holidays_list_copies_the_examples_on_first_change(store):
    assert not market.holidays_stored(store) and market.stored_holidays(store) == list(H)
    market.add_holiday(store, "2026-12-31", "early", "13:00", "test", actor="t", reason="t")
    got = {h.day: h for h in market.stored_holidays(store)}
    assert market.holidays_stored(store) and got["2026-12-31"].close == "13:00" and "2026-11-26" in got and len(got) == len(H) + 1
    market.remove_holiday(store, "2026-11-26", actor="t", reason="t")
    assert "2026-11-26" not in {h.day for h in market.stored_holidays(store)}
    with pytest.raises(market.MarketError):
        market.remove_holiday(store, "2030-01-01", actor="t", reason="t")
    market.reset_holidays(store, actor="t", reason="t")
    assert market.stored_holidays(store) == list(H)
    assert market.current_phase(store, utc(2026, 11, 9, 14)).name == "standard"


# ---- the scheduler follows the phase ---------------------------------------------------------------------------------
class Q:
    name, quality, timeframes, futures = "fakeq", "n/a", ("1d",), False

    def bars_request(self, symbol, timeframe="1d"):
        return Request(f"https://fake.test/bars/{symbol}")

    def parse_bars(self, text, since=None):
        return []

    def quote_request(self, symbol):
        return Request(f"https://fake.test/quote/{symbol}")

    def parse_quote(self, text):
        return {"ts": "2026-11-09T14:00:00+00:00", "source": "fakeq", "price": 1.5, "bid": None, "ask": None, "volume": None, "prev_close": None}


class F:
    def __init__(self):
        self.calls = []

    def fetch(self, req):
        self.calls.append(req.url)
        return Response(200, json.dumps({}), {})


def sched(store, clock, fetcher, interval=900):
    store.clock = clock
    cfg = [ProviderConfig("p", "fakeq", interval, None, True)]
    return Scheduler(store, fetcher, clock, cfg, ["AAA"], market=lambda now: market.current_phase(store, now), rng=lambda: 0.0)


@pytest.fixture(autouse=True)
def fake_adapter(monkeypatch):
    monkeypatch.setitem(providers.ADAPTERS, "fakeq", Q)


def quotes(f):
    return sum("/quote/" in c for c in f.calls)


def test_quotes_run_at_standard_speed_hourly_after_close_and_not_at_all_when_paused(store):
    clock, f = FakeClock(utc(2026, 11, 9, 12, 0)), F()                       # Mon 07:00 ET: paused
    s = sched(store, clock, f)
    assert s.tick() == {} and f.calls == []
    assert "p" not in {h["source"]: h for h in store.source_health()}        # paused is not a failure: no health row at all
    clock.advance(minutes=91)                                                # 08:31 ET: the lead restored standard speed, runs at once
    assert set(s.tick()) == {"p"}
    for _ in range(4):                                                       # 900 s interval inside the session
        clock.advance(minutes=3)
        assert s.tick() == {}
    clock.advance(minutes=3)                                                 # 15 minutes passed
    assert set(s.tick()) == {"p"}
    clock._now = utc(2026, 11, 9, 20, 59)
    s.tick()
    n = quotes(f)
    clock._now = utc(2026, 11, 9, 21, 0, )                                   # 16:00: afterhours starts, first run right away
    assert set(s.tick()) == {"p"} and quotes(f) == n + 1
    clock.advance(minutes=30)
    assert s.tick() == {}                                                    # hourly now, not 900 s
    clock.advance(minutes=31)
    assert set(s.tick()) == {"p"}
    clock._now = utc(2026, 11, 10, 1, 5)                                     # past 20:00 ET: paused
    assert s.tick() == {} and s.tick() == {}
    clock._now = utc(2026, 11, 10, 13, 29)
    assert s.tick() == {}
    clock._now = utc(2026, 11, 10, 13, 30)                                   # Tue 08:30 ET
    assert set(s.tick()) == {"p"}
    assert {h["source"]: h["ok"] for h in store.source_health()}["p"] is True


def test_paused_never_marks_a_source_failing_and_weekend_and_holiday_are_quiet(store):
    clock, f = FakeClock(utc(2026, 11, 7, 15, 0)), F()                       # Saturday
    s = sched(store, clock, f)
    for _ in range(3):
        assert s.tick() == {}
        clock.advance(hours=12)
    assert f.calls == []
    clock._now = utc(2026, 11, 26, 15, 0)                                    # Thanksgiving
    assert s.tick() == {} and f.calls == []
    assert store.source_health() == []


def test_collect_once_ignores_the_phase_and_a_broken_market_setting_does_not_stop_quotes(store):
    clock, f = FakeClock(utc(2026, 11, 7, 15, 0)), F()
    s = sched(store, clock, f)
    assert set(s.collect_once()) == {"p"}                                    # explicit run on a Saturday
    clock._now = utc(2026, 11, 9, 15, 0)
    s2 = Scheduler(store, f, clock, [ProviderConfig("p", "fakeq", 900, None, True)], ["AAA"], market=lambda now: 1 / 0)
    assert set(s2.tick()) == {"p"}                                           # fails open
    assert {h["source"]: h["ok"] for h in store.source_health()}["market:clock"] is False


# ---- CLI -------------------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, clock=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=clock or FakeClock(utc(2026, 11, 9, 15, 0)))
    return code, "\n".join(lines)


def test_cli_market_show_set_and_holidays(inst):
    code, text = cli(inst, "market", "show")
    assert code == 0 and "America/New_York" in text and "example, not a recommendation" in text and "now: standard" in text
    assert "next change to afterhours at 2026-11-09 16:00" in text
    code, text = cli(inst, "market", "set", "--tz", "America/Mexico_City", "--open", "08:30", "--close", "15:00", "--lead-minutes", "45",
                     "--afterhours-interval", "1800", "--afterhours-end", "19:00")
    assert code == 0 and "America/Mexico_City" in text and "example" not in text and "now: standard" in text
    assert cli(inst, "market", "set", "--close", "08:00")[0] == 2 and cli(inst, "market", "set")[0] == 2
    assert cli(inst, "market", "set", "--tz", "Nowhere/Land")[0] == 2
    code, text = cli(inst, "market", "holidays", "list")
    assert code == 0 and "2026-11-26  closed  Thanksgiving Day" in text and "example, not a recommendation" in text
    assert cli(inst, "market", "holidays", "add", "2026-11-09", "--kind", "closed", "--name", "test day")[0] == 0
    assert "2026-11-09  closed  test day" in cli(inst, "market", "holidays", "list")[1] and "stored list" in cli(inst, "market", "holidays", "list")[1]
    assert "now: paused" in cli(inst, "market", "show", clock=FakeClock(utc(2026, 11, 9, 21, 0)))[1]
    assert cli(inst, "market", "holidays", "add", "2026-11-10", "--kind", "early")[0] == 2            # an early close needs its time
    assert cli(inst, "market", "holidays", "add", "2026-11-10", "--kind", "early", "--close", "12:00")[0] == 0
    assert cli(inst, "market", "holidays", "rm", "2026-11-09")[0] == 0 and cli(inst, "market", "holidays", "rm", "2026-11-09")[0] == 2
    assert cli(inst, "market", "holidays", "reset")[0] == 0 and "example" in cli(inst, "market", "holidays", "list")[1]
    assert "2026-11-27  early close 13:00" in cli(inst, "market", "holidays", "examples")[1]


def test_status_shows_the_phase_and_the_real_backend(inst):
    code, text = cli(inst, "status")
    first = text.splitlines()[0]
    assert code == 0 and first.startswith("sqlite (market.db): ") and "market: standard, next change to afterhours at Mon 16:00" in text
    code, text = cli(inst, "status", clock=FakeClock(utc(2026, 11, 8, 15, 0)))
    assert "market: paused, next change to standard at Mon 08:30" in text


@needs_pg
def test_status_label_on_postgres_and_settings_roundtrip(make_store):
    store = make_store("postgres", FakeClock(utc(2026, 11, 9, 15, 0)))
    market.set_clock(store, {"lead_minutes": 20}, actor="t", reason="t")
    market.add_holiday(store, "2026-12-31", "closed", actor="t", reason="t")
    assert market.stored_clock(store).lead_minutes == 20 and "2026-12-31" in {h.day for h in market.stored_holidays(store)}
    assert market.current_phase(store, utc(2026, 11, 9, 13, 20)).name == "paused"           # 08:20 ET, lead 20 -> starts 09:10
