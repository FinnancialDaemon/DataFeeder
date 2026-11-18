"""Backward backfill: extend a symbol's history to older dates without touching a stored bar, a quote or the event outbox."""
import json
from datetime import datetime, timedelta, timezone

import pytest

from datafeeder import cli as df_cli, settings, sink
from datafeeder.clock import FakeClock
from datafeeder.collector import backfill, collect
from datafeeder.config import get_instance
from datafeeder.errors import FeedError
from datafeeder.fetch import Response
from datafeeder.providers import CboeProvider
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit
NOW = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)      # FakeClock default
LATER = NOW + timedelta(days=3)


def chart(*rows):
    return {"data": [{"date": d, "open": c * 0.9, "high": c + 1, "low": c * 0.5, "close": c, "volume": 100} for d, c in rows]}


class Fetcher:
    def __init__(self, charts):
        self.charts, self.calls = charts, []

    def fetch(self, req):
        self.calls.append(req.url)
        assert "/quotes/" not in req.url, "a backfill never fetches quotes"
        sym = req.url.rsplit("/", 1)[1].removesuffix(".json")
        value = self.charts.get(sym)
        if value is None:
            raise FeedError(f"{req.url}: HTTP 404")
        return Response(200, json.dumps(value), {})


RECENT = chart(("2026-01-02", 10), ("2026-01-05", 11))
FULL = chart(("2025-06-02", 5), ("2025-12-20", 9), ("2026-01-02", 10), ("2026-01-05", 11))


@pytest.fixture
def clock():
    return FakeClock(NOW)


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


def seeded(store, clock):
    f = Fetcher({"AAA": RECENT})
    collect(["AAA"], store, CboeProvider(), f, clock, backfill_days=30, kinds=("bars",))


def log_rows(store, sym="AAA"):
    return [tuple(r) for r in store.db.execute(
        "SELECT ts, ingest_time, source, close FROM bars_log WHERE symbol=? ORDER BY ts, ingest_time", (sym,)).fetchall()]


def test_older_bars_are_added_and_stored_bars_are_untouched(store, clock):
    seeded(store, clock)
    before_bars, before_log = store.read_bars("AAA"), log_rows(store)
    rep = backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": FULL}), clock)
    assert rep.ok and rep.new_bars == 2 and rep.revised_bars == 0 and rep.symbols_ok == 1
    bars = store.read_bars("AAA")
    assert [b["ts"] for b in bars] == ["2025-06-02", "2025-12-20", "2026-01-02", "2026-01-05"]
    assert bars[2:] == before_bars                                   # the stored bars are exactly as they were
    log = log_rows(store)
    assert log[2:] == before_log                                     # their history is untouched too
    assert [(r[0], r[2]) for r in log[:2]] == [("2025-06-02", "cboe"), ("2025-12-20", "cboe")]
    assert all(r[1] == log[2][1] for r in log[:2])                   # ingest_time = now of the backfill (same fake clock)


def test_new_rows_are_point_in_time_honest(store, clock):
    seeded(store, clock)
    clock.advance(days=3)
    start = clock.now()
    backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": FULL}), clock)
    # nothing about the old dates was known before the backfill ran: an as-of read at an earlier time lacks them
    early = store.read_bars_asof("AAA", "1d", start - timedelta(seconds=1))
    assert [b["ts"] for b in early] == ["2026-01-02", "2026-01-05"]
    assert len(store.read_bars_asof("AAA", "1d", start)) == 4


def test_days_limits_how_far_back(store, clock):
    seeded(store, clock)
    rep = backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": FULL}), clock, days=30)    # 2025-12-06 and later
    assert rep.new_bars == 1
    assert [b["ts"] for b in store.read_bars("AAA")] == ["2025-12-20", "2026-01-02", "2026-01-05"]


def test_a_second_run_adds_nothing(store, clock):
    seeded(store, clock)
    backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": FULL}), clock)
    rep = backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": FULL}), clock)
    assert rep.ok and rep.new_bars == 0 and rep.symbols_ok == 1
    assert len(store.read_bars("AAA")) == 4


def test_a_readjusted_overlap_refuses_the_symbol_and_changes_nothing(store, clock):
    seeded(store, clock)
    store.append_quote("AAA", {"ts": "2026-01-05T11:00:00", "price": 11.0, "source": "cboe"})
    before = (store.read_bars("AAA"), log_rows(store), store.read_adjustments(), store.last_quote("AAA"))
    halved = chart(("2025-06-02", 2.5), ("2025-12-20", 4.5), ("2026-01-02", 5), ("2026-01-05", 5.5))   # a 2:1 split re-adjustment
    rep = backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": halved}), clock)
    assert not rep.ok and rep.new_bars == 0 and rep.symbols_failed == 1 and rep.refused == ["AAA"]
    assert "re-adjust" in rep.errors[0] and "AAA" in rep.errors[0]
    assert (store.read_bars("AAA"), log_rows(store), store.read_adjustments(), store.last_quote("AAA")) == before


def test_a_small_difference_inside_the_tolerance_is_accepted(store, clock):
    seeded(store, clock)
    close = chart(("2025-12-20", 9), ("2026-01-02", 10.01), ("2026-01-05", 11))        # 0.1% off, tolerance 0.5%
    rep = backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": close}), clock)
    assert rep.ok and rep.new_bars == 1
    assert store.read_bars("AAA", start="2026-01-02", end="2026-01-02")[0]["close"] == 10     # stored value kept, not revised


def test_every_overlapping_bar_is_compared_not_only_three(store, clock):
    f = Fetcher({"AAA": chart(*[(f"2025-12-{d:02d}", 10) for d in range(10, 21)])})
    collect(["AAA"], store, CboeProvider(), f, clock, backfill_days=None, kinds=("bars",))
    rows = [("2025-12-01", 10)] + [(f"2025-12-{d:02d}", 20 if d == 14 else 10) for d in range(10, 21)]
    rep = backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": chart(*rows)}), clock)
    assert rep.refused == ["AAA"] and store.first_bar_ts("AAA") == "2025-12-10"


def test_a_symbol_with_no_stored_bars_is_refused(store, clock):
    rep = backfill(["ZZZ"], store, CboeProvider(), Fetcher({"ZZZ": FULL}), clock)
    assert rep.new_bars == 0 and rep.refused == ["ZZZ"] and "collect once" in rep.errors[0]
    assert store.read_bars("ZZZ") == []


def test_no_overlap_cannot_be_verified_and_is_refused(store, clock):
    seeded(store, clock)
    rep = backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": chart(("2025-06-02", 5), ("2025-06-03", 5))}), clock)
    assert rep.refused == ["AAA"] and "overlap" in rep.errors[0] and len(store.read_bars("AAA")) == 2


def test_one_failing_symbol_does_not_stop_the_others(store, clock):
    seeded(store, clock)
    collect(["BBB"], store, CboeProvider(), Fetcher({"BBB": RECENT}), clock, backfill_days=30, kinds=("bars",))
    rep = backfill(["AAA", "BBB"], store, CboeProvider(), Fetcher({"BBB": FULL}), clock)    # AAA gives a 404
    assert (rep.symbols_ok, rep.symbols_failed, rep.new_bars) == (1, 1, 2)
    assert len(store.read_bars("BBB")) == 4 and len(store.read_bars("AAA")) == 2


def test_no_event_is_queued_and_quotes_are_not_touched(store, clock, tmp_path):
    token = tmp_path / "tok"
    token.write_text("dfs_x")
    token.chmod(0o600)
    seeded(store, clock)
    store.append_quote("AAA", {"ts": "2026-01-05T11:00:00", "price": 11.0, "source": "cboe"})
    store.set_setting(sink.URL_KEY, "http://127.0.0.1:8704/v1", actor="t", reason="t")
    store.set_setting(sink.TOKEN_FILE_KEY, str(token), actor="t", reason="t")
    queued = store.sink_status()["queued"]
    backfill(["AAA"], store, CboeProvider(), Fetcher({"AAA": FULL}), clock)
    assert store.sink_status()["queued"] == queued
    assert store.last_quote("AAA")["price"] == 11.0 and store.table_count("quotes") == 1
    assert len(store.read_bars("AAA")) == 4


def test_prepend_bars_ignores_bars_not_older_than_the_first(store):
    store.append_bars("AAA", "1d", [{"ts": "2026-01-02", "open": 1, "high": 2, "low": 1, "close": 1.5, "volume": 1}], "cboe")
    n = store.prepend_bars("AAA", "1d", [
        {"ts": "2025-12-30", "open": 1, "high": 2, "low": 1, "close": 1.1, "volume": 1},
        {"ts": "2026-01-02", "open": 9, "high": 9, "low": 9, "close": 9, "volume": 9},      # not strictly older: dropped
        {"ts": "2026-01-03", "open": 9, "high": 9, "low": 9, "close": 9, "volume": 9}], "cboe")
    assert n == 1 and [b["ts"] for b in store.read_bars("AAA")] == ["2025-12-30", "2026-01-02"]
    assert store.read_bars("AAA")[1]["close"] == 1.5
    assert store.prepend_bars("NEW", "1d", [{"ts": "2025-01-01", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}], "cboe") == 0


# ---- the CLI (SQLite instance; the shared store tests above run on both backends) ------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=FakeClock(NOW), fetcher=fetcher)
    return code, "\n".join(lines)


def prepare(inst, rows=RECENT):
    cli(inst, "providers", "enable", "cboe")
    assert cli(inst, "collect", "once", "AAA", fetcher=Fetcher({"AAA": rows}))[0] in (0, 1)


def test_cli_backfill_extends_history(inst):
    prepare(inst)
    f = Fetcher({"AAA": FULL})
    code, text = cli(inst, "collect", "backfill", "AAA", fetcher=f)
    assert code == 0 and "2 new bars" in text, text
    assert len(f.calls) == 1 and "/quotes/" not in f.calls[0]
    assert cli(inst, "bars", "AAA")[1].splitlines()[0].startswith("2025-06-02")


def test_cli_days_and_provider_options(inst):
    prepare(inst)
    code, text = cli(inst, "collect", "backfill", "--days", "30", "--provider", "cboe", "aaa", fetcher=Fetcher({"AAA": FULL}))
    assert code == 0 and "1 new bars" in text
    assert cli(inst, "collect", "backfill", "--days", "0", "AAA", fetcher=Fetcher({}))[0] == 2
    assert cli(inst, "collect", "backfill", "--provider", "nope", "AAA", fetcher=Fetcher({}))[0] == 2


def test_cli_refusal_is_reported_and_exits_1(inst):
    prepare(inst)
    halved = chart(("2025-06-02", 2.5), ("2026-01-02", 5), ("2026-01-05", 5.5))
    code, text = cli(inst, "collect", "backfill", "AAA", fetcher=Fetcher({"AAA": halved}))
    assert code == 1 and "re-adjust" in text and "nothing changed" in text
    assert len(cli(inst, "bars", "AAA")[1].splitlines()) == 2


def test_cli_needs_an_enabled_provider_and_valid_symbols(inst):
    assert cli(inst, "collect", "backfill", "AAA", fetcher=Fetcher({}))[0] == 2          # nothing enabled
    prepare(inst)
    cli(inst, "providers", "disable", "cboe")
    code, text = cli(inst, "collect", "backfill", "AAA", fetcher=Fetcher({"AAA": FULL}))
    assert code == 2 and "enable" in text
    cli(inst, "providers", "enable", "cboe")
    assert cli(inst, "collect", "backfill", "bad symbol", fetcher=Fetcher({}))[0] == 2


def test_cli_honours_the_domain_allow_list(inst):
    prepare(inst)
    code, text = cli(inst, "collect", "backfill", "AAA")            # real fetcher, no domain allowed: refused before any network
    assert code == 1 and "domain not allowed" in text
    assert len(cli(inst, "bars", "AAA")[1].splitlines()) == 2


def test_cli_several_enabled_providers_need_provider_option(inst):
    prepare(inst)
    cli(inst, "providers", "enable", "yahoo")
    code, text = cli(inst, "collect", "backfill", "AAA", fetcher=Fetcher({"AAA": FULL}))
    assert code == 2 and "--provider" in text
