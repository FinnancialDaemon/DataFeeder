"""Calendar rows the latest successful collection did not confirm (review finding R2, decided 2026-11-30): a report that moved out of the
collected window or was cancelled stays stored at its old date, marked unconfirmed (never deleted for this), and the calendar says so.

`fetched_at` cannot tell it: an enrichment that changes a row restamps another source's row, one that changes nothing leaves it. The mark
is its own pair of columns: `unconfirmed_since` and `moved_to`. Only the source that owns a row's date marks it; a partial, failed, empty
or suspiciously short answer marks nothing. No network: fake fetchers.
"""
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone

import pytest

from datafeeder import api as df_api, cli as df_cli, earnings
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.errors import FeedError
from datafeeder.providers import AlphaVantageProvider, NasdaqProvider
from datafeeder.store import MarketStore

pytestmark = pytest.mark.unit

NOW = datetime(2026, 11, 27, 15, 0, tzinfo=timezone.utc)
TODAY, END = "2026-11-27", "2026-12-25"
HEADER = "symbol,name,reportDate,fiscalDateEnding,estimate,currency,timeOfTheDay\n"


@pytest.fixture
def clock():
    return FakeClock(NOW)


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


class AV(AlphaVantageProvider):
    def earnings_calendar_request(self, start, end):
        return None


class _Answer:
    def __init__(self, text):
        self.text = text


class _Fetch:
    def __init__(self, answer):
        self.answer = answer

    def fetch(self, req):
        return _Answer(self.answer(req))


def av_line(symbol, report, period="2026-10-31"):
    return f"{symbol},x,{report},{period},1.0,USD,\n"


def run_av(store, clock, *lines, start=TODAY, end=END, fail=False):
    clock.advance(seconds=60)

    def answer(_req):
        if fail:
            raise FeedError("HTTP 500")
        return HEADER + "".join(lines)
    return earnings.collect_calendar(store, AV(), _Fetch(answer), clock, start, end)


def nq_row(symbol, period="Oct/2026"):
    return {"symbol": symbol, "time": "time-not-supplied", "fiscalQuarterEnding": period, "marketCap": "$5,000,000,000",
            "noOfEsts": "4", "epsForecast": "$1"}


def run_nq(store, clock, by_day, *, start=TODAY, end=END, failing=()):
    clock.advance(seconds=60)

    def answer(req):
        day = req.params["date"]
        if day in failing:
            raise FeedError("HTTP 403")
        return json.dumps({"data": {"asOf": "x", "rows": by_day.get(day, [])}})
    return earnings.collect_calendar(store, NasdaqProvider(), _Fetch(answer), clock, start, end)


def state(store, start="2026-01-01", end="2027-12-31"):
    """{(symbol, report_date): confirmed} of the calendar."""
    return {(r["symbol"], r["report_date"]): earnings.calendar_item(r)["confirmed"] for r in store.read_earnings_calendar(start, end)}


# ---- the main source ---------------------------------------------------------------------------------------------------
def test_a_report_moved_beyond_the_window_is_marked_not_deleted_and_the_new_date_is_not_stored(store, clock):
    run_av(store, clock, av_line("XYZ", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    res = run_av(store, clock, av_line("XYZ", "2027-01-14"), av_line("KEEP", "2026-12-10"))
    assert res["errors"] == [] and res["unconfirmed"] == 1 and res["confirmation_skipped"] is None
    assert state(store) == {("XYZ", "2026-12-10"): False, ("KEEP", "2026-12-10"): True}
    assert store.read_earnings("XYZ")[0]["moved_to"] == "2027-01-14"


def test_a_move_beyond_the_window_is_seen_for_a_row_outside_the_window_too(store, clock):
    run_av(store, clock, av_line("XYZ", "2026-12-30"), end="2027-01-10")
    run_av(store, clock, av_line("XYZ", "2027-02-02"), av_line("KEEP", "2026-12-10"))      # collected to 12-25 only
    assert state(store)[("XYZ", "2026-12-30")] is False


def test_a_cancelled_report_is_marked_and_listing_it_again_confirms_it(store, clock):
    run_av(store, clock, av_line("CNCL", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    first = store.read_earnings("CNCL")[0]
    assert run_av(store, clock, av_line("KEEP", "2026-12-10"))["unconfirmed"] == 1
    gone = store.read_earnings("CNCL")[0]
    assert gone["unconfirmed_since"] > first["fetched_at"] and gone["fetched_at"] == first["fetched_at"]
    again = run_av(store, clock, av_line("KEEP", "2026-12-10"))
    assert again["unconfirmed"] == 0                                   # marked once; the first time stays
    assert store.read_earnings("CNCL")[0]["unconfirmed_since"] == gone["unconfirmed_since"]
    run_av(store, clock, av_line("CNCL", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    row = store.read_earnings("CNCL")[0]
    assert row["unconfirmed_since"] is None and row["moved_to"] is None


@pytest.mark.parametrize("kind", ["failed", "empty", "not_csv"])
def test_a_failed_or_empty_answer_marks_nothing(store, clock, kind):
    run_av(store, clock, av_line("AAA", "2026-12-10"), av_line("BBB", "2026-12-11"))
    if kind == "failed":
        res = run_av(store, clock, fail=True)
    elif kind == "empty":
        res = run_av(store, clock)
    else:
        clock.advance(seconds=60)
        res = earnings.collect_calendar(store, AV(), _Fetch(lambda r: '{"Information": "limit"}'), clock, TODAY, END)
    assert res["unconfirmed"] == 0 and set(state(store).values()) == {True}


def test_a_narrower_window_marks_only_its_own_days(store, clock):
    run_av(store, clock, av_line("EARLY", "2026-12-02"), av_line("LATE", "2026-12-20"), av_line("KEEP", "2026-12-03"))
    run_av(store, clock, av_line("KEEP", "2026-12-03"), end="2026-12-07")
    assert state(store) == {("EARLY", "2026-12-02"): False, ("LATE", "2026-12-20"): True, ("KEEP", "2026-12-03"): True}


def test_past_and_todays_rows_and_reported_ones_are_never_marked(store, clock):
    store.earnings_write([{"symbol": s, "report_date": d, "period_end": None, "timing": "unknown", "currency": "USD", "estimate": None,
                           "actual": a} for s, d, a in (("PAST", "2026-11-24", None), ("NOWW", TODAY, None),
                                                        ("DONE", "2026-12-10", 1.2))], "alphavantage")
    res = run_av(store, clock, av_line("KEEP", "2026-12-10"), start="2026-11-20")
    assert res["unconfirmed"] == 0 and set(state(store).values()) == {True}


def many(n, report="2026-12-10", prefix="S"):
    return [av_line(f"{prefix}{i:02d}", report) for i in range(n)]


def test_a_much_shorter_answer_is_taken_as_truncated_and_marks_nothing(store, clock):
    run_av(store, clock, *many(40))
    res = run_av(store, clock, *many(20), av_line("NEW", "2026-12-11"))
    assert res["unconfirmed"] == 0 and "20 of the 40" in res["confirmation_skipped"]
    assert res["errors"] == [] and res["new"] == 1                     # what it holds is still stored
    assert set(state(store).values()) == {True}
    res = run_av(store, clock, *many(35))                              # a normal answer marks again
    assert res["confirmation_skipped"] is None and res["unconfirmed"] == 6


def test_an_explicit_move_is_marked_even_in_a_short_answer(store, clock):
    run_av(store, clock, *many(40))
    res = run_av(store, clock, av_line("S00", "2027-01-20"), av_line("S01", "2026-12-10"))
    assert res["confirmation_skipped"] and res["unconfirmed"] == 1
    assert state(store)[("S00", "2026-12-10")] is False and state(store)[("S39", "2026-12-10")] is True


# ---- two sources -------------------------------------------------------------------------------------------------------
def test_nasdaq_listing_the_same_date_confirms_a_row_the_main_source_left_out(store, clock):
    run_av(store, clock, av_line("AAA", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    run_nq(store, clock, {"2026-12-10": [nq_row("AAA")]})
    run_av(store, clock, av_line("KEEP", "2026-12-10"))
    assert state(store)[("AAA", "2026-12-10")] is False
    run_nq(store, clock, {"2026-12-10": [nq_row("AAA")]})            # nothing else changes on the row
    assert state(store)[("AAA", "2026-12-10")] is True
    assert store.read_earnings("AAA")[0]["provider"] == "alphavantage"


def test_nasdaq_never_revives_a_report_the_main_source_moved(store, clock):
    run_av(store, clock, av_line("XYZ", "2026-12-10"))
    run_nq(store, clock, {"2026-12-10": [nq_row("XYZ")]})
    run_av(store, clock, av_line("XYZ", "2027-01-14"), av_line("KEEP", "2026-12-10"))
    run_nq(store, clock, {"2026-12-10": [nq_row("XYZ")]})
    assert state(store)[("XYZ", "2026-12-10")] is False


def test_nasdaq_absence_or_another_date_never_marks_a_main_row(store, clock):
    run_av(store, clock, av_line("AAA", "2026-12-10"), av_line("BBB", "2026-12-15"))
    res = run_nq(store, clock, {"2026-12-10": [nq_row("OTHER")], "2026-12-16": [nq_row("BBB")]})
    assert res["unconfirmed"] == 0
    assert state(store)[("AAA", "2026-12-10")] is True and state(store)[("BBB", "2026-12-15")] is True


def test_a_report_only_nasdaq_had_is_marked_when_nasdaq_drops_it(store, clock):
    run_nq(store, clock, {"2026-12-10": [nq_row("QQQX"), nq_row("KEEP")]})
    res = run_nq(store, clock, {"2026-12-10": [nq_row("KEEP")]})
    assert res["unconfirmed"] == 1
    assert state(store) == {("QQQX", "2026-12-10"): False, ("KEEP", "2026-12-10"): True}
    run_nq(store, clock, {"2026-12-10": [nq_row("KEEP"), nq_row("QQQX")]})
    assert set(state(store).values()) == {True}


def test_the_main_source_never_marks_a_report_only_nasdaq_has(store, clock):
    run_nq(store, clock, {"2026-12-10": [nq_row("QQQX")]})
    assert run_av(store, clock, av_line("KEEP", "2026-12-10"))["unconfirmed"] == 0


@pytest.mark.parametrize("how", ["failed_day", "empty_day"])
def test_a_nasdaq_day_that_fails_or_answers_nothing_marks_nothing_on_it(store, clock, how):
    both = {"2026-12-10": [nq_row("AAA"), nq_row("BBB")], "2026-12-11": [nq_row("CCC"), nq_row("DDD")]}
    run_nq(store, clock, both)
    later = {"2026-12-11": [nq_row("CCC")]}
    res = run_nq(store, clock, later, failing=("2026-12-10",) if how == "failed_day" else ())
    assert bool(res["errors"]) is (how == "failed_day") and res["unconfirmed"] == 1
    assert state(store) == {("AAA", "2026-12-10"): True, ("BBB", "2026-12-10"): True, ("CCC", "2026-12-11"): True,
                            ("DDD", "2026-12-11"): False}


def test_a_collection_that_gets_no_day_at_all_marks_nothing(store, clock):
    run_nq(store, clock, {"2026-12-10": [nq_row("AAA")]})
    days = [(date.fromisoformat(TODAY) + timedelta(days=i)).isoformat() for i in range(29)]
    assert run_nq(store, clock, {}, failing=days)["unconfirmed"] == 0
    assert run_nq(store, clock, {})["unconfirmed"] == 0
    assert set(state(store).values()) == {True}


# ---- the per-symbol collection -----------------------------------------------------------------------------------------
def test_a_symbol_collection_marks_a_report_the_provider_places_outside_the_window(store, clock):
    run_av(store, clock, av_line("XYZ", "2026-12-10"))
    clock.advance(seconds=60)
    res = earnings.collect(["XYZ"], store, AV(), _Fetch(lambda r: HEADER + av_line("XYZ", "2027-01-14")), clock, TODAY, END)
    assert res["errors"] == [] and res["unconfirmed"] == 1 and state(store) == {("XYZ", "2026-12-10"): False}


# ---- what readers see --------------------------------------------------------------------------------------------------
def test_the_api_and_the_cli_say_which_rows_are_unconfirmed(store, clock, tmp_path):
    run_av(store, clock, av_line("CNCL", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    run_av(store, clock, av_line("KEEP", "2026-12-10"))
    auth = AuthStore(tmp_path / "auth.db", clock)
    secret = auth.create("reader", ["read"], ttl="30d")[1]
    auth.close()
    app = df_api.FeederApp(df_api.FeederContext(store, tmp_path / "auth.db", clock))
    hdr = {"Authorization": f"Bearer {secret}"}
    r = app.handle("GET", f"/v1/earnings/calendar?from={TODAY}&to={END}", hdr)
    assert {i["symbol"]: i["confirmed"] for i in r.body["items"]} == {"CNCL": False, "KEEP": True}
    one = app.handle("GET", f"/v1/earnings?symbol=CNCL&from={TODAY}", hdr)
    assert [i["confirmed"] for i in one.body["items"]] == [False]


def test_cli_collect_reports_the_marks_and_show_names_them(temp_home, clock):
    inst = get_instance("paper", temp_home)

    def cli(*argv, fetcher=None):
        lines = []
        clock.advance(seconds=60)
        code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                          clock=clock, fetcher=fetcher)
        return code, "\n".join(lines)

    def serving(*names):
        rows = {"2026-12-10": [nq_row(n) for n in names]}
        return _Fetch(lambda req: json.dumps({"data": {"asOf": "x", "rows": rows.get(req.params["date"], [])}}))

    argv = ("earnings", "collect", "--all", "--provider", "nasdaq", "--from", TODAY, "--to", END)
    cli(*argv, fetcher=serving("QQQX", "KEEP"))
    code, text = cli(*argv, "--json", fetcher=serving("KEEP"))
    assert code == 0 and json.loads(text)["unconfirmed"] == 1
    code, text = cli(*argv, fetcher=serving("OTHER"))
    assert code == 0 and "1 no longer confirmed" in text
    assert "not confirmed" in cli("earnings", "show", "QQQX")[1]
    assert "not confirmed" in cli("earnings", "calendar", "--from", TODAY, "--to", END)[1]


# ---- the next report, labelled (decided 2026-11-30): still shown, never as confirmed, with the new date when it is known ----
def reader(store, clock, tmp_path):
    auth = AuthStore(tmp_path / "auth.db", clock)
    secret = auth.create("reader", ["read"], ttl="30d")[1]
    auth.close()
    app = df_api.FeederApp(df_api.FeederContext(store, tmp_path / "auth.db", clock))
    hdr = {"Authorization": f"Bearer {secret}"}
    return lambda path: app.handle("GET", path, hdr).body


def summary(body):
    return body["next_report_date"], body["next_report_confirmed"], body["next_report_moved_to"]


def test_a_confirmed_next_report_says_so(store, clock, tmp_path):
    run_av(store, clock, av_line("XYZ", "2026-12-10"))
    body = reader(store, clock, tmp_path)(f"/v1/earnings?symbol=XYZ&from={TODAY}")
    assert summary(body) == ("2026-12-10", True, None)
    assert [(i["confirmed"], i["moved_to"]) for i in body["items"]] == [(True, None)]


def test_a_moved_next_report_is_still_shown_not_confirmed_with_its_new_date(store, clock, tmp_path):
    run_av(store, clock, av_line("XYZ", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    run_av(store, clock, av_line("XYZ", "2027-01-14"), av_line("KEEP", "2026-12-10"))
    get = reader(store, clock, tmp_path)
    body = get(f"/v1/earnings?symbol=XYZ&from={TODAY}")
    assert summary(body) == ("2026-12-10", False, "2027-01-14")
    assert [(i["report_date"], i["confirmed"], i["moved_to"]) for i in body["items"]] == [("2026-12-10", False, "2027-01-14")]
    items = get(f"/v1/earnings/calendar?from={TODAY}&to={END}")["items"]
    assert {i["symbol"]: i["moved_to"] for i in items} == {"KEEP": None, "XYZ": "2027-01-14"}


def test_a_cancelled_next_report_is_still_shown_without_a_new_date(store, clock, tmp_path):
    run_av(store, clock, av_line("CNCL", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    run_av(store, clock, av_line("KEEP", "2026-12-10"))
    body = reader(store, clock, tmp_path)(f"/v1/earnings?symbol=CNCL&from={TODAY}")
    assert summary(body) == ("2026-12-10", False, None)


def test_a_new_date_is_known_after_the_old_one_has_passed(store, clock, tmp_path):
    run_av(store, clock, av_line("XYZ", "2026-12-10"), av_line("KEEP", "2026-12-10"))
    run_av(store, clock, av_line("XYZ", "2027-01-14"), av_line("KEEP", "2026-12-10"))
    clock.advance(days=20)                                                  # 2026-12-17: the old date is behind
    body = reader(store, clock, tmp_path)(f"/v1/earnings?symbol=XYZ&from={TODAY}")
    assert summary(body) == (None, None, "2027-01-14")


def test_a_moved_date_matters_only_when_it_comes_before_the_next_stored_report(store, clock):
    rows = [{"report_date": "2026-11-20", "unconfirmed_since": "x", "moved_to": "2027-01-14"},
            {"report_date": "2027-03-10", "unconfirmed_since": None, "moved_to": None}]
    assert earnings.upcoming(rows, "2027-03-10", TODAY) == (True, "2027-01-14")
    assert earnings.upcoming(rows, "2027-01-14", TODAY)[1] is None        # the new date is the stored next one
    assert earnings.upcoming(rows, "2027-03-10", "2027-01-15")[1] is None  # the new date is behind too


def test_the_cli_show_labels_the_next_report(temp_home, clock):
    inst = get_instance("paper", temp_home)

    def cli(*argv, fetcher=None):
        lines = []
        clock.advance(seconds=60)
        code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                          clock=clock, fetcher=fetcher)
        assert code == 0, lines
        return lines[-1] if argv[1] == "show" else "\n".join(lines)

    def serving(by_symbol):
        rows = {}
        for name, day in by_symbol.items():
            rows.setdefault(day, []).append(nq_row(name))
        return _Fetch(lambda req: json.dumps({"data": {"asOf": "x", "rows": rows.get(req.params["date"], [])}}))

    argv = ("earnings", "collect", "--all", "--provider", "nasdaq", "--from", TODAY, "--to", END)
    cli(*argv, fetcher=serving({"QQQX": "2026-12-10", "KEEP": "2026-12-10"}))
    assert cli("earnings", "show", "QQQX") == "next report: 2026-12-10"
    cli(*argv, fetcher=serving({"KEEP": "2026-12-10"}))
    assert cli("earnings", "show", "QQQX") == "next report: 2026-12-10 (not confirmed)"


@pytest.mark.parametrize("answer,line", [
    (("2026-12-10", False, "2027-01-14"), "next report: 2026-12-10 (not confirmed; moved to 2027-01-14, not confirmed)"),
    (("2027-03-10", True, "2027-01-14"), "next report: 2027-03-10 (an earlier report was moved to 2027-01-14, not confirmed)"),
    ((None, None, "2027-01-14"), "next report: none stored (a report was moved to 2027-01-14, not confirmed)"),
    ((None, None, None), "next report: none stored"),
])
def test_the_next_report_line(answer, line):
    keys = ("next_report_date", "next_report_confirmed", "next_report_moved_to")
    assert df_cli._next_report_line(dict(zip(keys, answer))) == line


# ---- existing databases ------------------------------------------------------------------------------------------------
OLD_SCHEMA = """
CREATE TABLE earnings (symbol TEXT NOT NULL, report_date TEXT NOT NULL, period_end TEXT, timing TEXT NOT NULL, currency TEXT,
  estimate REAL, actual REAL, market_cap REAL, num_estimates INTEGER, provider TEXT NOT NULL, fetched_at TEXT NOT NULL,
  PRIMARY KEY (symbol, report_date));
INSERT INTO earnings VALUES ('AAA','2026-12-10','2026-10-31','unknown',NULL,NULL,NULL,5e9,4,'alphavantage','2026-11-20T00:00:00.000000Z');
"""


def old_file(path):
    db = sqlite3.connect(path)
    db.executescript(OLD_SCHEMA)
    db.commit()
    db.close()
    return path


def test_rows_of_an_existing_sqlite_database_start_confirmed(tmp_path, clock):
    s = MarketStore(old_file(tmp_path / "market.db"), clock)
    try:
        assert state(s) == {("AAA", "2026-12-10"): True}
        run_av(s, clock, av_line("KEEP", "2026-12-10"))
        assert state(s)[("AAA", "2026-12-10")] is False
    finally:
        s.close()
    MarketStore(tmp_path / "market.db", clock).close()                      # a second open is a no-op


def test_an_old_database_can_still_be_read_as_a_migration_source(tmp_path, clock):
    from datafeeder import migrate
    s = MarketStore(old_file(tmp_path / "old.db"), clock, readonly=True)
    try:
        columns = migrate.MARKET["earnings"][0]
        assert {"unconfirmed_since", "moved_to"} <= set(columns)
        (batch,) = s.stream_rows("earnings", columns, "symbol")
        row = dict(zip(columns, batch[0]))
        assert row["symbol"] == "AAA" and row["unconfirmed_since"] is None and row["moved_to"] is None
    finally:
        s.close()


def test_an_existing_postgres_schema_gains_the_columns(pg_dsn, pg_schema, clock):
    import psycopg

    from datafeeder.pgstore import PostgresMarketStore

    s = PostgresMarketStore(pg_dsn, pg_schema, clock)
    run_av(s, clock, av_line("AAA", "2026-12-10"))
    s.close()
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(f"ALTER TABLE {pg_schema}.earnings DROP COLUMN unconfirmed_since, DROP COLUMN moved_to")
    s = PostgresMarketStore(pg_dsn, pg_schema, clock)
    try:
        assert state(s) == {("AAA", "2026-12-10"): True}
        run_av(s, clock, av_line("KEEP", "2026-12-10"))
        assert state(s)[("AAA", "2026-12-10")] is False
    finally:
        s.close()


# ---- the cut-short guard compares overlap, per day for a by-day source (second review) -------------------------------
def nq_names(prefix, n):
    return [f"{prefix}{i:02d}" for i in range(n)]


def two_sources(store, clock):
    """200 rows the main source owns on one day, 40 only Nasdaq has on another; Nasdaq's full answer."""
    shared = nq_names("AV", 100)
    run_av(store, clock, *(av_line(s, "2026-12-08") for s in shared))
    full = {"2026-12-08": [nq_row(s) for s in shared], "2026-12-10": [nq_row(s) for s in nq_names("NQ", 40)]}
    run_nq(store, clock, full)
    return full


def unconfirmed(store):
    return sorted(s for (s, _), ok in state(store).items() if not ok)


@pytest.mark.parametrize("left", [["NQ00"], ["ZZZZ"]])
def test_one_day_cut_short_marks_nothing_on_it_however_much_the_other_days_list(store, clock, left):
    full = two_sources(store, clock)
    res = run_nq(store, clock, {**full, "2026-12-10": [nq_row(s) for s in left]})
    assert res["unconfirmed"] == 0 and unconfirmed(store) == []
    assert "2026-12-10" in res["confirmation_skipped"] and "40" in res["confirmation_skipped"]


def test_the_other_days_still_mark_when_one_day_is_cut_short(store, clock):
    full = two_sources(store, clock)
    full["2026-12-11"] = [nq_row("GONE"), nq_row("KEEP")]
    run_nq(store, clock, full)
    res = run_nq(store, clock, {**full, "2026-12-10": [nq_row("NQ00")], "2026-12-11": [nq_row("KEEP")]})
    assert res["unconfirmed"] == 1 and unconfirmed(store) == ["GONE"] and res["confirmation_skipped"]


def test_many_small_days_cut_short_mark_nothing_though_other_rows_are_listed(store, clock):
    shared = nq_names("AV", 100)
    run_av(store, clock, *(av_line(s, "2026-12-08") for s in shared))
    full = {"2026-12-08": [nq_row(s) for s in shared],
            **{f"2026-12-{d}": [nq_row(s) for s in nq_names(f"N{d}", 10)] for d in (10, 11, 14)}}
    run_nq(store, clock, full)
    cut = {day: rows if day == "2026-12-08" else rows[:1] for day, rows in full.items()}
    res = run_nq(store, clock, cut)
    assert res["unconfirmed"] == 0 and res["confirmation_skipped"]


def test_a_long_answer_holding_few_of_the_stored_reports_is_taken_as_incomplete(store, clock):
    run_av(store, clock, *many(40))
    res = run_av(store, clock, *many(20), *many(20, prefix="T"))
    assert res["unconfirmed"] == 0 and "20 of the 40" in res["confirmation_skipped"]
    assert set(state(store).values()) == {True}


# ---- a Nasdaq row and moved_to (second review) ----------------------------------------------------------------------
def marks(store, symbol):
    return [(r["report_date"], r["unconfirmed_since"] is None, r["moved_to"]) for r in store.read_earnings(symbol)]


def test_a_nasdaq_row_the_main_source_moved_stays_moved_after_nasdaq_lists_it_again(store, clock):
    run_nq(store, clock, {"2026-12-08": [nq_row("CCC")]})
    run_av(store, clock, av_line("CCC", "2027-01-20"))
    moved = [("2026-12-08", False, "2027-01-20")]
    assert marks(store, "CCC") == moved
    run_nq(store, clock, {"2026-12-08": [nq_row("CCC")]})
    assert marks(store, "CCC") == moved


def test_the_main_source_listing_the_date_again_confirms_a_moved_nasdaq_row(store, clock):
    run_nq(store, clock, {"2026-12-08": [nq_row("CCC")]})
    run_av(store, clock, av_line("CCC", "2027-01-20"))
    run_av(store, clock, av_line("CCC", "2026-12-08"))
    assert marks(store, "CCC") == [("2026-12-08", True, None)]


def test_a_dropped_report_nasdaq_lists_on_another_date_shows_it_as_moved_to(store, clock):
    run_av(store, clock, av_line("AAA", "2026-12-08", "2026-09-30"), av_line("BBB", "2026-12-09", "2026-09-30"))
    run_av(store, clock, av_line("BBB", "2026-12-09", "2026-09-30"))
    run_nq(store, clock, {"2026-12-15": [nq_row("AAA", "Sep/2026")]})
    assert marks(store, "AAA") == [("2026-12-08", False, "2026-12-15")]
    run_nq(store, clock, {"2026-12-15": [nq_row("AAA", "Sep/2026")]})
    assert marks(store, "AAA") == [("2026-12-08", False, "2026-12-15")]


def test_no_moved_to_for_a_report_nasdaq_also_lists_on_its_old_date_or_the_main_source_keeps(store, clock):
    run_av(store, clock, av_line("AAA", "2026-12-08", "2026-09-30"), av_line("BBB", "2026-12-09", "2026-09-30"))
    run_nq(store, clock, {"2026-12-15": [nq_row("BBB", "Sep/2026")]})         # the main source keeps BBB
    assert marks(store, "BBB") == [("2026-12-09", True, None)]
    run_av(store, clock, av_line("BBB", "2026-12-09", "2026-09-30"))
    run_nq(store, clock, {"2026-12-07": [nq_row("AAA", "Sep/2026")], "2026-12-08": [nq_row("AAA", "Sep/2026")]})
    assert marks(store, "AAA") == [("2026-12-08", True, None)]


def test_an_old_postgres_schema_can_be_read_as_a_migration_source(pg_dsn, pg_schema, clock):
    import psycopg

    from datafeeder import migrate
    from datafeeder.pgstore import PostgresMarketStore

    s = PostgresMarketStore(pg_dsn, pg_schema, clock)
    run_av(s, clock, av_line("AAA", "2026-12-10"))
    s.close()
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        c.execute(f"ALTER TABLE {pg_schema}.earnings DROP COLUMN unconfirmed_since, DROP COLUMN moved_to")
    s = PostgresMarketStore(pg_dsn, pg_schema, clock, readonly=True)
    try:
        columns = migrate.MARKET["earnings"][0]
        (batch,) = s.stream_rows("earnings", columns, "symbol")
        row = dict(zip(columns, batch[0]))
        assert row["symbol"] == "AAA" and row["unconfirmed_since"] is None and row["moved_to"] is None
    finally:
        s.close()
