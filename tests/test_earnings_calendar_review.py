"""Review fixes of the earnings calendar: live Alpha Vantage timing words,
Alpha Vantage as the main source with Nasdaq only enriching it, a truncated
calendar answer that says so, and the old-schema migration."""
import sqlite3
import uuid

import pytest

from datafeeder import api as df_api
from datafeeder import earnings
from datafeeder.providers import (AlphaVantageProvider, NasdaqProvider,
                                  earnings_timing)
from datafeeder.store import MarketStore
from conftest import PG_DSN, needs_pg
from test_earnings import app, clock, store, tok  # noqa: F401

pytestmark = pytest.mark.unit

# Header and values as the live service answered on 2026-11-27.
AV_CSV = (
    "symbol,name,reportDate,fiscalDateEnding,estimate,currency,"
    "timeOfTheDay\n"
    "AVGO,Broadcom Inc.,2026-12-09,2026-10-31,3.40,USD,post-market\n"
    "CHWY,Chewy Inc,2026-12-09,2026-10-31,0.19,USD,pre-market\n"
    "UEC,Uranium Energy,2026-12-09,2026-10-31,,USD,\n"
)


def row(report, *, symbol="AVGO", period="2026-10-31", timing="unknown",
        est=None, mcap=None, n=None, currency="USD"):
    return {"symbol": symbol, "report_date": report, "period_end": period,
            "timing": timing, "currency": currency, "estimate": est,
            "actual": None, "market_cap": mcap, "num_estimates": n}


def av(report="2026-12-09", **kw):
    return row(report, **{"timing": "after_market", "est": 3.40, **kw})


def nq(report="2026-12-09", **kw):
    return row(report, **{"est": 3.45, "mcap": 1.4e12, "n": 10, **kw})


def enrich(store, *rows):
    return store.earnings_write(list(rows), "nasdaq", enrich_only=True)


def dates(store, symbol="AVGO"):
    return [r["report_date"] for r in store.read_earnings(symbol)]


# ---- timing ------------------------------------------------------------------
def test_post_market_is_after_market():
    assert earnings_timing("post-market") == "after_market"


def test_live_alphavantage_csv_timings():
    rows, skipped = AlphaVantageProvider().parse_earnings(AV_CSV, None)
    assert skipped == 0
    assert {r["symbol"]: r["timing"] for r in rows} == {
        "AVGO": "after_market", "CHWY": "before_market", "UEC": "unknown"}


def test_nasdaq_class_share_with_a_slash_is_read_as_a_dot():
    text = ('{"data": {"rows": [{"symbol": "BF/B", "marketCap": "$13B",'
            ' "noOfEsts": "3", "time": "time-pre-market"}]}}')
    rows, skipped = NasdaqProvider().parse_earnings(
        text, None, report_date="2026-12-09")
    assert [r["symbol"] for r in rows] == ["BF.B"] and skipped == 0


def test_nasdaq_closed_day_answers_null_rows():
    text = ('{"data":{"asOf":"Sat, Nov 28, 2026","headers":null,'
            '"rows":null},"message":null}')
    assert NasdaqProvider().parse_earnings(
        text, None, report_date="2026-11-28") == ([], 0)


# ---- Alpha Vantage is the main source, Nasdaq enriches ------------------------
def test_enrichment_adds_market_cap_and_keeps_the_main_source_values(store):
    store.earnings_write([av()], "alphavantage")
    enrich(store, nq())
    (r,) = store.read_earnings("AVGO")
    assert r["provider"] == "alphavantage"
    assert r["estimate"] == 3.40 and r["timing"] == "after_market"
    assert r["market_cap"] == 1.4e12 and r["num_estimates"] == 10
    # neither source flips the row back and forth afterwards
    assert store.earnings_write([av()], "alphavantage")["unchanged"] == 1
    assert enrich(store, nq())["unchanged"] == 1


def test_enrichment_fills_what_the_main_source_lacks(store):
    store.earnings_write([av(timing="unknown", est=None)], "alphavantage")
    enrich(store, nq(timing="before_market"))
    (r,) = store.read_earnings("AVGO")
    assert r["timing"] == "before_market" and r["estimate"] == 3.45


def test_a_newer_market_cap_replaces_the_older_one(store):
    store.earnings_write([av()], "alphavantage")
    enrich(store, nq(mcap=1.0e12))
    assert enrich(store, nq(mcap=1.1e12))["revised"] == 1
    assert store.read_earnings("AVGO")[0]["market_cap"] == 1.1e12


def test_a_disagreeing_enrichment_date_never_moves_the_main_row(store):
    store.earnings_write([av("2026-12-09")], "alphavantage")
    enrich(store, nq("2026-12-10"))
    assert dates(store) == ["2026-12-09"]
    (r,) = store.read_earnings("AVGO")
    assert r["market_cap"] == 1.4e12 and r["provider"] == "alphavantage"


def test_main_source_arriving_second_takes_the_date_and_keeps_the_cap(store):
    enrich(store, nq("2026-12-10"))
    store.earnings_write([av("2026-12-09")], "alphavantage")
    assert dates(store) == ["2026-12-09"]
    (r,) = store.read_earnings("AVGO")
    assert r["market_cap"] == 1.4e12 and r["num_estimates"] == 10
    enrich(store, nq("2026-12-10"))
    assert dates(store) == ["2026-12-09"]


def test_a_main_source_date_move_carries_the_cap_along(store):
    store.earnings_write([av("2026-12-09")], "alphavantage")
    enrich(store, nq("2026-12-09"))
    assert store.earnings_write([av("2026-12-16")],
                                "alphavantage")["moved"] == 1
    assert dates(store) == ["2026-12-16"]
    assert store.read_earnings("AVGO")[0]["market_cap"] == 1.4e12


def test_enrichment_alone_still_inserts_and_moves_its_own_rows(store):
    assert enrich(store, nq("2026-12-09"))["new"] == 1
    assert enrich(store, nq("2026-12-10"))["moved"] == 1
    assert dates(store) == ["2026-12-10"]
    assert store.read_earnings("AVGO")[0]["provider"] == "nasdaq"


class _Fetch:
    def __init__(self, text):
        self.text = text

    def fetch(self, req):
        text = self.text

        class R:
            pass
        r = R()
        r.text = text
        return r


def test_collect_calendar_from_nasdaq_only_enriches(store, clock):  # noqa: F811
    store.earnings_write([av("2026-12-09")], "alphavantage")
    text = ('{"data": {"rows": [{"symbol": "AVGO", "marketCap": "$1.4T",'
            ' "noOfEsts": "10", "epsForecast": "$3.45",'
            ' "fiscalQuarterEnding": "Oct/2026",'
            ' "time": "time-not-supplied"}]}}')
    res = earnings.collect_calendar(store, NasdaqProvider(), _Fetch(text),
                                    clock, "2026-12-10", "2026-12-10")
    assert res["errors"] == []
    assert dates(store) == ["2026-12-09"]
    assert store.read_earnings("AVGO")[0]["market_cap"] == 1.4e12


# ---- a truncated answer says so ----------------------------------------------
def test_calendar_route_says_when_it_was_cut(app, store):  # noqa: F811
    store.earnings_write(
        [av("2026-12-09"), av("2026-12-10", symbol="COST")], "alphavantage")
    base = "/v1/earnings/calendar?from=2026-12-01&to=2026-12-31"
    full = app.handle("GET", base, app.hdr)
    assert full.status == 200 and full.body["truncated"] is False
    exact = app.handle("GET", base + "&limit=2", app.hdr)
    assert exact.body["truncated"] is False and exact.body["count"] == 2
    cut = app.handle("GET", base + "&limit=1", app.hdr)
    assert cut.body["truncated"] is True and cut.body["count"] == 1
    assert df_api.MAX_EARNINGS_CALENDAR_LIMIT == 5000


# ---- an existing database gains the new columns ------------------------------
def test_an_old_sqlite_store_gains_the_new_columns(tmp_path, clock):  # noqa: F811
    path = tmp_path / "market.db"
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE earnings (symbol TEXT NOT NULL, report_date TEXT NOT NULL,
          period_end TEXT, timing TEXT NOT NULL, currency TEXT, estimate REAL,
          actual REAL, provider TEXT NOT NULL, fetched_at TEXT NOT NULL,
          PRIMARY KEY (symbol, report_date));
        CREATE TABLE earnings_log (id INTEGER PRIMARY KEY AUTOINCREMENT,
          symbol TEXT NOT NULL, report_date TEXT NOT NULL, period_end TEXT,
          timing TEXT NOT NULL, currency TEXT, estimate REAL, actual REAL,
          provider TEXT NOT NULL, fetched_at TEXT NOT NULL,
          event TEXT NOT NULL);
        INSERT INTO earnings VALUES ('AAPL','2026-01-29',NULL,'unknown',NULL,
          NULL,NULL,'eodhd','2026-01-01T00:00:00Z');
    """)
    db.commit()
    db.close()
    s = MarketStore(path, clock)
    try:
        (r,) = s.read_earnings_calendar("2026-01-01", "2026-12-31")
        assert r["symbol"] == "AAPL" and r["market_cap"] is None
        enrich(s, nq("2026-01-29", symbol="AAPL", period=None))
        assert s.read_earnings("AAPL")[0]["market_cap"] == 1.4e12
    finally:
        s.close()


@needs_pg
def test_an_old_postgres_schema_gains_the_new_columns(clock):  # noqa: F811
    import psycopg

    from datafeeder.pgstore import PostgresMarketStore

    schema = f"t_old_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(PG_DSN, autocommit=True) as c:
        c.execute(f"CREATE SCHEMA {schema}")
        for table, extra in (("earnings", ""), (
                "earnings_log",
                "id BIGINT GENERATED BY DEFAULT AS IDENTITY, ")):
            event = ", event TEXT NOT NULL" if extra else ""
            c.execute(
                f"CREATE TABLE {schema}.{table} ({extra}symbol TEXT NOT NULL,"
                " report_date TEXT NOT NULL, period_end TEXT, timing TEXT"
                " NOT NULL, currency TEXT, estimate DOUBLE PRECISION,"
                " actual DOUBLE PRECISION, provider TEXT NOT NULL,"
                f" fetched_at TEXT NOT NULL{event}"
                + ("" if extra else ", PRIMARY KEY (symbol, report_date)")
                + ")")
            for col in ("symbol", "report_date"):
                c.execute(f"ALTER TABLE {schema}.{table} ALTER COLUMN {col}"
                          ' TYPE TEXT COLLATE "C"')
        c.execute(f"INSERT INTO {schema}.earnings VALUES ('AAPL',"
                  "'2026-01-29',NULL,'unknown',NULL,NULL,NULL,'eodhd',"
                  "'2026-01-01T00:00:00Z')")
    try:
        s = PostgresMarketStore(PG_DSN, schema, clock)
        try:
            (r,) = s.read_earnings_calendar("2026-01-01", "2026-12-31")
            assert r["symbol"] == "AAPL" and r["market_cap"] is None
            enrich(s, nq("2026-01-29", symbol="AAPL", period=None))
            assert s.read_earnings("AAPL")[0]["market_cap"] == 1.4e12
        finally:
            s.close()
    finally:
        with psycopg.connect(PG_DSN, autocommit=True) as c:
            c.execute(f"DROP SCHEMA {schema} CASCADE")
