"""Analyst ratings: the Rating enum and the "regular" alias, the pluggable
provider interface (bound later), the append-only ratings store on both
backends, and the current/30/90/365-session aggregates computed from the
raw rows. No network: fake fetchers only.
"""
import json
from datetime import date, datetime, timedelta, timezone

import pytest

from datafeeder import ratings
from datafeeder.clock import FakeClock
from datafeeder.errors import FeedError
from datafeeder.fetch import Request, Response
from datafeeder.ratings import Rating, parse_rating

pytestmark = pytest.mark.unit

NOW = datetime(2026, 1, 5, 15, 0, tzinfo=timezone.utc)     # Monday
ASOF = "2026-01-05"


@pytest.fixture
def clock():
    return FakeClock(NOW)


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


def back(day, n):
    """The date `n` weekdays before `day` (test-side session step)."""
    d = date.fromisoformat(day)
    while n:
        d -= timedelta(days=1)
        if d.weekday() < 5:
            n -= 1
    return d.isoformat()


def stamp(day):
    return f"{day}T15:00:00.000000Z"


# ---- enum and mapping ----------------------------------------------------
def test_six_levels_stored_verbatim():
    assert [r.value for r in Rating] == list(ratings.LEVELS)
    assert parse_rating("strong buy") is Rating.STRONG_BUY
    assert parse_rating("STRONG-SELL") is Rating.STRONG_SELL
    assert parse_rating("neutral") is Rating.NEUTRAL


def test_regular_maps_to_hold():
    assert parse_rating("regular") is Rating.HOLD
    assert parse_rating("Regular") is Rating.HOLD


def test_unknown_rating_is_refused():
    for bad in ("super", "", None, 5, "holdish"):
        with pytest.raises(ValueError):
            parse_rating(bad)


# ---- store: append-only ----------------------------------------------------
def test_ratings_append_only_revisions_are_new_rows(store):
    rows = [{"symbol": "AAPL", "rating": "buy", "target": 200.0}]
    counts = store.ratings_write(rows, "fake")
    assert counts == {"appended": 1, "unchanged": 0, "skipped": 0}
    # a revision is a new row, never an UPDATE
    rev = [{"symbol": "AAPL", "rating": "strong_buy", "target": 210.0}]
    assert store.ratings_write(rev, "fake")["appended"] == 1
    # an identical refetch appends nothing
    assert store.ratings_write(rev, "fake")["unchanged"] == 1
    got = store.read_ratings("AAPL")
    assert len(got) == 2
    assert got[0]["rating"] == "strong_buy"      # newest first
    assert got[0]["target"] == 210.0
    assert got[1]["rating"] == "buy" and got[1]["provider"] == "fake"
    assert store.read_ratings("AAPL", limit=1)[0]["rating"] == "strong_buy"


def test_ratings_write_skips_unusable_rows(store):
    counts = store.ratings_write([
        {"symbol": "AAPL", "rating": "", "target": 1.0},
        {"symbol": "AAPL", "rating": "buy", "target": float("nan")},
        {"symbol": "", "rating": "buy"},
        {"symbol": "SPY", "rating": "hold", "target": None},  # an ETF row
    ], "fake")
    assert counts == {"appended": 1, "unchanged": 0, "skipped": 3}
    row = store.read_ratings("SPY")[0]
    assert row["rating"] == "hold" and row["target"] is None


# ---- aggregates: current + 30/90/365 sessions ------------------------------
def test_aggregate_windows(store):
    plan = [(0, "strong_buy"), (5, "buy"), (20, "buy"), (60, "sell"),
            (200, "neutral"), (500, "strong_sell")]
    for off, level in plan:
        row = {"symbol": "AAPL", "rating": level, "target": None}
        store.ratings_write([row], "fake", ts=stamp(back(ASOF, off)))
    agg = ratings.aggregate(store, "AAPL", asof=ASOF)
    w = agg["windows"]
    assert agg["symbol"] == "AAPL" and agg["asof"] == ASOF
    assert w["current"]["rows"] == 1
    assert w["current"]["counts"]["strong_buy"] == 1
    assert w["30"]["rows"] == 3
    assert w["30"]["counts"] == {"strong_buy": 1, "buy": 2, "neutral": 0,
                                 "hold": 0, "sell": 0, "strong_sell": 0}
    assert w["90"]["rows"] == 4 and w["90"]["counts"]["sell"] == 1
    assert w["365"]["rows"] == 5 and w["365"]["counts"]["neutral"] == 1
    # 500 sessions back is outside every window
    assert w["365"]["counts"]["strong_sell"] == 0
    # every window carries all six levels and its row count
    for name in ("current", "30", "90", "365"):
        assert set(w[name]["counts"]) == set(ratings.LEVELS)
        assert w[name]["rows"] >= 1


def test_aggregate_current_is_newest_per_provider(store):
    store.ratings_write([{"symbol": "SPY", "rating": "buy"}], "fake",
                        ts=stamp(back(ASOF, 3)))
    store.ratings_write([{"symbol": "SPY", "rating": "hold"}], "other",
                        ts=stamp(ASOF))
    w = ratings.aggregate(store, "SPY", asof=ASOF)["windows"]["current"]
    assert w["rows"] == 2
    assert w["counts"]["buy"] == 1 and w["counts"]["hold"] == 1


# ---- pluggable provider (bound later, D-20) --------------------------------
class FakeRatingsProvider:
    name = "fake"

    def ratings_request(self, symbol):
        return Request(f"https://ratings.example/{symbol}", {})

    def parse_ratings(self, text, symbol):
        rows, skipped = [], 0
        for item in json.loads(text):
            if "rating" not in item:
                skipped += 1
                continue
            rows.append({"rating": item["rating"],
                         "target": item.get("target")})
        return rows, skipped


class Fetcher:
    def __init__(self, payload):
        self.payload, self.requests = payload, []

    def fetch(self, req):
        self.requests.append(req)
        return Response(200, json.dumps(self.payload), {})


@pytest.fixture
def fake_adapter(monkeypatch):
    monkeypatch.setitem(ratings.RATINGS_ADAPTERS, "fake", FakeRatingsProvider)
    return ratings.make_ratings_provider("fake")


def test_collect_stores_rows_and_skips_unknown_levels(store, fake_adapter):
    payload = [{"rating": "Buy", "target": 200}, {"rating": "super"},
               {"target": 1}]
    f = Fetcher(payload)
    res = ratings.collect("AAPL", store, fake_adapter, f)
    assert res["errors"] == [] and res["requests"] == 1
    assert res["appended"] == 1 and res["skipped"] == 2
    row = store.read_ratings("AAPL")[0]
    assert row["rating"] == "buy" and row["target"] == 200.0
    assert row["provider"] == "fake"


def test_collect_accepts_etfs_and_refuses_indices(store, fake_adapter):
    res = ratings.collect("SPY", store, fake_adapter,
                          Fetcher([{"rating": "hold"}]))
    assert res["errors"] == []
    assert store.read_ratings("SPY")[0]["rating"] == "hold"
    res = ratings.collect("_VIX", store, fake_adapter, Fetcher([]))
    assert res["errors"] and store.read_ratings("_VIX") == []


def test_no_provider_bound_by_default():
    assert "example" not in ratings.RATINGS_ADAPTERS
    with pytest.raises(FeedError):
        ratings.make_ratings_provider("example")
    with pytest.raises(FeedError, match="EXAMPLE, NOT A RECOMMENDATION"):
        ratings.ExampleRatingsProvider().ratings_request("AAPL")


def test_check_ratings_symbol():
    assert ratings.check_ratings_symbol("brk.b") == "BRK.B"
    assert ratings.check_ratings_symbol("spy") == "SPY"
    for bad in ("_VIX", "ES:FUT:2026-12", "", "bad symbol"):
        with pytest.raises(FeedError):
            ratings.check_ratings_symbol(bad)
