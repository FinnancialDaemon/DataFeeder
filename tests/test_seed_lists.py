"""`lists seed etfs_reference`: the labelled example seed list of ETFs, idempotent, then a bars backfill with a report of ETFs
that returned no bars. Fixtures only, no network."""
import json
from datetime import datetime, timezone

import pytest

from datafeeder import cli as df_cli, lists
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.errors import FeedError
from datafeeder.fetch import Response

pytestmark = pytest.mark.unit
NOW = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)
APPROVED = ("XLB XLC XLE XLF XLI XLK XLP XLRE XLU XLV XLY SPY QQQ IWM DIA RSP SOXX SMH XSD XOP XBI XRT KRE XHB XME "
            "TLT IEF HYG LQD GLD USO DBC EFA EEM").split()


def chart(*rows):
    return {"data": [{"date": d, "open": c, "high": c + 1, "low": c - 1, "close": c, "volume": 100} for d, c in rows]}


class Fetcher:
    def __init__(self, missing=(), empty=()):
        self.missing, self.empty, self.calls = set(missing), set(empty), []

    def fetch(self, req):
        self.calls.append(req.url)
        assert "/quotes/" not in req.url
        sym = req.url.rsplit("/", 1)[1].removesuffix(".json")
        if sym in self.missing:
            raise FeedError(f"{req.url}: HTTP 404")
        if sym in self.empty:
            return Response(200, json.dumps({"data": []}), {})
        return Response(200, json.dumps(chart(("2026-01-02", 10), ("2026-01-05", 11))), {})


@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=FakeClock(NOW), fetcher=fetcher)
    return code, "\n".join(lines)


def test_seed_constant_is_the_approved_set_and_labelled():
    assert list(lists.EXAMPLE_LISTS["etfs_reference"]["symbols"]) == APPROVED
    assert len(APPROVED) == 34 and len(lists.EXAMPLE_LISTS["etfs_reference"]["symbols"]) == 34
    assert "example" in lists.EXAMPLE_LISTS["etfs_reference"]["description"].lower()


def test_seed_creates_list_without_level_and_backfills_all(inst):
    cli(inst, "providers", "enable", "cboe")
    f = Fetcher()
    code, text = cli(inst, "lists", "seed", "etfs_reference", fetcher=f)
    assert code == 0, text
    assert "no ETF" not in text or "none" in text.lower()
    code, text = cli(inst, "lists", "show", "etfs_reference")
    assert all(s in text for s in APPROVED) and "level -" in text
    assert len(f.calls) == len(APPROVED) and not any("/quotes/" in c for c in f.calls)
    assert cli(inst, "bars", "SPY")[0] == 0 and "2026-01-05" in cli(inst, "bars", "SPY")[1]


def test_seed_reports_etfs_with_no_bars_and_exit_code(inst):
    cli(inst, "providers", "enable", "cboe")
    code, text = cli(inst, "lists", "seed", "etfs_reference", fetcher=Fetcher(missing={"XLRE"}, empty={"DBC"}))
    assert code == 1
    assert "XLRE" in text and "DBC" in text and "no bars" in text
    assert "SPY" not in text.split("no bars", 1)[1]


def test_seed_is_idempotent_and_respects_edits(inst):
    cli(inst, "providers", "enable", "cboe")
    cli(inst, "lists", "seed", "etfs_reference", fetcher=Fetcher())
    cli(inst, "lists", "remove", "etfs_reference", "USO")
    cli(inst, "lists", "add", "etfs_reference", "VTI")
    f = Fetcher()
    code, text = cli(inst, "lists", "seed", "etfs_reference", fetcher=f)
    assert code == 0, text
    show = cli(inst, "lists", "show", "etfs_reference")[1]
    assert "USO" not in show and "VTI" in show             # the user's edits stay
    assert len(cli(inst, "lists", "list")[1].splitlines()) == 1
    assert not any(c.endswith("/USO.json") for c in f.calls)


def test_seed_unknown_name_and_no_provider(inst):
    code, text = cli(inst, "lists", "seed", "nope")
    assert code == 2 and "etfs_reference" in text
    code, text = cli(inst, "lists", "seed", "etfs_reference", fetcher=Fetcher())
    assert code == 2 and "provider" in text
    assert cli(inst, "lists", "list")[1].startswith("no lists")     # nothing created when it cannot run


def test_seed_no_fetch_flag_installs_list_only(inst):
    f = Fetcher()
    code, text = cli(inst, "lists", "seed", "etfs_reference", "--no-backfill", fetcher=f)
    assert code == 0 and not f.calls
    assert "SPY" in cli(inst, "lists", "show", "etfs_reference")[1]


def test_seed_with_the_yahoo_equity_provider(inst):
    """The seed path works with a provider whose stored name is not 'cboe' (and reads by range, one request per symbol)."""
    from zoneinfo import ZoneInfo
    ny = ZoneInfo("America/New_York")
    stamps = [int(datetime(2026, 1, d, 9, 30, tzinfo=ny).timestamp()) for d in (2, 5)]

    class YF:
        def __init__(self):
            self.requests = []

        def fetch(self, req):
            self.requests.append(req)
            sym = req.url.rsplit("/", 1)[1]
            return Response(200, json.dumps({"chart": {"result": [{
                "meta": {"symbol": sym, "instrumentType": "ETF", "exchangeTimezoneName": "America/New_York", "dataGranularity": "1d"},
                "timestamp": stamps, "indicators": {"quote": [{"open": [10, 11], "high": [12, 13], "low": [9, 10],
                                                                "close": [11, 12], "volume": [5, 6]}]}}]}}), {})

    cli(inst, "providers", "enable", "yahoo_equity")
    f = YF()
    code, text = cli(inst, "lists", "seed", "etfs_reference", "--days", "365", fetcher=f)
    assert code == 0, text
    assert len(f.requests) == len(APPROVED) and {r.params["range"] for r in f.requests} == {"5y"}
    assert "2026-01-05" in cli(inst, "bars", "SPY")[1]


def test_seed_with_fetch_takes_the_writer_lock_and_without_it_does_not(inst, monkeypatch):
    from datafeeder import dbconfig
    asked = []
    real = dbconfig.open_store
    monkeypatch.setattr(dbconfig, "open_store", lambda *a, **k: (asked.append(k.get("writer")), real(*a, **k))[1])
    cli(inst, "providers", "enable", "cboe")
    cli(inst, "lists", "seed", "etfs_reference", fetcher=Fetcher())
    cli(inst, "lists", "seed", "etfs_reference", "--no-backfill")
    cli(inst, "lists", "show", "etfs_reference")
    assert asked[-3:] == [True, False, False]


def test_seed_refuses_when_the_writer_lock_is_held(inst, monkeypatch):
    from datafeeder import dbconfig
    from datafeeder.errors import ConfigError

    def locked(*a, **k):
        if k.get("writer"):
            raise ConfigError("only one writer")
        return real(*a, **k)
    real = dbconfig.open_store
    monkeypatch.setattr(dbconfig, "open_store", locked)
    f = Fetcher()
    code, text = cli(inst, "lists", "seed", "etfs_reference", fetcher=f)
    assert code != 0 and "only one writer" in text and f.calls == []


def test_seed_no_backfill_notes_an_ignored_provider(inst):
    code, text = cli(inst, "lists", "seed", "etfs_reference", "--no-backfill", "--provider", "cboe")
    assert code == 0 and "--provider is ignored" in text
    code, text = cli(inst, "lists", "seed", "etfs_reference", "--no-backfill")
    assert "ignored" not in text
