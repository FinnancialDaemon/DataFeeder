"""The daily batch fetch of the full earnings calendar: Alpha Vantage is
the primary source (D-2026-12-26-13/-19), the day's raw answer is cached
and reused so a repeat run costs no quota, and the Finnhub fallback is a
recorded note. No network: a fake fetcher serves the CSV.
"""
import os
from datetime import datetime, timezone

import pytest

from datafeeder import earnings
from datafeeder.clock import FakeClock
from datafeeder.config import get_instance
from datafeeder.errors import FeedError
from datafeeder.fetch import Response
from datafeeder.providers import AlphaVantageProvider
from datafeeder import cli as df_cli

pytestmark = pytest.mark.unit
SECRET = "av_SECRET_0123456789"
NOW = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)     # NY: 2026-01-05
WINDOW = ("2026-01-01", "2026-03-31")
AV_CSV = (
    "symbol,name,reportDate,fiscalDateEnding,estimate,currency\n"
    "AVGO,Broadcom Inc.,2026-01-29,2025-10-31,3.40,USD\n"
)


@pytest.fixture
def clock():
    return FakeClock(NOW)


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


@pytest.fixture
def tok(tmp_path):
    path = tmp_path / "secrets" / "alphavantage.token"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(SECRET + "\n")
    os.chmod(path, 0o600)
    return path


@pytest.fixture(autouse=True)
def default_secrets_dir(monkeypatch):
    from datafeeder import providers
    monkeypatch.setattr(providers, "_SECRETS_DIR", None)


class Fetcher:
    """Serves the AV calendar CSV, records requests, keeps the key secret."""

    def __init__(self, text=AV_CSV, fail=None):
        self.text, self.fail, self.requests = text, fail, []

    def fetch(self, req):
        self.requests.append(req)
        assert SECRET not in req.url and SECRET not in repr(req)
        if self.fail:
            raise FeedError(f"{req.url}: HTTP {self.fail}")
        assert req.params["function"] == "EARNINGS_CALENDAR"
        assert req.secret_params == {"apikey": SECRET}
        return Response(200, self.text, {})


def test_finnhub_fallback_is_a_recorded_note():
    assert "finnhub" in earnings.FINNHUB_FALLBACK.lower()
    assert "not implemented" in earnings.FINNHUB_FALLBACK.lower()


def test_daily_batch_caches_the_day_answer(store, tok, clock):
    prov = AlphaVantageProvider(token_file=tok)
    f = Fetcher()
    r1 = earnings.collect_calendar_daily(store, prov, f, clock, *WINDOW)
    assert r1["cache"] == "miss" and r1["requests"] == 1 and r1["new"] == 1
    # a repeat run the same day: no request, the cached answer is stored again
    r2 = earnings.collect_calendar_daily(store, prov, Fetcher(fail=500),
                                         clock, *WINDOW)
    assert r2["cache"] == "hit" and r2["requests"] == 0
    assert r2["unchanged"] == 1
    dates = [r["report_date"] for r in store.read_earnings("AVGO")]
    assert dates == ["2026-01-29"]
    # the next day the cache is stale: one new request
    clock.advance(days=1)
    f2 = Fetcher()
    r3 = earnings.collect_calendar_daily(store, prov, f2, clock, *WINDOW)
    assert r3["cache"] == "miss" and r3["requests"] == 1
    assert len(f2.requests) == 1


def test_daily_batch_does_not_cache_a_failed_answer(store, tok, clock):
    prov = AlphaVantageProvider(token_file=tok)
    r = earnings.collect_calendar_daily(store, prov, Fetcher(fail=429),
                                        clock, *WINDOW)
    assert r["cache"] == "miss" and r["errors"] and r["requests"] == 1
    f = Fetcher()
    r2 = earnings.collect_calendar_daily(store, prov, f, clock, *WINDOW)
    assert r2["cache"] == "miss" and len(f.requests) == 1  # nothing cached


# ---- CLI -------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    path = temp_home / "secrets" / "alphavantage.token"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(SECRET + "\n")
    os.chmod(path, 0o600)
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst,
                      out=lambda t="": lines.append(str(t)),
                      clock=FakeClock(NOW), fetcher=fetcher)
    return code, "\n".join(lines)


def test_cli_daily_needs_all(inst):
    code, text = cli(inst, "earnings", "collect", "AAPL", "--from", WINDOW[0],
                     "--to", WINDOW[1], "--daily", fetcher=Fetcher())
    assert code == 2 and "--daily needs --all" in text


def test_cli_daily_all_uses_the_cache(inst):
    f = Fetcher()
    code, text = cli(inst, "earnings", "collect", "--all", "--provider",
                     "alphavantage", "--from", WINDOW[0], "--to", WINDOW[1],
                     "--daily", fetcher=f)
    assert code == 0, text
    assert "cache miss" in text and SECRET not in text and len(f.requests) == 1
    code, text = cli(inst, "earnings", "collect", "--all", "--provider",
                     "alphavantage", "--from", WINDOW[0], "--to", WINDOW[1],
                     "--daily", fetcher=Fetcher(fail=500))
    assert code == 0, text
    assert "cache hit" in text
