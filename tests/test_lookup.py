"""One-time ticker lookup: `datafeeder lookup SYMBOL` = ONE explicit retrieval of the current quote and the history, written to the
database. No subscription: an ad-hoc symbol never joins a level or list and the scheduler never collects it.

Fixtures only (the quote is the real EODHD /real-time shape probed live 2026-11-20, secret-free); no network."""
import json
import logging
import math
import os
from datetime import datetime, timedelta, timezone

import pytest

from datafeeder import api as df_api, cli as df_cli, lists, lookup, mcp_server, providers, settings, sink
from datafeeder.auth import AuthStore
from datafeeder.clock import FakeClock
from datafeeder.collector import collect
from datafeeder.config import get_instance
from datafeeder.crawler import Scheduler
from datafeeder.errors import FeedError
from datafeeder.fetch import HttpFetcher, Response
from datafeeder.providers import CboeProvider, EodhdProvider

pytestmark = pytest.mark.unit
SECRET = "eo_SECRET_0123456789"
NOW = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)       # 07:00 in New York: today's bar is not final and is dropped

REAL_QUOTE = {"code": "AAPL.US", "timestamp": 1795203540, "gmtoffset": 0, "open": 352.865, "high": 354.34, "low": 342.7,
              "close": 344.61, "volume": 37169684, "previousClose": 349.21, "change": -4.6, "change_p": -1.3173}
VIX_QUOTE = {"code": "VIX.INDX", "timestamp": 1795203540, "gmtoffset": 0, "open": 20.1, "high": 21.0, "low": 19.5, "close": 20.5,
             "volume": 0, "previousClose": 20.0, "change": 0.5, "change_p": 2.5}


def write_token(path, text=SECRET + "\n"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    os.chmod(path, 0o600)
    return path


@pytest.fixture
def tok(tmp_path):
    return write_token(tmp_path / "secrets" / "eodhd.token")


@pytest.fixture(autouse=True)
def default_secrets_dir(monkeypatch):
    monkeypatch.setattr(providers, "_SECRETS_DIR", None)


def eod(*rows):
    return [{"date": d, "open": c, "high": c + 1, "low": c - 1, "close": c, "adjusted_close": c * 0.9, "volume": 1000} for d, c in rows]


BARS = eod(("2025-12-29", 100.0), ("2025-12-30", 101.0), ("2025-12-31", 102.0), ("2026-01-02", 103.0))


class Fetcher:
    """Serves the EODHD shapes: /real-time (a quote), /eod (the bars bundled with the splits the way HttpFetcher does)."""

    def __init__(self, rows=None, splits=None, quote=None, quote_text=None, fail=None):
        self.rows, self.splits, self.quote, self.quote_text = rows if rows is not None else BARS, splits or [], quote or REAL_QUOTE, quote_text
        self.fail, self.calls = fail, []

    def fetch(self, req):
        self.calls.append(req.url)
        if self.fail:
            raise FeedError(f"{req.url}: HTTP {self.fail} (plan or key refused)")
        assert SECRET not in req.url and SECRET not in repr(req)
        if "/real-time/" in req.url:
            return Response(200, self.quote_text if self.quote_text is not None else json.dumps(self.quote), {})
        assert "/eod/" in req.url, req.url
        parts = {"eod": json.dumps(self.rows)}
        if req.companions:
            parts["splits"] = json.dumps(self.splits)
        return Response(200, json.dumps(parts), {})

    @property
    def paid_calls(self):
        return len(self.calls)


@pytest.fixture
def clock():
    return FakeClock(NOW)


@pytest.fixture
def store(store_kind, make_store, clock):
    return make_store(store_kind, clock)


def prov(tok, clock=None):
    return EodhdProvider(now=(lambda: (clock or FakeClock(NOW)).now()), token_file=tok)


def do(store, tok, clock, fetcher=None, symbol="AAPL", **kw):
    return lookup.lookup(symbol, store, prov(tok, clock), fetcher or Fetcher(), clock, **kw)


# ---- the quote parser -------------------------------------------------------------------------------------------------
def test_quote_parser_real_shape(tok):
    p = prov(tok)
    p.lookup_quote_request("AAPL")
    q = p.parse_lookup_quote(json.dumps(REAL_QUOTE))
    assert q == {"ts": datetime.fromtimestamp(1795203540, timezone.utc).isoformat(timespec="seconds"), "source": "eodhd",
                 "price": 344.61, "bid": None, "ask": None, "volume": 37169684.0, "prev_close": 349.21}


def test_lookup_quote_request_shape_and_flags(tok):
    p = prov(tok)
    r = p.lookup_quote_request("AAPL")
    assert r.url == "https://eodhd.com/api/real-time/AAPL.US" and r.params == {"fmt": "json"}
    assert r.secret_params == {"api_token": SECRET} and SECRET not in repr(r) and SECRET not in r.url
    assert p.supports_lookup_quote is True and p.quotes is False          # the scheduled path still has no quote step
    assert p.lookup_quote_request("BRK-B").url.endswith("/real-time/BRK-B.US")
    assert p.lookup_quote_request("BRK.B").url.endswith("/real-time/BRK-B.US")
    assert p.lookup_quote_request("_VIX").url.endswith("/real-time/VIX.INDX")
    with pytest.raises(FeedError):
        p.lookup_quote_request("ES:FUT:2026-12")
    with pytest.raises(FeedError):
        p.quote_request("AAPL")                                           # the scheduled quote entry point is unchanged


def test_index_quote_volume_is_none(tok):
    p = prov(tok)
    p.lookup_quote_request("_VIX")
    q = p.parse_lookup_quote(json.dumps(VIX_QUOTE))
    assert q["volume"] is None and q["price"] == 20.5 and q["bid"] is None


@pytest.mark.parametrize("mutate", [
    lambda d: d.update(close="NA"), lambda d: d.update(close=None), lambda d: d.update(close=0), lambda d: d.update(close=-3),
    lambda d: d.update(close=float("nan")), lambda d: d.update(close=float("inf")), lambda d: d.update(close=True),
    lambda d: d.update(timestamp="1795203540"), lambda d: d.update(timestamp=1.5), lambda d: d.update(timestamp=None),
    lambda d: d.update(timestamp=True), lambda d: d.update(timestamp=0), lambda d: d.update(timestamp=-5),
    lambda d: d.pop("timestamp"), lambda d: d.pop("close"), lambda d: d.update(volume="NA"), lambda d: d.update(volume=-1),
    lambda d: d.update(previousClose="NA"), lambda d: d.update(code="MSFT.US"), lambda d: d.update(timestamp=10 ** 30)])
def test_malformed_quote_is_refused(tok, mutate):
    p = prov(tok)
    p.lookup_quote_request("AAPL")
    d = dict(REAL_QUOTE)
    mutate(d)
    with pytest.raises(FeedError) as e:
        p.parse_lookup_quote(json.dumps(d, allow_nan=True))
    assert SECRET not in str(e.value)


@pytest.mark.parametrize("text", ["", "not json", "[]", "null", '"x"', "[{}]"])
def test_unreadable_quote_is_refused(tok, text):
    p = prov(tok)
    p.lookup_quote_request("AAPL")
    with pytest.raises(FeedError):
        p.parse_lookup_quote(text)


# ---- one lookup writes bars, quote and the ad-hoc row, and nothing else ----------------------------------------------
def test_lookup_writes_bars_quote_and_adhoc_row(store, tok, clock):
    f = Fetcher()
    r = do(store, tok, clock, f)
    assert r["symbol"] == "AAPL" and r["provider"] == "eodhd" and r["delayed"] is True and r["maintained"] is False
    assert r["bars_count"] == 4 and r["first_bar"] == "2025-12-29" and r["last_bar"] == "2026-01-02"
    assert r["quote"]["price"] == 344.61 and r["requests"] == 3 and not r["refusals"] and not r["errors"]
    assert [b["close"] for b in store.read_bars("AAPL")] == [100.0, 101.0, 102.0, 103.0]
    assert store.last_bar_source("AAPL") == "eodhd"
    q = store.last_quote("AAPL")
    assert q["price"] == 344.61 and q["source"] == "eodhd" and q["bid"] is None and q["prev_close"] == 349.21
    row = store.adhoc_get("AAPL")
    assert row["provider"] == "eodhd" and row["lookups"] == 1 and row["requests"] == 3
    assert (row["bars_first"], row["bars_last"]) == ("2025-12-29", "2026-01-02") and row["first_lookup_at"] == row["last_lookup_at"]


def test_lookup_joins_no_level_or_list_and_is_not_scheduled(store, tok, clock):
    lists.create_list(store, "mine", None, "", actor="t", reason="t")
    lists.add_members(store, "mine", ["MSFT"], actor="t", reason="t")
    before = (store.db.execute("SELECT COUNT(*) FROM list_members").fetchone()[0], store.db.execute("SELECT COUNT(*) FROM lists").fetchone()[0],
              store.db.execute("SELECT COUNT(*) FROM levels").fetchone()[0], store.db.execute("SELECT COUNT(*) FROM lists_history").fetchone()[0],
              store.get_setting(settings.WATCH_KEY, None))
    do(store, tok, clock)
    after = (store.db.execute("SELECT COUNT(*) FROM list_members").fetchone()[0], store.db.execute("SELECT COUNT(*) FROM lists").fetchone()[0],
             store.db.execute("SELECT COUNT(*) FROM levels").fetchone()[0], store.db.execute("SELECT COUNT(*) FROM lists_history").fetchone()[0],
             store.get_setting(settings.WATCH_KEY, None))
    assert before == after
    assert lists.runnable_levels(store) == [] and settings.stored_watch(store) == []


def test_scheduler_and_collect_once_unchanged_after_a_lookup(store, tok, clock, temp_home):
    write_token(temp_home / "secrets" / "eodhd.token")      # the scheduler builds its own provider: default token path
    stored = [{"name": "eodhd", "adapter": "eodhd", "enabled": True, "interval_s": 60, "hosts": ["eodhd.com"]}]
    store.set_setting(settings.PROVIDERS_KEY, stored, actor="t", reason="t")
    store.set_setting(settings.WATCH_KEY, ["MSFT"], actor="t", reason="t")
    do(store, tok, clock)
    f = Fetcher(rows=eod(("2025-12-30", 50.0)))
    sched = Scheduler(store, f, clock, stored, lambda: settings.stored_watch(store), lambda: lists.runnable_levels(store), lambda now: None)
    reports = sched.collect_once(None, None)
    assert set(reports) == {"eodhd"}
    assert all("AAPL" not in u for u in f.calls) and any("MSFT" in u for u in f.calls)
    assert all("/real-time/" not in u for u in f.calls)               # the scheduled path never calls the lookup quote
    assert store.last_bar_ts("AAPL") == "2026-01-02"                  # the ad-hoc symbol was not refreshed


def test_collector_still_skips_the_quote_step_for_eodhd(store, tok, clock):
    f = Fetcher()
    rep = collect(["MSFT"], store, prov(tok, clock), f, clock, backfill_days=30)
    assert rep.quotes == 0 and all("/real-time/" not in u for u in f.calls)


def test_days_narrows_the_history(store, tok, clock):
    rows = eod(("2025-11-03", 90.0), ("2025-12-29", 100.0), ("2026-01-02", 103.0))
    r = do(store, tok, clock, Fetcher(rows=rows), days=30)
    assert r["bars_count"] == 2 and r["first_bar"] == "2025-12-29"
    store2_rows = Fetcher(rows=rows)
    assert do(store, tok, clock, store2_rows, symbol="MSFT")["bars_count"] == 3        # default = full history


def test_index_lookup(store, tok, clock):
    f = Fetcher(quote=VIX_QUOTE)
    r = do(store, tok, clock, f, symbol="_VIX")
    assert r["requests"] == 2 and store.last_quote("_VIX")["volume"] is None


def test_futures_symbol_is_refused(store, tok, clock):
    r = do(store, tok, clock, symbol="ES:FUT:2026-12")
    assert r["errors"] and store.adhoc_get("ES:FUT:2026-12") is None and store.summary() == []


def test_malformed_quote_stores_no_quote_but_bars_still_arrive(store, tok, clock):
    r = do(store, tok, clock, Fetcher(quote_text=json.dumps({**REAL_QUOTE, "close": "NA"})))
    assert store.last_quote("AAPL") is None and r["quote"] is None and r["errors"] and "quote" in r["errors"][0]
    assert r["bars_count"] == 4


def test_sink_events_are_not_queued_by_a_lookup(store, tok, clock):
    store.set_setting(sink.URL_KEY, "http://127.0.0.1:8704/v1/messages", actor="t", reason="t")
    do(store, tok, clock)
    assert store.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0
    assert store.last_bar_ts("AAPL") == "2026-01-02"


# ---- collisions --------------------------------------------------------------------------------------------------------
def seed_other(store, clock, sym="AAPL", provider="cboe"):
    store.append_bars(sym, "1d", [{"ts": "2026-01-02", "open": 9, "high": 10, "low": 8, "close": 9.5, "volume": 5}], source=provider)


def test_other_provider_bars_refuse_bars_but_the_quote_is_written(store, tok, clock):
    seed_other(store, clock)
    r = do(store, tok, clock)
    assert r["refusals"] and "cboe" in r["refusals"][0] and r["quote"]["price"] == 344.61
    assert [b["close"] for b in store.read_bars("AAPL")] == [9.5]
    assert store.last_quote("AAPL")["source"] == "eodhd"
    row = store.adhoc_get("AAPL")
    assert row is not None and row["bars_first"] is None and not row["owns_bars"]


def test_active_list_member_refuses_bars(store, tok, clock):
    lists.create_list(store, "mine", None, "", actor="t", reason="t")
    lists.add_members(store, "mine", ["AAPL"], actor="t", reason="t")
    r = do(store, tok, clock)
    assert r["refusals"] and "list" in r["refusals"][0] and store.read_bars("AAPL") == [] and r["quote"]["price"] == 344.61


def test_legacy_watchlist_member_refuses_bars(store, tok, clock):
    store.set_setting(settings.WATCH_KEY, ["AAPL"], actor="t", reason="t")
    r = do(store, tok, clock)
    assert r["refusals"] and store.read_bars("AAPL") == []


def test_removed_list_member_is_not_active(store, tok, clock):
    lists.create_list(store, "mine", None, "", actor="t", reason="t")
    lists.add_members(store, "mine", ["AAPL"], actor="t", reason="t")
    lists.remove_members(store, "mine", ["AAPL"], actor="t", reason="t")
    assert not do(store, tok, clock)["refusals"]


def test_relookup_same_provider_is_idempotent(store, tok, clock):
    f = Fetcher()
    do(store, tok, clock, f)
    log = store.db.execute("SELECT COUNT(*) FROM bars_log").fetchone()[0]
    clock.advance(days=1)
    r = do(store, tok, clock, f)
    assert not r["refusals"] and not r["errors"] and r["bars_count"] == 4
    assert store.db.execute("SELECT COUNT(*) FROM bars_log").fetchone()[0] == log        # unchanged refetch logs nothing
    row = store.adhoc_get("AAPL")
    assert row["lookups"] == 2 and row["requests"] >= 5 and row["owns_bars"]
    assert row["first_lookup_at"] < row["last_lookup_at"]
    assert len(store.adhoc_list()) == 1


def test_relookup_with_a_split_in_the_overlap_rewrites_history(store, tok, clock):
    do(store, tok, clock)
    clock.advance(days=7)                                                  # 2026-01-12
    later = BARS + eod(("2026-01-05", 52.0), ("2026-01-06", 53.0))
    f = Fetcher(rows=later, splits=[{"date": "2026-01-05", "split": "2.000000/1.000000"}])
    r = do(store, tok, clock, f)
    assert not r["errors"] and r["adjustments"]
    assert [b["close"] for b in store.read_bars("AAPL")] == [50.0, 50.5, 51.0, 51.5, 52.0, 53.0]
    assert len(store.read_adjustments("AAPL")) == 1 and store.read_adjustments("AAPL")[0]["bars_rewritten"] == 6
    assert store.adhoc_get("AAPL")["bars_last"] == "2026-01-06"


def test_preexisting_same_provider_bars_are_refreshed_but_not_owned(store, tok, clock):
    store.append_bars("AAPL", "1d", [{"ts": "2025-12-29", "open": 100, "high": 101, "low": 99, "close": 100.0, "volume": 1}], source="eodhd")
    r = do(store, tok, clock)
    assert not r["refusals"] and r["bars_count"] == 4
    assert store.adhoc_get("AAPL")["owns_bars"] in (0, False)              # the user's data: a purge must not delete it


# ---- purge -------------------------------------------------------------------------------------------------------------
def counts(store, sym):
    return {t: store.db.execute(f"SELECT COUNT(*) FROM {t} WHERE symbol=?", (sym,)).fetchone()[0]
            for t in ("bars", "bars_log", "quotes", "latest_quote", "adjustment_events", "adhoc_symbols")}


def test_purge_dry_run_deletes_nothing_and_yes_deletes(store, tok, clock):
    do(store, tok, clock)
    before = counts(store, "AAPL")
    assert before["bars"] == 4 and before["adhoc_symbols"] == 1
    dry = lookup.purge(store, ["AAPL"], yes=False, actor="t", reason="t")
    assert dry["dry_run"] and dry["symbols"]["AAPL"]["bars"] == 4 and counts(store, "AAPL") == before
    done = lookup.purge(store, ["AAPL"], yes=True, actor="t", reason="t")
    assert not done["dry_run"] and done["symbols"]["AAPL"]["bars"] == 4
    assert all(v == 0 for v in counts(store, "AAPL").values())
    assert store.adhoc_get("AAPL") is None


def test_purge_is_audited(store, tok, clock):
    do(store, tok, clock)
    lookup.purge(store, ["AAPL"], yes=True, actor="user:cli", reason="lookup purge")
    h = lists.history(store)
    assert h and h[0]["subject"] == "lookup:AAPL" and h[0]["actor"] == "user:cli" and '"bars": 4' in h[0]["old_value"]
    assert lookup.purge(store, ["AAPL"], yes=False, actor="t", reason="t")["refused"]       # the dry run writes no history row
    assert len(lists.history(store)) == len(h)


def test_purge_refuses_a_symbol_that_is_not_ad_hoc(store, tok, clock):
    seed_other(store, clock, "MSFT")
    res = lookup.purge(store, ["MSFT"], yes=True, actor="t", reason="t")
    assert res["refused"] and "MSFT" in res["refused"] and [b["close"] for b in store.read_bars("MSFT")] == [9.5]


def test_purge_refuses_a_list_member_and_a_watched_symbol(store, tok, clock):
    do(store, tok, clock)
    lists.create_list(store, "mine", None, "", actor="t", reason="t")
    lists.add_members(store, "mine", ["AAPL"], actor="t", reason="t")
    res = lookup.purge(store, ["AAPL"], yes=True, actor="t", reason="t")
    assert "AAPL" in res["refused"] and counts(store, "AAPL")["bars"] == 4
    lists.remove_members(store, "mine", ["AAPL"], actor="t", reason="t")
    store.set_setting(settings.WATCH_KEY, ["AAPL"], actor="t", reason="t")
    assert "AAPL" in lookup.purge(store, ["AAPL"], yes=True, actor="t", reason="t")["refused"]


def test_purge_one_refused_symbol_does_not_block_the_others(store, tok, clock):
    do(store, tok, clock)
    seed_other(store, clock, "MSFT")
    res = lookup.purge(store, ["MSFT", "AAPL"], yes=True, actor="t", reason="t")
    assert list(res["refused"]) == ["MSFT"] and counts(store, "AAPL")["bars"] == 0 and store.read_bars("MSFT")


def test_purge_keeps_bars_it_does_not_own(store, tok, clock):
    seed_other(store, clock)
    do(store, tok, clock)                                                  # quote only; the cboe bars belong to someone else
    res = lookup.purge(store, ["AAPL"], yes=True, actor="t", reason="t")
    assert not res["refused"] and [b["close"] for b in store.read_bars("AAPL")] == [9.5]
    assert store.last_quote("AAPL") is None and store.adhoc_get("AAPL") is None


def test_purge_removes_adjustment_events(store, tok, clock):
    do(store, tok, clock)
    clock.advance(days=7)
    do(store, tok, clock, Fetcher(rows=BARS + eod(("2026-01-05", 52.0)), splits=[{"date": "2026-01-05", "split": "2/1"}]))
    assert counts(store, "AAPL")["adjustment_events"] == 1
    lookup.purge(store, ["AAPL"], yes=True, actor="t", reason="t")
    assert counts(store, "AAPL")["adjustment_events"] == 0


# ---- the token and the errors -------------------------------------------------------------------------------------------
@pytest.mark.parametrize("status", [401, 402, 403])
def test_auth_failures_name_the_subscription_and_never_the_token(store, tok, clock, status):
    r = do(store, tok, clock, Fetcher(fail=status))
    text = " ".join(r["errors"])
    assert str(status) in text and "subscription" in text and SECRET not in text and "api_token" not in text
    assert store.read_bars("AAPL") == [] and store.last_quote("AAPL") is None and store.adhoc_get("AAPL") is None


def test_the_token_never_reaches_output_logs_or_exceptions(store, tok, clock, caplog, capsys):
    caplog.set_level(logging.DEBUG)
    r = do(store, tok, clock)
    blob = json.dumps(r, default=str) + caplog.text + capsys.readouterr().out
    assert SECRET not in blob
    missing = EodhdProvider(token_file=tok.parent / "nope.token")
    out = lookup.lookup("AAPL", store, missing, Fetcher(), clock)
    assert out["errors"] and SECRET not in json.dumps(out)


def test_a_real_fetcher_with_the_domain_not_allowed_says_so(store, tok, clock):
    r = lookup.lookup("AAPL", store, prov(tok, clock), HttpFetcher([]), clock)
    assert r["errors"] and "domain not allowed" in r["errors"][0] and "eodhd.com" in r["errors"][0] and SECRET not in r["errors"][0]


# ---- CLI --------------------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, fetcher=None, clock=None):
    lines = []
    code = df_cli.run(df_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                      clock=clock or FakeClock(NOW), fetcher=fetcher)
    return code, "\n".join(lines)


@pytest.fixture
def cli_tok(temp_home):
    return write_token(temp_home / "secrets" / "eodhd.token")


def test_cli_lookup_needs_no_enabled_provider_and_says_delayed(inst, cli_tok):
    code, text = cli(inst, "lookup", "aapl", fetcher=Fetcher())
    assert code == 0, text
    low = text.lower()
    assert "aapl" in low and "eodhd" in low and "344.61" in text and "delayed" in low and "requests used: 3" in low
    assert "2025-12-29" in text and "2026-01-02" in text and "4" in text and SECRET not in text
    assert cli(inst, "bars", "AAPL")[1].splitlines()[0].startswith("2025-12-29")
    assert cli(inst, "lists", "list")[1].count("AAPL") == 0
    assert "AAPL" in cli(inst, "lookup", "list")[1]


def test_cli_days_provider_and_bad_input(inst, cli_tok):
    code, text = cli(inst, "lookup", "--days", "30", "--provider", "eodhd", "AAPL", fetcher=Fetcher(rows=eod(("2025-11-03", 1.0), ("2026-01-02", 2.0))))
    assert code == 0 and "1 stored" in text or "bars: 1" in text
    assert cli(inst, "lookup", "--days", "0", "AAPL", fetcher=Fetcher())[0] == 2
    assert cli(inst, "lookup", "bad symbol", fetcher=Fetcher())[0] in (1, 2)
    assert cli(inst, "lookup", "--provider", "nope", "AAPL", fetcher=Fetcher())[0] in (1, 2)


def test_cli_domain_not_allowed(inst, cli_tok):
    code, text = cli(inst, "lookup", "AAPL")
    assert code == 1 and "domain not allowed" in text and SECRET not in text


def test_cli_auth_failure_exit_code_and_hint(inst, cli_tok):
    code, text = cli(inst, "lookup", "AAPL", fetcher=Fetcher(fail=402))
    assert code == 1 and "subscription" in text and SECRET not in text


def test_cli_refusal_is_reported(inst, cli_tok):
    cli(inst, "watch", "add", "AAPL")
    code, text = cli(inst, "lookup", "AAPL", fetcher=Fetcher())
    assert "refus" in text.lower() and "344.61" in text and cli(inst, "bars", "AAPL")[1].startswith("no stored bars")


def test_cli_purge_dry_run_is_the_default(inst, cli_tok):
    cli(inst, "lookup", "AAPL", fetcher=Fetcher())
    code, text = cli(inst, "lookup", "purge", "AAPL")
    assert code == 0 and "dry run" in text.lower() and "--yes" in text and "bars" in text
    assert len(cli(inst, "bars", "AAPL")[1].splitlines()) == 4
    assert cli(inst, "lookup", "purge", "AAPL", "--dry-run")[0] == 0
    assert cli(inst, "lookup", "purge", "AAPL", "--dry-run", "--yes")[0] == 2
    code, text = cli(inst, "lookup", "purge", "AAPL", "--yes")
    assert code == 0 and "deleted" in text.lower()
    assert cli(inst, "bars", "AAPL")[1].startswith("no stored bars") and "AAPL" not in cli(inst, "lookup", "list")[1]


def test_cli_purge_refuses_non_adhoc_and_exits_1(inst, cli_tok):
    cli(inst, "providers", "enable", "cboe")
    cli(inst, "watch", "add", "MSFT")
    code, text = cli(inst, "lookup", "purge", "MSFT", "--yes")
    assert code == 1 and "not an ad-hoc" in text


def test_cli_uppercase_purge_and_list_are_symbols_not_verbs(inst, cli_tok):
    code, text = cli(inst, "lookup", "PURGE", fetcher=Fetcher())
    assert "purge" in text.lower() and "dry run" not in text.lower()


def test_cli_list_accepts_dry_run_and_only_reads(inst, cli_tok):
    cli(inst, "lookup", "AAPL", fetcher=Fetcher())
    f = Fetcher()
    code, text = cli(inst, "lookup", "list", "--dry-run", fetcher=f)
    assert code == 0 and "AAPL" in text and f.calls == []
    assert text == cli(inst, "lookup", "list")[1]


def test_cli_lookup_dry_run_refuses_before_store_or_network(inst, cli_tok):
    f = Fetcher()
    code, text = cli(inst, "lookup", "AAPL", "--dry-run", fetcher=f)
    assert code == 2
    assert "datafeeder lookup purge" in text
    assert f.calls == []
    assert not inst.market_db.exists()


def test_cli_lookup_json_and_next_day_incremental_relookup(inst, cli_tok):
    f1 = Fetcher()
    code, out1 = cli(inst, "lookup", "aapl", "--json", fetcher=f1, clock=FakeClock(NOW))
    assert code == 0, out1
    d1 = json.loads(out1)
    assert d1["symbol"] == "AAPL" and d1["provider"] == "eodhd"
    assert d1["maintained"] is False and d1["delayed"] is True
    assert d1["bars_count"] == 4 and d1["bars_new"] == 4
    assert d1["first_bar"] == "2025-12-29" and d1["last_bar"] == "2026-01-02"
    assert d1["quote"]["price"] == 344.61 and not d1["errors"]

    clk2 = FakeClock(NOW + timedelta(days=1))
    f2 = Fetcher(rows=BARS + eod(("2026-01-05", 104.5)))
    code2, out2 = cli(inst, "lookup", "AAPL", "--json", fetcher=f2, clock=clk2)
    assert code2 == 0, out2
    d2 = json.loads(out2)
    assert d2["bars_new"] == 1 and d2["bars_count"] == 5
    assert d2["first_bar"] == "2025-12-29" and d2["last_bar"] == "2026-01-05"

    bars_out = cli(inst, "bars", "AAPL", clock=clk2)[1].splitlines()
    assert len(bars_out) == 5
    assert bars_out[0].startswith("2025-12-29") and "100" in bars_out[0]
    assert bars_out[-1].startswith("2026-01-05") and "104.5" in bars_out[-1]


# ---- REST, MCP -----------------------------------------------------------------------------------------------------------
def test_api_lists_adhoc_symbols_and_has_no_write_route(store, tok, clock, tmp_path):
    do(store, tok, clock)
    auth = AuthStore(tmp_path / "auth.db", clock)
    secret = auth.create("reader", ["read"], ttl="30d")[1]
    auth.close()
    app = df_api.FeederApp(df_api.FeederContext(store, tmp_path / "auth.db", clock))
    hdr = {"Authorization": f"Bearer {secret}"}
    r = app.handle("GET", "/v1/lookup", hdr)
    assert r.status == 200
    row = r.body["lookups"][0]
    assert row["symbol"] == "AAPL" and row["maintained"] is False and row["last_bar"] == "2026-01-02" and row["looked_up_at"]
    assert row["provider"] == "eodhd" and row["quote_delayed"] is True and r.body["quality"] == "delayed"
    assert app.handle("POST", "/v1/lookup", hdr, b"{}").status == 405          # the API stays read-only
    assert app.handle("GET", "/v1/lookup", {}).status == 401
    assert app.handle("GET", "/v1/lookup?x=1", hdr).status == 422


def test_mcp_has_a_tool_for_the_lookup_listing():
    tool = mcp_server.BY_NAME["list_lookups"]
    assert tool.path == "/v1/lookup"
    assert "/v1/lookup" in {r.template for r in df_api.ROUTES}


# ---- review fixes: `maintained` is live; bars a list may have written are never purged ---------------------------------
def test_view_reports_maintained_live(store, tok, clock):
    do(store, tok, clock)
    assert lookup.list_adhoc(store)[0]["maintained"] is False
    lists.create_list(store, "mine", None, "", actor="t", reason="t")
    lists.add_members(store, "mine", ["AAPL"], actor="t", reason="t")
    v = lookup.list_adhoc(store)[0]
    assert v["maintained"] is True and "mine" in v["maintained_by"]
    lists.remove_members(store, "mine", ["AAPL"], actor="t", reason="t")
    v = lookup.list_adhoc(store)[0]
    assert v["maintained"] is False and v["maintained_by"] is None


def test_purge_refuses_bars_once_a_list_has_held_the_symbol(store, tok, clock):
    do(store, tok, clock)
    lists.create_list(store, "mine", None, "", actor="t", reason="t")
    lists.add_members(store, "mine", ["AAPL"], actor="t", reason="t")
    lists.remove_members(store, "mine", ["AAPL"], actor="t", reason="t")      # no longer maintained, but a list may have written bars
    res = lookup.purge(store, ["AAPL"], yes=True, actor="t", reason="t")
    assert "AAPL" in res["refused"] and "list" in res["refused"]["AAPL"] and counts(store, "AAPL")["bars"] == 4
    assert store.adhoc_get("AAPL") is not None
