"""One-time ticker lookup: ONE explicit retrieval of a symbol's current quote and its history, written to the database.

NOT a subscription: an ad-hoc symbol never joins a list or a level, the legacy watchlist is untouched, and the scheduler never
collects it. It is only recorded in `adhoc_symbols` (when, which provider, how many requests) so that reads can say the data is
not maintained (`maintained: false`, its `last_bar` and `looked_up_at`) and `lookup purge` can remove exactly what a lookup wrote.
The quote is DELAYED (US stocks about 15 minutes): research grade, never real time and never for execution.

Bars are keyed without a provider, so the lookup refuses to write bars for a symbol another provider already holds bars for, or
that a list or the legacy watchlist maintains (the quote is still written). Same-provider bars go through the collector's own
incremental path, so a split in the overlap triggers the same re-adjustment rewrite as a scheduled run.
Mechanism only: which provider and how much history are the caller's choice (`--provider`, `--days`)."""
import re
from datetime import timedelta

from datafeeder import futures, settings
from datafeeder.collector import TIMEFRAME, Report, _bars
from datafeeder.errors import DataFeederError, FeedError
from datafeeder.fetch import check_symbol

_AUTH_HTTP = re.compile(r"HTTP (401|402|403)\b")
_TOKEN_QS = re.compile(r"(api_token|apikey|token)=[^&\s]+", re.I)
DELAYED_NOTE = "delayed (US stocks about 15 minutes), not real time, not for execution"
_BIG = "￿"


def _clean(error, provider: str) -> str:
    """An error as safe text: a key in a query string removed, and for a refused key or plan the subscription hint."""
    text = _TOKEN_QS.sub(r"\1=***", str(error))
    if _AUTH_HTTP.search(text):
        text += f" ({provider}: the key may be wrong or the subscription may have lapsed; check the token file and the plan)"
    return text


class _Counting:
    """Counts the HTTP requests a fetcher makes (a bundled request is one per part), for the 'requests used' report."""

    def __init__(self, fetcher):
        self._fetcher, self.count = fetcher, 0

    def fetch(self, req):
        self.count += 1 + (len(req.companions) if req.bundle_as else 0)
        return self._fetcher.fetch(req)


def maintained_by(store, symbol: str) -> str | None:
    """Why something else already maintains `symbol` (an active list member or the legacy watchlist), else None."""
    with store._lock:
        names = [r["list"] for r in store.db.execute(
            "SELECT DISTINCT list FROM list_members WHERE symbol=? AND removed_at IS NULL ORDER BY list", (symbol,))]
    if names:
        return f"it is an active member of the list {', '.join(names)}"
    if symbol in settings.stored_watch(store):
        return "it is on the legacy watchlist"
    return None


def ever_listed(store, symbol: str) -> list[str]:
    """Names of the lists that held `symbol` at any time, removed memberships included (a list collector may have written bars)."""
    with store._lock:
        return [r["list"] for r in store.db.execute("SELECT DISTINCT list FROM list_members WHERE symbol=? ORDER BY list", (symbol,))]


def _quote_steps(provider, sym):
    if getattr(provider, "supports_lookup_quote", False):
        return provider.lookup_quote_request(sym), getattr(provider, "parse_lookup_quote")
    if getattr(provider, "quotes", True):
        return provider.quote_request(sym), provider.parse_quote
    raise FeedError(f"{provider.name} has no quote")


def lookup(symbol, store, provider, fetcher, clock, *, days: int | None = None) -> dict:
    """ONE retrieval of `symbol`: the quote, then the bars (`days` back from today; None = everything the provider returns).
    Each step is isolated: a failing step is reported in `errors` and the other still runs. Returns the result dict."""
    result = {"symbol": str(symbol).strip().upper(), "provider": provider.name, "delayed": True, "delayed_note": DELAYED_NOTE,
              "maintained": False, "quote": None, "bars_new": 0, "bars_count": 0, "first_bar": None, "last_bar": None,
              "requests": 0, "refusals": [], "errors": [], "adjustments": [], "looked_up_at": None}
    try:
        if futures.is_future(str(symbol)):
            raise FeedError(f"a lookup serves stocks, ETFs and indices only, not the futures symbol {symbol!r}")
        sym = check_symbol(str(symbol))
    except DataFeederError as e:
        result["errors"].append(_clean(e, provider.name))
        return result
    result["symbol"] = sym
    counting = _Counting(fetcher)
    now = clock.now()
    row = store.adhoc_get(sym)
    had_bars = store.first_bar_ts(sym, TIMEFRAME) is not None

    # the quote (always a lookup-only request; never joins the scheduled path)
    quote = None
    try:
        request, parse = _quote_steps(provider, sym)
        quote = parse(counting.fetch(request).text)
    except Exception as e:                 # isolated: the bars may still arrive
        result["errors"].append(f"{sym} quote: {_clean(e, provider.name)}")

    # the bars, unless another source owns them
    other = [s for s in store.bar_sources(sym, TIMEFRAME, "", _BIG) if s != provider.name] if had_bars else []
    reason = maintained_by(store, sym)
    wrote_bars = False
    if other:
        result["refusals"].append(f"bars not written: {sym} already has bars from {', '.join(other)} (bars have no provider in their key, "
                                  "so another provider's would mix with them)")
    elif reason:
        result["refusals"].append(f"bars not written: {reason}, so the scheduled collector maintains its bars")
    else:
        start = (now - timedelta(days=int(days))).date().isoformat() if days else None
        report = Report(provider=provider.name)
        try:
            with store.no_events():
                _bars(sym, store, provider, counting, start, report, TIMEFRAME, now.date())
            wrote_bars = True
        except Exception as e:
            result["errors"].append(f"{sym} bars: {_clean(e, provider.name)}")
        result["bars_new"] = report.new_bars
        result["adjustments"] = list(report.adjustments)
    if quote is not None:
        store.append_quote(sym, quote)
        result["quote"] = {k: quote.get(k) for k in ("ts", "source", "price", "volume", "prev_close")}
    result["requests"] = counting.count
    dates = store.bar_dates(sym, TIMEFRAME, "", _BIG)
    result["bars_count"] = len(dates)
    result["first_bar"], result["last_bar"] = (dates[0], dates[-1]) if dates else (None, None)
    if quote is not None or wrote_bars:         # something was stored: record the lookup (a total failure leaves no trace)
        owns = bool(wrote_bars and (not had_bars or (row and row["owns_bars"])))
        rec = store.adhoc_record(sym, provider.name, owns_bars=owns, requests=counting.count)
        result["looked_up_at"] = rec["last_lookup_at"]
    return result


def view(store, row: dict) -> dict:
    """An ad-hoc row as the API and CLI show it: the stored fields plus `last_bar` (live), `maintained` (live: true when a list or the watchlist now collects it) and the quote note."""
    last = store.last_bar_ts(row["symbol"], TIMEFRAME)
    q = store.last_quote(row["symbol"])
    why = maintained_by(store, row["symbol"])
    return {"symbol": row["symbol"], "provider": row["provider"], "first_lookup_at": row["first_lookup_at"],
            "last_lookup_at": row["last_lookup_at"], "looked_up_at": row["last_lookup_at"], "lookups": row["lookups"],
            "requests": row["requests"], "bars_first": row["bars_first"], "bars_last": row["bars_last"], "last_bar": last,
            "owns_bars": bool(row["owns_bars"]), "maintained": why is not None, "maintained_by": why, "quote_delayed": True,
            "last_quote": {k: q[k] for k in ("ts", "source", "price")} if q else None}


def list_adhoc(store) -> list[dict]:
    return [view(store, r) for r in store.adhoc_list()]


def purge(store, symbols, *, yes: bool, actor: str, reason: str) -> dict:
    """Delete what lookups wrote, for the named AD-HOC symbols only. Without `yes` nothing is deleted (a dry run: the counts).
    A symbol is refused when it is not in `adhoc_symbols`, is an active list member or on the legacy watchlist, or its bars
    come from a provider other than the lookup's. Each deletion is one transaction plus a `lists_history` row (subject
    `lookup:SYMBOL`, old_value = the counts) so it is auditable. Returns {dry_run, symbols: {sym: counts}, refused: {sym: why}}."""
    out = {"dry_run": not yes, "symbols": {}, "refused": {}}
    for raw in symbols:
        sym = str(raw).strip().upper()
        row = store.adhoc_get(sym)
        if row is None:
            out["refused"][sym] = "not an ad-hoc symbol (only symbols fetched by `lookup` can be purged here)"
            continue
        why = maintained_by(store, sym)
        if why:
            out["refused"][sym] = f"{why}; it is maintained, not ad-hoc (remove it from there first)"
            continue
        listed = ever_listed(store, sym)
        if row["owns_bars"] and listed:
            out["refused"][sym] = (f"it was a member of the list {', '.join(listed)}, which may have written bars; "
                                   "refusing to delete bars (remove them by hand if you are sure)")
            continue
        foreign = [s for s in store.bar_sources(sym, TIMEFRAME, "", _BIG) if s != row["provider"]]
        if row["owns_bars"] and foreign:
            out["refused"][sym] = f"its bars include data from {', '.join(foreign)}, not only the lookup's"
            continue
        if yes:
            counts = store.adhoc_purge(sym, row, audit=(actor, reason))
        else:
            counts = store.adhoc_purge_counts(sym, row)
        out["symbols"][sym] = counts
    return out
