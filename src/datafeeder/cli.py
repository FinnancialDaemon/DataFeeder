"""`datafeeder ...`: the providers, one collection, the stored prices, tokens and the daemon (docs/datafeeder.md).

  datafeeder [--home DIR] [--instance NAME] [--port N] COMMAND
    run                                              the daemon in the foreground (default when no command is given)
    start | stop                                     the daemon in the background (pidfile, log file)
    providers list|enable NAME [--interval SECONDS] [--backfill-days N]|disable NAME
    domains list|allow HOST|deny HOST                (the fetcher's domain allow-list)
    watch list|add SYMBOL...|rm SYMBOL...            (the symbols to collect)
    lists list|show NAME|create NAME [--level L] [--description T]|rm NAME|rename OLD NEW|add NAME SYMBOL...|
          remove NAME SYMBOL...|set-level NAME LEVEL|none|adopt-watch NAME|
          seed NAME [--provider P] [--days N] [--no-backfill]     (named ticker lists; seed = shipped example list, then bars)
    futures list|examples|adopt ROOT|add ROOT --months M,.. --multiplier X --expiry-rule R --contracts N --tz TZ [--session T]|
            set ROOT [...]|rm ROOT|roll-days show|set N|schedule show|set ...|clear|resolve SYMBOL    (equity-index futures)
    levels list|examples|adopt NAME|add NAME --provider P --kind bars|quotes [--interval S] [--max-symbols N]|
           set NAME [--provider P] [--interval S|none] [--max-symbols N|none] [--timeframe T] [--description T]|rm NAME
    market show|set [--tz Z] [--open HH:MM] [--close HH:MM] [--lead-minutes N] [--afterhours-interval S] [--afterhours-end HH:MM]
    market holidays list|add DATE --kind closed|early [--close HH:MM] [--name T]|rm DATE|reset|examples   (the market clock)
    adjust-tolerance show|set FRACTION               (re-adjustment check, e.g. 0.005 = 0.5%)
    min-interval show|set SECONDS                    (least time between requests to one host)
    quotes-retention show|set DAYS|clear|prune       (no default: nothing is deleted until you set it)
    contact show|set EMAIL                           (sent in the User-Agent)
    collect once [SYMBOL...] [--level NAME]          (every enabled provider and level now; the daemon does this on a schedule)
    collect backfill [--days N] [--provider NAME] SYMBOL...   (add OLDER bars to symbols already stored; refuses a re-adjusted history)
    lookup SYMBOL [--days N] [--provider NAME]       ONE retrieval of the quote (delayed) and the history; no subscription, never scheduled
    lookup list | lookup purge SYMBOL... [--dry-run|--yes]   (the ad-hoc symbols; purge deletes only what a lookup wrote, needs --yes)
    earnings collect (SYMBOL...|--list NAME|--all) (--from D --to D | --days-back M --days-ahead N) [--provider NAME]
    earnings show SYMBOL [--from D] [--to D]         (earnings calendar: report dates; no default window, never scheduled)
    earnings calendar (--from D --to D | --days-back M --days-ahead N) [--limit N] [--json]
    bars SYMBOL [--start D] [--end D] [--limit N]    stored daily bars
    symbols                                          what is stored, per symbol
    quote SYMBOL                                     the last stored quote
    sink set --url URL --token-file PATH|off [--discard]|status|test   (generic event sink, default off; loopback http only)
    status
    tokens create NAME --ttl 30d [--file PATH]|list|revoke NAME|rotate NAME [--grace 1h] [--file PATH]|audit [--failed]|audit --user NAME --json
    db status|use sqlite|postgres|test|prepare|migrate   storage backend (PostgreSQL default, SQLite explicit opt-in)
    mcp                                              MCP tool server on stdio for agents (needs the [mcp] extra)

Mechanism vs politics: which providers run, how often, how far back the first run reaches, which domains may be fetched
and which symbols are collected are the user's choices, stored in the database (settings). Nothing is enabled by default;
the shipped list (`providers.EXAMPLE_PROVIDERS`) is shown labelled "example, not a recommendation" and a provider becomes
active only when the user enables it, with an interval the user gives (there is no default interval). All output goes
through `out`.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import timedelta
from pathlib import Path

from datafeeder import config, daemon, dbcmd, dbconfig, earnings, futures, lists, lookup, market, settings, sink
from datafeeder import providers as providers_mod
from datafeeder.auth import AuthStore, parse_ttl
from datafeeder.clock import SystemClock
from datafeeder.errors import ConfigError, DataFeederError, FeedError
from datafeeder.fetch import PLACEHOLDER_CONTACT, HttpFetcher, check_symbol, resolve_contact, valid_contact

ACTOR = "user:cli"
EXAMPLE_LABEL = providers_mod.EXAMPLE_LABEL
START_WAIT_S, STOP_WAIT_S = 15, 35


def run(args, instance, *, out=print, clock=None, fetcher=None):
    clock = clock or SystemClock()
    cmd = args.cmd
    try:
        if cmd == "start":
            return _start(instance, out)
        if cmd == "stop":
            return _stop(instance, out)
        if cmd == "tokens":
            return _tokens(args, instance, clock, out)
        if cmd == "mcp":
            return _mcp(args, instance)
        if cmd == "db":
            return dbcmd.run(args, instance, clock, out)
        if cmd == "lookup" and _lookup_verb(args) is None and args.dry_run:
            out("error: datafeeder lookup SYMBOL fetches and writes; --dry-run only applies to 'datafeeder lookup purge'")
            return 2
        seeding = cmd == "lists" and getattr(args, "lists_cmd", None) == "seed" and not args.no_backfill      # seed fetches and writes bars
        writes = cmd == "collect" or seeding or (cmd == "lookup" and _lookup_writes(args)) or (cmd == "earnings" and args.earnings_cmd == "collect")
        store = dbconfig.open_store(instance, clock, writer=writes)
        try:
            if cmd == "providers":
                return _providers(args, store, out)
            if cmd == "domains":
                return _domains(args, store, out)
            if cmd == "watch":
                return _watch(args, store, out)
            if cmd == "lists":
                return _lists(args, store, out, clock, fetcher)
            if cmd == "levels":
                return _levels(args, store, out)
            if cmd == "futures":
                return _futures(args, store, clock, out)
            if cmd == "market":
                return _market(args, store, clock, out)
            if cmd == "adjust-tolerance":
                return _adjust_tolerance(args, store, out)
            if cmd == "min-interval":
                return _min_interval(args, store, out)
            if cmd == "quotes-retention":
                return _quotes_retention(args, store, clock, out)
            if cmd == "contact":
                return _contact(args, store, out)
            if cmd == "sink":
                return _sink(args, store, clock, out)
            if cmd == "collect":
                return _collect(args, store, clock, fetcher, out)
            if cmd == "lookup":
                return _lookup(args, store, clock, fetcher, out)
            if cmd == "earnings":
                return _earnings(args, store, clock, fetcher, out)
            if cmd == "bars":
                return _bars(args, store, clock, out)
            if cmd == "symbols":
                return _symbols(store, out)
            if cmd == "quote":
                return _quote(args, store, clock, out)
            return _status(instance, store, clock, out)
        finally:
            store.close()
    except (DataFeederError, ValueError) as e:
        out(f"error: {e}")
        return 1
    except Exception as e:
        if type(e).__module__.split(".")[0] not in ("psycopg", "psycopg_pool"):
            raise
        out(f"error: PostgreSQL: {dbconfig.scrub(str(e).strip(), _dsn_or_none(instance))}")
        return 1


def _dsn_or_none(instance):
    try:
        return dbconfig.resolve(instance).dsn
    except DataFeederError:
        return None


# ---- providers and domains (user politics, stored in market.db) ------------------------------------------------
def _providers(args, store, out):
    stored = settings.stored_providers(store)
    by_name = {p["name"]: p for p in stored}
    cmd = args.providers_cmd
    examples = {e["name"]: e for e in providers_mod.EXAMPLE_PROVIDERS}
    if cmd == "list":
        out(f"{'provider':12} {'adapter':10} {'state':9} {'interval':>9} {'backfill':>9}")
        for p in stored:
            days = p.get("backfill_days")
            out(f"{p['name']:12} {p['adapter']:10} {'enabled' if p.get('enabled') else 'disabled':9} "
                f"{int(p.get('interval_s', 0)):>8}s {(str(days) + 'd') if days else 'all':>9}")
        shown = [e for e in providers_mod.EXAMPLE_PROVIDERS if e["name"] not in by_name]
        if shown:
            out(f"not adopted yet ({EXAMPLE_LABEL}; adopt with: providers enable NAME [--interval SECONDS]):")
            for e in shown:
                out(f"  {e['name']:12} {e['adapter']:10} data is {e['quality']}; needs domain {', '.join(e['hosts'])}")
        return 0
    name = args.name
    if cmd == "enable":
        if name not in by_name:
            example = examples.get(name)
            if example is None:
                out(f"error: no provider {name!r}; known: {', '.join(sorted(examples))}")
                return 2
            by_name[name] = {"name": name, "adapter": example["adapter"]}
            stored.append(by_name[name])
        if args.interval is not None and not settings.valid_interval(args.interval):
            out(f"error: --interval must be a finite number of seconds above 0 and at most {int(settings.MAX_INTERVAL_S)}")
            return 2
        if args.backfill_days is not None and args.backfill_days <= 0:
            out("error: --backfill-days must be a positive number of days")
            return 2
        # No --interval: enabled for level use only (interval 0); the legacy watchlist is not collected for this provider.
        # An existing stored interval is kept when --interval is not given (re-enabling must not reset it).
        by_name[name].update(enabled=True, interval_s=args.interval if args.interval is not None else by_name[name].get("interval_s", 0) or 0)
        if args.backfill_days is not None:
            by_name[name]["backfill_days"] = args.backfill_days
        by_name[name].setdefault("backfill_days", None)
    else:
        if name not in by_name:
            out(f"error: no stored provider {name!r}")
            return 2
        by_name[name]["enabled"] = False
    changed = store.set_setting(settings.PROVIDERS_KEY, stored, actor=ACTOR, reason=f"providers {cmd} {name}")
    kept = by_name[name].get("interval_s") or 0
    out(f"{name}: {('enabled, every ' + str(kept) + 's' if kept else 'enabled for levels only (no legacy interval)') if cmd == 'enable' else 'disabled'}"
        + ("" if changed else " (no change)"))
    if cmd == "enable":
        out("the fetcher reaches only allowed domains: see 'domains list'")
        if by_name[name].get("backfill_days") is None:
            out("backfill: everything the provider returns on the first run (set a window with --backfill-days N)")
    return 0


def _domains(args, store, out):
    current = settings.stored_domains(store)
    if args.domains_cmd == "list":
        out(f"allowed ({len(current)}): {' '.join(current) or '-'}")
        out(f"example list ({EXAMPLE_LABEL}): {' '.join(providers_mod.EXAMPLE_ALLOWED_DOMAINS)}")
        return 0
    host = args.host.strip().lower()
    if not host or "/" in host or " " in host or ":" in host:
        out("error: give a bare host name, such as cdn.cboe.com")
        return 2
    new = sorted(set(current) | {host}) if args.domains_cmd == "allow" else sorted(set(current) - {host})
    changed = store.set_setting(settings.DOMAINS_KEY, new, actor=ACTOR, reason=f"domains {args.domains_cmd} {host}")
    out(f"{host}: {'allowed' if args.domains_cmd == 'allow' else 'removed'}" + ("" if changed else " (no change)"))
    return 0


def _symbols_arg(raw, out, allow=None):
    """check_symbol for each; None (after printing the error) when one is bad, so nothing is half applied.
    `allow="contract"` also accepts raw futures contracts (ES:FUT:2026-12); `allow="read"` also the front alias."""
    syms = []
    for text in raw:
        try:
            if allow and futures.is_future(text):
                if allow == "contract":
                    syms.append(futures.check_collectable(text))
                else:
                    syms.append(futures.normalize(text))
            else:
                syms.append(check_symbol(text))
        except FeedError as e:
            out(f"error: {e}")
            return None
    return list(dict.fromkeys(syms))


def _watch(args, store, out):
    """The symbols to collect. Nothing is shipped or guessed."""
    watched = settings.stored_watch(store)
    if args.watch_cmd == "list":
        for sym in watched:
            out(sym)
        if not watched:
            out("no watched symbols; add some with: watch add SYMBOL...")
        return 0
    syms = _symbols_arg(args.symbols, out)
    if syms is None:
        return 2
    if args.watch_cmd == "rm":
        missing = [s for s in syms if s not in watched]
        if missing:
            out(f"{', '.join(missing)}: not watched")
            return 2
        store.set_setting(settings.WATCH_KEY, [s for s in watched if s not in syms], actor=ACTOR, reason=f"watch rm {' '.join(syms)}")
        out(f"{', '.join(syms)}: removed")
        return 0
    changed = store.set_setting(settings.WATCH_KEY, sorted(set(watched) | set(syms)), actor=ACTOR, reason=f"watch add {' '.join(syms)}")
    out(f"{', '.join(syms)}: watched" + ("" if changed else " (no change)"))
    return 0


def _adjust_tolerance(args, store, out):
    if args.tol_cmd == "show":
        stored = store.get_setting(settings.ADJUST_TOLERANCE_KEY, None)
        value = settings.adjust_tolerance(store)
        out(f"bars.adjust_tolerance: {value}" + ("" if stored is not None and value == stored
                                                else f" (example default, not a recommendation; set your own)"))
        return 0
    try:
        value = float(args.fraction)
    except ValueError:
        value = 0.0
    if not 0 < value < 1:
        out("error: the tolerance is a fraction between 0 and 1 (0.005 = 0.5%)")
        return 2
    changed = store.set_setting(settings.ADJUST_TOLERANCE_KEY, value, actor=ACTOR, reason="adjust-tolerance set")
    out(f"bars.adjust_tolerance: {value}" + ("" if changed else " (no change)"))
    return 0


def _sink(args, store, clock, out):
    """The generic event sink (sink.py): two settings and a local outbox; default off. Nothing here prints the token."""
    sub = args.sink_cmd
    if sub == "set":
        url = sink.check_url(args.url)
        path = os.path.abspath(os.path.expanduser(args.token_file))
        sink.read_token(path)                                    # refuses a missing, shared or empty file; content never shown
        a = store.set_setting(sink.URL_KEY, url, actor="user:cli", reason="sink set")
        b = store.set_setting(sink.TOKEN_FILE_KEY, path, actor="user:cli", reason="sink set")
        out(f"event sink on: {url} (token file {path}); facts are queued from now on" if a or b else "event sink unchanged")
        return 0
    if sub == "off":
        store.set_setting(sink.URL_KEY, None, actor="user:cli", reason="sink off")
        store.set_setting(sink.TOKEN_FILE_KEY, None, actor="user:cli", reason="sink off")
        left = store.sink_clear() if args.discard else store.sink_status()["queued"]
        out(f"event sink off; {left} queued fact(s) " + ("discarded" if args.discard else "kept (not sent while off; --discard drops them)"))
        return 0
    if sub == "test":
        url = store.get_setting(sink.URL_KEY)
        if not url:
            out("event sink is off (datafeeder sink set --url URL --token-file PATH)")
            return 1
        ok, text = sink.probe(url)
        out(f"event sink test: {'ok' if ok else 'FAILED'} ({text}); one health request, no event sent, token not used")
        return 0 if ok else 1
    st = store.sink_status()
    if not st["on"]:
        out(f"event sink: off ({st['queued']} queued, {st['dropped_full']} dropped, {st['rejected']} rejected)")
        return 0
    out(f"event sink: on, {st['url']}")
    out(f"  token file: {st['token_file']} ({sink.token_file_state(st['token_file'])})")
    out(f"  outbox: {st['queued']} queued (cap {st['cap']}, newest dropped beyond it); delivered {st['delivered']}; "
        f"dropped (cap) {st['dropped_full']}; rejected {st['rejected']}")
    out(f"  last ok: {st['last_ok_at'] or '-'}; last error: {st['last_error'] or '-'}"
        + (f" at {st['last_error_at']}" if st["last_error"] else ""))
    return 0


def _contact(args, store, out):
    stored = store.get_setting(settings.CONTACT_KEY, "")
    if args.contact_cmd == "show":
        contact, source = resolve_contact(stored)
        out(f"contact: {contact} ({source})")
        return 0
    value = args.email.strip()
    if not valid_contact(value):
        out(f"error: give your own e-mail address (not {PLACEHOLDER_CONTACT})")
        return 2
    changed = store.set_setting(settings.CONTACT_KEY, value, actor=ACTOR, reason="contact set")
    out(f"contact: {value}" + ("" if changed else " (no change)"))
    return 0


# ---- lists and levels (user politics, stored in market.db) -------------------------------------------------------
def _lists(args, store, out, clock=None, fetcher=None):
    """Named ticker lists. A symbol may be in many lists; per level the union of its lists is collected once."""
    cmd = args.lists_cmd
    kw = {"actor": ACTOR}
    try:
        if cmd == "list":
            rows = lists.list_lists(store)
            for r in rows:
                n = len(lists.members(store, r["name"]))
                out(f"{r['name']:16} level={r['level'] or '-':10} {n:>4} symbols  {r['description']}")
            if not rows:
                out("no lists; create one with: lists create NAME")
            return 0
        name = args.name.strip().lower()
        if cmd == "show":
            row = lists.get_list(store, name)
            if row is None:
                out(f"error: no list {name!r}")
                return 2
            level = lists.get_level(store, row["level"]) if row["level"] else None
            out(f"{name}: level {row['level'] or '-'}" + (f" ({level['kind']} via {level['provider']}, "
                f"{'every ' + str(int(level['interval_s'])) + 's' if level['interval_s'] else 'no interval set'})" if level else "")
                + (f"; {row['description']}" if row["description"] else ""))
            for m in lists.members(store, name):
                out(f"  {m['symbol']:10} since {m['added_at'] or '-'}")
            if row["level"]:
                others = [x for x in lists.level_view(store, level)["lists"] if x != name]
                if others:
                    out(f"  (level {row['level']} also holds lists: {', '.join(others)}; shared symbols are collected once)")
            return 0
        if cmd == "create":
            lists.create_list(store, name, args.level, args.description or "", reason=f"lists create {name}", **kw)
            out(f"list {name}: created" + (f", level {args.level}" if args.level else ", no level (not collected)"))
        elif cmd == "rm":
            lists.remove_list(store, name, reason=f"lists rm {name}", **kw)
            out(f"list {name}: removed (stored bars and quotes are kept)")
        elif cmd == "rename":
            lists.rename_list(store, name, args.new, reason=f"lists rename {name} {args.new}", **kw)
            out(f"list {name}: renamed to {args.new.strip().lower()}")
        elif cmd == "add":
            new = lists.add_members(store, name, args.symbols, reason=f"lists add {name}", **kw)
            out(f"{name}: " + (f"added {', '.join(new)}" if new else "no change"))
        elif cmd == "remove":
            done = lists.remove_members(store, name, args.symbols, reason=f"lists remove {name}", **kw)
            out(f"{name}: removed {', '.join(done)} (history kept; stored data kept)")
        elif cmd == "set-level":
            level = None if args.level.lower() == "none" else args.level.strip().lower()
            lists.set_list_level(store, name, level, reason=f"lists set-level {name} {level}", **kw)
            out(f"list {name}: level {level or 'none (not collected)'}")
        elif cmd == "seed":
            return _seed(args, store, clock, fetcher, out)
        else:  # adopt-watch
            moved = lists.adopt_watch(store, name, reason=f"lists adopt-watch {name}", **kw)
            out(f"moved {len(moved)} symbols from the legacy watchlist into list {name}; assign a level: lists set-level {name} LEVEL")
    except DataFeederError as e:
        out(f"error: {e}")
        return 2
    return 0


def _min_interval(args, store, out):
    if args.mi_cmd == "show":
        stored = store.get_setting(settings.MIN_INTERVAL_KEY, None)
        value = settings.min_interval(store)
        out(f"fetch.min_interval: {value} s between requests to one host"
            + ("" if settings.valid_min_interval(stored) else " (example default, not a recommendation; set your own)"))
        return 0
    try:
        value = float(args.seconds)
    except ValueError:
        value = -1.0
    if not settings.valid_min_interval(value):
        out(f"error: seconds must be a finite number from 0 (no spacing) to {int(settings.MAX_MIN_INTERVAL)}")
        return 2
    changed = store.set_setting(settings.MIN_INTERVAL_KEY, value, actor=ACTOR, reason="min-interval set")
    out(f"fetch.min_interval: {value} s" + ("" if changed else " (no change)") + " (the daemon applies it on its next tick)")
    return 0


def _quotes_retention(args, store, clock, out):
    cmd = args.qr_cmd
    days = settings.quotes_retention_days(store)
    if cmd == "show":
        out(f"quotes.retention_days: {days}" if days is not None else
            "quotes.retention_days: not set (every quote is kept; nothing is deleted until you set a retention)")
        return 0
    if cmd == "set":
        try:
            value = float(args.days)
        except ValueError:
            value = 0.0
        if not settings.valid_retention_days(value):
            out(f"error: days must be a finite number above 0 and at most {settings.MAX_RETENTION_DAYS}")
            return 2
        changed = store.set_setting(settings.QUOTES_RETENTION_KEY, value, actor=ACTOR, reason="quotes-retention set")
        out(f"quotes.retention_days: {value}" + ("" if changed else " (no change)")
            + "; the running daemon deletes older quotes about once an hour (the newest quote of each symbol is always kept)")
        return 0
    if cmd == "clear":
        had = store.get_setting(settings.QUOTES_RETENTION_KEY, None) is not None
        if had:
            store.set_setting(settings.QUOTES_RETENTION_KEY, None, actor=ACTOR, reason="quotes-retention clear")
        out("quotes.retention_days: cleared (every quote is kept)" if had else "quotes.retention_days: was not set")
        return 0
    if days is None:                                  # prune
        out("error: no retention is stored, so nothing is deleted; set one first: datafeeder quotes-retention set DAYS")
        return 2
    n = store.prune_quotes((clock.now() - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S"))
    out(f"quotes older than {days} days deleted: {n}")
    return 0


def _interval_arg(text, what):
    if text is None:
        return None
    if text.lower() == "none":
        return "clear"
    try:
        value = float(text)
    except ValueError:
        value = 0
    bound = settings.MAX_INTERVAL_S if what == "interval" else settings.MAX_COUNT
    if not (0 < value <= bound):     # also rejects nan and inf
        raise lists.ListsError(f"{what} must be a finite positive number (at most {int(bound)}) or 'none'")
    return value


def _levels(args, store, out):
    """Levels: data granularities with their own provider, kind and refresh rate. No interval ships; you set one."""
    cmd = args.levels_cmd
    kw = {"actor": ACTOR}
    try:
        if cmd == "list":
            rows = lists.list_levels(store)
            for lv in rows:
                v = lists.level_view(store, lv)
                out(f"{lv['name']:12} {lv['provider']:8} {lv['kind']:6} {lv['timeframe'] or '-':4} "
                    f"{(str(int(lv['interval_s'])) + 's') if lv['interval_s'] else 'no interval':>12} "
                    f"cap {int(lv['max_symbols']) if lv['max_symbols'] else '-':>4} {v['symbol_count']:>4} symbols "
                    f"lists={','.join(v['lists']) or '-'} " + ("collecting" if v["collecting"] else "idle: " + "; ".join(v["not_collecting_because"])))
            if not rows:
                out("no levels; see the examples with: levels examples")
            for w in lists.overlap_warnings(store):
                out(f"WARNING: {w}")
            return 0
        if cmd == "examples":
            out(f"shipped levels ({EXAMPLE_LABEL}); none has an interval, adopt one with: levels adopt NAME")
            for e in lists.EXAMPLE_LEVELS:
                out(f"  {e['name']:10} {e['provider']:6} {e['kind']:6} cap {e['max_symbols'] or '-'}  {e['description']}")
            return 0
        name = args.name.strip().lower()
        if cmd == "adopt":
            lists.adopt_example_level(store, name, reason=f"levels adopt {name}", **kw)
            out(f"level {name}: adopted from the examples with no interval; set one: levels set {name} --interval SECONDS")
        elif cmd == "add":
            interval = _interval_arg(args.interval, "interval")
            lists.add_level(store, name, args.provider, args.kind, args.timeframe, None if interval == "clear" else interval,
                            args.max_symbols, args.description or "", reason=f"levels add {name}", **kw)
            out(f"level {name}: added" + ("" if args.interval else " with no interval (nothing is collected until you set one)"))
        elif cmd == "rm":
            lists.remove_level(store, name, reason=f"levels rm {name}", **kw)
            out(f"level {name}: removed")
        else:  # set
            changes = {}
            if args.provider:
                changes["provider"] = args.provider
            if args.timeframe:
                changes["timeframe"] = args.timeframe
            if args.description is not None:
                changes["description"] = args.description
            for flag, key in (("interval", "interval_s"), ("max_symbols", "max_symbols")):
                text = getattr(args, flag)
                if text is not None:
                    value = _interval_arg(text, flag.replace("_", " "))
                    changes[key] = None if value == "clear" else value
            if not changes:
                out("error: nothing to change; give --provider, --interval, --max-symbols, --timeframe or --description")
                return 2
            lists.set_level(store, name, reason=f"levels set {name}", **kw, **changes)
            out(f"level {name}: updated")
    except DataFeederError as e:
        out(f"error: {e}")
        return 2
    return 0


# ---- the market clock (user politics, stored in settings) --------------------------------------------------------
def _show_clock(store, clock, out):
    c, src, ph = market.stored_clock(store), market.clock_sources(store), market.current_phase(store, clock.now())
    mark = lambda k: "" if src[k] == "stored" else f"  ({market.EXAMPLE_LABEL})"
    out(f"market zone {c.tz}{mark('tz')}: session {c.open}-{c.close}{mark('open') or mark('close')}")
    out(f"  standard speed from {c.lead_minutes} min before the open{mark('lead_minutes')}")
    out(f"  after the close: one run per {c.afterhours_interval_s}s{mark('afterhours_interval_s')} until {c.afterhours_end}{mark('afterhours_end')}, then paused")
    out(f"now: {ph.name}" + (f"; next change to {ph.next_phase} at {ph.next_change.astimezone(ph.local_now.tzinfo).strftime('%Y-%m-%d %H:%M %Z')}"
                              if ph.next_change else "") + f"  (local {ph.local_now.strftime('%Y-%m-%d %H:%M %Z')})")


def _market(args, store, clock, out):
    """The market clock: when quotes run at standard speed, hourly after the close, or not at all. Stored values are yours; the
    shipped numbers are labelled examples that apply only until you store one."""
    kw = {"actor": ACTOR}
    try:
        if args.market_cmd == "show":
            _show_clock(store, clock, out)
            return 0
        if args.market_cmd == "set":
            changes = {"tz": args.tz, "open": args.open, "close": args.close, "lead_minutes": args.lead_minutes,
                       "afterhours_interval_s": args.afterhours_interval, "afterhours_end": args.afterhours_end}
            if all(v is None for v in changes.values()):
                out("error: nothing to change; give --tz, --open, --close, --lead-minutes, --afterhours-interval or --afterhours-end")
                return 2
            market.set_clock(store, changes, reason="market set " + " ".join(k for k, v in changes.items() if v is not None), **kw)
            _show_clock(store, clock, out)
            return 0
        cmd = args.holidays_cmd
        if cmd in ("list", "examples"):
            items = market.stored_holidays(store) if cmd == "list" else list(market.EXAMPLE_HOLIDAYS)
            label = f"stored list" if cmd == "list" and market.holidays_stored(store) else f"{market.EXAMPLE_LABEL}; check against the exchange"
            out(f"holidays and early closes ({label}):" if cmd == "list" else f"shipped holidays ({market.EXAMPLE_LABEL}); the first add/rm copies them into your list")
            for h in items:
                out(f"  {h.day}  " + ("closed" if h.kind == "closed" else f"early close {h.close}") + (f"  {h.name}" if h.name else ""))
            return 0
        if cmd == "add":
            h = market.add_holiday(store, args.date, args.kind, args.close, args.name or "", reason=f"market holidays add {args.date}", **kw)
            out(f"{h.day}: " + ("closed" if h.kind == "closed" else f"early close at {h.close}"))
        elif cmd == "rm":
            market.remove_holiday(store, args.date, reason=f"market holidays rm {args.date}", **kw)
            out(f"{args.date}: removed")
        else:
            market.reset_holidays(store, reason="market holidays reset", **kw)
            out(f"stored holiday list dropped; the shipped examples apply again ({market.EXAMPLE_LABEL})")
    except DataFeederError as e:
        out(f"error: {e}")
        return 2
    return 0


# ---- futures (user politics, stored in market.db settings) ------------------------------------------------------
def _spec_from_args(args) -> dict:
    spec = {"root": args.root}
    if args.months is not None:
        try:
            spec["months"] = [int(m) for m in args.months.split(",")]
        except ValueError:
            raise futures.FuturesError("months must be a comma list of month numbers, for example 3,6,9,12") from None
    for key in ("multiplier", "expiry_rule", "contracts", "tz", "session", "name"):
        value = getattr(args, key, None)
        if value is not None:
            spec[key] = value
    return spec


def _show_spec(s):
    return (f"{s['root']:6} months {','.join(map(str, s['months']))}  x{s['multiplier']:g}  expiry {s['expiry_rule']}  "
            f"{s['contracts']} contract(s) collected  tz {s['tz']}" + (f"  session: {s['session']}" if s.get("session") else ""))


def _futures(args, store, clock, out):
    """Equity-index futures: instruments, the roll rule and the fetch schedule. Nothing is shipped enabled."""
    cmd, kw = args.futures_cmd, {"actor": ACTOR}
    now = clock.now()
    try:
        if cmd == "list":
            view = futures.overview(store, now)
            for row in view["instruments"]:
                out(_show_spec(row))
                out(f"       collecting: {', '.join(c['symbol'] + ' (expires ' + c['expiry'] + ')' for c in row['contracts_collected'])}")
                if row["front"]:
                    out(f"       front today ({row['front']['resolved_on']}): {row['front']['symbol']}")
            if not view["instruments"]:
                out("no futures instruments; see the examples with: futures examples")
            out("roll days: " + (str(view["roll_days"]) if view["roll_days"] is not None
                                 else "not set (ROOT:FUT:front is refused until you run: futures roll-days set N)"))
            _show_schedule(view["schedule"], out)
            out("collecting now" if view["collecting"] else "idle: " + "; ".join(view["not_collecting_because"]))
            return 0
        if cmd == "examples":
            out(f"shipped instruments ({EXAMPLE_LABEL}); check them against the exchange. Adopt one with: futures adopt ROOT")
            for e in futures.EXAMPLE_INSTRUMENTS:
                out("  " + _show_spec(e) + f"  ({e['name']})")
            return 0
        if cmd == "resolve":
            sym = futures.normalize(args.symbol)
            if sym is None:
                out(f"error: {args.symbol!r} is not a futures symbol (ROOT:FUT:YYYY-MM or ROOT:FUT:front)")
                return 2
            r = futures.resolve(store, sym, now)
            out(f"{sym} -> {r['symbol']}" + (f" (front on {r['resolved_on']}, roll {r['roll_days']} days before expiry {r['expiry']})" if r["alias"] else ""))
            return 0
        if cmd == "roll-days":
            if args.roll_cmd == "show":
                days = futures.roll_days(store)
                out(f"roll days: {days if days is not None else 'not set'}")
                return 0
            days = futures.set_roll_days(store, args.days, reason=f"futures roll-days set {args.days}", **kw)
            out(f"roll days: {days} (front rolls to the next contract {days} days before expiry)")
            return 0
        if cmd == "schedule":
            if args.schedule_cmd == "show":
                _show_schedule(futures.schedule(store), out)
                out(("collecting now" if (st := futures.status(store, now))["collecting"] else "idle: " + "; ".join(st["not_collecting_because"])))
                return 0
            if args.schedule_cmd == "clear":
                futures.clear_schedule(store, reason="futures schedule clear", **kw)
                out("futures schedule cleared (nothing is collected for futures; stored data kept)")
                return 0
            sched = futures.make_schedule(args.provider, args.tz or futures.EXAMPLE_TZ,
                                          futures.parse_fetches(args.at) if args.at else None)
            if not args.at or not args.tz:
                out(f"note: no --at / --tz given: the {EXAMPLE_LABEL} values were stored (editable by running this command again)")
            futures.set_schedule(store, sched, reason="futures schedule set", **kw)
            _show_schedule(sched, out)
            out("the provider must be enabled (providers enable NAME) and its host allowed (domains allow HOST)")
            return 0
        root = args.root.strip().upper()
        if cmd == "adopt":
            futures.adopt_example(store, root, reason=f"futures adopt {root}", **kw)
            out(f"{root}: adopted from the examples ({EXAMPLE_LABEL}); nothing is collected until a schedule is set")
        elif cmd == "add":
            futures.add_instrument(store, _spec_from_args(args), reason=f"futures add {root}", **kw)
            out(f"{root}: added")
        elif cmd == "set":
            changes = _spec_from_args(args)
            changes.pop("root")
            if not changes:
                out("error: nothing to change; give --months, --multiplier, --expiry-rule, --contracts, --tz, --session or --name")
                return 2
            futures.set_instrument(store, root, changes, reason=f"futures set {root}", **kw)
            out(f"{root}: updated")
        else:  # rm
            futures.remove_instrument(store, root, reason=f"futures rm {root}", **kw)
            out(f"{root}: removed (stored bars and quotes are kept)")
    except DataFeederError as e:
        out(f"error: {e}")
        return 2
    return 0


def _show_schedule(s, out):
    if not s:
        out("schedule: not set (futures schedule set --provider NAME); nothing is collected")
        return
    fetches = "; ".join(f"{f['at']} on {','.join(futures.DAYS[d] for d in f['days'])}" for f in s["fetches"])
    out(f"schedule: provider {s['provider']}, quotes and daily bars fetched at {fetches} ({s['tz']})"
        + ("  [saved in the old window format: now reads as the example times; set it again]" if s.get("migrated") else ""))


# ---- collect, read, status ---------------------------------------------------------------------------------------
def _choose_provider(store, name, out):
    """The one enabled provider to use (stored entry as a one-item list), or None after printing why not."""
    enabled = [p for p in settings.stored_providers(store) if p.get("enabled")]
    if name:
        chosen = [p for p in enabled if p["name"] == name]
        if not chosen:
            out(f"error: provider {name!r} is not enabled; enable it first (providers enable {name})")
            return None
        return chosen
    if len(enabled) == 1:
        return enabled
    if not enabled:
        out("no provider is enabled; see: datafeeder providers list")
    else:
        out("several providers are enabled; choose one with --provider NAME (" + ", ".join(p["name"] for p in enabled) + ")")
    return None


def _seed(args, store, clock, fetcher, out):
    """`lists seed NAME [--provider P] [--days N] [--no-backfill]`: install a shipped example list, then fetch daily bars for
    each active member (new symbol: collect bars; already stored: extend backwards) and report every symbol with no bars."""
    from datafeeder.collector import backfill, collect
    name = args.name.strip().lower()
    if name not in lists.EXAMPLE_LISTS:
        out(f"error: no example list {name!r}; examples: {', '.join(lists.EXAMPLE_LISTS)}")
        return 2
    if args.days is not None and args.days <= 0:
        out("error: --days must be a positive number of days")
        return 2
    chosen = None
    if not args.no_backfill:
        chosen = _choose_provider(store, args.provider, out)
        if chosen is None:
            return 2
    created, added = lists.seed_list(store, name, actor=ACTOR, reason=f"lists seed {name}")
    out(f"list {name}: " + (f"created with {len(added)} symbols ({lists.EXAMPLE_LABEL}; no level, so not collected on a schedule)"
                            if created else "already exists, left as it is (your edits stay)"))
    if args.no_backfill:
        if args.provider:
            out("note: --provider is ignored with --no-backfill (nothing is fetched)")
        return 0
    symbols = [m["symbol"] for m in lists.members(store, name)]
    provider = providers_mod.make_provider(chosen[0]["adapter"])
    provider.name = chosen[0]["name"]
    own = fetcher is None
    if own:
        fetcher = HttpFetcher(settings.stored_domains(store), contact=resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0],
                              min_interval=settings.min_interval(store))
    errors = []
    try:
        new = [s for s in symbols if store.first_bar_ts(s) is None]
        old = [s for s in symbols if s not in new]
        rep = collect(new, store, provider, fetcher, clock, backfill_days=args.days, kinds=("bars",))
        errors += rep.errors
        brep = backfill(old, store, provider, fetcher, clock, days=args.days)
        errors += brep.errors
        bars = rep.new_bars + brep.new_bars
    finally:
        if own:
            fetcher.close()
    missing = [s for s in symbols if store.first_bar_ts(s) is None]
    out(f"{provider.name:12} {len(symbols) - len(missing)} of {len(symbols)} symbols have bars; {bars} new bars")
    if missing:
        out(f"no bars for {len(missing)}: {', '.join(missing)}")
    for err in errors[:30]:
        out(f"{'':12}   {err[:300]}")
    return 1 if (missing or errors) else 0


def _backfill(args, store, clock, fetcher, out):
    """`collect backfill [--days N] [--provider NAME] SYMBOL...`: extend stored history backwards (collector.backfill)."""
    from datafeeder.collector import backfill
    if args.days is not None and args.days <= 0:
        out("error: --days must be a positive number of days")
        return 2
    chosen = _choose_provider(store, args.provider, out)
    if chosen is None:
        return 2
    symbols = _symbols_arg(args.symbols, out, "contract")
    if symbols is None:
        return 2
    provider = providers_mod.make_provider(chosen[0]["adapter"])
    provider.name = chosen[0]["name"]
    own = fetcher is None
    if own:
        fetcher = HttpFetcher(settings.stored_domains(store), contact=resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0],
                              min_interval=settings.min_interval(store))
    try:
        rep = backfill(symbols, store, provider, fetcher, clock, days=args.days)
    finally:
        if own:
            fetcher.close()
    out(f"{provider.name:12} backfill: {rep.new_bars} new bars (older than the stored history); {rep.symbols_ok} symbols ok, {rep.symbols_failed} failed or refused"
        " (stored bars, quotes and events untouched)")
    for err in rep.errors[:20]:
        out(f"{'':12}   {err[:300]}")
    return 1 if rep.symbols_failed else 0


def _collect(args, store, clock, fetcher, out):
    from datafeeder.crawler import Scheduler
    if args.collect_cmd == "backfill":
        return _backfill(args, store, clock, fetcher, out)
    stored = settings.stored_providers(store)
    if not [p for p in stored if p.get("enabled")]:
        out("no provider is enabled; see: datafeeder providers list")
        return 2
    symbols = None
    if args.level:
        if lists.get_level(store, args.level) is None:
            out(f"error: no level {args.level!r}; see: levels list")
            return 2
        if args.symbols:
            out("error: give SYMBOL... or --level, not both")
            return 2
    elif args.symbols:
        symbols = _symbols_arg(args.symbols, out, "contract")
        if symbols is None:
            return 2
    elif not settings.stored_watch(store) and not lists.runnable_levels(store) and futures.plan(store, clock.now()) is None:
        out("no watched symbols; add some with: datafeeder watch add SYMBOL... (or: collect once SYMBOL...)")
        return 2
    if fetcher is None:
        fetcher = HttpFetcher(settings.stored_domains(store),
                              contact=resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0])
    reports = Scheduler(store, fetcher, clock, stored, lambda: settings.stored_watch(store),
                        lambda: lists.runnable_levels(store), lambda now: futures.plan(store, now)).collect_once(symbols, args.level)
    if args.level and not reports:
        out(f"level {args.level!r} does not collect now: " + "; ".join(lists.level_view(store, lists.get_level(store, args.level))["not_collecting_because"]))
        return 2
    if not reports:
        out("nothing to collect: no enabled provider has a watchlist interval (providers enable NAME --interval SECONDS), "
            "no level collects now and no futures schedule is set; or pass SYMBOL... to collect them now")
        return 2
    failed = 0
    for name, rep in reports.items():
        failed += rep.failed or (bool(rep.errors) and rep.symbols_ok == 0)
        out(f"{name:12} {rep.summary()}")
        for err in rep.errors[1:5]:
            out(f"{'':12}   {err[:160]}")
    return 1 if failed == len(reports) else 0         # one failing provider never fails the run; all failing does


def _lookup_verb(args):
    """`lookup list` and `lookup purge SYMBOL...` are verbs only in lowercase as the first word (a ticker is typed in capitals)."""
    return args.words[0] if args.words[0] in ("list", "purge") else None


def _lookup_writes(args) -> bool:
    verb = _lookup_verb(args)
    return (verb is None and not args.dry_run) or (verb == "purge" and args.yes and not args.dry_run)


def _lookup(args, store, clock, fetcher, out):
    """`lookup SYMBOL [--days N] [--provider NAME] [--json]`: ONE retrieval (lookup.py). No list, level, watchlist or schedule is touched."""
    verb = _lookup_verb(args)
    if verb is None and args.dry_run:
        out("error: datafeeder lookup SYMBOL fetches and writes; --dry-run only applies to 'datafeeder lookup purge'")
        return 2
    if verb == "list":
        rows = lookup.list_adhoc(store)
        if getattr(args, "as_json", False):
            import json
            out(json.dumps({"lookups": rows}, sort_keys=True))
            return 0
        for r in rows:
            out(f"{r['symbol']:10} {r['provider']:8} looked up {r['last_lookup_at']} ({r['lookups']}x, {r['requests']} requests)  "
                f"bars {r['bars_first'] or '-'}..{r['bars_last'] or '-'}  last bar {r['last_bar'] or '-'}  not maintained; quote delayed")
        if not rows:
            out("no ad-hoc symbols (fetch one with: datafeeder lookup SYMBOL)")
        return 0
    if verb == "purge":
        return _lookup_purge(args, store, out)
    if len(args.words) != 1:
        out("error: lookup takes ONE symbol (or: lookup list, lookup purge SYMBOL...)")
        return 2
    if args.days is not None and args.days <= 0:
        out("error: --days must be a positive number of days")
        return 2
    name = args.provider or "eodhd"
    adapter = next((p["adapter"] for p in settings.stored_providers(store) if p["name"] == name),
                   name if name in providers_mod.ADAPTERS else None)
    if adapter is None:
        out(f"error: unknown provider {name!r}; known adapters: {', '.join(sorted(providers_mod.ADAPTERS))}")
        return 2
    provider = providers_mod.make_provider(adapter)
    provider.name = name
    own = fetcher is None
    if own:
        fetcher = HttpFetcher(settings.stored_domains(store), contact=resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0],
                              min_interval=settings.min_interval(store))
    try:
        r = lookup.lookup(args.words[0], store, provider, fetcher, clock, days=args.days)
    finally:
        if own:
            fetcher.close()
    if getattr(args, "as_json", False):
        import json
        out(json.dumps(r, sort_keys=True))
        return 1 if r["errors"] or not (r["quote"] or r["bars_count"]) else 0
    out(f"{r['symbol']} via {r['provider']}: one-time lookup (not subscribed, not collected on a schedule, not maintained)")
    if r["quote"]:
        q = r["quote"]
        out(f"  quote: {q['price']:g} at {q['ts']}  DELAYED ({lookup.DELAYED_NOTE})")
    if r["bars_count"]:
        out(f"  bars: {r['bars_count']} stored ({r['bars_new']} new), {r['first_bar']} .. {r['last_bar']}")
    for a in r["adjustments"]:
        out(f"  history re-adjusted: {a}")
    out(f"  requests used: {r['requests']}")
    for text in r["refusals"]:
        out(f"  refused: {text}")
    for text in r["errors"]:
        out(f"  error: {text[:400]}")
    return 1 if r["errors"] or not (r["quote"] or r["bars_count"]) else 0


def _lookup_purge(args, store, out):
    syms = _symbols_arg(args.words[1:], out)
    if not syms:
        if syms is not None:
            out("error: lookup purge needs at least one SYMBOL")
        return 2
    if args.yes and args.dry_run:
        out("error: choose --dry-run or --yes, not both")
        return 2
    res = lookup.purge(store, syms, yes=args.yes, actor=ACTOR, reason=f"lookup purge {' '.join(syms)}")
    for sym, c in res["symbols"].items():
        what = ", ".join(f"{k} {v}" for k, v in c.items())
        out(f"{sym}: {'deleted' if args.yes else 'would delete'} {what}")
    for sym, why in res["refused"].items():
        out(f"{sym}: refused: {why}")
    if res["dry_run"] and res["symbols"]:
        out("dry run: nothing was deleted; add --yes to delete")
    return 1 if res["refused"] else 0


def _unconfirmed_note(row) -> str:
    """What the listing adds to a row the latest collection did not confirm ("" for a confirmed one)."""
    if not row.get("unconfirmed_since"):
        return ""
    return f"  not confirmed since {row['unconfirmed_since'][:10]}" + (f" (now {row['moved_to']})" if row.get("moved_to") else "")


def _next_report_line(n) -> str:
    """The last line of `earnings show`: the next report, never shown as confirmed when it is not."""
    day, moved = n["next_report_date"], n["next_report_moved_to"]
    line = f"next report: {day or 'none stored'}"
    if n["next_report_confirmed"] is False:
        line += " (not confirmed" + (f"; moved to {moved}, not confirmed" if moved else "") + ")"
    elif moved:
        line += f" ({'an earlier' if day else 'a'} report was moved to {moved}, not confirmed)"
    return line


def _earnings_window(args, store, clock):
    """(from, to) of `earnings collect`: --from and --to, or --days-back and --days-ahead (from the market's today); exactly one
    complete pair, no default. ValueError says what is missing."""
    dates = (args.start, args.end)
    days = (args.days_back, args.days_ahead)
    if any(v is not None for v in dates) and any(v is not None for v in days):
        raise ValueError("give --from/--to or --days-back/--days-ahead, not both")
    if all(v is not None for v in dates):
        start, end = earnings.check_day(args.start, "--from"), earnings.check_day(args.end, "--to")
    elif all(v is not None for v in days):
        if min(days) < 0:
            raise ValueError("--days-back and --days-ahead must be 0 or more")
        today = earnings.market_today(store, clock)
        try:
            start, end = (today - timedelta(days=args.days_back)).isoformat(), (today + timedelta(days=args.days_ahead)).isoformat()
        except OverflowError:
            raise ValueError("--days-back/--days-ahead reach past the calendar's range") from None
    else:
        raise ValueError("the window is required (no default): --from D --to D, or --days-back M --days-ahead N")
    if start > end:
        raise ValueError("--from is after --to")
    return start, end


def _earnings(args, store, clock, fetcher, out):
    """`earnings collect|show|calendar`: the earnings calendar (earnings.py). Collect fetches only the window the person gives."""
    if args.earnings_cmd == "show":
        sym = _symbols_arg([args.symbol], out)
        if sym is None:
            return 2
        try:
            start = earnings.check_day(args.start, "--from") if args.start else None
            end = earnings.check_day(args.end, "--to") if args.end else None
            if start and end and start > end:
                raise ValueError("--from is after --to")
        except ValueError as e:
            out(f"error: {e}")
            return 2
        rows = store.read_earnings(sym[0], start, end)
        for r in rows:
            num = lambda v: "-" if v is None else f"{v:g}"      # noqa: E731
            out(f"{r['report_date']}  period {r['period_end'] or '-':10}  {r['timing']:13}  est {num(r['estimate']):>8}  "
                f"act {num(r['actual']):>8}  {r['currency'] or '-':3}  ({r['provider']}, fetched {r['fetched_at']})"
                + _unconfirmed_note(r))
        if not rows:
            out(f"no stored earnings reports for {sym[0]}" + (" in that window" if (start or end) else "")
                + " (fetch with: datafeeder earnings collect SYMBOL --from D --to D)")
        out(_next_report_line(earnings.next_report(store, sym[0], earnings.market_today(store, clock).isoformat())))
        return 0
    if args.earnings_cmd == "calendar":
        try:
            start, end = _earnings_window(args, store, clock)
            if args.limit is not None and args.limit <= 0:
                raise ValueError("--limit must be a positive whole number")
        except ValueError as e:
            out(f"error: {e}")
            return 2
        rows = store.read_earnings_calendar(start, end, args.limit)
        items = [earnings.calendar_item(r) for r in rows]
        if getattr(args, "as_json", False):
            import json
            out(json.dumps({"from": start, "to": end, "providers": store.earnings_calendar_providers(start, end),
                            "count": len(items), "items": items}, sort_keys=True))
            return 0
        for r, stored in zip(items, rows):
            num = lambda v: "-" if v is None else f"{v:g}"      # noqa: E731
            out(f"{r['report_date']}  {r['symbol']:10}  {r['timing']:13}  est {num(r['estimate']):>8}  "
                f"mcap {num(r['market_cap']):>12}  ests {r['num_estimates'] if r['num_estimates'] is not None else '-':>3}  ({r['provider']})"
                + _unconfirmed_note(stored))
        if not items:
            out(f"no stored earnings reports in {start} .. {end}")
        return 0
    try:
        start, end = _earnings_window(args, store, clock)
        all_flag = getattr(args, "all_symbols", False)
        modes = sum([bool(all_flag), bool(args.list), bool(args.symbols)])
        if modes > 1:
            raise ValueError("give SYMBOL..., --list NAME, or --all, not more than one")
        if modes == 0:
            raise ValueError("give SYMBOL..., --list NAME, or --all")
        raw = None if all_flag else (earnings.list_symbols(store, args.list) if args.list else args.symbols)
    except ValueError as e:
        out(f"error: {e}")
        return 2
    symbols = None
    if not all_flag:
        symbols = _symbols_arg(raw, out)
        if symbols is None:
            return 2
        if not symbols:
            out(f"error: the list {args.list} has no active members")
            return 2
    name = args.provider or ("alphavantage" if all_flag else "eodhd")
    adapter = next((p["adapter"] for p in settings.stored_providers(store) if p["name"] == name),
                   name if name in providers_mod.ADAPTERS else None)
    if adapter is None or not getattr(providers_mod.ADAPTERS[adapter], "supports_earnings", False):
        out(f"error: provider {name!r} has no earnings calendar (supported: eodhd, alphavantage, nasdaq)")
        return 2
    if all_flag and not getattr(providers_mod.ADAPTERS[adapter], "supports_calendar_earnings", False):
        out(f"error: provider {name!r} does not support --all calendar collection (use alphavantage or nasdaq)")
        return 2
    provider = providers_mod.make_provider(adapter)
    provider.name = name
    own = fetcher is None
    if own:
        fetcher = HttpFetcher(settings.stored_domains(store), contact=resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[0],
                              min_interval=settings.min_interval(store))
    if getattr(args, "daily", False) and not all_flag:
        out("error: --daily needs --all (the daily batch caches the full-calendar answer)")
        return 2
    try:
        if all_flag:
            if getattr(args, "daily", False):
                r = earnings.collect_calendar_daily(store, provider, fetcher, clock, start, end)
            else:
                r = earnings.collect_calendar(store, provider, fetcher, clock, start, end)
        else:
            r = earnings.collect(symbols, store, provider, fetcher, clock, start, end)
    finally:
        if own:
            fetcher.close()
    if getattr(args, "as_json", False):
        import json
        out(json.dumps(r, sort_keys=True))
        return 1 if r["errors"] else 0
    out(f"{r['provider']:12} earnings reports {r['from']} .. {r['to']}: {r['new']} new, {r['revised']} revised, {r['unchanged']} unchanged, "
        f"{r['moved']} moved, {r['unconfirmed']} no longer confirmed; {r['requests']} requests"
        + (f"; {r['symbols_count']} symbols" if all_flag else "")
        + (f"; cache {r['cache']}" if r.get("cache") else ""))
    if not all_flag and r["symbols_without_rows"]:
        out(f"{'':12} no report in the window for: {', '.join(r['symbols_without_rows'])} (ETFs and indices have none)")
    if r.get("confirmation_skipped"):
        out(f"{'':12} confirmation check skipped: {r['confirmation_skipped']}")
    if r["skipped"]:
        out(f"{'':12} {r['skipped']} entries skipped (unreadable report_date, a code not asked for, or outside the window)")
    for err in r["errors"][:20]:
        out(f"{'':12} error: {err[:300]}")
    return 1 if r["errors"] else 0


def _read_symbol(raw, store, clock, out):
    """The stored symbol to read (a futures alias is resolved now and shown), or None after printing the error."""
    sym = _symbols_arg([raw], out, "read")
    if sym is None:
        return None
    if futures.is_future(sym[0]):
        r = futures.resolve(store, sym[0], clock.now())
        if r["alias"]:
            out(f"{r['alias']} -> {r['symbol']} (front on {r['resolved_on']}, roll {r['roll_days']} days before expiry {r['expiry']})")
        return [r["symbol"]]
    return sym


def _bars(args, store, clock, out):
    sym = _read_symbol(args.symbol, store, clock, out)
    if sym is None:
        return 2
    rows = store.read_bars(sym[0], "1d", args.start, args.end, args.limit)
    for b in rows:
        out(f"{b['ts']} {b['open']:>10.4f} {b['high']:>10.4f} {b['low']:>10.4f} {b['close']:>10.4f} {b['volume']:>14.0f}")
    if not rows:
        out(f"no stored bars for {sym[0]}")
    return 0


def _symbols(store, out):
    rows = store.summary()
    for r in rows:
        out(f"{r['symbol']:8} {r['bars']:>6} bars  {r['first_bar'] or '-':10} .. {r['last_bar'] or '-':10}  quote {r['last_quote'] or '-'}")
    if not rows:
        out("nothing stored yet; see: datafeeder collect once")
    return 0


def _quote(args, store, clock, out):
    sym = _read_symbol(args.symbol, store, clock, out)
    if sym is None:
        return 2
    q = store.last_quote(sym[0])
    if q is None:
        out(f"no stored quote for {sym[0]}")
        return 1
    out(f"{q['symbol']} {q['price']} (bid {q['bid']}, ask {q['ask']}, volume {q['volume']}, prev close {q['prev_close']}) "
        f"at {q['ts']} from {q['source']}")
    return 0


def _status(instance, store, clock, out):
    providers = settings.stored_providers(store)
    enabled = sorted(p["name"] for p in providers if p.get("enabled"))
    watched = settings.stored_watch(store)
    summary = store.summary()
    label = "sqlite (market.db)" if store.kind == "sqlite" else "postgres" + (" + timescaledb" if getattr(store.db, "timescale_installed", lambda: False)() else "")
    out(f"{label}: {sum(r['bars'] for r in summary)} daily bars in {len(summary)} symbols; "
        f"enabled providers: {', '.join(enabled) or 'none'}; watched: {len(watched)}; "
        f"lists: {len(lists.list_lists(store)) - bool(watched)}; levels: {len(lists.list_levels(store))}")
    ph = market.current_phase(store, clock.now())
    out(f"market: {ph.name}" + (f", next change to {ph.next_phase} at {ph.next_change.astimezone(ph.local_now.tzinfo).strftime('%a %H:%M %Z')}" if ph.next_change else "")
        + (" (quotes of levels and the watchlist run only in standard and afterhours; futures follow their own schedule)" if ph.name == market.PAUSED else ""))
    specs = futures.instruments(store)
    if specs or futures.schedule(store):
        st = futures.status(store, clock.now())
        out(f"futures: {', '.join(sorted(specs)) or 'no instruments'}; roll days "
            f"{futures.roll_days(store) if futures.roll_days(store) is not None else 'not set'}; "
            + ("collecting" if st["collecting"] else "idle: " + "; ".join(st["not_collecting_because"])))
    health = {h["source"]: h for h in store.source_health()}
    for name in sorted(set(health) | {p["name"] for p in providers}):
        h = health.get(name)
        state = "-" if h is None else ("ok" if h["ok"] else f"FAILING x{h['consecutive_failures']}")
        out(f"  {name:12} {state:12} {(h or {}).get('at', '')[:19]}  {(h or {}).get('detail') or ''}")
    if resolve_contact(store.get_setting(settings.CONTACT_KEY, ""))[1] == "placeholder":
        out("WARN: no contact set; some data hosts refuse agents without one: datafeeder contact set EMAIL")
    sk = store.sink_status()
    if sk["on"]:
        out(f"event sink: on, {sk['queued']} queued, {sk['dropped_full']} dropped (cap), {sk['rejected']} rejected"
            + (f"; last error: {sk['last_error']}" if sk["last_error"] else ""))
    pid = daemon.read_pid(instance)
    out(f"daemon: running (pid {pid}, port {instance.port})" if pid else "daemon: not running (datafeeder start)")
    return 0


# ---- daemon control -------------------------------------------------------------------------------------------
def _health(port) -> bool:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/health", timeout=2) as r:
            return r.status == 200
    except (urllib.error.URLError, OSError, ValueError):
        return False


def _start(instance, out):
    pid = daemon.read_pid(instance)
    if pid:
        out(f"datafeeder already runs (pid {pid})")
        return 1
    instance.logs_dir.mkdir(parents=True, exist_ok=True)
    argv = [sys.executable, "-m", "datafeeder", "--home", str(instance.home), "--instance", instance.name,
            "--port", str(instance.port), "run"]
    with open(instance.logfile, "ab") as log:
        proc = subprocess.Popen(argv, stdout=log, stderr=log, stdin=subprocess.DEVNULL, start_new_session=True)
    deadline = time.time() + START_WAIT_S
    while time.time() < deadline:
        if proc.poll() is not None:
            out(f"error: datafeeder exited at start (code {proc.returncode}); see {instance.logfile}")
            return 1
        if _health(instance.port):
            out(f"datafeeder up on 127.0.0.1:{instance.port} (pid {proc.pid})")
            return 0
        time.sleep(0.2)
    out(f"error: datafeeder did not answer on port {instance.port} within {START_WAIT_S}s; see {instance.logfile}")
    return 1


def _stop(instance, out):
    pid = daemon.read_pid(instance)
    if pid is None:
        out("datafeeder is not running")
        return 0
    try:
        os.kill(pid, 15)
    except ProcessLookupError:
        pass
    except PermissionError:
        out(f"error: not allowed to stop pid {pid}")
        return 1
    deadline = time.time() + STOP_WAIT_S
    while time.time() < deadline:
        if not daemon.pid_alive(pid):
            daemon._release_pidfile_of(instance, pid)
            out("datafeeder stopped")
            return 0
        time.sleep(0.2)
    out(f"error: pid {pid} did not stop within {STOP_WAIT_S}s")
    return 1


# ---- mcp ------------------------------------------------------------------------------------------------------
def _mcp(args, instance):
    """The agent tool server on stdio. stdout belongs to the protocol, so messages go to stderr."""
    from datafeeder import mcp_server
    token_file = Path(args.token_file).expanduser() if args.token_file else instance.secrets_dir / "mcp.token"
    url = args.api_url or f"http://127.0.0.1:{instance.port}"
    try:
        return mcp_server.run_stdio(url, token_file)
    except ImportError:
        print("error: the mcp package is not installed; run: pip install -e '.[mcp]'", file=sys.stderr)
        return 1
    except SystemExit as e:
        print(f"error: {e}; create one with: datafeeder tokens create mcp --ttl 30d --file {token_file}", file=sys.stderr)
        return 1


# ---- tokens ---------------------------------------------------------------------------------------------------
def _check_token_path(path: Path) -> Path:
    """Refuse a path with `..` or with a symlink in any existing ancestor (judged without following links)."""
    if ".." in path.parts:
        raise ValueError(f"{path} contains '..'; give the real path")
    path = Path(os.path.abspath(path))
    for anc in [path.parent, *path.parent.parents]:
        if os.path.islink(anc):
            raise ValueError(f"{anc} is a symlink; give the real directory")
    return path


def _make_parents(parent: Path):
    """Create the missing ancestors one by one, each 0700 whatever the umask (existing ones are left as they are)."""
    for d in reversed([a for a in [parent, *parent.parents] if not a.exists()]):
        d.mkdir(mode=0o700)
        os.chmod(d, 0o700)


def _token_to_file(file_arg, call, marker):
    """Run `call(deliver)` (a create or a rotate) and write the new secret only to a new file (mode 600, never overwritten, never through a symlink),
    inside the rotation's transaction: a failed write commits nothing. The file is removed only if this call created it
    and the rotation is known not to have committed; if the commit outcome is unknown and the old secret is gone, it is kept."""
    if not file_arg or not file_arg.strip():
        raise ValueError("--file needs a path")
    path = _check_token_path(Path(file_arg).expanduser())
    if os.path.lexists(path):
        raise ValueError(f"{path} already exists; choose a new file")
    created, delivery_failed = [], []
    before = marker()

    def deliver(token):
        try:
            _make_parents(path.parent)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            created.append(True)                  # set only after our own O_EXCL open succeeded
            with os.fdopen(fd, "w") as f:
                f.write(token + "\n")
                f.flush()
                os.fsync(f.fileno())
        except BaseException:
            delivery_failed.append(True)
            raise

    def drop():
        if created:
            try:
                path.unlink()
            except OSError:
                pass

    try:
        call(deliver)
    except BaseException as e:
        if delivery_failed or not created:
            drop()                                # failed before the commit
        else:
            try:
                unchanged = marker() == before
            except BaseException:
                unchanged = False
            if unchanged:
                drop()
            else:
                raise ValueError(f"the commit outcome is unknown ({type(e).__name__}); the file was kept at {path}") from None
        if isinstance(e, OSError):
            raise ValueError(f"cannot write {path}: {e.strerror or e}; nothing was changed") from None
        raise


def _rotate_to_file(auth, selector, grace, file_arg):
    return _token_to_file(file_arg, lambda deliver: auth.rotate(selector, grace, deliver=deliver),
                          lambda: auth.secret_marker(selector))


def _create_to_file(auth, name, scopes, ttl, file_arg):
    active = lambda: any(t.name == name and t.revoked_at is None for t in auth.list())
    return _token_to_file(file_arg, lambda deliver: auth.create(name, scopes, ttl=ttl, deliver=deliver), active)


def _tokens(args, instance, clock, out):
    if args.tokens_cmd == "create" and not (args.ttl or "").strip():
        out("usage error: tokens create needs --ttl (for example --ttl 30d, maximum 90d)")
        return 2
    store = dbconfig.open_store(instance, clock) if dbconfig.resolve(instance).kind == "postgres" else None
    auth = dbconfig.open_auth(instance, store, clock) if store else AuthStore(instance.auth_db, clock)
    try:
        cmd = args.tokens_cmd
        if cmd == "create":
            if args.file is not None:
                _create_to_file(auth, args.name, args.scopes, args.ttl, args.file)
                out(f"token {args.name} written to {Path(args.file).expanduser()} (mode 600); it is not shown")
            else:
                _, token = auth.create(args.name, args.scopes, ttl=args.ttl)
                out(token)
                out("this is the only time the token is shown; give it to the reader as a Bearer token", )
        elif cmd == "list":
            now = clock.now()
            for t in auth.list():
                out(f"{t.name:20} {t.id} {t.status(now):8} scopes={','.join(t.scopes)} expires={t.expires_at:%Y-%m-%d} calls={t.call_count}")
        elif cmd == "revoke":
            out(f"revoked {auth.revoke(args.name)}")
        elif cmd == "rotate":
            grace = parse_ttl(args.grace) if args.grace else timedelta(0)
            if args.file is None:
                _, token = auth.rotate(args.name, grace)
                out(token)
            else:
                _rotate_to_file(auth, args.name, grace, args.file)
                out(str(Path(args.file).expanduser()))
        elif args.json:
            if not args.user:
                raise ValueError("--json needs --user NAME")
            if args.failed or args.limit is not None:
                out("usage error: tokens audit --user/--json cannot be combined with --failed or --limit")
                return 2
            out(json.dumps(auth.user_tokens(args.user)))
        elif args.user:
            raise ValueError("--user is only for --json")
        else:
            for r in auth.audit(failed_only=args.failed, limit=50 if args.limit is None else args.limit):
                out(f"{r.at:%Y-%m-%d %H:%M:%S} {r.event:8} {'ok ' if r.ok else 'DENY'} {r.name or '-':16} {r.detail}")
        return 0
    finally:
        auth.close()
        if store:
            store.close()


# ---- parser ---------------------------------------------------------------------------------------------------
def build_parser():
    p = argparse.ArgumentParser(prog="datafeeder", description="Market-prices feeder: collect, store and serve daily bars and quotes.")
    p.add_argument("--home", help="data directory (default: DATAFEEDER_HOME or ~/.datafeeder)")
    p.add_argument("--instance", help="data set name (default: DATAFEEDER_INSTANCE or 'default')")
    p.add_argument("--port", type=int, help="API port (default: DATAFEEDER_PORT, else 8703; 8803 for instance 'live')")
    fs = p.add_subparsers(dest="cmd")
    fs.add_parser("run", help="run the daemon in the foreground (the default)")
    fs.add_parser("start", help="start the daemon in the background")
    fs.add_parser("stop", help="stop the background daemon")
    s = fs.add_parser("providers", help="list, enable or disable price providers (none is enabled by default)")
    ss = s.add_subparsers(dest="providers_cmd", required=True)
    ss.add_parser("list", help="stored providers and the shipped examples")
    en = ss.add_parser("enable", help="enable (and adopt, for an example) a provider; you give the interval")
    en.add_argument("name")
    en.add_argument("--interval", type=float, help="seconds between collections of the legacy watchlist (optional, no default; "
                    "without it the provider is enabled for levels only)")
    en.add_argument("--backfill-days", type=int, help="how far back the first run reaches (default: all the provider returns)")
    ss.add_parser("disable", help="stop collecting from a provider").add_argument("name")
    d = fs.add_parser("domains", help="the fetcher's domain allow-list")
    ds = d.add_subparsers(dest="domains_cmd", required=True)
    ds.add_parser("list")
    ds.add_parser("allow").add_argument("host")
    ds.add_parser("deny").add_argument("host")
    w = fs.add_parser("watch", help="the symbols to collect")
    ws = w.add_subparsers(dest="watch_cmd", required=True)
    ws.add_parser("list")
    ws.add_parser("add", help="collect these symbols").add_argument("symbols", nargs="+", metavar="SYMBOL")
    ws.add_parser("rm", help="stop collecting these symbols (stored data stays)").add_argument("symbols", nargs="+", metavar="SYMBOL")
    at = fs.add_parser("adjust-tolerance", help="relative close difference that counts as a provider re-adjustment (split)")
    ats = at.add_subparsers(dest="tol_cmd", required=True)
    ats.add_parser("show")
    ats.add_parser("set").add_argument("fraction")
    mi = fs.add_parser("min-interval", help="least seconds between two requests to one host (example seed until you set one)")
    mis = mi.add_subparsers(dest="mi_cmd", required=True)
    mis.add_parser("show")
    mis.add_parser("set").add_argument("seconds")
    qr = fs.add_parser("quotes-retention", help="how long stored quotes are kept (no default: nothing is deleted until you set it)")
    qrs = qr.add_subparsers(dest="qr_cmd", required=True)
    qrs.add_parser("show")
    qrs.add_parser("set").add_argument("days")
    qrs.add_parser("clear", help="keep every quote again")
    qrs.add_parser("prune", help="delete quotes older than the stored retention now")
    ct = fs.add_parser("contact", help="the address sent in the User-Agent")
    cts = ct.add_subparsers(dest="contact_cmd", required=True)
    cts.add_parser("show")
    cts.add_parser("set").add_argument("email")
    c = fs.add_parser("collect", help="fetch every enabled provider now")
    cs = c.add_subparsers(dest="collect_cmd", required=True)
    co = cs.add_parser("once")
    co.add_argument("symbols", nargs="*", metavar="SYMBOL", help="only these symbols (default: the watchlist and the levels)")
    co.add_argument("--level", help="only this level (its lists' symbols, one kind of data)")
    bf = cs.add_parser("backfill", help="extend stored history BACKWARDS (adds only bars older than the earliest stored; revises nothing)")
    bf.add_argument("symbols", nargs="+", metavar="SYMBOL", help="symbols that already have stored bars")
    bf.add_argument("--days", type=int, help="go back at most this many days from today (default: everything the provider returns)")
    bf.add_argument("--provider", help="the enabled provider to fetch from (needed when several are enabled)")
    lk = fs.add_parser("lookup", help="ONE retrieval of a symbol's quote (delayed) and history into the database; no subscription, never "
                                      "scheduled. Also: `lookup list`, `lookup purge SYMBOL... [--yes]`")
    lk.add_argument("words", nargs="+", metavar="SYMBOL", help="the symbol; or `list`; or `purge SYMBOL...` (lowercase verbs)")
    lk.add_argument("--days", type=int, help="history back this many days from today (default: everything the provider returns)")
    lk.add_argument("--provider", help="adapter to use (default: eodhd)")
    lk.add_argument("--yes", action="store_true", help="purge: really delete (without it purge only shows the counts)")
    lk.add_argument("--dry-run", action="store_true", help="purge: show the counts, delete nothing (the default)")
    lk.add_argument("--json", action="store_true", dest="as_json", help="print the lookup result as one JSON object")
    er = fs.add_parser("earnings", help="earnings calendar: next and past report dates per symbol (eodhd, alphavantage, nasdaq; never scheduled)")
    ers = er.add_subparsers(dest="earnings_cmd", required=True)
    ec = ers.add_parser("collect", help="fetch and store the calendar for a window you give (no default window; takes the writer lock)")
    ec.add_argument("symbols", nargs="*", metavar="SYMBOL", help="stocks (or use --list or --all)")
    ec.add_argument("--list", help="the active members of this ticker list")
    ec.add_argument("--all", action="store_true", dest="all_symbols", help="collect the full calendar across all symbols (alphavantage or nasdaq)")
    ec.add_argument("--from", dest="start", help="first report date YYYY-MM-DD (with --to)")
    ec.add_argument("--to", dest="end", help="last report date YYYY-MM-DD (with --from)")
    ec.add_argument("--days-back", type=int, help="from = market today minus M days (with --days-ahead)")
    ec.add_argument("--days-ahead", type=int, help="to = market today plus N days (with --days-back)")
    ec.add_argument("--provider", help="adapter with an earnings calendar (default: eodhd, or alphavantage with --all)")
    ec.add_argument("--daily", action="store_true",
                    help="with --all: the daily batch - cache the day's answer and reuse it (no extra API quota)")
    ec.add_argument("--json", action="store_true", dest="as_json", help="print the collection report as one JSON object")
    esh = ers.add_parser("show", help="stored report dates of one symbol and the next one")
    esh.add_argument("symbol")
    esh.add_argument("--from", dest="start", help="YYYY-MM-DD")
    esh.add_argument("--to", dest="end", help="YYYY-MM-DD")
    ecal = ers.add_parser("calendar", help="stored report dates across all symbols in a date window")
    ecal.add_argument("--from", dest="start", help="first report date YYYY-MM-DD (with --to)")
    ecal.add_argument("--to", dest="end", help="last report date YYYY-MM-DD (with --from)")
    ecal.add_argument("--days-back", type=int, help="from = market today minus M days (with --days-ahead)")
    ecal.add_argument("--days-ahead", type=int, help="to = market today plus N days (with --days-back)")
    ecal.add_argument("--limit", type=int, help="at most N rows")
    ecal.add_argument("--json", action="store_true", dest="as_json", help="print the calendar as one JSON object")
    b = fs.add_parser("bars", help="stored daily bars, oldest first")
    b.add_argument("symbol")
    b.add_argument("--start", help="YYYY-MM-DD")
    b.add_argument("--end", help="YYYY-MM-DD")
    b.add_argument("--limit", type=int, help="the last N bars")
    fs.add_parser("symbols", help="what is stored, per symbol")
    ls = fs.add_parser("lists", help="named ticker lists, each optionally assigned to a level").add_subparsers(dest="lists_cmd", required=True)
    ls.add_parser("list", help="every list")
    ls.add_parser("show", help="one list and its members").add_argument("name")
    lc = ls.add_parser("create", help="create an empty list")
    lc.add_argument("name")
    lc.add_argument("--level", help="assign it to this level now (default: none, so it is not collected)")
    lc.add_argument("--description")
    ls.add_parser("rm", help="remove a list (stored bars and quotes stay)").add_argument("name")
    lr = ls.add_parser("rename", help="rename a list (its history follows)")
    lr.add_argument("name")
    lr.add_argument("new")
    la = ls.add_parser("add", help="add symbols to a list")
    la.add_argument("name")
    la.add_argument("symbols", nargs="+", metavar="SYMBOL")
    lm = ls.add_parser("remove", help="remove symbols from a list (the row is kept with removed_at)")
    lm.add_argument("name")
    lm.add_argument("symbols", nargs="+", metavar="SYMBOL")
    sl = ls.add_parser("set-level", help="assign a list to a level, or 'none'")
    sl.add_argument("name")
    sl.add_argument("level")
    sd = ls.add_parser("seed", help=f"install a shipped example list ({EXAMPLE_LABEL}: etfs_reference), then backfill its bars (takes the writer lock) and report symbols with none")
    sd.add_argument("name")
    sd.add_argument("--provider", help="the enabled provider to fetch from (needed when several are enabled)")
    sd.add_argument("--days", type=int, help="how far back to fetch (default: all the provider returns)")
    sd.add_argument("--no-backfill", action="store_true", help="only install the list; fetch nothing")
    ls.add_parser("adopt-watch", help="move the legacy flat watchlist into a list").add_argument("name")
    lv = fs.add_parser("levels", help="data granularities: provider, kind, refresh interval, symbol cap").add_subparsers(dest="levels_cmd", required=True)
    lv.add_parser("list")
    lv.add_parser("examples", help=f"the shipped levels ({EXAMPLE_LABEL})")
    lv.add_parser("adopt", help="add a shipped example level (no interval)").add_argument("name")
    la = lv.add_parser("add", help="add a level")
    la.add_argument("name")
    la.add_argument("--provider", required=True, help="a provider name from 'providers list'")
    la.add_argument("--kind", required=True, choices=["bars", "quotes"])
    la.add_argument("--timeframe", help="bars only (default 1d)")
    la.add_argument("--interval", help="seconds between collections (default: none, nothing collected until set)")
    la.add_argument("--max-symbols", type=int)
    la.add_argument("--description")
    lset = lv.add_parser("set", help="change a level; --interval none and --max-symbols none clear them")
    lset.add_argument("name")
    lset.add_argument("--provider")
    lset.add_argument("--timeframe")
    lset.add_argument("--interval")
    lset.add_argument("--max-symbols", dest="max_symbols")
    lset.add_argument("--description")
    lv.add_parser("rm", help="remove an unused level").add_argument("name")
    mk = fs.add_parser("market", help="the market clock: session, lead, after-hours cadence, holidays (example seeds until you set them)")
    mks = mk.add_subparsers(dest="market_cmd", required=True)
    mks.add_parser("show", help="the clock, where each value comes from, and the phase now")
    mset = mks.add_parser("set", help="store any of these (validated)")
    mset.add_argument("--tz", help="IANA time zone of the session")
    mset.add_argument("--open", help="session open, local HH:MM")
    mset.add_argument("--close", help="session close, local HH:MM")
    mset.add_argument("--lead-minutes", dest="lead_minutes", type=int, help="minutes before the open at which standard speed resumes")
    mset.add_argument("--afterhours-interval", dest="afterhours_interval", type=int, help="seconds between runs after the close")
    mset.add_argument("--afterhours-end", dest="afterhours_end", help="local HH:MM after which nothing runs until the next lead")
    mh = mks.add_parser("holidays", help="full holidays and early closes").add_subparsers(dest="holidays_cmd", required=True)
    mh.add_parser("list", help="the list in force")
    mh.add_parser("examples", help="the shipped list")
    mha = mh.add_parser("add", help="add or replace a date (the first change copies the shipped examples into your list)")
    mha.add_argument("date", help="YYYY-MM-DD")
    mha.add_argument("--kind", required=True, choices=["closed", "early"])
    mha.add_argument("--close", help="early close time HH:MM (for --kind early)")
    mha.add_argument("--name")
    mh.add_parser("rm", help="remove a date").add_argument("date")
    mh.add_parser("reset", help="drop your list; the shipped examples apply again")
    fu = fs.add_parser("futures", help="equity-index futures: instruments, roll rule, fetch schedule (nothing collected until you set one)")
    fus = fu.add_subparsers(dest="futures_cmd", required=True)
    fus.add_parser("list", help="instruments, collected contracts, roll days, schedule")
    fus.add_parser("examples", help=f"shipped instruments ({EXAMPLE_LABEL})")
    fus.add_parser("adopt", help="add a shipped example instrument").add_argument("root")
    for name, required in (("add", True), ("set", False)):
        fa = fus.add_parser(name, help="add an instrument (every flag but --session/--name required)" if required else "change an instrument")
        fa.add_argument("root")
        fa.add_argument("--months", required=required, help="contract months, for example 3,6,9,12")
        fa.add_argument("--multiplier", type=float, required=required)
        fa.add_argument("--expiry-rule", dest="expiry_rule", required=required, choices=sorted(futures.EXPIRY_RULES))
        fa.add_argument("--contracts", type=int, required=required, help="how many upcoming contracts to collect")
        fa.add_argument("--tz", required=required, help="IANA time zone that decides 'today' for expiry and roll")
        fa.add_argument("--session", help="session text (informational)")
        fa.add_argument("--name", help="display name (informational)")
    fus.add_parser("rm", help="remove an instrument (stored data stays)").add_argument("root")
    fus.add_parser("resolve", help="show what a futures symbol resolves to today").add_argument("symbol")
    rd = fus.add_parser("roll-days", help="front rolls to the next contract this many days before expiry (no default)").add_subparsers(dest="roll_cmd", required=True)
    rd.add_parser("show")
    rd.add_parser("set").add_argument("days", type=int)
    sc = fus.add_parser("schedule", help="when futures are fetched: a few local times per day, no overnight polling").add_subparsers(dest="schedule_cmd", required=True)
    sc.add_parser("show")
    sc.add_parser("clear", help="stop collecting futures")
    ss_ = sc.add_parser("set", help="provider required; times default to the example seed (18:15 Sun-Thu and 08:00 Mon-Fri, New York)")
    ss_.add_argument("--provider", required=True, help="a stored, enabled provider whose adapter serves futures")
    ss_.add_argument("--at", action="append", help="a fetch time HH:MM local to --tz, optionally with weekdays: 18:15=sun,mon,tue,wed,thu (repeat the flag; bare HH:MM = every day)")
    ss_.add_argument("--tz", help=f"IANA time zone of the --at times (default {futures.EXAMPLE_TZ}, {EXAMPLE_LABEL})")
    sk = fs.add_parser("sink", help="generic event sink: post facts to one loopback URL (default off)")
    sks = sk.add_subparsers(dest="sink_cmd", required=True)
    ssk = sks.add_parser("set", help="turn the sink on (loopback http URL and a mode-600 token file)")
    ssk.add_argument("--url", required=True)
    ssk.add_argument("--token-file", required=True, dest="token_file")
    sks.add_parser("off", help="turn the sink off").add_argument("--discard", action="store_true", help="also drop the queued facts")
    sks.add_parser("status", help="settings, outbox depth and counters (no secrets)")
    sks.add_parser("test", help="one health request to the receiver; sends no event")
    fs.add_parser("quote", help="the last stored quote").add_argument("symbol")
    fs.add_parser("status", help="bar counts, provider health, daemon state")
    m = fs.add_parser("mcp", help="MCP tool server on stdio for agents (read-only, needs the [mcp] extra)")
    m.add_argument("--token-file", default=None, help="file holding one API token (default: <home>/secrets/mcp.token)")
    m.add_argument("--api-url", default=None, help="REST base URL (default: http://127.0.0.1:<instance port>)")
    db = fs.add_parser("db", help="storage backend: PostgreSQL (default) or SQLite; status, switch, copy").add_subparsers(dest="db_cmd", required=True)
    db.add_parser("status", help="the active backend and where the choice comes from (never the password)")
    du = db.add_parser("use", help="switch backend; takes effect on the next daemon/API/MCP start")
    du.add_argument("backend", choices=list(dbconfig.KINDS))
    dsn = du.add_mutually_exclusive_group()
    dsn.add_argument("--dsn-stdin", action="store_true", help="postgres: read the connection string from stdin and keep it in <home>/secrets (mode 600)")
    dsn.add_argument("--dsn-file", help="postgres: copy the connection string from this file into <home>/secrets (mode 600)")
    du.add_argument("--no-check", action="store_true", help="do not test the connection first")
    dt = db.add_parser("test", help="connect to PostgreSQL and report; stores nothing")
    dt.add_argument("--dsn-stdin", action="store_true", help="test the connection string on stdin instead of the configured one")
    dp = db.add_parser("prepare", help="optional PostgreSQL setup, only what you ask for and the server permits")
    dp.add_argument("--dsn-stdin", action="store_true")
    dp.add_argument("--create-database", action="store_true", help="create the database named in the connection string if it is missing")
    dp.add_argument("--timescaledb", action="store_true", help="CREATE EXTENSION timescaledb if the server has it")
    dm = db.add_parser("migrate", help="verified copy of all data to the other backend; the source stays untouched")
    dm.add_argument("--from", dest="src", required=True, choices=list(dbconfig.KINDS))
    dm.add_argument("--to", dest="dst", required=True, choices=list(dbconfig.KINDS))
    dm.add_argument("--replace-target", action="store_true", help="the target may hold rows: empty its tables first")
    t = fs.add_parser("tokens", help="API tokens for the readers of the REST API")
    ts = t.add_subparsers(dest="tokens_cmd", required=True)
    tc = ts.add_parser("create", help="create a token (shown once)")
    tc.add_argument("name")
    tc.add_argument("--scopes", default="read", help="comma list; the only scope is read")
    tc.add_argument("--ttl", help="required, for example 30d (maximum 90d)")
    tc.add_argument("--file", help="write the token to this new file (mode 600) instead of printing it")
    ts.add_parser("list")
    ts.add_parser("revoke").add_argument("name")
    tr = ts.add_parser("rotate", help="new secret for an existing token")
    tr.add_argument("name")
    tr.add_argument("--grace", help="keep the old secret valid for this long, for example 1h (maximum 1d)")
    tr.add_argument("--file", help="write the new secret to this new file (mode 600) instead of printing it; prints the path")
    ta = ts.add_parser("audit", help="the token audit log")
    ta.add_argument("--failed", action="store_true")
    ta.add_argument("--user", help="with --json: this user's tokens (NAME or NAME.service)")
    ta.add_argument("--json", action="store_true", help="print the user's tokens as a JSON list (never a secret or hash)")
    ta.add_argument("--limit", type=int, help="newest N rows (default 50)")
    return p


def _print(text=""):
    print(text, flush=True)


def main(argv=None, out=_print, *, clock=None, fetcher=None) -> int:
    """Entry point. A reader that closes the pipe early (`datafeeder bars X | head`) is not an error: no traceback, exit 0."""
    try:
        return _main(argv, out, clock=clock, fetcher=fetcher)
    except BrokenPipeError:
        if out is _print:       # the real stdout: Python would otherwise raise again while flushing it at exit
            try:
                os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
            except (OSError, ValueError, AttributeError):
                pass
        return 0


def _main(argv, out, *, clock=None, fetcher=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        instance = config.get_instance(args.instance, args.home, args.port)
    except ConfigError as e:
        out(f"error: {e}")
        return 1
    providers_mod.set_secrets_dir(instance.secrets_dir)      # the Tiingo token is read from this home's secrets/
    if args.cmd in (None, "run"):
        return daemon.run_with_pidfile(instance, out)
    return run(args, instance, out=out, clock=clock, fetcher=fetcher)
