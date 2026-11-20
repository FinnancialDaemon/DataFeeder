"""Ticker lists and levels: the user's collection plan, stored in `market.db` and changed only at the CLI.

A **level** is a data granularity: a provider, a kind (`bars` or `quotes`), a bar timeframe (bars only), a refresh
interval and an optional cap on symbols. A **list** is a named set of symbols (`favorites`, `semis`, ...) assigned to at
most one level (or none). One ticker may be in several lists.

Dedupe rule: per level, the symbols collected are the UNION of the active members of every list assigned to that level,
each fetched once per cycle, however many lists hold it. A symbol whose lists sit on different levels is collected at each
of those levels: that is a different data kind or rate (for example daily bars at `scan`, delayed quotes at `hot`), not a
duplicate. Removing a member keeps its history row (`removed_at`); removing a list or a member never deletes stored bars
or quotes.

Mechanism vs politics: which levels exist, their providers, intervals and caps, and what is in each list are the user's
choices. `EXAMPLE_LEVELS` is a shipped list, "example, not a recommendation": it has no interval, so adopting one collects
nothing until the user sets an interval. A level collects only when it has its own interval, its provider is stored and enabled
(`providers enable NAME`, with or without the provider's own legacy `--interval`) and it has symbols.

The legacy flat `watchlist` setting (`datafeeder watch ...`) stays as it was and is shown here as the reserved list
`default` (read-only in this module; `adopt_watch` moves it into a real list).

Legacy/level de-duplication: the legacy watchlist is collected per provider on that provider's own interval (only when it
was given one), as daily bars and quotes. A legacy symbol that is also an active member of a list on a COLLECTING level of
the same provider is skipped by the legacy run for the kind that level collects (a `bars` level with timeframe `1d` covers
legacy bars; a `quotes` level covers legacy quotes), so nothing is fetched twice. The other kind is still collected by the
legacy path. See `legacy_skips`.
"""
import re

from datafeeder import providers as providers_mod
from datafeeder import settings
from datafeeder.errors import DataFeederError
from datafeeder.fetch import check_symbol
from datafeeder.store import fmt_time

NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,31}\Z")
KINDS = ("bars", "quotes")
LEGACY = "default"        # reserved name of the legacy flat watchlist
EXAMPLE_LABEL = providers_mod.EXAMPLE_LABEL
# Shipped examples (example, not a recommendation): no interval, so nothing is collected until the user sets one.
EXAMPLE_LEVELS = (
    {"name": "scan", "provider": "cboe", "kind": "bars", "timeframe": "1d", "max_symbols": None,
     "description": "wide universe, daily bars"},
    {"name": "frequent", "provider": "cboe", "kind": "quotes", "timeframe": None, "max_symbols": None,
     "description": "a shorter list, delayed quotes polled more often"},
    {"name": "hot", "provider": "cboe", "kind": "quotes", "timeframe": None, "max_symbols": 100,
     "description": "up to about 100 symbols, the fastest refresh the source allows (a later provider may be TWS/IBKR)"},
)
# Shipped example lists (example, not a recommendation): installed only by `lists seed NAME`, stored like any list (editable),
# with no level, so nothing is collected on a schedule until the user assigns one.
EXAMPLE_LISTS = {
    "etfs_reference": {
        "description": f"{EXAMPLE_LABEL}: reference ETFs (sectors, broad, industry, rates, commodities, international)",
        "symbols": tuple(("XLB XLC XLE XLF XLI XLK XLP XLRE XLU XLV XLY SPY QQQ IWM DIA RSP SOXX SMH XSD XOP XBI XRT KRE XHB XME "
                          "TLT IEF HYG LQD GLD USO DBC EFA EEM").split()),
    },
}


class ListsError(DataFeederError):
    """A refused change to lists or levels; the message says why."""


def _name(value: str, what: str) -> str:
    name = (value or "").strip().lower()
    if not NAME_RE.match(name):
        raise ListsError(f"{what} name must be 1-32 characters: a letter, then lowercase letters, digits, '-' or '_'")
    return name


def _now(store) -> str:
    return fmt_time(store.clock.now())


def _audit(store, actor, reason, subject, old, new) -> None:
    if not actor or not reason:
        raise ValueError("a change needs an actor and a reason")
    store.db.execute("INSERT INTO lists_history (at, actor, reason, subject, old_value, new_value) VALUES (?,?,?,?,?,?)",
                     (_now(store), actor, reason, subject, old, new))


def history(store, limit: int = 100) -> list[dict]:
    with store._lock:
        return [dict(r) for r in store.db.execute("SELECT * FROM lists_history ORDER BY id DESC LIMIT ?", (int(limit),))]


# ---- providers ------------------------------------------------------------------------------------------------------
def provider_adapter(store, name: str) -> str | None:
    """Adapter of a stored provider, or of a shipped example of that name (not yet adopted), else None."""
    for p in settings.stored_providers(store):
        if p["name"] == name:
            return p["adapter"]
    for e in providers_mod.EXAMPLE_PROVIDERS:
        if e["name"] == name:
            return e["adapter"]
    return None


# ---- levels ---------------------------------------------------------------------------------------------------------
def _positive(value, what):
    """None, or a finite positive number within the mechanism bounds (settings.MAX_INTERVAL_S for an interval, MAX_COUNT otherwise)."""
    import math
    if value is None:
        return None
    bound = settings.MAX_INTERVAL_S if what == "interval" else settings.MAX_COUNT
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0 or value > bound:
        raise ListsError(f"{what} must be a finite positive number, at most {int(bound)}")
    return value


def get_level(store, name: str) -> dict | None:
    with store._lock:
        r = store.db.execute("SELECT * FROM levels WHERE name=?", (name,)).fetchone()
    return dict(r) if r else None


def list_levels(store) -> list[dict]:
    with store._lock:
        return [dict(r) for r in store.db.execute("SELECT * FROM levels ORDER BY name")]


def _check_level(store, provider, kind, timeframe):
    adapter = provider_adapter(store, provider)
    if adapter is None:
        raise ListsError(f"unknown provider {provider!r}; see: providers list")
    if kind not in KINDS:
        raise ListsError(f"kind must be one of {', '.join(KINDS)}")
    cls = providers_mod.ADAPTERS.get(adapter)
    if cls is None:
        raise ListsError(f"provider {provider!r} has an unknown adapter {adapter!r}")
    if kind == "bars":
        if timeframe not in cls.timeframes:
            raise ListsError(f"{provider} gives bars in {', '.join(cls.timeframes)}, not {timeframe!r}")
    elif timeframe is not None:
        raise ListsError("a quotes level has no timeframe")


def add_level(store, name, provider, kind, timeframe=None, interval_s=None, max_symbols=None, description="", *,
              actor, reason) -> dict:
    name = _name(name, "level")
    if kind == "bars" and timeframe is None:
        timeframe = "1d"
    _check_level(store, provider, kind, timeframe)
    interval_s, max_symbols = _positive(interval_s, "interval"), _positive(max_symbols, "max symbols")
    with store._lock, store.db:
        if get_level(store, name):
            raise ListsError(f"level {name!r} already exists")
        store.db.execute("INSERT INTO levels (name, provider, kind, timeframe, interval_s, max_symbols, description, created_at)"
                         " VALUES (?,?,?,?,?,?,?,?)",
                         (name, provider, kind, timeframe, interval_s, None if max_symbols is None else int(max_symbols),
                          description, _now(store)))
        _audit(store, actor, reason, f"level:{name}", None, repr(get_level(store, name)))
    return get_level(store, name)


def set_level(store, name, *, actor, reason, **changes) -> dict:
    """Change `provider`, `timeframe`, `interval_s`, `max_symbols` or `description` (None clears interval and cap). The
    kind cannot change (remove and add the level). A cap below the symbols already collected is refused."""
    level = get_level(store, name)
    if level is None:
        raise ListsError(f"no level {name!r}")
    new = {**level, **changes}
    unknown = set(changes) - {"provider", "timeframe", "interval_s", "max_symbols", "description"}
    if unknown:
        raise ListsError(f"cannot change: {', '.join(sorted(unknown))}")
    _check_level(store, new["provider"], new["kind"], new["timeframe"])
    new["interval_s"], new["max_symbols"] = _positive(new["interval_s"], "interval"), _positive(new["max_symbols"], "max symbols")
    with store._lock, store.db:
        have = len(effective_symbols(store, name))
        if new["max_symbols"] is not None and have > new["max_symbols"]:
            raise ListsError(f"level {name!r} already collects {have} symbols, over the cap of {int(new['max_symbols'])}; "
                             "remove symbols first")
        store.db.execute("UPDATE levels SET provider=?, timeframe=?, interval_s=?, max_symbols=?, description=? WHERE name=?",
                         (new["provider"], new["timeframe"], new["interval_s"],
                          None if new["max_symbols"] is None else int(new["max_symbols"]), new["description"], name))
        _audit(store, actor, reason, f"level:{name}", repr(level), repr(get_level(store, name)))
    return get_level(store, name)


def remove_level(store, name, *, actor, reason) -> None:
    """Refused while a list is assigned to it (unassign with set-level none). Stored data is untouched."""
    level = get_level(store, name)
    if level is None:
        raise ListsError(f"no level {name!r}")
    with store._lock, store.db:
        used = [r["name"] for r in store.db.execute("SELECT name FROM lists WHERE level=? ORDER BY name", (name,))]
        if used:
            raise ListsError(f"level {name!r} is assigned to list(s): {', '.join(used)}; run: lists set-level LIST none")
        store.db.execute("DELETE FROM levels WHERE name=?", (name,))
        _audit(store, actor, reason, f"level:{name}", repr(level), None)


def adopt_example_level(store, name, *, actor, reason) -> dict:
    example = next((e for e in EXAMPLE_LEVELS if e["name"] == name), None)
    if example is None:
        raise ListsError(f"no example level {name!r}; examples: {', '.join(e['name'] for e in EXAMPLE_LEVELS)}")
    return add_level(store, example["name"], example["provider"], example["kind"], example["timeframe"], None,
                     example["max_symbols"], example["description"], actor=actor, reason=reason)


# ---- lists ----------------------------------------------------------------------------------------------------------
def _legacy_row(store) -> dict | None:
    watch = settings.stored_watch(store)
    if not watch:
        return None
    return {"name": LEGACY, "level": None, "description": "the flat watchlist (datafeeder watch ...), collected on each "
            "enabled provider's own interval", "created_at": None, "legacy": True}


def get_list(store, name: str) -> dict | None:
    if name == LEGACY:
        return _legacy_row(store)
    with store._lock:
        r = store.db.execute("SELECT * FROM lists WHERE name=?", (name,)).fetchone()
    return {**dict(r), "legacy": False} if r else None


def list_lists(store) -> list[dict]:
    with store._lock:
        rows = [{**dict(r), "legacy": False} for r in store.db.execute("SELECT * FROM lists ORDER BY name")]
    legacy = _legacy_row(store)
    return sorted(rows + ([legacy] if legacy else []), key=lambda r: r["name"])


def members(store, name: str, history: bool = False) -> list[dict]:
    """Active members (symbol, added_at), sorted; with `history` also removed ones (removed_at set)."""
    if name == LEGACY:
        return [{"symbol": s, "added_at": None, "removed_at": None} for s in settings.stored_watch(store)]
    sql = "SELECT symbol, added_at, removed_at FROM list_members WHERE list=?" + ("" if history else " AND removed_at IS NULL")
    with store._lock:
        return [dict(r) for r in store.db.execute(sql + " ORDER BY symbol, id", (name,))]


def _require_list(store, name):
    if name == LEGACY:
        raise ListsError("'default' is the legacy flat watchlist: change it with 'watch add|rm', or move it with "
                         "'lists adopt-watch NAME'")
    if get_list(store, name) is None:
        raise ListsError(f"no list {name!r}")


def create_list(store, name, level=None, description="", *, actor, reason) -> dict:
    name = _name(name, "list")
    if name == LEGACY:
        raise ListsError("'default' is reserved for the legacy watchlist")
    if level is not None and get_level(store, level) is None:
        raise ListsError(f"no level {level!r}; see: levels list")
    with store._lock, store.db:
        if get_list(store, name):
            raise ListsError(f"list {name!r} already exists")
        store.db.execute("INSERT INTO lists (name, level, description, created_at) VALUES (?,?,?,?)",
                         (name, level, description, _now(store)))
        _audit(store, actor, reason, f"list:{name}", None, f"level={level}")
    return get_list(store, name)


def remove_list(store, name, *, actor, reason) -> None:
    """Deletes the list; its members are soft-removed (rows kept with removed_at) and stored bars and quotes stay. The
    audit row keeps the last members."""
    _require_list(store, name)
    with store._lock, store.db:
        last = [m["symbol"] for m in members(store, name)]
        store.db.execute("UPDATE list_members SET removed_at=? WHERE list=? AND removed_at IS NULL", (_now(store), name))
        store.db.execute("DELETE FROM lists WHERE name=?", (name,))
        _audit(store, actor, reason, f"list:{name}", ",".join(last), None)


def rename_list(store, old, new, *, actor, reason) -> None:
    _require_list(store, old)
    new = _name(new, "list")
    if new == LEGACY:
        raise ListsError("'default' is reserved for the legacy watchlist")
    with store._lock, store.db:
        if get_list(store, new):
            raise ListsError(f"list {new!r} already exists")
        store.db.execute("UPDATE lists SET name=? WHERE name=?", (new, old))
        store.db.execute("UPDATE list_members SET list=? WHERE list=?", (new, old))   # history follows the new name
        _audit(store, actor, reason, f"list:{old}", old, new)


def set_list_level(store, name, level, *, actor, reason) -> None:
    _require_list(store, name)
    if level is not None and get_level(store, level) is None:
        raise ListsError(f"no level {level!r}; see: levels list")
    with store._lock, store.db:
        old = get_list(store, name)["level"]
        if level is not None:
            _check_cap(store, level, {m["symbol"] for m in members(store, name)})
        store.db.execute("UPDATE lists SET level=? WHERE name=?", (level, name))
        _audit(store, actor, reason, f"list:{name}", f"level={old}", f"level={level}")


def _check_cap(store, level, extra):
    cap = get_level(store, level)["max_symbols"]
    if cap is None:
        return
    union = set(effective_symbols(store, level)) | set(extra)
    if len(union) > cap:
        raise ListsError(f"level {level!r} allows {int(cap)} symbols; this would make {len(union)} "
                         "(symbols already in another list of that level count once). Nothing was changed")


def seed_list(store, name, *, actor, reason) -> tuple[bool, list[str]]:
    """Install a shipped example list. Idempotent: if the list exists it is left exactly as the user has it (members
    removed or added by the user stay). Returns (created, symbols added)."""
    example = EXAMPLE_LISTS.get(name)
    if example is None:
        raise ListsError(f"no example list {name!r}; examples: {', '.join(EXAMPLE_LISTS)}")
    if get_list(store, name):
        return False, []
    create_list(store, name, None, example["description"], actor=actor, reason=reason)
    return True, add_members(store, name, example["symbols"], actor=actor, reason=reason)


def add_members(store, name, symbols, *, actor, reason) -> list[str]:
    """Add symbols (validated); returns the ones that were new to the list. The level cap is checked for the whole
    batch first, so a refused add changes nothing."""
    _require_list(store, name)
    syms = list(dict.fromkeys(check_symbol(s) for s in symbols))
    with store._lock, store.db:
        have = {m["symbol"] for m in members(store, name)}
        new = [s for s in syms if s not in have]
        level = get_list(store, name)["level"]
        if level and new:
            _check_cap(store, level, new)
        stamp = _now(store)
        for s in new:
            store.db.execute("INSERT INTO list_members (list, symbol, added_at) VALUES (?,?,?)", (name, s, stamp))
        if new:
            _audit(store, actor, reason, f"list:{name}", None, "add " + " ".join(new))
    return new


def remove_members(store, name, symbols, *, actor, reason) -> list[str]:
    """Soft-remove: sets removed_at and keeps the row. Symbols that are not members are an error (nothing is changed)."""
    _require_list(store, name)
    syms = list(dict.fromkeys(check_symbol(s) for s in symbols))
    with store._lock, store.db:
        have = {m["symbol"] for m in members(store, name)}
        missing = [s for s in syms if s not in have]
        if missing:
            raise ListsError(f"{', '.join(missing)}: not in list {name!r}")
        stamp = _now(store)
        for s in syms:
            store.db.execute("UPDATE list_members SET removed_at=? WHERE list=? AND symbol=? AND removed_at IS NULL",
                             (stamp, name, s))
        _audit(store, actor, reason, f"list:{name}", "remove " + " ".join(syms), None)
    return syms


def adopt_watch(store, name, *, actor, reason) -> list[str]:
    """Move the legacy flat watchlist into list `name` (created when absent) and empty the legacy list, so the symbols are
    collected through the list's level instead of the provider intervals. Returns the moved symbols."""
    watch = settings.stored_watch(store)
    if not watch:
        raise ListsError("the legacy watchlist is empty")
    name = _name(name, "list")
    if name == LEGACY:
        raise ListsError("choose a real list name")
    if get_list(store, name) is None:
        create_list(store, name, None, "moved from the legacy watchlist", actor=actor, reason=reason)
    add_members(store, name, watch, actor=actor, reason=reason)
    store.set_setting(settings.WATCH_KEY, [], actor=actor, reason=f"lists adopt-watch {name}")
    return watch


# ---- what is collected ----------------------------------------------------------------------------------------------
def effective_symbols(store, level: str) -> list[str]:
    """The union of the active members of every list assigned to `level`, sorted, each symbol once."""
    with store._lock:
        return [r["symbol"] for r in store.db.execute(
            "SELECT DISTINCT m.symbol FROM list_members m JOIN lists l ON l.name=m.list"
            " WHERE l.level=? AND m.removed_at IS NULL ORDER BY m.symbol", (level,))]


def level_view(store, level: dict) -> dict:
    """A level with its lists, effective symbols and whether (and why not) it collects now."""
    with store._lock:
        names = [r["name"] for r in store.db.execute("SELECT name FROM lists WHERE level=? ORDER BY name", (level["name"],))]
    symbols = effective_symbols(store, level["name"])
    stored = {p["name"]: p for p in settings.stored_providers(store)}
    why = []
    if not level["interval_s"]:
        why.append(f"no level interval set (levels set {level['name']} --interval SECONDS)")
    if level["provider"] not in stored:
        why.append(f"provider {level['provider']!r} is not stored (providers enable ...)")
    elif not stored[level["provider"]].get("enabled"):
        why.append(f"provider {level['provider']!r} is not enabled")
    if not symbols:
        why.append("no symbols")
    adapter = provider_adapter(store, level["provider"])
    return {**level, "lists": names, "symbols": symbols, "symbol_count": len(symbols), "collecting": not why,
            "not_collecting_because": why, "quality": providers_mod.quality_of(adapter) if adapter else "n/a"}


def runnable_levels(store) -> list[dict]:
    """What the scheduler runs: levels that collect now, with the adapter and backfill window of their provider."""
    stored = {p["name"]: p for p in settings.stored_providers(store)}
    plans = []
    for level in list_levels(store):
        view = level_view(store, level)
        if view["collecting"]:
            p = stored[level["provider"]]
            plans.append({"name": level["name"], "provider": level["provider"], "adapter": p["adapter"],
                          "kind": level["kind"], "timeframe": level["timeframe"] or "1d", "interval_s": float(level["interval_s"]),
                          "symbols": view["symbols"], "backfill_days": int(p["backfill_days"]) if p.get("backfill_days") else None})
    return plans


def legacy_skips(plans: list[dict], provider: str) -> dict[str, set[str]]:
    """What the legacy run of `provider` must not fetch because a collecting level already does: {"bars": symbols,
    "quote": symbols}. `plans` is `runnable_levels` output (collecting levels only). Only the same provider counts (another
    provider's data is a different source, not a duplicate) and legacy bars are daily, so only a `1d` bars level covers them."""
    skip = {"bars": set(), "quote": set()}
    for plan in plans:
        if plan["provider"] != provider:
            continue
        if plan["kind"] == "bars" and plan["timeframe"] == "1d":
            skip["bars"] |= set(plan["symbols"])
        elif plan["kind"] == "quotes":
            skip["quote"] |= set(plan["symbols"])
    return skip


def overlap_warnings(store) -> list[str]:
    """WARNINGS (never refusals): two collecting levels with the same provider and kind (and timeframe, for bars) that share
    symbols fetch those symbols twice per their cycles. Sharing is allowed (for example `frequent` and `hot` on Cboe
    quotes); this only says so."""
    plans = runnable_levels(store)
    out = []
    for i, a in enumerate(plans):
        for b in plans[i + 1:]:
            if (a["provider"], a["kind"], a["timeframe"] if a["kind"] == "bars" else None) != \
               (b["provider"], b["kind"], b["timeframe"] if b["kind"] == "bars" else None):
                continue
            both = sorted(set(a["symbols"]) & set(b["symbols"]))
            if both:
                shown = ", ".join(both[:5]) + (f" and {len(both) - 5} more" if len(both) > 5 else "")
                out.append(f"levels {a['name']!r} and {b['name']!r} both collect {a['kind']} from {a['provider']} for "
                           f"{len(both)} shared symbol(s) ({shown}): that data is fetched twice")
    return out
