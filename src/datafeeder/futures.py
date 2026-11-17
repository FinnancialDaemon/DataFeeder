"""Equity-index futures as an instrument type: symbols, contract specs, the `front` alias, and the overnight schedule.

Symbols (stock symbols are unchanged and still checked by `fetch.check_symbol`):
  * `ES:FUT:2026-12`  a raw contract (root, `FUT`, expiry year-month). Only raw contracts are ever stored, in the same
    `bars` and `quotes` tables as stocks.
  * `ES:FUT:front`    an alias resolved ON READ to the raw contract that is the front one today. It is never stored, never
    collected, and it is NOT a continuous or back-adjusted series: it is the current front contract's own bars.

Mechanism vs politics: which instruments exist (root, month cycle, multiplier, expiry rule, how many contracts to collect, time
zone, session text), the roll rule (`roll_days`: roll N days before expiry) and the fetch schedule (provider, zone and the
local times of day, each with its weekdays; each fetch takes quotes and daily bars) are the user's choices, stored in `market.db` settings and changed only at
the CLI. Nothing here is enabled by default: roll days and the schedule have NO default (front is an error until roll days
are set; nothing is collected until a schedule is set). `EXAMPLE_INSTRUMENTS` is a shipped list, "example, not a
recommendation"; the contract specs in it are an editable starting point, not policy. `EXPIRY_RULES` is mechanism: the rule a
spec names must exist here.

Raw data only: quotes and daily bars as the provider gave them. No change, gap or indicator fields (the analyst computes them).
Quality is stated honestly by the provider (`unofficial` or `delayed`); it is never real time or execution grade.
"""
import re
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from datafeeder import providers as providers_mod
from datafeeder import settings
from datafeeder.errors import DataFeederError, FeedError
from datafeeder.fetch import check_symbol

INSTRUMENTS_KEY, ROLL_DAYS_KEY, SCHEDULE_KEY = "futures.instruments", "futures.roll_days", "futures.schedule"
ROOT_RE = re.compile(r"^[A-Z][A-Z0-9]{0,5}\Z")
SYMBOL_RE = re.compile(r"^([A-Za-z][A-Za-z0-9]{0,5}):FUT:(?:(\d{4})-(\d{2})|(front))\Z", re.IGNORECASE)
FRONT = "front"
MONTH_CODES = "FGHJKMNQUVXZ"        # CME month letters, January to December (for adapters that need a vendor code)
MAX_ROLL_DAYS = 90
MAX_CONTRACTS = 12
DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)\Z")
EXAMPLE_LABEL = "example, not a recommendation"
# Example seed for `futures schedule set` when no --at is given (example, not a recommendation): twice per night, New York time,
# shortly after the Globex evening open (Sun-Thu) and before the US stock open (Mon-Fri). Editable; stored with the schedule.
EXAMPLE_TZ = "America/New_York"
EXAMPLE_FETCHES = ({"at": "18:15", "days": [0, 1, 2, 3, 6]}, {"at": "08:00", "days": [0, 1, 2, 3, 4]})
MAX_FETCHES = 12


class FuturesError(DataFeederError):
    """A refused change, or a read that cannot be answered; `code` is the stable key the API reports."""
    code = "invalid_field"


class FrontUnresolved(FuturesError):
    code = "front_unresolved"


class UnknownInstrument(FuturesError):
    code = "not_found"


# ---- symbols ----------------------------------------------------------------------------------------------------------
def parse(symbol: str) -> dict | None:
    """{"root", "year", "month", "alias"} for a futures symbol (case-insensitive), else None. For the alias year and month are None."""
    m = SYMBOL_RE.match((symbol or "").strip())
    if not m:
        return None
    root, year, month, alias = m.group(1).upper(), m.group(2), m.group(3), m.group(4)
    if alias:
        return {"root": root, "year": None, "month": None, "alias": True}
    if not 1 <= int(month) <= 12 or int(year) < 1900:
        return None
    return {"root": root, "year": int(year), "month": int(month), "alias": False}


def normalize(symbol: str) -> str | None:
    """The canonical text of a futures symbol (`ES:FUT:2026-12`, `ES:FUT:front`), else None."""
    p = parse(symbol)
    if p is None:
        return None
    return f"{p['root']}:FUT:" + (FRONT if p["alias"] else f"{p['year']:04d}-{p['month']:02d}")


def is_future(symbol: str) -> bool:
    return parse(symbol) is not None


def contract_symbol(root: str, year: int, month: int) -> str:
    return f"{root}:FUT:{year:04d}-{month:02d}"


def month_code(month: int) -> str:
    return MONTH_CODES[month - 1]


def check_collectable(raw: str) -> str:
    """For the collector: a stock symbol (as before) or a raw contract. The alias is read-only, so it is refused here."""
    p = parse(raw)
    if p is None:
        return check_symbol(raw)
    if p["alias"]:
        raise FeedError(f"{raw.strip()!r}: front is an alias resolved on read, never collected; name a contract such as {p['root']}:FUT:2026-12")
    return normalize(raw)


# ---- contract specs ---------------------------------------------------------------------------------------------------
def _third_friday(year: int, month: int) -> date:
    first = date(year, month, 1)
    return first + timedelta(days=(4 - first.weekday()) % 7 + 14)


# Mechanism: how an expiry date follows from the contract month. Add a rule here to support another product family.
def _second_friday(year: int, month: int) -> date:
    first = date(year, month, 1)
    return first + timedelta(days=(4 - first.weekday()) % 7 + 7)


EXPIRY_RULES = {"third_friday": _third_friday, "second_friday": _second_friday}

# Shipped examples (example, not a recommendation): the four US equity-index futures on the quarterly Mar/Jun/Sep/Dec cycle.
# They are an editable starting point: `futures adopt ROOT` copies one, and `futures set ROOT ...` changes it. The multipliers,
# cycle, contract count, time zone and session text are data, not policy. Check them against the exchange before relying on them.
EXAMPLE_INSTRUMENTS = tuple(
    {"root": root, "months": [3, 6, 9, 12], "multiplier": mult, "expiry_rule": "third_friday", "contracts": 2,
     "tz": "America/New_York", "session": "Sun-Fri 18:00-17:00 America/New_York, daily break 17:00-18:00", "name": name}
    for root, mult, name in (("ES", 50.0, "E-mini S&P 500"), ("NQ", 20.0, "E-mini Nasdaq-100"),
                             ("YM", 5.0, "E-mini Dow"),
                             ("MES", 5.0, "Micro E-mini S&P 500"), ("MNQ", 2.0, "Micro E-mini Nasdaq-100"),
                             ("MYM", 0.5, "Micro E-mini Dow"))
) + tuple(
    # Nikkei 225 on CME (JPY: 500 yen per point; USD: 5 dollars per point). Expiry approximated as the second Friday; CME's
    # last trading day is the business day before it, and holidays are not modelled. Check against CME before relying on it.
    {"root": root, "months": [3, 6, 9, 12], "multiplier": mult, "expiry_rule": "second_friday", "contracts": 2,
     "tz": "America/New_York", "session": "Sun-Fri 18:00-17:00 America/New_York, daily break 17:00-18:00", "name": name}
    for root, mult, name in (("NIY", 500.0, "Nikkei 225 (yen) on CME"), ("NKD", 5.0, "Nikkei 225 (USD) on CME")))


def validate_spec(spec: dict) -> dict:
    """A clean copy of an instrument spec, or a FuturesError saying what is wrong."""
    root = str(spec.get("root", "")).strip().upper()
    if not ROOT_RE.match(root):
        raise FuturesError("root must be 1-6 characters: a letter, then letters or digits (for example ES)")
    months = spec.get("months")
    if (not isinstance(months, (list, tuple)) or not months
            or not all(isinstance(m, int) and not isinstance(m, bool) and 1 <= m <= 12 for m in months)):
        raise FuturesError("months must be a list of month numbers 1-12 (the quarterly cycle is 3,6,9,12)")
    mult = spec.get("multiplier")
    if isinstance(mult, bool) or not isinstance(mult, (int, float)) or mult <= 0:
        raise FuturesError("multiplier must be a positive number")
    rule = spec.get("expiry_rule")
    if rule not in EXPIRY_RULES:
        raise FuturesError(f"expiry rule must be one of: {', '.join(sorted(EXPIRY_RULES))}")
    n = spec.get("contracts")
    if isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= MAX_CONTRACTS:
        raise FuturesError(f"contracts (how many upcoming contracts to collect) must be a whole number from 1 to {MAX_CONTRACTS}")
    tz = spec.get("tz")
    _zone(tz)
    session = " ".join(str(spec.get("session") or "").split())[:120]
    name = " ".join(str(spec.get("name") or "").split())[:60]
    return {"root": root, "months": sorted(set(months)), "multiplier": float(mult), "expiry_rule": rule, "contracts": n,
            "tz": tz, "session": session, "name": name}


def _zone(tz) -> ZoneInfo:
    try:
        return ZoneInfo(str(tz))
    except (ZoneInfoNotFoundError, ValueError, OSError):
        raise FuturesError(f"unknown time zone {tz!r} (an IANA name such as America/New_York)") from None


def expiry(spec: dict, year: int, month: int) -> date:
    return EXPIRY_RULES[spec["expiry_rule"]](year, month)


def local_today(spec: dict, now: datetime) -> date:
    """The calendar date at the instrument's time zone: what 'today' means for its expiry and roll."""
    return now.astimezone(_zone(spec["tz"])).date()


def upcoming(spec: dict, today: date, count: int | None = None) -> list[dict]:
    """The next `count` (default: the spec's `contracts`) contracts whose expiry is on or after `today`, oldest first:
    [{"symbol", "year", "month", "expiry" (ISO date)}]."""
    count = spec["contracts"] if count is None else count
    out = []
    for year in range(today.year, today.year + 4):
        for month in spec["months"]:
            exp = expiry(spec, year, month)
            if exp >= today:
                out.append({"symbol": contract_symbol(spec["root"], year, month), "year": year, "month": month,
                            "expiry": exp.isoformat()})
    return out[:count]


def collected(spec: dict, today: date, roll: int | None) -> list[dict]:
    """The contracts to collect: the next `contracts` ones, and (when roll days are set) every contract up to the front one, so
    that `front` always reads a contract that is collected."""
    n = spec["contracts"]
    if roll is not None:
        front = front_contract(spec, today, roll)["symbol"]
        n = max(n, 1 + [c["symbol"] for c in upcoming(spec, today, 400)].index(front))
    return upcoming(spec, today, n)


def front_contract(spec: dict, today: date, roll_days: int) -> dict:
    """The front contract today: the first whose expiry is MORE than `roll_days` days away. From (expiry - roll_days) on, the
    next contract is the front one (roll_days 0: the next contract takes over on the expiry date itself)."""
    for c in upcoming(spec, today, 400):          # enough for any cycle and any roll (at most 90 days)
        if today < date.fromisoformat(c["expiry"]) - timedelta(days=roll_days):
            return c
    raise FuturesError(f"no contract found for {spec['root']} after {today}")      # cannot happen with a month cycle


# ---- stored choices (market.db settings; the same on both backends) ---------------------------------------------------
def instruments(store) -> dict:
    value = store.get_setting(INSTRUMENTS_KEY, {})
    return {k: dict(v) for k, v in value.items()} if isinstance(value, dict) else {}


def roll_days(store) -> int | None:
    value = store.get_setting(ROLL_DAYS_KEY, None)
    return value if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= MAX_ROLL_DAYS else None


def schedule(store) -> dict | None:
    """The stored schedule. One saved before 2026-11 (an overnight window with an interval) has no `fetches`: it reads as the
    example fetch times with `migrated` true, until the person sets a schedule again."""
    value = store.get_setting(SCHEDULE_KEY, None)
    if not isinstance(value, dict):
        return None
    out = dict(value)
    if "fetches" not in out:
        out = {"provider": out.get("provider"), "tz": out.get("tz") or EXAMPLE_TZ, "fetches": [dict(f) for f in EXAMPLE_FETCHES], "migrated": True}
    return out


def _save(store, key, value, actor, reason) -> bool:
    return store.set_setting(key, value, actor=actor, reason=reason)


def add_instrument(store, spec: dict, *, actor, reason, replace: bool = False) -> dict:
    spec = validate_spec(spec)
    current = instruments(store)
    if spec["root"] in current and not replace:
        raise FuturesError(f"instrument {spec['root']} already exists; change it with: futures set {spec['root']} ...")
    current[spec["root"]] = spec
    _save(store, INSTRUMENTS_KEY, current, actor, reason)
    return spec


def set_instrument(store, root: str, changes: dict, *, actor, reason) -> dict:
    root = root.strip().upper()
    current = instruments(store)
    if root not in current:
        raise UnknownInstrument(f"no futures instrument {root!r}; see: futures list")
    return add_instrument(store, {**current[root], **{k: v for k, v in changes.items() if v is not None}},
                          actor=actor, reason=reason, replace=True)


def remove_instrument(store, root: str, *, actor, reason) -> None:
    """Stops collecting and resolving `front` for the root. Stored bars and quotes are kept."""
    root = root.strip().upper()
    current = instruments(store)
    if root not in current:
        raise UnknownInstrument(f"no futures instrument {root!r}; see: futures list")
    del current[root]
    _save(store, INSTRUMENTS_KEY, current, actor, reason)


def adopt_example(store, root: str, *, actor, reason) -> dict:
    example = next((e for e in EXAMPLE_INSTRUMENTS if e["root"] == root.strip().upper()), None)
    if example is None:
        raise FuturesError(f"no example instrument {root!r}; examples: {', '.join(e['root'] for e in EXAMPLE_INSTRUMENTS)}")
    return add_instrument(store, example, actor=actor, reason=reason)


def set_roll_days(store, days, *, actor, reason) -> int:
    if isinstance(days, bool) or not isinstance(days, int) or not 0 <= days <= MAX_ROLL_DAYS:
        raise FuturesError(f"roll days must be a whole number from 0 to {MAX_ROLL_DAYS}")
    _save(store, ROLL_DAYS_KEY, days, actor, reason)
    return days


def parse_days(text: str) -> list[int]:
    """'sun,mon,tue' -> weekday numbers (Monday 0). The days on which an overnight window STARTS."""
    out = []
    for part in (text or "").lower().replace(" ", "").split(","):
        if part not in DAYS:
            raise FuturesError(f"days must be a comma list of {', '.join(DAYS)}")
        out.append(DAYS.index(part))
    if not out:
        raise FuturesError(f"days must be a comma list of {', '.join(DAYS)}")
    return sorted(set(out))


def _hhmm(text, what) -> str:
    if not isinstance(text, str) or not HHMM_RE.match(text):
        raise FuturesError(f"{what} must be a time as HH:MM (24 hours)")
    return text


def parse_fetches(texts) -> list[dict]:
    """['18:15=sun,mon,tue,wed,thu', '08:00=mon,tue,wed,thu,fri', '12:00'] -> [{"at", "days"}]. A bare HH:MM means every day."""
    out = []
    for t in texts:
        at, _, days = str(t).partition("=")
        out.append({"at": at.strip(), "days": parse_days(days) if days.strip() else list(range(7))})
    return out


def make_schedule(provider, tz, fetches=None) -> dict:
    """A validated schedule: the provider, the zone and the local times of day at which one fetch (quotes and daily bars) runs,
    each with the weekdays it runs on (Monday 0). `fetches=None` takes the example seed (EXAMPLE_FETCHES, labelled example)."""
    if not isinstance(provider, str) or not provider.strip():
        raise FuturesError("a provider name is required")
    _zone(tz)
    fetches = [dict(f) for f in (EXAMPLE_FETCHES if fetches is None else fetches)]
    if not fetches or len(fetches) > MAX_FETCHES:
        raise FuturesError(f"give between 1 and {MAX_FETCHES} fetch times")
    clean = {}
    for f in fetches:
        at = _hhmm(f.get("at"), "fetch time")
        days = f.get("days")
        if not days or not all(isinstance(d, int) and not isinstance(d, bool) and 0 <= d <= 6 for d in days):
            raise FuturesError("each fetch time needs at least one weekday")
        clean[at] = sorted(set(days))
    return {"provider": provider.strip(), "tz": tz, "fetches": [{"at": a, "days": clean[a]} for a in sorted(clean)]}


def set_schedule(store, sched: dict, *, actor, reason) -> dict:
    _save(store, SCHEDULE_KEY, sched, actor, reason)
    return sched


def clear_schedule(store, *, actor, reason) -> bool:
    return _save(store, SCHEDULE_KEY, None, actor, reason)


# ---- reading: the alias ------------------------------------------------------------------------------------------------
def resolve(store, symbol: str, now: datetime) -> dict:
    """Resolve a futures symbol for a READ. A raw contract maps to itself; `ROOT:FUT:front` becomes the front contract today
    (`resolved_on`, `roll_days` and the contract's `expiry` are returned so the reader can see why). A stock symbol is not
    handled here. Raises FrontUnresolved when roll days are not set, UnknownInstrument when the root is not configured."""
    p = parse(symbol)
    if p is None:
        raise FuturesError(f"{symbol!r} is not a futures symbol")
    if not p["alias"]:
        return {"symbol": normalize(symbol), "alias": None}
    spec = instruments(store).get(p["root"])
    if spec is None:
        raise UnknownInstrument(f"no futures instrument {p['root']!r} is configured, so {p['root']}:FUT:front cannot be resolved; "
                                "name a contract such as " + f"{p['root']}:FUT:2026-12")
    days = roll_days(store)
    if days is None:
        raise FrontUnresolved("front cannot be resolved: no roll days are set (the person sets them at the CLI: futures roll-days set N). "
                              "Name a contract instead, or ask the owner")
    today = local_today(spec, now)
    c = front_contract(spec, today, days)
    return {"symbol": c["symbol"], "alias": normalize(symbol), "resolved_on": today.isoformat(), "roll_days": days,
            "expiry": c["expiry"]}


# ---- collecting: the fetch schedule ---------------------------------------------------------------------------------
def status(store, now: datetime) -> dict:
    """Why the schedule collects or not, and what: {"collecting", "not_collecting_because", "symbols", "quality"}. Needs no
    roll days (collection names raw contracts)."""
    sched, specs, why, adapter = schedule(store), instruments(store), [], None
    if sched is None:
        why.append("no schedule set (futures schedule set ...)")
    else:
        stored = {p["name"]: p for p in settings.stored_providers(store)}
        p = stored.get(sched["provider"])
        if p is None:
            why.append(f"provider {sched['provider']!r} is not stored (providers enable ...)")
        elif not p.get("enabled"):
            why.append(f"provider {sched['provider']!r} is not enabled")
        else:
            adapter = p["adapter"]
            cls = providers_mod.ADAPTERS.get(adapter)
            if cls is None or not getattr(cls, "futures", False):
                why.append(f"provider {sched['provider']!r} (adapter {adapter!r}) does not serve futures")
    if not specs:
        why.append("no futures instruments (futures add ... / futures adopt ROOT)")
    symbols = []
    for spec in specs.values():
        symbols += [c["symbol"] for c in collected(spec, local_today(spec, now), roll_days(store))]
    return {"collecting": not why, "not_collecting_because": why, "symbols": symbols, "adapter": adapter,
            "quality": providers_mod.quality_of(adapter) if adapter else "n/a"}


def due_times(now: datetime, sched: dict) -> list[str]:
    """The fetch times of `sched` that have passed today (local date at its zone, on a day they run), earliest first."""
    local = now.astimezone(_zone(sched["tz"]))
    return [f["at"] for f in sched["fetches"] if local.weekday() in f["days"] and local.time() >= time.fromisoformat(f["at"])]


def plan(store, now: datetime) -> dict | None:
    """What the scheduler does now, or None when nothing is configured to collect: the fetch times already passed today
    (`due_times`), each run once per local date (the scheduler keeps that state)."""
    st = status(store, now)
    if not st["collecting"]:
        return None
    sched = schedule(store)
    local = now.astimezone(_zone(sched["tz"]))
    stored = {p["name"]: p for p in settings.stored_providers(store)}
    return {"provider": sched["provider"], "adapter": st["adapter"], "symbols": st["symbols"],
            "local_date": local.date().isoformat(), "due_times": due_times(now, sched),
            "backfill_days": int(stored[sched["provider"]]["backfill_days"]) if stored[sched["provider"]].get("backfill_days") else None}


def overview(store, now: datetime) -> dict:
    """The read-only view the API and CLI show: instruments with their collected contracts and today's front, roll days, schedule."""
    days = roll_days(store)
    rows = []
    for root, spec in sorted(instruments(store).items()):
        today = local_today(spec, now)
        front = front_contract(spec, today, days) if days is not None else None
        rows.append({**spec, "contracts_collected": collected(spec, today, days),
                     "front": None if front is None else {"symbol": front["symbol"], "expiry": front["expiry"], "resolved_on": today.isoformat()}})
    st = status(store, now)
    return {"instruments": rows, "roll_days": days, "front_resolvable": days is not None, "schedule": schedule(store),
            "collecting": st["collecting"], "not_collecting_because": st["not_collecting_because"], "data_quality": st["quality"]}
