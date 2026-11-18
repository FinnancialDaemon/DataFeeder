"""The market clock: which collection phase a moment falls in (`standard`, `afterhours` or `paused`) and when it changes next.

Mechanism and politics are kept apart:
  * `MarketClock`, `Holiday` and `phase_at` are PURE (no store, no wall clock, no constants of policy): give them the settings and a
    time, get the phase. Time zones go through `zoneinfo`, so daylight saving is followed (08:30 New York is 13:30 UTC in winter and
    12:30 UTC in summer); no fixed local hour is ever used.
  * The numbers (zone, open, close, lead, after-hours interval and end) and the holiday list are the user's choices, stored in `market.db`
    settings (`datafeeder market ...`). `EXAMPLE_*` below are labelled "example, not a recommendation" seeds, used only until the user
    stores a value; they are NYSE regular-session figures and a starting point, not policy. Check the holiday dates against the exchange.

Phases on a trading day (Monday to Friday that is not a full holiday):
  * `standard`    from (open - lead) until close: the level's own interval applies (the restore of standard speed before the open).
  * `afterhours`  from close until the after-hours end: one run per `afterhours_interval_s` (after-day prices).
  * `paused`      everything else (overnight, weekends, full holidays): nothing is collected on the market schedule.
An early-close day uses its own close; the lead and the after-hours end do not change.
"""
import re
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from datafeeder.errors import DataFeederError

STANDARD, AFTERHOURS, PAUSED = "standard", "afterhours", "paused"
EXAMPLE_LABEL = "example, not a recommendation"
MIN_AFTERHOURS_INTERVAL_S = 60
HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)\Z")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")
SETTING_KEYS = ("market.tz", "market.open", "market.close", "market.lead_minutes", "market.afterhours_interval_s",
                "market.afterhours_end")
HOLIDAYS_KEY = "market.holidays"


class MarketError(DataFeederError):
    code = "invalid_field"


# ---- pure layer -------------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class MarketClock:
    tz: str
    open: str                    # HH:MM local
    close: str
    lead_minutes: int
    afterhours_interval_s: int
    afterhours_end: str


@dataclass(frozen=True)
class Holiday:
    day: str                     # YYYY-MM-DD, local date at the market's zone
    kind: str                    # "closed" or "early"
    close: str | None = None     # HH:MM for an early close
    name: str = ""


@dataclass(frozen=True)
class Phase:
    name: str                    # standard | afterhours | paused
    next_change: datetime | None     # UTC; None when no change is known inside the horizon
    next_phase: str | None
    local_now: datetime          # `now` at the market's zone
    afterhours_interval_s: int = 3600

    def as_dict(self) -> dict:
        return {"phase": self.name, "next_change": None if self.next_change is None else self.next_change.isoformat(),
                "next_phase": self.next_phase, "local_now": self.local_now.isoformat()}


def _zone(tz) -> ZoneInfo:
    try:
        return ZoneInfo(str(tz))
    except (ZoneInfoNotFoundError, ValueError, OSError):
        raise MarketError(f"unknown time zone {tz!r} (an IANA name such as America/New_York)") from None


def _hhmm(text, what) -> time:
    if not isinstance(text, str) or not HHMM_RE.match(text):
        raise MarketError(f"{what} must be a time as HH:MM (24 hours)")
    return time.fromisoformat(text)


def validate_clock(c: MarketClock) -> MarketClock:
    _zone(c.tz)
    o, cl, end = _hhmm(c.open, "open"), _hhmm(c.close, "close"), _hhmm(c.afterhours_end, "after-hours end")
    if not o < cl:
        raise MarketError("open must be earlier than close")
    if isinstance(c.lead_minutes, bool) or not isinstance(c.lead_minutes, int) or not 0 <= c.lead_minutes <= o.hour * 60 + o.minute:
        raise MarketError("lead minutes must be a whole number from 0 up to the minutes since midnight at the open (the lead stays on the same day)")
    if isinstance(c.afterhours_interval_s, bool) or not isinstance(c.afterhours_interval_s, int) or c.afterhours_interval_s < MIN_AFTERHOURS_INTERVAL_S:
        raise MarketError(f"after-hours interval must be a whole number of seconds, at least {MIN_AFTERHOURS_INTERVAL_S}")
    if end <= cl:
        raise MarketError("after-hours end must be later than close")
    return c


def validate_holiday(h: Holiday) -> Holiday:
    if not isinstance(h.day, str) or not DATE_RE.match(h.day):
        raise MarketError("a holiday date must be YYYY-MM-DD")
    try:
        d = date.fromisoformat(h.day)
    except ValueError:
        raise MarketError(f"{h.day!r} is not a calendar date") from None
    if h.kind not in ("closed", "early"):
        raise MarketError("a holiday kind is 'closed' or 'early'")
    if h.kind == "early":
        _hhmm(h.close, "early close")
    elif h.close is not None:
        raise MarketError("a full holiday has no close time")
    return Holiday(d.isoformat(), h.kind, h.close, " ".join(str(h.name or "").split())[:60])


def _at(day: date, hhmm: str, zone: ZoneInfo) -> datetime:
    return datetime.combine(day, time.fromisoformat(hhmm), tzinfo=zone).astimezone(timezone.utc)


def _events(clock: MarketClock, holidays: dict, first: date, days: int) -> list[tuple[datetime, str]]:
    """Phase boundaries as (UTC instant, phase that starts there), sorted, for `days` local dates from `first`."""
    zone, out = _zone(clock.tz), []
    open_h, open_m = (int(x) for x in clock.open.split(":"))
    lead_start = f"{(open_h * 60 + open_m - clock.lead_minutes) // 60:02d}:{(open_h * 60 + open_m - clock.lead_minutes) % 60:02d}"
    for i in range(days):
        day = first + timedelta(days=i)
        if day.weekday() >= 5:
            continue
        h = holidays.get(day.isoformat())
        if h is not None and h.kind == "closed":
            continue
        close = h.close if h is not None and h.kind == "early" else clock.close
        out.append((_at(day, lead_start, zone), STANDARD))
        if time.fromisoformat(clock.afterhours_end) > time.fromisoformat(close):
            out.append((_at(day, close, zone), AFTERHOURS))
            out.append((_at(day, clock.afterhours_end, zone), PAUSED))
        else:
            out.append((_at(day, close, zone), PAUSED))
    return sorted(out)


def phase_at(now: datetime, clock: MarketClock, holidays=()) -> Phase:
    """The phase at `now` (timezone-aware) and the next change. `holidays` is an iterable of `Holiday`."""
    if now.tzinfo is None:
        raise MarketError("phase_at needs a timezone-aware time")
    zone = _zone(clock.tz)
    hmap = {h.day: h for h in holidays}
    local = now.astimezone(zone)
    events = _events(clock, hmap, local.date() - timedelta(days=1), 16)       # 16 days: past any long closure
    now_utc, current, nxt = now.astimezone(timezone.utc), PAUSED, None
    for at, name in events:
        if at <= now_utc:
            current = name
        else:
            nxt = (at, name)
            break
    return Phase(current, nxt[0] if nxt else None, nxt[1] if nxt else None, local, clock.afterhours_interval_s)


def interval_for(phase: Phase, standard_interval_s: float) -> float | None:
    """The cadence in a phase: the level's own interval, the after-hours interval, or None (paused: do not run)."""
    if phase.name == STANDARD:
        return standard_interval_s
    if phase.name == AFTERHOURS:
        return float(phase.afterhours_interval_s)
    return None


# ---- the user's stored choices (market.db settings, the same on both backends) ----------------------------------------
# Example seeds, "example, not a recommendation": the NYSE regular session, in New York time.
EXAMPLE_CLOCK = MarketClock(tz="America/New_York", open="09:30", close="16:00", lead_minutes=60,
                            afterhours_interval_s=3600, afterhours_end="20:00")

# NYSE full-day closures and 13:00 early closes for 2026-2027 (example, not a recommendation; check nyse.com before relying on
# it). Observed-date rules: a holiday on a Saturday is observed on the Friday before, on a Sunday on the Monday after; New Year's
# Day on a Saturday is not observed on the Friday. Good Friday follows Easter (2026-04-05, 2027-03-28).
EXAMPLE_HOLIDAYS = tuple(
    Holiday(d, "closed", None, n) for d, n in (
        ("2026-01-01", "New Year's Day"), ("2026-01-19", "Martin Luther King Jr. Day"), ("2026-02-16", "Washington's Birthday"),
        ("2026-04-03", "Good Friday"), ("2026-05-25", "Memorial Day"), ("2026-06-19", "Juneteenth"),
        ("2026-07-03", "Independence Day (observed)"), ("2026-09-07", "Labor Day"), ("2026-11-26", "Thanksgiving Day"),
        ("2026-12-25", "Christmas Day"),
        ("2027-01-01", "New Year's Day"), ("2027-01-18", "Martin Luther King Jr. Day"), ("2027-02-15", "Washington's Birthday"),
        ("2027-03-26", "Good Friday"), ("2027-05-31", "Memorial Day"), ("2027-06-18", "Juneteenth (observed)"),
        ("2027-07-05", "Independence Day (observed)"), ("2027-09-06", "Labor Day"), ("2027-11-25", "Thanksgiving Day"),
        ("2027-12-24", "Christmas Day (observed)"))
) + tuple(
    Holiday(d, "early", "13:00", n) for d, n in (
        ("2026-11-27", "Day after Thanksgiving"), ("2026-12-24", "Christmas Eve"), ("2027-11-26", "Day after Thanksgiving"))
)


def stored_clock(store) -> MarketClock:
    """The user's clock, key by key; any key not stored (or invalid) falls back to the example seed."""
    e = EXAMPLE_CLOCK
    vals = {k: store.get_setting(f"market.{k}", None) for k in ("tz", "open", "close", "lead_minutes", "afterhours_interval_s", "afterhours_end")}
    merged = MarketClock(**{k: (vals[k] if vals[k] is not None else getattr(e, k)) for k in vals})
    try:
        return validate_clock(merged)
    except MarketError:
        return e


def clock_sources(store) -> dict:
    return {k: ("stored" if store.get_setting(f"market.{k}", None) is not None else "example seed")
            for k in ("tz", "open", "close", "lead_minutes", "afterhours_interval_s", "afterhours_end")}


def set_clock(store, changes: dict, *, actor, reason) -> MarketClock:
    """Validate the clock with `changes` applied, then store only the keys given."""
    changes = {k: v for k, v in changes.items() if v is not None}
    unknown = set(changes) - set(clock_sources(store))
    if unknown:
        raise MarketError(f"unknown market setting(s): {', '.join(sorted(unknown))}")
    base = stored_clock(store)
    merged = validate_clock(MarketClock(**{**base.__dict__, **changes}))
    for k, v in changes.items():
        store.set_setting(f"market.{k}", v, actor=actor, reason=reason)
    return merged


def holidays_stored(store) -> bool:
    return isinstance(store.get_setting(HOLIDAYS_KEY, None), list)


def session_close(store, day: str) -> datetime | None:
    """UTC instant at which the session of local date `day` (YYYY-MM-DD) closes on the user's stored clock (an early close when the
    day is a stored early-close holiday). None when `day` is not a plain date."""
    if not isinstance(day, str) or not DATE_RE.match(day):
        return None
    try:
        d = date.fromisoformat(day)
    except ValueError:
        return None
    clock = stored_clock(store)
    h = next((x for x in stored_holidays(store) if x.day == day), None)
    return _at(d, h.close if h is not None and h.kind == "early" else clock.close, _zone(clock.tz))


def stored_holidays(store) -> list[Holiday]:
    """The stored list, or the labelled example list until the user stores one. Bad rows are skipped, never fatal."""
    raw = store.get_setting(HOLIDAYS_KEY, None)
    if not isinstance(raw, list):
        return list(EXAMPLE_HOLIDAYS)
    out = []
    for r in raw:
        try:
            out.append(validate_holiday(Holiday(r.get("day"), r.get("kind"), r.get("close"), r.get("name", ""))))
        except (MarketError, AttributeError):
            continue
    return sorted(out, key=lambda h: h.day)


def _save_holidays(store, items, actor, reason) -> None:
    store.set_setting(HOLIDAYS_KEY, [h.__dict__ for h in sorted(items, key=lambda h: h.day)], actor=actor, reason=reason)


def add_holiday(store, day, kind, close=None, name="", *, actor, reason) -> Holiday:
    """Add or replace the entry for a date. The first change copies the example list into the stored one."""
    h = validate_holiday(Holiday(day, kind, close, name))
    items = {x.day: x for x in stored_holidays(store)}
    items[h.day] = h
    _save_holidays(store, items.values(), actor, reason)
    return h


def remove_holiday(store, day, *, actor, reason) -> None:
    items = {x.day: x for x in stored_holidays(store)}
    if day not in items:
        raise MarketError(f"no holiday or early close on {day}; see: market holidays list")
    del items[day]
    _save_holidays(store, items.values(), actor, reason)


def reset_holidays(store, *, actor, reason) -> None:
    """Forget the stored list: the labelled example list applies again."""
    store.set_setting(HOLIDAYS_KEY, None, actor=actor, reason=reason)


def current_phase(store, now: datetime) -> Phase:
    return phase_at(now, stored_clock(store), stored_holidays(store))
