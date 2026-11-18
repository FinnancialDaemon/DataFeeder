"""The user's choices, as stored in `market.db` (mechanism vs politics: nothing here has a shipped default).

Keys: `providers` (list of provider dicts: name, adapter, interval_s, backfill_days, enabled), `allowed_domains`
(list of hosts), `watchlist` ([SYMBOL] to collect), `contact` (the address sent in the User-Agent).
"""
PROVIDERS_KEY, DOMAINS_KEY, WATCH_KEY, CONTACT_KEY = "providers", "allowed_domains", "watchlist", "contact"

# Mechanism bounds (not preferences): an interval must be a finite number of seconds above 0 and at most one year, a cap a finite
# count at most MAX_COUNT. They only keep `inf`/`nan`/absurd values out of the scheduler; where inside them is the user's call.
MAX_INTERVAL_S = 366 * 86400.0
MAX_COUNT = 10_000_000


def valid_interval(value) -> bool:
    import math
    return (isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and 0 < value <= MAX_INTERVAL_S)


def check_interval(value, what: str = "interval") -> float:
    """The value as a float, or ValueError naming the bound."""
    if not valid_interval(value):
        raise ValueError(f"{what} must be a finite number of seconds above 0 and at most {int(MAX_INTERVAL_S)}")
    return float(value)


def stored_providers(store) -> list[dict]:
    value = store.get_setting(PROVIDERS_KEY, [])
    return [dict(p) for p in value] if isinstance(value, list) else []


def stored_domains(store) -> list[str]:
    value = store.get_setting(DOMAINS_KEY, [])
    return sorted(value) if isinstance(value, list) else []


def stored_watch(store) -> list[str]:
    value = store.get_setting(WATCH_KEY, [])
    return sorted(set(value)) if isinstance(value, list) else []

# Bars: how far a stored close may differ from the provider's current figure for the same date before the collector
# treats it as a re-adjustment (split). A judgment call, so it is a setting; this number is an example, not a
# recommendation, used only until the user stores one.
ADJUST_TOLERANCE_KEY = "bars.adjust_tolerance"
EXAMPLE_ADJUST_TOLERANCE = 0.005     # relative, 0.5%: example, not a recommendation


def adjust_tolerance(store) -> float:
    value = store.get_setting(ADJUST_TOLERANCE_KEY, None)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < 1:
        return EXAMPLE_ADJUST_TOLERANCE
    return float(value)


# Fetching: the least time between two requests to the same host. A judgment call (how hard to lean on a free data host), so it is
# a setting; this number is an example, not a recommendation, used only until the user stores one (0 stores "no spacing").
MIN_INTERVAL_KEY = "fetch.min_interval"
EXAMPLE_MIN_INTERVAL = 1.0           # seconds: example, not a recommendation
MAX_MIN_INTERVAL = 3600.0


def valid_min_interval(value) -> bool:
    import math
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and 0 <= value <= MAX_MIN_INTERVAL


def min_interval(store) -> float:
    value = store.get_setting(MIN_INTERVAL_KEY, None)
    return float(value) if valid_min_interval(value) else EXAMPLE_MIN_INTERVAL


# Quotes grow without bound; how long to keep them is the user's call, so there is NO default: nothing is ever deleted unless the
# user stored `quotes.retention_days` (`datafeeder quotes-retention set DAYS`). The newest quote of each symbol is kept apart
# (`latest_quote`) and is never pruned.
QUOTES_RETENTION_KEY = "quotes.retention_days"
MAX_RETENTION_DAYS = 36500


def valid_retention_days(value) -> bool:
    import math
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and 0 < value <= MAX_RETENTION_DAYS


def quotes_retention_days(store) -> float | None:
    """The stored retention in days, or None (keep everything) when none is stored or the stored value is invalid."""
    value = store.get_setting(QUOTES_RETENTION_KEY, None)
    return float(value) if valid_retention_days(value) else None
