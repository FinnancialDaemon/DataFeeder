"""The user's choices, as stored in `market.db` (mechanism vs politics: nothing here has a shipped default).

Keys: `providers` (list of provider dicts: name, adapter, interval_s, backfill_days, enabled), `allowed_domains`
(list of hosts), `watchlist` ([SYMBOL] to collect), `contact` (the address sent in the User-Agent).
"""
PROVIDERS_KEY, DOMAINS_KEY, WATCH_KEY, CONTACT_KEY = "providers", "allowed_domains", "watchlist", "contact"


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
