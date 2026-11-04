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
