"""The small helpers every provider shares, and the only code that touches the network.

Symbol check, contact and User-Agent, retry and size limits, and `HttpFetcher`: GET with a domain allow-list (the user
decides which hosts may be fetched; nothing is allowed by default), retries with backoff / Retry-After, a size cap, and
no redirect following (a redirect would bypass the allow-list). Ported from the trading system's price providers
(`trading.feeds.providers`, read-only reference) without the news and filings parts.
"""
import json
import logging
import math
import os
import re
import time
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import httpx

from datafeeder.errors import FeedError

# A stock/ETF symbol, or a Cboe INDEX symbol: "_" + 1-6 uppercase letters (`_VIX`; Cboe's CDN serves indices under the
# underscore path and answers 403 for the plain name). Nothing else gets the underscore (`_`, `__X`, digits, dots refused).
SYMBOL_RE = re.compile(r"^(?:[A-Z][A-Z0-9.-]{0,9}|_[A-Z]{1,6})\Z")
# The contact is the user's own address, stored in market.db (`datafeeder contact set EMAIL`); the env var
# DATAFEEDER_CONTACT only overrides it. Some data hosts refuse agents without a contact; the placeholder is only the
# fallback while nothing is set (`datafeeder status` warns about that).
PLACEHOLDER_CONTACT = "noreply@example.com"
CONTACT_RE = re.compile(r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+\Z")
RETRY_STATUS = {429, 502, 503, 504}
RETRIES = 3                    # extra attempts, backoff 1s, 2s, 4s (or Retry-After, capped at 30s)
MAX_BYTES = 5_000_000            # default response cap
LARGE_BYTES = 16_000_000         # per-request cap for a full-history read (Tiingo/EODHD: ~15,000 rows is ~4 MB)
# httpx logs every request URL at INFO, query string included, and a key-in-the-query API (EODHD) would leak its token there.
for _name in ("httpx", "httpcore"):
    logging.getLogger(_name).setLevel(logging.WARNING)


def valid_contact(value) -> bool:
    return isinstance(value, str) and len(value) <= 120 and bool(CONTACT_RE.match(value)) and value != PLACEHOLDER_CONTACT


def resolve_contact(stored=None) -> tuple[str, str]:
    """(contact, source): env DATAFEEDER_CONTACT overrides, then the stored setting, then the placeholder."""
    env = os.environ.get("DATAFEEDER_CONTACT", "").strip()
    if env:
        return env, "env"
    if valid_contact(stored):
        return stored, "stored"
    return PLACEHOLDER_CONTACT, "placeholder"


def user_agent(stored=None) -> str:
    return f"datafeeder (market data research) {resolve_contact(stored)[0]}"


def check_symbol(symbol: str) -> str:
    s = symbol.strip().upper()
    if not SYMBOL_RE.match(s):
        raise FeedError(f"invalid symbol {symbol!r}")
    return s


@dataclass(frozen=True)
class Request:
    url: str
    params: dict = field(default_factory=dict)
    headers: dict = field(default_factory=dict, repr=False)     # may carry a secret (an Authorization header): never in a repr
    retry_rate_limit: bool = True      # False: HTTP 429 is a clear error at once, no backoff and no retry (a quota-limited API)
    # An API that only takes its key as a query parameter: sent with every call, never in a repr, an error or a log.
    secret_params: dict = field(default_factory=dict, repr=False)
    # Extra GETs a single answer needs (EODHD: the splits list beside the bars). `companions` maps a name to a Request; when
    # `bundle_as` is set the fetched Response.text is the JSON object {bundle_as: main text, name: companion text, ...}.
    companions: dict = field(default_factory=dict, repr=False)
    bundle_as: str | None = None
    max_bytes: int | None = None       # per-request response cap; None = MAX_BYTES


@dataclass
class Response:
    status: int
    text: str = ""
    headers: dict = field(default_factory=dict)


class HttpFetcher:
    """GET with a domain allow-list, User-Agent, retries with backoff, size cap. Failures raise FeedError.

    Injectable client and sleep for tests. The error text never contains the query string (it could hold a key)."""

    def __init__(self, allowed_domains, *, client: httpx.Client | None = None, contact: str | None = None, sleep=time.sleep,
                 min_interval: float = 0.0):
        self.allowed = frozenset(d.lower() for d in allowed_domains)
        self._owns_client = client is None
        self.client = client or httpx.Client(timeout=20, follow_redirects=False, headers={"User-Agent": user_agent(contact)})
        self._sleep = sleep
        self._min_interval = min_interval
        self._last: dict[str, float] = {}

    def close(self) -> None:
        """Close the HTTP client this fetcher created (an injected client belongs to its caller)."""
        if self._owns_client:
            self.client.close()

    def check_domain(self, url: str) -> None:
        host = (urlsplit(url).hostname or "").lower()
        if host not in self.allowed:
            raise FeedError(f"domain not allowed: {host or url} (allow it with: datafeeder domains allow {host or 'HOST'})")

    def fetch(self, req: Request) -> Response:
        self.check_domain(req.url)
        host = urlsplit(req.url).hostname
        for attempt in range(RETRIES + 1):
            wait = self._min_interval - (time.monotonic() - self._last.get(host, -1e9))
            if wait > 0:
                self._sleep(wait)
            self._last[host] = time.monotonic()
            try:
                r = self.client.get(req.url, params={**req.params, **req.secret_params} or None, headers=req.headers or None)
            except httpx.TimeoutException as e:
                if attempt < RETRIES:
                    self._sleep(2.0 ** attempt)
                    continue
                raise FeedError(f"{req.url}: {type(e).__name__}") from e
            except httpx.HTTPError as e:
                raise FeedError(f"{req.url}: {type(e).__name__}") from e
            if r.status_code == 429 and not req.retry_rate_limit:
                raise FeedError(f"{req.url}: HTTP 429, rate limit reached; not retried (wait, or set a larger `datafeeder min-interval`)")
            if r.status_code in RETRY_STATUS and attempt < RETRIES:
                try:
                    delay = float(r.headers.get("Retry-After", ""))
                except ValueError:
                    delay = 2.0 ** attempt
                if not math.isfinite(delay) or delay < 0:     # nan, inf or negative: use the plain backoff
                    delay = 2.0 ** attempt
                self._sleep(min(delay, 30.0))
                continue
            if r.status_code >= 300:    # redirects are not followed: the allow-list would be bypassed
                where = urlsplit(r.headers.get("location", "")).hostname if 300 <= r.status_code < 400 else None
                keyed = bool(req.secret_params or req.headers)      # a key goes in the query or in a header; never named in the text
                hint = " (plan or key refused)" if r.status_code in (401, 402, 403) and keyed else ""
                raise FeedError(f"{req.url}: HTTP {r.status_code}" + (f" (redirects to host {where}; not followed)" if where else "") + hint)
            if len(r.content) > (req.max_bytes or MAX_BYTES):
                raise FeedError(f"{req.url}: response too large")
            if req.bundle_as:
                parts = {req.bundle_as: r.text}
                for name, extra in req.companions.items():
                    parts[name] = self.fetch(extra).text
                return Response(r.status_code, json.dumps(parts), dict(r.headers))
            return Response(r.status_code, r.text, dict(r.headers))
        raise FeedError(f"{req.url}: gave up")
