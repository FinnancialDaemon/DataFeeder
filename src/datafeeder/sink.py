"""A generic event sink: facts that happened here are queued in a local outbox and posted to one loopback URL.

DataFeeder knows nothing about the receiver. The user sets two things at the CLI (`datafeeder sink set --url U --token-file P`,
default OFF): a base URL (plain http, loopback only) and the path of a file that holds a bearer token (mode 600). The
receiver is expected to speak one small contract: `POST <url>/events` with `{"events": [fact, ...]}` (at most 100) and a
bearer token, answering 200 when the facts are stored or already known (a fact has an idempotent `ref`), 4xx when it refuses;
`GET <url>/health` is public and answers 200.

A fact is `{"kind", "subject", "ref", "event_time", "payload"}`; payload values are short strings. The kinds and payload keys
this feeder uses are fixed here (`bar`, `split`, `source_stale`; the receiver's registry must declare the same keys). Payloads carry
ids, times and symbols only, never outside text.

How the outbox works (the table `outbox` lives in the same database as the data; store.py queues inside the transaction that
writes the item, so a fact is never lost and never invented):
- Nothing is queued while the sink is off.
- A `bar` fact is queued only when the bar is FINAL: its session has closed on the user's market clock (market.py: zone, close
  time, early closes; futures use the same clock) at the moment the version is stored. Its `event_time` is that close, not the
  date's midnight. A bar first stored mid-session (provisional) queues nothing; the later version that is stored after the close
  queues the fact (once: the receiver also dedupes on `ref`). Revisions after that queue nothing. A bar whose `ts` carries a time
  (not a plain date) is announced at once with `event_time` = `ts`.
- The outbox holds at most OUTBOX_CAP rows. Beyond the cap the NEWEST facts are dropped (not queued) and counted in
  `dropped_full`; `datafeeder status` and `sink status` show the count. Nothing is dropped silently and nothing older is lost.
- The drain loop (a daemon thread) posts the oldest rows in batches of at most BATCH and deletes them only after a 200. A network
  error, 5xx, 401, 403, 429 or any other failure keeps the rows and backs off (1 s doubling to 300 s). A 4xx refusal of a fact the
  receiver will never take (400, 413, 422) is bisected down to the one fact, which is deleted and counted in `rejected`, so one bad
  fact cannot block the rest.
- The drain never holds the store's lock while it talks to the network, so a dead or hanging receiver cannot slow ingestion.
- The token is read from its file for each request; it is never stored, logged, printed or put in an error. Error text kept in
  the database or shown is drawn from a fixed vocabulary (no response body, no exception text).
"""
import http.client
import ipaddress
import json
import os
import random
import re
import stat
import threading
from datetime import datetime, timezone
from urllib.parse import urlsplit

from datafeeder.errors import ConfigError

URL_KEY, TOKEN_FILE_KEY = "sink.url", "sink.token_file"        # the only two settings (default: unset = off)
SOURCE = "datafeeder"                                           # the name the receiver's token is bound to (informational)
OUTBOX_CAP = 10_000
BATCH = 100
STR_MAX = 512
HTTP_TIMEOUT_S = 5.0
BACKOFF_BASE_S, BACKOFF_CAP_S = 1.0, 300.0
MAX_RESPONSE = 65536
TOKEN_MAX = 512
URL_MAX = 200

_CTRL = re.compile(r"[\x00-\x1f\x7f]")
_SUBJECT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=^/:-]{0,63}\Z")
_PATH = re.compile(r"^(/[A-Za-z0-9._~-]+)*\Z")
_TOKEN = re.compile(r"^[\x21-\x7e]+\Z")


# ---- settings: validate -----------------------------------------------------------------------------------------
def check_url(url) -> str:
    """The base URL, normalised (no trailing slash). Plain http, a loopback host (127.0.0.0/8, ::1 or `localhost`), an explicit
    port, an optional path of plain segments; no user info, query or fragment."""
    if not isinstance(url, str) or not url or len(url) > URL_MAX or _CTRL.search(url) or url != url.strip() or " " in url:
        raise ConfigError("the sink url must be one short line, for example http://127.0.0.1:8704/v1")
    try:
        parts = urlsplit(url)
        port = parts.port
        host = parts.hostname
    except ValueError:
        raise ConfigError("the sink url is not valid") from None
    if parts.scheme != "http":
        raise ConfigError("the sink url must be plain http on loopback (http://127.0.0.1:PORT/...); other schemes are refused")
    if "@" in parts.netloc or parts.query or parts.fragment:
        raise ConfigError("the sink url must have no user info, parameters, query or fragment")
    if not host or not _loopback(host):
        raise ConfigError("the sink url host must be loopback (127.0.0.1, ::1 or localhost): the sink never leaves this machine")
    if port is None or not 1 <= port <= 65535:
        raise ConfigError("the sink url needs an explicit port, for example http://127.0.0.1:8704/v1")
    path = parts.path.rstrip("/")
    if not _PATH.match(path):
        raise ConfigError("the sink url path may contain only letters, digits and . _ ~ -")
    netloc = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    return f"http://{netloc}{path}"


def _loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def read_token(path) -> str:
    """The token in the file at `path`. The file must be a regular file readable by its owner only (mode 600); the content is one
    line of printable characters. Errors never contain the content."""
    if not isinstance(path, str) or not path:
        raise ConfigError("no token file is set")
    try:
        st = os.stat(path)
    except OSError:
        raise ConfigError("the token file cannot be read (missing?)") from None
    if not stat.S_ISREG(st.st_mode):
        raise ConfigError("the token file is not a regular file")
    if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise ConfigError("the token file must not be readable by others (chmod 600)")
    try:
        with open(path, "r", encoding="ascii") as f:
            text = f.read(TOKEN_MAX + 8)
    except (OSError, ValueError):
        raise ConfigError("the token file cannot be read as plain text") from None
    token = text.strip()
    if not token or len(token) > TOKEN_MAX or not _TOKEN.match(token):
        raise ConfigError("the token file must hold one token on one line")
    return token


def token_file_state(path) -> str:
    """For status output: a word about the file, never its content."""
    try:
        read_token(path)
        return "ok (mode 600)"
    except ConfigError as e:
        return str(e)


# ---- facts ------------------------------------------------------------------------------------------------------
def _s(value) -> str:
    return _CTRL.sub(" ", str(value))[:STR_MAX]


def utc_iso(ts) -> str:
    """A bar or provider time as an ISO 8601 time with a zone (a date is midnight UTC; no zone means UTC)."""
    d = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    d = d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d.astimezone(timezone.utc)
    return d.strftime("%Y-%m-%dT%H:%M:%SZ")


def _fact(kind, subject, ref, event_time, payload):
    """A fact in the receiver's shape, or None when it cannot be valid (a subject the receiver would refuse, a time that is not
    a time); the caller counts that as rejected rather than queueing a poison fact."""
    subject = _s(subject)
    try:
        when = utc_iso(event_time)
    except ValueError:
        return None
    if not _SUBJECT.match(subject) or not _s(ref).strip():
        return None
    return {"kind": kind, "subject": subject, "ref": _s(ref), "event_time": when, "payload": {k: _s(v) for k, v in payload.items()}}


def bar_fact(symbol, timeframe, ts, event_time=None):
    """A FINAL bar. `event_time` is when the bar became knowable: the session close of its date (the caller, store.py, works it out
    from the user's market clock); it defaults to `ts` for a bar whose `ts` already carries a time. A date alone would be midnight
    UTC, before the bar existed, which a receiver replaying by event_time would read as look-ahead."""
    return _fact("bar", symbol, f"{timeframe}:{ts}", event_time or ts, {"ts": ts, "timeframe": timeframe})


def split_fact(symbol, timeframe, detected_at, ratio):
    """`ratio` = old close / new close, measured (about 4 for 4:1, about 0.1 for 1:10 reverse). The sides are the measured ratio
    written as 1:x or x:1, not rounded to a "nice" split. `effective` is the day the re-adjustment was DETECTED here (UTC), not the
    exchange's effective date, which this feeder does not know."""
    if not ratio or ratio <= 0:
        return None
    a, b = ("1", f"{ratio:.6g}") if ratio >= 1 else (f"{1 / ratio:.6g}", "1")
    return _fact("split", symbol, f"{timeframe}:{detected_at}", detected_at,
                 {"effective": detected_at[:10], "ratio_from": a, "ratio_to": b})


def stale_fact(provider, last_ok, at):
    """A provider went from working (or never seen) to failing at `at`; `last_ok` is its last good time, '' when it never worked."""
    return _fact("source_stale", provider, at, at, {"provider": provider, "last_ok": last_ok or ""})


# ---- delivery ---------------------------------------------------------------------------------------------------
class Drainer:
    """Posts the outbox of `store`. `step()` does one cycle and returns how many seconds to wait before the next one (0 = more
    waiting right now). Run it with `drain_loop`."""

    def __init__(self, store, clock, idle_s=1.0, out=None, rng=random.random):
        self.store, self.clock, self.idle_s, self._out, self._rng = store, clock, idle_s, out, rng
        self._fails = 0
        self._failing = False

    # one cycle
    def step(self) -> float:
        url, tfile = self.store.get_setting(URL_KEY), self.store.get_setting(TOKEN_FILE_KEY)
        if not url:
            self._fails = 0
            return self.idle_s
        rows = self.store.outbox_next(BATCH)
        if not rows:
            return self.idle_s
        try:
            base = check_url(url)
            token = read_token(tfile)
        except ConfigError as e:
            return self._fail(str(e))
        ok = self._deliver(base, token, rows)
        if not ok:
            return self._backoff()
        self._fails = 0
        if self._failing:
            self._failing = False
            self._say("event sink: delivering again")
        return 0.0 if len(rows) == BATCH else self.idle_s

    def _deliver(self, base, token, rows) -> bool:
        """True when every row was taken (stored, known or refused for good); False to retry later."""
        verdict, detail = self._post(base, token, rows)
        if verdict == "ok":
            self.store.outbox_done([r["id"] for r in rows], delivered=len(rows), at=self.clock.now())
            return True
        if verdict == "reject":
            if len(rows) == 1:
                self.store.outbox_done([rows[0]["id"]], rejected=1, at=self.clock.now(), error=f"{rows[0]['kind']} refused ({detail})")
                return True
            mid = len(rows) // 2
            return self._deliver(base, token, rows[:mid]) and self._deliver(base, token, rows[mid:])
        self._note_error(detail)
        return False

    @staticmethod
    def _post(base, token, rows):
        """(verdict, detail): 'ok', 'reject' (a refusal of the content, detail 'http N') or 'retry' (detail is fixed text)."""
        body = json.dumps({"events": [{k: r[k] for k in ("kind", "subject", "ref", "event_time")} | {"payload": json.loads(r["payload"])}
                                      for r in rows]}).encode()
        parts = urlsplit(base)
        conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=HTTP_TIMEOUT_S)    # no proxy, no redirects
        try:
            conn.request("POST", f"{parts.path}/events", body, {"Authorization": f"Bearer {token}", "Content-Type": "application/json",
                                                                  "Content-Length": str(len(body)), "Accept": "application/json"})
            resp = conn.getresponse()
            resp.read(MAX_RESPONSE)
            status = resp.status
        except TimeoutError:
            return "retry", "receiver timed out"
        except (OSError, http.client.HTTPException):
            return "retry", "receiver unreachable"
        finally:
            conn.close()
        if status == 200:
            return "ok", ""
        if status in (400, 413, 422):
            return "reject", f"http {status}"
        if status in (401, 403):      # 403 = the receiver refuses this token/scope: a configuration problem, not a bad fact; keep the rows
            return "retry", f"http {status} (token refused)"
        return "retry", f"http {status}"

    # failure handling
    def _note_error(self, text):
        self.store.sink_note(error=text, at=self.clock.now())
        if not self._failing:
            self._failing = True
            self._say(f"event sink: failing ({text}); facts stay queued")

    def _fail(self, text) -> float:
        self._note_error(text)
        return self._backoff()

    def _backoff(self) -> float:
        self._fails += 1
        return min(BACKOFF_BASE_S * 2 ** (self._fails - 1), BACKOFF_CAP_S) * (1 + 0.1 * self._rng())

    def _say(self, text):
        if self._out:
            self._out(text)


def drain_loop(store, clock, stop: threading.Event, out=None, idle_s=1.0) -> None:
    """Thread body: never raises, never ends before `stop`. Any unexpected error is reported by type name only."""
    drainer = Drainer(store, clock, idle_s, out)
    while not stop.is_set():
        try:
            wait = drainer.step()
        except Exception as e:
            wait = drainer._backoff()
            try:
                store.sink_note(error="internal error in the drain loop", at=clock.now())
            except Exception:
                pass
            if out:
                out(f"event sink: internal error ({type(e).__name__})")
        if wait > 0:
            stop.wait(wait)


def probe(url) -> tuple[bool, str]:
    """`sink test`: one GET of `<url>/health` with no token and no event. Returns (ok, fixed-vocabulary text)."""
    base = check_url(url)
    parts = urlsplit(base)
    conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=HTTP_TIMEOUT_S)
    try:
        conn.request("GET", f"{parts.path}/health", headers={"Accept": "application/json"})
        resp = conn.getresponse()
        resp.read(MAX_RESPONSE)
        status = resp.status
    except TimeoutError:
        return False, "the receiver timed out"
    except (OSError, http.client.HTTPException):
        return False, "the receiver is unreachable"
    finally:
        conn.close()
    return status == 200, f"http {status}"
