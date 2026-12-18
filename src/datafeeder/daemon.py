"""The datafeeder daemon: `python -m datafeeder [--instance NAME] [--home DIR] [--port N] [run]`.

Opens `market.db`, serves the read-only prices API on 127.0.0.1 and runs the scheduler in a thread. Every tick the
scheduler re-reads the user's choices from `market.db` (enabled providers, intervals and backfill windows, domain
allow-list, watchlist, lists and levels, contact), so a CLI change takes effect without a restart. Nothing is fetched until the user
enables a provider. SIGTERM/SIGINT stop the server and the scheduler cleanly.
"""
import os
import re
import signal
import subprocess
import threading
import time
from pathlib import Path

from datafeeder import futures as futures_mod, lists, market as market_mod, settings, sink
from datafeeder.api import FeederContext, make_server
from datafeeder.clock import SystemClock
from datafeeder.crawler import STAGGER_S, Scheduler
from datafeeder.errors import ConfigError, DataFeederError
from datafeeder.fetch import HttpFetcher, resolve_contact
from datafeeder import dbconfig

TICK_POLL_S = 1.0

# Grace window for read_pid(): a live process caught in its fork/exec window
# has an empty /proc/<pid>/cmdline. Poll briefly for it to become non-empty and
# re-apply the datafeeder match before declaring the pidfile stale.
READ_PID_GRACE_S = 2.0
READ_PID_POLL_S = 0.02


class StoreSettings:
    """The scheduler's inputs, read from market.db on each call."""

    def __init__(self, store, fetcher=None):
        self.store = store
        self._injected = fetcher
        self._http = None
        self._http_sig = None

    def providers(self) -> list[dict]:
        return settings.stored_providers(self.store)

    def watchlist(self) -> list[str]:
        return settings.stored_watch(self.store)

    def levels(self) -> list[dict]:
        return lists.runnable_levels(self.store)

    def futures(self, now) -> dict | None:
        return futures_mod.plan(self.store, now)

    def market(self, now):
        return market_mod.current_phase(self.store, now)

    def fetcher(self):
        """Rebuilt only when the domain list, the contact or the per-host spacing changed; the old client is closed."""
        if self._injected is not None:
            return self._injected
        domains = tuple(settings.stored_domains(self.store))
        contact = resolve_contact(self.store.get_setting(settings.CONTACT_KEY, ""))[0]
        spacing = settings.min_interval(self.store)
        if (domains, contact, spacing) != self._http_sig:
            old = self._http
            self._http = HttpFetcher(domains, contact=contact, min_interval=spacing)
            if old is not None:
                self._http._last.update(old._last)        # keep the per-host timing, so a rebuild does not burst
                old.close()
            self._http_sig = (domains, contact, spacing)
        return self._http


class _SettingsFetcher:
    """What the Scheduler calls: delegates to the current fetcher built from the latest settings."""

    def __init__(self, cfg):
        self.cfg = cfg

    def fetch(self, req):
        return self.cfg.fetcher().fetch(req)


def _schedule_thread(cfg, store, clock, stop, poll_s, out, lost=None):
    scheduler = Scheduler(store, _SettingsFetcher(cfg), clock, cfg.providers, cfg.watchlist, cfg.levels, cfg.futures, market=cfg.market,
                          stagger_s=STAGGER_S)
    while not stop.is_set():
        try:
            store.check_writer_lock()        # Postgres: the single-writer lock must still be held, else stop
        except ConfigError as e:
            out(f"error: {e}")
            if lost is not None:
                lost.set()
            stop.set()
            return
        try:
            scheduler.tick()
        except Exception as e:          # a bad tick must not end the daemon
            out(f"collect tick failed: {type(e).__name__}: {e}")
        stop.wait(poll_s)


OLD_HEALTH_ROWS = ("futures:quotes", "futures:bars")


def run(instance, out=None, *, port=None, fetcher=None, stop=None, on_ready=None, clock=None, poll_s=TICK_POLL_S,
        handle_signals=True) -> int:
    """Run the daemon in the foreground until `stop` is set or SIGTERM/SIGINT. Returns the exit code.

    `port`, `fetcher`, `stop`, `on_ready(port)` and `clock` are for tests; a daemon start passes none of them."""
    from datafeeder.auth import AuthStore
    out = out or (lambda text: print(text, flush=True))
    clock = clock or SystemClock()
    stop = stop or threading.Event()
    try:
        store = dbconfig.open_store(instance, clock, writer=True)     # Postgres: refuses when another collector holds the lock
    except (DataFeederError, OSError) as e:
        out(f"error: datafeeder could not open its database: {e}")
        return 1
    store.prune_health(OLD_HEALTH_ROWS)                    # rows of the old futures schedule, which nothing writes now
    try:
        auth_db = dbconfig.auth_target(instance, store)
        AuthStore(auth_db, clock).close()                     # SQLite: creates the token file (mode 600) when absent
        ctx = FeederContext(store=store, auth_db=auth_db, clock=clock)
        holder = {}
        ctx.ready = lambda: "t" not in holder or holder["t"].is_alive()
        server = make_server(ctx, "127.0.0.1", instance.port if port is None else port)
    except (DataFeederError, OSError) as e:
        store.close()
        out(f"error: datafeeder could not start: {e}")
        return 1
    if handle_signals:
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        signal.signal(signal.SIGINT, lambda *_: stop.set())
    cfg = StoreSettings(store, fetcher)
    lost = threading.Event()
    collector = threading.Thread(target=_schedule_thread, args=(cfg, store, clock, stop, poll_s, out, lost), name="scheduler", daemon=True)
    serving = threading.Thread(target=server.serve_forever, name="datafeeder-api", daemon=True)
    holder["t"] = collector
    drain = threading.Thread(target=sink.drain_loop, args=(store, clock, stop, out, poll_s), name="event-sink", daemon=True)
    bound = server.server_address[1]
    collector.start()
    drain.start()
    serving.start()
    out(f"datafeeder up on 127.0.0.1:{bound} (instance {instance.name})")
    if on_ready:
        on_ready(bound)
    stop.wait()
    server.shutdown()
    server.server_close()
    collector.join(timeout=30)
    if isinstance(cfg._http, HttpFetcher):
        cfg._http.close()
    drain.join(timeout=sink.HTTP_TIMEOUT_S + 5)
    serving.join(timeout=5)
    store.close()
    out("datafeeder stopped")
    return 1 if lost.is_set() else 0


def _linux_zombie(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            raw = f.read()
    except OSError:
        return False
    i = raw.rfind(b")")
    return i >= 0 and raw[i + 2:i + 3] == b"Z"


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return not _linux_zombie(pid)
    return not _linux_zombie(pid)


# `python -m datafeeder ...`, or a script/console entry point whose file name is exactly `datafeeder`.
_CMD_RE = re.compile(r"(?:^|\s)-m\s+datafeeder(?:\s|$)|(?:^|[\s/])datafeeder(?:\s|$)")


def _cmdline_text(pid: int) -> str | None:
    """/proc/<pid>/cmdline as a string, falling back to `ps` when /proc is
    unavailable (macOS), or None on total failure."""
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        try:
            r = subprocess.run(
                ["ps", "-p", str(pid), "-o", "command="],
                capture_output=True, text=True, timeout=5,
            )
            return r.stdout if r.returncode == 0 else None
        except (OSError, subprocess.SubprocessError):
            return None
    return raw.replace(b"\0", b" ").decode("utf-8", "replace")


def is_datafeeder(pid: int) -> bool:
    """True when `pid`'s command line looks like a datafeeder process. Unknown (no `ps`, no /proc, or the process just
    ended while asking) counts as True for a live pid: a doubtful pidfile must keep refusing a second daemon, but `stop`
    only signals a pid this function accepted, so a reused pid of another program is never sent SIGTERM."""
    if pid == os.getpid():
        return True
    text = _cmdline_text(pid)
    if text is None:
        return True
    return bool(_CMD_RE.search(text))


def read_pid(instance):
    """The pid in the pidfile when that process is alive and is a datafeeder,
    else None (a stale file, or one whose pid now belongs to another program,
    is removed).

    A live pid whose cmdline is still empty (a process caught in its fork/exec
    window) is given a short grace window: the cmdline is polled until it
    becomes non-empty and the existing datafeeder match is applied. The pidfile
    is treated as stale (unlinked, None returned) only when the process is gone
    or, after the grace window, the cmdline is still empty or non-matching. A
    pid whose cmdline stays empty for the full grace window is therefore
    accepted as stale and documented as such: read_pid() returns None and
    removes the file rather than signaling it. A foreign process is never
    returned and never signaled."""
    try:
        text = instance.pidfile.read_text().strip()
        pid = int(text)
    except OSError:
        return None
    except ValueError:
        if text:                                   # garbage (an empty file may be a starter between create and write)
            instance.pidfile.unlink(missing_ok=True)
        return None
    if not pid_alive(pid):
        instance.pidfile.unlink(missing_ok=True)
        return None
    deadline = time.time() + READ_PID_GRACE_S
    while time.time() < deadline:
        cmdline = _cmdline_text(pid)
        if cmdline and cmdline.strip():
            # exec finished: the match is definitive
            if is_datafeeder(pid):
                return pid
            break  # non-empty but non-matching: a foreign process
        time.sleep(READ_PID_POLL_S)  # empty or unreadable: keep waiting
    instance.pidfile.unlink(missing_ok=True)
    return None


def _claim_pidfile(instance) -> int | None:
    """Create the pidfile atomically (O_EXCL). Returns None when claimed, else the pid of the live daemon that holds it."""
    for _ in range(3):
        try:
            fd = os.open(instance.pidfile, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            existing = read_pid(instance)          # removes a stale file
            if existing is not None and existing != os.getpid():
                return existing
            if existing == os.getpid():
                return None
            time.sleep(0.05)
            continue
        with os.fdopen(fd, "w") as f:
            f.write(str(os.getpid()))
        return None
    return -1


def _release_pidfile(instance) -> None:
    """Remove the pidfile only when it still holds this process's pid (never the winner's after a lost race)."""
    _release_pidfile_of(instance, os.getpid())


def _release_pidfile_of(instance, pid: int) -> None:
    try:
        if int(instance.pidfile.read_text().strip()) == pid:
            instance.pidfile.unlink(missing_ok=True)
    except (OSError, ValueError):
        pass


def run_with_pidfile(instance, out=None, **kwargs) -> int:
    """`run`, guarded by a pidfile: refuses when another daemon of this instance runs; removed on exit."""
    out = out or (lambda text: print(text, flush=True))
    instance.run_dir.mkdir(parents=True, exist_ok=True)
    holder = _claim_pidfile(instance)
    if holder is not None:
        out(f"error: datafeeder already runs for instance {instance.name}" + (f" (pid {holder})" if holder > 0 else ""))
        return 1
    try:
        return run(instance, out, **kwargs)
    finally:
        _release_pidfile(instance)
