"""The datafeeder daemon: `python -m datafeeder [--instance NAME] [--home DIR] [--port N] [run]`.

Opens `market.db`, serves the read-only prices API on 127.0.0.1 and runs the scheduler in a thread. Every tick the
scheduler re-reads the user's choices from `market.db` (enabled providers, intervals and backfill windows, domain
allow-list, watchlist, lists and levels, contact), so a CLI change takes effect without a restart. Nothing is fetched until the user
enables a provider. SIGTERM/SIGINT stop the server and the scheduler cleanly.
"""
import os
import signal
import threading

from datafeeder import futures as futures_mod, lists, market as market_mod, settings, sink
from datafeeder.api import FeederContext, make_server
from datafeeder.clock import SystemClock
from datafeeder.crawler import Scheduler
from datafeeder.errors import ConfigError, DataFeederError
from datafeeder.fetch import HttpFetcher, resolve_contact
from datafeeder import dbconfig

TICK_POLL_S = 1.0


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
        """Rebuilt only when the domain list or the contact changed."""
        if self._injected is not None:
            return self._injected
        domains = tuple(settings.stored_domains(self.store))
        contact = resolve_contact(self.store.get_setting(settings.CONTACT_KEY, ""))[0]
        if (domains, contact) != self._http_sig:
            self._http = HttpFetcher(domains, contact=contact)
            self._http_sig = (domains, contact)
        return self._http


class _SettingsFetcher:
    """What the Scheduler calls: delegates to the current fetcher built from the latest settings."""

    def __init__(self, cfg):
        self.cfg = cfg

    def fetch(self, req):
        return self.cfg.fetcher().fetch(req)


def _schedule_thread(cfg, store, clock, stop, poll_s, out, lost=None):
    scheduler = Scheduler(store, _SettingsFetcher(cfg), clock, cfg.providers, cfg.watchlist, cfg.levels, cfg.futures, market=cfg.market)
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
    drain.join(timeout=sink.HTTP_TIMEOUT_S + 5)
    serving.join(timeout=5)
    store.close()
    out("datafeeder stopped")
    return 1 if lost.is_set() else 0


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def read_pid(instance):
    """The pid in the pidfile when that process is alive, else None (a stale file is removed)."""
    try:
        pid = int(instance.pidfile.read_text().strip())
    except (OSError, ValueError):
        return None
    if pid_alive(pid):
        return pid
    instance.pidfile.unlink(missing_ok=True)
    return None


def run_with_pidfile(instance, out=None, **kwargs) -> int:
    """`run`, guarded by a pidfile: refuses when another daemon of this instance runs; removed on exit."""
    out = out or (lambda text: print(text, flush=True))
    existing = read_pid(instance)
    if existing is not None and existing != os.getpid():
        out(f"error: datafeeder already runs for instance {instance.name} (pid {existing})")
        return 1
    instance.run_dir.mkdir(parents=True, exist_ok=True)
    instance.pidfile.write_text(str(os.getpid()))
    try:
        return run(instance, out, **kwargs)
    finally:
        instance.pidfile.unlink(missing_ok=True)
