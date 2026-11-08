"""Where the feeder keeps its files, and on which port it listens.

    DATAFEEDER_HOME (default ~/.datafeeder)        --home DIR overrides it
      secrets/                    token files for readers (mode 600), outside any repo
      instances/<name>/           market.db (bars, quotes, settings), datafeeder-auth.db, run/, logs/,
                                  backend.json (which storage backend is active: sqlite or postgres)
      secrets/postgres-<name>.dsn the PostgreSQL connection string, only if you chose that backend (mode 600)

An instance name separates data sets (for example `paper` and `live`, as the trading system does). The layout is
compatible with a trading home: `--home ~/.trading --instance paper` puts `market.db` where the trading system kept
its series store, and the auth file has its own name so it never collides with the trading system's `auth.db` or
NewsFeeder's `newsfeeder-auth.db`.
Ports: base 8700 (8800 for an instance named `live`) + 3; `--port` or DATAFEEDER_PORT overrides.
"""
import os
import re
from dataclasses import dataclass
from pathlib import Path

from datafeeder.errors import ConfigError

DEFAULT_INSTANCE = "default"
NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,19}$")
PORT_OFFSET = 3


def datafeeder_home() -> Path:
    """DATAFEEDER_HOME (empty counts as unset), always absolute so daemons started from any directory agree."""
    raw = os.environ.get("DATAFEEDER_HOME")
    return (Path(raw).expanduser() if raw else Path.home() / ".datafeeder").absolute()


@dataclass(frozen=True)
class Instance:
    name: str
    home: Path
    port_override: int | None = None

    @property
    def root(self) -> Path: return self.home / "instances" / self.name
    @property
    def run_dir(self) -> Path: return self.root / "run"
    @property
    def logs_dir(self) -> Path: return self.root / "logs"
    @property
    def market_db(self) -> Path: return self.root / "market.db"
    @property
    def auth_db(self) -> Path: return self.root / "datafeeder-auth.db"
    @property
    def secrets_dir(self) -> Path: return self.home / "secrets"
    @property
    def backend_file(self) -> Path: return self.root / "backend.json"
    @property
    def pg_dsn_file(self) -> Path: return self.secrets_dir / f"postgres-{self.name}.dsn"
    @property
    def pidfile(self) -> Path: return self.run_dir / "datafeeder.pid"
    @property
    def logfile(self) -> Path: return self.logs_dir / "datafeeder.log"

    @property
    def port(self) -> int:
        if self.port_override is not None:
            return self.port_override
        env = os.environ.get("DATAFEEDER_PORT", "").strip()
        if env:
            if not env.isdigit() or not 0 <= int(env) <= 65535:
                raise ConfigError(f"DATAFEEDER_PORT must be a port number, got {env!r}")
            return int(env)
        return (8800 if self.name == "live" else 8700) + PORT_OFFSET


def get_instance(name: str | None = None, home: Path | str | None = None, port: int | None = None) -> Instance:
    name = name or os.environ.get("DATAFEEDER_INSTANCE") or DEFAULT_INSTANCE
    if not NAME_RE.fullmatch(name):
        raise ConfigError(f"bad instance name {name!r}")
    return Instance(name, Path(home).expanduser().absolute() if home else datafeeder_home(), port)
