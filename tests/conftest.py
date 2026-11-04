"""Shared fixtures: a temp DATAFEEDER_HOME and a no-network guard (loopback stays allowed)."""
import socket

import pytest

LOOPBACK = {"127.0.0.1", "::1", "localhost"}


@pytest.fixture(autouse=True)
def temp_home(tmp_path, monkeypatch):
    """Tests never touch the real ~/.datafeeder."""
    home = tmp_path / "datafeeder_home"
    home.mkdir()
    monkeypatch.setenv("DATAFEEDER_HOME", str(home))
    for var in ("DATAFEEDER_PORT", "DATAFEEDER_INSTANCE", "DATAFEEDER_CONTACT"):
        monkeypatch.delenv(var, raising=False)
    return home


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    real_connect = socket.socket.connect

    def guarded(self, address, *args, **kwargs):
        if self.family in (socket.AF_INET, socket.AF_INET6):
            host = address[0] if isinstance(address, tuple) else address
            if host not in LOOPBACK:
                raise RuntimeError(f"network access blocked in tests: {host}")
        return real_connect(self, address, *args, **kwargs)

    monkeypatch.setattr(socket.socket, "connect", guarded)
