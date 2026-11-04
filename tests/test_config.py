"""Instance layout, ports and the environment overrides."""
import pytest

from datafeeder import config
from datafeeder.errors import ConfigError

pytestmark = pytest.mark.unit


def test_defaults_and_layout(tmp_path):
    inst = config.get_instance("paper", tmp_path)
    assert inst.market_db == tmp_path / "instances" / "paper" / "market.db"
    assert inst.auth_db.name == "datafeeder-auth.db"             # never collides with another system's auth.db
    assert inst.pidfile == tmp_path / "instances" / "paper" / "run" / "datafeeder.pid"
    assert inst.logfile == tmp_path / "instances" / "paper" / "logs" / "datafeeder.log"
    assert inst.secrets_dir == tmp_path / "secrets"
    assert inst.port == 8703 and config.get_instance("live", tmp_path).port == 8803
    assert config.get_instance(None, tmp_path).name == "default"


def test_default_home_is_dot_datafeeder(monkeypatch, tmp_path):
    monkeypatch.delenv("DATAFEEDER_HOME")
    monkeypatch.setenv("HOME", str(tmp_path))
    assert config.datafeeder_home() == tmp_path / ".datafeeder"


def test_env_and_flag_overrides(monkeypatch, tmp_path):
    monkeypatch.setenv("DATAFEEDER_HOME", str(tmp_path / "h"))
    monkeypatch.setenv("DATAFEEDER_INSTANCE", "live")
    monkeypatch.setenv("DATAFEEDER_PORT", "9123")
    inst = config.get_instance()
    assert inst.home == tmp_path / "h" and inst.name == "live" and inst.port == 9123
    assert config.get_instance(port=9999).port == 9999
    monkeypatch.setenv("DATAFEEDER_PORT", "x")
    with pytest.raises(ConfigError):
        config.get_instance().port


def test_trading_home_layout_works(tmp_path):
    """`--home ~/.trading --instance paper` puts market.db under <home>/instances/paper/ like the other feeders."""
    inst = config.get_instance("paper", tmp_path / ".trading")
    assert inst.market_db.parent == tmp_path / ".trading" / "instances" / "paper"


def test_bad_instance_name_is_refused(tmp_path):
    for bad in ("../evil", "Upper", "", "a b"):
        if bad:
            with pytest.raises(ConfigError):
                config.get_instance(bad, tmp_path)
