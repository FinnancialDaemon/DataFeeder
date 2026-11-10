"""The feeder is standalone: nothing imports the trading system, and it keeps to market prices only."""
import ast
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit
SRC = Path(__file__).resolve().parents[1] / "src" / "datafeeder"
FORBIDDEN_IMPORTS = ("trading", "ledger", "newsfeeder", "eventhub")


def test_no_module_imports_the_trading_system_or_the_news_feeder():
    offenders = []
    for path in SRC.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            offenders += [f"{path.name}: {n}" for n in names if n.split(".")[0] in FORBIDDEN_IMPORTS]
    assert offenders == []


def test_no_news_analysis_or_order_code_in_the_package():
    modules = {p.stem for p in SRC.glob("*.py")}
    assert not modules & {"news", "headlines", "filings", "tagging", "signals", "indicators", "charts", "reader", "orders", "series"}
    text = " ".join(p.read_text().lower() for p in SRC.glob("*.py"))
    for word in ("place_order", "headline", "edgar", "google_news"):
        assert word not in text, word


def test_the_package_runs_without_the_mcp_extra_imported():
    """Core modules must not import `mcp` at module level (it is an optional extra)."""
    for path in SRC.glob("*.py"):
        if path.name == "mcp_server.py":
            continue
        tree = ast.parse(path.read_text())
        for node in tree.body:
            if isinstance(node, ast.Import):
                assert not any(a.name.split(".")[0] == "mcp" for a in node.names), path.name
            if isinstance(node, ast.ImportFrom):
                assert (node.module or "").split(".")[0] != "mcp", path.name


def test_no_hardcoded_policy_in_the_scheduler_and_collector():
    """Intervals, windows and symbols come from settings; no ticker or default interval is a constant in code."""
    for name in ("crawler.py", "collector.py", "daemon.py", "api.py"):
        text = (SRC / name).read_text()
        assert not re.search(r"\b(NVDA|SOXX|AAPL|SPY)\b", re.sub(r"#.*|\"\"\"[\s\S]*?\"\"\"", "", text)), name
    assert "interval_s=" not in (SRC / "crawler.py").read_text().split("class ProviderConfig")[0]


def test_no_secret_or_token_is_logged():
    api = (SRC / "api.py").read_text()
    assert "def log_message(self, fmt, *args):  # headers (and tokens) must never reach a log\n        pass" in api


def test_the_test_suite_cannot_reach_the_internet():
    import socket
    with pytest.raises(RuntimeError, match="network access blocked"):
        socket.create_connection(("93.184.216.34", 80), timeout=1)
