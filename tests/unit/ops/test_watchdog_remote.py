"""OPS-003 watchdog, OPS-005 system metrics, SEC-004 remote access rules."""

import json
import sys
import threading

import pytest
from fastapi.testclient import TestClient

from quantlab.api.app import create_app
from quantlab.bootstrap import AppContext, initialize
from quantlab.core.config import ConfigError, load_settings
from quantlab.ops.resources import collect
from quantlab.ops.watchdog import Watchdog


def _dog(tmp_path, code, **kw):
    return Watchdog("t", [sys.executable, "-c", code], tmp_path / "w.json", initial_backoff_s=0.01, **kw)


def test_clean_exit_is_not_restarted(tmp_path):
    status = _dog(tmp_path, "pass").run()
    assert (status.state, status.restarts, status.last_exit_code) == ("stopped", 0, 0)


def test_crash_then_success_restarts_once(tmp_path):
    flag = tmp_path / "flag"
    code = f"import os,sys; p=r'{flag}'; e=os.path.exists(p); open(p,'a').close(); sys.exit(0 if e else 3)"
    status = _dog(tmp_path, code).run()
    assert (status.restarts, status.last_exit_code) == (1, 0)


def test_gives_up_on_a_crash_loop_and_says_so(tmp_path):
    status = _dog(tmp_path, "raise SystemExit(5)", max_restarts_per_hour=2).run()
    assert (status.state, status.restarts) == ("gave_up", 2)
    assert json.loads((tmp_path / "w.json").read_text(encoding="utf-8"))["state"] == "gave_up"


def test_stop_ends_the_child(tmp_path):
    stop = threading.Event()
    dog = _dog(tmp_path, "import time; time.sleep(60)", stop=stop)
    thread = threading.Thread(target=dog.run)
    thread.start()
    stop.set()
    thread.join(20)
    assert not thread.is_alive() and dog.status.state == "stopped"


def test_cli_only_watches_allowed_commands(tmp_path):
    from typer.testing import CliRunner

    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)
    for bad in (["live", "order"], ["paper", "order"], ["risk", "kill-switch"], ["python"]):
        result = CliRunner().invoke(app, ["ops", "watch", "--name", "x", "--home", str(home), "--", *bad])
        assert result.exit_code == 1 and "only" in result.output, bad


def test_resources_include_cpu_and_memory(tmp_path):
    report = collect(tmp_path)
    assert report.memory_total_bytes > report.memory_available_bytes > 0
    assert 0 <= report.cpu_percent <= 100 * 512


@pytest.mark.parametrize(
    "server",
    [
        {"host": "192.168.1.5", "remote_access": True},
        {"host": "192.168.1.5", "remote_access": True, "tls_cert": "a.crt"},
        {"host": "192.168.1.5"},
    ],
)
def test_network_addresses_need_explicit_opt_in_and_tls(ql_home, server):
    with pytest.raises(ConfigError):
        load_settings(ql_home, {"server": server})


def test_network_address_with_tls_is_accepted(ql_home):
    settings = load_settings(
        ql_home, {"server": {"host": "192.168.1.5", "remote_access": True, "tls_cert": "a", "tls_key": "b"}}
    )
    assert settings.server.remote_access


def test_failed_tokens_are_rate_limited_and_a_good_token_is_not(ql_home, memory_keyring):
    initialize()
    ctx = AppContext.open(configure_logging=False)
    try:
        client = TestClient(create_app(ctx), base_url="http://127.0.0.1")
        good = {"host": "127.0.0.1", "authorization": f"Bearer {ctx.api_token().get_secret_value()}"}
        assert client.get("/api/strategies", headers=good).status_code == 200
        bad = {"host": "127.0.0.1", "authorization": "Bearer wrong"}
        codes = [client.get("/api/strategies", headers=bad).status_code for _ in range(21)]
        assert codes[:20] == [401] * 20
        assert codes[20] == 429
        assert (
            client.get("/api/strategies", headers=good).status_code == 200
        )  # the address is blocked for now
    finally:
        ctx.close()


def test_allowed_hosts_are_honoured(ql_home, memory_keyring):
    initialize()
    ctx = AppContext.open(
        configure_logging=False,
        overrides={"server": {"remote_access": True, "allowed_hosts": ["lab.internal"]}},
    )
    try:
        client = TestClient(create_app(ctx), base_url="http://127.0.0.1")
        assert client.get("/api/health", headers={"host": "lab.internal"}).status_code == 200
        assert client.get("/api/health", headers={"host": "evil.example"}).status_code == 400
    finally:
        ctx.close()
