"""LIVE-003/004, SEC-002: live gates with a fake IBKR client. No network and no real account; synthetic
quotes."""

import ast
from datetime import timedelta
from pathlib import Path

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from typer.testing import CliRunner

from quantlab.brokers.base import BrokerError
from quantlab.brokers.ibkr import IBPositionRecord
from quantlab.brokers.ibkr_live import IBKRLiveBroker
from quantlab.core.clock import ManualClock
from quantlab.core.config import ConfigError, Settings, load_settings
from quantlab.core.db import session_factory
from quantlab.core.secret_store import SecretStore
from quantlab.data.market_data import DataState
from quantlab.live.service import (
    LiveError,
    LiveService,
    cash_adjustment,
    confirmation_phrase,
    hash_passphrase,
    refusal,
    verify_passphrase,
)
from quantlab.oms.service import OMS, OMSError, OrderRequest, OrderType, Side
from quantlab.oms.states import OrderState as S
from quantlab.risk.gate import KillSwitch, RiskGate

from .test_ibkr_broker import FakeIB
from .test_oms_risk import LIMITS, T0, Quotes

ROOT = Path(__file__).resolve().parents[3]
ACCOUNT = "U7654321"
PASS = "correct horse"
LIVE_LIMITS = LIMITS.replace("require_live_quotes = false", "require_live_quotes = true").replace(
    'trading_calendar = "none"', 'trading_calendar = "XNYS"\nallowed_symbols = ["SPY"]'
)


class Memory:
    def __init__(self):
        self.values = {}

    def get_password(self, s, k):
        return self.values.get((s, k))

    def set_password(self, s, k, v):
        self.values[(s, k)] = v

    def delete_password(self, s, k):
        self.values.pop((s, k), None)


def broker_for(fake):
    return IBKRLiveBroker(fake, host="127.0.0.1", port=4001, client_id=19, paper_port=4002, account=ACCOUNT)


@pytest.fixture
def live(db_engine, tmp_path):
    clock = ManualClock(T0)
    quotes = Quotes(clock)
    quotes.state = DataState.LIVE
    (tmp_path / "risk_limits.live.toml").write_text(LIVE_LIMITS, encoding="utf-8")
    (tmp_path / "risk_limits.toml").write_text(LIMITS, encoding="utf-8")
    sessions = session_factory(db_engine)
    fake = FakeIB(accounts=(ACCOUNT,))
    fake.now = clock.now()
    fake.cash_ = 50_000.0
    broker = broker_for(fake)
    kill = KillSwitch(clock)
    store = SecretStore(Memory())
    settings = Settings(
        home=tmp_path,
        live={"enabled": True, "ibkr_account": ACCOUNT},
        market_data={"realtime": "ibkr", "require_live": True},
    )
    with sessions() as s:
        store.set(settings.live.activation_secret, SecretStr(hash_passphrase(PASS)), session=s, actor="t")
        s.commit()

    def make_oms(starting):
        return OMS(
            sessions, broker, RiskGate(settings.live_limits_file, kill, clock), quotes,
            account=f"ibkr-live-{ACCOUNT}",
            starting_cash=starting, clock=clock,
            live_gate=lambda session: refusal(session, ACCOUNT, clock.now()),
            cash_adjustment=lambda session: cash_adjustment(session, ACCOUNT),
        )  # fmt: skip

    service = LiveService(settings, sessions, store, kill, make_oms, broker.snapshot, clock)
    return {"svc": service, "fake": fake, "broker": broker, "kill": kill, "clock": clock,
    "sessions": sessions,
            "quotes": quotes, "tmp": tmp_path, "settings": settings, "engine": db_engine}  # fmt: skip


def activate(live, hours=1.0):
    return live["svc"].activate(
        passphrase=PASS, confirmation=confirmation_phrase(ACCOUNT), hours=hours, actor="owner"
    )


def order(key="o1", qty=10, side=Side.BUY, limit=50.0):
    return OrderRequest(key, "SPY", side, qty, OrderType.LIMIT, limit, source="cli:owner:live")


def test_inactive_by_default_and_orders_are_refused_by_the_gate(live):
    activate(live)
    live["svc"].deactivate(actor="owner", reason="t")
    result = live["svc"].oms().submit(order())
    assert result.state is S.RISK_REJECTED
    assert any("broker mode" in r for r in result.decision.reasons)
    assert live["fake"].placed == []


def test_full_path_after_activation(live):
    status = activate(live)
    assert status.active
    result = live["svc"].oms().submit(order())
    assert result.decision.approved
    assert live["fake"].placed[0][1] == ACCOUNT
    assert live["fake"].placed[0][0].order_type is OrderType.LIMIT


def test_activation_expires_and_is_refused_afterwards(live):
    activate(live, hours=1)
    live["clock"].advance(timedelta(hours=1, seconds=1))
    assert not live["svc"].status().active
    assert live["svc"].oms().submit(order()).state is S.RISK_REJECTED


def test_cancelling_never_needs_an_activation(live):
    activate(live)
    oms = live["svc"].oms()
    result = oms.submit(order())
    live["clock"].advance(timedelta(hours=2))
    assert oms.cancel(result.order.id) is S.CANCELLED


@pytest.mark.parametrize(
    ("change", "gate"),
    [
        (lambda x: (x["tmp"] / "risk_limits.live.toml").unlink(), "live risk limits"),
        (
            lambda x: (x["tmp"] / "risk_limits.live.toml").write_text(LIMITS, encoding="utf-8"),
            "live risk limits",
        ),
        (lambda x: x["fake"].__setattr__("fail_connect", RuntimeError("down")), "broker"),
        (lambda x: x["fake"].__setattr__("accounts", ["U999"]), "broker"),
        (lambda x: x["fake"].__setattr__("accounts", [ACCOUNT, "DU111"]), "broker"),
        (lambda x: x["fake"].positions_.append(IBPositionRecord(ACCOUNT, "SPY", 5, 50.0)), "reconciliation"),
    ],
)
def test_each_gate_blocks_activation(live, change, gate):
    change(live)
    with pytest.raises(LiveError, match=gate):
        activate(live)
    assert not live["svc"].status().active
    assert live["fake"].placed == []


def test_kill_switch_blocks_activation_and_orders(live):
    with live["sessions"]() as s:
        live["kill"].engage(s, actor="t", reason="r")
        s.commit()
    with pytest.raises(LiveError, match="kill switch"):
        activate(live)


def test_engaged_kill_switch_beats_an_active_activation(live):
    activate(live)
    with live["sessions"]() as s:
        live["kill"].engage(s, actor="t", reason="r")
        s.commit()
    assert live["svc"].oms().submit(order()).state is S.RISK_REJECTED


def test_wrong_passphrase_or_phrase_is_refused(live):
    with pytest.raises(LiveError, match="does not match"):
        live["svc"].activate(passphrase="nope", confirmation=confirmation_phrase(ACCOUNT), hours=1, actor="o")
    with pytest.raises(LiveError, match="type exactly"):
        live["svc"].activate(passphrase=PASS, confirmation="yes", hours=1, actor="o")


@pytest.mark.parametrize("hours", [0, -1, 9, float("nan")])
def test_activation_length_is_bounded(live, hours):
    with pytest.raises(LiveError, match="hours"):
        activate(live, hours=hours)


def test_paper_grade_limits_are_refused_as_live_limits(live):
    live["settings"].live.__dict__["limits_file"] = live["tmp"] / "risk_limits.toml"
    gates = {g.name: g for g in live["svc"].check()}
    assert not gates["live risk limits"].ok
    assert "separate file" in gates["live risk limits"].detail


def test_non_live_quotes_are_refused_even_if_limits_allow_them(live):
    activate(live)
    (live["tmp"] / "risk_limits.live.toml").write_text(LIMITS, encoding="utf-8")
    live["quotes"].state = DataState.SIMULATED
    result = live["svc"].oms().submit(order())
    assert result.state is S.RISK_REJECTED
    assert any("LIVE" in r or "live" in r for r in result.decision.reasons)


def test_symbols_outside_the_list_are_refused(live):
    activate(live)
    live["quotes"].px["QQQ"] = 50.0
    result = live["svc"].oms().submit(OrderRequest("q", "QQQ", Side.BUY, 1, OrderType.LIMIT, 50.0))
    assert result.state is S.RISK_REJECTED


def test_recovery_engages_the_kill_switch_on_differences_and_never_resubmits(live):
    activate(live)
    live["fake"].positions_.append(IBPositionRecord(ACCOUNT, "SPY", 5, 50.0))
    report, _ = live["svc"].recover(actor="owner")
    assert report.position_mismatches
    with live["sessions"]() as s:
        assert live["kill"].engaged(s)
    assert live["fake"].placed == []


def test_recovery_of_a_crash_after_pending_submit_does_not_resend(live):
    activate(live)
    live["fake"].on_place = lambda o, a: (_ for _ in ()).throw(RuntimeError("cut"))
    assert live["svc"].oms().submit(order()).state is S.SUBMIT_UNKNOWN
    placed = len(live["fake"].placed)
    live["clock"].advance(timedelta(seconds=120))
    live["svc"].recover(actor="owner")
    assert len(live["fake"].placed) == placed


def test_activation_records_are_append_only(live):
    activate(live)
    for sql in ("UPDATE live_events SET kind='x'", "DELETE FROM live_events"):
        with pytest.raises(DBAPIError, match="append-only"), live["engine"].begin() as c:
            c.execute(text(sql))


def test_oms_refuses_a_live_adapter_without_a_gate(live):
    with pytest.raises(OMSError):
        OMS(
            live["sessions"],
            live["broker"],
            RiskGate(live["tmp"] / "x"),
            live["quotes"],
            account="a",
            starting_cash=1.0,
        )


class Pretender:
    name, mode = "x", "live"


def test_oms_refuses_unknown_adapters_even_with_a_gate(live):
    with pytest.raises(OMSError):
        OMS(live["sessions"], Pretender(), RiskGate(live["tmp"] / "x"), live["quotes"], account="a",
        starting_cash=1.0,
            live_gate=lambda s: None)  # fmt: skip


def test_paper_adapters_cannot_be_given_live_status(live):
    from quantlab.brokers.paper import PaperBroker

    paper = PaperBroker(live["tmp"] / "p.json", live["quotes"], now=live["clock"].now)
    paper.mode = "live"
    with pytest.raises(OMSError):
        OMS(live["sessions"], paper, RiskGate(live["tmp"] / "x"), live["quotes"], account="a",
        starting_cash=1.0,
            live_gate=lambda s: None)  # fmt: skip


def test_linked_orders_are_not_available_live(live):
    from quantlab.oms.service import OcoRequest

    activate(live)
    with pytest.raises(OMSError, match="does not support"):
        live["svc"].oms().submit_oco(OcoRequest("x", "SPY", Side.SELL, 1, 45.0, 60.0))


@pytest.mark.parametrize("port", [4002])
def test_live_adapter_refuses_the_paper_port(port):
    with pytest.raises(BrokerError, match="paper port"):
        IBKRLiveBroker(FakeIB(), host="h", port=port, client_id=1, paper_port=4002, account=ACCOUNT)


def test_live_adapter_refuses_paper_accounts():
    with pytest.raises(BrokerError, match="not a live"):
        IBKRLiveBroker(FakeIB(), host="h", port=4001, client_id=1, paper_port=4002, account="DU1")


def test_paper_adapter_still_refuses_live_ports():
    from quantlab.brokers.ibkr import IBKRPaperBroker

    with pytest.raises(BrokerError):
        IBKRPaperBroker(FakeIB(), host="h", port=4001, client_id=1, live_port=4001)


# ---- configuration + boundaries --------------------------------------------------------------------
def test_live_is_off_and_mode_still_cannot_be_set_by_config(ql_home):
    settings = load_settings(ql_home)
    assert settings.live.enabled is False
    assert settings.trading.mode == "paper"
    with pytest.raises(ConfigError):
        load_settings(ql_home, {"trading": {"mode": "live"}})


@pytest.mark.parametrize(
    "overrides",
    [
        {"live": {"enabled": True, "ibkr_account": "DU123"}},
        {"live": {"enabled": True}},
        {"live": {"activation_secret": "secret://quantlab/paper/x"}},
        {"ai": {"provider": "anthropic", "api_key_ref": "secret://quantlab/live/key"}},
        {"alerts": {"webhook_secret": "secret://quantlab/live/hook"}},
        {"live": {"client_id": 17}},
    ],
)
def test_invalid_live_configuration_is_rejected(ql_home, overrides):
    with pytest.raises(ConfigError):
        load_settings(ql_home, overrides)


def _imports(folder):
    for path in folder.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                yield path, [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                yield path, [node.module or ""]


@pytest.mark.parametrize(
    "package", ["api", "ai", "research", "strategies", "engine", "ml", "optimize", "backtest"]
)
def test_only_the_cli_reaches_the_live_package(package):
    for path, names in _imports(ROOT / "src" / "quantlab" / package):
        assert not [n for n in names if n.startswith("quantlab.live") or "ibkr_live" in n], path


def test_api_has_no_route_that_changes_live_state(live):
    source = (ROOT / "src" / "quantlab" / "api" / "app.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    routes = [
        d.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef)
        for d in node.decorator_list
        if isinstance(d, ast.Call) and getattr(d.func, "attr", "") in ("post", "put", "patch", "delete")
    ]
    assert not [r for r in routes if "live" in r]


def test_cli_refuses_without_a_terminal(tmp_path):
    from quantlab.bootstrap import initialize
    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)
    runner = CliRunner()
    for args in (
        ["live", "activate"],
        ["live", "order", "SPY", "buy", "1", "--key", "k", "--limit-price", "1"],
        ["live", "cancel", "x"],
        ["live", "cancel-all", "--reason", "r"],
    ):
        result = runner.invoke(app, [*args, "--home", str(home)], input="anything\n")
        assert result.exit_code == 1 and "interactive terminal" in result.output, args
    status = runner.invoke(app, ["live", "status", "--home", str(home)])
    assert status.exit_code == 0 and "inactive" in status.output


def test_engaging_the_kill_switch_in_the_cli_cancels_live_orders(monkeypatch, tmp_path):
    from quantlab.bootstrap import AppContext, initialize
    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)
    seen = []
    monkeypatch.setattr(AppContext, "cancel_live_orders", lambda self, reason: seen.append(reason) or {})
    result = CliRunner().invoke(app, ["risk", "kill-switch", "engage", "--reason", "r", "--home", str(home)])
    assert result.exit_code == 0, result.output
    assert seen == ["kill switch: r"]


def test_a_live_cancel_failure_is_loud_and_keeps_the_switch_engaged(monkeypatch, tmp_path):
    from quantlab.bootstrap import AppContext, initialize
    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)

    def boom(self, reason):
        raise RuntimeError("gateway down")

    monkeypatch.setattr(AppContext, "cancel_live_orders", boom)
    result = CliRunner().invoke(app, ["risk", "kill-switch", "engage", "--reason", "r", "--home", str(home)])
    assert result.exit_code == 1 and "LIVE" in result.output
    ctx = AppContext.open(home, configure_logging=False)
    try:
        with ctx.sessions() as s:
            assert ctx.kill_switch().engaged(s)
    finally:
        ctx.close()


# ---- safety review findings (CHANGE-0063) ----
def test_cash_difference_stops_trading(live):
    """B4: the risk limits use the book's cash, so it must match the broker."""
    activate(live)
    oms = live["svc"].oms()
    oms.reconcile()
    live["fake"].cash_ = 1_000.0
    _, found = live["svc"].recover(actor="owner")
    assert any("cash_difference" in str(x) for x in found)
    with live["sessions"]() as s:
        assert live["kill"].engaged(s)


def test_small_cash_differences_are_tolerated(live):
    activate(live)
    live["fake"].cash_ = 50_000.5
    assert live["svc"].recover(actor="owner")[1] == []


def test_recording_a_deposit_makes_the_book_match(live):
    activate(live)
    live["fake"].cash_ = 60_000.0
    live["svc"].adjust_cash(10_000.0, actor="owner", reason="deposit")
    assert live["svc"].recover(actor="owner")[1] == []


@pytest.mark.parametrize("amount", [0.0, float("nan")])
def test_empty_cash_adjustments_are_refused(live, amount):
    activate(live)
    with pytest.raises(LiveError):
        live["svc"].adjust_cash(amount, actor="o", reason="r")


def test_check_pins_nothing_before_the_first_activation(live):
    """M1: running the checks must not freeze the cash figure."""
    from sqlalchemy import select

    from quantlab.oms.models import OmsAccount

    assert all(g.ok for g in live["svc"].check())
    with live["sessions"]() as s:
        assert s.execute(select(OmsAccount)).first() is None
    live["fake"].cash_ = 50_000.37
    assert activate(live).active


def test_activation_uses_one_cash_reading(live):
    """M1: a change between the gates and the record must not disable reconciliation."""
    activate(live)
    assert live["svc"].recover(actor="owner")[1] == []


def test_anomalies_survive_a_restart_until_acknowledged(live):
    """M4."""
    activate(live)
    oms = live["svc"].oms()
    with live["sessions"]() as s:
        oms._anomaly(s, "overfill seen")
        s.commit()
    assert live["svc"].recover(actor="owner")[1]
    with live["sessions"]() as s:
        assert live["kill"].engaged(s)
    live["svc"].acknowledge_anomalies(actor="owner", reason="checked at the broker")
    live["clock"].advance(timedelta(seconds=1))
    assert live["svc"].recover(actor="owner")[1] == []


def test_only_a_salted_hash_is_stored(live):
    """M6."""
    stored = live["svc"]._secrets.get(live["settings"].live.activation_secret).get_secret_value()
    assert PASS not in stored
    assert verify_passphrase(PASS, stored) and not verify_passphrase("wrong", stored)
    assert not verify_passphrase(PASS, "garbage")


def test_live_secret_never_comes_from_the_environment():
    """M6."""
    store = SecretStore(Memory(), env={"QUANTLAB_SECRET__LIVE__ACTIVATION": "x"})
    from quantlab.core.secret_store import SecretNotFoundError

    with pytest.raises(SecretNotFoundError):
        store.get("secret://quantlab/live/activation")


def test_secret_command_refuses_the_live_namespace(tmp_path):
    from quantlab.bootstrap import initialize
    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)
    result = CliRunner().invoke(app, ["secret", "set", "live/activation", "--home", str(home)], input="x\n")
    assert result.exit_code == 1 and "set-passphrase" in result.output


def test_a_kill_engaged_after_activation_ends_it(live):
    """m6: disengaging does not bring the activation back."""
    from quantlab.risk.gate import DISENGAGE_CONFIRMATION

    activate(live)
    live["clock"].advance(timedelta(seconds=1))
    with live["sessions"]() as s:
        live["kill"].engage(s, actor="t", reason="r")
        s.commit()
        live["kill"].disengage(s, actor="t", reason="r", confirmation=DISENGAGE_CONFIRMATION)
        s.commit()
    assert not live["svc"].status().active
    assert live["svc"].oms().submit(order()).state is S.RISK_REJECTED


def test_refused_activations_are_audited_and_limited(live):
    """m4."""
    for _ in range(5):
        with pytest.raises(LiveError, match="does not match"):
            live["svc"].activate(
                passphrase="nope", confirmation=confirmation_phrase(ACCOUNT), hours=1, actor="o"
            )
    with pytest.raises(LiveError, match="too many"):
        activate(live)


def test_weekdays_is_not_a_real_exchange_calendar(live):
    """m3."""
    (live["tmp"] / "risk_limits.live.toml").write_text(
        LIVE_LIMITS.replace("XNYS", "weekdays"), encoding="utf-8"
    )
    gates = {g.name: g for g in live["svc"].check()}
    assert not gates["live risk limits"].ok


@pytest.mark.parametrize("price", [float("nan"), 0.0, -5.0, float("inf")])
def test_bad_limit_prices_are_refused_before_anything_is_stored(live, price):
    """m1."""
    activate(live)
    with pytest.raises(OMSError, match="price"):
        live["svc"].oms().submit(order(limit=price))
    assert live["fake"].placed == []


def test_emergency_cancel_takes_only_quantlab_orders(live):
    """B1, N1, N4: hand-placed orders stay, and are listed."""
    from quantlab.brokers.ibkr import IBOrderRecord
    from quantlab.core.ids import new_id

    activate(live)
    result = live["svc"].oms().submit(order())
    fake = live["fake"]
    fake.manual.append(IBOrderRecord("", 77, "Submitted", ACCOUNT))
    fake.manual.append(IBOrderRecord(new_id(), 78, "Submitted", ACCOUNT))  # looks like ours, but is not
    left = live["broker"].cancel_own({result.order.id}, timeout_s=0.0)
    alone = "left alone: not placed by QuantLab"
    assert left == {"ib-perm:77": alone, "ib-perm:78": alone}
    assert fake.cancel_calls == [result.order.id]  # the hand-placed orders were never sent a cancel
    assert fake.orders_[result.order.id].status == "Cancelled"


def _ctx(tmp_path, monkeypatch, *, enabled):
    from quantlab.bootstrap import AppContext, initialize

    home = tmp_path / "h"
    initialize(home)
    ctx = AppContext.open(
        home, configure_logging=False, overrides={"live": {"enabled": enabled, "ibkr_account": ACCOUNT}}
    )
    return ctx


def _record_activation(ctx):
    import json as _json

    from quantlab.core.ids import new_id
    from quantlab.oms.models import LiveEvent

    with ctx.sessions() as s:
        s.add(LiveEvent(id=new_id(), account=ACCOUNT, seq=1, kind="activate", actor="t", created_at=T0,
        expires_at=T0,
                        details=_json.dumps({"starting_cash": 1.0})))  # fmt: skip
        s.commit()


def test_kill_uses_the_placing_client_with_a_minimal_sync_and_closes_it(tmp_path, monkeypatch):
    """N1, N2: the client id that placed the orders, no account sync to wait for, always closed."""
    ctx = _ctx(tmp_path, monkeypatch, enabled=True)
    try:
        _record_activation(ctx)
        fake = FakeIB(accounts=(ACCOUNT,))
        seen = []

        def build(client_id, minimal_sync=False):
            seen.append((client_id, minimal_sync))
            return broker_for(fake)

        monkeypatch.setattr(ctx, "_live_broker", build)
        assert ctx.cancel_live_orders("r") == {}
        assert seen == [(ctx.settings.live.client_id, True)] and not fake.connected
    finally:
        ctx.close()


def test_turning_live_off_does_not_skip_the_cancel(tmp_path, monkeypatch):
    """M7."""
    ctx = _ctx(tmp_path, monkeypatch, enabled=False)
    try:
        _record_activation(ctx)
        fake = FakeIB(accounts=(ACCOUNT,))
        monkeypatch.setattr(ctx, "_live_broker", lambda client_id, minimal_sync=False: broker_for(fake))
        assert ctx.cancel_live_orders("r") == {}
        assert fake.connects == 1
    finally:
        ctx.close()


def test_live_cancels_run_even_if_the_paper_side_fails(monkeypatch, tmp_path):
    """B2."""
    from quantlab.bootstrap import AppContext, initialize
    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)
    seen = []
    monkeypatch.setattr(AppContext, "cancel_live_orders", lambda self, reason: seen.append(reason) or {})

    def broken(self, session):
        raise RuntimeError("paper account file is corrupt")

    monkeypatch.setattr(AppContext, "paper_oms", broken)
    result = CliRunner().invoke(app, ["risk", "kill-switch", "engage", "--reason", "r", "--home", str(home)])
    assert result.exit_code == 1 and seen and "paper" in result.output


def test_supervisor_engages_on_any_difference_when_strict(live):
    """M2."""
    from quantlab.oms.supervisor import Supervisor

    activate(live)
    oms = live["svc"].oms()
    sup = Supervisor(oms, live["sessions"], live["kill"], live["tmp"] / "s.json", interval_s=1,
    reconcile_every_s=1,
                     equity_every_s=1000, calendar="XNYS", engage_on_mismatch=True, strict=True)  # fmt: skip
    live["fake"].manual.append(
        __import__("quantlab.brokers.ibkr", fromlist=["IBOrderRecord"]).IBOrderRecord(
            "", 77, "Submitted", ACCOUNT
        )
    )
    sup._reconcile(live["clock"].now())
    with live["sessions"]() as s:
        assert not live["kill"].engaged(s)  # one reading can be mid-update
    sup._reconcile(live["clock"].now())
    with live["sessions"]() as s:
        assert live["kill"].engaged(s)


def test_supervisor_cancels_orders_when_the_activation_ends(live):
    """M8."""
    activate(live, hours=1)
    oms = live["svc"].oms()
    result = oms.submit(order())
    live["clock"].advance(timedelta(hours=2))
    seen = []
    live["svc"].cancel_if_inactive(oms, seen.append)
    live["svc"].cancel_if_inactive(oms, seen.append)
    assert len(seen) == 1 and result.order.id


def test_api_does_not_expose_the_full_account_number():
    """m13."""
    from quantlab.api.app import _mask

    assert _mask("U7654321") == "U***321" and _mask(None) is None


def test_the_api_only_touches_the_kill_path_of_live():
    """m11: nothing in the API may build the live service or its OMS."""
    source = (ROOT / "src" / "quantlab" / "api" / "app.py").read_text(encoding="utf-8")
    assert "ctx.live(" not in source and "live_supervisor" not in source


# ---- second review pass ----
def test_kill_during_activation_ends_it_regardless_of_clocks(live):
    """N3."""
    from quantlab.risk.gate import DISENGAGE_CONFIRMATION

    activate(live)
    earlier = KillSwitch(ManualClock(live["clock"].now() - timedelta(seconds=30)))  # timestamped before it
    with live["sessions"]() as s:
        earlier.engage(s, actor="t", reason="r")
        s.commit()
        earlier.disengage(s, actor="t", reason="r", confirmation=DISENGAGE_CONFIRMATION)
        s.commit()
    assert not live["svc"].status().active


@pytest.mark.parametrize("value", [1001.0, float("inf"), -1.0])
def test_cash_tolerance_is_bounded(ql_home, value):
    """N6."""
    with pytest.raises(ConfigError):
        load_settings(ql_home, {"live": {"cash_tolerance": value}})


def test_tolerance_is_recorded_among_the_gates(live):
    assert {g.name: g.detail for g in live["svc"].check()}["cash tolerance"] == "1"


def test_positions_the_adapter_cannot_map_block_activation(live):
    """N8."""
    live["fake"].other.append("OPT SPY -1")
    with pytest.raises(LiveError, match="OPT SPY"):
        activate(live)


def test_a_single_reading_does_not_engage_but_a_new_anomaly_does(live):
    """N5, m-c."""
    from quantlab.oms.supervisor import Supervisor

    activate(live)
    oms = live["svc"].oms()
    sup = Supervisor(oms, live["sessions"], live["kill"], live["tmp"] / "s2.json", interval_s=1,
    reconcile_every_s=1,
                     equity_every_s=1000, calendar="XNYS", engage_on_mismatch=True, strict=True)  # fmt: skip
    live["fake"].cash_ = 49_000.0
    sup._reconcile(live["clock"].now())
    live["fake"].cash_ = 50_000.0
    sup._reconcile(live["clock"].now())
    with live["sessions"]() as s:
        assert not live["kill"].engaged(s)
        oms._anomaly(s, "fresh")
        s.commit()
    sup._reconcile(live["clock"].now())
    with live["sessions"]() as s:
        assert live["kill"].engaged(s)


@pytest.mark.parametrize("amount", [float("inf"), float("-inf")])
def test_infinite_cash_adjustments_are_refused(live, amount):
    """m-b."""
    activate(live)
    with pytest.raises(LiveError):
        live["svc"].adjust_cash(amount, actor="o", reason="r")


def test_unresolved_submissions_are_reported_after_a_kill(tmp_path, monkeypatch):
    """m-e."""
    from quantlab.core.ids import new_id
    from quantlab.live.service import oms_account
    from quantlab.oms.models import Order, OrderEvent

    ctx = _ctx(tmp_path, monkeypatch, enabled=True)
    try:
        _record_activation(ctx)
        order_id = new_id()
        with ctx.sessions() as s:
            s.add(Order(id=order_id, client_order_key="k", account=oms_account(ACCOUNT), broker="b",
            mode="live",
                        symbol="SPY", side="buy", quantity=1.0, order_type="limit", limit_price=1.0,
                        time_in_force="day", source="t", created_at=T0))  # fmt: skip
            s.flush()
            s.add(
                OrderEvent(
                    id=new_id(), order_id=order_id, seq=1, state="SUBMIT_UNKNOWN", detail="{}", created_at=T0
                )
            )
            s.commit()
        fake = FakeIB(accounts=(ACCOUNT,))
        monkeypatch.setattr(ctx, "_live_broker", lambda client_id, minimal_sync=False: broker_for(fake))
        assert ctx.cancel_live_orders("r") == {order_id: "SUBMIT_UNKNOWN"}
    finally:
        ctx.close()


# ---- third review pass ----
def _second_client(fake):
    """Client 20's view: cached statuses of client 19's orders never change, fresh responses do."""
    from quantlab.brokers.ibkr import IBOrderRecord  # noqa: F401

    real, frozen = fake.orders, list(fake.orders())
    fake.open_refs = lambda: [
        (o.order_ref, o.perm_id) for o in real() if o.status in ("Submitted", "PreSubmitted")
    ]
    fake.orders = lambda: frozen


def test_a_second_client_sees_a_filled_order_as_gone(live):
    """R1: stale "Submitted" must not look like an order still working."""
    activate(live)
    oms = live["svc"].oms()
    result = oms.submit(order())
    fake = live["fake"]
    _second_client(fake)
    fake.fill(result.order.id, price=50.0, commission=1.0)
    fake.positions_.append(IBPositionRecord(ACCOUNT, "SPY", 10.0, 50.0))
    fake.cash_ = 50_000.0 - 500.0 - 1.0
    report = oms.reconcile()
    assert report.open_order_mismatches == [] and report.position_mismatches == []
    with live["sessions"]() as s:
        assert oms.state(s, result.order.id) is S.FILLED


def test_a_second_client_notices_an_order_cancelled_at_the_broker(live):
    """R1: the stale status must not hide a real difference."""
    activate(live)
    oms = live["svc"].oms()
    result = oms.submit(order())
    fake = live["fake"]
    _second_client(fake)
    fake.orders_[result.order.id] = __import__("dataclasses").replace(
        fake.orders_[result.order.id], status="Cancelled"
    )
    assert [m["broker"] for m in oms.reconcile().open_order_mismatches] == ["not working at broker"]


def test_emergency_cancel_is_judged_by_a_fresh_response(live):
    """N1: the cached status of a cancelled order never changes."""
    activate(live)
    result = live["svc"].oms().submit(order())
    fake = live["fake"]
    _second_client(fake)
    original = fake.cancel

    def cancel(ref):
        return original(ref)

    fake.cancel = cancel
    assert live["broker"].cancel_own({result.order.id}, timeout_s=0.0) == {}


def test_one_failed_cancel_does_not_stop_the_others(live):
    """M5."""
    activate(live)
    oms = live["svc"].oms()
    first = oms.submit(order("a")).order.id
    second = oms.submit(order("b")).order.id
    fake = live["fake"]
    original = fake.cancel

    def cancel(ref):
        if ref == first:
            raise RuntimeError("boom")
        return original(ref)

    fake.cancel = cancel
    left = live["broker"].cancel_own({first, second}, timeout_s=0.0)
    assert left == {first: "cancel failed: boom"}
    assert fake.orders_[second].status == "Cancelled"


def test_the_kill_retries_while_the_client_id_is_in_use(tmp_path, monkeypatch):
    """R2."""
    import quantlab.bootstrap as boot

    ctx = _ctx(tmp_path, monkeypatch, enabled=True)
    try:
        _record_activation(ctx)
        busy, free = FakeIB(accounts=(ACCOUNT,)), FakeIB(accounts=(ACCOUNT,))
        busy.fail_connect = ConnectionRefusedError("client id in use")
        fakes = [busy, free]
        monkeypatch.setattr(boot.time, "sleep", lambda s: None)
        monkeypatch.setattr(
            ctx, "_live_broker", lambda client_id, minimal_sync=False: broker_for(fakes.pop(0))
        )
        assert ctx.cancel_live_orders("r") == {} and not fakes
    finally:
        ctx.close()


def test_the_kill_reports_failure_when_the_client_id_stays_in_use(tmp_path, monkeypatch):
    """R2."""
    import quantlab.bootstrap as boot
    from quantlab.brokers.base import BrokerUnavailable

    ctx = _ctx(tmp_path, monkeypatch, enabled=True)
    try:
        _record_activation(ctx)
        fake = FakeIB(accounts=(ACCOUNT,))
        fake.fail_connect = ConnectionRefusedError("client id in use")
        monkeypatch.setattr(boot, "KILL_CONNECT_RETRY_S", 0.0)
        monkeypatch.setattr(ctx, "_live_broker", lambda client_id, minimal_sync=False: broker_for(fake))
        with pytest.raises(BrokerUnavailable):
            ctx.cancel_live_orders("r")
    finally:
        ctx.close()


def test_nobody_holds_the_connection_while_typing_the_order(tmp_path, monkeypatch):
    """R2: a wrong phrase ends the command before anything connects."""
    from types import SimpleNamespace

    from quantlab.bootstrap import AppContext, initialize
    from quantlab.cli import live as cli_live
    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)
    calls = []
    stub = SimpleNamespace(
        status=lambda: SimpleNamespace(active=True, reason="active"),
        recover=lambda actor: calls.append("recover") or (None, []),
        oms=lambda: calls.append("oms"),
    )
    monkeypatch.setattr(cli_live, "_person", lambda: None)
    monkeypatch.setattr(AppContext, "live", lambda self, client_id=None: stub)
    args = ["live", "order", "SPY", "buy", "1", "--key", "k", "--limit-price", "1", "--home", str(home)]
    result = CliRunner().invoke(app, args, input="wrong\n")
    assert result.exit_code == 1 and calls == []


def test_the_supervisor_has_its_own_ids_for_orders_and_quotes(tmp_path, monkeypatch):
    """N7, R3."""
    ctx = _ctx(tmp_path, monkeypatch, enabled=True)
    try:
        _record_activation(ctx)
        live_cfg = ctx.settings.live
        orders, quotes = [], []
        monkeypatch.setattr(
            ctx,
            "_live_broker",
            lambda client_id, minimal_sync=False: orders.append(client_id) or broker_for(FakeIB((ACCOUNT,))),
        )
        monkeypatch.setattr(
            ctx, "_quote_source", lambda s, live=False, client_id=None: quotes.append(client_id) or None
        )
        ctx.live_supervisor()
        assert orders == [live_cfg.supervisor_client_id]
        assert quotes == [live_cfg.supervisor_market_data_client_id]
        assert live_cfg.supervisor_market_data_client_id != ctx.settings.brokers.ibkr.market_data_client_id
    finally:
        ctx.close()


def test_the_quote_client_id_must_be_distinct(ql_home):
    """R3."""
    with pytest.raises(ConfigError):
        load_settings(ql_home, {"live": {"supervisor_market_data_client_id": 18}})


def _strict(live, name="s3.json"):
    from quantlab.oms.supervisor import Supervisor

    return Supervisor(live["svc"].oms(), live["sessions"], live["kill"], live["tmp"] / name, interval_s=1,
                      reconcile_every_s=1, equity_every_s=1000, calendar="XNYS", engage_on_mismatch=True,
                      strict=True)  # fmt: skip


def _engaged(live):
    with live["sessions"]() as s:
        return live["kill"].engaged(s)


def test_a_difference_that_keeps_coming_back_engages(live):
    """M1: three bad readings of six, never two in a row."""
    activate(live)
    sup = _strict(live)
    for bad in (True, False, True, False):
        live["fake"].cash_ = 49_000.0 if bad else 50_000.0
        sup._reconcile(live["clock"].now())
    assert not _engaged(live)
    live["fake"].cash_ = 49_000.0
    sup._reconcile(live["clock"].now())
    assert _engaged(live)


def test_a_restart_remembers_the_previous_reading(live):
    """M1."""
    activate(live)
    sup = _strict(live)
    live["fake"].cash_ = 49_000.0
    sup._reconcile(live["clock"].now())
    sup._write()
    assert not _engaged(live)
    _strict(live)._reconcile(live["clock"].now())
    assert _engaged(live)


def test_a_seen_anomaly_does_not_engage_again(live):
    """m-c."""
    from quantlab.risk.gate import DISENGAGE_CONFIRMATION

    activate(live)
    sup = _strict(live)
    with live["sessions"]() as s:
        sup.oms._anomaly(s, "once")
        s.commit()
    sup._reconcile(live["clock"].now())
    assert _engaged(live)
    with live["sessions"]() as s:
        live["kill"].disengage(s, actor="t", reason="r", confirmation=DISENGAGE_CONFIRMATION)
        s.commit()
    sup._reconcile(live["clock"].now())
    assert not _engaged(live)


def test_anomalies_are_acknowledged_by_sequence_not_by_clock(live):
    """m-f."""
    from quantlab.live.service import _unacknowledged_anomalies

    activate(live)
    oms = live["svc"].oms()
    with live["sessions"]() as s:
        oms._anomaly(s, "before")
        s.commit()
    live["svc"].acknowledge_anomalies(actor="o", reason="r")
    with live["sessions"]() as s:
        assert _unacknowledged_anomalies(s, ACCOUNT) == []
    live["clock"]._now -= timedelta(minutes=5)
    with live["sessions"]() as s:
        oms._anomaly(s, "after")
        s.commit()
    with live["sessions"]() as s:
        assert len(_unacknowledged_anomalies(s, ACCOUNT)) == 1


def test_a_clock_set_back_ends_the_activation(live):
    """M7."""
    activate(live)
    live["clock"]._now -= timedelta(seconds=30)
    status = live["svc"].status()
    assert not status.active and "clock" in status.reason


def _tick_parts(left=None, boom=None):
    from types import SimpleNamespace

    sent = []

    def cancel_if_inactive(oms, cancel):
        if boom:
            raise boom
        return left

    service = SimpleNamespace(cancel_if_inactive=cancel_if_inactive)
    supervisor = SimpleNamespace(
        oms=None, status=SimpleNamespace(differences_seen=0, last_reconcile_summary={"cash_difference": 9})
    )
    alerter = SimpleNamespace(
        notify=lambda check, text: sent.append(text) or SimpleNamespace(text=text),
        update=lambda report: sent.append("health") or [],
    )
    return service, supervisor, alerter, sent


def test_a_failed_cancel_is_alerted_and_health_still_runs():
    """M3."""
    from quantlab.cli.live import _after_tick

    service, supervisor, alerter, sent = _tick_parts(boom=RuntimeError("down"))
    _after_tick(service, supervisor, alerter, lambda r: None, lambda: None)()
    assert "could not be cancelled" in sent[0] and sent[-1] == "health"


def test_orders_still_working_are_alerted_but_hand_placed_ones_are_not():
    """M3."""
    from quantlab.cli.live import _after_tick

    service, supervisor, alerter, sent = _tick_parts(left={"a": "left alone: not placed by QuantLab"})
    _after_tick(service, supervisor, alerter, lambda r: None, lambda: None)()
    assert sent == ["health"]
    service, supervisor, alerter, sent = _tick_parts(left={"b": "still working at IBKR"})
    _after_tick(service, supervisor, alerter, lambda r: None, lambda: None)()
    assert "may still be working" in sent[0]


def test_a_new_difference_is_alerted_even_with_the_status_already_failing():
    """M2."""
    from quantlab.cli.live import _after_tick

    service, supervisor, alerter, sent = _tick_parts()
    step = _after_tick(service, supervisor, alerter, lambda r: None, lambda: None)
    step()
    assert sent == ["health"]
    supervisor.status.differences_seen = 1
    step()
    assert any("new difference" in t for t in sent)


def test_live_alerts_say_live(tmp_path):
    from quantlab.oms.alerts import Alerter

    assert Alerter(tmp_path).notify("live supervisor", "x").text.startswith("[QuantLab LIVE]")


def test_a_missing_account_is_not_reported_as_nothing_to_cancel(tmp_path, monkeypatch):
    """M4."""
    from quantlab.bootstrap import AppContext

    ctx = _ctx(tmp_path, monkeypatch, enabled=False)
    _record_activation(ctx)
    home = ctx.settings.home
    ctx.close()
    ctx = AppContext.open(home, configure_logging=False)
    try:
        assert list(ctx.cancel_live_orders("r") or {}) == ["live account"]
    finally:
        ctx.close()


def test_never_activated_is_nothing_to_cancel(tmp_path, monkeypatch):
    ctx = _ctx(tmp_path, monkeypatch, enabled=True)
    try:
        assert ctx.cancel_live_orders("r") is None
    finally:
        ctx.close()


def test_the_supervisor_stays_watched_while_orders_outlive_the_activation(tmp_path, monkeypatch):
    """M8."""
    from quantlab.core.ids import new_id
    from quantlab.live.service import oms_account
    from quantlab.oms.health import _supervisor
    from quantlab.oms.models import Order, OrderEvent

    ctx = _ctx(tmp_path, monkeypatch, enabled=True)
    try:
        _record_activation(ctx)
        assert ctx._live_supervisor_file() is None
        order_id = new_id()
        with ctx.sessions() as s:
            s.add(Order(id=order_id, client_order_key="k", account=oms_account(ACCOUNT), broker="b",
                        mode="live",
                        symbol="SPY", side="buy", quantity=1.0, order_type="limit", limit_price=1.0,
                        time_in_force="day", source="t", created_at=T0))  # fmt: skip
            s.flush()
            s.add(
                OrderEvent(
                    id=new_id(), order_id=order_id, seq=1, state="ACCEPTED", detail="{}", created_at=T0
                )
            )
            s.commit()
        path = ctx._live_supervisor_file()
        assert path is not None
        assert "quantlab live supervise" in _supervisor(path, T0, "live")[1]
    finally:
        ctx.close()
