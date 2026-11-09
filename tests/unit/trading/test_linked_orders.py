"""OMS-001 bracket / OCO orders and RISK-005 stop policy, on the local paper broker. Synthetic quotes only."""

import pytest

from quantlab.brokers.base import Side
from quantlab.oms.service import BracketRequest, OcoRequest, OMSError, OrderRequest, OrderType
from quantlab.oms.states import OrderState as S
from tests.unit.trading.test_oms_risk import LIMITS, req, stack  # noqa: F401


def bracket(key="b1", qty=10, stop=45.0, target=60.0, **kw):
    return BracketRequest(key, "SPY", Side.BUY, qty, stop, target, **kw)


def states(stack, results):  # noqa: F811
    with stack["sessions"]() as s:
        return [stack["oms"].state(s, r.order.id) for r in results]


def price(stack, value):  # noqa: F811
    stack["quotes"].px["SPY"] = value
    stack["oms"].process_events()


def holding(stack):  # noqa: F811
    with stack["sessions"]() as s:
        return stack["oms"].book(s).quantity("SPY")


def test_market_entry_fills_and_exits_start_working(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket())
    assert states(stack, results) == [S.FILLED, S.ACCEPTED, S.ACCEPTED]
    assert holding(stack) == 10
    assert all(r.decision.approved for r in results)


def test_exits_are_held_until_the_entry_fills(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket(limit_price=49.0, stop=45.0))
    assert states(stack, results) == [S.ACCEPTED, S.ACCEPTED, S.ACCEPTED]
    price(stack, 48.0)  # the entry fills; the stop (45) and target (60) are not reached
    assert states(stack, results) == [S.FILLED, S.ACCEPTED, S.ACCEPTED]
    assert holding(stack) == 10


def test_held_stop_cannot_sell_before_the_entry(stack):  # noqa: F811
    stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0, target=60.0))
    price(stack, 70.0)  # target price reached, but the entry never filled
    assert holding(stack) == 0
    with stack["sessions"]() as s:
        assert not stack["oms"].fills(s)


def test_stop_fill_cancels_the_target(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket())
    price(stack, 44.0)
    assert states(stack, results) == [S.FILLED, S.FILLED, S.CANCELLED]
    assert holding(stack) == 0


def test_target_fill_cancels_the_stop(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket())
    price(stack, 61.0)
    assert states(stack, results) == [S.FILLED, S.CANCELLED, S.FILLED]
    assert holding(stack) == 0


def test_cancelling_the_entry_cancels_its_exits(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0))
    stack["oms"].cancel(results[0].order.id)
    assert states(stack, results) == [S.CANCELLED, S.CANCELLED, S.CANCELLED]
    assert stack["broker"].open_order_ids() == set()


def test_entry_expiry_takes_its_exits_along(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0))
    stack["broker"].expire_day_orders({results[0].order.id})
    stack["oms"].process_events()
    assert states(stack, results) == [S.EXPIRED, S.CANCELLED, S.CANCELLED]


def test_broker_refusing_the_entry_cancels_its_exits(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket(qty=20, limit_price=49.0, stop=45.0, target=60.0))
    stack["broker"]._state = {}  # reloaded from disk under the lock
    with stack["broker"]._locked():
        stack["broker"]._state["cash"] = 1.0
        stack["broker"]._save()
    price(stack, 48.0)
    assert states(stack, results) == [S.REJECTED, S.CANCELLED, S.CANCELLED]
    assert holding(stack) == 0


def test_a_rejected_leg_sends_nothing(stack):  # noqa: F811
    stack["limits"].write_text(LIMITS.replace("max_open_orders = 3", "max_open_orders = 2"), encoding="utf-8")
    results = stack["oms"].submit_bracket(bracket())
    assert states(stack, results) == [S.RISK_REJECTED] * 3
    assert stack["broker"].open_order_ids() == set()
    assert holding(stack) == 0


def test_kill_switch_blocks_the_whole_bracket(stack):  # noqa: F811
    with stack["sessions"]() as s:
        stack["kill"].engage(s, actor="t", reason="r")
        s.commit()
    assert states(stack, stack["oms"].submit_bracket(bracket())) == [S.RISK_REJECTED] * 3


def test_every_leg_has_its_own_stored_decision(stack):  # noqa: F811
    from sqlalchemy import func, select

    from quantlab.risk.models import RiskDecision

    results = stack["oms"].submit_bracket(bracket())
    with stack["sessions"]() as s:
        for r in results:
            count = s.execute(select(func.count()).where(RiskDecision.order_id == r.order.id)).scalar_one()
            assert count == 1


def test_same_key_sends_nothing_twice(stack):  # noqa: F811
    first = stack["oms"].submit_bracket(bracket())
    again = stack["oms"].submit_bracket(bracket())
    assert [r.order.id for r in again] == [r.order.id for r in first]
    assert all(r.duplicate for r in again)
    assert holding(stack) == 10


def test_partly_colliding_keys_are_refused(stack):  # noqa: F811
    stack["oms"].submit(req("b1:stop", qty=1))
    with pytest.raises(OMSError, match="collision"):
        stack["oms"].submit_bracket(bracket())
    assert holding(stack) == 1


@pytest.mark.parametrize(
    ("stop", "target"), [(55.0, 60.0), (45.0, 48.0), (60.0, 45.0), (0.0, 60.0), (45.0, float("inf"))]
)
def test_prices_on_the_wrong_side_are_refused(stack, stop, target):  # noqa: F811
    with pytest.raises(OMSError, match=r"(either|wrong) side"):
        stack["oms"].submit_bracket(bracket(stop=stop, target=target))


def test_lean_keys_are_reserved(stack):  # noqa: F811
    with pytest.raises(OMSError, match="reserved"):
        stack["oms"].submit_bracket(bracket(key="lean:x"))


def test_unknown_submission_is_resolved_only_by_reconcile(stack):  # noqa: F811
    stack["broker"].fail_next = "unknown"
    results = stack["oms"].submit_bracket(bracket())
    assert states(stack, results) == [S.SUBMIT_UNKNOWN] * 3
    assert stack["broker"].open_order_ids() == set()
    stack["clock"].advance(__import__("datetime").timedelta(seconds=120))
    stack["oms"].reconcile()
    assert states(stack, results) == [S.NOT_PLACED] * 3


def test_unknown_but_placed_group_is_found_by_reconcile(stack):  # noqa: F811
    stack["broker"].fail_next = "unknown_placed"
    results = stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0))
    stack["oms"].reconcile()
    assert states(stack, results) == [S.ACCEPTED] * 3


def test_broker_rejecting_the_group_rejects_every_leg(stack):  # noqa: F811
    stack["broker"].fail_next = "reject"
    assert states(stack, stack["oms"].submit_bracket(bracket())) == [S.REJECTED] * 3


def test_reconcile_is_clean_with_held_exits(stack):  # noqa: F811
    stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0))
    assert stack["oms"].reconcile().clean


def test_state_survives_a_restart(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket())
    from quantlab.brokers.paper import PaperBroker

    fresh = PaperBroker(stack["tmp"] / "paper.json", stack["quotes"], now=stack["clock"].now)
    stack["quotes"].px["SPY"] = 44.0
    fresh.events()
    stack["oms"].process_events()
    assert states(stack, results)[1:] == [S.FILLED, S.CANCELLED]


def test_kill_switch_cancel_all_clears_the_group(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0))
    outcome = stack["oms"].cancel_all(reason="test")
    assert outcome.complete
    assert states(stack, results) == [S.CANCELLED] * 3


def test_kill_switch_cancels_the_entry_before_its_exits(stack):  # noqa: F811
    """Review M1: the market reaching the entry during cancel_all must not leave an unprotected position."""
    results = stack["oms"].submit_bracket(bracket(limit_price=49.0, stop=45.0))
    stack["quotes"].px["SPY"] = 48.0  # the entry would fill on the next match
    outcome = stack["oms"].cancel_all(reason="test")
    assert outcome.complete
    assert states(stack, results) == [S.CANCELLED] * 3
    assert holding(stack) == 0
    assert list(outcome.results.values()) == ["CANCELLED"] * 3


def test_a_bracket_cannot_be_used_to_exit_a_position(stack):  # noqa: F811
    """Review M2: the "exits" of a sell bracket on a long holding would open new, unprotected longs."""
    stack["oms"].submit(req("h", qty=10))
    with pytest.raises(OMSError, match="reduce"):
        stack["oms"].submit_bracket(BracketRequest("s", "SPY", Side.SELL, 10, 55.0, 45.0))
    assert holding(stack) == 10
    assert len(stack["broker"].open_order_ids()) == 0


def test_a_cancelled_stop_no_longer_counts_as_protection(stack):  # noqa: F811
    """Review M3: cancelling stays possible, but later checks must not see the cancelled stop."""
    limits(stack, "require_protective_stop = true\n")
    results = stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0))
    assert stack["oms"].cancel(results[1].order.id) is S.CANCELLED
    assert stack["oms"].modify(results[0].order.id, limit_price=41.0).status == "refused"


def test_stop_distance_applies_to_oco_stops(stack):  # noqa: F811
    """Review N1."""
    stack["oms"].submit(req("h", qty=10))
    limits(stack, "max_stop_loss_fraction = 0.05\n")
    far = stack["oms"].submit_oco(OcoRequest("far", "SPY", Side.SELL, 10, 1.0, 60.0))
    assert states(stack, far) == [S.RISK_REJECTED] * 2
    near = stack["oms"].submit_oco(OcoRequest("near", "SPY", Side.SELL, 10, 48.0, 60.0))
    assert states(stack, near) == [S.ACCEPTED] * 2


def test_stop_on_the_wrong_side_of_the_market_is_refused(stack):  # noqa: F811
    """Review N2: a marketable limit entry with its stop above the market would stop out at once."""
    stack["quotes"].px["SPY"] = 44.0
    with pytest.raises(OMSError, match="wrong side"):
        stack["oms"].submit_bracket(bracket(limit_price=50.0, stop=45.0, target=60.0))


def test_a_stop_cannot_be_moved_through_the_market(stack):  # noqa: F811
    """Review N2."""
    results = stack["oms"].submit_bracket(bracket())
    with pytest.raises(OMSError, match="wrong side"):
        stack["oms"].modify(results[1].order.id, stop_price=80.0)


def test_ibkr_adapter_has_no_linked_order_support():
    from quantlab.brokers.ibkr import IBKRPaperBroker

    assert not getattr(IBKRPaperBroker, "supports_linked_orders", False)


def test_protective_stop_is_judged_by_the_position_not_other_orders(stack):  # noqa: F811
    """Re-review F1: another working order must not turn a protective stop into a new entry."""
    stack["oms"].submit(req("h", qty=10))
    limits(stack, "max_stop_loss_fraction = 0.2\n")
    stack["oms"].submit(OrderRequest("other", "SPY", Side.BUY, 1, OrderType.LIMIT, 30.0))
    placed = stack["oms"].submit_oco(OcoRequest("o", "SPY", Side.SELL, 10, 47.0, 60.0))
    assert states(stack, placed) == [S.ACCEPTED, S.ACCEPTED]
    assert stack["oms"].modify(placed[0].order.id, stop_price=48.0).status == "applied"


def test_retrying_a_key_returns_the_group_even_if_the_market_moved(stack):  # noqa: F811
    """Re-review F2."""
    first = stack["oms"].submit_bracket(bracket())
    price(stack, 46.0)
    again = stack["oms"].submit_bracket(bracket(stop=47.0, target=45.0))
    assert [r.order.id for r in again] == [r.order.id for r in first]
    assert all(r.duplicate for r in again)


def test_entry_stays_between_its_exits_on_modify(stack):  # noqa: F811
    """Re-review F3."""
    results = stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0, target=60.0))
    with pytest.raises(OMSError, match="between"):
        stack["oms"].modify(results[1].order.id, stop_price=45.0)
    with pytest.raises(OMSError, match="between"):
        stack["oms"].modify(results[0].order.id, limit_price=30.0)
    assert stack["oms"].modify(results[0].order.id, limit_price=42.0).status == "applied"


def test_working_orders_the_other_way_block_a_bracket(stack):  # noqa: F811
    """Re-review F4."""
    stack["oms"].submit_bracket(bracket(limit_price=40.0, stop=35.0))
    with pytest.raises(OMSError, match="other way"):
        stack["oms"].submit_bracket(bracket(key="b2"))


def test_cancel_all_survives_a_failing_status_read(stack, monkeypatch):  # noqa: F811
    """Re-review F5."""

    def broken(*args, **kwargs):
        raise RuntimeError("database gone")

    monkeypatch.setattr(stack["oms"], "state", broken)
    assert stack["oms"]._cancel_note("x", OMSError("e")) == "not cancelled: e"


def test_protection_can_be_placed_while_another_order_works(stack):  # noqa: F811
    """Re-review G2."""
    stack["oms"].submit(req("h", qty=10))
    stack["oms"].submit(OrderRequest("other", "SPY", Side.BUY, 1, OrderType.LIMIT, 30.0))
    limits(stack, "require_protective_stop = true\n")
    assert (
        states(stack, stack["oms"].submit_oco(OcoRequest("o", "SPY", Side.SELL, 10, 47.0, 60.0)))
        == [S.ACCEPTED] * 2
    )
    assert stack["oms"].submit(OrderRequest("more", "SPY", Side.BUY, 1)).state is S.RISK_REJECTED


def test_a_refused_bracket_leaves_no_order_rows(stack):  # noqa: F811
    """Re-review G1: the check runs after the entry insert and must roll it back."""
    from sqlalchemy import func, select

    from quantlab.oms.models import Order

    stack["oms"].submit(req("h", qty=10))
    with pytest.raises(OMSError, match="reduce"):
        stack["oms"].submit_bracket(BracketRequest("s", "SPY", Side.SELL, 10, 55.0, 45.0))
    with stack["sessions"]() as s:
        assert s.execute(select(func.count()).select_from(Order)).scalar_one() == 1


def test_oco_protects_an_existing_position(stack):  # noqa: F811
    stack["oms"].submit(req("h", qty=10))
    results = stack["oms"].submit_oco(OcoRequest("o", "SPY", Side.SELL, 10, 45.0, 60.0))
    assert states(stack, results) == [S.ACCEPTED, S.ACCEPTED]
    price(stack, 61.0)
    assert states(stack, results) == [S.CANCELLED, S.FILLED]
    assert holding(stack) == 0


def test_oco_cannot_oversell(stack):  # noqa: F811
    stack["oms"].submit(req("h", qty=5))
    results = stack["oms"].submit_oco(OcoRequest("o", "SPY", Side.SELL, 10, 45.0, 60.0))
    assert states(stack, results) == [S.RISK_REJECTED] * 2


def test_a_later_sell_counts_both_oco_legs(stack):  # noqa: F811
    stack["oms"].submit(req("h", qty=10))
    stack["oms"].submit_oco(OcoRequest("o", "SPY", Side.SELL, 10, 45.0, 60.0))
    assert stack["oms"].submit(req("extra", qty=1, side=Side.SELL)).state is S.RISK_REJECTED


def test_oco_prices_must_make_sense(stack):  # noqa: F811
    with pytest.raises(OMSError, match="wrong way round"):
        stack["oms"].submit_oco(OcoRequest("o", "SPY", Side.SELL, 10, 60.0, 45.0))


def test_quantity_of_linked_orders_cannot_change(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket())
    with pytest.raises(OMSError, match="cannot change"):
        stack["oms"].modify(results[1].order.id, quantity=5)


def test_stop_price_of_an_exit_can_move_through_the_gate(stack):  # noqa: F811
    results = stack["oms"].submit_bracket(bracket())
    assert stack["oms"].modify(results[1].order.id, stop_price=47.0).status == "applied"


def test_other_brokers_refuse_linked_orders(stack, monkeypatch):  # noqa: F811
    monkeypatch.setattr(type(stack["broker"]), "supports_linked_orders", False)
    with pytest.raises(OMSError, match="does not support"):
        stack["oms"].submit_bracket(bracket())


# ---- RISK-005 ----------------------------------------------------------------------------------------
def limits(stack, extra):  # noqa: F811
    stack["limits"].write_text(LIMITS + extra, encoding="utf-8")


def test_policy_is_off_by_default(stack):  # noqa: F811
    assert stack["oms"].submit(req("a")).state is S.FILLED


def test_required_stop_refuses_a_plain_entry_but_passes_a_bracket(stack):  # noqa: F811
    limits(stack, "require_protective_stop = true\n")
    assert stack["oms"].submit(req("a")).state is S.RISK_REJECTED
    assert states(stack, stack["oms"].submit_bracket(bracket())) == [S.FILLED, S.ACCEPTED, S.ACCEPTED]


def test_required_stop_never_blocks_reducing_a_position(stack):  # noqa: F811
    assert stack["oms"].submit(req("a", qty=10)).state is S.FILLED
    limits(stack, "require_protective_stop = true\n")
    assert stack["oms"].submit(req("b", qty=5, side=Side.SELL)).state is S.FILLED


def test_stop_too_far_away_is_refused(stack):  # noqa: F811
    limits(stack, "max_stop_loss_fraction = 0.05\n")
    assert states(stack, stack["oms"].submit_bracket(bracket(stop=40.0))) == [S.RISK_REJECTED] * 3
    assert states(stack, stack["oms"].submit_bracket(bracket(key="b2", stop=48.0)))[0] is S.FILLED


def test_moving_a_stop_too_far_is_refused(stack):  # noqa: F811
    limits(stack, "max_stop_loss_fraction = 0.05\n")
    results = stack["oms"].submit_bracket(bracket(stop=48.0))
    assert stack["oms"].modify(results[1].order.id, stop_price=30.0).status == "refused"


def test_cli_refuses_nonsense_and_reports(tmp_path):
    from typer.testing import CliRunner

    from quantlab.bootstrap import initialize
    from quantlab.cli.main import app

    home = tmp_path / "h"
    initialize(home)
    result = CliRunner().invoke(
        app,
        ["paper", "bracket", "SPY", "sideways", "1", "--key", "k", "--stop-loss", "1", "--take-profit", "2",
         "--home", str(home)],
    )  # fmt: skip
    assert result.exit_code == 1


def test_plain_orders_are_unaffected(stack):  # noqa: F811
    assert stack["oms"].submit(OrderRequest("p", "SPY", Side.BUY, 1)).state is S.FILLED
