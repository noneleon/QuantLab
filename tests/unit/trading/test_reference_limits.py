"""RISK-002: optional sector, liquidity and volatility limits. They only tighten and fail closed. Synthetic
quotes."""

import pytest

from quantlab.brokers.base import Side
from tests.unit.trading.test_oms_risk import LIMITS, req, stack  # noqa: F401

REFERENCE = """[symbols.SPY]
sector = "broad"
average_daily_volume = 1000000
annual_volatility = 0.2

[symbols.QQQ]
sector = "broad"
average_daily_volume = 1000000
annual_volatility = 0.3
"""


def _configure(stack, extra, reference=REFERENCE):  # noqa: F811
    stack["limits"].write_text(LIMITS + extra, encoding="utf-8")
    if reference is not None:
        (stack["limits"].parent / "risk_reference.toml").write_text(reference, encoding="utf-8")


def _status(result):
    return result.state.name


def _reasons(stack, order_id):  # noqa: F811
    from sqlalchemy import select

    from quantlab.risk.models import RiskDecision

    with stack["sessions"]() as session:
        rows = list(session.execute(select(RiskDecision).where(RiskDecision.order_id == order_id)).scalars())
    return " | ".join(rows[-1].checks for _ in [0])


def test_without_the_limits_nothing_changes_and_no_file_is_needed(stack):  # noqa: F811
    assert _status(stack["oms"].submit(req("a", qty=10))) == "FILLED"


@pytest.mark.parametrize(
    ("extra", "check"),
    [
        ("max_order_adv_fraction = 0.000001\n", "liquidity"),
        ("max_symbol_annual_volatility = 0.1\n", "volatility"),
        ("max_sector_exposure_fraction = 0.0001\n", "sector exposure"),
    ],
)
def test_each_limit_rejects_when_breached(stack, extra, check):  # noqa: F811
    _configure(stack, extra)
    result = stack["oms"].submit(req("a", qty=10))
    assert _status(result) == "RISK_REJECTED"
    assert check in _reasons(stack, result.order.id)
    assert "sha256" in _reasons(stack, result.order.id)


@pytest.mark.parametrize(
    "extra",
    [
        "max_order_adv_fraction = 0.5\n",
        "max_symbol_annual_volatility = 0.5\n",
        "max_sector_exposure_fraction = 0.45\n",
    ],
)
def test_within_limits_passes(stack, extra):  # noqa: F811
    _configure(stack, extra)
    assert _status(stack["oms"].submit(req("a", qty=10))) == "FILLED"


@pytest.mark.parametrize(
    "extra",
    [
        "max_order_adv_fraction = 0.5\n",
        "max_symbol_annual_volatility = 0.5\n",
        "max_sector_exposure_fraction = 0.45\n",
    ],
)
def test_missing_reference_fails_closed(stack, extra):  # noqa: F811
    _configure(stack, extra, reference=None)
    result = stack["oms"].submit(req("a", qty=10))
    assert _status(result) == "RISK_REJECTED"
    assert "reference data" in _reasons(stack, result.order.id)


def test_unknown_symbol_in_reference_fails_closed(stack):  # noqa: F811
    _configure(
        stack, "max_symbol_annual_volatility = 0.5\n", reference="[symbols.QQQ]\nannual_volatility = 0.1\n"
    )
    assert _status(stack["oms"].submit(req("a", qty=10))) == "RISK_REJECTED"


def test_malformed_reference_rejects(stack):  # noqa: F811
    _configure(stack, "max_order_adv_fraction = 0.5\n", reference="[symbols.SPY]\nsurprise = 1\n")
    assert _status(stack["oms"].submit(req("a", qty=10))) == "RISK_REJECTED"


@pytest.mark.parametrize(
    "text",
    [
        "symbols = 5\n",
        "[symbols.SPY]\naverage_daily_volume = inf\n",
        "[symbols.SPY]\nannual_volatility = nan\n",
    ],
)
def test_broken_reference_values_reject_cleanly_and_allow_reducing(stack, text):  # noqa: F811
    """Review N4 / N5."""
    assert _status(stack["oms"].submit(req("a", qty=10))) == "FILLED"
    _configure(stack, "max_order_adv_fraction = 0.5\n", reference=text)
    assert _status(stack["oms"].submit(req("b", qty=1))) == "RISK_REJECTED"
    assert _status(stack["oms"].submit(req("c", qty=1, side=Side.SELL))) == "FILLED"


def test_reducing_a_position_is_always_allowed(stack):  # noqa: F811
    assert _status(stack["oms"].submit(req("a", qty=20))) == "FILLED"
    _configure(stack, "max_symbol_annual_volatility = 0.01\nmax_order_adv_fraction = 0.0000001\n")
    assert _status(stack["oms"].submit(req("b", qty=5))) == "RISK_REJECTED"
    assert _status(stack["oms"].submit(req("c", qty=5, side=Side.SELL))) == "FILLED"


def test_template_stays_valid():
    from quantlab.risk.limits import RiskLimits

    fields = RiskLimits.model_fields
    assert fields["max_sector_exposure_fraction"].default is None
    assert fields["max_order_adv_fraction"].default is None
    assert fields["max_symbol_annual_volatility"].default is None


def test_sector_exposure_adds_up_other_holdings_of_the_sector(stack):  # noqa: F811
    from quantlab.oms.service import OrderRequest

    stack["quotes"].px["QQQ"] = 50.0
    assert _status(stack["oms"].submit(req("a", qty=20))) == "FILLED"  # 1000 of about 20000 equity
    _configure(stack, "max_sector_exposure_fraction = 0.06\n")
    small = stack["oms"].submit(OrderRequest("b", "QQQ", Side.BUY, 2))
    assert _status(small) == "FILLED"
    big = stack["oms"].submit(OrderRequest("c", "QQQ", Side.BUY, 40))
    assert _status(big) == "RISK_REJECTED"
    assert "sector exposure" in _reasons(stack, big.order.id)
