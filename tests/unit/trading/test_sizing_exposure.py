"""PORT-003 / PORT-004: exposure report and position sizing (calculators only)."""

import pytest

from quantlab.portfolio import sizing
from quantlab.portfolio.exposure import UNCLASSIFIED, exposure_report
from quantlab.portfolio.sizing import SizingError


def test_exposure_totals_and_groups():
    out = exposure_report({"SPY": 60_000, "XLE": 10_000, "QQQ": -20_000, "ZERO": 0}, 100_000,
                          groups={"SPY": "broad", "QQQ": "broad"})  # fmt: skip
    assert (out["long"], out["short"], out["gross"], out["net"]) == (70_000, 20_000, 90_000, 50_000)
    assert out["gross_fraction"] == pytest.approx(0.9)
    assert [s["symbol"] for s in out["symbols"]] == ["SPY", "QQQ", "XLE"]
    groups = {g["group"]: g for g in out["groups"]}
    assert groups["broad"]["net_fraction"] == pytest.approx(0.4)
    assert groups[UNCLASSIFIED]["long"] == 10_000


def test_exposure_needs_positive_equity():
    with pytest.raises(ValueError, match="equity"):
        exposure_report({"SPY": 1}, 0)


def test_percent_of_equity_rounds_down():
    p = sizing.percent_of_equity(0.1, 33.0, 100_000)
    assert p.quantity == 303
    assert p.notional == pytest.approx(9999)


def test_fixed_notional_can_be_fractional():
    assert sizing.fixed_notional(100, 40, 10_000, fractional=True).quantity == pytest.approx(2.5)
    assert sizing.fixed_notional(100, 40, 10_000).quantity == 2


def test_volatility_target():
    p = sizing.volatility_target(0.10, 0.20, 100, 100_000)
    assert p.quantity == 500  # 50 % of equity at twice the target volatility


def test_atr_and_budget_lose_the_intended_amount():
    p = sizing.atr_risk(0.01, 2.0, 2.0, 100, 100_000)
    assert p.quantity * 2.0 * 2.0 == pytest.approx(1000)
    assert sizing.risk_budget(500, 5, 100, 100_000).quantity == 100


def test_kelly_formula_fraction_and_cap():
    # win 60 %, payoff 1: full Kelly 0.2, quarter Kelly 0.05
    assert sizing.capped_kelly(0.6, 1.0, 100, 100_000).fraction_of_equity == pytest.approx(0.05)
    capped = sizing.capped_kelly(0.9, 3.0, 100, 100_000, kelly_fraction=1.0, cap=0.2)
    assert capped.fraction_of_equity == pytest.approx(0.2)
    assert "capped" in capped.note


def test_negative_edge_sizes_to_zero():
    p = sizing.capped_kelly(0.4, 1.0, 100, 100_000)
    assert p.quantity == 0
    assert "no positive edge" in p.note


def test_every_model_respects_max_fraction():
    assert sizing.percent_of_equity(0.9, 10, 1000, max_fraction=0.5).fraction_of_equity == pytest.approx(0.5)
    assert sizing.volatility_target(0.5, 0.1, 10, 1000, max_fraction=1.0).fraction_of_equity == pytest.approx(
        1.0
    )


@pytest.mark.parametrize(
    "call",
    [
        lambda: sizing.percent_of_equity(0.1, 0, 1000),
        lambda: sizing.percent_of_equity(float("nan"), 10, 1000),
        lambda: sizing.fixed_quantity(-1, 10, 1000),
        lambda: sizing.capped_kelly(1.5, 1, 10, 1000),
    ],
)
def test_invalid_inputs_are_refused(call):
    with pytest.raises(SizingError):
        call()


def test_size_command_never_needs_an_account():
    from typer.testing import CliRunner

    from quantlab.cli.main import app

    runner = CliRunner()
    args = ["paper", "size", "percent_of_equity", "--price", "100", "--equity", "10000", "-a", "fraction=0.1"]
    ok = runner.invoke(app, args)
    assert ok.exit_code == 0 and "10 shares" in ok.output
    assert runner.invoke(app, ["paper", "size", "magic", "--price", "1", "--equity", "1"]).exit_code == 1
    bad = ["paper", "size", "capped_kelly", "--price", "1", "--equity", "1", "-a", "bad=1"]
    assert runner.invoke(app, bad).exit_code == 1


def test_exposure_and_stress_commands_on_an_empty_book(tmp_path):
    from typer.testing import CliRunner

    from quantlab.bootstrap import initialize
    from quantlab.cli.main import app

    runner = CliRunner()
    home = tmp_path / "h"
    initialize(home)
    out = runner.invoke(app, ["paper", "exposure", "--home", str(home)])
    assert out.exit_code == 0 and "gross 0.0%" in out.output
    stressed = runner.invoke(app, ["paper", "stress", "--home", str(home), "-s", "crash:*=-0.2"])
    assert stressed.exit_code == 0 and "crash" in stressed.output
    assert runner.invoke(app, ["paper", "stress", "--home", str(home), "-s", "nocolon"]).exit_code == 1
