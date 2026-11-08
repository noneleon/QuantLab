"""BT-009 / PORT-005 / RISK-007: allocation, combination, VaR and stress tests. Synthetic series only."""

import math
from datetime import UTC, datetime, timedelta

import numpy as np
import pytest

from quantlab.analytics.metrics import MetricsError
from quantlab.analytics.portfolio import (
    allocation_weights,
    combine_runs,
    risk_contributions,
    stress_test,
    value_at_risk,
    worst_windows,
)


def _matrix(seed=1, n=500, vols=(0.01, 0.02, 0.04)):
    rng = np.random.default_rng(seed)
    return rng.normal(0.0002, 1, (n, len(vols))) * np.array(vols)


def _run(run_id, returns, start=datetime(2024, 1, 1, 21, tzinfo=UTC)):
    value = 1000.0
    equity = [[start.isoformat(), value]]
    for i, r in enumerate(returns, 1):
        value *= 1 + r
        equity.append([(start + timedelta(days=i)).isoformat(), value])
    return {"id": run_id, "label": run_id, "equity": equity}


@pytest.mark.parametrize("method", ["equal", "inverse_vol", "min_variance", "risk_parity"])
def test_weights_are_long_only_and_sum_to_one(method):
    w = allocation_weights(_matrix(), method)
    assert w.sum() == pytest.approx(1)
    assert (w >= 0).all()


def test_inverse_vol_matches_closed_form():
    m = _matrix()
    expected = 1 / m.std(axis=0, ddof=1)
    assert allocation_weights(m, "inverse_vol") == pytest.approx(expected / expected.sum(), rel=1e-6)


def test_min_variance_matches_the_analytic_two_asset_solution():
    m = _matrix(vols=(0.01, 0.03))
    c = np.cov(m, rowvar=False)
    w1 = (c[1, 1] - c[0, 1]) / (c[0, 0] + c[1, 1] - 2 * c[0, 1])
    assert allocation_weights(m, "min_variance")[0] == pytest.approx(w1, abs=1e-4)


def test_risk_parity_equalises_risk_contributions():
    m = _matrix()
    w = allocation_weights(m, "risk_parity")
    assert risk_contributions(m, w) == pytest.approx([1 / 3] * 3, abs=1e-4)


def test_max_weight_caps_and_redistributes():
    w = allocation_weights(_matrix(), "inverse_vol", max_weight=0.4)
    assert w.max() <= 0.4 + 1e-9
    assert w.sum() == pytest.approx(1)


def test_impossible_cap_and_unknown_method_are_refused():
    with pytest.raises(MetricsError, match="cannot sum"):
        allocation_weights(_matrix(), "equal", max_weight=0.2)
    with pytest.raises(MetricsError, match="unknown"):
        allocation_weights(_matrix(), "magic")


def test_var_and_es_of_a_normal_sample():
    r = np.random.default_rng(3).normal(0, 0.01, 200_000)
    out = value_at_risk(r.tolist(), level=0.95)
    assert out["historical_var"] == pytest.approx(0.01 * 1.6449, rel=0.01)
    assert out["normal_var"] == pytest.approx(0.01 * 1.6449, rel=0.01)
    assert out["normal_es"] == pytest.approx(0.01 * 2.0627, rel=0.01)
    assert out["historical_es"] == pytest.approx(0.01 * 2.0627, rel=0.01)


def test_stress_test_uses_symbol_shock_then_default():
    out = stress_test(
        {"SPY": 50_000, "QQQ": -10_000, "TLT": 20_000}, 100_000, {"crash": {"*": -0.1, "TLT": 0.05}}
    )[0]
    assert out["by_symbol"] == pytest.approx({"SPY": -5000, "QQQ": 1000, "TLT": 1000})
    assert out["pnl"] == pytest.approx(-3000)
    assert out["pnl_fraction"] == pytest.approx(-0.03)


def test_stress_test_refuses_impossible_shock():
    with pytest.raises(MetricsError, match="100%"):
        stress_test({"SPY": 1}, 1, {"x": {"*": -1.5}})


def test_worst_windows_do_not_overlap_and_find_the_crash():
    start = datetime(2024, 1, 1, tzinfo=UTC).date()
    days = [start + timedelta(days=i) for i in range(30)]
    r = [0.001] * 30
    r[10:13] = [-0.05, -0.05, -0.05]
    out = worst_windows(days, r, window=3, top=2)
    assert out[0]["start"] == days[10].isoformat()
    assert out[0]["return"] == pytest.approx(0.95**3 - 1)
    assert len(out) == 1  # no other negative window


def test_combination_of_identical_runs_equals_the_run():
    r = _matrix(vols=(0.01,))[:60, 0].tolist()
    out = combine_runs([_run("a", r), _run("b", r)], initial_capital=1000)
    expected = 1000 * float(np.prod(1 + np.array(r)))
    assert out["equity"][-1][1] == pytest.approx(expected)


def test_daily_rebalance_compounds_the_weighted_return():
    m = _matrix(vols=(0.01, 0.02))[:40]
    out = combine_runs([_run("a", m[:, 0].tolist()), _run("b", m[:, 1].tolist())],
                       weights=[0.25, 0.75], rebalance_days=1, initial_capital=1.0)  # fmt: skip
    expected = float(np.prod(1 + 0.25 * m[:, 0] + 0.75 * m[:, 1]))
    assert out["equity"][-1][1] == pytest.approx(expected)
    assert out["weights_basis"] == "fixed"


def test_buy_and_hold_is_the_weighted_sum_of_growth():
    m = _matrix(vols=(0.01, 0.02))[:40]
    out = combine_runs([_run("a", m[:, 0].tolist()), _run("b", m[:, 1].tolist())],
                       weights=[0.5, 0.5], rebalance_days=None, initial_capital=1.0)  # fmt: skip
    assert out["equity"][-1][1] == pytest.approx(
        float(0.5 * np.prod(1 + m[:, 0]) + 0.5 * np.prod(1 + m[:, 1]))
    )


def test_only_common_dates_are_used():
    r = [0.01] * 30
    late = _run("b", r[:20], start=datetime(2024, 1, 11, 21, tzinfo=UTC))
    out = combine_runs([_run("a", r), late], initial_capital=1.0)
    assert out["equity"][0][0] == "2024-01-11"
    assert out["equity"][-1][0] == "2024-01-31"


def test_in_sample_weights_are_labelled():
    m = _matrix(vols=(0.01, 0.02))[:60]
    runs = [_run("a", m[:, 0].tolist()), _run("b", m[:, 1].tolist())]
    out = combine_runs(runs, method="inverse_vol")
    assert out["weights_basis"] == "in-sample"
    assert any("in-sample" in x for x in out["limitations"])


def test_point_in_time_weights_never_see_the_future():
    m = _matrix(n=200, vols=(0.01, 0.02)).copy()
    runs = [_run("a", m[:, 0].tolist()), _run("b", m[:, 1].tolist())]
    base = combine_runs(runs, method="inverse_vol", lookback=30, rebalance_days=20)
    m2 = m.copy()
    m2[150:, 1] *= 8  # the future changes
    changed = combine_runs([_run("a", m2[:, 0].tolist()), _run("b", m2[:, 1].tolist())],
                           method="inverse_vol", lookback=30, rebalance_days=20)  # fmt: skip
    before = [row for row in base["rebalances"] if row[0] <= base["equity"][150][0]]
    assert before == changed["rebalances"][: len(before)]
    assert base["weights_basis"] == "point-in-time"
    assert base["rebalances"][0][1:] == [0.5, 0.5]  # equal weight until history exists


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"weights": [0.9, 0.9]}, "summing"),
        ({"weights": [1.0]}, "summing"),
        ({"rebalance_days": 0}, "rebalance"),
        ({"lookback": 2}, "lookback"),
        ({"initial_capital": 0}, "capital"),
    ],
)
def test_invalid_portfolio_inputs(kwargs, match):
    r = [0.001] * 20
    with pytest.raises(MetricsError, match=match):
        combine_runs([_run("a", r), _run("b", r)], **kwargs)


def test_too_few_common_dates_is_clear():
    with pytest.raises(MetricsError, match="share only"):
        combine_runs([_run("a", [0.01] * 3), _run("b", [0.01] * 3)])


def test_result_is_json_safe():
    m = _matrix(vols=(0.01, 0.02))[:30]
    out = combine_runs([_run("a", m[:, 0].tolist()), _run("b", m[:, 1].tolist())])
    assert math.isfinite(out["metrics"]["total_return"])
    assert all(isinstance(x, float) for x in out["weights"])
