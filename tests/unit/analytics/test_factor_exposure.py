"""RES-004 factor analysis, RES-005 report rendering, AN-001 exposure from engine output. Synthetic data
only."""

import numpy as np
import pandas as pd
import pytest

from quantlab.analytics.charts import exposure_summary
from quantlab.analytics.research_report import render_research_report
from quantlab.analytics.statistics import StatisticsError, factor_regression, pca_factors
from quantlab.engine.lean.results import _exposure


def _frame(n=2000, seed=4):
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range("2015-01-01", periods=n)
    return idx, pd.DataFrame({"mkt": rng.normal(0, 0.01, n), "size": rng.normal(0, 0.005, n)}, index=idx), rng


def test_regression_recovers_known_betas_and_alpha():
    idx, f, rng = _frame()
    y = pd.Series(0.0004 + 1.2 * f["mkt"] - 0.5 * f["size"] + rng.normal(0, 0.002, len(idx)), index=idx)
    out = factor_regression(y, f)
    assert out["betas"]["mkt"] == pytest.approx(1.2, abs=0.02)
    assert out["betas"]["size"] == pytest.approx(-0.5, abs=0.03)
    assert out["alpha_annualised"] == pytest.approx(0.0004 * 252, abs=0.035)
    assert out["t_stats"]["mkt"] > 50
    assert out["r_squared"] > 0.9


def test_hac_errors_are_wider_under_autocorrelated_residuals():
    idx, _, rng = _frame()
    noise = np.convolve(rng.normal(0, 0.01, len(idx) + 30), np.ones(30) / 30, mode="valid")[: len(idx)]
    x = pd.DataFrame(
        {"f": np.convolve(rng.normal(0, 0.01, len(idx) + 30), np.ones(30) / 30, mode="valid")[: len(idx)]},
        index=idx,
    )
    y = pd.Series(0.5 * x["f"] + noise, index=idx)
    plain = factor_regression(y, x, lags=0)["t_stats"]["f"]
    robust = factor_regression(y, x, lags=30)["t_stats"]["f"]
    assert abs(robust) < abs(plain)


def test_regression_aligns_dates_and_rejects_too_little_data():
    idx, f, rng = _frame(100)
    y = pd.Series(rng.normal(0, 0.01, 100), index=idx)
    assert factor_regression(y.iloc[10:], f.iloc[:90])["observations"] == 80
    with pytest.raises(StatisticsError, match="common observations"):
        factor_regression(y.iloc[:5], f)


def test_pca_finds_the_single_common_factor():
    idx, f, rng = _frame()
    common = f["mkt"].to_numpy()
    r = pd.DataFrame({c: common + rng.normal(0, 0.002, len(idx)) for c in "ABCD"}, index=idx)
    out = pca_factors(r, 2)
    assert out["explained_variance"]["PC1"] > 0.9
    assert (out["loadings"]["PC1"] > 0).all()
    assert abs(np.corrcoef(out["factor_returns"]["PC1"], common)[0, 1]) > 0.99


@pytest.mark.parametrize("n", [0, 5])
def test_pca_validates_components(n):
    _, f, _ = _frame()
    with pytest.raises(StatisticsError, match="n_components"):
        pca_factors(f, n)


def test_exposure_summary_from_engine_points():
    out = exposure_summary([["a", 0.0, 0.0], ["b", 1.0, 0.0], ["c", 0.5, 0.5], ["d", 0.5, 0.0]])
    assert out["average_long"] == pytest.approx(0.5)
    assert out["max_gross"] == pytest.approx(1.0)
    assert out["time_in_market"] == pytest.approx(0.75)
    assert exposure_summary([]) is None


def test_engine_exposure_chart_is_parsed_from_lean_shape():
    charts = {
        "Exposure": {
            "series": {
                "Equity - Long Ratio": {"values": [[1546405200, 0.0], [1546491600, 0.9]]},
                "Equity - Short Ratio": {"values": [[1546405200, 0.0], [1546491600, -0.1]]},
            }
        }
    }
    points = _exposure(charts)
    assert [(p[1], p[2]) for p in points] == [(0.0, 0.0), (0.9, 0.1)]
    assert _exposure({}) == ()


def _render(is_real=False):
    return render_research_report(
        title="<x>",
        meta={"provenance": "sample", "dataset": "d<1>"},
        is_real=is_real,
        growth=[("SPY", [["2020-01-01", 1.0], ["2020-01-02", 1.1]])],
        distributions={"SPY": {"annual_volatility": 0.2, "count": 10}},
        correlation=(["A", "B"], [[1.0, 0.5], [0.5, 1.0]]),
        notes=["n"],
    )


def test_report_is_scriptless_escaped_and_labels_non_real_data():
    html = _render()
    assert "<script" not in html.lower() and "http://" not in html.replace("http://www.w3.org", "")
    assert "<x>" not in html and "&lt;x&gt;" in html
    assert "Not real market data" in html
    assert "<svg" in html


def test_real_data_has_no_warning_banner():
    assert "Not real market data" not in _render(is_real=True)
