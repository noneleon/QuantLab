"""Return statistics for research (RES-004). Pure pandas functions; no QuantLab dependencies.

Conventions match ``quantlab.analytics.metrics``: simple returns by default, sample standard deviation
(n - 1), annualisation by ``periods_per_year`` (252 for daily bars). VaR / expected shortfall are
*historical* (empirical quantiles) and reported as positive loss fractions.
"""

from __future__ import annotations

import math
from typing import Any, Literal

import numpy as np
import pandas as pd


class StatisticsError(ValueError):
    pass


def returns(prices: pd.DataFrame | pd.Series, kind: Literal["simple", "log"] = "simple") -> Any:
    """Period returns of a price series or a wide price frame (rows = time). First row is dropped."""
    if kind not in ("simple", "log"):
        raise StatisticsError("kind must be 'simple' or 'log'")
    if (prices <= 0).to_numpy().any():
        raise StatisticsError("prices must be positive")
    result = np.log(prices / prices.shift(1)) if kind == "log" else prices.pct_change(fill_method=None)
    return result.iloc[1:]


def distribution(series: pd.Series, periods_per_year: int = 252, var_level: float = 0.95) -> dict[str, float]:
    """Moments, quantiles and historical tail risk of one return series (NaNs dropped)."""
    r = pd.Series(series, dtype="float64").dropna()
    if len(r) < 3:
        raise StatisticsError("at least three observations are required")
    if not 0.5 < var_level < 1:
        raise StatisticsError("var_level must be between 0.5 and 1")
    std = float(r.std(ddof=1))
    tail_q = float(r.quantile(1 - var_level))
    tail = r[r <= tail_q]
    return {
        "count": float(len(r)),
        "mean": float(r.mean()),
        "std": std,
        "annual_mean": float(r.mean()) * periods_per_year,
        "annual_volatility": std * math.sqrt(periods_per_year),
        "skew": float(r.skew()),
        "excess_kurtosis": float(r.kurt()),  # pandas: Fisher definition (normal = 0)
        "min": float(r.min()),
        "q01": float(r.quantile(0.01)),
        "q05": float(r.quantile(0.05)),
        "median": float(r.median()),
        "q95": float(r.quantile(0.95)),
        "q99": float(r.quantile(0.99)),
        "max": float(r.max()),
        "positive_fraction": float((r > 0).mean()),
        f"var_{int(var_level * 100)}": -tail_q,
        f"es_{int(var_level * 100)}": -float(tail.mean()),
    }


def correlation(
    frame: pd.DataFrame, method: Literal["pearson", "spearman"] = "pearson", min_periods: int = 20
) -> pd.DataFrame:
    """Pairwise correlation of a wide return frame (pairwise-complete observations)."""
    if method not in ("pearson", "spearman"):
        raise StatisticsError("method must be 'pearson' or 'spearman'")
    return frame.corr(method=method, min_periods=min_periods)


def rolling_volatility(
    series: pd.Series | pd.DataFrame, window: int = 21, periods_per_year: int = 252
) -> Any:
    """Annualised rolling volatility (sample std over ``window`` periods)."""
    if window < 2:
        raise StatisticsError("window must be at least 2")
    return series.rolling(window).std(ddof=1) * math.sqrt(periods_per_year)


def factor_regression(
    asset: pd.Series, factors: pd.DataFrame, periods_per_year: int = 252, lags: int | None = None
) -> dict[str, Any]:
    """OLS of returns on factor returns, with Newey-West (HAC) standard errors. Dates are aligned first."""
    joined = pd.concat([asset.rename("__y__"), factors], axis=1, join="inner").dropna()
    n, k = len(joined), factors.shape[1] + 1
    if factors.shape[1] < 1 or n < k + 10:
        raise StatisticsError(f"need at least one factor and {k + 10} common observations, got {n}")
    y = joined["__y__"].to_numpy(dtype=float)
    x = np.column_stack([np.ones(n), joined[list(factors.columns)].to_numpy(dtype=float)])
    xtx_inv = np.linalg.pinv(x.T @ x)
    beta = xtx_inv @ x.T @ y
    residual = y - x @ beta
    max_lag = int(4 * (n / 100) ** (2 / 9)) if lags is None else lags
    if max_lag < 0:
        raise StatisticsError("lags must not be negative")
    scores = x * residual[:, None]
    meat = scores.T @ scores
    for lag in range(1, max_lag + 1):
        weight = 1 - lag / (max_lag + 1)
        cross = scores[lag:].T @ scores[:-lag]
        meat += weight * (cross + cross.T)
    errors = np.sqrt(np.clip(np.diag(xtx_inv @ meat @ xtx_inv) * n / (n - k), 0, None))
    total = float(((y - y.mean()) ** 2).sum())
    names = ["alpha", *map(str, factors.columns)]
    t_stats = [float(b / e) if e > 0 else None for b, e in zip(beta, errors, strict=True)]
    return {
        "observations": n,
        "alpha_per_period": float(beta[0]),
        "alpha_annualised": float(beta[0]) * periods_per_year,
        "betas": dict(zip(names[1:], map(float, beta[1:]), strict=True)),
        "t_stats": dict(zip(names, t_stats, strict=True)),
        "r_squared": 1 - float((residual**2).sum()) / total if total > 0 else None,
        "hac_lags": max_lag,
    }


def pca_factors(returns_frame: pd.DataFrame, n_components: int = 3) -> dict[str, Any]:
    """Principal components of standardised returns: explained variance, loadings and factor returns."""
    clean = returns_frame.dropna()
    if clean.shape[0] < clean.shape[1] + 2 or clean.shape[1] < 2:
        raise StatisticsError("need at least two assets and more observations than assets")
    if not 1 <= n_components <= clean.shape[1]:
        raise StatisticsError(f"n_components must be between 1 and {clean.shape[1]}")
    deviation = clean.std(ddof=1)
    if (deviation <= 0).any():
        raise StatisticsError("an asset has no variation")
    standard = (clean - clean.mean()) / deviation
    _, singular, components = np.linalg.svd(standard.to_numpy(dtype=float), full_matrices=False)
    # A component's sign is arbitrary: fix it so the loadings sum to a positive number.
    signs = np.sign(components.sum(axis=1))
    signs[signs == 0] = 1
    components = components * signs[:, None]
    variance = singular**2 / (singular**2).sum()
    names = [f"PC{i + 1}" for i in range(n_components)]
    return {
        "explained_variance": dict(zip(names, map(float, variance[:n_components]), strict=True)),
        "loadings": pd.DataFrame(components[:n_components].T, index=clean.columns, columns=names),
        "factor_returns": pd.DataFrame(
            standard.to_numpy(dtype=float) @ components[:n_components].T, index=clean.index, columns=names
        ),
    }
