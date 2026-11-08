"""Multi-strategy portfolios and portfolio risk (BT-009, PORT-005, RISK-007). Pure functions.

LEAN runs one algorithm per process, so a multi-strategy portfolio is built from the recorded daily equity of
its runs: capital is split across runs on the dates they all cover. This approximates running them together:
strategies cannot net orders against each other, and cash and margin are not shared.

Weights are estimated on the same returns they are applied to unless ``lookback`` is given, in which case each
rebalance uses only earlier returns. In-sample weights flatter the result; the output states which was used.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, time
from typing import Any, Literal

import numpy as np

from quantlab.analytics.comparison import _points
from quantlab.analytics.metrics import MetricsError, daily_series, equity_metrics, simple_returns

Method = Literal["equal", "inverse_vol", "min_variance", "risk_parity"]
METHODS: tuple[str, ...] = ("equal", "inverse_vol", "min_variance", "risk_parity")
_MIN_OBSERVATIONS = 5
_RIDGE = 1e-10


def _validated(matrix: np.ndarray) -> np.ndarray:
    if matrix.ndim != 2 or matrix.shape[1] < 1 or matrix.shape[0] < _MIN_OBSERVATIONS:
        raise MetricsError(f"need at least {_MIN_OBSERVATIONS} return observations per asset")
    if not np.isfinite(matrix).all():
        raise MetricsError("returns must be finite")
    return matrix


def _cap(weights: np.ndarray, max_weight: float) -> np.ndarray:
    """Clip to ``max_weight`` and hand the excess to the uncapped assets in proportion to their weights."""
    n = len(weights)
    if not 0 < max_weight <= 1:
        raise MetricsError("max_weight must be in (0, 1]")
    if max_weight * n < 1 - 1e-12:
        raise MetricsError(f"max_weight {max_weight} cannot sum to 100% over {n} assets")
    out = weights / weights.sum()
    for _ in range(n + 1):
        over = out > max_weight + 1e-12
        if not over.any():
            break
        excess = float((out[over] - max_weight).sum())
        out[over] = max_weight
        free = out < max_weight - 1e-12
        base = out[free].sum()
        out[free] += excess * (out[free] / base if base > 0 else 1 / free.sum())
    return np.asarray(out, dtype=float)


def _min_variance(cov: np.ndarray, steps: int = 5000) -> np.ndarray:
    """Long-only minimum variance by exponentiated gradient (stays on the simplex, needs no solver)."""
    n = cov.shape[0]
    w = np.full(n, 1 / n)
    scale = float(np.abs(cov).max()) or 1.0
    for _ in range(steps):
        gradient = cov @ w / scale
        step = np.exp(-0.5 * (gradient - gradient.min()))
        new = w * step
        new /= new.sum()
        if np.abs(new - w).max() < 1e-12:
            return np.asarray(new, dtype=float)
        w = new
    return w


def _risk_parity(cov: np.ndarray, steps: int = 5000) -> np.ndarray:
    """Equal risk contribution: w_i (cov w)_i is constant at the fixed point of this damped update."""
    n = cov.shape[0]
    w = 1 / np.sqrt(np.clip(np.diag(cov), _RIDGE, None))
    w /= w.sum()
    for _ in range(steps):
        marginal = np.clip(cov @ w, _RIDGE, None)
        new = np.sqrt(w / marginal)
        new /= new.sum()
        if np.abs(new - w).max() < 1e-12 * n:
            return np.asarray(new, dtype=float)
        w = new
    return np.asarray(w, dtype=float)


def allocation_weights(returns: np.ndarray, method: str, *, max_weight: float = 1.0) -> np.ndarray:
    """Long-only weights summing to 1. ``returns``: observations x assets."""
    matrix = _validated(np.asarray(returns, dtype=float))
    n = matrix.shape[1]
    if method not in METHODS:
        raise MetricsError(f"unknown allocation method {method!r} (allowed: {', '.join(METHODS)})")
    cov = np.atleast_2d(np.cov(matrix, rowvar=False)) + np.eye(n) * _RIDGE
    if method == "equal":
        weights = np.full(n, 1 / n)
    elif method == "inverse_vol":
        weights = 1 / np.sqrt(np.diag(cov))
    elif method == "min_variance":
        weights = _min_variance(cov)
    else:
        weights = _risk_parity(cov)
    return _cap(np.asarray(weights, dtype=float), max_weight)


def risk_contributions(returns: np.ndarray, weights: np.ndarray) -> np.ndarray:
    """Fraction of portfolio variance from each asset; sums to 1."""
    cov = np.atleast_2d(np.cov(_validated(np.asarray(returns, dtype=float)), rowvar=False))
    total = float(weights @ cov @ weights)
    if total <= 0:
        return np.full(len(weights), 1 / len(weights))
    return np.asarray(weights * (cov @ weights) / total)


def value_at_risk(returns: Sequence[float], *, level: float = 0.95) -> dict[str, float]:
    """One-period historical and normal VaR / ES, as positive loss fractions."""
    if not 0.5 < level < 1:
        raise MetricsError("level must be between 0.5 and 1")
    r = np.asarray(returns, dtype=float)
    if len(r) < _MIN_OBSERVATIONS or not np.isfinite(r).all():
        raise MetricsError(f"need at least {_MIN_OBSERVATIONS} finite returns")
    cutoff = float(np.quantile(r, 1 - level))
    tail = r[r <= cutoff]
    z = _normal_quantile(level)
    mean, sd = float(r.mean()), float(r.std(ddof=1))
    density = math.exp(-0.5 * z * z) / math.sqrt(2 * math.pi)
    return {
        "level": level,
        "historical_var": max(0.0, -cutoff),
        "historical_es": max(0.0, -float(tail.mean())),
        "normal_var": max(0.0, z * sd - mean),
        "normal_es": max(0.0, sd * density / (1 - level) - mean),
    }


def _normal_quantile(p: float) -> float:
    low, high = -10.0, 10.0
    for _ in range(100):
        mid = (low + high) / 2
        if 0.5 * (1 + math.erf(mid / math.sqrt(2))) < p:
            low = mid
        else:
            high = mid
    return (low + high) / 2


def stress_test(
    positions: Mapping[str, float],
    equity: float,
    scenarios: Mapping[str, Mapping[str, float]],
) -> list[dict[str, Any]]:
    """P&L of instantaneous price shocks. ``positions``: symbol -> signed market value.

    Scenario keys are symbols or ``*`` (every symbol without its own shock). Linear: no gap, liquidity or
    correlation modelling.
    """
    if equity <= 0:
        raise MetricsError("equity must be positive")
    out = []
    for name, shocks in scenarios.items():
        if any(s < -1 for s in shocks.values()):
            raise MetricsError(f"scenario {name!r}: a price cannot fall more than 100%")
        by_symbol = {s: v * float(shocks.get(s, shocks.get("*", 0.0))) for s, v in positions.items()}
        pnl = sum(by_symbol.values())
        out.append(
            {"scenario": name, "pnl": pnl, "pnl_fraction": pnl / equity, "equity_after": equity + pnl,
             "by_symbol": by_symbol}
        )  # fmt: skip
    return out


def worst_windows(
    days: Sequence[date], returns: Sequence[float], window: int = 5, top: int = 3
) -> list[dict[str, Any]]:
    """The worst non-overlapping compounded ``window``-day periods of a return series (historical stress)."""
    r = np.asarray(returns, dtype=float)
    if window < 1 or len(r) < window:
        return []
    log = np.log1p(r)
    rolling = np.convolve(log, np.ones(window), mode="valid")
    used = np.zeros(len(r), dtype=bool)
    found: list[dict[str, Any]] = []
    for start in np.argsort(rolling):
        end = int(start) + window
        if used[int(start) : end].any():
            continue
        if rolling[start] >= 0:
            break
        used[int(start) : end] = True
        found.append({"start": days[int(start)].isoformat(), "end": days[end - 1].isoformat(),
                      "return": float(math.expm1(rolling[start]))})  # fmt: skip
        if len(found) == top:
            break
    return found


def _align(runs: Sequence[Mapping[str, Any]]) -> tuple[list[date], np.ndarray]:
    series = []
    for run in runs:
        daily = dict(daily_series(_points(run["equity"])))
        if len(daily) < 2:
            raise MetricsError(f"run {run['id']} has fewer than two daily equity observations")
        series.append(daily)
    common = sorted(set.intersection(*(set(s) for s in series)))
    if len(common) < _MIN_OBSERVATIONS + 1:
        raise MetricsError(
            f"the runs share only {len(common)} dates; at least {_MIN_OBSERVATIONS + 1} are needed"
        )
    columns = [simple_returns([s[d] for d in common]) for s in series]
    return common, np.array(columns).T


def combine_runs(
    runs: Sequence[Mapping[str, Any]],
    *,
    method: str = "equal",
    weights: Sequence[float] | None = None,
    max_weight: float = 1.0,
    rebalance_days: int | None = 21,
    lookback: int | None = None,
    initial_capital: float = 100_000.0,
    var_level: float = 0.95,
) -> dict[str, Any]:
    """Combine runs into one portfolio on their common dates.

    ``weights`` fixes the allocation (``method`` is then ignored). ``rebalance_days=None`` is buy and hold.
    ``lookback`` (days) estimates weights point in time; before enough history exists the portfolio is equal
    weight. Without it weights use the whole sample (in-sample, reported in ``weights_basis``).
    """
    if len(runs) < 2:
        raise MetricsError("a portfolio needs at least two runs")
    if rebalance_days is not None and rebalance_days < 1:
        raise MetricsError("rebalance_days must be positive")
    if lookback is not None and (weights is not None or lookback < _MIN_OBSERVATIONS):
        raise MetricsError(
            f"lookback needs a method (not fixed weights) and at least {_MIN_OBSERVATIONS} days"
        )
    if initial_capital <= 0:
        raise MetricsError("initial_capital must be positive")
    days, matrix = _align(runs)
    n = matrix.shape[1]

    if weights is not None:
        fixed = np.asarray(weights, dtype=float)
        if len(fixed) != n or (fixed < 0).any() or not math.isclose(float(fixed.sum()), 1.0, abs_tol=1e-6):
            raise MetricsError(f"weights must be {n} non-negative numbers summing to 1")
        target = fixed
        basis = "fixed"
    elif lookback is None:
        target = allocation_weights(matrix, method, max_weight=max_weight)
        basis = "in-sample"
    else:
        target = np.full(n, 1 / n)
        basis = "point-in-time"

    holdings = target.copy()
    value = 1.0
    path = [value]
    weight_rows: list[list[Any]] = []
    for t, row in enumerate(matrix):
        if rebalance_days is not None and t % rebalance_days == 0:
            if basis == "point-in-time" and t >= lookback:  # type: ignore[operator]
                target = allocation_weights(matrix[t - lookback : t], method, max_weight=max_weight)  # type: ignore[operator]
            holdings = target.copy()
            weight_rows.append([days[t + 1].isoformat(), *map(float, target)])
        grown = holdings * (1 + row)
        step = float(grown.sum())
        value *= step
        path.append(value)
        holdings = grown / step

    portfolio_returns = np.array(simple_returns(path))
    points = [
        (datetime.combine(d, time(21, 0), UTC), initial_capital * v) for d, v in zip(days, path, strict=True)
    ]
    mean_weights = np.mean([row[1:] for row in weight_rows], axis=0) if weight_rows else target
    return {
        "method": "fixed" if weights is not None else method,
        "weights_basis": basis,
        "runs": [{"id": r["id"], "label": r.get("label", r["id"])} for r in runs],
        "weights": [float(x) for x in mean_weights],
        "rebalances": weight_rows,
        "risk_contribution": [float(x) for x in risk_contributions(matrix, np.asarray(mean_weights))],
        "correlation": np.atleast_2d(np.corrcoef(matrix, rowvar=False)).tolist(),
        "equity": [[d.isoformat(), initial_capital * v] for d, v in zip(days, path, strict=True)],
        "metrics": equity_metrics(points).to_dict(),
        "risk": value_at_risk(portfolio_returns.tolist(), level=var_level),
        "worst_periods": worst_windows(days[1:], portfolio_returns.tolist()),
        "limitations": [
            "built from each run's recorded equity: no order netting, no shared cash or margin",
            "transaction costs of rebalancing between strategies are not included",
        ]
        + (
            ["weights estimated on the same period they are evaluated on (in-sample)"]
            if basis == "in-sample"
            else []
        ),
    }
