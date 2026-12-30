"""Alphalens-style cross-sectional factor tearsheet analyzer (Pearson/Spearman IC, IC_IR, quantiles, turnover)."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Mapping, Sequence


def _mean(xs: Sequence[float]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


def _std(xs: Sequence[float]) -> float:
    if len(xs) < 2:
        return 0.0
    m = _mean(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def _ranks(values: Sequence[float]) -> list[float]:
    """Computes average-tie ranks (1-indexed) for Spearman correlation."""
    n = len(values)
    order = sorted(range(n), key=lambda i: values[i])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and values[order[j + 1]] == values[order[i]]:
            j += 1
        avg_rank = 0.5 * (i + j) + 1.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg_rank
        i = j + 1
    return ranks


def pearson_corr(a: Sequence[float], b: Sequence[float]) -> float:
    n = min(len(a), len(b))
    if n < 3:
        return 0.0
    xa, xb = a[:n], b[:n]
    ma, mb = _mean(xa), _mean(xb)
    num = sum((xa[i] - ma) * (xb[i] - mb) for i in range(n))
    da = sum((xa[i] - ma) ** 2 for i in range(n))
    db = sum((xb[i] - mb) ** 2 for i in range(n))
    den = math.sqrt(da * db)
    return max(-1.0, min(1.0, num / den)) if den > 1e-15 else 0.0


def spearman_rank_corr(a: Sequence[float], b: Sequence[float]) -> float:
    n = min(len(a), len(b))
    if n < 3:
        return 0.0
    return pearson_corr(_ranks(a[:n]), _ranks(b[:n]))


@dataclass
class PeriodICStats:
    period: int
    mean_pearson_ic: float
    mean_rank_ic: float
    ic_std: float
    ic_ir: float
    t_stat: float
    hit_rate_pct: float
    rank_ic_series: list[float] = field(default_factory=list)
    quantile_mean_returns: list[float] = field(default_factory=list)
    long_short_mean_return: float = 0.0
    long_short_cumulative: list[float] = field(default_factory=list)
    mean_turnover: float = 0.0


@dataclass
class FactorTearsheet:
    periods: list[int]
    quantiles: int
    observations: int
    factor_autocorr_lag1: float
    by_period: dict[int, PeriodICStats]

    def summary_table(self) -> list[dict[str, float]]:
        rows: list[dict[str, float]] = []
        for p in self.periods:
            st = self.by_period[p]
            rows.append(
                {
                    "period": float(p),
                    "mean_pearson_ic": round(st.mean_pearson_ic, 6),
                    "mean_rank_ic": round(st.mean_rank_ic, 6),
                    "ic_ir": round(st.ic_ir, 4),
                    "t_stat": round(st.t_stat, 4),
                    "hit_rate_pct": round(st.hit_rate_pct, 2),
                    "long_short_mean_ret": round(st.long_short_mean_return, 6),
                    "mean_turnover": round(st.mean_turnover, 4),
                }
            )
        return rows


def analyze_factor(
    factor_panel: Mapping[str, Sequence[float]],
    price_panel: Mapping[str, Sequence[float]],
    periods: Sequence[int] = (1, 5, 10, 20),
    quantiles: int = 5,
) -> FactorTearsheet:
    """Computes Alphalens-style cross-sectional factor analytics across aligned symbol panels.

    Args:
        factor_panel: Mapping `{symbol: [f_0, f_1, ..., f_{T-1}]}`.
        price_panel: Mapping `{symbol: [p_0, p_1, ..., p_{T-1}]}`.
        periods: Forward return horizons in bars (default `(1, 5, 10, 20)`).
        quantiles: Number of cross-sectional quantile buckets (`>= 2`).
    """
    symbols = sorted(set(factor_panel.keys()) & set(price_panel.keys()))
    if len(symbols) < max(3, quantiles):
        raise ValueError(
            f"Need at least {max(3, quantiles)} overlapping symbols, got {len(symbols)}"
        )
    t_len = min(
        min(len(factor_panel[s]), len(price_panel[s])) for s in symbols
    )
    if t_len < 4:
        raise ValueError("Need at least 4 aligned timestamps")
    q_count = max(2, int(quantiles))
    horizon_list = [max(1, int(p)) for p in periods]

    # Factor lag-1 rank autocorrelation across cross-sections
    autocorrs: list[float] = []
    for t in range(1, t_len):
        prev_f = [float(factor_panel[s][t - 1]) for s in symbols]
        cur_f = [float(factor_panel[s][t]) for s in symbols]
        if all(math.isfinite(x) for x in prev_f) and all(math.isfinite(x) for x in cur_f):
            autocorrs.append(spearman_rank_corr(prev_f, cur_f))

    by_period: dict[int, PeriodICStats] = {}
    for h in horizon_list:
        pearson_ics: list[float] = []
        rank_ics: list[float] = []
        q_ret_buckets: list[list[float]] = [[] for _ in range(q_count)]
        ls_rets: list[float] = []
        turnovers: list[float] = []
        prev_top: set[str] | None = None
        prev_bot: set[str] | None = None

        for t in range(0, t_len - h):
            f_vals: list[float] = []
            r_vals: list[float] = []
            sym_list: list[str] = []
            for s in symbols:
                fv = float(factor_panel[s][t])
                p0 = float(price_panel[s][t])
                p1 = float(price_panel[s][t + h])
                if not (math.isfinite(fv) and math.isfinite(p0) and math.isfinite(p1) and p0 > 0.0):
                    continue
                f_vals.append(fv)
                r_vals.append((p1 - p0) / p0)
                sym_list.append(s)

            if len(f_vals) < max(3, q_count):
                continue

            pearson_ics.append(pearson_corr(f_vals, r_vals))
            rank_ics.append(spearman_rank_corr(f_vals, r_vals))

            order = sorted(range(len(f_vals)), key=lambda i: f_vals[i])
            n_obs = len(order)
            bucket_means: list[float] = []
            top_set: set[str] = set()
            bot_set: set[str] = set()
            for q in range(q_count):
                lo = (q * n_obs) // q_count
                hi = ((q + 1) * n_obs) // q_count
                members = order[lo:hi] if hi > lo else [order[min(lo, n_obs - 1)]]
                m_ret = _mean([r_vals[idx] for idx in members])
                q_ret_buckets[q].append(m_ret)
                bucket_means.append(m_ret)
                if q == 0:
                    bot_set = {sym_list[idx] for idx in members}
                if q == q_count - 1:
                    top_set = {sym_list[idx] for idx in members}

            ls_rets.append(bucket_means[-1] - bucket_means[0])
            if t % h == 0:
                if prev_top is not None and prev_bot is not None:
                    top_to = 1.0 - len(top_set & prev_top) / max(1, len(top_set))
                    bot_to = 1.0 - len(bot_set & prev_bot) / max(1, len(bot_set))
                    turnovers.append(0.5 * (top_to + bot_to))
                prev_top = top_set
                prev_bot = bot_set

        mean_ric = _mean(rank_ics)
        std_ric = _std(rank_ics)
        ic_ir = (mean_ric / std_ric) if std_ric > 1e-12 else 0.0
        t_stat = ic_ir * math.sqrt(len(rank_ics)) if len(rank_ics) > 1 else 0.0
        hit_rate = (
            100.0 * sum(1 for x in rank_ics if x > 0.0) / len(rank_ics)
            if rank_ics
            else 0.0
        )
        cum = 1.0
        ls_cum: list[float] = []
        for r in ls_rets:
            cum *= 1.0 + r
            ls_cum.append(cum)

        by_period[h] = PeriodICStats(
            period=h,
            mean_pearson_ic=_mean(pearson_ics),
            mean_rank_ic=mean_ric,
            ic_std=std_ric,
            ic_ir=ic_ir,
            t_stat=t_stat,
            hit_rate_pct=hit_rate,
            rank_ic_series=rank_ics,
            quantile_mean_returns=[_mean(b) for b in q_ret_buckets],
            long_short_mean_return=_mean(ls_rets),
            long_short_cumulative=ls_cum,
            mean_turnover=_mean(turnovers),
        )

    return FactorTearsheet(
        periods=horizon_list,
        quantiles=q_count,
        observations=t_len,
        factor_autocorr_lag1=_mean(autocorrs),
        by_period=by_period,
    )


def _median(xs: Sequence[float]) -> float:
    if not xs:
        return 0.0
    s = sorted(xs)
    m = len(s) // 2
    return s[m] if len(s) % 2 == 1 else 0.5 * (s[m - 1] + s[m])


def winsorize_cross_section(
    values: Sequence[float],
    mode: str = "mad",
    k: float = 3.5,
    lo: float = 0.025,
    hi: float = 0.975,
) -> list[float]:
    """Clips cross-sectional outliers via MAD or empirical quantiles."""
    valid = [float(v) for v in values if math.isfinite(float(v))]
    if len(valid) < 3 or mode == "none":
        return [float(v) for v in values]
    if mode == "mad":
        med = _median(valid)
        mad = _median([abs(v - med) for v in valid]) * 1.4826
        if mad <= 1e-12:
            return [float(v) for v in values]
        lb, ub = med - k * mad, med + k * mad
    else:
        s = sorted(valid)
        n = len(s)
        lb = s[min(n - 1, max(0, int(round(lo * (n - 1)))))]
        ub = s[min(n - 1, max(0, int(round(hi * (n - 1)))))]
    return [min(ub, max(lb, float(v))) if math.isfinite(float(v)) else float("nan") for v in values]


def _solve_linear(a: list[list[float]], b: list[float]) -> list[float] | None:
    """Gaussian elimination with partial pivoting for small ridge normal equations."""
    p = len(b)
    mat = [list(a[i]) + [b[i]] for i in range(p)]
    for col in range(p):
        piv = max(range(col, p), key=lambda r: abs(mat[r][col]))
        if abs(mat[piv][col]) < 1e-12:
            return None
        mat[col], mat[piv] = mat[piv], mat[col]
        d = mat[col][col]
        for j in range(col, p + 1):
            mat[col][j] /= d
        for r in range(p):
            if r == col:
                continue
            f = mat[r][col]
            for j in range(col, p + 1):
                mat[r][j] -= f * mat[col][j]
    return [mat[i][p] for i in range(p)]


def neutralize_factor_cross_section(
    f_vals: Sequence[float],
    design_rows: Sequence[Sequence[float]],
    ridge_lambda: float = 1e-4,
) -> list[float]:
    """Residualizes factor exposures via ridge OLS: f_perp = f - X (X^T X + lambda I)^-1 X^T f."""
    n = len(f_vals)
    if n < 3 or len(design_rows) != n or not design_rows[0]:
        return [float(v) for v in f_vals]
    p = len(design_rows[0])
    if n <= p:
        return [float(v) for v in f_vals]
    xtx = [[0.0] * p for _ in range(p)]
    xty = [0.0] * p
    for i in range(n):
        row = design_rows[i]
        yi = float(f_vals[i])
        for j in range(p):
            xty[j] += row[j] * yi
            for k in range(p):
                xtx[j][k] += row[j] * row[k]
    for j in range(p):
        xtx[j][j] += max(ridge_lambda, 1e-8)
    beta = _solve_linear(xtx, xty)
    if beta is None:
        return [float(v) for v in f_vals]
    return [
        float(f_vals[i]) - sum(design_rows[i][j] * beta[j] for j in range(p))
        for i in range(n)
    ]


def combine_factors(
    factor_panels: Mapping[str, Mapping[str, Sequence[float]]],
    weights: Mapping[str, float] | None = None,
    rank_average: bool = False,
) -> dict[str, list[float]]:
    """Combines multiple cross-sectionally standardized factor panels into a composite alpha."""
    names = sorted(factor_panels.keys())
    if not names:
        return {}
    syms = sorted(set.intersection(*(set(factor_panels[n].keys()) for n in names)))
    if not syms:
        return {}
    t_len = min(len(factor_panels[n][s]) for n in names for s in syms)
    ws = {n: (float(weights[n]) if weights and n in weights else 1.0 / len(names)) for n in names}
    out: dict[str, list[float]] = {s: [] for s in syms}
    for t in range(t_len):
        per_name_vals: dict[str, list[float]] = {}
        for n in names:
            col = [float(factor_panels[n][s][t]) for s in syms]
            if rank_average:
                per_name_vals[n] = _ranks([v if math.isfinite(v) else 0.0 for v in col])
            else:
                valid = [v for v in col if math.isfinite(v)]
                m, sd = _mean(valid), _std(valid)
                per_name_vals[n] = [
                    ((v - m) / sd) if (math.isfinite(v) and sd > 1e-12) else float("nan")
                    for v in col
                ]
        for si, s in enumerate(syms):
            acc = 0.0
            wsum = 0.0
            for n in names:
                v = per_name_vals[n][si]
                if math.isfinite(v):
                    acc += ws[n] * v
                    wsum += abs(ws[n])
            out[s].append(acc / wsum if wsum > 1e-12 else float("nan"))
    return out


def fama_macbeth_premium(
    factor_panel: Mapping[str, Sequence[float]],
    price_panel: Mapping[str, Sequence[float]],
    horizon: int = 1,
    lags: int = 4,
) -> dict[str, float]:
    """Computes Fama-MacBeth cross-sectional risk-premium mean, OLS t-stat, and Newey-West t-stat."""
    syms = sorted(set(factor_panel.keys()) & set(price_panel.keys()))
    h = max(1, int(horizon))
    t_len = min(min(len(factor_panel[s]), len(price_panel[s])) for s in syms) if syms else 0
    slopes: list[float] = []
    for t in range(0, max(0, t_len - h)):
        fs, rs = [], []
        for s in syms:
            fv = float(factor_panel[s][t])
            p0 = float(price_panel[s][t])
            p1 = float(price_panel[s][t + h])
            if math.isfinite(fv) and math.isfinite(p0) and math.isfinite(p1) and p0 > 0.0:
                fs.append(fv)
                rs.append((p1 - p0) / p0)
        if len(fs) < 3:
            continue
        mf, mr = _mean(fs), _mean(rs)
        vf = sum((x - mf) ** 2 for x in fs)
        if vf > 1e-12:
            cov = sum((f - mf) * (r - mr) for f, r in zip(fs, rs))
            slopes.append(cov / vf)
    n = len(slopes)
    if n < 2:
        return {"mean_premium": _mean(slopes), "t_stat": 0.0, "newey_west_t_stat": 0.0, "periods": float(n)}
    mean_g = _mean(slopes)
    sd_g = _std(slopes)
    t_stat = mean_g / (sd_g / math.sqrt(n)) if sd_g > 1e-12 else 0.0
    max_lag = min(max(0, int(lags)), n - 1)
    lrv = sum((g - mean_g) ** 2 for g in slopes) / n
    for l in range(1, max_lag + 1):
        gl = sum((slopes[t] - mean_g) * (slopes[t - l] - mean_g) for t in range(l, n)) / n
        w = 1.0 - l / (max_lag + 1.0)
        lrv += 2.0 * w * gl
    nw_se = math.sqrt(max(0.0, lrv) / n)
    nw_t = mean_g / nw_se if nw_se > 1e-12 else t_stat
    return {
        "mean_premium": mean_g,
        "t_stat": t_stat,
        "newey_west_t_stat": nw_t,
        "periods": float(n),
    }

