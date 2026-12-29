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
