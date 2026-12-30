"""QuantLab v3.5.0 Programmable Quantitative Research SDK."""

from .cv import CombinatorialPurgedCV, PurgedKFold
from .factors import (
    FactorTearsheet,
    PeriodICStats,
    analyze_factor,
    combine_factors,
    fama_macbeth_premium,
    neutralize_factor_cross_section,
    pearson_corr,
    spearman_rank_corr,
    winsorize_cross_section,
)
from .indicators import batch_ema, batch_rsi, batch_sma, batch_zscore
from .quantbook import QuantBook

__all__ = [
    "QuantBook",
    "FactorTearsheet",
    "PeriodICStats",
    "analyze_factor",
    "combine_factors",
    "fama_macbeth_premium",
    "neutralize_factor_cross_section",
    "winsorize_cross_section",
    "pearson_corr",
    "spearman_rank_corr",
    "PurgedKFold",
    "CombinatorialPurgedCV",
    "batch_sma",
    "batch_ema",
    "batch_rsi",
    "batch_zscore",
]

__version__ = "3.5.0"
