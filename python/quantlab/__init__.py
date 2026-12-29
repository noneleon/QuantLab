"""QuantLab v3.0 Programmable Quantitative Research SDK."""

from .cv import CombinatorialPurgedCV, PurgedKFold
from .factors import FactorTearsheet, PeriodICStats, analyze_factor, pearson_corr, spearman_rank_corr
from .indicators import batch_ema, batch_rsi, batch_sma, batch_zscore
from .quantbook import QuantBook

__all__ = [
    "QuantBook",
    "FactorTearsheet",
    "PeriodICStats",
    "analyze_factor",
    "pearson_corr",
    "spearman_rank_corr",
    "PurgedKFold",
    "CombinatorialPurgedCV",
    "batch_sma",
    "batch_ema",
    "batch_rsi",
    "batch_zscore",
]

__version__ = "3.1.0"
