"""Feature and label generation (ML-001).

Every feature at time t uses bars up to and including t only. This file imports pandas and numpy and
nothing from
QuantLab: it is copied next to each model artifact, so a strategy computes exactly the features the model was
trained on (ML-005). Labels look forward by construction and are never features.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

FEATURE_VERSION = 1
FEATURE_NAMES = (
    "ret_1", "ret_5", "ret_21", "vol_21", "rsi_14", "sma_ratio_50", "atr_14_rel", "volume_z_21",
    "dist_high_63",
)  # fmt: skip
MIN_BARS = 64  # longest look-back (63) + the first return


def features_for_symbol(bars: pd.DataFrame) -> pd.DataFrame:
    """Features of one symbol. ``bars``: oldest first, columns high, low, close, volume; same index out."""
    close = bars["close"].astype(float)
    high = bars["high"].astype(float)
    low = bars["low"].astype(float)
    volume = bars["volume"].astype(float)
    ret = close.pct_change(fill_method=None)
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    # No losses at all is RSI 100; flat prices (no gains either) are neutral.
    rsi = (100 * gain / (gain + loss)).where(gain + loss > 0, 50.0).where(gain.notna())
    true_range = pd.concat(
        [high - low, (high - close.shift()).abs(), (low - close.shift()).abs()], axis=1
    ).max(axis=1)
    volume_std = volume.rolling(21).std().replace(0.0, np.nan)
    z = (volume - volume.rolling(21).mean()) / volume_std
    return pd.DataFrame(
        {
            "ret_1": ret,
            "ret_5": close.pct_change(5, fill_method=None),
            "ret_21": close.pct_change(21, fill_method=None),
            "vol_21": ret.rolling(21).std(),
            "rsi_14": rsi,
            "sma_ratio_50": close / close.rolling(50).mean() - 1,
            "atr_14_rel": true_range.rolling(14).mean() / close,
            "volume_z_21": z.where(volume_std.notna() | volume.rolling(21).count().lt(21), 0.0),
            "dist_high_63": close / close.rolling(63).max() - 1,
        },
        index=bars.index,
    )[list(FEATURE_NAMES)]


def build_features(bars: pd.DataFrame) -> pd.DataFrame:
    """Features of a canonical bar frame, indexed by (symbol, ts); rows with incomplete look-backs are
    dropped."""
    parts = []
    for symbol, group in bars.sort_values("ts").groupby("symbol", sort=True):
        frame = features_for_symbol(group.set_index("ts"))
        frame.index = pd.MultiIndex.from_product([[symbol], frame.index], names=["symbol", "ts"])
        parts.append(frame)
    return pd.concat(parts).dropna() if parts else pd.DataFrame(columns=list(FEATURE_NAMES))


def forward_sign_labels(bars: pd.DataFrame, horizon: int = 5, threshold: float = 0.0) -> pd.DataFrame:
    """y = 1 if the return over the next ``horizon`` bars exceeds ``threshold``. ``t_end`` is when it is
    known."""
    if horizon < 1:
        raise ValueError("horizon must be positive")
    parts = []
    for symbol, group in bars.sort_values("ts").groupby("symbol", sort=True):
        close = group.set_index("ts")["close"].astype(float)
        forward = close.shift(-horizon) / close - 1
        frame = pd.DataFrame(
            {"y": (forward > threshold).astype(int), "t_end": close.index.to_series().shift(-horizon)},
            index=close.index,
        )[forward.notna()]
        frame.index = pd.MultiIndex.from_product([[symbol], frame.index], names=["symbol", "ts"])
        parts.append(frame)
    return pd.concat(parts) if parts else pd.DataFrame(columns=["y", "t_end"])


def forward_return_labels(bars: pd.DataFrame, horizon: int = 5) -> pd.DataFrame:
    """y = the return over the next ``horizon`` bars (a regression target)."""
    if horizon < 1:
        raise ValueError("horizon must be positive")
    parts = []
    for symbol, group in bars.sort_values("ts").groupby("symbol", sort=True):
        close = group.set_index("ts")["close"].astype(float)
        forward = close.shift(-horizon) / close - 1
        frame = pd.DataFrame(
            {"y": forward, "t_end": close.index.to_series().shift(-horizon)}, index=close.index
        )[forward.notna()]
        frame.index = pd.MultiIndex.from_product([[symbol], frame.index], names=["symbol", "ts"])
        parts.append(frame)
    return pd.concat(parts) if parts else pd.DataFrame(columns=["y", "t_end"])


def _barrier_exit(path: np.ndarray, up: float, down: float) -> tuple[int, int]:
    """(step of the exit, label). Touching both barriers in one bar counts as the loss (conservative)."""
    for step, value in enumerate(path, 1):
        if value <= -down:
            return step, 0
        if value >= up:
            return step, 1
    return len(path), int(path[-1] > 0)


def triple_barrier_labels(
    bars: pd.DataFrame,
    horizon: int = 10,
    profit_mult: float = 2.0,
    loss_mult: float = 1.0,
    vol_span: int = 21,
) -> pd.DataFrame:
    """Triple-barrier labels (Lopez de Prado): first of the profit, loss or time barrier, scaled by
    volatility."""
    if horizon < 1 or profit_mult <= 0 or loss_mult <= 0:
        raise ValueError("horizon and the barrier multiples must be positive")
    parts = []
    for symbol, group in bars.sort_values("ts").groupby("symbol", sort=True):
        close = group.set_index("ts")["close"].astype(float)
        vol = close.pct_change(fill_method=None).rolling(vol_span).std().to_numpy()
        values = close.to_numpy()
        times = close.index
        rows: list[dict[str, Any]] = []
        kept = []
        for i in range(len(values) - horizon):
            if not np.isfinite(vol[i]) or vol[i] <= 0:
                continue
            path = values[i + 1 : i + horizon + 1] / values[i] - 1
            step, label = _barrier_exit(path, profit_mult * vol[i], loss_mult * vol[i])
            rows.append({"y": label, "t_end": times[i + step]})
            kept.append(times[i])
        frame = pd.DataFrame(rows, index=pd.DatetimeIndex(kept, name="ts"), columns=["y", "t_end"])
        frame.index = pd.MultiIndex.from_product([[symbol], frame.index], names=["symbol", "ts"])
        parts.append(frame)
    return pd.concat(parts) if parts else pd.DataFrame(columns=["y", "t_end"])
