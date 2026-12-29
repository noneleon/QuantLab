"""Vectorized/batch technical indicators mirroring QuantLab Rust kernels."""

from __future__ import annotations

import math
from typing import Sequence


def batch_sma(values: Sequence[float], period: int) -> list[float | None]:
    p = max(1, int(period))
    out: list[float | None] = []
    acc = 0.0
    for i, v in enumerate(values):
        fv = float(v)
        acc += fv
        if i >= p:
            acc -= float(values[i - p])
        out.append((acc / p) if i + 1 >= p else None)
    return out


def batch_ema(values: Sequence[float], period: int) -> list[float | None]:
    p = max(1, int(period))
    alpha = 2.0 / (p + 1.0)
    out: list[float | None] = []
    ema: float | None = None
    for i, v in enumerate(values):
        fv = float(v)
        if ema is None:
            ema = fv
        else:
            ema = alpha * fv + (1.0 - alpha) * ema
        out.append(ema if i + 1 >= p else None)
    return out


def batch_rsi(values: Sequence[float], period: int = 14) -> list[float | None]:
    p = max(1, int(period))
    n = len(values)
    if n == 0:
        return []
    out: list[float | None] = [None] * n
    if n <= p:
        return out
    gains = 0.0
    losses = 0.0
    for i in range(1, p + 1):
        d = float(values[i]) - float(values[i - 1])
        if d >= 0.0:
            gains += d
        else:
            losses -= d
    avg_g = gains / p
    avg_l = losses / p
    out[p] = 100.0 if avg_l == 0.0 else 100.0 - 100.0 / (1.0 + avg_g / avg_l)
    for i in range(p + 1, n):
        d = float(values[i]) - float(values[i - 1])
        g = d if d > 0.0 else 0.0
        l = -d if d < 0.0 else 0.0
        avg_g = (avg_g * (p - 1) + g) / p
        avg_l = (avg_l * (p - 1) + l) / p
        out[i] = 100.0 if avg_l == 0.0 else 100.0 - 100.0 / (1.0 + avg_g / avg_l)
    return out


def batch_zscore(values: Sequence[float], period: int = 20) -> list[float | None]:
    p = max(2, int(period))
    out: list[float | None] = []
    for i in range(len(values)):
        if i + 1 < p:
            out.append(None)
            continue
        win = [float(x) for x in values[i + 1 - p : i + 1]]
        m = sum(win) / p
        var = sum((x - m) ** 2 for x in win) / (p - 1)
        sd = math.sqrt(var)
        out.append((win[-1] - m) / sd if sd > 1e-12 else 0.0)
    return out
