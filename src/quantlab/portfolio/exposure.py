"""Exposure of a marked book (PORT-003): per symbol, per user-defined group, and risk contribution.

Groups (sectors, asset classes) come from a mapping the owner provides; QuantLab ships no sector data. Symbols
without a group are reported under ``unclassified`` so a missing mapping is visible rather than hidden.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

UNCLASSIFIED = "unclassified"


def exposure_report(
    positions: Mapping[str, float],
    equity: float,
    *,
    groups: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """``positions``: symbol -> signed market value; ``equity``: account equity (positive)."""
    if equity <= 0:
        raise ValueError("equity must be positive")
    held = {s: float(v) for s, v in positions.items() if v != 0}
    long_value = sum(v for v in held.values() if v > 0)
    short_value = -sum(v for v in held.values() if v < 0)
    by_group: dict[str, dict[str, float]] = {}
    for symbol, value in held.items():
        name = (groups or {}).get(symbol, UNCLASSIFIED)
        row = by_group.setdefault(name, {"long": 0.0, "short": 0.0})
        row["long" if value > 0 else "short"] += abs(value)
    return {
        "equity": equity,
        "long": long_value,
        "short": short_value,
        "gross": long_value + short_value,
        "net": long_value - short_value,
        "gross_fraction": (long_value + short_value) / equity,
        "net_fraction": (long_value - short_value) / equity,
        "symbols": [
            {"symbol": s, "value": v, "fraction": v / equity}
            for s, v in sorted(held.items(), key=lambda kv: -abs(kv[1]))
        ],
        "groups": [
            {
                "group": name,
                "long": row["long"],
                "short": row["short"],
                "gross_fraction": (row["long"] + row["short"]) / equity,
                "net_fraction": (row["long"] - row["short"]) / equity,
            }
            for name, row in sorted(by_group.items(), key=lambda kv: -(kv[1]["long"] + kv[1]["short"]))
        ],
    }
