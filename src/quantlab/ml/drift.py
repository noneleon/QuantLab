"""Prediction monitoring and drift detection (ML-006): population stability index against the training
data."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np

WARN_PSI = 0.10  # conventional thresholds: below 0.1 stable, 0.1-0.25 moderate, above 0.25 large shift
ALERT_PSI = 0.25
_BINS = 10
_MIN_RECENT = 30


def reference_profile(values: np.ndarray) -> dict[str, Any]:
    """Decile edges of a training column and the share of training samples in each resulting bin."""
    clean = np.asarray(values, dtype=float)
    clean = clean[np.isfinite(clean)]
    if len(clean) == 0:
        raise ValueError("no finite values")
    edges = np.unique(np.quantile(clean, np.linspace(0, 1, _BINS + 1)[1:-1]))
    counts = np.bincount(np.searchsorted(edges, clean, side="right"), minlength=len(edges) + 1)
    return {"edges": edges.tolist(), "fractions": (counts / counts.sum()).tolist()}


def psi(profile: Mapping[str, Any], values: np.ndarray) -> float:
    edges = np.asarray(profile["edges"], dtype=float)
    expected = np.asarray(profile["fractions"], dtype=float)
    clean = np.asarray(values, dtype=float)
    clean = clean[np.isfinite(clean)]
    counts = np.bincount(np.searchsorted(edges, clean, side="right"), minlength=len(edges) + 1)
    actual = counts / counts.sum()
    floor = 1e-4  # empty bins would make the logarithm infinite
    e, a = np.clip(expected, floor, None), np.clip(actual, floor, None)
    return float(np.sum((a - e) * np.log(a / e)))


def drift_report(
    profiles: Mapping[str, Mapping[str, Any]], columns: Mapping[str, Sequence[float]]
) -> dict[str, Any]:
    """PSI per feature plus an overall status: ``stable``, ``warning``, ``drift`` or ``insufficient_data``."""
    sizes = {len(np.asarray(v)) for v in columns.values()}
    if not sizes or min(sizes) < _MIN_RECENT:
        return {"status": "insufficient_data", "features": {}, "minimum_samples": _MIN_RECENT}
    missing = sorted(set(profiles) - set(columns))
    if missing:
        raise ValueError(f"missing feature columns: {missing}")
    scores = {name: psi(profile, np.asarray(columns[name])) for name, profile in profiles.items()}
    worst = max(scores.values())
    status = "drift" if worst >= ALERT_PSI else "warning" if worst >= WARN_PSI else "stable"
    return {
        "status": status,
        "max_psi": worst,
        "thresholds": {"warning": WARN_PSI, "drift": ALERT_PSI},
        "features": dict(sorted(scores.items(), key=lambda kv: -kv[1])),
    }
