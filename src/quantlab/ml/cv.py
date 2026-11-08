"""Time-series cross-validation without leakage (ML-002).

A label observed at ``t_start`` is only known at ``t_end``. Ordinary k-fold would train on samples whose label
windows overlap the test period. These splitters remove them (*purging*) and also drop a band of samples right
after the test period (*embargo*, for serial correlation). Folds are cut on unique timestamps, so all
symbols of
one date always land on the same side.
"""

from __future__ import annotations

from collections.abc import Iterator

import numpy as np

Split = tuple[np.ndarray, np.ndarray]


def _prepare(t_start: np.ndarray, t_end: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    start = np.asarray(t_start, dtype="datetime64[ns]")
    end = np.asarray(t_end, dtype="datetime64[ns]")
    if len(start) != len(end) or len(start) == 0:
        raise ValueError("t_start and t_end must be non-empty and the same length")
    if (end < start).any():
        raise ValueError("a label cannot end before it starts")
    return start, end, np.unique(start)


def _train_indices(
    start: np.ndarray, end: np.ndarray, unique: np.ndarray, test: np.ndarray, embargo_steps: int
) -> np.ndarray:
    first = start[test].min()
    last = end[test].max()
    embargo_position = min(int(np.searchsorted(unique, last, side="right")) + embargo_steps, len(unique))
    embargo_until = unique[embargo_position] if embargo_position < len(unique) else None
    before = end < first
    after = np.zeros(len(start), dtype=bool) if embargo_until is None else start >= embargo_until
    return np.flatnonzero(before | after)


def purged_kfold(
    t_start: np.ndarray, t_end: np.ndarray, n_splits: int = 5, embargo: float = 0.01
) -> Iterator[Split]:
    """K-fold over time: training samples may lie on both sides of the test block, never overlapping it."""
    start, end, unique = _prepare(t_start, t_end)
    if n_splits < 2 or n_splits > len(unique):
        raise ValueError(f"n_splits must be between 2 and {len(unique)}")
    if not 0 <= embargo < 1:
        raise ValueError("embargo must be a fraction in [0, 1)")
    steps = int(np.ceil(embargo * len(unique)))
    for block in np.array_split(unique, n_splits):
        test = np.flatnonzero((start >= block[0]) & (start <= block[-1]))
        yield _train_indices(start, end, unique, test, steps), test


def walk_forward_splits(
    t_start: np.ndarray, t_end: np.ndarray, train_size: int, test_size: int, *, step: int | None = None
) -> Iterator[Split]:
    """Train strictly before test (rolling window, sizes in unique timestamps), purged at the boundary."""
    start, end, unique = _prepare(t_start, t_end)
    if train_size < 1 or test_size < 1:
        raise ValueError("train_size and test_size must be positive")
    advance = step or test_size
    if advance < 1:
        raise ValueError("step must be positive")
    position = train_size
    while position + test_size <= len(unique):
        window = unique[position - train_size]
        boundary = unique[position]
        test_end = unique[position + test_size - 1]
        test = np.flatnonzero((start >= boundary) & (start <= test_end))
        train = np.flatnonzero((start >= window) & (end < boundary))
        yield train, test
        position += advance
