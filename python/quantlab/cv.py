"""Leakage-free Purged K-Fold and Combinatorial Purged CV splitters (Lopez de Prado)."""

from __future__ import annotations

from itertools import combinations
from typing import Iterator, Sequence


class PurgedKFold:
    """K-Fold splitter that purges training samples overlapping test label spans
    `[t0[i], t1[i]]` and enforces a post-test embargo window.
    """

    def __init__(self, n_splits: int = 5, embargo_pct: float = 0.01) -> None:
        if n_splits < 2:
            raise ValueError("n_splits must be >= 2")
        if not (0.0 <= embargo_pct < 0.5):
            raise ValueError("embargo_pct must be in [0.0, 0.5)")
        self.n_splits = int(n_splits)
        self.embargo_pct = float(embargo_pct)

    def split(
        self,
        n_samples: int,
        t0: Sequence[int] | None = None,
        t1: Sequence[int] | None = None,
    ) -> Iterator[tuple[list[int], list[int]]]:
        """Yields `(train_indices, test_indices)` pairs free of temporal overlap leakage."""
        if n_samples < self.n_splits:
            raise ValueError("n_samples must be >= n_splits")
        starts = list(t0) if t0 is not None else list(range(n_samples))
        ends = list(t1) if t1 is not None else list(range(n_samples))
        if len(starts) != n_samples or len(ends) != n_samples:
            raise ValueError("t0 and t1 lengths must match n_samples")

        embargo = int(round(n_samples * self.embargo_pct))
        fold_size = n_samples // self.n_splits
        remainder = n_samples % self.n_splits

        cursor = 0
        for fold in range(self.n_splits):
            size = fold_size + (1 if fold < remainder else 0)
            test_start_idx = cursor
            test_end_idx = cursor + size
            cursor = test_end_idx

            test_idx = list(range(test_start_idx, test_end_idx))
            test_t0_min = min(starts[i] for i in test_idx)
            test_t1_max = max(ends[i] for i in test_idx)
            embargo_end_idx = min(n_samples, test_end_idx + embargo)

            train_idx: list[int] = []
            for i in range(n_samples):
                if test_start_idx <= i < embargo_end_idx:
                    # Inside test fold or post-test embargo zone
                    continue
                # Purge any training observation whose label horizon overlaps the test span
                if starts[i] <= test_t1_max and ends[i] >= test_t0_min:
                    continue
                train_idx.append(i)
            yield train_idx, test_idx


class CombinatorialPurgedCV:
    """Combinatorial Purged Cross-Validation (CPCV) generating C(n_splits, n_test_splits) paths."""

    def __init__(
        self, n_splits: int = 6, n_test_splits: int = 2, embargo_pct: float = 0.01
    ) -> None:
        if n_splits < 3 or not (1 <= n_test_splits < n_splits):
            raise ValueError("Require n_splits >= 3 and 1 <= n_test_splits < n_splits")
        if not (0.0 <= embargo_pct < 0.5):
            raise ValueError("embargo_pct must be in [0.0, 0.5)")
        self.n_splits = int(n_splits)
        self.n_test_splits = int(n_test_splits)
        self.embargo_pct = float(embargo_pct)

    def split(
        self,
        n_samples: int,
        t0: Sequence[int] | None = None,
        t1: Sequence[int] | None = None,
    ) -> Iterator[tuple[list[int], list[int]]]:
        if n_samples < self.n_splits:
            raise ValueError("n_samples must be >= n_splits")
        starts = list(t0) if t0 is not None else list(range(n_samples))
        ends = list(t1) if t1 is not None else list(range(n_samples))
        if len(starts) != n_samples or len(ends) != n_samples:
            raise ValueError("t0 and t1 lengths must match n_samples")
        embargo = int(round(n_samples * self.embargo_pct))

        fold_size = n_samples // self.n_splits
        remainder = n_samples % self.n_splits
        groups: list[tuple[int, int]] = []
        cursor = 0
        for g in range(self.n_splits):
            sz = fold_size + (1 if g < remainder else 0)
            groups.append((cursor, cursor + sz))
            cursor += sz

        for combo in combinations(range(self.n_splits), self.n_test_splits):
            test_ranges = [groups[g] for g in combo]
            test_idx: list[int] = []
            excluded: set[int] = set()
            spans: list[tuple[int, int]] = []
            for lo, hi in test_ranges:
                test_idx.extend(range(lo, hi))
                emb_hi = min(n_samples, hi + embargo)
                excluded.update(range(lo, emb_hi))
                spans.append((min(starts[i] for i in range(lo, hi)), max(ends[i] for i in range(lo, hi))))

            train_idx: list[int] = []
            for i in range(n_samples):
                if i in excluded:
                    continue
                if any(starts[i] <= sp_max and ends[i] >= sp_min for sp_min, sp_max in spans):
                    continue
                train_idx.append(i)
            yield train_idx, test_idx
