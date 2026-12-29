"""Unit tests for the QuantLab v3.0 Python QuantBook Factor & CV SDK."""

from __future__ import annotations

import math
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import quantlab as ql


class QuantLabSdkTests(unittest.TestCase):
    def test_factor_tearsheet_detects_predictive_alpha_and_quantiles(self) -> None:
        symbols = ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF"]
        t_len = 40
        # Construct synthetic forward returns strictly aligned with cross-sectional factor rank
        factor_panel: dict[str, list[float]] = {s: [] for s in symbols}
        price_panel: dict[str, list[float]] = {s: [100.0] for s in symbols}
        for t in range(t_len):
            for idx, s in enumerate(symbols):
                # Rotate factor ordering deterministically over time
                score = float(((idx + t) % len(symbols)) - 2.5)
                factor_panel[s].append(score)
                if t + 1 < t_len:
                    ret = 0.002 * score + 0.003 * math.sin(1.7 * t + 2.3 * idx)
                    price_panel[s].append(price_panel[s][-1] * (1.0 + ret))

        sheet = ql.analyze_factor(factor_panel, price_panel, periods=(1, 5, 10, 20), quantiles=3)
        p1 = sheet.by_period[1]
        self.assertGreater(p1.mean_rank_ic, 0.5)
        self.assertGreater(p1.ic_ir, 1.5)
        self.assertGreater(p1.long_short_mean_return, 0.0)
        self.assertGreater(p1.quantile_mean_returns[-1], p1.quantile_mean_returns[0])
        self.assertEqual(len(sheet.summary_table()), 4)

    def test_purged_kfold_and_cpcv_prevent_label_overlap_and_apply_embargo(self) -> None:
        n = 50
        # Each sample label spans [t, t + 3]
        t0 = list(range(n))
        t1 = [i + 3 for i in range(n)]
        pkf = ql.PurgedKFold(n_splits=5, embargo_pct=0.04)  # embargo = 2 samples
        splits = list(pkf.split(n, t0=t0, t1=t1))
        self.assertEqual(len(splits), 5)

        for train_idx, test_idx in splits:
            test_min = min(t0[i] for i in test_idx)
            test_max = max(t1[i] for i in test_idx)
            self.assertEqual(set(train_idx) & set(test_idx), set())
            for tr in train_idx:
                # No training label span may overlap the test span!
                overlaps = t0[tr] <= test_max and t1[tr] >= test_min
                self.assertFalse(overlaps, f"Leakage: train {tr} [{t0[tr]}, {t1[tr]}] overlaps test [{test_min}, {test_max}]")
            # Post-test embargo samples immediately following max(test_idx) must be excluded
            hi = max(test_idx)
            for emb in range(hi + 1, min(n, hi + 3)):
                self.assertNotIn(emb, train_idx)

        cpcv = ql.CombinatorialPurgedCV(n_splits=6, n_test_splits=2, embargo_pct=0.02)
        self.assertEqual(len(list(cpcv.split(60, t0=list(range(60)), t1=[i + 1 for i in range(60)]))), 15)

    def test_quantbook_indicators(self) -> None:
        qb = ql.QuantBook()
        prices = [100.0 + i for i in range(30)]
        sma = qb.indicator("sma", prices, period=5)
        self.assertIsNone(sma[3])
        self.assertAlmostEqual(sma[4] or 0.0, 102.0, places=6)
        rsi = qb.indicator("rsi", prices, period=14)
        self.assertAlmostEqual(rsi[-1] or 0.0, 100.0, places=6)
        ema = qb.indicator("ema", prices, period=5)
        self.assertIsNotNone(ema[-1])
        zs = qb.indicator("zscore", prices, period=5)
        self.assertGreater(zs[-1] or 0.0, 1.0)


if __name__ == "__main__":
    unittest.main()
