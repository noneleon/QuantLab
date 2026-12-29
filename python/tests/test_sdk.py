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

    def test_barra_winsorize_neutralize_composite_and_fama_macbeth(self) -> None:
        clipped = ql.winsorize_cross_section([1.0, 2.0, 2.5, 3.0, 100.0], mode="mad", k=3.0)
        self.assertLess(clipped[4], 20.0)

        f = [2.0, 4.0, 6.0, 8.0, 10.0, 12.0]
        x = [
            [1.0, 0.0, 1.0],
            [1.0, 0.0, 2.0],
            [1.0, 0.0, 3.0],
            [1.0, 1.0, 1.0],
            [1.0, 1.0, 2.0],
            [1.0, 1.0, 3.0],
        ]
        resid = ql.neutralize_factor_cross_section(f, x, ridge_lambda=1e-8)
        self.assertAlmostEqual(sum(resid), 0.0, places=5)
        self.assertAlmostEqual(sum(r * row[1] for r, row in zip(resid, x)), 0.0, places=5)
        self.assertAlmostEqual(sum(r * row[2] for r, row in zip(resid, x)), 0.0, places=5)

        p1 = {"A": [1.0, 2.0], "B": [2.0, 1.0], "C": [3.0, 3.0], "D": [4.0, 4.0]}
        p2 = {"A": [10.0, 20.0], "B": [20.0, 10.0], "C": [30.0, 30.0], "D": [40.0, 40.0]}
        comp = ql.combine_factors({"f1": p1, "f2": p2}, rank_average=False)
        self.assertGreater(comp["D"][0], comp["A"][0])

        syms = ["A", "B", "C", "D", "E", "F"]
        fp = {s: [float(i) for _ in range(25)] for i, s in enumerate(syms)}
        pp: dict[str, list[float]] = {s: [100.0] for s in syms}
        for t in range(1, 25):
            for i, s in enumerate(syms):
                r = (0.002 + 0.0004 * math.sin(t * 1.3)) * i
                pp[s].append(pp[s][-1] * (1.0 + r))
        fm = ql.fama_macbeth_premium(fp, pp, horizon=1, lags=2)
        self.assertGreater(fm["mean_premium"], 0.0)
        self.assertGreater(fm["t_stat"], 5.0)
        self.assertGreater(fm["newey_west_t_stat"], 5.0)


if __name__ == "__main__":
    unittest.main()
