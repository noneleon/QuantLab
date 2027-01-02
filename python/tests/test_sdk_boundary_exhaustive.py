"""Exhaustive unit, mathematical-invariant, adversarial, and boundary tests for the QuantLab Python SDK."""

from __future__ import annotations

import json
import math
import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import quantlab
from quantlab import (
    CombinatorialPurgedCV,
    PurgedKFold,
    QuantBook,
    analyze_factor,
    batch_ema,
    batch_rsi,
    batch_sma,
    batch_zscore,
    combine_factors,
    fama_macbeth_premium,
    neutralize_factor_cross_section,
    pearson_corr,
    spearman_rank_corr,
    winsorize_cross_section,
)


class IndicatorBoundaryTests(unittest.TestCase):
    def test_empty_and_single_element_inputs(self) -> None:
        for fn in (batch_sma, batch_ema, batch_rsi, batch_zscore):
            self.assertEqual(fn([], 10), [])
        self.assertEqual(batch_sma([42.5], 1), [42.5])
        self.assertEqual(batch_sma([42.5], 5), [None])
        self.assertEqual(batch_ema([42.5], 1), [42.5])
        self.assertEqual(batch_ema([42.5], 5), [None])
        self.assertEqual(batch_rsi([42.5], 14), [None])
        self.assertEqual(batch_zscore([42.5], 2), [None])

    def test_zero_and_negative_periods_clamp_safely(self) -> None:
        series = [10.0, 20.0, 30.0, 40.0]
        # batch_sma / batch_ema / batch_rsi clamp period to >= 1; batch_zscore clamps to >= 2
        self.assertEqual(batch_sma(series, 0), series)
        self.assertEqual(batch_sma(series, -99), series)
        self.assertEqual(batch_ema(series, 0), series)
        self.assertEqual(batch_ema(series, -5), series)
        rsi_p0 = batch_rsi(series, 0)
        self.assertEqual(len(rsi_p0), 4)
        self.assertIsNone(rsi_p0[0])
        self.assertEqual(rsi_p0[1:], [100.0, 100.0, 100.0])
        zs_p0 = batch_zscore(series, 0)
        self.assertIsNone(zs_p0[0])
        for v in zs_p0[1:]:
            self.assertIsNotNone(v)
            assert v is not None
            self.assertAlmostEqual(v, 1.0 / math.sqrt(2.0), places=9)

    def test_period_exceeding_series_length_returns_all_none(self) -> None:
        xs = [100.0, 101.0, 102.0]
        self.assertEqual(batch_sma(xs, 4), [None, None, None])
        self.assertEqual(batch_ema(xs, 10), [None, None, None])
        self.assertEqual(batch_rsi(xs, 3), [None, None, None])
        self.assertEqual(batch_rsi(xs, 50), [None, None, None])
        self.assertEqual(batch_zscore(xs, 4), [None, None, None])

    def test_flat_constant_series_zero_variance_protection(self) -> None:
        flat = [123.456] * 40
        sma = batch_sma(flat, 10)
        ema = batch_ema(flat, 10)
        rsi = batch_rsi(flat, 14)
        zs = batch_zscore(flat, 20)
        for v in sma[9:]:
            assert v is not None
            self.assertAlmostEqual(v, 123.456, places=9)
        for v in ema[9:]:
            assert v is not None
            self.assertAlmostEqual(v, 123.456, places=9)
        # Zero average loss yields 100.0 without ZeroDivisionError
        for v in rsi[14:]:
            self.assertEqual(v, 100.0)
        # Zero standard deviation yields 0.0 without ZeroDivisionError
        for v in zs[19:]:
            self.assertEqual(v, 0.0)

    def test_strictly_monotonic_up_and_down_rsi_extremes(self) -> None:
        up = [float(i) for i in range(1, 35)]
        down = [float(100 - i) for i in range(35)]
        rsi_up = batch_rsi(up, 14)
        rsi_down = batch_rsi(down, 14)
        for v in rsi_up[14:]:
            self.assertEqual(v, 100.0)
        for v in rsi_down[14:]:
            assert v is not None
            self.assertAlmostEqual(v, 0.0, places=12)

    def test_scale_and_affine_invariance_across_extreme_orders_of_magnitude(self) -> None:
        base = [100.0 + ((i * 7) % 13) - 0.35 * i for i in range(60)]
        micro = [x * 1e-9 for x in base]
        macro = [x * 1e9 for x in base]
        affine = [x * 3.7 + 50_000.0 for x in base]

        rsi_base = batch_rsi(base, 14)
        rsi_micro = batch_rsi(micro, 14)
        rsi_macro = batch_rsi(macro, 14)
        for b, mi, ma in zip(rsi_base[14:], rsi_micro[14:], rsi_macro[14:]):
            assert b is not None and mi is not None and ma is not None
            self.assertAlmostEqual(b, mi, places=7)
            self.assertAlmostEqual(b, ma, places=7)

        zs_base = batch_zscore(base, 15)
        zs_affine = batch_zscore(affine, 15)
        for b, af in zip(zs_base[14:], zs_affine[14:]):
            assert b is not None and af is not None
            self.assertAlmostEqual(b, af, places=7)

    def test_negative_commodity_prices_and_alternating_sawtooth(self) -> None:
        # WTI April 2020 style negative futures print (-37.63)
        wti = [25.0, 18.0, 5.0, -37.63, -10.0, 12.0, 20.0, 22.0]
        sma = batch_sma(wti, 3)
        ema = batch_ema(wti, 3)
        rsi = batch_rsi(wti, 3)
        zs = batch_zscore(wti, 3)
        self.assertTrue(all(v is not None and math.isfinite(v) for v in sma[2:]))
        self.assertTrue(all(v is not None and math.isfinite(v) for v in ema[2:]))
        self.assertTrue(all(v is not None and 0.0 <= v <= 100.0 for v in rsi[3:]))
        self.assertTrue(all(v is not None and math.isfinite(v) for v in zs[2:]))

        saw = [100.0 if i % 2 == 0 else 102.0 for i in range(40)]
        rsi_saw = batch_rsi(saw, 14)
        # Symmetric gains and losses converge toward ~50 RSI
        last_rsi = rsi_saw[-1]
        assert last_rsi is not None
        self.assertTrue(45.0 <= last_rsi <= 55.0)


class FactorEngineBoundaryTests(unittest.TestCase):
    def test_pearson_and_spearman_degenerate_vectors(self) -> None:
        self.assertEqual(pearson_corr([], []), 0.0)
        self.assertEqual(pearson_corr([1.0], [2.0]), 0.0)
        self.assertEqual(pearson_corr([1.0, 2.0], [2.0, 4.0]), 0.0)  # n < 3 guard
        self.assertEqual(spearman_rank_corr([1.0, 2.0], [2.0, 4.0]), 0.0)
        # Constant vector -> denominator 0 -> 0.0
        self.assertEqual(pearson_corr([5.0] * 10, [float(i) for i in range(10)]), 0.0)
        self.assertEqual(spearman_rank_corr([5.0] * 10, [float(i) for i in range(10)]), 0.0)
        # Unequal lengths truncate cleanly to min(len(a), len(b))
        self.assertAlmostEqual(
            pearson_corr([1.0, 2.0, 3.0, 4.0, 999.0], [10.0, 20.0, 30.0, 40.0]),
            1.0,
            places=12,
        )
        self.assertAlmostEqual(
            pearson_corr([1.0, 2.0, 3.0, 4.0], [-2.0, -4.0, -6.0, -8.0]),
            -1.0,
            places=12,
        )

    def test_spearman_nonlinear_monotonic_invariance_and_tie_handling(self) -> None:
        xs = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]
        ys_exp = [math.exp(x) for x in xs]
        self.assertAlmostEqual(spearman_rank_corr(xs, ys_exp), 1.0, places=12)
        self.assertLess(pearson_corr(xs, ys_exp), 0.96)
        # Heavy ties
        tied_a = [1.0, 1.0, 1.0, 2.0, 2.0, 3.0]
        tied_b = [10.0, 10.0, 10.0, 20.0, 20.0, 30.0]
        self.assertAlmostEqual(spearman_rank_corr(tied_a, tied_b), 1.0, places=12)

    def test_winsorize_mad_zero_nan_passthrough_and_quantile_bounds(self) -> None:
        # Majority identical -> MAD == 0 -> returns finite copy without collapsing non-median points
        majority_flat = [10.0, 10.0, 10.0, 10.0, 10.0, 99.0]
        self.assertEqual(winsorize_cross_section(majority_flat, mode="mad"), majority_flat)

        # NaN preserved as NaN while extreme finite spike is clipped
        raw = [-1000.0, -1.0, 0.0, 1.0, 2.0, float("nan"), 1000.0]
        clipped_mad = winsorize_cross_section(raw, mode="mad", k=2.5)
        self.assertTrue(math.isnan(clipped_mad[5]))
        self.assertGreater(clipped_mad[0], -50.0)
        self.assertLess(clipped_mad[6], 50.0)

        clipped_q = winsorize_cross_section(raw, mode="quantile", lo=0.20, hi=0.80)
        self.assertTrue(math.isnan(clipped_q[5]))
        self.assertGreaterEqual(clipped_q[0], -1.0)
        self.assertLessEqual(clipped_q[6], 2.0)

        # Fewer than 3 valid observations or mode="none" returns values unchanged
        self.assertEqual(winsorize_cross_section([1.0, 999.0], mode="mad"), [1.0, 999.0])
        self.assertEqual(winsorize_cross_section([1.0, 2.0, 999.0], mode="none"), [1.0, 2.0, 999.0])

    def test_neutralize_collinear_singular_and_underdetermined_designs(self) -> None:
        # Underdetermined (n <= p) or short (n < 3) returns raw copy safely
        self.assertEqual(neutralize_factor_cross_section([1.0, 2.0], [[1.0], [1.0]]), [1.0, 2.0])
        self.assertEqual(
            neutralize_factor_cross_section([1.0, 2.0, 3.0], [[1.0, 0.0, 1.0]] * 3),
            [1.0, 2.0, 3.0],
        )

        # Perfectly collinear columns (col2 = 2 * col1, col3 = 0) solved cleanly via ridge regularization
        n = 12
        x1 = [float(i - 6) for i in range(n)]
        design = [[1.0, x1[i], 2.0 * x1[i], 0.0] for i in range(n)]
        pure_exposure = [3.0 + 4.5 * x1[i] for i in range(n)]
        res = neutralize_factor_cross_section(pure_exposure, design, ridge_lambda=1e-8)
        self.assertEqual(len(res), n)
        for v in res:
            self.assertTrue(math.isfinite(v))
            self.assertAlmostEqual(v, 0.0, places=4)

    def test_combine_factors_disjoint_empty_nan_and_negative_weights(self) -> None:
        self.assertEqual(combine_factors({}), {})
        self.assertEqual(
            combine_factors({"f1": {"AAPL": [1.0, 2.0]}, "f2": {"MSFT": [1.0, 2.0]}}),
            {},
        )
        panels = {
            "mom": {"A": [1.0, 5.0], "B": [2.0, 5.0], "C": [3.0, 5.0], "D": [4.0, 5.0]},
            "rev": {"A": [10.0, 40.0], "B": [20.0, 30.0], "C": [30.0, 20.0], "D": [40.0, 10.0]},
        }
        comp = combine_factors(panels, weights={"mom": 1.0, "rev": -1.0}, rank_average=False)
        self.assertEqual(set(comp.keys()), {"A", "B", "C", "D"})
        for s in ("A", "B", "C", "D"):
            self.assertAlmostEqual(comp[s][0], 0.0, places=9)
        self.assertLess(comp["A"][1], comp["D"][1])

    def test_analyze_factor_and_fama_macbeth_validation_and_bad_data_filtering(self) -> None:
        with self.assertRaises(ValueError):
            analyze_factor({"A": [1, 2, 3, 4], "B": [1, 2, 3, 4]}, {"A": [1, 2, 3, 4], "B": [1, 2, 3, 4]}, quantiles=5)
        with self.assertRaises(ValueError):
            analyze_factor(
                {f"S{i}": [1.0, 2.0, 3.0] for i in range(6)},
                {f"S{i}": [10.0, 11.0, 12.0] for i in range(6)},
                quantiles=5,
            )

        f_panel = {f"S{i}": [float(i + (t % 3)) for t in range(15)] for i in range(6)}
        p_panel = {f"S{i}": [100.0 + i * 2.0 + t * (i + 1) * 0.5 for t in range(15)] for i in range(6)}
        f_panel["S0"][3] = float("nan")
        p_panel["S1"][5] = 0.0
        ts = analyze_factor(f_panel, p_panel, periods=(1, 3), quantiles=3)
        table = ts.summary_table()
        self.assertEqual(len(table), 2)
        for row in table:
            for val in row.values():
                self.assertTrue(math.isfinite(val))

        fm_empty = fama_macbeth_premium(f_panel, p_panel, horizon=50, lags=4)
        self.assertEqual(fm_empty["periods"], 0.0)
        self.assertEqual(fm_empty["t_stat"], 0.0)
        self.assertEqual(fm_empty["newey_west_t_stat"], 0.0)


class CrossValidationBoundaryTests(unittest.TestCase):
    def test_purged_kfold_parameter_and_split_validation(self) -> None:
        with self.assertRaises(ValueError):
            PurgedKFold(n_splits=1)
        with self.assertRaises(ValueError):
            PurgedKFold(n_splits=5, embargo_pct=-0.01)
        with self.assertRaises(ValueError):
            PurgedKFold(n_splits=5, embargo_pct=0.5)

        pkf = PurgedKFold(n_splits=5, embargo_pct=0.05)
        with self.assertRaises(ValueError):
            list(pkf.split(4))
        with self.assertRaises(ValueError):
            list(pkf.split(10, t0=[0] * 9, t1=[1] * 10))
        with self.assertRaises(ValueError):
            list(pkf.split(10, t0=[0] * 10, t1=[1] * 8))

    def test_cpcv_parameter_and_split_validation_boundaries(self) -> None:
        with self.assertRaises(ValueError):
            CombinatorialPurgedCV(n_splits=2, n_test_splits=1)
        with self.assertRaises(ValueError):
            CombinatorialPurgedCV(n_splits=5, n_test_splits=0)
        with self.assertRaises(ValueError):
            CombinatorialPurgedCV(n_splits=5, n_test_splits=5)
        with self.assertRaises(ValueError):
            CombinatorialPurgedCV(n_splits=5, n_test_splits=2, embargo_pct=-0.05)
        with self.assertRaises(ValueError):
            CombinatorialPurgedCV(n_splits=5, n_test_splits=2, embargo_pct=0.5)

        cpcv = CombinatorialPurgedCV(n_splits=6, n_test_splits=2, embargo_pct=0.02)
        with self.assertRaises(ValueError):
            list(cpcv.split(3))
        with self.assertRaises(ValueError):
            list(cpcv.split(12, t0=[0] * 5, t1=[1] * 12))

    def test_cpcv_exact_combinatorial_counts_and_zero_leakage_under_wide_horizons(self) -> None:
        n_samples = 67  # Prime length testing non-divisible remainder distribution!
        horizon = 6
        t0 = list(range(n_samples))
        t1 = [min(n_samples - 1, i + horizon) for i in range(n_samples)]

        for n_splits, k_test in ((4, 1), (5, 2), (6, 2), (6, 3)):
            cpcv = CombinatorialPurgedCV(n_splits=n_splits, n_test_splits=k_test, embargo_pct=0.04)
            splits = list(cpcv.split(n_samples, t0=t0, t1=t1))
            self.assertEqual(len(splits), math.comb(n_splits, k_test))

            test_appearances = [0] * n_samples
            for train_idx, test_idx in splits:
                self.assertEqual(len(set(train_idx) & set(test_idx)), 0)
                for idx in test_idx:
                    test_appearances[idx] += 1

            expected_apps = math.comb(n_splits - 1, k_test - 1)
            self.assertTrue(all(c == expected_apps for c in test_appearances))


class QuantBookBoundaryTests(unittest.TestCase):
    def test_missing_and_failing_cli_binary_errors_and_mock_cli_roundtrip(self) -> None:
        qb_missing = QuantBook(data_dir="/tmp/nonexistent", cli_binary=None)
        qb_missing.cli_binary = None
        with self.assertRaises(RuntimeError):
            qb_missing.list_datasets()

        with self.assertRaises(ValueError):
            qb_missing.indicator("nonexistent_oscillator", [1.0, 2.0, 3.0], period=2)

        self.assertEqual(qb_missing.indicator("  SMA ", [2.0, 4.0, 6.0], period=2), [None, 3.0, 5.0])

        with tempfile.TemporaryDirectory() as tmp:
            fake_cli = Path(tmp) / "fake_quantlab_cli.py"
            fake_cli.write_text(
                "#!/usr/bin/env python3\n"
                "import json, sys\n"
                "if '--params-json' in sys.argv:\n"
                "    idx = sys.argv.index('--params-json')\n"
                "    p = json.loads(sys.argv[idx + 1])\n"
                "    if p.get('fail'):\n"
                "        sys.stderr.write('simulated engine failure\\n')\n"
                "        sys.exit(42)\n"
                "    print(json.dumps({'status': 'completed', 'echo_params': p}))\n"
                "else:\n"
                "    print(json.dumps([{'name': 'spy-1m', 'rows': 390}]))\n",
                encoding="utf-8",
            )
            if os.name == "nt":
                launcher = Path(tmp) / "fake_quantlab_cli.cmd"
                launcher.write_text(
                    f'@echo off\r\n"{sys.executable}" "{fake_cli}" %*\r\n',
                    encoding="utf-8",
                )
            else:
                fake_cli.chmod(fake_cli.stat().st_mode | stat.S_IEXEC)
                launcher = fake_cli

            qb = QuantBook(data_dir=tmp, cli_binary=str(launcher))
            self.assertEqual(qb.list_datasets(), [{"name": "spy-1m", "rows": 390}])
            res = qb.run_backtest("proj-1", "spy-1m", parameters={"fast": 10, "slow": 30})
            self.assertEqual(res["status"], "completed")
            self.assertEqual(res["echo_params"], {"fast": 10, "slow": 30})

            with self.assertRaisesRegex(RuntimeError, "simulated engine failure"):
                qb.run_backtest("proj-1", "spy-1m", parameters={"fail": True})

    def test_sdk_version_is_synced(self) -> None:
        self.assertEqual(quantlab.__version__, "3.5.0")


if __name__ == "__main__":
    unittest.main()
