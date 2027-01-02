"""End-to-end subprocess NDJSON protocol, causal micro-batch, trial reset isolation, and boundary tests for runtime/python_worker.py."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKER_SCRIPT = REPO_ROOT / "runtime" / "python_worker.py"


class WorkerClient:
    """Thin synchronous NDJSON RPC harness talking to a live python_worker.py subprocess."""

    def __init__(self, project_dir: Path, entry_file: str = "main.py") -> None:
        self.proc = subprocess.Popen(
            [sys.executable, str(WORKER_SCRIPT), str(project_dir), entry_file],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def rpc(self, payload: dict[str, Any]) -> dict[str, Any]:
        assert self.proc.stdin is not None and self.proc.stdout is not None
        self.proc.stdin.write(json.dumps(payload) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            err = self.proc.stderr.read() if self.proc.stderr else ""
            raise RuntimeError(f"Worker EOF (rc={self.proc.poll()}): {err}")
        return json.loads(line)

    def close(self) -> None:
        try:
            if self.proc.poll() is None:
                self.rpc({"op": "shutdown"})
                self.proc.wait(timeout=5)
        finally:
            for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
                if stream is not None:
                    stream.close()
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait(timeout=2)


class PythonWorkerIpcBoundaryTests(unittest.TestCase):
    def _spawn_with_code(self, code: str) -> tuple[tempfile.TemporaryDirectory[str], WorkerClient]:
        tmp = tempfile.TemporaryDirectory()
        pdir = Path(tmp.name)
        (pdir / "main.py").write_text(textwrap.dedent(code), encoding="utf-8")
        return tmp, WorkerClient(pdir)

    def test_missing_cli_args_and_missing_subclass_exit_with_clear_codes(self) -> None:
        p_args = subprocess.run(
            [sys.executable, str(WORKER_SCRIPT)],
            capture_output=True,
            text=True,
            timeout=5,
        )
        self.assertEqual(p_args.returncode, 2)
        self.assertIn("Usage:", p_args.stderr)

        with tempfile.TemporaryDirectory() as tmp:
            pdir = Path(tmp)
            (pdir / "main.py").write_text("x = 42\n", encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(WORKER_SCRIPT), str(pdir), "main.py"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("No QCAlgorithm subclass found", proc.stderr)

    def test_stdout_print_injection_cannot_corrupt_ndjson_protocol_channel(self) -> None:
        tmp, client = self._spawn_with_code(
            """
            import sys
            from AlgorithmImports import QCAlgorithm

            class NoisyStrategy(QCAlgorithm):
                def initialize(self):
                    print('{"ok": false, "injected": true}')
                    sys.stdout.write("partial-without-newline")

                def on_bar(self, bar):
                    print(f"bar close={bar.close}")
                    self.market_order(bar.symbol, 1.5, tag="clean-order")
            """
        )
        try:
            init_resp = client.rpc({"op": "initialize", "parameters": {}, "object_store": {}})
            self.assertTrue(init_resp["ok"])
            log_msgs = [
                a["message"] for a in init_resp["actions"] if a.get("action") == "log"
            ]
            self.assertTrue(any('{"ok": false, "injected": true}' in m for m in log_msgs))
            self.assertTrue(any("partial-without-newline" in m for m in log_msgs))

            bar_resp = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": 1_700_000_000_000_000_000,
                    "bar": {
                        "symbol": "SPY",
                        "ts_ns": 1_700_000_000_000_000_000,
                        "open": 500.0,
                        "high": 502.0,
                        "low": 499.0,
                        "close": 501.0,
                        "volume": 10000.0,
                    },
                }
            )
            self.assertTrue(bar_resp["ok"])
            orders = [a for a in bar_resp["actions"] if a.get("action") == "submit_order"]
            self.assertEqual(len(orders), 1)
            self.assertEqual(orders[0]["request"]["quantity"], 1.5)
        finally:
            client.close()
            tmp.cleanup()

    def test_worker_pool_reset_completely_isolates_state_across_trials(self) -> None:
        tmp, client = self._spawn_with_code(
            """
            from AlgorithmImports import QCAlgorithm

            class StatefulTrialStrategy(QCAlgorithm):
                def initialize(self):
                    self.mult = float(self.get_parameter("mult", 1.0))
                    if not hasattr(self, "counter"):
                        self.counter = 0
                    self.sma_h = self.sma("AAPL", 5)

                def on_bar(self, bar):
                    self.counter += 1
                    hist_n = len(self.history("AAPL", 50))
                    saved = self.object_store.read("secret", "NONE")
                    self.object_store.save("secret", "LEAKED_FROM_TRIAL_1")
                    self.plot("Diag", "state", self.counter * 100 + hist_n)
                    self.plot("Diag", "nan_ignored", float("nan"))
                    self.log(f"mult={self.mult}|saved={saved}")
            """
        )
        try:
            r1 = client.rpc({"op": "initialize", "parameters": {"mult": 2.0}, "object_store": {}})
            self.assertTrue(r1["ok"])
            self.assertEqual(len(r1["indicators"]), 1)

            b1 = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": 100,
                    "history_delta": [
                        {"symbol": "AAPL", "ts_ns": 100, "open": 10, "high": 11, "low": 9, "close": 10.5, "volume": 100}
                    ],
                    "bar": {"symbol": "AAPL", "ts_ns": 100, "open": 10, "high": 11, "low": 9, "close": 10.5, "volume": 100},
                }
            )
            self.assertTrue(b1["ok"])

            r2 = client.rpc({"op": "reset", "parameters": {"mult": 9.0}, "object_store": {}})
            self.assertTrue(r2["ok"])

            b2 = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": 200,
                    "bar": {"symbol": "AAPL", "ts_ns": 200, "open": 20, "high": 21, "low": 19, "close": 20.5, "volume": 100},
                }
            )
            self.assertTrue(b2["ok"])
            plots = [a for a in b2["actions"] if a.get("action") == "plot"]
            logs = [a["message"] for a in b2["actions"] if a.get("action") == "log"]
            self.assertEqual(len(plots), 1)
            self.assertEqual(plots[0]["value"], 100.0)
            self.assertIn("mult=9.0|saved=NONE", logs)
        finally:
            client.close()
            tmp.cleanup()

    def test_batch_events_causal_flushed_at_and_universe_normalization_boundaries(self) -> None:
        tmp, client = self._spawn_with_code(
            """
            from AlgorithmImports import QCAlgorithm

            class BatchBoundaryStrategy(QCAlgorithm):
                def on_bar(self, bar):
                    if bar.close >= 105.0:
                        self.limit_order(bar.symbol, 2.0, bar.close, venue="SMART")
                    elif bar.close <= 90.0:
                        self.ema(bar.symbol, 12)

                def on_universe_selection(self, candidates):
                    return ["  aapl ", "", "   ", "msft"]
            """
        )
        try:
            client.rpc({"op": "initialize"})

            def make_ev(ts: int, close: float) -> dict[str, Any]:
                return {
                    "op": "on_bar",
                    "ts_ns": ts,
                    "bar": {"symbol": "BTCUSDT", "ts_ns": ts, "open": close, "high": close, "low": close, "close": close, "volume": 1.0},
                }

            empty_b = client.rpc({"op": "batch_events", "events": []})
            self.assertTrue(empty_b["ok"])
            self.assertIsNone(empty_b.get("flushed_at"))

            silent = client.rpc({"op": "batch_events", "events": [make_ev(i, 100.0) for i in range(1, 11)]})
            self.assertTrue(silent["ok"])
            self.assertEqual(silent["actions"], [])
            self.assertIsNone(silent.get("flushed_at"))

            first_hit = client.rpc(
                {
                    "op": "batch_events",
                    "events": [make_ev(101, 106.0), make_ev(102, 107.0), make_ev(103, 108.0)],
                }
            )
            self.assertEqual(first_hit.get("flushed_at"), 0)
            self.assertEqual(len(first_hit["actions"]), 1)
            self.assertEqual(first_hit["actions"][0]["request"]["venue"], "SMART")

            ind_hit = client.rpc(
                {
                    "op": "batch_events",
                    "events": [
                        make_ev(201, 100.0),
                        make_ev(202, 100.0),
                        make_ev(203, 100.0),
                        make_ev(204, 88.0),
                        make_ev(205, 106.0),
                    ],
                }
            )
            self.assertEqual(ind_hit.get("flushed_at"), 3)
            self.assertEqual(len(ind_hit["indicators"]), 1)
            self.assertEqual(ind_hit["actions"], [])

            univ_hit = client.rpc(
                {
                    "op": "batch_events",
                    "events": [
                        make_ev(301, 100.0),
                        {"op": "on_universe_selection", "ts_ns": 302, "candidates": [{"symbol": "aapl"}]},
                        make_ev(303, 109.0),
                    ],
                }
            )
            self.assertEqual(univ_hit.get("flushed_at"), 1)
            self.assertEqual(univ_hit.get("selected_symbols"), ["AAPL", "MSFT"])
            self.assertEqual(univ_hit["actions"], [])
        finally:
            client.close()
            tmp.cleanup()

    def test_both_on_bar_and_on_data_defined_dispatches_only_on_bar_once(self) -> None:
        tmp, client = self._spawn_with_code(
            """
            from AlgorithmImports import QCAlgorithm

            class DualHandlerStrategy(QCAlgorithm):
                def initialize(self):
                    self.calls = 0

                def on_bar(self, bar):
                    self.calls += 1
                    self.plot("Calls", "count", float(self.calls))

                def on_data(self, data):
                    self.calls += 100
                    self.plot("Calls", "count", float(self.calls))
            """
        )
        try:
            init_r = client.rpc({"op": "initialize"})
            self.assertTrue(any("prevent duplicate execution" in a.get("message", "") for a in init_r["actions"]))

            bar_r = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": 1,
                    "bar": {"symbol": "SPY", "ts_ns": 1, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1},
                }
            )
            plots = [a for a in bar_r["actions"] if a.get("action") == "plot"]
            self.assertEqual(len(plots), 1)
            self.assertEqual(plots[0]["value"], 1.0)
        finally:
            client.close()
            tmp.cleanup()

    def test_exception_and_malformed_json_survival_on_resident_worker(self) -> None:
        tmp, client = self._spawn_with_code(
            """
            from AlgorithmImports import QCAlgorithm

            class FaultyStrategy(QCAlgorithm):
                def on_bar(self, bar):
                    if bar.close == 0.0:
                        _ = 1.0 / bar.close
                    self.market_order(bar.symbol, 1.0)
            """
        )
        try:
            client.rpc({"op": "initialize"})
            assert client.proc.stdin is not None and client.proc.stdout is not None
            client.proc.stdin.write("{corrupt-json\n")
            client.proc.stdin.flush()
            bad_json_resp = json.loads(client.proc.stdout.readline())
            self.assertFalse(bad_json_resp["ok"])
            self.assertIn("JSONDecodeError", bad_json_resp["error"])

            err_r = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": 10,
                    "bar": {"symbol": "SPY", "ts_ns": 10, "open": 0, "high": 0, "low": 0, "close": 0.0, "volume": 1},
                }
            )
            self.assertFalse(err_r["ok"])
            self.assertIn("ZeroDivisionError", err_r["error"])

            ok_r = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": 20,
                    "bar": {"symbol": "SPY", "ts_ns": 20, "open": 10, "high": 10, "low": 10, "close": 10.0, "volume": 1},
                }
            )
            self.assertTrue(ok_r["ok"])
            self.assertEqual(len(ok_r["actions"]), 1)
        finally:
            client.close()
            tmp.cleanup()

    def test_history_ring_buffer_pit_gating_ledoit_wolf_basket_and_all_order_primitives(self) -> None:
        tmp, client = self._spawn_with_code(
            """
            from AlgorithmImports import QCAlgorithm

            class InstitutionalApiStrategy(QCAlgorithm):
                def initialize(self):
                    self._history_cap = 3

                def on_bar(self, bar):
                    if bar.symbol == "RESET_TEST":
                        self.log(f"after_reset_len={len(self.history('AAPL', 10))}|k={self.object_store.read('k1', 'GONE')}")
                        return
                    h = self.history("AAPL", 10)
                    fund = self.fundamental("AAPL")
                    earn = self.earnings("AAPL")
                    weights = self.optimize_equity_basket(
                        {"AAPL": 2.5, "MSFT": 0.5, "NVDA": -0.5, "GOOG": -2.0},
                        mandate="dollar_neutral_long_short",
                        gross_leverage=2.0,
                        max_weight=0.60,
                    )
                    single_w = self.optimize_equity_basket({"ONLY": 1.0})
                    self.amend_order("ord-123", new_limit_price=199.5, new_quantity=5.0)
                    self.quote_two_sided("AAPL", 199.0, 10.0, 201.0, 10.0, 0.5)
                    self.twap_order("AAPL", 100.0, duration_secs=300, slice_count=5)
                    self.vwap_order("AAPL", -50.0, duration_secs=600, bucket_count=6)
                    self.pov_order("AAPL", 25.0, participation_rate=0.10)
                    self.iceberg_order("AAPL", 40.0, display_qty=5.0, limit_price=198.0)
                    self.bracket_order("AAPL", 10.0, take_profit=215.0, stop_loss=190.0)
                    self.trailing_stop_order("AAPL", -10.0, trailing_pct=-1.5)
                    self.market_on_open("AAPL", 5.0)
                    self.limit_on_close("AAPL", -5.0, 202.0)
                    self.iron_condor("SPY", "SPY261218P00540000", "SPY261218P00550000", "SPY261218C00600000", "SPY261218C00610000", quantity=1.0, min_credit=2.5)
                    self.vertical_spread("SPY", "SPY261218C00580000", "SPY261218C00590000", quantity=2.0, net_limit_price=3.2)
                    self.log(
                        f"hlen={len(h)}|last={h[-1]['close'] if h else -1}|"
                        f"pe={fund.get('pe_ratio') if fund else None}|"
                        f"dte={earn.get('days_to_next')}|"
                        f"single={single_w.get('ONLY')}|"
                        f"wsum={(round(sum(weights.values()), 6) + 0.0)}|"
                        f"gsum={round(sum(abs(v) for v in weights.values()), 6)}|"
                        f"wmax={round(max(abs(v) for v in weights.values()), 6)}"
                    )
            """
        )
        try:
            client.rpc({"op": "initialize", "object_store": {"k1": "V1", "k2": "V2"}})
            day_ns = 86_400_000_000_000
            t_now = 10 * day_ns
            resp = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": t_now,
                    "object_store_delta": {"k1": "UPDATED"},
                    "object_store_removed": ["k1"],
                    "pit_fundamentals": [
                        {"symbol": "AAPL", "filing_ts_ns": 5 * day_ns, "pe_ratio": 24.0},
                        {"symbol": "AAPL", "filing_ts_ns": 12 * day_ns, "pe_ratio": 99.0},
                    ],
                    "pit_earnings": [
                        {"symbol": "AAPL", "announce_ts_ns": 15 * day_ns, "eps_surprise_pct": 8.0}
                    ],
                    "history_delta": [
                        {"symbol": "AAPL", "ts_ns": 1, "open": 1, "high": 1, "low": 1, "close": 101.0, "volume": 1},
                        {"symbol": "AAPL", "ts_ns": 2, "open": 1, "high": 1, "low": 1, "close": 102.0, "volume": 1},
                        {"symbol": "AAPL", "ts_ns": 2, "open": 1, "high": 1, "low": 1, "close": 102.5, "volume": 2},
                        {"symbol": "AAPL", "ts_ns": 3, "open": 1, "high": 1, "low": 1, "close": 103.0, "volume": 1},
                        {"symbol": "AAPL", "ts_ns": 4, "open": 1, "high": 1, "low": 1, "close": 104.0, "volume": 1},
                    ],
                    "bar": {"symbol": "AAPL", "ts_ns": t_now, "open": 104, "high": 104, "low": 104, "close": 104.0, "volume": 1},
                }
            )
            self.assertTrue(resp["ok"])
            action_types = [a.get("action") for a in resp["actions"]]
            self.assertIn("amend_order", action_types)
            self.assertIn("quote_two_sided", action_types)
            self.assertIn("submit_algo_order", action_types)
            self.assertIn("submit_combo", action_types)

            t_stops = [
                a for a in resp["actions"]
                if a.get("action") == "submit_order" and a["request"].get("order_type") == "trailing_stop"
            ]
            self.assertEqual(t_stops[0]["request"]["trailing_pct"], 1.5)

            log_line = [a["message"] for a in resp["actions"] if a.get("action") == "log"][0]
            self.assertIn("hlen=3|last=104.0|pe=24.0|dte=5|single=0.0|", log_line)
            self.assertIn("wsum=0.0|gsum=2.0|", log_line)
            wmax = float(log_line.split("wmax=")[1])
            self.assertLessEqual(wmax, 0.600001)

            reset_hist_resp = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": t_now + 60,
                    "history_reset": True,
                    "bar": {"symbol": "RESET_TEST", "ts_ns": t_now + 60, "open": 1, "high": 1, "low": 1, "close": 1.0, "volume": 1},
                }
            )
            self.assertTrue(reset_hist_resp["ok"])
            r_log = [a["message"] for a in reset_hist_resp["actions"] if a.get("action") == "log"][0]
            self.assertEqual(r_log, "after_reset_len=0|k=GONE")
        finally:
            client.close()
            tmp.cleanup()

    def test_ledoit_wolf_25_bar_covariance_branch_with_zero_price_guard_in_equity_basket(self) -> None:
        tmp, client = self._spawn_with_code(
            """
            from AlgorithmImports import QCAlgorithm

            class LwBasketStrategy(QCAlgorithm):
                def on_bar(self, bar):
                    w_ls = self.optimize_equity_basket(
                        {"S1": 1.5, "S2": 0.8, "S3": -0.7, "S4": -1.6},
                        mandate="130_30",
                        max_weight=0.70,
                        prev_weights={"S1": 0.4, "S2": 0.0, "S3": 0.0, "S4": -0.15},
                        turnover_penalty=0.05,
                    )
                    w_lo = self.optimize_equity_basket(
                        {"S1": 1.0, "S2": 1.0, "S3": 1.0, "S4": 1.0},
                        mandate="long_only",
                        max_weight=0.10,
                    )
                    self.log(
                        f"lo_max={round(max(w_lo.values()), 6)}|"
                        f"lo_sum={round(sum(w_lo.values()), 6)}|"
                        f"ls_finite={all(v == v for v in w_ls.values())}"
                    )
            """
        )
        try:
            client.rpc({"op": "initialize"})
            hist = []
            for t in range(1, 26):
                for idx, sym in enumerate(("S1", "S2", "S3", "S4")):
                    px = 0.0 if (t == 1 and sym == "S1") else (100.0 if sym == "S2" else 100.0 + (idx - 1.5) * t * 0.8 + (t % 3))
                    hist.append({"symbol": sym, "ts_ns": t, "open": px, "high": px, "low": px, "close": px, "volume": 100.0})
            r = client.rpc(
                {
                    "op": "on_bar",
                    "ts_ns": 30,
                    "history_delta": hist,
                    "bar": {"symbol": "S1", "ts_ns": 30, "open": 110, "high": 110, "low": 110, "close": 110.0, "volume": 100},
                }
            )
            self.assertTrue(r["ok"])
            msg = [a["message"] for a in r["actions"] if a.get("action") == "log"][0]
            self.assertEqual(msg, "lo_max=0.1|lo_sum=0.4|ls_finite=True")
        finally:
            client.close()
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
