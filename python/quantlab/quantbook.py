"""Programmable QuantBook research client with zero-copy Arrow/Parquet reads and CLI integration."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any, Mapping, Sequence

from .factors import FactorTearsheet, analyze_factor
from .indicators import batch_ema, batch_rsi, batch_sma, batch_zscore


class QuantBook:
    """Jupyter / VS Code research interface backed by QuantLab local Parquet data & headless CLI."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        cli_binary: str | None = None,
    ) -> None:
        self.data_dir = Path(data_dir or os.environ.get("QUANTLAB_DATA_DIR") or "data")
        self.cli_binary = cli_binary or shutil.which("quantlab")

    def _run_cli_json(self, args: Sequence[str]) -> Any:
        if not self.cli_binary:
            raise RuntimeError(
                "quantlab CLI binary not found on PATH; pass cli_binary=... or build crates/quantlab-cli"
            )
        proc = subprocess.run(
            [self.cli_binary, "--data-dir", str(self.data_dir), "--json", *args],
            check=False,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"quantlab CLI failed ({proc.returncode}): {proc.stderr.strip() or proc.stdout.strip()}"
            )
        return json.loads(proc.stdout)

    def list_datasets(self) -> list[dict[str, Any]]:
        return list(self._run_cli_json(["data", "list"]))

    def load_parquet(self, path: str | Path, memory_map: bool = True) -> Any:
        """Loads a Parquet dataset using zero-copy Apache Arrow memory mapping when `pyarrow` is installed."""
        try:
            import pyarrow.parquet as pq  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "Install optional Arrow extra (`pip install -e './python[arrow]'`) for zero-copy Parquet reads"
            ) from exc
        return pq.read_table(str(path), memory_map=memory_map)

    def load_bars_df(self, path: str | Path) -> Any:
        table = self.load_parquet(path, memory_map=True)
        return table.to_pandas()

    def run_backtest(
        self,
        project_id: str,
        dataset: str,
        parameters: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        args = ["backtest", "run", "--project", project_id, "--dataset", dataset]
        if parameters:
            args.extend(["--params-json", json.dumps(dict(parameters))])
        return dict(self._run_cli_json(args))

    def indicator(self, kind: str, values: Sequence[float], period: int = 20) -> list[float | None]:
        k = kind.strip().lower()
        if k == "sma":
            return batch_sma(values, period)
        if k == "ema":
            return batch_ema(values, period)
        if k == "rsi":
            return batch_rsi(values, period)
        if k == "zscore":
            return batch_zscore(values, period)
        raise ValueError(f"Unsupported indicator '{kind}'; choose from sma, ema, rsi, zscore")

    def analyze_factor(
        self,
        factor_panel: Mapping[str, Sequence[float]],
        price_panel: Mapping[str, Sequence[float]],
        periods: Sequence[int] = (1, 5, 10, 20),
        quantiles: int = 5,
    ) -> FactorTearsheet:
        return analyze_factor(
            factor_panel=factor_panel,
            price_panel=price_panel,
            periods=periods,
            quantiles=quantiles,
        )
