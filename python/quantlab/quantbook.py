"""Programmable QuantBook research client with zero-copy Arrow/Parquet reads and CLI integration."""

from __future__ import annotations

import json
import mmap
import os
import shutil
import struct
import subprocess
from pathlib import Path
from typing import Any, Mapping, Sequence

from .factors import FactorTearsheet, analyze_factor
from .indicators import batch_ema, batch_rsi, batch_sma, batch_zscore

_QLARW_MAGIC = b"QLARW01\x00"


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
        """Loads a single Parquet file or Hive-partitioned (`year=YYYY/month=MM`) directory via Apache Arrow."""
        try:
            import pyarrow.dataset as ds  # type: ignore[import-not-found]
            import pyarrow.parquet as pq  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "Install optional Arrow extra (`pip install -e './python[arrow]'`) for zero-copy Parquet reads"
            ) from exc
        p = Path(path)
        if p.is_dir():
            return ds.dataset(str(p), format="parquet", partitioning="hive").to_table()
        return pq.read_table(str(p), memory_map=memory_map)

    def load_bars_df(self, path: str | Path) -> Any:
        table = self.load_parquet(path, memory_map=True)
        return table.to_pandas()

    def load_qlarw_mmap(
        self,
        path: str | Path,
        symbols: Sequence[str] | None = None,
        periods: int | None = None,
        as_arrow: bool = False,
    ) -> Any:
        """Reads an 8-byte-aligned `QLARW01` memory-mapped columnar bar snapshot with zero JSON float parsing."""
        p = Path(path)
        sz = p.stat().st_size
        if sz < 32:
            return {}
        sym_filter = {s.strip().upper() for s in symbols} if symbols else None
        fd = os.open(str(p), os.O_RDONLY | getattr(os, "O_BINARY", 0))
        mm = None
        try:
            mm = mmap.mmap(fd, sz, access=mmap.ACCESS_READ)
            if mm[:8] != _QLARW_MAGIC:
                raise ValueError(f"Invalid QLARW01 magic header in {p}")
            _ver, n_rows, sym_count, dict_bytes, _seq = struct.unpack_from("<IIIIQ", mm, 8)
            if n_rows == 0:
                return {}
            syms: list[str] = []
            pos = 32
            dict_end = 32 + dict_bytes
            for _ in range(sym_count):
                if pos + 2 > dict_end:
                    break
                (slen,) = struct.unpack_from("<H", mm, pos)
                pos += 2
                syms.append(bytes(mm[pos : pos + slen]).decode("utf-8", errors="replace").upper())
                pos += slen
            off_ids = 32 + dict_bytes
            ids_padded = (n_rows * 2 + 7) & ~7
            col_bytes = n_rows * 8
            off_ts = off_ids + ids_padded
            off_o = off_ts + col_bytes
            off_h = off_o + col_bytes
            off_l = off_h + col_bytes
            off_c = off_l + col_bytes
            off_v = off_c + col_bytes
            if as_arrow:
                try:
                    import pyarrow as pa  # type: ignore[import-not-found]

                    sym_ids_t = struct.unpack_from(f"<{n_rows}H", mm, off_ids)
                    return pa.RecordBatch.from_arrays(
                        [
                            pa.array([syms[sid] if sid < len(syms) else "" for sid in sym_ids_t]),
                            pa.Buffer.from_pybytes(bytes(mm[off_ts : off_ts + col_bytes])),
                        ],
                        names=["symbol", "ts_ns_raw"],
                    )
                except ImportError:
                    pass
            sym_ids = struct.unpack_from(f"<{n_rows}H", mm, off_ids)
            ts_col = struct.unpack_from(f"<{n_rows}q", mm, off_ts)
            o_col = struct.unpack_from(f"<{n_rows}d", mm, off_o)
            h_col = struct.unpack_from(f"<{n_rows}d", mm, off_h)
            l_col = struct.unpack_from(f"<{n_rows}d", mm, off_l)
            c_col = struct.unpack_from(f"<{n_rows}d", mm, off_c)
            v_col = struct.unpack_from(f"<{n_rows}d", mm, off_v)
        finally:
            if mm is not None:
                mm.close()
            os.close(fd)

        grouped: dict[str, dict[str, list[Any]]] = {}
        for i in range(n_rows):
            sid = sym_ids[i]
            s = syms[sid] if sid < len(syms) else ""
            if sym_filter is not None and s not in sym_filter:
                continue
            bucket = grouped.get(s)
            if bucket is None:
                bucket = {"ts_ns": [], "open": [], "high": [], "low": [], "close": [], "volume": []}
                grouped[s] = bucket
            bucket["ts_ns"].append(ts_col[i])
            bucket["open"].append(o_col[i])
            bucket["high"].append(h_col[i])
            bucket["low"].append(l_col[i])
            bucket["close"].append(c_col[i])
            bucket["volume"].append(v_col[i])
        if periods is not None and periods > 0:
            for s, cols in grouped.items():
                if len(cols["ts_ns"]) > periods:
                    for k in cols:
                        cols[k] = cols[k][-periods:]
        return grouped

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
