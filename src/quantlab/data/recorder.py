"""Recording real-time quotes (DATA-013): append-only JSONL per UTC day, every quote with its data state.

A recording keeps the state the feed reported. SIMULATED or DELAYED quotes never become "live" here, and
minute bars
can only be built from LIVE quotes, so a recording of the mock feed cannot be imported as live data.
"""

from __future__ import annotations

import csv
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from quantlab.data.market_data import DataState, Quote

_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,79}$")


class RecordingError(RuntimeError):
    pass


@dataclass(frozen=True)
class RecordingSummary:
    name: str
    quotes: int
    by_state: dict[str, int]
    files: list[str]


def _folder(root: Path, name: str) -> Path:
    if not _NAME.match(name):
        raise RecordingError(f"invalid recording name {name!r}: use lowercase letters, digits, '.', '_', '-'")
    return root / name


def _row(q: Quote) -> dict[str, Any]:
    return {
        "symbol": q.symbol,
        "state": q.state.value,
        "source": q.source,
        "received_ts": q.received_ts.isoformat(),
        "exchange_ts": q.exchange_ts.isoformat() if q.exchange_ts else None,
        "bid": q.bid,
        "ask": q.ask,
        "last": q.last,
        "bid_size": q.bid_size,
        "ask_size": q.ask_size,
        "last_size": q.last_size,
        "volume": q.volume,
        "flags": list(q.flags),
    }


def record(root: Path, name: str, quotes: Iterable[Quote], *, flush_every: int = 50) -> RecordingSummary:
    """Append ``quotes`` until the iterable ends. Existing files are only ever appended to."""
    folder = _folder(root, name)
    folder.mkdir(parents=True, exist_ok=True)
    counts: Counter[str] = Counter()
    handles: dict[str, Any] = {}
    try:
        for q in quotes:
            day = q.received_ts.astimezone(UTC).date().isoformat()
            handle = handles.get(day)
            if handle is None:
                handle = handles[day] = (folder / f"{day}.jsonl").open("a", encoding="utf-8")
            handle.write(json.dumps(_row(q), sort_keys=True) + "\n")
            counts[q.state.value] += 1
            if sum(counts.values()) % flush_every == 0:
                handle.flush()
    finally:
        for handle in handles.values():
            handle.close()
    return RecordingSummary(name, sum(counts.values()), dict(counts), sorted(handles))


def list_recordings(root: Path) -> list[RecordingSummary]:
    if not root.is_dir():
        return []
    out = []
    for folder in sorted(p for p in root.iterdir() if p.is_dir()):
        counts: Counter[str] = Counter(row["state"] for row in read_rows(root, folder.name))
        out.append(
            RecordingSummary(
                folder.name,
                sum(counts.values()),
                dict(counts),
                sorted(p.stem for p in folder.glob("*.jsonl")),
            )
        )
    return out


def read_rows(root: Path, name: str) -> Iterator[dict[str, Any]]:
    folder = _folder(root, name)
    if not folder.is_dir():
        raise RecordingError(f"unknown recording {name!r}")
    for path in sorted(folder.glob("*.jsonl")):
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                try:
                    yield json.loads(line)
                except ValueError as exc:  # e.g. the recorder was killed mid-line
                    if not line.endswith("\n"):
                        continue
                    raise RecordingError(f"corrupt line in {path}") from exc


def _minute_bars(rows: Iterable[dict[str, Any]]) -> dict[tuple[str, datetime], dict[str, float]]:
    """OHLCV per (symbol, minute end) from LIVE quotes without flags. Volume is the rise of the session
    total."""
    bars: dict[tuple[str, datetime], dict[str, float]] = {}
    last_total: dict[str, float] = defaultdict(lambda: float("nan"))
    for row in rows:
        price = row.get("last")
        if row["state"] != DataState.LIVE.value or row.get("flags") or not price or price <= 0:
            continue
        ts = datetime.fromisoformat(row.get("exchange_ts") or row["received_ts"]).astimezone(UTC)
        minute = ts.replace(second=0, microsecond=0)
        key = (row["symbol"], minute)
        bar = bars.get(key)
        if bar is None:
            bar = bars[key] = {"open": price, "high": price, "low": price, "close": price, "volume": 0.0}
        bar["high"], bar["low"], bar["close"] = max(bar["high"], price), min(bar["low"], price), price
        total = row.get("volume")
        if total is not None:
            previous = last_total[row["symbol"]]
            if previous == previous and total >= previous:  # not NaN and not a session reset
                bar["volume"] += total - previous
            last_total[row["symbol"]] = total
    return bars


def export_minute_bars(root: Path, name: str, target: Path, symbol: str) -> int:
    """Write one symbol's minute bars as CSV for `quantlab data import`. Never overwrites; LIVE quotes
    only."""
    if target.exists():
        raise RecordingError(f"{target} already exists")
    bars = {k: v for k, v in _minute_bars(read_rows(root, name)).items() if k[0] == symbol}
    if not bars:
        raise RecordingError(
            f"recording {name!r} has no unflagged LIVE quotes for {symbol}; bars need real-time data"
        )
    with target.open("x", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["timestamp", "open", "high", "low", "close", "volume"])
        for (_, minute), bar in sorted(bars.items(), key=lambda kv: kv[0][1]):
            writer.writerow(
                [minute.isoformat(), bar["open"], bar["high"], bar["low"], bar["close"], bar["volume"]]
            )
    return len(bars)
