"""Resource monitoring (OPS-005): disk use of QUANTLAB_HOME and free space. Read-only."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

_SECTIONS = ("db", "data", "runs", "strategies", "golden", "models", "logs", "backups", "engine", "paper")
LOW_DISK_FRACTION = 0.05


@dataclass(frozen=True)
class Resources:
    home: str
    sections: dict[str, int]  # bytes used per top-level folder
    total_bytes: int  # disk holding the home
    free_bytes: int
    low_disk: bool


def _tree_size(root: Path) -> int:
    total = 0
    for path in root.rglob("*"):
        try:
            if path.is_file() and not path.is_symlink():
                total += path.stat().st_size
        except OSError:  # a file vanished while walking (running engine, log rotation)
            continue
    return total


def collect(home: Path) -> Resources:
    usage = shutil.disk_usage(home)
    sections = {name: _tree_size(home / name) for name in _SECTIONS if (home / name).is_dir()}
    return Resources(
        str(home), sections, usage.total, usage.free, usage.free < usage.total * LOW_DISK_FRACTION
    )
