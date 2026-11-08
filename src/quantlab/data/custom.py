"""User-defined custom datasets (DATA-010): any dated numeric table (macro series, signals, sentiment ...).

Each version is an immutable copy named by its content hash, with declared provenance, so results can name
the exact
data they used. ``attach`` copies a version into a strategy folder, where LEAN's ``PythonData`` can read it
(ENG-013),
and changes the strategy's version as any other file would.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from quantlab.data.schema import Provenance

_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,79}$")
META = "versions.json"


class CustomDataError(RuntimeError):
    pass


@dataclass(frozen=True)
class CustomVersion:
    name: str
    sha256: str
    provenance: str
    source: str
    rows: int
    columns: tuple[str, ...]
    created_at: str


def _parse(path: Path) -> pd.DataFrame:
    try:
        frame = pd.read_csv(path)
    except (OSError, ValueError) as exc:
        raise CustomDataError(f"cannot read {path}: {exc}") from exc
    if frame.shape[1] < 2 or frame.empty:
        raise CustomDataError("a custom dataset needs a date column first and at least one value column")
    dates = pd.to_datetime(frame.iloc[:, 0], errors="coerce", utc=True)
    if dates.isna().any():
        raise CustomDataError(
            f"unreadable dates in the first column (row {int(dates.isna().to_numpy().argmax()) + 2})"
        )
    if dates.duplicated().any():
        raise CustomDataError("duplicate dates in the first column")
    if not dates.is_monotonic_increasing:
        raise CustomDataError("dates must be in ascending order")
    values = frame.iloc[:, 1:].apply(pd.to_numeric, errors="coerce")
    bad = [str(c) for c in values.columns if values[c].isna().any()]
    if bad:
        raise CustomDataError(f"non-numeric or empty values in: {', '.join(bad)}")
    out = values.copy()
    out.index = pd.DatetimeIndex(dates, name="ts")
    return out


class CustomDataStore:
    def __init__(self, root: Path) -> None:
        self._root = root

    def _folder(self, name: str) -> Path:
        if not _NAME.match(name):
            raise CustomDataError(f"invalid name {name!r}: use lowercase letters, digits, '.', '_', '-'")
        return self._root / name

    def _versions(self, name: str) -> list[CustomVersion]:
        path = self._folder(name) / META
        if not path.is_file():
            return []
        rows = json.loads(path.read_text(encoding="utf-8"))
        return [CustomVersion(**{**r, "columns": tuple(r["columns"])}) for r in rows]

    def add(self, name: str, source_file: Path, *, provenance: Provenance, source: str) -> CustomVersion:
        """Validate and store a new version. Adding identical content returns the existing version."""
        if not source.strip():
            raise CustomDataError("state where the data came from (source)")
        folder = self._folder(name)
        frame = _parse(source_file)
        digest = hashlib.sha256(source_file.read_bytes()).hexdigest()
        versions = self._versions(name)
        if versions and versions[-1].provenance != provenance.value:
            raise CustomDataError(
                f"{name!r} was declared {versions[-1].provenance}; provenance cannot change"
            )
        for version in versions:
            if version.sha256 == digest:
                return version
        folder.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source_file, folder / f"{digest}.csv")
        entry = CustomVersion(
            name, digest, provenance.value, source, len(frame), tuple(map(str, frame.columns)),
            datetime.now(UTC).isoformat(),
        )  # fmt: skip
        rows = [v.__dict__ for v in [*versions, entry]]
        temporary = folder / f"{META}.tmp"
        temporary.write_text(json.dumps(rows, indent=1, default=list), encoding="utf-8")
        temporary.replace(folder / META)
        return entry

    def names(self) -> list[str]:
        if not self._root.is_dir():
            return []
        return sorted(p.name for p in self._root.iterdir() if (p / META).is_file())

    def version(self, name: str, sha: str | None = None) -> CustomVersion:
        versions = self._versions(name)
        if not versions:
            raise CustomDataError(f"unknown custom dataset {name!r}")
        if sha is None:
            return versions[-1]
        matches = [v for v in versions if v.sha256.startswith(sha)]
        if len(matches) != 1:
            raise CustomDataError(f"version {sha!r} of {name!r} matches {len(matches)} versions")
        return matches[0]

    def _file(self, version: CustomVersion) -> Path:
        path = self._folder(version.name) / f"{version.sha256}.csv"
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != version.sha256:
            raise CustomDataError(
                f"stored file of {version.name} {version.sha256[:12]} is missing or changed"
            )
        return path

    def read(self, name: str, sha: str | None = None) -> pd.DataFrame:
        version = self.version(name, sha)
        frame = _parse(self._file(version))
        frame.attrs["quantlab"] = {
            "custom_dataset": name,
            "version": version.sha256,
            "provenance": version.provenance,
        }
        return frame

    def attach(self, name: str, strategy_dir: Path, sha: str | None = None) -> Path:
        version = self.version(name, sha)
        if not strategy_dir.is_dir():
            raise CustomDataError(f"strategy folder not found: {strategy_dir}")
        target = strategy_dir / "custom_data" / f"{name}.csv"
        if target.exists():
            raise CustomDataError(f"{target} already exists; it is never overwritten")
        target.parent.mkdir(exist_ok=True)
        shutil.copyfile(self._file(version), target)
        return target
