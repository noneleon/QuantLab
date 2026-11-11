"""Backup and restore of QUANTLAB_HOME (OPS-004).

A backup is one zip file with a ``manifest.json`` holding the sha256 of every member:

* the metadata database, copied with SQLite's online backup API, so a running server cannot tear it;
* configuration, risk limits, paper broker state, strategies, golden cases, models, plugins;
* optionally run artifacts (``--no-runs``) and market data (``--no-data``, which can be large or licensed).

Not included: the engine install and logs (recreated), earlier backups, ``run/`` (live process state) and
**secrets** (they stay in the OS keyring and must be set again on another machine).

Restore only ever writes into a directory that is empty or does not exist. It never replaces a home in place,
so backtest, trade and audit records cannot be overwritten by mistake; switching to the restored home is the
owner's step (``QUANTLAB_HOME``).
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

FORMAT_VERSION = 1
MANIFEST = "manifest.json"
DB_MEMBER = "db/quantlab.sqlite"
_CORE_TREES = ("strategies", "golden", "models", "plugins", "paper")
_CORE_FILES = ("quantlab.toml", "risk_limits.toml", "risk_limits.live.toml", "risk_reference.toml")
_CHUNK = 1 << 20


class BackupError(RuntimeError):
    pass


@dataclass(frozen=True)
class BackupInfo:
    path: Path
    created_at: str
    files: int
    bytes: int
    includes_runs: bool
    includes_data: bool
    db_revision: str | None


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _walk(root: Path) -> Iterator[Path]:
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            continue  # a link could point outside the home; backups contain the home only
        if path.is_file():
            yield path


def _copy_database(source: Path, target: Path) -> str | None:
    """Consistent copy through SQLite's backup API; returns the Alembic revision of the copy."""
    src = sqlite3.connect(f"file:{source.as_posix()}?mode=ro", uri=True)
    try:
        dst = sqlite3.connect(target)
        try:
            src.backup(dst)
            dst.commit()
            row = dst.execute("SELECT version_num FROM alembic_version").fetchone()
        finally:
            dst.close()
    finally:
        src.close()
    return str(row[0]) if row else None


def create_backup(
    home: Path,
    destination: Path | None = None,
    *,
    include_runs: bool = True,
    include_data: bool = True,
    now: datetime | None = None,
) -> BackupInfo:
    """Write a new backup zip (default: ``<home>/backups``). Never overwrites an existing file."""
    database = home / "db" / "quantlab.sqlite"
    if not database.is_file():
        raise BackupError(f"no QuantLab database at {database}")
    moment = now or datetime.now(UTC)
    folder = destination or home / "backups"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"quantlab-{moment.strftime('%Y%m%dT%H%M%S%fZ')}.zip"
    if target.exists():
        raise BackupError(f"{target} already exists")

    members: list[tuple[str, Path]] = []
    for name in _CORE_FILES:
        if (home / name).is_file():
            members.append((name, home / name))
    trees = [*_CORE_TREES, *(["runs"] if include_runs else []), *(["data"] if include_data else [])]
    for tree in trees:
        if (home / tree).is_dir():
            members += [(path.relative_to(home).as_posix(), path) for path in _walk(home / tree)]

    partial = target.with_suffix(".partial")
    entries: dict[str, dict[str, Any]] = {}
    try:
        with tempfile.TemporaryDirectory(prefix="quantlab-backup-") as tmp:
            db_copy = Path(tmp) / "quantlab.sqlite"
            revision = _copy_database(database, db_copy)
            with zipfile.ZipFile(partial, "w", zipfile.ZIP_DEFLATED, allowZip64=True) as archive:
                for name, path in [(DB_MEMBER, db_copy), *members]:
                    digest = _sha256_file(
                        path
                    )  # hashed before reading: a file changing meanwhile fails verify
                    archive.write(path, name)
                    entries[name] = {"sha256": digest, "size": path.stat().st_size}
                manifest = {
                    "format": FORMAT_VERSION,
                    "created_at": moment.isoformat(),
                    "db_revision": revision,
                    "includes_runs": include_runs,
                    "includes_data": include_data,
                    "secrets_included": False,
                    "files": entries,
                }
                archive.writestr(MANIFEST, json.dumps(manifest, indent=2, sort_keys=True))
        partial.replace(target)
    finally:
        partial.unlink(missing_ok=True)
    return BackupInfo(
        target,
        moment.isoformat(),
        len(entries),
        sum(int(e["size"]) for e in entries.values()),
        include_runs,
        include_data,
        revision,
    )


def _read_manifest(archive: zipfile.ZipFile, path: Path) -> dict[str, Any]:
    try:
        manifest: dict[str, Any] = json.loads(archive.read(MANIFEST))
    except (KeyError, ValueError) as exc:
        raise BackupError(f"{path} has no readable manifest; not a QuantLab backup") from exc
    if manifest.get("format") != FORMAT_VERSION:
        raise BackupError(f"{path}: unsupported backup format {manifest.get('format')!r}")
    return manifest


def _safe_member(name: str) -> None:
    pure = PurePosixPath(name)
    if pure.is_absolute() or ".." in pure.parts or ":" in name or "\\" in name:
        raise BackupError(f"unsafe path in backup: {name!r}")


def _open_archive(path: Path) -> zipfile.ZipFile:
    if not path.is_file():
        raise BackupError(f"backup not found: {path}")
    try:
        return zipfile.ZipFile(path)
    except zipfile.BadZipFile as exc:
        raise BackupError(f"{path} is not a valid zip file") from exc


def verify_backup(path: Path) -> BackupInfo:
    """Check every member against the manifest; raises ``BackupError`` on any difference."""
    with _open_archive(path) as archive:
        manifest = _read_manifest(archive, path)
        listed: dict[str, dict[str, Any]] = manifest["files"]
        present = {n for n in archive.namelist() if n != MANIFEST}
        if present != set(listed):
            raise BackupError(
                f"{path}: members do not match the manifest ({sorted(present ^ set(listed))[:5]})"
            )
        for name, entry in listed.items():
            _safe_member(name)
            digest = hashlib.sha256()
            with archive.open(name) as member:
                while chunk := member.read(_CHUNK):
                    digest.update(chunk)
            if digest.hexdigest() != entry["sha256"]:
                raise BackupError(f"{path}: checksum mismatch for {name}")
    return BackupInfo(
        path,
        str(manifest["created_at"]),
        len(listed),
        sum(int(e["size"]) for e in listed.values()),
        bool(manifest["includes_runs"]),
        bool(manifest["includes_data"]),
        manifest.get("db_revision"),
    )


def restore_backup(path: Path, target: Path) -> BackupInfo:
    """Verify the backup, then unpack it into ``target``, which must be empty or not exist."""
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise BackupError(
            f"restore target {target} is not empty; choose a new directory (nothing was changed)"
        )
    info = verify_backup(path)
    target.mkdir(parents=True, exist_ok=True)
    with _open_archive(path) as archive:
        for name in archive.namelist():
            if name == MANIFEST:
                continue
            destination = target.joinpath(*PurePosixPath(name).parts)
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(name) as member, destination.open("xb") as out:
                while chunk := member.read(_CHUNK):
                    out.write(chunk)
    return info


def list_backups(folder: Path) -> list[Path]:
    return sorted(folder.glob("quantlab-*.zip")) if folder.is_dir() else []
