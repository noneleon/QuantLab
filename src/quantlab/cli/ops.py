"""``quantlab ops`` — backup, verify, restore (OPS-004) and resource use (OPS-005)."""

from __future__ import annotations

import sys
from dataclasses import asdict
from pathlib import Path
from typing import Annotated

import typer

from quantlab.cli.common import HomeOpt, JsonOpt, context, emit_json, fail
from quantlab.core.audit import AuditLog
from quantlab.core.paths import HomeLayout
from quantlab.ops.backup import (
    BackupError,
    BackupInfo,
    create_backup,
    list_backups,
    restore_backup,
    verify_backup,
)
from quantlab.ops.resources import collect
from quantlab.ops.watchdog import Watchdog

ops_app = typer.Typer(no_args_is_help=True, help="Operations: backup / restore and resource use.")
backup_app = typer.Typer(
    no_args_is_help=True, help="Back up and restore QUANTLAB_HOME (secrets are not included)."
)
ops_app.add_typer(backup_app, name="backup")


def _summary(info: BackupInfo) -> str:
    extras = ", ".join(n for n, on in (("runs", info.includes_runs), ("data", info.includes_data)) if on)
    return (
        f"{info.path}\n  {info.files} files, {info.bytes / 1e6:.1f} MB, schema {info.db_revision}, "
        f"created {info.created_at}, includes: {extras or 'core only'}"
    )


@backup_app.command("create")
def backup_create(
    home: HomeOpt = None,
    to: Annotated[Path | None, typer.Option(help="Folder for the zip (default: <home>/backups).")] = None,
    runs: Annotated[bool, typer.Option("--runs/--no-runs", help="Include run artifacts.")] = True,
    data: Annotated[bool, typer.Option("--data/--no-data", help="Include market data.")] = True,
) -> None:
    """Create a verified backup zip. Secrets stay in the OS keyring and are not included."""
    with context(home) as ctx:
        try:
            info = create_backup(ctx.settings.home, to, include_runs=runs, include_data=data)
            verify_backup(info.path)
        except BackupError as exc:
            fail(str(exc))
        with ctx.sessions() as session:
            AuditLog().record(
                session,
                actor_type="user",
                actor="owner",
                action="ops.backup.create",
                target=info.path.name,
                details={"files": info.files, "bytes": info.bytes},
            )
            session.commit()
    typer.echo("backup verified: " + _summary(info))
    typer.echo("note: secrets (API keys, tokens) are not in the backup; set them again on another machine.")


@backup_app.command("list")
def backup_list(home: HomeOpt = None) -> None:
    """List the backups in <home>/backups."""
    for path in list_backups(HomeLayout.resolve(home).backups_dir):
        typer.echo(f"{path.name}  {path.stat().st_size / 1e6:.1f} MB")


@backup_app.command("verify")
def backup_verify(path: Path) -> None:
    """Check every file in a backup against its checksum."""
    try:
        info = verify_backup(path)
    except BackupError as exc:
        fail(str(exc))
    typer.echo("ok: " + _summary(info))


@backup_app.command("restore")
def backup_restore(path: Path, target: Path) -> None:
    """Unpack a verified backup into a NEW, empty folder (an existing home is never replaced)."""
    try:
        info = restore_backup(path, target)
    except BackupError as exc:
        fail(str(exc))
    typer.echo(f"restored {info.files} files into {target}")
    typer.echo(f'use it with: QUANTLAB_HOME="{target}" (set secrets again if this is another machine)')


_WATCHABLE = (("paper", "supervise"), ("live", "supervise"), ("serve",))


@ops_app.command("watch", context_settings={"allow_extra_args": True, "ignore_unknown_options": True})
def watch(
    command: typer.Context,
    name: Annotated[str, typer.Option(help="Name for the status file.")],
    home: HomeOpt = None,
    max_restarts: Annotated[int, typer.Option(help="Give up after this many restarts in an hour.")] = 6,
) -> None:
    """Run `quantlab <command>` and restart it when it crashes: only `paper supervise`, `live supervise`,
    `serve`."""
    args = [a for a in command.args if a != "--"]
    if not any(tuple(args[: len(allowed)]) == allowed for allowed in _WATCHABLE):
        fail(
            "only `paper supervise`, `live supervise` and `serve` can be watched; orders are never restarted"
        )
    with context(home) as ctx:
        status_file = ctx.settings.home / "run" / f"watch-{name}.json"
        argv = [sys.executable, "-m", "quantlab", *args, "--home", str(ctx.settings.home)]
    status = Watchdog(name, argv, status_file, max_restarts_per_hour=max_restarts).run()
    typer.echo(
        f"{name}: {status.state} after {status.restarts} restart(s), last exit {status.last_exit_code}"
    )
    if status.state == "gave_up":
        raise typer.Exit(1)


@ops_app.command("resources")
def resources(home: HomeOpt = None, as_json: JsonOpt = False) -> None:
    """Disk use per QuantLab folder and free space."""
    report = collect(HomeLayout.resolve(home).root)
    if as_json:
        emit_json(asdict(report))
        return
    for name, size in sorted(report.sections.items(), key=lambda kv: -kv[1]):
        typer.echo(f"{name:<12} {size / 1e6:>10.1f} MB")
    typer.echo(f"free         {report.free_bytes / 1e9:>10.1f} GB of {report.total_bytes / 1e9:.1f} GB")
    if report.low_disk:
        typer.secho("warning: less than 5 % of the disk is free", fg=typer.colors.YELLOW)
