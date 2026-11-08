"""OPS-004 / OPS-005: backup, verification, restore safety and resource use."""

import json
import sqlite3
import zipfile
from datetime import UTC, datetime

import pytest
from typer.testing import CliRunner

from quantlab.bootstrap import initialize
from quantlab.cli.main import app
from quantlab.ops.backup import BackupError, create_backup, list_backups, restore_backup, verify_backup
from quantlab.ops.resources import collect

runner = CliRunner()


@pytest.fixture
def home(tmp_path):
    root = tmp_path / "home"
    initialize(root)
    (root / "strategies" / "s").mkdir(parents=True)
    (root / "strategies" / "s" / "main.py").write_bytes(b"print(1)\n")
    (root / "risk_limits.toml").write_bytes(b"x = 1\n")
    (root / "runs" / "r1").mkdir(parents=True)
    (root / "runs" / "r1" / "metrics.json").write_bytes(b"{}")
    (root / "data" / "parquet" / "d.parquet").write_bytes(b"PAR1")
    (root / "logs" / "quantlab.log").write_bytes(b"not backed up")
    return root


def _rewrite(zip_path, name, payload):
    with zipfile.ZipFile(zip_path) as z:
        items = {i: z.read(i) for i in z.namelist()}
    items[name] = payload
    with zipfile.ZipFile(zip_path, "w") as z:
        for k, v in items.items():
            z.writestr(k, v)


def test_backup_verify_restore_round_trip(home, tmp_path):
    info = create_backup(home)
    assert verify_backup(info.path).files == info.files
    target = tmp_path / "restored"
    restore_backup(info.path, target)
    assert (target / "strategies" / "s" / "main.py").read_bytes() == b"print(1)\n"
    assert (target / "risk_limits.toml").read_bytes() == b"x = 1\n"
    assert (target / "runs" / "r1" / "metrics.json").exists()
    assert not (target / "logs").exists()
    with sqlite3.connect(target / "db" / "quantlab.sqlite") as db:
        assert db.execute("select version_num from alembic_version").fetchone()[0] == info.db_revision


def test_core_only_backup_leaves_out_runs_and_data(home):
    info = create_backup(home, include_runs=False, include_data=False)
    with zipfile.ZipFile(info.path) as z:
        names = z.namelist()
    assert not any(n.startswith(("runs/", "data/")) for n in names)
    assert "db/quantlab.sqlite" in names


def test_manifest_states_that_secrets_are_not_included(home):
    with zipfile.ZipFile(create_backup(home).path) as z:
        assert json.loads(z.read("manifest.json"))["secrets_included"] is False


def test_tampered_backup_is_refused_and_writes_nothing(home, tmp_path):
    info = create_backup(home)
    _rewrite(info.path, "risk_limits.toml", b"x = 2\n")
    with pytest.raises(BackupError, match="checksum"):
        verify_backup(info.path)
    target = tmp_path / "t"
    with pytest.raises(BackupError):
        restore_backup(info.path, target)
    assert not target.exists()


def test_extra_member_is_refused(home):
    info = create_backup(home)
    _rewrite(info.path, "../evil.txt", b"x")
    with pytest.raises(BackupError, match="members do not match"):
        verify_backup(info.path)


def test_restore_never_writes_into_a_non_empty_folder(home, tmp_path):
    info = create_backup(home)
    target = tmp_path / "occupied"
    target.mkdir()
    (target / "keep.txt").write_bytes(b"mine")
    with pytest.raises(BackupError, match="not empty"):
        restore_backup(info.path, target)
    assert sorted(p.name for p in target.iterdir()) == ["keep.txt"]


def test_restore_refuses_the_live_home(home):
    with pytest.raises(BackupError, match="not empty"):
        restore_backup(create_backup(home).path, home)


def test_backups_never_overwrite(home):
    moment = datetime(2026, 1, 2, tzinfo=UTC)
    create_backup(home, now=moment)
    with pytest.raises(BackupError, match="already exists"):
        create_backup(home, now=moment)


def test_garbage_files_are_clear_errors(tmp_path):
    bad = tmp_path / "quantlab-x.zip"
    bad.write_bytes(b"nope")
    with pytest.raises(BackupError, match="not a valid zip"):
        verify_backup(bad)
    with pytest.raises(BackupError, match="not found"):
        verify_backup(tmp_path / "missing.zip")


def test_missing_database_is_reported(tmp_path):
    with pytest.raises(BackupError, match="no QuantLab database"):
        create_backup(tmp_path)


def test_cli_flow_is_audited(home, tmp_path):
    created = runner.invoke(app, ["ops", "backup", "create", "--home", str(home), "--no-data"])
    assert created.exit_code == 0, created.output
    assert "secrets" in created.output
    path = list_backups(home / "backups")[0]
    assert runner.invoke(app, ["ops", "backup", "verify", str(path)]).exit_code == 0
    assert path.name in runner.invoke(app, ["ops", "backup", "list", "--home", str(home)]).output
    assert runner.invoke(app, ["ops", "backup", "restore", str(path), str(home)]).exit_code == 1
    assert runner.invoke(app, ["ops", "backup", "restore", str(path), str(tmp_path / "n")]).exit_code == 0
    with sqlite3.connect(home / "db" / "quantlab.sqlite") as db:
        assert (
            db.execute("select count(*) from audit_log where action='ops.backup.create'").fetchone()[0] == 1
        )


def test_resources_report(home):
    report = collect(home)
    assert report.sections["strategies"] == 9
    assert report.free_bytes > 0
    out = runner.invoke(app, ["ops", "resources", "--home", str(home), "--json"])
    assert out.exit_code == 0 and json.loads(out.stdout)["sections"]["runs"] == 2
