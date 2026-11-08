"""DATA-013 quote recording and DATA-010 custom datasets."""

import csv
import json
from datetime import UTC, datetime, timedelta

import pytest
from typer.testing import CliRunner

from quantlab.bootstrap import initialize
from quantlab.cli.main import app
from quantlab.data.custom import CustomDataError, CustomDataStore
from quantlab.data.market_data import DataState, Quote
from quantlab.data.recorder import RecordingError, export_minute_bars, list_recordings, read_rows, record
from quantlab.data.schema import Provenance

T0 = datetime(2026, 1, 5, 15, 0, 5, tzinfo=UTC)


def quote(i=0, state=DataState.LIVE, last=100.0, volume=None, flags=(), when=None):
    ts = when or T0 + timedelta(seconds=i)
    return Quote(
        "SPY", state, "test", ts, ts, bid=last - 0.01, ask=last + 0.01, last=last, volume=volume, flags=flags
    )


def test_recording_keeps_every_quote_and_its_state(tmp_path):
    summary = record(tmp_path, "r1", [quote(0), quote(1, DataState.SIMULATED), quote(2, DataState.DELAYED)])
    assert summary.quotes == 3
    assert summary.by_state == {"LIVE": 1, "SIMULATED": 1, "DELAYED": 1}
    assert [r["state"] for r in read_rows(tmp_path, "r1")] == ["LIVE", "SIMULATED", "DELAYED"]


def test_recording_appends_and_splits_by_utc_day(tmp_path):
    record(tmp_path, "r1", [quote(0)])
    record(tmp_path, "r1", [quote(1), quote(when=T0 + timedelta(days=1))])
    assert sorted(p.name for p in (tmp_path / "r1").iterdir()) == ["2026-01-05.jsonl", "2026-01-06.jsonl"]
    assert list_recordings(tmp_path)[0].quotes == 3


def test_a_line_cut_off_by_a_crash_is_ignored(tmp_path):
    record(tmp_path, "r1", [quote(0)])
    with (tmp_path / "r1" / "2026-01-05.jsonl").open("a", encoding="utf-8") as f:
        f.write('{"symbol": "SP')
    assert len(list(read_rows(tmp_path, "r1"))) == 1


def test_simulated_recordings_cannot_become_bars(tmp_path):
    record(tmp_path, "mock", [quote(i, DataState.SIMULATED) for i in range(5)])
    target = tmp_path / "bars.csv"
    with pytest.raises(RecordingError, match="LIVE"):
        export_minute_bars(tmp_path, "mock", target, "SPY")
    assert not target.exists()


def test_flagged_quotes_are_left_out_of_bars(tmp_path):
    record(tmp_path, "r", [quote(0, last=100), quote(1, last=500, flags=("stale",))])
    target = tmp_path / "bars.csv"
    assert export_minute_bars(tmp_path, "r", target, "SPY") == 1
    row = next(csv.DictReader(target.open(encoding="utf-8")))
    assert float(row["high"]) == 100


def test_minute_bars_ohlc_and_volume_from_session_total(tmp_path):
    prices = [(0, 100, 1000), (10, 103, 1100), (20, 99, 1300), (65, 101, 1400)]
    record(tmp_path, "r", [quote(s, last=p, volume=v) for s, p, v in prices])
    target = tmp_path / "bars.csv"
    assert export_minute_bars(tmp_path, "r", target, "SPY") == 2
    rows = list(csv.DictReader(target.open(encoding="utf-8")))
    first = rows[0]
    assert [float(first[k]) for k in ("open", "high", "low", "close", "volume")] == [100, 103, 99, 99, 300]
    assert float(rows[1]["volume"]) == 100
    with pytest.raises(RecordingError, match="already exists"):
        export_minute_bars(tmp_path, "r", target, "SPY")


def test_invalid_names_cannot_leave_the_folder(tmp_path):
    with pytest.raises(RecordingError, match="invalid"):
        record(tmp_path, "../evil", [])
    with pytest.raises(RecordingError, match="unknown"):
        list(read_rows(tmp_path, "missing"))


def test_cli_records_the_mock_feed_with_its_label(tmp_path):
    home = tmp_path / "h"
    initialize(home)
    result = CliRunner().invoke(app, ["md", "recordings", "--home", str(home)])
    assert result.exit_code == 0


# ---- custom datasets --------------------------------------------------------------------------------
def write(path, text):
    path.write_bytes(text.encode())
    return path


GOOD = "date,signal,other\n2024-01-02,1.0,2\n2024-01-03,1.5,3\n"


@pytest.fixture
def store(tmp_path):
    return CustomDataStore(tmp_path / "custom")


def test_add_read_and_versions(store, tmp_path):
    v1 = store.add(
        "macro", write(tmp_path / "a.csv", GOOD), provenance=Provenance.REAL_HISTORICAL, source="FRED"
    )
    assert (v1.rows, v1.columns) == (2, ("signal", "other"))
    assert (
        store.add(
            "macro", write(tmp_path / "b.csv", GOOD), provenance=Provenance.REAL_HISTORICAL, source="FRED"
        )
        == v1
    )
    newer = GOOD + "2024-01-04,2.0,4\n"
    v2 = store.add(
        "macro", write(tmp_path / "c.csv", newer), provenance=Provenance.REAL_HISTORICAL, source="FRED"
    )
    assert store.version("macro") == v2
    assert len(store.read("macro", v1.sha256[:12])) == 2
    frame = store.read("macro")
    assert frame.attrs["quantlab"]["provenance"] == "real_historical"
    assert frame["signal"].iloc[-1] == 2.0


@pytest.mark.parametrize(
    ("text", "match"),
    [
        ("date\n2024-01-02\n", "value column"),
        ("date,x\nnot-a-date,1\n", "unreadable dates"),
        ("date,x\n2024-01-02,1\n2024-01-02,2\n", "duplicate"),
        ("date,x\n2024-01-03,1\n2024-01-02,2\n", "ascending"),
        ("date,x\n2024-01-02,abc\n", "non-numeric"),
        ("date,x\n2024-01-02,\n", "non-numeric"),
    ],
)
def test_bad_files_are_refused(store, tmp_path, text, match):
    with pytest.raises(CustomDataError, match=match):
        store.add("x", write(tmp_path / "bad.csv", text), provenance=Provenance.SYNTHETIC, source="t")
    assert store.names() == []


def test_provenance_cannot_be_changed_later(store, tmp_path):
    store.add("m", write(tmp_path / "a.csv", GOOD), provenance=Provenance.SYNTHETIC, source="t")
    with pytest.raises(CustomDataError, match="cannot change"):
        store.add(
            "m",
            write(tmp_path / "b.csv", GOOD + "2024-01-04,1,1\n"),
            provenance=Provenance.REAL_HISTORICAL,
            source="t",
        )


def test_changed_stored_file_is_detected(store, tmp_path):
    v = store.add("m", write(tmp_path / "a.csv", GOOD), provenance=Provenance.SYNTHETIC, source="t")
    write(tmp_path / "custom" / "m" / f"{v.sha256}.csv", GOOD.replace("1.5", "9.5"))
    with pytest.raises(CustomDataError, match="changed"):
        store.read("m")


def test_attach_never_overwrites(store, tmp_path):
    store.add("m", write(tmp_path / "a.csv", GOOD), provenance=Provenance.SYNTHETIC, source="t")
    strategy = tmp_path / "s"
    strategy.mkdir()
    target = store.attach("m", strategy)
    assert target.read_bytes() == GOOD.encode()
    with pytest.raises(CustomDataError, match="never overwritten"):
        store.attach("m", strategy)


def test_cli_custom_flow(tmp_path):
    home = tmp_path / "h"
    initialize(home)
    runner = CliRunner()
    source = write(tmp_path / "a.csv", GOOD)
    added = runner.invoke(
        app,
        [
            "data",
            "custom-add",
            "macro",
            str(source),
            "--provenance",
            "synthetic",
            "--source",
            "t",
            "--home",
            str(home),
        ],
    )
    assert added.exit_code == 0, added.output
    listing = runner.invoke(app, ["data", "custom-list", "--home", str(home), "--json"])
    assert json.loads(listing.stdout)[0]["name"] == "macro"
    bad = runner.invoke(
        app,
        [
            "data",
            "custom-add",
            "macro",
            str(source),
            "--provenance",
            "nonsense",
            "--source",
            "t",
            "--home",
            str(home),
        ],
    )
    assert bad.exit_code != 0
