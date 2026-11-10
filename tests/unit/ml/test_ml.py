"""ML-001..006: no look-ahead, no leakage, immutable registry, drift, deployment. Synthetic data only."""

import csv
import json
import shutil
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from quantlab.data.catalog import DataCatalog
from quantlab.data.providers.base import BarRequest, LicenseInfo
from quantlab.data.providers.csv_file import CsvFileProvider
from quantlab.data.schema import AssetClass, PriceAdjustment, Provenance, Resolution
from quantlab.ml import cv, drift, features
from quantlab.ml.service import MLError, MLService, TrainSpec

ROOT = Path(__file__).resolve().parents[3]
LIBRARY = ROOT / "src" / "quantlab" / "engine" / "lean" / "library"
STUB = ROOT / "tests" / "fixtures" / "lean_stub"


def _bars(n=400, seed=2, symbol="AAA"):
    rng = np.random.default_rng(seed)
    close = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.012, n)))
    ts = pd.bdate_range("2021-01-04", periods=n, tz="UTC")
    return pd.DataFrame(
        {"symbol": symbol, "ts": ts, "open": close, "high": close * 1.01, "low": close * 0.99, "close": close,
         "volume": rng.integers(1000, 5000, n).astype(float)}
    )  # fmt: skip


def test_features_never_use_future_bars():
    bars = _bars()
    base = features.build_features(bars)
    changed = bars.copy()
    changed.loc[300:, ["open", "high", "low", "close"]] *= 3.0
    changed.loc[300:, "volume"] *= 9.0
    other = features.build_features(changed)
    cut = bars["ts"].iloc[299]
    a = base[base.index.get_level_values("ts") <= cut]
    b = other[other.index.get_level_values("ts") <= cut]
    pd.testing.assert_frame_equal(a, b)


def test_feature_values_by_hand():
    bars = _bars(120)
    f = features.features_for_symbol(bars.set_index("ts"))
    close = bars["close"].to_numpy()
    assert f["ret_5"].iloc[100] == pytest.approx(close[100] / close[95] - 1)
    assert f["sma_ratio_50"].iloc[100] == pytest.approx(close[100] / close[51:101].mean() - 1)
    assert f["dist_high_63"].iloc[100] == pytest.approx(close[100] / close[38:101].max() - 1)


def test_rsi_extremes():
    up = _bars(120)
    up["close"] = np.linspace(100, 200, 120)
    assert features.features_for_symbol(up.set_index("ts"))["rsi_14"].iloc[-1] == pytest.approx(100)
    flat = _bars(120)
    flat["close"] = 100.0
    assert features.features_for_symbol(flat.set_index("ts"))["rsi_14"].iloc[-1] == pytest.approx(50)


def test_forward_labels_and_the_time_they_are_known():
    bars = _bars(20)
    out = features.forward_sign_labels(bars, horizon=3)
    assert len(out) == 17  # the last 3 bars have no label
    t0 = bars["ts"].iloc[0]
    first = out.loc[("AAA", t0)]
    assert first["t_end"] == bars["ts"].iloc[3]
    assert first["y"] == int(bars["close"].iloc[3] > bars["close"].iloc[0])


def test_triple_barrier_stops_at_the_first_touch():
    assert features._barrier_exit(np.array([0.01, 0.05, -0.2]), 0.04, 0.03) == (2, 1)
    assert features._barrier_exit(np.array([-0.05, 0.5]), 0.04, 0.03) == (1, 0)
    assert features._barrier_exit(np.array([0.01, 0.02]), 0.04, 0.03) == (2, 1)
    assert features._barrier_exit(np.array([-0.01, -0.02]), 0.04, 0.03) == (2, 0)


def test_triple_barrier_exit_is_within_the_horizon():
    bars = _bars(100)
    out = features.triple_barrier_labels(bars, horizon=5)
    ts = bars["ts"].tolist()
    for (_, start), row in out.iterrows():
        assert 0 < ts.index(row["t_end"]) - ts.index(start) <= 5


def _times(n=200, horizon=5):
    start = pd.bdate_range("2022-01-03", periods=n + horizon).to_numpy()
    return start[:n], start[horizon:]


def test_purged_kfold_train_labels_never_overlap_the_test_block():
    t0, t1 = _times()
    tested = []
    for train, test in cv.purged_kfold(t0, t1, n_splits=5, embargo=0.02):
        tested.extend(test.tolist())
        low, high = t0[test].min(), t1[test].max()
        assert not ((t1[train] >= low) & (t0[train] <= high)).any()
    assert sorted(tested) == list(range(200))


def test_embargo_removes_samples_after_the_test_block():
    t0, t1 = _times(horizon=1)
    with_e = [len(tr) for tr, _ in cv.purged_kfold(t0, t1, 4, embargo=0.05)]
    without = [len(tr) for tr, _ in cv.purged_kfold(t0, t1, 4, embargo=0.0)]
    assert sum(with_e) < sum(without)


def test_folds_keep_all_symbols_of_a_date_together():
    t0, t1 = _times(50)
    start, end = np.concatenate([t0, t0]), np.concatenate([t1, t1])
    for train, test in cv.purged_kfold(start, end, 5, 0.0):
        assert not set(start[train]) & set(start[test])


def test_walk_forward_trains_only_on_known_labels():
    t0, t1 = _times()
    splits = list(cv.walk_forward_splits(t0, t1, 100, 20))
    assert len(splits) == 5
    for train, test in splits:
        assert t1[train].max() < t0[test].min()


@pytest.mark.parametrize(
    ("call", "match"),
    [
        (lambda t0, t1: list(cv.purged_kfold(t0, t1, 1)), "n_splits"),
        (lambda t0, t1: list(cv.purged_kfold(t0, t1, 3, embargo=1.0)), "embargo"),
        (lambda t0, t1: list(cv.purged_kfold(t1, t0, 3)), "before it starts"),
        (lambda t0, t1: list(cv.walk_forward_splits(t0, t1, 0, 5)), "positive"),
    ],
)
def test_cv_rejects_bad_input(call, match):
    t0, t1 = _times(30)
    with pytest.raises(ValueError, match=match):
        call(t0, t1)


def test_psi_of_same_and_shifted_distributions():
    rng = np.random.default_rng(1)
    ref = rng.normal(0, 1, 20_000)
    profile = drift.reference_profile(ref)
    assert drift.psi(profile, rng.normal(0, 1, 20_000)) < 0.01
    assert drift.psi(profile, rng.normal(1.5, 1, 20_000)) > drift.ALERT_PSI


def test_drift_report_status():
    rng = np.random.default_rng(1)
    profiles = {"a": drift.reference_profile(rng.normal(0, 1, 5000))}
    assert drift.drift_report(profiles, {"a": rng.normal(0, 1, 2000)})["status"] == "stable"
    assert drift.drift_report(profiles, {"a": rng.normal(2, 1, 2000)})["status"] == "drift"
    assert drift.drift_report(profiles, {"a": rng.normal(0, 1, 5)})["status"] == "insufficient_data"


# ---- service -------------------------------------------------------------------------------------
@pytest.fixture
def svc(db_engine, db_session, tmp_path):
    from sqlalchemy.orm import sessionmaker

    catalog = DataCatalog(tmp_path / "data")
    catalog.create_dataset(db_session, name="syn", asset_class=AssetClass.EQUITY, market="usa",
                           resolution=Resolution.DAILY, provenance=Provenance.SYNTHETIC, source="test",
                           price_adjustment=PriceAdjustment.RAW,
                           license=LicenseInfo("test", redistribution_allowed=False),
                           calendar="weekdays")  # fmt: skip
    db_session.commit()
    bars = _bars(420)
    path = tmp_path / "bars.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["date", "open", "high", "low", "close", "volume"])
        for r in bars.itertuples():
            w.writerow([r.ts.date().isoformat(), r.open, r.high, r.low, r.close, r.volume])
    provider = CsvFileProvider(path, calendar="weekdays", symbol="AAA")
    from datetime import UTC, datetime

    request = BarRequest(symbols=("AAA",), resolution=Resolution.DAILY,
                         start=datetime(2000, 1, 1, tzinfo=UTC),
                         end=datetime(2030, 1, 1, tzinfo=UTC))  # fmt: skip
    catalog.import_bars(db_session, "syn", provider, provider.fetch_bars(request))
    db_session.commit()
    return MLService(sessionmaker(db_engine, expire_on_commit=False), catalog, tmp_path / "models")


SPEC = TrainSpec("m1", "syn", kind="logistic", horizon=5, n_splits=3)


def test_train_records_out_of_fold_scores_and_provenance(svc):
    m = svc.train(SPEC)
    s = m.json("metrics")
    assert m.version == 1 and m.data_provenance == "synthetic"
    assert s["scope"].startswith("out-of-fold")
    assert 0.3 < s["accuracy"] < 0.75  # a random walk has no real edge to find
    assert "baseline_accuracy" in s


def test_versions_increment_and_lookup(svc):
    first, second = svc.train(SPEC), svc.train(SPEC)
    assert (first.version, second.version) == (1, 2)
    assert svc.get("m1").id == second.id
    assert svc.get("m1:1").id == first.id
    assert svc.get(first.id).id == first.id
    with pytest.raises(MLError, match="unknown"):
        svc.get("nope")


def test_training_is_reproducible(svc):
    assert svc.train(SPEC).json("metrics") == svc.train(SPEC).json("metrics")


def test_registry_rows_are_append_only(svc, db_engine):
    svc.train(SPEC)
    for sql in ("UPDATE ml_models SET kind='x'", "DELETE FROM ml_models"):
        with pytest.raises(DBAPIError, match="append-only"), db_engine.begin() as c:
            c.execute(text(sql))


def test_changed_artifact_is_refused_before_loading(svc, tmp_path):
    m = svc.train(SPEC)
    (tmp_path / "models" / m.id / "model.joblib").write_bytes(b"evil pickle")
    with pytest.raises(MLError, match="changed"):
        svc.load(m)
    with pytest.raises(MLError, match="changed"):
        svc.attach("m1", tmp_path)


def test_changed_metadata_is_refused(svc, tmp_path):
    m = svc.train(SPEC)
    path = tmp_path / "models" / m.id / "metadata.json"
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(MLError, match="registry"):
        svc.load(m)


def test_predict_and_drift(svc):
    svc.train(SPEC)
    out = svc.predict("m1", "syn")
    assert out["probability_up"].between(0, 1).all()
    report = svc.drift("m1", "syn", last=200)
    assert report["status"] in ("stable", "warning", "drift")
    assert set(report["features"]) == set(features.FEATURE_NAMES)


@pytest.mark.parametrize(
    ("spec", "match"),
    [
        (TrainSpec("BAD NAME", "syn"), "invalid model name"),
        (TrainSpec("a", "syn", kind="magic"), "unknown model kind"),
        (TrainSpec("a", "syn", kind="logistic", label="magic"), "unknown label"),
    ],
)
def test_invalid_training_requests(svc, spec, match):
    with pytest.raises(MLError, match=match):
        svc.train(spec)


def test_attach_never_overwrites_and_predicts_like_training(svc, tmp_path, monkeypatch):
    svc.train(SPEC)
    strategy = tmp_path / "strategy"
    strategy.mkdir()
    target = svc.attach("m1", strategy)
    with pytest.raises(MLError, match="never overwritten"):
        svc.attach("m1", strategy)

    monkeypatch.syspath_prepend(str(LIBRARY))
    monkeypatch.syspath_prepend(str(STUB))
    for name in [n for n in sys.modules if n.startswith("quantlab_lean")]:
        monkeypatch.delitem(sys.modules, name)
    from quantlab_lean.ml import ModelFilesChanged, load_ml_model

    model = load_ml_model(str(target))
    bars = _bars(420).set_index("ts")
    expected = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts").iloc[-1]
    assert model.predict_latest(bars[["high", "low", "close", "volume"]]) == pytest.approx(expected, abs=1e-6)
    assert model.predict_latest(bars.head(10)) is None

    copy = tmp_path / "copy"
    shutil.copytree(target, copy)
    (copy / "features.py").write_bytes(b"import os\n")
    with pytest.raises(ModelFilesChanged):
        load_ml_model(str(copy))
    metadata = json.loads((target / "metadata.json").read_text(encoding="utf-8"))
    assert metadata["label"]["horizon"] == 5


def test_grid_search_keeps_every_trial_and_says_it_is_optimistic(svc):
    from dataclasses import replace

    spec = replace(SPEC, name="searched", kind="gradient_boosting", search=(("max_depth", (2, 3)),))
    model = svc.train(spec)
    search = model.json("metrics")["search"]
    assert len(search["trials"]) == 2
    assert "optimistic" in search["note"]


def test_oversized_grid_is_refused(svc):
    from dataclasses import replace

    spec = replace(SPEC, name="big", search=(("C", tuple(range(1, 8))), ("tol", tuple(range(1, 9)))))
    with pytest.raises(MLError, match="at most"):
        svc.train(spec)


@pytest.mark.parametrize("kind", ["lightgbm", "xgboost"])
def test_optional_libraries_train_and_register(svc, kind):
    from dataclasses import replace

    model = svc.train(replace(SPEC, name=f"m-{kind}", kind=kind))
    assert model.kind == kind
    estimator, _ = svc.load(model)
    assert hasattr(estimator, "predict_proba")
