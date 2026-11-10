"""Training, model registry and deployment into strategies (ML-003/004/005/006).

Scores are out-of-fold from purged cross-validation only; the final model is then fitted on all samples and
has no
in-sample score to report. A trained model is an immutable version bound to one dataset version, its
feature code
and a sha256 of its files. ``attach`` copies a model into a strategy folder, which changes the strategy's
tree hash,
so lifecycle approvals of the old files stop applying (DEC-0026).

Artifacts are pickles: loading one runs code. ``load`` therefore refuses any file that does not match the
sha256 in
the registry, and only files QuantLab wrote are ever loaded.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import math
import re
import shutil
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from quantlab.core.audit import AuditLog
from quantlab.core.clock import Clock, SystemClock
from quantlab.core.ids import new_id
from quantlab.data.catalog import DataCatalog
from quantlab.data.corporate_actions import Adjustment
from quantlab.data.schema import PriceAdjustment, Provenance
from quantlab.ml import cv, drift, features
from quantlab.ml.models import MlModel

KINDS = ("logistic", "random_forest", "gradient_boosting", "lightgbm", "xgboost")
LABELS = ("forward_sign", "triple_barrier")
MODEL_FILE = "model.joblib"
FEATURES_FILE = "features.py"
METADATA_FILE = "metadata.json"
_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,79}$")
_MIN_SAMPLES = 100


class MLError(RuntimeError):
    pass


@dataclass(frozen=True)
class TrainSpec:
    name: str
    dataset: str
    kind: str = "gradient_boosting"
    label: str = "forward_sign"
    horizon: int = 5
    dataset_version: str | None = None
    symbols: tuple[str, ...] | None = None
    n_splits: int = 5
    embargo: float = 0.01
    seed: int = 7
    params: tuple[tuple[str, Any], ...] = ()
    search: tuple[tuple[str, tuple[Any, ...]], ...] = ()  # grid searched by out-of-fold log loss
    max_trials: int = 50


def _sklearn() -> Any:
    try:
        import sklearn  # noqa: F401
    except ImportError as exc:
        raise MLError("scikit-learn is not installed: uv sync --extra ml") from exc


def _estimator(kind: str, seed: int, params: dict[str, Any]) -> Any:
    _sklearn()
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    try:
        if kind == "logistic":
            return make_pipeline(
                StandardScaler(), LogisticRegression(max_iter=2000, random_state=seed, **params)
            )
        if kind == "random_forest":
            defaults: dict[str, Any] = {"n_estimators": 300, "min_samples_leaf": 20, "n_jobs": 1}
            return RandomForestClassifier(random_state=seed, **{**defaults, **params})
        if kind == "gradient_boosting":
            defaults = {"max_depth": 3, "learning_rate": 0.05, "max_iter": 200}
            return HistGradientBoostingClassifier(random_state=seed, **{**defaults, **params})
    except TypeError as exc:
        raise MLError(f"invalid parameters for {kind}: {exc}") from exc
    if kind == "lightgbm":
        try:
            import lightgbm
        except ImportError as exc:
            raise MLError("lightgbm is not installed: uv sync --extra ml") from exc
        defaults = {"n_estimators": 200, "learning_rate": 0.05, "max_depth": 3, "verbosity": -1, "n_jobs": 1}
        return lightgbm.LGBMClassifier(random_state=seed, **{**defaults, **params})
    if kind == "xgboost":
        try:
            import xgboost
        except ImportError as exc:
            raise MLError("xgboost is not installed: uv sync --extra ml") from exc
        defaults = {"n_estimators": 200, "learning_rate": 0.05, "max_depth": 3, "n_jobs": 1, "verbosity": 0}
        return xgboost.XGBClassifier(random_state=seed, **{**defaults, **params})
    raise MLError(f"unknown model kind {kind!r} (allowed: {', '.join(KINDS)})")


def search_parameters(
    x: np.ndarray, y: np.ndarray, t_start: np.ndarray, t_end: np.ndarray, spec: TrainSpec
) -> tuple[TrainSpec, list[dict[str, Any]]]:
    """Grid search by purged out-of-fold log loss; returns the spec of the best trial and every trial."""
    names = [n for n, _ in spec.search]
    grid = list(itertools.product(*(values for _, values in spec.search)))
    if len(grid) > spec.max_trials:
        raise MLError(f"the search has {len(grid)} combinations; at most {spec.max_trials} are allowed")
    trials: list[dict[str, Any]] = []
    best, best_loss = spec, math.inf
    for values in grid:
        trial = replace(spec, params=(*spec.params, *zip(names, values, strict=True)), search=())
        scores = cross_validated_scores(x, y, t_start, t_end, trial)
        trials.append({"params": dict(zip(names, values, strict=True)), "log_loss": scores["log_loss"]})
        if scores["log_loss"] < best_loss:
            best, best_loss = trial, scores["log_loss"]
    return best, trials


def cross_validated_scores(
    x: np.ndarray, y: np.ndarray, t_start: np.ndarray, t_end: np.ndarray, spec: TrainSpec
) -> dict[str, Any]:
    """Out-of-fold scores, with the majority class of each training fold as the baseline."""
    _sklearn()
    from sklearn.base import clone
    from sklearn.metrics import accuracy_score, log_loss, roc_auc_score

    template = _estimator(spec.kind, spec.seed, dict(spec.params))
    truth: list[np.ndarray] = []
    probabilities: list[np.ndarray] = []
    baselines: list[np.ndarray] = []
    folds = []
    for fold, (train, test) in enumerate(cv.purged_kfold(t_start, t_end, spec.n_splits, spec.embargo)):
        if len(test) == 0 or len(np.unique(y[train])) < 2:
            folds.append({"fold": fold, "skipped": "one class only in the training data"})
            continue
        model = clone(template).fit(x[train], y[train])
        proba = model.predict_proba(x[test])[:, 1]
        majority = int(y[train].mean() >= 0.5)
        truth.append(y[test])
        probabilities.append(proba)
        baselines.append(np.full(len(test), majority))
        folds.append(
            {"fold": fold, "train": len(train), "test": len(test),
             "accuracy": float(accuracy_score(y[test], proba >= 0.5))}
        )  # fmt: skip
    if not truth:
        raise MLError("no usable cross-validation fold (every training fold had one class)")
    y_true, y_prob, y_base = np.concatenate(truth), np.concatenate(probabilities), np.concatenate(baselines)
    both_classes = len(np.unique(y_true)) == 2
    accuracy = float(accuracy_score(y_true, y_prob >= 0.5))
    baseline = float(accuracy_score(y_true, y_base))
    return {
        "scope": "out-of-fold (purged, embargoed)",
        "samples": len(y_true),
        "accuracy": accuracy,
        "baseline_accuracy": baseline,
        "edge_over_baseline": accuracy - baseline,
        "roc_auc": float(roc_auc_score(y_true, y_prob)) if both_classes else None,
        "log_loss": float(log_loss(y_true, np.clip(y_prob, 1e-6, 1 - 1e-6), labels=[0, 1])),
        "positive_rate": float(y_true.mean()),
        "folds": folds,
    }


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class MLService:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        catalog: DataCatalog,
        models_dir: Path,
        clock: Clock | None = None,
    ) -> None:
        self._sessions = sessions
        self._catalog = catalog
        self._dir = models_dir
        self._clock = clock or SystemClock()

    # ---- data ----------------------------------------------------------------------------------
    def _bars(self, session: Session, name: str, version: str | None, symbols: list[str] | None) -> Any:
        dataset = self._catalog.get(session, name)
        adjust: Adjustment = "split_dividend" if dataset.price_adjustment == PriceAdjustment.RAW else "raw"
        # Back-adjustment only rescales history; features and labels are ratios, so no future level leaks in.
        bars, row = self._catalog.read(session, name, version=version, symbols=symbols, adjust=adjust)
        if bars.empty:
            raise MLError(f"dataset {name!r} has no rows for this selection")
        return bars, row, dataset

    def _dataset(self, bars: pd.DataFrame, spec: TrainSpec) -> pd.DataFrame:
        if spec.label == "forward_sign":
            labels = features.forward_sign_labels(bars, spec.horizon)
        elif spec.label == "triple_barrier":
            labels = features.triple_barrier_labels(bars, spec.horizon)
        else:
            raise MLError(f"unknown label {spec.label!r} (allowed: {', '.join(LABELS)})")
        joined = (
            features.build_features(bars)
            .join(labels, how="inner")
            .sort_index(level="ts", sort_remaining=True)
        )
        if len(joined) < _MIN_SAMPLES:
            raise MLError(f"only {len(joined)} labelled samples; at least {_MIN_SAMPLES} are needed")
        return joined

    # ---- training + registry ---------------------------------------------------------------------
    def train(self, spec: TrainSpec) -> MlModel:
        if not _NAME.match(spec.name):
            raise MLError(f"invalid model name {spec.name!r}: use lowercase letters, digits, '.', '_', '-'")
        if spec.kind not in KINDS:
            raise MLError(f"unknown model kind {spec.kind!r} (allowed: {', '.join(KINDS)})")
        with self._sessions() as session:
            bars, row, dataset = self._bars(
                session, spec.dataset, spec.dataset_version, list(spec.symbols) if spec.symbols else None
            )
            frame = self._dataset(bars, spec)
            names = list(features.FEATURE_NAMES)
            x = frame[names].to_numpy(dtype=float)
            y = frame["y"].to_numpy(dtype=int)
            t_start = frame.index.get_level_values("ts").tz_localize(None).to_numpy()
            t_end = pd.to_datetime(frame["t_end"], utc=True).dt.tz_localize(None).to_numpy()
            spec_requested = spec
            trials: list[dict[str, Any]] = []
            if spec.search:
                spec, trials = search_parameters(x, y, t_start, t_end, spec)
            metrics = cross_validated_scores(x, y, t_start, t_end, spec)
            if trials:
                metrics["search"] = {
                    "trials": trials,
                    "note": f"best of {len(trials)} trials: these scores are optimistic by selection",
                }
            del spec_requested
            estimator = _estimator(spec.kind, spec.seed, dict(spec.params)).fit(x, y)

            import joblib

            model_id = new_id()
            folder = self._dir / model_id
            folder.mkdir(parents=True)
            joblib.dump(estimator, folder / MODEL_FILE)
            shutil.copyfile(features.__file__, folder / FEATURES_FILE)
            version = 1 + int(
                session.execute(
                    select(func.coalesce(func.max(MlModel.version), 0)).where(MlModel.name == spec.name)
                ).scalar_one()
            )
            provenance = Provenance(dataset.provenance)
            body = {
                "id": model_id,
                "name": spec.name,
                "version": version,
                "kind": spec.kind,
                "feature_names": names,
                "feature_version": features.FEATURE_VERSION,
                "min_bars": features.MIN_BARS,
                "dataset": spec.dataset,
                "dataset_version": row.content_hash,
                "data_provenance": provenance.value,
                "label": {"name": spec.label, "horizon": spec.horizon},
                "metrics": metrics,
                "drift_reference": {n: drift.reference_profile(x[:, i]) for i, n in enumerate(names)},
                "sha256": {
                    MODEL_FILE: _sha256(folder / MODEL_FILE),
                    FEATURES_FILE: _sha256(folder / FEATURES_FILE),
                },
            }
            metadata = json.dumps(body, indent=2, sort_keys=True)
            (folder / METADATA_FILE).write_text(metadata, encoding="utf-8")
            record = MlModel(
                id=model_id,
                name=spec.name,
                version=version,
                created_at=self._clock.now(),
                kind=spec.kind,
                dataset=spec.dataset,
                dataset_version=row.content_hash,
                data_provenance=provenance.value,
                artifact_sha256=_sha256(folder / METADATA_FILE),
                spec=json.dumps(
                    {
                        "label": spec.label,
                        "horizon": spec.horizon,
                        "symbols": spec.symbols,
                        "seed": spec.seed,
                        "n_splits": spec.n_splits,
                        "embargo": spec.embargo,
                        "params": dict(spec.params),
                    },
                    sort_keys=True,
                ),
                metrics=json.dumps(metrics, sort_keys=True),
            )
            session.add(record)
            AuditLog().record(
                session, actor_type="user", actor="owner", action="ml.train", target=f"{spec.name}:{version}",
                details={"id": model_id, "dataset_version": row.content_hash, "kind": spec.kind},
            )  # fmt: skip
            session.commit()
            session.refresh(record)
            session.expunge(record)
            return record

    def list_models(self) -> list[MlModel]:
        with self._sessions() as session:
            rows = list(session.execute(select(MlModel).order_by(MlModel.id.desc())).scalars())
            session.expunge_all()
            return rows

    def get(self, reference: str) -> MlModel:
        """By id, ``name`` (latest version) or ``name:version``."""
        name, _, version = reference.partition(":")
        with self._sessions() as session:
            row = session.get(MlModel, reference)
            if row is None:
                query = select(MlModel).where(MlModel.name == name).order_by(MlModel.version.desc())
                if version:
                    if not version.isdigit():
                        raise MLError(f"invalid model version in {reference!r}")
                    query = query.where(MlModel.version == int(version))
                row = session.execute(query.limit(1)).scalar_one_or_none()
            if row is None:
                raise MLError(f"unknown model {reference!r}")
            session.expunge(row)
            return row

    def _verified_folder(self, record: MlModel) -> tuple[Path, dict[str, Any]]:
        folder = self._dir / record.id
        path = folder / METADATA_FILE
        if not path.is_file() or _sha256(path) != record.artifact_sha256:
            raise MLError(f"model {record.id}: metadata is missing or does not match the registry")
        metadata: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        for name, digest in metadata["sha256"].items():
            if not (folder / name).is_file() or _sha256(folder / name) != digest:
                raise MLError(f"model {record.id}: {name} is missing or was changed; refusing to load it")
        return folder, metadata

    def load(self, record: MlModel) -> tuple[Any, dict[str, Any]]:
        _sklearn()
        import joblib

        folder, metadata = self._verified_folder(record)
        return joblib.load(folder / MODEL_FILE), metadata

    # ---- use ---------------------------------------------------------------------------------
    def predict(
        self, reference: str, dataset: str, *, version: str | None = None, symbols: list[str] | None = None
    ) -> pd.DataFrame:
        record = self.get(reference)
        estimator, metadata = self.load(record)
        with self._sessions() as session:
            bars, _, _ = self._bars(session, dataset, version, symbols)
        frame = features.build_features(bars)
        out = pd.DataFrame(index=frame.index)
        out["probability_up"] = estimator.predict_proba(
            frame[metadata["feature_names"]].to_numpy(dtype=float)
        )[:, 1]
        return out

    def drift(
        self, reference: str, dataset: str, *, version: str | None = None, last: int = 252
    ) -> dict[str, Any]:
        """Compare the most recent ``last`` feature rows with the training distribution."""
        record = self.get(reference)
        _, metadata = self._verified_folder(record)
        with self._sessions() as session:
            bars, row, _ = self._bars(session, dataset, version, None)
        frame = features.build_features(bars).sort_index(level="ts").tail(last)
        report = drift.drift_report(
            metadata["drift_reference"], {n: frame[n].to_numpy() for n in metadata["feature_names"]}
        )
        return {"model": f"{record.name}:{record.version}", "dataset_version": row.content_hash, **report}

    def attach(self, reference: str, strategy_dir: Path) -> Path:
        """Copy a verified model into ``<strategy>/models/<name>/`` for use with
        ``quantlab_lean.load_ml_model``."""
        record = self.get(reference)
        folder, metadata = self._verified_folder(record)
        if not strategy_dir.is_dir():
            raise MLError(f"strategy folder not found: {strategy_dir}")
        target = strategy_dir / "models" / record.name
        if target.exists():
            raise MLError(f"{target} already exists; it is never overwritten (remove it first to replace it)")
        target.mkdir(parents=True)
        for name in (MODEL_FILE, FEATURES_FILE, METADATA_FILE):
            shutil.copyfile(folder / name, target / name)
        with self._sessions() as session:
            AuditLog().record(
                session, actor_type="user", actor="owner", action="ml.attach", target=str(target),
                details={"model": metadata["id"], "version": metadata["version"]},
            )  # fmt: skip
            session.commit()
        return target
