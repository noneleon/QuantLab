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
import sys
from collections.abc import Callable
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
from quantlab.core.plugins import PLUGIN_PACKAGE, Extension, PluginError, Registry
from quantlab.data.catalog import DataCatalog
from quantlab.data.corporate_actions import Adjustment
from quantlab.data.schema import PriceAdjustment, Provenance
from quantlab.ml import builtins as _builtins  # noqa: F401 - registers QuantLab's own kinds
from quantlab.ml import cv, drift, pipeline
from quantlab.ml.models import MlModel
from quantlab.ml.registry import ModelContext, feature_sets, labels, models

MODEL_FILE = "model.joblib"
FEATURES_FILE = "features.py"
METADATA_FILE = "metadata.json"
DEFAULT_FEATURE_FUNCTION = "features_for_symbol"  # artifacts written before ML-007 do not name it
_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,79}$")
_MIN_SAMPLES = 100
_EXTRAS = {"ml": "uv sync --extra ml", "dl": "uv sync --extra dl"}
# QuantLab's own modules that are stored with a model like plugin files: they need nothing else from
# QuantLab, so the model also loads where QuantLab is not installed (LEAN's Docker image).
SHIPPED_MODULES = ("quantlab.ml.deep",)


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
    search: tuple[tuple[str, tuple[Any, ...]], ...] = ()  # grid searched by the out-of-fold objective
    max_trials: int = 50
    feature_set: str = "default"
    lookback: int = 1  # bars per sample; above 1 the model sees a sequence
    label_params: tuple[tuple[str, Any], ...] = ()


@dataclass(frozen=True)
class TrainingTable:
    """One row per labelled bar, in time order: the model inputs, ``y`` and ``t_end``."""

    frame: pd.DataFrame
    inputs: tuple[str, ...]  # lookback * n_features columns, oldest bar first
    feature_names: tuple[str, ...]
    task: str
    lookback: int

    @property
    def x(self) -> np.ndarray:
        values: np.ndarray = self.frame[list(self.inputs)].to_numpy(dtype=float)
        return values

    @property
    def y(self) -> np.ndarray:
        values: np.ndarray = self.frame["y"].to_numpy(dtype=int if self.task == "classification" else float)
        return values

    @property
    def t_start(self) -> np.ndarray:
        values: np.ndarray = self.frame.index.get_level_values("ts").tz_localize(None).to_numpy()
        return values

    @property
    def t_end(self) -> np.ndarray:
        ends = pd.to_datetime(self.frame["t_end"], utc=True).dt.tz_localize(None)
        values: np.ndarray = ends.to_numpy()
        return values

    def context(self, seed: int) -> ModelContext:
        return ModelContext(self.task, seed, len(self.feature_names), self.lookback, self.feature_names)


def _joblib() -> Any:
    try:
        import joblib
    except ImportError as exc:
        raise MLError("joblib is not installed: uv sync --extra ml") from exc
    return joblib


def _extension(registry: Registry[Any], name: str) -> Extension[Any]:
    try:
        return registry.get(name)
    except PluginError as exc:
        raise MLError(str(exc)) from exc


def _task(spec: TrainSpec) -> str:
    return str(_extension(labels, spec.label).meta.get("task", "classification"))


def build_estimator(spec: TrainSpec, ctx: ModelContext) -> Any:
    """A new, unfitted estimator of ``spec.kind`` from the model registry."""
    ext = _extension(models, spec.kind)
    tasks = tuple(ext.meta.get("tasks", ("classification",)))
    if ctx.task not in tasks:
        raise MLError(
            f"model kind {spec.kind!r} does {' and '.join(tasks)}, but label {spec.label!r} is a "
            f"{ctx.task} label"
        )
    try:
        estimator = ext.obj(ctx, **dict(spec.params))
    except ImportError as exc:
        fix = _EXTRAS.get(str(ext.meta.get("needs")), "install it into QuantLab's environment")
        raise MLError(
            f"{exc.name or 'a library'} is not installed, and model kind {spec.kind!r} needs it: {fix}"
        ) from exc
    except TypeError as exc:
        raise MLError(f"invalid parameters for {spec.kind}: {exc}") from exc
    method = "predict_proba" if ctx.task == "classification" else "predict"
    if not callable(getattr(estimator, "fit", None)) or not callable(getattr(estimator, method, None)):
        raise MLError(f"model kind {spec.kind!r} must return an object with fit(X, y) and {method}(X)")
    return estimator


def _fit(spec: TrainSpec, ctx: ModelContext, x: np.ndarray, y: np.ndarray) -> Any:
    try:
        return build_estimator(spec, ctx).fit(x, y)
    except TypeError as exc:  # scikit-learn reports unknown parameters when fitting
        raise MLError(f"invalid parameters for {spec.kind}: {exc}") from exc


def _context(spec: TrainSpec, x: np.ndarray) -> ModelContext:
    return ModelContext(_task(spec), spec.seed, x.shape[1] // max(spec.lookback, 1), spec.lookback, ())


def _objective(task: str) -> str:
    return "log_loss" if task == "classification" else "rmse"


def search_parameters(
    x: np.ndarray,
    y: np.ndarray,
    t_start: np.ndarray,
    t_end: np.ndarray,
    spec: TrainSpec,
    ctx: ModelContext | None = None,
) -> tuple[TrainSpec, list[dict[str, Any]]]:
    """Grid search by the purged out-of-fold objective (log loss, or RMSE for regression); returns the
    spec of the best trial and every trial."""
    ctx = ctx or _context(spec, x)
    objective = _objective(ctx.task)
    names = [n for n, _ in spec.search]
    grid = list(itertools.product(*(values for _, values in spec.search)))
    if len(grid) > spec.max_trials:
        raise MLError(f"the search has {len(grid)} combinations; at most {spec.max_trials} are allowed")
    trials: list[dict[str, Any]] = []
    best, best_loss = spec, math.inf
    for values in grid:
        trial = replace(spec, params=(*spec.params, *zip(names, values, strict=True)), search=())
        scores = cross_validated_scores(x, y, t_start, t_end, trial, ctx)
        trials.append({"params": dict(zip(names, values, strict=True)), objective: scores[objective]})
        if scores[objective] < best_loss:
            best, best_loss = trial, scores[objective]
    return best, trials


def cross_validated_scores(
    x: np.ndarray,
    y: np.ndarray,
    t_start: np.ndarray,
    t_end: np.ndarray,
    spec: TrainSpec,
    ctx: ModelContext | None = None,
) -> dict[str, Any]:
    """Out-of-fold scores against a baseline that knows only each training fold: its majority class
    (classification) or its mean (regression)."""
    ctx = ctx or _context(spec, x)
    classify = ctx.task == "classification"
    truth: list[np.ndarray] = []
    predictions: list[np.ndarray] = []
    baselines: list[np.ndarray] = []
    folds: list[dict[str, Any]] = []
    for fold, (train, test) in enumerate(cv.purged_kfold(t_start, t_end, spec.n_splits, spec.embargo)):
        if len(test) == 0 or len(train) == 0:
            folds.append({"fold": fold, "skipped": "no training or test samples"})
            continue
        if classify and len(np.unique(y[train])) < 2:
            folds.append({"fold": fold, "skipped": "one class only in the training data"})
            continue
        model = _fit(spec, ctx, x[train], y[train])
        if classify:
            predicted = np.asarray(model.predict_proba(x[test]), dtype=float)[:, 1]
            baseline = np.full(len(test), int(y[train].mean() >= 0.5))
            score = {"accuracy": float(((predicted >= 0.5).astype(int) == y[test]).mean())}
        else:
            predicted = np.asarray(model.predict(x[test]), dtype=float).reshape(-1)
            baseline = np.full(len(test), float(y[train].mean()))
            score = {"rmse": float(np.sqrt(np.mean((predicted - y[test]) ** 2)))}
        if len(predicted) != len(test) or not np.isfinite(predicted).all():
            raise MLError(f"model kind {spec.kind!r} returned predictions that are missing or not finite")
        truth.append(y[test])
        predictions.append(predicted)
        baselines.append(baseline)
        folds.append({"fold": fold, "train": len(train), "test": len(test), **score})
    if not truth:
        raise MLError("no usable cross-validation fold (every training fold had one class)")
    y_true, y_pred, y_base = np.concatenate(truth), np.concatenate(predictions), np.concatenate(baselines)
    common = {"scope": "out-of-fold (purged, embargoed)", "task": ctx.task, "samples": len(y_true)}
    if classify:
        return {**common, **_classification_scores(y_true, y_pred, y_base), "folds": folds}
    return {**common, **_regression_scores(y_true, y_pred, y_base), "folds": folds}


def _classification_scores(y_true: np.ndarray, y_prob: np.ndarray, y_base: np.ndarray) -> dict[str, Any]:
    try:
        from sklearn.metrics import log_loss, roc_auc_score
    except ImportError as exc:
        raise MLError("scikit-learn is not installed: uv sync --extra ml") from exc
    both_classes = len(np.unique(y_true)) == 2
    accuracy = float(((y_prob >= 0.5).astype(int) == y_true).mean())
    baseline = float((y_base == y_true).mean())
    return {
        "accuracy": accuracy,
        "baseline_accuracy": baseline,
        "edge_over_baseline": accuracy - baseline,
        "roc_auc": float(roc_auc_score(y_true, y_prob)) if both_classes else None,
        "log_loss": float(log_loss(y_true, np.clip(y_prob, 1e-6, 1 - 1e-6), labels=[0, 1])),
        "positive_rate": float(y_true.mean()),
    }


def _regression_scores(y_true: np.ndarray, y_pred: np.ndarray, y_base: np.ndarray) -> dict[str, Any]:
    rmse = float(np.sqrt(np.mean((y_pred - y_true) ** 2)))
    baseline = float(np.sqrt(np.mean((y_base - y_true) ** 2)))
    varies = float(np.std(y_pred)) > 0 and float(np.std(y_true)) > 0
    return {
        "rmse": rmse,
        "baseline_rmse": baseline,
        "edge_over_baseline": baseline - rmse,
        # Information coefficient: correlation of prediction and outcome (rank IC ignores outliers).
        "ic": float(np.corrcoef(y_pred, y_true)[0, 1]) if varies else None,
        "rank_ic": float(pd.Series(y_pred).corr(pd.Series(y_true), method="spearman")) if varies else None,
        "hit_rate": float((np.sign(y_pred) == np.sign(y_true)).mean()),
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
        plugins: Callable[[], object] | None = None,
    ) -> None:
        """``plugins``: called before anything that needs user extensions (loads the plugin folder)."""
        self._sessions = sessions
        self._catalog = catalog
        self._dir = models_dir
        self._clock = clock or SystemClock()
        self._plugins = plugins

    def _prepare(self) -> None:
        if self._plugins is not None:
            self._plugins()

    # ---- data ----------------------------------------------------------------------------------
    def _bars(self, session: Session, name: str, version: str | None, symbols: list[str] | None) -> Any:
        dataset = self._catalog.get(session, name)
        adjust: Adjustment = "split_dividend" if dataset.price_adjustment == PriceAdjustment.RAW else "raw"
        # Back-adjustment only rescales history; features and labels are ratios, so no future level leaks in.
        bars, row = self._catalog.read(session, name, version=version, symbols=symbols, adjust=adjust)
        if bars.empty:
            raise MLError(f"dataset {name!r} has no rows for this selection")
        return bars, row, dataset

    def _read(self, dataset: str, version: str | None, symbols: list[str] | None) -> pd.DataFrame:
        with self._sessions() as session:
            bars, _, _ = self._bars(session, dataset, version, symbols)
        frame: pd.DataFrame = bars
        return frame

    def _table(self, bars: pd.DataFrame, spec: TrainSpec) -> TrainingTable:
        feature_ext = _extension(feature_sets, spec.feature_set)
        label_ext = _extension(labels, spec.label)
        try:
            if not feature_ext.builtin:
                pipeline.check_no_lookahead(feature_ext.obj, bars, spec.feature_set)
            inputs = pipeline.build_features(bars, feature_ext.obj, spec.feature_set, spec.lookback)
            targets = pipeline.build_labels(bars, label_ext, spec.horizon, dict(spec.label_params))
        except pipeline.PipelineError as exc:
            raise MLError(str(exc)) from exc
        columns = [str(c) for c in inputs.columns]
        per_bar = len(columns) // spec.lookback
        names = columns if spec.lookback == 1 else [c.removesuffix("@0") for c in columns[-per_bar:]]
        clash = sorted({"y", "t_end"} & set(columns))
        if clash:
            raise MLError(f"feature set {spec.feature_set!r} may not name a column {clash[0]!r}")
        joined = inputs.join(targets, how="inner").sort_index(level="ts", sort_remaining=True)
        task = str(label_ext.meta.get("task", "classification"))
        return TrainingTable(joined, tuple(columns), tuple(names), task, spec.lookback)

    def features(
        self,
        dataset: str,
        feature_set: str = "default",
        *,
        version: str | None = None,
        symbols: list[str] | None = None,
        lookback: int = 1,
    ) -> pd.DataFrame:
        """Features of a dataset version, indexed by (symbol, ts). Research only."""
        self._prepare()
        ext = _extension(feature_sets, feature_set)
        bars = self._read(dataset, version, symbols)
        try:
            return pipeline.build_features(bars, ext.obj, feature_set, lookback)
        except pipeline.PipelineError as exc:
            raise MLError(str(exc)) from exc

    def table(self, spec: TrainSpec) -> TrainingTable:
        """The table ``train`` would fit on, for your own experiments (nothing is stored)."""
        self._prepare()
        bars = self._read(spec.dataset, spec.dataset_version, list(spec.symbols) if spec.symbols else None)
        return self._table(bars, spec)

    # ---- training + registry ---------------------------------------------------------------------
    def train(self, spec: TrainSpec) -> MlModel:
        if not _NAME.match(spec.name):
            raise MLError(f"invalid model name {spec.name!r}: use lowercase letters, digits, '.', '_', '-'")
        if spec.lookback < 1:
            raise MLError("lookback must be positive")
        self._prepare()
        feature_ext = _extension(feature_sets, spec.feature_set)
        model_ext = _extension(models, spec.kind)
        with self._sessions() as session:
            bars, row, dataset = self._bars(
                session, spec.dataset, spec.dataset_version, list(spec.symbols) if spec.symbols else None
            )
            table = self._table(bars, spec)
            if len(table.frame) < _MIN_SAMPLES:
                raise MLError(f"only {len(table.frame)} labelled samples; at least {_MIN_SAMPLES} are needed")
            ctx = table.context(spec.seed)
            x, y, t_start, t_end = table.x, table.y, table.t_start, table.t_end
            _joblib()
            trials: list[dict[str, Any]] = []
            if spec.search:
                spec, trials = search_parameters(x, y, t_start, t_end, spec, ctx)
            metrics = cross_validated_scores(x, y, t_start, t_end, spec, ctx)
            if trials:
                metrics["search"] = {
                    "trials": trials,
                    "note": f"best of {len(trials)} trials: these scores are optimistic by selection",
                }
            estimator = _fit(spec, ctx, x, y)

            model_id = new_id()
            folder = self._dir / model_id
            folder.mkdir(parents=True)
            try:
                files = self._write_artifact(folder, estimator, feature_ext, bars, spec, table)
            except BaseException:
                shutil.rmtree(folder, ignore_errors=True)  # nothing was registered: leave no half model
                raise
            version = 1 + int(
                session.execute(
                    select(func.coalesce(func.max(MlModel.version), 0)).where(MlModel.name == spec.name)
                ).scalar_one()
            )
            provenance = Provenance(dataset.provenance)
            per_bar = len(table.feature_names)
            feature_min = feature_ext.meta.get("min_bars") or pipeline.measured_min_bars(
                feature_ext.obj, bars, spec.feature_set
            )
            body = {
                "id": model_id,
                "name": spec.name,
                "version": version,
                "kind": spec.kind,
                "task": table.task,
                "feature_names": list(table.feature_names),
                "feature_set": {
                    "name": spec.feature_set,
                    "version": feature_ext.meta.get("version", 1),
                    "origin": feature_ext.describe()["origin"],
                },
                "feature_function": files["feature_function"],
                "feature_version": feature_ext.meta.get("version", 1),
                "lookback": spec.lookback,
                "min_bars": int(feature_min) + spec.lookback - 1,
                "dataset": spec.dataset,
                "dataset_version": row.content_hash,
                "data_provenance": provenance.value,
                "label": {"name": spec.label, "horizon": spec.horizon, "params": dict(spec.label_params)},
                "metrics": metrics,
                "drift_reference": {
                    n: drift.reference_profile(x[:, x.shape[1] - per_bar + i])
                    for i, n in enumerate(table.feature_names)
                },
                "code": files["code"],
                "reloadable": files["reloadable"],
                "model_origin": model_ext.describe()["origin"],
                "sha256": {name: _sha256(folder / name) for name in files["names"]},
            }
            metadata = json.dumps(body, indent=2, sort_keys=True, default=str)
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
                        "label_params": dict(spec.label_params),
                        "task": table.task,
                        "feature_set": spec.feature_set,
                        "lookback": spec.lookback,
                        "horizon": spec.horizon,
                        "symbols": spec.symbols,
                        "seed": spec.seed,
                        "n_splits": spec.n_splits,
                        "embargo": spec.embargo,
                        "params": dict(spec.params),
                    },
                    sort_keys=True,
                    default=str,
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

    def _write_artifact(
        self,
        folder: Path,
        estimator: Any,
        feature_ext: Extension[Any],
        bars: pd.DataFrame,
        spec: TrainSpec,
        table: TrainingTable,
    ) -> dict[str, Any]:
        """Model, feature code and the plugin files the model needs; each proven to load again."""
        alone = "Its code must work on its own (numpy and pandas only, no notebook variables)."
        try:
            text, function = pipeline.feature_code(feature_ext)
            (folder / FEATURES_FILE).write_bytes(text)
            stored = pipeline.load_feature_function(folder / FEATURES_FILE, function)
        except pipeline.PipelineError as exc:
            raise MLError(str(exc)) from exc
        except Exception as exc:  # the stored copy is user code run on its own
            raise MLError(
                f"feature set {spec.feature_set!r} cannot be stored with the model: "
                f"{type(exc).__name__}: {exc}. {alone}"
            ) from exc
        problem = pipeline.same_features(stored, feature_ext.obj, bars, spec.feature_set)
        if problem:
            raise MLError(
                f"feature set {spec.feature_set!r} cannot be stored with the model: {problem}. {alone}"
            )
        joblib = _joblib()
        try:
            joblib.dump(estimator, folder / MODEL_FILE)
            needed = pipeline.pickled_modules(estimator)
        except Exception as exc:
            raise MLError(
                f"the fitted {spec.kind} model cannot be saved: {type(exc).__name__}: {exc}"
            ) from exc
        code: dict[str, str] = {}
        shipped = [m for m in needed if m.startswith(PLUGIN_PACKAGE + ".") or m in SHIPPED_MODULES]
        for module in sorted(shipped):
            source = getattr(sys.modules.get(module), "__file__", None)
            if source is None:
                raise MLError(f"plugin module {module} has no file; the model cannot be stored")
            target = f"code__{module.removeprefix(PLUGIN_PACKAGE + '.').replace('.', '_')}.py"
            shutil.copyfile(source, folder / target)
            code[module] = target
        with pipeline.stored_modules(folder, code):
            again = joblib.load(folder / MODEL_FILE)
        sample = table.x[:64]
        method = "predict_proba" if table.task == "classification" else "predict"
        if not np.allclose(
            np.asarray(getattr(again, method)(sample), dtype=float),
            np.asarray(getattr(estimator, method)(sample), dtype=float),
            rtol=1e-6,
            atol=1e-8,
        ):
            raise MLError(f"the saved {spec.kind} model does not predict like the fitted one; not registered")
        return {
            "feature_function": function,
            "code": code,
            "reloadable": "__main__" not in needed,
            "names": [MODEL_FILE, FEATURES_FILE, *code.values()],
        }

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

    def metadata(self, record: MlModel) -> dict[str, Any]:
        """The verified ``metadata.json`` of a model (no code is run)."""
        return self._verified_folder(record)[1]

    def load(self, record: MlModel) -> tuple[Any, dict[str, Any]]:
        self._prepare()
        joblib = _joblib()
        folder, metadata = self._verified_folder(record)
        try:
            with pipeline.stored_modules(folder, metadata.get("code", {})):
                return joblib.load(folder / MODEL_FILE), metadata
        except (AttributeError, ImportError) as exc:
            why = (
                "it uses classes defined in a notebook, so only the session that trained it can load it"
                if not metadata.get("reloadable", True)
                else f"{type(exc).__name__}: {exc}"
            )
            raise MLError(f"model {record.name}:{record.version} cannot be loaded: {why}") from exc

    def _stored_features(self, folder: Path, metadata: dict[str, Any]) -> pipeline.FeatureFn:
        try:
            return pipeline.load_feature_function(
                folder / FEATURES_FILE, metadata.get("feature_function", DEFAULT_FEATURE_FUNCTION)
            )
        except Exception as exc:
            raise MLError(f"the feature code of model {metadata['id']} does not load: {exc}") from exc

    # ---- use ---------------------------------------------------------------------------------
    def predict(
        self, reference: str, dataset: str, *, version: str | None = None, symbols: list[str] | None = None
    ) -> pd.DataFrame:
        """``probability_up`` (classification) or ``prediction`` (regression) per (symbol, ts), with the
        feature code stored with the model."""
        record = self.get(reference)
        estimator, metadata = self.load(record)
        fn = self._stored_features(self._dir / record.id, metadata)
        name = metadata.get("feature_set", {}).get("name", "default")
        bars = self._read(dataset, version, symbols)
        try:
            frame = pipeline.build_features(bars, fn, name, int(metadata.get("lookback", 1)))
        except pipeline.PipelineError as exc:
            raise MLError(str(exc)) from exc
        out = pd.DataFrame(index=frame.index)
        values = frame.to_numpy(dtype=float)
        if metadata.get("task", "classification") == "classification":
            out["probability_up"] = np.asarray(estimator.predict_proba(values), dtype=float)[:, 1]
        else:
            out["prediction"] = np.asarray(estimator.predict(values), dtype=float).reshape(-1)
        return out

    def drift(
        self, reference: str, dataset: str, *, version: str | None = None, last: int = 252
    ) -> dict[str, Any]:
        """Compare the most recent ``last`` feature rows with the training distribution."""
        record = self.get(reference)
        folder, metadata = self._verified_folder(record)
        fn = self._stored_features(folder, metadata)
        with self._sessions() as session:
            bars, row, _ = self._bars(session, dataset, version, None)
        name = metadata.get("feature_set", {}).get("name", "default")
        try:
            frame = pipeline.build_features(bars, fn, name).sort_index(level="ts").tail(last)
        except pipeline.PipelineError as exc:
            raise MLError(str(exc)) from exc
        report = drift.drift_report(
            metadata["drift_reference"], {n: frame[n].to_numpy() for n in metadata["feature_names"]}
        )
        return {"model": f"{record.name}:{record.version}", "dataset_version": row.content_hash, **report}

    def attach(self, reference: str, strategy_dir: Path) -> Path:
        """Copy a verified model into ``<strategy>/models/<name>/`` for use with
        ``quantlab_lean.load_ml_model``."""
        record = self.get(reference)
        folder, metadata = self._verified_folder(record)
        if not metadata.get("reloadable", True):
            raise MLError(
                f"model {record.name}:{record.version} uses classes defined in a notebook and cannot run "
                "in a strategy; move them to a plugin file (quantlab plugin new) and train again"
            )
        if not strategy_dir.is_dir():
            raise MLError(f"strategy folder not found: {strategy_dir}")
        target = strategy_dir / "models" / record.name
        if target.exists():
            raise MLError(f"{target} already exists; it is never overwritten (remove it first to replace it)")
        target.mkdir(parents=True)
        for name in (*metadata["sha256"], METADATA_FILE):
            shutil.copyfile(folder / name, target / name)
        with self._sessions() as session:
            AuditLog().record(
                session, actor_type="user", actor="owner", action="ml.attach", target=str(target),
                details={"model": metadata["id"], "version": metadata["version"]},
            )  # fmt: skip
            session.commit()
        return target
