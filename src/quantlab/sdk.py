"""QuantLab from Python (SDK-001): one object for data, features, models, strategies and backtests.

    import quantlab as ql

    lab = ql.open()                                   # QUANTLAB_HOME; also loads your plugins
    lab.data.create("spy", provenance="real_historical", source="my broker export")
    lab.data.import_frame("spy", frame, symbol="SPY")
    table = lab.ml.table("spy", label="forward_return", lookback=20)      # for your own experiments
    model = lab.ml.train("spy-lstm", "spy", model="torch_lstm", label="forward_return", lookback=20)
    model.predict("spy").tail()
    run = lab.backtest("my-strategy", dataset="spy")
    run.metrics, run.equity, run.orders

Everything here calls the same services as the CLI and the web UI: the same validation, versioning,
provenance labels and audit log. There is deliberately no order entry: paper and live trading stay with
``quantlab paper`` / ``quantlab live``, where the risk gate and the confirmations are.
"""

from __future__ import annotations

import builtins
import warnings
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pandas as pd

from quantlab.backtest.models import BacktestRun
from quantlab.bootstrap import AppContext
from quantlab.core.plugins import REGISTRIES
from quantlab.data import factory as _factory  # also registers the built-in data providers
from quantlab.data.providers.base import BarRequest, DataProvider, LicenseInfo
from quantlab.data.providers.csv_file import CsvFileProvider, FrameProvider, load_actions_csv
from quantlab.data.schema import AssetClass, PriceAdjustment, Provenance, Resolution
from quantlab.ml import cv
from quantlab.ml.models import MlModel
from quantlab.ml.service import MLService, TrainingTable, TrainSpec
from quantlab.research.api import NonRealDataWarning, Research
from quantlab.strategies.workspace import bundled_templates_dir, list_templates

Conflict = Literal["reject", "replace"]


def _utc(value: Any) -> datetime | None:
    if value is None:
        return None
    ts = pd.Timestamp(value)
    out: datetime = (ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")).to_pydatetime()
    return out


def _pairs(values: Mapping[str, Any] | None) -> tuple[tuple[str, Any], ...]:
    return tuple((values or {}).items())


# ---- data ------------------------------------------------------------------------------------------
class DataAPI:
    def __init__(self, lab: QuantLab) -> None:
        self._lab = lab
        self._ctx = lab.context

    def list(self) -> pd.DataFrame:
        return self._lab.research.datasets()

    def create(
        self,
        name: str,
        *,
        provenance: str,
        source: str,
        asset_class: str = "equity",
        market: str = "usa",
        resolution: str = "daily",
        price_adjustment: str = "raw",
        license_terms: str = "user-supplied data; licence not stated",
        redistribution_allowed: bool = False,
        calendar: str | None = None,
        description: str = "",
    ) -> dict[str, str]:
        """Create an empty dataset. ``provenance`` has no default on purpose: say what the data is
        (``real_historical``, ``live_recorded``, ``synthetic`` or ``sample``); reports repeat it."""
        with self._ctx.sessions() as session:
            dataset = self._ctx.data.create_dataset(
                session,
                name,
                asset_class=AssetClass(asset_class),
                market=market,
                resolution=Resolution(resolution),
                provenance=Provenance(provenance),
                price_adjustment=PriceAdjustment(price_adjustment),
                source=source,
                license=LicenseInfo(license_terms, redistribution_allowed),
                calendar=calendar,
                description=description,
            )
            identity = dataset.identity()
            session.commit()
        return identity

    def _import(
        self, name: str, make: Any, actions: Path | str | None, symbol: str | None, on_conflict: Conflict
    ) -> dict[str, Any]:
        with self._ctx.sessions() as session:
            dataset = self._ctx.data.get(session, name)
            provider: CsvFileProvider = make(dataset.calendar)
            raw = provider.fetch_bars(BarRequest((), Resolution(dataset.resolution)))
            if actions is not None:
                raw = replace(raw, actions=load_actions_csv(Path(actions), symbol))
            result = self._ctx.data.import_bars(session, name, provider, raw, on_conflict=on_conflict)
            session.commit()
            return _import_summary(name, result)

    def import_frame(
        self,
        name: str,
        frame: pd.DataFrame,
        *,
        symbol: str | None = None,
        timezone: str = "UTC",
        bar_start: bool = False,
        actions: Path | str | None = None,
        on_conflict: Conflict = "reject",
    ) -> dict[str, Any]:
        """Validate a DataFrame (date/timestamp, open, high, low, close[, volume, symbol]; a datetime index
        works too) and publish it as a new version of dataset ``name``, merged with the latest one."""
        return self._import(
            name,
            lambda calendar: FrameProvider(
                frame, calendar=calendar, symbol=symbol, timezone=timezone, timestamp_is_bar_start=bar_start
            ),
            actions,
            symbol,
            on_conflict,
        )

    def import_file(
        self,
        name: str,
        path: Path | str,
        *,
        symbol: str | None = None,
        timezone: str = "UTC",
        bar_start: bool = False,
        actions: Path | str | None = None,
        on_conflict: Conflict = "reject",
    ) -> dict[str, Any]:
        """The same for a CSV or Parquet file."""
        return self._import(
            name,
            lambda calendar: CsvFileProvider(
                Path(path),
                calendar=calendar,
                symbol=symbol,
                timezone=timezone,
                timestamp_is_bar_start=bar_start,
            ),
            actions,
            symbol,
            on_conflict,
        )

    def fetch(
        self,
        name: str,
        symbols: Sequence[str],
        *,
        start: Any = None,
        end: Any = None,
        provider: str | DataProvider | None = None,
        on_conflict: Conflict = "reject",
    ) -> dict[str, Any]:
        """Download bars into dataset ``name`` from a provider: a registered name (default: the configured
        one), or any object with ``name``, ``license`` and ``fetch_bars(request)``."""
        with self._ctx.sessions() as session:
            dataset = self._ctx.data.get(session, name)
            source = (
                provider
                if provider is not None and not isinstance(provider, str)
                else _factory.historical_provider(
                    self._ctx.settings, self._ctx.secrets, dataset.calendar, provider
                )
            )
            request = BarRequest(tuple(symbols), Resolution(dataset.resolution), _utc(start), _utc(end))
            result = self._ctx.data.fetch(session, name, source, request, on_conflict=on_conflict)
            session.commit()
            return _import_summary(name, result)

    def bars(self, name: str, **kwargs: Any) -> pd.DataFrame:
        """Canonical bars (``symbols=``, ``start=``, ``end=``, ``version=``, ``adjust=``)."""
        return self._lab.research.history(name, **kwargs)

    def closes(self, name: str, **kwargs: Any) -> pd.DataFrame:
        """Wide close prices: one column per symbol."""
        return self._lab.research.closes(name, **kwargs)


def _import_summary(name: str, result: Any) -> dict[str, Any]:
    version = result.version
    return {
        "dataset": name,
        "created": result.created,
        "version": version.content_hash if version else None,
        "rows": version.row_count if version else 0,
        "warnings": [f"{i.check}: {i.count} ({i.symbol or '*'})" for i in result.report.warnings],
        "notes": list(result.notes),
    }


# ---- machine learning ------------------------------------------------------------------------------
class Model:
    """A registered model version."""

    def __init__(self, service: MLService, record: MlModel) -> None:
        self._service = service
        self.record = record
        self.id, self.name, self.version, self.kind = record.id, record.name, record.version, record.kind
        self.dataset, self.dataset_version = record.dataset, record.dataset_version
        self.data_provenance = record.data_provenance
        self.metrics: dict[str, Any] = record.json("metrics")
        self.spec: dict[str, Any] = record.json("spec")

    @property
    def reference(self) -> str:
        return f"{self.name}:{self.version}"

    @property
    def is_real(self) -> bool:
        return Provenance(self.data_provenance).is_real

    @property
    def metadata(self) -> dict[str, Any]:
        return self._service.metadata(self.record)

    @property
    def estimator(self) -> Any:
        """The fitted estimator (checksums are verified before it is loaded)."""
        return self._service.load(self.record)[0]

    def predict(
        self, dataset: str, *, symbols: list[str] | None = None, version: str | None = None
    ) -> pd.DataFrame:
        return self._service.predict(self.reference, dataset, version=version, symbols=symbols)

    def drift(self, dataset: str, *, last: int = 252) -> dict[str, Any]:
        return self._service.drift(self.reference, dataset, last=last)

    def attach(self, strategy_dir: Path | str) -> Path:
        """Copy the model into a strategy folder for ``quantlab_lean.ml.load_ml_model``."""
        return self._service.attach(self.reference, Path(strategy_dir))

    def __repr__(self) -> str:
        m = self.metrics
        if m.get("task", "classification") == "regression":
            scores = f"rmse {m['rmse']:.5f} (baseline {m['baseline_rmse']:.5f}), rank IC {m['rank_ic']}"
        else:
            scores = f"accuracy {m['accuracy']:.3f} (baseline {m['baseline_accuracy']:.3f})"
        note = "" if self.is_real else f", {self.data_provenance} data: not evidence of real skill"
        return f"<Model {self.reference} {self.kind}: out-of-fold {scores}{note}>"


class MLAPI:
    def __init__(self, lab: QuantLab) -> None:
        self._service = lab.context.ml()

    def features(
        self,
        dataset: str,
        feature_set: str = "default",
        *,
        symbols: list[str] | None = None,
        version: str | None = None,
        lookback: int = 1,
    ) -> pd.DataFrame:
        return self._service.features(
            dataset, feature_set, version=version, symbols=symbols, lookback=lookback
        )

    def _spec(self, name: str, dataset: str, options: dict[str, Any]) -> TrainSpec:
        symbols = options.pop("symbols", None)
        search = options.pop("search", None) or {}
        return TrainSpec(
            name,
            dataset,
            kind=options.pop("model", "gradient_boosting"),
            label=options.pop("label", "forward_sign"),
            horizon=options.pop("horizon", 5),
            dataset_version=options.pop("version", None),
            symbols=tuple(symbols) if symbols else None,
            n_splits=options.pop("splits", 5),
            embargo=options.pop("embargo", 0.01),
            seed=options.pop("seed", 7),
            params=_pairs(options.pop("params", None)),
            search=tuple((k, tuple(v)) for k, v in search.items()),
            max_trials=options.pop("max_trials", 50),
            feature_set=options.pop("feature_set", "default"),
            lookback=options.pop("lookback", 1),
            label_params=_pairs(options.pop("label_params", None)),
        )

    def table(self, dataset: str, **options: Any) -> TrainingTable:
        """Features joined with labels, in time order, without training anything: ``table.frame``,
        ``table.x``, ``table.y``. Options as in ``train`` (label, feature_set, horizon, lookback, ...)."""
        spec = self._spec("table", dataset, options)
        _no_unknown(options)
        return self._service.table(spec)

    def splits(
        self, table: TrainingTable, n_splits: int = 5, embargo: float = 0.01
    ) -> Iterator[tuple[np.ndarray, np.ndarray]]:
        """Purged, embargoed K-fold indices for a table: the splits ``train`` scores with."""
        return cv.purged_kfold(table.t_start, table.t_end, n_splits, embargo)

    def train(self, name: str, dataset: str, **options: Any) -> Model:
        """Train and register a model version.

        Options: ``model`` (kind), ``label``, ``feature_set``, ``horizon``, ``lookback``, ``params`` (dict
        for the model), ``label_params``, ``search`` ({param: [values]}), ``symbols``, ``version``,
        ``splits``, ``embargo``, ``seed``. Kinds, labels and feature sets: ``lab.extensions()``."""
        spec = self._spec(name, dataset, options)
        _no_unknown(options)
        model = Model(self._service, self._service.train(spec))
        if not model.is_real:
            warnings.warn(
                f"model {model.reference} was trained on {model.data_provenance} data: not real market data",
                NonRealDataWarning,
                stacklevel=2,
            )
        return model

    def get(self, reference: str) -> Model:
        """By id, ``name`` (latest version) or ``name:version``."""
        return Model(self._service, self._service.get(reference))

    def models(self) -> pd.DataFrame:
        rows = []
        for m in self._service.list_models():
            metrics = m.json("metrics")
            rows.append(
                {
                    "name": m.name,
                    "version": m.version,
                    "kind": m.kind,
                    "task": metrics.get("task", "classification"),
                    "dataset": m.dataset,
                    "data_provenance": m.data_provenance,
                    "samples": metrics.get("samples"),
                    "edge_over_baseline": metrics.get("edge_over_baseline"),
                    "created_at": m.created_at,
                }
            )
        return pd.DataFrame(rows)


def _no_unknown(options: dict[str, Any]) -> None:
    if options:
        raise TypeError(f"unknown option(s): {', '.join(sorted(options))}")


# ---- strategies and backtests ------------------------------------------------------------------------
class StrategyAPI:
    def __init__(self, lab: QuantLab) -> None:
        self._ctx = lab.context

    def list(self, include_archived: bool = False) -> pd.DataFrame:
        with self._ctx.sessions() as session:
            rows = [
                {"name": s.name, "path": s.path, "entry_file": s.entry_file, "archived": s.archived}
                for s in self._ctx.registry.list(session, include_archived=include_archived)
            ]
        return pd.DataFrame(rows, columns=["name", "path", "entry_file", "archived"])

    def add(self, name: str, path: Path | str) -> Path:
        """Register a strategy folder (the files stay where they are)."""
        with self._ctx.sessions() as session:
            strategy = self._ctx.registry.register(session, name, Path(path))
            session.commit()
            return strategy.directory

    def templates(self) -> builtins.list[str]:
        return sorted(list_templates(bundled_templates_dir()))

    def create(self, name: str, template: str) -> Path:
        """A new strategy in QUANTLAB_HOME/strategies/<name> from a bundled template."""
        available = list_templates(bundled_templates_dir())
        if template not in available:
            raise ValueError(f"unknown template {template!r}; available: {sorted(available)}")
        with self._ctx.sessions() as session:
            strategy = self._ctx.workspace.create_from_template(
                session, name, available[template], self._ctx.settings.layout.strategies_dir
            )
            session.commit()
            return strategy.directory

    def path(self, name: str) -> Path:
        with self._ctx.sessions() as session:
            return self._ctx.registry.get(session, name).directory


class Backtest:
    """A finished backtest run."""

    def __init__(self, lab: QuantLab, run: BacktestRun) -> None:
        self._service = lab.context.read_only_backtests()
        self.id, self.status = run.id, run.status
        self.data_provenance, self.data_version = run.data_provenance, run.data_version
        self.parameters: dict[str, Any] = run.json("parameters") or {}
        self.metrics: dict[str, Any] = run.json("metrics") or {}
        self.statistics: dict[str, Any] = run.json("engine_statistics") or {}
        self.error = run.runtime_error or run.error

    @property
    def ok(self) -> bool:
        return self.status == "succeeded"

    @property
    def equity(self) -> pd.Series:
        points = self._service.results(self.id)["equity"]
        index = pd.DatetimeIndex([pd.Timestamp(t) for t, _ in points], name="ts")
        return pd.Series([float(v) for _, v in points], index=index, name="equity")

    @property
    def orders(self) -> pd.DataFrame:
        frame = pd.DataFrame(self._service.results(self.id)["orders"])
        if "time" in frame:
            frame["time"] = pd.to_datetime(frame["time"], utc=True)
        return frame

    def report(self, path: Path | str, *, benchmark: str | None = None) -> Path:
        """Write the HTML report; never overwrites an existing file."""
        target = Path(path)
        if target.exists():
            raise FileExistsError(f"{target} already exists")
        html, _ = self._service.report_html(self.id, benchmark=benchmark)
        target.write_text(html, encoding="utf-8")
        return target

    def __repr__(self) -> str:
        m = self.metrics
        scores = (
            f"return {m.get('total_return')}, sharpe {m.get('sharpe')}, max drawdown {m.get('max_drawdown')}"
            if self.ok
            else (self.error or "no result")
        )
        return f"<Backtest {self.id} {self.status} on {self.data_provenance} data: {scores}>"


class BacktestAPI:
    def __init__(self, lab: QuantLab) -> None:
        self._lab = lab

    def run(
        self,
        strategy: str,
        *,
        dataset: str | None = None,
        parameters: dict[str, Any] | None = None,
        dataset_version: str | None = None,
        models: dict[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> Backtest:
        """Run a backtest now and wait for it. Without ``dataset`` the engine's sample data is used."""
        run = self._lab.context.backtests().run(
            strategy,
            parameters,
            timeout_s,
            dataset=dataset,
            dataset_version=dataset_version,
            models=models,
        )
        return Backtest(self._lab, run)

    def get(self, run_id: str) -> Backtest:
        return Backtest(self._lab, self._lab.context.read_only_backtests().get(run_id))

    def list(self, strategy: str | None = None, limit: int = 100) -> pd.DataFrame:
        return self._lab.research.backtests(strategy, limit)


# ---- the entry point -------------------------------------------------------------------------------
class QuantLab:
    def __init__(self, context: AppContext, *, plugins: bool = True) -> None:
        self.context = context
        if plugins:
            context.load_plugins()
        self.research = Research(context)
        self.data = DataAPI(self)
        self.ml = MLAPI(self)
        self.strategies = StrategyAPI(self)
        self.backtests = BacktestAPI(self)

    @property
    def home(self) -> Path:
        return self.context.settings.home

    def backtest(self, strategy: str, **options: Any) -> Backtest:
        """Shortcut for ``lab.backtests.run``."""
        return self.backtests.run(strategy, **options)

    def extensions(self) -> pd.DataFrame:
        """Every feature set, label, model kind and data provider that can be used by name."""
        rows = [ext.describe() for registry in REGISTRIES.values() for ext in registry.all()]
        return pd.DataFrame(rows).fillna("")

    def plugins(self) -> pd.DataFrame:
        """Plugin files and packages that were loaded, with the error of any that failed."""
        rows = [
            {"origin": r.origin, "module": r.module, "error": r.error or ""}
            for r in self.context.load_plugins()
        ]
        return pd.DataFrame(rows, columns=["origin", "module", "error"])

    def close(self) -> None:
        self.context.close()

    def __enter__(self) -> QuantLab:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"<QuantLab home={self.home} mode={self.context.settings.trading.mode}>"


def open_lab(home: Path | str | None = None, *, plugins: bool = True) -> QuantLab:
    """Open a QuantLab home (default: QUANTLAB_HOME or the OS default). Run ``quantlab init`` once first."""
    return QuantLab(AppContext.open(home, configure_logging=False), plugins=plugins)
