"""``quantlab ml`` — train, inspect and use models on versioned datasets (ML-001..006)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any

import typer

from quantlab.cli.common import HomeOpt, JsonOpt, context, emit_json, fail
from quantlab.data.schema import Provenance
from quantlab.ml.models import MlModel
from quantlab.ml.service import MLError, MLService, TrainSpec

ml_app = typer.Typer(no_args_is_help=True, help="Machine learning: purged CV, model registry, drift.")


def _service(ctx: Any) -> MLService:
    service: MLService = ctx.ml()
    return service


def _value(text: str) -> Any:
    """A parameter value from the command line: JSON where it parses (numbers, true, [64, 32]), else text."""
    try:
        return json.loads(text)
    except ValueError:
        return text


def _pairs(items: list[str] | None, option: str) -> tuple[tuple[str, Any], ...]:
    out = []
    for item in items or []:
        key, sep, value = item.partition("=")
        if not sep or not key:
            fail(f"{option} expects name=value, got {item!r}")
        out.append((key, _value(value)))
    return tuple(out)


def _score_line(s: dict[str, Any]) -> str:
    if s.get("task", "classification") == "regression":
        ic = "n/a" if s["ic"] is None else f"{s['ic']:.3f}"
        rank = "n/a" if s["rank_ic"] is None else f"{s['rank_ic']:.3f}"
        return (
            f"RMSE {s['rmse']:.5f} vs baseline {s['baseline_rmse']:.5f}, IC {ic}, rank IC {rank}, "
            f"hit rate {s['hit_rate']:.3f}"
        )
    auc = "n/a" if s["roc_auc"] is None else f"{s['roc_auc']:.3f}"
    return (
        f"accuracy {s['accuracy']:.3f} vs baseline {s['baseline_accuracy']:.3f}, AUC {auc}, "
        f"log loss {s['log_loss']:.3f}"
    )


def _row(m: MlModel) -> dict[str, Any]:
    return {
        "id": m.id, "name": m.name, "version": m.version, "kind": m.kind, "dataset": m.dataset,
        "dataset_version": m.dataset_version, "data_provenance": m.data_provenance,
        "created_at": m.created_at.isoformat(), "spec": m.json("spec"), "metrics": m.json("metrics"),
    }  # fmt: skip


def _echo_model(m: MlModel) -> None:
    s = m.json("metrics")
    typer.echo(f"{m.name}:{m.version}  {m.kind}  id {m.id}")
    typer.echo(f"data      {m.dataset} @ {m.dataset_version[:20]} ({m.data_provenance})")
    spec = m.json("spec")
    if spec.get("feature_set", "default") != "default" or spec.get("lookback", 1) != 1:
        typer.echo(f"inputs    feature set {spec.get('feature_set')}, lookback {spec.get('lookback')} bars")
    typer.echo(f"label     {spec['label']} over {spec['horizon']} bars")
    typer.echo(f"scores    {s['scope']}: {_score_line(s)}, {s['samples']} samples")
    if not Provenance(m.data_provenance).is_real:
        typer.secho(
            f"warning   trained on {m.data_provenance} data: not evidence of real skill",
            fg=typer.colors.YELLOW,
        )


@ml_app.command("train")
def train(
    name: str,
    dataset: str,
    home: HomeOpt = None,
    kind: Annotated[
        str, typer.Option(help="Model kind; `quantlab plugin list` shows every one, yours included.")
    ] = "gradient_boosting",
    label: Annotated[str, typer.Option(help="Label; see `quantlab plugin list`.")] = "forward_sign",
    feature_set: Annotated[
        str, typer.Option("--features", help="Feature set; see `quantlab plugin list`.")
    ] = "default",
    lookback: Annotated[
        int, typer.Option(help="Bars per sample. Above 1 the model sees a sequence (LSTM, transformer).")
    ] = 1,
    param: Annotated[
        list[str] | None,
        typer.Option("--param", "-p", help="Model parameter, e.g. -p epochs=30 -p hidden=64"),
    ] = None,
    label_param: Annotated[
        list[str] | None, typer.Option("--label-param", help="Label parameter, e.g. threshold=0.01")
    ] = None,
    horizon: Annotated[int, typer.Option(help="Label horizon in bars.")] = 5,
    version: Annotated[str | None, typer.Option("--dataset-version")] = None,
    symbol: Annotated[list[str] | None, typer.Option("--symbol")] = None,
    splits: Annotated[int, typer.Option(help="Cross-validation folds.")] = 5,
    embargo: Annotated[
        float, typer.Option(help="Embargo after each test fold, fraction of the dates.")
    ] = 0.01,
    seed: int = 7,
    search: Annotated[list[str] | None, typer.Option("--search", help="Grid: max_depth=2,3,5")] = None,
    as_json: JsonOpt = False,
) -> None:
    """Train a model; scores are out-of-fold from purged, embargoed cross-validation.

    Kinds, labels and feature sets are open: add your own in QUANTLAB_HOME/plugins (quantlab plugin new)."""
    grid = []
    for item in search or []:
        key, _, values = item.partition("=")
        try:
            grid.append((key, tuple(float(v) if "." in v else int(v) for v in values.split(","))))
        except ValueError:
            fail(f"expected name=number,number,... got {item!r}")
    spec = TrainSpec(
        name,
        dataset,
        kind,
        label,
        horizon,
        version,
        tuple(symbol) if symbol else None,
        splits,
        embargo,
        seed,
        params=_pairs(param, "--param"),
        search=tuple(grid),
        feature_set=feature_set,
        lookback=lookback,
        label_params=_pairs(label_param, "--label-param"),
    )
    with context(home) as ctx:
        try:
            model = _service(ctx).train(spec)
        except (MLError, ValueError) as exc:
            fail(str(exc))
    if as_json:
        emit_json(_row(model))
    else:
        _echo_model(model)


@ml_app.command("list")
def list_models(home: HomeOpt = None, as_json: JsonOpt = False) -> None:
    """List registered model versions."""
    with context(home) as ctx:
        models = _service(ctx).list_models()
    if as_json:
        emit_json([_row(m) for m in models])
        return
    for m in models:
        s = m.json("metrics")
        if s.get("task", "classification") == "regression":
            scores = f"rmse {s['rmse']:.5f} / base {s['baseline_rmse']:.5f}"
        else:
            scores = f"acc {s['accuracy']:.3f} / base {s['baseline_accuracy']:.3f}"
        typer.echo(f"{m.name}:{m.version:<4} {m.kind:<20} {scores}  [{m.data_provenance}]")


@ml_app.command("show")
def show(reference: str, home: HomeOpt = None, as_json: JsonOpt = False) -> None:
    """Show one model (id, name or name:version)."""
    with context(home) as ctx:
        try:
            model = _service(ctx).get(reference)
        except MLError as exc:
            fail(str(exc))
    if as_json:
        emit_json(_row(model))
    else:
        _echo_model(model)


@ml_app.command("predict")
def predict(
    reference: str,
    dataset: str,
    home: HomeOpt = None,
    version: Annotated[str | None, typer.Option("--dataset-version")] = None,
    last: Annotated[int, typer.Option(help="Rows to show.")] = 5,
) -> None:
    """Latest predicted probabilities on a dataset (research only: nothing is traded)."""
    with context(home) as ctx:
        try:
            out = _service(ctx).predict(reference, dataset, version=version)
        except MLError as exc:
            fail(str(exc))
    typer.echo(out.sort_index(level="ts").tail(last).to_string())


@ml_app.command("drift")
def drift(
    reference: str,
    dataset: str,
    home: HomeOpt = None,
    last: Annotated[int, typer.Option(help="Recent rows compared with the training data.")] = 252,
    as_json: JsonOpt = False,
) -> None:
    """Population stability index of recent features against the training data."""
    with context(home) as ctx:
        try:
            report = _service(ctx).drift(reference, dataset, last=last)
        except (MLError, ValueError) as exc:
            fail(str(exc))
    if as_json:
        emit_json(report)
        return
    typer.echo(f"status {report['status']}")
    for name, score in report["features"].items():
        typer.echo(f"  {name:<16} PSI {score:.3f}")


@ml_app.command("attach")
def attach(reference: str, strategy_dir: Path, home: HomeOpt = None) -> None:
    """Copy a verified model into a strategy folder (changes the strategy's version)."""
    with context(home) as ctx:
        try:
            target = _service(ctx).attach(reference, strategy_dir)
        except MLError as exc:
            fail(str(exc))
    typer.echo(f"attached to {target}")
    typer.echo("note: the strategy's files changed, so earlier lifecycle approvals no longer apply to it.")
