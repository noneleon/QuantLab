"""``quantlab ml`` — train, inspect and use models on versioned datasets (ML-001..006)."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any

import typer

from quantlab.cli.common import HomeOpt, JsonOpt, context, emit_json, fail
from quantlab.data.schema import Provenance
from quantlab.ml.models import MlModel
from quantlab.ml.service import KINDS, LABELS, MLError, MLService, TrainSpec

ml_app = typer.Typer(no_args_is_help=True, help="Machine learning: purged CV, model registry, drift.")


def _service(ctx: Any) -> MLService:
    return MLService(ctx.sessions, ctx.data, ctx.settings.layout.models_dir)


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
    auc = "n/a" if s["roc_auc"] is None else f"{s['roc_auc']:.3f}"
    typer.echo(
        f"scores    {s['scope']}: accuracy {s['accuracy']:.3f} vs baseline {s['baseline_accuracy']:.3f}, "
        f"AUC {auc}, log loss {s['log_loss']:.3f}, {s['samples']} samples"
    )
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
    kind: Annotated[str, typer.Option(help=f"One of: {', '.join(KINDS)}.")] = "gradient_boosting",
    label: Annotated[str, typer.Option(help=f"One of: {', '.join(LABELS)}.")] = "forward_sign",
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
    """Train a model; scores are out-of-fold from purged, embargoed cross-validation."""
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
        search=tuple(grid),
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
        typer.echo(
            f"{m.name}:{m.version:<4} {m.kind:<20} acc {s['accuracy']:.3f} / "
            f"base {s['baseline_accuracy']:.3f}  [{m.data_provenance}]"
        )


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
