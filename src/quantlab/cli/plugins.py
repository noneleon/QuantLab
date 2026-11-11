"""``quantlab plugin`` — list extension points and start a plugin file from a working example (EXT-001)."""

from __future__ import annotations

import re
from typing import Annotated, Any

import typer

from quantlab.cli.common import HomeOpt, JsonOpt, context, emit_json, fail
from quantlab.core.plugins import REGISTRIES
from quantlab.data import factory as _factory  # noqa: F401 - registers the built-in data providers
from quantlab.ml import service as _ml  # noqa: F401 - registers the built-in ML kinds

plugin_app = typer.Typer(
    no_args_is_help=True, help="Your own feature sets, labels, models and data providers."
)

_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,39}$")

FEATURES = '''"""Feature set "{name}". Use it with: quantlab ml train <model> <dataset> --features {name}"""

import pandas as pd

import quantlab as ql


@ql.feature_set("{name}")
def {ident}(bars: pd.DataFrame) -> pd.DataFrame:
    """One symbol's bars, oldest first (open, high, low, close, volume). Return one row per bar.

    Use only bars up to each row (rolling windows, positive shifts): training refuses a function that
    looks ahead. Leave rows without enough history as NaN. Keep this file self-contained (numpy and
    pandas only): a copy of it is stored with every model trained on it.
    """
    close = bars["close"].astype(float)
    volume = bars["volume"].astype(float)
    ret = close.pct_change(fill_method=None)
    spread = bars["high"].astype(float) - bars["low"].astype(float)
    return pd.DataFrame(
        {{
            "mom_10": close.pct_change(10, fill_method=None),
            "mom_60": close.pct_change(60, fill_method=None),
            "vol_20": ret.rolling(20).std(),
            "range_10": spread.rolling(10).mean() / close,
            "volume_ratio_20": volume / volume.rolling(20).mean() - 1,
        }},
        index=bars.index,
    )
'''

LABEL = '''"""Label "{name}". Use it with: quantlab ml train <model> <dataset> --label {name}"""

import pandas as pd

import quantlab as ql


@ql.label("{name}", task="classification")
def {ident}(bars: pd.DataFrame, horizon: int, threshold: float = 0.02) -> pd.Series:
    """y = 1 when the close is more than ``threshold`` higher ``horizon`` bars later; NaN where unknown.

    ``bars`` is one symbol, oldest first. For a regression label use task="regression" and return numbers.
    Extra arguments come from --label-param threshold=0.03.
    """
    close = bars["close"].astype(float)
    ahead = close.shift(-horizon) / close - 1
    return (ahead > threshold).astype(float).where(ahead.notna())
'''

MODEL = '''"""Model kind "{name}". Use it with: quantlab ml train <model> <dataset> --kind {name}"""

import quantlab as ql


@ql.model("{name}", tasks=("classification", "regression"))
def {ident}(ctx: ql.ModelContext, **params):
    """Return an unfitted estimator: fit(X, y) plus predict_proba(X) (classification) or predict(X).

    ``ctx`` has task, seed, n_features, lookback and feature_names. ``params`` come from -p name=value.
    """
    from sklearn.ensemble import ExtraTreesClassifier, ExtraTreesRegressor

    defaults = {{"n_estimators": 200, "min_samples_leaf": 20, "n_jobs": 1}}
    cls = ExtraTreesClassifier if ctx.task == "classification" else ExtraTreesRegressor
    return cls(random_state=ctx.seed, **{{**defaults, **params}})
'''

TORCH = '''"""Deep-learning model kind "{name}" (PyTorch; needs: uv sync --extra dl).

Use it with: quantlab ml train <model> <dataset> --kind {name} --lookback 20 -p epochs=30
"""

from torch import nn

import quantlab as ql
from quantlab.ml.deep import TorchEstimator


class {cls}(nn.Module):  # at module level, so a trained model can be saved and loaded again
    """1-D convolutions over the bars of a sample, then a linear read-out."""

    def __init__(self, n_features: int, channels: int = 16, kernel: int = 3):
        super().__init__()
        self.conv = nn.Sequential(
            nn.Conv1d(n_features, channels, kernel, padding=kernel // 2),
            nn.ReLU(),
            nn.Conv1d(channels, channels, kernel, padding=kernel // 2),
            nn.ReLU(),
        )
        self.head = nn.Linear(channels, 1)

    def forward(self, x):  # x: (batch, lookback, n_features), oldest bar first
        hidden = self.conv(x.transpose(1, 2))  # Conv1d wants (batch, features, time)
        return self.head(hidden.mean(dim=2))  # one number per sample: a logit, or the scaled target


@ql.model("{name}", tasks=("classification", "regression"))
def {ident}(ctx: ql.ModelContext, channels: int = 16, kernel: int = 3, **fit):
    """``fit`` goes to TorchEstimator: epochs, lr, batch_size, patience, weight_decay, device, ..."""
    network = {cls}(ctx.n_features, channels, kernel)
    return TorchEstimator(
        network, task=ctx.task, lookback=ctx.lookback, sequence=True, seed=ctx.seed, **fit
    )
'''

PROVIDER = '''"""Data provider "{name}".

Use it with: quantlab data fetch <dataset> -s SPY --provider {name}
"""

from pathlib import Path

import pandas as pd

import quantlab as ql
from quantlab.data.providers.base import BarRequest, LicenseInfo, RawBars
from quantlab.data.providers.csv_file import CsvFileProvider


class {cls}:
    """Example: one CSV per symbol in a folder. Replace the body of fetch_bars with your vendor's client."""

    name = "{name}"
    license = LicenseInfo("describe the vendor's terms here", redistribution_allowed=False)

    def __init__(self, folder: Path, calendar: str):
        self.folder = folder
        self.calendar = calendar

    def fetch_bars(self, request: BarRequest) -> RawBars:
        """Return the canonical frame: symbol, ts (bar END, UTC), open, high, low, close, volume."""
        frames = []
        for symbol in request.symbols:
            file = CsvFileProvider(self.folder / f"{{symbol}}.csv", calendar=self.calendar, symbol=symbol)
            frames.append(file.fetch_bars(request).frame)
        return RawBars(pd.concat(frames, ignore_index=True), source=f"{{self.name}}:{{self.folder.name}}")


@ql.data_provider("{name}")
def {ident}(ctx):
    """``ctx`` has settings, calendar and secret(ref). Store keys with: quantlab secret set {name}/api-key"""
    return {cls}(ctx.settings.home / "inbox", ctx.calendar)
'''

TEMPLATES = {"features": FEATURES, "label": LABEL, "model": MODEL, "torch": TORCH, "provider": PROVIDER}


def render(kind: str, name: str) -> tuple[str, str]:
    """(file name, text) of a new plugin of ``kind`` registered under ``name``."""
    if kind not in TEMPLATES:
        raise ValueError(f"unknown plugin kind {kind!r} (one of: {', '.join(TEMPLATES)})")
    if not _NAME.match(name):
        raise ValueError(f"invalid name {name!r}: lowercase letters, digits, '.', '_' or '-'")
    ident = re.sub(r"[^a-z0-9]", "_", name)
    if ident[0].isdigit():
        ident = f"p_{ident}"
    cls = "".join(part.capitalize() for part in ident.split("_") if part)
    return f"{ident}.py", TEMPLATES[kind].format(name=name, ident=ident, cls=cls)


@plugin_app.command("list")
def plugin_list(home: HomeOpt = None, as_json: JsonOpt = False) -> None:
    """Everything usable by name (built in and yours), and any plugin that failed to load."""
    with context(home) as ctx:
        loads = ctx.load_plugins()
        folder = ctx.settings.layout.plugins_dir
    rows: list[dict[str, Any]] = [e.describe() for r in REGISTRIES.values() for e in r.all()]
    failed = [r for r in loads if r.error]
    if as_json:
        emit_json(
            {
                "folder": str(folder),
                "extensions": rows,
                "plugins": [{"origin": r.origin, "module": r.module, "error": r.error} for r in loads],
            }
        )
    else:
        typer.echo(f"plugin folder: {folder}")
        for kind in REGISTRIES:
            typer.echo(f"{kind}:")
            for row in (r for r in rows if r["kind"] == kind):
                extra = ", ".join(
                    f"{k}={v}"
                    for k, v in row.items()
                    if k not in ("kind", "name", "origin") and v is not None
                )
                typer.echo(f"  {row['name']:<20} {row['origin']:<34} {extra}")
        for r in failed:
            typer.secho(f"failed: {r.origin}\n  {r.error}", fg=typer.colors.RED, err=True)
    if failed:
        raise typer.Exit(1)


@plugin_app.command("new")
def plugin_new(
    name: str,
    kind: Annotated[str, typer.Option(help=f"What to start from: {', '.join(TEMPLATES)}.")] = "features",
    home: HomeOpt = None,
) -> None:
    """Write a working example plugin registered as NAME into the plugin folder (never overwrites)."""
    try:
        file, text = render(kind, name)
    except ValueError as exc:
        fail(str(exc))
    with context(home) as ctx:
        target = ctx.settings.layout.plugins_dir / file
        if target.exists():
            fail(f"{target} already exists")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    typer.echo(f"wrote {target}")
    typer.echo("edit it, then check it with: quantlab plugin list")
