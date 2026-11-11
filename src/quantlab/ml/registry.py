"""ML extension points (ML-007): feature sets, labels and model kinds, by name.

    import quantlab as ql

    @ql.feature_set("my-factors")
    def my_factors(bars):                      # one symbol, oldest first; columns open..volume
        close = bars["close"]
        return pd.DataFrame({"mom_10": close.pct_change(10), "vol_20": close.pct_change().rolling(20).std()})

    @ql.label("big-move", task="classification")
    def big_move(bars, horizon):               # one symbol; NaN where the label is not known
        ahead = bars["close"].shift(-horizon) / bars["close"] - 1
        return (ahead > 0.02).astype(float).where(ahead.notna())

    @ql.model("my-net", tasks=("classification", "regression"))
    def my_net(ctx, hidden=32, **fit):         # ctx: ModelContext
        from quantlab.ml.deep import TorchEstimator
        return TorchEstimator(MyNet(ctx.n_features, hidden), task=ctx.task, seed=ctx.seed,
                              lookback=ctx.lookback, **fit)

Contracts:

* a feature function sees one symbol's bars and returns one row per bar, using bars up to that row only
  (training checks this and refuses a function that looks ahead);
* a label function returns ``y`` per bar (a Series), or a frame with ``y`` and ``t_end`` (when ``y`` is
  known);
* a model factory returns an object with ``fit(X, y)`` and ``predict_proba(X)`` (classification) or
  ``predict(X)`` (regression). ``X`` has ``lookback * n_features`` columns, oldest bar first.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from quantlab.core.plugins import Registry

TASKS = ("classification", "regression")
F = TypeVar("F", bound=Callable[..., Any])


@dataclass(frozen=True)
class ModelContext:
    """What a model factory is told about the training problem."""

    task: str
    seed: int
    n_features: int  # per bar
    lookback: int  # bars per sample; the input has lookback * n_features columns
    feature_names: tuple[str, ...]


feature_sets: Registry[Callable[..., Any]] = Registry("feature set")
labels: Registry[Callable[..., Any]] = Registry("label")
models: Registry[Callable[..., Any]] = Registry("model kind")


def feature_set(name: str, *, min_bars: int | None = None, version: int = 1) -> Callable[[F], F]:
    """Register a feature function. ``min_bars``: history needed for the first complete row (measured
    from the training data when omitted)."""
    if min_bars is not None and min_bars < 1:
        raise ValueError("min_bars must be positive")

    def decorate(fn: F) -> F:
        feature_sets.register(name, fn, min_bars=min_bars, version=version)
        return fn

    return decorate


def label(name: str, *, task: str = "classification", per_symbol: bool = True) -> Callable[[F], F]:
    """Register a label function ``fn(bars, horizon, **params)``.

    ``per_symbol=False``: the function gets the whole bar frame and returns a frame indexed by
    (symbol, ts)."""
    _check_tasks((task,))

    def decorate(fn: F) -> F:
        labels.register(name, fn, task=task, per_symbol=per_symbol)
        return fn

    return decorate


def model(name: str, *, tasks: tuple[str, ...] = ("classification",)) -> Callable[[F], F]:
    """Register a model factory ``fn(ctx, **params)`` returning an unfitted estimator."""
    _check_tasks(tasks)

    def decorate(fn: F) -> F:
        models.register(name, fn, tasks=tuple(tasks))
        return fn

    return decorate


def _check_tasks(tasks: tuple[str, ...]) -> None:
    unknown = [t for t in tasks if t not in TASKS]
    if unknown or not tasks:
        raise ValueError(f"task must be one of {', '.join(TASKS)}; got {tasks!r}")
