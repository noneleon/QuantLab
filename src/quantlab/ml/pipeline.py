"""From bars to a training table, for any registered feature set and label (ML-007).

Also the rules that keep user code honest and a model reproducible:

* ``check_no_lookahead`` recomputes the features on a shortened history; a row that changes used the future.
* ``feature_code`` is the text stored next to a model as ``features.py``. ``same_features`` then proves
  the stored copy gives the training features, so a strategy computes what the model was trained on.
* ``pickled_modules`` lists the modules a fitted model needs when it is loaded again.
"""

from __future__ import annotations

import ast
import importlib.util
import inspect
import io
import pickle
import sys
import textwrap
import types
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from quantlab.core.plugins import PLUGIN_PACKAGE, Extension, registration_suspended

FeatureFn = Callable[[pd.DataFrame], pd.DataFrame]
INTERACTIVE_HEADER = "import numpy as np\nimport pandas as pd\n\n\n"
_LOOKAHEAD_MIN_BARS = 40


class PipelineError(ValueError):
    pass


# ---- features --------------------------------------------------------------------------------------
def symbol_features(fn: FeatureFn, bars: pd.DataFrame, name: str) -> pd.DataFrame:
    """One symbol: ``bars`` indexed by ts, oldest first. Returns float columns on the same index."""
    out = fn(bars)
    if not isinstance(out, pd.DataFrame):
        raise PipelineError(f"feature set {name!r} must return a DataFrame, got {type(out).__name__}")
    if len(out) != len(bars):
        raise PipelineError(
            f"feature set {name!r} returned {len(out)} rows for {len(bars)} bars; return one row per bar "
            "(leave rows without enough history as NaN)"
        )
    columns = [str(c) for c in out.columns]
    if not columns or len(set(columns)) != len(columns):
        raise PipelineError(f"feature set {name!r} must return at least one column, with unique names")
    try:
        values = out.to_numpy(dtype=float)
    except (TypeError, ValueError) as exc:
        raise PipelineError(f"feature set {name!r} returned values that are not numbers: {exc}") from exc
    values = np.where(np.isfinite(values), values, np.nan)
    return pd.DataFrame(values, index=bars.index, columns=columns)


def per_symbol(bars: pd.DataFrame) -> Iterator[tuple[str, pd.DataFrame]]:
    for symbol, group in bars.sort_values("ts").groupby("symbol", sort=True):
        yield str(symbol), group.set_index("ts")


def window(frame: pd.DataFrame, lookback: int) -> pd.DataFrame:
    """``lookback`` consecutive rows side by side, oldest first: columns ``name@-k`` ... ``name@0``."""
    if lookback < 1:
        raise PipelineError("lookback must be positive")
    if lookback == 1:
        return frame
    parts = [frame.shift(k).add_suffix(f"@-{k}" if k else "@0") for k in range(lookback - 1, -1, -1)]
    return pd.concat(parts, axis=1)


def build_features(bars: pd.DataFrame, fn: FeatureFn, name: str, lookback: int = 1) -> pd.DataFrame:
    """Complete rows only, indexed by (symbol, ts)."""
    parts = []
    for symbol, group in per_symbol(bars):
        frame = window(symbol_features(fn, group, name), lookback)
        frame.index = pd.MultiIndex.from_product([[symbol], frame.index], names=["symbol", "ts"])
        parts.append(frame)
    if not parts:
        raise PipelineError("no bars")
    return pd.concat(parts).dropna()


def measured_min_bars(fn: FeatureFn, bars: pd.DataFrame, name: str) -> int:
    """Bars needed before the first complete row, measured on the symbol with the longest history."""
    longest = max((group for _, group in per_symbol(bars)), key=len)
    complete = symbol_features(fn, longest, name).notna().all(axis=1).to_numpy()
    if not complete.any():
        raise PipelineError(f"feature set {name!r} has no complete row on {len(longest)} bars")
    return int(np.argmax(complete)) + 1


def check_no_lookahead(fn: FeatureFn, bars: pd.DataFrame, name: str) -> None:
    """Features of the first 70 % of a history must not change when the rest is taken away."""
    for symbol, group in per_symbol(bars):
        if len(group) < _LOOKAHEAD_MIN_BARS:
            continue
        cut = int(len(group) * 0.7)
        full = symbol_features(fn, group, name).iloc[:cut]
        short = symbol_features(fn, group.iloc[:cut], name)
        if list(full.columns) != list(short.columns):
            raise PipelineError(f"feature set {name!r} returns different columns for different histories")
        same = np.isclose(full.to_numpy(), short.to_numpy(), rtol=1e-9, atol=1e-12, equal_nan=True)
        if not same.all():
            row, column = np.argwhere(~same)[0]
            raise PipelineError(
                f"feature set {name!r} looks ahead: {full.columns[column]!r} at {full.index[row]} ({symbol}) "
                "changes when later bars are removed. Use only bars up to each row (no whole-series "
                "means, no negative shifts)."
            )
        return


# ---- labels ----------------------------------------------------------------------------------------
def build_labels(
    bars: pd.DataFrame, ext: Extension[Callable[..., Any]], horizon: int, params: Mapping[str, Any]
) -> pd.DataFrame:
    """``y`` and ``t_end`` (when y is known) indexed by (symbol, ts)."""
    if horizon < 1:
        raise PipelineError("horizon must be positive")
    name = ext.name
    try:
        if not ext.meta.get("per_symbol", True):
            out = ext.obj(bars, horizon, **params)
        else:
            parts = []
            for symbol, group in per_symbol(bars):
                frame = _symbol_labels(ext.obj(group, horizon, **params), group, horizon, name)
                frame.index = pd.MultiIndex.from_product([[symbol], frame.index], names=["symbol", "ts"])
                parts.append(frame)
            out = pd.concat(parts) if parts else pd.DataFrame(columns=["y", "t_end"])
    except TypeError as exc:
        raise PipelineError(f"invalid parameters for label {name!r}: {exc}") from exc
    if not isinstance(out, pd.DataFrame) or not {"y", "t_end"} <= set(out.columns):
        raise PipelineError(f"label {name!r} must give the columns y and t_end")
    out = out[["y", "t_end"]].dropna()
    starts = out.index.get_level_values("ts")
    if (pd.to_datetime(out["t_end"], utc=True).to_numpy() < starts.to_numpy()).any():
        raise PipelineError(f"label {name!r}: t_end is before the bar it labels")
    values = out["y"].to_numpy(dtype=float)
    if ext.meta.get("task", "classification") == "classification":
        if not np.isin(values, (0.0, 1.0)).all():
            raise PipelineError(f"label {name!r} is a classification label: y must be 0 or 1")
        out = out.assign(y=values.astype(int))
    elif not np.isfinite(values).all():
        raise PipelineError(f"label {name!r}: y must be finite")
    else:
        out = out.assign(y=values)
    return out


def _symbol_labels(result: Any, bars: pd.DataFrame, horizon: int, name: str) -> pd.DataFrame:
    if isinstance(result, pd.Series):
        if len(result) != len(bars):
            raise PipelineError(f"label {name!r} must return one value per bar (NaN where unknown)")
        known_at = pd.Series(bars.index, index=bars.index).shift(-horizon)
        return pd.DataFrame(
            {"y": result.to_numpy(dtype=float), "t_end": known_at.to_numpy()}, index=bars.index
        )
    if isinstance(result, pd.DataFrame) and {"y", "t_end"} <= set(result.columns):
        return result[["y", "t_end"]]
    raise PipelineError(f"label {name!r} must return a Series of y, or a DataFrame with y and t_end")


# ---- stored feature code -----------------------------------------------------------------------------
def feature_code(ext: Extension[Callable[..., Any]]) -> tuple[bytes, str]:
    """(text of ``features.py``, name of the function in it) for a feature set."""
    fn = ext.obj
    function = getattr(fn, "__name__", "")
    if not function.isidentifier():
        raise PipelineError(f"feature set {ext.name!r} must be a named function")
    if ext.interactive:
        try:
            tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
        except (OSError, TypeError, SyntaxError) as exc:
            raise PipelineError(
                f"the source of feature set {ext.name!r} cannot be read ({exc}); put it in a plugin file"
            ) from exc
        definition = tree.body[0]
        if not isinstance(definition, ast.FunctionDef):
            raise PipelineError(f"feature set {ext.name!r} must be a plain function (def)")
        definition.decorator_list = []
        return (INTERACTIVE_HEADER + ast.unparse(tree) + "\n").encode("utf-8"), function
    if ext.source is not None and (ext.builtin or ext.from_plugin_file):
        return ext.source.read_bytes(), function
    qualified = getattr(fn, "__qualname__", function)
    if "<" in qualified or not ext.module:
        raise PipelineError(f"feature set {ext.name!r} must be a module-level function")
    # An installed package: the model needs that package wherever it is used.
    return f"from {ext.module} import {qualified} as {function}\n".encode(), function


def load_module(path: Path, name: str, *, bind: bool = False) -> types.ModuleType:
    """Run a stored code file as a module of its own; its decorators do not touch the registries.

    ``bind``: also make it ``sys.modules[name]`` (the caller restores the previous module)."""
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise PipelineError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    if bind:
        sys.modules[name] = module
    with registration_suspended():
        spec.loader.exec_module(module)
    return module


def load_feature_function(path: Path, function: str) -> FeatureFn:
    fn = getattr(load_module(path, f"quantlab_model_features_{path.parent.name}"), function, None)
    if not callable(fn):
        raise PipelineError(f"{path} has no function {function!r}")
    result: FeatureFn = fn
    return result


def same_features(stored: FeatureFn, live: FeatureFn, bars: pd.DataFrame, name: str) -> str | None:
    """None when the stored copy reproduces the live function; else what went wrong."""
    _, sample = next(per_symbol(bars))
    try:
        a = symbol_features(stored, sample, name)
    except Exception as exc:  # user code run from a copy: any failure means "not self-contained"
        return f"{type(exc).__name__}: {exc}"
    b = symbol_features(live, sample, name)
    if list(a.columns) != list(b.columns) or not np.allclose(
        a.to_numpy(), b.to_numpy(), rtol=1e-9, atol=1e-12, equal_nan=True
    ):
        return "the stored copy gives different values"
    return None


# ---- stored model code -------------------------------------------------------------------------------
class _ModuleCollector(pickle.Pickler):
    def __init__(self) -> None:
        super().__init__(io.BytesIO(), protocol=4)
        self.modules: set[str] = set()

    def reducer_override(self, obj: Any) -> Any:
        if isinstance(obj, type | types.FunctionType | types.BuiltinFunctionType):
            self.modules.add(getattr(obj, "__module__", None) or "")
        return NotImplemented


def pickled_modules(estimator: Any) -> set[str]:
    """Modules whose classes or functions the pickle of ``estimator`` refers to."""
    collector = _ModuleCollector()
    collector.dump(estimator)
    return collector.modules - {""}


@contextmanager
def stored_modules(folder: Path, code: Mapping[str, str]) -> Iterator[None]:
    """While loading a model, its modules are the copies stored with it, not today's plugin files."""
    saved: dict[str, types.ModuleType | None] = {}
    try:
        if code and PLUGIN_PACKAGE not in sys.modules:
            saved[PLUGIN_PACKAGE] = None
            package = types.ModuleType(PLUGIN_PACKAGE)
            package.__path__ = []
            sys.modules[PLUGIN_PACKAGE] = package
        # QuantLab's own shipped modules first: plugin files may import them.
        for module, file in sorted(code.items(), key=lambda item: item[0].startswith(PLUGIN_PACKAGE)):
            saved[module] = sys.modules.get(module)
            load_module(folder / file, module, bind=True)
        yield
    finally:
        for module, previous in saved.items():
            if previous is None:
                sys.modules.pop(module, None)
            else:
                sys.modules[module] = previous
