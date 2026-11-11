"""EXT-001 / ML-007: user feature sets, labels and model kinds; look-ahead refusal; stored code; deep
learning. Synthetic data only."""

import json
import pickle
import sys
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from quantlab.cli.plugins import TEMPLATES, render
from quantlab.core import plugins
from quantlab.core.plugins import PluginError, Registry, load_plugins, registration_suspended
from quantlab.ml import pipeline, registry
from quantlab.ml.service import MLError, TrainSpec, build_estimator
from tests.unit.ml.test_ml import LIBRARY, STUB, _bars, svc  # noqa: F401 - svc is a fixture

SPEC = TrainSpec("m1", "syn", kind="logistic", horizon=5, n_splits=3)

FEATURES_PLUGIN = """
import pandas as pd
import quantlab as ql

@ql.feature_set("mine")
def mine(bars):
    close = bars["close"].astype(float)
    return pd.DataFrame({"mom_5": close.pct_change(5), "vol_10": close.pct_change().rolling(10).std()})
"""

MODEL_PLUGIN = '''
import numpy as np
import quantlab as ql

class Momentum:
    """Probability from a logistic curve on the first input; ``fit`` only learns a scale."""

    def __init__(self, sharpness=1.0):
        self.sharpness = sharpness

    def fit(self, X, y):
        self.scale_ = float(np.std(X[:, 0])) or 1.0
        return self

    def predict_proba(self, X):
        up = 1 / (1 + np.exp(-self.sharpness * X[:, 0] / self.scale_))
        return np.column_stack([1 - up, up])

@ql.model("momentum")
def momentum(ctx, sharpness=1.0):
    return Momentum(sharpness)
'''


def _plugin(folder, name, text):
    folder.mkdir(exist_ok=True)
    (folder / f"{name}.py").write_text(text, encoding="utf-8")
    loads = load_plugins(folder, entry_points=False)
    assert [r.error for r in loads if r.error] == []
    return folder


def _lean_model(target, monkeypatch):
    monkeypatch.syspath_prepend(str(LIBRARY))
    monkeypatch.syspath_prepend(str(STUB))
    for name in [n for n in sys.modules if n.startswith("quantlab_lean")]:
        monkeypatch.delitem(sys.modules, name)
    from quantlab_lean.ml import load_ml_model

    return load_ml_model(str(target))


def _history():
    return _bars(420).set_index("ts")[["open", "high", "low", "close", "volume"]]


# ---- registries and plugin loading -----------------------------------------------------------------
def test_a_name_can_be_registered_again_but_a_builtin_cannot():
    reg = Registry("thing")
    reg.register("mine", 1)
    reg.register("mine", 2)
    assert reg.get("mine").obj == 2
    reg.register("core", 3, builtin=True)
    with pytest.raises(PluginError, match="built in"):
        reg.register("core", 4)
    with pytest.raises(PluginError, match="invalid thing name"):
        reg.register("Not Valid", 5)
    with pytest.raises(PluginError, match=r"unknown thing 'nope' \(available: core, mine\)"):
        reg.get("nope")


def test_builtin_ml_kinds_cannot_be_replaced_by_a_plugin():
    with pytest.raises(PluginError, match="built in"):
        registry.model("logistic")(lambda ctx: None)
    with pytest.raises(ValueError, match="task must be one of"):
        registry.label("x", task="ranking")


def test_plugin_folder_loads_good_files_and_reports_bad_ones(tmp_path):
    folder = tmp_path / "plugins"
    folder.mkdir()
    (folder / "good.py").write_text(FEATURES_PLUGIN, encoding="utf-8")
    (folder / "broken.py").write_text("raise RuntimeError('boom')\n", encoding="utf-8")
    (folder / "bad-name.py").write_text("x = 1\n", encoding="utf-8")
    (folder / "_private.py").write_text("raise RuntimeError('never imported')\n", encoding="utf-8")
    loads = {Path(r.origin).name: r for r in load_plugins(folder, entry_points=False)}
    assert set(loads) == {"good.py", "broken.py", "bad-name.py"}
    assert loads["good.py"].error is None and loads["good.py"].module == "quantlab_plugins.good"
    assert "RuntimeError: boom" in loads["broken.py"].error
    assert "identifier" in loads["bad-name.py"].error
    ext = registry.feature_sets.get("mine")
    assert ext.from_plugin_file and not ext.builtin and ext.source == folder / "good.py"
    with pytest.raises(PluginError, match=r"broken\.py failed to load: RuntimeError: boom"):
        registry.feature_sets.get("missing")

    (folder / "good.py").write_text("raise RuntimeError('not imported twice')\n", encoding="utf-8")
    assert len(load_plugins(folder, entry_points=False)) == 3


def test_an_installed_package_plugin_is_loaded_and_its_features_are_imported_by_the_model(
    svc, tmp_path, monkeypatch
):
    """Entry point group ``quantlab.plugins``: the package stays where it is installed, so the model's
    feature file imports it instead of copying one file out of it."""
    import importlib.metadata

    package = tmp_path / "site" / "extpkg"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "helpers.py").write_text("WINDOW = 7\n", encoding="utf-8")
    (package / "factors.py").write_text(
        "import pandas as pd\nimport quantlab as ql\nfrom .helpers import WINDOW\n\n"
        "@ql.feature_set('packaged')\n"
        "def packaged(bars):\n"
        "    return pd.DataFrame({'mom': bars['close'].astype(float).pct_change(WINDOW)})\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path / "site"))
    points = [
        importlib.metadata.EntryPoint("ext", "extpkg.factors", "quantlab.plugins"),
        importlib.metadata.EntryPoint("gone", "not_installed_pkg.mod", "quantlab.plugins"),
    ]
    real = importlib.metadata.entry_points
    monkeypatch.setattr(
        importlib.metadata,
        "entry_points",
        lambda **kw: points if kw.get("group") == "quantlab.plugins" else real(**kw),
    )
    loads = {r.origin: r for r in load_plugins()}
    assert loads["entry point ext"].error is None
    assert "ModuleNotFoundError" in loads["entry point gone"].error
    ext = registry.feature_sets.get("packaged")
    assert ext.module == "extpkg.factors" and not ext.from_plugin_file and not ext.interactive

    model = svc.train(replace(SPEC, feature_set="packaged"))
    stored = (svc._dir / model.id / "features.py").read_text(encoding="utf-8")
    assert stored == "from extpkg.factors import packaged as packaged\n"
    assert svc.metadata(model)["min_bars"] == 8
    assert len(svc.predict("m1", "syn")) > 300
    for name in [m for m in sys.modules if m.startswith("extpkg")]:
        monkeypatch.delitem(sys.modules, name)


def test_suspended_registration_leaves_the_registries_alone():
    with registration_suspended():
        registry.feature_set("ghost")(lambda bars: bars)
    assert "ghost" not in registry.feature_sets


def test_reset_keeps_builtins_only():
    registry.feature_set("temporary")(lambda bars: bars)
    plugins.reset_for_tests()
    assert registry.feature_sets.names() == ["default"]
    assert {"logistic", "torch_lstm", "ridge"} <= set(registry.models.names())


# ---- custom feature sets ---------------------------------------------------------------------------
def test_a_plugin_feature_set_trains_and_its_file_is_stored_with_the_model(svc, tmp_path, monkeypatch):
    folder = _plugin(tmp_path / "plugins", "mine", FEATURES_PLUGIN)
    model = svc.train(replace(SPEC, feature_set="mine"))
    metadata = svc.metadata(model)
    assert metadata["feature_names"] == ["mom_5", "vol_10"]
    assert metadata["feature_set"] == {"name": "mine", "version": 1, "origin": "quantlab_plugins.mine"}
    assert metadata["feature_function"] == "mine"
    assert metadata["min_bars"] == 11  # measured: ten returns for the deviation
    stored = svc._dir / model.id / "features.py"
    assert stored.read_bytes() == (folder / "mine.py").read_bytes()
    assert model.json("spec")["feature_set"] == "mine"

    # The plugin is edited afterwards: predictions still use the stored copy.
    expected = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts")
    (folder / "mine.py").write_text("raise RuntimeError('edited')\n", encoding="utf-8")
    plugins.reset_for_tests()
    again = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts")
    pd.testing.assert_series_equal(expected, again)
    assert "mine" not in registry.feature_sets  # loading the stored copy registers nothing

    strategy = tmp_path / "strategy"
    strategy.mkdir()
    lean = _lean_model(svc.attach("m1", strategy), monkeypatch)
    assert lean.predict_latest(_history()) == pytest.approx(expected.iloc[-1], abs=1e-9)
    assert lean.predict_latest(_history().head(10)) is None


def test_a_feature_that_looks_ahead_is_refused(svc):
    @registry.feature_set("peek")
    def peek(bars):
        close = bars["close"].astype(float)
        return pd.DataFrame({"tomorrow": close.shift(-1) / close - 1})

    @registry.feature_set("whole-series")
    def whole_series(bars):
        close = bars["close"].astype(float)
        return pd.DataFrame({"z": (close - close.mean()) / close.std()})

    for name in ("peek", "whole-series"):
        with pytest.raises(MLError, match=f"feature set '{name}' looks ahead"):
            svc.train(replace(SPEC, feature_set=name))
    assert svc.list_models() == [] and not list(svc._dir.glob("*"))


@pytest.mark.parametrize(
    ("body", "match"),
    [
        (lambda bars: bars["close"], "must return a DataFrame"),
        (lambda bars: pd.DataFrame({"a": bars["close"]}).iloc[5:], "one row per bar"),
        (lambda bars: pd.DataFrame({"a": ["x"] * len(bars)}), "not numbers"),
        (lambda bars: pd.DataFrame(index=bars.index), "at least one column"),
        (lambda bars: pd.DataFrame({"y": bars["close"].pct_change()}), "may not name a column 'y'"),
    ],
)
def test_broken_feature_functions_are_explained(svc, body, match):
    registry.feature_sets.register("broken", body)
    with pytest.raises(MLError, match=match):
        svc.train(replace(SPEC, feature_set="broken"))


def test_infinite_feature_values_count_as_missing():
    frame = pipeline.symbol_features(
        lambda bars: pd.DataFrame({"a": [1.0, np.inf, 3.0]}), pd.DataFrame({"close": [1, 2, 3]}), "x"
    )
    assert frame["a"].isna().tolist() == [False, True, False]


def test_window_puts_the_oldest_bar_first():
    frame = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "b": [10.0, 20.0, 30.0, 40.0]})
    out = pipeline.window(frame, 3)
    assert list(out.columns) == ["a@-2", "b@-2", "a@-1", "b@-1", "a@0", "b@0"]
    assert out.iloc[3].tolist() == [2.0, 20.0, 3.0, 30.0, 4.0, 40.0]
    assert out.iloc[1].isna().any()
    assert pipeline.window(frame, 1) is frame


def test_lookback_reaches_the_model_and_the_strategy_side_loader(svc, tmp_path, monkeypatch):
    model = svc.train(replace(SPEC, lookback=3))
    metadata = svc.metadata(model)
    assert metadata["lookback"] == 3 and metadata["min_bars"] == 66 and len(metadata["feature_names"]) == 9
    table = svc.table(replace(SPEC, lookback=3))
    assert len(table.inputs) == 27 and table.x.shape[1] == 27 and table.context(7).n_features == 9
    assert set(metadata["drift_reference"]) == set(metadata["feature_names"])
    assert svc.drift("m1", "syn")["status"] in {"stable", "warning", "drift"}
    expected = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts").iloc[-1]
    strategy = tmp_path / "strategy"
    strategy.mkdir()
    lean = _lean_model(svc.attach("m1", strategy), monkeypatch)
    assert lean.predict_latest(_history()) == pytest.approx(expected, abs=1e-9)
    assert lean.predict_latest(_history().head(65)) is None


def test_a_notebook_feature_function_is_stored_from_its_source(svc):
    def notebook_factors(bars):
        close = bars["close"].astype(float)
        return pd.DataFrame({"mom_3": close.pct_change(3), "log_volume": np.log(bars["volume"])})

    notebook_factors.__module__ = "__main__"
    registry.feature_set("nb", min_bars=4)(notebook_factors)
    model = svc.train(replace(SPEC, feature_set="nb"))
    text = (svc._dir / model.id / "features.py").read_text(encoding="utf-8")
    assert text.startswith("import numpy as np\nimport pandas as pd\n") and "def notebook_factors" in text
    assert svc.metadata(model)["feature_set"]["origin"] == "notebook"
    assert svc.metadata(model)["min_bars"] == 4
    assert len(svc.predict("m1", "syn")) > 300


SCALE = 100.0


def test_a_notebook_feature_function_that_needs_notebook_variables_is_refused(svc):
    def leaky(bars):
        return pd.DataFrame({"scaled": bars["close"].pct_change() * SCALE})

    leaky.__module__ = "__main__"
    registry.feature_set("leaky")(leaky)
    with pytest.raises(MLError, match=r"cannot be stored with the model.*work on its own"):
        svc.train(replace(SPEC, feature_set="leaky"))
    assert not list(svc._dir.glob("*"))


# ---- custom labels ---------------------------------------------------------------------------------
def test_a_per_symbol_label_series_gets_its_end_time_from_the_horizon(svc):
    @registry.label("big-move")
    def big_move(bars, horizon, threshold=0.0):
        ahead = bars["close"].shift(-horizon) / bars["close"] - 1
        return (ahead > threshold).astype(float).where(ahead.notna())

    table = svc.table(replace(SPEC, label="big-move", horizon=4, label_params=(("threshold", 0.01),)))
    bars = _bars(420)
    first_ts = table.frame.index.get_level_values("ts")[0]
    position = bars.index[bars["ts"].dt.date == first_ts.date()][0]  # stored bars end at the session close
    assert position == 62  # the first bar with complete default features (63 bars of history)
    assert table.frame["t_end"].iloc[0].date() == bars["ts"].iloc[position + 4].date()
    expected = int(bars["close"].iloc[position + 4] / bars["close"].iloc[position] - 1 > 0.01)
    assert table.y[0] == expected and table.task == "classification"
    assert set(np.unique(table.y)) == {0, 1}
    model = svc.train(replace(SPEC, label="big-move", horizon=4, label_params=(("threshold", 0.01),)))
    assert svc.metadata(model)["label"] == {"name": "big-move", "horizon": 4, "params": {"threshold": 0.01}}


@pytest.mark.parametrize(
    ("body", "task", "match"),
    [
        (lambda bars, horizon: bars["close"].pct_change(), "classification", "y must be 0 or 1"),
        (lambda bars, horizon: 1.0, "classification", "must return a Series"),
        (lambda bars, horizon: bars["close"].iloc[3:], "regression", "one value per bar"),
        (
            lambda bars, horizon: pd.DataFrame(
                {"y": 1.0, "t_end": pd.Series(bars.index, index=bars.index).shift(1)}, index=bars.index
            ),
            "classification",
            "t_end is before the bar",
        ),
    ],
)
def test_broken_labels_are_explained(svc, body, task, match):
    registry.labels.register("broken", body, task=task, per_symbol=True)
    with pytest.raises(MLError, match=match):
        svc.table(replace(SPEC, label="broken"))


def test_unknown_label_parameters_are_refused(svc):
    with pytest.raises(MLError, match="invalid parameters for label 'forward_sign'"):
        svc.table(replace(SPEC, label_params=(("nonsense", 1),)))


# ---- regression ------------------------------------------------------------------------------------
def test_regression_scores_and_predictions(svc):
    model = svc.train(replace(SPEC, kind="ridge", label="forward_return"))
    s = model.json("metrics")
    assert s["task"] == "regression" and s["scope"].startswith("out-of-fold")
    assert {"rmse", "baseline_rmse", "ic", "rank_ic", "hit_rate"} <= set(s)
    assert s["edge_over_baseline"] == pytest.approx(s["baseline_rmse"] - s["rmse"])
    assert abs(s["ic"]) < 0.3  # a random walk has nothing to predict
    out = svc.predict("m1", "syn")
    assert list(out.columns) == ["prediction"] and np.isfinite(out["prediction"]).all()
    assert svc.metadata(model)["task"] == "regression"


def test_regression_search_minimises_rmse(svc):
    spec = replace(SPEC, kind="ridge", label="forward_return", search=(("alpha", (0.1, 100.0)),))
    trials = svc.train(spec).json("metrics")["search"]["trials"]
    assert [set(t) for t in trials] == [{"params", "rmse"}] * 2


def test_a_model_kind_is_refused_for_a_task_it_does_not_do(svc):
    with pytest.raises(MLError, match="'logistic' does classification, but label 'forward_return'"):
        svc.train(replace(SPEC, label="forward_return"))
    with pytest.raises(MLError, match="'ridge' does regression"):
        svc.train(replace(SPEC, kind="ridge"))


# ---- custom models ---------------------------------------------------------------------------------
def test_a_plugin_model_brings_its_code_and_loads_without_the_plugin(svc, tmp_path, monkeypatch):
    folder = _plugin(tmp_path / "plugins", "momo", MODEL_PLUGIN)
    model = svc.train(replace(SPEC, kind="momentum", params=(("sharpness", 2.0),)))
    metadata = svc.metadata(model)
    assert metadata["code"] == {"quantlab_plugins.momo": "code__momo.py"} and metadata["reloadable"]
    assert metadata["model_origin"] == "quantlab_plugins.momo"
    assert set(metadata["sha256"]) == {"model.joblib", "features.py", "code__momo.py"}
    expected = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts")

    (folder / "momo.py").unlink()
    plugins.reset_for_tests()
    assert "quantlab_plugins.momo" not in sys.modules
    estimator, _ = svc.load(model)
    assert type(estimator).__name__ == "Momentum" and estimator.sharpness == 2.0
    pd.testing.assert_series_equal(
        svc.predict("m1", "syn")["probability_up"].sort_index(level="ts"), expected
    )
    assert "quantlab_plugins.momo" not in sys.modules  # the stored copy is bound only while loading

    strategy = tmp_path / "strategy"
    strategy.mkdir()
    target = svc.attach("m1", strategy)
    assert (target / "code__momo.py").is_file()
    lean = _lean_model(target, monkeypatch)
    assert lean.predict_latest(_history()) == pytest.approx(expected.iloc[-1], abs=1e-9)

    (svc._dir / model.id / "code__momo.py").write_text("import os\n", encoding="utf-8")
    with pytest.raises(MLError, match=r"code__momo\.py is missing or was changed"):
        svc.load(model)


def test_a_model_built_from_notebook_classes_is_marked_and_not_attached(svc, tmp_path, monkeypatch):
    class NotebookModel:
        def fit(self, X, y):
            self.rate_ = float(np.mean(y))
            return self

        def predict_proba(self, X):
            return np.column_stack([np.full(len(X), 1 - self.rate_), np.full(len(X), self.rate_)])

    NotebookModel.__module__ = "__main__"
    NotebookModel.__qualname__ = "NotebookModel"
    monkeypatch.setattr(sys.modules["__main__"], "NotebookModel", NotebookModel, raising=False)
    registry.model("nb-model")(lambda ctx: NotebookModel())
    model = svc.train(replace(SPEC, kind="nb-model"))
    assert svc.metadata(model)["reloadable"] is False
    assert len(svc.predict("m1", "syn")) > 300  # the session that trained it can still use it
    strategy = tmp_path / "strategy"
    strategy.mkdir()
    with pytest.raises(MLError, match="defined in a notebook and cannot run in a strategy"):
        svc.attach("m1", strategy)
    monkeypatch.delattr(sys.modules["__main__"], "NotebookModel")
    with pytest.raises(MLError, match="only the session that trained it can load it"):
        svc.load(model)


def test_model_factories_are_checked(svc):
    registry.model("no-fit")(lambda ctx: object())
    with pytest.raises(MLError, match=r"must return an object with fit\(X, y\) and predict_proba\(X\)"):
        svc.train(replace(SPEC, kind="no-fit"))

    def needs_library(ctx):
        raise ImportError("No module named 'fancy'", name="fancy")

    registry.models.register("fancy", needs_library, tasks=("classification",), needs="dl")
    with pytest.raises(MLError, match=r"fancy is not installed.*uv sync --extra dl"):
        svc.train(replace(SPEC, kind="fancy"))
    with pytest.raises(MLError, match="invalid parameters for logistic"):
        svc.train(replace(SPEC, params=(("no_such_parameter", 1),)))
    with pytest.raises(MLError, match="unknown model kind 'magic'"):
        svc.train(replace(SPEC, kind="magic"))
    with pytest.raises(MLError, match="unknown feature set 'magic'"):
        svc.train(replace(SPEC, feature_set="magic"))
    with pytest.raises(MLError, match="lookback must be positive"):
        svc.train(replace(SPEC, lookback=0))
    assert svc.list_models() == []


def test_a_model_that_predicts_nonsense_is_not_registered(svc):
    class Broken:
        def fit(self, X, y):
            return self

        def predict_proba(self, X):
            return np.full((len(X), 2), np.nan)

    registry.model("nan-model")(lambda ctx: Broken())
    with pytest.raises(MLError, match="missing or not finite"):
        svc.train(replace(SPEC, kind="nan-model"))


def test_pickled_modules_names_what_a_model_needs():
    from sklearn.linear_model import LogisticRegression

    needed = pipeline.pickled_modules(LogisticRegression())
    assert any(m.startswith("sklearn.") for m in needed) and "__main__" not in needed
    assert pickle.loads(pickle.dumps(LogisticRegression())).get_params()["C"] == 1.0


# ---- plugin templates ------------------------------------------------------------------------------
def test_every_template_is_a_working_plugin(svc, tmp_path):
    folder = tmp_path / "plugins"
    folder.mkdir()
    kinds = [k for k in TEMPLATES if k != "torch"]
    for kind in kinds:
        file, text = render(kind, f"my-{kind}")
        (folder / file).write_text(text, encoding="utf-8")
    assert [r.error for r in load_plugins(folder, entry_points=False)] == [None] * len(kinds)
    spec = replace(SPEC, kind="my-model", feature_set="my-features", label="my-label", n_splits=3)
    model = svc.train(replace(spec, label_params=(("threshold", 0.0),)))
    metadata = svc.metadata(model)
    assert metadata["code"] == {} and metadata["feature_function"] == "my_features"
    assert len(metadata["feature_names"]) == 5 and metadata["min_bars"] == 61
    regression = svc.train(replace(spec, name="m2", label="forward_return"))
    assert regression.json("metrics")["task"] == "regression"
    with pytest.raises(ValueError, match="unknown plugin kind"):
        render("strategy", "x")
    with pytest.raises(ValueError, match="invalid name"):
        render("features", "Bad Name")
    assert render("features", "9-lives")[0] == "p_9_lives.py"


# ---- deep learning ---------------------------------------------------------------------------------
torch = pytest.importorskip("torch")


def _problem(n=600, seed=0):
    rng = np.random.default_rng(seed)
    x = rng.normal(size=(n, 4))
    signal = x[:, 0] - 0.5 * x[:, 1]
    return x, signal, (signal > 0).astype(int)


def test_torch_estimator_learns_a_classification_and_stops_early():
    from quantlab.ml.deep import MLP, TorchEstimator

    x, _, y = _problem()
    est = TorchEstimator(MLP(4, (16,), 0.0), epochs=200, patience=5, lr=0.01, seed=3).fit(x[:500], y[:500])
    proba = est.predict_proba(x[500:])
    assert proba.shape == (100, 2) and np.allclose(proba.sum(axis=1), 1.0)
    assert ((proba[:, 1] >= 0.5).astype(int) == y[500:]).mean() > 0.9
    assert (est.predict(x[500:]) == (proba[:, 1] >= 0.5)).all()
    assert "validation_loss" in est.history_[0]
    again = pickle.loads(pickle.dumps(est))
    assert np.allclose(again.predict_proba(x[500:]), proba)

    noise = np.random.default_rng(1).integers(0, 2, 500)  # nothing to learn: validation stops improving
    stopped = TorchEstimator(MLP(4, (16,), 0.0), epochs=200, patience=3, lr=0.01).fit(x[:500], noise)
    assert len(stopped.history_) < 200
    best = min(h["validation_loss"] for h in stopped.history_)
    with torch.no_grad():
        held_out = torch.nn.BCEWithLogitsLoss()(
            torch.as_tensor(stopped._raw(x[425:500])), torch.as_tensor(noise[425:500], dtype=torch.float32)
        )
    assert float(held_out) == pytest.approx(best, abs=1e-5)  # the best weights were kept, not the last
    unstopped = TorchEstimator(MLP(4, (16,), 0.0), epochs=7, patience=0).fit(x[:500], noise)
    assert len(unstopped.history_) == 7 and "validation_loss" not in unstopped.history_[0]


def test_torch_estimator_is_reproducible_and_refits_from_scratch():
    from quantlab.ml.deep import MLP, TorchEstimator

    x, _, y = _problem()
    a = TorchEstimator(MLP(4, (8,), 0.0), epochs=5, seed=11).fit(x, y)
    first = a.predict_proba(x)
    b = TorchEstimator(MLP(4, (8,), 0.0), epochs=5, seed=11).fit(x, y)
    assert np.allclose(first, b.predict_proba(x), atol=1e-7)
    assert np.allclose(first, a.fit(x, y).predict_proba(x), atol=1e-7)  # the same weights to start from
    c = TorchEstimator(MLP(4, (8,), 0.0), epochs=5, seed=12).fit(x, y)
    assert not np.allclose(first, c.predict_proba(x), atol=1e-4)


def test_torch_estimator_regression_returns_values_in_the_targets_units():
    from quantlab.ml.deep import MLP, TorchEstimator

    x, signal, _ = _problem()
    target = 0.01 * signal + 0.05
    est = TorchEstimator(MLP(4, (16,), 0.0), task="regression", epochs=150, lr=0.01, patience=10).fit(
        x, target
    )
    predicted = est.predict(x)
    assert np.corrcoef(predicted, target)[0, 1] > 0.95
    assert abs(predicted.mean() - 0.05) < 0.005
    with pytest.raises(AttributeError):
        est.predict_proba(x)


def test_sequence_networks_get_batch_time_features_with_the_oldest_bar_first():
    from quantlab.ml.deep import TorchEstimator

    seen = {}

    class Probe(torch.nn.Module):
        def __init__(self):
            super().__init__()
            self.weight = torch.nn.Linear(2, 1)

        def forward(self, x):
            seen["shape"] = tuple(x.shape)
            seen["first"] = x[0].detach().clone()
            return self.weight(x[:, -1, :])

    x = np.arange(60, dtype=float).reshape(10, 6)  # 3 bars of 2 features
    est = TorchEstimator(Probe(), lookback=3, epochs=1, patience=0)
    est.fit(x, np.array([0, 1] * 5))
    est.predict_proba(x)
    assert seen["shape"] == (10, 3, 2)
    scaled = (x[0] - est.mean_) / est.scale_
    assert np.allclose(seen["first"].numpy(), scaled.reshape(3, 2), atol=1e-6)
    with pytest.raises(ValueError, match="cannot be split into 4 bars"):
        TorchEstimator(Probe(), lookback=4).fit(x, np.zeros(10))
    with pytest.raises(RuntimeError, match="not fitted"):
        TorchEstimator(Probe()).predict(x)
    with pytest.raises(ValueError, match="unknown task"):
        TorchEstimator(Probe(), task="ranking")


@pytest.mark.parametrize(
    ("kind", "lookback", "params"),
    [
        ("torch_mlp", 1, (("hidden", [8]),)),
        ("torch_lstm", 4, (("hidden", 8),)),
        ("torch_gru", 4, (("hidden", 8),)),
        ("torch_transformer", 4, (("d_model", 8), ("heads", 2), ("layers", 1))),
    ],
)
def test_builtin_networks_train_register_and_run_in_a_strategy(
    svc, tmp_path, monkeypatch, kind, lookback, params
):
    spec = replace(SPEC, kind=kind, lookback=lookback, params=(*params, ("epochs", 2)))
    model = svc.train(spec)
    s = model.json("metrics")
    assert 0.3 < s["accuracy"] < 0.75 and s["samples"] > 300
    assert svc.metadata(model)["code"] == {"quantlab.ml.deep": "code__quantlab_ml_deep.py"}
    assert svc.metadata(model)["reloadable"]
    expected = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts").iloc[-1]
    strategy = tmp_path / "strategy"
    strategy.mkdir()
    lean = _lean_model(svc.attach("m1", strategy), monkeypatch)
    assert lean.predict_latest(_history()) == pytest.approx(expected, abs=1e-6)


def test_deep_regression_training_is_reproducible(svc):
    spec = replace(
        SPEC, kind="torch_lstm", label="forward_return", lookback=5, params=(("epochs", 2), ("hidden", 8))
    )
    a = svc.train(spec).json("metrics")
    b = svc.train(spec).json("metrics")
    assert a["task"] == "regression" and a["rmse"] == pytest.approx(b["rmse"], rel=1e-6)
    assert svc.get("m1").version == 2


def test_the_torch_template_trains_and_its_network_code_travels_with_the_model(svc, tmp_path, monkeypatch):
    folder = tmp_path / "plugins"
    folder.mkdir()
    file, text = render("torch", "my-cnn")
    (folder / file).write_text(text, encoding="utf-8")
    assert [r.error for r in load_plugins(folder, entry_points=False)] == [None]
    spec = replace(SPEC, kind="my-cnn", lookback=6, params=(("epochs", 2), ("channels", 4)))
    model = svc.train(spec)
    metadata = svc.metadata(model)
    assert metadata["code"] == {
        "quantlab.ml.deep": "code__quantlab_ml_deep.py",
        "quantlab_plugins.my_cnn": "code__my_cnn.py",
    }
    expected = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts").iloc[-1]
    (folder / file).unlink()
    plugins.reset_for_tests()
    estimator, _ = svc.load(model)
    assert type(estimator.network).__name__ == "MyCnn"
    strategy = tmp_path / "strategy"
    strategy.mkdir()
    lean = _lean_model(svc.attach("m1", strategy), monkeypatch)
    assert lean.predict_latest(_history()) == pytest.approx(expected, abs=1e-6)


def test_the_shipped_wrapper_needs_nothing_from_quantlab():
    import ast

    from quantlab.ml import deep
    from quantlab.ml.service import SHIPPED_MODULES

    assert deep.__name__ in SHIPPED_MODULES
    imported = set()
    for node in ast.walk(ast.parse(Path(deep.__file__).read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            imported |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
    assert imported <= {"__future__", "copy", "collections", "typing", "numpy", "torch"}


def test_a_deep_model_loads_where_quantlab_is_not_installed(svc, tmp_path):
    """A fresh interpreter that can import torch, numpy, pandas and joblib but not quantlab: LEAN's own
    Python. It must load the model from the strategy folder and predict like the trained one."""
    import subprocess

    folder = tmp_path / "plugins"
    folder.mkdir()
    file, text = render("torch", "my-cnn")
    (folder / file).write_text(text, encoding="utf-8")
    (folder / "mine.py").write_text(FEATURES_PLUGIN, encoding="utf-8")
    assert [r.error for r in load_plugins(folder, entry_points=False)] == [None, None]
    spec = replace(SPEC, kind="my-cnn", feature_set="mine", lookback=6, params=(("epochs", 2),))
    svc.train(spec)
    expected = svc.predict("m1", "syn")["probability_up"].sort_index(level="ts").iloc[-1]
    strategy = tmp_path / "strategy"
    strategy.mkdir()
    target = svc.attach("m1", strategy)
    history = tmp_path / "history.csv"
    _history().to_csv(history)
    script = tmp_path / "probe.py"
    script.write_text(
        "import sys\n"
        "class NoQuantLab:\n"
        "    def find_spec(self, name, path=None, target=None):\n"
        "        if name == 'quantlab' or name.startswith('quantlab.'):\n"
        "            raise ModuleNotFoundError(name)\n"
        "sys.meta_path.insert(0, NoQuantLab())\n"
        f"sys.path[:0] = [{str(LIBRARY)!r}, {str(STUB)!r}]\n"
        "import pandas as pd\n"
        "from quantlab_lean.ml import load_ml_model\n"
        f"model = load_ml_model({str(target)!r})\n"
        f"bars = pd.read_csv({str(history)!r}, index_col=0, parse_dates=True)\n"
        "assert not hasattr(sys.modules['quantlab'], '__file__')  # the stand-in, not QuantLab\n"
        "print(repr(model.predict_latest(bars)))\n",
        encoding="utf-8",
    )
    done = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=300)
    assert done.returncode == 0, done.stderr
    assert float(done.stdout.strip().splitlines()[-1]) == pytest.approx(expected, abs=1e-6)


def test_build_estimator_passes_the_training_problem_to_the_factory():
    seen = {}

    def factory(ctx, depth=1):
        seen["ctx"], seen["depth"] = ctx, depth
        from sklearn.dummy import DummyClassifier

        return DummyClassifier()

    registry.model("spy-factory")(factory)
    ctx = registry.ModelContext("classification", 5, 9, 3, tuple("abcdefghi"))
    build_estimator(replace(SPEC, kind="spy-factory", params=(("depth", 4),)), ctx)
    assert seen == {"ctx": ctx, "depth": 4}
    assert json.dumps(seen["ctx"].feature_names)
