"""Use a QuantLab model inside a LEAN Python strategy (ML-005), read-only.

``quantlab ml attach`` copies the model, its feature code and metadata into ``<strategy>/models/<name>/``::

    from quantlab_lean.ml import load_ml_model
    model = load_ml_model(os.path.join(os.path.dirname(__file__), "models", "my-model"))
    value = model.predict_latest(bars)   # bars: DataFrame of open, high, low, close, volume, oldest first

``predict_latest`` gives the probability that the label is 1 (classification) or the predicted value
(regression), or None until ``model.min_bars`` bars are available.

Checksums are verified before any file is run or unpickled, because both run code. Features come from the
copied ``features.py``: the same code the model was trained with, whatever feature set that was. A model
built from a plugin file brings a copy of that file (``code__<name>.py``), which is loaded under the
plugin's module name so the pickle finds its classes. Deep-learning models bring QuantLab's PyTorch wrapper
the same way (``code__quantlab_ml_deep.py``).

This file must not need ``quantlab``: it also runs where QuantLab is not installed (LEAN's Docker image).
There, a stand-in ``quantlab`` module makes the decorators in plugin files do nothing. A plugin file that
imports other QuantLab code, or a library the engine's Python does not have, does not load there.
"""

import hashlib
import importlib.util
import json
import os
import sys
import types


class ModelFilesChanged(RuntimeError):
    pass


def _sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def _decorator_stub():
    """A stand-in ``quantlab`` whose decorators return the function unchanged, when QuantLab is absent."""
    try:
        import quantlab  # noqa: F401

        return
    except ImportError:
        pass

    def passthrough(*_args, **_kwargs):
        return lambda fn: fn

    def attribute(name):  # ql.feature_set(...), ql.ModelContext in annotations, ...
        if name.startswith("__"):  # __file__, __path__ ...: tools that walk sys.modules expect real values
            raise AttributeError(name)
        return passthrough

    stub = types.ModuleType("quantlab")
    stub.__getattr__ = attribute
    sys.modules["quantlab"] = stub


def _load_file(path, name, bind=False):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    if bind:
        sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class LoadedModel:
    def __init__(self, estimator, feature_module, metadata):
        self.estimator = estimator
        self.feature_module = feature_module
        self.metadata = metadata
        self.min_bars = int(metadata["min_bars"])
        self.lookback = int(metadata.get("lookback", 1))
        self.task = metadata.get("task", "classification")
        self._features = getattr(feature_module, metadata.get("feature_function", "features_for_symbol"))

    def predict_latest(self, bars):
        """Probability that the label is 1 (or the predicted value, for a regression model) for the last
        bar; None until there is enough history."""
        if len(bars) < self.min_bars:
            return None
        rows = self._features(bars)[self.metadata["feature_names"]].iloc[-self.lookback :]
        if len(rows) < self.lookback or rows.isna().any(axis=None):
            return None
        x = rows.to_numpy(dtype=float).reshape(1, -1)  # oldest bar first, as in training
        if self.task == "regression":
            return float(self.estimator.predict(x)[0])
        return float(self.estimator.predict_proba(x)[0, 1])


def load_ml_model(folder):
    with open(os.path.join(folder, "metadata.json"), encoding="utf-8") as f:
        metadata = json.load(f)
    for name, digest in metadata["sha256"].items():
        if _sha256(os.path.join(folder, name)) != digest:
            raise ModelFilesChanged(name + " does not match the checksum recorded when the model was trained")
    import joblib

    _decorator_stub()
    module = _load_file(os.path.join(folder, "features.py"), "quantlab_model_features")
    code = metadata.get("code") or {}
    if code and "quantlab_plugins" not in sys.modules:
        package = types.ModuleType("quantlab_plugins")
        package.__path__ = []
        sys.modules["quantlab_plugins"] = package
    # The model's own copy of its code, under the original module names; QuantLab's modules first,
    # because plugin files may import them.
    for name, file in sorted(code.items(), key=lambda item: item[0].startswith("quantlab_plugins")):
        _load_file(os.path.join(folder, file), name, bind=True)
    return LoadedModel(joblib.load(os.path.join(folder, "model.joblib")), module, metadata)
