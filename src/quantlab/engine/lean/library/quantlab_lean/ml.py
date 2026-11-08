"""Use a QuantLab model inside a LEAN Python strategy (ML-005), read-only.

``quantlab ml attach`` copies the model, its feature code and metadata into ``<strategy>/models/<name>/``::

    from quantlab_lean.ml import load_ml_model
    model = load_ml_model(os.path.join(os.path.dirname(__file__), "models", "my-model"))
    p_up = model.predict_latest(bars)   # bars: DataFrame of high, low, close, volume, oldest first

Checksums are verified before the pickle is loaded, because loading a pickle runs code. Features come from the
copied ``features.py``, the same code the model was trained with.
"""

import hashlib
import importlib.util
import json
import os


class ModelFilesChanged(RuntimeError):
    pass


def _sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


class LoadedModel:
    def __init__(self, estimator, feature_module, metadata):
        self.estimator = estimator
        self.feature_module = feature_module
        self.metadata = metadata
        self.min_bars = int(metadata["min_bars"])

    def predict_latest(self, bars):
        """Probability that the label is 1 for the last bar, or None until there is enough history."""
        if len(bars) < self.min_bars:
            return None
        row = self.feature_module.features_for_symbol(bars)[self.metadata["feature_names"]].iloc[[-1]]
        if row.isna().any(axis=None):
            return None
        return float(self.estimator.predict_proba(row.to_numpy(dtype=float))[0, 1])


def load_ml_model(folder):
    with open(os.path.join(folder, "metadata.json"), encoding="utf-8") as f:
        metadata = json.load(f)
    for name, digest in metadata["sha256"].items():
        if _sha256(os.path.join(folder, name)) != digest:
            raise ModelFilesChanged(name + " does not match the checksum recorded when the model was trained")
    import joblib

    spec = importlib.util.spec_from_file_location(
        "quantlab_model_features", os.path.join(folder, "features.py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return LoadedModel(joblib.load(os.path.join(folder, "model.joblib")), module, metadata)
