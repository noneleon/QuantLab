"""QuantLab's own feature set, labels and model kinds, registered like any plugin (ML-007).

Libraries are imported inside the factories, so a missing optional extra only matters for the kinds that
need it.
"""

from __future__ import annotations

from typing import Any

from quantlab.ml import features
from quantlab.ml.registry import ModelContext, feature_sets, labels, models

BOTH = ("classification", "regression")

feature_sets.register(
    "default",
    features.features_for_symbol,
    builtin=True,
    min_bars=features.MIN_BARS,
    version=features.FEATURE_VERSION,
)
labels.register(
    "forward_sign", features.forward_sign_labels, builtin=True, task="classification", per_symbol=False
)
labels.register(
    "triple_barrier", features.triple_barrier_labels, builtin=True, task="classification", per_symbol=False
)
labels.register(
    "forward_return", features.forward_return_labels, builtin=True, task="regression", per_symbol=False
)


def _classifier(ctx: ModelContext) -> bool:
    return ctx.task == "classification"


def logistic(ctx: ModelContext, **params: Any) -> Any:
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000, random_state=ctx.seed, **params))


def ridge(ctx: ModelContext, **params: Any) -> Any:
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return make_pipeline(StandardScaler(), Ridge(random_state=ctx.seed, **params))


def random_forest(ctx: ModelContext, **params: Any) -> Any:
    from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor

    defaults: dict[str, Any] = {"n_estimators": 300, "min_samples_leaf": 20, "n_jobs": 1}
    cls = RandomForestClassifier if _classifier(ctx) else RandomForestRegressor
    return cls(random_state=ctx.seed, **{**defaults, **params})


def gradient_boosting(ctx: ModelContext, **params: Any) -> Any:
    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor

    defaults: dict[str, Any] = {"max_depth": 3, "learning_rate": 0.05, "max_iter": 200}
    cls = HistGradientBoostingClassifier if _classifier(ctx) else HistGradientBoostingRegressor
    return cls(random_state=ctx.seed, **{**defaults, **params})


def lightgbm_model(ctx: ModelContext, **params: Any) -> Any:
    import lightgbm

    defaults: dict[str, Any] = {
        "n_estimators": 200, "learning_rate": 0.05, "max_depth": 3, "verbosity": -1, "n_jobs": 1,
    }  # fmt: skip
    cls = lightgbm.LGBMClassifier if _classifier(ctx) else lightgbm.LGBMRegressor
    return cls(random_state=ctx.seed, **{**defaults, **params})


def xgboost_model(ctx: ModelContext, **params: Any) -> Any:
    import xgboost

    defaults: dict[str, Any] = {
        "n_estimators": 200, "learning_rate": 0.05, "max_depth": 3, "n_jobs": 1, "verbosity": 0,
    }  # fmt: skip
    cls = xgboost.XGBClassifier if _classifier(ctx) else xgboost.XGBRegressor
    return cls(random_state=ctx.seed, **{**defaults, **params})


def _torch(ctx: ModelContext, network: Any, sequence: bool, fit: dict[str, Any]) -> Any:
    from quantlab.ml.deep import TorchEstimator

    return TorchEstimator(
        network, task=ctx.task, lookback=ctx.lookback, sequence=sequence, seed=ctx.seed, **fit
    )


def torch_mlp(ctx: ModelContext, hidden: Any = (64, 32), dropout: float = 0.1, **fit: Any) -> Any:
    from quantlab.ml.deep import MLP

    return _torch(ctx, MLP(ctx.n_features * ctx.lookback, tuple(hidden), dropout), False, fit)


def torch_lstm(ctx: ModelContext, hidden: int = 32, layers: int = 1, dropout: float = 0.0, **fit: Any) -> Any:
    from quantlab.ml.deep import Recurrent

    return _torch(ctx, Recurrent(ctx.n_features, "lstm", hidden, layers, dropout), True, fit)


def torch_gru(ctx: ModelContext, hidden: int = 32, layers: int = 1, dropout: float = 0.0, **fit: Any) -> Any:
    from quantlab.ml.deep import Recurrent

    return _torch(ctx, Recurrent(ctx.n_features, "gru", hidden, layers, dropout), True, fit)


def torch_transformer(
    ctx: ModelContext, d_model: int = 32, heads: int = 4, layers: int = 2, dropout: float = 0.1, **fit: Any
) -> Any:
    from quantlab.ml.deep import Transformer

    return _torch(ctx, Transformer(ctx.n_features, ctx.lookback, d_model, heads, layers, dropout), True, fit)


models.register("logistic", logistic, builtin=True, tasks=("classification",), needs="ml")
models.register("ridge", ridge, builtin=True, tasks=("regression",), needs="ml")
models.register("random_forest", random_forest, builtin=True, tasks=BOTH, needs="ml")
models.register("gradient_boosting", gradient_boosting, builtin=True, tasks=BOTH, needs="ml")
models.register("lightgbm", lightgbm_model, builtin=True, tasks=BOTH, needs="ml")
models.register("xgboost", xgboost_model, builtin=True, tasks=BOTH, needs="ml")
models.register("torch_mlp", torch_mlp, builtin=True, tasks=BOTH, needs="dl")
models.register("torch_lstm", torch_lstm, builtin=True, tasks=BOTH, needs="dl")
models.register("torch_gru", torch_gru, builtin=True, tasks=BOTH, needs="dl")
models.register("torch_transformer", torch_transformer, builtin=True, tasks=BOTH, needs="dl")
