"""QuantLab — self-hosted quantitative trading platform built around QuantConnect LEAN.

    import quantlab as ql

    lab = ql.open()                  # data, features, models, strategies, backtests (quantlab.sdk)

    @ql.feature_set("my-factors")    # extension points: your own features, labels, models, data providers
    def my_factors(bars): ...

Names are loaded on first use, so ``import quantlab`` stays cheap and optional libraries are only needed by
what uses them. (They are not imported here even for type checkers: lower layers import this package for
its version, and the import contracts would then see them reach the top layers.)
"""

from __future__ import annotations

import importlib
from typing import Any

__version__ = "0.1.0"

_EXPORTS = {
    "open": ("quantlab.sdk", "open_lab"),
    "QuantLab": ("quantlab.sdk", "QuantLab"),
    "Research": ("quantlab.research.api", "Research"),
    "feature_set": ("quantlab.ml.registry", "feature_set"),
    "label": ("quantlab.ml.registry", "label"),
    "model": ("quantlab.ml.registry", "model"),
    "ModelContext": ("quantlab.ml.registry", "ModelContext"),
    "data_provider": ("quantlab.data.providers.registry", "data_provider"),
}


def __getattr__(name: str) -> Any:
    try:
        module, attribute = _EXPORTS[name]
    except KeyError:
        raise AttributeError(f"module 'quantlab' has no attribute {name!r}") from None
    value = getattr(importlib.import_module(module), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted([*globals(), *_EXPORTS])


__all__ = [
    "ModelContext",
    "QuantLab",
    "Research",
    "__version__",
    "data_provider",
    "feature_set",
    "label",
    "model",
    "open",
]
