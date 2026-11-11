# Probe for tests/integration/test_lean_native.py: load an attached QuantLab model inside real LEAN and
# predict on LEAN's own history. Sample data and a model trained on synthetic data: not a performance claim.
import os
import sys

from AlgorithmImports import *  # noqa: F403


class MlProbe(QCAlgorithm):  # noqa: F405
    def initialize(self):
        self.set_start_date(2013, 10, 7)
        self.set_end_date(2013, 10, 8)
        self.set_cash(100000)
        spy = self.add_equity("SPY", Resolution.DAILY).symbol  # noqa: F405
        here = os.path.dirname(os.path.abspath(__file__))
        from quantlab_lean.ml import load_ml_model

        model = load_ml_model(os.path.join(here, "models", "m1"))
        bars = self.history(spy, 120, Resolution.DAILY).droplevel(0)  # noqa: F405
        bars[["open", "high", "low", "close", "volume"]].to_csv(os.path.join(here, "history.csv"))
        value = model.predict_latest(bars)
        real_quantlab = hasattr(sys.modules.get("quantlab"), "__file__")
        self.log(
            f"QL_ML value={value!r} bars={len(bars)} torch={'torch' in sys.modules} "
            f"real_quantlab={real_quantlab} network={type(model.estimator.network).__name__}"
        )
