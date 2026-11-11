# QuantLab strategy template: trade one symbol on the prediction of a QuantLab model (STR-005, ML-005).
#
#   quantlab ml train my-model <dataset> --kind torch_lstm --lookback 20
#   quantlab strategy new my-ml --template ml_signal
#   quantlab ml attach my-model <the strategy folder>          (copies the model into models/my-model/)
#   quantlab backtest run my-ml --dataset <dataset> -p model=my-model -p symbol=SPY
#
# Long when the model's value is above `enter`, flat when it falls below `exit`. The value is the probability
# that the label is 1 (classification model) or the predicted value, e.g. a return (regression model).
# Leave `enter` and `exit` at "auto" for 0.55 / 0.50 (classification) or 0 / 0 (regression).
# Any model works: built-in kinds, your own feature sets and your own networks (quantlab plugin new).
# Template for research; illustrative only, not a recommendation.
from pathlib import Path

from AlgorithmImports import *  # noqa: F403

try:  # QuantLab execution models and the model loader; absent outside QuantLab
    import quantlab_lean
    from quantlab_lean.ml import load_ml_model
except ImportError:  # pragma: no cover
    quantlab_lean = None
    load_ml_model = None


def thresholds(task, enter, exit_):
    """(enter, exit) as numbers; "auto" picks the defaults for the model's task."""
    default_enter, default_exit = (0.55, 0.50) if task == "classification" else (0.0, 0.0)
    low = default_exit if exit_ in (None, "", "auto") else float(exit_)
    high = default_enter if enter in (None, "", "auto") else float(enter)
    if low > high:
        raise ValueError("need exit <= enter")
    return high, low


class MlSignal(QCAlgorithm):  # noqa: F405
    def initialize(self):
        if quantlab_lean is not None:
            quantlab_lean.configure(self)  # before adding securities
        start = [int(x) for x in (self.get_parameter("start") or "2015-01-02").split("-")]
        end = [int(x) for x in (self.get_parameter("end") or "2024-12-31").split("-")]
        self.set_start_date(*start)
        self.set_end_date(*end)
        self.set_cash(100_000)

        name = self.get_parameter("model") or "model"
        folder = Path(__file__).resolve().parent / "models" / name
        if load_ml_model is None or not folder.is_dir():
            raise ValueError(f"no model in models/{name}: run `quantlab ml attach {name} <strategy folder>`")
        self.model = load_ml_model(str(folder))
        self.enter, self.exit = thresholds(
            self.model.task, self.get_parameter("enter"), self.get_parameter("exit")
        )
        # Extra history beyond the minimum, so smoothed features (e.g. RSI) have settled as in training.
        self.bars_needed = self.model.min_bars + int(self.get_parameter("extra_history") or 200)

        ticker = self.get_parameter("symbol") or "SPY"
        # Adjusted prices (LEAN's default): the model was trained on split- and dividend-adjusted bars.
        self.symbol = self.add_equity(ticker, Resolution.DAILY).symbol  # noqa: F405
        self.set_benchmark(self.symbol)
        self.last_value = None

    def on_data(self, data):
        if not data.contains_key(self.symbol):
            return
        history = self.history(self.symbol, self.bars_needed, Resolution.DAILY)  # noqa: F405
        if history.empty:
            return
        value = self.model.predict_latest(history.droplevel(0))
        if value is None:  # not enough history yet
            return
        self.last_value = value
        invested = self.portfolio[self.symbol].invested
        if not invested and value > self.enter:
            self.set_holdings(self.symbol, 1.0)
        elif invested and value < self.exit:
            self.liquidate(self.symbol)

    def on_end_of_algorithm(self):
        self.log(f"QL_ML_SIGNAL last_value={self.last_value!r} enter={self.enter} exit={self.exit}")
