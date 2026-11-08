# Probe for tests/integration/test_lean_native.py: exercises LEAN's framework, indicators, scheduled events,
# consolidators, multiple resolutions, order cancellation and custom data, on LEAN's bundled sample data.
import os
from datetime import datetime, timedelta

from AlgorithmImports import *  # noqa: F403


class Range(PythonIndicator):  # noqa: F405
    """Custom indicator: high minus low of the latest bar."""

    def __init__(self, name):
        super().__init__()
        self.name = name
        self.value = 0
        self.warm_up_period = 1

    def update(self, input):
        self.value = input.high - input.low
        return True


class LocalSignal(PythonData):  # noqa: F405
    """Custom data from a CSV file next to this strategy (date,value)."""

    def get_source(self, config, date, is_live):
        path = os.path.join(os.path.dirname(__file__), "signal.csv")
        return SubscriptionDataSource(path, SubscriptionTransportMedium.LOCAL_FILE)  # noqa: F405

    def reader(self, config, line, date, is_live):
        if not line or not line[0].isdigit():
            return None
        day, value = line.split(",")
        point = LocalSignal()
        point.symbol = config.symbol
        point.time = datetime.strptime(day, "%Y-%m-%d")  # noqa: DTZ007
        point.end_time = point.time + timedelta(days=1)
        point.value = float(value)
        return point


class FrameworkProbe(QCAlgorithm):  # noqa: F405
    def initialize(self):
        self.set_start_date(2013, 10, 7)
        self.set_end_date(2013, 10, 11)
        self.set_cash(100_000)
        self.spy = self.add_equity("SPY", Resolution.MINUTE).symbol  # noqa: F405
        self.set_universe_selection(ManualUniverseSelectionModel([self.spy]))  # noqa: F405
        up = InsightDirection.UP  # noqa: F405
        self.set_alpha(ConstantAlphaModel(InsightType.PRICE, up, timedelta(minutes=20), 0.025, None))  # noqa: F405
        self.set_portfolio_construction(EqualWeightingPortfolioConstructionModel())  # noqa: F405
        self.set_execution(ImmediateExecutionModel())  # noqa: F405
        self.set_risk_management(MaximumDrawdownPercentPerSecurity(0.5))  # noqa: F405

        self.fast = self.sma(self.spy, 10, Resolution.MINUTE)  # noqa: F405
        self.rsi_value = self.rsi(self.spy, 14, MovingAverageType.WILDERS, Resolution.MINUTE)  # noqa: F405
        self.custom = Range("range")
        self.register_indicator(self.spy, self.custom, Resolution.MINUTE)  # noqa: F405

        self.consolidated = 0
        consolidator = TradeBarConsolidator(timedelta(minutes=30))  # noqa: F405
        consolidator.data_consolidated += self.on_thirty
        self.subscription_manager.add_consolidator(self.spy, consolidator)

        self.scheduled = 0
        self.schedule.on(
            self.date_rules.every_day(self.spy),
            self.time_rules.after_market_open(self.spy, 30),
            self.on_schedule,
        )
        self.signal = self.add_data(LocalSignal, "SIGNAL", Resolution.DAILY).symbol  # noqa: F405
        self.signals = 0
        self.daily_history = 0
        self.cancelled = 0
        self.fills = 0

    def on_thirty(self, sender, bar):
        self.consolidated += 1

    def on_schedule(self):
        self.scheduled += 1
        self.daily_history = max(self.daily_history, len(self.history(self.spy, 5, Resolution.DAILY)))  # noqa: F405
        if self.scheduled == 1:
            price = self.securities[self.spy].price
            ticket = self.limit_order(self.spy, 1, round(price * 0.5, 2))
            ticket.cancel("probe")

    def on_data(self, data):
        if data.contains_key(self.signal):
            self.signals += 1

    def on_order_event(self, order_event):
        if order_event.status == OrderStatus.CANCELED:  # noqa: F405
            self.cancelled += 1
        elif order_event.status == OrderStatus.FILLED:  # noqa: F405
            self.fills += 1

    def on_end_of_algorithm(self):
        self.log(
            f"QL_PROBE sma={self.fast.is_ready} rsi={self.rsi_value.is_ready} custom={self.custom.is_ready} "
            f"consolidated={self.consolidated} scheduled={self.scheduled} signals={self.signals} "
            f"history={self.daily_history} cancelled={self.cancelled} fills={self.fills} "
            f"invested={self.portfolio[self.spy].invested}"
        )
