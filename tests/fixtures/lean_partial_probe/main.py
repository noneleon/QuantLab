# Probe for tests/integration/test_lean_native.py: a custom fill model producing partial fills in real LEAN.
from AlgorithmImports import *  # noqa: F403


class HalfThenRest(ImmediateFillModel):  # noqa: F405
    """Fills half of a market order's remaining quantity on the first attempt, then the rest."""

    def market_fill(self, asset, order):
        fill = super().market_fill(asset, order)
        if not getattr(self, "partial_done", False):
            self.partial_done = True
            self.filled = int(order.quantity / 2)
            fill.fill_quantity = self.filled
            fill.status = OrderStatus.PARTIALLY_FILLED  # noqa: F405
        else:  # LEAN applies what the model reports, so the model must report only the remainder
            fill.fill_quantity = order.quantity - self.filled
        return fill


class PartialProbe(QCAlgorithm):  # noqa: F405
    def initialize(self):
        self.set_start_date(2013, 10, 7)
        self.set_end_date(2013, 10, 8)
        self.set_cash(100_000)
        equity = self.add_equity("SPY", Resolution.MINUTE)  # noqa: F405
        equity.set_fill_model(HalfThenRest())
        self.spy = equity.symbol
        self.statuses = []
        self.placed = False

    def on_data(self, data):
        if not self.placed:
            self.placed = True
            self.market_order(self.spy, 100, asynchronous=True)

    def on_order_event(self, order_event):
        self.statuses.append(str(order_event.status))

    def on_end_of_algorithm(self):
        self.log(f"QL_PARTIAL statuses={','.join(self.statuses)} held={self.portfolio[self.spy].quantity}")
