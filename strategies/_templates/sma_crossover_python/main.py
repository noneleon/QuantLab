"""QuantConnect-style Dual SMA Crossover in Python.

Indicators run natively in O(1) inside the Rust engine; strategy code is loaded dynamically.
"""
from AlgorithmImports import QCAlgorithm


class SmaCrossoverPython(QCAlgorithm):
    def initialize(self):
        self.symbol = str(self.get_parameter("symbol", "SPY")).strip().upper()
        self.fast_period = int(self.get_parameter("fast", 10))
        self.slow_period = int(self.get_parameter("slow", 30))
        self.allocation = float(self.get_parameter("allocation", 0.95))

        self.fast = self.sma(self.symbol, self.fast_period)
        self.slow = self.sma(self.symbol, self.slow_period)
        self.bar_idx = 0
        self.log(
            f"Initialized Python SMA({self.fast_period}/{self.slow_period}) on {self.symbol}"
        )

    def on_data(self, data):
        if self.symbol not in data:
            return
        if not self.slow.is_ready:
            return

        self.bar_idx += 1
        if self.bar_idx % 5 == 0:
            self.plot("Moving Averages", "Fast SMA", self.fast.value)
            self.plot("Moving Averages", "Slow SMA", self.slow.value)

        invested = self.portfolio[self.symbol].invested
        if self.fast.value > self.slow.value and not invested:
            self.set_holdings(self.symbol, self.allocation, tag="py-golden-cross")
        elif self.fast.value < self.slow.value and invested:
            self.liquidate(self.symbol, tag="py-death-cross")
