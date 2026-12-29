"""Bollinger Band + RSI Breakout Strategy (QuantConnect Python API)."""
from AlgorithmImports import QCAlgorithm


class BollingerBreakout(QCAlgorithm):
    def initialize(self):
        self.symbol = str(self.get_parameter("symbol", "AAPL")).strip().upper()
        period = int(self.get_parameter("bb_period", 20))
        std_k = float(self.get_parameter("bb_std", 2.0))
        rsi_p = int(self.get_parameter("rsi_period", 14))
        self.allocation = float(self.get_parameter("allocation", 0.95))

        self.bb_ind = self.bb(self.symbol, period, std_k)
        self.rsi_ind = self.rsi(self.symbol, rsi_p)
        self.log(f"Initialized Bollinger({period}, {std_k}) + RSI({rsi_p}) on {self.symbol}")

    def on_data(self, data):
        if not data.contains_key(self.symbol):
            return
        if not self.bb_ind.is_ready or not self.rsi_ind.is_ready:
            return

        bar = data[self.symbol]
        upper = self.bb_ind.upper_band.value
        middle = self.bb_ind.middle_band.value
        lower = self.bb_ind.lower_band.value
        rsi_val = self.rsi_ind.value

        self.plot("Bollinger", "Upper", upper)
        self.plot("Bollinger", "Middle", middle)
        self.plot("Bollinger", "Lower", lower)
        self.plot("Momentum", "RSI", rsi_val)

        pos = self.portfolio[self.symbol]
        if bar.close > upper and rsi_val > 55.0 and not pos.is_long:
            self.set_holdings(self.symbol, self.allocation, tag="bb-upper-break")
        elif bar.close < middle and pos.is_long:
            self.liquidate(self.symbol, tag="bb-mid-exit")
