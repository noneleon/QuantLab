"""
Cont-Kukanov-Stoikov Order Flow Imbalance (OFI) + Microprice HFT Alpha Sniper
- Reads native O(1) Rust microstructure telemetry via `self.microstructure(symbol)`
- Fires Immediate-or-Cancel (`ioc_limit`) sniper entries when OFI Z-Score, L1 OBI,
  and Stoikov Microprice divergence align while spread is tight, with an in-flight
  order cooldown guard to prevent order stacking across high-latency gateways.
"""

from AlgorithmImports import QCAlgorithm


class OfiMicropriceHftSniper(QCAlgorithm):
    def initialize(self) -> None:
        self.symbol = str(self.get_parameter("symbol", "BTCUSDT")).upper()
        self.order_qty = float(self.get_parameter("order_qty", 0.08))
        self.max_position = float(self.get_parameter("max_position", 0.24))
        self.entry_ofi_z = float(self.get_parameter("entry_ofi_z", 1.85))
        self.entry_obi_min = float(self.get_parameter("entry_obi_min", 0.35))
        self.max_spread_bps = float(self.get_parameter("max_spread_bps", 2.2))
        self.exit_ofi_z = float(self.get_parameter("exit_ofi_z", 0.45))
        self.cooldown_ticks = int(self.get_parameter("cooldown_ticks", 15))
        self.tick_counter = 0
        self.last_order_tick = -999

    def on_tick(self, tick) -> None:
        if tick.symbol != self.symbol:
            return
        self.tick_counter += 1

        ms = self.microstructure(self.symbol)
        if ms.ticks_seen < 25 or ms.spread_bps <= 0.0:
            return

        if self.tick_counter % 200 == 0:
            self.plot("HFT Alpha", "OFI_ZScore", ms.ofi_zscore)
            self.plot("HFT Alpha", "MicroDivBps", ms.microprice_div_bps)

        if self.tick_counter - self.last_order_tick < self.cooldown_ticks:
            return

        pos_qty = self.portfolio[self.symbol].quantity

        # Exit inventory when order-flow momentum strongly reverses
        if pos_qty > 1e-9 and (ms.ofi_zscore <= -self.exit_ofi_z and ms.obi_l1 <= -0.15):
            self.ioc_limit(self.symbol, -pos_qty, tick.bid * 0.9998, tag="ofi-decay-exit")
            self.last_order_tick = self.tick_counter
            return
        if pos_qty < -1e-9 and (ms.ofi_zscore >= self.exit_ofi_z and ms.obi_l1 >= 0.15):
            self.ioc_limit(self.symbol, abs(pos_qty), tick.ask * 1.0002, tag="ofi-decay-exit")
            self.last_order_tick = self.tick_counter
            return

        if ms.spread_bps > self.max_spread_bps:
            return

        # Long sniper trigger: strong positive OFI + heavy bid book imbalance + upward microprice lead
        if (
            ms.ofi_zscore >= self.entry_ofi_z
            and ms.obi_l1 >= self.entry_obi_min
            and ms.microprice_div_bps >= 0.18
            and pos_qty + self.order_qty <= self.max_position + 1e-9
        ):
            self.ioc_limit(self.symbol, self.order_qty, tick.ask * 1.0001, tag="ofi-long-snipe")
            self.last_order_tick = self.tick_counter

        # Short sniper trigger: strong negative OFI + heavy ask book imbalance + downward microprice lead
        elif (
            ms.ofi_zscore <= -self.entry_ofi_z
            and ms.obi_l1 <= -self.entry_obi_min
            and ms.microprice_div_bps <= -0.18
            and pos_qty - self.order_qty >= -self.max_position - 1e-9
        ):
            self.ioc_limit(self.symbol, -self.order_qty, tick.bid * 0.9999, tag="ofi-short-snipe")
            self.last_order_tick = self.tick_counter
