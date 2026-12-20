"""
Cont-Kukanov-Stoikov OFI + Stoikov Microprice HFT Alpha Market Maker (Python)
- Reads O(1) Rust microstructure signals (`microprice_div_bps`, `obi_l1`, `obi_l5`,
  `ofi_zscore`, `vpin`, `realized_vol_bps`) over the sub-millisecond Python bridge.
- Combines multi-level L1/L5 Order Book Imbalance & OFI alpha lead with FIFO
  queue-preserving Post-Only two-sided quoting (-0.20 bps Maker Rebates) and
  asymmetric adverse-selection protection.
"""

from AlgorithmImports import QCAlgorithm


class OfiMicropriceHftSniper(QCAlgorithm):
    def initialize(self) -> None:
        self.symbol = str(self.get_parameter("symbol", "BTCUSDT")).upper()
        self.quote_qty = float(self.get_parameter("quote_qty", 0.05))
        self.max_position = float(self.get_parameter("max_position", 0.35))
        self.gamma_risk = float(self.get_parameter("gamma_risk", 1.15))
        self.base_hs_bps = float(self.get_parameter("base_half_spread_bps", 0.68))
        self.vol_mult = float(self.get_parameter("vol_spread_mult", 1.55))
        self.obi_guard = float(self.get_parameter("obi_adverse_guard", 0.30))
        self.vpin_widen = float(self.get_parameter("vpin_widen_threshold", 0.52))
        self.vpin_halt = float(self.get_parameter("vpin_halt_threshold", 0.72))
        self.quote_tol_bps = float(self.get_parameter("quote_tol_bps", 0.42))
        self.tick_counter = 0

    def on_tick(self, tick) -> None:
        if tick.symbol != self.symbol:
            return
        self.tick_counter += 1

        ms = self.microstructure(self.symbol)
        if ms.microprice <= 0.0:
            return

        if self.tick_counter % 200 == 0:
            self.plot("HFT Alpha", "OFI_ZScore", ms.ofi_zscore)
            self.plot("HFT Alpha", "VPIN", ms.vpin)

        # 1. VPIN Toxicity Circuit Breaker: pull quotes during informed toxic cascades
        if ms.vpin >= self.vpin_halt:
            self.quote_two_sided(self.symbol, 0.0, 0.0, 0.0, 0.0, self.quote_tol_bps)
            return

        inv = self.portfolio[self.symbol].quantity
        inv_ratio = inv / self.max_position

        # 2. OFI + Multi-Level OBI + Stoikov Microprice Alpha Lead & Inventory Skew
        obi_blend = 0.65 * ms.obi_l1 + 0.35 * ms.obi_l5
        alpha_lead_bps = 1.25 * ms.microprice_div_bps + 0.24 * ms.ofi_zscore + 0.12 * obi_blend
        inv_skew_bps = inv_ratio * self.gamma_risk * (ms.realized_vol_bps + 1.15)
        res_px = ms.microprice * (1.0 + (alpha_lead_bps - inv_skew_bps) / 10000.0)

        # 3. Volatility- & Spread-Adaptive Half-Spread
        hs_bps = max(
            self.base_hs_bps,
            ms.spread_bps * 0.50,
            self.vol_mult * ms.realized_vol_bps,
        )
        if ms.vpin > self.vpin_widen:
            tox_scale = 1.0 + 2.5 * ((ms.vpin - self.vpin_widen) / max(0.05, self.vpin_halt - self.vpin_widen))
            hs_bps *= tox_scale

        raw_bid = res_px * (1.0 - hs_bps / 10000.0)
        raw_ask = res_px * (1.0 + hs_bps / 10000.0)
        bid_px = tick.bid if (tick.ask > 0 and raw_bid >= tick.ask) else raw_bid
        ask_px = tick.ask if (tick.bid > 0 and raw_ask <= tick.bid) else raw_ask

        # 4. Asymmetric Adverse-Selection Shield
        bid_sz = self.quote_qty
        ask_sz = self.quote_qty
        if inv >= self.max_position or ((ms.obi_l1 < -self.obi_guard or ms.ofi_zscore < -1.35) and inv >= 0.0):
            bid_sz = 0.0
        if inv <= -self.max_position or ((ms.obi_l1 > self.obi_guard or ms.ofi_zscore > 1.35) and inv <= 0.0):
            ask_sz = 0.0

        self.quote_two_sided(self.symbol, bid_px, bid_sz, ask_px, ask_sz, self.quote_tol_bps)
