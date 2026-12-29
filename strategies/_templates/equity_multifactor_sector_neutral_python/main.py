from quantlab import QCAlgorithm


class EquityMultiFactorSectorNeutralAlgo(QCAlgorithm):
    """Cross-sectional multi-factor equity strategy using PIT fundamentals & L/S optimization."""

    def initialize(self) -> None:
        self.set_calendar("nyse")
        self.lookback = int(self.get_parameter("lookback_bars", 20))
        self.rebalance_every = int(self.get_parameter("rebalance_interval", 10))
        self.gross_lev = float(self.get_parameter("gross_leverage", 1.6))
        self.max_weight = float(self.get_parameter("max_weight", 0.65))
        self.universe = ["SPY", "AAPL", "MSFT"]
        self.bar_count = 0
        self.last_rebal_ts = -1

    def on_data(self, data) -> None:
        if data.bar is None:
            return
        bar = data.bar
        ts = int(bar["ts_ns"] if isinstance(bar, dict) else bar.ts_ns)
        if ts == self.last_rebal_ts:
            return
        self.bar_count += 1
        if self.bar_count < self.lookback + 2 or self.bar_count % self.rebalance_every != 0:
            return

        alphas: dict[str, float] = {}
        for sym in self.universe:
            hist = self.history(sym, self.lookback, "daily")
            if len(hist) < max(5, self.lookback // 2):
                continue
            p0 = float(hist[0]["close"])
            p1 = float(hist[-1]["close"])
            mom = (p1 / p0 - 1.0) if p0 > 0 else 0.0

            # Blend PIT Value/Quality/PEAD signals when available without look-ahead bias
            fund = self.fundamental(sym)
            earn = self.earnings(sym)
            value_score = 0.0
            if fund is not None:
                pe = fund.get("pe_ratio")
                roe = fund.get("roe")
                if pe is not None and float(pe) > 0:
                    value_score += 1.0 / float(pe)
                if roe is not None:
                    value_score += 0.1 * float(roe)
            pead = float(earn["last_surprise_pct"]) * 0.002 if earn.get("last_surprise_pct") is not None else 0.0
            alphas[sym] = mom + value_score + pead

        if len(alphas) >= 2:
            weights = self.optimize_equity_basket(
                alphas,
                mandate="dollar_neutral_long_short",
                gross_leverage=self.gross_lev,
                max_weight=self.max_weight,
            )
            eq = max(1.0, float(self.portfolio.equity))
            for sym, target_w in weights.items():
                px = float(self.last_price(sym))
                if px <= 0.0:
                    continue
                cur_qty = float(self.portfolio[sym].Quantity)
                target_qty = round((eq * float(target_w)) / px)
                delta = target_qty - cur_qty
                if abs(delta) >= 1.0:
                    if target_w >= 0.0:
                        self.market_on_open(sym, delta, tag="mf-ls-moo")
                    else:
                        self.market_on_close(sym, delta, tag="mf-ls-moc")
            self.last_rebal_ts = ts
