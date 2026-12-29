from quantlab import QCAlgorithm, Resolution


class DynamicUniverseCalendarRotation(QCAlgorithm):
    """Cross-sectional rotation combining ExchangeCalendar scheduling, dynamic universe
    selection, and rolling history() lookbacks with identical backtest/live parity."""

    def initialize(self):
        self.top_n = int(self.get_parameter("top_n", 2))
        self.lookback = int(self.get_parameter("lookback_bars", 10))
        self.min_dollar_volume = float(self.get_parameter("min_dollar_volume", 1000.0))
        self.target_gross = float(self.get_parameter("target_gross", 0.90))
        self.active_symbols = []

        self.set_calendar("nyse")
        self.add_universe(
            self.select_coarse_universe,
            lookback_bars=max(2, self.lookback),
            top_n=max(1, self.top_n),
            min_dollar_volume=self.min_dollar_volume,
        )
        self.schedule.on(
            self.date_rules.week_start(),
            self.time_rules.after_market_open(5),
            self.on_weekly_rebalance,
            name="weekly_rebalance",
        )

    def select_coarse_universe(self, candidates):
        eligible = [
            c
            for c in candidates
            if float(c.get("avg_dollar_volume", 0.0)) >= self.min_dollar_volume
        ]
        eligible.sort(
            key=lambda c: float(c.get("avg_dollar_volume", 0.0)), reverse=True
        )
        return [c["symbol"] for c in eligible[: max(1, self.top_n)]]

    def on_securities_changed(self, added, removed):
        for sym in removed:
            if sym in self.active_symbols:
                self.active_symbols.remove(sym)
            self.liquidate(sym, tag="universe-exit")
        for sym in added:
            if sym not in self.active_symbols:
                self.active_symbols.append(sym)
        if added or removed:
            self.log(f"Universe updated: +{added} -{removed}")

    def on_weekly_rebalance(self):
        if not self.active_symbols:
            return
        scores = {}
        for sym in self.active_symbols:
            hist = self.history(sym, max(3, self.lookback), Resolution.DAILY)
            if len(hist) >= 2:
                first_close = float(hist[0]["close"])
                last_close = float(hist[-1]["close"])
                if first_close > 0:
                    scores[sym] = (last_close - first_close) / first_close
        positive = [s for s, mom in scores.items() if mom > 0.0]
        if not positive:
            self.liquidate(tag="cash-defensive")
            return
        weight = self.target_gross / float(len(positive))
        targets = {s: weight for s in positive}
        self.rebalance_portfolio(targets, tag="weekly-mom-rot")

    def on_bar(self, bar):
        # Trading logic runs inside scheduled weekly_rebalance callback.
        pass
