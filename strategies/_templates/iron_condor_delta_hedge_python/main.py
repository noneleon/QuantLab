from AlgorithmImports import QCAlgorithm


class IronCondorDeltaHedgeAlgorithm(QCAlgorithm):
    """Institutional 30-DTE 20-Delta Iron Condor with dynamic underlying Delta hedging."""

    def initialize(self) -> None:
        self.underlying = str(self.get_parameter("symbol", "SPY")).upper()
        self.target_dte = float(self.get_parameter("target_dte", 30))
        self.short_delta = float(self.get_parameter("short_delta", 0.20))
        self.contracts = max(1.0, float(self.get_parameter("contracts", 1)))
        self.hedge_threshold = float(
            self.get_parameter("delta_hedge_threshold_dollars", 2500.0)
        )
        self.entry_sent = False

        # Pre-prune option chain natively in Rust before Python IPC serialization
        self.set_option_filter(
            dte_range=(7.0, 65.0),
            abs_delta_range=(0.05, 0.55),
            max_strikes_around_atm=6,
        )

    def on_option_chain(self, chain: dict) -> None:
        contracts = chain.get("contracts") or []
        spot = float(chain.get("underlying_price") or 0.0)
        ts_ns = int(chain.get("ts_ns") or 0)
        if not contracts or spot <= 0.0:
            return

        # Group contracts by nearest target DTE expiry
        expiries = sorted({int(c["expiry_ymd"]) for c in contracts})
        if not expiries:
            return
        best_exp = min(
            expiries,
            key=lambda exp: abs(
                (
                    (
                        next(
                            int(c["expiry_ts_ns"])
                            for c in contracts
                            if int(c["expiry_ymd"]) == exp
                        )
                        - ts_ns
                    )
                    / 86_400_000_000_000.0
                )
                - self.target_dte
            ),
        )
        exp_rows = [c for c in contracts if int(c["expiry_ymd"]) == best_exp]
        calls = sorted(
            [c for c in exp_rows if c.get("right") == "call"],
            key=lambda c: float(c["strike"]),
        )
        puts = sorted(
            [c for c in exp_rows if c.get("right") == "put"],
            key=lambda c: float(c["strike"]),
        )

        if not self.entry_sent and len(calls) >= 2 and len(puts) >= 2:
            short_put_candidates = puts[1:]
            short_call_candidates = calls[:-1]
            short_put = min(
                short_put_candidates,
                key=lambda c: abs(
                    abs(float((c.get("greeks") or {}).get("delta", 0.0)))
                    - self.short_delta
                ),
            )
            short_call = min(
                short_call_candidates,
                key=lambda c: abs(
                    abs(float((c.get("greeks") or {}).get("delta", 0.0)))
                    - self.short_delta
                ),
            )
            sp_idx = puts.index(short_put)
            sc_idx = calls.index(short_call)
            if sp_idx > 0 and sc_idx + 1 < len(calls):
                long_put = puts[sp_idx - 1]
                long_call = calls[sc_idx + 1]
                self.iron_condor(
                    underlying=self.underlying,
                    long_put=long_put["symbol"],
                    short_put=short_put["symbol"],
                    short_call=short_call["symbol"],
                    long_call=long_call["symbol"],
                    quantity=self.contracts,
                    min_credit=0.05,
                    tag="ic-entry",
                )
                self.entry_sent = True
                self.log(
                    f"Submitted Iron Condor {best_exp}: "
                    f"P {long_put['strike']:.0f}/{short_put['strike']:.0f} "
                    f"C {short_call['strike']:.0f}/{long_call['strike']:.0f}"
                )

        # Monitor portfolio dollar Delta and hedge underlying when threshold is breached
        net_delta_d = self.portfolio.delta(self.underlying)
        self.plot("Greeks", "net_delta_usd", net_delta_d)
        self.plot("Greeks", "stress_margin_usd", self.portfolio.stress_margin_req)
        if abs(net_delta_d) > self.hedge_threshold:
            hedge_shares = round(-net_delta_d / spot)
            if abs(hedge_shares) >= 1:
                self.market_order(self.underlying, float(hedge_shares), tag="delta-hedge")
