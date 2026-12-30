use quantlab_core::{
    AlgoOrderSpec, AlgoParams, AutoHedgeConfig, AutoHedgeExecutionStyle, AutoHedgeMode,
    ChildUrgency, OrderRequest, OrderSide, OrderType, PortfolioSnapshot, TimeInForce,
};

pub const AUTO_HEDGE_TAG: &str = "[AUTO_HEDGE]";

#[derive(Debug, Clone)]
pub enum AutoHedgeAction {
    MarketOrder(OrderRequest),
    TwapAlgo(AlgoOrderSpec),
}

/// Autonomous Delta/Beta deadband hedger routed strictly through `RiskGate`.
/// Shared deterministically between `run_backtest_stream` and `run_unified_session`.
#[derive(Debug, Clone)]
pub struct AutoHedger {
    pub config: AutoHedgeConfig,
    pub last_hedge_ts_ns: Option<i64>,
    pub hedge_count: u64,
}

impl AutoHedger {
    pub fn new(config: AutoHedgeConfig) -> Self {
        Self {
            config,
            last_hedge_ts_ns: None,
            hedge_count: 0,
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.config.mode != AutoHedgeMode::Disabled && !self.config.hedge_symbol.trim().is_empty()
    }

    /// Evaluates current portfolio option Delta and/or equity Beta against configured deadbands.
    /// Returns an `[AUTO_HEDGE]` order or TWAP parent algo spec when residual exposure breaches tolerance.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate(
        &mut self,
        ts_ns: i64,
        portfolio: &PortfolioSnapshot,
        hedge_price: f64,
        hedge_multiplier: f64,
        hedge_beta: f64,
        portfolio_beta: f64,
        lot_size: f64,
        min_order_qty: f64,
        pending_hedge_qty: f64,
    ) -> Option<AutoHedgeAction> {
        if !self.is_enabled() {
            return None;
        }
        if !hedge_price.is_finite() || hedge_price <= 0.0 || !portfolio.equity.is_finite() {
            return None;
        }
        let mult = hedge_multiplier.max(1e-9);
        let h_beta = if hedge_beta.is_finite() && hedge_beta.abs() > 1e-4 {
            hedge_beta
        } else {
            1.0
        };
        if let Some(prev_ts) = self.last_hedge_ts_ns {
            let cooldown_ns =
                (self.config.min_hedge_interval_secs as i64).saturating_mul(1_000_000_000);
            if ts_ns.saturating_sub(prev_ts) < cooldown_ns {
                return None;
            }
        }

        let unit_dollar = hedge_price * mult;
        let delta_usd = portfolio.portfolio_greeks.net_delta_dollars;
        let raw_target_qty = match self.config.mode {
            AutoHedgeMode::Disabled => return None,
            AutoHedgeMode::DeltaNeutral => {
                if delta_usd.abs() <= self.config.delta_tolerance.max(0.0) {
                    return None;
                }
                -delta_usd / unit_dollar
            }
            AutoHedgeMode::BetaNeutral => {
                if portfolio_beta.abs() <= self.config.beta_tolerance.max(0.0) {
                    return None;
                }
                -(portfolio_beta * portfolio.equity) / (unit_dollar * h_beta)
            }
            AutoHedgeMode::DeltaAndBeta => {
                let need_d = delta_usd.abs() > self.config.delta_tolerance.max(0.0);
                let need_b = portfolio_beta.abs() > self.config.beta_tolerance.max(0.0);
                if !need_d && !need_b {
                    return None;
                }
                let q_delta = if need_d {
                    -delta_usd / unit_dollar
                } else {
                    0.0
                };
                let q_beta = if need_b {
                    -(portfolio_beta * portfolio.equity) / (unit_dollar * h_beta)
                } else {
                    0.0
                };
                // Avoid double-counting when hedge_symbol delta overlaps with equity beta exposure.
                if need_d && need_b && q_delta.signum() == q_beta.signum() {
                    if q_delta.abs() >= q_beta.abs() {
                        q_delta
                    } else {
                        q_beta
                    }
                } else {
                    q_delta + q_beta
                }
            }
        };

        let target_delta_qty = raw_target_qty - pending_hedge_qty;
        let side = if target_delta_qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut qty = target_delta_qty.abs();
        if lot_size > 0.0 && lot_size.is_finite() {
            qty = (qty / lot_size).round() * lot_size;
        }
        let min_q = min_order_qty.max(lot_size.max(1e-6));
        if !qty.is_finite() || qty + 1e-12 < min_q {
            return None;
        }

        let sym = self.config.hedge_symbol.trim().to_uppercase();
        self.last_hedge_ts_ns = Some(ts_ns);
        self.hedge_count = self.hedge_count.saturating_add(1);

        match &self.config.execution_style {
            AutoHedgeExecutionStyle::Market => {
                let mut req = OrderRequest::simple(sym, side, OrderType::Market, qty);
                req.time_in_force = TimeInForce::Ioc;
                req.tag = AUTO_HEDGE_TAG.to_string();
                Some(AutoHedgeAction::MarketOrder(req))
            }
            AutoHedgeExecutionStyle::TwapSlice {
                duration_secs,
                slice_count,
            } => Some(AutoHedgeAction::TwapAlgo(AlgoOrderSpec {
                parent_id: None,
                symbol: sym,
                side,
                total_quantity: qty,
                limit_price: None,
                params: AlgoParams::Twap {
                    duration_secs: (*duration_secs).max(1),
                    slice_count: (*slice_count).max(1),
                    jitter_pct: 0.0,
                    urgency: ChildUrgency::MidpointOrTouchPeg,
                },
                seed: None,
                venue: None,
                tag: AUTO_HEDGE_TAG.to_string(),
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{PortfolioGreeks, Position};
    use std::collections::BTreeMap;

    #[test]
    fn auto_hedger_enforces_delta_and_beta_deadbands_and_cooldown() {
        let mut hedger = AutoHedger::new(AutoHedgeConfig {
            mode: AutoHedgeMode::DeltaNeutral,
            hedge_symbol: "SPY".into(),
            delta_tolerance: 5_000.0,
            beta_tolerance: 0.15,
            min_hedge_interval_secs: 30,
            execution_style: AutoHedgeExecutionStyle::Market,
        });

        let mut pf = PortfolioSnapshot {
            ts_ns: 100_000_000_000,
            cash: 100_000.0,
            equity: 100_000.0,
            holdings_value: 0.0,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
            total_fees: 0.0,
            positions: BTreeMap::new(),
            initial_margin_req: 0.0,
            maintenance_margin_req: 0.0,
            free_margin: 100_000.0,
            margin_call: false,
            total_carry_cost: 0.0,
            total_dividend_cash: 0.0,
            total_funding_cash: 0.0,
            base_currency: "USD".into(),
            cash_balances: BTreeMap::new(),
            portfolio_greeks: PortfolioGreeks {
                net_delta_dollars: 3_000.0, // inside 5_000 deadband
                ..Default::default()
            },
            stress_margin_req: 0.0,
            unsettled_cash: 0.0,
            day_trades_5d: 0,
            pdt_flagged: false,
            reg_t_margin_call: false,
            dividend_receivable: 0.0,
            short_term_realized_gains: 0.0,
            long_term_realized_gains: 0.0,
            disallowed_wash_sale_loss: 0.0,
            tax_lot_method: quantlab_core::TaxLotMethod::AverageCost,
            var_95_pct: 0.0,
            var_99_pct: 0.0,
            cvar_99_pct: 0.0,
            portfolio_beta: 0.0,
        };

        assert!(hedger
            .evaluate(100_000_000_000, &pf, 500.0, 1.0, 1.0, 0.0, 1.0, 1.0, 0.0)
            .is_none());

        // Breach +$25,000 delta -> Sell 50 SPY at $500.
        pf.portfolio_greeks.net_delta_dollars = 25_000.0;
        // If -50.0 is already in-flight, AutoHedger must suppress duplicate hedge submission.
        assert!(hedger
            .evaluate(100_000_000_000, &pf, 500.0, 1.0, 1.0, 0.0, 1.0, 1.0, -50.0)
            .is_none());
        let act = hedger
            .evaluate(100_000_000_000, &pf, 500.0, 1.0, 1.0, 0.0, 1.0, 1.0, 0.0)
            .expect("expected delta hedge");
        match act {
            AutoHedgeAction::MarketOrder(ord) => {
                assert_eq!(ord.symbol, "SPY");
                assert_eq!(ord.side, OrderSide::Sell);
                assert!((ord.quantity - 50.0).abs() < 1e-6);
                assert_eq!(ord.tag, AUTO_HEDGE_TAG);
            }
            _ => panic!("expected MarketOrder"),
        }
        // Cooldown prevents immediate re-fire.
        assert!(hedger
            .evaluate(110_000_000_000, &pf, 500.0, 1.0, 1.0, 0.0, 1.0, 1.0, 0.0)
            .is_none());

        // BetaNeutral hedge mode emits TWAP parent slice when configured.
        let mut beta_hedger = AutoHedger::new(AutoHedgeConfig {
            mode: AutoHedgeMode::BetaNeutral,
            hedge_symbol: "SPY".into(),
            delta_tolerance: 1_000.0,
            beta_tolerance: 0.15,
            min_hedge_interval_secs: 0,
            execution_style: AutoHedgeExecutionStyle::TwapSlice {
                duration_secs: 120,
                slice_count: 4,
            },
        });
        pf.positions.insert(
            "AAPL".into(),
            Position {
                symbol: "AAPL".into(),
                quantity: 200.0,
                avg_cost: 200.0,
                market_price: 200.0,
                unrealized_pnl: 0.0,
                realized_pnl: 0.0,
                market_value: 40_000.0,
            },
        );
        match beta_hedger
            .evaluate(200_000_000_000, &pf, 500.0, 1.0, 1.0, 0.8, 1.0, 1.0, 0.0)
            .expect("expected beta TWAP hedge")
        {
            AutoHedgeAction::TwapAlgo(spec) => {
                assert_eq!(spec.side, OrderSide::Sell);
                assert!((spec.total_quantity - 160.0).abs() < 1e-6);
                assert_eq!(spec.tag, AUTO_HEDGE_TAG);
            }
            _ => panic!("expected TwapAlgo"),
        }
    }
}
