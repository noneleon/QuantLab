use quantlab_core::{OrderRequest, OrderSide, PortfolioSnapshot, RiskConfig};

#[derive(Debug, Clone)]
pub struct RiskDecision {
    pub approved: bool,
    pub reason: Option<String>,
}

impl RiskDecision {
    pub fn allow() -> Self {
        Self {
            approved: true,
            reason: None,
        }
    }

    pub fn reject(reason: impl Into<String>) -> Self {
        Self {
            approved: false,
            reason: Some(reason.into()),
        }
    }
}

/// Centralized pre-trade risk gate enforced outside strategy code.
pub struct RiskGate {
    pub config: RiskConfig,
    pub peak_equity: f64,
}

impl RiskGate {
    pub fn new(config: RiskConfig, initial_equity: f64) -> Self {
        Self {
            config,
            peak_equity: initial_equity.max(1.0),
        }
    }

    pub fn update_equity(&mut self, equity: f64) {
        if equity > self.peak_equity {
            self.peak_equity = equity;
        }
    }

    pub fn current_drawdown_pct(&self, equity: f64) -> f64 {
        if self.peak_equity <= 0.0 {
            return 0.0;
        }
        ((self.peak_equity - equity) / self.peak_equity * 100.0).max(0.0)
    }

    pub fn check_order(
        &self,
        req: &OrderRequest,
        ref_price: f64,
        portfolio: &PortfolioSnapshot,
    ) -> RiskDecision {
        if self.config.kill_switch_active {
            return RiskDecision::reject("KILL SWITCH ACTIVE — all new orders blocked");
        }
        if !req.quantity.is_finite() || req.quantity <= 0.0 {
            return RiskDecision::reject("Order quantity must be positive and finite");
        }
        if req.quantity > self.config.max_order_qty {
            return RiskDecision::reject(format!(
                "Order qty {:.4} exceeds max_order_qty {:.4}",
                req.quantity, self.config.max_order_qty
            ));
        }

        let price = req.limit_price.or(req.stop_price).unwrap_or(ref_price);
        if !price.is_finite() || price <= 0.0 {
            return RiskDecision::reject("Reference/order price unavailable or invalid");
        }

        let notional = req.quantity * price;
        if notional > self.config.max_order_notional {
            return RiskDecision::reject(format!(
                "Order notional ${notional:.2} exceeds max_order_notional ${:.2}",
                self.config.max_order_notional
            ));
        }

        if let Some(limit) = req.limit_price {
            if ref_price > 0.0 {
                let bps = ((limit - ref_price).abs() / ref_price) * 10_000.0;
                if bps > self.config.fat_finger_bps {
                    return RiskDecision::reject(format!(
                        "Limit price {limit:.4} deviates {bps:.1} bps from ref {ref_price:.4} (max {:.1} bps)",
                        self.config.fat_finger_bps
                    ));
                }
            }
        }

        let dd = self.current_drawdown_pct(portfolio.equity);
        if dd >= self.config.max_drawdown_pct {
            // Allow risk-reducing liquidation orders even when drawdown limit is breached.
            let current_qty = portfolio
                .positions
                .get(&req.symbol.to_uppercase())
                .map(|p| p.quantity)
                .unwrap_or(0.0);
            let is_reducing = match req.side {
                OrderSide::Buy => current_qty < 0.0 && req.quantity <= current_qty.abs() + 1e-6,
                OrderSide::Sell => current_qty > 0.0 && req.quantity <= current_qty + 1e-6,
            };
            if !is_reducing {
                return RiskDecision::reject(format!(
                    "Max drawdown circuit breaker triggered ({dd:.2}% >= {:.2}%)",
                    self.config.max_drawdown_pct
                ));
            }
        }

        if portfolio.equity > 0.0 {
            let sym = req.symbol.to_uppercase();
            let current_qty = portfolio
                .positions
                .get(&sym)
                .map(|p| p.quantity)
                .unwrap_or(0.0);
            let signed_delta = match req.side {
                OrderSide::Buy => req.quantity,
                OrderSide::Sell => -req.quantity,
            };
            let new_qty = current_qty + signed_delta;
            // Always allow reducing exposure
            if new_qty.abs() > current_qty.abs() {
                let projected_weight = (new_qty.abs() * ref_price) / portfolio.equity;
                if projected_weight > self.config.max_position_weight + 1e-6 {
                    return RiskDecision::reject(format!(
                        "Projected position weight {projected_weight:.2}x exceeds max_position_weight {:.2}x",
                        self.config.max_position_weight
                    ));
                }
            }
        }

        RiskDecision::allow()
    }
}
