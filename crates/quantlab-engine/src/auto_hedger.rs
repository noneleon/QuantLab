use quantlab_core::{
    enrich_option_chain, AlgoOrderSpec, AlgoParams, AutoHedgeConfig, AutoHedgeExecutionStyle,
    AutoHedgeMode, ChildUrgency, OptionChainSnapshot, OptionContractQuote, OrderRequest, OrderSide,
    OrderType, PortfolioSnapshot, SymbolPropertiesRegistry, TimeInForce,
};
use std::collections::HashMap;

pub const AUTO_HEDGE_TAG: &str = "[AUTO_HEDGE]";
const NS_PER_DAY: f64 = 86_400_000_000_000.0;

#[derive(Debug, Clone)]
pub enum AutoHedgeAction {
    MarketOrder(OrderRequest),
    TwapAlgo(AlgoOrderSpec),
    MultiLegOrders(Vec<OrderRequest>),
    MultiLegTwap(Vec<AlgoOrderSpec>),
}

/// Autonomous Delta / Beta / Gamma / Vega deadband hedger routed strictly through `RiskGate`.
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

    /// Evaluates linear single-instrument (`DeltaNeutral`, `BetaNeutral`, `DeltaAndBeta`) hedging,
    /// delegating to `evaluate_with_chain` without an option chain.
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
        let mut pending = HashMap::new();
        if pending_hedge_qty.abs() > 1e-12 {
            pending.insert(
                self.config.hedge_symbol.trim().to_uppercase(),
                pending_hedge_qty,
            );
        }
        let default_syms = SymbolPropertiesRegistry::default();
        self.evaluate_with_chain(
            ts_ns,
            portfolio,
            hedge_price,
            hedge_multiplier,
            hedge_beta,
            portfolio_beta,
            lot_size,
            min_order_qty,
            &pending,
            None,
            &default_syms,
        )
    }

    /// Evaluates linear (`DeltaNeutral`, `BetaNeutral`, `DeltaAndBeta`) or multi-instrument
    /// option-with-option + spot (`DeltaGamma`, `DeltaVega`, `DeltaGammaVega`) hedging.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_with_chain(
        &mut self,
        ts_ns: i64,
        portfolio: &PortfolioSnapshot,
        hedge_price: f64,
        hedge_multiplier: f64,
        hedge_beta: f64,
        portfolio_beta: f64,
        lot_size: f64,
        min_order_qty: f64,
        pending_hedge_by_symbol: &HashMap<String, f64>,
        option_chain: Option<&OptionChainSnapshot>,
        symbols: &SymbolPropertiesRegistry,
    ) -> Option<AutoHedgeAction> {
        if !self.is_enabled() {
            return None;
        }
        if !hedge_price.is_finite() || hedge_price <= 0.0 || !portfolio.equity.is_finite() {
            return None;
        }
        if let Some(prev_ts) = self.last_hedge_ts_ns {
            let cooldown_ns =
                (self.config.min_hedge_interval_secs as i64).saturating_mul(1_000_000_000);
            if ts_ns.saturating_sub(prev_ts) < cooldown_ns {
                return None;
            }
        }

        let sym = self.config.hedge_symbol.trim().to_uppercase();
        let mult = hedge_multiplier.max(1e-9);
        let h_props = symbols.resolve(&sym);
        let h_fx = h_props.fx_rate_to_base.max(1e-12);
        let unit_dollar = hedge_price * mult * h_fx;
        let h_beta = if hedge_beta.is_finite() && hedge_beta.abs() > 1e-4 {
            hedge_beta
        } else {
            1.0
        };
        let pending_spot = pending_hedge_by_symbol.get(&sym).copied().unwrap_or(0.0);

        let delta_usd = portfolio.portfolio_greeks.net_delta_dollars;
        let gamma_usd = portfolio.portfolio_greeks.net_gamma_1pct_dollars;
        let vega_usd = portfolio.portfolio_greeks.net_vega_1vol_dollars;

        let delta_tol = self.config.delta_tolerance.max(0.0);
        let gamma_tol = self.config.gamma_tolerance.max(0.0);
        let vega_tol = self.config.vega_tolerance.max(0.0);

        let mut planned_legs: Vec<(String, OrderSide, f64)> = Vec::new();

        match self.config.mode {
            AutoHedgeMode::Disabled => return None,
            AutoHedgeMode::DeltaNeutral
            | AutoHedgeMode::BetaNeutral
            | AutoHedgeMode::DeltaAndBeta => {
                let raw_target_qty = match self.config.mode {
                    AutoHedgeMode::DeltaNeutral => {
                        if delta_usd.abs() <= delta_tol {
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
                        let need_d = delta_usd.abs() > delta_tol;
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
                    _ => unreachable!(),
                };
                let q_exec =
                    quantize_signed_qty(raw_target_qty - pending_spot, lot_size, min_order_qty);
                if q_exec.abs() > 0.0 {
                    planned_legs.push((
                        sym,
                        if q_exec > 0.0 {
                            OrderSide::Buy
                        } else {
                            OrderSide::Sell
                        },
                        q_exec.abs(),
                    ));
                }
            }
            AutoHedgeMode::DeltaGamma => {
                let need_d = delta_usd.abs() > delta_tol;
                let need_g = gamma_usd.abs() > gamma_tol;
                if !need_d && !need_g {
                    return None;
                }
                let mut residual_delta_usd = delta_usd;
                if need_g {
                    if let Some(chain) = option_chain {
                        let (opt1_opt, _) =
                            self.select_benchmark_options(chain, ts_ns, hedge_price);
                        if let Some(opt1) = opt1_opt {
                            let (d1, g1, _) = option_contract_dollar_greeks(&opt1, chain, symbols);
                            if g1.abs() > 1e-6 {
                                let opt_sym = opt1.symbol.to_uppercase();
                                let pend_opt = pending_hedge_by_symbol
                                    .get(&opt_sym)
                                    .copied()
                                    .unwrap_or(0.0);
                                let o_props = symbols.resolve(&opt_sym);
                                let raw_opt = -gamma_usd / g1;
                                let exec_opt = quantize_signed_qty(
                                    raw_opt - pend_opt,
                                    o_props.lot_size,
                                    o_props.min_order_qty,
                                );
                                residual_delta_usd += (pend_opt + exec_opt) * d1;
                                if exec_opt.abs() > 0.0 {
                                    planned_legs.push((
                                        opt_sym,
                                        if exec_opt > 0.0 {
                                            OrderSide::Buy
                                        } else {
                                            OrderSide::Sell
                                        },
                                        exec_opt.abs(),
                                    ));
                                }
                            }
                        }
                    }
                }
                if residual_delta_usd.abs() > delta_tol || !planned_legs.is_empty() {
                    let raw_spot = -residual_delta_usd / unit_dollar;
                    let exec_spot =
                        quantize_signed_qty(raw_spot - pending_spot, lot_size, min_order_qty);
                    if exec_spot.abs() > 0.0 {
                        planned_legs.push((
                            sym,
                            if exec_spot > 0.0 {
                                OrderSide::Buy
                            } else {
                                OrderSide::Sell
                            },
                            exec_spot.abs(),
                        ));
                    }
                }
            }
            AutoHedgeMode::DeltaVega => {
                let need_d = delta_usd.abs() > delta_tol;
                let need_v = vega_usd.abs() > vega_tol;
                if !need_d && !need_v {
                    return None;
                }
                let mut residual_delta_usd = delta_usd;
                if need_v {
                    if let Some(chain) = option_chain {
                        let (opt1_opt, _) =
                            self.select_benchmark_options(chain, ts_ns, hedge_price);
                        if let Some(opt1) = opt1_opt {
                            let (d1, _, v1) = option_contract_dollar_greeks(&opt1, chain, symbols);
                            if v1.abs() > 1e-6 {
                                let opt_sym = opt1.symbol.to_uppercase();
                                let pend_opt = pending_hedge_by_symbol
                                    .get(&opt_sym)
                                    .copied()
                                    .unwrap_or(0.0);
                                let o_props = symbols.resolve(&opt_sym);
                                let raw_opt = -vega_usd / v1;
                                let exec_opt = quantize_signed_qty(
                                    raw_opt - pend_opt,
                                    o_props.lot_size,
                                    o_props.min_order_qty,
                                );
                                residual_delta_usd += (pend_opt + exec_opt) * d1;
                                if exec_opt.abs() > 0.0 {
                                    planned_legs.push((
                                        opt_sym,
                                        if exec_opt > 0.0 {
                                            OrderSide::Buy
                                        } else {
                                            OrderSide::Sell
                                        },
                                        exec_opt.abs(),
                                    ));
                                }
                            }
                        }
                    }
                }
                if residual_delta_usd.abs() > delta_tol || !planned_legs.is_empty() {
                    let raw_spot = -residual_delta_usd / unit_dollar;
                    let exec_spot =
                        quantize_signed_qty(raw_spot - pending_spot, lot_size, min_order_qty);
                    if exec_spot.abs() > 0.0 {
                        planned_legs.push((
                            sym,
                            if exec_spot > 0.0 {
                                OrderSide::Buy
                            } else {
                                OrderSide::Sell
                            },
                            exec_spot.abs(),
                        ));
                    }
                }
            }
            AutoHedgeMode::DeltaGammaVega => {
                let need_d = delta_usd.abs() > delta_tol;
                let need_g = gamma_usd.abs() > gamma_tol;
                let need_v = vega_usd.abs() > vega_tol;
                if !need_d && !need_g && !need_v {
                    return None;
                }
                let mut residual_delta_usd = delta_usd;
                if need_g || need_v {
                    if let Some(chain) = option_chain {
                        let (opt1_opt, opt2_opt) =
                            self.select_benchmark_options(chain, ts_ns, hedge_price);
                        match (opt1_opt, opt2_opt) {
                            (Some(opt1), Some(opt2)) => {
                                let (d1, g1, v1) =
                                    option_contract_dollar_greeks(&opt1, chain, symbols);
                                let (d2, g2, v2) =
                                    option_contract_dollar_greeks(&opt2, chain, symbols);
                                let (raw_q1, raw_q2) =
                                    solve_tikhonov_2x2(g1, g2, v1, v2, -gamma_usd, -vega_usd);
                                for (opt, d_i, raw_q) in [(&opt1, d1, raw_q1), (&opt2, d2, raw_q2)]
                                {
                                    let opt_sym = opt.symbol.to_uppercase();
                                    let pend_opt = pending_hedge_by_symbol
                                        .get(&opt_sym)
                                        .copied()
                                        .unwrap_or(0.0);
                                    let o_props = symbols.resolve(&opt_sym);
                                    let exec_opt = quantize_signed_qty(
                                        raw_q - pend_opt,
                                        o_props.lot_size,
                                        o_props.min_order_qty,
                                    );
                                    residual_delta_usd += (pend_opt + exec_opt) * d_i;
                                    if exec_opt.abs() > 0.0 {
                                        planned_legs.push((
                                            opt_sym,
                                            if exec_opt > 0.0 {
                                                OrderSide::Buy
                                            } else {
                                                OrderSide::Sell
                                            },
                                            exec_opt.abs(),
                                        ));
                                    }
                                }
                            }
                            (Some(opt1), None) => {
                                let (d1, g1, v1) =
                                    option_contract_dollar_greeks(&opt1, chain, symbols);
                                let denom = g1 * g1 + v1 * v1;
                                if denom > 1e-8 {
                                    let raw_q1 = -(g1 * gamma_usd + v1 * vega_usd) / denom;
                                    let opt_sym = opt1.symbol.to_uppercase();
                                    let pend_opt = pending_hedge_by_symbol
                                        .get(&opt_sym)
                                        .copied()
                                        .unwrap_or(0.0);
                                    let o_props = symbols.resolve(&opt_sym);
                                    let exec_opt = quantize_signed_qty(
                                        raw_q1 - pend_opt,
                                        o_props.lot_size,
                                        o_props.min_order_qty,
                                    );
                                    residual_delta_usd += (pend_opt + exec_opt) * d1;
                                    if exec_opt.abs() > 0.0 {
                                        planned_legs.push((
                                            opt_sym,
                                            if exec_opt > 0.0 {
                                                OrderSide::Buy
                                            } else {
                                                OrderSide::Sell
                                            },
                                            exec_opt.abs(),
                                        ));
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
                if residual_delta_usd.abs() > delta_tol || !planned_legs.is_empty() {
                    let raw_spot = -residual_delta_usd / unit_dollar;
                    let exec_spot =
                        quantize_signed_qty(raw_spot - pending_spot, lot_size, min_order_qty);
                    if exec_spot.abs() > 0.0 {
                        planned_legs.push((
                            sym,
                            if exec_spot > 0.0 {
                                OrderSide::Buy
                            } else {
                                OrderSide::Sell
                            },
                            exec_spot.abs(),
                        ));
                    }
                }
            }
        }

        if planned_legs.is_empty() {
            return None;
        }

        self.last_hedge_ts_ns = Some(ts_ns);
        self.hedge_count = self.hedge_count.saturating_add(1);
        Some(build_hedge_action(
            planned_legs,
            &self.config.execution_style,
        ))
    }

    fn select_benchmark_options(
        &self,
        chain: &OptionChainSnapshot,
        ts_ns: i64,
        fallback_spot: f64,
    ) -> (Option<OptionContractQuote>, Option<OptionContractQuote>) {
        let enriched = enrich_option_chain(chain);
        let spot = if enriched.underlying_price > 0.0 {
            enriched.underlying_price
        } else {
            fallback_spot.max(1e-6)
        };
        let (dte_min, dte_max) = self.config.target_option_dte_range;
        let max_spread = if self.config.max_option_spread_pct > 0.0 {
            self.config.max_option_spread_pct
        } else {
            0.25
        };

        let is_valid_quote = |c: &OptionContractQuote, strict_window: bool| -> bool {
            let dte = (c.expiry_ts_ns - ts_ns) as f64 / NS_PER_DAY;
            if dte <= 0.25 || c.mid() <= 1e-4 || c.strike <= 0.0 {
                return false;
            }
            let Some(g) = c.greeks else {
                return false;
            };
            if g.gamma <= 1e-9 || g.vega_per_vol_pt <= 1e-9 {
                return false;
            }
            if strict_window {
                if dte < dte_min as f64 || dte > dte_max as f64 {
                    return false;
                }
                if c.bid > 0.0 && c.ask >= c.bid {
                    let spread_pct = (c.ask - c.bid) / c.mid().max(1e-8);
                    if spread_pct > max_spread {
                        return false;
                    }
                }
            }
            true
        };

        let mut pool: Vec<OptionContractQuote> = enriched
            .contracts
            .iter()
            .filter(|c| is_valid_quote(c, true))
            .cloned()
            .collect();
        if pool.is_empty() {
            pool = enriched
                .contracts
                .iter()
                .filter(|c| is_valid_quote(c, false))
                .cloned()
                .collect();
        }
        if pool.is_empty() {
            return (None, None);
        }

        // Primary benchmark option: closest-to-ATM liquid contract.
        pool.sort_by(|a, b| {
            let sa = ((a.strike / spot - 1.0).abs() * 5.0)
                - 0.005 * (a.open_interest + a.volume).ln_1p();
            let sb = ((b.strike / spot - 1.0).abs() * 5.0)
                - 0.005 * (b.open_interest + b.volume).ln_1p();
            sa.total_cmp(&sb)
        });
        let opt1 = pool[0].clone();

        // Secondary benchmark option for simultaneous Gamma+Vega hedging:
        // maximize Gamma/Vega independence (preferring a distinct expiry pillar, or ~25-delta wing).
        let g1 = opt1.greeks.unwrap_or_default();
        let norm1 = (g1.gamma * spot * spot * 0.01)
            .hypot(g1.vega_per_vol_pt)
            .max(1e-9);
        let u1_g = (g1.gamma * spot * spot * 0.01) / norm1;
        let u1_v = g1.vega_per_vol_pt / norm1;

        let mut best_opt2: Option<(f64, OptionContractQuote)> = None;
        // Also search outside the strict front DTE window for a back-month ATM contract so term-structure
        // Gamma-vs-Vega separation is available even when target_option_dte_range is narrow!
        let extended_pool: Vec<&OptionContractQuote> = enriched
            .contracts
            .iter()
            .filter(|c| c.symbol != opt1.symbol && is_valid_quote(c, false))
            .collect();

        for c in extended_pool {
            let moneyness_dist = (c.strike / spot - 1.0).abs();
            if moneyness_dist > 0.35 {
                continue;
            }
            if c.bid > 0.0 && c.ask >= c.bid {
                let spread_pct = (c.ask - c.bid) / c.mid().max(1e-8);
                if spread_pct > max_spread * 1.5 {
                    continue;
                }
            }
            let g2 = c.greeks.unwrap_or_default();
            let norm2 = (g2.gamma * spot * spot * 0.01)
                .hypot(g2.vega_per_vol_pt)
                .max(1e-9);
            let u2_g = (g2.gamma * spot * spot * 0.01) / norm2;
            let u2_v = g2.vega_per_vol_pt / norm2;
            let sin_angle = (u1_g * u2_v - u1_v * u2_g).abs();
            let expiry_bonus = if c.expiry_ymd != opt1.expiry_ymd {
                1.25
            } else {
                1.0
            };
            let liq_weight = 1.0 + 0.02 * (c.open_interest + c.volume).ln_1p();
            let score = sin_angle * expiry_bonus * liq_weight / (1.0 + 2.0 * moneyness_dist);
            if score > 1e-3
                && best_opt2
                    .as_ref()
                    .map(|(bs, _)| score > *bs)
                    .unwrap_or(true)
            {
                best_opt2 = Some((score, c.clone()));
            }
        }

        (Some(opt1), best_opt2.map(|(_, c)| c))
    }
}

fn option_contract_dollar_greeks(
    c: &OptionContractQuote,
    chain: &OptionChainSnapshot,
    symbols: &SymbolPropertiesRegistry,
) -> (f64, f64, f64) {
    let g = c.greeks.unwrap_or_default();
    let spot = chain.underlying_price.max(1e-6);
    let props = symbols.resolve(&c.symbol);
    let fx = props.fx_rate_to_base.max(1e-12);
    let scale = c.multiplier.max(1e-9) * fx;
    let delta_d = scale * g.delta * spot;
    let gamma_1pct_d = scale * g.gamma * spot * spot * 0.01;
    let vega_1vol_d = scale * g.vega_per_vol_pt;
    (delta_d, gamma_1pct_d, vega_1vol_d)
}

fn quantize_signed_qty(raw_qty: f64, lot_size: f64, min_order_qty: f64) -> f64 {
    if !raw_qty.is_finite() || raw_qty.abs() <= 1e-12 {
        return 0.0;
    }
    let sign = raw_qty.signum();
    let mut qty = raw_qty.abs();
    if lot_size > 0.0 && lot_size.is_finite() {
        qty = (qty / lot_size).round() * lot_size;
    }
    let min_q = min_order_qty.max(lot_size.max(1e-6));
    if !qty.is_finite() || qty + 1e-12 < min_q {
        0.0
    } else {
        sign * qty
    }
}

/// Tikhonov-regularized 2x2 linear solver for `[g1, g2; v1, v2] * [q1; q2] = [rhs_g; rhs_v]`.
fn solve_tikhonov_2x2(g1: f64, g2: f64, v1: f64, v2: f64, rhs_g: f64, rhs_v: f64) -> (f64, f64) {
    let sg = g1.hypot(g2).max(1e-9);
    let sv = v1.hypot(v2).max(1e-9);
    let a11 = g1 / sg;
    let a12 = g2 / sg;
    let a21 = v1 / sv;
    let a22 = v2 / sv;
    let b1 = rhs_g / sg;
    let b2 = rhs_v / sv;

    let det_a = a11 * a22 - a12 * a21;
    let lam = if det_a.abs() < 5e-3 { 2e-2 } else { 1e-8 };

    // (A^T A + lam * I) q = A^T b
    let m11 = a11 * a11 + a21 * a21 + lam;
    let m12 = a11 * a12 + a21 * a22;
    let m22 = a12 * a12 + a22 * a22 + lam;
    let r1 = a11 * b1 + a21 * b2;
    let r2 = a12 * b1 + a22 * b2;
    let det_m = m11 * m22 - m12 * m12;
    if det_m.abs() <= 1e-16 || !det_m.is_finite() {
        return (0.0, 0.0);
    }
    let q1 = (m22 * r1 - m12 * r2) / det_m;
    let q2 = (m11 * r2 - m12 * r1) / det_m;
    (
        if q1.is_finite() { q1 } else { 0.0 },
        if q2.is_finite() { q2 } else { 0.0 },
    )
}

fn build_hedge_action(
    legs: Vec<(String, OrderSide, f64)>,
    style: &AutoHedgeExecutionStyle,
) -> AutoHedgeAction {
    match style {
        AutoHedgeExecutionStyle::Market => {
            let mut reqs: Vec<OrderRequest> = legs
                .into_iter()
                .map(|(sym, side, qty)| {
                    let mut req = OrderRequest::simple(sym, side, OrderType::Market, qty);
                    req.time_in_force = TimeInForce::Ioc;
                    req.tag = AUTO_HEDGE_TAG.to_string();
                    req
                })
                .collect();
            if reqs.len() == 1 {
                AutoHedgeAction::MarketOrder(reqs.remove(0))
            } else {
                AutoHedgeAction::MultiLegOrders(reqs)
            }
        }
        AutoHedgeExecutionStyle::TwapSlice {
            duration_secs,
            slice_count,
        } => {
            let mut specs: Vec<AlgoOrderSpec> = legs
                .into_iter()
                .map(|(sym, side, qty)| AlgoOrderSpec {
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
                })
                .collect();
            if specs.len() == 1 {
                AutoHedgeAction::TwapAlgo(specs.remove(0))
            } else {
                AutoHedgeAction::MultiLegTwap(specs)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{
        bsm_price, ExerciseStyle, OptionRight, PortfolioGreeks, Position, SettlementKind,
    };

    fn make_synthetic_two_expiry_chain(ts_ns: i64, spot: f64) -> OptionChainSnapshot {
        let exp_21d = ts_ns + 21 * 86_400_000_000_000;
        let exp_75d = ts_ns + 75 * 86_400_000_000_000;
        let mut contracts = Vec::new();
        for (ymd, exp_ts, t_yr) in [
            (20260717_u32, exp_21d, 21.0 / 365.0),
            (20260918_u32, exp_75d, 75.0 / 365.0),
        ] {
            for strike in [480.0, 490.0, 500.0, 510.0, 520.0] {
                for right in [OptionRight::Call, OptionRight::Put] {
                    let mid = bsm_price(spot, strike, t_yr, 0.045, 0.01, 0.22, right);
                    let suffix = if right == OptionRight::Call { "C" } else { "P" };
                    contracts.push(OptionContractQuote {
                        symbol: format!("SPY-{ymd}-{strike:.0}-{suffix}"),
                        underlying: "SPY".into(),
                        expiry_ymd: ymd,
                        expiry_ts_ns: exp_ts,
                        strike,
                        right,
                        exercise_style: ExerciseStyle::American,
                        settlement: SettlementKind::Physical,
                        multiplier: 100.0,
                        bid: (mid * 0.99).max(0.05),
                        ask: (mid * 1.01).max(0.06),
                        bid_size: 50.0,
                        ask_size: 50.0,
                        volume: 800.0,
                        open_interest: 4_000.0,
                        mark_iv: 0.22,
                        greeks: None,
                    });
                }
            }
        }
        OptionChainSnapshot {
            underlying: "SPY".into(),
            ts_ns,
            underlying_price: spot,
            risk_free_rate: 0.045,
            dividend_yield: 0.01,
            contracts,
        }
    }

    #[test]
    fn auto_hedger_enforces_delta_and_beta_deadbands_and_cooldown() {
        let mut hedger = AutoHedger::new(AutoHedgeConfig {
            mode: AutoHedgeMode::DeltaNeutral,
            hedge_symbol: "SPY".into(),
            delta_tolerance: 5_000.0,
            beta_tolerance: 0.15,
            min_hedge_interval_secs: 30,
            execution_style: AutoHedgeExecutionStyle::Market,
            ..Default::default()
        });

        let mut pf = PortfolioSnapshot {
            ts_ns: 100_000_000_000,
            cash: 100_000.0,
            equity: 100_000.0,
            free_margin: 100_000.0,
            base_currency: "USD".into(),
            portfolio_greeks: PortfolioGreeks {
                net_delta_dollars: 3_000.0,
                ..Default::default()
            },
            ..Default::default()
        };

        assert!(hedger
            .evaluate(100_000_000_000, &pf, 500.0, 1.0, 1.0, 0.0, 1.0, 1.0, 0.0)
            .is_none());

        pf.portfolio_greeks.net_delta_dollars = 25_000.0;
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
        assert!(hedger
            .evaluate(110_000_000_000, &pf, 500.0, 1.0, 1.0, 0.0, 1.0, 1.0, 0.0)
            .is_none());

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
            ..Default::default()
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

    #[test]
    fn auto_hedger_delta_gamma_and_delta_vega_neutralize_both_greeks_within_tolerance() {
        let ts_ns = 1_750_000_000_000_000_000_i64;
        let spot = 500.0;
        let chain = make_synthetic_two_expiry_chain(ts_ns, spot);
        let enriched = enrich_option_chain(&chain);
        let syms = SymbolPropertiesRegistry::default();

        // 1. DeltaGamma: short Gamma (-$4,200/1%) and long Delta (+$18,000)
        let mut dg_hedger = AutoHedger::new(AutoHedgeConfig {
            mode: AutoHedgeMode::DeltaGamma,
            hedge_symbol: "SPY".into(),
            delta_tolerance: 500.0,
            gamma_tolerance: 600.0,
            min_hedge_interval_secs: 0,
            target_option_dte_range: (14, 35),
            ..Default::default()
        });
        let pf_dg = PortfolioSnapshot {
            ts_ns,
            cash: 250_000.0,
            equity: 250_000.0,
            portfolio_greeks: PortfolioGreeks {
                net_delta_dollars: 18_000.0,
                net_gamma_1pct_dollars: -4_200.0,
                ..Default::default()
            },
            ..Default::default()
        };
        let act = dg_hedger
            .evaluate_with_chain(
                ts_ns,
                &pf_dg,
                spot,
                1.0,
                1.0,
                0.0,
                1.0,
                1.0,
                &HashMap::new(),
                Some(&chain),
                &syms,
            )
            .expect("expected DeltaGamma multi-leg hedge");
        let orders = match act {
            AutoHedgeAction::MultiLegOrders(v) => v,
            AutoHedgeAction::MarketOrder(o) => vec![o],
            _ => panic!("expected market multi-leg orders"),
        };
        assert_eq!(
            orders.len(),
            2,
            "expected 1 benchmark option leg + 1 SPY leg"
        );

        let mut post_delta = pf_dg.portfolio_greeks.net_delta_dollars;
        let mut post_gamma = pf_dg.portfolio_greeks.net_gamma_1pct_dollars;
        for ord in &orders {
            let signed = if ord.side == OrderSide::Buy {
                ord.quantity
            } else {
                -ord.quantity
            };
            if ord.symbol == "SPY" {
                post_delta += signed * spot;
            } else {
                let c = enriched
                    .contracts
                    .iter()
                    .find(|x| x.symbol == ord.symbol)
                    .expect("selected option exists in chain");
                let (d_i, g_i, _) = option_contract_dollar_greeks(c, &enriched, &syms);
                post_delta += signed * d_i;
                post_gamma += signed * g_i;
            }
        }
        assert!(
            post_delta.abs() <= 500.0 && post_gamma.abs() <= 600.0,
            "DeltaGamma post-hedge residual outside band: delta={post_delta:.1}, gamma={post_gamma:.1}"
        );

        // 2. DeltaVega: short Vega (-$1,800/1vol) and short Delta (-$12,000)
        let mut dv_hedger = AutoHedger::new(AutoHedgeConfig {
            mode: AutoHedgeMode::DeltaVega,
            hedge_symbol: "SPY".into(),
            delta_tolerance: 500.0,
            vega_tolerance: 400.0,
            min_hedge_interval_secs: 0,
            target_option_dte_range: (14, 45),
            ..Default::default()
        });
        let pf_dv = PortfolioSnapshot {
            ts_ns,
            cash: 250_000.0,
            equity: 250_000.0,
            portfolio_greeks: PortfolioGreeks {
                net_delta_dollars: -12_000.0,
                net_vega_1vol_dollars: -1_800.0,
                ..Default::default()
            },
            ..Default::default()
        };
        let act_v = dv_hedger
            .evaluate_with_chain(
                ts_ns,
                &pf_dv,
                spot,
                1.0,
                1.0,
                0.0,
                1.0,
                1.0,
                &HashMap::new(),
                Some(&chain),
                &syms,
            )
            .expect("expected DeltaVega multi-leg hedge");
        let orders_v = match act_v {
            AutoHedgeAction::MultiLegOrders(v) => v,
            AutoHedgeAction::MarketOrder(o) => vec![o],
            _ => panic!("expected market multi-leg orders"),
        };
        let mut post_delta_v = pf_dv.portfolio_greeks.net_delta_dollars;
        let mut post_vega_v = pf_dv.portfolio_greeks.net_vega_1vol_dollars;
        for ord in &orders_v {
            let signed = if ord.side == OrderSide::Buy {
                ord.quantity
            } else {
                -ord.quantity
            };
            if ord.symbol == "SPY" {
                post_delta_v += signed * spot;
            } else {
                let c = enriched
                    .contracts
                    .iter()
                    .find(|x| x.symbol == ord.symbol)
                    .unwrap();
                let (d_i, _, v_i) = option_contract_dollar_greeks(c, &enriched, &syms);
                post_delta_v += signed * d_i;
                post_vega_v += signed * v_i;
            }
        }
        assert!(
            post_delta_v.abs() <= 500.0 && post_vega_v.abs() <= 400.0,
            "DeltaVega post-hedge residual outside band: delta={post_delta_v:.1}, vega={post_vega_v:.1}"
        );
    }
}
