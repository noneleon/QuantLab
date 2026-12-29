use quantlab_core::{
    AccountType, ExecutionConfig, Order, OrderRequest, OrderSide, OrderType, PortfolioSnapshot,
    RiskConfig, SymbolPropertiesRegistry,
};
use std::collections::{HashMap, HashSet};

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

#[derive(Default)]
struct OpenSideAgg {
    non_oco_qty: f64,
    oco_max_qty: HashMap<String, f64>,
}

impl OpenSideAgg {
    fn add(&mut self, qty: f64, oco_group: Option<&str>) {
        if qty <= 1e-12 {
            return;
        }
        if let Some(gid) = oco_group.filter(|g| !g.is_empty()) {
            let entry = self.oco_max_qty.entry(gid.to_string()).or_insert(0.0);
            if qty > *entry {
                *entry = qty;
            }
        } else {
            self.non_oco_qty += qty;
        }
    }

    fn total(&self) -> f64 {
        self.non_oco_qty + self.oco_max_qty.values().sum::<f64>()
    }
}

fn estimate_order_fee(notional: f64, cfg: &ExecutionConfig, is_maker: bool) -> f64 {
    let fee_bps = if is_maker {
        cfg.maker_fee_bps.unwrap_or(cfg.fee_bps)
    } else {
        cfg.taker_fee_bps.unwrap_or(cfg.fee_bps)
    };
    if fee_bps < 0.0 {
        0.0
    } else {
        (notional * (fee_bps / 10_000.0)).max(cfg.min_fee)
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
        exec_cfg: &ExecutionConfig,
        open_orders: &[Order],
    ) -> RiskDecision {
        let default_specs = SymbolPropertiesRegistry::default();
        self.check_order_with_specs(
            req,
            ref_price,
            portfolio,
            exec_cfg,
            open_orders,
            &default_specs,
        )
    }

    pub fn check_order_with_specs(
        &self,
        req: &OrderRequest,
        ref_price: f64,
        portfolio: &PortfolioSnapshot,
        exec_cfg: &ExecutionConfig,
        open_orders: &[Order],
        symbol_specs: &SymbolPropertiesRegistry,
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

        let sym = req.symbol.to_uppercase();
        let props = symbol_specs.resolve(&sym);
        let unit_scale = props.contract_multiplier * props.fx_rate_to_base;
        let current_qty = portfolio
            .positions
            .get(&sym)
            .map(|p| p.quantity)
            .unwrap_or(0.0);
        let is_reducing = match req.side {
            OrderSide::Buy => current_qty < -1e-9 && req.quantity <= current_qty.abs() + 1e-6,
            OrderSide::Sell => current_qty > 1e-9 && req.quantity <= current_qty + 1e-6,
        };

        let notional = req.quantity * price * unit_scale;
        if !is_reducing {
            if props.min_order_qty > 0.0 && req.quantity + 1e-9 < props.min_order_qty {
                return RiskDecision::reject(format!(
                    "Order qty {:.6} for {sym} is below exchange min_order_qty {:.6}",
                    req.quantity, props.min_order_qty
                ));
            }
            if props.min_notional > 0.0 && notional + 1e-6 < props.min_notional {
                return RiskDecision::reject(format!(
                    "Order notional ${notional:.2} for {sym} is below exchange min_notional ${:.2}",
                    props.min_notional
                ));
            }
        }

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

        let cfg = exec_cfg.normalized();

        let dd = self.current_drawdown_pct(portfolio.equity);
        if dd >= self.config.max_drawdown_pct && !is_reducing {
            return RiskDecision::reject(format!(
                "Max drawdown circuit breaker triggered ({dd:.2}% >= {:.2}%)",
                self.config.max_drawdown_pct
            ));
        }

        // Aggregate open orders per symbol (with OCO-group deduplication so TP/SL pairs
        // do not double-count worst-case exposure or short quantity).
        let mut symbols: HashSet<String> = HashSet::new();
        symbols.insert(sym.clone());
        for s in portfolio.positions.keys() {
            symbols.insert(s.to_uppercase());
        }

        let mut open_buy_before: HashMap<String, OpenSideAgg> = HashMap::new();
        let mut open_sell_before: HashMap<String, OpenSideAgg> = HashMap::new();
        let mut fallback_prices: HashMap<String, f64> = HashMap::new();
        fallback_prices.insert(sym.clone(), if ref_price > 0.0 { ref_price } else { price });

        // Track open buy cash freeze (non-OCO summed, OCO groups take max).
        let mut non_oco_buy_cash = 0.0;
        let mut oco_buy_cash: HashMap<String, f64> = HashMap::new();

        for ord in open_orders {
            if !ord.status.is_open() {
                continue;
            }
            let rem = (ord.quantity - ord.filled_qty).max(0.0);
            if rem <= 1e-12 {
                continue;
            }
            let osym = ord.symbol.to_uppercase();
            symbols.insert(osym.clone());

            let ord_px = ord
                .limit_price
                .or(ord.stop_price)
                .filter(|p| p.is_finite() && *p > 0.0)
                .or_else(|| {
                    portfolio
                        .positions
                        .get(&osym)
                        .map(|p| p.market_price)
                        .filter(|p| p.is_finite() && *p > 0.0)
                })
                .or_else(|| fallback_prices.get(&osym).copied())
                .unwrap_or(0.0);
            if ord_px > 0.0 {
                fallback_prices.entry(osym.clone()).or_insert(ord_px);
            }
            let osym_scale = symbol_specs.unit_scale(&osym);

            match ord.side {
                OrderSide::Buy => {
                    open_buy_before
                        .entry(osym)
                        .or_default()
                        .add(rem, ord.oco_group.as_deref());
                    let ord_notional = rem * ord_px * osym_scale;
                    let ord_fee = estimate_order_fee(
                        ord_notional,
                        &cfg,
                        ord.order_type == OrderType::Limit && ord.post_only,
                    );
                    let ord_cost = ord_notional + ord_fee;
                    if let Some(gid) = ord.oco_group.as_deref().filter(|g| !g.is_empty()) {
                        let entry = oco_buy_cash.entry(gid.to_string()).or_insert(0.0);
                        if ord_cost > *entry {
                            *entry = ord_cost;
                        }
                    } else {
                        non_oco_buy_cash += ord_cost;
                    }
                }
                OrderSide::Sell => {
                    open_sell_before
                        .entry(osym)
                        .or_default()
                        .add(rem, ord.oco_group.as_deref());
                }
            }
        }

        // Compute before vs after open-order quantities on the target symbol.
        let sym_open_buy_before = open_buy_before
            .get(&sym)
            .map(OpenSideAgg::total)
            .unwrap_or(0.0);
        let sym_open_sell_before = open_sell_before
            .get(&sym)
            .map(OpenSideAgg::total)
            .unwrap_or(0.0);

        let mut sym_buy_after_agg = OpenSideAgg::default();
        if let Some(agg) = open_buy_before.get(&sym) {
            sym_buy_after_agg.non_oco_qty = agg.non_oco_qty;
            sym_buy_after_agg.oco_max_qty = agg.oco_max_qty.clone();
        }
        let mut sym_sell_after_agg = OpenSideAgg::default();
        if let Some(agg) = open_sell_before.get(&sym) {
            sym_sell_after_agg.non_oco_qty = agg.non_oco_qty;
            sym_sell_after_agg.oco_max_qty = agg.oco_max_qty.clone();
        }
        match req.side {
            OrderSide::Buy => sym_buy_after_agg.add(req.quantity, req.oco_group.as_deref()),
            OrderSide::Sell => sym_sell_after_agg.add(req.quantity, req.oco_group.as_deref()),
        }
        let sym_open_buy_after = sym_buy_after_agg.total();
        let sym_open_sell_after = sym_sell_after_agg.total();

        // Enforce short-selling prohibition (including open resting sell orders).
        if !cfg.allow_short && req.side == OrderSide::Sell {
            if sym_open_sell_after > current_qty.max(0.0) + 1e-9 {
                return RiskDecision::reject(
                    "Short selling disabled by account/brokerage model (including open sell orders)",
                );
            }
        }

        // Enforce AccountType::Cash buying power constraint (cash >= frozen open buys + new buy + est fee).
        if cfg.account_type == AccountType::Cash && req.side == OrderSide::Buy {
            let new_fee = estimate_order_fee(
                notional,
                &cfg,
                req.order_type == OrderType::Limit && req.post_only,
            );
            let new_cost = notional + new_fee;
            let total_required_cash =
                if let Some(gid) = req.oco_group.as_deref().filter(|g| !g.is_empty()) {
                    let mut oco_after = oco_buy_cash.clone();
                    let entry = oco_after.entry(gid.to_string()).or_insert(0.0);
                    if new_cost > *entry {
                        *entry = new_cost;
                    }
                    non_oco_buy_cash + oco_after.values().sum::<f64>()
                } else {
                    non_oco_buy_cash + oco_buy_cash.values().sum::<f64>() + new_cost
                };
            let frozen_before = non_oco_buy_cash + oco_buy_cash.values().sum::<f64>();
            if total_required_cash > portfolio.cash + 1e-6 {
                return RiskDecision::reject(format!(
                    "Cash account buying power exceeded: required ${total_required_cash:.2} (order ${notional:.2} + est fee ${new_fee:.2} + open buy freeze ${frozen_before:.2}) > available cash ${:.2}",
                    portfolio.cash
                ));
            }
        }

        // Helper to resolve valuation price for any symbol in exposure calculations.
        let symbol_price = |s: &str| -> f64 {
            if s == sym && ref_price.is_finite() && ref_price > 0.0 {
                return ref_price;
            }
            if let Some(pos) = portfolio.positions.get(s) {
                if pos.market_price.is_finite() && pos.market_price > 0.0 {
                    return pos.market_price;
                }
            }
            fallback_prices.get(s).copied().unwrap_or(0.0)
        };

        // Single-symbol worst-case projected exposure (including resting orders).
        let worst_sym_qty_before = (current_qty + sym_open_buy_before)
            .abs()
            .max((current_qty - sym_open_sell_before).abs());
        let worst_sym_qty_after = (current_qty + sym_open_buy_after)
            .abs()
            .max((current_qty - sym_open_sell_after).abs());

        // Strictly risk-reducing check (exempt from position-weight & gross-leverage ceilings).
        let increases_sym_worst =
            worst_sym_qty_after > worst_sym_qty_before.max(current_qty.abs()) + 1e-6;

        if increases_sym_worst {
            if portfolio.equity <= 0.0 {
                return RiskDecision::reject(format!(
                    "Insufficient equity (${:.2}) to increase position exposure",
                    portfolio.equity
                ));
            }
            let px = symbol_price(&sym);
            let projected_weight = (worst_sym_qty_after * px * unit_scale) / portfolio.equity;
            if projected_weight > self.config.max_position_weight + 1e-6 {
                return RiskDecision::reject(format!(
                    "Projected position weight {projected_weight:.2}x (including open orders) exceeds max_position_weight {:.2}x",
                    self.config.max_position_weight
                ));
            }
        }

        // Cross-symbol worst-case gross exposure, initial/maintenance margin & max_leverage enforcement.
        let mut gross_before = 0.0;
        let mut gross_after = 0.0;
        let mut init_margin_before = 0.0;
        let mut init_margin_after = 0.0;
        let mut maint_margin_cur = 0.0;

        for s in &symbols {
            let pos_q = portfolio
                .positions
                .get(s)
                .map(|p| p.quantity)
                .unwrap_or(0.0);
            let px = symbol_price(s);
            let s_props = symbol_specs.resolve(s);
            let s_scale = s_props.contract_multiplier * s_props.fx_rate_to_base;

            maint_margin_cur += pos_q.abs() * px * s_scale * s_props.maintenance_margin_rate;

            let ob_b = open_buy_before
                .get(s)
                .map(OpenSideAgg::total)
                .unwrap_or(0.0);
            let os_b = open_sell_before
                .get(s)
                .map(OpenSideAgg::total)
                .unwrap_or(0.0);
            let worst_b = (pos_q + ob_b).abs().max((pos_q - os_b).abs());
            let exp_b = worst_b * px * s_scale;
            gross_before += exp_b;
            init_margin_before += exp_b * s_props.initial_margin_rate;

            let (ob_a, os_a) = if s == &sym {
                (sym_open_buy_after, sym_open_sell_after)
            } else {
                (ob_b, os_b)
            };
            let worst_a = (pos_q + ob_a).abs().max((pos_q - os_a).abs());
            let exp_a = worst_a * px * s_scale;
            gross_after += exp_a;
            init_margin_after += exp_a * s_props.initial_margin_rate;
        }

        if gross_after > gross_before + 1e-6 {
            if portfolio.equity <= 0.0 {
                return RiskDecision::reject(format!(
                    "Insufficient equity (${:.2}) to increase gross portfolio exposure",
                    portfolio.equity
                ));
            }
            if cfg.account_type == AccountType::Margin {
                if maint_margin_cur > 0.0 && portfolio.equity + 1e-6 < maint_margin_cur {
                    return RiskDecision::reject(format!(
                        "Maintenance margin deficit (margin call): equity ${:.2} < maintenance margin ${maint_margin_cur:.2}",
                        portfolio.equity
                    ));
                }
                if init_margin_after > init_margin_before + 1e-6
                    && init_margin_after > portfolio.equity + 1e-6
                {
                    return RiskDecision::reject(format!(
                        "Initial margin requirement exceeded: projected initial margin ${init_margin_after:.2} > equity ${:.2}",
                        portfolio.equity
                    ));
                }
            }
            let max_lev = cfg.max_leverage;
            if max_lev > 0.0 {
                let projected_leverage = gross_after / portfolio.equity;
                if projected_leverage > max_lev + 1e-6 {
                    return RiskDecision::reject(format!(
                        "Projected gross leverage {projected_leverage:.2}x (exposure ${gross_after:.2} / equity ${:.2}) exceeds max_leverage {max_lev:.2}x",
                        portfolio.equity
                    ));
                }
            }
        }

        RiskDecision::allow()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{OrderStatus, Position, TimeInForce};
    use std::collections::BTreeMap;

    fn snap_with(cash: f64, positions: Vec<(&str, f64, f64)>) -> PortfolioSnapshot {
        let mut map = BTreeMap::new();
        let mut holdings = 0.0;
        for (sym, qty, px) in positions {
            let mv = qty * px;
            holdings += mv;
            map.insert(
                sym.to_string(),
                Position {
                    symbol: sym.to_string(),
                    quantity: qty,
                    avg_cost: px,
                    market_price: px,
                    unrealized_pnl: 0.0,
                    realized_pnl: 0.0,
                    market_value: mv,
                },
            );
        }
        PortfolioSnapshot {
            ts_ns: 0,
            cash,
            equity: cash + holdings,
            holdings_value: holdings,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
            total_fees: 0.0,
            positions: map,
            ..Default::default()
        }
    }

    fn resting_order(
        symbol: &str,
        side: OrderSide,
        qty: f64,
        limit_px: f64,
        oco: Option<&str>,
    ) -> Order {
        Order {
            id: format!("ord-{symbol}-{qty}"),
            client_order_id: "c1".into(),
            symbol: symbol.into(),
            side,
            order_type: OrderType::Limit,
            quantity: qty,
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: Some(limit_px),
            stop_price: None,
            trailing_amount: None,
            trailing_pct: None,
            take_profit: None,
            stop_loss: None,
            oco_group: oco.map(str::to_string),
            time_in_force: TimeInForce::Gtc,
            post_only: false,
            queue_ahead_qty: 0.0,
            effective_ts_ns: 0,
            pending_cancel_ts_ns: None,
            status: OrderStatus::Accepted,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: 0,
            updated_ts_ns: 0,
            reject_reason: None,
            tag: String::new(),
        }
    }

    #[test]
    fn enforces_cross_symbol_max_leverage_and_exempts_reducing_orders() {
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_position_weight = 1.0;
        let risk = RiskGate::new(risk_cfg, 100_000.0);

        let mut exec_cfg = ExecutionConfig::default();
        exec_cfg.account_type = AccountType::Margin;
        exec_cfg.max_leverage = 2.0;

        // Already 1.0x AAPL and 1.0x MSFT => gross = 200k on 100k equity (2.0x)
        let snap = snap_with(
            -100_000.0,
            vec![("AAPL", 1000.0, 100.0), ("MSFT", 1000.0, 100.0)],
        );
        let buy_nvda =
            OrderRequest::simple("NVDA".into(), OrderSide::Buy, OrderType::Market, 100.0);
        let dec = risk.check_order(&buy_nvda, 100.0, &snap, &exec_cfg, &[]);
        assert!(
            !dec.approved,
            "2.1x gross exposure must exceed 2.0x max_leverage"
        );
        assert!(dec.reason.unwrap_or_default().contains("max_leverage"));

        // Reducing AAPL position must be allowed even at max leverage
        let sell_aapl =
            OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Market, 500.0);
        let dec_red = risk.check_order(&sell_aapl, 100.0, &snap, &exec_cfg, &[]);
        assert!(
            dec_red.approved,
            "Reducing exposure must be exempt from leverage cap"
        );
    }

    #[test]
    fn enforces_cash_account_buying_power_with_open_buy_freeze() {
        let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
        let mut exec_cfg = ExecutionConfig::default();
        exec_cfg.account_type = AccountType::Cash;
        exec_cfg.fee_bps = 10.0; // 0.10%
        exec_cfg.min_fee = 0.0;

        let snap = snap_with(100_000.0, vec![]);
        // Existing open buy order freezing 60,000 + 60 = 60,060
        let open = vec![resting_order("AAPL", OrderSide::Buy, 600.0, 100.0, None)];

        // New buy for 40,000 + 40 = 40,040 => total 100,100 > 100,000 => rejected
        let mut req_too_big =
            OrderRequest::simple("MSFT".into(), OrderSide::Buy, OrderType::Limit, 400.0);
        req_too_big.limit_price = Some(100.0);
        let dec = risk.check_order(&req_too_big, 100.0, &snap, &exec_cfg, &open);
        assert!(
            !dec.approved,
            "Cash account must reject when open buys + new buy + fees exceed cash"
        );
        assert!(dec.reason.unwrap_or_default().contains("buying power"));

        // New buy for 390 shares => 39,039 + 60,060 = 99,099 <= 100,000 => allowed
        let mut req_ok =
            OrderRequest::simple("MSFT".into(), OrderSide::Buy, OrderType::Limit, 390.0);
        req_ok.limit_price = Some(100.0);
        let dec_ok = risk.check_order(&req_ok, 100.0, &snap, &exec_cfg, &open);
        assert!(
            dec_ok.approved,
            "Cash account should allow within remaining cash"
        );
    }

    #[test]
    fn open_orders_count_toward_single_symbol_weight_and_oco_does_not_double_count() {
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_position_weight = 1.0;
        let risk = RiskGate::new(risk_cfg, 100_000.0);
        let exec_cfg = ExecutionConfig::default();

        let snap = snap_with(100_000.0, vec![]);
        let open = vec![resting_order("AAPL", OrderSide::Buy, 800.0, 100.0, None)];
        let mut req = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Limit, 300.0);
        req.limit_price = Some(100.0);
        let dec = risk.check_order(&req, 100.0, &snap, &exec_cfg, &open);
        assert!(
            !dec.approved,
            "800 open + 300 new = 1.1x should breach 1.0x max_position_weight"
        );

        // OCO bracket TP + SL on Cash account with +100 AAPL must not double-count as shorting!
        let mut cash_cfg = ExecutionConfig::default();
        cash_cfg.account_type = AccountType::Cash;
        let snap_long = snap_with(90_000.0, vec![("AAPL", 100.0, 100.0)]);
        let tp_open = vec![resting_order(
            "AAPL",
            OrderSide::Sell,
            100.0,
            110.0,
            Some("oco-1"),
        )];
        let mut sl_req =
            OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Stop, 100.0);
        sl_req.stop_price = Some(95.0);
        sl_req.oco_group = Some("oco-1".into());
        let dec_sl = risk.check_order(&sl_req, 100.0, &snap_long, &cash_cfg, &tp_open);
        assert!(
            dec_sl.approved,
            "OCO sibling exit leg should not double-count against long position"
        );
    }

    #[test]
    fn enforces_futures_contract_multiplier_initial_margin_and_min_lot_notional() {
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_position_weight = 30.0;
        let risk = RiskGate::new(risk_cfg, 100_000.0);
        let mut exec_cfg = ExecutionConfig::default();
        exec_cfg.max_leverage = 30.0;
        let specs = SymbolPropertiesRegistry::default();
        let snap = snap_with(100_000.0, vec![]);

        // ES multiplier = 50, initial_margin_rate = 0.05 => 1 ES @ 5800 = $290,000 notional, $14,500 margin
        // 6 contracts => $1,740,000 notional, $87,000 initial margin <= $100,000 => allowed!
        let buy_6_es = OrderRequest::simple("ES".into(), OrderSide::Buy, OrderType::Market, 6.0);
        assert!(
            risk.check_order_with_specs(&buy_6_es, 5_800.0, &snap, &exec_cfg, &[], &specs)
                .approved
        );

        // 8 contracts => $2,320,000 notional, $116,000 initial margin > $100,000 => rejected!
        let buy_8_es = OrderRequest::simple("ES".into(), OrderSide::Buy, OrderType::Market, 8.0);
        let dec_8 = risk.check_order_with_specs(&buy_8_es, 5_800.0, &snap, &exec_cfg, &[], &specs);
        assert!(!dec_8.approved);
        assert!(dec_8
            .reason
            .unwrap_or_default()
            .contains("Initial margin requirement exceeded"));

        // Sub-minimum order notional on BTCUSDT ($5.00 min_notional)
        let dust_btc =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 0.0001);
        let dec_dust =
            risk.check_order_with_specs(&dust_btc, 10_000.0, &snap, &exec_cfg, &[], &specs);
        assert!(!dec_dust.approved);
        assert!(dec_dust.reason.unwrap_or_default().contains("min_notional"));
    }
}
