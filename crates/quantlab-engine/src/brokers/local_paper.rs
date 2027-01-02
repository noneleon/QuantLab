use anyhow::{anyhow, Result};
use async_trait::async_trait;
use quantlab_core::{
    now_ns, ExecutionConfig, MarketEvent, Order, OrderBookSnapshot, OrderRequest, OrderSide,
    OrderType, RiskConfig, SymbolPropertiesRegistry, Tick, TimeInForce,
};
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerEvent, BrokerReconciliation,
};
use crate::ibkr::ExecutionVenue;
use crate::matching::MatchingEngine;
use crate::portfolio::PortfolioAccountant;
use crate::risk::RiskGate;

pub fn capabilities() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_l2_orderbook: true,
        supports_post_only: true,
        supports_ioc_fok: true,
        supports_stop_orders: true,
        supports_trailing_stop: true,
        supports_bracket: true,
        supports_atomic_quote_replace: true,
        supports_user_data_stream: true,
    }
}

/// `BrokerAdapter` implementation backed by QuantLab's deterministic local matching engine
/// and `PortfolioAccountant` for zero-risk local simulation and testing.
pub struct LocalPaperAdapter {
    pub matching: MatchingEngine,
    pub portfolio: PortfolioAccountant,
    pub risk: RiskGate,
    pub last_prices: HashMap<String, f64>,
    pub last_book: Option<OrderBookSnapshot>,
    pending_events: VecDeque<BrokerEvent>,
    connected: bool,
    account: String,
    prev_carry_utc_day: Option<i64>,
}

impl LocalPaperAdapter {
    pub fn new(exec_cfg: ExecutionConfig, risk_cfg: RiskConfig) -> Self {
        let symbols = SymbolPropertiesRegistry::new(&exec_cfg.base_currency, None);
        Self::with_symbol_properties(exec_cfg, risk_cfg, symbols)
    }

    pub fn with_symbol_properties(
        exec_cfg: ExecutionConfig,
        risk_cfg: RiskConfig,
        symbols: SymbolPropertiesRegistry,
    ) -> Self {
        let initial_cash = exec_cfg.initial_cash;
        let portfolio =
            PortfolioAccountant::with_config(initial_cash, exec_cfg.account_type, symbols.clone())
                .with_tax_and_dividend_options(
                    exec_cfg.tax_lot_method,
                    exec_cfg.enable_wash_sale_tracking,
                    exec_cfg.enable_drip,
                    exec_cfg.dividend_withholding_tax_rate,
                )
                .with_fx_options(
                    exec_cfg.auto_fx_sweep,
                    exec_cfg.fx_spread_bps,
                    exec_cfg.fx_borrow_apr_bps,
                )
                .with_margin_model(exec_cfg.margin_model, exec_cfg.collateral_haircuts.clone());
        Self {
            matching: MatchingEngine::with_symbols(exec_cfg, symbols),
            portfolio,
            risk: RiskGate::new(risk_cfg, initial_cash),
            last_prices: HashMap::new(),
            last_book: None,
            pending_events: VecDeque::new(),
            connected: true,
            account: "LOCAL-PAPER".to_string(),
            prev_carry_utc_day: None,
        }
    }

    fn snapshot(&self, ts_ns: i64) -> BrokerAccountSnapshot {
        let ps = self.portfolio.snapshot(ts_ns);
        BrokerAccountSnapshot {
            account_id: self.account.clone(),
            currency: self.matching.config.base_currency.clone(),
            cash: ps.cash,
            equity: ps.equity,
            buying_power: Some(ps.cash.max(0.0) * self.matching.config.max_leverage.max(1.0)),
            positions: ps.positions,
            cash_balances: ps.cash_balances,
        }
    }
}

#[async_trait]
impl BrokerAdapter for LocalPaperAdapter {
    fn venue(&self) -> ExecutionVenue {
        ExecutionVenue::LocalPaper
    }

    fn capabilities(&self) -> BrokerCapabilities {
        capabilities()
    }

    fn account_id(&self) -> Option<String> {
        Some(self.account.clone())
    }

    fn endpoint(&self) -> String {
        ExecutionVenue::LocalPaper.default_rest_url().to_string()
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        self.connected = true;
        Ok(self.snapshot(now_ns()))
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.connected = false;
        Ok(())
    }

    async fn subscribe_market_data(&mut self, _symbols: &[String], _depth_l2: bool) -> Result<()> {
        Ok(())
    }

    async fn submit_order(&mut self, req: &OrderRequest, ref_price: f64) -> Result<Order> {
        let ts_ns = now_ns();
        let sym = req.symbol.to_uppercase();
        if ref_price > 0.0 {
            self.last_prices.insert(sym.clone(), ref_price);
        }
        let bid_ask = self.last_book.as_ref().and_then(|ob| {
            let b = ob.bids.first().map(|l| l.price).unwrap_or(0.0);
            let a = ob.asks.first().map(|l| l.price).unwrap_or(0.0);
            (b > 0.0 && a > 0.0 && ob.symbol.eq_ignore_ascii_case(&sym)).then_some((b, a))
        });
        let (ord, fill_opt) = self.matching.submit_order(
            req.clone(),
            ts_ns,
            ref_price,
            bid_ask,
            false,
            &self.risk,
            &mut self.portfolio,
        );
        if let Some(fill) = fill_opt {
            self.pending_events.push_back(BrokerEvent::Fill(fill));
        }
        Ok(ord)
    }

    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
        let ts_ns = now_ns();
        let ord = self
            .matching
            .amend_order(order_id, new_limit_price, new_quantity, ts_ns)
            .ok_or_else(|| anyhow!("Open order not amendable: {order_id}"))?;
        self.pending_events
            .push_back(BrokerEvent::OrderUpdate(ord.clone()));
        Ok(ord)
    }

    fn effective_taker_fee_bps(&self) -> f64 {
        self.matching
            .config
            .taker_fee_bps
            .unwrap_or(self.matching.config.fee_bps)
    }

    fn effective_maker_fee_bps(&self) -> f64 {
        self.matching
            .config
            .maker_fee_bps
            .unwrap_or(self.matching.config.fee_bps)
    }

    async fn replace_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        tag: &str,
    ) -> Result<Vec<Order>> {
        let ts_ns = now_ns();
        let sym = symbol.to_uppercase();
        let ref_px = self
            .last_prices
            .get(&sym)
            .copied()
            .or(bid_price)
            .or(ask_price)
            .unwrap_or(1.0);
        let bid_ask = self.last_book.as_ref().and_then(|ob| {
            let b = ob.bids.first().map(|l| l.price).unwrap_or(0.0);
            let a = ob.asks.first().map(|l| l.price).unwrap_or(0.0);
            (b > 0.0 && a > 0.0 && ob.symbol.eq_ignore_ascii_case(&sym)).then_some((b, a))
        });
        let prev_fills = self.matching.fills.len();
        self.matching.sync_two_sided_quotes(
            &sym,
            bid_price,
            bid_size,
            ask_price,
            ask_size,
            0.5,
            tag,
            ts_ns,
            ref_px,
            bid_ask,
            false,
            &self.risk,
            &mut self.portfolio,
        );
        for fill in self.matching.fills.iter().skip(prev_fills) {
            self.pending_events
                .push_back(BrokerEvent::Fill(fill.clone()));
        }
        Ok(self
            .matching
            .open_orders
            .iter()
            .filter(|o| o.symbol == sym)
            .cloned()
            .collect())
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        if let Some(ord) = self
            .matching
            .cancel_order_tracked(order_id, now_ns(), &self.risk)
        {
            self.pending_events.push_back(BrokerEvent::OrderUpdate(ord));
            Ok(())
        } else {
            Err(anyhow!("Open order not found: {order_id}"))
        }
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        let cancelled = self
            .matching
            .cancel_all_tracked(symbol, now_ns(), &self.risk);
        let n = cancelled.len();
        for ord in cancelled {
            self.pending_events.push_back(BrokerEvent::OrderUpdate(ord));
        }
        Ok(n)
    }

    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        let ts_ns = now_ns();
        let cancelled = self.matching.cancel_all(symbol, ts_ns);
        for ord in cancelled {
            self.pending_events.push_back(BrokerEvent::OrderUpdate(ord));
        }
        let filter = symbol.map(|s| s.to_uppercase());
        let targets: Vec<(String, f64, f64)> = self
            .portfolio
            .positions
            .iter()
            .filter(|(s, p)| {
                p.quantity.abs() > 1e-12 && filter.as_ref().map(|f| *s == f).unwrap_or(true)
            })
            .map(|(s, p)| {
                let px = self.last_prices.get(s).copied().unwrap_or(p.market_price);
                (s.clone(), p.quantity, px)
            })
            .collect();
        let orig_kill = self.risk.config.kill_switch_active;
        self.risk.config.kill_switch_active = false;
        let mut out = Vec::new();
        for (sym, qty, px) in targets {
            let side = if qty > 0.0 {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let mut req = OrderRequest::simple(sym, side, OrderType::Market, qty.abs());
            req.time_in_force = TimeInForce::Ioc;
            req.tag = "kill-switch-flatten".into();
            let (ord, fill_opt) = self.matching.submit_order(
                req,
                ts_ns,
                px,
                None,
                false,
                &self.risk,
                &mut self.portfolio,
            );
            if let Some(fill) = fill_opt {
                self.pending_events.push_back(BrokerEvent::Fill(fill));
            }
            out.push(ord);
        }
        self.risk.config.kill_switch_active = orig_kill;
        Ok(out)
    }

    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        let ts_ns = now_ns();
        Ok(BrokerReconciliation {
            account: self.snapshot(ts_ns),
            open_orders: self.matching.open_orders.clone(),
            recent_fills: self.matching.fills.clone(),
            warnings: Vec::new(),
        })
    }

    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Ok(Some(ev));
        }
        if !wait.is_zero() {
            tokio::time::sleep(wait.min(Duration::from_millis(25))).await;
        }
        Ok(None)
    }

    async fn submit_combo(
        &mut self,
        combo: &quantlab_core::ComboOrderRequest,
        _ref_price: f64,
    ) -> Result<(Vec<Order>, Vec<String>)> {
        let ts_ns = now_ns();
        let (orders, fills, warn_opt) = self.matching.submit_combo(
            combo,
            ts_ns,
            &self.last_prices,
            &self.risk,
            &mut self.portfolio,
        );
        for fill in fills {
            self.pending_events.push_back(BrokerEvent::Fill(fill));
        }
        let warnings = warn_opt.into_iter().collect();
        Ok((orders, warnings))
    }

    fn is_local_sim(&self) -> bool {
        true
    }

    fn on_market_packet(&mut self, tick: &Tick, orderbook: Option<&OrderBookSnapshot>) {
        self.last_prices.insert(tick.symbol.clone(), tick.price);
        if tick.ts_ns > 0 {
            let cur_day = tick.ts_ns.div_euclid(86_400_000_000_000);
            if let Some(prev_day) = self.prev_carry_utc_day {
                if cur_day > prev_day {
                    let days_elapsed = (cur_day - prev_day) as u64;
                    self.portfolio.accrue_daily_carry(
                        days_elapsed,
                        self.matching.config.annual_margin_rate,
                        self.matching.config.effective_short_borrow_apr(),
                    );
                }
            }
            self.prev_carry_utc_day = Some(cur_day);
        }
        if let Some(ob) = orderbook {
            self.last_book = Some(ob.clone());
            let ob_evt = MarketEvent::OrderBook(ob.clone());
            let ob_fills =
                self.matching
                    .match_resting_orders(&ob_evt, &self.risk, &mut self.portfolio);
            for (ord, fill) in ob_fills {
                self.pending_events.push_back(BrokerEvent::OrderUpdate(ord));
                self.pending_events.push_back(BrokerEvent::Fill(fill));
            }
        }
        let tick_evt = MarketEvent::Tick(tick.clone());
        let fills = self
            .matching
            .match_resting_orders(&tick_evt, &self.risk, &mut self.portfolio);
        for (ord, fill) in fills {
            self.pending_events.push_back(BrokerEvent::OrderUpdate(ord));
            self.pending_events.push_back(BrokerEvent::Fill(fill));
        }
        self.portfolio.mark_to_market(&self.last_prices);
    }

    fn set_risk_config(&mut self, cfg: &RiskConfig) {
        self.risk.config = cfg.clone();
    }

    fn apply_local_funding(
        &mut self,
        symbol: &str,
        rate_bps: f64,
        mark_price: f64,
    ) -> Option<String> {
        self.portfolio
            .settle_live_funding(symbol, rate_bps, mark_price, true)
    }

    fn settle_local_options(
        &mut self,
        ts_ns: i64,
        last_prices: &HashMap<String, f64>,
    ) -> (Vec<String>, Vec<String>) {
        let warns = self
            .portfolio
            .check_expiring_option_buying_power(ts_ns, last_prices, 0.01);
        let infos = self
            .portfolio
            .settle_expiring_options(ts_ns, last_prices, 0.01);
        (warns, infos)
    }

    fn sync_local_portfolio(&self, target: &mut PortfolioAccountant) {
        if !self.portfolio.cash_balances.is_empty() {
            target.reset_cash_balances(self.portfolio.cash_balances.clone());
        } else {
            target.set_base_cash(self.portfolio.cash);
        }
        target.positions = self.portfolio.positions.clone();
        target.total_fees = self.portfolio.total_fees;
        target.total_slippage = self.portfolio.total_slippage;
        target.total_funding_cash = self.portfolio.total_funding_cash;
        target.total_dividend_cash = self.portfolio.total_dividend_cash;
        target.total_carry_cost = self.portfolio.total_carry_cost;
        target.realized_pnl = self.portfolio.realized_pnl;
        target.sync_tax_state_from(&self.portfolio);
    }

    fn restore_account_state(&mut self, acct: &BrokerAccountSnapshot, open_orders: &[Order]) {
        if !acct.cash_balances.is_empty() {
            self.portfolio
                .reset_cash_balances(acct.cash_balances.clone());
        } else if acct.cash.is_finite() {
            self.portfolio.set_base_cash(acct.cash);
        }
        self.portfolio.positions = acct.positions.clone();
        self.matching.open_orders = open_orders
            .iter()
            .filter(|o| o.status.is_open())
            .cloned()
            .collect();
    }

    fn local_last_orderbook(&self) -> Option<OrderBookSnapshot> {
        self.last_book.clone()
    }

    fn order_transport_mode(&self) -> &'static str {
        "in_process"
    }
}
