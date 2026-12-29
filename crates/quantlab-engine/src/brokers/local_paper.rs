use anyhow::{anyhow, Result};
use async_trait::async_trait;
use quantlab_core::{
    now_ns, ExecutionConfig, Order, OrderRequest, OrderSide, OrderType, RiskConfig,
};
use std::collections::HashMap;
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
    connected: bool,
    account: String,
}

impl LocalPaperAdapter {
    pub fn new(exec_cfg: ExecutionConfig, risk_cfg: RiskConfig) -> Self {
        let initial_cash = exec_cfg.initial_cash;
        let symbols = quantlab_core::SymbolPropertiesRegistry::new(&exec_cfg.base_currency, None);
        let portfolio =
            PortfolioAccountant::with_config(initial_cash, exec_cfg.account_type, symbols)
                .with_fx_options(
                    exec_cfg.auto_fx_sweep,
                    exec_cfg.fx_spread_bps,
                    exec_cfg.fx_borrow_apr_bps,
                );
        Self {
            matching: MatchingEngine::new(exec_cfg),
            portfolio,
            risk: RiskGate::new(risk_cfg, initial_cash),
            last_prices: HashMap::new(),
            connected: true,
            account: "LOCAL-PAPER".to_string(),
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
        if ref_price > 0.0 {
            self.last_prices
                .insert(req.symbol.to_uppercase(), ref_price);
        }
        let (ord, _fill) = self.matching.submit_order(
            req.clone(),
            ts_ns,
            ref_price,
            None,
            false,
            &self.risk,
            &mut self.portfolio,
        );
        Ok(ord)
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
            None,
            false,
            &self.risk,
            &mut self.portfolio,
        );
        Ok(self
            .matching
            .open_orders
            .iter()
            .filter(|o| o.symbol == sym)
            .cloned()
            .collect())
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        if self
            .matching
            .cancel_order_tracked(order_id, now_ns(), &self.risk)
            .is_some()
        {
            Ok(())
        } else {
            Err(anyhow!("Open order not found: {order_id}"))
        }
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        Ok(self
            .matching
            .cancel_all_tracked(symbol, now_ns(), &self.risk)
            .len())
    }

    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        let ts_ns = now_ns();
        let _ = self.matching.cancel_all(symbol, ts_ns);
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
        let mut out = Vec::new();
        for (sym, qty, px) in targets {
            let side = if qty > 0.0 {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let req = OrderRequest::simple(sym, side, OrderType::Market, qty.abs());
            let (ord, _fill) = self.matching.submit_order(
                req,
                ts_ns,
                px,
                None,
                false,
                &self.risk,
                &mut self.portfolio,
            );
            out.push(ord);
        }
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
        if !wait.is_zero() {
            tokio::time::sleep(wait.min(Duration::from_millis(25))).await;
        }
        Ok(None)
    }
}
