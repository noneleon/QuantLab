use anyhow::{anyhow, Result};
use async_trait::async_trait;
use quantlab_core::{now_ns, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerEvent, BrokerReconciliation,
};
use crate::ibkr::{
    build_ibkr_wire_orders, make_ibkr_position, map_ibkr_status_to_quantlab, ExecutionVenue,
    IbkrConfig, IbkrContractSpec, IbkrInboundEvent, IbkrSocket,
};

pub fn capabilities() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_l2_orderbook: false,
        supports_post_only: false,
        supports_ioc_fok: true,
        supports_stop_orders: true,
        supports_trailing_stop: true,
        supports_bracket: true,
        supports_atomic_quote_replace: false,
        supports_user_data_stream: true,
    }
}

/// `BrokerAdapter` wrapper around QuantLab's native IBKR TWS / IB Gateway v157..176 binary socket.
pub struct IbkrTwsAdapter {
    venue: ExecutionVenue,
    cfg: IbkrConfig,
    socket: Option<IbkrSocket>,
    open_orders: BTreeMap<i64, Order>,
    ql_to_ib: HashMap<String, i64>,
    positions: BTreeMap<String, Position>,
    last_prices: HashMap<String, f64>,
    account_id: Option<String>,
    order_seq: u64,
}

impl IbkrTwsAdapter {
    pub fn new(venue: ExecutionVenue, cfg: IbkrConfig) -> Self {
        Self {
            venue,
            cfg,
            socket: None,
            open_orders: BTreeMap::new(),
            ql_to_ib: HashMap::new(),
            positions: BTreeMap::new(),
            last_prices: HashMap::new(),
            account_id: None,
            order_seq: 0,
        }
    }

    pub fn into_socket(self) -> Option<IbkrSocket> {
        self.socket
    }
}

#[async_trait]
impl BrokerAdapter for IbkrTwsAdapter {
    fn venue(&self) -> ExecutionVenue {
        self.venue
    }

    fn capabilities(&self) -> BrokerCapabilities {
        capabilities()
    }

    fn account_id(&self) -> Option<String> {
        self.account_id.clone()
    }

    fn endpoint(&self) -> String {
        format!("tcp://{}:{}", self.cfg.host, self.cfg.port)
    }

    fn is_connected(&self) -> bool {
        self.socket.is_some()
    }

    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        let sock = IbkrSocket::connect_and_handshake(&self.cfg, Duration::from_secs(6)).await?;
        let acct = sock.verified_account.clone();
        self.account_id = Some(acct.clone());
        self.socket = Some(sock);
        Ok(BrokerAccountSnapshot {
            account_id: acct,
            currency: self.cfg.currency.clone(),
            cash: 0.0,
            equity: 0.0,
            buying_power: None,
            positions: self.positions.clone(),
            cash_balances: BTreeMap::new(),
        })
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.socket = None;
        Ok(())
    }

    async fn subscribe_market_data(&mut self, symbols: &[String], _depth_l2: bool) -> Result<()> {
        let sock = self
            .socket
            .as_mut()
            .ok_or_else(|| anyhow!("IBKR TWS adapter is not connected"))?;
        for (i, sym) in symbols.iter().enumerate() {
            let contract = IbkrContractSpec::from_config(sym, &self.cfg);
            sock.req_mkt_data((i as i32) + 1001, &contract, false)
                .await?;
        }
        Ok(())
    }

    async fn submit_order(&mut self, req: &OrderRequest, ref_price: f64) -> Result<Order> {
        let sock = self
            .socket
            .as_mut()
            .ok_or_else(|| anyhow!("IBKR TWS adapter is not connected"))?;
        let ts_ns = now_ns();
        self.order_seq += 1;
        let sym = req.symbol.to_uppercase();
        if ref_price > 0.0 {
            self.last_prices.insert(sym.clone(), ref_price);
        }
        let mut first_id = sock.allocate_order_id();
        let parent_id = first_id;
        let order_ref = format!("ql:ba:{}", self.order_seq);
        let contract = IbkrContractSpec::from_config(&sym, &self.cfg);
        let wire_orders = build_ibkr_wire_orders(
            &mut first_id,
            req.side,
            req.order_type,
            req.quantity,
            req.limit_price,
            req.stop_price,
            req.trailing_amount,
            req.trailing_pct,
            req.take_profit,
            req.stop_loss,
            req.time_in_force,
            &sock.verified_account,
            &order_ref,
            self.cfg.outside_rth,
        );
        for wo in &wire_orders {
            sock.place_order(&contract, wo).await?;
        }
        let ql_id = format!("ib-{parent_id}");
        let ord = Order {
            id: ql_id.clone(),
            client_order_id: order_ref,
            symbol: sym,
            side: req.side,
            order_type: req.order_type,
            quantity: req.quantity,
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: req.limit_price,
            stop_price: req.stop_price,
            trailing_amount: req.trailing_amount,
            trailing_pct: req.trailing_pct,
            take_profit: req.take_profit,
            stop_loss: req.stop_loss,
            oco_group: req.oco_group.clone(),
            time_in_force: req.time_in_force,
            post_only: req.post_only,
            queue_ahead_qty: 0.0,
            effective_ts_ns: ts_ns,
            pending_cancel_ts_ns: None,
            status: OrderStatus::PendingSubmit,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: ts_ns,
            updated_ts_ns: ts_ns,
            reject_reason: None,
            tag: req.tag.clone(),
        };
        self.ql_to_ib.insert(ql_id, parent_id);
        self.open_orders.insert(parent_id, ord.clone());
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
        self.cancel_all(Some(symbol)).await?;
        let mut out = Vec::new();
        if let Some(bp) = bid_price.filter(|p| *p > 0.0 && bid_size > 0.0) {
            let mut req =
                OrderRequest::simple(symbol.into(), OrderSide::Buy, OrderType::Limit, bid_size);
            req.limit_price = Some(bp);
            req.tag = tag.to_string();
            out.push(self.submit_order(&req, bp).await?);
        }
        if let Some(ap) = ask_price.filter(|p| *p > 0.0 && ask_size > 0.0) {
            let mut req =
                OrderRequest::simple(symbol.into(), OrderSide::Sell, OrderType::Limit, ask_size);
            req.limit_price = Some(ap);
            req.tag = tag.to_string();
            out.push(self.submit_order(&req, ap).await?);
        }
        Ok(out)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let sock = self
            .socket
            .as_mut()
            .ok_or_else(|| anyhow!("IBKR TWS adapter is not connected"))?;
        let ib_id = self
            .ql_to_ib
            .get(order_id)
            .copied()
            .or_else(|| {
                order_id
                    .strip_prefix("ib-")
                    .and_then(|s| s.parse::<i64>().ok())
            })
            .ok_or_else(|| anyhow!("Unknown IBKR order id: {order_id}"))?;
        sock.cancel_order(ib_id).await
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        let sock = self
            .socket
            .as_mut()
            .ok_or_else(|| anyhow!("IBKR TWS adapter is not connected"))?;
        let filter = symbol.map(|s| s.to_uppercase());
        let ids: Vec<i64> = self
            .open_orders
            .iter()
            .filter(|(_, o)| {
                o.status.is_open() && filter.as_ref().map(|f| &o.symbol == f).unwrap_or(true)
            })
            .map(|(id, _)| *id)
            .collect();
        for id in &ids {
            let _ = sock.cancel_order(*id).await;
        }
        Ok(ids.len())
    }

    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        self.cancel_all(symbol).await?;
        let filter = symbol.map(|s| s.to_uppercase());
        let targets: Vec<(String, f64, f64)> = self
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
            out.push(self.submit_order(&req, px).await?);
        }
        Ok(out)
    }

    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        let mut probe_cfg = self.cfg.clone();
        probe_cfg.client_id = probe_cfg.client_id.wrapping_add(100);
        let status = crate::ibkr::check_ibkr_connection(&probe_cfg).await?;
        self.positions.clear();
        for p in status.positions {
            self.positions.insert(
                p.symbol.to_uppercase(),
                make_ibkr_position(&p.symbol, p.quantity, p.avg_cost, p.avg_cost, None, 0.0),
            );
        }
        let cash_val = status.total_cash.unwrap_or(0.0);
        let mut cash_balances = BTreeMap::new();
        cash_balances.insert(self.cfg.currency.clone(), cash_val);
        Ok(BrokerReconciliation {
            account: BrokerAccountSnapshot {
                account_id: status.verified_account,
                currency: self.cfg.currency.clone(),
                cash: cash_val,
                equity: status.net_liquidation.unwrap_or(0.0),
                buying_power: status.buying_power,
                positions: self.positions.clone(),
                cash_balances,
            },
            open_orders: self.open_orders.values().cloned().collect(),
            recent_fills: Vec::new(),
            warnings: status.warnings,
        })
    }

    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        let sock = self
            .socket
            .as_mut()
            .ok_or_else(|| anyhow!("IBKR TWS adapter is not connected"))?;
        match tokio::time::timeout(wait, sock.recv_event()).await {
            Err(_) => Ok(None),
            Ok(Ok(IbkrInboundEvent::OrderStatus {
                order_id,
                status,
                filled,
                avg_fill_price,
                ..
            })) => {
                if let Some(ord) = self.open_orders.get_mut(&order_id) {
                    ord.status = map_ibkr_status_to_quantlab(&status);
                    ord.filled_qty = filled;
                    if avg_fill_price > 0.0 {
                        ord.avg_fill_price = avg_fill_price;
                    }
                    ord.updated_ts_ns = now_ns();
                    return Ok(Some(BrokerEvent::OrderUpdate(ord.clone())));
                }
                Ok(None)
            }
            Ok(Ok(IbkrInboundEvent::Error { message, .. })) => {
                Ok(Some(BrokerEvent::Warning(message)))
            }
            Ok(Ok(_)) => Ok(None),
            Ok(Err(e)) => Ok(Some(BrokerEvent::Disconnected(e.to_string()))),
        }
    }
}
