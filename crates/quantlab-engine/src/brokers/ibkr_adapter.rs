use anyhow::{anyhow, Result};
use async_trait::async_trait;
use quantlab_core::{
    now_ns, Fill, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position, Tick,
};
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
    req_id_to_symbol: HashMap<i32, String>,
    subscribed_symbols: Vec<String>,
    positions: BTreeMap<String, Position>,
    last_prices: HashMap<String, f64>,
    last_bids: HashMap<String, f64>,
    last_asks: HashMap<String, f64>,
    cash_balances: BTreeMap<String, f64>,
    equity: f64,
    buying_power: Option<f64>,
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
            req_id_to_symbol: HashMap::new(),
            subscribed_symbols: Vec::new(),
            positions: BTreeMap::new(),
            last_prices: HashMap::new(),
            last_bids: HashMap::new(),
            last_asks: HashMap::new(),
            cash_balances: BTreeMap::new(),
            equity: 0.0,
            buying_power: None,
            account_id: None,
            order_seq: 0,
        }
    }

    pub fn into_socket(self) -> Option<IbkrSocket> {
        self.socket
    }

    pub fn server_version(&self) -> Option<i32> {
        self.socket.as_ref().map(|s| s.server_version)
    }

    pub fn startup_warnings(&self) -> Vec<String> {
        self.socket
            .as_ref()
            .map(|s| s.startup_warnings.clone())
            .unwrap_or_default()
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
        self.subscribed_symbols = symbols
            .iter()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect();
        self.req_id_to_symbol.clear();
        let _ = sock.req_market_data_type(self.cfg.market_data_type).await;
        for (i, norm) in self.subscribed_symbols.iter().enumerate() {
            let req_id = (i as i32) + 1001;
            let contract = IbkrContractSpec::from_config(norm, &self.cfg);
            sock.req_mkt_data(req_id, &contract, false).await?;
            self.req_id_to_symbol.insert(req_id, norm.clone());
            if self.cfg.tick_by_tick_hft && i < 3 {
                let tbt_id = 3001 + (i as i32);
                let _ = sock
                    .req_tick_by_tick_data(tbt_id, &contract, "BidAsk")
                    .await;
                self.req_id_to_symbol.insert(tbt_id, norm.clone());
            }
        }
        let acct = sock.verified_account.clone();
        let _ = sock.req_account_updates(true, &acct).await;
        let _ = sock.req_positions().await;
        let _ = sock.req_open_orders().await;
        let _ = sock.req_executions(9001, &acct).await;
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
        let mut wire_orders = build_ibkr_wire_orders(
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
            self.cfg.outside_rth || req.extended_hours,
        );
        if let Some(dq) = req.display_qty {
            if dq.is_finite() && dq > 0.0 && dq < req.quantity {
                if let Some(parent_wo) = wire_orders.first_mut() {
                    parent_wo.display_size = dq.round().max(1.0) as i32;
                }
            }
        }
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
            parent_algo_id: req.parent_algo_id.clone(),
            extended_hours: req.extended_hours,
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

    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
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
        let mut existing = self
            .open_orders
            .get(&ib_id)
            .cloned()
            .ok_or_else(|| anyhow!("IBKR order not found in open orders cache: {order_id}"))?;
        if let Some(lp) = new_limit_price.filter(|p| *p > 0.0) {
            existing.limit_price = Some(lp);
        }
        if let Some(qty) = new_quantity.filter(|q| *q > 0.0) {
            existing.quantity = qty;
        }
        existing.updated_ts_ns = now_ns();
        let contract = IbkrContractSpec::from_config(&existing.symbol, &self.cfg);
        let mut id_cursor = ib_id;
        let wire_orders = build_ibkr_wire_orders(
            &mut id_cursor,
            existing.side,
            existing.order_type,
            existing.quantity,
            existing.limit_price,
            existing.stop_price,
            existing.trailing_amount,
            existing.trailing_pct,
            existing.take_profit,
            existing.stop_loss,
            existing.time_in_force,
            &sock.verified_account,
            &existing.client_order_id,
            self.cfg.outside_rth || existing.extended_hours,
        );
        if let Some(parent_wo) = wire_orders.first() {
            sock.place_order(&contract, parent_wo).await?;
        }
        self.open_orders.insert(ib_id, existing.clone());
        Ok(existing)
    }

    fn effective_taker_fee_bps(&self) -> f64 {
        1.2
    }

    fn effective_maker_fee_bps(&self) -> f64 {
        0.8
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
        let sym_u = symbol.to_uppercase();
        let existing_bid = self
            .open_orders
            .values()
            .find(|o| o.symbol == sym_u && o.side == OrderSide::Buy && o.tag == tag)
            .cloned();
        let existing_ask = self
            .open_orders
            .values()
            .find(|o| o.symbol == sym_u && o.side == OrderSide::Sell && o.tag == tag)
            .cloned();
        let mut out = Vec::new();
        for (side, target_px, target_sz, ex_opt) in [
            (
                OrderSide::Buy,
                bid_price.filter(|p| *p > 0.0 && bid_size > 0.0),
                bid_size,
                existing_bid,
            ),
            (
                OrderSide::Sell,
                ask_price.filter(|p| *p > 0.0 && ask_size > 0.0),
                ask_size,
                existing_ask,
            ),
        ] {
            match (target_px, ex_opt) {
                (Some(px), Some(ex)) => {
                    let same_px = ex
                        .limit_price
                        .map(|old| (old - px).abs() <= 1e-9)
                        .unwrap_or(false);
                    if same_px && target_sz <= ex.quantity + 1e-12 {
                        if let Ok(o) = self.amend_order(&ex.id, Some(px), Some(target_sz)).await {
                            out.push(o);
                            continue;
                        }
                    }
                    let _ = self.cancel_order(&ex.id).await;
                    let mut req =
                        OrderRequest::simple(sym_u.clone(), side, OrderType::Limit, target_sz);
                    req.limit_price = Some(px);
                    req.tag = tag.to_string();
                    out.push(self.submit_order(&req, px).await?);
                }
                (Some(px), None) => {
                    let mut req =
                        OrderRequest::simple(sym_u.clone(), side, OrderType::Limit, target_sz);
                    req.limit_price = Some(px);
                    req.tag = tag.to_string();
                    out.push(self.submit_order(&req, px).await?);
                }
                (None, Some(ex)) => {
                    let _ = self.cancel_order(&ex.id).await;
                }
                (None, None) => {}
            }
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
        let effective_wait = if wait.is_zero() {
            Duration::from_millis(3)
        } else {
            wait
        };
        let sock = match self.socket.as_mut() {
            Some(s) => s,
            None => {
                if !self.cfg.auto_reconnect {
                    return Err(anyhow!("IBKR TWS adapter is not connected"));
                }
                let syms = self.subscribed_symbols.clone();
                let backoff = Duration::from_millis(self.cfg.reconnect_initial_backoff_ms.max(25));
                tokio::time::sleep(backoff).await;
                match IbkrSocket::connect_and_handshake(&self.cfg, Duration::from_secs(5)).await {
                    Ok(s) => {
                        self.account_id = Some(s.verified_account.clone());
                        self.socket = Some(s);
                        let _ = self.subscribe_market_data(&syms, false).await;
                        return Ok(Some(BrokerEvent::Warning(
                            "Reconnected to IBKR TWS/Gateway and re-subscribed streams.".into(),
                        )));
                    }
                    Err(e) => {
                        return Ok(Some(BrokerEvent::Warning(format!(
                            "IBKR reconnect attempt failed: {e}"
                        ))));
                    }
                }
            }
        };
        match tokio::time::timeout(effective_wait, sock.recv_event()).await {
            Err(_) => Ok(None),
            Ok(Ok(IbkrInboundEvent::TickPrice {
                req_id,
                tick_type,
                price,
                size,
            })) => {
                if price.is_finite() && price > 0.0 {
                    if let Some(sym) = self.req_id_to_symbol.get(&req_id).cloned() {
                        match tick_type {
                            1 => {
                                self.last_bids.insert(sym.clone(), price);
                            }
                            2 => {
                                self.last_asks.insert(sym.clone(), price);
                            }
                            4 | 9 => {
                                self.last_prices.insert(sym.clone(), price);
                            }
                            _ => {}
                        }
                        if matches!(tick_type, 1 | 2 | 4 | 9) {
                            let last_px = self.last_prices.get(&sym).copied().unwrap_or(price);
                            let bid = self.last_bids.get(&sym).copied().unwrap_or(last_px);
                            let ask = self.last_asks.get(&sym).copied().unwrap_or(last_px);
                            return Ok(Some(BrokerEvent::Tick(Tick {
                                symbol: sym,
                                ts_ns: now_ns(),
                                price: last_px,
                                size: size.max(1.0),
                                bid,
                                ask,
                                bid_size: size.max(1.0),
                                ask_size: size.max(1.0),
                            })));
                        }
                    }
                }
                Ok(None)
            }
            Ok(Ok(IbkrInboundEvent::TickByTickBidAsk {
                req_id,
                time_epoch,
                bid_price,
                ask_price,
                bid_size,
                ask_size,
            })) => {
                if let Some(sym) = self.req_id_to_symbol.get(&req_id).cloned() {
                    if bid_price.is_finite() && bid_price > 0.0 {
                        self.last_bids.insert(sym.clone(), bid_price);
                    }
                    if ask_price.is_finite() && ask_price > 0.0 {
                        self.last_asks.insert(sym.clone(), ask_price);
                    }
                    let mid = if bid_price > 0.0 && ask_price > 0.0 {
                        (bid_price + ask_price) * 0.5
                    } else {
                        bid_price.max(ask_price)
                    };
                    if mid.is_finite() && mid > 0.0 {
                        self.last_prices.insert(sym.clone(), mid);
                        let ts_ns = if time_epoch > 0 {
                            time_epoch.saturating_mul(1_000_000_000)
                        } else {
                            now_ns()
                        };
                        return Ok(Some(BrokerEvent::Tick(Tick {
                            symbol: sym.clone(),
                            ts_ns,
                            price: mid,
                            size: (bid_size + ask_size).max(1.0),
                            bid: self.last_bids.get(&sym).copied().unwrap_or(bid_price),
                            ask: self.last_asks.get(&sym).copied().unwrap_or(ask_price),
                            bid_size: bid_size.max(1.0),
                            ask_size: ask_size.max(1.0),
                        })));
                    }
                }
                Ok(None)
            }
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
            Ok(Ok(IbkrInboundEvent::ExecutionData {
                order_id,
                symbol,
                exec_id,
                side,
                shares,
                price,
                cum_qty,
                avg_price,
                ..
            })) => {
                let sym = symbol.trim().to_uppercase();
                let ord_side = if side.eq_ignore_ascii_case("SLD") {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                if let Some(ord) = self.open_orders.get_mut(&order_id) {
                    ord.filled_qty = cum_qty.max(ord.filled_qty);
                    if avg_price > 0.0 {
                        ord.avg_fill_price = avg_price;
                    }
                    if ord.filled_qty >= ord.quantity - 1e-9 && ord.quantity > 0.0 {
                        ord.status = OrderStatus::Filled;
                    } else if ord.filled_qty > 0.0 {
                        ord.status = OrderStatus::PartiallyFilled;
                    }
                    ord.updated_ts_ns = now_ns();
                }
                let signed_delta = match ord_side {
                    OrderSide::Buy => shares,
                    OrderSide::Sell => -shares,
                };
                let entry = self
                    .positions
                    .entry(sym.clone())
                    .or_insert_with(|| make_ibkr_position(&sym, 0.0, price, price, None, 0.0));
                let next_qty = entry.quantity + signed_delta;
                if next_qty.abs() <= 1e-12 {
                    self.positions.remove(&sym);
                } else {
                    entry.quantity = next_qty;
                    if price > 0.0 {
                        entry.market_price = price;
                        entry.avg_cost = if avg_price > 0.0 { avg_price } else { price };
                    }
                }
                let fill = Fill {
                    fill_id: format!("ib-e-{exec_id}"),
                    order_id: format!("ib-{order_id}"),
                    symbol: sym,
                    side: ord_side,
                    quantity: shares,
                    price,
                    fee: 0.0,
                    slippage: 0.0,
                    ts_ns: now_ns(),
                    realized_pnl: 0.0,
                    is_maker: false,
                };
                Ok(Some(BrokerEvent::Fill(fill)))
            }
            Ok(Ok(IbkrInboundEvent::CommissionReport {
                exec_id,
                commission,
                realized_pnl,
                ..
            })) => Ok(Some(BrokerEvent::CommissionUpdate {
                fill_id: format!("ib-e-{exec_id}"),
                fee: if commission.is_finite() {
                    commission.max(0.0)
                } else {
                    0.0
                },
                realized_pnl: if realized_pnl.is_finite() {
                    realized_pnl
                } else {
                    0.0
                },
            })),
            Ok(Ok(IbkrInboundEvent::AccountValue {
                key,
                value,
                currency,
                account,
            })) => {
                if let Ok(num) = value.trim().parse::<f64>() {
                    if num.is_finite() {
                        let ccy = if currency.trim().is_empty() {
                            self.cfg.currency.clone()
                        } else {
                            currency.trim().to_uppercase()
                        };
                        match key.as_str() {
                            "TotalCashBalance" | "CashBalance" => {
                                self.cash_balances.insert(ccy, num);
                                let acct_id = if account.trim().is_empty() {
                                    self.account_id.clone().unwrap_or_default()
                                } else {
                                    account
                                };
                                let cash = self
                                    .cash_balances
                                    .get(&self.cfg.currency)
                                    .copied()
                                    .unwrap_or(num);
                                return Ok(Some(BrokerEvent::Account(BrokerAccountSnapshot {
                                    account_id: acct_id,
                                    currency: self.cfg.currency.clone(),
                                    cash,
                                    equity: self.equity,
                                    buying_power: self.buying_power,
                                    positions: self.positions.clone(),
                                    cash_balances: self.cash_balances.clone(),
                                })));
                            }
                            "NetLiquidation" => {
                                self.equity = num;
                            }
                            "BuyingPower" => {
                                self.buying_power = Some(num);
                            }
                            _ => {}
                        }
                    }
                }
                Ok(None)
            }
            Ok(Ok(IbkrInboundEvent::PortfolioValue {
                symbol,
                position,
                market_price,
                avg_cost,
                unrealized_pnl,
                realized_pnl,
                ..
            })) => {
                let sym = symbol.trim().to_uppercase();
                if position.abs() <= 1e-12 {
                    self.positions.remove(&sym);
                } else {
                    self.positions.insert(
                        sym.clone(),
                        make_ibkr_position(
                            &sym,
                            position,
                            avg_cost,
                            market_price,
                            Some(unrealized_pnl),
                            realized_pnl,
                        ),
                    );
                }
                Ok(None)
            }
            Ok(Ok(IbkrInboundEvent::Position(pos))) => {
                let sym = pos.symbol.trim().to_uppercase();
                if pos.quantity.abs() <= 1e-12 {
                    self.positions.remove(&sym);
                } else {
                    self.positions.insert(
                        sym.clone(),
                        make_ibkr_position(
                            &sym,
                            pos.quantity,
                            pos.avg_cost,
                            pos.avg_cost,
                            None,
                            0.0,
                        ),
                    );
                }
                Ok(None)
            }
            Ok(Ok(IbkrInboundEvent::Error { message, .. })) => {
                Ok(Some(BrokerEvent::Warning(message)))
            }
            Ok(Ok(_)) => Ok(None),
            Ok(Err(e)) => {
                self.socket = None;
                if self.cfg.auto_reconnect {
                    Ok(Some(BrokerEvent::Warning(format!(
                        "IBKR socket interrupted ({e}); scheduling auto-reconnect."
                    ))))
                } else {
                    Ok(Some(BrokerEvent::Disconnected(e.to_string())))
                }
            }
        }
    }

    async fn submit_combo(
        &mut self,
        combo: &quantlab_core::ComboOrderRequest,
        _ref_price: f64,
    ) -> Result<(Vec<Order>, Vec<String>)> {
        let sock = self
            .socket
            .as_mut()
            .ok_or_else(|| anyhow!("IBKR TWS adapter is not connected"))?;
        if combo.legs.len() < 2 || combo.legs.len() > 4 {
            anyhow::bail!(
                "IBKR BAG combo requires 2 to 4 legs (got {})",
                combo.legs.len()
            );
        }
        let ts_ns = now_ns();
        self.order_seq += 1;
        let bag_id = sock.allocate_order_id();
        let order_ref = format!("ql:bag:{}", self.order_seq);
        let underlying = combo.underlying.trim().to_uppercase();
        let bag_contract = crate::ibkr::IbkrContractSpec {
            con_id: 0,
            symbol: underlying.clone(),
            sec_type: "BAG".to_string(),
            last_trade_date_or_contract_month: String::new(),
            strike: 0.0,
            right: String::new(),
            multiplier: String::new(),
            exchange: "SMART".to_string(),
            primary_exchange: String::new(),
            currency: if self.cfg.currency.trim().is_empty() {
                "USD".to_string()
            } else {
                self.cfg.currency.trim().to_uppercase()
            },
            local_symbol: String::new(),
            trading_class: String::new(),
        };
        let mut ib_legs = Vec::with_capacity(combo.legs.len());
        let warnings = Vec::new();
        for (idx, leg) in combo.legs.iter().enumerate() {
            let sym = leg.symbol.trim().to_uppercase();
            let con_id = leg
                .con_id
                .filter(|&id| id > 0)
                .or_else(|| {
                    self.cfg
                        .contracts
                        .get(&sym)
                        .and_then(|o| o.con_id)
                        .filter(|&id| id > 0)
                })
                .ok_or_else(|| {
                    anyhow!(
                        "IBKR BAG combo rejected: leg {} ({sym}) is missing a verified con_id (set ComboLeg.con_id or ibkr.contracts[\"{sym}\"].con_id)",
                        idx + 1
                    )
                })?;
            ib_legs.push(crate::ibkr::IbkrComboLeg {
                con_id,
                ratio: leg.ratio.max(1) as i32,
                action: match leg.side {
                    OrderSide::Buy => "BUY".to_string(),
                    OrderSide::Sell => "SELL".to_string(),
                },
                exchange: "SMART".to_string(),
            });
        }
        let wire_order = crate::ibkr::IbkrWireOrder {
            order_id: bag_id,
            action: "BUY".to_string(),
            total_quantity: combo.quantity,
            order_type: if combo.net_limit_price.is_some() {
                "LMT".to_string()
            } else {
                "MKT".to_string()
            },
            lmt_price: combo.net_limit_price,
            aux_price: None,
            trailing_percent: None,
            tif: "DAY".to_string(),
            oca_group: String::new(),
            oca_type: 0,
            account: sock.verified_account.clone(),
            order_ref: order_ref.clone(),
            transmit: true,
            parent_id: 0,
            outside_rth: self.cfg.outside_rth,
            display_size: 0,
        };
        sock.place_combo_order(&bag_contract, &ib_legs, &wire_order)
            .await?;
        let ql_id = format!("ib-bag-{bag_id}");
        let ord = Order {
            id: ql_id.clone(),
            client_order_id: order_ref,
            symbol: underlying,
            side: OrderSide::Buy,
            order_type: if combo.net_limit_price.is_some() {
                OrderType::Limit
            } else {
                OrderType::Market
            },
            quantity: combo.quantity,
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: combo.net_limit_price,
            stop_price: None,
            trailing_amount: None,
            trailing_pct: None,
            take_profit: None,
            stop_loss: None,
            oco_group: combo.combo_id.clone(),
            time_in_force: quantlab_core::TimeInForce::Day,
            post_only: false,
            queue_ahead_qty: 0.0,
            effective_ts_ns: ts_ns,
            pending_cancel_ts_ns: None,
            parent_algo_id: None,
            extended_hours: false,
            status: OrderStatus::PendingSubmit,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: ts_ns,
            updated_ts_ns: ts_ns,
            reject_reason: None,
            tag: if combo.tag.is_empty() {
                format!("bag:{bag_id}")
            } else {
                combo.tag.clone()
            },
        };
        self.ql_to_ib.insert(ql_id, bag_id);
        self.open_orders.insert(bag_id, ord.clone());
        Ok((vec![ord], warnings))
    }

    fn restore_account_state(&mut self, acct: &BrokerAccountSnapshot, open_orders: &[Order]) {
        self.positions = acct.positions.clone();
        if !acct.cash_balances.is_empty() {
            self.cash_balances = acct.cash_balances.clone();
        }
        if acct.equity.is_finite() && acct.equity > 0.0 {
            self.equity = acct.equity;
        }
        for ord in open_orders {
            if !ord.status.is_open() {
                continue;
            }
            if let Some(ib_id) = ord
                .id
                .strip_prefix("ib-bag-")
                .or_else(|| ord.id.strip_prefix("ib-"))
                .and_then(|s| s.parse::<i64>().ok())
            {
                self.ql_to_ib.insert(ord.id.clone(), ib_id);
                self.open_orders.insert(ib_id, ord.clone());
            }
        }
    }

    fn order_transport_mode(&self) -> &'static str {
        "ibkr_socket"
    }
}
