use quantlab_core::{
    Bar, ExecutionConfig, Fill, MarketEvent, Order, OrderRequest, OrderSide, OrderStatus,
    OrderType, Tick, TimeInForce, TimestampNs,
};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

use crate::portfolio::PortfolioAccountant;
use crate::risk::RiskGate;

/// Deterministic low-latency OMS & Matching Engine supporting Market, Limit, Stop, StopLimit,
/// TrailingStop (ratcheting), and Bracket / OCO (One-Cancels-the-Other) orders.
pub struct MatchingEngine {
    pub config: ExecutionConfig,
    pub open_orders: Vec<Order>,
    pub all_orders: Vec<Order>,
    pub fills: Vec<Fill>,
}

impl MatchingEngine {
    pub fn new(config: ExecutionConfig) -> Self {
        Self {
            config: config.normalized(),
            open_orders: Vec::new(),
            all_orders: Vec::new(),
            fills: Vec::new(),
        }
    }

    pub fn submit_order(
        &mut self,
        req: OrderRequest,
        ts_ns: TimestampNs,
        ref_price: f64,
        bid_ask: Option<(f64, f64)>,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) -> (Order, Option<Fill>) {
        let snap = portfolio.snapshot(ts_ns);
        let id = Uuid::new_v4().to_string();
        let client_order_id = req
            .client_order_id
            .clone()
            .unwrap_or_else(|| format!("QL-{}", &id[..8]));
        let symbol = req.symbol.to_uppercase();

        let decision = risk.check_order(&req, ref_price, &snap);
        if !decision.approved {
            let rejected = Order {
                id,
                client_order_id,
                symbol,
                side: req.side,
                order_type: req.order_type,
                quantity: req.quantity,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: req.limit_price,
                stop_price: req.stop_price,
                trailing_amount: req.trailing_amount,
                trailing_pct: req.trailing_pct,
                oco_group: req.oco_group,
                time_in_force: req.time_in_force,
                status: OrderStatus::RiskRejected,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: decision.reason,
                tag: req.tag,
            };
            self.all_orders.push(rejected.clone());
            return (rejected, None);
        }

        if !self.config.allow_short && req.side == OrderSide::Sell {
            let cur_qty = snap
                .positions
                .get(&symbol)
                .map(|p| p.quantity)
                .unwrap_or(0.0);
            if req.quantity > cur_qty + 1e-9 {
                let rejected = Order {
                    id,
                    client_order_id,
                    symbol,
                    side: req.side,
                    order_type: req.order_type,
                    quantity: req.quantity,
                    filled_qty: 0.0,
                    avg_fill_price: 0.0,
                    limit_price: req.limit_price,
                    stop_price: req.stop_price,
                    trailing_amount: req.trailing_amount,
                    trailing_pct: req.trailing_pct,
                    oco_group: req.oco_group,
                    time_in_force: req.time_in_force,
                    status: OrderStatus::RiskRejected,
                    fee: 0.0,
                    slippage: 0.0,
                    created_ts_ns: ts_ns,
                    updated_ts_ns: ts_ns,
                    reject_reason: Some("Short selling disabled by account/brokerage model".into()),
                    tag: req.tag,
                };
                self.all_orders.push(rejected.clone());
                return (rejected, None);
            }
        }

        // Initialize initial stop_price for TrailingStop based on current reference price
        let initial_stop = if req.order_type == OrderType::TrailingStop && req.stop_price.is_none() {
            let dist = if let Some(amt) = req.trailing_amount {
                amt.abs()
            } else if let Some(pct) = req.trailing_pct {
                ref_price * (pct.abs() / 100.0)
            } else {
                ref_price * 0.02
            };
            Some(match req.side {
                OrderSide::Sell => (ref_price - dist).max(1e-8),
                OrderSide::Buy => ref_price + dist,
            })
        } else {
            req.stop_price
        };

        let attached_tp = req.take_profit;
        let attached_sl = req.stop_loss;

        let mut order = Order {
            id,
            client_order_id,
            symbol: symbol.clone(),
            side: req.side,
            order_type: req.order_type,
            quantity: req.quantity,
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: req.limit_price,
            stop_price: initial_stop,
            trailing_amount: req.trailing_amount,
            trailing_pct: req.trailing_pct,
            oco_group: req.oco_group,
            time_in_force: req.time_in_force,
            status: OrderStatus::Accepted,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: ts_ns,
            updated_ts_ns: ts_ns,
            reject_reason: None,
            tag: req.tag,
        };

        if order.order_type == OrderType::Market {
            let base_px = match (order.side, bid_ask) {
                (OrderSide::Buy, Some((_, ask))) if ask > 0.0 => ask,
                (OrderSide::Sell, Some((bid, _))) if bid > 0.0 => bid,
                _ => {
                    let half_spread = (self.config.spread_bps / 10_000.0) * 0.5;
                    match order.side {
                        OrderSide::Buy => ref_price * (1.0 + half_spread),
                        OrderSide::Sell => ref_price * (1.0 - half_spread),
                    }
                }
            };
            let fill = self.execute_fill(&mut order, base_px, ts_ns, portfolio);
            self.all_orders.push(order.clone());
            self.fills.push(fill.clone());
            self.cancel_oco_siblings(&order, ts_ns);
            self.spawn_bracket_children(&order, attached_tp, attached_sl, ts_ns);
            return (order, Some(fill));
        }

        if order.order_type == OrderType::Limit {
            if let Some(lim) = order.limit_price {
                let marketable = match order.side {
                    OrderSide::Buy => ref_price <= lim,
                    OrderSide::Sell => ref_price >= lim,
                };
                if marketable {
                    let fill_px = match order.side {
                        OrderSide::Buy => ref_price.min(lim),
                        OrderSide::Sell => ref_price.max(lim),
                    };
                    let fill = self.execute_fill(&mut order, fill_px, ts_ns, portfolio);
                    self.all_orders.push(order.clone());
                    self.fills.push(fill.clone());
                    self.cancel_oco_siblings(&order, ts_ns);
                    self.spawn_bracket_children(&order, attached_tp, attached_sl, ts_ns);
                    return (order, Some(fill));
                }
            }
        }

        self.open_orders.push(order.clone());
        self.all_orders.push(order.clone());
        (order, None)
    }

    fn spawn_bracket_children(
        &mut self,
        parent: &Order,
        take_profit: Option<f64>,
        stop_loss: Option<f64>,
        ts_ns: TimestampNs,
    ) {
        if take_profit.is_none() && stop_loss.is_none() {
            return;
        }
        let exit_side = match parent.side {
            OrderSide::Buy => OrderSide::Sell,
            OrderSide::Sell => OrderSide::Buy,
        };
        let oco_id = format!("oco-{}", &parent.id[..8]);

        if let Some(tp) = take_profit.filter(|v| *v > 0.0) {
            let tp_id = Uuid::new_v4().to_string();
            let tp_ord = Order {
                id: tp_id.clone(),
                client_order_id: format!("TP-{}", &tp_id[..8]),
                symbol: parent.symbol.clone(),
                side: exit_side,
                order_type: OrderType::Limit,
                quantity: parent.quantity,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: Some(tp),
                stop_price: None,
                trailing_amount: None,
                trailing_pct: None,
                oco_group: Some(oco_id.clone()),
                time_in_force: TimeInForce::Gtc,
                status: OrderStatus::Accepted,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: None,
                tag: "bracket-tp".into(),
            };
            self.open_orders.push(tp_ord.clone());
            self.all_orders.push(tp_ord);
        }

        if let Some(sl) = stop_loss.filter(|v| *v > 0.0) {
            let sl_id = Uuid::new_v4().to_string();
            let sl_ord = Order {
                id: sl_id.clone(),
                client_order_id: format!("SL-{}", &sl_id[..8]),
                symbol: parent.symbol.clone(),
                side: exit_side,
                order_type: OrderType::Stop,
                quantity: parent.quantity,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: None,
                stop_price: Some(sl),
                trailing_amount: None,
                trailing_pct: None,
                oco_group: Some(oco_id),
                time_in_force: TimeInForce::Gtc,
                status: OrderStatus::Accepted,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: None,
                tag: "bracket-sl".into(),
            };
            self.open_orders.push(sl_ord.clone());
            self.all_orders.push(sl_ord);
        }
    }

    fn cancel_oco_siblings(&mut self, filled_order: &Order, ts_ns: TimestampNs) {
        let Some(ref gid) = filled_order.oco_group else {
            return;
        };
        let mut cancelled_ids = Vec::new();
        self.open_orders.retain(|o| {
            if o.id != filled_order.id && o.oco_group.as_deref() == Some(gid.as_str()) {
                cancelled_ids.push(o.id.clone());
                false
            } else {
                true
            }
        });
        for cid in cancelled_ids {
            if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == cid) {
                existing.status = OrderStatus::Cancelled;
                existing.updated_ts_ns = ts_ns;
            }
        }
    }

    pub fn cancel_order(&mut self, order_id: &str, ts_ns: TimestampNs) -> Option<Order> {
        let pos = self
            .open_orders
            .iter()
            .position(|o| o.id == order_id || o.client_order_id == order_id)?;
        let mut ord = self.open_orders.remove(pos);
        ord.status = OrderStatus::Cancelled;
        ord.updated_ts_ns = ts_ns;
        if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == ord.id) {
            existing.status = OrderStatus::Cancelled;
            existing.updated_ts_ns = ts_ns;
        }
        Some(ord)
    }

    pub fn update_order(
        &mut self,
        order_id: &str,
        quantity: Option<f64>,
        limit_price: Option<f64>,
        stop_price: Option<f64>,
        ts_ns: TimestampNs,
    ) -> bool {
        if let Some(ord) = self
            .open_orders
            .iter_mut()
            .find(|o| o.id == order_id || o.client_order_id == order_id)
        {
            if let Some(q) = quantity.filter(|v| *v > 0.0) {
                ord.quantity = q;
            }
            if limit_price.is_some() {
                ord.limit_price = limit_price;
            }
            if stop_price.is_some() {
                ord.stop_price = stop_price;
            }
            ord.updated_ts_ns = ts_ns;
            let snap = ord.clone();
            if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == snap.id) {
                *existing = snap;
            }
            return true;
        }
        false
    }

    pub fn cancel_all(&mut self, symbol: Option<&str>, ts_ns: TimestampNs) -> Vec<Order> {
        let mut cancelled = Vec::new();
        let sym_filter = symbol.map(|s| s.to_uppercase());
        self.open_orders.retain(|ord| {
            let matches = match &sym_filter {
                Some(s) => ord.symbol == *s,
                None => true,
            };
            if matches {
                let mut c = ord.clone();
                c.status = OrderStatus::Cancelled;
                c.updated_ts_ns = ts_ns;
                cancelled.push(c);
                false
            } else {
                true
            }
        });
        for c in &cancelled {
            if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == c.id) {
                existing.status = OrderStatus::Cancelled;
                existing.updated_ts_ns = ts_ns;
            }
        }
        cancelled
    }

    pub fn match_resting_orders(
        &mut self,
        event: &MarketEvent,
        portfolio: &mut PortfolioAccountant,
    ) -> Vec<(Order, Fill)> {
        if self.open_orders.is_empty() {
            return Vec::new();
        }
        let mut executed = Vec::new();
        let mut cancelled_oco_groups: Vec<String> = Vec::new();
        let mut remaining = Vec::with_capacity(self.open_orders.len());
        let open = std::mem::take(&mut self.open_orders);
        let ts_ns = event.ts_ns();

        for mut ord in open {
            if let Some(ref gid) = ord.oco_group {
                if cancelled_oco_groups.contains(gid) {
                    ord.status = OrderStatus::Cancelled;
                    ord.updated_ts_ns = ts_ns;
                    if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == ord.id) {
                        *existing = ord;
                    }
                    continue;
                }
            }
            if ord.symbol != event.symbol() {
                remaining.push(ord);
                continue;
            }
            let trigger_px = match event {
                MarketEvent::Bar(bar) => check_and_ratchet_bar(&mut ord, bar),
                MarketEvent::Tick(tick) => check_and_ratchet_tick(&mut ord, tick),
                MarketEvent::OrderBook(_) => None,
            };
            if let Some(px) = trigger_px {
                let fill = self.execute_fill(&mut ord, px, ts_ns, portfolio);
                if let Some(ref gid) = ord.oco_group {
                    cancelled_oco_groups.push(gid.clone());
                }
                if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == ord.id) {
                    *existing = ord.clone();
                }
                self.fills.push(fill.clone());
                executed.push((ord, fill));
            } else {
                if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == ord.id) {
                    existing.stop_price = ord.stop_price;
                }
                remaining.push(ord);
            }
        }

        // Also purge any earlier siblings in `remaining` belonging to triggered OCO groups
        if !cancelled_oco_groups.is_empty() {
            remaining.retain(|ord| {
                if let Some(ref gid) = ord.oco_group {
                    if cancelled_oco_groups.contains(gid) {
                        if let Some(existing) = self.all_orders.iter_mut().find(|o| o.id == ord.id)
                        {
                            existing.status = OrderStatus::Cancelled;
                            existing.updated_ts_ns = ts_ns;
                        }
                        return false;
                    }
                }
                true
            });
        }

        self.open_orders = remaining;
        executed
    }

    fn execute_fill(
        &self,
        order: &mut Order,
        base_price: f64,
        ts_ns: TimestampNs,
        portfolio: &mut PortfolioAccountant,
    ) -> Fill {
        let slip_rate = match order.order_type {
            OrderType::Limit => 0.0,
            _ => self.config.slippage_bps / 10_000.0,
        };
        let fill_price = match order.side {
            OrderSide::Buy => base_price * (1.0 + slip_rate),
            OrderSide::Sell => (base_price * (1.0 - slip_rate)).max(1e-8),
        };
        let slippage_cost = (fill_price - base_price).abs() * order.quantity;
        let notional = fill_price * order.quantity;
        let fee = (notional * (self.config.fee_bps / 10_000.0)).max(self.config.min_fee);

        order.filled_qty = order.quantity;
        order.avg_fill_price = fill_price;
        order.fee = fee;
        order.slippage = slippage_cost;
        order.status = OrderStatus::Filled;
        order.updated_ts_ns = ts_ns;

        let mut fill = Fill {
            fill_id: Uuid::new_v4().to_string(),
            order_id: order.id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            quantity: order.quantity,
            price: fill_price,
            fee,
            slippage: slippage_cost,
            ts_ns,
            realized_pnl: 0.0,
        };
        portfolio.apply_fill(&mut fill);
        fill
    }

    pub fn build_target_weight_order(
        symbol: &str,
        target_weight: f64,
        tag: String,
        portfolio: &PortfolioAccountant,
        prices: &HashMap<String, f64>,
    ) -> Option<OrderRequest> {
        let sym = symbol.to_uppercase();
        let px = *prices.get(&sym)?;
        if px <= 0.0 {
            return None;
        }
        let snap = portfolio.snapshot(0);
        let target_value = snap.equity * target_weight;
        let current_qty = snap
            .positions
            .get(&sym)
            .map(|p| p.quantity)
            .unwrap_or(0.0);
        let target_qty = target_value / px;
        let delta = target_qty - current_qty;
        if delta.abs() * px < 1.0 {
            return None;
        }
        let mut req = OrderRequest::simple(
            sym,
            if delta > 0.0 { OrderSide::Buy } else { OrderSide::Sell },
            OrderType::Market,
            delta.abs(),
        );
        req.tag = tag;
        Some(req)
    }

    /// Generates sell-first then buy rebalancing orders across multiple assets.
    pub fn build_portfolio_rebalance_orders(
        targets: &BTreeMap<String, f64>,
        tag: &str,
        portfolio: &PortfolioAccountant,
        prices: &HashMap<String, f64>,
    ) -> Vec<OrderRequest> {
        let mut sells = Vec::new();
        let mut buys = Vec::new();

        // First liquidate symbols held that are omitted from target weights
        for sym in portfolio.positions.keys() {
            if !targets.contains_key(sym) {
                if let Some(req) = Self::build_target_weight_order(
                    sym,
                    0.0,
                    tag.to_string(),
                    portfolio,
                    prices,
                ) {
                    sells.push(req);
                }
            }
        }

        for (sym, &weight) in targets {
            if let Some(req) =
                Self::build_target_weight_order(sym, weight, tag.to_string(), portfolio, prices)
            {
                if req.side == OrderSide::Sell {
                    sells.push(req);
                } else {
                    buys.push(req);
                }
            }
        }
        sells.extend(buys);
        sells
    }
}

fn check_and_ratchet_bar(ord: &mut Order, bar: &Bar) -> Option<f64> {
    match ord.order_type {
        OrderType::Limit => {
            let lim = ord.limit_price?;
            match ord.side {
                OrderSide::Buy if bar.low <= lim => Some(lim.min(bar.open)),
                OrderSide::Sell if bar.high >= lim => Some(lim.max(bar.open)),
                _ => None,
            }
        }
        OrderType::Stop => {
            let stp = ord.stop_price?;
            match ord.side {
                OrderSide::Buy if bar.high >= stp => Some(stp.max(bar.open)),
                OrderSide::Sell if bar.low <= stp => Some(stp.min(bar.open)),
                _ => None,
            }
        }
        OrderType::StopLimit => {
            let stp = ord.stop_price?;
            let lim = ord.limit_price?;
            match ord.side {
                OrderSide::Buy if bar.high >= stp && bar.low <= lim => Some(lim),
                OrderSide::Sell if bar.low <= stp && bar.high >= lim => Some(lim),
                _ => None,
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(bar.open);
            // Check trigger first against conservative bar extreme, then ratchet on favorable extreme
            match ord.side {
                OrderSide::Sell => {
                    if bar.low <= cur_stop {
                        return Some(cur_stop.min(bar.open));
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| bar.high * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = bar.high - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    None
                }
                OrderSide::Buy => {
                    if bar.high >= cur_stop {
                        return Some(cur_stop.max(bar.open));
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| bar.low * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = bar.low + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    None
                }
            }
        }
        OrderType::Market => Some(bar.open),
    }
}

fn check_and_ratchet_tick(ord: &mut Order, tick: &Tick) -> Option<f64> {
    match ord.order_type {
        OrderType::Limit => {
            let lim = ord.limit_price?;
            match ord.side {
                OrderSide::Buy if tick.ask <= lim => Some(tick.ask),
                OrderSide::Sell if tick.bid >= lim => Some(tick.bid),
                _ => None,
            }
        }
        OrderType::Stop => {
            let stp = ord.stop_price?;
            match ord.side {
                OrderSide::Buy if tick.price >= stp => Some(tick.ask),
                OrderSide::Sell if tick.price <= stp => Some(tick.bid),
                _ => None,
            }
        }
        OrderType::StopLimit => {
            let stp = ord.stop_price?;
            let lim = ord.limit_price?;
            match ord.side {
                OrderSide::Buy if tick.price >= stp && tick.ask <= lim => Some(tick.ask),
                OrderSide::Sell if tick.price <= stp && tick.bid >= lim => Some(tick.bid),
                _ => None,
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(tick.price);
            match ord.side {
                OrderSide::Sell => {
                    if tick.bid <= cur_stop {
                        return Some(tick.bid);
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| tick.bid * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = tick.bid - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    None
                }
                OrderSide::Buy => {
                    if tick.ask >= cur_stop {
                        return Some(tick.ask);
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| tick.ask * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = tick.ask + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    None
                }
            }
        }
        OrderType::Market => Some(tick.price),
    }
}
