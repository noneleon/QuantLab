use quantlab_core::{
    Bar, BarFillMode, ExecutionConfig, Fill, MarketEvent, Order, OrderRequest, OrderSide,
    OrderStatus, OrderType, Tick, TimeInForce, TimestampNs,
};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

use crate::portfolio::PortfolioAccountant;
use crate::risk::RiskGate;

/// Deterministic low-latency HFT & Institutional OMS / Matching Engine supporting:
/// - Market, Limit, Post-Only (GTX), IOC/FOK, Stop, StopLimit, TrailingStop, and Bracket/OCO
/// - Causal Bar Execution (`BarFillMode::NextBarOpen` default, optional `SameBarClose`)
/// - Maker Rebates vs. Taker Fees
/// - Symmetric Microsecond Order-Entry & Cancel Gateway Latency (`simulated_latency_us`)
/// - FIFO Queue-Position & Trade-At-Touch / Trade-Through Partial & Full Fills (`queue_position_model`)
/// - Atomic Two-Sided Market-Maker Quote Replace (`sync_two_sided_quotes`) preserving queue priority
pub struct MatchingEngine {
    pub config: ExecutionConfig,
    pub open_orders: Vec<Order>,
    pub all_orders: Vec<Order>,
    pub fills: Vec<Fill>,
    order_idx_by_id: HashMap<String, usize>,
}

impl MatchingEngine {
    pub fn new(config: ExecutionConfig) -> Self {
        Self {
            config: config.normalized(),
            open_orders: Vec::new(),
            all_orders: Vec::new(),
            fills: Vec::new(),
            order_idx_by_id: HashMap::new(),
        }
    }

    #[inline]
    fn record_order(&mut self, ord: Order) {
        let idx = self.all_orders.len();
        self.order_idx_by_id.insert(ord.id.clone(), idx);
        self.all_orders.push(ord);
    }

    #[inline]
    fn sync_recorded_order(&mut self, ord: &Order) {
        if let Some(&idx) = self.order_idx_by_id.get(&ord.id) {
            self.all_orders[idx] = ord.clone();
        }
    }

    #[inline]
    fn cancel_recorded_by_id(&mut self, order_id: &str, ts_ns: TimestampNs) {
        if let Some(&idx) = self.order_idx_by_id.get(order_id) {
            self.all_orders[idx].status = OrderStatus::Cancelled;
            self.all_orders[idx].updated_ts_ns = ts_ns;
        }
    }

    fn latency_ns(&self) -> i64 {
        (self.config.simulated_latency_us as i64).saturating_mul(1_000)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn submit_order(
        &mut self,
        req: OrderRequest,
        ts_ns: TimestampNs,
        ref_price: f64,
        bid_ask: Option<(f64, f64)>,
        is_bar_event: bool,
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
        let lat_ns = self.latency_ns();
        let defer_to_next_bar =
            is_bar_event && self.config.bar_fill_mode == BarFillMode::NextBarOpen;
        let eff_ts_ns = if defer_to_next_bar {
            ts_ns.saturating_add(lat_ns.max(1))
        } else {
            ts_ns.saturating_add(lat_ns)
        };

        let decision = risk.check_order(&req, ref_price, &snap, &self.config, &self.open_orders);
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
                take_profit: req.take_profit,
                stop_loss: req.stop_loss,
                oco_group: req.oco_group,
                time_in_force: req.time_in_force,
                post_only: req.post_only,
                queue_ahead_qty: 0.0,
                effective_ts_ns: eff_ts_ns,
                pending_cancel_ts_ns: None,
                status: OrderStatus::RiskRejected,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: decision.reason,
                tag: req.tag,
            };
            self.record_order(rejected.clone());
            return (rejected, None);
        }

        let initial_stop =
            if req.order_type == OrderType::TrailingStop && req.stop_price.is_none() {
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

        let init_queue = if self.config.queue_position_model && req.order_type == OrderType::Limit {
            -1.0 // Sentinel: capture live book queue depth when order reaches book at effective_ts_ns
        } else {
            0.0
        };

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
            take_profit: req.take_profit,
            stop_loss: req.stop_loss,
            oco_group: req.oco_group,
            time_in_force: req.time_in_force,
            post_only: req.post_only,
            queue_ahead_qty: init_queue,
            effective_ts_ns: eff_ts_ns,
            pending_cancel_ts_ns: None,
            status: OrderStatus::Accepted,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: ts_ns,
            updated_ts_ns: ts_ns,
            reject_reason: None,
            tag: req.tag,
        };

        // Check Post-Only (GTX) spread-crossing rule immediately against known quote
        if order.order_type == OrderType::Limit && order.post_only {
            if let Some(lim) = order.limit_price {
                let crosses = match (order.side, bid_ask) {
                    (OrderSide::Buy, Some((_, ask))) if ask > 0.0 => lim >= ask - 1e-12,
                    (OrderSide::Sell, Some((bid, _))) if bid > 0.0 => lim <= bid + 1e-12,
                    (OrderSide::Buy, _) => lim >= ref_price,
                    (OrderSide::Sell, _) => lim <= ref_price,
                };
                if crosses {
                    order.status = OrderStatus::Cancelled;
                    order.reject_reason =
                        Some("Post-Only order cancelled: would cross spread as taker".into());
                    self.record_order(order.clone());
                    return (order, None);
                }
            }
        }

        // If gateway latency is simulated (> 0 us) OR causal NextBarOpen mode is active on a Bar
        // event, orders travel to the book and execute at `effective_ts_ns` (next bar open / next
        // tick after wire delay), eliminating same-bar close look-ahead bias and the 0us->1us jump!
        if self.config.simulated_latency_us > 0 || defer_to_next_bar {
            self.open_orders.push(order.clone());
            self.record_order(order.clone());
            return (order, None);
        }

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
            let qty = order.quantity;
            let fill = self.execute_fill_qty(&mut order, qty, base_px, false, ts_ns, portfolio);
            self.record_order(order.clone());
            self.fills.push(fill.clone());
            self.cancel_oco_siblings(&order, ts_ns);
            self.spawn_bracket_children(&order, fill.quantity, fill.price, ts_ns, risk, portfolio);
            return (order, Some(fill));
        }

        if order.order_type == OrderType::Limit {
            if let Some(lim) = order.limit_price {
                let opp_quote = match (order.side, bid_ask) {
                    (OrderSide::Buy, Some((_, ask))) if ask > 0.0 => ask,
                    (OrderSide::Sell, Some((bid, _))) if bid > 0.0 => bid,
                    _ => ref_price,
                };
                let marketable = match order.side {
                    OrderSide::Buy => opp_quote <= lim + 1e-12,
                    OrderSide::Sell => opp_quote >= lim - 1e-12,
                };
                if marketable {
                    let fill_px = match order.side {
                        OrderSide::Buy => opp_quote.min(lim),
                        OrderSide::Sell => opp_quote.max(lim),
                    };
                    let qty = order.quantity;
                    let fill =
                        self.execute_fill_qty(&mut order, qty, fill_px, false, ts_ns, portfolio);
                    self.record_order(order.clone());
                    self.fills.push(fill.clone());
                    self.cancel_oco_siblings(&order, ts_ns);
                    self.spawn_bracket_children(
                        &order,
                        fill.quantity,
                        fill.price,
                        ts_ns,
                        risk,
                        portfolio,
                    );
                    return (order, Some(fill));
                } else if matches!(order.time_in_force, TimeInForce::Ioc | TimeInForce::Fok) {
                    order.status = OrderStatus::Expired;
                    self.record_order(order.clone());
                    return (order, None);
                }
            }
        }

        self.open_orders.push(order.clone());
        self.record_order(order.clone());
        (order, None)
    }

    /// Atomic HFT Market-Maker two-sided quote updater:
    /// Preserves existing resting Bid or Ask quote (and its FIFO queue position!) if its price
    /// is within `price_tolerance_bps` of the new target price; otherwise replaces that side.
    #[allow(clippy::too_many_arguments)]
    pub fn sync_two_sided_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        price_tolerance_bps: f64,
        tag_prefix: &str,
        ts_ns: TimestampNs,
        ref_price: f64,
        bid_ask: Option<(f64, f64)>,
        is_bar_event: bool,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) {
        let sym = symbol.to_uppercase();
        let tol = price_tolerance_bps.max(0.0);
        let bid_tag = if tag_prefix.is_empty() {
            "hft-mm-bid".to_string()
        } else {
            format!("{tag_prefix}-bid")
        };
        let ask_tag = if tag_prefix.is_empty() {
            "hft-mm-ask".to_string()
        } else {
            format!("{tag_prefix}-ask")
        };

        // --- BID SIDE ---
        let existing_bid = self
            .open_orders
            .iter()
            .find(|o| {
                o.symbol == sym
                    && o.side == OrderSide::Buy
                    && o.tag == bid_tag
                    && o.pending_cancel_ts_ns.is_none()
            })
            .map(|o| {
                (
                    o.id.clone(),
                    o.limit_price.unwrap_or(0.0),
                    o.quantity - o.filled_qty,
                )
            });

        match bid_price.filter(|p| *p > 0.0 && bid_size > 1e-12) {
            Some(target_bp) => {
                let keep = existing_bid
                    .as_ref()
                    .map(|(_, cur_px, rem_q)| {
                        let diff_bps = ((cur_px - target_bp).abs() / target_bp) * 10_000.0;
                        diff_bps <= tol && (*rem_q - bid_size).abs() <= bid_size * 0.25
                    })
                    .unwrap_or(false);
                if !keep {
                    if let Some((old_id, _, _)) = existing_bid {
                        self.cancel_order(&old_id, ts_ns);
                    }
                    let mut req =
                        OrderRequest::simple(sym.clone(), OrderSide::Buy, OrderType::Limit, bid_size);
                    req.limit_price = Some(target_bp);
                    req.post_only = true;
                    req.tag = bid_tag;
                    let _ = self.submit_order(
                        req,
                        ts_ns,
                        ref_price,
                        bid_ask,
                        is_bar_event,
                        risk,
                        portfolio,
                    );
                }
            }
            None => {
                if let Some((old_id, _, _)) = existing_bid {
                    self.cancel_order(&old_id, ts_ns);
                }
            }
        }

        // --- ASK SIDE ---
        let existing_ask = self
            .open_orders
            .iter()
            .find(|o| {
                o.symbol == sym
                    && o.side == OrderSide::Sell
                    && o.tag == ask_tag
                    && o.pending_cancel_ts_ns.is_none()
            })
            .map(|o| {
                (
                    o.id.clone(),
                    o.limit_price.unwrap_or(0.0),
                    o.quantity - o.filled_qty,
                )
            });

        match ask_price.filter(|p| *p > 0.0 && ask_size > 1e-12) {
            Some(target_ap) => {
                let keep = existing_ask
                    .as_ref()
                    .map(|(_, cur_px, rem_q)| {
                        let diff_bps = ((cur_px - target_ap).abs() / target_ap) * 10_000.0;
                        diff_bps <= tol && (*rem_q - ask_size).abs() <= ask_size * 0.25
                    })
                    .unwrap_or(false);
                if !keep {
                    if let Some((old_id, _, _)) = existing_ask {
                        self.cancel_order(&old_id, ts_ns);
                    }
                    let mut req =
                        OrderRequest::simple(sym, OrderSide::Sell, OrderType::Limit, ask_size);
                    req.limit_price = Some(target_ap);
                    req.post_only = true;
                    req.tag = ask_tag;
                    let _ = self.submit_order(
                        req,
                        ts_ns,
                        ref_price,
                        bid_ask,
                        is_bar_event,
                        risk,
                        portfolio,
                    );
                }
            }
            None => {
                if let Some((old_id, _, _)) = existing_ask {
                    self.cancel_order(&old_id, ts_ns);
                }
            }
        }
    }

    fn spawn_bracket_children(
        &mut self,
        parent: &Order,
        filled_qty: f64,
        ref_price: f64,
        ts_ns: TimestampNs,
        risk: &RiskGate,
        portfolio: &PortfolioAccountant,
    ) {
        let take_profit = parent.take_profit.filter(|v| v.is_finite() && *v > 0.0);
        let stop_loss = parent.stop_loss.filter(|v| v.is_finite() && *v > 0.0);
        if (take_profit.is_none() && stop_loss.is_none()) || filled_qty <= 1e-12 {
            return;
        }
        let exit_side = match parent.side {
            OrderSide::Buy => OrderSide::Sell,
            OrderSide::Sell => OrderSide::Buy,
        };
        let suffix = Uuid::new_v4().to_string();
        let oco_id = format!("oco-{}-{}", &parent.id[..8], &suffix[..4]);
        let eff_ts = ts_ns.saturating_add(self.latency_ns().max(1));
        let snap = portfolio.snapshot(ts_ns);

        if let Some(tp) = take_profit {
            let mut tp_req =
                OrderRequest::simple(parent.symbol.clone(), exit_side, OrderType::Limit, filled_qty);
            tp_req.limit_price = Some(tp);
            tp_req.oco_group = Some(oco_id.clone());
            tp_req.tag = "bracket-tp".into();

            let decision =
                risk.check_order(&tp_req, ref_price, &snap, &self.config, &self.open_orders);
            let tp_id = Uuid::new_v4().to_string();
            let tp_ord = Order {
                id: tp_id.clone(),
                client_order_id: format!("TP-{}", &tp_id[..8]),
                symbol: parent.symbol.clone(),
                side: exit_side,
                order_type: OrderType::Limit,
                quantity: filled_qty,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: Some(tp),
                stop_price: None,
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: Some(oco_id.clone()),
                time_in_force: TimeInForce::Gtc,
                post_only: false,
                queue_ahead_qty: 0.0,
                effective_ts_ns: eff_ts,
                pending_cancel_ts_ns: None,
                status: if decision.approved {
                    OrderStatus::Accepted
                } else {
                    OrderStatus::RiskRejected
                },
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: decision.reason,
                tag: "bracket-tp".into(),
            };
            if decision.approved {
                self.open_orders.push(tp_ord.clone());
            }
            self.record_order(tp_ord);
        }

        if let Some(sl) = stop_loss {
            let mut sl_req =
                OrderRequest::simple(parent.symbol.clone(), exit_side, OrderType::Stop, filled_qty);
            sl_req.stop_price = Some(sl);
            sl_req.oco_group = Some(oco_id.clone());
            sl_req.tag = "bracket-sl".into();

            let decision =
                risk.check_order(&sl_req, ref_price, &snap, &self.config, &self.open_orders);
            let sl_id = Uuid::new_v4().to_string();
            let sl_ord = Order {
                id: sl_id.clone(),
                client_order_id: format!("SL-{}", &sl_id[..8]),
                symbol: parent.symbol.clone(),
                side: exit_side,
                order_type: OrderType::Stop,
                quantity: filled_qty,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: None,
                stop_price: Some(sl),
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: Some(oco_id),
                time_in_force: TimeInForce::Gtc,
                post_only: false,
                queue_ahead_qty: 0.0,
                effective_ts_ns: eff_ts,
                pending_cancel_ts_ns: None,
                status: if decision.approved {
                    OrderStatus::Accepted
                } else {
                    OrderStatus::RiskRejected
                },
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: decision.reason,
                tag: "bracket-sl".into(),
            };
            if decision.approved {
                self.open_orders.push(sl_ord.clone());
            }
            self.record_order(sl_ord);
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
            self.cancel_recorded_by_id(&cid, ts_ns);
        }
    }

    pub fn cancel_order(&mut self, order_id: &str, ts_ns: TimestampNs) -> Option<Order> {
        let pos = self
            .open_orders
            .iter()
            .position(|o| o.id == order_id || o.client_order_id == order_id)?;

        // Symmetric cancel latency: when simulated_latency_us > 0, cancel travels across the wire
        // and the order stays live on the book (exposed to adverse selection) until cancel_eff_ts!
        let lat_ns = self.latency_ns();
        if lat_ns > 0 {
            let cancel_eff = ts_ns.saturating_add(lat_ns);
            let ord = &mut self.open_orders[pos];
            ord.pending_cancel_ts_ns = Some(
                ord.pending_cancel_ts_ns
                    .map_or(cancel_eff, |prev| prev.min(cancel_eff)),
            );
            ord.updated_ts_ns = ts_ns;
            let snap = ord.clone();
            self.sync_recorded_order(&snap);
            return Some(snap);
        }

        let mut ord = self.open_orders.remove(pos);
        ord.status = OrderStatus::Cancelled;
        ord.updated_ts_ns = ts_ns;
        self.cancel_recorded_by_id(&ord.id, ts_ns);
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
        let lat_ns = self.latency_ns();
        let queue_model = self.config.queue_position_model;
        if let Some(ord) = self
            .open_orders
            .iter_mut()
            .find(|o| o.id == order_id || o.client_order_id == order_id)
        {
            if ord.pending_cancel_ts_ns.is_some() {
                return false;
            }
            if let Some(q) = quantity.filter(|v| *v > 0.0) {
                if q > ord.quantity && queue_model {
                    ord.queue_ahead_qty = -1.0; // Size increase loses FIFO queue priority
                }
                ord.quantity = q;
            }
            if let Some(new_lim) = limit_price {
                if ord
                    .limit_price
                    .map(|old| (old - new_lim).abs() > 1e-12)
                    .unwrap_or(true)
                    && queue_model
                {
                    ord.queue_ahead_qty = -1.0; // Price change resets FIFO queue position
                }
                ord.limit_price = Some(new_lim);
            }
            if stop_price.is_some() {
                ord.stop_price = stop_price;
            }
            ord.effective_ts_ns = ts_ns.saturating_add(lat_ns);
            ord.updated_ts_ns = ts_ns;
            let snap = ord.clone();
            self.sync_recorded_order(&snap);
            return true;
        }
        false
    }

    pub fn cancel_all(&mut self, symbol: Option<&str>, ts_ns: TimestampNs) -> Vec<Order> {
        let mut cancelled = Vec::new();
        let sym_filter = symbol.map(|s| s.to_uppercase());
        let lat_ns = self.latency_ns();

        if lat_ns > 0 {
            let cancel_eff = ts_ns.saturating_add(lat_ns);
            let mut updated_snaps = Vec::new();
            for ord in &mut self.open_orders {
                let matches = match &sym_filter {
                    Some(s) => ord.symbol == *s,
                    None => true,
                };
                if matches {
                    ord.pending_cancel_ts_ns = Some(
                        ord.pending_cancel_ts_ns
                            .map_or(cancel_eff, |prev| prev.min(cancel_eff)),
                    );
                    ord.updated_ts_ns = ts_ns;
                    let snap = ord.clone();
                    updated_snaps.push(snap.clone());
                    cancelled.push(snap);
                }
            }
            for s in &updated_snaps {
                self.sync_recorded_order(s);
            }
            return cancelled;
        }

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
            self.cancel_recorded_by_id(&c.id, ts_ns);
        }
        cancelled
    }

    pub fn match_resting_orders(
        &mut self,
        event: &MarketEvent,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) -> Vec<(Order, Fill)> {
        if self.open_orders.is_empty() {
            return Vec::new();
        }
        let mut executed = Vec::new();
        let mut cancelled_oco_groups: Vec<String> = Vec::new();
        let mut bracket_spawns: Vec<(Order, f64, f64)> = Vec::new();
        let mut remaining = Vec::with_capacity(self.open_orders.len());
        let mut open = std::mem::take(&mut self.open_orders);
        let ts_ns = event.ts_ns();

        // On Bar events, evaluate protective Stop / TrailingStop / StopLimit orders BEFORE
        // Limit (Take-Profit) orders so if a single bar touches both OCO TP and SL, the
        // pessimistic Stop-Loss-First rule deterministically triggers instead of optimistic TP!
        if matches!(event, MarketEvent::Bar(_)) {
            open.sort_by_key(|o| match o.order_type {
                OrderType::Market => 0u8,
                OrderType::Stop | OrderType::TrailingStop | OrderType::StopLimit => 1u8,
                OrderType::Limit => 2u8,
            });
        }

        for mut ord in open {
            // Complete in-flight cancels whose wire latency has elapsed before matching.
            if let Some(cancel_ts) = ord.pending_cancel_ts_ns {
                if ts_ns >= cancel_ts {
                    ord.status = OrderStatus::Cancelled;
                    ord.updated_ts_ns = cancel_ts;
                    self.sync_recorded_order(&ord);
                    continue;
                }
            }

            if let Some(ref gid) = ord.oco_group {
                if cancelled_oco_groups.contains(gid) {
                    ord.status = OrderStatus::Cancelled;
                    ord.updated_ts_ns = ts_ns;
                    self.sync_recorded_order(&ord);
                    continue;
                }
            }
            if ord.symbol != event.symbol() || ts_ns < ord.effective_ts_ns {
                remaining.push(ord);
                continue;
            }

            let rem_qty = (ord.quantity - ord.filled_qty).max(0.0);
            if rem_qty <= 1e-12 {
                continue;
            }

            let outcome = match event {
                MarketEvent::Bar(bar) => check_and_ratchet_bar(&mut ord, bar, rem_qty),
                MarketEvent::Tick(tick) => check_and_ratchet_tick(
                    &mut ord,
                    tick,
                    rem_qty,
                    self.config.queue_position_model,
                ),
                MarketEvent::OrderBook(ob) => {
                    if let (Some(b0), Some(a0)) = (ob.bids.first(), ob.asks.first()) {
                        let synth = Tick {
                            symbol: ob.symbol.clone(),
                            ts_ns: ob.ts_ns,
                            price: (b0.price + a0.price) * 0.5,
                            size: 0.0,
                            bid: b0.price,
                            ask: a0.price,
                            bid_size: b0.size,
                            ask_size: a0.size,
                        };
                        check_and_ratchet_tick(
                            &mut ord,
                            &synth,
                            rem_qty,
                            self.config.queue_position_model,
                        )
                    } else {
                        MatchOutcome::Resting
                    }
                }
            };

            match outcome {
                MatchOutcome::Fill {
                    price,
                    qty,
                    is_maker,
                } => {
                    let fill =
                        self.execute_fill_qty(&mut ord, qty, price, is_maker, ts_ns, portfolio);
                    let fully_filled = ord.status == OrderStatus::Filled;
                    if fully_filled {
                        if let Some(ref gid) = ord.oco_group {
                            cancelled_oco_groups.push(gid.clone());
                        }
                    } else if matches!(ord.time_in_force, TimeInForce::Ioc) {
                        ord.status = OrderStatus::Cancelled;
                    }
                    if ord.take_profit.is_some() || ord.stop_loss.is_some() {
                        bracket_spawns.push((ord.clone(), fill.quantity, fill.price));
                    }
                    self.sync_recorded_order(&ord);
                    self.fills.push(fill.clone());
                    executed.push((ord.clone(), fill));
                    if ord.status.is_open() {
                        remaining.push(ord);
                    }
                }
                MatchOutcome::ExpireOrReject(reason) => {
                    ord.status = OrderStatus::Cancelled;
                    ord.reject_reason = reason;
                    ord.updated_ts_ns = ts_ns;
                    self.sync_recorded_order(&ord);
                }
                MatchOutcome::Resting => {
                    if matches!(ord.time_in_force, TimeInForce::Ioc | TimeInForce::Fok) {
                        ord.status = OrderStatus::Expired;
                        ord.updated_ts_ns = ts_ns;
                        self.sync_recorded_order(&ord);
                    } else {
                        if let Some(&idx) = self.order_idx_by_id.get(&ord.id) {
                            self.all_orders[idx].order_type = ord.order_type;
                            self.all_orders[idx].stop_price = ord.stop_price;
                            self.all_orders[idx].queue_ahead_qty = ord.queue_ahead_qty;
                        }
                        remaining.push(ord);
                    }
                }
            }
        }

        if !cancelled_oco_groups.is_empty() {
            let mut oco_cancelled = Vec::new();
            remaining.retain(|ord| {
                if let Some(ref gid) = ord.oco_group {
                    if cancelled_oco_groups.contains(gid) {
                        oco_cancelled.push(ord.id.clone());
                        return false;
                    }
                }
                true
            });
            for cid in oco_cancelled {
                self.cancel_recorded_by_id(&cid, ts_ns);
            }
        }

        self.open_orders = remaining;

        // Spawn persistent Bracket TP/SL children for any resting/delayed parent orders that filled.
        for (parent, filled_qty, fill_px) in bracket_spawns {
            self.spawn_bracket_children(&parent, filled_qty, fill_px, ts_ns, risk, portfolio);
        }

        executed
    }

    fn execute_fill_qty(
        &self,
        order: &mut Order,
        fill_qty: f64,
        base_price: f64,
        is_maker: bool,
        ts_ns: TimestampNs,
        portfolio: &mut PortfolioAccountant,
    ) -> Fill {
        let slip_rate = if is_maker || order.order_type == OrderType::Limit {
            0.0
        } else {
            self.config.slippage_bps / 10_000.0
        };
        let fill_price = match order.side {
            OrderSide::Buy => base_price * (1.0 + slip_rate),
            OrderSide::Sell => (base_price * (1.0 - slip_rate)).max(1e-8),
        };
        let slippage_cost = (fill_price - base_price).abs() * fill_qty;
        let notional = fill_price * fill_qty;

        let fee_bps = if is_maker {
            self.config.maker_fee_bps.unwrap_or(self.config.fee_bps)
        } else {
            self.config.taker_fee_bps.unwrap_or(self.config.fee_bps)
        };
        let raw_fee = notional * (fee_bps / 10_000.0);
        let fee = if fee_bps < 0.0 {
            raw_fee // Negative fee = Maker Rebate credited directly to portfolio cash
        } else {
            raw_fee.max(self.config.min_fee)
        };

        let prev_filled = order.filled_qty;
        let new_filled = (prev_filled + fill_qty).min(order.quantity);
        order.avg_fill_price = if new_filled > 1e-12 {
            (prev_filled * order.avg_fill_price + fill_qty * fill_price) / new_filled
        } else {
            fill_price
        };
        order.filled_qty = new_filled;
        order.fee += fee;
        order.slippage += slippage_cost;
        order.status = if order.filled_qty + 1e-9 >= order.quantity {
            OrderStatus::Filled
        } else {
            OrderStatus::PartiallyFilled
        };
        order.updated_ts_ns = ts_ns;

        let mut fill = Fill {
            fill_id: Uuid::new_v4().to_string(),
            order_id: order.id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            quantity: fill_qty,
            price: fill_price,
            fee,
            slippage: slippage_cost,
            ts_ns,
            realized_pnl: 0.0,
            is_maker,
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
            if delta > 0.0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            OrderType::Market,
            delta.abs(),
        );
        req.tag = tag;
        Some(req)
    }

    /// QuantConnect-style Portfolio Construction / Rebalancing:
    /// Generates sells first (to free cash/margin) then buys to match target weights.
    pub fn build_portfolio_rebalance_orders(
        targets: &BTreeMap<String, f64>,
        tag: &str,
        portfolio: &PortfolioAccountant,
        prices: &HashMap<String, f64>,
    ) -> Vec<OrderRequest> {
        let mut sells = Vec::new();
        let mut buys = Vec::new();

        // Liquidate positions not present in target map
        for (sym, pos) in &portfolio.positions {
            if !targets.contains_key(sym) && pos.quantity.abs() > 1e-12 {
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

enum MatchOutcome {
    Resting,
    Fill {
        price: f64,
        qty: f64,
        is_maker: bool,
    },
    ExpireOrReject(Option<String>),
}

fn check_and_ratchet_bar(ord: &mut Order, bar: &Bar, rem_qty: f64) -> MatchOutcome {
    match ord.order_type {
        OrderType::Limit => {
            let Some(lim) = ord.limit_price else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if bar.low <= lim => MatchOutcome::Fill {
                    price: lim.min(bar.open),
                    qty: rem_qty,
                    is_maker: bar.open > lim,
                },
                OrderSide::Sell if bar.high >= lim => MatchOutcome::Fill {
                    price: lim.max(bar.open),
                    qty: rem_qty,
                    is_maker: bar.open < lim,
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::Stop => {
            let Some(stp) = ord.stop_price else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if bar.high >= stp => MatchOutcome::Fill {
                    price: stp.max(bar.open),
                    qty: rem_qty,
                    is_maker: false,
                },
                OrderSide::Sell if bar.low <= stp => MatchOutcome::Fill {
                    price: stp.min(bar.open),
                    qty: rem_qty,
                    is_maker: false,
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::StopLimit => {
            // Causal intrabar OHLC path:
            // - Bullish bar (close >= open): Open -> Low -> High -> Close
            // - Bearish bar (close < open):  Open -> High -> Low -> Close
            // Once the stop price is triggered, the order converts to a resting Limit order
            // so it can only fill on price excursions AFTER the stop trigger!
            let (Some(stp), Some(lim)) = (ord.stop_price, ord.limit_price) else {
                return MatchOutcome::Resting;
            };
            let bullish = bar.close >= bar.open;
            match ord.side {
                OrderSide::Buy => {
                    if bar.high < stp {
                        return MatchOutcome::Resting;
                    }
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let trigger_px = stp.max(bar.open);
                    if trigger_px <= lim + 1e-12 {
                        return MatchOutcome::Fill {
                            price: trigger_px.min(lim),
                            qty: rem_qty,
                            is_maker: false,
                        };
                    }
                    let post_trigger_low = if bullish { bar.close } else { bar.low };
                    if post_trigger_low <= lim + 1e-12 {
                        MatchOutcome::Fill {
                            price: lim,
                            qty: rem_qty,
                            is_maker: true,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
                OrderSide::Sell => {
                    if bar.low > stp {
                        return MatchOutcome::Resting;
                    }
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let trigger_px = stp.min(bar.open);
                    if trigger_px >= lim - 1e-12 {
                        return MatchOutcome::Fill {
                            price: trigger_px.max(lim),
                            qty: rem_qty,
                            is_maker: false,
                        };
                    }
                    let post_trigger_high = if bullish { bar.high } else { bar.close };
                    if post_trigger_high >= lim - 1e-12 {
                        MatchOutcome::Fill {
                            price: lim,
                            qty: rem_qty,
                            is_maker: true,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(bar.open);
            match ord.side {
                OrderSide::Sell => {
                    if bar.low <= cur_stop {
                        return MatchOutcome::Fill {
                            price: cur_stop.min(bar.open),
                            qty: rem_qty,
                            is_maker: false,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| bar.high * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = bar.high - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
                OrderSide::Buy => {
                    if bar.high >= cur_stop {
                        return MatchOutcome::Fill {
                            price: cur_stop.max(bar.open),
                            qty: rem_qty,
                            is_maker: false,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| bar.low * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = bar.low + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
            }
        }
        OrderType::Market => MatchOutcome::Fill {
            price: bar.open,
            qty: rem_qty,
            is_maker: false,
        },
    }
}

fn check_and_ratchet_tick(
    ord: &mut Order,
    tick: &Tick,
    rem_qty: f64,
    queue_model: bool,
) -> MatchOutcome {
    match ord.order_type {
        OrderType::Market => {
            let px = match ord.side {
                OrderSide::Buy if tick.ask > 0.0 => tick.ask,
                OrderSide::Sell if tick.bid > 0.0 => tick.bid,
                _ => tick.price,
            };
            MatchOutcome::Fill {
                price: px,
                qty: rem_qty,
                is_maker: false,
            }
        }
        OrderType::Limit => {
            let Some(lim) = ord.limit_price else {
                return MatchOutcome::Resting;
            };

            // First time reaching book after simulated_latency_us: check Post-Only or initialize FIFO queue
            if ord.queue_ahead_qty < 0.0 {
                let crosses = match ord.side {
                    OrderSide::Buy => tick.ask > 0.0 && lim >= tick.ask - 1e-12,
                    OrderSide::Sell => tick.bid > 0.0 && lim <= tick.bid + 1e-12,
                };
                if crosses {
                    if ord.post_only {
                        return MatchOutcome::ExpireOrReject(Some(
                            "Post-Only order cancelled on arrival: quote crossed".into(),
                        ));
                    }
                    let taker_px = match ord.side {
                        OrderSide::Buy => tick.ask.min(lim),
                        OrderSide::Sell => tick.bid.max(lim),
                    };
                    ord.queue_ahead_qty = 0.0;
                    return MatchOutcome::Fill {
                        price: taker_px,
                        qty: rem_qty,
                        is_maker: false,
                    };
                }
                ord.queue_ahead_qty = if queue_model {
                    match ord.side {
                        OrderSide::Buy => {
                            if tick.bid > 0.0 && ((lim - tick.bid).abs() / tick.bid) <= 0.0003 {
                                tick.bid_size.max(0.0)
                            } else if lim > tick.bid {
                                0.0 // Price-improved inside the spread -> front of queue!
                            } else {
                                (tick.bid_size * 0.5).max(0.0)
                            }
                        }
                        OrderSide::Sell => {
                            if tick.ask > 0.0 && ((lim - tick.ask).abs() / tick.ask) <= 0.0003 {
                                tick.ask_size.max(0.0)
                            } else if lim < tick.ask {
                                0.0 // Price-improved inside the spread -> front of queue!
                            } else {
                                (tick.ask_size * 0.5).max(0.0)
                            }
                        }
                    }
                } else {
                    0.0
                };
            }

            // 1. Price Trade-Through (opposing quote crossed strictly past or onto our passive limit)
            let trade_through = match ord.side {
                OrderSide::Buy => tick.ask > 0.0 && tick.ask <= lim - 1e-12,
                OrderSide::Sell => tick.bid > 0.0 && tick.bid >= lim + 1e-12,
            };
            if trade_through {
                ord.queue_ahead_qty = 0.0;
                return MatchOutcome::Fill {
                    price: lim,
                    qty: rem_qty,
                    is_maker: true,
                };
            }

            // 2. Trade-At-Touch (aggressor trade printed at or through our limit price)
            let touched = match ord.side {
                OrderSide::Buy => {
                    (tick.price > 0.0 && tick.price <= lim + 1e-12)
                        || (tick.ask > 0.0 && tick.ask <= lim + 1e-12)
                }
                OrderSide::Sell => {
                    (tick.price > 0.0 && tick.price >= lim - 1e-12)
                        || (tick.bid > 0.0 && tick.bid >= lim - 1e-12)
                }
            };

            if touched {
                if !queue_model {
                    return MatchOutcome::Fill {
                        price: lim,
                        qty: rem_qty,
                        is_maker: true,
                    };
                }
                let vol = tick.size.max(0.0);
                if vol <= 0.0 {
                    return MatchOutcome::Resting;
                }
                if vol <= ord.queue_ahead_qty {
                    ord.queue_ahead_qty -= vol;
                    return MatchOutcome::Resting;
                }
                let avail = vol - ord.queue_ahead_qty;
                ord.queue_ahead_qty = 0.0;
                let fill_q = avail.min(rem_qty);
                if matches!(ord.time_in_force, TimeInForce::Fok) && fill_q + 1e-9 < rem_qty {
                    return MatchOutcome::ExpireOrReject(Some("FOK insufficient liquidity".into()));
                }
                if fill_q > 1e-12 {
                    return MatchOutcome::Fill {
                        price: lim,
                        qty: fill_q,
                        is_maker: true,
                    };
                }
            }

            MatchOutcome::Resting
        }
        OrderType::Stop => {
            let Some(stp) = ord.stop_price else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if tick.price >= stp => MatchOutcome::Fill {
                    price: if tick.ask > 0.0 { tick.ask } else { tick.price },
                    qty: rem_qty,
                    is_maker: false,
                },
                OrderSide::Sell if tick.price <= stp => MatchOutcome::Fill {
                    price: if tick.bid > 0.0 { tick.bid } else { tick.price },
                    qty: rem_qty,
                    is_maker: false,
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::StopLimit => {
            let (Some(stp), Some(lim)) = (ord.stop_price, ord.limit_price) else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if tick.price >= stp => {
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let ask = if tick.ask > 0.0 { tick.ask } else { tick.price };
                    if ask <= lim + 1e-12 {
                        MatchOutcome::Fill {
                            price: ask,
                            qty: rem_qty,
                            is_maker: false,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
                OrderSide::Sell if tick.price <= stp => {
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let bid = if tick.bid > 0.0 { tick.bid } else { tick.price };
                    if bid >= lim - 1e-12 {
                        MatchOutcome::Fill {
                            price: bid,
                            qty: rem_qty,
                            is_maker: false,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(tick.price);
            match ord.side {
                OrderSide::Sell => {
                    if tick.bid <= cur_stop {
                        return MatchOutcome::Fill {
                            price: tick.bid,
                            qty: rem_qty,
                            is_maker: false,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| tick.bid * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = tick.bid - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
                OrderSide::Buy => {
                    if tick.ask >= cur_stop {
                        return MatchOutcome::Fill {
                            price: tick.ask,
                            qty: rem_qty,
                            is_maker: false,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| tick.ask * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = tick.ask + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{BrokeragePreset, RiskConfig};

    #[test]
    fn fifo_queue_position_and_maker_rebate_and_post_only_work() {
        let mut cfg = ExecutionConfig::default();
        cfg.brokerage_preset = BrokeragePreset::HftMakerRebate;
        cfg.simulated_latency_us = 200; // 200 us gateway latency
        let mut engine = MatchingEngine::new(cfg);
        let mut portfolio = PortfolioAccountant::new(100_000.0);
        let risk = RiskGate::new(RiskConfig::default(), 100_000.0);

        // 1. Post-Only crossing spread -> rejected immediately
        let mut cross_req =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
        cross_req.limit_price = Some(100.10);
        cross_req.post_only = true;
        let (rej, fill0) = engine.submit_order(
            cross_req,
            1_000_000,
            100.05,
            Some((100.00, 100.10)),
            false,
            &risk,
            &mut portfolio,
        );
        assert!(fill0.is_none());
        assert_eq!(rej.status, OrderStatus::Cancelled);

        // 2. Passive Post-Only Bid at 100.00 submitted at t = 1_000_000 ns (effective at 1_200_000 ns)
        let mut mm_bid =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 2.0);
        mm_bid.limit_price = Some(100.00);
        mm_bid.post_only = true;
        let (ord, _) = engine.submit_order(
            mm_bid,
            1_000_000,
            100.05,
            Some((100.00, 100.10)),
            false,
            &risk,
            &mut portfolio,
        );
        assert_eq!(ord.effective_ts_ns, 1_200_000);

        // Tick before latency arrival (t = 1_100_000 ns) -> must NOT fill!
        let early_tick = MarketEvent::Tick(Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_100_000,
            price: 100.00,
            size: 50.0,
            bid: 100.00,
            ask: 100.10,
            bid_size: 10.0,
            ask_size: 10.0,
        });
        assert!(engine
            .match_resting_orders(&early_tick, &risk, &mut portfolio)
            .is_empty());

        // Tick after latency arrival (t = 1_250_000 ns): joins behind bid_size = 10.0; size = 6.0 drains queue to 4.0
        let drain_tick = MarketEvent::Tick(Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_250_000,
            price: 100.00,
            size: 6.0,
            bid: 100.00,
            ask: 100.10,
            bid_size: 10.0,
            ask_size: 10.0,
        });
        assert!(engine
            .match_resting_orders(&drain_tick, &risk, &mut portfolio)
            .is_empty());
        assert!((engine.open_orders[0].queue_ahead_qty - 4.0).abs() < 1e-9);

        // Next sell hit at 100.00 with size = 5.0 -> clears remaining 4.0 queue and partially fills 1.0 of our 2.0 order!
        let partial_tick = MarketEvent::Tick(Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_300_000,
            price: 100.00,
            size: 5.0,
            bid: 100.00,
            ask: 100.10,
            bid_size: 5.0,
            ask_size: 10.0,
        });
        let fills = engine.match_resting_orders(&partial_tick, &risk, &mut portfolio);
        assert_eq!(fills.len(), 1);
        assert!((fills[0].1.quantity - 1.0).abs() < 1e-9);
        assert!(fills[0].1.is_maker);
        assert!(
            fills[0].1.fee < 0.0,
            "Maker fill should earn negative-fee Maker Rebate!"
        );
        assert_eq!(fills[0].0.status, OrderStatus::PartiallyFilled);
    }

    #[test]
    fn next_bar_open_eliminates_same_bar_lookahead_and_persists_bracket_and_sl_first() {
        let mut cfg = ExecutionConfig::default();
        cfg.bar_fill_mode = BarFillMode::NextBarOpen;
        cfg.slippage_bps = 0.0;
        cfg.fee_bps = 0.0;
        let mut engine = MatchingEngine::new(cfg);
        let mut portfolio = PortfolioAccountant::new(100_000.0);
        let risk = RiskGate::new(RiskConfig::default(), 100_000.0);

        // Bar 1 signal submits Market Buy with TP=110 and SL=95 -> must NOT fill on Bar 1!
        let mut req = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 10.0);
        req.take_profit = Some(110.0);
        req.stop_loss = Some(95.0);
        let (ord, imm_fill) = engine.submit_order(
            req,
            1_000_000_000,
            100.0,
            None,
            true,
            &risk,
            &mut portfolio,
        );
        assert!(imm_fill.is_none(), "NextBarOpen must not fill on signal bar");
        assert_eq!(ord.take_profit, Some(110.0));
        assert_eq!(ord.stop_loss, Some(95.0));

        // Bar 2 opens at 101.0 -> Market order fills at 101.0 and spawns OCO TP & SL children!
        let bar2 = MarketEvent::Bar(Bar {
            symbol: "AAPL".into(),
            ts_ns: 2_000_000_000,
            open: 101.0,
            high: 103.0,
            low: 100.5,
            close: 102.0,
            volume: 1000.0,
        });
        let fills2 = engine.match_resting_orders(&bar2, &risk, &mut portfolio);
        assert_eq!(fills2.len(), 1);
        assert!((fills2[0].1.price - 101.0).abs() < 1e-9);
        assert_eq!(
            engine.open_orders.len(),
            2,
            "Resting fill must spawn both TP and SL bracket children"
        );

        // Bar 3 touches BOTH SL=95 (low=90) and TP=110 (high=115) -> pessimistic SL-first must trigger!
        let bar3 = MarketEvent::Bar(Bar {
            symbol: "AAPL".into(),
            ts_ns: 3_000_000_000,
            open: 102.0,
            high: 115.0,
            low: 90.0,
            close: 108.0,
            volume: 5000.0,
        });
        let fills3 = engine.match_resting_orders(&bar3, &risk, &mut portfolio);
        assert_eq!(fills3.len(), 1);
        assert_eq!(
            fills3[0].0.tag, "bracket-sl",
            "Dual-touch bar must trigger SL pessimistically before TP"
        );
        assert!((fills3[0].1.price - 95.0).abs() < 1e-9);
        assert!(engine.open_orders.is_empty(), "OCO sibling TP must be cancelled");
    }

    #[test]
    fn symmetric_cancel_latency_exposes_order_to_adverse_selection_while_in_flight() {
        let mut cfg = ExecutionConfig::default();
        cfg.simulated_latency_us = 500; // 500 us wire latency
        cfg.fee_bps = 0.0;
        let mut engine = MatchingEngine::new(cfg);
        let mut portfolio = PortfolioAccountant::new(100_000.0);
        let risk = RiskGate::new(RiskConfig::default(), 100_000.0);

        // Submit resting buy limit at t = 1_000_000 ns (effective at 1_500_000 ns)
        let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
        req.limit_price = Some(100.0);
        let (ord, _) = engine.submit_order(
            req,
            1_000_000,
            100.5,
            Some((100.0, 100.5)),
            false,
            &risk,
            &mut portfolio,
        );

        // Request cancel at t = 2_000_000 ns -> effective at t = 2_500_000 ns
        let cancel_res = engine.cancel_order(&ord.id, 2_000_000).unwrap();
        assert_eq!(cancel_res.pending_cancel_ts_ns, Some(2_500_000));
        assert_eq!(
            engine.open_orders.len(),
            1,
            "Order remains resting while cancel is in flight"
        );

        // Toxic flow hits 99.5 at t = 2_200_000 ns (< 2_500_000 ns) -> fills BEFORE cancel arrives!
        let toxic_tick = MarketEvent::Tick(Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: 2_200_000,
            price: 99.5,
            size: 10.0,
            bid: 99.4,
            ask: 99.5,
            bid_size: 10.0,
            ask_size: 10.0,
        });
        let fills = engine.match_resting_orders(&toxic_tick, &risk, &mut portfolio);
        assert_eq!(
            fills.len(),
            1,
            "Order must be adversarially filled while cancel is in flight"
        );

        // Second test: cancel arrives before market crosses -> properly cancelled, zero fill.
        let mut req2 =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
        req2.limit_price = Some(98.0);
        let (ord2, _) = engine.submit_order(
            req2,
            3_000_000,
            99.0,
            Some((98.5, 99.0)),
            false,
            &risk,
            &mut portfolio,
        );
        engine.cancel_order(&ord2.id, 4_000_000); // effective at 4_500_000
        let late_tick = MarketEvent::Tick(Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: 4_600_000, // >= 4_500_000 -> cancel wins!
            price: 97.0,
            size: 10.0,
            bid: 97.0,
            ask: 97.1,
            bid_size: 10.0,
            ask_size: 10.0,
        });
        let fills2 = engine.match_resting_orders(&late_tick, &risk, &mut portfolio);
        assert!(
            fills2.is_empty(),
            "Order must be cancelled once cancel latency has elapsed"
        );
        assert!(engine.open_orders.is_empty());
    }
}
