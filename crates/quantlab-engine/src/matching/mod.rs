use quantlab_core::{
    Bar, BarFillMode, CorporateAction, CorporateActionKind, ExecutionConfig, Fill, MarketEvent,
    Order, OrderBookLevel, OrderBookSnapshot, OrderRequest, OrderSide, OrderStatus, OrderType,
    SymbolPropertiesRegistry, Tick, TimeInForce, TimestampNs,
};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

use crate::portfolio::PortfolioAccountant;
use crate::risk::RiskGate;

/// Deterministic low-latency HFT & Institutional OMS / Matching Engine supporting:
/// - Market, Limit, Post-Only (GTX), IOC/FOK, Stop, StopLimit, TrailingStop, and Bracket/OCO
/// - Multi-Asset `SymbolProperties` Lot & Tick Quantization + Multiplier-Aware Fees/Impact
/// - Multi-Level L2 `OrderBookSnapshot` Walk-the-Book VWAP Depth Matching & L2 Queue Depletion
/// - Causal Bar Execution (`BarFillMode::NextBarOpen` default, optional `SameBarClose`)
/// - Maker Rebates vs. Taker Fees
/// - Symmetric Microsecond Order-Entry & Cancel Gateway Latency (`simulated_latency_us`)
/// - FIFO Queue-Position & Trade-At-Touch / Trade-Through Partial & Full Fills (`queue_position_model`)
/// - Atomic Two-Sided Market-Maker Quote Replace (`sync_two_sided_quotes`) preserving queue priority
mod auctions_equity;
mod combos;
mod fees;
mod orderbook_l2;

#[cfg(test)]
mod tests;

pub(crate) use orderbook_l2::{
    check_and_ratchet_orderbook, sweep_l2_depth, L2SweepResult, MatchOutcome,
};

pub struct MatchingEngine {
    pub config: ExecutionConfig,
    pub symbols: SymbolPropertiesRegistry,
    pub open_orders: Vec<Order>,
    pub all_orders: Vec<Order>,
    pub fills: Vec<Fill>,
    pub(super) order_idx_by_id: HashMap<String, usize>,
    pub(super) last_books: HashMap<String, OrderBookSnapshot>,
    /// Cached `(bid, ask, last)` quotes keyed by upper-case/OCC/compact option symbol.
    pub(super) last_option_quotes: HashMap<String, (f64, f64, f64)>,
    pub(super) last_option_vols: HashMap<String, f64>,
    pub exchange_calendar: quantlab_core::ExchangeCalendar,
    pub active_resolution: Option<quantlab_core::Resolution>,
    /// Active exchange trading halts keyed by uppercase symbol -> halt reason.
    pub halted_symbols: HashMap<String, String>,
    /// Prior RTH closing price per symbol used for SEC Rule 201 (-10% SSR) detection.
    pub prior_rth_close: HashMap<String, f64>,
    /// Active SSR expiry date (inclusive) per symbol when Rule 201 has triggered.
    pub ssr_active_until_date: HashMap<String, chrono::NaiveDate>,
    pub(super) last_rth_close_candidate: HashMap<String, (chrono::NaiveDate, f64)>,
    pub(super) last_opening_auction_date: HashMap<String, chrono::NaiveDate>,
    pub(super) last_closing_auction_date: HashMap<String, chrono::NaiveDate>,
    pub delisted_symbols: std::collections::HashSet<String>,
    /// Trailing `(close, volume)` history per symbol for `SlippageModel::SquareRootAdv`.
    pub(super) bar_stats: HashMap<String, std::collections::VecDeque<(f64, f64)>>,
    /// Buffered `(trade_price, trade_size)` Tick prints per uppercase symbol since the last L2 book snapshot.
    pub(super) recent_trades_since_l2: HashMap<String, Vec<(f64, f64)>>,
}

impl MatchingEngine {
    pub fn new(config: ExecutionConfig) -> Self {
        let norm = config.normalized();
        let mut symbols = SymbolPropertiesRegistry::new(&norm.base_currency, None);
        symbols.extend_overrides(&norm.symbol_properties);
        Self::with_symbols(norm, symbols)
    }

    pub fn with_symbols(config: ExecutionConfig, mut symbols: SymbolPropertiesRegistry) -> Self {
        let norm = config.normalized();
        symbols.extend_overrides(&norm.symbol_properties);
        Self {
            config: norm,
            symbols,
            open_orders: Vec::new(),
            all_orders: Vec::new(),
            fills: Vec::new(),
            order_idx_by_id: HashMap::new(),
            last_books: HashMap::new(),
            last_option_quotes: HashMap::new(),
            last_option_vols: HashMap::new(),
            exchange_calendar: quantlab_core::ExchangeCalendar::Nyse,
            active_resolution: None,
            halted_symbols: HashMap::new(),
            prior_rth_close: HashMap::new(),
            ssr_active_until_date: HashMap::new(),
            last_rth_close_candidate: HashMap::new(),
            last_opening_auction_date: HashMap::new(),
            last_closing_auction_date: HashMap::new(),
            delisted_symbols: std::collections::HashSet::new(),
            bar_stats: HashMap::new(),
            recent_trades_since_l2: HashMap::new(),
        }
    }

    pub(super) fn record_order(&mut self, ord: Order) {
        let idx = self.all_orders.len();
        self.order_idx_by_id.insert(ord.id.clone(), idx);
        self.all_orders.push(ord);
    }

    #[inline]
    pub(super) fn sync_recorded_order(&mut self, ord: &Order) {
        if let Some(&idx) = self.order_idx_by_id.get(&ord.id) {
            self.all_orders[idx] = ord.clone();
        }
    }

    #[inline]
    pub(super) fn cancel_recorded_by_id(&mut self, order_id: &str, ts_ns: TimestampNs) {
        if let Some(&idx) = self.order_idx_by_id.get(order_id) {
            self.all_orders[idx].status = OrderStatus::Cancelled;
            self.all_orders[idx].updated_ts_ns = ts_ns;
        }
    }

    pub(super) fn latency_ns(&self) -> i64 {
        (self.config.simulated_latency_us as i64).saturating_mul(1_000)
    }

    /// Quantizes an `OrderRequest`'s quantity toward zero to `lot_size` and its limit/stop/bracket
    /// prices to valid exchange `tick_size` increments (flooring buy limits and ceiling sell limits).
    pub fn quantize_order_request(&self, mut req: OrderRequest) -> OrderRequest {
        let sym = req.symbol.trim().to_uppercase();
        let props = self.symbols.resolve(&sym);
        req.symbol = sym;
        if req.quantity.is_finite() && req.quantity > 0.0 {
            req.quantity = props.quantize_qty_toward_zero(req.quantity);
        }
        req.limit_price = req
            .limit_price
            .map(|p| props.quantize_passive_quote_price(p, req.side));
        req.stop_price = req.stop_price.map(|p| props.quantize_price_nearest(p));
        let exit_side = match req.side {
            OrderSide::Buy => OrderSide::Sell,
            OrderSide::Sell => OrderSide::Buy,
        };
        req.take_profit = req
            .take_profit
            .map(|p| props.quantize_passive_quote_price(p, exit_side));
        req.stop_loss = req.stop_loss.map(|p| props.quantize_price_nearest(p));
        req
    }

    #[allow(clippy::too_many_arguments)]
    pub fn submit_order(
        &mut self,
        raw_req: OrderRequest,
        ts_ns: TimestampNs,
        ref_price: f64,
        bid_ask: Option<(f64, f64)>,
        is_bar_event: bool,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) -> (Order, Option<Fill>) {
        let raw_qty = raw_req.quantity;
        let raw_sym_upper = raw_req.symbol.trim().to_uppercase();
        let raw_props = self.symbols.resolve(&raw_sym_upper);
        let cur_long_qty = portfolio
            .positions
            .get(&raw_sym_upper)
            .map(|p| p.quantity.max(0.0))
            .unwrap_or(0.0);
        // China A-Shares / HKEX permit full-position odd-lot liquidation on sell orders.
        let is_odd_lot_full_close = raw_req.side == OrderSide::Sell
            && raw_props.board_lot_size.is_some()
            && cur_long_qty > 1e-9
            && raw_qty > 1e-9
            && raw_qty < raw_props.board_lot_size.unwrap_or(0.0)
            && (raw_qty - cur_long_qty).abs() <= 1e-6;
        let mut req = self.quantize_order_request(raw_req);
        if is_odd_lot_full_close {
            req.quantity = cur_long_qty;
        }
        let props = self.symbols.resolve(&req.symbol);
        let snap = portfolio.snapshot(ts_ns);
        let id = Uuid::new_v4().to_string();
        let client_order_id = req
            .client_order_id
            .clone()
            .unwrap_or_else(|| format!("QL-{}", &id[..8]));
        let symbol = req.symbol.clone();
        let lat_ns = self.latency_ns();
        let defer_to_next_bar = is_bar_event
            && self.config.bar_fill_mode == BarFillMode::NextBarOpen
            && props.asset_class != quantlab_core::AssetClass::OptionContract;
        let eff_ts_ns = if defer_to_next_bar {
            ts_ns.saturating_add(lat_ns.max(1))
        } else {
            ts_ns.saturating_add(lat_ns)
        };

        let price_limit_breach = if let Some(lim_pct) = props.daily_price_limit_pct {
            if let Some(&prior_c) = self.prior_rth_close.get(&symbol) {
                if prior_c > 0.0 && lim_pct > 0.0 {
                    let upper = (prior_c * (1.0 + lim_pct) * 100.0).round() / 100.0;
                    let lower = (prior_c * (1.0 - lim_pct) * 100.0).round() / 100.0;
                    if let Some(lp) = req.limit_price {
                        if lp > upper + 1e-6 || lp < lower - 1e-6 {
                            Some(format!(
                                "[PRICE_LIMIT_CAGE] {symbol} limit {lp:.2} outside daily ±{:.0}% band [{lower:.2}, {upper:.2}] (prior_close={prior_c:.2})",
                                lim_pct * 100.0
                            ))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        let decision = if raw_qty.is_finite() && raw_qty > 0.0 && req.quantity <= 0.0 {
            crate::risk::RiskDecision::reject(format!(
                "Order qty {:.6} for {} quantized to 0 below exchange lot_size {:.6}",
                raw_qty,
                symbol,
                props.effective_lot_size()
            ))
        } else if self.delisted_symbols.contains(&symbol) {
            crate::risk::RiskDecision::reject(format!(
                "[DELISTED_GUARD] {} has been delisted and cannot accept new orders",
                symbol
            ))
        } else if let Some(reason) = self.halted_symbols.get(&symbol) {
            crate::risk::RiskDecision::reject(format!(
                "[HALT_GUARD] {} is currently halted: {}",
                symbol, reason
            ))
        } else if let Some(cage_err) = price_limit_breach {
            crate::risk::RiskDecision::reject(cage_err)
        } else if props.board_lot_size.is_some()
            && req.side == OrderSide::Buy
            && props.board_lot_size.unwrap_or(0.0) > 1.0
            && (raw_qty % props.board_lot_size.unwrap_or(1.0)).abs() > 1e-6
            && (raw_qty % props.board_lot_size.unwrap_or(1.0) - props.board_lot_size.unwrap_or(1.0))
                .abs()
                > 1e-6
        {
            crate::risk::RiskDecision::reject(format!(
                "[BOARD_LOT] Buy qty {:.4} for {} must be an integer multiple of board_lot_size {:.0}",
                raw_qty,
                symbol,
                props.board_lot_size.unwrap_or(1.0)
            ))
        } else if self.exchange_calendar == quantlab_core::ExchangeCalendar::SseSzse
            && props.asset_class == quantlab_core::AssetClass::Equity
            && req.side == OrderSide::Sell
            && req.quantity > portfolio.available_to_sell_qty(&symbol, ts_ns) + 1e-9
            && cur_long_qty > 1e-9
        {
            crate::risk::RiskDecision::reject(format!(
                "[A_SHARE_T1] Sell qty {:.4} for {} exceeds T+1 sellable balance {:.4} (locked same-day buys: {:.4})",
                req.quantity,
                symbol,
                portfolio.available_to_sell_qty(&symbol, ts_ns),
                portfolio.a_share_t1_locked_qty(&symbol, ts_ns)
            ))
        } else if self.config.enforce_gfv_block
            && req.side == OrderSide::Sell
            && portfolio.would_cause_gfv(&symbol, req.quantity, ts_ns)
        {
            crate::risk::RiskDecision::reject(format!(
                "[GFV_GUARD] Good-Faith Violation blocked: selling {:.4} {} purchased with unsettled T+1 proceeds",
                req.quantity, symbol
            ))
        } else if self.config.enforce_ssr
            && props.asset_class == quantlab_core::AssetClass::Equity
            && req.side == OrderSide::Sell
            && self.is_ssr_active(&symbol, ts_ns)
            && req.quantity
                > portfolio
                    .positions
                    .get(&symbol)
                    .map(|p| p.quantity.max(0.0))
                    .unwrap_or(0.0)
                    + 1e-9
            && {
                let best_bid = bid_ask
                    .map(|(b, _)| b)
                    .filter(|b| b.is_finite() && *b > 0.0)
                    .unwrap_or(ref_price);
                match req.order_type {
                    OrderType::Market => true,
                    OrderType::Limit => req
                        .limit_price
                        .map(|lim| lim <= best_bid + 1e-12)
                        .unwrap_or(true),
                    _ => false,
                }
            }
        {
            crate::risk::RiskDecision::reject(format!(
                "[SSR_RULE_201] Short sale rejected for {}: SSR active; order price must exceed National Best Bid",
                symbol
            ))
        } else if req.extended_hours
            && (!self.config.allow_extended_hours
                || !matches!(req.order_type, OrderType::Limit)
                || matches!(req.time_in_force, TimeInForce::Opg | TimeInForce::Cls))
        {
            crate::risk::RiskDecision::reject(format!(
                "Extended-hours order rejected for {}: only Limit orders allowed when allow_extended_hours is enabled (no Market/Stop/Auction)",
                symbol
            ))
        } else if matches!(req.time_in_force, TimeInForce::Opg | TimeInForce::Cls)
            && self.active_resolution != Some(quantlab_core::Resolution::Daily)
            && !self
                .exchange_calendar
                .is_before_auction_cutoff(ts_ns, req.time_in_force == TimeInForce::Opg)
        {
            let kind = if req.time_in_force == TimeInForce::Opg {
                "Opg (09:28 ET)"
            } else {
                "Cls (15:50 ET / 12:50 ET early close)"
            };
            crate::risk::RiskDecision::reject(format!(
                "Auction order rejected for {}: past intraday {} cutoff deadline",
                symbol, kind
            ))
        } else {
            risk.check_order_with_specs_at(
                &req,
                ref_price,
                &snap,
                &self.config,
                &self.open_orders,
                &self.symbols,
                ts_ns,
            )
        };
        if !decision.approved {
            let rejected = Order {
                id,
                client_order_id,
                symbol,
                side: req.side,
                order_type: req.order_type,
                quantity: req.quantity.max(0.0),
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
                parent_algo_id: req.parent_algo_id.clone(),
                extended_hours: req.extended_hours,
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

        let initial_stop = if req.order_type == OrderType::TrailingStop && req.stop_price.is_none()
        {
            let dist = if let Some(amt) = req.trailing_amount {
                amt.abs()
            } else if let Some(pct) = req.trailing_pct {
                ref_price * (pct.abs() / 100.0)
            } else {
                ref_price * 0.02
            };
            let raw_stp = match req.side {
                OrderSide::Sell => (ref_price - dist).max(1e-8),
                OrderSide::Buy => ref_price + dist,
            };
            Some(props.quantize_price_nearest(raw_stp))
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
            parent_algo_id: req.parent_algo_id.clone(),
            extended_hours: req.extended_hours,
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

        // If gateway latency is simulated (> 0 us), causal NextBarOpen mode is active on a Bar
        // event, OR order is an Opening/Closing auction order (Opg/Cls), queue in open_orders.
        if self.config.simulated_latency_us > 0
            || defer_to_next_bar
            || self.exchange_calendar.is_in_lunch_break(ts_ns)
            || matches!(order.time_in_force, TimeInForce::Opg | TimeInForce::Cls)
        {
            self.open_orders.push(order.clone());
            self.record_order(order.clone());
            return (order, None);
        }

        // Immediate 0us execution against active multi-level L2 OrderBook when available!
        if !is_bar_event && matches!(order.order_type, OrderType::Market | OrderType::Limit) {
            if order.order_type == OrderType::Limit && order.post_only {
                if let Some(lim) = order.limit_price {
                    let crosses_l2 = self
                        .last_books
                        .get(&symbol)
                        .map(|book| match order.side {
                            OrderSide::Buy => book
                                .asks
                                .first()
                                .map(|a| a.price > 0.0 && lim >= a.price - 1e-12)
                                .unwrap_or(false),
                            OrderSide::Sell => book
                                .bids
                                .first()
                                .map(|b| b.price > 0.0 && lim <= b.price + 1e-12)
                                .unwrap_or(false),
                        })
                        .unwrap_or(false);
                    if crosses_l2 {
                        order.status = OrderStatus::Cancelled;
                        order.reject_reason =
                            Some("Post-Only order cancelled: quote crossed".into());
                        self.record_order(order.clone());
                        return (order, None);
                    }
                }
            }

            let sweep_opt = self.last_books.get_mut(&symbol).and_then(|book| {
                let has_side = match order.side {
                    OrderSide::Buy => !book.asks.is_empty(),
                    OrderSide::Sell => !book.bids.is_empty(),
                };
                if has_side {
                    Some(sweep_l2_depth(
                        order.side,
                        order.quantity,
                        if order.order_type == OrderType::Limit {
                            order.limit_price
                        } else {
                            None
                        },
                        order.time_in_force,
                        book,
                        props.lot_size,
                    ))
                } else {
                    None
                }
            });

            if let Some(sweep_res) = sweep_opt {
                match sweep_res {
                    L2SweepResult::FokInsufficient => {
                        order.status = OrderStatus::Expired;
                        order.reject_reason =
                            Some("FOK order expired: insufficient L2 depth".into());
                        self.record_order(order.clone());
                        return (order, None);
                    }
                    L2SweepResult::NoFill => {
                        if matches!(order.time_in_force, TimeInForce::Ioc | TimeInForce::Fok) {
                            order.status = OrderStatus::Expired;
                            self.record_order(order.clone());
                            return (order, None);
                        }
                        self.open_orders.push(order.clone());
                        self.record_order(order.clone());
                        return (order, None);
                    }
                    L2SweepResult::Filled {
                        qty,
                        vwap_price,
                        impact_per_unit,
                    } => {
                        let fill = self.execute_fill_qty_with_impact(
                            &mut order,
                            qty,
                            vwap_price,
                            false,
                            Some(impact_per_unit),
                            ts_ns,
                            portfolio,
                        );
                        if order.status == OrderStatus::PartiallyFilled {
                            if matches!(order.time_in_force, TimeInForce::Ioc) {
                                order.status = OrderStatus::Cancelled;
                            } else {
                                self.open_orders.push(order.clone());
                            }
                        }
                        self.record_order(order.clone());
                        self.fills.push(fill.clone());
                        risk.record_fill();
                        if order.status == OrderStatus::Filled {
                            self.cancel_oco_siblings(&order, ts_ns, risk);
                        }
                        self.spawn_bracket_children(
                            &order,
                            fill.quantity,
                            fill.price,
                            ts_ns,
                            risk,
                            portfolio,
                        );
                        return (order, Some(fill));
                    }
                }
            }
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
            risk.record_fill();
            self.cancel_oco_siblings(&order, ts_ns, risk);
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
                    risk.record_fill();
                    self.cancel_oco_siblings(&order, ts_ns, risk);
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

    pub(super) fn spawn_bracket_children(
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
        let props = self.symbols.resolve(&parent.symbol);
        let suffix = Uuid::new_v4().to_string();
        let oco_id = format!("oco-{}-{}", &parent.id[..8], &suffix[..4]);
        let eff_ts = ts_ns.saturating_add(self.latency_ns().max(1));
        let snap = portfolio.snapshot(ts_ns);

        if let Some(raw_tp) = take_profit {
            let tp = props.quantize_passive_quote_price(raw_tp, exit_side);
            let mut tp_req = OrderRequest::simple(
                parent.symbol.clone(),
                exit_side,
                OrderType::Limit,
                filled_qty,
            );
            tp_req.limit_price = Some(tp);
            tp_req.oco_group = Some(oco_id.clone());
            tp_req.tag = "bracket-tp".into();

            let decision = risk.check_order_with_specs(
                &tp_req,
                ref_price,
                &snap,
                &self.config,
                &self.open_orders,
                &self.symbols,
            );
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
                parent_algo_id: None,
                extended_hours: false,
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

        if let Some(raw_sl) = stop_loss {
            let sl = props.quantize_price_nearest(raw_sl);
            let mut sl_req = OrderRequest::simple(
                parent.symbol.clone(),
                exit_side,
                OrderType::Stop,
                filled_qty,
            );
            sl_req.stop_price = Some(sl);
            sl_req.oco_group = Some(oco_id.clone());
            sl_req.tag = "bracket-sl".into();

            let decision = risk.check_order_with_specs(
                &sl_req,
                ref_price,
                &snap,
                &self.config,
                &self.open_orders,
                &self.symbols,
            );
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
                parent_algo_id: None,
                extended_hours: false,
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

    pub(super) fn cancel_oco_siblings(
        &mut self,
        filled_order: &Order,
        ts_ns: TimestampNs,
        _risk: &RiskGate,
    ) {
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
            // Automatic exchange-side OCO sibling expiration on fill must NOT inflate
            // the strategy's explicit cancel-to-fill ratio.
            self.cancel_recorded_by_id(&cid, ts_ns);
        }
    }

    pub fn cancel_order_tracked(
        &mut self,
        order_id: &str,
        ts_ns: TimestampNs,
        risk: &RiskGate,
    ) -> Option<Order> {
        let res = self.cancel_order(order_id, ts_ns);
        if res.is_some() {
            risk.record_cancel();
        }
        res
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
        let symbols_clone = self.symbols.clone();
        if let Some(ord) = self
            .open_orders
            .iter_mut()
            .find(|o| o.id == order_id || o.client_order_id == order_id)
        {
            if ord.pending_cancel_ts_ns.is_some() {
                return false;
            }
            let props = symbols_clone.resolve(&ord.symbol);
            if let Some(raw_q) = quantity.filter(|v| *v > 0.0) {
                let q = props.quantize_qty_toward_zero(raw_q);
                if q <= ord.filled_qty + 1e-12 {
                    return false;
                }
                if q > ord.quantity && queue_model {
                    ord.queue_ahead_qty = -1.0; // Size increase loses FIFO queue priority
                }
                ord.quantity = q;
            }
            if let Some(raw_lim) = limit_price {
                let new_lim = props.quantize_passive_quote_price(raw_lim, ord.side);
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
            if let Some(raw_stp) = stop_price {
                ord.stop_price = Some(props.quantize_price_nearest(raw_stp));
            }
            ord.effective_ts_ns = ts_ns.saturating_add(lat_ns);
            ord.updated_ts_ns = ts_ns;
            let snap = ord.clone();
            self.sync_recorded_order(&snap);
            return true;
        }
        false
    }

    pub fn last_books(&self) -> &HashMap<String, OrderBookSnapshot> {
        &self.last_books
    }

    /// Queue-preserving atomic amendment checking Post-Only crossing against the latest L2 book.
    /// Keeps `queue_ahead_qty` intact when price is unchanged and quantity does not increase.
    pub fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
        ts_ns: TimestampNs,
    ) -> Option<Order> {
        if !self.update_order(order_id, new_quantity, new_limit_price, None, ts_ns) {
            return None;
        }
        let mut cancel_crossing = false;
        let mut sym_key = String::new();
        let mut post_only = false;
        let mut side = OrderSide::Buy;
        let mut lim_opt = None;
        if let Some(ord) = self
            .open_orders
            .iter()
            .find(|o| o.id == order_id || o.client_order_id == order_id)
        {
            sym_key = ord.symbol.to_uppercase();
            post_only = ord.post_only;
            side = ord.side;
            lim_opt = ord.limit_price;
        }
        if post_only {
            if let (Some(lp), Some(ob)) = (lim_opt, self.last_books.get(&sym_key)) {
                match side {
                    OrderSide::Buy => {
                        if let Some(best_ask) = ob.asks.first().map(|l| l.price) {
                            if lp >= best_ask - 1e-12 {
                                cancel_crossing = true;
                            }
                        }
                    }
                    OrderSide::Sell => {
                        if let Some(best_bid) = ob.bids.first().map(|l| l.price) {
                            if lp <= best_bid + 1e-12 {
                                cancel_crossing = true;
                            }
                        }
                    }
                }
            }
        }
        if cancel_crossing {
            return self.cancel_order(order_id, ts_ns);
        }
        self.open_orders
            .iter()
            .find(|o| o.id == order_id || o.client_order_id == order_id)
            .cloned()
    }

    pub fn cancel_all_tracked(
        &mut self,
        symbol: Option<&str>,
        ts_ns: TimestampNs,
        risk: &RiskGate,
    ) -> Vec<Order> {
        let res = self.cancel_all(symbol, ts_ns);
        for _ in &res {
            risk.record_cancel();
        }
        res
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
}
