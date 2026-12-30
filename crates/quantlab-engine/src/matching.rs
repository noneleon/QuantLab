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
pub struct MatchingEngine {
    pub config: ExecutionConfig,
    pub symbols: SymbolPropertiesRegistry,
    pub open_orders: Vec<Order>,
    pub all_orders: Vec<Order>,
    pub fills: Vec<Fill>,
    order_idx_by_id: HashMap<String, usize>,
    last_books: HashMap<String, OrderBookSnapshot>,
    /// Cached `(bid, ask, last)` quotes keyed by upper-case/OCC/compact option symbol.
    last_option_quotes: HashMap<String, (f64, f64, f64)>,
    last_option_vols: HashMap<String, f64>,
    pub exchange_calendar: quantlab_core::ExchangeCalendar,
    pub active_resolution: Option<quantlab_core::Resolution>,
    /// Active exchange trading halts keyed by uppercase symbol -> halt reason.
    pub halted_symbols: HashMap<String, String>,
    /// Prior RTH closing price per symbol used for SEC Rule 201 (-10% SSR) detection.
    pub prior_rth_close: HashMap<String, f64>,
    /// Active SSR expiry date (inclusive) per symbol when Rule 201 has triggered.
    pub ssr_active_until_date: HashMap<String, chrono::NaiveDate>,
    last_rth_close_candidate: HashMap<String, (chrono::NaiveDate, f64)>,
    last_opening_auction_date: HashMap<String, chrono::NaiveDate>,
    last_closing_auction_date: HashMap<String, chrono::NaiveDate>,
    pub delisted_symbols: std::collections::HashSet<String>,
    /// Trailing `(close, volume)` history per symbol for `SlippageModel::SquareRootAdv`.
    bar_stats: HashMap<String, std::collections::VecDeque<(f64, f64)>>,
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
        }
    }

    pub fn is_ssr_active(&self, symbol: &str, ts_ns: TimestampNs) -> bool {
        let sym = symbol.trim().to_uppercase();
        let Some(&until_dt) = self.ssr_active_until_date.get(&sym) else {
            return false;
        };
        let today = self.exchange_calendar.session_date(ts_ns);
        today <= until_dt
    }

    /// Returns `true` when `ts_ns` is a daily bar, in `PostMarket`/`Closed`, or is an intraday
    /// RTH bar whose end timestamp (`ts_ns + bar_period_secs`) reaches RTH close (`16:00 ET`, or
    /// `13:00 ET` on early-close days).
    pub fn is_session_close_bar(&self, ts_ns: TimestampNs) -> bool {
        if self.active_resolution == Some(quantlab_core::Resolution::Daily) {
            return true;
        }
        let kind = self.exchange_calendar.classify_session(ts_ns);
        if matches!(
            kind,
            quantlab_core::TradingSessionKind::PostMarket
                | quantlab_core::TradingSessionKind::Closed
        ) {
            return true;
        }
        kind == quantlab_core::TradingSessionKind::Regular
            && self
                .active_resolution
                .and_then(|r| r.bar_period_secs())
                .is_some_and(|secs| {
                    let bar_end_ns = ts_ns.saturating_add(secs.saturating_mul(1_000_000_000));
                    matches!(
                        self.exchange_calendar.classify_session(bar_end_ns),
                        quantlab_core::TradingSessionKind::PostMarket
                            | quantlab_core::TradingSessionKind::Closed
                    )
                })
    }

    fn compute_fill_fee(
        &self,
        symbol: &str,
        side: OrderSide,
        fill_qty: f64,
        notional: f64,
        is_maker: bool,
    ) -> f64 {
        let props = self.symbols.resolve(symbol);
        let eff_model = if self.config.fee_model != quantlab_core::FeeModel::Standard {
            self.config.fee_model
        } else if self.config.enable_us_reg_fees
            && props.asset_class == quantlab_core::AssetClass::Equity
        {
            quantlab_core::FeeModel::UsEquityReg
        } else {
            quantlab_core::FeeModel::Standard
        };
        match eff_model {
            quantlab_core::FeeModel::UsEquityReg => {
                let comm = if self.config.commission_per_share > 0.0 {
                    (fill_qty * self.config.commission_per_share).max(self.config.min_fee)
                } else if self.config.fee_bps > 0.0 {
                    (notional * (self.config.fee_bps / 10_000.0)).max(self.config.min_fee)
                } else {
                    self.config.min_fee
                };
                let reg_sell = if side == OrderSide::Sell {
                    let sec_raw =
                        (notional / 1_000_000.0) * self.config.sec_fee_rate_per_million.max(0.0);
                    let sec_fee = if sec_raw > 0.0 {
                        (sec_raw * 100.0).ceil() / 100.0
                    } else {
                        0.0
                    };
                    let taf_fee = (fill_qty * self.config.taf_fee_per_share.max(0.0))
                        .min(self.config.taf_fee_cap_usd.max(0.0));
                    sec_fee + taf_fee
                } else {
                    0.0
                };
                return comm + reg_sell;
            }
            quantlab_core::FeeModel::ChinaAShare => {
                let fx = props.fx_rate_to_base.max(1e-12);
                let notional_quote = notional / fx;
                let comm_rate = (self.config.fee_bps.max(0.0)) / 10_000.0;
                // Broker commission minimum 5.0 CNY per executed trade.
                let min_comm_quote = self.config.min_fee.max(5.0);
                let comm_quote = (notional_quote * comm_rate).max(min_comm_quote);
                // CSI transfer fee 0.1 bps bilateral (0.00001).
                let transfer_quote = notional_quote * 0.000_01;
                // Sell-only stamp duty (default 5 bps = 0.05%).
                let stamp_quote = if side == OrderSide::Sell {
                    notional_quote * (self.config.china_ashare_stamp_duty_bps.max(0.0) / 10_000.0)
                } else {
                    0.0
                };
                return (comm_quote + transfer_quote + stamp_quote) * fx;
            }
            quantlab_core::FeeModel::HkexEquity => {
                let fx = props.fx_rate_to_base.max(1e-12);
                let notional_quote = notional / fx;
                let comm_quote = (notional_quote * (self.config.fee_bps.max(0.0) / 10_000.0))
                    .max(self.config.min_fee);
                // Bilateral HK Stamp Duty: 0.1% rounded UP to the nearest 1 HKD.
                let stamp_quote = (notional_quote * 0.001).ceil();
                // SFC levy (0.0027%) + AFRC levy (0.00015%) + HKEX trading fee (0.00565%) = 0.0085%.
                let levies_quote = notional_quote * 0.000_085;
                return (comm_quote + stamp_quote + levies_quote) * fx;
            }
            quantlab_core::FeeModel::Standard => {}
        }
        let fee_bps = if is_maker {
            self.config.maker_fee_bps.unwrap_or(self.config.fee_bps)
        } else {
            self.config.taker_fee_bps.unwrap_or(self.config.fee_bps)
        };
        let raw_fee = notional * (fee_bps / 10_000.0);
        if fee_bps < 0.0 {
            raw_fee
        } else {
            raw_fee.max(self.config.min_fee)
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

    /// Adjusts resting open orders across stock splits (`Split`) and continuous futures contract rolls (`FuturesRoll`).
    pub fn apply_corporate_action(&mut self, action: &CorporateAction) {
        let sym = action.symbol.trim().to_uppercase();
        let props = self.symbols.resolve(&sym);
        let mut synced = Vec::new();

        match &action.kind {
            CorporateActionKind::Split { ratio } if ratio.is_finite() && *ratio > 0.0 => {
                let r = *ratio;
                self.open_orders.retain_mut(|ord| {
                    if ord.symbol != sym {
                        return true;
                    }
                    let new_qty = props.quantize_qty_toward_zero(ord.quantity * r);
                    let new_filled = props.quantize_qty_toward_zero(ord.filled_qty * r);
                    if new_qty <= new_filled + 1e-12 {
                        ord.status = OrderStatus::Cancelled;
                        ord.updated_ts_ns = action.ts_ns;
                        synced.push(ord.clone());
                        return false;
                    }
                    ord.quantity = new_qty;
                    ord.filled_qty = new_filled;
                    if ord.avg_fill_price > 0.0 {
                        ord.avg_fill_price /= r;
                    }
                    ord.limit_price = ord
                        .limit_price
                        .map(|p| props.quantize_passive_quote_price(p / r, ord.side));
                    ord.stop_price = ord.stop_price.map(|p| props.quantize_price_nearest(p / r));
                    ord.trailing_amount = ord.trailing_amount.map(|a| a / r);
                    let exit_side = match ord.side {
                        OrderSide::Buy => OrderSide::Sell,
                        OrderSide::Sell => OrderSide::Buy,
                    };
                    ord.take_profit = ord
                        .take_profit
                        .map(|p| props.quantize_passive_quote_price(p / r, exit_side));
                    ord.stop_loss = ord.stop_loss.map(|p| props.quantize_price_nearest(p / r));
                    if ord.queue_ahead_qty > 0.0 {
                        ord.queue_ahead_qty *= r;
                    }
                    ord.updated_ts_ns = action.ts_ns;
                    synced.push(ord.clone());
                    true
                });
            }
            CorporateActionKind::FuturesRoll { price_offset, .. } if price_offset.is_finite() => {
                let off = *price_offset;
                let min_px = props.tick_size.max(1e-8);
                for ord in &mut self.open_orders {
                    if ord.symbol != sym {
                        continue;
                    }
                    ord.limit_price = ord.limit_price.map(|p| {
                        props.quantize_passive_quote_price((p + off).max(min_px), ord.side)
                    });
                    ord.stop_price = ord
                        .stop_price
                        .map(|p| props.quantize_price_nearest((p + off).max(min_px)));
                    let exit_side = match ord.side {
                        OrderSide::Buy => OrderSide::Sell,
                        OrderSide::Sell => OrderSide::Buy,
                    };
                    ord.take_profit = ord.take_profit.map(|p| {
                        props.quantize_passive_quote_price((p + off).max(min_px), exit_side)
                    });
                    ord.stop_loss = ord
                        .stop_loss
                        .map(|p| props.quantize_price_nearest((p + off).max(min_px)));
                    ord.updated_ts_ns = action.ts_ns;
                    synced.push(ord.clone());
                }
            }
            CorporateActionKind::Delisting { .. } => {
                self.delisted_symbols.insert(sym.clone());
                self.open_orders.retain_mut(|ord| {
                    if ord.symbol != sym {
                        return true;
                    }
                    ord.status = OrderStatus::Cancelled;
                    ord.reject_reason = Some(format!("[DELISTED_GUARD] {} delisted", sym));
                    ord.updated_ts_ns = action.ts_ns;
                    synced.push(ord.clone());
                    false
                });
            }
            CorporateActionKind::SymbolRename { new_symbol } => {
                let target = new_symbol.trim().to_uppercase();
                if !target.is_empty() && target != sym {
                    for ord in &mut self.open_orders {
                        if ord.symbol == sym {
                            ord.symbol = target.clone();
                            ord.updated_ts_ns = action.ts_ns;
                            synced.push(ord.clone());
                        }
                    }
                    if let Some(book) = self.last_books.remove(&sym) {
                        self.last_books.insert(target.clone(), book);
                    }
                    if let Some(px) = self.prior_rth_close.remove(&sym) {
                        self.prior_rth_close.insert(target.clone(), px);
                    }
                    if let Some(dt) = self.ssr_active_until_date.remove(&sym) {
                        self.ssr_active_until_date.insert(target.clone(), dt);
                    }
                    if let Some(cand) = self.last_rth_close_candidate.remove(&sym) {
                        self.last_rth_close_candidate.insert(target.clone(), cand);
                    }
                    if let Some(stats) = self.bar_stats.remove(&sym) {
                        self.bar_stats.insert(target.clone(), stats);
                    }
                    if let Some(reason) = self.halted_symbols.remove(&sym) {
                        self.halted_symbols.insert(target, reason);
                    }
                }
            }
            _ => {}
        }

        for s in &synced {
            self.sync_recorded_order(s);
        }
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
        let defer_to_next_bar =
            is_bar_event && self.config.bar_fill_mode == BarFillMode::NextBarOpen;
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

    /// Caches executable `(bid, ask, last)` quotes and implied vols from an incoming `OptionChainSnapshot`.
    pub fn update_option_chain(&mut self, chain: &quantlab_core::OptionChainSnapshot) {
        for c in &chain.contracts {
            let sym = c.symbol.to_uppercase();
            let mid = c.mid();
            let quote = (c.bid, c.ask, mid);
            self.last_option_quotes.insert(sym.clone(), quote);
            if let Some(spec) = quantlab_core::parse_option_symbol(&sym) {
                self.last_option_quotes
                    .insert(spec.format_occ_symbol(), quote);
                self.last_option_quotes
                    .insert(spec.format_compact_symbol(), quote);
                if c.mark_iv.is_finite() && c.mark_iv > 1e-4 {
                    self.last_option_vols.insert(sym.clone(), c.mark_iv);
                    self.last_option_vols
                        .insert(spec.format_occ_symbol(), c.mark_iv);
                    self.last_option_vols
                        .insert(spec.format_compact_symbol(), c.mark_iv);
                }
            } else if c.mark_iv.is_finite() && c.mark_iv > 1e-4 {
                self.last_option_vols.insert(sym, c.mark_iv);
            }
        }
    }

    /// Directly injects an executable `(bid, ask, last)` quote for an option or underlying symbol.
    pub fn set_option_quote(&mut self, symbol: &str, bid: f64, ask: f64, last: f64) {
        let sym = symbol.trim().to_uppercase();
        let q = (bid, ask, last);
        self.last_option_quotes.insert(sym.clone(), q);
        if let Some(spec) = quantlab_core::parse_option_symbol(&sym) {
            self.last_option_quotes.insert(spec.format_occ_symbol(), q);
            self.last_option_quotes
                .insert(spec.format_compact_symbol(), q);
        }
    }

    fn resolve_leg_bid_ask(
        &self,
        symbol: &str,
        last_prices: &HashMap<String, f64>,
    ) -> Option<(f64, f64)> {
        let sym = symbol.trim().to_uppercase();
        if let Some(&(b, a, last)) = self.last_option_quotes.get(&sym).or_else(|| {
            quantlab_core::parse_option_symbol(&sym).and_then(|s| {
                self.last_option_quotes
                    .get(&s.format_compact_symbol())
                    .or_else(|| self.last_option_quotes.get(&s.format_occ_symbol()))
            })
        }) {
            if b > 0.0 && a > 0.0 {
                return Some((b, a));
            }
            if last > 0.0 {
                let half = last * (self.config.spread_bps / 10_000.0) * 0.5;
                return Some(((last - half).max(1e-6), last + half));
            }
        }
        if let Some(ob) = self.last_books.get(&sym) {
            let b = ob.bids.first().map(|l| l.price).unwrap_or(0.0);
            let a = ob.asks.first().map(|l| l.price).unwrap_or(0.0);
            if b > 0.0 && a > 0.0 {
                return Some((b, a));
            }
        }
        if let Some(&px) = last_prices.get(&sym) {
            if px.is_finite() && px > 0.0 {
                let half = px * (self.config.spread_bps / 10_000.0) * 0.5;
                return Some(((px - half).max(1e-6), px + half));
            }
        }
        None
    }

    /// Executes a 2-to-4-leg option / equity+option combo order atomically.
    /// Zero single-leg orphan fills are ever produced when any leg lacks a quote, fails risk checks,
    /// or when the combined executable net debit/credit violates `net_limit_price`.
    pub fn submit_combo(
        &mut self,
        combo: &quantlab_core::ComboOrderRequest,
        ts_ns: TimestampNs,
        last_prices: &HashMap<String, f64>,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) -> (Vec<Order>, Vec<Fill>, Option<String>) {
        let combo_id = combo
            .combo_id
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("cmb-{}", &Uuid::new_v4().to_string()[..8]));
        if combo.legs.len() < 2 || combo.legs.len() > 4 {
            return (
                Vec::new(),
                Vec::new(),
                Some(format!(
                    "Combo {combo_id} rejected: requires 2 to 4 legs (got {})",
                    combo.legs.len()
                )),
            );
        }
        if !combo.quantity.is_finite() || combo.quantity <= 0.0 {
            return (
                Vec::new(),
                Vec::new(),
                Some(format!(
                    "Combo {combo_id} rejected: quantity must be positive"
                )),
            );
        }
        for leg in &combo.legs {
            if leg.ratio == 0 {
                return (
                    Vec::new(),
                    Vec::new(),
                    Some(format!(
                        "Combo {combo_id} rejected: leg {} ratio must be >= 1",
                        leg.symbol
                    )),
                );
            }
        }

        // Resolve executable bid/ask for every leg up front (all-or-nothing!).
        let mut leg_exec: Vec<(String, OrderSide, f64, f64, quantlab_core::ClusterLegInput)> =
            Vec::with_capacity(combo.legs.len());
        let mut net_exec_price = 0.0_f64;
        for leg in &combo.legs {
            let sym = leg.symbol.trim().to_uppercase();
            let Some((bid, ask)) = self.resolve_leg_bid_ask(&sym, last_prices) else {
                return (
                    Vec::new(),
                    Vec::new(),
                    Some(format!(
                        "Combo {combo_id} rejected: missing executable quote for leg {sym}"
                    )),
                );
            };
            let fill_px = match leg.side {
                OrderSide::Buy => ask,
                OrderSide::Sell => bid,
            };
            let signed_ratio = match leg.side {
                OrderSide::Buy => leg.ratio as f64,
                OrderSide::Sell => -(leg.ratio as f64),
            };
            net_exec_price += signed_ratio * fill_px;
            let qty = combo.quantity * (leg.ratio as f64);
            let props = self.symbols.resolve(&sym);
            let opt_spec = quantlab_core::parse_option_symbol(&sym);
            let spot_price = opt_spec
                .as_ref()
                .and_then(|s| last_prices.get(&s.underlying).copied())
                .or_else(|| last_prices.get(&combo.underlying.to_uppercase()).copied())
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(fill_px);
            let iv = self
                .last_option_vols
                .get(&sym)
                .copied()
                .or_else(|| {
                    opt_spec.as_ref().and_then(|s| {
                        self.last_option_vols
                            .get(&s.format_compact_symbol())
                            .or_else(|| self.last_option_vols.get(&s.format_occ_symbol()))
                            .copied()
                    })
                })
                .unwrap_or(0.30);
            let cluster_in = quantlab_core::ClusterLegInput {
                symbol: sym.clone(),
                quantity: signed_ratio * combo.quantity,
                mark_price: fill_px,
                spot_price,
                implied_vol: iv,
                contract_multiplier: opt_spec
                    .as_ref()
                    .map(|s| s.multiplier)
                    .unwrap_or(props.contract_multiplier),
                fx_rate_to_base: props.fx_rate_to_base,
                option_spec: opt_spec,
            };
            leg_exec.push((sym, leg.side, qty, fill_px, cluster_in));
        }

        // Enforce signed net limit price (positive = max debit, negative = min credit).
        if let Some(lim) = combo.net_limit_price {
            if net_exec_price > lim + 1e-9 {
                let reason = format!(
                    "Combo {combo_id} uncrossed: net executable price {net_exec_price:+.4} worse than limit {lim:+.4} (zero legs filled)"
                );
                let mut cancelled_orders = Vec::with_capacity(leg_exec.len());
                for (i, (sym, side, qty, fill_px, _)) in leg_exec.into_iter().enumerate() {
                    let id = Uuid::new_v4().to_string();
                    let ord = Order {
                        id: id.clone(),
                        client_order_id: format!("CMB-{}-{}", combo_id, i + 1),
                        symbol: sym,
                        side,
                        order_type: OrderType::Limit,
                        quantity: qty,
                        filled_qty: 0.0,
                        avg_fill_price: 0.0,
                        limit_price: Some(fill_px),
                        stop_price: None,
                        trailing_amount: None,
                        trailing_pct: None,
                        take_profit: None,
                        stop_loss: None,
                        oco_group: Some(combo_id.clone()),
                        time_in_force: TimeInForce::Ioc,
                        post_only: false,
                        queue_ahead_qty: 0.0,
                        effective_ts_ns: ts_ns,
                        pending_cancel_ts_ns: None,
                        parent_algo_id: None,
                        extended_hours: false,
                        status: OrderStatus::Cancelled,
                        fee: 0.0,
                        slippage: 0.0,
                        created_ts_ns: ts_ns,
                        updated_ts_ns: ts_ns,
                        reject_reason: Some(reason.clone()),
                        tag: if combo.tag.is_empty() {
                            format!("combo:{combo_id}:leg{}", i + 1)
                        } else {
                            combo.tag.clone()
                        },
                    };
                    self.record_order(ord.clone());
                    cancelled_orders.push(ord);
                }
                return (cancelled_orders, Vec::new(), Some(reason));
            }
        }

        // Pre-flight atomic combo RiskGate (kill switch, daily loss, Greeks caps, rate limit).
        let snap = portfolio.snapshot(ts_ns);
        let leg_cluster_inputs: Vec<quantlab_core::ClusterLegInput> =
            leg_exec.iter().map(|(_, _, _, _, c)| c.clone()).collect();
        let dec = risk.check_combo_order(&leg_cluster_inputs, &snap, &combo.tag, ts_ns);
        if !dec.approved {
            let reason = dec
                .reason
                .unwrap_or_else(|| "Combo order rejected by RiskGate".into());
            let mut rejected_orders = Vec::with_capacity(leg_exec.len());
            for (i, (sym, side, qty, fill_px, _)) in leg_exec.into_iter().enumerate() {
                let id = Uuid::new_v4().to_string();
                let ord = Order {
                    id,
                    client_order_id: format!("CMB-{}-{}", combo_id, i + 1),
                    symbol: sym,
                    side,
                    order_type: OrderType::Limit,
                    quantity: qty,
                    filled_qty: 0.0,
                    avg_fill_price: 0.0,
                    limit_price: Some(fill_px),
                    stop_price: None,
                    trailing_amount: None,
                    trailing_pct: None,
                    take_profit: None,
                    stop_loss: None,
                    oco_group: Some(combo_id.clone()),
                    time_in_force: TimeInForce::Ioc,
                    post_only: false,
                    queue_ahead_qty: 0.0,
                    effective_ts_ns: ts_ns,
                    pending_cancel_ts_ns: None,
                    parent_algo_id: None,
                    extended_hours: false,
                    status: OrderStatus::RiskRejected,
                    fee: 0.0,
                    slippage: 0.0,
                    created_ts_ns: ts_ns,
                    updated_ts_ns: ts_ns,
                    reject_reason: Some(reason.clone()),
                    tag: if combo.tag.is_empty() {
                        format!("combo:{combo_id}:leg{}", i + 1)
                    } else {
                        combo.tag.clone()
                    },
                };
                self.record_order(ord.clone());
                rejected_orders.push(ord);
            }
            return (rejected_orders, Vec::new(), Some(reason));
        }

        // Execute every leg atomically now that all preconditions succeeded.
        let mut out_orders = Vec::with_capacity(leg_exec.len());
        let mut out_fills = Vec::with_capacity(leg_exec.len());
        for (i, (sym, side, qty, fill_px, c_in)) in leg_exec.into_iter().enumerate() {
            if c_in.option_spec.is_some() {
                portfolio.set_option_iv(&sym, c_in.implied_vol);
                portfolio.set_spot_price(&combo.underlying, c_in.spot_price);
            }
            let id = Uuid::new_v4().to_string();
            let mut order = Order {
                id,
                client_order_id: format!("CMB-{}-{}", combo_id, i + 1),
                symbol: sym,
                side,
                order_type: if combo.net_limit_price.is_some() {
                    OrderType::Limit
                } else {
                    OrderType::Market
                },
                quantity: qty,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: combo.net_limit_price.map(|_| fill_px),
                stop_price: None,
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: Some(combo_id.clone()),
                time_in_force: TimeInForce::Ioc,
                post_only: false,
                queue_ahead_qty: 0.0,
                effective_ts_ns: ts_ns,
                pending_cancel_ts_ns: None,
                parent_algo_id: None,
                extended_hours: false,
                status: OrderStatus::Accepted,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: None,
                tag: if combo.tag.is_empty() {
                    format!("combo:{combo_id}:leg{}", i + 1)
                } else {
                    combo.tag.clone()
                },
            };
            let fill = self.execute_fill_qty(&mut order, qty, fill_px, false, ts_ns, portfolio);
            self.record_order(order.clone());
            self.fills.push(fill.clone());
            risk.record_fill();
            out_orders.push(order);
            out_fills.push(fill);
        }

        (out_orders, out_fills, None)
    }

    /// Atomic HFT Market-Maker two-sided quote updater:
    /// Quantizes passive bid (floor) and passive ask (ceil) to `tick_size`, quantizes quote sizes
    /// toward zero to `lot_size`, and preserves existing resting quotes (and FIFO queue priority!)
    /// whenever the quantized quote lies within `price_tolerance_bps`.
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
        let props = self.symbols.resolve(&sym);
        let q_bid_size = props.quantize_qty_toward_zero(bid_size.max(0.0));
        let q_ask_size = props.quantize_qty_toward_zero(ask_size.max(0.0));
        let q_bid_price = bid_price
            .filter(|p| p.is_finite() && *p > 0.0)
            .map(|p| props.quantize_passive_quote_price(p, OrderSide::Buy));
        let q_ask_price = ask_price
            .filter(|p| p.is_finite() && *p > 0.0)
            .map(|p| props.quantize_passive_quote_price(p, OrderSide::Sell));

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

        match q_bid_price.filter(|p| *p > 0.0 && q_bid_size > 1e-12) {
            Some(target_bp) => {
                let keep = existing_bid
                    .as_ref()
                    .map(|(_, cur_px, rem_q)| {
                        let diff_bps = ((cur_px - target_bp).abs() / target_bp) * 10_000.0;
                        diff_bps <= tol && (*rem_q - q_bid_size).abs() <= q_bid_size * 0.25
                    })
                    .unwrap_or(false);
                if !keep {
                    if let Some((old_id, _, _)) = existing_bid {
                        self.cancel_order_tracked(&old_id, ts_ns, risk);
                    }
                    let mut req = OrderRequest::simple(
                        sym.clone(),
                        OrderSide::Buy,
                        OrderType::Limit,
                        q_bid_size,
                    );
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
                    self.cancel_order_tracked(&old_id, ts_ns, risk);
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

        match q_ask_price.filter(|p| *p > 0.0 && q_ask_size > 1e-12) {
            Some(target_ap) => {
                let keep = existing_ask
                    .as_ref()
                    .map(|(_, cur_px, rem_q)| {
                        let diff_bps = ((cur_px - target_ap).abs() / target_ap) * 10_000.0;
                        diff_bps <= tol && (*rem_q - q_ask_size).abs() <= q_ask_size * 0.25
                    })
                    .unwrap_or(false);
                if !keep {
                    if let Some((old_id, _, _)) = existing_ask {
                        self.cancel_order_tracked(&old_id, ts_ns, risk);
                    }
                    let mut req =
                        OrderRequest::simple(sym, OrderSide::Sell, OrderType::Limit, q_ask_size);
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
                    self.cancel_order_tracked(&old_id, ts_ns, risk);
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

    fn cancel_oco_siblings(&mut self, filled_order: &Order, ts_ns: TimestampNs, _risk: &RiskGate) {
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

    pub fn match_resting_orders(
        &mut self,
        event: &MarketEvent,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) -> Vec<(Order, Fill)> {
        let evt_sym = event.symbol().to_uppercase();
        if let MarketEvent::TradingHalt {
            symbol,
            halted,
            reason,
            ..
        } = event
        {
            let sym = symbol.trim().to_uppercase();
            if *halted {
                self.halted_symbols.insert(
                    sym,
                    if reason.is_empty() {
                        "Exchange halt".into()
                    } else {
                        reason.clone()
                    },
                );
            } else {
                self.halted_symbols.remove(&sym);
            }
            return Vec::new();
        }
        self.symbols
            .update_fx_from_market_price(&evt_sym, event.last_price());

        if let MarketEvent::OptionChain(chain) = event {
            self.update_option_chain(chain);
        }

        let ts_ns = event.ts_ns();
        let sym_props = self.symbols.resolve(&evt_sym);
        let today = self.exchange_calendar.session_date(ts_ns);
        let session_kind = if sym_props.asset_class == quantlab_core::AssetClass::Equity {
            self.exchange_calendar.classify_session(ts_ns)
        } else {
            quantlab_core::TradingSessionKind::Regular
        };
        let is_daily = self.active_resolution == Some(quantlab_core::Resolution::Daily);

        // Track prior RTH closing price, SEC Rule 201 (-10% intraday SSR circuit breaker),
        // and settle/expire any lingering prior-session `Cls` orders on rollover.
        let mut rollover_executed: Vec<(Order, Fill)> = Vec::new();
        if sym_props.asset_class == quantlab_core::AssetClass::Equity {
            if let Some((prev_dt, prev_c)) = self.last_rth_close_candidate.get(&evt_sym).copied() {
                if today > prev_dt && prev_c.is_finite() && prev_c > 0.0 {
                    self.prior_rth_close.insert(evt_sym.clone(), prev_c);
                    if !is_daily && self.last_closing_auction_date.get(&evt_sym) != Some(&prev_dt) {
                        self.last_closing_auction_date
                            .insert(evt_sym.clone(), prev_dt);
                        let mut kept = Vec::with_capacity(self.open_orders.len());
                        let old_open = std::mem::take(&mut self.open_orders);
                        for mut ord in old_open {
                            let ord_dt = self.exchange_calendar.session_date(ord.created_ts_ns);
                            if ord.symbol == evt_sym
                                && ord.time_in_force == TimeInForce::Cls
                                && ord_dt <= prev_dt
                            {
                                let rem = (ord.quantity - ord.filled_qty).max(0.0);
                                let lim_ok = match (ord.order_type, ord.side, ord.limit_price) {
                                    (OrderType::Limit, OrderSide::Buy, Some(lim)) => {
                                        prev_c <= lim + 1e-12
                                    }
                                    (OrderType::Limit, OrderSide::Sell, Some(lim)) => {
                                        prev_c >= lim - 1e-12
                                    }
                                    _ => true,
                                };
                                if rem > 1e-12 && lim_ok {
                                    let fill = self.execute_fill_qty(
                                        &mut ord, rem, prev_c, false, ts_ns, portfolio,
                                    );
                                    self.sync_recorded_order(&ord);
                                    self.fills.push(fill.clone());
                                    risk.record_fill();
                                    rollover_executed.push((ord, fill));
                                } else {
                                    ord.status = OrderStatus::Expired;
                                    ord.reject_reason =
                                        Some("Closing auction expired at session rollover".into());
                                    ord.updated_ts_ns = ts_ns;
                                    self.sync_recorded_order(&ord);
                                }
                            } else {
                                kept.push(ord);
                            }
                        }
                        self.open_orders = kept;
                    }
                }
            }
            let evt_low = match event {
                MarketEvent::Bar(b) => b.low,
                MarketEvent::Tick(t) => t.price,
                _ => event.last_price(),
            };
            if self.config.enforce_ssr && evt_low.is_finite() && evt_low > 0.0 {
                if let Some(&prior_c) = self.prior_rth_close.get(&evt_sym) {
                    if prior_c > 0.0 && evt_low <= 0.90 * prior_c + 1e-12 {
                        let until = self.exchange_calendar.next_trading_day(today);
                        self.ssr_active_until_date
                            .entry(evt_sym.clone())
                            .and_modify(|d| {
                                if until > *d {
                                    *d = until;
                                }
                            })
                            .or_insert(until);
                    }
                }
            }
            if is_daily || session_kind == quantlab_core::TradingSessionKind::Regular {
                let c = event.last_price();
                if c.is_finite() && c > 0.0 {
                    self.last_rth_close_candidate
                        .insert(evt_sym.clone(), (today, c));
                }
            }
        }

        let is_opening_print = is_daily
            || (session_kind == quantlab_core::TradingSessionKind::Regular
                && self.last_opening_auction_date.get(&evt_sym) != Some(&today));
        if is_opening_print && !is_daily {
            self.last_opening_auction_date
                .insert(evt_sym.clone(), today);
        }
        let in_lunch = !is_daily && self.exchange_calendar.is_in_lunch_break(ts_ns);
        let bar_reaches_rth_close = matches!(event, MarketEvent::Bar(_))
            && !in_lunch
            && session_kind == quantlab_core::TradingSessionKind::Regular
            && self
                .active_resolution
                .and_then(|r| r.bar_period_secs())
                .is_some_and(|secs| {
                    let bar_end_ns = ts_ns.saturating_add(secs.saturating_mul(1_000_000_000));
                    matches!(
                        self.exchange_calendar.classify_session(bar_end_ns),
                        quantlab_core::TradingSessionKind::PostMarket
                            | quantlab_core::TradingSessionKind::Closed
                    )
                });
        let is_closing_print = is_daily
            || (!in_lunch
                && (matches!(
                    session_kind,
                    quantlab_core::TradingSessionKind::PostMarket
                        | quantlab_core::TradingSessionKind::Closed
                ) || bar_reaches_rth_close)
                && self.last_closing_auction_date.get(&evt_sym) != Some(&today));
        if is_closing_print && !is_daily {
            self.last_closing_auction_date
                .insert(evt_sym.clone(), today);
        }

        if self.open_orders.is_empty() {
            match event {
                MarketEvent::OrderBook(ob) => {
                    self.last_books.insert(evt_sym, ob.clone());
                }
                MarketEvent::Bar(bar) => {
                    self.last_books.remove(&evt_sym);
                    self.record_bar_stat(&evt_sym, bar.close, bar.volume);
                }
                MarketEvent::Tick(_)
                | MarketEvent::OptionChain(_)
                | MarketEvent::TradingHalt { .. } => {}
            }
            return rollover_executed;
        }

        let prev_book = if matches!(event, MarketEvent::OrderBook(_)) {
            self.last_books.get(&evt_sym).cloned()
        } else {
            None
        };
        let mut working_book = match event {
            MarketEvent::OrderBook(ob) => Some(ob.clone()),
            MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => None,
            _ => None,
        };

        let bar_participation_budget = match (event, &self.config.slippage_model) {
            (
                MarketEvent::Bar(bar),
                quantlab_core::SlippageModel::SquareRootAdv {
                    max_bar_participation_pct: Some(pct),
                    ..
                },
            ) if bar.volume.is_finite() && bar.volume > 0.0 && pct.is_finite() && *pct > 0.0 => {
                let raw_cap = bar.volume * pct.clamp(0.001, 1.0);
                Some(raw_cap)
            }
            _ => None,
        };
        let mut bar_volume_used = 0.0_f64;

        let mut executed = rollover_executed;
        let mut cancelled_oco_groups: Vec<String> = Vec::new();
        let mut bracket_spawns: Vec<(Order, f64, f64)> = Vec::new();
        let mut remaining = Vec::with_capacity(self.open_orders.len());
        let mut open = std::mem::take(&mut self.open_orders);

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

        // Daily limit-up / limit-down lock detection for China A-Shares & capped markets.
        let (limit_up_locked, limit_down_locked) =
            if let Some(lim_pct) = sym_props.daily_price_limit_pct {
                if let Some(&prior_c) = self.prior_rth_close.get(&evt_sym) {
                    if prior_c > 0.0 && lim_pct > 0.0 {
                        let upper = (prior_c * (1.0 + lim_pct) * 100.0).round() / 100.0;
                        let lower = (prior_c * (1.0 - lim_pct) * 100.0).round() / 100.0;
                        let mkt_px = event.last_price();
                        let (no_ask, no_bid) = match event {
                            MarketEvent::Tick(t) => (t.ask <= 0.0, t.bid <= 0.0),
                            MarketEvent::OrderBook(ob) => (ob.asks.is_empty(), ob.bids.is_empty()),
                            MarketEvent::Bar(b) => (
                                (b.high - b.low).abs() < 1e-6 && mkt_px >= upper - 1e-6,
                                (b.high - b.low).abs() < 1e-6 && mkt_px <= lower + 1e-6,
                            ),
                            _ => (false, false),
                        };
                        (
                            mkt_px >= upper - 1e-6 && no_ask,
                            mkt_px <= lower + 1e-6 && no_bid,
                        )
                    } else {
                        (false, false)
                    }
                } else {
                    (false, false)
                }
            } else {
                (false, false)
            };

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
            if ord.symbol != evt_sym || ts_ns < ord.effective_ts_ns {
                remaining.push(ord);
                continue;
            }
            if self.halted_symbols.contains_key(&ord.symbol) || in_lunch {
                remaining.push(ord);
                continue;
            }
            if (ord.side == OrderSide::Buy && limit_up_locked)
                || (ord.side == OrderSide::Sell && limit_down_locked)
            {
                remaining.push(ord);
                continue;
            }

            let rem_qty = (ord.quantity - ord.filled_qty).max(0.0);
            if rem_qty <= 1e-12 {
                continue;
            }

            let outcome = if matches!(ord.time_in_force, TimeInForce::Opg | TimeInForce::Cls) {
                let is_opg = ord.time_in_force == TimeInForce::Opg;
                let triggered = if is_opg {
                    is_opening_print
                } else {
                    is_closing_print
                };
                if !triggered {
                    MatchOutcome::Resting
                } else {
                    let auction_px = match event {
                        MarketEvent::Bar(bar) => {
                            if is_opg {
                                bar.open
                            } else {
                                bar.close
                            }
                        }
                        MarketEvent::Tick(t) => t.price,
                        _ => event.last_price(),
                    };
                    let lim_ok = match (ord.order_type, ord.side, ord.limit_price) {
                        (OrderType::Limit, OrderSide::Buy, Some(lim)) => auction_px <= lim + 1e-12,
                        (OrderType::Limit, OrderSide::Sell, Some(lim)) => auction_px >= lim - 1e-12,
                        _ => true,
                    };
                    if auction_px > 0.0 && lim_ok {
                        MatchOutcome::Fill {
                            price: auction_px,
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        }
                    } else {
                        MatchOutcome::ExpireOrReject {
                            status: OrderStatus::Expired,
                            reason: Some(format!(
                                "{} auction print {:.4} did not satisfy order limit",
                                if is_opg { "Opening" } else { "Closing" },
                                auction_px
                            )),
                        }
                    }
                }
            } else if !is_daily
                && self.config.allow_extended_hours
                && matches!(
                    session_kind,
                    quantlab_core::TradingSessionKind::PreMarket
                        | quantlab_core::TradingSessionKind::PostMarket
                )
                && !ord.extended_hours
            {
                // Hold RTH-only orders inactive during PreMarket/PostMarket sessions.
                MatchOutcome::Resting
            } else {
                match event {
                    MarketEvent::Bar(bar) => check_and_ratchet_bar(&mut ord, bar, rem_qty),
                    MarketEvent::Tick(tick) => check_and_ratchet_tick(
                        &mut ord,
                        tick,
                        rem_qty,
                        self.config.queue_position_model,
                    ),
                    MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => continue,
                    MarketEvent::OrderBook(_) => {
                        if let Some(ref mut wb) = working_book {
                            let ref_px = wb
                                .bids
                                .first()
                                .map(|l| l.price)
                                .or_else(|| wb.asks.first().map(|l| l.price))
                                .or(ord.limit_price)
                                .unwrap_or(0.0);
                            check_and_ratchet_orderbook(
                                &mut ord,
                                wb,
                                prev_book.as_ref(),
                                rem_qty,
                                self.config.queue_position_model,
                                sym_props.effective_lot_size(),
                                sym_props.effective_tick_size(ref_px),
                            )
                        } else {
                            MatchOutcome::Resting
                        }
                    }
                }
            };

            match outcome {
                MatchOutcome::Fill {
                    price,
                    qty,
                    is_maker,
                    l2_impact_per_unit,
                } => {
                    let eff_qty = if let Some(budget) = bar_participation_budget {
                        let avail = (budget - bar_volume_used).max(0.0);
                        let capped = sym_props.quantize_qty_toward_zero(qty.min(avail));
                        if capped <= 1e-12 {
                            if matches!(ord.time_in_force, TimeInForce::Ioc | TimeInForce::Fok) {
                                ord.status = OrderStatus::Expired;
                                ord.updated_ts_ns = ts_ns;
                                self.sync_recorded_order(&ord);
                            } else {
                                remaining.push(ord);
                            }
                            continue;
                        }
                        bar_volume_used += capped;
                        capped
                    } else {
                        qty
                    };
                    let fill = self.execute_fill_qty_with_impact(
                        &mut ord,
                        eff_qty,
                        price,
                        is_maker,
                        l2_impact_per_unit,
                        ts_ns,
                        portfolio,
                    );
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
                    risk.record_fill();
                    executed.push((ord.clone(), fill));
                    if ord.status.is_open() {
                        remaining.push(ord);
                    }
                }
                MatchOutcome::ExpireOrReject { status, reason } => {
                    ord.status = status;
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

        if let Some(wb) = working_book {
            self.last_books.insert(evt_sym, wb);
        } else if let MarketEvent::Bar(bar) = event {
            self.last_books.remove(&evt_sym);
            self.record_bar_stat(&evt_sym, bar.close, bar.volume);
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
                // Automatic exchange-side OCO sibling expiration on fill must NOT inflate
                // the strategy's explicit cancel-to-fill ratio.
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

    fn record_bar_stat(&mut self, sym: &str, close: f64, volume: f64) {
        if !close.is_finite() || close <= 0.0 || !volume.is_finite() || volume < 0.0 {
            return;
        }
        let dq = self
            .bar_stats
            .entry(sym.to_uppercase())
            .or_insert_with(|| std::collections::VecDeque::with_capacity(64));
        dq.push_back((close, volume));
        while dq.len() > 256 {
            dq.pop_front();
        }
    }

    /// Computes temporary slippage rate (fractional price impact) under the active `SlippageModel`.
    fn compute_slippage_rate(
        &self,
        symbol: &str,
        fill_qty: f64,
        is_maker: bool,
        order_type: OrderType,
    ) -> f64 {
        if is_maker || order_type == OrderType::Limit {
            return 0.0;
        }
        match self.config.slippage_model {
            quantlab_core::SlippageModel::FixedBps => self.config.slippage_bps / 10_000.0,
            quantlab_core::SlippageModel::SquareRootAdv {
                impact_coeff,
                adv_lookback_bars,
                ..
            } => {
                let sym = symbol.trim().to_uppercase();
                let lookback = adv_lookback_bars.clamp(2, 256);
                let Some(dq) = self.bar_stats.get(&sym) else {
                    return self.config.slippage_bps / 10_000.0;
                };
                if dq.is_empty() {
                    return self.config.slippage_bps / 10_000.0;
                }
                let start = dq.len().saturating_sub(lookback);
                let mut vol_sum = 0.0;
                let mut n = 0usize;
                let mut rets = Vec::with_capacity(lookback);
                let mut prev_close: Option<f64> = None;
                for &(c, v) in dq.iter().skip(start) {
                    vol_sum += v.max(0.0);
                    n += 1;
                    if let Some(pc) = prev_close {
                        if pc > 0.0 && c > 0.0 {
                            rets.push((c / pc) - 1.0);
                        }
                    }
                    prev_close = Some(c);
                }
                let adv = (vol_sum / n.max(1) as f64).max(1.0);
                let sigma = if rets.len() >= 2 {
                    let mean = rets.iter().sum::<f64>() / rets.len() as f64;
                    let var = rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>()
                        / (rets.len() - 1) as f64;
                    var.sqrt().clamp(0.001, 0.20)
                } else {
                    0.01
                };
                let ratio = (fill_qty.max(0.0) / adv).sqrt();
                (impact_coeff.max(0.0) * sigma * ratio).clamp(0.0, 0.10)
            }
        }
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
        self.execute_fill_qty_with_impact(
            order, fill_qty, base_price, is_maker, None, ts_ns, portfolio,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_fill_qty_with_impact(
        &self,
        order: &mut Order,
        fill_qty: f64,
        base_price: f64,
        is_maker: bool,
        l2_impact_per_unit: Option<f64>,
        ts_ns: TimestampNs,
        portfolio: &mut PortfolioAccountant,
    ) -> Fill {
        let unit_scale = self.symbols.unit_scale(&order.symbol);
        let (fill_price, slippage_cost) = if let Some(impact_unit) = l2_impact_per_unit {
            // Multi-level L2 book sweep: `base_price` is already the exact swept VWAP!
            (base_price, impact_unit.abs() * fill_qty * unit_scale)
        } else {
            let slip_rate =
                self.compute_slippage_rate(&order.symbol, fill_qty, is_maker, order.order_type);
            let fp = match order.side {
                OrderSide::Buy => base_price * (1.0 + slip_rate),
                OrderSide::Sell => (base_price * (1.0 - slip_rate)).max(1e-8),
            };
            (fp, (fp - base_price).abs() * fill_qty * unit_scale)
        };

        let notional = fill_price * fill_qty * unit_scale;
        let fee = self.compute_fill_fee(&order.symbol, order.side, fill_qty, notional, is_maker);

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
        if !px.is_finite() || px <= 0.0 {
            return None;
        }
        let props = portfolio.symbols.resolve(&sym);
        let unit_scale = props.contract_multiplier * props.fx_rate_to_base;
        let unit_notional = px * unit_scale;
        if unit_notional <= 0.0 {
            return None;
        }

        let snap = portfolio.snapshot(0);
        let target_value = snap.equity * target_weight;
        let current_qty = snap.positions.get(&sym).map(|p| p.quantity).unwrap_or(0.0);
        let target_qty = target_value / unit_notional;
        let raw_delta = target_qty - current_qty;
        let is_full_exit = target_weight.abs() <= 1e-12 && current_qty.abs() > 1e-12;

        let mut quantized_delta = props.quantize_qty_toward_zero(raw_delta);
        if is_full_exit && quantized_delta.abs() <= 1e-12 {
            // Allow closing residual sub-lot dust left over from fractional reverse splits
            quantized_delta = -current_qty;
        }
        if quantized_delta.abs() <= 1e-12 {
            return None;
        }

        let is_reducing = current_qty.abs() > 1e-12
            && quantized_delta.signum() != current_qty.signum()
            && quantized_delta.abs() <= current_qty.abs() + 1e-6;

        let order_notional = quantized_delta.abs() * unit_notional;
        if !is_reducing {
            if props.min_order_qty > 0.0 && quantized_delta.abs() + 1e-9 < props.min_order_qty {
                return None;
            }
            if order_notional + 1e-6 < props.min_notional.max(1.0) {
                return None;
            }
        } else if order_notional < 1e-6 {
            return None;
        }

        let mut req = OrderRequest::simple(
            sym,
            if quantized_delta > 0.0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            OrderType::Market,
            quantized_delta.abs(),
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
        let upper_targets: BTreeMap<String, f64> = targets
            .iter()
            .map(|(k, &v)| (k.trim().to_uppercase(), v))
            .collect();

        // Liquidate positions not present in target map
        for (sym, pos) in &portfolio.positions {
            if !upper_targets.contains_key(sym) && pos.quantity.abs() > 1e-12 {
                if let Some(req) =
                    Self::build_target_weight_order(sym, 0.0, tag.to_string(), portfolio, prices)
                {
                    sells.push(req);
                }
            }
        }

        for (sym, &weight) in &upper_targets {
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

enum L2SweepResult {
    NoFill,
    FokInsufficient,
    Filled {
        qty: f64,
        vwap_price: f64,
        impact_per_unit: f64,
    },
}

fn quantize_lot_floor(qty: f64, lot_size: f64) -> f64 {
    if !qty.is_finite() || qty <= 0.0 {
        return 0.0;
    }
    if !lot_size.is_finite() || lot_size <= 0.0 {
        return qty;
    }
    let steps = ((qty / lot_size) + 1e-9).floor();
    ((steps * lot_size) * 1e10).round() / 1e10
}

/// Sweeps an aggressive `Market` or marketable `Limit` order across available multi-level L2 depth,
/// computing volume-weighted average fill price (`VWAP`), partial fills when requested size exceeds
/// visible book liquidity, and strict `FOK` all-or-none validation without mutating book state on abort.
fn sweep_l2_depth(
    side: OrderSide,
    req_qty: f64,
    limit_price: Option<f64>,
    tif: TimeInForce,
    book: &mut OrderBookSnapshot,
    lot_size: f64,
) -> L2SweepResult {
    let levels: &mut Vec<OrderBookLevel> = match side {
        OrderSide::Buy => &mut book.asks,
        OrderSide::Sell => &mut book.bids,
    };
    if levels.is_empty() || req_qty <= 1e-12 {
        return L2SweepResult::NoFill;
    }

    let is_marketable = |px: f64| -> bool {
        match (side, limit_price) {
            (_, None) => px > 0.0,
            (OrderSide::Buy, Some(lim)) => px > 0.0 && px <= lim + 1e-12,
            (OrderSide::Sell, Some(lim)) => px > 0.0 && px >= lim - 1e-12,
        }
    };

    let mut avail_total = 0.0;
    let mut best_top_px = 0.0;
    for lvl in levels.iter() {
        if !is_marketable(lvl.price) {
            break;
        }
        if best_top_px <= 0.0 {
            best_top_px = lvl.price;
        }
        avail_total += lvl.size.max(0.0);
        if avail_total >= req_qty {
            break;
        }
    }

    if avail_total <= 1e-12 {
        return L2SweepResult::NoFill;
    }
    if matches!(tif, TimeInForce::Fok) && avail_total + 1e-9 < req_qty {
        return L2SweepResult::FokInsufficient;
    }

    let target_fill = if avail_total + 1e-9 >= req_qty {
        req_qty
    } else {
        quantize_lot_floor(avail_total, lot_size)
    };
    if target_fill <= 1e-12 {
        return if matches!(tif, TimeInForce::Fok) {
            L2SweepResult::FokInsufficient
        } else {
            L2SweepResult::NoFill
        };
    }

    let mut filled = 0.0;
    let mut cost = 0.0;
    for lvl in levels.iter_mut() {
        if !is_marketable(lvl.price) || filled + 1e-12 >= target_fill {
            break;
        }
        let take = (target_fill - filled).min(lvl.size.max(0.0));
        if take > 1e-12 {
            cost += take * lvl.price;
            filled += take;
            lvl.size = (lvl.size - take).max(0.0);
        }
    }
    levels.retain(|l| l.size > 1e-12);

    if filled <= 1e-12 {
        return L2SweepResult::NoFill;
    }
    let vwap = cost / filled;
    let impact_per_unit = if best_top_px > 0.0 {
        (vwap - best_top_px).abs()
    } else {
        0.0
    };
    L2SweepResult::Filled {
        qty: filled,
        vwap_price: vwap,
        impact_per_unit,
    }
}

fn find_l2_level_size(
    book: &OrderBookSnapshot,
    side: OrderSide,
    price: f64,
    tol: f64,
) -> Option<f64> {
    let levels = match side {
        OrderSide::Buy => &book.bids,
        OrderSide::Sell => &book.asks,
    };
    let eps = tol.max(1e-9);
    levels
        .iter()
        .find(|l| (l.price - price).abs() <= eps)
        .map(|l| l.size.max(0.0))
}

enum MatchOutcome {
    Resting,
    Fill {
        price: f64,
        qty: f64,
        is_maker: bool,
        l2_impact_per_unit: Option<f64>,
    },
    ExpireOrReject {
        status: OrderStatus,
        reason: Option<String>,
    },
}

fn check_and_ratchet_orderbook(
    ord: &mut Order,
    book: &mut OrderBookSnapshot,
    prev_book: Option<&OrderBookSnapshot>,
    rem_qty: f64,
    queue_model: bool,
    lot_size: f64,
    tick_size: f64,
) -> MatchOutcome {
    let best_bid = book.bids.first().map(|l| l.price).unwrap_or(0.0);
    let best_ask = book.asks.first().map(|l| l.price).unwrap_or(0.0);
    if best_bid <= 0.0 && best_ask <= 0.0 {
        return MatchOutcome::Resting;
    }
    let mid = if best_bid > 0.0 && best_ask > 0.0 {
        (best_bid + best_ask) * 0.5
    } else {
        best_bid.max(best_ask)
    };
    let px_tol = if tick_size > 0.0 {
        tick_size * 0.49
    } else {
        1e-6
    };

    match ord.order_type {
        OrderType::Market => {
            match sweep_l2_depth(ord.side, rem_qty, None, ord.time_in_force, book, lot_size) {
                L2SweepResult::Filled {
                    qty,
                    vwap_price,
                    impact_per_unit,
                } => MatchOutcome::Fill {
                    price: vwap_price,
                    qty,
                    is_maker: false,
                    l2_impact_per_unit: Some(impact_per_unit),
                },
                L2SweepResult::FokInsufficient => MatchOutcome::ExpireOrReject {
                    status: OrderStatus::Expired,
                    reason: Some("FOK order expired: insufficient L2 depth".into()),
                },
                L2SweepResult::NoFill => MatchOutcome::Resting,
            }
        }
        OrderType::Limit => {
            let Some(lim) = ord.limit_price else {
                return MatchOutcome::Resting;
            };

            // First arrival onto L2 book after simulated_latency_us
            if ord.queue_ahead_qty < 0.0 {
                let crosses = match ord.side {
                    OrderSide::Buy => best_ask > 0.0 && lim >= best_ask - 1e-12,
                    OrderSide::Sell => best_bid > 0.0 && lim <= best_bid + 1e-12,
                };
                if crosses {
                    if ord.post_only {
                        return MatchOutcome::ExpireOrReject {
                            status: OrderStatus::Cancelled,
                            reason: Some(
                                "Post-Only order cancelled on arrival: quote crossed".into(),
                            ),
                        };
                    }
                    ord.queue_ahead_qty = 0.0;
                    return match sweep_l2_depth(
                        ord.side,
                        rem_qty,
                        Some(lim),
                        ord.time_in_force,
                        book,
                        lot_size,
                    ) {
                        L2SweepResult::Filled {
                            qty,
                            vwap_price,
                            impact_per_unit,
                        } => MatchOutcome::Fill {
                            price: vwap_price,
                            qty,
                            is_maker: false,
                            l2_impact_per_unit: Some(impact_per_unit),
                        },
                        L2SweepResult::FokInsufficient => MatchOutcome::ExpireOrReject {
                            status: OrderStatus::Expired,
                            reason: Some("FOK order expired: insufficient L2 depth".into()),
                        },
                        L2SweepResult::NoFill => MatchOutcome::Resting,
                    };
                }

                ord.queue_ahead_qty = if queue_model {
                    if let Some(lvl_sz) = find_l2_level_size(book, ord.side, lim, px_tol) {
                        lvl_sz
                    } else {
                        match ord.side {
                            OrderSide::Buy if best_bid > 0.0 && lim > best_bid => 0.0,
                            OrderSide::Sell if best_ask > 0.0 && lim < best_ask => 0.0,
                            OrderSide::Buy => book.bids.last().map(|l| l.size * 0.5).unwrap_or(0.0),
                            OrderSide::Sell => {
                                book.asks.last().map(|l| l.size * 0.5).unwrap_or(0.0)
                            }
                        }
                    }
                } else {
                    0.0
                };
                return MatchOutcome::Resting;
            }

            // 1. Price Trade-Through (opposing best quote crossed strictly past our passive limit)
            let trade_through = match ord.side {
                OrderSide::Buy => best_ask > 0.0 && best_ask <= lim - 1e-12,
                OrderSide::Sell => best_bid > 0.0 && best_bid >= lim + 1e-12,
            };
            if trade_through {
                ord.queue_ahead_qty = 0.0;
                return MatchOutcome::Fill {
                    price: lim,
                    qty: rem_qty,
                    is_maker: true,
                    l2_impact_per_unit: Some(0.0),
                };
            }

            // 2. Resting level wiped out or shrunk in visible L2 book since `prev_book`
            if let Some(prev) = prev_book {
                let prev_best_bid = prev.bids.first().map(|l| l.price).unwrap_or(0.0);
                let prev_best_ask = prev.asks.first().map(|l| l.price).unwrap_or(0.0);

                // Entire resting price level was consumed by aggressive flow moving top-of-book past `lim`
                let level_wiped = match ord.side {
                    OrderSide::Buy => {
                        prev_best_bid >= lim - 1e-12 && best_bid > 0.0 && best_bid < lim - 1e-12
                    }
                    OrderSide::Sell => {
                        prev_best_ask <= lim + 1e-12 && best_ask > 0.0 && best_ask > lim + 1e-12
                    }
                };
                if level_wiped {
                    ord.queue_ahead_qty = 0.0;
                    return MatchOutcome::Fill {
                        price: lim,
                        qty: rem_qty,
                        is_maker: true,
                        l2_impact_per_unit: Some(0.0),
                    };
                }

                // Queue shrinkage at our active top-of-book level
                let at_active_touch = match ord.side {
                    OrderSide::Buy => best_bid > 0.0 && (best_bid - lim).abs() <= px_tol,
                    OrderSide::Sell => best_ask > 0.0 && (best_ask - lim).abs() <= px_tol,
                };
                if at_active_touch && queue_model {
                    if let (Some(prev_sz), Some(cur_sz)) = (
                        find_l2_level_size(prev, ord.side, lim, px_tol),
                        find_l2_level_size(book, ord.side, lim, px_tol),
                    ) {
                        if prev_sz > cur_sz + 1e-12 {
                            let depleted = prev_sz - cur_sz;
                            if depleted <= ord.queue_ahead_qty {
                                ord.queue_ahead_qty -= depleted;
                                return MatchOutcome::Resting;
                            }
                            let avail = depleted - ord.queue_ahead_qty;
                            ord.queue_ahead_qty = 0.0;
                            let raw_fill = avail.min(rem_qty);
                            let fill_q = if raw_fill + 1e-9 >= rem_qty {
                                rem_qty
                            } else {
                                quantize_lot_floor(raw_fill, lot_size)
                            };
                            if matches!(ord.time_in_force, TimeInForce::Fok)
                                && fill_q + 1e-9 < rem_qty
                            {
                                return MatchOutcome::ExpireOrReject {
                                    status: OrderStatus::Expired,
                                    reason: Some("FOK insufficient liquidity".into()),
                                };
                            }
                            if fill_q > 1e-12 {
                                return MatchOutcome::Fill {
                                    price: lim,
                                    qty: fill_q,
                                    is_maker: true,
                                    l2_impact_per_unit: Some(0.0),
                                };
                            }
                        }
                    }
                }
            }

            // 3. Locked/crossed touch when queue is already cleared or queue model is disabled
            let touched = match ord.side {
                OrderSide::Buy => best_ask > 0.0 && best_ask <= lim + 1e-12,
                OrderSide::Sell => best_bid > 0.0 && best_bid >= lim - 1e-12,
            };
            if touched && (!queue_model || ord.queue_ahead_qty <= 1e-12) {
                return MatchOutcome::Fill {
                    price: lim,
                    qty: rem_qty,
                    is_maker: true,
                    l2_impact_per_unit: Some(0.0),
                };
            }

            MatchOutcome::Resting
        }
        OrderType::Stop => {
            let Some(stp) = ord.stop_price else {
                return MatchOutcome::Resting;
            };
            let triggered = match ord.side {
                OrderSide::Buy => (best_ask > 0.0 && best_ask >= stp) || mid >= stp,
                OrderSide::Sell => (best_bid > 0.0 && best_bid <= stp) || mid <= stp,
            };
            if !triggered {
                return MatchOutcome::Resting;
            }
            match sweep_l2_depth(ord.side, rem_qty, None, ord.time_in_force, book, lot_size) {
                L2SweepResult::Filled {
                    qty,
                    vwap_price,
                    impact_per_unit,
                } => MatchOutcome::Fill {
                    price: vwap_price,
                    qty,
                    is_maker: false,
                    l2_impact_per_unit: Some(impact_per_unit),
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::StopLimit => {
            let (Some(stp), Some(lim)) = (ord.stop_price, ord.limit_price) else {
                return MatchOutcome::Resting;
            };
            let triggered = match ord.side {
                OrderSide::Buy => (best_ask > 0.0 && best_ask >= stp) || mid >= stp,
                OrderSide::Sell => (best_bid > 0.0 && best_bid <= stp) || mid <= stp,
            };
            if !triggered {
                return MatchOutcome::Resting;
            }
            ord.order_type = OrderType::Limit;
            ord.stop_price = None;
            match sweep_l2_depth(
                ord.side,
                rem_qty,
                Some(lim),
                ord.time_in_force,
                book,
                lot_size,
            ) {
                L2SweepResult::Filled {
                    qty,
                    vwap_price,
                    impact_per_unit,
                } => MatchOutcome::Fill {
                    price: vwap_price,
                    qty,
                    is_maker: false,
                    l2_impact_per_unit: Some(impact_per_unit),
                },
                L2SweepResult::FokInsufficient => MatchOutcome::ExpireOrReject {
                    status: OrderStatus::Expired,
                    reason: Some("FOK order expired: insufficient L2 depth".into()),
                },
                L2SweepResult::NoFill => MatchOutcome::Resting,
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(mid);
            match ord.side {
                OrderSide::Sell => {
                    let ref_bid = if best_bid > 0.0 { best_bid } else { mid };
                    if ref_bid <= cur_stop {
                        return match sweep_l2_depth(
                            ord.side,
                            rem_qty,
                            None,
                            ord.time_in_force,
                            book,
                            lot_size,
                        ) {
                            L2SweepResult::Filled {
                                qty,
                                vwap_price,
                                impact_per_unit,
                            } => MatchOutcome::Fill {
                                price: vwap_price,
                                qty,
                                is_maker: false,
                                l2_impact_per_unit: Some(impact_per_unit),
                            },
                            _ => MatchOutcome::Resting,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| ref_bid * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = ref_bid - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
                OrderSide::Buy => {
                    let ref_ask = if best_ask > 0.0 { best_ask } else { mid };
                    if ref_ask >= cur_stop {
                        return match sweep_l2_depth(
                            ord.side,
                            rem_qty,
                            None,
                            ord.time_in_force,
                            book,
                            lot_size,
                        ) {
                            L2SweepResult::Filled {
                                qty,
                                vwap_price,
                                impact_per_unit,
                            } => MatchOutcome::Fill {
                                price: vwap_price,
                                qty,
                                is_maker: false,
                                l2_impact_per_unit: Some(impact_per_unit),
                            },
                            _ => MatchOutcome::Resting,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| ref_ask * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = ref_ask + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
            }
        }
    }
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
                    l2_impact_per_unit: None,
                },
                OrderSide::Sell if bar.high >= lim => MatchOutcome::Fill {
                    price: lim.max(bar.open),
                    qty: rem_qty,
                    is_maker: bar.open < lim,
                    l2_impact_per_unit: None,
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
                    l2_impact_per_unit: None,
                },
                OrderSide::Sell if bar.low <= stp => MatchOutcome::Fill {
                    price: stp.min(bar.open),
                    qty: rem_qty,
                    is_maker: false,
                    l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
                        };
                    }
                    let post_trigger_low = if bullish { bar.close } else { bar.low };
                    if post_trigger_low <= lim + 1e-12 {
                        MatchOutcome::Fill {
                            price: lim,
                            qty: rem_qty,
                            is_maker: true,
                            l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
                        };
                    }
                    let post_trigger_high = if bullish { bar.high } else { bar.close };
                    if post_trigger_high >= lim - 1e-12 {
                        MatchOutcome::Fill {
                            price: lim,
                            qty: rem_qty,
                            is_maker: true,
                            l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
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
            l2_impact_per_unit: None,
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
                l2_impact_per_unit: None,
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
                        return MatchOutcome::ExpireOrReject {
                            status: OrderStatus::Cancelled,
                            reason: Some(
                                "Post-Only order cancelled on arrival: quote crossed".into(),
                            ),
                        };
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
                        l2_impact_per_unit: None,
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
                    l2_impact_per_unit: None,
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
                        l2_impact_per_unit: None,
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
                    return MatchOutcome::ExpireOrReject {
                        status: OrderStatus::Expired,
                        reason: Some("FOK insufficient liquidity".into()),
                    };
                }
                if fill_q > 1e-12 {
                    return MatchOutcome::Fill {
                        price: lim,
                        qty: fill_q,
                        is_maker: true,
                        l2_impact_per_unit: None,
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
                    l2_impact_per_unit: None,
                },
                OrderSide::Sell if tick.price <= stp => MatchOutcome::Fill {
                    price: if tick.bid > 0.0 { tick.bid } else { tick.price },
                    qty: rem_qty,
                    is_maker: false,
                    l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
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
                            l2_impact_per_unit: None,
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
#[allow(clippy::field_reassign_with_default)]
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
        let (ord, imm_fill) =
            engine.submit_order(req, 1_000_000_000, 100.0, None, true, &risk, &mut portfolio);
        assert!(
            imm_fill.is_none(),
            "NextBarOpen must not fill on signal bar"
        );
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
        assert!(
            engine.open_orders.is_empty(),
            "OCO sibling TP must be cancelled"
        );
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

    #[test]
    fn lot_and_tick_quantization_split_adjustment_and_l2_walk_the_book_vwap_work() {
        let mut cfg = ExecutionConfig::default();
        cfg.fee_bps = 0.0;
        cfg.slippage_bps = 0.0;
        cfg.queue_position_model = true;
        let mut engine = MatchingEngine::new(cfg);
        let mut portfolio = PortfolioAccountant::new(500_000.0);
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_position_weight = 5.0;
        let risk = RiskGate::new(risk_cfg, 500_000.0);

        // 1. SetHoldings on ES (multiplier=50, lot_size=1.0) at 5800 ($290,000/contract):
        //    Target weight 1.0 on $500k => 1.724 contracts => rounds toward zero to 1.0 contract!
        let mut prices = HashMap::new();
        prices.insert("ES".into(), 5_800.0);
        let tw_req = MatchingEngine::build_target_weight_order(
            "ES",
            1.0,
            "target-es".into(),
            &portfolio,
            &prices,
        )
        .expect("target weight order for ES");
        assert!((tw_req.quantity - 1.0).abs() < 1e-9);

        // 2. Passive two-sided quote quantization on ES (tick_size = 0.25):
        //    Bid 5800.18 -> floors to 5800.00; Ask 5800.07 -> ceils to 5800.25 (never crosses!)
        engine.sync_two_sided_quotes(
            "ES",
            Some(5_800.18),
            1.9, // quantizes toward zero to 1.0 lot
            Some(5_800.07),
            2.4, // quantizes toward zero to 2.0 lots
            0.25,
            "es-mm",
            1_000,
            5_800.12,
            Some((5_800.00, 5_800.25)),
            false,
            &risk,
            &mut portfolio,
        );
        assert_eq!(engine.open_orders.len(), 2);
        let bid_o = engine
            .open_orders
            .iter()
            .find(|o| o.side == OrderSide::Buy)
            .unwrap();
        let ask_o = engine
            .open_orders
            .iter()
            .find(|o| o.side == OrderSide::Sell)
            .unwrap();
        assert!((bid_o.limit_price.unwrap() - 5_800.00).abs() < 1e-9);
        assert!((bid_o.quantity - 1.0).abs() < 1e-9);
        assert!((ask_o.limit_price.unwrap() - 5_800.25).abs() < 1e-9);
        assert!((ask_o.quantity - 2.0).abs() < 1e-9);
        engine.cancel_all(Some("ES"), 2_000);

        // 3. Multi-level L2 OrderBook Walk-the-Book VWAP, FOK rejection, IOC partial fill & L2 queue depletion
        let ob1 = MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 10_000,
            bids: vec![
                OrderBookLevel {
                    price: 60_000.0,
                    size: 1.5,
                },
                OrderBookLevel {
                    price: 59_990.0,
                    size: 2.0,
                },
            ],
            asks: vec![
                OrderBookLevel {
                    price: 60_010.0,
                    size: 1.0,
                },
                OrderBookLevel {
                    price: 60_020.0,
                    size: 2.0,
                },
                OrderBookLevel {
                    price: 60_050.0,
                    size: 1.0,
                },
            ],
        });
        engine.match_resting_orders(&ob1, &risk, &mut portfolio);

        // 3a. FOK requesting 5.0 BTC (> 4.0 visible ask depth) must expire without consuming book!
        let mut fok_req =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 5.0);
        fok_req.time_in_force = TimeInForce::Fok;
        let (fok_ord, fok_fill) = engine.submit_order(
            fok_req,
            10_000,
            60_005.0,
            Some((60_000.0, 60_010.0)),
            false,
            &risk,
            &mut portfolio,
        );
        assert_eq!(fok_ord.status, OrderStatus::Expired);
        assert!(fok_fill.is_none());

        // 3b. Marketable Buy for 2.5 BTC walks asks[0] (1.0 @ 60010) + asks[1] (1.5 @ 60020)
        //     Exact VWAP = (1.0*60010 + 1.5*60020) / 2.5 = 60,016.0!
        let sweep_req =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 2.5);
        let (sw_ord, sw_fill) = engine.submit_order(
            sweep_req,
            10_000,
            60_005.0,
            Some((60_000.0, 60_010.0)),
            false,
            &risk,
            &mut portfolio,
        );
        let sw_fill = sw_fill.expect("VWAP L2 sweep fill");
        assert_eq!(sw_ord.status, OrderStatus::Filled);
        assert!((sw_fill.price - 60_016.0).abs() < 1e-6);
        // Dollar impact vs best ask 60010 = (60016 - 60010) * 2.5 = $15.00
        assert!((sw_fill.slippage - 15.0).abs() < 1e-6);

        // 3c. IOC Limit Buy at 60_025 for 2.0 BTC only finds remaining 0.5 BTC @ 60_020 (asks[2] @ 60_050 > limit!)
        //     -> Partially fills 0.5 BTC @ 60_020 and cancels remainder!
        let mut ioc_req =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 2.0);
        ioc_req.limit_price = Some(60_025.0);
        ioc_req.time_in_force = TimeInForce::Ioc;
        let (ioc_ord, ioc_fill) = engine.submit_order(
            ioc_req,
            10_000,
            60_010.0,
            Some((60_000.0, 60_020.0)),
            false,
            &risk,
            &mut portfolio,
        );
        let ioc_fill = ioc_fill.expect("IOC partial fill");
        assert!((ioc_fill.quantity - 0.5).abs() < 1e-9);
        assert!((ioc_fill.price - 60_020.0).abs() < 1e-6);
        assert_eq!(ioc_ord.status, OrderStatus::Cancelled);

        // 3d. Passive resting Limit Buy at 60_000.0 joins behind bids[0] = 1.5 BTC and fills via L2 queue shrinkage!
        let mut passive_bid =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.8);
        passive_bid.limit_price = Some(60_000.0);
        passive_bid.post_only = true;
        engine.submit_order(
            passive_bid,
            11_000,
            60_025.0,
            Some((60_000.0, 60_050.0)),
            false,
            &risk,
            &mut portfolio,
        );
        // Snapshot 2: initializes queue_ahead_qty = 1.5 BTC
        let ob2 = MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 20_000,
            bids: vec![OrderBookLevel {
                price: 60_000.0,
                size: 1.5,
            }],
            asks: vec![OrderBookLevel {
                price: 60_050.0,
                size: 1.0,
            }],
        });
        assert!(engine
            .match_resting_orders(&ob2, &risk, &mut portfolio)
            .is_empty());
        assert!((engine.open_orders[0].queue_ahead_qty - 1.5).abs() < 1e-9);

        // Snapshot 3: bids[0] shrinks from 1.5 -> 0.4 (1.1 depleted => stays resting with 0.4 ahead)
        let ob3 = MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 30_000,
            bids: vec![OrderBookLevel {
                price: 60_000.0,
                size: 0.4,
            }],
            asks: vec![OrderBookLevel {
                price: 60_050.0,
                size: 1.0,
            }],
        });
        assert!(engine
            .match_resting_orders(&ob3, &risk, &mut portfolio)
            .is_empty());
        assert!((engine.open_orders[0].queue_ahead_qty - 0.4).abs() < 1e-9);

        // Snapshot 4: bids[0] shrinks from 0.4 -> 0.0 (level wiped to 59_990 => fills all 0.8 BTC as Maker!)
        let ob4 = MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 40_000,
            bids: vec![OrderBookLevel {
                price: 59_990.0,
                size: 2.0,
            }],
            asks: vec![OrderBookLevel {
                price: 60_040.0,
                size: 1.0,
            }],
        });
        let maker_fills = engine.match_resting_orders(&ob4, &risk, &mut portfolio);
        assert_eq!(maker_fills.len(), 1);
        assert!(maker_fills[0].1.is_maker);
        assert!((maker_fills[0].1.quantity - 0.8).abs() < 1e-9);
        assert!((maker_fills[0].1.price - 60_000.0).abs() < 1e-6);

        // 4. Stock Split adjustment on resting open order (NVDA 10-for-1 split)
        let mut nvda_lim =
            OrderRequest::simple("NVDA".into(), OrderSide::Buy, OrderType::Limit, 15.0);
        nvda_lim.limit_price = Some(900.0);
        nvda_lim.take_profit = Some(1_100.0);
        nvda_lim.stop_loss = Some(850.0);
        engine.submit_order(nvda_lim, 50_000, 950.0, None, false, &risk, &mut portfolio);
        engine.apply_corporate_action(&CorporateAction {
            symbol: "NVDA".into(),
            ts_ns: 60_000,
            kind: CorporateActionKind::Split { ratio: 10.0 },
        });
        let nvda_ord = engine
            .open_orders
            .iter()
            .find(|o| o.symbol == "NVDA")
            .unwrap();
        assert!((nvda_ord.quantity - 150.0).abs() < 1e-9);
        assert_eq!(nvda_ord.limit_price, Some(90.0));
        assert_eq!(nvda_ord.take_profit, Some(110.0));
        assert_eq!(nvda_ord.stop_loss, Some(85.0));
    }

    #[test]
    fn post_only_crossing_cancelled_on_l2_under_zero_and_nonzero_latency() {
        let book_event = MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_000,
            bids: vec![OrderBookLevel {
                price: 50_000.0,
                size: 2.0,
            }],
            asks: vec![OrderBookLevel {
                price: 50_010.0,
                size: 2.0,
            }],
        });

        for latency_us in [0_u64, 50_u64] {
            let mut exec = ExecutionConfig::default();
            exec.simulated_latency_us = latency_us;
            exec.queue_position_model = true;
            let mut engine = MatchingEngine::new(exec);
            let risk = RiskGate::new(RiskConfig::default(), 200_000.0);
            let mut portfolio = PortfolioAccountant::new(200_000.0);

            // Seed active L2 book
            engine.match_resting_orders(&book_event, &risk, &mut portfolio);

            // Pass a crossing Post-Only BUY limit (50_010 >= best_ask 50_010) even with stale/wider bid_ask
            let mut buy_po =
                OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.5);
            buy_po.limit_price = Some(50_010.0);
            buy_po.post_only = true;
            let (ord, fill) = engine.submit_order(
                buy_po,
                2_000,
                50_005.0,
                Some((49_990.0, 50_050.0)),
                false,
                &risk,
                &mut portfolio,
            );
            if latency_us == 0 {
                assert!(
                    fill.is_none(),
                    "0us Post-Only crossing L2 ask must never fill as Taker"
                );
                assert_eq!(ord.status, OrderStatus::Cancelled);
                assert!(
                    ord.reject_reason
                        .as_deref()
                        .unwrap_or("")
                        .contains("Post-Only"),
                    "Expected Post-Only cancel reason, got {:?}",
                    ord.reject_reason
                );
            } else {
                // On >0us latency, order arrives at the next book update and cancels on arrival
                let arrive = MarketEvent::OrderBook(OrderBookSnapshot {
                    symbol: "BTCUSDT".into(),
                    ts_ns: 60_000,
                    bids: vec![OrderBookLevel {
                        price: 50_000.0,
                        size: 2.0,
                    }],
                    asks: vec![OrderBookLevel {
                        price: 50_010.0,
                        size: 2.0,
                    }],
                });
                let fills = engine.match_resting_orders(&arrive, &risk, &mut portfolio);
                assert!(
                    fills.is_empty(),
                    ">0us Post-Only crossing L2 ask must cancel on arrival"
                );
                let stored = engine.all_orders.iter().find(|o| o.id == ord.id).unwrap();
                assert_eq!(stored.status, OrderStatus::Cancelled);
            }
        }
    }

    #[test]
    fn atomic_iron_condor_combo_fills_all_legs_or_zero_on_uncrossed_limit() {
        use quantlab_core::{ComboLeg, ComboOrderRequest, ComboStrategyKind};

        let mut cfg = ExecutionConfig::default();
        cfg.initial_cash = 50_000.0;
        cfg.fee_bps = 0.0;
        cfg.min_fee = 0.0;
        cfg.slippage_bps = 0.0;
        let mut engine = MatchingEngine::new(cfg.clone());
        let mut portfolio = PortfolioAccountant::new(cfg.initial_cash);
        let risk = RiskGate::new(RiskConfig::default(), cfg.initial_cash);

        // SPY = 500, 30-DTE 480/485 Put Spread & 515/520 Call Spread
        let lp = "SPY-20261218-480-P";
        let sp = "SPY-20261218-485-P";
        let sc = "SPY-20261218-515-C";
        let lc = "SPY-20261218-520-C";
        engine.set_option_quote(lp, 1.00, 1.10, 1.05);
        engine.set_option_quote(sp, 1.85, 1.95, 1.90);
        engine.set_option_quote(sc, 1.80, 1.90, 1.85);
        engine.set_option_quote(lc, 0.95, 1.05, 1.00);
        // Executable net price = +1.10 - 1.85 - 1.80 + 1.05 = -1.50 (receives $1.50 credit)

        let mut prices = HashMap::new();
        prices.insert("SPY".to_string(), 500.0);

        let build_ic = |limit: f64| ComboOrderRequest {
            combo_id: None,
            kind: ComboStrategyKind::IronCondor,
            underlying: "SPY".into(),
            quantity: 1.0,
            legs: vec![
                ComboLeg {
                    symbol: lp.into(),
                    side: OrderSide::Buy,
                    ratio: 1,
                    con_id: None,
                },
                ComboLeg {
                    symbol: sp.into(),
                    side: OrderSide::Sell,
                    ratio: 1,
                    con_id: None,
                },
                ComboLeg {
                    symbol: sc.into(),
                    side: OrderSide::Sell,
                    ratio: 1,
                    con_id: None,
                },
                ComboLeg {
                    symbol: lc.into(),
                    side: OrderSide::Buy,
                    ratio: 1,
                    con_id: None,
                },
            ],
            net_limit_price: Some(limit),
            venue: None,
            tag: "ic-test".into(),
        };

        // 1. Uncrossed net credit limit (demand $2.00 credit when market offers $1.50) -> ZERO fills!
        let (un_orders, un_fills, warn) =
            engine.submit_combo(&build_ic(-2.00), 1_000, &prices, &risk, &mut portfolio);
        assert!(un_fills.is_empty(), "Uncrossed combo must fill zero legs");
        assert_eq!(un_orders.len(), 4);
        assert!(un_orders.iter().all(|o| o.status == OrderStatus::Cancelled));
        assert!(warn.unwrap_or_default().contains("uncrossed"));
        assert!(portfolio.positions.is_empty());

        // 2. Crossed net credit limit (require >= $1.40 credit; market gives $1.50) -> ALL 4 legs fill atomically!
        let (ok_orders, ok_fills, err) =
            engine.submit_combo(&build_ic(-1.40), 2_000, &prices, &risk, &mut portfolio);
        assert!(err.is_none(), "Crossed combo should succeed: {err:?}");
        assert_eq!(ok_orders.len(), 4);
        assert_eq!(ok_fills.len(), 4);
        assert!(ok_orders.iter().all(|o| o.status == OrderStatus::Filled));
        // Net credit received = $1.50 * 100 multiplier = +$150.00 cash
        assert!(
            (portfolio.cash - 50_150.0).abs() < 1e-4,
            "expected cash 50150.0, got {}",
            portfolio.cash
        );
        assert_eq!(portfolio.positions.len(), 4);

        // 3. Automated underlying Delta hedge using PortfolioSnapshot.portfolio_greeks
        let snap = portfolio.snapshot(2_000);
        assert!(snap.stress_margin_req > 0.0 && snap.stress_margin_req <= 500.0);
        let hedge_shares = (-snap.portfolio_greeks.net_delta_dollars / 500.0).round();
        if hedge_shares.abs() >= 1.0 {
            let side = if hedge_shares > 0.0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let req =
                OrderRequest::simple("SPY".into(), side, OrderType::Market, hedge_shares.abs());
            let (_ord, fill) = engine.submit_order(
                req,
                3_000,
                500.0,
                Some((500.0, 500.0)),
                false,
                &risk,
                &mut portfolio,
            );
            assert!(fill.is_some());
        }
    }

    #[test]
    fn v340_china_ashare_hkex_microstructure_and_fees() {
        use chrono::TimeZone;
        use quantlab_core::{AccountType, AssetClass, SymbolProperties};
        let mut syms = SymbolPropertiesRegistry::new("CNY", Some(AssetClass::Equity));
        syms.upsert(SymbolProperties::preset_for("600519.SS"));
        syms.set_fx_rate_to_base("CNY", 1.0);
        syms.set_fx_rate_to_base("HKD", 1.0);

        let cfg = ExecutionConfig {
            base_currency: "CNY".into(),
            fee_model: quantlab_core::FeeModel::ChinaAShare,
            fee_bps: 2.5,
            min_fee: 5.0,
            slippage_bps: 0.0,
            spread_bps: 0.0,
            china_ashare_stamp_duty_bps: 5.0,
            ..ExecutionConfig::default()
        };
        let mut engine = MatchingEngine::with_symbols(cfg, syms.clone());
        engine.exchange_calendar = quantlab_core::ExchangeCalendar::SseSzse;
        let mut pf = PortfolioAccountant::with_config(1_000_000.0, AccountType::Cash, syms.clone())
            .with_equity_rules(
                quantlab_core::ExchangeCalendar::SseSzse,
                false,
                true,
                false,
                false,
            );
        let risk = RiskGate::new(RiskConfig::default(), 1_000_000.0);

        // Day 1 morning session (10:00 CST = 02:00 UTC)
        let d1_am = chrono::Utc
            .with_ymd_and_hms(2026, 7, 6, 2, 0, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let d1_lunch = chrono::Utc
            .with_ymd_and_hms(2026, 7, 6, 4, 0, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let d2_am = chrono::Utc
            .with_ymd_and_hms(2026, 7, 7, 2, 0, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();

        // Seed Day 1 bar so Day 2 gets prior_rth_close = 100.0 (±10% band = [90.00, 110.00])
        engine.match_resting_orders(
            &MarketEvent::Bar(Bar {
                symbol: "600519.SS".into(),
                ts_ns: d1_am,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
                volume: 10_000.0,
            }),
            &risk,
            &mut pf,
        );

        // 1. Odd-lot BUY (150 shares) rejected by 100-share board lot rule.
        let (odd_buy, _) = engine.submit_order(
            OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Market, 150.0),
            d1_am,
            100.0,
            Some((100.0, 100.0)),
            false,
            &risk,
            &mut pf,
        );
        assert_eq!(odd_buy.status, OrderStatus::RiskRejected);
        assert!(odd_buy
            .reject_reason
            .unwrap_or_default()
            .contains("[BOARD_LOT]"));

        // 2. Valid 200-share BUY executes on Day 1 with 5.0 CNY min comm + 0.1 bps transfer fee (no buy stamp duty).
        let (ok_buy, buy_fill) = engine.submit_order(
            OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Market, 200.0),
            d1_am,
            100.0,
            Some((100.0, 100.0)),
            false,
            &risk,
            &mut pf,
        );
        assert_eq!(ok_buy.status, OrderStatus::Filled);
        let bf = buy_fill.unwrap();
        // Notional = 20,000 CNY; comm = max(5.0, 5.0) = 5.0, transfer = 0.20, stamp = 0.0 => 5.20
        assert!(
            (bf.fee - 5.20).abs() < 1e-6,
            "unexpected A-share buy fee: {}",
            bf.fee
        );

        // 3. Same-day SELL blocked by China A-Share T+1 lock!
        let (t1_rej, _) = engine.submit_order(
            OrderRequest::simple(
                "600519.SS".into(),
                OrderSide::Sell,
                OrderType::Market,
                100.0,
            ),
            d1_am + 60_000_000_000,
            100.0,
            Some((100.0, 100.0)),
            false,
            &risk,
            &mut pf,
        );
        assert_eq!(t1_rej.status, OrderStatus::RiskRejected);
        assert!(t1_rej
            .reject_reason
            .unwrap_or_default()
            .contains("[A_SHARE_T1]"));

        // 4. Resting limit order placed during lunch break must NOT fill until afternoon session.
        let mut lim_buy =
            OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Limit, 100.0);
        lim_buy.limit_price = Some(99.5);
        let (_, lf) = engine.submit_order(lim_buy, d1_lunch, 99.0, None, false, &risk, &mut pf);
        assert!(lf.is_none());
        let lunch_fills = engine.match_resting_orders(
            &MarketEvent::Bar(Bar {
                symbol: "600519.SS".into(),
                ts_ns: d1_lunch + 60_000_000_000,
                open: 99.0,
                high: 99.5,
                low: 98.5,
                close: 99.0,
                volume: 1_000.0,
            }),
            &risk,
            &mut pf,
        );
        assert!(
            lunch_fills.is_empty(),
            "No fills permitted during SSE/SZSE lunch break"
        );

        // 5. Roll to Day 2: prior_rth_close = 100.0 -> limit buy at 115.0 rejected by ±10% cage!
        pf.settle_due_cash(d2_am);
        engine.match_resting_orders(
            &MarketEvent::Bar(Bar {
                symbol: "600519.SS".into(),
                ts_ns: d2_am,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
                volume: 5_000.0,
            }),
            &risk,
            &mut pf,
        );
        let mut cage_req =
            OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Limit, 100.0);
        cage_req.limit_price = Some(115.0);
        let (cage_rej, _) =
            engine.submit_order(cage_req, d2_am, 100.0, None, false, &risk, &mut pf);
        assert_eq!(cage_rej.status, OrderStatus::RiskRejected);
        assert!(cage_rej
            .reject_reason
            .unwrap_or_default()
            .contains("[PRICE_LIMIT_CAGE]"));

        // 6. Day 2 SELL succeeds with sell-only 5 bps stamp duty (10.0 CNY on 20,000 CNY).
        let (ok_sell, sell_fill) = engine.submit_order(
            OrderRequest::simple(
                "600519.SS".into(),
                OrderSide::Sell,
                OrderType::Market,
                200.0,
            ),
            d2_am,
            100.0,
            Some((100.0, 100.0)),
            false,
            &risk,
            &mut pf,
        );
        assert_eq!(ok_sell.status, OrderStatus::Filled);
        let sf = sell_fill.unwrap();
        // 5.0 comm + 0.20 transfer + 10.0 stamp = 15.20
        assert!(
            (sf.fee - 15.20).abs() < 1e-6,
            "unexpected A-share sell fee: {}",
            sf.fee
        );

        // 7. HKEX Equity fee model: bilateral stamp duty 0.1% rounded UP to nearest 1 HKD + 0.0085% levies.
        let mut hk_syms = SymbolPropertiesRegistry::new("HKD", Some(AssetClass::Equity));
        hk_syms.upsert(SymbolProperties::preset_for("0700.HK"));
        hk_syms.set_fx_rate_to_base("HKD", 1.0);
        let hk_cfg = ExecutionConfig {
            base_currency: "HKD".into(),
            fee_model: quantlab_core::FeeModel::HkexEquity,
            fee_bps: 0.0,
            min_fee: 0.0,
            slippage_bps: 0.0,
            spread_bps: 0.0,
            ..ExecutionConfig::default()
        };
        let hk_engine = MatchingEngine::with_symbols(hk_cfg, hk_syms);
        // Notional = 30,500 HKD => stamp ceil(30.5) = 31.0 HKD, levies = 30500 * 0.000085 = 2.5925
        let hk_fee = hk_engine.compute_fill_fee("0700.HK", OrderSide::Buy, 100.0, 30_500.0, false);
        assert!((hk_fee - (31.0 + 30_500.0 * 0.000_085)).abs() < 1e-6);
    }

    #[test]
    fn v340_hkex_dynamic_tick_size_applies_to_l2_orderbook() {
        use quantlab_core::{AccountType, AssetClass, ExchangeCalendar, SymbolProperties};
        let mut hk_syms = SymbolPropertiesRegistry::new("HKD", Some(AssetClass::Equity));
        hk_syms.upsert(SymbolProperties::preset_for("0700.HK"));
        hk_syms.set_fx_rate_to_base("HKD", 1.0);
        let hk_cfg = ExecutionConfig {
            base_currency: "HKD".into(),
            exchange_calendar: Some(ExchangeCalendar::Hkex),
            queue_position_model: true,
            fee_bps: 0.0,
            min_fee: 0.0,
            slippage_bps: 0.0,
            spread_bps: 0.0,
            ..ExecutionConfig::default()
        };
        let mut engine = MatchingEngine::with_symbols(hk_cfg, hk_syms);
        let mut pf =
            PortfolioAccountant::with_config(500_000.0, AccountType::Cash, engine.symbols.clone());
        let risk = RiskGate::new(RiskConfig::default(), 500_000.0);

        // At HKD 15.00, HKEX Part A tick size is 0.02 (NOT default 0.01!).
        let t0 = 1_735_781_400_000_000_000_i64; // 01:30 UTC = 09:30 HKT
        let ob_init = OrderBookSnapshot {
            symbol: "0700.HK".into(),
            ts_ns: t0,
            bids: vec![OrderBookLevel {
                price: 14.98,
                size: 100.0,
            }],
            asks: vec![OrderBookLevel {
                price: 15.00,
                size: 100.0,
            }],
        };
        let _ = engine.match_resting_orders(&MarketEvent::OrderBook(ob_init), &risk, &mut pf);

        let mut req =
            OrderRequest::simple("0700.HK".into(), OrderSide::Buy, OrderType::Limit, 100.0);
        req.limit_price = Some(14.98);
        let (ord, fill) =
            engine.submit_order(req, t0 + 1_000_000, 15.00, None, false, &risk, &mut pf);
        assert!(fill.is_none());
        assert_eq!(ord.status, OrderStatus::Accepted);
        let open = engine.open_orders.iter().find(|o| o.id == ord.id).unwrap();
        assert!((open.queue_ahead_qty - (-1.0)).abs() < 1e-6);

        // First post-submit L2 snapshot initializes queue_ahead_qty from the 14.98 bid level.
        let ob_cap = OrderBookSnapshot {
            symbol: "0700.HK".into(),
            ts_ns: t0 + 1_500_000,
            bids: vec![OrderBookLevel {
                price: 14.98,
                size: 100.0,
            }],
            asks: vec![OrderBookLevel {
                price: 15.00,
                size: 100.0,
            }],
        };
        let cap_fills =
            engine.match_resting_orders(&MarketEvent::OrderBook(ob_cap), &risk, &mut pf);
        assert!(cap_fills.is_empty());
        let open_cap = engine.open_orders.iter().find(|o| o.id == ord.id).unwrap();
        assert!((open_cap.queue_ahead_qty - 100.0).abs() < 1e-6);

        // Moving ask to 14.98 crosses the resting buy at 14.98 on the HKEX 0.02 dynamic tick grid.
        let ob_down_half = OrderBookSnapshot {
            symbol: "0700.HK".into(),
            ts_ns: t0 + 2_000_000,
            bids: vec![OrderBookLevel {
                price: 14.96,
                size: 100.0,
            }],
            asks: vec![OrderBookLevel {
                price: 14.98,
                size: 50.0,
            }],
        };
        let fills =
            engine.match_resting_orders(&MarketEvent::OrderBook(ob_down_half), &risk, &mut pf);
        assert!(
            !fills.is_empty(),
            "HKEX ask hitting 14.98 must fill resting buy"
        );
        assert!((fills[0].1.price - 14.98).abs() < 1e-6);

        // Confirm effective_tick_size scales from 0.02 at 15.00 to 0.05 at 55.00 and 0.20 at 350.00.
        let props = engine.symbols.resolve("0700.HK");
        assert!((props.effective_tick_size(15.00) - 0.02).abs() < 1e-9);
        assert!((props.effective_tick_size(55.00) - 0.05).abs() < 1e-9);
        assert!((props.effective_tick_size(350.00) - 0.20).abs() < 1e-9);
    }
}
