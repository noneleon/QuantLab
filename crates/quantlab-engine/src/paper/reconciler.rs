use parking_lot::RwLock;
use quantlab_core::{
    now_ns, Fill, LogEntry, Order, OrderSide, OrderStatus, OrderType, Tick, TimeInForce,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crate::alerting::{AlertDispatcher, AlertEvent, AlertSeverity};
use crate::ibkr::ExecutionVenue;
use crate::portfolio::PortfolioAccountant;
use crate::reconcile::MAX_ARCHIVED_TICKS;
use crate::risk::RiskGate;

pub const SESSION_CLOCK_SKEW_NS: i64 = 5_000_000_000;
pub const MAX_LIVE_EVENT_CHAIN_DEPTH: usize = 4;

pub type FallbackFillKey = (String, OrderSide, i64, i64);

pub fn push_archived_tick(archived_ticks: &Arc<RwLock<Vec<Tick>>>, tick: &Tick) {
    let mut buf = archived_ticks.write();
    if buf.len() >= MAX_ARCHIVED_TICKS {
        let drain_n = buf.len() - MAX_ARCHIVED_TICKS + 1;
        buf.drain(0..drain_n);
    }
    buf.push(tick.clone());
}

pub fn push_broker_order_ring(
    ord: Order,
    open_orders: &mut BTreeMap<String, Order>,
    recent_orders: &mut Vec<Order>,
) {
    if ord.status.is_open() {
        open_orders.insert(ord.id.clone(), ord.clone());
    } else {
        open_orders.remove(&ord.id);
    }
    recent_orders.push(ord);
    if recent_orders.len() > 200 {
        recent_orders.remove(0);
    }
}

pub fn make_fallback_fill_key(fill: &Fill) -> FallbackFillKey {
    (
        fill.order_id.clone(),
        fill.side,
        (fill.quantity * 1e8).round() as i64,
        (fill.price * 1e6).round() as i64,
    )
}

pub fn is_new_broker_fill(
    fill: &Fill,
    seen_fill_ids: &mut HashSet<String>,
    seen_fallback_keys: &mut HashSet<FallbackFillKey>,
    seen_all_fill_keys: &mut HashSet<FallbackFillKey>,
) -> bool {
    if !seen_fill_ids.insert(fill.fill_id.clone()) {
        return false;
    }
    let key = make_fallback_fill_key(fill);
    if fill.fill_id.starts_with("alp-e-fb-") {
        if seen_all_fill_keys.contains(&key) || !seen_fallback_keys.insert(key.clone()) {
            return false;
        }
        seen_all_fill_keys.insert(key);
        true
    } else {
        // If a prior WS fill arrived without execution_id, suppress the matching REST fill once.
        let matched_fallback = seen_fallback_keys.remove(&key);
        seen_all_fill_keys.insert(key);
        !matched_fallback
    }
}

pub fn synthesize_or_update_order_from_fill(
    fill: &Fill,
    open_orders: &mut BTreeMap<String, Order>,
    recent_orders: &mut Vec<Order>,
) -> Order {
    let existing = open_orders.get(&fill.order_id).cloned().or_else(|| {
        recent_orders
            .iter()
            .rev()
            .find(|o| o.id == fill.order_id)
            .cloned()
    });
    let ord = if let Some(mut o) = existing {
        let already_fully_filled =
            o.status == OrderStatus::Filled && o.filled_qty + 1e-12 >= o.quantity;
        if !already_fully_filled {
            let prev_qty = o.filled_qty.max(0.0);
            let new_qty = prev_qty + fill.quantity.max(0.0);
            if new_qty > 0.0 {
                let prev_px = if o.avg_fill_price > 0.0 {
                    o.avg_fill_price
                } else {
                    fill.price
                };
                o.avg_fill_price = (prev_px * prev_qty + fill.price * fill.quantity) / new_qty;
            }
            o.filled_qty = new_qty;
            o.fee += fill.fee;
            o.status = if new_qty + 1e-12 >= o.quantity {
                OrderStatus::Filled
            } else {
                OrderStatus::PartiallyFilled
            };
        } else if o.avg_fill_price <= 0.0 {
            o.avg_fill_price = fill.price;
        }
        o.updated_ts_ns = fill.ts_ns.max(o.updated_ts_ns);
        o
    } else {
        Order {
            id: fill.order_id.clone(),
            client_order_id: fill.order_id.clone(),
            symbol: fill.symbol.clone(),
            side: fill.side,
            order_type: OrderType::Market,
            quantity: fill.quantity,
            filled_qty: fill.quantity,
            avg_fill_price: fill.price,
            limit_price: None,
            stop_price: None,
            trailing_amount: None,
            trailing_pct: None,
            take_profit: None,
            stop_loss: None,
            oco_group: None,
            time_in_force: TimeInForce::Gtc,
            post_only: false,
            queue_ahead_qty: 0.0,
            effective_ts_ns: fill.ts_ns,
            pending_cancel_ts_ns: None,
            parent_algo_id: None,
            extended_hours: false,
            status: OrderStatus::Filled,
            fee: fill.fee,
            slippage: fill.slippage,
            created_ts_ns: fill.ts_ns,
            updated_ts_ns: fill.ts_ns,
            reject_reason: None,
            tag: String::new(),
        }
    };
    push_broker_order_ring(ord.clone(), open_orders, recent_orders);
    ord
}

pub fn emit_throttle_alert(alerts: Option<&AlertDispatcher>, session_id: &str, reason: &str) {
    if let Some(disp) = alerts {
        let low = reason.to_ascii_lowercase();
        if low.contains("throttle") || low.contains("rate") || low.contains("cancel-to-fill") {
            disp.emit(AlertEvent::new(
                format!("throttle:{session_id}"),
                "order_rate_throttle",
                AlertSeverity::Warn,
                "Order Rate Throttled",
                reason.to_string(),
                Some(session_id.to_string()),
            ));
        }
    }
}

pub fn check_fill_slippage_guard(
    risk: &RiskGate,
    fill: &Fill,
    arrival_px: f64,
    session_id: &str,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    if let Some(msg) = risk.record_arrival_slippage(fill, arrival_px) {
        logs.push(LogEntry {
            ts_ns: fill.ts_ns.max(now_ns()),
            level: "WARN".into(),
            message: msg.clone(),
        });
        if let Some(disp) = alerts {
            disp.emit(AlertEvent::new(
                format!("slippage:{session_id}"),
                "slippage_anomaly",
                AlertSeverity::Warn,
                "Arrival Slippage Anomaly",
                msg,
                Some(session_id.to_string()),
            ));
        }
    }
}

pub fn trim_logs(logs: &mut Vec<LogEntry>) {
    if logs.len() > 250 {
        let drain_n = logs.len() - 250;
        logs.drain(0..drain_n);
    }
}

const EIGHT_HOURS_NS: i64 = 8 * 3_600 * 1_000_000_000;

pub fn funding_bucket_8h(ts_ns: i64) -> i64 {
    ts_ns.div_euclid(EIGHT_HOURS_NS)
}

pub fn is_perp_venue_or_symbol(venue: ExecutionVenue, symbol: &str) -> bool {
    let (base, alias_opt) = quantlab_core::parse_qualified_symbol(symbol);
    let alias_is_perp = alias_opt
        .as_deref()
        .is_some_and(|a| a.contains("futures") || a.contains("perp") || a.contains("swap"));
    let alias_is_spot = alias_opt
        .as_deref()
        .is_some_and(|a| a.contains("spot") && !alias_is_perp);
    if alias_is_spot {
        return false;
    }
    alias_is_perp
        || matches!(
            venue,
            ExecutionVenue::BinanceFuturesTestnet
                | ExecutionVenue::BinanceFuturesLive
                | ExecutionVenue::BybitTestnet
                | ExecutionVenue::BybitLive
                | ExecutionVenue::OkxDemo
                | ExecutionVenue::OkxLive
        )
        || base.ends_with("-PERPETUAL")
        || base.ends_with("-SWAP")
        || base.ends_with("-PERP")
        || base.ends_with("PERP")
}

#[derive(Debug, Default)]
pub struct LiveFundingTracker {
    latest_rates_bps: HashMap<String, f64>,
    last_bucket: HashMap<String, i64>,
    last_next_funding_ts: HashMap<String, i64>,
}

impl LiveFundingTracker {
    /// Records the latest funding rate / `nextFundingTime` for `symbol` and settles funding
    /// when crossing an 8h UTC boundary (`00:00`, `08:00`, `16:00 UTC`) or venue-scheduled
    /// `nextFundingTime`. Returns a `[FUNDING]` log string when settled.
    #[allow(clippy::too_many_arguments)]
    pub fn on_market_packet(
        &mut self,
        symbol: &str,
        ts_ns: i64,
        mark_price: f64,
        funding_rate_bps: Option<f64>,
        next_funding_ts_ns: Option<i64>,
        venue: ExecutionVenue,
        portfolio: &mut PortfolioAccountant,
        apply_cash: bool,
    ) -> Option<String> {
        let sym = symbol.trim().to_uppercase();
        if !is_perp_venue_or_symbol(venue, &sym)
            && !self.latest_rates_bps.contains_key(&sym)
            && funding_rate_bps.is_none()
        {
            return None;
        }
        if let Some(rate) = funding_rate_bps {
            if rate.is_finite() {
                self.latest_rates_bps.insert(sym.clone(), rate);
            }
        }
        let cur_bucket = funding_bucket_8h(ts_ns);
        let first_seen = !self.last_bucket.contains_key(&sym);
        if first_seen {
            self.last_bucket.insert(sym.clone(), cur_bucket);
            if let Some(nt) = next_funding_ts_ns {
                self.last_next_funding_ts.insert(sym, nt);
            }
            return None;
        }

        let prev_bucket = self.last_bucket.get(&sym).copied().unwrap_or(cur_bucket);
        let prev_next_ts = self.last_next_funding_ts.get(&sym).copied();
        let crossed_8h = cur_bucket > prev_bucket;
        let crossed_venue_ts = prev_next_ts.is_some_and(|nt| ts_ns >= nt);

        if crossed_8h {
            self.last_bucket.insert(sym.clone(), cur_bucket);
        }
        if let Some(nt) = next_funding_ts_ns {
            if nt > ts_ns {
                self.last_next_funding_ts.insert(sym.clone(), nt);
            }
        } else if crossed_venue_ts {
            self.last_next_funding_ts.remove(&sym);
        }

        if crossed_8h || crossed_venue_ts {
            let rate_bps = self.latest_rates_bps.get(&sym).copied()?;
            return portfolio.settle_live_funding(&sym, rate_bps, mark_price, apply_cash);
        }
        None
    }

    pub fn crossed_rate_bps(
        &mut self,
        symbol: &str,
        ts_ns: i64,
        funding_rate_bps: Option<f64>,
        next_funding_ts_ns: Option<i64>,
        venue: ExecutionVenue,
    ) -> Option<f64> {
        let sym = symbol.trim().to_uppercase();
        if !is_perp_venue_or_symbol(venue, &sym)
            && !self.latest_rates_bps.contains_key(&sym)
            && funding_rate_bps.is_none()
        {
            return None;
        }
        if let Some(rate) = funding_rate_bps {
            if rate.is_finite() {
                self.latest_rates_bps.insert(sym.clone(), rate);
            }
        }
        let cur_bucket = funding_bucket_8h(ts_ns);
        let first_seen = !self.last_bucket.contains_key(&sym);
        if first_seen {
            self.last_bucket.insert(sym.clone(), cur_bucket);
            if let Some(nt) = next_funding_ts_ns {
                self.last_next_funding_ts.insert(sym, nt);
            }
            return None;
        }
        let prev_bucket = self.last_bucket.get(&sym).copied().unwrap_or(cur_bucket);
        let prev_next_ts = self.last_next_funding_ts.get(&sym).copied();
        let crossed_8h = cur_bucket > prev_bucket;
        let crossed_venue_ts = prev_next_ts.is_some_and(|nt| ts_ns >= nt);
        if crossed_8h {
            self.last_bucket.insert(sym.clone(), cur_bucket);
        }
        if let Some(nt) = next_funding_ts_ns {
            if nt > ts_ns {
                self.last_next_funding_ts.insert(sym.clone(), nt);
            }
        } else if crossed_venue_ts {
            self.last_next_funding_ts.remove(&sym);
        }
        if crossed_8h || crossed_venue_ts {
            self.latest_rates_bps.get(&sym).copied()
        } else {
            None
        }
    }
}
