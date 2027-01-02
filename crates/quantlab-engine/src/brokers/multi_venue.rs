use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use quantlab_core::{
    parse_qualified_symbol, ComboOrderRequest, Order, OrderBookSnapshot, OrderRequest, Tick,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerEvent, BrokerReconciliation,
};
use crate::ibkr::{ExecutionVenue, IbkrConfig};

/// Additional execution venue binding for Spot+Perp or Cross-Exchange multi-venue sessions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueBinding {
    pub alias: String,
    pub venue: ExecutionVenue,
    #[serde(default)]
    pub credential_profile: Option<String>,
    #[serde(default)]
    pub arm_live_trading: bool,
    #[serde(default)]
    pub ibkr: IbkrConfig,
    #[serde(default)]
    pub broker_endpoint_override: Option<String>,
    #[serde(default)]
    pub ws_endpoint_override: Option<String>,
}

/// Fee- & L2-depth-aware planned child slice emitted by `SmartOrderRouter`.
#[derive(Debug, Clone, PartialEq)]
pub struct SmartRouteSlice {
    pub alias: String,
    pub quantity: f64,
    pub limit_price: Option<f64>,
    pub effective_price: f64,
    pub post_only: bool,
}

/// Per-venue liquidity & fee descriptor fed into `plan_smart_order_slices` and `plan_smart_passive_maker_slices`.
pub struct SmartVenueCandidate<'a> {
    pub alias: String,
    pub taker_fee_bps: f64,
    pub maker_fee_bps: f64,
    pub lot_size: f64,
    pub min_qty: f64,
    pub orderbook: Option<&'a OrderBookSnapshot>,
    pub tick: Option<&'a Tick>,
}

/// Computes passive post-only maker slices ranking venues by net maker rebate/fee and shallowest L1 queue depth.
pub fn plan_smart_passive_maker_slices(
    side: quantlab_core::OrderSide,
    total_qty: f64,
    limit_price: Option<f64>,
    venue_books: &[SmartVenueCandidate<'_>],
) -> Vec<SmartRouteSlice> {
    if total_qty <= 1e-12 || venue_books.is_empty() {
        return Vec::new();
    }
    struct MakerCand<'a> {
        alias: &'a str,
        post_px: f64,
        eff_px: f64,
        score_px: f64,
        queue_sz: f64,
        lot_size: f64,
        min_qty: f64,
    }
    let mut cands: Vec<MakerCand<'_>> = Vec::with_capacity(venue_books.len());
    for cand in venue_books {
        let (touch_px, opp_px, queue_sz) = if let Some(ob) = cand.orderbook {
            match side {
                quantlab_core::OrderSide::Buy => (
                    ob.bids.first().map(|l| l.price).unwrap_or(0.0),
                    ob.asks.first().map(|l| l.price).unwrap_or(0.0),
                    ob.bids.first().map(|l| l.size).unwrap_or(1.0),
                ),
                quantlab_core::OrderSide::Sell => (
                    ob.asks.first().map(|l| l.price).unwrap_or(0.0),
                    ob.bids.first().map(|l| l.price).unwrap_or(0.0),
                    ob.asks.first().map(|l| l.size).unwrap_or(1.0),
                ),
            }
        } else if let Some(t) = cand.tick {
            match side {
                quantlab_core::OrderSide::Buy => (
                    if t.bid > 0.0 { t.bid } else { t.price },
                    if t.ask > 0.0 { t.ask } else { 0.0 },
                    t.bid_size.max(0.1),
                ),
                quantlab_core::OrderSide::Sell => (
                    if t.ask > 0.0 { t.ask } else { t.price },
                    if t.bid > 0.0 { t.bid } else { 0.0 },
                    t.ask_size.max(0.1),
                ),
            }
        } else {
            continue;
        };
        if touch_px <= 0.0 || !touch_px.is_finite() {
            continue;
        }
        let mut post_px = match (limit_price.filter(|p| *p > 0.0), side) {
            (Some(lp), quantlab_core::OrderSide::Buy) => touch_px.min(lp),
            (Some(lp), quantlab_core::OrderSide::Sell) => touch_px.max(lp),
            (None, _) => touch_px,
        };
        // Guarantee non-crossing passive price relative to opposite touch.
        if opp_px > 0.0 {
            match side {
                quantlab_core::OrderSide::Buy if post_px >= opp_px => {
                    post_px = opp_px * (1.0 - 1e-5);
                }
                quantlab_core::OrderSide::Sell if post_px <= opp_px => {
                    post_px = opp_px * (1.0 + 1e-5);
                }
                _ => {}
            }
        }
        let fee_mult = match side {
            quantlab_core::OrderSide::Buy => 1.0 + cand.maker_fee_bps * 1e-4,
            quantlab_core::OrderSide::Sell => 1.0 - cand.maker_fee_bps * 1e-4,
        };
        let eff_px = post_px * fee_mult;
        // Tie-break / penalize deeper L1 queues (~0.20 bps per order-multiple of resting L1 depth ahead).
        let q_ratio = (queue_sz.max(0.0) / total_qty.max(1e-6)).min(15.0);
        let queue_penalty = post_px * (q_ratio * 0.20 * 1e-4);
        let score_px = match side {
            quantlab_core::OrderSide::Buy => eff_px + queue_penalty,
            quantlab_core::OrderSide::Sell => eff_px - queue_penalty,
        };
        cands.push(MakerCand {
            alias: cand.alias.as_str(),
            post_px,
            eff_px,
            score_px,
            queue_sz: queue_sz.max(1e-6),
            lot_size: cand.lot_size,
            min_qty: cand.min_qty,
        });
    }
    if cands.is_empty() {
        return Vec::new();
    }
    cands.sort_by(|a, b| match side {
        quantlab_core::OrderSide::Buy => a
            .score_px
            .partial_cmp(&b.score_px)
            .unwrap_or(std::cmp::Ordering::Equal),
        quantlab_core::OrderSide::Sell => b
            .score_px
            .partial_cmp(&a.score_px)
            .unwrap_or(std::cmp::Ordering::Equal),
    });

    // Allocate to the best maker-rebate + shallowest-queue venue(s).
    // When multiple venues are within 0.35 bps of the leader's net score, split inversely to L1 queue depth.
    let best_score = cands[0].score_px;
    let close_band = cands[0].post_px * (0.35 * 1e-4);
    let active_group: Vec<&MakerCand<'_>> = cands
        .iter()
        .filter(|c| (c.score_px - best_score).abs() <= close_band)
        .collect();
    let inv_q_sum: f64 = active_group
        .iter()
        .map(|c| 1.0 / (1.0 + c.queue_sz))
        .sum::<f64>()
        .max(1e-12);

    let mut out = Vec::new();
    let mut remaining = total_qty;
    for (idx, c) in active_group.iter().enumerate() {
        if remaining <= 1e-12 {
            break;
        }
        let raw_alloc = if idx + 1 == active_group.len() {
            remaining
        } else {
            let w = (1.0 / (1.0 + c.queue_sz)) / inv_q_sum;
            (total_qty * w).min(remaining)
        };
        let mut q = if c.lot_size > 0.0 {
            (raw_alloc / c.lot_size).floor() * c.lot_size
        } else {
            raw_alloc
        };
        if q <= 1e-12 || (c.min_qty > 0.0 && q + 1e-12 < c.min_qty) {
            if idx + 1 == active_group.len() && remaining >= c.min_qty {
                q = if c.lot_size > 0.0 {
                    (remaining / c.lot_size).floor() * c.lot_size
                } else {
                    remaining
                };
            } else {
                continue;
            }
        }
        if q <= 1e-12 {
            continue;
        }
        remaining = (remaining - q).max(0.0);
        out.push(SmartRouteSlice {
            alias: c.alias.to_string(),
            quantity: q,
            limit_price: Some(c.post_px),
            effective_price: c.eff_px,
            post_only: true,
        });
    }
    if out.is_empty() {
        let leader = &cands[0];
        let q = if leader.lot_size > 0.0 {
            (total_qty / leader.lot_size).floor() * leader.lot_size
        } else {
            total_qty
        };
        if q > 1e-12 && (leader.min_qty <= 0.0 || q + 1e-12 >= leader.min_qty) {
            out.push(SmartRouteSlice {
                alias: leader.alias.to_string(),
                quantity: q,
                limit_price: Some(leader.post_px),
                effective_price: leader.eff_px,
                post_only: true,
            });
        }
    }
    out
}

/// Computes fee-adjusted L2 depth sweep slices across venues.
pub fn plan_smart_order_slices(
    side: quantlab_core::OrderSide,
    order_type: quantlab_core::OrderType,
    total_qty: f64,
    limit_price: Option<f64>,
    venue_books: &[SmartVenueCandidate<'_>],
) -> Vec<SmartRouteSlice> {
    if total_qty <= 1e-12 || venue_books.is_empty() {
        return Vec::new();
    }
    struct Level<'a> {
        alias: &'a str,
        raw_px: f64,
        eff_px: f64,
        avail_qty: f64,
        lot_size: f64,
        min_qty: f64,
    }
    let mut levels: Vec<Level<'_>> = Vec::new();
    for cand in venue_books {
        let alias = &cand.alias;
        let fee_bps = cand.taker_fee_bps;
        let lot_sz = cand.lot_size;
        let min_q = cand.min_qty;
        let ob_opt = cand.orderbook;
        let tick_opt = cand.tick;
        let fee_mult = match side {
            quantlab_core::OrderSide::Buy => 1.0 + fee_bps * 1e-4,
            quantlab_core::OrderSide::Sell => 1.0 - fee_bps * 1e-4,
        };
        if let Some(ob) = ob_opt {
            let book_side = match side {
                quantlab_core::OrderSide::Buy => &ob.asks,
                quantlab_core::OrderSide::Sell => &ob.bids,
            };
            for lvl in book_side {
                if lvl.price <= 0.0 || lvl.size <= 0.0 {
                    continue;
                }
                if matches!(order_type, quantlab_core::OrderType::Limit) {
                    if let Some(lp) = limit_price {
                        if (side == quantlab_core::OrderSide::Buy && lvl.price > lp + 1e-12)
                            || (side == quantlab_core::OrderSide::Sell && lvl.price < lp - 1e-12)
                        {
                            continue;
                        }
                    }
                }
                levels.push(Level {
                    alias: alias.as_str(),
                    raw_px: lvl.price,
                    eff_px: lvl.price * fee_mult,
                    avail_qty: lvl.size,
                    lot_size: lot_sz,
                    min_qty: min_q,
                });
            }
        } else if let Some(tick) = tick_opt {
            let (px, sz) = match side {
                quantlab_core::OrderSide::Buy => (
                    if tick.ask > 0.0 { tick.ask } else { tick.price },
                    if tick.ask_size > 0.0 {
                        tick.ask_size
                    } else {
                        total_qty
                    },
                ),
                quantlab_core::OrderSide::Sell => (
                    if tick.bid > 0.0 { tick.bid } else { tick.price },
                    if tick.bid_size > 0.0 {
                        tick.bid_size
                    } else {
                        total_qty
                    },
                ),
            };
            if px > 0.0 && sz > 0.0 {
                if matches!(order_type, quantlab_core::OrderType::Limit) {
                    if let Some(lp) = limit_price {
                        if (side == quantlab_core::OrderSide::Buy && px > lp + 1e-12)
                            || (side == quantlab_core::OrderSide::Sell && px < lp - 1e-12)
                        {
                            continue;
                        }
                    }
                }
                levels.push(Level {
                    alias: alias.as_str(),
                    raw_px: px,
                    eff_px: px * fee_mult,
                    avail_qty: sz,
                    lot_size: lot_sz,
                    min_qty: min_q,
                });
            }
        }
    }
    levels.sort_by(|a, b| match side {
        quantlab_core::OrderSide::Buy => a
            .eff_px
            .partial_cmp(&b.eff_px)
            .unwrap_or(std::cmp::Ordering::Equal),
        quantlab_core::OrderSide::Sell => b
            .eff_px
            .partial_cmp(&a.eff_px)
            .unwrap_or(std::cmp::Ordering::Equal),
    });

    let mut remaining = total_qty;
    let mut agg: BTreeMap<String, (f64, f64, f64, f64, f64)> = BTreeMap::new();
    for lvl in levels {
        if remaining <= 1e-12 {
            break;
        }
        let mut take = remaining.min(lvl.avail_qty);
        if lvl.lot_size > 0.0 {
            take = (take / lvl.lot_size).floor() * lvl.lot_size;
        }
        if take <= 1e-12 || (lvl.min_qty > 0.0 && take + 1e-12 < lvl.min_qty) {
            continue;
        }
        let entry = agg.entry(lvl.alias.to_string()).or_insert((
            0.0,
            0.0,
            lvl.raw_px,
            lvl.lot_size,
            lvl.min_qty,
        ));
        entry.0 += take;
        entry.1 += take * lvl.eff_px;
        entry.2 = match side {
            quantlab_core::OrderSide::Buy => entry.2.max(lvl.raw_px),
            quantlab_core::OrderSide::Sell => entry.2.min(lvl.raw_px),
        };
        remaining -= take;
    }

    agg.into_iter()
        .filter_map(|(alias, (qty, eff_notional, worst_px, lot_sz, min_q))| {
            let final_qty = if lot_sz > 0.0 {
                (qty / lot_sz).floor() * lot_sz
            } else {
                qty
            };
            if final_qty <= 1e-12 || (min_q > 0.0 && final_qty + 1e-12 < min_q) {
                return None;
            }
            Some(SmartRouteSlice {
                alias,
                quantity: final_qty,
                limit_price: matches!(order_type, quantlab_core::OrderType::Limit)
                    .then_some(limit_price.unwrap_or(worst_px)),
                effective_price: eff_notional / qty.max(1e-12),
                post_only: false,
            })
        })
        .collect()
}

#[derive(Debug, Clone)]
struct PassiveSmartOrderState {
    order_id: String,
    alias: String,
    base_symbol: String,
    side: quantlab_core::OrderSide,
    remaining_qty: f64,
    posted_price: f64,
    parent_limit: Option<f64>,
    last_update_ts_ns: i64,
    tag: String,
}

/// Unified multi-venue execution router implementing `BrokerAdapter` over `2+` concurrent venues
/// (`primary` + named `extra_venues`) under one shared `PortfolioAccountant` and `RiskGate`.
pub struct MultiVenueAdapter {
    primary_alias: String,
    adapters: BTreeMap<String, Box<dyn BrokerAdapter>>,
    order_to_venue: HashMap<String, String>,
    event_queue: VecDeque<BrokerEvent>,
    last_books: HashMap<String, OrderBookSnapshot>,
    last_ticks: HashMap<String, Tick>,
    venue_lot_sizes: HashMap<String, f64>,
    venue_min_qtys: HashMap<String, f64>,
    passive_smart_orders: BTreeMap<String, PassiveSmartOrderState>,
    passive_repeg_drift_bps: f64,
    passive_repeg_timeout_ns: i64,
    needs_passive_repeg: bool,
}

impl MultiVenueAdapter {
    pub fn new(primary_alias: impl Into<String>, primary: Box<dyn BrokerAdapter>) -> Self {
        let p_alias = primary_alias.into().trim().to_lowercase();
        let mut adapters = BTreeMap::new();
        adapters.insert(p_alias.clone(), primary);
        Self {
            primary_alias: p_alias,
            adapters,
            order_to_venue: HashMap::new(),
            event_queue: VecDeque::new(),
            last_books: HashMap::new(),
            last_ticks: HashMap::new(),
            venue_lot_sizes: HashMap::new(),
            venue_min_qtys: HashMap::new(),
            passive_smart_orders: BTreeMap::new(),
            passive_repeg_drift_bps: 1.0,
            passive_repeg_timeout_ns: 5_000_000_000,
            needs_passive_repeg: false,
        }
    }

    pub fn set_passive_repeg_policy(&mut self, drift_bps: f64, timeout: Duration) {
        self.passive_repeg_drift_bps = drift_bps.max(0.05);
        self.passive_repeg_timeout_ns = (timeout.as_nanos() as i64).max(1_000_000);
    }

    pub fn add_venue(&mut self, alias: impl Into<String>, adapter: Box<dyn BrokerAdapter>) {
        let key = alias.into().trim().to_lowercase();
        self.adapters.insert(key, adapter);
    }

    pub fn set_venue_lot_constraints(&mut self, alias: &str, lot_size: f64, min_order_qty: f64) {
        let key = alias.trim().to_lowercase();
        self.venue_lot_sizes.insert(key.clone(), lot_size.max(0.0));
        self.venue_min_qtys.insert(key, min_order_qty.max(0.0));
    }

    pub fn venue_aliases(&self) -> Vec<String> {
        self.adapters.keys().cloned().collect()
    }

    fn is_smart_venue(requested: Option<&str>) -> bool {
        requested
            .map(|v| v.trim().eq_ignore_ascii_case("SMART"))
            .unwrap_or(false)
    }

    fn resolve_alias(&self, requested: Option<&str>, symbol: &str) -> Result<String> {
        let (_, sym_venue) = parse_qualified_symbol(symbol);
        let raw_opt = requested
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .or(sym_venue);
        match raw_opt {
            Some(target) => {
                if self.adapters.contains_key(&target) {
                    Ok(target)
                } else {
                    // Match by canonical ExecutionVenue provider_id or label substring
                    self.adapters
                        .iter()
                        .find(|(alias, a)| {
                            alias.eq_ignore_ascii_case(&target)
                                || a.venue().provider_id().eq_ignore_ascii_case(&target)
                                || a.venue()
                                    .label()
                                    .to_ascii_lowercase()
                                    .contains(&target)
                        })
                        .map(|(alias, _)| alias.clone())
                        .ok_or_else(|| {
                            anyhow!(
                                "MultiVenueRouter has no bound venue matching '{target}' (available: {:?})",
                                self.venue_aliases()
                            )
                        })
                }
            }
            None => Ok(self.primary_alias.clone()),
        }
    }

    fn qualify_symbol(&self, alias: &str, symbol: &str) -> String {
        let (base, existing) = parse_qualified_symbol(symbol);
        if self.adapters.len() > 1 || existing.is_some() {
            format!("{base}@{}", alias.trim().to_uppercase())
        } else {
            base
        }
    }

    fn prefix_order(&self, alias: &str, mut ord: Order) -> Order {
        if !ord.id.contains("::") {
            ord.id = format!("{alias}::{}", ord.id);
        }
        ord.symbol = self.qualify_symbol(alias, &ord.symbol);
        ord
    }

    fn strip_alias(order_id: &str) -> (Option<String>, String) {
        if let Some((alias, raw_id)) = order_id.split_once("::") {
            (Some(alias.to_lowercase()), raw_id.to_string())
        } else {
            (None, order_id.to_string())
        }
    }

    fn plan_smart_slices(&self, req: &OrderRequest) -> Vec<SmartRouteSlice> {
        let (clean_sym, _) = parse_qualified_symbol(&req.symbol);
        let mut venue_books = Vec::with_capacity(self.adapters.len());
        for (alias, adapter) in &self.adapters {
            let key = format!("{clean_sym}@{}", alias.trim().to_uppercase());
            let ob = self.last_books.get(&key);
            let tick = self.last_ticks.get(&key);
            let lot = self.venue_lot_sizes.get(alias).copied().unwrap_or(0.0);
            let min_q = self.venue_min_qtys.get(alias).copied().unwrap_or(0.0);
            venue_books.push(SmartVenueCandidate {
                alias: alias.clone(),
                taker_fee_bps: adapter.effective_taker_fee_bps(),
                maker_fee_bps: adapter.effective_maker_fee_bps(),
                lot_size: lot,
                min_qty: min_q,
                orderbook: ob,
                tick,
            });
        }
        let is_passive =
            req.smart_routing_style == quantlab_core::SmartRoutingStyle::PassiveMakerFirst;
        let slices = if is_passive {
            plan_smart_passive_maker_slices(req.side, req.quantity, req.limit_price, &venue_books)
        } else {
            plan_smart_order_slices(
                req.side,
                req.order_type,
                req.quantity,
                req.limit_price,
                &venue_books,
            )
        };
        if !slices.is_empty() {
            return slices;
        }
        // Fallback to primary venue when no L2/tick snapshots are cached yet
        vec![SmartRouteSlice {
            alias: self.primary_alias.clone(),
            quantity: req.quantity,
            limit_price: req.limit_price,
            effective_price: 0.0,
            post_only: is_passive || req.post_only,
        }]
    }

    /// Evaluates active `PassiveMakerFirst` child orders against updated cross-venue L1/L2 quotes
    /// and timeouts, amending in-place on quote drift or migrating to a superior maker-rebate venue.
    pub async fn repeg_passive_orders(&mut self, now_ts_ns: i64) -> Result<Vec<Order>> {
        self.needs_passive_repeg = false;
        if self.passive_smart_orders.is_empty() {
            return Ok(Vec::new());
        }
        let active_list: Vec<PassiveSmartOrderState> =
            self.passive_smart_orders.values().cloned().collect();
        let mut updated_orders = Vec::new();

        for st in active_list {
            if st.remaining_qty <= 1e-12 {
                self.passive_smart_orders.remove(&st.order_id);
                continue;
            }
            let mut probe = OrderRequest::simple(
                st.base_symbol.clone(),
                st.side,
                quantlab_core::OrderType::Limit,
                st.remaining_qty,
            );
            probe.limit_price = st.parent_limit;
            probe.smart_routing_style = quantlab_core::SmartRoutingStyle::PassiveMakerFirst;
            let slices = self.plan_smart_slices(&probe);
            let Some(best) = slices.first() else {
                continue;
            };
            let Some(target_px) = best.limit_price.filter(|p| *p > 0.0) else {
                continue;
            };
            let drift_bps = if st.posted_price > 0.0 {
                ((target_px - st.posted_price).abs() / st.posted_price) * 10_000.0
            } else {
                f64::INFINITY
            };
            let timed_out =
                now_ts_ns.saturating_sub(st.last_update_ts_ns) >= self.passive_repeg_timeout_ns;
            let venue_changed = best.alias != st.alias;
            if drift_bps < self.passive_repeg_drift_bps && !venue_changed && !timed_out {
                continue;
            }
            if !venue_changed && (target_px - st.posted_price).abs() <= 1e-12 {
                if let Some(cur) = self.passive_smart_orders.get_mut(&st.order_id) {
                    cur.last_update_ts_ns = now_ts_ns;
                }
                continue;
            }

            if !venue_changed {
                if let Ok(amended) = self
                    .amend_order(&st.order_id, Some(target_px), Some(st.remaining_qty))
                    .await
                {
                    self.passive_smart_orders.remove(&st.order_id);
                    if amended.status.is_open() {
                        self.passive_smart_orders.insert(
                            amended.id.clone(),
                            PassiveSmartOrderState {
                                order_id: amended.id.clone(),
                                alias: st.alias,
                                base_symbol: st.base_symbol,
                                side: st.side,
                                remaining_qty: (amended.quantity - amended.filled_qty).max(0.0),
                                posted_price: amended.limit_price.unwrap_or(target_px),
                                parent_limit: st.parent_limit,
                                last_update_ts_ns: now_ts_ns,
                                tag: st.tag,
                            },
                        );
                    }
                    self.event_queue
                        .push_back(BrokerEvent::OrderUpdate(amended.clone()));
                    updated_orders.push(amended);
                }
            } else if self.cancel_order(&st.order_id).await.is_ok() {
                self.passive_smart_orders.remove(&st.order_id);
                let mut mig = OrderRequest::simple(
                    st.base_symbol.clone(),
                    st.side,
                    quantlab_core::OrderType::Limit,
                    st.remaining_qty,
                );
                mig.limit_price = Some(target_px);
                mig.post_only = true;
                mig.venue = Some(best.alias.clone());
                mig.tag = st.tag.clone();
                let mig_res = if let Some(ad) = self.adapters.get_mut(&best.alias) {
                    ad.submit_order(&mig, target_px).await
                } else {
                    Err(anyhow!("Missing venue '{}'", best.alias))
                };
                if let Ok(raw_ord) = mig_res {
                    let ord = self.prefix_order(&best.alias, raw_ord);
                    self.order_to_venue
                        .insert(ord.id.clone(), best.alias.clone());
                    if ord.status.is_open() {
                        self.passive_smart_orders.insert(
                            ord.id.clone(),
                            PassiveSmartOrderState {
                                order_id: ord.id.clone(),
                                alias: best.alias.clone(),
                                base_symbol: st.base_symbol,
                                side: st.side,
                                remaining_qty: (ord.quantity - ord.filled_qty).max(0.0),
                                posted_price: ord.limit_price.unwrap_or(target_px),
                                parent_limit: st.parent_limit,
                                last_update_ts_ns: now_ts_ns,
                                tag: st.tag,
                            },
                        );
                    }
                    self.event_queue
                        .push_back(BrokerEvent::OrderUpdate(ord.clone()));
                    updated_orders.push(ord);
                }
            }
        }
        Ok(updated_orders)
    }
}

#[async_trait]
impl BrokerAdapter for MultiVenueAdapter {
    fn venue(&self) -> ExecutionVenue {
        self.adapters
            .get(&self.primary_alias)
            .map(|a| a.venue())
            .unwrap_or(ExecutionVenue::LocalPaper)
    }

    fn capabilities(&self) -> BrokerCapabilities {
        self.adapters
            .get(&self.primary_alias)
            .map(|a| a.capabilities())
            .unwrap_or_else(crate::brokers::local_paper::capabilities)
    }

    fn account_id(&self) -> Option<String> {
        let ids: Vec<String> = self
            .adapters
            .iter()
            .filter_map(|(k, a)| a.account_id().map(|id| format!("{k}:{id}")))
            .collect();
        (!ids.is_empty()).then(|| ids.join(","))
    }

    fn endpoint(&self) -> String {
        let eps: Vec<String> = self
            .adapters
            .iter()
            .map(|(k, a)| format!("{k}={}", a.endpoint()))
            .collect();
        eps.join("|")
    }

    fn is_connected(&self) -> bool {
        !self.adapters.is_empty() && self.adapters.values().all(|a| a.is_connected())
    }

    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        let multi = self.adapters.len() > 1;
        let mut merged = BrokerAccountSnapshot {
            currency: "USD".into(),
            ..Default::default()
        };
        let mut ids = Vec::new();
        let mut agg_pos: BTreeMap<String, quantlab_core::Position> = BTreeMap::new();
        for (alias, adapter) in &mut self.adapters {
            let snap = adapter.connect().await?;
            ids.push(format!("{alias}:{}", snap.account_id));
            merged.cash += snap.cash;
            merged.equity += snap.equity;
            if let Some(bp) = snap.buying_power {
                *merged.buying_power.get_or_insert(0.0) += bp;
            }
            for (ccy, bal) in snap.cash_balances {
                *merged.cash_balances.entry(ccy).or_insert(0.0) += bal;
            }
            for (sym, mut pos) in snap.positions {
                let (base, existing) = parse_qualified_symbol(&sym);
                let qsym = if multi || existing.is_some() {
                    format!("{base}@{}", alias.trim().to_uppercase())
                } else {
                    base
                };
                pos.symbol = qsym.clone();
                agg_pos.insert(qsym, pos);
            }
        }
        merged.positions = agg_pos;
        merged.account_id = ids.join(",");
        Ok(merged)
    }

    async fn disconnect(&mut self) -> Result<()> {
        for adapter in self.adapters.values_mut() {
            let _ = adapter.disconnect().await;
        }
        Ok(())
    }

    async fn subscribe_market_data(&mut self, symbols: &[String], depth_l2: bool) -> Result<()> {
        for (alias, adapter) in &mut self.adapters {
            let mut clean_syms = Vec::new();
            for s in symbols {
                let (base, target) = parse_qualified_symbol(s);
                if target.is_none() || target.as_deref() == Some(alias.as_str()) {
                    clean_syms.push(base);
                }
            }
            if !clean_syms.is_empty() {
                let _ = adapter.subscribe_market_data(&clean_syms, depth_l2).await;
            }
        }
        Ok(())
    }

    fn effective_taker_fee_bps(&self) -> f64 {
        self.adapters
            .get(&self.primary_alias)
            .map(|a| a.effective_taker_fee_bps())
            .unwrap_or(5.0)
    }

    fn effective_maker_fee_bps(&self) -> f64 {
        self.adapters
            .get(&self.primary_alias)
            .map(|a| a.effective_maker_fee_bps())
            .unwrap_or(1.0)
    }

    async fn submit_smart_order(
        &mut self,
        req: &OrderRequest,
        ref_price: f64,
    ) -> Result<Vec<Order>> {
        let (clean_sym, _) = parse_qualified_symbol(&req.symbol);
        let is_passive =
            req.smart_routing_style == quantlab_core::SmartRoutingStyle::PassiveMakerFirst;
        let slices = self.plan_smart_slices(req);
        let mut placed = Vec::with_capacity(slices.len());
        let mut errs = Vec::new();
        for slice in slices {
            let mut child = req.clone();
            child.symbol = clean_sym.clone();
            child.quantity = slice.quantity;
            child.venue = Some(slice.alias.clone());
            if slice.post_only || is_passive {
                child.order_type = quantlab_core::OrderType::Limit;
                child.limit_price = slice.limit_price.or(req.limit_price);
                child.post_only = true;
            } else if matches!(child.order_type, quantlab_core::OrderType::Limit) {
                child.limit_price = slice.limit_price;
            }
            let res = {
                let adapter = self
                    .adapters
                    .get_mut(&slice.alias)
                    .ok_or_else(|| anyhow!("Missing venue adapter '{}'", slice.alias))?;
                adapter.submit_order(&child, ref_price).await
            };
            match res {
                Ok(raw_ord) => {
                    let ord = self.prefix_order(&slice.alias, raw_ord);
                    self.order_to_venue
                        .insert(ord.id.clone(), slice.alias.clone());
                    if is_passive && ord.status.is_open() {
                        let rem = (ord.quantity - ord.filled_qty).max(0.0);
                        let px = ord.limit_price.or(slice.limit_price).unwrap_or(ref_price);
                        self.passive_smart_orders.insert(
                            ord.id.clone(),
                            PassiveSmartOrderState {
                                order_id: ord.id.clone(),
                                alias: slice.alias,
                                base_symbol: clean_sym.clone(),
                                side: req.side,
                                remaining_qty: rem,
                                posted_price: px,
                                parent_limit: req.limit_price,
                                last_update_ts_ns: quantlab_core::now_ns(),
                                tag: req.tag.clone(),
                            },
                        );
                    }
                    placed.push(ord);
                }
                Err(e) => errs.push(format!("{}: {e}", slice.alias)),
            }
        }
        if placed.is_empty() {
            bail!("SmartOrderRouter failed on all venues: {}", errs.join("; "));
        }
        Ok(placed)
    }

    async fn submit_order(&mut self, req: &OrderRequest, ref_price: f64) -> Result<Order> {
        if Self::is_smart_venue(req.venue.as_deref()) {
            let mut ords = self.submit_smart_order(req, ref_price).await?;
            let first = ords.remove(0);
            for extra in ords {
                self.event_queue.push_back(BrokerEvent::OrderUpdate(extra));
            }
            return Ok(first);
        }
        let alias = self.resolve_alias(req.venue.as_deref(), &req.symbol)?;
        let (clean_sym, _) = parse_qualified_symbol(&req.symbol);
        let mut routed = req.clone();
        routed.symbol = clean_sym;
        let raw_ord = {
            let adapter = self
                .adapters
                .get_mut(&alias)
                .ok_or_else(|| anyhow!("Missing venue adapter '{alias}'"))?;
            adapter.submit_order(&routed, ref_price).await?
        };
        let ord = self.prefix_order(&alias, raw_ord);
        self.order_to_venue.insert(ord.id.clone(), alias);
        Ok(ord)
    }

    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
        let (alias_hint, raw_id) = Self::strip_alias(order_id);
        let alias = alias_hint
            .or_else(|| self.order_to_venue.get(order_id).cloned())
            .unwrap_or_else(|| self.primary_alias.clone());
        let raw_ord = {
            let adapter = self
                .adapters
                .get_mut(&alias)
                .ok_or_else(|| anyhow!("Missing venue adapter '{alias}' for amend_order"))?;
            adapter
                .amend_order(&raw_id, new_limit_price, new_quantity)
                .await?
        };
        let ord = self.prefix_order(&alias, raw_ord);
        self.order_to_venue.insert(ord.id.clone(), alias);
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
        let alias = self.resolve_alias(None, symbol)?;
        let (clean_sym, _) = parse_qualified_symbol(symbol);
        let raw_ords = {
            let adapter = self
                .adapters
                .get_mut(&alias)
                .ok_or_else(|| anyhow!("Missing venue adapter '{alias}'"))?;
            adapter
                .replace_quotes(&clean_sym, bid_price, bid_size, ask_price, ask_size, tag)
                .await?
        };
        let mut out = Vec::with_capacity(raw_ords.len());
        for o in raw_ords {
            let po = self.prefix_order(&alias, o);
            self.order_to_venue.insert(po.id.clone(), alias.clone());
            out.push(po);
        }
        Ok(out)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        self.passive_smart_orders.remove(order_id);
        let (alias_hint, raw_id) = Self::strip_alias(order_id);
        let alias = alias_hint
            .or_else(|| self.order_to_venue.get(order_id).cloned())
            .unwrap_or_else(|| self.primary_alias.clone());
        let adapter = self
            .adapters
            .get_mut(&alias)
            .ok_or_else(|| anyhow!("Missing venue adapter '{alias}' for cancel_order"))?;
        adapter.cancel_order(&raw_id).await
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        if let Some(sym) = symbol {
            let (clean, target) = parse_qualified_symbol(sym);
            if let Some(raw_alias) = target {
                let alias = self.resolve_alias(Some(&raw_alias), sym)?;
                self.passive_smart_orders
                    .retain(|_, st| !(st.base_symbol == clean && st.alias == alias));
                let adapter = self
                    .adapters
                    .get_mut(&alias)
                    .ok_or_else(|| anyhow!("Missing venue adapter '{alias}' for cancel_all"))?;
                return adapter.cancel_all(Some(&clean)).await;
            }
            self.passive_smart_orders
                .retain(|_, st| st.base_symbol != clean);
            let mut total = 0usize;
            for adapter in self.adapters.values_mut() {
                total += adapter.cancel_all(Some(&clean)).await.unwrap_or(0);
            }
            return Ok(total);
        }
        self.passive_smart_orders.clear();
        let mut total = 0usize;
        for adapter in self.adapters.values_mut() {
            total += adapter.cancel_all(None).await.unwrap_or(0);
        }
        Ok(total)
    }

    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        if let Some(sym) = symbol {
            let (clean, target) = parse_qualified_symbol(sym);
            if let Some(raw_alias) = target {
                let alias = self.resolve_alias(Some(&raw_alias), sym)?;
                let ords = {
                    let adapter = self.adapters.get_mut(&alias).ok_or_else(|| {
                        anyhow!("Missing venue adapter '{alias}' for flatten_all")
                    })?;
                    adapter.flatten_all(Some(&clean)).await?
                };
                return Ok(ords
                    .into_iter()
                    .map(|o| self.prefix_order(&alias, o))
                    .collect());
            }
        }
        let mut out = Vec::new();
        let mut errs = Vec::new();
        let multi = self.adapters.len() > 1;
        let clean_opt = symbol.map(|s| parse_qualified_symbol(s).0);
        for (alias, adapter) in &mut self.adapters {
            match adapter.flatten_all(clean_opt.as_deref()).await {
                Ok(ords) => {
                    for mut o in ords {
                        if !o.id.contains("::") {
                            o.id = format!("{alias}::{}", o.id);
                        }
                        let (base, existing) = parse_qualified_symbol(&o.symbol);
                        o.symbol = if multi || existing.is_some() {
                            format!("{base}@{}", alias.trim().to_uppercase())
                        } else {
                            base
                        };
                        out.push(o);
                    }
                }
                Err(e) => errs.push(format!("{alias}: {e}")),
            }
        }
        if !errs.is_empty() && out.is_empty() {
            bail!("Multi-venue flatten_all errors: {}", errs.join("; "));
        }
        Ok(out)
    }

    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        let multi = self.adapters.len() > 1;
        let mut merged = BrokerReconciliation::default();
        merged.account.currency = "USD".into();
        let mut acct_ids = Vec::new();
        let mut agg_pos: BTreeMap<String, quantlab_core::Position> = BTreeMap::new();
        for (alias, adapter) in &mut self.adapters {
            match adapter.reconcile().await {
                Ok(rec) => {
                    acct_ids.push(format!("{alias}:{}", rec.account.account_id));
                    merged.account.cash += rec.account.cash;
                    merged.account.equity += rec.account.equity;
                    for (ccy, bal) in rec.account.cash_balances {
                        *merged.account.cash_balances.entry(ccy).or_insert(0.0) += bal;
                    }
                    for (sym, mut pos) in rec.account.positions {
                        let (base, existing) = parse_qualified_symbol(&sym);
                        let qsym = if multi || existing.is_some() {
                            format!("{base}@{}", alias.trim().to_uppercase())
                        } else {
                            base
                        };
                        pos.symbol = qsym.clone();
                        agg_pos.insert(qsym, pos);
                    }
                    for mut o in rec.open_orders {
                        if !o.id.contains("::") {
                            o.id = format!("{alias}::{}", o.id);
                        }
                        let (base, existing) = parse_qualified_symbol(&o.symbol);
                        o.symbol = if multi || existing.is_some() {
                            format!("{base}@{}", alias.trim().to_uppercase())
                        } else {
                            base
                        };
                        merged.open_orders.push(o);
                    }
                    for mut f in rec.recent_fills {
                        if !f.fill_id.contains("::") {
                            f.fill_id = format!("{alias}::{}", f.fill_id);
                        }
                        if !f.order_id.contains("::") {
                            f.order_id = format!("{alias}::{}", f.order_id);
                        }
                        let (base, existing) = parse_qualified_symbol(&f.symbol);
                        f.symbol = if multi || existing.is_some() {
                            format!("{base}@{}", alias.trim().to_uppercase())
                        } else {
                            base
                        };
                        merged.recent_fills.push(f);
                    }
                    for w in rec.warnings {
                        merged.warnings.push(format!("[{alias}] {w}"));
                    }
                }
                Err(e) => {
                    merged
                        .warnings
                        .push(format!("[{alias}] reconcile error: {e}"));
                }
            }
        }
        merged.account.account_id = acct_ids.join(",");
        merged.account.positions = agg_pos;
        merged.recent_fills.sort_by_key(|f| f.ts_ns);
        Ok(merged)
    }

    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        if !self.passive_smart_orders.is_empty() && self.needs_passive_repeg {
            let _ = self.repeg_passive_orders(quantlab_core::now_ns()).await;
        }
        if let Some(ev) = self.event_queue.pop_front() {
            return Ok(Some(ev));
        }
        let multi = self.adapters.len() > 1;
        for (alias, adapter) in &mut self.adapters {
            while let Ok(Some(ev)) = adapter.poll_event(Duration::ZERO).await {
                let tagged = match ev {
                    BrokerEvent::OrderUpdate(mut o) => {
                        if !o.id.contains("::") {
                            o.id = format!("{alias}::{}", o.id);
                        }
                        let (base, existing) = parse_qualified_symbol(&o.symbol);
                        o.symbol = if multi || existing.is_some() {
                            format!("{base}@{}", alias.trim().to_uppercase())
                        } else {
                            base
                        };
                        if !o.status.is_open() {
                            self.passive_smart_orders.remove(&o.id);
                        } else if let Some(ps) = self.passive_smart_orders.get_mut(&o.id) {
                            ps.remaining_qty = (o.quantity - o.filled_qty).max(0.0);
                            if let Some(lp) = o.limit_price.filter(|p| *p > 0.0) {
                                ps.posted_price = lp;
                            }
                        }
                        BrokerEvent::OrderUpdate(o)
                    }
                    BrokerEvent::Fill(mut f) => {
                        if !f.fill_id.contains("::") {
                            f.fill_id = format!("{alias}::{}", f.fill_id);
                        }
                        if !f.order_id.contains("::") {
                            f.order_id = format!("{alias}::{}", f.order_id);
                        }
                        let (base, existing) = parse_qualified_symbol(&f.symbol);
                        f.symbol = if multi || existing.is_some() {
                            format!("{base}@{}", alias.trim().to_uppercase())
                        } else {
                            base
                        };
                        let remove_passive =
                            if let Some(ps) = self.passive_smart_orders.get_mut(&f.order_id) {
                                ps.remaining_qty = (ps.remaining_qty - f.quantity).max(0.0);
                                ps.remaining_qty <= 1e-12
                            } else {
                                false
                            };
                        if remove_passive {
                            self.passive_smart_orders.remove(&f.order_id);
                        }
                        BrokerEvent::Fill(f)
                    }
                    BrokerEvent::Warning(w) => BrokerEvent::Warning(format!("[{alias}] {w}")),
                    BrokerEvent::Disconnected(m) => {
                        BrokerEvent::Disconnected(format!("[{alias}] {m}"))
                    }
                    BrokerEvent::CommissionUpdate {
                        fill_id,
                        fee,
                        realized_pnl,
                    } => BrokerEvent::CommissionUpdate {
                        fill_id: if fill_id.contains("::") {
                            fill_id
                        } else {
                            format!("{alias}::{fill_id}")
                        },
                        fee,
                        realized_pnl,
                    },
                    other => other,
                };
                self.event_queue.push_back(tagged);
            }
        }
        if !self.passive_smart_orders.is_empty() {
            let now_ts = quantlab_core::now_ns();
            let has_timeout = self.passive_smart_orders.values().any(|st| {
                now_ts.saturating_sub(st.last_update_ts_ns) >= self.passive_repeg_timeout_ns
            });
            if has_timeout {
                let _ = self.repeg_passive_orders(now_ts).await;
            }
        }
        if let Some(ev) = self.event_queue.pop_front() {
            return Ok(Some(ev));
        }
        if !wait.is_zero() {
            tokio::time::sleep(wait.min(Duration::from_millis(10))).await;
        }
        Ok(None)
    }

    async fn submit_combo(
        &mut self,
        combo: &ComboOrderRequest,
        ref_price: f64,
    ) -> Result<(Vec<Order>, Vec<String>)> {
        let alias = self.resolve_alias(combo.venue.as_deref(), &combo.underlying)?;
        let (ords, warns) = {
            let adapter = self
                .adapters
                .get_mut(&alias)
                .ok_or_else(|| anyhow!("Missing venue adapter '{alias}'"))?;
            adapter.submit_combo(combo, ref_price).await?
        };
        let prefixed = ords
            .into_iter()
            .map(|o| self.prefix_order(&alias, o))
            .collect();
        Ok((prefixed, warns))
    }

    fn is_local_sim(&self) -> bool {
        self.adapters.values().all(|a| a.is_local_sim())
    }

    fn on_market_packet(&mut self, tick: &Tick, orderbook: Option<&OrderBookSnapshot>) {
        if !self.passive_smart_orders.is_empty() {
            self.needs_passive_repeg = true;
        }
        let (clean, target) = parse_qualified_symbol(&tick.symbol);
        let mut clean_tick = tick.clone();
        clean_tick.symbol = clean.clone();
        let clean_ob = orderbook.map(|ob| {
            let mut c = ob.clone();
            c.symbol = clean.clone();
            c
        });
        if let Some(alias) = target {
            let qkey = format!("{clean}@{}", alias.trim().to_uppercase());
            self.last_ticks.insert(qkey.clone(), clean_tick.clone());
            if let Some(ref ob) = clean_ob {
                self.last_books.insert(qkey, ob.clone());
            }
            if let Some(adapter) = self.adapters.get_mut(&alias) {
                adapter.on_market_packet(&clean_tick, clean_ob.as_ref());
                return;
            }
        }
        for (alias, adapter) in &mut self.adapters {
            let qkey = format!("{clean}@{}", alias.trim().to_uppercase());
            self.last_ticks.insert(qkey.clone(), clean_tick.clone());
            if let Some(ref ob) = clean_ob {
                self.last_books.insert(qkey, ob.clone());
            }
            adapter.on_market_packet(&clean_tick, clean_ob.as_ref());
        }
    }

    fn set_risk_config(&mut self, cfg: &quantlab_core::RiskConfig) {
        for adapter in self.adapters.values_mut() {
            adapter.set_risk_config(cfg);
        }
    }

    fn export_deferred_brackets(&self) -> BTreeMap<String, Value> {
        let mut out = BTreeMap::new();
        for (alias, adapter) in &self.adapters {
            for (k, v) in adapter.export_deferred_brackets() {
                out.insert(format!("{alias}::{k}"), v);
            }
        }
        out
    }

    fn restore_deferred_brackets(&mut self, brackets: &BTreeMap<String, Value>) -> Result<()> {
        let mut grouped: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
        for (k, v) in brackets {
            let (alias_opt, raw_k) = Self::strip_alias(k);
            let alias = alias_opt.unwrap_or_else(|| self.primary_alias.clone());
            grouped.entry(alias).or_default().insert(raw_k, v.clone());
        }
        for (alias, map) in grouped {
            if let Some(adapter) = self.adapters.get_mut(&alias) {
                adapter.restore_deferred_brackets(&map)?;
            }
        }
        Ok(())
    }

    fn order_transport_mode(&self) -> &'static str {
        if self
            .adapters
            .values()
            .any(|a| a.order_transport_mode() == "ws_trade")
        {
            "ws_trade"
        } else {
            self.adapters
                .get(&self.primary_alias)
                .map(|a| a.order_transport_mode())
                .unwrap_or("rest_fallback")
        }
    }

    fn ws_order_rtt_us(&self) -> f64 {
        let mut sum = 0.0;
        let mut cnt = 0usize;
        for a in self.adapters.values() {
            let rtt = a.ws_order_rtt_us();
            if rtt > 0.0 && rtt.is_finite() {
                sum += rtt;
                cnt += 1;
            }
        }
        if cnt > 0 {
            sum / cnt as f64
        } else {
            0.0
        }
    }

    fn set_cancel_on_disconnect(&mut self, timeout_secs: Option<u64>) {
        for adapter in self.adapters.values_mut() {
            adapter.set_cancel_on_disconnect(timeout_secs);
        }
    }
}
