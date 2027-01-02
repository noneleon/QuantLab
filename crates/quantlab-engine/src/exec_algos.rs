use quantlab_core::{
    AlgoOrderSpec, AlgoParams, ChildUrgency, ExecutionConfig, HistoryBuffer,
    MicrostructureSnapshot, Order, OrderRequest, OrderSide, OrderStatus, OrderType,
    ParentAlgoOrder, ParentAlgoStatus, PortfolioSnapshot, SymbolPropertiesRegistry, TimeInForce,
    TimestampNs, VolumeProfileMode,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, HashMap};

use crate::ibkr::ExecutionVenue;
use crate::risk::RiskGate;

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;
const EPS_QTY: f64 = 1e-9;

/// Typical equity/futures U-shaped intraday volume weights (open heavy, midday trough, close heavy).
const DEFAULT_U_SHAPE: &[f64] = &[2.1, 1.45, 1.10, 0.90, 0.85, 0.92, 1.15, 1.55, 2.25];

/// Returns whether the target venue accepts native visible-quantity Iceberg orders directly.
pub fn supports_native_iceberg(venue: ExecutionVenue) -> bool {
    matches!(
        venue,
        ExecutionVenue::BinanceSpotTestnet
            | ExecutionVenue::BinanceSpotLive
            | ExecutionVenue::IbkrPaper
            | ExecutionVenue::IbkrLive
            | ExecutionVenue::OkxDemo
            | ExecutionVenue::OkxLive
            | ExecutionVenue::BybitTestnet
            | ExecutionVenue::BybitLive
    )
}

#[derive(Debug, Clone)]
struct ScheduleBucket {
    due_ts_ns: TimestampNs,
    target_cum_qty: f64,
    dispatched: bool,
}

#[derive(Debug)]
struct ManagedAlgoState {
    order: ParentAlgoOrder,
    #[cfg_attr(not(test), allow(dead_code))]
    seed: u64,
    rng: ChaCha8Rng,
    schedule: Vec<ScheduleBucket>,
    pending_pov_ext_vol: f64,
    next_replenish_ts_ns: TimestampNs,
    cum_exec_notional: f64,
    cum_exec_qty: f64,
    cum_mkt_notional: f64,
    cum_mkt_vol: f64,
    last_urgency_override: Option<ChildUrgency>,
}

/// Parent-to-child algorithmic execution scheduler shared across historical backtests,
/// `LocalPaper`, IBKR TWS, crypto/equity `BrokerAdapter` venues, and Meta-Portfolio sleeves.
pub struct ExecAlgoScheduler {
    algos: BTreeMap<String, ManagedAlgoState>,
    order_to_parent: HashMap<String, String>,
    /// Tracks strategy-owned child fill volume per symbol since the last market volume event
    /// so POV participation excludes self-volume and prevents feedback loops.
    pending_self_fill_vol: HashMap<String, f64>,
    next_seq: u64,
}

impl Default for ExecAlgoScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecAlgoScheduler {
    pub fn new() -> Self {
        Self {
            algos: BTreeMap::new(),
            order_to_parent: HashMap::new(),
            pending_self_fill_vol: HashMap::new(),
            next_seq: 1,
        }
    }

    pub fn has_active(&self) -> bool {
        self.algos.values().any(|s| s.order.status.is_active())
    }

    pub fn snapshot(&self) -> Vec<ParentAlgoOrder> {
        self.algos.values().map(|s| s.order.clone()).collect()
    }

    pub fn get(&self, parent_id: &str) -> Option<ParentAlgoOrder> {
        self.algos.get(parent_id).map(|s| s.order.clone())
    }

    pub fn parent_for_order(&self, order_id: &str) -> Option<&str> {
        self.order_to_parent.get(order_id).map(String::as_str)
    }

    /// Admits a new parent algorithmic order after enforcing Tier-1 full-parent `RiskGate` checks.
    /// Returns `(parent_snapshot, initial_child_orders, optional_warning)`.
    #[allow(clippy::too_many_arguments)]
    pub fn submit(
        &mut self,
        spec: AlgoOrderSpec,
        ts_ns: TimestampNs,
        ref_price: f64,
        bid_ask: Option<(f64, f64)>,
        portfolio: &PortfolioSnapshot,
        risk: &RiskGate,
        exec_cfg: &ExecutionConfig,
        symbol_specs: &SymbolPropertiesRegistry,
        venue: ExecutionVenue,
        history: Option<&HistoryBuffer>,
        open_orders: &[Order],
    ) -> (ParentAlgoOrder, Vec<OrderRequest>, Option<String>) {
        let sym = spec.symbol.trim().to_uppercase();
        let parent_id = spec
            .parent_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                let id = format!("algo-{}-{}", spec.params.algo_name(), self.next_seq);
                self.next_seq += 1;
                id
            });
        let prop = symbol_specs.resolve(&sym);
        let total_qty = prop.quantize_qty_toward_zero(spec.total_quantity.max(0.0));
        let arrival_mid = compute_mid(ref_price, bid_ask);
        let seed = spec
            .seed
            .unwrap_or_else(|| stable_hash_seed(&parent_id, ts_ns));

        let mut parent = ParentAlgoOrder {
            parent_id: parent_id.clone(),
            symbol: sym.clone(),
            side: spec.side,
            total_quantity: total_qty,
            filled_qty: 0.0,
            remaining_qty: total_qty,
            status: ParentAlgoStatus::Active,
            params: spec.params.clone(),
            limit_price: spec.limit_price,
            native_routed: false,
            child_orders_submitted: 0,
            active_child_order_ids: Vec::new(),
            arrival_mid_price: arrival_mid,
            exec_vwap: 0.0,
            market_interval_vwap: arrival_mid,
            implementation_shortfall_bps: 0.0,
            vwap_slippage_bps: 0.0,
            total_fees: 0.0,
            reject_reason: None,
            created_ts_ns: ts_ns,
            updated_ts_ns: ts_ns,
            venue: spec.venue.clone(),
            tag: spec.tag.clone(),
        };

        if total_qty <= EPS_QTY || !arrival_mid.is_finite() || arrival_mid <= 0.0 {
            parent.status = ParentAlgoStatus::RiskHalted;
            parent.reject_reason = Some(format!(
                "Invalid algo order quantity ({total_qty}) or reference price ({arrival_mid})"
            ));
            let state = ManagedAlgoState::empty(parent.clone(), seed);
            self.algos.insert(parent_id, state);
            return (parent, Vec::new(), None);
        }

        // Tier-1 Parent Admission Risk Check: validate the FULL parent quantity upfront
        // so slicing cannot bypass `max_order_qty`, `max_order_notional`, `max_position_weight`,
        // kill-switch, daily loss limit, or initial margin requirements.
        let synthetic_parent_req = OrderRequest {
            client_order_id: Some(parent_id.clone()),
            symbol: sym.clone(),
            side: spec.side,
            order_type: if spec.limit_price.is_some() {
                OrderType::Limit
            } else {
                OrderType::Market
            },
            quantity: total_qty,
            limit_price: spec.limit_price,
            stop_price: None,
            trailing_amount: None,
            trailing_pct: None,
            take_profit: None,
            stop_loss: None,
            oco_group: None,
            time_in_force: TimeInForce::Gtc,
            post_only: false,
            td_mode: None,
            display_qty: None,
            parent_algo_id: Some(parent_id.clone()),
            extended_hours: false,
            venue: spec.venue.clone(),
            smart_routing_style: quantlab_core::SmartRoutingStyle::AggressiveSweep,
            tag: spec.tag.clone(),
        };
        let decision = risk.check_order_with_specs(
            &synthetic_parent_req,
            arrival_mid,
            portfolio,
            exec_cfg,
            open_orders,
            symbol_specs,
        );
        if !decision.approved {
            parent.status = ParentAlgoStatus::RiskHalted;
            parent.reject_reason = decision.reason.clone();
            let warn = decision
                .reason
                .as_ref()
                .map(|r| format!("[ALGO_RISK_REJECT] {parent_id}: {r}"));
            let state = ManagedAlgoState::empty(parent.clone(), seed);
            self.algos.insert(parent_id, state);
            return (parent, Vec::new(), warn);
        }

        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let (schedule, _) = build_schedule(&spec.params, ts_ns, total_qty, &mut rng, &sym, history);

        let mut initial_children = Vec::new();
        let mut warning = None;

        // Hybrid native Iceberg routing when requested and supported by the venue.
        if let AlgoParams::Iceberg {
            display_qty,
            post_only,
            prefer_venue_native,
            ..
        } = spec.params
        {
            if prefer_venue_native && supports_native_iceberg(venue) {
                let q_display = prop
                    .quantize_qty_toward_zero(display_qty.max(prop.lot_size).min(total_qty))
                    .max(prop.min_order_qty)
                    .min(total_qty);
                let lmt_px = resolve_child_price(
                    spec.side,
                    arrival_mid,
                    bid_ask,
                    spec.limit_price,
                    if post_only {
                        ChildUrgency::PassivePostOnly
                    } else {
                        ChildUrgency::MidpointOrTouchPeg
                    },
                    &prop,
                );
                let mut child = OrderRequest::simple(
                    sym.clone(),
                    spec.side,
                    if lmt_px.is_some() {
                        OrderType::Limit
                    } else {
                        OrderType::Market
                    },
                    total_qty,
                );
                child.limit_price = lmt_px;
                child.post_only = post_only && lmt_px.is_some();
                child.display_qty = Some(q_display);
                child.parent_algo_id = Some(parent_id.clone());
                child.tag = format_algo_tag(&parent_id, &spec.tag, "iceberg-native");
                parent.native_routed = true;
                initial_children.push(child);
            } else if prefer_venue_native {
                warning = Some(format!(
                    "[ALGO_FALLBACK] {} does not support native Iceberg orders; using synthetic post-fill replenishment for {parent_id}",
                    venue.label()
                ));
            }
        }

        let mut state = ManagedAlgoState {
            order: parent,
            seed,
            rng,
            schedule,
            pending_pov_ext_vol: 0.0,
            next_replenish_ts_ns: ts_ns,
            cum_exec_notional: 0.0,
            cum_exec_qty: 0.0,
            cum_mkt_notional: 0.0,
            cum_mkt_vol: 0.0,
            last_urgency_override: None,
        };

        // Emit immediate first slice for non-native TWAP/VWAP/Iceberg at submission timestamp.
        if initial_children.is_empty() {
            if let Some(child) =
                maybe_emit_child(&mut state, ts_ns, arrival_mid, bid_ask, None, &prop)
            {
                initial_children.push(child);
            }
        }

        let snap = state.order.clone();
        self.algos.insert(parent_id, state);
        (snap, initial_children, warning)
    }

    /// Registers a downstream child order ID created from an emitted `OrderRequest`.
    pub fn register_child_order(&mut self, parent_id: &str, order_id: &str) {
        self.order_to_parent
            .insert(order_id.to_string(), parent_id.to_string());
        if let Some(st) = self.algos.get_mut(parent_id) {
            if !st
                .order
                .active_child_order_ids
                .iter()
                .any(|id| id == order_id)
            {
                st.order.active_child_order_ids.push(order_id.to_string());
                st.order.child_orders_submitted += 1;
            }
        }
    }

    /// Updates market volume & interval VWAP tracking, applies POV self-volume exclusion,
    /// checks Kill Switch / Daily Loss halt, and emits any due child slices.
    #[allow(clippy::too_many_arguments)]
    pub fn on_market_event(
        &mut self,
        ts_ns: TimestampNs,
        symbol: &str,
        last_price: f64,
        bid_ask: Option<(f64, f64)>,
        market_volume: f64,
        micro: Option<&MicrostructureSnapshot>,
        risk: &RiskGate,
        symbol_specs: &SymbolPropertiesRegistry,
    ) -> (Vec<(String, OrderRequest)>, Vec<String>) {
        if risk.config.kill_switch_active || risk.daily_loss_triggered {
            let to_cancel = self.abort_all(ts_ns, "Risk kill-switch or daily loss limit active");
            return (Vec::new(), to_cancel);
        }
        let sym = symbol.trim().to_uppercase();
        let mid = compute_mid(last_price, bid_ask);
        let self_vol = self.pending_self_fill_vol.remove(&sym).unwrap_or(0.0);
        let ext_vol = (market_volume.max(0.0) - self_vol).max(0.0);
        let prop = symbol_specs.resolve(&sym);

        let mut out = Vec::new();
        for (pid, st) in &mut self.algos {
            if !st.order.status.is_active() || st.order.symbol != sym || st.order.native_routed {
                continue;
            }
            if mid > 0.0 && mid.is_finite() && market_volume > 0.0 {
                st.cum_mkt_notional += mid * market_volume;
                st.cum_mkt_vol += market_volume;
                if st.cum_mkt_vol > 0.0 {
                    st.order.market_interval_vwap = st.cum_mkt_notional / st.cum_mkt_vol;
                    st.order.recompute_tca();
                }
            }
            if matches!(st.order.params, AlgoParams::Pov { .. }) {
                st.pending_pov_ext_vol += ext_vol;
            }
            if let Some(req) = maybe_emit_child(st, ts_ns, mid, bid_ask, micro, &prop) {
                out.push((pid.clone(), req));
            }
        }
        (out, Vec::new())
    }

    /// Periodic timer tick (`25 ms` live poll loop) advancing time-based TWAP/VWAP/Iceberg slices
    /// even during quiet markets with zero incoming ticks.
    pub fn on_timer(
        &mut self,
        ts_ns: TimestampNs,
        last_prices: &HashMap<String, f64>,
        bid_asks: &HashMap<String, (f64, f64)>,
        risk: &RiskGate,
        symbol_specs: &SymbolPropertiesRegistry,
    ) -> (Vec<(String, OrderRequest)>, Vec<String>) {
        if risk.config.kill_switch_active || risk.daily_loss_triggered {
            let to_cancel = self.abort_all(ts_ns, "Risk kill-switch or daily loss limit active");
            return (Vec::new(), to_cancel);
        }
        let mut out = Vec::new();
        for (pid, st) in &mut self.algos {
            if !st.order.status.is_active() || st.order.native_routed {
                continue;
            }
            let sym = st.order.symbol.clone();
            let px = last_prices.get(&sym).copied().unwrap_or(0.0);
            let ba = bid_asks.get(&sym).copied();
            let mid = compute_mid(px, ba);
            if mid <= 0.0 || !mid.is_finite() {
                continue;
            }
            let prop = symbol_specs.resolve(&sym);
            if let Some(req) = maybe_emit_child(st, ts_ns, mid, ba, None, &prop) {
                out.push((pid.clone(), req));
            }
        }
        (out, Vec::new())
    }

    /// Updates execution VWAP, TCA shortfall metrics, and POV self-volume exclusion on child fill.
    pub fn on_child_fill(
        &mut self,
        order_id: &str,
        parent_id_hint: Option<&str>,
        qty: f64,
        price: f64,
        fee: f64,
        ts_ns: TimestampNs,
    ) -> Option<ParentAlgoOrder> {
        let pid = parent_id_hint
            .map(ToString::to_string)
            .or_else(|| self.order_to_parent.get(order_id).cloned())?;
        let st = self.algos.get_mut(&pid)?;
        if qty > 0.0 && price > 0.0 {
            *self
                .pending_self_fill_vol
                .entry(st.order.symbol.clone())
                .or_insert(0.0) += qty;
            st.cum_exec_qty += qty;
            st.cum_exec_notional += qty * price;
            st.order.filled_qty = (st.order.filled_qty + qty).min(st.order.total_quantity);
            st.order.remaining_qty = (st.order.total_quantity - st.order.filled_qty).max(0.0);
            st.order.exec_vwap = st.cum_exec_notional / st.cum_exec_qty;
            st.order.total_fees += fee;
            st.order.recompute_tca();
            st.order.updated_ts_ns = ts_ns;
            if st.order.remaining_qty <= EPS_QTY {
                st.order.status = ParentAlgoStatus::Completed;
                st.order.active_child_order_ids.clear();
            }
        }
        Some(st.order.clone())
    }

    /// Tracks terminal child order states so synthetic Iceberg replenishes strictly AFTER
    /// prior child fill confirmation, never stacking duplicate child orders.
    pub fn on_child_order_update(&mut self, order: &Order, ts_ns: TimestampNs) {
        let pid = order
            .parent_algo_id
            .clone()
            .or_else(|| self.order_to_parent.get(&order.id).cloned())
            .or_else(|| parse_algo_parent_from_tag(&order.tag));
        let Some(pid) = pid else {
            return;
        };
        let Some(st) = self.algos.get_mut(&pid) else {
            return;
        };
        self.order_to_parent.insert(order.id.clone(), pid.clone());
        if !order.status.is_open() {
            st.order.active_child_order_ids.retain(|id| id != &order.id);
            st.order.updated_ts_ns = ts_ns;
            if let AlgoParams::Iceberg {
                replenish_delay_ms, ..
            } = st.order.params
            {
                if order.status == OrderStatus::Filled && st.order.remaining_qty > EPS_QTY {
                    st.next_replenish_ts_ns =
                        ts_ns.saturating_add((replenish_delay_ms as i64).saturating_mul(NS_PER_MS));
                } else if matches!(
                    order.status,
                    OrderStatus::RiskRejected | OrderStatus::Cancelled | OrderStatus::Expired
                ) && st.order.status.is_active()
                    && !st.order.native_routed
                    && order.filled_qty <= EPS_QTY
                {
                    // Halt cleanly on unrecoverable child rejection to prevent infinite retry loops.
                    if order.status == OrderStatus::RiskRejected {
                        st.order.status = ParentAlgoStatus::RiskHalted;
                        st.order.reject_reason = order.reject_reason.clone();
                    }
                }
            }
            if st.order.status.is_active() && st.order.remaining_qty <= EPS_QTY {
                st.order.status = ParentAlgoStatus::Completed;
            }
        }
    }

    /// Cancels a specific parent algo order and returns all active child order IDs to cancel.
    pub fn cancel_algo(&mut self, parent_id: &str, ts_ns: TimestampNs) -> Vec<String> {
        let Some(st) = self.algos.get_mut(parent_id) else {
            return Vec::new();
        };
        if !st.order.status.is_active() {
            return Vec::new();
        }
        st.order.status = ParentAlgoStatus::Cancelled;
        st.order.updated_ts_ns = ts_ns;
        std::mem::take(&mut st.order.active_child_order_ids)
    }

    /// Atomically halts ALL active/paused parent algo orders (`RiskHalted`) BEFORE returning
    /// resting child order IDs so zero subsequent child slices leak during emergency flattening.
    pub fn abort_all(&mut self, ts_ns: TimestampNs, reason: &str) -> Vec<String> {
        let mut to_cancel = Vec::new();
        for st in self.algos.values_mut() {
            if st.order.status.is_active() {
                st.order.status = ParentAlgoStatus::RiskHalted;
                st.order.reject_reason = Some(reason.to_string());
                st.order.updated_ts_ns = ts_ns;
                to_cancel.extend(std::mem::take(&mut st.order.active_child_order_ids));
            }
        }
        to_cancel
    }

    /// Exports one parent algo state (including exact RNG word position) for WAL persistence.
    pub fn export_algo(&self, parent_id: &str) -> Option<ManagedAlgoSnapshot> {
        self.algos.get(parent_id).map(|s| s.to_snapshot())
    }

    /// Exports all active and completed parent algo states for SQLite WAL crash recovery.
    pub fn export_state(&self) -> ExecAlgoSchedulerState {
        ExecAlgoSchedulerState {
            algos: self
                .algos
                .iter()
                .map(|(k, v)| (k.clone(), v.to_snapshot()))
                .collect(),
            order_to_parent: self.order_to_parent.clone(),
            pending_self_fill_vol: self.pending_self_fill_vol.clone(),
            next_seq: self.next_seq,
        }
    }

    /// Restores persisted parent algo schedules and exact RNG cursors after restart.
    pub fn restore_state(&mut self, state: ExecAlgoSchedulerState) {
        self.algos = state
            .algos
            .into_iter()
            .map(|(k, snap)| (k, ManagedAlgoState::from_snapshot(snap)))
            .collect();
        self.order_to_parent = state.order_to_parent;
        self.pending_self_fill_vol = state.pending_self_fill_vol;
        self.next_seq = state.next_seq.max(1);
    }

    #[cfg(test)]
    fn seed_for(&self, parent_id: &str) -> Option<u64> {
        self.algos.get(parent_id).map(|s| s.seed)
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ScheduleBucketSnapshot {
    pub due_ts_ns: TimestampNs,
    pub target_cum_qty: f64,
    pub dispatched: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ManagedAlgoSnapshot {
    pub order: ParentAlgoOrder,
    pub seed: u64,
    #[serde(default)]
    pub rng_word_pos: u128,
    #[serde(default)]
    pub schedule: Vec<ScheduleBucketSnapshot>,
    #[serde(default)]
    pub pending_pov_ext_vol: f64,
    #[serde(default)]
    pub next_replenish_ts_ns: TimestampNs,
    #[serde(default)]
    pub cum_exec_notional: f64,
    #[serde(default)]
    pub cum_exec_qty: f64,
    #[serde(default)]
    pub cum_mkt_notional: f64,
    #[serde(default)]
    pub cum_mkt_vol: f64,
    #[serde(default)]
    pub last_urgency_override: Option<ChildUrgency>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ExecAlgoSchedulerState {
    #[serde(default)]
    pub algos: BTreeMap<String, ManagedAlgoSnapshot>,
    #[serde(default)]
    pub order_to_parent: HashMap<String, String>,
    #[serde(default)]
    pub pending_self_fill_vol: HashMap<String, f64>,
    #[serde(default)]
    pub next_seq: u64,
}

impl ManagedAlgoState {
    fn empty(order: ParentAlgoOrder, seed: u64) -> Self {
        Self {
            order,
            seed,
            rng: ChaCha8Rng::seed_from_u64(seed),
            schedule: Vec::new(),
            pending_pov_ext_vol: 0.0,
            next_replenish_ts_ns: 0,
            cum_exec_notional: 0.0,
            cum_exec_qty: 0.0,
            cum_mkt_notional: 0.0,
            cum_mkt_vol: 0.0,
            last_urgency_override: None,
        }
    }

    fn to_snapshot(&self) -> ManagedAlgoSnapshot {
        ManagedAlgoSnapshot {
            order: self.order.clone(),
            seed: self.seed,
            rng_word_pos: self.rng.get_word_pos(),
            schedule: self
                .schedule
                .iter()
                .map(|b| ScheduleBucketSnapshot {
                    due_ts_ns: b.due_ts_ns,
                    target_cum_qty: b.target_cum_qty,
                    dispatched: b.dispatched,
                })
                .collect(),
            pending_pov_ext_vol: self.pending_pov_ext_vol,
            next_replenish_ts_ns: self.next_replenish_ts_ns,
            cum_exec_notional: self.cum_exec_notional,
            cum_exec_qty: self.cum_exec_qty,
            cum_mkt_notional: self.cum_mkt_notional,
            cum_mkt_vol: self.cum_mkt_vol,
            last_urgency_override: self.last_urgency_override,
        }
    }

    fn from_snapshot(snap: ManagedAlgoSnapshot) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(snap.seed);
        rng.set_word_pos(snap.rng_word_pos);
        Self {
            order: snap.order,
            seed: snap.seed,
            rng,
            schedule: snap
                .schedule
                .into_iter()
                .map(|b| ScheduleBucket {
                    due_ts_ns: b.due_ts_ns,
                    target_cum_qty: b.target_cum_qty,
                    dispatched: b.dispatched,
                })
                .collect(),
            pending_pov_ext_vol: snap.pending_pov_ext_vol,
            next_replenish_ts_ns: snap.next_replenish_ts_ns,
            cum_exec_notional: snap.cum_exec_notional,
            cum_exec_qty: snap.cum_exec_qty,
            cum_mkt_notional: snap.cum_mkt_notional,
            cum_mkt_vol: snap.cum_mkt_vol,
            last_urgency_override: snap.last_urgency_override,
        }
    }
}

fn stable_hash_seed(parent_id: &str, ts_ns: TimestampNs) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ (ts_ns as u64);
    for b in parent_id.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn compute_mid(ref_price: f64, bid_ask: Option<(f64, f64)>) -> f64 {
    if let Some((b, a)) = bid_ask {
        if b > 0.0 && a > 0.0 && a >= b {
            return (b + a) * 0.5;
        }
    }
    ref_price.max(0.0)
}

pub fn format_algo_tag(parent_id: &str, base_tag: &str, slice_label: &str) -> String {
    if base_tag.trim().is_empty() {
        format!("algo:{parent_id}:{slice_label}")
    } else {
        format!("algo:{parent_id}:{slice_label}|{}", base_tag.trim())
    }
}

pub fn parse_algo_parent_from_tag(tag: &str) -> Option<String> {
    let rest = tag.strip_prefix("algo:")?;
    let parent_id = rest.split(':').next()?;
    if parent_id.is_empty() {
        None
    } else {
        Some(parent_id.to_string())
    }
}

fn build_schedule(
    params: &AlgoParams,
    start_ts_ns: TimestampNs,
    total_qty: f64,
    rng: &mut ChaCha8Rng,
    symbol: &str,
    history: Option<&HistoryBuffer>,
) -> (Vec<ScheduleBucket>, i64) {
    match params {
        AlgoParams::Twap {
            duration_secs,
            slice_count,
            jitter_pct,
            ..
        } => {
            let n = (*slice_count).clamp(1, 500);
            let dur_ns = (*duration_secs as i64).max(0).saturating_mul(NS_PER_SEC);
            let jitter = jitter_pct.clamp(0.0, 0.35);
            let mut buckets = Vec::with_capacity(n);
            let step = if n > 1 {
                dur_ns / (n - 1).max(1) as i64
            } else {
                0
            };
            let mut prev_ts = start_ts_ns;
            for i in 0..n {
                let due = if i == 0 || dur_ns == 0 {
                    start_ts_ns
                } else if i + 1 == n {
                    (start_ts_ns + dur_ns).max(prev_ts)
                } else {
                    let base = start_ts_ns + step * i as i64;
                    let max_j = (step as f64 * jitter) as i64;
                    let delta = if max_j > 0 {
                        rng.gen_range(-max_j..=max_j)
                    } else {
                        0
                    };
                    (base + delta).clamp(prev_ts, start_ts_ns + dur_ns)
                };
                prev_ts = due;
                let cum_target = total_qty * ((i + 1) as f64 / n as f64);
                buckets.push(ScheduleBucket {
                    due_ts_ns: due,
                    target_cum_qty: cum_target,
                    dispatched: false,
                });
            }
            (buckets, dur_ns)
        }
        AlgoParams::Vwap {
            duration_secs,
            bucket_count,
            profile,
            ..
        } => {
            let n = (*bucket_count).clamp(1, 500);
            let dur_ns = (*duration_secs as i64).max(0).saturating_mul(NS_PER_SEC);
            let weights = match profile {
                VolumeProfileMode::UniformFallback => vec![1.0; n],
                VolumeProfileMode::HistoricalIntradayCurve => {
                    learn_intraday_volume_curve(symbol, n, history)
                }
            };
            let w_sum: f64 = weights.iter().sum::<f64>().max(1e-12);
            let step = if n > 1 {
                dur_ns / (n - 1).max(1) as i64
            } else {
                0
            };
            let mut cum = 0.0;
            let mut buckets = Vec::with_capacity(n);
            for (i, w) in weights.into_iter().enumerate() {
                cum += w / w_sum;
                let due = if i == 0 || dur_ns == 0 {
                    start_ts_ns
                } else if i + 1 == n {
                    start_ts_ns + dur_ns
                } else {
                    start_ts_ns + step * i as i64
                };
                buckets.push(ScheduleBucket {
                    due_ts_ns: due,
                    target_cum_qty: (total_qty * cum).min(total_qty),
                    dispatched: false,
                });
            }
            if let Some(last) = buckets.last_mut() {
                last.target_cum_qty = total_qty;
            }
            (buckets, dur_ns)
        }
        AlgoParams::ImplementationShortfall {
            duration_secs,
            slice_count,
            risk_aversion,
            temp_impact_bps,
            volatility_ann,
            ..
        } => {
            let n = (*slice_count).clamp(1, 500);
            let dur_secs = (*duration_secs as f64).max(0.0);
            let dur_ns = (*duration_secs as i64).max(0).saturating_mul(NS_PER_SEC);
            let sigma_ann = volatility_ann
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or_else(|| estimate_annualized_vol_from_history(symbol, history))
                .clamp(1e-4, 5.0);
            // Express both return variance and temporary impact in consistent daily time units
            // (`T_day = 6.5h * 3600s = 23,400s`) so `kappa * dur_secs` is strictly dimensionless:
            // `sigma_daily^2 = sigma_ann^2 / 252`, `kappa = (1 / T_day) * sqrt(lambda * sigma_daily^2 / eta_frac)`.
            const TRADING_DAY_SECS: f64 = 6.5 * 3_600.0;
            let sigma_daily_sq = (sigma_ann * sigma_ann) / 252.0;
            let eta_frac = (temp_impact_bps.max(1e-4)) * 1e-4;
            let lambda = risk_aversion.max(0.0);
            // Almgren-Chriss urgency rate kappa = sqrt(lambda * sigma^2 / eta) in [1/sec]
            let kappa = if lambda > 0.0 && dur_secs > 0.0 {
                (lambda * sigma_daily_sq / eta_frac).sqrt() / TRADING_DAY_SECS
            } else {
                0.0
            };
            // Clamp dimensionless kappa * T to prevent f64::sinh overflow on extreme risk_aversion.
            let kappa_t = (kappa * dur_secs).clamp(0.0, 50.0);
            let step = if n > 1 {
                dur_ns / (n - 1).max(1) as i64
            } else {
                0
            };
            let mut buckets = Vec::with_capacity(n);
            for i in 0..n {
                let due = if i == 0 || dur_ns == 0 {
                    start_ts_ns
                } else if i + 1 == n {
                    start_ts_ns + dur_ns
                } else {
                    start_ts_ns + step * i as i64
                };
                // Remaining fraction after slice i: s_rem = 1 - (i + 1) / N in [0, 1).
                let s_rem = 1.0 - ((i + 1) as f64 / n as f64);
                let rem_qty = if i + 1 == n {
                    0.0
                } else if kappa_t < 1e-5 {
                    // Exact L'Hopital / Taylor limit as lambda -> 0+: converges smoothly to TWAP.
                    total_qty * s_rem
                } else {
                    total_qty * ((kappa_t * s_rem).sinh() / kappa_t.sinh())
                };
                let target_cum = (total_qty - rem_qty).clamp(0.0, total_qty);
                buckets.push(ScheduleBucket {
                    due_ts_ns: due,
                    target_cum_qty: target_cum,
                    dispatched: false,
                });
            }
            if let Some(last) = buckets.last_mut() {
                last.target_cum_qty = total_qty;
            }
            (buckets, dur_ns)
        }
        AlgoParams::Pov { .. } | AlgoParams::Iceberg { .. } => (Vec::new(), 0),
    }
}

fn estimate_annualized_vol_from_history(symbol: &str, history: Option<&HistoryBuffer>) -> f64 {
    if let Some(h) = history {
        let bars = h.window(symbol, 64, None);
        if bars.len() >= 4 {
            let mut log_rets = Vec::with_capacity(bars.len() - 1);
            let mut dt_sum_ns = 0_i64;
            let mut dt_cnt = 0_i64;
            for w in bars.windows(2) {
                if w[0].close > 0.0 && w[1].close > 0.0 {
                    log_rets.push((w[1].close / w[0].close).ln());
                    let dt = w[1].ts_ns.saturating_sub(w[0].ts_ns);
                    if dt > 0 {
                        dt_sum_ns = dt_sum_ns.saturating_add(dt);
                        dt_cnt += 1;
                    }
                }
            }
            if log_rets.len() >= 3 {
                let mean = log_rets.iter().sum::<f64>() / log_rets.len() as f64;
                let var = log_rets
                    .iter()
                    .map(|r| {
                        let d = r - mean;
                        d * d
                    })
                    .sum::<f64>()
                    / (log_rets.len() - 1) as f64;
                let avg_dt_secs = if dt_cnt > 0 {
                    ((dt_sum_ns / dt_cnt) as f64 / NS_PER_SEC as f64).max(1.0)
                } else {
                    60.0
                };
                let bars_per_year =
                    ((252.0 * 6.5 * 3600.0) / avg_dt_secs).clamp(252.0, 6_000_000.0);
                let ann = (var * bars_per_year).sqrt();
                if ann.is_finite() && ann > 1e-4 {
                    return ann;
                }
            }
        }
    }
    0.30
}

fn learn_intraday_volume_curve(
    symbol: &str,
    bucket_count: usize,
    history: Option<&HistoryBuffer>,
) -> Vec<f64> {
    if let Some(h) = history {
        let bars = h.window(symbol, 128, None);
        if bars.len() >= bucket_count * 2 {
            let mut sums = vec![0.0_f64; bucket_count];
            let mut counts = vec![0usize; bucket_count];
            for (idx, b) in bars.iter().enumerate() {
                let slot = (idx * bucket_count) / bars.len().max(1);
                if slot < bucket_count && b.volume.is_finite() && b.volume > 0.0 {
                    sums[slot] += b.volume;
                    counts[slot] += 1;
                }
            }
            let avgs: Vec<f64> = sums
                .into_iter()
                .zip(counts)
                .map(|(s, c)| if c > 0 { s / c as f64 } else { 0.0 })
                .collect();
            if avgs.iter().all(|&v| v > 0.0) {
                return avgs;
            }
        }
    }
    // Interpolate default institutional U-shaped curve across `bucket_count`.
    let src = DEFAULT_U_SHAPE;
    (0..bucket_count)
        .map(|i| {
            if bucket_count <= 1 {
                return 1.0;
            }
            let pos = (i as f64 / (bucket_count - 1) as f64) * (src.len() - 1) as f64;
            let lo = pos.floor() as usize;
            let hi = (lo + 1).min(src.len() - 1);
            let frac = pos - lo as f64;
            src[lo] * (1.0 - frac) + src[hi] * frac
        })
        .collect()
}

fn resolve_child_price(
    side: OrderSide,
    mid: f64,
    bid_ask: Option<(f64, f64)>,
    parent_limit: Option<f64>,
    urgency: ChildUrgency,
    prop: &quantlab_core::SymbolProperties,
) -> Option<f64> {
    let raw = match urgency {
        ChildUrgency::AggressiveCrossOnLag => {
            return parent_limit.map(|p| prop.quantize_price_nearest(p))
        }
        ChildUrgency::PassivePostOnly => {
            let touch = bid_ask
                .map(|(b, a)| match side {
                    OrderSide::Buy => b,
                    OrderSide::Sell => a,
                })
                .filter(|&p| p > 0.0)
                .unwrap_or(mid);
            prop.quantize_passive_quote_price(touch, side)
        }
        ChildUrgency::MidpointOrTouchPeg => {
            let px = if let Some((b, a)) = bid_ask {
                if b > 0.0 && a > 0.0 && a >= b {
                    (b + a) * 0.5
                } else {
                    mid
                }
            } else {
                mid
            };
            prop.quantize_price_nearest(px)
        }
    };
    let bounded = match (parent_limit, side) {
        (Some(lim), OrderSide::Buy) => raw.min(lim),
        (Some(lim), OrderSide::Sell) => raw.max(lim),
        (None, _) => raw,
    };
    if bounded > 0.0 && bounded.is_finite() {
        Some(prop.quantize_price_nearest(bounded))
    } else {
        None
    }
}

fn maybe_emit_child(
    st: &mut ManagedAlgoState,
    ts_ns: TimestampNs,
    mid: f64,
    bid_ask: Option<(f64, f64)>,
    micro: Option<&MicrostructureSnapshot>,
    prop: &quantlab_core::SymbolProperties,
) -> Option<OrderRequest> {
    if !st.order.status.is_active() || st.order.remaining_qty <= EPS_QTY || st.order.native_routed {
        return None;
    }
    let side = st.order.side;
    let remaining = st.order.remaining_qty;
    let filled = st.order.filled_qty;
    let total = st.order.total_quantity;
    let parent_id = st.order.parent_id.clone();

    let (raw_qty, urgency, post_only, label) = match st.order.params.clone() {
        AlgoParams::Twap { urgency, .. } => {
            let mut due_target = None;
            for b in &mut st.schedule {
                if !b.dispatched && ts_ns >= b.due_ts_ns {
                    b.dispatched = true;
                    due_target = Some(b.target_cum_qty);
                }
            }
            let target_cum = due_target?;
            let q = (target_cum - filled).max(0.0).min(remaining);
            let effective_urg = if urgency == ChildUrgency::AggressiveCrossOnLag
                && filled + q < target_cum * 0.99
            {
                ChildUrgency::AggressiveCrossOnLag
            } else {
                urgency
            };
            (
                q,
                effective_urg,
                effective_urg == ChildUrgency::PassivePostOnly,
                "twap",
            )
        }
        AlgoParams::Vwap {
            microstructure_tilt,
            max_lag_pct,
            ..
        } => {
            let mut due_target = None;
            for b in &mut st.schedule {
                if !b.dispatched && ts_ns >= b.due_ts_ns {
                    b.dispatched = true;
                    due_target = Some(b.target_cum_qty);
                }
            }
            // Also detect adverse microstructure spikes for early crossing when tilted.
            let toxic_spike = microstructure_tilt
                && micro.is_some_and(|m| {
                    let adverse_ofi = match side {
                        OrderSide::Buy => m.ofi_zscore > 2.0,
                        OrderSide::Sell => m.ofi_zscore < -2.0,
                    };
                    m.vpin > 0.65 || adverse_ofi
                });
            let target_cum = match due_target {
                Some(t) => t,
                None => {
                    // Check if behind schedule by more than `max_lag_pct` or toxic spike triggers catch-up.
                    let expected = st
                        .schedule
                        .iter()
                        .filter(|b| b.dispatched)
                        .map(|b| b.target_cum_qty)
                        .fold(0.0_f64, f64::max);
                    let lag_frac = (expected - filled) / total.max(1e-12);
                    if (lag_frac > max_lag_pct.max(0.05) || (toxic_spike && lag_frac > 0.02))
                        && st.order.active_child_order_ids.is_empty()
                    {
                        expected
                    } else {
                        return None;
                    }
                }
            };
            let q = (target_cum - filled).max(0.0).min(remaining);
            let urg = if toxic_spike {
                st.last_urgency_override = Some(ChildUrgency::AggressiveCrossOnLag);
                ChildUrgency::AggressiveCrossOnLag
            } else {
                st.last_urgency_override = None;
                ChildUrgency::MidpointOrTouchPeg
            };
            (
                q,
                urg,
                false,
                if toxic_spike { "vwap-tilt" } else { "vwap" },
            )
        }
        AlgoParams::Pov {
            participation_rate,
            min_child_qty,
            max_child_qty,
        } => {
            let rate = participation_rate.clamp(0.001, 0.50);
            let mut desired = st.pending_pov_ext_vol * rate;
            if desired <= EPS_QTY {
                return None;
            }
            if max_child_qty > 0.0 {
                desired = desired.min(max_child_qty);
            }
            if desired < min_child_qty && remaining > min_child_qty {
                return None;
            }
            st.pending_pov_ext_vol = 0.0;
            (
                desired.min(remaining),
                ChildUrgency::MidpointOrTouchPeg,
                false,
                "pov",
            )
        }
        AlgoParams::Iceberg {
            display_qty,
            display_variance_pct,
            post_only,
            ..
        } => {
            // Replenish ONLY after prior child fills/completes and delay has elapsed.
            if !st.order.active_child_order_ids.is_empty() || ts_ns < st.next_replenish_ts_ns {
                return None;
            }
            let var = display_variance_pct.clamp(0.0, 0.25);
            let jitter_mult = if var > 0.0 {
                st.rng.gen_range((1.0 - var)..=(1.0 + var))
            } else {
                1.0
            };
            let q = (display_qty * jitter_mult)
                .max(prop.lot_size)
                .min(remaining);
            let urg = if post_only {
                ChildUrgency::PassivePostOnly
            } else {
                ChildUrgency::MidpointOrTouchPeg
            };
            (q, urg, post_only, "iceberg")
        }
        AlgoParams::ImplementationShortfall {
            adaptive_recompute,
            perm_impact_bps,
            temp_impact_bps,
            ..
        } => {
            let mut due_target = None;
            let mut is_final_bucket = false;
            let n_buckets = st.schedule.len();
            for (idx, b) in st.schedule.iter_mut().enumerate() {
                if !b.dispatched && ts_ns >= b.due_ts_ns {
                    b.dispatched = true;
                    due_target = Some(b.target_cum_qty);
                    if idx + 1 == n_buckets {
                        is_final_bucket = true;
                    }
                }
            }
            let base_target = due_target?;
            let arrival = st.order.arrival_mid_price;
            let dir = match side {
                OrderSide::Buy => 1.0,
                OrderSide::Sell => -1.0,
            };
            let signed_drift = if arrival > 0.0 && mid > 0.0 {
                dir * ((mid - arrival) / arrival)
            } else {
                0.0
            };
            let (target_cum, urg, post_only_flag, lbl) = if is_final_bucket {
                (total, ChildUrgency::MidpointOrTouchPeg, false, "is-final")
            } else if adaptive_recompute {
                // Incorporate permanent-to-temporary impact ratio and real-time adverse/favorable drift.
                let perm_tilt =
                    (perm_impact_bps.max(0.0) / temp_impact_bps.max(1.0)).clamp(0.0, 0.5);
                let drift_scale = (signed_drift * 40.0 + perm_tilt * 0.05).clamp(-0.25, 0.45);
                let base_inc = (base_target - filled).max(0.0);
                let tilted_target = (filled + base_inc * (1.0 + drift_scale)).clamp(0.0, total);
                let toxic = micro.is_some_and(|m| m.vpin > 0.65);
                if signed_drift > 0.0015 || toxic {
                    st.last_urgency_override = Some(ChildUrgency::AggressiveCrossOnLag);
                    (
                        tilted_target,
                        ChildUrgency::AggressiveCrossOnLag,
                        false,
                        "is-accel",
                    )
                } else if signed_drift < -0.0015 {
                    st.last_urgency_override = Some(ChildUrgency::PassivePostOnly);
                    (
                        tilted_target,
                        ChildUrgency::PassivePostOnly,
                        true,
                        "is-passive",
                    )
                } else {
                    st.last_urgency_override = None;
                    (tilted_target, ChildUrgency::MidpointOrTouchPeg, false, "is")
                }
            } else {
                (base_target, ChildUrgency::MidpointOrTouchPeg, false, "is")
            };
            let q = (target_cum - filled).max(0.0).min(remaining);
            (q, urg, post_only_flag, lbl)
        }
    };

    // Tier-2 Child Quantization against SymbolProperties (`lot_size`, `tick_size`, `min_notional`).
    let q_child = {
        let rounded = prop.quantize_qty_toward_zero(raw_qty);
        if rounded <= EPS_QTY && remaining > EPS_QTY && remaining >= prop.min_order_qty {
            remaining.min(prop.lot_size.max(raw_qty))
        } else {
            rounded
        }
    }
    .min(remaining);

    if q_child <= EPS_QTY || (q_child < prop.min_order_qty && remaining >= prop.min_order_qty) {
        return None;
    }
    let notional = q_child * mid * prop.contract_multiplier * prop.fx_rate_to_base;
    if prop.min_notional > 0.0
        && notional + 1e-6 < prop.min_notional
        && remaining * mid * prop.contract_multiplier * prop.fx_rate_to_base >= prop.min_notional
    {
        return None;
    }

    let limit_px = resolve_child_price(side, mid, bid_ask, st.order.limit_price, urgency, prop);
    let mut req = OrderRequest::simple(
        st.order.symbol.clone(),
        side,
        if limit_px.is_some() {
            OrderType::Limit
        } else {
            OrderType::Market
        },
        q_child,
    );
    req.limit_price = limit_px;
    req.post_only = post_only && limit_px.is_some();
    req.parent_algo_id = Some(parent_id.clone());
    req.venue = st.order.venue.clone();
    req.tag = format_algo_tag(&parent_id, &st.order.tag, label);
    st.order.updated_ts_ns = ts_ns;
    Some(req)
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{RiskConfig, SymbolProperties};

    fn test_specs() -> SymbolPropertiesRegistry {
        let mut reg = SymbolPropertiesRegistry::new("USD", None);
        reg.upsert(SymbolProperties {
            symbol: "AAPL".into(),
            lot_size: 1.0,
            tick_size: 0.01,
            min_order_qty: 1.0,
            min_notional: 1.0,
            ..SymbolProperties::default()
        });
        reg
    }

    fn test_portfolio(cash: f64) -> PortfolioSnapshot {
        PortfolioSnapshot {
            cash,
            equity: cash,
            free_margin: cash,
            base_currency: "USD".into(),
            ..PortfolioSnapshot::default()
        }
    }

    #[test]
    fn twap_jitter_is_deterministic_and_vwap_follows_u_curve() {
        let specs = test_specs();
        let cfg = ExecutionConfig::default();
        let risk = RiskGate::new(RiskConfig::default(), 1_000_000.0);
        let pf = test_portfolio(1_000_000.0);
        let spec = AlgoOrderSpec {
            parent_id: Some("twap-det".into()),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            total_quantity: 100.0,
            limit_price: None,
            params: AlgoParams::Twap {
                duration_secs: 60,
                slice_count: 5,
                jitter_pct: 0.30,
                urgency: ChildUrgency::MidpointOrTouchPeg,
            },
            seed: Some(42),
            venue: None,
            tag: "test".into(),
        };

        let mut s1 = ExecAlgoScheduler::new();
        let mut s2 = ExecAlgoScheduler::new();
        s1.submit(
            spec.clone(),
            1_000_000_000_000,
            100.0,
            Some((99.95, 100.05)),
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::LocalPaper,
            None,
            &[],
        );
        s2.submit(
            spec,
            1_000_000_000_000,
            100.0,
            Some((99.95, 100.05)),
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::LocalPaper,
            None,
            &[],
        );
        assert_eq!(s1.seed_for("twap-det"), Some(42));
        let t1: Vec<i64> = s1.algos["twap-det"]
            .schedule
            .iter()
            .map(|b| b.due_ts_ns)
            .collect();
        let t2: Vec<i64> = s2.algos["twap-det"]
            .schedule
            .iter()
            .map(|b| b.due_ts_ns)
            .collect();
        assert_eq!(t1, t2);
        for w in t1.windows(2) {
            assert!(w[1] >= w[0], "TWAP schedule must stay monotonic");
        }

        // U-shaped VWAP bucket weights: open & close slices exceed midday slice.
        let mut sv = ExecAlgoScheduler::new();
        sv.submit(
            AlgoOrderSpec {
                parent_id: Some("vwap-u".into()),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                total_quantity: 500.0,
                limit_price: None,
                params: AlgoParams::Vwap {
                    duration_secs: 3600,
                    bucket_count: 5,
                    profile: VolumeProfileMode::HistoricalIntradayCurve,
                    microstructure_tilt: true,
                    max_lag_pct: 0.2,
                },
                seed: Some(7),
                venue: None,
                tag: "".into(),
            },
            0,
            100.0,
            None,
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::LocalPaper,
            None,
            &[],
        );
        let sched = &sv.algos["vwap-u"].schedule;
        let q0 = sched[0].target_cum_qty;
        let q_mid = sched[2].target_cum_qty - sched[1].target_cum_qty;
        let q_last = sched[4].target_cum_qty - sched[3].target_cum_qty;
        assert!(
            q0 > q_mid && q_last > q_mid,
            "Expected U-shaped curve: {q0}, {q_mid}, {q_last}"
        );

        // Microstructure tilt crosses aggressively when VPIN spikes.
        let toxic = MicrostructureSnapshot {
            vpin: 0.85,
            ofi_zscore: 3.1,
            ..MicrostructureSnapshot::default()
        };
        let (children, _) = sv.on_market_event(
            900 * NS_PER_SEC,
            "AAPL",
            100.0,
            Some((99.95, 100.05)),
            1000.0,
            Some(&toxic),
            &risk,
            &specs,
        );
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].1.order_type, OrderType::Market);
        assert!(children[0].1.tag.contains("vwap-tilt"));
    }

    #[test]
    fn pov_excludes_self_volume_and_prevents_feedback_loop() {
        let specs = test_specs();
        let cfg = ExecutionConfig::default();
        let risk = RiskGate::new(RiskConfig::default(), 1_000_000.0);
        let pf = test_portfolio(1_000_000.0);
        let mut s = ExecAlgoScheduler::new();
        let (_, init, _) = s.submit(
            AlgoOrderSpec {
                parent_id: Some("pov-1".into()),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                total_quantity: 500.0,
                limit_price: None,
                params: AlgoParams::Pov {
                    participation_rate: 0.20,
                    min_child_qty: 1.0,
                    max_child_qty: 100.0,
                },
                seed: Some(1),
                venue: None,
                tag: "".into(),
            },
            0,
            100.0,
            None,
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::LocalPaper,
            None,
            &[],
        );
        assert!(init.is_empty());

        // Strategy fills 100 shares on its own child; next event shows 100 shares total market volume.
        s.register_child_order("pov-1", "ord-seed");
        s.on_child_fill("ord-seed", Some("pov-1"), 100.0, 100.0, 0.5, 100);
        let (emitted, _) = s.on_market_event(200, "AAPL", 100.0, None, 100.0, None, &risk, &specs);
        assert!(
            emitted.is_empty(),
            "POV must subtract self fill volume so 100% self-generated volume triggers zero new orders"
        );

        // Next event with 250 external shares -> 20% = 50 shares.
        let (emitted2, _) = s.on_market_event(300, "AAPL", 100.0, None, 250.0, None, &risk, &specs);
        assert_eq!(emitted2.len(), 1);
        assert!((emitted2[0].1.quantity - 50.0).abs() < 1e-6);
    }

    #[test]
    fn synthetic_iceberg_replenishes_only_after_fill_and_respects_native_routing() {
        let specs = test_specs();
        let cfg = ExecutionConfig::default();
        let risk = RiskGate::new(RiskConfig::default(), 1_000_000.0);
        let pf = test_portfolio(1_000_000.0);

        // Native routing on Binance Spot passes `display_qty` directly.
        let mut s_native = ExecAlgoScheduler::new();
        let (p_nat, c_nat, w_nat) = s_native.submit(
            AlgoOrderSpec {
                parent_id: Some("ice-nat".into()),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                total_quantity: 100.0,
                limit_price: Some(100.0),
                params: AlgoParams::Iceberg {
                    display_qty: 25.0,
                    display_variance_pct: 0.0,
                    post_only: true,
                    replenish_delay_ms: 0,
                    prefer_venue_native: true,
                },
                seed: Some(9),
                venue: None,
                tag: "".into(),
            },
            1_000,
            100.0,
            Some((99.98, 100.02)),
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::BinanceSpotTestnet,
            None,
            &[],
        );
        assert!(p_nat.native_routed);
        assert!(w_nat.is_none());
        assert_eq!(c_nat.len(), 1);
        assert!((c_nat[0].quantity - 100.0).abs() < 1e-6);
        assert_eq!(c_nat[0].display_qty, Some(25.0));

        // Alpaca falls back seamlessly to synthetic post-fill replenishment.
        let mut s_syn = ExecAlgoScheduler::new();
        let (p_syn, c_syn, w_syn) = s_syn.submit(
            AlgoOrderSpec {
                parent_id: Some("ice-syn".into()),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                total_quantity: 100.0,
                limit_price: Some(100.0),
                params: AlgoParams::Iceberg {
                    display_qty: 25.0,
                    display_variance_pct: 0.0,
                    post_only: true,
                    replenish_delay_ms: 50,
                    prefer_venue_native: true,
                },
                seed: Some(9),
                venue: None,
                tag: "".into(),
            },
            0,
            100.0,
            Some((99.98, 100.02)),
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::AlpacaPaper,
            None,
            &[],
        );
        assert!(!p_syn.native_routed);
        assert!(w_syn.is_some());
        assert_eq!(c_syn.len(), 1);
        assert!((c_syn[0].quantity - 25.0).abs() < 1e-6);
        s_syn.register_child_order("ice-syn", "c-1");

        // While c-1 is still active, no second slice may be emitted.
        let (mid_emit, _) = s_syn.on_timer(
            100 * NS_PER_MS,
            &HashMap::from([("AAPL".into(), 100.0)]),
            &HashMap::new(),
            &risk,
            &specs,
        );
        assert!(mid_emit.is_empty());

        // Fill c-1 at t = 100 ms -> delay is 50 ms, so at 120 ms wait, at 150 ms replenish.
        s_syn.on_child_fill("c-1", Some("ice-syn"), 25.0, 99.98, 0.1, 100 * NS_PER_MS);
        s_syn.on_child_order_update(
            &Order {
                id: "c-1".into(),
                client_order_id: "c-1".into(),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                order_type: OrderType::Limit,
                quantity: 25.0,
                filled_qty: 25.0,
                avg_fill_price: 99.98,
                limit_price: Some(99.98),
                stop_price: None,
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: None,
                time_in_force: TimeInForce::Gtc,
                post_only: true,
                queue_ahead_qty: 0.0,
                effective_ts_ns: 0,
                pending_cancel_ts_ns: None,
                parent_algo_id: Some("ice-syn".into()),
                extended_hours: false,
                status: OrderStatus::Filled,
                fee: 0.1,
                slippage: 0.0,
                created_ts_ns: 0,
                updated_ts_ns: 100 * NS_PER_MS,
                reject_reason: None,
                tag: "algo:ice-syn:iceberg".into(),
            },
            100 * NS_PER_MS,
        );
        let (early, _) = s_syn.on_timer(
            120 * NS_PER_MS,
            &HashMap::from([("AAPL".into(), 100.0)]),
            &HashMap::new(),
            &risk,
            &specs,
        );
        assert!(early.is_empty());
        let (repl, _) = s_syn.on_timer(
            150 * NS_PER_MS,
            &HashMap::from([("AAPL".into(), 100.0)]),
            &HashMap::new(),
            &risk,
            &specs,
        );
        assert_eq!(repl.len(), 1);
        assert!((repl[0].1.quantity - 25.0).abs() < 1e-6);
    }

    #[test]
    fn two_tier_risk_gate_rejects_oversized_parent_and_abort_all_stops_leaks() {
        let specs = test_specs();
        let cfg = ExecutionConfig::default();
        let mut risk = RiskGate::new(
            RiskConfig {
                max_order_notional: 5_000.0,
                ..RiskConfig::default()
            },
            1_000_000.0,
        );
        let pf = test_portfolio(1_000_000.0);
        let mut s = ExecAlgoScheduler::new();

        // Parent is $10,000 (> $5,000 cap) even though each of 10 slices would only be $1,000.
        let (p_rej, c_rej, _) = s.submit(
            AlgoOrderSpec {
                parent_id: Some("big-twap".into()),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                total_quantity: 100.0,
                limit_price: None,
                params: AlgoParams::Twap {
                    duration_secs: 60,
                    slice_count: 10,
                    jitter_pct: 0.0,
                    urgency: ChildUrgency::MidpointOrTouchPeg,
                },
                seed: Some(1),
                venue: None,
                tag: "".into(),
            },
            0,
            100.0,
            None,
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::LocalPaper,
            None,
            &[],
        );
        assert_eq!(p_rej.status, ParentAlgoStatus::RiskHalted);
        assert!(c_rej.is_empty());

        // Smaller parent admitted, then kill switch fires mid-TWAP.
        let (p_ok, c_ok, _) = s.submit(
            AlgoOrderSpec {
                parent_id: Some("small-twap".into()),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                total_quantity: 40.0,
                limit_price: None,
                params: AlgoParams::Twap {
                    duration_secs: 60,
                    slice_count: 4,
                    jitter_pct: 0.0,
                    urgency: ChildUrgency::MidpointOrTouchPeg,
                },
                seed: Some(1),
                venue: None,
                tag: "".into(),
            },
            0,
            100.0,
            None,
            &pf,
            &risk,
            &cfg,
            &specs,
            ExecutionVenue::LocalPaper,
            None,
            &[],
        );
        assert_eq!(p_ok.status, ParentAlgoStatus::Active);
        assert_eq!(c_ok.len(), 1);
        s.register_child_order("small-twap", "child-1");

        risk.config.kill_switch_active = true;
        let (emitted, cancelled) = s.on_timer(
            60 * NS_PER_SEC,
            &HashMap::from([("AAPL".into(), 100.0)]),
            &HashMap::new(),
            &risk,
            &specs,
        );
        assert!(emitted.is_empty());
        assert_eq!(cancelled, vec!["child-1".to_string()]);
        assert_eq!(
            s.get("small-twap").unwrap().status,
            ParentAlgoStatus::RiskHalted
        );
    }

    #[test]
    fn almgren_chriss_is_front_loads_monotonically_converges_to_twap_and_adapts_on_drift() {
        let risk = RiskGate::new(
            RiskConfig {
                max_order_notional: 5_000_000.0,
                max_position_weight: 1.0,
                max_orders_per_sec: 1_000,
                max_orders_per_min: 10_000,
                ..RiskConfig::default()
            },
            1_000_000.0,
        );
        let pf = test_portfolio(1_000_000.0);
        let cfg = ExecutionConfig::default();
        let specs = test_specs();

        let first_slice_qty =
            |lambda: f64, vol: Option<f64>, hist: Option<&HistoryBuffer>| -> f64 {
                let mut s = ExecAlgoScheduler::new();
                let (_p, children, warn) = s.submit(
                    AlgoOrderSpec {
                        parent_id: None,
                        symbol: "AAPL".into(),
                        side: OrderSide::Buy,
                        total_quantity: 1_000.0,
                        limit_price: None,
                        params: AlgoParams::ImplementationShortfall {
                            duration_secs: 14_400,
                            slice_count: 5,
                            risk_aversion: lambda,
                            temp_impact_bps: 10.0,
                            perm_impact_bps: 2.0,
                            volatility_ann: vol,
                            adaptive_recompute: false,
                        },
                        seed: Some(7),
                        venue: None,
                        tag: "ac-is".into(),
                    },
                    0,
                    100.0,
                    Some((99.98, 100.02)),
                    &pf,
                    &risk,
                    &cfg,
                    &specs,
                    ExecutionVenue::LocalPaper,
                    hist,
                    &[],
                );
                assert!(warn.is_none(), "unexpected warning: {warn:?}");
                assert_eq!(children.len(), 1);
                children[0].quantity
            };

        // 1. As risk_aversion -> 0+, Almgren-Chriss schedule converges smoothly to uniform TWAP (1000 / 5 = 200).
        let q_twap_limit = first_slice_qty(1e-12, Some(0.30), None);
        assert!(
            (q_twap_limit - 200.0).abs() <= 1.0,
            "expected TWAP limit ~200 shares as lambda -> 0+, got {q_twap_limit}"
        );

        // 2. Increasing risk_aversion (lambda) front-loads execution monotonically.
        let q_low_ra = first_slice_qty(0.5, Some(0.35), None);
        let q_mid_ra = first_slice_qty(5.0, Some(0.35), None);
        let q_high_ra = first_slice_qty(50.0, Some(0.35), None);
        assert!(
            q_low_ra > q_twap_limit && q_mid_ra > q_low_ra && q_high_ra > q_mid_ra,
            "expected monotonic front-loading vs lambda: twap={q_twap_limit}, low={q_low_ra}, mid={q_mid_ra}, high={q_high_ra}"
        );

        // 3. Increasing annualized volatility (sigma) front-loads execution monotonically.
        let q_low_vol = first_slice_qty(5.0, Some(0.15), None);
        let q_high_vol = first_slice_qty(5.0, Some(0.80), None);
        assert!(
            q_high_vol > q_low_vol,
            "expected higher vol to front-load initial slice: low_vol={q_low_vol}, high_vol={q_high_vol}"
        );

        // 4. Auto-estimate volatility from HistoryBuffer when volatility_ann is None.
        let mut hist = HistoryBuffer::new(128);
        for i in 0..40 {
            let osc = if i % 2 == 0 { 1.04 } else { 0.96 };
            let px = 100.0 * osc;
            hist.push_event(&quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
                symbol: "AAPL".into(),
                ts_ns: i * 86_400 * NS_PER_SEC,
                open: px,
                high: px * 1.01,
                low: px * 0.99,
                close: px,
                volume: 100_000.0,
            }));
        }
        let q_hist_vol = first_slice_qty(5.0, None, Some(&hist));
        assert!(
            q_hist_vol > q_low_vol,
            "high-vol HistoryBuffer auto-estimate ({q_hist_vol}) should front-load above 15% vol ({q_low_vol})"
        );

        // 5. Adaptive recompute tilts slice aggressiveness on adverse vs favorable price drift.
        let run_second_slice = |second_px: f64| -> OrderRequest {
            let mut s = ExecAlgoScheduler::new();
            let (p, c0, _) = s.submit(
                AlgoOrderSpec {
                    parent_id: Some("is-adapt".into()),
                    symbol: "AAPL".into(),
                    side: OrderSide::Buy,
                    total_quantity: 1_000.0,
                    limit_price: None,
                    params: AlgoParams::ImplementationShortfall {
                        duration_secs: 400,
                        slice_count: 4,
                        risk_aversion: 2.0,
                        temp_impact_bps: 10.0,
                        perm_impact_bps: 3.0,
                        volatility_ann: Some(0.30),
                        adaptive_recompute: true,
                    },
                    seed: Some(11),
                    venue: Some("alpaca".into()),
                    tag: "adapt".into(),
                },
                0,
                100.0,
                Some((99.95, 100.05)),
                &pf,
                &risk,
                &cfg,
                &specs,
                ExecutionVenue::LocalPaper,
                None,
                &[],
            );
            assert_eq!(c0[0].venue.as_deref(), Some("alpaca"));
            s.register_child_order(&p.parent_id, "c-0");
            s.on_child_fill("c-0", Some(&p.parent_id), c0[0].quantity, 100.0, 0.0, 1_000);
            let mut filled_ord = Order {
                id: "c-0".into(),
                client_order_id: String::new(),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                order_type: OrderType::Limit,
                quantity: c0[0].quantity,
                filled_qty: c0[0].quantity,
                avg_fill_price: 100.0,
                limit_price: Some(100.0),
                stop_price: None,
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: None,
                time_in_force: TimeInForce::Gtc,
                post_only: false,
                queue_ahead_qty: 0.0,
                effective_ts_ns: 0,
                pending_cancel_ts_ns: None,
                parent_algo_id: Some(p.parent_id.clone()),
                extended_hours: false,
                status: OrderStatus::Filled,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: 0,
                updated_ts_ns: 1_000,
                reject_reason: None,
                tag: String::new(),
            };
            filled_ord.status = OrderStatus::Filled;
            s.on_child_order_update(&filled_ord, 1_000);
            let (emitted, _) = s.on_market_event(
                140 * NS_PER_SEC,
                "AAPL",
                second_px,
                Some((second_px - 0.05, second_px + 0.05)),
                5_000.0,
                None,
                &risk,
                &specs,
            );
            assert_eq!(emitted.len(), 1);
            emitted[0].1.clone()
        };

        let adverse_slice = run_second_slice(101.0); // +1% adverse drift for a buyer
        let favorable_slice = run_second_slice(99.0); // -1% favorable drift for a buyer
        assert!(
            adverse_slice.quantity > favorable_slice.quantity,
            "adverse drift should accelerate slice qty ({}) vs favorable drift ({})",
            adverse_slice.quantity,
            favorable_slice.quantity
        );
        assert!(!adverse_slice.post_only);
        assert!(favorable_slice.post_only);
    }
}
