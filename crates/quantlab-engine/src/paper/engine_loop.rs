use parking_lot::RwLock;
use quantlab_core::{
    now_ns, BarConsolidator, ConsolidatorRegistry, ExecutionConfig, Fill, IndicatorRegistry,
    LatencyTracker, LogEntry, MicrostructureRegistry, Order, OrderBookSnapshot, OrderRequest,
    OrderStatus, Resolution, RiskConfig, Tick,
};
use quantlab_runtime::StrategyRuntime;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch};

use crate::adapters::{LiveMarketPacket, MarketFeedSource};
use crate::alerting::AlertDispatcher;
use crate::brokers::{BrokerAdapter, BrokerCredentials};
use crate::exec_algos::ExecAlgoScheduler;
use crate::paper::dispatcher::{record_audit_event, route_broker_order_with_journal};
use crate::paper::journal::{checkpoint_session_with_dedup, LiveSessionJournal, LiveSessionStatus};
use crate::paper::market_mux::{spawn_session_feeds, ExtraVenueFeedSpec, MetaSleeveRuntime};
use crate::paper::reconciler::{
    emit_throttle_alert, push_broker_order_ring, trim_logs, FallbackFillKey, LiveFundingTracker,
    SESSION_CLOCK_SKEW_NS,
};
use crate::paper::types::{
    ObjectStorePersistFn, PaperSessionSnapshot, PaperWsEvent, SessionCommand,
};
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;
use crate::risk::{RiskGate, RiskGateState};

pub struct UnifiedSessionInputs {
    pub session_id: String,
    pub symbol: String,
    pub extra_symbols: Vec<String>,
    pub primary_alias: Option<String>,
    pub extra_feed_specs: Vec<ExtraVenueFeedSpec>,
    pub feed_source: MarketFeedSource,
    pub resolution: Resolution,
    pub schedules: Vec<(usize, String)>,
    pub tick_interval_ms: u64,
    pub start_price: f64,
    pub adapter: Box<dyn BrokerAdapter>,
    pub alpaca_creds: Option<BrokerCredentials>,
    pub ibkr_opt_cfg: Option<crate::ibkr::IbkrConfig>,
    pub capture_option_chain: bool,
    pub option_chain_provider: Option<String>,
    pub option_chain_interval_secs: u64,
    pub option_chain_endpoint_override: Option<String>,
    pub allow_loopback_overrides: bool,
    pub runtime: Box<dyn StrategyRuntime>,
    pub meta_sleeves: Vec<MetaSleeveRuntime>,
    pub dynamic_sleeve_policy: quantlab_core::DynamicSleevePolicy,
    pub indicators: IndicatorRegistry,
    pub consolidators: ConsolidatorRegistry,
    pub primitives: SessionPrimitives,
    pub object_store: HashMap<String, String>,
    pub persist_store: Option<ObjectStorePersistFn>,
    pub portfolio: PortfolioAccountant,
    pub exec_cfg: ExecutionConfig,
    pub risk_cfg: RiskConfig,
    pub initial_risk_state: Option<RiskGateState>,
    pub initial_open_orders: Vec<Order>,
    pub initial_session_start_ts_ns: Option<i64>,
    pub initial_seen_fill_ids: HashSet<String>,
    pub initial_seen_fallback_keys: HashSet<FallbackFillKey>,
    pub algo_scheduler: ExecAlgoScheduler,
    pub logs: Vec<LogEntry>,
    pub shared_snap: Arc<RwLock<PaperSessionSnapshot>>,
    pub archived_ticks: Arc<RwLock<Vec<Tick>>>,
    pub alerts: Option<AlertDispatcher>,
    pub journal: Option<Arc<dyn LiveSessionJournal>>,
    pub journal_config_json: String,
    pub started_at: String,
    pub cmd_rx: mpsc::Receiver<SessionCommand>,
    pub stop_tx: watch::Sender<bool>,
    pub stop_rx: watch::Receiver<bool>,
    pub ws_tx: broadcast::Sender<PaperWsEvent>,
    pub reconcile_interval: Duration,
    pub run_startup_reconcile: bool,
    pub extra_pkt_rx: Option<mpsc::Receiver<LiveMarketPacket>>,
}

pub(super) struct SessionLoopState {
    pub session_id: String,
    pub symbol: String,
    pub resolution: Resolution,
    pub start_price: f64,
    pub adapter: Box<dyn BrokerAdapter>,
    pub runtime: Box<dyn StrategyRuntime>,
    pub meta_sleeves: Vec<MetaSleeveRuntime>,
    pub dynamic_sleeve_policy: quantlab_core::DynamicSleevePolicy,
    pub sleeve_weights: BTreeMap<String, f64>,
    pub vol_regime: quantlab_core::MarketVolRegime,
    pub market_return_series: Vec<f64>,
    pub last_market_avg_px: Option<f64>,
    pub last_sleeve_rebal: Instant,
    pub sleeve_eval_ticks: u64,
    pub prev_carry_utc_day: Option<i64>,
    pub indicators: IndicatorRegistry,
    pub consolidators: ConsolidatorRegistry,
    pub primitives: SessionPrimitives,
    pub object_store: HashMap<String, String>,
    pub persist_store: Option<ObjectStorePersistFn>,
    pub portfolio: PortfolioAccountant,
    pub exec_cfg: ExecutionConfig,
    pub schedules: Vec<(usize, String)>,
    pub logs: Vec<LogEntry>,
    pub archived_ticks: Arc<RwLock<Vec<Tick>>>,
    pub alerts: Option<AlertDispatcher>,
    pub journal: Option<Arc<dyn LiveSessionJournal>>,
    pub algo_scheduler: ExecAlgoScheduler,
    pub auto_hedger: crate::auto_hedger::AutoHedger,
    pub risk: RiskGate,
    pub microstructure: MicrostructureRegistry,
    pub tracker: LatencyTracker,
    pub funding_tracker: LiveFundingTracker,
    pub last_prices: HashMap<String, f64>,
    pub bid_asks: HashMap<String, (f64, f64)>,
    pub primary_consolidators: HashMap<String, BarConsolidator>,
    pub primary_event_count: usize,
    pub ticks_processed: u64,
    pub ws_reconnect_count: u64,
    pub recent_orders: Vec<Order>,
    pub open_orders: BTreeMap<String, Order>,
    pub recent_fills: Vec<Fill>,
    pub seen_fill_ids: HashSet<String>,
    pub seen_fallback_keys: HashSet<FallbackFillKey>,
    pub seen_all_fill_keys: HashSet<FallbackFillKey>,
    pub session_start_ts_ns: i64,
    pub prev_rth_date: Option<chrono::NaiveDate>,
    pub last_reg_t_date: Option<chrono::NaiveDate>,
    pub last_tick: Option<Tick>,
    pub last_book: Option<OrderBookSnapshot>,
    pub latest_option_chains: HashMap<String, Arc<quantlab_core::OptionChainSnapshot>>,
    pub is_local_sim: bool,
    pub last_factor_refresh: Instant,
}

/// Single canonical asynchronous execution & strategy event loop covering
/// `LocalPaper`, `IBKR`, `Binance Spot/USD-M`, `Bybit`, `OKX`, `Deribit`, and `Alpaca`.
pub async fn run_unified_session(mut input: UnifiedSessionInputs) {
    let mut risk = RiskGate::new(input.risk_cfg, input.portfolio.initial_cash);
    if let Some(ref rst) = input.initial_risk_state {
        risk.restore_state(rst);
    }
    input.adapter.set_risk_config(&risk.config);

    let mut open_orders: BTreeMap<String, Order> = BTreeMap::new();
    for o in input.initial_open_orders {
        if o.status.is_open() {
            open_orders.insert(o.id.clone(), o);
        }
    }
    let seen_all_fill_keys = input.initial_seen_fallback_keys.clone();
    let session_start_ts_ns = input
        .initial_session_start_ts_ns
        .filter(|&ts| ts > 0)
        .unwrap_or_else(|| now_ns().saturating_sub(SESSION_CLOCK_SKEW_NS));
    let is_local_sim = input.adapter.is_local_sim();
    let auto_hedger = crate::auto_hedger::AutoHedger::new(input.exec_cfg.auto_hedge.clone());

    let shared_snap = input.shared_snap;
    let journal_config_json = input.journal_config_json;
    let started_at = input.started_at;
    let ws_tx = input.ws_tx;
    let stop_tx = input.stop_tx;
    let stop_rx = input.stop_rx;
    let mut cmd_rx = input.cmd_rx;

    let mut event_poll_timer = tokio::time::interval(Duration::from_millis(25));
    event_poll_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    event_poll_timer.tick().await;

    let mut reconcile_timer =
        tokio::time::interval(input.reconcile_interval.max(Duration::from_millis(20)));
    reconcile_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    reconcile_timer.tick().await;

    let (pkt_tx, mut pkt_rx) = mpsc::channel::<LiveMarketPacket>(256);
    if let Some(ext_rx) = input.extra_pkt_rx.take() {
        pkt_rx = ext_rx;
    } else {
        spawn_session_feeds(
            input.adapter.venue(),
            &input.symbol,
            &input.extra_symbols,
            input.primary_alias,
            input.extra_feed_specs,
            input.feed_source,
            input.start_price,
            input.tick_interval_ms,
            input.alpaca_creds,
            input.ibkr_opt_cfg,
            input.capture_option_chain,
            input.option_chain_provider,
            input.option_chain_interval_secs,
            input.option_chain_endpoint_override,
            input.allow_loopback_overrides,
            pkt_tx,
            &stop_rx,
        );
    }

    let init_sleeve_weights: BTreeMap<String, f64> = input
        .meta_sleeves
        .iter()
        .map(|s| (s.name.clone(), s.weight))
        .collect();

    let mut st = SessionLoopState {
        session_id: input.session_id,
        symbol: input.symbol,
        resolution: input.resolution,
        start_price: input.start_price,
        adapter: input.adapter,
        runtime: input.runtime,
        meta_sleeves: input.meta_sleeves,
        dynamic_sleeve_policy: input.dynamic_sleeve_policy,
        sleeve_weights: init_sleeve_weights,
        vol_regime: quantlab_core::MarketVolRegime::Calm,
        market_return_series: Vec::new(),
        last_market_avg_px: None,
        last_sleeve_rebal: Instant::now(),
        sleeve_eval_ticks: 0,
        prev_carry_utc_day: None,
        indicators: input.indicators,
        consolidators: input.consolidators,
        primitives: input.primitives,
        object_store: input.object_store,
        persist_store: input.persist_store,
        portfolio: input.portfolio,
        exec_cfg: input.exec_cfg,
        schedules: input.schedules,
        logs: input.logs,
        archived_ticks: input.archived_ticks,
        alerts: input.alerts,
        journal: input.journal,
        algo_scheduler: input.algo_scheduler,
        auto_hedger,
        risk,
        microstructure: MicrostructureRegistry::new(),
        tracker: LatencyTracker::new(2048),
        funding_tracker: LiveFundingTracker::default(),
        last_prices: HashMap::new(),
        bid_asks: HashMap::new(),
        primary_consolidators: HashMap::new(),
        primary_event_count: 0,
        ticks_processed: 0,
        ws_reconnect_count: 0,
        recent_orders: Vec::new(),
        open_orders,
        recent_fills: Vec::new(),
        seen_fill_ids: input.initial_seen_fill_ids,
        seen_fallback_keys: input.initial_seen_fallback_keys,
        seen_all_fill_keys,
        session_start_ts_ns,
        prev_rth_date: None,
        last_reg_t_date: None,
        last_tick: None,
        last_book: None,
        latest_option_chains: HashMap::new(),
        is_local_sim,
        last_factor_refresh: Instant::now(),
    };

    if let Some(ref j) = st.journal {
        checkpoint_session_with_dedup(
            j.as_ref(),
            &st.session_id,
            &journal_config_json,
            &started_at,
            LiveSessionStatus::Running,
            &st.portfolio,
            &st.risk,
            &st.open_orders,
            &st.adapter.export_deferred_brackets(),
            &st.algo_scheduler,
            st.session_start_ts_ns,
            &st.seen_fill_ids,
            &st.seen_fallback_keys,
            now_ns(),
        );
    }

    {
        let init_ts = now_ns();
        for sleeve in &st.meta_sleeves {
            let hg = sleeve.primitives.shared_history.read();
            st.risk
                .refresh_factor_context_from_history(&hg, init_ts, None);
        }
        let hg = st.primitives.shared_history.read();
        st.risk
            .refresh_factor_context_from_history(&hg, init_ts, None);
    }

    let mut last_broadcast = Instant::now();
    let mut last_checkpoint = Instant::now();
    let mut first_reconcile_pending = input.run_startup_reconcile;

    loop {
        let mut force_broadcast = false;
        let mut force_checkpoint = false;
        let mut stop_now = false;
        let mut do_reconcile = first_reconcile_pending;
        first_reconcile_pending = false;

        let mut incoming_pkts: Vec<LiveMarketPacket> = Vec::new();

        if !do_reconcile {
            tokio::select! {
                Some(cmd) = cmd_rx.recv() => {
                    force_broadcast = true;
                    force_checkpoint = true;
                    st.handle_command(cmd, &mut do_reconcile, &mut stop_now).await;
                }
                maybe_pkt = pkt_rx.recv(), if !st.adapter.venue().is_ibkr() => {
                    if let Some(pkt) = maybe_pkt {
                        incoming_pkts.push(pkt);
                    } else if !st.is_local_sim {
                        break;
                    }
                }
                _ = event_poll_timer.tick() => {
                    let (b, c) = st.handle_algo_timer().await;
                    force_broadcast |= b;
                    force_checkpoint |= c;
                }
                _ = reconcile_timer.tick() => {
                    do_reconcile = true;
                }
                else => break,
            }
        }

        for pkt in incoming_pkts {
            let (b, c) = st.process_market_packet(pkt).await;
            force_broadcast |= b;
            force_checkpoint |= c;
        }

        let (eb, ec) = st.drain_broker_events().await;
        force_broadcast |= eb;
        force_checkpoint |= ec;

        if do_reconcile {
            let (rb, rc) = st.run_reconcile().await;
            force_broadcast |= rb;
            force_checkpoint |= rc;
        }

        trim_logs(&mut st.logs);

        if force_checkpoint || last_checkpoint.elapsed() >= Duration::from_secs(2) {
            if let Some(ref j) = st.journal {
                last_checkpoint = Instant::now();
                checkpoint_session_with_dedup(
                    j.as_ref(),
                    &st.session_id,
                    &journal_config_json,
                    &started_at,
                    LiveSessionStatus::Running,
                    &st.portfolio,
                    &st.risk,
                    &st.open_orders,
                    &st.adapter.export_deferred_brackets(),
                    &st.algo_scheduler,
                    st.session_start_ts_ns,
                    &st.seen_fill_ids,
                    &st.seen_fallback_keys,
                    now_ns(),
                );
            }
        }

        if stop_now || *stop_rx.borrow() {
            if let Some(ref j) = st.journal {
                checkpoint_session_with_dedup(
                    j.as_ref(),
                    &st.session_id,
                    &journal_config_json,
                    &started_at,
                    LiveSessionStatus::Stopped,
                    &st.portfolio,
                    &st.risk,
                    &st.open_orders,
                    &st.adapter.export_deferred_brackets(),
                    &st.algo_scheduler,
                    st.session_start_ts_ns,
                    &st.seen_fill_ids,
                    &st.seen_fallback_keys,
                    now_ns(),
                );
            }
            let final_transport = st.adapter.order_transport_mode().to_string();
            let final_ws_rtt = st.adapter.ws_order_rtt_us();
            let _ = st.adapter.disconnect().await;
            let _ = stop_tx.send(true);
            for sleeve in &mut st.meta_sleeves {
                let _ = sleeve.runtime.shutdown();
            }
            let mut w = shared_snap.write();
            w.running = false;
            w.broker_connected = false;
            w.order_transport = final_transport.clone();
            w.ws_order_rtt_us = final_ws_rtt;
            w.latency.order_transport = final_transport;
            w.latency.ws_order_rtt_us = final_ws_rtt;
            w.open_orders = st.open_orders.values().cloned().collect();
            w.recent_orders = st.recent_orders.clone();
            w.recent_fills = st.recent_fills.clone();
            w.algo_orders = st.algo_scheduler.snapshot();
            let mut snap_end = st.portfolio.snapshot(now_ns());
            let (v95, v99, cv99, pb) = st
                .risk
                .estimate_portfolio_tail_risk(&snap_end, &st.portfolio.symbols);
            snap_end.var_95_pct = v95;
            snap_end.var_99_pct = v99;
            snap_end.cvar_99_pct = cv99;
            snap_end.portfolio_beta = pb;
            w.drawdown_pct = st.risk.current_drawdown_pct(snap_end.equity);
            w.ws_reconnect_count = st.ws_reconnect_count;
            w.sleeve_weights = st.sleeve_weights.clone();
            w.vol_regime = st.vol_regime;
            w.portfolio = snap_end;
            w.logs = st.logs.clone();
            let _ = ws_tx.send(PaperWsEvent::Snapshot {
                snapshot: w.clone(),
            });
            break;
        }

        if force_broadcast || last_broadcast.elapsed() >= Duration::from_millis(200) {
            last_broadcast = Instant::now();
            let mut snap_now = st.portfolio.snapshot(now_ns());
            let (v95, v99, cv99, pb) = st
                .risk
                .estimate_portfolio_tail_risk(&snap_now, &st.portfolio.symbols);
            snap_now.var_95_pct = v95;
            snap_now.var_99_pct = v99;
            snap_now.cvar_99_pct = cv99;
            snap_now.portfolio_beta = pb;
            let dd_pct = st.risk.current_drawdown_pct(snap_now.equity);
            let transport = st.adapter.order_transport_mode().to_string();
            let ws_rtt = st.adapter.ws_order_rtt_us();
            let mut lat = st.tracker.report();
            lat.order_transport = transport.clone();
            lat.ws_order_rtt_us = ws_rtt;
            let mut w = shared_snap.write();
            w.portfolio = snap_now;
            w.last_tick = st.last_tick.clone();
            w.orderbook = st.last_book.clone();
            w.microstructure = st.microstructure.get(&st.symbol).cloned();
            w.open_orders = st.open_orders.values().cloned().collect();
            w.recent_orders = st.recent_orders.clone();
            w.recent_fills = st.recent_fills.clone();
            w.algo_orders = st.algo_scheduler.snapshot();
            w.logs = st.logs.clone();
            w.risk_config = st.risk.config.clone();
            w.kill_switch_active = st.risk.config.kill_switch_active;
            w.broker_connected = st.adapter.is_connected();
            w.order_transport = transport;
            w.ws_order_rtt_us = ws_rtt;
            w.latency = lat;
            w.drawdown_pct = dd_pct;
            w.ws_reconnect_count = st.ws_reconnect_count;
            w.sleeve_weights = st.sleeve_weights.clone();
            w.vol_regime = st.vol_regime;
            w.ticks_processed = st.ticks_processed;
            let _ = ws_tx.send(PaperWsEvent::Snapshot {
                snapshot: w.clone(),
            });
        }
    }
}

impl SessionLoopState {
    async fn handle_command(
        &mut self,
        cmd: SessionCommand,
        do_reconcile: &mut bool,
        stop_now: &mut bool,
    ) {
        match cmd {
            SessionCommand::ManualOrder(mreq) => {
                let ts = now_ns();
                let ms = mreq.symbol.to_uppercase();
                let rpx = self
                    .last_prices
                    .get(&ms)
                    .copied()
                    .unwrap_or(self.start_price);
                let mut req = OrderRequest::simple(ms, mreq.side, mreq.order_type, mreq.quantity);
                req.limit_price = mreq.limit_price;
                req.stop_price = mreq.stop_price;
                req.trailing_pct = mreq.trailing_pct;
                req.take_profit = mreq.take_profit;
                req.stop_loss = mreq.stop_loss;
                req.extended_hours = mreq.extended_hours;
                req.time_in_force = mreq.time_in_force;
                req.tag = "manual".into();
                if let Some(approved) = route_broker_order_with_journal(
                    &self.session_id,
                    req.clone(),
                    rpx,
                    ts,
                    &self.risk,
                    &self.portfolio,
                    &self.open_orders,
                    &self.exec_cfg,
                    &mut self.logs,
                    self.alerts.as_ref(),
                    self.journal.as_deref(),
                ) {
                    match self.adapter.submit_order(&approved, rpx).await {
                        Ok(ord) => {
                            if let Some(ref reason) = ord.reject_reason {
                                emit_throttle_alert(self.alerts.as_ref(), &self.session_id, reason);
                            }
                            if ord.status == OrderStatus::RiskRejected {
                                record_audit_event(
                                    self.journal.as_deref(),
                                    &self.session_id,
                                    ts,
                                    "risk_rejected",
                                    serde_json::json!({
                                        "order_id": ord.id,
                                        "symbol": ord.symbol,
                                        "reason": ord.reject_reason,
                                    }),
                                );
                            }
                            self.logs.push(LogEntry {
                                ts_ns: ts,
                                level: if ord.reject_reason.is_some() {
                                    "WARN".into()
                                } else {
                                    "INFO".into()
                                },
                                message: format!(
                                    "Manual {:?} {:?} {} qty={} -> {:?}{}",
                                    ord.order_type,
                                    ord.side,
                                    ord.symbol,
                                    ord.quantity,
                                    ord.status,
                                    ord.reject_reason
                                        .as_ref()
                                        .map(|r| format!(" ({r})"))
                                        .unwrap_or_default()
                                ),
                            });
                            push_broker_order_ring(
                                ord,
                                &mut self.open_orders,
                                &mut self.recent_orders,
                            );
                        }
                        Err(err) => self.logs.push(LogEntry {
                            ts_ns: ts,
                            level: "ERROR".into(),
                            message: format!(
                                "Manual order error ({}): {err}",
                                self.adapter.venue().label()
                            ),
                        }),
                    }
                } else {
                    let rej_ord = Order {
                        id: format!("rej-{}", uuid::Uuid::new_v4()),
                        client_order_id: req.client_order_id.unwrap_or_default(),
                        symbol: req.symbol,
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
                        effective_ts_ns: ts,
                        pending_cancel_ts_ns: None,
                        parent_algo_id: req.parent_algo_id,
                        extended_hours: req.extended_hours,
                        status: OrderStatus::RiskRejected,
                        fee: 0.0,
                        slippage: 0.0,
                        created_ts_ns: ts,
                        updated_ts_ns: ts,
                        reject_reason: self.logs.last().map(|l| l.message.clone()),
                        tag: req.tag,
                    };
                    push_broker_order_ring(rej_ord, &mut self.open_orders, &mut self.recent_orders);
                }
            }
            SessionCommand::ManualAlgoOrder(spec) => {
                let ts = now_ns();
                let ms = spec.symbol.trim().to_uppercase();
                let rpx = self
                    .last_prices
                    .get(&ms)
                    .copied()
                    .unwrap_or(self.start_price);
                super::dispatcher::execute_broker_action_queue_with_journal(
                    &self.session_id,
                    vec![quantlab_core::StrategyAction {
                        kind: quantlab_core::StrategyActionKind::SubmitAlgoOrder { spec },
                    }],
                    rpx,
                    ts,
                    true,
                    self.adapter.as_mut(),
                    &self.risk,
                    &self.portfolio,
                    &self.exec_cfg,
                    &self.last_prices,
                    &self.bid_asks,
                    &mut self.algo_scheduler,
                    &mut self.indicators,
                    &mut self.consolidators,
                    &mut self.primary_consolidators,
                    &mut self.schedules,
                    &mut self.primitives,
                    &mut self.object_store,
                    self.persist_store.as_ref(),
                    &mut self.open_orders,
                    &mut self.recent_orders,
                    &mut self.logs,
                    self.alerts.as_ref(),
                    self.journal.as_deref(),
                )
                .await;
                if self.is_local_sim {
                    self.adapter.sync_local_portfolio(&mut self.portfolio);
                }
            }
            SessionCommand::CancelOrder(oid) => {
                if self.adapter.cancel_order(&oid).await.is_ok() {
                    self.risk.record_cancel();
                    self.logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "INFO".into(),
                        message: format!("Cancelled order {oid}."),
                    });
                }
                self.open_orders.remove(&oid);
            }
            SessionCommand::CancelAlgo(pid) => {
                let ts = now_ns();
                let cids = self.algo_scheduler.cancel_algo(&pid, ts);
                for cid in &cids {
                    if self.adapter.cancel_order(cid).await.is_ok() {
                        self.risk.record_cancel();
                    }
                    self.open_orders.remove(cid);
                }
                self.logs.push(LogEntry {
                    ts_ns: ts,
                    level: "INFO".into(),
                    message: format!("Cancelled algo {pid} ({} child order(s)).", cids.len()),
                });
            }
            SessionCommand::CancelAll => {
                let ts = now_ns();
                for cid in self.algo_scheduler.abort_all(ts, "CancelAll invoked") {
                    if self.adapter.cancel_order(&cid).await.is_ok() {
                        self.risk.record_cancel();
                    }
                    self.open_orders.remove(&cid);
                }
                if let Ok(n) = self.adapter.cancel_all(None).await {
                    for _ in 0..n {
                        self.risk.record_cancel();
                    }
                    self.logs.push(LogEntry {
                        ts_ns: ts,
                        level: "INFO".into(),
                        message: format!("Cancelled {n} open order(s)."),
                    });
                }
                self.open_orders.clear();
            }
            SessionCommand::SetKillSwitch(active) => {
                let ts = now_ns();
                self.risk.config.kill_switch_active = active;
                self.adapter.set_risk_config(&self.risk.config);
                if active {
                    for cid in self
                        .algo_scheduler
                        .abort_all(ts, "Emergency kill switch activated")
                    {
                        if self.adapter.cancel_order(&cid).await.is_ok() {
                            self.risk.record_cancel();
                        }
                        self.open_orders.remove(&cid);
                    }
                    let prev_open = self.open_orders.len();
                    if let Ok(flatten_ords) = self.adapter.flatten_all(None).await {
                        for _ in 0..prev_open {
                            self.risk.record_cancel();
                        }
                        self.open_orders.clear();
                        for o in flatten_ords {
                            push_broker_order_ring(
                                o,
                                &mut self.open_orders,
                                &mut self.recent_orders,
                            );
                        }
                    }
                    self.logs.push(LogEntry {
                        ts_ns: ts,
                        level: "ERROR".into(),
                        message: "EMERGENCY KILL SWITCH ACTIVATED — cancelled all open orders and flattened positions!".into(),
                    });
                } else {
                    self.logs.push(LogEntry {
                        ts_ns: ts,
                        level: "WARN".into(),
                        message: "Kill switch reset by operator — order flow re-enabled.".into(),
                    });
                }
            }
            SessionCommand::UpdateRisk(cfg) => {
                self.risk.config = cfg;
                self.adapter.set_risk_config(&self.risk.config);
                self.logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: "Updated live pre-trade risk limits.".into(),
                });
            }
            SessionCommand::ForceReconcile => {
                *do_reconcile = true;
            }
            SessionCommand::Stop => {
                *stop_now = true;
            }
        }
    }

    async fn handle_algo_timer(&mut self) -> (bool, bool) {
        let mut force_broadcast = false;
        let mut force_checkpoint = false;
        if !self.algo_scheduler.has_active() {
            return (false, false);
        }
        let ts_ns = now_ns();
        let (a_children, a_cancels) = self.algo_scheduler.on_timer(
            ts_ns,
            &self.last_prices,
            &self.bid_asks,
            &self.risk,
            &self.portfolio.symbols,
        );
        for cid in a_cancels {
            if self.adapter.cancel_order(&cid).await.is_ok() {
                self.risk.record_cancel();
                record_audit_event(
                    self.journal.as_deref(),
                    &self.session_id,
                    ts_ns,
                    "order_cancelled",
                    serde_json::json!({ "order_id": cid, "algo_timer": true }),
                );
            }
            self.open_orders.remove(&cid);
            force_checkpoint = true;
        }
        for (pid, child_req) in a_children {
            let rpx = self
                .last_prices
                .get(&child_req.symbol.to_uppercase())
                .copied()
                .unwrap_or(self.start_price);
            if let Some(approved) = route_broker_order_with_journal(
                &self.session_id,
                child_req,
                rpx,
                ts_ns,
                &self.risk,
                &self.portfolio,
                &self.open_orders,
                &self.exec_cfg,
                &mut self.logs,
                self.alerts.as_ref(),
                self.journal.as_deref(),
            ) {
                if let Ok(ord) = self.adapter.submit_order(&approved, rpx).await {
                    record_audit_event(
                        self.journal.as_deref(),
                        &self.session_id,
                        ts_ns,
                        "order_submitted",
                        serde_json::json!({
                            "order_id": ord.id,
                            "parent_algo_id": pid,
                            "symbol": ord.symbol,
                            "side": ord.side,
                            "quantity": ord.quantity,
                        }),
                    );
                    self.algo_scheduler.register_child_order(&pid, &ord.id);
                    self.algo_scheduler.on_child_order_update(&ord, ts_ns);
                    push_broker_order_ring(ord, &mut self.open_orders, &mut self.recent_orders);
                    force_broadcast = true;
                    force_checkpoint = true;
                }
            }
        }
        (force_broadcast, force_checkpoint)
    }
}
