pub mod dispatcher;
pub mod engine;
pub mod journal;
pub mod reconciler;

use anyhow::{anyhow, Result};
use dashmap::DashMap;
use parking_lot::RwLock;
use quantlab_core::{
    now_ns, AssetClass, BarConsolidator, ConsolidatorRegistry, ExchangeCalendar, ExecutionConfig,
    Fill, IndicatorRegistry, LatencyReport, LatencyTracker, LogEntry, MarketEvent,
    MicrostructureRegistry, MicrostructureSnapshot, Order, OrderBookSnapshot, OrderRequest,
    OrderSide, OrderStatus, OrderType, PortfolioSnapshot, Resolution, RiskConfig, StrategyAction,
    StrategyActionKind, StrategyLanguage, SymbolPropertiesRegistry, Tick, TimeInForce,
};
use quantlab_runtime::{build_runtime, StrategyInitContext, StrategyProject, StrategyRuntime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::adapters::{LiveMarketPacket, MarketFeedSource};
use crate::alerting::{AlertDispatcher, AlertEvent, AlertSeverity};
use crate::brokers::{
    build_api_broker_adapter_with_ws, BrokerAdapter, BrokerCredentials, IbkrTwsAdapter,
    LocalPaperAdapter, MultiVenueAdapter, OsKeyringVault, SecretVault, VenueBinding,
};
use crate::exec_algos::ExecAlgoScheduler;
use crate::ibkr::{ExecutionVenue, IbkrConfig, IbkrTradingMode};
use crate::matching::MatchingEngine;
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;
use crate::reconcile::{save_session_archive, LiveSessionArchive};
use crate::risk::RiskGate;

pub use dispatcher::{
    dispatch_live_order_event, evaluate_strategy_on_option_chain, evaluate_strategy_on_tick,
    execute_broker_action_queue, route_broker_order,
};
pub use engine::{
    resolve_effective_feed, run_unified_session, spawn_public_market_feed,
    spawn_public_market_feed_tagged, ExtraVenueFeedSpec, UnifiedSessionInputs,
};
pub(crate) use engine::{run_sim_tick_feed, synthesize_l2_book};
pub use journal::{
    checkpoint_session, checkpoint_session_with_dedup, load_recovered_state,
    AlgoParentSnapshotEntry, InMemorySessionJournal, LiveSessionJournal, LiveSessionRecord,
    LiveSessionStatus, OmsOrderJournalEntry, PersistedSessionConfig,
};
pub use reconciler::{
    check_fill_slippage_guard, emit_throttle_alert, funding_bucket_8h, is_new_broker_fill,
    is_perp_venue_or_symbol, push_archived_tick, push_broker_order_ring,
    synthesize_or_update_order_from_fill, trim_logs, FallbackFillKey, LiveFundingTracker,
    MAX_LIVE_EVENT_CHAIN_DEPTH, SESSION_CLOCK_SKEW_NS,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaperDeployRequest {
    pub project_id: String,
    pub symbol: String,
    #[serde(default)]
    pub execution_venue: ExecutionVenue,
    #[serde(default)]
    pub feed_source: MarketFeedSource,
    /// Optional primary strategy resolution override (defaults to `ProjectManifest::resolution`).
    #[serde(default)]
    pub resolution: Option<Resolution>,
    #[serde(default = "default_tick_ms")]
    pub tick_interval_ms: u64,
    #[serde(default = "default_start_px")]
    pub start_price: f64,
    #[serde(default)]
    pub parameters: HashMap<String, Value>,
    #[serde(default)]
    pub execution: ExecutionConfig,
    #[serde(default)]
    pub risk: Option<RiskConfig>,
    #[serde(default)]
    pub ibkr: IbkrConfig,
    /// Opaque OS Keyring credential profile ID for Crypto / Alpaca REST & WS brokers.
    #[serde(default)]
    pub credential_profile: Option<String>,
    /// Explicit per-session operator arming confirmation required for any `*_live` venue.
    #[serde(default)]
    pub arm_live_trading: bool,
    /// Optional loopback-only override URL (accepted strictly when `allow_loopback_overrides` is enabled).
    #[serde(default)]
    pub broker_endpoint_override: Option<String>,
    /// Optional loopback-only WebSocket override URL (accepted strictly when `allow_loopback_overrides` is enabled).
    #[serde(default)]
    pub ws_endpoint_override: Option<String>,
    /// Optional extra bound venues for Spot+Perp or Cross-Exchange multi-venue execution routing.
    #[serde(default)]
    pub extra_venues: Vec<VenueBinding>,
    /// Enable periodic live option-chain snapshot polling for `on_option_chain`.
    #[serde(default)]
    pub capture_option_chain: bool,
    /// Optional option-chain provider (`bybit_options`, `okx_options`, `deribit_options`, `alpaca_options`).
    #[serde(default)]
    pub option_chain_provider: Option<String>,
    /// Polling cadence in seconds for live option-chain ladders.
    #[serde(default = "default_opt_poll_secs")]
    pub option_chain_interval_secs: u64,
    /// Optional loopback-only HTTP override for option-chain polling tests.
    #[serde(default)]
    pub option_chain_endpoint_override: Option<String>,
    /// Optional point-in-time equity fundamentals attached to `SessionPrimitives`.
    #[serde(default)]
    pub pit_fundamentals: Vec<quantlab_core::EquityFundamentalRecord>,
    /// Optional point-in-time earnings calendar events attached to `SessionPrimitives`.
    #[serde(default)]
    pub pit_earnings: Vec<quantlab_core::EarningsEvent>,
    /// Optional historical index constituent membership windows attached to `SessionPrimitives`.
    #[serde(default)]
    pub pit_constituent_windows: BTreeMap<String, quantlab_core::ConstituentWindow>,
}

fn default_opt_poll_secs() -> u64 {
    15
}

impl Default for PaperDeployRequest {
    fn default() -> Self {
        Self {
            project_id: String::new(),
            symbol: String::new(),
            execution_venue: ExecutionVenue::LocalPaper,
            feed_source: MarketFeedSource::SimulatedTick,
            resolution: None,
            tick_interval_ms: default_tick_ms(),
            start_price: default_start_px(),
            parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            risk: None,
            ibkr: IbkrConfig::default(),
            credential_profile: None,
            arm_live_trading: false,
            broker_endpoint_override: None,
            ws_endpoint_override: None,
            extra_venues: Vec::new(),
            capture_option_chain: false,
            option_chain_provider: None,
            option_chain_interval_secs: default_opt_poll_secs(),
            option_chain_endpoint_override: None,
            pit_fundamentals: Vec::new(),
            pit_earnings: Vec::new(),
            pit_constituent_windows: BTreeMap::new(),
        }
    }
}

fn default_tick_ms() -> u64 {
    100
}
fn default_start_px() -> f64 {
    68_500.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManualOrderRequest {
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: f64,
    #[serde(default)]
    pub limit_price: Option<f64>,
    #[serde(default)]
    pub stop_price: Option<f64>,
    #[serde(default)]
    pub trailing_pct: Option<f64>,
    #[serde(default)]
    pub take_profit: Option<f64>,
    #[serde(default)]
    pub stop_loss: Option<f64>,
    #[serde(default)]
    pub extended_hours: bool,
    #[serde(default)]
    pub time_in_force: TimeInForce,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaperSessionSnapshot {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub language: StrategyLanguage,
    pub symbol: String,
    #[serde(default)]
    pub execution_venue: ExecutionVenue,
    pub feed_source: MarketFeedSource,
    #[serde(default)]
    pub resolution: Resolution,
    pub tick_interval_ms: u64,
    pub running: bool,
    pub kill_switch_active: bool,
    #[serde(default)]
    pub broker_connected: bool,
    #[serde(default)]
    pub broker_account: Option<String>,
    #[serde(default)]
    pub broker_endpoint: Option<String>,
    #[serde(default)]
    pub broker_server_version: Option<i32>,
    #[serde(default)]
    pub recovered_from_crash: bool,
    #[serde(default)]
    pub persisted_status: Option<LiveSessionStatus>,
    pub risk_config: RiskConfig,
    pub portfolio: PortfolioSnapshot,
    pub last_tick: Option<Tick>,
    pub orderbook: Option<OrderBookSnapshot>,
    #[serde(default)]
    pub microstructure: Option<MicrostructureSnapshot>,
    pub open_orders: Vec<Order>,
    pub recent_orders: Vec<Order>,
    pub recent_fills: Vec<Fill>,
    #[serde(default)]
    pub algo_orders: Vec<quantlab_core::ParentAlgoOrder>,
    pub logs: Vec<LogEntry>,
    pub latency: LatencyReport,
    pub ticks_processed: u64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum PaperWsEvent {
    Snapshot { snapshot: PaperSessionSnapshot },
    Log { session_id: String, entry: LogEntry },
}

struct MetaChildRuntime {
    name: String,
    symbol: String,
    weight: f64,
    resolution: Resolution,
    runtime: Box<dyn StrategyRuntime>,
    indicators: IndicatorRegistry,
    consolidators: ConsolidatorRegistry,
    primary_consolidators: HashMap<String, BarConsolidator>,
    schedules: Vec<(usize, String)>,
    primitives: SessionPrimitives,
    primary_event_count: usize,
}

pub enum SessionCommand {
    ManualOrder(ManualOrderRequest),
    CancelOrder(String),
    CancelAlgo(String),
    CancelAll,
    SetKillSwitch(bool),
    UpdateRisk(RiskConfig),
    Stop,
}

struct LiveSessionHandle {
    snapshot: Arc<RwLock<PaperSessionSnapshot>>,
    archived_ticks: Arc<RwLock<Vec<Tick>>>,
    deploy_exec: ExecutionConfig,
    deploy_params: HashMap<String, Value>,
    cmd_tx: mpsc::Sender<SessionCommand>,
    stop_tx: watch::Sender<bool>,
    ws_tx: broadcast::Sender<PaperWsEvent>,
}

pub const DEFAULT_MAX_ACTIVE_PAPER_SESSIONS: usize = 8;
pub const DEFAULT_MAX_RETAINED_STOPPED_SESSIONS: usize = 24;

pub type ObjectStorePersistFn = Arc<dyn Fn(&str, &str) + Send + Sync>;

pub struct PaperEngineManager {
    sessions: DashMap<String, LiveSessionHandle>,
    persist_store: Option<ObjectStorePersistFn>,
    journal: Option<Arc<dyn LiveSessionJournal>>,
    vault: Arc<dyn SecretVault>,
    alert_dispatcher: Option<AlertDispatcher>,
    archive_data_root: Option<PathBuf>,
    allow_loopback_overrides: bool,
    max_active_sessions: usize,
    max_retained_stopped: usize,
    reconcile_interval: Duration,
}

impl Default for PaperEngineManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PaperEngineManager {
    pub fn new() -> Self {
        let max_active = std::env::var("QUANTLAB_MAX_PAPER_SESSIONS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| (1..=64).contains(&n))
            .unwrap_or(DEFAULT_MAX_ACTIVE_PAPER_SESSIONS);
        Self {
            sessions: DashMap::new(),
            persist_store: None,
            journal: None,
            vault: Arc::new(OsKeyringVault::new()),
            alert_dispatcher: None,
            archive_data_root: None,
            allow_loopback_overrides: false,
            max_active_sessions: max_active,
            max_retained_stopped: DEFAULT_MAX_RETAINED_STOPPED_SESSIONS,
            reconcile_interval: Duration::from_secs(15),
        }
    }

    pub fn with_object_store_sink(mut self, sink: ObjectStorePersistFn) -> Self {
        self.persist_store = Some(sink);
        self
    }

    pub fn with_session_journal(mut self, journal: Arc<dyn LiveSessionJournal>) -> Self {
        self.journal = Some(journal);
        self
    }

    pub fn with_secret_vault(mut self, vault: Arc<dyn SecretVault>) -> Self {
        self.vault = vault;
        self
    }

    pub fn with_alert_dispatcher(mut self, dispatcher: AlertDispatcher) -> Self {
        self.alert_dispatcher = Some(dispatcher);
        self
    }

    pub fn with_archive_data_root(mut self, data_root: PathBuf) -> Self {
        self.archive_data_root = Some(data_root);
        self
    }

    pub fn with_loopback_overrides(mut self, allowed: bool) -> Self {
        self.allow_loopback_overrides = allowed;
        self
    }

    pub fn with_max_active_sessions(mut self, max_active: usize) -> Self {
        self.max_active_sessions = max_active.max(1);
        self
    }

    pub fn with_reconcile_interval(mut self, interval: Duration) -> Self {
        self.reconcile_interval = interval.max(Duration::from_millis(20));
        self
    }

    /// Scans the durable journal on server startup, transitions orphaned `Running` sessions to
    /// `Crashed`, and mounts them into memory so the UI surfaces `Recover & Resume` / `Flatten Orphans`.
    pub fn recover_on_startup(&self) -> Vec<LiveSessionRecord> {
        let Some(ref j) = self.journal else {
            return Vec::new();
        };
        let Ok(rows) = j.list_sessions(64) else {
            return Vec::new();
        };
        let mut crashed = Vec::new();
        for mut rec in rows {
            if matches!(
                rec.status,
                LiveSessionStatus::Running | LiveSessionStatus::Crashed
            ) {
                let _ = j.mark_session_status(&rec.session_id, LiveSessionStatus::Crashed);
                rec.status = LiveSessionStatus::Crashed;
                let recovered = load_recovered_state(j.as_ref(), &rec);
                if let Ok(cfg) = serde_json::from_str::<PersistedSessionConfig>(&rec.config_json) {
                    let lang = match cfg.language.as_str() {
                        "python" => StrategyLanguage::Python,
                        _ => StrategyLanguage::Rhai,
                    };
                    let portfolio_snap = recovered.portfolio_snapshot.unwrap_or_else(|| {
                        let syms = SymbolPropertiesRegistry::new(
                            &cfg.effective_execution.base_currency,
                            None,
                        );
                        PortfolioAccountant::with_config(
                            cfg.effective_execution.initial_cash,
                            cfg.effective_execution.account_type,
                            syms,
                        )
                        .snapshot(now_ns())
                    });
                    let init_snap = PaperSessionSnapshot {
                        id: rec.session_id.clone(),
                        project_id: cfg.deploy.project_id.clone(),
                        project_name: cfg.project_name.clone(),
                        language: lang,
                        symbol: cfg.deploy.symbol.clone(),
                        execution_venue: cfg.venue,
                        feed_source: cfg.deploy.feed_source,
                        resolution: cfg.deploy.resolution.unwrap_or(Resolution::Minute),
                        tick_interval_ms: cfg.deploy.tick_interval_ms,
                        running: false,
                        kill_switch_active: cfg.effective_risk.kill_switch_active,
                        broker_connected: false,
                        broker_account: None,
                        broker_endpoint: None,
                        broker_server_version: None,
                        recovered_from_crash: true,
                        persisted_status: Some(LiveSessionStatus::Crashed),
                        risk_config: cfg.effective_risk.clone(),
                        portfolio: portfolio_snap,
                        last_tick: None,
                        orderbook: None,
                        microstructure: None,
                        open_orders: recovered.open_orders,
                        recent_orders: Vec::new(),
                        recent_fills: Vec::new(),
                        algo_orders: recovered
                            .algo_state
                            .algos
                            .values()
                            .map(|s| s.order.clone())
                            .collect(),
                        logs: vec![LogEntry {
                            ts_ns: now_ns(),
                            level: "WARN".into(),
                            message: format!(
                                "Session {} detected as interrupted on startup; choose Recover & Resume or Cancel Orphans & Flatten.",
                                rec.session_id
                            ),
                        }],
                        latency: LatencyReport::default(),
                        ticks_processed: 0,
                        created_at: rec.started_at.clone(),
                    };
                    let (cmd_tx, _cmd_rx) = mpsc::channel(4);
                    let (stop_tx, _stop_rx) = watch::channel(true);
                    let (ws_tx, _) = broadcast::channel(16);
                    self.sessions.insert(
                        rec.session_id.clone(),
                        LiveSessionHandle {
                            snapshot: Arc::new(RwLock::new(init_snap)),
                            archived_ticks: Arc::new(RwLock::new(Vec::new())),
                            deploy_exec: cfg.effective_execution,
                            deploy_params: cfg.effective_parameters,
                            cmd_tx,
                            stop_tx,
                            ws_tx,
                        },
                    );
                }
                crashed.push(rec);
            }
        }
        crashed
    }

    pub fn list_persisted_sessions(&self) -> Vec<LiveSessionRecord> {
        self.journal
            .as_ref()
            .and_then(|j| j.list_sessions(64).ok())
            .unwrap_or_default()
    }

    pub fn build_session_archive(&self, id: &str) -> Result<LiveSessionArchive> {
        let handle = self
            .sessions
            .get(id)
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        let snap = handle.snapshot.read().clone();
        let ticks = handle.archived_ticks.read().clone();
        let live_pnl = snap.portfolio.equity - handle.deploy_exec.initial_cash;
        Ok(LiveSessionArchive {
            session_id: snap.id,
            project_id: snap.project_id,
            project_name: snap.project_name,
            symbol: snap.symbol,
            venue: snap.execution_venue.label().to_string(),
            resolution: snap.resolution,
            parameters: handle.deploy_params.clone(),
            execution: handle.deploy_exec.clone(),
            risk: snap.risk_config,
            ticks,
            orders: snap.recent_orders,
            fills: snap.recent_fills,
            live_pnl,
            live_fees: snap.portfolio.total_fees,
            live_latency: snap.latency,
            created_at: snap.created_at,
        })
    }

    fn prune_stopped_history(&self) {
        let mut stopped: Vec<(String, String)> = self
            .sessions
            .iter()
            .filter_map(|e| {
                let snap = e.value().snapshot.read();
                if !snap.running {
                    Some((e.key().clone(), snap.created_at.clone()))
                } else {
                    None
                }
            })
            .collect();
        if stopped.len() <= self.max_retained_stopped {
            return;
        }
        stopped.sort_by(|a, b| a.1.cmp(&b.1));
        let excess = stopped.len() - self.max_retained_stopped;
        for (old_id, _) in stopped.into_iter().take(excess) {
            self.sessions.remove(&old_id);
        }
    }

    pub fn list(&self) -> Vec<PaperSessionSnapshot> {
        let mut out: Vec<PaperSessionSnapshot> = self
            .sessions
            .iter()
            .map(|e| e.value().snapshot.read().clone())
            .collect();
        out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        out
    }

    pub fn get(&self, id: &str) -> Result<PaperSessionSnapshot> {
        self.sessions
            .get(id)
            .map(|e| e.value().snapshot.read().clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))
    }

    pub fn subscribe(&self, id: &str) -> Result<broadcast::Receiver<PaperWsEvent>> {
        self.sessions
            .get(id)
            .map(|e| e.value().ws_tx.subscribe())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))
    }

    /// Injects a live `OptionChainSnapshot` packet into an active session via a helper channel or
    /// tests; production live option-chain recorders push directly through `extra_pkt_rx` / WS.
    pub async fn deploy(
        &self,
        project: StrategyProject,
        project_dir: PathBuf,
        runtime_dir: PathBuf,
        req: PaperDeployRequest,
        initial_object_store: HashMap<String, String>,
    ) -> Result<PaperSessionSnapshot> {
        self.deploy_internal(
            None,
            project,
            project_dir,
            runtime_dir,
            req,
            initial_object_store,
            false,
        )
        .await
    }

    /// Resumes an interrupted/crashed live session from durable WAL state, restoring
    /// `PortfolioAccountant`, `RiskGateState` (daily HWM & counters), open OMS orders,
    /// `PendingBinanceBracket`s, and active `ExecAlgoScheduler` parent schedules, then running
    /// a startup `adapter.reconcile()` handshake to recover downtime fills without double-counting.
    pub async fn resume_session(
        &self,
        session_id: &str,
        project: StrategyProject,
        project_dir: PathBuf,
        runtime_dir: PathBuf,
        initial_object_store: HashMap<String, String>,
    ) -> Result<PaperSessionSnapshot> {
        let j = self
            .journal
            .as_ref()
            .ok_or_else(|| anyhow!("No durable session journal configured"))?;
        let rec = j
            .get_session(session_id)?
            .ok_or_else(|| anyhow!("Persisted session not found: {session_id}"))?;
        let cfg: PersistedSessionConfig = serde_json::from_str(&rec.config_json)?;
        let mut req = cfg.deploy;
        req.execution = cfg.effective_execution;
        req.risk = Some(cfg.effective_risk);
        self.deploy_internal(
            Some((rec, j.clone())),
            project,
            project_dir,
            runtime_dir,
            req,
            initial_object_store,
            true,
        )
        .await
    }

    /// Connects to the persisted session's venue, cancels all orphan open orders, flattens open
    /// positions, and marks the session cleanly `Stopped`.
    pub async fn flatten_orphan_session(&self, session_id: &str) -> Result<PaperSessionSnapshot> {
        let j = self
            .journal
            .as_ref()
            .ok_or_else(|| anyhow!("No durable session journal configured"))?;
        let rec = j
            .get_session(session_id)?
            .ok_or_else(|| anyhow!("Persisted session not found: {session_id}"))?;
        let cfg: PersistedSessionConfig = serde_json::from_str(&rec.config_json)?;
        let recovered = load_recovered_state(j.as_ref(), &rec);
        let mut logs = vec![LogEntry {
            ts_ns: now_ns(),
            level: "WARN".into(),
            message: format!("Executing orphan cleanup & flatten on session {session_id}."),
        }];
        let mut portfolio_snap = recovered.portfolio_snapshot;

        if cfg.venue.is_ibkr() {
            let mut adapter = IbkrTwsAdapter::new(cfg.venue, cfg.deploy.ibkr.clone());
            adapter.connect().await?;
            if let Some(ref acct) = recovered.account_snapshot {
                adapter.restore_account_state(acct, &recovered.open_orders);
            }
            let _ = adapter.flatten_all(None).await?;
            if let Ok(r) = adapter.reconcile().await {
                if let Some(ref mut ps) = portfolio_snap {
                    ps.cash = r.account.cash;
                    ps.positions = r.account.positions;
                }
            }
            let _ = adapter.disconnect().await;
        } else if cfg.venue.requires_credentials() {
            let mut adapter = build_api_broker_adapter_with_ws(
                cfg.venue,
                cfg.deploy.credential_profile.as_deref(),
                cfg.deploy.arm_live_trading,
                cfg.deploy.broker_endpoint_override.as_deref(),
                cfg.deploy.ws_endpoint_override.as_deref(),
                self.allow_loopback_overrides,
                &self.vault,
            )?;
            adapter.connect().await?;
            if !recovered.deferred_brackets.is_empty() {
                let _ = adapter.restore_deferred_brackets(&recovered.deferred_brackets);
            }
            let _ = adapter.flatten_all(None).await?;
            if let Ok(r) = adapter.reconcile().await {
                if let Some(ref mut ps) = portfolio_snap {
                    ps.cash = r.account.cash;
                    ps.positions = r.account.positions;
                }
            }
            let _ = adapter.disconnect().await;
        } else if let Some(ref mut ps) = portfolio_snap {
            ps.positions.clear();
        }
        let _ = j.delete_oms_orders(session_id);
        let _ = j.delete_algo_snapshots(session_id);
        let _ = j.mark_session_status(session_id, LiveSessionStatus::Stopped);
        logs.push(LogEntry {
            ts_ns: now_ns(),
            level: "INFO".into(),
            message: "Orphan orders cancelled, positions flattened, session marked stopped.".into(),
        });

        let final_snap = if let Some(entry) = self.sessions.get(session_id) {
            let mut w = entry.value().snapshot.write();
            w.running = false;
            w.broker_connected = false;
            w.open_orders.clear();
            w.persisted_status = Some(LiveSessionStatus::Stopped);
            if let Some(ps) = portfolio_snap {
                w.portfolio = ps;
            }
            w.logs.extend(logs);
            w.clone()
        } else {
            return Err(anyhow!("Session {session_id} snapshot not loaded"));
        };
        Ok(final_snap)
    }

    #[allow(clippy::too_many_arguments)]
    async fn deploy_internal(
        &self,
        recovery: Option<(LiveSessionRecord, Arc<dyn LiveSessionJournal>)>,
        project: StrategyProject,
        project_dir: PathBuf,
        runtime_dir: PathBuf,
        req: PaperDeployRequest,
        initial_object_store: HashMap<String, String>,
        is_recovery: bool,
    ) -> Result<PaperSessionSnapshot> {
        self.prune_stopped_history();
        let active_count = self
            .sessions
            .iter()
            .filter(|e| e.value().snapshot.read().running)
            .count();
        if active_count >= self.max_active_sessions {
            return Err(anyhow!(
                "Maximum concurrent active paper/live sessions ({}) reached; stop an existing session before deploying a new one",
                self.max_active_sessions
            ));
        }

        let id = recovery
            .as_ref()
            .map(|(r, _)| r.session_id.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let started_at = recovery
            .as_ref()
            .map(|(r, _)| r.started_at.clone())
            .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
        let recovered_state = recovery
            .as_ref()
            .map(|(rec, j)| load_recovered_state(j.as_ref(), rec));

        let symbol = req.symbol.trim().to_uppercase();
        if symbol.is_empty() {
            return Err(anyhow!("Target symbol cannot be empty"));
        }
        let venue = req.execution_venue;
        let mut ibkr_cfg = req.ibkr.clone();
        for part in symbol.split(',') {
            let token = part.trim();
            if token.is_empty() {
                continue;
            }
            match venue {
                ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                    crate::ibkr::validate_ibkr_symbol_spec(token)?;
                }
                _ => {
                    crate::adapters::validate_market_symbol(token)?;
                }
            }
        }

        match venue {
            ExecutionVenue::IbkrPaper => {
                ibkr_cfg.mode = IbkrTradingMode::Paper;
                ibkr_cfg.arm_live_trading = false;
            }
            ExecutionVenue::IbkrLive => {
                ibkr_cfg.mode = IbkrTradingMode::Live;
                if req.arm_live_trading {
                    ibkr_cfg.arm_live_trading = true;
                }
            }
            _ => {}
        }

        let explicit_feed = req.feed_source != MarketFeedSource::SimulatedTick
            || (!venue.is_live()
                && self.allow_loopback_overrides
                && (req.broker_endpoint_override.is_some() || req.ws_endpoint_override.is_some()));
        let effective_feed = resolve_effective_feed(venue, req.feed_source, explicit_feed)?;

        let mut merged_params: HashMap<String, Value> = project
            .manifest
            .parameters
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, v) in &req.parameters {
            merged_params.insert(k.clone(), v.clone());
        }
        merged_params.insert("symbol".into(), Value::String(symbol.clone()));

        let asset_hint = match venue {
            ExecutionVenue::LocalPaper => None,
            ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                match ibkr_cfg.sec_type.trim().to_uppercase().as_str() {
                    "FUT" => Some(AssetClass::Futures),
                    "CASH" => Some(AssetClass::Forex),
                    "CRYPTO" => Some(AssetClass::Crypto),
                    _ => Some(AssetClass::Equity),
                }
            }
            ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => Some(AssetClass::Equity),
            _ => Some(AssetClass::Crypto),
        };
        let default_calendar = req.execution.exchange_calendar.unwrap_or_else(|| {
            ExchangeCalendar::default_for_asset_class(asset_hint.unwrap_or(AssetClass::Crypto))
        });

        let mut runtime =
            build_runtime(&project, &project_dir, &runtime_dir, merged_params.clone())?;
        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::new();
        let mut schedules: Vec<(usize, String)> = Vec::new();
        let mut primitives = SessionPrimitives::new(Some(project_dir.clone()), default_calendar);
        let mut object_store = initial_object_store;
        let init_actions = {
            let mut init_ctx = StrategyInitContext {
                parameters: &merged_params,
                indicators: &mut indicators,
                consolidators: &mut consolidators,
                schedules: &mut schedules,
                object_store: &object_store,
            };
            runtime.initialize(&mut init_ctx)?
        };

        let resolution = req.resolution.unwrap_or(project.manifest.resolution);
        let mut logs = Vec::new();
        for a in init_actions {
            if primitives.apply_config_action(
                &a,
                &mut indicators,
                &mut consolidators,
                &object_store,
            ) {
                continue;
            }
            match a.kind {
                StrategyActionKind::Log { level, message } => {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level,
                        message,
                    });
                }
                StrategyActionKind::RegisterConsolidator {
                    symbol: csym,
                    period_secs,
                } => {
                    consolidators.register(&csym, period_secs);
                }
                StrategyActionKind::ScheduleInterval { every_n_bars, name } => {
                    if !schedules
                        .iter()
                        .any(|(n, s)| *n == every_n_bars && s == &name)
                    {
                        schedules.push((every_n_bars, name));
                    }
                }
                StrategyActionKind::StoreSet { key, value } => {
                    if let Some(sink) = &self.persist_store {
                        sink(&key, &value);
                    }
                    object_store.insert(key, value);
                }
                _ => {}
            }
        }
        consolidators.set_calendar(primitives.active_calendar);
        indicators.set_calendar(primitives.active_calendar);

        let mut universe_symbols: Vec<String> = Vec::new();
        for part in symbol.split(',') {
            let s = part.trim().to_uppercase();
            if !s.is_empty() && !universe_symbols.contains(&s) {
                universe_symbols.push(s);
            }
        }
        if let Some(tickers_val) = merged_params.get("tickers") {
            if let Some(csv) = tickers_val.as_str() {
                for part in csv.split(',') {
                    let s = part.trim().to_uppercase();
                    if !s.is_empty() && !universe_symbols.contains(&s) {
                        universe_symbols.push(s);
                    }
                }
            } else if let Some(arr) = tickers_val.as_array() {
                for item in arr {
                    if let Some(s_raw) = item.as_str() {
                        let s = s_raw.trim().to_uppercase();
                        if !s.is_empty() && !universe_symbols.contains(&s) {
                            universe_symbols.push(s);
                        }
                    }
                }
            }
        }
        let primary_symbol = universe_symbols
            .first()
            .cloned()
            .unwrap_or_else(|| symbol.clone());

        let min_tick_ms = match project.manifest.language {
            StrategyLanguage::Python => 5,
            StrategyLanguage::Rhai => 1,
        };
        let effective_tick_ms = req.tick_interval_ms.clamp(min_tick_ms, 5_000);
        let risk_cfg = req.risk.clone().unwrap_or_default();
        let mut exec_cfg = req.execution.normalized();

        let mut symbol_specs = SymbolPropertiesRegistry::new(&exec_cfg.base_currency, asset_hint);
        symbol_specs.extend_overrides(&project.manifest.symbol_properties);
        symbol_specs.extend_overrides(&exec_cfg.symbol_properties);

        let mut alpaca_creds: Option<BrokerCredentials> = None;
        type ConnectedAdapterInit = (
            Box<dyn BrokerAdapter>,
            bool,
            Option<String>,
            Option<String>,
            Option<i32>,
        );
        let (adapter, broker_connected, broker_account, broker_endpoint, broker_server_version): ConnectedAdapterInit = match venue {
            ExecutionVenue::LocalPaper => {
                let mut local = LocalPaperAdapter::with_symbol_properties(
                    exec_cfg.clone(),
                    risk_cfg.clone(),
                    symbol_specs.clone(),
                );
                if let Some(ref rec_st) = recovered_state {
                    if let Some(ref acct) = rec_st.account_snapshot {
                        local.restore_account_state(acct, &rec_st.open_orders);
                    }
                }
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!(
                        "Deployed '{}' ({}) on {} [venue=local_paper, feed={:?}, resolution={:?}, cadence={}ms]",
                        project.manifest.name,
                        project.manifest.language.as_str(),
                        symbol,
                        effective_feed,
                        resolution,
                        req.tick_interval_ms
                    ),
                });
                (Box::new(local), false, None, None, None)
            }
            ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                let mut ib = IbkrTwsAdapter::new(venue, ibkr_cfg.clone());
                let acct = ib.connect().await?;
                let sv = ib.server_version();
                for warn in ib.startup_warnings() {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "INFO".into(),
                        message: format!("IBKR Gateway notice: {warn}"),
                    });
                }
                ib.subscribe_market_data(&universe_symbols, false).await?;
                if let Some(ref rec_st) = recovered_state {
                    if let Some(ref a) = rec_st.account_snapshot {
                        ib.restore_account_state(a, &rec_st.open_orders);
                    }
                }
                let ep = ib.endpoint();
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!(
                        "Connected to IBKR TWS/Gateway ({:?}) at {} [serverVer={:?}, verifiedAccount={}, resolution={:?}]",
                        ibkr_cfg.mode, ep, sv, acct.account_id, resolution
                    ),
                });
                (Box::new(ib), true, Some(acct.account_id), Some(ep), sv)
            }
            other if other.requires_credentials() => {
                if matches!(
                    other,
                    ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive
                ) {
                    if let Some(pid) = req
                        .credential_profile
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        alpaca_creds = self.vault.load_broker_credentials(pid).ok();
                    }
                }
                let mut api = build_api_broker_adapter_with_ws(
                    other,
                    req.credential_profile.as_deref(),
                    req.arm_live_trading,
                    req.broker_endpoint_override.as_deref(),
                    req.ws_endpoint_override.as_deref(),
                    self.allow_loopback_overrides,
                    &self.vault,
                )?;
                let acct = api.connect().await?;
                if acct.equity > 0.0 && !is_recovery {
                    exec_cfg.initial_cash = acct.equity;
                }
                if let Some(ref rec_st) = recovered_state {
                    if !rec_st.deferred_brackets.is_empty() {
                        let _ = api.restore_deferred_brackets(&rec_st.deferred_brackets);
                    }
                }
                let ep = api.endpoint();
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!(
                        "Connected to {} at {} [account={}, equity={:.2}, cash={:.2}, resolution={:?}]",
                        venue.label(),
                        ep,
                        acct.account_id,
                        acct.equity,
                        acct.cash,
                        resolution
                    ),
                });
                (api, true, Some(acct.account_id), Some(ep), None)
            }
            _ => {
                let local = LocalPaperAdapter::with_symbol_properties(
                    exec_cfg.clone(),
                    risk_cfg.clone(),
                    symbol_specs.clone(),
                );
                (Box::new(local), false, None, None, None)
            }
        };

        let mut extra_feed_specs: Vec<ExtraVenueFeedSpec> = Vec::new();
        let (adapter, broker_connected, broker_account, broker_endpoint, broker_server_version): ConnectedAdapterInit = if !req.extra_venues.is_empty() {
            let mut mv = MultiVenueAdapter::new(venue.provider_id(), adapter);
            let mut extra_connected = broker_connected;
            for b in &req.extra_venues {
                let b_alias = b.alias.trim().to_lowercase();
                if b_alias.is_empty() {
                    return Err(anyhow!("VenueBinding alias cannot be empty"));
                }
                let mut b_alpaca_creds = None;
                let extra_adapter: Box<dyn BrokerAdapter> = match b.venue {
                    ExecutionVenue::LocalPaper => Box::new(LocalPaperAdapter::with_symbol_properties(
                        exec_cfg.clone(),
                        risk_cfg.clone(),
                        symbol_specs.clone(),
                    )),
                    ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                        let mut ib_c = b.ibkr.clone();
                        if b.venue == ExecutionVenue::IbkrPaper {
                            ib_c.mode = IbkrTradingMode::Paper;
                            ib_c.arm_live_trading = false;
                        } else {
                            ib_c.mode = IbkrTradingMode::Live;
                            if b.arm_live_trading {
                                ib_c.arm_live_trading = true;
                            }
                        }
                        let mut ib = IbkrTwsAdapter::new(b.venue, ib_c);
                        let _ = ib.connect().await?;
                        let _ = ib.subscribe_market_data(&universe_symbols, false).await;
                        extra_connected = true;
                        Box::new(ib)
                    }
                    other if other.requires_credentials() => {
                        if matches!(
                            other,
                            ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive
                        ) {
                            if let Some(pid) = b
                                .credential_profile
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                b_alpaca_creds = self.vault.load_broker_credentials(pid).ok();
                            }
                        }
                        let mut api = build_api_broker_adapter_with_ws(
                            other,
                            b.credential_profile.as_deref(),
                            b.arm_live_trading,
                            b.broker_endpoint_override.as_deref(),
                            b.ws_endpoint_override.as_deref(),
                            self.allow_loopback_overrides,
                            &self.vault,
                        )?;
                        let _ = api.connect().await?;
                        extra_connected = true;
                        api
                    }
                    _ => Box::new(LocalPaperAdapter::with_symbol_properties(
                        exec_cfg.clone(),
                        risk_cfg.clone(),
                        symbol_specs.clone(),
                    )),
                };
                let b_explicit_feed = explicit_feed
                    || (!b.venue.is_live()
                        && self.allow_loopback_overrides
                        && (b.broker_endpoint_override.is_some()
                            || b.ws_endpoint_override.is_some()));
                if let Ok(b_feed) =
                    resolve_effective_feed(b.venue, effective_feed, b_explicit_feed)
                {
                    if !b.venue.is_ibkr() {
                        extra_feed_specs.push(ExtraVenueFeedSpec {
                            alias: b_alias.clone(),
                            venue: b.venue,
                            feed_source: b_feed,
                            symbol: primary_symbol.clone(),
                            start_price: req.start_price.max(0.01),
                            alpaca_creds: b_alpaca_creds,
                        });
                    }
                }
                mv.add_venue(b_alias, extra_adapter);
            }
            let merged_ep = mv.endpoint();
            let merged_acct = mv.account_id().or(broker_account);
            logs.push(LogEntry {
                ts_ns: now_ns(),
                level: "INFO".into(),
                message: format!(
                    "MultiVenueRouter bound {} venue(s): {:?} [{}]",
                    mv.venue_aliases().len(),
                    mv.venue_aliases(),
                    merged_ep
                ),
            });
            (
                Box::new(mv),
                extra_connected,
                merged_acct,
                Some(merged_ep),
                broker_server_version,
            )
        } else {
            (
                adapter,
                broker_connected,
                broker_account,
                broker_endpoint,
                broker_server_version,
            )
        };

        if !req.pit_fundamentals.is_empty()
            || !req.pit_earnings.is_empty()
            || !req.pit_constituent_windows.is_empty()
        {
            primitives.attach_pit_metadata(
                req.pit_fundamentals.clone(),
                req.pit_earnings.clone(),
                req.pit_constituent_windows.clone(),
            );
        }

        let mut portfolio = PortfolioAccountant::with_config(
            exec_cfg.initial_cash,
            exec_cfg.account_type,
            symbol_specs,
        )
        .with_fx_options(
            exec_cfg.auto_fx_sweep,
            exec_cfg.fx_spread_bps,
            exec_cfg.fx_borrow_apr_bps,
        )
        .with_tax_and_dividend_options(
            exec_cfg.tax_lot_method,
            exec_cfg.enable_wash_sale_tracking,
            exec_cfg.enable_drip,
            exec_cfg.dividend_withholding_tax_rate,
        )
        .with_equity_rules(
            primitives.active_calendar,
            exec_cfg.enforce_t1_settlement,
            exec_cfg.allow_unsettled_buys,
            exec_cfg.enforce_gfv_block,
            exec_cfg.enforce_pdt,
        );

        let mut algo_scheduler = ExecAlgoScheduler::new();
        let mut initial_risk_state = None;
        let mut initial_open_orders = Vec::new();
        let mut initial_session_start_ts_ns: Option<i64> = None;
        let mut initial_seen_fill_ids: HashSet<String> = HashSet::new();
        let mut initial_seen_fallback_keys: HashSet<FallbackFillKey> = HashSet::new();
        if let Some(rec_st) = recovered_state {
            if let Some(ref acct) = rec_st.account_snapshot {
                if !acct.cash_balances.is_empty() {
                    portfolio.reset_cash_balances(acct.cash_balances.clone());
                } else if acct.cash.is_finite() {
                    portfolio.set_base_cash(acct.cash);
                }
                portfolio.positions = acct.positions.clone();
            }
            initial_risk_state = rec_st.risk_state;
            initial_open_orders = rec_st.open_orders;
            initial_session_start_ts_ns = Some(if rec_st.session_start_ts_ns > 0 {
                rec_st.session_start_ts_ns
            } else {
                chrono::DateTime::parse_from_rfc3339(&started_at)
                    .ok()
                    .and_then(|dt| dt.timestamp_nanos_opt())
                    .map(|ns| ns.saturating_sub(SESSION_CLOCK_SKEW_NS))
                    .unwrap_or_else(|| now_ns().saturating_sub(SESSION_CLOCK_SKEW_NS))
            });
            initial_seen_fill_ids = rec_st.seen_fill_ids;
            initial_seen_fallback_keys = rec_st.seen_fallback_keys;
            algo_scheduler.restore_state(rec_st.algo_state);
            logs.push(LogEntry {
                ts_ns: now_ns(),
                level: "INFO".into(),
                message: format!(
                    "Recovered session {id} from WAL ({} open order(s), {} algo schedule(s), {} seen fill(s)).",
                    initial_open_orders.len(),
                    algo_scheduler.snapshot().len(),
                    initial_seen_fill_ids.len()
                ),
            });
        }

        let persisted_cfg = PersistedSessionConfig {
            deploy: req.clone(),
            effective_execution: exec_cfg.clone(),
            effective_risk: risk_cfg.clone(),
            effective_parameters: merged_params.clone(),
            venue,
            project_name: project.manifest.name.clone(),
            language: project.manifest.language.as_str().to_string(),
        };
        let journal_config_json =
            serde_json::to_string(&persisted_cfg).unwrap_or_else(|_| "{}".into());

        let init_snap = PaperSessionSnapshot {
            id: id.clone(),
            project_id: project.id.clone(),
            project_name: project.manifest.name.clone(),
            language: project.manifest.language,
            symbol: symbol.clone(),
            execution_venue: venue,
            feed_source: effective_feed,
            resolution,
            tick_interval_ms: effective_tick_ms,
            running: true,
            kill_switch_active: risk_cfg.kill_switch_active,
            broker_connected,
            broker_account,
            broker_endpoint,
            broker_server_version,
            recovered_from_crash: is_recovery,
            persisted_status: Some(LiveSessionStatus::Running),
            risk_config: risk_cfg.clone(),
            portfolio: portfolio.snapshot(now_ns()),
            last_tick: None,
            orderbook: None,
            microstructure: None,
            open_orders: initial_open_orders.clone(),
            recent_orders: Vec::new(),
            recent_fills: Vec::new(),
            algo_orders: algo_scheduler.snapshot(),
            logs: logs.clone(),
            latency: LatencyReport::default(),
            ticks_processed: 0,
            created_at: started_at.clone(),
        };

        let shared_snap = Arc::new(RwLock::new(init_snap.clone()));
        let archived_ticks = Arc::new(RwLock::new(Vec::<Tick>::new()));
        let (cmd_tx, cmd_rx) = mpsc::channel::<SessionCommand>(64);
        let (stop_tx, stop_rx) = watch::channel(false);
        let (ws_tx, _) = broadcast::channel::<PaperWsEvent>(128);

        self.sessions.insert(
            id.clone(),
            LiveSessionHandle {
                snapshot: shared_snap.clone(),
                archived_ticks: archived_ticks.clone(),
                deploy_exec: exec_cfg.clone(),
                deploy_params: merged_params,
                cmd_tx,
                stop_tx: stop_tx.clone(),
                ws_tx: ws_tx.clone(),
            },
        );

        let persist_store = self.persist_store.clone();
        let alerts = self.alert_dispatcher.clone();
        let journal = self.journal.clone();
        let reconcile_interval = self.reconcile_interval;
        let allow_loopback_overrides = self.allow_loopback_overrides;
        let primary_alias_opt =
            (!extra_feed_specs.is_empty()).then(|| venue.provider_id().to_string());

        tokio::spawn(run_unified_session(UnifiedSessionInputs {
            session_id: id,
            symbol: primary_symbol,
            primary_alias: primary_alias_opt,
            extra_feed_specs,
            feed_source: effective_feed,
            resolution,
            schedules,
            tick_interval_ms: effective_tick_ms,
            start_price: req.start_price.max(0.01),
            adapter,
            alpaca_creds,
            capture_option_chain: req.capture_option_chain,
            option_chain_provider: req.option_chain_provider.clone(),
            option_chain_interval_secs: req.option_chain_interval_secs,
            option_chain_endpoint_override: req.option_chain_endpoint_override.clone(),
            allow_loopback_overrides,
            runtime,
            indicators,
            consolidators,
            primitives,
            object_store,
            persist_store,
            portfolio,
            exec_cfg,
            risk_cfg,
            initial_risk_state,
            initial_open_orders,
            initial_session_start_ts_ns,
            initial_seen_fill_ids,
            initial_seen_fallback_keys,
            algo_scheduler,
            logs,
            shared_snap,
            archived_ticks,
            alerts,
            journal,
            journal_config_json,
            started_at,
            cmd_rx,
            stop_tx,
            stop_rx,
            ws_tx,
            reconcile_interval,
            run_startup_reconcile: is_recovery,
            extra_pkt_rx: None,
        }));

        Ok(init_snap)
    }

    pub async fn deploy_meta_portfolio(
        &self,
        spec: crate::portfolio_lab::MetaPortfolioSpec,
        components: Vec<(StrategyProject, PathBuf)>,
        runtime_dir: PathBuf,
        initial_object_store: HashMap<String, String>,
        default_risk: RiskConfig,
    ) -> Result<PaperSessionSnapshot> {
        if spec.components.is_empty() || components.len() != spec.components.len() {
            return Err(anyhow!(
                "Meta-portfolio requires matching component specs and loaded projects"
            ));
        }
        let active_count = self
            .sessions
            .iter()
            .filter(|e| e.value().snapshot.read().running)
            .count();
        if active_count >= self.max_active_sessions {
            return Err(anyhow!(
                "Active paper/live session limit reached ({}/{}). Stop an existing session before deploying a meta-portfolio.",
                active_count,
                self.max_active_sessions
            ));
        }

        let venue = spec.execution_venue;
        let effective_feed = resolve_effective_feed(
            venue,
            spec.feed_source,
            spec.feed_source != MarketFeedSource::SimulatedTick,
        )?;

        let mut ibkr_cfg = spec.ibkr.clone();
        if venue.is_ibkr() {
            match venue {
                ExecutionVenue::IbkrPaper => {
                    ibkr_cfg.mode = IbkrTradingMode::Paper;
                    ibkr_cfg.arm_live_trading = false;
                }
                ExecutionVenue::IbkrLive => {
                    ibkr_cfg.mode = IbkrTradingMode::Live;
                    ibkr_cfg.arm_live_trading = spec.arm_live_trading;
                }
                _ => {}
            }
            crate::ibkr::validate_pre_connect_safety(&ibkr_cfg)?;
            for comp_spec in &spec.components {
                let s = comp_spec.symbol.trim();
                if !s.is_empty() {
                    crate::ibkr::validate_ibkr_symbol_spec(s)?;
                }
            }
        }

        let mut unique_symbols_pre: Vec<String> = Vec::new();
        for comp_spec in &spec.components {
            let sym = comp_spec.symbol.trim().to_uppercase();
            let sym = if sym.is_empty() {
                "SPY".to_string()
            } else {
                sym
            };
            if !unique_symbols_pre.contains(&sym) {
                unique_symbols_pre.push(sym);
            }
        }

        let mut connected_broker: Option<(
            Box<dyn BrokerAdapter>,
            crate::brokers::BrokerAccountSnapshot,
        )> = None;
        let mut alpaca_creds: Option<BrokerCredentials> = None;
        if venue.is_ibkr() {
            let mut adapter = crate::brokers::IbkrTwsAdapter::new(venue, ibkr_cfg.clone());
            let mut acct = adapter.connect().await?;
            // Attempt an initial best-effort balance/position sync; continue cleanly if single-socket mock TWS declines a second connection.
            if let Ok(rec) = adapter.reconcile().await {
                acct = rec.account;
            }
            adapter
                .subscribe_market_data(&unique_symbols_pre, false)
                .await?;
            connected_broker = Some((Box::new(adapter), acct));
        } else if venue.requires_credentials() {
            if matches!(
                venue,
                ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive
            ) {
                if let Some(pid) = spec
                    .credential_profile
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    alpaca_creds = self.vault.load_broker_credentials(pid).ok();
                }
            }
            let mut adapter = build_api_broker_adapter_with_ws(
                venue,
                spec.credential_profile.as_deref(),
                spec.arm_live_trading,
                spec.broker_endpoint_override.as_deref(),
                spec.ws_endpoint_override.as_deref(),
                self.allow_loopback_overrides,
                &self.vault,
            )?;
            let acct = adapter.connect().await?;
            connected_broker = Some((adapter, acct));
        }

        let id = Uuid::new_v4().to_string();
        let mut exec_cfg = spec.execution.normalized();
        exec_cfg.initial_cash = spec.initial_capital.max(100.0);
        if let Some((_, ref acct)) = connected_broker {
            if acct.equity > 0.0 {
                exec_cfg.initial_cash = acct.equity;
            }
        }
        let risk_cfg = spec.risk.clone().unwrap_or(default_risk);
        let mut unique_symbols: Vec<String> = Vec::new();
        let mut children: Vec<MetaChildRuntime> = Vec::with_capacity(components.len());
        let default_cal = match venue {
            ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => ExchangeCalendar::Nyse,
            _ => ExchangeCalendar::Crypto24x7,
        };

        for (comp_spec, (project, project_dir)) in spec.components.iter().zip(components) {
            let mut merged_params: HashMap<String, Value> = project
                .manifest
                .parameters
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for (k, v) in &comp_spec.parameters {
                merged_params.insert(k.clone(), v.clone());
            }
            let sym = comp_spec.symbol.trim().to_uppercase();
            let sym = if sym.is_empty() {
                "SPY".to_string()
            } else {
                sym
            };
            if !unique_symbols.contains(&sym) {
                unique_symbols.push(sym.clone());
            }
            let mut runtime =
                build_runtime(&project, &project_dir, &runtime_dir, merged_params.clone())?;
            let mut indicators = IndicatorRegistry::new();
            let mut consolidators = ConsolidatorRegistry::new();
            let mut schedules = Vec::new();
            let mut primitives = SessionPrimitives::new(Some(project_dir), default_cal);
            let init_actions = runtime.initialize(&mut StrategyInitContext {
                parameters: &merged_params,
                indicators: &mut indicators,
                consolidators: &mut consolidators,
                schedules: &mut schedules,
                object_store: &initial_object_store,
            })?;
            for act in init_actions {
                primitives.apply_config_action(
                    &act,
                    &mut indicators,
                    &mut consolidators,
                    &initial_object_store,
                );
            }
            consolidators.set_calendar(primitives.active_calendar);
            indicators.set_calendar(primitives.active_calendar);
            children.push(MetaChildRuntime {
                name: project.manifest.name.clone(),
                symbol: sym,
                weight: comp_spec.weight.max(0.0),
                resolution: project.manifest.resolution,
                runtime,
                indicators,
                consolidators,
                primary_consolidators: HashMap::new(),
                schedules,
                primitives,
                primary_event_count: 0,
            });
        }

        let symbol_label = unique_symbols.join(",");
        let (broker_connected, broker_account, broker_endpoint) =
            if let Some((ref adapter, ref acct)) = connected_broker {
                (
                    true,
                    Some(acct.account_id.clone()),
                    Some(adapter.endpoint()),
                )
            } else {
                (
                    false,
                    Some(format!("META-{}", &spec.id[..spec.id.len().min(8)])),
                    None,
                )
            };
        let init_cash = connected_broker
            .as_ref()
            .map(|(_, a)| a.cash)
            .unwrap_or(exec_cfg.initial_cash);
        let init_positions = connected_broker
            .as_ref()
            .map(|(_, a)| a.positions.clone())
            .unwrap_or_default();
        let init_portfolio = PortfolioSnapshot {
            ts_ns: now_ns(),
            cash: init_cash,
            equity: exec_cfg.initial_cash,
            holdings_value: 0.0,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
            total_fees: 0.0,
            positions: init_positions.clone(),
            ..Default::default()
        };
        let init_snap = PaperSessionSnapshot {
            id: id.clone(),
            project_id: spec.id.clone(),
            project_name: format!("Meta: {}", spec.name),
            language: StrategyLanguage::Rhai,
            symbol: symbol_label.clone(),
            execution_venue: venue,
            feed_source: effective_feed,
            resolution: Resolution::Minute,
            tick_interval_ms: 150,
            running: true,
            kill_switch_active: risk_cfg.kill_switch_active,
            broker_connected,
            broker_account,
            broker_endpoint,
            broker_server_version: None,
            recovered_from_crash: false,
            persisted_status: Some(LiveSessionStatus::Running),
            risk_config: risk_cfg.clone(),
            portfolio: init_portfolio,
            last_tick: None,
            orderbook: None,
            microstructure: None,
            open_orders: Vec::new(),
            recent_orders: Vec::new(),
            recent_fills: Vec::new(),
            algo_orders: Vec::new(),
            logs: vec![LogEntry {
                ts_ns: now_ns(),
                level: "INFO".into(),
                message: format!(
                    "Deployed Meta-Portfolio '{}' with {} sleeve(s) on {} [feed={:?}, capital=${:.2}, symbols={symbol_label}]",
                    spec.name,
                    children.len(),
                    venue.label(),
                    effective_feed,
                    exec_cfg.initial_cash
                ),
            }],
            latency: LatencyReport::default(),
            ticks_processed: 0,
            created_at: chrono::Utc::now().to_rfc3339(),
        };

        let snap_arc = Arc::new(RwLock::new(init_snap.clone()));
        let archived_ticks = Arc::new(RwLock::new(Vec::new()));
        let (ws_tx, _) = broadcast::channel::<PaperWsEvent>(256);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<SessionCommand>(128);
        let (stop_tx, stop_rx) = watch::channel(false);

        self.sessions.insert(
            id.clone(),
            LiveSessionHandle {
                snapshot: snap_arc.clone(),
                archived_ticks: archived_ticks.clone(),
                deploy_exec: exec_cfg.clone(),
                deploy_params: HashMap::new(),
                cmd_tx,
                stop_tx: stop_tx.clone(),
                ws_tx: ws_tx.clone(),
            },
        );

        let persist_store = self.persist_store.clone();
        let alerts = self.alert_dispatcher.clone();
        let journal = self.journal.clone();
        let reconcile_interval = self.reconcile_interval;
        let sid = id.clone();
        let meta_started_at = init_snap.created_at.clone();
        let meta_cfg_json = serde_json::to_string(&spec).unwrap_or_else(|_| "{}".into());

        tokio::spawn(async move {
            let (pkt_tx, mut pkt_rx) = mpsc::channel::<LiveMarketPacket>(512);
            let ibkr_pkt_tx = if venue.is_ibkr() {
                Some(pkt_tx.clone())
            } else {
                for (i, sym) in unique_symbols.iter().enumerate() {
                    let start_px = 100.0 + (i as f64) * 50.0;
                    spawn_public_market_feed(
                        effective_feed,
                        venue,
                        sym.clone(),
                        start_px,
                        150,
                        alpaca_creds.clone(),
                        pkt_tx.clone(),
                        stop_rx.clone(),
                    );
                }
                None
            };
            drop(pkt_tx);

            let symbol_specs = SymbolPropertiesRegistry::new(&exec_cfg.base_currency, None);
            let mut portfolio = PortfolioAccountant::with_config(
                exec_cfg.initial_cash,
                exec_cfg.account_type,
                symbol_specs.clone(),
            )
            .with_fx_options(
                exec_cfg.auto_fx_sweep,
                exec_cfg.fx_spread_bps,
                exec_cfg.fx_borrow_apr_bps,
            )
            .with_equity_rules(
                ExchangeCalendar::Nyse,
                exec_cfg.enforce_t1_settlement,
                exec_cfg.allow_unsettled_buys,
                exec_cfg.enforce_gfv_block,
                exec_cfg.enforce_pdt,
            );
            if let Some((_, ref acct)) = connected_broker {
                if !acct.cash_balances.is_empty() {
                    portfolio.reset_cash_balances(acct.cash_balances.clone());
                } else if acct.cash.is_finite() {
                    portfolio.set_base_cash(acct.cash);
                }
                portfolio.positions = acct.positions.clone();
            }
            let mut risk = RiskGate::new(risk_cfg, exec_cfg.initial_cash);
            let mut kill_switch_active = risk.config.kill_switch_active;
            let mut matcher = MatchingEngine::with_symbols(exec_cfg.clone(), symbol_specs);
            let mut broker_opt = connected_broker.map(|(a, _)| a);
            let has_broker = broker_opt.is_some();
            let mut broker_open_orders: BTreeMap<String, Order> = BTreeMap::new();
            let mut broker_recent_orders: Vec<Order> = Vec::new();
            let mut broker_recent_fills: Vec<Fill> = Vec::new();
            let mut seen_fill_ids: HashSet<String> = HashSet::new();
            let mut seen_fallback_keys: HashSet<FallbackFillKey> = HashSet::new();
            let mut seen_all_fill_keys: HashSet<FallbackFillKey> = HashSet::new();
            let session_start_ts_ns = now_ns().saturating_sub(SESSION_CLOCK_SKEW_NS);
            let mut microstructure = MicrostructureRegistry::new();
            let mut object_store = initial_object_store;
            let mut last_prices: HashMap<String, f64> = HashMap::new();
            let bid_asks: HashMap<String, (f64, f64)> = HashMap::new();
            let mut algo_scheduler = crate::exec_algos::ExecAlgoScheduler::new();
            let mut tracker = LatencyTracker::new(50_000);
            let mut ticks_done = 0u64;
            let mut last_broadcast = Instant::now();
            let mut last_checkpoint = Instant::now();
            let mut stop_rx = stop_rx;

            if let Some(ref j) = journal {
                let empty_b = BTreeMap::new();
                checkpoint_session_with_dedup(
                    j.as_ref(),
                    &sid,
                    &meta_cfg_json,
                    &meta_started_at,
                    LiveSessionStatus::Running,
                    &portfolio,
                    &risk,
                    &broker_open_orders,
                    &empty_b,
                    &algo_scheduler,
                    session_start_ts_ns,
                    &seen_fill_ids,
                    &seen_fallback_keys,
                    now_ns(),
                );
            }

            let mut event_poll_timer = tokio::time::interval(Duration::from_millis(25));
            event_poll_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            event_poll_timer.tick().await;

            let mut reconcile_timer =
                tokio::time::interval(reconcile_interval.max(Duration::from_millis(20)));
            reconcile_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            reconcile_timer.tick().await;

            loop {
                let mut new_logs: Vec<LogEntry> = Vec::new();
                let mut last_tick: Option<Tick> = None;
                let mut force_broadcast = false;
                let mut do_reconcile = false;

                tokio::select! {
                    _ = event_poll_timer.tick(), if has_broker => {
                        // Wake up on quiet markets to drain private WS / TWS events.
                    }
                    _ = reconcile_timer.tick(), if has_broker => {
                        do_reconcile = true;
                    }
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    Some(cmd) = cmd_rx.recv() => {
                        force_broadcast = true;
                        let ts_ns = now_ns();
                        match cmd {
                            SessionCommand::Stop => break,
                            SessionCommand::CancelAll => {
                                if let Some(ref mut adapter) = broker_opt {
                                    if let Ok(n) = adapter.cancel_all(None).await {
                                        for _ in 0..n {
                                            risk.record_cancel();
                                        }
                                        broker_open_orders.clear();
                                    }
                                } else {
                                    let _ = matcher.cancel_all_tracked(None, ts_ns, &risk);
                                }
                            }
                            SessionCommand::CancelOrder(oid) => {
                                if let Some(ref mut adapter) = broker_opt {
                                    if adapter.cancel_order(&oid).await.is_ok() {
                                        risk.record_cancel();
                                        broker_open_orders.remove(&oid);
                                    }
                                } else {
                                    let _ = matcher.cancel_order_tracked(&oid, ts_ns, &risk);
                                }
                            }
                            SessionCommand::CancelAlgo(pid) => {
                                for cid in algo_scheduler.cancel_algo(&pid, ts_ns) {
                                    if let Some(ref mut adapter) = broker_opt {
                                        if adapter.cancel_order(&cid).await.is_ok() {
                                            risk.record_cancel();
                                            broker_open_orders.remove(&cid);
                                        }
                                    } else {
                                        let _ = matcher.cancel_order_tracked(&cid, ts_ns, &risk);
                                    }
                                }
                            }
                            SessionCommand::UpdateRisk(cfg) => {
                                risk.config = cfg.clone();
                                snap_arc.write().risk_config = cfg;
                            }
                            SessionCommand::SetKillSwitch(active) => {
                                kill_switch_active = active;
                                risk.config.kill_switch_active = active;
                                snap_arc.write().kill_switch_active = active;
                                if active {
                                    for cid in algo_scheduler.abort_all(ts_ns, "Kill switch activated") {
                                        if let Some(ref mut adapter) = broker_opt {
                                            if adapter.cancel_order(&cid).await.is_ok() {
                                                risk.record_cancel();
                                                broker_open_orders.remove(&cid);
                                            }
                                        } else {
                                            let _ = matcher.cancel_order_tracked(&cid, ts_ns, &risk);
                                        }
                                    }
                                    flatten_all_meta_positions(
                                        &sid,
                                        ts_ns,
                                        "kill-switch-flatten",
                                        &mut broker_opt,
                                        &mut matcher,
                                        &mut portfolio,
                                        &mut risk,
                                        &last_prices,
                                        &mut broker_open_orders,
                                        &mut broker_recent_orders,
                                        &mut new_logs,
                                        alerts.as_ref(),
                                    )
                                    .await;
                                    new_logs.push(LogEntry {
                                        ts_ns,
                                        level: "ERROR".into(),
                                        message: "META-PORTFOLIO KILL SWITCH ACTIVATED — cancelled open orders and flattened all positions!".into(),
                                    });
                                }
                            }
                            SessionCommand::ManualOrder(mreq) => {
                                let sym = mreq.symbol.to_uppercase();
                                let rpx = last_prices.get(&sym).copied().unwrap_or(100.0);
                                let req = OrderRequest {
                                    client_order_id: None,
                                    symbol: sym,
                                    side: mreq.side,
                                    order_type: mreq.order_type,
                                    quantity: mreq.quantity,
                                    limit_price: mreq.limit_price,
                                    stop_price: mreq.stop_price,
                                    trailing_amount: None,
                                    trailing_pct: mreq.trailing_pct,
                                    take_profit: mreq.take_profit,
                                    stop_loss: mreq.stop_loss,
                                    oco_group: None,
                                    time_in_force: TimeInForce::Gtc,
                                    post_only: false,
                                    td_mode: None,
                                    display_qty: None,
                                    parent_algo_id: None,
                                    extended_hours: false,
                                    venue: None,
                                    tag: "meta_manual".into(),
                                };
                                submit_meta_order(
                                    &sid,
                                    req,
                                    ts_ns,
                                    rpx,
                                    None,
                                    &mut broker_opt,
                                    &mut matcher,
                                    &mut portfolio,
                                    &exec_cfg,
                                    &risk,
                                    &mut broker_open_orders,
                                    &mut broker_recent_orders,
                                    &mut new_logs,
                                    alerts.as_ref(),
                                )
                                .await;
                            }
                        }
                    }
                    Some(pkt) = pkt_rx.recv() => {
                        let t0 = Instant::now();
                        let tick = pkt.tick;
                        let ts_ns = tick.ts_ns;
                        let sym = tick.symbol.to_uppercase();
                        last_prices.insert(sym.clone(), tick.price);
                        if let Some(ref book) = pkt.orderbook {
                            microstructure.update_orderbook(book);
                        }
                        microstructure.update_tick(&tick);
                        if broker_opt.is_none() {
                            let resting = matcher.match_resting_orders(
                                &MarketEvent::Tick(tick.clone()),
                                &risk,
                                &mut portfolio,
                            );
                            for (_, fill) in resting {
                                check_fill_slippage_guard(
                                    &risk,
                                    &fill,
                                    tick.price,
                                    &sid,
                                    &mut new_logs,
                                    alerts.as_ref(),
                                );
                            }
                        }
                        portfolio.mark_to_market(&last_prices);
                        let snap = portfolio.snapshot(ts_ns);
                        risk.update_equity_at(snap.equity, ts_ns);
                        if !risk.daily_loss_triggered {
                            if let Some(msg) = risk.check_daily_loss_breach(snap.equity) {
                                if let Some(disp) = &alerts {
                                    disp.emit(AlertEvent::new(
                                        format!("meta_dll:{sid}"),
                                        "daily_loss_limit",
                                        AlertSeverity::Critical,
                                        "Meta-Portfolio Daily Loss Limit Breached",
                                        msg.clone(),
                                        Some(sid.clone()),
                                    ));
                                }
                                new_logs.push(LogEntry {
                                    ts_ns,
                                    level: "ERROR".into(),
                                    message: msg,
                                });
                                if risk.config.auto_flatten_on_daily_loss {
                                    kill_switch_active = true;
                                    risk.config.kill_switch_active = true;
                                    flatten_all_meta_positions(
                                        &sid,
                                        ts_ns,
                                        "daily-loss-flatten",
                                        &mut broker_opt,
                                        &mut matcher,
                                        &mut portfolio,
                                        &mut risk,
                                        &last_prices,
                                        &mut broker_open_orders,
                                        &mut broker_recent_orders,
                                        &mut new_logs,
                                        alerts.as_ref(),
                                    )
                                    .await;
                                }
                            }
                        }

                        for child in &mut children {
                            if child.symbol != sym && !child.symbol.contains(',') {
                                continue;
                            }
                            child
                                .primitives
                                .push_event(&MarketEvent::Tick(tick.clone()));
                            let sc_acts = child
                                .primitives
                                .maybe_run_universe_selection(
                                    ts_ns,
                                    false,
                                    &snap,
                                    &mut child.indicators,
                                    &microstructure,
                                    &mut child.consolidators,
                                    &last_prices,
                                    &object_store,
                                    child.runtime.as_mut(),
                                    Some(&mut new_logs),
                                )
                                .unwrap_or_default();
                            child.primitives.evaluate_onnx_bindings(
                                &sym,
                                tick.price,
                                &microstructure,
                                &mut child.indicators,
                            );
                            let mut actions = sc_acts;
                            actions.extend(evaluate_strategy_on_tick(
                                child.runtime.as_mut(),
                                child.resolution,
                                &tick,
                                &snap,
                                &mut child.indicators,
                                &microstructure,
                                &mut child.consolidators,
                                &mut child.primary_consolidators,
                                &child.schedules,
                                &mut child.primitives,
                                &mut child.primary_event_count,
                                &last_prices,
                                &object_store,
                                &mut new_logs,
                            ));
                            child.runtime.flush_dynamic_indicators(&mut child.indicators);
                            let allow = !kill_switch_active && !risk.daily_loss_triggered;
                            for act in actions {
                                if child.primitives.apply_config_action(
                                    &act,
                                    &mut child.indicators,
                                    &mut child.consolidators,
                                    &object_store,
                                ) {
                                    continue;
                                }
                                match act.kind {
                                    StrategyActionKind::SetHoldings {
                                        symbol: s,
                                        target_weight,
                                        tag,
                                    } if allow => {
                                        if let Some(oreq) =
                                            MatchingEngine::build_target_weight_order(
                                                &s,
                                                target_weight * child.weight,
                                                format!("meta:{}:{tag}", child.name),
                                                &portfolio,
                                                &last_prices,
                                            )
                                        {
                                            let rpx = last_prices
                                                .get(&oreq.symbol.to_uppercase())
                                                .copied()
                                                .unwrap_or(tick.price);
                                            submit_meta_order(
                                                &sid,
                                                oreq,
                                                ts_ns,
                                                rpx,
                                                Some((tick.bid, tick.ask)),
                                                &mut broker_opt,
                                                &mut matcher,
                                                &mut portfolio,
                                                &exec_cfg,
                                                &risk,
                                                &mut broker_open_orders,
                                                &mut broker_recent_orders,
                                                &mut new_logs,
                                                alerts.as_ref(),
                                            )
                                            .await;
                                        }
                                    }
                                    StrategyActionKind::SubmitOrder { mut request } if allow => {
                                        request.quantity *= child.weight.max(0.0);
                                        if !request.tag.starts_with("meta:") {
                                            request.tag =
                                                format!("meta:{}:{}", child.name, request.tag);
                                        }
                                        if request.quantity > 1e-6 {
                                            let rpx = last_prices
                                                .get(&request.symbol.to_uppercase())
                                                .copied()
                                                .unwrap_or(tick.price);
                                            submit_meta_order(
                                                &sid,
                                                request,
                                                ts_ns,
                                                rpx,
                                                Some((tick.bid, tick.ask)),
                                                &mut broker_opt,
                                                &mut matcher,
                                                &mut portfolio,
                                                &exec_cfg,
                                                &risk,
                                                &mut broker_open_orders,
                                                &mut broker_recent_orders,
                                                &mut new_logs,
                                                alerts.as_ref(),
                                            )
                                            .await;
                                        }
                                    }
                                    StrategyActionKind::RebalancePortfolio { targets, tag }
                                        if allow =>
                                    {
                                        let scaled: BTreeMap<String, f64> = targets
                                            .into_iter()
                                            .map(|(k, v)| (k, v * child.weight))
                                            .collect();
                                        for oreq in MatchingEngine::build_portfolio_rebalance_orders(
                                            &scaled,
                                            &format!("meta:{}:{tag}", child.name),
                                            &portfolio,
                                            &last_prices,
                                        ) {
                                            let rpx = last_prices
                                                .get(&oreq.symbol.to_uppercase())
                                                .copied()
                                                .unwrap_or(tick.price);
                                            submit_meta_order(
                                                &sid,
                                                oreq,
                                                ts_ns,
                                                rpx,
                                                Some((tick.bid, tick.ask)),
                                                &mut broker_opt,
                                                &mut matcher,
                                                &mut portfolio,
                                                &exec_cfg,
                                                &risk,
                                                &mut broker_open_orders,
                                                &mut broker_recent_orders,
                                                &mut new_logs,
                                                alerts.as_ref(),
                                            )
                                            .await;
                                        }
                                    }
                                    StrategyActionKind::StoreSet { key, value } => {
                                        if let Some(sink) = &persist_store {
                                            sink(&key, &value);
                                        }
                                        object_store.insert(key, value);
                                    }
                                    StrategyActionKind::Log { level, message } => {
                                        new_logs.push(LogEntry {
                                            ts_ns,
                                            level,
                                            message: format!("[{}] {message}", child.name),
                                        });
                                    }
                                    _ => {}
                                }
                            }
                        }
                        last_tick = Some(tick);
                        ticks_done += 1;
                        tracker.record_ns(t0.elapsed().as_nanos() as u64);
                    }
                    else => break,
                }

                if broker_opt.is_some() {
                    let mut pending_evs = Vec::new();
                    if let Some(ref mut adapter) = broker_opt {
                        while let Ok(Some(ev)) = adapter.poll_event(Duration::ZERO).await {
                            pending_evs.push(ev);
                        }
                    }
                    let mut pending_cb_orders: Vec<Order> = Vec::new();
                    for ev in pending_evs {
                        match ev {
                            crate::brokers::BrokerEvent::Tick(tick) => {
                                if let Some(ref tx) = ibkr_pkt_tx {
                                    let _ = tx.try_send(LiveMarketPacket {
                                        tick,
                                        orderbook: None,
                                        seq_id: None,
                                        book_update_id: None,
                                        funding_rate_bps: None,
                                        next_funding_ts_ns: None,
                                        option_chain: None,
                                    });
                                }
                            }
                            crate::brokers::BrokerEvent::Account(acct) => {
                                if !acct.cash_balances.is_empty() {
                                    portfolio.reset_cash_balances(acct.cash_balances);
                                } else if acct.cash.is_finite() {
                                    portfolio.set_base_cash(acct.cash);
                                }
                                if !acct.positions.is_empty() {
                                    portfolio.positions = acct.positions;
                                }
                                force_broadcast = true;
                            }
                            crate::brokers::BrokerEvent::OrderUpdate(ord) => {
                                let prev_status = broker_open_orders
                                    .get(&ord.id)
                                    .map(|o| o.status)
                                    .or_else(|| {
                                        broker_recent_orders
                                            .iter()
                                            .rev()
                                            .find(|o| o.id == ord.id)
                                            .map(|o| o.status)
                                    });
                                let ord_cb = ord.clone();
                                push_broker_order_ring(
                                    ord,
                                    &mut broker_open_orders,
                                    &mut broker_recent_orders,
                                );
                                force_broadcast = true;
                                if prev_status != Some(ord_cb.status)
                                    && matches!(
                                        ord_cb.status,
                                        OrderStatus::Filled
                                            | OrderStatus::PartiallyFilled
                                            | OrderStatus::Cancelled
                                            | OrderStatus::RiskRejected
                                    )
                                {
                                    pending_cb_orders.push(ord_cb);
                                }
                            }
                            crate::brokers::BrokerEvent::Fill(mut fill) => {
                                if is_new_broker_fill(
                                    &fill,
                                    &mut seen_fill_ids,
                                    &mut seen_fallback_keys,
                                    &mut seen_all_fill_keys,
                                ) {
                                    let arrival_px = last_prices
                                        .get(&fill.symbol)
                                        .copied()
                                        .unwrap_or(fill.price);
                                    risk.record_fill();
                                    check_fill_slippage_guard(
                                        &risk,
                                        &fill,
                                        arrival_px,
                                        &sid,
                                        &mut new_logs,
                                        alerts.as_ref(),
                                    );
                                    portfolio.apply_fill(&mut fill);
                                    let ord_snap = synthesize_or_update_order_from_fill(
                                        &fill,
                                        &mut broker_open_orders,
                                        &mut broker_recent_orders,
                                    );
                                    broker_recent_fills.push(fill);
                                    if broker_recent_fills.len() > 200 {
                                        broker_recent_fills.remove(0);
                                    }
                                    force_broadcast = true;
                                    pending_cb_orders.push(ord_snap);
                                }
                            }
                            crate::brokers::BrokerEvent::Warning(msg) => {
                                new_logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "WARN".into(),
                                    message: msg,
                                });
                            }
                            crate::brokers::BrokerEvent::Disconnected(reason) => {
                                new_logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "ERROR".into(),
                                    message: format!(
                                        "Meta-Portfolio broker disconnected: {reason}"
                                    ),
                                });
                                force_broadcast = true;
                            }
                            _ => {}
                        }
                    }

                    if do_reconcile {
                        if let Some(ref mut adapter) = broker_opt {
                            match adapter.reconcile().await {
                                Ok(rec) => {
                                    for w in rec.warnings {
                                        new_logs.push(LogEntry {
                                            ts_ns: now_ns(),
                                            level: "WARN".into(),
                                            message: w,
                                        });
                                    }
                                    // Overwrite authoritative remote cash and positions first; do NOT
                                    // call `portfolio.apply_fill` again on top of `rec.account`.
                                    if !rec.account.cash_balances.is_empty() {
                                        portfolio
                                            .reset_cash_balances(rec.account.cash_balances.clone());
                                    } else if rec.account.cash.is_finite() {
                                        portfolio.set_base_cash(rec.account.cash);
                                    }
                                    portfolio.positions = rec.account.positions;
                                    for o in rec.open_orders {
                                        broker_open_orders.insert(o.id.clone(), o);
                                    }
                                    portfolio.mark_to_market(&last_prices);
                                    for fill in rec.recent_fills {
                                        if fill.ts_ns < session_start_ts_ns {
                                            continue;
                                        }
                                        if is_new_broker_fill(
                                            &fill,
                                            &mut seen_fill_ids,
                                            &mut seen_fallback_keys,
                                            &mut seen_all_fill_keys,
                                        ) {
                                            let arrival_px = last_prices
                                                .get(&fill.symbol)
                                                .copied()
                                                .unwrap_or(fill.price);
                                            risk.record_fill();
                                            check_fill_slippage_guard(
                                                &risk,
                                                &fill,
                                                arrival_px,
                                                &sid,
                                                &mut new_logs,
                                                alerts.as_ref(),
                                            );
                                            let ord_snap = synthesize_or_update_order_from_fill(
                                                &fill,
                                                &mut broker_open_orders,
                                                &mut broker_recent_orders,
                                            );
                                            broker_recent_fills.push(fill);
                                            if broker_recent_fills.len() > 200 {
                                                broker_recent_fills.remove(0);
                                            }
                                            force_broadcast = true;
                                            pending_cb_orders.push(ord_snap);
                                        }
                                    }
                                }
                                Err(err) => {
                                    new_logs.push(LogEntry {
                                        ts_ns: now_ns(),
                                        level: "WARN".into(),
                                        message: format!("Reconciliation warning: {err}"),
                                    });
                                }
                            }
                        }
                    }

                    for cb_ord in pending_cb_orders {
                        let cb_ts = if cb_ord.updated_ts_ns > 0 {
                            cb_ord.updated_ts_ns
                        } else {
                            now_ns()
                        };
                        let tag_matches: Vec<usize> = children
                            .iter()
                            .enumerate()
                            .filter(|(_, c)| cb_ord.tag.starts_with(&format!("meta:{}:", c.name)))
                            .map(|(i, _)| i)
                            .collect();
                        let target_indices: Vec<usize> = if !tag_matches.is_empty() {
                            tag_matches
                        } else {
                            children
                                .iter()
                                .enumerate()
                                .filter(|(_, c)| {
                                    c.symbol
                                        .split(',')
                                        .any(|s| s.trim().eq_ignore_ascii_case(&cb_ord.symbol))
                                })
                                .map(|(i, _)| i)
                                .collect()
                        };
                        portfolio.mark_to_market(&last_prices);
                        let cb_snap = portfolio.snapshot(cb_ts);
                        let allow_follow_up = !kill_switch_active
                            && !risk.daily_loss_triggered
                            && 1 <= MAX_LIVE_EVENT_CHAIN_DEPTH;
                        for ci in target_indices {
                            let child = &mut children[ci];
                            let follow_acts = dispatch_live_order_event(
                                child.runtime.as_mut(),
                                &cb_ord,
                                cb_ts,
                                &cb_snap,
                                &child.indicators,
                                &microstructure,
                                &last_prices,
                                &mut object_store,
                                persist_store.as_ref(),
                                &child.primitives.shared_history,
                                &mut new_logs,
                            );
                            child
                                .runtime
                                .flush_dynamic_indicators(&mut child.indicators);
                            let scaled_acts: Vec<StrategyAction> = follow_acts
                                .into_iter()
                                .map(|mut a| {
                                    match &mut a.kind {
                                        StrategyActionKind::SubmitOrder { request } => {
                                            request.quantity *= child.weight.max(0.0);
                                            if !request.tag.starts_with("meta:") {
                                                request.tag =
                                                    format!("meta:{}:{}", child.name, request.tag);
                                            }
                                        }
                                        StrategyActionKind::SetHoldings {
                                            target_weight,
                                            tag,
                                            ..
                                        } => {
                                            *target_weight *= child.weight;
                                            if !tag.starts_with("meta:") {
                                                *tag = format!("meta:{}:{tag}", child.name);
                                            }
                                        }
                                        StrategyActionKind::RebalancePortfolio { targets, tag } => {
                                            for v in targets.values_mut() {
                                                *v *= child.weight;
                                            }
                                            if !tag.starts_with("meta:") {
                                                *tag = format!("meta:{}:{tag}", child.name);
                                            }
                                        }
                                        _ => {}
                                    }
                                    a
                                })
                                .collect();
                            if let Some(ref mut adapter) = broker_opt {
                                let default_px = last_prices
                                    .get(&cb_ord.symbol.to_uppercase())
                                    .copied()
                                    .unwrap_or(cb_ord.avg_fill_price.max(0.01));
                                execute_broker_action_queue(
                                    &sid,
                                    scaled_acts,
                                    default_px,
                                    cb_ts,
                                    allow_follow_up,
                                    adapter.as_mut(),
                                    &risk,
                                    &portfolio,
                                    &exec_cfg,
                                    &last_prices,
                                    &bid_asks,
                                    &mut algo_scheduler,
                                    &mut child.indicators,
                                    &mut child.consolidators,
                                    &mut child.primary_consolidators,
                                    &mut child.schedules,
                                    &mut child.primitives,
                                    &mut object_store,
                                    persist_store.as_ref(),
                                    &mut broker_open_orders,
                                    &mut broker_recent_orders,
                                    &mut new_logs,
                                    alerts.as_ref(),
                                )
                                .await;
                            }
                        }
                    }
                }

                if force_broadcast || last_broadcast.elapsed() >= Duration::from_millis(150) {
                    last_broadcast = Instant::now();
                    let ts_ns = now_ns();
                    portfolio.settle_due_cash(ts_ns);
                    portfolio.mark_to_market(&last_prices);
                    let end_snap = portfolio.snapshot(ts_ns);
                    let snapshot_copy = {
                        let mut s = snap_arc.write();
                        s.portfolio = end_snap;
                        if last_tick.is_some() {
                            s.last_tick = last_tick;
                        }
                        if broker_opt.is_some() {
                            s.open_orders = broker_open_orders.values().cloned().collect();
                            s.recent_orders = broker_recent_orders
                                .iter()
                                .rev()
                                .take(120)
                                .cloned()
                                .collect();
                            s.recent_fills = broker_recent_fills
                                .iter()
                                .rev()
                                .take(120)
                                .cloned()
                                .collect();
                        } else {
                            s.open_orders = matcher.open_orders.clone();
                            s.recent_orders =
                                matcher.all_orders.iter().rev().take(120).cloned().collect();
                            s.recent_fills =
                                matcher.fills.iter().rev().take(120).cloned().collect();
                        }
                        s.latency = tracker.report();
                        s.ticks_processed = ticks_done;
                        s.kill_switch_active = kill_switch_active;
                        if !new_logs.is_empty() {
                            s.logs.extend(new_logs);
                            if s.logs.len() > 200 {
                                let drain = s.logs.len() - 200;
                                s.logs.drain(0..drain);
                            }
                        }
                        s.clone()
                    };
                    let _ = ws_tx.send(PaperWsEvent::Snapshot {
                        snapshot: snapshot_copy,
                    });
                }
                if last_checkpoint.elapsed() >= Duration::from_secs(2) {
                    if let Some(ref j) = journal {
                        last_checkpoint = Instant::now();
                        let deferred = broker_opt
                            .as_ref()
                            .map(|a| a.export_deferred_brackets())
                            .unwrap_or_default();
                        let open_map: BTreeMap<String, Order> = if broker_opt.is_some() {
                            broker_open_orders.clone()
                        } else {
                            matcher
                                .open_orders
                                .iter()
                                .map(|o| (o.id.clone(), o.clone()))
                                .collect()
                        };
                        checkpoint_session_with_dedup(
                            j.as_ref(),
                            &sid,
                            &meta_cfg_json,
                            &meta_started_at,
                            LiveSessionStatus::Running,
                            &portfolio,
                            &risk,
                            &open_map,
                            &deferred,
                            &algo_scheduler,
                            session_start_ts_ns,
                            &seen_fill_ids,
                            &seen_fallback_keys,
                            now_ns(),
                        );
                    }
                }
            }
            if let Some(ref j) = journal {
                let deferred = broker_opt
                    .as_ref()
                    .map(|a| a.export_deferred_brackets())
                    .unwrap_or_default();
                let open_map: BTreeMap<String, Order> = if broker_opt.is_some() {
                    broker_open_orders.clone()
                } else {
                    matcher
                        .open_orders
                        .iter()
                        .map(|o| (o.id.clone(), o.clone()))
                        .collect()
                };
                checkpoint_session_with_dedup(
                    j.as_ref(),
                    &sid,
                    &meta_cfg_json,
                    &meta_started_at,
                    LiveSessionStatus::Stopped,
                    &portfolio,
                    &risk,
                    &open_map,
                    &deferred,
                    &algo_scheduler,
                    session_start_ts_ns,
                    &seen_fill_ids,
                    &seen_fallback_keys,
                    now_ns(),
                );
            }
            if let Some(ref mut adapter) = broker_opt {
                let _ = adapter.disconnect().await;
            }
            let _ = stop_tx.send(true);
            for child in &mut children {
                let _ = child.runtime.shutdown();
            }
            let mut s = snap_arc.write();
            s.running = false;
            s.broker_connected = false;
        });

        Ok(init_snap)
    }

    pub async fn submit_manual_order(&self, id: &str, req: ManualOrderRequest) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::ManualOrder(req))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn cancel_order(&self, id: &str, order_id: String) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::CancelOrder(order_id))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn cancel_algo(&self, id: &str, parent_id: String) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::CancelAlgo(parent_id))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn set_kill_switch(&self, id: &str, active: bool) -> Result<()> {
        let (tx, sym) = self
            .sessions
            .get(id)
            .map(|e| {
                (
                    e.value().cmd_tx.clone(),
                    e.value().snapshot.read().symbol.clone(),
                )
            })
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::SetKillSwitch(active))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))?;
        if active {
            if let Some(disp) = &self.alert_dispatcher {
                disp.emit(AlertEvent::new(
                    format!("kill:{id}"),
                    "kill_switch",
                    AlertSeverity::Critical,
                    "Kill Switch Activated",
                    format!("Kill switch engaged on session {id} ({sym}); cancelling orders and flattening positions."),
                    Some(id.to_string()),
                ));
            }
        }
        Ok(())
    }

    pub async fn update_risk(&self, id: &str, cfg: RiskConfig) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::UpdateRisk(cfg))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn cancel_all(&self, id: &str) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::CancelAll)
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn stop(&self, id: &str) -> Result<()> {
        let (stop_tx, cmd_tx, snap_arc) = {
            let entry = self
                .sessions
                .get(id)
                .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
            (
                entry.value().stop_tx.clone(),
                entry.value().cmd_tx.clone(),
                entry.value().snapshot.clone(),
            )
        };
        let _ = stop_tx.send(true);
        let _ = cmd_tx.send(SessionCommand::Stop).await;
        for _ in 0..25 {
            if !snap_arc.read().running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if let Some(ref j) = self.journal {
            let _ = j.mark_session_status(id, LiveSessionStatus::Stopped);
        }
        if let Some(root) = &self.archive_data_root {
            if let Ok(arch) = self.build_session_archive(id) {
                let _ = save_session_archive(root, &arch);
            }
        }
        Ok(())
    }

    pub fn delete_stopped(&self, id: &str) -> Result<()> {
        {
            let entry = self
                .sessions
                .get(id)
                .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
            if entry.value().snapshot.read().running {
                return Err(anyhow!(
                    "Cannot delete active execution session {id}; stop the session first"
                ));
            }
        }
        self.sessions.remove(id);
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn flatten_all_meta_positions(
    session_id: &str,
    ts_ns: i64,
    tag: &str,
    broker_opt: &mut Option<Box<dyn BrokerAdapter>>,
    matcher: &mut MatchingEngine,
    portfolio: &mut PortfolioAccountant,
    risk: &mut RiskGate,
    last_prices: &HashMap<String, f64>,
    broker_open_orders: &mut BTreeMap<String, Order>,
    broker_recent_orders: &mut Vec<Order>,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    if let Some(ref mut adapter) = broker_opt {
        let prev_open = broker_open_orders.len();
        match adapter.flatten_all(None).await {
            Ok(ords) => {
                for _ in 0..prev_open {
                    risk.record_cancel();
                }
                broker_open_orders.clear();
                for o in ords {
                    push_broker_order_ring(o, broker_open_orders, broker_recent_orders);
                }
            }
            Err(err) => {
                logs.push(LogEntry {
                    ts_ns,
                    level: "ERROR".into(),
                    message: format!(
                        "Meta-portfolio broker flatten_all failed on {}: {err}",
                        adapter.venue().label()
                    ),
                });
            }
        }
    } else {
        matcher.cancel_all_tracked(None, ts_ns, risk);
        let targets: Vec<(String, f64)> = portfolio
            .positions
            .iter()
            .filter(|(_, p)| p.quantity.abs() > 1e-12)
            .map(|(s, p)| (s.clone(), p.quantity))
            .collect();
        let orig_ks = risk.config.kill_switch_active;
        risk.config.kill_switch_active = false;
        for (psym, qty) in targets {
            let rpx = last_prices.get(&psym).copied().unwrap_or(100.0);
            let mut req = OrderRequest::simple(
                psym,
                if qty > 0.0 {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                },
                OrderType::Market,
                qty.abs(),
            );
            req.time_in_force = TimeInForce::Ioc;
            req.tag = tag.to_string();
            let (_, fill_opt) = matcher.submit_order(req, ts_ns, rpx, None, false, risk, portfolio);
            if let Some(fill) = fill_opt {
                check_fill_slippage_guard(risk, &fill, rpx, session_id, logs, alerts);
            }
        }
        risk.config.kill_switch_active = orig_ks;
    }
}

#[allow(clippy::too_many_arguments)]
async fn submit_meta_order(
    session_id: &str,
    mut req: OrderRequest,
    ts_ns: i64,
    ref_px: f64,
    bid_ask: Option<(f64, f64)>,
    broker_opt: &mut Option<Box<dyn BrokerAdapter>>,
    matcher: &mut MatchingEngine,
    portfolio: &mut PortfolioAccountant,
    exec_cfg: &ExecutionConfig,
    risk: &RiskGate,
    broker_open_orders: &mut BTreeMap<String, Order>,
    broker_recent_orders: &mut Vec<Order>,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    if let Some(ref mut adapter) = broker_opt {
        let props = portfolio.symbols.resolve(&req.symbol);
        if let Some(lp) = req.limit_price {
            req.limit_price = Some(props.quantize_passive_quote_price(lp, req.side));
        }
        req.quantity = props.quantize_qty_toward_zero(req.quantity);
        let snap = portfolio.snapshot(ts_ns);
        let open_vec: Vec<Order> = broker_open_orders.values().cloned().collect();
        let dec = risk.check_order_with_specs_at(
            &req,
            ref_px,
            &snap,
            exec_cfg,
            &open_vec,
            &portfolio.symbols,
            ts_ns,
        );
        if !dec.approved {
            let reason = dec.reason.unwrap_or_else(|| "rejected".into());
            emit_throttle_alert(alerts, session_id, &reason);
            logs.push(LogEntry {
                ts_ns,
                level: "RISK".into(),
                message: format!(
                    "Blocked {} {:?} {:.4}: {}",
                    req.symbol, req.side, req.quantity, reason
                ),
            });
            return;
        }
        match adapter.submit_order(&req, ref_px).await {
            Ok(ord) => push_broker_order_ring(ord, broker_open_orders, broker_recent_orders),
            Err(err) => logs.push(LogEntry {
                ts_ns,
                level: "ERROR".into(),
                message: format!(
                    "Meta-portfolio broker submit failed ({}): {err}",
                    adapter.venue().label()
                ),
            }),
        }
    } else {
        let (ord, fill_opt) =
            matcher.submit_order(req, ts_ns, ref_px, bid_ask, false, risk, portfolio);
        if let Some(reason) = &ord.reject_reason {
            emit_throttle_alert(alerts, session_id, reason);
            logs.push(LogEntry {
                ts_ns,
                level: "WARN".into(),
                message: format!("Risk rejected {}: {}", ord.symbol, reason),
            });
        }
        if let Some(fill) = fill_opt {
            check_fill_slippage_guard(risk, &fill, ref_px, session_id, logs, alerts);
        }
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    use quantlab_core::Bar;
    use quantlab_runtime::RuntimeContextView;

    struct CountingRuntime {
        bar_count: usize,
        schedule_hits: Vec<String>,
        tick_count: usize,
    }

    impl StrategyRuntime for CountingRuntime {
        fn language(&self) -> StrategyLanguage {
            StrategyLanguage::Rhai
        }
        fn initialize(
            &mut self,
            _ctx: &mut StrategyInitContext<'_>,
        ) -> Result<Vec<StrategyAction>> {
            Ok(Vec::new())
        }
        fn on_bar(
            &mut self,
            _bar: &Bar,
            _view: &RuntimeContextView<'_>,
        ) -> Result<Vec<StrategyAction>> {
            self.bar_count += 1;
            Ok(Vec::new())
        }
        fn on_tick(
            &mut self,
            _tick: &Tick,
            _view: &RuntimeContextView<'_>,
        ) -> Result<Vec<StrategyAction>> {
            self.tick_count += 1;
            Ok(Vec::new())
        }
        fn on_schedule(
            &mut self,
            name: &str,
            _view: &RuntimeContextView<'_>,
        ) -> Result<Vec<StrategyAction>> {
            self.schedule_hits.push(name.to_string());
            Ok(Vec::new())
        }
        fn on_order_event(
            &mut self,
            _order: &Order,
            _view: &RuntimeContextView<'_>,
        ) -> Result<Vec<StrategyAction>> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn minute_resolution_does_not_feed_indicators_per_tick_and_fires_schedules_on_bars() {
        let mut rt = CountingRuntime {
            bar_count: 0,
            schedule_hits: Vec::new(),
            tick_count: 0,
        };
        let mut indicators = IndicatorRegistry::new();
        let sma_key = indicators.register_sma("AAPL", 2);
        let mut consolidators = ConsolidatorRegistry::new();
        let mut primary_cons = HashMap::new();
        let schedules = vec![(2usize, "rebalance".to_string())];
        let mut primitives =
            SessionPrimitives::new(None, quantlab_core::ExchangeCalendar::Crypto24x7);
        let mut primary_events = 0usize;
        let last_prices = HashMap::from([("AAPL".to_string(), 100.0)]);
        let object_store = HashMap::new();
        let snap = PortfolioAccountant::new(100_000.0).snapshot(0);
        let micro = MicrostructureRegistry::new();
        let mut logs = Vec::new();

        // Feed 10 ticks all within minute 0 (t = 10s..55s): SMA(2) must NOT become ready, on_bar = 0!
        for i in 0..10 {
            let tick = Tick {
                symbol: "AAPL".into(),
                ts_ns: (10 + i * 5) * 1_000_000_000,
                price: 100.0 + i as f64,
                size: 10.0,
                bid: 100.0,
                ask: 100.1,
                bid_size: 10.0,
                ask_size: 10.0,
            };
            evaluate_strategy_on_tick(
                &mut rt,
                Resolution::Minute,
                &tick,
                &snap,
                &mut indicators,
                &micro,
                &mut consolidators,
                &mut primary_cons,
                &schedules,
                &mut primitives,
                &mut primary_events,
                &last_prices,
                &object_store,
                &mut logs,
            );
        }
        assert_eq!(rt.tick_count, 10);
        assert_eq!(
            rt.bar_count, 0,
            "Minute resolution must not call on_bar mid-minute"
        );
        assert!(
            !indicators.get(&sma_key).unwrap().ready,
            "SMA(2) must not be fed on raw L1 ticks in Minute resolution"
        );

        // Tick at t = 65s closes Minute 0 bar (bar 1, close=109)
        let tick_m1 = Tick {
            symbol: "AAPL".into(),
            ts_ns: 65 * 1_000_000_000,
            price: 111.0,
            size: 10.0,
            bid: 111.0,
            ask: 111.1,
            bid_size: 10.0,
            ask_size: 10.0,
        };
        evaluate_strategy_on_tick(
            &mut rt,
            Resolution::Minute,
            &tick_m1,
            &snap,
            &mut indicators,
            &micro,
            &mut consolidators,
            &mut primary_cons,
            &schedules,
            &mut primitives,
            &mut primary_events,
            &last_prices,
            &object_store,
            &mut logs,
        );
        assert_eq!(rt.bar_count, 1);
        assert!(!indicators.get(&sma_key).unwrap().ready);
        assert!(rt.schedule_hits.is_empty());

        // Tick at t = 125s closes Minute 1 bar (bar 2, close=111) -> SMA(2) ready = (109+111)/2 = 110, schedule fires!
        let tick_m2 = Tick {
            symbol: "AAPL".into(),
            ts_ns: 125 * 1_000_000_000,
            price: 120.0,
            size: 10.0,
            bid: 120.0,
            ask: 120.1,
            bid_size: 10.0,
            ask_size: 10.0,
        };
        evaluate_strategy_on_tick(
            &mut rt,
            Resolution::Minute,
            &tick_m2,
            &snap,
            &mut indicators,
            &micro,
            &mut consolidators,
            &mut primary_cons,
            &schedules,
            &mut primitives,
            &mut primary_events,
            &last_prices,
            &object_store,
            &mut logs,
        );
        assert_eq!(rt.bar_count, 2);
        let sma_val = indicators.get(&sma_key).unwrap();
        assert!(sma_val.ready);
        assert!((sma_val.value - 110.0).abs() < 1e-9);
        assert_eq!(rt.schedule_hits, vec!["rebalance".to_string()]);
    }

    #[test]
    fn unified_reconciler_dedups_fills_and_preserves_order_synthesis() {
        let mut seen_ids = HashSet::new();
        let mut seen_fb = HashSet::new();
        let mut seen_all = HashSet::new();
        let fill = Fill {
            fill_id: "ib-e-exec-1".into(),
            order_id: "ib-1".into(),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            quantity: 500.0,
            price: 100.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 1_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        assert!(is_new_broker_fill(
            &fill,
            &mut seen_ids,
            &mut seen_fb,
            &mut seen_all
        ));
        assert!(!is_new_broker_fill(
            &fill,
            &mut seen_ids,
            &mut seen_fb,
            &mut seen_all
        ));
        let mut open = BTreeMap::new();
        let mut recent = Vec::new();
        let ord = synthesize_or_update_order_from_fill(&fill, &mut open, &mut recent);
        assert_eq!(ord.status, OrderStatus::Filled);
        assert!((ord.filled_qty - 500.0).abs() < 1e-6);
        assert!(open.is_empty());
    }

    #[tokio::test]
    async fn enforces_active_session_quota_and_delete_stopped() {
        use quantlab_runtime::StrategyProjectStore;

        let tmp = std::env::temp_dir().join(format!("quantlab_paper_quota_{}", Uuid::new_v4()));
        let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let store =
            StrategyProjectStore::open_with_workspace(&repo_root, &tmp.join("workspace")).unwrap();
        let proj = store.get_project("sma_crossover_rhai").unwrap();
        let proj_dir = store.project_dir(&proj.id).unwrap();
        let runtime_dir = repo_root.join("runtime");

        let mgr = PaperEngineManager::new().with_max_active_sessions(2);
        let mk_req = || PaperDeployRequest {
            project_id: proj.id.clone(),
            symbol: "SPY".into(),
            execution_venue: ExecutionVenue::LocalPaper,
            feed_source: MarketFeedSource::SimulatedTick,
            resolution: Some(Resolution::Second),
            tick_interval_ms: 250,
            start_price: 480.0,
            parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            risk: Some(RiskConfig::default()),
            ibkr: IbkrConfig::default(),
            credential_profile: None,
            arm_live_trading: false,
            broker_endpoint_override: None,
            ws_endpoint_override: None,
            extra_venues: Vec::new(),
            ..Default::default()
        };

        let s1 = mgr
            .deploy(
                proj.clone(),
                proj_dir.clone(),
                runtime_dir.clone(),
                mk_req(),
                HashMap::new(),
            )
            .await
            .unwrap();
        let s2 = mgr
            .deploy(
                proj.clone(),
                proj_dir.clone(),
                runtime_dir.clone(),
                mk_req(),
                HashMap::new(),
            )
            .await
            .unwrap();

        // 3rd active session must be rejected by the quota guard
        let third_err = mgr
            .deploy(
                proj.clone(),
                proj_dir.clone(),
                runtime_dir.clone(),
                mk_req(),
                HashMap::new(),
            )
            .await
            .unwrap_err();
        assert!(third_err.to_string().contains("Maximum concurrent active"));

        // Active session cannot be deleted before stopping
        assert!(mgr.delete_stopped(&s1.id).is_err());

        // Stopping s1 frees quota and enables deletion
        mgr.stop(&s1.id).await.unwrap();
        mgr.delete_stopped(&s1.id).unwrap();
        assert!(mgr.get(&s1.id).is_err());

        let s3 = mgr
            .deploy(
                proj.clone(),
                proj_dir.clone(),
                runtime_dir.clone(),
                mk_req(),
                HashMap::new(),
            )
            .await
            .unwrap();
        mgr.stop(&s2.id).await.unwrap();
        mgr.stop(&s3.id).await.unwrap();
        mgr.delete_stopped(&s2.id).unwrap();
        mgr.delete_stopped(&s3.id).unwrap();
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn issue_22_ibkr_dispatch_and_symbol_properties_quantization() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_orders = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<String>>::new()));
        let seen_cancels = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let seen_orders_bg = seen_orders.clone();
        let seen_cancels_bg = seen_cancels.clone();

        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut magic = [0u8; 4];
            s.read_exact(&mut magic).await.unwrap();
            async fn read_f(st: &mut tokio::net::TcpStream) -> Option<Vec<String>> {
                let mut lb = [0u8; 4];
                st.read_exact(&mut lb).await.ok()?;
                let len = u32::from_be_bytes(lb) as usize;
                let mut buf = vec![0u8; len];
                st.read_exact(&mut buf).await.ok()?;
                if buf.last() == Some(&0) {
                    buf.pop();
                }
                Some(
                    buf.split(|&b| b == 0)
                        .map(|x| String::from_utf8_lossy(x).into_owned())
                        .collect(),
                )
            }
            async fn write_f(st: &mut tokio::net::TcpStream, fields: &[&str]) {
                let total_len: usize = fields.iter().map(|x| x.len() + 1).sum();
                let mut out = Vec::with_capacity(4 + total_len);
                out.extend_from_slice(&(total_len as u32).to_be_bytes());
                for f in fields {
                    out.extend_from_slice(f.as_bytes());
                    out.push(0);
                }
                let _ = st.write_all(&out).await;
            }
            let _ver = read_f(&mut s).await;
            write_f(&mut s, &["176", "20261229 09:30:00 America/New_York"]).await;
            let _start_api = read_f(&mut s).await;
            write_f(&mut s, &["15", "1", "DU1234567"]).await;
            write_f(&mut s, &["9", "1", "100"]).await;
            while let Some(frame) = read_f(&mut s).await {
                if frame.first().map(String::as_str) == Some("3") {
                    seen_orders_bg.lock().await.push(frame);
                } else if frame.first().map(String::as_str) == Some("4") {
                    if let Some(id) = frame.get(2) {
                        seen_cancels_bg.lock().await.push(id.clone());
                    }
                }
            }
        });

        let ibkr_cfg = IbkrConfig {
            host: "127.0.0.1".into(),
            port,
            client_id: 22,
            mode: IbkrTradingMode::Paper,
            expected_account: "DU1234567".into(),
            ..Default::default()
        };
        let mut ib_adapter = IbkrTwsAdapter::new(ExecutionVenue::IbkrPaper, ibkr_cfg);
        ib_adapter.connect().await.unwrap();

        let mut custom_spec = quantlab_core::SymbolProperties::preset_for("ES");
        custom_spec.asset_class = quantlab_core::AssetClass::Futures;
        custom_spec.tick_size = 0.25;
        custom_spec.lot_size = 5.0;
        custom_spec.min_order_qty = 5.0;
        custom_spec.contract_multiplier = 50.0;

        let mut exec_cfg = ExecutionConfig::default();
        exec_cfg
            .symbol_properties
            .insert("ES".into(), custom_spec.clone());

        let mut portfolio = PortfolioAccountant::new(100_000.0);
        portfolio.symbols.upsert(custom_spec);
        let init_pos = quantlab_core::Position {
            symbol: "ES".into(),
            quantity: 10.0,
            avg_cost: 5000.0,
            market_price: 5000.0,
            market_value: 10.0 * 5000.0 * 50.0,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
        };
        portfolio.positions.insert("ES".into(), init_pos.clone());
        let mut init_positions = BTreeMap::new();
        init_positions.insert("ES".into(), init_pos);
        ib_adapter.restore_account_state(
            &crate::brokers::BrokerAccountSnapshot {
                account_id: "DU1234567".into(),
                currency: "USD".into(),
                cash: 100_000.0,
                equity: 100_000.0,
                buying_power: None,
                positions: init_positions,
                cash_balances: BTreeMap::new(),
            },
            &[],
        );

        let mut last_prices = HashMap::new();
        last_prices.insert("ES".into(), 5000.13);
        let bid_asks = HashMap::new();
        let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
        let mut algo_sched = crate::exec_algos::ExecAlgoScheduler::new();
        let mut open_orders = BTreeMap::new();
        let mut recent_orders = Vec::new();
        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::default();
        let mut primary_consolidators = HashMap::new();
        let mut primitives =
            SessionPrimitives::new(None, quantlab_core::ExchangeCalendar::Crypto24x7);
        let mut schedules = Vec::new();
        let mut object_store = HashMap::new();
        let mut logs = Vec::new();

        // Dispatch QuoteTwoSided (unquantized qty=12.7 -> lot=5 -> 10, prices -> tick=0.25),
        // CancelOrder (for the first quoted order id), and Liquidate
        let quote_action = StrategyAction {
            kind: StrategyActionKind::QuoteTwoSided {
                symbol: "ES".into(),
                bid_price: Some(4999.13),
                bid_size: 12.7,
                ask_price: Some(5001.18),
                ask_size: 12.7,
                price_tolerance_bps: 0.5,
                tag: "mm-q".into(),
            },
        };
        execute_broker_action_queue(
            "issue22",
            vec![quote_action],
            5000.0,
            1,
            true,
            &mut ib_adapter,
            &risk,
            &portfolio,
            &exec_cfg,
            &last_prices,
            &bid_asks,
            &mut algo_sched,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut schedules,
            &mut primitives,
            &mut object_store,
            None,
            &mut open_orders,
            &mut recent_orders,
            &mut logs,
            None,
        )
        .await;

        let first_ql_id = open_orders.keys().next().cloned().unwrap();
        let first_ib_id: i64 = first_ql_id.strip_prefix("ib-").unwrap().parse().unwrap();

        execute_broker_action_queue(
            "issue22",
            vec![
                StrategyAction {
                    kind: StrategyActionKind::CancelOrder {
                        order_id: first_ql_id,
                    },
                },
                StrategyAction {
                    kind: StrategyActionKind::Liquidate {
                        symbol: Some("ES".into()),
                        tag: "liq".into(),
                    },
                },
            ],
            5000.0,
            2,
            true,
            &mut ib_adapter,
            &risk,
            &portfolio,
            &exec_cfg,
            &last_prices,
            &bid_asks,
            &mut algo_sched,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut schedules,
            &mut primitives,
            &mut object_store,
            None,
            &mut open_orders,
            &mut recent_orders,
            &mut logs,
            None,
        )
        .await;

        tokio::time::sleep(Duration::from_millis(80)).await;
        let orders = seen_orders.lock().await;
        assert_eq!(
            orders.len(),
            3,
            "Expected 2 quote legs + 1 liquidate order, got {}",
            orders.len()
        );
        // Verify bid quote leg was quantized to lot_size=5 -> qty=10 and tick_size=0.25 -> 4999.0 or 4999.25
        let bid_frame = &orders[0];
        let buy_idx = bid_frame
            .iter()
            .position(|s| s == "BUY")
            .expect("expected BUY leg in placeOrder frame");
        let bid_qty: f64 = bid_frame[buy_idx + 1].parse().unwrap();
        assert!(
            (bid_qty - 10.0).abs() < 1e-6,
            "Expected quantized lot qty 10, got {bid_qty}"
        );
        assert_eq!(bid_frame[buy_idx + 2], "LMT");
        let bid_lmt: f64 = bid_frame[buy_idx + 3].parse().unwrap();
        assert!(
            ((bid_lmt / 0.25) - (bid_lmt / 0.25).round()).abs() < 1e-6,
            "Expected bid price aligned to 0.25 tick, got {bid_lmt}"
        );

        let cancels = seen_cancels.lock().await;
        assert!(
            cancels.contains(&first_ib_id.to_string()),
            "Expected CancelOrder frame for {first_ib_id}, got {:?}",
            *cancels
        );
    }

    #[tokio::test]
    async fn v321_combo_risk_gate_and_ibkr_bag_con_id_oms_tracking() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_orders = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<String>>::new()));
        let seen_orders_bg = seen_orders.clone();

        tokio::spawn(async move {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            let mut magic = [0u8; 4];
            s.read_exact(&mut magic).await.unwrap();
            async fn read_f(st: &mut tokio::net::TcpStream) -> Option<Vec<String>> {
                let mut lb = [0u8; 4];
                st.read_exact(&mut lb).await.ok()?;
                let len = u32::from_be_bytes(lb) as usize;
                let mut buf = vec![0u8; len];
                st.read_exact(&mut buf).await.ok()?;
                if buf.last() == Some(&0) {
                    buf.pop();
                }
                Some(
                    buf.split(|&b| b == 0)
                        .map(|x| String::from_utf8_lossy(x).into_owned())
                        .collect(),
                )
            }
            async fn write_f(st: &mut tokio::net::TcpStream, fields: &[&str]) {
                let total_len: usize = fields.iter().map(|x| x.len() + 1).sum();
                let mut out = Vec::with_capacity(4 + total_len);
                out.extend_from_slice(&(total_len as u32).to_be_bytes());
                for f in fields {
                    out.extend_from_slice(f.as_bytes());
                    out.push(0);
                }
                let _ = st.write_all(&out).await;
            }
            let _ver = read_f(&mut s).await;
            write_f(&mut s, &["176", "20261229 09:30:00 America/New_York"]).await;
            let _start_api = read_f(&mut s).await;
            write_f(&mut s, &["15", "1", "DU1234567"]).await;
            write_f(&mut s, &["9", "1", "200"]).await;
            while let Some(frame) = read_f(&mut s).await {
                if frame.first().map(String::as_str) == Some("3") {
                    seen_orders_bg.lock().await.push(frame);
                }
            }
        });

        let ibkr_cfg = IbkrConfig {
            host: "127.0.0.1".into(),
            port,
            client_id: 38,
            mode: IbkrTradingMode::Paper,
            expected_account: "DU1234567".into(),
            ..Default::default()
        };
        let mut ib_adapter = IbkrTwsAdapter::new(ExecutionVenue::IbkrPaper, ibkr_cfg);
        ib_adapter.connect().await.unwrap();
        let exec_cfg = ExecutionConfig::default();
        let portfolio = PortfolioAccountant::new(100_000.0);
        let mut last_prices = HashMap::new();
        last_prices.insert("SPY".into(), 500.0);
        let mut risk_ks = RiskConfig::default();
        risk_ks.kill_switch_active = true;
        let risk_blocked = RiskGate::new(risk_ks.clone(), 100_000.0);
        let risk_ok = RiskGate::new(RiskConfig::default(), 100_000.0);
        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::default();
        let mut primary_consolidators = HashMap::new();
        let mut primitives =
            SessionPrimitives::new(None, quantlab_core::ExchangeCalendar::Crypto24x7);
        let mut schedules = Vec::new();
        let mut object_store = HashMap::new();
        let mut logs = Vec::new();

        let combo_missing_con = quantlab_core::ComboOrderRequest {
            combo_id: Some("bag-miss".into()),
            kind: quantlab_core::ComboStrategyKind::Vertical,
            underlying: "SPY".into(),
            quantity: 1.0,
            legs: vec![
                quantlab_core::ComboLeg {
                    symbol: "SPY-20261218-485-P".into(),
                    side: OrderSide::Sell,
                    ratio: 1,
                    con_id: Some(700101),
                },
                quantlab_core::ComboLeg {
                    symbol: "SPY-20261218-480-P".into(),
                    side: OrderSide::Buy,
                    ratio: 1,
                    con_id: None,
                },
            ],
            net_limit_price: Some(-1.0),
            venue: None,
            tag: "bag-miss".into(),
        };
        let combo_valid = quantlab_core::ComboOrderRequest {
            combo_id: Some("bag-ok".into()),
            kind: quantlab_core::ComboStrategyKind::Vertical,
            underlying: "SPY".into(),
            quantity: 1.0,
            legs: vec![
                quantlab_core::ComboLeg {
                    symbol: "SPY-20261218-485-P".into(),
                    side: OrderSide::Sell,
                    ratio: 1,
                    con_id: Some(700101),
                },
                quantlab_core::ComboLeg {
                    symbol: "SPY-20261218-480-P".into(),
                    side: OrderSide::Buy,
                    ratio: 1,
                    con_id: Some(700102),
                },
            ],
            net_limit_price: Some(-1.0),
            venue: None,
            tag: "bag-ok".into(),
        };

        // 1. Kill switch blocks SubmitCombo in execute_broker_action_queue (LocalPaper).
        let mut adapter = crate::brokers::LocalPaperAdapter::new(exec_cfg.clone(), risk_ks);
        let mut algo_sched = crate::exec_algos::ExecAlgoScheduler::default();
        let bid_asks = HashMap::new();
        let mut open_orders = BTreeMap::new();
        let mut recent_orders = Vec::new();
        execute_broker_action_queue(
            "v321",
            vec![StrategyAction {
                kind: StrategyActionKind::SubmitCombo {
                    combo: combo_valid.clone(),
                },
            }],
            500.0,
            1,
            true,
            &mut adapter,
            &risk_blocked,
            &portfolio,
            &exec_cfg,
            &last_prices,
            &bid_asks,
            &mut algo_sched,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut schedules,
            &mut primitives,
            &mut object_store,
            None,
            &mut open_orders,
            &mut recent_orders,
            &mut logs,
            None,
        )
        .await;
        assert!(open_orders.is_empty());
        assert!(logs
            .iter()
            .any(|l| l.message.contains("Broker combo rejected by RiskGate")));

        // 2. Unified dispatcher rejects kill-switched valid combo and missing-con_id combo on IBKR.
        execute_broker_action_queue(
            "v321",
            vec![StrategyAction {
                kind: StrategyActionKind::SubmitCombo {
                    combo: combo_valid.clone(),
                },
            }],
            500.0,
            2,
            true,
            &mut ib_adapter,
            &risk_blocked,
            &portfolio,
            &exec_cfg,
            &last_prices,
            &bid_asks,
            &mut algo_sched,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut schedules,
            &mut primitives,
            &mut object_store,
            None,
            &mut open_orders,
            &mut recent_orders,
            &mut logs,
            None,
        )
        .await;
        execute_broker_action_queue(
            "v321",
            vec![StrategyAction {
                kind: StrategyActionKind::SubmitCombo {
                    combo: combo_missing_con,
                },
            }],
            500.0,
            3,
            true,
            &mut ib_adapter,
            &risk_ok,
            &portfolio,
            &exec_cfg,
            &last_prices,
            &bid_asks,
            &mut algo_sched,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut schedules,
            &mut primitives,
            &mut object_store,
            None,
            &mut open_orders,
            &mut recent_orders,
            &mut logs,
            None,
        )
        .await;
        assert!(open_orders.is_empty());
        assert!(logs
            .iter()
            .any(|l| l.message.contains("missing a verified con_id")));

        // 3. Valid combo submits 1 BAG frame and registers in open_orders.
        execute_broker_action_queue(
            "v321",
            vec![StrategyAction {
                kind: StrategyActionKind::SubmitCombo { combo: combo_valid },
            }],
            500.0,
            4,
            true,
            &mut ib_adapter,
            &risk_ok,
            &portfolio,
            &exec_cfg,
            &last_prices,
            &bid_asks,
            &mut algo_sched,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut schedules,
            &mut primitives,
            &mut object_store,
            None,
            &mut open_orders,
            &mut recent_orders,
            &mut logs,
            None,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(seen_orders.lock().await.len(), 1);
        assert_eq!(open_orders.len(), 1);
        let tracked = open_orders.values().next().unwrap();
        assert!(tracked.id.starts_with("ib-bag-"));
        assert_eq!(tracked.oco_group.as_deref(), Some("bag-ok"));
    }

    #[test]
    fn v340_crash_recovery_preserves_risk_hwm_open_orders_and_algo_schedule() {
        let j = Arc::new(InMemorySessionJournal::new());
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_daily_loss_usd = 5000.0;
        let mut risk = RiskGate::new(risk_cfg.clone(), 100_000.0);
        risk.update_equity_at(108_000.0, 1_700_000_000_000_000_000);
        risk.record_fill();
        risk.record_cancel();

        let syms = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
        let portfolio = PortfolioAccountant::with_config(
            108_000.0,
            quantlab_core::AccountType::Margin,
            syms.clone(),
        );
        let exec_cfg = ExecutionConfig::default();
        let mut sched = ExecAlgoScheduler::new();
        let spec = quantlab_core::AlgoOrderSpec {
            parent_id: Some("twap-rec-1".into()),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            total_quantity: 100.0,
            limit_price: Some(200.0),
            params: quantlab_core::AlgoParams::Twap {
                duration_secs: 600,
                slice_count: 4,
                jitter_pct: 10.0,
                urgency: quantlab_core::ChildUrgency::MidpointOrTouchPeg,
            },
            seed: Some(42),
            venue: None,
            tag: "rec-test".into(),
        };
        let (parent, _children, _) = sched.submit(
            spec,
            1_700_000_000_000_000_000,
            195.0,
            Some((194.9, 195.1)),
            &portfolio.snapshot(1_700_000_000_000_000_000),
            &risk,
            &exec_cfg,
            &syms,
            ExecutionVenue::LocalPaper,
            None,
            &[],
        );
        assert_eq!(parent.parent_id, "twap-rec-1");
        sched.register_child_order("twap-rec-1", "ord-open-1");

        let mut open_orders = BTreeMap::new();
        open_orders.insert(
            "ord-open-1".into(),
            Order {
                id: "ord-open-1".into(),
                client_order_id: "c1".into(),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                order_type: OrderType::Limit,
                quantity: 25.0,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: Some(194.9),
                stop_price: None,
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: None,
                time_in_force: TimeInForce::Gtc,
                post_only: false,
                queue_ahead_qty: 0.0,
                effective_ts_ns: 1_700_000_000_000_000_000,
                pending_cancel_ts_ns: None,
                parent_algo_id: Some("twap-rec-1".into()),
                extended_hours: false,
                status: OrderStatus::Accepted,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: 1_700_000_000_000_000_000,
                updated_ts_ns: 1_700_000_000_000_000_000,
                reject_reason: None,
                tag: "algo:twap-rec-1:s1".into(),
            },
        );
        let mut deferred = BTreeMap::new();
        deferred.insert(
            "ord-open-1".into(),
            serde_json::json!({
                "is_futures": true,
                "symbol": "BTCUSDT",
                "exit_side": "sell",
                "target_qty": 1.0,
                "filled_qty": 0.0,
                "seen_fill_ids": [],
                "take_profit": 70000.0,
                "stop_loss": 65000.0,
                "cid": "bn-c1"
            }),
        );
        let cfg_json = serde_json::to_string(&PersistedSessionConfig {
            deploy: PaperDeployRequest {
                project_id: "sma_crossover_rhai".into(),
                symbol: "AAPL".into(),
                execution_venue: ExecutionVenue::LocalPaper,
                feed_source: MarketFeedSource::SimulatedTick,
                resolution: Some(Resolution::Minute),
                tick_interval_ms: 100,
                start_price: 195.0,
                parameters: HashMap::new(),
                execution: exec_cfg,
                risk: Some(risk_cfg),
                ibkr: IbkrConfig::default(),
                credential_profile: None,
                arm_live_trading: false,
                broker_endpoint_override: None,
                ws_endpoint_override: None,
                extra_venues: Vec::new(),
                ..Default::default()
            },
            effective_execution: ExecutionConfig::default(),
            effective_risk: risk.config.clone(),
            effective_parameters: HashMap::new(),
            venue: ExecutionVenue::LocalPaper,
            project_name: "SMA".into(),
            language: "rhai".into(),
        })
        .unwrap();

        checkpoint_session(
            j.as_ref(),
            "sess-crash-1",
            &cfg_json,
            "2026-12-29T00:00:00Z",
            LiveSessionStatus::Running,
            &portfolio,
            &risk,
            &open_orders,
            &deferred,
            &sched,
            1_700_000_000_000_000_000,
        );

        let mgr = PaperEngineManager::new().with_session_journal(j.clone());
        let crashed = mgr.recover_on_startup();
        assert_eq!(crashed.len(), 1);
        assert_eq!(crashed[0].status, LiveSessionStatus::Crashed);

        let loaded = load_recovered_state(j.as_ref(), &crashed[0]);
        assert!((loaded.risk_state.unwrap().peak_equity - 108_000.0).abs() < 1e-6);
        assert_eq!(loaded.open_orders.len(), 1);
        assert!(loaded.deferred_brackets.contains_key("ord-open-1"));
        assert!(loaded.algo_state.algos.contains_key("twap-rec-1"));
        assert_eq!(
            loaded
                .algo_state
                .order_to_parent
                .get("ord-open-1")
                .map(String::as_str),
            Some("twap-rec-1")
        );
    }
}
