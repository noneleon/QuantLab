use anyhow::{anyhow, Result};
use dashmap::DashMap;
use parking_lot::RwLock;
use quantlab_core::{
    now_ns, AssetClass, BarConsolidator, ConsolidatorRegistry, ExchangeCalendar, ExecutionConfig,
    Fill, IndicatorRegistry, LatencyReport, LatencyTracker, LogEntry, MarketEvent,
    MicrostructureRegistry, MicrostructureSnapshot, Order, OrderBookLevel, OrderBookSnapshot,
    OrderRequest, OrderSide, OrderStatus, OrderType, PortfolioSnapshot, Position, Resolution,
    RiskConfig, StrategyAction, StrategyActionKind, StrategyLanguage, SymbolPropertiesRegistry,
    Tick, TimeInForce,
};
use quantlab_runtime::{
    build_runtime, RuntimeContextView, StrategyInitContext, StrategyProject, StrategyRuntime,
};
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::adapters::{
    stream_alpaca_public_ws, stream_binance_book_ticker, stream_binance_hft_l2,
    stream_bybit_public_ws, stream_okx_public_ws, LiveMarketPacket, MarketFeedSource,
};
use crate::alerting::{AlertDispatcher, AlertEvent, AlertSeverity};
use crate::brokers::{
    build_api_broker_adapter_with_ws, BrokerAdapter, BrokerCredentials, OsKeyringVault, SecretVault,
};
use crate::ibkr::{
    build_ibkr_wire_orders, is_informational_ibkr_code, make_ibkr_position,
    map_ibkr_status_to_quantlab, parse_ibkr_bar_timestamp_ns, ExecutionVenue, IbkrConfig,
    IbkrContractSpec, IbkrInboundEvent, IbkrSocket, IbkrTradingMode,
};
use crate::matching::MatchingEngine;
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;
use crate::reconcile::{save_session_archive, LiveSessionArchive, MAX_ARCHIVED_TICKS};
use crate::risk::RiskGate;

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
}

fn default_tick_ms() -> u64 {
    100
}
fn default_start_px() -> f64 {
    68_500.0
}

fn resolve_effective_feed(
    venue: ExecutionVenue,
    requested: MarketFeedSource,
    explicit_in_request: bool,
) -> Result<MarketFeedSource> {
    let eff = match venue {
        ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => MarketFeedSource::IbkrTws,
        ExecutionVenue::BinanceSpotTestnet
        | ExecutionVenue::BinanceSpotLive
        | ExecutionVenue::BinanceFuturesTestnet
        | ExecutionVenue::BinanceFuturesLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::BinanceWs
            } else {
                requested
            }
        }
        ExecutionVenue::BybitTestnet | ExecutionVenue::BybitLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::BybitWs
            } else {
                requested
            }
        }
        ExecutionVenue::OkxDemo | ExecutionVenue::OkxLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::OkxWs
            } else {
                requested
            }
        }
        ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::AlpacaWs
            } else {
                requested
            }
        }
        ExecutionVenue::LocalPaper => match requested {
            MarketFeedSource::IbkrTws => MarketFeedSource::SimulatedTick,
            other => other,
        },
    };
    if venue.is_live() && eff == MarketFeedSource::SimulatedTick {
        return Err(anyhow!(
            "SimulatedTick market feed is prohibited on live venue {}",
            venue.label()
        ));
    }
    Ok(eff)
}

#[allow(clippy::too_many_arguments)]
fn spawn_public_market_feed(
    feed_source: MarketFeedSource,
    venue: ExecutionVenue,
    symbol: String,
    start_price: f64,
    tick_interval_ms: u64,
    alpaca_creds: Option<BrokerCredentials>,
    pkt_tx: mpsc::Sender<LiveMarketPacket>,
    feed_stop: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        match feed_source {
            MarketFeedSource::BinanceHftL2 => {
                if let Err(err) =
                    stream_binance_hft_l2(symbol.clone(), pkt_tx.clone(), feed_stop.clone()).await
                {
                    if !venue.is_live() {
                        tracing::warn!(
                            "Binance HFT L2 stream failed ({err}), falling back to simulated feed"
                        );
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Binance HFT L2 stream failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::BinanceWs => {
                if let Err(err) =
                    stream_binance_book_ticker(symbol.clone(), pkt_tx.clone(), feed_stop.clone())
                        .await
                {
                    if !venue.is_live() {
                        tracing::warn!("Binance WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Binance WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::BybitWs => {
                let is_testnet = !venue.is_live();
                if let Err(err) = stream_bybit_public_ws(
                    symbol.clone(),
                    is_testnet,
                    true,
                    pkt_tx.clone(),
                    feed_stop.clone(),
                )
                .await
                {
                    if !venue.is_live() {
                        tracing::warn!("Bybit WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Bybit WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::OkxWs => {
                let is_demo = !venue.is_live();
                if let Err(err) = stream_okx_public_ws(
                    symbol.clone(),
                    is_demo,
                    true,
                    pkt_tx.clone(),
                    feed_stop.clone(),
                )
                .await
                {
                    if !venue.is_live() {
                        tracing::warn!("OKX WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("OKX WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::AlpacaWs => {
                let (api_key, api_secret) = alpaca_creds
                    .map(|c| (c.api_key, c.api_secret))
                    .unwrap_or_default();
                if let Err(err) = stream_alpaca_public_ws(
                    symbol.clone(),
                    api_key,
                    api_secret,
                    venue.is_live(),
                    pkt_tx.clone(),
                    feed_stop.clone(),
                )
                .await
                {
                    if !venue.is_live() {
                        tracing::warn!("Alpaca WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Alpaca WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::SimulatedTick | MarketFeedSource::IbkrTws => {
                if !venue.is_live() {
                    run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                        .await;
                }
            }
        }
    });
}

fn emit_throttle_alert(alerts: Option<&AlertDispatcher>, session_id: &str, reason: &str) {
    if let Some(disp) = alerts {
        let low = reason.to_ascii_lowercase();
        if low.contains("throttle") || low.contains("rate") || low.contains("cancel-to-fill") {
            disp.emit(AlertEvent::new(
                format!("throttle:{session_id}"),
                "order_rate_throttle",
                AlertSeverity::Warn,
                "Order Rate / Cancel-to-Fill Throttled",
                reason.to_string(),
                Some(session_id.to_string()),
            ));
        }
    }
}

fn check_fill_slippage_guard(
    risk: &RiskGate,
    fill: &Fill,
    arrival_px: f64,
    session_id: &str,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    if let Some(msg) = risk.record_arrival_slippage(fill, arrival_px) {
        logs.push(LogEntry {
            ts_ns: fill.ts_ns,
            level: "RISK".into(),
            message: msg.clone(),
        });
        if let Some(disp) = alerts {
            disp.emit(AlertEvent::new(
                format!("slippage:{session_id}:{}", fill.symbol),
                "slippage_anomaly",
                AlertSeverity::Warn,
                "Arrival Slippage Anomaly",
                msg,
                Some(session_id.to_string()),
            ));
        }
    }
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

enum SessionCommand {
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

    /// Builds a `LiveSessionArchive` for an active or in-memory stopped session so operators
    /// can run 1-click "Reconcile Against Backtest".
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
        stopped.sort_by(|a, b| a.1.cmp(&b.1)); // oldest first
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

    pub async fn deploy(
        &self,
        project: StrategyProject,
        project_dir: PathBuf,
        runtime_dir: PathBuf,
        req: PaperDeployRequest,
        initial_object_store: HashMap<String, String>,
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

        let id = Uuid::new_v4().to_string();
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

        // Fail fast BEFORE spawning: establish & safety-verify the broker socket/credentials
        // so misconfigured ports, disarmed live mode, missing keyring profiles, or mismatched
        // Paper/Testnet vs. Live endpoints reject cleanly at deploy time.
        let effective_feed = resolve_effective_feed(
            venue,
            req.feed_source,
            req.feed_source != MarketFeedSource::SimulatedTick,
        )?;
        let mut connected_ibkr: Option<IbkrSocket> = None;
        let mut connected_broker: Option<(
            Box<dyn BrokerAdapter>,
            crate::brokers::BrokerAccountSnapshot,
        )> = None;
        let mut alpaca_creds: Option<BrokerCredentials> = None;
        match venue {
            ExecutionVenue::LocalPaper => {}
            ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                connected_ibkr = Some(
                    IbkrSocket::connect_and_handshake(&ibkr_cfg, Duration::from_secs(5)).await?,
                );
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
                let mut adapter = build_api_broker_adapter_with_ws(
                    other,
                    req.credential_profile.as_deref(),
                    req.arm_live_trading,
                    req.broker_endpoint_override.as_deref(),
                    req.ws_endpoint_override.as_deref(),
                    self.allow_loopback_overrides,
                    &self.vault,
                )?;
                let acct = adapter.connect().await?;
                connected_broker = Some((adapter, acct));
            }
            _ => {}
        }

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
        let default_calendar =
            ExchangeCalendar::default_for_asset_class(asset_hint.unwrap_or(AssetClass::Crypto));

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

        // Discover complete multi-symbol universe from `req.symbol` and `parameters["tickers"]`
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

        let (broker_connected, broker_account, broker_endpoint, broker_server_version) =
            if let Some(ref sock) = connected_ibkr {
                for warn in &sock.startup_warnings {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "INFO".into(),
                        message: format!("IBKR Gateway notice: {warn}"),
                    });
                }
                let ep = format!("tcp://{}:{}", ibkr_cfg.host.trim(), ibkr_cfg.port);
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!(
                        "Connected to IBKR TWS/Gateway ({:?}) at {} [serverVer={}, verifiedAccount={}, nextOrderId={}, resolution={:?}]",
                        ibkr_cfg.mode,
                        ep,
                        sock.server_version,
                        sock.verified_account,
                        sock.next_valid_id,
                        resolution
                    ),
                });
                (
                    true,
                    Some(sock.verified_account.clone()),
                    Some(ep),
                    Some(sock.server_version),
                )
            } else if let Some((ref adapter, ref acct)) = connected_broker {
                let ep = adapter.endpoint();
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
                (true, Some(acct.account_id.clone()), Some(ep), None)
            } else {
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
                (false, None, None, None)
            };

        let min_tick_ms = match project.manifest.language {
            StrategyLanguage::Python => 5,
            StrategyLanguage::Rhai => 1,
        };
        let effective_tick_ms = req.tick_interval_ms.clamp(min_tick_ms, 5_000);
        let risk_cfg = req.risk.unwrap_or_default();
        let mut exec_cfg = req.execution.normalized();
        if let Some((_, ref acct)) = connected_broker {
            if acct.equity > 0.0 {
                exec_cfg.initial_cash = acct.equity;
            }
        }
        let mut symbol_specs = SymbolPropertiesRegistry::new(&exec_cfg.base_currency, asset_hint);
        symbol_specs.extend_overrides(&project.manifest.symbol_properties);
        symbol_specs.extend_overrides(&exec_cfg.symbol_properties);
        let mut portfolio = PortfolioAccountant::with_config(
            exec_cfg.initial_cash,
            exec_cfg.account_type,
            symbol_specs,
        )
        .with_fx_options(
            exec_cfg.auto_fx_sweep,
            exec_cfg.fx_spread_bps,
            exec_cfg.fx_borrow_apr_bps,
        );
        if let Some((_, ref acct)) = connected_broker {
            if !acct.cash_balances.is_empty() {
                portfolio.reset_cash_balances(acct.cash_balances.clone());
            } else if acct.cash.is_finite() {
                portfolio.set_base_cash(acct.cash);
            }
            for (sym, pos) in &acct.positions {
                portfolio.positions.insert(sym.clone(), pos.clone());
            }
        }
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
            risk_config: risk_cfg.clone(),
            portfolio: portfolio.snapshot(now_ns()),
            last_tick: None,
            orderbook: None,
            microstructure: None,
            open_orders: Vec::new(),
            recent_orders: Vec::new(),
            recent_fills: Vec::new(),
            algo_orders: Vec::new(),
            logs: logs.clone(),
            latency: LatencyReport::default(),
            ticks_processed: 0,
            created_at: chrono::Utc::now().to_rfc3339(),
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
                deploy_params: merged_params.clone(),
                cmd_tx,
                stop_tx: stop_tx.clone(),
                ws_tx: ws_tx.clone(),
            },
        );

        let persist_store = self.persist_store.clone();
        let alerts = self.alert_dispatcher.clone();
        if let Some(ibkr_sock) = connected_ibkr {
            tokio::spawn(run_ibkr_broker_session(
                id,
                primary_symbol,
                universe_symbols,
                resolution,
                schedules,
                ibkr_cfg,
                ibkr_sock,
                runtime,
                indicators,
                consolidators,
                primitives,
                object_store,
                persist_store,
                portfolio,
                exec_cfg,
                risk_cfg,
                req.start_price.max(0.01),
                logs,
                shared_snap,
                archived_ticks,
                alerts,
                cmd_rx,
                stop_tx,
                ws_tx,
            ));
        } else if let Some((adapter, _acct)) = connected_broker {
            tokio::spawn(run_broker_adapter_session(
                id,
                primary_symbol,
                effective_feed,
                resolution,
                schedules,
                effective_tick_ms,
                req.start_price.max(0.01),
                adapter,
                alpaca_creds,
                runtime,
                indicators,
                consolidators,
                primitives,
                object_store,
                persist_store,
                portfolio,
                exec_cfg,
                risk_cfg,
                logs,
                shared_snap,
                archived_ticks,
                alerts,
                cmd_rx,
                stop_tx,
                stop_rx,
                ws_tx,
                self.reconcile_interval,
            ));
        } else {
            tokio::spawn(run_local_paper_session(
                id,
                primary_symbol,
                effective_feed,
                resolution,
                schedules,
                effective_tick_ms,
                req.start_price.max(0.01),
                runtime,
                indicators,
                consolidators,
                primitives,
                object_store,
                persist_store,
                portfolio,
                exec_cfg,
                risk_cfg,
                logs,
                shared_snap,
                archived_ticks,
                alerts,
                cmd_rx,
                stop_tx,
                stop_rx,
                ws_tx,
            ));
        }

        Ok(init_snap)
    }

    /// Deploys a combined multi-strategy Meta-Portfolio where all component runtimes share a
    /// single unified capital & margin pool, supporting Local Paper or any configured `BrokerAdapter`
    /// venue and real multi-symbol WebSocket market feeds.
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
        let reconcile_interval = self.reconcile_interval;
        let sid = id.clone();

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
            let mut stop_rx = stop_rx;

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

fn push_archived_tick(archived_ticks: &Arc<RwLock<Vec<Tick>>>, tick: &Tick) {
    let mut buf = archived_ticks.write();
    if buf.len() >= MAX_ARCHIVED_TICKS {
        let drain_n = buf.len() - MAX_ARCHIVED_TICKS + 1;
        buf.drain(0..drain_n);
    }
    buf.push(tick.clone());
}

fn push_broker_order_ring(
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

const SESSION_CLOCK_SKEW_NS: i64 = 5_000_000_000;

type FallbackFillKey = (String, OrderSide, i64, i64);

fn make_fallback_fill_key(fill: &Fill) -> FallbackFillKey {
    (
        fill.order_id.clone(),
        fill.side,
        (fill.quantity * 1e8).round() as i64,
        (fill.price * 1e6).round() as i64,
    )
}

fn is_new_broker_fill(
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

fn synthesize_or_update_order_from_fill(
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

#[allow(clippy::too_many_arguments)]
fn route_broker_order(
    session_id: &str,
    mut req: OrderRequest,
    ref_price: f64,
    ts_ns: i64,
    risk: &RiskGate,
    portfolio: &PortfolioAccountant,
    open_orders: &BTreeMap<String, Order>,
    exec_cfg: &ExecutionConfig,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) -> Option<OrderRequest> {
    let props = portfolio.symbols.resolve(&req.symbol);
    if let Some(lp) = req.limit_price {
        req.limit_price = Some(props.quantize_passive_quote_price(lp, req.side));
    }
    req.quantity = props.quantize_qty_toward_zero(req.quantity);
    let snap = portfolio.snapshot(ts_ns);
    let open_vec: Vec<Order> = open_orders.values().cloned().collect();
    let dec = risk.check_order_with_specs_at(
        &req,
        ref_price,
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
        return None;
    }
    Some(req)
}

fn build_combo_cluster_inputs(
    combo: &quantlab_core::ComboOrderRequest,
    portfolio: &PortfolioAccountant,
    last_prices: &HashMap<String, f64>,
    fallback_ref_price: f64,
) -> Vec<quantlab_core::ClusterLegInput> {
    let und = combo.underlying.trim().to_uppercase();
    let und_spot = last_prices
        .get(&und)
        .copied()
        .filter(|p| p.is_finite() && *p > 0.0)
        .unwrap_or(fallback_ref_price);
    combo
        .legs
        .iter()
        .map(|leg| {
            let sym = leg.symbol.trim().to_uppercase();
            let opt_spec = quantlab_core::parse_option_symbol(&sym);
            let props = portfolio.symbols.resolve(&sym);
            let mark_price = last_prices
                .get(&sym)
                .copied()
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or_else(|| {
                    combo
                        .net_limit_price
                        .map(|p| p.abs())
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .unwrap_or(fallback_ref_price)
                });
            let spot_price = opt_spec
                .as_ref()
                .and_then(|s| last_prices.get(&s.underlying).copied())
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(und_spot);
            let iv = portfolio
                .option_vols
                .get(&sym)
                .copied()
                .or_else(|| {
                    opt_spec.as_ref().and_then(|s| {
                        portfolio
                            .option_vols
                            .get(&s.format_compact_symbol())
                            .or_else(|| portfolio.option_vols.get(&s.format_occ_symbol()))
                            .copied()
                    })
                })
                .unwrap_or(0.30);
            let signed_ratio = match leg.side {
                OrderSide::Buy => leg.ratio.max(1) as f64,
                OrderSide::Sell => -(leg.ratio.max(1) as f64),
            };
            quantlab_core::ClusterLegInput {
                symbol: sym,
                quantity: signed_ratio * combo.quantity,
                mark_price,
                spot_price,
                implied_vol: iv,
                contract_multiplier: opt_spec
                    .as_ref()
                    .map(|s| s.multiplier)
                    .unwrap_or(props.contract_multiplier),
                fx_rate_to_base: props.fx_rate_to_base,
                option_spec: opt_spec,
            }
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn execute_broker_action_queue(
    session_id: &str,
    actions: Vec<StrategyAction>,
    default_ref_price: f64,
    ts_ns: i64,
    allow_orders: bool,
    adapter: &mut dyn BrokerAdapter,
    risk: &RiskGate,
    portfolio: &PortfolioAccountant,
    exec_cfg: &ExecutionConfig,
    last_prices: &HashMap<String, f64>,
    bid_asks: &HashMap<String, (f64, f64)>,
    algo_scheduler: &mut crate::exec_algos::ExecAlgoScheduler,
    indicators: &mut IndicatorRegistry,
    consolidators: &mut ConsolidatorRegistry,
    primary_consolidators: &mut HashMap<String, BarConsolidator>,
    schedules: &mut Vec<(usize, String)>,
    primitives: &mut SessionPrimitives,
    object_store: &mut HashMap<String, String>,
    persist_store: Option<&ObjectStorePersistFn>,
    open_orders: &mut BTreeMap<String, Order>,
    recent_orders: &mut Vec<Order>,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    let snap = portfolio.snapshot(ts_ns);
    for act in actions {
        let is_set_cal = matches!(act.kind, StrategyActionKind::SetCalendar { .. });
        if primitives.apply_config_action(&act, indicators, consolidators, object_store) {
            if is_set_cal {
                primary_consolidators.clear();
            }
            continue;
        }
        match act.kind {
            StrategyActionKind::SubmitOrder { request } if allow_orders => {
                let rpx = last_prices
                    .get(&request.symbol.to_uppercase())
                    .copied()
                    .unwrap_or(default_ref_price);
                if let Some(approved) = route_broker_order(
                    session_id,
                    request,
                    rpx,
                    ts_ns,
                    risk,
                    portfolio,
                    open_orders,
                    exec_cfg,
                    logs,
                    alerts,
                ) {
                    let parent_hint = approved.parent_algo_id.clone();
                    match adapter.submit_order(&approved, rpx).await {
                        Ok(ord) => {
                            if let Some(pid) = parent_hint.as_deref() {
                                algo_scheduler.register_child_order(pid, &ord.id);
                            }
                            algo_scheduler.on_child_order_update(&ord, ts_ns);
                            push_broker_order_ring(ord, open_orders, recent_orders);
                        }
                        Err(err) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!(
                                "Broker order error ({}): {err}",
                                adapter.venue().label()
                            ),
                        }),
                    }
                }
            }
            StrategyActionKind::SubmitAlgoOrder { spec } if allow_orders => {
                let sym_u = spec.symbol.to_uppercase();
                let rpx = last_prices
                    .get(&sym_u)
                    .copied()
                    .unwrap_or(default_ref_price);
                let ba = bid_asks.get(&sym_u).copied();
                let open_vec: Vec<Order> = open_orders.values().cloned().collect();
                let (parent, init_children, warn_opt) = {
                    let hist_guard = primitives.shared_history.read();
                    algo_scheduler.submit(
                        spec,
                        ts_ns,
                        rpx,
                        ba,
                        &snap,
                        risk,
                        exec_cfg,
                        &portfolio.symbols,
                        adapter.venue(),
                        Some(&hist_guard),
                        &open_vec,
                    )
                };
                if let Some(w) = warn_opt {
                    logs.push(LogEntry {
                        ts_ns,
                        level: "WARN".into(),
                        message: w,
                    });
                }
                if parent.status == quantlab_core::ParentAlgoStatus::RiskHalted {
                    logs.push(LogEntry {
                        ts_ns,
                        level: "WARN".into(),
                        message: format!(
                            "Algo order {} rejected: {}",
                            parent.parent_id,
                            parent.reject_reason.as_deref().unwrap_or("unknown")
                        ),
                    });
                }
                for child_req in init_children {
                    if let Some(approved) = route_broker_order(
                        session_id,
                        child_req,
                        rpx,
                        ts_ns,
                        risk,
                        portfolio,
                        open_orders,
                        exec_cfg,
                        logs,
                        alerts,
                    ) {
                        match adapter.submit_order(&approved, rpx).await {
                            Ok(ord) => {
                                algo_scheduler.register_child_order(&parent.parent_id, &ord.id);
                                algo_scheduler.on_child_order_update(&ord, ts_ns);
                                push_broker_order_ring(ord, open_orders, recent_orders);
                            }
                            Err(err) => logs.push(LogEntry {
                                ts_ns,
                                level: "ERROR".into(),
                                message: format!(
                                    "Broker algo child error ({}): {err}",
                                    adapter.venue().label()
                                ),
                            }),
                        }
                    }
                }
            }
            StrategyActionKind::CancelAlgoOrder { parent_id } => {
                for cid in algo_scheduler.cancel_algo(&parent_id, ts_ns) {
                    if adapter.cancel_order(&cid).await.is_ok() {
                        risk.record_cancel();
                    }
                    open_orders.remove(&cid);
                }
            }
            StrategyActionKind::SubmitCombo { combo } if allow_orders => {
                let ref_px = last_prices
                    .get(&combo.underlying.to_uppercase())
                    .copied()
                    .unwrap_or(default_ref_price);
                let leg_inputs = build_combo_cluster_inputs(&combo, portfolio, last_prices, ref_px);
                let dec = risk.check_combo_order(&leg_inputs, &snap, &combo.tag, ts_ns);
                if !dec.approved {
                    let reason = dec
                        .reason
                        .unwrap_or_else(|| "Combo order rejected by RiskGate".into());
                    logs.push(LogEntry {
                        ts_ns,
                        level: "WARN".into(),
                        message: format!(
                            "Broker combo rejected by RiskGate ({}): {reason}",
                            adapter.venue().label()
                        ),
                    });
                    emit_throttle_alert(alerts, session_id, &reason);
                } else {
                    match adapter.submit_combo(&combo, ref_px).await {
                        Ok((placed, warns)) => {
                            for w in warns {
                                logs.push(LogEntry {
                                    ts_ns,
                                    level: "WARN".into(),
                                    message: w,
                                });
                            }
                            for o in placed {
                                push_broker_order_ring(o, open_orders, recent_orders);
                            }
                        }
                        Err(err) => {
                            logs.push(LogEntry {
                                ts_ns,
                                level: "WARN".into(),
                                message: format!(
                                    "Broker combo error ({}): {err}",
                                    adapter.venue().label()
                                ),
                            });
                        }
                    }
                }
            }
            StrategyActionKind::QuoteTwoSided {
                symbol: qsym,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                tag,
                ..
            } if allow_orders => {
                if !risk.config.kill_switch_active {
                    match adapter
                        .replace_quotes(&qsym, bid_price, bid_size, ask_price, ask_size, &tag)
                        .await
                    {
                        Ok(placed) => {
                            for o in placed {
                                push_broker_order_ring(o, open_orders, recent_orders);
                            }
                        }
                        Err(err) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!(
                                "Broker quote replace error ({}): {err}",
                                adapter.venue().label()
                            ),
                        }),
                    }
                }
            }
            StrategyActionKind::CancelOrder { order_id } => {
                if adapter.cancel_order(&order_id).await.is_ok() {
                    risk.record_cancel();
                }
                open_orders.remove(&order_id);
            }
            StrategyActionKind::CancelAll { symbol: s } => {
                if s.is_none() {
                    for cid in algo_scheduler.abort_all(ts_ns, "CancelAll invoked") {
                        if adapter.cancel_order(&cid).await.is_ok() {
                            risk.record_cancel();
                        }
                        open_orders.remove(&cid);
                    }
                }
                if let Ok(n) = adapter.cancel_all(s.as_deref()).await {
                    for _ in 0..n {
                        risk.record_cancel();
                    }
                }
                if let Some(ref sym_u) = s {
                    let su = sym_u.to_uppercase();
                    open_orders.retain(|_, o| o.symbol != su);
                } else {
                    open_orders.clear();
                }
            }
            StrategyActionKind::Liquidate { symbol: s, .. } => {
                match adapter.flatten_all(s.as_deref()).await {
                    Ok(ords) => {
                        for o in ords {
                            push_broker_order_ring(o, open_orders, recent_orders);
                        }
                    }
                    Err(err) => logs.push(LogEntry {
                        ts_ns,
                        level: "ERROR".into(),
                        message: format!(
                            "Broker liquidate error ({}): {err}",
                            adapter.venue().label()
                        ),
                    }),
                }
            }
            StrategyActionKind::SetHoldings {
                symbol: s,
                target_weight,
                tag,
            } if allow_orders => {
                let su = s.to_uppercase();
                let px = last_prices.get(&su).copied().unwrap_or(default_ref_price);
                if px > 0.0 && snap.equity > 0.0 {
                    let cur_qty = portfolio
                        .positions
                        .get(&su)
                        .map(|p| p.quantity)
                        .unwrap_or(0.0);
                    let mult = portfolio.symbols.unit_scale(&su).max(1e-9);
                    let delta = (snap.equity * target_weight) / (px * mult) - cur_qty;
                    if delta.abs() > 1e-6 {
                        let mut oreq = OrderRequest::simple(
                            su,
                            if delta > 0.0 {
                                OrderSide::Buy
                            } else {
                                OrderSide::Sell
                            },
                            OrderType::Market,
                            delta.abs(),
                        );
                        oreq.tag = tag;
                        if let Some(approved) = route_broker_order(
                            session_id,
                            oreq,
                            px,
                            ts_ns,
                            risk,
                            portfolio,
                            open_orders,
                            exec_cfg,
                            logs,
                            alerts,
                        ) {
                            match adapter.submit_order(&approved, px).await {
                                Ok(ord) => push_broker_order_ring(ord, open_orders, recent_orders),
                                Err(err) => logs.push(LogEntry {
                                    ts_ns,
                                    level: "ERROR".into(),
                                    message: format!(
                                        "Broker SetHoldings error ({}): {err}",
                                        adapter.venue().label()
                                    ),
                                }),
                            }
                        }
                    }
                }
            }
            StrategyActionKind::RebalancePortfolio { targets, tag } if allow_orders => {
                for oreq in MatchingEngine::build_portfolio_rebalance_orders(
                    &targets,
                    &tag,
                    portfolio,
                    last_prices,
                ) {
                    let rpx = last_prices
                        .get(&oreq.symbol.to_uppercase())
                        .copied()
                        .unwrap_or(default_ref_price);
                    if let Some(approved) = route_broker_order(
                        session_id,
                        oreq,
                        rpx,
                        ts_ns,
                        risk,
                        portfolio,
                        open_orders,
                        exec_cfg,
                        logs,
                        alerts,
                    ) {
                        match adapter.submit_order(&approved, rpx).await {
                            Ok(ord) => push_broker_order_ring(ord, open_orders, recent_orders),
                            Err(err) => logs.push(LogEntry {
                                ts_ns,
                                level: "ERROR".into(),
                                message: format!(
                                    "Broker Rebalance error ({}): {err}",
                                    adapter.venue().label()
                                ),
                            }),
                        }
                    }
                }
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
            StrategyActionKind::Log { level, message } => {
                logs.push(LogEntry {
                    ts_ns,
                    level,
                    message,
                });
            }
            StrategyActionKind::StoreSet { key, value } => {
                if let Some(sink) = persist_store {
                    sink(&key, &value);
                }
                object_store.insert(key, value);
            }
            _ => {}
        }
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

#[allow(clippy::too_many_arguments)]
async fn run_local_paper_session(
    session_id: String,
    symbol: String,
    feed_source: MarketFeedSource,
    resolution: Resolution,
    mut schedules: Vec<(usize, String)>,
    tick_interval_ms: u64,
    start_price: f64,
    mut runtime: Box<dyn StrategyRuntime>,
    mut indicators: IndicatorRegistry,
    mut consolidators: ConsolidatorRegistry,
    mut primitives: SessionPrimitives,
    mut object_store: HashMap<String, String>,
    persist_store: Option<ObjectStorePersistFn>,
    mut portfolio: PortfolioAccountant,
    exec_cfg: ExecutionConfig,
    risk_cfg: RiskConfig,
    mut logs: Vec<LogEntry>,
    shared_snap: Arc<RwLock<PaperSessionSnapshot>>,
    archived_ticks: Arc<RwLock<Vec<Tick>>>,
    alerts: Option<AlertDispatcher>,
    mut cmd_rx: mpsc::Receiver<SessionCommand>,
    stop_tx: watch::Sender<bool>,
    stop_rx: watch::Receiver<bool>,
    ws_tx: broadcast::Sender<PaperWsEvent>,
) {
    let (pkt_tx, mut pkt_rx) = mpsc::channel::<LiveMarketPacket>(512);
    spawn_public_market_feed(
        feed_source,
        ExecutionVenue::LocalPaper,
        symbol.clone(),
        start_price,
        tick_interval_ms,
        None,
        pkt_tx,
        stop_rx.clone(),
    );

    let mut risk = RiskGate::new(risk_cfg, exec_cfg.initial_cash);
    let mut matcher = MatchingEngine::with_symbols(exec_cfg, portfolio.symbols.clone());
    let mut algo_scheduler = crate::exec_algos::ExecAlgoScheduler::new();
    let mut microstructure = MicrostructureRegistry::new();
    let mut funding_tracker = LiveFundingTracker::default();
    let mut last_prices: HashMap<String, f64> = HashMap::new();
    let mut bid_asks: HashMap<String, (f64, f64)> = HashMap::new();
    let mut tracker = LatencyTracker::new(20_000);
    let mut ticks_processed = 0u64;
    let mut last_broadcast = Instant::now();
    let mut algo_timer = tokio::time::interval(Duration::from_millis(25));
    algo_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    algo_timer.tick().await;

    let mut primary_consolidators: HashMap<String, BarConsolidator> = HashMap::new();
    let mut primary_event_count: usize = 0;

    loop {
        tokio::select! {
            Some(cmd) = cmd_rx.recv() => {
                match cmd {
                    SessionCommand::Stop => {
                        let _ = stop_tx.send(true);
                        break;
                    }
                    SessionCommand::SetKillSwitch(active) => {
                        risk.config.kill_switch_active = active;
                        let ts = now_ns();
                        if active {
                            // Halt parent scheduler atomically BEFORE cancelling resting children.
                            let _ = algo_scheduler.abort_all(ts, "Emergency kill switch activated");
                            matcher.cancel_all_tracked(None, ts, &risk);
                            let open_pos: Vec<(String, f64)> = portfolio
                                .positions
                                .iter()
                                .map(|(k, p)| (k.clone(), p.quantity))
                                .collect();
                            for (psym, qty) in open_pos {
                                if qty.abs() <= 1e-12 {
                                    continue;
                                }
                                let px = last_prices.get(&psym).copied().unwrap_or(start_price);
                                let orig = risk.config.kill_switch_active;
                                risk.config.kill_switch_active = false;
                                let mut flatten = OrderRequest::simple(
                                    psym,
                                    if qty > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                    OrderType::Market,
                                    qty.abs(),
                                );
                                flatten.time_in_force = TimeInForce::Ioc;
                                flatten.tag = "kill-switch-flatten".into();
                                let (_, fill_opt) = matcher.submit_order(flatten, ts, px, None, false, &risk, &mut portfolio);
                                if let Some(fill) = fill_opt {
                                    check_fill_slippage_guard(&risk, &fill, px, &session_id, &mut logs, alerts.as_ref());
                                }
                                risk.config.kill_switch_active = orig;
                            }
                            logs.push(LogEntry {
                                ts_ns: ts,
                                level: "ERROR".into(),
                                message: "EMERGENCY KILL SWITCH ACTIVATED — cancelled all open orders and flattened positions!".into(),
                            });
                        } else {
                            logs.push(LogEntry {
                                ts_ns: ts,
                                level: "WARN".into(),
                                message: "Kill switch reset by operator — order flow re-enabled.".into(),
                            });
                        }
                    }
                    SessionCommand::UpdateRisk(new_risk) => {
                        risk.config = new_risk;
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "INFO".into(),
                            message: "Updated live pre-trade risk limits.".into(),
                        });
                    }
                    SessionCommand::CancelOrder(oid) => {
                        if matcher.cancel_order_tracked(&oid, now_ns(), &risk).is_some() {
                            logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "INFO".into(),
                                message: format!("Cancelled order {oid}."),
                            });
                        }
                    }
                    SessionCommand::CancelAlgo(pid) => {
                        let ts = now_ns();
                        let cids = algo_scheduler.cancel_algo(&pid, ts);
                        for cid in &cids {
                            let _ = matcher.cancel_order_tracked(cid, ts, &risk);
                        }
                        logs.push(LogEntry {
                            ts_ns: ts,
                            level: "INFO".into(),
                            message: format!("Cancelled algo {pid} ({} child order(s)).", cids.len()),
                        });
                    }
                    SessionCommand::CancelAll => {
                        let _ = algo_scheduler.abort_all(now_ns(), "CancelAll invoked");
                        let c = matcher.cancel_all_tracked(None, now_ns(), &risk);
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "INFO".into(),
                            message: format!("Cancelled {} open order(s).", c.len()),
                        });
                    }
                    SessionCommand::ManualOrder(mreq) => {
                        let ts = now_ns();
                        let ms = mreq.symbol.to_uppercase();
                        let ref_px = last_prices.get(&ms).copied().unwrap_or(start_price);
                        let mut req = OrderRequest::simple(ms, mreq.side, mreq.order_type, mreq.quantity);
                        req.limit_price = mreq.limit_price;
                        req.stop_price = mreq.stop_price;
                        req.trailing_pct = mreq.trailing_pct;
                        req.take_profit = mreq.take_profit;
                        req.stop_loss = mreq.stop_loss;
                        req.tag = "manual".into();
                        let (ord, fill_opt) = matcher.submit_order(req, ts, ref_px, None, false, &risk, &mut portfolio);
                        if let Some(reason) = &ord.reject_reason {
                            emit_throttle_alert(alerts.as_ref(), &session_id, reason);
                        }
                        if let Some(fill) = fill_opt {
                            check_fill_slippage_guard(&risk, &fill, ref_px, &session_id, &mut logs, alerts.as_ref());
                        }
                        logs.push(LogEntry {
                            ts_ns: ts,
                            level: if ord.reject_reason.is_some() { "WARN".into() } else { "INFO".into() },
                            message: format!(
                                "Manual {:?} {:?} {} qty={} -> {:?}{}",
                                ord.order_type,
                                ord.side,
                                ord.symbol,
                                ord.quantity,
                                ord.status,
                                ord.reject_reason.as_ref().map(|r| format!(" ({r})")).unwrap_or_default()
                            ),
                        });
                    }
                }
            }
            Some(pkt) = pkt_rx.recv() => {
                let tick = pkt.tick;
                let t0 = Instant::now();
                ticks_processed += 1;
                let ts_ns = tick.ts_ns;
                push_archived_tick(&archived_ticks, &tick);
                last_prices.insert(tick.symbol.clone(), tick.price);
                if tick.bid > 0.0 && tick.ask > 0.0 {
                    bid_asks.insert(tick.symbol.clone(), (tick.bid, tick.ask));
                }
                let ob = pkt.orderbook.unwrap_or_else(|| synthesize_l2_book(&tick));
                microstructure.update_orderbook(&ob);
                let cur_micro = microstructure.update_tick(&tick).clone();

                let tick_evt = MarketEvent::Tick(tick.clone());
                primitives.push_event(&tick_evt);
                let resting_fills = matcher.match_resting_orders(&tick_evt, &risk, &mut portfolio);
                for (rord, rfill) in &resting_fills {
                    algo_scheduler.on_child_fill(
                        &rord.id,
                        rord.parent_algo_id.as_deref(),
                        rfill.quantity,
                        rfill.price,
                        rfill.fee,
                        ts_ns,
                    );
                    algo_scheduler.on_child_order_update(rord, ts_ns);
                    check_fill_slippage_guard(
                        &risk,
                        rfill,
                        tick.price,
                        &session_id,
                        &mut logs,
                        alerts.as_ref(),
                    );
                }
                if algo_scheduler.has_active() {
                    let (a_children, a_cancels) = algo_scheduler.on_market_event(
                        ts_ns,
                        &tick.symbol,
                        tick.price,
                        Some((tick.bid, tick.ask)),
                        tick.size,
                        Some(&cur_micro),
                        &risk,
                        &portfolio.symbols,
                    );
                    for cid in a_cancels {
                        matcher.cancel_order_tracked(&cid, ts_ns, &risk);
                    }
                    for (pid, child_req) in a_children {
                        let (ord, fill_opt) = matcher.submit_order(
                            child_req,
                            ts_ns,
                            tick.price,
                            Some((tick.bid, tick.ask)),
                            false,
                            &risk,
                            &mut portfolio,
                        );
                        algo_scheduler.register_child_order(&pid, &ord.id);
                        if let Some(fill) = fill_opt {
                            algo_scheduler.on_child_fill(&ord.id, Some(&pid), fill.quantity, fill.price, fill.fee, ts_ns);
                            check_fill_slippage_guard(&risk, &fill, tick.price, &session_id, &mut logs, alerts.as_ref());
                        }
                        algo_scheduler.on_child_order_update(&ord, ts_ns);
                    }
                }
                for bp_warn in portfolio.check_expiring_option_buying_power(ts_ns, &last_prices, 0.01) {
                    logs.push(LogEntry { ts_ns, level: "WARN".into(), message: bp_warn });
                }
                for exp_msg in portfolio.settle_expiring_options(ts_ns, &last_prices, 0.01) {
                    logs.push(LogEntry { ts_ns, level: "INFO".into(), message: exp_msg });
                }
                portfolio.mark_to_market(&last_prices);
                if let Some(msg) = funding_tracker.on_market_packet(
                    &tick.symbol,
                    ts_ns,
                    tick.price,
                    pkt.funding_rate_bps,
                    pkt.next_funding_ts_ns,
                    ExecutionVenue::LocalPaper,
                    &mut portfolio,
                    true,
                ) {
                    logs.push(LogEntry {
                        ts_ns,
                        level: "INFO".into(),
                        message: msg,
                    });
                }
                let snap = portfolio.snapshot(ts_ns);
                risk.update_equity_at(snap.equity, ts_ns);
                if !risk.daily_loss_triggered {
                    if let Some(reason) = risk.check_daily_loss_breach(snap.equity) {
                        logs.push(LogEntry {
                            ts_ns,
                            level: "RISK".into(),
                            message: reason.clone(),
                        });
                        if let Some(disp) = &alerts {
                            disp.emit(AlertEvent::new(
                                format!("daily_loss:{session_id}"),
                                "daily_loss_limit",
                                AlertSeverity::Critical,
                                "Daily Loss Limit Breached",
                                reason,
                                Some(session_id.clone()),
                            ));
                        }
                        if risk.config.auto_flatten_on_daily_loss {
                            risk.config.kill_switch_active = true;
                            let _ = algo_scheduler.abort_all(ts_ns, "Daily loss limit breached");
                            let _ = matcher.cancel_all_tracked(None, ts_ns, &risk);
                            let targets: Vec<(String, f64)> = portfolio
                                .positions
                                .iter()
                                .filter(|(_, p)| p.quantity.abs() > 1e-12)
                                .map(|(s, p)| (s.clone(), p.quantity))
                                .collect();
                            let orig_ks = risk.config.kill_switch_active;
                            risk.config.kill_switch_active = false;
                            for (fsym, fqty) in targets {
                                let rpx = last_prices.get(&fsym).copied().unwrap_or(tick.price);
                                let mut req = OrderRequest::simple(
                                    fsym,
                                    if fqty > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                    OrderType::Market,
                                    fqty.abs(),
                                );
                                req.time_in_force = TimeInForce::Ioc;
                                req.tag = "daily-loss-flatten".into();
                                let (_, fill_opt) = matcher.submit_order(req, ts_ns, rpx, None, false, &risk, &mut portfolio);
                                if let Some(fill) = fill_opt {
                                    check_fill_slippage_guard(&risk, &fill, rpx, &session_id, &mut logs, alerts.as_ref());
                                }
                            }
                            risk.config.kill_switch_active = orig_ks;
                        }
                    }
                }

                let sc_actions = primitives
                    .maybe_run_universe_selection(
                        ts_ns,
                        false,
                        &snap,
                        &mut indicators,
                        &microstructure,
                        &mut consolidators,
                        &last_prices,
                        &object_store,
                        runtime.as_mut(),
                        Some(&mut logs),
                    )
                    .unwrap_or_default();
                primitives.evaluate_onnx_bindings(
                    &tick.symbol,
                    tick.price,
                    &microstructure,
                    &mut indicators,
                );

                let mut queued_actions: Vec<(StrategyAction, usize)> = Vec::new();
                for a in sc_actions {
                    queued_actions.push((a, 0));
                }
                for (filled_ord, _) in resting_fills {
                    let evt_acts = dispatch_live_order_event(
                        runtime.as_mut(),
                        &filled_ord,
                        ts_ns,
                        &snap,
                        &indicators,
                        &microstructure,
                        &last_prices,
                        &mut object_store,
                        persist_store.as_ref(),
                        &primitives.shared_history,
                        &mut logs,
                    );
                    for a in evt_acts {
                        queued_actions.push((a, 1));
                    }
                }

                let all_actions = evaluate_strategy_on_tick(
                    runtime.as_mut(),
                    resolution,
                    &tick,
                    &snap,
                    &mut indicators,
                    &microstructure,
                    &mut consolidators,
                    &mut primary_consolidators,
                    &schedules,
                    &mut primitives,
                    &mut primary_event_count,
                    &last_prices,
                    &object_store,
                    &mut logs,
                );
                for a in all_actions {
                    queued_actions.push((a, 0));
                }

                let mut queue = std::collections::VecDeque::from(queued_actions);
                while let Some((act, depth)) = queue.pop_front() {
                    let is_set_cal = matches!(act.kind, StrategyActionKind::SetCalendar { .. });
                    if primitives.apply_config_action(
                        &act,
                        &mut indicators,
                        &mut consolidators,
                        &object_store,
                    ) {
                        if is_set_cal {
                            primary_consolidators.clear();
                        }
                        continue;
                    }
                    let allow_orders = depth <= MAX_LIVE_EVENT_CHAIN_DEPTH;
                    match act.kind {
                        StrategyActionKind::SubmitAlgoOrder { spec } if allow_orders => {
                            let sym_u = spec.symbol.to_uppercase();
                            let ref_px = last_prices.get(&sym_u).copied().unwrap_or(tick.price);
                            let ba = bid_asks.get(&sym_u).copied().or(Some((tick.bid, tick.ask)));
                            let snap_a = portfolio.snapshot(ts_ns);
                            let hist_guard = primitives.shared_history.read();
                            let (parent, init_children, warn_opt) = algo_scheduler.submit(
                                spec,
                                ts_ns,
                                ref_px,
                                ba,
                                &snap_a,
                                &risk,
                                &matcher.config,
                                &portfolio.symbols,
                                ExecutionVenue::LocalPaper,
                                Some(&hist_guard),
                                &matcher.open_orders,
                            );
                            drop(hist_guard);
                            if let Some(w) = warn_opt {
                                logs.push(LogEntry { ts_ns, level: "WARN".into(), message: w });
                            }
                            if parent.status == quantlab_core::ParentAlgoStatus::RiskHalted {
                                logs.push(LogEntry {
                                    ts_ns,
                                    level: "WARN".into(),
                                    message: format!("Algo order {} rejected: {}", parent.parent_id, parent.reject_reason.as_deref().unwrap_or("unknown")),
                                });
                            }
                            for child_req in init_children {
                                let (ord, fill_opt) = matcher.submit_order(child_req, ts_ns, ref_px, ba, false, &risk, &mut portfolio);
                                algo_scheduler.register_child_order(&parent.parent_id, &ord.id);
                                if let Some(ref fill) = fill_opt {
                                    algo_scheduler.on_child_fill(&ord.id, Some(&parent.parent_id), fill.quantity, fill.price, fill.fee, ts_ns);
                                    check_fill_slippage_guard(&risk, fill, ref_px, &session_id, &mut logs, alerts.as_ref());
                                }
                                algo_scheduler.on_child_order_update(&ord, ts_ns);
                            }
                        }
                        StrategyActionKind::CancelAlgoOrder { parent_id } => {
                            for cid in algo_scheduler.cancel_algo(&parent_id, ts_ns) {
                                matcher.cancel_order_tracked(&cid, ts_ns, &risk);
                            }
                        }
                        StrategyActionKind::SubmitCombo { combo } if allow_orders => {
                            let (orders, _fills, warn_opt) = matcher.submit_combo(&combo, ts_ns, &last_prices, &risk, &mut portfolio);
                            if let Some(msg) = warn_opt {
                                logs.push(LogEntry { ts_ns, level: "WARN".into(), message: msg });
                            }
                            if !orders.is_empty() {
                                portfolio.mark_to_market(&last_prices);
                                let after = portfolio.snapshot(ts_ns);
                                for ord in &orders {
                                    if ord.status == OrderStatus::Filled || ord.status == OrderStatus::RiskRejected {
                                        for next_a in dispatch_live_order_event(
                                            runtime.as_mut(),
                                            ord,
                                            ts_ns,
                                            &after,
                                            &indicators,
                                            &microstructure,
                                            &last_prices,
                                            &mut object_store,
                                            persist_store.as_ref(),
                                            &primitives.shared_history,
                                            &mut logs,
                                        ) {
                                            queue.push_back((next_a, depth + 1));
                                        }
                                    }
                                }
                            }
                        }
                        StrategyActionKind::SubmitOrder { request } if allow_orders => {
                            let ref_px = last_prices.get(&request.symbol.to_uppercase()).copied().unwrap_or(tick.price);
                            let (ord, fill_opt) = matcher.submit_order(request, ts_ns, ref_px, Some((tick.bid, tick.ask)), false, &risk, &mut portfolio);
                            if let Some(reason) = &ord.reject_reason {
                                emit_throttle_alert(alerts.as_ref(), &session_id, reason);
                                logs.push(LogEntry { ts_ns, level: "WARN".into(), message: format!("Risk rejected {}: {}", ord.symbol, reason) });
                            }
                            if let Some(fill) = &fill_opt {
                                check_fill_slippage_guard(&risk, fill, ref_px, &session_id, &mut logs, alerts.as_ref());
                            }
                            if fill_opt.is_some() || ord.status == OrderStatus::RiskRejected {
                                let after = portfolio.snapshot(ts_ns);
                                for next_a in dispatch_live_order_event(
                                    runtime.as_mut(),
                                    &ord,
                                    ts_ns,
                                    &after,
                                    &indicators,
                                    &microstructure,
                                    &last_prices,
                                    &mut object_store,
                                    persist_store.as_ref(),
                                    &primitives.shared_history,
                                    &mut logs,
                                ) {
                                    queue.push_back((next_a, depth + 1));
                                }
                            }
                        }
                        StrategyActionKind::QuoteTwoSided {
                            symbol: qsym,
                            bid_price,
                            bid_size,
                            ask_price,
                            ask_size,
                            price_tolerance_bps,
                            tag,
                        } if allow_orders => {
                            let ref_px = last_prices.get(&qsym.to_uppercase()).copied().unwrap_or(tick.price);
                            matcher.sync_two_sided_quotes(
                                &qsym,
                                bid_price,
                                bid_size,
                                ask_price,
                                ask_size,
                                price_tolerance_bps,
                                &tag,
                                ts_ns,
                                ref_px,
                                Some((tick.bid, tick.ask)),
                                false,
                                &risk,
                                &mut portfolio,
                            );
                        }
                        StrategyActionKind::SetHoldings { symbol: s, target_weight, tag } if allow_orders => {
                            if let Some(oreq) = MatchingEngine::build_target_weight_order(&s, target_weight, tag, &portfolio, &last_prices) {
                                let ref_px = last_prices.get(&oreq.symbol).copied().unwrap_or(tick.price);
                                let (ord, fill_opt) = matcher.submit_order(oreq, ts_ns, ref_px, Some((tick.bid, tick.ask)), false, &risk, &mut portfolio);
                                if let Some(reason) = &ord.reject_reason {
                                    emit_throttle_alert(alerts.as_ref(), &session_id, reason);
                                }
                                if let Some(fill) = &fill_opt {
                                    check_fill_slippage_guard(&risk, fill, ref_px, &session_id, &mut logs, alerts.as_ref());
                                }
                                if fill_opt.is_some() || ord.status == OrderStatus::RiskRejected {
                                    let after = portfolio.snapshot(ts_ns);
                                    for next_a in dispatch_live_order_event(
                                        runtime.as_mut(),
                                        &ord,
                                        ts_ns,
                                        &after,
                                        &indicators,
                                        &microstructure,
                                        &last_prices,
                                        &mut object_store,
                                        persist_store.as_ref(),
                                        &primitives.shared_history,
                                        &mut logs,
                                    ) {
                                        queue.push_back((next_a, depth + 1));
                                    }
                                }
                            }
                        }
                        StrategyActionKind::RebalancePortfolio { targets, tag } if allow_orders => {
                            for oreq in MatchingEngine::build_portfolio_rebalance_orders(&targets, &tag, &portfolio, &last_prices) {
                                let ref_px = last_prices.get(&oreq.symbol).copied().unwrap_or(tick.price);
                                let (ord, fill_opt) = matcher.submit_order(oreq, ts_ns, ref_px, Some((tick.bid, tick.ask)), false, &risk, &mut portfolio);
                                if let Some(reason) = &ord.reject_reason {
                                    emit_throttle_alert(alerts.as_ref(), &session_id, reason);
                                }
                                if let Some(fill) = &fill_opt {
                                    check_fill_slippage_guard(&risk, fill, ref_px, &session_id, &mut logs, alerts.as_ref());
                                }
                            }
                        }
                        StrategyActionKind::Liquidate { symbol: s, tag } if allow_orders => {
                            let targets: Vec<(String, f64)> = match s {
                                Some(sym_u) => portfolio.positions.get(&sym_u.to_uppercase()).map(|p| vec![(sym_u.to_uppercase(), p.quantity)]).unwrap_or_default(),
                                None => portfolio.positions.iter().map(|(k, p)| (k.clone(), p.quantity)).collect(),
                            };
                            for (tsym, q) in targets {
                                if q.abs() <= 1e-12 { continue; }
                                let mut oreq = OrderRequest::simple(
                                    tsym.clone(),
                                    if q > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                    OrderType::Market,
                                    q.abs(),
                                );
                                oreq.tag = tag.clone();
                                let ref_px = last_prices.get(&tsym).copied().unwrap_or(tick.price);
                                let (_, fill_opt) = matcher.submit_order(oreq, ts_ns, ref_px, Some((tick.bid, tick.ask)), false, &risk, &mut portfolio);
                                if let Some(fill) = fill_opt {
                                    check_fill_slippage_guard(&risk, &fill, ref_px, &session_id, &mut logs, alerts.as_ref());
                                }
                            }
                        }
                        StrategyActionKind::CancelOrder { order_id } => {
                            matcher.cancel_order_tracked(&order_id, ts_ns, &risk);
                        }
                        StrategyActionKind::CancelAll { symbol: s } => {
                            matcher.cancel_all_tracked(s.as_deref(), ts_ns, &risk);
                        }
                        StrategyActionKind::RegisterConsolidator { symbol: csym, period_secs } => {
                            consolidators.register(&csym, period_secs);
                        }
                        StrategyActionKind::ScheduleInterval { every_n_bars, name } => {
                            if !schedules.iter().any(|(n, s)| *n == every_n_bars && s == &name) {
                                schedules.push((every_n_bars, name));
                            }
                        }
                        StrategyActionKind::Log { level, message } => {
                            logs.push(LogEntry { ts_ns, level, message });
                        }
                        StrategyActionKind::StoreSet { key, value } => {
                            if let Some(sink) = &persist_store {
                                sink(&key, &value);
                            }
                            object_store.insert(key, value);
                        }
                        _ => {}
                    }
                }

                portfolio.mark_to_market(&last_prices);
                tracker.record_ns(t0.elapsed().as_nanos() as u64);

                trim_logs(&mut logs);

                let snapshot_now = {
                    let mut g = shared_snap.write();
                    g.running = true;
                    g.kill_switch_active = risk.config.kill_switch_active;
                    g.risk_config = risk.config.clone();
                    g.portfolio = portfolio.snapshot(ts_ns);
                    g.last_tick = Some(tick);
                    g.orderbook = Some(ob);
                    g.microstructure = Some(cur_micro);
                    g.open_orders = matcher.open_orders.clone();
                    g.recent_orders = matcher.all_orders.iter().rev().take(50).cloned().collect();
                    g.recent_fills = matcher.fills.iter().rev().take(50).cloned().collect();
                    g.algo_orders = algo_scheduler.snapshot();
                    g.logs = logs.clone();
                    g.latency = tracker.report();
                    g.ticks_processed = ticks_processed;
                    g.clone()
                };

                if last_broadcast.elapsed() >= Duration::from_millis(100) {
                    let _ = ws_tx.send(PaperWsEvent::Snapshot { snapshot: snapshot_now });
                    last_broadcast = Instant::now();
                }
            }
            _ = algo_timer.tick() => {
                if algo_scheduler.has_active() {
                    let ts_ns = now_ns();
                    let (a_children, a_cancels) = algo_scheduler.on_timer(
                        ts_ns,
                        &last_prices,
                        &bid_asks,
                        &risk,
                        &portfolio.symbols,
                    );
                    for cid in a_cancels {
                        matcher.cancel_order_tracked(&cid, ts_ns, &risk);
                    }
                    for (pid, child_req) in a_children {
                        let ref_px = last_prices.get(&child_req.symbol.to_uppercase()).copied().unwrap_or(start_price);
                        let ba = bid_asks.get(&child_req.symbol.to_uppercase()).copied();
                        let (ord, fill_opt) = matcher.submit_order(child_req, ts_ns, ref_px, ba, false, &risk, &mut portfolio);
                        algo_scheduler.register_child_order(&pid, &ord.id);
                        if let Some(fill) = fill_opt {
                            algo_scheduler.on_child_fill(&ord.id, Some(&pid), fill.quantity, fill.price, fill.fee, ts_ns);
                            check_fill_slippage_guard(&risk, &fill, ref_px, &session_id, &mut logs, alerts.as_ref());
                        }
                        algo_scheduler.on_child_order_update(&ord, ts_ns);
                    }
                    let mut g = shared_snap.write();
                    g.algo_orders = algo_scheduler.snapshot();
                    g.open_orders = matcher.open_orders.clone();
                }
            }
            else => break,
        }
    }

    let _ = runtime.shutdown();
    {
        let mut g = shared_snap.write();
        g.running = false;
        g.logs.push(LogEntry {
            ts_ns: now_ns(),
            level: "INFO".into(),
            message: format!("Paper session {} stopped.", session_id),
        });
        let _ = ws_tx.send(PaperWsEvent::Snapshot {
            snapshot: g.clone(),
        });
    }
}

struct IbkrSessionOmsState {
    session_short: String,
    order_seq: u64,
    orders_by_ib_id: BTreeMap<i64, Order>,
    rejected_local_orders: Vec<Order>,
    own_ib_ids: HashSet<i64>,
    ql_id_to_ib_id: HashMap<String, i64>,
    fills: Vec<Fill>,
    exec_id_to_idx: HashMap<String, usize>,
}

impl IbkrSessionOmsState {
    fn new(session_id: &str) -> Self {
        let short: String = session_id.chars().take(8).collect();
        Self {
            session_short: short,
            order_seq: 0,
            orders_by_ib_id: BTreeMap::new(),
            rejected_local_orders: Vec::new(),
            own_ib_ids: HashSet::new(),
            ql_id_to_ib_id: HashMap::new(),
            fills: Vec::new(),
            exec_id_to_idx: HashMap::new(),
        }
    }

    fn open_orders_vec(&self) -> Vec<Order> {
        self.orders_by_ib_id
            .values()
            .filter(|o| o.status.is_open())
            .cloned()
            .collect()
    }

    fn recent_orders_vec(&self) -> Vec<Order> {
        let mut all: Vec<Order> = self
            .orders_by_ib_id
            .values()
            .cloned()
            .chain(self.rejected_local_orders.iter().cloned())
            .collect();
        all.sort_by_key(|a| std::cmp::Reverse(a.updated_ts_ns));
        all.truncate(50);
        all
    }
}

/// Single Source of Truth (SSOT) accounting for IBKR Live & Paper sessions.
/// Separates broker-reported `NetLiquidation` / `TotalCashValue` / positions from the local
/// execution-driven `shadow_portfolio` so asynchronous TWS updates never corrupt `cash` mid-fill
/// or trigger false drawdown circuit breakers.
struct IbkrAccountLedger {
    shadow_portfolio: PortfolioAccountant,
    broker_cash: Option<f64>,
    broker_nav: Option<f64>,
    broker_positions: BTreeMap<String, Position>,
    broker_positions_synced: bool,
    shadow_seeded_cash: bool,
    shadow_traded_symbols: HashSet<String>,
    last_reconcile_warn_ns: HashMap<String, i64>,
}

impl IbkrAccountLedger {
    fn new(initial_portfolio: PortfolioAccountant) -> Self {
        Self {
            shadow_portfolio: initial_portfolio,
            broker_cash: None,
            broker_nav: None,
            broker_positions: BTreeMap::new(),
            broker_positions_synced: false,
            shadow_seeded_cash: false,
            shadow_traded_symbols: HashSet::new(),
            last_reconcile_warn_ns: HashMap::new(),
        }
    }

    fn apply_execution(&mut self, fill: &mut Fill) {
        self.shadow_traded_symbols
            .insert(fill.symbol.to_uppercase());
        self.shadow_portfolio.apply_fill(fill);
    }

    fn apply_commission(&mut self, delta_fee: f64) {
        if delta_fee.is_finite() && delta_fee != 0.0 {
            self.shadow_portfolio.total_fees += delta_fee;
            let base_ccy = self.shadow_portfolio.base_currency.clone();
            self.shadow_portfolio
                .apply_cash_delta_in_ccy(&base_ccy, -delta_fee);
        }
    }

    fn on_broker_cash(&mut self, cash_val: f64) {
        if !cash_val.is_finite() {
            return;
        }
        self.broker_cash = Some(cash_val);
        // Seed shadow cash ONCE at startup before any executions so shadow equity starts aligned
        // without ever overwriting shadow cash asynchronously after fills occur.
        if !self.shadow_seeded_cash
            && self.shadow_portfolio.total_traded_notional <= 1e-12
            && self.shadow_portfolio.positions.is_empty()
        {
            self.shadow_portfolio.set_base_cash(cash_val);
            self.shadow_portfolio.initial_cash = cash_val;
            self.shadow_seeded_cash = true;
        }
    }

    fn on_broker_nav(&mut self, nlv: f64, risk: &mut RiskGate) {
        if !nlv.is_finite() || nlv <= 0.0 {
            return;
        }
        if self.broker_nav.is_none() {
            // Establish initial authoritative risk peak from live broker NAV.
            risk.peak_equity = nlv;
        } else {
            risk.update_equity(nlv);
        }
        self.broker_nav = Some(nlv);
    }

    fn on_broker_position(
        &mut self,
        symbol: &str,
        pos: Option<Position>,
        ts_ns: i64,
        logs: &mut Vec<LogEntry>,
    ) {
        let up_sym = symbol.to_uppercase();
        self.broker_positions_synced = true;
        let broker_qty = pos.as_ref().map(|p| p.quantity).unwrap_or(0.0);

        match pos {
            Some(p) if p.quantity.abs() > 1e-12 => {
                // Seed pre-existing startup positions into shadow ledger if untouched by session fills.
                if !self.shadow_traded_symbols.contains(&up_sym)
                    && !self.shadow_portfolio.positions.contains_key(&up_sym)
                {
                    self.shadow_portfolio
                        .positions
                        .insert(up_sym.clone(), p.clone());
                }
                self.broker_positions.insert(up_sym.clone(), p);
            }
            _ => {
                self.broker_positions.remove(&up_sym);
            }
        }

        // Reconcile broker-reported position against local shadow ledger.
        let shadow_qty = self
            .shadow_portfolio
            .positions
            .get(&up_sym)
            .map(|p| p.quantity)
            .unwrap_or(0.0);
        if (broker_qty - shadow_qty).abs() > 1e-4 {
            let last_warn = self
                .last_reconcile_warn_ns
                .get(&up_sym)
                .copied()
                .unwrap_or(0);
            if ts_ns.saturating_sub(last_warn) >= 5_000_000_000 {
                self.last_reconcile_warn_ns.insert(up_sym.clone(), ts_ns);
                logs.push(LogEntry {
                    ts_ns,
                    level: "WARN".into(),
                    message: format!(
                        "IBKR reconciliation drift on {up_sym}: broker_qty={broker_qty:.4} vs shadow_qty={shadow_qty:.4} (using broker position as authoritative)"
                    ),
                });
            }
        }
    }

    fn mark_to_market(&mut self, prices: &HashMap<String, f64>) {
        self.shadow_portfolio.mark_to_market(prices);
        for (sym, pos) in self.broker_positions.iter_mut() {
            if let Some(&px) = prices.get(sym) {
                if px > 0.0 {
                    pos.market_price = px;
                    pos.market_value = pos.quantity * px;
                    pos.unrealized_pnl = (px - pos.avg_cost) * pos.quantity;
                }
            }
        }
    }

    fn authoritative_equity(&self, ts_ns: i64) -> f64 {
        self.broker_nav
            .unwrap_or_else(|| self.shadow_portfolio.snapshot(ts_ns).equity)
    }

    fn positions_view(&self) -> &BTreeMap<String, Position> {
        if self.broker_positions_synced {
            &self.broker_positions
        } else {
            &self.shadow_portfolio.positions
        }
    }

    /// Returns a consistent `PortfolioSnapshot` without mixing asynchronous `broker_cash`
    /// with un-synchronized `shadow_portfolio.positions`.
    fn snapshot(&self, ts_ns: i64) -> PortfolioSnapshot {
        let shadow_snap = self.shadow_portfolio.snapshot(ts_ns);
        let positions = self.positions_view().clone();
        let holdings_value: f64 = positions.values().map(|p| p.market_value).sum();
        let unrealized_pnl: f64 = positions.values().map(|p| p.unrealized_pnl).sum();
        let equity = self.broker_nav.unwrap_or(shadow_snap.equity);
        let cash = if self.broker_nav.is_some() {
            self.broker_cash.unwrap_or(equity - holdings_value)
        } else if self.broker_positions_synced {
            self.broker_cash.unwrap_or(shadow_snap.cash)
        } else {
            shadow_snap.cash
        };
        PortfolioSnapshot {
            ts_ns,
            cash,
            equity,
            holdings_value,
            unrealized_pnl,
            realized_pnl: shadow_snap.realized_pnl,
            total_fees: shadow_snap.total_fees,
            positions,
            ..shadow_snap
        }
    }

    fn build_target_weight_order(
        &self,
        symbol: &str,
        target_weight: f64,
        tag: String,
        prices: &HashMap<String, f64>,
    ) -> Option<OrderRequest> {
        let snap = self.snapshot(0);
        let mut temp = PortfolioAccountant::with_config(
            snap.cash,
            self.shadow_portfolio.account_type,
            self.shadow_portfolio.symbols.clone(),
        );
        temp.positions = snap.positions;
        // Adjust temp cash so temp.snapshot(0).equity == snap.equity
        let holdings: f64 = temp.positions.values().map(|p| p.market_value).sum();
        temp.set_base_cash(snap.equity - holdings);
        MatchingEngine::build_target_weight_order(symbol, target_weight, tag, &temp, prices)
    }

    fn build_portfolio_rebalance_orders(
        &self,
        targets: &BTreeMap<String, f64>,
        tag: &str,
        prices: &HashMap<String, f64>,
    ) -> Vec<OrderRequest> {
        let snap = self.snapshot(0);
        let mut temp = PortfolioAccountant::with_config(
            snap.cash,
            self.shadow_portfolio.account_type,
            self.shadow_portfolio.symbols.clone(),
        );
        temp.positions = snap.positions;
        let holdings: f64 = temp.positions.values().map(|p| p.market_value).sum();
        temp.set_base_cash(snap.equity - holdings);
        MatchingEngine::build_portfolio_rebalance_orders(targets, tag, &temp, prices)
    }
}

#[allow(clippy::too_many_arguments)]
async fn route_order_via_ibkr(
    session_id: &str,
    mut req: OrderRequest,
    ref_price: f64,
    bypass_risk_for_flatten: bool,
    ibkr_cfg: &IbkrConfig,
    exec_cfg: &ExecutionConfig,
    base_specs: &SymbolPropertiesRegistry,
    sock: &mut IbkrSocket,
    risk: &RiskGate,
    snap: &PortfolioSnapshot,
    oms: &mut IbkrSessionOmsState,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    let ts_ns = now_ns();
    let sym = req.symbol.trim().to_uppercase();
    req.symbol = sym.clone();
    let contract = IbkrContractSpec::from_config(&sym, ibkr_cfg);
    let mut specs = base_specs.clone();
    let mut props = specs.resolve(&sym);
    if let Ok(m) = contract.multiplier.trim().parse::<f64>() {
        if m.is_finite() && m > 0.0 {
            props.contract_multiplier = m;
            specs.upsert(props.clone());
        }
    }

    let raw_qty = req.quantity;
    if !bypass_risk_for_flatten && req.quantity.is_finite() && req.quantity > 0.0 {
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

    if !bypass_risk_for_flatten {
        let open_orders = oms.open_orders_vec();
        let decision = if raw_qty.is_finite() && raw_qty > 0.0 && req.quantity <= 0.0 {
            crate::risk::RiskDecision::reject(format!(
                "Order qty {:.6} for {sym} quantized to 0 below exchange lot_size {:.6}",
                raw_qty, props.lot_size
            ))
        } else {
            risk.check_order_with_specs_at(
                &req,
                ref_price,
                snap,
                exec_cfg,
                &open_orders,
                &specs,
                ts_ns,
            )
        };
        if !decision.approved {
            oms.order_seq += 1;
            let rej_id = format!("ql-rej-{}", oms.order_seq);
            let reason = decision
                .reason
                .unwrap_or_else(|| "Blocked by pre-trade RiskGate".into());
            emit_throttle_alert(alerts, session_id, &reason);
            logs.push(LogEntry {
                ts_ns,
                level: "WARN".into(),
                message: format!("Pre-Trade RiskGate blocked IBKR order on {sym}: {reason}"),
            });
            oms.rejected_local_orders.push(Order {
                id: rej_id.clone(),
                client_order_id: req.client_order_id.unwrap_or(rej_id),
                symbol: sym,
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
                effective_ts_ns: ts_ns,
                pending_cancel_ts_ns: None,
                parent_algo_id: None,
                extended_hours: false,
                status: OrderStatus::RiskRejected,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: Some(reason),
                tag: req.tag,
            });
            return;
        }
    }

    oms.order_seq += 1;
    let seq = oms.order_seq;
    let order_ref_base = format!("ql:{}:{}", oms.session_short, seq);
    let acct = sock.verified_account.clone();
    let wire_orders = build_ibkr_wire_orders(
        &mut sock.next_valid_id,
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
        &acct,
        &order_ref_base,
        ibkr_cfg.outside_rth,
    );

    for wo in wire_orders {
        let ord_id_str = format!("ib-{}", wo.order_id);
        let side = if wo.action == "SELL" {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };
        let otype = match wo.order_type.as_str() {
            "LMT" => OrderType::Limit,
            "STP" => OrderType::Stop,
            "STP LMT" => OrderType::StopLimit,
            "TRAIL" => OrderType::TrailingStop,
            _ => OrderType::Market,
        };
        let client_id_str = req
            .client_order_id
            .clone()
            .unwrap_or_else(|| wo.order_ref.clone());

        match sock.place_order(&contract, &wo).await {
            Ok(()) => {
                oms.own_ib_ids.insert(wo.order_id);
                oms.ql_id_to_ib_id.insert(ord_id_str.clone(), wo.order_id);
                oms.ql_id_to_ib_id
                    .insert(wo.order_id.to_string(), wo.order_id);
                oms.ql_id_to_ib_id.insert(wo.order_ref.clone(), wo.order_id);
                oms.orders_by_ib_id.insert(
                    wo.order_id,
                    Order {
                        id: ord_id_str,
                        client_order_id: client_id_str,
                        symbol: sym.clone(),
                        side,
                        order_type: otype,
                        quantity: wo.total_quantity,
                        filled_qty: 0.0,
                        avg_fill_price: 0.0,
                        limit_price: wo.lmt_price,
                        stop_price: wo.aux_price,
                        trailing_amount: None,
                        trailing_pct: wo.trailing_percent,
                        take_profit: req.take_profit,
                        stop_loss: req.stop_loss,
                        oco_group: if wo.oca_group.is_empty() {
                            None
                        } else {
                            Some(wo.oca_group.clone())
                        },
                        time_in_force: req.time_in_force,
                        post_only: req.post_only,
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
                        tag: if req.tag.is_empty() {
                            wo.order_ref.clone()
                        } else {
                            req.tag.clone()
                        },
                    },
                );
                logs.push(LogEntry {
                    ts_ns,
                    level: "INFO".into(),
                    message: format!(
                        "Routed {} {} {} {} to IBKR [acct={}, ibOrderId={}, ref={}]",
                        wo.action,
                        wo.total_quantity,
                        sym,
                        wo.order_type,
                        acct,
                        wo.order_id,
                        wo.order_ref
                    ),
                });
            }
            Err(err) => {
                logs.push(LogEntry {
                    ts_ns,
                    level: "ERROR".into(),
                    message: format!(
                        "IBKR socket write failed while placing order {} on {}: {}",
                        wo.order_id, sym, err
                    ),
                });
            }
        }
    }
}

/// Shared IBKR `StrategyAction` dispatcher invoked identically across `TickPrice`,
/// `TickByTickBidAsk`, `RealtimeBar`, and `OrderStatus` follow-up events so market-making,
/// portfolio rebalancing, cancellations, primitive config actions, and `RiskGate` checks
/// behave identically in every feed mode.
#[allow(clippy::too_many_arguments)]
async fn dispatch_ibkr_strategy_actions(
    session_id: &str,
    actions: Vec<StrategyAction>,
    ts_ns: i64,
    fallback_ref_price: f64,
    ibkr_cfg: &IbkrConfig,
    exec_cfg: &ExecutionConfig,
    last_prices: &HashMap<String, f64>,
    ledger: &IbkrAccountLedger,
    snap: &PortfolioSnapshot,
    sock: &mut IbkrSocket,
    risk: &RiskGate,
    oms: &mut IbkrSessionOmsState,
    indicators: &mut IndicatorRegistry,
    consolidators: &mut ConsolidatorRegistry,
    primary_consolidators: &mut HashMap<String, BarConsolidator>,
    primitives: &mut SessionPrimitives,
    schedules: &mut Vec<(usize, String)>,
    object_store: &mut HashMap<String, String>,
    persist_store: Option<&ObjectStorePersistFn>,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    let base_specs = &ledger.shadow_portfolio.symbols;
    for act in actions {
        let is_set_cal = matches!(act.kind, StrategyActionKind::SetCalendar { .. });
        if primitives.apply_config_action(&act, indicators, consolidators, object_store) {
            if is_set_cal {
                primary_consolidators.clear();
            }
            continue;
        }
        match act.kind {
            StrategyActionKind::SubmitOrder { request } => {
                let rpx = last_prices
                    .get(&request.symbol.to_uppercase())
                    .copied()
                    .unwrap_or(fallback_ref_price);
                route_order_via_ibkr(
                    session_id, request, rpx, false, ibkr_cfg, exec_cfg, base_specs, sock, risk,
                    snap, oms, logs, alerts,
                )
                .await;
            }
            StrategyActionKind::QuoteTwoSided {
                symbol: qsym,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                price_tolerance_bps,
                tag,
            } => {
                let su = qsym.to_uppercase();
                let tol_frac = (price_tolerance_bps.max(0.0)) / 10_000.0;
                let bid_tag = format!("{tag}-bid");
                let ask_tag = format!("{tag}-ask");

                let mut keep_bid = false;
                let mut keep_ask = false;
                let mut to_cancel = Vec::new();
                for (&ib_id, ord) in &oms.orders_by_ib_id {
                    if !oms.own_ib_ids.contains(&ib_id) || !ord.status.is_open() || ord.symbol != su
                    {
                        continue;
                    }
                    if ord.side == OrderSide::Buy && ord.tag == bid_tag {
                        if let (Some(bp), Some(cur_p)) = (bid_price, ord.limit_price) {
                            let diff = ((cur_p - bp).abs()) / bp.max(1e-12);
                            if bid_size > 0.0 && diff <= tol_frac {
                                keep_bid = true;
                                continue;
                            }
                        }
                        to_cancel.push(ib_id);
                    } else if ord.side == OrderSide::Sell && ord.tag == ask_tag {
                        if let (Some(ap), Some(cur_p)) = (ask_price, ord.limit_price) {
                            let diff = ((cur_p - ap).abs()) / ap.max(1e-12);
                            if ask_size > 0.0 && diff <= tol_frac {
                                keep_ask = true;
                                continue;
                            }
                        }
                        to_cancel.push(ib_id);
                    }
                }
                for cid in to_cancel {
                    if sock.cancel_order(cid).await.is_ok() {
                        risk.record_cancel();
                    }
                }
                let rpx = last_prices.get(&su).copied().unwrap_or(fallback_ref_price);
                if !keep_bid {
                    if let Some(bp) = bid_price {
                        if bp > 0.0 && bid_size > 0.0 {
                            let mut req = OrderRequest::simple(
                                su.clone(),
                                OrderSide::Buy,
                                OrderType::Limit,
                                bid_size,
                            );
                            req.limit_price = Some(bp);
                            req.tag = bid_tag;
                            route_order_via_ibkr(
                                session_id, req, rpx, false, ibkr_cfg, exec_cfg, base_specs, sock,
                                risk, snap, oms, logs, alerts,
                            )
                            .await;
                        }
                    }
                }
                if !keep_ask {
                    if let Some(ap) = ask_price {
                        if ap > 0.0 && ask_size > 0.0 {
                            let mut req = OrderRequest::simple(
                                su,
                                OrderSide::Sell,
                                OrderType::Limit,
                                ask_size,
                            );
                            req.limit_price = Some(ap);
                            req.tag = ask_tag;
                            route_order_via_ibkr(
                                session_id, req, rpx, false, ibkr_cfg, exec_cfg, base_specs, sock,
                                risk, snap, oms, logs, alerts,
                            )
                            .await;
                        }
                    }
                }
            }
            StrategyActionKind::SetHoldings {
                symbol: s,
                target_weight,
                tag,
            } => {
                if let Some(oreq) =
                    ledger.build_target_weight_order(&s, target_weight, tag, last_prices)
                {
                    let rpx = last_prices
                        .get(&oreq.symbol)
                        .copied()
                        .unwrap_or(fallback_ref_price);
                    route_order_via_ibkr(
                        session_id, oreq, rpx, false, ibkr_cfg, exec_cfg, base_specs, sock, risk,
                        snap, oms, logs, alerts,
                    )
                    .await;
                }
            }
            StrategyActionKind::RebalancePortfolio { targets, tag } => {
                for oreq in ledger.build_portfolio_rebalance_orders(&targets, &tag, last_prices) {
                    let rpx = last_prices
                        .get(&oreq.symbol)
                        .copied()
                        .unwrap_or(fallback_ref_price);
                    route_order_via_ibkr(
                        session_id, oreq, rpx, false, ibkr_cfg, exec_cfg, base_specs, sock, risk,
                        snap, oms, logs, alerts,
                    )
                    .await;
                }
            }
            StrategyActionKind::Liquidate { symbol: s, tag } => {
                let targets: Vec<(String, f64)> = match s {
                    Some(sym_u) => ledger
                        .positions_view()
                        .get(&sym_u.to_uppercase())
                        .map(|p| vec![(sym_u.to_uppercase(), p.quantity)])
                        .unwrap_or_default(),
                    None => ledger
                        .positions_view()
                        .iter()
                        .map(|(k, p)| (k.clone(), p.quantity))
                        .collect(),
                };
                for (tsym, q) in targets {
                    if q.abs() <= 1e-12 {
                        continue;
                    }
                    let mut oreq = OrderRequest::simple(
                        tsym.clone(),
                        if q > 0.0 {
                            OrderSide::Sell
                        } else {
                            OrderSide::Buy
                        },
                        OrderType::Market,
                        q.abs(),
                    );
                    oreq.tag = tag.clone();
                    let rpx = last_prices
                        .get(&tsym)
                        .copied()
                        .unwrap_or(fallback_ref_price);
                    route_order_via_ibkr(
                        session_id, oreq, rpx, false, ibkr_cfg, exec_cfg, base_specs, sock, risk,
                        snap, oms, logs, alerts,
                    )
                    .await;
                }
            }
            StrategyActionKind::CancelOrder { order_id } => {
                let resolved = oms
                    .ql_id_to_ib_id
                    .get(&order_id)
                    .copied()
                    .or_else(|| {
                        order_id
                            .strip_prefix("ib-")
                            .and_then(|s| s.parse::<i64>().ok())
                    })
                    .or_else(|| order_id.parse::<i64>().ok());
                if let Some(ib_id) = resolved {
                    if sock.cancel_order(ib_id).await.is_ok() {
                        risk.record_cancel();
                    }
                }
            }
            StrategyActionKind::CancelAll { symbol: s } => {
                let filter_sym = s.map(|v| v.to_uppercase());
                let ids: Vec<i64> = oms
                    .orders_by_ib_id
                    .iter()
                    .filter(|(id, o)| {
                        oms.own_ib_ids.contains(id)
                            && o.status.is_open()
                            && filter_sym
                                .as_ref()
                                .map(|fs| &o.symbol == fs)
                                .unwrap_or(true)
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for ib_id in ids {
                    if sock.cancel_order(ib_id).await.is_ok() {
                        risk.record_cancel();
                    }
                }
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
            StrategyActionKind::Log { level, message } => {
                logs.push(LogEntry {
                    ts_ns,
                    level,
                    message,
                });
            }
            StrategyActionKind::StoreSet { key, value } => {
                if let Some(sink) = persist_store {
                    sink(&key, &value);
                }
                object_store.insert(key, value);
            }
            StrategyActionKind::UpdateOrder {
                order_id,
                quantity,
                limit_price,
                stop_price,
            } => {
                let resolved = oms.ql_id_to_ib_id.get(&order_id).copied().or_else(|| {
                    order_id
                        .strip_prefix("ib-")
                        .and_then(|s| s.parse::<i64>().ok())
                });
                if let Some(ib_id) = resolved {
                    if let Some(existing) = oms.orders_by_ib_id.get(&ib_id).cloned() {
                        if sock.cancel_order(ib_id).await.is_ok() {
                            risk.record_cancel();
                        }
                        let mut repl = OrderRequest::simple(
                            existing.symbol.clone(),
                            existing.side,
                            existing.order_type,
                            quantity.unwrap_or(existing.quantity),
                        );
                        repl.limit_price = limit_price.or(existing.limit_price);
                        repl.stop_price = stop_price.or(existing.stop_price);
                        repl.post_only = existing.post_only;
                        repl.time_in_force = existing.time_in_force;
                        repl.tag = existing.tag;
                        let rpx = last_prices
                            .get(&existing.symbol)
                            .copied()
                            .unwrap_or(fallback_ref_price);
                        route_order_via_ibkr(
                            session_id, repl, rpx, false, ibkr_cfg, exec_cfg, base_specs, sock,
                            risk, snap, oms, logs, alerts,
                        )
                        .await;
                    }
                }
            }
            StrategyActionKind::SubmitCombo { combo } => {
                if combo.legs.len() >= 2 && combo.legs.len() <= 4 {
                    let underlying = combo.underlying.trim().to_uppercase();
                    let ref_px = last_prices
                        .get(&underlying)
                        .copied()
                        .unwrap_or(fallback_ref_price);
                    let leg_inputs = build_combo_cluster_inputs(
                        &combo,
                        &ledger.shadow_portfolio,
                        last_prices,
                        ref_px,
                    );
                    let dec = risk.check_combo_order(&leg_inputs, snap, &combo.tag, ts_ns);
                    if !dec.approved {
                        let reason = dec
                            .reason
                            .unwrap_or_else(|| "Combo order rejected by RiskGate".into());
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "WARN".into(),
                            message: format!("IBKR BAG combo rejected by RiskGate: {reason}"),
                        });
                        emit_throttle_alert(alerts, session_id, &reason);
                        continue;
                    }
                    let mut ib_legs = Vec::with_capacity(combo.legs.len());
                    let mut missing_con_id: Option<String> = None;
                    for (idx, l) in combo.legs.iter().enumerate() {
                        let sym = l.symbol.trim().to_uppercase();
                        let Some(con_id) = l.con_id.filter(|&x| x > 0).or_else(|| {
                            ibkr_cfg
                                .contracts
                                .get(&sym)
                                .and_then(|o| o.con_id)
                                .filter(|&x| x > 0)
                        }) else {
                            missing_con_id = Some(format!(
                                "leg {} ({sym}) is missing a verified con_id",
                                idx + 1
                            ));
                            break;
                        };
                        ib_legs.push(crate::ibkr::IbkrComboLeg {
                            con_id,
                            ratio: l.ratio.max(1) as i32,
                            action: match l.side {
                                OrderSide::Buy => "BUY".into(),
                                OrderSide::Sell => "SELL".into(),
                            },
                            exchange: "SMART".into(),
                        });
                    }
                    if let Some(reason) = missing_con_id {
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "WARN".into(),
                            message: format!(
                                "IBKR BAG combo rejected: {reason} (set ComboLeg.con_id or ibkr.contracts[symbol].con_id)"
                            ),
                        });
                        continue;
                    }
                    let bag_id = sock.allocate_order_id();
                    let bag_contract = crate::ibkr::IbkrContractSpec {
                        con_id: 0,
                        symbol: underlying.clone(),
                        sec_type: "BAG".into(),
                        last_trade_date_or_contract_month: String::new(),
                        strike: 0.0,
                        right: String::new(),
                        multiplier: String::new(),
                        exchange: "SMART".into(),
                        primary_exchange: String::new(),
                        currency: ibkr_cfg.currency.clone(),
                        local_symbol: String::new(),
                        trading_class: String::new(),
                    };
                    let order_ref = format!("ql:bag:{bag_id}");
                    let wire_ord = crate::ibkr::IbkrWireOrder {
                        order_id: bag_id,
                        action: "BUY".into(),
                        total_quantity: combo.quantity,
                        order_type: if combo.net_limit_price.is_some() {
                            "LMT".into()
                        } else {
                            "MKT".into()
                        },
                        lmt_price: combo.net_limit_price,
                        aux_price: None,
                        trailing_percent: None,
                        tif: "DAY".into(),
                        oca_group: String::new(),
                        oca_type: 0,
                        account: sock.verified_account.clone(),
                        order_ref: order_ref.clone(),
                        transmit: true,
                        parent_id: 0,
                        outside_rth: ibkr_cfg.outside_rth,
                        display_size: 0,
                    };
                    match sock
                        .place_combo_order(&bag_contract, &ib_legs, &wire_ord)
                        .await
                    {
                        Ok(()) => {
                            let ql_id = format!("ib-bag-{bag_id}");
                            let ord = Order {
                                id: ql_id.clone(),
                                client_order_id: order_ref,
                                symbol: underlying.clone(),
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
                                time_in_force: TimeInForce::Day,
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
                            oms.ql_id_to_ib_id.insert(ql_id, bag_id);
                            oms.own_ib_ids.insert(bag_id);
                            oms.orders_by_ib_id.insert(bag_id, ord);
                            logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "INFO".into(),
                                message: format!(
                                    "Submitted IBKR BAG combo #{bag_id} for {underlying} ({} legs)",
                                    ib_legs.len()
                                ),
                            });
                        }
                        Err(err) => logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "WARN".into(),
                            message: format!("IBKR BAG combo submit failed: {err}"),
                        }),
                    }
                }
            }
            StrategyActionKind::Plot { .. }
            | StrategyActionKind::SetCalendar { .. }
            | StrategyActionKind::RegisterScheduleRule { .. }
            | StrategyActionKind::RegisterUniverse { .. }
            | StrategyActionKind::OnnxBind { .. }
            | StrategyActionKind::SubmitAlgoOrder { .. }
            | StrategyActionKind::CancelAlgoOrder { .. }
            | StrategyActionKind::SetOptionFilter { .. } => {}
        }
    }
}

#[derive(Default, Clone)]
struct IbkrSymbolQuote {
    bid: f64,
    ask: f64,
    last: f64,
    bid_size: f64,
    ask_size: f64,
    last_size: f64,
}

#[allow(clippy::too_many_arguments)]
async fn subscribe_ibkr_session_streams(
    sock: &mut IbkrSocket,
    ibkr_cfg: &IbkrConfig,
    symbols_to_stream: &[String],
    verified_account: &str,
    resolution: Resolution,
    need_warmup: bool,
    warmup_spec: Option<(&str, &str)>,
    exec_req_id: i32,
    req_id_to_sym: &mut HashMap<i32, String>,
    tbt_id_to_sym: &mut HashMap<i32, String>,
    hist_id_to_sym: &mut HashMap<i32, String>,
    quotes_by_sym: &mut HashMap<String, IbkrSymbolQuote>,
    logs: &mut Vec<LogEntry>,
) -> Result<()> {
    req_id_to_sym.clear();
    tbt_id_to_sym.clear();
    hist_id_to_sym.clear();

    sock.req_market_data_type(ibkr_cfg.market_data_type).await?;
    for (idx, sym) in symbols_to_stream.iter().enumerate() {
        let req_id = 1001 + (idx as i32);
        let contract = IbkrContractSpec::from_config(sym, ibkr_cfg);
        sock.req_mkt_data(req_id, &contract, false).await?;
        req_id_to_sym.insert(req_id, sym.clone());
        if ibkr_cfg.tick_by_tick_hft && idx < 3 {
            let tbt_id = 3001 + (idx as i32);
            sock.req_tick_by_tick_data(tbt_id, &contract, "BidAsk")
                .await?;
            tbt_id_to_sym.insert(tbt_id, sym.clone());
        }
        quotes_by_sym
            .entry(sym.clone())
            .or_insert_with(|| IbkrSymbolQuote {
                bid_size: 1.0,
                ask_size: 1.0,
                last_size: 1.0,
                ..IbkrSymbolQuote::default()
            });

        // Request IBKR historical warm-up on initial connection matching primary Resolution.
        if need_warmup {
            if let Some((duration_str, bar_size)) = warmup_spec {
                let hist_id = 5001 + (idx as i32);
                let what = if contract.sec_type == "CASH" {
                    "MIDPOINT"
                } else {
                    "TRADES"
                };
                sock.req_historical_data(
                    hist_id,
                    &contract,
                    duration_str,
                    bar_size,
                    what,
                    !ibkr_cfg.outside_rth,
                )
                .await?;
                hist_id_to_sym.insert(hist_id, sym.clone());
            }
        }
    }

    if !hist_id_to_sym.is_empty() {
        let (dur, bar_sz) = warmup_spec.unwrap_or(("1 M", "1 hour"));
        logs.push(LogEntry {
            ts_ns: now_ns(),
            level: "INFO".into(),
            message: format!(
                "Requested IBKR historical warm-up ({dur} @ {bar_sz}, resolution={resolution:?}) for {} symbol(s): {}",
                symbols_to_stream.len(),
                symbols_to_stream.join(", ")
            ),
        });
    }

    sock.req_account_updates(true, verified_account).await?;
    sock.req_positions().await?;
    sock.req_open_orders().await?;
    sock.req_executions(exec_req_id, verified_account).await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_ibkr_broker_session(
    session_id: String,
    primary_symbol: String,
    universe_symbols: Vec<String>,
    resolution: Resolution,
    mut schedules: Vec<(usize, String)>,
    ibkr_cfg: IbkrConfig,
    mut sock: IbkrSocket,
    mut runtime: Box<dyn StrategyRuntime>,
    mut indicators: IndicatorRegistry,
    mut consolidators: ConsolidatorRegistry,
    mut primitives: SessionPrimitives,
    mut object_store: HashMap<String, String>,
    persist_store: Option<ObjectStorePersistFn>,
    portfolio: PortfolioAccountant,
    exec_cfg: ExecutionConfig,
    risk_cfg: RiskConfig,
    fallback_price: f64,
    mut logs: Vec<LogEntry>,
    shared_snap: Arc<RwLock<PaperSessionSnapshot>>,
    archived_ticks: Arc<RwLock<Vec<Tick>>>,
    alerts: Option<AlertDispatcher>,
    mut cmd_rx: mpsc::Receiver<SessionCommand>,
    stop_tx: watch::Sender<bool>,
    ws_tx: broadcast::Sender<PaperWsEvent>,
) {
    let verified_account = sock.verified_account.clone();
    let symbols_to_stream = if universe_symbols.is_empty() {
        vec![primary_symbol.clone()]
    } else {
        universe_symbols
    };

    let mut req_id_to_sym: HashMap<i32, String> = HashMap::new();
    let mut tbt_id_to_sym: HashMap<i32, String> = HashMap::new();
    let mut hist_id_to_sym: HashMap<i32, String> = HashMap::new();
    let mut quotes_by_sym: HashMap<String, IbkrSymbolQuote> = HashMap::new();
    let warmup_spec = resolution.ibkr_warmup_spec();
    let need_warmup =
        warmup_spec.is_some() && (!consolidators.is_empty() || !indicators.is_empty());
    let mut reconnect_count: i32 = 0;

    let _ = subscribe_ibkr_session_streams(
        &mut sock,
        &ibkr_cfg,
        &symbols_to_stream,
        &verified_account,
        resolution,
        need_warmup,
        warmup_spec,
        9001,
        &mut req_id_to_sym,
        &mut tbt_id_to_sym,
        &mut hist_id_to_sym,
        &mut quotes_by_sym,
        &mut logs,
    )
    .await;

    let mut ledger = IbkrAccountLedger::new(portfolio);
    let mut risk = RiskGate::new(risk_cfg, exec_cfg.initial_cash);
    let mut oms = IbkrSessionOmsState::new(&session_id);
    let mut microstructure = MicrostructureRegistry::new();
    let mut primary_consolidators: HashMap<String, BarConsolidator> = HashMap::new();
    let mut primary_event_count: usize = 0;
    let mut last_prices: HashMap<String, f64> = HashMap::new();
    let mut tracker = LatencyTracker::new(20_000);
    let mut ticks_processed = 0u64;
    let mut last_broadcast = Instant::now();
    let mut latest_tick: Option<Tick> = None;

    loop {
        let mut force_broadcast = false;

        tokio::select! {
            Some(cmd) = cmd_rx.recv() => {
                force_broadcast = true;
                match cmd {
                    SessionCommand::Stop => {
                        let _ = stop_tx.send(true);
                        break;
                    }
                    SessionCommand::UpdateRisk(new_risk) => {
                        risk.config = new_risk;
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "INFO".into(),
                            message: "Updated live pre-trade risk limits on IBKR session.".into(),
                        });
                    }
                    SessionCommand::CancelAlgo(_) => {
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "INFO".into(),
                            message: "CancelAlgo acknowledged on IBKR session.".into(),
                        });
                    }
                    SessionCommand::CancelOrder(oid) => {
                        let resolved = oms
                            .ql_id_to_ib_id
                            .get(&oid)
                            .copied()
                            .or_else(|| oid.strip_prefix("ib-").and_then(|s| s.parse::<i64>().ok()))
                            .or_else(|| oid.parse::<i64>().ok());
                        if let Some(ib_id) = resolved {
                            if let Err(e) = sock.cancel_order(ib_id).await {
                                logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "ERROR".into(),
                                    message: format!("Failed sending IBKR cancelOrder({ib_id}): {e}"),
                                });
                            } else {
                                risk.record_cancel();
                                logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "INFO".into(),
                                    message: format!("Sent IBKR cancelOrder for ib-{ib_id}."),
                                });
                            }
                        } else {
                            logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "WARN".into(),
                                message: format!("Unknown IBKR order reference '{oid}' — cannot cancel."),
                            });
                        }
                    }
                    SessionCommand::CancelAll => {
                        let open_own: Vec<i64> = oms
                            .orders_by_ib_id
                            .iter()
                            .filter(|(id, o)| oms.own_ib_ids.contains(id) && o.status.is_open())
                            .map(|(id, _)| *id)
                            .collect();
                        for ib_id in &open_own {
                            if sock.cancel_order(*ib_id).await.is_ok() {
                                risk.record_cancel();
                            }
                        }
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "INFO".into(),
                            message: format!(
                                "Sent IBKR cancelOrder for {} QuantLab-owned open order(s) (manual TWS orders untouched).",
                                open_own.len()
                            ),
                        });
                    }
                    SessionCommand::SetKillSwitch(active) => {
                        risk.config.kill_switch_active = active;
                        let ts = now_ns();
                        if active {
                            let open_own: Vec<i64> = oms
                                .orders_by_ib_id
                                .iter()
                                .filter(|(id, o)| oms.own_ib_ids.contains(id) && o.status.is_open())
                                .map(|(id, _)| *id)
                                .collect();
                            for ib_id in &open_own {
                                if sock.cancel_order(*ib_id).await.is_ok() {
                                    risk.record_cancel();
                                }
                            }
                            if ibkr_cfg.global_cancel_on_kill_switch {
                                let _ = sock.req_global_cancel().await;
                            }

                            let snap = ledger.snapshot(ts);
                            let open_pos: Vec<(String, f64)> = ledger
                                .positions_view()
                                .iter()
                                .map(|(k, p)| (k.clone(), p.quantity))
                                .collect();
                            for (psym, qty) in open_pos {
                                if qty.abs() <= 1e-12 {
                                    continue;
                                }
                                let px = last_prices.get(&psym).copied().unwrap_or(fallback_price);
                                let mut flatten = OrderRequest::simple(
                                    psym,
                                    if qty > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                    OrderType::Market,
                                    qty.abs(),
                                );
                                flatten.time_in_force = TimeInForce::Day;
                                flatten.tag = "kill-switch-flatten".into();
                                route_order_via_ibkr(
                                    &session_id,
                                    flatten,
                                    px,
                                    true,
                                    &ibkr_cfg,
                                    &exec_cfg,
                                    &ledger.shadow_portfolio.symbols,
                                    &mut sock,
                                    &risk,
                                    &snap,
                                    &mut oms,
                                    &mut logs,
                                    alerts.as_ref(),
                                )
                                .await;
                            }

                            logs.push(LogEntry {
                                ts_ns: ts,
                                level: "ERROR".into(),
                                message: format!(
                                    "EMERGENCY IBKR KILL SWITCH ACTIVATED — cancelled {} own order(s){} and transmitted market flatten orders!",
                                    open_own.len(),
                                    if ibkr_cfg.global_cancel_on_kill_switch {
                                        " + IBKR GlobalCancel"
                                    } else {
                                        ""
                                    }
                                ),
                            });
                        } else {
                            logs.push(LogEntry {
                                ts_ns: ts,
                                level: "WARN".into(),
                                message: "IBKR Kill Switch reset by operator — new order routing re-enabled.".into(),
                            });
                        }
                    }
                    SessionCommand::ManualOrder(mreq) => {
                        let ts = now_ns();
                        let snap = ledger.snapshot(ts);
                        let ms = mreq.symbol.trim().to_uppercase();
                        let ref_px = last_prices.get(&ms).copied().unwrap_or(fallback_price);
                        let mut req = OrderRequest::simple(ms, mreq.side, mreq.order_type, mreq.quantity);
                        req.limit_price = mreq.limit_price;
                        req.stop_price = mreq.stop_price;
                        req.trailing_pct = mreq.trailing_pct;
                        req.take_profit = mreq.take_profit;
                        req.stop_loss = mreq.stop_loss;
                        req.tag = "manual-ibkr".into();
                        route_order_via_ibkr(
                            &session_id,
                            req,
                            ref_px,
                            false,
                            &ibkr_cfg,
                            &exec_cfg,
                            &ledger.shadow_portfolio.symbols,
                            &mut sock,
                            &risk,
                            &snap,
                            &mut oms,
                            &mut logs,
                            alerts.as_ref(),
                        )
                        .await;
                    }
                }
            }
            evt_res = sock.recv_event() => {
                let evt = match evt_res {
                    Ok(e) => e,
                    Err(err) => {
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "ERROR".into(),
                            message: format!("IBKR TWS/Gateway socket disconnected: {err}"),
                        });
                        {
                            let mut g = shared_snap.write();
                            g.broker_connected = false;
                            g.logs = logs.clone();
                            let _ = ws_tx.send(PaperWsEvent::Snapshot { snapshot: g.clone() });
                        }
                        if !ibkr_cfg.auto_reconnect {
                            break;
                        }

                        // Exponential-backoff reconnect state machine with command responsiveness.
                        let disconnect_started = Instant::now();
                        let max_window = if ibkr_cfg.reconnect_max_window_secs > 0 {
                            Some(Duration::from_secs(ibkr_cfg.reconnect_max_window_secs))
                        } else {
                            None
                        };
                        let mut backoff_ms = ibkr_cfg.reconnect_initial_backoff_ms.max(25);
                        let max_backoff_ms = ibkr_cfg.reconnect_max_backoff_ms.max(backoff_ms);
                        let mut attempt = 0u32;
                        let mut reconnected = false;
                        let mut stopped_during_backoff = false;

                        loop {
                            if let Some(win) = max_window {
                                if disconnect_started.elapsed() >= win {
                                    logs.push(LogEntry {
                                        ts_ns: now_ns(),
                                        level: "ERROR".into(),
                                        message: format!(
                                            "IBKR auto-reconnect exhausted max retry window ({}s) after {} attempt(s); stopping session.",
                                            ibkr_cfg.reconnect_max_window_secs, attempt
                                        ),
                                    });
                                    break;
                                }
                            }

                            let wait_dur = Duration::from_millis(backoff_ms);
                            tokio::select! {
                                _ = tokio::time::sleep(wait_dur) => {}
                                Some(cmd) = cmd_rx.recv() => {
                                    match cmd {
                                        SessionCommand::Stop => {
                                            let _ = stop_tx.send(true);
                                            stopped_during_backoff = true;
                                            break;
                                        }
                                        SessionCommand::UpdateRisk(new_risk) => {
                                            risk.config = new_risk;
                                        }
                                        SessionCommand::SetKillSwitch(active) => {
                                            risk.config.kill_switch_active = active;
                                        }
                                        _ => {
                                            logs.push(LogEntry {
                                                ts_ns: now_ns(),
                                                level: "WARN".into(),
                                                message: "Ignored broker order command while IBKR socket is reconnecting.".into(),
                                            });
                                        }
                                    }
                                    continue;
                                }
                            }

                            attempt += 1;
                            match IbkrSocket::connect_and_handshake(&ibkr_cfg, Duration::from_secs(5)).await {
                                Ok(mut new_sock) => {
                                    if !new_sock.verified_account.eq_ignore_ascii_case(&verified_account) {
                                        logs.push(LogEntry {
                                            ts_ns: now_ns(),
                                            level: "ERROR".into(),
                                            message: format!(
                                                "IBKR reconnect safety lock: account changed from '{}' to '{}'; refusing to resume.",
                                                verified_account, new_sock.verified_account
                                            ),
                                        });
                                        break;
                                    }
                                    if let Some(&max_seen) = oms.orders_by_ib_id.keys().max() {
                                        if new_sock.next_valid_id <= max_seen {
                                            new_sock.next_valid_id = max_seen + 1;
                                        }
                                    }
                                    reconnect_count += 1;
                                    match subscribe_ibkr_session_streams(
                                        &mut new_sock,
                                        &ibkr_cfg,
                                        &symbols_to_stream,
                                        &verified_account,
                                        resolution,
                                        false, // already warmed up; avoid duplicating historical bars
                                        warmup_spec,
                                        9001 + reconnect_count,
                                        &mut req_id_to_sym,
                                        &mut tbt_id_to_sym,
                                        &mut hist_id_to_sym,
                                        &mut quotes_by_sym,
                                        &mut logs,
                                    ).await {
                                        Ok(()) => {
                                            sock = new_sock;
                                            reconnected = true;
                                            logs.push(LogEntry {
                                                ts_ns: now_ns(),
                                                level: "INFO".into(),
                                                message: format!(
                                                    "IBKR TWS/Gateway reconnected after {} attempt(s) [nextOrderId={}]; re-subscribed market data and requested openOrders/positions/executions reconciliation.",
                                                    attempt, sock.next_valid_id
                                                ),
                                            });
                                            {
                                                let mut g = shared_snap.write();
                                                g.broker_connected = true;
                                                g.logs = logs.clone();
                                                let _ = ws_tx.send(PaperWsEvent::Snapshot { snapshot: g.clone() });
                                            }
                                            break;
                                        }
                                        Err(sub_err) => {
                                            logs.push(LogEntry {
                                                ts_ns: now_ns(),
                                                level: "WARN".into(),
                                                message: format!(
                                                    "IBKR reconnect attempt #{attempt} re-subscription failed ({sub_err}); backing off {backoff_ms}ms."
                                                ),
                                            });
                                        }
                                    }
                                }
                                Err(re_err) => {
                                    logs.push(LogEntry {
                                        ts_ns: now_ns(),
                                        level: "WARN".into(),
                                        message: format!(
                                            "IBKR reconnect attempt #{attempt} failed ({re_err}); next retry in {}ms.",
                                            (backoff_ms.saturating_mul(2)).min(max_backoff_ms)
                                        ),
                                    });
                                }
                            }
                            backoff_ms = backoff_ms.saturating_mul(2).min(max_backoff_ms);
                        }

                        if stopped_during_backoff || !reconnected {
                            break;
                        }
                        continue;
                    }
                };

                match evt {
                    IbkrInboundEvent::HistoricalBars { req_id, bars: raw_bars } => {
                        if let Some(hsym) = hist_id_to_sym.get(&req_id).cloned() {
                            force_broadcast = true;
                            let mut count = 0usize;
                            let snap = ledger.snapshot(now_ns());
                            for (date_str, open, high, low, close, volume) in raw_bars {
                                if let Some(bts) = parse_ibkr_bar_timestamp_ns(&date_str) {
                                    let b = quantlab_core::Bar {
                                        symbol: hsym.clone(),
                                        ts_ns: bts,
                                        open,
                                        high,
                                        low,
                                        close,
                                        volume: volume.max(0.0),
                                    };
                                    last_prices.insert(hsym.clone(), close);
                                    primitives.push_event(&MarketEvent::Bar(b.clone()));
                                    indicators.update_bar(&b);
                                    for c_evt in consolidators.on_event(&MarketEvent::Bar(b)) {
                                        let view = RuntimeContextView {
                                            ts_ns: bts,
                                            is_warming_up: true,
                                            portfolio: &snap,
                                            indicators: &indicators,
                                            microstructure: &microstructure,
                                            last_prices: &last_prices,
                                            object_store: &object_store,
                                            history: Some(&primitives.shared_history),
                                        };
                                        let _ = runtime.on_consolidated_bar(
                                            c_evt.period_secs,
                                            &c_evt.bar,
                                            &view,
                                        );
                                    }
                                    count += 1;
                                }
                            }
                            let bar_sz = warmup_spec.map(|(_, b)| b).unwrap_or("bar");
                            logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "INFO".into(),
                                message: format!(
                                    "IBKR historical warm-up completed for {}: fed {} {} bars into indicators (resolution={:?}).",
                                    hsym, count, bar_sz, resolution
                                ),
                            });
                        }
                    }
                    IbkrInboundEvent::TickPrice { req_id, tick_type, price, size } if req_id_to_sym.contains_key(&req_id) && price > 0.0 => {
                        let t0 = Instant::now();
                        let tick_sym = req_id_to_sym[&req_id].clone();
                        let q = quotes_by_sym.entry(tick_sym.clone()).or_default();
                        match tick_type {
                            1 | 66 => {
                                q.bid = price;
                                if size > 0.0 { q.bid_size = size; }
                            }
                            2 | 67 => {
                                q.ask = price;
                                if size > 0.0 { q.ask_size = size; }
                            }
                            4 | 68 | 9 | 75 => {
                                q.last = price;
                                if size > 0.0 { q.last_size = size; }
                            }
                            _ => {}
                        }

                        let mid_or_last = if q.last > 0.0 {
                            q.last
                        } else if q.bid > 0.0 && q.ask > 0.0 {
                            (q.bid + q.ask) * 0.5
                        } else {
                            q.bid.max(q.ask)
                        };

                        if mid_or_last > 0.0 {
                            ticks_processed += 1;
                            let bid = if q.bid > 0.0 { q.bid } else { mid_or_last * 0.9999 };
                            let ask = if q.ask > 0.0 { q.ask } else { mid_or_last * 1.0001 };
                            let tick = Tick {
                                symbol: tick_sym.clone(),
                                ts_ns: now_ns(),
                                price: mid_or_last,
                                size: q.last_size.max(1.0),
                                bid,
                                ask,
                                bid_size: q.bid_size.max(1.0),
                                ask_size: q.ask_size.max(1.0),
                            };
                            let ts_ns = tick.ts_ns;
                            last_prices.insert(tick_sym.clone(), tick.price);
                            push_archived_tick(&archived_ticks, &tick);
                            primitives.push_event(&MarketEvent::Tick(tick.clone()));
                            microstructure.update_tick(&tick);
                            ledger.mark_to_market(&last_prices);
                            let snap = ledger.snapshot(ts_ns);
                            risk.update_equity_at(ledger.authoritative_equity(ts_ns), ts_ns);
                            if !risk.daily_loss_triggered {
                                if let Some(reason) = risk.check_daily_loss_breach(ledger.authoritative_equity(ts_ns)) {
                                    logs.push(LogEntry { ts_ns, level: "RISK".into(), message: reason.clone() });
                                    if let Some(disp) = &alerts {
                                        disp.emit(AlertEvent::new(
                                            format!("daily_loss:{session_id}"),
                                            "daily_loss_limit",
                                            AlertSeverity::Critical,
                                            "Daily Loss Limit Breached",
                                            reason,
                                            Some(session_id.clone()),
                                        ));
                                    }
                                    if risk.config.auto_flatten_on_daily_loss {
                                        risk.config.kill_switch_active = true;
                                        let open_own: Vec<i64> = oms
                                            .orders_by_ib_id
                                            .iter()
                                            .filter(|(id, o)| oms.own_ib_ids.contains(id) && o.status.is_open())
                                            .map(|(id, _)| *id)
                                            .collect();
                                        for ib_id in open_own {
                                            if sock.cancel_order(ib_id).await.is_ok() {
                                                risk.record_cancel();
                                            }
                                        }
                                        if ibkr_cfg.global_cancel_on_kill_switch {
                                            let _ = sock.req_global_cancel().await;
                                        }
                                        let open_pos: Vec<(String, f64)> = ledger
                                            .positions_view()
                                            .iter()
                                            .filter(|(_, p)| p.quantity.abs() > 1e-12)
                                            .map(|(k, p)| (k.clone(), p.quantity))
                                            .collect();
                                        for (psym, qty) in open_pos {
                                            let px = last_prices.get(&psym).copied().unwrap_or(fallback_price);
                                            let mut flatten = OrderRequest::simple(
                                                psym,
                                                if qty > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                                OrderType::Market,
                                                qty.abs(),
                                            );
                                            flatten.time_in_force = TimeInForce::Day;
                                            flatten.tag = "daily-loss-flatten".into();
                                            route_order_via_ibkr(
                                                &session_id,
                                                flatten,
                                                px,
                                                true,
                                                &ibkr_cfg,
                                                &exec_cfg,
                                                &ledger.shadow_portfolio.symbols,
                                                &mut sock,
                                                &risk,
                                                &snap,
                                                &mut oms,
                                                &mut logs,
                                                alerts.as_ref(),
                                            )
                                            .await;
                                        }
                                    }
                                }
                            }

                            let mut all_actions = primitives
                                .maybe_run_universe_selection(
                                    ts_ns,
                                    false,
                                    &snap,
                                    &mut indicators,
                                    &microstructure,
                                    &mut consolidators,
                                    &last_prices,
                                    &object_store,
                                    runtime.as_mut(),
                                    Some(&mut logs),
                                )
                                .unwrap_or_default();
                            primitives.evaluate_onnx_bindings(
                                &tick.symbol,
                                tick.price,
                                &microstructure,
                                &mut indicators,
                            );

                            all_actions.extend(evaluate_strategy_on_tick(
                                runtime.as_mut(),
                                resolution,
                                &tick,
                                &snap,
                                &mut indicators,
                                &microstructure,
                                &mut consolidators,
                                &mut primary_consolidators,
                                &schedules,
                                &mut primitives,
                                &mut primary_event_count,
                                &last_prices,
                                &object_store,
                                &mut logs,
                            ));

                            dispatch_ibkr_strategy_actions(
                                &session_id,
                                all_actions,
                                ts_ns,
                                tick.price,
                                &ibkr_cfg,
                                &exec_cfg,
                                &last_prices,
                                &ledger,
                                &snap,
                                &mut sock,
                                &risk,
                                &mut oms,
                                &mut indicators,
                                &mut consolidators,
                                &mut primary_consolidators,
                                &mut primitives,
                                &mut schedules,
                                &mut object_store,
                                persist_store.as_ref(),
                                &mut logs,
                                alerts.as_ref(),
                            )
                            .await;

                            if tick_sym == primary_symbol || latest_tick.is_none() {
                                latest_tick = Some(tick);
                            }
                            tracker.record_ns(t0.elapsed().as_nanos() as u64);
                        }
                    }
                    IbkrInboundEvent::TickSize { req_id, tick_type, size } if req_id_to_sym.contains_key(&req_id) && size > 0.0 => {
                        if let Some(q) = quotes_by_sym.get_mut(&req_id_to_sym[&req_id]) {
                            match tick_type {
                                0 | 69 => q.bid_size = size,
                                3 | 70 => q.ask_size = size,
                                5 | 71 => q.last_size = size,
                                _ => {}
                            }
                        }
                    }
                    IbkrInboundEvent::TickByTickBidAsk {
                        req_id,
                        bid_price,
                        ask_price,
                        bid_size,
                        ask_size,
                        ..
                    } if tbt_id_to_sym.contains_key(&req_id) && bid_price > 0.0 && ask_price > 0.0 => {
                        let t0 = Instant::now();
                        let tick_sym = tbt_id_to_sym[&req_id].clone();
                        let q = quotes_by_sym.entry(tick_sym.clone()).or_default();
                        q.bid = bid_price;
                        q.ask = ask_price;
                        if bid_size > 0.0 { q.bid_size = bid_size; }
                        if ask_size > 0.0 { q.ask_size = ask_size; }
                        let mid = (bid_price + ask_price) * 0.5;
                        ticks_processed += 1;
                        let tick = Tick {
                            symbol: tick_sym.clone(),
                            ts_ns: now_ns(),
                            price: if q.last > 0.0 { q.last } else { mid },
                            size: q.last_size.max(1.0),
                            bid: bid_price,
                            ask: ask_price,
                            bid_size: q.bid_size.max(1.0),
                            ask_size: q.ask_size.max(1.0),
                        };
                        last_prices.insert(tick_sym.clone(), tick.price);
                        push_archived_tick(&archived_ticks, &tick);
                        primitives.push_event(&MarketEvent::Tick(tick.clone()));
                        microstructure.update_tick(&tick);
                        ledger.mark_to_market(&last_prices);
                        let snap = ledger.snapshot(tick.ts_ns);
                        risk.update_equity_at(ledger.authoritative_equity(tick.ts_ns), tick.ts_ns);
                        if !risk.daily_loss_triggered {
                            if let Some(reason) = risk.check_daily_loss_breach(ledger.authoritative_equity(tick.ts_ns)) {
                                logs.push(LogEntry { ts_ns: tick.ts_ns, level: "RISK".into(), message: reason.clone() });
                                if let Some(disp) = &alerts {
                                    disp.emit(AlertEvent::new(
                                        format!("daily_loss:{session_id}"),
                                        "daily_loss_limit",
                                        AlertSeverity::Critical,
                                        "Daily Loss Limit Breached",
                                        reason,
                                        Some(session_id.clone()),
                                    ));
                                }
                                if risk.config.auto_flatten_on_daily_loss {
                                    risk.config.kill_switch_active = true;
                                    let open_own: Vec<i64> = oms
                                        .orders_by_ib_id
                                        .iter()
                                        .filter(|(id, o)| oms.own_ib_ids.contains(id) && o.status.is_open())
                                        .map(|(id, _)| *id)
                                        .collect();
                                    for ib_id in open_own {
                                        if sock.cancel_order(ib_id).await.is_ok() {
                                            risk.record_cancel();
                                        }
                                    }
                                    if ibkr_cfg.global_cancel_on_kill_switch {
                                        let _ = sock.req_global_cancel().await;
                                    }
                                    let open_pos: Vec<(String, f64)> = ledger
                                        .positions_view()
                                        .iter()
                                        .filter(|(_, p)| p.quantity.abs() > 1e-12)
                                        .map(|(k, p)| (k.clone(), p.quantity))
                                        .collect();
                                    for (psym, qty) in open_pos {
                                        let px = last_prices.get(&psym).copied().unwrap_or(fallback_price);
                                        let mut flatten = OrderRequest::simple(
                                            psym,
                                            if qty > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                            OrderType::Market,
                                            qty.abs(),
                                        );
                                        flatten.time_in_force = TimeInForce::Day;
                                        flatten.tag = "daily-loss-flatten".into();
                                        route_order_via_ibkr(
                                            &session_id,
                                            flatten,
                                            px,
                                            true,
                                            &ibkr_cfg,
                                            &exec_cfg,
                                            &ledger.shadow_portfolio.symbols,
                                            &mut sock,
                                            &risk,
                                            &snap,
                                            &mut oms,
                                            &mut logs,
                                            alerts.as_ref(),
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                        let mut all_actions = primitives
                            .maybe_run_universe_selection(
                                tick.ts_ns,
                                false,
                                &snap,
                                &mut indicators,
                                &microstructure,
                                &mut consolidators,
                                &last_prices,
                                &object_store,
                                runtime.as_mut(),
                                Some(&mut logs),
                            )
                            .unwrap_or_default();
                        primitives.evaluate_onnx_bindings(
                            &tick.symbol,
                            tick.price,
                            &microstructure,
                            &mut indicators,
                        );
                        all_actions.extend(evaluate_strategy_on_tick(
                            runtime.as_mut(),
                            resolution,
                            &tick,
                            &snap,
                            &mut indicators,
                            &microstructure,
                            &mut consolidators,
                            &mut primary_consolidators,
                            &schedules,
                            &mut primitives,
                            &mut primary_event_count,
                            &last_prices,
                            &object_store,
                            &mut logs,
                        ));
                        dispatch_ibkr_strategy_actions(
                            &session_id,
                            all_actions,
                            tick.ts_ns,
                            tick.price,
                            &ibkr_cfg,
                            &exec_cfg,
                            &last_prices,
                            &ledger,
                            &snap,
                            &mut sock,
                            &risk,
                            &mut oms,
                            &mut indicators,
                            &mut consolidators,
                            &mut primary_consolidators,
                            &mut primitives,
                            &mut schedules,
                            &mut object_store,
                            persist_store.as_ref(),
                            &mut logs,
                            alerts.as_ref(),
                        )
                        .await;
                        if tick_sym == primary_symbol || latest_tick.is_none() {
                            latest_tick = Some(tick);
                        }
                        tracker.record_ns(t0.elapsed().as_nanos() as u64);
                    }
                    IbkrInboundEvent::OpenOrder(summary) => {
                        force_broadcast = true;
                        let ts_ns = now_ns();
                        let mapped_status = map_ibkr_status_to_quantlab(&summary.status);
                        if summary.order_ref.starts_with(&format!("ql:{}:", oms.session_short)) {
                            oms.own_ib_ids.insert(summary.order_id);
                        }
                        if !summary.order_ref.is_empty() {
                            oms.ql_id_to_ib_id
                                .insert(summary.order_ref.clone(), summary.order_id);
                        }
                        oms.orders_by_ib_id
                            .entry(summary.order_id)
                            .and_modify(|existing| {
                                if !matches!(existing.status, OrderStatus::Filled | OrderStatus::Cancelled) {
                                    existing.status = mapped_status;
                                }
                                existing.updated_ts_ns = ts_ns;
                            })
                            .or_insert_with(|| {
                                let ord_id_str = format!("ib-{}", summary.order_id);
                                oms.ql_id_to_ib_id
                                    .insert(ord_id_str.clone(), summary.order_id);
                                Order {
                                    id: ord_id_str,
                                    client_order_id: if summary.order_ref.is_empty() {
                                        format!("tws-perm-{}", summary.perm_id)
                                    } else {
                                        summary.order_ref.clone()
                                    },
                                    symbol: summary.symbol.to_uppercase(),
                                    side: if summary.action == "SELL" {
                                        OrderSide::Sell
                                    } else {
                                        OrderSide::Buy
                                    },
                                    order_type: match summary.order_type.as_str() {
                                        "LMT" => OrderType::Limit,
                                        "STP" => OrderType::Stop,
                                        "STP LMT" => OrderType::StopLimit,
                                        "TRAIL" => OrderType::TrailingStop,
                                        _ => OrderType::Market,
                                    },
                                    quantity: summary.quantity,
                                    filled_qty: 0.0,
                                    avg_fill_price: 0.0,
                                    limit_price: summary.limit_price,
                                    stop_price: summary.aux_price,
                                    trailing_amount: None,
                                    trailing_pct: None,
                                    take_profit: None,
                                    stop_loss: None,
                                    oco_group: None,
                                    time_in_force: TimeInForce::Gtc,
                                    post_only: false,
                                    queue_ahead_qty: 0.0,
                                    effective_ts_ns: ts_ns,
                                    pending_cancel_ts_ns: None,
            parent_algo_id: None,
            extended_hours: false,
                                    status: mapped_status,
                                    fee: 0.0,
                                    slippage: 0.0,
                                    created_ts_ns: ts_ns,
                                    updated_ts_ns: ts_ns,
                                    reject_reason: None,
                                    tag: if summary.order_ref.is_empty() {
                                        "external-tws".into()
                                    } else {
                                        summary.order_ref
                                    },
                                }
                            });
                    }
                    IbkrInboundEvent::OrderStatus {
                        order_id,
                        status,
                        filled,
                        avg_fill_price,
                        ..
                    } => {
                        force_broadcast = true;
                        let ts_ns = now_ns();
                        let mapped = map_ibkr_status_to_quantlab(&status);
                        let mut followup_actions: Vec<StrategyAction> = Vec::new();
                        if let Some(ord) = oms.orders_by_ib_id.get_mut(&order_id) {
                            let prev = ord.status;
                            ord.status = if mapped == OrderStatus::Accepted
                                && filled > 0.0
                                && filled + 1e-9 < ord.quantity
                            {
                                OrderStatus::PartiallyFilled
                            } else {
                                mapped
                            };
                            ord.filled_qty = filled;
                            if avg_fill_price > 0.0 {
                                ord.avg_fill_price = avg_fill_price;
                            }
                            ord.updated_ts_ns = ts_ns;
                            if prev != ord.status {
                                logs.push(LogEntry {
                                    ts_ns,
                                    level: "INFO".into(),
                                    message: format!(
                                        "IBKR order ib-{} ({} {:?} {}) -> {} (filled={}/{}, avgPx={:.4})",
                                        order_id,
                                        ord.symbol,
                                        ord.side,
                                        ord.quantity,
                                        status,
                                        ord.filled_qty,
                                        ord.quantity,
                                        ord.avg_fill_price
                                    ),
                                });
                            }
                            let should_notify = matches!(
                                ord.status,
                                OrderStatus::Filled
                                    | OrderStatus::PartiallyFilled
                                    | OrderStatus::Cancelled
                                    | OrderStatus::RiskRejected
                            ) && prev != ord.status;
                            let ord_clone = ord.clone();
                            if should_notify {
                                let snap = ledger.snapshot(ts_ns);
                                followup_actions = dispatch_live_order_event(
                                    runtime.as_mut(),
                                    &ord_clone,
                                    ts_ns,
                                    &snap,
                                    &indicators,
                                    &microstructure,
                                    &last_prices,
                                    &mut object_store,
                                    persist_store.as_ref(),
                                    &primitives.shared_history,
                                    &mut logs,
                                );
                            }
                        }
                        if !followup_actions.is_empty() {
                            let snap = ledger.snapshot(ts_ns);
                            dispatch_ibkr_strategy_actions(
                                &session_id,
                                followup_actions,
                                ts_ns,
                                fallback_price,
                                &ibkr_cfg,
                                &exec_cfg,
                                &last_prices,
                                &ledger,
                                &snap,
                                &mut sock,
                                &risk,
                                &mut oms,
                                &mut indicators,
                                &mut consolidators,
                                &mut primary_consolidators,
                                &mut primitives,
                                &mut schedules,
                                &mut object_store,
                                persist_store.as_ref(),
                                &mut logs,
                                alerts.as_ref(),
                            )
                            .await;
                        }
                    }
                    IbkrInboundEvent::ExecutionData {
                        order_id,
                        symbol: esym,
                        exec_id,
                        side,
                        shares,
                        price,
                        cum_qty,
                        avg_price,
                        order_ref,
                        ..
                    } => {
                        force_broadcast = true;
                        if !oms.exec_id_to_idx.contains_key(&exec_id) && shares > 0.0 {
                            let ts_ns = now_ns();
                            let oside = if side.eq_ignore_ascii_case("SLD") {
                                OrderSide::Sell
                            } else {
                                OrderSide::Buy
                            };
                            let mut fill = Fill {
                                fill_id: exec_id.clone(),
                                order_id: format!("ib-{order_id}"),
                                symbol: esym.to_uppercase(),
                                side: oside,
                                quantity: shares,
                                price,
                                fee: 0.0,
                                slippage: 0.0,
                                ts_ns,
                                realized_pnl: 0.0,
                                is_maker: false,
                            };
                            let arrival_px = last_prices.get(&fill.symbol).copied().unwrap_or(price);
                            risk.record_fill();
                            check_fill_slippage_guard(
                                &risk,
                                &fill,
                                arrival_px,
                                &session_id,
                                &mut logs,
                                alerts.as_ref(),
                            );
                            ledger.apply_execution(&mut fill);
                            last_prices.insert(fill.symbol.clone(), price);
                            let idx = oms.fills.len();
                            oms.fills.push(fill.clone());
                            oms.exec_id_to_idx.insert(exec_id.clone(), idx);

                            // Idempotently reconcile the order state on missed-fill recovery too.
                            let resolved_id = if oms.orders_by_ib_id.contains_key(&order_id) {
                                Some(order_id)
                            } else if !order_ref.is_empty() {
                                oms.ql_id_to_ib_id.get(&order_ref).copied()
                            } else {
                                None
                            };
                            if let Some(oid) = resolved_id {
                                if let Some(ord) = oms.orders_by_ib_id.get_mut(&oid) {
                                    let new_filled = if cum_qty > 0.0 {
                                        cum_qty.max(ord.filled_qty)
                                    } else {
                                        ord.filled_qty + shares
                                    };
                                    ord.filled_qty = new_filled;
                                    ord.avg_fill_price = if avg_price > 0.0 { avg_price } else { price };
                                    if ord.filled_qty + 1e-9 >= ord.quantity {
                                        ord.status = OrderStatus::Filled;
                                    } else if ord.filled_qty > 0.0 && ord.status.is_open() {
                                        ord.status = OrderStatus::PartiallyFilled;
                                    }
                                    ord.updated_ts_ns = ts_ns;
                                }
                            }

                            logs.push(LogEntry {
                                ts_ns,
                                level: "INFO".into(),
                                message: format!(
                                    "IBKR execution {}: {:?} {} {} @ {:.4} (ib-{})",
                                    exec_id, oside, shares, fill.symbol, price, order_id
                                ),
                            });
                        }
                    }
                    IbkrInboundEvent::CommissionReport {
                        exec_id,
                        commission,
                        realized_pnl,
                        ..
                    } => {
                        force_broadcast = true;
                        if let Some(&idx) = oms.exec_id_to_idx.get(&exec_id) {
                            if let Some(fill) = oms.fills.get_mut(idx) {
                                let delta_fee = (commission - fill.fee).max(0.0);
                                fill.fee = commission;
                                if realized_pnl.abs() > 1e-12 {
                                    fill.realized_pnl = realized_pnl;
                                }
                                ledger.apply_commission(delta_fee);
                                if let Some(ib_id) = fill
                                    .order_id
                                    .strip_prefix("ib-")
                                    .and_then(|s| s.parse::<i64>().ok())
                                {
                                    if let Some(ord) = oms.orders_by_ib_id.get_mut(&ib_id) {
                                        ord.fee += delta_fee;
                                    }
                                }
                            }
                        }
                    }
                    IbkrInboundEvent::AccountValue {
                        key,
                        value,
                        currency,
                        account,
                    } => {
                        if (account.is_empty() || account.eq_ignore_ascii_case(&verified_account))
                            && (currency.is_empty()
                                || currency == "BASE"
                                || currency.eq_ignore_ascii_case(&ibkr_cfg.currency))
                        {
                            if matches!(key.as_str(), "TotalCashValue" | "CashBalance") {
                                if let Ok(cash_val) = value.parse::<f64>() {
                                    ledger.on_broker_cash(cash_val);
                                    force_broadcast = true;
                                }
                            } else if key == "NetLiquidation" {
                                if let Ok(nlv) = value.parse::<f64>() {
                                    ledger.on_broker_nav(nlv, &mut risk);
                                    force_broadcast = true;
                                }
                            }
                        }
                    }
                    IbkrInboundEvent::PortfolioValue {
                        symbol: psym,
                        position,
                        market_price,
                        avg_cost,
                        unrealized_pnl,
                        realized_pnl,
                        account,
                        ..
                    } => {
                        if account.is_empty() || account.eq_ignore_ascii_case(&verified_account) {
                            force_broadcast = true;
                            let ts_ns = now_ns();
                            let up_sym = psym.to_uppercase();
                            let pos_opt = if position.abs() <= 1e-12 {
                                None
                            } else {
                                if market_price > 0.0 {
                                    last_prices.insert(up_sym.clone(), market_price);
                                }
                                Some(make_ibkr_position(
                                    &up_sym,
                                    position,
                                    avg_cost,
                                    market_price,
                                    Some(unrealized_pnl),
                                    realized_pnl,
                                ))
                            };
                            ledger.on_broker_position(&up_sym, pos_opt, ts_ns, &mut logs);
                        }
                    }
                    IbkrInboundEvent::Position(p) => {
                        if p.account.is_empty() || p.account.eq_ignore_ascii_case(&verified_account) {
                            force_broadcast = true;
                            let ts_ns = now_ns();
                            let up_sym = p.symbol.to_uppercase();
                            let pos_opt = if p.quantity.abs() <= 1e-12 {
                                None
                            } else {
                                let mpx = last_prices.get(&up_sym).copied().unwrap_or(p.avg_cost);
                                Some(make_ibkr_position(
                                    &up_sym, p.quantity, p.avg_cost, mpx, None, 0.0,
                                ))
                            };
                            ledger.on_broker_position(&up_sym, pos_opt, ts_ns, &mut logs);
                        }
                    }
                    IbkrInboundEvent::Error { req_id, code, message } => {
                        force_broadcast = true;
                        let ts_ns = now_ns();
                        if code == 202 && req_id > 0 {
                            if let Some(ord) = oms.orders_by_ib_id.get_mut(&req_id) {
                                ord.status = OrderStatus::Cancelled;
                                ord.updated_ts_ns = ts_ns;
                            }
                            logs.push(LogEntry {
                                ts_ns,
                                level: "INFO".into(),
                                message: format!("IBKR order ib-{req_id} cancelled: {message}"),
                            });
                        } else if is_informational_ibkr_code(code) {
                            logs.push(LogEntry {
                                ts_ns,
                                level: "INFO".into(),
                                message: format!("IBKR [{code}]: {message}"),
                            });
                        } else {
                            if req_id > 0 {
                                if let Some(ord) = oms.orders_by_ib_id.get_mut(&req_id) {
                                    ord.status = OrderStatus::RiskRejected;
                                    ord.reject_reason = Some(format!("[IBKR {code}] {message}"));
                                    ord.updated_ts_ns = ts_ns;
                                }
                            }
                            logs.push(LogEntry {
                                ts_ns,
                                level: "WARN".into(),
                                message: format!("IBKR message [reqId={req_id}, code={code}]: {message}"),
                            });
                        }
                    }
                    _ => {}
                }
            }
        }

        trim_logs(&mut logs);

        let ts_ns = now_ns();
        ledger.mark_to_market(&last_prices);
        let ob = latest_tick.as_ref().map(synthesize_l2_book);
        let snapshot_now = {
            let mut g = shared_snap.write();
            g.running = true;
            g.broker_connected = true;
            g.kill_switch_active = risk.config.kill_switch_active;
            g.risk_config = risk.config.clone();
            g.portfolio = ledger.snapshot(ts_ns);
            g.last_tick = latest_tick.clone();
            g.orderbook = ob;
            g.microstructure = microstructure.get(&primary_symbol).cloned();
            g.open_orders = oms.open_orders_vec();
            g.recent_orders = oms.recent_orders_vec();
            g.recent_fills = oms.fills.iter().rev().take(50).cloned().collect();
            g.logs = logs.clone();
            g.latency = tracker.report();
            g.ticks_processed = ticks_processed;
            g.clone()
        };

        if force_broadcast || last_broadcast.elapsed() >= Duration::from_millis(100) {
            let _ = ws_tx.send(PaperWsEvent::Snapshot {
                snapshot: snapshot_now,
            });
            last_broadcast = Instant::now();
        }
    }

    for &rid in req_id_to_sym.keys() {
        let _ = sock.cancel_mkt_data(rid).await;
    }
    for &tbt_rid in tbt_id_to_sym.keys() {
        let _ = sock.cancel_tick_by_tick_data(tbt_rid).await;
    }
    let _ = sock.req_account_updates(false, &verified_account).await;
    let _ = sock.cancel_positions().await;
    let _ = runtime.shutdown();
    {
        let mut g = shared_snap.write();
        g.running = false;
        g.broker_connected = false;
        g.logs.push(LogEntry {
            ts_ns: now_ns(),
            level: "INFO".into(),
            message: format!("IBKR execution session {} stopped cleanly.", session_id),
        });
        let _ = ws_tx.send(PaperWsEvent::Snapshot {
            snapshot: g.clone(),
        });
    }
}

const MAX_LIVE_EVENT_CHAIN_DEPTH: usize = 4;

#[allow(clippy::too_many_arguments)]
fn dispatch_live_order_event(
    runtime: &mut dyn StrategyRuntime,
    ord: &Order,
    ts_ns: i64,
    snap: &PortfolioSnapshot,
    indicators: &IndicatorRegistry,
    microstructure: &MicrostructureRegistry,
    last_prices: &HashMap<String, f64>,
    object_store: &mut HashMap<String, String>,
    persist_store: Option<&ObjectStorePersistFn>,
    shared_history: &quantlab_runtime::SharedHistory,
    logs: &mut Vec<LogEntry>,
) -> Vec<StrategyAction> {
    let view = RuntimeContextView {
        ts_ns,
        is_warming_up: false,
        portfolio: snap,
        indicators,
        microstructure,
        last_prices,
        object_store,
        history: Some(shared_history),
    };
    let mut order_actions = Vec::new();
    match runtime.on_order_event(ord, &view) {
        Ok(acts) => {
            for a in acts {
                match a.kind {
                    StrategyActionKind::Log { level, message } => {
                        logs.push(LogEntry {
                            ts_ns,
                            level,
                            message,
                        });
                    }
                    StrategyActionKind::StoreSet { key, value } => {
                        if let Some(sink) = persist_store {
                            sink(&key, &value);
                        }
                        object_store.insert(key, value);
                    }
                    _ => order_actions.push(a),
                }
            }
        }
        Err(err) => {
            logs.push(LogEntry {
                ts_ns,
                level: "ERROR".into(),
                message: format!("on_order_event runtime error: {err}"),
            });
        }
    }
    order_actions
}

#[allow(clippy::too_many_arguments)]
fn evaluate_strategy_on_tick(
    runtime: &mut dyn StrategyRuntime,
    resolution: Resolution,
    tick: &Tick,
    snap: &PortfolioSnapshot,
    indicators: &mut IndicatorRegistry,
    microstructure: &MicrostructureRegistry,
    consolidators: &mut ConsolidatorRegistry,
    primary_consolidators: &mut HashMap<String, BarConsolidator>,
    schedules: &[(usize, String)],
    primitives: &mut SessionPrimitives,
    primary_event_count: &mut usize,
    last_prices: &HashMap<String, f64>,
    object_store: &HashMap<String, String>,
    logs: &mut Vec<LogEntry>,
) -> Vec<StrategyAction> {
    let ts_ns = tick.ts_ns;
    let hist_arc = primitives.shared_history.clone();
    let in_universe = primitives.is_in_universe(&tick.symbol);

    // 1. Only update indicators per tick when the strategy is explicitly bound to Tick resolution!
    //    For Second / Minute / Hour / Daily strategies, indicators are updated strictly on closed
    //    bars of that resolution to guarantee backtest-to-live parity.
    if resolution == Resolution::Tick && in_universe {
        indicators.update_price(&tick.symbol, tick.price, tick.size);
    }

    let mut all_actions = if in_universe {
        let view = RuntimeContextView {
            ts_ns,
            is_warming_up: false,
            portfolio: snap,
            indicators,
            microstructure,
            last_prices,
            object_store,
            history: Some(&hist_arc),
        };
        match runtime.on_tick(tick, &view) {
            Ok(acts) => acts,
            Err(e) => {
                logs.push(LogEntry {
                    ts_ns,
                    level: "ERROR".into(),
                    message: e.to_string(),
                });
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };

    // 2. Dispatch user-registered multi-timeframe consolidators.
    let tick_event = MarketEvent::Tick(tick.clone());
    if !consolidators.is_empty() {
        for c_evt in consolidators.on_event(&tick_event) {
            let view = RuntimeContextView {
                ts_ns,
                is_warming_up: false,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&hist_arc),
            };
            match runtime.on_consolidated_bar(c_evt.period_secs, &c_evt.bar, &view) {
                Ok(acts) => all_actions.extend(acts),
                Err(e) => logs.push(LogEntry {
                    ts_ns,
                    level: "ERROR".into(),
                    message: e.to_string(),
                }),
            }
        }
    }

    // 3. Resolution-bound bar consolidation + interval schedule dispatch.
    if let Some(period_secs) = resolution.bar_period_secs() {
        let sym = tick.symbol.to_uppercase();
        let cal = primitives.active_calendar;
        let cons = primary_consolidators
            .entry(sym.clone())
            .or_insert_with(|| BarConsolidator::with_calendar(&sym, period_secs, cal));
        if let Some(finished_bar) = cons.update_tick(tick) {
            if in_universe {
                indicators.update_bar(&finished_bar);
            }
            let view = RuntimeContextView {
                ts_ns: finished_bar.ts_ns,
                is_warming_up: false,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&hist_arc),
            };
            if in_universe {
                match runtime.on_bar(&finished_bar, &view) {
                    Ok(acts) => all_actions.extend(acts),
                    Err(e) => logs.push(LogEntry {
                        ts_ns,
                        level: "ERROR".into(),
                        message: e.to_string(),
                    }),
                }
            }

            *primary_event_count += 1;
            for (every_n, sched_name) in schedules {
                #[allow(clippy::manual_is_multiple_of)]
                if *every_n > 0 && (*primary_event_count) % *every_n == 0 {
                    match runtime.on_schedule(sched_name, &view) {
                        Ok(acts) => all_actions.extend(acts),
                        Err(e) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!("on_schedule('{sched_name}') error: {e}"),
                        }),
                    }
                }
            }
        }
    } else {
        // Tick-resolution strategies fire interval schedules on tick count.
        *primary_event_count += 1;
        if !schedules.is_empty() {
            let view = RuntimeContextView {
                ts_ns,
                is_warming_up: false,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&hist_arc),
            };
            for (every_n, sched_name) in schedules {
                #[allow(clippy::manual_is_multiple_of)]
                if *every_n > 0 && (*primary_event_count) % *every_n == 0 {
                    match runtime.on_schedule(sched_name, &view) {
                        Ok(acts) => all_actions.extend(acts),
                        Err(e) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!("on_schedule('{sched_name}') error: {e}"),
                        }),
                    }
                }
            }
        }
    }

    // 4. Fire timezone-aware ExchangeCalendar DateRule/TimeRule callbacks.
    if !primitives.schedule_rules.is_empty() {
        let view = RuntimeContextView {
            ts_ns,
            is_warming_up: false,
            portfolio: snap,
            indicators,
            microstructure,
            last_prices,
            object_store,
            history: Some(&hist_arc),
        };
        if let Ok(acts) = primitives.fire_due_schedule_rules(ts_ns, &view, runtime, Some(logs)) {
            all_actions.extend(acts);
        }
    }

    runtime.flush_dynamic_indicators(indicators);
    all_actions
}

fn trim_logs(logs: &mut Vec<LogEntry>) {
    if logs.len() > 250 {
        let drain_n = logs.len() - 250;
        logs.drain(0..drain_n);
    }
}

pub(crate) async fn run_sim_tick_feed(
    symbol: String,
    start_price: f64,
    interval_ms: u64,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut rng = ChaCha8Rng::seed_from_u64(now_ns() as u64);
    let mut mid = start_price.max(0.01);
    let mut latent_pressure = 0.0_f64;
    let mut prev_imb = 0.0_f64;
    let mut prev_micro_shock = 0.0_f64;
    let mut toxic_burst = 0usize;
    let mut toxic_dir = 1.0_f64;
    let mut base_bid_q = 9.0_f64;
    let mut base_ask_q = 9.0_f64;
    let mut seq_counter = 0_i64;
    let half_spread_frac = 0.000075; // ~1.50 bps full top-of-book spread
    let dt_scale = ((interval_ms.max(1) as f64) / 25.0).sqrt().clamp(0.35, 2.2);
    let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(1)));

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {
                if toxic_burst == 0 && rng.gen_bool(0.0015) {
                    toxic_burst = rng.gen_range(25..60);
                    toxic_dir = if rng.gen_bool(0.5) { 1.0 } else { -1.0 };
                }
                let in_toxic = toxic_burst > 0;
                if in_toxic {
                    toxic_burst -= 1;
                }

                let u1: f64 = rng.gen_range(1e-12..1.0);
                let u2: f64 = rng.gen_range(0.0..1.0);
                let z_flow = (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
                let u3: f64 = rng.gen_range(1e-12..1.0);
                let u4: f64 = rng.gen_range(0.0..1.0);
                let z_noise = (-2.0 * u3.ln()).sqrt() * (2.0 * std::f64::consts::PI * u4).cos();

                // Realistic HFT order-book resilience: queue pressure leads short-horizon drift,
                // while transient microstructure noise partially mean-reverts on the next tick.
                let alpha_impact = prev_imb * half_spread_frac * 0.30;
                let toxic_drift = if in_toxic { toxic_dir * half_spread_frac * 0.22 } else { 0.0 };
                let micro_shock = z_noise * half_spread_frac * 0.32 * dt_scale;
                let bounce = -0.24 * prev_micro_shock;
                prev_micro_shock = micro_shock;
                mid = (mid * (1.0 + alpha_impact + toxic_drift + micro_shock + bounce)).max(0.01);

                let burst_push = if in_toxic { toxic_dir * 0.36 } else { 0.0 };
                latent_pressure = (latent_pressure * 0.84 + z_flow * 0.28 + burst_push).clamp(-1.0, 1.0);

                let spread_mult = if in_toxic {
                    rng.gen_range(1.15..1.75)
                } else {
                    rng.gen_range(0.78..1.25)
                };
                let half_spread = mid * half_spread_frac * spread_mult;
                let bid = mid - half_spread;
                let ask = mid + half_spread;

                let bid_target = (10.0 * (1.0 + 0.70 * latent_pressure)).max(0.6);
                let ask_target = (10.0 * (1.0 - 0.70 * latent_pressure)).max(0.6);
                base_bid_q = (base_bid_q * 0.55 + bid_target * 0.45 * rng.gen_range(0.75..1.28)).max(0.3);
                base_ask_q = (base_ask_q * 0.55 + ask_target * 0.45 * rng.gen_range(0.75..1.28)).max(0.3);
                prev_imb = (base_bid_q - base_ask_q) / (base_bid_q + base_ask_q);

                let buy_hit = rng.gen_bool((0.5 + 0.36 * latent_pressure).clamp(0.07, 0.93));
                let size_base = if in_toxic { rng.gen_range(0.9..3.6) } else { rng.gen_range(0.12..2.4) };
                seq_counter += 1;
                let tick = Tick {
                    symbol: symbol.clone(),
                    ts_ns: now_ns(),
                    price: if buy_hit { ask } else { bid },
                    size: size_base * (1.0 + 0.4 * latent_pressure.abs()),
                    bid,
                    ask,
                    bid_size: base_bid_q,
                    ask_size: base_ask_q,
                };
                if tx
                    .send(LiveMarketPacket {
                        tick,
                        orderbook: None,
                        seq_id: Some(seq_counter),
                        book_update_id: None,
                        funding_rate_bps: None,
                        next_funding_ts_ns: None,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    }
}

pub(crate) fn synthesize_l2_book(tick: &Tick) -> OrderBookSnapshot {
    let step = (tick.ask - tick.bid).max(tick.price * 0.00005);
    let mut bids = Vec::with_capacity(5);
    let mut asks = Vec::with_capacity(5);
    for i in 0..5 {
        let f = i as f64;
        bids.push(OrderBookLevel {
            price: tick.bid - f * step,
            size: tick.bid_size * (1.0 + f * 0.45),
        });
        asks.push(OrderBookLevel {
            price: tick.ask + f * step,
            size: tick.ask_size * (1.0 + f * 0.45),
        });
    }
    OrderBookSnapshot {
        symbol: tick.symbol.clone(),
        ts_ns: tick.ts_ns,
        bids,
        asks,
    }
}

const EIGHT_HOURS_NS: i64 = 8 * 3_600 * 1_000_000_000;

pub fn funding_bucket_8h(ts_ns: i64) -> i64 {
    ts_ns.div_euclid(EIGHT_HOURS_NS)
}

pub fn is_perp_venue_or_symbol(venue: ExecutionVenue, symbol: &str) -> bool {
    let su = symbol.trim().to_uppercase();
    matches!(
        venue,
        ExecutionVenue::BinanceFuturesTestnet
            | ExecutionVenue::BinanceFuturesLive
            | ExecutionVenue::BybitTestnet
            | ExecutionVenue::BybitLive
            | ExecutionVenue::OkxDemo
            | ExecutionVenue::OkxLive
    ) || su.ends_with("-SWAP")
        || su.ends_with("-PERP")
        || su.ends_with("PERP")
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
}

#[allow(clippy::too_many_arguments)]
async fn run_broker_adapter_session(
    session_id: String,
    symbol: String,
    feed_source: MarketFeedSource,
    resolution: Resolution,
    mut schedules: Vec<(usize, String)>,
    tick_interval_ms: u64,
    start_price: f64,
    mut adapter: Box<dyn BrokerAdapter>,
    alpaca_creds: Option<BrokerCredentials>,
    mut runtime: Box<dyn StrategyRuntime>,
    mut indicators: IndicatorRegistry,
    mut consolidators: ConsolidatorRegistry,
    mut primitives: SessionPrimitives,
    mut object_store: HashMap<String, String>,
    persist_store: Option<ObjectStorePersistFn>,
    mut portfolio: PortfolioAccountant,
    exec_cfg: ExecutionConfig,
    risk_cfg: RiskConfig,
    mut logs: Vec<LogEntry>,
    shared_snap: Arc<RwLock<PaperSessionSnapshot>>,
    archived_ticks: Arc<RwLock<Vec<Tick>>>,
    alerts: Option<AlertDispatcher>,
    mut cmd_rx: mpsc::Receiver<SessionCommand>,
    stop_tx: watch::Sender<bool>,
    stop_rx: watch::Receiver<bool>,
    ws_tx: broadcast::Sender<PaperWsEvent>,
    reconcile_interval: Duration,
) {
    let mut risk = RiskGate::new(risk_cfg, portfolio.initial_cash);
    let mut microstructure = MicrostructureRegistry::new();
    let mut tracker = LatencyTracker::new(2048);
    let mut funding_tracker = LiveFundingTracker::default();
    let mut last_prices: HashMap<String, f64> = HashMap::new();
    let mut bid_asks: HashMap<String, (f64, f64)> = HashMap::new();
    let mut algo_scheduler = crate::exec_algos::ExecAlgoScheduler::new();
    let mut primary_consolidators: HashMap<String, BarConsolidator> = HashMap::new();
    let mut primary_event_count = 0usize;
    let mut ticks_processed = 0u64;
    let mut recent_orders: Vec<Order> = Vec::new();
    let mut open_orders: BTreeMap<String, Order> = BTreeMap::new();
    let mut recent_fills: Vec<Fill> = Vec::new();
    let mut seen_fill_ids: HashSet<String> = HashSet::new();
    let mut seen_fallback_keys: HashSet<FallbackFillKey> = HashSet::new();
    let mut seen_all_fill_keys: HashSet<FallbackFillKey> = HashSet::new();
    let session_start_ts_ns = now_ns().saturating_sub(SESSION_CLOCK_SKEW_NS);
    let mut last_tick: Option<Tick> = None;
    let mut last_book: Option<OrderBookSnapshot> = None;
    let mut last_broadcast = Instant::now();

    let mut event_poll_timer = tokio::time::interval(Duration::from_millis(25));
    event_poll_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    event_poll_timer.tick().await;

    let mut reconcile_timer =
        tokio::time::interval(reconcile_interval.max(Duration::from_millis(20)));
    reconcile_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    reconcile_timer.tick().await;

    let (pkt_tx, mut pkt_rx) = mpsc::channel::<LiveMarketPacket>(256);
    spawn_public_market_feed(
        feed_source,
        adapter.venue(),
        symbol.clone(),
        start_price,
        tick_interval_ms,
        alpaca_creds,
        pkt_tx,
        stop_rx.clone(),
    );

    loop {
        let mut force_broadcast = false;
        let mut stop_now = false;
        let mut do_reconcile = false;

        tokio::select! {
            Some(cmd) = cmd_rx.recv() => {
                force_broadcast = true;
                match cmd {
                    SessionCommand::ManualOrder(mreq) => {
                        let ts = now_ns();
                        let sym = mreq.symbol.trim().to_uppercase();
                        let ref_px = last_prices.get(&sym).copied().unwrap_or(start_price);
                        let mut oreq = OrderRequest::simple(sym, mreq.side, mreq.order_type, mreq.quantity);
                        oreq.limit_price = mreq.limit_price;
                        oreq.stop_price = mreq.stop_price;
                        oreq.trailing_pct = mreq.trailing_pct;
                        oreq.take_profit = mreq.take_profit;
                        oreq.stop_loss = mreq.stop_loss;
                        oreq.tag = "manual".into();
                        if let Some(approved) = route_broker_order(
                            &session_id,
                            oreq,
                            ref_px,
                            ts,
                            &risk,
                            &portfolio,
                            &open_orders,
                            &exec_cfg,
                            &mut logs,
                            alerts.as_ref(),
                        ) {
                            match adapter.submit_order(&approved, ref_px).await {
                                Ok(ord) => push_broker_order_ring(ord, &mut open_orders, &mut recent_orders),
                                Err(err) => logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "ERROR".into(),
                                    message: format!("Broker order error ({}): {err}", adapter.venue().label()),
                                }),
                            }
                        }
                    }
                    SessionCommand::CancelOrder(oid) => {
                        match adapter.cancel_order(&oid).await {
                            Ok(()) => {
                                risk.record_cancel();
                                open_orders.remove(&oid);
                            }
                            Err(err) => logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "WARN".into(),
                                message: format!("Cancel failed for {oid}: {err}"),
                            }),
                        }
                    }
                    SessionCommand::CancelAlgo(pid) => {
                        let ts = now_ns();
                        let cids = algo_scheduler.cancel_algo(&pid, ts);
                        for cid in &cids {
                            if adapter.cancel_order(cid).await.is_ok() {
                                risk.record_cancel();
                            }
                            open_orders.remove(cid);
                        }
                        logs.push(LogEntry {
                            ts_ns: ts,
                            level: "INFO".into(),
                            message: format!("Cancelled algo {pid} ({} child order(s)).", cids.len()),
                        });
                    }
                    SessionCommand::CancelAll => {
                        for cid in algo_scheduler.abort_all(now_ns(), "CancelAll invoked") {
                            if adapter.cancel_order(&cid).await.is_ok() {
                                risk.record_cancel();
                            }
                            open_orders.remove(&cid);
                        }
                        if let Ok(n) = adapter.cancel_all(None).await {
                            for _ in 0..n {
                                risk.record_cancel();
                            }
                            open_orders.clear();
                            logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "INFO".into(),
                                message: format!("Cancelled {n} open order(s) on {}", adapter.venue().label()),
                            });
                        }
                    }
                    SessionCommand::SetKillSwitch(active) => {
                        risk.config.kill_switch_active = active;
                        if active {
                            let _ = algo_scheduler.abort_all(now_ns(), "Kill switch activated");
                            logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "RISK".into(),
                                message: format!("KILL SWITCH ACTIVATED on {} — flattening all positions", adapter.venue().label()),
                            });
                            let prev_open = open_orders.len();
                            if let Ok(flatten_ords) = adapter.flatten_all(None).await {
                                for _ in 0..prev_open {
                                    risk.record_cancel();
                                }
                                open_orders.clear();
                                for o in flatten_ords {
                                    push_broker_order_ring(o, &mut open_orders, &mut recent_orders);
                                }
                            }
                        }
                    }
                    SessionCommand::UpdateRisk(cfg) => {
                        risk.config = cfg;
                    }
                    SessionCommand::Stop => {
                        stop_now = true;
                    }
                }
            }
            maybe_pkt = pkt_rx.recv() => {
                let Some(pkt) = maybe_pkt else { break; };
                let t0 = Instant::now();
                let tick = pkt.tick;
                if let Some(book) = pkt.orderbook {
                    microstructure.update_orderbook(&book);
                    last_book = Some(book);
                }
                ticks_processed += 1;
                push_archived_tick(&archived_ticks, &tick);
                primitives.push_event(&MarketEvent::Tick(tick.clone()));
                last_prices.insert(tick.symbol.clone(), tick.price);
                if tick.bid > 0.0 && tick.ask > 0.0 {
                    bid_asks.insert(tick.symbol.clone(), (tick.bid, tick.ask));
                }
                microstructure.update_tick(&tick);
                if algo_scheduler.has_active() {
                    let (a_children, a_cancels) = algo_scheduler.on_market_event(
                        tick.ts_ns,
                        &tick.symbol,
                        tick.price,
                        bid_asks.get(&tick.symbol).copied(),
                        tick.size,
                        microstructure.get(&tick.symbol),
                        &risk,
                        &portfolio.symbols,
                    );
                    for cid in a_cancels {
                        if adapter.cancel_order(&cid).await.is_ok() {
                            risk.record_cancel();
                        }
                        open_orders.remove(&cid);
                    }
                    for (pid, child_req) in a_children {
                        if let Some(approved) = route_broker_order(
                            &session_id,
                            child_req,
                            tick.price,
                            tick.ts_ns,
                            &risk,
                            &portfolio,
                            &open_orders,
                            &exec_cfg,
                            &mut logs,
                            alerts.as_ref(),
                        ) {
                            if let Ok(ord) = adapter.submit_order(&approved, tick.price).await {
                                algo_scheduler.register_child_order(&pid, &ord.id);
                                algo_scheduler.on_child_order_update(&ord, tick.ts_ns);
                                push_broker_order_ring(ord, &mut open_orders, &mut recent_orders);
                                force_broadcast = true;
                            }
                        }
                    }
                }
                portfolio.mark_to_market(&last_prices);
                for bp_warn in
                    portfolio.check_expiring_option_buying_power(tick.ts_ns, &last_prices, 0.01)
                {
                    logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "WARN".into(),
                        message: bp_warn,
                    });
                }
                if let Some(msg) = funding_tracker.on_market_packet(
                    &tick.symbol,
                    tick.ts_ns,
                    tick.price,
                    pkt.funding_rate_bps,
                    pkt.next_funding_ts_ns,
                    adapter.venue(),
                    &mut portfolio,
                    false,
                ) {
                    logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "INFO".into(),
                        message: msg,
                    });
                }
                let snap = portfolio.snapshot(tick.ts_ns);
                risk.update_equity_at(snap.equity, tick.ts_ns);
                if !risk.daily_loss_triggered {
                    if let Some(reason) = risk.check_daily_loss_breach(snap.equity) {
                        logs.push(LogEntry { ts_ns: tick.ts_ns, level: "RISK".into(), message: reason.clone() });
                        if let Some(disp) = &alerts {
                            disp.emit(AlertEvent::new(
                                format!("daily_loss:{session_id}"),
                                "daily_loss_limit",
                                AlertSeverity::Critical,
                                "Daily Loss Limit Breached",
                                reason,
                                Some(session_id.clone()),
                            ));
                        }
                        if risk.config.auto_flatten_on_daily_loss {
                            risk.config.kill_switch_active = true;
                            let _ = algo_scheduler.abort_all(tick.ts_ns, "Daily loss limit breached");
                            let prev_open = open_orders.len();
                            if let Ok(ords) = adapter.flatten_all(None).await {
                                for _ in 0..prev_open {
                                    risk.record_cancel();
                                }
                                open_orders.clear();
                                for o in ords {
                                    push_broker_order_ring(o, &mut open_orders, &mut recent_orders);
                                }
                            }
                        }
                    }
                }

                let mut actions = primitives
                    .maybe_run_universe_selection(
                        tick.ts_ns,
                        false,
                        &snap,
                        &mut indicators,
                        &microstructure,
                        &mut consolidators,
                        &last_prices,
                        &object_store,
                        runtime.as_mut(),
                        Some(&mut logs),
                    )
                    .unwrap_or_default();
                primitives.evaluate_onnx_bindings(
                    &tick.symbol,
                    tick.price,
                    &microstructure,
                    &mut indicators,
                );
                actions.extend(evaluate_strategy_on_tick(
                    runtime.as_mut(),
                    resolution,
                    &tick,
                    &snap,
                    &mut indicators,
                    &microstructure,
                    &mut consolidators,
                    &mut primary_consolidators,
                    &schedules,
                    &mut primitives,
                    &mut primary_event_count,
                    &last_prices,
                    &object_store,
                    &mut logs,
                ));
                execute_broker_action_queue(
                    &session_id,
                    actions,
                    tick.price,
                    tick.ts_ns,
                    true,
                    adapter.as_mut(),
                    &risk,
                    &portfolio,
                    &exec_cfg,
                    &last_prices,
                    &bid_asks,
                    &mut algo_scheduler,
                    &mut indicators,
                    &mut consolidators,
                    &mut primary_consolidators,
                    &mut schedules,
                    &mut primitives,
                    &mut object_store,
                    persist_store.as_ref(),
                    &mut open_orders,
                    &mut recent_orders,
                    &mut logs,
                    alerts.as_ref(),
                )
                .await;
                last_tick = Some(tick);
                tracker.record_ns(t0.elapsed().as_nanos() as u64);
            }
            _ = event_poll_timer.tick() => {
                if algo_scheduler.has_active() {
                    let ts_ns = now_ns();
                    let (a_children, a_cancels) = algo_scheduler.on_timer(
                        ts_ns,
                        &last_prices,
                        &bid_asks,
                        &risk,
                        &portfolio.symbols,
                    );
                    for cid in a_cancels {
                        if adapter.cancel_order(&cid).await.is_ok() {
                            risk.record_cancel();
                        }
                        open_orders.remove(&cid);
                    }
                    for (pid, child_req) in a_children {
                        let rpx = last_prices.get(&child_req.symbol.to_uppercase()).copied().unwrap_or(start_price);
                        if let Some(approved) = route_broker_order(
                            &session_id,
                            child_req,
                            rpx,
                            ts_ns,
                            &risk,
                            &portfolio,
                            &open_orders,
                            &exec_cfg,
                            &mut logs,
                            alerts.as_ref(),
                        ) {
                            if let Ok(ord) = adapter.submit_order(&approved, rpx).await {
                                algo_scheduler.register_child_order(&pid, &ord.id);
                                algo_scheduler.on_child_order_update(&ord, ts_ns);
                                push_broker_order_ring(ord, &mut open_orders, &mut recent_orders);
                                force_broadcast = true;
                            }
                        }
                    }
                }
            }
            _ = reconcile_timer.tick() => {
                do_reconcile = true;
            }
            else => break,
        }

        while let Ok(Some(ev)) = adapter.poll_event(Duration::ZERO).await {
            let maybe_cb_ord = match ev {
                crate::brokers::BrokerEvent::OrderUpdate(ord) => {
                    let prev_status = open_orders.get(&ord.id).map(|o| o.status).or_else(|| {
                        recent_orders
                            .iter()
                            .rev()
                            .find(|o| o.id == ord.id)
                            .map(|o| o.status)
                    });
                    let ord_cb = ord.clone();
                    algo_scheduler.on_child_order_update(&ord_cb, ord_cb.updated_ts_ns);
                    push_broker_order_ring(ord, &mut open_orders, &mut recent_orders);
                    force_broadcast = true;
                    (prev_status != Some(ord_cb.status)
                        && matches!(
                            ord_cb.status,
                            OrderStatus::Filled
                                | OrderStatus::PartiallyFilled
                                | OrderStatus::Cancelled
                                | OrderStatus::RiskRejected
                        ))
                    .then_some(ord_cb)
                }
                crate::brokers::BrokerEvent::Fill(mut fill) => {
                    if is_new_broker_fill(
                        &fill,
                        &mut seen_fill_ids,
                        &mut seen_fallback_keys,
                        &mut seen_all_fill_keys,
                    ) {
                        let arrival_px =
                            last_prices.get(&fill.symbol).copied().unwrap_or(fill.price);
                        risk.record_fill();
                        check_fill_slippage_guard(
                            &risk,
                            &fill,
                            arrival_px,
                            &session_id,
                            &mut logs,
                            alerts.as_ref(),
                        );
                        portfolio.apply_fill(&mut fill);
                        let ord_snap = synthesize_or_update_order_from_fill(
                            &fill,
                            &mut open_orders,
                            &mut recent_orders,
                        );
                        algo_scheduler.on_child_fill(
                            &fill.order_id,
                            ord_snap.parent_algo_id.as_deref(),
                            fill.quantity,
                            fill.price,
                            fill.fee,
                            fill.ts_ns,
                        );
                        algo_scheduler.on_child_order_update(&ord_snap, fill.ts_ns);
                        recent_fills.push(fill);
                        if recent_fills.len() > 200 {
                            recent_fills.remove(0);
                        }
                        force_broadcast = true;
                        Some(ord_snap)
                    } else {
                        None
                    }
                }
                crate::brokers::BrokerEvent::Warning(msg) => {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "WARN".into(),
                        message: msg,
                    });
                    None
                }
                crate::brokers::BrokerEvent::Disconnected(msg) => {
                    let full_msg = format!("{} disconnected: {msg}", adapter.venue().label());
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "ERROR".into(),
                        message: full_msg.clone(),
                    });
                    if let Some(disp) = &alerts {
                        disp.emit(AlertEvent::new(
                            format!("disconnect:{session_id}"),
                            "broker_disconnect",
                            AlertSeverity::Critical,
                            "Broker Disconnected",
                            full_msg,
                            Some(session_id.clone()),
                        ));
                    }
                    force_broadcast = true;
                    None
                }
                _ => None,
            };
            if let Some(cb_ord) = maybe_cb_ord {
                let cb_ts = if cb_ord.updated_ts_ns > 0 {
                    cb_ord.updated_ts_ns
                } else {
                    now_ns()
                };
                portfolio.mark_to_market(&last_prices);
                let cb_snap = portfolio.snapshot(cb_ts);
                let follow_acts = dispatch_live_order_event(
                    runtime.as_mut(),
                    &cb_ord,
                    cb_ts,
                    &cb_snap,
                    &indicators,
                    &microstructure,
                    &last_prices,
                    &mut object_store,
                    persist_store.as_ref(),
                    &primitives.shared_history,
                    &mut logs,
                );
                runtime.flush_dynamic_indicators(&mut indicators);
                let default_px = last_prices
                    .get(&cb_ord.symbol.to_uppercase())
                    .copied()
                    .unwrap_or(cb_ord.avg_fill_price.max(start_price));
                execute_broker_action_queue(
                    &session_id,
                    follow_acts,
                    default_px,
                    cb_ts,
                    1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                    adapter.as_mut(),
                    &risk,
                    &portfolio,
                    &exec_cfg,
                    &last_prices,
                    &bid_asks,
                    &mut algo_scheduler,
                    &mut indicators,
                    &mut consolidators,
                    &mut primary_consolidators,
                    &mut schedules,
                    &mut primitives,
                    &mut object_store,
                    persist_store.as_ref(),
                    &mut open_orders,
                    &mut recent_orders,
                    &mut logs,
                    alerts.as_ref(),
                )
                .await;
            }
        }

        if do_reconcile {
            match adapter.reconcile().await {
                Ok(rec) => {
                    for w in rec.warnings {
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "WARN".into(),
                            message: w,
                        });
                    }
                    // Overwrite authoritative remote cash and positions first; do NOT
                    // call `portfolio.apply_fill` again on top of `rec.account`.
                    if !rec.account.cash_balances.is_empty() {
                        portfolio.reset_cash_balances(rec.account.cash_balances.clone());
                    } else if rec.account.cash.is_finite() {
                        portfolio.set_base_cash(rec.account.cash);
                    }
                    portfolio.positions = rec.account.positions;
                    for o in rec.open_orders {
                        open_orders.insert(o.id.clone(), o);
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
                            let arrival_px =
                                last_prices.get(&fill.symbol).copied().unwrap_or(fill.price);
                            risk.record_fill();
                            check_fill_slippage_guard(
                                &risk,
                                &fill,
                                arrival_px,
                                &session_id,
                                &mut logs,
                                alerts.as_ref(),
                            );
                            let ord_snap = synthesize_or_update_order_from_fill(
                                &fill,
                                &mut open_orders,
                                &mut recent_orders,
                            );
                            let cb_ts = if fill.ts_ns > 0 { fill.ts_ns } else { now_ns() };
                            let cb_snap = portfolio.snapshot(cb_ts);
                            recent_fills.push(fill);
                            if recent_fills.len() > 200 {
                                recent_fills.remove(0);
                            }
                            let follow_acts = dispatch_live_order_event(
                                runtime.as_mut(),
                                &ord_snap,
                                cb_ts,
                                &cb_snap,
                                &indicators,
                                &microstructure,
                                &last_prices,
                                &mut object_store,
                                persist_store.as_ref(),
                                &primitives.shared_history,
                                &mut logs,
                            );
                            runtime.flush_dynamic_indicators(&mut indicators);
                            execute_broker_action_queue(
                                &session_id,
                                follow_acts,
                                arrival_px,
                                cb_ts,
                                1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                                adapter.as_mut(),
                                &risk,
                                &portfolio,
                                &exec_cfg,
                                &last_prices,
                                &bid_asks,
                                &mut algo_scheduler,
                                &mut indicators,
                                &mut consolidators,
                                &mut primary_consolidators,
                                &mut schedules,
                                &mut primitives,
                                &mut object_store,
                                persist_store.as_ref(),
                                &mut open_orders,
                                &mut recent_orders,
                                &mut logs,
                                alerts.as_ref(),
                            )
                            .await;
                            force_broadcast = true;
                        }
                    }
                }
                Err(err) => {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "WARN".into(),
                        message: format!(
                            "Broker reconcile failed ({}): {err}",
                            adapter.venue().label()
                        ),
                    });
                }
            }
        }

        if logs.len() > 300 {
            logs.drain(0..(logs.len() - 300));
        }

        if stop_now || *stop_rx.borrow() {
            let _ = adapter.disconnect().await;
            let _ = stop_tx.send(true);
            let mut w = shared_snap.write();
            w.running = false;
            w.broker_connected = false;
            w.logs = logs.clone();
            let _ = ws_tx.send(PaperWsEvent::Snapshot {
                snapshot: w.clone(),
            });
            break;
        }

        if force_broadcast || last_broadcast.elapsed() >= Duration::from_millis(200) {
            last_broadcast = Instant::now();
            let snap_now = portfolio.snapshot(now_ns());
            let mut w = shared_snap.write();
            w.portfolio = snap_now;
            w.last_tick = last_tick.clone();
            w.orderbook = last_book.clone();
            w.microstructure = microstructure.get(&symbol).cloned();
            w.open_orders = open_orders.values().cloned().collect();
            w.recent_orders = recent_orders.clone();
            w.recent_fills = recent_fills.clone();
            w.algo_orders = algo_scheduler.snapshot();
            w.logs = logs.clone();
            w.risk_config = risk.config.clone();
            w.kill_switch_active = risk.config.kill_switch_active;
            w.broker_connected = adapter.is_connected();
            w.latency = tracker.report();
            w.ticks_processed = ticks_processed;
            let _ = ws_tx.send(PaperWsEvent::Snapshot {
                snapshot: w.clone(),
            });
        }
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    use quantlab_core::Bar;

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
    fn ibkr_account_ledger_prevents_async_cash_race_and_logs_reconciliation_drift() {
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_drawdown_pct = 5.0;
        let mut risk = RiskGate::new(risk_cfg, 100_000.0);
        let mut ledger = IbkrAccountLedger::new(PortfolioAccountant::new(100_000.0));
        let mut logs = Vec::new();

        // Startup broker snapshot: cash=100k, NetLiquidation=100k
        ledger.on_broker_cash(100_000.0);
        ledger.on_broker_nav(100_000.0, &mut risk);

        // Strategy buys 500 shares @ $100 = $50,000 -> ExecutionData arrives locally first
        let mut fill = Fill {
            fill_id: "exec-1".into(),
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
        ledger.apply_execution(&mut fill);

        // Async TWS AccountValue(TotalCashValue = 50_000) arrives BEFORE PortfolioValue!
        // Previously this overwrote portfolio.cash while positions were unsynced, causing a 50% false drawdown!
        ledger.on_broker_cash(50_000.0);
        let eq = ledger.authoritative_equity(2_000);
        assert!(
            (eq - 100_000.0).abs() < 1e-6,
            "Authoritative NAV must stay $100k despite async TotalCashValue drop, got {eq}"
        );
        assert!(
            risk.current_drawdown_pct(eq) < 0.01,
            "Async cash update must never trip max_drawdown_pct circuit breaker"
        );

        // Broker reports unexpected 480 shares instead of 500 -> reconciliation WARN logged
        let broker_pos = make_ibkr_position("AAPL", 480.0, 100.0, 100.0, Some(0.0), 0.0);
        ledger.on_broker_position("AAPL", Some(broker_pos), 10_000_000_000, &mut logs);
        assert!(
            logs.iter()
                .any(|l| l.level == "WARN" && l.message.contains("reconciliation drift")),
            "Expected reconciliation drift warning when broker_qty != shadow_qty"
        );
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
        let mut sock = IbkrSocket::connect_and_handshake(&ibkr_cfg, Duration::from_secs(2))
            .await
            .unwrap();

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
        // Simulate an existing +10 ES position so Liquidate emits a sell order
        portfolio.positions.insert(
            "ES".into(),
            quantlab_core::Position {
                symbol: "ES".into(),
                quantity: 10.0,
                avg_cost: 5000.0,
                market_price: 5000.0,
                market_value: 10.0 * 5000.0 * 50.0,
                unrealized_pnl: 0.0,
                realized_pnl: 0.0,
            },
        );
        let ledger = IbkrAccountLedger::new(portfolio);
        let mut last_prices = HashMap::new();
        last_prices.insert("ES".into(), 5000.13);
        let snap = ledger.snapshot(1);
        let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
        let mut oms = IbkrSessionOmsState::new("issue22");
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
        dispatch_ibkr_strategy_actions(
            "issue22",
            vec![quote_action],
            1,
            5000.0,
            &ibkr_cfg,
            &exec_cfg,
            &last_prices,
            &ledger,
            &snap,
            &mut sock,
            &risk,
            &mut oms,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut primitives,
            &mut schedules,
            &mut object_store,
            None,
            &mut logs,
            None,
        )
        .await;

        let first_ql_id = oms.ql_id_to_ib_id.keys().next().cloned().unwrap();
        let first_ib_id = oms.ql_id_to_ib_id[&first_ql_id];

        dispatch_ibkr_strategy_actions(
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
            2,
            5000.0,
            &ibkr_cfg,
            &exec_cfg,
            &last_prices,
            &ledger,
            &snap,
            &mut sock,
            &risk,
            &mut oms,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut primitives,
            &mut schedules,
            &mut object_store,
            None,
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
        assert_eq!(cancels.as_slice(), &[first_ib_id.to_string()]);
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
        let mut sock = IbkrSocket::connect_and_handshake(&ibkr_cfg, Duration::from_secs(2))
            .await
            .unwrap();
        let exec_cfg = ExecutionConfig::default();
        let portfolio = PortfolioAccountant::new(100_000.0);
        let ledger = IbkrAccountLedger::new(portfolio.clone());
        let mut last_prices = HashMap::new();
        last_prices.insert("SPY".into(), 500.0);
        let snap = ledger.snapshot(1);
        let mut risk_ks = RiskConfig::default();
        risk_ks.kill_switch_active = true;
        let risk_blocked = RiskGate::new(risk_ks.clone(), 100_000.0);
        let risk_ok = RiskGate::new(RiskConfig::default(), 100_000.0);
        let mut oms = IbkrSessionOmsState::new("v321");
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
            tag: "bag-ok".into(),
        };

        // 1. Kill switch blocks SubmitCombo in execute_broker_action_queue.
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

        // 2. IBKR dispatch rejects kill-switched valid combo and missing-con_id combo.
        dispatch_ibkr_strategy_actions(
            "v321",
            vec![StrategyAction {
                kind: StrategyActionKind::SubmitCombo {
                    combo: combo_valid.clone(),
                },
            }],
            2,
            500.0,
            &ibkr_cfg,
            &exec_cfg,
            &last_prices,
            &ledger,
            &snap,
            &mut sock,
            &risk_blocked,
            &mut oms,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut primitives,
            &mut schedules,
            &mut object_store,
            None,
            &mut logs,
            None,
        )
        .await;
        dispatch_ibkr_strategy_actions(
            "v321",
            vec![StrategyAction {
                kind: StrategyActionKind::SubmitCombo {
                    combo: combo_missing_con,
                },
            }],
            3,
            500.0,
            &ibkr_cfg,
            &exec_cfg,
            &last_prices,
            &ledger,
            &snap,
            &mut sock,
            &risk_ok,
            &mut oms,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut primitives,
            &mut schedules,
            &mut object_store,
            None,
            &mut logs,
            None,
        )
        .await;
        assert!(oms.orders_by_ib_id.is_empty());
        assert!(logs
            .iter()
            .any(|l| l.message.contains("IBKR BAG combo rejected by RiskGate")));
        assert!(logs
            .iter()
            .any(|l| l.message.contains("missing a verified con_id")));

        // 3. Valid combo submits 1 BAG frame and registers in IbkrSessionOmsState.
        dispatch_ibkr_strategy_actions(
            "v321",
            vec![StrategyAction {
                kind: StrategyActionKind::SubmitCombo { combo: combo_valid },
            }],
            4,
            500.0,
            &ibkr_cfg,
            &exec_cfg,
            &last_prices,
            &ledger,
            &snap,
            &mut sock,
            &risk_ok,
            &mut oms,
            &mut indicators,
            &mut consolidators,
            &mut primary_consolidators,
            &mut primitives,
            &mut schedules,
            &mut object_store,
            None,
            &mut logs,
            None,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(seen_orders.lock().await.len(), 1);
        assert_eq!(oms.orders_by_ib_id.len(), 1);
        assert_eq!(oms.own_ib_ids.len(), 1);
        assert_eq!(oms.ql_id_to_ib_id.len(), 1);
        let tracked = oms.orders_by_ib_id.values().next().unwrap();
        assert!(tracked.id.starts_with("ib-bag-"));
        assert_eq!(tracked.oco_group.as_deref(), Some("bag-ok"));
    }
}
