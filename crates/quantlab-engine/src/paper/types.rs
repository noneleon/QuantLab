use quantlab_core::{
    ExecutionConfig, Fill, LatencyReport, LogEntry, MicrostructureSnapshot, Order,
    OrderBookSnapshot, OrderSide, OrderType, PortfolioSnapshot, Resolution, RiskConfig,
    StrategyLanguage, Tick, TimeInForce,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::adapters::MarketFeedSource;
use crate::brokers::VenueBinding;
use crate::ibkr::{ExecutionVenue, IbkrConfig};
use crate::paper::journal::LiveSessionStatus;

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
    /// Optional exchange-side cancel-on-disconnect (Dead-Man's Switch) timeout in seconds.
    #[serde(default)]
    pub cancel_on_disconnect_timeout_secs: Option<u64>,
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

fn default_tick_ms() -> u64 {
    100
}

fn default_start_px() -> f64 {
    68_500.0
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
            cancel_on_disconnect_timeout_secs: None,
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
    pub order_transport: String,
    #[serde(default)]
    pub ws_order_rtt_us: f64,
    #[serde(default)]
    pub cancel_on_disconnect_timeout_secs: Option<u64>,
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
    #[serde(default)]
    pub drawdown_pct: f64,
    #[serde(default)]
    pub ws_reconnect_count: u64,
    #[serde(default)]
    pub sleeve_weights: BTreeMap<String, f64>,
    #[serde(default)]
    pub vol_regime: quantlab_core::MarketVolRegime,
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

pub enum SessionCommand {
    ManualOrder(ManualOrderRequest),
    ManualAlgoOrder(quantlab_core::AlgoOrderSpec),
    CancelOrder(String),
    CancelAlgo(String),
    CancelAll,
    SetKillSwitch(bool),
    UpdateRisk(RiskConfig),
    ForceReconcile,
    Stop,
}

pub const DEFAULT_MAX_ACTIVE_PAPER_SESSIONS: usize = 8;
pub const DEFAULT_MAX_RETAINED_STOPPED_SESSIONS: usize = 24;

pub type ObjectStorePersistFn = Arc<dyn Fn(&str, &str) + Send + Sync>;
