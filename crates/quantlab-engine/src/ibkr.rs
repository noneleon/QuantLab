use anyhow::{anyhow, bail, Context, Result};
use chrono::{NaiveDate, NaiveDateTime, TimeZone, Utc};
use quantlab_core::{
    now_ns, parse_timestamp_ns, Bar, OrderSide, OrderStatus, OrderType, Position, TimeInForce,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{timeout, Instant};

/// Negotiated IBKR TWS / IB Gateway v100+ binary protocol client version bounds.
/// Supported natively by all modern TWS and IB Gateway releases (v978 through v10.34+).
pub const IBKR_MIN_CLIENT_VER: i32 = 157;
pub const IBKR_MAX_CLIENT_VER: i32 = 176;

pub const STANDARD_PAPER_PORTS: &[u16] = &[7497, 4002];
pub const STANDARD_LIVE_PORTS: &[u16] = &[7496, 4001];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum ExecutionVenue {
    #[default]
    LocalPaper,
    IbkrPaper,
    IbkrLive,
    BinanceSpotTestnet,
    BinanceSpotLive,
    BinanceFuturesTestnet,
    BinanceFuturesLive,
    BybitTestnet,
    BybitLive,
    OkxDemo,
    OkxLive,
    AlpacaPaper,
    AlpacaLive,
    DeribitTestnet,
    DeribitLive,
}

impl ExecutionVenue {
    pub fn all() -> &'static [ExecutionVenue] {
        &[
            Self::LocalPaper,
            Self::IbkrPaper,
            Self::IbkrLive,
            Self::BinanceSpotTestnet,
            Self::BinanceSpotLive,
            Self::BinanceFuturesTestnet,
            Self::BinanceFuturesLive,
            Self::BybitTestnet,
            Self::BybitLive,
            Self::OkxDemo,
            Self::OkxLive,
            Self::AlpacaPaper,
            Self::AlpacaLive,
            Self::DeribitTestnet,
            Self::DeribitLive,
        ]
    }

    pub fn is_live(self) -> bool {
        matches!(
            self,
            Self::IbkrLive
                | Self::BinanceSpotLive
                | Self::BinanceFuturesLive
                | Self::BybitLive
                | Self::OkxLive
                | Self::AlpacaLive
                | Self::DeribitLive
        )
    }

    pub fn is_local_paper(self) -> bool {
        matches!(self, Self::LocalPaper)
    }

    pub fn is_ibkr(self) -> bool {
        matches!(self, Self::IbkrPaper | Self::IbkrLive)
    }

    pub fn requires_credentials(self) -> bool {
        !self.is_local_paper() && !self.is_ibkr()
    }

    pub fn requires_passphrase(self) -> bool {
        matches!(self, Self::OkxDemo | Self::OkxLive)
    }

    pub fn provider_id(self) -> &'static str {
        match self {
            Self::LocalPaper => "local_paper",
            Self::IbkrPaper | Self::IbkrLive => "ibkr",
            Self::BinanceSpotTestnet | Self::BinanceSpotLive => "binance_spot",
            Self::BinanceFuturesTestnet | Self::BinanceFuturesLive => "binance_futures",
            Self::BybitTestnet | Self::BybitLive => "bybit",
            Self::OkxDemo | Self::OkxLive => "okx",
            Self::AlpacaPaper | Self::AlpacaLive => "alpaca",
            Self::DeribitTestnet | Self::DeribitLive => "deribit",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::LocalPaper => "Local Paper",
            Self::IbkrPaper => "IBKR Paper",
            Self::IbkrLive => "IBKR Live",
            Self::BinanceSpotTestnet => "Binance Spot Testnet",
            Self::BinanceSpotLive => "Binance Spot Live",
            Self::BinanceFuturesTestnet => "Binance Futures Testnet",
            Self::BinanceFuturesLive => "Binance Futures Live",
            Self::BybitTestnet => "Bybit V5 Testnet",
            Self::BybitLive => "Bybit V5 Live",
            Self::OkxDemo => "OKX V5 Demo",
            Self::OkxLive => "OKX V5 Live",
            Self::AlpacaPaper => "Alpaca Paper",
            Self::AlpacaLive => "Alpaca Live",
            Self::DeribitTestnet => "Deribit Testnet",
            Self::DeribitLive => "Deribit Live",
        }
    }

    pub fn default_rest_url(self) -> &'static str {
        match self {
            Self::LocalPaper => "local://paper",
            Self::IbkrPaper => "tcp://127.0.0.1:7497",
            Self::IbkrLive => "tcp://127.0.0.1:7496",
            Self::BinanceSpotTestnet => "https://testnet.binance.vision",
            Self::BinanceSpotLive => "https://api.binance.com",
            Self::BinanceFuturesTestnet => "https://testnet.binancefuture.com",
            Self::BinanceFuturesLive => "https://fapi.binance.com",
            Self::BybitTestnet => "https://api-testnet.bybit.com",
            Self::BybitLive => "https://api.bybit.com",
            Self::OkxDemo | Self::OkxLive => "https://www.okx.com",
            Self::AlpacaPaper => "https://paper-api.alpaca.markets",
            Self::AlpacaLive => "https://api.alpaca.markets",
            Self::DeribitTestnet => "https://test.deribit.com",
            Self::DeribitLive => "https://www.deribit.com",
        }
    }

    pub fn default_ws_url(self) -> &'static str {
        match self {
            Self::LocalPaper => "local://paper-ws",
            Self::IbkrPaper => "tcp://127.0.0.1:7497",
            Self::IbkrLive => "tcp://127.0.0.1:7496",
            Self::BinanceSpotTestnet => "wss://stream.testnet.binance.vision/ws",
            Self::BinanceSpotLive => "wss://stream.binance.com:9443/ws",
            Self::BinanceFuturesTestnet => "wss://stream.binancefuture.com/ws",
            Self::BinanceFuturesLive => "wss://fstream.binance.com/ws",
            Self::BybitTestnet => "wss://stream-testnet.bybit.com/v5/private",
            Self::BybitLive => "wss://stream.bybit.com/v5/private",
            Self::OkxDemo => "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999",
            Self::OkxLive => "wss://ws.okx.com:8443/ws/v5/private",
            Self::AlpacaPaper => "wss://paper-api.alpaca.markets/stream",
            Self::AlpacaLive => "wss://api.alpaca.markets/stream",
            Self::DeribitTestnet => "wss://test.deribit.com/ws/api/v2",
            Self::DeribitLive => "wss://www.deribit.com/ws/api/v2",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum IbkrTradingMode {
    #[default]
    Paper,
    Live,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct IbkrContractOverride {
    pub symbol: Option<String>,
    pub sec_type: Option<String>,
    pub exchange: Option<String>,
    pub primary_exchange: Option<String>,
    pub currency: Option<String>,
    pub contract_month: Option<String>,
    pub local_symbol: Option<String>,
    pub trading_class: Option<String>,
    pub multiplier: Option<String>,
    pub con_id: Option<i64>,
    pub strike: Option<f64>,
    pub right: Option<String>,
}

fn default_auto_reconnect() -> bool {
    true
}
fn default_reconnect_initial_ms() -> u64 {
    1_000
}
fn default_reconnect_max_ms() -> u64 {
    30_000
}
fn default_reconnect_window_secs() -> u64 {
    300
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct IbkrConfig {
    pub host: String,
    pub port: u16,
    pub client_id: i32,
    pub mode: IbkrTradingMode,
    /// Optional in Paper mode (auto-selects first DU*/DF* paper account).
    /// Mandatory in Live mode (must exactly match a managed live account ID).
    pub expected_account: String,
    /// Explicit operator arming lock required before Live real-money connection is permitted.
    pub arm_live_trading: bool,
    /// IBKR contract security type: "STK", "CASH", "FUT", "CRYPTO", "CFD", "OPT", "IND".
    pub sec_type: String,
    /// Destination exchange, e.g. "SMART", "IDEALPRO", "CME", "PAXOS".
    pub exchange: String,
    /// Optional primary listing exchange for disambiguation, e.g. "NASDAQ", "NYSE".
    pub primary_exchange: String,
    /// Quote currency, e.g. "USD", "EUR", "HKD".
    pub currency: String,
    /// Contract month / expiration (YYYYMM or YYYYMMDD) for Futures/Options.
    pub contract_month: String,
    /// 1 = Real-Time Live, 2 = Frozen, 3 = Live with Delayed Fallback, 4 = Delayed Frozen.
    pub market_data_type: i32,
    /// Allow orders to trigger/fill outside regular trading hours.
    pub outside_rth: bool,
    /// If true, Emergency Kill Switch also sends IBKR Global Cancel (cancelling manual TWS orders).
    pub global_cancel_on_kill_switch: bool,
    /// Subscribe to unfiltered IBKR `reqTickByTickData("BidAsk")` HFT L1 stream (msg 97 -> 99) in addition to standard L1 ticks.
    #[serde(default)]
    pub tick_by_tick_hft: bool,
    /// Per-symbol contract overrides (keyed by symbol or composite specifier) for cross-asset / multi-expiry sessions.
    #[serde(default)]
    pub contracts: HashMap<String, IbkrContractOverride>,
    /// Enable automatic exponential-backoff reconnect & idempotent state reconciliation on socket drop.
    #[serde(default = "default_auto_reconnect")]
    pub auto_reconnect: bool,
    /// Initial reconnect backoff in milliseconds (doubles each attempt up to `reconnect_max_backoff_ms`).
    #[serde(default = "default_reconnect_initial_ms")]
    pub reconnect_initial_backoff_ms: u64,
    /// Maximum reconnect backoff cap in milliseconds.
    #[serde(default = "default_reconnect_max_ms")]
    pub reconnect_max_backoff_ms: u64,
    /// Maximum cumulative reconnect retry window in seconds before terminating the session (0 = unlimited).
    #[serde(default = "default_reconnect_window_secs")]
    pub reconnect_max_window_secs: u64,
}

impl Default for IbkrConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 7497,
            client_id: 17,
            mode: IbkrTradingMode::Paper,
            expected_account: String::new(),
            arm_live_trading: false,
            sec_type: "STK".into(),
            exchange: "SMART".into(),
            primary_exchange: String::new(),
            currency: "USD".into(),
            contract_month: String::new(),
            market_data_type: 3,
            outside_rth: false,
            global_cancel_on_kill_switch: false,
            tick_by_tick_hft: false,
            contracts: HashMap::new(),
            auto_reconnect: default_auto_reconnect(),
            reconnect_initial_backoff_ms: default_reconnect_initial_ms(),
            reconnect_max_backoff_ms: default_reconnect_max_ms(),
            reconnect_max_window_secs: default_reconnect_window_secs(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IbkrContractSpec {
    pub con_id: i64,
    pub symbol: String,
    pub sec_type: String,
    pub last_trade_date_or_contract_month: String,
    pub strike: f64,
    pub right: String,
    pub multiplier: String,
    pub exchange: String,
    pub primary_exchange: String,
    pub currency: String,
    pub local_symbol: String,
    pub trading_class: String,
}

fn split_futures_local_symbol(sym: &str) -> Option<(String, String)> {
    // Matches standard CME/GLOBEX shorthand like ESM6, NQH26, CLZ5 (1..4 alpha root + futures month code + 1..2 digits)
    let bytes = sym.as_bytes();
    if bytes.len() < 3 || bytes.len() > 7 {
        return None;
    }
    let digit_start = bytes.iter().position(|b| b.is_ascii_digit())?;
    if digit_start < 2 || !bytes[digit_start..].iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let digits_len = bytes.len() - digit_start;
    if digits_len == 0 || digits_len > 2 {
        return None;
    }
    let month_code = bytes[digit_start - 1] as char;
    let root = &sym[..digit_start - 1];
    const MONTH_CODES: &[char] = &['F', 'G', 'H', 'J', 'K', 'M', 'N', 'Q', 'U', 'V', 'X', 'Z'];
    if !root.is_empty()
        && root.len() <= 4
        && root.bytes().all(|b| b.is_ascii_alphabetic())
        && MONTH_CODES.contains(&month_code)
    {
        Some((root.to_string(), sym.to_string()))
    } else {
        None
    }
}

impl IbkrContractSpec {
    /// Resolves an IBKR contract specification from:
    /// 1. Composite specifier syntax: `SYM@EXCHANGE/SEC_TYPE[/CONTRACT_MONTH][:CURRENCY]`
    ///    (e.g. `ESM6@CME/FUT`, `ES@CME/FUT/202606`, `EUR.USD@IDEALPRO/CASH`, `BTC@PAXOS/CRYPTO:USD`)
    /// 2. Explicit per-symbol `cfg.contracts` override (highest priority)
    /// 3. Global `IbkrConfig` defaults as fallback.
    pub fn from_config(raw_symbol: &str, cfg: &IbkrConfig) -> Self {
        let trimmed = raw_symbol.trim().to_uppercase();

        // Parse optional composite syntax: `<sym>@<exchange>[/<sec_type>[/<month>]][:<currency>]`
        let (parsed_sym, comp_exchange, comp_sec_type, comp_month, comp_currency) =
            if let Some((left, right)) = trimmed.split_once('@') {
                let (venue_part, cur_opt) = match right.split_once(':') {
                    Some((v, c)) => (
                        v.trim(),
                        Some(c.trim().to_string()).filter(|s| !s.is_empty()),
                    ),
                    None => (right.trim(), None),
                };
                let mut parts = venue_part.split('/');
                let exch = parts
                    .next()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let st = parts
                    .next()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let mo = parts
                    .next()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                (left.trim().to_string(), exch, st, mo, cur_opt)
            } else {
                (trimmed.clone(), None, None, None, None)
            };

        // Lookup explicit per-symbol override (exact composite key first, then base symbol key)
        let override_cfg = cfg
            .contracts
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case(&trimmed))
            .or_else(|| {
                cfg.contracts
                    .iter()
                    .find(|(k, _)| k.trim().eq_ignore_ascii_case(&parsed_sym))
            })
            .map(|(_, v)| v);

        let sec_type = override_cfg
            .and_then(|o| o.sec_type.as_deref())
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .or(comp_sec_type)
            .unwrap_or_else(|| {
                let g = cfg.sec_type.trim().to_uppercase();
                if g.is_empty() {
                    "STK".into()
                } else {
                    g
                }
            });

        let mut symbol = override_cfg
            .and_then(|o| o.symbol.as_deref())
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| parsed_sym.clone());

        let mut currency = override_cfg
            .and_then(|o| o.currency.as_deref())
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .or(comp_currency)
            .unwrap_or_else(|| cfg.currency.trim().to_uppercase());
        if currency.is_empty() {
            currency = "USD".into();
        }

        let explicit_exchange = override_cfg
            .and_then(|o| o.exchange.as_deref())
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .or(comp_exchange);

        let mut exchange = explicit_exchange.unwrap_or_else(|| cfg.exchange.trim().to_uppercase());
        if exchange.is_empty() {
            exchange = match sec_type.as_str() {
                "CASH" => "IDEALPRO".into(),
                "CRYPTO" => "PAXOS".into(),
                _ => "SMART".into(),
            };
        }

        let mut contract_month = override_cfg
            .and_then(|o| o.contract_month.as_deref())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or(comp_month)
            .unwrap_or_else(|| cfg.contract_month.trim().to_string());

        let mut local_symbol = override_cfg
            .and_then(|o| o.local_symbol.as_deref())
            .map(|s| s.trim().to_uppercase())
            .unwrap_or_default();

        // Convenient symbol normalization for Forex ("EUR.USD", "EUR/USD", "EURUSD" when sec_type == CASH),
        // Crypto ("BTC-USD" / "BTCUSDT" when sec_type == CRYPTO), and Futures shorthand ("ESM6").
        if sec_type == "CASH" {
            let clean = symbol.replace(['/', '-', '_', '.'], "");
            if clean.len() == 6 {
                symbol = clean[..3].to_string();
                currency = clean[3..].to_string();
            }
            if exchange == "SMART" {
                exchange = "IDEALPRO".into();
            }
        } else if sec_type == "CRYPTO" {
            let crypto_parts = symbol
                .split_once(['-', '/', '_', '.'])
                .map(|(b, q)| (b.to_string(), q.to_string()));
            if let Some((base, quote)) = crypto_parts {
                symbol = base;
                if quote == "USDT" {
                    currency = "USD".into();
                } else if !quote.is_empty() {
                    currency = quote;
                }
            } else if symbol.ends_with("USD") && symbol.len() > 3 {
                symbol = symbol.trim_end_matches("USD").to_string();
                currency = "USD".into();
            } else if symbol.ends_with("USDT") && symbol.len() > 4 {
                symbol = symbol.trim_end_matches("USDT").to_string();
                currency = "USD".into();
            }
            if exchange == "SMART" {
                exchange = "PAXOS".into();
            }
        } else if sec_type == "FUT" && local_symbol.is_empty() && contract_month.is_empty() {
            if let Some((root, local)) = split_futures_local_symbol(&symbol) {
                symbol = root;
                local_symbol = local;
            }
        } else if sec_type == "STK" {
            // Avoid accidentally leaking global futures contract_month onto equity legs
            if override_cfg
                .and_then(|o| o.contract_month.as_ref())
                .is_none()
                && !cfg.sec_type.eq_ignore_ascii_case("STK")
            {
                contract_month.clear();
            }
        }

        let primary_exchange = override_cfg
            .and_then(|o| o.primary_exchange.as_deref())
            .map(|s| s.trim().to_uppercase())
            .unwrap_or_else(|| cfg.primary_exchange.trim().to_uppercase());

        Self {
            con_id: override_cfg.and_then(|o| o.con_id).unwrap_or(0),
            symbol,
            sec_type,
            last_trade_date_or_contract_month: contract_month,
            strike: override_cfg.and_then(|o| o.strike).unwrap_or(0.0),
            right: override_cfg
                .and_then(|o| o.right.as_deref())
                .map(|s| s.trim().to_uppercase())
                .unwrap_or_default(),
            multiplier: override_cfg
                .and_then(|o| o.multiplier.as_deref())
                .map(|s| s.trim().to_string())
                .unwrap_or_default(),
            exchange,
            primary_exchange,
            currency,
            local_symbol,
            trading_class: override_cfg
                .and_then(|o| o.trading_class.as_deref())
                .map(|s| s.trim().to_uppercase())
                .unwrap_or_default(),
        }
    }

    pub fn push_wire_fields(&self, out: &mut Vec<String>) {
        out.push(self.con_id.to_string());
        out.push(self.symbol.clone());
        out.push(self.sec_type.clone());
        out.push(self.last_trade_date_or_contract_month.clone());
        out.push(format_ib_float(self.strike));
        out.push(self.right.clone());
        out.push(self.multiplier.clone());
        out.push(self.exchange.clone());
        out.push(self.primary_exchange.clone());
        out.push(self.currency.clone());
        out.push(self.local_symbol.clone());
        out.push(self.trading_class.clone());
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IbkrWireOrder {
    pub order_id: i64,
    pub action: String, // "BUY" | "SELL"
    pub total_quantity: f64,
    pub order_type: String, // "MKT" | "LMT" | "STP" | "STP LMT" | "TRAIL"
    pub lmt_price: Option<f64>,
    pub aux_price: Option<f64>,
    pub trailing_percent: Option<f64>,
    pub tif: String, // "GTC" | "IOC" | "FOK" | "DAY"
    pub oca_group: String,
    pub oca_type: i32,
    pub account: String,
    pub order_ref: String,
    pub transmit: bool,
    pub parent_id: i64,
    pub outside_rth: bool,
    #[serde(default)]
    pub display_size: i32,
}

/// Single constituent leg for an IBKR native `BAG` combo contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IbkrComboLeg {
    pub con_id: i64,
    pub ratio: i32,
    pub action: String, // "BUY" | "SELL"
    pub exchange: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IbkrOpenOrderSummary {
    pub order_id: i64,
    pub perm_id: i64,
    pub client_id: i32,
    pub account: String,
    pub symbol: String,
    pub sec_type: String,
    pub action: String,
    pub quantity: f64,
    pub order_type: String,
    pub limit_price: Option<f64>,
    pub aux_price: Option<f64>,
    pub status: String,
    pub order_ref: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IbkrPositionSummary {
    pub account: String,
    pub symbol: String,
    pub sec_type: String,
    pub currency: String,
    pub quantity: f64,
    pub avg_cost: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IbkrConnectionStatus {
    pub connected: bool,
    pub host: String,
    pub port: u16,
    pub client_id: i32,
    pub mode: IbkrTradingMode,
    pub server_version: i32,
    pub connection_time: String,
    pub managed_accounts: Vec<String>,
    pub verified_account: String,
    pub next_valid_order_id: i64,
    pub account_values: BTreeMap<String, String>,
    pub net_liquidation: Option<f64>,
    pub total_cash: Option<f64>,
    pub buying_power: Option<f64>,
    pub unrealized_pnl: Option<f64>,
    pub realized_pnl: Option<f64>,
    pub positions: Vec<IbkrPositionSummary>,
    pub open_orders: Vec<IbkrOpenOrderSummary>,
    pub warnings: Vec<String>,
    pub latency_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IbkrHistoricalRequest {
    pub symbol: String,
    #[serde(default = "default_duration_str")]
    pub duration_str: String, // e.g. "5 D", "1 M", "1 Y"
    #[serde(default = "default_bar_size")]
    pub bar_size: String, // e.g. "1 min", "5 mins", "15 mins", "1 hour", "1 day"
    #[serde(default = "default_what_to_show")]
    pub what_to_show: String, // "TRADES", "MIDPOINT", "BID_ASK"
    #[serde(default)]
    pub use_rth: bool,
}

fn default_duration_str() -> String {
    "5 D".into()
}
fn default_bar_size() -> String {
    "1 hour".into()
}
fn default_what_to_show() -> String {
    "TRADES".into()
}

pub fn is_ibkr_paper_account(acct: &str) -> bool {
    let up = acct.trim().to_uppercase();
    up.starts_with("DU") || up.starts_with("DF")
}

fn normalize_host_token(raw: &str) -> String {
    raw.trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase()
}

/// Restricts outbound IBKR TCP socket targets to local loopback (`127.0.0.1`, `localhost`, `::1`)
/// by default to prevent blind TCP probing / SSRF, allowing additional LAN gateway hosts only
/// when explicitly whitelisted by the operator via `QUANTLAB_ALLOWED_IBKR_HOSTS` (comma-separated).
pub fn is_allowed_ibkr_host(host: &str) -> bool {
    let h = normalize_host_token(host);
    if matches!(h.as_str(), "127.0.0.1" | "localhost" | "::1") {
        return true;
    }
    if let Ok(extra) = std::env::var("QUANTLAB_ALLOWED_IBKR_HOSTS") {
        for item in extra.split(',') {
            let allowed = normalize_host_token(item);
            if !allowed.is_empty() && allowed == h {
                return true;
            }
        }
    }
    false
}

/// Validates an IBKR symbol or composite contract specifier (`SYM` or `SYM@EXCH/SECTYPE[/MONTH][:CUR]`).
pub fn validate_ibkr_symbol_spec(raw: &str) -> Result<String> {
    let trimmed = raw.trim().to_uppercase();
    if trimmed.is_empty() || trimmed.len() > 32 {
        bail!("Invalid IBKR symbol length '{trimmed}': expected 1..=32 characters");
    }
    if trimmed.contains("..") || trimmed.starts_with('-') || trimmed.starts_with('/') {
        bail!("Invalid IBKR symbol syntax '{trimmed}'");
    }
    let base = trimmed.split_once('@').map(|(l, _)| l).unwrap_or(&trimmed);
    if base.is_empty()
        || base.len() > 24
        || !base
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
    {
        bail!("Invalid IBKR symbol '{base}': must match ^[A-Z0-9._/-]{{1,24}}$");
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-' | '@' | ':'))
    {
        bail!("Invalid characters in IBKR contract specifier '{trimmed}'");
    }
    Ok(trimmed)
}

/// Enforces pre-connect safety locks before opening any socket to TWS / IB Gateway.
pub fn validate_pre_connect_safety(cfg: &IbkrConfig) -> Result<()> {
    if cfg.host.trim().is_empty() {
        bail!("IBKR host cannot be empty");
    }
    if !is_allowed_ibkr_host(&cfg.host) {
        bail!(
            "Security Lock: Outbound IBKR host '{}' is blocked. Only loopback hosts (127.0.0.1, localhost, ::1) are allowed by default; set QUANTLAB_ALLOWED_IBKR_HOSTS to whitelist a trusted remote IB Gateway.",
            cfg.host.trim()
        );
    }
    if cfg.port == 0 {
        bail!("IBKR port must be between 1 and 65535");
    }
    match cfg.mode {
        IbkrTradingMode::Paper => {
            if STANDARD_LIVE_PORTS.contains(&cfg.port) {
                bail!(
                    "Safety Lock: IBKR Paper mode refuses to connect to standard Live port {} (use 7497 for TWS Paper or 4002 for IB Gateway Paper).",
                    cfg.port
                );
            }
            let exp = cfg.expected_account.trim();
            if !exp.is_empty() && !is_ibkr_paper_account(exp) {
                bail!(
                    "Safety Lock: IBKR Paper mode requires a DU*/DF* paper account ID, but '{}' was configured.",
                    exp
                );
            }
        }
        IbkrTradingMode::Live => {
            if !cfg.arm_live_trading {
                bail!(
                    "Safety Lock: IBKR Live trading is disarmed. Explicitly enable 'arm_live_trading' after verifying risk limits."
                );
            }
            if STANDARD_PAPER_PORTS.contains(&cfg.port) {
                bail!(
                    "Safety Lock: IBKR Live mode refuses to connect to standard Paper port {} (use 7496 for TWS Live or 4001 for IB Gateway Live).",
                    cfg.port
                );
            }
            let exp = cfg.expected_account.trim();
            if exp.is_empty() {
                bail!(
                    "Safety Lock: IBKR Live mode requires an explicit 'expected_account' ID (e.g. U1234567) to prevent mis-routed live orders."
                );
            }
            if is_ibkr_paper_account(exp) {
                bail!(
                    "Safety Lock: IBKR Live mode refuses paper account '{}'. Switch venue to IBKR Paper for DU*/DF* accounts.",
                    exp
                );
            }
        }
    }
    Ok(())
}

/// Enforces post-handshake account isolation immediately upon receiving `MANAGED_ACCOUNTS`.
pub fn validate_post_handshake_accounts(
    cfg: &IbkrConfig,
    managed_accounts: &[String],
) -> Result<String> {
    if managed_accounts.is_empty() {
        bail!("IBKR TWS/Gateway returned an empty managedAccounts list");
    }
    match cfg.mode {
        IbkrTradingMode::Paper => {
            for acct in managed_accounts {
                if !is_ibkr_paper_account(acct) {
                    bail!(
                        "Safety Lock: IBKR Paper session detected a non-paper live account '{}' on {}:{}. Immediately disconnecting before any order flow!",
                        acct,
                        cfg.host,
                        cfg.port
                    );
                }
            }
            let exp = cfg.expected_account.trim();
            if !exp.is_empty() {
                if let Some(found) = managed_accounts
                    .iter()
                    .find(|a| a.eq_ignore_ascii_case(exp))
                {
                    Ok(found.clone())
                } else {
                    bail!(
                        "Configured IBKR Paper account '{}' not found in TWS managed accounts: {:?}",
                        exp,
                        managed_accounts
                    );
                }
            } else {
                Ok(managed_accounts[0].clone())
            }
        }
        IbkrTradingMode::Live => {
            for acct in managed_accounts {
                if is_ibkr_paper_account(acct) {
                    bail!(
                        "Safety Lock: IBKR Live session detected paper account '{}' on {}:{}. Gateway appears logged into Paper rather than Live; disconnecting.",
                        acct,
                        cfg.host,
                        cfg.port
                    );
                }
            }
            let exp = cfg.expected_account.trim();
            if let Some(found) = managed_accounts
                .iter()
                .find(|a| a.eq_ignore_ascii_case(exp))
            {
                Ok(found.clone())
            } else {
                bail!(
                    "Safety Lock: Expected live account '{}' not present in TWS managed accounts {:?}. Disconnecting.",
                    exp,
                    managed_accounts
                );
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum IbkrInboundEvent {
    TickPrice {
        req_id: i32,
        tick_type: i32,
        price: f64,
        size: f64,
    },
    TickSize {
        req_id: i32,
        tick_type: i32,
        size: f64,
    },
    TickByTickBidAsk {
        req_id: i32,
        time_epoch: i64,
        bid_price: f64,
        ask_price: f64,
        bid_size: f64,
        ask_size: f64,
    },
    OrderStatus {
        order_id: i64,
        status: String,
        filled: f64,
        remaining: f64,
        avg_fill_price: f64,
        perm_id: i64,
        parent_id: i64,
        last_fill_price: f64,
        client_id: i32,
    },
    OpenOrder(IbkrOpenOrderSummary),
    OpenOrderEnd,
    Error {
        req_id: i64,
        code: i32,
        message: String,
    },
    AccountValue {
        key: String,
        value: String,
        currency: String,
        account: String,
    },
    PortfolioValue {
        symbol: String,
        sec_type: String,
        currency: String,
        position: f64,
        market_price: f64,
        market_value: f64,
        avg_cost: f64,
        unrealized_pnl: f64,
        realized_pnl: f64,
        account: String,
    },
    AccountDownloadEnd {
        account: String,
    },
    NextValidId(i64),
    ManagedAccounts(Vec<String>),
    SecurityDefinitionOptionParameter {
        req_id: i32,
        exchange: String,
        underlying_con_id: i32,
        trading_class: String,
        multiplier: f64,
        expirations: Vec<String>,
        strikes: Vec<f64>,
    },
    SecurityDefinitionOptionParameterEnd {
        req_id: i32,
    },
    ExecutionData {
        req_id: i32,
        order_id: i64,
        symbol: String,
        sec_type: String,
        currency: String,
        exec_id: String,
        time_str: String,
        account: String,
        side: String, // "BOT" | "SLD"
        shares: f64,
        price: f64,
        perm_id: i64,
        client_id: i32,
        cum_qty: f64,
        avg_price: f64,
        order_ref: String,
    },
    CommissionReport {
        exec_id: String,
        commission: f64,
        currency: String,
        realized_pnl: f64,
    },
    ExecutionDataEnd {
        req_id: i32,
    },
    Position(IbkrPositionSummary),
    PositionEnd,
    HistoricalBars {
        req_id: i32,
        bars: Vec<(String, f64, f64, f64, f64, f64)>,
    },
    MarketDataType {
        req_id: i32,
        data_type: i32,
    },
    Unknown {
        msg_id: i32,
    },
}

/// Low-level v100+ length-prefixed binary TCP wire transport for IBKR TWS / IB Gateway.
pub struct IbkrSocket {
    stream: TcpStream,
    pub server_version: i32,
    pub connection_time: String,
    pub managed_accounts: Vec<String>,
    pub verified_account: String,
    pub next_valid_id: i64,
    pub startup_warnings: Vec<String>,
}

impl IbkrSocket {
    pub async fn connect_and_handshake(
        cfg: &IbkrConfig,
        connect_timeout: Duration,
    ) -> Result<Self> {
        validate_pre_connect_safety(cfg)?;

        let addr = format!("{}:{}", cfg.host.trim(), cfg.port);
        let mut stream = timeout(connect_timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| {
                anyhow!(
                    "Timed out connecting to IBKR TWS / IB Gateway at {addr}. Ensure TWS or IB Gateway is running and 'Enable ActiveX and Socket Clients' is checked."
                )
            })?
            .map_err(|e| {
                anyhow!(
                    "Cannot reach IBKR TWS / IB Gateway socket at {addr} ({e}). Ensure TWS/Gateway is logged in and listening on port {}.",
                    cfg.port
                )
            })?;

        let _ = stream.set_nodelay(true);

        // Step 1: Send "API\0" + 4-byte big-endian length-prefixed "v157..176"
        let ver_payload = format!("v{IBKR_MIN_CLIENT_VER}..{IBKR_MAX_CLIENT_VER}");
        let mut hello = Vec::with_capacity(8 + ver_payload.len());
        hello.extend_from_slice(b"API\0");
        hello.extend_from_slice(&(ver_payload.len() as u32).to_be_bytes());
        hello.extend_from_slice(ver_payload.as_bytes());
        stream
            .write_all(&hello)
            .await
            .context("Failed sending IBKR API v100+ greeting")?;

        // Step 2: Receive server greeting [server_version, connection_time]
        let greeting_fields = timeout(connect_timeout, read_raw_frame(&mut stream))
            .await
            .map_err(|_| anyhow!("Timed out waiting for IBKR TWS server version handshake"))??;
        if greeting_fields.len() < 2 {
            bail!(
                "Invalid IBKR handshake response from {addr}: {:?}",
                greeting_fields
            );
        }
        let server_version: i32 = greeting_fields[0]
            .parse()
            .with_context(|| format!("Invalid IBKR server version '{}'", greeting_fields[0]))?;
        if server_version < IBKR_MIN_CLIENT_VER {
            bail!(
                "IBKR TWS/Gateway server version {} is older than minimum required {} (upgrade TWS/Gateway to v978+)",
                server_version,
                IBKR_MIN_CLIENT_VER
            );
        }
        let connection_time = greeting_fields[1].clone();

        // Step 3: Send START_API (msg_id = 71, version = 2, client_id, opt_capabilities = "")
        write_raw_frame(
            &mut stream,
            &[
                "71".to_string(),
                "2".to_string(),
                cfg.client_id.to_string(),
                String::new(),
            ],
        )
        .await
        .context("Failed sending IBKR START_API")?;

        // Step 4: Wait for MANAGED_ACCOUNTS (15) and NEXT_VALID_ID (9)
        let mut managed_accounts: Option<Vec<String>> = None;
        let mut next_valid_id: Option<i64> = None;
        let mut startup_warnings = Vec::new();
        let deadline = Instant::now() + connect_timeout;

        while managed_accounts.is_none() || next_valid_id.is_none() {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!(
                    "Timed out waiting for IBKR managedAccounts/nextValidId on {addr} (clientId={} may already be in use)",
                    cfg.client_id
                );
            }
            let fields = timeout(rem, read_raw_frame(&mut stream))
                .await
                .map_err(|_| {
                    anyhow!(
                        "Timed out waiting for IBKR API readiness (clientId={} may be duplicate)",
                        cfg.client_id
                    )
                })??;
            if let Some(evt) = decode_ibkr_frame(&fields, server_version) {
                match evt {
                    IbkrInboundEvent::ManagedAccounts(accts) => {
                        managed_accounts = Some(accts);
                    }
                    IbkrInboundEvent::NextValidId(oid) => {
                        next_valid_id = Some(oid);
                    }
                    IbkrInboundEvent::Error { code, message, .. } => {
                        if is_informational_ibkr_code(code) {
                            startup_warnings.push(format!("[{code}] {message}"));
                        } else {
                            bail!("IBKR TWS rejected session startup [{code}]: {message}");
                        }
                    }
                    _ => {}
                }
            }
        }

        let managed_accounts = managed_accounts.unwrap_or_default();
        let verified_account = validate_post_handshake_accounts(cfg, &managed_accounts)?;

        Ok(Self {
            stream,
            server_version,
            connection_time,
            managed_accounts,
            verified_account,
            next_valid_id: next_valid_id.unwrap_or(1).max(1),
            startup_warnings,
        })
    }

    pub fn allocate_order_id(&mut self) -> i64 {
        let id = self.next_valid_id;
        self.next_valid_id += 1;
        id
    }

    pub async fn send_fields(&mut self, fields: &[String]) -> Result<()> {
        write_raw_frame(&mut self.stream, fields).await
    }

    pub async fn recv_event(&mut self) -> Result<IbkrInboundEvent> {
        loop {
            let fields = read_raw_frame(&mut self.stream).await?;
            if let Some(evt) = decode_ibkr_frame(&fields, self.server_version) {
                if let IbkrInboundEvent::NextValidId(oid) = &evt {
                    if *oid > self.next_valid_id {
                        self.next_valid_id = *oid;
                    }
                }
                return Ok(evt);
            }
        }
    }

    pub async fn req_market_data_type(&mut self, market_data_type: i32) -> Result<()> {
        self.send_fields(&[
            "59".into(),
            "1".into(),
            market_data_type.clamp(1, 4).to_string(),
        ])
        .await
    }

    pub async fn req_mkt_data(
        &mut self,
        req_id: i32,
        contract: &IbkrContractSpec,
        snapshot: bool,
    ) -> Result<()> {
        let mut f = Vec::with_capacity(20);
        f.push("1".into()); // REQ_MKT_DATA
        f.push("11".into()); // version
        f.push(req_id.to_string());
        contract.push_wire_fields(&mut f);
        f.push("0".into()); // deltaNeutralContract present = False
        f.push(String::new()); // genericTickList
        f.push(if snapshot { "1".into() } else { "0".into() }); // snapshot
        f.push("0".into()); // regulatorySnapshot
        f.push(String::new()); // mktDataOptions
        self.send_fields(&f).await
    }

    pub async fn cancel_mkt_data(&mut self, req_id: i32) -> Result<()> {
        self.send_fields(&["2".into(), "2".into(), req_id.to_string()])
            .await
    }

    pub async fn req_tick_by_tick_data(
        &mut self,
        req_id: i32,
        contract: &IbkrContractSpec,
        tick_type: &str,
    ) -> Result<()> {
        let mut f = Vec::with_capacity(18);
        f.push("97".into()); // REQ_TICK_BY_TICK_DATA
        f.push(req_id.to_string());
        contract.push_wire_fields(&mut f);
        f.push(tick_type.to_string()); // "BidAsk" | "AllLast" | "Last" | "MidPoint"
        if self.server_version >= 140 {
            f.push("0".into()); // numberOfTicks = 0 (streaming)
            f.push("0".into()); // ignoreSize = False
        }
        self.send_fields(&f).await
    }

    pub async fn cancel_tick_by_tick_data(&mut self, req_id: i32) -> Result<()> {
        self.send_fields(&["98".into(), req_id.to_string()]).await
    }

    pub async fn req_open_orders(&mut self) -> Result<()> {
        self.send_fields(&["5".into(), "1".into()]).await
    }

    pub async fn req_all_open_orders(&mut self) -> Result<()> {
        self.send_fields(&["16".into(), "1".into()]).await
    }

    pub async fn req_executions(&mut self, req_id: i32, account: &str) -> Result<()> {
        // REQ_EXECUTIONS (7), version 3, reqId, clientId (0=all), acctCode, time, symbol, secType, exchange, side
        self.send_fields(&[
            "7".into(),
            "3".into(),
            req_id.to_string(),
            "0".into(),
            account.to_string(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        ])
        .await
    }

    pub async fn req_positions(&mut self) -> Result<()> {
        self.send_fields(&["61".into(), "1".into()]).await
    }

    pub async fn cancel_positions(&mut self) -> Result<()> {
        self.send_fields(&["64".into(), "1".into()]).await
    }

    /// Requests option chain expirations & strikes via TWS `REQ_SEC_DEF_OPT_PARAMS` (msg_id 78).
    pub async fn req_sec_def_opt_params(
        &mut self,
        req_id: i32,
        underlying_symbol: &str,
        fut_fop_exchange: &str,
        underlying_sec_type: &str,
        underlying_con_id: i32,
    ) -> Result<()> {
        self.send_fields(&[
            "78".into(),
            req_id.to_string(),
            underlying_symbol.trim().to_uppercase(),
            fut_fop_exchange.to_string(),
            underlying_sec_type.trim().to_uppercase(),
            underlying_con_id.to_string(),
        ])
        .await
    }

    pub async fn req_account_updates(&mut self, subscribe: bool, account: &str) -> Result<()> {
        self.send_fields(&[
            "6".into(),
            "2".into(),
            if subscribe { "1".into() } else { "0".into() },
            account.to_string(),
        ])
        .await
    }

    pub async fn place_order(
        &mut self,
        contract: &IbkrContractSpec,
        order: &IbkrWireOrder,
    ) -> Result<()> {
        let fields = encode_place_order_fields(self.server_version, contract, order);
        self.send_fields(&fields).await
    }

    /// Places a native multi-leg IBKR `BAG` combo order with encoded `ComboLeg` descriptors.
    pub async fn place_combo_order(
        &mut self,
        bag_contract: &IbkrContractSpec,
        combo_legs: &[IbkrComboLeg],
        order: &IbkrWireOrder,
    ) -> Result<()> {
        let fields =
            encode_bag_place_order_fields(self.server_version, bag_contract, combo_legs, order);
        self.send_fields(&fields).await
    }

    pub async fn cancel_order(&mut self, order_id: i64) -> Result<()> {
        let mut f = vec!["4".to_string(), "1".to_string(), order_id.to_string()];
        if self.server_version >= 169 {
            f.push(String::new()); // manualCancelOrderTime
        }
        self.send_fields(&f).await
    }

    pub async fn req_global_cancel(&mut self) -> Result<()> {
        self.send_fields(&["58".into(), "1".into()]).await
    }

    pub async fn req_historical_data(
        &mut self,
        req_id: i32,
        contract: &IbkrContractSpec,
        duration_str: &str,
        bar_size: &str,
        what_to_show: &str,
        use_rth: bool,
    ) -> Result<()> {
        self.req_historical_data_at(
            req_id,
            contract,
            "",
            duration_str,
            bar_size,
            what_to_show,
            use_rth,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn req_historical_data_at(
        &mut self,
        req_id: i32,
        contract: &IbkrContractSpec,
        end_date_time: &str,
        duration_str: &str,
        bar_size: &str,
        what_to_show: &str,
        use_rth: bool,
    ) -> Result<()> {
        let mut f = Vec::with_capacity(26);
        f.push("20".into()); // REQ_HISTORICAL_DATA
        f.push(req_id.to_string());
        contract.push_wire_fields(&mut f);
        f.push("0".into()); // includeExpired
        f.push(end_date_time.to_string()); // "" = now, or "YYYYMMDD-HH:mm:ss" UTC
        f.push(bar_size.to_string());
        f.push(duration_str.to_string());
        f.push(if use_rth { "1".into() } else { "0".into() });
        f.push(what_to_show.to_string());
        f.push("2".into()); // formatDate = 2 (Unix epoch seconds for intraday, YYYYMMDD for daily)
        f.push("0".into()); // keepUpToDate = False
        f.push(String::new()); // chartOptions
        self.send_fields(&f).await
    }
}

/// Encodes `PLACE_ORDER` (msg_id = 3) matching IBKR TWS API v157..176 positional layout byte-for-byte.
pub fn encode_place_order_fields(
    server_version: i32,
    contract: &IbkrContractSpec,
    order: &IbkrWireOrder,
) -> Vec<String> {
    let mut f = Vec::with_capacity(120);
    f.push("3".into()); // PLACE_ORDER
    f.push(order.order_id.to_string());
    contract.push_wire_fields(&mut f);
    f.push(String::new()); // secIdType
    f.push(String::new()); // secId
    f.push(order.action.clone());
    f.push(format_ib_float(order.total_quantity));
    f.push(order.order_type.clone());
    f.push(order.lmt_price.map(format_ib_float).unwrap_or_default());
    f.push(order.aux_price.map(format_ib_float).unwrap_or_default());
    f.push(order.tif.clone());
    f.push(order.oca_group.clone());
    f.push(order.account.clone());
    f.push("O".into()); // openClose
    f.push("0".into()); // origin = Customer
    f.push(order.order_ref.clone());
    f.push(bool_str(order.transmit));
    f.push(order.parent_id.to_string());
    f.push("0".into()); // blockOrder
    f.push("0".into()); // sweepToFill
    f.push(order.display_size.max(0).to_string()); // displaySize
    f.push("0".into()); // triggerMethod
    f.push(bool_str(order.outside_rth));
    f.push("0".into()); // hidden
    f.push(String::new()); // deprecated sharesAllocation
    f.push("0".into()); // discretionaryAmt
    f.push(String::new()); // goodAfterTime
    f.push(String::new()); // goodTillDate
    f.push(String::new()); // faGroup
    f.push(String::new()); // faMethod
    f.push(String::new()); // faPercentage
    if server_version < 177 {
        f.push(String::new()); // faProfile
    }
    f.push(String::new()); // modelCode
    f.push("0".into()); // shortSaleSlot
    f.push(String::new()); // designatedLocation
    f.push("-1".into()); // exemptCode
    f.push(order.oca_type.to_string()); // ocaType
    f.push(String::new()); // rule80A
    f.push(String::new()); // settlingFirm
    f.push("0".into()); // allOrNone
    f.push(String::new()); // minQty (UNSET)
    f.push(String::new()); // percentOffset (UNSET)
    f.push("0".into()); // eTradeOnly
    f.push("0".into()); // firmQuoteOnly
    f.push(String::new()); // nbboPriceCap (UNSET)
    f.push("0".into()); // auctionStrategy
    f.push(String::new()); // startingPrice
    f.push(String::new()); // stockRefPrice
    f.push(String::new()); // delta
    f.push(String::new()); // stockRangeLower
    f.push(String::new()); // stockRangeUpper
    f.push("0".into()); // overridePercentageConstraints
    f.push(String::new()); // volatility (UNSET)
    f.push(String::new()); // volatilityType (UNSET)
    f.push(String::new()); // deltaNeutralOrderType
    f.push(String::new()); // deltaNeutralAuxPrice
    f.push("0".into()); // continuousUpdate
    f.push(String::new()); // referencePriceType (UNSET)
    f.push(String::new()); // trailStopPrice (UNSET)
    f.push(
        order
            .trailing_percent
            .map(format_ib_float)
            .unwrap_or_default(),
    ); // trailingPercent
    f.push(String::new()); // scaleInitLevelSize (UNSET)
    f.push(String::new()); // scaleSubsLevelSize (UNSET)
    f.push(String::new()); // scalePriceIncrement (UNSET)
    f.push(String::new()); // scaleTable
    f.push(String::new()); // activeStartTime
    f.push(String::new()); // activeStopTime
    f.push(String::new()); // hedgeType
    f.push("0".into()); // optOutSmartRouting
    f.push(String::new()); // clearingAccount
    f.push(String::new()); // clearingIntent
    f.push("0".into()); // notHeld
    f.push("0".into()); // deltaNeutralContract present = False
    f.push(String::new()); // algoStrategy
    f.push(String::new()); // algoId
    f.push("0".into()); // whatIf
    f.push(String::new()); // orderMiscOptions
    f.push("0".into()); // solicited
    f.push("0".into()); // randomizeSize
    f.push("0".into()); // randomizePrice
    f.push("0".into()); // conditions length = 0
    f.push(String::new()); // adjustedOrderType
    f.push(String::new()); // triggerPrice
    f.push(String::new()); // lmtPriceOffset
    f.push(String::new()); // adjustedStopPrice
    f.push(String::new()); // adjustedStopLimitPrice
    f.push(String::new()); // adjustedTrailingAmount
    f.push("0".into()); // adjustableTrailingUnit
    f.push(String::new()); // extOperator
    f.push(String::new()); // softDollarTier.name
    f.push(String::new()); // softDollarTier.val
    f.push(String::new()); // cashQty
    f.push(String::new()); // mifid2DecisionMaker
    f.push(String::new()); // mifid2DecisionAlgo
    f.push(String::new()); // mifid2ExecutionTrader
    f.push(String::new()); // mifid2ExecutionAlgo
    f.push("0".into()); // dontUseAutoPriceForHedge
    f.push("0".into()); // isOmsContainer
    f.push("0".into()); // discretionaryUpToLimitPrice
    f.push("0".into()); // usePriceMgmtAlgo
    if server_version >= 158 {
        f.push(String::new()); // duration (UNSET)
    }
    if server_version >= 160 {
        f.push(String::new()); // postToAts (UNSET)
    }
    if server_version >= 162 {
        f.push("0".into()); // autoCancelParent
    }
    if server_version >= 166 {
        f.push(String::new()); // advancedErrorOverride
    }
    if server_version >= 169 {
        f.push(String::new()); // manualOrderTime
    }
    f
}

/// Encodes `PLACE_ORDER` (msg_id = 3) for an IBKR native `BAG` multi-leg combo contract,
/// matching TWS API v157..176 positional layout with `comboLegs`, `orderComboLegs`, and
/// `smartComboRoutingParams` blocks.
pub fn encode_bag_place_order_fields(
    server_version: i32,
    bag_contract: &IbkrContractSpec,
    combo_legs: &[IbkrComboLeg],
    order: &IbkrWireOrder,
) -> Vec<String> {
    let mut bag = bag_contract.clone();
    bag.sec_type = "BAG".to_string();
    if bag.exchange.is_empty() {
        bag.exchange = "SMART".to_string();
    }
    let mut f = Vec::with_capacity(140 + combo_legs.len() * 8);
    f.push("3".into()); // PLACE_ORDER
    f.push(order.order_id.to_string());
    bag.push_wire_fields(&mut f);
    f.push(String::new()); // secIdType
    f.push(String::new()); // secId
    f.push(order.action.clone());
    f.push(format_ib_float(order.total_quantity));
    f.push(order.order_type.clone());
    f.push(order.lmt_price.map(format_ib_float).unwrap_or_default());
    f.push(order.aux_price.map(format_ib_float).unwrap_or_default());
    f.push(order.tif.clone());
    f.push(order.oca_group.clone());
    f.push(order.account.clone());
    f.push("O".into()); // openClose
    f.push("0".into()); // origin = Customer
    f.push(order.order_ref.clone());
    f.push(bool_str(order.transmit));
    f.push(order.parent_id.to_string());
    f.push("0".into()); // blockOrder
    f.push("0".into()); // sweepToFill
    f.push(order.display_size.max(0).to_string()); // displaySize
    f.push("0".into()); // triggerMethod
    f.push(bool_str(order.outside_rth));
    f.push("0".into()); // hidden
                        // BAG-specific comboLegs block per TWS API v100+ EClient::placeOrder
    f.push(String::new()); // comboLegsDescrip
    f.push(combo_legs.len().to_string());
    for leg in combo_legs {
        f.push(leg.con_id.to_string());
        f.push(leg.ratio.max(1).to_string());
        f.push(leg.action.clone());
        f.push(if leg.exchange.is_empty() {
            bag.exchange.clone()
        } else {
            leg.exchange.clone()
        });
        f.push("0".into()); // openClose = SAME
        f.push("0".into()); // shortSaleSlot
        f.push(String::new()); // designatedLocation
        f.push("-1".into()); // exemptCode
    }
    f.push("0".into()); // orderComboLegsCount
    f.push("0".into()); // smartComboRoutingParamsCount
    f.push(String::new()); // deprecated sharesAllocation
    f.push("0".into()); // discretionaryAmt
    f.push(String::new()); // goodAfterTime
    f.push(String::new()); // goodTillDate
    f.push(String::new()); // faGroup
    f.push(String::new()); // faMethod
    f.push(String::new()); // faPercentage
    if server_version < 177 {
        f.push(String::new()); // faProfile
    }
    f.push(String::new()); // modelCode
    f.push("0".into()); // shortSaleSlot
    f.push(String::new()); // designatedLocation
    f.push("-1".into()); // exemptCode
    f.push(order.oca_type.to_string());
    f.push(String::new()); // rule80A
    f.push(String::new()); // settlingFirm
    f.push("0".into()); // allOrNone
    f.push(String::new()); // minQty
    f.push(String::new()); // percentOffset
    f.push("0".into()); // eTradeOnly
    f.push("0".into()); // firmQuoteOnly
    f.push(String::new()); // nbboPriceCap
    f.push("0".into()); // auctionStrategy
    f.push(String::new()); // startingPrice
    f.push(String::new()); // stockRefPrice
    f.push(String::new()); // delta
    f.push(String::new()); // stockRangeLower
    f.push(String::new()); // stockRangeUpper
    f.push("0".into()); // overridePercentageConstraints
    f.push(String::new()); // volatility
    f.push(String::new()); // volatilityType
    f.push(String::new()); // deltaNeutralOrderType
    f.push(String::new()); // deltaNeutralAuxPrice
    f.push("0".into()); // continuousUpdate
    f.push(String::new()); // referencePriceType
    f.push(String::new()); // trailStopPrice
    f.push(
        order
            .trailing_percent
            .map(format_ib_float)
            .unwrap_or_default(),
    );
    f.push(String::new()); // scaleInitLevelSize
    f.push(String::new()); // scaleSubsLevelSize
    f.push(String::new()); // scalePriceIncrement
    f.push(String::new()); // scaleTable
    f.push(String::new()); // activeStartTime
    f.push(String::new()); // activeStopTime
    f.push(String::new()); // hedgeType
    f.push("0".into()); // optOutSmartRouting
    f.push(String::new()); // clearingAccount
    f.push(String::new()); // clearingIntent
    f.push("0".into()); // notHeld
    f.push("0".into()); // deltaNeutralContract
    f.push(String::new()); // algoStrategy
    f.push(String::new()); // algoId
    f.push("0".into()); // whatIf
    f.push(String::new()); // orderMiscOptions
    f.push("0".into()); // solicited
    f.push("0".into()); // randomizeSize
    f.push("0".into()); // randomizePrice
    f.push("0".into()); // conditions length
    f.push(String::new()); // adjustedOrderType
    f.push(String::new()); // triggerPrice
    f.push(String::new()); // lmtPriceOffset
    f.push(String::new()); // adjustedStopPrice
    f.push(String::new()); // adjustedStopLimitPrice
    f.push(String::new()); // adjustedTrailingAmount
    f.push("0".into()); // adjustableTrailingUnit
    f.push(String::new()); // extOperator
    f.push(String::new()); // softDollarTier.name
    f.push(String::new()); // softDollarTier.val
    f.push(String::new()); // cashQty
    f.push(String::new()); // mifid2DecisionMaker
    f.push(String::new()); // mifid2DecisionAlgo
    f.push(String::new()); // mifid2ExecutionTrader
    f.push(String::new()); // mifid2ExecutionAlgo
    f.push("0".into()); // dontUseAutoPriceForHedge
    f.push("0".into()); // isOmsContainer
    f.push("0".into()); // discretionaryUpToLimitPrice
    f.push("0".into()); // usePriceMgmtAlgo
    if server_version >= 158 {
        f.push(String::new());
    }
    if server_version >= 160 {
        f.push(String::new());
    }
    if server_version >= 162 {
        f.push("0".into());
    }
    if server_version >= 166 {
        f.push(String::new());
    }
    if server_version >= 169 {
        f.push(String::new());
    }
    f
}

/// Converts QuantLab order request attributes into one or more IBKR wire orders
/// (single order or native parent + TP/SL OCO bracket group).
#[allow(clippy::too_many_arguments)]
pub fn build_ibkr_wire_orders(
    first_order_id: &mut i64,
    side: OrderSide,
    order_type: OrderType,
    quantity: f64,
    limit_price: Option<f64>,
    stop_price: Option<f64>,
    trailing_amount: Option<f64>,
    trailing_pct: Option<f64>,
    take_profit: Option<f64>,
    stop_loss: Option<f64>,
    tif: TimeInForce,
    account: &str,
    order_ref_base: &str,
    outside_rth: bool,
) -> Vec<IbkrWireOrder> {
    let parent_id = *first_order_id;
    *first_order_id += 1;

    let action = match side {
        OrderSide::Buy => "BUY".to_string(),
        OrderSide::Sell => "SELL".to_string(),
    };
    let exit_action = match side {
        OrderSide::Buy => "SELL".to_string(),
        OrderSide::Sell => "BUY".to_string(),
    };
    let tif_str = match tif {
        TimeInForce::Gtc => "GTC",
        TimeInForce::Ioc => "IOC",
        TimeInForce::Fok => "FOK",
        TimeInForce::Day => "DAY",
        TimeInForce::Opg => "OPG",
        TimeInForce::Cls => "DAY",
    }
    .to_string();

    let (ib_ord_type, lmt, aux, trail_pct) = match (tif, order_type) {
        (TimeInForce::Opg, OrderType::Market) => ("MOO".to_string(), None, None, None),
        (TimeInForce::Opg, OrderType::Limit) => ("LOO".to_string(), limit_price, None, None),
        (TimeInForce::Cls, OrderType::Market) => ("MOC".to_string(), None, None, None),
        (TimeInForce::Cls, OrderType::Limit) => ("LOC".to_string(), limit_price, None, None),
        (_, OrderType::Market) => ("MKT".to_string(), None, None, None),
        (_, OrderType::Limit) => ("LMT".to_string(), limit_price, None, None),
        (_, OrderType::Stop) => ("STP".to_string(), None, stop_price, None),
        (_, OrderType::StopLimit) => ("STP LMT".to_string(), limit_price, stop_price, None),
        (_, OrderType::TrailingStop) => {
            if let Some(pct) = trailing_pct.filter(|p| *p > 0.0) {
                ("TRAIL".to_string(), None, None, Some(pct))
            } else {
                (
                    "TRAIL".to_string(),
                    None,
                    trailing_amount.or(stop_price),
                    None,
                )
            }
        }
    };

    let has_tp = take_profit.filter(|p| *p > 0.0).is_some();
    let has_sl = stop_loss.filter(|p| *p > 0.0).is_some();
    let has_children = has_tp || has_sl;

    let mut out = Vec::with_capacity(3);
    out.push(IbkrWireOrder {
        order_id: parent_id,
        action,
        total_quantity: quantity,
        order_type: ib_ord_type,
        lmt_price: lmt,
        aux_price: aux,
        trailing_percent: trail_pct,
        tif: tif_str.clone(),
        oca_group: String::new(),
        oca_type: 0,
        account: account.to_string(),
        order_ref: order_ref_base.to_string(),
        transmit: !has_children,
        parent_id: 0,
        outside_rth,
        display_size: 0,
    });

    let oca_group = if has_tp && has_sl {
        format!("ql_oca_{parent_id}")
    } else {
        String::new()
    };
    let oca_type = if oca_group.is_empty() { 0 } else { 1 };

    if let Some(tp) = take_profit.filter(|p| *p > 0.0) {
        let tp_id = *first_order_id;
        *first_order_id += 1;
        out.push(IbkrWireOrder {
            order_id: tp_id,
            action: exit_action.clone(),
            total_quantity: quantity,
            order_type: "LMT".into(),
            lmt_price: Some(tp),
            aux_price: None,
            trailing_percent: None,
            tif: "GTC".into(),
            oca_group: oca_group.clone(),
            oca_type,
            account: account.to_string(),
            order_ref: format!("{order_ref_base}:tp"),
            transmit: !has_sl,
            parent_id,
            outside_rth,
            display_size: 0,
        });
    }

    if let Some(sl) = stop_loss.filter(|p| *p > 0.0) {
        let sl_id = *first_order_id;
        *first_order_id += 1;
        out.push(IbkrWireOrder {
            order_id: sl_id,
            action: exit_action,
            total_quantity: quantity,
            order_type: "STP".into(),
            lmt_price: None,
            aux_price: Some(sl),
            trailing_percent: None,
            tif: "GTC".into(),
            oca_group,
            oca_type,
            account: account.to_string(),
            order_ref: format!("{order_ref_base}:sl"),
            transmit: true,
            parent_id,
            outside_rth,
            display_size: 0,
        });
    }

    out
}

/// Non-intrusive live socket diagnostic probe (`POST /api/ibkr/check`):
/// Connects to TWS / IB Gateway, validates Paper vs Live account safety locks,
/// reads NetLiquidation / Cash / Positions / Open Orders, and disconnects cleanly.
pub async fn check_ibkr_connection(cfg: &IbkrConfig) -> Result<IbkrConnectionStatus> {
    let t0 = Instant::now();
    let mut sock = IbkrSocket::connect_and_handshake(cfg, Duration::from_secs(4)).await?;
    let latency_ms = t0.elapsed().as_secs_f64() * 1_000.0;

    let acct = sock.verified_account.clone();
    let _ = sock.req_open_orders().await;
    let _ = sock.req_positions().await;
    let _ = sock.req_account_updates(true, &acct).await;

    let mut account_values = BTreeMap::new();
    let mut positions_map: HashMap<String, IbkrPositionSummary> = HashMap::new();
    let mut open_orders_map: BTreeMap<i64, IbkrOpenOrderSummary> = BTreeMap::new();
    let mut warnings = sock.startup_warnings.clone();

    let mut got_acct_end = false;
    let mut got_pos_end = false;
    let mut got_ord_end = false;
    let collect_deadline = Instant::now() + Duration::from_millis(1200);

    while !(got_acct_end && got_pos_end && got_ord_end) {
        let rem = collect_deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            break;
        }
        let Ok(evt_res) = timeout(rem, sock.recv_event()).await else {
            break;
        };
        let Ok(evt) = evt_res else {
            break;
        };
        match evt {
            IbkrInboundEvent::AccountValue {
                key,
                value,
                currency,
                account,
            } => {
                if account.is_empty() || account.eq_ignore_ascii_case(&acct) {
                    let full_key = if currency.is_empty() || currency == "BASE" {
                        key.clone()
                    } else {
                        format!("{key} ({currency})")
                    };
                    account_values.insert(full_key, value.clone());
                    account_values.entry(key).or_insert(value);
                }
            }
            IbkrInboundEvent::AccountDownloadEnd { .. } => {
                got_acct_end = true;
            }
            IbkrInboundEvent::Position(p) => {
                if p.quantity.abs() > 1e-12
                    && (p.account.is_empty() || p.account.eq_ignore_ascii_case(&acct))
                {
                    positions_map.insert(format!("{}:{}", p.symbol, p.sec_type), p);
                }
            }
            IbkrInboundEvent::PortfolioValue {
                symbol,
                sec_type,
                currency,
                position,
                avg_cost,
                account,
                ..
            } => {
                if position.abs() > 1e-12
                    && (account.is_empty() || account.eq_ignore_ascii_case(&acct))
                {
                    positions_map
                        .entry(format!("{symbol}:{sec_type}"))
                        .or_insert(IbkrPositionSummary {
                            account,
                            symbol,
                            sec_type,
                            currency,
                            quantity: position,
                            avg_cost,
                        });
                }
            }
            IbkrInboundEvent::PositionEnd => {
                got_pos_end = true;
            }
            IbkrInboundEvent::OpenOrder(o) => {
                open_orders_map.insert(o.order_id, o);
            }
            IbkrInboundEvent::OrderStatus {
                order_id, status, ..
            } => {
                if let Some(existing) = open_orders_map.get_mut(&order_id) {
                    existing.status = status;
                }
            }
            IbkrInboundEvent::OpenOrderEnd => {
                got_ord_end = true;
            }
            IbkrInboundEvent::Error { code, message, .. } => {
                warnings.push(format!("[{code}] {message}"));
            }
            _ => {}
        }
    }

    let _ = sock.req_account_updates(false, &acct).await;
    let _ = sock.cancel_positions().await;

    let parse_tag =
        |k: &str| -> Option<f64> { account_values.get(k).and_then(|v| v.parse::<f64>().ok()) };

    let mut positions: Vec<IbkrPositionSummary> = positions_map.into_values().collect();
    positions.sort_by(|a, b| a.symbol.cmp(&b.symbol));

    Ok(IbkrConnectionStatus {
        connected: true,
        host: cfg.host.clone(),
        port: cfg.port,
        client_id: cfg.client_id,
        mode: cfg.mode,
        server_version: sock.server_version,
        connection_time: sock.connection_time,
        managed_accounts: sock.managed_accounts,
        verified_account: acct,
        next_valid_order_id: sock.next_valid_id,
        net_liquidation: parse_tag("NetLiquidation"),
        total_cash: parse_tag("TotalCashValue").or_else(|| parse_tag("CashBalance")),
        buying_power: parse_tag("BuyingPower"),
        unrealized_pnl: parse_tag("UnrealizedPnL"),
        realized_pnl: parse_tag("RealizedPnL"),
        account_values,
        positions,
        open_orders: open_orders_map.into_values().collect(),
        warnings,
        latency_ms,
    })
}

/// Collects an OCC option chain snapshot directly from IBKR TWS / IB Gateway via
/// `reqSecDefOptParams` (msg 78 -> 75/76) followed by bounded `reqMktData` snapshot quotes.
pub async fn fetch_ibkr_option_chain(
    cfg: &IbkrConfig,
    underlying: &str,
    underlying_con_id: i32,
    max_expiries: usize,
    max_strikes: usize,
    spot_hint: f64,
) -> Result<quantlab_core::OptionChainSnapshot> {
    let und = underlying.trim().to_uppercase();
    validate_ibkr_symbol_spec(&und)?;
    let mut opt_cfg = cfg.clone();
    opt_cfg.client_id = opt_cfg.client_id.wrapping_add(47);
    let mut sock = IbkrSocket::connect_and_handshake(&opt_cfg, Duration::from_secs(6)).await?;
    sock.req_market_data_type(opt_cfg.market_data_type).await?;
    sock.req_sec_def_opt_params(7801, &und, "", "STK", underlying_con_id)
        .await?;

    let mut expirations: Vec<String> = Vec::new();
    let mut strikes: Vec<f64> = Vec::new();
    let mut multiplier = 100.0_f64;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    while tokio::time::Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        match timeout(rem.min(Duration::from_millis(600)), sock.recv_event()).await {
            Ok(Ok(IbkrInboundEvent::SecurityDefinitionOptionParameter {
                expirations: exps,
                strikes: strs,
                multiplier: m,
                ..
            })) => {
                if multiplier <= 0.0 || expirations.is_empty() {
                    multiplier = m.max(1.0);
                    expirations = exps;
                    strikes = strs;
                }
            }
            Ok(Ok(IbkrInboundEvent::SecurityDefinitionOptionParameterEnd { .. })) => break,
            Ok(Ok(_)) => {}
            _ => break,
        }
    }

    expirations.sort();
    expirations.dedup();
    expirations.truncate(max_expiries.clamp(1, 6));
    strikes.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    strikes.dedup_by(|a, b| (*a - *b).abs() < 1e-6);

    let spot = if spot_hint.is_finite() && spot_hint > 0.0 {
        spot_hint
    } else if !strikes.is_empty() {
        strikes[strikes.len() / 2]
    } else {
        100.0
    };
    let strike_cap = max_strikes.clamp(1, 20);
    strikes.sort_by(|a, b| {
        (a - spot)
            .abs()
            .partial_cmp(&(b - spot).abs())
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    strikes.truncate(strike_cap);
    strikes.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

    let mut req_map: HashMap<i32, quantlab_core::OptionContractQuote> = HashMap::new();
    let mut next_req = 8100i32;
    for exp in &expirations {
        let Ok(exp_ymd) = exp.parse::<u32>() else {
            continue;
        };
        let exp_dt = chrono::NaiveDate::parse_from_str(exp, "%Y%m%d")
            .ok()
            .and_then(|d| d.and_hms_opt(21, 0, 0))
            .map(|dt| chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(dt, chrono::Utc));
        let expiry_ts_ns = exp_dt
            .and_then(|d| d.timestamp_nanos_opt())
            .unwrap_or_else(quantlab_core::now_ns);
        for &strike in &strikes {
            for right in [
                quantlab_core::OptionRight::Call,
                quantlab_core::OptionRight::Put,
            ] {
                let spec = quantlab_core::OptionSpec {
                    underlying: und.clone(),
                    expiry_ts_ns,
                    expiry_ymd: exp_ymd,
                    strike,
                    right,
                    exercise_style: quantlab_core::ExerciseStyle::American,
                    settlement: quantlab_core::SettlementKind::Physical,
                    multiplier,
                };
                let c = IbkrContractSpec {
                    con_id: 0,
                    symbol: und.clone(),
                    sec_type: "OPT".into(),
                    last_trade_date_or_contract_month: exp.clone(),
                    strike,
                    right: right.code().to_string(),
                    multiplier: format!("{multiplier:.0}"),
                    exchange: "SMART".into(),
                    primary_exchange: String::new(),
                    currency: if opt_cfg.currency.trim().is_empty() {
                        "USD".into()
                    } else {
                        opt_cfg.currency.trim().to_uppercase()
                    },
                    local_symbol: String::new(),
                    trading_class: String::new(),
                };
                let rid = next_req;
                next_req += 1;
                let _ = sock.req_mkt_data(rid, &c, true).await;
                req_map.insert(
                    rid,
                    quantlab_core::OptionContractQuote {
                        symbol: spec.format_compact_symbol(),
                        underlying: und.clone(),
                        expiry_ymd: exp_ymd,
                        expiry_ts_ns,
                        strike,
                        right,
                        exercise_style: spec.exercise_style,
                        settlement: spec.settlement,
                        multiplier,
                        bid: 0.0,
                        ask: 0.0,
                        bid_size: 0.0,
                        ask_size: 0.0,
                        volume: 0.0,
                        open_interest: 0.0,
                        mark_iv: 0.0,
                        greeks: None,
                    },
                );
            }
        }
    }

    let snap_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < snap_deadline && !req_map.is_empty() {
        let rem = snap_deadline.saturating_duration_since(tokio::time::Instant::now());
        match timeout(rem.min(Duration::from_millis(250)), sock.recv_event()).await {
            Ok(Ok(IbkrInboundEvent::TickPrice {
                req_id,
                tick_type,
                price,
                size,
            })) => {
                if let Some(q) = req_map.get_mut(&req_id) {
                    if price.is_finite() && price > 0.0 {
                        match tick_type {
                            1 => {
                                q.bid = price;
                                q.bid_size = size.max(q.bid_size);
                            }
                            2 => {
                                q.ask = price;
                                q.ask_size = size.max(q.ask_size);
                            }
                            4 | 9 if q.bid <= 0.0 && q.ask <= 0.0 => {
                                q.bid = price;
                                q.ask = price;
                            }
                            _ => {}
                        }
                    }
                }
            }
            Ok(Ok(_)) => {}
            _ => break,
        }
    }

    let mut contracts: Vec<quantlab_core::OptionContractQuote> = req_map.into_values().collect();
    contracts.sort_by(|a, b| {
        a.expiry_ymd
            .cmp(&b.expiry_ymd)
            .then_with(|| {
                a.strike
                    .partial_cmp(&b.strike)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| (a.right.code()).cmp(&b.right.code()))
    });

    Ok(quantlab_core::OptionChainSnapshot {
        underlying: und,
        ts_ns: quantlab_core::now_ns(),
        underlying_price: spot,
        risk_free_rate: 0.045,
        dividend_yield: 0.0,
        contracts,
    })
}

/// Fetches real historical OHLCV bars directly from IBKR TWS / IB Gateway (`REQ_HISTORICAL_DATA` = 20).
pub async fn fetch_ibkr_historical_bars(
    cfg: &IbkrConfig,
    req: &IbkrHistoricalRequest,
) -> Result<Vec<Bar>> {
    fetch_ibkr_historical_bars_paginated(cfg, req, None, None, 1, 0, |_, _, _| {}).await
}

/// Paginated multi-window IBKR historical backfill stepping backward from `end_ts_ns` down to
/// `start_ts_ns` with automatic TWS request pacing and progress callbacks.
pub async fn fetch_ibkr_historical_bars_paginated<F>(
    cfg: &IbkrConfig,
    req: &IbkrHistoricalRequest,
    start_ts_ns: Option<i64>,
    end_ts_ns: Option<i64>,
    max_pages: usize,
    pacing_ms: u64,
    mut on_progress: F,
) -> Result<Vec<Bar>>
where
    F: FnMut(usize, usize, usize),
{
    validate_ibkr_symbol_spec(&req.symbol)?;
    let mut hist_cfg = cfg.clone();
    if hist_cfg.client_id < 1000 {
        hist_cfg.client_id += 500; // Avoid colliding with an active live execution client_id
    }
    let mut sock = IbkrSocket::connect_and_handshake(&hist_cfg, Duration::from_secs(5)).await?;
    let contract = IbkrContractSpec::from_config(&req.symbol, &hist_cfg);
    let what = if req.what_to_show.trim().is_empty() {
        if contract.sec_type == "CASH" {
            "MIDPOINT"
        } else {
            "TRADES"
        }
    } else {
        req.what_to_show.trim()
    };

    let paginated = start_ts_ns.is_some() || end_ts_ns.is_some();
    let end_bound = end_ts_ns.unwrap_or_else(quantlab_core::now_ns);
    let start_bound = start_ts_ns.unwrap_or(i64::MIN);
    if paginated && start_bound > end_bound {
        bail!("IBKR historical start_ts cannot be after end_ts");
    }
    let page_cap = if paginated {
        max_pages.clamp(1, 120)
    } else {
        1
    };

    let sym_clean = req.symbol.trim().to_uppercase();
    let mut cursor_end_ns = end_bound;
    let mut all_bars: Vec<Bar> = Vec::new();

    for page_idx in 0..page_cap {
        let req_id = 9001 + (page_idx as i32);
        let end_dt_str = if paginated {
            chrono::TimeZone::timestamp_nanos(&chrono::Utc, cursor_end_ns)
                .format("%Y%m%d-%H:%M:%S")
                .to_string()
        } else {
            String::new()
        };

        sock.req_historical_data_at(
            req_id,
            &contract,
            &end_dt_str,
            req.duration_str.trim(),
            req.bar_size.trim(),
            what,
            req.use_rth,
        )
        .await?;

        let deadline = Instant::now() + Duration::from_secs(15);
        let page_bars: Vec<Bar> = loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!(
                    "Timed out waiting for IBKR historical data response for {}",
                    req.symbol
                );
            }
            let evt = timeout(rem, sock.recv_event())
                .await
                .map_err(|_| anyhow!("Timed out reading IBKR historical data stream"))??;
            match evt {
                IbkrInboundEvent::HistoricalBars {
                    req_id: rid,
                    bars: raw_bars,
                } if rid == req_id => {
                    let mut parsed = Vec::with_capacity(raw_bars.len());
                    for (date_str, open, high, low, close, volume) in raw_bars {
                        if let Some(ts_ns) = parse_ibkr_bar_timestamp_ns(&date_str) {
                            parsed.push(Bar {
                                symbol: sym_clean.clone(),
                                ts_ns,
                                open,
                                high,
                                low,
                                close,
                                volume: volume.max(0.0),
                            });
                        }
                    }
                    parsed.sort_by_key(|b| b.ts_ns);
                    break parsed;
                }
                IbkrInboundEvent::Error {
                    req_id: erid,
                    code,
                    message,
                } if !is_informational_ibkr_code(code) && (erid == req_id as i64 || erid == -1) => {
                    bail!("IBKR Historical Data error [{code}]: {message}");
                }
                _ => {}
            }
        };

        if page_bars.is_empty() {
            break;
        }
        let earliest_ts = page_bars.first().map(|b| b.ts_ns).unwrap_or(i64::MIN);
        all_bars.extend(page_bars);
        on_progress(page_idx + 1, page_cap, all_bars.len());

        if !paginated || earliest_ts <= start_bound || earliest_ts >= cursor_end_ns {
            break;
        }
        cursor_end_ns = earliest_ts.saturating_sub(1_000_000_000);
        if pacing_ms > 0 && page_idx + 1 < page_cap {
            tokio::time::sleep(Duration::from_millis(pacing_ms)).await;
        }
    }

    if paginated {
        all_bars.retain(|b| b.ts_ns >= start_bound && b.ts_ns <= end_bound);
    }
    all_bars.sort_by_key(|b| b.ts_ns);
    all_bars.dedup_by_key(|b| b.ts_ns);
    if all_bars.is_empty() {
        bail!(
            "IBKR returned 0 parseable historical bars for {}",
            req.symbol
        );
    }
    Ok(all_bars)
}

/// Streams real-time IBKR L1 & Tick-by-Tick BidAsk packets for `LiveFeedRecorder`.
pub async fn stream_ibkr_recorder_packets(
    cfg: IbkrConfig,
    symbol: String,
    tx: tokio::sync::mpsc::Sender<crate::adapters::LiveMarketPacket>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    validate_ibkr_symbol_spec(&symbol)?;
    let mut rec_cfg = cfg.clone();
    if rec_cfg.client_id < 2000 {
        rec_cfg.client_id += 700;
    }
    let mut sock = IbkrSocket::connect_and_handshake(&rec_cfg, Duration::from_secs(5)).await?;
    let _ = sock.req_market_data_type(rec_cfg.market_data_type).await;
    let contract = IbkrContractSpec::from_config(&symbol, &rec_cfg);
    let sym_clean = symbol.trim().to_uppercase();
    let mkt_req_id = 7101;
    let tbt_req_id = 7201;
    sock.req_mkt_data(mkt_req_id, &contract, false).await?;
    if rec_cfg.tick_by_tick_hft {
        let _ = sock
            .req_tick_by_tick_data(tbt_req_id, &contract, "BidAsk")
            .await;
    }

    let mut bid = 0.0_f64;
    let mut ask = 0.0_f64;
    let mut last = 0.0_f64;
    let mut bid_sz = 1.0_f64;
    let mut ask_sz = 1.0_f64;
    let mut seq = 0_i64;

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    let _ = sock.cancel_mkt_data(mkt_req_id).await;
                    if rec_cfg.tick_by_tick_hft {
                        let _ = sock.cancel_tick_by_tick_data(tbt_req_id).await;
                    }
                    break;
                }
            }
            evt_res = sock.recv_event() => {
                let evt = evt_res?;
                match evt {
                    IbkrInboundEvent::TickByTickBidAsk {
                        req_id,
                        time_epoch,
                        bid_price,
                        ask_price,
                        bid_size,
                        ask_size,
                    } if req_id == tbt_req_id => {
                        if bid_price > 0.0 && ask_price > 0.0 {
                            bid = bid_price;
                            ask = ask_price;
                            bid_sz = bid_size.max(0.0);
                            ask_sz = ask_size.max(0.0);
                            seq += 1;
                            let ts_ns = if time_epoch > 0 {
                                quantlab_core::now_ns().max(time_epoch.saturating_mul(1_000_000_000))
                            } else {
                                quantlab_core::now_ns()
                            };
                            let tk = quantlab_core::Tick {
                                symbol: sym_clean.clone(),
                                ts_ns,
                                price: if last > 0.0 { last } else { (bid + ask) * 0.5 },
                                size: 0.0,
                                bid,
                                ask,
                                bid_size: bid_sz,
                                ask_size: ask_sz,
                            };
                            if tx
                                .send(crate::adapters::LiveMarketPacket {
                                    tick: tk,
                                    orderbook: None,
                                    seq_id: Some(seq),
                                    book_update_id: None,
                                    funding_rate_bps: None,
                                    next_funding_ts_ns: None,
                                    option_chain: None,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    IbkrInboundEvent::TickPrice {
                        req_id,
                        tick_type,
                        price,
                        size,
                    } if req_id == mkt_req_id && price > 0.0 => {
                        match tick_type {
                            1 | 66 => {
                                bid = price;
                                if size > 0.0 {
                                    bid_sz = size;
                                }
                            }
                            2 | 67 => {
                                ask = price;
                                if size > 0.0 {
                                    ask_sz = size;
                                }
                            }
                            4 | 68 | 9 => {
                                last = price;
                            }
                            _ => continue,
                        }
                        let eff_px = if last > 0.0 {
                            last
                        } else if bid > 0.0 && ask > 0.0 {
                            (bid + ask) * 0.5
                        } else {
                            price
                        };
                        let eff_bid = if bid > 0.0 { bid } else { eff_px * 0.9999 };
                        let eff_ask = if ask > 0.0 { ask.max(eff_bid) } else { eff_px * 1.0001 };
                        seq += 1;
                        let tk = quantlab_core::Tick {
                            symbol: sym_clean.clone(),
                            ts_ns: quantlab_core::now_ns(),
                            price: eff_px,
                            size: size.max(0.0),
                            bid: eff_bid,
                            ask: eff_ask,
                            bid_size: bid_sz,
                            ask_size: ask_sz,
                        };
                        if tx
                            .send(crate::adapters::LiveMarketPacket {
                                tick: tk,
                                orderbook: None,
                                seq_id: Some(seq),
                                book_update_id: None,
                                funding_rate_bps: None,
                                next_funding_ts_ns: None,
                                option_chain: None,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    IbkrInboundEvent::TickSize {
                        req_id,
                        tick_type,
                        size,
                    } if req_id == mkt_req_id && size >= 0.0 => {
                        match tick_type {
                            0 | 69 => bid_sz = size,
                            3 | 70 => ask_sz = size,
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

pub fn map_ibkr_status_to_quantlab(status: &str) -> OrderStatus {
    match status {
        "PendingSubmit" | "ApiPending" => OrderStatus::PendingSubmit,
        "PreSubmitted" | "Submitted" | "PendingCancel" => OrderStatus::Accepted,
        "Filled" => OrderStatus::Filled,
        "Cancelled" | "ApiCancelled" => OrderStatus::Cancelled,
        "Inactive" => OrderStatus::RiskRejected,
        _ => OrderStatus::Accepted,
    }
}

pub fn is_informational_ibkr_code(code: i32) -> bool {
    matches!(code, 2100..=2179 | 399 | 202)
}

pub fn make_ibkr_position(
    symbol: &str,
    quantity: f64,
    avg_cost: f64,
    market_price: f64,
    unrealized_pnl: Option<f64>,
    realized_pnl: f64,
) -> Position {
    let px = if market_price > 0.0 {
        market_price
    } else {
        avg_cost
    };
    let mv = quantity * px;
    let upnl = unrealized_pnl.unwrap_or((px - avg_cost) * quantity);
    Position {
        symbol: symbol.to_uppercase(),
        quantity,
        avg_cost,
        market_price: px,
        unrealized_pnl: upnl,
        realized_pnl,
        market_value: mv,
    }
}

pub fn parse_ibkr_bar_timestamp_ns(raw: &str) -> Option<i64> {
    let t = raw.trim();
    if t.is_empty() {
        return None;
    }
    // 8-digit YYYYMMDD daily bar format from IBKR
    if t.len() == 8 && t.chars().all(|c| c.is_ascii_digit()) {
        if let Ok(d) = NaiveDate::parse_from_str(t, "%Y%m%d") {
            if let Some(dt) = d.and_hms_opt(0, 0, 0) {
                return Utc.from_utc_datetime(&dt).timestamp_nanos_opt();
            }
        }
    }
    // Unix epoch seconds when formatDate = 2
    if let Ok(epoch_sec) = t.parse::<i64>() {
        return Some(epoch_sec.saturating_mul(1_000_000_000));
    }
    // "YYYYMMDD  HH:MM:SS" or "YYYYMMDD HH:MM:SS US/Eastern"
    let token_part: String = t.split_whitespace().take(2).collect::<Vec<_>>().join(" ");
    if let Ok(ndt) = NaiveDateTime::parse_from_str(&token_part, "%Y%m%d %H:%M:%S") {
        return Utc.from_utc_datetime(&ndt).timestamp_nanos_opt();
    }
    parse_timestamp_ns(t)
}

async fn write_raw_frame(stream: &mut TcpStream, fields: &[String]) -> Result<()> {
    let total_bytes: usize = fields.iter().map(|s| s.len() + 1).sum();
    let mut buf = Vec::with_capacity(4 + total_bytes);
    buf.extend_from_slice(&(total_bytes as u32).to_be_bytes());
    for f in fields {
        buf.extend_from_slice(f.as_bytes());
        buf.push(0);
    }
    stream
        .write_all(&buf)
        .await
        .context("IBKR TCP socket write failed")
}

async fn read_raw_frame(stream: &mut TcpStream) -> Result<Vec<String>> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .context("IBKR TCP socket closed by peer")?;
    let frame_len = u32::from_be_bytes(len_buf) as usize;
    if frame_len == 0 {
        return Ok(Vec::new());
    }
    if frame_len > 16 * 1024 * 1024 {
        bail!("IBKR frame length {frame_len} exceeds 16 MiB safety cap");
    }
    let mut payload = vec![0u8; frame_len];
    stream
        .read_exact(&mut payload)
        .await
        .context("Incomplete IBKR TCP frame")?;

    if payload.last() == Some(&0) {
        payload.pop();
    }
    let fields = payload
        .split(|&b| b == 0)
        .map(|slice| String::from_utf8_lossy(slice).into_owned())
        .collect();
    Ok(fields)
}

pub fn decode_ibkr_frame(fields: &[String], _server_version: i32) -> Option<IbkrInboundEvent> {
    let msg_id: i32 = fields.first()?.parse().ok()?;
    let get = |idx: usize| -> &str { fields.get(idx).map(|s| s.as_str()).unwrap_or("") };
    let get_i32 = |idx: usize| -> i32 { get(idx).parse().unwrap_or(0) };
    let get_i64 = |idx: usize| -> i64 { get(idx).parse().unwrap_or(0) };
    let get_f64 = |idx: usize| -> f64 { get(idx).parse().unwrap_or(0.0) };
    let get_opt_f64 = |idx: usize| -> Option<f64> {
        let s = get(idx);
        if s.is_empty() {
            None
        } else {
            s.parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v < 1e300)
        }
    };

    Some(match msg_id {
        // TICK_PRICE: [1, ver, reqId, tickType, price, size, attribMask]
        1 => IbkrInboundEvent::TickPrice {
            req_id: get_i32(2),
            tick_type: get_i32(3),
            price: get_f64(4),
            size: get_f64(5),
        },
        // TICK_SIZE: [2, ver, reqId, tickType, size]
        2 => IbkrInboundEvent::TickSize {
            req_id: get_i32(2),
            tick_type: get_i32(3),
            size: get_f64(4),
        },
        // ORDER_STATUS (v157+ has NO version field):
        // [3, orderId, status, filled, remaining, avgFillPrice, permId, parentId, lastFillPrice, clientId, whyHeld, mktCapPrice]
        3 => IbkrInboundEvent::OrderStatus {
            order_id: get_i64(1),
            status: get(2).to_string(),
            filled: get_f64(3),
            remaining: get_f64(4),
            avg_fill_price: get_f64(5),
            perm_id: get_i64(6),
            parent_id: get_i64(7),
            last_fill_price: get_f64(8),
            client_id: get_i32(9),
        },
        // ERR_MSG: [4, ver, reqId, errorCode, errorString, ...]
        4 => IbkrInboundEvent::Error {
            req_id: get_i64(2),
            code: get_i32(3),
            message: get(4).to_string(),
        },
        // OPEN_ORDER (v157+ has NO version field):
        // [5, orderId, conId, symbol, secType, lastTradeDate, strike, right, multiplier, exchange, currency, localSymbol, tradingClass, action, totalQuantity, orderType, lmtPrice, auxPrice, tif, ocaGroup, account, openClose, origin, orderRef, clientId, permId, ...]
        5 => IbkrInboundEvent::OpenOrder(IbkrOpenOrderSummary {
            order_id: get_i64(1),
            symbol: get(3).to_string(),
            sec_type: get(4).to_string(),
            action: get(13).to_string(),
            quantity: get_f64(14),
            order_type: get(15).to_string(),
            limit_price: get_opt_f64(16),
            aux_price: get_opt_f64(17),
            account: get(20).to_string(),
            order_ref: get(23).to_string(),
            client_id: get_i32(24),
            perm_id: get_i64(25),
            status: "Submitted".into(),
        }),
        // ACCT_VALUE: [6, ver, key, val, cur, accountName]
        6 => IbkrInboundEvent::AccountValue {
            key: get(2).to_string(),
            value: get(3).to_string(),
            currency: get(4).to_string(),
            account: get(5).to_string(),
        },
        // PORTFOLIO_VALUE: [7, ver, conId, symbol, secType, lastTradeDate, strike, right, multiplier, primaryExchange, currency, localSymbol, tradingClass, position, marketPrice, marketValue, averageCost, unrealizedPNL, realizedPNL, accountName]
        7 => IbkrInboundEvent::PortfolioValue {
            symbol: get(3).to_string(),
            sec_type: get(4).to_string(),
            currency: get(10).to_string(),
            position: get_f64(13),
            market_price: get_f64(14),
            market_value: get_f64(15),
            avg_cost: get_f64(16),
            unrealized_pnl: get_f64(17),
            realized_pnl: get_f64(18),
            account: get(19).to_string(),
        },
        // NEXT_VALID_ID: [9, ver, orderId]
        9 => IbkrInboundEvent::NextValidId(get_i64(2)),
        // EXECUTION_DATA (v157+ has NO version field):
        // [11, reqId, orderId, conId, symbol, secType, lastTradeDate, strike, right, multiplier, exchange, currency, localSymbol, tradingClass, execId, timeStr, acctNumber, exExchange, side, shares, price, permId, clientId, liquidation, cumQty, avgPrice, orderRef, ...]
        11 => IbkrInboundEvent::ExecutionData {
            req_id: get_i32(1),
            order_id: get_i64(2),
            symbol: get(4).to_string(),
            sec_type: get(5).to_string(),
            currency: get(11).to_string(),
            exec_id: get(14).to_string(),
            time_str: get(15).to_string(),
            account: get(16).to_string(),
            side: get(18).to_string(),
            shares: get_f64(19),
            price: get_f64(20),
            perm_id: get_i64(21),
            client_id: get_i32(22),
            cum_qty: get_f64(24),
            avg_price: get_f64(25),
            order_ref: get(26).to_string(),
        },
        // MANAGED_ACCOUNTS: [15, ver, accountsList]
        15 => {
            let accts = get(2)
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            IbkrInboundEvent::ManagedAccounts(accts)
        }
        // HISTORICAL_DATA (v157+ has NO version field):
        // [17, reqId, startDateStr, endDateStr, numBars, (date, open, high, low, close, volume, average, barCount) * numBars]
        17 => {
            let req_id = get_i32(1);
            let num_bars = get_i32(4).max(0) as usize;
            let mut bars = Vec::with_capacity(num_bars);
            let mut cursor = 5usize;
            for _ in 0..num_bars {
                if cursor + 7 >= fields.len() {
                    break;
                }
                let date = get(cursor).to_string();
                let open = get_f64(cursor + 1);
                let high = get_f64(cursor + 2);
                let low = get_f64(cursor + 3);
                let close = get_f64(cursor + 4);
                let volume = get_f64(cursor + 5);
                bars.push((date, open, high, low, close, volume));
                cursor += 8;
            }
            IbkrInboundEvent::HistoricalBars { req_id, bars }
        }
        53 => IbkrInboundEvent::OpenOrderEnd,
        54 => IbkrInboundEvent::AccountDownloadEnd {
            account: get(2).to_string(),
        },
        55 => IbkrInboundEvent::ExecutionDataEnd { req_id: get_i32(2) },
        58 => IbkrInboundEvent::MarketDataType {
            req_id: get_i32(2),
            data_type: get_i32(3),
        },
        // COMMISSION_REPORT: [59, ver, execId, commission, currency, realizedPNL, yield, yieldRedemptionDate]
        59 => IbkrInboundEvent::CommissionReport {
            exec_id: get(2).to_string(),
            commission: get_f64(3),
            currency: get(4).to_string(),
            realized_pnl: {
                let v = get_f64(5);
                if v.abs() > 1e100 {
                    0.0
                } else {
                    v
                }
            },
        },
        // POSITION: [61, ver, account, conId, symbol, secType, lastTradeDate, strike, right, multiplier, exchange, currency, localSymbol, tradingClass, position, avgCost]
        61 => IbkrInboundEvent::Position(IbkrPositionSummary {
            account: get(2).to_string(),
            symbol: get(4).to_string(),
            sec_type: get(5).to_string(),
            currency: get(11).to_string(),
            quantity: get_f64(14),
            avg_cost: get_f64(15),
        }),
        62 => IbkrInboundEvent::PositionEnd,
        // TICK_BY_TICK (v137+): [99, reqId, tickType, time, ...]
        // tickType == 3 (BidAsk): [99, reqId, 3, time, bidPrice, askPrice, bidSize, askSize, mask]
        99 => {
            let req_id = get_i32(1);
            let tick_type = get_i32(2);
            if tick_type == 3 {
                IbkrInboundEvent::TickByTickBidAsk {
                    req_id,
                    time_epoch: get_i64(3),
                    bid_price: get_f64(4),
                    ask_price: get_f64(5),
                    bid_size: get_f64(6),
                    ask_size: get_f64(7),
                }
            } else {
                IbkrInboundEvent::Unknown { msg_id }
            }
        }
        75 => {
            let req_id = get_i32(1);
            let exchange = get(2).to_string();
            let underlying_con_id = get_i32(3);
            let trading_class = get(4).to_string();
            let multiplier = get(5).parse::<f64>().unwrap_or(100.0).max(1.0);
            let exp_count = get_i32(6).max(0) as usize;
            let mut idx = 7usize;
            let mut expirations = Vec::with_capacity(exp_count.min(64));
            for _ in 0..exp_count {
                if idx >= fields.len() {
                    break;
                }
                expirations.push(get(idx).to_string());
                idx += 1;
            }
            let strike_count = get_i32(idx).max(0) as usize;
            idx += 1;
            let mut strikes = Vec::with_capacity(strike_count.min(256));
            for _ in 0..strike_count {
                if idx >= fields.len() {
                    break;
                }
                let sk = get_f64(idx);
                if sk.is_finite() && sk > 0.0 {
                    strikes.push(sk);
                }
                idx += 1;
            }
            IbkrInboundEvent::SecurityDefinitionOptionParameter {
                req_id,
                exchange,
                underlying_con_id,
                trading_class,
                multiplier,
                expirations,
                strikes,
            }
        }
        76 => IbkrInboundEvent::SecurityDefinitionOptionParameterEnd { req_id: get_i32(1) },
        _ => IbkrInboundEvent::Unknown { msg_id },
    })
}

fn format_ib_float(v: f64) -> String {
    if !v.is_finite() {
        return String::new();
    }
    if (v - v.round()).abs() < 1e-11 {
        format!("{}", v.round() as i64)
    } else {
        format!("{v}")
    }
}

fn bool_str(b: bool) -> String {
    if b {
        "1".into()
    } else {
        "0".into()
    }
}

pub fn now_order_ts_ns() -> i64 {
    now_ns()
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;

    #[test]
    fn resolves_composite_and_per_symbol_override_contracts_in_one_session() {
        let mut cfg = IbkrConfig::default();
        cfg.contracts.insert(
            "NQ_FRONT".into(),
            IbkrContractOverride {
                symbol: Some("NQ".into()),
                sec_type: Some("FUT".into()),
                exchange: Some("CME".into()),
                currency: Some("USD".into()),
                contract_month: Some("202606".into()),
                multiplier: Some("20".into()),
                ..Default::default()
            },
        );

        // 1. Default global STK fallback
        let aapl = IbkrContractSpec::from_config("AAPL", &cfg);
        assert_eq!(aapl.symbol, "AAPL");
        assert_eq!(aapl.sec_type, "STK");
        assert_eq!(aapl.exchange, "SMART");
        assert_eq!(aapl.currency, "USD");

        // 2. Composite futures shorthand: ESM6@CME/FUT -> symbol=ES, local_symbol=ESM6
        let es = IbkrContractSpec::from_config("ESM6@CME/FUT", &cfg);
        assert_eq!(es.symbol, "ES");
        assert_eq!(es.local_symbol, "ESM6");
        assert_eq!(es.sec_type, "FUT");
        assert_eq!(es.exchange, "CME");
        assert_eq!(es.currency, "USD");

        // 3. Composite futures with explicit contract month: ES@CME/FUT/202609
        let es_sep = IbkrContractSpec::from_config("ES@CME/FUT/202609", &cfg);
        assert_eq!(es_sep.symbol, "ES");
        assert_eq!(es_sep.sec_type, "FUT");
        assert_eq!(es_sep.exchange, "CME");
        assert_eq!(es_sep.last_trade_date_or_contract_month, "202609");

        // 4. Composite Forex dot notation: EUR.USD@IDEALPRO/CASH
        let fx = IbkrContractSpec::from_config("EUR.USD@IDEALPRO/CASH", &cfg);
        assert_eq!(fx.symbol, "EUR");
        assert_eq!(fx.currency, "USD");
        assert_eq!(fx.sec_type, "CASH");
        assert_eq!(fx.exchange, "IDEALPRO");

        // 5. Explicit per-symbol override map entry
        let nq = IbkrContractSpec::from_config("nq_front", &cfg);
        assert_eq!(nq.symbol, "NQ");
        assert_eq!(nq.sec_type, "FUT");
        assert_eq!(nq.exchange, "CME");
        assert_eq!(nq.last_trade_date_or_contract_month, "202606");
        assert_eq!(nq.multiplier, "20");
    }

    #[test]
    fn blocks_non_loopback_ibkr_hosts_and_invalid_market_symbols() {
        assert!(is_allowed_ibkr_host("127.0.0.1"));
        assert!(is_allowed_ibkr_host("localhost"));
        assert!(is_allowed_ibkr_host("::1"));
        assert!(is_allowed_ibkr_host("[::1]"));
        assert!(!is_allowed_ibkr_host("10.0.0.42"));
        assert!(!is_allowed_ibkr_host("169.254.169.254"));
        assert!(!is_allowed_ibkr_host("evil.example.com"));

        let mut bad_cfg = IbkrConfig::default();
        bad_cfg.host = "192.168.1.99".into();
        let err = validate_pre_connect_safety(&bad_cfg).unwrap_err();
        assert!(err.to_string().contains("QUANTLAB_ALLOWED_IBKR_HOSTS"));

        assert_eq!(
            crate::adapters::validate_market_symbol("btc-usdt").unwrap(),
            "BTC-USDT"
        );
        assert!(crate::adapters::validate_market_symbol("btcusdt?streams=evil").is_err());
        assert!(crate::adapters::validate_market_symbol("../etc/passwd").is_err());
        assert!(crate::adapters::validate_market_symbol("-bad").is_err());
        assert!(validate_ibkr_symbol_spec("ESM6@CME/FUT").is_ok());
        assert!(validate_ibkr_symbol_spec("AAPL?x=1").is_err());
    }
}
