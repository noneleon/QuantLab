use chrono::{DateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// UTC timestamp in nanoseconds since Unix epoch.
pub type TimestampNs = i64;

pub fn now_ns() -> TimestampNs {
    Utc::now().timestamp_nanos_opt().unwrap_or(0)
}

pub fn millis_to_ns(ms: i64) -> TimestampNs {
    ms.saturating_mul(1_000_000)
}

pub fn ns_to_millis(ns: TimestampNs) -> i64 {
    ns / 1_000_000
}

pub fn ns_to_secs(ns: TimestampNs) -> i64 {
    ns / 1_000_000_000
}

pub fn ns_to_iso(ns: TimestampNs) -> String {
    Utc.timestamp_nanos(ns).to_rfc3339()
}

pub fn parse_timestamp_ns(raw: &str) -> Option<TimestampNs> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(num) = trimmed.parse::<i64>() {
        return Some(match num.abs() {
            0..=99_999_999_999 => num.saturating_mul(1_000_000_000),
            100_000_000_000..=99_999_999_999_999 => num.saturating_mul(1_000_000),
            100_000_000_000_000..=99_999_999_999_999_999 => num.saturating_mul(1_000),
            _ => num,
        });
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return dt.timestamp_nanos_opt();
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y-%m-%d",
        "%Y/%m/%d",
    ] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Utc.from_utc_datetime(&naive).timestamp_nanos_opt();
        }
        if let Ok(date) = chrono::NaiveDate::parse_from_str(trimmed, fmt) {
            if let Some(naive) = date.and_hms_opt(0, 0, 0) {
                return Utc.from_utc_datetime(&naive).timestamp_nanos_opt();
            }
        }
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum Resolution {
    Tick,
    Second,
    #[default]
    Minute,
    Hour,
    Daily,
}

impl Resolution {
    /// Bar consolidation period in seconds for bar-driven resolutions, or `None` for `Tick`.
    pub fn bar_period_secs(self) -> Option<i64> {
        match self {
            Resolution::Tick => None,
            Resolution::Second => Some(1),
            Resolution::Minute => Some(60),
            Resolution::Hour => Some(3_600),
            Resolution::Daily => Some(86_400),
        }
    }

    /// Matching IBKR `(duration_str, bar_size)` for live indicator warm-up at this resolution.
    pub fn ibkr_warmup_spec(self) -> Option<(&'static str, &'static str)> {
        match self {
            Resolution::Tick => None,
            Resolution::Second => Some(("1800 S", "1 secs")),
            Resolution::Minute => Some(("2 D", "1 min")),
            Resolution::Hour => Some(("1 M", "1 hour")),
            Resolution::Daily => Some(("1 Y", "1 day")),
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "tick" | "ticks" => Some(Self::Tick),
            "s" | "sec" | "second" | "seconds" | "1s" => Some(Self::Second),
            "m" | "min" | "minute" | "minutes" | "1m" => Some(Self::Minute),
            "h" | "hr" | "hour" | "hours" | "1h" => Some(Self::Hour),
            "d" | "day" | "daily" | "1d" => Some(Self::Daily),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum AssetClass {
    #[default]
    Equity,
    Crypto,
    Futures,
    Forex,
    OptionContract,
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum DataProvenance {
    #[default]
    RealHistorical,
    LiveRecorded,
    Synthetic,
    Sample,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Bar {
    pub symbol: String,
    pub ts_ns: TimestampNs,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tick {
    pub symbol: String,
    pub ts_ns: TimestampNs,
    pub price: f64,
    pub size: f64,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookLevel {
    pub price: f64,
    pub size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderBookSnapshot {
    pub symbol: String,
    pub ts_ns: TimestampNs,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MarketEvent {
    Bar(Bar),
    Tick(Tick),
    OrderBook(OrderBookSnapshot),
    OptionChain(std::sync::Arc<crate::options::OptionChainSnapshot>),
    TradingHalt {
        symbol: String,
        ts_ns: TimestampNs,
        halted: bool,
        #[serde(default)]
        reason: String,
    },
}

impl MarketEvent {
    pub fn symbol(&self) -> &str {
        match self {
            MarketEvent::Bar(b) => &b.symbol,
            MarketEvent::Tick(t) => &t.symbol,
            MarketEvent::OrderBook(ob) => &ob.symbol,
            MarketEvent::OptionChain(ch) => &ch.underlying,
            MarketEvent::TradingHalt { symbol, .. } => symbol,
        }
    }

    pub fn ts_ns(&self) -> TimestampNs {
        match self {
            MarketEvent::Bar(b) => b.ts_ns,
            MarketEvent::Tick(t) => t.ts_ns,
            MarketEvent::OrderBook(ob) => ob.ts_ns,
            MarketEvent::OptionChain(ch) => ch.ts_ns,
            MarketEvent::TradingHalt { ts_ns, .. } => *ts_ns,
        }
    }

    pub fn last_price(&self) -> f64 {
        match self {
            MarketEvent::Bar(b) => b.close,
            MarketEvent::Tick(t) => t.price,
            MarketEvent::OrderBook(ob) => {
                let bid = ob.bids.first().map(|l| l.price).unwrap_or(0.0);
                let ask = ob.asks.first().map(|l| l.price).unwrap_or(bid);
                if bid > 0.0 && ask > 0.0 {
                    (bid + ask) * 0.5
                } else {
                    bid.max(ask)
                }
            }
            MarketEvent::OptionChain(ch) => ch.underlying_price,
            MarketEvent::TradingHalt { .. } => 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    Market,
    Limit,
    Stop,
    StopLimit,
    TrailingStop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum TimeInForce {
    #[default]
    Gtc,
    Ioc,
    Fok,
    Day,
    /// At-the-Opening auction (`Market + Opg => MOO`, `Limit + Opg => LOO`).
    Opg,
    /// At-the-Close auction (`Market + Cls => MOC`, `Limit + Cls => LOC`).
    Cls,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    New,
    RiskRejected,
    PendingSubmit,
    Accepted,
    PartiallyFilled,
    Filled,
    Cancelled,
    Expired,
}

impl OrderStatus {
    pub fn is_open(self) -> bool {
        matches!(
            self,
            OrderStatus::New
                | OrderStatus::PendingSubmit
                | OrderStatus::Accepted
                | OrderStatus::PartiallyFilled
        )
    }
}

/// Execution style for cross-exchange `venue = "SMART"` order routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SmartRoutingStyle {
    #[default]
    AggressiveSweep,
    PassiveMakerFirst,
}

impl SmartRoutingStyle {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "passive" | "passive_maker" | "passive_maker_first" | "maker" | "post_only" => {
                Self::PassiveMakerFirst
            }
            _ => Self::AggressiveSweep,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    #[serde(default)]
    pub client_order_id: Option<String>,
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: f64,
    #[serde(default)]
    pub limit_price: Option<f64>,
    #[serde(default)]
    pub stop_price: Option<f64>,
    #[serde(default)]
    pub trailing_amount: Option<f64>,
    #[serde(default)]
    pub trailing_pct: Option<f64>,
    #[serde(default)]
    pub take_profit: Option<f64>,
    #[serde(default)]
    pub stop_loss: Option<f64>,
    #[serde(default)]
    pub oco_group: Option<String>,
    #[serde(default)]
    pub time_in_force: TimeInForce,
    #[serde(default)]
    pub post_only: bool,
    #[serde(default)]
    pub td_mode: Option<String>,
    #[serde(default)]
    pub display_qty: Option<f64>,
    #[serde(default)]
    pub parent_algo_id: Option<String>,
    #[serde(default)]
    pub extended_hours: bool,
    /// Optional venue alias/qualifier for multi-venue execution routing (e.g. `binance_futures`).
    #[serde(default)]
    pub venue: Option<String>,
    /// Execution style when `venue` is `"SMART"` (`AggressiveSweep` vs `PassiveMakerFirst`).
    #[serde(default)]
    pub smart_routing_style: SmartRoutingStyle,
    #[serde(default)]
    pub tag: String,
}

/// Splits a venue-qualified symbol (`BTCUSDT@BINANCE_PERP`) into `("BTCUSDT", Some("BINANCE_PERP"))`.
pub fn parse_qualified_symbol(raw: &str) -> (String, Option<String>) {
    let trimmed = raw.trim();
    if let Some((sym, venue)) = trimmed.split_once('@') {
        let s = sym.trim().to_uppercase();
        let v = venue.trim().to_lowercase();
        if !s.is_empty() && !v.is_empty() {
            return (s, Some(v));
        }
    }
    (trimmed.to_uppercase(), None)
}

impl OrderRequest {
    pub fn simple(symbol: String, side: OrderSide, order_type: OrderType, quantity: f64) -> Self {
        let (clean_sym, parsed_venue) = parse_qualified_symbol(&symbol);
        Self {
            client_order_id: None,
            symbol: clean_sym,
            side,
            order_type,
            quantity,
            limit_price: None,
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
            parent_algo_id: None,
            extended_hours: false,
            venue: parsed_venue,
            smart_routing_style: SmartRoutingStyle::AggressiveSweep,
            tag: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub id: String,
    pub client_order_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: f64,
    pub filled_qty: f64,
    pub avg_fill_price: f64,
    pub limit_price: Option<f64>,
    pub stop_price: Option<f64>,
    #[serde(default)]
    pub trailing_amount: Option<f64>,
    #[serde(default)]
    pub trailing_pct: Option<f64>,
    #[serde(default)]
    pub take_profit: Option<f64>,
    #[serde(default)]
    pub stop_loss: Option<f64>,
    #[serde(default)]
    pub oco_group: Option<String>,
    pub time_in_force: TimeInForce,
    #[serde(default)]
    pub post_only: bool,
    #[serde(default)]
    pub queue_ahead_qty: f64,
    #[serde(default)]
    pub effective_ts_ns: TimestampNs,
    #[serde(default)]
    pub pending_cancel_ts_ns: Option<TimestampNs>,
    #[serde(default)]
    pub parent_algo_id: Option<String>,
    #[serde(default)]
    pub extended_hours: bool,
    pub status: OrderStatus,
    pub fee: f64,
    pub slippage: f64,
    pub created_ts_ns: TimestampNs,
    pub updated_ts_ns: TimestampNs,
    pub reject_reason: Option<String>,
    pub tag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fill {
    pub fill_id: String,
    pub order_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub quantity: f64,
    pub price: f64,
    pub fee: f64,
    pub slippage: f64,
    pub ts_ns: TimestampNs,
    pub realized_pnl: f64,
    #[serde(default)]
    pub is_maker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub symbol: String,
    pub quantity: f64,
    pub avg_cost: f64,
    pub market_price: f64,
    pub unrealized_pnl: f64,
    pub realized_pnl: f64,
    pub market_value: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PortfolioSnapshot {
    pub ts_ns: TimestampNs,
    pub cash: f64,
    pub equity: f64,
    pub holdings_value: f64,
    pub unrealized_pnl: f64,
    pub realized_pnl: f64,
    pub total_fees: f64,
    pub positions: BTreeMap<String, Position>,
    #[serde(default)]
    pub initial_margin_req: f64,
    #[serde(default)]
    pub maintenance_margin_req: f64,
    #[serde(default)]
    pub free_margin: f64,
    #[serde(default)]
    pub margin_call: bool,
    #[serde(default)]
    pub total_carry_cost: f64,
    #[serde(default)]
    pub total_dividend_cash: f64,
    #[serde(default)]
    pub total_funding_cash: f64,
    #[serde(default = "default_base_currency")]
    pub base_currency: String,
    #[serde(default)]
    pub cash_balances: BTreeMap<String, f64>,
    #[serde(default)]
    pub portfolio_greeks: crate::options::PortfolioGreeks,
    #[serde(default)]
    pub stress_margin_req: f64,
    /// Pending T+1 unsettled equity sale proceeds included in `cash` (in base currency).
    #[serde(default)]
    pub unsettled_cash: f64,
    /// Rolling 5-business-day US equity/option day trades executed in `AccountType::Margin`.
    #[serde(default)]
    pub day_trades_5d: u32,
    /// True when a margin account under $25,000 has triggered FINRA PDT restrictions.
    #[serde(default)]
    pub pdt_flagged: bool,
    /// True when overnight equity exposure exceeds Reg-T 2x maintenance limit at RTH close.
    #[serde(default)]
    pub reg_t_margin_call: bool,
    /// Accrued net dividend receivable pending Pay-Date settlement (in base currency, included in `equity`).
    #[serde(default)]
    pub dividend_receivable: f64,
    #[serde(default)]
    pub short_term_realized_gains: f64,
    #[serde(default)]
    pub long_term_realized_gains: f64,
    #[serde(default)]
    pub disallowed_wash_sale_loss: f64,
    #[serde(default)]
    pub tax_lot_method: TaxLotMethod,
    #[serde(default)]
    pub var_95_pct: f64,
    #[serde(default)]
    pub var_99_pct: f64,
    #[serde(default)]
    pub cvar_99_pct: f64,
    #[serde(default)]
    pub portfolio_beta: f64,
    #[serde(default)]
    pub margin_model: MarginModel,
    /// Haircut-adjusted account equity available as margin collateral (equals `equity` in `RegTStandard` without haircuts).
    #[serde(default)]
    pub effective_collateral: f64,
    /// `100.0 * initial_margin_req / effective_collateral` (0.0 when no margin requirement).
    #[serde(default)]
    pub margin_utilization_pct: f64,
    /// Percentage drop in collateral/portfolio value remaining before maintenance margin liquidation (`100.0` when unleveraged).
    #[serde(default)]
    pub liquidation_distance_pct: f64,
    /// Per-symbol open tax-lot unrealized ST/LT gain bps and 30-day wash-sale restriction flags.
    #[serde(default)]
    pub tax_lot_summaries: BTreeMap<String, SymbolTaxLotSummary>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SymbolTaxLotSummary {
    pub unrealized_st_gain_bps: f64,
    pub unrealized_lt_gain_bps: f64,
    pub wash_sale_restricted: bool,
}

/// Cross-asset margining & collateral valuation methodology.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MarginModel {
    #[default]
    RegTStandard,
    PortfolioMarginTims,
    CryptoUnifiedCrossMargin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FeeModel {
    #[default]
    Standard,
    UsEquityReg,
    ChinaAShare,
    HkexEquity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TaxLotMethod {
    #[default]
    AverageCost,
    Fifo,
    Lifo,
    Hifo,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaxLot {
    pub lot_id: u64,
    pub open_ts_ns: TimestampNs,
    pub holding_period_start_ts_ns: TimestampNs,
    pub quantity: f64,
    pub unit_cost: f64,
    pub unit_cost_base: f64,
    pub open_fee: f64,
    #[serde(default)]
    pub wash_sale_basis_adj: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum BrokeragePreset {
    #[default]
    Custom,
    InteractiveBrokers,
    BinanceSpot,
    BinanceFutures,
    ZeroCommission,
    HftMakerRebate,
    UsEquityZeroCommReg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum AccountType {
    #[default]
    Margin,
    Cash,
}

/// Controls when orders submitted from a bar event are eligible to fill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum BarFillMode {
    /// Causal default: orders placed on bar N fill on bar N+1 open (zero look-ahead bias).
    #[default]
    NextBarOpen,
    /// Explicit closing-auction simulation: marketable orders on bar N may fill at bar N close.
    SameBarClose,
}

/// Historical price & lookback adjustment mode across corporate actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DataNormalizationMode {
    #[default]
    Raw,
    SplitAdjusted,
    Adjusted,
    TotalReturn,
}

/// Order execution market-impact / slippage model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum SlippageModel {
    #[default]
    FixedBps,
    /// Almgren-Chriss inspired temporary market impact: `eta * sigma_bar * sqrt(Q / ADV)`,
    /// with optional per-bar volume participation cap for partial fills.
    SquareRootAdv {
        #[serde(default = "default_impact_coeff")]
        impact_coeff: f64,
        #[serde(default = "default_adv_lookback")]
        adv_lookback_bars: usize,
        #[serde(default)]
        max_bar_participation_pct: Option<f64>,
    },
}

fn default_impact_coeff() -> f64 {
    0.5
}
fn default_adv_lookback() -> usize {
    20
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ExecutionConfig {
    pub initial_cash: f64,
    #[serde(default = "default_base_currency")]
    pub base_currency: String,
    pub fee_bps: f64,
    pub maker_fee_bps: Option<f64>,
    pub taker_fee_bps: Option<f64>,
    pub min_fee: f64,
    pub slippage_bps: f64,
    pub spread_bps: f64,
    pub allow_short: bool,
    pub max_leverage: f64,
    pub brokerage_preset: BrokeragePreset,
    pub account_type: AccountType,
    pub bar_fill_mode: BarFillMode,
    #[serde(default)]
    pub data_normalization: DataNormalizationMode,
    #[serde(default)]
    pub slippage_model: SlippageModel,
    pub warmup_bars: usize,
    /// Simulated gateway/exchange round-trip order-entry & cancel latency in microseconds.
    pub simulated_latency_us: u64,
    /// When true, passive limit orders track FIFO queue volume ahead at best bid/ask on touch.
    pub queue_position_model: bool,
    /// When true, cross-validates L2 book size drops against co-replayed Tick trade volume so
    /// pure quote-cancellation flicker does not falsely drain queue_ahead_qty.
    #[serde(default)]
    pub strict_trade_queue_depletion: bool,
    /// Fraction [0.0..1.0] of un-traded L2 cancellations assumed to occur ahead of our resting order.
    #[serde(default = "default_cancel_queue_ratio")]
    pub cancel_queue_position_ratio: f64,
    /// Additional adverse-selection price penalty (in bps) applied to simulated passive maker fills.
    #[serde(default)]
    pub maker_adverse_selection_bps: f64,
    /// Annualized debit interest rate accrued daily on borrowed margin cash (e.g., `0.06` = 6%/yr).
    #[serde(default)]
    pub annual_margin_rate: f64,
    /// Annualized stock-loan fee rate accrued daily on open short notional (e.g., `0.015` = 1.5%/yr).
    #[serde(default)]
    pub annual_short_borrow_rate: f64,
    /// Default annualized stock-borrow fee rate in basis points accrued daily on open short positions
    /// (e.g. `150.0` = 1.50%/yr; takes precedence over `annual_short_borrow_rate` when `> 0.0`,
    /// overridden per symbol by `SymbolProperties::short_borrow_bps_ann` / `short_borrow_apr`).
    #[serde(default)]
    pub default_short_borrow_bps_ann: f64,
    /// Automatically sweep foreign-currency cash deficits against `base_currency`
    /// (always enforced in `AccountType::Cash`; optional in `AccountType::Margin`).
    #[serde(default)]
    pub auto_fx_sweep: bool,
    /// FX conversion friction in basis points applied during `auto_fx_sweep` (default `2.0`).
    #[serde(default = "default_fx_spread_bps")]
    pub fx_spread_bps: f64,
    /// Annualized borrow interest rate in basis points accrued daily on negative non-base
    /// currency debit balances in `AccountType::Margin` (default `0.0`).
    #[serde(default)]
    pub fx_borrow_apr_bps: f64,
    /// Enables US equity Pre-Market (`04:00-09:30 ET`) and Post-Market (`16:00-20:00 ET`) limit execution.
    #[serde(default)]
    pub allow_extended_hours: bool,
    /// Enables US equity T+1 settlement queue on `AccountType::Cash`.
    #[serde(default)]
    pub enforce_t1_settlement: bool,
    /// Allows buying equities with unsettled T+1 proceeds in cash accounts (subject to GFV guard).
    #[serde(default = "default_true")]
    pub allow_unsettled_buys: bool,
    /// Blocks same-day liquidation of lots purchased with unsettled T+1 proceeds (`[GFV_GUARD]`).
    #[serde(default)]
    pub enforce_gfv_block: bool,
    /// Enforces FINRA Pattern Day Trader (`PDT`) limits for margin accounts under `$25,000`.
    #[serde(default)]
    pub enforce_pdt: bool,
    /// Enforces Reg-T 2x overnight maintenance checks at RTH close (allowing up to 4x intraday DTBP).
    #[serde(default)]
    pub enforce_reg_t_eod: bool,
    /// Enforces SEC Rule 201 Short-Sale Restriction (SSR) uptick rule after a -10% intraday drop.
    #[serde(default)]
    pub enforce_ssr: bool,
    /// Enables US equity sell-side SEC Section 31 + FINRA TAF regulatory fees and optional per-share commission.
    #[serde(default)]
    pub enable_us_reg_fees: bool,
    /// Optional per-share equity commission (USD/share) when `enable_us_reg_fees` is active.
    #[serde(default)]
    pub commission_per_share: f64,
    /// SEC Section 31 fee rate per $1,000,000 of sell principal (rounded up to the nearest cent).
    #[serde(default = "default_sec_fee_rate")]
    pub sec_fee_rate_per_million: f64,
    /// FINRA Trading Activity Fee (TAF) per share sold (USD/share).
    #[serde(default = "default_taf_fee_per_share")]
    pub taf_fee_per_share: f64,
    /// Per-trade cap for FINRA TAF sell fee (USD).
    #[serde(default = "default_taf_fee_cap")]
    pub taf_fee_cap_usd: f64,
    /// Optional exchange fee model (`Standard`, `UsEquityReg`, `ChinaAShare`, `HkexEquity`).
    #[serde(default)]
    pub fee_model: FeeModel,
    /// Optional China A-Share sell-side stamp duty rate in bps (default `5.0`).
    #[serde(default = "default_ashare_stamp_bps")]
    pub china_ashare_stamp_duty_bps: f64,
    /// Optional exchange calendar override (`Nyse`, `Hkex`, `SseSzse`, `Lse`, `Tse`, etc.).
    #[serde(default)]
    pub exchange_calendar: Option<crate::calendar::ExchangeCalendar>,
    /// Cost-basis accounting method (`AverageCost`, `Fifo`, `Lifo`, `Hifo`).
    #[serde(default)]
    pub tax_lot_method: TaxLotMethod,
    /// Enables IRS 30-day Wash-Sale loss disallowance & basis carryforward into replacement lots.
    #[serde(default)]
    pub enable_wash_sale_tracking: bool,
    /// Enables automatic Dividend Reinvestment (`DRIP`) on Pay-Date.
    #[serde(default)]
    pub enable_drip: bool,
    /// Default dividend withholding tax fraction (e.g. `0.15` = 15%) when a Dividend omits one.
    #[serde(default)]
    pub dividend_withholding_tax_rate: f64,
    /// Auto-enable out-of-core Parquet streaming replay when dataset rows exceed this threshold.
    #[serde(default = "default_streaming_threshold_rows")]
    pub streaming_threshold_rows: usize,
    /// Disables causal micro-batched Python IPC (`batch_events`) and forces single-event dispatch.
    #[serde(default)]
    pub disable_ipc_batching: bool,
    /// Negotiated wire framing format for Python `QCAlgorithm` worker IPC (`msg_pack_binary` or `ndjson`).
    #[serde(default)]
    pub ipc_wire_format: IpcWireFormat,
    /// Per-run symbol contract specification overrides layered on top of dataset/project presets.
    #[serde(default)]
    pub symbol_properties: BTreeMap<String, crate::contracts::SymbolProperties>,
    /// Per-run corporate action & carry events layered with dataset corporate actions.
    #[serde(default)]
    pub corporate_actions: Vec<crate::contracts::CorporateAction>,
    /// Autonomous engine-level Delta/Beta/Gamma/Vega auto-hedger configuration.
    #[serde(default)]
    pub auto_hedge: AutoHedgeConfig,
    /// Cross-asset margining model (`RegTStandard`, `PortfolioMarginTims`, `CryptoUnifiedCrossMargin`).
    #[serde(default)]
    pub margin_model: MarginModel,
    /// Optional per-currency / per-asset collateral valuation factors in `(0.0, 1.0]` (e.g., `USDT: 0.99`, `BTC: 0.95`).
    #[serde(default)]
    pub collateral_haircuts: BTreeMap<String, f64>,
    /// Optional exchange-side Dead-Man's Switch (cancel-on-disconnect) timeout in seconds.
    #[serde(default)]
    pub cancel_on_disconnect_timeout_secs: Option<u64>,
    pub start_ts_ns: Option<TimestampNs>,
    pub end_ts_ns: Option<TimestampNs>,
    pub max_events: Option<usize>,
}

/// Wire framing protocol between Rust `PythonStrategyRuntime` and `runtime/python_worker.py`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum IpcWireFormat {
    #[default]
    #[serde(alias = "msgpack", alias = "binary")]
    MsgPackBinary,
    #[serde(alias = "json")]
    Ndjson,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DynamicAllocationMode {
    #[default]
    Static,
    RollingHrp,
    RollingInverseVol,
    FractionalKelly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MarketVolRegime {
    #[default]
    Calm,
    Stressed,
}

fn default_sleeve_lookback() -> usize {
    30
}
fn default_sleeve_rebal_bars() -> usize {
    10
}
fn default_sleeve_rebal_secs() -> u64 {
    5
}
fn default_kelly_fraction() -> f64 {
    0.25
}
fn default_stressed_vol_quantile() -> f64 {
    0.80
}
fn default_stressed_gross_scale() -> f64 {
    0.50
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DynamicSleevePolicy {
    pub mode: DynamicAllocationMode,
    /// Rolling return window length used for `RollingHrp`, `RollingInverseVol`, or `FractionalKelly`.
    #[serde(default = "default_sleeve_lookback")]
    pub lookback_bars: usize,
    /// Re-evaluation interval in aligned bars/steps during multi-sleeve backtests (`0` disables periodic re-opt).
    #[serde(default = "default_sleeve_rebal_bars")]
    pub rebalance_interval_bars: usize,
    /// Minimum elapsed seconds between online sleeve re-allocations in `run_unified_session`.
    #[serde(default = "default_sleeve_rebal_secs")]
    pub rebalance_interval_secs: u64,
    /// Fractional Kelly shrink factor (`0 < f <= 1`, default `0.25` quarter-Kelly).
    #[serde(default = "default_kelly_fraction")]
    pub kelly_fraction: f64,
    /// Per-sleeve HWM drawdown % where linear de-grossing begins (`<= 0` disables drawdown throttling).
    #[serde(default)]
    pub soft_dd_pct: f64,
    /// Per-sleeve HWM drawdown % where target weight is cut to `0.0` (auto-quarantine).
    #[serde(default)]
    pub hard_dd_pct: f64,
    /// Optional drawdown % below which a quarantined sleeve is allowed to resume active allocation.
    #[serde(default)]
    pub recovery_dd_pct: Option<f64>,
    /// Enables 2-state (`Calm` vs `Stressed`) realized-vol + vol-of-vol regime filter.
    #[serde(default)]
    pub vol_regime_filter: bool,
    /// Empirical rolling quantile (`[0.50, 0.99]`) above which realized vol + vol-of-vol enters `Stressed`.
    #[serde(default = "default_stressed_vol_quantile")]
    pub stressed_vol_quantile: f64,
    /// Gross exposure multiplier (`[0.0, 1.0]`) applied across sleeves during `Stressed` regimes (excess held in cash).
    #[serde(default = "default_stressed_gross_scale")]
    pub stressed_gross_scale: f64,
}

impl Default for DynamicSleevePolicy {
    fn default() -> Self {
        Self {
            mode: DynamicAllocationMode::Static,
            lookback_bars: default_sleeve_lookback(),
            rebalance_interval_bars: default_sleeve_rebal_bars(),
            rebalance_interval_secs: default_sleeve_rebal_secs(),
            kelly_fraction: default_kelly_fraction(),
            soft_dd_pct: 0.0,
            hard_dd_pct: 0.0,
            recovery_dd_pct: None,
            vol_regime_filter: false,
            stressed_vol_quantile: default_stressed_vol_quantile(),
            stressed_gross_scale: default_stressed_gross_scale(),
        }
    }
}

impl DynamicSleevePolicy {
    #[inline]
    pub fn is_active(&self) -> bool {
        self.mode != DynamicAllocationMode::Static
            || self.soft_dd_pct > 0.0
            || self.hard_dd_pct > 0.0
            || self.vol_regime_filter
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AutoHedgeMode {
    #[default]
    Disabled,
    DeltaNeutral,
    BetaNeutral,
    DeltaAndBeta,
    DeltaGamma,
    DeltaVega,
    DeltaGammaVega,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AutoHedgeExecutionStyle {
    #[default]
    Market,
    TwapSlice {
        duration_secs: u64,
        slice_count: usize,
    },
}

fn default_gamma_tolerance() -> f64 {
    500.0
}

fn default_vega_tolerance() -> f64 {
    500.0
}

fn default_option_dte_range() -> (u32, u32) {
    (7, 60)
}

fn default_max_opt_spread_pct() -> f64 {
    0.35
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AutoHedgeConfig {
    pub mode: AutoHedgeMode,
    /// Instrument used to offset residual portfolio Delta or Beta (e.g. `SPY`, `ES1!`, `BTCUSDT`).
    pub hedge_symbol: String,
    /// Deadband threshold in net dollar Delta (`|net_delta_dollars| <= delta_tolerance` does not hedge).
    pub delta_tolerance: f64,
    /// Deadband threshold in net portfolio equity Beta (`|portfolio_beta| <= beta_tolerance` does not hedge).
    pub beta_tolerance: f64,
    /// Deadband threshold in net 1%-move Gamma dollars (`|net_gamma_1pct_dollars| <= gamma_tolerance`).
    #[serde(default = "default_gamma_tolerance")]
    pub gamma_tolerance: f64,
    /// Deadband threshold in net 1-vol-pt Vega dollars (`|net_vega_1vol_dollars| <= vega_tolerance`).
    #[serde(default = "default_vega_tolerance")]
    pub vega_tolerance: f64,
    /// Preferred `(min_dte, max_dte)` window when selecting benchmark options from `OptionChainSnapshot`.
    #[serde(default = "default_option_dte_range")]
    pub target_option_dte_range: (u32, u32),
    /// Maximum allowed relative bid-ask spread `(ask - bid) / mid` on candidate hedge options.
    #[serde(default = "default_max_opt_spread_pct")]
    pub max_option_spread_pct: f64,
    /// Minimum cooldown interval between consecutive automated hedge submissions.
    pub min_hedge_interval_secs: u64,
    pub execution_style: AutoHedgeExecutionStyle,
}

impl Default for AutoHedgeConfig {
    fn default() -> Self {
        Self {
            mode: AutoHedgeMode::Disabled,
            hedge_symbol: String::new(),
            delta_tolerance: 5_000.0,
            beta_tolerance: 0.15,
            gamma_tolerance: default_gamma_tolerance(),
            vega_tolerance: default_vega_tolerance(),
            target_option_dte_range: default_option_dte_range(),
            max_option_spread_pct: default_max_opt_spread_pct(),
            min_hedge_interval_secs: 60,
            execution_style: AutoHedgeExecutionStyle::Market,
        }
    }
}

fn default_streaming_threshold_rows() -> usize {
    5_000_000
}

fn default_ashare_stamp_bps() -> f64 {
    5.0
}

fn default_initial_cash() -> f64 {
    100_000.0
}
fn default_base_currency() -> String {
    "USD".to_string()
}
fn default_fee_bps() -> f64 {
    2.0
}
fn default_min_fee() -> f64 {
    0.0
}
fn default_slippage_bps() -> f64 {
    1.5
}
fn default_spread_bps() -> f64 {
    1.0
}
fn default_fx_spread_bps() -> f64 {
    2.0
}
fn default_sec_fee_rate() -> f64 {
    27.80
}
fn default_taf_fee_per_share() -> f64 {
    0.000166
}
fn default_taf_fee_cap() -> f64 {
    8.30
}
fn default_true() -> bool {
    true
}
fn default_cancel_queue_ratio() -> f64 {
    0.5
}

fn default_max_leverage() -> f64 {
    2.0
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            initial_cash: default_initial_cash(),
            base_currency: default_base_currency(),
            fee_bps: default_fee_bps(),
            maker_fee_bps: None,
            taker_fee_bps: None,
            min_fee: default_min_fee(),
            slippage_bps: default_slippage_bps(),
            spread_bps: default_spread_bps(),
            allow_short: default_true(),
            max_leverage: default_max_leverage(),
            brokerage_preset: BrokeragePreset::Custom,
            account_type: AccountType::Margin,
            bar_fill_mode: BarFillMode::NextBarOpen,
            data_normalization: DataNormalizationMode::Raw,
            slippage_model: SlippageModel::FixedBps,
            warmup_bars: 0,
            simulated_latency_us: 0,
            queue_position_model: false,
            strict_trade_queue_depletion: false,
            cancel_queue_position_ratio: default_cancel_queue_ratio(),
            maker_adverse_selection_bps: 0.0,
            annual_margin_rate: 0.0,
            annual_short_borrow_rate: 0.0,
            default_short_borrow_bps_ann: 0.0,
            auto_fx_sweep: false,
            fx_spread_bps: default_fx_spread_bps(),
            fx_borrow_apr_bps: 0.0,
            allow_extended_hours: false,
            enforce_t1_settlement: false,
            allow_unsettled_buys: true,
            enforce_gfv_block: false,
            enforce_pdt: false,
            enforce_reg_t_eod: false,
            enforce_ssr: false,
            enable_us_reg_fees: false,
            commission_per_share: 0.0,
            sec_fee_rate_per_million: default_sec_fee_rate(),
            taf_fee_per_share: default_taf_fee_per_share(),
            taf_fee_cap_usd: default_taf_fee_cap(),
            fee_model: FeeModel::Standard,
            china_ashare_stamp_duty_bps: default_ashare_stamp_bps(),
            exchange_calendar: None,
            tax_lot_method: TaxLotMethod::AverageCost,
            enable_wash_sale_tracking: false,
            enable_drip: false,
            dividend_withholding_tax_rate: 0.0,
            streaming_threshold_rows: default_streaming_threshold_rows(),
            disable_ipc_batching: false,
            ipc_wire_format: IpcWireFormat::default(),
            symbol_properties: BTreeMap::new(),
            corporate_actions: Vec::new(),
            auto_hedge: AutoHedgeConfig::default(),
            margin_model: MarginModel::RegTStandard,
            collateral_haircuts: BTreeMap::new(),
            cancel_on_disconnect_timeout_secs: None,
            start_ts_ns: None,
            end_ts_ns: None,
            max_events: None,
        }
    }
}

impl ExecutionConfig {
    #[inline]
    pub fn effective_short_borrow_apr(&self) -> f64 {
        if self.default_short_borrow_bps_ann.is_finite() && self.default_short_borrow_bps_ann > 0.0
        {
            self.default_short_borrow_bps_ann * 1e-4
        } else if self.annual_short_borrow_rate.is_finite() && self.annual_short_borrow_rate > 0.0 {
            self.annual_short_borrow_rate
        } else {
            0.0
        }
    }

    /// Applies QuantConnect-style brokerage fee/margin presets when a non-Custom preset is selected.
    pub fn normalized(&self) -> Self {
        let mut cfg = self.clone();
        match cfg.brokerage_preset {
            BrokeragePreset::Custom => {}
            BrokeragePreset::InteractiveBrokers => {
                cfg.fee_bps = 1.2;
                cfg.min_fee = 1.0;
                cfg.slippage_bps = 1.0;
                cfg.spread_bps = 1.0;
                cfg.max_leverage = if cfg.account_type == AccountType::Cash {
                    1.0
                } else {
                    4.0
                };
            }
            BrokeragePreset::BinanceSpot => {
                cfg.fee_bps = 7.5;
                cfg.min_fee = 0.0;
                cfg.slippage_bps = 2.0;
                cfg.spread_bps = 1.5;
                cfg.allow_short = false;
                cfg.account_type = AccountType::Cash;
                cfg.max_leverage = 1.0;
            }
            BrokeragePreset::BinanceFutures => {
                cfg.fee_bps = 4.0;
                cfg.min_fee = 0.0;
                cfg.slippage_bps = 1.5;
                cfg.spread_bps = 1.0;
                cfg.allow_short = true;
                cfg.max_leverage = 10.0;
            }
            BrokeragePreset::ZeroCommission => {
                cfg.fee_bps = 0.0;
                cfg.min_fee = 0.0;
                cfg.slippage_bps = 2.0;
                cfg.spread_bps = 1.5;
            }
            BrokeragePreset::HftMakerRebate => {
                cfg.fee_bps = 0.30;
                cfg.maker_fee_bps = Some(-0.20); // -0.20 bps exchange maker rebate!
                cfg.taker_fee_bps = Some(0.30); // +0.30 bps aggressive taker fee
                cfg.min_fee = 0.0;
                cfg.slippage_bps = 0.0;
                cfg.spread_bps = 0.5;
                cfg.allow_short = true;
                cfg.max_leverage = 5.0;
                cfg.queue_position_model = true;
                if cfg.simulated_latency_us == 0 {
                    cfg.simulated_latency_us = 100;
                }
            }
            BrokeragePreset::UsEquityZeroCommReg => {
                cfg.fee_bps = 0.0;
                cfg.min_fee = 0.0;
                cfg.commission_per_share = 0.0;
                cfg.enable_us_reg_fees = true;
                cfg.slippage_bps = 1.0;
                cfg.spread_bps = 1.0;
                cfg.max_leverage = if cfg.account_type == AccountType::Cash {
                    1.0
                } else {
                    4.0
                };
            }
        }
        if !cfg.fx_spread_bps.is_finite() || cfg.fx_spread_bps < 0.0 {
            cfg.fx_spread_bps = 0.0;
        }
        if !cfg.fx_borrow_apr_bps.is_finite() || cfg.fx_borrow_apr_bps < 0.0 {
            cfg.fx_borrow_apr_bps = 0.0;
        }
        if !cfg.cancel_queue_position_ratio.is_finite() {
            cfg.cancel_queue_position_ratio = 0.5;
        } else {
            cfg.cancel_queue_position_ratio = cfg.cancel_queue_position_ratio.clamp(0.0, 1.0);
        }
        if !cfg.maker_adverse_selection_bps.is_finite() || cfg.maker_adverse_selection_bps < 0.0 {
            cfg.maker_adverse_selection_bps = 0.0;
        }
        if cfg.account_type == AccountType::Cash {
            cfg.allow_short = false;
            cfg.max_leverage = 1.0;
            cfg.auto_fx_sweep = true;
            cfg.margin_model = MarginModel::RegTStandard;
        }
        cfg
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RiskConfig {
    pub max_order_qty: f64,
    pub max_order_notional: f64,
    pub max_position_weight: f64,
    pub max_drawdown_pct: f64,
    pub fat_finger_bps: f64,
    pub kill_switch_active: bool,
    /// Intraday UTC-day loss cap in account base currency (0 = disabled).
    pub max_daily_loss_usd: f64,
    /// Intraday UTC-day loss cap as a percentage of day-start equity (0 = disabled).
    pub max_daily_loss_pct: f64,
    /// Automatically flatten open positions when a daily loss limit is breached.
    pub auto_flatten_on_daily_loss: bool,
    /// Sliding 1-second token-bucket order submission cap (0 = disabled).
    pub max_orders_per_sec: u32,
    /// Sliding 60-second order submission cap (0 = disabled).
    pub max_orders_per_min: u32,
    /// Maximum allowed cancel-to-fill ratio after warmup (0 = disabled).
    pub max_cancel_to_fill_ratio: f64,
    /// Minimum total submitted orders before `max_cancel_to_fill_ratio` engages.
    pub cancel_ratio_min_orders: u32,
    /// Adverse arrival slippage threshold in bps triggering warning/anomaly guard (0 = disabled).
    pub max_realized_slippage_bps: f64,
    /// Maximum absolute portfolio net dollar Delta exposure (0 = disabled).
    pub max_abs_delta_dollars: f64,
    /// Maximum absolute portfolio 1% Gamma dollar exposure (0 = disabled).
    pub max_abs_gamma_dollars: f64,
    /// Maximum absolute portfolio 1-vol-point Vega dollar exposure (0 = disabled).
    pub max_abs_vega_dollars: f64,
    /// Maximum 1-day 99% portfolio VaR as a percentage of equity (None = disabled).
    #[serde(default)]
    pub max_portfolio_var_99_pct: Option<f64>,
    /// Maximum 1-day 99% portfolio Expected Shortfall / CVaR as a percentage of equity (None = disabled).
    #[serde(default)]
    pub max_portfolio_cvar_99_pct: Option<f64>,
    /// Maximum absolute portfolio equity beta (None = disabled).
    #[serde(default)]
    pub max_portfolio_abs_beta: Option<f64>,
    /// Maximum absolute net GICS sector exposure as a percentage of equity (None = disabled).
    #[serde(default)]
    pub max_sector_net_exposure_pct: Option<f64>,
    /// Maximum allowed initial margin utilization percentage (`100 * IM / effective_collateral`, None = disabled).
    #[serde(default)]
    pub max_margin_utilization_pct: Option<f64>,
    /// Minimum required liquidation distance percentage before margin-increasing orders are blocked (None = disabled).
    #[serde(default)]
    pub min_liquidation_distance_pct: Option<f64>,
}

fn default_max_order_qty() -> f64 {
    1_000_000.0
}
fn default_max_order_notional() -> f64 {
    5_000_000.0
}
fn default_max_position_weight() -> f64 {
    2.0
}
fn default_max_drawdown_pct() -> f64 {
    50.0
}
fn default_fat_finger_bps() -> f64 {
    1_000.0
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_order_qty: default_max_order_qty(),
            max_order_notional: default_max_order_notional(),
            max_position_weight: default_max_position_weight(),
            max_drawdown_pct: default_max_drawdown_pct(),
            fat_finger_bps: default_fat_finger_bps(),
            kill_switch_active: false,
            max_daily_loss_usd: 0.0,
            max_daily_loss_pct: 0.0,
            auto_flatten_on_daily_loss: false,
            max_orders_per_sec: 0,
            max_orders_per_min: 0,
            max_cancel_to_fill_ratio: 0.0,
            cancel_ratio_min_orders: 20,
            max_realized_slippage_bps: 0.0,
            max_abs_delta_dollars: 0.0,
            max_abs_gamma_dollars: 0.0,
            max_abs_vega_dollars: 0.0,
            max_portfolio_var_99_pct: None,
            max_portfolio_cvar_99_pct: None,
            max_portfolio_abs_beta: None,
            max_sector_net_exposure_pct: None,
            max_margin_utilization_pct: None,
            min_liquidation_distance_pct: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyLanguage {
    Rhai,
    Python,
}

impl StrategyLanguage {
    pub fn as_str(self) -> &'static str {
        match self {
            StrategyLanguage::Rhai => "rhai",
            StrategyLanguage::Python => "python",
        }
    }

    pub fn entry_file(self) -> &'static str {
        match self {
            StrategyLanguage::Rhai => "main.rhai",
            StrategyLanguage::Python => "main.py",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub ts_ns: TimestampNs,
    pub level: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlotPoint {
    pub ts_ns: TimestampNs,
    pub chart: String,
    pub series: String,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EquityPoint {
    pub ts_ns: TimestampNs,
    pub equity: f64,
    pub cash: f64,
    pub drawdown_pct: f64,
    pub benchmark: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoundTripTrade {
    pub symbol: String,
    pub direction: String,
    pub entry_ts_ns: TimestampNs,
    pub exit_ts_ns: TimestampNs,
    pub duration_secs: f64,
    pub quantity: f64,
    pub entry_price: f64,
    pub exit_price: f64,
    pub gross_pnl: f64,
    pub net_pnl: f64,
    pub return_pct: f64,
    pub fees: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonthlyReturnCell {
    pub year: i32,
    pub month: u32,
    pub return_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollingMetricPoint {
    pub ts_ns: TimestampNs,
    pub rolling_sharpe: f64,
    pub rolling_vol_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct BacktestMetrics {
    pub initial_cash: f64,
    pub final_equity: f64,
    pub net_profit: f64,
    pub total_return_pct: f64,
    pub cagr_pct: f64,
    pub sharpe_ratio: f64,
    pub sortino_ratio: f64,
    pub calmar_ratio: f64,
    pub max_drawdown_pct: f64,
    pub annualized_volatility_pct: f64,
    pub total_trades: usize,
    pub closed_trades: usize,
    pub winning_trades: usize,
    pub losing_trades: usize,
    pub win_rate_pct: f64,
    pub profit_factor: f64,
    pub avg_win: f64,
    pub avg_loss: f64,
    pub payoff_ratio: f64,
    pub expectancy: f64,
    pub max_consecutive_wins: usize,
    pub max_consecutive_losses: usize,
    pub avg_trade_duration_secs: f64,
    pub total_fees: f64,
    pub total_slippage: f64,
    pub turnover: f64,
    pub exposure_pct: f64,
    pub events_processed: usize,
    pub benchmark_return_pct: Option<f64>,
    #[serde(default)]
    pub alpha_pct: f64,
    #[serde(default)]
    pub beta: f64,
    #[serde(default)]
    pub information_ratio: f64,
    #[serde(default)]
    pub var_95_pct: f64,
    #[serde(default)]
    pub cvar_95_pct: f64,
    #[serde(default)]
    pub var_99_pct: f64,
    #[serde(default)]
    pub cvar_99_pct: f64,
    #[serde(default)]
    pub portfolio_beta: f64,
    #[serde(default)]
    pub ulcer_index: f64,
    #[serde(default)]
    pub skewness: f64,
    #[serde(default)]
    pub kurtosis: f64,
    #[serde(default)]
    pub tail_ratio: f64,
    #[serde(default)]
    pub maker_fills: usize,
    #[serde(default)]
    pub taker_fills: usize,
    #[serde(default)]
    pub maker_ratio_pct: f64,
    #[serde(default)]
    pub order_to_trade_ratio: f64,
    #[serde(default)]
    pub total_carry_cost: f64,
    #[serde(default)]
    pub total_dividend_cash: f64,
    #[serde(default)]
    pub total_funding_cash: f64,
    #[serde(default = "default_base_currency")]
    pub base_currency: String,
    #[serde(default)]
    pub cash_balances: BTreeMap<String, f64>,
    #[serde(default)]
    pub portfolio_greeks: Option<crate::options::PortfolioGreeks>,
    #[serde(default)]
    pub stress_margin_req: f64,
    #[serde(default)]
    pub margin_model: MarginModel,
    #[serde(default)]
    pub initial_margin_req: f64,
    #[serde(default)]
    pub maintenance_margin_req: f64,
    #[serde(default)]
    pub margin_utilization_pct: f64,
    #[serde(default)]
    pub liquidation_distance_pct: f64,
    #[serde(default)]
    pub dividend_receivable: f64,
    #[serde(default)]
    pub short_term_realized_gains: f64,
    #[serde(default)]
    pub long_term_realized_gains: f64,
    #[serde(default)]
    pub disallowed_wash_sale_loss: f64,
    #[serde(default)]
    pub tax_lot_method: TaxLotMethod,
    #[serde(default)]
    pub equity_attribution: Option<EquityAttributionReport>,
}

/// Per-GICS-sector Brinson-Fachler active return attribution decomposition.
/// Invariant: sum over sectors of `total_active_effect_pct` equals total portfolio active return.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct BrinsonSectorAttributionRow {
    pub sector: String,
    pub portfolio_weight_pct: f64,
    pub benchmark_weight_pct: f64,
    pub portfolio_return_pct: f64,
    pub benchmark_return_pct: f64,
    pub allocation_effect_pct: f64,
    pub selection_effect_pct: f64,
    pub interaction_effect_pct: f64,
    pub total_active_effect_pct: f64,
}

/// Institutional Long/Short leg decomposition and Brinson-Fachler sector attribution.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EquityAttributionReport {
    pub long_realized_pnl: f64,
    pub short_realized_pnl: f64,
    #[serde(default)]
    pub long_unrealized_pnl: f64,
    #[serde(default)]
    pub short_unrealized_pnl: f64,
    #[serde(default)]
    pub long_total_pnl: f64,
    #[serde(default)]
    pub short_total_pnl: f64,
    #[serde(default)]
    pub open_long_positions: usize,
    #[serde(default)]
    pub open_short_positions: usize,
    pub long_trades: usize,
    pub short_trades: usize,
    pub long_win_rate_pct: f64,
    pub short_win_rate_pct: f64,
    pub avg_gross_exposure_pct: f64,
    pub avg_net_exposure_pct: f64,
    pub max_gross_exposure_pct: f64,
    pub annualized_turnover_pct: f64,
    pub tracking_error_pct: Option<f64>,
    pub active_share_pct: Option<f64>,
    pub total_active_return_pct: Option<f64>,
    pub brinson_sectors: Vec<BrinsonSectorAttributionRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyAction {
    #[serde(flatten)]
    pub kind: StrategyActionKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum StrategyActionKind {
    SubmitOrder {
        request: OrderRequest,
    },
    CancelOrder {
        order_id: String,
    },
    UpdateOrder {
        order_id: String,
        quantity: Option<f64>,
        limit_price: Option<f64>,
        stop_price: Option<f64>,
    },
    /// Queue-preserving atomic order amendment routed through `RiskGate`.
    AmendOrder {
        order_id: String,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    },
    SetHoldings {
        symbol: String,
        target_weight: f64,
        tag: String,
    },
    RebalancePortfolio {
        targets: BTreeMap<String, f64>,
        tag: String,
    },
    Liquidate {
        symbol: Option<String>,
        tag: String,
    },
    CancelAll {
        symbol: Option<String>,
    },
    /// Atomic HFT Market-Maker Two-Sided Quote Replace: preserves FIFO queue priority
    /// whenever existing resting bid/ask lies within `price_tolerance_bps`.
    QuoteTwoSided {
        symbol: String,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        #[serde(default = "default_quote_tol_bps")]
        price_tolerance_bps: f64,
        #[serde(default)]
        tag: String,
    },
    SubmitAlgoOrder {
        spec: crate::algo::AlgoOrderSpec,
    },
    CancelAlgoOrder {
        parent_id: String,
    },
    RegisterConsolidator {
        symbol: String,
        period_secs: i64,
    },
    ScheduleInterval {
        every_n_bars: usize,
        name: String,
    },
    SetCalendar {
        calendar: String,
    },
    RegisterScheduleRule {
        name: String,
        date_rule: String,
        time_rule: String,
        #[serde(default)]
        calendar: Option<String>,
    },
    RegisterUniverse {
        #[serde(default = "default_universe_lookback")]
        lookback_bars: usize,
        #[serde(default)]
        top_n: Option<usize>,
        #[serde(default)]
        min_dollar_volume: Option<f64>,
        #[serde(default)]
        max_volatility_pct: Option<f64>,
        #[serde(default)]
        min_market_cap: Option<f64>,
        #[serde(default)]
        sectors: Vec<String>,
        #[serde(default)]
        max_pe: Option<f64>,
        #[serde(default)]
        exclude_upcoming_earnings_days: Option<i32>,
    },
    OnnxBind {
        alias: String,
        model_path: String,
        features: Vec<String>,
        #[serde(default)]
        seq_len: Option<usize>,
    },
    SetOptionFilter {
        filter: crate::options::OptionChainFilter,
    },
    SubmitCombo {
        combo: crate::options::ComboOrderRequest,
    },
    Log {
        level: String,
        message: String,
    },
    Plot {
        chart: String,
        series: String,
        value: f64,
    },
    StoreSet {
        key: String,
        value: String,
    },
}

fn default_universe_lookback() -> usize {
    20
}

fn default_quote_tol_bps() -> f64 {
    0.25
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_timestamp_ns_disambiguates_epoch_units_rfc3339_and_naive_dates() {
        let sec = 1_700_000_000_i64;
        let expected_ns = sec * 1_000_000_000;

        assert_eq!(parse_timestamp_ns("1700000000"), Some(expected_ns));
        assert_eq!(
            parse_timestamp_ns("1700000000123"),
            Some(expected_ns + 123_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("1700000000123456"),
            Some(expected_ns + 123_456_000)
        );
        assert_eq!(
            parse_timestamp_ns("1700000000123456789"),
            Some(expected_ns + 123_456_789)
        );

        assert_eq!(
            parse_timestamp_ns("2023-11-14T22:13:20Z"),
            Some(expected_ns)
        );
        assert_eq!(
            parse_timestamp_ns("2023-11-14T17:13:20-05:00"),
            Some(expected_ns)
        );
        assert_eq!(
            parse_timestamp_ns("2023-11-14 22:13:20.250"),
            Some(expected_ns + 250_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("2024-01-01"),
            Some(1_704_067_200_000_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("2024/01/01"),
            Some(1_704_067_200_000_000_000)
        );
        assert_eq!(parse_timestamp_ns("   "), None);
        assert_eq!(parse_timestamp_ns("not-a-timestamp"), None);
    }

    #[test]
    fn execution_config_normalized_enforces_presets_and_cash_account_invariants() {
        let ib_margin = ExecutionConfig {
            brokerage_preset: BrokeragePreset::InteractiveBrokers,
            account_type: AccountType::Margin,
            ..ExecutionConfig::default()
        }
        .normalized();
        assert!((ib_margin.fee_bps - 1.2).abs() < 1e-9);
        assert!((ib_margin.min_fee - 1.0).abs() < 1e-9);
        assert!((ib_margin.max_leverage - 4.0).abs() < 1e-9);
        assert!(ib_margin.allow_short);

        let ib_cash = ExecutionConfig {
            brokerage_preset: BrokeragePreset::InteractiveBrokers,
            account_type: AccountType::Cash,
            ..ExecutionConfig::default()
        }
        .normalized();
        assert!(!ib_cash.allow_short);
        assert!((ib_cash.max_leverage - 1.0).abs() < 1e-9);

        let spot = ExecutionConfig {
            brokerage_preset: BrokeragePreset::BinanceSpot,
            account_type: AccountType::Margin,
            ..ExecutionConfig::default()
        }
        .normalized();
        assert_eq!(spot.account_type, AccountType::Cash);
        assert!(!spot.allow_short);
        assert!((spot.max_leverage - 1.0).abs() < 1e-9);

        let fut = ExecutionConfig {
            brokerage_preset: BrokeragePreset::BinanceFutures,
            account_type: AccountType::Margin,
            ..ExecutionConfig::default()
        }
        .normalized();
        assert!(fut.allow_short);
        assert!((fut.max_leverage - 10.0).abs() < 1e-9);

        let zero = ExecutionConfig {
            brokerage_preset: BrokeragePreset::ZeroCommission,
            account_type: AccountType::Cash,
            ..ExecutionConfig::default()
        }
        .normalized();
        assert!(zero.fee_bps.abs() < 1e-9);
        assert!(!zero.allow_short);
        assert!((zero.max_leverage - 1.0).abs() < 1e-9);

        let hft = ExecutionConfig {
            brokerage_preset: BrokeragePreset::HftMakerRebate,
            account_type: AccountType::Margin,
            simulated_latency_us: 0,
            ..ExecutionConfig::default()
        }
        .normalized();
        assert_eq!(hft.maker_fee_bps, Some(-0.20));
        assert_eq!(hft.taker_fee_bps, Some(0.30));
        assert!(hft.queue_position_model);
        assert_eq!(hft.simulated_latency_us, 100);
    }
}
