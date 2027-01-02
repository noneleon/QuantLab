use serde::{Deserialize, Serialize};

use crate::types::{OrderSide, TimestampNs};

/// Controls child-order pricing aggressiveness for execution algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ChildUrgency {
    PassivePostOnly,
    #[default]
    MidpointOrTouchPeg,
    AggressiveCrossOnLag,
}

impl ChildUrgency {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "passive" | "passive_post_only" | "post_only" | "maker" => Self::PassivePostOnly,
            "aggressive" | "aggressive_cross_on_lag" | "cross" | "taker" => {
                Self::AggressiveCrossOnLag
            }
            _ => Self::MidpointOrTouchPeg,
        }
    }
}

/// Intraday volume curve mode used by VWAP bucket scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum VolumeProfileMode {
    #[default]
    HistoricalIntradayCurve,
    UniformFallback,
}

impl VolumeProfileMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "uniform" | "uniform_fallback" | "flat" => Self::UniformFallback,
            _ => Self::HistoricalIntradayCurve,
        }
    }
}

/// Lifecycle state of a parent algorithmic order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ParentAlgoStatus {
    #[default]
    Active,
    Paused,
    Completed,
    Cancelled,
    RiskHalted,
}

impl ParentAlgoStatus {
    pub fn is_active(self) -> bool {
        matches!(self, Self::Active | Self::Paused)
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::RiskHalted)
    }
}

fn default_jitter_pct() -> f64 {
    0.10
}

fn default_max_lag_pct() -> f64 {
    0.20
}

fn default_true() -> bool {
    true
}

fn default_display_variance_pct() -> f64 {
    0.10
}

/// Algorithm-specific parameterization for parent-to-child execution slicing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "algo", rename_all = "snake_case")]
pub enum AlgoParams {
    Twap {
        duration_secs: u64,
        slice_count: usize,
        #[serde(default = "default_jitter_pct")]
        jitter_pct: f64,
        #[serde(default)]
        urgency: ChildUrgency,
    },
    Vwap {
        duration_secs: u64,
        bucket_count: usize,
        #[serde(default)]
        profile: VolumeProfileMode,
        #[serde(default = "default_true")]
        microstructure_tilt: bool,
        #[serde(default = "default_max_lag_pct")]
        max_lag_pct: f64,
    },
    Pov {
        participation_rate: f64,
        #[serde(default)]
        min_child_qty: f64,
        #[serde(default)]
        max_child_qty: f64,
    },
    Iceberg {
        display_qty: f64,
        #[serde(default = "default_display_variance_pct")]
        display_variance_pct: f64,
        #[serde(default = "default_true")]
        post_only: bool,
        #[serde(default)]
        replenish_delay_ms: u64,
        #[serde(default)]
        prefer_venue_native: bool,
    },
    ImplementationShortfall {
        duration_secs: u64,
        slice_count: usize,
        risk_aversion: f64,
        temp_impact_bps: f64,
        #[serde(default)]
        perm_impact_bps: f64,
        #[serde(default)]
        volatility_ann: Option<f64>,
        #[serde(default = "default_true")]
        adaptive_recompute: bool,
    },
}

impl AlgoParams {
    pub fn algo_name(&self) -> &'static str {
        match self {
            AlgoParams::Twap { .. } => "twap",
            AlgoParams::Vwap { .. } => "vwap",
            AlgoParams::Pov { .. } => "pov",
            AlgoParams::Iceberg { .. } => "iceberg",
            AlgoParams::ImplementationShortfall { .. } => "implementation_shortfall",
        }
    }
}

/// Strategy submission specification for a parent algorithmic execution order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlgoOrderSpec {
    #[serde(default)]
    pub parent_id: Option<String>,
    pub symbol: String,
    pub side: OrderSide,
    pub total_quantity: f64,
    #[serde(default)]
    pub limit_price: Option<f64>,
    pub params: AlgoParams,
    #[serde(default)]
    pub seed: Option<u64>,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub tag: String,
}

/// Snapshot & Transaction Cost Analysis (TCA) state of a parent algorithmic order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParentAlgoOrder {
    pub parent_id: String,
    pub symbol: String,
    pub side: OrderSide,
    pub total_quantity: f64,
    pub filled_qty: f64,
    pub remaining_qty: f64,
    pub status: ParentAlgoStatus,
    pub params: AlgoParams,
    #[serde(default)]
    pub limit_price: Option<f64>,
    #[serde(default)]
    pub native_routed: bool,
    #[serde(default)]
    pub child_orders_submitted: usize,
    #[serde(default)]
    pub active_child_order_ids: Vec<String>,
    #[serde(default)]
    pub arrival_mid_price: f64,
    #[serde(default)]
    pub exec_vwap: f64,
    #[serde(default)]
    pub market_interval_vwap: f64,
    #[serde(default)]
    pub implementation_shortfall_bps: f64,
    #[serde(default)]
    pub vwap_slippage_bps: f64,
    #[serde(default)]
    pub total_fees: f64,
    #[serde(default)]
    pub reject_reason: Option<String>,
    pub created_ts_ns: TimestampNs,
    pub updated_ts_ns: TimestampNs,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub tag: String,
}

impl ParentAlgoOrder {
    /// Recomputes side-adjusted Implementation Shortfall (bps) and VWAP slippage (bps).
    /// Positive bps represent execution cost (paying higher on Buy, receiving lower on Sell);
    /// negative bps represent favorable price improvement.
    pub fn recompute_tca(&mut self) {
        if self.filled_qty <= 1e-12 || self.exec_vwap <= 0.0 {
            self.implementation_shortfall_bps = 0.0;
            self.vwap_slippage_bps = 0.0;
            return;
        }
        let dir = match self.side {
            OrderSide::Buy => 1.0,
            OrderSide::Sell => -1.0,
        };
        if self.arrival_mid_price > 0.0 && self.arrival_mid_price.is_finite() {
            self.implementation_shortfall_bps = dir
                * ((self.exec_vwap - self.arrival_mid_price) / self.arrival_mid_price)
                * 10_000.0;
        }
        if self.market_interval_vwap > 0.0 && self.market_interval_vwap.is_finite() {
            self.vwap_slippage_bps = dir
                * ((self.exec_vwap - self.market_interval_vwap) / self.market_interval_vwap)
                * 10_000.0;
        }
    }

    pub fn fill_ratio_pct(&self) -> f64 {
        if self.total_quantity <= 1e-12 {
            0.0
        } else {
            ((self.filled_qty / self.total_quantity) * 100.0).clamp(0.0, 100.0)
        }
    }
}
