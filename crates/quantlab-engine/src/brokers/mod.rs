pub mod alpaca;
pub mod binance;
pub mod bybit;
pub mod deribit;
pub mod ibkr_adapter;
pub mod local_paper;
pub mod multi_venue;
pub mod okx;
pub mod vault;
pub mod ws_order;

use anyhow::{bail, Result};
use async_trait::async_trait;
use quantlab_core::{Fill, Order, OrderBookSnapshot, OrderRequest, Position, Tick};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::adapters::validate_loopback_ws_override;
use crate::http::validate_loopback_http_override;
use crate::ibkr::{ExecutionVenue, IbkrConfig};

pub use alpaca::AlpacaAdapter;
pub use binance::{BinanceSpotAdapter, BinanceUsdmFuturesAdapter};
pub use bybit::BybitAdapter;
pub use deribit::DeribitAdapter;
pub use ibkr_adapter::IbkrTwsAdapter;
pub use local_paper::LocalPaperAdapter;
pub use multi_venue::{MultiVenueAdapter, VenueBinding};
pub use okx::OkxAdapter;
pub use vault::{
    validate_profile_id, BrokerCredentials, CredentialProfileMeta, InMemoryVault, OsKeyringVault,
    SecretVault,
};
pub use ws_order::{WsOrderChannel, WsRpcError};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerCapabilities {
    pub supports_l2_orderbook: bool,
    pub supports_post_only: bool,
    pub supports_ioc_fok: bool,
    pub supports_stop_orders: bool,
    pub supports_trailing_stop: bool,
    pub supports_bracket: bool,
    pub supports_atomic_quote_replace: bool,
    pub supports_user_data_stream: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerVenueDescriptor {
    pub venue: ExecutionVenue,
    pub label: String,
    pub provider_id: String,
    pub is_live: bool,
    pub requires_credentials: bool,
    pub requires_passphrase: bool,
    pub default_rest_url: String,
    pub default_ws_url: String,
    pub capabilities: BrokerCapabilities,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BrokerAccountSnapshot {
    pub account_id: String,
    pub currency: String,
    pub cash: f64,
    pub equity: f64,
    pub buying_power: Option<f64>,
    pub positions: BTreeMap<String, Position>,
    #[serde(default)]
    pub cash_balances: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BrokerReconciliation {
    pub account: BrokerAccountSnapshot,
    pub open_orders: Vec<Order>,
    pub recent_fills: Vec<Fill>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum BrokerEvent {
    Tick(Tick),
    OrderBook(OrderBookSnapshot),
    OptionChain(Arc<quantlab_core::OptionChainSnapshot>),
    OrderUpdate(Order),
    Fill(Fill),
    CommissionUpdate {
        fill_id: String,
        fee: f64,
        realized_pnl: f64,
    },
    Account(BrokerAccountSnapshot),
    Warning(String),
    Disconnected(String),
}

/// Uniform safety guard enforced across EVERY live/testnet execution adapter:
/// 1. Live real-money venues (`*_live`) strictly require explicit per-session `arm_live_trading = true`.
/// 2. Endpoint overrides (`endpoint_override`) are rejected unless `allow_loopback_overrides == true`
///    and strict `http://127.0.0.1:<port>` / `http://localhost:<port>` validation passes.
pub fn validate_venue_arming(
    venue: ExecutionVenue,
    arm_live_trading: bool,
    endpoint_override: Option<&str>,
    allow_loopback_overrides: bool,
) -> Result<Option<String>> {
    if venue.is_live() && !arm_live_trading {
        bail!(
            "Live real-money trading on {} is locked. Explicitly arm this session (`arm_live_trading = true`) after verifying risk limits and account.",
            venue.label()
        );
    }
    let validated_override = match endpoint_override.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => {
            if !allow_loopback_overrides {
                bail!(
                    "Broker endpoint_override is disabled unless QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1"
                );
            }
            Some(validate_loopback_http_override(raw)?)
        }
        None => None,
    };
    Ok(validated_override)
}

/// Validates an optional broker WebSocket override URL (`ws://127.0.0.1:<port>/...` or `ws://localhost:<port>/...`)
/// strictly gated behind `allow_loopback_overrides`.
pub fn validate_broker_ws_override(
    ws_override: Option<&str>,
    allow_loopback_overrides: bool,
) -> Result<Option<String>> {
    match ws_override.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => {
            if !allow_loopback_overrides {
                bail!(
                    "Broker ws_endpoint_override is disabled unless QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1"
                );
            }
            Ok(Some(validate_loopback_ws_override(raw)?))
        }
        None => Ok(None),
    }
}

/// Resolves the active REST base URL, guaranteeing strict Testnet/Demo/Paper vs. Live isolation.
pub fn resolve_venue_base_url(
    venue: ExecutionVenue,
    validated_loopback_override: Option<&str>,
) -> String {
    validated_loopback_override
        .map(ToString::to_string)
        .unwrap_or_else(|| venue.default_rest_url().to_string())
}

/// Resolves the active private WebSocket URL, defaulting strictly to `venue.default_ws_url()`.
pub fn resolve_venue_ws_url(venue: ExecutionVenue, validated_ws_override: Option<&str>) -> String {
    validated_ws_override
        .map(ToString::to_string)
        .unwrap_or_else(|| venue.default_ws_url().to_string())
}

/// Drains one event from a broker adapter's bounded private event channel.
/// Returns immediately via `try_recv()` when `wait.is_zero()`, or awaits up to `wait`.
pub(crate) async fn poll_event_from_rx(
    rx_opt: &mut Option<tokio::sync::mpsc::Receiver<BrokerEvent>>,
    wait: Duration,
) -> Option<BrokerEvent> {
    let rx = rx_opt.as_mut()?;
    if wait.is_zero() {
        return rx.try_recv().ok();
    }
    match tokio::time::timeout(wait, rx.recv()).await {
        Ok(Some(ev)) => Some(ev),
        _ => None,
    }
}

/// Unified asynchronous execution & market-data adapter contract shared across
/// Local Paper, IBKR TWS/Gateway, Binance Spot/USD-M Futures, Bybit V5, OKX V5, and Alpaca.
#[async_trait]
pub trait BrokerAdapter: Send + Sync {
    fn venue(&self) -> ExecutionVenue;
    fn capabilities(&self) -> BrokerCapabilities;
    fn account_id(&self) -> Option<String>;
    fn endpoint(&self) -> String;
    fn is_connected(&self) -> bool;

    async fn connect(&mut self) -> Result<BrokerAccountSnapshot>;
    async fn disconnect(&mut self) -> Result<()>;

    async fn subscribe_market_data(&mut self, symbols: &[String], depth_l2: bool) -> Result<()>;
    async fn submit_order(&mut self, req: &OrderRequest, ref_price: f64) -> Result<Order>;
    /// Atomically amends an open order's limit price and/or quantity. Preserves FIFO queue
    /// priority when price is unchanged and quantity does not increase.
    async fn amend_order(
        &mut self,
        order_id: &str,
        _new_limit_price: Option<f64>,
        _new_quantity: Option<f64>,
    ) -> Result<Order> {
        bail!(
            "Order amendment is not supported for order '{}' on venue {}",
            order_id,
            self.venue().label()
        )
    }
    /// Effective taker fee rate in basis points used by `SmartOrderRouter` fee-adjusted sweeps.
    fn effective_taker_fee_bps(&self) -> f64 {
        5.0
    }
    /// Effective maker fee rate in basis points (negative denotes rebate).
    fn effective_maker_fee_bps(&self) -> f64 {
        1.0
    }
    /// Routes an order across one or more venues when `req.venue` is `"SMART"`, returning all
    /// generated venue slice orders (single-venue adapters fall back to `submit_order`).
    async fn submit_smart_order(
        &mut self,
        req: &OrderRequest,
        ref_price: f64,
    ) -> Result<Vec<Order>> {
        Ok(vec![self.submit_order(req, ref_price).await?])
    }
    async fn replace_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        tag: &str,
    ) -> Result<Vec<Order>>;
    async fn cancel_order(&mut self, order_id: &str) -> Result<()>;
    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize>;
    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>>;
    async fn reconcile(&mut self) -> Result<BrokerReconciliation>;
    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>>;
    /// Submits a multi-leg option / stock+option combo order.
    /// Native venues (e.g., IBKR `BAG`) execute atomically; crypto option venues execute as
    /// best-effort legged orders returning explicit warnings in the second tuple element.
    async fn submit_combo(
        &mut self,
        _combo: &quantlab_core::ComboOrderRequest,
        _ref_price: f64,
    ) -> Result<(Vec<Order>, Vec<String>)> {
        bail!(
            "Multi-leg combo routing is not supported on venue {}",
            self.venue().label()
        )
    }

    /// Returns true for in-process simulation adapters (`LocalPaperAdapter`) whose internal
    /// matching engine & portfolio are the authoritative ledger (preventing double fill apply).
    fn is_local_sim(&self) -> bool {
        false
    }

    /// Feeds a market tick (and optional L2 order book) into local simulation matching engines.
    fn on_market_packet(&mut self, _tick: &Tick, _orderbook: Option<&OrderBookSnapshot>) {}

    /// Mirrors updated `RiskConfig` into adapters that run local pre-trade checks.
    fn set_risk_config(&mut self, _cfg: &quantlab_core::RiskConfig) {}

    /// Applies perpetual funding settlement directly to local simulation ledgers.
    fn apply_local_funding(
        &mut self,
        _symbol: &str,
        _rate_bps: f64,
        _mark_price: f64,
    ) -> Option<String> {
        None
    }

    /// Checks and settles expiring options on local simulation ledgers; returns `(warnings, infos)`.
    fn settle_local_options(
        &mut self,
        _ts_ns: i64,
        _last_prices: &std::collections::HashMap<String, f64>,
    ) -> (Vec<String>, Vec<String>) {
        (Vec::new(), Vec::new())
    }

    /// Copies authoritative cash/positions/cumulative fields from local simulation into `target`.
    fn sync_local_portfolio(&self, _target: &mut crate::portfolio::PortfolioAccountant) {}

    /// Restores persisted account state and open orders during crash recovery.
    fn restore_account_state(&mut self, _acct: &BrokerAccountSnapshot, _open_orders: &[Order]) {}

    /// Exports deferred exchange exit brackets (e.g., `PendingBinanceBracket`) for WAL recovery.
    fn export_deferred_brackets(&self) -> BTreeMap<String, serde_json::Value> {
        BTreeMap::new()
    }

    /// Restores deferred exchange exit brackets after process restart.
    fn restore_deferred_brackets(
        &mut self,
        _brackets: &BTreeMap<String, serde_json::Value>,
    ) -> Result<()> {
        Ok(())
    }

    /// Optionally returns a reference to the latest local synthesized/recorded L2 book.
    fn local_last_orderbook(&self) -> Option<OrderBookSnapshot> {
        None
    }

    /// Active order-entry transport mode (`"ws_trade"`, `"rest_fallback"`, `"in_process"`, or `"ibkr_socket"`).
    fn order_transport_mode(&self) -> &'static str {
        "rest_fallback"
    }

    /// Smoothed WebSocket order-entry round-trip latency in microseconds (`0.0` when inactive).
    fn ws_order_rtt_us(&self) -> f64 {
        0.0
    }

    /// Configures optional exchange-side Dead-Man's Switch (cancel-on-disconnect) timeout in seconds.
    fn set_cancel_on_disconnect(&mut self, _timeout_secs: Option<u64>) {}
}

/// Returns capability descriptors for every registered execution venue (for `/api/brokers/venues`).
pub fn list_broker_venues() -> Vec<BrokerVenueDescriptor> {
    ExecutionVenue::all()
        .iter()
        .copied()
        .map(|v| {
            let capabilities = match v {
                ExecutionVenue::LocalPaper => local_paper::capabilities(),
                ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                    ibkr_adapter::capabilities()
                }
                ExecutionVenue::BinanceSpotTestnet | ExecutionVenue::BinanceSpotLive => {
                    binance::spot_capabilities()
                }
                ExecutionVenue::BinanceFuturesTestnet | ExecutionVenue::BinanceFuturesLive => {
                    binance::futures_capabilities()
                }
                ExecutionVenue::BybitTestnet | ExecutionVenue::BybitLive => bybit::capabilities(),
                ExecutionVenue::OkxDemo | ExecutionVenue::OkxLive => okx::capabilities(),
                ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => alpaca::capabilities(),
                ExecutionVenue::DeribitTestnet | ExecutionVenue::DeribitLive => {
                    deribit::capabilities()
                }
            };
            BrokerVenueDescriptor {
                venue: v,
                label: v.label().to_string(),
                provider_id: v.provider_id().to_string(),
                is_live: v.is_live(),
                requires_credentials: v.requires_credentials(),
                requires_passphrase: v.requires_passphrase(),
                default_rest_url: v.default_rest_url().to_string(),
                default_ws_url: v.default_ws_url().to_string(),
                capabilities,
            }
        })
        .collect()
}

/// Factory constructing a concrete credential-backed `BrokerAdapter` for Crypto & Alpaca venues.
pub fn build_api_broker_adapter(
    venue: ExecutionVenue,
    credential_profile: Option<&str>,
    arm_live_trading: bool,
    endpoint_override: Option<&str>,
    allow_loopback_overrides: bool,
    vault: &Arc<dyn SecretVault>,
) -> Result<Box<dyn BrokerAdapter>> {
    build_api_broker_adapter_with_ws(
        venue,
        credential_profile,
        arm_live_trading,
        endpoint_override,
        None,
        allow_loopback_overrides,
        vault,
    )
}

/// Extended factory also accepting a loopback-validated private WebSocket override URL.
pub fn build_api_broker_adapter_with_ws(
    venue: ExecutionVenue,
    credential_profile: Option<&str>,
    arm_live_trading: bool,
    endpoint_override: Option<&str>,
    ws_endpoint_override: Option<&str>,
    allow_loopback_overrides: bool,
    vault: &Arc<dyn SecretVault>,
) -> Result<Box<dyn BrokerAdapter>> {
    let validated_override = validate_venue_arming(
        venue,
        arm_live_trading,
        endpoint_override,
        allow_loopback_overrides,
    )?;
    let validated_ws_override =
        validate_broker_ws_override(ws_endpoint_override, allow_loopback_overrides)?;
    let profile_id = credential_profile
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("{} requires a saved credential_profile", venue.label()))?;
    let creds = vault.load_broker_credentials(profile_id)?;
    let base_url = resolve_venue_base_url(venue, validated_override.as_deref());
    let ws_url = resolve_venue_ws_url(venue, validated_ws_override.as_deref());

    match venue {
        ExecutionVenue::BinanceSpotTestnet | ExecutionVenue::BinanceSpotLive => Ok(Box::new(
            BinanceSpotAdapter::new(venue, creds, base_url, arm_live_trading).with_ws_url(ws_url),
        )),
        ExecutionVenue::BinanceFuturesTestnet | ExecutionVenue::BinanceFuturesLive => Ok(Box::new(
            BinanceUsdmFuturesAdapter::new(venue, creds, base_url, arm_live_trading)
                .with_ws_url(ws_url),
        )),
        ExecutionVenue::BybitTestnet | ExecutionVenue::BybitLive => Ok(Box::new(
            BybitAdapter::new(venue, creds, base_url, arm_live_trading).with_ws_url(ws_url),
        )),
        ExecutionVenue::OkxDemo | ExecutionVenue::OkxLive => Ok(Box::new(
            OkxAdapter::new(venue, creds, base_url, arm_live_trading)?.with_ws_url(ws_url),
        )),
        ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => Ok(Box::new(
            AlpacaAdapter::new(venue, creds, base_url, arm_live_trading).with_ws_url(ws_url),
        )),
        ExecutionVenue::DeribitTestnet | ExecutionVenue::DeribitLive => Ok(Box::new(
            DeribitAdapter::new(venue, creds, base_url, arm_live_trading).with_ws_url(ws_url),
        )),
        ExecutionVenue::LocalPaper | ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
            bail!(
                "{} is initialized via its dedicated local/TWS constructor",
                venue.label()
            )
        }
    }
}

/// Convenience helper for wrapping an `IbkrConfig` in `IbkrTwsAdapter`.
pub fn build_ibkr_adapter(venue: ExecutionVenue, cfg: IbkrConfig) -> IbkrTwsAdapter {
    IbkrTwsAdapter::new(venue, cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_arming_and_loopback_override_locks_apply_to_all_venues() {
        for v in ExecutionVenue::all().iter().copied() {
            if v.is_live() {
                assert!(
                    validate_venue_arming(v, false, None, false).is_err(),
                    "Expected {} to reject disarmed live trading",
                    v.label()
                );
                assert!(validate_venue_arming(v, true, None, false).is_ok());
            } else {
                assert!(validate_venue_arming(v, false, None, false).is_ok());
            }
            assert!(
                validate_venue_arming(v, true, Some("http://127.0.0.1:9000"), false).is_err(),
                "Expected endpoint_override to fail when allow_loopback_overrides=false"
            );
            assert!(
                validate_venue_arming(
                    v,
                    true,
                    Some("http://127.0.0.1:pass@evil.example:9000"),
                    true
                )
                .is_err(),
                "Expected userinfo bypass to be rejected"
            );
            assert!(validate_venue_arming(v, true, Some("http://127.0.0.1:9000"), true).is_ok());
        }
        assert_eq!(list_broker_venues().len(), ExecutionVenue::all().len());
    }
}
