pub mod alpaca_stream;
pub mod streams;

use quantlab_core::{OrderBookLevel, OrderBookSnapshot, Tick};
use serde::{Deserialize, Serialize};

pub use alpaca_stream::{stream_alpaca_public_ws, stream_alpaca_public_ws_url};
pub use streams::{
    stream_binance_book_ticker, stream_binance_book_ticker_url, stream_binance_hft_l2,
    stream_binance_hft_l2_url, stream_bybit_public_ws, stream_bybit_public_ws_url,
    stream_deribit_public_ws, stream_deribit_public_ws_url, stream_okx_public_ws,
    stream_okx_public_ws_url,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MarketFeedSource {
    #[default]
    SimulatedTick,
    BinanceWs,
    BinanceHftL2,
    BybitWs,
    OkxWs,
    DeribitWs,
    AlpacaWs,
    IbkrTws,
}

#[derive(Debug, Clone)]
pub struct LiveMarketPacket {
    pub tick: Tick,
    pub orderbook: Option<OrderBookSnapshot>,
    /// Strictly sequential (+1) packet/trade identifier when provided by feed (e.g. Binance `aggTrade` `a`).
    pub seq_id: Option<i64>,
    /// Monotonic order-book update identifier when provided by feed (e.g. `lastUpdateId` / `u` / `change_id`).
    pub book_update_id: Option<i64>,
    /// Live perpetual funding rate in basis points when reported by venue ticker stream.
    pub funding_rate_bps: Option<f64>,
    /// Next venue-scheduled funding settlement timestamp in epoch nanoseconds.
    pub next_funding_ts_ns: Option<i64>,
    /// Optional live option chain snapshot emitted by option chain feeds/recorders.
    pub option_chain: Option<std::sync::Arc<quantlab_core::OptionChainSnapshot>>,
}

/// Incremental L2 diff-depth update carrying exchange `firstUpdateId` (`U`) / `finalUpdateId` (`u`).
#[derive(Debug, Clone)]
pub struct L2DiffDepthEvent {
    pub first_update_id: i64,
    pub final_update_id: i64,
    pub ts_ns: i64,
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
}

/// Sequence-checked L2 diff-depth synchronizer enforcing `U <= last_update_id + 1 <= u`
/// continuity across snapshots and flagging `needs_resync` on sequence gaps.
#[derive(Debug, Clone, Default)]
pub struct L2DiffDepthSynchronizer {
    pub symbol: String,
    pub last_update_id: Option<i64>,
    pub gap_count: u64,
    pub needs_resync: bool,
    buffered_deltas: Vec<L2DiffDepthEvent>,
    bids: std::collections::BTreeMap<i64, f64>,
    asks: std::collections::BTreeMap<i64, f64>,
    price_scale: f64,
}

impl L2DiffDepthSynchronizer {
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into().trim().to_uppercase(),
            last_update_id: None,
            gap_count: 0,
            needs_resync: true,
            buffered_deltas: Vec::new(),
            bids: std::collections::BTreeMap::new(),
            asks: std::collections::BTreeMap::new(),
            price_scale: 1e6,
        }
    }

    fn key(&self, px: f64) -> i64 {
        (px * self.price_scale).round() as i64
    }

    fn apply_levels(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
        for &(px, sz) in bids {
            if px <= 0.0 {
                continue;
            }
            let k = self.key(px);
            if sz <= 1e-12 {
                self.bids.remove(&k);
            } else {
                self.bids.insert(k, sz);
            }
        }
        for &(px, sz) in asks {
            if px <= 0.0 {
                continue;
            }
            let k = self.key(px);
            if sz <= 1e-12 {
                self.asks.remove(&k);
            } else {
                self.asks.insert(k, sz);
            }
        }
    }

    pub fn apply_snapshot(
        &mut self,
        snapshot_update_id: i64,
        ts_ns: i64,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
        depth: usize,
    ) -> OrderBookSnapshot {
        self.bids.clear();
        self.asks.clear();
        self.apply_levels(bids, asks);
        self.last_update_id = Some(snapshot_update_id);
        self.needs_resync = false;
        let pending = std::mem::take(&mut self.buffered_deltas);
        for d in pending {
            if d.final_update_id <= snapshot_update_id {
                continue;
            }
            let _ = self.apply_diff(d, depth);
        }
        self.to_snapshot(ts_ns, depth)
    }

    pub fn apply_diff(&mut self, ev: L2DiffDepthEvent, depth: usize) -> Option<OrderBookSnapshot> {
        let Some(last_id) = self.last_update_id else {
            if self.buffered_deltas.len() < 1_024 {
                self.buffered_deltas.push(ev);
            }
            return None;
        };
        if ev.final_update_id <= last_id {
            return None;
        }
        if ev.first_update_id > last_id + 1 {
            self.gap_count = self.gap_count.saturating_add(1);
            self.needs_resync = true;
            self.last_update_id = None;
            self.buffered_deltas.clear();
            self.buffered_deltas.push(ev);
            return None;
        }
        self.apply_levels(&ev.bids, &ev.asks);
        self.last_update_id = Some(ev.final_update_id);
        Some(self.to_snapshot(ev.ts_ns, depth))
    }

    pub fn to_snapshot(&self, ts_ns: i64, depth: usize) -> OrderBookSnapshot {
        let max_d = depth.max(1);
        let bids = self
            .bids
            .iter()
            .rev()
            .take(max_d)
            .map(|(k, sz)| OrderBookLevel {
                price: (*k as f64) / self.price_scale,
                size: *sz,
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .take(max_d)
            .map(|(k, sz)| OrderBookLevel {
                price: (*k as f64) / self.price_scale,
                size: *sz,
            })
            .collect();
        OrderBookSnapshot {
            symbol: self.symbol.clone(),
            ts_ns,
            bids,
            asks,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdapterDescriptor {
    pub id: String,
    pub name: String,
    pub category: String,
    pub status: String,
    pub latency_class: String,
    pub description: String,
    pub endpoint: String,
}

pub fn list_available_adapters() -> Vec<AdapterDescriptor> {
    vec![
        AdapterDescriptor {
            id: "hft-microstructure-engine".into(),
            name: "QuantLab Rust HFT Microstructure & Walk-the-Book L2 Matching Engine".into(),
            category: "hft_engine".into(),
            status: "active".into(),
            latency_class: "5-35 us (O(1) in-process)".into(),
            description: "Streaming Stoikov Microprice, L1/L5 OBI, Cont-Kukanov-Stoikov OFI, VPIN order-flow toxicity, Kyle's Lambda, multi-level L2 walk-the-book VWAP depth sweeps, FIFO queue depletion, Post-Only/IOC/FOK, Maker rebates (-0.2 bps), and microsecond gateway latency simulation.".into(),
            endpoint: "in-process://hft-microstructure-matcher".into(),
        },
        AdapterDescriptor {
            id: "paper-matching".into(),
            name: "QuantLab Rust Multi-Asset Paper Matching Engine".into(),
            category: "broker".into(),
            status: "active".into(),
            latency_class: "< 50 us (in-process)".into(),
            description: "Deterministic L1/L2 multi-asset matching engine with SymbolProperties contract multipliers, tick/lot quantization, margin accounting, pre-trade risk gate and instant kill switch.".into(),
            endpoint: "in-process://matching-engine".into(),
        },
        AdapterDescriptor {
            id: "live-feed-recorder".into(),
            name: "Background Live Market Data Recorder (Snappy Parquet L1/L2)".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "Buffered async flush + daily UTC rotation".into(),
            description: "Captures real-time Binance, Bybit, OKX, Deribit L1/L2 WebSocket and IBKR TWS L1/Tick-by-Tick streams into daily-rotated Snappy Apache Parquet archives tagged `live_recorded` with sequence-gap detection.".into(),
            endpoint: "in-process://live-feed-recorder".into(),
        },
        AdapterDescriptor {
            id: "sim-tick-feed".into(),
            name: "Sub-Millisecond Synthetic HFT OrderBook & Tick Feed".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "1ms - 500ms configurable".into(),
            description: "Real-time Hawkes-style simulated microstructure tick & 5-level L2 book stream for testing HFT and dynamic strategies down to 1ms cadence.".into(),
            endpoint: "in-process://sim-feed".into(),
        },
        AdapterDescriptor {
            id: "binance-hft-l2".into(),
            name: "Binance Vision HFT Combined L2 Stream (depth@100ms + aggTrade)".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "1-25 ms (TLS combined L2 diff-depth stream)".into(),
            description: "Multiplexed Rust tokio-tungstenite L2 25-level sequence-validated diff-depth order-book + real-time aggressive trade stream feeding live OBI, OFI, Microprice, and VPIN toxicity without API keys.".into(),
            endpoint: "wss://data-stream.binance.vision/stream?streams=<sym>@depth@100ms/<sym>@aggTrade".into(),
        },
        AdapterDescriptor {
            id: "binance-ws".into(),
            name: "Binance Vision Public WebSocket (bookTicker)".into(),
            category: "market_data".into(),
            status: "pluggable_ready".into(),
            latency_class: "1-30 ms (network)".into(),
            description: "Direct Rust tokio-tungstenite TLS WebSocket feed via global data-stream.binance.vision for real-time crypto L1 best bid/ask ticks (no API key required).".into(),
            endpoint: "wss://data-stream.binance.vision/ws/<symbol>@bookTicker".into(),
        },
        AdapterDescriptor {
            id: "deribit-ws".into(),
            name: "Deribit v2 Public L2 Diff-Depth & Trade Stream (book + trades 100ms)".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "1-20 ms (JSON-RPC v2 L2 diff-depth)".into(),
            description: "Sequence-validated Deribit v2 public L2 order-book (`change_id`/`prev_change_id`) and real-time trade stream supporting crypto options, futures, and perpetuals.".into(),
            endpoint: "wss://www.deribit.com/ws/api/v2".into(),
        },
        AdapterDescriptor {
            id: "ibkr-gateway".into(),
            name: "Interactive Brokers TWS / IB Gateway (L1 + Tick-by-Tick HFT)".into(),
            category: "broker_and_data".into(),
            status: "active".into(),
            latency_class: "1-15 ms (native Rust v157..176 TCP socket)".into(),
            description: "Native pure-Rust IBKR TWS & IB Gateway binary socket client (Paper 7497/4002 & Armed Live 7496/4001) with DU* account isolation, pre-trade risk gate, L1 & Tick-by-Tick BidAsk HFT streaming, two-sided quote syncing, bracket orders, and instant kill switch.".into(),
            endpoint: "tcp://127.0.0.1:7497 (Paper) | 7496 (Live)".into(),
        },
    ]
}

/// Validates a market data symbol against `^[A-Z0-9._/-]{1,32}$` (after trimming and uppercasing),
/// blocking URL/path/query injection and control characters while supporting OCC/Deribit option symbols.
pub fn validate_market_symbol(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim().to_uppercase();
    if trimmed.is_empty() || trimmed.len() > 32 {
        anyhow::bail!("Invalid market symbol length '{trimmed}': expected 1..=32 characters");
    }
    if trimmed.contains("..") || trimmed.starts_with('-') || trimmed.starts_with('/') {
        anyhow::bail!("Invalid market symbol syntax '{trimmed}'");
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
    {
        anyhow::bail!("Invalid market symbol '{trimmed}': must match ^[A-Z0-9._/-]{{1,32}}$");
    }
    Ok(trimmed)
}

pub fn normalize_binance_stream_symbol(raw: &str) -> anyhow::Result<(String, String)> {
    let upper = validate_market_symbol(raw)?;
    let lower: String = upper
        .chars()
        .filter(|c| !matches!(c, '-' | '/' | '_' | '.'))
        .collect::<String>()
        .to_ascii_lowercase();
    if lower.len() < 2 || lower.len() > 24 || !lower.chars().all(|c| c.is_ascii_alphanumeric()) {
        anyhow::bail!("Invalid Binance stream symbol derived from '{raw}'");
    }
    Ok((upper, lower))
}

/// Validates an optional loopback WebSocket override URL (`ws://127.0.0.1:<port>/...` or `ws://localhost:<port>/...`)
/// used by deterministic local recorder tests so arbitrary remote SSRF or `@`-userinfo bypass targets cannot be injected.
pub fn validate_loopback_ws_override(url: &str) -> anyhow::Result<String> {
    let trimmed = url.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        anyhow::bail!("WebSocket override must be a valid ws:// loopback URI without whitespace");
    }
    let uri: tokio_tungstenite::tungstenite::http::Uri = trimmed
        .parse()
        .map_err(|_| anyhow::anyhow!("Invalid WebSocket override URI syntax"))?;
    if uri.scheme_str() != Some("ws") {
        anyhow::bail!("WebSocket override must use loopback ws:// scheme");
    }
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow::anyhow!("WebSocket override is missing host:port authority"))?;
    let auth_str = authority.as_str();
    if auth_str.contains('@') {
        anyhow::bail!("WebSocket override must not contain userinfo ('@') credentials");
    }
    let host = uri
        .host()
        .ok_or_else(|| anyhow::anyhow!("WebSocket override is missing host"))?;
    if !matches!(host, "127.0.0.1" | "localhost") {
        anyhow::bail!("WebSocket override host '{host}' must be loopback (127.0.0.1 or localhost)");
    }
    let port = uri.port_u16().ok_or_else(|| {
        anyhow::anyhow!("WebSocket override must specify an explicit numeric loopback port")
    })?;
    if port == 0 {
        anyhow::bail!("WebSocket override port must be between 1 and 65535");
    }
    let expected_auth = format!("{host}:{port}");
    if auth_str != expected_auth {
        anyhow::bail!(
            "WebSocket override authority '{auth_str}' must strictly match '{expected_auth}'"
        );
    }
    Ok(trimmed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_loopback_ws_override_blocks_userinfo_bypass_and_non_loopback_hosts() {
        assert!(validate_loopback_ws_override("ws://127.0.0.1:9001/stream").is_ok());
        assert!(validate_loopback_ws_override("ws://localhost:8080/ws?x=1").is_ok());

        for bad in [
            "ws://localhost:pass@evil.example.com/stream",
            "ws://127.0.0.1@evil.example.com:8080/stream",
            "ws://evil.example.com:9000/ws",
            "wss://127.0.0.1:9001/stream",
            "ws://127.0.0.1/stream",
            "ws://127.0.0.1:0/stream",
            "ws://[::1]:9001/stream",
            "ws://localhost.:9001/stream",
            "ws://127.0.0.1:abc/stream",
            "http://127.0.0.1:9001/stream",
        ] {
            assert!(
                validate_loopback_ws_override(bad).is_err(),
                "Expected override '{bad}' to be rejected"
            );
        }
    }
}
