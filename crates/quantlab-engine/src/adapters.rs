use futures_util::StreamExt;
use quantlab_core::{now_ns, OrderBookLevel, OrderBookSnapshot, Tick};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum MarketFeedSource {
    #[default]
    SimulatedTick,
    BinanceWs,
    BinanceHftL2,
    BybitWs,
    OkxWs,
    AlpacaWs,
    IbkrTws,
}

#[derive(Debug, Clone)]
pub struct LiveMarketPacket {
    pub tick: Tick,
    pub orderbook: Option<OrderBookSnapshot>,
    /// Strictly sequential (+1) packet/trade identifier when provided by feed (e.g. Binance `aggTrade` `a`).
    pub seq_id: Option<i64>,
    /// Monotonic order-book update identifier when provided by feed (e.g. `lastUpdateId` / `u`).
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
            latency_class: "5–35 μs (O(1) in-process)".into(),
            description: "Streaming Stoikov Microprice, L1/L5 OBI, Cont-Kukanov-Stoikov OFI, VPIN order-flow toxicity, Kyle's Lambda, multi-level L2 walk-the-book VWAP depth sweeps, FIFO queue depletion, Post-Only/IOC/FOK, Maker rebates (-0.2 bps), and microsecond gateway latency simulation.".into(),
            endpoint: "in-process://hft-microstructure-matcher".into(),
        },
        AdapterDescriptor {
            id: "paper-matching".into(),
            name: "QuantLab Rust Multi-Asset Paper Matching Engine".into(),
            category: "broker".into(),
            status: "active".into(),
            latency_class: "< 50 μs (in-process)".into(),
            description: "Deterministic L1/L2 multi-asset matching engine with SymbolProperties contract multipliers, tick/lot quantization, margin accounting, pre-trade risk gate and instant kill switch.".into(),
            endpoint: "in-process://matching-engine".into(),
        },
        AdapterDescriptor {
            id: "live-feed-recorder".into(),
            name: "Background Live Market Data Recorder (Snappy Parquet L1/L2)".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "Buffered async flush + daily UTC rotation".into(),
            description: "Captures real-time Binance L1/L2 WebSocket and IBKR TWS L1/Tick-by-Tick streams into daily-rotated Snappy Apache Parquet archives tagged `live_recorded` with sequence-gap detection.".into(),
            endpoint: "in-process://live-feed-recorder".into(),
        },
        AdapterDescriptor {
            id: "sim-tick-feed".into(),
            name: "Sub-Millisecond Synthetic HFT OrderBook & Tick Feed".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "1ms – 500ms configurable".into(),
            description: "Real-time Hawkes-style simulated microstructure tick & 5-level L2 book stream for testing HFT and dynamic strategies down to 1ms cadence.".into(),
            endpoint: "in-process://sim-feed".into(),
        },
        AdapterDescriptor {
            id: "binance-hft-l2".into(),
            name: "Binance Vision HFT Combined L2 Stream (depth5@100ms + aggTrade)".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "1–25 ms (TLS combined L2 stream)".into(),
            description: "Multiplexed Rust tokio-tungstenite L2 5-level order-book + real-time aggressive trade stream feeding live OBI, OFI, Microprice, and VPIN toxicity without API keys.".into(),
            endpoint: "wss://data-stream.binance.vision/stream?streams=<sym>@depth5@100ms/<sym>@aggTrade".into(),
        },
        AdapterDescriptor {
            id: "binance-ws".into(),
            name: "Binance Vision Public WebSocket (bookTicker)".into(),
            category: "market_data".into(),
            status: "pluggable_ready".into(),
            latency_class: "1–30 ms (network)".into(),
            description: "Direct Rust tokio-tungstenite TLS WebSocket feed via global data-stream.binance.vision for real-time crypto L1 best bid/ask ticks (no API key required).".into(),
            endpoint: "wss://data-stream.binance.vision/ws/<symbol>@bookTicker".into(),
        },
        AdapterDescriptor {
            id: "ibkr-gateway".into(),
            name: "Interactive Brokers TWS / IB Gateway (L1 + Tick-by-Tick HFT)".into(),
            category: "broker_and_data".into(),
            status: "active".into(),
            latency_class: "1–15 ms (native Rust v157..176 TCP socket)".into(),
            description: "Native pure-Rust IBKR TWS & IB Gateway binary socket client (Paper 7497/4002 & Armed Live 7496/4001) with DU* account isolation, pre-trade risk gate, L1 & Tick-by-Tick BidAsk HFT streaming, two-sided quote syncing, bracket orders, and instant kill switch.".into(),
            endpoint: "tcp://127.0.0.1:7497 (Paper) | 7496 (Live)".into(),
        },
    ]
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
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

/// Validates a market data symbol against `^[A-Z0-9._/-]{1,24}$` (after trimming and uppercasing),
/// blocking URL/path/query injection and control characters.
pub fn validate_market_symbol(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim().to_uppercase();
    if trimmed.is_empty() || trimmed.len() > 24 {
        anyhow::bail!("Invalid market symbol length '{trimmed}': expected 1..=24 characters");
    }
    if trimmed.contains("..") || trimmed.starts_with('-') || trimmed.starts_with('/') {
        anyhow::bail!("Invalid market symbol syntax '{trimmed}'");
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
    {
        anyhow::bail!("Invalid market symbol '{trimmed}': must match ^[A-Z0-9._/-]{{1,24}}$");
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

/// Spawns a live Binance public bookTicker WebSocket reader forwarding real ticks into the Rust Engine.
pub async fn stream_binance_book_ticker(
    symbol: String,
    tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (sym_upper, lower) = normalize_binance_stream_symbol(&symbol)?;
    let url = format!("wss://data-stream.binance.vision/ws/{lower}@bookTicker");
    stream_binance_book_ticker_url(sym_upper, &url, tx, stop_rx).await
}

pub async fn stream_binance_book_ticker_url(
    sym_upper: String,
    url: &str,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (ws_stream, _) = connect_async(url).await?;
    let (_, mut read) = ws_stream.split();

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            msg = read.next() => {
                let Some(Ok(frame)) = msg else { break; };
                if let tokio_tungstenite::tungstenite::Message::Text(txt) = frame {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt) {
                        let bid = v["b"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                        let ask = v["a"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                        let bid_sz = v["B"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(1.0);
                        let ask_sz = v["A"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(1.0);
                        let update_id = v["u"].as_i64();
                        let seq_id = v.get("seq").and_then(|x| x.as_i64());
                        if bid > 0.0 && ask > 0.0 {
                            let tick = Tick {
                                symbol: sym_upper.clone(),
                                ts_ns: now_ns(),
                                price: (bid + ask) * 0.5,
                                size: (bid_sz + ask_sz) * 0.1,
                                bid,
                                ask,
                                bid_size: bid_sz,
                                ask_size: ask_sz,
                            };
                            if tx
                                .send(LiveMarketPacket {
                                    tick,
                                    orderbook: None,
                                    seq_id,
                                    book_update_id: update_id,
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
                }
            }
        }
    }
    Ok(())
}

/// Multiplexed Binance Vision HFT L2 stream combining `@depth5@100ms` (real 5-level order book)
/// and `@aggTrade` (real aggressive trades with buyer-maker classification) into live HFT packets.
pub async fn stream_binance_hft_l2(
    symbol: String,
    tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (sym_upper, lower) = normalize_binance_stream_symbol(&symbol)?;
    let url = format!(
        "wss://data-stream.binance.vision/stream?streams={lower}@depth5@100ms/{lower}@aggTrade"
    );
    stream_binance_hft_l2_url(sym_upper, &url, tx, stop_rx).await
}

pub async fn stream_binance_hft_l2_url(
    sym_upper: String,
    url: &str,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (ws_stream, _) = connect_async(url).await?;
    let (_, mut read) = ws_stream.split();

    let mut latest_book: Option<OrderBookSnapshot> = None;
    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            msg = read.next() => {
                let Some(Ok(frame)) = msg else { break; };
                let tokio_tungstenite::tungstenite::Message::Text(txt) = frame else { continue; };
                let Ok(root) = serde_json::from_str::<serde_json::Value>(&txt) else { continue; };
                let stream_name = root["stream"].as_str().unwrap_or("");
                let data = &root["data"];
                let ts_ns = data
                    .get("E")
                    .or_else(|| data.get("T"))
                    .and_then(|v| v.as_i64())
                    .map(|ms| ms.saturating_mul(1_000_000))
                    .filter(|&ns| ns > 0)
                    .unwrap_or_else(now_ns);

                if stream_name.contains("@depth5") {
                    let mut bids = Vec::with_capacity(5);
                    let mut asks = Vec::with_capacity(5);
                    if let Some(b_arr) = data["bids"].as_array() {
                        for item in b_arr.iter().take(5) {
                            let px = item.get(0).and_then(|x| x.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                            let sz = item.get(1).and_then(|x| x.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                            if px > 0.0 {
                                bids.push(OrderBookLevel { price: px, size: sz });
                            }
                        }
                    }
                    if let Some(a_arr) = data["asks"].as_array() {
                        for item in a_arr.iter().take(5) {
                            let px = item.get(0).and_then(|x| x.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                            let sz = item.get(1).and_then(|x| x.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                            if px > 0.0 {
                                asks.push(OrderBookLevel { price: px, size: sz });
                            }
                        }
                    }
                    let update_id = data.get("lastUpdateId").and_then(|v| v.as_i64());
                    let seq_id = data.get("seq").and_then(|v| v.as_i64());
                    if let (Some(b0), Some(a0)) = (bids.first(), asks.first()) {
                        best_bid = b0.price;
                        best_bid_sz = b0.size.max(1e-8);
                        best_ask = a0.price;
                        best_ask_sz = a0.size.max(1e-8);
                        let ob = OrderBookSnapshot {
                            symbol: sym_upper.clone(),
                            ts_ns,
                            bids,
                            asks,
                        };
                        latest_book = Some(ob.clone());
                        let tick = Tick {
                            symbol: sym_upper.clone(),
                            ts_ns,
                            price: (best_bid + best_ask) * 0.5,
                            size: 0.0,
                            bid: best_bid,
                            ask: best_ask,
                            bid_size: best_bid_sz,
                            ask_size: best_ask_sz,
                        };
                        if tx
                            .send(LiveMarketPacket {
                                tick,
                                orderbook: Some(ob),
                                seq_id,
                                book_update_id: update_id,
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
                } else if stream_name.contains("@aggTrade") {
                    let trade_px = data["p"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                    let trade_sz = data["q"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                    let buyer_is_maker = data["m"].as_bool().unwrap_or(false);
                    let agg_trade_id = data.get("a").and_then(|v| v.as_i64());
                    if trade_px > 0.0 && trade_sz > 0.0 {
                        let bid = if best_bid > 0.0 {
                            best_bid
                        } else if buyer_is_maker {
                            trade_px
                        } else {
                            trade_px * 0.99995
                        };
                        let ask = if best_ask > 0.0 {
                            best_ask
                        } else if !buyer_is_maker {
                            trade_px
                        } else {
                            trade_px * 1.00005
                        };
                        let tick = Tick {
                            symbol: sym_upper.clone(),
                            ts_ns,
                            price: trade_px,
                            size: trade_sz,
                            bid,
                            ask,
                            bid_size: best_bid_sz,
                            ask_size: best_ask_sz,
                        };
                        if tx
                            .send(LiveMarketPacket {
                                tick,
                                orderbook: latest_book.clone(),
                                seq_id: agg_trade_id,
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
            }
        }
    }
    Ok(())
}

/// Streams real-time Bybit V5 public `tickers.{sym}` and optional `orderbook.50.{sym}` snapshots/deltas.
pub async fn stream_bybit_public_ws(
    symbol: String,
    is_testnet: bool,
    depth_l2: bool,
    tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let sym_upper = validate_market_symbol(&symbol)?.replace(['-', '/'], "");
    let url = if is_testnet {
        "wss://stream-testnet.bybit.com/v5/public/linear"
    } else {
        "wss://stream.bybit.com/v5/public/linear"
    };
    stream_bybit_public_ws_url(sym_upper, url, depth_l2, tx, stop_rx).await
}

pub async fn stream_bybit_public_ws_url(
    sym_upper: String,
    url: &str,
    depth_l2: bool,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let mut args = vec![format!("tickers.{sym_upper}")];
    if depth_l2 {
        args.push(format!("orderbook.50.{sym_upper}"));
    }
    let sub = serde_json::json!({ "op": "subscribe", "args": args });
    write.send(Message::Text(sub.to_string().into())).await?;

    let mut book_sync = L2DiffDepthSynchronizer::new(&sym_upper);
    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;
    let mut latest_book: Option<OrderBookSnapshot> = None;
    let mut ping_iv = tokio::time::interval(std::time::Duration::from_secs(20));
    ping_iv.tick().await;

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            _ = ping_iv.tick() => {
                if write.send(Message::Text(r#"{"op":"ping"}"#.into())).await.is_err() {
                    break;
                }
            }
            msg = read.next() => {
                let Some(Ok(frame)) = msg else { break; };
                let Message::Text(txt) = frame else { continue; };
                let Ok(root) = serde_json::from_str::<serde_json::Value>(&txt) else { continue; };
                let topic = root.get("topic").and_then(|v| v.as_str()).unwrap_or("");
                let data = &root["data"];
                let ts_ns = root
                    .get("ts")
                    .and_then(|v| v.as_i64())
                    .map(|ms| ms.saturating_mul(1_000_000))
                    .filter(|&ns| ns > 0)
                    .unwrap_or_else(now_ns);

                if topic.starts_with("orderbook.") {
                    let is_snapshot = root.get("type").and_then(|v| v.as_str()) == Some("snapshot");
                    let parse_side = |key: &str| -> Vec<(f64, f64)> {
                        let mut levels = Vec::new();
                        if let Some(arr) = data.get(key).and_then(|x| x.as_array()) {
                            for lvl in arr {
                                let px_opt = lvl
                                    .get(0)
                                    .and_then(|x| x.as_str())
                                    .and_then(|s| s.parse::<f64>().ok());
                                let sz_opt = lvl
                                    .get(1)
                                    .and_then(|x| x.as_str())
                                    .and_then(|s| s.parse::<f64>().ok());
                                if let (Some(px), Some(sz)) = (px_opt, sz_opt) {
                                    levels.push((px, sz.max(0.0)));
                                }
                            }
                        }
                        levels
                    };
                    let bid_updates = parse_side("b");
                    let ask_updates = parse_side("a");
                    let seq_id = data.get("seq").and_then(|v| v.as_i64());
                    let update_id = data.get("u").and_then(|v| v.as_i64());

                    // Bybit V5 uses `"type":"snapshot"` (or `"u":1` on engine restart) for full L2 state,
                    // and `"type":"delta"` with monotonic `"u"` (+1 per book update) for incremental diffs.
                    let ob_opt = if is_snapshot || update_id == Some(1) {
                        let snap_u = update_id.or(seq_id).unwrap_or(1);
                        Some(book_sync.apply_snapshot(snap_u, ts_ns, &bid_updates, &ask_updates, 5))
                    } else {
                        let final_u = update_id
                            .or(seq_id)
                            .unwrap_or_else(|| book_sync.last_update_id.unwrap_or(0) + 1);
                        let first_u = data
                            .get("U")
                            .and_then(|v| v.as_i64())
                            .unwrap_or(final_u);
                        let out = book_sync.apply_diff(
                            L2DiffDepthEvent {
                                first_update_id: first_u,
                                final_update_id: final_u,
                                ts_ns,
                                bids: bid_updates,
                                asks: ask_updates,
                            },
                            5,
                        );
                        if book_sync.needs_resync {
                            let resub = serde_json::json!({
                                "op": "subscribe",
                                "args": [format!("orderbook.50.{sym_upper}")]
                            });
                            let _ = write.send(Message::Text(resub.to_string().into())).await;
                        }
                        out
                    };

                    if let Some(ob) = ob_opt {
                        if let (Some(b0), Some(a0)) = (ob.bids.first(), ob.asks.first()) {
                            best_bid = b0.price;
                            best_bid_sz = b0.size.max(1e-8);
                            best_ask = a0.price;
                            best_ask_sz = a0.size.max(1e-8);
                            latest_book = Some(ob.clone());
                            let tick = Tick {
                                symbol: sym_upper.clone(),
                                ts_ns,
                                price: (best_bid + best_ask) * 0.5,
                                size: 0.0,
                                bid: best_bid,
                                ask: best_ask,
                                bid_size: best_bid_sz,
                                ask_size: best_ask_sz,
                            };
                            if tx
                                .send(LiveMarketPacket {
                                    tick,
                                    orderbook: Some(ob),
                                    seq_id,
                                    book_update_id: update_id,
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
                } else if topic.starts_with("tickers.") {
                    let bid = data.get("bid1Price").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_bid);
                    let ask = data.get("ask1Price").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_ask);
                    let bid_sz = data.get("bid1Size").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_bid_sz);
                    let ask_sz = data.get("ask1Size").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_ask_sz);
                    let last = data
                        .get("lastPrice")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(if bid > 0.0 && ask > 0.0 { (bid + ask) * 0.5 } else { 0.0 });
                    if last > 0.0 {
                        if bid > 0.0 { best_bid = bid; }
                        if ask > 0.0 { best_ask = ask; }
                        best_bid_sz = bid_sz.max(1e-8);
                        best_ask_sz = ask_sz.max(1e-8);
                        let eff_bid = if bid > 0.0 { bid } else { last };
                        let eff_ask = if ask > 0.0 { ask } else { last };
                        let tick = Tick {
                            symbol: sym_upper.clone(),
                            ts_ns,
                            price: last,
                            size: data.get("volume24h").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).map(|_| 0.0).unwrap_or(0.0),
                            bid: eff_bid,
                            ask: eff_ask,
                            bid_size: best_bid_sz,
                            ask_size: best_ask_sz,
                        };
                        let seq_id = root.get("cs").and_then(|v| v.as_i64());
                        let funding_rate_bps = data
                            .get("fundingRate")
                            .and_then(|v| {
                                v.as_str()
                                    .and_then(|s| s.parse::<f64>().ok())
                                    .or_else(|| v.as_f64())
                            })
                            .map(|r| r * 10_000.0);
                        let next_funding_ts_ns = data
                            .get("nextFundingTime")
                            .and_then(|v| {
                                v.as_str()
                                    .and_then(|s| s.parse::<i64>().ok())
                                    .or_else(|| v.as_i64())
                            })
                            .filter(|&ms| ms > 0)
                            .map(|ms| ms.saturating_mul(1_000_000));
                        if tx
                            .send(LiveMarketPacket {
                                tick,
                                orderbook: latest_book.clone(),
                                seq_id,
                                book_update_id: None,
                                funding_rate_bps,
                                next_funding_ts_ns,
                                option_chain: None,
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
    }
    Ok(())
}

/// Streams real-time OKX V5 public `tickers` and optional `books5` order-book snapshots.
pub async fn stream_okx_public_ws(
    symbol: String,
    is_demo: bool,
    depth_l2: bool,
    tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let sym_upper = validate_market_symbol(&symbol)?;
    let url = if is_demo {
        "wss://wspap.okx.com:8443/ws/v5/public?brokerId=9999"
    } else {
        "wss://ws.okx.com:8443/ws/v5/public"
    };
    stream_okx_public_ws_url(sym_upper, url, depth_l2, tx, stop_rx).await
}

pub async fn stream_okx_public_ws_url(
    sym_upper: String,
    url: &str,
    depth_l2: bool,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let mut args = vec![serde_json::json!({ "channel": "tickers", "instId": sym_upper })];
    if depth_l2 {
        args.push(serde_json::json!({ "channel": "books5", "instId": sym_upper }));
    }
    let sub = serde_json::json!({ "op": "subscribe", "args": args });
    write.send(Message::Text(sub.to_string().into())).await?;

    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;
    let mut latest_book: Option<OrderBookSnapshot> = None;
    let mut ping_iv = tokio::time::interval(std::time::Duration::from_secs(20));
    ping_iv.tick().await;

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            _ = ping_iv.tick() => {
                if write.send(Message::Text("ping".into())).await.is_err() {
                    break;
                }
            }
            msg = read.next() => {
                let Some(Ok(frame)) = msg else { break; };
                let Message::Text(txt) = frame else { continue; };
                if txt == "pong" {
                    continue;
                }
                let Ok(root) = serde_json::from_str::<serde_json::Value>(&txt) else { continue; };
                let channel = root.pointer("/arg/channel").and_then(|v| v.as_str()).unwrap_or("");
                let Some(arr) = root.get("data").and_then(|v| v.as_array()) else { continue; };

                for item in arr {
                    let ts_ns = item
                        .get("ts")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<i64>().ok())
                        .map(|ms| ms.saturating_mul(1_000_000))
                        .filter(|&ns| ns > 0)
                        .unwrap_or_else(now_ns);
                    if channel == "books5" {
                        let parse_lvls = |key: &str| -> Vec<OrderBookLevel> {
                            item.get(key)
                                .and_then(|v| v.as_array())
                                .map(|lvls| {
                                    lvls.iter()
                                        .take(5)
                                        .filter_map(|row| {
                                            let px = row.get(0)?.as_str()?.parse::<f64>().ok()?;
                                            let sz = row.get(1)?.as_str()?.parse::<f64>().ok()?;
                                            (px > 0.0).then_some(OrderBookLevel { price: px, size: sz })
                                        })
                                        .collect()
                                })
                                .unwrap_or_default()
                        };
                        let bids = parse_lvls("bids");
                        let asks = parse_lvls("asks");
                        if let (Some(b0), Some(a0)) = (bids.first(), asks.first()) {
                            best_bid = b0.price;
                            best_bid_sz = b0.size.max(1e-8);
                            best_ask = a0.price;
                            best_ask_sz = a0.size.max(1e-8);
                            let ob = OrderBookSnapshot {
                                symbol: sym_upper.clone(),
                                ts_ns,
                                bids,
                                asks,
                            };
                            latest_book = Some(ob.clone());
                            let tick = Tick {
                                symbol: sym_upper.clone(),
                                ts_ns,
                                price: (best_bid + best_ask) * 0.5,
                                size: 0.0,
                                bid: best_bid,
                                ask: best_ask,
                                bid_size: best_bid_sz,
                                ask_size: best_ask_sz,
                            };
                            let seq_id = item.get("seqId").and_then(|v| v.as_i64());
                            if tx
                                .send(LiveMarketPacket {
                                    tick,
                                    orderbook: Some(ob),
                                    seq_id,
                                    book_update_id: seq_id,
                                    funding_rate_bps: None,
                                    next_funding_ts_ns: None,
                                    option_chain: None,
                                })
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                        }
                    } else if channel == "tickers" {
                        let bid = item.get("bidPx").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_bid);
                        let ask = item.get("askPx").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_ask);
                        let bid_sz = item.get("bidSz").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_bid_sz);
                        let ask_sz = item.get("askSz").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(best_ask_sz);
                        let last = item
                            .get("last")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(if bid > 0.0 && ask > 0.0 { (bid + ask) * 0.5 } else { 0.0 });
                        let last_sz = item.get("lastSz").and_then(|v| v.as_str()).and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
                        if last > 0.0 {
                            if bid > 0.0 { best_bid = bid; }
                            if ask > 0.0 { best_ask = ask; }
                            best_bid_sz = bid_sz.max(1e-8);
                            best_ask_sz = ask_sz.max(1e-8);
                            let tick = Tick {
                                symbol: sym_upper.clone(),
                                ts_ns,
                                price: last,
                                size: last_sz,
                                bid: if bid > 0.0 { bid } else { last },
                                ask: if ask > 0.0 { ask } else { last },
                                bid_size: best_bid_sz,
                                ask_size: best_ask_sz,
                            };
                            if tx
                                .send(LiveMarketPacket {
                                    tick,
                                    orderbook: latest_book.clone(),
                                    seq_id: None,
                                    book_update_id: None,
                                    funding_rate_bps: None,
                                    next_funding_ts_ns: None,
                                    option_chain: None,
                                })
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Streams real-time Alpaca Market Data v2 (`quotes` + `trades`) over IEX.
pub async fn stream_alpaca_public_ws(
    symbol: String,
    api_key: String,
    api_secret: String,
    _is_live: bool,
    tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let sym_upper = validate_market_symbol(&symbol)?;
    let url = "wss://stream.data.alpaca.markets/v2/iex";
    stream_alpaca_public_ws_url(sym_upper, url, &api_key, &api_secret, tx, stop_rx).await
}

pub async fn stream_alpaca_public_ws_url(
    sym_upper: String,
    url: &str,
    api_key: &str,
    api_secret: &str,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let auth = serde_json::json!({
        "action": "auth",
        "key": api_key,
        "secret": api_secret,
    });
    write.send(Message::Text(auth.to_string().into())).await?;
    let sub = serde_json::json!({
        "action": "subscribe",
        "quotes": [sym_upper],
        "trades": [sym_upper],
    });
    write.send(Message::Text(sub.to_string().into())).await?;

    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            msg = read.next() => {
                let Some(Ok(frame)) = msg else { break; };
                let Message::Text(txt) = frame else { continue; };
                let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) else { continue; };
                let items: Vec<&serde_json::Value> = match val.as_array() {
                    Some(arr) => arr.iter().collect(),
                    None => vec![&val],
                };
                for item in items {
                    let typ = item.get("T").and_then(|v| v.as_str()).unwrap_or("");
                    let ts_ns = item
                        .get("t")
                        .and_then(|v| v.as_str())
                        .and_then(quantlab_core::parse_timestamp_ns)
                        .unwrap_or_else(now_ns);
                    let sym = item
                        .get("S")
                        .and_then(|v| v.as_str())
                        .unwrap_or(&sym_upper)
                        .to_uppercase();
                    if typ == "q" {
                        let bp = item.get("bp").and_then(|v| v.as_f64()).unwrap_or(0.0);
                        let ap = item.get("ap").and_then(|v| v.as_f64()).unwrap_or(0.0);
                        let bs = item.get("bs").and_then(|v| v.as_f64()).unwrap_or(1.0);
                        let a_s = item.get("as").and_then(|v| v.as_f64()).unwrap_or(1.0);
                        if bp > 0.0 && ap > 0.0 {
                            best_bid = bp;
                            best_ask = ap;
                            best_bid_sz = bs.max(1e-8);
                            best_ask_sz = a_s.max(1e-8);
                            let tick = Tick {
                                symbol: sym,
                                ts_ns,
                                price: (bp + ap) * 0.5,
                                size: 0.0,
                                bid: bp,
                                ask: ap,
                                bid_size: best_bid_sz,
                                ask_size: best_ask_sz,
                            };
                            if tx
                                .send(LiveMarketPacket {
                                    tick,
                                    orderbook: None,
                                    seq_id: None,
                                    book_update_id: None,
                                    funding_rate_bps: None,
                                    next_funding_ts_ns: None,
                                    option_chain: None,
                                })
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                        }
                    } else if typ == "t" {
                        let px = item.get("p").and_then(|v| v.as_f64()).unwrap_or(0.0);
                        let sz = item.get("s").and_then(|v| v.as_f64()).unwrap_or(0.0);
                        if px > 0.0 {
                            let bid = if best_bid > 0.0 { best_bid } else { px };
                            let ask = if best_ask > 0.0 { best_ask } else { px };
                            let tick = Tick {
                                symbol: sym,
                                ts_ns,
                                price: px,
                                size: sz,
                                bid,
                                ask,
                                bid_size: best_bid_sz,
                                ask_size: best_ask_sz,
                            };
                            if tx
                                .send(LiveMarketPacket {
                                    tick,
                                    orderbook: None,
                                    seq_id: item.get("i").and_then(|v| v.as_i64()),
                                    book_update_id: None,
                                    funding_rate_bps: None,
                                    next_funding_ts_ns: None,
                                    option_chain: None,
                                })
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
