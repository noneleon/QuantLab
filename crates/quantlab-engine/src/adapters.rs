use futures_util::StreamExt;
use quantlab_core::{now_ns, OrderBookLevel, OrderBookSnapshot, Tick};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketFeedSource {
    SimulatedTick,
    BinanceWs,
    BinanceHftL2,
    IbkrTws,
}

impl Default for MarketFeedSource {
    fn default() -> Self {
        Self::SimulatedTick
    }
}

#[derive(Debug, Clone)]
pub struct LiveMarketPacket {
    pub tick: Tick,
    pub orderbook: Option<OrderBookSnapshot>,
    /// Strictly sequential (+1) packet/trade identifier when provided by feed (e.g. Binance `aggTrade` `a`).
    pub seq_id: Option<i64>,
    /// Monotonic order-book update identifier when provided by feed (e.g. `lastUpdateId` / `u`).
    pub book_update_id: Option<i64>,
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
