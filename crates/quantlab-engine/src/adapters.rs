use futures_util::StreamExt;
use quantlab_core::{now_ns, Tick};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketFeedSource {
    SimulatedTick,
    BinanceWs,
    IbkrTws,
}

impl Default for MarketFeedSource {
    fn default() -> Self {
        Self::SimulatedTick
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
            id: "paper-matching".into(),
            name: "QuantLab Rust Paper Matching Engine".into(),
            category: "broker".into(),
            status: "active".into(),
            latency_class: "< 50 μs (in-process)".into(),
            description: "Deterministic L1/L2 simulated matching engine with slippage, fees, pre-trade risk gate and instant kill switch.".into(),
            endpoint: "in-process://matching-engine".into(),
        },
        AdapterDescriptor {
            id: "sim-tick-feed".into(),
            name: "Millisecond Synthetic OrderBook & Tick Feed".into(),
            category: "market_data".into(),
            status: "active".into(),
            latency_class: "10ms – 500ms configurable".into(),
            description: "Real-time simulated microstructure tick & 5-level L2 book stream for testing dynamic strategies at millisecond cadence.".into(),
            endpoint: "in-process://sim-feed".into(),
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
            name: "Interactive Brokers TWS / IB Gateway".into(),
            category: "broker_and_data".into(),
            status: "active".into(),
            latency_class: "1–15 ms (native Rust v100+ TCP socket)".into(),
            description: "Native pure-Rust IBKR TWS & IB Gateway binary socket client (Paper 7497/4002 & Armed Live 7496/4001) with DU* account isolation, pre-trade risk gate, L1 streaming, bracket orders, historical bar import, and instant kill switch.".into(),
            endpoint: "tcp://127.0.0.1:7497 (Paper) | 7496 (Live)".into(),
        },
    ]
}

/// Spawns a live Binance public bookTicker WebSocket reader forwarding real ticks into the Rust Paper Engine.
pub async fn stream_binance_book_ticker(
    symbol: String,
    tx: mpsc::Sender<Tick>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let lower = symbol.replace(['-', '/'], "").to_lowercase();
    let url = format!("wss://data-stream.binance.vision/ws/{lower}@bookTicker");
    let (ws_stream, _) = connect_async(&url).await?;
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
                        if bid > 0.0 && ask > 0.0 {
                            let tick = Tick {
                                symbol: symbol.to_uppercase(),
                                ts_ns: now_ns(),
                                price: (bid + ask) * 0.5,
                                size: (bid_sz + ask_sz) * 0.1,
                                bid,
                                ask,
                                bid_size: bid_sz,
                                ask_size: ask_sz,
                            };
                            if tx.send(tick).await.is_err() {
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
