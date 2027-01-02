use futures_util::{SinkExt, StreamExt};
use quantlab_core::{now_ns, Tick};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use super::{validate_market_symbol, LiveMarketPacket};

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
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let auth = json!({
        "action": "auth",
        "key": api_key,
        "secret": api_secret,
    });
    write.send(Message::Text(auth.to_string().into())).await?;
    let sub = json!({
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
                let Ok(val) = serde_json::from_str::<Value>(&txt) else { continue; };
                let items: Vec<&Value> = match val.as_array() {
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
