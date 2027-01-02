use futures_util::{SinkExt, StreamExt};
use quantlab_core::{now_ns, OrderBookSnapshot, Tick};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use super::{
    normalize_binance_stream_symbol, validate_market_symbol, L2DiffDepthEvent,
    L2DiffDepthSynchronizer, LiveMarketPacket,
};

const DEFAULT_SYNC_L2_LEVELS: usize = 25;

fn parse_num(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
}

fn parse_two_col_levels(arr_opt: Option<&Vec<Value>>) -> Vec<(f64, f64)> {
    let Some(arr) = arr_opt else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for row in arr {
        if let (Some(px), Some(sz)) = (
            row.get(0).and_then(parse_num),
            row.get(1).and_then(parse_num),
        ) {
            if px > 0.0 && px.is_finite() && sz.is_finite() {
                out.push((px, sz.max(0.0)));
            }
        }
    }
    out
}

/// Parses Deribit L2 book entries supporting both `["new"|"change"|"delete", price, amount]`
/// 3-element tuples and `[price, amount]` 2-element snapshot pairs.
fn parse_deribit_levels(arr_opt: Option<&Vec<Value>>) -> Vec<(f64, f64)> {
    let Some(arr) = arr_opt else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for row in arr {
        let Some(items) = row.as_array() else {
            continue;
        };
        if items.len() >= 3 && items[0].is_string() {
            let action = items[0].as_str().unwrap_or("change");
            if let (Some(px), Some(sz)) = (parse_num(&items[1]), parse_num(&items[2])) {
                if px > 0.0 && px.is_finite() {
                    let eff_sz = if action.eq_ignore_ascii_case("delete") {
                        0.0
                    } else {
                        sz.max(0.0)
                    };
                    out.push((px, eff_sz));
                }
            }
        } else if items.len() >= 2 {
            if let (Some(px), Some(sz)) = (parse_num(&items[0]), parse_num(&items[1])) {
                if px > 0.0 && px.is_finite() && sz.is_finite() {
                    out.push((px, sz.max(0.0)));
                }
            }
        }
    }
    out
}

async fn fetch_binance_depth_snapshot(
    sym_upper: &str,
) -> Option<(i64, Vec<(f64, f64)>, Vec<(f64, f64)>)> {
    let url = format!("https://data-api.binance.vision/api/v3/depth?symbol={sym_upper}&limit=50");
    let resp = crate::http::http_request_with_retry(
        "binance",
        "GET",
        &url,
        &[],
        None,
        Some(Duration::from_secs(4)),
        1,
    )
    .await
    .ok()?;
    if !resp.is_success() {
        return None;
    }
    let val: Value = serde_json::from_slice(&resp.body).ok()?;
    let last_id = val.get("lastUpdateId")?.as_i64()?;
    let bids = parse_two_col_levels(val.get("bids").and_then(|v| v.as_array()));
    let asks = parse_two_col_levels(val.get("asks").and_then(|v| v.as_array()));
    Some((last_id, bids, asks))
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
                if let Message::Text(txt) = frame {
                    if let Ok(v) = serde_json::from_str::<Value>(&txt) {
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

/// Multiplexed Binance Vision HFT L2 stream combining `@depth@100ms` (25-level sequence-validated
/// incremental diff-depth order book) and `@aggTrade` (real aggressive trades) into live HFT packets.
pub async fn stream_binance_hft_l2(
    symbol: String,
    tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (sym_upper, lower) = normalize_binance_stream_symbol(&symbol)?;
    let url = format!(
        "wss://data-stream.binance.vision/stream?streams={lower}@depth@100ms/{lower}@aggTrade"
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

    let is_remote_tls = url.trim_start().starts_with("wss://");
    let mut book_sync = L2DiffDepthSynchronizer::new(&sym_upper);
    let mut latest_book: Option<OrderBookSnapshot> = None;
    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;

    if is_remote_tls {
        if let Some((snap_id, bids, asks)) = fetch_binance_depth_snapshot(&sym_upper).await {
            let ob =
                book_sync.apply_snapshot(snap_id, now_ns(), &bids, &asks, DEFAULT_SYNC_L2_LEVELS);
            if let (Some(b0), Some(a0)) = (ob.bids.first(), ob.asks.first()) {
                best_bid = b0.price;
                best_bid_sz = b0.size.max(1e-8);
                best_ask = a0.price;
                best_ask_sz = a0.size.max(1e-8);
                latest_book = Some(ob);
            }
        }
    }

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
                let Ok(root) = serde_json::from_str::<Value>(&txt) else { continue; };
                let stream_name = root.get("stream").and_then(|v| v.as_str()).unwrap_or("");
                let data = root.get("data").unwrap_or(&root);
                let ev_type = data.get("e").and_then(|v| v.as_str()).unwrap_or("");
                let ts_ns = data
                    .get("E")
                    .or_else(|| data.get("T"))
                    .and_then(|v| v.as_i64())
                    .map(|ms| ms.saturating_mul(1_000_000))
                    .filter(|&ns| ns > 0)
                    .unwrap_or_else(now_ns);

                let is_snapshot = stream_name.contains("@depth5")
                    || stream_name.contains("@depth10")
                    || stream_name.contains("@depth20")
                    || data.get("lastUpdateId").is_some()
                    || data.get("type").and_then(|v| v.as_str()) == Some("snapshot");
                let is_diff_depth = !is_snapshot
                    && (ev_type == "depthUpdate"
                        || stream_name.contains("@depth")
                        || (data.get("U").is_some() && data.get("u").is_some()));

                if is_snapshot || is_diff_depth {
                    let bids = parse_two_col_levels(
                        data.get("b")
                            .or_else(|| data.get("bids"))
                            .and_then(|v| v.as_array()),
                    );
                    let asks = parse_two_col_levels(
                        data.get("a")
                            .or_else(|| data.get("asks"))
                            .and_then(|v| v.as_array()),
                    );
                    let seq_id = data.get("seq").and_then(|v| v.as_i64());

                    let (ob_opt, update_id) = if is_snapshot {
                        let snap_u = data
                            .get("lastUpdateId")
                            .or_else(|| data.get("u"))
                            .and_then(|v| v.as_i64())
                            .unwrap_or(1);
                        let ob = book_sync.apply_snapshot(
                            snap_u,
                            ts_ns,
                            &bids,
                            &asks,
                            DEFAULT_SYNC_L2_LEVELS,
                        );
                        let out_id = data
                            .get("lastUpdateId")
                            .or_else(|| data.get("u"))
                            .and_then(|v| v.as_i64());
                        (Some(ob), out_id)
                    } else {
                        let final_u = data
                            .get("u")
                            .and_then(|v| v.as_i64())
                            .unwrap_or_else(|| book_sync.last_update_id.unwrap_or(0) + 1);
                        let first_u = data
                            .get("pu")
                            .and_then(|v| v.as_i64())
                            .map(|pu| pu + 1)
                            .or_else(|| data.get("U").and_then(|v| v.as_i64()))
                            .unwrap_or(final_u);
                        let out = book_sync.apply_diff(
                            L2DiffDepthEvent {
                                first_update_id: first_u,
                                final_update_id: final_u,
                                ts_ns,
                                bids,
                                asks,
                            },
                            DEFAULT_SYNC_L2_LEVELS,
                        );
                        if book_sync.needs_resync && is_remote_tls && book_sync.gap_count > 0 {
                            if let Some((snap_id, sb, sa)) =
                                fetch_binance_depth_snapshot(&sym_upper).await
                            {
                                let ob = book_sync.apply_snapshot(
                                    snap_id,
                                    ts_ns,
                                    &sb,
                                    &sa,
                                    DEFAULT_SYNC_L2_LEVELS,
                                );
                                (Some(ob), Some(snap_id))
                            } else {
                                (out, Some(final_u))
                            }
                        } else {
                            (out, Some(final_u))
                        }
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
                } else if stream_name.contains("@aggTrade") || ev_type == "aggTrade" {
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
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let mut args = vec![format!("tickers.{sym_upper}")];
    if depth_l2 {
        args.push(format!("orderbook.50.{sym_upper}"));
    }
    let sub = json!({ "op": "subscribe", "args": args });
    write.send(Message::Text(sub.to_string().into())).await?;

    let mut book_sync = L2DiffDepthSynchronizer::new(&sym_upper);
    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;
    let mut latest_book: Option<OrderBookSnapshot> = None;
    let mut ping_iv = tokio::time::interval(Duration::from_secs(20));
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
                let Ok(root) = serde_json::from_str::<Value>(&txt) else { continue; };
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
                    let bid_updates = parse_two_col_levels(data.get("b").and_then(|x| x.as_array()));
                    let ask_updates = parse_two_col_levels(data.get("a").and_then(|x| x.as_array()));
                    let seq_id = data.get("seq").and_then(|v| v.as_i64());
                    let update_id = data.get("u").and_then(|v| v.as_i64());

                    let ob_opt = if is_snapshot || update_id == Some(1) {
                        let snap_u = update_id.or(seq_id).unwrap_or(1);
                        Some(book_sync.apply_snapshot(
                            snap_u,
                            ts_ns,
                            &bid_updates,
                            &ask_updates,
                            DEFAULT_SYNC_L2_LEVELS,
                        ))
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
                            DEFAULT_SYNC_L2_LEVELS,
                        );
                        if book_sync.needs_resync {
                            let resub = json!({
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
                    let bid = data.get("bid1Price").and_then(parse_num).unwrap_or(best_bid);
                    let ask = data.get("ask1Price").and_then(parse_num).unwrap_or(best_ask);
                    let bid_sz = data.get("bid1Size").and_then(parse_num).unwrap_or(best_bid_sz);
                    let ask_sz = data.get("ask1Size").and_then(parse_num).unwrap_or(best_ask_sz);
                    let last = data
                        .get("lastPrice")
                        .and_then(parse_num)
                        .unwrap_or(if bid > 0.0 && ask > 0.0 { (bid + ask) * 0.5 } else { 0.0 });
                    if last > 0.0 {
                        if bid > 0.0 {
                            best_bid = bid;
                        }
                        if ask > 0.0 {
                            best_ask = ask;
                        }
                        best_bid_sz = bid_sz.max(1e-8);
                        best_ask_sz = ask_sz.max(1e-8);
                        let eff_bid = if bid > 0.0 { bid } else { last };
                        let eff_ask = if ask > 0.0 { ask } else { last };
                        let tick = Tick {
                            symbol: sym_upper.clone(),
                            ts_ns,
                            price: last,
                            size: 0.0,
                            bid: eff_bid,
                            ask: eff_ask,
                            bid_size: best_bid_sz,
                            ask_size: best_ask_sz,
                        };
                        let seq_id = root.get("cs").and_then(|v| v.as_i64());
                        let funding_rate_bps = data
                            .get("fundingRate")
                            .and_then(parse_num)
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

/// Streams real-time OKX V5 public `tickers` and incremental `books` L2 order-book updates
/// validated via `L2DiffDepthSynchronizer` (`prevSeqId` / `seqId` continuity + auto-resync).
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
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let mut args = vec![json!({ "channel": "tickers", "instId": sym_upper })];
    if depth_l2 {
        args.push(json!({ "channel": "books", "instId": sym_upper }));
    }
    let sub = json!({ "op": "subscribe", "args": args });
    write.send(Message::Text(sub.to_string().into())).await?;

    let mut book_sync = L2DiffDepthSynchronizer::new(&sym_upper);
    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;
    let mut latest_book: Option<OrderBookSnapshot> = None;
    let mut ping_iv = tokio::time::interval(Duration::from_secs(20));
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
                let Ok(root) = serde_json::from_str::<Value>(&txt) else { continue; };
                let channel = root.pointer("/arg/channel").and_then(|v| v.as_str()).unwrap_or("");
                let action = root.get("action").and_then(|v| v.as_str()).unwrap_or("");
                let Some(arr) = root.get("data").and_then(|v| v.as_array()) else { continue; };

                for item in arr {
                    let ts_ns = item
                        .get("ts")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<i64>().ok())
                        .map(|ms| ms.saturating_mul(1_000_000))
                        .filter(|&ns| ns > 0)
                        .unwrap_or_else(now_ns);
                    if channel == "books" || channel == "books5" || channel == "books-l2-tbt" {
                        let bids = parse_two_col_levels(item.get("bids").and_then(|v| v.as_array()));
                        let asks = parse_two_col_levels(item.get("asks").and_then(|v| v.as_array()));
                        let seq_id = item.get("seqId").and_then(|v| v.as_i64());
                        let prev_seq_id = item.get("prevSeqId").and_then(|v| v.as_i64());
                        let is_snap = channel == "books5"
                            || action == "snapshot"
                            || prev_seq_id == Some(-1)
                            || (action.is_empty() && prev_seq_id.is_none());

                        let ob_opt = if is_snap {
                            let snap_u = seq_id.unwrap_or(1);
                            Some(book_sync.apply_snapshot(
                                snap_u,
                                ts_ns,
                                &bids,
                                &asks,
                                DEFAULT_SYNC_L2_LEVELS,
                            ))
                        } else {
                            let final_u = seq_id
                                .unwrap_or_else(|| book_sync.last_update_id.unwrap_or(0) + 1);
                            let first_u = prev_seq_id.map(|p| p + 1).unwrap_or(final_u);
                            if prev_seq_id.is_some_and(|p| p == final_u) {
                                // OKX keepalive no-op update (`prevSeqId == seqId`)
                                continue;
                            }
                            let out = book_sync.apply_diff(
                                L2DiffDepthEvent {
                                    first_update_id: first_u,
                                    final_update_id: final_u,
                                    ts_ns,
                                    bids,
                                    asks,
                                },
                                DEFAULT_SYNC_L2_LEVELS,
                            );
                            if book_sync.needs_resync {
                                let unsub = json!({
                                    "op": "unsubscribe",
                                    "args": [{ "channel": "books", "instId": sym_upper }]
                                });
                                let resub = json!({
                                    "op": "subscribe",
                                    "args": [{ "channel": "books", "instId": sym_upper }]
                                });
                                let _ = write.send(Message::Text(unsub.to_string().into())).await;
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
                        }
                    } else if channel == "tickers" {
                        let bid = item.get("bidPx").and_then(parse_num).unwrap_or(best_bid);
                        let ask = item.get("askPx").and_then(parse_num).unwrap_or(best_ask);
                        let bid_sz = item.get("bidSz").and_then(parse_num).unwrap_or(best_bid_sz);
                        let ask_sz = item.get("askSz").and_then(parse_num).unwrap_or(best_ask_sz);
                        let last = item
                            .get("last")
                            .and_then(parse_num)
                            .unwrap_or(if bid > 0.0 && ask > 0.0 { (bid + ask) * 0.5 } else { 0.0 });
                        let last_sz = item.get("lastSz").and_then(parse_num).unwrap_or(0.0);
                        if last > 0.0 {
                            if bid > 0.0 {
                                best_bid = bid;
                            }
                            if ask > 0.0 {
                                best_ask = ask;
                            }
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

/// Streams real-time Deribit v2 public `book.{instrument}.100ms` L2 diff-depth (`change_id` /
/// `prev_change_id` continuity via `L2DiffDepthSynchronizer`) and `trades.{instrument}.100ms`.
pub async fn stream_deribit_public_ws(
    symbol: String,
    is_testnet: bool,
    depth_l2: bool,
    tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let sym_upper = validate_market_symbol(&symbol)?;
    let url = if is_testnet {
        "wss://test.deribit.com/ws/api/v2"
    } else {
        "wss://www.deribit.com/ws/api/v2"
    };
    stream_deribit_public_ws_url(sym_upper, url, depth_l2, tx, stop_rx).await
}

pub async fn stream_deribit_public_ws_url(
    sym_upper: String,
    url: &str,
    depth_l2: bool,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (ws_stream, _) = connect_async(url).await?;
    let (mut write, mut read) = ws_stream.split();

    let mut channels = vec![format!("trades.{sym_upper}.100ms")];
    if depth_l2 {
        channels.push(format!("book.{sym_upper}.100ms"));
    }
    let sub = json!({
        "jsonrpc": "2.0",
        "id": 101,
        "method": "public/subscribe",
        "params": { "channels": channels }
    });
    write.send(Message::Text(sub.to_string().into())).await?;

    let mut book_sync = L2DiffDepthSynchronizer::new(&sym_upper);
    let mut best_bid = 0.0_f64;
    let mut best_ask = 0.0_f64;
    let mut best_bid_sz = 1.0_f64;
    let mut best_ask_sz = 1.0_f64;
    let mut latest_book: Option<OrderBookSnapshot> = None;
    let mut ping_iv = tokio::time::interval(Duration::from_secs(20));
    ping_iv.tick().await;

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            _ = ping_iv.tick() => {
                let test_msg = json!({
                    "jsonrpc": "2.0",
                    "id": 102,
                    "method": "public/test",
                    "params": {}
                });
                if write.send(Message::Text(test_msg.to_string().into())).await.is_err() {
                    break;
                }
            }
            msg = read.next() => {
                let Some(Ok(frame)) = msg else { break; };
                let Message::Text(txt) = frame else { continue; };
                let Ok(root) = serde_json::from_str::<Value>(&txt) else { continue; };
                let method = root.get("method").and_then(|v| v.as_str()).unwrap_or("");
                if method == "heartbeat" {
                    if root.pointer("/params/type").and_then(|v| v.as_str()) == Some("test_request") {
                        let ack = json!({
                            "jsonrpc": "2.0",
                            "id": 103,
                            "method": "public/test",
                            "params": {}
                        });
                        if write.send(Message::Text(ack.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                    continue;
                }
                if method != "subscription" {
                    continue;
                }
                let channel = root
                    .pointer("/params/channel")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let Some(data) = root.pointer("/params/data") else {
                    continue;
                };

                if channel.starts_with("book.") {
                    let ts_ns = data
                        .get("timestamp")
                        .and_then(|v| v.as_i64())
                        .map(|ms| ms.saturating_mul(1_000_000))
                        .filter(|&ns| ns > 0)
                        .unwrap_or_else(now_ns);
                    let msg_type = data.get("type").and_then(|v| v.as_str()).unwrap_or("snapshot");
                    let change_id = data.get("change_id").and_then(|v| v.as_i64());
                    let prev_change_id = data.get("prev_change_id").and_then(|v| v.as_i64());
                    let bids = parse_deribit_levels(data.get("bids").and_then(|v| v.as_array()));
                    let asks = parse_deribit_levels(data.get("asks").and_then(|v| v.as_array()));
                    let is_snap = msg_type == "snapshot" || prev_change_id.is_none();

                    let ob_opt = if is_snap {
                        let snap_id = change_id.unwrap_or(1);
                        Some(book_sync.apply_snapshot(
                            snap_id,
                            ts_ns,
                            &bids,
                            &asks,
                            DEFAULT_SYNC_L2_LEVELS,
                        ))
                    } else {
                        let final_u = change_id
                            .unwrap_or_else(|| book_sync.last_update_id.unwrap_or(0) + 1);
                        let first_u = prev_change_id.map(|p| p + 1).unwrap_or(final_u);
                        let out = book_sync.apply_diff(
                            L2DiffDepthEvent {
                                first_update_id: first_u,
                                final_update_id: final_u,
                                ts_ns,
                                bids,
                                asks,
                            },
                            DEFAULT_SYNC_L2_LEVELS,
                        );
                        if book_sync.needs_resync {
                            let book_ch = format!("book.{sym_upper}.100ms");
                            let unsub = json!({
                                "jsonrpc": "2.0",
                                "id": 104,
                                "method": "public/unsubscribe",
                                "params": { "channels": [book_ch] }
                            });
                            let resub = json!({
                                "jsonrpc": "2.0",
                                "id": 105,
                                "method": "public/subscribe",
                                "params": { "channels": [format!("book.{sym_upper}.100ms")] }
                            });
                            let _ = write.send(Message::Text(unsub.to_string().into())).await;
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
                                    seq_id: change_id,
                                    book_update_id: change_id,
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
                } else if channel.starts_with("trades.") {
                    let trades: Vec<&Value> = match data.as_array() {
                        Some(arr) => arr.iter().collect(),
                        None => vec![data],
                    };
                    for tr in trades {
                        let px = tr.get("price").and_then(parse_num).unwrap_or(0.0);
                        let sz = tr.get("amount").and_then(parse_num).unwrap_or(0.0);
                        if px <= 0.0 || sz <= 0.0 {
                            continue;
                        }
                        let ts_ns = tr
                            .get("timestamp")
                            .and_then(|v| v.as_i64())
                            .map(|ms| ms.saturating_mul(1_000_000))
                            .filter(|&ns| ns > 0)
                            .unwrap_or_else(now_ns);
                        let seq_id = tr.get("trade_seq").and_then(|v| v.as_i64());
                        let tick = Tick {
                            symbol: sym_upper.clone(),
                            ts_ns,
                            price: px,
                            size: sz,
                            bid: if best_bid > 0.0 { best_bid } else { px },
                            ask: if best_ask > 0.0 { best_ask } else { px },
                            bid_size: best_bid_sz,
                            ask_size: best_ask_sz,
                        };
                        if tx
                            .send(LiveMarketPacket {
                                tick,
                                orderbook: latest_book.clone(),
                                seq_id,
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
    Ok(())
}
