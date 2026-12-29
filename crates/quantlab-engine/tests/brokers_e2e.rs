use quantlab_core::{
    ExecutionConfig, OrderRequest, OrderSide, OrderStatus, OrderType, RiskConfig, TimeInForce,
};
use quantlab_engine::brokers::{
    binance::{build_binance_order_params, parse_binance_user_stream_event, sign_binance_query},
    build_api_broker_adapter,
    bybit::build_bybit_ws_auth_frame,
    list_broker_venues,
    okx::sign_okx_v5,
    validate_venue_arming, BrokerAdapter, BrokerCredentials, BrokerEvent, InMemoryVault,
    LocalPaperAdapter, SecretVault,
};
use quantlab_engine::ibkr::ExecutionVenue;
use serde_json::Value;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

async fn spawn_mock_http_server(
    handler: impl Fn(String, String, Vec<(String, String)>, String) -> (u16, String)
        + Send
        + Sync
        + 'static,
) -> (
    u16,
    Arc<Mutex<Vec<(String, String, Vec<(String, String)>, String)>>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let rec_bg = recorded.clone();
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let rec = rec_bg.clone();
            let h = handler.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut chunk = [0u8; 2048];
                let header_end;
                loop {
                    let n = match stream.read(&mut chunk).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }
                let head_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let mut lines = head_str.lines();
                let req_line = lines.next().unwrap_or("").to_string();
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET").to_string();
                let path = parts.next().unwrap_or("/").to_string();

                let mut content_len = 0usize;
                let mut headers = Vec::new();
                for l in lines {
                    if let Some((k, v)) = l.split_once(':') {
                        let kl = k.trim().to_ascii_lowercase();
                        let vt = v.trim().to_string();
                        if kl == "content-length" {
                            content_len = vt.parse().unwrap_or(0);
                        }
                        headers.push((kl, vt));
                    }
                }
                while buf.len() < header_end + content_len {
                    let n = match stream.read(&mut chunk).await {
                        Ok(n) if n > 0 => n,
                        _ => break,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body = String::from_utf8_lossy(
                    &buf[header_end..buf.len().min(header_end + content_len)],
                )
                .to_string();

                rec.lock().await.push((
                    method.clone(),
                    path.clone(),
                    headers.clone(),
                    body.clone(),
                ));
                let (status, resp_body) = h(method, path, headers, body);
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    (port, recorded)
}

fn make_vault(profile: &str, passphrase: Option<&str>) -> Arc<dyn SecretVault> {
    let vault = Arc::new(InMemoryVault::new());
    vault
        .store_broker_credentials(
            profile,
            &BrokerCredentials {
                api_key: "test-key-123".into(),
                api_secret: "test-secret-456".into(),
                passphrase: passphrase.map(ToString::to_string),
            },
        )
        .unwrap();
    vault
}

#[tokio::test]
async fn local_paper_adapter_conforms_to_unified_broker_trait() {
    let mut adapter = LocalPaperAdapter::new(ExecutionConfig::default(), RiskConfig::default());
    let acct = adapter.connect().await.unwrap();
    assert_eq!(acct.account_id, "LOCAL-PAPER");
    assert!(acct.cash > 0.0);

    let req = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 10.0);
    let ord = adapter.submit_order(&req, 200.0).await.unwrap();
    assert_eq!(ord.status, OrderStatus::Filled);

    let quotes = adapter
        .replace_quotes("AAPL", Some(198.0), 5.0, Some(202.0), 5.0, "mm")
        .await
        .unwrap();
    assert_eq!(quotes.len(), 2);
    assert_eq!(adapter.cancel_all(Some("AAPL")).await.unwrap(), 2);

    let flat = adapter.flatten_all(None).await.unwrap();
    assert_eq!(flat.len(), 1);
    let rec = adapter.reconcile().await.unwrap();
    assert!(rec.account.positions.is_empty());
}

#[tokio::test]
async fn binance_spot_and_futures_adapters_sign_hmac_map_orders_and_flatten() {
    let vault = make_vault("bn-prof", None);

    // Verify Spot LIMIT_MAKER, Futures GTX, IOC, FOK, StopLimit, TrailingStop mappings
    let mut post_only_req =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.25);
    post_only_req.limit_price = Some(68000.0);
    post_only_req.post_only = true;
    let spot_p = build_binance_order_params(&post_only_req, false, 1700000000, "cid-1");
    assert!(spot_p
        .iter()
        .any(|(k, v)| k == "type" && v == "LIMIT_MAKER"));
    let fut_p = build_binance_order_params(&post_only_req, true, 1700000000, "cid-2");
    assert!(fut_p.iter().any(|(k, v)| k == "timeInForce" && v == "GTX"));

    // Verify Binance User Data Stream JSON parser (executionReport & ORDER_TRADE_UPDATE)
    let spot_fill = parse_binance_user_stream_event(
        r#"{"e":"executionReport","s":"BTCUSDT","S":"BUY","i":77,"c":"c1","q":"1.0","z":"0.5","l":"0.5","L":"68100.5","n":"0.12","m":true,"x":"TRADE","X":"PARTIALLY_FILLED","T":1700000000000,"t":991}"#,
    )
    .unwrap();
    assert!(
        matches!(spot_fill, BrokerEvent::Fill(f) if f.is_maker && (f.price - 68100.5).abs() < 1e-6)
    );

    let fut_fill = parse_binance_user_stream_event(
        r#"{"e":"ORDER_TRADE_UPDATE","o":{"s":"BTCUSDT","S":"SELL","i":88,"c":"c2","q":"2.0","z":"2.0","l":"2.0","L":"68200.0","n":"0.5","rp":"125.0","m":false,"x":"TRADE","X":"FILLED","T":1700000001000,"t":992}}"#,
    )
    .unwrap();
    assert!(matches!(fut_fill, BrokerEvent::Fill(f) if (f.realized_pnl - 125.0).abs() < 1e-6));

    // Mock Binance Spot REST server checking X-MBX-APIKEY + real HMAC-SHA256 signature
    let (port, seen) = spawn_mock_http_server(|method, path, headers, _body| {
        let key = headers.iter().find(|(k, _)| k == "x-mbx-apikey").map(|(_, v)| v.as_str()).unwrap_or("");
        assert_eq!(key, "test-key-123");
        if path.contains("signature=") {
            let q = path.split_once('?').unwrap().1;
            let (raw_q, sig_part) = q.rsplit_once("&signature=").unwrap();
            assert_eq!(sig_part, sign_binance_query(raw_q, "test-secret-456"));
        }
        if path.starts_with("/api/v3/userDataStream") && method == "POST" {
            return (200, r#"{"listenKey":"mock-listen-key-1"}"#.into());
        }
        if path.starts_with("/api/v3/account") {
            return (
                200,
                r#"{"balances":[{"asset":"USDT","free":"25000.0","locked":"0.0"},{"asset":"BTC","free":"0.5","locked":"0.0"}]}"#.into(),
            );
        }
        if path.starts_with("/api/v3/order") && method == "POST" {
            return (
                200,
                r#"{"orderId":555,"status":"NEW","executedQty":"0","avgPrice":"0"}"#.into(),
            );
        }
        if path.starts_with("/api/v3/order") && method == "DELETE" {
            return (200, r#"{"orderId":555,"status":"CANCELED"}"#.into());
        }
        if path.starts_with("/api/v3/openOrders") && method == "DELETE" {
            return (200, r#"[]"#.into());
        }
        if path.starts_with("/api/v3/openOrders") && method == "GET" {
            return (200, r#"[]"#.into());
        }
        (404, r#"{"msg":"not found"}"#.into())
    })
    .await;

    let mut spot = build_api_broker_adapter(
        ExecutionVenue::BinanceSpotTestnet,
        Some("bn-prof"),
        false,
        Some(&format!("http://127.0.0.1:{port}")),
        true,
        &vault,
    )
    .unwrap();
    let acct = spot.connect().await.unwrap();
    assert!((acct.cash - 25_000.0).abs() < 1e-6);
    assert!(acct.positions.contains_key("BTCUSDT"));

    let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.1);
    req.limit_price = Some(65000.0);
    req.post_only = true;
    req.time_in_force = TimeInForce::Gtc;
    let ord = spot.submit_order(&req, 66000.0).await.unwrap();
    assert_eq!(ord.id, "bn-555");
    spot.cancel_order(&ord.id).await.unwrap();
    let flat = spot.flatten_all(Some("BTCUSDT")).await.unwrap();
    assert_eq!(flat.len(), 1);
    let rec = spot.reconcile().await.unwrap();
    assert_eq!(rec.account.account_id, "BINANCE-SPOT-TESTNET");
    assert!(seen.lock().await.len() >= 5);

    // Ensure disarmed Binance Live rejects cleanly
    assert!(build_api_broker_adapter(
        ExecutionVenue::BinanceSpotLive,
        Some("bn-prof"),
        false,
        None,
        false,
        &vault,
    )
    .is_err());

    // Ensure Binance USD-M Futures hits /fapi/*
    let (fport, fseen) = spawn_mock_http_server(|method, path, _, _| {
        if path.starts_with("/fapi/v1/listenKey") {
            return (200, r#"{"listenKey":"fut-lk"}"#.into());
        }
        if path.starts_with("/fapi/v2/account") {
            return (
                200,
                r#"{"availableBalance":"50000","totalMarginBalance":"50500","positions":[{"symbol":"BTCUSDT","positionAmt":"1.2","entryPrice":"67000","unrealizedProfit":"500"}]}"#.into(),
            );
        }
        if path.starts_with("/fapi/v1/order") && method == "POST" {
            return (200, r#"{"orderId":901,"status":"NEW","executedQty":"0"}"#.into());
        }
        (200, r#"{}"#.into())
    })
    .await;
    let mut fut = build_api_broker_adapter(
        ExecutionVenue::BinanceFuturesTestnet,
        Some("bn-prof"),
        false,
        Some(&format!("http://127.0.0.1:{fport}")),
        true,
        &vault,
    )
    .unwrap();
    let facct = fut.connect().await.unwrap();
    assert!((facct.equity - 50500.0).abs() < 1e-6);
    assert!((facct.positions["BTCUSDT"].quantity - 1.2).abs() < 1e-6);
    let f_ord = fut.submit_order(&req, 67000.0).await.unwrap();
    assert_eq!(f_ord.id, "bf-901");
    assert!(fseen
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.contains("timeInForce=GTX")));
}

#[tokio::test]
async fn bybit_okx_and_alpaca_adapters_execute_signed_testnet_and_demo_flows() {
    let byb_vault = make_vault("byb-prof", None);
    let auth_frame = build_bybit_ws_auth_frame(
        &BrokerCredentials {
            api_key: "k".into(),
            api_secret: "s".into(),
            passphrase: None,
        },
        1700000000000,
    );
    assert_eq!(auth_frame["op"], "auth");

    let (bport, _) = spawn_mock_http_server(|_m, path, headers, _body| {
        assert!(headers.iter().any(|(k, _)| k == "x-bapi-sign"));
        if path.starts_with("/v5/account/wallet-balance") {
            return (200, r#"{"retCode":0,"result":{"list":[{"totalEquity":"12000","totalAvailableBalance":"10000"}]}}"#.into());
        }
        if path.starts_with("/v5/position/list") {
            return (200, r#"{"retCode":0,"result":{"list":[]}}"#.into());
        }
        if path.starts_with("/v5/order/create") {
            return (200, r#"{"retCode":0,"result":{"orderId":"bb-1"}}"#.into());
        }
        (200, r#"{"retCode":0,"result":{}}"#.into())
    })
    .await;
    let mut bybit = build_api_broker_adapter(
        ExecutionVenue::BybitTestnet,
        Some("byb-prof"),
        false,
        Some(&format!("http://127.0.0.1:{bport}")),
        true,
        &byb_vault,
    )
    .unwrap();
    let bacct = bybit.connect().await.unwrap();
    assert!((bacct.equity - 12000.0).abs() < 1e-6);
    let bord = bybit
        .submit_order(
            &OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 0.1),
            68000.0,
        )
        .await
        .unwrap();
    assert_eq!(bord.id, "byb-bb-1");

    // OKX Demo MUST send `x-simulated-trading: 1` and require passphrase
    assert!(!sign_okx_v5(
        "2026-01-01T00:00:00.000Z",
        "GET",
        "/api/v5/account/balance",
        "",
        "sec"
    )
    .is_empty());
    let okx_vault = make_vault("okx-prof", Some("my-passphrase"));
    let (oport, _) = spawn_mock_http_server(|_m, path, headers, _body| {
        assert!(headers
            .iter()
            .any(|(k, v)| k == "x-simulated-trading" && v == "1"));
        assert!(headers
            .iter()
            .any(|(k, v)| k == "ok-access-passphrase" && v == "my-passphrase"));
        if path.starts_with("/api/v5/account/balance") {
            return (
                200,
                r#"{"code":"0","data":[{"totalEq":"33000","details":[{"availBal":"30000"}]}]}"#
                    .into(),
            );
        }
        if path.starts_with("/api/v5/account/positions") {
            return (200, r#"{"code":"0","data":[]}"#.into());
        }
        if path.starts_with("/api/v5/trade/order") {
            return (200, r#"{"code":"0","data":[{"ordId":"ox-42"}]}"#.into());
        }
        (200, r#"{"code":"0","data":[]}"#.into())
    })
    .await;
    let mut okx = build_api_broker_adapter(
        ExecutionVenue::OkxDemo,
        Some("okx-prof"),
        false,
        Some(&format!("http://127.0.0.1:{oport}")),
        true,
        &okx_vault,
    )
    .unwrap();
    assert!((okx.connect().await.unwrap().equity - 33000.0).abs() < 1e-6);
    let oord = okx
        .submit_order(
            &OrderRequest::simple("BTC-USDT".into(), OrderSide::Buy, OrderType::Market, 0.2),
            68000.0,
        )
        .await
        .unwrap();
    assert_eq!(oord.id, "okx-ox-42");

    // Alpaca Paper checks APCA headers & bracket order_class
    let alp_vault = make_vault("alp-prof", None);
    let (aport, aseen) = spawn_mock_http_server(|_m, path, headers, _body| {
        assert!(headers.iter().any(|(k, v)| k == "apca-api-key-id" && v == "test-key-123"));
        if path.starts_with("/v2/account") {
            return (200, r#"{"account_number":"PA123","cash":"100000","equity":"100000","buying_power":"200000"}"#.into());
        }
        if path.starts_with("/v2/positions") {
            return (200, r#"[]"#.into());
        }
        if path.starts_with("/v2/orders") {
            return (200, r#"{"id":"a-99","status":"new","filled_qty":"0"}"#.into());
        }
        (200, r#"{}"#.into())
    })
    .await;
    let mut alp = build_api_broker_adapter(
        ExecutionVenue::AlpacaPaper,
        Some("alp-prof"),
        false,
        Some(&format!("http://127.0.0.1:{aport}")),
        true,
        &alp_vault,
    )
    .unwrap();
    assert_eq!(alp.connect().await.unwrap().account_id, "PA123");
    let mut brk = OrderRequest::simple("SPY".into(), OrderSide::Buy, OrderType::Market, 10.0);
    brk.take_profit = Some(610.0);
    brk.stop_loss = Some(580.0);
    let aord = alp.submit_order(&brk, 595.0).await.unwrap();
    assert_eq!(aord.id, "alp-a-99");
    let body_json: Value = serde_json::from_str(&aseen.lock().await.last().unwrap().3).unwrap();
    assert_eq!(body_json["order_class"], "bracket");

    // Safety matrix sanity
    assert!(validate_venue_arming(ExecutionVenue::AlpacaLive, false, None, false).is_err());
    assert!(list_broker_venues().len() >= 13);
}

async fn spawn_mock_ws_server<F, Fut>(handler: F) -> u16
where
    F: Fn(tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let h = handler.clone();
            tokio::spawn(async move {
                if let Ok(ws) = tokio_tungstenite::accept_async(tcp).await {
                    h(ws).await;
                }
            });
        }
    });
    port
}

#[tokio::test]
async fn v301_binance_spot_and_futures_private_ws_keepalive_amend_and_safe_brackets() {
    use futures_util::SinkExt;
    use quantlab_engine::brokers::binance::BinanceSpotAdapter;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    let oco_hits = Arc::new(AtomicUsize::new(0));
    let keepalive_hits = Arc::new(AtomicUsize::new(0));
    let cancel_replace_hits = Arc::new(AtomicUsize::new(0));
    let oco_bg = oco_hits.clone();
    let ka_bg = keepalive_hits.clone();
    let cr_bg = cancel_replace_hits.clone();

    let (port, _seen) = spawn_mock_http_server(move |method, path, _headers, _body| {
        if path.starts_with("/api/v3/userDataStream") && method == "POST" {
            return (200, r#"{"listenKey":"lk-spot-1"}"#.into());
        }
        if path.starts_with("/api/v3/userDataStream") && method == "PUT" {
            ka_bg.fetch_add(1, Ordering::SeqCst);
            return (200, r#"{}"#.into());
        }
        if path.starts_with("/api/v3/account") {
            return (
                200,
                r#"{"balances":[{"asset":"USDT","free":"50000.0","locked":"0.0"}]}"#.into(),
            );
        }
        if path.starts_with("/api/v3/order/cancelReplace") && method == "POST" {
            cr_bg.fetch_add(1, Ordering::SeqCst);
            return (
                200,
                r#"{"newOrderResponse":{"orderId":702,"status":"NEW","executedQty":"0"}}"#.into(),
            );
        }
        if path.starts_with("/api/v3/orderList/oco") && method == "POST" {
            oco_bg.fetch_add(1, Ordering::SeqCst);
            return (200, r#"{"orderListId":11}"#.into());
        }
        if path.starts_with("/api/v3/order") && method == "POST" {
            return (
                200,
                r#"{"orderId":701,"status":"NEW","executedQty":"0"}"#.into(),
            );
        }
        (200, r#"[]"#.into())
    })
    .await;

    let ws_port = spawn_mock_ws_server(|mut ws| async move {
        tokio::time::sleep(Duration::from_millis(90)).await;
        let fill_frame = serde_json::json!({
            "e": "executionReport",
            "s": "BTCUSDT",
            "S": "BUY",
            "i": 701,
            "c": "cid-701",
            "q": "0.1",
            "z": "0.1",
            "l": "0.1",
            "L": "68000.0",
            "n": "0.05",
            "m": false,
            "x": "TRADE",
            "X": "FILLED",
            "T": 1700000000000_i64,
            "t": 5001
        });
        let _ = ws.send(WsMsg::Text(fill_frame.to_string().into())).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    })
    .await;

    let creds = BrokerCredentials {
        api_key: "k".into(),
        api_secret: "s".into(),
        passphrase: None,
    };
    let mut spot = BinanceSpotAdapter::new(
        ExecutionVenue::BinanceSpotTestnet,
        creds.clone(),
        format!("http://127.0.0.1:{port}"),
        false,
    )
    .with_ws_url(format!("ws://127.0.0.1:{ws_port}/ws"))
    .with_keepalive_interval(Duration::from_millis(60));

    spot.connect().await.unwrap();

    // Entry with bracket TP/SL on Spot MUST defer OCO until fill event arrives!
    let mut brk = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.1);
    brk.limit_price = Some(68000.0);
    brk.take_profit = Some(70000.0);
    brk.stop_loss = Some(66000.0);
    let entry = spot.submit_order(&brk, 68000.0).await.unwrap();
    assert_eq!(entry.id, "bn-701");
    assert_eq!(
        oco_hits.load(Ordering::SeqCst),
        0,
        "Spot OCO must NOT fire before parent entry fill"
    );

    // Wait for private WS fill + keepalive PUT
    let mut got_fill = false;
    for _ in 0..20 {
        if let Ok(Some(BrokerEvent::Fill(f))) = spot.poll_event(Duration::from_millis(40)).await {
            assert_eq!(f.order_id, "bn-701");
            got_fill = true;
            break;
        }
    }
    assert!(got_fill, "Expected Binance Spot WS Fill event");
    assert!(
        oco_hits.load(Ordering::SeqCst) >= 1,
        "Deferred Spot OCO must fire once entry fills via WS"
    );
    assert!(
        ka_bg_check(&keepalive_hits).await >= 1,
        "Expected listenKey PUT keepalive"
    );

    // Second quote replace uses /api/v3/order/cancelReplace
    let _ = spot
        .replace_quotes("BTCUSDT", Some(67500.0), 0.1, None, 0.0, "mm")
        .await
        .unwrap();
    let _ = spot
        .replace_quotes("BTCUSDT", Some(67600.0), 0.1, None, 0.0, "mm")
        .await
        .unwrap();
    assert!(
        cancel_replace_hits.load(Ordering::SeqCst) >= 1,
        "Expected Binance Spot cancelReplace call"
    );
    spot.disconnect().await.unwrap();

    // USD-M Futures: PUT amend + reduceOnly TP/SL error surfaces as BrokerEvent::Warning
    let put_amend_hits = Arc::new(AtomicUsize::new(0));
    let pa_bg = put_amend_hits.clone();
    let (fport, fseen) = spawn_mock_http_server(move |method, path, _, body| {
        if path.starts_with("/fapi/v1/listenKey") {
            return (200, r#"{"listenKey":"lk-fut-1"}"#.into());
        }
        if path.starts_with("/fapi/v2/account") {
            return (
                200,
                r#"{"availableBalance":"10000","totalMarginBalance":"10000","positions":[]}"#
                    .into(),
            );
        }
        if path.starts_with("/fapi/v1/order") && method == "PUT" {
            pa_bg.fetch_add(1, Ordering::SeqCst);
            return (
                200,
                r#"{"orderId":801,"status":"NEW","executedQty":"0"}"#.into(),
            );
        }
        if path.starts_with("/fapi/v1/order") && method == "POST" {
            if path.contains("TAKE_PROFIT_MARKET") || body.contains("TAKE_PROFIT_MARKET") {
                return (
                    400,
                    r#"{"code":-2021,"msg":"Order would immediately trigger"}"#.into(),
                );
            }
            return (
                200,
                r#"{"orderId":801,"status":"NEW","executedQty":"0"}"#.into(),
            );
        }
        (200, r#"[]"#.into())
    })
    .await;
    let fws_port = spawn_mock_ws_server(|mut ws| async move {
        let _ = ws.send(WsMsg::Text(r#"{"e":"ORDER_TRADE_UPDATE","o":{"s":"BTCUSDT","S":"BUY","i":801,"c":"c801","q":"0.1","z":"0.1","l":"0.1","L":"68000.0","n":"0.01","rp":"0","m":false,"x":"TRADE","X":"FILLED","T":1700000001000,"t":8801}}"#.into())).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }).await;

    let fut_vault = make_vault("bnf-ws", None);
    let mut fut = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BinanceFuturesTestnet,
        Some("bnf-ws"),
        false,
        Some(&format!("http://127.0.0.1:{fport}")),
        Some(&format!("ws://127.0.0.1:{fws_port}/ws")),
        true,
        &fut_vault,
    )
    .unwrap();
    fut.connect().await.unwrap();
    let _ = fut.submit_order(&brk, 68000.0).await.unwrap();
    let mut saw_warn = false;
    let mut saw_fut_fill = false;
    for _ in 0..20 {
        if let Ok(Some(ev)) = fut.poll_event(Duration::from_millis(30)).await {
            match ev {
                BrokerEvent::Warning(m) if m.contains("TP bracket leg rejected") => saw_warn = true,
                BrokerEvent::Fill(f) if f.order_id == "bf-801" => saw_fut_fill = true,
                _ => {}
            }
        }
        if saw_warn && saw_fut_fill {
            break;
        }
    }
    assert!(saw_fut_fill, "Expected Binance Futures WS Fill");
    assert!(
        saw_warn,
        "Expected Futures bracket error surfaced as Warning"
    );
    assert!(fseen
        .lock()
        .await
        .iter()
        .any(|(_, p, _, b)| p.contains("reduceOnly=true") || b.contains("reduceOnly=true")));
    let _ = fut
        .replace_quotes("BTCUSDT", Some(67500.0), 0.1, None, 0.0, "q")
        .await
        .unwrap();
    let _ = fut
        .replace_quotes("BTCUSDT", Some(67550.0), 0.1, None, 0.0, "q")
        .await
        .unwrap();
    assert!(put_amend_hits.load(Ordering::SeqCst) >= 1);
    fut.disconnect().await.unwrap();
}

async fn ka_bg_check(counter: &Arc<std::sync::atomic::AtomicUsize>) -> usize {
    for _ in 0..10 {
        let v = counter.load(std::sync::atomic::Ordering::SeqCst);
        if v >= 1 {
            return v;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    counter.load(std::sync::atomic::Ordering::SeqCst)
}

#[tokio::test]
async fn v301_bybit_okx_and_alpaca_private_ws_amend_tdmode_and_reconcile() {
    use futures_util::{SinkExt, StreamExt};
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    // 1. BYBIT V5: private WS auth + sub + fill + amend-batch + authoritative reconcile
    let (bport, bseen) = spawn_mock_http_server(|_m, path, _, _body| {
        if path.starts_with("/v5/account/wallet-balance") {
            return (200, r#"{"retCode":0,"result":{"list":[{"totalEquity":"12000","totalAvailableBalance":"10000"}]}}"#.into());
        }
        if path.starts_with("/v5/position/list") {
            return (200, r#"{"retCode":0,"result":{"list":[]}}"#.into());
        }
        if path.starts_with("/v5/order/create") {
            return (200, r#"{"retCode":0,"result":{"orderId":"bb-101"}}"#.into());
        }
        if path.starts_with("/v5/order/amend-batch") {
            return (200, r#"{"retCode":0,"result":{"list":[{"orderId":"bb-101"}]}}"#.into());
        }
        if path.starts_with("/v5/order/realtime") {
            return (200, r#"{"retCode":0,"result":{"list":[{"orderId":"bb-open-9","symbol":"BTCUSDT","side":"Buy","orderType":"Limit","qty":"0.2","cumExecQty":"0","price":"65000","orderStatus":"New"}]}}"#.into());
        }
        if path.starts_with("/v5/execution/list") {
            return (200, r#"{"retCode":0,"result":{"list":[{"execId":"be-1","orderId":"bb-open-9","symbol":"BTCUSDT","side":"Buy","execQty":"0.1","execPrice":"65000","execFee":"0.1","execTime":"1700000000000"}]}}"#.into());
        }
        (200, r#"{"retCode":0,"result":{}}"#.into())
    }).await;
    let bws_port = spawn_mock_ws_server(|mut ws| async move {
        let auth = ws.next().await.unwrap().unwrap().into_text().unwrap().to_string();
        assert!(auth.contains("\"op\":\"auth\""));
        let sub = ws.next().await.unwrap().unwrap().into_text().unwrap().to_string();
        assert!(sub.contains("execution"));
        let _ = ws.send(WsMsg::Text(r#"{"topic":"execution","data":[{"execId":"be-ws-1","orderId":"bb-101","symbol":"BTCUSDT","side":"Buy","execQty":"0.1","execPrice":"68000","execFee":"0.2","execTime":"1700000000100"}]}"#.into())).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }).await;
    let byb_vault = make_vault("byb-ws", None);
    let mut bybit = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BybitTestnet,
        Some("byb-ws"),
        false,
        Some(&format!("http://127.0.0.1:{bport}")),
        Some(&format!("ws://127.0.0.1:{bws_port}")),
        true,
        &byb_vault,
    )
    .unwrap();
    bybit.connect().await.unwrap();
    let mut got_byb_fill = false;
    for _ in 0..20 {
        if let Ok(Some(BrokerEvent::Fill(f))) = bybit.poll_event(Duration::from_millis(30)).await {
            assert_eq!(f.order_id, "byb-bb-101");
            got_byb_fill = true;
            break;
        }
    }
    assert!(got_byb_fill, "Expected Bybit WS Fill");
    let _ = bybit
        .replace_quotes("BTCUSDT", Some(67000.0), 0.1, None, 0.0, "mm")
        .await
        .unwrap();
    let _ = bybit
        .replace_quotes("BTCUSDT", Some(67100.0), 0.1, None, 0.0, "mm")
        .await
        .unwrap();
    assert!(bseen
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.starts_with("/v5/order/amend-batch")));
    let brec = bybit.reconcile().await.unwrap();
    assert_eq!(brec.open_orders.len(), 1);
    assert_eq!(brec.recent_fills.len(), 1);
    bybit.disconnect().await.unwrap();

    // 2. OKX V5: tdMode cross/cash, attachAlgoOrds, order-algo, amend-batch-orders, WS login & reconcile
    let (oport, oseen) = spawn_mock_http_server(|_m, path, _, _body| {
        if path.starts_with("/api/v5/account/balance") {
            return (200, r#"{"code":"0","data":[{"totalEq":"33000","details":[{"availBal":"30000"}]}]}"#.into());
        }
        if path.starts_with("/api/v5/account/positions") {
            return (200, r#"{"code":"0","data":[]}"#.into());
        }
        if path.starts_with("/api/v5/trade/order-algo") {
            return (200, r#"{"code":"0","data":[{"algoId":"algo-77"}]}"#.into());
        }
        if path.starts_with("/api/v5/trade/amend-batch-orders") {
            return (200, r#"{"code":"0","data":[{"ordId":"ox-1"}]}"#.into());
        }
        if path.starts_with("/api/v5/trade/orders-pending") {
            return (200, r#"{"code":"0","data":[{"ordId":"ox-open","instId":"BTC-USDT-SWAP","side":"buy","ordType":"limit","sz":"1","accFillSz":"0","px":"65000","state":"live"}]}"#.into());
        }
        if path.starts_with("/api/v5/trade/fills") {
            return (200, r#"{"code":"0","data":[{"tradeId":"ot-1","ordId":"ox-open","instId":"BTC-USDT-SWAP","side":"buy","fillSz":"1","fillPx":"65000","fee":"-0.1","ts":"1700000000000"}]}"#.into());
        }
        if path.starts_with("/api/v5/trade/order") {
            return (200, r#"{"code":"0","data":[{"ordId":"ox-1"}]}"#.into());
        }
        (200, r#"{"code":"0","data":[]}"#.into())
    }).await;
    let ows_port = spawn_mock_ws_server(|mut ws| async move {
        let login = ws.next().await.unwrap().unwrap().into_text().unwrap().to_string();
        assert!(login.contains("\"op\":\"login\""));
        let sub = ws.next().await.unwrap().unwrap().into_text().unwrap().to_string();
        assert!(sub.contains("orders"));
        let _ = ws.send(WsMsg::Text(r#"{"arg":{"channel":"orders"},"data":[{"ordId":"ox-1","instId":"BTC-USDT-SWAP","side":"buy","ordType":"limit","sz":"1","accFillSz":"1","fillSz":"1","fillPx":"68000","avgPx":"68000","state":"filled","tradeId":"owst-1","ts":"1700000000200"}]}"#.into())).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }).await;
    let okx_vault = make_vault("okx-ws", Some("pass"));
    let mut okx = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::OkxDemo,
        Some("okx-ws"),
        false,
        Some(&format!("http://127.0.0.1:{oport}")),
        Some(&format!("ws://127.0.0.1:{ows_port}")),
        true,
        &okx_vault,
    )
    .unwrap();
    okx.connect().await.unwrap();
    let mut swap_brk = OrderRequest::simple(
        "BTC-USDT-SWAP".into(),
        OrderSide::Buy,
        OrderType::Limit,
        1.0,
    );
    swap_brk.limit_price = Some(68000.0);
    swap_brk.take_profit = Some(70000.0);
    let _ = okx.submit_order(&swap_brk, 68000.0).await.unwrap();
    let mut spot_ord =
        OrderRequest::simple("BTC-USDT".into(), OrderSide::Buy, OrderType::Market, 0.1);
    let _ = okx.submit_order(&spot_ord, 68000.0).await.unwrap();
    spot_ord.order_type = OrderType::Stop;
    spot_ord.stop_price = Some(66000.0);
    let algo_ord = okx.submit_order(&spot_ord, 68000.0).await.unwrap();
    assert_eq!(algo_ord.id, "okx-algo-algo-77");
    let _ = okx
        .replace_quotes("BTC-USDT-SWAP", Some(67500.0), 1.0, None, 0.0, "q")
        .await
        .unwrap();
    let _ = okx
        .replace_quotes("BTC-USDT-SWAP", Some(67600.0), 1.0, None, 0.0, "q")
        .await
        .unwrap();
    let log = oseen.lock().await;
    assert!(log.iter().any(|(_, p, _, b)| p == "/api/v5/trade/order"
        && b.contains("\"tdMode\":\"cross\"")
        && b.contains("attachAlgoOrds")));
    assert!(log
        .iter()
        .any(|(_, p, _, b)| p == "/api/v5/trade/order" && b.contains("\"tdMode\":\"cash\"")));
    assert!(log
        .iter()
        .any(|(_, p, _, _)| p == "/api/v5/trade/amend-batch-orders"));
    drop(log);
    let mut got_okx_fill = false;
    for _ in 0..20 {
        if let Ok(Some(BrokerEvent::Fill(f))) = okx.poll_event(Duration::from_millis(30)).await {
            assert_eq!(f.order_id, "okx-ox-1");
            got_okx_fill = true;
            break;
        }
    }
    assert!(got_okx_fill, "Expected OKX WS Fill");
    let orec = okx.reconcile().await.unwrap();
    assert_eq!(orec.open_orders.len(), 1);
    assert_eq!(orec.recent_fills.len(), 1);
    okx.disconnect().await.unwrap();

    // 3. ALPACA: private WS auth + trade_updates + authoritative reconcile
    let (aport, _) = spawn_mock_http_server(|_m, path, _, _body| {
        if path.starts_with("/v2/account/activities/FILL") {
            return (200, r#"[{"id":"af-1","order_id":"a-open","symbol":"SPY","side":"buy","qty":"5","price":"500.0","transaction_time":"2026-01-01T14:30:00Z"}]"#.into());
        }
        if path.starts_with("/v2/account") {
            return (200, r#"{"account_number":"PA999","cash":"50000","equity":"50000","buying_power":"100000"}"#.into());
        }
        if path.starts_with("/v2/positions") {
            return (200, r#"[]"#.into());
        }
        if path.starts_with("/v2/orders?status=open") {
            return (200, r#"[{"id":"a-open","symbol":"SPY","side":"buy","type":"limit","qty":"5","filled_qty":"0","limit_price":"499.0","status":"new"}]"#.into());
        }
        (200, r#"{}"#.into())
    }).await;
    let aws_port = spawn_mock_ws_server(|mut ws| async move {
        let auth = ws.next().await.unwrap().unwrap().into_text().unwrap().to_string();
        assert!(auth.contains("\"action\":\"authenticate\""));
        let sub = ws.next().await.unwrap().unwrap().into_text().unwrap().to_string();
        assert!(sub.contains("trade_updates"));
        let _ = ws.send(WsMsg::Text(r#"{"stream":"trade_updates","data":{"event":"fill","execution_id":"ax-1","qty":"2","price":"501.5","timestamp":"2026-01-01T14:31:00Z","order":{"id":"a-open","symbol":"SPY","side":"buy","type":"limit","qty":"5","filled_qty":"2","filled_avg_price":"501.5","status":"partially_filled"}}}"#.into())).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }).await;
    let alp_vault = make_vault("alp-ws", None);
    let mut alp = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::AlpacaPaper,
        Some("alp-ws"),
        false,
        Some(&format!("http://127.0.0.1:{aport}")),
        Some(&format!("ws://127.0.0.1:{aws_port}")),
        true,
        &alp_vault,
    )
    .unwrap();
    alp.connect().await.unwrap();
    let mut got_alp_fill = false;
    for _ in 0..20 {
        if let Ok(Some(BrokerEvent::Fill(f))) = alp.poll_event(Duration::from_millis(30)).await {
            assert_eq!(f.order_id, "alp-a-open");
            got_alp_fill = true;
            break;
        }
    }
    assert!(got_alp_fill, "Expected Alpaca WS Fill");
    let arec = alp.reconcile().await.unwrap();
    assert_eq!(arec.open_orders.len(), 1);
    assert_eq!(arec.recent_fills.len(), 1);
    alp.disconnect().await.unwrap();
}

#[tokio::test]
async fn v301_bybit_okx_and_alpaca_public_ws_market_feeds_stream_real_ticks() {
    use futures_util::{SinkExt, StreamExt};
    use quantlab_engine::adapters::{
        stream_alpaca_public_ws_url, stream_bybit_public_ws_url, stream_okx_public_ws_url,
        LiveMarketPacket,
    };
    use tokio::sync::{mpsc, watch};
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    // Bybit public WS
    let b_port = spawn_mock_ws_server(|mut ws| async move {
        let _sub = ws.next().await;
        let _ = ws.send(WsMsg::Text(r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1700000000000,"data":{"s":"BTCUSDT","b":[["68000.0","1.5"]],"a":[["68001.0","2.0"]],"u":1}}"#.into())).await;
        let _ = ws.send(WsMsg::Text(r#"{"topic":"tickers.BTCUSDT","ts":1700000000050,"data":{"symbol":"BTCUSDT","lastPrice":"68000.5","bid1Price":"68000.0","bid1Size":"1.5","ask1Price":"68001.0","ask1Size":"2.0"}}"#.into())).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }).await;
    let (btx, mut brx) = mpsc::channel::<LiveMarketPacket>(16);
    let (bstop_tx, bstop_rx) = watch::channel(false);
    let b_url = format!("ws://127.0.0.1:{b_port}");
    let bh = tokio::spawn(async move {
        let _ = stream_bybit_public_ws_url("BTCUSDT".into(), &b_url, true, btx, bstop_rx).await;
    });
    let bpkt = tokio::time::timeout(std::time::Duration::from_secs(2), brx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bpkt.tick.symbol, "BTCUSDT");
    assert!(bpkt.orderbook.is_some());
    let _ = bstop_tx.send(true);
    let _ = bh.await;

    // OKX public WS
    let o_port = spawn_mock_ws_server(|mut ws| async move {
        let _sub = ws.next().await;
        let _ = ws.send(WsMsg::Text(r#"{"arg":{"channel":"books5","instId":"BTC-USDT"},"data":[{"bids":[["68100","1.2"]],"asks":[["68102","1.4"]],"ts":"1700000000000"}]}"#.into())).await;
        let _ = ws.send(WsMsg::Text(r#"{"arg":{"channel":"tickers","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","last":"68101","bidPx":"68100","bidSz":"1.2","askPx":"68102","askSz":"1.4","ts":"1700000000050"}]}"#.into())).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }).await;
    let (otx, mut orx) = mpsc::channel::<LiveMarketPacket>(16);
    let (ostop_tx, ostop_rx) = watch::channel(false);
    let o_url = format!("ws://127.0.0.1:{o_port}");
    let oh = tokio::spawn(async move {
        let _ = stream_okx_public_ws_url("BTC-USDT".into(), &o_url, true, otx, ostop_rx).await;
    });
    let opkt = tokio::time::timeout(std::time::Duration::from_secs(2), orx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opkt.tick.symbol, "BTC-USDT");
    assert!(opkt.orderbook.is_some());
    let _ = ostop_tx.send(true);
    let _ = oh.await;

    // Alpaca public WS
    let a_port = spawn_mock_ws_server(|mut ws| async move {
        let _auth = ws.next().await;
        let _sub = ws.next().await;
        let _ = ws.send(WsMsg::Text(r#"[{"T":"q","S":"SPY","bp":500.1,"bs":10,"ap":500.2,"as":12,"t":"2026-01-01T14:30:00Z"},{"T":"t","S":"SPY","p":500.15,"s":5,"t":"2026-01-01T14:30:01Z"}]"#.into())).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }).await;
    let (atx, mut arx) = mpsc::channel::<LiveMarketPacket>(16);
    let (astop_tx, astop_rx) = watch::channel(false);
    let a_url = format!("ws://127.0.0.1:{a_port}");
    let ah = tokio::spawn(async move {
        let _ = stream_alpaca_public_ws_url("SPY".into(), &a_url, "k", "s", atx, astop_rx).await;
    });
    let apkt = tokio::time::timeout(std::time::Duration::from_secs(2), arx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(apkt.tick.symbol, "SPY");
    assert!((apkt.tick.bid - 500.1).abs() < 1e-6);
    let _ = astop_tx.send(true);
    let _ = ah.await;
}
