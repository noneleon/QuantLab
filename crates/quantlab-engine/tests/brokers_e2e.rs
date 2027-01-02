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
use std::time::Duration;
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

    // Bybit public WS (snapshot u=1 -> contiguous delta u=2 -> gap delta u=5 dropped until resync)
    let b_port = spawn_mock_ws_server(|mut ws| async move {
        let _sub = ws.next().await;
        let _ = ws.send(WsMsg::Text(r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1700000000000,"data":{"s":"BTCUSDT","b":[["68000.0","1.5"]],"a":[["68001.0","2.0"]],"u":1}}"#.into())).await;
        let _ = ws.send(WsMsg::Text(r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1700000000020,"data":{"s":"BTCUSDT","b":[["68000.5","2.25"]],"a":[],"u":2}}"#.into())).await;
        let _ = ws.send(WsMsg::Text(r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1700000000030,"data":{"s":"BTCUSDT","b":[["68009.0","9.0"]],"a":[],"u":5}}"#.into())).await;
        let _ = ws.send(WsMsg::Text(r#"{"topic":"tickers.BTCUSDT","ts":1700000000050,"data":{"symbol":"BTCUSDT","lastPrice":"68000.5","bid1Price":"68000.5","bid1Size":"2.25","ask1Price":"68001.0","ask1Size":"2.0"}}"#.into())).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }).await;
    let (btx, mut brx) = mpsc::channel::<LiveMarketPacket>(16);
    let (bstop_tx, bstop_rx) = watch::channel(false);
    let b_url = format!("ws://127.0.0.1:{b_port}");
    let bh = tokio::spawn(async move {
        let _ = stream_bybit_public_ws_url("BTCUSDT".into(), &b_url, true, btx, bstop_rx).await;
    });
    let bpkt1 = tokio::time::timeout(std::time::Duration::from_secs(2), brx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bpkt1.tick.symbol, "BTCUSDT");
    assert_eq!(bpkt1.book_update_id, Some(1));
    let bpkt2 = tokio::time::timeout(std::time::Duration::from_secs(2), brx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bpkt2.book_update_id, Some(2));
    assert_eq!(
        bpkt2.orderbook.as_ref().unwrap().bids[0].price,
        68000.5,
        "Expected L2DiffDepthSynchronizer to merge contiguous delta u=2"
    );
    // Next packet must be the ticker frame (gap delta u=5 was dropped by L2DiffDepthSynchronizer).
    let bpkt3 = tokio::time::timeout(std::time::Duration::from_secs(2), brx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bpkt3.book_update_id, None);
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

#[tokio::test]
async fn v302_binance_futures_defers_reduce_only_brackets_until_fill_e2e() {
    use futures_util::SinkExt;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::sync::mpsc;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    let order_seq = Arc::new(AtomicU64::new(200));
    let seq_clone = order_seq.clone();
    let (port, seen) = spawn_mock_http_server(move |method, path, _, _body| {
        if path.starts_with("/fapi/v2/account") {
            return (
                200,
                r#"{"availableBalance":"50000","totalMarginBalance":"50000","positions":[]}"#
                    .into(),
            );
        }
        if path.starts_with("/fapi/v1/listenKey") {
            return (200, r#"{"listenKey":"lk-fut-brk"}"#.into());
        }
        if path.starts_with("/fapi/v1/openOrders") {
            return (200, "[]".into());
        }
        if path.starts_with("/fapi/v1/userTrades") {
            return (200, "[]".into());
        }
        if method == "POST" && path.starts_with("/fapi/v1/order") {
            let oid = seq_clone.fetch_add(1, Ordering::SeqCst) + 1;
            return (
                200,
                format!(r#"{{"orderId":{oid},"status":"NEW","executedQty":"0","avgPrice":"0"}}"#),
            );
        }
        if method == "DELETE" && path.starts_with("/fapi/v1/order") {
            return (200, r#"{"status":"CANCELED"}"#.into());
        }
        (200, "{}".into())
    })
    .await;

    let (push_tx, push_rx) = mpsc::channel::<String>(16);
    let push_rx = Arc::new(tokio::sync::Mutex::new(push_rx));
    let rx_bg = push_rx.clone();
    let ws_port = spawn_mock_ws_server(move |mut ws| {
        let rx_inner = rx_bg.clone();
        async move {
            let mut guard = rx_inner.lock().await;
            while let Some(msg) = guard.recv().await {
                if ws.send(WsMsg::Text(msg.into())).await.is_err() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await;

    let vault = make_vault("bn-fut-defer", None);
    let mut fut = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BinanceFuturesTestnet,
        Some("bn-fut-defer"),
        false,
        Some(&format!("http://127.0.0.1:{port}")),
        Some(&format!("ws://127.0.0.1:{ws_port}")),
        true,
        &vault,
    )
    .unwrap();
    fut.connect().await.unwrap();

    // Parent 1 (orderId 201): resting Limit entry MUST NOT submit TP/SL legs before fill!
    let mut p1 = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    p1.limit_price = Some(68000.0);
    p1.take_profit = Some(71000.0);
    p1.stop_loss = Some(66000.0);
    p1.client_order_id = Some("f-fill".into());
    let ord1 = fut.submit_order(&p1, 68000.0).await.unwrap();
    assert_eq!(ord1.id, "bf-201");
    assert_eq!(ord1.status, OrderStatus::Accepted);

    {
        let reqs = seen.lock().await;
        let bracket_posts = reqs
            .iter()
            .filter(|(m, p, _, _)| {
                m == "POST" && (p.contains("TAKE_PROFIT_MARKET") || p.contains("STOP_MARKET"))
            })
            .count();
        assert_eq!(
            bracket_posts, 0,
            "Resting Futures Limit entry must defer reduceOnly TP/SL legs until fill"
        );
    }

    // Push full WS fill for bf-201 -> both reduceOnly legs MUST now be submitted!
    push_tx
        .send(r#"{"e":"ORDER_TRADE_UPDATE","o":{"s":"BTCUSDT","S":"BUY","i":201,"c":"f-fill","x":"TRADE","X":"FILLED","q":"1.0","z":"1.0","l":"1.0","L":"68000.0","ap":"68000.0","t":9001,"T":1700000000100,"n":"0.1","rp":"0","m":true}}"#.into())
        .await
        .unwrap();
    let mut saw_fill = false;
    for _ in 0..25 {
        if let Ok(Some(BrokerEvent::Fill(f))) = fut.poll_event(Duration::from_millis(30)).await {
            assert_eq!(f.order_id, "bf-201");
            assert_eq!(f.fill_id, "bf-t-9001");
            saw_fill = true;
            break;
        }
    }
    assert!(saw_fill, "Expected Futures WS fill for bf-201");
    {
        let reqs = seen.lock().await;
        let tp_ok = reqs.iter().any(|(m, p, _, _)| {
            m == "POST"
                && p.contains("type=TAKE_PROFIT_MARKET")
                && p.contains("reduceOnly=true")
                && p.contains("newClientOrderId=f-fill-tp")
        });
        let sl_ok = reqs.iter().any(|(m, p, _, _)| {
            m == "POST"
                && p.contains("type=STOP_MARKET")
                && p.contains("reduceOnly=true")
                && p.contains("newClientOrderId=f-fill-sl")
        });
        assert!(
            tp_ok && sl_ok,
            "Expected deferred reduceOnly TP/SL legs for f-fill, saw: {:?}",
            *reqs
        );
    }

    // Parent 2: cancelled over WS -> ZERO bracket legs posted.
    let mut p2 = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    p2.limit_price = Some(67000.0);
    p2.take_profit = Some(72000.0);
    p2.stop_loss = Some(65000.0);
    p2.client_order_id = Some("f-cxl-ws".into());
    let ord2 = fut.submit_order(&p2, 67000.0).await.unwrap();
    let ord2_num: u64 = ord2.id.strip_prefix("bf-").unwrap().parse().unwrap();
    push_tx
        .send(format!(r#"{{"e":"ORDER_TRADE_UPDATE","o":{{"s":"BTCUSDT","S":"BUY","i":{ord2_num},"c":"f-cxl-ws","x":"CANCELED","X":"CANCELED","q":"1.0","z":"0","l":"0","L":"0","ap":"0","t":0,"T":1700000000200}}}}"#))
        .await
        .unwrap();
    for _ in 0..20 {
        if let Ok(Some(BrokerEvent::OrderUpdate(o))) =
            fut.poll_event(Duration::from_millis(30)).await
        {
            if o.id == ord2.id && o.status == OrderStatus::Cancelled {
                break;
            }
        }
    }
    push_tx
        .send(format!(r#"{{"e":"ORDER_TRADE_UPDATE","o":{{"s":"BTCUSDT","S":"BUY","i":{ord2_num},"c":"f-cxl-ws","x":"TRADE","X":"FILLED","q":"1.0","z":"1.0","l":"1.0","L":"67000.0","ap":"67000.0","t":9002,"T":1700000000210}}}}"#))
        .await
        .unwrap();
    let _ = fut.poll_event(Duration::from_millis(100)).await;

    // Parent 3: cancelled via REST -> ZERO bracket legs even after stale fill event.
    let mut p3 = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    p3.limit_price = Some(66500.0);
    p3.take_profit = Some(72000.0);
    p3.stop_loss = Some(64500.0);
    p3.client_order_id = Some("f-cxl-rest".into());
    let ord3 = fut.submit_order(&p3, 66500.0).await.unwrap();
    let ord3_num: u64 = ord3.id.strip_prefix("bf-").unwrap().parse().unwrap();
    fut.cancel_order(&ord3.id).await.unwrap();
    push_tx
        .send(format!(r#"{{"e":"ORDER_TRADE_UPDATE","o":{{"s":"BTCUSDT","S":"BUY","i":{ord3_num},"c":"f-cxl-rest","x":"TRADE","X":"FILLED","q":"1.0","z":"1.0","l":"1.0","L":"66500.0","ap":"66500.0","t":9003,"T":1700000000300}}}}"#))
        .await
        .unwrap();
    let _ = fut.poll_event(Duration::from_millis(100)).await;

    {
        let reqs = seen.lock().await;
        assert!(
            !reqs.iter().any(|(_, p, _, _)| p.contains("f-cxl-ws-tp")
                || p.contains("f-cxl-ws-sl")
                || p.contains("f-cxl-rest-tp")
                || p.contains("f-cxl-rest-sl")),
            "Cancelled Futures parents must never fire deferred bracket legs: {:?}",
            *reqs
        );
    }
    fut.disconnect().await.unwrap();
}

#[tokio::test]
async fn v302_broker_ws_fill_dispatches_on_order_event_and_routes_followup_e2e() {
    use futures_util::SinkExt;
    use quantlab_core::{Resolution, StrategyLanguage};
    use quantlab_engine::adapters::MarketFeedSource;
    use quantlab_engine::paper::{PaperDeployRequest, PaperEngineManager};
    use quantlab_runtime::StrategyProjectStore;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::sync::mpsc;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let tmp_ws = std::env::temp_dir().join(format!("ql_v302_cb_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root, &tmp_ws).unwrap();
    let proj = store
        .create_project(
            "WS Callback Parity Test",
            "v3.0.2 broker WS callback E2E",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    let script = r#"
        fn initialize(ctx) {
            ctx.state_set("entered", false);
            ctx.state_set("followup_sent", false);
        }
        fn on_tick(ctx, tick) {
            if !ctx.state_get("entered") {
                ctx.state_set("entered", true);
                ctx.market_order(tick.symbol, 1.0);
            }
        }
        fn on_order_event(ctx, ord) {
            if ord.status == "filled" && !ctx.state_get("followup_sent") {
                let h = ctx.history(ord.symbol, 1, "minute");
                ctx.log("WS_CB_FIRED id=" + ord.id + " hist=" + h.len().to_string());
                ctx.state_set("followup_sent", true);
                ctx.market_order(ord.symbol, 0.5);
            }
        }
    "#;
    store.write_file(&proj.id, "main.rhai", script).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    let (push_tx, push_rx) = mpsc::channel::<String>(16);
    let push_rx = Arc::new(tokio::sync::Mutex::new(push_rx));
    let rx_bg = push_rx.clone();
    let ws_port = spawn_mock_ws_server(move |mut ws| {
        let rx_inner = rx_bg.clone();
        async move {
            let mut guard = rx_inner.lock().await;
            while let Some(msg) = guard.recv().await {
                if ws.send(WsMsg::Text(msg.into())).await.is_err() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    })
    .await;

    let order_seq = Arc::new(AtomicU64::new(1000));
    let seq_bg = order_seq.clone();
    let tx_bg = push_tx.clone();
    let (http_port, seen_http) = spawn_mock_http_server(move |method, path, _, _body| {
        if path.starts_with("/api/v3/account") {
            return (
                200,
                r#"{"balances":[{"asset":"USDT","free":"100000.0","locked":"0.0"}]}"#.into(),
            );
        }
        if path.starts_with("/api/v3/userDataStream") {
            return (200, r#"{"listenKey":"lk-cb"}"#.into());
        }
        if path.starts_with("/api/v3/openOrders") || path.starts_with("/api/v3/myTrades") {
            return (200, "[]".into());
        }
        if method == "POST" && path.starts_with("/api/v3/order") {
            let oid = seq_bg.fetch_add(1, Ordering::SeqCst) + 1;
            if oid == 1001 {
                let ts_ms = chrono::Utc::now().timestamp_millis();
                let ev = format!(
                    r#"{{"e":"executionReport","s":"BTCUSDT","S":"BUY","i":{oid},"c":"entry","q":"1.0","z":"1.0","l":"1.0","L":"68000.0","x":"TRADE","X":"FILLED","t":555,"T":{ts_ms},"n":"0.0","m":false}}"#
                );
                let tx = tx_bg.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    let _ = tx.send(ev).await;
                });
            }
            return (
                200,
                format!(r#"{{"orderId":{oid},"status":"NEW","executedQty":"0","avgPrice":"0"}}"#),
            );
        }
        (200, "{}".into())
    })
    .await;

    let vault = make_vault("bn-ws-cb", None);
    let mgr = PaperEngineManager::new()
        .with_secret_vault(vault)
        .with_loopback_overrides(true);
    let snap = mgr
        .deploy(
            proj.clone(),
            proj_dir,
            repo_root.join("runtime"),
            PaperDeployRequest {
                project_id: proj.id.clone(),
                symbol: "BTCUSDT".into(),
                execution_venue: ExecutionVenue::BinanceSpotTestnet,
                feed_source: MarketFeedSource::SimulatedTick,
                resolution: Some(Resolution::Tick),
                tick_interval_ms: 20,
                start_price: 68_000.0,
                parameters: HashMap::new(),
                execution: ExecutionConfig::default(),
                risk: Some(RiskConfig::default()),
                ibkr: Default::default(),
                credential_profile: Some("bn-ws-cb".into()),
                arm_live_trading: false,
                broker_endpoint_override: Some(format!("http://127.0.0.1:{http_port}")),
                ws_endpoint_override: Some(format!("ws://127.0.0.1:{ws_port}")),
                extra_venues: Vec::new(),
                ..Default::default()
            },
            HashMap::new(),
        )
        .await
        .unwrap();

    let mut cb_seen = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(cur) = mgr.get(&snap.id) {
            if cur
                .logs
                .iter()
                .any(|l| l.message.contains("WS_CB_FIRED id=bn-1001"))
            {
                cb_seen = true;
                break;
            }
        }
    }
    assert!(
        cb_seen,
        "Expected broker WS Fill to fire strategy on_order_event"
    );

    // Confirm follow-up order was routed to POST /api/v3/order!
    let mut order_posts = 0usize;
    for _ in 0..40 {
        order_posts = seen_http
            .lock()
            .await
            .iter()
            .filter(|(m, p, _, _)| m == "POST" && p.starts_with("/api/v3/order"))
            .count();
        if order_posts >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(
        order_posts >= 2,
        "Expected entry + on_order_event follow-up POST /api/v3/order, got {order_posts}"
    );
    let _ = mgr.stop(&snap.id).await;
    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[tokio::test]
async fn v302_alpaca_dedup_binance_reconcile_trades_and_no_double_apply_e2e() {
    use quantlab_core::{Resolution, StrategyLanguage};
    use quantlab_engine::adapters::MarketFeedSource;
    use quantlab_engine::brokers::alpaca::{parse_alpaca_activity_fill, parse_alpaca_ws_event};
    use quantlab_engine::paper::{PaperDeployRequest, PaperEngineManager};
    use quantlab_runtime::StrategyProjectStore;
    use std::collections::HashMap;
    use std::path::PathBuf;

    // 1. Verify Alpaca WS vs REST canonical fill_id deduplication (YYYYMMDDHHMMSSsss::uuid prefix stripped).
    let rest_val: Value = serde_json::json!({
        "id": "20261229120000123::exec-uuid-42",
        "order_id": "ord-99",
        "symbol": "SPY",
        "side": "buy",
        "qty": "5",
        "price": "500.25",
        "transaction_time": "2026-12-29T12:00:00Z"
    });
    let ws_txt = r#"{"stream":"trade_updates","data":{"event":"fill","execution_id":"exec-uuid-42","qty":"5","price":"500.25","timestamp":"2026-12-29T12:00:00Z","order":{"id":"ord-99","symbol":"SPY","side":"buy","type":"limit","qty":"5","filled_qty":"5","filled_avg_price":"500.25","status":"filled"}}}"#;
    let rest_fill = parse_alpaca_activity_fill(&rest_val).unwrap();
    let ws_fill = match parse_alpaca_ws_event(ws_txt).unwrap() {
        BrokerEvent::Fill(f) => f,
        other => panic!("expected Fill, got {other:?}"),
    };
    assert_eq!(rest_fill.fill_id, "alp-e-exec-uuid-42");
    assert_eq!(ws_fill.fill_id, rest_fill.fill_id);

    // Fallback ID when WS omits execution_id starts with `alp-e-fb-` for secondary dedup guard.
    let ws_no_exec = r#"{"stream":"trade_updates","data":{"event":"fill","qty":"3","price":"499.5","timestamp":"2026-12-29T12:00:05Z","order":{"id":"ord-100","symbol":"SPY","side":"sell","type":"limit","qty":"3","filled_qty":"3","filled_avg_price":"499.5","status":"filled"}}}"#;
    let ws_fb = match parse_alpaca_ws_event(ws_no_exec).unwrap() {
        BrokerEvent::Fill(f) => f,
        other => panic!("expected Fill, got {other:?}"),
    };
    assert!(
        ws_fb.fill_id.starts_with("alp-e-fb-"),
        "Expected fallback Alpaca fill ID prefix, got {}",
        ws_fb.fill_id
    );

    // 2. Verify Binance USD-M Futures reconcile() recovers /fapi/v1/userTrades with `bf-t-*` matching WS 1-to-1.
    let now_ms = chrono::Utc::now().timestamp_millis();
    let (fport, _) = spawn_mock_http_server(move |_m, path, _, _| {
        if path.starts_with("/fapi/v2/account") {
            return (
                200,
                r#"{"availableBalance":"40000","totalMarginBalance":"40000","positions":[{"symbol":"BTCUSDT","positionAmt":"0.5","entryPrice":"68000","unrealizedProfit":"0"}]}"#.into(),
            );
        }
        if path.starts_with("/fapi/v1/listenKey") {
            return (200, r#"{"listenKey":"lk-rec-fut"}"#.into());
        }
        if path.starts_with("/fapi/v1/openOrders") {
            return (200, "[]".into());
        }
        if path.starts_with("/fapi/v1/userTrades") {
            return (
                200,
                format!(
                    r#"[{{"id":99,"orderId":888,"symbol":"BTCUSDT","side":"BUY","qty":"0.5","price":"68000.0","commission":"0.5","realizedPnl":"0","maker":true,"time":{now_ms}}}]"#
                ),
            );
        }
        (200, "{}".into())
    })
    .await;
    let fvault = make_vault("bf-rec-prof", None);
    let mut fadapter = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BinanceFuturesTestnet,
        Some("bf-rec-prof"),
        false,
        Some(&format!("http://127.0.0.1:{fport}")),
        Some("ws://127.0.0.1:9"),
        true,
        &fvault,
    )
    .unwrap();
    fadapter.connect().await.unwrap();
    let frec = fadapter.reconcile().await.unwrap();
    assert_eq!(frec.recent_fills.len(), 1);
    assert_eq!(frec.recent_fills[0].fill_id, "bf-t-99");
    let ws_fut = parse_binance_user_stream_event(
        r#"{"e":"ORDER_TRADE_UPDATE","o":{"s":"BTCUSDT","S":"BUY","i":888,"x":"TRADE","X":"FILLED","q":"0.5","z":"0.5","l":"0.5","L":"68000.0","t":99,"T":1700000000000,"n":"0.5","rp":"0","m":true}}"#,
    )
    .unwrap();
    match ws_fut {
        BrokerEvent::Fill(f) => assert_eq!(f.fill_id, frec.recent_fills[0].fill_id),
        other => panic!("expected Futures Fill, got {other:?}"),
    }
    fadapter.disconnect().await.unwrap();

    // 3. Verify Binance Spot periodic reconcile() in run_broker_adapter_session:
    //    - Filters out pre-session fill (`bn-t-1`, 1 hour old)
    //    - Recovers in-session fill (`bn-t-2`) & fires `on_order_event`
    //    - Does NOT double-apply fill cash on top of `rec.account.cash` (stays exactly 95000.0)
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let tmp_ws = std::env::temp_dir().join(format!("ql_v302_rec_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root, &tmp_ws).unwrap();
    let proj = store
        .create_project(
            "Reconcile Parity Test",
            "v3.0.2 reconcile parity E2E",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    let script = r#"
        fn initialize(ctx) {}
        fn on_order_event(ctx, ord) {
            ctx.log("REC_CB_FIRED id=" + ord.id + " status=" + ord.status);
        }
    "#;
    store.write_file(&proj.id, "main.rhai", script).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    let pre_session_ms = now_ms - 3_600_000;
    let (sport, _) = spawn_mock_http_server(move |_m, path, _, _| {
        if path.starts_with("/api/v3/account") {
            return (
                200,
                r#"{"balances":[{"asset":"USDT","free":"95000.0","locked":"0.0"},{"asset":"BTC","free":"1.0","locked":"0.0"}]}"#.into(),
            );
        }
        if path.starts_with("/api/v3/userDataStream") {
            return (200, r#"{"listenKey":"lk-rec-spot"}"#.into());
        }
        if path.starts_with("/api/v3/openOrders") {
            return (200, "[]".into());
        }
        if path.starts_with("/api/v3/myTrades") {
            return (
                200,
                format!(
                    r#"[
                        {{"id":1,"orderId":5001,"symbol":"BTCUSDT","isBuyer":true,"qty":"1.0","price":"5000.0","commission":"0.0","isMaker":true,"time":{pre_session_ms}}},
                        {{"id":2,"orderId":5002,"symbol":"BTCUSDT","isBuyer":true,"qty":"1.0","price":"5000.0","commission":"0.0","isMaker":true,"time":{now_ms}}}
                    ]"#
                ),
            );
        }
        (200, "{}".into())
    })
    .await;

    let svault = make_vault("bn-rec-spot", None);
    let mgr = PaperEngineManager::new()
        .with_secret_vault(svault)
        .with_loopback_overrides(true)
        .with_reconcile_interval(Duration::from_millis(60));
    let snap = mgr
        .deploy(
            proj.clone(),
            proj_dir,
            repo_root.join("runtime"),
            PaperDeployRequest {
                project_id: proj.id.clone(),
                symbol: "BTCUSDT".into(),
                execution_venue: ExecutionVenue::BinanceSpotTestnet,
                feed_source: MarketFeedSource::SimulatedTick,
                resolution: Some(Resolution::Tick),
                tick_interval_ms: 40,
                start_price: 5_000.0,
                parameters: HashMap::new(),
                execution: ExecutionConfig::default(),
                risk: Some(RiskConfig::default()),
                ibkr: Default::default(),
                credential_profile: Some("bn-rec-spot".into()),
                arm_live_trading: false,
                broker_endpoint_override: Some(format!("http://127.0.0.1:{sport}")),
                ws_endpoint_override: Some("ws://127.0.0.1:9".into()),
                extra_venues: Vec::new(),
                ..Default::default()
            },
            HashMap::new(),
        )
        .await
        .unwrap();

    let mut matched_rec = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if let Ok(cur) = mgr.get(&snap.id) {
            if !cur.recent_fills.is_empty()
                && cur
                    .logs
                    .iter()
                    .any(|l| l.message.contains("REC_CB_FIRED id=bn-5002"))
            {
                let ids: Vec<&str> = cur
                    .recent_fills
                    .iter()
                    .map(|f| f.fill_id.as_str())
                    .collect();
                assert_eq!(
                    ids,
                    vec!["bn-t-2"],
                    "Pre-session fill bn-t-1 must be filtered out"
                );
                assert!(
                    (cur.portfolio.cash - 95_000.0).abs() < 1e-6,
                    "Expected authoritative rec.account cash 95000.0 with zero double-application, got {}",
                    cur.portfolio.cash
                );
                matched_rec = true;
                break;
            }
        }
    }
    assert!(
        matched_rec,
        "Expected periodic reconcile() to recover bn-t-2 and fire on_order_event"
    );
    let _ = mgr.stop(&snap.id).await;
    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[tokio::test]
async fn v310_live_perp_funding_settlement_reconcile_safe_e2e() {
    use quantlab_core::{Fill, OrderSide, SymbolProperties, SymbolPropertiesRegistry};
    use quantlab_engine::paper::LiveFundingTracker;
    use quantlab_engine::portfolio::PortfolioAccountant;

    let mut reg = SymbolPropertiesRegistry::new("USD", Some(quantlab_core::AssetClass::Crypto));
    reg.upsert(SymbolProperties::preset_for("BTCUSDT"));
    let mut remote_acct = PortfolioAccountant::with_config(
        100_000.0,
        quantlab_core::AccountType::Margin,
        reg.clone(),
    );
    let mut local_acct =
        PortfolioAccountant::with_config(100_000.0, quantlab_core::AccountType::Margin, reg);
    let fill = Fill {
        fill_id: "f1".into(),
        order_id: "o1".into(),
        symbol: "BTCUSDT".into(),
        side: OrderSide::Buy,
        quantity: 2.0,
        price: 50_000.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: 1_000,
        realized_pnl: 0.0,
        is_maker: false,
    };
    remote_acct.apply_fill(&mut fill.clone());
    local_acct.apply_fill(&mut fill.clone());

    let eight_h_ns: i64 = 8 * 3_600 * 1_000_000_000;
    let t_before_boundary = eight_h_ns * 2_000 - 60_000_000_000;
    let t_after_boundary = eight_h_ns * 2_000 + 1_000_000_000;
    let t_venue_next = t_after_boundary + 30_000_000_000;

    let mut tracker_remote = LiveFundingTracker::default();
    let mut tracker_local = LiveFundingTracker::default();

    // First packet seeds bucket and funding rate without retroactively firing mid-interval funding.
    assert!(tracker_remote
        .on_market_packet(
            "BTCUSDT",
            t_before_boundary,
            50_000.0,
            Some(1.0), // +1 bps paid by long => -$10.00 on $100k notional
            Some(t_venue_next),
            ExecutionVenue::BybitTestnet,
            &mut remote_acct,
            false,
        )
        .is_none());
    assert!(tracker_local
        .on_market_packet(
            "BTCUSDT",
            t_before_boundary,
            50_000.0,
            Some(1.0),
            None,
            ExecutionVenue::LocalPaper,
            &mut local_acct,
            true,
        )
        .is_none());

    // Crossing 8h UTC boundary settles funding:
    // - Remote broker session tracks total_funding_cash & emits [FUNDING] log, leaving cash untouched for reconcile()
    // - LocalPaper session actually adjusts cash balance
    let remote_msg = tracker_remote
        .on_market_packet(
            "BTCUSDT",
            t_after_boundary,
            50_000.0,
            Some(1.0),
            Some(t_venue_next),
            ExecutionVenue::BybitTestnet,
            &mut remote_acct,
            false,
        )
        .expect("expected 8h funding event on remote perp");
    assert!(remote_msg.contains("[FUNDING]") && remote_msg.contains("exchange-reconciled"));
    assert!((remote_acct.total_funding_cash - (-10.0)).abs() < 1e-6);
    assert!(
        (remote_acct.cash - 0.0).abs() < 1e-6,
        "remote funding must not double-mutate cash overwritten by reconcile()"
    );

    let local_msg = tracker_local
        .on_market_packet(
            "BTCUSDT",
            t_after_boundary,
            50_000.0,
            Some(1.0),
            None,
            ExecutionVenue::LocalPaper,
            &mut local_acct,
            true,
        )
        .expect("expected 8h funding event on local paper perp");
    assert!(local_msg.contains("[FUNDING]") && local_msg.contains("settled"));
    assert!((local_acct.total_funding_cash - (-10.0)).abs() < 1e-6);
    assert!((local_acct.cash - (-10.0)).abs() < 1e-6);

    // Venue-scheduled nextFundingTime triggers even within the same 8h bucket.
    let next_msg = tracker_remote
        .on_market_packet(
            "BTCUSDT",
            t_venue_next,
            50_000.0,
            Some(-0.5), // longs receive +$5.00
            None,
            ExecutionVenue::BybitTestnet,
            &mut remote_acct,
            false,
        )
        .expect("expected nextFundingTime settlement");
    assert!(next_msg.contains("[FUNDING]"));
    assert!((remote_acct.total_funding_cash - (-5.0)).abs() < 1e-6);
    assert!((remote_acct.cash - 0.0).abs() < 1e-6);
}

#[tokio::test]
async fn v310_meta_portfolio_quiet_market_ws_and_reconcile_e2e() {
    use quantlab_core::{ExecutionConfig, RiskConfig, StrategyLanguage};
    use quantlab_engine::{
        AllocationMode, MarketFeedSource, MetaPortfolioComponent, MetaPortfolioSpec,
        PaperEngineManager,
    };
    use quantlab_runtime::StrategyProjectStore;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let now_ms = chrono::Utc::now().timestamp_millis();
    let pre_session_ms = now_ms - 3_600_000;
    let rec_hits = Arc::new(AtomicUsize::new(0));
    let rec_hits_srv = rec_hits.clone();

    let (port, _) = spawn_mock_http_server(move |_m, path, _, _| {
        if path.starts_with("/api/v3/account") {
            return (
                200,
                r#"{"balances":[{"asset":"USDT","free":"88000.0","locked":"0.0"},{"asset":"BTC","free":"0.5","locked":"0.0"}]}"#.into(),
            );
        }
        if path.starts_with("/api/v3/userDataStream") {
            return (200, r#"{"listenKey":"lk-meta-quiet"}"#.into());
        }
        if path.starts_with("/api/v3/openOrders") {
            return (200, "[]".into());
        }
        if path.starts_with("/api/v3/myTrades") {
            rec_hits_srv.fetch_add(1, Ordering::SeqCst);
            return (
                200,
                format!(
                    r#"[
                        {{"id":10,"orderId":7001,"symbol":"BTCUSDT","isBuyer":true,"qty":"0.5","price":"50000.0","commission":"0.0","isMaker":true,"time":{pre_session_ms}}},
                        {{"id":20,"orderId":7002,"symbol":"BTCUSDT","isBuyer":true,"qty":"0.5","price":"50000.0","commission":"0.0","isMaker":true,"time":{now_ms}}}
                    ]"#
                ),
            );
        }
        (200, "{}".into())
    })
    .await;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let tmp_ws = std::env::temp_dir().join(format!("ql_v310_meta_quiet_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root, &tmp_ws).unwrap();
    let proj = store
        .create_project(
            "Quiet Meta Sleeve",
            "v3.1.0 quiet market reconcile E2E",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    store
        .write_file(
            &proj.id,
            "main.rhai",
            r#"
                fn initialize(ctx) {}
                fn on_order_event(ctx, ord) {
                    ctx.log("META_REC_CB id=" + ord.id + " status=" + ord.status);
                }
            "#,
        )
        .unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    // Point public WS at a closed loopback port so ZERO market ticks arrive!
    let vault = make_vault("meta-quiet-prof", None);
    let mgr = PaperEngineManager::new()
        .with_secret_vault(vault)
        .with_loopback_overrides(true)
        .with_reconcile_interval(Duration::from_millis(60));

    let spec = MetaPortfolioSpec {
        id: "meta-quiet-e2e".into(),
        name: "Quiet Market Meta".into(),
        mode: AllocationMode::EqualWeight,
        initial_capital: 100_000.0,
        rebalance_every_steps: 0,
        rebalance_cost_bps: 0.0,
        components: vec![MetaPortfolioComponent {
            project_id: proj.id.clone(),
            project_name: proj.manifest.name.clone(),
            symbol: "BTCUSDT".into(),
            weight: 1.0,
            parameters: HashMap::new(),
        }],
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        execution_venue: ExecutionVenue::BinanceSpotTestnet,
        feed_source: MarketFeedSource::SimulatedTick,
        credential_profile: Some("meta-quiet-prof".into()),
        arm_live_trading: false,
        broker_endpoint_override: Some(format!("http://127.0.0.1:{port}")),
        ws_endpoint_override: Some("ws://127.0.0.1:9".into()),
        ibkr: Default::default(),
        created_at: chrono::Utc::now().to_rfc3339(),
        ..Default::default()
    };

    let snap = mgr
        .deploy_meta_portfolio(
            spec,
            vec![(proj, proj_dir)],
            repo_root.join("runtime"),
            HashMap::new(),
            RiskConfig::default(),
        )
        .await
        .unwrap();

    let mut verified = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if let Ok(cur) = mgr.get(&snap.id) {
            if !cur.recent_fills.is_empty()
                && cur
                    .logs
                    .iter()
                    .any(|l| l.message.contains("META_REC_CB id=bn-7002"))
            {
                let ids: Vec<&str> = cur
                    .recent_fills
                    .iter()
                    .map(|f| f.fill_id.as_str())
                    .collect();
                assert_eq!(
                    ids,
                    vec!["bn-t-20"],
                    "pre-session fill bn-t-10 must be filtered"
                );
                assert!(
                    (cur.portfolio.cash - 88_000.0).abs() < 1e-6,
                    "reconcile() must overwrite authoritative cash without double-applying fill cash, got {}",
                    cur.portfolio.cash
                );
                verified = true;
                break;
            }
        }
    }
    assert!(
        verified,
        "Expected quiet-market reconcile_timer to fire with zero market ticks (hits={})",
        rec_hits.load(Ordering::SeqCst)
    );
    let _ = mgr.stop(&snap.id).await;
    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[tokio::test]
async fn v320_native_iceberg_binance_spot_and_alpaca_synthetic_fallback_e2e() {
    use quantlab_engine::brokers::binance::build_binance_order_params;
    use quantlab_engine::exec_algos::{supports_native_iceberg, ExecAlgoScheduler};

    let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 2.0);
    req.limit_price = Some(50_000.0);
    req.display_qty = Some(0.5);
    let params = build_binance_order_params(&req, false, 1_700_000_000_000, "cid-ice");
    assert!(
        params
            .iter()
            .any(|(k, v)| k == "icebergQty" && (v.parse::<f64>().unwrap_or(0.0) - 0.5).abs() < 1e-6),
        "Expected Binance Spot icebergQty=0.5 in params: {params:?}"
    );
    assert!(supports_native_iceberg(ExecutionVenue::BinanceSpotTestnet));
    assert!(!supports_native_iceberg(ExecutionVenue::AlpacaPaper));

    let mut sched = ExecAlgoScheduler::new();
    let specs = quantlab_core::SymbolPropertiesRegistry::new("USD", None);
    let pf = quantlab_core::PortfolioSnapshot {
        cash: 100_000.0,
        equity: 100_000.0,
        free_margin: 100_000.0,
        ..Default::default()
    };
    let mut risk = quantlab_engine::risk::RiskGate::new(RiskConfig::default(), 100_000.0);
    let (parent, init_children, warn) = sched.submit(
        quantlab_core::AlgoOrderSpec {
            parent_id: Some("ice-alpaca".into()),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            total_quantity: 100.0,
            limit_price: Some(150.0),
            params: quantlab_core::AlgoParams::Iceberg {
                display_qty: 20.0,
                display_variance_pct: 0.0,
                post_only: true,
                replenish_delay_ms: 0,
                prefer_venue_native: true,
            },
            seed: Some(7),
            venue: None,
            tag: "fallback".into(),
        },
        0,
        150.0,
        Some((149.95, 150.05)),
        &pf,
        &risk,
        &ExecutionConfig::default(),
        &specs,
        ExecutionVenue::AlpacaPaper,
        None,
        &[],
    );
    assert!(!parent.native_routed);
    assert!(warn.unwrap_or_default().contains("synthetic"));
    assert_eq!(init_children.len(), 1);
    assert!((init_children[0].quantity - 20.0).abs() < 1e-6);
    sched.register_child_order("ice-alpaca", "alp-child-1");

    risk.config.kill_switch_active = true;
    let (leaked, cancelled) = sched.on_timer(
        5_000_000_000,
        &std::collections::HashMap::from([("AAPL".into(), 150.0)]),
        &std::collections::HashMap::new(),
        &risk,
        &specs,
    );
    assert!(leaked.is_empty());
    assert_eq!(cancelled, vec!["alp-child-1".to_string()]);
    assert_eq!(
        sched.get("ice-alpaca").unwrap().status,
        quantlab_core::ParentAlgoStatus::RiskHalted
    );
}

#[tokio::test]
async fn v320_bybit_and_okx_option_combo_routing_e2e() {
    use quantlab_core::{ComboLeg, ComboOrderRequest, ComboStrategyKind};
    use quantlab_engine::brokers::{BybitAdapter, OkxAdapter};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn spawn_option_mock(
        venue: &'static str,
    ) -> (String, Arc<tokio::sync::Mutex<Vec<(String, String)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(tokio::sync::Mutex::new(Vec::<(String, String)>::new()));
        let seen_srv = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let seen_c = seen_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first_line = req.lines().next().unwrap_or("").to_string();
                    let body = req.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
                    seen_c.lock().await.push((first_line.clone(), body));
                    let resp_body = if venue == "bybit" {
                        r#"{"retCode":0,"retMsg":"OK","result":{"orderId":"byb-opt-1"}}"#
                            .to_string()
                    } else {
                        r#"{"code":"0","msg":"","data":[{"ordId":"okx-opt-1"}]}"#.to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), seen)
    }

    let (byb_url, byb_seen) = spawn_option_mock("bybit").await;
    let mut byb = BybitAdapter::new(
        ExecutionVenue::BybitTestnet,
        BrokerCredentials {
            api_key: "k".into(),
            api_secret: "s".into(),
            passphrase: None,
        },
        byb_url,
        false,
    );
    let combo = ComboOrderRequest {
        combo_id: Some("btc-opt-vert".into()),
        kind: ComboStrategyKind::Vertical,
        underlying: "BTC".into(),
        quantity: 1.0,
        legs: vec![
            ComboLeg {
                symbol: "BTC-26DEC26-95000-C".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
            ComboLeg {
                symbol: "BTC-26DEC26-100000-C".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
        ],
        net_limit_price: None,
        venue: None,
        tag: "opt-test".into(),
    };
    let (byb_ords, byb_warns) = byb.submit_combo(&combo, 95_000.0).await.unwrap();
    assert_eq!(byb_ords.len(), 2);
    assert!(byb_warns.iter().any(|w| w.contains("Legged execution")));
    let b_reqs = byb_seen.lock().await;
    assert_eq!(b_reqs.len(), 2);
    assert!(b_reqs
        .iter()
        .all(|(_, b)| b.contains("\"category\":\"option\"")));

    let (okx_url, okx_seen) = spawn_option_mock("okx").await;
    let mut okx = OkxAdapter::new(
        ExecutionVenue::OkxDemo,
        BrokerCredentials {
            api_key: "k".into(),
            api_secret: "s".into(),
            passphrase: Some("p".into()),
        },
        okx_url,
        false,
    )
    .unwrap();
    let (okx_ords, okx_warns) = okx.submit_combo(&combo, 95_000.0).await.unwrap();
    assert_eq!(okx_ords.len(), 2);
    assert!(okx_warns.iter().any(|w| w.contains("Legged execution")));
    let o_reqs = okx_seen.lock().await;
    assert_eq!(o_reqs.len(), 2);
    assert!(o_reqs
        .iter()
        .all(|(_, b)| b.contains("\"tdMode\":\"cross\"")));
}

#[tokio::test]
async fn v321_bybit_cancel_all_options_and_combo_rollback_errors() {
    use quantlab_core::{ComboLeg, ComboOrderRequest, ComboStrategyKind};
    use quantlab_engine::brokers::{BybitAdapter, OkxAdapter};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn spawn_rollback_mock(
        venue: &'static str,
    ) -> (String, Arc<tokio::sync::Mutex<Vec<(String, String)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(tokio::sync::Mutex::new(Vec::<(String, String)>::new()));
        let seen_srv = seen.clone();
        let leg_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let seen_c = seen_srv.clone();
                let lc = leg_count.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let first_line = req.lines().next().unwrap_or("").to_string();
                    let body = req.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
                    seen_c.lock().await.push((first_line.clone(), body.clone()));
                    let resp_body = if venue == "bybit" {
                        if first_line.contains("/v5/order/cancel-all") {
                            r#"{"retCode":0,"retMsg":"OK","result":{"list":[]}}"#.to_string()
                        } else if first_line.contains("/v5/order/cancel") {
                            r#"{"retCode":110001,"retMsg":"cancel rejected","result":{}}"#
                                .to_string()
                        } else {
                            let c = lc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            if c == 2 {
                                r#"{"retCode":110007,"retMsg":"leg2 margin error","result":{}}"#
                                    .to_string()
                            } else {
                                format!(
                                    r#"{{"retCode":0,"retMsg":"OK","result":{{"orderId":"byb-leg-{c}"}}}}"#
                                )
                            }
                        }
                    } else if first_line.contains("/api/v5/trade/cancel-order") {
                        r#"{"code":"51400","msg":"cancel failed","data":[]}"#.to_string()
                    } else {
                        let c = lc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if c == 1 {
                            r#"{"code":"51008","msg":"insufficient balance","data":[]}"#.to_string()
                        } else {
                            format!(r#"{{"code":"0","msg":"","data":[{{"ordId":"okx-leg-{c}"}}]}}"#)
                        }
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), seen)
    }

    let (byb_url, byb_seen) = spawn_rollback_mock("bybit").await;
    let mut byb = BybitAdapter::new(
        ExecutionVenue::BybitTestnet,
        BrokerCredentials {
            api_key: "k".into(),
            api_secret: "s".into(),
            passphrase: None,
        },
        byb_url,
        false,
    );
    // Open an option order so cancel_all(None) must cancel both linear and option categories.
    let opt_req = OrderRequest::simple(
        "BTC-26DEC26-95000-C".into(),
        OrderSide::Buy,
        OrderType::Limit,
        1.0,
    );
    byb.submit_order(&opt_req, 1000.0).await.unwrap();
    let cancelled = byb.cancel_all(None).await.unwrap();
    assert_eq!(cancelled, 1);
    {
        let reqs = byb_seen.lock().await;
        let cancel_alls: Vec<&str> = reqs
            .iter()
            .filter(|(fl, _)| fl.contains("/v5/order/cancel-all"))
            .map(|(_, b)| b.as_str())
            .collect();
        assert_eq!(cancel_alls.len(), 2, "expected linear + option cancel-all");
        assert!(cancel_alls
            .iter()
            .any(|b| b.contains("\"category\":\"linear\"")));
        assert!(cancel_alls
            .iter()
            .any(|b| b.contains("\"category\":\"option\"")));
    }

    // Leg 1 succeeds, leg 2 fails, rollback cancel fails -> error surfaces rollback failure.
    let combo = ComboOrderRequest {
        combo_id: Some("rb-vert".into()),
        kind: ComboStrategyKind::Vertical,
        underlying: "BTC".into(),
        quantity: 1.0,
        legs: vec![
            ComboLeg {
                symbol: "BTC-26DEC26-95000-C".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
            ComboLeg {
                symbol: "BTC-26DEC26-100000-C".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
        ],
        net_limit_price: None,
        venue: None,
        tag: "rb-test".into(),
    };
    let byb_err = byb
        .submit_combo(&combo, 95_000.0)
        .await
        .expect_err("Bybit leg 2 failure must abort combo");
    assert!(
        byb_err.to_string().contains("rollback failures on 1"),
        "expected surfaced Bybit rollback failure, got: {byb_err}"
    );

    let (okx_url, _) = spawn_rollback_mock("okx").await;
    let mut okx = OkxAdapter::new(
        ExecutionVenue::OkxDemo,
        BrokerCredentials {
            api_key: "k".into(),
            api_secret: "s".into(),
            passphrase: Some("p".into()),
        },
        okx_url,
        false,
    )
    .unwrap();
    let okx_err = okx
        .submit_combo(&combo, 95_000.0)
        .await
        .expect_err("OKX leg 2 failure must abort combo");
    assert!(
        okx_err.to_string().contains("rollback failures on 1"),
        "expected surfaced OKX rollback failure, got: {okx_err}"
    );
}

#[tokio::test]
async fn v340_multi_venue_router_routes_reconciles_and_flattens_across_venues() {
    use quantlab_core::{ExecutionConfig, RiskConfig};
    use quantlab_engine::brokers::{LocalPaperAdapter, MultiVenueAdapter};

    let exec_spot = ExecutionConfig {
        initial_cash: 50_000.0,
        ..ExecutionConfig::default()
    };
    let exec_perp = ExecutionConfig {
        initial_cash: 50_000.0,
        ..ExecutionConfig::default()
    };
    let risk = RiskConfig::default();

    let spot = LocalPaperAdapter::new(exec_spot, risk.clone());
    let perp = LocalPaperAdapter::new(exec_perp, risk);
    let mut router = MultiVenueAdapter::new("spot", Box::new(spot));
    router.add_venue("perp", Box::new(perp));

    let acct = router.connect().await.unwrap();
    assert!((acct.cash - 100_000.0).abs() < 1e-6);
    assert_eq!(router.venue_aliases(), vec!["perp", "spot"]);

    // Submit qualified symbol `BTCUSDT@SPOT` and explicit `venue: Some("perp")` leg.
    let spot_req = OrderRequest::simple(
        "BTCUSDT@SPOT".to_string(),
        OrderSide::Buy,
        OrderType::Market,
        0.25,
    );
    let spot_ord = router.submit_order(&spot_req, 60_000.0).await.unwrap();
    assert!(spot_ord.id.starts_with("spot::"));
    assert_eq!(spot_ord.symbol, "BTCUSDT@SPOT");

    let mut perp_req = OrderRequest::simple(
        "BTCUSDT".to_string(),
        OrderSide::Sell,
        OrderType::Market,
        0.25,
    );
    perp_req.venue = Some("perp".into());
    let perp_ord = router.submit_order(&perp_req, 60_100.0).await.unwrap();
    assert!(perp_ord.id.starts_with("perp::"));
    assert_eq!(perp_ord.symbol, "BTCUSDT@PERP");

    // Reconcile keeps venue-scoped positions (+0.25 @SPOT and -0.25 @PERP) segregated without netting to 0.
    let rec = router.reconcile().await.unwrap();
    let spot_qty = rec
        .account
        .positions
        .get("BTCUSDT@SPOT")
        .map(|p| p.quantity)
        .unwrap_or(0.0);
    let perp_qty = rec
        .account
        .positions
        .get("BTCUSDT@PERP")
        .map(|p| p.quantity)
        .unwrap_or(0.0);
    assert!(
        (spot_qty - 0.25).abs() < 1e-9,
        "expected +0.25 BTCUSDT@SPOT, got {spot_qty}"
    );
    assert!(
        (perp_qty + 0.25).abs() < 1e-9,
        "expected -0.25 BTCUSDT@PERP, got {perp_qty}"
    );
    assert!(rec
        .recent_fills
        .iter()
        .any(|f| f.fill_id.starts_with("spot::") && f.symbol == "BTCUSDT@SPOT"));
    assert!(rec
        .recent_fills
        .iter()
        .any(|f| f.fill_id.starts_with("perp::") && f.symbol == "BTCUSDT@PERP"));

    // Venue-scoped flatten closes only the spot leg while keeping perp short intact.
    let spot_flat = router.flatten_all(Some("BTCUSDT@SPOT")).await.unwrap();
    assert_eq!(spot_flat.len(), 1);
    assert_eq!(spot_flat[0].symbol, "BTCUSDT@SPOT");
    let rec_mid = router.reconcile().await.unwrap();
    assert!(rec_mid
        .account
        .positions
        .get("BTCUSDT@SPOT")
        .is_none_or(|p| p.quantity.abs() < 1e-9));
    assert!(
        (rec_mid
            .account
            .positions
            .get("BTCUSDT@PERP")
            .map(|p| p.quantity)
            .unwrap_or(0.0)
            + 0.25)
            .abs()
            < 1e-9
    );

    // Kill-switch flatten_all flattens the remaining perp leg across venues.
    let flat = router.flatten_all(None).await.unwrap();
    assert_eq!(flat.len(), 1);
    assert!(flat[0].id.starts_with("perp::") && flat[0].side == OrderSide::Buy);
    assert_eq!(flat[0].symbol, "BTCUSDT@PERP");

    router.disconnect().await.unwrap();
}

#[tokio::test]
async fn v340_crash_recovery_dedup_and_meta_portfolio_checkpoint() {
    use quantlab_core::{AccountType, Resolution, StrategyLanguage, SymbolPropertiesRegistry};
    use quantlab_engine::adapters::MarketFeedSource;
    use quantlab_engine::exec_algos::ExecAlgoScheduler;
    use quantlab_engine::paper::{
        checkpoint_session_with_dedup, InMemorySessionJournal, LiveSessionJournal,
        LiveSessionStatus, PaperDeployRequest, PaperEngineManager, PersistedSessionConfig,
    };
    use quantlab_engine::portfolio::PortfolioAccountant;
    use quantlab_engine::portfolio_lab::{
        AllocationMode, MetaPortfolioComponent, MetaPortfolioSpec,
    };
    use quantlab_engine::risk::RiskGate;
    use quantlab_runtime::StrategyProjectStore;
    use std::collections::{BTreeMap, HashMap};
    use std::path::PathBuf;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let tmp_ws = std::env::temp_dir().join(format!("ql_v340_crash_dedup_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root, &tmp_ws).unwrap();
    let proj = store
        .create_project(
            "Crash Dedup Strategy",
            "v3.4.0 crash recovery dedup E2E",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    let script = r#"
        fn initialize(ctx) {}
        fn on_order_event(ctx, ord) {
            ctx.log("REC_ORDER_EVT id=" + ord.id + " status=" + ord.status);
        }
    "#;
    store.write_file(&proj.id, "main.rhai", script).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    let now_ms = chrono::Utc::now().timestamp_millis();
    let session_start_ms = now_ms - 60_000; // started 60s ago before crash
    let pre_session_ms = now_ms - 3_600_000; // 1h before session start
    let pre_crash_ms = session_start_ms + 5_000; // happened before crash (already seen)
    let downtime_ms = session_start_ms + 25_000; // happened during downtime (unseen)

    let (sport, _) = spawn_mock_http_server(move |_m, path, _, _| {
        if path.starts_with("/api/v3/account") {
            return (
                200,
                r#"{"balances":[{"asset":"USDT","free":"90000.0","locked":"0.0"},{"asset":"BTC","free":"2.0","locked":"0.0"}]}"#.into(),
            );
        }
        if path.starts_with("/api/v3/userDataStream") {
            return (200, r#"{"listenKey":"lk-crash-dedup"}"#.into());
        }
        if path.starts_with("/api/v3/openOrders") {
            return (200, "[]".into());
        }
        if path.starts_with("/api/v3/myTrades") {
            return (
                200,
                format!(
                    r#"[
                        {{"id":101,"orderId":9001,"symbol":"BTCUSDT","isBuyer":true,"qty":"0.5","price":"5000.0","commission":"0.0","isMaker":true,"time":{pre_session_ms}}},
                        {{"id":102,"orderId":9002,"symbol":"BTCUSDT","isBuyer":true,"qty":"1.0","price":"5000.0","commission":"0.0","isMaker":true,"time":{pre_crash_ms}}},
                        {{"id":103,"orderId":9003,"symbol":"BTCUSDT","isBuyer":true,"qty":"1.0","price":"5000.0","commission":"0.0","isMaker":true,"time":{downtime_ms}}}
                    ]"#
                ),
            );
        }
        (200, "{}".into())
    })
    .await;

    let journal = Arc::new(InMemorySessionJournal::new());
    let exec_cfg = ExecutionConfig::default();
    let risk_cfg = RiskConfig::default();
    let risk = RiskGate::new(risk_cfg.clone(), 100_000.0);
    let portfolio = PortfolioAccountant::with_config(
        100_000.0,
        AccountType::Margin,
        SymbolPropertiesRegistry::new("USD", None),
    );
    // Bind an ephemeral loopback listener that answers HTTP 404 immediately so Windows
    // never hits ~2s WSAECONNREFUSED SYN backoff against closed port 9.
    let dummy_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dummy_ws_port = dummy_ws_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = dummy_ws_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
        }
    });

    let deploy_req = PaperDeployRequest {
        project_id: proj.id.clone(),
        symbol: "BTCUSDT".into(),
        execution_venue: ExecutionVenue::BinanceSpotTestnet,
        feed_source: MarketFeedSource::SimulatedTick,
        resolution: Some(Resolution::Tick),
        tick_interval_ms: 40,
        start_price: 5_000.0,
        parameters: HashMap::new(),
        execution: exec_cfg.clone(),
        risk: Some(risk_cfg.clone()),
        credential_profile: Some("bn-crash-dedup".into()),
        broker_endpoint_override: Some(format!("http://127.0.0.1:{sport}")),
        ws_endpoint_override: Some(format!("ws://127.0.0.1:{dummy_ws_port}")),
        ..Default::default()
    };
    let cfg_json = serde_json::to_string(&PersistedSessionConfig {
        deploy: deploy_req,
        effective_execution: exec_cfg,
        effective_risk: risk_cfg,
        effective_parameters: HashMap::new(),
        venue: ExecutionVenue::BinanceSpotTestnet,
        project_name: proj.manifest.name.clone(),
        language: "rhai".into(),
    })
    .unwrap();

    let sess_id = "sess-v340-dedup".to_string();
    let seen_ids: std::collections::HashSet<String> =
        std::collections::HashSet::from(["bn-t-102".to_string()]);
    let seen_fb = std::collections::HashSet::new();
    checkpoint_session_with_dedup(
        journal.as_ref(),
        &sess_id,
        &cfg_json,
        "2026-12-29T00:00:00Z",
        LiveSessionStatus::Running,
        &portfolio,
        &risk,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &ExecAlgoScheduler::new(),
        session_start_ms * 1_000_000,
        &seen_ids,
        &seen_fb,
        now_ms * 1_000_000,
    );

    let svault = make_vault("bn-crash-dedup", None);
    let mgr = PaperEngineManager::new()
        .with_secret_vault(svault)
        .with_loopback_overrides(true)
        .with_reconcile_interval(Duration::from_millis(60))
        .with_session_journal(journal.clone());

    let crashed = mgr.recover_on_startup();
    assert_eq!(crashed.len(), 1);
    assert_eq!(crashed[0].session_id, sess_id);
    assert_eq!(crashed[0].status, LiveSessionStatus::Crashed);

    let snap = mgr
        .resume_session(
            &sess_id,
            proj.clone(),
            proj_dir.clone(),
            repo_root.join("runtime"),
            HashMap::new(),
        )
        .await
        .unwrap();

    let mut matched = false;
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if let Ok(cur) = mgr.get(&snap.id) {
            if !cur.recent_fills.is_empty()
                && cur.logs.iter().any(|l| l.message.contains("REC_ORDER_EVT"))
            {
                assert_eq!(
                    cur.recent_fills.len(),
                    1,
                    "expected ONLY downtime fill bn-t-103, got: {:?}",
                    cur.recent_fills
                );
                assert_eq!(cur.recent_fills[0].fill_id, "bn-t-103");
                let cb_count = cur
                    .logs
                    .iter()
                    .filter(|l| l.message.contains("REC_ORDER_EVT"))
                    .count();
                assert_eq!(
                    cb_count, 1,
                    "expected exactly 1 on_order_event callback (for downtime fill bn-t-103)"
                );
                assert!(
                    (cur.portfolio.cash - 90_000.0).abs() < 1e-6,
                    "cash must match authoritative rec.account without double-application, got {}",
                    cur.portfolio.cash
                );
                matched = true;
                break;
            }
        }
    }
    let _ = mgr.stop(&snap.id).await;
    assert!(
        matched,
        "resumed session did not reconcile downtime fill bn-t-103 while skipping bn-t-101/bn-t-102"
    );

    // Also verify deploy_meta_portfolio persists a live_sessions WAL checkpoint.
    let meta_spec = MetaPortfolioSpec {
        id: "meta-v340-cp".into(),
        name: "Meta Checkpoint Test".into(),
        mode: AllocationMode::EqualWeight,
        initial_capital: 50_000.0,
        rebalance_every_steps: 0,
        rebalance_cost_bps: 0.0,
        components: vec![MetaPortfolioComponent {
            project_id: proj.id.clone(),
            project_name: proj.manifest.name.clone(),
            symbol: "BTCUSDT".into(),
            weight: 1.0,
            parameters: HashMap::new(),
        }],
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        execution_venue: ExecutionVenue::LocalPaper,
        feed_source: MarketFeedSource::SimulatedTick,
        credential_profile: None,
        arm_live_trading: false,
        broker_endpoint_override: None,
        ws_endpoint_override: None,
        ibkr: Default::default(),
        created_at: "2026-12-29T00:00:00Z".into(),
        ..Default::default()
    };
    let meta_snap = mgr
        .deploy_meta_portfolio(
            meta_spec,
            vec![(proj, proj_dir)],
            repo_root.join("runtime"),
            HashMap::new(),
            RiskConfig::default(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = mgr.stop(&meta_snap.id).await;
    let persisted = journal.get_session(&meta_snap.id).unwrap();
    assert!(
        persisted.is_some(),
        "expected deploy_meta_portfolio to persist a live_sessions WAL checkpoint"
    );

    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[tokio::test]
async fn v340_recorder_polls_real_option_chain_and_never_fabricates_on_error() {
    use quantlab_core::{DataProvenance, DatasetSchemaKind};
    use quantlab_data::DataCatalog;
    use quantlab_engine::adapters::MarketFeedSource;
    use quantlab_engine::recorder::{LiveFeedRecorderManager, RecorderStartRequest};

    let tmp_dir = std::env::temp_dir().join(format!("ql_v340_opt_rec_{}", uuid::Uuid::new_v4()));
    let catalog = Arc::new(DataCatalog::open(&tmp_dir).unwrap());
    let (ok_port, _) = spawn_mock_http_server(|_m, _path, _, _| {
        (
            200,
            r#"{"retCode":0,"result":{"list":[
                {"symbol":"BTC-26DEC26-95000-C","underlyingPrice":"94000.0","bid1Price":"1200.0","ask1Price":"1250.0","bid1Size":"5","ask1Size":"5","volume24h":"12","openInterest":"88","markIv":"0.55","delta":"0.48","gamma":"0.0001","vega":"55.0","theta":"-18.0"}
            ]}}"#.into(),
        )
    })
    .await;
    let (err_port, _) = spawn_mock_http_server(|_m, _path, _, _| {
        (500, r#"{"retCode":500,"retMsg":"down"}"#.into())
    })
    .await;

    let mgr = LiveFeedRecorderManager::new().with_loopback_overrides(true);
    let ok_snap = mgr
        .start(
            RecorderStartRequest {
                symbol: "BTC".into(),
                feed_source: MarketFeedSource::BybitWs,
                dataset_prefix: Some("v340-bybit-opt-ok".into()),
                asset_class: None,
                rotate_daily: false,
                capture_l2: false,
                capture_option_chain: true,
                option_chain_interval_secs: 1,
                flush_every_events: 1,
                sim_interval_ms: 25,
                sim_start_price: 94_000.0,
                ibkr: None,
                credential_profile: None,
                ws_endpoint_override: None,
                option_chain_provider: Some("bybit_options".into()),
                option_chain_endpoint_override: Some(format!("http://127.0.0.1:{ok_port}")),
            },
            catalog.clone(),
            Default::default(),
        )
        .await
        .unwrap();

    let mut recorded_ok = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(cur) = mgr.get(&ok_snap.id) {
            if cur.option_chains_recorded >= 1 {
                assert_eq!(cur.provenance, DataProvenance::LiveRecorded);
                assert_eq!(cur.schema_kind, DatasetSchemaKind::OptionChain);
                recorded_ok = true;
                break;
            }
        }
    }
    let final_ok = mgr.stop(&ok_snap.id).await.unwrap();
    assert!(
        recorded_ok && final_ok.option_chains_recorded >= 1,
        "expected real mocked option chain to be recorded, got: {final_ok:?}"
    );
    let ds = catalog.get("v340-bybit-opt-ok").unwrap();
    assert_eq!(ds.provenance, DataProvenance::LiveRecorded);
    assert_eq!(ds.schema_kind, DatasetSchemaKind::OptionChain);

    // Real feed HTTP 500 error MUST NOT fabricate synthetic option chain snapshots.
    let err_snap = mgr
        .start(
            RecorderStartRequest {
                symbol: "BTC".into(),
                feed_source: MarketFeedSource::BybitWs,
                dataset_prefix: Some("v340-bybit-opt-err".into()),
                asset_class: None,
                rotate_daily: false,
                capture_l2: false,
                capture_option_chain: true,
                option_chain_interval_secs: 1,
                flush_every_events: 1,
                sim_interval_ms: 25,
                sim_start_price: 94_000.0,
                ibkr: None,
                credential_profile: None,
                ws_endpoint_override: None,
                option_chain_provider: Some("bybit_options".into()),
                option_chain_endpoint_override: Some(format!("http://127.0.0.1:{err_port}")),
            },
            catalog.clone(),
            Default::default(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    let final_err = mgr.stop(&err_snap.id).await.unwrap();
    assert_eq!(
        final_err.option_chains_recorded, 0,
        "must never fabricate synthetic option chain snapshots on real feed failure"
    );
    assert!(
        final_err.error.is_some(),
        "expected poll error to be surfaced on recorder snapshot"
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn v350_amend_order_queue_priority_http429_and_all_broker_amend_wires() {
    use quantlab_core::{OrderBookLevel, OrderBookSnapshot};
    use quantlab_engine::http::{http_request_with_retry, VenueRateLimiter};
    use quantlab_engine::matching::MatchingEngine;
    use quantlab_engine::portfolio::PortfolioAccountant;
    use quantlab_engine::risk::RiskGate;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // 1. MatchingEngine FIFO queue-priority preservation on amend_order
    let cfg = ExecutionConfig {
        queue_position_model: true,
        simulated_latency_us: 0,
        ..Default::default()
    };
    let mut me = MatchingEngine::new(cfg.clone());
    let mut pf = PortfolioAccountant::new(200_000.0);
    let risk = RiskGate::new(RiskConfig::default(), 200_000.0);
    let ob = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_000,
        bids: vec![OrderBookLevel {
            price: 99.0,
            size: 5.0,
        }],
        asks: vec![OrderBookLevel {
            price: 101.0,
            size: 5.0,
        }],
    };
    me.match_resting_orders(&quantlab_core::MarketEvent::OrderBook(ob), &risk, &mut pf);
    let mut buy_req = OrderRequest::simple(
        "BTCUSDT".to_string(),
        OrderSide::Buy,
        OrderType::Limit,
        10.0,
    );
    buy_req.limit_price = Some(99.0);
    buy_req.post_only = true;
    let (ord, fill) = me.submit_order(
        buy_req,
        2_000,
        100.0,
        Some((99.0, 101.0)),
        false,
        &risk,
        &mut pf,
    );
    assert!(fill.is_none());
    let ob2 = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 2_500,
        bids: vec![OrderBookLevel {
            price: 99.0,
            size: 5.0,
        }],
        asks: vec![OrderBookLevel {
            price: 101.0,
            size: 5.0,
        }],
    };
    me.match_resting_orders(&quantlab_core::MarketEvent::OrderBook(ob2), &risk, &mut pf);
    let orig_q = me.open_orders[0].queue_ahead_qty;
    assert!(
        (orig_q - 5.0).abs() < 1e-9,
        "expected initialized queue_ahead_qty == 5.0, got {orig_q}"
    );

    // Price unchanged + size reduced -> FIFO queue priority MUST be preserved
    let reduced = me
        .amend_order(&ord.id, Some(99.0), Some(6.0), 3_000)
        .unwrap();
    assert!((reduced.quantity - 6.0).abs() < 1e-9);
    assert!(
        (reduced.queue_ahead_qty - orig_q).abs() < 1e-9,
        "queue priority must stay {orig_q}, got {}",
        reduced.queue_ahead_qty
    );

    // Size increase -> FIFO queue priority resets to back of level (-1.0)
    let increased = me
        .amend_order(&ord.id, Some(99.0), Some(8.0), 4_000)
        .unwrap();
    assert!(increased.queue_ahead_qty < 0.0);

    // Post-Only crossing amend cancels cleanly instead of filling as taker
    let cancelled = me
        .amend_order(&ord.id, Some(101.0), Some(4.0), 5_000)
        .unwrap();
    assert_eq!(cancelled.status, OrderStatus::Cancelled);

    // 2. HTTP 429 Retry-After backoff helper + rate limiter metrics
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = hits.clone();
    let (p429, _) = spawn_mock_http_server(move |_m, _path, _h, _b| {
        let n = hits_bg.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            (429, r#"{"msg":"too many requests"}"#.into())
        } else {
            (200, r#"{"ok":true}"#.into())
        }
    })
    .await;
    let resp = http_request_with_retry(
        "test_venue_429",
        "GET",
        &format!("http://127.0.0.1:{p429}/ping"),
        &[],
        None,
        Some(Duration::from_secs(5)),
        2,
    )
    .await
    .unwrap();
    assert_eq!(resp.status, 200);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    let metrics = VenueRateLimiter::global().snapshot_metrics();
    assert!(
        metrics
            .iter()
            .any(|(k, _, _, t)| k == "test_venue_429" && *t >= 1),
        "expected throttled_429_count >= 1 in VenueRateLimiter metrics: {metrics:?}"
    );

    // 3. Broker native amend_order wire checks + Deribit full lifecycle & live-arming gate
    assert!(
        validate_venue_arming(ExecutionVenue::DeribitLive, false, None, false).is_err(),
        "DeribitLive must fail closed without arm_live_trading"
    );

    let (ws_dummy_port, _) = spawn_mock_http_server(|_m, _p, _h, _b| (404, "{}".into())).await;
    let ws_dummy = format!("ws://127.0.0.1:{ws_dummy_port}");

    // Binance Spot cancelReplace STOP_ON_FAILURE
    let (bs_port, bs_rec) = spawn_mock_http_server(|m, path, _, _| {
        if path.starts_with("/api/v3/account") {
            return (200, r#"{"balances":[{"asset":"USDT","free":"10000"}]}"#.into());
        }
        if path.starts_with("/api/v3/userDataStream") {
            return (200, r#"{"listenKey":"lk-bs"}"#.into());
        }
        if m == "POST" && path.starts_with("/api/v3/order/cancelReplace") {
            return (200, r#"{"newOrderResponse":{"orderId":778,"symbol":"BTCUSDT","side":"BUY","status":"NEW","origQty":"0.2","executedQty":"0","price":"99.0"}}"#.into());
        }
        if m == "POST" && path.starts_with("/api/v3/order") {
            return (200, r#"{"orderId":777,"symbol":"BTCUSDT","side":"BUY","status":"NEW","origQty":"0.5","executedQty":"0","price":"99.0"}"#.into());
        }
        (200, "{}".into())
    })
    .await;
    let mut bsa = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BinanceSpotTestnet,
        Some("bs-a"),
        false,
        Some(&format!("http://127.0.0.1:{bs_port}")),
        Some(&ws_dummy),
        true,
        &make_vault("bs-a", None),
    )
    .unwrap();
    bsa.connect().await.unwrap();
    let mut lim =
        OrderRequest::simple("BTCUSDT".to_string(), OrderSide::Buy, OrderType::Limit, 0.5);
    lim.limit_price = Some(99.0);
    let o_bs = bsa.submit_order(&lim, 100.0).await.unwrap();
    let o_bs_am = bsa
        .amend_order(&o_bs.id, Some(99.0), Some(0.2))
        .await
        .unwrap();
    assert!((o_bs_am.quantity - 0.2).abs() < 1e-9);
    assert!(bs_rec.lock().await.iter().any(|(m, p, _, _)| m == "POST"
        && p.starts_with("/api/v3/order/cancelReplace")
        && p.contains("STOP_ON_FAILURE")));
    bsa.disconnect().await.unwrap();

    // Binance USD-M Futures PUT /fapi/v1/order
    let (bf_port, bf_rec) = spawn_mock_http_server(|m, path, _, _| {
        if path.starts_with("/fapi/v2/account") {
            return (200, r#"{"availableBalance":"10000","totalMarginBalance":"10000","positions":[]}"#.into());
        }
        if path.starts_with("/fapi/v1/listenKey") {
            return (200, r#"{"listenKey":"lk-bf"}"#.into());
        }
        if m == "PUT" && path.starts_with("/fapi/v1/order") {
            return (200, r#"{"orderId":888,"symbol":"BTCUSDT","side":"BUY","status":"NEW","origQty":"0.2","executedQty":"0","price":"98.5"}"#.into());
        }
        if m == "POST" && path.starts_with("/fapi/v1/order") {
            return (200, r#"{"orderId":888,"symbol":"BTCUSDT","side":"BUY","status":"NEW","origQty":"0.5","executedQty":"0","price":"99.0"}"#.into());
        }
        (200, "{}".into())
    })
    .await;
    let mut bfa = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BinanceFuturesTestnet,
        Some("bf-a"),
        false,
        Some(&format!("http://127.0.0.1:{bf_port}")),
        Some(&ws_dummy),
        true,
        &make_vault("bf-a", None),
    )
    .unwrap();
    bfa.connect().await.unwrap();
    let o_bf = bfa.submit_order(&lim, 100.0).await.unwrap();
    let o_bf_am = bfa
        .amend_order(&o_bf.id, Some(98.5), Some(0.2))
        .await
        .unwrap();
    assert_eq!(o_bf_am.limit_price, Some(98.5));
    assert!(bf_rec
        .lock()
        .await
        .iter()
        .any(|(m, p, _, _)| m == "PUT" && p.starts_with("/fapi/v1/order")));
    bfa.disconnect().await.unwrap();

    // Bybit V5 POST /v5/order/amend
    let (by_port, by_rec) = spawn_mock_http_server(|_m, path, _, _| {
        if path.starts_with("/v5/account/wallet-balance") {
            return (200, r#"{"retCode":0,"result":{"list":[{"totalEquity":"10000","totalAvailableBalance":"10000"}]}}"#.into());
        }
        if path.starts_with("/v5/position/list") {
            return (200, r#"{"retCode":0,"result":{"list":[]}}"#.into());
        }
        if path.starts_with("/v5/order/create") {
            return (200, r#"{"retCode":0,"result":{"orderId":"by-1"}}"#.into());
        }
        if path.starts_with("/v5/order/amend") {
            return (200, r#"{"retCode":0,"result":{"orderId":"by-1"}}"#.into());
        }
        (200, r#"{"retCode":0,"result":{}}"#.into())
    })
    .await;
    let mut bya = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BybitTestnet,
        Some("by-a"),
        false,
        Some(&format!("http://127.0.0.1:{by_port}")),
        Some(&ws_dummy),
        true,
        &make_vault("by-a", None),
    )
    .unwrap();
    bya.connect().await.unwrap();
    let o_by = bya.submit_order(&lim, 100.0).await.unwrap();
    let _ = bya
        .amend_order(&o_by.id, Some(99.5), Some(0.3))
        .await
        .unwrap();
    assert!(by_rec
        .lock()
        .await
        .iter()
        .any(|(m, p, _, _)| m == "POST" && p.starts_with("/v5/order/amend")));
    bya.disconnect().await.unwrap();

    // OKX V5 POST /api/v5/trade/amend-order
    let (ox_port, ox_rec) = spawn_mock_http_server(|_m, path, _, _| {
        if path.starts_with("/api/v5/account/balance") {
            return (200, r#"{"code":"0","data":[{"totalEq":"10000","details":[{"ccy":"USDT","availBal":"10000"}]}]}"#.into());
        }
        if path.starts_with("/api/v5/account/positions") {
            return (200, r#"{"code":"0","data":[]}"#.into());
        }
        if path.starts_with("/api/v5/trade/order") {
            return (200, r#"{"code":"0","data":[{"ordId":"ox-1","sCode":"0"}]}"#.into());
        }
        if path.starts_with("/api/v5/trade/amend-order") {
            return (200, r#"{"code":"0","data":[{"ordId":"ox-1","sCode":"0"}]}"#.into());
        }
        (200, r#"{"code":"0","data":[]}"#.into())
    })
    .await;
    let mut oxa = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::OkxDemo,
        Some("ox-a"),
        false,
        Some(&format!("http://127.0.0.1:{ox_port}")),
        Some(&ws_dummy),
        true,
        &make_vault("ox-a", Some("pass123")),
    )
    .unwrap();
    oxa.connect().await.unwrap();
    let o_ox = oxa.submit_order(&lim, 100.0).await.unwrap();
    let _ = oxa
        .amend_order(&o_ox.id, Some(99.2), Some(0.4))
        .await
        .unwrap();
    assert!(ox_rec
        .lock()
        .await
        .iter()
        .any(|(m, p, _, _)| m == "POST" && p.starts_with("/api/v5/trade/amend-order")));
    oxa.disconnect().await.unwrap();

    // Alpaca PATCH /v2/orders/{id}
    let (ap_port, ap_rec) = spawn_mock_http_server(|m, path, _, _| {
        if path.starts_with("/v2/account") {
            return (200, r#"{"account_number":"PA1","cash":"25000","equity":"25000","buying_power":"25000"}"#.into());
        }
        if path.starts_with("/v2/positions") {
            return (200, "[]".into());
        }
        if m == "POST" && path == "/v2/orders" {
            return (200, r#"{"id":"ap-1","symbol":"SPY","side":"buy","qty":"10","filled_qty":"0","status":"new","type":"limit","limit_price":"500.0"}"#.into());
        }
        if m == "PATCH" && path.starts_with("/v2/orders/") {
            return (200, r#"{"id":"ap-2","symbol":"SPY","side":"buy","qty":"5","filled_qty":"0","status":"new","type":"limit","limit_price":"499.0"}"#.into());
        }
        (200, "[]".into())
    })
    .await;
    let mut apa = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::AlpacaPaper,
        Some("ap-a"),
        false,
        Some(&format!("http://127.0.0.1:{ap_port}")),
        Some(&ws_dummy),
        true,
        &make_vault("ap-a", None),
    )
    .unwrap();
    apa.connect().await.unwrap();
    let mut spy_lim =
        OrderRequest::simple("SPY".to_string(), OrderSide::Buy, OrderType::Limit, 10.0);
    spy_lim.limit_price = Some(500.0);
    let o_ap = apa.submit_order(&spy_lim, 501.0).await.unwrap();
    let o_ap_am = apa
        .amend_order(&o_ap.id, Some(499.0), Some(5.0))
        .await
        .unwrap();
    assert!((o_ap_am.quantity - 5.0).abs() < 1e-9);
    assert!(ap_rec
        .lock()
        .await
        .iter()
        .any(|(m, p, _, _)| m == "PATCH" && p.starts_with("/v2/orders/")));
    apa.disconnect().await.unwrap();

    // Deribit Testnet full REST lifecycle: auth -> buy -> edit -> cancel -> reconcile
    let (dr_port, dr_rec) = spawn_mock_http_server(|_m, path, _, _| {
        if path.starts_with("/api/v2/public/auth") {
            return (200, r#"{"result":{"access_token":"tok-drb","expires_in":900}}"#.into());
        }
        if path.starts_with("/api/v2/private/get_account_summary") {
            return (200, r#"{"result":{"equity":2.5,"available_funds":2.0,"balance":2.5}}"#.into());
        }
        if path.starts_with("/api/v2/private/get_positions") {
            return (200, r#"{"result":[{"instrument_name":"BTC-PERPETUAL","size":100.0,"average_price":90000.0,"mark_price":91000.0,"floating_profit_loss":0.01}]}"#.into());
        }
        if path.starts_with("/api/v2/private/buy") {
            return (200, r#"{"result":{"order":{"order_id":"drb-1","instrument_name":"BTC-PERPETUAL","direction":"buy","order_type":"limit","amount":100.0,"filled_amount":0.0,"price":89000.0,"order_state":"open"}}}"#.into());
        }
        if path.starts_with("/api/v2/private/edit") {
            return (200, r#"{"result":{"order":{"order_id":"drb-1","instrument_name":"BTC-PERPETUAL","direction":"buy","order_type":"limit","amount":50.0,"filled_amount":0.0,"price":88500.0,"order_state":"open"}}}"#.into());
        }
        if path.starts_with("/api/v2/private/cancel") {
            return (200, r#"{"result":{"order_id":"drb-1","order_state":"cancelled"}}"#.into());
        }
        if path.starts_with("/api/v2/private/get_open_orders_by_currency") {
            return (200, r#"{"result":[]}"#.into());
        }
        if path.starts_with("/api/v2/private/get_user_trades_by_currency") {
            if path.contains("currency=BTC") {
                return (200, r#"{"result":{"trades":[{"trade_id":"t1","order_id":"drb-1","instrument_name":"BTC-PERPETUAL","direction":"buy","amount":10.0,"price":89000.0,"fee":0.0001,"timestamp":1700000000000}]}}"#.into());
            }
            return (200, r#"{"result":{"trades":[]}}"#.into());
        }
        (200, r#"{"result":{}}"#.into())
    })
    .await;
    let mut dra = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::DeribitTestnet,
        Some("drb-a"),
        false,
        Some(&format!("http://127.0.0.1:{dr_port}")),
        Some(&ws_dummy),
        true,
        &make_vault("drb-a", None),
    )
    .unwrap();
    let dr_acct = dra.connect().await.unwrap();
    assert!((dr_acct.equity - 2.5).abs() < 1e-6);
    let mut dr_req = OrderRequest::simple(
        "BTC-PERPETUAL".to_string(),
        OrderSide::Buy,
        OrderType::Limit,
        100.0,
    );
    dr_req.limit_price = Some(89_000.0);
    let o_dr = dra.submit_order(&dr_req, 90_000.0).await.unwrap();
    let o_dr_ed = dra
        .amend_order(&o_dr.id, Some(88_500.0), Some(50.0))
        .await
        .unwrap();
    assert!((o_dr_ed.quantity - 50.0).abs() < 1e-9);
    dra.cancel_order(&o_dr.id).await.unwrap();
    let dr_sync = dra.reconcile().await.unwrap();
    assert_eq!(dr_sync.recent_fills.len(), 1);
    assert!(dr_rec
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.starts_with("/api/v2/private/edit")));
    dra.disconnect().await.unwrap();
}

#[tokio::test]
async fn v350_smart_order_router_fee_adjusted_l2_sweep_and_meta_portfolio_wal_recovery() {
    use quantlab_core::{OrderBookLevel, OrderBookSnapshot, StrategyLanguage, Tick};
    use quantlab_engine::adapters::MarketFeedSource;
    use quantlab_engine::brokers::multi_venue::MultiVenueAdapter;
    use quantlab_engine::paper::{
        InMemorySessionJournal, LiveSessionJournal, LiveSessionStatus, PaperEngineManager,
        PersistedLiveConfig,
    };
    use quantlab_engine::portfolio_lab::{
        AllocationMode, MetaPortfolioComponent, MetaPortfolioSpec,
    };
    use quantlab_runtime::StrategyProjectStore;
    use std::collections::HashMap;
    use std::path::PathBuf;

    // 1. SmartOrderRouter sweeps cheaper fee-adjusted ask first across two LocalPaperAdapters
    let cfg_a = ExecutionConfig {
        initial_cash: 200_000.0,
        taker_fee_bps: Some(10.0), // 100.00 * 1.0010 = 100.10
        ..Default::default()
    };
    let cfg_b = ExecutionConfig {
        initial_cash: 200_000.0,
        taker_fee_bps: Some(0.0), // 100.05 * 1.0000 = 100.05 (cheaper after fees!)
        ..Default::default()
    };

    let mut mv = MultiVenueAdapter::new(
        "exa",
        Box::new(LocalPaperAdapter::new(cfg_a, RiskConfig::default())),
    );
    mv.add_venue(
        "exb",
        Box::new(LocalPaperAdapter::new(cfg_b, RiskConfig::default())),
    );
    mv.connect().await.unwrap();

    let t_a = Tick {
        symbol: "BTCUSDT@EXA".into(),
        ts_ns: 1_000,
        price: 100.0,
        size: 1.0,
        bid: 99.9,
        ask: 100.0,
        bid_size: 2.0,
        ask_size: 2.0,
    };
    let ob_a = OrderBookSnapshot {
        symbol: "BTCUSDT@EXA".into(),
        ts_ns: 1_000,
        bids: vec![OrderBookLevel {
            price: 99.9,
            size: 2.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.0,
            size: 2.0,
        }],
    };
    let t_b = Tick {
        symbol: "BTCUSDT@EXB".into(),
        ts_ns: 1_000,
        price: 100.05,
        size: 1.0,
        bid: 99.95,
        ask: 100.05,
        bid_size: 3.0,
        ask_size: 3.0,
    };
    let ob_b = OrderBookSnapshot {
        symbol: "BTCUSDT@EXB".into(),
        ts_ns: 1_000,
        bids: vec![OrderBookLevel {
            price: 99.95,
            size: 3.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.05,
            size: 3.0,
        }],
    };
    mv.on_market_packet(&t_a, Some(&ob_a));
    mv.on_market_packet(&t_b, Some(&ob_b));

    let mut sor_req = OrderRequest::simple(
        "BTCUSDT".to_string(),
        OrderSide::Buy,
        OrderType::Market,
        4.0,
    );
    sor_req.venue = Some("SMART".into());
    let slices = mv.submit_smart_order(&sor_req, 100.0).await.unwrap();
    assert_eq!(
        slices.len(),
        2,
        "expected SOR split across EXB (3) and EXA (1)"
    );
    let exb_slice = slices.iter().find(|o| o.symbol == "BTCUSDT@EXB").unwrap();
    let exa_slice = slices.iter().find(|o| o.symbol == "BTCUSDT@EXA").unwrap();
    assert!((exb_slice.quantity - 3.0).abs() < 1e-9);
    assert!((exa_slice.quantity - 1.0).abs() < 1e-9);

    // 2. Unified Meta-Portfolio WAL crash/resume & legacy MetaPortfolioSpec compatibility
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let tmp_ws = std::env::temp_dir().join(format!("ql_v350_meta_wal_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root, &tmp_ws).unwrap();
    let proj = store
        .create_project("Meta Sleeve", "v3.5 WAL test", StrategyLanguage::Rhai, None)
        .unwrap();
    store
        .write_file(
            &proj.id,
            "main.rhai",
            "fn initialize(ctx) {} fn on_tick(ctx, t) {}",
        )
        .unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    let spec = MetaPortfolioSpec {
        id: "meta-v350".into(),
        name: "V350 Unified Meta".into(),
        mode: AllocationMode::EqualWeight,
        initial_capital: 100_000.0,
        rebalance_every_steps: 0,
        rebalance_cost_bps: 0.0,
        components: vec![MetaPortfolioComponent {
            project_id: proj.id.clone(),
            project_name: proj.manifest.name.clone(),
            symbol: "BTCUSDT".into(),
            weight: 1.0,
            parameters: HashMap::new(),
        }],
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        execution_venue: ExecutionVenue::LocalPaper,
        feed_source: MarketFeedSource::SimulatedTick,
        credential_profile: None,
        arm_live_trading: false,
        broker_endpoint_override: None,
        ws_endpoint_override: None,
        ibkr: Default::default(),
        created_at: "2026-12-30T00:00:00Z".into(),
        ..Default::default()
    };
    // Verify legacy untagged MetaPortfolioSpec JSON deserializes cleanly
    let legacy_json = serde_json::to_string(&spec).unwrap();
    assert!(matches!(
        PersistedLiveConfig::from_json_compat(&legacy_json).unwrap(),
        PersistedLiveConfig::MetaPortfolio(_)
    ));

    let journal = Arc::new(InMemorySessionJournal::new());
    let mgr = PaperEngineManager::new().with_session_journal(journal.clone());
    let snap = mgr
        .deploy_meta_portfolio(
            spec,
            vec![(proj.clone(), proj_dir.clone())],
            repo_root.join("runtime"),
            HashMap::new(),
            RiskConfig::default(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let _ = mgr.stop(&snap.id).await;
    journal
        .mark_session_status(&snap.id, LiveSessionStatus::Running)
        .unwrap();

    // Simulate process restart on fresh manager reading the same WAL journal
    let mgr2 = PaperEngineManager::new().with_session_journal(journal.clone());
    let crashed = mgr2.recover_on_startup();
    assert_eq!(crashed.len(), 1);
    assert_eq!(crashed[0].status, LiveSessionStatus::Crashed);

    let resumed = mgr2
        .resume_meta_portfolio_session(
            &snap.id,
            vec![(proj, proj_dir)],
            repo_root.join("runtime"),
            HashMap::new(),
        )
        .await
        .unwrap();
    assert!(resumed.recovered_from_crash);
    assert!(resumed.running);
    let _ = mgr2.stop(&resumed.id).await;
    let flattened = mgr2.flatten_orphan_session(&resumed.id).await.unwrap();
    assert!(!flattened.running);
    assert_eq!(flattened.persisted_status, Some(LiveSessionStatus::Stopped));
    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[tokio::test]
async fn v360_ws_order_entry_multiplex_dms_rest_fallback_and_deribit_combo_e2e() {
    use futures_util::{SinkExt, StreamExt};
    use quantlab_core::{ComboLeg, ComboOrderRequest, ComboStrategyKind};
    use serde_json::{json, Value};
    use tokio_tungstenite::tungstenite::Message;

    // 1. Deribit JSON-RPC WS Order Entry + DMS + Combo (2-leg success & leg-failure rollback) + REST fallback on WS drop
    let dr_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dr_ws_port = dr_listener.local_addr().unwrap().port();
    let dr_ws_frames = Arc::new(tokio::sync::Mutex::new(Vec::<Value>::new()));
    let dr_ws_frames_srv = dr_ws_frames.clone();
    let (dr_drop_tx, mut dr_drop_rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        if let Ok((tcp, _)) = dr_listener.accept().await {
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let (mut w, mut r) = ws.split();
            let mut order_seq = 0usize;
            loop {
                tokio::select! {
                    _ = &mut dr_drop_rx => {
                        let _ = w.send(Message::Close(None)).await;
                        break;
                    }
                    msg_opt = r.next() => {
                        let Some(Ok(Message::Text(txt))) = msg_opt else { break; };
                        let val: Value = serde_json::from_str(&txt).unwrap();
                        dr_ws_frames_srv.lock().await.push(val.clone());
                        let id = val.get("id").cloned().unwrap_or(json!(1));
                        let method = val.get("method").and_then(|x| x.as_str()).unwrap_or("");
                        match method {
                            "private/subscribe" => {
                                let _ = w.send(Message::Text(json!({"jsonrpc":"2.0","id":id,"result":["user.orders.any.BTC.raw"]}).to_string().into())).await;
                            }
                            "public/set_heartbeat" | "private/enable_cancel_on_disconnect" => {
                                let _ = w.send(Message::Text(json!({"jsonrpc":"2.0","id":id,"result":"ok"}).to_string().into())).await;
                            }
                            "private/buy" | "private/sell" => {
                                order_seq += 1;
                                let inst = val.pointer("/params/instrument_name").and_then(|x| x.as_str()).unwrap_or("BTC-PERPETUAL");
                                if inst.contains("FAIL") {
                                    let _ = w.send(Message::Text(json!({"jsonrpc":"2.0","id":id,"error":{"code":10009,"message":"not_enough_funds"}}).to_string().into())).await;
                                } else {
                                    let amt = val.pointer("/params/amount").and_then(|x| x.as_f64()).unwrap_or(1.0);
                                    let px = val.pointer("/params/price").and_then(|x| x.as_f64()).unwrap_or(90_000.0);
                                    let dir = if method == "private/buy" { "buy" } else { "sell" };
                                    let oid = format!("drb-ws-{order_seq}");
                                    let _ = w.send(Message::Text(json!({
                                        "jsonrpc":"2.0",
                                        "id": id,
                                        "result": {
                                            "order": {
                                                "order_id": oid,
                                                "instrument_name": inst,
                                                "direction": dir,
                                                "order_type": "limit",
                                                "amount": amt,
                                                "filled_amount": 0.0,
                                                "price": px,
                                                "order_state": "open"
                                            }
                                        }
                                    }).to_string().into())).await;
                                }
                            }
                            "private/edit" => {
                                let oid = val.pointer("/params/order_id").and_then(|x| x.as_str()).unwrap_or("drb-ws-1");
                                let amt = val.pointer("/params/amount").and_then(|x| x.as_f64()).unwrap_or(50.0);
                                let px = val.pointer("/params/price").and_then(|x| x.as_f64()).unwrap_or(88_000.0);
                                let _ = w.send(Message::Text(json!({
                                    "jsonrpc":"2.0",
                                    "id": id,
                                    "result": {
                                        "order": {
                                            "order_id": oid,
                                            "instrument_name": "BTC-PERPETUAL",
                                            "direction": "buy",
                                            "order_type": "limit",
                                            "amount": amt,
                                            "filled_amount": 0.0,
                                            "price": px,
                                            "order_state": "open"
                                        }
                                    }
                                }).to_string().into())).await;
                            }
                            "private/cancel" => {
                                let oid = val.pointer("/params/order_id").and_then(|x| x.as_str()).unwrap_or("drb-ws-1");
                                let _ = w.send(Message::Text(json!({
                                    "jsonrpc":"2.0",
                                    "id": id,
                                    "result": { "order_id": oid, "order_state": "cancelled" }
                                }).to_string().into())).await;
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    });

    let (dr_http_port, dr_http_rec) = spawn_mock_http_server(|_m, path, _, _| {
        if path.starts_with("/api/v2/public/auth") {
            return (
                200,
                r#"{"result":{"access_token":"tok-ws-drb","expires_in":900}}"#.into(),
            );
        }
        if path.starts_with("/api/v2/private/get_account_summary") {
            return (
                200,
                r#"{"result":{"equity":5.0,"available_funds":4.0,"balance":5.0}}"#.into(),
            );
        }
        if path.starts_with("/api/v2/private/get_positions") {
            return (200, r#"{"result":[]}"#.into());
        }
        if path.starts_with("/api/v2/private/buy") {
            return (
                200,
                r#"{"result":{"order":{"order_id":"drb-rest-fallback","instrument_name":"BTC-PERPETUAL","direction":"buy","order_type":"limit","amount":10.0,"filled_amount":0.0,"price":87000.0,"order_state":"open"}}}"#.into(),
            );
        }
        (200, r#"{"result":{}}"#.into())
    })
    .await;

    let mut dra = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::DeribitTestnet,
        Some("drb-ws"),
        false,
        Some(&format!("http://127.0.0.1:{dr_http_port}")),
        Some(&format!("ws://127.0.0.1:{dr_ws_port}")),
        true,
        &make_vault("drb-ws", None),
    )
    .unwrap();
    dra.set_cancel_on_disconnect(Some(15));
    dra.connect().await.unwrap();
    for _ in 0..40 {
        if dra.order_transport_mode() == "ws_trade" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(dra.order_transport_mode(), "ws_trade");

    let mut dr_req = OrderRequest::simple(
        "BTC-PERPETUAL".into(),
        OrderSide::Buy,
        OrderType::Limit,
        100.0,
    );
    dr_req.limit_price = Some(89_000.0);
    let dr_ord = dra.submit_order(&dr_req, 90_000.0).await.unwrap();
    assert_eq!(dr_ord.id, "drb-ws-1");
    assert!(dra.ws_order_rtt_us() > 0.0);
    let dr_am = dra
        .amend_order(&dr_ord.id, Some(88_500.0), Some(50.0))
        .await
        .unwrap();
    assert!((dr_am.quantity - 50.0).abs() < 1e-9);
    dra.cancel_order(&dr_ord.id).await.unwrap();

    // Verify Deribit multi-leg combo success (2-leg bull call spread) & leg-failure rollback
    let combo_ok = ComboOrderRequest {
        combo_id: None,
        kind: ComboStrategyKind::default(),
        underlying: "BTC".into(),
        quantity: 1.0,
        legs: vec![
            ComboLeg {
                symbol: "BTC-27DEC26-90000-C".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
            ComboLeg {
                symbol: "BTC-27DEC26-100000-C".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
        ],
        net_limit_price: None,
        venue: None,
        tag: "combo-e2e".into(),
    };
    let (combo_ords, _) = dra.submit_combo(&combo_ok, 0.05).await.unwrap();
    assert_eq!(combo_ords.len(), 2);

    let combo_fail = ComboOrderRequest {
        combo_id: None,
        kind: ComboStrategyKind::default(),
        underlying: "BTC".into(),
        quantity: 1.0,
        legs: vec![
            ComboLeg {
                symbol: "BTC-27DEC26-90000-C".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
            ComboLeg {
                symbol: "BTC-FAIL-LEG-C".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
        ],
        net_limit_price: None,
        venue: None,
        tag: "combo-rollback".into(),
    };
    assert!(dra.submit_combo(&combo_fail, 0.05).await.is_err());

    {
        let frames = dr_ws_frames.lock().await;
        assert!(frames.iter().any(|f| {
            f.get("method").and_then(|x| x.as_str()) == Some("private/enable_cancel_on_disconnect")
        }));
        assert!(frames
            .iter()
            .any(|f| f.get("method").and_then(|x| x.as_str()) == Some("private/edit")));
        // Confirm cancel was called both explicitly and during combo rollback
        let cancel_cnt = frames
            .iter()
            .filter(|f| f.get("method").and_then(|x| x.as_str()) == Some("private/cancel"))
            .count();
        assert!(
            cancel_cnt >= 2,
            "expected explicit cancel + combo rollback cancel, got {cancel_cnt}"
        );
    }
    // Verify ZERO REST /api/v2/private/buy calls were needed while WS was connected
    assert!(!dr_http_rec
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.starts_with("/api/v2/private/buy")));

    // Now drop the WS trade socket and verify seamless REST fallback!
    let _ = dr_drop_tx.send(());
    for _ in 0..40 {
        if dra.order_transport_mode() != "ws_trade" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let fb_ord = dra.submit_order(&dr_req, 90_000.0).await.unwrap();
    assert_eq!(fb_ord.id, "drb-rest-fallback");
    assert!(dr_http_rec
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.starts_with("/api/v2/private/buy")));
    dra.disconnect().await.unwrap();

    // 2. Bybit V5 Trade WS (`auth` -> `dcp` -> `order.create` -> `order.amend` -> `order.cancel`)
    let by_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let by_ws_port = by_listener.local_addr().unwrap().port();
    let by_ws_ops = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let by_ws_ops_srv = by_ws_ops.clone();
    tokio::spawn(async move {
        if let Ok((tcp, _)) = by_listener.accept().await {
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let (mut w, mut r) = ws.split();
            while let Some(Ok(Message::Text(txt))) = r.next().await {
                let val: Value = serde_json::from_str(&txt).unwrap();
                let op = val
                    .get("op")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                let req_id = val.get("reqId").cloned().unwrap_or(json!("1"));
                by_ws_ops_srv.lock().await.push(op.clone());
                match op.as_str() {
                    "auth" => {
                        let _ = w
                            .send(Message::Text(
                                json!({"op":"auth","retCode":0,"success":true})
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                    }
                    "dcp" => {
                        let _ = w
                            .send(Message::Text(
                                json!({"reqId":req_id,"op":"dcp","retCode":0})
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                    }
                    "order.create" | "order.amend" | "order.cancel" => {
                        let _ = w
                            .send(Message::Text(
                                json!({
                                    "reqId": req_id,
                                    "op": op,
                                    "retCode": 0,
                                    "data": { "orderId": "by-ws-1" }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                    _ => {}
                }
            }
        }
    });
    let (by_http_port, by_http_rec) = spawn_mock_http_server(|_m, path, _, _| {
        if path.starts_with("/v5/account/wallet-balance") {
            return (
                200,
                r#"{"retCode":0,"result":{"list":[{"totalEquity":"10000","totalWalletBalance":"10000"}]}}"#.into(),
            );
        }
        (200, r#"{"retCode":0,"result":{"list":[]}}"#.into())
    })
    .await;
    let mut bya = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BybitTestnet,
        Some("by-ws"),
        false,
        Some(&format!("http://127.0.0.1:{by_http_port}")),
        Some(&format!("ws://127.0.0.1:{by_ws_port}")),
        true,
        &make_vault("by-ws", None),
    )
    .unwrap();
    bya.set_cancel_on_disconnect(Some(10));
    bya.connect().await.unwrap();
    for _ in 0..40 {
        if bya.order_transport_mode() == "ws_trade" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let mut btc_lim = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.2);
    btc_lim.limit_price = Some(65_000.0);
    let by_ord = bya.submit_order(&btc_lim, 66_000.0).await.unwrap();
    assert_eq!(by_ord.id, "byb-by-ws-1");
    let _ = bya
        .amend_order(&by_ord.id, Some(64_900.0), Some(0.1))
        .await
        .unwrap();
    bya.cancel_order(&by_ord.id).await.unwrap();
    {
        let ops = by_ws_ops.lock().await;
        for expected in ["auth", "dcp", "order.create", "order.amend", "order.cancel"] {
            assert!(
                ops.iter().any(|o| o == expected),
                "missing Bybit WS op {expected} in {ops:?}"
            );
        }
    }
    assert!(!by_http_rec
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.starts_with("/v5/order/")));
    bya.disconnect().await.unwrap();

    // 3. OKX V5 Private WS (`login` -> `cancel-all-after` -> `order` -> `amend-order` -> `cancel-order`)
    let ox_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ox_ws_port = ox_listener.local_addr().unwrap().port();
    let ox_ws_ops = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let ox_ws_ops_srv = ox_ws_ops.clone();
    tokio::spawn(async move {
        if let Ok((tcp, _)) = ox_listener.accept().await {
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let (mut w, mut r) = ws.split();
            while let Some(Ok(Message::Text(txt))) = r.next().await {
                if txt == "ping" {
                    let _ = w.send(Message::Text("pong".into())).await;
                    continue;
                }
                let val: Value = serde_json::from_str(&txt).unwrap();
                let op = val
                    .get("op")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                let id = val.get("id").cloned().unwrap_or(json!("1"));
                ox_ws_ops_srv.lock().await.push(op.clone());
                match op.as_str() {
                    "login" => {
                        let _ = w
                            .send(Message::Text(
                                json!({"event":"login","code":"0","msg":""})
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                    }
                    "cancel-all-after" => {
                        let _ = w
                            .send(Message::Text(
                                json!({"id":id,"op":"cancel-all-after","code":"0","data":[]})
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                    }
                    "order" | "amend-order" | "cancel-order" => {
                        let _ = w
                            .send(Message::Text(
                                json!({
                                    "id": id,
                                    "op": op,
                                    "code": "0",
                                    "data": [{ "ordId": "ox-ws-1", "sCode": "0" }]
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                    _ => {}
                }
            }
        }
    });
    let (ox_http_port, ox_http_rec) = spawn_mock_http_server(|_m, path, _, _| {
        if path.starts_with("/api/v5/account/balance") {
            return (
                200,
                r#"{"code":"0","data":[{"totalEq":"10000","details":[{"ccy":"USDT","availBal":"10000"}]}]}"#.into(),
            );
        }
        (200, r#"{"code":"0","data":[]}"#.into())
    })
    .await;
    let mut oxa = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::OkxDemo,
        Some("ox-ws"),
        false,
        Some(&format!("http://127.0.0.1:{ox_http_port}")),
        Some(&format!("ws://127.0.0.1:{ox_ws_port}")),
        true,
        &make_vault("ox-ws", Some("pass123")),
    )
    .unwrap();
    oxa.set_cancel_on_disconnect(Some(15));
    oxa.connect().await.unwrap();
    for _ in 0..40 {
        if oxa.order_transport_mode() == "ws_trade" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let ox_ord = oxa.submit_order(&btc_lim, 66_000.0).await.unwrap();
    assert_eq!(ox_ord.id, "okx-ox-ws-1");
    let _ = oxa
        .amend_order(&ox_ord.id, Some(64_800.0), Some(0.15))
        .await
        .unwrap();
    oxa.cancel_order(&ox_ord.id).await.unwrap();
    {
        let ops = ox_ws_ops.lock().await;
        for expected in [
            "login",
            "cancel-all-after",
            "order",
            "amend-order",
            "cancel-order",
        ] {
            assert!(
                ops.iter().any(|o| o == expected),
                "missing OKX WS op {expected} in {ops:?}"
            );
        }
    }
    assert!(!ox_http_rec
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.starts_with("/api/v5/trade/")));
    oxa.disconnect().await.unwrap();

    // 4. Binance WS-API v3 (`session.cancelOnDisconnect` -> `order.place` -> `order.cancelReplace` -> `order.cancel`)
    let bn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bn_ws_port = bn_listener.local_addr().unwrap().port();
    let bn_ws_methods = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let bn_ws_methods_srv = bn_ws_methods.clone();
    tokio::spawn(async move {
        if let Ok((tcp, _)) = bn_listener.accept().await {
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let (mut w, mut r) = ws.split();
            while let Some(Ok(Message::Text(txt))) = r.next().await {
                let val: Value = serde_json::from_str(&txt).unwrap();
                let id = val.get("id").cloned().unwrap_or(json!("1"));
                let method = val
                    .get("method")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                bn_ws_methods_srv.lock().await.push(method.clone());
                match method.as_str() {
                    "session.cancelOnDisconnect" => {
                        let _ = w
                            .send(Message::Text(
                                json!({"id":id,"status":200,"result":{}}).to_string().into(),
                            ))
                            .await;
                    }
                    "order.place" => {
                        let _ = w
                            .send(Message::Text(
                                json!({
                                    "id": id,
                                    "status": 200,
                                    "result": {
                                        "orderId": 7771,
                                        "symbol": "BTCUSDT",
                                        "status": "NEW",
                                        "origQty": "0.2",
                                        "executedQty": "0.0",
                                        "price": "65000.0"
                                    }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                    "order.cancelReplace" => {
                        let _ = w
                            .send(Message::Text(
                                json!({
                                    "id": id,
                                    "status": 200,
                                    "result": {
                                        "cancelResult": "SUCCESS",
                                        "newOrderResult": "SUCCESS",
                                        "newOrderResponse": {
                                            "orderId": 7772,
                                            "symbol": "BTCUSDT",
                                            "status": "NEW",
                                            "origQty": "0.1",
                                            "executedQty": "0.0",
                                            "price": "64700.0"
                                        }
                                    }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                    "order.cancel" => {
                        let _ = w
                            .send(Message::Text(
                                json!({
                                    "id": id,
                                    "status": 200,
                                    "result": { "orderId": 7772, "status": "CANCELED" }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
                    }
                    _ => {}
                }
            }
        }
    });
    let (bn_http_port, bn_http_rec) = spawn_mock_http_server(|m, path, _, _| {
        if path.starts_with("/api/v3/account") {
            return (
                200,
                r#"{"balances":[{"asset":"USDT","free":"20000.0","locked":"0.0"}]}"#.into(),
            );
        }
        if m == "POST" && path.starts_with("/api/v3/userDataStream") {
            return (200, "{}".into());
        }
        (200, "[]".into())
    })
    .await;
    let mut bna = quantlab_engine::brokers::build_api_broker_adapter_with_ws(
        ExecutionVenue::BinanceSpotTestnet,
        Some("bn-ws"),
        false,
        Some(&format!("http://127.0.0.1:{bn_http_port}")),
        Some(&format!("ws://127.0.0.1:{bn_ws_port}/ws-api/v3")),
        true,
        &make_vault("bn-ws", None),
    )
    .unwrap();
    bna.set_cancel_on_disconnect(Some(15));
    bna.connect().await.unwrap();
    for _ in 0..40 {
        if bna.order_transport_mode() == "ws_trade" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let bn_ord = bna.submit_order(&btc_lim, 66_000.0).await.unwrap();
    assert_eq!(bn_ord.id, "bn-7771");
    let bn_am = bna
        .amend_order(&bn_ord.id, Some(64_700.0), Some(0.1))
        .await
        .unwrap();
    assert_eq!(bn_am.id, "bn-7772");
    bna.cancel_order(&bn_am.id).await.unwrap();
    {
        let methods = bn_ws_methods.lock().await;
        for expected in [
            "session.cancelOnDisconnect",
            "order.place",
            "order.cancelReplace",
            "order.cancel",
        ] {
            assert!(
                methods.iter().any(|m| m == expected),
                "missing Binance WS-API method {expected} in {methods:?}"
            );
        }
    }
    assert!(!bn_http_rec
        .lock()
        .await
        .iter()
        .any(|(_, p, _, _)| p.starts_with("/api/v3/order")));
    bna.disconnect().await.unwrap();
}

#[tokio::test]
async fn v360_deribit_binance_okx_incremental_l2_diff_depth_resync_e2e() {
    use futures_util::{SinkExt, StreamExt};
    use quantlab_engine::adapters::{
        stream_binance_hft_l2_url, stream_deribit_public_ws_url, stream_okx_public_ws_url,
    };
    use serde_json::{json, Value};
    use tokio_tungstenite::tungstenite::Message;

    // 1. Deribit public `book.BTC-PERPETUAL.100ms` snapshot -> valid change -> gap -> auto-resubscribe -> snapshot + trade
    let dr_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dr_port = dr_listener.local_addr().unwrap().port();
    let dr_resync_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dr_resync_srv = dr_resync_seen.clone();
    tokio::spawn(async move {
        if let Ok((tcp, _)) = dr_listener.accept().await {
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let (mut w, mut r) = ws.split();
            // Initial subscribe
            let _ = r.next().await;
            // Snapshot change_id = 100
            let _ = w
                .send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "method": "subscription",
                        "params": {
                            "channel": "book.BTC-PERPETUAL.100ms",
                            "data": {
                                "type": "snapshot",
                                "timestamp": 1700000000100_i64,
                                "change_id": 100,
                                "bids": [["new", 90000.0, 5.0], ["new", 89990.0, 3.0]],
                                "asks": [["new", 90010.0, 4.0], ["new", 90020.0, 6.0]]
                            }
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            // Valid incremental change: prev_change_id = 100, change_id = 101
            let _ = w
                .send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "method": "subscription",
                        "params": {
                            "channel": "book.BTC-PERPETUAL.100ms",
                            "data": {
                                "type": "change",
                                "timestamp": 1700000000200_i64,
                                "prev_change_id": 100,
                                "change_id": 101,
                                "bids": [["change", 90000.0, 8.0]],
                                "asks": []
                            }
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            // Sequence GAP: prev_change_id = 150 (skipped 101..150) -> triggers public/subscribe resync!
            let _ = w
                .send(Message::Text(
                    json!({
                        "jsonrpc": "2.0",
                        "method": "subscription",
                        "params": {
                            "channel": "book.BTC-PERPETUAL.100ms",
                            "data": {
                                "type": "change",
                                "timestamp": 1700000000300_i64,
                                "prev_change_id": 150,
                                "change_id": 151,
                                "bids": [["change", 90005.0, 2.0]],
                                "asks": []
                            }
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            while let Some(Ok(Message::Text(resub_txt))) = r.next().await {
                if resub_txt.contains("public/subscribe") {
                    dr_resync_srv.store(true, std::sync::atomic::Ordering::SeqCst);
                    let _ = w
                        .send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "subscription",
                                "params": {
                                    "channel": "book.BTC-PERPETUAL.100ms",
                                    "data": {
                                        "type": "snapshot",
                                        "timestamp": 1700000000400_i64,
                                        "change_id": 200,
                                        "bids": [["new", 90050.0, 10.0]],
                                        "asks": [["new", 90060.0, 10.0]]
                                    }
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await;
                    let _ = w
                        .send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "subscription",
                                "params": {
                                    "channel": "trades.BTC-PERPETUAL.100ms",
                                    "data": [{
                                        "timestamp": 1700000000500_i64,
                                        "price": 90055.0,
                                        "amount": 2.5
                                    }]
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });

    let (dr_tx, mut dr_rx) = tokio::sync::mpsc::channel(32);
    let (dr_stop_tx, dr_stop_rx) = tokio::sync::watch::channel(false);
    let dr_handle = tokio::spawn(async move {
        let _ = stream_deribit_public_ws_url(
            "BTC-PERPETUAL".into(),
            &format!("ws://127.0.0.1:{dr_port}"),
            true,
            dr_tx,
            dr_stop_rx,
        )
        .await;
    });
    let p1 = tokio::time::timeout(Duration::from_secs(2), dr_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p1.book_update_id, Some(100));
    let p2 = tokio::time::timeout(Duration::from_secs(2), dr_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p2.book_update_id, Some(101));
    assert!((p2.orderbook.unwrap().bids[0].size - 8.0).abs() < 1e-9);
    // Gap packet 151 is dropped without emitting a corrupt book; next packet is resynced snapshot 200!
    let p3 = tokio::time::timeout(Duration::from_secs(2), dr_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p3.book_update_id, Some(200));
    assert!(dr_resync_seen.load(std::sync::atomic::Ordering::SeqCst));
    let p4 = tokio::time::timeout(Duration::from_secs(2), dr_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!((p4.tick.price - 90055.0).abs() < 1e-9);
    let _ = dr_stop_tx.send(true);
    let _ = dr_handle.await;

    // 2. Binance `@depth@100ms` incremental diff-depth continuity
    let bn_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bn_port = bn_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        if let Ok((tcp, _)) = bn_listener.accept().await {
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let (mut w, _r) = ws.split();
            let _ = w
                .send(Message::Text(
                    json!({
                        "stream": "btcusdt@depth20@100ms",
                        "data": {
                            "lastUpdateId": 500,
                            "bids": [["65000.0", "2.0"], ["64990.0", "1.0"]],
                            "asks": [["65010.0", "2.0"], ["65020.0", "3.0"]]
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            let _ = w
                .send(Message::Text(
                    json!({
                        "stream": "btcusdt@depth@100ms",
                        "data": {
                            "e": "depthUpdate",
                            "E": 1700000001000_i64,
                            "U": 501,
                            "u": 502,
                            "b": [["65000.0", "4.5"]],
                            "a": [["65010.0", "0.0"]]
                        }
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let (bn_tx, mut bn_rx) = tokio::sync::mpsc::channel(32);
    let (bn_stop_tx, bn_stop_rx) = tokio::sync::watch::channel(false);
    let bn_handle = tokio::spawn(async move {
        let _ = stream_binance_hft_l2_url(
            "BTCUSDT".into(),
            &format!("ws://127.0.0.1:{bn_port}"),
            bn_tx,
            bn_stop_rx,
        )
        .await;
    });
    let _b1 = tokio::time::timeout(Duration::from_secs(2), bn_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let b2 = tokio::time::timeout(Duration::from_secs(2), bn_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let b2_ob = b2.orderbook.unwrap();
    assert!((b2_ob.bids[0].size - 4.5).abs() < 1e-9);
    // Ask at 65010.0 was deleted (`"0.0"`), so best ask promoted to 65020.0!
    assert!((b2_ob.asks[0].price - 65020.0).abs() < 1e-9);
    let _ = bn_stop_tx.send(true);
    let _ = bn_handle.await;

    // 3. OKX `books` snapshot -> valid `prevSeqId` update -> gap -> unsubscribe/subscribe resync
    let ox_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ox_port = ox_listener.local_addr().unwrap().port();
    let ox_resync_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ox_resync_srv = ox_resync_seen.clone();
    tokio::spawn(async move {
        if let Ok((tcp, _)) = ox_listener.accept().await {
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let (mut w, mut r) = ws.split();
            let _ = r.next().await; // initial subscribe
            let _ = w
                .send(Message::Text(
                    json!({
                        "arg": { "channel": "books", "instId": "BTC-USDT" },
                        "action": "snapshot",
                        "data": [{
                            "bids": [["65000", "1.5"]],
                            "asks": [["65010", "2.0"]],
                            "ts": "1700000000100",
                            "seqId": 10,
                            "prevSeqId": -1
                        }]
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            let _ = w
                .send(Message::Text(
                    json!({
                        "arg": { "channel": "books", "instId": "BTC-USDT" },
                        "action": "update",
                        "data": [{
                            "bids": [["65000", "3.0"]],
                            "asks": [],
                            "ts": "1700000000200",
                            "seqId": 11,
                            "prevSeqId": 10
                        }]
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            // Sequence gap: prevSeqId = 99
            let _ = w
                .send(Message::Text(
                    json!({
                        "arg": { "channel": "books", "instId": "BTC-USDT" },
                        "action": "update",
                        "data": [{
                            "bids": [["65005", "1.0"]],
                            "asks": [],
                            "ts": "1700000000300",
                            "seqId": 100,
                            "prevSeqId": 99
                        }]
                    })
                    .to_string()
                    .into(),
                ))
                .await;
            while let Some(Ok(Message::Text(txt))) = r.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap_or_default();
                if v.get("op").and_then(|x| x.as_str()) == Some("subscribe") {
                    ox_resync_srv.store(true, std::sync::atomic::Ordering::SeqCst);
                    let _ = w
                        .send(Message::Text(
                            json!({
                                "arg": { "channel": "books", "instId": "BTC-USDT" },
                                "action": "snapshot",
                                "data": [{
                                    "bids": [["65100", "5.0"]],
                                    "asks": [["65110", "5.0"]],
                                    "ts": "1700000000400",
                                    "seqId": 200,
                                    "prevSeqId": -1
                                }]
                            })
                            .to_string()
                            .into(),
                        ))
                        .await;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let (ox_tx, mut ox_rx) = tokio::sync::mpsc::channel(32);
    let (ox_stop_tx, ox_stop_rx) = tokio::sync::watch::channel(false);
    let ox_handle = tokio::spawn(async move {
        let _ = stream_okx_public_ws_url(
            "BTC-USDT".into(),
            &format!("ws://127.0.0.1:{ox_port}"),
            true,
            ox_tx,
            ox_stop_rx,
        )
        .await;
    });
    let o1 = tokio::time::timeout(Duration::from_secs(2), ox_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(o1.seq_id, Some(10));
    let o2 = tokio::time::timeout(Duration::from_secs(2), ox_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(o2.seq_id, Some(11));
    let o3 = tokio::time::timeout(Duration::from_secs(2), ox_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(o3.seq_id, Some(200));
    assert!(ox_resync_seen.load(std::sync::atomic::Ordering::SeqCst));
    let _ = ox_stop_tx.send(true);
    let _ = ox_handle.await;
}

#[tokio::test]
async fn v360_passive_maker_first_sor_queue_aware_post_only_and_repegging_e2e() {
    use quantlab_core::{OrderBookLevel, OrderBookSnapshot, SmartRoutingStyle, Tick};
    use quantlab_engine::brokers::multi_venue::MultiVenueAdapter;

    // Venue A offers -2.0 bps maker rebate; Venue B charges +2.0 bps maker fee.
    let cfg_rebate = ExecutionConfig {
        initial_cash: 250_000.0,
        maker_fee_bps: Some(-2.0),
        taker_fee_bps: Some(5.0),
        ..Default::default()
    };
    let cfg_fee = ExecutionConfig {
        initial_cash: 250_000.0,
        maker_fee_bps: Some(2.0),
        taker_fee_bps: Some(5.0),
        ..Default::default()
    };
    let mut mv = MultiVenueAdapter::new(
        "rebate_ex",
        Box::new(LocalPaperAdapter::new(cfg_rebate, RiskConfig::default())),
    );
    mv.add_venue(
        "fee_ex",
        Box::new(LocalPaperAdapter::new(cfg_fee, RiskConfig::default())),
    );
    mv.connect().await.unwrap();

    let feed_book = |mv: &mut MultiVenueAdapter, alias: &str, bid: f64, ask: f64, q_sz: f64| {
        let sym = format!("BTCUSDT@{}", alias.to_uppercase());
        let tick = Tick {
            symbol: sym.clone(),
            ts_ns: 1_700_000_000_000_000_000,
            price: (bid + ask) * 0.5,
            size: 1.0,
            bid,
            ask,
            bid_size: q_sz,
            ask_size: q_sz,
        };
        let ob = OrderBookSnapshot {
            symbol: sym,
            ts_ns: tick.ts_ns,
            bids: vec![OrderBookLevel {
                price: bid,
                size: q_sz,
            }],
            asks: vec![OrderBookLevel {
                price: ask,
                size: q_sz,
            }],
        };
        mv.on_market_packet(&tick, Some(&ob));
    };

    // Equal BBO (100.00 / 100.10): PassiveMakerFirst MUST post post_only bid on `rebate_ex`
    feed_book(&mut mv, "rebate_ex", 100.00, 100.10, 5.0);
    feed_book(&mut mv, "fee_ex", 100.00, 100.10, 5.0);

    let mut smart_req =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 2.0);
    smart_req.limit_price = Some(100.50);
    smart_req.venue = Some("SMART".into());
    smart_req.smart_routing_style = SmartRoutingStyle::PassiveMakerFirst;

    let posted = mv.submit_order(&smart_req, 100.05).await.unwrap();
    assert!(
        posted.id.starts_with("rebate_ex::"),
        "expected maker-rebate venue selection, got {}",
        posted.id
    );
    assert!(posted.post_only);
    assert!((posted.limit_price.unwrap() - 100.00).abs() < 1e-9);

    // 1. Same-venue quote drift: market drifts up to 100.15 / 100.25 on both venues ->
    // polling events automatically amends the resting passive bid in-place on `rebate_ex` to 100.15!
    feed_book(&mut mv, "rebate_ex", 100.15, 100.25, 4.0);
    feed_book(&mut mv, "fee_ex", 100.15, 100.25, 4.0);
    let _ = mv.poll_event(Duration::ZERO).await.unwrap();
    let rec1 = mv.reconcile().await.unwrap();
    assert_eq!(rec1.open_orders.len(), 1);
    assert!(rec1.open_orders[0].id.starts_with("rebate_ex::"));
    assert!((rec1.open_orders[0].limit_price.unwrap() - 100.15).abs() < 1e-9);

    // 2. Cross-venue advantage: `fee_ex` offers a cheaper passive buy touch (99.80 / 99.90) ->
    // polling events automatically cancels on `rebate_ex` and migrates the post_only bid to `fee_ex` at 99.80!
    feed_book(&mut mv, "fee_ex", 99.80, 99.90, 2.0);
    let _ = mv.poll_event(Duration::ZERO).await.unwrap();
    let rec2 = mv.reconcile().await.unwrap();
    assert_eq!(rec2.open_orders.len(), 1);
    let mig_ord = &rec2.open_orders[0];
    assert!(
        mig_ord.id.starts_with("fee_ex::"),
        "expected cross-venue repeg to fee_ex on cheaper buy touch, got {}",
        mig_ord.id
    );
    assert!((mig_ord.limit_price.unwrap() - 99.80).abs() < 1e-9);
    mv.disconnect().await.unwrap();
}

#[tokio::test]
async fn v360_paper_session_delta_gamma_auto_hedger_e2e() {
    // Compute a +28d expiry dynamically from Utc::now() so the test stays inside (14, 45) DTE forever!
    let exp_dt = (chrono::Utc::now() + chrono::Duration::days(28)).date_naive();
    let exp_str = exp_dt.format("%d%b%y").to_string().to_uppercase();
    let opt_atm = format!("BTC-{exp_str}-90000-C");
    let opt_otm = format!("BTC-{exp_str}-95000-C");
    let opt_atm_srv = opt_atm.clone();
    let opt_otm_srv = opt_otm.clone();

    let (dr_opt_port, _) = spawn_mock_http_server(move |_m, _path, _h, _b| {
        (
            200,
            serde_json::json!({
                "jsonrpc": "2.0",
                "result": [
                    {
                        "instrument_name": opt_atm_srv,
                        "underlying_price": 90000.0,
                        "bid_price": 0.065,
                        "ask_price": 0.067,
                        "mark_iv": 55.0,
                        "volume": 450.0,
                        "open_interest": 3200.0
                    },
                    {
                        "instrument_name": opt_otm_srv,
                        "underlying_price": 90000.0,
                        "bid_price": 0.045,
                        "ask_price": 0.047,
                        "mark_iv": 56.0,
                        "volume": 380.0,
                        "open_interest": 2900.0
                    }
                ]
            })
            .to_string(),
        )
    })
    .await;

    let tmp_dir = std::env::temp_dir().join(format!("ql_v36_paper_dg_{}", uuid::Uuid::new_v4()));
    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();
    std::fs::write(
        proj_dir.join("main.rhai"),
        format!(
            r#"
            fn on_option_chain(ctx, chain) {{
                if ctx.store_get("sold") == "" {{
                    ctx.market_order("{opt_otm}", -4.0);
                    ctx.store_set("sold", "1");
                }}
            }}
            "#
        ),
    )
    .unwrap();
    let proj = quantlab_runtime::StrategyProject {
        id: "paper-dg-e2e".into(),
        manifest: quantlab_runtime::ProjectManifest {
            name: "paper_dg_e2e".into(),
            language: quantlab_core::StrategyLanguage::Rhai,
            entry_file: "main.rhai".into(),
            description: "Paper DeltaGamma AutoHedger E2E".into(),
            tags: vec![],
            parameters: Default::default(),
            default_dataset: "synth".into(),
            resolution: quantlab_core::Resolution::Second,
            symbol_properties: Default::default(),
            updated_at: "2026-12-30T00:00:00Z".into(),
        },
        files: vec![],
        tree_hash: "h".into(),
    };

    let mgr = quantlab_engine::PaperEngineManager::new().with_loopback_overrides(true);
    let req = quantlab_engine::PaperDeployRequest {
        project_id: proj.id.clone(),
        symbol: "BTC".into(),
        execution_venue: ExecutionVenue::LocalPaper,
        feed_source: quantlab_engine::adapters::MarketFeedSource::SimulatedTick,
        resolution: None,
        tick_interval_ms: 40,
        start_price: 90_000.0,
        parameters: std::collections::HashMap::new(),
        execution: ExecutionConfig {
            initial_cash: 1_000_000.0,
            margin_model: quantlab_core::MarginModel::CryptoUnifiedCrossMargin,
            auto_hedge: quantlab_core::AutoHedgeConfig {
                mode: quantlab_core::AutoHedgeMode::DeltaGamma,
                hedge_symbol: "BTC".into(),
                delta_tolerance: 5_000.0,
                gamma_tolerance: 300.0,
                min_hedge_interval_secs: 0,
                ..Default::default()
            },
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_order_notional: 5_000_000.0,
            max_position_weight: 5.0,
            ..RiskConfig::default()
        }),
        ibkr: quantlab_engine::IbkrConfig::default(),
        credential_profile: None,
        arm_live_trading: false,
        broker_endpoint_override: None,
        ws_endpoint_override: None,
        cancel_on_disconnect_timeout_secs: None,
        extra_venues: Vec::new(),
        capture_option_chain: true,
        option_chain_provider: Some("deribit_options".into()),
        option_chain_interval_secs: 1,
        option_chain_endpoint_override: Some(format!("http://127.0.0.1:{dr_opt_port}")),
        pit_fundamentals: Vec::new(),
        pit_earnings: Vec::new(),
        pit_constituent_windows: std::collections::BTreeMap::new(),
    };

    let runtime_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("runtime");
    let snap0 = mgr
        .deploy(
            proj,
            proj_dir,
            runtime_dir,
            req,
            std::collections::HashMap::new(),
        )
        .await
        .unwrap();

    let opt_prefix = format!("BTC-{exp_str}-");
    let mut hedged_both = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(s) = mgr.get(&snap0.id) {
            let has_opt_hedge = s
                .recent_orders
                .iter()
                .any(|o| o.tag == "[AUTO_HEDGE]" && o.symbol.starts_with(&opt_prefix));
            let has_spot_hedge = s
                .recent_orders
                .iter()
                .any(|o| o.tag == "[AUTO_HEDGE]" && o.symbol == "BTC");
            if has_opt_hedge && has_spot_hedge {
                hedged_both = true;
                assert_eq!(
                    s.portfolio.margin_model,
                    quantlab_core::MarginModel::CryptoUnifiedCrossMargin
                );
                break;
            }
        }
    }
    let _ = mgr.stop(&snap0.id).await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
    assert!(
        hedged_both,
        "Expected live Paper session DeltaGamma AutoHedger to emit multi-leg option + BTC spot hedges"
    );
}

#[tokio::test]
async fn v360_live_meta_portfolio_dynamic_sleeve_policy_throttles_losing_sleeve_and_audits() {
    use quantlab_core::StrategyLanguage;
    use quantlab_engine::adapters::MarketFeedSource;
    use quantlab_engine::{
        AllocationMode, InMemorySessionJournal, MetaPortfolioComponent, MetaPortfolioSpec,
        PaperEngineManager,
    };
    use quantlab_runtime::StrategyProjectStore;
    use std::collections::HashMap;
    use uuid::Uuid;

    let tmp_dir = std::env::temp_dir().join(format!("ql_v360_meta_dyn_{}", Uuid::new_v4()));
    let store = StrategyProjectStore::open(&tmp_dir).unwrap();

    // Sleeve 1: steady low-turnover sleeve holding cash/tiny position on BTCUSDT.
    let p_steady = store
        .create_project("SteadyAlpha", "steady sleeve", StrategyLanguage::Rhai, None)
        .unwrap();
    store
        .write_file(
            &p_steady.id,
            "main.rhai",
            r#"
            fn on_tick(ctx, tick) {
                if ctx.store_get("entered") == "" {
                    ctx.market_order("BTCUSDT", 0.01);
                    ctx.store_set("entered", "1");
                }
            }
            "#,
        )
        .unwrap();
    let mut p_steady = store.get_project(&p_steady.id).unwrap();
    p_steady.manifest.resolution = quantlab_core::Resolution::Tick;
    let p_steady_dir = store.project_dir(&p_steady.id).unwrap();

    // Sleeve 2: churning losing sleeve on ETHUSDT suffering heavy slippage so its virtual equity
    // deterministically breaches hard_dd_pct while holding an open position that must be flattened.
    let p_losing = store
        .create_project("LosingChurn", "losing sleeve", StrategyLanguage::Rhai, None)
        .unwrap();
    store
        .write_file(
            &p_losing.id,
            "main.rhai",
            r#"
            fn on_tick(ctx, tick) {
                let s = ctx.store_get("step");
                if s == "" || s == "0" {
                    ctx.market_order("ETHUSDT", 1200.0);
                    ctx.store_set("step", "1");
                } else if s == "1" {
                    ctx.market_order("ETHUSDT", -400.0);
                    ctx.store_set("step", "2");
                } else {
                    ctx.market_order("ETHUSDT", 400.0);
                    ctx.store_set("step", "1");
                }
            }
            "#,
        )
        .unwrap();
    let mut p_losing = store.get_project(&p_losing.id).unwrap();
    p_losing.manifest.resolution = quantlab_core::Resolution::Tick;
    let p_losing_dir = store.project_dir(&p_losing.id).unwrap();

    let journal = Arc::new(InMemorySessionJournal::new());
    let mgr = PaperEngineManager::new().with_session_journal(journal.clone());

    let spec = MetaPortfolioSpec {
        id: "meta-v360-dyn".into(),
        name: "Dynamic HRP Pod".into(),
        mode: AllocationMode::EqualWeight,
        initial_capital: 100_000.0,
        rebalance_every_steps: 2,
        rebalance_cost_bps: 0.0,
        dynamic_policy: quantlab_core::DynamicSleevePolicy {
            mode: quantlab_core::DynamicAllocationMode::RollingHrp,
            lookback_bars: 6,
            rebalance_interval_bars: 2,
            rebalance_interval_secs: 1,
            kelly_fraction: 0.25,
            soft_dd_pct: 1.5,
            hard_dd_pct: 3.0,
            recovery_dd_pct: Some(0.5),
            vol_regime_filter: true,
            stressed_vol_quantile: 0.80,
            stressed_gross_scale: 0.60,
        },
        components: vec![
            MetaPortfolioComponent {
                project_id: p_steady.id.clone(),
                project_name: p_steady.manifest.name.clone(),
                symbol: "BTCUSDT".into(),
                weight: 0.50,
                parameters: HashMap::new(),
            },
            MetaPortfolioComponent {
                project_id: p_losing.id.clone(),
                project_name: p_losing.manifest.name.clone(),
                symbol: "ETHUSDT".into(),
                weight: 0.50,
                parameters: HashMap::new(),
            },
        ],
        execution: ExecutionConfig {
            initial_cash: 100_000.0,
            account_type: quantlab_core::AccountType::Margin,
            max_leverage: 5.0,
            slippage_bps: 700.0,
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_order_qty: 5_000.0,
            max_order_notional: 5_000_000.0,
            max_position_weight: 5.0,
            max_daily_loss_pct: 90.0,
            max_daily_loss_usd: 90_000.0,
            ..RiskConfig::default()
        }),
        execution_venue: ExecutionVenue::LocalPaper,
        feed_source: MarketFeedSource::SimulatedTick,
        tick_interval_ms: Some(20),
        created_at: chrono::Utc::now().to_rfc3339(),
        ..Default::default()
    };

    let runtime_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("runtime");

    let snap0 = mgr
        .deploy_meta_portfolio(
            spec,
            vec![(p_steady, p_steady_dir), (p_losing, p_losing_dir)],
            runtime_dir,
            HashMap::new(),
            RiskConfig::default(),
        )
        .await
        .unwrap();

    let mut throttled_and_logged = false;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(cur) = mgr.get(&snap0.id) {
            let losing_w = cur
                .sleeve_weights
                .get("LosingChurn")
                .copied()
                .unwrap_or(0.5);
            let steady_w = cur
                .sleeve_weights
                .get("SteadyAlpha")
                .copied()
                .unwrap_or(0.5);
            let has_alloc_log = cur
                .logs
                .iter()
                .any(|l| l.message.contains("[SLEEVE_ALLOC]") && l.message.contains("QUARANTINED"));
            let has_flatten_order = cur
                .recent_orders
                .iter()
                .any(|o| o.tag.contains("quarantine_flatten"));
            if losing_w == 0.0 && steady_w > 0.0 && has_alloc_log && has_flatten_order {
                throttled_and_logged = true;
                break;
            }
        }
    }

    let final_snap = mgr.get(&snap0.id).ok();
    let _ = mgr.stop(&snap0.id).await;
    let audit_events = journal.list_audit_events(&snap0.id);
    let has_sleeve_audit = audit_events
        .iter()
        .any(|(_, kind, _)| kind == "sleeve_weights_updated");
    let _ = std::fs::remove_dir_all(&tmp_dir);

    assert!(
        throttled_and_logged,
        "Expected live Meta-Portfolio DynamicSleevePolicy to quarantine losing sleeve to 0.0, log [SLEEVE_ALLOC], and flatten sleeve exposure; final weights={:?}, orders={:?}, logs={:?}",
        final_snap.as_ref().map(|s| &s.sleeve_weights),
        final_snap.as_ref().map(|s| s.recent_orders.iter().map(|o| (&o.symbol, o.side, o.quantity, &o.status, &o.tag, &o.reject_reason)).collect::<Vec<_>>()),
        final_snap.as_ref().map(|s| &s.logs),
    );
    assert!(
        has_sleeve_audit,
        "Expected oms_audit_chain journal to record sleeve_weights_updated event"
    );
}
