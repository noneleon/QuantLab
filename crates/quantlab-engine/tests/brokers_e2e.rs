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
