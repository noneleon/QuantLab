#![allow(clippy::field_reassign_with_default)]
use quantlab_core::{
    ExecutionConfig, OrderSide, OrderStatus, OrderType, RiskConfig, StrategyLanguage,
};
use quantlab_engine::ibkr::{
    check_ibkr_connection, encode_place_order_fields, fetch_ibkr_historical_bars,
    validate_pre_connect_safety, ExecutionVenue, IbkrConfig, IbkrContractSpec,
    IbkrHistoricalRequest, IbkrSocket, IbkrTradingMode, IbkrWireOrder,
};
use quantlab_engine::{
    ManualOrderRequest, MarketFeedSource, PaperDeployRequest, PaperEngineManager,
};
use quantlab_runtime::StrategyProjectStore;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

async fn mock_write_frame(stream: &mut TcpStream, fields: &[&str]) {
    let total_len: usize = fields.iter().map(|s| s.len() + 1).sum();
    let mut buf = Vec::with_capacity(4 + total_len);
    buf.extend_from_slice(&(total_len as u32).to_be_bytes());
    for f in fields {
        buf.extend_from_slice(f.as_bytes());
        buf.push(0);
    }
    stream.write_all(&buf).await.unwrap();
}

async fn mock_read_frame(stream: &mut TcpStream) -> Option<Vec<String>> {
    let mut len_buf = [0u8; 4];
    if stream.read_exact(&mut len_buf).await.is_err() {
        return None;
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut payload = vec![0u8; len];
    if stream.read_exact(&mut payload).await.is_err() {
        return None;
    }
    if payload.last() == Some(&0) {
        payload.pop();
    }
    Some(
        payload
            .split(|&b| b == 0)
            .map(|s| String::from_utf8_lossy(s).into_owned())
            .collect(),
    )
}

async fn mock_accept_v100_handshake(
    stream: &mut TcpStream,
    accounts_csv: &str,
    next_valid_id: i64,
) {
    let mut magic = [0u8; 4];
    stream.read_exact(&mut magic).await.unwrap();
    assert_eq!(&magic, b"API\0", "Expected IBKR v100+ API\\0 greeting");

    let ver_frame = mock_read_frame(stream).await.unwrap();
    assert_eq!(ver_frame, vec!["v157..176"]);

    // Server greeting: [server_version, connection_time]
    mock_write_frame(stream, &["176", "20261220 09:30:00 America/New_York"]).await;

    // Client START_API (71)
    let start_api = mock_read_frame(stream).await.unwrap();
    assert_eq!(start_api[0], "71");
    assert_eq!(start_api[1], "2");

    // Send informational farm status + MANAGED_ACCOUNTS (15) + NEXT_VALID_ID (9)
    mock_write_frame(
        stream,
        &[
            "4",
            "2",
            "-1",
            "2104",
            "Market data farm connection is OK:usfarm",
            "",
        ],
    )
    .await;
    mock_write_frame(stream, &["15", "1", accounts_csv]).await;
    mock_write_frame(stream, &["9", "1", &next_valid_id.to_string()]).await;
}

#[test]
fn place_order_field_count_matches_ib_async_v176_wire_spec() {
    let cfg = IbkrConfig::default();
    let contract = IbkrContractSpec::from_config("AAPL", &cfg);
    let order = IbkrWireOrder {
        order_id: 101,
        action: "BUY".into(),
        total_quantity: 25.0,
        order_type: "LMT".into(),
        lmt_price: Some(220.5),
        aux_price: None,
        trailing_percent: None,
        tif: "GTC".into(),
        oca_group: String::new(),
        oca_type: 0,
        account: "DU1234567".into(),
        order_ref: "ql:test1234:1".into(),
        transmit: true,
        parent_id: 0,
        outside_rth: false,
        display_size: 0,
    };
    let fields = encode_place_order_fields(176, &contract, &order);
    // Exact v176 non-BAG PLACE_ORDER field count verified against ib_async/client.py: 115 fields!
    assert_eq!(fields.len(), 115);
    assert_eq!(fields[0], "3");
    assert_eq!(fields[1], "101");
    assert_eq!(fields[3], "AAPL");
    assert_eq!(fields[4], "STK");
    assert_eq!(fields[16], "BUY");
    assert_eq!(fields[17], "25");
    assert_eq!(fields[18], "LMT");
    assert_eq!(fields[19], "220.5");
    assert_eq!(fields[23], "DU1234567");
    assert_eq!(fields[26], "ql:test1234:1");
    assert_eq!(fields[27], "1"); // transmit = True
}

#[tokio::test]
async fn ibkr_safety_locks_reject_misconfigured_live_and_paper_accounts() {
    // 1. Live mode disarmed -> rejected pre-connect
    let mut disarmed_live = IbkrConfig {
        mode: IbkrTradingMode::Live,
        port: 7496,
        expected_account: "U1234567".into(),
        arm_live_trading: false,
        ..IbkrConfig::default()
    };
    assert!(validate_pre_connect_safety(&disarmed_live)
        .unwrap_err()
        .to_string()
        .contains("disarmed"));

    // 2. Live mode armed on standard Paper port 7497 -> rejected pre-connect
    disarmed_live.arm_live_trading = true;
    disarmed_live.port = 7497;
    assert!(validate_pre_connect_safety(&disarmed_live)
        .unwrap_err()
        .to_string()
        .contains("Paper port 7497"));

    // 3. Live mode armed with DU* paper account -> rejected pre-connect
    disarmed_live.port = 7496;
    disarmed_live.expected_account = "DU7654321".into();
    assert!(validate_pre_connect_safety(&disarmed_live)
        .unwrap_err()
        .to_string()
        .contains("refuses paper account"));

    // 4. Paper mode targeting standard Live port 7496 -> rejected pre-connect
    let bad_paper = IbkrConfig {
        mode: IbkrTradingMode::Paper,
        port: 7496,
        ..IbkrConfig::default()
    };
    assert!(validate_pre_connect_safety(&bad_paper)
        .unwrap_err()
        .to_string()
        .contains("Live port 7496"));

    // 5. Post-handshake guard: Live session sees DU* paper account from Gateway -> immediately disconnects!
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock, "DU9999999", 100).await;
    });
    let live_cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port,
        mode: IbkrTradingMode::Live,
        expected_account: "U8888888".into(),
        arm_live_trading: true,
        ..IbkrConfig::default()
    };
    let err = IbkrSocket::connect_and_handshake(&live_cfg, Duration::from_secs(3))
        .await
        .err()
        .expect("Live session must reject DU* paper gateway");
    assert!(err.to_string().contains("detected paper account"));

    // 6. Post-handshake guard: Paper session sees live U* account from Gateway -> immediately disconnects!
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port2 = listener2.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut sock, _) = listener2.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock, "U8888888", 100).await;
    });
    let paper_cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port: port2,
        mode: IbkrTradingMode::Paper,
        ..IbkrConfig::default()
    };
    let err2 = IbkrSocket::connect_and_handshake(&paper_cfg, Duration::from_secs(3))
        .await
        .err()
        .expect("Paper session must reject non-DU* live gateway");
    assert!(err2.to_string().contains("non-paper live account"));
}

#[tokio::test]
async fn ibkr_wire_handshake_account_probe_and_historical_bars_work() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    tokio::spawn(async move {
        // Connection 1: check_ibkr_connection
        let (mut sock, _) = listener.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock, "DU1234567", 500).await;

        while let Some(frame) = mock_read_frame(&mut sock).await {
            match frame.first().map(|s| s.as_str()) {
                Some("5") => {
                    // REQ_OPEN_ORDERS -> send OPEN_ORDER_END (53)
                    mock_write_frame(&mut sock, &["53", "1"]).await;
                }
                Some("61") => {
                    // REQ_POSITIONS -> send POSITION (61) + POSITION_END (62)
                    mock_write_frame(
                        &mut sock,
                        &[
                            "61",
                            "3",
                            "DU1234567",
                            "265598",
                            "AAPL",
                            "STK",
                            "",
                            "0.0",
                            "",
                            "",
                            "SMART",
                            "USD",
                            "AAPL",
                            "NMS",
                            "50",
                            "210.25",
                        ],
                    )
                    .await;
                    mock_write_frame(&mut sock, &["62", "1"]).await;
                }
                Some("6") => {
                    if frame.get(2).map(|s| s.as_str()) == Some("1") {
                        mock_write_frame(
                            &mut sock,
                            &["6", "2", "NetLiquidation", "254320.75", "USD", "DU1234567"],
                        )
                        .await;
                        mock_write_frame(
                            &mut sock,
                            &["6", "2", "TotalCashValue", "149200.50", "USD", "DU1234567"],
                        )
                        .await;
                        mock_write_frame(
                            &mut sock,
                            &["6", "2", "BuyingPower", "596802.00", "USD", "DU1234567"],
                        )
                        .await;
                        mock_write_frame(&mut sock, &["54", "1", "DU1234567"]).await;
                    } else {
                        break;
                    }
                }
                _ => {}
            }
        }

        // Connection 2: fetch_ibkr_historical_bars
        let (mut sock2, _) = listener.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock2, "DU1234567", 510).await;
        if let Some(frame) = mock_read_frame(&mut sock2).await {
            assert_eq!(frame[0], "20"); // REQ_HISTORICAL_DATA
            let req_id = &frame[1];
            mock_write_frame(
                &mut sock2,
                &[
                    "17",
                    req_id,
                    "20261218 09:30:00",
                    "20261220 16:00:00",
                    "3",
                    "1734600000",
                    "220.0",
                    "222.5",
                    "219.5",
                    "221.8",
                    "14500",
                    "221.1",
                    "120",
                    "1734603600",
                    "221.8",
                    "224.0",
                    "221.2",
                    "223.4",
                    "18200",
                    "222.9",
                    "154",
                    "1734607200",
                    "223.4",
                    "225.1",
                    "222.9",
                    "224.9",
                    "21000",
                    "224.2",
                    "180",
                ],
            )
            .await;
        }
    });

    let cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port,
        client_id: 19,
        mode: IbkrTradingMode::Paper,
        ..IbkrConfig::default()
    };

    let probe = check_ibkr_connection(&cfg).await.unwrap();
    assert!(probe.connected);
    assert_eq!(probe.server_version, 176);
    assert_eq!(probe.verified_account, "DU1234567");
    assert_eq!(probe.next_valid_order_id, 500);
    assert_eq!(probe.net_liquidation, Some(254_320.75));
    assert_eq!(probe.total_cash, Some(149_200.50));
    assert_eq!(probe.positions.len(), 1);
    assert_eq!(probe.positions[0].symbol, "AAPL");
    assert_eq!(probe.positions[0].quantity, 50.0);

    let bars = fetch_ibkr_historical_bars(
        &cfg,
        &IbkrHistoricalRequest {
            symbol: "AAPL".into(),
            duration_str: "3 D".into(),
            bar_size: "1 hour".into(),
            what_to_show: "TRADES".into(),
            use_rth: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(bars.len(), 3);
    assert_eq!(bars[0].symbol, "AAPL");
    assert!((bars[2].close - 224.9).abs() < 1e-6);
}

#[tokio::test]
async fn ibkr_live_execution_session_streams_ticks_routes_orders_enforces_risk_and_kill_switch() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let placed_orders: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let cancelled_ids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let placed_clone = placed_orders.clone();
    let cancel_clone = cancelled_ids.clone();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock, "DU7777777", 700).await;

        while let Some(frame) = mock_read_frame(&mut sock).await {
            match frame.first().map(|s| s.as_str()) {
                Some("1") => {
                    // REQ_MKT_DATA -> stream Bid / Ask / Last ticks for reqId = 1001
                    let req_id = frame[2].clone();
                    mock_write_frame(&mut sock, &["1", "6", &req_id, "1", "225.00", "100", "0"])
                        .await;
                    mock_write_frame(&mut sock, &["1", "6", &req_id, "2", "225.10", "100", "0"])
                        .await;
                    mock_write_frame(&mut sock, &["1", "6", &req_id, "4", "225.05", "25", "0"])
                        .await;
                }
                Some("5") => {
                    mock_write_frame(&mut sock, &["53", "1"]).await;
                }
                Some("61") => {
                    mock_write_frame(&mut sock, &["62", "1"]).await;
                }
                Some("6") => {
                    if frame.get(2).map(|s| s.as_str()) == Some("1") {
                        mock_write_frame(
                            &mut sock,
                            &["6", "2", "TotalCashValue", "100000.00", "USD", "DU7777777"],
                        )
                        .await;
                        mock_write_frame(&mut sock, &["54", "1", "DU7777777"]).await;
                    }
                }
                Some("3") => {
                    // PLACE_ORDER received from QuantLab!
                    placed_clone.lock().await.push(frame.clone());
                    let ord_id = frame[1].clone();
                    let sym = frame[3].clone();
                    let action = frame[16].clone();
                    let qty = frame[17].clone();
                    let ord_type = frame[18].clone();
                    let ord_ref = frame[26].clone();

                    if ord_type == "MKT" {
                        let exec_side = if action == "SELL" { "SLD" } else { "BOT" };
                        let exec_id = format!("exec-{ord_id}");
                        mock_write_frame(
                            &mut sock,
                            &[
                                "3", &ord_id, "Filled", &qty, "0", "225.10", "9001", "0", "225.10",
                                "17", "", "0",
                            ],
                        )
                        .await;
                        mock_write_frame(
                            &mut sock,
                            &[
                                "11",
                                "1",
                                &ord_id,
                                "265598",
                                &sym,
                                "STK",
                                "",
                                "0.0",
                                "",
                                "",
                                "SMART",
                                "USD",
                                &sym,
                                "NMS",
                                &exec_id,
                                "20261220 09:31:00",
                                "DU7777777",
                                "SMART",
                                exec_side,
                                &qty,
                                "225.10",
                                "9001",
                                "17",
                                "0",
                                &qty,
                                "225.10",
                                &ord_ref,
                                "",
                                "0",
                                "",
                                "1",
                            ],
                        )
                        .await;
                        mock_write_frame(
                            &mut sock,
                            &["59", "1", &exec_id, "1.25", "USD", "0.0", "0.0", "0"],
                        )
                        .await;
                    } else {
                        // Limit order stays resting ("Submitted") until cancelled
                        mock_write_frame(
                            &mut sock,
                            &[
                                "3",
                                &ord_id,
                                "Submitted",
                                "0",
                                &qty,
                                "0",
                                "9002",
                                "0",
                                "0",
                                "17",
                                "",
                                "0",
                            ],
                        )
                        .await;
                    }
                }
                Some("4") => {
                    // CANCEL_ORDER
                    let cancel_id = frame[2].clone();
                    cancel_clone.lock().await.push(cancel_id.clone());
                    mock_write_frame(
                        &mut sock,
                        &[
                            "3",
                            &cancel_id,
                            "Cancelled",
                            "0",
                            "0",
                            "0",
                            "9002",
                            "0",
                            "0",
                            "17",
                            "",
                            "0",
                        ],
                    )
                    .await;
                }
                _ => {}
            }
        }
    });

    // Create a dynamic Rhai strategy that buys 10 shares of AAPL when price > 220
    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj_name = format!("test-ibkr-live-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    let proj = store
        .create_project(&proj_name, "ibkr e2e test", StrategyLanguage::Rhai, None)
        .unwrap();
    let script = r#"
        fn initialize(ctx) {
            ctx.state_set("fired", 0);
        }
        fn on_tick(ctx, tick) {
            if ctx.state_int("fired", 0) == 0 && tick.price > 220.0 {
                ctx.state_set("fired", 1);
                ctx.market_order("AAPL", 10.0);
            }
        }
    "#;
    store.write_file(&proj.id, "main.rhai", script).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root().join("runtime");

    let manager = PaperEngineManager::new();
    let mut risk = RiskConfig::default();
    risk.max_order_qty = 500.0;

    let snap = manager
        .deploy(
            proj.clone(),
            proj_dir,
            runtime_dir,
            PaperDeployRequest {
                project_id: proj.id.clone(),
                symbol: "AAPL".into(),
                execution_venue: ExecutionVenue::IbkrPaper,
                feed_source: MarketFeedSource::IbkrTws,
                resolution: Some(quantlab_core::Resolution::Tick),
                tick_interval_ms: 50,
                start_price: 225.0,
                parameters: HashMap::new(),
                execution: ExecutionConfig::default(),
                risk: Some(risk),
                ibkr: IbkrConfig {
                    host: "127.0.0.1".into(),
                    port,
                    client_id: 17,
                    mode: IbkrTradingMode::Paper,
                    ..IbkrConfig::default()
                },
                credential_profile: None,
                arm_live_trading: false,
                broker_endpoint_override: None,
                ws_endpoint_override: None,
                extra_venues: Vec::new(),
                ..Default::default()
            },
            HashMap::new(),
        )
        .await
        .unwrap();

    assert!(snap.broker_connected);
    assert_eq!(snap.broker_account.as_deref(), Some("DU7777777"));

    // Wait briefly for tick -> Rhai strategy -> PLACE_ORDER(700) -> Filled + Exec + Commission
    let mut filled_ok = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let cur = manager.get(&snap.id).unwrap();
        if cur.recent_fills.len() == 1
            && (cur.recent_fills[0].fee - 1.25).abs() < 1e-6
            && cur
                .portfolio
                .positions
                .get("AAPL")
                .map(|p| (p.quantity - 10.0).abs() < 1e-6)
                .unwrap_or(false)
        {
            filled_ok = true;
            break;
        }
    }
    assert!(
        filled_ok,
        "Expected IBKR strategy market order fill + commission sync"
    );

    // Submit an oversized manual order (qty = 10_000 > max_order_qty = 500) -> RiskGate must block BEFORE socket!
    manager
        .submit_manual_order(
            &snap.id,
            ManualOrderRequest {
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                order_type: OrderType::Market,
                quantity: 10_000.0,
                limit_price: None,
                stop_price: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                extended_hours: false,
                time_in_force: Default::default(),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        placed_orders.lock().await.len(),
        1,
        "Oversized order must be blocked by Pre-Trade RiskGate before reaching IBKR TCP socket"
    );
    let cur_after_rej = manager.get(&snap.id).unwrap();
    assert!(cur_after_rej
        .recent_orders
        .iter()
        .any(|o| o.status == OrderStatus::RiskRejected));

    // Submit a valid resting Limit order (BUY 5 AAPL @ 215.00) -> ibOrderId = 701
    manager
        .submit_manual_order(
            &snap.id,
            ManualOrderRequest {
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                order_type: OrderType::Limit,
                quantity: 5.0,
                limit_price: Some(215.0),
                stop_price: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                extended_hours: false,
                time_in_force: Default::default(),
            },
        )
        .await
        .unwrap();

    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if manager.get(&snap.id).unwrap().open_orders.len() == 1 {
            break;
        }
    }
    assert_eq!(manager.get(&snap.id).unwrap().open_orders.len(), 1);

    // Trigger Emergency Kill Switch -> cancels resting Limit order 701 AND sends SELL 10 AAPL MKT flatten order 702!
    manager.set_kill_switch(&snap.id, true).await.unwrap();

    let mut flattened_ok = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let cur = manager.get(&snap.id).unwrap();
        if cur.kill_switch_active
            && cur.open_orders.is_empty()
            && !cur.portfolio.positions.contains_key("AAPL")
        {
            flattened_ok = true;
            break;
        }
    }
    assert!(
        flattened_ok,
        "Expected Emergency Kill Switch to cancel resting IBKR order and flatten open AAPL position"
    );
    assert!(cancelled_ids.lock().await.contains(&"701".to_string()));
    assert_eq!(placed_orders.lock().await.len(), 3); // 700 (strategy buy), 701 (manual limit), 702 (kill-switch flatten sell)

    manager.stop(&snap.id).await.unwrap();
    let _ = store.delete_project(&proj.id);
}

#[tokio::test]
async fn python_qcalgorithm_runs_cleanly_on_ibkr_live_ticks_without_attribute_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock, "DU5555555", 800).await;

        while let Some(frame) = mock_read_frame(&mut sock).await {
            if frame.first().map(|s| s.as_str()) == Some("1") {
                let req_id = frame[2].clone();
                for i in 0..25 {
                    let px = format!("{:.2}", 220.0 + (i as f64) * 0.5);
                    mock_write_frame(&mut sock, &["1", "6", &req_id, "4", &px, "10", "0"]).await;
                }
            }
        }
    });

    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj = store.get_project("bollinger_breakout_python").unwrap();
    let proj_dir = store.project_dir("bollinger_breakout_python").unwrap();
    let runtime_dir = repo_root().join("runtime");

    let manager = PaperEngineManager::new();
    let snap = manager
        .deploy(
            proj.clone(),
            proj_dir,
            runtime_dir,
            PaperDeployRequest {
                project_id: proj.id,
                symbol: "AAPL".into(),
                execution_venue: ExecutionVenue::IbkrPaper,
                feed_source: MarketFeedSource::IbkrTws,
                resolution: None,
                tick_interval_ms: 50,
                start_price: 220.0,
                parameters: HashMap::new(),
                execution: ExecutionConfig::default(),
                risk: Some(RiskConfig::default()),
                ibkr: IbkrConfig {
                    host: "127.0.0.1".into(),
                    port,
                    client_id: 21,
                    mode: IbkrTradingMode::Paper,
                    ..IbkrConfig::default()
                },
                credential_profile: None,
                arm_live_trading: false,
                broker_endpoint_override: None,
                ws_endpoint_override: None,
                extra_venues: Vec::new(),
                ..Default::default()
            },
            HashMap::new(),
        )
        .await
        .unwrap();

    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if manager.get(&snap.id).unwrap().ticks_processed >= 25 {
            break;
        }
    }
    let final_snap = manager.get(&snap.id).unwrap();
    assert_eq!(final_snap.ticks_processed, 25);
    assert!(
        !final_snap.logs.iter().any(|l| l.level == "ERROR"),
        "Expected 0 Python runtime errors on IBKR TickData stream, got: {:?}",
        final_snap.logs
    );
    manager.stop(&snap.id).await.unwrap();
}

#[tokio::test]
async fn ibkr_auto_reconnects_reconciles_missed_executions_idempotently_and_persists_object_store()
{
    use quantlab_core::Resolution;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_srv = conn_count.clone();
    let req_exec_count = Arc::new(AtomicUsize::new(0));
    let req_exec_count_srv = req_exec_count.clone();

    tokio::spawn(async move {
        // --- Connection 1: stream tick, accept BUY order, send partial fill exec-900-a, then abruptly disconnect ---
        {
            let (mut sock, _) = listener.accept().await.unwrap();
            conn_count_srv.fetch_add(1, Ordering::SeqCst);
            mock_accept_v100_handshake(&mut sock, "DU8881111", 900).await;
            let mut sent_tick = false;

            while let Some(frame) = mock_read_frame(&mut sock).await {
                match frame.first().map(|s| s.as_str()) {
                    Some("1") if !sent_tick => {
                        sent_tick = true;
                        let req_id = frame[2].clone();
                        mock_write_frame(&mut sock, &["1", "6", &req_id, "4", "200.00", "10", "0"])
                            .await;
                    }
                    Some("7") => {
                        req_exec_count_srv.fetch_add(1, Ordering::SeqCst);
                        mock_write_frame(&mut sock, &["55", "1", &frame[2]]).await;
                    }
                    Some("3") => {
                        // PLACE_ORDER received -> send partial fill exec-900-a (4 shares), then drop socket!
                        let order_id = frame[1].clone();
                        let sym = frame[3].clone();
                        let order_ref = frame[26].clone();
                        mock_write_frame(
                            &mut sock,
                            &[
                                "11",
                                "9001",
                                &order_id,
                                "265598",
                                &sym,
                                "STK",
                                "",
                                "0",
                                "",
                                "",
                                "SMART",
                                "USD",
                                &sym,
                                "NMS",
                                "exec-900-a",
                                "20261220 10:00:01",
                                "DU8881111",
                                "NASDAQ",
                                "BOT",
                                "4",
                                "200.00",
                                "5551",
                                "22",
                                "0",
                                "4",
                                "200.00",
                                &order_ref,
                            ],
                        )
                        .await;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        break; // Simulate sudden TWS disconnect / Gateway daily restart!
                    }
                    _ => {}
                }
            }
            drop(sock);
        }

        // --- Connection 2: auto-reconnects, re-subscribes, requests executions -> replay duplicate + missed fill ---
        {
            let (mut sock, _) = listener.accept().await.unwrap();
            conn_count_srv.fetch_add(1, Ordering::SeqCst);
            mock_accept_v100_handshake(&mut sock, "DU8881111", 905).await;

            while let Some(frame) = mock_read_frame(&mut sock).await {
                match frame.first().map(|s| s.as_str()) {
                    Some("1") => {
                        // Post-reconnect market data tick
                        let req_id = frame[2].clone();
                        mock_write_frame(&mut sock, &["1", "6", &req_id, "4", "205.00", "10", "0"])
                            .await;
                    }
                    Some("7") => {
                        // REQ_EXECUTIONS reconciliation: send BOTH duplicate exec-900-a AND missed exec-900-b (6 shares)
                        req_exec_count_srv.fetch_add(1, Ordering::SeqCst);
                        let req_id = frame[2].clone();
                        mock_write_frame(
                            &mut sock,
                            &[
                                "11",
                                &req_id,
                                "900",
                                "265598",
                                "AAPL",
                                "STK",
                                "",
                                "0",
                                "",
                                "",
                                "SMART",
                                "USD",
                                "AAPL",
                                "NMS",
                                "exec-900-a",
                                "20261220 10:00:01",
                                "DU8881111",
                                "NASDAQ",
                                "BOT",
                                "4",
                                "200.00",
                                "5551",
                                "22",
                                "0",
                                "4",
                                "200.00",
                                "ql:reconn:1",
                            ],
                        )
                        .await;
                        mock_write_frame(
                            &mut sock,
                            &[
                                "11",
                                &req_id,
                                "900",
                                "265598",
                                "AAPL",
                                "STK",
                                "",
                                "0",
                                "",
                                "",
                                "SMART",
                                "USD",
                                "AAPL",
                                "NMS",
                                "exec-900-b",
                                "20261220 10:00:05",
                                "DU8881111",
                                "NASDAQ",
                                "BOT",
                                "6",
                                "201.00",
                                "5551",
                                "22",
                                "0",
                                "10",
                                "200.60",
                                "ql:reconn:1",
                            ],
                        )
                        .await;
                        mock_write_frame(&mut sock, &["55", "1", &req_id]).await;
                    }
                    _ => {}
                }
            }
        }
    });

    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj = store
        .create_project(
            &format!("ibkr_reconnect_test_{}", uuid::Uuid::new_v4().simple()),
            "Test IBKR auto-reconnect & live ObjectStore persistence",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    let script = r#"
fn initialize(ctx) {
    ctx.store_set("boot_flag", "1");
}
fn on_tick(ctx, tick) {
    ctx.store_set("last_tick_px", "" + tick.price);
    if ctx.store_get("ordered") != "1" {
        ctx.store_set("ordered", "1");
        ctx.market_order(tick.symbol, 10.0);
    }
}
"#;
    store.write_file(&proj.id, "main.rhai", script).unwrap();
    let proj_reloaded = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root().join("runtime");

    let persisted_store: Arc<parking_lot::Mutex<HashMap<String, String>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));
    let persisted_clone = persisted_store.clone();
    let manager = PaperEngineManager::new().with_object_store_sink(Arc::new(move |k, v| {
        persisted_clone.lock().insert(k.to_string(), v.to_string());
    }));

    let snap = manager
        .deploy(
            proj_reloaded,
            proj_dir,
            runtime_dir,
            PaperDeployRequest {
                project_id: proj.id.clone(),
                symbol: "AAPL".into(),
                execution_venue: ExecutionVenue::IbkrPaper,
                feed_source: MarketFeedSource::IbkrTws,
                resolution: Some(Resolution::Tick),
                tick_interval_ms: 50,
                start_price: 200.0,
                parameters: HashMap::new(),
                execution: ExecutionConfig::default(),
                risk: Some(RiskConfig::default()),
                ibkr: IbkrConfig {
                    host: "127.0.0.1".into(),
                    port,
                    client_id: 22,
                    mode: IbkrTradingMode::Paper,
                    auto_reconnect: true,
                    reconnect_initial_backoff_ms: 40,
                    reconnect_max_backoff_ms: 120,
                    reconnect_max_window_secs: 10,
                    ..IbkrConfig::default()
                },
                credential_profile: None,
                arm_live_trading: false,
                broker_endpoint_override: None,
                ws_endpoint_override: None,
                extra_venues: Vec::new(),
                ..Default::default()
            },
            HashMap::new(),
        )
        .await
        .unwrap();

    let mut recovered = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let cur = manager.get(&snap.id).unwrap();
        if conn_count.load(Ordering::SeqCst) >= 2
            && cur.broker_connected
            && cur.ticks_processed >= 2
            && cur.recent_fills.len() == 2
        {
            recovered = true;
            break;
        }
    }
    assert!(
        recovered,
        "Expected IBKR session to auto-reconnect, re-subscribe ticks, and idempotently recover missed execution. state={:?}",
        manager.get(&snap.id).unwrap().logs
    );

    let final_snap = manager.get(&snap.id).unwrap();
    assert_eq!(conn_count.load(Ordering::SeqCst), 2);
    assert!(req_exec_count.load(Ordering::SeqCst) >= 2);
    assert_eq!(
        final_snap.recent_fills.len(),
        2,
        "Duplicate exec-900-a must be ignored while missed exec-900-b is applied once"
    );
    let aapl_qty = final_snap
        .portfolio
        .positions
        .get("AAPL")
        .map(|p| p.quantity)
        .unwrap_or(0.0);
    assert!(
        (aapl_qty - 10.0).abs() < 1e-6,
        "Expected exact reconciled AAPL position of 10.0 (4 + 6), got {aapl_qty}"
    );
    assert!(
        final_snap.recent_orders.iter().any(|o| o.id == "ib-900"
            && o.status == OrderStatus::Filled
            && (o.filled_qty - 10.0).abs() < 1e-6),
        "Order ib-900 must be reconciled to Filled (10/10) via recovered ExecutionData"
    );

    // Verify real-time ObjectStore persistence sink received both init and tick StoreSet keys!
    {
        let saved = persisted_store.lock();
        assert_eq!(saved.get("boot_flag").map(|s| s.as_str()), Some("1"));
        assert_eq!(saved.get("ordered").map(|s| s.as_str()), Some("1"));
        assert!(
            saved.contains_key("last_tick_px"),
            "Live StoreSet mutations must be persisted via ObjectStorePersistFn sink"
        );
    }

    manager.stop(&snap.id).await.unwrap();
    let _ = store.delete_project(&proj.id);
}

#[tokio::test]
async fn v310_ibkr_multi_sleeve_meta_portfolio_e2e() {
    use quantlab_engine::{AllocationMode, MetaPortfolioComponent, MetaPortfolioSpec};
    use std::sync::atomic::{AtomicBool, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mkt_data_symbols = Arc::new(Mutex::new(Vec::<String>::new()));
    let placed_orders = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let done_flag = Arc::new(AtomicBool::new(false));
    let mkt_bg = mkt_data_symbols.clone();
    let ord_bg = placed_orders.clone();
    let done_bg = done_flag.clone();

    tokio::spawn(async move {
        while !done_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
                .await
                .unwrap_or(Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "timeout",
                )))
            else {
                break;
            };
            let mkt_conn = mkt_bg.clone();
            let ord_conn = ord_bg.clone();
            tokio::spawn(async move {
                mock_accept_v100_handshake(&mut s, "DU7654321", 500).await;
                let mut sent_ticks = false;
                while let Some(frame) = mock_read_frame(&mut s).await {
                    match frame.first().map(String::as_str) {
                        // REQ_MKT_DATA (msg id 1): field 2 = req_id, field 4 = symbol
                        Some("1") => {
                            if let Some(sym) = frame.get(4) {
                                let req_id = frame.get(2).cloned().unwrap_or_default();
                                mkt_conn.lock().await.push(sym.clone());
                                // Emit last tick price (tickType=4) immediately for this symbol
                                let px = if sym == "AAPL" { "200.0" } else { "400.0" };
                                mock_write_frame(&mut s, &["1", "6", &req_id, "4", px, "1", "0"])
                                    .await;
                                sent_ticks = true;
                            }
                        }
                        // PLACE_ORDER (msg id 3): field 3 = symbol, field 17 = qty
                        Some("3") => {
                            let sym = frame.get(3).cloned().unwrap_or_default();
                            let qty = frame.get(17).cloned().unwrap_or_default();
                            ord_conn.lock().await.push((sym, qty));
                        }
                        Some("5") => {
                            mock_write_frame(&mut s, &["53", "1"]).await;
                        }
                        Some("6") => {
                            if frame.get(2).map(String::as_str) == Some("1") {
                                mock_write_frame(
                                    &mut s,
                                    &["6", "2", "TotalCashValue", "100000.00", "USD", "DU7654321"],
                                )
                                .await;
                                mock_write_frame(
                                    &mut s,
                                    &["6", "2", "NetLiquidation", "100000.00", "USD", "DU7654321"],
                                )
                                .await;
                                mock_write_frame(&mut s, &["54", "1", "DU7654321"]).await;
                            }
                        }
                        Some("61") => {
                            mock_write_frame(&mut s, &["62", "1"]).await;
                        }
                        _ => {
                            if sent_ticks {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }
                    }
                }
            });
        }
    });

    let root = repo_root();
    let tmp_ws = std::env::temp_dir().join(format!("ql_v310_ibkr_meta_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&root, &tmp_ws).unwrap();
    let p_aapl = store
        .create_project("IBKR Sleeve AAPL", "sleeve 1", StrategyLanguage::Rhai, None)
        .unwrap();
    let mut pa_manifest = p_aapl.manifest.clone();
    pa_manifest.resolution = quantlab_core::Resolution::Tick;
    store.update_manifest(&p_aapl.id, pa_manifest).unwrap();
    store
        .write_file(
            &p_aapl.id,
            "main.rhai",
            r#"
                fn initialize(ctx) { ctx.state_set("sent", "0"); }
                fn on_tick(ctx, tick) {
                    if tick.symbol == "AAPL" && ctx.state_str("sent") == "0" {
                        ctx.state_set("sent", "1");
                        ctx.market_order("AAPL", 10.0);
                    }
                }
            "#,
        )
        .unwrap();
    let p_msft = store
        .create_project("IBKR Sleeve MSFT", "sleeve 2", StrategyLanguage::Rhai, None)
        .unwrap();
    let mut pm_manifest = p_msft.manifest.clone();
    pm_manifest.resolution = quantlab_core::Resolution::Tick;
    store.update_manifest(&p_msft.id, pm_manifest).unwrap();
    store
        .write_file(
            &p_msft.id,
            "main.rhai",
            r#"
                fn initialize(ctx) { ctx.state_set("sent", "0"); }
                fn on_tick(ctx, tick) {
                    if tick.symbol == "MSFT" && ctx.state_str("sent") == "0" {
                        ctx.state_set("sent", "1");
                        ctx.market_order("MSFT", 20.0);
                    }
                }
            "#,
        )
        .unwrap();

    let pa = store.get_project(&p_aapl.id).unwrap();
    let pa_dir = store.project_dir(&p_aapl.id).unwrap();
    let pm = store.get_project(&p_msft.id).unwrap();
    let pm_dir = store.project_dir(&p_msft.id).unwrap();

    let mgr = PaperEngineManager::new().with_reconcile_interval(Duration::from_secs(60));
    let mut ibkr_cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port,
        mode: IbkrTradingMode::Paper,
        expected_account: "DU7654321".into(),
        ..Default::default()
    };

    // 1. Disarmed IbkrLive on Meta-Portfolio must be rejected by safety locks
    let mut live_spec = MetaPortfolioSpec {
        id: "meta-ibkr-live-disarmed".into(),
        name: "Disarmed Live IBKR".into(),
        mode: AllocationMode::EqualWeight,
        initial_capital: 100_000.0,
        rebalance_every_steps: 0,
        rebalance_cost_bps: 0.0,
        components: vec![MetaPortfolioComponent {
            project_id: pa.id.clone(),
            project_name: pa.manifest.name.clone(),
            symbol: "AAPL".into(),
            weight: 0.5,
            parameters: HashMap::new(),
        }],
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        execution_venue: ExecutionVenue::IbkrLive,
        feed_source: MarketFeedSource::IbkrTws,
        credential_profile: None,
        arm_live_trading: false,
        broker_endpoint_override: None,
        ws_endpoint_override: None,
        ibkr: IbkrConfig {
            host: "127.0.0.1".into(),
            port: 7496,
            mode: IbkrTradingMode::Live,
            expected_account: "U9999999".into(),
            arm_live_trading: false,
            ..Default::default()
        },
        created_at: chrono::Utc::now().to_rfc3339(),
        ..Default::default()
    };
    assert!(
        mgr.deploy_meta_portfolio(
            live_spec.clone(),
            vec![(pa.clone(), pa_dir.clone())],
            root.join("runtime"),
            HashMap::new(),
            RiskConfig::default(),
        )
        .await
        .is_err(),
        "Disarmed IbkrLive Meta-Portfolio must be rejected"
    );

    // 2. Armed IbkrPaper 2-sleeve Meta-Portfolio subscribes to both AAPL & MSFT and routes weight-scaled orders
    ibkr_cfg.port = port;
    live_spec.id = "meta-ibkr-paper-2sleeve".into();
    live_spec.name = "IBKR Dual Sleeve".into();
    live_spec.execution_venue = ExecutionVenue::IbkrPaper;
    live_spec.ibkr = ibkr_cfg;
    live_spec.components = vec![
        MetaPortfolioComponent {
            project_id: pa.id.clone(),
            project_name: pa.manifest.name.clone(),
            symbol: "AAPL".into(),
            weight: 0.6,
            parameters: HashMap::new(),
        },
        MetaPortfolioComponent {
            project_id: pm.id.clone(),
            project_name: pm.manifest.name.clone(),
            symbol: "MSFT".into(),
            weight: 0.4,
            parameters: HashMap::new(),
        },
    ];

    let snap = mgr
        .deploy_meta_portfolio(
            live_spec,
            vec![(pa, pa_dir), (pm, pm_dir)],
            root.join("runtime"),
            HashMap::new(),
            RiskConfig::default(),
        )
        .await
        .unwrap();
    assert!(snap.broker_connected);
    assert_eq!(snap.broker_account.as_deref(), Some("DU7654321"));

    let mut got_both_orders = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if placed_orders.lock().await.len() >= 2 {
            got_both_orders = true;
            break;
        }
    }
    let subs = mkt_data_symbols.lock().await.clone();
    assert!(
        subs.contains(&"AAPL".to_string()) && subs.contains(&"MSFT".to_string()),
        "Expected multi-symbol req_mkt_data for AAPL and MSFT, got {subs:?}"
    );
    let ords = placed_orders.lock().await.clone();
    assert!(
        got_both_orders,
        "Expected both IBKR sleeves to place weight-scaled orders, got {ords:?}"
    );
    assert!(
        ords.iter().any(|(s, q)| s == "AAPL" && q.starts_with('6')),
        "Expected AAPL order scaled by 0.6 (10 -> 6), got {ords:?}"
    );
    assert!(
        ords.iter().any(|(s, q)| s == "MSFT" && q.starts_with('8')),
        "Expected MSFT order scaled by 0.4 (20 -> 8), got {ords:?}"
    );

    done_flag.store(true, Ordering::Relaxed);
    let _ = mgr.stop(&snap.id).await;
    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[tokio::test]
async fn v320_ibkr_bag_combo_wire_encoding_e2e() {
    use quantlab_core::{ComboLeg, ComboOrderRequest, ComboStrategyKind, OrderSide};
    use quantlab_engine::brokers::{BrokerAdapter, IbkrTwsAdapter};
    use quantlab_engine::ibkr::{ExecutionVenue, IbkrConfig, IbkrTradingMode};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<String>>::new()));
    let captured_srv = captured.clone();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock, "DU1112223", 500).await;
        while let Some(frame) = mock_read_frame(&mut sock).await {
            if frame.first().map(|s| s.as_str()) == Some("3") {
                captured_srv.lock().await.push(frame);
                break;
            }
        }
    });

    let cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port,
        client_id: 92,
        mode: IbkrTradingMode::Paper,
        expected_account: "DU1112223".into(),
        currency: "USD".into(),
        ..Default::default()
    };
    let mut adapter = IbkrTwsAdapter::new(ExecutionVenue::IbkrPaper, cfg);
    adapter.connect().await.expect("connect mock TWS");

    let combo = ComboOrderRequest {
        combo_id: Some("ic-bag-1".into()),
        kind: ComboStrategyKind::Vertical,
        underlying: "SPY".into(),
        quantity: 2.0,
        legs: vec![
            ComboLeg {
                symbol: "SPY-20261218-485-P".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: Some(700101),
            },
            ComboLeg {
                symbol: "SPY-20261218-480-P".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: Some(700102),
            },
        ],
        net_limit_price: Some(-1.25),
        venue: None,
        tag: "bag-test".into(),
    };
    let (orders, warnings) = adapter.submit_combo(&combo, 500.0).await.unwrap();
    assert_eq!(orders.len(), 1);
    assert!(orders[0].id.starts_with("ib-bag-"));
    assert!(warnings.is_empty(), "Unexpected BAG warnings: {warnings:?}");

    tokio::time::sleep(Duration::from_millis(50)).await;
    let frames = captured.lock().await;
    assert_eq!(frames.len(), 1);
    let f = &frames[0];
    assert_eq!(f[0], "3"); // PLACE_ORDER
    assert_eq!(f[3], "SPY");
    assert_eq!(f[4], "BAG");
    // Verify comboLegsCount = "2" and both conIds/actions are encoded in wire frame
    assert!(f.contains(&"700101".to_string()));
    assert!(f.contains(&"700102".to_string()));
    assert!(f.contains(&"-1.25".to_string()));
    assert!(f.contains(&"SELL".to_string()));
    assert!(f.contains(&"BUY".to_string()));
    let _ = adapter.disconnect().await;
}

#[tokio::test]
async fn v321_ibkr_bag_combo_rejects_missing_con_id_without_wire_frames() {
    use quantlab_core::{ComboLeg, ComboOrderRequest, ComboStrategyKind, OrderSide};
    use quantlab_engine::brokers::{BrokerAdapter, IbkrTwsAdapter};
    use quantlab_engine::ibkr::{ExecutionVenue, IbkrConfig, IbkrTradingMode};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let captured = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<String>>::new()));
    let captured_srv = captured.clone();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        mock_accept_v100_handshake(&mut sock, "DU1112223", 600).await;
        while let Some(frame) = mock_read_frame(&mut sock).await {
            if frame.first().map(|s| s.as_str()) == Some("3") {
                captured_srv.lock().await.push(frame);
            }
        }
    });

    let cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port,
        client_id: 93,
        mode: IbkrTradingMode::Paper,
        expected_account: "DU1112223".into(),
        currency: "USD".into(),
        ..Default::default()
    };
    let mut adapter = IbkrTwsAdapter::new(ExecutionVenue::IbkrPaper, cfg);
    adapter.connect().await.expect("connect mock TWS");

    let combo = ComboOrderRequest {
        combo_id: Some("ic-bag-missing".into()),
        kind: ComboStrategyKind::Vertical,
        underlying: "SPY".into(),
        quantity: 1.0,
        legs: vec![
            ComboLeg {
                symbol: "SPY-20261218-485-P".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: Some(700101),
            },
            ComboLeg {
                symbol: "SPY-20261218-480-P".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
        ],
        net_limit_price: Some(-1.25),
        venue: None,
        tag: "bag-missing-test".into(),
    };
    let err = adapter
        .submit_combo(&combo, 500.0)
        .await
        .expect_err("missing con_id must reject BAG combo");
    assert!(
        err.to_string().contains("missing a verified con_id"),
        "unexpected error: {err}"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        captured.lock().await.is_empty(),
        "expected zero PLACE_ORDER frames when con_id is missing"
    );
    let _ = adapter.disconnect().await;
}
