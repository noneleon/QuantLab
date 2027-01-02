#![allow(clippy::field_reassign_with_default)]
use super::*;
use crate::adapters::MarketFeedSource;
use crate::brokers::{BrokerAdapter, IbkrTwsAdapter};
use crate::exec_algos::ExecAlgoScheduler;
use crate::ibkr::{ExecutionVenue, IbkrConfig, IbkrTradingMode};
use crate::paper::dispatcher::{resolve_venue_symbol, route_broker_order};
use crate::primitives::SessionPrimitives;
use crate::risk::RiskGate;
use quantlab_core::{
    AccountType, AssetClass, Bar, ConsolidatorRegistry, ExecutionConfig, Fill, IndicatorRegistry,
    MicrostructureRegistry, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position,
    Resolution, RiskConfig, StrategyAction, StrategyActionKind, StrategyLanguage,
    SymbolPropertiesRegistry, Tick, TimeInForce,
};
use quantlab_runtime::{RuntimeContextView, StrategyInitContext, StrategyRuntime};
use std::collections::{BTreeMap, HashMap, HashSet};
use uuid::Uuid;

struct CountingRuntime {
    bar_count: usize,
    schedule_hits: Vec<String>,
    tick_count: usize,
}

impl StrategyRuntime for CountingRuntime {
    fn language(&self) -> StrategyLanguage {
        StrategyLanguage::Rhai
    }
    fn initialize(&mut self, _ctx: &mut StrategyInitContext<'_>) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_bar(
        &mut self,
        _bar: &Bar,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.bar_count += 1;
        Ok(Vec::new())
    }
    fn on_tick(
        &mut self,
        _tick: &Tick,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.tick_count += 1;
        Ok(Vec::new())
    }
    fn on_schedule(
        &mut self,
        name: &str,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.schedule_hits.push(name.to_string());
        Ok(Vec::new())
    }
    fn on_order_event(
        &mut self,
        _order: &Order,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
}

#[test]
fn minute_resolution_does_not_feed_indicators_per_tick_and_fires_schedules_on_bars() {
    let mut rt = CountingRuntime {
        bar_count: 0,
        schedule_hits: Vec::new(),
        tick_count: 0,
    };
    let mut indicators = IndicatorRegistry::new();
    let sma_key = indicators.register_sma("AAPL", 2);
    let mut consolidators = ConsolidatorRegistry::new();
    let mut primary_cons = HashMap::new();
    let schedules = vec![(2usize, "rebalance".to_string())];
    let mut primitives = SessionPrimitives::new(None, quantlab_core::ExchangeCalendar::Crypto24x7);
    let mut primary_events = 0usize;
    let last_prices = HashMap::from([("AAPL".to_string(), 100.0)]);
    let object_store = HashMap::new();
    let snap = PortfolioAccountant::new(100_000.0).snapshot(0);
    let micro = MicrostructureRegistry::new();
    let mut logs = Vec::new();

    // Feed 10 ticks all within minute 0 (t = 10s..55s): SMA(2) must NOT become ready, on_bar = 0!
    for i in 0..10 {
        let tick = Tick {
            symbol: "AAPL".into(),
            ts_ns: (10 + i * 5) * 1_000_000_000,
            price: 100.0 + i as f64,
            size: 10.0,
            bid: 100.0,
            ask: 100.1,
            bid_size: 10.0,
            ask_size: 10.0,
        };
        evaluate_strategy_on_tick(
            &mut rt,
            Resolution::Minute,
            &tick,
            &snap,
            &mut indicators,
            &micro,
            &mut consolidators,
            &mut primary_cons,
            &schedules,
            &mut primitives,
            &mut primary_events,
            &last_prices,
            &object_store,
            &mut logs,
        );
    }
    assert_eq!(rt.tick_count, 10);
    assert_eq!(
        rt.bar_count, 0,
        "Minute resolution must not call on_bar mid-minute"
    );
    assert!(
        !indicators.get(&sma_key).unwrap().ready,
        "SMA(2) must not be fed on raw L1 ticks in Minute resolution"
    );

    // Tick at t = 65s closes Minute 0 bar (bar 1, close=109)
    let tick_m1 = Tick {
        symbol: "AAPL".into(),
        ts_ns: 65 * 1_000_000_000,
        price: 111.0,
        size: 10.0,
        bid: 111.0,
        ask: 111.1,
        bid_size: 10.0,
        ask_size: 10.0,
    };
    evaluate_strategy_on_tick(
        &mut rt,
        Resolution::Minute,
        &tick_m1,
        &snap,
        &mut indicators,
        &micro,
        &mut consolidators,
        &mut primary_cons,
        &schedules,
        &mut primitives,
        &mut primary_events,
        &last_prices,
        &object_store,
        &mut logs,
    );
    assert_eq!(rt.bar_count, 1);
    assert!(!indicators.get(&sma_key).unwrap().ready);
    assert!(rt.schedule_hits.is_empty());

    // Tick at t = 125s closes Minute 1 bar (bar 2, close=111) -> SMA(2) ready = (109+111)/2 = 110, schedule fires!
    let tick_m2 = Tick {
        symbol: "AAPL".into(),
        ts_ns: 125 * 1_000_000_000,
        price: 120.0,
        size: 10.0,
        bid: 120.0,
        ask: 120.1,
        bid_size: 10.0,
        ask_size: 10.0,
    };
    evaluate_strategy_on_tick(
        &mut rt,
        Resolution::Minute,
        &tick_m2,
        &snap,
        &mut indicators,
        &micro,
        &mut consolidators,
        &mut primary_cons,
        &schedules,
        &mut primitives,
        &mut primary_events,
        &last_prices,
        &object_store,
        &mut logs,
    );
    assert_eq!(rt.bar_count, 2);
    let sma_val = indicators.get(&sma_key).unwrap();
    assert!(sma_val.ready);
    assert!((sma_val.value - 110.0).abs() < 1e-9);
    assert_eq!(rt.schedule_hits, vec!["rebalance".to_string()]);
}

#[test]
fn unified_reconciler_dedups_fills_and_preserves_order_synthesis() {
    let mut seen_ids = HashSet::new();
    let mut seen_fb = HashSet::new();
    let mut seen_all = HashSet::new();
    let fill = Fill {
        fill_id: "ib-e-exec-1".into(),
        order_id: "ib-1".into(),
        symbol: "AAPL".into(),
        side: OrderSide::Buy,
        quantity: 500.0,
        price: 100.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: 1_000,
        realized_pnl: 0.0,
        is_maker: false,
    };
    assert!(is_new_broker_fill(
        &fill,
        &mut seen_ids,
        &mut seen_fb,
        &mut seen_all
    ));
    assert!(!is_new_broker_fill(
        &fill,
        &mut seen_ids,
        &mut seen_fb,
        &mut seen_all
    ));
    let mut open = BTreeMap::new();
    let mut recent = Vec::new();
    let ord = synthesize_or_update_order_from_fill(&fill, &mut open, &mut recent);
    assert_eq!(ord.status, OrderStatus::Filled);
    assert!((ord.filled_qty - 500.0).abs() < 1e-6);
    assert!(open.is_empty());
}

#[tokio::test]
async fn enforces_active_session_quota_and_delete_stopped() {
    use quantlab_runtime::StrategyProjectStore;

    let tmp = std::env::temp_dir().join(format!("quantlab_paper_quota_{}", Uuid::new_v4()));
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let store =
        StrategyProjectStore::open_with_workspace(&repo_root, &tmp.join("workspace")).unwrap();
    let proj = store.get_project("sma_crossover_rhai").unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root.join("runtime");

    let mgr = PaperEngineManager::new().with_max_active_sessions(2);
    let mk_req = || PaperDeployRequest {
        project_id: proj.id.clone(),
        symbol: "SPY".into(),
        execution_venue: ExecutionVenue::LocalPaper,
        feed_source: MarketFeedSource::SimulatedTick,
        resolution: Some(Resolution::Second),
        tick_interval_ms: 250,
        start_price: 480.0,
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        ibkr: IbkrConfig::default(),
        credential_profile: None,
        arm_live_trading: false,
        broker_endpoint_override: None,
        ws_endpoint_override: None,
        extra_venues: Vec::new(),
        ..Default::default()
    };

    let s1 = mgr
        .deploy(
            proj.clone(),
            proj_dir.clone(),
            runtime_dir.clone(),
            mk_req(),
            HashMap::new(),
        )
        .await
        .unwrap();
    let s2 = mgr
        .deploy(
            proj.clone(),
            proj_dir.clone(),
            runtime_dir.clone(),
            mk_req(),
            HashMap::new(),
        )
        .await
        .unwrap();

    // 3rd active session must be rejected by the quota guard
    let third_err = mgr
        .deploy(
            proj.clone(),
            proj_dir.clone(),
            runtime_dir.clone(),
            mk_req(),
            HashMap::new(),
        )
        .await
        .unwrap_err();
    assert!(third_err.to_string().contains("Maximum concurrent active"));

    // Active session cannot be deleted before stopping
    assert!(mgr.delete_stopped(&s1.id).is_err());

    // Stopping s1 frees quota and enables deletion
    mgr.stop(&s1.id).await.unwrap();
    mgr.delete_stopped(&s1.id).unwrap();
    assert!(mgr.get(&s1.id).is_err());

    let s3 = mgr
        .deploy(
            proj.clone(),
            proj_dir.clone(),
            runtime_dir.clone(),
            mk_req(),
            HashMap::new(),
        )
        .await
        .unwrap();
    mgr.stop(&s2.id).await.unwrap();
    mgr.stop(&s3.id).await.unwrap();
    mgr.delete_stopped(&s2.id).unwrap();
    mgr.delete_stopped(&s3.id).unwrap();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn issue_22_ibkr_dispatch_and_symbol_properties_quantization() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen_orders = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<String>>::new()));
    let seen_cancels = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let seen_orders_bg = seen_orders.clone();
    let seen_cancels_bg = seen_cancels.clone();

    tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut magic = [0u8; 4];
        s.read_exact(&mut magic).await.unwrap();
        async fn read_f(st: &mut tokio::net::TcpStream) -> Option<Vec<String>> {
            let mut lb = [0u8; 4];
            st.read_exact(&mut lb).await.ok()?;
            let len = u32::from_be_bytes(lb) as usize;
            let mut buf = vec![0u8; len];
            st.read_exact(&mut buf).await.ok()?;
            if buf.last() == Some(&0) {
                buf.pop();
            }
            Some(
                buf.split(|&b| b == 0)
                    .map(|x| String::from_utf8_lossy(x).into_owned())
                    .collect(),
            )
        }
        async fn write_f(st: &mut tokio::net::TcpStream, fields: &[&str]) {
            let total_len: usize = fields.iter().map(|x| x.len() + 1).sum();
            let mut out = Vec::with_capacity(4 + total_len);
            out.extend_from_slice(&(total_len as u32).to_be_bytes());
            for f in fields {
                out.extend_from_slice(f.as_bytes());
                out.push(0);
            }
            let _ = st.write_all(&out).await;
        }
        let _ver = read_f(&mut s).await;
        write_f(&mut s, &["176", "20261229 09:30:00 America/New_York"]).await;
        let _start_api = read_f(&mut s).await;
        write_f(&mut s, &["15", "1", "DU1234567"]).await;
        write_f(&mut s, &["9", "1", "100"]).await;
        while let Some(frame) = read_f(&mut s).await {
            if frame.first().map(String::as_str) == Some("3") {
                seen_orders_bg.lock().await.push(frame);
            } else if frame.first().map(String::as_str) == Some("4") {
                if let Some(id) = frame.get(2) {
                    seen_cancels_bg.lock().await.push(id.clone());
                }
            }
        }
    });

    let ibkr_cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port,
        client_id: 22,
        mode: IbkrTradingMode::Paper,
        expected_account: "DU1234567".into(),
        ..Default::default()
    };
    let mut ib_adapter = IbkrTwsAdapter::new(ExecutionVenue::IbkrPaper, ibkr_cfg);
    ib_adapter.connect().await.unwrap();

    let mut custom_spec = quantlab_core::SymbolProperties::preset_for("ES");
    custom_spec.asset_class = quantlab_core::AssetClass::Futures;
    custom_spec.tick_size = 0.25;
    custom_spec.lot_size = 5.0;
    custom_spec.min_order_qty = 5.0;
    custom_spec.contract_multiplier = 50.0;

    let mut exec_cfg = ExecutionConfig::default();
    exec_cfg
        .symbol_properties
        .insert("ES".into(), custom_spec.clone());

    let mut portfolio = PortfolioAccountant::new(100_000.0);
    portfolio.symbols.upsert(custom_spec);
    let init_pos = quantlab_core::Position {
        symbol: "ES".into(),
        quantity: 10.0,
        avg_cost: 5000.0,
        market_price: 5000.0,
        market_value: 10.0 * 5000.0 * 50.0,
        unrealized_pnl: 0.0,
        realized_pnl: 0.0,
    };
    portfolio.positions.insert("ES".into(), init_pos.clone());
    let mut init_positions = BTreeMap::new();
    init_positions.insert("ES".into(), init_pos);
    ib_adapter.restore_account_state(
        &crate::brokers::BrokerAccountSnapshot {
            account_id: "DU1234567".into(),
            currency: "USD".into(),
            cash: 100_000.0,
            equity: 100_000.0,
            buying_power: None,
            positions: init_positions,
            cash_balances: BTreeMap::new(),
        },
        &[],
    );

    let mut last_prices = HashMap::new();
    last_prices.insert("ES".into(), 5000.13);
    let bid_asks = HashMap::new();
    let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
    let mut algo_sched = crate::exec_algos::ExecAlgoScheduler::new();
    let mut open_orders = BTreeMap::new();
    let mut recent_orders = Vec::new();
    let mut indicators = IndicatorRegistry::new();
    let mut consolidators = ConsolidatorRegistry::default();
    let mut primary_consolidators = HashMap::new();
    let mut primitives = SessionPrimitives::new(None, quantlab_core::ExchangeCalendar::Crypto24x7);
    let mut schedules = Vec::new();
    let mut object_store = HashMap::new();
    let mut logs = Vec::new();

    // Dispatch QuoteTwoSided (unquantized qty=12.7 -> lot=5 -> 10, prices -> tick=0.25),
    // CancelOrder (for the first quoted order id), and Liquidate
    let quote_action = StrategyAction {
        kind: StrategyActionKind::QuoteTwoSided {
            symbol: "ES".into(),
            bid_price: Some(4999.13),
            bid_size: 12.7,
            ask_price: Some(5001.18),
            ask_size: 12.7,
            price_tolerance_bps: 0.5,
            tag: "mm-q".into(),
        },
    };
    execute_broker_action_queue(
        "issue22",
        vec![quote_action],
        5000.0,
        1,
        true,
        &mut ib_adapter,
        &risk,
        &portfolio,
        &exec_cfg,
        &last_prices,
        &bid_asks,
        &mut algo_sched,
        &mut indicators,
        &mut consolidators,
        &mut primary_consolidators,
        &mut schedules,
        &mut primitives,
        &mut object_store,
        None,
        &mut open_orders,
        &mut recent_orders,
        &mut logs,
        None,
    )
    .await;

    let first_ql_id = open_orders.keys().next().cloned().unwrap();
    let first_ib_id: i64 = first_ql_id.strip_prefix("ib-").unwrap().parse().unwrap();

    execute_broker_action_queue(
        "issue22",
        vec![
            StrategyAction {
                kind: StrategyActionKind::CancelOrder {
                    order_id: first_ql_id,
                },
            },
            StrategyAction {
                kind: StrategyActionKind::Liquidate {
                    symbol: Some("ES".into()),
                    tag: "liq".into(),
                },
            },
        ],
        5000.0,
        2,
        true,
        &mut ib_adapter,
        &risk,
        &portfolio,
        &exec_cfg,
        &last_prices,
        &bid_asks,
        &mut algo_sched,
        &mut indicators,
        &mut consolidators,
        &mut primary_consolidators,
        &mut schedules,
        &mut primitives,
        &mut object_store,
        None,
        &mut open_orders,
        &mut recent_orders,
        &mut logs,
        None,
    )
    .await;

    tokio::time::sleep(Duration::from_millis(80)).await;
    let orders = seen_orders.lock().await;
    assert_eq!(
        orders.len(),
        3,
        "Expected 2 quote legs + 1 liquidate order, got {}",
        orders.len()
    );
    // Verify bid quote leg was quantized to lot_size=5 -> qty=10 and tick_size=0.25 -> 4999.0 or 4999.25
    let bid_frame = &orders[0];
    let buy_idx = bid_frame
        .iter()
        .position(|s| s == "BUY")
        .expect("expected BUY leg in placeOrder frame");
    let bid_qty: f64 = bid_frame[buy_idx + 1].parse().unwrap();
    assert!(
        (bid_qty - 10.0).abs() < 1e-6,
        "Expected quantized lot qty 10, got {bid_qty}"
    );
    assert_eq!(bid_frame[buy_idx + 2], "LMT");
    let bid_lmt: f64 = bid_frame[buy_idx + 3].parse().unwrap();
    assert!(
        ((bid_lmt / 0.25) - (bid_lmt / 0.25).round()).abs() < 1e-6,
        "Expected bid price aligned to 0.25 tick, got {bid_lmt}"
    );

    let cancels = seen_cancels.lock().await;
    assert!(
        cancels.contains(&first_ib_id.to_string()),
        "Expected CancelOrder frame for {first_ib_id}, got {:?}",
        *cancels
    );
}

#[tokio::test]
async fn v321_combo_risk_gate_and_ibkr_bag_con_id_oms_tracking() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen_orders = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<String>>::new()));
    let seen_orders_bg = seen_orders.clone();

    tokio::spawn(async move {
        let Ok((mut s, _)) = listener.accept().await else {
            return;
        };
        let mut magic = [0u8; 4];
        s.read_exact(&mut magic).await.unwrap();
        async fn read_f(st: &mut tokio::net::TcpStream) -> Option<Vec<String>> {
            let mut lb = [0u8; 4];
            st.read_exact(&mut lb).await.ok()?;
            let len = u32::from_be_bytes(lb) as usize;
            let mut buf = vec![0u8; len];
            st.read_exact(&mut buf).await.ok()?;
            if buf.last() == Some(&0) {
                buf.pop();
            }
            Some(
                buf.split(|&b| b == 0)
                    .map(|x| String::from_utf8_lossy(x).into_owned())
                    .collect(),
            )
        }
        async fn write_f(st: &mut tokio::net::TcpStream, fields: &[&str]) {
            let total_len: usize = fields.iter().map(|x| x.len() + 1).sum();
            let mut out = Vec::with_capacity(4 + total_len);
            out.extend_from_slice(&(total_len as u32).to_be_bytes());
            for f in fields {
                out.extend_from_slice(f.as_bytes());
                out.push(0);
            }
            let _ = st.write_all(&out).await;
        }
        let _ver = read_f(&mut s).await;
        write_f(&mut s, &["176", "20261229 09:30:00 America/New_York"]).await;
        let _start_api = read_f(&mut s).await;
        write_f(&mut s, &["15", "1", "DU1234567"]).await;
        write_f(&mut s, &["9", "1", "200"]).await;
        while let Some(frame) = read_f(&mut s).await {
            if frame.first().map(String::as_str) == Some("3") {
                seen_orders_bg.lock().await.push(frame);
            }
        }
    });

    let ibkr_cfg = IbkrConfig {
        host: "127.0.0.1".into(),
        port,
        client_id: 38,
        mode: IbkrTradingMode::Paper,
        expected_account: "DU1234567".into(),
        ..Default::default()
    };
    let mut ib_adapter = IbkrTwsAdapter::new(ExecutionVenue::IbkrPaper, ibkr_cfg);
    ib_adapter.connect().await.unwrap();
    let exec_cfg = ExecutionConfig::default();
    let portfolio = PortfolioAccountant::new(100_000.0);
    let mut last_prices = HashMap::new();
    last_prices.insert("SPY".into(), 500.0);
    let mut risk_ks = RiskConfig::default();
    risk_ks.kill_switch_active = true;
    let risk_blocked = RiskGate::new(risk_ks.clone(), 100_000.0);
    let risk_ok = RiskGate::new(RiskConfig::default(), 100_000.0);
    let mut indicators = IndicatorRegistry::new();
    let mut consolidators = ConsolidatorRegistry::default();
    let mut primary_consolidators = HashMap::new();
    let mut primitives = SessionPrimitives::new(None, quantlab_core::ExchangeCalendar::Crypto24x7);
    let mut schedules = Vec::new();
    let mut object_store = HashMap::new();
    let mut logs = Vec::new();

    let combo_missing_con = quantlab_core::ComboOrderRequest {
        combo_id: Some("bag-miss".into()),
        kind: quantlab_core::ComboStrategyKind::Vertical,
        underlying: "SPY".into(),
        quantity: 1.0,
        legs: vec![
            quantlab_core::ComboLeg {
                symbol: "SPY-20261218-485-P".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: Some(700101),
            },
            quantlab_core::ComboLeg {
                symbol: "SPY-20261218-480-P".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
        ],
        net_limit_price: Some(-1.0),
        venue: None,
        tag: "bag-miss".into(),
    };
    let combo_valid = quantlab_core::ComboOrderRequest {
        combo_id: Some("bag-ok".into()),
        kind: quantlab_core::ComboStrategyKind::Vertical,
        underlying: "SPY".into(),
        quantity: 1.0,
        legs: vec![
            quantlab_core::ComboLeg {
                symbol: "SPY-20261218-485-P".into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: Some(700101),
            },
            quantlab_core::ComboLeg {
                symbol: "SPY-20261218-480-P".into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: Some(700102),
            },
        ],
        net_limit_price: Some(-1.0),
        venue: None,
        tag: "bag-ok".into(),
    };

    // 1. Kill switch blocks SubmitCombo in execute_broker_action_queue (LocalPaper).
    let mut adapter = crate::brokers::LocalPaperAdapter::new(exec_cfg.clone(), risk_ks);
    let mut algo_sched = crate::exec_algos::ExecAlgoScheduler::default();
    let bid_asks = HashMap::new();
    let mut open_orders = BTreeMap::new();
    let mut recent_orders = Vec::new();
    execute_broker_action_queue(
        "v321",
        vec![StrategyAction {
            kind: StrategyActionKind::SubmitCombo {
                combo: combo_valid.clone(),
            },
        }],
        500.0,
        1,
        true,
        &mut adapter,
        &risk_blocked,
        &portfolio,
        &exec_cfg,
        &last_prices,
        &bid_asks,
        &mut algo_sched,
        &mut indicators,
        &mut consolidators,
        &mut primary_consolidators,
        &mut schedules,
        &mut primitives,
        &mut object_store,
        None,
        &mut open_orders,
        &mut recent_orders,
        &mut logs,
        None,
    )
    .await;
    assert!(open_orders.is_empty());
    assert!(logs
        .iter()
        .any(|l| l.message.contains("Broker combo rejected by RiskGate")));

    // 2. Unified dispatcher rejects kill-switched valid combo and missing-con_id combo on IBKR.
    execute_broker_action_queue(
        "v321",
        vec![StrategyAction {
            kind: StrategyActionKind::SubmitCombo {
                combo: combo_valid.clone(),
            },
        }],
        500.0,
        2,
        true,
        &mut ib_adapter,
        &risk_blocked,
        &portfolio,
        &exec_cfg,
        &last_prices,
        &bid_asks,
        &mut algo_sched,
        &mut indicators,
        &mut consolidators,
        &mut primary_consolidators,
        &mut schedules,
        &mut primitives,
        &mut object_store,
        None,
        &mut open_orders,
        &mut recent_orders,
        &mut logs,
        None,
    )
    .await;
    execute_broker_action_queue(
        "v321",
        vec![StrategyAction {
            kind: StrategyActionKind::SubmitCombo {
                combo: combo_missing_con,
            },
        }],
        500.0,
        3,
        true,
        &mut ib_adapter,
        &risk_ok,
        &portfolio,
        &exec_cfg,
        &last_prices,
        &bid_asks,
        &mut algo_sched,
        &mut indicators,
        &mut consolidators,
        &mut primary_consolidators,
        &mut schedules,
        &mut primitives,
        &mut object_store,
        None,
        &mut open_orders,
        &mut recent_orders,
        &mut logs,
        None,
    )
    .await;
    assert!(open_orders.is_empty());
    assert!(logs
        .iter()
        .any(|l| l.message.contains("missing a verified con_id")));

    // 3. Valid combo submits 1 BAG frame and registers in open_orders.
    execute_broker_action_queue(
        "v321",
        vec![StrategyAction {
            kind: StrategyActionKind::SubmitCombo { combo: combo_valid },
        }],
        500.0,
        4,
        true,
        &mut ib_adapter,
        &risk_ok,
        &portfolio,
        &exec_cfg,
        &last_prices,
        &bid_asks,
        &mut algo_sched,
        &mut indicators,
        &mut consolidators,
        &mut primary_consolidators,
        &mut schedules,
        &mut primitives,
        &mut object_store,
        None,
        &mut open_orders,
        &mut recent_orders,
        &mut logs,
        None,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(seen_orders.lock().await.len(), 1);
    assert_eq!(open_orders.len(), 1);
    let tracked = open_orders.values().next().unwrap();
    assert!(tracked.id.starts_with("ib-bag-"));
    assert_eq!(tracked.oco_group.as_deref(), Some("bag-ok"));
}

#[test]
fn v340_crash_recovery_preserves_risk_hwm_open_orders_and_algo_schedule() {
    let j = Arc::new(InMemorySessionJournal::new());
    let mut risk_cfg = RiskConfig::default();
    risk_cfg.max_daily_loss_usd = 5000.0;
    let mut risk = RiskGate::new(risk_cfg.clone(), 100_000.0);
    risk.update_equity_at(108_000.0, 1_700_000_000_000_000_000);
    risk.record_fill();
    risk.record_cancel();

    let syms = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
    let portfolio = PortfolioAccountant::with_config(
        108_000.0,
        quantlab_core::AccountType::Margin,
        syms.clone(),
    );
    let exec_cfg = ExecutionConfig::default();
    let mut sched = ExecAlgoScheduler::new();
    let spec = quantlab_core::AlgoOrderSpec {
        parent_id: Some("twap-rec-1".into()),
        symbol: "AAPL".into(),
        side: OrderSide::Buy,
        total_quantity: 100.0,
        limit_price: Some(200.0),
        params: quantlab_core::AlgoParams::Twap {
            duration_secs: 600,
            slice_count: 4,
            jitter_pct: 10.0,
            urgency: quantlab_core::ChildUrgency::MidpointOrTouchPeg,
        },
        seed: Some(42),
        venue: None,
        tag: "rec-test".into(),
    };
    let (parent, _children, _) = sched.submit(
        spec,
        1_700_000_000_000_000_000,
        195.0,
        Some((194.9, 195.1)),
        &portfolio.snapshot(1_700_000_000_000_000_000),
        &risk,
        &exec_cfg,
        &syms,
        ExecutionVenue::LocalPaper,
        None,
        &[],
    );
    assert_eq!(parent.parent_id, "twap-rec-1");
    sched.register_child_order("twap-rec-1", "ord-open-1");

    let mut open_orders = BTreeMap::new();
    open_orders.insert(
        "ord-open-1".into(),
        Order {
            id: "ord-open-1".into(),
            client_order_id: "c1".into(),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: 25.0,
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: Some(194.9),
            stop_price: None,
            trailing_amount: None,
            trailing_pct: None,
            take_profit: None,
            stop_loss: None,
            oco_group: None,
            time_in_force: TimeInForce::Gtc,
            post_only: false,
            queue_ahead_qty: 0.0,
            effective_ts_ns: 1_700_000_000_000_000_000,
            pending_cancel_ts_ns: None,
            parent_algo_id: Some("twap-rec-1".into()),
            extended_hours: false,
            status: OrderStatus::Accepted,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: 1_700_000_000_000_000_000,
            updated_ts_ns: 1_700_000_000_000_000_000,
            reject_reason: None,
            tag: "algo:twap-rec-1:s1".into(),
        },
    );
    let mut deferred = BTreeMap::new();
    deferred.insert(
        "ord-open-1".into(),
        serde_json::json!({
            "is_futures": true,
            "symbol": "BTCUSDT",
            "exit_side": "sell",
            "target_qty": 1.0,
            "filled_qty": 0.0,
            "seen_fill_ids": [],
            "take_profit": 70000.0,
            "stop_loss": 65000.0,
            "cid": "bn-c1"
        }),
    );
    let cfg_json = serde_json::to_string(&PersistedSessionConfig {
        deploy: PaperDeployRequest {
            project_id: "sma_crossover_rhai".into(),
            symbol: "AAPL".into(),
            execution_venue: ExecutionVenue::LocalPaper,
            feed_source: MarketFeedSource::SimulatedTick,
            resolution: Some(Resolution::Minute),
            tick_interval_ms: 100,
            start_price: 195.0,
            parameters: HashMap::new(),
            execution: exec_cfg,
            risk: Some(risk_cfg),
            ibkr: IbkrConfig::default(),
            credential_profile: None,
            arm_live_trading: false,
            broker_endpoint_override: None,
            ws_endpoint_override: None,
            extra_venues: Vec::new(),
            ..Default::default()
        },
        effective_execution: ExecutionConfig::default(),
        effective_risk: risk.config.clone(),
        effective_parameters: HashMap::new(),
        venue: ExecutionVenue::LocalPaper,
        project_name: "SMA".into(),
        language: "rhai".into(),
    })
    .unwrap();

    checkpoint_session(
        j.as_ref(),
        "sess-crash-1",
        &cfg_json,
        "2026-12-29T00:00:00Z",
        LiveSessionStatus::Running,
        &portfolio,
        &risk,
        &open_orders,
        &deferred,
        &sched,
        1_700_000_000_000_000_000,
    );

    let mgr = PaperEngineManager::new().with_session_journal(j.clone());
    let crashed = mgr.recover_on_startup();
    assert_eq!(crashed.len(), 1);
    assert_eq!(crashed[0].status, LiveSessionStatus::Crashed);

    let loaded = load_recovered_state(j.as_ref(), &crashed[0]);
    assert!((loaded.risk_state.unwrap().peak_equity - 108_000.0).abs() < 1e-6);
    assert_eq!(loaded.open_orders.len(), 1);
    assert!(loaded.deferred_brackets.contains_key("ord-open-1"));
    assert!(loaded.algo_state.algos.contains_key("twap-rec-1"));
    assert_eq!(
        loaded
            .algo_state
            .order_to_parent
            .get("ord-open-1")
            .map(String::as_str),
        Some("twap-rec-1")
    );
}

#[test]
fn venue_alias_resolution_approves_risk_reducing_close_against_qualified_position() {
    let mut syms = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Crypto));
    syms.set_fx_rate_to_base("USD", 1.0);
    let mut portfolio = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, syms);
    portfolio.positions.insert(
        "BTCUSDT@SPOT".into(),
        Position {
            symbol: "BTCUSDT@SPOT".into(),
            quantity: 0.5,
            avg_cost: 60_000.0,
            market_price: 62_000.0,
            market_value: 31_000.0,
            unrealized_pnl: 1_000.0,
            realized_pnl: 0.0,
        },
    );
    // Intentionally verify position-based resolution works even when last_prices lacks BTCUSDT@SPOT
    // and price-based resolution works when last_prices holds BTCUSDT@PERP.
    let mut last_prices = HashMap::new();
    last_prices.insert("BTCUSDT@PERP".into(), 62_100.0);

    let resolved_spot = resolve_venue_symbol("BTCUSDT", Some("spot"), &last_prices, &portfolio);
    assert_eq!(resolved_spot, "BTCUSDT@SPOT");
    let resolved_perp = resolve_venue_symbol("BTCUSDT", Some("perp"), &last_prices, &portfolio);
    assert_eq!(resolved_perp, "BTCUSDT@PERP");

    // Tight RiskGate (`max_position_weight` = 10%, below $31k / $131k = 23.7% weight)
    // must still approve a risk-reducing sell close submitted with unqualified
    // `symbol: "BTCUSDT"` and `venue: Some("spot")`, while rejecting the same order on `@PERP`
    // (where no long position exists).
    let risk = RiskGate::new(
        RiskConfig {
            max_order_notional: 50_000.0,
            max_position_weight: 0.1,
            ..RiskConfig::default()
        },
        100_000.0,
    );
    let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Sell, OrderType::Market, 0.5);
    req.venue = Some("spot".into());
    req.symbol = resolve_venue_symbol(&req.symbol, req.venue.as_deref(), &last_prices, &portfolio);

    let open_orders = BTreeMap::new();
    let mut logs = Vec::new();
    let approved = route_broker_order(
        "sess-alias-test",
        req,
        62_000.0,
        1_735_689_600_000_000_000,
        &risk,
        &portfolio,
        &open_orders,
        &ExecutionConfig::default(),
        &mut logs,
        None,
    );
    assert!(
        approved.is_some(),
        "expected RiskGate to approve risk-reducing close against BTCUSDT@SPOT, logs: {logs:?}"
    );
    assert_eq!(approved.unwrap().symbol, "BTCUSDT@SPOT");

    let mut perp_req =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Sell, OrderType::Market, 0.5);
    perp_req.venue = Some("perp".into());
    perp_req.symbol = resolve_venue_symbol(
        &perp_req.symbol,
        perp_req.venue.as_deref(),
        &last_prices,
        &portfolio,
    );
    let rejected = route_broker_order(
        "sess-alias-test",
        perp_req,
        62_100.0,
        1_735_689_600_000_000_000,
        &risk,
        &portfolio,
        &open_orders,
        &ExecutionConfig::default(),
        &mut logs,
        None,
    );
    assert!(
        rejected.is_none(),
        "expected RiskGate to reject non-reducing sell on BTCUSDT@PERP"
    );
}
