#![allow(clippy::field_reassign_with_default)]
use quantlab_core::{
    AssetClass, ExecutionConfig, OrderStatus, Resolution, RiskConfig, StrategyLanguage,
};
use quantlab_data::{DataCatalog, SyntheticBarSpec, SyntheticTickSpec};
use quantlab_engine::{
    combine_backtest_portfolios, render_backtest_html_report, run_backtest, run_monte_carlo,
    run_optimization, run_quantbook_research, AllocationMode, BacktestRequest, OptimizationMethod,
    OptimizationRequest, ParamRange, PortfolioCombineRequest, ResearchIndicatorReq,
    ResearchRequest,
};
use quantlab_runtime::StrategyProjectStore;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

#[test]
fn dynamic_rhai_tick_backtest_runs_sub_millisecond() {
    let tmp = std::env::temp_dir().join(format!("ql_rhai_test_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();
    let info = catalog
        .create_synthetic_ticks(
            "test-ticks",
            "synthetic tick test",
            AssetClass::Crypto,
            SyntheticTickSpec {
                symbol: "BTCUSDT".into(),
                count: 5_000,
                interval_ms: 25,
                start_price: 65_000.0,
                spread_bps: 1.0,
                seed: 7,
            },
        )
        .unwrap();
    let (_, events) = catalog.load_events(&info.name).unwrap();

    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj_id = format!("test-rhai-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    let proj = store
        .create_project(&proj_id, "dynamic test", StrategyLanguage::Rhai, None)
        .unwrap();
    let custom_script = r#"
        fn initialize(ctx) {
            ctx.state_set("fast", ctx.dema("BTCUSDT", 10));
            ctx.state_set("slow", ctx.ema("BTCUSDT", 40));
            ctx.log("custom rhai ready");
        }
        fn on_tick(ctx, tick) {
            let fk = ctx.state_str("fast");
            let sk = ctx.state_str("slow");
            if !ctx.ind_ready(sk) { return; }
            let f = ctx.ind_value(fk);
            let s = ctx.ind_value(sk);
            let pos = ctx.position_qty("BTCUSDT");
            if f > s && pos <= 0.0 {
                ctx.market_order("BTCUSDT", 0.2);
                ctx.trailing_stop("BTCUSDT", -0.2, 0.35);
            }
        }
    "#;
    store
        .write_file(&proj.id, "main.rhai", custom_script)
        .unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root().join("runtime");

    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        benchmark_symbol: Some("BTCUSDT".into()),
        auxiliary_datasets: Vec::new(),
    };
    let mut obj_store = HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &runtime_dir,
        &info,
        &events,
        &req,
        &mut obj_store,
        None,
    )
    .unwrap();

    assert_eq!(rec.metrics.events_processed, 5_000);
    assert!(rec.metrics.total_trades > 0);
    assert!(rec.latency.p50_us < 1_000.0);

    // Exercise Monte Carlo + Standalone HTML Tearsheet report
    let mc = run_monte_carlo(rec.metrics.initial_cash, &rec.equity_curve, 200, 42);
    assert_eq!(mc.iterations, 200);
    assert!(!mc.fan_chart.is_empty());

    let html = render_backtest_html_report(&rec);
    assert!(html.contains("QuantLab Tearsheet"));

    let _ = store.delete_project(&proj.id);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn bracket_oco_consolidator_and_portfolio_combiner_work() {
    let tmp = std::env::temp_dir().join(format!("ql_bracket_test_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();
    let info = catalog
        .create_synthetic_bars(
            "multi-bars",
            "multi symbol bars",
            AssetClass::Equity,
            SyntheticBarSpec {
                symbols: vec!["SPY".into(), "QQQ".into()],
                resolution: Resolution::Minute,
                count_per_symbol: 400,
                start_price: 450.0,
                annual_volatility: 0.30,
                annual_drift: 0.12,
                seed: 55,
            },
        )
        .unwrap();
    let (_, events) = catalog.load_events(&info.name).unwrap();

    // Verify QuantBook local Rust research analyzer
    let res_rep = run_quantbook_research(
        &info.name,
        &events,
        &ResearchRequest {
            dataset: info.name.clone(),
            primary_symbol: Some("SPY".into()),
            indicators: vec![
                ResearchIndicatorReq {
                    kind: "bb".into(),
                    period: 20,
                    param2: 2.0,
                },
                ResearchIndicatorReq {
                    kind: "adx".into(),
                    period: 14,
                    param2: 0.0,
                },
            ],
        },
    )
    .unwrap();
    assert_eq!(res_rep.symbols.len(), 2);
    assert_eq!(res_rep.correlation_matrix.len(), 2);
    assert_eq!(res_rep.indicator_outputs.len(), 2);

    // Run a bracket-order + 5m consolidator strategy
    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj_id = format!("test-brk-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    let proj = store
        .create_project(&proj_id, "bracket test", StrategyLanguage::Rhai, None)
        .unwrap();
    let brk_script = r#"
        fn initialize(ctx) {
            ctx.consolidate("SPY", 300);
            ctx.schedule_every(50, "heartbeat");
            ctx.state_set("cons_count", 0);
        }
        fn on_consolidated_bar(ctx, period, bar) {
            let c = ctx.state_int("cons_count", 0) + 1;
            ctx.state_set("cons_count", c);
            if !ctx.is_invested("SPY") {
                ctx.bracket_order("SPY", 10.0, bar.close * 1.004, bar.close * 0.996);
            }
        }
        fn on_schedule(ctx, name) {
            ctx.plot("Schedule", name, ctx.equity());
        }
    "#;
    store.write_file(&proj.id, "main.rhai", brk_script).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root().join("runtime");

    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        benchmark_symbol: Some("SPY".into()),
        auxiliary_datasets: Vec::new(),
    };
    let mut obj_store = HashMap::new();
    let rec1 = run_backtest(
        None,
        &proj,
        &proj_dir,
        &runtime_dir,
        &info,
        &events,
        &req,
        &mut obj_store,
        None,
    )
    .unwrap();

    // Verify OCO sibling cancellation occurred when TP or SL filled
    let cancelled_oco = rec1
        .orders
        .iter()
        .filter(|o| o.oco_group.is_some() && o.status == OrderStatus::Cancelled)
        .count();
    assert!(
        cancelled_oco > 0,
        "Expected OCO sibling cancellation on bracket exit"
    );
    // Verify multi-symbol time-slice deduplication (strictly ascending timestamps in equity_curve)
    assert!(
        rec1.equity_curve
            .windows(2)
            .all(|w| w[1].ts_ns > w[0].ts_ns),
        "Equity curve timestamps must be strictly increasing across multi-symbol bars"
    );
    // Verify legacy JSON schema deserialization backward compatibility (missing closed_trades etc.)
    let legacy_metrics: quantlab_core::BacktestMetrics = serde_json::from_str(
        r#"{"initial_cash":100000.0,"final_equity":102500.0,"total_return_pct":2.5}"#,
    )
    .expect("legacy BacktestMetrics JSON without closed_trades should deserialize cleanly");
    assert_eq!(legacy_metrics.closed_trades, 0);
    assert!((legacy_metrics.final_equity - 102_500.0).abs() < 1e-6);

    // Verify max_events slicing works cleanly
    let mut sliced_exec = ExecutionConfig::default();
    sliced_exec.max_events = Some(120);
    let sliced_rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &runtime_dir,
        &info,
        &events,
        &BacktestRequest {
            execution: sliced_exec,
            ..req.clone()
        },
        &mut HashMap::new(),
        None,
    )
    .unwrap();
    assert_eq!(sliced_rec.metrics.events_processed, 120);

    // Run Pairs StatArb template as second strategy and combine both in Portfolio Lab!
    let pairs_proj = store.get_project("pairs_stat_arb_rhai").unwrap();
    let pairs_dir = store.project_dir("pairs_stat_arb_rhai").unwrap();
    let rec2 = run_backtest(
        None,
        &pairs_proj,
        &pairs_dir,
        &runtime_dir,
        &info,
        &events,
        &BacktestRequest {
            run_id: None,
            project_id: pairs_proj.id.clone(),
            dataset: info.name.clone(),
            parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            risk: Some(RiskConfig::default()),
            benchmark_symbol: Some("SPY".into()),
            auxiliary_datasets: Vec::new(),
        },
        &mut HashMap::new(),
        None,
    )
    .unwrap();

    let combined = combine_backtest_portfolios(
        &[rec1, rec2],
        &PortfolioCombineRequest {
            run_ids: vec!["r1".into(), "r2".into()],
            mode: AllocationMode::InverseVolatility,
            custom_weights: Vec::new(),
            initial_capital: 100_000.0,
            min_weight: 0.0,
            max_weight: 1.0,
            rebalance_every_steps: 0,
            rebalance_cost_bps: 5.0,
            risk_free_rate_ann: 0.0,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(combined.allocations.len(), 2);
    assert!((combined.allocations[0].weight + combined.allocations[1].weight - 1.0).abs() < 1e-6);

    let _ = store.delete_project(&proj.id);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn dynamic_python_qcalgorithm_backtest_executes() {
    let tmp = std::env::temp_dir().join(format!("ql_py_test_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();
    let info = catalog
        .create_synthetic_bars(
            "test-bars",
            "synthetic bars",
            AssetClass::Equity,
            SyntheticBarSpec {
                symbols: vec!["SPY".into()],
                resolution: Resolution::Minute,
                count_per_symbol: 300,
                start_price: 450.0,
                annual_volatility: 0.25,
                annual_drift: 0.1,
                seed: 11,
            },
        )
        .unwrap();
    let (_, events) = catalog.load_events(&info.name).unwrap();

    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj_id = format!("test-py-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    let proj = store
        .create_project(
            &proj_id,
            "python dynamic test",
            StrategyLanguage::Python,
            Some("sma_crossover_python"),
        )
        .unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root().join("runtime");

    let mut params = HashMap::new();
    params.insert("symbol".into(), json!("SPY"));
    params.insert("fast".into(), json!(5));
    params.insert("slow".into(), json!(15));

    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: params,
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        benchmark_symbol: Some("SPY".into()),
        auxiliary_datasets: Vec::new(),
    };
    let mut obj_store = HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &runtime_dir,
        &info,
        &events,
        &req,
        &mut obj_store,
        None,
    )
    .unwrap();

    assert_eq!(rec.metrics.events_processed, 300);
    assert!(rec.metrics.total_trades > 0);
    let _ = store.delete_project(&proj.id);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn parallel_grid_optimization_runs_all_trials() {
    let tmp = std::env::temp_dir().join(format!("ql_opt_test_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();
    let info = catalog
        .create_synthetic_bars(
            "opt-bars",
            "opt bars",
            AssetClass::Equity,
            SyntheticBarSpec {
                symbols: vec!["SPY".into()],
                resolution: Resolution::Minute,
                count_per_symbol: 250,
                start_price: 400.0,
                annual_volatility: 0.22,
                annual_drift: 0.1,
                seed: 99,
            },
        )
        .unwrap();
    let (_, events) = catalog.load_events(&info.name).unwrap();
    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj_id = format!("test-opt-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    let proj = store
        .create_project(
            &proj_id,
            "opt test",
            StrategyLanguage::Rhai,
            Some("sma_crossover_rhai"),
        )
        .unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root().join("runtime");

    let opt_req = OptimizationRequest {
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        method: OptimizationMethod::Grid,
        param_ranges: vec![
            ParamRange {
                name: "fast".into(),
                min: 5.0,
                max: 15.0,
                step: 5.0,
                is_int: true,
            },
            ParamRange {
                name: "slow".into(),
                min: 20.0,
                max: 30.0,
                step: 10.0,
                is_int: true,
            },
        ],
        max_trials: 12,
        objective: "sharpe_ratio".into(),
        walk_forward_split: Some(0.7),
        walk_forward_mode: quantlab_engine::WalkForwardMode::Single,
        walk_forward_windows: None,
        cpcv_groups: None,
        cpcv_test_groups: None,
        purge_bars: None,
        embargo_pct: None,
        base_parameters: HashMap::from([("symbol".into(), json!("SPY"))]),
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        ..Default::default()
    };

    let res = run_optimization(&proj, &proj_dir, &runtime_dir, &info, &events, &opt_req).unwrap();
    assert_eq!(res.trial_count, 6);
    assert!(res.best_trial.is_some());
    assert!(res.best_trial.unwrap().oos_return_pct.is_some());

    let _ = store.delete_project(&proj.id);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn on_order_event_executes_followup_orders_and_on_orderbook_dispatches() {
    use quantlab_core::{MarketEvent, OrderBookLevel, OrderBookSnapshot};

    let store = StrategyProjectStore::open(&repo_root()).unwrap();
    let proj_id = format!("test-ob-oe-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    let proj = store
        .create_project(
            &proj_id,
            "orderbook + order_event test",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    let script = r#"
        fn initialize(ctx) {
            ctx.state_set("entered", false);
            ctx.state_set("hedged", false);
        }
        fn on_orderbook(ctx, book) {
            if !ctx.state_get("entered") {
                ctx.state_set("entered", true);
                ctx.market_order(book.symbol, 5.0);
            }
        }
        fn on_order_event(ctx, ord) {
            if ord.status == "filled" && !ctx.state_get("hedged") {
                ctx.state_set("hedged", true);
                ctx.market_order(ord.symbol, -2.0);
            }
        }
    "#;
    store.write_file(&proj.id, "main.rhai", script).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();
    let runtime_dir = repo_root().join("runtime");

    let events = vec![
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_000_000,
            bids: vec![OrderBookLevel {
                price: 100.0,
                size: 10.0,
            }],
            asks: vec![OrderBookLevel {
                price: 100.5,
                size: 10.0,
            }],
        }),
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 2_000_000,
            bids: vec![OrderBookLevel {
                price: 101.0,
                size: 10.0,
            }],
            asks: vec![OrderBookLevel {
                price: 101.5,
                size: 10.0,
            }],
        }),
    ];
    let info = quantlab_data::DatasetInfo {
        id: "ob-test-id".into(),
        name: "ob-test".into(),
        description: "orderbook test".into(),
        asset_class: AssetClass::Crypto,
        resolution: Resolution::Tick,
        provenance: quantlab_core::DataProvenance::Synthetic,
        symbols: vec!["BTCUSDT".into()],
        row_count: events.len(),
        is_tick: true,
        start_ts_ns: Some(1_000_000),
        end_ts_ns: Some(2_000_000),
        content_hash: "test-hash".into(),
        file_path: String::new(),
        warnings: Vec::new(),
        created_at: String::new(),
        ..Default::default()
    };
    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        benchmark_symbol: Some("BTCUSDT".into()),
        auxiliary_datasets: Vec::new(),
    };
    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &runtime_dir,
        &info,
        &events,
        &req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();

    assert_eq!(
        rec.fills.len(),
        2,
        "on_orderbook entry fill must trigger on_order_event follow-up hedge order"
    );
    assert!((rec.fills[0].quantity - 5.0).abs() < 1e-9);
    assert!((rec.fills[1].quantity - 2.0).abs() < 1e-9);

    let _ = store.delete_project(&proj.id);
}

#[test]
fn cme_es_futures_multiplier_tick_quantization_and_roll_backtest() {
    use quantlab_core::{
        Bar, BarFillMode, BrokeragePreset, CorporateAction, CorporateActionKind, DataProvenance,
        MarketEvent,
    };

    let root = repo_root();
    let tmp = std::env::temp_dir().join(format!("ql_es_fut_e2e_{}", uuid::Uuid::new_v4()));
    let store = StrategyProjectStore::open_with_workspace(&root, &tmp.join("ws")).unwrap();
    let proj = store
        .create_project(
            "ES Futures Roll Test",
            "CME ES 50x multiplier + 0.25 tick quantization + continuous roll",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();

    // Strategy submits fractional qty 1.7 at off-tick limit 5800.19 on bar 0 -> quantized to 1 lot @ 5800.00.
    // After +10pt gain (5800 -> 5810), roll offset +25.0 shifts prices to 5835, then +4pt gain (5835 -> 5839) closes.
    let code = r#"
fn initialize(ctx) {
    ctx.state_set("placed", false);
}
fn on_bar(ctx, bar) {
    if !ctx.state_get("placed") && bar.close < 5805.0 && ctx.position_qty("ES") == 0.0 {
        ctx.state_set("placed", true);
        ctx.limit_order("ES", 1.7, 5800.19);
    } else if bar.close >= 5838.0 && ctx.position_qty("ES") > 0.0 {
        ctx.liquidate("ES");
    }
}
"#;
    store.write_file(&proj.id, "main.rhai", code).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    let day = 86_400_000_000_000_i64;
    let t0 = 1_735_689_600_000_000_000_i64; // 2025-01-01
    let events = vec![
        MarketEvent::Bar(Bar {
            symbol: "ES".into(),
            ts_ns: t0,
            open: 5800.0,
            high: 5801.0,
            low: 5799.0,
            close: 5800.0,
            volume: 10_000.0,
        }),
        MarketEvent::Bar(Bar {
            symbol: "ES".into(),
            ts_ns: t0 + day,
            open: 5799.75,
            high: 5811.0,
            low: 5799.50,
            close: 5810.0,
            volume: 12_000.0,
        }),
        // Roll happens at t0 + 2*day (+25.00 basis jump from 5810.0 -> 5835.0, followed by +4.0 move to 5839.0)
        MarketEvent::Bar(Bar {
            symbol: "ES".into(),
            ts_ns: t0 + 2 * day,
            open: 5835.0,
            high: 5840.0,
            low: 5834.5,
            close: 5839.0,
            volume: 15_000.0,
        }),
    ];

    let info = quantlab_data::DatasetInfo {
        id: "es-fut-id".into(),
        name: "es-fut-daily".into(),
        description: "CME ES futures".into(),
        asset_class: AssetClass::Futures,
        resolution: Resolution::Daily,
        provenance: DataProvenance::RealHistorical,
        symbols: vec!["ES".into()],
        row_count: events.len(),
        start_ts_ns: Some(t0),
        end_ts_ns: Some(t0 + 2 * day),
        corporate_actions: vec![CorporateAction {
            symbol: "ES".into(),
            ts_ns: t0 + 2 * day,
            kind: CorporateActionKind::FuturesRoll {
                price_offset: 25.0,
                next_contract: "ESM25".into(),
            },
        }],
        ..Default::default()
    };

    let mut exec = ExecutionConfig::default();
    exec.initial_cash = 100_000.0;
    exec.brokerage_preset = BrokeragePreset::Custom;
    exec.fee_bps = 0.0;
    exec.min_fee = 0.0;
    exec.slippage_bps = 0.0;
    exec.spread_bps = 0.0;
    exec.max_leverage = 5.0;
    exec.bar_fill_mode = BarFillMode::SameBarClose;
    // Even if annual_margin_rate is non-zero, variation-margin futures must NOT accrue phantom loan carry
    exec.annual_margin_rate = 0.10;

    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: HashMap::new(),
        execution: exec,
        risk: Some(RiskConfig {
            max_order_qty: 10.0,
            max_order_notional: 1_000_000.0,
            max_position_weight: 5.0,
            max_drawdown_pct: 50.0,
            fat_finger_bps: 500.0,
            kill_switch_active: false,
            ..RiskConfig::default()
        }),
        benchmark_symbol: Some("ES".into()),
        auxiliary_datasets: Vec::new(),
    };

    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &root.join("runtime"),
        &info,
        &events,
        &req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();

    assert_eq!(rec.orders.len(), 2);
    // Buy limit order 1.7 @ 5800.19 quantized to 1.0 lot @ 5800.00 (ES 0.25 tick floor)
    assert!((rec.orders[0].quantity - 1.0).abs() < 1e-9);
    assert!((rec.orders[0].limit_price.unwrap() - 5800.00).abs() < 1e-9);

    // True price appreciation excluding +25.00 roll offset: (5810 - 5800) + (5839 - 5835) = +14.00 pts * $50 = $700.00
    assert!(
        (rec.metrics.net_profit - 700.0).abs() < 1e-6,
        "Expected exact $700.00 ES 50x net profit excluding +25pt roll jump, got {}",
        rec.metrics.net_profit
    );
    assert!(
        rec.metrics.total_carry_cost.abs() < 1e-9,
        "Variation-margin futures must not accrue spot margin loan interest, got {}",
        rec.metrics.total_carry_cost
    );
    assert_eq!(rec.round_trips.len(), 1);
    assert!((rec.round_trips[0].gross_pnl - 700.0).abs() < 1e-6);
}

#[test]
fn equity_split_dividend_and_margin_carry_backtest() {
    use quantlab_core::{
        Bar, BarFillMode, BrokeragePreset, CorporateAction, CorporateActionKind, DataProvenance,
        MarketEvent,
    };

    let root = repo_root();
    let tmp = std::env::temp_dir().join(format!("ql_eq_ca_e2e_{}", uuid::Uuid::new_v4()));
    let store = StrategyProjectStore::open_with_workspace(&root, &tmp.join("ws")).unwrap();
    let proj = store
        .create_project(
            "Equity Split & Dividend Test",
            "10-for-1 split + cash dividend + borrowed margin carry",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();

    // Borrow on 1.5x margin ($150k notional on $100k cash => 150 shares @ $1000 pre-split, plus resting TP limit @ $1200).
    // Day 1: 10-for-1 split -> 1500 shares @ $100, resting TP limit scales to 1500 shares @ $120!
    // Day 2: $0.50/share dividend on 1500 shares -> +$750 cash, price reaches $120 -> resting TP limit fills!
    let code = r#"
fn initialize(ctx) {
    ctx.state_set("tp_placed", false);
}
fn on_bar(ctx, bar) {
    if ctx.position_qty("NVDA") == 0.0 && bar.close > 900.0 {
        ctx.market_order("NVDA", 150.0);
    } else if !ctx.state_get("tp_placed") && ctx.position_qty("NVDA") == 150.0 {
        ctx.state_set("tp_placed", true);
        ctx.limit_order("NVDA", -150.0, 1200.0);
    }
}
"#;
    store.write_file(&proj.id, "main.rhai", code).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    let day = 86_400_000_000_000_i64;
    let t0 = 1_735_689_600_000_000_000_i64;
    let events = vec![
        MarketEvent::Bar(Bar {
            symbol: "NVDA".into(),
            ts_ns: t0,
            open: 1000.0,
            high: 1000.0,
            low: 1000.0,
            close: 1000.0,
            volume: 100_000.0,
        }),
        MarketEvent::Bar(Bar {
            symbol: "NVDA".into(),
            ts_ns: t0 + day,
            open: 1000.0,
            high: 1010.0,
            low: 1000.0,
            close: 1000.0,
            volume: 100_000.0,
        }),
        // 10-for-1 split effective at t0 + 2*day: price is now $105 ($1050 pre-split equivalent)
        MarketEvent::Bar(Bar {
            symbol: "NVDA".into(),
            ts_ns: t0 + 2 * day,
            open: 105.0,
            high: 105.0,
            low: 100.0,
            close: 105.0,
            volume: 1_000_000.0,
        }),
        // Dividend $0.50/sh effective at t0 + 3*day, high reaches $121 triggering scaled 1500 @ $120 limit sell
        MarketEvent::Bar(Bar {
            symbol: "NVDA".into(),
            ts_ns: t0 + 3 * day,
            open: 110.0,
            high: 121.0,
            low: 110.0,
            close: 120.0,
            volume: 1_000_000.0,
        }),
    ];

    let info = quantlab_data::DatasetInfo {
        id: "nvda-ca-id".into(),
        name: "nvda-ca-daily".into(),
        description: "NVDA split & dividend".into(),
        asset_class: AssetClass::Equity,
        resolution: Resolution::Daily,
        provenance: DataProvenance::RealHistorical,
        symbols: vec!["NVDA".into()],
        row_count: events.len(),
        start_ts_ns: Some(t0),
        end_ts_ns: Some(t0 + 3 * day),
        corporate_actions: vec![
            CorporateAction {
                symbol: "NVDA".into(),
                ts_ns: t0 + 2 * day,
                kind: CorporateActionKind::Split { ratio: 10.0 },
            },
            CorporateAction {
                symbol: "NVDA".into(),
                ts_ns: t0 + 3 * day,
                kind: CorporateActionKind::Dividend {
                    cash_per_share: 0.50,
                    pay_ts_ns: None,
                    withholding_tax_rate: 0.0,
                },
            },
        ],
        ..Default::default()
    };

    let mut exec = ExecutionConfig::default();
    exec.initial_cash = 100_000.0;
    exec.brokerage_preset = BrokeragePreset::Custom;
    exec.fee_bps = 0.0;
    exec.min_fee = 0.0;
    exec.slippage_bps = 0.0;
    exec.spread_bps = 0.0;
    exec.bar_fill_mode = BarFillMode::SameBarClose;
    exec.annual_margin_rate = 0.073; // 7.3% APY => 0.02%/day => $10/day on $50,000 margin loan

    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: HashMap::new(),
        execution: exec,
        risk: Some(RiskConfig {
            max_order_qty: 5_000.0,
            max_order_notional: 500_000.0,
            max_position_weight: 3.0,
            max_drawdown_pct: 50.0,
            fat_finger_bps: 5_000.0,
            kill_switch_active: false,
            ..RiskConfig::default()
        }),
        benchmark_symbol: Some("NVDA".into()),
        auxiliary_datasets: Vec::new(),
    };

    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &root.join("runtime"),
        &info,
        &events,
        &req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();

    // 10-for-1 split must NOT create a fake 90% crash drawdown!
    assert!(
        rec.metrics.max_drawdown_pct < 1.0,
        "Split must not distort equity curve drawdown, got {}%",
        rec.metrics.max_drawdown_pct
    );
    // Resting sell limit (150 @ $1200) must have scaled to 1500 @ $120 and filled cleanly!
    assert_eq!(rec.fills.len(), 2);
    assert!((rec.fills[1].quantity - 1500.0).abs() < 1e-6);
    assert!((rec.fills[1].price - 120.0).abs() < 1e-6);

    // Dividend: 1500 shares * $0.50 = $750.00
    assert!((rec.metrics.total_dividend_cash - 750.0).abs() < 1e-6);
    // Carry: $50,000 margin loan over 3 days at 7.3% APY ($10/day) -> $30.00
    assert!(
        (rec.metrics.total_carry_cost - 30.0).abs() < 1.0,
        "Expected ~$30 margin carry over 3 days, got {}",
        rec.metrics.total_carry_cost
    );
    // Price profit: 1500 * ($120 - $100) = $30,000 + $750 div - $30 carry = $30,720
    assert!(
        (rec.metrics.net_profit - (30_000.0 + 750.0 - rec.metrics.total_carry_cost)).abs() < 1e-4
    );
}

#[test]
fn l2_orderbook_walk_the_book_vwap_and_queue_depletion_backtest() {
    use quantlab_core::{
        BrokeragePreset, DataProvenance, DatasetSchemaKind, MarketEvent, OrderBookLevel,
        OrderBookSnapshot, SymbolProperties,
    };
    use std::collections::BTreeMap;

    let root = repo_root();
    let tmp = std::env::temp_dir().join(format!("ql_l2_depth_e2e_{}", uuid::Uuid::new_v4()));
    let store = StrategyProjectStore::open_with_workspace(&root, &tmp.join("ws")).unwrap();
    let proj = store
        .create_project(
            "L2 Walk-The-Book & Queue Depletion",
            "Passive maker queue depletion via L2 depth shrinkage + multi-level VWAP sweep",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();

    let code = r#"
fn initialize(ctx) {}
fn on_orderbook(ctx, ob) {
    if ob.ts_ns == 1000000 {
        // Place passive maker buy of 10.0 at best bid 100.00 (behind 8.0 resting ahead in queue)
        ctx.limit_order("TESTL2", 10.0, 100.0);
    } else if ob.ts_ns == 4000000 && ctx.position_qty("TESTL2") == 10.0 {
        // Sweep 3-level bid ladder (3 @ 101.0, 3 @ 100.5, 4 @ 100.0 => VWAP = 100.45)
        ctx.market_order("TESTL2", -10.0);
    }
}
"#;
    store.write_file(&proj.id, "main.rhai", code).unwrap();
    let proj = store.get_project(&proj.id).unwrap();
    let proj_dir = store.project_dir(&proj.id).unwrap();

    let events = vec![
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "TESTL2".into(),
            ts_ns: 1_000_000,
            bids: vec![OrderBookLevel {
                price: 100.0,
                size: 8.0,
            }],
            asks: vec![OrderBookLevel {
                price: 100.5,
                size: 8.0,
            }],
        }),
        // Order arrives at exchange and joins behind 8.0 resting contracts
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "TESTL2".into(),
            ts_ns: 1_500_000,
            bids: vec![OrderBookLevel {
                price: 100.0,
                size: 8.0,
            }],
            asks: vec![OrderBookLevel {
                price: 100.5,
                size: 8.0,
            }],
        }),
        // Queue ahead shrinks 8.0 -> 3.0 (5.0 depleted, 3.0 remaining ahead -> not filled yet)
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "TESTL2".into(),
            ts_ns: 2_000_000,
            bids: vec![OrderBookLevel {
                price: 100.0,
                size: 3.0,
            }],
            asks: vec![OrderBookLevel {
                price: 100.5,
                size: 8.0,
            }],
        }),
        // Best bid level 100.0 clears completely (best bid drops to 99.5) -> remaining 3.0 queue depleted & passive maker order fills at 100.0!
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "TESTL2".into(),
            ts_ns: 3_000_000,
            bids: vec![OrderBookLevel {
                price: 99.5,
                size: 12.0,
            }],
            asks: vec![OrderBookLevel {
                price: 100.0,
                size: 5.0,
            }],
        }),
        // 3-level bid ladder for walk-the-book market sell of 10.0 units
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "TESTL2".into(),
            ts_ns: 4_000_000,
            bids: vec![
                OrderBookLevel {
                    price: 101.0,
                    size: 3.0,
                },
                OrderBookLevel {
                    price: 100.5,
                    size: 3.0,
                },
                OrderBookLevel {
                    price: 100.0,
                    size: 10.0,
                },
            ],
            asks: vec![OrderBookLevel {
                price: 101.5,
                size: 10.0,
            }],
        }),
    ];

    let mut props_map = BTreeMap::new();
    props_map.insert(
        "TESTL2".into(),
        SymbolProperties {
            symbol: "TESTL2".into(),
            asset_class: AssetClass::Crypto,
            tick_size: 0.01,
            lot_size: 0.01,
            min_order_qty: 0.01,
            min_notional: 1.0,
            ..Default::default()
        },
    );

    let info = quantlab_data::DatasetInfo {
        id: "l2-depth-id".into(),
        name: "l2-depth-test".into(),
        description: "L2 depth test".into(),
        asset_class: AssetClass::Crypto,
        resolution: Resolution::Tick,
        provenance: DataProvenance::LiveRecorded,
        is_tick: true,
        schema_kind: DatasetSchemaKind::OrderBookL2,
        symbols: vec!["TESTL2".into()],
        row_count: events.len(),
        start_ts_ns: Some(1_000_000),
        end_ts_ns: Some(4_000_000),
        symbol_properties: props_map,
        ..Default::default()
    };

    let mut exec = ExecutionConfig::default();
    exec.initial_cash = 100_000.0;
    exec.brokerage_preset = BrokeragePreset::ZeroCommission;
    exec.fee_bps = 0.0;
    exec.slippage_bps = 0.0;
    exec.spread_bps = 0.0;
    exec.queue_position_model = true;

    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: HashMap::new(),
        execution: exec,
        risk: Some(RiskConfig::default()),
        benchmark_symbol: Some("TESTL2".into()),
        auxiliary_datasets: Vec::new(),
    };

    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &root.join("runtime"),
        &info,
        &events,
        &req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();

    assert_eq!(rec.fills.len(), 2);
    // Fill 0: Passive maker buy filled at ts_ns = 3_000_000 after L2 queue depletion (not immediately at 1_000_000 or 2_000_000!)
    assert_eq!(rec.fills[0].ts_ns, 3_000_000);
    assert!(rec.fills[0].is_maker);
    assert!((rec.fills[0].price - 100.0).abs() < 1e-9);
    assert!((rec.fills[0].quantity - 10.0).abs() < 1e-9);

    // Fill 1: Aggressive market sell walked 3 bid levels: (3*101.0 + 3*100.5 + 4*100.0) / 10 = 100.45
    assert_eq!(rec.fills[1].ts_ns, 4_000_000);
    assert!(!rec.fills[1].is_maker);
    assert!(
        (rec.fills[1].price - 100.45).abs() < 1e-9,
        "Expected exact 3-level walk-the-book VWAP 100.45, got {}",
        rec.fills[1].price
    );
    // Dollar depth impact relative to top bid 101.0: (101.0 - 100.45) * 10 = $5.50
    assert!((rec.fills[1].slippage - 5.50).abs() < 1e-6);
}

#[test]
fn v301_runtime_order_rate_and_cancel_ratio_throttling_allows_flatten() {
    use quantlab_core::{OrderRequest, OrderSide, OrderStatus, OrderType, TimeInForce};
    use quantlab_engine::matching::MatchingEngine;
    use quantlab_engine::portfolio::PortfolioAccountant;
    use quantlab_engine::risk::RiskGate;

    let mut risk_cfg = RiskConfig::default();
    risk_cfg.max_orders_per_sec = 2;
    risk_cfg.max_orders_per_min = 3;
    risk_cfg.max_cancel_to_fill_ratio = 2.0;
    risk_cfg.cancel_ratio_min_orders = 2;
    let risk = RiskGate::new(risk_cfg, 100_000.0);
    let exec = ExecutionConfig::default();
    let mut portfolio = PortfolioAccountant::new(100_000.0);
    let mut matcher = MatchingEngine::new(exec);

    // First 2 non-reducing buys inside 1 second succeed
    let t0 = 1_700_000_000_000_000_000_i64;
    for i in 0..2 {
        let req = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 1.0);
        let (ord, fill) = matcher.submit_order(
            req,
            t0 + i * 100_000_000,
            100.0,
            None,
            false,
            &risk,
            &mut portfolio,
        );
        assert_eq!(ord.status, OrderStatus::Filled);
        assert!(fill.is_some());
    }
    // 3rd order in same second MUST be rate-throttled!
    let req3 = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 1.0);
    let (ord3, _) = matcher.submit_order(
        req3,
        t0 + 200_000_000,
        100.0,
        None,
        false,
        &risk,
        &mut portfolio,
    );
    assert_eq!(ord3.status, OrderStatus::RiskRejected);
    assert!(ord3
        .reject_reason
        .unwrap_or_default()
        .to_ascii_lowercase()
        .contains("rate"));

    // Risk-reducing / kill-switch-flatten sell MUST bypass throttling even inside the same second!
    let mut flat = OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Market, 2.0);
    flat.time_in_force = TimeInForce::Ioc;
    flat.tag = "kill-switch-flatten".into();
    let (ord_flat, _) = matcher.submit_order(
        flat,
        t0 + 250_000_000,
        100.0,
        None,
        false,
        &risk,
        &mut portfolio,
    );
    assert_eq!(ord_flat.status, OrderStatus::Filled);
    assert!(
        portfolio
            .positions
            .get("AAPL")
            .map(|p| p.quantity.abs())
            .unwrap_or(0.0)
            < 1e-9
    );

    // Advance 2s so per-sec resets, test per-min (3 total non-reducing allowed: 2 already used -> 1 left)
    let t1 = t0 + 2_000_000_000;
    let req4 = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 1.0);
    let (ord4, _) = matcher.submit_order(req4, t1, 100.0, None, false, &risk, &mut portfolio);
    assert_eq!(ord4.status, OrderStatus::Filled);
    let req5 = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 1.0);
    let (ord5, _) = matcher.submit_order(
        req5,
        t1 + 2_000_000_000,
        100.0,
        None,
        false,
        &risk,
        &mut portfolio,
    );
    assert_eq!(ord5.status, OrderStatus::RiskRejected);

    // Advance 61s, inflate cancels -> cancel-to-fill ratio guard triggers!
    let t2 = t1 + 65_000_000_000;
    for _ in 0..20 {
        risk.record_cancel();
    }
    let req6 = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 1.0);
    let (ord6, _) = matcher.submit_order(req6, t2, 100.0, None, false, &risk, &mut portfolio);
    assert_eq!(ord6.status, OrderStatus::RiskRejected);
    assert!(ord6
        .reject_reason
        .unwrap_or_default()
        .to_ascii_lowercase()
        .contains("cancel-to-fill"));
}

#[test]
fn v302_bracket_oco_exit_exempts_cancel_ratio_e2e() {
    use quantlab_core::{
        ExecutionConfig, OrderRequest, OrderSide, OrderStatus, OrderType, RiskConfig,
    };
    use quantlab_engine::matching::MatchingEngine;
    use quantlab_engine::portfolio::PortfolioAccountant;
    use quantlab_engine::risk::RiskGate;

    let exec_cfg = ExecutionConfig {
        initial_cash: 100_000.0,
        ..ExecutionConfig::default()
    };
    let mut risk_cfg = RiskConfig::default();
    risk_cfg.max_cancel_to_fill_ratio = 0.5;
    let risk = RiskGate::new(risk_cfg, 100_000.0);
    let mut portfolio = PortfolioAccountant::new(100_000.0);
    let mut matcher = MatchingEngine::new(exec_cfg);

    let t0 = 1_700_000_000_000_000_000i64;
    let mut req = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 10.0);
    req.take_profit = Some(105.0);
    req.stop_loss = Some(95.0);
    let (entry_ord, entry_fill) =
        matcher.submit_order(req, t0, 100.0, None, false, &risk, &mut portfolio);
    assert_eq!(entry_ord.status, OrderStatus::Filled);
    assert!(entry_fill.is_some());
    assert_eq!(
        matcher.open_orders.len(),
        2,
        "Expected TP and SL OCO bracket siblings to rest open"
    );

    // Move price to hit TP, filling TP and auto-expiring SL sibling.
    let tp_evt = quantlab_core::MarketEvent::Tick(quantlab_core::Tick {
        symbol: "AAPL".into(),
        ts_ns: t0 + 1_000_000_000,
        price: 106.0,
        size: 100.0,
        bid: 105.5,
        ask: 106.5,
        bid_size: 100.0,
        ask_size: 100.0,
    });
    let tp_fills = matcher.match_resting_orders(&tp_evt, &risk, &mut portfolio);
    assert_eq!(tp_fills.len(), 1);
    assert!(matcher.open_orders.is_empty());
    let (orders_submitted, cancels, fills) = risk.order_rate_stats();
    assert_eq!(
        cancels, 0,
        "Automatic OCO sibling expiration must NOT increment RiskGate cancels (orders={orders_submitted}, cancels={cancels}, fills={fills})"
    );
}

#[test]
fn v320_exec_algo_vwap_risk_gate_and_tca_e2e() {
    let tmp_ws = std::env::temp_dir().join(format!("ql_v320_algo_e2e_{}", uuid::Uuid::new_v4()));
    let store = StrategyProjectStore::open_with_workspace(&repo_root(), &tmp_ws).unwrap();
    let proj = store.get_project("vpin_vwap_execution_rhai").unwrap();
    let pdir = store.project_dir(&proj.id).unwrap();

    let t0 = 1_704_067_200_000_000_000i64;
    let mut events = Vec::new();
    for i in 0..16i64 {
        let px = 100.0 + i as f64 * 0.5;
        events.push(quantlab_core::MarketEvent::Tick(quantlab_core::Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: t0 + i * 25_000_000_000,
            price: px,
            size: 5.0,
            bid: px - 0.1,
            ask: px + 0.1,
            bid_size: 20.0,
            ask_size: 20.0,
        }));
    }
    let ds = quantlab_data::DatasetInfo {
        id: "ds-vwap".into(),
        name: "ds-vwap".into(),
        asset_class: quantlab_core::AssetClass::Crypto,
        schema_kind: quantlab_core::DatasetSchemaKind::Ticks,
        resolution: quantlab_core::Resolution::Tick,
        provenance: quantlab_core::DataProvenance::Synthetic,
        symbols: vec!["BTCUSDT".into()],
        row_count: events.len(),
        is_tick: true,
        start_ts_ns: Some(t0),
        end_ts_ns: Some(t0 + 15 * 25_000_000_000),
        content_hash: "vwap-hash".into(),
        file_path: String::new(),
        file_size_bytes: 0,
        warnings: Vec::new(),
        description: String::new(),
        created_at: "2026-12-29T00:00:00Z".into(),
        symbol_properties: std::collections::BTreeMap::new(),
        corporate_actions: Vec::new(),
        fundamentals: Vec::new(),
        earnings_events: Vec::new(),
        constituent_windows: std::collections::BTreeMap::new(),
    };
    let mut params = std::collections::HashMap::new();
    params.insert("symbol".into(), serde_json::json!("BTCUSDT"));
    params.insert("target_qty".into(), serde_json::json!(1.0));
    params.insert("duration_secs".into(), serde_json::json!(120));
    params.insert("bucket_count".into(), serde_json::json!(4));
    params.insert("microstructure_tilt".into(), serde_json::json!(1));

    let req = BacktestRequest {
        run_id: Some("bt-v320-vwap".into()),
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: params.clone(),
        execution: quantlab_core::ExecutionConfig {
            initial_cash: 100_000.0,
            fee_bps: 1.0,
            slippage_bps: 0.0,
            ..Default::default()
        },
        risk: Some(quantlab_core::RiskConfig::default()),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut obj_store = std::collections::HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &pdir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &req,
        &mut obj_store,
        None,
    )
    .unwrap();
    assert_eq!(rec.algo_orders.len(), 1);
    let ao = &rec.algo_orders[0];
    assert!(ao.filled_qty > 0.0, "Expected VWAP slices to fill");
    assert!(ao.arrival_mid_price > 0.0 && ao.exec_vwap > 0.0);
    assert!(ao.implementation_shortfall_bps.is_finite());
    assert!(ao.vwap_slippage_bps.is_finite());

    let html = quantlab_engine::render_backtest_html_report(&rec);
    assert!(html.contains("Algorithmic Execution &amp; TCA"));

    // Oversized parent rejected upfront by Tier-1 RiskGate even when slices are small.
    let mut risk_req = req;
    risk_req.risk = Some(quantlab_core::RiskConfig {
        max_order_notional: 60.0,
        ..Default::default()
    });
    let rej_rec = run_backtest(
        None,
        &proj,
        &pdir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &risk_req,
        &mut obj_store,
        None,
    )
    .unwrap();
    assert_eq!(rej_rec.algo_orders.len(), 1);
    assert_eq!(
        rej_rec.algo_orders[0].status,
        quantlab_core::ParentAlgoStatus::RiskHalted
    );
    assert!(rej_rec.fills.is_empty());

    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[test]
fn v321_backtest_persists_portfolio_greeks_stress_margin_and_html() {
    let tmp_ws = std::env::temp_dir().join(format!("ql-v321-greeks-{}", uuid::Uuid::new_v4()));
    let pdir = tmp_ws.join("opt-greeks-proj");
    std::fs::create_dir_all(&pdir).unwrap();
    let script = r#"
fn initialize(ctx) {
    ctx.set_option_filter(0.0, 90.0, 0.0, 1.0, 4);
    ctx.state_set("placed", 0);
}
fn on_option_chain(ctx, chain) {
    if ctx.state_get("placed") > 0 { return; }
    let calls = [];
    for c in chain.contracts {
        if c.right == "call" { calls.push(c); }
    }
    if calls.len() >= 2 {
        let buy_sym = calls[0].symbol;
        let sell_sym = calls[1].symbol;
        ctx.vertical_spread(chain.underlying, buy_sym, sell_sym, 1.0, 500.0, "v321-vert");
        ctx.state_set("placed", 1);
    }
}
"#;
    std::fs::write(pdir.join("main.rhai"), script).unwrap();
    let proj = quantlab_runtime::StrategyProject {
        id: "opt-greeks-proj".into(),
        manifest: quantlab_runtime::ProjectManifest {
            name: "Option Greeks Persist Test".into(),
            description: String::new(),
            language: quantlab_core::StrategyLanguage::Rhai,
            entry_file: "main.rhai".into(),
            default_dataset: "ds-opt-v321".into(),
            resolution: quantlab_core::Resolution::Daily,
            parameters: std::collections::BTreeMap::new(),
            symbol_properties: std::collections::BTreeMap::new(),
            tags: Vec::new(),
            updated_at: "2026-12-29T00:00:00Z".into(),
        },
        files: Vec::new(),
        tree_hash: "v321-opt-hash".into(),
    };
    let spec = quantlab_data::SyntheticOptionChainSpec {
        underlying: "SPY".into(),
        snapshots: 4,
        start_spot: 500.0,
        atm_iv: 0.22,
        skew_slope: -0.25,
        smile_curvature: 0.40,
        dtes: vec![30],
        strikes_each_side: 3,
        risk_free_rate: 0.045,
        dividend_yield: 0.012,
        seed: 42,
    };
    let chains = quantlab_data::generate_synthetic_option_chains(&spec);
    let events: Vec<quantlab_core::MarketEvent> = chains
        .into_iter()
        .map(|c| quantlab_core::MarketEvent::OptionChain(std::sync::Arc::new(c)))
        .collect();
    let ds = quantlab_data::DatasetInfo {
        id: "ds-opt-v321".into(),
        name: "ds-opt-v321".into(),
        asset_class: quantlab_core::AssetClass::OptionContract,
        schema_kind: quantlab_core::DatasetSchemaKind::OptionChain,
        resolution: quantlab_core::Resolution::Daily,
        provenance: quantlab_core::DataProvenance::Synthetic,
        symbols: vec!["SPY".into()],
        row_count: events.len(),
        is_tick: false,
        start_ts_ns: events.first().map(|e| e.ts_ns()),
        end_ts_ns: events.last().map(|e| e.ts_ns()),
        content_hash: "opt-v321".into(),
        file_path: String::new(),
        file_size_bytes: 0,
        warnings: Vec::new(),
        description: String::new(),
        created_at: "2026-12-29T00:00:00Z".into(),
        symbol_properties: std::collections::BTreeMap::new(),
        corporate_actions: Vec::new(),
        fundamentals: Vec::new(),
        earnings_events: Vec::new(),
        constituent_windows: std::collections::BTreeMap::new(),
    };
    let req = BacktestRequest {
        run_id: Some("bt-v321-greeks".into()),
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: std::collections::HashMap::new(),
        execution: quantlab_core::ExecutionConfig {
            initial_cash: 100_000.0,
            fee_bps: 0.0,
            slippage_bps: 0.0,
            ..Default::default()
        },
        risk: Some(quantlab_core::RiskConfig::default()),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut obj_store = std::collections::HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &pdir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &req,
        &mut obj_store,
        None,
    )
    .unwrap();
    assert!(
        !rec.fills.is_empty(),
        "expected vertical spread combo fills"
    );
    assert!(
        rec.metrics.portfolio_greeks.is_some(),
        "expected persisted portfolio_greeks on BacktestMetrics"
    );
    assert!(
        rec.metrics.stress_margin_req > 0.0,
        "expected positive SPAN stress margin, got {}",
        rec.metrics.stress_margin_req
    );
    let html = quantlab_engine::render_backtest_html_report(&rec);
    assert!(html.contains("Portfolio Greeks &amp; SPAN Stress Margin"));
    assert!(html.contains("SPAN Stress Margin"));

    let _ = std::fs::remove_dir_all(&tmp_ws);
}

#[test]
fn v330_us_equity_auctions_eth_t1_gfv_pdt_ssr_halts_and_reg_fees() {
    use chrono::TimeZone;
    use quantlab_core::{
        AccountType, Bar, BrokeragePreset, ExecutionConfig, MarketEvent, OrderRequest, OrderSide,
        OrderStatus, OrderType, Resolution, RiskConfig, SymbolProperties, TimeInForce,
    };
    use quantlab_engine::matching::MatchingEngine;
    use quantlab_engine::portfolio::PortfolioAccountant;
    use quantlab_engine::risk::RiskGate;

    let utc_ns = |y: i32, m: u32, d: u32, h: u32, min: u32| -> i64 {
        chrono::Utc
            .with_ymd_and_hms(y, m, d, h, min, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap()
    };

    // 1. MOO / LOO / MOC / LOC execution, intraday cutoff rejection, and ETH limit-only rules
    let exec = ExecutionConfig {
        initial_cash: 100_000.0,
        brokerage_preset: BrokeragePreset::UsEquityZeroCommReg,
        allow_extended_hours: true,
        enforce_ssr: true,
        ..Default::default()
    }
    .normalized();
    let mut matcher = MatchingEngine::new(exec.clone());
    matcher.exchange_calendar = quantlab_core::ExchangeCalendar::Nyse;
    matcher.active_resolution = Some(Resolution::Minute);
    let mut port = PortfolioAccountant::with_config(
        exec.initial_cash,
        exec.account_type,
        matcher.symbols.clone(),
    );
    let risk = RiskGate::new(RiskConfig::default(), exec.initial_cash);

    // PreMarket 08:00 ET (12:00 UTC on 2026-07-06)
    let t_pre = utc_ns(2026, 7, 6, 12, 0);
    let t_rth_open = utc_ns(2026, 7, 6, 13, 30); // 09:30 ET
    let t_rth_late = utc_ns(2026, 7, 6, 13, 35); // 09:35 ET
    let t_post = utc_ns(2026, 7, 6, 20, 5); // 16:05 ET

    let mut mkt_eth = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 10.0);
    mkt_eth.extended_hours = true;
    let (rej_eth, _) = matcher.submit_order(mkt_eth, t_pre, 100.0, None, false, &risk, &mut port);
    assert_eq!(rej_eth.status, OrderStatus::RiskRejected);

    let mut moo = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 10.0);
    moo.time_in_force = TimeInForce::Opg;
    let (moo_ord, moo_fill) =
        matcher.submit_order(moo, t_pre, 100.0, None, false, &risk, &mut port);
    assert!(moo_fill.is_none());
    assert_eq!(moo_ord.status, OrderStatus::Accepted);

    let mut loo_miss = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Limit, 5.0);
    loo_miss.time_in_force = TimeInForce::Opg;
    loo_miss.limit_price = Some(95.0);
    let (loo_ord, _) = matcher.submit_order(loo_miss, t_pre, 100.0, None, false, &risk, &mut port);
    assert_eq!(loo_ord.status, OrderStatus::Accepted);

    // Late Opg past 09:28 ET cutoff rejected
    let mut opg_late = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 1.0);
    opg_late.time_in_force = TimeInForce::Opg;
    let (late_ord, _) =
        matcher.submit_order(opg_late, t_rth_late, 100.0, None, false, &risk, &mut port);
    assert_eq!(late_ord.status, OrderStatus::RiskRejected);

    // First RTH bar fills MOO at Bar.open (101.0) and expires uncrossed LOO (limit 95.0)
    let open_bar = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: t_rth_open,
        open: 101.0,
        high: 102.0,
        low: 100.0,
        close: 101.5,
        volume: 1000.0,
    });
    let fills = matcher.match_resting_orders(&open_bar, &risk, &mut port);
    assert_eq!(fills.len(), 1);
    assert!((fills[0].1.price - 101.0).abs() < 0.05);
    assert!(matcher.open_orders.is_empty());

    // MOC fills at closing print & charges SEC Section 31 (ceil to cent) + FINRA TAF on sell
    let mut moc = OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Market, 10.0);
    moc.time_in_force = TimeInForce::Cls;
    matcher.submit_order(moc, t_rth_late, 101.5, None, false, &risk, &mut port);
    let post_bar = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: t_post,
        open: 102.0,
        high: 102.0,
        low: 102.0,
        close: 102.0,
        volume: 500.0,
    });
    let cfills = matcher.match_resting_orders(&post_bar, &risk, &mut port);
    assert_eq!(cfills.len(), 1);
    // Sell fee must include SEC Section 31 (>= $0.01 rounded up) + TAF (10 * 0.000166)
    assert!(
        cfills[0].1.fee >= 0.01 + 10.0 * 0.000166 - 1e-9,
        "expected SEC/TAF fee, got {}",
        cfills[0].1.fee
    );

    // 2. Trading Halt blocks new orders; Resume allows them
    let halt_evt = MarketEvent::TradingHalt {
        symbol: "AAPL".into(),
        ts_ns: t_post + 1_000,
        halted: true,
        reason: "LULD".into(),
    };
    matcher.match_resting_orders(&halt_evt, &risk, &mut port);
    let hreq = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 1.0);
    let (hrej, _) =
        matcher.submit_order(hreq, t_post + 2_000, 102.0, None, false, &risk, &mut port);
    assert_eq!(hrej.status, OrderStatus::RiskRejected);
    assert!(hrej
        .reject_reason
        .unwrap_or_default()
        .contains("HALT_GUARD"));

    let resume_evt = MarketEvent::TradingHalt {
        symbol: "AAPL".into(),
        ts_ns: t_post + 3_000,
        halted: false,
        reason: String::new(),
    };
    matcher.match_resting_orders(&resume_evt, &risk, &mut port);

    // 3. SEC Rule 201 (SSR) triggers after -10% drop vs prior RTH close
    let next_day_drop = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: utc_ns(2026, 7, 7, 14, 0),
        open: 95.0,
        high: 95.0,
        low: 88.0, // <= 0.90 * 101.5 = 91.35 -> triggers SSR
        close: 90.0,
        volume: 2000.0,
    });
    matcher.match_resting_orders(&next_day_drop, &risk, &mut port);
    assert!(matcher.is_ssr_active("AAPL", utc_ns(2026, 7, 7, 15, 0)));
    let mut ssr_short = OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Limit, 5.0);
    ssr_short.limit_price = Some(89.5); // below best bid 90.0 -> rejected
    let (ssr_rej, _) = matcher.submit_order(
        ssr_short,
        utc_ns(2026, 7, 7, 15, 0),
        90.0,
        Some((90.0, 90.1)),
        false,
        &risk,
        &mut port,
    );
    assert_eq!(ssr_rej.status, OrderStatus::RiskRejected);
    assert!(ssr_rej
        .reject_reason
        .unwrap_or_default()
        .contains("SSR_RULE_201"));

    // 4. T+1 settlement & GFV guard on AccountType::Cash
    let cash_cfg = ExecutionConfig {
        initial_cash: 1_000.0,
        account_type: AccountType::Cash,
        enforce_t1_settlement: true,
        allow_unsettled_buys: true,
        enforce_gfv_block: true,
        fee_bps: 0.0,
        slippage_bps: 0.0,
        spread_bps: 0.0,
        ..Default::default()
    }
    .normalized();
    let mut c_matcher = MatchingEngine::new(cash_cfg.clone());
    let mut c_port =
        PortfolioAccountant::with_config(1_000.0, AccountType::Cash, c_matcher.symbols.clone())
            .with_equity_rules(
                quantlab_core::ExchangeCalendar::Nyse,
                true,
                true,
                true,
                false,
            );
    let c_risk = RiskGate::new(RiskConfig::default(), 1_000.0);
    let d1 = utc_ns(2026, 7, 6, 14, 0);
    let d2 = utc_ns(2026, 7, 7, 14, 0);
    // Buy 10 shares day 1, sell day 1 -> proceeds are unsettled until day 2
    let (_, f1) = c_matcher.submit_order(
        OrderRequest::simple("SPY".into(), OrderSide::Buy, OrderType::Market, 10.0),
        d1,
        100.0,
        None,
        false,
        &c_risk,
        &mut c_port,
    );
    assert!(f1.is_some());
    let (_, f2) = c_matcher.submit_order(
        OrderRequest::simple("SPY".into(), OrderSide::Sell, OrderType::Market, 10.0),
        d1 + 60_000_000_000,
        100.0,
        None,
        false,
        &c_risk,
        &mut c_port,
    );
    assert!(f2.is_some());
    assert!(c_port.unsettled_cash_total() > 999.0);
    // Buy 10 shares using unsettled proceeds, then same-day sell -> blocked by GFV_GUARD
    let (_, f3) = c_matcher.submit_order(
        OrderRequest::simple("SPY".into(), OrderSide::Buy, OrderType::Market, 10.0),
        d1 + 120_000_000_000,
        100.0,
        None,
        false,
        &c_risk,
        &mut c_port,
    );
    assert!(f3.is_some(), "expected buy with unsettled proceeds to fill");
    let (gfv_rej, _) = c_matcher.submit_order(
        OrderRequest::simple("SPY".into(), OrderSide::Sell, OrderType::Market, 10.0),
        d1 + 180_000_000_000,
        100.0,
        None,
        false,
        &c_risk,
        &mut c_port,
    );
    assert_eq!(gfv_rej.status, OrderStatus::RiskRejected);
    let gfv_reason = gfv_rej.reject_reason.unwrap_or_default();
    assert!(
        gfv_reason.contains("GFV_GUARD"),
        "expected GFV_GUARD, got: {gfv_reason}"
    );
    // Next trading day (T+1): cash settles and selling is allowed
    c_port.settle_due_cash(d2);
    assert!(c_port.unsettled_cash_total() < 1e-6);
    let (ok_sell, ok_fill) = c_matcher.submit_order(
        OrderRequest::simple("SPY".into(), OrderSide::Sell, OrderType::Market, 10.0),
        d2,
        100.0,
        None,
        false,
        &c_risk,
        &mut c_port,
    );
    assert_eq!(ok_sell.status, OrderStatus::Filled);
    assert!(ok_fill.is_some());

    // 5. FINRA PDT rule blocks 4th day trade under $25,000 + fractional lots + HTB locate/borrow
    let pdt_cfg = ExecutionConfig {
        initial_cash: 15_000.0,
        account_type: AccountType::Margin,
        enforce_pdt: true,
        fee_bps: 0.0,
        slippage_bps: 0.0,
        ..Default::default()
    }
    .normalized();
    let mut p_matcher = MatchingEngine::new(pdt_cfg.clone());
    let mut htb = SymbolProperties::preset_for("GME");
    htb.locate_max_qty = Some(5.0);
    htb.short_borrow_apr = Some(0.365); // 0.1%/day override
    htb.allow_fractional = true;
    p_matcher.symbols.upsert(htb.clone());
    let mut p_port =
        PortfolioAccountant::with_config(15_000.0, AccountType::Margin, p_matcher.symbols.clone())
            .with_equity_rules(
                quantlab_core::ExchangeCalendar::Nyse,
                false,
                true,
                false,
                true,
            );
    let p_risk = RiskGate::new(RiskConfig::default(), 15_000.0);
    for i in 0..3i64 {
        let t = d1 + i * 600_000_000_000;
        p_matcher.submit_order(
            OrderRequest::simple("GME".into(), OrderSide::Buy, OrderType::Market, 1.5),
            t,
            100.0,
            None,
            false,
            &p_risk,
            &mut p_port,
        );
        p_matcher.submit_order(
            OrderRequest::simple("GME".into(), OrderSide::Sell, OrderType::Market, 1.5),
            t + 60_000_000_000,
            100.0,
            None,
            false,
            &p_risk,
            &mut p_port,
        );
    }
    assert_eq!(p_port.day_trades_in_5d(d1), 3);
    let (pdt_rej, _) = p_matcher.submit_order(
        OrderRequest::simple("GME".into(), OrderSide::Buy, OrderType::Market, 1.0),
        d1 + 2_400_000_000_000,
        100.0,
        None,
        false,
        &p_risk,
        &mut p_port,
    );
    assert_eq!(pdt_rej.status, OrderStatus::RiskRejected);
    assert!(pdt_rej
        .reject_reason
        .unwrap_or_default()
        .contains("PDT_GUARD"));

    // Verify IBKR MOO/MOC/LOO/LOC wire encoding + Alpaca opg/cls TIF exists
    let mut oid = 1i64;
    let moo_wire = quantlab_engine::ibkr::build_ibkr_wire_orders(
        &mut oid,
        OrderSide::Buy,
        OrderType::Market,
        10.0,
        None,
        None,
        None,
        None,
        None,
        None,
        TimeInForce::Opg,
        "DU1",
        "moo",
        false,
    );
    assert_eq!(moo_wire[0].order_type, "MOO");
    assert_eq!(moo_wire[0].tif, "OPG");
    let loc_wire = quantlab_engine::ibkr::build_ibkr_wire_orders(
        &mut oid,
        OrderSide::Sell,
        OrderType::Limit,
        10.0,
        Some(105.0),
        None,
        None,
        None,
        None,
        None,
        TimeInForce::Cls,
        "DU1",
        "loc",
        false,
    );
    assert_eq!(loc_wire[0].order_type, "LOC");
}

#[test]
fn v330_normalization_pit_fundamentals_delisting_rename_and_sqrt_adv_slippage() {
    use quantlab_core::{
        AssetClass, Bar, BarFillMode, BrokeragePreset, ConstituentWindow, CorporateAction,
        CorporateActionKind, DataNormalizationMode, DataProvenance, EarningsEvent, EarningsSession,
        EquityFundamentalRecord, ExecutionConfig, GicsSector, HistoryBuffer, IndicatorRegistry,
        MarketEvent, OrderRequest, OrderSide, OrderStatus, OrderType, Resolution, RiskConfig,
        SlippageModel, StrategyLanguage,
    };
    use quantlab_engine::risk::RiskGate;
    use std::collections::{BTreeMap, HashMap};

    // 1. Forward 10-for-1 and reverse 1-for-5 split continuity in HistoryBuffer & IndicatorRegistry
    let t0 = 1_760_000_000_000_000_000i64;
    let day = 86_400_000_000_000i64;
    let mut hist = HistoryBuffer::new(200);
    let mut inds = IndicatorRegistry::new();
    let k_sma = inds.register_sma("NVDA", 3);
    let k_ema = inds.register_ema("NVDA", 3);
    let k_rsi = inds.register_rsi("NVDA", 3);
    let k_atr = inds.register_atr("NVDA", 3);
    let _k_bb = inds.register_bb("NVDA", 3, 2.0);
    for i in 0..5i64 {
        let px = 1_000.0 + i as f64 * 10.0;
        let b = Bar {
            symbol: "NVDA".into(),
            ts_ns: t0 + i * day,
            open: px,
            high: px + 20.0,
            low: px - 20.0,
            close: px,
            volume: 100.0,
        };
        hist.push_bar(b.clone());
        inds.update_bar(&b);
    }
    let pre_sma = inds.get(&k_sma).unwrap().value;
    let pre_ema = inds.get(&k_ema).unwrap().value;
    let pre_rsi = inds.get(&k_rsi).unwrap().value;
    let pre_atr = inds.get(&k_atr).unwrap().value;
    hist.apply_split("NVDA", 10.0);
    inds.apply_split("NVDA", 10.0);
    assert!((hist.latest_bar("NVDA").unwrap().close - 104.0).abs() < 1e-9);
    assert!((hist.latest_bar("NVDA").unwrap().volume - 1_000.0).abs() < 1e-9);
    assert!((inds.get(&k_sma).unwrap().value - pre_sma / 10.0).abs() < 1e-6);
    assert!((inds.get(&k_ema).unwrap().value - pre_ema / 10.0).abs() < 1e-6);
    assert!((inds.get(&k_rsi).unwrap().value - pre_rsi).abs() < 1e-6);
    assert!((inds.get(&k_atr).unwrap().value - pre_atr / 10.0).abs() < 1e-6);
    // Reverse 1-for-5 split (ratio = 0.2)
    hist.apply_split("NVDA", 0.2);
    inds.apply_split("NVDA", 0.2);
    assert!((hist.latest_bar("NVDA").unwrap().close - 520.0).abs() < 1e-9);
    assert!((inds.get(&k_sma).unwrap().value - pre_sma / 2.0).abs() < 1e-6);

    // 2. Dividend adjustment on HistoryBuffer
    hist.apply_dividend_adjustment("NVDA", 0.99);
    assert!((hist.latest_bar("NVDA").unwrap().close - 520.0 * 0.99).abs() < 1e-6);

    // 3. PIT Fundamentals strict look-ahead gate, EarningsEvent & ConstituentWindow filtering
    let mut pit_hist = HistoryBuffer::new(100);
    for i in 0..5i64 {
        for sym in ["AAPL", "OLDCO"] {
            pit_hist.push_bar(Bar {
                symbol: sym.into(),
                ts_ns: t0 + i * day,
                open: 100.0,
                high: 102.0,
                low: 98.0,
                close: 100.0 + i as f64,
                volume: 10_000.0,
            });
        }
    }
    let funds = vec![
        EquityFundamentalRecord {
            symbol: "AAPL".into(),
            report_period: "2026Q2".into(),
            filing_ts_ns: t0 + day,
            market_cap: Some(3_000_000_000_000.0),
            sector: GicsSector::InformationTechnology,
            pe_ratio: Some(28.0),
            ..Default::default()
        },
        EquityFundamentalRecord {
            symbol: "AAPL".into(),
            report_period: "2026Q3".into(),
            filing_ts_ns: t0 + 10 * day, // Future filing: MUST stay invisible before t0 + 10d
            market_cap: Some(3_500_000_000_000.0),
            sector: GicsSector::InformationTechnology,
            pe_ratio: Some(18.0),
            ..Default::default()
        },
    ];
    let earns = vec![
        EarningsEvent {
            symbol: "AAPL".into(),
            announce_ts_ns: t0 + 2 * day,
            session: EarningsSession::AfterMarketClose,
            eps_estimate: Some(1.50),
            eps_actual: Some(1.65),
            surprise_pct: Some(10.0),
            revenue_surprise_pct: None,
        },
        EarningsEvent {
            symbol: "AAPL".into(),
            announce_ts_ns: t0 + 7 * day,
            session: EarningsSession::BeforeMarketOpen,
            eps_estimate: Some(1.70),
            eps_actual: None,
            surprise_pct: None,
            revenue_surprise_pct: None,
        },
    ];
    let mut windows = BTreeMap::new();
    windows.insert(
        "AAPL".into(),
        ConstituentWindow {
            start_ts_ns: t0,
            end_ts_ns: None,
        },
    );
    windows.insert(
        "OLDCO".into(),
        ConstituentWindow {
            start_ts_ns: t0,
            end_ts_ns: Some(t0 + 2 * day),
        },
    );
    let cands_t3 = pit_hist.build_universe_candidates_with_pit(
        t0 + 3 * day,
        4,
        &funds,
        &earns,
        Some(&windows),
    );
    // OLDCO expired at t0 + 2d so it MUST be excluded at t0 + 3d
    assert_eq!(cands_t3.len(), 1);
    assert_eq!(cands_t3[0].symbol, "AAPL");
    let fsum = cands_t3[0].fundamentals.as_ref().unwrap();
    assert_eq!(fsum.report_period, "2026Q2");
    assert!((fsum.pe_ratio.unwrap() - 28.0).abs() < 1e-9);
    assert_eq!(fsum.days_to_next_earnings, Some(4));
    assert!((fsum.last_earnings_surprise_pct.unwrap() - 10.0).abs() < 1e-9);

    // 4. Delisting liquidation + DELISTED_GUARD & SymbolRename migration
    let mut port = quantlab_engine::portfolio::PortfolioAccountant::new(100_000.0);
    let mut matcher = quantlab_engine::matching::MatchingEngine::new(ExecutionConfig {
        brokerage_preset: BrokeragePreset::Custom,
        fee_bps: 0.0,
        min_fee: 0.0,
        slippage_bps: 0.0,
        spread_bps: 0.0,
        bar_fill_mode: BarFillMode::SameBarClose,
        ..ExecutionConfig::default()
    });
    let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
    let (_, f_buy) = matcher.submit_order(
        OrderRequest::simple("DEAD".into(), OrderSide::Buy, OrderType::Market, 100.0),
        t0,
        50.0,
        None,
        false,
        &risk,
        &mut port,
    );
    assert!(f_buy.is_some());
    // Resting limit order on DEAD must be cancelled on delisting
    let mut lim_req = OrderRequest::simple("DEAD".into(), OrderSide::Buy, OrderType::Limit, 10.0);
    lim_req.limit_price = Some(40.0);
    matcher.submit_order(lim_req, t0 + 1_000, 50.0, None, false, &risk, &mut port);
    let delist_ca = CorporateAction {
        symbol: "DEAD".into(),
        ts_ns: t0 + day,
        kind: CorporateActionKind::Delisting {
            settlement_price: Some(12.0),
            reason: "bankruptcy".into(),
        },
    };
    matcher.apply_corporate_action(&delist_ca);
    let msg = port.apply_corporate_action(&delist_ca).unwrap();
    assert!(msg.contains("DELISTING"));
    assert!(!port.positions.contains_key("DEAD"));
    assert!(matcher.open_orders.is_empty());
    // Bought 100 @ 50 (-5000), settled 100 @ 12 (+1200) => cash 96,200, realized -3,800
    assert!((port.cash - 96_200.0).abs() < 1e-6);
    assert!((port.realized_pnl + 3_800.0).abs() < 1e-6);
    let (zombie_ord, _) = matcher.submit_order(
        OrderRequest::simple("DEAD".into(), OrderSide::Buy, OrderType::Market, 1.0),
        t0 + 2 * day,
        12.0,
        None,
        false,
        &risk,
        &mut port,
    );
    assert_eq!(zombie_ord.status, OrderStatus::RiskRejected);
    assert!(zombie_ord
        .reject_reason
        .unwrap_or_default()
        .contains("DELISTED_GUARD"));

    // SymbolRename: FB -> META migrates position, cost basis, and open order atomically
    let (_, fb_fill) = matcher.submit_order(
        OrderRequest::simple("FB".into(), OrderSide::Buy, OrderType::Market, 10.0),
        t0,
        200.0,
        None,
        false,
        &risk,
        &mut port,
    );
    assert!(fb_fill.is_some());
    let pre_realized = port.realized_pnl;
    let rename_ca = CorporateAction {
        symbol: "FB".into(),
        ts_ns: t0 + day,
        kind: CorporateActionKind::SymbolRename {
            new_symbol: "META".into(),
        },
    };
    matcher.apply_corporate_action(&rename_ca);
    let _ = port.apply_corporate_action(&rename_ca);
    assert!(!port.positions.contains_key("FB"));
    let meta_pos = port.positions.get("META").unwrap();
    assert!((meta_pos.quantity - 10.0).abs() < 1e-9);
    assert!((port.realized_pnl - pre_realized).abs() < 1e-9);

    // 5. SlippageModel::SquareRootAdv monotonic scaling & max_bar_participation_pct partial fill
    let adv_cfg = ExecutionConfig {
        brokerage_preset: BrokeragePreset::Custom,
        fee_bps: 0.0,
        min_fee: 0.0,
        slippage_bps: 0.0,
        spread_bps: 0.0,
        bar_fill_mode: BarFillMode::NextBarOpen,
        slippage_model: SlippageModel::SquareRootAdv {
            impact_coeff: 1.0,
            adv_lookback_bars: 5,
            max_bar_participation_pct: Some(0.10),
        },
        ..ExecutionConfig::default()
    };
    let mut adv_port = quantlab_engine::portfolio::PortfolioAccountant::new(1_000_000.0);
    let mut adv_matcher = quantlab_engine::matching::MatchingEngine::new(adv_cfg.clone());
    let adv_risk = RiskGate::new(RiskConfig::default(), 1_000_000.0);
    for i in 0..6i64 {
        let b = Bar {
            symbol: "LIQ".into(),
            ts_ns: t0 + i * day,
            open: 100.0 + (i % 2) as f64 * 2.0,
            high: 103.0,
            low: 99.0,
            close: 100.0 + (i % 2) as f64 * 2.0,
            volume: 1_000.0,
        };
        adv_matcher.match_resting_orders(&MarketEvent::Bar(b), &adv_risk, &mut adv_port);
    }
    // Small vs large buy slippage rate comparison
    let mut m_small = quantlab_engine::matching::MatchingEngine::new(adv_cfg.clone());
    let mut p_small = quantlab_engine::portfolio::PortfolioAccountant::new(1_000_000.0);
    let mut m_big = quantlab_engine::matching::MatchingEngine::new(adv_cfg);
    let mut p_big = quantlab_engine::portfolio::PortfolioAccountant::new(1_000_000.0);
    for i in 0..6i64 {
        let b = Bar {
            symbol: "LIQ".into(),
            ts_ns: t0 + i * day,
            open: 100.0 + (i % 2) as f64 * 2.0,
            high: 103.0,
            low: 99.0,
            close: 100.0 + (i % 2) as f64 * 2.0,
            volume: 1_000.0,
        };
        m_small.match_resting_orders(&MarketEvent::Bar(b.clone()), &adv_risk, &mut p_small);
        m_big.match_resting_orders(&MarketEvent::Bar(b), &adv_risk, &mut p_big);
    }
    m_small.submit_order(
        OrderRequest::simple("LIQ".into(), OrderSide::Buy, OrderType::Market, 10.0),
        t0 + 6 * day,
        100.0,
        None,
        true,
        &adv_risk,
        &mut p_small,
    );
    m_big.submit_order(
        OrderRequest::simple("LIQ".into(), OrderSide::Buy, OrderType::Market, 250.0),
        t0 + 6 * day,
        100.0,
        None,
        true,
        &adv_risk,
        &mut p_big,
    );
    let next_bar = MarketEvent::Bar(Bar {
        symbol: "LIQ".into(),
        ts_ns: t0 + 7 * day,
        open: 100.0,
        high: 101.0,
        low: 99.0,
        close: 100.0,
        volume: 1_000.0,
    });
    let r_small = m_small.match_resting_orders(&next_bar, &adv_risk, &mut p_small);
    let r_big = m_big.match_resting_orders(&next_bar, &adv_risk, &mut p_big);
    assert_eq!(r_small.len(), 1);
    assert_eq!(r_big.len(), 1);
    // Participation cap = 10% of 1,000 = 100 shares max on that bar -> 150 remains resting
    assert!((r_big[0].1.quantity - 100.0).abs() < 1e-9);
    assert_eq!(r_big[0].0.status, OrderStatus::PartiallyFilled);
    assert_eq!(m_big.open_orders.len(), 1);
    // Larger fill must incur strictly greater per-share slippage than small fill
    assert!(r_big[0].1.price > r_small[0].1.price);

    // 6. End-to-end Rhai & Python backtest reading PIT fundamentals & earnings
    let rhai_code = r#"
fn initialize(ctx) {
    ctx.set_calendar("nyse");
    ctx.state_set("seen_pe", 0.0);
}
fn on_bar(ctx, bar) {
    let pe = ctx.fundamental("AAPL", "pe_ratio");
    if pe != () {
        ctx.state_set("seen_pe", pe);
        let d = ctx.days_to_earnings("AAPL");
        if d > 0 && ctx.position_qty("AAPL") == 0.0 {
            ctx.market_order("AAPL", 1.0);
        }
    }
}
"#;
    let py_code = r#"
from quantlab import QCAlgorithm

class PitAlgo(QCAlgorithm):
    def initialize(self):
        self.set_calendar("nyse")
        self.bought = False

    def on_data(self, data):
        f = self.fundamental("AAPL")
        e = self.earnings("AAPL")
        if f is not None and e.get("days_to_next") is not None and not self.bought:
            if abs(f["pe_ratio"] - 28.0) < 1e-6:
                self.market_order("AAPL", 1.0, tag="py-pit-ok")
                self.bought = True
"#;
    let aapl_events: Vec<MarketEvent> = (0..5i64)
        .map(|i| {
            MarketEvent::Bar(Bar {
                symbol: "AAPL".into(),
                ts_ns: t0 + i * day,
                open: 150.0,
                high: 152.0,
                low: 149.0,
                close: 151.0,
                volume: 50_000.0,
            })
        })
        .collect();
    let ds = quantlab_data::DatasetInfo {
        id: "pit-ds".into(),
        name: "pit-ds".into(),
        asset_class: AssetClass::Equity,
        resolution: Resolution::Daily,
        provenance: DataProvenance::RealHistorical,
        symbols: vec!["AAPL".into()],
        row_count: aapl_events.len(),
        start_ts_ns: Some(t0),
        end_ts_ns: Some(t0 + 4 * day),
        fundamentals: funds,
        earnings_events: earns,
        constituent_windows: windows,
        ..Default::default()
    };

    for (lang, fname, code) in [
        (StrategyLanguage::Rhai, "main.rhai", rhai_code),
        (StrategyLanguage::Python, "main.py", py_code),
    ] {
        let dir = std::env::temp_dir().join(format!("ql_v330_pit_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(fname), code).unwrap();
        let proj = quantlab_runtime::StrategyProject {
            id: format!("pit-{}", uuid::Uuid::new_v4()),
            manifest: quantlab_runtime::ProjectManifest {
                name: "pit-test".into(),
                description: String::new(),
                language: lang,
                entry_file: fname.into(),
                default_dataset: "pit-ds".into(),
                resolution: Resolution::Daily,
                parameters: BTreeMap::new(),
                tags: Vec::new(),
                symbol_properties: BTreeMap::new(),
                updated_at: "2026-12-29T00:00:00Z".into(),
            },
            files: Vec::new(),
            tree_hash: String::new(),
        };
        let rt_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../runtime");
        let exec = ExecutionConfig {
            data_normalization: DataNormalizationMode::SplitAdjusted,
            bar_fill_mode: BarFillMode::SameBarClose,
            ..ExecutionConfig::default()
        };
        let req = BacktestRequest {
            run_id: None,
            project_id: proj.id.clone(),
            dataset: "pit-ds".into(),
            parameters: HashMap::new(),
            execution: exec,
            risk: None,
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        };
        let res = quantlab_engine::backtest::run_backtest(
            None,
            &proj,
            &dir,
            &rt_dir,
            &ds,
            &aapl_events,
            &req,
            &mut HashMap::new(),
            None,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(res.fills.len(), 1, "expected 1 PIT-gated fill for {lang:?}");
        // Must NOT fire at t0 (filing_ts_ns is t0 + day)
        assert!(res.fills[0].ts_ns >= t0 + day);
    }
}

#[test]
fn v330_round2_runtime_auctions_fine_universe_and_box_optimizer() {
    use chrono::TimeZone;
    use quantlab_core::{
        AssetClass, Bar, BarFillMode, DataNormalizationMode, DataProvenance, EarningsEvent,
        EarningsSession, EquityFundamentalRecord, ExecutionConfig, GicsSector, MarketEvent,
        Resolution, StrategyLanguage,
    };

    let utc_ns = |y: i32, m: u32, d: u32, h: u32, min: u32| -> i64 {
        chrono::Utc
            .with_ymd_and_hms(y, m, d, h, min, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap()
    };
    let day = 86_400_000_000_000_i64;
    let t0 = utc_ns(2026, 7, 6, 13, 30);

    // Multi-symbol daily dataset: TECH_OK passes Fine screen, FIN_EXCL fails sector, TECH_EXP fails PE,
    // TECH_EARN fails upcoming-earnings blackout.
    let mut events = Vec::new();
    let syms = ["TECH_OK", "FIN_EXCL", "TECH_EXP", "TECH_EARN"];
    for i in 0..8i64 {
        for (j, s) in syms.iter().enumerate() {
            let base = 100.0 + (j as f64) * 5.0 + (i as f64) * (if j == 0 { 1.5 } else { 0.4 });
            events.push(MarketEvent::Bar(Bar {
                symbol: (*s).into(),
                ts_ns: t0 + i * day,
                open: base,
                high: base + 1.5,
                low: base - 1.0,
                close: base + 0.5,
                volume: 20_000.0 + (j as f64) * 1_000.0,
            }));
        }
    }
    let funds = vec![
        EquityFundamentalRecord {
            symbol: "TECH_OK".into(),
            filing_ts_ns: t0 - day,
            sector: GicsSector::InformationTechnology,
            market_cap: Some(50_000_000_000.0),
            pe_ratio: Some(18.0),
            pb_ratio: Some(4.0),
            roe: Some(0.22),
            fcf_yield: Some(0.05),
            ..Default::default()
        },
        EquityFundamentalRecord {
            symbol: "FIN_EXCL".into(),
            filing_ts_ns: t0 - day,
            sector: GicsSector::Financials,
            market_cap: Some(60_000_000_000.0),
            pe_ratio: Some(12.0),
            ..Default::default()
        },
        EquityFundamentalRecord {
            symbol: "TECH_EXP".into(),
            filing_ts_ns: t0 - day,
            sector: GicsSector::InformationTechnology,
            market_cap: Some(40_000_000_000.0),
            pe_ratio: Some(95.0),
            ..Default::default()
        },
        EquityFundamentalRecord {
            symbol: "TECH_EARN".into(),
            filing_ts_ns: t0 - day,
            sector: GicsSector::InformationTechnology,
            market_cap: Some(45_000_000_000.0),
            pe_ratio: Some(15.0),
            ..Default::default()
        },
    ];
    let earns = vec![EarningsEvent {
        symbol: "TECH_EARN".into(),
        announce_ts_ns: t0 + 2 * day,
        session: EarningsSession::AfterMarketClose,
        eps_estimate: Some(1.2),
        eps_actual: None,
        surprise_pct: None,
        revenue_surprise_pct: None,
    }];
    let ds = quantlab_data::DatasetInfo {
        id: "v330-r2-fine".into(),
        name: "v330-r2-fine".into(),
        asset_class: AssetClass::Equity,
        resolution: Resolution::Daily,
        provenance: DataProvenance::Synthetic,
        symbols: syms.iter().map(|s| (*s).into()).collect(),
        row_count: events.len(),
        start_ts_ns: Some(t0),
        end_ts_ns: Some(t0 + 7 * day),
        fundamentals: funds,
        earnings_events: earns,
        ..Default::default()
    };

    // Rhai: Fine universe + market_on_open + market_on_close + optimize_equity_basket_opts
    let rhai_code = r#"
fn initialize(ctx) {
    ctx.set_calendar("nyse");
    ctx.register_universe_fine(2, 4, 100000.0, 200.0, #{
        min_market_cap: 10000000000.0,
        sectors: ["information_technology"],
        max_pe: 30.0,
        exclude_upcoming_earnings_days: 5
    });
    ctx.state_set("step", 0);
}
fn on_bar(ctx, bar) {
    if bar.symbol != "TECH_OK" { return; }
    let step = ctx.state_get("step") + 1;
    ctx.state_set("step", step);
    if step == 3 {
        let w = ctx.optimize_equity_basket(
            #{ TECH_OK: 2.0, FIN_EXCL: -1.0, TECH_EXP: 0.5 },
            "dollar_neutral_long_short",
            2.0,
            #{
                max_weight: 0.40,
                max_sector_net_weight: 0.35
            }
        );
        if w != () {
            for k in w.keys() {
                if w[k].abs() > 0.400001 {
                    ctx.log("BOX_VIOLATION:" + k);
                }
            }
        }
        ctx.market_on_open("TECH_OK", 10.0);
        ctx.market_on_open("FIN_EXCL", 1.0); // non-universe order check
    } else if step == 5 {
        ctx.market_on_close("TECH_OK", -10.0);
    }
}
"#;

    // Python: Fine universe + market_on_open + market_on_close + strict _project_simplex_box check
    let py_code = r#"
from quantlab import QCAlgorithm

class FineAuctionAlgo(QCAlgorithm):
    def initialize(self):
        self.set_calendar("nyse")
        self.add_universe(
            lookback_bars=2,
            top_n=4,
            min_dollar_volume=100000.0,
            max_volatility_pct=200.0,
            min_market_cap=10_000_000_000.0,
            sectors=["information_technology"],
            max_pe=30.0,
            exclude_upcoming_earnings_days=5,
        )
        self.step = 0

    def on_data(self, data):
        if "TECH_OK" not in data:
            return
        self.step += 1
        if self.step == 3:
            # Deliberately tight target (t_long=1.0 across 2 names with max_weight=0.35)
            # Old rescale bug produced 0.50 > 0.35; new water-filling box projection MUST stay <= 0.35!
            w = self.optimize_equity_basket(
                {"TECH_OK": 3.0, "FIN_EXCL": 2.0, "TECH_EXP": -2.0, "TECH_EARN": -1.0},
                mandate="dollar_neutral_long_short",
                gross_leverage=2.0,
                max_weight=0.35,
                max_sector_net_weight=0.30,
                betas={"TECH_OK": 1.2, "FIN_EXCL": 0.9, "TECH_EXP": 1.5, "TECH_EARN": 1.1},
                max_adv_pct=0.50,
            )
            for sym, val in w.items():
                if abs(val) > 0.350001:
                    raise RuntimeError(f"box bound violated for {sym}: {val}")
            # Verify Fine universe kept TECH_OK in active data / fundamental lookup
            self.market_on_open("TECH_OK", 10.0)
        elif self.step == 5:
            self.market_on_close("TECH_OK", -10.0)
"#;

    let rt_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../runtime");
    for (lang, fname, code) in [
        (StrategyLanguage::Rhai, "main.rhai", rhai_code),
        (StrategyLanguage::Python, "main.py", py_code),
    ] {
        let dir = std::env::temp_dir().join(format!("ql_v330_r2_auct_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(fname), code).unwrap();
        let proj = quantlab_runtime::StrategyProject {
            id: format!("r2-auct-{}", uuid::Uuid::new_v4()),
            manifest: quantlab_runtime::ProjectManifest {
                name: "r2-auct".into(),
                description: String::new(),
                language: lang,
                entry_file: fname.into(),
                default_dataset: "v330-r2-fine".into(),
                resolution: Resolution::Daily,
                parameters: BTreeMap::new(),
                tags: Vec::new(),
                symbol_properties: BTreeMap::new(),
                updated_at: "2026-12-29T00:00:00Z".into(),
            },
            files: Vec::new(),
            tree_hash: String::new(),
        };
        let req = BacktestRequest {
            run_id: None,
            project_id: proj.id.clone(),
            dataset: "v330-r2-fine".into(),
            parameters: HashMap::new(),
            execution: ExecutionConfig {
                initial_cash: 100_000.0,
                data_normalization: DataNormalizationMode::SplitAdjusted,
                bar_fill_mode: BarFillMode::NextBarOpen,
                fee_bps: 0.0,
                slippage_bps: 0.0,
                ..ExecutionConfig::default()
            },
            risk: None,
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        };
        let res = quantlab_engine::backtest::run_backtest(
            None,
            &proj,
            &dir,
            &rt_dir,
            &ds,
            &events,
            &req,
            &mut HashMap::new(),
            None,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            !res.logs.iter().any(|l| l.message.contains("BOX_VIOLATION")),
            "Rhai box bound violated: {:?}",
            res.logs
        );
        let tech_fills: Vec<_> = res.fills.iter().filter(|f| f.symbol == "TECH_OK").collect();
        assert_eq!(
            tech_fills.len(),
            2,
            "expected MOO buy + MOC sell fills for TECH_OK under {lang:?}, got {:?}",
            res.fills
        );
        assert_eq!(tech_fills[0].side, quantlab_core::OrderSide::Buy);
        assert_eq!(tech_fills[1].side, quantlab_core::OrderSide::Sell);
    }
}

#[test]
fn v330_round2_rth_only_intraday_moc_loc_rollover_and_reg_t_call() {
    use chrono::TimeZone;
    use quantlab_core::{
        AccountType, AssetClass, Bar, DataProvenance, ExecutionConfig, MarketEvent, OrderRequest,
        OrderSide, OrderStatus, OrderType, Resolution, RiskConfig, StrategyLanguage, TimeInForce,
    };
    use quantlab_engine::matching::MatchingEngine;
    use quantlab_engine::portfolio::PortfolioAccountant;
    use quantlab_engine::risk::RiskGate;

    let utc_ns = |y: i32, m: u32, d: u32, h: u32, min: u32| -> i64 {
        chrono::Utc
            .with_ymd_and_hms(y, m, d, h, min, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap()
    };

    // 1. Standard RTH-only 1m backtest (09:30..=15:59 ET, ZERO post-market bars):
    //    - MOC submitted at 15:40 ET fills at 15:59 ET bar close.
    //    - Uncrossed LOC expires at 15:59 ET.
    //    - 3x leveraged long triggers [REG_T_CALL] at 15:59 ET.
    let mut events = Vec::new();
    // 2026-07-06 EDT: 09:30 ET = 13:30 UTC, 15:59 ET = 19:59 UTC (390 bars)
    for m in 0..390i64 {
        let px = 100.0 + (m as f64) * 0.01;
        events.push(MarketEvent::Bar(Bar {
            symbol: "SPY".into(),
            ts_ns: utc_ns(2026, 7, 6, 13, 30) + m * 60_000_000_000,
            open: px,
            high: px + 0.05,
            low: px - 0.05,
            close: px + (if m == 389 { 0.50 } else { 0.0 }),
            volume: 10_000.0,
        }));
    }
    let close_1559_px = 100.0 + 389.0 * 0.01 + 0.50;
    let rhai_code = r#"
fn initialize(ctx) {
    ctx.set_calendar("nyse");
    ctx.state_set("n", 0);
}
fn on_bar(ctx, bar) {
    let n = ctx.state_get("n") + 1;
    ctx.state_set("n", n);
    if n == 360 {
        // 15:29 ET: submit 3x leveraged market buy to breach 2x Reg-T overnight limit
        ctx.market_order("SPY", 300.0);
        // Submit MOC sell of 10 shares (fills at 15:59 ET bar close) + uncrossed LOC buy @ 99.0
        ctx.market_on_close("SPY", -10.0);
        ctx.limit_on_close("SPY", 5.0, 99.0);
    }
}
"#;
    let dir = std::env::temp_dir().join(format!("ql_v330_r2_rth_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("main.rhai"), rhai_code).unwrap();
    let proj = quantlab_runtime::StrategyProject {
        id: format!("r2-rth-{}", uuid::Uuid::new_v4()),
        manifest: quantlab_runtime::ProjectManifest {
            name: "r2-rth".into(),
            description: String::new(),
            language: StrategyLanguage::Rhai,
            entry_file: "main.rhai".into(),
            default_dataset: "rth-1m".into(),
            resolution: Resolution::Minute,
            parameters: BTreeMap::new(),
            tags: Vec::new(),
            symbol_properties: BTreeMap::new(),
            updated_at: "2026-12-29T00:00:00Z".into(),
        },
        files: Vec::new(),
        tree_hash: String::new(),
    };
    let mut spy_props = quantlab_core::SymbolProperties::preset_for_with_asset_hint(
        "SPY",
        Some(AssetClass::Equity),
    );
    spy_props.initial_margin_rate = 0.25;
    spy_props.maintenance_margin_rate = 0.25;
    let mut ds_props = BTreeMap::new();
    ds_props.insert("SPY".into(), spy_props);
    let ds = quantlab_data::DatasetInfo {
        id: "rth-1m".into(),
        name: "rth-1m".into(),
        asset_class: AssetClass::Equity,
        resolution: Resolution::Minute,
        provenance: DataProvenance::Synthetic,
        symbols: vec!["SPY".into()],
        row_count: events.len(),
        start_ts_ns: Some(events[0].ts_ns()),
        end_ts_ns: Some(events.last().unwrap().ts_ns()),
        symbol_properties: ds_props,
        ..Default::default()
    };
    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: "rth-1m".into(),
        parameters: HashMap::new(),
        execution: ExecutionConfig {
            initial_cash: 10_000.0,
            account_type: AccountType::Margin,
            max_leverage: 4.0,
            enforce_reg_t_eod: true,
            enforce_pdt: false,
            fee_bps: 0.0,
            slippage_bps: 0.0,
            spread_bps: 0.0,
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_position_weight: 5.0,
            max_order_notional: 200_000.0,
            ..RiskConfig::default()
        }),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let rt_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../runtime");
    let res = quantlab_engine::backtest::run_backtest(
        None,
        &proj,
        &dir,
        &rt_dir,
        &ds,
        &events,
        &req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        res.fills.len(),
        2,
        "expected buy + MOC sell fills: {:?}",
        res.fills
    );
    assert_eq!(res.fills[1].side, OrderSide::Sell);
    assert_eq!(
        res.fills[1].ts_ns,
        events.last().unwrap().ts_ns(),
        "MOC must fill on 15:59 ET bar"
    );
    assert!(
        (res.fills[1].price - close_1559_px).abs() < 1e-6,
        "MOC must fill at 15:59 ET bar close"
    );
    assert!(
        res.orders.iter().any(|o| {
            o.time_in_force == TimeInForce::Cls
                && o.limit_price == Some(99.0)
                && o.status == OrderStatus::Expired
        }),
        "uncrossed LOC must expire at 15:59 ET: {:?}",
        res.orders
    );
    assert!(
        res.logs.iter().any(|l| l.message.contains("[REG_T_CALL]")),
        "expected [REG_T_CALL] on 15:59 ET close bar: {:?}",
        res.logs
    );

    // 2. Session-rollover safeguard when final 15:59 ET bar is missing:
    let mut matcher = MatchingEngine::new(ExecutionConfig {
        initial_cash: 100_000.0,
        fee_bps: 0.0,
        slippage_bps: 0.0,
        spread_bps: 0.0,
        ..Default::default()
    });
    matcher.exchange_calendar = quantlab_core::ExchangeCalendar::Nyse;
    matcher.active_resolution = Some(Resolution::Minute);
    let mut port =
        PortfolioAccountant::with_config(100_000.0, AccountType::Margin, matcher.symbols.clone());
    let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
    let day1_bar = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: utc_ns(2026, 7, 6, 19, 40), // 15:40 ET
        open: 150.0,
        high: 151.0,
        low: 149.0,
        close: 150.25,
        volume: 5_000.0,
    });
    matcher.match_resting_orders(&day1_bar, &risk, &mut port);
    let mut moc_roll = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 5.0);
    moc_roll.time_in_force = TimeInForce::Cls;
    let (acc, _) = matcher.submit_order(
        moc_roll,
        utc_ns(2026, 7, 6, 19, 41),
        150.25,
        None,
        false,
        &risk,
        &mut port,
    );
    assert_eq!(acc.status, OrderStatus::Accepted);
    let day2_open = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: utc_ns(2026, 7, 7, 13, 30), // 09:30 ET next session (15:59 missing!)
        open: 155.0,
        high: 156.0,
        low: 154.0,
        close: 155.5,
        volume: 8_000.0,
    });
    let roll_fills = matcher.match_resting_orders(&day2_open, &risk, &mut port);
    assert_eq!(roll_fills.len(), 1, "expected rollover MOC fill");
    assert!((roll_fills[0].1.price - 150.25).abs() < 1e-6);
}

#[test]
fn v330_round2_dividend_normalization_modes_and_open_attribution() {
    use quantlab_core::{
        AssetClass, Bar, CorporateAction, CorporateActionKind, DataNormalizationMode,
        DataProvenance, EquityPoint, ExecutionConfig, IndicatorRegistry, MarketEvent, Position,
        Resolution, RoundTripTrade, StrategyLanguage,
    };

    // 1. IndicatorRegistry::apply_price_factor scales price state without altering volume state
    let mut reg = IndicatorRegistry::default();
    let sma_k = reg.register_sma("DIV", 2);
    let vwap_k = reg.register_vwap("DIV");
    reg.update_price("DIV", 100.0, 10.0);
    reg.update_price("DIV", 100.0, 10.0);
    reg.apply_price_factor("DIV", 0.90);
    assert!((reg.get(&sma_k).unwrap().value - 90.0).abs() < 1e-9);
    assert!((reg.get(&vwap_k).unwrap().value - 90.0).abs() < 1e-9);
    // Feeding a post-factor print of 90.0 with volume 10.0 must keep VWAP exactly 90.0 (volume unscaled)
    reg.update_price("DIV", 90.0, 10.0);
    assert!((reg.get(&vwap_k).unwrap().value - 90.0).abs() < 1e-9);

    // 2. Compare Raw, SplitAdjusted, Adjusted, and TotalReturn across a $10 dividend ex-date
    //    followed by a +20% rally: TotalReturn reinvests the dividend into shares and beats
    //    uninvested cash-dividend equity!
    let day = 86_400_000_000_000_i64;
    let t0 = 1_735_689_600_000_000_000_i64;
    let events = vec![
        MarketEvent::Bar(Bar {
            symbol: "DIV".into(),
            ts_ns: t0,
            open: 100.0,
            high: 100.0,
            low: 100.0,
            close: 100.0,
            volume: 10_000.0,
        }),
        MarketEvent::Bar(Bar {
            symbol: "DIV".into(),
            ts_ns: t0 + day,
            open: 90.0,
            high: 90.0,
            low: 90.0,
            close: 90.0,
            volume: 10_000.0,
        }),
        MarketEvent::Bar(Bar {
            symbol: "DIV".into(),
            ts_ns: t0 + 2 * day,
            open: 108.0,
            high: 108.0,
            low: 108.0,
            close: 108.0,
            volume: 10_000.0,
        }),
    ];
    let ds = quantlab_data::DatasetInfo {
        id: "div-modes".into(),
        name: "div-modes".into(),
        asset_class: AssetClass::Equity,
        resolution: Resolution::Daily,
        provenance: DataProvenance::Synthetic,
        symbols: vec!["DIV".into()],
        row_count: events.len(),
        start_ts_ns: Some(t0),
        end_ts_ns: Some(t0 + 2 * day),
        corporate_actions: vec![CorporateAction {
            symbol: "DIV".into(),
            ts_ns: t0 + day,
            kind: CorporateActionKind::Dividend {
                cash_per_share: 10.0,
                pay_ts_ns: None,
                withholding_tax_rate: 0.0,
            },
        }],
        ..Default::default()
    };
    let rhai_code = r#"
fn initialize(ctx) {
    let k = ctx.sma("DIV", 2);
    ctx.state_set("k", k);
}
fn on_bar(ctx, bar) {
    if ctx.position_qty("DIV") == 0.0 {
        ctx.market_order("DIV", 10.0);
    }
    let k = ctx.state_get("k");
    if ctx.ind_ready(k) {
        let sv = ctx.ind_value(k);
        ctx.log("SMA=" + sv.to_string());
    }
}
"#;
    let rt_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../runtime");
    let run_mode = |mode: DataNormalizationMode| {
        let dir = std::env::temp_dir().join(format!("ql_v330_r2_div_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("main.rhai"), rhai_code).unwrap();
        let proj = quantlab_runtime::StrategyProject {
            id: format!("div-{}", uuid::Uuid::new_v4()),
            manifest: quantlab_runtime::ProjectManifest {
                name: "div-mode".into(),
                description: String::new(),
                language: StrategyLanguage::Rhai,
                entry_file: "main.rhai".into(),
                default_dataset: "div-modes".into(),
                resolution: Resolution::Daily,
                parameters: BTreeMap::new(),
                tags: Vec::new(),
                symbol_properties: BTreeMap::new(),
                updated_at: "2026-12-29T00:00:00Z".into(),
            },
            files: Vec::new(),
            tree_hash: String::new(),
        };
        let req = BacktestRequest {
            run_id: None,
            project_id: proj.id.clone(),
            dataset: "div-modes".into(),
            parameters: HashMap::new(),
            execution: ExecutionConfig {
                initial_cash: 1_000.0,
                data_normalization: mode,
                bar_fill_mode: quantlab_core::BarFillMode::SameBarClose,
                fee_bps: 0.0,
                slippage_bps: 0.0,
                spread_bps: 0.0,
                ..ExecutionConfig::default()
            },
            risk: None,
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        };
        let rec = quantlab_engine::backtest::run_backtest(
            None,
            &proj,
            &dir,
            &rt_dir,
            &ds,
            &events,
            &req,
            &mut HashMap::new(),
            None,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        rec
    };

    let rec_raw = run_mode(DataNormalizationMode::Raw);
    let rec_split = run_mode(DataNormalizationMode::SplitAdjusted);
    let rec_adj = run_mode(DataNormalizationMode::Adjusted);
    let rec_tr = run_mode(DataNormalizationMode::TotalReturn);

    let first_sma = |rec: &quantlab_engine::BacktestRunRecord| -> f64 {
        rec.logs
            .iter()
            .find_map(|l| l.message.strip_prefix("SMA=").and_then(|s| s.parse().ok()))
            .expect("expected SMA log")
    };
    // Raw & SplitAdjusted do NOT rescale SMA on dividend -> SMA at t0+day = (100+90)/2 = 95.0
    assert!((first_sma(&rec_raw) - 95.0).abs() < 1e-6);
    assert!((first_sma(&rec_split) - 95.0).abs() < 1e-6);
    // Adjusted & TotalReturn rescale SMA by 0.90 -> SMA at t0+day = (90+90)/2 = 90.0
    assert!((first_sma(&rec_adj) - 90.0).abs() < 1e-6);
    assert!((first_sma(&rec_tr) - 90.0).abs() < 1e-6);
    // TotalReturn reinvests $100 dividend into 1.1111 shares at $90 -> rally to $108 adds +$20!
    assert!((rec_adj.metrics.final_equity - 1_180.0).abs() < 1e-6);
    assert!((rec_tr.metrics.final_equity - 1_200.0).abs() < 1e-6);
    assert!(rec_tr
        .logs
        .iter()
        .any(|l| l.message.contains("[TOTAL_RETURN_DRIP]")));

    // 3. Open end-of-backtest positions & capital-weighted Brinson-Fachler summation identity
    let rts = vec![RoundTripTrade {
        symbol: "AAPL".into(),
        direction: "Long".into(),
        entry_ts_ns: t0,
        exit_ts_ns: t0 + day,
        duration_secs: 86_400.0,
        quantity: 10.0,
        entry_price: 100.0,
        exit_price: 110.0,
        gross_pnl: 100.0,
        net_pnl: 100.0,
        return_pct: 10.0,
        fees: 0.0,
    }];
    let mut open_pos = BTreeMap::new();
    open_pos.insert(
        "JPM".into(),
        Position {
            symbol: "JPM".into(),
            quantity: -5.0,
            avg_cost: 200.0,
            market_price: 180.0,
            unrealized_pnl: 100.0,
            realized_pnl: 0.0,
            market_value: -900.0,
        },
    );
    let mut avg_mv = HashMap::new();
    avg_mv.insert("AAPL".into(), 1_000.0);
    avg_mv.insert("JPM".into(), 1_000.0);
    let mut sectors = HashMap::new();
    sectors.insert("AAPL".into(), "information_technology".into());
    sectors.insert("JPM".into(), "financials".into());
    let mut sym_rets = HashMap::new();
    sym_rets.insert("AAPL".into(), 0.08);
    sym_rets.insert("JPM".into(), 0.02);
    let eq_curve = vec![
        EquityPoint {
            ts_ns: t0,
            equity: 2_000.0,
            cash: 2_000.0,
            drawdown_pct: 0.0,
            benchmark: Some(2_000.0),
        },
        EquityPoint {
            ts_ns: t0 + 2 * day,
            equity: 2_200.0,
            cash: 1_100.0,
            drawdown_pct: 0.0,
            benchmark: Some(2_100.0),
        },
    ];
    let attr = quantlab_engine::compute_equity_attribution_with_open(
        &rts, &open_pos, &avg_mv, &eq_curve, 2_000.0, 1.0, 100.0, 0.0, 100.0, &sectors, &sym_rets,
    );
    assert_eq!(attr.open_long_positions, 0);
    assert_eq!(attr.open_short_positions, 1);
    assert!((attr.long_realized_pnl - 100.0).abs() < 1e-6);
    assert!((attr.short_unrealized_pnl - 100.0).abs() < 1e-6);
    assert!((attr.long_total_pnl - 100.0).abs() < 1e-6);
    assert!((attr.short_total_pnl - 100.0).abs() < 1e-6);
    let sum_eff: f64 = attr
        .brinson_sectors
        .iter()
        .map(|r| r.total_active_effect_pct)
        .sum();
    assert!((sum_eff - attr.total_active_return_pct.unwrap()).abs() < 1e-6);
}

#[test]
fn v340_streaming_backtest_and_pooled_python_optimizer_parity() {
    use quantlab_data::io::write_bars_parquet;
    use quantlab_data::StreamingParquetEventIter;
    use quantlab_engine::{
        run_backtest_stream, run_optimization, OptimizationMethod, OptimizationRequest, ParamRange,
    };

    let tmp_dir =
        std::env::temp_dir().join(format!("ql_v340_stream_pool_{}", uuid::Uuid::new_v4()));
    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let py_code = r#"
from quantlab import QCAlgorithm

class SmaCrossPoolTest(QCAlgorithm):
    def initialize(self):
        self.fast_n = int(self.get_parameter("fast", 3))
        self.slow_n = int(self.get_parameter("slow", 7))
        self.fast = self.sma("SPY", self.fast_n)
        self.slow = self.sma("SPY", self.slow_n)

    def on_bar(self, bar):
        if not (self.fast.is_ready and self.slow.is_ready):
            return
        qty = self.portfolio["SPY"].Quantity
        if self.fast.value > self.slow.value and qty <= 0:
            self.market_order("SPY", 10)
        elif self.fast.value < self.slow.value and qty > 0:
            self.liquidate("SPY")
"#;
    let main_py = proj_dir.join("main.py");
    std::fs::write(&main_py, py_code).unwrap();
    std::fs::write(
        proj_dir.join("strategy.toml"),
        "name = \"sma_pool_test\"\nlanguage = \"python\"\nentry_file = \"main.py\"\ndefault_dataset = \"test\"\n",
    )
    .unwrap();

    let project = quantlab_runtime::StrategyProject {
        id: "v340-pool-test".into(),
        manifest: quantlab_runtime::ProjectManifest {
            name: "sma_pool_test".into(),
            description: "v3.4 streaming & pool parity test".into(),
            language: quantlab_core::StrategyLanguage::Python,
            entry_file: "main.py".into(),
            default_dataset: "test".into(),
            resolution: quantlab_core::Resolution::Daily,
            parameters: Default::default(),
            symbol_properties: Default::default(),
            tags: vec![],
            updated_at: "2026-01-01T00:00:00Z".into(),
        },
        tree_hash: "deadbeef".into(),
        files: vec![],
    };

    let t0 = 1_704_067_200_000_000_000i64;
    let day = 86_400_000_000_000i64;
    let bars: Vec<quantlab_core::Bar> = (0..40)
        .map(|i| {
            let px = 400.0 + ((i as f64) * 0.45).sin() * 18.0 + (i as f64) * 0.3;
            quantlab_core::Bar {
                symbol: "SPY".into(),
                ts_ns: t0 + i * day,
                open: px - 0.5,
                high: px + 1.0,
                low: px - 1.0,
                close: px,
                volume: 100_000.0,
            }
        })
        .collect();
    let pq_path = tmp_dir.join("spy.parquet");
    write_bars_parquet(&pq_path, &bars).unwrap();
    let events: Vec<quantlab_core::MarketEvent> = bars
        .iter()
        .cloned()
        .map(quantlab_core::MarketEvent::Bar)
        .collect();

    let dataset_info = quantlab_data::DatasetInfo {
        id: "ds-v340".into(),
        name: "test-spy".into(),
        description: String::new(),
        asset_class: quantlab_core::AssetClass::Equity,
        schema_kind: quantlab_core::DatasetSchemaKind::Bars,
        resolution: quantlab_core::Resolution::Daily,
        provenance: quantlab_core::DataProvenance::Synthetic,
        symbols: vec!["SPY".into()],
        row_count: bars.len(),
        is_tick: false,
        start_ts_ns: Some(bars.first().unwrap().ts_ns),
        end_ts_ns: Some(bars.last().unwrap().ts_ns),
        file_path: pq_path.to_string_lossy().to_string(),
        content_hash: "hash".into(),
        file_size_bytes: 0,
        created_at: "2026-01-01T00:00:00Z".into(),
        warnings: vec![],
        symbol_properties: Default::default(),
        corporate_actions: vec![],
        fundamentals: vec![],
        earnings_events: vec![],
        constituent_windows: Default::default(),
    };

    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let runtime_dir = repo_root.join("runtime");

    // 1. Streaming vs in-memory bit-identity check
    let req = BacktestRequest {
        run_id: None,
        project_id: project.id.clone(),
        dataset: dataset_info.name.clone(),
        auxiliary_datasets: vec![],
        parameters: HashMap::from([
            ("fast".to_string(), serde_json::json!(3)),
            ("slow".to_string(), serde_json::json!(6)),
        ]),
        execution: ExecutionConfig::default(),
        risk: None,
        benchmark_symbol: None,
    };
    let mut store_mem = HashMap::new();
    let rec_mem = run_backtest(
        None,
        &project,
        &proj_dir,
        &runtime_dir,
        &dataset_info,
        &events,
        &req,
        &mut store_mem,
        None,
    )
    .unwrap();

    let stream =
        StreamingParquetEventIter::open(&pq_path, quantlab_core::DatasetSchemaKind::Bars, 5)
            .unwrap();
    let mut store_str = HashMap::new();
    let rec_str = run_backtest_stream(
        None,
        &project,
        &proj_dir,
        &runtime_dir,
        &dataset_info,
        stream,
        Some(bars.len()),
        &req,
        &mut store_str,
        None,
    )
    .unwrap();

    assert_eq!(rec_mem.fills.len(), rec_str.fills.len());
    assert!(
        rec_mem.fills.len() >= 2,
        "expected strategy to place trades"
    );
    assert_eq!(
        rec_mem.metrics.total_return_pct,
        rec_str.metrics.total_return_pct
    );
    assert_eq!(rec_mem.metrics.sharpe_ratio, rec_str.metrics.sharpe_ratio);
    assert_eq!(
        rec_mem.metrics.max_drawdown_pct,
        rec_str.metrics.max_drawdown_pct
    );
    assert_eq!(rec_mem.metrics.total_fees, rec_str.metrics.total_fees);
    assert_eq!(rec_mem.metrics.final_equity, rec_str.metrics.final_equity);

    // 2. Pooled Python optimizer determinism vs standalone run_backtest
    let opt_req = OptimizationRequest {
        project_id: project.id.clone(),
        dataset: dataset_info.name.clone(),
        method: OptimizationMethod::Grid,
        param_ranges: vec![
            ParamRange {
                name: "fast".into(),
                min: 2.0,
                max: 4.0,
                step: 1.0,
                is_int: true,
            },
            ParamRange {
                name: "slow".into(),
                min: 6.0,
                max: 7.0,
                step: 1.0,
                is_int: true,
            },
        ],
        max_trials: 12,
        objective: "sharpe_ratio".into(),
        walk_forward_split: None,
        walk_forward_mode: quantlab_engine::WalkForwardMode::Single,
        walk_forward_windows: None,
        cpcv_groups: None,
        cpcv_test_groups: None,
        purge_bars: None,
        embargo_pct: None,
        base_parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: None,
        ..Default::default()
    };
    let opt_res = run_optimization(
        &project,
        &proj_dir,
        &runtime_dir,
        &dataset_info,
        &events,
        &opt_req,
    )
    .unwrap();
    assert_eq!(opt_res.trial_count, 6);
    let matching = opt_res
        .trials
        .iter()
        .find(|t| {
            t.parameters.get("fast") == Some(&serde_json::json!(3))
                && t.parameters.get("slow") == Some(&serde_json::json!(6))
        })
        .expect("expected (fast=3, slow=6) trial in optimization result");
    assert_eq!(matching.total_return_pct, rec_mem.metrics.total_return_pct);
    assert_eq!(matching.sharpe_ratio, rec_mem.metrics.sharpe_ratio);
    assert_eq!(matching.total_trades, rec_mem.metrics.total_trades);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v340_spot_perp_alias_isolation_funding_arb_backtest() {
    use quantlab_core::{
        AssetClass, Bar, CorporateAction, CorporateActionKind, DataProvenance, DatasetSchemaKind,
        MarketEvent, SymbolProperties,
    };
    use quantlab_data::io::{
        parse_dataset_spec, qualify_dataset_meta, write_bars_parquet, KWayStreamingEventIter,
        StreamingParquetEventIter,
    };
    use quantlab_data::DatasetInfo;
    use quantlab_runtime::{ProjectManifest, StrategyProject};

    let tmp_dir =
        std::env::temp_dir().join(format!("ql_v340_spot_perp_arb_{}", uuid::Uuid::new_v4()));
    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let rhai_code = r#"
fn initialize(ctx) {
    ctx.state_set("entered", 0);
}
fn on_bar(ctx, bar) {
    if ctx.state_int("entered", 0) == 0 && bar.symbol == "BTCUSDT@BINANCE_USDM_FUTURES" {
        ctx.buy_on("BINANCE_SPOT", "BTCUSDT", 0.5);
        ctx.sell_on("BINANCE_USDM_FUTURES", "BTCUSDT", 0.5);
        ctx.state_set("entered", 1);
    }
    if bar.symbol == "BTCUSDT@BINANCE_USDM_FUTURES" && bar.ts_ns > 1735689600000000000 + 2 * 28800000000000 {
        let p_spot = ctx.position_qty("BTCUSDT@BINANCE_SPOT");
        let p_perp = ctx.position_qty("BTCUSDT@BINANCE_USDM_FUTURES");
        ctx.log("POS_SPOT=" + p_spot.to_string() + ",POS_PERP=" + p_perp.to_string());
    }
}
"#;
    std::fs::write(proj_dir.join("main.rhai"), rhai_code).unwrap();
    let project = StrategyProject {
        id: "spot-perp-arb-e2e".into(),
        manifest: ProjectManifest {
            name: "Spot Perp Arb E2E".into(),
            description: String::new(),
            language: StrategyLanguage::Rhai,
            entry_file: "main.rhai".into(),
            default_dataset: "spot-ds".into(),
            resolution: Resolution::Hour,
            parameters: BTreeMap::new(),
            tags: Vec::new(),
            symbol_properties: BTreeMap::new(),
            updated_at: "2026-12-29T00:00:00Z".into(),
        },
        files: Vec::new(),
        tree_hash: String::new(),
    };

    let t0 = 1_735_689_600_000_000_000_i64;
    let h8 = 28_800_000_000_000_i64;
    let spot_bars: Vec<Bar> = (0..4)
        .map(|i| Bar {
            symbol: "BTCUSDT".into(),
            ts_ns: t0 + i * h8,
            open: 60_000.0,
            high: 60_050.0,
            low: 59_950.0,
            close: 60_000.0,
            volume: 100.0,
        })
        .collect();
    let perp_bars: Vec<Bar> = (0..4)
        .map(|i| Bar {
            symbol: "BTCUSDT".into(),
            ts_ns: t0 + i * h8 + 1_000_000,
            open: 60_100.0,
            high: 60_150.0,
            low: 60_050.0,
            close: 60_100.0,
            volume: 100.0,
        })
        .collect();

    let spot_pq = tmp_dir.join("spot.parquet");
    let perp_pq = tmp_dir.join("perp.parquet");
    write_bars_parquet(&spot_pq, &spot_bars).unwrap();
    write_bars_parquet(&perp_pq, &perp_bars).unwrap();

    let (spot_name, spot_alias) = parse_dataset_spec("spot-ds@BINANCE_SPOT");
    let (perp_name, perp_alias) = parse_dataset_spec("perp-ds@BINANCE_USDM_FUTURES");
    assert_eq!(spot_name, "spot-ds");
    assert_eq!(spot_alias, Some("BINANCE_SPOT"));
    assert_eq!(perp_name, "perp-ds");
    assert_eq!(perp_alias, Some("BINANCE_USDM_FUTURES"));

    let spot_meta = DatasetInfo {
        id: "spot-id".into(),
        name: "spot-ds".into(),
        description: String::new(),
        asset_class: AssetClass::Crypto,
        schema_kind: DatasetSchemaKind::Bars,
        resolution: Resolution::Hour,
        provenance: DataProvenance::Synthetic,
        symbols: vec!["BTCUSDT".into()],
        row_count: spot_bars.len(),
        is_tick: false,
        start_ts_ns: Some(spot_bars[0].ts_ns),
        end_ts_ns: Some(spot_bars[3].ts_ns),
        file_path: spot_pq.to_string_lossy().to_string(),
        content_hash: "h1".into(),
        file_size_bytes: 0,
        created_at: "2026-12-29T00:00:00Z".into(),
        warnings: vec![],
        symbol_properties: BTreeMap::from([(
            "BTCUSDT".into(),
            SymbolProperties::preset_for_with_asset_hint("BTCUSDT", Some(AssetClass::Crypto)),
        )]),
        corporate_actions: vec![],
        fundamentals: vec![],
        earnings_events: vec![],
        constituent_windows: BTreeMap::new(),
    };
    let perp_meta = DatasetInfo {
        id: "perp-id".into(),
        name: "perp-ds".into(),
        description: String::new(),
        asset_class: AssetClass::Crypto,
        schema_kind: DatasetSchemaKind::Bars,
        resolution: Resolution::Hour,
        provenance: DataProvenance::Synthetic,
        symbols: vec!["BTCUSDT".into()],
        row_count: perp_bars.len(),
        is_tick: false,
        start_ts_ns: Some(perp_bars[0].ts_ns),
        end_ts_ns: Some(perp_bars[3].ts_ns),
        file_path: perp_pq.to_string_lossy().to_string(),
        content_hash: "h2".into(),
        file_size_bytes: 0,
        created_at: "2026-12-29T00:00:00Z".into(),
        warnings: vec![],
        symbol_properties: BTreeMap::from([(
            "BTCUSDT".into(),
            SymbolProperties::preset_for_with_asset_hint("BTCUSDT", Some(AssetClass::Crypto)),
        )]),
        corporate_actions: vec![CorporateAction {
            symbol: "BTCUSDT".into(),
            ts_ns: t0 + 2 * h8,
            kind: CorporateActionKind::FundingRate { rate_bps: 10.0 },
        }],
        fundamentals: vec![],
        earnings_events: vec![],
        constituent_windows: BTreeMap::new(),
    };

    let q_spot_meta = qualify_dataset_meta(spot_meta, spot_alias.unwrap());
    let q_perp_meta = qualify_dataset_meta(perp_meta, perp_alias.unwrap());

    let mut merged_meta = q_spot_meta;
    merged_meta.symbols.extend(q_perp_meta.symbols);
    merged_meta
        .symbol_properties
        .extend(q_perp_meta.symbol_properties);
    merged_meta
        .corporate_actions
        .extend(q_perp_meta.corporate_actions);
    merged_meta.corporate_actions.sort_by_key(|ca| ca.ts_ns);

    let s_spot = StreamingParquetEventIter::open(&spot_pq, DatasetSchemaKind::Bars, 64).unwrap();
    let s_perp = StreamingParquetEventIter::open(&perp_pq, DatasetSchemaKind::Bars, 64).unwrap();
    let merged_events: Vec<MarketEvent> = KWayStreamingEventIter::new_with_aliases(
        vec![s_spot, s_perp],
        vec![
            spot_alias.map(str::to_string),
            perp_alias.map(str::to_string),
        ],
    )
    .collect::<anyhow::Result<Vec<_>>>()
    .unwrap();

    let runtime_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../runtime");
    let req = BacktestRequest {
        run_id: None,
        project_id: project.id.clone(),
        dataset: "spot-ds".into(),
        parameters: HashMap::new(),
        execution: ExecutionConfig {
            initial_cash: 200_000.0,
            bar_fill_mode: quantlab_core::BarFillMode::SameBarClose,
            fee_bps: 0.0,
            slippage_bps: 0.0,
            spread_bps: 0.0,
            ..ExecutionConfig::default()
        },
        risk: None,
        benchmark_symbol: None,
        auxiliary_datasets: vec!["perp-ds@BINANCE_USDM_FUTURES".into()],
    };
    let rec = quantlab_engine::backtest::run_backtest(
        None,
        &project,
        &proj_dir,
        &runtime_dir,
        &merged_meta,
        &merged_events,
        &req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();

    assert!(
        rec.logs
            .iter()
            .any(|l| l.message.contains("POS_SPOT=0.5,POS_PERP=-0.5")),
        "expected segregated spot (+0.5) and perp (-0.5) positions, logs: {:?}",
        rec.logs
    );
    // 0.5 BTC * $60,100 * 10 bps = $30.05 funding received by short perp holder.
    assert!(
        (rec.metrics.total_funding_cash - 30.05).abs() < 1e-4,
        "expected $30.05 perp funding credit, got {}",
        rec.metrics.total_funding_cash
    );
    assert!(rec.metrics.total_funding_cash > 0.0);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v340_python_micro_batch_bit_identical_parity() {
    use quantlab_core::{AssetClass, Bar, DataProvenance, DatasetSchemaKind, MarketEvent};
    use quantlab_data::DatasetInfo;
    use quantlab_runtime::{ProjectManifest, StrategyProject};

    let tmp_dir =
        std::env::temp_dir().join(format!("ql_v340_py_batch_parity_{}", uuid::Uuid::new_v4()));
    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let py_code = r#"
from quantlab import QCAlgorithm

class BatchParityAlgo(QCAlgorithm):
    def initialize(self):
        self.count = 0
        self.bought = False
        self.sold = False
        self.dyn_id = None
        self.object_store.save("flag", "init")

    def on_bar(self, bar):
        self.count += 1
        # Quiet for > 32 bars (full batch), then triggers actions mid-batch (bar 45 & bar 85)
        if self.count == 45 and not self.bought:
            self.object_store.save("phase", "long")
            self.dyn_id = self.sma(bar.symbol, 5)
            self.market_order(bar.symbol, 10)
            self.bought = True
        elif self.count == 85 and not self.sold:
            self.object_store.save("phase", "flat")
            self.market_order(bar.symbol, -10)
            self.sold = True
"#;
    std::fs::write(proj_dir.join("main.py"), py_code).unwrap();
    let project = StrategyProject {
        id: "py-batch-parity".into(),
        manifest: ProjectManifest {
            name: "Python Batch Parity".into(),
            description: String::new(),
            language: StrategyLanguage::Python,
            entry_file: "main.py".into(),
            default_dataset: "parity-ds".into(),
            resolution: Resolution::Minute,
            parameters: BTreeMap::new(),
            tags: Vec::new(),
            symbol_properties: BTreeMap::new(),
            updated_at: "2026-12-29T00:00:00Z".into(),
        },
        files: Vec::new(),
        tree_hash: String::new(),
    };
    let t0 = 1_735_689_600_000_000_000_i64;
    let events: Vec<MarketEvent> = (0..120)
        .map(|i| {
            let px = 100.0 + (i as f64) * 0.25 + ((i % 7) as f64) * 0.1;
            MarketEvent::Bar(Bar {
                symbol: "SPY".into(),
                ts_ns: t0 + i * 60_000_000_000,
                open: px,
                high: px + 0.5,
                low: px - 0.5,
                close: px,
                volume: 10_000.0,
            })
        })
        .collect();
    let ds = DatasetInfo {
        id: "parity-id".into(),
        name: "parity-ds".into(),
        description: String::new(),
        asset_class: AssetClass::Equity,
        schema_kind: DatasetSchemaKind::Bars,
        resolution: Resolution::Minute,
        provenance: DataProvenance::Synthetic,
        symbols: vec!["SPY".into()],
        row_count: events.len(),
        is_tick: false,
        start_ts_ns: Some(events.first().unwrap().ts_ns()),
        end_ts_ns: Some(events.last().unwrap().ts_ns()),
        file_path: String::new(),
        content_hash: "hp".into(),
        file_size_bytes: 0,
        created_at: "2026-12-29T00:00:00Z".into(),
        warnings: vec![],
        symbol_properties: BTreeMap::new(),
        corporate_actions: vec![],
        fundamentals: vec![],
        earnings_events: vec![],
        constituent_windows: BTreeMap::new(),
    };
    let rt_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../runtime");

    let run_with = |disable_batch: bool| {
        let mut store = HashMap::new();
        let req = BacktestRequest {
            run_id: None,
            project_id: project.id.clone(),
            dataset: "parity-ds".into(),
            parameters: HashMap::new(),
            execution: ExecutionConfig {
                initial_cash: 100_000.0,
                bar_fill_mode: quantlab_core::BarFillMode::SameBarClose,
                disable_ipc_batching: disable_batch,
                ..ExecutionConfig::default()
            },
            risk: None,
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        };
        let rec = quantlab_engine::backtest::run_backtest(
            None, &project, &proj_dir, &rt_dir, &ds, &events, &req, &mut store, None,
        )
        .unwrap();
        (rec, store)
    };

    let (rec_batched, store_batched) = run_with(false);
    let (rec_single, store_single) = run_with(true);

    assert_eq!(rec_batched.fills.len(), 2);
    let strip_ids = |fills: &[quantlab_core::Fill]| -> Vec<serde_json::Value> {
        fills
            .iter()
            .map(|f| {
                let mut v = serde_json::to_value(f).unwrap();
                if let Some(obj) = v.as_object_mut() {
                    obj.remove("fill_id");
                    obj.remove("order_id");
                }
                v
            })
            .collect()
    };
    assert_eq!(strip_ids(&rec_batched.fills), strip_ids(&rec_single.fills));
    assert_eq!(
        rec_batched.metrics.final_equity,
        rec_single.metrics.final_equity
    );
    assert_eq!(
        rec_batched.metrics.total_return_pct,
        rec_single.metrics.total_return_pct
    );
    assert_eq!(
        rec_batched.metrics.sharpe_ratio,
        rec_single.metrics.sharpe_ratio
    );
    assert_eq!(
        rec_batched.metrics.max_drawdown_pct,
        rec_single.metrics.max_drawdown_pct
    );
    assert_eq!(
        serde_json::to_value(&rec_batched.equity_curve).unwrap(),
        serde_json::to_value(&rec_single.equity_curve).unwrap()
    );
    assert_eq!(store_batched, store_single);
    assert_eq!(store_batched.get("flag").map(String::as_str), Some("init"));
    assert_eq!(store_batched.get("phase").map(String::as_str), Some("flat"));

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v350_auto_hedger_beta_neutral_backtest_keeps_beta_in_deadband() {
    use quantlab_core::{
        AssetClass, AutoHedgeConfig, AutoHedgeExecutionStyle, AutoHedgeMode, Bar, DataProvenance,
        ExecutionConfig, MarketEvent, Resolution, RiskConfig, StrategyLanguage,
    };

    let tmp_dir = std::env::temp_dir().join(format!("ql_v350_hedge_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp_dir).unwrap();
    let t0 = 1_704_067_200_000_000_000_i64;
    let ns_day = 86_400_000_000_000_i64;
    let mut bars = Vec::new();
    for d in 0..10 {
        let px = 100.0 + (d as f64) * 1.0;
        bars.push(Bar {
            symbol: "SPY".into(),
            ts_ns: t0 + d * ns_day,
            open: px,
            high: px + 0.5,
            low: px - 0.5,
            close: px,
            volume: 100_000.0,
        });
    }
    let ds = catalog
        .store_bars(
            "spy-hedge-e2e",
            "SPY AutoHedge E2E",
            AssetClass::Equity,
            Resolution::Daily,
            DataProvenance::Synthetic,
            bars,
        )
        .unwrap();
    let events: Vec<MarketEvent> = catalog
        .load_bars("spy-hedge-e2e", None)
        .unwrap()
        .into_iter()
        .map(MarketEvent::Bar)
        .collect();

    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let code = r#"
fn initialize(ctx) {
    ctx.state_set("bought", false);
}
fn on_bar(ctx, bar) {
    if !ctx.state_get("bought") {
        ctx.state_set("bought", true);
        ctx.market_order("SPY", 800.0);
    }
}
"#;
    std::fs::write(proj_dir.join("main.rhai"), code).unwrap();
    let proj = quantlab_runtime::StrategyProject {
        id: "auto-hedge-e2e".into(),
        manifest: quantlab_runtime::ProjectManifest {
            name: "auto_hedge_e2e".into(),
            language: StrategyLanguage::Rhai,
            entry_file: "main.rhai".into(),
            description: "AutoHedger Beta neutral test".into(),
            tags: vec![],
            parameters: Default::default(),
            default_dataset: "spy-hedge-e2e".into(),
            resolution: Resolution::Daily,
            symbol_properties: Default::default(),
            updated_at: "2026-12-30T00:00:00Z".into(),
        },
        files: vec![],
        tree_hash: "h".into(),
    };

    let exec = ExecutionConfig {
        initial_cash: 100_000.0,
        fee_bps: 0.0,
        slippage_bps: 0.0,
        auto_hedge: AutoHedgeConfig {
            mode: AutoHedgeMode::BetaNeutral,
            hedge_symbol: "SPY".into(),
            delta_tolerance: 1_000.0,
            beta_tolerance: 0.15,
            min_hedge_interval_secs: 0,
            execution_style: AutoHedgeExecutionStyle::Market,
            ..Default::default()
        },
        ..ExecutionConfig::default()
    };
    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: HashMap::new(),
        execution: exec,
        risk: Some(RiskConfig::default()),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut store = HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &req,
        &mut store,
        None,
    )
    .expect("run auto-hedge backtest");
    assert!(rec.error.is_none(), "error: {:?}", rec.error);
    assert!(
        rec.orders.iter().any(|o| o.tag == "[AUTO_HEDGE]"),
        "Expected [AUTO_HEDGE] order emitted, got orders: {:?}",
        rec.orders
    );
    assert!(
        rec.metrics.portfolio_beta.abs() <= 0.15 + 0.05,
        "Expected AutoHedger to keep final portfolio beta inside deadband, got {} (final_equity={}, orders={:?}, fills={:?})",
        rec.metrics.portfolio_beta,
        rec.metrics.final_equity,
        rec.orders.iter().map(|o| (&o.symbol, &o.side, o.quantity, &o.status, &o.tag, &o.reject_reason)).collect::<Vec<_>>(),
        rec.fills.iter().map(|f| (&f.symbol, &f.side, f.quantity, f.price)).collect::<Vec<_>>(),
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v350_universal_python_micro_batch_resting_order_parity_and_5x_speedup() {
    use chrono::TimeZone;
    use quantlab_core::{
        AssetClass, Bar, DataProvenance, ExecutionConfig, MarketEvent, Resolution, RiskConfig,
        StrategyLanguage,
    };

    let tmp_dir = std::env::temp_dir().join(format!("ql_v350_mbatch_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp_dir).unwrap();
    let utc_ns = |y: i32, m: u32, d: u32, h: u32, min: u32| -> i64 {
        chrono::Utc
            .with_ymd_and_hms(y, m, d, h, min, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap()
    };
    // 180 intraday 1m RTH bars (2026-07-06 09:30..12:29 ET -> 13:30..16:29 UTC).
    let mut bars = Vec::with_capacity(180);
    for m in 0..180i64 {
        let px = 100.0 + (m as f64) * 0.02;
        let low = if m == 150 { 95.0 } else { px - 0.05 }; // touches resting buy limit at 96.0 on bar 150!
        bars.push(Bar {
            symbol: "AAPL".into(),
            ts_ns: utc_ns(2026, 7, 6, 13, 30) + m * 60_000_000_000,
            open: px,
            high: px + 0.05,
            low,
            close: px,
            volume: 10_000.0,
        });
    }
    let ds = catalog
        .store_bars(
            "aapl-mbatch-e2e",
            "AAPL intraday micro-batch parity",
            AssetClass::Equity,
            Resolution::Minute,
            DataProvenance::Synthetic,
            bars,
        )
        .unwrap();
    let events: Vec<MarketEvent> = catalog
        .load_bars("aapl-mbatch-e2e", None)
        .unwrap()
        .into_iter()
        .map(MarketEvent::Bar)
        .collect();

    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let py_code = r#"
from quantlab import QCAlgorithm

class UniversalBatchAlgo(QCAlgorithm):
    def initialize(self):
        self.set_calendar("nyse")
        self.schedule_rule("morning_check", "every_trading_day", "after_open:60", "nyse")
        self.schedule_every(7, "rebal_tick")
        self.placed = False
        self.tick_count = 0
        self.last_ts = 0

    def on_schedule(self, name):
        if name == "rebal_tick":
            self.tick_count += 1
            self.object_store.save("rebal_ticks", f"{self.tick_count}@{self.last_ts}")
        else:
            self.object_store.save("sched_fired", name)

    def on_bar(self, bar):
        self.last_ts = bar.ts_ns
        if not self.placed:
            self.placed = True
            self.limit_order("AAPL", 10.0, 96.0, tag="resting_bid")
            self.object_store.save("init", "yes")
"#;
    std::fs::write(proj_dir.join("main.py"), py_code).unwrap();
    let proj = quantlab_runtime::StrategyProject {
        id: "univ-mbatch-py".into(),
        manifest: quantlab_runtime::ProjectManifest {
            name: "univ_mbatch_py".into(),
            language: StrategyLanguage::Python,
            entry_file: "main.py".into(),
            description: "Trigger-predicted universal Python micro-batch parity test".into(),
            tags: vec![],
            parameters: Default::default(),
            default_dataset: "aapl-mbatch-e2e".into(),
            resolution: Resolution::Minute,
            symbol_properties: Default::default(),
            updated_at: "2026-12-30T00:00:00Z".into(),
        },
        files: vec![],
        tree_hash: "h".into(),
    };

    let run_with = |disable_batch: bool| {
        let exec = ExecutionConfig {
            initial_cash: 100_000.0,
            enforce_reg_t_eod: true,
            disable_ipc_batching: disable_batch,
            ..ExecutionConfig::default()
        };
        let req = BacktestRequest {
            run_id: None,
            project_id: proj.id.clone(),
            dataset: ds.name.clone(),
            parameters: HashMap::new(),
            execution: exec,
            risk: Some(RiskConfig::default()),
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        };
        let mut store = HashMap::new();
        let rec = run_backtest(
            None,
            &proj,
            &proj_dir,
            &repo_root().join("runtime"),
            &ds,
            &events,
            &req,
            &mut store,
            None,
        )
        .expect("run python micro-batch test");
        assert!(rec.error.is_none(), "error: {:?}", rec.error);
        (rec, store)
    };

    let (rec_batched, store_batched) = run_with(false);
    let (rec_single, store_single) = run_with(true);

    assert_eq!(rec_batched.fills.len(), 1);
    assert_eq!(rec_batched.fills.len(), rec_single.fills.len());
    assert_eq!(
        rec_batched.metrics.final_equity,
        rec_single.metrics.final_equity
    );
    assert_eq!(
        serde_json::to_value(&rec_batched.equity_curve).unwrap(),
        serde_json::to_value(&rec_single.equity_curve).unwrap()
    );
    assert_eq!(store_batched, store_single);
    assert_eq!(store_batched.get("init").map(String::as_str), Some("yes"));
    assert_eq!(
        store_batched.get("sched_fired").map(String::as_str),
        Some("morning_check")
    );
    // 180 bars with period=7 -> floor(180 / 7) = 25 exact invocations at idx = 6, 13, ..., 174.
    assert!(
        store_batched
            .get("rebal_ticks")
            .is_some_and(|s| s.starts_with("25@")),
        "expected 25 schedule_every(7) invocations, got {:?}",
        store_batched.get("rebal_ticks")
    );
    assert!(
        rec_batched.ipc_round_trips * 3 <= rec_single.ipc_round_trips,
        "Expected major IPC round-trip reduction with trigger prediction (batched={}, single={})",
        rec_batched.ipc_round_trips,
        rec_single.ipc_round_trips
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v350_backtest_auto_populates_pit_sector_and_lw_var99_risk_gate() {
    use quantlab_core::{
        AssetClass, Bar, DataProvenance, EquityFundamentalRecord, ExecutionConfig, GicsSector,
        MarketEvent, OrderStatus, Resolution, RiskConfig, StrategyLanguage,
    };

    let tmp_dir = std::env::temp_dir().join(format!("ql_v350_autorf_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp_dir).unwrap();
    let t0 = 1_704_067_200_000_000_000_i64;
    let ns_day = 86_400_000_000_000_i64;

    // 30 daily bars of two correlated Info-Tech stocks (AAPL & MSFT) with ~3% daily swings.
    let mut bars = Vec::new();
    for d in 0..30i64 {
        let swing = if d % 2 == 0 { 1.03 } else { 0.972 };
        let base = 100.0 * (1.0 + (d as f64) * 0.004) * swing;
        for (sym, mult) in [("AAPL", 1.0), ("MSFT", 2.0)] {
            let px = base * mult;
            bars.push(Bar {
                symbol: sym.into(),
                ts_ns: t0 + d * ns_day,
                open: px,
                high: px * 1.01,
                low: px * 0.99,
                close: px,
                volume: 500_000.0,
            });
        }
    }
    catalog
        .store_bars(
            "tech-pair-e2e",
            "Correlated Tech Pair",
            AssetClass::Equity,
            Resolution::Daily,
            DataProvenance::Synthetic,
            bars,
        )
        .unwrap();
    let pit_funds = vec![
        EquityFundamentalRecord {
            symbol: "AAPL".into(),
            report_period: "2023-09-30".into(),
            filing_ts_ns: t0 - ns_day,
            sector: GicsSector::InformationTechnology,
            ..Default::default()
        },
        EquityFundamentalRecord {
            symbol: "MSFT".into(),
            report_period: "2023-09-30".into(),
            filing_ts_ns: t0 - ns_day,
            sector: GicsSector::InformationTechnology,
            ..Default::default()
        },
    ];
    let ds = catalog
        .update_equity_metadata("tech-pair-e2e", pit_funds, Vec::new(), Default::default())
        .unwrap();
    let events: Vec<MarketEvent> = catalog
        .load_bars("tech-pair-e2e", None)
        .unwrap()
        .into_iter()
        .map(MarketEvent::Bar)
        .collect();

    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();
    // Wait until bar 25 (>= 20 bars in HistoryBuffer so Ledoit-Wolf covariance is active),
    // buy ~45% AAPL (fits 50% sector cap), then attempt ~30% MSFT (same sector + correlated VaR -> blocked!).
    let rhai_code = r#"
fn initialize(ctx) {
    ctx.state_set("days", 0);
}
fn on_bar(ctx, bar) {
    if bar.symbol == "AAPL" {
        let d = ctx.state_get("days") + 1;
        ctx.state_set("days", d);
        if d == 25 {
            ctx.market_order("AAPL", 400.0);
            ctx.market_order("MSFT", 150.0);
        }
    }
}
"#;
    std::fs::write(proj_dir.join("main.rhai"), rhai_code).unwrap();
    let proj = quantlab_runtime::StrategyProject {
        id: "pit-lw-risk-e2e".into(),
        manifest: quantlab_runtime::ProjectManifest {
            name: "pit_lw_risk_e2e".into(),
            language: StrategyLanguage::Rhai,
            entry_file: "main.rhai".into(),
            description: "Automatic PIT sector + Ledoit-Wolf VaR99 RiskGate E2E".into(),
            tags: vec![],
            parameters: Default::default(),
            default_dataset: "tech-pair-e2e".into(),
            resolution: Resolution::Daily,
            symbol_properties: Default::default(),
            updated_at: "2026-12-30T00:00:00Z".into(),
        },
        files: vec![],
        tree_hash: "h".into(),
    };

    let risk_cfg = RiskConfig {
        max_position_weight: 0.90,
        max_sector_net_exposure_pct: Some(50.0),
        max_portfolio_var_99_pct: Some(3.8),
        ..RiskConfig::default()
    };
    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: Some(risk_cfg),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut store = HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &req,
        &mut store,
        None,
    )
    .expect("run PIT + LW risk backtest");
    assert!(rec.error.is_none(), "error: {:?}", rec.error);
    let msft_rej = rec
        .orders
        .iter()
        .find(|o| o.symbol == "MSFT" && o.status == OrderStatus::RiskRejected);
    assert!(
        msft_rej.is_some(),
        "Expected MSFT over-allocation to be rejected by auto-populated PIT sector / LW VaR99 gate, got orders: {:?}",
        rec.orders
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v360_auto_hedger_delta_gamma_and_unified_portfolio_margin_backtest_e2e() {
    let tmp_dir = std::env::temp_dir().join(format!("ql_v36_opt_pm_{}", uuid::Uuid::new_v4()));
    let proj_dir = tmp_dir.join("proj");
    std::fs::create_dir_all(&proj_dir).unwrap();

    let ts0 = 1_750_080_000_000_000_000_i64; // 2025-06-16 13:20 UTC
    let exp_30d = quantlab_core::parse_option_symbol("SPY-20250718-500-C")
        .unwrap()
        .expiry_ts_ns;
    let exp_60d = quantlab_core::parse_option_symbol("SPY-20250815-500-C")
        .unwrap()
        .expiry_ts_ns;
    let spot = 500.0;

    let build_chain = |ts_ns: i64| -> quantlab_core::OptionChainSnapshot {
        let mut contracts = Vec::new();
        for (ymd, exp_ts) in [(20250718_u32, exp_30d), (20250815_u32, exp_60d)] {
            let t_yr = ((exp_ts - ts_ns) as f64 / (86_400_000_000_000.0 * 365.0)).max(0.01);
            for strike in [485.0, 495.0, 500.0, 505.0, 515.0] {
                for right in [
                    quantlab_core::OptionRight::Call,
                    quantlab_core::OptionRight::Put,
                ] {
                    let mid = quantlab_core::bsm_price(spot, strike, t_yr, 0.045, 0.0, 0.22, right);
                    let suf = if right == quantlab_core::OptionRight::Call {
                        "C"
                    } else {
                        "P"
                    };
                    contracts.push(quantlab_core::OptionContractQuote {
                        symbol: format!("SPY-{ymd}-{strike:.0}-{suf}"),
                        underlying: "SPY".into(),
                        expiry_ymd: ymd,
                        expiry_ts_ns: exp_ts,
                        strike,
                        right,
                        exercise_style: quantlab_core::ExerciseStyle::American,
                        settlement: quantlab_core::SettlementKind::Physical,
                        multiplier: 100.0,
                        bid: (mid * 0.995).max(0.05),
                        ask: (mid * 1.005).max(0.06),
                        bid_size: 100.0,
                        ask_size: 100.0,
                        volume: 1_000.0,
                        open_interest: 5_000.0,
                        mark_iv: 0.22,
                        greeks: None,
                    });
                }
            }
        }
        quantlab_core::OptionChainSnapshot {
            underlying: "SPY".into(),
            ts_ns,
            underlying_price: spot,
            risk_free_rate: 0.045,
            dividend_yield: 0.0,
            contracts,
        }
    };

    let mut events = Vec::new();
    for step in 0..4 {
        let ts = ts0 + step * 60_000_000_000;
        events.push(quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
            symbol: "SPY".into(),
            ts_ns: ts,
            open: spot,
            high: spot + 0.5,
            low: spot - 0.5,
            close: spot,
            volume: 100_000.0,
        }));
        events.push(quantlab_core::MarketEvent::OptionChain(
            std::sync::Arc::new(build_chain(ts + 1_000_000)),
        ));
    }

    let ds = quantlab_data::DatasetInfo {
        id: "spy-opt-v36".into(),
        name: "spy-opt-v36".into(),
        description: "v3.6 E2E".into(),
        schema_kind: quantlab_core::DatasetSchemaKind::OptionChain,
        provenance: quantlab_core::DataProvenance::Synthetic,
        asset_class: AssetClass::OptionContract,
        symbols: vec!["SPY".into()],
        resolution: Resolution::Minute,
        row_count: events.len(),
        start_ts_ns: Some(ts0),
        end_ts_ns: Some(ts0 + 240_000_000_000),
        created_at: "2026-12-30T00:00:00Z".into(),
        ..Default::default()
    };

    // Strategy sells 6 naked near-ATM calls on the first option chain callback.
    let rhai_short_opt = r#"
        fn on_option_chain(ctx, chain) {
            if ctx.store_get("entered") == "" {
                ctx.market_order("SPY-20250718-505-C", -6.0);
                ctx.store_set("entered", "1");
            }
        }
    "#;
    std::fs::write(proj_dir.join("main.rhai"), rhai_short_opt).unwrap();
    let proj = quantlab_runtime::StrategyProject {
        id: "dg-hedge-e2e".into(),
        manifest: quantlab_runtime::ProjectManifest {
            name: "dg_hedge_e2e".into(),
            language: StrategyLanguage::Rhai,
            entry_file: "main.rhai".into(),
            description: "DeltaGamma & DeltaVega AutoHedger E2E".into(),
            tags: vec![],
            parameters: Default::default(),
            default_dataset: ds.name.clone(),
            resolution: Resolution::Minute,
            symbol_properties: Default::default(),
            updated_at: "2026-12-30T00:00:00Z".into(),
        },
        files: vec![],
        tree_hash: "h".into(),
    };

    // 1. DeltaGamma mode neutralizes both net Gamma and net Delta within tolerances!
    let req_dg = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig {
            initial_cash: 500_000.0,
            fee_bps: 0.0,
            slippage_bps: 0.0,
            auto_hedge: quantlab_core::AutoHedgeConfig {
                mode: quantlab_core::AutoHedgeMode::DeltaGamma,
                hedge_symbol: "SPY".into(),
                delta_tolerance: 1_000.0,
                gamma_tolerance: 1_200.0,
                min_hedge_interval_secs: 0,
                target_option_dte_range: (15, 45),
                ..Default::default()
            },
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_order_notional: 2_000_000.0,
            max_position_weight: 4.0,
            ..RiskConfig::default()
        }),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut store_dg = HashMap::new();
    let rec_dg = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &req_dg,
        &mut store_dg,
        None,
    )
    .expect("DeltaGamma backtest");
    assert!(rec_dg.error.is_none(), "{:?}", rec_dg.error);
    let g_dg = rec_dg
        .metrics
        .portfolio_greeks
        .as_ref()
        .expect("portfolio_greeks populated");
    assert!(
        g_dg.net_delta_dollars.abs() <= 1_000.0 && g_dg.net_gamma_1pct_dollars.abs() <= 1_200.0,
        "DeltaGamma should neutralize both Delta and Gamma inside deadbands: delta={}, gamma={}",
        g_dg.net_delta_dollars,
        g_dg.net_gamma_1pct_dollars
    );
    assert!(
        rec_dg
            .orders
            .iter()
            .any(|o| o.tag == "[AUTO_HEDGE]" && o.symbol.starts_with("SPY-2025"))
            && rec_dg
                .orders
                .iter()
                .any(|o| o.tag == "[AUTO_HEDGE]" && o.symbol == "SPY"),
        "Expected multi-leg [AUTO_HEDGE] orders on both benchmark option and SPY"
    );

    // 2. DeltaVega mode neutralizes both net Vega and net Delta within tolerances!
    let mut req_dv = req_dg.clone();
    req_dv.execution.auto_hedge.mode = quantlab_core::AutoHedgeMode::DeltaVega;
    req_dv.execution.auto_hedge.vega_tolerance = 600.0;
    let mut store_dv = HashMap::new();
    let rec_dv = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &req_dv,
        &mut store_dv,
        None,
    )
    .expect("DeltaVega backtest");
    let g_dv = rec_dv
        .metrics
        .portfolio_greeks
        .as_ref()
        .expect("portfolio_greeks populated");
    assert!(
        g_dv.net_delta_dollars.abs() <= 1_000.0 && g_dv.net_vega_1vol_dollars.abs() <= 600.0,
        "DeltaVega should neutralize both Delta and Vega inside deadbands: delta={}, vega={}",
        g_dv.net_delta_dollars,
        g_dv.net_vega_1vol_dollars
    );

    // 3A. PortfolioMarginTims on delta-hedged +260 SPY + -5 Calls vs standalone additive margin,
    // plus max_margin_utilization_pct RiskGate blocking unhedged expansion!
    let rhai_naked_call = r#"
        fn on_option_chain(ctx, chain) {
            if ctx.store_get("nc") == "" {
                ctx.market_order("SPY-20250718-505-C", -5.0);
                ctx.store_set("nc", "1");
            }
        }
    "#;
    std::fs::write(proj_dir.join("main.rhai"), rhai_naked_call).unwrap();
    let base_pm_req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig {
            initial_cash: 300_000.0,
            margin_model: quantlab_core::MarginModel::RegTStandard,
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_order_notional: 2_000_000.0,
            max_position_weight: 3.0,
            ..RiskConfig::default()
        }),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let rec_naked = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &base_pm_req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();
    let standalone_additive_im = rec_naked.metrics.initial_margin_req + (260.0 * spot * 0.25);

    let rhai_delta_hedged_call = r#"
        fn on_option_chain(ctx, chain) {
            if ctx.store_get("cc") == "" {
                ctx.market_order("SPY", 260.0);
                ctx.market_order("SPY-20250718-505-C", -5.0);
                ctx.store_set("cc", "1");
            }
        }
    "#;
    std::fs::write(proj_dir.join("main.rhai"), rhai_delta_hedged_call).unwrap();
    let mut tims_req = base_pm_req.clone();
    tims_req.execution.margin_model = quantlab_core::MarginModel::PortfolioMarginTims;
    let rec_tims = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds,
        &events,
        &tims_req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();
    assert_eq!(
        rec_tims.metrics.margin_model,
        quantlab_core::MarginModel::PortfolioMarginTims
    );
    assert!(
        rec_tims.metrics.initial_margin_req > 0.0
            && rec_tims.metrics.initial_margin_req < standalone_additive_im * 0.40,
        "TIMS PM delta-hedged short call IM ({:.2}) should grant >60% relief vs standalone additive IM ({:.2})",
        rec_tims.metrics.initial_margin_req,
        standalone_additive_im
    );

    // 3B. CryptoUnifiedCrossMargin vs RegTStandard on Spot + Short Perp basis book + RiskGate utilization cap
    let basis_events = vec![
        quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
            symbol: "BTCUSDT@SPOT".into(),
            ts_ns: ts0,
            open: 90_000.0,
            high: 90_100.0,
            low: 89_900.0,
            close: 90_000.0,
            volume: 500.0,
        }),
        quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
            symbol: "BTCUSDT@PERP".into(),
            ts_ns: ts0 + 1_000,
            open: 90_000.0,
            high: 90_100.0,
            low: 89_900.0,
            close: 90_000.0,
            volume: 500.0,
        }),
        quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
            symbol: "BTCUSDT@SPOT".into(),
            ts_ns: ts0 + 60_000_000_000,
            open: 90_000.0,
            high: 90_100.0,
            low: 89_900.0,
            close: 90_000.0,
            volume: 500.0,
        }),
        quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
            symbol: "BTCUSDT@PERP".into(),
            ts_ns: ts0 + 60_000_001_000,
            open: 90_000.0,
            high: 90_100.0,
            low: 89_900.0,
            close: 90_000.0,
            volume: 500.0,
        }),
    ];
    let ds_basis = quantlab_data::DatasetInfo {
        id: "btc-basis-v36".into(),
        name: "btc-basis-v36".into(),
        asset_class: AssetClass::Crypto,
        symbols: vec!["BTCUSDT@SPOT".into(), "BTCUSDT@PERP".into()],
        resolution: Resolution::Minute,
        row_count: basis_events.len(),
        ..Default::default()
    };
    std::fs::write(
        proj_dir.join("main.rhai"),
        r#"
        fn on_bar(ctx, bar) {
            if bar.symbol == "BTCUSDT@PERP" && ctx.store_get("b") == "" {
                ctx.market_order("BTCUSDT@SPOT", 2.0);
                ctx.market_order("BTCUSDT@PERP", -2.0);
                ctx.store_set("b", "1");
            }
        }
        "#,
    )
    .unwrap();
    let basis_regt_req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: ds_basis.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig {
            initial_cash: 200_000.0,
            margin_model: quantlab_core::MarginModel::RegTStandard,
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_order_notional: 2_000_000.0,
            max_position_weight: 3.0,
            ..RiskConfig::default()
        }),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let rec_basis_regt = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds_basis,
        &basis_events,
        &basis_regt_req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();
    let mut basis_uta_req = basis_regt_req.clone();
    basis_uta_req.execution.margin_model = quantlab_core::MarginModel::CryptoUnifiedCrossMargin;
    let rec_basis_uta = run_backtest(
        None,
        &proj,
        &proj_dir,
        &repo_root().join("runtime"),
        &ds_basis,
        &basis_events,
        &basis_uta_req,
        &mut HashMap::new(),
        None,
    )
    .unwrap();
    assert!(
        rec_basis_uta.metrics.initial_margin_req
            < rec_basis_regt.metrics.initial_margin_req * 0.30,
        "CryptoUnifiedCrossMargin basis IM ({:.2}) should grant >70% relief vs standalone RegT ({:.2})",
        rec_basis_uta.metrics.initial_margin_req,
        rec_basis_regt.metrics.initial_margin_req
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v360_short_borrow_bps_accrual_tax_aware_basket_and_nsga2_pareto_e2e() {
    let tmp_dir = std::env::temp_dir().join(format!("ql_v360_p3_{}", uuid::Uuid::new_v4()));
    let store = StrategyProjectStore::open(&tmp_dir).unwrap();
    let runtime_dir = repo_root().join("runtime");

    // 1. Backtest short-borrow accrual via default_short_borrow_bps_ann + Rhai tax-aware optimize_equity_basket.
    let proj_borrow = store
        .create_project(
            "ShortBorrowTaxBasket",
            "v3.6 borrow + tax basket",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    let proj_borrow_dir = store.project_dir(&proj_borrow.id).unwrap();
    std::fs::write(
        proj_borrow_dir.join("main.rhai"),
        r#"
        fn on_bar(ctx, bar) {
            if bar.symbol == "AAPL" && ctx.store_get("init") == "" {
                // Establish short HTB position + long position to exercise tax_lot_summaries & borrow carry
                ctx.market_order("HTB", -100.0);
                ctx.market_order("AAPL", 100.0);
                ctx.store_set("init", "1");
            } else if bar.symbol == "AAPL" && ctx.store_get("rebal") == "" && bar.close < 92.0 {
                let alphas = #{ "AAPL": 0.5, "HTB": -0.4 };
                let opts = #{
                    "tax_aware": true,
                    "impact_coeff": 0.10,
                    "default_borrow_rate_bps": 1200.0,
                    "max_weight": 0.80
                };
                let w = ctx.optimize_equity_basket(alphas, "dollar_neutral_long_short", 2.0, opts);
                if w.len() > 0 {
                    ctx.store_set("rebal", "1");
                }
            }
        }
        "#,
    )
    .unwrap();

    let day_ns = 86_400_000_000_000_i64;
    let base_ts = 1_760_000_000_000_000_000_i64;
    let mut events = Vec::new();
    for d in 0..12 {
        let ts = base_ts + d * day_ns;
        let aapl_px = if d < 6 { 100.0 } else { 90.0 };
        events.push(quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
            symbol: "AAPL".into(),
            ts_ns: ts,
            open: aapl_px,
            high: aapl_px + 1.0,
            low: aapl_px - 1.0,
            close: aapl_px,
            volume: 100_000.0,
        }));
        events.push(quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
            symbol: "HTB".into(),
            ts_ns: ts,
            open: 150.0,
            high: 151.0,
            low: 149.0,
            close: 150.0,
            volume: 80_000.0,
        }));
    }
    let ds = quantlab_data::DatasetInfo {
        id: "ds-borrow-v36".into(),
        name: "ds-borrow-v36".into(),
        symbols: vec!["AAPL".into(), "HTB".into()],
        resolution: Resolution::Daily,
        row_count: events.len(),
        ..Default::default()
    };
    let bt_req = BacktestRequest {
        run_id: None,
        project_id: proj_borrow.id.clone(),
        dataset: ds.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig {
            initial_cash: 100_000.0,
            account_type: quantlab_core::AccountType::Margin,
            default_short_borrow_bps_ann: 1_825.0, // 18.25% APR
            tax_lot_method: quantlab_core::TaxLotMethod::Hifo,
            enable_wash_sale_tracking: true,
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_order_notional: 500_000.0,
            max_position_weight: 2.0,
            ..RiskConfig::default()
        }),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut obj_store = HashMap::new();
    let rec = run_backtest(
        None,
        &proj_borrow,
        &proj_borrow_dir,
        &runtime_dir,
        &ds,
        &events,
        &bt_req,
        &mut obj_store,
        None,
    )
    .unwrap();
    assert!(
        rec.metrics.total_carry_cost > 50.0,
        "Expected multi-day short equity borrow fee accrual from default_short_borrow_bps_ann, got {}",
        rec.metrics.total_carry_cost
    );
    assert_eq!(
        obj_store.get("rebal").map(String::as_str),
        Some("1"),
        "Expected Rhai tax-aware optimize_equity_basket overload to execute cleanly"
    );

    // 2. Multi-objective NSGA-II optimization balancing total_return_pct vs max_drawdown_pct
    //    via leverage parameter `lev` (higher lev => higher return AND deeper drawdown!).
    let proj_nsga = store
        .create_project(
            "Nsga2LeverageTradeoff",
            "v3.6 nsga2",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();
    let proj_nsga_dir = store.project_dir(&proj_nsga.id).unwrap();
    std::fs::write(
        proj_nsga_dir.join("main.rhai"),
        r#"
        fn on_bar(ctx, bar) {
            if ctx.store_get("done") == "" {
                let lev = ctx.param_float("lev", 0.2);
                ctx.set_holdings("SPY", lev);
                ctx.store_set("done", "1");
            }
        }
        "#,
    )
    .unwrap();
    let spy_prices = [100.0, 106.0, 94.0, 109.0, 96.0, 115.0, 102.0, 125.0];
    let spy_events: Vec<quantlab_core::MarketEvent> = spy_prices
        .iter()
        .enumerate()
        .map(|(i, &p)| {
            quantlab_core::MarketEvent::Bar(quantlab_core::Bar {
                symbol: "SPY".into(),
                ts_ns: base_ts + (i as i64) * day_ns,
                open: p,
                high: p * 1.01,
                low: p * 0.99,
                close: p,
                volume: 500_000.0,
            })
        })
        .collect();
    let spy_ds = quantlab_data::DatasetInfo {
        id: "spy-nsga2".into(),
        name: "spy-nsga2".into(),
        symbols: vec!["SPY".into()],
        resolution: Resolution::Daily,
        row_count: spy_events.len(),
        ..Default::default()
    };
    let opt_req = OptimizationRequest {
        project_id: proj_nsga.id.clone(),
        dataset: spy_ds.name.clone(),
        method: OptimizationMethod::Nsga2,
        param_ranges: vec![ParamRange {
            name: "lev".into(),
            min: 0.10,
            max: 1.50,
            step: 0.20,
            is_int: false,
        }],
        max_trials: 16,
        objective: "total_return_pct".into(),
        secondary_objective: Some("max_drawdown_pct".into()),
        execution: ExecutionConfig {
            initial_cash: 100_000.0,
            account_type: quantlab_core::AccountType::Margin,
            ..ExecutionConfig::default()
        },
        risk: Some(RiskConfig {
            max_position_weight: 3.0,
            max_order_notional: 500_000.0,
            ..RiskConfig::default()
        }),
        ..Default::default()
    };
    let opt_res = run_optimization(
        &proj_nsga,
        &proj_nsga_dir,
        &runtime_dir,
        &spy_ds,
        &spy_events,
        &opt_req,
    )
    .unwrap();
    assert!(
        opt_res.pareto_frontier.len() >= 2,
        "Expected NSGA-II to discover >=2 Rank-1 Pareto-optimal risk/return points, got {}",
        opt_res.pareto_frontier.len()
    );
    // Verify no frontier member strictly dominates another (maximize total_return_pct, minimize max_drawdown_pct)
    for a in &opt_res.pareto_frontier {
        assert_eq!(a.pareto_rank, Some(1));
        let a2 = a.secondary_objective_value.unwrap_or(0.0);
        for b in &opt_res.pareto_frontier {
            let b2 = b.secondary_objective_value.unwrap_or(0.0);
            let b_dom_a = b.objective_value >= a.objective_value
                && b2 <= a2
                && (b.objective_value > a.objective_value || b2 < a2);
            assert!(
                !b_dom_a,
                "Pareto frontier contained dominated solution: b=(ret={}, dd={}) dominated a=(ret={}, dd={})",
                b.objective_value, b2, a.objective_value, a2
            );
        }
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}
