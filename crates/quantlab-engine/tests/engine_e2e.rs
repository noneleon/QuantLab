use quantlab_core::{AssetClass, ExecutionConfig, OrderStatus, Resolution, RiskConfig, StrategyLanguage};
use quantlab_data::{DataCatalog, SyntheticBarSpec, SyntheticTickSpec};
use quantlab_engine::{
    combine_backtest_portfolios, render_backtest_html_report, run_backtest, run_monte_carlo,
    run_optimization, run_quantbook_research, AllocationMode, BacktestRequest, OptimizationMethod,
    OptimizationRequest, ParamRange, PortfolioCombineRequest, ResearchIndicatorReq,
    ResearchRequest,
};
use quantlab_runtime::StrategyProjectStore;
use serde_json::json;
use std::collections::HashMap;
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
        rec1.equity_curve.windows(2).all(|w| w[1].ts_ns > w[0].ts_ns),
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
        base_parameters: HashMap::from([("symbol".into(), json!("SPY"))]),
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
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
        .create_project(&proj_id, "orderbook + order_event test", StrategyLanguage::Rhai, None)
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
            bids: vec![OrderBookLevel { price: 100.0, size: 10.0 }],
            asks: vec![OrderBookLevel { price: 100.5, size: 10.0 }],
        }),
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 2_000_000,
            bids: vec![OrderBookLevel { price: 101.0, size: 10.0 }],
            asks: vec![OrderBookLevel { price: 101.5, size: 10.0 }],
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
    };
    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: info.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: Some(RiskConfig::default()),
        benchmark_symbol: Some("BTCUSDT".into()),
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

