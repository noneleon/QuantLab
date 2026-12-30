use quantlab_core::{AssetClass, BrokeragePreset, ExecutionConfig, RiskConfig};
use quantlab_data::{DataCatalog, SyntheticTickSpec};
use quantlab_engine::{
    analyze_hft_microstructure, run_backtest, run_hft_latency_sweep, BacktestRequest,
    HftAnalyzeRequest, HftLatencySweepRequest,
};
use quantlab_runtime::StrategyProjectStore;
use std::collections::HashMap;
use std::path::PathBuf;
use uuid::Uuid;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn temp_catalog_with_hft_ticks(count: usize) -> (PathBuf, DataCatalog) {
    let dir = std::env::temp_dir().join(format!("ql_hft_test_{}", Uuid::new_v4()));
    let catalog = DataCatalog::open(&dir).expect("open temp DataCatalog");
    catalog
        .create_synthetic_ticks(
            "hft-btc-1ms",
            "1ms Hawkes HFT test ticks",
            AssetClass::Crypto,
            SyntheticTickSpec {
                symbol: "BTCUSDT".into(),
                count,
                interval_ms: 1,
                start_price: 68_500.0,
                spread_bps: 1.4,
                seed: 2026,
            },
        )
        .expect("create synthetic HFT ticks");
    (dir, catalog)
}

#[test]
fn hft_microstructure_profiler_detects_positive_predictive_alpha_and_vpin() {
    let (tmp_dir, catalog) = temp_catalog_with_hft_ticks(10_000);

    let rep = analyze_hft_microstructure(
        &HftAnalyzeRequest {
            dataset: "hft-btc-1ms".into(),
            symbol: Some("BTCUSDT".into()),
        },
        &catalog,
    )
    .expect("analyze HFT microstructure");

    assert_eq!(rep.tick_count, 10_000);
    assert_eq!(rep.symbol, "BTCUSDT");
    assert_eq!(rep.signal_alpha.len(), 4);
    assert!(rep.avg_spread_bps > 0.5 && rep.avg_spread_bps < 5.0);
    assert!(rep.avg_vpin >= 0.0 && rep.avg_vpin <= 1.0);
    assert!(rep.max_vpin >= rep.avg_vpin);
    assert!(rep.avg_tick_rate_hz > 100.0);

    // Stoikov Microprice Divergence and L1 OBI must show genuine positive 1-tick predictive IC
    let micro_row = &rep.signal_alpha[0];
    let obi_row = &rep.signal_alpha[1];
    assert!(
        micro_row.ic_1_tick > 0.05,
        "Expected positive 1-tick IC for Stoikov Microprice, got {}",
        micro_row.ic_1_tick
    );
    assert!(
        obi_row.ic_1_tick > 0.05,
        "Expected positive 1-tick IC for L1 OBI, got {}",
        obi_row.ic_1_tick
    );
    assert!(
        micro_row.top_quantile_edge_5_tick_bps > 0.0,
        "Expected positive top-quantile 5-tick edge, got {}",
        micro_row.top_quantile_edge_5_tick_bps
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn rhai_avellaneda_stoikov_hft_market_maker_earns_maker_rebates_with_fifo_queue() {
    let root = repo_root();
    let runtime_dir = root.join("runtime");
    let (tmp_dir, catalog) = temp_catalog_with_hft_ticks(8_000);
    let projects = StrategyProjectStore::open_with_workspace(&root, &tmp_dir.join("workspace"))
        .expect("open StrategyProjectStore");

    let project = projects
        .get_project("avellaneda_stoikov_mm_rhai")
        .expect("load avellaneda_stoikov_mm_rhai project");
    let project_dir = projects
        .project_dir("avellaneda_stoikov_mm_rhai")
        .expect("project_dir");
    let (ds_info, events) = catalog.load_events("hft-btc-1ms").expect("load_events");

    let exec = ExecutionConfig {
        initial_cash: 100_000.0,
        brokerage_preset: BrokeragePreset::HftMakerRebate,
        queue_position_model: true,
        simulated_latency_us: 50,
        ..ExecutionConfig::default()
    }
    .normalized();

    let req = BacktestRequest {
        run_id: None,
        project_id: project.id.clone(),
        dataset: "hft-btc-1ms".into(),
        parameters: project.manifest.parameters.clone().into_iter().collect(),
        execution: exec,
        risk: Some(RiskConfig::default()),
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };

    let mut store = HashMap::new();
    let rec = run_backtest(
        None,
        &project,
        &project_dir,
        &runtime_dir,
        &ds_info,
        &events,
        &req,
        &mut store,
        None,
    )
    .expect("run Rhai Avellaneda-Stoikov HFT backtest");

    assert!(
        rec.error.is_none(),
        "Unexpected Rhai HFT error: {:?}",
        rec.error
    );
    assert!(
        rec.metrics.maker_fills > 0,
        "Expected passive Maker fills with FIFO queue model, got maker_fills={}",
        rec.metrics.maker_fills
    );
    assert!(
        rec.metrics.maker_ratio_pct > 50.0,
        "Expected majority Maker fills for Avellaneda-Stoikov MM, got {}%",
        rec.metrics.maker_ratio_pct
    );
    assert!(
        rec.metrics.total_fees < 0.0,
        "Expected net negative fees (Maker Rebates credited to cash!), got total_fees={}",
        rec.metrics.total_fees
    );
    assert!(
        rec.metrics.net_profit > 0.0,
        "Expected positive net profit for Avellaneda-Stoikov HFT MM, got net_profit={}",
        rec.metrics.net_profit
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn python_ofi_stat_arb_hft_sniper_and_rayon_latency_sweep_work() {
    let root = repo_root();
    let runtime_dir = root.join("runtime");
    let (tmp_dir, catalog) = temp_catalog_with_hft_ticks(3_500);
    let projects = StrategyProjectStore::open_with_workspace(&root, &tmp_dir.join("workspace"))
        .expect("open StrategyProjectStore");

    let project = projects
        .get_project("ofi_stat_arb_hft_python")
        .expect("load ofi_stat_arb_hft_python project");

    let sweep = run_hft_latency_sweep(
        &HftLatencySweepRequest {
            project_id: project.id.clone(),
            dataset: "hft-btc-1ms".into(),
            latencies_us: vec![0, 250, 5_000],
            parameters: project.manifest.parameters.clone().into_iter().collect(),
            execution: ExecutionConfig {
                initial_cash: 100_000.0,
                brokerage_preset: BrokeragePreset::HftMakerRebate,
                queue_position_model: true,
                ..ExecutionConfig::default()
            }
            .normalized(),
            risk: Some(RiskConfig::default()),
        },
        &projects,
        &catalog,
        &runtime_dir,
    )
    .expect("run Rayon HFT latency sweep on Python OFI sniper");

    assert_eq!(sweep.trials.len(), 3);
    assert_eq!(sweep.trials[0].latency_us, 0);
    assert_eq!(sweep.trials[1].latency_us, 250);
    assert_eq!(sweep.trials[2].latency_us, 5_000);
    assert!(
        sweep.trials[0].total_trades > 0,
        "Expected Python OFI + Microprice HFT strategy to execute trades"
    );
    assert!(
        sweep.trials[0].net_profit > 0.0,
        "Expected positive net profit at 0us co-located latency for Python OFI strategy, got {}",
        sweep.trials[0].net_profit
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn v350_l2_diff_depth_sync_and_maker_markout_curve() {
    use quantlab_engine::adapters::{L2DiffDepthEvent, L2DiffDepthSynchronizer};

    let mut sync = L2DiffDepthSynchronizer::new("btcusdt");
    assert!(sync.needs_resync);

    // Pre-snapshot deltas are buffered without emitting a book.
    assert!(sync
        .apply_diff(
            L2DiffDepthEvent {
                first_update_id: 9,
                final_update_id: 10,
                ts_ns: 100,
                bids: vec![(100.0, 2.0)],
                asks: vec![],
            },
            5,
        )
        .is_none());
    assert!(sync
        .apply_diff(
            L2DiffDepthEvent {
                first_update_id: 11,
                final_update_id: 12,
                ts_ns: 200,
                bids: vec![(100.0, 4.5)],
                asks: vec![(100.5, 3.0)],
            },
            5,
        )
        .is_none());

    // Applying snapshot at update_id=10 discards stale 9..=10 and replays 11..=12 seamlessly.
    let snap = sync.apply_snapshot(10, 150, &[(99.5, 1.0)], &[(101.0, 2.0)], 5);
    assert!(!sync.needs_resync);
    assert_eq!(sync.gap_count, 0);
    assert_eq!(sync.last_update_id, Some(12));
    assert!((snap.bids[0].price - 100.0).abs() < 1e-6);
    assert!((snap.bids[0].size - 4.5).abs() < 1e-6);

    // Introducing a sequence gap triggers needs_resync and increments gap_count.
    assert!(sync
        .apply_diff(
            L2DiffDepthEvent {
                first_update_id: 20,
                final_update_id: 21,
                ts_ns: 300,
                bids: vec![(100.0, 1.0)],
                asks: vec![],
            },
            5,
        )
        .is_none());
    assert!(sync.needs_resync);
    assert_eq!(sync.gap_count, 1);

    // Verify HFT microstructure profiler emits 1s / 5s / 30s maker markout curve.
    let (tmp_dir, catalog) = temp_catalog_with_hft_ticks(4_000);
    let rep = analyze_hft_microstructure(
        &HftAnalyzeRequest {
            dataset: "hft-btc-1ms".into(),
            symbol: Some("BTCUSDT".into()),
        },
        &catalog,
    )
    .expect("analyze HFT microstructure");
    assert_eq!(rep.maker_markout_curve.len(), 3);
    assert!((rep.maker_markout_curve[0].horizon_secs - 1.0).abs() < 1e-9);
    assert!((rep.maker_markout_curve[1].horizon_secs - 5.0).abs() < 1e-9);
    assert!((rep.maker_markout_curve[2].horizon_secs - 30.0).abs() < 1e-9);
    assert!(rep.maker_markout_1s_bps.is_finite());
    assert!(rep.maker_markout_5s_bps.is_finite());
    assert!(rep.maker_markout_30s_bps.is_finite());
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
