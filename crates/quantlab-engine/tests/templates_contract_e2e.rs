use quantlab_core::{ExecutionConfig, RiskConfig};
use quantlab_data::DataCatalog;
use quantlab_engine::{run_backtest, BacktestRequest, BacktestStatus};
use quantlab_runtime::StrategyProjectStore;
use serde_json::json;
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

#[test]
fn all_starter_templates_validate_resolve_seeded_datasets_and_execute_cleanly() {
    let root = repo_root();
    let runtime_dir = root.join("runtime");
    let tmp = std::env::temp_dir().join(format!("ql_tmpl_contract_{}", Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp.join("data")).expect("open seeded DataCatalog");
    let store = StrategyProjectStore::open_with_workspace(&root, &tmp.join("workspace"))
        .expect("open isolated StrategyProjectStore");

    let templates = store.list_templates().expect("list templates");
    assert!(
        templates.len() >= 10,
        "Expected at least 10 starter templates, found {}",
        templates.len()
    );

    // Confirm every strategy.toml file explicitly declares a `resolution` key
    for tmpl in &templates {
        let manifest_raw = std::fs::read_to_string(
            root.join("strategies")
                .join("_templates")
                .join(&tmpl.id)
                .join("strategy.toml"),
        )
        .expect("read strategy.toml");
        assert!(
            manifest_raw
                .lines()
                .any(|l| l.trim_start().starts_with("resolution")),
            "Template {} strategy.toml must explicitly declare `resolution`",
            tmpl.id
        );

        let validation = store
            .validate_project(&tmpl.id)
            .unwrap_or_else(|e| panic!("validate_project({}) failed: {e}", tmpl.id));
        assert!(
            validation.ok,
            "Template {} failed syntax validation: {:?}",
            tmpl.id, validation.diagnostics
        );

        let project = store.get_project(&tmpl.id).expect("get_project");
        let project_dir = store.project_dir(&tmpl.id).expect("project_dir");

        // 1. Default dataset must exist out-of-the-box in DataCatalog::open()
        let (ds_info, events) = catalog
            .load_events(&project.manifest.default_dataset)
            .unwrap_or_else(|e| {
                panic!(
                    "Template {} references missing default_dataset '{}': {e}",
                    tmpl.id, project.manifest.default_dataset
                )
            });
        assert!(!events.is_empty());

        // 2. Smoke backtest with lowercase symbol overrides to prove case-insensitive normalization
        let mut params: HashMap<String, serde_json::Value> =
            project.manifest.parameters.clone().into_iter().collect();
        if let Some(v) = params.get_mut("symbol") {
            if let Some(s) = v.as_str() {
                *v = json!(s.to_lowercase());
            }
        }
        if let Some(v) = params.get_mut("leg_a") {
            if let Some(s) = v.as_str() {
                *v = json!(s.to_lowercase());
            }
        }
        if let Some(v) = params.get_mut("leg_b") {
            if let Some(s) = v.as_str() {
                *v = json!(s.to_lowercase());
            }
        }

        let max_slice = events.len().min(1_200);
        let req = BacktestRequest {
            run_id: None,
            project_id: project.id.clone(),
            dataset: ds_info.name.clone(),
            parameters: params,
            execution: ExecutionConfig::default(),
            risk: Some(RiskConfig::default()),
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        };
        let mut obj_store = HashMap::new();
        let rec = run_backtest(
            None,
            &project,
            &project_dir,
            &runtime_dir,
            &ds_info,
            &events[..max_slice],
            &req,
            &mut obj_store,
            None,
        )
        .unwrap_or_else(|e| panic!("Template {} smoke backtest failed: {e}", tmpl.id));

        assert_eq!(
            rec.status,
            BacktestStatus::Completed,
            "Template {} did not complete cleanly: {:?}",
            tmpl.id,
            rec.error
        );
        assert!(
            rec.error.is_none(),
            "Template {} reported error: {:?}",
            tmpl.id,
            rec.error
        );
    }

    // 3. Edge-case check: Avellaneda-Stoikov with max_inventory=0 and vpin_halt <= vpin_widen must never produce NaN/error
    let mm_proj = store.get_project("avellaneda_stoikov_mm_rhai").unwrap();
    let mm_dir = store.project_dir("avellaneda_stoikov_mm_rhai").unwrap();
    let (tick_ds, tick_events) = catalog.load_events("synth-btcusdt-ticks").unwrap();
    let mut edge_params: HashMap<String, serde_json::Value> =
        mm_proj.manifest.parameters.clone().into_iter().collect();
    edge_params.insert("max_inventory".into(), json!(0.0));
    edge_params.insert("vpin_widen_threshold".into(), json!(0.65));
    edge_params.insert("vpin_halt_threshold".into(), json!(0.65));
    let edge_rec = run_backtest(
        None,
        &mm_proj,
        &mm_dir,
        &runtime_dir,
        &tick_ds,
        &tick_events[..500],
        &BacktestRequest {
            run_id: None,
            project_id: mm_proj.id.clone(),
            dataset: tick_ds.name.clone(),
            parameters: edge_params,
            execution: ExecutionConfig::default(),
            risk: Some(RiskConfig::default()),
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        },
        &mut HashMap::new(),
        None,
    )
    .expect("edge-case Avellaneda-Stoikov backtest");
    assert_eq!(edge_rec.status, BacktestStatus::Completed);
    assert!(edge_rec.metrics.final_equity.is_finite());

    // 4. Reverse-alphabetical leg order check on pairs_stat_arb_rhai (SPY vs AAPL on synth-us-daily)
    let pairs_proj = store.get_project("pairs_stat_arb_rhai").unwrap();
    let pairs_dir = store.project_dir("pairs_stat_arb_rhai").unwrap();
    let (daily_ds, daily_events) = catalog.load_events("synth-us-daily").unwrap();
    let mut pair_params: HashMap<String, serde_json::Value> =
        pairs_proj.manifest.parameters.clone().into_iter().collect();
    pair_params.insert("leg_a".into(), json!("spy"));
    pair_params.insert("leg_b".into(), json!("aapl"));
    pair_params.insert("entry_z".into(), json!(1.2));
    let pairs_rec = run_backtest(
        None,
        &pairs_proj,
        &pairs_dir,
        &runtime_dir,
        &daily_ds,
        &daily_events[..900],
        &BacktestRequest {
            run_id: None,
            project_id: pairs_proj.id.clone(),
            dataset: daily_ds.name.clone(),
            parameters: pair_params,
            execution: ExecutionConfig::default(),
            risk: Some(RiskConfig::default()),
            benchmark_symbol: None,
            auxiliary_datasets: Vec::new(),
        },
        &mut HashMap::new(),
        None,
    )
    .expect("pairs_stat_arb_rhai SPY vs AAPL backtest");
    assert_eq!(pairs_rec.status, BacktestStatus::Completed);
    assert!(
        pairs_rec.metrics.total_trades > 0,
        "Expected synchronized log-spread Pairs StatArb (SPY vs AAPL) to execute trades"
    );

    let _ = std::fs::remove_dir_all(&tmp);
}
