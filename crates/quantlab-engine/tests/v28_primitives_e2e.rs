use quantlab_core::{
    AssetClass, Bar, DataProvenance, ExecutionConfig, MarketEvent, Resolution, StrategyLanguage,
};
use quantlab_data::DatasetInfo;
use quantlab_engine::{
    run_backtest, BacktestRequest, OptimizationMethod, OptimizationRequest, ParamRange,
    WalkForwardMode,
};
use quantlab_runtime::{ProjectFileInfo, ProjectManifest, StrategyProject};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;

fn repo_runtime_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("runtime")
}

fn temp_project(
    name: &str,
    lang: StrategyLanguage,
    entry: &str,
    code: &str,
) -> (StrategyProject, PathBuf) {
    let dir = std::env::temp_dir().join(format!("ql_v28_{name}_{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(entry), code).unwrap();
    let manifest = ProjectManifest {
        name: name.into(),
        description: "v2.8 test strategy".into(),
        language: lang,
        entry_file: entry.into(),
        default_dataset: "synth".into(),
        resolution: Resolution::Minute,
        parameters: BTreeMap::new(),
        symbol_properties: BTreeMap::new(),
        tags: Vec::new(),
        updated_at: String::new(),
    };
    let proj = StrategyProject {
        id: name.into(),
        manifest,
        files: vec![ProjectFileInfo {
            path: entry.into(),
            size_bytes: code.len() as u64,
            sha256: String::new(),
        }],
        tree_hash: String::new(),
    };
    (proj, dir)
}

fn make_dataset(symbols: Vec<&str>) -> DatasetInfo {
    DatasetInfo {
        id: "synth".into(),
        name: "synth".into(),
        description: "test".into(),
        asset_class: AssetClass::Equity,
        resolution: Resolution::Minute,
        provenance: DataProvenance::Synthetic,
        is_tick: false,
        schema_kind: quantlab_core::DatasetSchemaKind::Bars,
        symbols: symbols.into_iter().map(|s| s.to_string()).collect(),
        row_count: 0,
        start_ts_ns: Some(0),
        end_ts_ns: Some(0),
        content_hash: "h".into(),
        file_path: "h".into(),
        file_size_bytes: 0,
        created_at: String::new(),
        warnings: Vec::new(),
        symbol_properties: BTreeMap::new(),
        corporate_actions: Vec::new(),
        fundamentals: Vec::new(),
        earnings_events: Vec::new(),
        constituent_windows: BTreeMap::new(),
    }
}

#[test]
fn rhai_history_calendar_schedule_and_dynamic_universe_selection_work_end_to_end() {
    let code = r#"
fn initialize(ctx) {
    ctx.set_calendar("nyse");
    ctx.schedule_rule("open_check", "every_trading_day", "after_open:5", "nyse");
    ctx.register_universe(3, 1, 0.0, 0.0);
    ctx.state_set("fired_open", 0);
    ctx.state_set("saw_history", 0);
}

fn on_universe_selection(ctx, candidates) {
    let picked = [];
    if candidates.len() > 0 {
        picked.push(candidates[0].symbol);
    }
    picked
}

fn on_securities_changed(ctx, added, removed) {
    ctx.log("UNIVERSE_CHANGE added=" + added.len().to_string() + " removed=" + removed.len().to_string());
    if added.len() > 0 {
        ctx.log("PICKED=" + added[0]);
    }
}

fn on_schedule(ctx, name) {
    if name == "open_check" {
        let c = ctx.state_int("fired_open", 0) + 1;
        ctx.state_set("fired_open", c);
        ctx.log("SCHED_OPEN count=" + c.to_string());
    }
}

fn on_bar(ctx, bar) {
    let h = ctx.history(bar.symbol, 4, "minute");
    if h.len() == 4 && ctx.state_int("saw_history", 0) == 0 {
        ctx.state_set("saw_history", 1);
        ctx.log("HISTORY_OK sym=" + bar.symbol + " n=" + h.len().to_string());
    }
}
"#;
    let (proj, dir) = temp_project("rhai_v28", StrategyLanguage::Rhai, "main.rhai", code);
    let ds = make_dataset(vec!["LOW", "HIGH"]);
    // 2026-07-06 13:30 UTC (09:30 EDT NYSE open), 10 minutes
    let base_ts = chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 7, 6, 13, 30, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let mut events = Vec::new();
    for m in 0..10i64 {
        let ts = base_ts + m * 60 * 1_000_000_000;
        events.push(MarketEvent::Bar(Bar {
            symbol: "LOW".into(),
            ts_ns: ts,
            open: 10.0,
            high: 10.5,
            low: 9.8,
            close: 10.0 + m as f64 * 0.1,
            volume: 10.0,
        }));
        events.push(MarketEvent::Bar(Bar {
            symbol: "HIGH".into(),
            ts_ns: ts,
            open: 500.0,
            high: 505.0,
            low: 498.0,
            close: 500.0 + m as f64,
            volume: 1_000.0,
        }));
    }
    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: None,
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut store = HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &dir,
        &repo_runtime_dir(),
        &ds,
        &events,
        &req,
        &mut store,
        None,
    )
    .unwrap();
    let joined: String = rec
        .logs
        .iter()
        .map(|l| l.message.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined.contains("PICKED=HIGH"),
        "Expected HIGH picked by universe selector, logs: {joined}"
    );
    assert!(
        joined.contains("SCHED_OPEN count=1"),
        "Expected NYSE open+5m schedule to fire once, logs: {joined}"
    );
    assert!(
        joined.contains("HISTORY_OK"),
        "Expected ctx.history(sym, 4) to return 4 bars, logs: {joined}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn python_history_and_schedule_rules_work_end_to_end() {
    let code = r#"
from quantlab import QCAlgorithm, Resolution

class PyV28(QCAlgorithm):
    def initialize(self):
        self.set_calendar("nyse")
        self.schedule.on(
            self.date_rules.every_day(),
            self.time_rules.after_market_open(5),
            self.open_cb,
            name="py_open",
        )
        self.logged_hist = False

    def open_cb(self):
        self.log("PY_SCHED_FIRED")

    def on_bar(self, bar):
        hist = self.history(bar.symbol, 3, Resolution.MINUTE)
        if len(hist) == 3 and not self.logged_hist:
            self.logged_hist = True
            self.log(f"PY_HISTORY_OK n={len(hist)} last={hist[-1]['close']:.2f}")
"#;
    let (proj, dir) = temp_project("py_v28", StrategyLanguage::Python, "main.py", code);
    let ds = make_dataset(vec!["SPY"]);
    let base_ts = chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 7, 6, 13, 30, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let events: Vec<MarketEvent> = (0..10i64)
        .map(|m| {
            MarketEvent::Bar(Bar {
                symbol: "SPY".into(),
                ts_ns: base_ts + m * 60 * 1_000_000_000,
                open: 400.0,
                high: 402.0,
                low: 399.0,
                close: 400.0 + m as f64,
                volume: 500.0,
            })
        })
        .collect();
    let req = BacktestRequest {
        run_id: None,
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: None,
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut store = HashMap::new();
    let rec = run_backtest(
        None,
        &proj,
        &dir,
        &repo_runtime_dir(),
        &ds,
        &events,
        &req,
        &mut store,
        None,
    )
    .unwrap();
    let joined: String = rec
        .logs
        .iter()
        .map(|l| l.message.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined.contains("PY_SCHED_FIRED"),
        "Expected Python schedule rule callback, logs: {joined}"
    );
    assert!(
        joined.contains("PY_HISTORY_OK n=3"),
        "Expected Python self.history(sym, 3), logs: {joined}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bayesian_tpe_and_rolling_walk_forward_matrix_produce_stitched_oos_and_dsr() {
    let code = r#"
fn initialize(ctx) {
    let p = ctx.param_int("fast", 3);
    ctx.sma("SPY", p);
    ctx.state_set("key", "sma:SPY:" + p.to_string());
}
fn on_bar(ctx, bar) {
    let k = ctx.state_str("key");
    if !ctx.ind_ready(k) { return; }
    let ma = ctx.ind_value(k);
    if bar.close > ma && ctx.position_qty("SPY") <= 0.0 {
        ctx.set_holdings("SPY", 0.9);
    } else if bar.close < ma && ctx.position_qty("SPY") > 0.0 {
        ctx.liquidate("SPY");
    }
}
"#;
    let (proj, dir) = temp_project("wf_tpe", StrategyLanguage::Rhai, "main.rhai", code);
    let ds = make_dataset(vec!["SPY"]);
    let events: Vec<MarketEvent> = (0..180i64)
        .map(|m| {
            let px = 100.0 + m as f64 * 0.15 + (m as f64 * 0.35).sin() * 2.5;
            MarketEvent::Bar(Bar {
                symbol: "SPY".into(),
                ts_ns: (m + 1) * 60 * 1_000_000_000,
                open: px,
                high: px + 0.5,
                low: px - 0.5,
                close: px,
                volume: 100.0,
            })
        })
        .collect();

    let req = OptimizationRequest {
        project_id: proj.id.clone(),
        dataset: ds.name.clone(),
        method: OptimizationMethod::BayesianTpe,
        param_ranges: vec![ParamRange {
            name: "fast".into(),
            min: 2.0,
            max: 12.0,
            step: 1.0,
            is_int: true,
        }],
        max_trials: 10,
        objective: "sharpe_ratio".into(),
        walk_forward_split: Some(0.65),
        walk_forward_mode: WalkForwardMode::Rolling,
        walk_forward_windows: Some(3),
        cpcv_groups: None,
        cpcv_test_groups: None,
        purge_bars: None,
        embargo_pct: None,
        base_parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: None,
        ..Default::default()
    };
    let res =
        quantlab_engine::run_optimization(&proj, &dir, &repo_runtime_dir(), &ds, &events, &req)
            .unwrap();
    assert_eq!(res.method, OptimizationMethod::BayesianTpe);
    assert_eq!(res.trial_count, 10);
    assert_eq!(res.walk_forward_folds.len(), 3);
    assert!(res.stitched_oos_equity.len() > 20);
    assert!(res.stitched_oos_metrics.is_some());
    assert!(res.deflated_sharpe_ratio >= 0.0 && res.deflated_sharpe_ratio <= 1.0);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn v301_paper_session_supports_history_schedule_rules_and_universe_selection() {
    use chrono::Timelike;
    use quantlab_engine::ibkr::{ExecutionVenue, IbkrConfig};
    use quantlab_engine::{MarketFeedSource, PaperDeployRequest, PaperEngineManager};

    let now_utc = chrono::Utc::now();
    let hh = now_utc.hour();
    let mm = now_utc.minute();
    let code = format!(
        r#"
fn initialize(ctx) {{
    ctx.set_calendar("crypto24x7");
    ctx.schedule_rule("live_now", "every_trading_day", "at:{hh:02}:{mm:02}", "crypto24x7");
    ctx.register_universe(2, 1, 0.0, 0.0);
    ctx.state_set("hist_logged", 0);
    ctx.state_set("sched_logged", 0);
}}

fn on_universe_selection(ctx, candidates) {{
    let out = [];
    if candidates.len() > 0 {{
        out.push(candidates[0].symbol);
    }}
    out
}}

fn on_securities_changed(ctx, added, removed) {{
    ctx.log("PAPER_UNIVERSE_CHANGED=" + added.len().to_string());
}}

fn on_schedule(ctx, name) {{
    if name == "live_now" && ctx.state_int("sched_logged", 0) == 0 {{
        ctx.state_set("sched_logged", 1);
        ctx.log("PAPER_SCHED_FIRED=" + name);
    }}
}}

fn on_tick(ctx, tick) {{
    let h = ctx.history(tick.symbol, 1, "minute");
    if h.len() >= 1 && ctx.state_int("hist_logged", 0) == 0 {{
        ctx.state_set("hist_logged", 1);
        ctx.log("PAPER_HISTORY_OK n=" + h.len().to_string());
    }}
}}
"#
    );
    let (mut proj, dir) = temp_project("paper_v28", StrategyLanguage::Rhai, "main.rhai", &code);
    proj.manifest.resolution = Resolution::Tick;
    let mgr = PaperEngineManager::new();
    let snap = mgr
        .deploy(
            proj.clone(),
            dir.clone(),
            repo_runtime_dir(),
            PaperDeployRequest {
                project_id: proj.id.clone(),
                symbol: "BTCUSDT".into(),
                execution_venue: ExecutionVenue::LocalPaper,
                feed_source: MarketFeedSource::SimulatedTick,
                resolution: Some(Resolution::Tick),
                tick_interval_ms: 15,
                start_price: 68000.0,
                parameters: HashMap::new(),
                execution: ExecutionConfig::default(),
                risk: None,
                ibkr: IbkrConfig::default(),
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

    let mut joined = String::new();
    for _ in 0..30 {
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        let cur = mgr.get(&snap.id).unwrap();
        joined = cur
            .logs
            .iter()
            .map(|l| l.message.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        if joined.contains("PAPER_HISTORY_OK") && joined.contains("PAPER_SCHED_FIRED=live_now") {
            break;
        }
    }
    let _ = mgr.stop(&snap.id).await;
    let _ = fs::remove_dir_all(&dir);
    assert!(
        joined.contains("PAPER_HISTORY_OK"),
        "Expected live paper history() hit, logs: {joined}"
    );
    assert!(
        joined.contains("PAPER_SCHED_FIRED=live_now"),
        "Expected live paper scheduled rule fire, logs: {joined}"
    );
}
