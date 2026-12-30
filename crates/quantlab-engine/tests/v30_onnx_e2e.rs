use quantlab_core::{
    AssetClass, Bar, DataProvenance, DatasetSchemaKind, ExecutionConfig, MarketEvent, Resolution,
    StrategyLanguage,
};
use quantlab_data::DatasetInfo;
use quantlab_engine::{run_backtest, BacktestRequest};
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

fn pb_varint(out: &mut Vec<u8>, mut val: u64) {
    while val >= 0x80 {
        out.push(((val as u8) & 0x7f) | 0x80);
        val >>= 7;
    }
    out.push(val as u8);
}
fn pb_tag(out: &mut Vec<u8>, field: u32, wire: u8) {
    pb_varint(out, ((field as u64) << 3) | (wire as u64));
}
fn pb_bytes(out: &mut Vec<u8>, field: u32, data: &[u8]) {
    pb_tag(out, field, 2);
    pb_varint(out, data.len() as u64);
    out.extend_from_slice(data);
}
fn pb_str(out: &mut Vec<u8>, field: u32, s: &str) {
    pb_bytes(out, field, s.as_bytes());
}
fn pb_int64(out: &mut Vec<u8>, field: u32, v: i64) {
    pb_tag(out, field, 0);
    pb_varint(out, v as u64);
}
fn make_vi(name: &str, dims: &[i64]) -> Vec<u8> {
    let mut shape = Vec::new();
    for &d in dims {
        let mut dim = Vec::new();
        pb_int64(&mut dim, 1, d);
        pb_bytes(&mut shape, 1, &dim);
    }
    let mut tt = Vec::new();
    pb_int64(&mut tt, 1, 1);
    pb_bytes(&mut tt, 2, &shape);
    let mut tp = Vec::new();
    pb_bytes(&mut tp, 1, &tt);
    let mut vi = Vec::new();
    pb_str(&mut vi, 1, name);
    pb_bytes(&mut vi, 2, &tp);
    vi
}
fn make_ft(name: &str, dims: &[i64], data: &[f32]) -> Vec<u8> {
    let mut t = Vec::new();
    for &d in dims {
        pb_int64(&mut t, 1, d);
    }
    pb_int64(&mut t, 2, 1);
    pb_str(&mut t, 8, name);
    let mut raw = Vec::with_capacity(data.len() * 4);
    for &v in data {
        raw.extend_from_slice(&v.to_le_bytes());
    }
    pb_bytes(&mut t, 9, &raw);
    t
}
fn build_linear_onnx(w: [f32; 3], b: f32) -> Vec<u8> {
    let mut n1 = Vec::new();
    pb_str(&mut n1, 1, "input");
    pb_str(&mut n1, 1, "W");
    pb_str(&mut n1, 2, "mm");
    pb_str(&mut n1, 4, "MatMul");
    let mut n2 = Vec::new();
    pb_str(&mut n2, 1, "mm");
    pb_str(&mut n2, 1, "b");
    pb_str(&mut n2, 2, "output");
    pb_str(&mut n2, 4, "Add");
    let mut g = Vec::new();
    pb_bytes(&mut g, 1, &n1);
    pb_bytes(&mut g, 1, &n2);
    pb_str(&mut g, 2, "g");
    pb_bytes(&mut g, 5, &make_ft("W", &[3, 1], &w));
    pb_bytes(&mut g, 5, &make_ft("b", &[1], &[b]));
    pb_bytes(&mut g, 11, &make_vi("input", &[1, 3]));
    pb_bytes(&mut g, 12, &make_vi("output", &[1, 1]));
    let mut op = Vec::new();
    pb_str(&mut op, 1, "");
    pb_int64(&mut op, 2, 13);
    let mut m = Vec::new();
    pb_int64(&mut m, 1, 7);
    pb_bytes(&mut m, 7, &g);
    pb_bytes(&mut m, 8, &op);
    m
}

fn make_proj_and_ds(
    name: &str,
    lang: StrategyLanguage,
    entry: &str,
    code: &str,
) -> (StrategyProject, PathBuf, DatasetInfo) {
    let dir = std::env::temp_dir().join(format!("ql_v30_{name}_{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(entry), code).unwrap();
    fs::write(
        dir.join("alpha.onnx"),
        build_linear_onnx([0.5, 0.0, 0.0], 1.5),
    )
    .unwrap();
    let proj = StrategyProject {
        id: name.into(),
        manifest: ProjectManifest {
            name: name.into(),
            description: "v3.0 ONNX test".into(),
            language: lang,
            entry_file: entry.into(),
            default_dataset: "ds".into(),
            resolution: Resolution::Minute,
            parameters: BTreeMap::new(),
            symbol_properties: BTreeMap::new(),
            tags: Vec::new(),
            updated_at: String::new(),
        },
        files: vec![ProjectFileInfo {
            path: entry.into(),
            size_bytes: code.len() as u64,
            sha256: String::new(),
        }],
        tree_hash: String::new(),
    };
    let ds = DatasetInfo {
        id: "ds".into(),
        name: "ds".into(),
        description: "ds".into(),
        asset_class: AssetClass::Equity,
        resolution: Resolution::Minute,
        provenance: DataProvenance::Synthetic,
        is_tick: false,
        schema_kind: DatasetSchemaKind::Bars,
        symbols: vec!["SPY".into()],
        row_count: 3,
        start_ts_ns: Some(0),
        end_ts_ns: Some(180_000_000_000),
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
    };
    (proj, dir, ds)
}

#[test]
fn rhai_and_python_run_in_process_onnx_inference_in_backtest() {
    let events: Vec<MarketEvent> = [10.0, 20.0, 30.0]
        .into_iter()
        .enumerate()
        .map(|(i, px)| {
            MarketEvent::Bar(Bar {
                symbol: "SPY".into(),
                ts_ns: (i as i64 + 1) * 60_000_000_000,
                open: px,
                high: px,
                low: px,
                close: px,
                volume: 100.0,
            })
        })
        .collect();

    // 1. Rhai direct ctx.onnx_load + ctx.onnx_predict
    let rhai_code = r#"
fn initialize(ctx) {
    let ok = ctx.onnx_load("alpha", "alpha.onnx");
    ctx.log("RHAI_ONNX_LOAD=" + ok.to_string());
}
fn on_bar(ctx, bar) {
    let score = ctx.onnx_predict("alpha", [bar.close, 0.0, 0.0]);
    ctx.log("RHAI_SCORE=" + score.to_string());
}
"#;
    let (r_proj, r_dir, ds) =
        make_proj_and_ds("rhai_onnx", StrategyLanguage::Rhai, "main.rhai", rhai_code);
    let r_req = BacktestRequest {
        run_id: None,
        project_id: r_proj.id.clone(),
        dataset: "ds".into(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: None,
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut store = HashMap::new();
    let r_rec = run_backtest(
        None,
        &r_proj,
        &r_dir,
        &repo_runtime_dir(),
        &ds,
        &events,
        &r_req,
        &mut store,
        None,
    )
    .unwrap();
    let r_logs: String = r_rec
        .logs
        .iter()
        .map(|l| l.message.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(r_logs.contains("RHAI_ONNX_LOAD=true"), "logs: {r_logs}");
    // 0.5 * 20.0 + 1.5 = 11.5
    assert!(r_logs.contains("RHAI_SCORE=11.5"), "logs: {r_logs}");
    let _ = fs::remove_dir_all(&r_dir);

    // 2. Python declarative Rust-side self.onnx_bind + self.onnx_score
    let py_code = r#"
from quantlab import QCAlgorithm

class PyOnnx(QCAlgorithm):
    def initialize(self):
        self.onnx_bind("alpha", "alpha.onnx", ["price", "ofi", "obi"])

    def on_bar(self, bar):
        s = self.onnx_score("alpha")
        self.log(f"PY_SCORE={s:.2f}")
"#;
    let (p_proj, p_dir, ds2) =
        make_proj_and_ds("py_onnx", StrategyLanguage::Python, "main.py", py_code);
    let p_req = BacktestRequest {
        run_id: None,
        project_id: p_proj.id.clone(),
        dataset: "ds".into(),
        parameters: HashMap::new(),
        execution: ExecutionConfig::default(),
        risk: None,
        benchmark_symbol: None,
        auxiliary_datasets: Vec::new(),
    };
    let mut store2 = HashMap::new();
    let p_rec = run_backtest(
        None,
        &p_proj,
        &p_dir,
        &repo_runtime_dir(),
        &ds2,
        &events,
        &p_req,
        &mut store2,
        None,
    )
    .unwrap();
    let p_logs: String = p_rec
        .logs
        .iter()
        .map(|l| l.message.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    // 0.5 * 30.0 + 1.5 = 16.50
    assert!(p_logs.contains("PY_SCORE=16.50"), "logs: {p_logs}");
    let _ = fs::remove_dir_all(&p_dir);
}

#[tokio::test]
async fn v301_paper_session_runs_python_onnx_bind_and_score() {
    use quantlab_engine::ibkr::{ExecutionVenue, IbkrConfig};
    use quantlab_engine::{MarketFeedSource, PaperDeployRequest, PaperEngineManager};

    let py_code = r#"
from quantlab import QCAlgorithm

class LivePyOnnx(QCAlgorithm):
    def initialize(self):
        self.onnx_bind("alpha", "alpha.onnx", ["price", "ofi", "obi"])
        self.logged = False

    def on_tick(self, tick):
        s = self.onnx_score("alpha")
        if s > 10.0 and not self.logged:
            self.logged = True
            self.log(f"LIVE_PY_ONNX_SCORE={s:.2f}")
"#;
    let (mut proj, dir, _) =
        make_proj_and_ds("live_py_onnx", StrategyLanguage::Python, "main.py", py_code);
    proj.manifest.resolution = Resolution::Tick;
    let mgr = PaperEngineManager::new();
    let snap = mgr
        .deploy(
            proj.clone(),
            dir.clone(),
            repo_runtime_dir(),
            PaperDeployRequest {
                project_id: proj.id.clone(),
                symbol: "SPY".into(),
                execution_venue: ExecutionVenue::LocalPaper,
                feed_source: MarketFeedSource::SimulatedTick,
                resolution: Some(Resolution::Tick),
                tick_interval_ms: 15,
                start_price: 100.0,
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

    let mut logs = String::new();
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let cur = mgr.get(&snap.id).unwrap();
        logs = cur
            .logs
            .iter()
            .map(|l| l.message.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        if logs.contains("LIVE_PY_ONNX_SCORE=") {
            break;
        }
    }
    let _ = mgr.stop(&snap.id).await;
    let _ = fs::remove_dir_all(&dir);
    assert!(
        logs.contains("LIVE_PY_ONNX_SCORE="),
        "Expected live paper session Python ONNX score > 10.0 (0.5*100+1.5=51.5), logs: {logs}"
    );
}
