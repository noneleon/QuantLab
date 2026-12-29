use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        DefaultBodyLimit, Multipart, Path as AxumPath, Query, State,
    },
    http::{header, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{delete, get, post, put},
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
use quantlab_core::{
    list_supported_indicators, AssetClass, Bar, BarConsolidator, DataProvenance, MarketEvent,
    Resolution, RiskConfig, StrategyLanguage,
};
use quantlab_data::{
    sanitize_dataset_filename, DataCatalog, SyntheticBarSpec, SyntheticTickSpec, TempFileGuard,
};
use quantlab_engine::{
    adapters::list_available_adapters, analyze_hft_microstructure, check_ibkr_connection,
    combine_backtest_portfolios, fetch_ibkr_historical_bars, render_backtest_html_report,
    run_backtest, run_hft_latency_sweep, run_monte_carlo, run_optimization,
    run_quantbook_research, BacktestRequest, EngineStreamEvent, HftAnalyzeRequest,
    HftLatencySweepRequest, IbkrConfig, IbkrConnectionStatus, IbkrHistoricalRequest,
    ManualOrderRequest, OptimizationRequest, PaperDeployRequest, PaperEngineManager,
    PortfolioCombineRequest, ResearchRequest,
};
use quantlab_runtime::{
    python_runtime::find_python_executable, ProjectManifest, StrategyProjectStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::sync::broadcast;

use crate::db::PlatformDb;
use crate::http_client::{
    http_get_bytes, normalize_stooq_symbol, parse_stooq_csv, percent_encode_component,
    validate_public_symbol,
};

pub struct AppState {
    pub repo_root: PathBuf,
    pub runtime_dir: PathBuf,
    pub projects: StrategyProjectStore,
    pub catalog: DataCatalog,
    pub db: Arc<PlatformDb>,
    pub paper: PaperEngineManager,
    pub stream_tx: broadcast::Sender<EngineStreamEvent>,
}

async fn run_blocking<F, T>(f: F) -> anyhow::Result<T>
where
    F: FnOnce() -> anyhow::Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| anyhow::anyhow!("blocking worker join error: {e}"))?
}

pub struct ApiError(anyhow::Error);

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        Self(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let msg = self.0.to_string();
        let status = if msg.to_lowercase().contains("not found") {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::BAD_REQUEST
        };
        (status, Json(json!({ "error": msg }))).into_response()
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

pub const DEFAULT_MAX_UPLOAD_MB: usize = 256;

pub fn max_upload_bytes() -> usize {
    let mb = std::env::var("QUANTLAB_MAX_UPLOAD_MB")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .map(|n| n.clamp(1, 2048))
        .unwrap_or(DEFAULT_MAX_UPLOAD_MB);
    mb * 1024 * 1024
}

pub fn build_api_router(state: Arc<AppState>) -> Router {
    Router::new()
        // System & Platform
        .route("/api/health", get(health))
        .route("/api/adapters", get(get_adapters))
        .route("/api/indicators", get(get_indicators))
        .route("/api/settings/risk", get(get_risk_defaults).put(put_risk_defaults))
        .route("/api/settings/ibkr", get(get_ibkr_defaults).put(put_ibkr_defaults))
        .route("/api/ibkr/check", post(probe_ibkr_connection))
        // Strategy Projects (Dynamic, Zero Hardcoding)
        .route("/api/templates", get(list_templates))
        .route("/api/projects", get(list_projects).post(create_project))
        .route("/api/projects/{id}", get(get_project).delete(delete_project))
        .route("/api/projects/{id}/clone", post(clone_project))
        .route("/api/projects/{id}/reset", post(reset_project))
        .route("/api/projects/{id}/manifest", put(update_manifest))
        .route("/api/projects/{id}/validate", post(validate_project))
        .route(
            "/api/projects/{id}/files",
            get(read_project_file)
                .put(write_project_file)
                .delete(delete_project_file),
        )
        .route("/api/projects/{id}/files/rename", post(rename_project_file))
        // Datasets (CSV + Parquet + Synthetic + Public Historical Fetcher)
        .route("/api/datasets", get(list_datasets))
        .route(
            "/api/datasets/upload",
            post(upload_dataset).layer(DefaultBodyLimit::max(max_upload_bytes())),
        )
        .route("/api/datasets/fetch", post(fetch_public_dataset))
        .route("/api/datasets/ibkr", post(fetch_ibkr_dataset))
        .route("/api/datasets/synthetic/bars", post(generate_synth_bars))
        .route("/api/datasets/synthetic/ticks", post(generate_synth_ticks))
        .route("/api/datasets/{name}", get(get_dataset_summary).delete(delete_dataset))
        .route("/api/datasets/{name}/export", get(export_dataset_csv))
        .route("/api/datasets/{name}/resample", post(resample_dataset))
        // Backtesting, Monte Carlo & Standalone HTML Tearsheet
        .route("/api/backtests", get(list_backtests).post(execute_backtest))
        .route("/api/backtests/{id}", get(get_backtest).delete(delete_backtest))
        .route("/api/backtests/{id}/montecarlo", post(execute_monte_carlo))
        .route("/api/backtests/{id}/report.html", get(export_backtest_report_html))
        // QuantBook Local Rust Research, HFT Microstructure Lab & Multi-Strategy Portfolio Combiner
        .route("/api/research/analyze", post(execute_research))
        .route("/api/hft/analyze", post(execute_hft_analyze))
        .route("/api/hft/latency-sweep", post(execute_hft_latency_sweep))
        .route("/api/portfolio/combine", post(execute_portfolio_combine))
        // Parameter Optimization (Rayon Parallel + Walk-Forward)
        .route("/api/optimizations", get(list_optimizations).post(execute_optimization))
        // Real-Time Paper Trading Console + Risk Gate + Kill Switch
        .route("/api/paper", get(list_paper_sessions).post(deploy_paper))
        .route("/api/paper/{id}", get(get_paper_session).delete(delete_paper_session))
        .route("/api/paper/{id}/stop", post(stop_paper))
        .route("/api/paper/{id}/order", post(paper_manual_order))
        .route("/api/paper/{id}/cancel/{order_id}", post(paper_cancel_one))
        .route("/api/paper/{id}/cancel-all", post(paper_cancel_all))
        .route("/api/paper/{id}/kill-switch", post(paper_kill_switch))
        .route("/api/paper/{id}/risk", put(paper_update_risk))
        // Object Store (QuantConnect Parity)
        .route("/api/object-store", get(list_object_store).put(put_object_store))
        .route("/api/object-store/{key}", delete(delete_object_store))
        // WebSockets
        .route("/ws/engine", get(ws_engine_stream))
        .route("/ws/paper/{id}", get(ws_paper_stream))
        .with_state(state)
}

async fn health(State(st): State<Arc<AppState>>) -> Json<Value> {
    let st_bg = st.clone();
    let (py, projects_count, datasets_count, backtests_count) = tokio::task::spawn_blocking(move || {
        let py = find_python_executable(Some(&st_bg.repo_root))
            .map(|p| p.to_string_lossy().to_string());
        let projects_count = st_bg.projects.list_projects().map(|v| v.len()).unwrap_or(0);
        let datasets_count = st_bg.catalog.list().map(|v| v.len()).unwrap_or(0);
        let backtests_count = st_bg.db.list_backtests(500).map(|v| v.len()).unwrap_or(0);
        (py, projects_count, datasets_count, backtests_count)
    })
    .await
    .unwrap_or((None, 0, 0, 0));
    let active_paper = st.paper.list().into_iter().filter(|s| s.running).count();

    Json(json!({
        "status": "ok",
        "engine": "QuantLab Rust Sub-Millisecond & HFT Engine v2.5 (QuantConnect Parity + IBKR Live + HFT Lab)",
        "runtimes": {
            "rhai": { "available": true, "latency_class": "microsecond (5-35 us)" },
            "python": { "available": py.is_some(), "executable": py, "latency_class": "sub-millisecond IPC (30-150 us)" },
            "hft_microstructure": { "available": true, "features": ["microprice", "obi_l1_l5", "ofi_zscore", "vpin", "kyle_lambda", "fifo_queue_position", "maker_rebate"] },
            "ibkr_tws_socket": { "available": true, "protocol": "v157..176 native Rust TCP (L1 + TickByTick HFT)" }
        },
        "counts": {
            "projects": projects_count,
            "datasets": datasets_count,
            "backtests": backtests_count,
            "active_paper_sessions": active_paper,
            "indicators": list_supported_indicators().len()
        },
        "cpu_cores": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
    }))
}

async fn get_adapters() -> Json<Value> {
    Json(json!({ "adapters": list_available_adapters() }))
}

async fn get_indicators() -> Json<Value> {
    Json(json!(list_supported_indicators()))
}

async fn get_risk_defaults(State(st): State<Arc<AppState>>) -> Json<RiskConfig> {
    let db = st.db.clone();
    let cfg = tokio::task::spawn_blocking(move || db.get_default_risk())
        .await
        .unwrap_or_default();
    Json(cfg)
}

async fn put_risk_defaults(
    State(st): State<Arc<AppState>>,
    Json(cfg): Json<RiskConfig>,
) -> ApiResult<RiskConfig> {
    let db = st.db.clone();
    let cfg_save = cfg.clone();
    run_blocking(move || db.set_default_risk(&cfg_save)).await?;
    Ok(Json(cfg))
}

async fn get_ibkr_defaults(State(st): State<Arc<AppState>>) -> Json<IbkrConfig> {
    let db = st.db.clone();
    let cfg = tokio::task::spawn_blocking(move || db.get_default_ibkr())
        .await
        .unwrap_or_default();
    Json(cfg)
}

async fn put_ibkr_defaults(
    State(st): State<Arc<AppState>>,
    Json(cfg): Json<IbkrConfig>,
) -> ApiResult<IbkrConfig> {
    let db = st.db.clone();
    let saved = run_blocking(move || db.set_default_ibkr(&cfg)).await?;
    Ok(Json(saved))
}

async fn probe_ibkr_connection(
    State(st): State<Arc<AppState>>,
    body: Option<Json<IbkrConfig>>,
) -> ApiResult<IbkrConnectionStatus> {
    let cfg = match body {
        Some(Json(c)) => c,
        None => {
            let db = st.db.clone();
            tokio::task::spawn_blocking(move || db.get_default_ibkr())
                .await
                .unwrap_or_default()
        }
    };
    let status = check_ibkr_connection(&cfg).await?;
    Ok(Json(status))
}

// --- Strategy Projects ---

async fn list_templates(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.list_templates()?)))
}

async fn list_projects(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.list_projects()?)))
}

#[derive(Deserialize)]
struct CreateProjectReq {
    name: String,
    #[serde(default)]
    description: String,
    language: StrategyLanguage,
    #[serde(default)]
    template_id: Option<String>,
}

async fn create_project(
    State(st): State<Arc<AppState>>,
    Json(req): Json<CreateProjectReq>,
) -> ApiResult<Value> {
    let proj = st.projects.create_project(
        &req.name,
        &req.description,
        req.language,
        req.template_id.as_deref(),
    )?;
    Ok(Json(json!(proj)))
}

async fn get_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.get_project(&id)?)))
}

async fn delete_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.projects.delete_project(&id)?;
    Ok(Json(json!({ "deleted": id })))
}

#[derive(Deserialize)]
struct CloneProjectReq {
    new_name: String,
}

async fn clone_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<CloneProjectReq>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.clone_project(&id, &req.new_name)?)))
}

#[derive(Deserialize, Default)]
struct ResetProjectReq {
    #[serde(default)]
    template_id: Option<String>,
}

async fn reset_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<ResetProjectReq>>,
) -> ApiResult<Value> {
    let tid = body.and_then(|Json(b)| b.template_id);
    Ok(Json(json!(
        st.projects.reset_to_template(&id, tid.as_deref())?
    )))
}

async fn update_manifest(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(manifest): Json<ProjectManifest>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.update_manifest(&id, manifest)?)))
}

async fn validate_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.validate_project(&id)?)))
}

#[derive(Deserialize)]
struct FilePathQuery {
    path: String,
}

async fn read_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<FilePathQuery>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.read_file(&id, &q.path)?)))
}

#[derive(Deserialize)]
struct WriteFileReq {
    path: String,
    content: String,
}

async fn write_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<WriteFileReq>,
) -> ApiResult<Value> {
    Ok(Json(json!(
        st.projects.write_file(&id, &req.path, &req.content)?
    )))
}

async fn delete_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<FilePathQuery>,
) -> ApiResult<Value> {
    st.projects.delete_file(&id, &q.path)?;
    Ok(Json(json!({ "deleted": q.path })))
}

#[derive(Deserialize)]
struct RenameFileReq {
    old_path: String,
    new_path: String,
}

async fn rename_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<RenameFileReq>,
) -> ApiResult<Value> {
    Ok(Json(json!(
        st.projects.rename_file(&id, &req.old_path, &req.new_path)?
    )))
}

// --- Datasets ---

async fn list_datasets(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let list = run_blocking(move || st.catalog.list()).await?;
    Ok(Json(json!(list)))
}

async fn get_dataset_summary(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Value> {
    let summary = run_blocking(move || st.catalog.summary(&name, 300)).await?;
    Ok(Json(json!(summary)))
}

async fn delete_dataset(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Value> {
    let name_del = name.clone();
    run_blocking(move || st.catalog.delete(&name_del)).await?;
    Ok(Json(json!({ "deleted": name })))
}

async fn export_dataset_csv(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Result<impl IntoResponse, ApiError> {
    let safe_name = sanitize_dataset_filename(&name);
    let csv = run_blocking(move || st.catalog.export_csv(&name)).await?;
    let disposition = format!("attachment; filename=\"{safe_name}.csv\"");
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8".to_string()),
            (header::CONTENT_DISPOSITION, disposition),
        ],
        csv,
    ))
}

#[derive(Deserialize)]
struct ResampleDatasetReq {
    pub period_secs: i64,
    #[serde(default)]
    pub new_name: Option<String>,
}

async fn resample_dataset(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<ResampleDatasetReq>,
) -> ApiResult<Value> {
    let secs = req.period_secs;
    if secs < 1 {
        return Err(anyhow::anyhow!("Resample period_secs must be >= 1").into());
    }
    let new_info = run_blocking(move || {
        let (src_info, events) = st.catalog.load_events(&name)?;
        if events.is_empty() {
            anyhow::bail!("Source dataset is empty; cannot resample");
        }

        let mut consolidators: std::collections::BTreeMap<String, BarConsolidator> =
            std::collections::BTreeMap::new();
        let mut out_bars: Vec<Bar> = Vec::new();

        for ev in &events {
            match ev {
                MarketEvent::Bar(b) => {
                    let sym = b.symbol.to_uppercase();
                    let c = consolidators
                        .entry(sym.clone())
                        .or_insert_with(|| BarConsolidator::new(&sym, secs));
                    if let Some(done) = c.update_bar(b) {
                        out_bars.push(done);
                    }
                }
                MarketEvent::Tick(t) => {
                    let sym = t.symbol.to_uppercase();
                    let c = consolidators
                        .entry(sym.clone())
                        .or_insert_with(|| BarConsolidator::new(&sym, secs));
                    if let Some(done) = c.update_tick(t) {
                        out_bars.push(done);
                    }
                }
                MarketEvent::OrderBook(_) => {}
            }
        }
        for (_, mut c) in consolidators {
            if let Some(tail) = c.flush() {
                out_bars.push(tail);
            }
        }
        if out_bars.is_empty() {
            anyhow::bail!("No valid OHLCV bars produced after resampling");
        }

        let (resolution, label) = match secs {
            s if s >= 86_400 => (Resolution::Daily, format!("{}d", s / 86_400)),
            s if s >= 3_600 => (Resolution::Hour, format!("{}h", s / 3_600)),
            s if s >= 60 => (Resolution::Minute, format!("{}m", s / 60)),
            s => (Resolution::Second, format!("{s}s")),
        };
        let target_name = req
            .new_name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("{}-{label}", src_info.name));
        let desc = format!(
            "Resampled from {} into {label} OHLCV bars ({} symbols)",
            src_info.name,
            src_info.symbols.len()
        );

        st.catalog.store_bars(
            &target_name,
            &desc,
            src_info.asset_class,
            resolution,
            src_info.provenance,
            out_bars,
        )
    })
    .await?;
    Ok(Json(json!(new_info)))
}

#[derive(Deserialize)]
struct FetchPublicDatasetReq {
    pub provider: String, // "binance" | "yahoo" | "coinbase" | "stooq"
    pub symbol: String,
    #[serde(default = "default_interval")]
    pub interval: String, // "1m" | "5m" | "15m" | "1h" | "4h" | "1d"
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub dataset_name: Option<String>,
}

fn default_interval() -> String {
    "1h".into()
}
fn default_limit() -> usize {
    1000
}

async fn fetch_public_dataset(
    State(st): State<Arc<AppState>>,
    Json(req): Json<FetchPublicDatasetReq>,
) -> ApiResult<Value> {
    let raw_sym = validate_public_symbol(&req.symbol)?;

    match req.provider.to_ascii_lowercase().as_str() {
        "binance" | "binance_vision" => {
            let mut sym = raw_sym.replace(['-', '/', '_'], "");
            if sym.len() <= 4 && !sym.ends_with("USDT") && !sym.ends_with("BTC") {
                sym.push_str("USDT");
            }
            let limit = req.limit.clamp(50, 1000);
            let interval = match req.interval.as_str() {
                "1m" | "5m" | "15m" | "30m" | "1h" | "4h" | "1d" => req.interval.as_str(),
                _ => "1h",
            };
            let resolution = match interval {
                "1d" => Resolution::Daily,
                "1h" | "4h" => Resolution::Hour,
                _ => Resolution::Minute,
            };
            let sym_enc = percent_encode_component(&sym);
            let url = format!(
                "https://data-api.binance.vision/api/v3/klines?symbol={sym_enc}&interval={interval}&limit={limit}"
            );
            let body = http_get_bytes(&url).await?;
            let val: Value = serde_json::from_slice(&body).map_err(|_| {
                let preview: String = String::from_utf8_lossy(&body).chars().take(160).collect();
                anyhow::anyhow!("Non-JSON response from Binance Vision: {preview}")
            })?;
            if let Some(err_msg) = val.get("msg").and_then(|m| m.as_str()) {
                return Err(anyhow::anyhow!("Binance Vision error ({sym}): {err_msg}").into());
            }
            let rows = val
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Unexpected Binance Vision klines payload"))?;
            let mut bars = Vec::with_capacity(rows.len());
            for row in rows {
                let Some(arr) = row.as_array() else { continue };
                if arr.len() < 6 {
                    continue;
                }
                let ts_ms = arr[0].as_i64().unwrap_or(0);
                let parse_v = |v: &Value| {
                    v.as_str()
                        .and_then(|s| s.parse::<f64>().ok())
                        .or_else(|| v.as_f64())
                        .unwrap_or(0.0)
                };
                bars.push(Bar {
                    symbol: sym.clone(),
                    ts_ns: ts_ms * 1_000_000,
                    open: parse_v(&arr[1]),
                    high: parse_v(&arr[2]),
                    low: parse_v(&arr[3]),
                    close: parse_v(&arr[4]),
                    volume: parse_v(&arr[5]),
                });
            }
            if bars.is_empty() {
                return Err(anyhow::anyhow!("No valid klines returned for {sym}").into());
            }
            let ds_name = req
                .dataset_name
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("binance-{}-{interval}", sym.to_lowercase()));
            let desc = format!("Binance Vision public historical klines ({sym} {interval})");
            let info = run_blocking(move || {
                st.catalog.store_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Crypto,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                )
            })
            .await?;
            Ok(Json(json!(info)))
        }
        "coinbase" => {
            let clean = raw_sym.replace('/', "-");
            let cb_sym = if clean.contains('-') {
                clean
            } else if let Some(base) = clean.strip_suffix("USDT") {
                format!("{base}-USD")
            } else if let Some(base) = clean.strip_suffix("USD") {
                format!("{base}-USD")
            } else {
                format!("{clean}-USD")
            };
            let (gran, resolution, label) = match req.interval.as_str() {
                "1m" => (60, Resolution::Minute, "1m"),
                "5m" => (300, Resolution::Minute, "5m"),
                "15m" => (900, Resolution::Minute, "15m"),
                "1d" => (86400, Resolution::Daily, "1d"),
                _ => (3600, Resolution::Hour, "1h"),
            };
            let cb_enc = percent_encode_component(&cb_sym);
            let url = format!(
                "https://api.exchange.coinbase.com/products/{cb_enc}/candles?granularity={gran}"
            );
            let body = http_get_bytes(&url).await?;
            let val: Value = serde_json::from_slice(&body).map_err(|_| {
                let preview: String = String::from_utf8_lossy(&body).chars().take(160).collect();
                anyhow::anyhow!("Non-JSON response from Coinbase Exchange: {preview}")
            })?;
            if let Some(msg) = val.get("message").and_then(|m| m.as_str()) {
                return Err(anyhow::anyhow!("Coinbase Exchange error ({cb_sym}): {msg}").into());
            }
            let rows = val
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("Unexpected Coinbase Exchange candles payload"))?;
            let bar_sym = cb_sym.replace('-', "");
            let mut bars = Vec::with_capacity(rows.len());
            for row in rows {
                let Some(arr) = row.as_array() else { continue };
                if arr.len() < 6 {
                    continue;
                }
                let ts_sec = arr[0].as_i64().unwrap_or(0);
                let low = arr[1].as_f64().unwrap_or(0.0);
                let high = arr[2].as_f64().unwrap_or(0.0);
                let open = arr[3].as_f64().unwrap_or(0.0);
                let close = arr[4].as_f64().unwrap_or(0.0);
                let volume = arr[5].as_f64().unwrap_or(0.0);
                if ts_sec > 0 && close > 0.0 {
                    bars.push(Bar {
                        symbol: bar_sym.clone(),
                        ts_ns: ts_sec * 1_000_000_000,
                        open,
                        high,
                        low,
                        close,
                        volume,
                    });
                }
            }
            bars.sort_by_key(|b| b.ts_ns);
            let limit = req.limit.clamp(50, 1000);
            if bars.len() > limit {
                bars = bars.split_off(bars.len() - limit);
            }
            if bars.is_empty() {
                return Err(anyhow::anyhow!("Coinbase returned no valid candles for {cb_sym}").into());
            }
            let ds_name = req
                .dataset_name
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("coinbase-{}-{label}", bar_sym.to_lowercase()));
            let desc = format!("Coinbase Exchange spot candles ({cb_sym} {label})");
            let info = run_blocking(move || {
                st.catalog.store_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Crypto,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                )
            })
            .await?;
            Ok(Json(json!(info)))
        }
        "stooq" => {
            let stooq_sym = normalize_stooq_symbol(&raw_sym);
            let display_sym = raw_sym.strip_suffix(".US").unwrap_or(&raw_sym).to_string();
            let (stooq_i, label) = match req.interval.as_str() {
                "1w" | "w" => ("w", "1w"),
                "1mo" | "m" => ("m", "1mo"),
                _ => ("d", "1d"),
            };
            let sym_enc = percent_encode_component(&stooq_sym);
            let url = format!("https://stooq.com/q/d/l/?s={sym_enc}&i={stooq_i}");
            let body = http_get_bytes(&url).await?;
            let mut bars = parse_stooq_csv(&display_sym, &body)?;
            let limit = req.limit.clamp(50, 5000);
            if bars.len() > limit {
                bars = bars.split_off(bars.len() - limit);
            }
            let ds_name = req
                .dataset_name
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("stooq-{}-{label}", display_sym.to_lowercase()));
            let desc = format!("Stooq historical CSV OHLCV bars ({stooq_sym} {label})");
            let info = run_blocking(move || {
                st.catalog.store_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Equity,
                    Resolution::Daily,
                    DataProvenance::RealHistorical,
                    bars,
                )
            })
            .await?;
            Ok(Json(json!(info)))
        }
        "yahoo" => {
            let yh_sym = raw_sym
                .strip_suffix(".US")
                .unwrap_or(&raw_sym)
                .to_string();
            let (yh_interval, yh_range, resolution) = match req.interval.as_str() {
                "1m" => ("1m", "7d", Resolution::Minute),
                "5m" => ("5m", "60d", Resolution::Minute),
                "15m" => ("15m", "60d", Resolution::Minute),
                "1h" => ("1h", "730d", Resolution::Hour),
                _ => ("1d", "5y", Resolution::Daily),
            };
            let yh_enc = percent_encode_component(&yh_sym);
            let url1 = format!(
                "https://query1.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}"
            );
            let body = match http_get_bytes(&url1).await {
                Ok(b) => b,
                Err(_) => {
                    let url2 = format!(
                        "https://query2.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}"
                    );
                    http_get_bytes(&url2).await?
                }
            };
            let val: Value = serde_json::from_slice(&body).map_err(|_| {
                let preview: String = String::from_utf8_lossy(&body).chars().take(160).collect();
                anyhow::anyhow!("Non-JSON response from Yahoo Finance: {preview}")
            })?;
            if let Some(desc) = val
                .pointer("/chart/error/description")
                .and_then(|d| d.as_str())
            {
                return Err(anyhow::anyhow!("Yahoo Finance error ({yh_sym}): {desc}").into());
            }
            let res0 = val
                .pointer("/chart/result/0")
                .ok_or_else(|| anyhow::anyhow!("No chart data found for symbol {yh_sym}"))?;
            let timestamps = res0
                .get("timestamp")
                .and_then(|t| t.as_array())
                .ok_or_else(|| anyhow::anyhow!("Missing timestamp array for {yh_sym}"))?;
            let quote0 = res0
                .pointer("/indicators/quote/0")
                .ok_or_else(|| anyhow::anyhow!("Missing OHLCV quote payload for {yh_sym}"))?;
            let opens = quote0.get("open").and_then(|v| v.as_array());
            let highs = quote0.get("high").and_then(|v| v.as_array());
            let lows = quote0.get("low").and_then(|v| v.as_array());
            let closes = quote0.get("close").and_then(|v| v.as_array());
            let volumes = quote0.get("volume").and_then(|v| v.as_array());

            let mut bars = Vec::with_capacity(timestamps.len());
            for (i, ts_v) in timestamps.iter().enumerate() {
                let Some(ts_sec) = ts_v.as_i64() else { continue };
                let o = opens.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
                let h = highs.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
                let l = lows.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
                let c = closes.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
                let vol = volumes
                    .and_then(|a| a.get(i))
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0);
                if let (Some(open), Some(high), Some(low), Some(close)) = (o, h, l, c) {
                    if close > 0.0 {
                        bars.push(Bar {
                            symbol: yh_sym.clone(),
                            ts_ns: ts_sec * 1_000_000_000,
                            open,
                            high,
                            low,
                            close,
                            volume: vol,
                        });
                    }
                }
            }
            let limit = req.limit.clamp(50, 5000);
            if bars.len() > limit {
                bars = bars.split_off(bars.len() - limit);
            }
            if bars.is_empty() {
                return Err(anyhow::anyhow!("Yahoo Finance returned no valid bars for {yh_sym}").into());
            }
            let ds_name = req
                .dataset_name
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("yahoo-{}-{yh_interval}", yh_sym.to_lowercase()));
            let desc = format!("Yahoo Finance historical OHLCV bars ({yh_sym} {yh_interval})");
            let info = run_blocking(move || {
                st.catalog.store_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Equity,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                )
            })
            .await?;
            Ok(Json(json!(info)))
        }
        other => Err(anyhow::anyhow!("Unsupported public data provider: {other}").into()),
    }
}

#[derive(Deserialize)]
struct FetchIbkrDatasetReq {
    pub symbol: String,
    #[serde(default = "default_ibkr_duration")]
    pub duration_str: String,
    #[serde(default = "default_ibkr_bar_size")]
    pub bar_size: String,
    #[serde(default = "default_ibkr_what")]
    pub what_to_show: String,
    #[serde(default)]
    pub use_rth: bool,
    #[serde(default)]
    pub dataset_name: Option<String>,
    #[serde(default)]
    pub ibkr: Option<IbkrConfig>,
}

fn default_ibkr_duration() -> String {
    "5 D".into()
}
fn default_ibkr_bar_size() -> String {
    "1 hour".into()
}
fn default_ibkr_what() -> String {
    "TRADES".into()
}

async fn fetch_ibkr_dataset(
    State(st): State<Arc<AppState>>,
    Json(req): Json<FetchIbkrDatasetReq>,
) -> ApiResult<Value> {
    let raw_sym = req.symbol.trim().to_uppercase();
    if raw_sym.is_empty() {
        return Err(anyhow::anyhow!("Symbol cannot be empty").into());
    }
    let cfg = match req.ibkr {
        Some(c) => c,
        None => {
            let db = st.db.clone();
            tokio::task::spawn_blocking(move || db.get_default_ibkr())
                .await
                .unwrap_or_default()
        }
    };
    let hist_req = IbkrHistoricalRequest {
        symbol: raw_sym.clone(),
        duration_str: req.duration_str.clone(),
        bar_size: req.bar_size.clone(),
        what_to_show: req.what_to_show.clone(),
        use_rth: req.use_rth,
    };
    let bars = fetch_ibkr_historical_bars(&cfg, &hist_req).await?;

    let bar_lower = req.bar_size.to_ascii_lowercase();
    let resolution = if bar_lower.contains("day") || bar_lower.contains("week") || bar_lower.contains("month") {
        Resolution::Daily
    } else if bar_lower.contains("hour") {
        Resolution::Hour
    } else if bar_lower.contains("sec") {
        Resolution::Second
    } else {
        Resolution::Minute
    };
    let asset_class = match cfg.sec_type.trim().to_uppercase().as_str() {
        "CASH" => AssetClass::Forex,
        "FUT" => AssetClass::Futures,
        "CRYPTO" => AssetClass::Crypto,
        _ => AssetClass::Equity,
    };
    let tag_bar = bar_lower.replace(' ', "");
    let ds_name = req
        .dataset_name
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("ibkr-{}-{tag_bar}", raw_sym.to_lowercase().replace(['/', '_'], "-")));
    let desc = format!(
        "IBKR TWS/Gateway historical OHLCV bars ({} {}, duration={}, what={})",
        raw_sym, req.bar_size, req.duration_str, req.what_to_show
    );

    let info = run_blocking(move || {
        st.catalog.store_bars(
            &ds_name,
            &desc,
            asset_class,
            resolution,
            DataProvenance::RealHistorical,
            bars,
        )
    })
    .await?;
    Ok(Json(json!(info)))
}

async fn upload_dataset(
    State(st): State<Arc<AppState>>,
    mut multipart: Multipart,
) -> ApiResult<Value> {
    let mut name = String::new();
    let mut description = String::new();
    let mut default_symbol = "CUSTOM".to_string();
    let mut asset_class = AssetClass::Equity;
    let mut resolution = Resolution::Minute;
    let mut provenance = DataProvenance::RealHistorical;
    let mut is_tick = false;
    let mut filename = "upload.csv".to_string();
    let max_bytes = max_upload_bytes();
    let tmp_guard = TempFileGuard::new(
        st.catalog
            .root_dir()
            .join(format!("upload_{}.tmp", uuid::Uuid::new_v4())),
    );
    let mut written_bytes: usize = 0;

    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| anyhow::anyhow!("multipart error: {e}"))?
    {
        let field_name = field.name().unwrap_or_default().to_string();
        match field_name.as_str() {
            "name" => name = field.text().await.unwrap_or_default(),
            "description" => description = field.text().await.unwrap_or_default(),
            "symbol" => default_symbol = field.text().await.unwrap_or_else(|_| "CUSTOM".into()),
            "asset_class" => {
                let s = field.text().await.unwrap_or_default();
                asset_class =
                    serde_json::from_str(&format!("\"{s}\"")).unwrap_or(AssetClass::Equity);
            }
            "resolution" => {
                let s = field.text().await.unwrap_or_default();
                resolution =
                    serde_json::from_str(&format!("\"{s}\"")).unwrap_or(Resolution::Minute);
            }
            "provenance" => {
                let s = field.text().await.unwrap_or_default();
                provenance = serde_json::from_str(&format!("\"{s}\""))
                    .unwrap_or(DataProvenance::RealHistorical);
            }
            "is_tick" => {
                let s = field.text().await.unwrap_or_default();
                is_tick = s == "true" || s == "1";
            }
            "file" => {
                if let Some(fname) = field.file_name() {
                    filename = fname.to_string();
                }
                let mut out_file = tokio::fs::File::create(tmp_guard.path())
                    .await
                    .map_err(|e| anyhow::anyhow!("create upload staging file: {e}"))?;
                written_bytes = 0;
                while let Some(chunk) = field
                    .chunk()
                    .await
                    .map_err(|e| anyhow::anyhow!("read upload chunk: {e}"))?
                {
                    written_bytes = written_bytes.saturating_add(chunk.len());
                    if written_bytes > max_bytes {
                        return Err(anyhow::anyhow!(
                            "Uploaded file exceeds maximum allowed size ({} MiB)",
                            max_bytes / (1024 * 1024)
                        )
                        .into());
                    }
                    out_file
                        .write_all(&chunk)
                        .await
                        .map_err(|e| anyhow::anyhow!("write upload chunk: {e}"))?;
                }
                out_file
                    .flush()
                    .await
                    .map_err(|e| anyhow::anyhow!("flush upload staging file: {e}"))?;
                drop(out_file);
            }
            _ => {}
        }
    }

    if written_bytes == 0 {
        return Err(anyhow::anyhow!("Uploaded file is empty").into());
    }
    if name.trim().is_empty() {
        name = filename
            .trim_end_matches(".csv")
            .trim_end_matches(".parquet")
            .trim_end_matches(".pq")
            .to_string();
    }

    let (info, report) = run_blocking(move || {
        let res = st.catalog.import_file(
            &name,
            &description,
            &filename,
            &default_symbol,
            asset_class,
            resolution,
            provenance,
            is_tick,
            tmp_guard.path(),
        );
        drop(tmp_guard);
        res
    })
    .await?;
    Ok(Json(json!({ "dataset": info, "validation": report })))
}

#[derive(Deserialize)]
struct SynthBarsReq {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    asset_class: AssetClass,
    spec: SyntheticBarSpec,
}

async fn generate_synth_bars(
    State(st): State<Arc<AppState>>,
    Json(req): Json<SynthBarsReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog
            .create_synthetic_bars(&req.name, &req.description, req.asset_class, req.spec)
    })
    .await?;
    Ok(Json(json!(info)))
}

#[derive(Deserialize)]
struct SynthTicksReq {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    asset_class: AssetClass,
    spec: SyntheticTickSpec,
}

async fn generate_synth_ticks(
    State(st): State<Arc<AppState>>,
    Json(req): Json<SynthTicksReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog
            .create_synthetic_ticks(&req.name, &req.description, req.asset_class, req.spec)
    })
    .await?;
    Ok(Json(json!(info)))
}

// --- Backtests, Monte Carlo & HTML Report ---

async fn list_backtests(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let list = run_blocking(move || db.list_backtests(100)).await?;
    Ok(Json(json!(list)))
}

async fn get_backtest(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let rec = run_blocking(move || db.get_backtest(&id)).await?;
    Ok(Json(json!(rec)))
}

async fn delete_backtest(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let id_del = id.clone();
    run_blocking(move || db.delete_backtest(&id_del)).await?;
    Ok(Json(json!({ "deleted": id })))
}

async fn execute_backtest(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<BacktestRequest>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let rec = run_blocking(move || {
        if req.risk.is_none() {
            req.risk = Some(st_bg.db.get_default_risk());
        }
        let project = st_bg.projects.get_project(&req.project_id)?;
        let project_dir = st_bg.projects.project_dir(&req.project_id)?;
        let runtime_dir = st_bg.runtime_dir.clone();
        let (dataset_info, events) = st_bg.catalog.load_events(&req.dataset)?;
        let mut object_store = st_bg.db.load_object_store_map()?;
        let tx = st_bg.stream_tx.clone();

        let rec = run_backtest(
            req.run_id.clone(),
            &project,
            &project_dir,
            &runtime_dir,
            &dataset_info,
            &events,
            &req,
            &mut object_store,
            Some(&tx),
        )?;

        // Atomically UPSERT only dirty keys mutated via StoreSet during this run,
        // preventing Lost Updates when multiple backtests or live sessions run concurrently.
        if !rec.dirty_object_store_keys.is_empty() {
            let dirty_entries: Vec<(String, String)> = rec
                .dirty_object_store_keys
                .iter()
                .filter_map(|k| object_store.get(k).map(|v| (k.clone(), v.clone())))
                .collect();
            let _ = st_bg.db.upsert_object_store_keys(&dirty_entries);
        }
        st_bg.db.save_backtest(&rec)?;
        Ok(rec)
    })
    .await?;
    Ok(Json(json!(rec)))
}

#[derive(Deserialize)]
struct MonteCarloReq {
    #[serde(default = "default_mc_iters")]
    iterations: usize,
    #[serde(default = "default_mc_seed")]
    seed: u64,
}
fn default_mc_iters() -> usize {
    1000
}
fn default_mc_seed() -> u64 {
    42
}

async fn execute_monte_carlo(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<MonteCarloReq>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let mc = run_blocking(move || {
        let rec = db.get_backtest(&id)?;
        Ok(run_monte_carlo(
            rec.metrics.initial_cash,
            &rec.equity_curve,
            req.iterations,
            req.seed,
        ))
    })
    .await?;
    Ok(Json(json!(mc)))
}

async fn export_backtest_report_html(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> Result<Html<String>, ApiError> {
    let db = st.db.clone();
    let html = run_blocking(move || {
        let rec = db.get_backtest(&id)?;
        Ok(render_backtest_html_report(&rec))
    })
    .await?;
    Ok(Html(html))
}

// --- QuantBook Local Rust Research & Multi-Strategy Portfolio Combiner ---

async fn execute_research(
    State(st): State<Arc<AppState>>,
    Json(req): Json<ResearchRequest>,
) -> ApiResult<Value> {
    let rep = run_blocking(move || {
        let (info, events) = st.catalog.load_events(&req.dataset)?;
        run_quantbook_research(&info.name, &events, &req)
    })
    .await?;
    Ok(Json(json!(rep)))
}

async fn execute_portfolio_combine(
    State(st): State<Arc<AppState>>,
    Json(req): Json<PortfolioCombineRequest>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let res = run_blocking(move || {
        let mut runs = Vec::with_capacity(req.run_ids.len());
        for id in &req.run_ids {
            runs.push(db.get_backtest(id)?);
        }
        combine_backtest_portfolios(&runs, &req)
    })
    .await?;
    Ok(Json(json!(res)))
}

// --- Optimization ---

async fn list_optimizations(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let list = run_blocking(move || db.list_optimizations()).await?;
    Ok(Json(json!(list)))
}

async fn execute_optimization(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<OptimizationRequest>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let res = run_blocking(move || {
        if req.risk.is_none() {
            req.risk = Some(st_bg.db.get_default_risk());
        }
        let project = st_bg.projects.get_project(&req.project_id)?;
        let project_dir = st_bg.projects.project_dir(&req.project_id)?;
        let runtime_dir = st_bg.runtime_dir.clone();
        let (dataset_info, events) = st_bg.catalog.load_events(&req.dataset)?;

        let res = run_optimization(
            &project,
            &project_dir,
            &runtime_dir,
            &dataset_info,
            &events,
            &req,
        )?;
        st_bg.db.save_optimization(&res)?;
        Ok(res)
    })
    .await?;
    Ok(Json(json!(res)))
}

// --- HFT Microstructure Profiler & Rayon Gateway-Latency Sweep ---

async fn execute_hft_analyze(
    State(st): State<Arc<AppState>>,
    Json(req): Json<HftAnalyzeRequest>,
) -> ApiResult<Value> {
    let rep = run_blocking(move || analyze_hft_microstructure(&req, &st.catalog)).await?;
    Ok(Json(json!(rep)))
}

async fn execute_hft_latency_sweep(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<HftLatencySweepRequest>,
) -> ApiResult<Value> {
    let res = run_blocking(move || {
        if req.risk.is_none() {
            req.risk = Some(st.db.get_default_risk());
        }
        run_hft_latency_sweep(&req, &st.projects, &st.catalog, &st.runtime_dir)
    })
    .await?;
    Ok(Json(json!(res)))
}

// --- Paper Trading ---

async fn list_paper_sessions(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.paper.list()))
}

async fn get_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.paper.get(&id)?)))
}

async fn delete_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.delete_stopped(&id)?;
    Ok(Json(json!({ "deleted": id })))
}

async fn deploy_paper(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<PaperDeployRequest>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let proj_id = req.project_id.clone();
    let (project, project_dir, store_map, default_risk) = run_blocking(move || {
        let project = st_bg.projects.get_project(&proj_id)?;
        let project_dir = st_bg.projects.project_dir(&proj_id)?;
        let store_map = st_bg.db.load_object_store_map()?;
        let default_risk = st_bg.db.get_default_risk();
        Ok((project, project_dir, store_map, default_risk))
    })
    .await?;
    if req.risk.is_none() {
        req.risk = Some(default_risk);
    }
    let snap = st
        .paper
        .deploy(project, project_dir, st.runtime_dir.clone(), req, store_map)
        .await?;
    Ok(Json(json!(snap)))
}

async fn stop_paper(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.stop(&id).await?;
    Ok(Json(json!({ "stopped": id })))
}

async fn paper_manual_order(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<ManualOrderRequest>,
) -> ApiResult<Value> {
    st.paper.submit_manual_order(&id, req).await?;
    Ok(Json(json!({ "submitted": true })))
}

async fn paper_cancel_one(
    State(st): State<Arc<AppState>>,
    AxumPath((id, order_id)): AxumPath<(String, String)>,
) -> ApiResult<Value> {
    st.paper.cancel_order(&id, order_id.clone()).await?;
    Ok(Json(json!({ "cancelled": order_id })))
}

async fn paper_cancel_all(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.cancel_all(&id).await?;
    Ok(Json(json!({ "cancelled": true })))
}

#[derive(Deserialize)]
struct KillSwitchReq {
    active: bool,
}

async fn paper_kill_switch(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<KillSwitchReq>,
) -> ApiResult<Value> {
    st.paper.set_kill_switch(&id, req.active).await?;
    Ok(Json(json!({ "kill_switch_active": req.active })))
}

async fn paper_update_risk(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(cfg): Json<RiskConfig>,
) -> ApiResult<Value> {
    st.paper.update_risk(&id, cfg.clone()).await?;
    Ok(Json(json!(cfg)))
}

// --- Object Store ---

async fn list_object_store(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let items = run_blocking(move || db.list_object_store()).await?;
    Ok(Json(json!(items)))
}

#[derive(Deserialize, Serialize)]
struct PutObjectStoreReq {
    key: String,
    value: String,
}

async fn put_object_store(
    State(st): State<Arc<AppState>>,
    Json(req): Json<PutObjectStoreReq>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let item = run_blocking(move || db.set_object_store(&req.key, &req.value)).await?;
    Ok(Json(json!(item)))
}

async fn delete_object_store(
    State(st): State<Arc<AppState>>,
    AxumPath(key): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let k_del = key.clone();
    run_blocking(move || db.delete_object_store(&k_del)).await?;
    Ok(Json(json!({ "deleted": key })))
}

// --- WebSocket Streams ---

async fn ws_engine_stream(
    ws: WebSocketUpgrade,
    State(st): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_engine_ws(socket, st))
}

async fn handle_engine_ws(socket: WebSocket, st: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = st.stream_tx.subscribe();

    let send_task = tokio::spawn(async move {
        while let Ok(evt) = rx.recv().await {
            if let Ok(txt) = serde_json::to_string(&evt) {
                if sender.send(Message::Text(txt.into())).await.is_err() {
                    break;
                }
            }
        }
    });

    while let Some(Ok(msg)) = receiver.next().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }
    send_task.abort();
}

async fn ws_paper_stream(
    ws: WebSocketUpgrade,
    AxumPath(id): AxumPath<String>,
    State(st): State<Arc<AppState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_paper_ws(socket, id, st))
}

async fn handle_paper_ws(socket: WebSocket, id: String, st: Arc<AppState>) {
    let (mut sender, mut receiver) = socket.split();
    if let Ok(snap) = st.paper.get(&id) {
        if let Ok(txt) = serde_json::to_string(&json!({ "type": "snapshot", "snapshot": snap })) {
            let _ = sender.send(Message::Text(txt.into())).await;
        }
    }
    let Ok(mut rx) = st.paper.subscribe(&id) else {
        return;
    };

    let send_task = tokio::spawn(async move {
        while let Ok(evt) = rx.recv().await {
            if let Ok(txt) = serde_json::to_string(&evt) {
                if sender.send(Message::Text(txt.into())).await.is_err() {
                    break;
                }
            }
        }
    });

    while let Some(Ok(msg)) = receiver.next().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }
    send_task.abort();
}
