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
    list_supported_indicators, parse_timestamp_ns, AssetClass, Bar, BarConsolidator,
    CorporateAction, DataProvenance, DatasetSchemaKind, MarketEvent, Resolution, RiskConfig,
    StrategyLanguage, SymbolProperties, Tick,
};
use quantlab_data::{
    sanitize_dataset_filename, DataCatalog, SyntheticBarSpec, SyntheticTickSpec, TempFileGuard,
};
use quantlab_engine::{
    adapters::list_available_adapters, analyze_hft_microstructure, check_ibkr_connection,
    combine_backtest_portfolios, fetch_ibkr_historical_bars_paginated, render_backtest_html_report,
    run_backtest, run_factor_tearsheet_with_pit, run_hft_latency_sweep, run_monte_carlo,
    run_optimization, run_quantbook_research, BacktestRequest, BacktestStatus, EngineStreamEvent,
    FactorTearsheetRequest, HftAnalyzeRequest, HftLatencySweepRequest, IbkrConfig,
    IbkrConnectionStatus, IbkrHistoricalRequest, LiveFeedRecorderManager, LiveSessionJournal,
    ManualOrderRequest, OptimizationRequest, PaperDeployRequest, PaperEngineManager,
    PortfolioCombineRequest, RecorderStartRequest, ResearchRequest,
};
use quantlab_runtime::{
    python_runtime::find_python_executable, ProjectManifest, StrategyProjectStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::broadcast;

use crate::db::PlatformDb;
use crate::http_client::{
    fetch_perp_funding_history, http_get_public_bytes, normalize_stooq_symbol, parse_stooq_csv,
    parse_yahoo_corporate_actions, percent_encode_component, validate_public_symbol,
};
use crate::optimizer_jobs::OptimizationJobManager;

mod backtests;
mod datasets;
mod datasets_fetch;
mod datasets_institutional;
mod options;
mod paper;
mod research;
mod settings;

use backtests::*;
use datasets::*;
use datasets_fetch::*;
use datasets_institutional::*;
use options::*;
pub(crate) use paper::resume_persisted_session_by_id;
use paper::*;
use research::*;
use settings::*;

pub struct AppState {
    pub repo_root: PathBuf,
    pub runtime_dir: PathBuf,
    pub projects: StrategyProjectStore,
    pub catalog: Arc<DataCatalog>,
    pub db: Arc<PlatformDb>,
    pub paper: PaperEngineManager,
    pub recorder: LiveFeedRecorderManager,
    pub opt_jobs: OptimizationJobManager,
    pub stream_tx: broadcast::Sender<EngineStreamEvent>,
    pub allow_loopback_test_overrides: bool,
    pub vault: Arc<dyn quantlab_engine::brokers::SecretVault>,
    pub alerts: quantlab_engine::alerting::AlertDispatcher,
    pub data_root: PathBuf,
}

pub(super) async fn run_blocking<F, T>(f: F) -> anyhow::Result<T>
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

pub(super) type ApiResult<T> = Result<Json<T>, ApiError>;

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
        .route("/api/metrics", get(prometheus_metrics))
        .route("/api/adapters", get(get_adapters))
        .route("/api/indicators", get(get_indicators))
        .route("/api/symbols/presets", get(get_symbol_presets))
        .route(
            "/api/settings/risk",
            get(get_risk_defaults).put(put_risk_defaults),
        )
        .route(
            "/api/settings/ibkr",
            get(get_ibkr_defaults).put(put_ibkr_defaults),
        )
        .route("/api/ibkr/check", post(probe_ibkr_connection))
        .route("/api/brokers/venues", get(get_broker_venues))
        .route(
            "/api/credentials",
            get(list_credential_profiles).post(upsert_credential_profile),
        )
        .route("/api/credentials/{id}", delete(delete_credential_profile))
        .route(
            "/api/settings/alerts",
            get(get_alert_settings).put(put_alert_settings),
        )
        .route(
            "/api/settings/schedule",
            get(get_schedule_policy).put(put_schedule_policy),
        )
        .route("/api/alerts/test", post(send_test_alert))
        .route("/api/paper/archives", get(list_paper_archives))
        .route("/api/paper/{id}/reconcile", post(reconcile_paper_session))
        .route(
            "/api/paper/{id}/audit-export",
            get(export_paper_audit_chain),
        )
        // Strategy Projects (Dynamic, Zero Hardcoding)
        .route("/api/templates", get(list_templates))
        .route("/api/projects", get(list_projects).post(create_project))
        .route(
            "/api/projects/{id}",
            get(get_project).delete(delete_project),
        )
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
        // Datasets (CSV + Parquet + L2 OrderBook + Synthetic + Paginated Historical Fetcher)
        .route("/api/datasets", get(list_datasets))
        .route(
            "/api/datasets/upload",
            post(upload_dataset).layer(DefaultBodyLimit::max(max_upload_bytes())),
        )
        .route("/api/datasets/fetch", post(fetch_public_dataset))
        .route("/api/datasets/ibkr", post(fetch_ibkr_dataset))
        .route("/api/datasets/synthetic/bars", post(generate_synth_bars))
        .route("/api/datasets/synthetic/ticks", post(generate_synth_ticks))
        .route(
            "/api/datasets/synthetic/options",
            post(generate_synth_options),
        )
        .route(
            "/api/datasets/futures/continuous",
            post(stitch_continuous_futures),
        )
        .route(
            "/api/datasets/{name}",
            get(get_dataset_summary).delete(delete_dataset),
        )
        .route(
            "/api/datasets/{name}/option-chain",
            get(get_dataset_option_chain),
        )
        .route(
            "/api/options/surface-calibrate",
            post(calibrate_options_surface),
        )
        .route("/api/datasets/{name}/metadata", put(put_dataset_metadata))
        .route(
            "/api/datasets/{name}/fundamentals",
            get(get_dataset_fundamentals).post(post_dataset_fundamentals),
        )
        .route(
            "/api/datasets/{name}/fundamentals/sync-edgar",
            post(sync_dataset_edgar),
        )
        .route("/api/datasets/{name}/query", post(query_dataset))
        .route(
            "/api/datasets/import/databento",
            post(import_databento_local),
        )
        .route("/api/datasets/{name}/export", get(export_dataset_csv))
        .route(
            "/api/datasets/{name}/export.jsonl",
            get(export_dataset_jsonl),
        )
        .route("/api/datasets/{name}/resample", post(resample_dataset))
        // Background Live Market Data Recorder (LiveRecorded Snappy Parquet L1/L2)
        .route("/api/recorder", get(list_recorders))
        .route("/api/recorder/start", post(start_recorder))
        .route(
            "/api/recorder/{id}",
            get(get_recorder).delete(delete_recorder),
        )
        .route("/api/recorder/{id}/stop", post(stop_recorder))
        // Backtesting, Monte Carlo & Standalone HTML Tearsheet
        .route("/api/backtests", get(list_backtests).post(execute_backtest))
        .route(
            "/api/backtests/{id}",
            get(get_backtest).delete(delete_backtest),
        )
        .route("/api/backtests/{id}/montecarlo", post(execute_monte_carlo))
        .route(
            "/api/backtests/{id}/capacity-curve",
            post(execute_capacity_curve),
        )
        .route(
            "/api/backtests/{id}/report.html",
            get(export_backtest_report_html),
        )
        // QuantBook Local Rust Research, HFT Microstructure Lab & Multi-Strategy Portfolio Combiner
        .route("/api/research/analyze", post(execute_research))
        .route(
            "/api/research/factor-tearsheet",
            post(execute_factor_tearsheet),
        )
        .route("/api/hft/analyze", post(execute_hft_analyze))
        .route("/api/hft/latency-sweep", post(execute_hft_latency_sweep))
        .route("/api/portfolio/combine", post(execute_portfolio_combine))
        .route(
            "/api/portfolio/equity-optimize",
            post(execute_equity_optimize),
        )
        .route(
            "/api/portfolio/meta",
            get(list_meta_portfolios).post(create_meta_portfolio),
        )
        .route("/api/portfolio/meta/{id}", delete(delete_meta_portfolio))
        .route(
            "/api/portfolio/meta/{id}/deploy",
            post(deploy_meta_portfolio_route),
        )
        // Parameter Optimization (Rayon Parallel + Walk-Forward + Async Cancelable Job Queue)
        .route(
            "/api/optimizations",
            get(list_optimizations).post(execute_optimization),
        )
        .route(
            "/api/optimizations/jobs",
            get(list_optimization_jobs).post(submit_optimization_job),
        )
        .route("/api/optimizations/jobs/{id}", get(get_optimization_job))
        .route(
            "/api/optimizations/jobs/{id}/cancel",
            post(cancel_optimization_job),
        )
        // Real-Time Paper Trading Console + Risk Gate + Kill Switch
        .route("/api/paper", get(list_paper_sessions).post(deploy_paper))
        .route("/api/paper/persisted", get(list_persisted_paper_sessions))
        .route(
            "/api/paper/{id}",
            get(get_paper_session).delete(delete_paper_session),
        )
        .route("/api/paper/{id}/resume", post(resume_paper_session))
        .route(
            "/api/paper/{id}/flatten-orphans",
            post(flatten_orphan_paper_session),
        )
        .route("/api/paper/{id}/stop", post(stop_paper))
        .route("/api/paper/{id}/order", post(paper_manual_order))
        .route("/api/paper/{id}/algos", post(paper_submit_algo))
        .route("/api/paper/{id}/cancel/{order_id}", post(paper_cancel_one))
        .route(
            "/api/paper/{id}/algos/{parent_id}/cancel",
            post(paper_cancel_algo),
        )
        .route("/api/paper/{id}/cancel-all", post(paper_cancel_all))
        .route("/api/paper/{id}/kill-switch", post(paper_kill_switch))
        .route("/api/paper/{id}/risk", put(paper_update_risk))
        // Object Store (QuantConnect Parity)
        .route(
            "/api/object-store",
            get(list_object_store).put(put_object_store),
        )
        .route("/api/object-store/{key}", delete(delete_object_store))
        // WebSockets
        .route("/ws/engine", get(ws_engine_stream))
        .route("/ws/paper/{id}", get(ws_paper_stream))
        .with_state(state)
}

async fn health(State(st): State<Arc<AppState>>) -> Json<Value> {
    let st_bg = st.clone();
    let (py, projects_count, datasets_count, backtests_count) =
        tokio::task::spawn_blocking(move || {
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
    let active_recorders = st.recorder.list().into_iter().filter(|r| r.running).count();

    Json(json!({
        "status": "ok",
        "engine": "QuantLab Rust Sub-Millisecond & HFT Engine v3.6.0 (WS OMS & DMS + eSSVI/SABR & Unified Cross-Margin + Dynamic Sleeve Allocator + NSGA-II/Capacity + Binary MsgPack/mmap IPC + [1,T,F] ONNX + Hive Parquet Lake)",
        "runtimes": {
            "rhai": { "available": true, "latency_class": "microsecond (5-35 us)" },
            "python": { "available": py.is_some(), "executable": py, "latency_class": "sub-millisecond IPC (30-150 us)" },
            "hft_microstructure": { "available": true, "features": ["microprice", "obi_l1_l5", "ofi_zscore", "vpin", "kyle_lambda", "l2_walk_the_book_vwap", "fifo_queue_position", "maker_rebate"] },
            "ibkr_tws_socket": { "available": true, "protocol": "v157..176 native Rust TCP (L1 + TickByTick HFT)" }
        },
        "counts": {
            "projects": projects_count,
            "datasets": datasets_count,
            "backtests": backtests_count,
            "active_paper_sessions": active_paper,
            "active_recorders": active_recorders,
            "indicators": list_supported_indicators().len()
        },
        "cpu_cores": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
    }))
}

async fn get_adapters() -> Json<Value> {
    Json(json!({ "adapters": list_available_adapters() }))
}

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
