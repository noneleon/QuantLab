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
        .route("/api/alerts/test", post(send_test_alert))
        .route("/api/paper/archives", get(list_paper_archives))
        .route("/api/paper/{id}/reconcile", post(reconcile_paper_session))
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
        .route("/api/datasets/{name}/metadata", put(put_dataset_metadata))
        .route(
            "/api/datasets/{name}/fundamentals",
            get(get_dataset_fundamentals).post(post_dataset_fundamentals),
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
        "engine": "QuantLab Rust Sub-Millisecond & HFT Engine v3.4.0 (WAL Recovery + Multi-Venue Router + Global Calendars/Tax-Lots/DRIP + Out-of-Core Parquet Streaming + PythonWorkerPool)",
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

async fn get_broker_venues() -> Json<Value> {
    Json(json!({ "venues": quantlab_engine::brokers::list_broker_venues() }))
}

#[derive(Debug, Deserialize)]
struct UpsertCredentialProfileReq {
    pub id: String,
    pub label: String,
    pub provider: String,
    #[serde(default = "default_true_bool")]
    pub is_testnet: bool,
    #[serde(default)]
    pub account_hint: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub api_secret: String,
    #[serde(default)]
    pub passphrase: Option<String>,
    #[serde(default)]
    pub webhook_url: Option<String>,
    #[serde(default)]
    pub bot_token: Option<String>,
}

fn default_true_bool() -> bool {
    true
}

async fn list_credential_profiles(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let profiles = run_blocking(move || st.db.list_credential_profiles()).await?;
    Ok(Json(json!({ "profiles": profiles })))
}

async fn upsert_credential_profile(
    State(st): State<Arc<AppState>>,
    Json(req): Json<UpsertCredentialProfileReq>,
) -> ApiResult<Value> {
    let id = quantlab_engine::brokers::validate_profile_id(&req.id)?;
    let label = req.label.trim().to_string();
    if label.is_empty() {
        return Err(anyhow::anyhow!("Credential profile label cannot be empty").into());
    }
    let provider = req.provider.trim().to_ascii_lowercase();
    if !matches!(
        provider.as_str(),
        "binance_spot" | "binance_futures" | "bybit" | "okx" | "alpaca" | "alerting"
    ) {
        return Err(anyhow::anyhow!("Unsupported credential provider '{provider}'").into());
    }

    let creds = quantlab_engine::brokers::BrokerCredentials {
        api_key: req.api_key.trim().to_string(),
        api_secret: req.api_secret.trim().to_string(),
        passphrase: req
            .passphrase
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty()),
    };
    if let Some(wh) = req
        .webhook_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        st.vault.set_secret(&id, "webhook_url", wh)?;
    }
    if let Some(bt) = req
        .bot_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        st.vault.set_secret(&id, "bot_token", bt)?;
    }

    let has_api_key = !creds.api_key.is_empty()
        || st.vault.get_secret(&id, "api_key")?.is_some()
        || st.vault.get_secret(&id, "webhook_url")?.is_some();
    let has_api_secret = !creds.api_secret.is_empty()
        || st.vault.get_secret(&id, "api_secret")?.is_some()
        || st.vault.get_secret(&id, "bot_token")?.is_some();
    let has_passphrase =
        creds.passphrase.is_some() || st.vault.get_secret(&id, "passphrase")?.is_some();

    st.vault.store_broker_credentials(&id, &creds)?;

    let meta = quantlab_engine::brokers::CredentialProfileMeta {
        id,
        label,
        provider,
        is_testnet: req.is_testnet,
        account_hint: req.account_hint.trim().chars().take(32).collect(),
        has_api_key,
        has_api_secret,
        has_passphrase,
        updated_at: chrono::Utc::now().to_rfc3339(),
    };
    let meta_save = meta.clone();
    run_blocking(move || st.db.upsert_credential_profile(&meta_save)).await?;
    Ok(Json(json!(meta)))
}

async fn delete_credential_profile(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let clean_id = quantlab_engine::brokers::validate_profile_id(&id)?;
    st.vault.delete_profile_secrets(&clean_id)?;
    let id_db = clean_id.clone();
    run_blocking(move || st.db.delete_credential_profile(&id_db)).await?;
    Ok(Json(json!({ "deleted": clean_id })))
}

async fn get_alert_settings(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.alerts.get_config()))
}

async fn put_alert_settings(
    State(st): State<Arc<AppState>>,
    Json(cfg): Json<quantlab_engine::alerting::AlertConfig>,
) -> ApiResult<Value> {
    let save_cfg = cfg.clone();
    let st_bg = st.clone();
    run_blocking(move || st_bg.db.set_alert_config(&save_cfg)).await?;
    st.alerts.update_config(cfg.clone());
    Ok(Json(json!(cfg)))
}

async fn send_test_alert(State(st): State<Arc<AppState>>) -> Json<Value> {
    let ev = quantlab_engine::alerting::AlertEvent::new(
        format!("test:{}", uuid::Uuid::new_v4()),
        "test",
        quantlab_engine::alerting::AlertSeverity::Info,
        "QuantLab Test Alert",
        "Multi-channel ops alerting connectivity verified.",
        None,
    );
    let results = st.alerts.send_now(&ev).await;
    Json(json!({ "results": results }))
}

async fn list_paper_archives(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let root = st.data_root.clone();
    let archives =
        run_blocking(move || quantlab_engine::reconcile::list_session_archives(&root)).await?;
    let summaries: Vec<Value> = archives
        .into_iter()
        .map(|a| {
            json!({
                "session_id": a.session_id,
                "project_id": a.project_id,
                "project_name": a.project_name,
                "symbol": a.symbol,
                "venue": a.venue,
                "ticks": a.ticks.len(),
                "orders": a.orders.len(),
                "fills": a.fills.len(),
                "live_pnl": a.live_pnl,
                "created_at": a.created_at
            })
        })
        .collect();
    Ok(Json(json!({ "archives": summaries })))
}

async fn reconcile_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let archive = match st.paper.build_session_archive(&id) {
        Ok(arch) => arch,
        Err(_) => {
            let root = st.data_root.clone();
            let sid = id.clone();
            run_blocking(move || quantlab_engine::reconcile::load_session_archive(&root, &sid))
                .await?
        }
    };
    let st_bg = st.clone();
    let pid = archive.project_id.clone();
    let (project, project_dir) = run_blocking(move || {
        let project = st_bg.projects.get_project(&pid)?;
        let project_dir = st_bg.projects.project_dir(&pid)?;
        Ok((project, project_dir))
    })
    .await?;
    let rt_dir = st.runtime_dir.clone();
    let report = run_blocking(move || {
        quantlab_engine::reconcile::reconcile_live_session_against_backtest(
            &archive,
            &project,
            &project_dir,
            &rt_dir,
        )
    })
    .await?;
    Ok(Json(json!(report)))
}

async fn get_indicators() -> Json<Value> {
    Json(json!(list_supported_indicators()))
}

async fn get_symbol_presets() -> Json<Value> {
    Json(json!(SymbolProperties::list_builtin_presets()))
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
    Ok(Json(json!(st
        .projects
        .clone_project(&id, &req.new_name)?)))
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
    Ok(Json(json!(st
        .projects
        .reset_to_template(&id, tid.as_deref())?)))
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
    Ok(Json(json!(st.projects.write_file(
        &id,
        &req.path,
        &req.content
    )?)))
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
    Ok(Json(json!(st.projects.rename_file(
        &id,
        &req.old_path,
        &req.new_path
    )?)))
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

async fn export_dataset_jsonl(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Result<impl IntoResponse, ApiError> {
    let safe_name = sanitize_dataset_filename(&name);
    let jsonl = run_blocking(move || st.catalog.export_jsonl(&name)).await?;
    let disposition = format!("attachment; filename=\"{safe_name}.jsonl\"");
    Ok((
        [
            (
                header::CONTENT_TYPE,
                "application/x-ndjson; charset=utf-8".to_string(),
            ),
            (header::CONTENT_DISPOSITION, disposition),
        ],
        jsonl,
    ))
}

#[derive(Deserialize)]
struct PutDatasetMetadataReq {
    #[serde(default)]
    pub symbol_properties: BTreeMap<String, SymbolProperties>,
    #[serde(default)]
    pub corporate_actions: Vec<CorporateAction>,
}

async fn put_dataset_metadata(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<PutDatasetMetadataReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog
            .update_contract_metadata(&name, req.symbol_properties, req.corporate_actions)
    })
    .await?;
    Ok(Json(json!(info)))
}

#[derive(Deserialize)]
struct PostDatasetFundamentalsReq {
    #[serde(default)]
    pub fundamentals: Vec<quantlab_core::EquityFundamentalRecord>,
    #[serde(default)]
    pub earnings_events: Vec<quantlab_core::EarningsEvent>,
    #[serde(default)]
    pub constituent_windows: BTreeMap<String, quantlab_core::ConstituentWindow>,
}

async fn get_dataset_fundamentals(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Value> {
    let info = run_blocking(move || st.catalog.get(&name)).await?;
    Ok(Json(json!({
        "dataset": info.name,
        "fundamentals": info.fundamentals,
        "earnings_events": info.earnings_events,
        "constituent_windows": info.constituent_windows,
    })))
}

async fn post_dataset_fundamentals(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<PostDatasetFundamentalsReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog.update_equity_metadata(
            &name,
            req.fundamentals,
            req.earnings_events,
            req.constituent_windows,
        )
    })
    .await?;
    Ok(Json(json!(info)))
}

// --- Background Live Market Data Recorder (`LiveRecorded` L1 / L2 Snappy Parquet) ---

async fn list_recorders(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.recorder.list()))
}

async fn get_recorder(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.recorder.get(&id)?)))
}

async fn start_recorder(
    State(st): State<Arc<AppState>>,
    Json(req): Json<RecorderStartRequest>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let default_ibkr = tokio::task::spawn_blocking(move || db.get_default_ibkr())
        .await
        .unwrap_or_default();
    let snap = st
        .recorder
        .start(req, st.catalog.clone(), default_ibkr)
        .await?;
    Ok(Json(json!(snap)))
}

async fn stop_recorder(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.recorder.stop(&id).await?;
    Ok(Json(json!(snap)))
}

async fn delete_recorder(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.recorder.delete_stopped(&id)?;
    Ok(Json(json!({ "deleted": id })))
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
                MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => continue,
                MarketEvent::OrderBook(ob) => {
                    if let (Some(b0), Some(a0)) = (ob.bids.first(), ob.asks.first()) {
                        let mid = (b0.price + a0.price) * 0.5;
                        if mid > 0.0 {
                            let sym = ob.symbol.to_uppercase();
                            let synth_tick = Tick {
                                symbol: sym.clone(),
                                ts_ns: ob.ts_ns,
                                price: mid,
                                size: 0.0,
                                bid: b0.price,
                                ask: a0.price,
                                bid_size: b0.size,
                                ask_size: a0.size,
                            };
                            let c = consolidators
                                .entry(sym.clone())
                                .or_insert_with(|| BarConsolidator::new(&sym, secs));
                            if let Some(done) = c.update_tick(&synth_tick) {
                                out_bars.push(done);
                            }
                        }
                    }
                }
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

        let mut info = st.catalog.store_bars(
            &target_name,
            &desc,
            src_info.asset_class,
            resolution,
            src_info.provenance,
            out_bars,
        )?;
        if !src_info.symbol_properties.is_empty() || !src_info.corporate_actions.is_empty() {
            info = st.catalog.update_contract_metadata(
                &info.name,
                src_info.symbol_properties,
                src_info.corporate_actions,
            )?;
        }
        Ok(info)
    })
    .await?;
    Ok(Json(json!(new_info)))
}

#[derive(Deserialize)]
struct FetchPublicDatasetReq {
    pub provider: String, // "binance" | "yahoo" | "coinbase" | "stooq"
    pub symbol: String,
    #[serde(default = "default_interval")]
    pub interval: String, // "1m" | "5m" | "15m" | "30m" | "1h" | "4h" | "1d"
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub dataset_name: Option<String>,
    #[serde(default)]
    pub start_ts: Option<String>,
    #[serde(default)]
    pub end_ts: Option<String>,
    #[serde(default)]
    pub append_to_existing: bool,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub max_pages: Option<usize>,
    #[serde(default)]
    pub pacing_ms: Option<u64>,
    /// Automatically ingest splits, dividends, or perpetual 8h funding-rate schedules.
    #[serde(default = "default_true_flag")]
    pub include_actions: bool,
    /// Optional OS Keyring credential profile ID for authenticated providers (e.g. `alpaca_options`).
    #[serde(default)]
    pub credential_profile: Option<String>,
    /// Optional loopback-only (`http://127.0.0.1:<port>`) base URL override for deterministic local/CI pagination tests.
    #[serde(default)]
    pub loopback_base_url: Option<String>,
}

fn default_true_flag() -> bool {
    true
}
fn default_interval() -> String {
    "1h".into()
}
fn default_limit() -> usize {
    1000
}

fn validate_loopback_http_override(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        anyhow::bail!("loopback_base_url must not contain whitespace or control characters");
    }
    let uri: axum::http::Uri = trimmed
        .parse()
        .map_err(|_| anyhow::anyhow!("Invalid URI syntax in loopback_base_url"))?;
    if uri.scheme_str() != Some("http") {
        anyhow::bail!("loopback_base_url must use http:// scheme");
    }
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow::anyhow!("loopback_base_url must include explicit host and port"))?;
    if authority.as_str().contains('@') {
        anyhow::bail!("loopback_base_url must not contain userinfo credentials");
    }
    let host = uri.host().unwrap_or("");
    if !matches!(host, "127.0.0.1" | "localhost") {
        anyhow::bail!("loopback_base_url host must strictly be 127.0.0.1 or localhost");
    }
    let port = uri
        .port_u16()
        .ok_or_else(|| anyhow::anyhow!("loopback_base_url must include an explicit port"))?;
    if port == 0 {
        anyhow::bail!("Invalid port 0 in loopback_base_url");
    }
    if authority.as_str() != format!("{host}:{port}") {
        anyhow::bail!("loopback_base_url authority must strictly match http://{host}:{port}");
    }
    if !uri.path().is_empty() && uri.path() != "/" || uri.query().is_some() {
        anyhow::bail!("loopback_base_url must not include a path or query string");
    }
    Ok(format!("http://{host}:{port}"))
}

fn parse_backfill_bound_ns(raw: &str, inclusive_day_end: bool) -> anyhow::Result<i64> {
    let trimmed = raw.trim();
    let ts_ns = parse_timestamp_ns(trimmed)
        .ok_or_else(|| anyhow::anyhow!("Invalid timestamp or date '{trimmed}'"))?;
    // When an operator enters a calendar date `YYYY-MM-DD` as `end_ts`, include the full UTC day
    if inclusive_day_end && trimmed.len() == 10 && trimmed.chars().nth(4) == Some('-') {
        Ok(ts_ns.saturating_add(86_399_999_999_999))
    } else {
        Ok(ts_ns)
    }
}

fn parse_optional_bounds_ns(
    start_ts: Option<&str>,
    end_ts: Option<&str>,
) -> anyhow::Result<(Option<i64>, Option<i64>)> {
    let s = match start_ts.map(str::trim).filter(|v| !v.is_empty()) {
        Some(raw) => Some(parse_backfill_bound_ns(raw, false)?),
        None => None,
    };
    let e = match end_ts.map(str::trim).filter(|v| !v.is_empty()) {
        Some(raw) => Some(parse_backfill_bound_ns(raw, true)?),
        None => None,
    };
    if let (Some(sv), Some(ev)) = (s, e) {
        if sv > ev {
            anyhow::bail!("Backfill start_ts cannot be after end_ts");
        }
    }
    Ok((s, e))
}

fn parse_binance_kline_rows(sym: &str, body: &[u8]) -> anyhow::Result<Vec<Bar>> {
    let val: Value = serde_json::from_slice(body).map_err(|_| {
        let preview: String = String::from_utf8_lossy(body).chars().take(160).collect();
        anyhow::anyhow!("Non-JSON response from Binance Vision: {preview}")
    })?;
    if let Some(err_msg) = val.get("msg").and_then(|m| m.as_str()) {
        anyhow::bail!("Binance Vision error ({sym}): {err_msg}");
    }
    let rows = val
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Unexpected Binance Vision klines payload"))?;
    let mut bars = Vec::with_capacity(rows.len());
    let parse_v = |v: &Value| {
        v.as_str()
            .and_then(|s| s.parse::<f64>().ok())
            .or_else(|| v.as_f64())
            .unwrap_or(0.0)
    };
    for row in rows {
        let Some(arr) = row.as_array() else { continue };
        if arr.len() < 6 {
            continue;
        }
        let ts_ms = arr[0].as_i64().unwrap_or(0);
        bars.push(Bar {
            symbol: sym.to_string(),
            ts_ns: ts_ms * 1_000_000,
            open: parse_v(&arr[1]),
            high: parse_v(&arr[2]),
            low: parse_v(&arr[3]),
            close: parse_v(&arr[4]),
            volume: parse_v(&arr[5]),
        });
    }
    Ok(bars)
}

fn parse_yahoo_chart_bars(yh_sym: &str, body: &[u8]) -> anyhow::Result<Vec<Bar>> {
    let val: Value = serde_json::from_slice(body).map_err(|_| {
        let preview: String = String::from_utf8_lossy(body).chars().take(160).collect();
        anyhow::anyhow!("Non-JSON response from Yahoo Finance: {preview}")
    })?;
    if let Some(desc) = val
        .pointer("/chart/error/description")
        .and_then(|d| d.as_str())
    {
        anyhow::bail!("Yahoo Finance error ({yh_sym}): {desc}");
    }
    let res0 = val
        .pointer("/chart/result/0")
        .ok_or_else(|| anyhow::anyhow!("No chart data found for symbol {yh_sym}"))?;
    let Some(timestamps) = res0.get("timestamp").and_then(|t| t.as_array()) else {
        return Ok(Vec::new());
    };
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
        let Some(ts_sec) = ts_v.as_i64() else {
            continue;
        };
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
                    symbol: yh_sym.to_string(),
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
    Ok(bars)
}

async fn resolve_incremental_resume_start(
    catalog: Arc<DataCatalog>,
    ds_name: &str,
    append_to_existing: bool,
    explicit_start: Option<i64>,
) -> Option<i64> {
    if explicit_start.is_some() || !append_to_existing {
        return explicit_start;
    }
    let name_lookup = ds_name.to_string();
    tokio::task::spawn_blocking(move || {
        catalog
            .get(&name_lookup)
            .ok()
            .and_then(|d| d.end_ts_ns)
            .filter(|ts| *ts > 0)
    })
    .await
    .ok()
    .flatten()
}

async fn fetch_public_dataset(
    State(st): State<Arc<AppState>>,
    Json(req): Json<FetchPublicDatasetReq>,
) -> ApiResult<Value> {
    let raw_sym = validate_public_symbol(&req.symbol)?;
    let (mut start_ns, end_ns) =
        parse_optional_bounds_ns(req.start_ts.as_deref(), req.end_ts.as_deref())?;
    let loopback_base = match req.loopback_base_url.as_deref() {
        Some(raw) if !raw.trim().is_empty() => {
            if !st.allow_loopback_test_overrides {
                return Err(anyhow::anyhow!(
                    "loopback_base_url overrides are disabled unless QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1"
                )
                .into());
            }
            Some(validate_loopback_http_override(raw)?)
        }
        _ => None,
    };
    let allow_loopback = loopback_base.is_some();
    let include_actions = req.include_actions;
    let progress_run_id = req
        .run_id
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("backfill-{}", uuid::Uuid::new_v4()));
    let append_to_existing = req.append_to_existing;

    match req.provider.to_ascii_lowercase().as_str() {
        prov @ ("bybit_options" | "okx_options" | "deribit_options" | "alpaca_options") => {
            let alpaca_creds: Option<(String, String)> = if prov == "alpaca_options" {
                if let Some(pid) = req
                    .credential_profile
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let c = st.vault.load_broker_credentials(pid)?;
                    Some((c.api_key, c.api_secret))
                } else {
                    let k = std::env::var("APCA_API_KEY_ID").unwrap_or_default();
                    let s = std::env::var("APCA_API_SECRET_KEY").unwrap_or_default();
                    if !k.is_empty() && !s.is_empty() {
                        Some((k, s))
                    } else {
                        None
                    }
                }
            } else {
                None
            };
            let creds_ref = alpaca_creds.as_ref().map(|(k, s)| (k.as_str(), s.as_str()));
            let snapshot = crate::http_client::fetch_option_chain_snapshot(
                prov,
                &raw_sym,
                creds_ref,
                loopback_base.as_deref(),
            )
            .await?;
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| {
                    format!(
                        "{}-{}-options",
                        prov.trim_end_matches("_options"),
                        raw_sym.to_lowercase().replace(['/', '-'], "_")
                    )
                });
            let cat = st.catalog.clone();
            let desc = format!(
                "Real option chain snapshot fetched from {prov} for {} ({} contracts)",
                snapshot.underlying,
                snapshot.contracts.len()
            );
            let mut chains = vec![snapshot];
            if append_to_existing {
                let ds_lookup = ds_name.clone();
                if let Ok(existing) = tokio::task::spawn_blocking({
                    let c = cat.clone();
                    move || c.get(&ds_lookup)
                })
                .await
                .unwrap_or_else(|e| Err(anyhow::anyhow!("{e}")))
                {
                    if let Ok(mut prev) = quantlab_data::io::read_option_chains_parquet(
                        std::path::Path::new(&existing.file_path),
                    ) {
                        prev.extend(chains);
                        chains = prev;
                    }
                }
            }
            let info = tokio::task::spawn_blocking(move || {
                cat.save_option_chains_dataset(
                    &ds_name,
                    &desc,
                    quantlab_core::DataProvenance::RealHistorical,
                    chains,
                )
            })
            .await
            .map_err(|e| anyhow::anyhow!("option chain save failed: {e}"))??;
            Ok(Json(serde_json::json!({ "dataset": info })))
        }
        "binance" | "binance_vision" | "binance_futures" => {
            let is_futures = req.provider.eq_ignore_ascii_case("binance_futures");
            let mut sym = raw_sym.replace(['-', '/', '_'], "");
            if sym.len() <= 4 && !sym.ends_with("USDT") && !sym.ends_with("BTC") {
                sym.push_str("USDT");
            }
            let (interval, resolution, interval_ms) = match req.interval.as_str() {
                "1m" => ("1m", Resolution::Minute, 60_000_i64),
                "5m" => ("5m", Resolution::Minute, 300_000_i64),
                "15m" => ("15m", Resolution::Minute, 900_000_i64),
                "30m" => ("30m", Resolution::Minute, 1_800_000_i64),
                "4h" => ("4h", Resolution::Hour, 14_400_000_i64),
                "1d" => ("1d", Resolution::Daily, 86_400_000_i64),
                _ => ("1h", Resolution::Hour, 3_600_000_i64),
            };
            let ds_prefix = if is_futures {
                "binance-perp"
            } else {
                "binance"
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("{ds_prefix}-{}-{interval}", sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let base_url = loopback_base.clone().unwrap_or_else(|| {
                if is_futures {
                    "https://fapi.binance.com".to_string()
                } else {
                    "https://data-api.binance.vision".to_string()
                }
            });
            let kline_path = if is_futures {
                "/fapi/v1/klines"
            } else {
                "/api/v3/klines"
            };
            let sym_enc = percent_encode_component(&sym);
            let paginated = start_ns.is_some() || end_ns.is_some();

            let bars = if !paginated {
                let limit = req.limit.clamp(50, 1000);
                let url = format!(
                    "{base_url}{kline_path}?symbol={sym_enc}&interval={interval}&limit={limit}"
                );
                let body = http_get_public_bytes(&url, allow_loopback).await?;
                let fetched = parse_binance_kline_rows(&sym, &body)?;
                let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                    run_id: progress_run_id.clone(),
                    processed: fetched.len(),
                    total: fetched.len().max(1),
                    pct: 100.0,
                    p99_us: 0.0,
                    equity: 1.0,
                });
                fetched
            } else {
                let page_limit = req.limit.clamp(1, 1000);
                let max_pages = req.max_pages.unwrap_or(60).clamp(1, 500);
                let pacing = Duration::from_millis(req.pacing_ms.unwrap_or(120).min(5_000));
                let end_ms = (end_ns.unwrap_or_else(quantlab_core::now_ns) / 1_000_000).max(0);
                let mut cursor_start_ms = start_ns
                    .map(|ns| (ns / 1_000_000).max(0))
                    .unwrap_or_else(|| (end_ms - (page_limit as i64) * interval_ms * 3).max(0));
                if cursor_start_ms > end_ms {
                    return Err(anyhow::anyhow!("Backfill start_ts is after end_ts").into());
                }
                let est_total = (((end_ms - cursor_start_ms) / interval_ms) as usize + 1).max(1);
                let mut acc: Vec<Bar> = Vec::new();

                for page_idx in 0..max_pages {
                    if cursor_start_ms > end_ms {
                        break;
                    }
                    if page_idx > 0 && !pacing.is_zero() {
                        tokio::time::sleep(pacing).await;
                    }
                    let url = format!(
                        "{base_url}{kline_path}?symbol={sym_enc}&interval={interval}&startTime={cursor_start_ms}&endTime={end_ms}&limit={page_limit}"
                    );
                    let body = http_get_public_bytes(&url, allow_loopback).await?;
                    let mut page_bars = parse_binance_kline_rows(&sym, &body)?;
                    page_bars.retain(|b| (b.ts_ns / 1_000_000) <= end_ms);
                    if page_bars.is_empty() {
                        break;
                    }
                    let raw_count = page_bars.len();
                    let last_ms = page_bars
                        .last()
                        .map(|b| b.ts_ns / 1_000_000)
                        .unwrap_or(end_ms);
                    acc.extend(page_bars);

                    let pct = ((acc.len() as f64 / est_total as f64) * 100.0).clamp(1.0, 99.0);
                    let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                        run_id: progress_run_id.clone(),
                        processed: acc.len(),
                        total: est_total.max(acc.len()),
                        pct,
                        p99_us: 0.0,
                        equity: (page_idx + 1) as f64,
                    });

                    let next_ms = last_ms.saturating_add(interval_ms);
                    if next_ms <= cursor_start_ms || next_ms > end_ms || raw_count < page_limit {
                        break;
                    }
                    cursor_start_ms = next_ms;
                }
                acc
            };

            if bars.is_empty() {
                return Err(anyhow::anyhow!("No valid klines returned for {sym}").into());
            }
            let min_bar_ms = bars.first().map(|b| b.ts_ns / 1_000_000);
            let max_bar_ms = bars.last().map(|b| b.ts_ns / 1_000_000);
            let desc = if is_futures {
                format!("Binance USD-M perpetual historical klines ({sym} {interval})")
            } else {
                format!("Binance Vision public historical klines ({sym} {interval})")
            };
            let asset_class = if is_futures {
                AssetClass::Futures
            } else {
                AssetClass::Crypto
            };
            let stream_tx = st.stream_tx.clone();
            let ds_name_for_ca = ds_name.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    asset_class,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions && (is_futures || sym.ends_with("USDT") || sym.ends_with("USDC")) {
                let fund_res = fetch_perp_funding_history(
                    "binance_futures",
                    &sym,
                    start_ns.map(|ns| ns / 1_000_000).or(min_bar_ms),
                    end_ns.map(|ns| ns / 1_000_000).or(max_bar_ms),
                    loopback_base.as_deref(),
                )
                .await;
                if let Ok(funding_actions) = fund_res {
                    if !funding_actions.is_empty() {
                        let cat_ca = st.catalog.clone();
                        info = run_blocking(move || {
                            cat_ca.merge_corporate_actions(&ds_name_for_ca, funding_actions)
                        })
                        .await?;
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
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
                "1m" => (60_i64, Resolution::Minute, "1m"),
                "5m" => (300_i64, Resolution::Minute, "5m"),
                "15m" => (900_i64, Resolution::Minute, "15m"),
                "1d" => (86_400_i64, Resolution::Daily, "1d"),
                _ => (3_600_i64, Resolution::Hour, "1h"),
            };
            let bar_sym = cb_sym.replace('-', "");
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("coinbase-{}-{label}", bar_sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let base_url =
                loopback_base.unwrap_or_else(|| "https://api.exchange.coinbase.com".to_string());
            let cb_enc = percent_encode_component(&cb_sym);
            let paginated = start_ns.is_some() || end_ns.is_some();

            let parse_cb_rows = |body: &[u8]| -> anyhow::Result<Vec<Bar>> {
                let val: Value = serde_json::from_slice(body).map_err(|_| {
                    let preview: String = String::from_utf8_lossy(body).chars().take(160).collect();
                    anyhow::anyhow!("Non-JSON response from Coinbase Exchange: {preview}")
                })?;
                if let Some(msg) = val.get("message").and_then(|m| m.as_str()) {
                    anyhow::bail!("Coinbase Exchange error ({cb_sym}): {msg}");
                }
                let rows = val.as_array().ok_or_else(|| {
                    anyhow::anyhow!("Unexpected Coinbase Exchange candles payload")
                })?;
                let mut out = Vec::with_capacity(rows.len());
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
                        out.push(Bar {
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
                out.sort_by_key(|b| b.ts_ns);
                Ok(out)
            };

            let mut bars = if !paginated {
                let url = format!("{base_url}/products/{cb_enc}/candles?granularity={gran}");
                let body = http_get_public_bytes(&url, allow_loopback).await?;
                let mut out = parse_cb_rows(&body)?;
                let limit = req.limit.clamp(50, 1000);
                if out.len() > limit {
                    out = out.split_off(out.len() - limit);
                }
                let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                    run_id: progress_run_id.clone(),
                    processed: out.len(),
                    total: out.len().max(1),
                    pct: 100.0,
                    p99_us: 0.0,
                    equity: 1.0,
                });
                out
            } else {
                let page_candles = (req.limit.clamp(1, 300)) as i64;
                let max_pages = req.max_pages.unwrap_or(40).clamp(1, 300);
                let pacing = Duration::from_millis(req.pacing_ms.unwrap_or(150).min(5_000));
                let end_sec = (end_ns.unwrap_or_else(quantlab_core::now_ns) / 1_000_000_000).max(1);
                let mut cursor_sec = start_ns
                    .map(|ns| (ns / 1_000_000_000).max(0))
                    .unwrap_or_else(|| (end_sec - page_candles * gran * 3).max(0));
                let est_total = (((end_sec - cursor_sec).max(gran) / gran) as usize + 1).max(1);
                let mut acc = Vec::new();

                for page_idx in 0..max_pages {
                    if cursor_sec > end_sec {
                        break;
                    }
                    if page_idx > 0 && !pacing.is_zero() {
                        tokio::time::sleep(pacing).await;
                    }
                    let win_end = (cursor_sec + page_candles * gran - 1).min(end_sec);
                    let s_iso = percent_encode_component(
                        &chrono::TimeZone::timestamp_opt(&chrono::Utc, cursor_sec, 0)
                            .single()
                            .unwrap_or_else(chrono::Utc::now)
                            .to_rfc3339(),
                    );
                    let e_iso = percent_encode_component(
                        &chrono::TimeZone::timestamp_opt(&chrono::Utc, win_end, 0)
                            .single()
                            .unwrap_or_else(chrono::Utc::now)
                            .to_rfc3339(),
                    );
                    let url = format!(
                        "{base_url}/products/{cb_enc}/candles?granularity={gran}&start={s_iso}&end={e_iso}"
                    );
                    let body = http_get_public_bytes(&url, allow_loopback).await?;
                    let page_bars = parse_cb_rows(&body)?;
                    acc.extend(page_bars);

                    let pct = ((acc.len() as f64 / est_total as f64) * 100.0).clamp(1.0, 99.0);
                    let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                        run_id: progress_run_id.clone(),
                        processed: acc.len(),
                        total: est_total.max(acc.len()),
                        pct,
                        p99_us: 0.0,
                        equity: (page_idx + 1) as f64,
                    });

                    cursor_sec = win_end + 1;
                }
                acc
            };

            bars.sort_by_key(|b| b.ts_ns);
            if bars.is_empty() {
                return Err(
                    anyhow::anyhow!("Coinbase returned no valid candles for {cb_sym}").into(),
                );
            }
            let desc = format!("Coinbase Exchange spot candles ({cb_sym} {label})");
            let stream_tx = st.stream_tx.clone();
            let info = run_blocking(move || {
                st.catalog.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Crypto,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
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
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("stooq-{}-{label}", display_sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let base_url = loopback_base.unwrap_or_else(|| "https://stooq.com".to_string());
            let sym_enc = percent_encode_component(&stooq_sym);
            let mut url = format!("{base_url}/q/d/l/?s={sym_enc}&i={stooq_i}");
            if let Some(sns) = start_ns {
                let d1 = chrono::TimeZone::timestamp_nanos(&chrono::Utc, sns)
                    .format("%Y%m%d")
                    .to_string();
                url.push_str(&format!("&d1={d1}"));
            }
            if let Some(ens) = end_ns {
                let d2 = chrono::TimeZone::timestamp_nanos(&chrono::Utc, ens)
                    .format("%Y%m%d")
                    .to_string();
                url.push_str(&format!("&d2={d2}"));
            }
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            let mut bars = parse_stooq_csv(&display_sym, &body)?;
            if let Some(sns) = start_ns {
                bars.retain(|b| b.ts_ns >= sns);
            }
            if let Some(ens) = end_ns {
                bars.retain(|b| b.ts_ns <= ens);
            }
            if start_ns.is_none() && end_ns.is_none() {
                let limit = req.limit.clamp(50, 5000);
                if bars.len() > limit {
                    bars = bars.split_off(bars.len() - limit);
                }
            }
            let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                run_id: progress_run_id.clone(),
                processed: bars.len(),
                total: bars.len().max(1),
                pct: 100.0,
                p99_us: 0.0,
                equity: 1.0,
            });
            let desc = format!("Stooq historical CSV OHLCV bars ({stooq_sym} {label})");
            let stream_tx = st.stream_tx.clone();
            let info = run_blocking(move || {
                st.catalog.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Equity,
                    Resolution::Daily,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "yahoo" => {
            let yh_sym = raw_sym.strip_suffix(".US").unwrap_or(&raw_sym).to_string();
            let (yh_interval, yh_range, resolution, chunk_secs) = match req.interval.as_str() {
                "1m" => ("1m", "7d", Resolution::Minute, 6 * 86_400_i64),
                "5m" => ("5m", "60d", Resolution::Minute, 55 * 86_400_i64),
                "15m" => ("15m", "60d", Resolution::Minute, 55 * 86_400_i64),
                "1h" => ("1h", "730d", Resolution::Hour, 365 * 86_400_i64),
                _ => ("1d", "5y", Resolution::Daily, 1825 * 86_400_i64),
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("yahoo-{}-{yh_interval}", yh_sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let yh_enc = percent_encode_component(&yh_sym);
            let paginated = start_ns.is_some() || end_ns.is_some();
            let events_qs = if include_actions {
                "&events=div,split"
            } else {
                ""
            };
            let mut extracted_actions: Vec<CorporateAction> = Vec::new();

            let mut bars = if !paginated {
                let body = if let Some(ref base) = loopback_base {
                    let url = format!(
                        "{base}/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}{events_qs}"
                    );
                    http_get_public_bytes(&url, allow_loopback).await?
                } else {
                    let url1 = format!(
                        "https://query1.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}{events_qs}"
                    );
                    match http_get_public_bytes(&url1, allow_loopback).await {
                        Ok(b) => b,
                        Err(_) => {
                            let url2 = format!(
                                "https://query2.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}{events_qs}"
                            );
                            http_get_public_bytes(&url2, allow_loopback).await?
                        }
                    }
                };
                if include_actions {
                    if let Ok(ca) = parse_yahoo_corporate_actions(&yh_sym, &body) {
                        extracted_actions.extend(ca);
                    }
                }
                let mut out = parse_yahoo_chart_bars(&yh_sym, &body)?;
                let limit = req.limit.clamp(50, 5000);
                if out.len() > limit {
                    out = out.split_off(out.len() - limit);
                }
                let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                    run_id: progress_run_id.clone(),
                    processed: out.len(),
                    total: out.len().max(1),
                    pct: 100.0,
                    p99_us: 0.0,
                    equity: 1.0,
                });
                out
            } else {
                let max_pages = req.max_pages.unwrap_or(24).clamp(1, 120);
                let pacing = Duration::from_millis(req.pacing_ms.unwrap_or(200).min(5_000));
                let end_sec = (end_ns.unwrap_or_else(quantlab_core::now_ns) / 1_000_000_000).max(1);
                let mut cursor_sec = start_ns
                    .map(|ns| (ns / 1_000_000_000).max(0))
                    .unwrap_or_else(|| (end_sec - chunk_secs).max(0));
                let total_windows =
                    (((end_sec - cursor_sec).max(1) / chunk_secs) as usize + 1).max(1);
                let mut acc = Vec::new();

                for page_idx in 0..max_pages {
                    if cursor_sec >= end_sec {
                        break;
                    }
                    if page_idx > 0 && !pacing.is_zero() {
                        tokio::time::sleep(pacing).await;
                    }
                    let win_end = (cursor_sec + chunk_secs).min(end_sec);
                    let body = if let Some(ref base) = loopback_base {
                        let url = format!(
                            "{base}/v8/finance/chart/{yh_enc}?interval={yh_interval}&period1={cursor_sec}&period2={win_end}{events_qs}"
                        );
                        http_get_public_bytes(&url, allow_loopback).await?
                    } else {
                        let url1 = format!(
                            "https://query1.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&period1={cursor_sec}&period2={win_end}{events_qs}"
                        );
                        match http_get_public_bytes(&url1, allow_loopback).await {
                            Ok(b) => b,
                            Err(_) => {
                                let url2 = format!(
                                    "https://query2.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&period1={cursor_sec}&period2={win_end}{events_qs}"
                                );
                                http_get_public_bytes(&url2, allow_loopback).await?
                            }
                        }
                    };
                    if include_actions {
                        if let Ok(ca) = parse_yahoo_corporate_actions(&yh_sym, &body) {
                            extracted_actions.extend(ca);
                        }
                    }
                    let page_bars = parse_yahoo_chart_bars(&yh_sym, &body)?;
                    acc.extend(page_bars);

                    let pct =
                        (((page_idx + 1) as f64 / total_windows as f64) * 100.0).clamp(1.0, 99.0);
                    let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                        run_id: progress_run_id.clone(),
                        processed: acc.len(),
                        total: acc.len().max(total_windows),
                        pct,
                        p99_us: 0.0,
                        equity: (page_idx + 1) as f64,
                    });

                    cursor_sec = win_end;
                }
                acc
            };

            if let Some(sns) = start_ns {
                bars.retain(|b| b.ts_ns >= sns);
                extracted_actions.retain(|a| a.ts_ns >= sns);
            }
            if let Some(ens) = end_ns {
                bars.retain(|b| b.ts_ns <= ens);
                extracted_actions.retain(|a| a.ts_ns <= ens);
            }
            if bars.is_empty() {
                return Err(
                    anyhow::anyhow!("Yahoo Finance returned no valid bars for {yh_sym}").into(),
                );
            }
            let asset_class = SymbolProperties::preset_for(&yh_sym).asset_class;
            let desc = format!("Yahoo Finance historical OHLCV bars ({yh_sym} {yh_interval})");
            let stream_tx = st.stream_tx.clone();
            let ds_name_for_ca = ds_name.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    asset_class,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions && !extracted_actions.is_empty() {
                let cat_ca = st.catalog.clone();
                let ds_ca = ds_name_for_ca.clone();
                info =
                    run_blocking(move || cat_ca.merge_corporate_actions(&ds_ca, extracted_actions))
                        .await?;
            }
            if include_actions {
                let qs_modules = "assetProfile,summaryDetail,defaultKeyStatistics,financialData,earningsHistory,calendarEvents";
                let qs_res = if let Some(ref base) = loopback_base {
                    let url =
                        format!("{base}/v10/finance/quoteSummary/{yh_enc}?modules={qs_modules}");
                    http_get_public_bytes(&url, allow_loopback).await
                } else {
                    let url1 = format!(
                        "https://query1.finance.yahoo.com/v10/finance/quoteSummary/{yh_enc}?modules={qs_modules}"
                    );
                    match http_get_public_bytes(&url1, allow_loopback).await {
                        Ok(b) => Ok(b),
                        Err(_) => {
                            let url2 = format!(
                                "https://query2.finance.yahoo.com/v10/finance/quoteSummary/{yh_enc}?modules={qs_modules}"
                            );
                            http_get_public_bytes(&url2, allow_loopback).await
                        }
                    }
                };
                match qs_res {
                    Ok(qs_bytes) => {
                        let filing_ts_ns = quantlab_core::now_ns();
                        match crate::http_client::parse_yahoo_fundamentals_and_earnings(
                            &yh_sym,
                            filing_ts_ns,
                            &qs_bytes,
                        ) {
                            Ok((funds, earnings)) => {
                                if !funds.is_empty() || !earnings.is_empty() {
                                    let cat_eq = st.catalog.clone();
                                    let ds_eq = ds_name_for_ca.clone();
                                    info = run_blocking(move || {
                                        let cur = cat_eq.get(&ds_eq)?;
                                        let mut merged_f = cur.fundamentals;
                                        merged_f.extend(funds);
                                        let mut merged_e = cur.earnings_events;
                                        merged_e.extend(earnings);
                                        cat_eq.update_equity_metadata(
                                            &ds_eq,
                                            merged_f,
                                            merged_e,
                                            cur.constituent_windows,
                                        )
                                    })
                                    .await?;
                                }
                            }
                            Err(e) => {
                                let cat_w = st.catalog.clone();
                                let ds_w = ds_name_for_ca.clone();
                                let warn_msg =
                                    format!("Yahoo quoteSummary parse skipped for {yh_sym}: {e}");
                                if let Ok(updated) =
                                    run_blocking(move || cat_w.append_warning(&ds_w, warn_msg))
                                        .await
                                {
                                    info = updated;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        let cat_w = st.catalog.clone();
                        let ds_w = ds_name_for_ca.clone();
                        let warn_msg = format!(
                            "Yahoo quoteSummary unavailable for {yh_sym} (OHLCV saved): {e}"
                        );
                        if let Ok(updated) =
                            run_blocking(move || cat_w.append_warning(&ds_w, warn_msg)).await
                        {
                            info = updated;
                        }
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "bybit" | "bybit_perp" => {
            let mut sym = raw_sym.replace(['-', '/', '_'], "");
            if sym.len() <= 4 && !sym.ends_with("USDT") && !sym.ends_with("USDC") {
                sym.push_str("USDT");
            }
            let (bb_iv, resolution) = match req.interval.as_str() {
                "1m" => ("1", Resolution::Minute),
                "5m" => ("5", Resolution::Minute),
                "15m" => ("15", Resolution::Minute),
                "30m" => ("30", Resolution::Minute),
                "4h" => ("240", Resolution::Hour),
                "1d" => ("D", Resolution::Daily),
                _ => ("60", Resolution::Hour),
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("bybit-perp-{}-{}", sym.to_lowercase(), req.interval));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;
            let base = loopback_base
                .clone()
                .unwrap_or_else(|| "https://api.bybit.com".to_string());
            let limit = req.limit.clamp(1, 1000);
            let sym_enc = percent_encode_component(&sym);
            let mut url = format!(
                "{base}/v5/market/kline?category=linear&symbol={sym_enc}&interval={bb_iv}&limit={limit}"
            );
            if let Some(s) = start_ns {
                url.push_str(&format!("&start={}", s / 1_000_000));
            }
            if let Some(e) = end_ns {
                url.push_str(&format!("&end={}", e / 1_000_000));
            }
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            let val: Value = serde_json::from_slice(&body)
                .map_err(|e| anyhow::anyhow!("Invalid Bybit klines JSON: {e}"))?;
            let mut bars = Vec::new();
            if let Some(list) = val.pointer("/result/list").and_then(|v| v.as_array()) {
                for row in list {
                    let Some(arr) = row.as_array() else { continue };
                    if arr.len() < 6 {
                        continue;
                    }
                    let ts_ms = arr[0]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    let pf = |i: usize| {
                        arr[i]
                            .as_str()
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0)
                    };
                    if ts_ms > 0 && pf(4) > 0.0 {
                        bars.push(Bar {
                            symbol: sym.clone(),
                            ts_ns: ts_ms.saturating_mul(1_000_000),
                            open: pf(1),
                            high: pf(2),
                            low: pf(3),
                            close: pf(4),
                            volume: pf(5),
                        });
                    }
                }
            }
            bars.sort_by_key(|b| b.ts_ns);
            if bars.is_empty() {
                return Err(anyhow::anyhow!("Bybit returned no valid klines for {sym}").into());
            }
            let min_bar_ms = bars.first().map(|b| b.ts_ns / 1_000_000);
            let max_bar_ms = bars.last().map(|b| b.ts_ns / 1_000_000);
            let desc = format!("Bybit V5 linear perpetual klines ({sym} {})", req.interval);
            let ds_name_for_ca = ds_name.clone();
            let stream_tx = st.stream_tx.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Futures,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions {
                if let Ok(funding_actions) = fetch_perp_funding_history(
                    "bybit",
                    &sym,
                    start_ns.map(|ns| ns / 1_000_000).or(min_bar_ms),
                    end_ns.map(|ns| ns / 1_000_000).or(max_bar_ms),
                    loopback_base.as_deref(),
                )
                .await
                {
                    if !funding_actions.is_empty() {
                        let cat_ca = st.catalog.clone();
                        info = run_blocking(move || {
                            cat_ca.merge_corporate_actions(&ds_name_for_ca, funding_actions)
                        })
                        .await?;
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "okx" | "okx_perp" => {
            let inst_id = if raw_sym.contains('-') {
                raw_sym.clone()
            } else if let Some(base_s) = raw_sym.strip_suffix("USDT") {
                format!("{base_s}-USDT-SWAP")
            } else {
                format!("{raw_sym}-USDT-SWAP")
            };
            let (ox_iv, resolution) = match req.interval.as_str() {
                "1m" => ("1m", Resolution::Minute),
                "5m" => ("5m", Resolution::Minute),
                "15m" => ("15m", Resolution::Minute),
                "30m" => ("30m", Resolution::Minute),
                "4h" => ("4H", Resolution::Hour),
                "1d" => ("1D", Resolution::Daily),
                _ => ("1H", Resolution::Hour),
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("okx-perp-{}-{}", inst_id.to_lowercase(), req.interval));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;
            let base = loopback_base
                .clone()
                .unwrap_or_else(|| "https://www.okx.com".to_string());
            let limit = req.limit.clamp(1, 300);
            let enc = percent_encode_component(&inst_id);
            let mut url =
                format!("{base}/api/v5/market/candles?instId={enc}&bar={ox_iv}&limit={limit}");
            if let Some(e) = end_ns {
                url.push_str(&format!("&after={}", e / 1_000_000));
            }
            if let Some(s) = start_ns {
                url.push_str(&format!("&before={}", (s / 1_000_000).saturating_sub(1)));
            }
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            let val: Value = serde_json::from_slice(&body)
                .map_err(|e| anyhow::anyhow!("Invalid OKX candles JSON: {e}"))?;
            let mut bars = Vec::new();
            if let Some(list) = val.get("data").and_then(|v| v.as_array()) {
                for row in list {
                    let Some(arr) = row.as_array() else { continue };
                    if arr.len() < 6 {
                        continue;
                    }
                    let ts_ms = arr[0]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    let pf = |i: usize| {
                        arr[i]
                            .as_str()
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0)
                    };
                    if ts_ms > 0 && pf(4) > 0.0 {
                        bars.push(Bar {
                            symbol: inst_id.clone(),
                            ts_ns: ts_ms.saturating_mul(1_000_000),
                            open: pf(1),
                            high: pf(2),
                            low: pf(3),
                            close: pf(4),
                            volume: pf(5),
                        });
                    }
                }
            }
            bars.sort_by_key(|b| b.ts_ns);
            if bars.is_empty() {
                return Err(anyhow::anyhow!("OKX returned no valid candles for {inst_id}").into());
            }
            let min_bar_ms = bars.first().map(|b| b.ts_ns / 1_000_000);
            let max_bar_ms = bars.last().map(|b| b.ts_ns / 1_000_000);
            let desc = format!(
                "OKX V5 swap historical candles ({inst_id} {})",
                req.interval
            );
            let ds_name_for_ca = ds_name.clone();
            let stream_tx = st.stream_tx.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Futures,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions {
                if let Ok(funding_actions) = fetch_perp_funding_history(
                    "okx",
                    &inst_id,
                    start_ns.map(|ns| ns / 1_000_000).or(min_bar_ms),
                    end_ns.map(|ns| ns / 1_000_000).or(max_bar_ms),
                    loopback_base.as_deref(),
                )
                .await
                {
                    if !funding_actions.is_empty() {
                        let cat_ca = st.catalog.clone();
                        info = run_blocking(move || {
                            cat_ca.merge_corporate_actions(&ds_name_for_ca, funding_actions)
                        })
                        .await?;
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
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
    #[serde(default)]
    pub start_ts: Option<String>,
    #[serde(default)]
    pub end_ts: Option<String>,
    #[serde(default)]
    pub append_to_existing: bool,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub max_pages: Option<usize>,
    #[serde(default)]
    pub pacing_ms: Option<u64>,
    #[serde(default)]
    pub fetch_option_chain: bool,
    #[serde(default)]
    pub underlying_con_id: Option<i32>,
    #[serde(default)]
    pub max_expiries: Option<usize>,
    #[serde(default)]
    pub max_strikes: Option<usize>,
    #[serde(default)]
    pub spot_hint: Option<f64>,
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
    let (mut start_ns, end_ns) =
        parse_optional_bounds_ns(req.start_ts.as_deref(), req.end_ts.as_deref())?;
    let cfg = match req.ibkr {
        Some(c) => c,
        None => {
            let db = st.db.clone();
            tokio::task::spawn_blocking(move || db.get_default_ibkr())
                .await
                .unwrap_or_default()
        }
    };
    if req.fetch_option_chain {
        let snapshot = quantlab_engine::fetch_ibkr_option_chain(
            &cfg,
            &raw_sym,
            req.underlying_con_id.unwrap_or(0),
            req.max_expiries.unwrap_or(2),
            req.max_strikes.unwrap_or(8),
            req.spot_hint.unwrap_or(0.0),
        )
        .await?;
        let ds_name = req
            .dataset_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("ibkr-{}-options", raw_sym.to_lowercase()));
        let desc = format!(
            "IBKR TWS OCC option chain snapshot for {raw_sym} ({} contracts)",
            snapshot.contracts.len()
        );
        let cat = st.catalog.clone();
        let info = tokio::task::spawn_blocking(move || {
            cat.save_option_chains_dataset(
                &ds_name,
                &desc,
                quantlab_core::DataProvenance::RealHistorical,
                vec![snapshot],
            )
        })
        .await
        .map_err(|e| anyhow::anyhow!("IBKR option chain save failed: {e}"))??;
        return Ok(Json(serde_json::json!({ "dataset": info })));
    }
    let bar_lower = req.bar_size.to_ascii_lowercase();
    let tag_bar = bar_lower.replace(' ', "");
    let ds_name = req
        .dataset_name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            format!(
                "ibkr-{}-{tag_bar}",
                raw_sym.to_lowercase().replace(['/', '_'], "-")
            )
        });
    let append_to_existing = req.append_to_existing;
    start_ns = resolve_incremental_resume_start(
        st.catalog.clone(),
        &ds_name,
        append_to_existing,
        start_ns,
    )
    .await;

    let hist_req = IbkrHistoricalRequest {
        symbol: raw_sym.clone(),
        duration_str: req.duration_str.clone(),
        bar_size: req.bar_size.clone(),
        what_to_show: req.what_to_show.clone(),
        use_rth: req.use_rth,
    };
    let progress_run_id = req
        .run_id
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("ibkr-backfill-{}", uuid::Uuid::new_v4()));
    let tx_progress = st.stream_tx.clone();
    let rid_progress = progress_run_id.clone();

    let bars = fetch_ibkr_historical_bars_paginated(
        &cfg,
        &hist_req,
        start_ns,
        end_ns,
        req.max_pages.unwrap_or(24),
        req.pacing_ms.unwrap_or(250),
        move |page, max_p, total_bars| {
            let pct = ((page as f64 / max_p.max(1) as f64) * 100.0).clamp(1.0, 99.0);
            let _ = tx_progress.send(EngineStreamEvent::Progress {
                run_id: rid_progress.clone(),
                processed: total_bars,
                total: total_bars.max(1),
                pct,
                p99_us: 0.0,
                equity: page as f64,
            });
        },
    )
    .await?;

    let resolution =
        if bar_lower.contains("day") || bar_lower.contains("week") || bar_lower.contains("month") {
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
    let desc = format!(
        "IBKR TWS/Gateway historical OHLCV bars ({} {}, duration={}, what={})",
        raw_sym, req.bar_size, req.duration_str, req.what_to_show
    );

    let stream_tx = st.stream_tx.clone();
    let info = run_blocking(move || {
        st.catalog.store_or_append_bars(
            &ds_name,
            &desc,
            asset_class,
            resolution,
            DataProvenance::RealHistorical,
            bars,
            append_to_existing,
        )
    })
    .await?;
    let _ = stream_tx.send(EngineStreamEvent::Completed {
        run_id: progress_run_id,
        status: BacktestStatus::Completed,
        error: None,
    });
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
    let mut explicit_schema: Option<DatasetSchemaKind> = None;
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
            "schema_kind" => {
                let s = field.text().await.unwrap_or_default();
                if let Ok(parsed) = serde_json::from_str::<DatasetSchemaKind>(&format!("\"{s}\"")) {
                    explicit_schema = Some(parsed);
                }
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
            .trim_end_matches(".jsonl")
            .trim_end_matches(".ndjson")
            .to_string();
    }
    let resolved_schema = explicit_schema.or({
        if is_tick {
            Some(DatasetSchemaKind::Ticks)
        } else {
            None
        }
    });

    let (info, report) = run_blocking(move || {
        let res = st.catalog.import_file_with_schema(
            &name,
            &description,
            &filename,
            &default_symbol,
            asset_class,
            resolution,
            provenance,
            resolved_schema,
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

#[derive(Deserialize)]
struct SynthOptionsReq {
    name: String,
    spec: quantlab_data::SyntheticOptionChainSpec,
}

async fn generate_synth_options(
    State(st): State<Arc<AppState>>,
    Json(req): Json<SynthOptionsReq>,
) -> ApiResult<Value> {
    let cat = st.catalog.clone();
    let info =
        run_blocking(move || cat.generate_synthetic_options_dataset(&req.name, &req.spec)).await?;
    Ok(Json(json!(info)))
}

async fn stitch_continuous_futures(
    State(st): State<Arc<AppState>>,
    Json(req): Json<quantlab_data::ContinuousFuturesRequest>,
) -> ApiResult<Value> {
    let cat = st.catalog.clone();
    let (info, rolls) =
        run_blocking(move || quantlab_data::build_continuous_futures_dataset(&cat, &req)).await?;
    Ok(Json(json!({
        "dataset": info,
        "rolls": rolls,
    })))
}

#[derive(Deserialize)]
struct OptionChainQuery {
    #[serde(default = "default_last_snap")]
    snapshot: i64,
}

fn default_last_snap() -> i64 {
    -1
}

async fn get_dataset_option_chain(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Query(q): Query<OptionChainQuery>,
) -> ApiResult<Value> {
    let cat = st.catalog.clone();
    let payload = run_blocking(move || {
        let info = cat.get(&name)?;
        if info.schema_kind != quantlab_core::DatasetSchemaKind::OptionChain {
            anyhow::bail!("Dataset '{}' is not an option_chain dataset", info.name);
        }
        let chains =
            quantlab_data::io::read_option_chains_parquet(std::path::Path::new(&info.file_path))?;
        if chains.is_empty() {
            anyhow::bail!("Option chain dataset '{}' is empty", info.name);
        }
        let count = chains.len();
        let idx = if q.snapshot < 0 {
            count - 1
        } else {
            (q.snapshot as usize).min(count - 1)
        };
        let enriched = quantlab_core::enrich_option_chain(&chains[idx]);
        let mut by_exp: std::collections::BTreeMap<u32, (f64, Vec<(f64, f64)>)> =
            std::collections::BTreeMap::new();
        for c in &enriched.contracts {
            let t = ((c.expiry_ts_ns - enriched.ts_ns) as f64 / (365.0 * 86_400_000_000_000.0))
                .max(1.0 / 365.0);
            let entry = by_exp.entry(c.expiry_ymd).or_insert((t, Vec::new()));
            entry.1.push((c.strike, c.mark_iv));
        }
        let mut svi_smiles = Vec::new();
        for (exp_ymd, (t_years, mut pts)) in by_exp {
            pts.sort_by(|a, b| a.0.total_cmp(&b.0));
            pts.dedup_by(|a, b| (a.0 - b.0).abs() < 1e-6);
            let fwd = enriched.underlying_price
                * ((enriched.risk_free_rate - enriched.dividend_yield) * t_years).exp();
            if let Some(svi) = quantlab_core::fit_svi_smile(&pts, fwd, t_years) {
                svi_smiles.push(json!({
                    "expiry_ymd": exp_ymd,
                    "t_years": t_years,
                    "a": svi.a,
                    "b": svi.b,
                    "rho": svi.rho,
                    "m": svi.m,
                    "sigma": svi.sigma,
                }));
            }
        }
        Ok(json!({
            "underlying": enriched.underlying,
            "ts_ns": enriched.ts_ns,
            "underlying_price": enriched.underlying_price,
            "risk_free_rate": enriched.risk_free_rate,
            "dividend_yield": enriched.dividend_yield,
            "snapshot_count": count,
            "contracts": enriched.contracts,
            "svi_smiles": svi_smiles,
        }))
    })
    .await?;
    Ok(Json(payload))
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
        let (primary_name, primary_alias) = quantlab_data::parse_dataset_spec(&req.dataset);
        let primary_meta = st_bg.catalog.get(primary_name)?;
        let mut aux_specs: Vec<(String, Option<String>)> =
            Vec::with_capacity(req.auxiliary_datasets.len());
        let mut aux_metas = Vec::with_capacity(req.auxiliary_datasets.len());
        let mut total_rows = primary_meta.row_count;
        for aux_raw in &req.auxiliary_datasets {
            let (aux_name, alias_opt) = quantlab_data::parse_dataset_spec(aux_raw);
            let m = st_bg.catalog.get(aux_name)?;
            total_rows = total_rows.saturating_add(m.row_count);
            let m = if let Some(alias) = alias_opt {
                quantlab_data::qualify_dataset_meta(m, alias)
            } else {
                m
            };
            aux_specs.push((aux_name.to_string(), alias_opt.map(|s| s.to_string())));
            aux_metas.push(m);
        }
        let mut object_store = st_bg.db.load_object_store_map()?;
        let tx = st_bg.stream_tx.clone();
        let use_streaming = total_rows > req.execution.streaming_threshold_rows;

        let rec = if use_streaming {
            let (p_info, p_stream) = st_bg.catalog.open_event_stream(primary_name)?;
            let p_info = if let Some(alias) = primary_alias {
                quantlab_data::qualify_dataset_meta(p_info, alias)
            } else {
                p_info
            };
            if aux_specs.is_empty() {
                if let Some(alias) = primary_alias {
                    let aliased_stream = quantlab_data::KWayStreamingEventIter::new_with_aliases(
                        vec![p_stream],
                        vec![Some(alias.to_string())],
                    );
                    quantlab_engine::run_backtest_stream(
                        req.run_id.clone(),
                        &project,
                        &project_dir,
                        &runtime_dir,
                        &p_info,
                        aliased_stream,
                        Some(total_rows),
                        &req,
                        &mut object_store,
                        Some(&tx),
                    )?
                } else {
                    quantlab_engine::run_backtest_stream(
                        req.run_id.clone(),
                        &project,
                        &project_dir,
                        &runtime_dir,
                        &p_info,
                        p_stream,
                        Some(total_rows),
                        &req,
                        &mut object_store,
                        Some(&tx),
                    )?
                }
            } else {
                let mut streams = Vec::with_capacity(aux_specs.len() + 1);
                let mut aliases = Vec::with_capacity(aux_specs.len() + 1);
                streams.push(p_stream);
                aliases.push(primary_alias.map(str::to_string));
                for (aux_name, alias_opt) in &aux_specs {
                    let (_, s) = st_bg.catalog.open_event_stream(aux_name)?;
                    streams.push(s);
                    aliases.push(alias_opt.clone());
                }
                let merged_info = quantlab_data::merge_dataset_metadata(&p_info, &aux_metas);
                let merged_stream =
                    quantlab_data::KWayStreamingEventIter::new_with_aliases(streams, aliases);
                quantlab_engine::run_backtest_stream(
                    req.run_id.clone(),
                    &project,
                    &project_dir,
                    &runtime_dir,
                    &merged_info,
                    merged_stream,
                    Some(total_rows),
                    &req,
                    &mut object_store,
                    Some(&tx),
                )?
            }
        } else {
            let (primary_info, primary_events) = st_bg.catalog.load_events(primary_name)?;
            let (primary_info, primary_events) = if let Some(alias) = primary_alias {
                quantlab_data::qualify_dataset_events_and_meta(primary_info, primary_events, alias)
            } else {
                (primary_info, primary_events)
            };
            let (dataset_info, events) = if aux_specs.is_empty() {
                (primary_info, primary_events)
            } else {
                let mut aux_infos = Vec::with_capacity(aux_specs.len());
                let mut streams = Vec::with_capacity(aux_specs.len() + 1);
                streams.push(primary_events);
                for (aux_name, alias_opt) in &aux_specs {
                    let (a_info, a_events) = st_bg.catalog.load_events(aux_name)?;
                    let (a_info, a_events) = if let Some(alias) = alias_opt {
                        quantlab_data::qualify_dataset_events_and_meta(a_info, a_events, alias)
                    } else {
                        (a_info, a_events)
                    };
                    aux_infos.push(a_info);
                    streams.push(a_events);
                }
                let merged_info = quantlab_data::merge_dataset_metadata(&primary_info, &aux_infos);
                let merged_events = quantlab_data::merge_event_streams_kway(streams);
                (merged_info, merged_events)
            };
            run_backtest(
                req.run_id.clone(),
                &project,
                &project_dir,
                &runtime_dir,
                &dataset_info,
                &events,
                &req,
                &mut object_store,
                Some(&tx),
            )?
        };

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

async fn execute_factor_tearsheet(
    State(st): State<Arc<AppState>>,
    Json(req): Json<FactorTearsheetRequest>,
) -> ApiResult<Value> {
    let rep = run_blocking(move || {
        let mut names: Vec<String> = Vec::new();
        if !req.datasets.is_empty() {
            for d in &req.datasets {
                let t = d.trim();
                if !t.is_empty() && !names.iter().any(|x| x == t) {
                    names.push(t.to_string());
                }
            }
        } else if let Some(ref single) = req.dataset {
            let t = single.trim();
            if !t.is_empty() {
                names.push(t.to_string());
            }
        }
        if names.is_empty() {
            return Err(anyhow::anyhow!(
                "Select a multi-symbol dataset or a basket of datasets for factor analysis"
            ));
        }
        let mut combined_events: Vec<MarketEvent> = Vec::new();
        let mut combined_funds: Vec<quantlab_core::EquityFundamentalRecord> = Vec::new();
        let mut combined_earns: Vec<quantlab_core::EarningsEvent> = Vec::new();
        let mut resolved_names: Vec<String> = Vec::with_capacity(names.len());
        for name in &names {
            let (info, mut events) = st.catalog.load_events(name)?;
            resolved_names.push(info.name);
            combined_events.append(&mut events);
            combined_funds.extend(info.fundamentals);
            combined_earns.extend(info.earnings_events);
        }
        run_factor_tearsheet_with_pit(
            resolved_names,
            &combined_events,
            &combined_funds,
            &combined_earns,
            &req,
        )
    })
    .await?;
    Ok(Json(json!(rep)))
}

async fn execute_equity_optimize(
    Json(req): Json<quantlab_core::EquityBasketOptimizeRequest>,
) -> ApiResult<Value> {
    let res = quantlab_core::optimize_equity_basket(&req).map_err(|e| anyhow::anyhow!(e))?;
    Ok(Json(json!(res)))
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

async fn list_meta_portfolios(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let list = run_blocking(move || db.list_meta_portfolios()).await?;
    Ok(Json(json!(list)))
}

async fn create_meta_portfolio(
    State(st): State<Arc<AppState>>,
    Json(mut spec): Json<quantlab_engine::MetaPortfolioSpec>,
) -> ApiResult<Value> {
    if spec.name.trim().is_empty() {
        return Err(anyhow::anyhow!("Meta-portfolio name cannot be empty").into());
    }
    if spec.components.is_empty() {
        return Err(
            anyhow::anyhow!("Meta-portfolio requires at least one component strategy").into(),
        );
    }
    if spec.id.trim().is_empty() {
        spec.id = uuid::Uuid::new_v4().to_string();
    }
    if spec.created_at.trim().is_empty() {
        spec.created_at = chrono::Utc::now().to_rfc3339();
    }
    let db = st.db.clone();
    let saved = spec.clone();
    run_blocking(move || db.save_meta_portfolio(&saved)).await?;
    Ok(Json(json!(spec)))
}

async fn delete_meta_portfolio(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    run_blocking(move || db.delete_meta_portfolio(&id)).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn deploy_meta_portfolio_route(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let (spec, loaded_components, store_map, default_risk) = run_blocking(move || {
        let spec = st_bg.db.get_meta_portfolio(&id)?;
        let mut loaded = Vec::with_capacity(spec.components.len());
        for c in &spec.components {
            let proj = st_bg.projects.get_project(&c.project_id)?;
            let dir = st_bg.projects.project_dir(&c.project_id)?;
            loaded.push((proj, dir));
        }
        let store_map = st_bg.db.load_object_store_map()?;
        let default_risk = st_bg.db.get_default_risk();
        Ok::<_, anyhow::Error>((spec, loaded, store_map, default_risk))
    })
    .await?;

    let snap = st
        .paper
        .deploy_meta_portfolio(
            spec,
            loaded_components,
            st.runtime_dir.clone(),
            store_map,
            default_risk,
        )
        .await?;
    Ok(Json(json!(snap)))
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

async fn list_optimization_jobs(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    Ok(Json(json!(st.opt_jobs.list())))
}

async fn submit_optimization_job(
    State(st): State<Arc<AppState>>,
    Json(req): Json<OptimizationRequest>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let snap = st.opt_jobs.submit(
        req,
        &st.projects,
        st.catalog.clone(),
        st.db.clone(),
        st.runtime_dir.clone(),
        st.stream_tx.clone(),
    )?;
    Ok((StatusCode::ACCEPTED, Json(json!(snap))))
}

async fn get_optimization_job(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.opt_jobs.get(&id)?;
    Ok(Json(json!(snap)))
}

async fn cancel_optimization_job(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.opt_jobs.cancel(&id)?;
    Ok(Json(json!(snap)))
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

async fn list_persisted_paper_sessions(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.paper.list_persisted_sessions()))
}

async fn resume_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let sid = id.clone();
    enum ResumeTarget {
        Single(Box<quantlab_runtime::StrategyProject>, std::path::PathBuf),
        Meta(Vec<(quantlab_runtime::StrategyProject, std::path::PathBuf)>),
    }
    let (target, store_map) = run_blocking(move || {
        let rec = st_bg
            .db
            .get_session(&sid)?
            .ok_or_else(|| anyhow::anyhow!("Persisted session not found: {sid}"))?;
        let store_map = st_bg.db.load_object_store_map()?;
        match quantlab_engine::PersistedLiveConfig::from_json_compat(&rec.config_json)? {
            quantlab_engine::PersistedLiveConfig::Single(cfg) => {
                let project = st_bg.projects.get_project(&cfg.deploy.project_id)?;
                let project_dir = st_bg.projects.project_dir(&cfg.deploy.project_id)?;
                Ok((
                    ResumeTarget::Single(Box::new(project), project_dir),
                    store_map,
                ))
            }
            quantlab_engine::PersistedLiveConfig::MetaPortfolio(mcfg) => {
                let mut comps = Vec::with_capacity(mcfg.spec.components.len());
                for c in &mcfg.spec.components {
                    let project = st_bg.projects.get_project(&c.project_id)?;
                    let project_dir = st_bg.projects.project_dir(&c.project_id)?;
                    comps.push((project, project_dir));
                }
                Ok((ResumeTarget::Meta(comps), store_map))
            }
        }
    })
    .await?;
    let snap = match target {
        ResumeTarget::Single(project, project_dir) => {
            st.paper
                .resume_session(
                    &id,
                    *project,
                    project_dir,
                    st.runtime_dir.clone(),
                    store_map,
                )
                .await?
        }
        ResumeTarget::Meta(components) => {
            st.paper
                .resume_meta_portfolio_session(&id, components, st.runtime_dir.clone(), store_map)
                .await?
        }
    };
    Ok(Json(json!(snap)))
}

async fn flatten_orphan_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.paper.flatten_orphan_session(&id).await?;
    Ok(Json(json!(snap)))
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
    let (project, project_dir, store_map, default_risk, ds_pit) = run_blocking(move || {
        let project = st_bg.projects.get_project(&proj_id)?;
        let project_dir = st_bg.projects.project_dir(&proj_id)?;
        let store_map = st_bg.db.load_object_store_map()?;
        let default_risk = st_bg.db.get_default_risk();
        let ds_pit = if !project.manifest.default_dataset.trim().is_empty() {
            st_bg
                .catalog
                .get(&project.manifest.default_dataset)
                .ok()
                .map(|m| (m.fundamentals, m.earnings_events, m.constituent_windows))
        } else {
            None
        };
        Ok((project, project_dir, store_map, default_risk, ds_pit))
    })
    .await?;
    if req.risk.is_none() {
        req.risk = Some(default_risk);
    }
    if let Some((funds, earns, wins)) = ds_pit {
        if req.pit_fundamentals.is_empty() {
            req.pit_fundamentals = funds;
        }
        if req.pit_earnings.is_empty() {
            req.pit_earnings = earns;
        }
        if req.pit_constituent_windows.is_empty() {
            req.pit_constituent_windows = wins;
        }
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

async fn paper_cancel_algo(
    State(st): State<Arc<AppState>>,
    AxumPath((id, parent_id)): AxumPath<(String, String)>,
) -> ApiResult<Value> {
    st.paper.cancel_algo(&id, parent_id.clone()).await?;
    Ok(Json(json!({ "cancelled_algo": parent_id })))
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
