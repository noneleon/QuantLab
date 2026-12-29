use anyhow::Result;
use axum::{
    http::{HeaderMap, Uri},
    middleware,
};
use quantlab_data::DataCatalog;
use quantlab_engine::{
    EngineStreamEvent, LiveFeedRecorderManager, ObjectStorePersistFn, PaperEngineManager,
};
use quantlab_runtime::StrategyProjectStore;
use quantlab_server::{
    db::PlatformDb,
    routes::{build_api_router, AppState},
    security::{
        build_loopback_cors_layer, localhost_security_gate, serve_spa_or_static, SecurityConfig,
    },
};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::broadcast;
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let repo_root = resolve_repo_root();
    let data_root = std::env::var("QUANTLAB_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| repo_root.join("data"));
    let runtime_dir = repo_root.join("runtime");
    let web_dist = repo_root.join("web").join("dist");

    let port: u16 = std::env::var("QUANTLAB_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8765);

    let allow_loopback_test_overrides = std::env::var("QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES")
        .ok()
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);

    tracing::info!("QuantLab Rust Sub-Millisecond & HFT Engine v3.3.0 starting...");
    tracing::info!("  Repo root  : {}", repo_root.display());
    tracing::info!("  Data root  : {}", data_root.display());
    tracing::info!("  Web dist   : {}", web_dist.display());

    let sec_cfg = Arc::new(SecurityConfig::init(&data_root, port)?);
    tracing::info!(
        "  Security   : Loopback Host/Origin guard + 256-bit session token active (CLI token written to {})",
        data_root.join(".api_token").display()
    );
    if let Some(ticket) = sec_cfg.current_bootstrap_ticket() {
        tracing::info!(
            "  Launch URL : http://127.0.0.1:{port}/api/auth/bootstrap?ticket={ticket} (one-time, 15m TTL)"
        );
    }
    if allow_loopback_test_overrides {
        tracing::warn!(
            "  Test mode  : QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES is enabled; loopback endpoint overrides are accepted"
        );
    }

    let projects = StrategyProjectStore::open(&repo_root)?;
    let catalog = Arc::new(DataCatalog::open(&data_root)?);
    let db = Arc::new(PlatformDb::open(&data_root)?);
    let db_for_paper = db.clone();
    let store_sink: ObjectStorePersistFn = Arc::new(move |k: &str, v: &str| {
        let db_bg = db_for_paper.clone();
        let key = k.to_string();
        let val = v.to_string();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                if let Err(err) = db_bg.set_object_store(&key, &val) {
                    tracing::warn!("Failed persisting live ObjectStore key '{key}': {err}");
                }
            });
        } else if let Err(err) = db_bg.set_object_store(&key, &val) {
            tracing::warn!("Failed persisting live ObjectStore key '{key}': {err}");
        }
    });
    let vault: Arc<dyn quantlab_engine::brokers::SecretVault> =
        Arc::new(quantlab_engine::brokers::OsKeyringVault::new());
    let alerts = quantlab_engine::alerting::AlertDispatcher::new(
        db.get_alert_config(),
        vault.clone(),
        allow_loopback_test_overrides,
    );
    let paper = PaperEngineManager::new()
        .with_object_store_sink(store_sink)
        .with_session_journal(db.clone())
        .with_secret_vault(vault.clone())
        .with_alert_dispatcher(alerts.clone())
        .with_archive_data_root(data_root.clone())
        .with_loopback_overrides(allow_loopback_test_overrides);
    let crashed = paper.recover_on_startup();
    if !crashed.is_empty() {
        tracing::warn!(
            "Recovered {} interrupted live/paper session(s) from SQLite WAL on startup",
            crashed.len()
        );
    }
    let recorder = LiveFeedRecorderManager::new()
        .with_secret_vault(vault.clone())
        .with_loopback_overrides(allow_loopback_test_overrides);
    let (stream_tx, _) = broadcast::channel::<EngineStreamEvent>(512);

    let state = Arc::new(AppState {
        repo_root,
        runtime_dir,
        projects,
        catalog,
        db,
        paper,
        recorder,
        opt_jobs: quantlab_server::optimizer_jobs::OptimizationJobManager::new(),
        stream_tx,
        allow_loopback_test_overrides,
        vault,
        alerts,
        data_root,
    });

    // Lightweight periodic EOD PnL summary alert scheduler (checked every 5 minutes).
    {
        let weak_st = Arc::downgrade(&state);
        tokio::spawn(async move {
            let mut last_sent_day: Option<chrono::NaiveDate> = None;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                let Some(st) = weak_st.upgrade() else { break };
                let today = chrono::Utc::now().date_naive();
                if st.alerts.is_eod_due(last_sent_day == Some(today)) {
                    let active = st.paper.list();
                    if !active.is_empty() {
                        let total_eq: f64 = active.iter().map(|s| s.portfolio.equity).sum();
                        st.alerts.emit(quantlab_engine::alerting::AlertEvent::new(
                            format!("eod:{today}"),
                            "eod_summary",
                            quantlab_engine::alerting::AlertSeverity::Info,
                            "End-of-Day PnL Summary",
                            format!(
                                "{} active/recent session(s), aggregate equity ${total_eq:.2}",
                                active.len()
                            ),
                            None,
                        ));
                        last_sent_day = Some(today);
                    }
                }
            }
        });
    }

    let cors = build_loopback_cors_layer(port);

    let mut app = build_api_router(state).layer(cors);

    if web_dist.exists() {
        let assets_dir = web_dist.join("assets");
        if assets_dir.exists() {
            app = app.nest_service("/assets", ServeDir::new(assets_dir));
        }
        let dist_clone = web_dist.clone();
        let sec_for_spa = sec_cfg.clone();
        app = app.fallback(move |headers: HeaderMap, uri: Uri| {
            let dist = dist_clone.clone();
            let sec = sec_for_spa.clone();
            async move { serve_spa_or_static(dist, sec, headers, uri).await }
        });
        tracing::info!(
            "  Serving Web UI SPA (HTTP 200 routing) from {}",
            web_dist.display()
        );
    } else {
        tracing::warn!("  web/dist not built yet; run `cd web && npm run build` or `npm run dev`");
    }

    // Wrap the entire application (API, WebSockets, and SPA fallback) in the 4-layer localhost security gate
    let app = app
        .layer(middleware::from_fn_with_state(
            sec_cfg,
            localhost_security_gate,
        ))
        .layer(TraceLayer::new_for_http());

    let addr: SocketAddr = ([127, 0, 0, 1], port).into();

    tracing::info!("QuantLab Workstation ready at http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

fn resolve_repo_root() -> PathBuf {
    if let Ok(env_root) = std::env::var("QUANTLAB_ROOT") {
        return PathBuf::from(env_root);
    }
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    if cwd.join("strategies").exists() || cwd.join("Cargo.toml").exists() {
        return cwd;
    }
    if let Ok(exe) = std::env::current_exe() {
        for anc in exe.ancestors() {
            if anc.join("Cargo.toml").exists() {
                return anc.to_path_buf();
            }
        }
    }
    cwd
}
