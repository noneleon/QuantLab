use anyhow::Result;
use axum::{
    http::{header::SET_COOKIE, HeaderValue, StatusCode, Uri},
    middleware,
    response::{Html, IntoResponse, Response},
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
        attach_hardening_headers, build_loopback_cors_layer, localhost_security_gate,
        SecurityConfig,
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

    tracing::info!("QuantLab Rust Sub-Millisecond & HFT Engine v2.6 starting...");
    tracing::info!("  Repo root  : {}", repo_root.display());
    tracing::info!("  Data root  : {}", data_root.display());
    tracing::info!("  Web dist   : {}", web_dist.display());

    let sec_cfg = Arc::new(SecurityConfig::init(&data_root, port)?);
    tracing::info!(
        "  Security   : Loopback Host/Origin guard + 256-bit session token active (CLI token written to {})",
        data_root.join(".api_token").display()
    );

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
    let paper = PaperEngineManager::new().with_object_store_sink(store_sink);
    let recorder = LiveFeedRecorderManager::new();
    let (stream_tx, _) = broadcast::channel::<EngineStreamEvent>(512);

    let state = Arc::new(AppState {
        repo_root,
        runtime_dir,
        projects,
        catalog,
        db,
        paper,
        recorder,
        stream_tx,
    });

    let cors = build_loopback_cors_layer(port);

    let mut app = build_api_router(state).layer(cors);

    if web_dist.exists() {
        let assets_dir = web_dist.join("assets");
        if assets_dir.exists() {
            app = app.nest_service("/assets", ServeDir::new(assets_dir));
        }
        let dist_clone = web_dist.clone();
        let sec_for_spa = sec_cfg.clone();
        app = app.fallback(move |uri: Uri| {
            let dist = dist_clone.clone();
            let sec = sec_for_spa.clone();
            async move { serve_spa_or_static(dist, sec, uri).await }
        });
        tracing::info!("  Serving Web UI SPA (HTTP 200 routing) from {}", web_dist.display());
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

async fn serve_spa_or_static(
    web_dist: PathBuf,
    sec: Arc<SecurityConfig>,
    uri: Uri,
) -> Response {
    let rel = uri.path().trim_start_matches('/');
    if rel.starts_with("api/") || rel.starts_with("ws/") {
        return (StatusCode::NOT_FOUND, "API route not found").into_response();
    }
    if !rel.is_empty() && !rel.contains("..") {
        let candidate = web_dist.join(rel);
        if candidate.is_file() && candidate.file_name().and_then(|n| n.to_str()) != Some("index.html") {
            if let Ok(bytes) = tokio::fs::read(&candidate).await {
                let mime = match candidate.extension().and_then(|e| e.to_str()) {
                    Some("js") => "application/javascript; charset=utf-8",
                    Some("css") => "text/css; charset=utf-8",
                    Some("svg") => "image/svg+xml",
                    Some("png") => "image/png",
                    Some("ico") => "image/x-icon",
                    Some("json") => "application/json",
                    _ => "application/octet-stream",
                };
                let mut resp = ([("content-type", mime)], bytes).into_response();
                attach_hardening_headers(resp.headers_mut());
                return resp;
            }
        }
    }
    let index_path = web_dist.join("index.html");
    match tokio::fs::read_to_string(&index_path).await {
        Ok(raw_html) => {
            let injected_html = sec.inject_token_meta(&raw_html);
            let mut resp = (StatusCode::OK, Html(injected_html)).into_response();
            if let Ok(cookie_val) = HeaderValue::from_str(&sec.session_cookie_header()) {
                resp.headers_mut().insert(SET_COOKIE, cookie_val);
            }
            attach_hardening_headers(resp.headers_mut());
            resp
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Missing web/dist/index.html").into_response(),
    }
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
