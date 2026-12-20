mod db;
mod routes;

use anyhow::Result;
use axum::{
    http::{StatusCode, Uri},
    response::{Html, IntoResponse, Response},
};
use quantlab_data::DataCatalog;
use quantlab_engine::{EngineStreamEvent, PaperEngineManager};
use quantlab_runtime::StrategyProjectStore;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::broadcast;
use tower_http::cors::{Any, CorsLayer};
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

use crate::db::PlatformDb;
use crate::routes::{build_api_router, AppState};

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

    tracing::info!("QuantLab Rust Engine v2.3 starting...");
    tracing::info!("  Repo root  : {}", repo_root.display());
    tracing::info!("  Data root  : {}", data_root.display());
    tracing::info!("  Web dist   : {}", web_dist.display());

    let projects = StrategyProjectStore::open(&repo_root)?;
    let catalog = DataCatalog::open(&data_root)?;
    let db = PlatformDb::open(&data_root)?;
    let paper = PaperEngineManager::new();
    let (stream_tx, _) = broadcast::channel::<EngineStreamEvent>(512);

    let state = Arc::new(AppState {
        repo_root,
        runtime_dir,
        projects,
        catalog,
        db,
        paper,
        stream_tx,
    });

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let mut app = build_api_router(state)
        .layer(cors)
        .layer(TraceLayer::new_for_http());

    if web_dist.exists() {
        let assets_dir = web_dist.join("assets");
        if assets_dir.exists() {
            app = app.nest_service("/assets", ServeDir::new(assets_dir));
        }
        let dist_clone = web_dist.clone();
        app = app.fallback(move |uri: Uri| {
            let dist = dist_clone.clone();
            async move { serve_spa_or_static(dist, uri).await }
        });
        tracing::info!("  Serving Web UI SPA (HTTP 200 routing) from {}", web_dist.display());
    } else {
        tracing::warn!("  web/dist not built yet; run `cd web && npm run build` or `npm run dev`");
    }

    let port: u16 = std::env::var("QUANTLAB_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8765);
    let addr: SocketAddr = ([127, 0, 0, 1], port).into();

    tracing::info!("QuantLab Workstation ready at http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn serve_spa_or_static(web_dist: PathBuf, uri: Uri) -> Response {
    let rel = uri.path().trim_start_matches('/');
    if rel.starts_with("api/") || rel.starts_with("ws/") {
        return (StatusCode::NOT_FOUND, "API route not found").into_response();
    }
    if !rel.is_empty() && !rel.contains("..") {
        let candidate = web_dist.join(rel);
        if candidate.is_file() {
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
                return ([("content-type", mime)], bytes).into_response();
            }
        }
    }
    let index_path = web_dist.join("index.html");
    match tokio::fs::read_to_string(&index_path).await {
        Ok(html) => (StatusCode::OK, Html(html)).into_response(),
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
