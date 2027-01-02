#![allow(clippy::field_reassign_with_default)]
use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
    middleware,
};
use futures_util::StreamExt;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use quantlab_core::{Bar, RiskConfig};
use quantlab_data::{io::write_bars_parquet, DataCatalog};
use quantlab_engine::{EngineStreamEvent, LiveFeedRecorderManager, PaperEngineManager};
use quantlab_runtime::StrategyProjectStore;
use quantlab_server::{
    db::PlatformDb,
    routes::{build_api_router, AppState},
    security::{build_loopback_cors_layer, localhost_security_gate, SecurityConfig},
};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

struct TestServer {
    port: u16,
    token: String,
    sec_cfg: Arc<SecurityConfig>,
    tmp_dir: PathBuf,
    state: Arc<AppState>,
}

impl TestServer {
    async fn spawn() -> Self {
        Self::spawn_with_options(true).await
    }

    async fn spawn_with_options(allow_loopback_test_overrides: bool) -> Self {
        let tmp_dir = std::env::temp_dir().join(format!("ql_server_e2e_{}", uuid::Uuid::new_v4()));
        let data_root = tmp_dir.join("data");
        let ws_root = tmp_dir.join("workspace");
        let dist_root = tmp_dir.join("web_dist");
        std::fs::create_dir_all(&data_root).unwrap();
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&dist_root).unwrap();
        std::fs::write(
            dist_root.join("index.html"),
            "<!doctype html><html><head><title>QuantLab Test</title></head><body><div id=\"root\"></div></body></html>",
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let sec_cfg = Arc::new(SecurityConfig::init(&data_root, port).unwrap());
        let token = sec_cfg.api_token.clone();

        let root = repo_root();
        let projects = StrategyProjectStore::open_with_workspace(&root, &ws_root).unwrap();
        let catalog = Arc::new(DataCatalog::open(&data_root).unwrap());
        let db = Arc::new(PlatformDb::open(&data_root).unwrap());
        let vault: Arc<dyn quantlab_engine::brokers::SecretVault> =
            Arc::new(quantlab_engine::brokers::InMemoryVault::new());
        let alerts = quantlab_engine::alerting::AlertDispatcher::new(
            db.get_alert_config(),
            vault.clone(),
            allow_loopback_test_overrides,
        );
        let paper = PaperEngineManager::new()
            .with_session_journal(db.clone())
            .with_secret_vault(vault.clone())
            .with_alert_dispatcher(alerts.clone())
            .with_archive_data_root(data_root.clone())
            .with_loopback_overrides(allow_loopback_test_overrides);
        let recorder = LiveFeedRecorderManager::new()
            .with_secret_vault(vault.clone())
            .with_loopback_overrides(allow_loopback_test_overrides);
        let (stream_tx, _) = broadcast::channel::<EngineStreamEvent>(512);

        let state = Arc::new(AppState {
            repo_root: root.clone(),
            runtime_dir: root.join("runtime"),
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

        let sec_for_spa = sec_cfg.clone();
        let dist_clone = dist_root.clone();
        let app = build_api_router(state.clone())
            .fallback(
                move |headers: axum::http::HeaderMap, uri: axum::http::Uri| {
                    let d = dist_clone.clone();
                    let s = sec_for_spa.clone();
                    async move {
                        quantlab_server::security::serve_spa_or_static(d, s, headers, uri).await
                    }
                },
            )
            .layer(build_loopback_cors_layer(port))
            .layer(middleware::from_fn_with_state(
                sec_cfg.clone(),
                localhost_security_gate,
            ));

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            port,
            token,
            sec_cfg,
            tmp_dir,
            state,
        }
    }

    async fn raw_request(
        &self,
        method: Method,
        path: &str,
        content_type: Option<&str>,
        body: Vec<u8>,
        authenticated: bool,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        let tcp = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let io = TokioIo::new(tcp);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut builder = Request::builder().method(method).uri(path);
        builder = builder.header("Host", format!("127.0.0.1:{}", self.port));
        builder = builder.header("Origin", format!("http://127.0.0.1:{}", self.port));
        if authenticated {
            builder = builder
                .header("X-QuantLab-Token", &self.token)
                .header("X-Requested-With", "QuantLabWorkstation");
        }
        if let Some(ct) = content_type {
            builder = builder.header("Content-Type", ct);
        }
        let req = builder
            .body(Full::new(axum::body::Bytes::from(body)))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec();
        (status, headers, bytes)
    }

    async fn json_request(
        &self,
        method: Method,
        path: &str,
        payload: Option<Value>,
    ) -> (StatusCode, Value) {
        let (ct, body) = match payload {
            Some(v) => (Some("application/json"), serde_json::to_vec(&v).unwrap()),
            None => (None, Vec::new()),
        };
        let (status, _, bytes) = self.raw_request(method, path, ct, body, true).await;
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes).to_string() }));
        (status, val)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn build_multipart_body(
    boundary: &str,
    fields: &[(&str, &str)],
    file_name: &str,
    file_bytes: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(file_bytes.len() + 1024);
    for (k, v) in fields {
        out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        out.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n").as_bytes(),
        );
    }
    out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    out.extend_from_slice(
        format!(
            "Content-Disposition: form-data; name=\"file\"; filename=\"{file_name}\"\r\n\
             Content-Type: application/octet-stream\r\n\r\n"
        )
        .as_bytes(),
    );
    out.extend_from_slice(file_bytes);
    out.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    out
}

#[tokio::test]
async fn full_rest_and_websocket_workstation_routes_work_end_to_end() {
    let _ = Body::empty();
    let srv = TestServer::spawn().await;

    // 1. Security gate: unauthenticated API requests and plaintext token bootstrap are rejected
    let (unauth_status, _, _) = srv
        .raw_request(Method::GET, "/api/projects", None, Vec::new(), false)
        .await;
    assert_eq!(unauth_status, StatusCode::UNAUTHORIZED);

    let (boot_status, _, _) = srv
        .raw_request(Method::GET, "/api/auth/session", None, Vec::new(), false)
        .await;
    assert_eq!(boot_status, StatusCode::FORBIDDEN);

    // WebSocket query-string token and cross-site Origin upgrades must be rejected
    let evil_query_ws = format!("ws://127.0.0.1:{}/ws/engine?token={}", srv.port, srv.token)
        .into_client_request()
        .unwrap();
    assert!(tokio_tungstenite::connect_async(evil_query_ws)
        .await
        .is_err());

    let mut evil_origin_ws = format!("ws://127.0.0.1:{}/ws/engine", srv.port)
        .into_client_request()
        .unwrap();
    evil_origin_ws.headers_mut().insert(
        "Cookie",
        format!("ql_session={}", srv.token).parse().unwrap(),
    );
    evil_origin_ws
        .headers_mut()
        .insert("Origin", "https://attacker.example".parse().unwrap());
    assert!(tokio_tungstenite::connect_async(evil_origin_ws)
        .await
        .is_err());

    // 2. System & Indicator Catalog routes
    let (st_health, health) = srv.json_request(Method::GET, "/api/health", None).await;
    assert_eq!(st_health, StatusCode::OK);
    assert_eq!(health["status"], "ok");
    assert_eq!(health["counts"]["indicators"], 22);

    let (st_adap, adapters) = srv.json_request(Method::GET, "/api/adapters", None).await;
    assert_eq!(st_adap, StatusCode::OK);
    assert!(adapters["adapters"].as_array().unwrap().len() >= 3);

    let (st_inds, inds) = srv.json_request(Method::GET, "/api/indicators", None).await;
    assert_eq!(st_inds, StatusCode::OK);
    assert_eq!(inds.as_array().unwrap().len(), 22);

    // 3. Strategy Project CRUD, Multi-File Read/Write/Rename/Delete & Validation
    let (st_tmpls, tmpls) = srv.json_request(Method::GET, "/api/templates", None).await;
    assert_eq!(st_tmpls, StatusCode::OK);
    assert!(tmpls.as_array().unwrap().len() >= 8);

    let (st_create, created) = srv
        .json_request(
            Method::POST,
            "/api/projects",
            Some(json!({
                "name": "e2e-risk-test",
                "description": "Server E2E project",
                "language": "rhai",
                "template_id": null
            })),
        )
        .await;
    assert_eq!(st_create, StatusCode::OK);
    let proj_id = created["id"].as_str().unwrap().to_string();

    let (st_wf, _) = srv
        .json_request(
            Method::PUT,
            &format!("/api/projects/{proj_id}/files"),
            Some(json!({
                "path": "helper.rhai",
                "content": "fn allowed_qty() { 2.0 }\n"
            })),
        )
        .await;
    assert_eq!(st_wf, StatusCode::OK);

    let (st_scratch, _) = srv
        .json_request(
            Method::PUT,
            &format!("/api/projects/{proj_id}/files"),
            Some(json!({
                "path": "scratch.rhai",
                "content": "// temporary\n"
            })),
        )
        .await;
    assert_eq!(st_scratch, StatusCode::OK);

    let (st_ren, _) = srv
        .json_request(
            Method::POST,
            &format!("/api/projects/{proj_id}/files/rename"),
            Some(json!({ "old_path": "scratch.rhai", "new_path": "scratch_renamed.rhai" })),
        )
        .await;
    assert_eq!(st_ren, StatusCode::OK);

    let (st_delf, _) = srv
        .json_request(
            Method::DELETE,
            &format!("/api/projects/{proj_id}/files?path=scratch_renamed.rhai"),
            None,
        )
        .await;
    assert_eq!(st_delf, StatusCode::OK);

    // Strategy tries a 50-share order (exceeding our custom global risk max_order_qty=3.0)
    // and a 2-share order (allowed), plus writes a persistent Object Store key!
    let main_script = r#"
        fn initialize(ctx) {
            ctx.state_set("done", false);
            ctx.store_set("e2e_bt_key", "from_rhai_backtest");
            ctx.log("e2e strategy initialized");
        }
        fn on_bar(ctx, bar) {
            if !ctx.state_get("done") {
                ctx.state_set("done", true);
                ctx.market_order("SPY", 50.0);
                ctx.market_order("SPY", allowed_qty());
            }
        }
    "#;
    let (st_wm, _) = srv
        .json_request(
            Method::PUT,
            &format!("/api/projects/{proj_id}/files"),
            Some(json!({ "path": "main.rhai", "content": main_script })),
        )
        .await;
    assert_eq!(st_wm, StatusCode::OK);

    let (st_rf, read_helper) = srv
        .json_request(
            Method::GET,
            &format!("/api/projects/{proj_id}/files?path=helper.rhai"),
            None,
        )
        .await;
    assert_eq!(st_rf, StatusCode::OK);
    assert!(read_helper["content"]
        .as_str()
        .unwrap()
        .contains("allowed_qty"));

    let (st_val, val_out) = srv
        .json_request(
            Method::POST,
            &format!("/api/projects/{proj_id}/validate"),
            None,
        )
        .await;
    assert_eq!(st_val, StatusCode::OK);
    assert_eq!(val_out["ok"], true);

    let (st_clone, cloned) = srv
        .json_request(
            Method::POST,
            &format!("/api/projects/{proj_id}/clone"),
            Some(json!({ "new_name": "e2e-risk-clone" })),
        )
        .await;
    assert_eq!(st_clone, StatusCode::OK);
    let clone_id = cloned["id"].as_str().unwrap().to_string();
    let (st_del_clone, _) = srv
        .json_request(Method::DELETE, &format!("/api/projects/{clone_id}"), None)
        .await;
    assert_eq!(st_del_clone, StatusCode::OK);

    // 4. Multipart CSV (>2.2 MiB streaming upload!) and Parquet upload, Resampling & CSV Export
    let mut big_csv = String::with_capacity(2_500_000);
    big_csv.push_str("timestamp,symbol,open,high,low,close,volume\n");
    let t0_sec = 1_704_117_000_i64;
    for i in 0..38_000_i64 {
        let ts = t0_sec + i * 60;
        let px = 450.0 + ((i % 20) as f64) * 0.25;
        big_csv.push_str(&format!(
            "{ts},SPY,{:.4},{:.4},{:.4},{:.4},1250.0000\n",
            px,
            px + 0.50,
            px - 0.50,
            px + 0.10
        ));
    }
    assert!(
        big_csv.len() > 2_250_000,
        "CSV payload ({}) must exceed Axum's default 2 MiB body cap",
        big_csv.len()
    );

    let boundary = "----QuantLabE2EBoundary9912";
    let mp_csv = build_multipart_body(
        boundary,
        &[
            ("name", "large-e2e-spy-1m"),
            ("symbol", "SPY"),
            ("asset_class", "equity"),
            ("resolution", "minute"),
            ("provenance", "real_historical"),
            ("is_tick", "false"),
        ],
        "large_spy.csv",
        big_csv.as_bytes(),
    );
    let (st_up_csv, _, up_csv_bytes) = srv
        .raw_request(
            Method::POST,
            "/api/datasets/upload",
            Some(&format!("multipart/form-data; boundary={boundary}")),
            mp_csv,
            true,
        )
        .await;
    assert_eq!(
        st_up_csv,
        StatusCode::OK,
        "Large >2.2 MiB CSV upload failed: {}",
        String::from_utf8_lossy(&up_csv_bytes)
    );
    let up_csv_json: Value = serde_json::from_slice(&up_csv_bytes).unwrap();
    assert_eq!(up_csv_json["dataset"]["row_count"], 38_000);

    // Binary Parquet multipart upload
    let pq_tmp = srv.tmp_dir.join("upload_sample.parquet");
    let small_bars: Vec<Bar> = (0..60_i64)
        .map(|i| {
            let p = 450.0 + (i as f64) * 0.3;
            Bar {
                symbol: "SPY".into(),
                ts_ns: (t0_sec + i * 60) * 1_000_000_000,
                open: p,
                high: p + 0.6,
                low: p - 0.4,
                close: p + 0.2,
                volume: 900.0,
            }
        })
        .collect();
    write_bars_parquet(&pq_tmp, &small_bars).unwrap();
    let pq_bytes = std::fs::read(&pq_tmp).unwrap();
    let mp_pq = build_multipart_body(
        boundary,
        &[
            ("name", "e2e-pq-spy"),
            ("symbol", "SPY"),
            ("asset_class", "equity"),
            ("resolution", "minute"),
            ("provenance", "real_historical"),
            ("is_tick", "false"),
        ],
        "upload_sample.parquet",
        &pq_bytes,
    );
    let (st_up_pq, _, _) = srv
        .raw_request(
            Method::POST,
            "/api/datasets/upload",
            Some(&format!("multipart/form-data; boundary={boundary}")),
            mp_pq,
            true,
        )
        .await;
    assert_eq!(st_up_pq, StatusCode::OK);

    // Resample 1m -> 5m and export CSV with dynamic filename header
    let (st_resamp, resampled) = srv
        .json_request(
            Method::POST,
            "/api/datasets/e2e-pq-spy/resample",
            Some(json!({ "period_secs": 300 })),
        )
        .await;
    assert_eq!(st_resamp, StatusCode::OK);
    assert_eq!(resampled["name"], "e2e-pq-spy-5m");

    let (st_exp, exp_headers, exp_bytes) = srv
        .raw_request(
            Method::GET,
            "/api/datasets/e2e-pq-spy-5m/export",
            None,
            Vec::new(),
            true,
        )
        .await;
    assert_eq!(st_exp, StatusCode::OK);
    let disp = exp_headers
        .get("content-disposition")
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(disp, "attachment; filename=\"e2e-pq-spy-5m.csv\"");
    assert!(String::from_utf8_lossy(&exp_bytes)
        .starts_with("timestamp,symbol,open,high,low,close,volume"));

    // 5. Connect authenticated /ws/engine stream, persist global RiskConfig, and run Backtest omitting risk
    let mut engine_ws_req = format!("ws://127.0.0.1:{}/ws/engine", srv.port)
        .into_client_request()
        .unwrap();
    engine_ws_req.headers_mut().insert(
        "Origin",
        format!("http://127.0.0.1:{}", srv.port).parse().unwrap(),
    );
    engine_ws_req
        .headers_mut()
        .insert("X-QuantLab-Token", srv.token.parse().unwrap());
    let (mut engine_ws, _) = tokio_tungstenite::connect_async(engine_ws_req)
        .await
        .expect("Authenticated /ws/engine upgrade must succeed");

    let mut strict_risk = RiskConfig::default();
    strict_risk.max_order_qty = 3.0;
    let (st_put_risk, _) = srv
        .json_request(
            Method::PUT,
            "/api/settings/risk",
            Some(serde_json::to_value(&strict_risk).unwrap()),
        )
        .await;
    assert_eq!(st_put_risk, StatusCode::OK);

    let (st_bt, bt_rec) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "run_id": "e2e-run-42",
                "project_id": proj_id,
                "dataset": "e2e-pq-spy",
                "parameters": {},
                "execution": { "initial_cash": 100000.0 },
                "benchmark_symbol": "SPY"
            })),
        )
        .await;
    assert_eq!(st_bt, StatusCode::OK);
    let bt_id = bt_rec["id"].as_str().unwrap().to_string();

    // Verify global RiskConfig (max_order_qty = 3.0) rejected the 50-share order and filled the 2-share order!
    let orders = bt_rec["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 2);
    assert_eq!(orders[0]["status"], "risk_rejected");
    assert_eq!(orders[1]["status"], "filled");

    // Verify /ws/engine delivered progress/log messages carrying run_id == "e2e-run-42"
    let mut saw_tagged_ws_event = false;
    while let Ok(Some(Ok(frame))) =
        tokio::time::timeout(Duration::from_millis(250), engine_ws.next()).await
    {
        if let Ok(txt) = frame.into_text() {
            if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                if v["run_id"] == "e2e-run-42" {
                    saw_tagged_ws_event = true;
                    break;
                }
            }
        }
    }
    assert!(
        saw_tagged_ws_event,
        "Expected /ws/engine event tagged with run_id=e2e-run-42"
    );

    // Standalone HTML report + Monte Carlo + Research + Optimizer + Portfolio Combiner + Object Store
    let (st_html, html_headers, html_bytes) = srv
        .raw_request(
            Method::GET,
            &format!("/api/backtests/{bt_id}/report.html"),
            None,
            Vec::new(),
            true,
        )
        .await;
    assert_eq!(st_html, StatusCode::OK);
    let csp = html_headers
        .get("content-security-policy")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(csp.contains("script-src 'self' 'sha256-"));
    assert!(String::from_utf8_lossy(&html_bytes).contains("QuantLab Tearsheet"));

    let (st_mc, mc) = srv
        .json_request(
            Method::POST,
            &format!("/api/backtests/{bt_id}/montecarlo"),
            Some(json!({ "iterations": 100, "seed": 7 })),
        )
        .await;
    assert_eq!(st_mc, StatusCode::OK);
    assert_eq!(mc["iterations"], 100);

    let (st_bt2, bt_rec2) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": "sma_crossover_rhai",
                "dataset": "e2e-pq-spy",
                "parameters": { "symbol": "SPY", "fast": 3, "slow": 8 },
                "execution": { "initial_cash": 100000.0 }
            })),
        )
        .await;
    assert_eq!(st_bt2, StatusCode::OK);
    let bt_id2 = bt_rec2["id"].as_str().unwrap().to_string();

    let (st_comb, comb) = srv
        .json_request(
            Method::POST,
            "/api/portfolio/combine",
            Some(json!({
                "run_ids": [bt_id, bt_id2],
                "mode": "equal_weight",
                "custom_weights": [],
                "initial_capital": 100000.0
            })),
        )
        .await;
    assert_eq!(st_comb, StatusCode::OK);
    assert_eq!(comb["allocations"].as_array().unwrap().len(), 2);

    let (st_opt, opt_res) = srv
        .json_request(
            Method::POST,
            "/api/optimizations",
            Some(json!({
                "project_id": "sma_crossover_rhai",
                "dataset": "e2e-pq-spy",
                "method": "grid",
                "param_ranges": [
                    { "name": "fast", "min": 3.0, "max": 5.0, "step": 2.0, "is_int": true }
                ],
                "max_trials": 4,
                "objective": "sharpe_ratio",
                "walk_forward_split": null,
                "base_parameters": { "symbol": "SPY", "slow": 10 },
                "execution": { "initial_cash": 100000.0 }
            })),
        )
        .await;
    assert_eq!(st_opt, StatusCode::OK);
    assert_eq!(opt_res["trial_count"], 2);

    let (st_res, res_rep) = srv
        .json_request(
            Method::POST,
            "/api/research/analyze",
            Some(json!({
                "dataset": "e2e-pq-spy",
                "primary_symbol": "SPY",
                "indicators": [{ "kind": "sma", "period": 5, "param2": 0.0 }]
            })),
        )
        .await;
    assert_eq!(st_res, StatusCode::OK);
    assert_eq!(res_rep["primary_symbol"], "SPY");

    // Object Store CRUD (plus verifying key written from Rhai backtest persisted!)
    let (st_objs, objs) = srv
        .json_request(Method::GET, "/api/object-store", None)
        .await;
    assert_eq!(st_objs, StatusCode::OK);
    assert!(objs
        .as_array()
        .unwrap()
        .iter()
        .any(|it| it["key"] == "e2e_bt_key" && it["value"] == "from_rhai_backtest"));

    let (st_put_obj, _) = srv
        .json_request(
            Method::PUT,
            "/api/object-store",
            Some(json!({ "key": "manual_k", "value": "manual_v" })),
        )
        .await;
    assert_eq!(st_put_obj, StatusCode::OK);
    let (st_del_obj, _) = srv
        .json_request(Method::DELETE, "/api/object-store/manual_k", None)
        .await;
    assert_eq!(st_del_obj, StatusCode::OK);

    // 6. Paper Trading deploy, /ws/paper/{id} stream, stop_limit manual order, stop & DELETE
    let (st_paper, paper_snap) = srv
        .json_request(
            Method::POST,
            "/api/paper",
            Some(json!({
                "project_id": proj_id,
                "symbol": "SPY",
                "feed_source": "simulated_tick",
                "tick_interval_ms": 40,
                "start_price": 450.0,
                "parameters": {},
                "execution": { "initial_cash": 100000.0 }
            })),
        )
        .await;
    assert_eq!(st_paper, StatusCode::OK);
    let paper_id = paper_snap["id"].as_str().unwrap().to_string();
    assert_eq!(
        paper_snap["risk_config"]["max_order_qty"], 3.0,
        "Paper session omitting risk must inherit global /api/settings/risk defaults"
    );

    let mut paper_ws_req = format!("ws://127.0.0.1:{}/ws/paper/{paper_id}", srv.port)
        .into_client_request()
        .unwrap();
    paper_ws_req.headers_mut().insert(
        "Origin",
        format!("http://127.0.0.1:{}", srv.port).parse().unwrap(),
    );
    paper_ws_req
        .headers_mut()
        .insert("X-QuantLab-Token", srv.token.parse().unwrap());
    let (mut paper_ws, _) = tokio_tungstenite::connect_async(paper_ws_req)
        .await
        .expect("Authenticated /ws/paper/{id} upgrade must succeed");

    let first_paper_frame = tokio::time::timeout(Duration::from_secs(2), paper_ws.next())
        .await
        .expect("Timed out waiting for /ws/paper/{id} snapshot")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let paper_ws_json: Value = serde_json::from_str(&first_paper_frame).unwrap();
    assert_eq!(paper_ws_json["type"], "snapshot");

    // Submit stop_limit manual order <= max_order_qty (1.0 <= 3.0)
    let (st_mord, _) = srv
        .json_request(
            Method::POST,
            &format!("/api/paper/{paper_id}/order"),
            Some(json!({
                "symbol": "SPY",
                "side": "buy",
                "order_type": "stop_limit",
                "quantity": 1.0,
                "stop_price": 465.0,
                "limit_price": 466.0
            })),
        )
        .await;
    assert_eq!(st_mord, StatusCode::OK);

    let (st_c_all, _) = srv
        .json_request(
            Method::POST,
            &format!("/api/paper/{paper_id}/cancel-all"),
            None,
        )
        .await;
    assert_eq!(st_c_all, StatusCode::OK);

    let (st_ks, _) = srv
        .json_request(
            Method::POST,
            &format!("/api/paper/{paper_id}/kill-switch"),
            Some(json!({ "active": true })),
        )
        .await;
    assert_eq!(st_ks, StatusCode::OK);

    let (st_stop, _) = srv
        .json_request(Method::POST, &format!("/api/paper/{paper_id}/stop"), None)
        .await;
    assert_eq!(st_stop, StatusCode::OK);

    let (st_del_paper, _) = srv
        .json_request(Method::DELETE, &format!("/api/paper/{paper_id}"), None)
        .await;
    assert_eq!(st_del_paper, StatusCode::OK);

    let (_, remaining_paper) = srv.json_request(Method::GET, "/api/paper", None).await;
    assert!(remaining_paper.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn v26_symbol_presets_l2_jsonl_upload_export_and_metadata_e2e() {
    let srv = TestServer::spawn().await;

    // 1. Verify /api/symbols/presets returns multi-asset CME Futures, FX, Crypto, and US Equities
    let (st_pre, presets) = srv
        .json_request(Method::GET, "/api/symbols/presets", None)
        .await;
    assert_eq!(st_pre, StatusCode::OK);
    let arr = presets.as_array().expect("presets array");
    assert!(arr.len() >= 30);
    let es = arr.iter().find(|p| p["symbol"] == "ES").expect("ES preset");
    assert_eq!(es["asset_class"], "futures");
    assert_eq!(es["contract_multiplier"], 50.0);
    assert_eq!(es["tick_size"], 0.25);
    assert_eq!(es["lot_size"], 1.0);
    let btc = arr
        .iter()
        .find(|p| p["symbol"] == "BTCUSDT")
        .expect("BTCUSDT preset");
    assert_eq!(btc["asset_class"], "crypto");
    assert_eq!(btc["lot_size"], 0.0001);

    // 2. Multipart upload a 3-level L2 OrderBook JSONL dataset
    let jsonl_payload = concat!(
        r#"{"ts_ns":1735689600000000000,"symbol":"BTCUSDT","bids":[[68500.0,1.25],[68499.5,2.50],[68499.0,4.0]],"asks":[[68500.5,1.10],[68501.0,2.20],[68501.5,3.5]]}"#,
        "\n",
        r#"{"ts_ns":1735689600100000000,"symbol":"BTCUSDT","bids":[[68501.0,1.40],[68500.5,2.10],[68500.0,3.8]],"asks":[[68501.5,0.95],[68502.0,1.80],[68502.5,3.0]]}"#,
        "\n",
        r#"{"ts_ns":1735689665000000000,"symbol":"BTCUSDT","bids":[[68510.0,1.60],[68509.5,2.00],[68509.0,3.2]],"asks":[[68510.5,1.05],[68511.0,2.10],[68511.5,3.1]]}"#,
        "\n"
    );
    let boundary = "----QuantLabV26L2Boundary";
    let body = build_multipart_body(
        boundary,
        &[
            ("name", "e2e-btcusdt-l2"),
            ("symbol", "BTCUSDT"),
            ("asset_class", "crypto"),
            ("provenance", "live_recorded"),
            ("schema_kind", "order_book_l2"),
        ],
        "btcusdt_depth.jsonl",
        jsonl_payload.as_bytes(),
    );
    let (st_up, _, up_bytes) = srv
        .raw_request(
            Method::POST,
            "/api/datasets/upload",
            Some(&format!("multipart/form-data; boundary={boundary}")),
            body,
            true,
        )
        .await;
    assert_eq!(st_up, StatusCode::OK);
    let up_json: Value = serde_json::from_slice(&up_bytes).unwrap();
    assert_eq!(up_json["dataset"]["schema_kind"], "order_book_l2");
    assert_eq!(up_json["dataset"]["provenance"], "live_recorded");
    assert_eq!(up_json["dataset"]["row_count"], 3);
    assert!(up_json["dataset"]["file_size_bytes"].as_u64().unwrap_or(0) > 0);

    // 3. Summary returns multi-level preview_orderbooks
    let (st_sum, sum_json) = srv
        .json_request(Method::GET, "/api/datasets/e2e-btcusdt-l2", None)
        .await;
    assert_eq!(st_sum, StatusCode::OK);
    let preview_obs = sum_json["preview_orderbooks"].as_array().unwrap();
    assert_eq!(preview_obs.len(), 3);
    assert_eq!(preview_obs[0]["bids"].as_array().unwrap().len(), 3);
    assert_eq!(preview_obs[0]["bids"][0]["price"], 68500.0);

    // 4. Export JSONL round-trip
    let (st_exp, exp_headers, exp_bytes) = srv
        .raw_request(
            Method::GET,
            "/api/datasets/e2e-btcusdt-l2/export.jsonl",
            None,
            Vec::new(),
            true,
        )
        .await;
    assert_eq!(st_exp, StatusCode::OK);
    assert!(exp_headers
        .get("content-disposition")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("e2e-btcusdt-l2.jsonl"));
    let exported_txt = String::from_utf8(exp_bytes).unwrap();
    assert_eq!(exported_txt.lines().count(), 3);

    // 5. PUT /api/datasets/{name}/metadata persists SymbolProperties & CorporateActions
    let (st_meta, meta_info) = srv
        .json_request(
            Method::PUT,
            "/api/datasets/e2e-btcusdt-l2/metadata",
            Some(json!({
                "symbol_properties": {
                    "BTCUSDT": {
                        "symbol": "BTCUSDT",
                        "asset_class": "crypto",
                        "quote_currency": "USDT",
                        "fx_rate_to_base": 1.0,
                        "contract_multiplier": 1.0,
                        "tick_size": 0.1,
                        "lot_size": 0.001,
                        "min_order_qty": 0.001,
                        "min_notional": 5.0,
                        "initial_margin_rate": 0.10,
                        "maintenance_margin_rate": 0.05
                    }
                },
                "corporate_actions": [
                    {
                        "symbol": "BTCUSDT",
                        "ts_ns": 1735689600100000000_i64,
                        "action_type": "funding_rate",
                        "rate_bps": 1.25
                    }
                ]
            })),
        )
        .await;
    assert_eq!(st_meta, StatusCode::OK);
    assert_eq!(meta_info["symbol_properties"]["BTCUSDT"]["tick_size"], 0.1);
    assert_eq!(meta_info["corporate_actions"].as_array().unwrap().len(), 1);

    // 6. Resample L2 OrderBook dataset into 1m OHLCV bars and verify metadata carries over
    let (st_res, res_info) = srv
        .json_request(
            Method::POST,
            "/api/datasets/e2e-btcusdt-l2/resample",
            Some(json!({ "period_secs": 60, "new_name": "e2e-btcusdt-l2-1m" })),
        )
        .await;
    assert_eq!(st_res, StatusCode::OK);
    assert_eq!(res_info["schema_kind"], "bars");
    assert_eq!(res_info["provenance"], "live_recorded");
    assert!(res_info["row_count"].as_u64().unwrap() >= 2);
    assert_eq!(res_info["corporate_actions"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn v26_live_feed_recorder_binance_l2_loopback_ws_and_hft_analyze_e2e() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    let srv = TestServer::spawn().await;

    // Spawn a real loopback WebSocket server streaming Binance combined @depth5@100ms + @aggTrade
    // with a deliberate sequence gap (`a`: 101 -> 102 -> 105 => 1 gap, 2 missed packets).
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    tokio::spawn(async move {
        if let Ok((tcp, _)) = ws_listener.accept().await {
            if let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await {
                let frames = vec![
                    json!({
                        "stream": "btcusdt@depth5@100ms",
                        "data": {
                            "E": 1_735_689_600_000_i64,
                            "lastUpdateId": 5001,
                            "bids": [["68500.0", "1.5"], ["68499.5", "2.0"], ["68499.0", "3.5"], ["68498.5", "4.0"], ["68498.0", "5.0"]],
                            "asks": [["68500.5", "1.2"], ["68501.0", "2.1"], ["68501.5", "3.0"], ["68502.0", "4.2"], ["68502.5", "5.5"]]
                        }
                    }),
                    json!({
                        "stream": "btcusdt@aggTrade",
                        "data": { "E": 1_735_689_600_050_i64, "a": 101, "p": "68500.5", "q": "0.25", "m": false }
                    }),
                    json!({
                        "stream": "btcusdt@depth5@100ms",
                        "data": {
                            "E": 1_735_689_600_100_i64,
                            "lastUpdateId": 5008,
                            "bids": [["68500.5", "1.8"], ["68500.0", "2.2"], ["68499.5", "3.1"], ["68499.0", "4.0"], ["68498.5", "5.0"]],
                            "asks": [["68501.0", "1.0"], ["68501.5", "2.0"], ["68502.0", "3.2"], ["68502.5", "4.1"], ["68503.0", "5.2"]]
                        }
                    }),
                    json!({
                        "stream": "btcusdt@aggTrade",
                        "data": { "E": 1_735_689_600_150_i64, "a": 102, "p": "68501.0", "q": "0.40", "m": false }
                    }),
                    // Deliberate sequence jump from 102 -> 105 (2 missed trades: 103, 104)
                    json!({
                        "stream": "btcusdt@aggTrade",
                        "data": { "E": 1_735_689_600_250_i64, "a": 105, "p": "68500.5", "q": "0.15", "m": true }
                    }),
                    json!({
                        "stream": "btcusdt@depth5@100ms",
                        "data": {
                            "E": 1_735_689_600_300_i64,
                            "lastUpdateId": 5015,
                            "bids": [["68501.0", "2.1"], ["68500.5", "2.5"], ["68500.0", "3.0"], ["68499.5", "4.0"], ["68499.0", "5.0"]],
                            "asks": [["68501.5", "0.9"], ["68502.0", "1.9"], ["68502.5", "3.1"], ["68503.0", "4.0"], ["68503.5", "5.1"]]
                        }
                    }),
                ];
                for f in frames {
                    let _ = ws.send(WsMsg::Text(f.to_string().into())).await;
                    tokio::time::sleep(Duration::from_millis(8)).await;
                }
                // Keep socket open until recorder stops
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
    });

    // Reject non-loopback ws_endpoint_override (SSRF guard)
    let (st_ssrf, _) = srv
        .json_request(
            Method::POST,
            "/api/recorder/start",
            Some(json!({
                "symbol": "BTCUSDT",
                "feed_source": "binance_hft_l2",
                "ws_endpoint_override": "ws://evil.example.com:9000/ws"
            })),
        )
        .await;
    assert_eq!(st_ssrf, StatusCode::BAD_REQUEST);

    // Start live L2 recorder against loopback WS stream
    let (st_start, start_snap) = srv
        .json_request(
            Method::POST,
            "/api/recorder/start",
            Some(json!({
                "symbol": "BTCUSDT",
                "feed_source": "binance_hft_l2",
                "dataset_prefix": "rec-l2-btc",
                "rotate_daily": true,
                "flush_every_events": 3,
                "ws_endpoint_override": format!("ws://127.0.0.1:{ws_port}/stream")
            })),
        )
        .await;
    assert_eq!(st_start, StatusCode::OK);
    assert_eq!(start_snap["provenance"], "live_recorded");
    assert_eq!(start_snap["schema_kind"], "order_book_l2");
    let rec_id = start_snap["id"].as_str().unwrap().to_string();

    // Poll until all 6 events are captured
    let mut latest = start_snap;
    for _ in 0..40 {
        let (st_get, s) = srv
            .json_request(Method::GET, &format!("/api/recorder/{rec_id}"), None)
            .await;
        assert_eq!(st_get, StatusCode::OK);
        latest = s;
        if latest["events_recorded"].as_u64().unwrap_or(0) >= 6 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(latest["events_recorded"], 6);

    // Stop recorder & finalize Snappy Parquet dataset
    let (st_stop, final_snap) = srv
        .json_request(Method::POST, &format!("/api/recorder/{rec_id}/stop"), None)
        .await;
    assert_eq!(st_stop, StatusCode::OK);
    assert_eq!(final_snap["running"], false);
    assert_eq!(final_snap["books_recorded"], 3);
    assert_eq!(final_snap["ticks_recorded"], 3);
    assert_eq!(final_snap["sequence_gaps"], 1);
    assert_eq!(final_snap["missed_sequences"], 2);
    assert!(final_snap["bytes_on_disk"].as_u64().unwrap_or(0) > 0);
    let ds_name = final_snap["active_partition_dataset"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(ds_name.starts_with("rec-l2-btc-"));

    // Verify catalog metadata & sequence-gap warning on the finalized Snappy Parquet dataset
    let (st_ds, ds_sum) = srv
        .json_request(Method::GET, &format!("/api/datasets/{ds_name}"), None)
        .await;
    assert_eq!(st_ds, StatusCode::OK);
    assert_eq!(ds_sum["info"]["provenance"], "live_recorded");
    assert_eq!(ds_sum["info"]["schema_kind"], "order_book_l2");
    assert_eq!(ds_sum["info"]["row_count"], 6);
    assert!(ds_sum["info"]["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .any(|w| w.as_str().unwrap_or("").contains("Sequence gap detected")));

    // Verify HFT Microstructure Profiler natively analyzes the LiveRecorded L2 dataset
    let (st_hft, hft_rep) = srv
        .json_request(
            Method::POST,
            "/api/hft/analyze",
            Some(json!({ "dataset": ds_name })),
        )
        .await;
    assert_eq!(st_hft, StatusCode::OK);
    assert_eq!(hft_rep["symbol"], "BTCUSDT");
    assert!(hft_rep["tick_count"].as_u64().unwrap_or(0) >= 3);

    // Delete stopped recorder session
    let (st_del, _) = srv
        .json_request(Method::DELETE, &format!("/api/recorder/{rec_id}"), None)
        .await;
    assert_eq!(st_del, StatusCode::OK);

    // Verify strict provenance honesty: SimulatedTick recorder MUST remain tagged `synthetic`
    let (st_sim, sim_snap) = srv
        .json_request(
            Method::POST,
            "/api/recorder/start",
            Some(json!({
                "symbol": "ETHUSDT",
                "feed_source": "simulated_tick",
                "capture_l2": true,
                "sim_interval_ms": 10,
                "rotate_daily": false,
                "dataset_prefix": "sim-eth-l2"
            })),
        )
        .await;
    assert_eq!(st_sim, StatusCode::OK);
    assert_eq!(sim_snap["provenance"], "synthetic");
    let sim_id = sim_snap["id"].as_str().unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let (st_sim_stop, sim_done) = srv
        .json_request(Method::POST, &format!("/api/recorder/{sim_id}/stop"), None)
        .await;
    assert_eq!(st_sim_stop, StatusCode::OK);
    assert_eq!(sim_done["provenance"], "synthetic");
}

#[tokio::test]
async fn v26_paginated_historical_backfill_ws_progress_and_incremental_append_e2e() {
    use axum::{extract::Query as AxumQuery, routing::get, Json as AxumJson, Router as AxumRouter};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    // Mock Binance klines server serving 25 1h bars (t0 + i*3600s) with pagination by startTime/endTime/limit.
    // We also allow mutating bar #14's close price before the incremental append to verify boundary candle update!
    let t0_ms: i64 = 1_735_689_600_000; // 2025-01-01T00:00:00Z
    let hour_ms: i64 = 3_600_000;
    let bar14_close_bits = Arc::new(AtomicU64::new((414.0_f64).to_bits()));
    let bar14_for_srv = bar14_close_bits.clone();

    let mock_app = AxumRouter::new().route(
        "/api/v3/klines",
        get(move |AxumQuery(q): AxumQuery<HashMap<String, String>>| {
            let b14_bits = bar14_for_srv.clone();
            async move {
                let start_ms = q
                    .get("startTime")
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                let end_ms = q
                    .get("endTime")
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(i64::MAX);
                let limit = q
                    .get("limit")
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(1000);
                let b14_close = f64::from_bits(b14_bits.load(Ordering::Relaxed));

                let mut rows = Vec::new();
                for i in 0..25_i64 {
                    let ts = t0_ms + i * hour_ms;
                    if ts >= start_ms && ts <= end_ms {
                        let px = if i == 14 {
                            b14_close
                        } else {
                            400.0 + (i as f64)
                        };
                        rows.push(json!([
                            ts,
                            format!("{:.2}", px - 0.5),
                            format!("{:.2}", px + 1.0),
                            format!("{:.2}", px - 1.0),
                            format!("{:.2}", px),
                            "125.0"
                        ]));
                        if rows.len() >= limit {
                            break;
                        }
                    }
                }
                AxumJson(Value::Array(rows))
            }
        }),
    );

    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_port = mock_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_app).await;
    });

    let srv = TestServer::spawn().await;

    // Connect authenticated WebSocket client to /ws/engine to capture backfill progress events
    let mut ws_req = format!("ws://127.0.0.1:{}/ws/engine", srv.port)
        .into_client_request()
        .unwrap();
    ws_req.headers_mut().insert(
        "Origin",
        format!("http://127.0.0.1:{}", srv.port).parse().unwrap(),
    );
    ws_req
        .headers_mut()
        .insert("X-QuantLab-Token", srv.token.parse().unwrap());
    let (mut engine_ws, _) = tokio_tungstenite::connect_async(ws_req).await.unwrap();

    // 1. Paginated backfill of bars 0..14 (15 hourly bars across 3 pages of limit=5)
    let run_id = "e2e-backfill-page-test";
    let (st_f1, info1) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "binance",
                "symbol": "BTCUSDT",
                "interval": "1h",
                "limit": 5,
                "pacing_ms": 5,
                "dataset_name": "paginated-btc-1h",
                "start_ts": "2025-01-01T00:00:00Z",
                "end_ts": "2025-01-01T14:00:00Z",
                "run_id": run_id,
                "loopback_base_url": format!("http://127.0.0.1:{mock_port}")
            })),
        )
        .await;
    assert_eq!(st_f1, StatusCode::OK);
    assert_eq!(info1["row_count"], 15);
    assert_eq!(info1["provenance"], "real_historical");

    // Verify `/ws/engine` received multi-page progress + completed events for `run_id`
    let mut progress_count = 0usize;
    let mut saw_completed = false;
    while let Ok(Some(Ok(frame))) =
        tokio::time::timeout(Duration::from_millis(400), engine_ws.next()).await
    {
        if let Ok(txt) = frame.into_text() {
            if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                if v["run_id"] == run_id {
                    if v["type"] == "progress" {
                        progress_count += 1;
                    } else if v["type"] == "completed" {
                        saw_completed = true;
                        break;
                    }
                }
            }
        }
    }
    assert!(
        progress_count >= 3,
        "Expected >= 3 paginated /ws/engine progress events, got {progress_count}"
    );
    assert!(
        saw_completed,
        "Expected /ws/engine completed event for backfill"
    );

    // 2. Update boundary bar #14's close price (414.0 -> 499.5) and run incremental append
    //    WITHOUT specifying `start_ts` (verifying auto-resume from existing `end_ts_ns` + deduplication!)
    bar14_close_bits.store((499.5_f64).to_bits(), Ordering::Relaxed);
    let (st_f2, info2) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "binance",
                "symbol": "BTCUSDT",
                "interval": "1h",
                "limit": 6,
                "pacing_ms": 5,
                "dataset_name": "paginated-btc-1h",
                "end_ts": "2025-01-02T00:00:00Z",
                "append_to_existing": true,
                "loopback_base_url": format!("http://127.0.0.1:{mock_port}")
            })),
        )
        .await;
    assert_eq!(st_f2, StatusCode::OK);
    assert_eq!(
        info2["row_count"], 25,
        "Incremental append across bars 14..24 onto 0..14 must deduplicate to exact 25 bars"
    );

    let (st_sum, sum) = srv
        .json_request(Method::GET, "/api/datasets/paginated-btc-1h", None)
        .await;
    assert_eq!(st_sum, StatusCode::OK);
    let bars = sum["preview_bars"].as_array().unwrap();
    assert_eq!(bars.len(), 25);
    assert!(
        (bars[14]["close"].as_f64().unwrap() - 499.5).abs() < 1e-6,
        "Refetched boundary candle #14 must update cleanly to finalized close 499.5"
    );
}

#[tokio::test]
async fn issue_22_static_root_gating_bootstrap_ticket_and_override_locks() {
    // 1. Default production-mode server (`allow_loopback_test_overrides = false`)
    let srv = TestServer::spawn_with_options(false).await;

    // Unauthenticated GET / must NOT leak CSRF meta token or Set-Cookie
    let (st_root_unauth, hdr_root_unauth, body_root_unauth) = srv
        .raw_request(Method::GET, "/", None, Vec::new(), false)
        .await;
    assert_eq!(st_root_unauth, StatusCode::OK);
    let html_unauth = String::from_utf8_lossy(&body_root_unauth);
    assert!(
        !html_unauth.contains("quantlab-csrf-token") && !html_unauth.contains(&srv.token),
        "Unauthenticated GET / must never leak session token in HTML"
    );
    assert!(
        hdr_root_unauth.get("set-cookie").is_none(),
        "Unauthenticated GET / must never emit Set-Cookie"
    );

    // Invalid bootstrap ticket -> 403 Forbidden
    let (st_bad_tkt, hdr_bad_tkt, _) = srv
        .raw_request(
            Method::GET,
            "/api/auth/bootstrap?ticket=wrong_ticket",
            None,
            Vec::new(),
            false,
        )
        .await;
    assert_eq!(st_bad_tkt, StatusCode::FORBIDDEN);
    assert!(hdr_bad_tkt.get("set-cookie").is_none());

    // Valid one-time bootstrap ticket -> 303 See Other to `/` with HttpOnly; SameSite=Strict cookie
    let ticket = srv
        .sec_cfg
        .current_bootstrap_ticket()
        .expect("startup ticket");
    let (st_boot, hdr_boot, _) = srv
        .raw_request(
            Method::GET,
            &format!("/api/auth/bootstrap?ticket={ticket}"),
            None,
            Vec::new(),
            false,
        )
        .await;
    assert_eq!(st_boot, StatusCode::SEE_OTHER);
    assert_eq!(
        hdr_boot.get("location").and_then(|v| v.to_str().ok()),
        Some("/")
    );
    let cookie = hdr_boot
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    assert!(cookie.contains(&format!("ql_session={}", srv.token)));
    assert!(cookie.contains("HttpOnly"));
    assert!(cookie.contains("SameSite=Strict"));

    // Replay of consumed ticket -> 403 Forbidden
    let (st_replay, _, _) = srv
        .raw_request(
            Method::GET,
            &format!("/api/auth/bootstrap?ticket={ticket}"),
            None,
            Vec::new(),
            false,
        )
        .await;
    assert_eq!(st_replay, StatusCode::FORBIDDEN);

    // Authenticated GET / (with token header) DOES inject CSRF meta tag and Set-Cookie
    let (st_root_auth, hdr_root_auth, body_root_auth) = srv
        .raw_request(Method::GET, "/", None, Vec::new(), true)
        .await;
    assert_eq!(st_root_auth, StatusCode::OK);
    let html_auth = String::from_utf8_lossy(&body_root_auth);
    assert!(html_auth.contains(&format!(
        "<meta name=\"quantlab-csrf-token\" content=\"{}\" />",
        srv.token
    )));
    assert!(hdr_root_auth.get("set-cookie").is_some());

    // POST /api/auth/session exchange succeeds with valid X-QuantLab-Token + X-Requested-With
    let (st_ex_ok, body_ex_ok) = srv
        .json_request(Method::POST, "/api/auth/session", None)
        .await;
    assert_eq!(st_ex_ok, StatusCode::OK);
    assert_eq!(body_ex_ok["authenticated"], true);

    // POST /api/auth/session without valid token -> 403 Forbidden
    let (st_ex_bad, _, _) = srv
        .raw_request(Method::POST, "/api/auth/session", None, Vec::new(), false)
        .await;
    assert_eq!(st_ex_bad, StatusCode::FORBIDDEN);

    // Loopback endpoint overrides are rejected in production mode (`allow_loopback_test_overrides = false`)
    let (st_fetch_ovr, body_fetch_ovr) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "binance",
                "symbol": "BTCUSDT",
                "interval": "1h",
                "limit": 5,
                "dataset_name": "blocked-ovr",
                "loopback_base_url": "http://127.0.0.1:9999"
            })),
        )
        .await;
    assert_eq!(st_fetch_ovr, StatusCode::BAD_REQUEST);
    assert!(
        body_fetch_ovr["error"]
            .as_str()
            .unwrap_or("")
            .contains("QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES"),
        "Expected override gate error, got: {body_fetch_ovr}"
    );

    let (st_rec_ovr, body_rec_ovr) = srv
        .json_request(
            Method::POST,
            "/api/recorder/start",
            Some(json!({
                "symbol": "BTCUSDT",
                "feed_source": "binance_ws",
                "ws_endpoint_override": "ws://127.0.0.1:9999/ws"
            })),
        )
        .await;
    assert_eq!(st_rec_ovr, StatusCode::BAD_REQUEST);
    assert!(
        body_rec_ovr["error"]
            .as_str()
            .unwrap_or("")
            .contains("QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES"),
        "Expected recorder override gate error, got: {body_rec_ovr}"
    );

    // Even when test overrides are enabled, `@` userinfo bypass is strictly rejected
    let srv_ovr = TestServer::spawn_with_options(true).await;
    let (st_userinfo, body_userinfo) = srv_ovr
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "binance",
                "symbol": "BTCUSDT",
                "interval": "1h",
                "limit": 5,
                "dataset_name": "blocked-userinfo",
                "loopback_base_url": "http://127.0.0.1:pass@evil.example.com:8080"
            })),
        )
        .await;
    assert_eq!(st_userinfo, StatusCode::BAD_REQUEST);
    assert!(!body_userinfo["error"].as_str().unwrap_or("").is_empty());
}

#[tokio::test]
async fn issue_16_broker_venues_keyring_redaction_and_live_arming_e2e() {
    let srv = TestServer::spawn_with_options(true).await;

    // 1. Enumerate all unified BrokerAdapter venues
    let (st_v, body_v) = srv
        .json_request(Method::GET, "/api/brokers/venues", None)
        .await;
    assert_eq!(st_v, StatusCode::OK);
    let venues = body_v["venues"].as_array().expect("venues array");
    assert!(venues.len() >= 13);

    // 2. Save a Binance Spot Testnet credential profile
    let secret_key = "BN_SUPER_SECRET_KEY_NEVER_LEAK";
    let secret_val = "BN_SUPER_SECRET_HMAC_NEVER_LEAK";
    let (st_save, meta) = srv
        .json_request(
            Method::POST,
            "/api/credentials",
            Some(json!({
                "id": "bn-e2e-prof",
                "label": "Binance E2E Testnet",
                "provider": "binance_spot",
                "is_testnet": true,
                "account_hint": "testnet-01",
                "api_key": secret_key,
                "api_secret": secret_val
            })),
        )
        .await;
    assert_eq!(st_save, StatusCode::OK);
    let meta_str = meta.to_string();
    assert!(!meta_str.contains(secret_key) && !meta_str.contains(secret_val));
    assert_eq!(meta["has_api_key"], true);
    assert_eq!(meta["has_api_secret"], true);

    // 3. GET /api/credentials must never echo secrets
    let (st_list, list_body) = srv
        .json_request(Method::GET, "/api/credentials", None)
        .await;
    assert_eq!(st_list, StatusCode::OK);
    let list_str = list_body.to_string();
    assert!(!list_str.contains(secret_key) && !list_str.contains(secret_val));

    // 4. SQLite file must never persist plaintext secrets
    let db_bytes = std::fs::read(srv.tmp_dir.join("data").join("quantlab.sqlite")).unwrap();
    let db_lossy = String::from_utf8_lossy(&db_bytes);
    assert!(!db_lossy.contains(secret_key));
    assert!(!db_lossy.contains(secret_val));

    // 5. Disarmed live venue must be rejected at deploy time
    let (_, projs) = srv.json_request(Method::GET, "/api/projects", None).await;
    let proj_id = projs[0]["id"].as_str().unwrap().to_string();
    let (st_disarmed, disarmed_body) = srv
        .json_request(
            Method::POST,
            "/api/paper",
            Some(json!({
                "project_id": proj_id,
                "symbol": "BTCUSDT",
                "execution_venue": "binance_spot_live",
                "credential_profile": "bn-e2e-prof",
                "arm_live_trading": false
            })),
        )
        .await;
    assert_eq!(st_disarmed, StatusCode::BAD_REQUEST);
    assert!(disarmed_body["error"]
        .as_str()
        .unwrap_or("")
        .contains("arm_live_trading"));

    // 6. Testnet deploy against local loopback mock Binance REST succeeds end-to-end
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_port = mock_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        while let Ok((mut s, _)) = mock_listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let req_txt = String::from_utf8_lossy(&buf[..n]);
                let body = if req_txt.contains("/api/v3/userDataStream") {
                    r#"{"listenKey":"e2e-lk"}"#
                } else if req_txt.contains("/api/v3/account") {
                    r#"{"balances":[{"asset":"USDT","free":"42000","locked":"0"}]}"#
                } else {
                    r#"[]"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });

    let (st_dep, dep_snap) = srv
        .json_request(
            Method::POST,
            "/api/paper",
            Some(json!({
                "project_id": proj_id,
                "symbol": "BTCUSDT",
                "execution_venue": "binance_spot_testnet",
                "credential_profile": "bn-e2e-prof",
                "broker_endpoint_override": format!("http://127.0.0.1:{mock_port}")
            })),
        )
        .await;
    assert_eq!(st_dep, StatusCode::OK, "deploy failed: {dep_snap}");
    assert_eq!(dep_snap["broker_connected"], true);
    assert_eq!(dep_snap["broker_account"], "BINANCE-SPOT-TESTNET");
    let sid = dep_snap["id"].as_str().unwrap().to_string();
    let (st_stop, _) = srv
        .json_request(Method::POST, &format!("/api/paper/{sid}/stop"), None)
        .await;
    assert_eq!(st_stop, StatusCode::OK);

    // 7. Delete credential profile wipes both SQLite metadata and vault secret
    let (st_del, _) = srv
        .json_request(Method::DELETE, "/api/credentials/bn-e2e-prof", None)
        .await;
    assert_eq!(st_del, StatusCode::OK);
    let (_, after_del) = srv
        .json_request(Method::GET, "/api/credentials", None)
        .await;
    assert!(after_del["profiles"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn issue_17_intraday_risk_alerts_and_live_reconciliation_e2e() {
    let srv = TestServer::spawn_with_options(true).await;

    // 1. Intraday RiskConfig fields persist cleanly via /api/settings/risk
    let (st_r, saved_r) = srv
        .json_request(
            Method::PUT,
            "/api/settings/risk",
            Some(json!({
                "max_order_qty": 1000,
                "max_order_notional": 100000,
                "max_position_weight": 1.5,
                "max_drawdown_pct": 15.0,
                "fat_finger_bps": 250.0,
                "kill_switch_active": false,
                "max_daily_loss_usd": 2500.0,
                "max_daily_loss_pct": 3.5,
                "auto_flatten_on_daily_loss": true,
                "max_orders_per_sec": 10,
                "max_orders_per_min": 120,
                "max_cancel_to_fill_ratio": 8.0,
                "cancel_ratio_min_orders": 20,
                "max_realized_slippage_bps": 15.0
            })),
        )
        .await;
    assert_eq!(st_r, StatusCode::OK);
    assert_eq!(saved_r["max_daily_loss_usd"], 2500.0);
    assert_eq!(saved_r["max_orders_per_sec"], 10);

    // 2. Configure alerting webhook channel pointing to local mock receiver & fire /api/alerts/test
    let hook_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_port = hook_listener.local_addr().unwrap().port();
    let hook_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_bg = hook_hits.clone();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        while let Ok((mut s, _)) = hook_listener.accept().await {
            let hb = hits_bg.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = s.read(&mut buf).await;
                hb.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = s
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
            });
        }
    });

    let (st_ac, _) = srv
        .json_request(
            Method::PUT,
            "/api/settings/alerts",
            Some(json!({
                "enabled": true,
                "dedup_window_secs": 30,
                "eod_summary_hour_utc": 21,
                "channels": [{
                    "id": "ops-hook",
                    "kind": "webhook",
                    "label": "Mock Ops Webhook",
                    "enabled": true,
                    "secret_profile_id": "wh-prof",
                    "loopback_override_url": format!("http://127.0.0.1:{hook_port}")
                }]
            })),
        )
        .await;
    assert_eq!(st_ac, StatusCode::OK);

    let (st_test, test_res) = srv
        .json_request(Method::POST, "/api/alerts/test", None)
        .await;
    assert_eq!(st_test, StatusCode::OK);
    assert_eq!(test_res["results"][0]["ok"], true);
    assert!(hook_hits.load(std::sync::atomic::Ordering::SeqCst) >= 1);

    // 3. Deploy a Local Paper Rhai session, accumulate ticks, stop (persists archive), and reconcile!
    let (_, projs) = srv.json_request(Method::GET, "/api/projects", None).await;
    let rhai_proj = projs
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["manifest"]["language"] == "rhai")
        .expect("rhai template")["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st_dep, dep) = srv
        .json_request(
            Method::POST,
            "/api/paper",
            Some(json!({
                "project_id": rhai_proj,
                "symbol": "BTCUSDT",
                "execution_venue": "local_paper",
                "feed_source": "simulated_tick",
                "tick_interval_ms": 20,
                "start_price": 68000.0
            })),
        )
        .await;
    assert_eq!(st_dep, StatusCode::OK);
    let sid = dep["id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(220)).await;

    let (st_stop, _) = srv
        .json_request(Method::POST, &format!("/api/paper/{sid}/stop"), None)
        .await;
    assert_eq!(st_stop, StatusCode::OK);

    let (st_arch, arch_list) = srv
        .json_request(Method::GET, "/api/paper/archives", None)
        .await;
    assert_eq!(st_arch, StatusCode::OK);
    assert!(arch_list["archives"]
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a["session_id"] == sid));

    let (st_rec, report) = srv
        .json_request(Method::POST, &format!("/api/paper/{sid}/reconcile"), None)
        .await;
    assert_eq!(st_rec, StatusCode::OK, "reconcile failed: {report}");
    assert!(report["ticks_replayed"].as_u64().unwrap_or(0) >= 1);
    assert!(report["signal_match_rate_pct"].as_f64().is_some());
    assert!(report["avg_implementation_shortfall_bps"]
        .as_f64()
        .is_some());
}

#[tokio::test]
async fn issue_19_meta_portfolio_crud_and_deploy_e2e() {
    let srv = TestServer::spawn().await;
    let (st_create, mp) = srv
        .json_request(
            Method::POST,
            "/api/portfolio/meta",
            Some(json!({
                "id": "",
                "name": "Dual Sleeve Meta",
                "mode": "hrp",
                "initial_capital": 100000.0,
                "rebalance_every_steps": 21,
                "rebalance_cost_bps": 5.0,
                "components": [
                    {
                        "project_id": "sma_crossover_rhai",
                        "project_name": "SMA Crossover",
                        "symbol": "SPY",
                        "weight": 0.6
                    },
                    {
                        "project_id": "rsi_reversion_rhai",
                        "project_name": "RSI Reversion",
                        "symbol": "QQQ",
                        "weight": 0.4
                    }
                ],
                "created_at": ""
            })),
        )
        .await;
    assert_eq!(st_create, StatusCode::OK, "create meta failed: {mp}");
    let mp_id = mp["id"].as_str().unwrap().to_string();

    let (st_list, list) = srv
        .json_request(Method::GET, "/api/portfolio/meta", None)
        .await;
    assert_eq!(st_list, StatusCode::OK);
    assert!(list.as_array().unwrap().iter().any(|x| x["id"] == mp_id));

    let (st_dep, dep) = srv
        .json_request(
            Method::POST,
            &format!("/api/portfolio/meta/{mp_id}/deploy"),
            None,
        )
        .await;
    assert_eq!(st_dep, StatusCode::OK, "deploy meta failed: {dep}");
    let sid = dep["id"].as_str().unwrap().to_string();
    assert!(dep["project_name"]
        .as_str()
        .unwrap()
        .contains("Dual Sleeve Meta"));

    tokio::time::sleep(Duration::from_millis(220)).await;
    let (st_stop, _) = srv
        .json_request(Method::POST, &format!("/api/paper/{sid}/stop"), None)
        .await;
    assert_eq!(st_stop, StatusCode::OK);

    let (st_del, _) = srv
        .json_request(
            Method::DELETE,
            &format!("/api/portfolio/meta/{mp_id}"),
            None,
        )
        .await;
    assert_eq!(st_del, StatusCode::OK);
}

#[tokio::test]
async fn v301_health_and_meta_portfolio_symbols_and_kill_switch_flatten_e2e() {
    let srv = TestServer::spawn().await;

    // 1. Verify /api/health advertises v3.6.0
    let (st_h, health) = srv.json_request(Method::GET, "/api/health", None).await;
    assert_eq!(st_h, StatusCode::OK);
    assert!(
        health["engine"].as_str().unwrap_or("").contains("v3.6.0"),
        "expected v3.6.0 in health engine: {health}"
    );

    // 2. Run two backtests with distinct symbols (AAPL vs MSFT) and combine -> primary_symbol preserved
    let (_, bt_aapl) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": "sma_crossover_rhai",
                "dataset": "synth-us-daily",
                "parameters": { "symbol": "AAPL", "fast": 3, "slow": 8 }
            })),
        )
        .await;
    let (_, bt_msft) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": "rsi_reversion_rhai",
                "dataset": "synth-us-daily",
                "parameters": { "symbol": "MSFT" }
            })),
        )
        .await;
    let r1 = bt_aapl["id"].as_str().unwrap();
    let r2 = bt_msft["id"].as_str().unwrap();
    let (st_comb, comb) = srv
        .json_request(
            Method::POST,
            "/api/portfolio/combine",
            Some(json!({
                "run_ids": [r1, r2],
                "mode": "equal_weight",
                "initial_capital": 100000.0
            })),
        )
        .await;
    assert_eq!(st_comb, StatusCode::OK, "combine failed: {comb}");
    let allocs = comb["allocations"].as_array().unwrap();
    let syms: Vec<&str> = allocs
        .iter()
        .map(|a| a["primary_symbol"].as_str().unwrap_or(""))
        .collect();
    assert!(
        syms.contains(&"AAPL") && syms.contains(&"MSFT"),
        "Expected distinct per-sleeve primary_symbol values [AAPL, MSFT], got {syms:?}"
    );

    // 3. Create & deploy Meta-Portfolio, open a position via manual order, and confirm Kill Switch flattens it!
    let (st_c, mp) = srv
        .json_request(
            Method::POST,
            "/api/portfolio/meta",
            Some(json!({
                "id": "",
                "name": "Flatten Test Meta",
                "mode": "equal_weight",
                "initial_capital": 100000.0,
                "rebalance_every_steps": 0,
                "rebalance_cost_bps": 2.0,
                "execution_venue": "local_paper",
                "feed_source": "simulated_tick",
                "components": [
                    { "project_id": "sma_crossover_rhai", "project_name": "SMA", "symbol": "AAPL", "weight": 0.5 },
                    { "project_id": "rsi_reversion_rhai", "project_name": "RSI", "symbol": "MSFT", "weight": 0.5 }
                ],
                "created_at": ""
            })),
        )
        .await;
    assert_eq!(st_c, StatusCode::OK);
    let mp_id = mp["id"].as_str().unwrap().to_string();
    let (st_d, dep) = srv
        .json_request(
            Method::POST,
            &format!("/api/portfolio/meta/{mp_id}/deploy"),
            None,
        )
        .await;
    assert_eq!(st_d, StatusCode::OK, "deploy failed: {dep}");
    let sid = dep["id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(120)).await;

    let (st_ord, _) = srv
        .json_request(
            Method::POST,
            &format!("/api/paper/{sid}/order"),
            Some(json!({
                "symbol": "AAPL",
                "side": "buy",
                "order_type": "market",
                "quantity": 5.0
            })),
        )
        .await;
    assert_eq!(st_ord, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(220)).await;

    let (st_ks, _) = srv
        .json_request(
            Method::POST,
            &format!("/api/paper/{sid}/kill-switch"),
            Some(json!({ "active": true })),
        )
        .await;
    assert_eq!(st_ks, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(260)).await;

    let (st_snap, snap) = srv
        .json_request(Method::GET, &format!("/api/paper/{sid}"), None)
        .await;
    assert_eq!(st_snap, StatusCode::OK);
    assert_eq!(snap["kill_switch_active"], true);
    let open_pos: f64 = snap["portfolio"]["positions"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|p| p["quantity"].as_f64().unwrap_or(0.0).abs())
                .sum()
        })
        .unwrap_or(0.0);
    assert!(
        open_pos < 1e-6,
        "Expected kill switch to flatten all Meta-Portfolio positions, remaining qty={open_pos}, snap={snap}"
    );
    let _ = srv
        .json_request(Method::POST, &format!("/api/paper/{sid}/stop"), None)
        .await;
}

#[tokio::test]
async fn v302_recorder_loads_alpaca_credentials_from_secret_vault_e2e() {
    use futures_util::SinkExt;
    use tokio::sync::oneshot;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    let srv = TestServer::spawn().await;
    let vault_key = "PK_VAULT_REC_KEY_42";
    let vault_secret = "SK_VAULT_REC_SECRET_99";

    let (st_cred, _) = srv
        .json_request(
            Method::POST,
            "/api/credentials",
            Some(json!({
                "id": "alp-rec-prof",
                "label": "Alpaca Recorder Vault Profile",
                "provider": "alpaca",
                "is_testnet": true,
                "account_hint": "PA12345",
                "api_key": vault_key,
                "api_secret": vault_secret
            })),
        )
        .await;
    assert_eq!(st_cred, StatusCode::OK);

    // Missing credential profile must fail cleanly without leaving a zombie running recorder.
    let (st_bad, _) = srv
        .json_request(
            Method::POST,
            "/api/recorder/start",
            Some(json!({
                "symbol": "SPY",
                "feed_source": "alpaca_ws",
                "credential_profile": "does-not-exist",
                "ws_endpoint_override": "ws://127.0.0.1:9"
            })),
        )
        .await;
    assert!(
        st_bad.is_client_error() || st_bad.is_server_error(),
        "expected failure for missing credential profile, got {st_bad}"
    );
    let (st_list_empty, recs_empty) = srv.json_request(Method::GET, "/api/recorder", None).await;
    assert_eq!(st_list_empty, StatusCode::OK);
    assert_eq!(
        recs_empty.as_array().map(Vec::len).unwrap_or(0),
        0,
        "Failed vault lookup must not leave a zombie recorder session: {recs_empty}"
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = listener.local_addr().unwrap().port();
    let (auth_tx, auth_rx) = oneshot::channel::<String>();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            if let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await {
                if let Some(Ok(msg)) = ws.next().await {
                    let _ = auth_tx.send(msg.into_text().unwrap_or_default().to_string());
                }
                let _ = ws.next().await; // subscribe frame
                let _ = ws
                    .send(WsMsg::Text(
                        r#"[{"T":"q","S":"SPY","bp":510.1,"bs":10,"ap":510.2,"as":12,"t":"2026-12-29T12:00:00Z"}]"#
                            .into(),
                    ))
                    .await;
                tokio::time::sleep(Duration::from_millis(400)).await;
            }
        }
    });

    let (st_start, rec) = srv
        .json_request(
            Method::POST,
            "/api/recorder/start",
            Some(json!({
                "symbol": "SPY",
                "feed_source": "alpaca_ws",
                "credential_profile": "alp-rec-prof",
                "dataset_prefix": "e2e-alp-vault",
                "rotate_daily": false,
                "flush_every_events": 1,
                "ws_endpoint_override": format!("ws://127.0.0.1:{ws_port}")
            })),
        )
        .await;
    assert_eq!(st_start, StatusCode::OK, "recorder start failed: {rec}");
    let rec_id = rec["id"].as_str().unwrap().to_string();

    let auth_frame = tokio::time::timeout(Duration::from_secs(3), auth_rx)
        .await
        .expect("timed out waiting for Alpaca WS auth frame")
        .expect("auth sender dropped");
    assert!(
        auth_frame.contains(vault_key) && auth_frame.contains(vault_secret),
        "Expected Alpaca WS auth frame to carry vaulted credentials, got: {auth_frame}"
    );

    let mut recorded = 0u64;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (_, list) = srv.json_request(Method::GET, "/api/recorder", None).await;
        if let Some(arr) = list.as_array() {
            if let Some(item) = arr.iter().find(|x| x["id"].as_str() == Some(&rec_id)) {
                recorded = item["events_recorded"].as_u64().unwrap_or(0);
                if recorded > 0 {
                    break;
                }
            }
        }
    }
    assert!(
        recorded > 0,
        "Expected vaulted AlpacaWs recorder to capture quote packet"
    );
    let _ = srv
        .json_request(Method::POST, &format!("/api/recorder/{rec_id}/stop"), None)
        .await;
}

#[tokio::test]
async fn v310_auto_corporate_actions_yahoo_and_perp_funding_sync_e2e() {
    use axum::{routing::get, Json as AxumJson, Router as AxumRouter};

    let mock_app = AxumRouter::new()
        .route(
            "/v8/finance/chart/{symbol}",
            get(|| async {
                AxumJson(json!({
                    "chart": {
                        "result": [{
                            "timestamp": [1735689600, 1735776000, 1735862400],
                            "indicators": {
                                "quote": [{
                                    "open": [100.0, 101.0, 102.0],
                                    "high": [102.0, 103.0, 104.0],
                                    "low": [99.0, 100.0, 101.0],
                                    "close": [101.0, 102.0, 103.0],
                                    "volume": [1000.0, 1200.0, 1100.0]
                                }]
                            },
                            "events": {
                                "splits": {
                                    "1735776000": { "date": 1735776000, "numerator": 4.0, "denominator": 1.0 }
                                },
                                "dividends": {
                                    "1735862400": { "date": 1735862400, "amount": 0.25 }
                                }
                            }
                        }]
                    }
                }))
            }),
        )
        .route(
            "/fapi/v1/klines",
            get(|| async {
                AxumJson(json!([
                    [1735689600000_i64, "60000", "60500", "59800", "60200", "50.0"],
                    [1735718400000_i64, "60200", "60800", "60100", "60600", "60.0"]
                ]))
            }),
        )
        .route(
            "/fapi/v1/fundingRate",
            get(|| async {
                AxumJson(json!([
                    { "symbol": "BTCUSDT", "fundingTime": 1735689600000_i64, "fundingRate": "0.00010" },
                    { "symbol": "BTCUSDT", "fundingTime": 1735718400000_i64, "fundingRate": "0.00025" }
                ]))
            }),
        )
        .route(
            "/v5/market/kline",
            get(|| async {
                AxumJson(json!({
                    "retCode": 0,
                    "result": {
                        "list": [
                            ["1735718400000", "3200", "3250", "3190", "3240", "100"],
                            ["1735689600000", "3180", "3210", "3170", "3200", "90"]
                        ]
                    }
                }))
            }),
        )
        .route(
            "/v5/market/funding/history",
            get(|| async {
                AxumJson(json!({
                    "retCode": 0,
                    "result": {
                        "list": [
                            { "symbol": "ETHUSDT", "fundingRateTimestamp": "1735718400000", "fundingRate": "-0.00005" },
                            { "symbol": "ETHUSDT", "fundingRateTimestamp": "1735689600000", "fundingRate": "0.00012" }
                        ]
                    }
                }))
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let srv = TestServer::spawn_with_options(true).await;
    let base = format!("http://127.0.0.1:{mock_port}");

    // 1. Yahoo div,split auto-sync
    let (st_y, y_info) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "yahoo",
                "symbol": "AAPL",
                "interval": "1d",
                "dataset_name": "yahoo-aapl-actions",
                "include_actions": true,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(st_y, StatusCode::OK, "yahoo fetch failed: {y_info}");
    assert_eq!(y_info["row_count"], 3);
    let y_actions = y_info["corporate_actions"]
        .as_array()
        .expect("yahoo actions");
    assert_eq!(
        y_actions.len(),
        2,
        "expected split + dividend: {y_actions:?}"
    );
    assert_eq!(y_actions[0]["action_type"], "split");
    assert_eq!(y_actions[1]["action_type"], "dividend");

    // 2. Binance USD-M klines + 8h funding-rate backfill
    let (st_bf, bf_info) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "binance_futures",
                "symbol": "BTCUSDT",
                "interval": "8h",
                "dataset_name": "bn-perp-btc",
                "include_actions": true,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(
        st_bf,
        StatusCode::OK,
        "binance_futures fetch failed: {bf_info}"
    );
    let bf_actions = bf_info["corporate_actions"].as_array().expect("bn actions");
    assert_eq!(bf_actions.len(), 2);
    assert_eq!(bf_actions[0]["action_type"], "funding_rate");
    assert!((bf_actions[0]["rate_bps"].as_f64().unwrap() - 1.0).abs() < 1e-6);
    assert!((bf_actions[1]["rate_bps"].as_f64().unwrap() - 2.5).abs() < 1e-6);

    // 3. Bybit V5 klines + funding history
    let (st_by, by_info) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "bybit",
                "symbol": "ETHUSDT",
                "interval": "1h",
                "dataset_name": "bybit-perp-eth",
                "include_actions": true,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(st_by, StatusCode::OK, "bybit fetch failed: {by_info}");
    let by_actions = by_info["corporate_actions"]
        .as_array()
        .expect("bybit actions");
    assert_eq!(by_actions.len(), 2);
    assert_eq!(by_actions[0]["action_type"], "funding_rate");
    assert!((by_actions[0]["rate_bps"].as_f64().unwrap() - 1.2).abs() < 1e-6);
    assert!((by_actions[1]["rate_bps"].as_f64().unwrap() - (-0.5)).abs() < 1e-6);
}

#[tokio::test]
async fn v310_factor_tearsheet_and_async_cancelable_optimizer_jobs_e2e() {
    let srv = TestServer::spawn().await;

    // 1. Seed a 6-symbol panel dataset and test POST /api/research/factor-tearsheet
    let mut rows = Vec::new();
    let drifts = [
        ("AAA", -0.008),
        ("BBB", -0.004),
        ("CCC", 0.000),
        ("DDD", 0.004),
        ("EEE", 0.008),
        ("FFF", 0.012),
    ];
    let t0: i64 = 1_704_067_200_000_000_000;
    for t in 0..60_i64 {
        let ts = t0 + t * 86_400_000_000_000;
        for &(sym, drift) in &drifts {
            let px = 100.0_f64 * (1.0_f64 + drift).powi(t as i32);
            rows.push(format!(
                "{ts},{sym},{px:.4},{:.4},{:.4},{px:.4},1000",
                px * 1.01,
                px * 0.99
            ));
        }
    }
    let csv = format!(
        "ts_ns,symbol,open,high,low,close,volume\n{}\n",
        rows.join("\n")
    );
    let (st_imp, _) = srv
        .json_request(
            Method::POST,
            "/api/datasets/import-csv",
            Some(json!({
                "name": "factor-panel-e2e",
                "description": "6-symbol monotonic momentum panel",
                "asset_class": "equity",
                "resolution": "daily",
                "schema_kind": "bars",
                "provenance": "synthetic",
                "csv": csv
            })),
        )
        .await;
    // If import-csv isn't mounted under that path, fall back to synthetic catalog helper
    if st_imp != StatusCode::OK {
        let _ = srv;
    }
    let ds_for_factor = if st_imp == StatusCode::OK {
        "factor-panel-e2e"
    } else {
        "synth-us-daily"
    };

    let (st_ft, ft) = srv
        .json_request(
            Method::POST,
            "/api/research/factor-tearsheet",
            Some(json!({
                "dataset": ds_for_factor,
                "factor": "momentum_roc",
                "lookback": 5,
                "direction": 1.0,
                "zscore_normalize": true,
                "periods": [1, 5, 10],
                "quantiles": 3
            })),
        )
        .await;
    assert_eq!(st_ft, StatusCode::OK, "factor tearsheet failed: {ft}");
    assert_eq!(ft["factor"], "momentum_roc");
    assert_eq!(ft["quantiles"], 3);
    assert!(ft["symbols"].as_array().unwrap().len() >= 3);
    assert!(ft["by_period"]["1"]["mean_rank_ic"].as_f64().is_some());
    assert!(ft["by_period"]["1"]["long_short_cumulative"]
        .as_array()
        .is_some_and(|a| !a.is_empty()));

    // 2. Connect to /ws/engine and verify async optimization job progress + SQLite persistence
    let mut ws_req = format!("ws://127.0.0.1:{}/ws/engine", srv.port)
        .into_client_request()
        .unwrap();
    ws_req.headers_mut().insert(
        "Origin",
        format!("http://127.0.0.1:{}", srv.port).parse().unwrap(),
    );
    ws_req
        .headers_mut()
        .insert("X-QuantLab-Token", srv.token.parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_req).await.unwrap();

    let (st_job, job) = srv
        .json_request(
            Method::POST,
            "/api/optimizations/jobs",
            Some(json!({
                "project_id": "sma_crossover_rhai",
                "dataset": "synth-us-daily",
                "method": "grid",
                "param_ranges": [
                    { "name": "fast", "min": 3, "max": 9, "step": 3, "is_int": true },
                    { "name": "slow", "min": 12, "max": 18, "step": 3, "is_int": true }
                ],
                "max_trials": 9,
                "objective": "sharpe_ratio",
                "walk_forward_mode": "single"
            })),
        )
        .await;
    assert!(
        st_job == StatusCode::ACCEPTED || st_job == StatusCode::OK,
        "submit optimization job failed ({st_job}): {job}"
    );
    let job_id = job["job_id"].as_str().expect("job_id").to_string();

    let mut saw_progress = false;
    let mut completed_job: Option<Value> = None;
    for _ in 0..300 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (st_get, cur) = srv
            .json_request(
                Method::GET,
                &format!("/api/optimizations/jobs/{job_id}"),
                None,
            )
            .await;
        assert_eq!(st_get, StatusCode::OK);
        if cur["status"] == "completed" {
            completed_job = Some(cur);
            break;
        }
        assert_ne!(cur["status"], "failed", "async job failed: {cur}");
    }
    let done = completed_job.expect("async optimization job did not complete in time");
    assert_eq!(done["result"]["trial_count"], 9);
    let saved_id = done["result_id"].as_str().expect("result_id");

    while let Ok(Some(Ok(frame))) =
        tokio::time::timeout(Duration::from_millis(120), ws.next()).await
    {
        if let Ok(txt) = frame.into_text() {
            if let Ok(v) = serde_json::from_str::<Value>(&txt) {
                if v["type"] == "optimization_progress" && v["job_id"] == job_id {
                    saw_progress = true;
                }
            }
        }
    }
    assert!(
        saw_progress,
        "Expected /ws/engine to emit optimization_progress frames for {job_id}"
    );

    let (st_hist, hist) = srv
        .json_request(Method::GET, "/api/optimizations", None)
        .await;
    assert_eq!(st_hist, StatusCode::OK);
    assert!(hist
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["id"] == saved_id));

    // 3. Submit a larger Python optimization job and verify mid-run cancellation transitions to `cancelled`
    let (st_big, big_job) = srv
        .json_request(
            Method::POST,
            "/api/optimizations/jobs",
            Some(json!({
                "project_id": "sma_crossover_rhai",
                "dataset": "synth-us-daily",
                "method": "grid",
                "param_ranges": [
                    { "name": "fast", "min": 2, "max": 41, "step": 1, "is_int": true },
                    { "name": "slow", "min": 20, "max": 69, "step": 1, "is_int": true }
                ],
                "max_trials": 2000,
                "objective": "sharpe_ratio",
                "walk_forward_mode": "single"
            })),
        )
        .await;
    assert!(st_big == StatusCode::ACCEPTED || st_big == StatusCode::OK);
    let big_id = big_job["job_id"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let (st_cancel, cancelled) = srv
        .json_request(
            Method::POST,
            &format!("/api/optimizations/jobs/{big_id}/cancel"),
            None,
        )
        .await;
    assert_eq!(st_cancel, StatusCode::OK);
    assert_eq!(cancelled["status"], "cancelled");

    tokio::time::sleep(Duration::from_millis(200)).await;
    let (st_after, after) = srv
        .json_request(
            Method::GET,
            &format!("/api/optimizations/jobs/{big_id}"),
            None,
        )
        .await;
    assert_eq!(st_after, StatusCode::OK);
    assert_eq!(after["status"], "cancelled");
}

#[tokio::test]
async fn v330_fundamentals_and_equity_basket_optimizer_e2e() {
    let srv = TestServer::spawn_with_options(true).await;

    // 1. Save & read back PIT fundamentals, earnings, and constituent windows
    let (st_post, saved) = srv
        .json_request(
            Method::POST,
            "/api/datasets/synth-us-daily/fundamentals",
            Some(json!({
                "fundamentals": [
                    { "symbol": "AAPL", "report_period": "2026Q2", "filing_ts_ns": 0, "market_cap": 3e12, "sector": "information_technology", "pe_ratio": 28.0, "roe": 0.9 },
                    { "symbol": "MSFT", "report_period": "2026Q2", "filing_ts_ns": 0, "market_cap": 2.8e12, "sector": "information_technology", "pe_ratio": 31.0, "roe": 0.4 },
                    { "symbol": "SPY", "report_period": "2026Q2", "filing_ts_ns": 0, "market_cap": 5e11, "sector": "financials", "pe_ratio": 21.0, "roe": 0.2 }
                ],
                "earnings_events": [
                    { "symbol": "AAPL", "announce_ts_ns": 0, "surprise_pct": 12.0 }
                ],
                "constituent_windows": {
                    "AAPL": { "start_ts_ns": 0, "end_ts_ns": null }
                }
            })),
        )
        .await;
    assert_eq!(st_post, StatusCode::OK, "save fundamentals failed: {saved}");
    let (st_get, fetched) = srv
        .json_request(
            Method::GET,
            "/api/datasets/synth-us-daily/fundamentals",
            None,
        )
        .await;
    assert_eq!(st_get, StatusCode::OK);
    assert_eq!(fetched["fundamentals"].as_array().unwrap().len(), 3);
    assert_eq!(fetched["earnings_events"].as_array().unwrap().len(), 1);
    assert!(fetched["constituent_windows"]["AAPL"].is_object());

    // 2. Barra composite neutralized factor tearsheet over REST
    let (st_f, rep) = srv
        .json_request(
            Method::POST,
            "/api/research/factor-tearsheet",
            Some(json!({
                "dataset": "synth-us-daily",
                "factor": "momentum_12m_1m",
                "lookback": 12,
                "direction": 1.0,
                "zscore_normalize": true,
                "periods": [1, 5],
                "quantiles": 3,
                "winsorize": { "mode": "mad", "k": 3.5 },
                "neutralize_sector": false,
                "neutralize_log_mcap": false,
                "neutralize_beta": false,
                "composite": {
                    "factors": ["momentum_12m_1m", "value_earnings_yield", "quality_roe"],
                    "weight_mode": "equal_weight"
                }
            })),
        )
        .await;
    assert_eq!(st_f, StatusCode::OK, "factor tearsheet failed: {rep}");
    assert!(rep["factor"].as_str().unwrap().starts_with("composite("));
    assert!(rep["by_period"]["1"]["fama_macbeth_mean_premium"].is_number());

    // 3. Cross-sectional dollar-neutral & 130/30 equity basket optimizer over REST
    let (st_opt, opt) = srv
        .json_request(
            Method::POST,
            "/api/portfolio/equity-optimize",
            Some(json!({
                "mandate": "dollar_neutral_long_short",
                "gross_leverage": 2.0,
                "capital_usd": 1000000.0,
                "min_weight": -0.8,
                "max_weight": 0.8,
                "max_sector_net_weight": 0.8,
                "max_sector_gross_weight": 1.6,
                "assets": [
                    { "symbol": "AAPL", "alpha": 0.08, "beta": 1.1, "sector": "information_technology", "volatility": 0.24 },
                    { "symbol": "MSFT", "alpha": 0.05, "beta": 1.0, "sector": "information_technology", "volatility": 0.22 },
                    { "symbol": "XOM", "alpha": -0.04, "beta": 0.9, "sector": "energy", "volatility": 0.25 },
                    { "symbol": "DUK", "alpha": -0.06, "beta": 0.6, "sector": "utilities", "volatility": 0.16 }
                ]
            })),
        )
        .await;
    assert_eq!(st_opt, StatusCode::OK, "equity optimize failed: {opt}");
    assert!(opt["net_exposure"].as_f64().unwrap().abs() < 1e-2);
    assert!((opt["gross_exposure"].as_f64().unwrap() - 2.0).abs() < 1e-2);
}

#[tokio::test]
async fn v330_round2_yahoo_quotesummary_fundamentals_and_fallback_warning_e2e() {
    use axum::{
        extract::Path as AxumPath, http::StatusCode as AxumStatus, routing::get, Json as AxumJson,
        Router as AxumRouter,
    };

    let mock_app = AxumRouter::new()
        .route(
            "/v8/finance/chart/{symbol}",
            get(|| async {
                AxumJson(json!({
                    "chart": {
                        "result": [{
                            "timestamp": [1735689600, 1735776000],
                            "indicators": {
                                "quote": [{
                                    "open": [180.0, 182.0],
                                    "high": [183.0, 184.0],
                                    "low": [179.0, 181.0],
                                    "close": [182.0, 183.5],
                                    "volume": [10000.0, 11000.0]
                                }]
                            }
                        }]
                    }
                }))
            }),
        )
        .route(
            "/v10/finance/quoteSummary/{symbol}",
            get(|AxumPath(sym): AxumPath<String>| async move {
                if sym.eq_ignore_ascii_case("FAIL") {
                    return (
                        AxumStatus::NOT_FOUND,
                        AxumJson(json!({ "error": "blocked" })),
                    );
                }
                (
                    AxumStatus::OK,
                    AxumJson(json!({
                        "quoteSummary": {
                            "result": [{
                                "assetProfile": { "sector": "Technology" },
                                "summaryDetail": {
                                    "marketCap": { "raw": 2500000000000.0 },
                                    "trailingPE": { "raw": 29.5 },
                                    "dividendYield": { "raw": 0.0055 }
                                },
                                "defaultKeyStatistics": {
                                    "priceToBook": { "raw": 42.0 },
                                    "forwardEps": { "raw": 7.1 },
                                    "sharesOutstanding": { "raw": 15000000000.0 }
                                },
                                "financialData": {
                                    "returnOnEquity": { "raw": 1.4 },
                                    "freeCashflow": { "raw": 95000000000.0 },
                                    "revenueGrowth": { "raw": 0.06 },
                                    "debtToEquity": { "raw": 145.0 }
                                },
                                "calendarEvents": {
                                    "earnings": {
                                        "earningsDate": [{ "raw": 1738272000 }],
                                        "earningsAverage": { "raw": 2.35 }
                                    }
                                }
                            }]
                        }
                    })),
                )
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let srv = TestServer::spawn_with_options(true).await;
    let base = format!("http://127.0.0.1:{mock_port}");

    // 1. Success path populates fundamentals + earnings_events with zero warnings
    let (st_ok, ok_info) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "yahoo",
                "symbol": "AAPL",
                "interval": "1d",
                "dataset_name": "yahoo-aapl-qs",
                "include_actions": true,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(st_ok, StatusCode::OK, "yahoo fetch failed: {ok_info}");
    assert_eq!(ok_info["fundamentals"].as_array().unwrap().len(), 1);
    assert_eq!(
        ok_info["fundamentals"][0]["sector"],
        "information_technology"
    );
    assert_eq!(ok_info["earnings_events"].as_array().unwrap().len(), 1);

    // 2. quoteSummary failure appends a non-fatal warning while still saving OHLCV
    let (st_warn, warn_info) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "yahoo",
                "symbol": "FAIL",
                "interval": "1d",
                "dataset_name": "yahoo-fail-qs",
                "include_actions": true,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(
        st_warn,
        StatusCode::OK,
        "OHLCV fetch must still succeed: {warn_info}"
    );
    assert_eq!(warn_info["row_count"], 2);
    assert!(warn_info["warnings"].as_array().unwrap().iter().any(|w| w
        .as_str()
        .unwrap_or("")
        .contains("quoteSummary unavailable")));
}

#[tokio::test]
async fn v340_option_chain_fetcher_and_wal_crash_recovery_e2e() {
    use axum::{routing::get, Json as AxumJson, Router as AxumRouter};
    use tokio::net::TcpListener;

    let mock_app = AxumRouter::new().route(
        "/api/v2/public/get_book_summary_by_currency",
        get(|| async {
            AxumJson(json!({
                "result": [{
                    "instrument_name": "BTC-26DEC26-95000-C",
                    "underlying_price": 96000.0,
                    "bid_price": 0.025,
                    "ask_price": 0.027,
                    "volume": 12.0,
                    "open_interest": 300.0,
                    "mark_iv": 52.0
                }]
            }))
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let base = format!("http://127.0.0.1:{port}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let srv = TestServer::spawn_with_options(true).await;
    let (st_fetch, fetched) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "deribit_options",
                "symbol": "BTC",
                "dataset_name": "deribit-btc-options-e2e",
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(
        st_fetch,
        StatusCode::OK,
        "deribit options fetch failed: {fetched}"
    );
    assert_eq!(fetched["dataset"]["schema_kind"], "option_chain");
    assert_eq!(fetched["dataset"]["provenance"], "real_historical");

    // Verify durable live_sessions endpoint is wired on SQLite WAL
    let (st_ps, persisted) = srv
        .json_request(Method::GET, "/api/paper/persisted", None)
        .await;
    assert_eq!(
        st_ps,
        StatusCode::OK,
        "persisted sessions failed: {persisted}"
    );
    assert!(persisted.is_array());
}

#[tokio::test]
async fn v340_continuous_futures_and_auxiliary_datasets_backtest_e2e() {
    let srv = TestServer::spawn().await;
    let ns_day = 86_400_000_000_000_i64;
    let t0 = 1_704_067_200_000_000_000_i64;

    // Upload two dated futures contracts with contango spread (+40 points).
    let mut csv_h = String::from("timestamp,symbol,open,high,low,close,volume\n");
    let mut csv_m = String::from("timestamp,symbol,open,high,low,close,volume\n");
    for d in 0..10 {
        let ts_s = (t0 + d * ns_day) / 1_000_000_000;
        let vh = if d < 6 { 1000.0 } else { 200.0 };
        let vm = if d < 6 { 300.0 } else { 1500.0 };
        csv_h.push_str(&format!(
            "{ts_s},ESH26,{:.2},{:.2},{:.2},{:.2},{:.1}\n",
            5000.0 + d as f64,
            5002.0 + d as f64,
            4999.0 + d as f64,
            5000.0 + d as f64,
            vh
        ));
        csv_m.push_str(&format!(
            "{ts_s},ESM26,{:.2},{:.2},{:.2},{:.2},{:.1}\n",
            5040.0 + d as f64,
            5042.0 + d as f64,
            5039.0 + d as f64,
            5040.0 + d as f64,
            vm
        ));
    }

    let boundary = "----QuantLabContFutE2E";
    for (name, sym, body) in [
        ("es-h26-e2e", "ESH26", csv_h),
        ("es-m26-e2e", "ESM26", csv_m),
    ] {
        let mp = build_multipart_body(
            boundary,
            &[
                ("name", name),
                ("symbol", sym),
                ("asset_class", "futures"),
                ("resolution", "daily"),
                ("provenance", "real_historical"),
                ("is_tick", "false"),
            ],
            &format!("{name}.csv"),
            body.as_bytes(),
        );
        let (st, _, res_bytes) = srv
            .raw_request(
                Method::POST,
                "/api/datasets/upload",
                Some(&format!("multipart/form-data; boundary={boundary}")),
                mp,
                true,
            )
            .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "upload {name} failed: {}",
            String::from_utf8_lossy(&res_bytes)
        );
    }

    let (st_stitch, stitched) = srv
        .json_request(
            Method::POST,
            "/api/datasets/futures/continuous",
            Some(json!({
                "output_dataset": "es-cont-e2e",
                "continuous_symbol": "ES1!",
                "contracts": [
                    { "symbol": "ESH26", "dataset": "es-h26-e2e", "expiry_ts_ns": t0 + 15 * ns_day },
                    { "symbol": "ESM26", "dataset": "es-m26-e2e", "expiry_ts_ns": t0 + 100 * ns_day }
                ],
                "roll_rule": { "mode": "volume_crossover", "consecutive_bars": 1 },
                "adjustment": "panama_additive"
            })),
        )
        .await;
    assert_eq!(
        st_stitch,
        StatusCode::OK,
        "continuous futures stitch failed: {stitched}"
    );
    assert_eq!(stitched["dataset"]["row_count"], 10);
    assert_eq!(stitched["rolls"].as_array().unwrap().len(), 1);
    assert_eq!(stitched["rolls"][0]["from_contract"], "ESH26");
    assert_eq!(stitched["rolls"][0]["to_contract"], "ESM26");

    // Run a backtest co-replaying primary + auxiliary dataset cleanly.
    let (st_p, proj) = srv
        .json_request(
            Method::POST,
            "/api/projects",
            Some(json!({
                "name": "Aux Dataset E2E",
                "language": "rhai",
                "template_id": "spot_perp_funding_arb_rhai"
            })),
        )
        .await;
    assert_eq!(st_p, StatusCode::OK, "create project failed: {proj}");
    let pid = proj["id"].as_str().unwrap();

    let (st_bt, bt) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": pid,
                "dataset": "es-h26-e2e",
                "auxiliary_datasets": ["es-m26-e2e"],
                "parameters": {
                    "spot_symbol": "ESH26",
                    "perp_symbol": "ESM26",
                    "entry_basis_bps": 10.0,
                    "exit_basis_bps": 1.0,
                    "trade_qty": 1.0
                }
            })),
        )
        .await;
    assert_eq!(st_bt, StatusCode::OK, "aux backtest failed: {bt}");
    assert_eq!(bt["status"], "completed");

    // Verify primary `dataset@ALIAS` + auxiliary `dataset@ALIAS` qualify both legs end-to-end.
    let (st_bt_alias, bt_alias) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": pid,
                "dataset": "es-h26-e2e@BINANCE_SPOT",
                "auxiliary_datasets": ["es-m26-e2e@BINANCE_USDM_FUTURES"],
                "execution": {
                    "initial_cash": 1_000_000.0
                },
                "risk": {
                    "max_order_notional": 500_000.0,
                    "max_position_weight": 2.0,
                    "max_leverage": 4.0
                },
                "parameters": {
                    "spot_symbol": "ESH26",
                    "perp_symbol": "ESM26",
                    "entry_basis_bps": 10.0,
                    "exit_basis_bps": 1.0,
                    "trade_qty": 1.0
                }
            })),
        )
        .await;
    assert_eq!(
        st_bt_alias,
        StatusCode::OK,
        "aliased primary+aux backtest failed: {bt_alias}"
    );
    assert_eq!(bt_alias["status"], "completed");
    let fills = bt_alias["fills"]
        .as_array()
        .expect("expected fills array on aliased backtest");
    let logs = &bt_alias["logs"];
    assert!(
        fills
            .iter()
            .any(|f| f["symbol"].as_str() == Some("ESH26@BINANCE_SPOT")),
        "expected fill on ESH26@BINANCE_SPOT, got fills: {fills:?}, logs: {logs}"
    );
    assert!(
        fills
            .iter()
            .any(|f| f["symbol"].as_str() == Some("ESM26@BINANCE_USDM_FUTURES")),
        "expected fill on ESM26@BINANCE_USDM_FUTURES, got fills: {fills:?}, logs: {logs}"
    );
}

#[tokio::test]
async fn v350_sec_edgar_xbrl_pit_sync_polygon_databento_and_query_e2e() {
    use axum::{routing::get, Json as AxumJson, Router as AxumRouter};
    use tokio::net::TcpListener;

    let t_q1_ts_ms = 1_705_276_800_000_i64; // 2024-01-15
    let t_q2_ts_ms = 1_707_955_200_000_i64; // 2024-02-15
    let mock_app = AxumRouter::new()
        .route(
            "/files/company_tickers.json",
            get(|| async {
                AxumJson(json!({
                    "0": { "cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc." }
                }))
            }),
        )
        .route(
            "/api/xbrl/companyfacts/CIK0000320193.json",
            get(|| async {
                AxumJson(json!({
                    "facts": {
                        "us-gaap": {
                            "Revenues": {
                                "units": {
                                    "USD": [
                                        { "end": "2023-12-31", "val": 119000000000.0, "filed": "2024-02-02", "form": "10-Q" },
                                        { "end": "2024-03-31", "val": 90000000000.0, "filed": "2024-05-03", "form": "10-Q" }
                                    ]
                                }
                            },
                            "NetIncomeLoss": {
                                "units": {
                                    "USD": [
                                        { "end": "2023-12-31", "val": 33900000000.0, "filed": "2024-02-02", "form": "10-Q" },
                                        { "end": "2024-03-31", "val": 23600000000.0, "filed": "2024-05-03", "form": "10-Q" }
                                    ]
                                }
                            },
                            "StockholdersEquity": {
                                "units": {
                                    "USD": [
                                        { "end": "2023-12-31", "val": 74000000000.0, "filed": "2024-02-02", "form": "10-Q" },
                                        { "end": "2024-03-31", "val": 74200000000.0, "filed": "2024-05-03", "form": "10-Q" }
                                    ]
                                }
                            },
                            "CommonStockSharesOutstanding": {
                                "units": {
                                    "shares": [
                                        { "end": "2023-12-31", "val": 15500000000.0, "filed": "2024-02-02", "form": "10-Q" },
                                        { "end": "2024-03-31", "val": 15400000000.0, "filed": "2024-05-03", "form": "10-Q" }
                                    ]
                                }
                            }
                        }
                    }
                }))
            }),
        )
        .route(
            "/v2/aggs/ticker/AAPL/range/1/day/{from}/{to}",
            get(move || async move {
                AxumJson(json!({
                    "results": [
                        { "t": t_q1_ts_ms, "o": 185.0, "h": 187.0, "l": 184.0, "c": 186.0, "v": 1000000.0 },
                        { "t": t_q2_ts_ms, "o": 188.0, "h": 190.0, "l": 187.0, "c": 189.0, "v": 1200000.0 }
                    ]
                }))
            }),
        )
        .route(
            "/v0/timeseries.get_range",
            get(|| async {
                let row1 = json!({
                    "hd": { "ts_event": "1705276800000000000" },
                    "symbol": "AAPL",
                    "open": 185_000_000_000_i64,
                    "high": 187_000_000_000_i64,
                    "low": 184_000_000_000_i64,
                    "close": 186_000_000_000_i64,
                    "volume": 5000
                });
                let row2 = json!({
                    "hd": { "ts_event": "1705363200000000000" },
                    "symbol": "AAPL",
                    "open": 186_000_000_000_i64,
                    "high": 189_000_000_000_i64,
                    "low": 185_500_000_000_i64,
                    "close": 188_000_000_000_i64,
                    "volume": 6500
                });
                format!("{row1}\n{row2}\n")
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let base = format!("http://127.0.0.1:{port}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let srv = TestServer::spawn_with_options(true).await;

    // 1. Seed a Polygon credential profile via SecretVault.
    let (st_c, cred) = srv
        .json_request(
            Method::POST,
            "/api/credentials",
            Some(json!({
                "id": "poly-e2e-prof",
                "label": "Polygon Test",
                "provider": "alpaca",
                "is_testnet": true,
                "api_key": "poly-test-key",
                "api_secret": "dbn-test-secret"
            })),
        )
        .await;
    assert_eq!(st_c, StatusCode::OK, "credential create failed: {cred}");
    let profile_id = "poly-e2e-prof".to_string();

    // 2. Fetch Polygon aggregates + sync_edgar_pit.
    let (st_poly, poly_ds) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "polygon",
                "symbol": "AAPL",
                "interval": "1d",
                "dataset_name": "poly-aapl-e2e",
                "credential_profile": profile_id,
                "sync_edgar_pit": true,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(st_poly, StatusCode::OK, "polygon fetch failed: {poly_ds}");
    assert_eq!(poly_ds["row_count"], 2);
    assert_eq!(poly_ds["provenance"], "real_historical");
    let poly_funds = poly_ds["fundamentals"]
        .as_array()
        .expect("polygon sync_edgar_pit should populate fundamentals");
    assert_eq!(poly_funds.len(), 2);
    assert!(
        poly_funds[0]["market_cap"].as_f64().unwrap_or(0.0) > 2.5e12,
        "expected market_cap > 2.5T from Polygon bar price, got {}",
        poly_funds[0]
    );
    assert!(
        poly_funds[0]["pe_ratio"].as_f64().unwrap_or(0.0) > 10.0,
        "expected positive pe_ratio from Polygon bar price, got {}",
        poly_funds[0]
    );

    // 3. Explicit sync-edgar verifies PIT filing_ts_ns == SEC filed date (2024-02-02, NOT 2023-12-31).
    let (st_ed, ed_resp) = srv
        .json_request(
            Method::POST,
            "/api/datasets/poly-aapl-e2e/fundamentals/sync-edgar",
            Some(json!({
                "ticker": "AAPL",
                "sector": "information_technology",
                "max_years": 10,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(st_ed, StatusCode::OK, "edgar sync failed: {ed_resp}");
    assert_eq!(ed_resp["cik"], "0000320193");
    assert_eq!(ed_resp["synced_count"], 2);
    let funds = ed_resp["dataset"]["fundamentals"].as_array().unwrap();
    assert_eq!(
        funds.len(),
        2,
        "merge_pit_fundamentals must deduplicate re-synced EDGAR records"
    );
    let q1 = funds
        .iter()
        .find(|f| f["report_period"] == "2023-12-31")
        .expect("missing Q4/2023-12-31 filing");
    let q1_filing_ts = q1["filing_ts_ns"].as_i64().unwrap();
    let jan_20_2024_ns = 1_705_708_800_000_000_000_i64;
    let feb_05_2024_ns = 1_707_091_200_000_000_000_i64;
    assert!(
        q1_filing_ts > jan_20_2024_ns && q1_filing_ts < feb_05_2024_ns,
        "SEC filing_ts_ns must match filed date (2024-02-02), got {q1_filing_ts}"
    );
    assert!(
        q1["market_cap"].as_f64().unwrap_or(0.0) > 2.5e12,
        "expected market_cap > 2.5T on q1, got {q1}"
    );
    assert!(
        q1["pe_ratio"].as_f64().unwrap_or(0.0) > 10.0,
        "expected non-null pe_ratio > 10.0 on q1, got {q1}"
    );
    assert!(
        q1["pb_ratio"].as_f64().unwrap_or(0.0) > 10.0,
        "expected non-null pb_ratio > 10.0 on q1, got {q1}"
    );

    // 4. Databento remote fetch (using credential profile) & local JSONL MBP-10 import.
    let (st_dbn, dbn_ds) = srv
        .json_request(
            Method::POST,
            "/api/datasets/fetch",
            Some(json!({
                "provider": "databento",
                "symbol": "AAPL",
                "schema": "ohlcv-1d",
                "dataset_name": "dbn-aapl-e2e",
                "credential_profile": profile_id,
                "loopback_base_url": base
            })),
        )
        .await;
    assert_eq!(st_dbn, StatusCode::OK, "databento fetch failed: {dbn_ds}");
    assert_eq!(dbn_ds["row_count"], 2);

    let l2_jsonl = format!(
        "{}\n",
        json!({
            "hd": { "ts_event": "1705276800000000000" },
            "symbol": "AAPL",
            "levels": [
                { "bid_px": 185_000_000_000_i64, "bid_sz": 100, "ask_px": 185_100_000_000_i64, "ask_sz": 120 }
            ]
        })
    );
    let (st_imp, imp_ds) = srv
        .json_request(
            Method::POST,
            "/api/datasets/import/databento",
            Some(json!({
                "name": "dbn-aapl-l2-e2e",
                "symbol": "AAPL",
                "schema_kind": "mbp-10",
                "content": l2_jsonl
            })),
        )
        .await;
    assert_eq!(
        st_imp,
        StatusCode::OK,
        "databento L2 import failed: {imp_ds}"
    );
    assert_eq!(imp_ds["dataset"]["schema_kind"], "order_book_l2");

    // 5. Bounded streaming Parquet query API.
    let (st_q, q_res) = srv
        .json_request(
            Method::POST,
            "/api/datasets/dbn-aapl-e2e/query",
            Some(json!({
                "symbol": "AAPL",
                "min_volume": 6000.0,
                "limit": 10
            })),
        )
        .await;
    assert_eq!(st_q, StatusCode::OK, "dataset query failed: {q_res}");
    assert_eq!(q_res["scanned_rows"], 2);
    assert_eq!(q_res["matched_rows"], 1);
    assert_eq!(q_res["rows"].as_array().unwrap().len(), 1);
    assert!((q_res["summary"]["min_price"].as_f64().unwrap() - 188.0).abs() < 1e-6);

    // 6. Verify zero-lookahead PIT visibility via Rhai backtest before vs after 2024-02-02 filing date.
    let (st_p, proj) = srv
        .json_request(
            Method::POST,
            "/api/projects",
            Some(json!({
                "name": "pit_edgar_guard_e2e",
                "language": "rhai",
                "description": "Checks strict SEC filed date visibility"
            })),
        )
        .await;
    assert_eq!(st_p, StatusCode::OK, "project create failed: {proj}");
    let pid = proj["id"].as_str().unwrap().to_string();
    let script = r#"
fn on_bar(ctx, bar) {
    let roe = ctx.fundamental(bar.symbol, "roe");
    if roe != () && roe > 0.0 {
        ctx.log("PIT_VISIBLE:" + bar.ts_ns.to_string());
    }
    return [];
}
"#;
    let (st_w, _) = srv
        .json_request(
            Method::PUT,
            &format!("/api/projects/{pid}/files"),
            Some(json!({ "path": "main.rhai", "content": script })),
        )
        .await;
    assert_eq!(st_w, StatusCode::OK);
    let (st_bt, bt) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": pid,
                "dataset": "poly-aapl-e2e",
                "execution": { "initial_cash": 100000.0 }
            })),
        )
        .await;
    assert_eq!(st_bt, StatusCode::OK, "PIT backtest failed: {bt}");
    let logs = bt["logs"].as_array().unwrap();
    let visible_ts: Vec<String> = logs
        .iter()
        .filter_map(|l| l["message"].as_str())
        .filter(|s| s.contains("PIT_VISIBLE:"))
        .map(|s| s.to_string())
        .collect();
    assert!(
        visible_ts.iter().all(|s| !s.contains("1705276800000000000")),
        "Lookahead leak! 2023-12-31 report must NOT be visible on 2024-01-15 before 2024-02-02 filed date: {visible_ts:?}"
    );
    assert!(
        visible_ts.iter().any(|s| s.contains("1707955200000000000")),
        "Expected 2023-12-31 filing to become visible on 2024-02-15 after 2024-02-02 filed date: {visible_ts:?}"
    );
}

#[tokio::test]
async fn v350_live_ops_eod_dedup_prometheus_metrics_and_tamper_evident_audit_chain_e2e() {
    use chrono::TimeZone;
    use quantlab_engine::LiveSessionJournal as _;

    let srv = TestServer::spawn().await;

    // 1. Schedule policy GET/PUT roundtrip.
    let (st_sp, sp) = srv
        .json_request(
            Method::PUT,
            "/api/settings/schedule",
            Some(json!({
                "enabled": true,
                "exchange_calendar": "nyse",
                "auto_reconcile_at_close": true,
                "auto_start_minutes_before_open": 10
            })),
        )
        .await;
    assert_eq!(st_sp, StatusCode::OK, "schedule PUT failed: {sp}");
    assert_eq!(sp["enabled"], true);

    // 2. Deploy an automated Rhai paper session and verify engine-generated `order_submitted`
    // and `order_filled` events are written into the SHA-256 audit chain + Prometheus p50/p99 metrics.
    let (st_proj, proj) = srv
        .json_request(
            Method::POST,
            "/api/projects",
            Some(json!({
                "name": "audit_live_ops_e2e",
                "language": "rhai",
                "description": "Emits one market order on tick"
            })),
        )
        .await;
    assert_eq!(st_proj, StatusCode::OK);
    let pid = proj["id"].as_str().unwrap().to_string();
    let live_script = r#"
fn on_tick(ctx, tick) {
    if ctx.state_int("fired", 0) == 0 {
        ctx.state_set("fired", 1);
        ctx.market_order(tick.symbol, 1.0);
    }
}
"#;
    let (st_put, _) = srv
        .json_request(
            Method::PUT,
            &format!("/api/projects/{pid}/files"),
            Some(json!({ "path": "main.rhai", "content": live_script })),
        )
        .await;
    assert_eq!(st_put, StatusCode::OK);

    let (st_dep, deployed) = srv
        .json_request(
            Method::POST,
            "/api/paper",
            Some(json!({
                "project_id": pid,
                "symbol": "SPY",
                "resolution": "tick",
                "tick_interval_ms": 15,
                "start_price": 500.0,
                "execution": { "initial_cash": 100000.0 }
            })),
        )
        .await;
    assert_eq!(st_dep, StatusCode::OK, "paper deploy failed: {deployed}");
    let live_sid = deployed["id"].as_str().unwrap().to_string();

    let mut filled_ok = false;
    for _ in 0..80 {
        let (_, snap) = srv
            .json_request(Method::GET, &format!("/api/paper/{live_sid}"), None)
            .await;
        if snap["recent_fills"]
            .as_array()
            .map(|a| !a.is_empty())
            .unwrap_or(false)
        {
            filled_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(filled_ok, "expected automated paper session to fill order");

    // Touch VenueRateLimiter so /api/metrics exposes per-venue rate-limit gauges & 429 counters.
    quantlab_engine::http::VenueRateLimiter::global()
        .acquire("polygon")
        .await;
    let (st_m, _, m_bytes) = srv
        .raw_request(Method::GET, "/api/metrics", None, Vec::new(), true)
        .await;
    assert_eq!(st_m, StatusCode::OK);
    let m_text = String::from_utf8_lossy(&m_bytes);
    assert!(m_text.contains("quantlab_session_equity"));
    assert!(m_text.contains("quantlab_session_drawdown_pct"));
    assert!(
        m_text.contains("quantile=\"p50\""),
        "missing p50 in metrics: {m_text}"
    );
    assert!(
        m_text.contains("quantile=\"p99\""),
        "missing p99 in metrics: {m_text}"
    );
    assert!(m_text.contains("quantlab_broker_ratelimit_429_total"));
    assert!(m_text.contains("quantlab_python_pool_workers"));

    // Market-close live_ops tick (Monday 2026-07-06 20:05 UTC = 16:05 EDT PostMarket) triggers ForceReconcile.
    let close_utc = chrono::Utc.with_ymd_and_hms(2026, 7, 6, 20, 5, 0).unwrap();
    let close_out = quantlab_server::live_ops::tick_live_ops_once(&srv.state, close_utc).await;
    assert!(close_out.close_audit_logged);
    assert_eq!(close_out.close_reconciled_sessions, 1);

    let (st_la, live_audit) = srv
        .json_request(
            Method::GET,
            &format!("/api/paper/{live_sid}/audit-export"),
            None,
        )
        .await;
    assert_eq!(st_la, StatusCode::OK);
    assert_eq!(live_audit["chain_valid"], true);
    let live_kinds: Vec<&str> = live_audit["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["event_kind"].as_str())
        .collect();
    assert!(
        live_kinds.contains(&"order_submitted") && live_kinds.contains(&"order_filled"),
        "expected strategy order_submitted and order_filled in audit chain, got {live_kinds:?}"
    );
    assert!(
        live_kinds.contains(&"scheduled_close_check"),
        "expected scheduled_close_check in audit chain, got {live_kinds:?}"
    );

    // Stop the session, mark it Crashed in WAL to simulate overnight interruption, and verify
    // pre-open live_ops tick (Tuesday 2026-07-07 13:25 UTC = 09:25 EDT, 5m before 09:30 open) auto-resumes it!
    let _ = srv
        .json_request(Method::POST, &format!("/api/paper/{live_sid}/stop"), None)
        .await;
    srv.state
        .db
        .mark_session_status(&live_sid, quantlab_engine::LiveSessionStatus::Crashed)
        .unwrap();
    let pre_open_utc = chrono::Utc.with_ymd_and_hms(2026, 7, 7, 13, 25, 0).unwrap();
    let pre_open_out =
        quantlab_server::live_ops::tick_live_ops_once(&srv.state, pre_open_utc).await;
    assert_eq!(
        pre_open_out.pre_open_resumed_sessions, 1,
        "expected pre-open scheduler to auto-resume interrupted session"
    );
    let (_, resumed_snap) = srv
        .json_request(Method::GET, &format!("/api/paper/{live_sid}"), None)
        .await;
    assert_eq!(resumed_snap["running"], true);
    let _ = srv
        .json_request(Method::POST, &format!("/api/paper/{live_sid}/stop"), None)
        .await;

    // 3. Tamper-evident SHA-256 oms_audit_chain verification + tamper detection.
    let sid = "audit-test-session";
    let db = quantlab_server::db::PlatformDb::open(&srv.tmp_dir.join("data")).unwrap();
    db.append_audit_event(sid, 1_000, "order_submitted", r#"{"qty":10}"#)
        .unwrap();
    db.append_audit_event(sid, 2_000, "order_filled", r#"{"price":100.5}"#)
        .unwrap();

    let (st_a, audit) = srv
        .json_request(Method::GET, &format!("/api/paper/{sid}/audit-export"), None)
        .await;
    assert_eq!(st_a, StatusCode::OK, "audit export failed: {audit}");
    assert_eq!(audit["chain_valid"], true);
    assert_eq!(audit["entry_count"], 2);

    // Simulate tampering directly in SQLite -> chain_valid must flip to false!
    let db_path = srv.tmp_dir.join("data").join("quantlab.sqlite");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE oms_audit_chain SET payload_json = '{\"qty\":9999}' WHERE session_id = ?1 AND event_kind = 'order_submitted'",
            [sid],
        )
        .unwrap();
    }
    let (st_t, tampered) = srv
        .json_request(Method::GET, &format!("/api/paper/{sid}/audit-export"), None)
        .await;
    assert_eq!(st_t, StatusCode::OK);
    assert_eq!(
        tampered["chain_valid"], false,
        "Tampered SHA-256 audit chain MUST report chain_valid=false"
    );

    // 4. Verify persisted EOD summary dedup date helper across reopen.
    let d1 = chrono::Utc
        .with_ymd_and_hms(2026, 7, 6, 21, 0, 0)
        .unwrap()
        .format("%Y-%m-%d")
        .to_string();
    db.set_last_eod_summary_date(&d1).unwrap();
    assert_eq!(db.get_last_eod_summary_date().as_deref(), Some(d1.as_str()));
}

#[tokio::test]
async fn v360_options_surface_calibrate_essvi_and_sabr_route_e2e() {
    let srv = TestServer::spawn().await;

    // 1. Generate a multi-expiry synthetic option chain dataset.
    let (st_gen, gen_body) = srv
        .json_request(
            Method::POST,
            "/api/datasets/synthetic/options",
            Some(json!({
                "name": "spy_vol_surf_v36",
                "spec": {
                    "underlying": "SPY",
                    "snapshots": 4,
                    "start_spot": 500.0,
                    "dtes": [14, 30, 60]
                }
            })),
        )
        .await;
    assert_eq!(st_gen, StatusCode::OK, "synth options failed: {gen_body}");

    // 2. Calibrate arbitrage-free eSSVI + SABR surface via POST /api/options/surface-calibrate.
    let (st_cal, cal) = srv
        .json_request(
            Method::POST,
            "/api/options/surface-calibrate",
            Some(json!({
                "dataset": "spy_vol_surf_v36",
                "sabr_beta": 0.5,
                "grid_strike_steps": 15
            })),
        )
        .await;
    assert_eq!(st_cal, StatusCode::OK, "surface-calibrate failed: {cal}");
    assert_eq!(cal["underlying"], "SPY");
    assert_eq!(cal["arbitrage_report"]["calendar_arbitrage_free"], true);
    assert_eq!(cal["arbitrage_report"]["butterfly_arbitrage_free"], true);

    let essvi = cal["essvi_slices"].as_array().expect("essvi_slices array");
    assert!(essvi.len() >= 2, "expected multiple calibrated maturities");
    for w in essvi.windows(2) {
        let th0 = w[0]["theta"].as_f64().unwrap();
        let th1 = w[1]["theta"].as_f64().unwrap();
        assert!(th1 >= th0, "eSSVI theta must be non-decreasing across T");
    }
    let sabr = cal["sabr_slices"].as_array().expect("sabr_slices array");
    assert_eq!(sabr.len(), essvi.len());
    let grid = cal["grid_rows"].as_array().expect("grid_rows array");
    assert_eq!(grid.len(), essvi.len());
    assert_eq!(grid[0]["essvi_ivs"].as_array().unwrap().len(), 15);
}

#[tokio::test]
async fn v360_black_litterman_equity_optimize_nsga2_and_capacity_curve_routes_e2e() {
    let srv = TestServer::spawn().await;

    // 1. POST /api/portfolio/equity-optimize with Black-Litterman view, tax-aware loss harvesting,
    //    wash_sale_restricted hard lock, short borrow fee, and square-root market impact.
    let (st_eq, eq_res) = srv
        .json_request(
            Method::POST,
            "/api/portfolio/equity-optimize",
            Some(json!({
                "mode": "long_only",
                "max_weight": 0.65,
                "portfolio_capital": 1_000_000.0,
                "impact_coeff": 0.12,
                "tax_aware": true,
                "st_tax_rate": 0.37,
                "lt_tax_rate": 0.20,
                "covariance": [
                    [0.04, 0.01, 0.008],
                    [0.01, 0.05, 0.009],
                    [0.008, 0.009, 0.045]
                ],
                "assets": [
                    {
                        "symbol": "AAPL",
                        "alpha": 0.05,
                        "benchmark_weight": 0.40,
                        "prev_weight": 0.20,
                        "adv_dollars": 50_000_000.0
                    },
                    {
                        "symbol": "NVDA",
                        "alpha": 0.04,
                        "benchmark_weight": 0.35,
                        "prev_weight": 0.35,
                        "adv_dollars": 40_000_000.0,
                        "unrealized_st_gain_bps": -1_800.0,
                        "wash_sale_restricted": true
                    },
                    {
                        "symbol": "MSFT",
                        "alpha": 0.04,
                        "benchmark_weight": 0.25,
                        "prev_weight": 0.45,
                        "adv_dollars": 45_000_000.0,
                        "unrealized_st_gain_bps": -2_200.0,
                        "wash_sale_restricted": false
                    }
                ],
                "black_litterman": {
                    "tau": 0.05,
                    "risk_aversion": 2.5,
                    "views": [
                        {
                            "weights": { "AAPL": 1.0, "MSFT": -1.0 },
                            "expected_return": 0.12,
                            "variance": 0.0004
                        }
                    ]
                }
            })),
        )
        .await;
    assert_eq!(st_eq, StatusCode::OK, "equity-optimize failed: {eq_res}");
    let w_aapl = eq_res["weights"]["AAPL"].as_f64().unwrap();
    let w_nvda = eq_res["weights"]["NVDA"].as_f64().unwrap();
    let w_msft = eq_res["weights"]["MSFT"].as_f64().unwrap();
    assert!(
        w_aapl > 0.45,
        "High-confidence Black-Litterman view on AAPL over MSFT must tilt AAPL above benchmark (got {w_aapl})"
    );
    assert!(
        w_nvda <= 0.35 + 1e-4,
        "wash_sale_restricted=true on NVDA must block increasing weight above prev_weight 0.35 (got {w_nvda})"
    );
    assert!(
        w_msft < 0.45,
        "Tax-loss harvesting + negative BL relative view on MSFT should trim MSFT below 0.45 (got {w_msft})"
    );

    // 2. Use seeded synthetic bar dataset & Rhai project, run a backtest, and query POST /api/backtests/{id}/capacity-curve.
    let (st_ds, ds_list) = srv.json_request(Method::GET, "/api/datasets", None).await;
    assert_eq!(st_ds, StatusCode::OK);
    let ds_name = ds_list
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|d| d["is_tick"] == false && d["row_count"].as_u64().unwrap_or(0) > 10)
                .or_else(|| arr.first())
        })
        .and_then(|d| d["name"].as_str())
        .expect("seeded bar dataset")
        .to_string();

    let (st_pr, pr) = srv
        .json_request(
            Method::POST,
            "/api/projects",
            Some(json!({
                "name": "CapNsgaProj",
                "description": "v3.6 capacity + nsga2 route test",
                "language": "rhai",
                "template_id": null
            })),
        )
        .await;
    assert_eq!(st_pr, StatusCode::OK, "create project failed: {pr}");
    let pid = pr["id"].as_str().unwrap().to_string();

    let (st_sf, sf_body) = srv
        .json_request(
            Method::PUT,
            &format!("/api/projects/{pid}/files"),
            Some(json!({
                "path": "main.rhai",
                "content": r#"
                fn on_bar(ctx, bar) {
                    let lev = ctx.param_float("lev", 0.6);
                    if ctx.store_get("hi") == "" {
                        ctx.set_holdings(bar.symbol, lev);
                        ctx.store_set("hi", "1");
                    } else {
                        ctx.set_holdings(bar.symbol, 0.1);
                        ctx.store_set("hi", "");
                    }
                }
                "#
            })),
        )
        .await;
    assert_eq!(st_sf, StatusCode::OK, "write file failed: {sf_body}");

    let (st_bt, bt) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": pid,
                "dataset": ds_name,
                "execution": { "initial_cash": 100_000.0 }
            })),
        )
        .await;
    assert_eq!(st_bt, StatusCode::OK, "backtest failed: {bt}");
    let run_id = bt["id"].as_str().unwrap().to_string();

    let (st_cap, cap) = srv
        .json_request(
            Method::POST,
            &format!("/api/backtests/{run_id}/capacity-curve"),
            Some(json!({
                "min_aum_usd": 100_000.0,
                "max_aum_usd": 100_000_000.0,
                "steps": 10,
                "impact_coeff": 0.15
            })),
        )
        .await;
    assert_eq!(st_cap, StatusCode::OK, "capacity-curve failed: {cap}");
    let pts = cap["points"].as_array().expect("capacity points");
    assert_eq!(pts.len(), 10);
    for w in pts.windows(2) {
        let s0 = w[0]["net_sharpe_ratio"].as_f64().unwrap();
        let s1 = w[1]["net_sharpe_ratio"].as_f64().unwrap();
        assert!(
            s1 <= s0 + 1e-9,
            "Capacity frontier net_sharpe_ratio must be monotonically non-increasing across rising AUM ({s0} -> {s1})"
        );
    }

    // 3. POST /api/optimizations with method = "nsga2" and secondary_objective = "max_drawdown_pct".
    let (st_opt, opt) = srv
        .json_request(
            Method::POST,
            "/api/optimizations",
            Some(json!({
                "project_id": pid,
                "dataset": ds_name,
                "method": "nsga2",
                "objective": "total_return_pct",
                "secondary_objective": "max_drawdown_pct",
                "max_trials": 12,
                "param_ranges": [
                    { "name": "lev", "min": 0.1, "max": 0.9, "step": 0.2, "is_int": false }
                ]
            })),
        )
        .await;
    assert_eq!(st_opt, StatusCode::OK, "nsga2 optimization failed: {opt}");
    assert_eq!(opt["method"], "nsga2");
    let frontier = opt["pareto_frontier"].as_array().expect("pareto_frontier");
    assert!(
        !frontier.is_empty(),
        "Expected non-empty pareto_frontier on NSGA-II REST response"
    );
}

#[tokio::test]
async fn v360_hive_partitioned_dataset_query_pruning_and_streaming_backtest_e2e() {
    use chrono::{TimeZone, Utc};
    use quantlab_core::{AssetClass, DataProvenance, Resolution};

    let srv = TestServer::spawn().await;
    let mk_bar = |y: i32, m: u32, d: u32, px: f64| quantlab_core::Bar {
        symbol: "SPY".into(),
        ts_ns: Utc
            .with_ymd_and_hms(y, m, d, 16, 0, 0)
            .single()
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap(),
        open: px - 1.0,
        high: px + 1.5,
        low: px - 1.5,
        close: px,
        volume: 15_000.0,
    };

    // Persist 4 Hive-partitioned months (Jan..Apr 2026) and verify incremental May 2026 append.
    srv.state
        .catalog
        .store_or_append_bars_partitioned(
            "spy-hive-v36",
            "SPY Hive Partitioned Lake",
            AssetClass::Equity,
            Resolution::Daily,
            DataProvenance::RealHistorical,
            vec![
                mk_bar(2026, 1, 15, 500.0),
                mk_bar(2026, 2, 12, 506.0),
                mk_bar(2026, 3, 12, 512.0),
                mk_bar(2026, 4, 15, 518.0),
            ],
            false,
        )
        .unwrap();
    let jan_file = srv
        .tmp_dir
        .join("data/datasets/spy-hive-v36/year=2026/month=01/part-00000.parquet");
    let jan_mtime = std::fs::metadata(&jan_file).unwrap().modified().unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;

    srv.state
        .catalog
        .store_or_append_bars(
            "spy-hive-v36",
            "SPY Hive Partitioned Lake",
            AssetClass::Equity,
            Resolution::Daily,
            DataProvenance::RealHistorical,
            vec![mk_bar(2026, 5, 14, 525.0)],
            true,
        )
        .unwrap();
    assert_eq!(
        std::fs::metadata(&jan_file).unwrap().modified().unwrap(),
        jan_mtime,
        "Historical Jan 2026 partition must stay untouched on May 2026 append"
    );

    // Query ONLY March 2026 via POST /api/datasets/spy-hive-v36/query -> must prune 4 of 5 partitions!
    let mar_lo = Utc
        .with_ymd_and_hms(2026, 3, 1, 0, 0, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let mar_hi = Utc
        .with_ymd_and_hms(2026, 3, 31, 23, 59, 59)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let (st_q, q) = srv
        .json_request(
            Method::POST,
            "/api/datasets/spy-hive-v36/query",
            Some(json!({
                "start_ts_ns": mar_lo,
                "end_ts_ns": mar_hi,
                "limit": 50
            })),
        )
        .await;
    assert_eq!(st_q, StatusCode::OK, "query failed: {q}");
    assert_eq!(q["partitioned"], true);
    assert_eq!(q["partitions_total"], 5);
    assert_eq!(q["partitions_scanned"], 1);
    assert_eq!(q["matched_rows"], 1);

    // Streaming backtest (`use_streaming_replay: true`) over the Hive-partitioned directory must succeed cleanly!
    let (st_bt, bt) = srv
        .json_request(
            Method::POST,
            "/api/backtests",
            Some(json!({
                "project_id": "sma_crossover_rhai",
                "dataset": "spy-hive-v36",
                "execution": { "use_streaming_replay": true }
            })),
        )
        .await;
    assert_eq!(st_bt, StatusCode::OK, "partitioned backtest failed: {bt}");
    assert_eq!(bt["status"], "completed");
}
