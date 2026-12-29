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
use quantlab_engine::{EngineStreamEvent, PaperEngineManager};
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
    tmp_dir: PathBuf,
}

impl TestServer {
    async fn spawn() -> Self {
        let tmp_dir =
            std::env::temp_dir().join(format!("ql_server_e2e_{}", uuid::Uuid::new_v4()));
        let data_root = tmp_dir.join("data");
        let ws_root = tmp_dir.join("workspace");
        std::fs::create_dir_all(&data_root).unwrap();
        std::fs::create_dir_all(&ws_root).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let sec_cfg = Arc::new(SecurityConfig::init(&data_root, port).unwrap());
        let token = sec_cfg.api_token.clone();

        let root = repo_root();
        let projects = StrategyProjectStore::open_with_workspace(&root, &ws_root).unwrap();
        let catalog = DataCatalog::open(&data_root).unwrap();
        let db = Arc::new(PlatformDb::open(&data_root).unwrap());
        let paper = PaperEngineManager::new();
        let (stream_tx, _) = broadcast::channel::<EngineStreamEvent>(512);

        let state = Arc::new(AppState {
            repo_root: root.clone(),
            runtime_dir: root.join("runtime"),
            projects,
            catalog,
            db,
            paper,
            stream_tx,
        });

        let app = build_api_router(state)
            .layer(build_loopback_cors_layer(port))
            .layer(middleware::from_fn_with_state(
                sec_cfg,
                localhost_security_gate,
            ));

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            port,
            token,
            tmp_dir,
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
        let bytes = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
        (status, headers, bytes)
    }

    async fn json_request(&self, method: Method, path: &str, payload: Option<Value>) -> (StatusCode, Value) {
        let (ct, body) = match payload {
            Some(v) => (Some("application/json"), serde_json::to_vec(&v).unwrap()),
            None => (None, Vec::new()),
        };
        let (status, _, bytes) = self.raw_request(method, path, ct, body, true).await;
        let val = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            json!({ "raw": String::from_utf8_lossy(&bytes).to_string() })
        });
        (status, val)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn build_multipart_body(boundary: &str, fields: &[(&str, &str)], file_name: &str, file_bytes: &[u8]) -> Vec<u8> {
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
    assert!(tokio_tungstenite::connect_async(evil_query_ws).await.is_err());

    let mut evil_origin_ws = format!("ws://127.0.0.1:{}/ws/engine", srv.port)
        .into_client_request()
        .unwrap();
    evil_origin_ws
        .headers_mut()
        .insert("Cookie", format!("ql_session={}", srv.token).parse().unwrap());
    evil_origin_ws
        .headers_mut()
        .insert("Origin", "https://attacker.example".parse().unwrap());
    assert!(tokio_tungstenite::connect_async(evil_origin_ws).await.is_err());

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
    assert!(read_helper["content"].as_str().unwrap().contains("allowed_qty"));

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
    assert!(String::from_utf8_lossy(&exp_bytes).starts_with("timestamp,symbol,open,high,low,close,volume"));

    // 5. Connect authenticated /ws/engine stream, persist global RiskConfig, and run Backtest omitting risk
    let mut engine_ws_req = format!("ws://127.0.0.1:{}/ws/engine", srv.port)
        .into_client_request()
        .unwrap();
    engine_ws_req
        .headers_mut()
        .insert("Origin", format!("http://127.0.0.1:{}", srv.port).parse().unwrap());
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
    let (st_objs, objs) = srv.json_request(Method::GET, "/api/object-store", None).await;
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
    paper_ws_req
        .headers_mut()
        .insert("Origin", format!("http://127.0.0.1:{}", srv.port).parse().unwrap());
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
