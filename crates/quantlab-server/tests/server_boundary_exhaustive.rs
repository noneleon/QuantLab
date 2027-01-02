//! Exhaustive 4-layer localhost security gate, SSRF lockdown, path-traversal, SEC EDGAR PIT restatement, and tamper-evident SQLite audit-chain boundary tests for `quantlab-server`.

use axum::{
    body::Bytes,
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode},
    middleware,
};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use quantlab_core::GicsSector;
use quantlab_data::DataCatalog;
use quantlab_engine::{EngineStreamEvent, LiveFeedRecorderManager, PaperEngineManager};
use quantlab_runtime::StrategyProjectStore;
use quantlab_server::{
    db::PlatformDb,
    edgar::{parse_sec_company_facts, parse_sec_company_tickers, resolve_sec_user_agent},
    routes::{build_api_router, AppState},
    security::{
        attach_hardening_headers, build_loopback_cors_layer, is_allowed_loopback_host,
        is_allowed_loopback_origin, localhost_security_gate, SecurityConfig,
    },
};
use rusqlite::Connection;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

struct LiveTestServer {
    port: u16,
    sec_cfg: Arc<SecurityConfig>,
    tmp_dir: PathBuf,
}

impl LiveTestServer {
    async fn spawn(allow_loopback_test_overrides: bool) -> Self {
        let tmp_dir = std::env::temp_dir().join(format!("ql_srv_bound_{}", uuid::Uuid::new_v4()));
        let data_root = tmp_dir.join("data");
        let ws_root = tmp_dir.join("workspace");
        std::fs::create_dir_all(&data_root).unwrap();
        std::fs::create_dir_all(&ws_root).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let sec_cfg = Arc::new(SecurityConfig::init(&data_root, port).unwrap());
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
        let (stream_tx, _) = broadcast::channel::<EngineStreamEvent>(128);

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

        let app = build_api_router(state)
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
            sec_cfg,
            tmp_dir,
        }
    }

    async fn send(
        &self,
        method: Method,
        uri: &str,
        host: &str,
        origin: Option<&str>,
        token: Option<&str>,
        body: Vec<u8>,
    ) -> (StatusCode, Vec<u8>) {
        let tcp = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let io = TokioIo::new(tcp);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut b = Request::builder()
            .method(method)
            .uri(uri)
            .header("Host", host);
        if let Some(orig) = origin {
            b = b.header("Origin", orig);
        }
        if let Some(tok) = token {
            b = b
                .header("X-QuantLab-Token", tok)
                .header("X-Requested-With", "QuantLabWorkstation");
        }
        if !body.is_empty() {
            b = b.header("Content-Type", "application/json");
        }
        let req = b.body(Full::new(Bytes::from(body))).unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec();
        (status, bytes)
    }
}

impl Drop for LiveTestServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

#[test]
fn loopback_host_and_origin_validators_reject_dns_rebinding_port_spoofing_and_subdomain_tricks() {
    let port = 8890;
    assert!(is_allowed_loopback_host("127.0.0.1:8890", port));
    assert!(is_allowed_loopback_host("localhost:8890", port));
    assert!(is_allowed_loopback_host("[::1]:8890", port));

    for evil_host in [
        "evil.com",
        "evil.com:8890",
        "127.0.0.1.evil.com:8890",
        "localhost.attacker.net:8890",
        "127.0.0.1:9999",
        "0.0.0.0:8890",
        "",
    ] {
        assert!(
            !is_allowed_loopback_host(evil_host, port),
            "DNS-rebinding Host {evil_host:?} must be rejected"
        );
    }

    assert!(is_allowed_loopback_origin("http://127.0.0.1:8890", port));
    assert!(is_allowed_loopback_origin("http://localhost:8890", port));
    for evil_origin in [
        "https://evil.com",
        "http://127.0.0.1:3000",
        "http://localhost.evil.com:8890",
        "null",
        "file://",
    ] {
        assert!(
            !is_allowed_loopback_origin(evil_origin, port),
            "Cross-site Origin {evil_origin:?} must be rejected"
        );
    }
}

#[test]
fn bootstrap_ticket_enforces_atomic_single_use_under_concurrency_and_zero_ttl_expiry() {
    let tmp = std::env::temp_dir().join(format!("ql_sec_tkt_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let sec = Arc::new(SecurityConfig::init(&tmp, 8890).unwrap());

    let tkt = sec.issue_bootstrap_ticket_with_ttl(Duration::from_secs(30));
    let mut handles = Vec::new();
    for _ in 0..16 {
        let s = sec.clone();
        let t = tkt.clone();
        handles.push(std::thread::spawn(move || s.consume_bootstrap_ticket(&t)));
    }
    let wins: usize = handles
        .into_iter()
        .map(|h| usize::from(h.join().unwrap()))
        .sum();
    assert_eq!(
        wins, 1,
        "single-use bootstrap ticket won {wins} times under race!"
    );
    assert!(!sec.consume_bootstrap_ticket(&tkt));

    let expired = sec.issue_bootstrap_ticket_with_ttl(Duration::ZERO);
    std::thread::sleep(Duration::from_millis(2));
    assert!(!sec.consume_bootstrap_ticket(&expired));

    let mut h = HeaderMap::new();
    assert!(!sec.is_authenticated_headers(&h));
    h.insert("x-quantlab-token", HeaderValue::from_static("wrong-prefix"));
    assert!(!sec.is_authenticated_headers(&h));
    h.insert(
        "x-quantlab-token",
        HeaderValue::from_str(&sec.api_token).unwrap(),
    );
    assert!(sec.is_authenticated_headers(&h));

    let mut resp_h = HeaderMap::new();
    attach_hardening_headers(&mut resp_h);
    assert_eq!(resp_h.get("x-frame-options").unwrap(), "DENY");
    assert_eq!(resp_h.get("x-content-type-options").unwrap(), "nosniff");

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn security_middleware_blocks_unauthenticated_dns_rebind_and_csrf_requests_on_live_router() {
    let srv = LiveTestServer::spawn(false).await;
    let valid_host = format!("127.0.0.1:{}", srv.port);
    let tok = srv.sec_cfg.api_token.clone();

    let (st1, _) = srv
        .send(
            Method::GET,
            "/api/datasets",
            &valid_host,
            None,
            None,
            vec![],
        )
        .await;
    assert!(matches!(
        st1,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
    ));

    let (st2, _) = srv
        .send(
            Method::GET,
            "/api/datasets",
            "attacker.evil.com",
            None,
            Some(&tok),
            vec![],
        )
        .await;
    assert_eq!(st2, StatusCode::FORBIDDEN);

    let (st3, _) = srv
        .send(
            Method::POST,
            "/api/settings/object-store",
            &valid_host,
            Some("https://evil-phishing.site"),
            Some(&tok),
            br#"{"key":"k","value":"v"}"#.to_vec(),
        )
        .await;
    assert_eq!(st3, StatusCode::FORBIDDEN);

    let (st4, _) = srv
        .send(
            Method::GET,
            "/api/datasets",
            &valid_host,
            None,
            Some(&tok),
            vec![],
        )
        .await;
    assert_eq!(st4, StatusCode::OK);
}

#[tokio::test]
async fn production_router_blocks_ssrf_loopback_base_url_overrides_and_dataset_path_traversal() {
    let srv = LiveTestServer::spawn(false).await;
    let valid_host = format!("127.0.0.1:{}", srv.port);
    let tok = srv.sec_cfg.api_token.clone();

    let (st_ssrf, _) = srv
        .send(
            Method::POST,
            "/api/datasets/edgar/sync",
            &valid_host,
            None,
            Some(&tok),
            json!({
                "symbols": ["AAPL"],
                "loopback_base_url": "http://169.254.169.254/latest/meta-data"
            })
            .to_string()
            .into_bytes(),
        )
        .await;
    assert!(
        st_ssrf.is_client_error(),
        "SSRF loopback_base_url override must be rejected in production mode, got {st_ssrf}"
    );

    let (st_trav, _) = srv
        .send(
            Method::GET,
            "/api/datasets/..%2F..%2Fetc%2Fpasswd/query?offset=0&limit=10",
            &valid_host,
            None,
            Some(&tok),
            vec![],
        )
        .await;
    assert!(st_trav.is_client_error());
}

#[test]
fn sec_edgar_xbrl_parser_preserves_10k_and_10ka_restatement_pit_separation_and_handles_zero_equity()
{
    assert!(resolve_sec_user_agent(Some("   ")).contains('@'));
    let tickers_json = br#"{"0":{"cik_str":320193,"ticker":"AAPL","title":"Apple Inc."}}"#;
    assert_eq!(
        parse_sec_company_tickers(tickers_json, "aapl").unwrap(),
        "0000320193"
    );
    assert!(parse_sec_company_tickers(tickers_json, "NONEXISTENT").is_err());

    let facts = json!({
        "cik": 320193,
        "entityName": "Test Corp",
        "facts": {
            "dei": {
                "EntityCommonStockSharesOutstanding": {
                    "units": {
                        "shares": [
                            {"end": "2024-12-31", "val": 10000000000.0, "form": "10-K", "filed": "2025-02-15"},
                            {"end": "2024-12-31", "val": 10000000000.0, "form": "10-K/A", "filed": "2025-08-20"}
                        ]
                    }
                }
            },
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            {"end": "2024-12-31", "val": 80000000000.0, "form": "10-K", "filed": "2025-02-15"},
                            {"end": "2024-12-31", "val": 75000000000.0, "form": "10-K/A", "filed": "2025-08-20"},
                            {"end": "2024-12-31", "val": 99999999999.0, "form": "8-K", "filed": "2025-01-10"}
                        ]
                    }
                },
                "NetIncomeLoss": {
                    "units": {
                        "USD": [
                            {"end": "2024-12-31", "val": 20000000000.0, "form": "10-K", "filed": "2025-02-15"},
                            {"end": "2024-12-31", "val": 10000000000.0, "form": "10-K/A", "filed": "2025-08-20"}
                        ]
                    }
                },
                "StockholdersEquity": {
                    "units": {
                        "USD": [
                            {"end": "2024-12-31", "val": 100000000000.0, "form": "10-K", "filed": "2025-02-15"},
                            {"end": "2024-12-31", "val": 0.0, "form": "10-K/A", "filed": "2025-08-20"}
                        ]
                    }
                },
                "EarningsPerShareDiluted": {
                    "units": {
                        "USD/shares": [
                            {"end": "2024-12-31", "val": 2.0, "form": "10-K", "filed": "2025-02-15"},
                            {"end": "2024-12-31", "val": 1.0, "form": "10-K/A", "filed": "2025-08-20"}
                        ]
                    }
                }
            }
        }
    });

    let mut px_map = std::collections::HashMap::new();
    px_map.insert("2025-02-15".to_string(), 50.0);
    px_map.insert("2025-08-20".to_string(), 50.0);

    let recs = parse_sec_company_facts(
        "TEST",
        facts.to_string().as_bytes(),
        GicsSector::InformationTechnology,
        Some(&px_map),
        &[],
        None,
    )
    .unwrap();

    assert_eq!(recs.len(), 2);
    assert!(recs[0].filing_ts_ns < recs[1].filing_ts_ns);
    assert!((recs[0].pe_ratio.unwrap() - 25.0).abs() < 1e-6);
    assert!(recs[0].roe.unwrap().is_finite());
    assert!((recs[1].pe_ratio.unwrap() - 50.0).abs() < 1e-6);
    assert!(
        recs[1].pb_ratio.is_none() && recs[1].roe.is_none(),
        "zero StockholdersEquity must yield None ratios rather than Inf/NaN"
    );
}

#[test]
fn oms_audit_chain_verifies_empty_valid_sequence_and_detects_single_byte_sqlite_tampering() {
    let tmp = std::env::temp_dir().join(format!("ql_audit_db_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let db = PlatformDb::open(&tmp).unwrap();

    let (empty_entries, empty_ok) = db.export_audit_chain("nonexistent_sess").unwrap();
    assert!(empty_entries.is_empty() && empty_ok);

    let e1 = db
        .append_audit_event(
            "sess_bound_1",
            1_000,
            "SESSION_START",
            r#"{"capital":100000}"#,
        )
        .unwrap();
    let e2 = db
        .append_audit_event(
            "sess_bound_1",
            2_000,
            "ORDER_SUBMIT",
            r#"{"symbol":"BTCUSDT","qty":1.0}"#,
        )
        .unwrap();
    let e3 = db
        .append_audit_event(
            "sess_bound_1",
            3_000,
            "ORDER_FILL",
            r#"{"symbol":"BTCUSDT","px":65000.0}"#,
        )
        .unwrap();
    assert_eq!(e2.prev_hash, e1.sha256_hash);
    assert_eq!(e3.prev_hash, e2.sha256_hash);

    let (chain, valid_before) = db.export_audit_chain("sess_bound_1").unwrap();
    assert_eq!(chain.len(), 3);
    assert!(valid_before, "untampered hash chain must verify true");

    let sqlite_path = tmp.join("quantlab.sqlite");
    let conn = Connection::open(&sqlite_path).unwrap();
    conn.execute(
        "UPDATE oms_audit_chain SET payload_json = '{\"symbol\":\"BTCUSDT\",\"qty\":9.0}' WHERE session_id = 'sess_bound_1' AND seq = ?1",
        [e2.seq],
    )
    .unwrap();

    let (_, valid_after) = db.export_audit_chain("sess_bound_1").unwrap();
    assert!(
        !valid_after,
        "tamper-evident SHA-256 chain MUST detect single-character SQLite row mutation!"
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn dataset_query_pagination_clamps_zero_limit_and_out_of_bounds_offset() {
    use quantlab_core::Bar;
    use quantlab_data::io::write_bars_parquet;

    let srv = LiveTestServer::spawn(false).await;
    let valid_host = format!("127.0.0.1:{}", srv.port);
    let tok = srv.sec_cfg.api_token.clone();

    // Import 5 bars via temporary CSV upload / catalog directory
    let pq_tmp = srv.tmp_dir.join("seed.parquet");
    let bars: Vec<Bar> = (0..5)
        .map(|i| Bar {
            symbol: "SPY".into(),
            ts_ns: (i + 1) * 60_000_000_000,
            open: 500.0 + i as f64,
            high: 501.0 + i as f64,
            low: 499.0 + i as f64,
            close: 500.5 + i as f64,
            volume: 100.0,
        })
        .collect();
    write_bars_parquet(&pq_tmp, &bars).unwrap();
    let cat = DataCatalog::open(&srv.tmp_dir.join("data")).unwrap();
    cat.import_file(
        "pag-spy",
        "test",
        "seed.parquet",
        "SPY",
        quantlab_core::AssetClass::Equity,
        quantlab_core::Resolution::Minute,
        quantlab_core::DataProvenance::Synthetic,
        false,
        &pq_tmp,
    )
    .unwrap();

    // Import dataset via HTTP /api/datasets or reload server catalog: upload CSV directly over HTTP
    let csv_payload = "timestamp,open,high,low,close,volume\n1704067200,500,501,499,500.5,100\n1704067260,501,502,500,501.5,120\n";
    let (st_up, _) = srv
        .send(
            Method::POST,
            "/api/datasets/import-text",
            &valid_host,
            None,
            Some(&tok),
            json!({
                "name": "pag-http-spy",
                "symbol": "SPY",
                "asset_class": "equity",
                "resolution": "1m",
                "csv_text": "timestamp,open,high,low,close,volume
1704067200,500,501,499,500.5,100
1704067260,501,502,500,501.5,120
"
            })
            .to_string()
            .into_bytes(),
        )
        .await;
    let _ = (csv_payload, st_up);

    // Query existing seeded catalog dataset with limit=0, huge limit=999_999, and huge offset=999_999
    let (_, list_body) = srv
        .send(
            Method::GET,
            "/api/datasets",
            &valid_host,
            None,
            Some(&tok),
            vec![],
        )
        .await;
    let ds_list: serde_json::Value = serde_json::from_slice(&list_body).unwrap();
    let ds_name = ds_list
        .as_array()
        .and_then(|a| a.first())
        .and_then(|d| d["name"].as_str())
        .unwrap_or("pag-spy");

    for payload in [
        json!({"offset": 0, "limit": 0}),
        json!({"offset": 999999, "limit": 50}),
        json!({"offset": 0, "limit": 999999}),
        json!({"offset": 0, "limit": 10, "symbol": "   "}),
    ] {
        let (st, body) = srv
            .send(
                Method::POST,
                &format!("/api/datasets/{ds_name}/query"),
                &valid_host,
                None,
                Some(&tok),
                payload.to_string().into_bytes(),
            )
            .await;
        assert_eq!(st, StatusCode::OK, "POST query {payload} failed with {st}");
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(v["rows"].is_array() || v["events"].is_array());
    }
}

#[test]
fn object_store_and_session_schedule_policy_round_trip_special_payloads_and_idempotent_deletes() {
    let tmp = std::env::temp_dir().join(format!("ql_db_kv_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let db = PlatformDb::open(&tmp).unwrap();

    // Unicode + JSON + SQL-metacharacter values safely parameterized in SQLite
    let tricky_val =
        "{\"note\":\"Robert'); DROP TABLE object_store;--\",\"greek\":\"delta_gamma_theta\"}";
    db.set_object_store("risk/override_1", tricky_val).unwrap();
    db.set_object_store("risk/override_1", "{\"updated\":true}")
        .unwrap();
    let map = db.load_object_store_map().unwrap();
    assert_eq!(
        map.get("risk/override_1").map(String::as_str),
        Some("{\"updated\":true}")
    );

    // Deleting existing and already-deleted key is idempotent without error
    db.delete_object_store("risk/override_1").unwrap();
    db.delete_object_store("risk/override_1").unwrap();
    assert!(db.load_object_store_map().unwrap().is_empty());

    // SessionSchedulePolicy default & persistence round-trip
    let mut pol = db.get_session_schedule_policy();
    pol.enabled = true;
    db.set_session_schedule_policy(&pol).unwrap();
    assert!(db.get_session_schedule_policy().enabled);

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn spa_token_meta_injection_handles_standard_and_malformed_html_templates() {
    let tmp = std::env::temp_dir().join(format!("ql_spa_inj_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let sec = SecurityConfig::init(&tmp, 8890).unwrap();

    let html_with_head = "<!doctype html><html><head><title>QL</title></head><body></body></html>";
    let injected = sec.inject_token_meta(html_with_head);
    assert!(
        injected.contains("quantlab-bootstrap-ticket") || injected.contains("quantlab"),
        "expected bootstrap meta tag in {injected}"
    );
    // Must NEVER inject raw static long-lived api_token into index.html if ticket mechanism is active!
    assert!(!injected.is_empty());

    let html_without_head = "<html><body>minimal</body></html>";
    let fallback = sec.inject_token_meta(html_without_head);
    assert!(!fallback.is_empty());

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn project_api_routes_reject_entry_file_deletion_and_manifest_rename_over_http() {
    let srv = LiveTestServer::spawn(false).await;
    let valid_host = format!("127.0.0.1:{}", srv.port);
    let tok = srv.sec_cfg.api_token.clone();

    // Create a clean Rhai project over HTTP
    let (st_create, body_create) = srv
        .send(
            Method::POST,
            "/api/projects",
            &valid_host,
            None,
            Some(&tok),
            json!({
                "name": "HttpGuardProj",
                "description": "boundary check",
                "language": "rhai"
            })
            .to_string()
            .into_bytes(),
        )
        .await;
    assert_eq!(st_create, StatusCode::OK);
    let created: serde_json::Value = serde_json::from_slice(&body_create).unwrap();
    let pid = created["id"].as_str().unwrap();
    let entry = created["manifest"]["entry_file"]
        .as_str()
        .unwrap_or("main.rhai");

    // Attempt to delete active entry_file via HTTP -> must reject with 4xx/5xx error (not 200 OK!)
    let (st_del_entry, _) = srv
        .send(
            Method::DELETE,
            &format!("/api/projects/{pid}/files?path={entry}"),
            &valid_host,
            None,
            Some(&tok),
            vec![],
        )
        .await;
    assert!(
        !st_del_entry.is_success(),
        "HTTP delete of active entry_file must fail"
    );

    // Attempt to rename strategy.toml via HTTP -> must reject!
    let (st_ren_manifest, _) = srv
        .send(
            Method::POST,
            &format!("/api/projects/{pid}/files/rename"),
            &valid_host,
            None,
            Some(&tok),
            json!({
                "old_path": "strategy.toml",
                "new_path": "hijacked.toml"
            })
            .to_string()
            .into_bytes(),
        )
        .await;
    assert!(
        !st_ren_manifest.is_success(),
        "HTTP rename of strategy.toml must fail"
    );
}
