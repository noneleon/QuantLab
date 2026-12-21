use axum::{
    body::Body,
    extract::State,
    http::{
        header::{
            AUTHORIZATION, CONTENT_SECURITY_POLICY, CONTENT_TYPE, COOKIE, HOST, ORIGIN,
            SET_COOKIE, X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
        },
        HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, Uri,
    },
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use tower_http::cors::{AllowOrigin, CorsLayer};
use uuid::Uuid;

pub const TOKEN_HEADER: &str = "x-quantlab-token";
pub const REQUESTED_WITH_HEADER: &str = "x-requested-with";
pub const SESSION_COOKIE_NAME: &str = "ql_session";

#[derive(Clone)]
pub struct SecurityConfig {
    pub api_token: String,
    pub server_port: u16,
}

impl SecurityConfig {
    /// Initializes a 256-bit per-boot capability token (or uses `QUANTLAB_API_TOKEN` if set)
    /// and writes it to `<data_root>/.api_token` so local CLI tools and Vite dev proxy can read it seamlessly.
    pub fn init(data_root: &Path, server_port: u16) -> anyhow::Result<Self> {
        let token = std::env::var("QUANTLAB_API_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| s.len() >= 16)
            .unwrap_or_else(|| {
                format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
            });

        let _ = fs::create_dir_all(data_root);
        let token_file = data_root.join(".api_token");
        let _ = fs::write(&token_file, &token);

        Ok(Self {
            api_token: token,
            server_port,
        })
    }

    pub fn session_cookie_header(&self) -> String {
        format!(
            "{}={}; HttpOnly; SameSite=Strict; Path=/",
            SESSION_COOKIE_NAME, self.api_token
        )
    }

    pub fn inject_token_meta(&self, html: &str) -> String {
        let meta_tag = format!(
            "<meta name=\"quantlab-csrf-token\" content=\"{}\" />",
            self.api_token
        );
        if let Some(idx) = html.find("</head>") {
            let mut out = String::with_capacity(html.len() + meta_tag.len() + 8);
            out.push_str(&html[..idx]);
            out.push_str("    ");
            out.push_str(&meta_tag);
            out.push('\n');
            out.push_str(&html[idx..]);
            out
        } else {
            format!("{meta_tag}\n{html}")
        }
    }
}

/// Constant-time byte slice equality to prevent token timing attacks.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Validates that the HTTP `Host` header strictly names a local loopback address
/// on the expected server port (or local Vite dev proxy port 5173), blocking DNS rebinding attacks.
pub fn is_allowed_loopback_host(host_raw: &str, server_port: u16) -> bool {
    let h = host_raw.trim().to_ascii_lowercase();
    if h.is_empty() {
        return false;
    }
    let allowed_ports = [server_port, 5173];
    if h == "localhost" || h == "127.0.0.1" || h == "[::1]" {
        return true;
    }
    for p in allowed_ports {
        if h == format!("127.0.0.1:{p}")
            || h == format!("localhost:{p}")
            || h == format!("[::1]:{p}")
        {
            return true;
        }
    }
    false
}

/// Validates that an `Origin` header strictly belongs to the local QuantLab loopback origin
/// (or local Vite dev server on 5173). Rejects `null` and all external web origins.
pub fn is_allowed_loopback_origin(origin_raw: &str, server_port: u16) -> bool {
    let o = origin_raw.trim().to_ascii_lowercase();
    let allowed_ports = [server_port, 5173];
    for p in allowed_ports {
        if o == format!("http://127.0.0.1:{p}")
            || o == format!("http://localhost:{p}")
            || o == format!("http://[::1]:{p}")
        {
            return true;
        }
    }
    false
}

pub fn build_loopback_cors_layer(server_port: u16) -> CorsLayer {
    CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(move |origin: &HeaderValue, _| {
            origin
                .to_str()
                .map(|s| is_allowed_loopback_origin(s, server_port))
                .unwrap_or(false)
        }))
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            CONTENT_TYPE,
            AUTHORIZATION,
            HeaderName::from_static(TOKEN_HEADER),
            HeaderName::from_static(REQUESTED_WITH_HEADER),
        ])
        .allow_credentials(true)
}

fn extract_cookie_token<'a>(headers: &'a HeaderMap, cookie_name: &str) -> Option<&'a str> {
    for val in headers.get_all(COOKIE) {
        let Ok(raw) = val.to_str() else { continue };
        for part in raw.split(';') {
            let trimmed = part.trim();
            if let Some((k, v)) = trimmed.split_once('=') {
                if k.trim() == cookie_name {
                    return Some(v.trim());
                }
            }
        }
    }
    None
}

fn extract_query_token(uri: &Uri) -> Option<String> {
    let q = uri.query()?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == "token" && !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn reject_json(status: StatusCode, msg: &str) -> Response {
    let mut resp = (status, Json(json!({ "error": msg }))).into_response();
    attach_hardening_headers(resp.headers_mut());
    resp
}

pub fn attach_hardening_headers(headers: &mut HeaderMap) {
    headers.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("frame-ancestors 'none'"),
    );
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
}

/// 4-Layer Localhost Security Gate Middleware:
/// 1. Strict `Host` whitelist (blocks DNS Rebinding attacks such as `evil.rebind.network:8765`).
/// 2. Fetch Metadata (`Sec-Fetch-Site != cross-site`) & `Origin` loopback enforcement
///    (blocks drive-by cross-origin `fetch`, `multipart/form-data` simple-request CSRF, and CSWSH).
/// 3. Per-boot 256-bit capability token verification on `/api/*` and `/ws/*`
///    (transparent to browser UI via injected `<meta>` + `SameSite=Strict; HttpOnly` cookie).
/// 4. Anti-framing & `nosniff` response headers (`X-Frame-Options: DENY`, `frame-ancestors 'none'`).
pub async fn localhost_security_gate(
    State(sec): State<Arc<SecurityConfig>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let headers = req.headers();
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    // 1. Mandatory Loopback Host Header Check (DNS Rebinding Defense)
    let host_ok = headers
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .map(|h| is_allowed_loopback_host(h, sec.server_port))
        .unwrap_or(false);
    if !host_ok {
        return reject_json(
            StatusCode::FORBIDDEN,
            "Blocked by QuantLab DNS rebinding guard: untrusted or missing Host header",
        );
    }

    // 2. Fetch Metadata `Sec-Fetch-Site` Check (Browser-enforced cross-site request blocker)
    if let Some(sfs) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok()) {
        if sfs.eq_ignore_ascii_case("cross-site") {
            return reject_json(
                StatusCode::FORBIDDEN,
                "Blocked cross-site browser request to local QuantLab engine",
            );
        }
    }

    // 3. Strict Loopback `Origin` Check whenever `Origin` is present (CORS, POST/PUT/DELETE, WebSockets)
    if let Some(origin) = headers.get(ORIGIN).and_then(|v| v.to_str().ok()) {
        if !is_allowed_loopback_origin(origin, sec.server_port) {
            return reject_json(
                StatusCode::FORBIDDEN,
                "Blocked untrusted Origin header on local QuantLab engine",
            );
        }
    }

    let is_api = path == "/api" || path.starts_with("/api/");
    let is_ws = path == "/ws" || path.starts_with("/ws/");

    // Let CORS preflight OPTIONS from verified loopback origins pass through to CorsLayer
    if method == Method::OPTIONS && (is_api || is_ws) {
        let mut resp = next.run(req).await;
        attach_hardening_headers(resp.headers_mut());
        return resp;
    }

    // Same-origin / Vite-dev-proxy session bootstrap (`GET /api/auth/session`):
    // Strictly requires loopback Host + non-cross-site Sec-Fetch-Site + loopback Origin + custom
    // `X-Requested-With` header (which HTML tags/<script>/<form> cannot set, and cross-origin
    // fetch cannot send without failing CORS preflight above).
    if method == Method::GET && path == "/api/auth/session" {
        let rwith_ok = headers
            .get(REQUESTED_WITH_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false);
        if !rwith_ok {
            return reject_json(
                StatusCode::FORBIDDEN,
                "Session bootstrap requires custom X-Requested-With header from local QuantLab UI",
            );
        }
        let mut resp = (
            StatusCode::OK,
            Json(json!({ "token": sec.api_token })),
        )
            .into_response();
        if let Ok(cookie_val) = HeaderValue::from_str(&sec.session_cookie_header()) {
            resp.headers_mut().insert(SET_COOKIE, cookie_val);
        }
        attach_hardening_headers(resp.headers_mut());
        return resp;
    }

    // 4. Capability Token Enforcement on `/api/*` and `/ws/*`
    //    (Allows unauthenticated local loopback readiness check ONLY on read-only `GET /api/health`
    //    after passing Host, Origin, and Sec-Fetch-Site checks above.)
    let is_health_probe = method == Method::GET && path == "/api/health";
    if (is_api || is_ws) && !is_health_probe {
        let expected = sec.api_token.as_bytes();

        let header_token_ok = headers
            .get(TOKEN_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(|t| constant_time_eq(t.trim().as_bytes(), expected))
            .unwrap_or(false)
            || headers
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|a| a.strip_prefix("Bearer ").or_else(|| a.strip_prefix("bearer ")))
                .map(|t| constant_time_eq(t.trim().as_bytes(), expected))
                .unwrap_or(false);

        let cookie_token_ok = extract_cookie_token(headers, SESSION_COOKIE_NAME)
            .map(|t| constant_time_eq(t.as_bytes(), expected))
            .unwrap_or(false);

        let ws_query_token_ok = is_ws
            && extract_query_token(req.uri())
                .map(|t| constant_time_eq(t.as_bytes(), expected))
                .unwrap_or(false);

        let is_safe_read = matches!(method, Method::GET | Method::HEAD);

        // State-mutating requests (POST / PUT / DELETE / PATCH) require an explicit custom header
        // (`X-QuantLab-Token`, `Authorization: Bearer`, or `ql_session` cookie + `X-Requested-With`)
        // so HTML `<form>` / `multipart/form-data` simple requests can NEVER ride a cookie.
        let has_requested_with = headers.contains_key(REQUESTED_WITH_HEADER);
        let authorized = if is_safe_read {
            header_token_ok || cookie_token_ok || ws_query_token_ok
        } else {
            header_token_ok || (cookie_token_ok && has_requested_with)
        };

        if !authorized {
            return reject_json(
                StatusCode::UNAUTHORIZED,
                "Missing or invalid QuantLab local session token (open http://127.0.0.1:8765 in browser or pass X-QuantLab-Token from data/.api_token)",
            );
        }
    }

    let mut resp = next.run(req).await;
    attach_hardening_headers(resp.headers_mut());
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        middleware,
        routing::{get, post, put},
        Router,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    async fn spawn_test_server(token: &str) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let sec = Arc::new(SecurityConfig {
            api_token: token.to_string(),
            server_port: port,
        });
        let app = Router::new()
            .route("/api/health", get(|| async { Json(json!({ "status": "ok" })) }))
            .route(
                "/api/projects",
                get(|| async { Json(json!({ "projects": [] })) })
                    .post(|| async { Json(json!({ "created": true })) }),
            )
            .route(
                "/api/projects/{id}/files",
                put(|| async { Json(json!({ "written": true })) }),
            )
            .route(
                "/api/backtests",
                post(|| async { Json(json!({ "executed": true })) }),
            )
            .route(
                "/api/backtests/{id}/report.html",
                get(|| async { "<html>report</html>" }),
            )
            .layer(build_loopback_cors_layer(port))
            .layer(middleware::from_fn_with_state(sec, localhost_security_gate));

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        port
    }

    async fn send_raw_http(port: u16, raw_req: &str) -> String {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(raw_req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        resp
    }

    #[tokio::test]
    async fn blocks_malicious_webpage_cors_preflight_and_never_emits_wildcard() {
        let port = spawn_test_server("test_secret_token_1234567890").await;
        let raw = format!(
            "OPTIONS /api/projects HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: https://evil-attacker.example\r\nAccess-Control-Request-Method: POST\r\nConnection: close\r\n\r\n"
        );
        let resp = send_raw_http(port, &raw).await;
        assert!(resp.starts_with("HTTP/1.1 403"), "Expected 403, got: {resp}");
        assert!(
            !resp.to_ascii_lowercase().contains("access-control-allow-origin: *"),
            "Must never emit wildcard CORS header"
        );
    }

    #[tokio::test]
    async fn blocks_dns_rebinding_spoofed_host_header() {
        let token = "test_secret_token_1234567890";
        let port = spawn_test_server(token).await;
        let raw = format!(
            "POST /api/projects HTTP/1.1\r\nHost: rebind.attacker.example:{port}\r\nX-QuantLab-Token: {token}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
        );
        let resp = send_raw_http(port, &raw).await;
        assert!(resp.starts_with("HTTP/1.1 403"), "Expected 403 on DNS rebinding Host, got: {resp}");
    }

    #[tokio::test]
    async fn blocks_cross_site_drive_by_rce_chain_and_unauthenticated_mutations() {
        let token = "test_secret_token_1234567890";
        let port = spawn_test_server(token).await;

        // 1. Cross-origin POST /api/projects -> 403 Forbidden
        let r1 = send_raw_http(
            port,
            &format!(
                "POST /api/projects HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: https://malicious.site\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            ),
        )
        .await;
        assert!(r1.starts_with("HTTP/1.1 403"), "Expected 403, got: {r1}");

        // 2. Sec-Fetch-Site: cross-site without Origin -> 403 Forbidden
        let r2 = send_raw_http(
            port,
            &format!(
                "POST /api/backtests HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nSec-Fetch-Site: cross-site\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            ),
        )
        .await;
        assert!(r2.starts_with("HTTP/1.1 403"), "Expected 403, got: {r2}");

        // 3. Local PUT /api/projects/demo/files missing capability token -> 401 Unauthorized
        let r3 = send_raw_http(
            port,
            &format!(
                "PUT /api/projects/demo/files HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            ),
        )
        .await;
        assert!(r3.starts_with("HTTP/1.1 401"), "Expected 401, got: {r3}");

        // 4. Cookie-only POST without X-Requested-With / X-QuantLab-Token -> 401 Unauthorized
        let r4 = send_raw_http(
            port,
            &format!(
                "POST /api/backtests HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nCookie: ql_session={token}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            ),
        )
        .await;
        assert!(r4.starts_with("HTTP/1.1 401"), "Expected 401, got: {r4}");
    }

    #[tokio::test]
    async fn allows_legitimate_workstation_ui_and_report_tab_seamlessly() {
        let token = "test_secret_token_1234567890";
        let port = spawn_test_server(token).await;

        // 1. Legitimate SPA mutation with X-QuantLab-Token + loopback Origin -> 200 OK
        let r1 = send_raw_http(
            port,
            &format!(
                "POST /api/projects HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\nX-QuantLab-Token: {token}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            ),
        )
        .await;
        assert!(r1.starts_with("HTTP/1.1 200"), "Expected 200, got: {r1}");
        assert!(r1.to_ascii_lowercase().contains("x-frame-options: deny"));

        // 2. Standalone HTML Tearsheet opened in a new browser tab carries SameSite=Strict cookie -> 200 OK
        let r2 = send_raw_http(
            port,
            &format!(
                "GET /api/backtests/run-123/report.html HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nCookie: ql_session={token}\r\nSec-Fetch-Site: same-origin\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(r2.starts_with("HTTP/1.1 200"), "Expected 200, got: {r2}");

        // 3. Session bootstrap blocked without X-Requested-With or from cross-origin, allowed for local UI
        let r3_bad = send_raw_http(
            port,
            &format!(
                "GET /api/auth/session HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(r3_bad.starts_with("HTTP/1.1 403"), "Expected 403 without X-Requested-With, got: {r3_bad}");

        let r3_cross = send_raw_http(
            port,
            &format!(
                "GET /api/auth/session HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: https://evil.example\r\nX-Requested-With: QuantLabWorkstation\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(r3_cross.starts_with("HTTP/1.1 403"), "Expected 403 on cross-origin bootstrap, got: {r3_cross}");

        let r3_ok = send_raw_http(
            port,
            &format!(
                "GET /api/auth/session HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Requested-With: QuantLabWorkstation\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(r3_ok.starts_with("HTTP/1.1 200"), "Expected 200 for local UI bootstrap, got: {r3_ok}");
    }
}
