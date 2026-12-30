use axum::{
    body::Body,
    extract::State,
    http::{
        header::{
            AUTHORIZATION, CONTENT_SECURITY_POLICY, CONTENT_TYPE, COOKIE, HOST, ORIGIN,
            REFERRER_POLICY, SET_COOKIE, UPGRADE, X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
        },
        HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode,
    },
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use parking_lot::Mutex;
use quantlab_engine::REPORT_INLINE_SCRIPT;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tower_http::cors::{AllowOrigin, CorsLayer};
use uuid::Uuid;

pub const TOKEN_HEADER: &str = "x-quantlab-token";
pub const REQUESTED_WITH_HEADER: &str = "x-requested-with";
pub const SESSION_COOKIE_NAME: &str = "ql_session";
pub const BOOTSTRAP_TICKET_TTL: Duration = Duration::from_secs(15 * 60);

#[derive(Clone)]
pub struct SecurityConfig {
    pub api_token: String,
    pub server_port: u16,
    /// When false (default production mode), `GET /api/auth/session` refuses unauthenticated
    /// callers so local multi-user credential isolation remains bounded by `0600` / user-only ACLs
    /// on `data/.api_token`. Can be enabled explicitly via `QUANTLAB_DEV_BOOTSTRAP=1` if needed.
    pub allow_dev_session_bootstrap: bool,
    /// Single-use, short-TTL startup launch ticket redeemed once via
    /// `GET /api/auth/bootstrap?ticket=<secret>` to establish an `HttpOnly; SameSite=Strict` cookie.
    bootstrap_ticket: Arc<Mutex<Option<(String, Instant)>>>,
}

impl SecurityConfig {
    /// Initializes a 256-bit per-boot capability token (or uses `QUANTLAB_API_TOKEN` if set)
    /// and writes it to `<data_root>/.api_token` with strict owner-only permissions (`0600` on Unix,
    /// current-user SID ACL on Windows) so local CLI tools and Vite dev proxy can read it safely.
    pub fn init(data_root: &Path, server_port: u16) -> anyhow::Result<Self> {
        let token = std::env::var("QUANTLAB_API_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| s.len() >= 16)
            .unwrap_or_else(|| format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()));

        let allow_dev_session_bootstrap = std::env::var("QUANTLAB_DEV_BOOTSTRAP")
            .ok()
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);

        let ticket = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());

        fs::create_dir_all(data_root)?;
        let token_file = data_root.join(".api_token");
        if let Err(err) = write_restricted_token_file(&token_file, &token) {
            tracing::warn!(
                "Failed writing restricted token file {}: {err}",
                token_file.display()
            );
        }

        Ok(Self {
            api_token: token,
            server_port,
            allow_dev_session_bootstrap,
            bootstrap_ticket: Arc::new(Mutex::new(Some((
                ticket,
                Instant::now() + BOOTSTRAP_TICKET_TTL,
            )))),
        })
    }

    /// Returns the current unconsumed startup bootstrap ticket (if still unexpired).
    pub fn current_bootstrap_ticket(&self) -> Option<String> {
        let guard = self.bootstrap_ticket.lock();
        guard
            .as_ref()
            .filter(|(_, exp)| Instant::now() < *exp)
            .map(|(t, _)| t.clone())
    }

    /// Rotates and returns a fresh single-use bootstrap ticket with `ttl`.
    pub fn issue_bootstrap_ticket_with_ttl(&self, ttl: Duration) -> String {
        let ticket = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        *self.bootstrap_ticket.lock() = Some((ticket.clone(), Instant::now() + ttl));
        ticket
    }

    /// Validates and atomically consumes the one-time startup bootstrap ticket.
    pub fn consume_bootstrap_ticket(&self, candidate: &str) -> bool {
        let mut guard = self.bootstrap_ticket.lock();
        let Some((expected, expires_at)) = guard.as_ref() else {
            return false;
        };
        if Instant::now() >= *expires_at {
            *guard = None;
            return false;
        }
        if constant_time_eq(candidate.trim().as_bytes(), expected.as_bytes()) {
            *guard = None;
            true
        } else {
            false
        }
    }

    /// Returns true when the request headers carry a valid capability token via
    /// `X-QuantLab-Token`, `Authorization: Bearer`, or `ql_session` cookie.
    pub fn is_authenticated_headers(&self, headers: &HeaderMap) -> bool {
        let expected = self.api_token.as_bytes();
        let header_token_ok = headers
            .get(TOKEN_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(|t| constant_time_eq(t.trim().as_bytes(), expected))
            .unwrap_or(false)
            || headers
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|a| {
                    a.strip_prefix("Bearer ")
                        .or_else(|| a.strip_prefix("bearer "))
                })
                .map(|t| constant_time_eq(t.trim().as_bytes(), expected))
                .unwrap_or(false);

        let cookie_token_ok = extract_cookie_token(headers, SESSION_COOKIE_NAME)
            .map(|t| constant_time_eq(t.as_bytes(), expected))
            .unwrap_or(false);

        header_token_ok || cookie_token_ok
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

pub fn write_restricted_token_file(token_file: &Path, token: &str) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(token_file)?;
        f.write_all(token.as_bytes())?;
        f.flush()?;
        fs::set_permissions(token_file, fs::Permissions::from_mode(0o600))?;
        Ok(())
    }

    #[cfg(windows)]
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(token_file)?;
        f.write_all(token.as_bytes())?;
        f.flush()?;
        drop(f);
        restrict_windows_file_acl(token_file);
        Ok(())
    }

    #[cfg(not(any(unix, windows)))]
    {
        fs::write(token_file, token)
    }
}

#[cfg(windows)]
fn restrict_windows_file_acl(token_file: &Path) {
    use std::process::Command;

    let grantee = Command::new("whoami")
        .args(["/user", "/fo", "csv", "/nh"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            let line = String::from_utf8_lossy(&o.stdout);
            line.trim()
                .split(',')
                .nth(1)
                .map(|sid| sid.trim().trim_matches('"').to_string())
                .filter(|sid| sid.starts_with("S-1-"))
                .map(|sid| format!("*{sid}:(F)"))
        })
        .or_else(|| {
            std::env::var("USERNAME")
                .ok()
                .filter(|u| !u.trim().is_empty())
                .map(|u| format!("{}:(F)", u.trim()))
        });

    if let Some(grant_arg) = grantee {
        let _ = Command::new("icacls")
            .arg(token_file)
            .args(["/inheritance:r", "/grant:r", &grant_arg])
            .output();
    }
}

pub(crate) fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn csp_header_value() -> &'static HeaderValue {
    static CSP: OnceLock<HeaderValue> = OnceLock::new();
    CSP.get_or_init(|| {
        let digest = Sha256::digest(REPORT_INLINE_SCRIPT.as_bytes());
        let b64 = base64_encode(&digest);
        let policy = format!(
            "default-src 'self'; script-src 'self' 'sha256-{b64}'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self' ws://127.0.0.1:* ws://localhost:* ws://[::1]:*; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'"
        );
        HeaderValue::from_str(&policy)
            .unwrap_or_else(|_| HeaderValue::from_static("default-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'"))
    })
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

fn reject_json(status: StatusCode, msg: &str) -> Response {
    let mut resp = (status, Json(json!({ "error": msg }))).into_response();
    attach_hardening_headers(resp.headers_mut());
    resp
}

pub fn attach_hardening_headers(headers: &mut HeaderMap) {
    headers.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(CONTENT_SECURITY_POLICY, csp_header_value().clone());
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
}

/// 4-Layer Localhost Security Gate Middleware:
/// 1. Strict `Host` whitelist (blocks DNS Rebinding attacks such as `evil.rebind.network:8765`).
/// 2. Fetch Metadata (`Sec-Fetch-Site != cross-site`) & `Origin` loopback enforcement
///    (blocks drive-by cross-origin `fetch`, `multipart/form-data` simple-request CSRF, and CSWSH).
/// 3. Per-boot 256-bit capability token verification on `/api/*` and `/ws/*`
///    (transparent to browser UI via injected `<meta>` + `SameSite=Strict; HttpOnly` cookie;
///    WebSocket query-string tokens are disallowed to avoid URL/log leakage).
/// 4. Strict CSP (`default-src 'self'`, `object-src 'none'`, `base-uri 'self'`, `frame-ancestors 'none'`),
///    anti-framing, and `nosniff` response headers.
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

    // 3. Strict Loopback `Origin` Check whenever `Origin` is present
    let origin_header = headers.get(ORIGIN).and_then(|v| v.to_str().ok());
    let has_valid_loopback_origin = origin_header
        .map(|o| is_allowed_loopback_origin(o, sec.server_port))
        .unwrap_or(false);
    if origin_header.is_some() && !has_valid_loopback_origin {
        return reject_json(
            StatusCode::FORBIDDEN,
            "Blocked untrusted Origin header on local QuantLab engine",
        );
    }

    let is_api = path == "/api" || path.starts_with("/api/");
    let is_ws = path == "/ws"
        || path.starts_with("/ws/")
        || headers
            .get(UPGRADE)
            .and_then(|v| v.to_str().ok())
            .map(|u| u.eq_ignore_ascii_case("websocket"))
            .unwrap_or(false);

    // Let CORS preflight OPTIONS from verified loopback origins pass through to CorsLayer
    if method == Method::OPTIONS && (is_api || is_ws) {
        let mut resp = next.run(req).await;
        attach_hardening_headers(resp.headers_mut());
        return resp;
    }

    let expected = sec.api_token.as_bytes();
    let header_token_ok = headers
        .get(TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|t| constant_time_eq(t.trim().as_bytes(), expected))
        .unwrap_or(false)
        || headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|a| {
                a.strip_prefix("Bearer ")
                    .or_else(|| a.strip_prefix("bearer "))
            })
            .map(|t| constant_time_eq(t.trim().as_bytes(), expected))
            .unwrap_or(false);

    let cookie_token_ok = extract_cookie_token(headers, SESSION_COOKIE_NAME)
        .map(|t| constant_time_eq(t.as_bytes(), expected))
        .unwrap_or(false);

    // Single-use startup launch URL redemption (`GET /api/auth/bootstrap?ticket=<secret>`):
    // Exchanges the short-TTL ticket printed at server startup for an HttpOnly; SameSite=Strict
    // `ql_session` cookie and redirects (303) to `/` so the browser URL bar never retains the secret.
    if method == Method::GET && path == "/api/auth/bootstrap" {
        let ticket = req.uri().query().and_then(|q| {
            q.split('&').find_map(|pair| {
                let (k, v) = pair.split_once('=')?;
                if k == "ticket" {
                    Some(v.to_string())
                } else {
                    None
                }
            })
        });
        let Some(candidate) = ticket else {
            return reject_json(StatusCode::FORBIDDEN, "Missing startup bootstrap ticket");
        };
        if !sec.consume_bootstrap_ticket(&candidate) {
            return reject_json(
                StatusCode::FORBIDDEN,
                "Invalid, expired, or already-used startup bootstrap ticket",
            );
        }
        let mut resp = Response::builder()
            .status(StatusCode::SEE_OTHER)
            .header(axum::http::header::LOCATION, "/")
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::SEE_OTHER.into_response());
        if let Ok(cookie_val) = HeaderValue::from_str(&sec.session_cookie_header()) {
            resp.headers_mut().insert(SET_COOKIE, cookie_val);
        }
        attach_hardening_headers(resp.headers_mut());
        return resp;
    }

    // Session bootstrap & token exchange (`GET / POST /api/auth/session`):
    // By default in production mode, unauthenticated plaintext token bootstrap is DISABLED so
    // local OS multi-user isolation rests strictly on `0600` `data/.api_token` permissions.
    // Callers must either:
    //   a) already hold a valid token (e.g., Vite local dev proxy reading `data/.api_token` and
    //      injecting `X-QuantLab-Token`, an active `ql_session` cookie, or pasting the token into
    //      the Web UI prompt which posts to `POST /api/auth/session`), OR
    //   b) explicitly opt into dev bootstrap (`QUANTLAB_DEV_BOOTSTRAP=1`) with a verified loopback
    //      `Origin` and `X-Requested-With` header (GET only).
    if (method == Method::GET || method == Method::POST) && path == "/api/auth/session" {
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
        let dev_bootstrap_allowed =
            method == Method::GET && sec.allow_dev_session_bootstrap && has_valid_loopback_origin;
        if !(header_token_ok || cookie_token_ok || dev_bootstrap_allowed) {
            return reject_json(
                StatusCode::FORBIDDEN,
                "Unauthenticated /api/auth/session bootstrap is disabled; open the startup bootstrap URL or enter the token from data/.api_token",
            );
        }
        let mut resp = (
            StatusCode::OK,
            Json(json!({ "authenticated": true, "token": sec.api_token })),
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
        // Reject query-string `?token=...` on WebSockets and enforce a verified loopback `Origin`
        // whenever authenticating a WebSocket upgrade via the `ql_session` browser cookie.
        if is_ws && !header_token_ok && !has_valid_loopback_origin {
            return reject_json(
                StatusCode::FORBIDDEN,
                "WebSocket upgrade using session cookie requires a verified loopback Origin header",
            );
        }

        let is_safe_read = matches!(method, Method::GET | Method::HEAD);

        // State-mutating requests (POST / PUT / DELETE / PATCH) require an explicit custom header
        // (`X-QuantLab-Token`, `Authorization: Bearer`, or `ql_session` cookie + `X-Requested-With`)
        // so HTML `<form>` / `multipart/form-data` simple requests can NEVER ride a cookie.
        let has_requested_with = headers.contains_key(REQUESTED_WITH_HEADER);
        let authorized = if is_safe_read {
            header_token_ok || cookie_token_ok
        } else {
            header_token_ok || (cookie_token_ok && has_requested_with)
        };

        if !authorized {
            return reject_json(
                StatusCode::UNAUTHORIZED,
                "Missing or invalid QuantLab local session token (open the startup bootstrap URL or paste the token from data/.api_token)",
            );
        }
    }

    let mut resp = next.run(req).await;
    attach_hardening_headers(resp.headers_mut());
    resp
}

/// Serves static SPA assets and `index.html`.
/// Security invariant: `<meta name="quantlab-csrf-token">` and `Set-Cookie: ql_session=...` are
/// injected ONLY when the caller already presents a valid `ql_session` cookie, `X-QuantLab-Token`,
/// or `Authorization: Bearer` token. Unauthenticated `GET /` receives plain HTML with no secrets.
pub async fn serve_spa_or_static(
    web_dist: PathBuf,
    sec: Arc<SecurityConfig>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> Response {
    let rel = uri.path().trim_start_matches('/');
    if rel.starts_with("api/") || rel.starts_with("ws/") {
        return (StatusCode::NOT_FOUND, "API route not found").into_response();
    }
    if !rel.is_empty() && !rel.contains("..") {
        let candidate = web_dist.join(rel);
        if candidate.is_file()
            && candidate.file_name().and_then(|n| n.to_str()) != Some("index.html")
        {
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
            if sec.is_authenticated_headers(&headers) {
                let injected_html = sec.inject_token_meta(&raw_html);
                let mut resp =
                    (StatusCode::OK, axum::response::Html(injected_html)).into_response();
                if let Ok(cookie_val) = HeaderValue::from_str(&sec.session_cookie_header()) {
                    resp.headers_mut().insert(SET_COOKIE, cookie_val);
                }
                attach_hardening_headers(resp.headers_mut());
                resp
            } else {
                let mut resp = (StatusCode::OK, axum::response::Html(raw_html)).into_response();
                attach_hardening_headers(resp.headers_mut());
                resp
            }
        }
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Missing web/dist/index.html",
        )
            .into_response(),
    }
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

    async fn spawn_test_server_with_cfg(
        token: &str,
        allow_dev_bootstrap: bool,
    ) -> (u16, Arc<SecurityConfig>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let sec = Arc::new(SecurityConfig {
            api_token: token.to_string(),
            server_port: port,
            allow_dev_session_bootstrap: allow_dev_bootstrap,
            bootstrap_ticket: Arc::new(Mutex::new(Some((
                "boot_ticket_once_123456".to_string(),
                Instant::now() + BOOTSTRAP_TICKET_TTL,
            )))),
        });
        let sec_ret = sec.clone();
        let app = Router::new()
            .route(
                "/api/health",
                get(|| async { Json(json!({ "status": "ok" })) }),
            )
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
            .route("/ws/engine", get(|| async { "ws-ok" }))
            .layer(build_loopback_cors_layer(port))
            .layer(middleware::from_fn_with_state(sec, localhost_security_gate));

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (port, sec_ret)
    }

    async fn spawn_test_server(token: &str) -> u16 {
        spawn_test_server_with_cfg(token, false).await.0
    }

    async fn send_raw_http(port: u16, raw_req: &str) -> String {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(raw_req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        resp
    }

    #[test]
    fn token_file_created_with_strict_owner_only_permissions() {
        let dir = std::env::temp_dir().join(format!("ql_sec_perm_{}", Uuid::new_v4()));
        let sec = SecurityConfig::init(&dir, 8765).unwrap();
        let token_path = dir.join(".api_token");
        let saved = fs::read_to_string(&token_path).unwrap();
        assert_eq!(saved, sec.api_token);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&token_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(
                mode, 0o600,
                "Expected 0600 permissions on .api_token, got {mode:o}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn blocks_malicious_webpage_cors_preflight_and_never_emits_wildcard() {
        let port = spawn_test_server("test_secret_token_1234567890").await;
        let raw = format!(
            "OPTIONS /api/projects HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: https://evil-attacker.example\r\nAccess-Control-Request-Method: POST\r\nConnection: close\r\n\r\n"
        );
        let resp = send_raw_http(port, &raw).await;
        assert!(
            resp.starts_with("HTTP/1.1 403"),
            "Expected 403, got: {resp}"
        );
        assert!(
            !resp
                .to_ascii_lowercase()
                .contains("access-control-allow-origin: *"),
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
        assert!(
            resp.starts_with("HTTP/1.1 403"),
            "Expected 403 on DNS rebinding Host, got: {resp}"
        );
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

        // 5. Unauthenticated /api/auth/session from local process without token is blocked -> 403
        let r5 = send_raw_http(
            port,
            &format!(
                "GET /api/auth/session HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Requested-With: QuantLabWorkstation\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(
            r5.starts_with("HTTP/1.1 403"),
            "Expected 403 on unauthenticated /api/auth/session, got: {r5}"
        );
    }

    #[tokio::test]
    async fn allows_legitimate_workstation_ui_ws_origin_guard_and_strict_csp() {
        let token = "test_secret_token_1234567890";
        let port = spawn_test_server(token).await;

        // 1. Legitimate SPA mutation with X-QuantLab-Token + loopback Origin -> 200 OK + expanded CSP
        let r1 = send_raw_http(
            port,
            &format!(
                "POST /api/projects HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\nX-QuantLab-Token: {token}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            ),
        )
        .await;
        assert!(r1.starts_with("HTTP/1.1 200"), "Expected 200, got: {r1}");
        let r1_low = r1.to_ascii_lowercase();
        assert!(r1_low.contains("x-frame-options: deny"));
        assert!(r1_low.contains("default-src 'self'"));
        assert!(r1_low.contains("object-src 'none'"));
        assert!(r1_low.contains("base-uri 'self'"));
        assert!(r1_low.contains("frame-ancestors 'none'"));

        // 2. Standalone HTML Tearsheet opened in a new browser tab carries SameSite=Strict cookie -> 200 OK
        let r2 = send_raw_http(
            port,
            &format!(
                "GET /api/backtests/run-123/report.html HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nCookie: ql_session={token}\r\nSec-Fetch-Site: same-origin\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(r2.starts_with("HTTP/1.1 200"), "Expected 200, got: {r2}");

        // 3. Vite dev proxy injecting X-QuantLab-Token can bootstrap session cookie -> 200 OK
        let r3_proxy = send_raw_http(
            port,
            &format!(
                "GET /api/auth/session HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Requested-With: QuantLabWorkstation\r\nX-QuantLab-Token: {token}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(
            r3_proxy.starts_with("HTTP/1.1 200"),
            "Expected 200 with proxy-injected token, got: {r3_proxy}"
        );

        // 4. WebSocket query token `?token=` is rejected, and cookie-authenticated WS requires loopback Origin
        let r4_query = send_raw_http(
            port,
            &format!(
                "GET /ws/engine?token={token} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(
            r4_query.starts_with("HTTP/1.1 401"),
            "WS query token must be rejected, got: {r4_query}"
        );

        let r4_no_origin = send_raw_http(
            port,
            &format!(
                "GET /ws/engine HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nCookie: ql_session={token}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(
            r4_no_origin.starts_with("HTTP/1.1 403"),
            "Cookie WS without Origin must be 403, got: {r4_no_origin}"
        );

        let r4_valid_ws = send_raw_http(
            port,
            &format!(
                "GET /ws/engine HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://127.0.0.1:{port}\r\nCookie: ql_session={token}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(
            r4_valid_ws.starts_with("HTTP/1.1 200"),
            "Cookie WS with loopback Origin must pass, got: {r4_valid_ws}"
        );
    }
}
