use anyhow::{anyhow, bail, Context, Result};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{HeaderName, HeaderValue};
use hyper::{Method, Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

const DEFAULT_TIMEOUT_SECS: u64 = 15;
const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const USER_AGENT: &str = "QuantLab/3.6.0";

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
    pub headers: BTreeMap<String, String>,
}

impl HttpResponse {
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    pub fn text_lossy(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    /// Parses `Retry-After` seconds header (integer or float seconds).
    pub fn retry_after_secs(&self) -> Option<f64> {
        self.header("retry-after")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|s| s.is_finite() && *s >= 0.0)
    }

    /// Parses Binance's `X-MBX-USED-WEIGHT-1M` rate-limit utilization header.
    pub fn binance_used_weight_1m(&self) -> Option<u32> {
        self.header("x-mbx-used-weight-1m")
            .and_then(|v| v.trim().parse::<u32>().ok())
    }
}

/// Lightweight per-venue token-bucket rate limiter tracking `HTTP 429` backoff and
/// Binance `X-MBX-USED-WEIGHT-1M` utilization telemetry for Prometheus export.
#[derive(Debug, Clone)]
struct VenueBucket {
    tokens: f64,
    capacity: f64,
    refill_per_sec: f64,
    last_refill: Instant,
    backoff_until: Option<Instant>,
    used_weight_1m: u32,
    weight_limit_1m: u32,
    throttled_429_count: u64,
}

impl VenueBucket {
    fn new(capacity: f64, refill_per_sec: f64, weight_limit_1m: u32) -> Self {
        Self {
            tokens: capacity,
            capacity,
            refill_per_sec,
            last_refill: Instant::now(),
            backoff_until: None,
            used_weight_1m: 0,
            weight_limit_1m,
            throttled_429_count: 0,
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
            self.last_refill = now;
        }
    }

    fn utilization(&self) -> f64 {
        if self.weight_limit_1m > 0 && self.used_weight_1m > 0 {
            (self.used_weight_1m as f64 / self.weight_limit_1m as f64).clamp(0.0, 1.0)
        } else if self.capacity > 0.0 {
            (1.0 - self.tokens / self.capacity).clamp(0.0, 1.0)
        } else {
            0.0
        }
    }
}

/// Global per-venue token-bucket rate limiter registry shared across REST broker adapters.
pub struct VenueRateLimiter {
    buckets: Mutex<HashMap<String, VenueBucket>>,
}

impl VenueRateLimiter {
    pub fn global() -> &'static Self {
        static LIM: OnceLock<VenueRateLimiter> = OnceLock::new();
        LIM.get_or_init(|| Self {
            buckets: Mutex::new(HashMap::new()),
        })
    }

    fn defaults_for(venue_key: &str) -> (f64, f64, u32) {
        match venue_key.to_ascii_lowercase().as_str() {
            k if k.contains("binance") => (20.0, 10.0, 1200),
            k if k.contains("bybit") => (20.0, 10.0, 600),
            k if k.contains("okx") => (20.0, 10.0, 600),
            k if k.contains("deribit") => (15.0, 8.0, 500),
            k if k.contains("alpaca") => (15.0, 3.0, 200),
            k if k.contains("edgar") || k.contains("sec") => (8.0, 8.0, 480),
            _ => (20.0, 10.0, 600),
        }
    }

    pub async fn acquire(&self, venue_key: &str) {
        let key = venue_key.trim().to_ascii_lowercase();
        let sleep_dur = {
            let mut guard = self.buckets.lock();
            let (cap, rate, wlim) = Self::defaults_for(&key);
            let b = guard
                .entry(key)
                .or_insert_with(|| VenueBucket::new(cap, rate, wlim));
            let now = Instant::now();
            b.refill(now);
            let mut wait = Duration::ZERO;
            if let Some(until) = b.backoff_until {
                if until > now {
                    wait = wait.max(until.duration_since(now));
                }
            }
            if b.tokens >= 1.0 {
                b.tokens -= 1.0;
            } else if b.refill_per_sec > 0.0 {
                let needed = (1.0 - b.tokens) / b.refill_per_sec;
                b.tokens = 0.0;
                wait = wait.max(Duration::from_secs_f64(needed.min(5.0)));
            }
            wait
        };
        if !sleep_dur.is_zero() {
            tokio::time::sleep(sleep_dur.min(Duration::from_secs(10))).await;
        }
    }

    pub fn record_response(&self, venue_key: &str, resp: &HttpResponse) {
        let key = venue_key.trim().to_ascii_lowercase();
        let mut guard = self.buckets.lock();
        let (cap, rate, wlim) = Self::defaults_for(&key);
        let b = guard
            .entry(key)
            .or_insert_with(|| VenueBucket::new(cap, rate, wlim));
        if let Some(w) = resp.binance_used_weight_1m() {
            b.used_weight_1m = w;
            if w as f64 >= (b.weight_limit_1m as f64) * 0.85 {
                let pause = Duration::from_millis(500);
                b.backoff_until = Some(Instant::now() + pause);
            }
        }
        if resp.status == 429 || resp.status == 418 {
            b.throttled_429_count = b.throttled_429_count.saturating_add(1);
            let secs = resp.retry_after_secs().unwrap_or(1.0).clamp(0.05, 15.0);
            b.backoff_until = Some(Instant::now() + Duration::from_secs_f64(secs));
        }
    }

    /// Returns `(venue_key, utilization_0_to_1, used_weight_1m, throttled_429_count)`.
    pub fn snapshot_metrics(&self) -> Vec<(String, f64, u32, u64)> {
        self.buckets
            .lock()
            .iter()
            .map(|(k, b)| {
                (
                    k.clone(),
                    b.utilization(),
                    b.used_weight_1m,
                    b.throttled_429_count,
                )
            })
            .collect()
    }
}

/// Executes an HTTP request through the per-venue token-bucket limiter with automatic
/// `HTTP 429` / `Retry-After` exponential backoff retry (up to `max_retries` extra attempts).
pub async fn http_request_with_retry(
    venue_key: &str,
    method: &str,
    url: &str,
    headers: &[(&str, &str)],
    body: Option<Vec<u8>>,
    timeout_duration: Option<Duration>,
    max_retries: usize,
) -> Result<HttpResponse> {
    let mut attempt = 0usize;
    loop {
        VenueRateLimiter::global().acquire(venue_key).await;
        let resp = http_request(method, url, headers, body.clone(), timeout_duration).await?;
        VenueRateLimiter::global().record_response(venue_key, &resp);
        if resp.status == 429 && attempt < max_retries {
            let base_ms = (150u64 << attempt.min(6)).min(4_000);
            let wait = resp
                .retry_after_secs()
                .map(|s| Duration::from_secs_f64(s.clamp(0.02, 5.0)))
                .unwrap_or_else(|| Duration::from_millis(base_ms));
            tokio::time::sleep(wait).await;
            attempt += 1;
            continue;
        }
        return Ok(resp);
    }
}

#[allow(deprecated)]
fn tls_connector() -> &'static TlsConnector {
    static CONNECTOR: OnceLock<TlsConnector> = OnceLock::new();
    CONNECTOR.get_or_init(|| {
        let mut root_store = RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let cfg =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .expect("valid default TLS versions")
                .with_root_certificates(root_store)
                .with_no_client_auth();
        TlsConnector::from(Arc::new(cfg))
    })
}

/// Pure-Rust async HTTP/HTTPS client (`hyper` + `tokio-rustls` + `webpki-roots`)
/// shared by live broker REST adapters and the multi-channel ops alerting dispatcher.
pub async fn http_request(
    method: &str,
    url: &str,
    headers: &[(&str, &str)],
    body: Option<Vec<u8>>,
    timeout_duration: Option<Duration>,
) -> Result<HttpResponse> {
    let uri: Uri = url
        .parse()
        .with_context(|| format!("Invalid HTTP URL: {url}"))?;
    let scheme = uri
        .scheme_str()
        .ok_or_else(|| anyhow!("HTTP URL missing scheme: {url}"))?;
    let host = uri
        .host()
        .ok_or_else(|| anyhow!("HTTP URL missing host: {url}"))?
        .to_string();
    let port = uri.port_u16().unwrap_or(match scheme {
        "https" => 443,
        "http" => 80,
        other => bail!("Unsupported HTTP scheme '{other}'"),
    });
    let path_and_query = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
    let host_header = if (scheme == "https" && port == 443) || (scheme == "http" && port == 80) {
        host.clone()
    } else {
        format!("{host}:{port}")
    };

    let parsed_method = Method::from_bytes(method.as_bytes())
        .with_context(|| format!("Invalid HTTP method '{method}'"))?;

    let mut builder = Request::builder()
        .method(parsed_method)
        .uri(path_and_query)
        .header("Host", &host_header)
        .header("User-Agent", USER_AGENT)
        .header("Accept", "application/json, */*")
        .header("Connection", "close");

    for (k, v) in headers {
        let name = HeaderName::from_bytes(k.as_bytes())
            .with_context(|| format!("Invalid HTTP header name '{k}'"))?;
        let val = HeaderValue::from_str(v)
            .with_context(|| format!("Invalid HTTP header value for '{k}'"))?;
        builder = builder.header(name, val);
    }

    let payload = body.unwrap_or_default();
    if !payload.is_empty() {
        builder = builder.header("Content-Length", payload.len().to_string());
    }
    let req = builder
        .body(Full::new(Bytes::from(payload)))
        .context("Failed constructing HTTP request")?;

    let dur = timeout_duration.unwrap_or_else(|| Duration::from_secs(DEFAULT_TIMEOUT_SECS));
    timeout(dur, execute_once(scheme, &host, port, req))
        .await
        .map_err(|_| {
            anyhow!(
                "HTTP {method} timed out after {}s for {host}",
                dur.as_secs()
            )
        })?
}

async fn execute_once(
    scheme: &str,
    host: &str,
    port: u16,
    req: Request<Full<Bytes>>,
) -> Result<HttpResponse> {
    let tcp = TcpStream::connect((host, port))
        .await
        .with_context(|| format!("TCP connect failed to {host}:{port}"))?;

    let mut resp = match scheme {
        "https" => {
            let server_name = ServerName::try_from(host.to_string())
                .map_err(|_| anyhow!("Invalid TLS server name '{host}'"))?;
            let tls_stream = tls_connector()
                .connect(server_name, tcp)
                .await
                .with_context(|| format!("TLS handshake failed with {host}:{port}"))?;
            let io = TokioIo::new(tls_stream);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
                .await
                .context("HTTP/1.1 TLS handshake failed")?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
                .send_request(req)
                .await
                .context("HTTPS request send failed")?
        }
        "http" => {
            let io = TokioIo::new(tcp);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
                .await
                .context("HTTP/1.1 handshake failed")?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender
                .send_request(req)
                .await
                .context("HTTP request send failed")?
        }
        other => bail!("Unsupported scheme '{other}'"),
    };

    let status: StatusCode = resp.status();
    let mut headers = BTreeMap::new();
    for (k, v) in resp.headers() {
        if let Ok(vs) = v.to_str() {
            headers.insert(k.as_str().to_ascii_lowercase(), vs.to_string());
        }
    }
    let mut out = Vec::new();
    while let Some(frame_res) = resp.frame().await {
        let frame = frame_res.context("Error reading HTTP response body")?;
        if let Some(chunk) = frame.data_ref() {
            if out.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                bail!("HTTP response exceeded {MAX_RESPONSE_BYTES} byte safety cap");
            }
            out.extend_from_slice(chunk);
        }
    }
    Ok(HttpResponse {
        status: status.as_u16(),
        body: out,
        headers,
    })
}

/// Strictly validates a loopback HTTP override URL (`http://127.0.0.1:<port>` or `http://localhost:<port>`)
/// rejecting `@` userinfo bypasses, non-HTTP schemes, non-loopback hosts, and missing/zero ports.
pub fn validate_loopback_http_override(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        bail!("Loopback override URL must not contain whitespace or control characters");
    }
    let uri: Uri = trimmed
        .parse()
        .map_err(|_| anyhow!("Invalid URI syntax in loopback override URL"))?;
    if uri.scheme_str() != Some("http") {
        bail!("Loopback HTTP override must use http:// scheme");
    }
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow!("Loopback HTTP override must include host and port"))?;
    if authority.as_str().contains('@') {
        bail!("Loopback HTTP override must not contain userinfo credentials");
    }
    let host = uri.host().unwrap_or("");
    if !matches!(host, "127.0.0.1" | "localhost") {
        bail!("Loopback HTTP override host must strictly be 127.0.0.1 or localhost");
    }
    let port = uri
        .port_u16()
        .ok_or_else(|| anyhow!("Loopback HTTP override must include an explicit port"))?;
    if port == 0 {
        bail!("Loopback HTTP override port must be non-zero");
    }
    if authority.as_str() != format!("{host}:{port}") {
        bail!("Loopback HTTP override authority must strictly match http://{host}:{port}");
    }
    if (!uri.path().is_empty() && uri.path() != "/") || uri.query().is_some() {
        bail!("Loopback HTTP override must not include path or query parameters");
    }
    Ok(format!("http://{host}:{port}"))
}
