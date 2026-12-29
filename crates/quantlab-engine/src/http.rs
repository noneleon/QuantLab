use anyhow::{anyhow, bail, Context, Result};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{HeaderName, HeaderValue};
use hyper::{Method, Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

const DEFAULT_TIMEOUT_SECS: u64 = 15;
const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const USER_AGENT: &str = "QuantLab/3.0.2";

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    pub fn text_lossy(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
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
