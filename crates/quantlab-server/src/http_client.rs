use anyhow::{anyhow, bail, Context, Result};
use chrono::{NaiveDate, TimeZone, Utc};
use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper::{Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use quantlab_core::Bar;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

const MAX_REDIRECTS: usize = 5;
const REQUEST_TIMEOUT_SECS: u64 = 20;
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) QuantLab/2.5";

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

/// Strictly validates a public market symbol against a safe character whitelist
/// (alphanumerics, `.`, `-`, `_`, `^`, `/`, `=`) and rejects URL/shell metacharacters.
pub fn validate_public_symbol(raw: &str) -> Result<String> {
    let trimmed = raw.trim().to_uppercase();
    if trimmed.is_empty() || trimmed.len() > 32 {
        bail!("Invalid symbol length: expected 1..=32 characters");
    }
    if trimmed.contains("..") || trimmed.starts_with('-') {
        bail!("Invalid symbol syntax: '{trimmed}'");
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '^' | '/' | '='))
    {
        bail!(
            "Invalid character in symbol '{trimmed}': only A-Z, 0-9, '.', '-', '_', '^', '/', '=' are permitted"
        );
    }
    Ok(trimmed)
}

/// RFC 3986 percent-encoding for a single URL path segment or query parameter value.
pub fn percent_encode_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if unreserved {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Native Rust async HTTP/HTTPS GET client built on `hyper` + `tokio-rustls` + `webpki-roots`.
/// Eliminates spawning external `curl` binaries while supporting redirects, TLS verification,
/// bounded response sizes, and strict request timeouts.
pub async fn http_get_bytes(url: &str) -> Result<Vec<u8>> {
    let mut current_url = url.to_string();
    for _ in 0..=MAX_REDIRECTS {
        let uri: Uri = current_url
            .parse()
            .with_context(|| format!("Invalid URL: {current_url}"))?;
        let scheme = uri
            .scheme_str()
            .ok_or_else(|| anyhow!("URL missing scheme: {current_url}"))?;
        let host = uri
            .host()
            .ok_or_else(|| anyhow!("URL missing host: {current_url}"))?
            .to_string();
        let port = uri.port_u16().unwrap_or(match scheme {
            "https" => 443,
            "http" => 80,
            other => bail!("Unsupported URL scheme '{other}'"),
        });
        let path_and_query = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
        let host_header = if (scheme == "https" && port == 443) || (scheme == "http" && port == 80)
        {
            host.clone()
        } else {
            format!("{host}:{port}")
        };

        let req = Request::builder()
            .method("GET")
            .uri(path_and_query)
            .header("Host", &host_header)
            .header("User-Agent", USER_AGENT)
            .header("Accept", "*/*")
            .header("Accept-Encoding", "identity")
            .header("Connection", "close")
            .body(Empty::<Bytes>::new())
            .context("Failed to construct HTTP GET request")?;

        let (status, location, body_bytes) = timeout(
            Duration::from_secs(REQUEST_TIMEOUT_SECS),
            execute_single_request(scheme, &host, port, req),
        )
        .await
        .map_err(|_| {
            anyhow!("HTTP request timed out after {REQUEST_TIMEOUT_SECS}s: {current_url}")
        })??;

        if matches!(
            status,
            StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT
        ) {
            if let Some(loc) = location {
                if loc.starts_with("http://") || loc.starts_with("https://") {
                    current_url = loc;
                } else if loc.starts_with('/') {
                    current_url = format!("{scheme}://{host_header}{loc}");
                } else {
                    bail!("Unsupported relative redirect '{loc}' from {current_url}");
                }
                continue;
            }
        }

        if !status.is_success() {
            let preview: String = String::from_utf8_lossy(&body_bytes)
                .chars()
                .take(160)
                .collect();
            bail!("HTTP {} from {}: {}", status.as_u16(), host, preview.trim());
        }
        if body_bytes.is_empty() {
            bail!("Remote data provider returned an empty response");
        }
        return Ok(body_bytes);
    }

    bail!("Exceeded maximum HTTP redirects ({MAX_REDIRECTS}) for {url}")
}

async fn execute_single_request(
    scheme: &str,
    host: &str,
    port: u16,
    req: Request<Empty<Bytes>>,
) -> Result<(StatusCode, Option<String>, Vec<u8>)> {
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

    let status = resp.status();
    let location = resp
        .headers()
        .get(hyper::header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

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
    Ok((status, location, out))
}

/// Normalizes a user symbol for Stooq CSV endpoint (`https://stooq.com/q/d/l/?s=<sym>&i=<interval>`).
/// Bare US tickers like `AAPL` or `SPY` default to `aapl.us` / `spy.us`; explicit suffixes
/// (`aapl.us`, `^spx`, `eurusd`, `btc.v`) are preserved as lowercase.
pub fn normalize_stooq_symbol(validated_sym: &str) -> String {
    let lower = validated_sym.to_ascii_lowercase().replace('/', "");
    if lower.contains('.')
        || lower.starts_with('^')
        || lower.len() == 6
            && matches!(
                lower.as_str(),
                "eurusd" | "gbpusd" | "usdjpy" | "usdchf" | "audusd" | "usdcad"
            )
    {
        lower
    } else {
        format!("{lower}.us")
    }
}

/// Parses genuine Stooq CSV payload (`Date,Open,High,Low,Close,Volume`) into sorted `Vec<Bar>`.
pub fn parse_stooq_csv(display_symbol: &str, csv_bytes: &[u8]) -> Result<Vec<Bar>> {
    let text = std::str::from_utf8(csv_bytes)
        .context("Stooq response is not valid UTF-8 CSV")?
        .trim();
    if text.is_empty()
        || text.eq_ignore_ascii_case("no data")
        || text
            .to_ascii_lowercase()
            .contains("exceeded the daily hits limit")
    {
        bail!(
            "Stooq returned no market data for {} ({})",
            display_symbol,
            text.chars().take(80).collect::<String>()
        );
    }

    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .trim(csv::Trim::All)
        .from_reader(text.as_bytes());

    let headers = reader
        .headers()
        .context("Failed to read Stooq CSV header")?
        .clone();
    let find_col = |name: &str| {
        headers
            .iter()
            .position(|h| h.trim().eq_ignore_ascii_case(name))
    };
    let idx_date = find_col("Date")
        .ok_or_else(|| anyhow!("Unexpected Stooq CSV format (missing 'Date' header)"))?;
    let idx_open = find_col("Open").unwrap_or(1);
    let idx_high = find_col("High").unwrap_or(2);
    let idx_low = find_col("Low").unwrap_or(3);
    let idx_close = find_col("Close").unwrap_or(4);
    let idx_vol = find_col("Volume");

    let sym = display_symbol.trim().to_uppercase();
    let mut bars = Vec::new();
    for rec in reader.records() {
        let Ok(r) = rec else { continue };
        let Some(date_s) = r.get(idx_date) else {
            continue;
        };
        let Ok(d) = NaiveDate::parse_from_str(date_s.trim(), "%Y-%m-%d") else {
            continue;
        };
        let Some(dt) = d.and_hms_opt(0, 0, 0) else {
            continue;
        };
        let Some(ts_ns) = Utc.from_utc_datetime(&dt).timestamp_nanos_opt() else {
            continue;
        };
        let open: f64 = match r.get(idx_open).and_then(|s| s.parse::<f64>().ok()) {
            Some(v) if v.is_finite() && v > 0.0 => v,
            _ => continue,
        };
        let high: f64 = match r.get(idx_high).and_then(|s| s.parse::<f64>().ok()) {
            Some(v) if v.is_finite() && v > 0.0 => v,
            _ => continue,
        };
        let low: f64 = match r.get(idx_low).and_then(|s| s.parse::<f64>().ok()) {
            Some(v) if v.is_finite() && v > 0.0 => v,
            _ => continue,
        };
        let close: f64 = match r.get(idx_close).and_then(|s| s.parse::<f64>().ok()) {
            Some(v) if v.is_finite() && v > 0.0 => v,
            _ => continue,
        };
        let volume: f64 = idx_vol
            .and_then(|i| r.get(i))
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0);

        bars.push(Bar {
            symbol: sym.clone(),
            ts_ns,
            open,
            high,
            low,
            close,
            volume,
        });
    }

    bars.sort_by_key(|b| b.ts_ns);
    if bars.is_empty() {
        bail!("Stooq CSV contained 0 valid OHLCV rows for {sym}");
    }
    Ok(bars)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbol_validator_rejects_url_and_shell_injection() {
        assert_eq!(validate_public_symbol("aapl").unwrap(), "AAPL");
        assert_eq!(validate_public_symbol("^GSPC").unwrap(), "^GSPC");
        assert_eq!(validate_public_symbol("BRK.B").unwrap(), "BRK.B");
        assert_eq!(validate_public_symbol("BTC-USD").unwrap(), "BTC-USD");

        assert!(validate_public_symbol("").is_err());
        assert!(validate_public_symbol("AAPL?interval=1m&foo=bar").is_err());
        assert!(validate_public_symbol("AAPL;rm -rf /").is_err());
        assert!(validate_public_symbol("../etc/passwd").is_err());
        assert!(validate_public_symbol("-o/tmp/x").is_err());
        assert!(validate_public_symbol("AAPL{1,2}").is_err());

        assert_eq!(percent_encode_component("^GSPC"), "%5EGSPC");
        assert_eq!(percent_encode_component("AAPL.US"), "AAPL.US");
    }

    #[test]
    fn stooq_csv_parser_parses_real_csv_and_rejects_no_data() {
        let sample = b"Date,Open,High,Low,Close,Volume\n2025-01-03,102.0,105.0,101.0,104.5,12000\n2025-01-02,100.0,103.0,99.5,102.0,10000\n";
        let bars = parse_stooq_csv("AAPL", sample).unwrap();
        assert_eq!(bars.len(), 2);
        // Sorted chronologically
        assert!(bars[0].ts_ns < bars[1].ts_ns);
        assert_eq!(bars[0].symbol, "AAPL");
        assert!((bars[0].close - 102.0).abs() < 1e-9);
        assert!((bars[1].close - 104.5).abs() < 1e-9);
        assert!((bars[1].volume - 12000.0).abs() < 1e-9);

        assert!(parse_stooq_csv("BAD", b"No data").is_err());
        assert_eq!(normalize_stooq_symbol("AAPL"), "aapl.us");
        assert_eq!(normalize_stooq_symbol("AAPL.US"), "aapl.us");
        assert_eq!(normalize_stooq_symbol("^SPX"), "^spx");
    }

    #[tokio::test]
    async fn native_http_client_fetches_from_local_http_server_with_redirect() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        tokio::spawn(async move {
            // 1st request: 302 redirect to /data
            let (mut s1, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = s1.read(&mut buf).await;
            let resp1 = "HTTP/1.1 302 Found\r\nLocation: /data\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            s1.write_all(resp1.as_bytes()).await.unwrap();

            // 2nd request: 200 CSV body
            let (mut s2, _) = listener.accept().await.unwrap();
            let _ = s2.read(&mut buf).await;
            let body = "Date,Open,High,Low,Close,Volume\n2025-01-02,100,105,99,104,5000\n";
            let resp2 = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            s2.write_all(resp2.as_bytes()).await.unwrap();
        });

        let bytes = http_get_bytes(&format!("http://127.0.0.1:{port}/start"))
            .await
            .unwrap();
        let bars = parse_stooq_csv("SPY", &bytes).unwrap();
        assert_eq!(bars.len(), 1);
        assert!((bars[0].close - 104.0).abs() < 1e-9);
    }
}
