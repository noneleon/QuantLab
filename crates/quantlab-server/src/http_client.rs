use anyhow::{anyhow, bail, Context, Result};
use chrono::{NaiveDate, TimeZone, Utc};
use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper::{Request, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use quantlab_core::{dedup_sort_corporate_actions, Bar, CorporateAction, CorporateActionKind};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde_json::Value;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

const MAX_REDIRECTS: usize = 5;
const REQUEST_TIMEOUT_SECS: u64 = 20;
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) QuantLab/3.3.0";

/// Rejects private, link-local, multicast, unspecified, documentation, and (unless explicitly
/// opted in for validated loopback tests) loopback IP addresses to block outbound SSRF.
pub fn validate_outbound_ip(ip: IpAddr, allow_loopback: bool) -> Result<()> {
    match ip {
        IpAddr::V4(v4) => {
            if v4.is_loopback() && !allow_loopback {
                bail!("Outbound SSRF guard blocked loopback IP {v4}");
            }
            if v4.is_private()
                || v4.is_link_local()
                || v4.is_multicast()
                || v4.is_broadcast()
                || v4.is_unspecified()
            {
                bail!("Outbound SSRF guard blocked non-public IPv4 address {v4}");
            }
            // CGNAT 100.64.0.0/10
            let o = v4.octets();
            if o[0] == 100 && (64..=127).contains(&o[1]) {
                bail!("Outbound SSRF guard blocked shared address space IPv4 {v4}");
            }
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return validate_outbound_ip(IpAddr::V4(mapped), allow_loopback);
            }
            if v6.is_loopback() && !allow_loopback {
                bail!("Outbound SSRF guard blocked loopback IPv6 {v6}");
            }
            if v6.is_unspecified() || v6.is_multicast() {
                bail!("Outbound SSRF guard blocked non-public IPv6 address {v6}");
            }
            let seg0 = v6.segments()[0];
            // Unique local fc00::/7 or link-local fe80::/10
            if (seg0 & 0xfe00) == 0xfc00 || (seg0 & 0xffc0) == 0xfe80 {
                bail!("Outbound SSRF guard blocked internal IPv6 address {v6}");
            }
        }
    }
    Ok(())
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
pub async fn http_get_bytes(url: &str) -> Result<Vec<u8>> {
    http_get_public_bytes(url, true).await
}

/// SSRF-guarded async HTTP/HTTPS GET client resolving and verifying every target/redirect IP
/// against `validate_outbound_ip`.
pub async fn http_get_public_bytes(url: &str, allow_loopback: bool) -> Result<Vec<u8>> {
    http_get_public_bytes_with_headers(url, &[], allow_loopback).await
}

/// SSRF-guarded async HTTP/HTTPS GET client with optional custom request headers (e.g. Alpaca API keys).
pub async fn http_get_public_bytes_with_headers(
    url: &str,
    extra_headers: &[(&str, &str)],
    allow_loopback: bool,
) -> Result<Vec<u8>> {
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

        let mut builder = Request::builder()
            .method("GET")
            .uri(path_and_query)
            .header("Host", &host_header)
            .header("User-Agent", USER_AGENT)
            .header("Accept", "*/*")
            .header("Accept-Encoding", "identity")
            .header("Connection", "close");
        for &(hk, hv) in extra_headers {
            builder = builder.header(hk, hv);
        }
        let req = builder
            .body(Empty::<Bytes>::new())
            .context("Failed to construct HTTP GET request")?;

        let (status, location, body_bytes) = timeout(
            Duration::from_secs(REQUEST_TIMEOUT_SECS),
            execute_single_request(scheme, &host, port, req, allow_loopback),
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
    allow_loopback: bool,
) -> Result<(StatusCode, Option<String>, Vec<u8>)> {
    let clean_host = host.trim_start_matches('[').trim_end_matches(']');
    let addrs: Vec<SocketAddr> = if let Ok(ip) = clean_host.parse::<IpAddr>() {
        validate_outbound_ip(ip, allow_loopback)?;
        vec![SocketAddr::new(ip, port)]
    } else {
        let resolved: Vec<SocketAddr> = tokio::net::lookup_host((clean_host, port))
            .await
            .with_context(|| format!("DNS lookup failed for {clean_host}:{port}"))?
            .collect();
        if resolved.is_empty() {
            bail!("DNS resolved zero addresses for {clean_host}:{port}");
        }
        for sa in &resolved {
            validate_outbound_ip(sa.ip(), allow_loopback)?;
        }
        resolved
    };
    let target = addrs[0];
    let tcp = TcpStream::connect(target)
        .await
        .with_context(|| format!("TCP connect failed to {host}:{port} ({target})"))?;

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

fn json_f64(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        .filter(|x| x.is_finite())
}

fn json_i64(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
}

/// Parses historical stock splits (`numerator / denominator`) and cash dividends (`amount`)
/// from a Yahoo Finance v8 chart JSON payload returned with `events=div,split`.
pub fn parse_yahoo_corporate_actions(symbol: &str, body: &[u8]) -> Result<Vec<CorporateAction>> {
    let val: Value = serde_json::from_slice(body)
        .context("Non-JSON response while parsing Yahoo Finance corporate actions")?;
    let Some(events) = val.pointer("/chart/result/0/events") else {
        return Ok(Vec::new());
    };
    let sym = symbol.trim().to_uppercase();
    let mut out = Vec::new();

    if let Some(splits) = events.get("splits").and_then(|v| v.as_object()) {
        for entry in splits.values() {
            let Some(date_sec) = entry.get("date").and_then(json_i64) else {
                continue;
            };
            let num = entry.get("numerator").and_then(json_f64).unwrap_or(0.0);
            let den = entry.get("denominator").and_then(json_f64).unwrap_or(0.0);
            if date_sec > 0 && num > 0.0 && den > 0.0 {
                let ratio = num / den;
                if ratio.is_finite() && ratio > 0.0 {
                    out.push(CorporateAction {
                        symbol: sym.clone(),
                        ts_ns: date_sec.saturating_mul(1_000_000_000),
                        kind: CorporateActionKind::Split { ratio },
                    });
                }
            }
        }
    }

    if let Some(divs) = events.get("dividends").and_then(|v| v.as_object()) {
        for entry in divs.values() {
            let Some(date_sec) = entry.get("date").and_then(json_i64) else {
                continue;
            };
            let Some(amount) = entry.get("amount").and_then(json_f64) else {
                continue;
            };
            if date_sec > 0 && amount.abs() > 1e-12 {
                out.push(CorporateAction {
                    symbol: sym.clone(),
                    ts_ns: date_sec.saturating_mul(1_000_000_000),
                    kind: CorporateActionKind::Dividend {
                        cash_per_share: amount,
                        pay_ts_ns: None,
                        withholding_tax_rate: 0.0,
                    },
                });
            }
        }
    }

    dedup_sort_corporate_actions(&mut out);
    Ok(out)
}

/// Parses point-in-time equity fundamentals and earnings events from a Yahoo Finance
/// `quoteSummary` JSON payload (supporting `assetProfile`, `defaultKeyStatistics`,
/// `financialData`, `summaryDetail`, and `earningsHistory` / `calendarEvents`).
pub fn parse_yahoo_fundamentals_and_earnings(
    symbol: &str,
    filing_ts_ns: i64,
    body: &[u8],
) -> Result<(
    Vec<quantlab_core::EquityFundamentalRecord>,
    Vec<quantlab_core::EarningsEvent>,
)> {
    let val: Value = serde_json::from_slice(body)
        .context("Non-JSON response while parsing Yahoo Finance quoteSummary")?;
    let Some(res) = val.pointer("/quoteSummary/result/0") else {
        return Ok((Vec::new(), Vec::new()));
    };
    let sym = symbol.trim().to_uppercase();
    let raw_num = |path: &str| -> Option<f64> {
        res.pointer(path)
            .and_then(|v| v.get("raw").and_then(json_f64).or_else(|| json_f64(v)))
    };
    let sector_str = res
        .pointer("/assetProfile/sector")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let industry_str = res
        .pointer("/assetProfile/industry")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let report_period = res
        .pointer("/defaultKeyStatistics/mostRecentQuarter/fmt")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let market_cap = raw_num("/summaryDetail/marketCap").or_else(|| raw_num("/price/marketCap"));
    let shares_outstanding = raw_num("/defaultKeyStatistics/sharesOutstanding");
    let pe_ratio =
        raw_num("/summaryDetail/trailingPE").or_else(|| raw_num("/defaultKeyStatistics/forwardPE"));
    let pb_ratio = raw_num("/defaultKeyStatistics/priceToBook");
    let ps_ratio = raw_num("/summaryDetail/priceToSalesTrailing12Months");
    let ev_ebitda = raw_num("/defaultKeyStatistics/enterpriseToEbitda");
    let roe = raw_num("/financialData/returnOnEquity");
    let roa = raw_num("/financialData/returnOnAssets");
    let gross_margin = raw_num("/financialData/grossMargins");
    let operating_margin = raw_num("/financialData/operatingMargins");
    let debt_to_equity = raw_num("/financialData/debtToEquity").map(|d| d / 100.0);
    let fcf_yield = match (raw_num("/financialData/freeCashflow"), market_cap) {
        (Some(fcf), Some(mc)) if mc > 0.0 => Some(fcf / mc),
        _ => None,
    };
    let revenue_growth_yoy = raw_num("/financialData/revenueGrowth");
    let eps_growth_yoy = raw_num("/financialData/earningsGrowth");
    let dividend_yield = raw_num("/summaryDetail/dividendYield");

    let mut fundamentals = Vec::new();
    if market_cap.is_some()
        || pe_ratio.is_some()
        || pb_ratio.is_some()
        || roe.is_some()
        || !sector_str.is_empty()
    {
        fundamentals.push(quantlab_core::EquityFundamentalRecord {
            symbol: sym.clone(),
            report_period,
            filing_ts_ns,
            market_cap,
            shares_outstanding,
            sector: quantlab_core::GicsSector::parse(sector_str),
            industry: industry_str,
            pe_ratio,
            pb_ratio,
            ps_ratio,
            ev_ebitda,
            roe,
            roa,
            gross_margin,
            operating_margin,
            debt_to_equity,
            fcf_yield,
            revenue_growth_yoy,
            eps_growth_yoy,
            dividend_yield,
        });
    }

    let mut earnings = Vec::new();
    if let Some(hist) = res
        .pointer("/earningsHistory/history")
        .and_then(|v| v.as_array())
    {
        for row in hist {
            let Some(q_sec) = row.pointer("/quarter/raw").and_then(json_i64) else {
                continue;
            };
            let eps_est = row.pointer("/epsEstimate/raw").and_then(json_f64);
            let eps_act = row.pointer("/epsActual/raw").and_then(json_f64);
            let surprise_pct = row
                .pointer("/surprisePercent/raw")
                .and_then(json_f64)
                .map(|r| r * 100.0)
                .or_else(|| match (eps_act, eps_est) {
                    (Some(a), Some(e)) if e.abs() > 1e-9 => Some(((a - e) / e.abs()) * 100.0),
                    _ => None,
                });
            if q_sec > 0 {
                earnings.push(quantlab_core::EarningsEvent {
                    symbol: sym.clone(),
                    announce_ts_ns: q_sec.saturating_mul(1_000_000_000),
                    session: quantlab_core::EarningsSession::AfterMarketClose,
                    eps_estimate: eps_est,
                    eps_actual: eps_act,
                    surprise_pct,
                    revenue_surprise_pct: None,
                });
            }
        }
    }
    if let Some(dates) = res
        .pointer("/calendarEvents/earnings/earningsDate")
        .and_then(|v| v.as_array())
    {
        if let Some(next_sec) = dates.first().and_then(|d| d.get("raw")).and_then(json_i64) {
            if next_sec > 0 {
                earnings.push(quantlab_core::EarningsEvent {
                    symbol: sym,
                    announce_ts_ns: next_sec.saturating_mul(1_000_000_000),
                    session: quantlab_core::EarningsSession::AfterMarketClose,
                    eps_estimate: res
                        .pointer("/calendarEvents/earnings/earningsAverage/raw")
                        .and_then(json_f64),
                    eps_actual: None,
                    surprise_pct: None,
                    revenue_surprise_pct: None,
                });
            }
        }
    }
    earnings.sort_by_key(|e| e.announce_ts_ns);
    Ok((fundamentals, earnings))
}

/// Parses Binance USD-M Futures `GET /fapi/v1/fundingRate` JSON array into `FundingRate` actions.
pub fn parse_binance_funding_rates(symbol: &str, body: &[u8]) -> Result<Vec<CorporateAction>> {
    let val: Value = serde_json::from_slice(body)
        .context("Non-JSON response from Binance USD-M fundingRate endpoint")?;
    if let Some(msg) = val.get("msg").and_then(|v| v.as_str()) {
        bail!("Binance fundingRate error ({symbol}): {msg}");
    }
    let rows = val
        .as_array()
        .ok_or_else(|| anyhow!("Unexpected Binance fundingRate payload (expected JSON array)"))?;
    let fallback_sym = symbol.trim().to_uppercase();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(ts_ms) = row.get("fundingTime").and_then(json_i64) else {
            continue;
        };
        let Some(rate) = row.get("fundingRate").and_then(json_f64) else {
            continue;
        };
        let sym = row
            .get("symbol")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_uppercase())
            .unwrap_or_else(|| fallback_sym.clone());
        out.push(CorporateAction {
            symbol: sym,
            ts_ns: ts_ms.saturating_mul(1_000_000),
            kind: CorporateActionKind::FundingRate {
                rate_bps: rate * 10_000.0,
            },
        });
    }
    dedup_sort_corporate_actions(&mut out);
    Ok(out)
}

/// Parses Bybit V5 `GET /v5/market/funding/history` JSON response into `FundingRate` actions.
pub fn parse_bybit_funding_rates(symbol: &str, body: &[u8]) -> Result<Vec<CorporateAction>> {
    let val: Value = serde_json::from_slice(body)
        .context("Non-JSON response from Bybit V5 funding history endpoint")?;
    let ret_code = val.get("retCode").and_then(json_i64).unwrap_or(0);
    if ret_code != 0 {
        let msg = val
            .get("retMsg")
            .and_then(|v| v.as_str())
            .unwrap_or("Bybit funding history error");
        bail!("Bybit funding history error ({symbol}, code={ret_code}): {msg}");
    }
    let Some(list) = val.pointer("/result/list").and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    let fallback_sym = symbol.trim().to_uppercase();
    let mut out = Vec::with_capacity(list.len());
    for row in list {
        let Some(ts_ms) = row.get("fundingRateTimestamp").and_then(json_i64) else {
            continue;
        };
        let Some(rate) = row.get("fundingRate").and_then(json_f64) else {
            continue;
        };
        let sym = row
            .get("symbol")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_uppercase())
            .unwrap_or_else(|| fallback_sym.clone());
        out.push(CorporateAction {
            symbol: sym,
            ts_ns: ts_ms.saturating_mul(1_000_000),
            kind: CorporateActionKind::FundingRate {
                rate_bps: rate * 10_000.0,
            },
        });
    }
    dedup_sort_corporate_actions(&mut out);
    Ok(out)
}

/// Parses OKX V5 `GET /api/v5/public/funding-rate-history` JSON response into `FundingRate` actions.
pub fn parse_okx_funding_rates(symbol: &str, body: &[u8]) -> Result<Vec<CorporateAction>> {
    let val: Value = serde_json::from_slice(body)
        .context("Non-JSON response from OKX V5 funding-rate-history endpoint")?;
    let code = val.get("code").and_then(|v| v.as_str()).unwrap_or("0");
    if code != "0" {
        let msg = val
            .get("msg")
            .and_then(|v| v.as_str())
            .unwrap_or("OKX funding history error");
        bail!("OKX funding-rate-history error ({symbol}, code={code}): {msg}");
    }
    let Some(rows) = val.get("data").and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    let fallback_sym = symbol.trim().to_uppercase();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(ts_ms) = row.get("fundingTime").and_then(json_i64) else {
            continue;
        };
        let Some(rate) = row
            .get("realizedRate")
            .or_else(|| row.get("fundingRate"))
            .and_then(json_f64)
        else {
            continue;
        };
        let sym = row
            .get("instId")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_uppercase())
            .unwrap_or_else(|| fallback_sym.clone());
        out.push(CorporateAction {
            symbol: sym,
            ts_ns: ts_ms.saturating_mul(1_000_000),
            kind: CorporateActionKind::FundingRate {
                rate_bps: rate * 10_000.0,
            },
        });
    }
    dedup_sort_corporate_actions(&mut out);
    Ok(out)
}

/// Fetches paginated historical 8h funding rates for perpetual futures datasets across
/// Binance USD-M, Bybit V5, and OKX V5 while enforcing SSRF IP guards.
pub async fn fetch_perp_funding_history(
    provider: &str,
    symbol: &str,
    start_ms: Option<i64>,
    end_ms: Option<i64>,
    loopback_base: Option<&str>,
) -> Result<Vec<CorporateAction>> {
    let allow_loopback = loopback_base.is_some();
    let prov = provider.to_ascii_lowercase();
    let sym_enc = percent_encode_component(symbol);
    let mut all = Vec::new();

    match prov.as_str() {
        "binance_futures" | "binance" | "binance_vision" => {
            let base = loopback_base.unwrap_or("https://fapi.binance.com");
            let mut cursor = start_ms;
            for _ in 0..10 {
                let mut url = format!("{base}/fapi/v1/fundingRate?symbol={sym_enc}&limit=1000");
                if let Some(s) = cursor {
                    url.push_str(&format!("&startTime={s}"));
                }
                if let Some(e) = end_ms {
                    url.push_str(&format!("&endTime={e}"));
                }
                let body = http_get_public_bytes(&url, allow_loopback).await?;
                let page = parse_binance_funding_rates(symbol, &body)?;
                if page.is_empty() {
                    break;
                }
                let page_len = page.len();
                let last_ms = page.last().map(|a| a.ts_ns / 1_000_000).unwrap_or(0);
                all.extend(page);
                if page_len < 1000 || cursor.is_none() || end_ms.is_some_and(|e| last_ms >= e) {
                    break;
                }
                let next_ms = last_ms.saturating_add(1);
                if cursor.is_some_and(|c| next_ms <= c) {
                    break;
                }
                cursor = Some(next_ms);
            }
        }
        "bybit" | "bybit_perp" => {
            let base = loopback_base.unwrap_or("https://api.bybit.com");
            let mut cursor_end = end_ms;
            for _ in 0..10 {
                let mut url = format!(
                    "{base}/v5/market/funding/history?category=linear&symbol={sym_enc}&limit=200"
                );
                if let Some(s) = start_ms {
                    url.push_str(&format!("&startTime={s}"));
                }
                if let Some(e) = cursor_end {
                    url.push_str(&format!("&endTime={e}"));
                }
                let body = http_get_public_bytes(&url, allow_loopback).await?;
                let page = parse_bybit_funding_rates(symbol, &body)?;
                if page.is_empty() {
                    break;
                }
                let page_len = page.len();
                let first_ms = page.first().map(|a| a.ts_ns / 1_000_000).unwrap_or(0);
                all.extend(page);
                if page_len < 200 || start_ms.is_none_or(|s| first_ms <= s) {
                    break;
                }
                let next_end = first_ms.saturating_sub(1);
                if cursor_end.is_some_and(|c| next_end >= c) {
                    break;
                }
                cursor_end = Some(next_end);
            }
        }
        "okx" | "okx_perp" => {
            let base = loopback_base.unwrap_or("https://www.okx.com");
            let mut after_ms: Option<i64> = end_ms;
            for _ in 0..10 {
                let mut url =
                    format!("{base}/api/v5/public/funding-rate-history?instId={sym_enc}&limit=100");
                if let Some(a) = after_ms {
                    url.push_str(&format!("&after={a}"));
                }
                if let Some(s) = start_ms {
                    url.push_str(&format!("&before={}", s.saturating_sub(1)));
                }
                let body = http_get_public_bytes(&url, allow_loopback).await?;
                let page = parse_okx_funding_rates(symbol, &body)?;
                if page.is_empty() {
                    break;
                }
                let page_len = page.len();
                let first_ms = page.first().map(|a| a.ts_ns / 1_000_000).unwrap_or(0);
                all.extend(page);
                if page_len < 100 || start_ms.is_none_or(|s| first_ms <= s) {
                    break;
                }
                let next_after = first_ms.saturating_sub(1);
                if after_ms.is_some_and(|a| next_after >= a) {
                    break;
                }
                after_ms = Some(next_after);
            }
        }
        other => bail!("Unsupported perpetual funding provider '{other}'"),
    }

    if let Some(s) = start_ms {
        all.retain(|a| (a.ts_ns / 1_000_000) >= s);
    }
    if let Some(e) = end_ms {
        all.retain(|a| (a.ts_ns / 1_000_000) <= e);
    }
    dedup_sort_corporate_actions(&mut all);
    Ok(all)
}

fn json_f64_opt(v: Option<&Value>) -> f64 {
    v.and_then(|x| {
        x.as_f64()
            .or_else(|| x.as_str().and_then(|s| s.parse::<f64>().ok()))
    })
    .filter(|n| n.is_finite())
    .unwrap_or(0.0)
}

/// Parses Bybit V5 `/v5/market/tickers?category=option&baseCoin={BTC|ETH|SOL}` into an `OptionChainSnapshot`.
pub fn parse_bybit_options_snapshot(
    base_coin: &str,
    body: &[u8],
    ts_ns: i64,
) -> Result<quantlab_core::OptionChainSnapshot> {
    let val: Value = serde_json::from_slice(body).context("Invalid Bybit options JSON")?;
    let list = val
        .pointer("/result/list")
        .and_then(|v| v.as_array())
        .ok_or_else(|| anyhow!("Missing result.list in Bybit options response"))?;
    let mut contracts = Vec::with_capacity(list.len());
    let mut und_px = 0.0_f64;
    let base_u = base_coin.trim().to_uppercase();
    for item in list {
        let Some(sym_raw) = item.get("symbol").and_then(|s| s.as_str()) else {
            continue;
        };
        let Some(spec) = quantlab_core::parse_option_symbol(sym_raw) else {
            continue;
        };
        let u = json_f64_opt(item.get("underlyingPrice"));
        if u > 0.0 {
            und_px = u;
        }
        let bid = json_f64_opt(item.get("bid1Price"));
        let ask = json_f64_opt(item.get("ask1Price"));
        let bid_size = json_f64_opt(item.get("bid1Size"));
        let ask_size = json_f64_opt(item.get("ask1Size"));
        let volume = json_f64_opt(item.get("volume24h"));
        let open_interest = json_f64_opt(item.get("openInterest"));
        let mark_iv = json_f64_opt(item.get("markIv"));
        let delta = json_f64_opt(item.get("delta"));
        let gamma = json_f64_opt(item.get("gamma"));
        let vega = json_f64_opt(item.get("vega"));
        let theta = json_f64_opt(item.get("theta"));
        let greeks = if delta != 0.0 || gamma != 0.0 || vega != 0.0 || theta != 0.0 {
            Some(quantlab_core::OptionGreeks {
                delta,
                gamma,
                theta_per_day: theta,
                vega_per_vol_pt: vega,
                rho: 0.0,
                vanna: 0.0,
                volga: 0.0,
            })
        } else {
            None
        };
        contracts.push(quantlab_core::OptionContractQuote {
            symbol: sym_raw.to_uppercase(),
            underlying: spec.underlying,
            expiry_ymd: spec.expiry_ymd,
            expiry_ts_ns: spec.expiry_ts_ns,
            strike: spec.strike,
            right: spec.right,
            exercise_style: spec.exercise_style,
            settlement: spec.settlement,
            multiplier: spec.multiplier,
            bid,
            ask,
            bid_size,
            ask_size,
            volume,
            open_interest,
            mark_iv,
            greeks,
        });
    }
    if und_px <= 0.0 {
        und_px = contracts.first().map(|c| c.strike).unwrap_or(1.0).max(1e-6);
    }
    Ok(quantlab_core::OptionChainSnapshot {
        underlying: base_u,
        ts_ns,
        underlying_price: und_px,
        risk_free_rate: 0.045,
        dividend_yield: 0.0,
        contracts,
    })
}

/// Parses OKX V5 `/api/v5/public/opt-summary` merged with `/api/v5/market/tickers?instType=OPTION`.
pub fn parse_okx_options_snapshot(
    uly: &str,
    summary_body: &[u8],
    tickers_body: &[u8],
    ts_ns: i64,
) -> Result<quantlab_core::OptionChainSnapshot> {
    let sum_val: Value =
        serde_json::from_slice(summary_body).context("Invalid OKX opt-summary JSON")?;
    let tik_val: Value =
        serde_json::from_slice(tickers_body).context("Invalid OKX option tickers JSON")?;
    let mut ticker_map: std::collections::HashMap<String, &Value> =
        std::collections::HashMap::new();
    if let Some(arr) = tik_val.get("data").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(id) = item.get("instId").and_then(|s| s.as_str()) {
                ticker_map.insert(id.to_uppercase(), item);
            }
        }
    }
    let data = sum_val
        .get("data")
        .and_then(|v| v.as_array())
        .ok_or_else(|| anyhow!("Missing data array in OKX opt-summary response"))?;
    let und_root = uly.split('-').next().unwrap_or(uly).trim().to_uppercase();
    let mut und_px = 0.0_f64;
    let mut contracts = Vec::with_capacity(data.len());
    for item in data {
        let Some(inst_id) = item.get("instId").and_then(|s| s.as_str()) else {
            continue;
        };
        let inst_u = inst_id.to_uppercase();
        // OKX symbols like `BTC-USD-261226-95000-C` normalize to `BTC-20261226-95000-C`.
        let parsed = quantlab_core::parse_option_symbol(&inst_u).or_else(|| {
            let parts: Vec<&str> = inst_u.split('-').collect();
            if parts.len() == 5 && parts[2].len() == 6 {
                let compact = format!("{}-20{}-{}-{}", parts[0], parts[2], parts[3], parts[4]);
                quantlab_core::parse_option_symbol(&compact)
            } else {
                None
            }
        });
        let Some(spec) = parsed else {
            continue;
        };
        let t_opt = ticker_map.get(&inst_u).copied();
        let bid = t_opt.map(|t| json_f64_opt(t.get("bidPx"))).unwrap_or(0.0);
        let ask = t_opt.map(|t| json_f64_opt(t.get("askPx"))).unwrap_or(0.0);
        let bid_size = t_opt.map(|t| json_f64_opt(t.get("bidSz"))).unwrap_or(0.0);
        let ask_size = t_opt.map(|t| json_f64_opt(t.get("askSz"))).unwrap_or(0.0);
        let volume = t_opt.map(|t| json_f64_opt(t.get("vol24h"))).unwrap_or(0.0);
        let u = json_f64_opt(item.get("fwdPx"));
        if u > 0.0 {
            und_px = u;
        }
        let mark_iv = json_f64_opt(item.get("markVol"));
        let delta = json_f64_opt(item.get("delta"));
        let gamma = json_f64_opt(item.get("gamma"));
        let vega = json_f64_opt(item.get("vega"));
        let theta = json_f64_opt(item.get("theta"));
        contracts.push(quantlab_core::OptionContractQuote {
            symbol: inst_u,
            underlying: spec.underlying,
            expiry_ymd: spec.expiry_ymd,
            expiry_ts_ns: spec.expiry_ts_ns,
            strike: spec.strike,
            right: spec.right,
            exercise_style: spec.exercise_style,
            settlement: spec.settlement,
            multiplier: spec.multiplier,
            bid,
            ask,
            bid_size,
            ask_size,
            volume,
            open_interest: json_f64_opt(item.get("openInterest")),
            mark_iv,
            greeks: Some(quantlab_core::OptionGreeks {
                delta,
                gamma,
                theta_per_day: theta,
                vega_per_vol_pt: vega,
                rho: 0.0,
                vanna: 0.0,
                volga: 0.0,
            }),
        });
    }
    if und_px <= 0.0 {
        und_px = contracts.first().map(|c| c.strike).unwrap_or(1.0).max(1e-6);
    }
    Ok(quantlab_core::OptionChainSnapshot {
        underlying: und_root,
        ts_ns,
        underlying_price: und_px,
        risk_free_rate: 0.045,
        dividend_yield: 0.0,
        contracts,
    })
}

/// Parses Deribit `/api/v2/public/get_book_summary_by_currency?currency={BTC|ETH}&kind=option`.
pub fn parse_deribit_options_snapshot(
    currency: &str,
    body: &[u8],
    ts_ns: i64,
) -> Result<quantlab_core::OptionChainSnapshot> {
    let val: Value = serde_json::from_slice(body).context("Invalid Deribit options JSON")?;
    let list = val
        .get("result")
        .and_then(|v| v.as_array())
        .ok_or_else(|| anyhow!("Missing result array in Deribit options response"))?;
    let cur_u = currency.trim().to_uppercase();
    let mut und_px = 0.0_f64;
    let mut contracts = Vec::with_capacity(list.len());
    for item in list {
        let Some(name) = item.get("instrument_name").and_then(|s| s.as_str()) else {
            continue;
        };
        let Some(spec) = quantlab_core::parse_option_symbol(name) else {
            continue;
        };
        let u = json_f64_opt(item.get("underlying_price"));
        if u > 0.0 {
            und_px = u;
        }
        // Deribit quotes option prices in base coin; convert to quote USD when underlying price > 0.
        let scale = if u > 0.0 { u } else { 1.0 };
        let bid = json_f64_opt(item.get("bid_price")) * scale;
        let ask = json_f64_opt(item.get("ask_price")) * scale;
        let mark_iv_pct = json_f64_opt(item.get("mark_iv"));
        let mark_iv = if mark_iv_pct > 2.0 {
            mark_iv_pct / 100.0
        } else {
            mark_iv_pct
        };
        contracts.push(quantlab_core::OptionContractQuote {
            symbol: name.to_uppercase(),
            underlying: spec.underlying,
            expiry_ymd: spec.expiry_ymd,
            expiry_ts_ns: spec.expiry_ts_ns,
            strike: spec.strike,
            right: spec.right,
            exercise_style: spec.exercise_style,
            settlement: quantlab_core::SettlementKind::InverseCoin,
            multiplier: spec.multiplier,
            bid,
            ask,
            bid_size: 0.0,
            ask_size: 0.0,
            volume: json_f64_opt(item.get("volume")),
            open_interest: json_f64_opt(item.get("open_interest")),
            mark_iv,
            greeks: None,
        });
    }
    if und_px <= 0.0 {
        und_px = contracts.first().map(|c| c.strike).unwrap_or(1.0).max(1e-6);
    }
    Ok(quantlab_core::OptionChainSnapshot {
        underlying: cur_u,
        ts_ns,
        underlying_price: und_px,
        risk_free_rate: 0.045,
        dividend_yield: 0.0,
        contracts,
    })
}

/// Parses Alpaca `/v1beta1/options/snapshots/{underlying_symbol}` into an `OptionChainSnapshot`.
pub fn parse_alpaca_options_snapshot(
    underlying: &str,
    body: &[u8],
    ts_ns: i64,
) -> Result<quantlab_core::OptionChainSnapshot> {
    let val: Value = serde_json::from_slice(body).context("Invalid Alpaca options JSON")?;
    let snaps = val
        .get("snapshots")
        .and_then(|v| v.as_object())
        .ok_or_else(|| anyhow!("Missing snapshots object in Alpaca options response"))?;
    let und_u = underlying.trim().to_uppercase();
    let mut contracts = Vec::with_capacity(snaps.len());
    for (occ_sym, snap) in snaps {
        let parsed = quantlab_core::parse_option_symbol(occ_sym).or_else(|| {
            let s = occ_sym.trim();
            if s.len() > 15 && s.len() < 21 {
                let split = s.len() - 15;
                let root = &s[..split];
                let tail = &s[split..];
                if root.chars().all(|c| c.is_ascii_alphabetic())
                    && tail.len() == 15
                    && tail[..6].chars().all(|c| c.is_ascii_digit())
                    && matches!(tail.as_bytes()[6], b'C' | b'P' | b'c' | b'p')
                    && tail[7..].chars().all(|c| c.is_ascii_digit())
                {
                    let padded = format!("{root:<6}{tail}");
                    return quantlab_core::parse_option_symbol(&padded);
                }
            }
            None
        });
        let Some(spec) = parsed else {
            continue;
        };
        let lq = snap.get("latestQuote");
        let lt = snap.get("latestTrade");
        let g = snap.get("greeks");
        let greeks = g.map(|gv| quantlab_core::OptionGreeks {
            delta: json_f64_opt(gv.get("delta")),
            gamma: json_f64_opt(gv.get("gamma")),
            theta_per_day: json_f64_opt(gv.get("theta")),
            vega_per_vol_pt: json_f64_opt(gv.get("vega")),
            rho: json_f64_opt(gv.get("rho")),
            vanna: 0.0,
            volga: 0.0,
        });
        contracts.push(quantlab_core::OptionContractQuote {
            symbol: occ_sym.to_uppercase(),
            underlying: spec.underlying,
            expiry_ymd: spec.expiry_ymd,
            expiry_ts_ns: spec.expiry_ts_ns,
            strike: spec.strike,
            right: spec.right,
            exercise_style: spec.exercise_style,
            settlement: spec.settlement,
            multiplier: spec.multiplier,
            bid: lq.map(|q| json_f64_opt(q.get("bp"))).unwrap_or(0.0),
            ask: lq.map(|q| json_f64_opt(q.get("ap"))).unwrap_or(0.0),
            bid_size: lq.map(|q| json_f64_opt(q.get("bs"))).unwrap_or(0.0),
            ask_size: lq.map(|q| json_f64_opt(q.get("as"))).unwrap_or(0.0),
            volume: lt.map(|t| json_f64_opt(t.get("s"))).unwrap_or(0.0),
            open_interest: 0.0,
            mark_iv: json_f64_opt(snap.get("impliedVolatility")),
            greeks,
        });
    }
    let und_px = contracts.first().map(|c| c.strike).unwrap_or(1.0).max(1e-6);
    Ok(quantlab_core::OptionChainSnapshot {
        underlying: und_u,
        ts_ns,
        underlying_price: und_px,
        risk_free_rate: 0.045,
        dividend_yield: 0.0,
        contracts,
    })
}

/// Fetches a live option-chain snapshot from Bybit, OKX, Deribit, or authenticated Alpaca.
pub async fn fetch_option_chain_snapshot(
    provider: &str,
    symbol: &str,
    alpaca_creds: Option<(&str, &str)>,
    loopback_base: Option<&str>,
) -> Result<quantlab_core::OptionChainSnapshot> {
    let allow_loopback = loopback_base.is_some();
    let ts_ns = quantlab_core::now_ns();
    let prov = provider.to_ascii_lowercase();
    let sym_clean = symbol.trim().to_uppercase();
    match prov.as_str() {
        "bybit_options" => {
            let base_coin = sym_clean
                .strip_suffix("USDT")
                .or_else(|| sym_clean.strip_suffix("USD"))
                .unwrap_or(&sym_clean);
            let coin_enc = percent_encode_component(base_coin);
            let base = loopback_base.unwrap_or("https://api.bybit.com");
            let url = format!("{base}/v5/market/tickers?category=option&baseCoin={coin_enc}");
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            parse_bybit_options_snapshot(base_coin, &body, ts_ns)
        }
        "okx_options" => {
            let uly = if sym_clean.contains('-') {
                sym_clean.clone()
            } else {
                let root = sym_clean
                    .strip_suffix("USDT")
                    .or_else(|| sym_clean.strip_suffix("USD"))
                    .unwrap_or(&sym_clean);
                format!("{root}-USD")
            };
            let uly_enc = percent_encode_component(&uly);
            let base = loopback_base.unwrap_or("https://www.okx.com");
            let sum_url = format!("{base}/api/v5/public/opt-summary?uly={uly_enc}");
            let tik_url = format!("{base}/api/v5/market/tickers?instType=OPTION&uly={uly_enc}");
            let sum_body = http_get_public_bytes(&sum_url, allow_loopback).await?;
            let tik_body = http_get_public_bytes(&tik_url, allow_loopback).await?;
            parse_okx_options_snapshot(&uly, &sum_body, &tik_body, ts_ns)
        }
        "deribit_options" => {
            let cur = sym_clean
                .strip_suffix("USDT")
                .or_else(|| sym_clean.strip_suffix("USD"))
                .unwrap_or(&sym_clean);
            let cur_enc = percent_encode_component(cur);
            let base = loopback_base.unwrap_or("https://www.deribit.com");
            let url = format!(
                "{base}/api/v2/public/get_book_summary_by_currency?currency={cur_enc}&kind=option"
            );
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            parse_deribit_options_snapshot(cur, &body, ts_ns)
        }
        "alpaca_options" => {
            let (api_key, api_secret) = alpaca_creds
                .ok_or_else(|| anyhow!("alpaca_options requires SecretVault credential_profile or APCA_API_KEY_ID / APCA_API_SECRET_KEY"))?;
            let sym_enc = percent_encode_component(&sym_clean);
            let base = loopback_base.unwrap_or("https://data.alpaca.markets");
            let url = format!("{base}/v1beta1/options/snapshots/{sym_enc}?limit=200");
            let headers = [
                ("APCA-API-KEY-ID", api_key),
                ("APCA-API-SECRET-KEY", api_secret),
            ];
            let body = http_get_public_bytes_with_headers(&url, &headers, allow_loopback).await?;
            parse_alpaca_options_snapshot(&sym_clean, &body, ts_ns)
        }
        other => bail!("Unsupported option chain provider: {other}"),
    }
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

    #[test]
    fn ssrf_ip_guard_blocks_internal_and_metadata_ips() {
        assert!(validate_outbound_ip("127.0.0.1".parse().unwrap(), false).is_err());
        assert!(validate_outbound_ip("127.0.0.1".parse().unwrap(), true).is_ok());
        assert!(validate_outbound_ip("169.254.169.254".parse().unwrap(), true).is_err());
        assert!(validate_outbound_ip("10.0.0.5".parse().unwrap(), true).is_err());
        assert!(validate_outbound_ip("192.168.1.1".parse().unwrap(), true).is_err());
        assert!(validate_outbound_ip("100.64.0.1".parse().unwrap(), true).is_err());
        assert!(validate_outbound_ip("::1".parse().unwrap(), false).is_err());
        assert!(validate_outbound_ip("::ffff:127.0.0.1".parse().unwrap(), false).is_err());
        assert!(validate_outbound_ip("fe80::1".parse().unwrap(), true).is_err());
        assert!(validate_outbound_ip("93.184.216.34".parse().unwrap(), false).is_ok());
    }

    #[test]
    fn parses_yahoo_splits_dividends_and_perp_funding_rates_chronologically() {
        let yahoo = br#"{
          "chart": {
            "result": [{
              "events": {
                "dividends": {
                  "1710000000": { "amount": 0.24, "date": 1710000000 },
                  "1700000000": { "amount": 0.24, "date": 1700000000 }
                },
                "splits": {
                  "1705000000": { "date": 1705000000, "numerator": 4, "denominator": 1 }
                }
              }
            }]
          }
        }"#;
        let yh = parse_yahoo_corporate_actions("aapl", yahoo).unwrap();
        assert_eq!(yh.len(), 3);
        assert!(matches!(
            yh[0].kind,
            CorporateActionKind::Dividend { cash_per_share, .. } if (cash_per_share - 0.24).abs() < 1e-9
        ));
        assert!(matches!(
            yh[1].kind,
            CorporateActionKind::Split { ratio } if (ratio - 4.0).abs() < 1e-9
        ));
        assert!(yh[0].ts_ns < yh[1].ts_ns && yh[1].ts_ns < yh[2].ts_ns);

        let binance = br#"[
          {"symbol":"BTCUSDT","fundingRate":"0.00015000","fundingTime":1700028800000},
          {"symbol":"BTCUSDT","fundingRate":"0.00010000","fundingTime":1700000000000},
          {"symbol":"BTCUSDT","fundingRate":"0.00012000","fundingTime":1700000000000}
        ]"#;
        let bn = parse_binance_funding_rates("BTCUSDT", binance).unwrap();
        assert_eq!(bn.len(), 2);
        assert!(matches!(
            bn[0].kind,
            CorporateActionKind::FundingRate { rate_bps } if (rate_bps - 1.2).abs() < 1e-9
        ));
        assert!(matches!(
            bn[1].kind,
            CorporateActionKind::FundingRate { rate_bps } if (rate_bps - 1.5).abs() < 1e-9
        ));

        let bybit = br#"{
          "retCode": 0,
          "result": {
            "list": [
              {"symbol":"ETHUSDT","fundingRate":"-0.00005","fundingRateTimestamp":"1700028800000"},
              {"symbol":"ETHUSDT","fundingRate":"0.0001","fundingRateTimestamp":"1700000000000"}
            ]
          }
        }"#;
        let bb = parse_bybit_funding_rates("ETHUSDT", bybit).unwrap();
        assert_eq!(bb.len(), 2);
        assert!(bb[0].ts_ns < bb[1].ts_ns);
        assert!(matches!(
            bb[1].kind,
            CorporateActionKind::FundingRate { rate_bps } if (rate_bps + 0.5).abs() < 1e-9
        ));

        let okx = br#"{
          "code": "0",
          "data": [
            {"instId":"BTC-USDT-SWAP","fundingRate":"0.0002","realizedRate":"0.00018","fundingTime":"1700028800000"},
            {"instId":"BTC-USDT-SWAP","fundingRate":"0.0001","fundingTime":"1700000000000"}
          ]
        }"#;
        let ox = parse_okx_funding_rates("BTC-USDT-SWAP", okx).unwrap();
        assert_eq!(ox.len(), 2);
        assert!(ox[0].ts_ns < ox[1].ts_ns);
        assert!(matches!(
            ox[1].kind,
            CorporateActionKind::FundingRate { rate_bps } if (rate_bps - 1.8).abs() < 1e-9
        ));
    }

    #[test]
    fn parses_yahoo_fundamentals_and_earnings_payload() {
        let sample = br#"{
          "quoteSummary": {
            "result": [{
              "assetProfile": {"sector": "Technology", "industry": "Semiconductors"},
              "summaryDetail": {
                "marketCap": {"raw": 2500000000000},
                "trailingPE": {"raw": 32.5},
                "dividendYield": {"raw": 0.002}
              },
              "defaultKeyStatistics": {
                "mostRecentQuarter": {"fmt": "2026-09-30"},
                "sharesOutstanding": {"raw": 24000000000},
                "priceToBook": {"raw": 40.0}
              },
              "financialData": {
                "returnOnEquity": {"raw": 0.92},
                "freeCashflow": {"raw": 50000000000},
                "debtToEquity": {"raw": 45.0}
              },
              "earningsHistory": {
                "history": [{
                  "quarter": {"raw": 1759190400},
                  "epsEstimate": {"raw": 1.00},
                  "epsActual": {"raw": 1.15},
                  "surprisePercent": {"raw": 0.15}
                }]
              },
              "calendarEvents": {
                "earnings": {
                  "earningsDate": [{"raw": 1767225600}],
                  "earningsAverage": {"raw": 1.25}
                }
              }
            }]
          }
        }"#;
        let (funds, earns) =
            parse_yahoo_fundamentals_and_earnings("NVDA", 1_760_000_000_000_000_000, sample)
                .unwrap();
        assert_eq!(funds.len(), 1);
        assert_eq!(
            funds[0].sector,
            quantlab_core::GicsSector::InformationTechnology
        );
        assert!((funds[0].pe_ratio.unwrap() - 32.5).abs() < 1e-9);
        assert!((funds[0].debt_to_equity.unwrap() - 0.45).abs() < 1e-9);
        assert!((funds[0].fcf_yield.unwrap() - 0.02).abs() < 1e-9);
        assert_eq!(earns.len(), 2);
        assert!((earns[0].surprise_pct.unwrap() - 15.0).abs() < 1e-9);
        assert!(earns[1].eps_actual.is_none());
    }

    #[test]
    fn option_chain_snapshot_parsers_handle_bybit_okx_deribit_and_alpaca() {
        let ts = 1_700_000_000_000_000_000_i64;
        let bybit = br#"{"result":{"list":[{"symbol":"BTC-26DEC26-95000-C","underlyingPrice":"96000","bid1Price":"2500","ask1Price":"2600","bid1Size":"1.5","ask1Size":"2.0","volume24h":"10","openInterest":"120","markIv":"0.52","delta":"0.55","gamma":"0.0001","vega":"85","theta":"-42"}]}}"#;
        let by_snap = parse_bybit_options_snapshot("BTC", bybit, ts).unwrap();
        assert_eq!(by_snap.underlying, "BTC");
        assert_eq!(by_snap.contracts.len(), 1);
        assert!((by_snap.contracts[0].strike - 95_000.0).abs() < 1e-6);
        assert!((by_snap.contracts[0].mark_iv - 0.52).abs() < 1e-6);

        let okx_sum = br#"{"data":[{"instId":"BTC-USD-261226-95000-C","fwdPx":"96100","markVol":"0.51","delta":"0.54","gamma":"0.0001","vega":"82","theta":"-40","openInterest":"75"}]}"#;
        let okx_tik = br#"{"data":[{"instId":"BTC-USD-261226-95000-C","bidPx":"2400","askPx":"2550","bidSz":"3","askSz":"2","vol24h":"12"}]}"#;
        let okx_snap = parse_okx_options_snapshot("BTC-USD", okx_sum, okx_tik, ts).unwrap();
        assert_eq!(okx_snap.contracts.len(), 1);
        assert!((okx_snap.contracts[0].bid - 2400.0).abs() < 1e-6);

        let deribit = br#"{"result":[{"instrument_name":"BTC-26DEC26-95000-C","underlying_price":96000.0,"bid_price":0.025,"ask_price":0.027,"volume":5.0,"open_interest":400.0,"mark_iv":53.0}]}"#;
        let dr_snap = parse_deribit_options_snapshot("BTC", deribit, ts).unwrap();
        assert_eq!(dr_snap.contracts.len(), 1);
        assert!((dr_snap.contracts[0].bid - 2400.0).abs() < 1e-3);
        assert!((dr_snap.contracts[0].mark_iv - 0.53).abs() < 1e-6);

        let alpaca = br#"{"snapshots":{"SPY261218C00580000":{"latestQuote":{"bp":12.5,"ap":12.8,"bs":10,"as":8},"latestTrade":{"s":4},"impliedVolatility":0.21,"greeks":{"delta":0.52,"gamma":0.03,"theta":-0.11,"vega":0.28,"rho":0.09}}}}"#;
        let al_snap = parse_alpaca_options_snapshot("SPY", alpaca, ts).unwrap();
        assert_eq!(al_snap.contracts.len(), 1);
        assert!((al_snap.contracts[0].bid - 12.5).abs() < 1e-6);
        assert!((al_snap.contracts[0].mark_iv - 0.21).abs() < 1e-6);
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
