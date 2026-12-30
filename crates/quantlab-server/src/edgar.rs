use anyhow::{anyhow, bail, Result};
use chrono::NaiveDate;
use quantlab_core::{EquityFundamentalRecord, GicsSector};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::http_client::http_get_public_bytes_with_headers;

const DEFAULT_SEC_USER_AGENT: &str = "QuantLab/3.5.0 (local-research-workstation@quantlab.local)";
const SEC_MIN_INTERVAL_MS: u64 = 125; // <= 8 req/sec compliant with SEC fair-access policy

async fn pace_sec_request() {
    static LAST_REQ: OnceLock<Mutex<Option<Instant>>> = OnceLock::new();
    let wait = {
        let lock = LAST_REQ.get_or_init(|| Mutex::new(None));
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let min_gap = Duration::from_millis(SEC_MIN_INTERVAL_MS);
        let wait = guard
            .map(|prev| min_gap.saturating_sub(now.saturating_duration_since(prev)))
            .unwrap_or(Duration::ZERO);
        *guard = Some(now + wait);
        wait
    };
    if !wait.is_zero() {
        tokio::time::sleep(wait).await;
    }
}

pub fn resolve_sec_user_agent(override_ua: Option<&str>) -> String {
    override_ua
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            std::env::var("QUANTLAB_SEC_USER_AGENT")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_SEC_USER_AGENT.to_string())
}

fn parse_filed_date_ts_ns(filed: &str) -> Option<i64> {
    let d = NaiveDate::parse_from_str(filed.trim(), "%Y-%m-%d").ok()?;
    // Filing becomes publicly known after regular close / 21:00 UTC on SEC `filed` date.
    let dt = d.and_hms_opt(21, 0, 0)?.and_utc();
    dt.timestamp_nanos_opt()
}

/// Parses SEC `/files/company_tickers.json` and resolves an uppercase equity ticker to a 10-digit CIK string.
pub fn parse_sec_company_tickers(body: &[u8], ticker: &str) -> Result<String> {
    let target = ticker.trim().to_ascii_uppercase();
    let val: Value = serde_json::from_slice(body)?;
    let obj = val
        .as_object()
        .ok_or_else(|| anyhow!("Unexpected SEC company_tickers JSON shape"))?;
    for entry in obj.values() {
        let tk = entry
            .get("ticker")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_uppercase();
        if tk == target {
            if let Some(cik_num) = entry.get("cik_str").and_then(Value::as_u64) {
                return Ok(format!("{cik_num:010}"));
            }
            if let Some(cik_str) = entry.get("cik_str").and_then(Value::as_str) {
                if let Ok(n) = cik_str.trim().parse::<u64>() {
                    return Ok(format!("{n:010}"));
                }
            }
        }
    }
    bail!("Ticker '{target}' not found in SEC EDGAR company_tickers.json")
}

#[derive(Default)]
struct PeriodBucket {
    period_end_ymd: String,
    filed_ymd: String,
    filing_ts_ns: i64,
    form: String,
    revenue: Option<f64>,
    net_income: Option<f64>,
    eps: Option<f64>,
    total_assets: Option<f64>,
    stockholders_equity: Option<f64>,
    total_debt: Option<f64>,
    free_cash_flow: Option<f64>,
    operating_cf: Option<f64>,
    capex: Option<f64>,
    shares_out: Option<f64>,
}

fn collect_us_gaap_series<'a>(
    facts_root: &'a Value,
    tags: &[&str],
    unit_keys: &[&str],
) -> Vec<&'a Value> {
    let Some(us_gaap) = facts_root
        .pointer("/facts/us-gaap")
        .and_then(Value::as_object)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for tag in tags {
        if let Some(units) = us_gaap
            .get(*tag)
            .and_then(|t| t.get("units"))
            .and_then(Value::as_object)
        {
            for uk in unit_keys {
                if let Some(arr) = units.get(*uk).and_then(Value::as_array) {
                    out.extend(arr.iter());
                    if !out.is_empty() {
                        return out;
                    }
                }
            }
        }
    }
    out
}

/// Parses SEC EDGAR XBRL `companyfacts` JSON into strictly Point-in-Time `EquityFundamentalRecord`s.
/// Every record's `filing_ts_ns` is anchored strictly to SEC's `filed` publication date (NEVER the
/// fiscal `end` date), guaranteeing zero lookahead leakage during historical backtests.
pub fn parse_sec_company_facts(
    symbol: &str,
    body: &[u8],
    sector: GicsSector,
    ref_price_by_filed: Option<&HashMap<String, f64>>,
    max_years: Option<usize>,
) -> Result<Vec<EquityFundamentalRecord>> {
    let val: Value = serde_json::from_slice(body)?;
    let sym = symbol.trim().to_uppercase();
    // Key strictly by `(period_end, filed_ymd)` so amendments/10-K/10-Q remain strictly point-in-time.
    let mut buckets: BTreeMap<(String, String), PeriodBucket> = BTreeMap::new();

    let ingest = |buckets: &mut BTreeMap<(String, String), PeriodBucket>,
                  rows: Vec<&Value>,
                  assign: fn(&mut PeriodBucket, f64)| {
        for r in rows {
            let form = r.get("form").and_then(Value::as_str).unwrap_or("");
            if !matches!(form, "10-Q" | "10-K" | "10-Q/A" | "10-K/A") {
                continue;
            }
            let Some(filed) = r.get("filed").and_then(Value::as_str) else {
                continue;
            };
            let Some(end) = r.get("end").and_then(Value::as_str) else {
                continue;
            };
            let Some(num) = r.get("val").and_then(Value::as_f64) else {
                continue;
            };
            if !num.is_finite() {
                continue;
            }
            let Some(filing_ts_ns) = parse_filed_date_ts_ns(filed) else {
                continue;
            };
            let entry = buckets
                .entry((end.to_string(), filed.to_string()))
                .or_insert_with(|| PeriodBucket {
                    period_end_ymd: end.to_string(),
                    filed_ymd: filed.to_string(),
                    filing_ts_ns,
                    form: form.to_string(),
                    ..Default::default()
                });
            assign(entry, num);
        }
    };

    ingest(
        &mut buckets,
        collect_us_gaap_series(
            &val,
            &[
                "RevenueFromContractWithCustomerExcludingAssessedTax",
                "Revenues",
                "SalesRevenueNet",
            ],
            &["USD"],
        ),
        |b, v| {
            if b.revenue.is_none() {
                b.revenue = Some(v);
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(&val, &["NetIncomeLoss"], &["USD"]),
        |b, v| {
            if b.net_income.is_none() {
                b.net_income = Some(v);
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(
            &val,
            &["EarningsPerShareDiluted", "EarningsPerShareBasic"],
            &["USD/shares"],
        ),
        |b, v| {
            if b.eps.is_none() {
                b.eps = Some(v);
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(&val, &["Assets"], &["USD"]),
        |b, v| {
            if b.total_assets.is_none() {
                b.total_assets = Some(v);
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(
            &val,
            &[
                "StockholdersEquity",
                "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
            ],
            &["USD"],
        ),
        |b, v| {
            if b.stockholders_equity.is_none() {
                b.stockholders_equity = Some(v);
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(&val, &["LongTermDebt", "LongTermDebtNoncurrent"], &["USD"]),
        |b, v| {
            if b.total_debt.is_none() {
                b.total_debt = Some(v);
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(
            &val,
            &["NetCashProvidedByUsedInOperatingActivities"],
            &["USD"],
        ),
        |b, v| {
            if b.operating_cf.is_none() {
                b.operating_cf = Some(v);
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(
            &val,
            &["PaymentsToAcquirePropertyPlantAndEquipment"],
            &["USD"],
        ),
        |b, v| {
            if b.capex.is_none() {
                b.capex = Some(v.abs());
            }
        },
    );
    ingest(
        &mut buckets,
        collect_us_gaap_series(
            &val,
            &[
                "CommonStockSharesOutstanding",
                "WeightedAverageNumberOfDilutedSharesOutstanding",
            ],
            &["shares"],
        ),
        |b, v| {
            if b.shares_out.is_none() {
                b.shares_out = Some(v);
            }
        },
    );

    let cutoff_ts_ns = max_years.filter(|&y| y > 0).map(|y| {
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
            - (y as i64) * 366 * 86_400 * 1_000_000_000
    });

    let mut out = Vec::new();
    for mut b in buckets.into_values() {
        if let Some(cut) = cutoff_ts_ns {
            if b.filing_ts_ns < cut {
                continue;
            }
        }
        if b.free_cash_flow.is_none() {
            if let (Some(ocf), Some(cx)) = (b.operating_cf, b.capex) {
                b.free_cash_flow = Some(ocf - cx);
            } else if let Some(ocf) = b.operating_cf {
                b.free_cash_flow = Some(ocf);
            }
        }
        let price_opt = ref_price_by_filed.and_then(|m| m.get(&b.filed_ymd).copied());
        let market_cap = match (price_opt, b.shares_out) {
            (Some(px), Some(sh)) if px > 0.0 && sh > 0.0 => Some(px * sh),
            _ => None,
        };
        let roe = match (b.net_income, b.stockholders_equity) {
            (Some(ni), Some(eq)) if eq.abs() > 1e-6 => Some(ni / eq),
            _ => None,
        };
        let annual_factor = if b.form.starts_with("10-Q") { 4.0 } else { 1.0 };
        let pe_ratio = match (price_opt, b.eps) {
            (Some(px), Some(eps)) if px > 0.0 && eps > 1e-6 => Some(px / (eps * annual_factor)),
            _ => None,
        };
        let pb_ratio = match (market_cap, b.stockholders_equity) {
            (Some(mc), Some(eq)) if mc > 0.0 && eq > 1e-6 => Some(mc / eq),
            _ => None,
        };
        let ev_ebitda = None;
        let debt_to_equity = match (b.total_debt, b.stockholders_equity) {
            (Some(d), Some(eq)) if eq > 1e-6 => Some(d / eq),
            _ => None,
        };
        let fcf_yield = match (b.free_cash_flow, market_cap) {
            (Some(fcf), Some(mc)) if mc > 1e-6 => Some((fcf * annual_factor) / mc),
            _ => None,
        };
        let roa = match (b.net_income, b.total_assets) {
            (Some(ni), Some(assets)) if assets > 1e-6 => Some((ni * annual_factor) / assets),
            _ => None,
        };
        let ps_ratio = match (market_cap, b.revenue) {
            (Some(mc), Some(rev)) if mc > 0.0 && rev > 1e-6 => Some(mc / (rev * annual_factor)),
            _ => None,
        };
        out.push(EquityFundamentalRecord {
            symbol: sym.clone(),
            report_period: b.period_end_ymd,
            filing_ts_ns: b.filing_ts_ns,
            market_cap,
            shares_outstanding: b.shares_out,
            sector,
            industry: String::new(),
            pe_ratio,
            pb_ratio,
            ps_ratio,
            ev_ebitda,
            roe,
            roa,
            gross_margin: None,
            operating_margin: None,
            debt_to_equity,
            fcf_yield,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            dividend_yield: None,
        });
    }
    out.sort_by_key(|r| r.filing_ts_ns);
    Ok(out)
}

/// Fetches 10-year PIT SEC EDGAR XBRL fundamentals for `ticker`, honoring `QUANTLAB_SEC_USER_AGENT`,
/// `<= 8 req/s` throttling, and optional loopback test overrides.
pub async fn fetch_sec_edgar_fundamentals(
    ticker: &str,
    sector: GicsSector,
    user_agent: Option<&str>,
    max_years: usize,
    loopback_base_url: Option<&str>,
    allow_loopback: bool,
) -> Result<(String, Vec<EquityFundamentalRecord>)> {
    let ua = resolve_sec_user_agent(user_agent);
    let (tickers_base, facts_base, use_loopback) = match loopback_base_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            if !allow_loopback {
                bail!(
                        "EDGAR loopback override disabled unless QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1"
                    );
            }
            let valid = quantlab_engine::http::validate_loopback_http_override(raw)?;
            let trimmed = valid.trim_end_matches('/').to_string();
            (trimmed.clone(), trimmed, true)
        }
        None => (
            "https://www.sec.gov".to_string(),
            "https://data.sec.gov".to_string(),
            false,
        ),
    };
    let tickers_url = format!("{tickers_base}/files/company_tickers.json");
    pace_sec_request().await;
    let hdrs = [("User-Agent", ua.as_str()), ("Accept", "application/json")];
    let tk_body = http_get_public_bytes_with_headers(&tickers_url, &hdrs, use_loopback).await?;
    let cik10 = parse_sec_company_tickers(&tk_body, ticker)?;

    let facts_url = format!("{facts_base}/api/xbrl/companyfacts/CIK{cik10}.json");
    pace_sec_request().await;
    let facts_body = http_get_public_bytes_with_headers(&facts_url, &hdrs, use_loopback).await?;
    let recs = parse_sec_company_facts(ticker, &facts_body, sector, None, Some(max_years))?;
    Ok((cik10, recs))
}
