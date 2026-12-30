use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;

use crate::http::http_request;
use crate::http::validate_loopback_http_override;

fn json_f64_opt(val: Option<&Value>) -> f64 {
    match val {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(Value::String(s)) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn encode_query_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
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
    let mut ticker_map: HashMap<String, &Value> = HashMap::new();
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

async fn get_bytes(url: &str, headers: &[(&str, &str)]) -> Result<Vec<u8>> {
    let resp = http_request("GET", url, headers, None, Some(Duration::from_secs(10))).await?;
    if !resp.is_success() {
        bail!("HTTP {} from {url}", resp.status);
    }
    Ok(resp.body)
}

/// Polls a live venue option-chain ladder (`bybit_options`, `okx_options`, `deribit_options`,
/// `alpaca_options`). Loopback overrides are accepted only when `allow_loopback_overrides` is set.
pub async fn poll_venue_option_chain(
    provider: &str,
    symbol: &str,
    alpaca_creds: Option<(&str, &str)>,
    endpoint_override: Option<&str>,
    allow_loopback_overrides: bool,
) -> Result<quantlab_core::OptionChainSnapshot> {
    let loopback_base = match endpoint_override.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => {
            if !allow_loopback_overrides {
                bail!("option_chain_endpoint_override requires allow_loopback_overrides=true");
            }
            Some(validate_loopback_http_override(raw)?)
        }
        None => None,
    };
    let ts_ns = quantlab_core::now_ns();
    let (base_sym, _) = quantlab_core::parse_qualified_symbol(symbol);
    let prov = provider.trim().to_ascii_lowercase();
    match prov.as_str() {
        "bybit_options" | "bybit" => {
            let coin = base_sym
                .strip_suffix("USDT")
                .or_else(|| base_sym.strip_suffix("USD"))
                .unwrap_or(&base_sym);
            let coin_enc = encode_query_component(coin);
            let base = loopback_base.as_deref().unwrap_or("https://api.bybit.com");
            let url = format!("{base}/v5/market/tickers?category=option&baseCoin={coin_enc}");
            let body = get_bytes(&url, &[]).await?;
            parse_bybit_options_snapshot(coin, &body, ts_ns)
        }
        "okx_options" | "okx" => {
            let uly = if base_sym.contains('-') {
                base_sym.clone()
            } else {
                let root = base_sym
                    .strip_suffix("USDT")
                    .or_else(|| base_sym.strip_suffix("USD"))
                    .unwrap_or(&base_sym);
                format!("{root}-USD")
            };
            let uly_enc = encode_query_component(&uly);
            let base = loopback_base.as_deref().unwrap_or("https://www.okx.com");
            let sum_url = format!("{base}/api/v5/public/opt-summary?uly={uly_enc}");
            let tik_url = format!("{base}/api/v5/market/tickers?instType=OPTION&uly={uly_enc}");
            let sum_body = get_bytes(&sum_url, &[]).await?;
            let tik_body = get_bytes(&tik_url, &[]).await?;
            parse_okx_options_snapshot(&uly, &sum_body, &tik_body, ts_ns)
        }
        "deribit_options" | "deribit" => {
            let cur = base_sym
                .strip_suffix("USDT")
                .or_else(|| base_sym.strip_suffix("USD"))
                .unwrap_or(&base_sym);
            let cur_enc = encode_query_component(cur);
            let base = loopback_base
                .as_deref()
                .unwrap_or("https://www.deribit.com");
            let url = format!(
                "{base}/api/v2/public/get_book_summary_by_currency?currency={cur_enc}&kind=option"
            );
            let body = get_bytes(&url, &[]).await?;
            parse_deribit_options_snapshot(cur, &body, ts_ns)
        }
        "alpaca_options" | "alpaca" => {
            let (api_key, api_secret) = alpaca_creds.ok_or_else(|| {
                anyhow!("alpaca_options requires SecretVault credential_profile or APCA_API_KEY_ID / APCA_API_SECRET_KEY")
            })?;
            let sym_enc = encode_query_component(&base_sym);
            let base = loopback_base
                .as_deref()
                .unwrap_or("https://data.alpaca.markets");
            let url = format!("{base}/v1beta1/options/snapshots/{sym_enc}?limit=200");
            let headers = [
                ("APCA-API-KEY-ID", api_key),
                ("APCA-API-SECRET-KEY", api_secret),
            ];
            let body = get_bytes(&url, &headers).await?;
            parse_alpaca_options_snapshot(&base_sym, &body, ts_ns)
        }
        other => bail!("Unsupported option chain provider: {other}"),
    }
}
