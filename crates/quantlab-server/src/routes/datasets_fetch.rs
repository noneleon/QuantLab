use super::*;

#[derive(Deserialize)]
pub(super) struct FetchPublicDatasetReq {
    pub provider: String, // "binance" | "yahoo" | "coinbase" | "stooq" | "bybit" | "okx" | "polygon" | "databento"
    pub symbol: String,
    #[serde(default = "default_interval")]
    pub interval: String, // "1m" | "5m" | "15m" | "30m" | "1h" | "4h" | "1d"
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default)]
    pub dataset_name: Option<String>,
    #[serde(default)]
    pub start_ts: Option<String>,
    #[serde(default)]
    pub end_ts: Option<String>,
    #[serde(default)]
    pub append_to_existing: bool,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub max_pages: Option<usize>,
    #[serde(default)]
    pub pacing_ms: Option<u64>,
    /// Automatically ingest splits, dividends, or perpetual 8h funding-rate schedules.
    #[serde(default = "default_true_flag")]
    pub include_actions: bool,
    /// Optional best-effort SEC EDGAR XBRL 10-year PIT fundamentals sync for US equities.
    #[serde(default)]
    pub sync_edgar_pit: bool,
    /// Optional OS Keyring credential profile ID for authenticated providers (e.g. `alpaca_options`, `polygon`, `databento`).
    #[serde(default)]
    pub credential_profile: Option<String>,
    /// Optional Databento schema (`ohlcv-1m`, `ohlcv-1h`, `ohlcv-1d`, `trades`, `mbp-1`, `mbp-10`).
    #[serde(default)]
    pub schema: Option<String>,
    /// Optional loopback-only (`http://127.0.0.1:<port>`) base URL override for deterministic local/CI pagination tests.
    #[serde(default)]
    pub loopback_base_url: Option<String>,
}

pub(super) async fn fetch_public_dataset(
    State(st): State<Arc<AppState>>,
    Json(req): Json<FetchPublicDatasetReq>,
) -> ApiResult<Value> {
    let raw_sym = validate_public_symbol(&req.symbol)?;
    let (mut start_ns, end_ns) =
        parse_optional_bounds_ns(req.start_ts.as_deref(), req.end_ts.as_deref())?;
    let loopback_base = match req.loopback_base_url.as_deref() {
        Some(raw) if !raw.trim().is_empty() => {
            if !st.allow_loopback_test_overrides {
                return Err(anyhow::anyhow!(
                    "loopback_base_url overrides are disabled unless QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1"
                )
                .into());
            }
            Some(validate_loopback_http_override(raw)?)
        }
        _ => None,
    };
    let allow_loopback = loopback_base.is_some();
    let include_actions = req.include_actions;
    let progress_run_id = req
        .run_id
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("backfill-{}", uuid::Uuid::new_v4()));
    let append_to_existing = req.append_to_existing;

    match req.provider.to_ascii_lowercase().as_str() {
        prov @ ("bybit_options" | "okx_options" | "deribit_options" | "alpaca_options") => {
            let alpaca_creds: Option<(String, String)> = if prov == "alpaca_options" {
                if let Some(pid) = req
                    .credential_profile
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let c = st.vault.load_broker_credentials(pid)?;
                    Some((c.api_key, c.api_secret))
                } else {
                    let k = std::env::var("APCA_API_KEY_ID").unwrap_or_default();
                    let s = std::env::var("APCA_API_SECRET_KEY").unwrap_or_default();
                    if !k.is_empty() && !s.is_empty() {
                        Some((k, s))
                    } else {
                        None
                    }
                }
            } else {
                None
            };
            let creds_ref = alpaca_creds.as_ref().map(|(k, s)| (k.as_str(), s.as_str()));
            let snapshot = crate::http_client::fetch_option_chain_snapshot(
                prov,
                &raw_sym,
                creds_ref,
                loopback_base.as_deref(),
            )
            .await?;
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| {
                    format!(
                        "{}-{}-options",
                        prov.trim_end_matches("_options"),
                        raw_sym.to_lowercase().replace(['/', '-'], "_")
                    )
                });
            let cat = st.catalog.clone();
            let desc = format!(
                "Real option chain snapshot fetched from {prov} for {} ({} contracts)",
                snapshot.underlying,
                snapshot.contracts.len()
            );
            let mut chains = vec![snapshot];
            if append_to_existing {
                let ds_lookup = ds_name.clone();
                if let Ok(existing) = tokio::task::spawn_blocking({
                    let c = cat.clone();
                    move || c.get(&ds_lookup)
                })
                .await
                .unwrap_or_else(|e| Err(anyhow::anyhow!("{e}")))
                {
                    if let Ok(mut prev) = quantlab_data::io::read_option_chains_parquet(
                        std::path::Path::new(&existing.file_path),
                    ) {
                        prev.extend(chains);
                        chains = prev;
                    }
                }
            }
            let info = tokio::task::spawn_blocking(move || {
                cat.save_option_chains_dataset(
                    &ds_name,
                    &desc,
                    quantlab_core::DataProvenance::RealHistorical,
                    chains,
                )
            })
            .await
            .map_err(|e| anyhow::anyhow!("option chain save failed: {e}"))??;
            Ok(Json(serde_json::json!({ "dataset": info })))
        }
        "binance" | "binance_vision" | "binance_futures" => {
            let is_futures = req.provider.eq_ignore_ascii_case("binance_futures");
            let mut sym = raw_sym.replace(['-', '/', '_'], "");
            if sym.len() <= 4 && !sym.ends_with("USDT") && !sym.ends_with("BTC") {
                sym.push_str("USDT");
            }
            let (interval, resolution, interval_ms) = match req.interval.as_str() {
                "1m" => ("1m", Resolution::Minute, 60_000_i64),
                "5m" => ("5m", Resolution::Minute, 300_000_i64),
                "15m" => ("15m", Resolution::Minute, 900_000_i64),
                "30m" => ("30m", Resolution::Minute, 1_800_000_i64),
                "4h" => ("4h", Resolution::Hour, 14_400_000_i64),
                "1d" => ("1d", Resolution::Daily, 86_400_000_i64),
                _ => ("1h", Resolution::Hour, 3_600_000_i64),
            };
            let ds_prefix = if is_futures {
                "binance-perp"
            } else {
                "binance"
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("{ds_prefix}-{}-{interval}", sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let base_url = loopback_base.clone().unwrap_or_else(|| {
                if is_futures {
                    "https://fapi.binance.com".to_string()
                } else {
                    "https://data-api.binance.vision".to_string()
                }
            });
            let kline_path = if is_futures {
                "/fapi/v1/klines"
            } else {
                "/api/v3/klines"
            };
            let sym_enc = percent_encode_component(&sym);
            let paginated = start_ns.is_some() || end_ns.is_some();

            let bars = if !paginated {
                let limit = req.limit.clamp(50, 1000);
                let url = format!(
                    "{base_url}{kline_path}?symbol={sym_enc}&interval={interval}&limit={limit}"
                );
                let body = http_get_public_bytes(&url, allow_loopback).await?;
                let fetched = parse_binance_kline_rows(&sym, &body)?;
                let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                    run_id: progress_run_id.clone(),
                    processed: fetched.len(),
                    total: fetched.len().max(1),
                    pct: 100.0,
                    p99_us: 0.0,
                    equity: 1.0,
                });
                fetched
            } else {
                let page_limit = req.limit.clamp(1, 1000);
                let max_pages = req.max_pages.unwrap_or(60).clamp(1, 500);
                let pacing = Duration::from_millis(req.pacing_ms.unwrap_or(120).min(5_000));
                let end_ms = (end_ns.unwrap_or_else(quantlab_core::now_ns) / 1_000_000).max(0);
                let mut cursor_start_ms = start_ns
                    .map(|ns| (ns / 1_000_000).max(0))
                    .unwrap_or_else(|| (end_ms - (page_limit as i64) * interval_ms * 3).max(0));
                if cursor_start_ms > end_ms {
                    return Err(anyhow::anyhow!("Backfill start_ts is after end_ts").into());
                }
                let est_total = (((end_ms - cursor_start_ms) / interval_ms) as usize + 1).max(1);
                let mut acc: Vec<Bar> = Vec::new();

                for page_idx in 0..max_pages {
                    if cursor_start_ms > end_ms {
                        break;
                    }
                    if page_idx > 0 && !pacing.is_zero() {
                        tokio::time::sleep(pacing).await;
                    }
                    let url = format!(
                        "{base_url}{kline_path}?symbol={sym_enc}&interval={interval}&startTime={cursor_start_ms}&endTime={end_ms}&limit={page_limit}"
                    );
                    let body = http_get_public_bytes(&url, allow_loopback).await?;
                    let mut page_bars = parse_binance_kline_rows(&sym, &body)?;
                    page_bars.retain(|b| (b.ts_ns / 1_000_000) <= end_ms);
                    if page_bars.is_empty() {
                        break;
                    }
                    let raw_count = page_bars.len();
                    let last_ms = page_bars
                        .last()
                        .map(|b| b.ts_ns / 1_000_000)
                        .unwrap_or(end_ms);
                    acc.extend(page_bars);

                    let pct = ((acc.len() as f64 / est_total as f64) * 100.0).clamp(1.0, 99.0);
                    let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                        run_id: progress_run_id.clone(),
                        processed: acc.len(),
                        total: est_total.max(acc.len()),
                        pct,
                        p99_us: 0.0,
                        equity: (page_idx + 1) as f64,
                    });

                    let next_ms = last_ms.saturating_add(interval_ms);
                    if next_ms <= cursor_start_ms || next_ms > end_ms || raw_count < page_limit {
                        break;
                    }
                    cursor_start_ms = next_ms;
                }
                acc
            };

            if bars.is_empty() {
                return Err(anyhow::anyhow!("No valid klines returned for {sym}").into());
            }
            let min_bar_ms = bars.first().map(|b| b.ts_ns / 1_000_000);
            let max_bar_ms = bars.last().map(|b| b.ts_ns / 1_000_000);
            let desc = if is_futures {
                format!("Binance USD-M perpetual historical klines ({sym} {interval})")
            } else {
                format!("Binance Vision public historical klines ({sym} {interval})")
            };
            let asset_class = if is_futures {
                AssetClass::Futures
            } else {
                AssetClass::Crypto
            };
            let stream_tx = st.stream_tx.clone();
            let ds_name_for_ca = ds_name.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    asset_class,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions && (is_futures || sym.ends_with("USDT") || sym.ends_with("USDC")) {
                let fund_res = fetch_perp_funding_history(
                    "binance_futures",
                    &sym,
                    start_ns.map(|ns| ns / 1_000_000).or(min_bar_ms),
                    end_ns.map(|ns| ns / 1_000_000).or(max_bar_ms),
                    loopback_base.as_deref(),
                )
                .await;
                if let Ok(funding_actions) = fund_res {
                    if !funding_actions.is_empty() {
                        let cat_ca = st.catalog.clone();
                        info = run_blocking(move || {
                            cat_ca.merge_corporate_actions(&ds_name_for_ca, funding_actions)
                        })
                        .await?;
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "coinbase" => {
            let clean = raw_sym.replace('/', "-");
            let cb_sym = if clean.contains('-') {
                clean
            } else if let Some(base) = clean.strip_suffix("USDT") {
                format!("{base}-USD")
            } else if let Some(base) = clean.strip_suffix("USD") {
                format!("{base}-USD")
            } else {
                format!("{clean}-USD")
            };
            let (gran, resolution, label) = match req.interval.as_str() {
                "1m" => (60_i64, Resolution::Minute, "1m"),
                "5m" => (300_i64, Resolution::Minute, "5m"),
                "15m" => (900_i64, Resolution::Minute, "15m"),
                "1d" => (86_400_i64, Resolution::Daily, "1d"),
                _ => (3_600_i64, Resolution::Hour, "1h"),
            };
            let bar_sym = cb_sym.replace('-', "");
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("coinbase-{}-{label}", bar_sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let base_url =
                loopback_base.unwrap_or_else(|| "https://api.exchange.coinbase.com".to_string());
            let cb_enc = percent_encode_component(&cb_sym);
            let paginated = start_ns.is_some() || end_ns.is_some();

            let parse_cb_rows = |body: &[u8]| -> anyhow::Result<Vec<Bar>> {
                let val: Value = serde_json::from_slice(body).map_err(|_| {
                    let preview: String = String::from_utf8_lossy(body).chars().take(160).collect();
                    anyhow::anyhow!("Non-JSON response from Coinbase Exchange: {preview}")
                })?;
                if let Some(msg) = val.get("message").and_then(|m| m.as_str()) {
                    anyhow::bail!("Coinbase Exchange error ({cb_sym}): {msg}");
                }
                let rows = val.as_array().ok_or_else(|| {
                    anyhow::anyhow!("Unexpected Coinbase Exchange candles payload")
                })?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let Some(arr) = row.as_array() else { continue };
                    if arr.len() < 6 {
                        continue;
                    }
                    let ts_sec = arr[0].as_i64().unwrap_or(0);
                    let low = arr[1].as_f64().unwrap_or(0.0);
                    let high = arr[2].as_f64().unwrap_or(0.0);
                    let open = arr[3].as_f64().unwrap_or(0.0);
                    let close = arr[4].as_f64().unwrap_or(0.0);
                    let volume = arr[5].as_f64().unwrap_or(0.0);
                    if ts_sec > 0 && close > 0.0 {
                        out.push(Bar {
                            symbol: bar_sym.clone(),
                            ts_ns: ts_sec * 1_000_000_000,
                            open,
                            high,
                            low,
                            close,
                            volume,
                        });
                    }
                }
                out.sort_by_key(|b| b.ts_ns);
                Ok(out)
            };

            let mut bars = if !paginated {
                let url = format!("{base_url}/products/{cb_enc}/candles?granularity={gran}");
                let body = http_get_public_bytes(&url, allow_loopback).await?;
                let mut out = parse_cb_rows(&body)?;
                let limit = req.limit.clamp(50, 1000);
                if out.len() > limit {
                    out = out.split_off(out.len() - limit);
                }
                let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                    run_id: progress_run_id.clone(),
                    processed: out.len(),
                    total: out.len().max(1),
                    pct: 100.0,
                    p99_us: 0.0,
                    equity: 1.0,
                });
                out
            } else {
                let page_candles = (req.limit.clamp(1, 300)) as i64;
                let max_pages = req.max_pages.unwrap_or(40).clamp(1, 300);
                let pacing = Duration::from_millis(req.pacing_ms.unwrap_or(150).min(5_000));
                let end_sec = (end_ns.unwrap_or_else(quantlab_core::now_ns) / 1_000_000_000).max(1);
                let mut cursor_sec = start_ns
                    .map(|ns| (ns / 1_000_000_000).max(0))
                    .unwrap_or_else(|| (end_sec - page_candles * gran * 3).max(0));
                let est_total = (((end_sec - cursor_sec).max(gran) / gran) as usize + 1).max(1);
                let mut acc = Vec::new();

                for page_idx in 0..max_pages {
                    if cursor_sec > end_sec {
                        break;
                    }
                    if page_idx > 0 && !pacing.is_zero() {
                        tokio::time::sleep(pacing).await;
                    }
                    let win_end = (cursor_sec + page_candles * gran - 1).min(end_sec);
                    let s_iso = percent_encode_component(
                        &chrono::TimeZone::timestamp_opt(&chrono::Utc, cursor_sec, 0)
                            .single()
                            .unwrap_or_else(chrono::Utc::now)
                            .to_rfc3339(),
                    );
                    let e_iso = percent_encode_component(
                        &chrono::TimeZone::timestamp_opt(&chrono::Utc, win_end, 0)
                            .single()
                            .unwrap_or_else(chrono::Utc::now)
                            .to_rfc3339(),
                    );
                    let url = format!(
                        "{base_url}/products/{cb_enc}/candles?granularity={gran}&start={s_iso}&end={e_iso}"
                    );
                    let body = http_get_public_bytes(&url, allow_loopback).await?;
                    let page_bars = parse_cb_rows(&body)?;
                    acc.extend(page_bars);

                    let pct = ((acc.len() as f64 / est_total as f64) * 100.0).clamp(1.0, 99.0);
                    let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                        run_id: progress_run_id.clone(),
                        processed: acc.len(),
                        total: est_total.max(acc.len()),
                        pct,
                        p99_us: 0.0,
                        equity: (page_idx + 1) as f64,
                    });

                    cursor_sec = win_end + 1;
                }
                acc
            };

            bars.sort_by_key(|b| b.ts_ns);
            if bars.is_empty() {
                return Err(
                    anyhow::anyhow!("Coinbase returned no valid candles for {cb_sym}").into(),
                );
            }
            let desc = format!("Coinbase Exchange spot candles ({cb_sym} {label})");
            let stream_tx = st.stream_tx.clone();
            let info = run_blocking(move || {
                st.catalog.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Crypto,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "stooq" => {
            let stooq_sym = normalize_stooq_symbol(&raw_sym);
            let display_sym = raw_sym.strip_suffix(".US").unwrap_or(&raw_sym).to_string();
            let (stooq_i, label) = match req.interval.as_str() {
                "1w" | "w" => ("w", "1w"),
                "1mo" | "m" => ("m", "1mo"),
                _ => ("d", "1d"),
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("stooq-{}-{label}", display_sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let base_url = loopback_base.unwrap_or_else(|| "https://stooq.com".to_string());
            let sym_enc = percent_encode_component(&stooq_sym);
            let mut url = format!("{base_url}/q/d/l/?s={sym_enc}&i={stooq_i}");
            if let Some(sns) = start_ns {
                let d1 = chrono::TimeZone::timestamp_nanos(&chrono::Utc, sns)
                    .format("%Y%m%d")
                    .to_string();
                url.push_str(&format!("&d1={d1}"));
            }
            if let Some(ens) = end_ns {
                let d2 = chrono::TimeZone::timestamp_nanos(&chrono::Utc, ens)
                    .format("%Y%m%d")
                    .to_string();
                url.push_str(&format!("&d2={d2}"));
            }
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            let mut bars = parse_stooq_csv(&display_sym, &body)?;
            if let Some(sns) = start_ns {
                bars.retain(|b| b.ts_ns >= sns);
            }
            if let Some(ens) = end_ns {
                bars.retain(|b| b.ts_ns <= ens);
            }
            if start_ns.is_none() && end_ns.is_none() {
                let limit = req.limit.clamp(50, 5000);
                if bars.len() > limit {
                    bars = bars.split_off(bars.len() - limit);
                }
            }
            let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                run_id: progress_run_id.clone(),
                processed: bars.len(),
                total: bars.len().max(1),
                pct: 100.0,
                p99_us: 0.0,
                equity: 1.0,
            });
            let desc = format!("Stooq historical CSV OHLCV bars ({stooq_sym} {label})");
            let stream_tx = st.stream_tx.clone();
            let info = run_blocking(move || {
                st.catalog.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Equity,
                    Resolution::Daily,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "yahoo" => {
            let yh_sym = raw_sym.strip_suffix(".US").unwrap_or(&raw_sym).to_string();
            let (yh_interval, yh_range, resolution, chunk_secs) = match req.interval.as_str() {
                "1m" => ("1m", "7d", Resolution::Minute, 6 * 86_400_i64),
                "5m" => ("5m", "60d", Resolution::Minute, 55 * 86_400_i64),
                "15m" => ("15m", "60d", Resolution::Minute, 55 * 86_400_i64),
                "1h" => ("1h", "730d", Resolution::Hour, 365 * 86_400_i64),
                _ => ("1d", "5y", Resolution::Daily, 1825 * 86_400_i64),
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("yahoo-{}-{yh_interval}", yh_sym.to_lowercase()));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;

            let yh_enc = percent_encode_component(&yh_sym);
            let paginated = start_ns.is_some() || end_ns.is_some();
            let events_qs = if include_actions {
                "&events=div,split"
            } else {
                ""
            };
            let mut extracted_actions: Vec<CorporateAction> = Vec::new();

            let mut bars = if !paginated {
                let body = if let Some(ref base) = loopback_base {
                    let url = format!(
                        "{base}/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}{events_qs}"
                    );
                    http_get_public_bytes(&url, allow_loopback).await?
                } else {
                    let url1 = format!(
                        "https://query1.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}{events_qs}"
                    );
                    match http_get_public_bytes(&url1, allow_loopback).await {
                        Ok(b) => b,
                        Err(_) => {
                            let url2 = format!(
                                "https://query2.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&range={yh_range}{events_qs}"
                            );
                            http_get_public_bytes(&url2, allow_loopback).await?
                        }
                    }
                };
                if include_actions {
                    if let Ok(ca) = parse_yahoo_corporate_actions(&yh_sym, &body) {
                        extracted_actions.extend(ca);
                    }
                }
                let mut out = parse_yahoo_chart_bars(&yh_sym, &body)?;
                let limit = req.limit.clamp(50, 5000);
                if out.len() > limit {
                    out = out.split_off(out.len() - limit);
                }
                let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                    run_id: progress_run_id.clone(),
                    processed: out.len(),
                    total: out.len().max(1),
                    pct: 100.0,
                    p99_us: 0.0,
                    equity: 1.0,
                });
                out
            } else {
                let max_pages = req.max_pages.unwrap_or(24).clamp(1, 120);
                let pacing = Duration::from_millis(req.pacing_ms.unwrap_or(200).min(5_000));
                let end_sec = (end_ns.unwrap_or_else(quantlab_core::now_ns) / 1_000_000_000).max(1);
                let mut cursor_sec = start_ns
                    .map(|ns| (ns / 1_000_000_000).max(0))
                    .unwrap_or_else(|| (end_sec - chunk_secs).max(0));
                let total_windows =
                    (((end_sec - cursor_sec).max(1) / chunk_secs) as usize + 1).max(1);
                let mut acc = Vec::new();

                for page_idx in 0..max_pages {
                    if cursor_sec >= end_sec {
                        break;
                    }
                    if page_idx > 0 && !pacing.is_zero() {
                        tokio::time::sleep(pacing).await;
                    }
                    let win_end = (cursor_sec + chunk_secs).min(end_sec);
                    let body = if let Some(ref base) = loopback_base {
                        let url = format!(
                            "{base}/v8/finance/chart/{yh_enc}?interval={yh_interval}&period1={cursor_sec}&period2={win_end}{events_qs}"
                        );
                        http_get_public_bytes(&url, allow_loopback).await?
                    } else {
                        let url1 = format!(
                            "https://query1.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&period1={cursor_sec}&period2={win_end}{events_qs}"
                        );
                        match http_get_public_bytes(&url1, allow_loopback).await {
                            Ok(b) => b,
                            Err(_) => {
                                let url2 = format!(
                                    "https://query2.finance.yahoo.com/v8/finance/chart/{yh_enc}?interval={yh_interval}&period1={cursor_sec}&period2={win_end}{events_qs}"
                                );
                                http_get_public_bytes(&url2, allow_loopback).await?
                            }
                        }
                    };
                    if include_actions {
                        if let Ok(ca) = parse_yahoo_corporate_actions(&yh_sym, &body) {
                            extracted_actions.extend(ca);
                        }
                    }
                    let page_bars = parse_yahoo_chart_bars(&yh_sym, &body)?;
                    acc.extend(page_bars);

                    let pct =
                        (((page_idx + 1) as f64 / total_windows as f64) * 100.0).clamp(1.0, 99.0);
                    let _ = st.stream_tx.send(EngineStreamEvent::Progress {
                        run_id: progress_run_id.clone(),
                        processed: acc.len(),
                        total: acc.len().max(total_windows),
                        pct,
                        p99_us: 0.0,
                        equity: (page_idx + 1) as f64,
                    });

                    cursor_sec = win_end;
                }
                acc
            };

            if let Some(sns) = start_ns {
                bars.retain(|b| b.ts_ns >= sns);
                extracted_actions.retain(|a| a.ts_ns >= sns);
            }
            if let Some(ens) = end_ns {
                bars.retain(|b| b.ts_ns <= ens);
                extracted_actions.retain(|a| a.ts_ns <= ens);
            }
            if bars.is_empty() {
                return Err(
                    anyhow::anyhow!("Yahoo Finance returned no valid bars for {yh_sym}").into(),
                );
            }
            let asset_class = SymbolProperties::preset_for(&yh_sym).asset_class;
            let desc = format!("Yahoo Finance historical OHLCV bars ({yh_sym} {yh_interval})");
            let stream_tx = st.stream_tx.clone();
            let ds_name_for_ca = ds_name.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    asset_class,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions && !extracted_actions.is_empty() {
                let cat_ca = st.catalog.clone();
                let ds_ca = ds_name_for_ca.clone();
                info =
                    run_blocking(move || cat_ca.merge_corporate_actions(&ds_ca, extracted_actions))
                        .await?;
            }
            if include_actions {
                let qs_modules = "assetProfile,summaryDetail,defaultKeyStatistics,financialData,earningsHistory,calendarEvents";
                let qs_res = if let Some(ref base) = loopback_base {
                    let url =
                        format!("{base}/v10/finance/quoteSummary/{yh_enc}?modules={qs_modules}");
                    http_get_public_bytes(&url, allow_loopback).await
                } else {
                    let url1 = format!(
                        "https://query1.finance.yahoo.com/v10/finance/quoteSummary/{yh_enc}?modules={qs_modules}"
                    );
                    match http_get_public_bytes(&url1, allow_loopback).await {
                        Ok(b) => Ok(b),
                        Err(_) => {
                            let url2 = format!(
                                "https://query2.finance.yahoo.com/v10/finance/quoteSummary/{yh_enc}?modules={qs_modules}"
                            );
                            http_get_public_bytes(&url2, allow_loopback).await
                        }
                    }
                };
                match qs_res {
                    Ok(qs_bytes) => {
                        let filing_ts_ns = quantlab_core::now_ns();
                        match crate::http_client::parse_yahoo_fundamentals_and_earnings(
                            &yh_sym,
                            filing_ts_ns,
                            &qs_bytes,
                        ) {
                            Ok((funds, earnings)) => {
                                if !funds.is_empty() || !earnings.is_empty() {
                                    let cat_eq = st.catalog.clone();
                                    let ds_eq = ds_name_for_ca.clone();
                                    info = run_blocking(move || {
                                        let cur = cat_eq.get(&ds_eq)?;
                                        let mut merged_f = cur.fundamentals;
                                        merged_f.extend(funds);
                                        let mut merged_e = cur.earnings_events;
                                        merged_e.extend(earnings);
                                        cat_eq.update_equity_metadata(
                                            &ds_eq,
                                            merged_f,
                                            merged_e,
                                            cur.constituent_windows,
                                        )
                                    })
                                    .await?;
                                }
                            }
                            Err(e) => {
                                let cat_w = st.catalog.clone();
                                let ds_w = ds_name_for_ca.clone();
                                let warn_msg =
                                    format!("Yahoo quoteSummary parse skipped for {yh_sym}: {e}");
                                if let Ok(updated) =
                                    run_blocking(move || cat_w.append_warning(&ds_w, warn_msg))
                                        .await
                                {
                                    info = updated;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        let cat_w = st.catalog.clone();
                        let ds_w = ds_name_for_ca.clone();
                        let warn_msg = format!(
                            "Yahoo quoteSummary unavailable for {yh_sym} (OHLCV saved): {e}"
                        );
                        if let Ok(updated) =
                            run_blocking(move || cat_w.append_warning(&ds_w, warn_msg)).await
                        {
                            info = updated;
                        }
                    }
                }
            }
            if req.sync_edgar_pit {
                match crate::edgar::fetch_sec_edgar_fundamentals(
                    &yh_sym,
                    quantlab_core::GicsSector::Unknown,
                    None,
                    10,
                    loopback_base.as_deref(),
                    allow_loopback,
                )
                .await
                {
                    Ok((_cik, recs)) if !recs.is_empty() => {
                        let cat_eq = st.catalog.clone();
                        let ds_eq = ds_name_for_ca.clone();
                        info = run_blocking(move || {
                            let cur = cat_eq.get(&ds_eq)?;
                            let mut merged_f = cur.fundamentals;
                            merged_f.extend(recs);
                            cat_eq.update_equity_metadata(
                                &ds_eq,
                                merged_f,
                                cur.earnings_events,
                                cur.constituent_windows,
                            )
                        })
                        .await?;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let cat_w = st.catalog.clone();
                        let ds_w = ds_name_for_ca.clone();
                        let warn_msg = format!("SEC EDGAR PIT sync skipped for {yh_sym}: {e}");
                        if let Ok(updated) =
                            run_blocking(move || cat_w.append_warning(&ds_w, warn_msg)).await
                        {
                            info = updated;
                        }
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "bybit" | "bybit_perp" => {
            let mut sym = raw_sym.replace(['-', '/', '_'], "");
            if sym.len() <= 4 && !sym.ends_with("USDT") && !sym.ends_with("USDC") {
                sym.push_str("USDT");
            }
            let (bb_iv, resolution) = match req.interval.as_str() {
                "1m" => ("1", Resolution::Minute),
                "5m" => ("5", Resolution::Minute),
                "15m" => ("15", Resolution::Minute),
                "30m" => ("30", Resolution::Minute),
                "4h" => ("240", Resolution::Hour),
                "1d" => ("D", Resolution::Daily),
                _ => ("60", Resolution::Hour),
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("bybit-perp-{}-{}", sym.to_lowercase(), req.interval));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;
            let base = loopback_base
                .clone()
                .unwrap_or_else(|| "https://api.bybit.com".to_string());
            let limit = req.limit.clamp(1, 1000);
            let sym_enc = percent_encode_component(&sym);
            let mut url = format!(
                "{base}/v5/market/kline?category=linear&symbol={sym_enc}&interval={bb_iv}&limit={limit}"
            );
            if let Some(s) = start_ns {
                url.push_str(&format!("&start={}", s / 1_000_000));
            }
            if let Some(e) = end_ns {
                url.push_str(&format!("&end={}", e / 1_000_000));
            }
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            let val: Value = serde_json::from_slice(&body)
                .map_err(|e| anyhow::anyhow!("Invalid Bybit klines JSON: {e}"))?;
            let mut bars = Vec::new();
            if let Some(list) = val.pointer("/result/list").and_then(|v| v.as_array()) {
                for row in list {
                    let Some(arr) = row.as_array() else { continue };
                    if arr.len() < 6 {
                        continue;
                    }
                    let ts_ms = arr[0]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    let pf = |i: usize| {
                        arr[i]
                            .as_str()
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0)
                    };
                    if ts_ms > 0 && pf(4) > 0.0 {
                        bars.push(Bar {
                            symbol: sym.clone(),
                            ts_ns: ts_ms.saturating_mul(1_000_000),
                            open: pf(1),
                            high: pf(2),
                            low: pf(3),
                            close: pf(4),
                            volume: pf(5),
                        });
                    }
                }
            }
            bars.sort_by_key(|b| b.ts_ns);
            if bars.is_empty() {
                return Err(anyhow::anyhow!("Bybit returned no valid klines for {sym}").into());
            }
            let min_bar_ms = bars.first().map(|b| b.ts_ns / 1_000_000);
            let max_bar_ms = bars.last().map(|b| b.ts_ns / 1_000_000);
            let desc = format!("Bybit V5 linear perpetual klines ({sym} {})", req.interval);
            let ds_name_for_ca = ds_name.clone();
            let stream_tx = st.stream_tx.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Futures,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions {
                if let Ok(funding_actions) = fetch_perp_funding_history(
                    "bybit",
                    &sym,
                    start_ns.map(|ns| ns / 1_000_000).or(min_bar_ms),
                    end_ns.map(|ns| ns / 1_000_000).or(max_bar_ms),
                    loopback_base.as_deref(),
                )
                .await
                {
                    if !funding_actions.is_empty() {
                        let cat_ca = st.catalog.clone();
                        info = run_blocking(move || {
                            cat_ca.merge_corporate_actions(&ds_name_for_ca, funding_actions)
                        })
                        .await?;
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "okx" | "okx_perp" => {
            let inst_id = if raw_sym.contains('-') {
                raw_sym.clone()
            } else if let Some(base_s) = raw_sym.strip_suffix("USDT") {
                format!("{base_s}-USDT-SWAP")
            } else {
                format!("{raw_sym}-USDT-SWAP")
            };
            let (ox_iv, resolution) = match req.interval.as_str() {
                "1m" => ("1m", Resolution::Minute),
                "5m" => ("5m", Resolution::Minute),
                "15m" => ("15m", Resolution::Minute),
                "30m" => ("30m", Resolution::Minute),
                "4h" => ("4H", Resolution::Hour),
                "1d" => ("1D", Resolution::Daily),
                _ => ("1H", Resolution::Hour),
            };
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("okx-perp-{}-{}", inst_id.to_lowercase(), req.interval));
            start_ns = resolve_incremental_resume_start(
                st.catalog.clone(),
                &ds_name,
                append_to_existing,
                start_ns,
            )
            .await;
            let base = loopback_base
                .clone()
                .unwrap_or_else(|| "https://www.okx.com".to_string());
            let limit = req.limit.clamp(1, 300);
            let enc = percent_encode_component(&inst_id);
            let mut url =
                format!("{base}/api/v5/market/candles?instId={enc}&bar={ox_iv}&limit={limit}");
            if let Some(e) = end_ns {
                url.push_str(&format!("&after={}", e / 1_000_000));
            }
            if let Some(s) = start_ns {
                url.push_str(&format!("&before={}", (s / 1_000_000).saturating_sub(1)));
            }
            let body = http_get_public_bytes(&url, allow_loopback).await?;
            let val: Value = serde_json::from_slice(&body)
                .map_err(|e| anyhow::anyhow!("Invalid OKX candles JSON: {e}"))?;
            let mut bars = Vec::new();
            if let Some(list) = val.get("data").and_then(|v| v.as_array()) {
                for row in list {
                    let Some(arr) = row.as_array() else { continue };
                    if arr.len() < 6 {
                        continue;
                    }
                    let ts_ms = arr[0]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    let pf = |i: usize| {
                        arr[i]
                            .as_str()
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0)
                    };
                    if ts_ms > 0 && pf(4) > 0.0 {
                        bars.push(Bar {
                            symbol: inst_id.clone(),
                            ts_ns: ts_ms.saturating_mul(1_000_000),
                            open: pf(1),
                            high: pf(2),
                            low: pf(3),
                            close: pf(4),
                            volume: pf(5),
                        });
                    }
                }
            }
            bars.sort_by_key(|b| b.ts_ns);
            if bars.is_empty() {
                return Err(anyhow::anyhow!("OKX returned no valid candles for {inst_id}").into());
            }
            let min_bar_ms = bars.first().map(|b| b.ts_ns / 1_000_000);
            let max_bar_ms = bars.last().map(|b| b.ts_ns / 1_000_000);
            let desc = format!(
                "OKX V5 swap historical candles ({inst_id} {})",
                req.interval
            );
            let ds_name_for_ca = ds_name.clone();
            let stream_tx = st.stream_tx.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Futures,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if include_actions {
                if let Ok(funding_actions) = fetch_perp_funding_history(
                    "okx",
                    &inst_id,
                    start_ns.map(|ns| ns / 1_000_000).or(min_bar_ms),
                    end_ns.map(|ns| ns / 1_000_000).or(max_bar_ms),
                    loopback_base.as_deref(),
                )
                .await
                {
                    if !funding_actions.is_empty() {
                        let cat_ca = st.catalog.clone();
                        info = run_blocking(move || {
                            cat_ca.merge_corporate_actions(&ds_name_for_ca, funding_actions)
                        })
                        .await?;
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "polygon" | "polygon_io" => {
            let api_key = if let Some(pid) = req
                .credential_profile
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                st.vault.load_broker_credentials(pid)?.api_key
            } else {
                std::env::var("POLYGON_API_KEY")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Polygon.io requires credential_profile or POLYGON_API_KEY environment variable"
                        )
                    })?
            };
            let (multiplier, timespan, resolution) = match req.interval.as_str() {
                "1m" => (1, "minute", Resolution::Minute),
                "5m" => (5, "minute", Resolution::Minute),
                "15m" => (15, "minute", Resolution::Minute),
                "30m" => (30, "minute", Resolution::Minute),
                "1h" => (1, "hour", Resolution::Hour),
                "4h" => (4, "hour", Resolution::Hour),
                _ => (1, "day", Resolution::Daily),
            };
            let from_ymd = start_ns
                .and_then(|ns| {
                    chrono::DateTime::from_timestamp_nanos(ns)
                        .format("%Y-%m-%d")
                        .to_string()
                        .into()
                })
                .unwrap_or_else(|| {
                    (chrono::Utc::now() - chrono::Duration::days(365))
                        .format("%Y-%m-%d")
                        .to_string()
                });
            let to_ymd = end_ns
                .and_then(|ns| {
                    chrono::DateTime::from_timestamp_nanos(ns)
                        .format("%Y-%m-%d")
                        .to_string()
                        .into()
                })
                .unwrap_or_else(|| chrono::Utc::now().format("%Y-%m-%d").to_string());
            let base = loopback_base
                .clone()
                .unwrap_or_else(|| "https://api.polygon.io".to_string());
            let sym_enc = percent_encode_component(&raw_sym);
            let limit = req.limit.clamp(1, 50_000);
            let url = format!(
                "{base}/v2/aggs/ticker/{sym_enc}/range/{multiplier}/{timespan}/{from_ymd}/{to_ymd}?adjusted=true&sort=asc&limit={limit}"
            );
            let auth_hdr = format!("Bearer {api_key}");
            let body = crate::http_client::http_get_public_bytes_with_headers(
                &url,
                &[("Authorization", auth_hdr.as_str())],
                allow_loopback,
            )
            .await?;
            let val: Value = serde_json::from_slice(&body)
                .map_err(|e| anyhow::anyhow!("Invalid Polygon.io JSON: {e}"))?;
            let mut bars = Vec::new();
            if let Some(results) = val.get("results").and_then(Value::as_array) {
                for r in results {
                    let ts_ms = r.get("t").and_then(Value::as_i64).unwrap_or(0);
                    let open = r.get("o").and_then(Value::as_f64).unwrap_or(0.0);
                    let high = r.get("h").and_then(Value::as_f64).unwrap_or(open);
                    let low = r.get("l").and_then(Value::as_f64).unwrap_or(open);
                    let close = r.get("c").and_then(Value::as_f64).unwrap_or(open);
                    let volume = r.get("v").and_then(Value::as_f64).unwrap_or(0.0);
                    if ts_ms > 0 && close > 0.0 {
                        bars.push(Bar {
                            symbol: raw_sym.clone(),
                            ts_ns: ts_ms.saturating_mul(1_000_000),
                            open,
                            high,
                            low,
                            close,
                            volume: volume.max(0.0),
                        });
                    }
                }
            }
            bars.sort_by_key(|b| b.ts_ns);
            if bars.is_empty() {
                return Err(anyhow::anyhow!("Polygon.io returned no bars for {raw_sym}").into());
            }
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("polygon-{}-{}", raw_sym.to_lowercase(), req.interval));
            let ds_name_for_edgar = ds_name.clone();
            let desc = format!(
                "Polygon.io historical aggregates ({raw_sym} {})",
                req.interval
            );
            let stream_tx = st.stream_tx.clone();
            let cat_store = st.catalog.clone();
            let mut info = run_blocking(move || {
                cat_store.store_or_append_bars(
                    &ds_name,
                    &desc,
                    AssetClass::Equity,
                    resolution,
                    DataProvenance::RealHistorical,
                    bars,
                    append_to_existing,
                )
            })
            .await?;
            if req.sync_edgar_pit {
                match crate::edgar::fetch_sec_edgar_fundamentals(
                    &raw_sym,
                    quantlab_core::GicsSector::Unknown,
                    None,
                    10,
                    loopback_base.as_deref(),
                    allow_loopback,
                )
                .await
                {
                    Ok((_cik, recs)) if !recs.is_empty() => {
                        let cat_eq = st.catalog.clone();
                        let ds_eq = ds_name_for_edgar.clone();
                        info = run_blocking(move || {
                            let cur = cat_eq.get(&ds_eq)?;
                            let mut merged_f = cur.fundamentals;
                            merged_f.extend(recs);
                            cat_eq.update_equity_metadata(
                                &ds_eq,
                                merged_f,
                                cur.earnings_events,
                                cur.constituent_windows,
                            )
                        })
                        .await?;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let cat_w = st.catalog.clone();
                        let ds_w = ds_name_for_edgar.clone();
                        let warn_msg = format!("SEC EDGAR PIT sync skipped for {raw_sym}: {e}");
                        if let Ok(updated) =
                            run_blocking(move || cat_w.append_warning(&ds_w, warn_msg)).await
                        {
                            info = updated;
                        }
                    }
                }
            }
            let _ = stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        "databento" => {
            let api_key = if let Some(pid) = req
                .credential_profile
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                st.vault.load_broker_credentials(pid)?.api_key
            } else {
                std::env::var("DATABENTO_API_KEY")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Databento requires credential_profile or DATABENTO_API_KEY environment variable"
                        )
                    })?
            };
            let schema = req
                .schema
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(match req.interval.as_str() {
                    "1m" | "5m" => "ohlcv-1m",
                    "1h" | "4h" => "ohlcv-1h",
                    _ => "ohlcv-1d",
                })
                .to_ascii_lowercase();
            let base = loopback_base
                .clone()
                .unwrap_or_else(|| "https://hist.databento.com".to_string());
            let start_str = start_ns
                .map(|ns| {
                    chrono::DateTime::from_timestamp_nanos(ns)
                        .format("%Y-%m-%d")
                        .to_string()
                })
                .unwrap_or_else(|| {
                    (chrono::Utc::now() - chrono::Duration::days(30))
                        .format("%Y-%m-%d")
                        .to_string()
                });
            let end_str = end_ns
                .map(|ns| {
                    chrono::DateTime::from_timestamp_nanos(ns)
                        .format("%Y-%m-%d")
                        .to_string()
                })
                .unwrap_or_else(|| chrono::Utc::now().format("%Y-%m-%d").to_string());
            let sym_enc = percent_encode_component(&raw_sym);
            let url = format!(
                "{base}/v0/timeseries.get_range?dataset=XNAS.ITCH&symbols={sym_enc}&schema={schema}&start={start_str}&end={end_str}&encoding=json&limit={}",
                req.limit.clamp(1, 50_000)
            );
            let basic = crate::security::base64_encode(format!("{api_key}:").as_bytes());
            let auth_hdr = format!("Basic {basic}");
            let body = crate::http_client::http_get_public_bytes_with_headers(
                &url,
                &[("Authorization", auth_hdr.as_str())],
                allow_loopback,
            )
            .await?;
            let ds_name = req
                .dataset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| {
                    format!(
                        "databento-{}-{}",
                        raw_sym.to_lowercase(),
                        schema.replace('-', "_")
                    )
                });
            let desc = format!("Databento historical {schema} ({raw_sym})");
            let sym_c = raw_sym.clone();
            let cat_store = st.catalog.clone();
            let resolution = match schema.as_str() {
                "ohlcv-1m" => Resolution::Minute,
                "ohlcv-1h" => Resolution::Hour,
                _ => Resolution::Daily,
            };
            let info = run_blocking(move || match schema.as_str() {
                "mbp-10" => {
                    let obs = parse_databento_orderbooks(&sym_c, &body)?;
                    cat_store.store_orderbooks(
                        &ds_name,
                        &desc,
                        AssetClass::Equity,
                        DataProvenance::RealHistorical,
                        obs,
                        Vec::new(),
                    )
                }
                "trades" | "mbp-1" => {
                    let ticks = parse_databento_ticks(&sym_c, &body)?;
                    cat_store.store_ticks(
                        &ds_name,
                        &desc,
                        AssetClass::Equity,
                        DataProvenance::RealHistorical,
                        ticks,
                    )
                }
                _ => {
                    let bars = parse_databento_bars(&sym_c, &body)?;
                    cat_store.store_or_append_bars(
                        &ds_name,
                        &desc,
                        AssetClass::Equity,
                        resolution,
                        DataProvenance::RealHistorical,
                        bars,
                        append_to_existing,
                    )
                }
            })
            .await?;
            let _ = st.stream_tx.send(EngineStreamEvent::Completed {
                run_id: progress_run_id,
                status: BacktestStatus::Completed,
                error: None,
            });
            Ok(Json(json!(info)))
        }
        other => Err(anyhow::anyhow!("Unsupported public data provider: {other}").into()),
    }
}
