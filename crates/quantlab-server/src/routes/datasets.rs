use super::*;

pub(super) async fn list_datasets(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let list = run_blocking(move || st.catalog.list()).await?;
    Ok(Json(json!(list)))
}

pub(super) async fn get_dataset_summary(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Value> {
    let summary = run_blocking(move || st.catalog.summary(&name, 300)).await?;
    Ok(Json(json!(summary)))
}

pub(super) async fn delete_dataset(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Value> {
    let name_del = name.clone();
    run_blocking(move || st.catalog.delete(&name_del)).await?;
    Ok(Json(json!({ "deleted": name })))
}

pub(super) async fn export_dataset_csv(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Result<impl IntoResponse, ApiError> {
    let safe_name = sanitize_dataset_filename(&name);
    let csv = run_blocking(move || st.catalog.export_csv(&name)).await?;
    let disposition = format!("attachment; filename=\"{safe_name}.csv\"");
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8".to_string()),
            (header::CONTENT_DISPOSITION, disposition),
        ],
        csv,
    ))
}

pub(super) async fn export_dataset_jsonl(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Result<impl IntoResponse, ApiError> {
    let safe_name = sanitize_dataset_filename(&name);
    let jsonl = run_blocking(move || st.catalog.export_jsonl(&name)).await?;
    let disposition = format!("attachment; filename=\"{safe_name}.jsonl\"");
    Ok((
        [
            (
                header::CONTENT_TYPE,
                "application/x-ndjson; charset=utf-8".to_string(),
            ),
            (header::CONTENT_DISPOSITION, disposition),
        ],
        jsonl,
    ))
}

#[derive(Deserialize)]
pub(super) struct PutDatasetMetadataReq {
    #[serde(default)]
    pub symbol_properties: BTreeMap<String, SymbolProperties>,
    #[serde(default)]
    pub corporate_actions: Vec<CorporateAction>,
}

pub(super) async fn put_dataset_metadata(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<PutDatasetMetadataReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog
            .update_contract_metadata(&name, req.symbol_properties, req.corporate_actions)
    })
    .await?;
    Ok(Json(json!(info)))
}

#[derive(Deserialize)]
pub(super) struct PostDatasetFundamentalsReq {
    #[serde(default)]
    pub fundamentals: Vec<quantlab_core::EquityFundamentalRecord>,
    #[serde(default)]
    pub earnings_events: Vec<quantlab_core::EarningsEvent>,
    #[serde(default)]
    pub constituent_windows: BTreeMap<String, quantlab_core::ConstituentWindow>,
}

pub(super) async fn get_dataset_fundamentals(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> ApiResult<Value> {
    let info = run_blocking(move || st.catalog.get(&name)).await?;
    Ok(Json(json!({
        "dataset": info.name,
        "fundamentals": info.fundamentals,
        "earnings_events": info.earnings_events,
        "constituent_windows": info.constituent_windows,
    })))
}

pub(super) async fn post_dataset_fundamentals(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<PostDatasetFundamentalsReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog.update_equity_metadata(
            &name,
            req.fundamentals,
            req.earnings_events,
            req.constituent_windows,
        )
    })
    .await?;
    Ok(Json(json!(info)))
}

// --- Background Live Market Data Recorder (`LiveRecorded` L1 / L2 Snappy Parquet) ---

pub(super) async fn list_recorders(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.recorder.list()))
}

pub(super) async fn get_recorder(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.recorder.get(&id)?)))
}

pub(super) async fn start_recorder(
    State(st): State<Arc<AppState>>,
    Json(req): Json<RecorderStartRequest>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let default_ibkr = tokio::task::spawn_blocking(move || db.get_default_ibkr())
        .await
        .unwrap_or_default();
    let snap = st
        .recorder
        .start(req, st.catalog.clone(), default_ibkr)
        .await?;
    Ok(Json(json!(snap)))
}

pub(super) async fn stop_recorder(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.recorder.stop(&id).await?;
    Ok(Json(json!(snap)))
}

pub(super) async fn delete_recorder(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.recorder.delete_stopped(&id)?;
    Ok(Json(json!({ "deleted": id })))
}

#[derive(Deserialize)]
pub(super) struct ResampleDatasetReq {
    pub period_secs: i64,
    #[serde(default)]
    pub new_name: Option<String>,
}

pub(super) async fn resample_dataset(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<ResampleDatasetReq>,
) -> ApiResult<Value> {
    let secs = req.period_secs;
    if secs < 1 {
        return Err(anyhow::anyhow!("Resample period_secs must be >= 1").into());
    }
    let new_info = run_blocking(move || {
        let (src_info, events) = st.catalog.load_events(&name)?;
        if events.is_empty() {
            anyhow::bail!("Source dataset is empty; cannot resample");
        }

        let mut consolidators: std::collections::BTreeMap<String, BarConsolidator> =
            std::collections::BTreeMap::new();
        let mut out_bars: Vec<Bar> = Vec::new();

        for ev in &events {
            match ev {
                MarketEvent::Bar(b) => {
                    let sym = b.symbol.to_uppercase();
                    let c = consolidators
                        .entry(sym.clone())
                        .or_insert_with(|| BarConsolidator::new(&sym, secs));
                    if let Some(done) = c.update_bar(b) {
                        out_bars.push(done);
                    }
                }
                MarketEvent::Tick(t) => {
                    let sym = t.symbol.to_uppercase();
                    let c = consolidators
                        .entry(sym.clone())
                        .or_insert_with(|| BarConsolidator::new(&sym, secs));
                    if let Some(done) = c.update_tick(t) {
                        out_bars.push(done);
                    }
                }
                MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => continue,
                MarketEvent::OrderBook(ob) => {
                    if let (Some(b0), Some(a0)) = (ob.bids.first(), ob.asks.first()) {
                        let mid = (b0.price + a0.price) * 0.5;
                        if mid > 0.0 {
                            let sym = ob.symbol.to_uppercase();
                            let synth_tick = Tick {
                                symbol: sym.clone(),
                                ts_ns: ob.ts_ns,
                                price: mid,
                                size: 0.0,
                                bid: b0.price,
                                ask: a0.price,
                                bid_size: b0.size,
                                ask_size: a0.size,
                            };
                            let c = consolidators
                                .entry(sym.clone())
                                .or_insert_with(|| BarConsolidator::new(&sym, secs));
                            if let Some(done) = c.update_tick(&synth_tick) {
                                out_bars.push(done);
                            }
                        }
                    }
                }
            }
        }
        for (_, mut c) in consolidators {
            if let Some(tail) = c.flush() {
                out_bars.push(tail);
            }
        }
        if out_bars.is_empty() {
            anyhow::bail!("No valid OHLCV bars produced after resampling");
        }

        let (resolution, label) = match secs {
            s if s >= 86_400 => (Resolution::Daily, format!("{}d", s / 86_400)),
            s if s >= 3_600 => (Resolution::Hour, format!("{}h", s / 3_600)),
            s if s >= 60 => (Resolution::Minute, format!("{}m", s / 60)),
            s => (Resolution::Second, format!("{s}s")),
        };
        let target_name = req
            .new_name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("{}-{label}", src_info.name));
        let desc = format!(
            "Resampled from {} into {label} OHLCV bars ({} symbols)",
            src_info.name,
            src_info.symbols.len()
        );

        let mut info = st.catalog.store_bars(
            &target_name,
            &desc,
            src_info.asset_class,
            resolution,
            src_info.provenance,
            out_bars,
        )?;
        if !src_info.symbol_properties.is_empty() || !src_info.corporate_actions.is_empty() {
            info = st.catalog.update_contract_metadata(
                &info.name,
                src_info.symbol_properties,
                src_info.corporate_actions,
            )?;
        }
        Ok(info)
    })
    .await?;
    Ok(Json(json!(new_info)))
}

pub(super) fn default_true_flag() -> bool {
    true
}
pub(super) fn default_interval() -> String {
    "1h".into()
}
pub(super) fn default_limit() -> usize {
    1000
}

pub(super) fn validate_loopback_http_override(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        anyhow::bail!("loopback_base_url must not contain whitespace or control characters");
    }
    let uri: axum::http::Uri = trimmed
        .parse()
        .map_err(|_| anyhow::anyhow!("Invalid URI syntax in loopback_base_url"))?;
    if uri.scheme_str() != Some("http") {
        anyhow::bail!("loopback_base_url must use http:// scheme");
    }
    let authority = uri
        .authority()
        .ok_or_else(|| anyhow::anyhow!("loopback_base_url must include explicit host and port"))?;
    if authority.as_str().contains('@') {
        anyhow::bail!("loopback_base_url must not contain userinfo credentials");
    }
    let host = uri.host().unwrap_or("");
    if !matches!(host, "127.0.0.1" | "localhost") {
        anyhow::bail!("loopback_base_url host must strictly be 127.0.0.1 or localhost");
    }
    let port = uri
        .port_u16()
        .ok_or_else(|| anyhow::anyhow!("loopback_base_url must include an explicit port"))?;
    if port == 0 {
        anyhow::bail!("Invalid port 0 in loopback_base_url");
    }
    if authority.as_str() != format!("{host}:{port}") {
        anyhow::bail!("loopback_base_url authority must strictly match http://{host}:{port}");
    }
    if !uri.path().is_empty() && uri.path() != "/" || uri.query().is_some() {
        anyhow::bail!("loopback_base_url must not include a path or query string");
    }
    Ok(format!("http://{host}:{port}"))
}

pub(super) fn parse_backfill_bound_ns(raw: &str, inclusive_day_end: bool) -> anyhow::Result<i64> {
    let trimmed = raw.trim();
    let ts_ns = parse_timestamp_ns(trimmed)
        .ok_or_else(|| anyhow::anyhow!("Invalid timestamp or date '{trimmed}'"))?;
    // When an operator enters a calendar date `YYYY-MM-DD` as `end_ts`, include the full UTC day
    if inclusive_day_end && trimmed.len() == 10 && trimmed.chars().nth(4) == Some('-') {
        Ok(ts_ns.saturating_add(86_399_999_999_999))
    } else {
        Ok(ts_ns)
    }
}

pub(super) fn parse_optional_bounds_ns(
    start_ts: Option<&str>,
    end_ts: Option<&str>,
) -> anyhow::Result<(Option<i64>, Option<i64>)> {
    let s = match start_ts.map(str::trim).filter(|v| !v.is_empty()) {
        Some(raw) => Some(parse_backfill_bound_ns(raw, false)?),
        None => None,
    };
    let e = match end_ts.map(str::trim).filter(|v| !v.is_empty()) {
        Some(raw) => Some(parse_backfill_bound_ns(raw, true)?),
        None => None,
    };
    if let (Some(sv), Some(ev)) = (s, e) {
        if sv > ev {
            anyhow::bail!("Backfill start_ts cannot be after end_ts");
        }
    }
    Ok((s, e))
}

pub(super) fn parse_binance_kline_rows(sym: &str, body: &[u8]) -> anyhow::Result<Vec<Bar>> {
    let val: Value = serde_json::from_slice(body).map_err(|_| {
        let preview: String = String::from_utf8_lossy(body).chars().take(160).collect();
        anyhow::anyhow!("Non-JSON response from Binance Vision: {preview}")
    })?;
    if let Some(err_msg) = val.get("msg").and_then(|m| m.as_str()) {
        anyhow::bail!("Binance Vision error ({sym}): {err_msg}");
    }
    let rows = val
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Unexpected Binance Vision klines payload"))?;
    let mut bars = Vec::with_capacity(rows.len());
    let parse_v = |v: &Value| {
        v.as_str()
            .and_then(|s| s.parse::<f64>().ok())
            .or_else(|| v.as_f64())
            .unwrap_or(0.0)
    };
    for row in rows {
        let Some(arr) = row.as_array() else { continue };
        if arr.len() < 6 {
            continue;
        }
        let ts_ms = arr[0].as_i64().unwrap_or(0);
        bars.push(Bar {
            symbol: sym.to_string(),
            ts_ns: ts_ms * 1_000_000,
            open: parse_v(&arr[1]),
            high: parse_v(&arr[2]),
            low: parse_v(&arr[3]),
            close: parse_v(&arr[4]),
            volume: parse_v(&arr[5]),
        });
    }
    Ok(bars)
}

pub(super) fn parse_yahoo_chart_bars(yh_sym: &str, body: &[u8]) -> anyhow::Result<Vec<Bar>> {
    let val: Value = serde_json::from_slice(body).map_err(|_| {
        let preview: String = String::from_utf8_lossy(body).chars().take(160).collect();
        anyhow::anyhow!("Non-JSON response from Yahoo Finance: {preview}")
    })?;
    if let Some(desc) = val
        .pointer("/chart/error/description")
        .and_then(|d| d.as_str())
    {
        anyhow::bail!("Yahoo Finance error ({yh_sym}): {desc}");
    }
    let res0 = val
        .pointer("/chart/result/0")
        .ok_or_else(|| anyhow::anyhow!("No chart data found for symbol {yh_sym}"))?;
    let Some(timestamps) = res0.get("timestamp").and_then(|t| t.as_array()) else {
        return Ok(Vec::new());
    };
    let quote0 = res0
        .pointer("/indicators/quote/0")
        .ok_or_else(|| anyhow::anyhow!("Missing OHLCV quote payload for {yh_sym}"))?;
    let opens = quote0.get("open").and_then(|v| v.as_array());
    let highs = quote0.get("high").and_then(|v| v.as_array());
    let lows = quote0.get("low").and_then(|v| v.as_array());
    let closes = quote0.get("close").and_then(|v| v.as_array());
    let volumes = quote0.get("volume").and_then(|v| v.as_array());

    let mut bars = Vec::with_capacity(timestamps.len());
    for (i, ts_v) in timestamps.iter().enumerate() {
        let Some(ts_sec) = ts_v.as_i64() else {
            continue;
        };
        let o = opens.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
        let h = highs.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
        let l = lows.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
        let c = closes.and_then(|a| a.get(i)).and_then(|v| v.as_f64());
        let vol = volumes
            .and_then(|a| a.get(i))
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        if let (Some(open), Some(high), Some(low), Some(close)) = (o, h, l, c) {
            if close > 0.0 {
                bars.push(Bar {
                    symbol: yh_sym.to_string(),
                    ts_ns: ts_sec * 1_000_000_000,
                    open,
                    high,
                    low,
                    close,
                    volume: vol,
                });
            }
        }
    }
    Ok(bars)
}

pub(super) async fn resolve_incremental_resume_start(
    catalog: Arc<DataCatalog>,
    ds_name: &str,
    append_to_existing: bool,
    explicit_start: Option<i64>,
) -> Option<i64> {
    if explicit_start.is_some() || !append_to_existing {
        return explicit_start;
    }
    let name_lookup = ds_name.to_string();
    tokio::task::spawn_blocking(move || {
        catalog
            .get(&name_lookup)
            .ok()
            .and_then(|d| d.end_ts_ns)
            .filter(|ts| *ts > 0)
    })
    .await
    .ok()
    .flatten()
}

#[derive(Deserialize)]
pub(super) struct FetchIbkrDatasetReq {
    pub symbol: String,
    #[serde(default = "default_ibkr_duration")]
    pub duration_str: String,
    #[serde(default = "default_ibkr_bar_size")]
    pub bar_size: String,
    #[serde(default = "default_ibkr_what")]
    pub what_to_show: String,
    #[serde(default)]
    pub use_rth: bool,
    #[serde(default)]
    pub dataset_name: Option<String>,
    #[serde(default)]
    pub ibkr: Option<IbkrConfig>,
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
    #[serde(default)]
    pub fetch_option_chain: bool,
    #[serde(default)]
    pub underlying_con_id: Option<i32>,
    #[serde(default)]
    pub max_expiries: Option<usize>,
    #[serde(default)]
    pub max_strikes: Option<usize>,
    #[serde(default)]
    pub spot_hint: Option<f64>,
}

pub(super) fn default_ibkr_duration() -> String {
    "5 D".into()
}
pub(super) fn default_ibkr_bar_size() -> String {
    "1 hour".into()
}
pub(super) fn default_ibkr_what() -> String {
    "TRADES".into()
}

pub(super) async fn fetch_ibkr_dataset(
    State(st): State<Arc<AppState>>,
    Json(req): Json<FetchIbkrDatasetReq>,
) -> ApiResult<Value> {
    let raw_sym = req.symbol.trim().to_uppercase();
    if raw_sym.is_empty() {
        return Err(anyhow::anyhow!("Symbol cannot be empty").into());
    }
    let (mut start_ns, end_ns) =
        parse_optional_bounds_ns(req.start_ts.as_deref(), req.end_ts.as_deref())?;
    let cfg = match req.ibkr {
        Some(c) => c,
        None => {
            let db = st.db.clone();
            tokio::task::spawn_blocking(move || db.get_default_ibkr())
                .await
                .unwrap_or_default()
        }
    };
    if req.fetch_option_chain {
        let snapshot = quantlab_engine::fetch_ibkr_option_chain(
            &cfg,
            &raw_sym,
            req.underlying_con_id.unwrap_or(0),
            req.max_expiries.unwrap_or(2),
            req.max_strikes.unwrap_or(8),
            req.spot_hint.unwrap_or(0.0),
        )
        .await?;
        let ds_name = req
            .dataset_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("ibkr-{}-options", raw_sym.to_lowercase()));
        let desc = format!(
            "IBKR TWS OCC option chain snapshot for {raw_sym} ({} contracts)",
            snapshot.contracts.len()
        );
        let cat = st.catalog.clone();
        let info = tokio::task::spawn_blocking(move || {
            cat.save_option_chains_dataset(
                &ds_name,
                &desc,
                quantlab_core::DataProvenance::RealHistorical,
                vec![snapshot],
            )
        })
        .await
        .map_err(|e| anyhow::anyhow!("IBKR option chain save failed: {e}"))??;
        return Ok(Json(serde_json::json!({ "dataset": info })));
    }
    let bar_lower = req.bar_size.to_ascii_lowercase();
    let tag_bar = bar_lower.replace(' ', "");
    let ds_name = req
        .dataset_name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            format!(
                "ibkr-{}-{tag_bar}",
                raw_sym.to_lowercase().replace(['/', '_'], "-")
            )
        });
    let append_to_existing = req.append_to_existing;
    start_ns = resolve_incremental_resume_start(
        st.catalog.clone(),
        &ds_name,
        append_to_existing,
        start_ns,
    )
    .await;

    let hist_req = IbkrHistoricalRequest {
        symbol: raw_sym.clone(),
        duration_str: req.duration_str.clone(),
        bar_size: req.bar_size.clone(),
        what_to_show: req.what_to_show.clone(),
        use_rth: req.use_rth,
    };
    let progress_run_id = req
        .run_id
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("ibkr-backfill-{}", uuid::Uuid::new_v4()));
    let tx_progress = st.stream_tx.clone();
    let rid_progress = progress_run_id.clone();

    let bars = fetch_ibkr_historical_bars_paginated(
        &cfg,
        &hist_req,
        start_ns,
        end_ns,
        req.max_pages.unwrap_or(24),
        req.pacing_ms.unwrap_or(250),
        move |page, max_p, total_bars| {
            let pct = ((page as f64 / max_p.max(1) as f64) * 100.0).clamp(1.0, 99.0);
            let _ = tx_progress.send(EngineStreamEvent::Progress {
                run_id: rid_progress.clone(),
                processed: total_bars,
                total: total_bars.max(1),
                pct,
                p99_us: 0.0,
                equity: page as f64,
            });
        },
    )
    .await?;

    let resolution =
        if bar_lower.contains("day") || bar_lower.contains("week") || bar_lower.contains("month") {
            Resolution::Daily
        } else if bar_lower.contains("hour") {
            Resolution::Hour
        } else if bar_lower.contains("sec") {
            Resolution::Second
        } else {
            Resolution::Minute
        };
    let asset_class = match cfg.sec_type.trim().to_uppercase().as_str() {
        "CASH" => AssetClass::Forex,
        "FUT" => AssetClass::Futures,
        "CRYPTO" => AssetClass::Crypto,
        _ => AssetClass::Equity,
    };
    let desc = format!(
        "IBKR TWS/Gateway historical OHLCV bars ({} {}, duration={}, what={})",
        raw_sym, req.bar_size, req.duration_str, req.what_to_show
    );

    let stream_tx = st.stream_tx.clone();
    let info = run_blocking(move || {
        st.catalog.store_or_append_bars(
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
    let _ = stream_tx.send(EngineStreamEvent::Completed {
        run_id: progress_run_id,
        status: BacktestStatus::Completed,
        error: None,
    });
    Ok(Json(json!(info)))
}

pub(super) async fn upload_dataset(
    State(st): State<Arc<AppState>>,
    mut multipart: Multipart,
) -> ApiResult<Value> {
    let mut name = String::new();
    let mut description = String::new();
    let mut default_symbol = "CUSTOM".to_string();
    let mut asset_class = AssetClass::Equity;
    let mut resolution = Resolution::Minute;
    let mut provenance = DataProvenance::RealHistorical;
    let mut is_tick = false;
    let mut explicit_schema: Option<DatasetSchemaKind> = None;
    let mut filename = "upload.csv".to_string();
    let max_bytes = max_upload_bytes();
    let tmp_guard = TempFileGuard::new(
        st.catalog
            .root_dir()
            .join(format!("upload_{}.tmp", uuid::Uuid::new_v4())),
    );
    let mut written_bytes: usize = 0;

    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| anyhow::anyhow!("multipart error: {e}"))?
    {
        let field_name = field.name().unwrap_or_default().to_string();
        match field_name.as_str() {
            "name" => name = field.text().await.unwrap_or_default(),
            "description" => description = field.text().await.unwrap_or_default(),
            "symbol" => default_symbol = field.text().await.unwrap_or_else(|_| "CUSTOM".into()),
            "asset_class" => {
                let s = field.text().await.unwrap_or_default();
                asset_class =
                    serde_json::from_str(&format!("\"{s}\"")).unwrap_or(AssetClass::Equity);
            }
            "resolution" => {
                let s = field.text().await.unwrap_or_default();
                resolution =
                    serde_json::from_str(&format!("\"{s}\"")).unwrap_or(Resolution::Minute);
            }
            "provenance" => {
                let s = field.text().await.unwrap_or_default();
                provenance = serde_json::from_str(&format!("\"{s}\""))
                    .unwrap_or(DataProvenance::RealHistorical);
            }
            "is_tick" => {
                let s = field.text().await.unwrap_or_default();
                is_tick = s == "true" || s == "1";
            }
            "schema_kind" => {
                let s = field.text().await.unwrap_or_default();
                if let Ok(parsed) = serde_json::from_str::<DatasetSchemaKind>(&format!("\"{s}\"")) {
                    explicit_schema = Some(parsed);
                }
            }
            "file" => {
                if let Some(fname) = field.file_name() {
                    filename = fname.to_string();
                }
                let mut out_file = tokio::fs::File::create(tmp_guard.path())
                    .await
                    .map_err(|e| anyhow::anyhow!("create upload staging file: {e}"))?;
                written_bytes = 0;
                while let Some(chunk) = field
                    .chunk()
                    .await
                    .map_err(|e| anyhow::anyhow!("read upload chunk: {e}"))?
                {
                    written_bytes = written_bytes.saturating_add(chunk.len());
                    if written_bytes > max_bytes {
                        return Err(anyhow::anyhow!(
                            "Uploaded file exceeds maximum allowed size ({} MiB)",
                            max_bytes / (1024 * 1024)
                        )
                        .into());
                    }
                    out_file
                        .write_all(&chunk)
                        .await
                        .map_err(|e| anyhow::anyhow!("write upload chunk: {e}"))?;
                }
                out_file
                    .flush()
                    .await
                    .map_err(|e| anyhow::anyhow!("flush upload staging file: {e}"))?;
                drop(out_file);
            }
            _ => {}
        }
    }

    if written_bytes == 0 {
        return Err(anyhow::anyhow!("Uploaded file is empty").into());
    }
    if name.trim().is_empty() {
        name = filename
            .trim_end_matches(".csv")
            .trim_end_matches(".parquet")
            .trim_end_matches(".pq")
            .trim_end_matches(".jsonl")
            .trim_end_matches(".ndjson")
            .to_string();
    }
    let resolved_schema = explicit_schema.or({
        if is_tick {
            Some(DatasetSchemaKind::Ticks)
        } else {
            None
        }
    });

    let (info, report) = run_blocking(move || {
        let res = st.catalog.import_file_with_schema(
            &name,
            &description,
            &filename,
            &default_symbol,
            asset_class,
            resolution,
            provenance,
            resolved_schema,
            tmp_guard.path(),
        );
        drop(tmp_guard);
        res
    })
    .await?;
    Ok(Json(json!({ "dataset": info, "validation": report })))
}

#[derive(Deserialize)]
pub(super) struct SynthBarsReq {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    asset_class: AssetClass,
    spec: SyntheticBarSpec,
}

pub(super) async fn generate_synth_bars(
    State(st): State<Arc<AppState>>,
    Json(req): Json<SynthBarsReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog
            .create_synthetic_bars(&req.name, &req.description, req.asset_class, req.spec)
    })
    .await?;
    Ok(Json(json!(info)))
}

#[derive(Deserialize)]
pub(super) struct SynthTicksReq {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    asset_class: AssetClass,
    spec: SyntheticTickSpec,
}

pub(super) async fn generate_synth_ticks(
    State(st): State<Arc<AppState>>,
    Json(req): Json<SynthTicksReq>,
) -> ApiResult<Value> {
    let info = run_blocking(move || {
        st.catalog
            .create_synthetic_ticks(&req.name, &req.description, req.asset_class, req.spec)
    })
    .await?;
    Ok(Json(json!(info)))
}

#[derive(Deserialize)]
pub(super) struct SynthOptionsReq {
    name: String,
    spec: quantlab_data::SyntheticOptionChainSpec,
}

pub(super) async fn generate_synth_options(
    State(st): State<Arc<AppState>>,
    Json(req): Json<SynthOptionsReq>,
) -> ApiResult<Value> {
    let cat = st.catalog.clone();
    let info =
        run_blocking(move || cat.generate_synthetic_options_dataset(&req.name, &req.spec)).await?;
    Ok(Json(json!(info)))
}

pub(super) async fn stitch_continuous_futures(
    State(st): State<Arc<AppState>>,
    Json(req): Json<quantlab_data::ContinuousFuturesRequest>,
) -> ApiResult<Value> {
    let cat = st.catalog.clone();
    let (info, rolls) =
        run_blocking(move || quantlab_data::build_continuous_futures_dataset(&cat, &req)).await?;
    Ok(Json(json!({
        "dataset": info,
        "rolls": rolls,
    })))
}

#[derive(Deserialize)]
pub(super) struct OptionChainQuery {
    #[serde(default = "default_last_snap")]
    snapshot: i64,
}

pub(super) fn default_last_snap() -> i64 {
    -1
}

pub(super) async fn get_dataset_option_chain(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Query(q): Query<OptionChainQuery>,
) -> ApiResult<Value> {
    let cat = st.catalog.clone();
    let payload = run_blocking(move || {
        let info = cat.get(&name)?;
        if info.schema_kind != quantlab_core::DatasetSchemaKind::OptionChain {
            anyhow::bail!("Dataset '{}' is not an option_chain dataset", info.name);
        }
        let chains =
            quantlab_data::io::read_option_chains_parquet(std::path::Path::new(&info.file_path))?;
        if chains.is_empty() {
            anyhow::bail!("Option chain dataset '{}' is empty", info.name);
        }
        let count = chains.len();
        let idx = if q.snapshot < 0 {
            count - 1
        } else {
            (q.snapshot as usize).min(count - 1)
        };
        let enriched = quantlab_core::enrich_option_chain(&chains[idx]);
        let mut by_exp: std::collections::BTreeMap<u32, (f64, Vec<(f64, f64)>)> =
            std::collections::BTreeMap::new();
        for c in &enriched.contracts {
            let t = ((c.expiry_ts_ns - enriched.ts_ns) as f64 / (365.0 * 86_400_000_000_000.0))
                .max(1.0 / 365.0);
            let entry = by_exp.entry(c.expiry_ymd).or_insert((t, Vec::new()));
            entry.1.push((c.strike, c.mark_iv));
        }
        let mut svi_smiles = Vec::new();
        for (exp_ymd, (t_years, mut pts)) in by_exp {
            pts.sort_by(|a, b| a.0.total_cmp(&b.0));
            pts.dedup_by(|a, b| (a.0 - b.0).abs() < 1e-6);
            let fwd = enriched.underlying_price
                * ((enriched.risk_free_rate - enriched.dividend_yield) * t_years).exp();
            if let Some(svi) = quantlab_core::fit_svi_smile(&pts, fwd, t_years) {
                svi_smiles.push(json!({
                    "expiry_ymd": exp_ymd,
                    "t_years": t_years,
                    "a": svi.a,
                    "b": svi.b,
                    "rho": svi.rho,
                    "m": svi.m,
                    "sigma": svi.sigma,
                }));
            }
        }
        Ok(json!({
            "underlying": enriched.underlying,
            "ts_ns": enriched.ts_ns,
            "underlying_price": enriched.underlying_price,
            "risk_free_rate": enriched.risk_free_rate,
            "dividend_yield": enriched.dividend_yield,
            "snapshot_count": count,
            "contracts": enriched.contracts,
            "svi_smiles": svi_smiles,
        }))
    })
    .await?;
    Ok(Json(payload))
}

// --- Backtests, Monte Carlo & HTML Report ---
