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

#[derive(Deserialize)]
pub(super) struct SyncEdgarReq {
    pub ticker: String,
    #[serde(default)]
    pub sector: Option<String>,
    #[serde(default)]
    pub user_agent: Option<String>,
    #[serde(default = "default_edgar_years")]
    pub max_years: usize,
    #[serde(default)]
    pub loopback_base_url: Option<String>,
}

fn default_edgar_years() -> usize {
    10
}

pub(super) async fn sync_dataset_edgar(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<SyncEdgarReq>,
) -> ApiResult<Value> {
    let ticker = validate_public_symbol(&req.ticker)?;
    let sector = req
        .sector
        .as_deref()
        .map(quantlab_core::GicsSector::parse)
        .unwrap_or_default();
    let max_years = req.max_years.clamp(1, 25);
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
    let (cik, records) = crate::edgar::fetch_sec_edgar_fundamentals(
        &ticker,
        sector,
        req.user_agent.as_deref(),
        max_years,
        loopback_base.as_deref(),
        allow_loopback,
    )
    .await?;
    let synced_count = records.len();
    let cat = st.catalog.clone();
    let ds_name = name.clone();
    let info = run_blocking(move || {
        let cur = cat.get(&ds_name)?;
        let mut merged_f = cur.fundamentals;
        merged_f.extend(records);
        cat.update_equity_metadata(
            &ds_name,
            merged_f,
            cur.earnings_events,
            cur.constituent_windows,
        )
    })
    .await?;
    Ok(Json(json!({
        "cik": cik,
        "ticker": ticker,
        "synced_count": synced_count,
        "dataset": info,
    })))
}

#[derive(Deserialize)]
pub(super) struct QueryDatasetReq {
    #[serde(default)]
    pub start_ts_ns: Option<i64>,
    #[serde(default)]
    pub end_ts_ns: Option<i64>,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default)]
    pub min_volume: Option<f64>,
    #[serde(default)]
    pub max_spread_bps: Option<f64>,
    #[serde(default)]
    pub offset: usize,
    #[serde(default = "default_query_limit")]
    pub limit: usize,
}

fn default_query_limit() -> usize {
    200
}

fn percentile_sorted(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len() - 1) as f64 * p.clamp(0.0, 1.0)).round() as usize;
    sorted.get(idx).copied()
}

pub(super) async fn query_dataset(
    State(st): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<QueryDatasetReq>,
) -> ApiResult<Value> {
    let limit = req.limit.clamp(1, 1_000);
    let offset = req.offset;
    let sym_filter = req
        .symbol
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase());
    let cat = st.catalog.clone();
    let payload = run_blocking(move || {
        let (info, stream) = cat.open_event_stream(&name)?;
        let mut scanned_rows = 0usize;
        let mut matched_rows = 0usize;
        let mut rows: Vec<Value> = Vec::with_capacity(limit.min(256));
        // Bound summary reservoirs so 100M+ tick datasets stay O(1) memory.
        const MAX_STATS_SAMPLE: usize = 50_000;
        let mut prices: Vec<f64> = Vec::new();
        let mut spreads: Vec<f64> = Vec::new();

        for ev_res in stream {
            let ev = ev_res?;
            scanned_rows += 1;
            let ts = ev.ts_ns();
            if let Some(s) = req.start_ts_ns {
                if ts < s {
                    continue;
                }
            }
            if let Some(e) = req.end_ts_ns {
                if ts > e {
                    continue;
                }
            }
            if let Some(ref sf) = sym_filter {
                if ev.symbol().to_ascii_uppercase() != *sf {
                    continue;
                }
            }
            let (vol_opt, spread_opt, px_opt, row_val) = match ev {
                MarketEvent::Bar(b) => (
                    Some(b.volume),
                    None,
                    Some(b.close),
                    json!({
                        "kind": "bar",
                        "symbol": b.symbol,
                        "ts_ns": b.ts_ns,
                        "open": b.open,
                        "high": b.high,
                        "low": b.low,
                        "close": b.close,
                        "volume": b.volume,
                    }),
                ),
                MarketEvent::Tick(t) => {
                    let mid = if t.bid > 0.0 && t.ask > 0.0 {
                        0.5 * (t.bid + t.ask)
                    } else {
                        t.price
                    };
                    let sp = if t.bid > 0.0 && t.ask >= t.bid && mid > 0.0 {
                        Some(((t.ask - t.bid) / mid) * 10_000.0)
                    } else {
                        None
                    };
                    (
                        Some(t.size),
                        sp,
                        Some(t.price),
                        json!({
                            "kind": "tick",
                            "symbol": t.symbol,
                            "ts_ns": t.ts_ns,
                            "price": t.price,
                            "size": t.size,
                            "bid": t.bid,
                            "ask": t.ask,
                            "bid_size": t.bid_size,
                            "ask_size": t.ask_size,
                            "spread_bps": sp,
                        }),
                    )
                }
                MarketEvent::OrderBook(ob) => {
                    let bb = ob.bids.first().map(|l| l.price).unwrap_or(0.0);
                    let ba = ob.asks.first().map(|l| l.price).unwrap_or(0.0);
                    let mid = if bb > 0.0 && ba > 0.0 {
                        0.5 * (bb + ba)
                    } else {
                        bb.max(ba)
                    };
                    let sp = if bb > 0.0 && ba >= bb && mid > 0.0 {
                        Some(((ba - bb) / mid) * 10_000.0)
                    } else {
                        None
                    };
                    let tot_vol: f64 = ob.bids.iter().chain(ob.asks.iter()).map(|l| l.size).sum();
                    (
                        Some(tot_vol),
                        sp,
                        if mid > 0.0 { Some(mid) } else { None },
                        json!({
                            "kind": "orderbook",
                            "symbol": ob.symbol,
                            "ts_ns": ob.ts_ns,
                            "best_bid": bb,
                            "best_ask": ba,
                            "spread_bps": sp,
                            "bid_levels": ob.bids.len(),
                            "ask_levels": ob.asks.len(),
                            "total_depth": tot_vol,
                        }),
                    )
                }
                MarketEvent::OptionChain(oc) => (
                    None,
                    None,
                    Some(oc.underlying_price),
                    json!({
                        "kind": "option_chain",
                        "symbol": oc.underlying,
                        "ts_ns": oc.ts_ns,
                        "underlying_price": oc.underlying_price,
                        "contract_count": oc.contracts.len(),
                    }),
                ),
                MarketEvent::TradingHalt {
                    symbol,
                    ts_ns,
                    halted,
                    reason,
                } => (
                    None,
                    None,
                    None,
                    json!({
                        "kind": "trading_halt",
                        "symbol": symbol,
                        "ts_ns": ts_ns,
                        "halted": halted,
                        "reason": reason,
                    }),
                ),
            };
            if let Some(mv) = req.min_volume {
                if vol_opt.unwrap_or(0.0) < mv {
                    continue;
                }
            }
            if let Some(ms) = req.max_spread_bps {
                if let Some(sp) = spread_opt {
                    if sp > ms {
                        continue;
                    }
                }
            }
            if prices.len() < MAX_STATS_SAMPLE {
                if let Some(px) = px_opt.filter(|v| v.is_finite()) {
                    prices.push(px);
                }
            }
            if spreads.len() < MAX_STATS_SAMPLE {
                if let Some(sp) = spread_opt.filter(|v| v.is_finite()) {
                    spreads.push(sp);
                }
            }
            if matched_rows >= offset && rows.len() < limit {
                rows.push(row_val);
            }
            matched_rows += 1;
        }

        prices.sort_by(f64::total_cmp);
        spreads.sort_by(f64::total_cmp);
        Ok(json!({
            "dataset": info.name,
            "schema_kind": info.schema_kind,
            "scanned_rows": scanned_rows,
            "matched_rows": matched_rows,
            "offset": offset,
            "limit": limit,
            "summary": {
                "min_price": prices.first().copied(),
                "max_price": prices.last().copied(),
                "p50_price": percentile_sorted(&prices, 0.50),
                "p95_price": percentile_sorted(&prices, 0.95),
                "min_spread_bps": spreads.first().copied(),
                "max_spread_bps": spreads.last().copied(),
                "p50_spread_bps": percentile_sorted(&spreads, 0.50),
                "p95_spread_bps": percentile_sorted(&spreads, 0.95),
                "stats_sampled": prices.len(),
            },
            "rows": rows,
        }))
    })
    .await?;
    Ok(Json(payload))
}

fn dbn_price_to_f64(v: &Value) -> f64 {
    if let Some(s) = v.as_str() {
        if !s.contains('.') {
            if let Ok(raw_i) = s.parse::<i128>() {
                return if raw_i.abs() >= 1_000_000 {
                    raw_i as f64 / 1e9
                } else {
                    raw_i as f64
                };
            }
        }
        return s.parse::<f64>().unwrap_or(0.0);
    }
    if let Some(i) = v.as_i64() {
        if i.unsigned_abs() >= 1_000_000 {
            return i as f64 / 1e9;
        }
        return i as f64;
    }
    v.as_f64().unwrap_or(0.0)
}

fn dbn_ts_ns(row: &Value) -> i64 {
    let raw = row
        .get("ts_event")
        .or_else(|| row.pointer("/hd/ts_event"))
        .or_else(|| row.get("ts_recv"))
        .or_else(|| row.get("ts_ns"));
    match raw {
        Some(Value::String(s)) => s
            .parse::<i64>()
            .ok()
            .or_else(|| {
                chrono::DateTime::parse_from_rfc3339(s)
                    .ok()
                    .and_then(|d| d.timestamp_nanos_opt())
            })
            .unwrap_or(0),
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0),
        _ => 0,
    }
}

fn parse_databento_json_values(bytes: &[u8]) -> anyhow::Result<Vec<Value>> {
    let text = std::str::from_utf8(bytes)
        .map_err(|e| anyhow::anyhow!("Databento payload is not valid UTF-8: {e}"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.starts_with('[') {
        let arr: Vec<Value> = serde_json::from_str(trimmed)?;
        return Ok(arr);
    }
    let mut out = Vec::new();
    for line in trimmed.lines() {
        let l = line.trim();
        if l.is_empty() {
            continue;
        }
        let v: Value = serde_json::from_str(l)
            .map_err(|e| anyhow::anyhow!("Invalid Databento JSONL row: {e}"))?;
        out.push(v);
    }
    Ok(out)
}

pub(super) fn parse_databento_bars(default_symbol: &str, bytes: &[u8]) -> anyhow::Result<Vec<Bar>> {
    let vals = parse_databento_json_values(bytes)?;
    let mut out = Vec::with_capacity(vals.len());
    for v in vals {
        let ts_ns = dbn_ts_ns(&v);
        if ts_ns <= 0 {
            continue;
        }
        let sym = v
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or(default_symbol)
            .trim()
            .to_ascii_uppercase();
        let open = v.get("open").map(dbn_price_to_f64).unwrap_or(0.0);
        let high = v.get("high").map(dbn_price_to_f64).unwrap_or(open);
        let low = v.get("low").map(dbn_price_to_f64).unwrap_or(open);
        let close = v.get("close").map(dbn_price_to_f64).unwrap_or(open);
        let volume = v
            .get("volume")
            .or_else(|| v.get("size"))
            .map(|x| {
                x.as_f64()
                    .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                    .unwrap_or(0.0)
            })
            .unwrap_or(0.0);
        if close > 0.0 {
            out.push(Bar {
                symbol: sym,
                ts_ns,
                open,
                high,
                low,
                close,
                volume: volume.max(0.0),
            });
        }
    }
    out.sort_by_key(|b| b.ts_ns);
    Ok(out)
}

pub(super) fn parse_databento_ticks(
    default_symbol: &str,
    bytes: &[u8],
) -> anyhow::Result<Vec<Tick>> {
    let vals = parse_databento_json_values(bytes)?;
    let mut out = Vec::with_capacity(vals.len());
    for v in vals {
        let ts_ns = dbn_ts_ns(&v);
        if ts_ns <= 0 {
            continue;
        }
        let sym = v
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or(default_symbol)
            .trim()
            .to_ascii_uppercase();
        let price = v.get("price").map(dbn_price_to_f64).unwrap_or(0.0);
        let size = v
            .get("size")
            .map(|x| {
                x.as_f64()
                    .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                    .unwrap_or(0.0)
            })
            .unwrap_or(0.0);
        let lvl0 = v
            .get("levels")
            .and_then(Value::as_array)
            .and_then(|a| a.first());
        let bid = lvl0
            .and_then(|l| l.get("bid_px"))
            .or_else(|| v.get("bid_px"))
            .map(dbn_price_to_f64)
            .unwrap_or(price);
        let ask = lvl0
            .and_then(|l| l.get("ask_px"))
            .or_else(|| v.get("ask_px"))
            .map(dbn_price_to_f64)
            .unwrap_or(price);
        let bid_size = lvl0
            .and_then(|l| l.get("bid_sz"))
            .or_else(|| v.get("bid_sz"))
            .and_then(|x| {
                x.as_f64()
                    .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
            })
            .unwrap_or(0.0);
        let ask_size = lvl0
            .and_then(|l| l.get("ask_sz"))
            .or_else(|| v.get("ask_sz"))
            .and_then(|x| {
                x.as_f64()
                    .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
            })
            .unwrap_or(0.0);
        let resolved_px = if price > 0.0 {
            price
        } else if bid > 0.0 && ask > 0.0 {
            0.5 * (bid + ask)
        } else {
            0.0
        };
        if resolved_px > 0.0 {
            out.push(Tick {
                symbol: sym,
                ts_ns,
                price: resolved_px,
                size: size.max(0.0),
                bid,
                ask,
                bid_size: bid_size.max(0.0),
                ask_size: ask_size.max(0.0),
            });
        }
    }
    out.sort_by_key(|t| t.ts_ns);
    Ok(out)
}

pub(super) fn parse_databento_orderbooks(
    default_symbol: &str,
    bytes: &[u8],
) -> anyhow::Result<Vec<quantlab_core::OrderBookSnapshot>> {
    let vals = parse_databento_json_values(bytes)?;
    let mut out = Vec::with_capacity(vals.len());
    for v in vals {
        let ts_ns = dbn_ts_ns(&v);
        if ts_ns <= 0 {
            continue;
        }
        let sym = v
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or(default_symbol)
            .trim()
            .to_ascii_uppercase();
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        if let Some(levels) = v.get("levels").and_then(Value::as_array) {
            for lvl in levels {
                let bp = lvl.get("bid_px").map(dbn_price_to_f64).unwrap_or(0.0);
                let bs = lvl
                    .get("bid_sz")
                    .and_then(|x| {
                        x.as_f64()
                            .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                    })
                    .unwrap_or(0.0);
                let ap = lvl.get("ask_px").map(dbn_price_to_f64).unwrap_or(0.0);
                let asz = lvl
                    .get("ask_sz")
                    .and_then(|x| {
                        x.as_f64()
                            .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                    })
                    .unwrap_or(0.0);
                if bp > 0.0 && bs > 0.0 {
                    bids.push(quantlab_core::OrderBookLevel {
                        price: bp,
                        size: bs,
                    });
                }
                if ap > 0.0 && asz > 0.0 {
                    asks.push(quantlab_core::OrderBookLevel {
                        price: ap,
                        size: asz,
                    });
                }
            }
        }
        if !bids.is_empty() || !asks.is_empty() {
            out.push(quantlab_core::OrderBookSnapshot {
                symbol: sym,
                ts_ns,
                bids,
                asks,
            });
        }
    }
    out.sort_by_key(|ob| ob.ts_ns);
    Ok(out)
}

#[derive(Deserialize)]
pub(super) struct ImportDatabentoLocalReq {
    pub name: String,
    pub symbol: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub asset_class: AssetClass,
    #[serde(default = "default_dbn_schema")]
    pub schema_kind: String, // "bars" | "ticks" | "orderbook_l2"
    #[serde(default)]
    pub resolution: Option<Resolution>,
    /// Inline Databento JSONL or JSON array content.
    pub content: String,
}

fn default_dbn_schema() -> String {
    "bars".to_string()
}

pub(super) async fn import_databento_local(
    State(st): State<Arc<AppState>>,
    Json(req): Json<ImportDatabentoLocalReq>,
) -> ApiResult<Value> {
    let symbol = validate_public_symbol(&req.symbol)?;
    let desc = if req.description.trim().is_empty() {
        format!("Databento imported {} ({symbol})", req.schema_kind)
    } else {
        req.description.clone()
    };
    let cat = st.catalog.clone();
    let info = run_blocking(
        move || match req.schema_kind.to_ascii_lowercase().as_str() {
            "orderbook_l2" | "mbp-10" | "mbp10" => {
                let obs = parse_databento_orderbooks(&symbol, req.content.as_bytes())?;
                cat.store_orderbooks(
                    &req.name,
                    &desc,
                    req.asset_class,
                    DataProvenance::RealHistorical,
                    obs,
                    Vec::new(),
                )
            }
            "ticks" | "trades" | "mbp-1" | "mbp1" => {
                let ticks = parse_databento_ticks(&symbol, req.content.as_bytes())?;
                cat.store_ticks(
                    &req.name,
                    &desc,
                    req.asset_class,
                    DataProvenance::RealHistorical,
                    ticks,
                )
            }
            _ => {
                let bars = parse_databento_bars(&symbol, req.content.as_bytes())?;
                let res = req.resolution.unwrap_or(Resolution::Minute);
                cat.store_bars(
                    &req.name,
                    &desc,
                    req.asset_class,
                    res,
                    DataProvenance::RealHistorical,
                    bars,
                )
            }
        },
    )
    .await?;
    Ok(Json(json!({ "dataset": info })))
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
