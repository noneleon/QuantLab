use super::*;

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
    pub historical_bars: Vec<(i64, f64)>,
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
    let cat_bars = st.catalog.clone();
    let ds_for_bars = name.clone();
    let tk_for_bars = ticker.clone();
    let extra_bars = req.historical_bars;
    let hist_bars = run_blocking(move || {
        let mut pairs = cat_bars
            .load_bars(&ds_for_bars, None)
            .map(|bars| crate::edgar::extract_bar_close_series(&bars, &tk_for_bars))
            .unwrap_or_default();
        if !extra_bars.is_empty() {
            pairs.extend(extra_bars);
            pairs.sort_by_key(|&(ts, _)| ts);
        }
        Ok(pairs)
    })
    .await?;

    let (cik, records) = crate::edgar::fetch_sec_edgar_fundamentals(
        &ticker,
        sector,
        req.user_agent.as_deref(),
        max_years,
        &hist_bars,
        loopback_base.as_deref(),
        allow_loopback,
    )
    .await?;
    let synced_count = records.len();
    let cat = st.catalog.clone();
    let ds_name = name.clone();
    let info = run_blocking(move || {
        let cur = cat.get(&ds_name)?;
        let merged_f = crate::edgar::merge_pit_fundamentals(cur.fundamentals, records);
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
    let start_ts_ns = req.start_ts_ns;
    let end_ts_ns = req.end_ts_ns;
    let payload = run_blocking(move || {
        let (info, stream, prune_stats) =
            cat.open_event_stream_with_range(&name, start_ts_ns, end_ts_ns)?;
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
            if let Some(s) = start_ts_ns {
                if ts < s {
                    continue;
                }
            }
            if let Some(e) = end_ts_ns {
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
            "partitioned": prune_stats.is_partitioned,
            "partitions_total": prune_stats.partitions_total,
            "partitions_scanned": prune_stats.partitions_scanned,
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_option_chain_public_dataset(
    st: &Arc<AppState>,
    prov: &str,
    raw_sym: &str,
    req: &FetchPublicDatasetReq,
    loopback_base: Option<&str>,
    append_to_existing: bool,
) -> ApiResult<Value> {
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
    let snapshot =
        crate::http_client::fetch_option_chain_snapshot(prov, raw_sym, creds_ref, loopback_base)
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_polygon_public_dataset(
    st: &Arc<AppState>,
    raw_sym: &str,
    req: &FetchPublicDatasetReq,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    loopback_base: Option<String>,
    allow_loopback: bool,
    append_to_existing: bool,
    progress_run_id: String,
) -> ApiResult<Value> {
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
        .map(|ns| {
            chrono::DateTime::from_timestamp_nanos(ns)
                .format("%Y-%m-%d")
                .to_string()
        })
        .unwrap_or_else(|| {
            (chrono::Utc::now() - chrono::Duration::days(365))
                .format("%Y-%m-%d")
                .to_string()
        });
    let to_ymd = end_ns
        .map(|ns| {
            chrono::DateTime::from_timestamp_nanos(ns)
                .format("%Y-%m-%d")
                .to_string()
        })
        .unwrap_or_else(|| chrono::Utc::now().format("%Y-%m-%d").to_string());
    let base = loopback_base
        .clone()
        .unwrap_or_else(|| "https://api.polygon.io".to_string());
    let sym_enc = percent_encode_component(raw_sym);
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
                    symbol: raw_sym.to_string(),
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
        let cat_b = st.catalog.clone();
        let ds_b = ds_name_for_edgar.clone();
        let sym_b = raw_sym.to_string();
        let edgar_bars = run_blocking(move || {
            Ok(cat_b
                .load_bars(&ds_b, None)
                .map(|b| crate::edgar::extract_bar_close_series(&b, &sym_b))
                .unwrap_or_default())
        })
        .await?;
        match crate::edgar::fetch_sec_edgar_fundamentals(
            raw_sym,
            quantlab_core::GicsSector::Unknown,
            None,
            10,
            &edgar_bars,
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
                    let merged_f = crate::edgar::merge_pit_fundamentals(cur.fundamentals, recs);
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn fetch_databento_public_dataset(
    st: &Arc<AppState>,
    raw_sym: &str,
    req: &FetchPublicDatasetReq,
    start_ns: Option<i64>,
    end_ns: Option<i64>,
    loopback_base: Option<String>,
    allow_loopback: bool,
    append_to_existing: bool,
    progress_run_id: String,
) -> ApiResult<Value> {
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
    let base = loopback_base.unwrap_or_else(|| "https://hist.databento.com".to_string());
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
    let sym_enc = percent_encode_component(raw_sym);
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
    let sym_c = raw_sym.to_string();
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
