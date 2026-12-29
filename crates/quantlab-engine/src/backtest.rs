use anyhow::Result;
use quantlab_core::{
    BacktestMetrics, Bar, ConsolidatorRegistry, CorporateAction, CorporateActionKind,
    DataProvenance, DateRule, EquityPoint, ExchangeCalendar, ExecutionConfig, Fill, HistoryBuffer,
    IndicatorRegistry, LatencyReport, LatencyTracker, LogEntry, MarketEvent,
    MicrostructureRegistry, MonthlyReturnCell, Order, PlotPoint, RiskConfig, RollingMetricPoint,
    RoundTripTrade, ScheduledRule, StrategyAction, StrategyActionKind, StrategyLanguage,
    SymbolPropertiesRegistry, TimeRule, TimestampNs,
};
use quantlab_data::DatasetInfo;
use quantlab_runtime::{
    build_runtime, OnnxFeatureBinding, OnnxModelRegistry, RuntimeContextView, SharedHistory,
    StrategyInitContext, StrategyProject, StrategyRuntime,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::analytics::{
    compute_metrics, compute_monthly_returns, compute_rolling_metrics, downsample_slice,
    extract_round_trips_with_specs,
};
use crate::matching::MatchingEngine;
use crate::portfolio::PortfolioAccountant;
use crate::risk::RiskGate;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BacktestStatus {
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestRequest {
    #[serde(default)]
    pub run_id: Option<String>,
    pub project_id: String,
    pub dataset: String,
    #[serde(default)]
    pub parameters: HashMap<String, Value>,
    #[serde(default)]
    pub execution: ExecutionConfig,
    #[serde(default)]
    pub risk: Option<RiskConfig>,
    #[serde(default)]
    pub benchmark_symbol: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestRunRecord {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub language: StrategyLanguage,
    pub strategy_hash: String,
    pub dataset_name: String,
    pub dataset_hash: String,
    pub provenance: DataProvenance,
    pub status: BacktestStatus,
    pub error: Option<String>,
    pub parameters: HashMap<String, Value>,
    pub execution: ExecutionConfig,
    pub created_at: String,
    pub metrics: BacktestMetrics,
    pub latency: LatencyReport,
    pub equity_curve: Vec<EquityPoint>,
    pub chart_bars: Vec<Bar>,
    pub orders: Vec<Order>,
    pub fills: Vec<Fill>,
    #[serde(default)]
    pub round_trips: Vec<RoundTripTrade>,
    #[serde(default)]
    pub monthly_returns: Vec<MonthlyReturnCell>,
    #[serde(default)]
    pub rolling_metrics: Vec<RollingMetricPoint>,
    pub logs: Vec<LogEntry>,
    pub plots: Vec<PlotPoint>,
    /// Keys actually mutated via `StoreSet` during this run, so callers only UPSERT dirty keys
    /// instead of overwriting unrelated ObjectStore entries modified concurrently.
    #[serde(skip)]
    pub dirty_object_store_keys: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EngineStreamEvent {
    Progress {
        run_id: String,
        processed: usize,
        total: usize,
        pct: f64,
        p99_us: f64,
        equity: f64,
    },
    Log {
        run_id: String,
        entry: LogEntry,
    },
    Completed {
        run_id: String,
        status: BacktestStatus,
        error: Option<String>,
    },
}

pub fn run_backtest(
    run_id: Option<String>,
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    events: &[MarketEvent],
    req: &BacktestRequest,
    object_store: &mut HashMap<String, String>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
) -> Result<BacktestRunRecord> {
    let id = run_id
        .or_else(|| req.run_id.clone())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let created_at = chrono::Utc::now().to_rfc3339();
    let exec_cfg = req.execution.normalized();

    let filtered_storage: Vec<MarketEvent>;
    let active_events: &[MarketEvent] = if exec_cfg.start_ts_ns.is_some()
        || exec_cfg.end_ts_ns.is_some()
        || exec_cfg.max_events.is_some()
    {
        let start_bound = exec_cfg.start_ts_ns.unwrap_or(i64::MIN);
        let end_bound = exec_cfg.end_ts_ns.unwrap_or(i64::MAX);
        if start_bound > end_bound {
            anyhow::bail!(
                "Backtest start timestamp cannot be after end timestamp (start_ts_ns > end_ts_ns)"
            );
        }
        let max_n = exec_cfg.max_events.filter(|&n| n > 0).unwrap_or(usize::MAX);
        filtered_storage = events
            .iter()
            .filter(|e| {
                let t = e.ts_ns();
                t >= start_bound && t <= end_bound
            })
            .take(max_n)
            .cloned()
            .collect();
        if filtered_storage.is_empty() {
            anyhow::bail!("No market events found within the selected date/event range");
        }
        &filtered_storage
    } else {
        if events.is_empty() {
            anyhow::bail!("Dataset is empty; cannot execute backtest");
        }
        events
    };

    let mut merged_params: HashMap<String, Value> = project
        .manifest
        .parameters
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for (k, v) in &req.parameters {
        merged_params.insert(k.clone(), v.clone());
    }

    let mut symbol_specs =
        SymbolPropertiesRegistry::new(&exec_cfg.base_currency, Some(dataset_info.asset_class));
    symbol_specs.extend_overrides(&dataset_info.symbol_properties);
    symbol_specs.extend_overrides(&project.manifest.symbol_properties);
    symbol_specs.extend_overrides(&exec_cfg.symbol_properties);

    let mut runtime = build_runtime(project, project_dir, runtime_dir, merged_params.clone())?;
    let mut indicators = IndicatorRegistry::new();
    let mut microstructure = MicrostructureRegistry::new();
    let mut consolidators = ConsolidatorRegistry::new();
    let mut schedules: Vec<(usize, String)> = Vec::new();
    let mut schedule_rules: Vec<ScheduledRule> = Vec::new();
    let mut active_calendar = ExchangeCalendar::default_for_asset_class(dataset_info.asset_class);
    let mut universe_cfg: Option<UniverseRuleConfig> = None;
    let mut active_universe: HashSet<String> = HashSet::new();
    let mut last_universe_day: Option<i64> = None;
    let mut onnx_registry = OnnxModelRegistry::new(Some(project_dir.to_path_buf()));
    let mut onnx_bindings: Vec<OnnxFeatureBinding> = Vec::new();
    let mut onnx_feat_scratch: Vec<f64> = Vec::with_capacity(16);
    let shared_history: SharedHistory =
        Arc::new(parking_lot::RwLock::new(HistoryBuffer::default()));
    let mut portfolio = PortfolioAccountant::with_config(
        exec_cfg.initial_cash,
        exec_cfg.account_type,
        symbol_specs.clone(),
    );
    let effective_risk = req.risk.clone().unwrap_or_default();
    let mut risk = RiskGate::new(effective_risk, exec_cfg.initial_cash);
    let mut matcher = MatchingEngine::with_symbols(exec_cfg.clone(), symbol_specs);
    let mut last_prices: HashMap<String, f64> = HashMap::new();
    let mut logs: Vec<LogEntry> = Vec::new();
    let mut plots: Vec<PlotPoint> = Vec::new();
    let mut raw_equity: Vec<EquityPoint> = Vec::with_capacity(active_events.len().min(60_000));
    let mut primary_bars: Vec<Bar> = Vec::new();

    let primary_symbol = merged_params
        .get("symbol")
        .or_else(|| merged_params.get("leg_a"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_uppercase())
        .or_else(|| req.benchmark_symbol.as_ref().map(|s| s.to_uppercase()))
        .or_else(|| dataset_info.symbols.first().cloned())
        .unwrap_or_default();

    let mut benchmark_initial_price: Option<f64> = None;

    let init_actions = {
        let mut init_ctx = StrategyInitContext {
            parameters: &merged_params,
            indicators: &mut indicators,
            consolidators: &mut consolidators,
            schedules: &mut schedules,
            object_store,
        };
        runtime.initialize(&mut init_ctx)?
    };
    let mut dirty_store_keys: BTreeSet<String> = BTreeSet::new();
    let start_ts = active_events.first().map(|e| e.ts_ns()).unwrap_or(0);
    let end_ts = active_events.last().map(|e| e.ts_ns()).unwrap_or(i64::MAX);

    let mut corporate_actions: Vec<CorporateAction> = dataset_info
        .corporate_actions
        .iter()
        .chain(exec_cfg.corporate_actions.iter())
        .filter(|ca| ca.ts_ns >= start_ts && ca.ts_ns <= end_ts)
        .cloned()
        .collect();
    corporate_actions.sort_by_key(|ca| ca.ts_ns);
    let mut ca_idx = 0usize;
    let mut prev_utc_day: Option<i64> = None;

    for act in init_actions {
        apply_runtime_config_action(
            &act,
            &mut active_calendar,
            &mut indicators,
            &mut consolidators,
            &mut schedules,
            &mut schedule_rules,
            &mut universe_cfg,
            &mut onnx_registry,
            &mut onnx_bindings,
            object_store,
        );
        handle_non_order_action(
            &act,
            start_ts,
            &mut logs,
            &mut plots,
            object_store,
            &mut dirty_store_keys,
            stream_tx,
            &id,
        );
    }
    consolidators.set_calendar(active_calendar);
    indicators.set_calendar(active_calendar);

    let total_events = active_events.len();
    let warmup_bars = exec_cfg.warmup_bars;
    let progress_stride = (total_events / 25).max(1);
    let mut invested_events = 0usize;
    let mut tracker = LatencyTracker::new(100_000);
    tracker.reset_clock();

    for (idx, event) in active_events.iter().enumerate() {
        let t0 = Instant::now();
        let ts_ns = event.ts_ns();
        let sym = event.symbol().to_uppercase();
        let px = event.last_price();
        let is_warming_up = idx < warmup_bars;

        // 1. Accrue daily margin-loan & short-borrow financing carry across UTC day boundaries
        let cur_utc_day = ts_ns.div_euclid(86_400_000_000_000);
        if let Some(prev_day) = prev_utc_day {
            if cur_utc_day > prev_day {
                let days_elapsed = (cur_utc_day - prev_day) as u64;
                portfolio.accrue_daily_carry(
                    days_elapsed,
                    exec_cfg.annual_margin_rate,
                    exec_cfg.annual_short_borrow_rate,
                );
            }
        }
        prev_utc_day = Some(cur_utc_day);

        // 2. Apply scheduled corporate actions (Splits, Dividends, FundingRates, FuturesRolls) <= ts_ns
        while ca_idx < corporate_actions.len() && corporate_actions[ca_idx].ts_ns <= ts_ns {
            let ca = &corporate_actions[ca_idx];
            ca_idx += 1;
            let ca_sym = ca.symbol.trim().to_uppercase();
            matcher.apply_corporate_action(ca);
            if let Some(msg) = portfolio.apply_corporate_action(ca) {
                push_log(&mut logs, ca.ts_ns, "INFO", msg, stream_tx, &id);
            }
            match &ca.kind {
                CorporateActionKind::Split { ratio } if ratio.is_finite() && *ratio > 0.0 => {
                    if let Some(lp) = last_prices.get_mut(&ca_sym) {
                        *lp /= *ratio;
                    }
                    if ca_sym == primary_symbol {
                        if let Some(ref mut b0) = benchmark_initial_price {
                            *b0 /= *ratio;
                        }
                    }
                }
                CorporateActionKind::FuturesRoll { price_offset, .. }
                    if price_offset.is_finite() =>
                {
                    if let Some(lp) = last_prices.get_mut(&ca_sym) {
                        *lp += *price_offset;
                    }
                    if ca_sym == primary_symbol {
                        if let Some(ref mut b0) = benchmark_initial_price {
                            *b0 += *price_offset;
                        }
                    }
                }
                _ => {}
            }
        }

        last_prices.insert(sym.clone(), px);
        shared_history.write().push_event(event);

        // 3. Daily Coarse/Fine dynamic universe selection (when registered)
        if let Some(ref ucfg) = universe_cfg {
            let ex_day = active_calendar.session_day_key(ts_ns);
            if last_universe_day != Some(ex_day) {
                let candidates = shared_history
                    .read()
                    .build_universe_candidates(ts_ns, ucfg.lookback_bars);
                let has_min_bars = candidates
                    .iter()
                    .any(|c| c.bar_count >= ucfg.lookback_bars.min(2));
                if !candidates.is_empty() && has_min_bars {
                    last_universe_day = Some(ex_day);
                    let snap_u = portfolio.snapshot(ts_ns);
                    let selected_opt = {
                        let view_u = RuntimeContextView {
                            ts_ns,
                            is_warming_up,
                            portfolio: &snap_u,
                            indicators: &indicators,
                            microstructure: &microstructure,
                            last_prices: &last_prices,
                            object_store,
                            history: Some(&shared_history),
                        };
                        runtime.on_universe_selection(&candidates, &view_u)?
                    };
                    let desired_vec: Vec<String> = selected_opt.unwrap_or_else(|| {
                        let mut filtered: Vec<&quantlab_core::UniverseCandidate> = candidates
                            .iter()
                            .filter(|c| {
                                ucfg.min_dollar_volume
                                    .map(|m| c.avg_dollar_volume >= m)
                                    .unwrap_or(true)
                                    && ucfg
                                        .max_volatility_pct
                                        .map(|mv| c.volatility_pct <= mv)
                                        .unwrap_or(true)
                            })
                            .collect();
                        if let Some(n) = ucfg.top_n {
                            filtered.truncate(n);
                        }
                        filtered.into_iter().map(|c| c.symbol.clone()).collect()
                    });
                    let desired_set: HashSet<String> = desired_vec
                        .into_iter()
                        .map(|s| s.trim().to_uppercase())
                        .collect();
                    let added: Vec<String> =
                        desired_set.difference(&active_universe).cloned().collect();
                    let removed: Vec<String> =
                        active_universe.difference(&desired_set).cloned().collect();
                    if !added.is_empty() || !removed.is_empty() {
                        for rem in &removed {
                            indicators.remove_symbol(rem);
                        }
                        active_universe = desired_set;
                        let snap_c = portfolio.snapshot(ts_ns);
                        let sc_actions = {
                            let view_c = RuntimeContextView {
                                ts_ns,
                                is_warming_up,
                                portfolio: &snap_c,
                                indicators: &indicators,
                                microstructure: &microstructure,
                                last_prices: &last_prices,
                                object_store,
                                history: Some(&shared_history),
                            };
                            runtime.on_securities_changed(&added, &removed, &view_c)?
                        };
                        runtime.flush_dynamic_indicators(&mut indicators);
                        for act in sc_actions {
                            apply_runtime_config_action(
                                &act,
                                &mut active_calendar,
                                &mut indicators,
                                &mut consolidators,
                                &mut schedules,
                                &mut schedule_rules,
                                &mut universe_cfg,
                                &mut onnx_registry,
                                &mut onnx_bindings,
                                object_store,
                            );
                            handle_non_order_action(
                                &act,
                                ts_ns,
                                &mut logs,
                                &mut plots,
                                object_store,
                                &mut dirty_store_keys,
                                stream_tx,
                                &id,
                            );
                        }
                    }
                }
            }
        }

        let in_universe =
            universe_cfg.is_none() || active_universe.is_empty() || active_universe.contains(&sym);

        let bid_ask = match event {
            MarketEvent::Bar(bar) => {
                if in_universe {
                    indicators.update_bar(bar);
                }
                microstructure.update_event(event);
                if bar.symbol == primary_symbol {
                    primary_bars.push(bar.clone());
                }
                None
            }
            MarketEvent::Tick(tick) => {
                if in_universe {
                    indicators.update_price(&tick.symbol, tick.price, tick.size);
                }
                microstructure.update_tick(tick);
                Some((tick.bid, tick.ask))
            }
            MarketEvent::OrderBook(ob) => {
                let bid = ob.bids.first().map(|l| l.price).unwrap_or(px);
                let ask = ob.asks.first().map(|l| l.price).unwrap_or(px);
                if in_universe {
                    indicators.update_price(&ob.symbol, px, 0.0);
                }
                microstructure.update_orderbook(ob);
                Some((bid, ask))
            }
        };

        // Evaluate declarative Rust-side ONNX feature bindings natively without IPC overhead
        if !onnx_bindings.is_empty() {
            let micro_snap = microstructure.get(&sym);
            for b in &onnx_bindings {
                onnx_feat_scratch.clear();
                for fname in &b.feature_names {
                    let fv = match fname.as_str() {
                        "price" | "close" => px,
                        "ofi" => micro_snap.map(|m| m.ofi).unwrap_or(0.0),
                        "ofi_zscore" | "ofi_z" => micro_snap.map(|m| m.ofi_zscore).unwrap_or(0.0),
                        "microprice" => micro_snap.map(|m| m.microprice).unwrap_or(px),
                        "microprice_div_bps" | "micro_div_bps" => {
                            micro_snap.map(|m| m.microprice_div_bps).unwrap_or(0.0)
                        }
                        "spread_bps" => micro_snap.map(|m| m.spread_bps).unwrap_or(0.0),
                        "obi" | "obi_l1" => micro_snap.map(|m| m.obi_l1).unwrap_or(0.0),
                        "obi_l5" => micro_snap.map(|m| m.obi_l5).unwrap_or(0.0),
                        "tfi" => micro_snap.map(|m| m.tfi).unwrap_or(0.0),
                        "vpin" => micro_snap.map(|m| m.vpin).unwrap_or(0.0),
                        "realized_vol_bps" | "vol_bps" => {
                            micro_snap.map(|m| m.realized_vol_bps).unwrap_or(1.0)
                        }
                        "kyle_lambda" => micro_snap.map(|m| m.kyle_lambda).unwrap_or(0.0),
                        "tick_rate_hz" => micro_snap.map(|m| m.tick_rate_hz).unwrap_or(0.0),
                        other => indicators.get(other).map(|v| v.value).unwrap_or(0.0),
                    };
                    onnx_feat_scratch.push(fv);
                }
                if let Ok(score) = onnx_registry.predict_scalar(&b.alias, &onnx_feat_scratch) {
                    indicators.set_external_value(&format!("onnx:{}", b.alias), score);
                }
            }
        }

        let is_bar_event = matches!(event, MarketEvent::Bar(_));
        let resting_fills = matcher.match_resting_orders(event, &risk, &mut portfolio);
        portfolio.mark_to_market(&last_prices);

        for (ord, _) in resting_fills {
            let snap = portfolio.snapshot(ts_ns);
            let evt_actions = {
                let view = RuntimeContextView {
                    ts_ns,
                    is_warming_up,
                    portfolio: &snap,
                    indicators: &indicators,
                    microstructure: &microstructure,
                    last_prices: &last_prices,
                    object_store,
                    history: Some(&shared_history),
                };
                runtime.on_order_event(&ord, &view)?
            };
            if !evt_actions.is_empty() {
                process_actions(
                    evt_actions,
                    is_warming_up,
                    is_bar_event,
                    1,
                    ts_ns,
                    &sym,
                    px,
                    bid_ask,
                    runtime.as_mut(),
                    &indicators,
                    &microstructure,
                    &mut consolidators,
                    &mut schedules,
                    &risk,
                    &mut matcher,
                    &mut portfolio,
                    &last_prices,
                    object_store,
                    &shared_history,
                    &mut dirty_store_keys,
                    &mut logs,
                    &mut plots,
                    stream_tx,
                    &id,
                )?;
            }
        }

        let snap = portfolio.snapshot(ts_ns);
        risk.update_equity(snap.equity);

        let mut actions = Vec::new();
        {
            let view = RuntimeContextView {
                ts_ns,
                is_warming_up,
                portfolio: &snap,
                indicators: &indicators,
                microstructure: &microstructure,
                last_prices: &last_prices,
                object_store,
                history: Some(&shared_history),
            };
            if in_universe {
                match event {
                    MarketEvent::Bar(bar) => actions.extend(runtime.on_bar(bar, &view)?),
                    MarketEvent::Tick(tick) => actions.extend(runtime.on_tick(tick, &view)?),
                    MarketEvent::OrderBook(ob) => actions.extend(runtime.on_orderbook(ob, &view)?),
                }
            }

            // Dispatch multi-timeframe consolidated bars if any completed
            if !consolidators.is_empty() {
                for c_evt in consolidators.on_event(event) {
                    actions.extend(runtime.on_consolidated_bar(
                        c_evt.period_secs,
                        &c_evt.bar,
                        &view,
                    )?);
                }
            }

            // Dispatch bar-count scheduled interval callbacks
            for (every_n, sched_name) in &schedules {
                if *every_n > 0 && (idx + 1) % *every_n == 0 {
                    actions.extend(runtime.on_schedule(sched_name, &view)?);
                }
            }

            // Dispatch timezone-aware ExchangeCalendar DateRule/TimeRule callbacks
            for rule in &mut schedule_rules {
                if rule.check_and_fire(ts_ns) {
                    actions.extend(runtime.on_schedule(&rule.name, &view)?);
                }
            }
        }
        runtime.flush_dynamic_indicators(&mut indicators);
        for act in &actions {
            apply_runtime_config_action(
                act,
                &mut active_calendar,
                &mut indicators,
                &mut consolidators,
                &mut schedules,
                &mut schedule_rules,
                &mut universe_cfg,
                &mut onnx_registry,
                &mut onnx_bindings,
                object_store,
            );
        }

        // During warm-up period, ignore order placement actions while allowing indicator/log/plot updates.
        process_actions(
            actions,
            is_warming_up,
            is_bar_event,
            0,
            ts_ns,
            &sym,
            px,
            bid_ask,
            runtime.as_mut(),
            &indicators,
            &microstructure,
            &mut consolidators,
            &mut schedules,
            &risk,
            &mut matcher,
            &mut portfolio,
            &last_prices,
            object_store,
            &shared_history,
            &mut dirty_store_keys,
            &mut logs,
            &mut plots,
            stream_tx,
            &id,
        )?;

        portfolio.mark_to_market(&last_prices);
        let end_snap = portfolio.snapshot(ts_ns);
        risk.update_equity(end_snap.equity);
        if !end_snap.positions.is_empty() {
            invested_events += 1;
        }

        let bench_val = last_prices.get(&primary_symbol).copied().map(|p| {
            let base = *benchmark_initial_price.get_or_insert(p);
            if base > 0.0 {
                exec_cfg.initial_cash * (p / base)
            } else {
                exec_cfg.initial_cash
            }
        });

        let eq_pt = EquityPoint {
            ts_ns,
            equity: end_snap.equity,
            cash: end_snap.cash,
            drawdown_pct: risk.current_drawdown_pct(end_snap.equity),
            benchmark: bench_val,
        };
        if let Some(last_pt) = raw_equity.last_mut() {
            if last_pt.ts_ns == ts_ns {
                *last_pt = eq_pt;
            } else {
                raw_equity.push(eq_pt);
            }
        } else {
            raw_equity.push(eq_pt);
        }

        tracker.record_ns(t0.elapsed().as_nanos() as u64);

        if let Some(tx) = stream_tx {
            if idx % progress_stride == 0 || idx + 1 == total_events {
                let rep = tracker.report();
                let _ = tx.send(EngineStreamEvent::Progress {
                    run_id: id.clone(),
                    processed: idx + 1,
                    total: total_events,
                    pct: ((idx + 1) as f64 / total_events.max(1) as f64) * 100.0,
                    p99_us: rep.p99_us,
                    equity: end_snap.equity,
                });
            }
        }
    }

    // Flush any final partial/closing consolidated bars before end-of-algorithm hook.
    if !consolidators.is_empty() {
        if let Some(last_evt) = active_events.last() {
            let last_ts = last_evt.ts_ns();
            let last_sym = last_evt.symbol().to_uppercase();
            let last_px = last_evt.last_price();
            let flushed = consolidators.flush_all();
            if !flushed.is_empty() {
                let snap = portfolio.snapshot(last_ts);
                let mut flush_actions = Vec::new();
                {
                    let view = RuntimeContextView {
                        ts_ns: last_ts,
                        is_warming_up: false,
                        portfolio: &snap,
                        indicators: &indicators,
                        microstructure: &microstructure,
                        last_prices: &last_prices,
                        object_store,
                        history: Some(&shared_history),
                    };
                    for c_evt in flushed {
                        flush_actions.extend(runtime.on_consolidated_bar(
                            c_evt.period_secs,
                            &c_evt.bar,
                            &view,
                        )?);
                    }
                }
                if !flush_actions.is_empty() {
                    process_actions(
                        flush_actions,
                        false,
                        matches!(last_evt, MarketEvent::Bar(_)),
                        0,
                        last_ts,
                        &last_sym,
                        last_px,
                        None,
                        runtime.as_mut(),
                        &indicators,
                        &microstructure,
                        &mut consolidators,
                        &mut schedules,
                        &risk,
                        &mut matcher,
                        &mut portfolio,
                        &last_prices,
                        object_store,
                        &shared_history,
                        &mut dirty_store_keys,
                        &mut logs,
                        &mut plots,
                        stream_tx,
                        &id,
                    )?;
                }
            }
        }
    }

    // End-of-algorithm hook
    if let Some(last_evt) = active_events.last() {
        let final_snap = portfolio.snapshot(last_evt.ts_ns());
        let view = RuntimeContextView {
            ts_ns: last_evt.ts_ns(),
            is_warming_up: false,
            portfolio: &final_snap,
            indicators: &indicators,
            microstructure: &microstructure,
            last_prices: &last_prices,
            object_store,
            history: Some(&shared_history),
        };
        if let Ok(end_acts) = runtime.on_end_of_algorithm(&view) {
            for a in end_acts {
                handle_non_order_action(
                    &a,
                    last_evt.ts_ns(),
                    &mut logs,
                    &mut plots,
                    object_store,
                    &mut dirty_store_keys,
                    stream_tx,
                    &id,
                );
            }
        }
    }

    let _ = runtime.shutdown();
    let latency = tracker.report();
    let round_trips =
        extract_round_trips_with_specs(&matcher.fills, &portfolio.symbols, &corporate_actions);
    let monthly_returns = compute_monthly_returns(&raw_equity);
    let rolling_metrics = compute_rolling_metrics(&raw_equity, 40);

    let mut metrics = compute_metrics(
        exec_cfg.initial_cash,
        &raw_equity,
        &matcher.fills,
        &round_trips,
        portfolio.total_fees,
        portfolio.total_slippage,
        portfolio.total_traded_notional,
        total_events,
        invested_events,
    );
    if !matcher.fills.is_empty() {
        metrics.order_to_trade_ratio = matcher.all_orders.len() as f64 / matcher.fills.len() as f64;
    }
    metrics.total_carry_cost = portfolio.total_carry_cost;
    metrics.total_dividend_cash = portfolio.total_dividend_cash;
    metrics.total_funding_cash = portfolio.total_funding_cash;

    let chart_bars = if !primary_bars.is_empty() {
        downsample_slice(&primary_bars, 1_500)
    } else {
        aggregate_ticks_to_bars(active_events, &primary_symbol, 500)
    };

    let record = BacktestRunRecord {
        id: id.clone(),
        project_id: project.id.clone(),
        project_name: project.manifest.name.clone(),
        language: project.manifest.language,
        strategy_hash: project.tree_hash.clone(),
        dataset_name: dataset_info.name.clone(),
        dataset_hash: dataset_info.content_hash.clone(),
        provenance: dataset_info.provenance,
        status: BacktestStatus::Completed,
        error: None,
        parameters: merged_params,
        execution: exec_cfg,
        created_at,
        metrics,
        latency,
        equity_curve: downsample_slice(&raw_equity, 1_500),
        chart_bars,
        orders: matcher.all_orders,
        fills: matcher.fills,
        round_trips,
        monthly_returns,
        rolling_metrics,
        logs: if logs.len() > 2_000 {
            logs.into_iter().take(2_000).collect()
        } else {
            logs
        },
        plots: downsample_slice(&plots, 3_000),
        dirty_object_store_keys: dirty_store_keys.into_iter().collect(),
    };

    if let Some(tx) = stream_tx {
        let _ = tx.send(EngineStreamEvent::Completed {
            run_id: id,
            status: BacktestStatus::Completed,
            error: None,
        });
    }

    Ok(record)
}

const MAX_EVENT_CHAIN_DEPTH: usize = 4;

#[allow(clippy::too_many_arguments)]
fn process_actions(
    actions: Vec<StrategyAction>,
    is_warming_up: bool,
    is_bar_event: bool,
    depth: usize,
    ts_ns: TimestampNs,
    cur_sym: &str,
    cur_px: f64,
    bid_ask: Option<(f64, f64)>,
    runtime: &mut dyn StrategyRuntime,
    indicators: &IndicatorRegistry,
    microstructure: &MicrostructureRegistry,
    consolidators: &mut ConsolidatorRegistry,
    schedules: &mut Vec<(usize, String)>,
    risk: &RiskGate,
    matcher: &mut MatchingEngine,
    portfolio: &mut PortfolioAccountant,
    last_prices: &HashMap<String, f64>,
    object_store: &mut HashMap<String, String>,
    shared_history: &SharedHistory,
    dirty_store_keys: &mut BTreeSet<String>,
    logs: &mut Vec<LogEntry>,
    plots: &mut Vec<PlotPoint>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
    run_id: &str,
) -> Result<()> {
    let allow_orders = !is_warming_up && depth <= MAX_EVENT_CHAIN_DEPTH;
    for action in actions {
        match &action.kind {
            StrategyActionKind::SubmitOrder { request } if allow_orders => {
                submit_and_notify(
                    request.clone(),
                    is_warming_up,
                    is_bar_event,
                    depth,
                    ts_ns,
                    cur_sym,
                    cur_px,
                    bid_ask,
                    runtime,
                    indicators,
                    microstructure,
                    consolidators,
                    schedules,
                    risk,
                    matcher,
                    portfolio,
                    last_prices,
                    object_store,
                    shared_history,
                    dirty_store_keys,
                    logs,
                    plots,
                    stream_tx,
                    run_id,
                )?;
            }
            StrategyActionKind::QuoteTwoSided {
                symbol,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                price_tolerance_bps,
                tag,
            } if allow_orders => {
                let rpx = last_prices
                    .get(&symbol.to_uppercase())
                    .copied()
                    .unwrap_or(cur_px);
                let ba = if symbol.eq_ignore_ascii_case(cur_sym) {
                    bid_ask
                } else {
                    None
                };
                matcher.sync_two_sided_quotes(
                    symbol,
                    *bid_price,
                    *bid_size,
                    *ask_price,
                    *ask_size,
                    *price_tolerance_bps,
                    tag,
                    ts_ns,
                    rpx,
                    ba,
                    is_bar_event,
                    risk,
                    portfolio,
                );
            }
            StrategyActionKind::SetHoldings {
                symbol,
                target_weight,
                tag,
            } if allow_orders => {
                if let Some(order_req) = MatchingEngine::build_target_weight_order(
                    symbol,
                    *target_weight,
                    tag.clone(),
                    portfolio,
                    last_prices,
                ) {
                    submit_and_notify(
                        order_req,
                        is_warming_up,
                        is_bar_event,
                        depth,
                        ts_ns,
                        cur_sym,
                        cur_px,
                        bid_ask,
                        runtime,
                        indicators,
                        microstructure,
                        consolidators,
                        schedules,
                        risk,
                        matcher,
                        portfolio,
                        last_prices,
                        object_store,
                        shared_history,
                        dirty_store_keys,
                        logs,
                        plots,
                        stream_tx,
                        run_id,
                    )?;
                }
            }
            StrategyActionKind::RebalancePortfolio { targets, tag } if allow_orders => {
                let orders = MatchingEngine::build_portfolio_rebalance_orders(
                    targets,
                    tag,
                    portfolio,
                    last_prices,
                );
                for oreq in orders {
                    submit_and_notify(
                        oreq,
                        is_warming_up,
                        is_bar_event,
                        depth,
                        ts_ns,
                        cur_sym,
                        cur_px,
                        bid_ask,
                        runtime,
                        indicators,
                        microstructure,
                        consolidators,
                        schedules,
                        risk,
                        matcher,
                        portfolio,
                        last_prices,
                        object_store,
                        shared_history,
                        dirty_store_keys,
                        logs,
                        plots,
                        stream_tx,
                        run_id,
                    )?;
                }
            }
            StrategyActionKind::Liquidate { symbol, tag } if allow_orders => {
                let targets: Vec<(String, f64)> = match symbol {
                    Some(s) => {
                        let u = s.to_uppercase();
                        portfolio
                            .positions
                            .get(&u)
                            .map(|p| vec![(u, p.quantity)])
                            .unwrap_or_default()
                    }
                    None => portfolio
                        .positions
                        .iter()
                        .map(|(k, p)| (k.clone(), p.quantity))
                        .collect(),
                };
                for (t_sym, qty) in targets {
                    if qty.abs() <= 1e-12 {
                        continue;
                    }
                    let mut req_ord = quantlab_core::OrderRequest::simple(
                        t_sym,
                        if qty > 0.0 {
                            quantlab_core::OrderSide::Sell
                        } else {
                            quantlab_core::OrderSide::Buy
                        },
                        quantlab_core::OrderType::Market,
                        qty.abs(),
                    );
                    req_ord.tag = tag.clone();
                    submit_and_notify(
                        req_ord,
                        is_warming_up,
                        is_bar_event,
                        depth,
                        ts_ns,
                        cur_sym,
                        cur_px,
                        bid_ask,
                        runtime,
                        indicators,
                        microstructure,
                        consolidators,
                        schedules,
                        risk,
                        matcher,
                        portfolio,
                        last_prices,
                        object_store,
                        shared_history,
                        dirty_store_keys,
                        logs,
                        plots,
                        stream_tx,
                        run_id,
                    )?;
                }
            }
            StrategyActionKind::SubmitOrder { .. }
            | StrategyActionKind::QuoteTwoSided { .. }
            | StrategyActionKind::SetHoldings { .. }
            | StrategyActionKind::RebalancePortfolio { .. }
            | StrategyActionKind::Liquidate { .. }
                if depth > MAX_EVENT_CHAIN_DEPTH =>
            {
                push_log(
                    logs,
                    ts_ns,
                    "WARN",
                    format!(
                        "Ignored chained order action in on_order_event: exceeded MAX_EVENT_CHAIN_DEPTH ({MAX_EVENT_CHAIN_DEPTH})"
                    ),
                    stream_tx,
                    run_id,
                );
            }
            StrategyActionKind::CancelOrder { order_id } => {
                matcher.cancel_order(order_id, ts_ns);
            }
            StrategyActionKind::UpdateOrder {
                order_id,
                quantity,
                limit_price,
                stop_price,
            } => {
                matcher.update_order(order_id, *quantity, *limit_price, *stop_price, ts_ns);
            }
            StrategyActionKind::CancelAll { symbol } => {
                matcher.cancel_all(symbol.as_deref(), ts_ns);
            }
            StrategyActionKind::RegisterConsolidator {
                symbol,
                period_secs,
            } => {
                consolidators.register(symbol, *period_secs);
            }
            StrategyActionKind::ScheduleInterval { every_n_bars, name } => {
                schedules.push((*every_n_bars, name.clone()));
            }
            _ => {
                handle_non_order_action(
                    &action,
                    ts_ns,
                    logs,
                    plots,
                    object_store,
                    dirty_store_keys,
                    stream_tx,
                    run_id,
                );
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn submit_and_notify(
    order_req: quantlab_core::OrderRequest,
    is_warming_up: bool,
    is_bar_event: bool,
    depth: usize,
    ts_ns: TimestampNs,
    cur_sym: &str,
    cur_px: f64,
    bid_ask: Option<(f64, f64)>,
    runtime: &mut dyn StrategyRuntime,
    indicators: &IndicatorRegistry,
    microstructure: &MicrostructureRegistry,
    consolidators: &mut ConsolidatorRegistry,
    schedules: &mut Vec<(usize, String)>,
    risk: &RiskGate,
    matcher: &mut MatchingEngine,
    portfolio: &mut PortfolioAccountant,
    last_prices: &HashMap<String, f64>,
    object_store: &mut HashMap<String, String>,
    shared_history: &SharedHistory,
    dirty_store_keys: &mut BTreeSet<String>,
    logs: &mut Vec<LogEntry>,
    plots: &mut Vec<PlotPoint>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
    run_id: &str,
) -> Result<()> {
    let ref_px = last_prices
        .get(&order_req.symbol.to_uppercase())
        .copied()
        .unwrap_or(cur_px);
    let ba = if order_req.symbol.eq_ignore_ascii_case(cur_sym) {
        bid_ask
    } else {
        None
    };
    let (ord, fill_opt) =
        matcher.submit_order(order_req, ts_ns, ref_px, ba, is_bar_event, risk, portfolio);
    if let Some(reason) = &ord.reject_reason {
        push_log(
            logs,
            ts_ns,
            "WARN",
            format!("Risk rejected {} {}: {}", ord.symbol, ord.quantity, reason),
            stream_tx,
            run_id,
        );
    }
    if fill_opt.is_some() || ord.status == quantlab_core::OrderStatus::RiskRejected {
        portfolio.mark_to_market(last_prices);
        let after = portfolio.snapshot(ts_ns);
        let evt_actions = {
            let view = RuntimeContextView {
                ts_ns,
                is_warming_up,
                portfolio: &after,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(shared_history),
            };
            runtime.on_order_event(&ord, &view)?
        };
        if !evt_actions.is_empty() {
            process_actions(
                evt_actions,
                is_warming_up,
                is_bar_event,
                depth + 1,
                ts_ns,
                cur_sym,
                cur_px,
                bid_ask,
                runtime,
                indicators,
                microstructure,
                consolidators,
                schedules,
                risk,
                matcher,
                portfolio,
                last_prices,
                object_store,
                shared_history,
                dirty_store_keys,
                logs,
                plots,
                stream_tx,
                run_id,
            )?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct UniverseRuleConfig {
    lookback_bars: usize,
    top_n: Option<usize>,
    min_dollar_volume: Option<f64>,
    max_volatility_pct: Option<f64>,
}

fn apply_runtime_config_action(
    action: &StrategyAction,
    active_calendar: &mut ExchangeCalendar,
    indicators: &mut IndicatorRegistry,
    consolidators: &mut ConsolidatorRegistry,
    _schedules: &mut Vec<(usize, String)>,
    schedule_rules: &mut Vec<ScheduledRule>,
    universe_cfg: &mut Option<UniverseRuleConfig>,
    onnx_registry: &mut OnnxModelRegistry,
    onnx_bindings: &mut Vec<OnnxFeatureBinding>,
    object_store: &HashMap<String, String>,
) {
    match &action.kind {
        StrategyActionKind::SetCalendar { calendar } => {
            if let Some(cal) = ExchangeCalendar::parse(calendar) {
                *active_calendar = cal;
                consolidators.set_calendar(cal);
                indicators.set_calendar(cal);
            }
        }
        StrategyActionKind::RegisterScheduleRule {
            name,
            date_rule,
            time_rule,
            calendar,
        } => {
            let cal = calendar
                .as_deref()
                .and_then(ExchangeCalendar::parse)
                .unwrap_or(*active_calendar);
            if let (Some(dr), Some(tr)) = (DateRule::parse(date_rule), TimeRule::parse(time_rule)) {
                schedule_rules.push(ScheduledRule::new(name.clone(), cal, dr, tr));
            }
        }
        StrategyActionKind::RegisterUniverse {
            lookback_bars,
            top_n,
            min_dollar_volume,
            max_volatility_pct,
        } => {
            *universe_cfg = Some(UniverseRuleConfig {
                lookback_bars: (*lookback_bars).max(2),
                top_n: *top_n,
                min_dollar_volume: *min_dollar_volume,
                max_volatility_pct: *max_volatility_pct,
            });
        }
        StrategyActionKind::OnnxBind {
            alias,
            model_path,
            features,
        } => {
            let loaded = onnx_registry
                .load_file(alias, model_path)
                .or_else(|_| onnx_registry.load_from_object_store(alias, model_path, object_store));
            if loaded.is_ok() {
                let normalized = alias.trim().to_lowercase();
                onnx_bindings.retain(|b| b.alias != normalized);
                onnx_bindings.push(OnnxFeatureBinding {
                    alias: normalized,
                    feature_names: features.clone(),
                });
            }
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_non_order_action(
    action: &StrategyAction,
    ts_ns: TimestampNs,
    logs: &mut Vec<LogEntry>,
    plots: &mut Vec<PlotPoint>,
    object_store: &mut HashMap<String, String>,
    dirty_store_keys: &mut BTreeSet<String>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
    run_id: &str,
) {
    match &action.kind {
        StrategyActionKind::Log { level, message } => {
            push_log(logs, ts_ns, level, message.clone(), stream_tx, run_id);
        }
        StrategyActionKind::Plot {
            chart,
            series,
            value,
        } => {
            plots.push(PlotPoint {
                ts_ns,
                chart: chart.clone(),
                series: series.clone(),
                value: *value,
            });
        }
        StrategyActionKind::StoreSet { key, value } => {
            object_store.insert(key.clone(), value.clone());
            dirty_store_keys.insert(key.clone());
        }
        _ => {}
    }
}

fn push_log(
    logs: &mut Vec<LogEntry>,
    ts_ns: TimestampNs,
    level: &str,
    message: String,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
    run_id: &str,
) {
    let entry = LogEntry {
        ts_ns,
        level: level.to_string(),
        message,
    };
    if logs.len() < 2_500 {
        logs.push(entry.clone());
    }
    if let Some(tx) = stream_tx {
        let _ = tx.send(EngineStreamEvent::Log {
            run_id: run_id.to_string(),
            entry,
        });
    }
}

fn aggregate_ticks_to_bars(events: &[MarketEvent], symbol: &str, target_bars: usize) -> Vec<Bar> {
    let samples: Vec<(TimestampNs, f64, f64)> = events
        .iter()
        .filter_map(|e| match e {
            MarketEvent::Tick(t) if t.symbol.eq_ignore_ascii_case(symbol) => {
                Some((t.ts_ns, t.price, t.size))
            }
            MarketEvent::OrderBook(ob) if ob.symbol.eq_ignore_ascii_case(symbol) => {
                let px = e.last_price();
                if px > 0.0 {
                    let top_sz = ob.bids.first().map(|l| l.size).unwrap_or(0.0)
                        + ob.asks.first().map(|l| l.size).unwrap_or(0.0);
                    Some((ob.ts_ns, px, top_sz * 0.5))
                } else {
                    None
                }
            }
            _ => None,
        })
        .collect();
    if samples.is_empty() {
        return Vec::new();
    }
    let chunk_size = (samples.len() / target_bars.max(1)).max(1);
    let mut bars = Vec::new();
    for chunk in samples.chunks(chunk_size) {
        let open = chunk[0].1;
        let close = chunk[chunk.len() - 1].1;
        let mut high = open;
        let mut low = open;
        let mut volume = 0.0;
        for &(_, px, sz) in chunk {
            if px > high {
                high = px;
            }
            if px < low {
                low = px;
            }
            volume += sz;
        }
        bars.push(Bar {
            symbol: symbol.to_string(),
            ts_ns: chunk[0].0,
            open,
            high,
            low,
            close,
            volume,
        });
    }
    bars
}
