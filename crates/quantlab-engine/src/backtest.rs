use anyhow::Result;
use quantlab_core::{
    BacktestMetrics, Bar, ConsolidatorRegistry, CorporateAction, CorporateActionKind,
    DataProvenance, EquityPoint, ExchangeCalendar, ExecutionConfig, Fill, IndicatorRegistry,
    LatencyReport, LatencyTracker, LogEntry, MarketEvent, MicrostructureRegistry,
    MonthlyReturnCell, Order, PlotPoint, RiskConfig, RollingMetricPoint, RoundTripTrade,
    StrategyAction, StrategyActionKind, StrategyLanguage, SymbolPropertiesRegistry, TimestampNs,
};
use quantlab_data::DatasetInfo;
use quantlab_runtime::{
    RuntimeContextView, SharedHistory, StrategyInitContext, StrategyProject, StrategyRuntime,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::path::Path;
use std::time::Instant;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::analytics::{
    compute_metrics, compute_monthly_returns, compute_rolling_metrics, downsample_slice,
    extract_round_trips_with_specs,
};
use crate::matching::MatchingEngine;
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;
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
    /// Optional auxiliary datasets merged chronologically via K-way min-heap replay.
    #[serde(default)]
    pub auxiliary_datasets: Vec<String>,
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
    #[serde(default)]
    pub algo_orders: Vec<quantlab_core::ParentAlgoOrder>,
    #[serde(default)]
    pub ipc_round_trips: usize,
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
    OptimizationProgress {
        job_id: String,
        completed: usize,
        total: usize,
        pct: f64,
        best_objective: Option<f64>,
        elapsed_ms: f64,
        status: String,
    },
}

#[allow(clippy::too_many_arguments)]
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

    run_backtest_inner(
        run_id,
        project,
        project_dir,
        runtime_dir,
        dataset_info,
        active_events
            .iter()
            .map(|e| Ok(std::borrow::Cow::Borrowed(e))),
        Some(active_events.len()),
        Some(active_events),
        None,
        req,
        object_store,
        stream_tx,
    )
}

/// Runs an in-memory backtest using a leased worker from `PythonWorkerPool`.
/// Skips OS process spawning and Python module import by calling `reset_for_trial` on reused workers,
/// and leaves the worker alive for subsequent trials unless an error/timeout marks it tainted.
#[allow(clippy::too_many_arguments)]
pub fn run_backtest_with_pooled_python(
    run_id: Option<String>,
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    events: &[MarketEvent],
    pooled: &mut quantlab_runtime::PooledPythonWorker<'_>,
    req: &BacktestRequest,
    object_store: &mut HashMap<String, String>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
) -> Result<BacktestRunRecord> {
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

    let res = run_backtest_inner(
        run_id,
        project,
        project_dir,
        runtime_dir,
        dataset_info,
        active_events
            .iter()
            .map(|e| Ok(std::borrow::Cow::Borrowed(e))),
        Some(active_events.len()),
        Some(active_events),
        Some(pooled),
        req,
        object_store,
        stream_tx,
    );
    if res.is_err() {
        pooled.mark_tainted();
    }
    res
}

/// Executes a backtest directly over an out-of-core streaming `MarketEvent` iterator
/// (single Parquet stream or K-way merged streams) with bounded memory while producing
/// bit-identical `BacktestMetrics` compared to in-memory `run_backtest`.
#[allow(clippy::too_many_arguments)]
pub fn run_backtest_stream<I>(
    run_id: Option<String>,
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    event_iter: I,
    total_events_hint: Option<usize>,
    req: &BacktestRequest,
    object_store: &mut HashMap<String, String>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
) -> Result<BacktestRunRecord>
where
    I: IntoIterator<Item = Result<MarketEvent>>,
{
    let exec_cfg = req.execution.normalized();
    let start_bound = exec_cfg.start_ts_ns.unwrap_or(i64::MIN);
    let end_bound = exec_cfg.end_ts_ns.unwrap_or(i64::MAX);
    if start_bound > end_bound {
        anyhow::bail!(
            "Backtest start timestamp cannot be after end timestamp (start_ts_ns > end_ts_ns)"
        );
    }
    let max_n = exec_cfg.max_events.filter(|&n| n > 0).unwrap_or(usize::MAX);
    let mut emitted = 0usize;
    let filtered_iter = event_iter.into_iter().filter_map(move |res| match res {
        Ok(ev) => {
            if emitted >= max_n {
                return None;
            }
            let t = ev.ts_ns();
            if t < start_bound {
                return None;
            }
            if t > end_bound {
                return None;
            }
            emitted += 1;
            Some(Ok(std::borrow::Cow::Owned(ev)))
        }
        Err(e) => Some(Err(e)),
    });
    run_backtest_inner(
        run_id,
        project,
        project_dir,
        runtime_dir,
        dataset_info,
        filtered_iter,
        total_events_hint,
        None,
        None,
        req,
        object_store,
        stream_tx,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_backtest_inner<'a, I>(
    run_id: Option<String>,
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    event_iter: I,
    total_events_hint: Option<usize>,
    in_memory_events: Option<&[MarketEvent]>,
    mut pooled_python: Option<&mut quantlab_runtime::PooledPythonWorker<'_>>,
    req: &BacktestRequest,
    object_store: &mut HashMap<String, String>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
) -> Result<BacktestRunRecord>
where
    I: IntoIterator<Item = Result<std::borrow::Cow<'a, MarketEvent>>>,
{
    let id = run_id
        .or_else(|| req.run_id.clone())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let created_at = chrono::Utc::now().to_rfc3339();
    let exec_cfg = req.execution.normalized();

    let mut iter = event_iter.into_iter();
    let first_event = match iter.next() {
        Some(res) => res?,
        None => {
            if exec_cfg.start_ts_ns.is_some()
                || exec_cfg.end_ts_ns.is_some()
                || exec_cfg.max_events.is_some()
            {
                anyhow::bail!("No market events found within the selected date/event range");
            }
            anyhow::bail!("Dataset is empty; cannot execute backtest");
        }
    };
    let start_ts = first_event.ts_ns();
    let end_ts_cap = exec_cfg.end_ts_ns.unwrap_or(i64::MAX);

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

    let is_pooled = pooled_python.is_some();
    let mut owned_rt: Option<Box<dyn StrategyRuntime>> = if is_pooled {
        None
    } else {
        Some(quantlab_runtime::build_runtime_with_ipc_format(
            project,
            project_dir,
            runtime_dir,
            merged_params.clone(),
            exec_cfg.ipc_wire_format,
        )?)
    };
    let mut indicators = IndicatorRegistry::new();
    let mut microstructure = MicrostructureRegistry::new();
    let mut consolidators = ConsolidatorRegistry::new();
    let mut schedules: Vec<(usize, String)> = Vec::new();
    let active_cal = exec_cfg
        .exchange_calendar
        .unwrap_or_else(|| ExchangeCalendar::default_for_asset_class(dataset_info.asset_class));
    let mut primitives = SessionPrimitives::new(Some(project_dir.to_path_buf()), active_cal);
    primitives.attach_pit_metadata(
        dataset_info.fundamentals.clone(),
        dataset_info.earnings_events.clone(),
        dataset_info.constituent_windows.clone(),
    );
    let mut portfolio = PortfolioAccountant::with_config(
        exec_cfg.initial_cash,
        exec_cfg.account_type,
        symbol_specs.clone(),
    )
    .with_fx_options(
        exec_cfg.auto_fx_sweep,
        exec_cfg.fx_spread_bps,
        exec_cfg.fx_borrow_apr_bps,
    )
    .with_equity_rules(
        active_cal,
        exec_cfg.enforce_t1_settlement,
        exec_cfg.allow_unsettled_buys,
        exec_cfg.enforce_gfv_block,
        exec_cfg.enforce_pdt,
    )
    .with_tax_and_dividend_options(
        exec_cfg.tax_lot_method,
        exec_cfg.enable_wash_sale_tracking,
        exec_cfg.enable_drip,
        exec_cfg.dividend_withholding_tax_rate,
    )
    .with_margin_model(exec_cfg.margin_model, exec_cfg.collateral_haircuts.clone());
    portfolio.set_scheduled_dividends_from_actions(&dataset_info.corporate_actions);
    let effective_risk = req.risk.clone().unwrap_or_default();
    let mut risk = RiskGate::new(effective_risk, exec_cfg.initial_cash);
    let mut matcher = MatchingEngine::with_symbols(exec_cfg.clone(), symbol_specs);
    matcher.exchange_calendar = active_cal;
    matcher.active_resolution = Some(dataset_info.resolution);
    let mut algo_scheduler = crate::exec_algos::ExecAlgoScheduler::new();
    let mut auto_hedger = crate::auto_hedger::AutoHedger::new(exec_cfg.auto_hedge.clone());
    let mut latest_option_chains: HashMap<
        String,
        std::sync::Arc<quantlab_core::OptionChainSnapshot>,
    > = HashMap::new();
    let mut last_prices: HashMap<String, f64> = HashMap::new();
    let mut logs: Vec<LogEntry> = Vec::new();
    let mut plots: Vec<PlotPoint> = Vec::new();
    let mut raw_equity: Vec<EquityPoint> =
        Vec::with_capacity(total_events_hint.unwrap_or(10_000).min(60_000));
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
        if let Some(ref mut p) = pooled_python {
            p.initialize_or_reset(&mut init_ctx)?
        } else {
            owned_rt.as_mut().unwrap().initialize(&mut init_ctx)?
        }
    };
    let runtime: &mut dyn StrategyRuntime = match pooled_python {
        Some(ref mut p) => p.as_runtime_mut(),
        None => owned_rt.as_mut().unwrap().as_mut(),
    };
    let mut dirty_store_keys: BTreeSet<String> = BTreeSet::new();

    let mut corporate_actions: Vec<CorporateAction> = dataset_info
        .corporate_actions
        .iter()
        .chain(exec_cfg.corporate_actions.iter())
        .filter(|ca| ca.ts_ns >= start_ts && ca.ts_ns <= end_ts_cap)
        .cloned()
        .collect();
    corporate_actions.sort_by_key(|ca| ca.ts_ns);
    let mut ca_idx = 0usize;
    let mut prev_utc_day: Option<i64> = None;

    for act in init_actions {
        primitives.apply_config_action(&act, &mut indicators, &mut consolidators, object_store);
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
    consolidators.set_calendar(primitives.active_calendar);
    indicators.set_calendar(primitives.active_calendar);

    let est_total = total_events_hint.unwrap_or(10_000).max(1);
    let warmup_bars = exec_cfg.warmup_bars;
    let progress_stride = (est_total / 25).max(1);
    let mut invested_events = 0usize;
    let mut sum_gross_exp_pct = 0.0_f64;
    let mut sum_net_exp_pct = 0.0_f64;
    let mut max_gross_exp_pct = 0.0_f64;
    let mut symbol_abs_mv_sum: HashMap<String, f64> = HashMap::new();
    let mut prev_rth_date: Option<chrono::NaiveDate> = None;
    let mut last_reg_t_date: Option<chrono::NaiveDate> = None;
    let mut last_factor_refresh_date: Option<chrono::NaiveDate> = None;
    let mut first_prices: HashMap<String, f64> = HashMap::new();
    let mut tracker = LatencyTracker::new(100_000);
    tracker.reset_clock();
    let mut total_events = 0usize;
    let mut last_event_meta: Option<(TimestampNs, String, f64, bool)> = None;
    let mut stream_bar_agg = if in_memory_events.is_none() {
        Some(StreamingTickBarAggregator::new(&primary_symbol, 500))
    } else {
        None
    };

    const IPC_BATCH_SIZE: usize = 32;
    let mut source_iter = std::iter::once(Ok(first_event)).chain(iter);
    let mut lookahead: VecDeque<std::borrow::Cow<'a, MarketEvent>> = VecDeque::new();
    let mut next_idx: usize = 0;
    let mut pending_batch_commit_count: usize = 0;
    let mut batch_flushed_actions: Option<(usize, Vec<StrategyAction>)> = None;
    let mut ipc_round_trips: usize = 0;

    let order_could_trigger = |ord: &Order, ev: &MarketEvent, is_close_bar: bool| -> bool {
        if ord.pending_cancel_ts_ns.is_some() {
            return true;
        }
        if matches!(
            ord.time_in_force,
            quantlab_core::TimeInForce::Opg | quantlab_core::TimeInForce::Cls
        ) || is_close_bar
        {
            return true;
        }
        let osym = ord.symbol.to_uppercase();
        if ev.symbol().to_uppercase() != osym {
            return false;
        }
        match ord.order_type {
            quantlab_core::OrderType::Market | quantlab_core::OrderType::TrailingStop => true,
            quantlab_core::OrderType::Limit => {
                let Some(lim) = ord.limit_price else {
                    return true;
                };
                match ev {
                    MarketEvent::Bar(b) => match ord.side {
                        quantlab_core::OrderSide::Buy => b.low <= lim + 1e-9,
                        quantlab_core::OrderSide::Sell => b.high >= lim - 1e-9,
                    },
                    MarketEvent::Tick(t) => match ord.side {
                        quantlab_core::OrderSide::Buy => {
                            t.price <= lim + 1e-9 || (t.ask > 0.0 && t.ask <= lim + 1e-9)
                        }
                        quantlab_core::OrderSide::Sell => {
                            t.price >= lim - 1e-9 || (t.bid > 0.0 && t.bid >= lim - 1e-9)
                        }
                    },
                    MarketEvent::OrderBook(ob) => {
                        let bb = ob.bids.first().map(|l| l.price).unwrap_or(0.0);
                        let ba = ob.asks.first().map(|l| l.price).unwrap_or(0.0);
                        match ord.side {
                            quantlab_core::OrderSide::Buy => {
                                (ba > 0.0 && ba <= lim + 1e-9) || (bb > 0.0 && bb <= lim + 1e-9)
                            }
                            quantlab_core::OrderSide::Sell => {
                                (bb > 0.0 && bb >= lim - 1e-9) || (ba > 0.0 && ba >= lim - 1e-9)
                            }
                        }
                    }
                    _ => true,
                }
            }
            quantlab_core::OrderType::Stop | quantlab_core::OrderType::StopLimit => {
                let Some(stp) = ord.stop_price else {
                    return true;
                };
                match ev {
                    MarketEvent::Bar(b) => match ord.side {
                        quantlab_core::OrderSide::Buy => b.high >= stp - 1e-9,
                        quantlab_core::OrderSide::Sell => b.low <= stp + 1e-9,
                    },
                    MarketEvent::Tick(t) => match ord.side {
                        quantlab_core::OrderSide::Buy => t.price >= stp - 1e-9,
                        quantlab_core::OrderSide::Sell => t.price <= stp + 1e-9,
                    },
                    _ => true,
                }
            }
        }
    };

    loop {
        let event_cow = if let Some(ev) = lookahead.pop_front() {
            ev
        } else if let Some(res) = source_iter.next() {
            res?
        } else {
            break;
        };
        let idx = next_idx;
        next_idx += 1;

        let (event_cow, from_batch) = if pending_batch_commit_count > 0 {
            pending_batch_commit_count -= 1;
            (event_cow, true)
        } else if runtime.supports_batch_events()
            && !exec_cfg.disable_ipc_batching
            && !algo_scheduler.has_active()
            && !auto_hedger.is_enabled()
            && primitives.universe_cfg.is_none()
            && primitives.onnx_bindings.is_empty()
        {
            let first_ts = event_cow.ts_ns();
            let first_day = first_ts.div_euclid(86_400_000_000_000);
            let first_sym = event_cow.symbol().to_uppercase();
            let opt_expiry_near = |ts: i64| -> bool {
                portfolio.positions.keys().any(|s| {
                    quantlab_core::parse_option_symbol(s)
                        .is_some_and(|spec| ts >= spec.expiry_ts_ns)
                })
            };
            let first_close = matcher.is_session_close_bar(first_ts);
            let mut scratch_rules = primitives.schedule_rules.clone();
            let mut scratch_cons = consolidators.clone();
            let first_rule_fires = scratch_rules.iter_mut().any(|r| r.check_and_fire(first_ts));
            let first_cons_fires =
                !scratch_cons.is_empty() && !scratch_cons.on_event(event_cow.as_ref()).is_empty();
            let first_sched_fires = schedules
                .iter()
                .any(|(period, _)| *period > 0 && (idx + 1).is_multiple_of(*period));
            let first_order_triggers = matcher
                .open_orders
                .iter()
                .any(|o| order_could_trigger(o, event_cow.as_ref(), first_close));

            let first_eligible = matches!(
                event_cow.as_ref(),
                MarketEvent::Bar(_) | MarketEvent::Tick(_) | MarketEvent::OrderBook(_)
            ) && (ca_idx >= corporate_actions.len()
                || corporate_actions[ca_idx].ts_ns > first_ts)
                && !first_close
                && !opt_expiry_near(first_ts)
                && !first_rule_fires
                && !first_cons_fires
                && !first_sched_fires
                && !first_order_triggers
                && primitives.is_in_universe(&first_sym)
                && prev_utc_day.map(|d| d == first_day).unwrap_or(true);

            if first_eligible {
                let mut batch: Vec<std::borrow::Cow<'a, MarketEvent>> =
                    Vec::with_capacity(IPC_BATCH_SIZE);
                batch.push(event_cow);
                while batch.len() < IPC_BATCH_SIZE {
                    let cand_opt = if let Some(ev) = lookahead.pop_front() {
                        Some(ev)
                    } else if let Some(res) = source_iter.next() {
                        Some(res?)
                    } else {
                        None
                    };
                    let Some(cand) = cand_opt else {
                        break;
                    };
                    let c_ts = cand.ts_ns();
                    let c_day = c_ts.div_euclid(86_400_000_000_000);
                    let c_sym = cand.symbol().to_uppercase();
                    let c_idx = idx + batch.len();
                    let c_close = matcher.is_session_close_bar(c_ts);
                    let c_rule_fires = scratch_rules.iter_mut().any(|r| r.check_and_fire(c_ts));
                    let c_cons_fires = !scratch_cons.is_empty()
                        && !scratch_cons.on_event(cand.as_ref()).is_empty();
                    let c_sched_fires = schedules
                        .iter()
                        .any(|(period, _)| *period > 0 && (c_idx + 1).is_multiple_of(*period));
                    let c_order_triggers = matcher
                        .open_orders
                        .iter()
                        .any(|o| order_could_trigger(o, cand.as_ref(), c_close));
                    let eligible = matches!(
                        cand.as_ref(),
                        MarketEvent::Bar(_) | MarketEvent::Tick(_) | MarketEvent::OrderBook(_)
                    ) && c_day == first_day
                        && (ca_idx >= corporate_actions.len()
                            || corporate_actions[ca_idx].ts_ns > c_ts)
                        && !c_close
                        && !opt_expiry_near(c_ts)
                        && !c_rule_fires
                        && !c_cons_fires
                        && !c_sched_fires
                        && !c_order_triggers
                        && primitives.is_in_universe(&c_sym);
                    if eligible {
                        batch.push(cand);
                    } else {
                        lookahead.push_front(cand);
                        break;
                    }
                }

                let mut batched_flag = false;
                if batch.len() >= 2 {
                    let mut scratch_ind = indicators.clone();
                    let mut scratch_micro = microstructure.clone();
                    let mut scratch_lp = last_prices.clone();
                    let scratch_hist: SharedHistory = std::sync::Arc::new(
                        parking_lot::RwLock::new(primitives.shared_history.read().clone()),
                    );
                    let mut scratch_port = portfolio.clone();
                    let mut frames = Vec::with_capacity(batch.len());
                    let mut build_ok = true;
                    for (j, b_cow) in batch.iter().enumerate() {
                        let ev = b_cow.as_ref();
                        let b_ts = ev.ts_ns();
                        let b_sym = ev.symbol().to_uppercase();
                        let b_px = ev.last_price();
                        scratch_port.settle_due_cash(b_ts);
                        scratch_lp.insert(b_sym, b_px);
                        scratch_hist.write().push_event(ev);
                        match ev {
                            MarketEvent::Bar(bar) => {
                                scratch_ind.update_bar(bar);
                                scratch_micro.update_event(ev);
                            }
                            MarketEvent::Tick(tick) => {
                                scratch_ind.update_price(&tick.symbol, tick.price, tick.size);
                                scratch_micro.update_tick(tick);
                            }
                            MarketEvent::OrderBook(ob) => {
                                scratch_ind.update_price(&ob.symbol, b_px, 0.0);
                                scratch_micro.update_orderbook(ob);
                            }
                            _ => {
                                build_ok = false;
                                break;
                            }
                        }
                        scratch_port.mark_to_market(&scratch_lp);
                        let scratch_snap = scratch_port.snapshot(b_ts);
                        let view = RuntimeContextView {
                            ts_ns: b_ts,
                            is_warming_up: (idx + j) < warmup_bars,
                            portfolio: &scratch_snap,
                            indicators: &scratch_ind,
                            microstructure: &scratch_micro,
                            last_prices: &scratch_lp,
                            object_store,
                            history: Some(&scratch_hist),
                        };
                        match runtime.build_event_frame(ev, &view)? {
                            Some(val) => frames.push(val),
                            None => {
                                build_ok = false;
                                break;
                            }
                        }
                    }

                    if build_ok && frames.len() == batch.len() {
                        ipc_round_trips += 1;
                        let (actions, flushed_at) = runtime.send_batch_event_frames(&frames)?;
                        if let Some(k) = flushed_at {
                            batch_flushed_actions = Some((idx + k, actions));
                            pending_batch_commit_count = k;
                        } else {
                            pending_batch_commit_count = batch.len() - 1;
                        }
                        batched_flag = true;
                    }
                }
                let mut it = batch.into_iter();
                let first = it.next().expect("batch has at least one event");
                let rest: Vec<_> = it.collect();
                for item in rest.into_iter().rev() {
                    lookahead.push_front(item);
                }
                (first, batched_flag)
            } else {
                (event_cow, false)
            }
        } else {
            (event_cow, false)
        };

        let event: &MarketEvent = event_cow.as_ref();
        total_events += 1;
        let t0 = Instant::now();
        let ts_ns = event.ts_ns();
        let sym = event.symbol().to_uppercase();
        let px = event.last_price();
        last_event_meta = Some((ts_ns, sym.clone(), px, matches!(event, MarketEvent::Bar(_))));
        if let Some(ref mut agg) = stream_bar_agg {
            agg.push(event);
        }
        let is_warming_up = idx < warmup_bars;
        portfolio.settle_due_cash(ts_ns);

        // 1. Accrue daily margin-loan & short-borrow financing carry across UTC day boundaries
        let cur_utc_day = ts_ns.div_euclid(86_400_000_000_000);
        if let Some(prev_day) = prev_utc_day {
            if cur_utc_day > prev_day {
                let days_elapsed = (cur_utc_day - prev_day) as u64;
                portfolio.accrue_daily_carry(
                    days_elapsed,
                    exec_cfg.annual_margin_rate,
                    exec_cfg.effective_short_borrow_apr(),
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
                    if matches!(
                        exec_cfg.data_normalization,
                        quantlab_core::DataNormalizationMode::SplitAdjusted
                            | quantlab_core::DataNormalizationMode::Adjusted
                            | quantlab_core::DataNormalizationMode::TotalReturn
                    ) {
                        primitives
                            .shared_history
                            .write()
                            .apply_split(&ca_sym, *ratio);
                        indicators.apply_split(&ca_sym, *ratio);
                    }
                }
                CorporateActionKind::Dividend { cash_per_share, .. }
                    if cash_per_share.is_finite() && *cash_per_share > 0.0 =>
                {
                    let ref_px = if sym == ca_sym && px.is_finite() && px > 0.0 {
                        Some(px)
                    } else {
                        last_prices.get(&ca_sym).copied()
                    };
                    if matches!(
                        exec_cfg.data_normalization,
                        quantlab_core::DataNormalizationMode::Adjusted
                            | quantlab_core::DataNormalizationMode::TotalReturn
                    ) {
                        if let Some(&lp) = last_prices.get(&ca_sym) {
                            if lp > *cash_per_share {
                                let factor = ((lp - *cash_per_share) / lp).clamp(0.01, 1.0);
                                primitives
                                    .shared_history
                                    .write()
                                    .apply_dividend_adjustment(&ca_sym, factor);
                                indicators.apply_price_factor(&ca_sym, factor);
                            }
                        }
                    }
                    if exec_cfg.data_normalization
                        == quantlab_core::DataNormalizationMode::TotalReturn
                    {
                        if let Some(rp) = ref_px {
                            if let Some(msg) =
                                portfolio.reinvest_dividend_shares(&ca_sym, *cash_per_share, rp)
                            {
                                push_log(&mut logs, ca.ts_ns, "INFO", msg, stream_tx, &id);
                            }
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
                CorporateActionKind::Delisting { .. } => {
                    indicators.remove_symbol(&ca_sym);
                    primitives.active_universe.remove(&ca_sym);
                    primitives.shared_history.write().remove_symbol(&ca_sym);
                    last_prices.remove(&ca_sym);
                }
                CorporateActionKind::SymbolRename { new_symbol } => {
                    let target = new_symbol.trim().to_uppercase();
                    if !target.is_empty() && target != ca_sym {
                        indicators.rename_symbol(&ca_sym, &target);
                        primitives
                            .shared_history
                            .write()
                            .rename_symbol(&ca_sym, &target);
                        if let Some(lp) = last_prices.remove(&ca_sym) {
                            last_prices.insert(target.clone(), lp);
                        }
                        if primitives.active_universe.remove(&ca_sym) {
                            primitives.active_universe.insert(target);
                        }
                    }
                }
                _ => {}
            }
        }

        if let MarketEvent::TradingHalt {
            symbol,
            halted,
            reason,
            ..
        } = event
        {
            let _ = matcher.match_resting_orders(event, &risk, &mut portfolio);
            let msg = if *halted {
                format!("[TRADING_HALT] {symbol} halted: {reason}")
            } else {
                format!("[TRADING_RESUME] {symbol} resumed")
            };
            push_log(&mut logs, ts_ns, "WARN", msg, stream_tx, &id);
            continue;
        }

        last_prices.insert(sym.clone(), px);
        for bp_warn in portfolio.check_expiring_option_buying_power(ts_ns, &last_prices, 0.01) {
            push_log(&mut logs, ts_ns, "WARN", bp_warn, stream_tx, &id);
        }
        for exp_msg in portfolio.settle_expiring_options(ts_ns, &last_prices, 0.01) {
            push_log(&mut logs, ts_ns, "INFO", exp_msg, stream_tx, &id);
        }
        primitives.push_event(event);

        // 3. Daily Coarse/Fine dynamic universe selection (when registered)
        let snap_u = portfolio.snapshot(ts_ns);
        let sc_actions = primitives.maybe_run_universe_selection(
            ts_ns,
            is_warming_up,
            &snap_u,
            &mut indicators,
            &microstructure,
            &mut consolidators,
            &last_prices,
            object_store,
            runtime,
            None,
        )?;
        for act in sc_actions {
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

        let in_universe = primitives.is_in_universe(&sym);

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
            MarketEvent::OptionChain(ch) => {
                portfolio.update_option_chain(ch);
                for c in &ch.contracts {
                    let mid = c.mid();
                    if mid > 0.0 {
                        last_prices.insert(c.symbol.to_uppercase(), mid);
                    }
                }
                let und_up = ch.underlying.to_uppercase();
                last_prices.insert(und_up.clone(), ch.underlying_price);
                let cluster_key = quantlab_core::canonical_margin_cluster(&und_up, None);
                latest_option_chains.insert(und_up, ch.clone());
                latest_option_chains.insert(cluster_key, ch.clone());
                None
            }
            MarketEvent::TradingHalt { .. } => None,
        };

        // Evaluate declarative Rust-side ONNX feature bindings natively without IPC overhead
        primitives.evaluate_onnx_bindings(&sym, px, &microstructure, &mut indicators);

        let is_bar_event = matches!(event, MarketEvent::Bar(_));
        let cur_session_date = active_cal.session_date(ts_ns);
        let cur_session_kind = active_cal.classify_session(ts_ns);
        if risk.has_factor_or_tail_limits() || auto_hedger.is_enabled() {
            let factor_refresh_due = idx == 0
                || (!dataset_info.fundamentals.is_empty()
                    && last_factor_refresh_date != Some(cur_session_date))
                || (is_bar_event && idx.is_multiple_of(20))
                || (!is_bar_event && idx.is_multiple_of(500));
            if factor_refresh_due {
                last_factor_refresh_date = Some(cur_session_date);
                let hist_guard = primitives.shared_history.read();
                risk.refresh_factor_context_from_history(
                    &hist_guard,
                    ts_ns,
                    req.benchmark_symbol.as_deref(),
                );
            }
        }
        if exec_cfg.enforce_reg_t_eod {
            if let Some(prev_dt) = prev_rth_date {
                if cur_session_date > prev_dt && last_reg_t_date != Some(prev_dt) {
                    if let Some(call_msg) = portfolio.check_reg_t_eod(ts_ns) {
                        push_log(&mut logs, ts_ns, "RISK", call_msg, stream_tx, &id);
                    }
                    last_reg_t_date = Some(prev_dt);
                }
            }
        }
        let resting_fills = matcher.match_resting_orders(event, &risk, &mut portfolio);
        portfolio.mark_to_market(&last_prices);
        if exec_cfg.enforce_reg_t_eod
            && matcher.is_session_close_bar(ts_ns)
            && last_reg_t_date != Some(cur_session_date)
        {
            if let Some(call_msg) = portfolio.check_reg_t_eod(ts_ns) {
                push_log(&mut logs, ts_ns, "RISK", call_msg, stream_tx, &id);
            }
            last_reg_t_date = Some(cur_session_date);
        }
        if cur_session_kind == quantlab_core::TradingSessionKind::Regular {
            prev_rth_date = Some(cur_session_date);
        }

        for (ord, fill) in resting_fills {
            algo_scheduler.on_child_fill(
                &ord.id,
                ord.parent_algo_id.as_deref(),
                fill.quantity,
                fill.price,
                fill.fee,
                ts_ns,
            );
            algo_scheduler.on_child_order_update(&ord, ts_ns);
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
                    history: Some(&primitives.shared_history),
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
                    runtime,
                    &indicators,
                    &microstructure,
                    &mut consolidators,
                    &mut schedules,
                    &risk,
                    &mut matcher,
                    &mut algo_scheduler,
                    &mut portfolio,
                    &last_prices,
                    object_store,
                    &primitives.shared_history,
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

        // Advance parent-to-child execution algos (TWAP, VWAP, POV, Iceberg) on market events.
        if algo_scheduler.has_active() {
            let mkt_vol = match event {
                MarketEvent::Bar(b) => b.volume,
                MarketEvent::Tick(t) => t.size,
                MarketEvent::OrderBook(_)
                | MarketEvent::OptionChain(_)
                | MarketEvent::TradingHalt { .. } => 0.0,
            };
            let (algo_children, algo_cancels) = algo_scheduler.on_market_event(
                ts_ns,
                &sym,
                px,
                bid_ask,
                mkt_vol,
                microstructure.get(&sym),
                &risk,
                &portfolio.symbols,
            );
            for cid in algo_cancels {
                matcher.cancel_order_tracked(&cid, ts_ns, &risk);
            }
            for (pid, child_req) in algo_children {
                let ord_id = submit_and_notify(
                    child_req,
                    is_warming_up,
                    is_bar_event,
                    0,
                    ts_ns,
                    &sym,
                    px,
                    bid_ask,
                    runtime,
                    &indicators,
                    &microstructure,
                    &mut consolidators,
                    &mut schedules,
                    &risk,
                    &mut matcher,
                    &mut algo_scheduler,
                    &mut portfolio,
                    &last_prices,
                    object_store,
                    &primitives.shared_history,
                    &mut dirty_store_keys,
                    &mut logs,
                    &mut plots,
                    stream_tx,
                    &id,
                )?;
                if let Some(cid) = ord_id {
                    algo_scheduler.register_child_order(&pid, &cid);
                }
            }
        }

        if auto_hedger.is_enabled() && !is_warming_up {
            let h_sym = auto_hedger.config.hedge_symbol.trim().to_uppercase();
            if let Some(&h_px) = last_prices.get(&h_sym) {
                let h_props = portfolio.symbols.resolve(&h_sym);
                let h_beta = risk.asset_beta(&h_sym);
                let (_, _, _, p_beta) =
                    risk.estimate_portfolio_tail_risk(&snap, &portfolio.symbols);
                let mut pending_by_sym: HashMap<String, f64> = HashMap::new();
                for o in &matcher.open_orders {
                    if o.tag == crate::auto_hedger::AUTO_HEDGE_TAG {
                        let rem = (o.quantity - o.filled_qty).max(0.0);
                        let signed = match o.side {
                            quantlab_core::OrderSide::Buy => rem,
                            quantlab_core::OrderSide::Sell => -rem,
                        };
                        *pending_by_sym.entry(o.symbol.to_uppercase()).or_insert(0.0) += signed;
                    }
                }
                let chain_ref = latest_option_chains
                    .get(&h_sym)
                    .or_else(|| {
                        let ck = quantlab_core::canonical_margin_cluster(&h_sym, None);
                        latest_option_chains.get(&ck)
                    })
                    .map(|a| a.as_ref());
                if let Some(h_act) = auto_hedger.evaluate_with_chain(
                    ts_ns,
                    &snap,
                    h_px,
                    h_props.contract_multiplier,
                    h_beta,
                    p_beta,
                    h_props.lot_size,
                    h_props.min_order_qty,
                    &pending_by_sym,
                    chain_ref,
                    &portfolio.symbols,
                ) {
                    let action_vec: Vec<StrategyAction> = match h_act {
                        crate::auto_hedger::AutoHedgeAction::MarketOrder(req) => {
                            vec![StrategyAction {
                                kind: StrategyActionKind::SubmitOrder { request: req },
                            }]
                        }
                        crate::auto_hedger::AutoHedgeAction::TwapAlgo(spec) => {
                            vec![StrategyAction {
                                kind: StrategyActionKind::SubmitAlgoOrder { spec },
                            }]
                        }
                        crate::auto_hedger::AutoHedgeAction::MultiLegOrders(reqs) => reqs
                            .into_iter()
                            .map(|request| StrategyAction {
                                kind: StrategyActionKind::SubmitOrder { request },
                            })
                            .collect(),
                        crate::auto_hedger::AutoHedgeAction::MultiLegTwap(specs) => specs
                            .into_iter()
                            .map(|spec| StrategyAction {
                                kind: StrategyActionKind::SubmitAlgoOrder { spec },
                            })
                            .collect(),
                    };
                    let _ = process_actions(
                        action_vec,
                        false,
                        is_bar_event,
                        0,
                        ts_ns,
                        &h_sym,
                        h_px,
                        bid_ask,
                        runtime,
                        &indicators,
                        &microstructure,
                        &mut consolidators,
                        &mut schedules,
                        &risk,
                        &mut matcher,
                        &mut algo_scheduler,
                        &mut portfolio,
                        &last_prices,
                        object_store,
                        &primitives.shared_history,
                        &mut dirty_store_keys,
                        &mut logs,
                        &mut plots,
                        stream_tx,
                        &id,
                    );
                }
            }
        }

        let hist_arc = primitives.shared_history.clone();
        let mut actions = Vec::new();
        if from_batch {
            if batch_flushed_actions
                .as_ref()
                .map(|(fi, _)| *fi == idx)
                .unwrap_or(false)
            {
                if let Some((_, flushed)) = batch_flushed_actions.take() {
                    actions = flushed;
                }
            }
        } else {
            let view = RuntimeContextView {
                ts_ns,
                is_warming_up,
                portfolio: &snap,
                indicators: &indicators,
                microstructure: &microstructure,
                last_prices: &last_prices,
                object_store,
                history: Some(&hist_arc),
            };
            if in_universe {
                match event {
                    MarketEvent::Bar(bar) => {
                        ipc_round_trips += 1;
                        actions.extend(runtime.on_bar(bar, &view)?)
                    }
                    MarketEvent::Tick(tick) => {
                        ipc_round_trips += 1;
                        actions.extend(runtime.on_tick(tick, &view)?)
                    }
                    MarketEvent::OrderBook(ob) => {
                        ipc_round_trips += 1;
                        actions.extend(runtime.on_orderbook(ob, &view)?)
                    }
                    MarketEvent::OptionChain(ch) => {
                        ipc_round_trips += 1;
                        actions.extend(runtime.on_option_chain(ch, &view)?)
                    }
                    MarketEvent::TradingHalt { .. } => {}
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
                if *every_n > 0 && (idx + 1).is_multiple_of(*every_n) {
                    actions.extend(runtime.on_schedule(sched_name, &view)?);
                }
            }

            // Dispatch timezone-aware ExchangeCalendar DateRule/TimeRule callbacks
            actions.extend(primitives.fire_due_schedule_rules(ts_ns, &view, runtime, None)?);
        }
        runtime.flush_dynamic_indicators(&mut indicators);
        for act in &actions {
            primitives.apply_config_action(act, &mut indicators, &mut consolidators, object_store);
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
            runtime,
            &indicators,
            &microstructure,
            &mut consolidators,
            &mut schedules,
            &risk,
            &mut matcher,
            &mut algo_scheduler,
            &mut portfolio,
            &last_prices,
            object_store,
            &primitives.shared_history,
            &mut dirty_store_keys,
            &mut logs,
            &mut plots,
            stream_tx,
            &id,
        )?;

        if px.is_finite() && px > 0.0 {
            first_prices.entry(sym.clone()).or_insert(px);
        }
        portfolio.mark_to_market(&last_prices);
        let end_snap = portfolio.snapshot(ts_ns);
        risk.update_equity(end_snap.equity);
        if !end_snap.positions.is_empty() {
            invested_events += 1;
        }
        if end_snap.equity > 1e-6 {
            let mut gross_mv = 0.0_f64;
            let mut net_mv = 0.0_f64;
            for (sym_k, p) in &end_snap.positions {
                let abs_mv = p.market_value.abs();
                gross_mv += abs_mv;
                net_mv += p.market_value;
                *symbol_abs_mv_sum.entry(sym_k.clone()).or_insert(0.0) += abs_mv;
            }
            let g_pct = (gross_mv / end_snap.equity) * 100.0;
            let n_pct = (net_mv / end_snap.equity) * 100.0;
            sum_gross_exp_pct += g_pct;
            sum_net_exp_pct += n_pct;
            if g_pct > max_gross_exp_pct {
                max_gross_exp_pct = g_pct;
            }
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
            if idx.is_multiple_of(progress_stride) || idx + 1 == est_total {
                let rep = tracker.report();
                let _ = tx.send(EngineStreamEvent::Progress {
                    run_id: id.clone(),
                    processed: idx + 1,
                    total: est_total.max(idx + 1),
                    pct: (((idx + 1) as f64 / est_total.max(idx + 1) as f64) * 100.0).min(100.0),
                    p99_us: rep.p99_us,
                    equity: end_snap.equity,
                });
            }
        }
    }

    // Flush any final partial/closing consolidated bars before end-of-algorithm hook.
    if !consolidators.is_empty() {
        if let Some((last_ts, ref last_sym, last_px, last_is_bar)) = last_event_meta {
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
                        history: Some(&primitives.shared_history),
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
                        last_is_bar,
                        0,
                        last_ts,
                        last_sym,
                        last_px,
                        None,
                        runtime,
                        &indicators,
                        &microstructure,
                        &mut consolidators,
                        &mut schedules,
                        &risk,
                        &mut matcher,
                        &mut algo_scheduler,
                        &mut portfolio,
                        &last_prices,
                        object_store,
                        &primitives.shared_history,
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
    if let Some((last_ts, _, _, _)) = last_event_meta {
        let final_snap = portfolio.snapshot(last_ts);
        let view = RuntimeContextView {
            ts_ns: last_ts,
            is_warming_up: false,
            portfolio: &final_snap,
            indicators: &indicators,
            microstructure: &microstructure,
            last_prices: &last_prices,
            object_store,
            history: Some(&primitives.shared_history),
        };
        if let Ok(end_acts) = runtime.on_end_of_algorithm(&view) {
            for a in end_acts {
                handle_non_order_action(
                    &a,
                    last_ts,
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

    if !is_pooled {
        let _ = runtime.shutdown();
    }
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
    metrics.base_currency = portfolio.base_currency.clone();
    metrics.cash_balances = portfolio.cash_balances.clone();
    let final_metrics_snap = portfolio.snapshot(last_event_meta.map(|m| m.0).unwrap_or(0));
    metrics.stress_margin_req = final_metrics_snap.stress_margin_req;
    metrics.margin_model = final_metrics_snap.margin_model;
    metrics.initial_margin_req = final_metrics_snap.initial_margin_req;
    metrics.maintenance_margin_req = final_metrics_snap.maintenance_margin_req;
    metrics.margin_utilization_pct = final_metrics_snap.margin_utilization_pct;
    metrics.liquidation_distance_pct = final_metrics_snap.liquidation_distance_pct;
    metrics.dividend_receivable = final_metrics_snap.dividend_receivable;
    metrics.short_term_realized_gains = final_metrics_snap.short_term_realized_gains;
    metrics.long_term_realized_gains = final_metrics_snap.long_term_realized_gains;
    metrics.disallowed_wash_sale_loss = final_metrics_snap.disallowed_wash_sale_loss;
    metrics.tax_lot_method = final_metrics_snap.tax_lot_method;
    let g = &final_metrics_snap.portfolio_greeks;
    let has_nonzero_greeks = g.net_delta_dollars.abs() > 1e-6
        || g.net_gamma_1pct_dollars.abs() > 1e-6
        || g.net_vega_1vol_dollars.abs() > 1e-6
        || g.net_theta_daily_dollars.abs() > 1e-6
        || !g.by_underlying.is_empty();
    metrics.portfolio_greeks = if has_nonzero_greeks {
        Some(g.clone())
    } else {
        None
    };
    let denom_events = total_events.max(1) as f64;
    let mut symbol_sectors: HashMap<String, String> = HashMap::new();
    for rec in &dataset_info.fundamentals {
        symbol_sectors
            .entry(rec.symbol.trim().to_uppercase())
            .or_insert_with(|| rec.sector.as_str().to_string());
    }
    let mut symbol_returns: HashMap<String, f64> = HashMap::new();
    for (sym_k, &p0) in &first_prices {
        if let Some(&p1) = last_prices.get(sym_k) {
            if p0 > 1e-12 && p1.is_finite() {
                symbol_returns.insert(sym_k.clone(), (p1 - p0) / p0);
            }
        }
    }
    let symbol_avg_abs_mv: HashMap<String, f64> = symbol_abs_mv_sum
        .into_iter()
        .map(|(k, v)| (k, v / denom_events))
        .collect();
    metrics.equity_attribution = Some(crate::analytics::compute_equity_attribution_with_open(
        &round_trips,
        &final_metrics_snap.positions,
        &symbol_avg_abs_mv,
        &raw_equity,
        exec_cfg.initial_cash,
        metrics.turnover,
        sum_gross_exp_pct / denom_events,
        sum_net_exp_pct / denom_events,
        max_gross_exp_pct,
        &symbol_sectors,
        &symbol_returns,
    ));

    {
        let (_, _, _, p_beta) =
            risk.estimate_portfolio_tail_risk(&final_metrics_snap, &portfolio.symbols);
        metrics.portfolio_beta = p_beta;
    }

    let chart_bars = if !primary_bars.is_empty() {
        downsample_slice(&primary_bars, 1_500)
    } else if let Some(events_slice) = in_memory_events {
        aggregate_ticks_to_bars(events_slice, &primary_symbol, 500)
    } else {
        stream_bar_agg.map(|a| a.finish()).unwrap_or_default()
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
        algo_orders: algo_scheduler.snapshot(),
        ipc_round_trips,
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
    algo_scheduler: &mut crate::exec_algos::ExecAlgoScheduler,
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
                let _ = submit_and_notify(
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
                    algo_scheduler,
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
            StrategyActionKind::SubmitAlgoOrder { spec } if allow_orders => {
                let sym_u = spec.symbol.to_uppercase();
                let rpx = last_prices.get(&sym_u).copied().unwrap_or(cur_px);
                let ba = if spec.symbol.eq_ignore_ascii_case(cur_sym) {
                    bid_ask
                } else {
                    None
                };
                let snap = portfolio.snapshot(ts_ns);
                let hist_guard = shared_history.read();
                let (parent, init_children, warn_opt) = algo_scheduler.submit(
                    spec.clone(),
                    ts_ns,
                    rpx,
                    ba,
                    &snap,
                    risk,
                    &matcher.config,
                    &portfolio.symbols,
                    crate::ibkr::ExecutionVenue::LocalPaper,
                    Some(&hist_guard),
                    &matcher.open_orders,
                );
                drop(hist_guard);
                if let Some(warn) = warn_opt {
                    push_log(logs, ts_ns, "WARN", warn, stream_tx, run_id);
                }
                if parent.status == quantlab_core::ParentAlgoStatus::RiskHalted {
                    push_log(
                        logs,
                        ts_ns,
                        "WARN",
                        format!(
                            "Algo order {} rejected: {}",
                            parent.parent_id,
                            parent.reject_reason.as_deref().unwrap_or("unknown")
                        ),
                        stream_tx,
                        run_id,
                    );
                }
                for child_req in init_children {
                    if let Some(cid) = submit_and_notify(
                        child_req,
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
                        algo_scheduler,
                        portfolio,
                        last_prices,
                        object_store,
                        shared_history,
                        dirty_store_keys,
                        logs,
                        plots,
                        stream_tx,
                        run_id,
                    )? {
                        algo_scheduler.register_child_order(&parent.parent_id, &cid);
                    }
                }
            }
            StrategyActionKind::CancelAlgoOrder { parent_id } => {
                for cid in algo_scheduler.cancel_algo(parent_id, ts_ns) {
                    matcher.cancel_order_tracked(&cid, ts_ns, risk);
                }
            }
            StrategyActionKind::SubmitCombo { combo } if allow_orders => {
                let (orders, _fills, warn_opt) =
                    matcher.submit_combo(combo, ts_ns, last_prices, risk, portfolio);
                if let Some(msg) = warn_opt {
                    push_log(logs, ts_ns, "WARN", msg, stream_tx, run_id);
                }
                if !orders.is_empty() && depth < MAX_EVENT_CHAIN_DEPTH {
                    portfolio.mark_to_market(last_prices);
                    let after_snap = portfolio.snapshot(ts_ns);
                    let mut follow_all = Vec::new();
                    {
                        let view = RuntimeContextView {
                            ts_ns,
                            is_warming_up,
                            portfolio: &after_snap,
                            indicators,
                            microstructure,
                            last_prices,
                            object_store,
                            history: Some(shared_history),
                        };
                        for ord in &orders {
                            if ord.status == quantlab_core::OrderStatus::Filled
                                || ord.status == quantlab_core::OrderStatus::RiskRejected
                            {
                                if let Ok(follow) = runtime.on_order_event(ord, &view) {
                                    follow_all.extend(follow);
                                }
                            }
                        }
                    }
                    if !follow_all.is_empty() {
                        process_actions(
                            follow_all,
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
                            algo_scheduler,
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
                    let _ = submit_and_notify(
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
                        algo_scheduler,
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
                    let _ = submit_and_notify(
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
                        algo_scheduler,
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
                    let _ = submit_and_notify(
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
                        algo_scheduler,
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
            | StrategyActionKind::SubmitAlgoOrder { .. }
            | StrategyActionKind::SubmitCombo { .. }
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
                matcher.cancel_order_tracked(order_id, ts_ns, risk);
            }
            StrategyActionKind::UpdateOrder {
                order_id,
                quantity,
                limit_price,
                stop_price,
            } => {
                matcher.update_order(order_id, *quantity, *limit_price, *stop_price, ts_ns);
            }
            StrategyActionKind::AmendOrder {
                order_id,
                new_limit_price,
                new_quantity,
            } => {
                let existing = matcher
                    .open_orders
                    .iter()
                    .find(|o| o.id == *order_id || o.client_order_id == *order_id)
                    .cloned();
                let mut approved = true;
                if let Some(ref ord) = existing {
                    let eff_qty = new_quantity.unwrap_or(ord.quantity);
                    let eff_px = (*new_limit_price).or(ord.limit_price);
                    let mut check_req = quantlab_core::OrderRequest::simple(
                        ord.symbol.clone(),
                        ord.side,
                        ord.order_type,
                        eff_qty,
                    );
                    check_req.limit_price = eff_px;
                    check_req.post_only = ord.post_only;
                    check_req.time_in_force = ord.time_in_force;
                    let rpx = eff_px
                        .or_else(|| last_prices.get(&ord.symbol).copied())
                        .unwrap_or(cur_px);
                    let other_open: Vec<quantlab_core::Order> = matcher
                        .open_orders
                        .iter()
                        .filter(|o| o.id != ord.id)
                        .cloned()
                        .collect();
                    let snap_now = portfolio.snapshot(ts_ns);
                    let dec = risk.check_order_with_specs_at(
                        &check_req,
                        rpx,
                        &snap_now,
                        &matcher.config,
                        &other_open,
                        &portfolio.symbols,
                        ts_ns,
                    );
                    if !dec.approved {
                        approved = false;
                        push_log(
                            logs,
                            ts_ns,
                            "WARN",
                            format!(
                                "Risk rejected amend {}: {}",
                                order_id,
                                dec.reason.as_deref().unwrap_or("rejected")
                            ),
                            stream_tx,
                            run_id,
                        );
                    }
                }
                if approved {
                    let _ = matcher.amend_order(order_id, *new_limit_price, *new_quantity, ts_ns);
                }
            }
            StrategyActionKind::CancelAll { symbol } => {
                if symbol.is_none() {
                    for cid in algo_scheduler.abort_all(ts_ns, "CancelAll invoked") {
                        matcher.cancel_order_tracked(&cid, ts_ns, risk);
                    }
                }
                matcher.cancel_all_tracked(symbol.as_deref(), ts_ns, risk);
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
    algo_scheduler: &mut crate::exec_algos::ExecAlgoScheduler,
    portfolio: &mut PortfolioAccountant,
    last_prices: &HashMap<String, f64>,
    object_store: &mut HashMap<String, String>,
    shared_history: &SharedHistory,
    dirty_store_keys: &mut BTreeSet<String>,
    logs: &mut Vec<LogEntry>,
    plots: &mut Vec<PlotPoint>,
    stream_tx: Option<&broadcast::Sender<EngineStreamEvent>>,
    run_id: &str,
) -> Result<Option<String>> {
    let mut order_req = order_req;
    let is_smart = order_req
        .venue
        .as_deref()
        .map(|v| v.trim().eq_ignore_ascii_case("SMART"))
        .unwrap_or(false);
    if is_smart && !order_req.symbol.contains('@') {
        let (base_sym, _) = quantlab_core::parse_qualified_symbol(&order_req.symbol);
        let mut candidates: Vec<crate::brokers::multi_venue::SmartVenueCandidate<'_>> = Vec::new();
        let mut synth_ticks: Vec<(String, quantlab_core::Tick)> = Vec::new();
        let mut seen_aliases = std::collections::BTreeSet::new();
        let books = matcher.last_books();
        for key in books.keys().chain(last_prices.keys()) {
            let (kb, ka_opt) = quantlab_core::parse_qualified_symbol(key);
            if kb != base_sym {
                continue;
            }
            if let Some(ka) = ka_opt {
                if seen_aliases.insert(ka.clone()) {
                    let qkey = format!("{base_sym}@{}", ka.to_uppercase());
                    let px = last_prices.get(&qkey).copied().unwrap_or(cur_px);
                    synth_ticks.push((
                        ka,
                        quantlab_core::Tick {
                            symbol: qkey,
                            ts_ns,
                            price: px,
                            size: 0.0,
                            bid: px,
                            ask: px,
                            bid_size: order_req.quantity,
                            ask_size: order_req.quantity,
                        },
                    ));
                }
            }
        }
        for (alias, tick) in &synth_ticks {
            let qkey = &tick.symbol;
            let props = portfolio.symbols.resolve(qkey);
            let fee_bps = props
                .taker_fee_bps
                .or(matcher.config.taker_fee_bps)
                .unwrap_or(matcher.config.fee_bps);
            let maker_bps = props
                .maker_fee_bps
                .or(matcher.config.maker_fee_bps)
                .unwrap_or(matcher.config.fee_bps);
            let ob = books.get(qkey);
            candidates.push(crate::brokers::multi_venue::SmartVenueCandidate {
                alias: alias.clone(),
                taker_fee_bps: fee_bps,
                maker_fee_bps: maker_bps,
                lot_size: props.lot_size,
                min_qty: props.min_order_qty,
                orderbook: ob,
                tick: Some(tick),
            });
        }
        if !candidates.is_empty() {
            let is_passive = order_req.smart_routing_style
                == quantlab_core::SmartRoutingStyle::PassiveMakerFirst;
            let slices = if is_passive {
                crate::brokers::multi_venue::plan_smart_passive_maker_slices(
                    order_req.side,
                    order_req.quantity,
                    order_req.limit_price,
                    &candidates,
                )
            } else {
                crate::brokers::multi_venue::plan_smart_order_slices(
                    order_req.side,
                    order_req.order_type,
                    order_req.quantity,
                    order_req.limit_price,
                    &candidates,
                )
            };
            if !slices.is_empty() {
                let ref_px_parent = last_prices
                    .get(&synth_ticks[0].1.symbol)
                    .copied()
                    .unwrap_or(cur_px);
                let snap_now = portfolio.snapshot(ts_ns);
                let parent_dec = risk.check_order_with_specs_at(
                    &order_req,
                    ref_px_parent,
                    &snap_now,
                    &matcher.config,
                    &matcher.open_orders,
                    &portfolio.symbols,
                    ts_ns,
                );
                if !parent_dec.approved {
                    push_log(
                        logs,
                        ts_ns,
                        "WARN",
                        format!(
                            "Risk rejected SMART {} {}: {}",
                            order_req.symbol,
                            order_req.quantity,
                            parent_dec.reason.as_deref().unwrap_or("rejected")
                        ),
                        stream_tx,
                        run_id,
                    );
                    return Ok(None);
                }
                let mut first_id = None;
                for sl in slices {
                    let mut child = order_req.clone();
                    child.symbol = format!("{base_sym}@{}", sl.alias.to_uppercase());
                    child.venue = Some(sl.alias);
                    child.quantity = sl.quantity;
                    if sl.post_only || is_passive {
                        child.order_type = quantlab_core::OrderType::Limit;
                        child.limit_price = sl.limit_price.or(order_req.limit_price);
                        child.post_only = true;
                    } else if matches!(child.order_type, quantlab_core::OrderType::Limit) {
                        child.limit_price = sl.limit_price;
                    }
                    let cid = submit_and_notify(
                        child,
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
                        algo_scheduler,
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
                    if first_id.is_none() {
                        first_id = cid;
                    }
                }
                return Ok(first_id);
            }
        }
    }
    if !order_req.symbol.contains('@') && !is_smart {
        if let Some(ref v) = order_req.venue {
            let trimmed_v = v.trim();
            if !trimmed_v.is_empty() {
                let qual = format!(
                    "{}@{}",
                    order_req.symbol.trim().to_uppercase(),
                    trimmed_v.to_uppercase()
                );
                if last_prices.contains_key(&qual) {
                    order_req.symbol = qual;
                }
            }
        }
    }
    let ref_px = last_prices
        .get(&order_req.symbol.to_uppercase())
        .copied()
        .unwrap_or(cur_px);
    let ba = if order_req.symbol.eq_ignore_ascii_case(cur_sym) {
        bid_ask
    } else {
        None
    };
    let parent_hint = order_req.parent_algo_id.clone();
    let (ord, fill_opt) =
        matcher.submit_order(order_req, ts_ns, ref_px, ba, is_bar_event, risk, portfolio);
    if let Some(pid) = parent_hint.as_deref() {
        algo_scheduler.register_child_order(pid, &ord.id);
    }
    if let Some(ref fill) = fill_opt {
        algo_scheduler.on_child_fill(
            &ord.id,
            parent_hint.as_deref(),
            fill.quantity,
            fill.price,
            fill.fee,
            ts_ns,
        );
    }
    algo_scheduler.on_child_order_update(&ord, ts_ns);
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
                algo_scheduler,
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
    Ok(Some(ord.id))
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

/// Bounded-memory streaming OHLC bar aggregator for Tick/OrderBook streams.
/// Halves resolution by merging adjacent pairs whenever buffered bars exceed `2 * target_bars`.
struct StreamingTickBarAggregator {
    symbol: String,
    target_bars: usize,
    bars: Vec<Bar>,
    group_size: usize,
    pending_count: usize,
    pending: Option<Bar>,
}

impl StreamingTickBarAggregator {
    fn new(symbol: &str, target_bars: usize) -> Self {
        Self {
            symbol: symbol.to_string(),
            target_bars: target_bars.max(10),
            bars: Vec::with_capacity(target_bars.max(10) * 2),
            group_size: 1,
            pending_count: 0,
            pending: None,
        }
    }

    fn push(&mut self, event: &MarketEvent) {
        let (ts_ns, px, sz) = match event {
            MarketEvent::Tick(t) if t.symbol.eq_ignore_ascii_case(&self.symbol) => {
                (t.ts_ns, t.price, t.size)
            }
            MarketEvent::OrderBook(ob) if ob.symbol.eq_ignore_ascii_case(&self.symbol) => {
                let p = event.last_price();
                if p <= 0.0 {
                    return;
                }
                let top_sz = ob.bids.first().map(|l| l.size).unwrap_or(0.0)
                    + ob.asks.first().map(|l| l.size).unwrap_or(0.0);
                (ob.ts_ns, p, top_sz * 0.5)
            }
            _ => return,
        };
        if let Some(ref mut b) = self.pending {
            if px > b.high {
                b.high = px;
            }
            if px < b.low {
                b.low = px;
            }
            b.close = px;
            b.volume += sz;
        } else {
            self.pending = Some(Bar {
                symbol: self.symbol.clone(),
                ts_ns,
                open: px,
                high: px,
                low: px,
                close: px,
                volume: sz,
            });
        }
        self.pending_count += 1;
        if self.pending_count >= self.group_size {
            if let Some(done) = self.pending.take() {
                self.bars.push(done);
            }
            self.pending_count = 0;
            if self.bars.len() >= self.target_bars * 2 {
                let mut merged = Vec::with_capacity(self.bars.len() / 2 + 1);
                let mut it = std::mem::take(&mut self.bars).into_iter();
                while let Some(a) = it.next() {
                    if let Some(b) = it.next() {
                        merged.push(Bar {
                            symbol: a.symbol,
                            ts_ns: a.ts_ns,
                            open: a.open,
                            high: a.high.max(b.high),
                            low: a.low.min(b.low),
                            close: b.close,
                            volume: a.volume + b.volume,
                        });
                    } else {
                        merged.push(a);
                    }
                }
                self.bars = merged;
                self.group_size = self.group_size.saturating_mul(2);
            }
        }
    }

    fn finish(mut self) -> Vec<Bar> {
        if let Some(last) = self.pending.take() {
            self.bars.push(last);
        }
        self.bars
    }
}
