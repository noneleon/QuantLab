use anyhow::{anyhow, Result};
use quantlab_core::{BacktestMetrics, EquityPoint, ExecutionConfig, MarketEvent, RiskConfig};
use quantlab_data::DatasetInfo;
use quantlab_runtime::StrategyProject;
use rand::seq::SliceRandom;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Instant;
use uuid::Uuid;

pub const MAX_SYNC_OPTIMIZATION_TRIALS: usize = 200;
pub const MAX_ASYNC_OPTIMIZATION_TRIALS: usize = 5_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptimizationProgress {
    pub completed: usize,
    pub total: usize,
    pub best_objective: Option<f64>,
    pub elapsed_ms: f64,
}

use crate::analytics::{compute_metrics, resample_equity_for_returns};
use crate::backtest::{run_backtest, run_backtest_with_pooled_python, BacktestRequest};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimizationMethod {
    Grid,
    Random,
    LatinHypercube,
    BayesianTpe,
    #[serde(alias = "nsga_2", alias = "nsga-ii")]
    Nsga2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WalkForwardMode {
    #[default]
    Single,
    Rolling,
    Anchored,
    CombinatorialPurgedCv,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParamRange {
    pub name: String,
    pub min: f64,
    pub max: f64,
    pub step: f64,
    #[serde(default)]
    pub is_int: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptimizationRequest {
    pub project_id: String,
    pub dataset: String,
    pub method: OptimizationMethod,
    pub param_ranges: Vec<ParamRange>,
    #[serde(default = "default_max_trials")]
    pub max_trials: usize,
    #[serde(default = "default_objective")]
    pub objective: String,
    /// Optional second objective for multi-objective `OptimizationMethod::Nsga2`
    /// (e.g. `"max_drawdown_pct"`, `"turnover"`, `"cvar_99_pct"` — naturally minimized;
    /// defaults to `"max_drawdown_pct"` when `method == Nsga2`).
    #[serde(default)]
    pub secondary_objective: Option<String>,
    #[serde(default)]
    pub walk_forward_split: Option<f64>,
    #[serde(default)]
    pub walk_forward_mode: WalkForwardMode,
    #[serde(default)]
    pub walk_forward_windows: Option<usize>,
    /// Number of sequential groups `N` for `CombinatorialPurgedCv` (default 6).
    #[serde(default)]
    pub cpcv_groups: Option<usize>,
    /// Number of held-out test groups `k` per combination for `CombinatorialPurgedCv` (default 2).
    #[serde(default)]
    pub cpcv_test_groups: Option<usize>,
    /// Bars purged immediately before each test block in `CombinatorialPurgedCv`.
    #[serde(default)]
    pub purge_bars: Option<usize>,
    /// Fraction `[0.0, 0.25]` of total events embargoed immediately after each test block.
    #[serde(default)]
    pub embargo_pct: Option<f64>,
    #[serde(default)]
    pub base_parameters: HashMap<String, Value>,
    #[serde(default)]
    pub execution: ExecutionConfig,
    #[serde(default)]
    pub risk: Option<RiskConfig>,
}

impl Default for OptimizationRequest {
    fn default() -> Self {
        Self {
            project_id: String::new(),
            dataset: String::new(),
            method: OptimizationMethod::Grid,
            param_ranges: Vec::new(),
            max_trials: default_max_trials(),
            objective: default_objective(),
            secondary_objective: None,
            walk_forward_split: None,
            walk_forward_mode: WalkForwardMode::Single,
            walk_forward_windows: None,
            cpcv_groups: None,
            cpcv_test_groups: None,
            purge_bars: None,
            embargo_pct: None,
            base_parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            risk: None,
        }
    }
}

fn default_max_trials() -> usize {
    36
}
fn default_objective() -> String {
    "sharpe_ratio".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptimizationTrial {
    pub trial_index: usize,
    pub parameters: HashMap<String, Value>,
    pub objective_value: f64,
    #[serde(default)]
    pub secondary_objective_value: Option<f64>,
    #[serde(default)]
    pub pareto_rank: Option<usize>,
    #[serde(default)]
    pub crowding_distance: Option<f64>,
    pub total_return_pct: f64,
    pub sharpe_ratio: f64,
    pub sortino_ratio: f64,
    pub max_drawdown_pct: f64,
    pub win_rate_pct: f64,
    pub total_trades: usize,
    pub p99_us: f64,
    pub oos_return_pct: Option<f64>,
    pub oos_sharpe: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalkForwardFold {
    pub fold_index: usize,
    pub is_start_ts: i64,
    pub is_end_ts: i64,
    pub oos_start_ts: i64,
    pub oos_end_ts: i64,
    pub best_parameters: HashMap<String, Value>,
    pub is_sharpe: f64,
    pub oos_sharpe: f64,
    pub oos_return_pct: f64,
    pub oos_max_dd_pct: f64,
    pub efficiency_ratio: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptimizationResult {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub dataset_name: String,
    pub method: OptimizationMethod,
    pub objective: String,
    #[serde(default)]
    pub secondary_objective: Option<String>,
    pub elapsed_ms: f64,
    pub trial_count: usize,
    #[serde(default)]
    pub total_grid_size: usize,
    #[serde(default)]
    pub grid_truncated: bool,
    pub created_at: String,
    pub best_trial: Option<OptimizationTrial>,
    #[serde(default)]
    pub pareto_frontier: Vec<OptimizationTrial>,
    pub trials: Vec<OptimizationTrial>,
    #[serde(default)]
    pub walk_forward_mode: WalkForwardMode,
    #[serde(default)]
    pub walk_forward_folds: Vec<WalkForwardFold>,
    #[serde(default)]
    pub stitched_oos_equity: Vec<EquityPoint>,
    #[serde(default)]
    pub stitched_oos_metrics: Option<BacktestMetrics>,
    /// Deflated Sharpe Ratio [0, 1] adjusted for trial multiplicity, skewness, and kurtosis.
    #[serde(default)]
    pub deflated_sharpe_ratio: f64,
    #[serde(default)]
    pub expected_max_sharpe: f64,
    #[serde(default)]
    pub trial_sharpe_std: f64,
    #[serde(default)]
    pub pbo_estimate: f64,
    #[serde(default)]
    pub cpcv_oos_sharpe_p10: Option<f64>,
    #[serde(default)]
    pub cpcv_oos_sharpe_median: Option<f64>,
    #[serde(default)]
    pub cpcv_oos_sharpe_p90: Option<f64>,
    #[serde(default)]
    pub cpcv_path_count: Option<usize>,
    #[serde(default)]
    pub cpcv_path_sharpes: Vec<f64>,
    #[serde(default)]
    pub used_streaming: bool,
}

fn align_cut_to_ts_boundary(events: &[MarketEvent], raw_cut: usize) -> usize {
    let clamped = raw_cut.clamp(1, events.len().saturating_sub(1));
    let split_ts = events[clamped].ts_ns();
    let mut cut = clamped;
    while cut > 0 && events[cut - 1].ts_ns() == split_ts {
        cut -= 1;
    }
    if cut <= 10 || events.len().saturating_sub(cut) <= 10 {
        cut = clamped;
        while cut < events.len() && events[cut].ts_ns() == split_ts {
            cut += 1;
        }
    }
    cut
}

/// Computes timestamp-aligned IS and OOS slices, carrying a warm-up prefix from the tail of IS
/// into OOS (`oos_warmup_events`) so indicators start warm at the exact OOS boundary without
/// splitting multi-symbol events that share the same timestamp.
fn split_walk_forward_events(
    events: &[MarketEvent],
    split_ratio: f64,
    min_warmup_events: usize,
) -> (&[MarketEvent], Option<(&[MarketEvent], usize)>) {
    let ratio = split_ratio.clamp(0.4, 0.9);
    let raw_cut = ((events.len() as f64) * ratio) as usize;
    if raw_cut <= 10 || events.len().saturating_sub(raw_cut) <= 10 {
        return (events, None);
    }

    let cut = align_cut_to_ts_boundary(events, raw_cut);
    if cut <= 10 || events.len().saturating_sub(cut) <= 10 {
        return (events, None);
    }

    let is_slice = &events[..cut];
    let warmup_n = min_warmup_events.min(cut / 2);
    let oos_start = cut.saturating_sub(warmup_n);
    let actual_warmup = cut - oos_start;
    (is_slice, Some((&events[oos_start..], actual_warmup)))
}

/// Builds multi-window Rolling or Anchored walk-forward `(is_slice, oos_slice_with_warmup, oos_warmup_len)` folds.
fn build_walk_forward_folds(
    events: &[MarketEvent],
    mode: WalkForwardMode,
    windows: usize,
    is_ratio: f64,
    min_warmup_events: usize,
) -> Vec<(&[MarketEvent], &[MarketEvent], usize)> {
    let k = windows.clamp(2, 10);
    let n = events.len();
    if n < (k + 2) * 12 {
        return Vec::new();
    }
    let ratio = is_ratio.clamp(0.4, 0.85);
    let mut folds = Vec::new();

    match mode {
        WalkForwardMode::Single | WalkForwardMode::CombinatorialPurgedCv => return Vec::new(),
        WalkForwardMode::Anchored => {
            let initial_is = align_cut_to_ts_boundary(events, ((n as f64) * ratio * 0.65) as usize);
            let remaining = n.saturating_sub(initial_is);
            let oos_step = (remaining / k).max(12);
            for w in 0..k {
                let is_end = align_cut_to_ts_boundary(events, initial_is + w * oos_step);
                let oos_end_raw = if w + 1 == k {
                    n
                } else {
                    (is_end + oos_step).min(n)
                };
                let oos_end = if oos_end_raw >= n {
                    n
                } else {
                    align_cut_to_ts_boundary(events, oos_end_raw)
                };
                if is_end <= 12 || oos_end.saturating_sub(is_end) <= 10 {
                    continue;
                }
                let warm = min_warmup_events.min(is_end / 2);
                let oos_start = is_end.saturating_sub(warm);
                folds.push((
                    &events[..is_end],
                    &events[oos_start..oos_end],
                    is_end - oos_start,
                ));
            }
        }
        WalkForwardMode::Rolling => {
            let oos_step = (n / (k + 2)).max(12);
            let is_len = ((oos_step as f64) * (ratio / (1.0 - ratio).max(0.15))).round() as usize;
            let is_len = is_len.clamp(24, n / 2);
            for w in 0..k {
                let oos_end_raw = n.saturating_sub((k - 1 - w) * oos_step);
                let oos_end = if oos_end_raw >= n {
                    n
                } else {
                    align_cut_to_ts_boundary(events, oos_end_raw)
                };
                let oos_start_raw = oos_end.saturating_sub(oos_step);
                let is_end = align_cut_to_ts_boundary(events, oos_start_raw);
                let is_start = if is_end > is_len {
                    align_cut_to_ts_boundary(events, is_end - is_len)
                } else {
                    0
                };
                if is_end.saturating_sub(is_start) <= 12 || oos_end.saturating_sub(is_end) <= 10 {
                    continue;
                }
                let warm = min_warmup_events.min((is_end - is_start) / 2);
                let oos_with_warm = is_end.saturating_sub(warm);
                folds.push((
                    &events[is_start..is_end],
                    &events[oos_with_warm..oos_end],
                    is_end - oos_with_warm,
                ));
            }
        }
    }
    folds
}

fn generate_combinations(n: usize, k: usize) -> Vec<Vec<usize>> {
    fn recurse(start: usize, n: usize, k: usize, cur: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
        if cur.len() == k {
            out.push(cur.clone());
            return;
        }
        let rem = k - cur.len();
        for i in start..=(n.saturating_sub(rem)) {
            cur.push(i);
            recurse(i + 1, n, k, cur, out);
            cur.pop();
        }
    }
    let mut out = Vec::new();
    if k == 0 || k >= n {
        return out;
    }
    recurse(0, n, k, &mut Vec::with_capacity(k), &mut out);
    out
}

pub struct CpcvFoldData {
    pub test_group_ids: Vec<usize>,
    pub train_events: Vec<MarketEvent>,
    pub test_events: Vec<MarketEvent>,
}

/// Builds Marcos Lopez de Prado Combinatorial Purged Cross-Validation (`CPCV`) splits
/// over `n_groups` sequential timestamp-aligned blocks with `k_test` held-out groups.
/// Enforces `purge_bars` before each test block and `embargo_pct` after each test block.
/// Returns `(folds, backtest_path_count)` where `backtest_path_count = C(n-1, k-1)`.
pub fn build_cpcv_folds(
    events: &[MarketEvent],
    n_groups: usize,
    k_test: usize,
    purge_bars: usize,
    embargo_pct: f64,
) -> (Vec<CpcvFoldData>, usize) {
    let n = events.len();
    let g = n_groups.clamp(3, 10);
    let k = k_test.clamp(1, g - 1);
    if n < g * 8 {
        return (Vec::new(), 0);
    }
    let embargo_n = ((n as f64) * embargo_pct.clamp(0.0, 0.25)).ceil() as usize;

    // Build contiguous timestamp-aligned group ranges.
    let mut bounds: Vec<(usize, usize)> = Vec::with_capacity(g);
    let mut start = 0usize;
    for gi in 0..g {
        let raw_end = if gi + 1 == g {
            n
        } else {
            align_cut_to_ts_boundary(events, ((gi + 1) * n) / g)
        };
        let end = raw_end.max(start.min(n)).min(n);
        if end > start {
            bounds.push((start, end));
        }
        start = end;
    }
    if bounds.len() < g {
        return (Vec::new(), 0);
    }

    let combos = generate_combinations(g, k);
    let mut folds = Vec::with_capacity(combos.len());
    for combo in combos {
        let mut mask = vec![0u8; n]; // 0 = train, 1 = test, 2 = purged/embargoed
        for &tg in &combo {
            let (ts, te) = bounds[tg];
            for item in &mut mask[ts..te] {
                *item = 1;
            }
            let p_start = ts.saturating_sub(purge_bars);
            for item in &mut mask[p_start..ts] {
                if *item == 0 {
                    *item = 2;
                }
            }
            let e_end = te.saturating_add(embargo_n).min(n);
            for item in &mut mask[te..e_end] {
                if *item == 0 {
                    *item = 2;
                }
            }
        }
        let mut train_events = Vec::new();
        let mut test_events = Vec::new();
        for (idx, ev) in events.iter().enumerate() {
            match mask[idx] {
                0 => train_events.push(ev.clone()),
                1 => test_events.push(ev.clone()),
                _ => {}
            }
        }
        if train_events.len() >= 12 && test_events.len() >= 8 {
            folds.push(CpcvFoldData {
                test_group_ids: combo,
                train_events,
                test_events,
            });
        }
    }
    // Combinatorial path count = C(N - 1, k - 1)
    let paths = generate_combinations(g - 1, k - 1).len().max(1);
    (folds, paths)
}

fn infer_oos_warmup_events(req: &OptimizationRequest, dataset_info: &DatasetInfo) -> usize {
    let sym_count = dataset_info.symbols.len().max(1);
    let mut max_period = 20usize;
    for r in &req.param_ranges {
        let low = r.name.to_lowercase();
        if low.contains("slow")
            || low.contains("period")
            || low.contains("window")
            || low.contains("lookback")
            || low.contains("len")
        {
            max_period = max_period.max((r.max.ceil().max(1.0) as usize).min(500));
        }
    }
    for (k, v) in &req.base_parameters {
        let low = k.to_lowercase();
        if low.contains("slow") || low.contains("period") || low.contains("window") {
            if let Some(n) = v.as_u64() {
                max_period = max_period.max((n as usize).min(500));
            }
        }
    }
    req.execution
        .warmup_bars
        .max(max_period.saturating_mul(sym_count))
}

fn is_minimization_objective(objective: &str) -> bool {
    matches!(
        objective.trim().to_ascii_lowercase().as_str(),
        "max_drawdown_pct"
            | "drawdown"
            | "turnover"
            | "cvar_99_pct"
            | "cvar_95_pct"
            | "var_99_pct"
            | "var_95_pct"
            | "ulcer_index"
            | "annualized_volatility_pct"
            | "volatility"
            | "p99_us"
            | "total_fees"
            | "total_slippage"
            | "order_to_trade_ratio"
    )
}

fn raw_objective_from_metrics(metrics: &BacktestMetrics, p99_us: f64, objective: &str) -> f64 {
    match objective.trim().to_ascii_lowercase().as_str() {
        "total_return_pct" => metrics.total_return_pct,
        "cagr_pct" => metrics.cagr_pct,
        "net_profit" => metrics.net_profit,
        "sortino_ratio" => metrics.sortino_ratio,
        "calmar_ratio" => metrics.calmar_ratio,
        "profit_factor" => metrics.profit_factor,
        "win_rate_pct" => metrics.win_rate_pct,
        "information_ratio" => metrics.information_ratio,
        "max_drawdown_pct" | "drawdown" => metrics.max_drawdown_pct,
        "turnover" => metrics.turnover,
        "cvar_99_pct" => metrics.cvar_99_pct,
        "cvar_95_pct" => metrics.cvar_95_pct,
        "var_99_pct" => metrics.var_99_pct,
        "var_95_pct" => metrics.var_95_pct,
        "ulcer_index" => metrics.ulcer_index,
        "annualized_volatility_pct" | "volatility" => metrics.annualized_volatility_pct,
        "p99_us" => p99_us,
        "total_fees" => metrics.total_fees,
        "total_slippage" => metrics.total_slippage,
        "order_to_trade_ratio" => metrics.order_to_trade_ratio,
        _ => metrics.sharpe_ratio,
    }
}

fn maximize_objective_score(raw_val: f64, objective: &str) -> f64 {
    let clean = if raw_val.is_finite() { raw_val } else { -1e12 };
    if is_minimization_objective(objective) {
        -clean
    } else {
        clean
    }
}

fn effective_secondary_objective(req: &OptimizationRequest) -> Option<String> {
    req.secondary_objective
        .as_ref()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            (req.method == OptimizationMethod::Nsga2).then(|| "max_drawdown_pct".to_string())
        })
}

/// Deb et al. (2002) Fast Non-Dominated Sorting on 2D maximization scores `(f1, f2)`.
/// Returns `(fronts, ranks)` where `fronts[0]` is Rank-1 Pareto optimal indices and `ranks[i]` is 1-indexed.
pub fn fast_non_dominated_sort(scores: &[(f64, f64)]) -> (Vec<Vec<usize>>, Vec<usize>) {
    let n = scores.len();
    if n == 0 {
        return (Vec::new(), Vec::new());
    }
    let dominates = |a: (f64, f64), b: (f64, f64)| -> bool {
        a.0 >= b.0 - 1e-12 && a.1 >= b.1 - 1e-12 && (a.0 > b.0 + 1e-12 || a.1 > b.1 + 1e-12)
    };
    let mut dominated_list: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut dom_count = vec![0usize; n];
    let mut ranks = vec![0usize; n];
    let mut front_0 = Vec::new();

    for p in 0..n {
        for q in 0..n {
            if p == q {
                continue;
            }
            if dominates(scores[p], scores[q]) {
                dominated_list[p].push(q);
            } else if dominates(scores[q], scores[p]) {
                dom_count[p] += 1;
            }
        }
        if dom_count[p] == 0 {
            ranks[p] = 1;
            front_0.push(p);
        }
    }

    let mut fronts = Vec::new();
    let mut cur_front = front_0;
    let mut r = 1usize;
    while !cur_front.is_empty() {
        let mut next_front = Vec::new();
        for &p in &cur_front {
            for &q in &dominated_list[p] {
                dom_count[q] = dom_count[q].saturating_sub(1);
                if dom_count[q] == 0 && ranks[q] == 0 {
                    ranks[q] = r + 1;
                    next_front.push(q);
                }
            }
        }
        fronts.push(cur_front);
        cur_front = next_front;
        r += 1;
    }
    (fronts, ranks)
}

/// Computes NSGA-II crowding distances within each non-dominated front using JSON-safe finite boundary cap `1e9`.
pub fn assign_crowding_distances(scores: &[(f64, f64)], fronts: &[Vec<usize>]) -> Vec<f64> {
    let mut dist = vec![0.0_f64; scores.len()];
    const BOUNDARY_CAP: f64 = 1e9;
    for front in fronts {
        if front.len() <= 2 {
            for &idx in front {
                dist[idx] = BOUNDARY_CAP;
            }
            continue;
        }
        for obj_axis in 0..2 {
            let mut order = front.clone();
            order.sort_by(|&a, &b| {
                let va = if obj_axis == 0 {
                    scores[a].0
                } else {
                    scores[a].1
                };
                let vb = if obj_axis == 0 {
                    scores[b].0
                } else {
                    scores[b].1
                };
                va.total_cmp(&vb)
            });
            let f_min = if obj_axis == 0 {
                scores[*order.first().unwrap()].0
            } else {
                scores[*order.first().unwrap()].1
            };
            let f_max = if obj_axis == 0 {
                scores[*order.last().unwrap()].0
            } else {
                scores[*order.last().unwrap()].1
            };
            dist[*order.first().unwrap()] = BOUNDARY_CAP;
            dist[*order.last().unwrap()] = BOUNDARY_CAP;
            let span = f_max - f_min;
            if span > 1e-12 {
                for k in 1..(order.len() - 1) {
                    if dist[order[k]] >= BOUNDARY_CAP * 0.5 {
                        continue;
                    }
                    let prev_v = if obj_axis == 0 {
                        scores[order[k - 1]].0
                    } else {
                        scores[order[k - 1]].1
                    };
                    let next_v = if obj_axis == 0 {
                        scores[order[k + 1]].0
                    } else {
                        scores[order[k + 1]].1
                    };
                    dist[order[k]] += (next_v - prev_v) / span;
                }
            }
        }
    }
    dist
}

fn annotate_and_extract_pareto(
    evaluated: &mut [TrialEvalRow],
    primary_obj: &str,
    secondary_obj: &str,
) -> Vec<OptimizationTrial> {
    if evaluated.is_empty() {
        return Vec::new();
    }
    let scores: Vec<(f64, f64)> = evaluated
        .iter()
        .map(|(t, _, _, _)| {
            let s1 = maximize_objective_score(t.objective_value, primary_obj);
            let s2 = maximize_objective_score(
                t.secondary_objective_value.unwrap_or(t.max_drawdown_pct),
                secondary_obj,
            );
            (s1, s2)
        })
        .collect();
    let (fronts, ranks) = fast_non_dominated_sort(&scores);
    let crowd = assign_crowding_distances(&scores, &fronts);
    for (i, row) in evaluated.iter_mut().enumerate() {
        row.0.pareto_rank = Some(ranks[i]);
        row.0.crowding_distance = Some(crowd[i]);
    }
    let mut frontier: Vec<OptimizationTrial> = fronts
        .first()
        .map(|f0| f0.iter().map(|&idx| evaluated[idx].0.clone()).collect())
        .unwrap_or_default();
    frontier.sort_by(|a, b| {
        maximize_objective_score(b.objective_value, primary_obj)
            .total_cmp(&maximize_objective_score(a.objective_value, primary_obj))
    });
    // Deduplicate identical objective coordinate pairs caused by quantized integer collisions
    let mut dedup_front: Vec<OptimizationTrial> = Vec::with_capacity(frontier.len());
    for t in frontier {
        let dup = dedup_front.iter().any(|e| {
            (e.objective_value - t.objective_value).abs() <= 1e-11
                && (e.secondary_objective_value.unwrap_or(0.0)
                    - t.secondary_objective_value.unwrap_or(0.0))
                .abs()
                    <= 1e-11
        });
        if !dup {
            dedup_front.push(t);
        }
    }
    dedup_front
}

/// Generates NSGA-II offspring in `[0, 1]^D` using crowded-comparison binary tournament selection,
/// Simulated Binary Crossover (`SBX`, `eta_c = 15`), and Polynomial Mutation (`eta_m = 20`).
fn sample_nsga2_offspring(
    pool_coords: &[Vec<f64>],
    ranks: &[usize],
    crowding: &[f64],
    dims: usize,
    batch_sz: usize,
    seed: u64,
) -> Vec<Vec<f64>> {
    let n = pool_coords.len();
    if n == 0 || dims == 0 || batch_sz == 0 {
        return Vec::new();
    }
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let better = |a: usize, b: usize| -> usize {
        if ranks[a] < ranks[b] {
            a
        } else if ranks[b] < ranks[a] {
            b
        } else if crowding[a] >= crowding[b] {
            a
        } else {
            b
        }
    };
    let eta_c = 15.0_f64;
    let eta_m = 20.0_f64;
    let p_mut = (1.0 / dims.max(1) as f64).max(0.25);
    let mut out = Vec::with_capacity(batch_sz);

    while out.len() < batch_sz {
        let p1 = better(rng.gen_range(0..n), rng.gen_range(0..n));
        let p2 = better(rng.gen_range(0..n), rng.gen_range(0..n));
        let mut c1 = pool_coords[p1].clone();
        let mut c2 = pool_coords[p2].clone();

        if rng.gen::<f64>() < 0.90 {
            for d in 0..dims {
                let x1 = c1[d];
                let x2 = c2[d];
                if (x1 - x2).abs() > 1e-9 && rng.gen::<f64>() < 0.5 {
                    let u: f64 = rng.gen::<f64>().clamp(1e-9, 1.0 - 1e-9);
                    let beta = if u <= 0.5 {
                        (2.0 * u).powf(1.0 / (eta_c + 1.0))
                    } else {
                        (1.0 / (2.0 * (1.0 - u))).powf(1.0 / (eta_c + 1.0))
                    };
                    c1[d] = (0.5 * ((1.0 + beta) * x1 + (1.0 - beta) * x2)).clamp(0.0, 1.0);
                    c2[d] = (0.5 * ((1.0 - beta) * x1 + (1.0 + beta) * x2)).clamp(0.0, 1.0);
                }
            }
        }
        for child in [&mut c1, &mut c2] {
            for x in child.iter_mut().take(dims) {
                if rng.gen::<f64>() < p_mut {
                    let u: f64 = rng.gen::<f64>().clamp(1e-9, 1.0 - 1e-9);
                    let delta_q = if u < 0.5 {
                        (2.0 * u).powf(1.0 / (eta_m + 1.0)) - 1.0
                    } else {
                        1.0 - (2.0 * (1.0 - u)).powf(1.0 / (eta_m + 1.0))
                    };
                    *x = (*x + delta_q).clamp(0.0, 1.0);
                }
            }
        }
        out.push(c1);
        if out.len() < batch_sz {
            out.push(c2);
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn evaluate_combo(
    idx: usize,
    combo: HashMap<String, Value>,
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    is_events: &[MarketEvent],
    oos_plan: Option<(&[MarketEvent], usize)>,
    req: &OptimizationRequest,
    py_pool: Option<&quantlab_runtime::PythonWorkerPool>,
) -> Option<(OptimizationTrial, f64, f64, usize)> {
    let mut params = req.base_parameters.clone();
    for (k, v) in combo {
        params.insert(k, v);
    }
    let bt_req = BacktestRequest {
        run_id: None,
        project_id: project.id.clone(),
        dataset: dataset_info.name.clone(),
        auxiliary_datasets: Vec::new(),
        parameters: params.clone(),
        execution: req.execution.clone(),
        risk: req.risk.clone(),
        benchmark_symbol: None,
    };
    let mut store = HashMap::new();
    let rec = if let Some(pool) = py_pool {
        let mut leased = pool.acquire().ok()?;
        run_backtest_with_pooled_python(
            None,
            project,
            project_dir,
            runtime_dir,
            dataset_info,
            is_events,
            &mut leased,
            &bt_req,
            &mut store,
            None,
        )
        .ok()?
    } else {
        run_backtest(
            None,
            project,
            project_dir,
            runtime_dir,
            dataset_info,
            is_events,
            &bt_req,
            &mut store,
            None,
        )
        .ok()?
    };

    let (oos_ret, oos_sh) = if let Some((oos_slice, oos_warmup)) = oos_plan {
        let mut oos_req = bt_req.clone();
        oos_req.execution.warmup_bars = oos_warmup;
        let mut oos_store = HashMap::new();
        let oos_res = if let Some(pool) = py_pool {
            pool.acquire().and_then(|mut leased| {
                run_backtest_with_pooled_python(
                    None,
                    project,
                    project_dir,
                    runtime_dir,
                    dataset_info,
                    oos_slice,
                    &mut leased,
                    &oos_req,
                    &mut oos_store,
                    None,
                )
            })
        } else {
            run_backtest(
                None,
                project,
                project_dir,
                runtime_dir,
                dataset_info,
                oos_slice,
                &oos_req,
                &mut oos_store,
                None,
            )
        };
        match oos_res {
            Ok(r) => (
                Some(r.metrics.total_return_pct),
                Some(r.metrics.sharpe_ratio),
            ),
            Err(_) => (None, None),
        }
    } else {
        (None, None)
    };

    let obj = raw_objective_from_metrics(&rec.metrics, rec.latency.p99_us, &req.objective);
    let sec_obj = effective_secondary_objective(req)
        .map(|s| raw_objective_from_metrics(&rec.metrics, rec.latency.p99_us, &s));
    let (sampled, _) = resample_equity_for_returns(&rec.equity_curve);
    let t_len = sampled.len().max(2);
    let trial = OptimizationTrial {
        trial_index: idx,
        parameters: params,
        objective_value: obj,
        secondary_objective_value: sec_obj,
        pareto_rank: None,
        crowding_distance: None,
        total_return_pct: rec.metrics.total_return_pct,
        sharpe_ratio: rec.metrics.sharpe_ratio,
        sortino_ratio: rec.metrics.sortino_ratio,
        max_drawdown_pct: rec.metrics.max_drawdown_pct,
        win_rate_pct: rec.metrics.win_rate_pct,
        total_trades: rec.metrics.total_trades,
        p99_us: rec.latency.p99_us,
        oos_return_pct: oos_ret,
        oos_sharpe: oos_sh,
    };
    Some((trial, rec.metrics.skewness, rec.metrics.kurtosis, t_len))
}

fn encode_norm_value(val: f64, r: &ParamRange) -> Value {
    let lo = r.min.min(r.max);
    let hi = r.min.max(r.max);
    let raw = lo + val.clamp(0.0, 1.0) * (hi - lo);
    if r.is_int {
        Value::from(raw.round() as i64)
    } else {
        Value::from((raw * 10_000.0).round() / 10_000.0)
    }
}

fn decode_to_norm(v: &Value, r: &ParamRange) -> f64 {
    let lo = r.min.min(r.max);
    let hi = r.min.max(r.max);
    let span = (hi - lo).max(1e-12);
    let num = v.as_f64().unwrap_or(lo);
    ((num - lo) / span).clamp(0.0, 1.0)
}

fn build_latin_hypercube_points(dims: usize, n: usize, seed: u64) -> Vec<Vec<f64>> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let count = n.max(1);
    let mut per_dim: Vec<Vec<f64>> = Vec::with_capacity(dims);
    for _ in 0..dims {
        let mut bins: Vec<usize> = (0..count).collect();
        bins.shuffle(&mut rng);
        let col = bins
            .into_iter()
            .map(|b| (b as f64 + rng.gen::<f64>()) / count as f64)
            .collect();
        per_dim.push(col);
    }
    (0..count)
        .map(|i| per_dim.iter().map(|c| c[i]).collect())
        .collect()
}

/// Evaluates a univariate Gaussian Parzen kernel density at `x` over `samples` with bandwidth `bw`.
fn gaussian_kde_pdf(x: f64, samples: &[f64], bw: f64) -> f64 {
    if samples.is_empty() {
        return 1.0;
    }
    let h = bw.clamp(0.05, 0.40);
    let norm = 1.0 / (h * (2.0 * std::f64::consts::PI).sqrt() * samples.len() as f64);
    let sum: f64 = samples
        .iter()
        .map(|s| {
            let z = (x - *s) / h;
            (-0.5 * z * z).exp()
        })
        .sum();
    (sum * norm).max(1e-12)
}

fn sample_tpe_batch(
    observed: &[(Vec<f64>, f64)],
    dims: usize,
    batch_size: usize,
    seed: u64,
) -> Vec<Vec<f64>> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut sorted = observed.to_vec();
    sorted.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    let n_good = ((sorted.len() as f64) * 0.25).ceil().max(2.0) as usize;
    let n_good = n_good.min(sorted.len().saturating_sub(1).max(1));
    let good = &sorted[..n_good];
    let bad = &sorted[n_good..];

    let mut out = Vec::with_capacity(batch_size);
    let n_candidates = 64usize;

    for _ in 0..batch_size {
        let mut best_x = vec![0.5; dims];
        let mut best_ei = f64::NEG_INFINITY;

        for _ in 0..n_candidates {
            let mut x = Vec::with_capacity(dims);
            let mut log_ratio = 0.0;
            for d in 0..dims {
                let good_d: Vec<f64> = good.iter().map(|(v, _)| v[d]).collect();
                let bad_d: Vec<f64> = bad.iter().map(|(v, _)| v[d]).collect();
                let std_g = sample_std(&good_d).max(0.08);
                let bw_g = (1.06 * std_g * (good_d.len() as f64).powf(-0.2)).clamp(0.05, 0.35);
                let std_b = sample_std(&bad_d).max(0.10);
                let bw_b =
                    (1.06 * std_b * (bad_d.len().max(1) as f64).powf(-0.2)).clamp(0.06, 0.40);

                // Sample around a randomly selected elite point with Gaussian perturbation
                let anchor = good_d[rng.gen_range(0..good_d.len())];
                let z = sample_standard_normal(&mut rng);
                let cand = (anchor + z * bw_g).clamp(0.0, 1.0);
                let lx = gaussian_kde_pdf(cand, &good_d, bw_g);
                let gx = gaussian_kde_pdf(cand, &bad_d, bw_b);
                log_ratio += (lx / gx).ln();
                x.push(cand);
            }
            if log_ratio > best_ei {
                best_ei = log_ratio;
                best_x = x;
            }
        }
        out.push(best_x);
    }
    out
}

fn sample_std(vals: &[f64]) -> f64 {
    if vals.len() < 2 {
        return 0.15;
    }
    let m = vals.iter().sum::<f64>() / vals.len() as f64;
    let var = vals.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (vals.len() - 1) as f64;
    var.sqrt()
}

fn sample_standard_normal(rng: &mut ChaCha8Rng) -> f64 {
    let u1 = rng.gen::<f64>().clamp(1e-12, 1.0 - 1e-12);
    let u2 = rng.gen::<f64>();
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
}

/// Standard normal CDF approximation (Abramowitz & Stegun 7.1.26, error < 7.5e-8).
pub fn normal_cdf(x: f64) -> f64 {
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let z = x.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + 0.3275911 * z);
    let a1 = 0.254829592;
    let a2 = -0.284496736;
    let a3 = 1.421413741;
    let a4 = -1.453152027;
    let a5 = 1.061405429;
    let erf = 1.0 - (((((a5 * t + a4) * t) + a3) * t + a2) * t + a1) * t * (-z * z).exp();
    0.5 * (1.0 + sign * erf)
}

/// Inverse standard normal CDF (Acklam rational approximation).
pub fn normal_inv_cdf(p: f64) -> f64 {
    let p = p.clamp(1e-12, 1.0 - 1e-12);
    let a = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_69e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239,
    ];
    let b = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    let c = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_758_277_161_838,
        -2.549_732_539_343_734,
        4.374_664_141_464_968,
        2.938_163_982_698_783,
    ];
    let d = [
        7.784_695_709_041_462e-3,
        3.224_671_290_700_398e-1,
        2.445_134_137_142_996,
        3.754_408_661_907_416,
    ];
    let p_low = 0.02425;
    let p_high = 1.0 - p_low;
    if p < p_low {
        let q = (-2.0 * p.ln()).sqrt();
        (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
            / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0)
    } else if p <= p_high {
        let q = p - 0.5;
        let r = q * q;
        (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q
            / (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0)
    } else {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
            / ((((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0)
    }
}

/// Computes Bailey & López de Prado (2014) Deflated Sharpe Ratio `(dsr, expected_max_sr, trial_sr_std)`.
/// Inputs `best_sr` and `all_trial_srs` are annualized Sharpe ratios and are internally scaled to
/// per-observation Sharpe ratios (`sr / sqrt(252)`) before applying the `sqrt(T - 1)` test statistic
/// so `sqrt(T)` is never double-counted.
pub fn compute_deflated_sharpe_ratio(
    best_sr: f64,
    all_trial_srs: &[f64],
    sample_len: usize,
    skewness: f64,
    excess_kurtosis: f64,
) -> (f64, f64, f64) {
    let n_trials = all_trial_srs.len().max(1);
    let sr_std_ann = sample_std(all_trial_srs);
    #[allow(clippy::approx_constant)]
    let gamma = 0.577_215_664_9_f64;
    let sr_0_ann = if n_trials <= 1 {
        0.0
    } else {
        let nf = n_trials as f64;
        let e = std::f64::consts::E;
        sr_std_ann
            * ((1.0 - gamma) * normal_inv_cdf(1.0 - 1.0 / nf)
                + gamma * normal_inv_cdf(1.0 - 1.0 / (nf * e)))
    };
    let ann_scale = 252.0_f64.sqrt();
    let best_per_obs = best_sr / ann_scale;
    let sr_0_per_obs = sr_0_ann / ann_scale;
    let t = (sample_len.max(3) - 1) as f64;
    // Standard kurtosis = excess_kurtosis + 3.0
    let kurt = (excess_kurtosis + 3.0).max(1.0);
    let denom_sq = (1.0 - skewness * best_per_obs
        + ((kurt - 1.0) / 4.0) * best_per_obs * best_per_obs)
        .max(1e-6);
    let z = ((best_per_obs - sr_0_per_obs) * t.sqrt()) / denom_sq.sqrt();
    (normal_cdf(z), sr_0_ann, sr_std_ann)
}

struct TrialControl<'a> {
    max_trials_cap: usize,
    cancel_flag: Option<&'a AtomicBool>,
    progress_cb: Option<&'a (dyn Fn(OptimizationProgress) + Send + Sync)>,
    completed: &'a AtomicUsize,
    total_units: usize,
    best_obj: &'a Mutex<Option<f64>>,
    started: Instant,
    py_pool: Option<&'a quantlab_runtime::PythonWorkerPool>,
}

impl<'a> TrialControl<'a> {
    fn is_cancelled(&self) -> bool {
        self.cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed))
    }

    fn record_trial(&self, obj_val: f64) {
        let done = self.completed.fetch_add(1, Ordering::Relaxed) + 1;
        let best_now = {
            let mut guard = self.best_obj.lock().unwrap_or_else(|e| e.into_inner());
            if obj_val.is_finite() {
                match *guard {
                    Some(cur) if cur >= obj_val => {}
                    _ => *guard = Some(obj_val),
                }
            }
            *guard
        };
        if let Some(cb) = self.progress_cb {
            cb(OptimizationProgress {
                completed: done.min(self.total_units.max(done)),
                total: self.total_units.max(done),
                best_objective: best_now,
                elapsed_ms: self.started.elapsed().as_secs_f64() * 1000.0,
            });
        }
    }
}

type TrialEvalRow = (OptimizationTrial, f64, f64, usize);
type TrialPassOutput = (Vec<TrialEvalRow>, usize, bool);

#[allow(clippy::too_many_arguments)]
fn run_single_pass_trials(
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    is_events: &[MarketEvent],
    oos_plan: Option<(&[MarketEvent], usize)>,
    req: &OptimizationRequest,
    ctrl: &TrialControl<'_>,
) -> TrialPassOutput {
    let limit = req.max_trials.clamp(1, ctrl.max_trials_cap.max(1));
    if req.method == OptimizationMethod::BayesianTpe {
        let dims = req.param_ranges.len();
        let init_n = (limit / 3).max(6).min(limit);
        let init_pts = build_latin_hypercube_points(dims, init_n, 2026);
        let mut results: Vec<(OptimizationTrial, f64, f64, usize)> = Vec::with_capacity(limit);
        let mut observed: Vec<(Vec<f64>, f64)> = Vec::with_capacity(limit);

        let init_combos: Vec<(usize, HashMap<String, Value>)> = init_pts
            .iter()
            .enumerate()
            .map(|(i, pt)| {
                let m = req
                    .param_ranges
                    .iter()
                    .enumerate()
                    .map(|(d, r)| (r.name.clone(), encode_norm_value(pt[d], r)))
                    .collect();
                (i, m)
            })
            .collect();
        let batch_res: Vec<_> = init_combos
            .into_par_iter()
            .filter_map(|(idx, combo)| {
                if ctrl.is_cancelled() {
                    return None;
                }
                let out = evaluate_combo(
                    idx,
                    combo,
                    project,
                    project_dir,
                    runtime_dir,
                    dataset_info,
                    is_events,
                    oos_plan,
                    req,
                    ctrl.py_pool,
                );
                if let Some(ref item) = out {
                    ctrl.record_trial(item.0.objective_value);
                }
                out
            })
            .collect();
        for item in batch_res {
            let norm_x: Vec<f64> = req
                .param_ranges
                .iter()
                .map(|r| {
                    item.0
                        .parameters
                        .get(&r.name)
                        .map(|v| decode_to_norm(v, r))
                        .unwrap_or(0.5)
                })
                .collect();
            observed.push((norm_x, item.0.objective_value));
            results.push(item);
        }

        let mut round = 0usize;
        while results.len() < limit && !observed.is_empty() && !ctrl.is_cancelled() {
            round += 1;
            let remain = limit - results.len();
            let batch_sz = remain.min(6);
            let next_pts = sample_tpe_batch(&observed, dims, batch_sz, 7000 + round as u64);
            let start_idx = results.len();
            let combos: Vec<(usize, HashMap<String, Value>)> = next_pts
                .into_iter()
                .enumerate()
                .map(|(i, pt)| {
                    let m = req
                        .param_ranges
                        .iter()
                        .enumerate()
                        .map(|(d, r)| (r.name.clone(), encode_norm_value(pt[d], r)))
                        .collect();
                    (start_idx + i, m)
                })
                .collect();
            let round_res: Vec<_> = combos
                .into_par_iter()
                .filter_map(|(idx, combo)| {
                    if ctrl.is_cancelled() {
                        return None;
                    }
                    let out = evaluate_combo(
                        idx,
                        combo,
                        project,
                        project_dir,
                        runtime_dir,
                        dataset_info,
                        is_events,
                        oos_plan,
                        req,
                        ctrl.py_pool,
                    );
                    if let Some(ref item) = out {
                        ctrl.record_trial(item.0.objective_value);
                    }
                    out
                })
                .collect();
            if round_res.is_empty() {
                break;
            }
            for item in round_res {
                let norm_x: Vec<f64> = req
                    .param_ranges
                    .iter()
                    .map(|r| {
                        item.0
                            .parameters
                            .get(&r.name)
                            .map(|v| decode_to_norm(v, r))
                            .unwrap_or(0.5)
                    })
                    .collect();
                observed.push((norm_x, item.0.objective_value));
                results.push(item);
            }
        }
        return (results, limit, false);
    }

    if req.method == OptimizationMethod::Nsga2 {
        let dims = req.param_ranges.len();
        let sec_name =
            effective_secondary_objective(req).unwrap_or_else(|| "max_drawdown_pct".to_string());
        let pop_size = if limit <= 12 {
            limit
        } else {
            (limit / 3).clamp(8, 32).min(limit)
        };
        let init_pts = build_latin_hypercube_points(dims, pop_size, 3600);
        let mut results: Vec<TrialEvalRow> = Vec::with_capacity(limit);

        let init_combos: Vec<(usize, HashMap<String, Value>)> = init_pts
            .iter()
            .enumerate()
            .map(|(i, pt)| {
                let m = req
                    .param_ranges
                    .iter()
                    .enumerate()
                    .map(|(d, r)| (r.name.clone(), encode_norm_value(pt[d], r)))
                    .collect();
                (i, m)
            })
            .collect();
        let batch_res: Vec<_> = init_combos
            .into_par_iter()
            .filter_map(|(idx, combo)| {
                if ctrl.is_cancelled() {
                    return None;
                }
                let out = evaluate_combo(
                    idx,
                    combo,
                    project,
                    project_dir,
                    runtime_dir,
                    dataset_info,
                    is_events,
                    oos_plan,
                    req,
                    ctrl.py_pool,
                );
                if let Some(ref item) = out {
                    ctrl.record_trial(item.0.objective_value);
                }
                out
            })
            .collect();
        results.extend(batch_res);

        let mut generation = 0usize;
        while results.len() < limit && !results.is_empty() && !ctrl.is_cancelled() {
            generation += 1;
            let remain = limit - results.len();
            let batch_sz = remain.min(pop_size);

            // Rank current archive via fast non-dominated sort + crowding distance, then select elitist parent pool P_g.
            let scores: Vec<(f64, f64)> = results
                .iter()
                .map(|(t, _, _, _)| {
                    (
                        maximize_objective_score(t.objective_value, &req.objective),
                        maximize_objective_score(
                            t.secondary_objective_value.unwrap_or(t.max_drawdown_pct),
                            &sec_name,
                        ),
                    )
                })
                .collect();
            let (fronts, ranks) = fast_non_dominated_sort(&scores);
            let crowd = assign_crowding_distances(&scores, &fronts);
            let mut order: Vec<usize> = (0..results.len()).collect();
            order.sort_by(|&a, &b| {
                ranks[a]
                    .cmp(&ranks[b])
                    .then_with(|| crowd[b].total_cmp(&crowd[a]))
            });
            let parent_n = pop_size.min(order.len());
            let mut pool_coords = Vec::with_capacity(parent_n);
            let mut pool_ranks = Vec::with_capacity(parent_n);
            let mut pool_crowd = Vec::with_capacity(parent_n);
            for &idx in order.iter().take(parent_n) {
                let norm_x: Vec<f64> = req
                    .param_ranges
                    .iter()
                    .map(|r| {
                        results[idx]
                            .0
                            .parameters
                            .get(&r.name)
                            .map(|v| decode_to_norm(v, r))
                            .unwrap_or(0.5)
                    })
                    .collect();
                pool_coords.push(norm_x);
                pool_ranks.push(ranks[idx]);
                pool_crowd.push(crowd[idx]);
            }

            let next_pts = sample_nsga2_offspring(
                &pool_coords,
                &pool_ranks,
                &pool_crowd,
                dims,
                batch_sz,
                9100 + generation as u64,
            );
            let start_idx = results.len();
            let combos: Vec<(usize, HashMap<String, Value>)> = next_pts
                .into_iter()
                .enumerate()
                .map(|(i, pt)| {
                    let m = req
                        .param_ranges
                        .iter()
                        .enumerate()
                        .map(|(d, r)| (r.name.clone(), encode_norm_value(pt[d], r)))
                        .collect();
                    (start_idx + i, m)
                })
                .collect();
            let gen_res: Vec<_> = combos
                .into_par_iter()
                .filter_map(|(idx, combo)| {
                    if ctrl.is_cancelled() {
                        return None;
                    }
                    let out = evaluate_combo(
                        idx,
                        combo,
                        project,
                        project_dir,
                        runtime_dir,
                        dataset_info,
                        is_events,
                        oos_plan,
                        req,
                        ctrl.py_pool,
                    );
                    if let Some(ref item) = out {
                        ctrl.record_trial(item.0.objective_value);
                    }
                    out
                })
                .collect();
            if gen_res.is_empty() {
                break;
            }
            results.extend(gen_res);
        }
        return (results, limit, false);
    }

    let (combos, total_grid_size) = build_parameter_grid(req, ctrl.max_trials_cap);
    let grid_truncated = total_grid_size > combos.len();
    let results: Vec<_> = combos
        .into_par_iter()
        .enumerate()
        .filter_map(|(idx, combo)| {
            if ctrl.is_cancelled() {
                return None;
            }
            let out = evaluate_combo(
                idx,
                combo,
                project,
                project_dir,
                runtime_dir,
                dataset_info,
                is_events,
                oos_plan,
                req,
                ctrl.py_pool,
            );
            if let Some(ref item) = out {
                ctrl.record_trial(item.0.objective_value);
            }
            out
        })
        .collect();
    (results, total_grid_size, grid_truncated)
}

pub fn run_optimization(
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    events: &[MarketEvent],
    req: &OptimizationRequest,
) -> Result<OptimizationResult> {
    run_optimization_with_control(
        project,
        project_dir,
        runtime_dir,
        dataset_info,
        events,
        req,
        MAX_SYNC_OPTIMIZATION_TRIALS,
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_optimization_with_control(
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    events: &[MarketEvent],
    req: &OptimizationRequest,
    max_trials_cap: usize,
    cancel_flag: Option<&AtomicBool>,
    progress_cb: Option<&(dyn Fn(OptimizationProgress) + Send + Sync)>,
) -> Result<OptimizationResult> {
    if req.param_ranges.is_empty() {
        return Err(anyhow!("Provide at least one parameter range to optimize"));
    }
    let started = Instant::now();
    let eff_cap = max_trials_cap.clamp(1, MAX_ASYNC_OPTIMIZATION_TRIALS);
    let warmup_hint = infer_oos_warmup_events(req, dataset_info);

    let (is_events, oos_plan) = if req.walk_forward_mode == WalkForwardMode::Single {
        if let Some(split) = req.walk_forward_split {
            split_walk_forward_events(events, split, warmup_hint)
        } else {
            (events, None)
        }
    } else {
        (events, None)
    };

    let planned_main = if matches!(
        req.method,
        OptimizationMethod::BayesianTpe | OptimizationMethod::Nsga2
    ) {
        req.max_trials.clamp(1, eff_cap)
    } else {
        build_parameter_grid(req, eff_cap).0.len().max(1)
    };
    let folds_planned = match req.walk_forward_mode {
        WalkForwardMode::Rolling | WalkForwardMode::Anchored => {
            let fold_count = req.walk_forward_windows.unwrap_or(4);
            let split_ratio = req.walk_forward_split.unwrap_or(0.7);
            build_walk_forward_folds(
                events,
                req.walk_forward_mode,
                fold_count,
                split_ratio,
                warmup_hint,
            )
        }
        _ => Vec::new(),
    };
    let (cpcv_folds_planned, cpcv_path_count_opt) =
        if req.walk_forward_mode == WalkForwardMode::CombinatorialPurgedCv {
            let g = req.cpcv_groups.unwrap_or(6);
            let k = req.cpcv_test_groups.unwrap_or(2);
            let purge = req.purge_bars.unwrap_or(0);
            let embargo = req.embargo_pct.unwrap_or(0.01);
            let (f, p) = build_cpcv_folds(events, g, k, purge, embargo);
            (f, Some(p))
        } else {
            (Vec::new(), None)
        };
    let fold_trial_budget = req.max_trials.clamp(1, eff_cap).min(24);
    let total_units =
        planned_main + (folds_planned.len() + cpcv_folds_planned.len()) * fold_trial_budget;

    let py_pool: Option<quantlab_runtime::PythonWorkerPool> =
        if project.manifest.language == quantlab_core::StrategyLanguage::Python {
            Some(
                quantlab_runtime::PythonWorkerPool::new(
                    project_dir.to_path_buf(),
                    project.manifest.entry_file.clone(),
                    runtime_dir.to_path_buf(),
                    rayon::current_num_threads().max(1),
                )
                .with_wire_format(req.execution.ipc_wire_format),
            )
        } else {
            None
        };

    let completed = AtomicUsize::new(0);
    let best_obj = Mutex::new(None);
    let ctrl = TrialControl {
        max_trials_cap: eff_cap,
        cancel_flag,
        progress_cb,
        completed: &completed,
        total_units,
        best_obj: &best_obj,
        started,
        py_pool: py_pool.as_ref(),
    };

    if let Some(cb) = progress_cb {
        cb(OptimizationProgress {
            completed: 0,
            total: total_units,
            best_objective: None,
            elapsed_ms: 0.0,
        });
    }
    if ctrl.is_cancelled() {
        return Err(anyhow!("Optimization cancelled"));
    }

    let (mut evaluated, total_grid_size, grid_truncated) = run_single_pass_trials(
        project,
        project_dir,
        runtime_dir,
        dataset_info,
        is_events,
        oos_plan,
        req,
        &ctrl,
    );
    if ctrl.is_cancelled() {
        return Err(anyhow!("Optimization cancelled"));
    }
    if evaluated.is_empty() {
        return Err(anyhow!("No valid optimization trials completed"));
    }

    let eff_sec_obj = effective_secondary_objective(req);
    let pareto_frontier = if let Some(ref sec_name) = eff_sec_obj {
        annotate_and_extract_pareto(&mut evaluated, &req.objective, sec_name)
    } else {
        Vec::new()
    };

    if req.method == OptimizationMethod::Nsga2 {
        evaluated.sort_by(|a, b| {
            a.0.pareto_rank
                .unwrap_or(usize::MAX)
                .cmp(&b.0.pareto_rank.unwrap_or(usize::MAX))
                .then_with(|| {
                    maximize_objective_score(b.0.objective_value, &req.objective).total_cmp(
                        &maximize_objective_score(a.0.objective_value, &req.objective),
                    )
                })
        });
    } else {
        evaluated.sort_by(|a, b| {
            maximize_objective_score(b.0.objective_value, &req.objective).total_cmp(
                &maximize_objective_score(a.0.objective_value, &req.objective),
            )
        });
    }

    let all_srs: Vec<f64> = evaluated
        .iter()
        .map(|(t, _, _, _)| t.sharpe_ratio)
        .collect();
    let (best_sr, best_skew, best_kurt, best_t_len) = {
        let top = &evaluated[0];
        (top.0.sharpe_ratio, top.1, top.2, top.3)
    };
    let (dsr, expected_max_sr, sr_std) =
        compute_deflated_sharpe_ratio(best_sr, &all_srs, best_t_len, best_skew, best_kurt);

    let trials: Vec<OptimizationTrial> = evaluated.into_iter().map(|(t, _, _, _)| t).collect();
    let best_trial = if req.method == OptimizationMethod::Nsga2 && !pareto_frontier.is_empty() {
        pareto_frontier.first().cloned()
    } else {
        trials.first().cloned()
    };

    // Multi-window Rolling / Anchored Walk-Forward Matrix + stitched composite OOS equity curve
    let mut walk_forward_folds = Vec::new();
    let mut stitched_oos_equity: Vec<EquityPoint> = Vec::new();
    let mut stitched_oos_metrics: Option<BacktestMetrics> = None;
    let mut pbo_estimate = 0.0;

    let mut cpcv_oos_sharpe_p10: Option<f64> = None;
    let mut cpcv_oos_sharpe_median: Option<f64> = None;
    let mut cpcv_oos_sharpe_p90: Option<f64> = None;
    let mut cpcv_path_sharpes: Vec<f64> = Vec::new();

    if req.walk_forward_mode == WalkForwardMode::CombinatorialPurgedCv
        && !cpcv_folds_planned.is_empty()
    {
        let mut fold_req = req.clone();
        fold_req.walk_forward_mode = WalkForwardMode::Single;
        fold_req.walk_forward_split = None;
        fold_req.max_trials = fold_trial_budget;

        let mut underperform_zero = 0usize;
        for (fi, fold) in cpcv_folds_planned.iter().enumerate() {
            if ctrl.is_cancelled() {
                return Err(anyhow!("Optimization cancelled"));
            }
            let (mut f_res, _, _) = run_single_pass_trials(
                project,
                project_dir,
                runtime_dir,
                dataset_info,
                &fold.train_events,
                None,
                &fold_req,
                &ctrl,
            );
            if ctrl.is_cancelled() {
                return Err(anyhow!("Optimization cancelled"));
            }
            if f_res.is_empty() {
                continue;
            }
            f_res.sort_by(|a, b| {
                b.0.objective_value
                    .partial_cmp(&a.0.objective_value)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            let winner = f_res.remove(0).0;
            let oos_req = BacktestRequest {
                run_id: None,
                project_id: project.id.clone(),
                dataset: dataset_info.name.clone(),
                parameters: winner.parameters.clone(),
                execution: req.execution.clone(),
                risk: req.risk.clone(),
                benchmark_symbol: None,
                auxiliary_datasets: Vec::new(),
            };
            let mut oos_store = HashMap::new();
            let oos_res = if let Some(pool) = py_pool.as_ref() {
                pool.acquire().and_then(|mut leased| {
                    run_backtest_with_pooled_python(
                        None,
                        project,
                        project_dir,
                        runtime_dir,
                        dataset_info,
                        &fold.test_events,
                        &mut leased,
                        &oos_req,
                        &mut oos_store,
                        None,
                    )
                })
            } else {
                run_backtest(
                    None,
                    project,
                    project_dir,
                    runtime_dir,
                    dataset_info,
                    &fold.test_events,
                    &oos_req,
                    &mut oos_store,
                    None,
                )
            };
            if let Ok(oos_rec) = oos_res {
                let oos_sr = oos_rec.metrics.sharpe_ratio;
                cpcv_path_sharpes.push(oos_sr);
                let eff = if winner.sharpe_ratio.abs() > 1e-6 {
                    oos_sr / winner.sharpe_ratio
                } else {
                    0.0
                };
                walk_forward_folds.push(WalkForwardFold {
                    fold_index: fi + 1,
                    is_start_ts: fold.train_events.first().map(|e| e.ts_ns()).unwrap_or(0),
                    is_end_ts: fold.train_events.last().map(|e| e.ts_ns()).unwrap_or(0),
                    oos_start_ts: fold.test_events.first().map(|e| e.ts_ns()).unwrap_or(0),
                    oos_end_ts: fold.test_events.last().map(|e| e.ts_ns()).unwrap_or(0),
                    best_parameters: winner.parameters,
                    is_sharpe: winner.sharpe_ratio,
                    oos_sharpe: oos_sr,
                    oos_return_pct: oos_rec.metrics.total_return_pct,
                    oos_max_dd_pct: oos_rec.metrics.max_drawdown_pct,
                    efficiency_ratio: eff,
                });
            }
        }
        if !cpcv_path_sharpes.is_empty() {
            let mut sorted = cpcv_path_sharpes.clone();
            sorted.sort_by(f64::total_cmp);
            let pct_at = |p: f64| -> f64 {
                let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
                sorted[idx.min(sorted.len() - 1)]
            };
            cpcv_oos_sharpe_p10 = Some(pct_at(0.10));
            cpcv_oos_sharpe_median = Some(pct_at(0.50));
            cpcv_oos_sharpe_p90 = Some(pct_at(0.90));
            for &s in &sorted {
                if s <= 0.0 {
                    underperform_zero += 1;
                }
            }
            pbo_estimate = underperform_zero as f64 / sorted.len() as f64;
        }
    } else if matches!(
        req.walk_forward_mode,
        WalkForwardMode::Rolling | WalkForwardMode::Anchored
    ) {
        let mut fold_req = req.clone();
        fold_req.walk_forward_mode = WalkForwardMode::Single;
        fold_req.walk_forward_split = None;
        fold_req.max_trials = fold_trial_budget;

        let mut chain_capital = req.execution.initial_cash.max(1.0);
        let mut peak = chain_capital;
        let mut negative_oos_folds = 0usize;

        for (fi, (f_is, f_oos, f_warm)) in folds_planned.iter().enumerate() {
            if ctrl.is_cancelled() {
                return Err(anyhow!("Optimization cancelled"));
            }
            let (mut f_res, _, _) = run_single_pass_trials(
                project,
                project_dir,
                runtime_dir,
                dataset_info,
                f_is,
                None,
                &fold_req,
                &ctrl,
            );
            if ctrl.is_cancelled() {
                return Err(anyhow!("Optimization cancelled"));
            }
            if f_res.is_empty() {
                continue;
            }
            f_res.sort_by(|a, b| {
                b.0.objective_value
                    .partial_cmp(&a.0.objective_value)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            let winner = f_res.remove(0).0;
            let mut oos_exec = req.execution.clone();
            oos_exec.warmup_bars = *f_warm;
            let oos_bt_req = BacktestRequest {
                run_id: None,
                project_id: project.id.clone(),
                dataset: dataset_info.name.clone(),
                auxiliary_datasets: Vec::new(),
                parameters: winner.parameters.clone(),
                execution: oos_exec,
                risk: req.risk.clone(),
                benchmark_symbol: None,
            };
            let mut store = HashMap::new();
            let oos_res = if let Some(pool) = py_pool.as_ref() {
                pool.acquire().and_then(|mut leased| {
                    run_backtest_with_pooled_python(
                        None,
                        project,
                        project_dir,
                        runtime_dir,
                        dataset_info,
                        f_oos,
                        &mut leased,
                        &oos_bt_req,
                        &mut store,
                        None,
                    )
                })
            } else {
                run_backtest(
                    None,
                    project,
                    project_dir,
                    runtime_dir,
                    dataset_info,
                    f_oos,
                    &oos_bt_req,
                    &mut store,
                    None,
                )
            };
            if let Ok(oos_rec) = oos_res {
                if oos_rec.metrics.sharpe_ratio <= 0.0 {
                    negative_oos_folds += 1;
                }
                let eff = if winner.sharpe_ratio.abs() > 1e-6 {
                    oos_rec.metrics.sharpe_ratio / winner.sharpe_ratio
                } else {
                    0.0
                };
                let oos_start_ts = f_oos
                    .get(*f_warm)
                    .or_else(|| f_oos.first())
                    .map(|e| e.ts_ns())
                    .unwrap_or(0);
                let oos_end_ts = f_oos.last().map(|e| e.ts_ns()).unwrap_or(0);
                walk_forward_folds.push(WalkForwardFold {
                    fold_index: fi + 1,
                    is_start_ts: f_is.first().map(|e| e.ts_ns()).unwrap_or(0),
                    is_end_ts: f_is.last().map(|e| e.ts_ns()).unwrap_or(0),
                    oos_start_ts,
                    oos_end_ts,
                    best_parameters: winner.parameters,
                    is_sharpe: winner.sharpe_ratio,
                    oos_sharpe: oos_rec.metrics.sharpe_ratio,
                    oos_return_pct: oos_rec.metrics.total_return_pct,
                    oos_max_dd_pct: oos_rec.metrics.max_drawdown_pct,
                    efficiency_ratio: eff,
                });

                // Stitch only post-warmup OOS equity segment multiplicatively onto composite equity
                let post_pts: Vec<&EquityPoint> = oos_rec
                    .equity_curve
                    .iter()
                    .filter(|p| p.ts_ns >= oos_start_ts)
                    .collect();
                if let Some(first_pt) = post_pts.first() {
                    let base = first_pt.equity.max(1e-9);
                    let fold_scale = chain_capital / base;
                    for pt in &post_pts {
                        let eq = pt.equity * fold_scale;
                        if eq > peak {
                            peak = eq;
                        }
                        let dd = if peak > 0.0 {
                            ((peak - eq) / peak) * 100.0
                        } else {
                            0.0
                        };
                        if let Some(last) = stitched_oos_equity.last_mut() {
                            if last.ts_ns == pt.ts_ns {
                                *last = EquityPoint {
                                    ts_ns: pt.ts_ns,
                                    equity: eq,
                                    cash: pt.cash * fold_scale,
                                    drawdown_pct: dd,
                                    benchmark: None,
                                };
                                continue;
                            }
                        }
                        stitched_oos_equity.push(EquityPoint {
                            ts_ns: pt.ts_ns,
                            equity: eq,
                            cash: pt.cash * fold_scale,
                            drawdown_pct: dd,
                            benchmark: None,
                        });
                    }
                    if let Some(last) = stitched_oos_equity.last() {
                        chain_capital = last.equity;
                    }
                }
            }
        }

        if !walk_forward_folds.is_empty() {
            pbo_estimate = negative_oos_folds as f64 / walk_forward_folds.len() as f64;
        }
        if stitched_oos_equity.len() >= 2 {
            stitched_oos_metrics = Some(compute_metrics(
                req.execution.initial_cash,
                &stitched_oos_equity,
                &[],
                &[],
                0.0,
                0.0,
                0.0,
                stitched_oos_equity.len(),
                stitched_oos_equity.len(),
            ));
        }
    }

    Ok(OptimizationResult {
        id: Uuid::new_v4().to_string(),
        project_id: project.id.clone(),
        project_name: project.manifest.name.clone(),
        dataset_name: dataset_info.name.clone(),
        method: req.method,
        objective: req.objective.clone(),
        secondary_objective: eff_sec_obj,
        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
        trial_count: trials.len(),
        total_grid_size,
        grid_truncated,
        created_at: chrono::Utc::now().to_rfc3339(),
        best_trial,
        pareto_frontier,
        trials,
        walk_forward_mode: req.walk_forward_mode,
        walk_forward_folds,
        stitched_oos_equity,
        stitched_oos_metrics,
        deflated_sharpe_ratio: dsr,
        expected_max_sharpe: expected_max_sr,
        trial_sharpe_std: sr_std,
        pbo_estimate,
        cpcv_oos_sharpe_p10,
        cpcv_oos_sharpe_median,
        cpcv_oos_sharpe_p90,
        cpcv_path_count: cpcv_path_count_opt,
        cpcv_path_sharpes,
        used_streaming: false,
    })
}

/// Out-of-core bounded-memory optimization executing every trial via `run_backtest_stream`
/// over `catalog.open_event_stream(...)` without materializing the entire Parquet dataset in RAM.
#[allow(clippy::too_many_arguments)]
pub fn run_optimization_streaming(
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    catalog: &quantlab_data::DataCatalog,
    dataset_info: &DatasetInfo,
    req: &OptimizationRequest,
    max_trials_cap: usize,
    cancel_flag: Option<&AtomicBool>,
    progress_cb: Option<&(dyn Fn(OptimizationProgress) + Sync)>,
) -> Result<OptimizationResult> {
    if req.param_ranges.is_empty() {
        return Err(anyhow!("Provide at least one parameter range to optimize"));
    }
    let started = Instant::now();
    let eff_cap = max_trials_cap.clamp(1, MAX_ASYNC_OPTIMIZATION_TRIALS);
    let (grid, total_grid_size) = build_parameter_grid(req, eff_cap);
    let grid_truncated = total_grid_size > grid.len();
    let total_units = grid.len().max(1);
    let completed = AtomicUsize::new(0);
    let best_obj: Mutex<Option<f64>> = Mutex::new(None);
    let eff_sec_obj = effective_secondary_objective(req);

    let mut evaluated: Vec<(OptimizationTrial, f64, f64, usize)> = grid
        .par_iter()
        .enumerate()
        .filter_map(|(idx, params)| {
            if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
                return None;
            }
            let (_, stream) = catalog.open_event_stream(&dataset_info.name).ok()?;
            let bt_req = BacktestRequest {
                run_id: None,
                project_id: project.id.clone(),
                dataset: dataset_info.name.clone(),
                parameters: req
                    .base_parameters
                    .clone()
                    .into_iter()
                    .chain(params.clone())
                    .collect(),
                execution: req.execution.clone(),
                risk: req.risk.clone(),
                benchmark_symbol: None,
                auxiliary_datasets: Vec::new(),
            };
            let mut store = HashMap::new();
            let rec = crate::backtest::run_backtest_stream(
                None,
                project,
                project_dir,
                runtime_dir,
                dataset_info,
                stream,
                Some(dataset_info.row_count),
                &bt_req,
                &mut store,
                None,
            )
            .ok()?;
            let obj = raw_objective_from_metrics(&rec.metrics, rec.latency.p99_us, &req.objective);
            let sec_val = eff_sec_obj
                .as_ref()
                .map(|s| raw_objective_from_metrics(&rec.metrics, rec.latency.p99_us, s));
            let done = completed.fetch_add(1, Ordering::Relaxed) + 1;
            {
                let mut g = best_obj.lock().unwrap_or_else(|e| e.into_inner());
                if g.map(|v| obj > v).unwrap_or(true) {
                    *g = Some(obj);
                }
                if let Some(cb) = progress_cb {
                    cb(OptimizationProgress {
                        completed: done,
                        total: total_units,
                        best_objective: *g,
                        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
                    });
                }
            }
            let sampled = resample_equity_for_returns(&rec.equity_curve).0;
            Some((
                OptimizationTrial {
                    trial_index: idx,
                    parameters: params.clone(),
                    objective_value: obj,
                    secondary_objective_value: sec_val,
                    pareto_rank: None,
                    crowding_distance: None,
                    total_return_pct: rec.metrics.total_return_pct,
                    sharpe_ratio: rec.metrics.sharpe_ratio,
                    sortino_ratio: rec.metrics.sortino_ratio,
                    max_drawdown_pct: rec.metrics.max_drawdown_pct,
                    win_rate_pct: rec.metrics.win_rate_pct,
                    total_trades: rec.metrics.total_trades,
                    p99_us: rec.latency.p99_us,
                    oos_return_pct: None,
                    oos_sharpe: None,
                },
                rec.metrics.skewness,
                rec.metrics.kurtosis,
                sampled.len(),
            ))
        })
        .collect();

    if cancel_flag.is_some_and(|f| f.load(Ordering::Relaxed)) {
        return Err(anyhow!("Optimization cancelled"));
    }
    if evaluated.is_empty() {
        return Err(anyhow!("No valid streaming optimization trials completed"));
    }
    let pareto_frontier = if let Some(ref sec_name) = eff_sec_obj {
        annotate_and_extract_pareto(&mut evaluated, &req.objective, sec_name)
    } else {
        Vec::new()
    };
    let mut sorted = evaluated;
    sorted.sort_by(|a, b| {
        maximize_objective_score(b.0.objective_value, &req.objective).total_cmp(
            &maximize_objective_score(a.0.objective_value, &req.objective),
        )
    });
    let all_srs: Vec<f64> = sorted.iter().map(|(t, _, _, _)| t.sharpe_ratio).collect();
    let (best_sr, best_skew, best_kurt, best_t_len) = (
        sorted[0].0.sharpe_ratio,
        sorted[0].1,
        sorted[0].2,
        sorted[0].3,
    );
    let (dsr, expected_max_sr, sr_std) =
        compute_deflated_sharpe_ratio(best_sr, &all_srs, best_t_len, best_skew, best_kurt);
    let trials: Vec<OptimizationTrial> = sorted.into_iter().map(|(t, _, _, _)| t).collect();
    let best_trial = if req.method == OptimizationMethod::Nsga2 && !pareto_frontier.is_empty() {
        pareto_frontier.first().cloned()
    } else {
        trials.first().cloned()
    };
    Ok(OptimizationResult {
        id: Uuid::new_v4().to_string(),
        project_id: project.id.clone(),
        project_name: project.manifest.name.clone(),
        dataset_name: dataset_info.name.clone(),
        method: req.method,
        objective: req.objective.clone(),
        secondary_objective: eff_sec_obj,
        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
        trial_count: trials.len(),
        total_grid_size,
        grid_truncated,
        created_at: chrono::Utc::now().to_rfc3339(),
        best_trial,
        pareto_frontier,
        trials,
        walk_forward_mode: req.walk_forward_mode,
        walk_forward_folds: Vec::new(),
        stitched_oos_equity: Vec::new(),
        stitched_oos_metrics: None,
        deflated_sharpe_ratio: dsr,
        expected_max_sharpe: expected_max_sr,
        trial_sharpe_std: sr_std,
        pbo_estimate: 0.0,
        cpcv_oos_sharpe_p10: None,
        cpcv_oos_sharpe_median: None,
        cpcv_oos_sharpe_p90: None,
        cpcv_path_count: None,
        cpcv_path_sharpes: Vec::new(),
        used_streaming: true,
    })
}

/// Builds parameter combinations; supports Grid (uniform strided when over `max_trials`), Random,
/// and stratified Latin Hypercube sampling.
fn build_parameter_grid(
    req: &OptimizationRequest,
    max_trials_cap: usize,
) -> (Vec<HashMap<String, Value>>, usize) {
    let limit = req.max_trials.clamp(1, max_trials_cap.max(1));
    let axis_cap = if max_trials_cap > MAX_SYNC_OPTIMIZATION_TRIALS {
        250
    } else {
        50
    };
    match req.method {
        OptimizationMethod::Grid => {
            let mut axes: Vec<(String, Vec<Value>)> = Vec::new();
            for r in &req.param_ranges {
                let mut vals = Vec::new();
                let step = r.step.abs().max(1e-6);
                let mut v = r.min;
                while v <= r.max + 1e-9 && vals.len() < axis_cap {
                    if r.is_int {
                        vals.push(Value::from(v.round() as i64));
                    } else {
                        vals.push(Value::from((v * 10_000.0).round() / 10_000.0));
                    }
                    v += step;
                }
                if vals.is_empty() {
                    vals.push(Value::from(r.min));
                }
                axes.push((r.name.clone(), vals));
            }

            let total: usize = axes.iter().fold(1usize, |acc, (_, vals)| {
                acc.saturating_mul(vals.len().max(1))
            });
            if total == 0 {
                return (Vec::new(), 0);
            }

            let decode_index = |mut linear_idx: usize| -> HashMap<String, Value> {
                let mut m = HashMap::with_capacity(axes.len());
                for (name, vals) in axes.iter().rev() {
                    let base = vals.len().max(1);
                    let pos = linear_idx % base;
                    linear_idx /= base;
                    m.insert(name.clone(), vals[pos].clone());
                }
                m
            };

            let combos = if total <= limit {
                (0..total).map(decode_index).collect()
            } else if limit == 1 {
                vec![decode_index(total / 2)]
            } else {
                (0..limit)
                    .map(|k| {
                        let idx = ((k as u128) * ((total - 1) as u128)) / ((limit - 1) as u128);
                        decode_index(idx as usize)
                    })
                    .collect()
            };
            (combos, total)
        }
        OptimizationMethod::Random => {
            let mut rng = ChaCha8Rng::seed_from_u64(1337);
            let mut combos = Vec::with_capacity(limit);
            for _ in 0..limit {
                let mut m = HashMap::new();
                for r in &req.param_ranges {
                    let lo = r.min.min(r.max);
                    let hi = r.min.max(r.max);
                    let val = if (hi - lo).abs() < 1e-9 {
                        lo
                    } else {
                        rng.gen_range(lo..=hi)
                    };
                    if r.is_int {
                        m.insert(r.name.clone(), Value::from(val.round() as i64));
                    } else {
                        m.insert(
                            r.name.clone(),
                            Value::from((val * 10_000.0).round() / 10_000.0),
                        );
                    }
                }
                combos.push(m);
            }
            (combos, limit)
        }
        OptimizationMethod::LatinHypercube
        | OptimizationMethod::BayesianTpe
        | OptimizationMethod::Nsga2 => {
            let pts = build_latin_hypercube_points(req.param_ranges.len(), limit, 4242);
            let combos = pts
                .into_iter()
                .map(|pt| {
                    req.param_ranges
                        .iter()
                        .enumerate()
                        .map(|(d, r)| (r.name.clone(), encode_norm_value(pt[d], r)))
                        .collect()
                })
                .collect();
            (combos, limit)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::Bar;

    #[test]
    fn grid_over_limit_samples_uniformly_across_first_axis_instead_of_freezing_at_min() {
        let req = OptimizationRequest {
            project_id: "p".into(),
            dataset: "d".into(),
            method: OptimizationMethod::Grid,
            param_ranges: vec![
                ParamRange {
                    name: "a".into(),
                    min: 1.0,
                    max: 10.0,
                    step: 1.0,
                    is_int: true,
                },
                ParamRange {
                    name: "b".into(),
                    min: 1.0,
                    max: 10.0,
                    step: 1.0,
                    is_int: true,
                },
            ],
            max_trials: 10,
            objective: "sharpe_ratio".into(),
            secondary_objective: None,
            walk_forward_split: None,
            walk_forward_mode: WalkForwardMode::Single,
            walk_forward_windows: None,
            cpcv_groups: None,
            cpcv_test_groups: None,
            purge_bars: None,
            embargo_pct: None,
            base_parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            risk: Some(RiskConfig::default()),
        };
        let (combos, total) = build_parameter_grid(&req, MAX_SYNC_OPTIMIZATION_TRIALS);
        assert_eq!(total, 100);
        assert_eq!(combos.len(), 10);
        let first_axis_vals: std::collections::HashSet<i64> = combos
            .iter()
            .filter_map(|c| c.get("a").and_then(|v| v.as_i64()))
            .collect();
        assert!(
            first_axis_vals.len() >= 8,
            "Uniform strided grid must cover first axis across [1..10], got {:?}",
            first_axis_vals
        );

        let mut async_req = req.clone();
        async_req.param_ranges = vec![
            ParamRange {
                name: "a".into(),
                min: 1.0,
                max: 100.0,
                step: 1.0,
                is_int: true,
            },
            ParamRange {
                name: "b".into(),
                min: 1.0,
                max: 50.0,
                step: 1.0,
                is_int: true,
            },
        ];
        async_req.max_trials = MAX_ASYNC_OPTIMIZATION_TRIALS;
        let (async_combos, async_total) =
            build_parameter_grid(&async_req, MAX_ASYNC_OPTIMIZATION_TRIALS);
        assert_eq!(async_total, 5_000);
        assert_eq!(async_combos.len(), 5_000);
    }

    #[test]
    fn walk_forward_split_preserves_timestamp_groups_and_attaches_oos_warmup() {
        let mut events = Vec::new();
        for i in 0..100i64 {
            let ts = (i + 1) * 60_000_000_000;
            for sym in ["SPY", "QQQ"] {
                events.push(MarketEvent::Bar(Bar {
                    symbol: sym.into(),
                    ts_ns: ts,
                    open: 100.0,
                    high: 101.0,
                    low: 99.0,
                    close: 100.5,
                    volume: 10.0,
                }));
            }
        }
        let (is_slice, oos_opt) = split_walk_forward_events(&events, 0.7, 40);
        let (oos_slice, warmup) = oos_opt.expect("expected OOS slice");
        assert!(is_slice.last().unwrap().ts_ns() < oos_slice[warmup].ts_ns());
        assert_eq!(warmup, 40);
        assert_eq!(oos_slice.len(), events.len() - is_slice.len() + warmup);
    }

    #[test]
    fn latin_hypercube_and_tpe_and_dsr_work_accurately() {
        let pts = build_latin_hypercube_points(2, 10, 99);
        assert_eq!(pts.len(), 10);
        // Each stratum [k/10, (k+1)/10) must appear exactly once per dimension
        for d in 0..2 {
            let mut bins: Vec<usize> = pts
                .iter()
                .map(|p| (p[d] * 10.0).floor().min(9.0) as usize)
                .collect();
            bins.sort_unstable();
            assert_eq!(bins, (0..10).collect::<Vec<_>>());
        }

        // TPE should bias samples near the high-objective cluster (0.8, 0.2)
        let obs = vec![
            (vec![0.80, 0.20], 3.0),
            (vec![0.82, 0.18], 2.8),
            (vec![0.78, 0.22], 2.5),
            (vec![0.20, 0.80], -0.5),
            (vec![0.15, 0.85], -1.0),
            (vec![0.30, 0.70], 0.1),
            (vec![0.40, 0.60], 0.2),
            (vec![0.50, 0.50], 0.4),
        ];
        let next = sample_tpe_batch(&obs, 2, 12, 123);
        let avg_d0 = next.iter().map(|x| x[0]).sum::<f64>() / next.len() as f64;
        assert!(
            avg_d0 > 0.55,
            "TPE should favor elite cluster d0~0.8, got {avg_d0}"
        );

        // DSR with high trial count must deflate below single-trial Sharpe confidence
        let trial_srs = vec![0.2, 0.5, 0.8, 1.0, 1.2, 1.5, 1.8, 2.0];
        let (dsr_1, sr0_1, _) = compute_deflated_sharpe_ratio(2.0, &[2.0], 252, 0.0, 0.0);
        let (dsr_n, sr0_n, _) = compute_deflated_sharpe_ratio(2.0, &trial_srs, 252, 0.0, 0.0);
        assert!(sr0_n > sr0_1);
        assert!(dsr_n < dsr_1);
        assert!(dsr_n > 0.0 && dsr_n <= 1.0);

        // Multi-window Rolling & Anchored folds
        let events: Vec<MarketEvent> = (0..240i64)
            .map(|i| {
                MarketEvent::Bar(Bar {
                    symbol: "SPY".into(),
                    ts_ns: (i + 1) * 60_000_000_000,
                    open: 100.0,
                    high: 101.0,
                    low: 99.0,
                    close: 100.0 + i as f64 * 0.1,
                    volume: 10.0,
                })
            })
            .collect();
        let rolling = build_walk_forward_folds(&events, WalkForwardMode::Rolling, 3, 0.7, 10);
        let anchored = build_walk_forward_folds(&events, WalkForwardMode::Anchored, 3, 0.7, 10);
        assert_eq!(rolling.len(), 3);
        assert_eq!(anchored.len(), 3);
    }

    #[test]
    fn v350_cpcv_enforces_purge_embargo_and_zero_overlap() {
        let events: Vec<MarketEvent> = (0..240i64)
            .map(|i| {
                MarketEvent::Bar(Bar {
                    symbol: "SPY".into(),
                    ts_ns: (i + 1) * 60_000_000_000,
                    open: 100.0,
                    high: 101.0,
                    low: 99.0,
                    close: 100.0 + i as f64 * 0.1,
                    volume: 10.0,
                })
            })
            .collect();
        let (folds, path_count) = build_cpcv_folds(&events, 6, 2, 3, 0.02);
        // C(6, 2) = 15 combinations, C(5, 1) = 5 backtest paths
        assert_eq!(folds.len(), 15);
        assert_eq!(path_count, 5);
        for f in &folds {
            let test_ts: std::collections::HashSet<i64> =
                f.test_events.iter().map(|e| e.ts_ns()).collect();
            for tr in &f.train_events {
                assert!(
                    !test_ts.contains(&tr.ts_ns()),
                    "CPCV train event leaked into test fold {:?}",
                    f.test_group_ids
                );
            }
            // Total retained events must be strictly less than 240 due to purge + embargo.
            assert!(
                f.train_events.len() + f.test_events.len() < events.len(),
                "Expected purge + embargo to drop boundary events"
            );
        }
    }

    #[test]
    fn v360_nsga2_fast_non_dominated_sort_crowding_and_sbx_pareto_frontier() {
        // 5 candidates on (Sharpe, -MaxDD):
        // 0: (2.5, -14.0), 1: (1.9, -7.0), 2: (1.3, -3.0) -> Rank 1 non-dominated trade-off frontier
        // 3: (1.6, -10.0) -> dominated by 1 (Rank 2)
        // 4: (1.0, -12.0) -> dominated by 0, 1, 2, 3 (Rank 3)
        let scores = vec![
            (2.5, -14.0),
            (1.9, -7.0),
            (1.3, -3.0),
            (1.6, -10.0),
            (1.0, -12.0),
        ];
        let (fronts, ranks) = fast_non_dominated_sort(&scores);
        assert_eq!(ranks, vec![1, 1, 1, 2, 3]);
        assert_eq!(fronts.len(), 3);
        assert_eq!(fronts[0].len(), 3);

        let crowd = assign_crowding_distances(&scores, &fronts);
        assert!(crowd[0] >= 1e8 && crowd[2] >= 1e8);
        assert!(crowd[1] > 0.0 && crowd[1] < 1e8);

        let coords = vec![
            vec![0.1, 0.9],
            vec![0.5, 0.5],
            vec![0.9, 0.1],
            vec![0.4, 0.6],
            vec![0.2, 0.2],
        ];
        let children = sample_nsga2_offspring(&coords, &ranks, &crowd, 2, 8, 42);
        assert_eq!(children.len(), 8);
        for c in &children {
            assert_eq!(c.len(), 2);
            assert!(c[0] >= 0.0 && c[0] <= 1.0 && c[1] >= 0.0 && c[1] <= 1.0);
        }
    }
}
