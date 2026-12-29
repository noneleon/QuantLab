use anyhow::{anyhow, Result};
use quantlab_core::{ExecutionConfig, MarketEvent, RiskConfig};
use quantlab_data::DatasetInfo;
use quantlab_runtime::StrategyProject;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;
use uuid::Uuid;

use crate::backtest::{run_backtest, BacktestRequest};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimizationMethod {
    Grid,
    Random,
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
    #[serde(default)]
    pub walk_forward_split: Option<f64>,
    #[serde(default)]
    pub base_parameters: HashMap<String, Value>,
    #[serde(default)]
    pub execution: ExecutionConfig,
    #[serde(default)]
    pub risk: Option<RiskConfig>,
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
pub struct OptimizationResult {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub dataset_name: String,
    pub method: OptimizationMethod,
    pub objective: String,
    pub elapsed_ms: f64,
    pub trial_count: usize,
    #[serde(default)]
    pub total_grid_size: usize,
    #[serde(default)]
    pub grid_truncated: bool,
    pub created_at: String,
    pub best_trial: Option<OptimizationTrial>,
    pub trials: Vec<OptimizationTrial>,
}

/// Computes timestamp-aligned IS and OOS slices, carrying a warm-up prefix from the tail of IS
/// into OOS (`oos_warmup_events`) so indicators start warm at the exact OOS boundary without
/// splitting multi-symbol events that share the same timestamp.
fn split_walk_forward_events<'a>(
    events: &'a [MarketEvent],
    split_ratio: f64,
    min_warmup_events: usize,
) -> (&'a [MarketEvent], Option<(&'a [MarketEvent], usize)>) {
    let ratio = split_ratio.clamp(0.4, 0.9);
    let raw_cut = ((events.len() as f64) * ratio) as usize;
    if raw_cut <= 10 || events.len().saturating_sub(raw_cut) <= 10 {
        return (events, None);
    }

    // Align cut to a timestamp boundary so symbols sharing `split_ts` are never split across IS/OOS.
    let split_ts = events[raw_cut].ts_ns();
    let mut cut = raw_cut;
    while cut > 0 && events[cut - 1].ts_ns() == split_ts {
        cut -= 1;
    }
    if cut <= 10 || events.len().saturating_sub(cut) <= 10 {
        // Fallback: move forward past the tie group
        cut = raw_cut;
        while cut < events.len() && events[cut].ts_ns() == split_ts {
            cut += 1;
        }
    }
    if cut <= 10 || events.len().saturating_sub(cut) <= 10 {
        return (events, None);
    }

    let is_slice = &events[..cut];
    let warmup_n = min_warmup_events.min(cut / 2);
    let oos_start = cut.saturating_sub(warmup_n);
    let actual_warmup = cut - oos_start;
    (is_slice, Some((&events[oos_start..], actual_warmup)))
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

pub fn run_optimization(
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    dataset_info: &DatasetInfo,
    events: &[MarketEvent],
    req: &OptimizationRequest,
) -> Result<OptimizationResult> {
    if req.param_ranges.is_empty() {
        return Err(anyhow!("Provide at least one parameter range to optimize"));
    }
    let started = Instant::now();
    let (combos, total_grid_size) = build_parameter_grid(req);
    if combos.is_empty() {
        return Err(anyhow!("No parameter combinations generated"));
    }
    let grid_truncated = total_grid_size > combos.len();

    let (is_events, oos_plan) = if let Some(split) = req.walk_forward_split {
        let warmup_hint = infer_oos_warmup_events(req, dataset_info);
        split_walk_forward_events(events, split, warmup_hint)
    } else {
        (events, None)
    };

    // Execute optimization trials in parallel across CPU cores with Rayon!
    let mut trials: Vec<OptimizationTrial> = combos
        .into_par_iter()
        .enumerate()
        .filter_map(|(idx, combo)| {
            let mut params = req.base_parameters.clone();
            for (k, v) in combo {
                params.insert(k, v);
            }
            let bt_req = BacktestRequest {
                run_id: None,
                project_id: project.id.clone(),
                dataset: dataset_info.name.clone(),
                parameters: params.clone(),
                execution: req.execution.clone(),
                risk: req.risk.clone(),
                benchmark_symbol: None,
            };
            let mut store = HashMap::new();
            let rec = run_backtest(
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
            .ok()?;

            let (oos_ret, oos_sh) = if let Some((oos_slice, oos_warmup)) = oos_plan {
                let mut oos_req = bt_req.clone();
                oos_req.execution.warmup_bars = oos_warmup;
                let mut oos_store = HashMap::new();
                match run_backtest(
                    None,
                    project,
                    project_dir,
                    runtime_dir,
                    dataset_info,
                    oos_slice,
                    &oos_req,
                    &mut oos_store,
                    None,
                ) {
                    Ok(r) => (
                        Some(r.metrics.total_return_pct),
                        Some(r.metrics.sharpe_ratio),
                    ),
                    Err(_) => (None, None),
                }
            } else {
                (None, None)
            };

            let obj = match req.objective.as_str() {
                "total_return_pct" => rec.metrics.total_return_pct,
                "sortino_ratio" => rec.metrics.sortino_ratio,
                "calmar_ratio" => rec.metrics.calmar_ratio,
                "profit_factor" => rec.metrics.profit_factor,
                _ => rec.metrics.sharpe_ratio,
            };

            Some(OptimizationTrial {
                trial_index: idx,
                parameters: params,
                objective_value: obj,
                total_return_pct: rec.metrics.total_return_pct,
                sharpe_ratio: rec.metrics.sharpe_ratio,
                sortino_ratio: rec.metrics.sortino_ratio,
                max_drawdown_pct: rec.metrics.max_drawdown_pct,
                win_rate_pct: rec.metrics.win_rate_pct,
                total_trades: rec.metrics.total_trades,
                p99_us: rec.latency.p99_us,
                oos_return_pct: oos_ret,
                oos_sharpe: oos_sh,
            })
        })
        .collect();

    trials.sort_by(|a, b| {
        b.objective_value
            .partial_cmp(&a.objective_value)
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    let best_trial = trials.first().cloned();
    Ok(OptimizationResult {
        id: Uuid::new_v4().to_string(),
        project_id: project.id.clone(),
        project_name: project.manifest.name.clone(),
        dataset_name: dataset_info.name.clone(),
        method: req.method,
        objective: req.objective.clone(),
        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
        trial_count: trials.len(),
        total_grid_size,
        grid_truncated,
        created_at: chrono::Utc::now().to_rfc3339(),
        best_trial,
        trials,
    })
}

/// Builds parameter combinations; when a multi-dimensional Grid's Cartesian product exceeds
/// `max_trials`, performs uniform strided sampling across the entire Cartesian space so
/// early parameter axes are never frozen at their `min` value.
fn build_parameter_grid(req: &OptimizationRequest) -> (Vec<HashMap<String, Value>>, usize) {
    let limit = req.max_trials.clamp(1, 200);
    match req.method {
        OptimizationMethod::Grid => {
            let mut axes: Vec<(String, Vec<Value>)> = Vec::new();
            for r in &req.param_ranges {
                let mut vals = Vec::new();
                let step = r.step.abs().max(1e-6);
                let mut v = r.min;
                while v <= r.max + 1e-9 && vals.len() < 50 {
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
                // Uniform strided sampling spanning [0, total - 1] covers all axes evenly!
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
            walk_forward_split: None,
            base_parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            risk: Some(RiskConfig::default()),
        };
        let (combos, total) = build_parameter_grid(&req);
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
        // Last IS timestamp must be strictly less than first post-warmup OOS timestamp (no split ties!)
        assert!(is_slice.last().unwrap().ts_ns() < oos_slice[warmup].ts_ns());
        assert_eq!(warmup, 40);
        assert_eq!(oos_slice.len(), events.len() - is_slice.len() + warmup);
    }
}
