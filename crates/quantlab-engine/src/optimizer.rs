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
    pub risk: RiskConfig,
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
    pub created_at: String,
    pub best_trial: Option<OptimizationTrial>,
    pub trials: Vec<OptimizationTrial>,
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
    let combos = build_parameter_grid(req);
    if combos.is_empty() {
        return Err(anyhow!("No parameter combinations generated"));
    }

    let (is_events, oos_events): (&[MarketEvent], Option<&[MarketEvent]>) =
        if let Some(split) = req.walk_forward_split {
            let ratio = split.clamp(0.4, 0.9);
            let cut = ((events.len() as f64) * ratio) as usize;
            if cut > 10 && events.len() - cut > 10 {
                (&events[..cut], Some(&events[cut..]))
            } else {
                (events, None)
            }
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

            let (oos_ret, oos_sh) = if let Some(oos) = oos_events {
                let mut oos_store = HashMap::new();
                match run_backtest(
                    None,
                    project,
                    project_dir,
                    runtime_dir,
                    dataset_info,
                    oos,
                    &bt_req,
                    &mut oos_store,
                    None,
                ) {
                    Ok(r) => (Some(r.metrics.total_return_pct), Some(r.metrics.sharpe_ratio)),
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
        created_at: chrono::Utc::now().to_rfc3339(),
        best_trial,
        trials,
    })
}

fn build_parameter_grid(req: &OptimizationRequest) -> Vec<HashMap<String, Value>> {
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
            let mut combos = vec![HashMap::new()];
            for (name, vals) in axes {
                let mut next = Vec::new();
                for c in &combos {
                    for v in &vals {
                        let mut m = c.clone();
                        m.insert(name.clone(), v.clone());
                        next.push(m);
                        if next.len() >= limit {
                            break;
                        }
                    }
                    if next.len() >= limit {
                        break;
                    }
                }
                combos = next;
            }
            combos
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
            combos
        }
    }
}
