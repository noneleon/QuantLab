use anyhow::{anyhow, Result};
use quantlab_core::{BacktestMetrics, EquityPoint};
use serde::{Deserialize, Serialize};

use crate::analytics::compute_metrics;
use crate::backtest::BacktestRunRecord;
use crate::research::pearson_corr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AllocationMode {
    EqualWeight,
    InverseVolatility,
    Custom,
}

impl Default for AllocationMode {
    fn default() -> Self {
        Self::EqualWeight
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioCombineRequest {
    pub run_ids: Vec<String>,
    #[serde(default)]
    pub mode: AllocationMode,
    #[serde(default)]
    pub custom_weights: Vec<f64>,
    #[serde(default = "default_capital")]
    pub initial_capital: f64,
}

fn default_capital() -> f64 {
    100_000.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyAllocationItem {
    pub run_id: String,
    pub project_name: String,
    pub weight: f64,
    pub standalone_return_pct: f64,
    pub standalone_sharpe: f64,
    pub standalone_max_dd_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioCombineResult {
    pub initial_capital: f64,
    pub mode: AllocationMode,
    pub allocations: Vec<StrategyAllocationItem>,
    pub combined_equity: Vec<EquityPoint>,
    pub metrics: BacktestMetrics,
    pub correlation_matrix: Vec<Vec<f64>>,
    pub avg_standalone_dd_pct: f64,
    pub drawdown_reduction_pct: f64,
}

/// Combines multiple recorded strategy backtest runs into an aligned multi-strategy portfolio book.
pub fn combine_backtest_portfolios(
    runs: &[BacktestRunRecord],
    req: &PortfolioCombineRequest,
) -> Result<PortfolioCombineResult> {
    if runs.len() < 2 {
        return Err(anyhow!("Select at least 2 backtest runs to build a combined portfolio"));
    }

    let steps = runs
        .iter()
        .map(|r| r.equity_curve.len())
        .min()
        .unwrap_or(0)
        .clamp(2, 1_000);
    if steps < 2 {
        return Err(anyhow!("Backtest equity curves have insufficient data points"));
    }

    // Resample each run's normalized wealth index (1.0 at start) onto `steps` uniform grid points
    let mut wealth_curves: Vec<Vec<f64>> = Vec::with_capacity(runs.len());
    let mut step_returns: Vec<Vec<f64>> = Vec::with_capacity(runs.len());
    let mut vols: Vec<f64> = Vec::with_capacity(runs.len());

    for r in runs {
        let base = r.equity_curve.first().map(|p| p.equity).unwrap_or(1.0).max(1e-9);
        let len = r.equity_curve.len();
        let mut w = Vec::with_capacity(steps);
        for i in 0..steps {
            let idx = ((i as f64 / (steps - 1) as f64) * (len - 1) as f64).round() as usize;
            w.push(r.equity_curve[idx.min(len - 1)].equity / base);
        }
        let mut rets = Vec::with_capacity(steps - 1);
        for i in 1..steps {
            let prev = w[i - 1].max(1e-9);
            rets.push((w[i] - prev) / prev);
        }
        let mean = rets.iter().sum::<f64>() / rets.len() as f64;
        let var = rets.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / rets.len() as f64;
        vols.push(var.sqrt().max(1e-6));
        wealth_curves.push(w);
        step_returns.push(rets);
    }

    // Compute normalized portfolio weights
    let raw_weights: Vec<f64> = match req.mode {
        AllocationMode::EqualWeight => vec![1.0 / runs.len() as f64; runs.len()],
        AllocationMode::InverseVolatility => {
            let inv: Vec<f64> = vols.iter().map(|v| 1.0 / *v).collect();
            let sum: f64 = inv.iter().sum();
            inv.into_iter().map(|v| v / sum.max(1e-12)).collect()
        }
        AllocationMode::Custom => {
            let mut w: Vec<f64> = (0..runs.len())
                .map(|i| req.custom_weights.get(i).copied().unwrap_or(1.0).max(0.0))
                .collect();
            let sum: f64 = w.iter().sum();
            if sum <= 1e-12 {
                vec![1.0 / runs.len() as f64; runs.len()]
            } else {
                for x in &mut w {
                    *x /= sum;
                }
                w
            }
        }
    };

    // Build combined equity curve using first run's time axis
    let ref_curve = &runs[0].equity_curve;
    let ref_len = ref_curve.len();
    let mut combined_equity = Vec::with_capacity(steps);
    let mut peak = req.initial_capital;

    for s in 0..steps {
        let ref_idx = ((s as f64 / (steps - 1) as f64) * (ref_len - 1) as f64).round() as usize;
        let ts_ns = ref_curve[ref_idx.min(ref_len - 1)].ts_ns;

        let mut port_wealth = 0.0;
        for (r_idx, w) in raw_weights.iter().enumerate() {
            port_wealth += *w * wealth_curves[r_idx][s];
        }
        let eq = req.initial_capital * port_wealth;
        if eq > peak {
            peak = eq;
        }
        let dd = if peak > 0.0 {
            ((peak - eq) / peak) * 100.0
        } else {
            0.0
        };
        combined_equity.push(EquityPoint {
            ts_ns,
            equity: eq,
            cash: 0.0,
            drawdown_pct: dd,
            benchmark: None,
        });
    }

    // Correlation matrix
    let n = runs.len();
    let mut corr = vec![vec![1.0; n]; n];
    for i in 0..n {
        for j in (i + 1)..n {
            let c = pearson_corr(&step_returns[i], &step_returns[j]);
            corr[i][j] = c;
            corr[j][i] = c;
        }
    }

    let metrics = compute_metrics(
        req.initial_capital,
        &combined_equity,
        &[],
        &[],
        0.0,
        0.0,
        0.0,
        steps,
        steps,
    );

    let mut avg_standalone_dd = 0.0;
    let mut allocations = Vec::with_capacity(n);
    for (i, r) in runs.iter().enumerate() {
        avg_standalone_dd += raw_weights[i] * r.metrics.max_drawdown_pct;
        allocations.push(StrategyAllocationItem {
            run_id: r.id.clone(),
            project_name: r.project_name.clone(),
            weight: raw_weights[i],
            standalone_return_pct: r.metrics.total_return_pct,
            standalone_sharpe: r.metrics.sharpe_ratio,
            standalone_max_dd_pct: r.metrics.max_drawdown_pct,
        });
    }

    let drawdown_reduction_pct = if avg_standalone_dd > 1e-6 {
        ((avg_standalone_dd - metrics.max_drawdown_pct) / avg_standalone_dd) * 100.0
    } else {
        0.0
    };

    Ok(PortfolioCombineResult {
        initial_capital: req.initial_capital,
        mode: req.mode,
        allocations,
        combined_equity,
        metrics,
        correlation_matrix: corr,
        avg_standalone_dd_pct: avg_standalone_dd,
        drawdown_reduction_pct,
    })
}
