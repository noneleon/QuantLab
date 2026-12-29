use anyhow::{anyhow, Result};
use quantlab_core::{BacktestMetrics, EquityPoint, TimestampNs};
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

/// Forward-fill lookup on a sorted equity curve at timestamp `ts_ns`.
fn forward_fill_equity(curve: &[EquityPoint], ts_ns: TimestampNs) -> f64 {
    let idx = curve.partition_point(|p| p.ts_ns <= ts_ns);
    if idx == 0 {
        curve[0].equity
    } else {
        curve[idx - 1].equity
    }
}

/// Combines multiple recorded strategy backtest runs into an aligned multi-strategy portfolio book
/// strictly over the real intersecting timestamp interval `[overlap_start, overlap_end]` with
/// forward-fill alignment on a uniform clock grid.
pub fn combine_backtest_portfolios(
    runs: &[BacktestRunRecord],
    req: &PortfolioCombineRequest,
) -> Result<PortfolioCombineResult> {
    if runs.len() < 2 {
        return Err(anyhow!(
            "Select at least 2 backtest runs to build a combined portfolio"
        ));
    }

    // 1. Validate every curve and compute the true overlapping timestamp interval.
    let mut overlap_start = i64::MIN;
    let mut overlap_end = i64::MAX;
    for r in runs {
        if r.equity_curve.len() < 2 {
            return Err(anyhow!(
                "Backtest '{}' ({}) has insufficient equity curve points",
                r.project_name,
                r.id
            ));
        }
        let s = r.equity_curve.first().unwrap().ts_ns;
        let e = r.equity_curve.last().unwrap().ts_ns;
        if s >= e {
            return Err(anyhow!(
                "Backtest '{}' ({}) has non-increasing timestamps",
                r.project_name,
                r.id
            ));
        }
        overlap_start = overlap_start.max(s);
        overlap_end = overlap_end.min(e);
    }

    if overlap_start >= overlap_end {
        return Err(anyhow!(
            "Cannot combine backtests with non-overlapping historical date ranges (intersection is empty)"
        ));
    }

    // 2. Build a uniform clock grid spanning [overlap_start, overlap_end].
    let min_overlap_pts = runs
        .iter()
        .map(|r| {
            r.equity_curve
                .iter()
                .filter(|p| p.ts_ns >= overlap_start && p.ts_ns <= overlap_end)
                .count()
        })
        .min()
        .unwrap_or(0);
    let steps = min_overlap_pts.clamp(2, 1_000);
    let span_ns = (overlap_end - overlap_start) as i128;
    let grid_ts: Vec<TimestampNs> = (0..steps)
        .map(|i| {
            let offset = (span_ns * (i as i128)) / ((steps - 1) as i128);
            (overlap_start as i128 + offset) as TimestampNs
        })
        .collect();

    // 3. Forward-fill each run's wealth index normalized to 1.0 at `overlap_start`.
    let mut wealth_curves: Vec<Vec<f64>> = Vec::with_capacity(runs.len());
    let mut step_returns: Vec<Vec<f64>> = Vec::with_capacity(runs.len());
    let mut vols: Vec<f64> = Vec::with_capacity(runs.len());

    for r in runs {
        let base = forward_fill_equity(&r.equity_curve, overlap_start).max(1e-9);
        let mut w = Vec::with_capacity(steps);
        for &ts in &grid_ts {
            let eq = forward_fill_equity(&r.equity_curve, ts);
            w.push(eq / base);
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

    // 4. Compute normalized portfolio weights.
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

    // 5. Build combined equity curve over the true intersecting clock grid.
    let mut combined_equity = Vec::with_capacity(steps);
    let mut peak = req.initial_capital;

    for (s, &ts_ns) in grid_ts.iter().enumerate() {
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

    // 6. Correlation matrix over strictly aligned returns.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest::BacktestStatus;
    use quantlab_core::{DataProvenance, ExecutionConfig, LatencyReport, StrategyLanguage};
    use std::collections::HashMap;

    fn mock_run(id: &str, pts: Vec<(i64, f64)>) -> BacktestRunRecord {
        BacktestRunRecord {
            id: id.into(),
            project_id: id.into(),
            project_name: id.into(),
            language: StrategyLanguage::Rhai,
            strategy_hash: String::new(),
            dataset_name: "ds".into(),
            dataset_hash: String::new(),
            provenance: DataProvenance::Synthetic,
            status: BacktestStatus::Completed,
            error: None,
            parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            created_at: String::new(),
            metrics: BacktestMetrics::default(),
            latency: LatencyReport::default(),
            equity_curve: pts
                .into_iter()
                .map(|(ts_ns, equity)| EquityPoint {
                    ts_ns,
                    equity,
                    cash: equity,
                    drawdown_pct: 0.0,
                    benchmark: None,
                })
                .collect(),
            chart_bars: Vec::new(),
            orders: Vec::new(),
            fills: Vec::new(),
            round_trips: Vec::new(),
            monthly_returns: Vec::new(),
            rolling_metrics: Vec::new(),
            logs: Vec::new(),
            plots: Vec::new(),
            dirty_object_store_keys: Vec::new(),
        }
    }

    #[test]
    fn rejects_non_overlapping_backtest_date_ranges() {
        let day = 86_400_000_000_000i64;
        let r1 = mock_run("r2023", vec![(day, 100.0), (10 * day, 110.0)]);
        let r2 = mock_run("r2026", vec![(1000 * day, 100.0), (1010 * day, 120.0)]);
        let err = combine_backtest_portfolios(
            &[r1, r2],
            &PortfolioCombineRequest {
                run_ids: vec!["r2023".into(), "r2026".into()],
                mode: AllocationMode::EqualWeight,
                custom_weights: Vec::new(),
                initial_capital: 100_000.0,
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("non-overlapping"));
    }

    #[test]
    fn aligns_overlapping_runs_by_timestamp_with_forward_fill() {
        let day = 86_400_000_000_000i64;
        // Run 1 covers days 0..=10, Run 2 covers days 4..=14 -> overlap is [4, 10]
        let r1 = mock_run(
            "r1",
            (0..=10)
                .map(|d| (d * day, 100.0 + d as f64 * 10.0))
                .collect(),
        );
        let r2 = mock_run(
            "r2",
            (4..=14)
                .map(|d| (d * day, 200.0 + (d - 4) as f64 * 20.0))
                .collect(),
        );
        let res = combine_backtest_portfolios(
            &[r1, r2],
            &PortfolioCombineRequest {
                run_ids: vec!["r1".into(), "r2".into()],
                mode: AllocationMode::EqualWeight,
                custom_weights: Vec::new(),
                initial_capital: 100_000.0,
            },
        )
        .unwrap();
        assert_eq!(res.combined_equity.first().unwrap().ts_ns, 4 * day);
        assert_eq!(res.combined_equity.last().unwrap().ts_ns, 10 * day);
        assert!(res.correlation_matrix[0][1] > 0.99);
    }
}
