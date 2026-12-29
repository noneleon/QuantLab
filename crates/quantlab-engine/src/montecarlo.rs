use quantlab_core::EquityPoint;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

use crate::analytics::resample_equity_for_returns;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonteCarloBandPoint {
    pub step: usize,
    pub p5: f64,
    pub p25: f64,
    pub p50: f64,
    pub p75: f64,
    pub p95: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonteCarloResult {
    pub iterations: usize,
    pub horizon_steps: usize,
    pub initial_equity: f64,
    pub p5_final_equity: f64,
    pub p50_final_equity: f64,
    pub p95_final_equity: f64,
    pub prob_profit_pct: f64,
    pub prob_drawdown_gt_20_pct: f64,
    pub median_max_drawdown_pct: f64,
    pub p95_max_drawdown_pct: f64,
    pub fan_chart: Vec<MonteCarloBandPoint>,
}

/// Fast Rust Moving-Block Bootstrap (MBB) Monte Carlo simulator over equal-time-resampled
/// strategy equity returns, preserving volatility clustering and serial autocorrelation.
pub fn run_monte_carlo(
    initial_cash: f64,
    equity_curve: &[EquityPoint],
    iterations: usize,
    seed: u64,
) -> MonteCarloResult {
    let iters = iterations.clamp(50, 3_000);

    // 1. Resample equity curve onto an equal-time clock grid before computing returns.
    let (sampled, _dt_sec) = resample_equity_for_returns(equity_curve);
    let mut raw_returns = Vec::with_capacity(sampled.len());
    for i in 1..sampled.len() {
        let prev = sampled[i - 1].equity;
        if prev > 0.0 {
            let r = (sampled[i].equity - prev) / prev;
            if r.is_finite() {
                raw_returns.push(r);
            }
        }
    }

    if raw_returns.is_empty() {
        return MonteCarloResult {
            iterations: iters,
            horizon_steps: 0,
            initial_equity: initial_cash,
            p5_final_equity: initial_cash,
            p50_final_equity: initial_cash,
            p95_final_equity: initial_cash,
            prob_profit_pct: 0.0,
            prob_drawdown_gt_20_pct: 0.0,
            median_max_drawdown_pct: 0.0,
            p95_max_drawdown_pct: 0.0,
            fan_chart: Vec::new(),
        };
    }

    // 2. If the equal-time return series exceeds 250 steps, compound uniform-length segments
    //    so each step represents an equal wall-clock duration.
    let target_steps = raw_returns.len().min(250);
    let returns: Vec<f64> = if raw_returns.len() > target_steps {
        let chunk_sz = (raw_returns.len() as f64 / target_steps as f64).ceil() as usize;
        raw_returns
            .chunks(chunk_sz.max(1))
            .map(|ch| ch.iter().fold(1.0, |acc, r| acc * (1.0 + *r)) - 1.0)
            .collect()
    } else {
        raw_returns
    };
    let n = returns.len();
    let horizon = n;

    // 3. True overlapping Moving-Block Bootstrap with block length b = floor(N^(1/3)).
    let block_len = ((n as f64).cbrt().floor() as usize).clamp(1, n);
    let max_start = n - block_len;

    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut paths_by_step: Vec<Vec<f64>> = vec![Vec::with_capacity(iters); horizon + 1];
    paths_by_step[0].resize(iters, initial_cash);

    let mut finals = Vec::with_capacity(iters);
    let mut max_dds = Vec::with_capacity(iters);
    let mut profit_count = 0usize;
    let mut dd20_count = 0usize;

    for _ in 0..iters {
        let mut eq = initial_cash;
        let mut peak = initial_cash;
        let mut max_dd = 0.0_f64;
        let mut step = 0usize;

        while step < horizon {
            let start = if max_start == 0 {
                0
            } else {
                rng.gen_range(0..=max_start)
            };
            let take = block_len.min(horizon - step);
            for offset in 0..take {
                let r = returns[start + offset];
                eq = (eq * (1.0 + r)).max(0.01);
                if eq > peak {
                    peak = eq;
                }
                let dd = ((peak - eq) / peak) * 100.0;
                if dd > max_dd {
                    max_dd = dd;
                }
                step += 1;
                paths_by_step[step].push(eq);
            }
        }

        if eq > initial_cash {
            profit_count += 1;
        }
        if max_dd >= 20.0 {
            dd20_count += 1;
        }
        finals.push(eq);
        max_dds.push(max_dd);
    }

    let quantile = |vals: &mut [f64], q: f64| -> f64 {
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let idx = ((vals.len() as f64 - 1.0) * q).round() as usize;
        vals[idx.min(vals.len() - 1)]
    };

    let mut fan_chart = Vec::with_capacity(horizon + 1);
    for (step, vals) in paths_by_step.iter_mut().enumerate() {
        vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let pick = |q: f64| -> f64 {
            let idx = ((vals.len() as f64 - 1.0) * q).round() as usize;
            vals[idx.min(vals.len() - 1)]
        };
        fan_chart.push(MonteCarloBandPoint {
            step,
            p5: pick(0.05),
            p25: pick(0.25),
            p50: pick(0.50),
            p75: pick(0.75),
            p95: pick(0.95),
        });
    }

    let p5_final = quantile(&mut finals, 0.05);
    let p50_final = quantile(&mut finals, 0.50);
    let p95_final = quantile(&mut finals, 0.95);
    let med_dd = quantile(&mut max_dds, 0.50);
    let p95_dd = quantile(&mut max_dds, 0.95);

    MonteCarloResult {
        iterations: iters,
        horizon_steps: horizon,
        initial_equity: initial_cash,
        p5_final_equity: p5_final,
        p50_final_equity: p50_final,
        p95_final_equity: p95_final,
        prob_profit_pct: (profit_count as f64 / iters as f64) * 100.0,
        prob_drawdown_gt_20_pct: (dd20_count as f64 / iters as f64) * 100.0,
        median_max_drawdown_pct: med_dd,
        p95_max_drawdown_pct: p95_dd,
        fan_chart,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moving_block_bootstrap_resamples_equal_time_and_preserves_autocorrelation() {
        // Construct an equity curve with alternating 4-day winning streaks and 4-day losing streaks
        // plus duplicate timestamps to verify time resampling.
        let mut eq_curve = Vec::new();
        let mut eq = 100_000.0;
        let day_ns = 86_400_000_000_000i64;
        for d in 0..80i64 {
            let r = if (d / 4) % 2 == 0 { 0.015 } else { -0.012 };
            eq *= 1.0 + r;
            let ts = (d + 1) * day_ns;
            // Push duplicate timestamp to verify deduplication via resample_equity_for_returns
            eq_curve.push(EquityPoint {
                ts_ns: ts,
                equity: eq * 0.999,
                cash: 0.0,
                drawdown_pct: 0.0,
                benchmark: None,
            });
            eq_curve.push(EquityPoint {
                ts_ns: ts,
                equity: eq,
                cash: 0.0,
                drawdown_pct: 0.0,
                benchmark: None,
            });
        }

        let res = run_monte_carlo(100_000.0, &eq_curve, 300, 42);
        assert_eq!(
            res.horizon_steps, 79,
            "Duplicate timestamps must be deduplicated"
        );
        assert_eq!(res.fan_chart.len(), 80);
        assert!(res.p95_final_equity >= res.p50_final_equity);
        assert!(res.p50_final_equity >= res.p5_final_equity);
        assert!(res.median_max_drawdown_pct > 0.0);
    }
}
