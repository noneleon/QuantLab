use quantlab_core::EquityPoint;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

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

/// Fast Rust block-bootstrap Monte Carlo simulator over strategy equity return series.
pub fn run_monte_carlo(
    initial_cash: f64,
    equity_curve: &[EquityPoint],
    iterations: usize,
    seed: u64,
) -> MonteCarloResult {
    let iters = iterations.clamp(50, 3_000);
    let mut returns = Vec::with_capacity(equity_curve.len());
    for i in 1..equity_curve.len() {
        let prev = equity_curve[i - 1].equity;
        if prev > 0.0 {
            let r = (equity_curve[i].equity - prev) / prev;
            if r.is_finite() {
                returns.push(r);
            }
        }
    }

    if returns.is_empty() {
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

    let steps = returns.len().min(250);
    // Compress returns into `steps` compounded blocks if original curve is longer
    let block_returns: Vec<f64> = if returns.len() > steps {
        let chunk_sz = (returns.len() / steps).max(1);
        returns
            .chunks(chunk_sz)
            .map(|ch| ch.iter().fold(1.0, |acc, r| acc * (1.0 + *r)) - 1.0)
            .collect()
    } else {
        returns
    };
    let horizon = block_returns.len();

    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut paths_by_step: Vec<Vec<f64>> = vec![Vec::with_capacity(iters); horizon + 1];
    for v in &mut paths_by_step[0] {
        *v = initial_cash;
    }
    paths_by_step[0].resize(iters, initial_cash);

    let mut finals = Vec::with_capacity(iters);
    let mut max_dds = Vec::with_capacity(iters);
    let mut profit_count = 0usize;
    let mut dd20_count = 0usize;

    for _ in 0..iters {
        let mut eq = initial_cash;
        let mut peak = initial_cash;
        let mut max_dd = 0.0_f64;

        for s in 1..=horizon {
            let r = block_returns[rng.gen_range(0..block_returns.len())];
            eq = (eq * (1.0 + r)).max(0.01);
            if eq > peak {
                peak = eq;
            }
            let dd = ((peak - eq) / peak) * 100.0;
            if dd > max_dd {
                max_dd = dd;
            }
            paths_by_step[s].push(eq);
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
