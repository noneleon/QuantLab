use anyhow::{anyhow, Result};
use nalgebra::{DMatrix, DVector};
use quantlab_core::{
    BacktestMetrics, DynamicAllocationMode, DynamicSleevePolicy, EquityPoint, ExecutionConfig,
    MarketVolRegime, RiskConfig, TimestampNs,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};

use crate::analytics::compute_metrics;
use crate::backtest::BacktestRunRecord;
use crate::research::pearson_corr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum AllocationMode {
    #[default]
    EqualWeight,
    InverseVolatility,
    Custom,
    MaxSharpe,
    MinVariance,
    MinCvar,
    Hrp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PortfolioCombineRequest {
    pub run_ids: Vec<String>,
    #[serde(default)]
    pub mode: AllocationMode,
    #[serde(default)]
    pub custom_weights: Vec<f64>,
    #[serde(default = "default_capital")]
    pub initial_capital: f64,
    #[serde(default)]
    pub min_weight: f64,
    #[serde(default = "default_one")]
    pub max_weight: f64,
    /// Periodic rebalance cadence in aligned steps (`0` = buy-and-hold drift).
    #[serde(default)]
    pub rebalance_every_steps: usize,
    /// One-way transaction cost applied to rebalanced turnover in basis points.
    #[serde(default = "default_rebalance_cost_bps")]
    pub rebalance_cost_bps: f64,
    #[serde(default)]
    pub risk_free_rate_ann: f64,
    /// Online rolling sleeve re-allocation, drawdown throttling, and volatility-regime filter.
    #[serde(default)]
    pub dynamic_policy: DynamicSleevePolicy,
}

impl Default for PortfolioCombineRequest {
    fn default() -> Self {
        Self {
            run_ids: Vec::new(),
            mode: AllocationMode::EqualWeight,
            custom_weights: Vec::new(),
            initial_capital: default_capital(),
            min_weight: 0.0,
            max_weight: default_one(),
            rebalance_every_steps: 0,
            rebalance_cost_bps: default_rebalance_cost_bps(),
            risk_free_rate_ann: 0.0,
            dynamic_policy: DynamicSleevePolicy::default(),
        }
    }
}

fn default_capital() -> f64 {
    100_000.0
}
fn default_one() -> f64 {
    1.0
}
fn default_rebalance_cost_bps() -> f64 {
    5.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyAllocationItem {
    pub run_id: String,
    pub project_id: String,
    pub project_name: String,
    #[serde(default)]
    pub primary_symbol: String,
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
    #[serde(default)]
    pub total_turnover_pct: f64,
    #[serde(default)]
    pub total_rebalance_cost_usd: f64,
    #[serde(default)]
    pub rebalance_count: usize,
    #[serde(default)]
    pub final_sleeve_weights: BTreeMap<String, f64>,
    #[serde(default)]
    pub vol_regime: MarketVolRegime,
    #[serde(default)]
    pub weight_audit_log: Vec<String>,
}

/// Persisted multi-strategy Meta-Portfolio blueprint sharing a single unified capital & margin pool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetaPortfolioComponent {
    pub project_id: String,
    pub project_name: String,
    pub symbol: String,
    pub weight: f64,
    #[serde(default)]
    pub parameters: HashMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetaPortfolioSpec {
    pub id: String,
    pub name: String,
    pub mode: AllocationMode,
    pub initial_capital: f64,
    #[serde(default)]
    pub rebalance_every_steps: usize,
    #[serde(default = "default_rebalance_cost_bps")]
    pub rebalance_cost_bps: f64,
    pub components: Vec<MetaPortfolioComponent>,
    #[serde(default)]
    pub execution: ExecutionConfig,
    #[serde(default)]
    pub risk: Option<RiskConfig>,
    #[serde(default)]
    pub execution_venue: crate::ibkr::ExecutionVenue,
    #[serde(default)]
    pub feed_source: crate::adapters::MarketFeedSource,
    #[serde(default)]
    pub credential_profile: Option<String>,
    #[serde(default)]
    pub arm_live_trading: bool,
    #[serde(default)]
    pub broker_endpoint_override: Option<String>,
    #[serde(default)]
    pub ws_endpoint_override: Option<String>,
    #[serde(default)]
    pub ibkr: crate::ibkr::IbkrConfig,
    #[serde(default)]
    pub dynamic_policy: DynamicSleevePolicy,
    #[serde(default)]
    pub tick_interval_ms: Option<u64>,
    pub created_at: String,
}

impl Default for MetaPortfolioSpec {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            mode: AllocationMode::EqualWeight,
            initial_capital: default_capital(),
            rebalance_every_steps: 0,
            rebalance_cost_bps: default_rebalance_cost_bps(),
            components: Vec::new(),
            execution: ExecutionConfig::default(),
            risk: None,
            execution_venue: crate::ibkr::ExecutionVenue::LocalPaper,
            feed_source: crate::adapters::MarketFeedSource::SimulatedTick,
            credential_profile: None,
            arm_live_trading: false,
            broker_endpoint_override: None,
            ws_endpoint_override: None,
            ibkr: crate::ibkr::IbkrConfig::default(),
            dynamic_policy: DynamicSleevePolicy::default(),
            tick_interval_ms: None,
            created_at: String::new(),
        }
    }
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

/// Projects `w` onto the box-constrained simplex `{ w : sum(w) = 1, lo <= w_i <= hi }`.
fn project_box_simplex(raw: &[f64], lo: f64, hi: f64) -> Vec<f64> {
    let n = raw.len();
    if n == 0 {
        return Vec::new();
    }
    let lo_eff = lo.clamp(0.0, 1.0 / n as f64);
    let hi_eff = hi.clamp(1.0 / n as f64, 1.0);
    // Bisection on Lagrange multiplier tau so sum(clamp(raw_i - tau, lo_eff, hi_eff)) = 1
    let mut left = raw.iter().copied().fold(f64::INFINITY, f64::min) - hi_eff - 1.0;
    let mut right = raw.iter().copied().fold(f64::NEG_INFINITY, f64::max) - lo_eff + 1.0;
    for _ in 0..80 {
        let mid = 0.5 * (left + right);
        let s: f64 = raw.iter().map(|&x| (x - mid).clamp(lo_eff, hi_eff)).sum();
        if s > 1.0 {
            left = mid;
        } else {
            right = mid;
        }
    }
    let tau = 0.5 * (left + right);
    let mut out: Vec<f64> = raw
        .iter()
        .map(|&x| (x - tau).clamp(lo_eff, hi_eff))
        .collect();
    let s: f64 = out.iter().sum();
    if s > 1e-12 {
        for x in &mut out {
            *x /= s;
        }
    }
    out
}

fn build_shrunk_covariance(returns: &[Vec<f64>]) -> (DVector<f64>, DMatrix<f64>) {
    let n = returns.len();
    let t = returns.iter().map(|r| r.len()).min().unwrap_or(0);
    let mut means = DVector::zeros(n);
    if t < 2 {
        return (means, DMatrix::identity(n, n) * 1e-4);
    }
    for i in 0..n {
        means[i] = returns[i][..t].iter().sum::<f64>() / t as f64;
    }
    let mut cov = DMatrix::zeros(n, n);
    let denom = (t - 1) as f64;
    for i in 0..n {
        for j in i..n {
            let mut sum = 0.0;
            for k in 0..t {
                sum += (returns[i][k] - means[i]) * (returns[j][k] - means[j]);
            }
            let c = sum / denom;
            cov[(i, j)] = c;
            cov[(j, i)] = c;
        }
    }
    // Ledoit-Wolf-style diagonal shrinkage (5% toward average variance) ensures positive-definiteness.
    let avg_var = (0..n).map(|i| cov[(i, i)].max(1e-12)).sum::<f64>() / n as f64;
    let shrink = 0.05;
    for i in 0..n {
        for j in 0..n {
            if i == j {
                cov[(i, i)] = (1.0 - shrink) * cov[(i, i)].max(1e-12) + shrink * avg_var;
            } else {
                cov[(i, j)] *= 1.0 - shrink;
            }
        }
    }
    (means, cov)
}

fn solve_min_variance(cov: &DMatrix<f64>, lo: f64, hi: f64) -> Vec<f64> {
    let n = cov.nrows();
    let mut w = DVector::from_element(n, 1.0 / n as f64);
    let trace = cov.trace().max(1e-9);
    let lr = 0.5 / trace;
    for _ in 0..400 {
        let grad = cov * &w * 2.0;
        let next: Vec<f64> = (0..n).map(|i| w[i] - lr * grad[i]).collect();
        let proj = project_box_simplex(&next, lo, hi);
        w = DVector::from_vec(proj);
    }
    w.as_slice().to_vec()
}

fn solve_max_sharpe(
    means: &DVector<f64>,
    cov: &DMatrix<f64>,
    rf_per_step: f64,
    lo: f64,
    hi: f64,
) -> Vec<f64> {
    let n = cov.nrows();
    let excess = means.map(|m| m - rf_per_step);
    let max_ex = excess.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if max_ex <= 1e-12 {
        return solve_min_variance(cov, lo, hi);
    }
    let mut best_w = project_box_simplex(&vec![1.0 / n as f64; n], lo, hi);
    let mut best_sr = f64::NEG_INFINITY;

    // Multi-start projected gradient ascent on Sharpe ratio (exact Hessian scaling via trace)
    let mut starts: Vec<Vec<f64>> = vec![vec![1.0 / n as f64; n]];
    for i in 0..n {
        let mut s = vec![0.0; n];
        s[i] = 1.0;
        starts.push(project_box_simplex(&s, lo, hi));
    }

    let step_base = 0.05;
    for start in starts {
        let mut w = DVector::from_vec(start);
        for iter in 0..350 {
            let num = excess.dot(&w);
            let var = w.dot(&(cov * &w)).max(1e-12);
            let vol = var.sqrt();
            let sr = num / vol;
            if sr > best_sr {
                best_sr = sr;
                best_w = w.as_slice().to_vec();
            }
            let sigma_w = cov * &w;
            let grad = (&excess * vol - sigma_w * (num / vol)) / var;
            let g_norm = grad.norm().max(1e-12);
            let lr = step_base / (1.0 + 0.02 * iter as f64);
            let next: Vec<f64> = (0..n).map(|i| w[i] + lr * grad[i] / g_norm).collect();
            w = DVector::from_vec(project_box_simplex(&next, lo, hi));
        }
    }
    best_w
}

/// Solves Rockafellar-Uryasev 95% Minimum-CVaR via smooth softplus projected gradient descent.
fn solve_min_cvar(returns: &[Vec<f64>], beta: f64, lo: f64, hi: f64) -> Vec<f64> {
    let n = returns.len();
    let t = returns.iter().map(|r| r.len()).min().unwrap_or(0);
    if t < 5 {
        return project_box_simplex(&vec![1.0 / n as f64; n], lo, hi);
    }
    let tail = (1.0 - beta).max(0.01);
    let mut w = vec![1.0 / n as f64; n];
    // Initial VaR threshold alpha
    let mut alpha = 0.01_f64;
    let eps = 1e-4_f64; // softplus smoothing width

    for iter in 0..350 {
        let mut grad_w = vec![0.0; n];
        let mut grad_a = 1.0;
        let inv_scale = 1.0 / (tail * t as f64);

        for k in 0..t {
            let loss: f64 = -(0..n).map(|i| returns[i][k] * w[i]).sum::<f64>();
            let u = (loss - alpha) / eps;
            let sig = if u > 20.0 {
                1.0
            } else if u < -20.0 {
                0.0
            } else {
                1.0 / (1.0 + (-u).exp())
            };
            grad_a -= sig * inv_scale;
            for i in 0..n {
                grad_w[i] -= sig * returns[i][k] * inv_scale;
            }
        }
        let lr = 0.04 / (1.0 + 0.02 * iter as f64);
        let g_norm = grad_w.iter().map(|x| x * x).sum::<f64>().sqrt().max(1e-12);
        let next_w: Vec<f64> = (0..n).map(|i| w[i] - lr * grad_w[i] / g_norm).collect();
        w = project_box_simplex(&next_w, lo, hi);
        alpha -= lr * 0.25 * grad_a;
    }
    w
}

/// López de Prado (2016) Hierarchical Risk Parity (single-linkage clustering + quasi-diag + recursive bisection).
fn solve_hrp(corr: &[Vec<f64>], cov: &DMatrix<f64>, lo: f64, hi: f64) -> Vec<f64> {
    let n = cov.nrows();
    if n <= 2 {
        let inv: Vec<f64> = (0..n).map(|i| 1.0 / cov[(i, i)].max(1e-12)).collect();
        let s: f64 = inv.iter().sum();
        let raw: Vec<f64> = inv.into_iter().map(|v| v / s.max(1e-12)).collect();
        return project_box_simplex(&raw, lo, hi);
    }

    // 1. Correlation distance matrix d_ij = sqrt(0.5 * (1 - rho_ij))
    let mut dist = vec![vec![0.0; n]; n];
    for i in 0..n {
        for j in 0..n {
            dist[i][j] = (0.5 * (1.0 - corr[i][j].clamp(-1.0, 1.0))).max(0.0).sqrt();
        }
    }

    // 2. Single-linkage agglomerative clustering producing leaf ordering (quasi-diagonalization)
    let mut clusters: Vec<Vec<usize>> = (0..n).map(|i| vec![i]).collect();
    while clusters.len() > 1 {
        let mut best_i = 0;
        let mut best_j = 1;
        let mut best_d = f64::INFINITY;
        for i in 0..clusters.len() {
            for j in (i + 1)..clusters.len() {
                let mut d_min = f64::INFINITY;
                for &a in &clusters[i] {
                    for &b in &clusters[j] {
                        if dist[a][b] < d_min {
                            d_min = dist[a][b];
                        }
                    }
                }
                if d_min < best_d {
                    best_d = d_min;
                    best_i = i;
                    best_j = j;
                }
            }
        }
        let merged = clusters.remove(best_j);
        clusters[best_i].extend(merged);
    }
    let ordered = clusters.remove(0);

    // 3. Recursive bisection inverse-cluster-variance allocation
    let mut weights = vec![1.0; n];
    let mut queue: Vec<Vec<usize>> = vec![ordered];
    while let Some(cluster) = queue.pop() {
        if cluster.len() <= 1 {
            continue;
        }
        let mid = cluster.len() / 2;
        let left = &cluster[..mid];
        let right = &cluster[mid..];
        let vl = cluster_variance(cov, left);
        let vr = cluster_variance(cov, right);
        let alpha = 1.0 - vl / (vl + vr).max(1e-18);
        for &idx in left {
            weights[idx] *= alpha;
        }
        for &idx in right {
            weights[idx] *= 1.0 - alpha;
        }
        if left.len() > 1 {
            queue.push(left.to_vec());
        }
        if right.len() > 1 {
            queue.push(right.to_vec());
        }
    }
    project_box_simplex(&weights, lo, hi)
}

fn cluster_variance(cov: &DMatrix<f64>, members: &[usize]) -> f64 {
    let m = members.len();
    let inv_vars: Vec<f64> = members
        .iter()
        .map(|&i| 1.0 / cov[(i, i)].max(1e-12))
        .collect();
    let sum: f64 = inv_vars.iter().sum();
    let w: Vec<f64> = inv_vars.into_iter().map(|v| v / sum.max(1e-12)).collect();
    let mut var = 0.0;
    for a in 0..m {
        for b in 0..m {
            var += w[a] * w[b] * cov[(members[a], members[b])];
        }
    }
    var.max(1e-12)
}

/// Classifies rolling market/benchmark simple returns into `Calm` vs `Stressed` volatility regimes
/// using a 2-state Gaussian EM / EWMA realized-volatility + vol-of-vol composite quantile estimator.
pub fn classify_market_vol_regime(
    market_returns: &[f64],
    stressed_vol_quantile: f64,
) -> MarketVolRegime {
    let m = market_returns.len();
    if m < 8 {
        return MarketVolRegime::Calm;
    }
    let win = 5usize.min(m / 2).max(2);
    let mut rv_series: Vec<f64> = Vec::with_capacity(m - win + 1);
    for slice in market_returns.windows(win) {
        let mean = slice.iter().sum::<f64>() / win as f64;
        let var = slice.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / win as f64;
        rv_series.push(var.sqrt());
    }
    if rv_series.len() < 4 {
        return MarketVolRegime::Calm;
    }
    // Vol-of-vol composite stress score s_t = rv_t + 0.5 * |rv_t - rv_{t-1}|
    let mut scores: Vec<f64> = Vec::with_capacity(rv_series.len());
    for i in 0..rv_series.len() {
        let vov = if i > 0 {
            (rv_series[i] - rv_series[i - 1]).abs()
        } else {
            0.0
        };
        scores.push(rv_series[i] + 0.5 * vov);
    }
    let score_now = *scores.last().unwrap_or(&0.0);
    let mut sorted = scores.clone();
    sorted.sort_by(f64::total_cmp);
    let median = sorted[sorted.len() / 2];
    if score_now <= 1e-8 || score_now <= 1.20 * median.max(1e-9) {
        return MarketVolRegime::Calm;
    }
    let q = stressed_vol_quantile.clamp(0.50, 0.99);
    let q_idx = (((sorted.len() - 1) as f64) * q).round() as usize;
    let q_thresh = sorted[q_idx.min(sorted.len() - 1)];

    // 2-state 1D Gaussian EM refinement initialized at 30th and 85th percentiles
    let mut mu0 = sorted[(sorted.len() * 30 / 100).min(sorted.len() - 1)];
    let mut mu1 = sorted[(sorted.len() * 85 / 100).min(sorted.len() - 1)].max(mu0 + 1e-7);
    let mut var0 = (0.25 * median.max(1e-6)).powi(2);
    let mut var1 = var0 * 2.0;
    let mut pi1 = (1.0 - q).clamp(0.05, 0.50);
    for _ in 0..8 {
        let mut sum_g0 = 0.0;
        let mut sum_g1 = 0.0;
        let mut wx0 = 0.0;
        let mut wx1 = 0.0;
        for &x in &scores {
            let d0 = (-0.5 * (x - mu0).powi(2) / var0.max(1e-14)).exp() / var0.max(1e-14).sqrt();
            let d1 = (-0.5 * (x - mu1).powi(2) / var1.max(1e-14)).exp() / var1.max(1e-14).sqrt();
            let p1 = (pi1 * d1) / ((1.0 - pi1) * d0 + pi1 * d1).max(1e-18);
            let p0 = 1.0 - p1;
            sum_g0 += p0;
            sum_g1 += p1;
            wx0 += p0 * x;
            wx1 += p1 * x;
        }
        if sum_g0 > 1e-6 && sum_g1 > 1e-6 {
            mu0 = wx0 / sum_g0;
            mu1 = (wx1 / sum_g1).max(mu0 + 1e-7);
            pi1 = (sum_g1 / scores.len() as f64).clamp(0.05, 0.60);
            let mut v0 = 0.0;
            let mut v1 = 0.0;
            for &x in &scores {
                let d0 =
                    (-0.5 * (x - mu0).powi(2) / var0.max(1e-14)).exp() / var0.max(1e-14).sqrt();
                let d1 =
                    (-0.5 * (x - mu1).powi(2) / var1.max(1e-14)).exp() / var1.max(1e-14).sqrt();
                let p1 = (pi1 * d1) / ((1.0 - pi1) * d0 + pi1 * d1).max(1e-18);
                v0 += (1.0 - p1) * (x - mu0).powi(2);
                v1 += p1 * (x - mu1).powi(2);
            }
            var0 = (v0 / sum_g0).max(1e-12);
            var1 = (v1 / sum_g1).max(1e-12);
        }
    }
    let d0_now =
        (-0.5 * (score_now - mu0).powi(2) / var0.max(1e-14)).exp() / var0.max(1e-14).sqrt();
    let d1_now =
        (-0.5 * (score_now - mu1).powi(2) / var1.max(1e-14)).exp() / var1.max(1e-14).sqrt();
    let post_stressed = (pi1 * d1_now) / ((1.0 - pi1) * d0_now + pi1 * d1_now).max(1e-18);

    if score_now >= q_thresh || (mu1 >= 1.35 * mu0.max(1e-9) && post_stressed >= 0.65) {
        MarketVolRegime::Stressed
    } else {
        MarketVolRegime::Calm
    }
}

/// Evaluates online target sleeve weights combining rolling `HRP` / `InverseVol` / `FractionalKelly`,
/// per-sleeve high-water-mark drawdown throttling (with sticky auto-quarantine at `hard_dd_pct`),
/// and 2-state volatility-regime gross scaling (`Calm` vs `Stressed`).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_dynamic_sleeve_weights(
    policy: &DynamicSleevePolicy,
    base_weights: &[f64],
    rolling_returns: &[Vec<f64>],
    sleeve_drawdowns_pct: &[f64],
    quarantined: &mut [bool],
    market_returns: &[f64],
    min_weight: f64,
    max_weight: f64,
) -> (Vec<f64>, MarketVolRegime) {
    let n = base_weights.len();
    if n == 0 {
        return (Vec::new(), MarketVolRegime::Calm);
    }
    let lo = min_weight.clamp(0.0, 1.0 / n as f64);
    let hi = if max_weight <= 0.0 {
        1.0
    } else {
        max_weight.clamp(1.0 / n as f64, 1.0)
    };
    let base_sum: f64 = base_weights.iter().map(|w| w.max(0.0)).sum();
    let norm_base: Vec<f64> = if base_sum > 1e-12 {
        base_weights.iter().map(|w| w.max(0.0) / base_sum).collect()
    } else {
        vec![1.0 / n as f64; n]
    };

    let min_t = rolling_returns.iter().map(Vec::len).min().unwrap_or(0);
    let lookback = policy.lookback_bars.max(4);
    let tail_t = min_t.min(lookback);

    let mut weights =
        if policy.mode == DynamicAllocationMode::Static || rolling_returns.len() != n || tail_t < 4
        {
            norm_base
        } else {
            let tails: Vec<Vec<f64>> = rolling_returns
                .iter()
                .map(|r| r[r.len() - tail_t..].to_vec())
                .collect();
            match policy.mode {
                DynamicAllocationMode::Static => norm_base,
                DynamicAllocationMode::RollingInverseVol => {
                    let vars: Vec<f64> = tails
                        .iter()
                        .map(|r| {
                            let m = r.iter().sum::<f64>() / r.len() as f64;
                            r.iter().map(|x| (x - m).powi(2)).sum::<f64>() / r.len() as f64
                        })
                        .collect();
                    let pos_vars: Vec<f64> = vars.iter().copied().filter(|&v| v > 1e-12).collect();
                    let neutral_var = if pos_vars.is_empty() {
                        1e-6
                    } else {
                        pos_vars.iter().sum::<f64>() / pos_vars.len() as f64
                    };
                    let inv: Vec<f64> = vars
                        .into_iter()
                        .map(|v| {
                            let eff_v = if v <= 1e-12 { neutral_var } else { v };
                            1.0 / eff_v.sqrt().max(1e-6)
                        })
                        .collect();
                    let s: f64 = inv.iter().sum();
                    let raw: Vec<f64> = inv.into_iter().map(|v| v / s.max(1e-12)).collect();
                    project_box_simplex(&raw, lo, hi)
                }
                DynamicAllocationMode::RollingHrp => {
                    let mut corr = vec![vec![1.0; n]; n];
                    for i in 0..n {
                        for j in (i + 1)..n {
                            let c = pearson_corr(&tails[i], &tails[j]);
                            corr[i][j] = c;
                            corr[j][i] = c;
                        }
                    }
                    let (_, mut cov) = build_shrunk_covariance(&tails);
                    let pos_diag: Vec<f64> =
                        (0..n).map(|i| cov[(i, i)]).filter(|&v| v > 1e-11).collect();
                    let neutral_diag = if pos_diag.is_empty() {
                        1e-6
                    } else {
                        pos_diag.iter().sum::<f64>() / pos_diag.len() as f64
                    };
                    for i in 0..n {
                        if cov[(i, i)] <= 1e-11 {
                            cov[(i, i)] = neutral_diag;
                        }
                    }
                    solve_hrp(&corr, &cov, lo, hi)
                }
                DynamicAllocationMode::FractionalKelly => {
                    let (means, cov) = build_shrunk_covariance(&tails);
                    let mu_pos = means.map(|m| m.max(0.0));
                    if mu_pos.iter().all(|&m| m <= 1e-12) {
                        vec![0.0; n]
                    } else {
                        let fk = policy.kelly_fraction.clamp(0.05, 1.0);
                        let raw_k: Vec<f64> = if let Some(sol) = cov.clone().lu().solve(&mu_pos) {
                            sol.iter().map(|&x| (fk * x).max(0.0)).collect()
                        } else {
                            (0..n)
                                .map(|i| (fk * mu_pos[i] / cov[(i, i)].max(1e-8)).max(0.0))
                                .collect()
                        };
                        let sum_k: f64 = raw_k.iter().sum();
                        if sum_k > 1.0 {
                            let scaled: Vec<f64> = raw_k.into_iter().map(|x| x / sum_k).collect();
                            project_box_simplex(&scaled, lo, hi)
                        } else {
                            raw_k.into_iter().map(|x| x.clamp(0.0, hi)).collect()
                        }
                    }
                }
            }
        };

    // Per-sleeve HWM drawdown de-grossing & sticky auto-quarantine
    for i in 0..n {
        let dd = sleeve_drawdowns_pct.get(i).copied().unwrap_or(0.0).max(0.0);
        if i < quarantined.len() {
            if policy.hard_dd_pct > 0.0 && dd >= policy.hard_dd_pct {
                quarantined[i] = true;
            } else if quarantined[i] {
                let default_rec = if policy.soft_dd_pct > 0.0 {
                    0.5 * policy.soft_dd_pct
                } else {
                    0.5 * policy.hard_dd_pct
                };
                let rec = policy.recovery_dd_pct.unwrap_or(default_rec);
                if dd <= rec {
                    quarantined[i] = false;
                }
            }
        }
        let is_q = quarantined.get(i).copied().unwrap_or(false);
        let mult = if is_q || (policy.hard_dd_pct > 0.0 && dd >= policy.hard_dd_pct) {
            0.0
        } else if policy.soft_dd_pct > 0.0 && dd > policy.soft_dd_pct {
            if policy.hard_dd_pct > policy.soft_dd_pct {
                ((policy.hard_dd_pct - dd) / (policy.hard_dd_pct - policy.soft_dd_pct))
                    .clamp(0.0, 1.0)
            } else {
                (policy.soft_dd_pct / dd.max(1e-6)).clamp(0.0, 1.0)
            }
        } else {
            1.0
        };
        weights[i] *= mult;
    }

    // 2-state volatility-regime filter (Calm vs Stressed)
    let regime = if policy.vol_regime_filter {
        classify_market_vol_regime(market_returns, policy.stressed_vol_quantile)
    } else {
        MarketVolRegime::Calm
    };
    if policy.vol_regime_filter && regime == MarketVolRegime::Stressed {
        let scale = policy.stressed_gross_scale.clamp(0.0, 1.0);
        for w in &mut weights {
            *w *= scale;
        }
    }

    (weights, regime)
}

/// Combines multiple recorded strategy backtest runs into an aligned multi-strategy portfolio book
/// strictly over the real intersecting timestamp interval `[overlap_start, overlap_end]` with
/// forward-fill alignment on a uniform clock grid, institutional optimizers (`nalgebra`),
/// periodic rebalance turnover cost modeling, and optional online `DynamicSleevePolicy`.
pub fn combine_backtest_portfolios(
    runs: &[BacktestRunRecord],
    req: &PortfolioCombineRequest,
) -> Result<PortfolioCombineResult> {
    if runs.len() < 2 {
        return Err(anyhow!(
            "Select at least 2 backtest runs to build a combined portfolio"
        ));
    }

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

    let n = runs.len();
    let mut corr = vec![vec![1.0; n]; n];
    for i in 0..n {
        for j in (i + 1)..n {
            let c = pearson_corr(&step_returns[i], &step_returns[j]);
            corr[i][j] = c;
            corr[j][i] = c;
        }
    }

    let (means, cov) = build_shrunk_covariance(&step_returns);
    let span_years = ((overlap_end - overlap_start) as f64 / (365.25 * 86_400.0 * 1e9)).max(1e-3);
    let steps_per_year = ((steps - 1) as f64 / span_years).max(1.0);
    let rf_per_step = req.risk_free_rate_ann / steps_per_year;
    let lo = req.min_weight.clamp(0.0, 1.0 / n as f64);
    let hi = if req.max_weight <= 0.0 {
        1.0
    } else {
        req.max_weight.clamp(1.0 / n as f64, 1.0)
    };

    let target_weights: Vec<f64> = match req.mode {
        AllocationMode::EqualWeight => vec![1.0 / n as f64; n],
        AllocationMode::InverseVolatility => {
            let inv: Vec<f64> = vols.iter().map(|v| 1.0 / *v).collect();
            let sum: f64 = inv.iter().sum();
            let raw: Vec<f64> = inv.into_iter().map(|v| v / sum.max(1e-12)).collect();
            project_box_simplex(&raw, lo, hi)
        }
        AllocationMode::Custom => {
            let mut w: Vec<f64> = (0..n)
                .map(|i| req.custom_weights.get(i).copied().unwrap_or(1.0).max(0.0))
                .collect();
            let sum: f64 = w.iter().sum();
            if sum <= 1e-12 {
                vec![1.0 / n as f64; n]
            } else {
                for x in &mut w {
                    *x /= sum;
                }
                w
            }
        }
        AllocationMode::MinVariance => solve_min_variance(&cov, lo, hi),
        AllocationMode::MaxSharpe => solve_max_sharpe(&means, &cov, rf_per_step, lo, hi),
        AllocationMode::MinCvar => solve_min_cvar(&step_returns, 0.95, lo, hi),
        AllocationMode::Hrp => solve_hrp(&corr, &cov, lo, hi),
    };

    // Simulate combined equity curve with optional periodic rebalancing & online DynamicSleevePolicy
    let mut combined_equity = Vec::with_capacity(steps);
    let mut eq = req.initial_capital;
    let mut peak = eq;
    let mut active_weights = target_weights.clone();
    let mut sleeve_values: Vec<f64> = active_weights.iter().map(|w| eq * w).collect();
    let mut cash_reserve = (eq - sleeve_values.iter().sum::<f64>()).max(0.0);
    let mut total_turnover = 0.0;
    let mut total_rebal_cost = 0.0;
    let mut rebalance_count = 0usize;
    let cost_rate = req.rebalance_cost_bps.max(0.0) / 10_000.0;

    let dyn_active = req.dynamic_policy.is_active();
    let mut standalone_hwm = vec![1.0_f64; n];
    let mut standalone_dd_pct = vec![0.0_f64; n];
    let mut quarantined = vec![false; n];
    let mut market_rets: Vec<f64> = Vec::with_capacity(steps.saturating_sub(1));
    let mut current_regime = MarketVolRegime::Calm;
    let mut weight_audit_log: Vec<String> = Vec::new();
    let dyn_rebal_every = if req.dynamic_policy.rebalance_interval_bars > 0 {
        req.dynamic_policy.rebalance_interval_bars
    } else if req.rebalance_every_steps > 0 {
        req.rebalance_every_steps
    } else {
        5
    };

    for (s, &ts_ns) in grid_ts.iter().enumerate() {
        if s > 0 {
            let mut mkt_r = 0.0;
            let mut emergency_dd_breach = false;
            for i in 0..n {
                let r_i = step_returns[i][s - 1];
                sleeve_values[i] *= 1.0 + r_i;
                mkt_r += r_i;
                if dyn_active {
                    let w_lvl = wealth_curves[i][s];
                    if w_lvl > standalone_hwm[i] {
                        standalone_hwm[i] = w_lvl;
                    }
                    let dd_i = if standalone_hwm[i] > 1e-9 {
                        ((standalone_hwm[i] - w_lvl) / standalone_hwm[i]) * 100.0
                    } else {
                        0.0
                    };
                    if req.dynamic_policy.hard_dd_pct > 0.0
                        && dd_i >= req.dynamic_policy.hard_dd_pct
                        && !quarantined[i]
                        && active_weights[i] > 1e-6
                    {
                        emergency_dd_breach = true;
                    }
                    standalone_dd_pct[i] = dd_i;
                }
            }
            if dyn_active {
                market_rets.push(mkt_r / n as f64);
            }
            eq = sleeve_values.iter().sum::<f64>() + cash_reserve;

            let should_rebal = if dyn_active {
                (dyn_rebal_every > 0 && s % dyn_rebal_every == 0) || emergency_dd_breach
            } else {
                req.rebalance_every_steps > 0 && s % req.rebalance_every_steps == 0
            };

            if should_rebal && eq > 1e-9 {
                let prev_regime = current_regime;
                if dyn_active {
                    let causal_rets: Vec<Vec<f64>> =
                        step_returns.iter().map(|r| r[..s].to_vec()).collect();
                    let (next_w, reg) = evaluate_dynamic_sleeve_weights(
                        &req.dynamic_policy,
                        &target_weights,
                        &causal_rets,
                        &standalone_dd_pct,
                        &mut quarantined,
                        &market_rets,
                        lo,
                        hi,
                    );
                    let max_w_shift = active_weights
                        .iter()
                        .zip(&next_w)
                        .map(|(a, b)| (a - b).abs())
                        .fold(0.0_f64, f64::max);
                    current_regime = reg;
                    if max_w_shift > 1e-4 || current_regime != prev_regime {
                        let summary: Vec<String> = runs
                            .iter()
                            .enumerate()
                            .map(|(idx, r)| {
                                format!(
                                    "{}={:.1}%(dd={:.1}%{})",
                                    r.project_name,
                                    next_w[idx] * 100.0,
                                    standalone_dd_pct[idx],
                                    if quarantined[idx] { ",QUARANTINED" } else { "" }
                                )
                            })
                            .collect();
                        weight_audit_log.push(format!(
                            "[SLEEVE_ALLOC] step={} regime={:?} weights=[{}]",
                            s,
                            current_regime,
                            summary.join(", ")
                        ));
                    }
                    active_weights = next_w;
                }

                let mut l1_diff = 0.0;
                let prev_cash_w = cash_reserve / eq;
                let next_cash_w = (1.0 - active_weights.iter().sum::<f64>()).max(0.0);
                for i in 0..n {
                    let drifted_w = sleeve_values[i] / eq;
                    l1_diff += (active_weights[i] - drifted_w).abs();
                }
                l1_diff += (next_cash_w - prev_cash_w).abs();
                let one_way_to = 0.5 * l1_diff;
                if one_way_to > 1e-5 {
                    let cost = eq * one_way_to * cost_rate;
                    eq = (eq - cost).max(0.0);
                    total_turnover += one_way_to * 100.0;
                    total_rebal_cost += cost;
                    rebalance_count += 1;
                    for i in 0..n {
                        sleeve_values[i] = eq * active_weights[i];
                    }
                    cash_reserve = (eq - sleeve_values.iter().sum::<f64>()).max(0.0);
                }
            }
        }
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
            cash: cash_reserve,
            drawdown_pct: dd,
            benchmark: None,
        });
    }

    let metrics = compute_metrics(
        req.initial_capital,
        &combined_equity,
        &[],
        &[],
        total_rebal_cost,
        0.0,
        total_turnover * req.initial_capital / 100.0,
        steps,
        steps,
    );

    let mut avg_standalone_dd = 0.0;
    let mut allocations = Vec::with_capacity(n);
    let mut final_sleeve_weights = BTreeMap::new();
    for (i, r) in runs.iter().enumerate() {
        avg_standalone_dd += target_weights[i] * r.metrics.max_drawdown_pct;
        let primary_symbol = r
            .parameters
            .get("symbol")
            .or_else(|| r.parameters.get("leg_a"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_uppercase())
            .or_else(|| r.chart_bars.first().map(|b| b.symbol.to_uppercase()))
            .or_else(|| r.fills.first().map(|f| f.symbol.to_uppercase()))
            .or_else(|| r.orders.first().map(|o| o.symbol.to_uppercase()))
            .unwrap_or_default();
        let reported_w = if dyn_active {
            active_weights[i]
        } else {
            target_weights[i]
        };
        final_sleeve_weights.insert(r.project_name.clone(), reported_w);
        allocations.push(StrategyAllocationItem {
            run_id: r.id.clone(),
            project_id: r.project_id.clone(),
            project_name: r.project_name.clone(),
            primary_symbol,
            weight: reported_w,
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
        total_turnover_pct: total_turnover,
        total_rebalance_cost_usd: total_rebal_cost,
        rebalance_count,
        final_sleeve_weights,
        vol_regime: current_regime,
        weight_audit_log,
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
            algo_orders: Vec::new(),
            ipc_round_trips: 0,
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
                min_weight: 0.0,
                max_weight: 1.0,
                rebalance_every_steps: 0,
                rebalance_cost_bps: 5.0,
                risk_free_rate_ann: 0.0,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("non-overlapping"));
    }

    #[test]
    fn aligns_overlapping_runs_by_timestamp_with_forward_fill() {
        let day = 86_400_000_000_000i64;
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
                min_weight: 0.0,
                max_weight: 1.0,
                rebalance_every_steps: 0,
                rebalance_cost_bps: 5.0,
                risk_free_rate_ann: 0.0,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(res.combined_equity.first().unwrap().ts_ns, 4 * day);
        assert_eq!(res.combined_equity.last().unwrap().ts_ns, 10 * day);
        assert!(res.correlation_matrix[0][1] > 0.99);
    }

    #[test]
    fn institutional_solvers_respect_constraints_and_rebalance_costs() {
        let day = 86_400_000_000_000i64;
        let r_low_vol = mock_run(
            "bond",
            (0..=60)
                .map(|d| {
                    (
                        d * day,
                        100.0 * (1.0 + 0.001 * d as f64 + (d as f64 * 0.7).sin() * 0.001),
                    )
                })
                .collect(),
        );
        let r_high_vol = mock_run(
            "eq",
            (0..=60)
                .map(|d| {
                    (
                        d * day,
                        100.0 * (1.0 + 0.002 * d as f64 + (d as f64 * 0.7).cos() * 0.04),
                    )
                })
                .collect(),
        );
        let r_neg = mock_run(
            "hedge",
            (0..=60)
                .map(|d| {
                    (
                        d * day,
                        100.0 * (1.0 + 0.0008 * d as f64 - (d as f64 * 0.7).cos() * 0.035),
                    )
                })
                .collect(),
        );

        for mode in [
            AllocationMode::MinVariance,
            AllocationMode::MaxSharpe,
            AllocationMode::MinCvar,
            AllocationMode::Hrp,
        ] {
            let res = combine_backtest_portfolios(
                &[r_low_vol.clone(), r_high_vol.clone(), r_neg.clone()],
                &PortfolioCombineRequest {
                    run_ids: vec!["bond".into(), "eq".into(), "hedge".into()],
                    mode,
                    custom_weights: Vec::new(),
                    initial_capital: 100_000.0,
                    min_weight: 0.1,
                    max_weight: 0.65,
                    rebalance_every_steps: 5,
                    rebalance_cost_bps: 10.0,
                    risk_free_rate_ann: 0.02,
                    ..Default::default()
                },
            )
            .unwrap();
            let sum_w: f64 = res.allocations.iter().map(|a| a.weight).sum();
            assert!(
                (sum_w - 1.0).abs() < 1e-6,
                "{mode:?} weights must sum to 1, got {sum_w}"
            );
            for a in &res.allocations {
                assert!(
                    a.weight >= 0.099 && a.weight <= 0.651,
                    "{mode:?} violated box constraints: {}",
                    a.weight
                );
            }
            assert!(res.rebalance_count > 0);
            assert!(res.total_rebalance_cost_usd > 0.0);
        }
    }

    #[test]
    fn v360_dynamic_sleeve_policy_rolling_hrp_drawdown_throttle_and_stressed_regime() {
        let day = 86_400_000_000_000i64;
        // Sleeve A: steady positive drift + low volatility
        let s_steady = mock_run(
            "steady_alpha",
            (0..=50)
                .map(|d| {
                    let shock = if d >= 42 {
                        ((d as f64) * 1.7).sin() * 0.09
                    } else {
                        ((d as f64) * 0.5).sin() * 0.002
                    };
                    (d * day, 100.0 * (1.0 + 0.004 * d as f64 + shock))
                })
                .collect(),
        );
        // Sleeve B: collapses by > 18% starting at day 15 -> must get throttled & quarantined!
        let s_losing = mock_run(
            "failing_sleeve",
            (0..=50)
                .map(|d| {
                    let eq = if d < 15 {
                        100.0 + 0.2 * d as f64
                    } else {
                        (103.0 - (d - 14) as f64 * 1.1).max(60.0)
                    };
                    (d * day, eq)
                })
                .collect(),
        );
        // Sleeve C: defensive uncorrelated sleeve
        let s_defensive = mock_run(
            "defensive_carry",
            (0..=50)
                .map(|d| {
                    (
                        d * day,
                        100.0 * (1.0 + 0.002 * d as f64 + ((d as f64) * 0.3).cos() * 0.003),
                    )
                })
                .collect(),
        );

        let static_res = combine_backtest_portfolios(
            &[s_steady.clone(), s_losing.clone(), s_defensive.clone()],
            &PortfolioCombineRequest {
                run_ids: vec![
                    "steady_alpha".into(),
                    "failing_sleeve".into(),
                    "defensive_carry".into(),
                ],
                mode: AllocationMode::EqualWeight,
                rebalance_every_steps: 5,
                ..Default::default()
            },
        )
        .unwrap();

        let dyn_res = combine_backtest_portfolios(
            &[s_steady, s_losing, s_defensive],
            &PortfolioCombineRequest {
                run_ids: vec![
                    "steady_alpha".into(),
                    "failing_sleeve".into(),
                    "defensive_carry".into(),
                ],
                mode: AllocationMode::EqualWeight,
                dynamic_policy: DynamicSleevePolicy {
                    mode: DynamicAllocationMode::RollingHrp,
                    lookback_bars: 15,
                    rebalance_interval_bars: 5,
                    rebalance_interval_secs: 1,
                    kelly_fraction: 0.25,
                    soft_dd_pct: 5.0,
                    hard_dd_pct: 12.0,
                    recovery_dd_pct: Some(3.0),
                    vol_regime_filter: true,
                    stressed_vol_quantile: 0.75,
                    stressed_gross_scale: 0.50,
                },
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(
            dyn_res.final_sleeve_weights["failing_sleeve"], 0.0,
            "Losing sleeve breaching hard_dd_pct=12% must be quarantined at 0.0: {:?}",
            dyn_res.final_sleeve_weights
        );
        assert!(
            !dyn_res.weight_audit_log.is_empty()
                && dyn_res
                    .weight_audit_log
                    .iter()
                    .any(|l| l.contains("QUARANTINED")),
            "Audit log must record sleeve quarantine: {:?}",
            dyn_res.weight_audit_log
        );
        assert_eq!(
            dyn_res.vol_regime,
            MarketVolRegime::Stressed,
            "Late-sample volatility spike should classify end state as Stressed"
        );
        let total_gross: f64 = dyn_res.final_sleeve_weights.values().sum();
        assert!(
            total_gross <= 0.5001,
            "Stressed regime gross scale 0.50 must cap gross sleeve allocation <= 0.50, got {total_gross}"
        );
        assert!(
            dyn_res.metrics.final_equity > static_res.metrics.final_equity,
            "Dynamic drawdown-quarantining HRP allocator ({}) should outperform static equal-weight ({})",
            dyn_res.metrics.final_equity,
            static_res.metrics.final_equity
        );
    }
}
