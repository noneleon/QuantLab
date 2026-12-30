use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::contracts::GicsSector;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum EquityMandateMode {
    #[default]
    LongOnly,
    DollarNeutralLongShort,
    ActiveExtension13030,
    BenchmarkRelative,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct EquityBasketAssetInput {
    pub symbol: String,
    pub alpha: f64,
    #[serde(default = "default_one")]
    pub beta: f64,
    pub sector: GicsSector,
    /// Trailing average daily dollar volume (ADV) in base currency.
    pub adv_usd: Option<f64>,
    /// Previous holding weight (signed fraction of equity).
    pub prev_weight: f64,
    /// Benchmark constituent weight (used by `BenchmarkRelative`).
    pub benchmark_weight: f64,
    /// Annualized asset return volatility (used when full covariance matrix is omitted).
    #[serde(default = "default_vol")]
    pub volatility: f64,
}

fn default_one() -> f64 {
    1.0
}
fn default_vol() -> f64 {
    0.20
}
fn default_risk_aversion() -> f64 {
    1.0
}
fn default_capital() -> f64 {
    1_000_000.0
}
fn default_gross_leverage() -> f64 {
    2.0
}
fn default_min_weight() -> f64 {
    -0.10
}
fn default_max_weight() -> f64 {
    0.10
}
fn default_max_sector_net() -> f64 {
    0.15
}
fn default_max_sector_gross() -> f64 {
    0.50
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CovarianceModel {
    Diagonal,
    #[default]
    LedoitWolf,
    BarraFactor,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EquityBasketOptimizeRequest {
    pub mandate: EquityMandateMode,
    pub assets: Vec<EquityBasketAssetInput>,
    /// Optional symmetric N x N annualized covariance matrix aligned with `assets`.
    #[serde(default)]
    pub covariance: Option<Vec<Vec<f64>>>,
    /// Optional aligned per-symbol simple return series used when `covariance` is omitted.
    #[serde(default)]
    pub returns: Option<BTreeMap<String, Vec<f64>>>,
    /// Covariance estimator applied when `covariance` is omitted and `returns` has >= 20 bars.
    #[serde(default)]
    pub covariance_model: CovarianceModel,
    #[serde(default = "default_risk_aversion")]
    pub risk_aversion: f64,
    #[serde(default = "default_capital")]
    pub capital_usd: f64,
    /// Target gross leverage (`sum(|w|)`) for `DollarNeutralLongShort` (default `2.0` for 100/100).
    #[serde(default = "default_gross_leverage")]
    pub gross_leverage: f64,
    #[serde(default = "default_min_weight")]
    pub min_weight: f64,
    #[serde(default = "default_max_weight")]
    pub max_weight: f64,
    #[serde(default = "default_max_sector_net")]
    pub max_sector_net_weight: f64,
    #[serde(default = "default_max_sector_gross")]
    pub max_sector_gross_weight: f64,
    #[serde(default)]
    pub min_portfolio_beta: Option<f64>,
    #[serde(default)]
    pub max_portfolio_beta: Option<f64>,
    /// L1 turnover penalty coefficient lambda applied to `sum(|w_i - w_prev_i|)`.
    #[serde(default)]
    pub turnover_penalty: f64,
    /// Maximum fraction of ADV tradable per rebalance (`|dw_i| * capital <= max_adv_pct * adv_usd`).
    #[serde(default)]
    pub max_adv_pct: Option<f64>,
}

impl Default for EquityBasketOptimizeRequest {
    fn default() -> Self {
        Self {
            mandate: EquityMandateMode::DollarNeutralLongShort,
            assets: Vec::new(),
            covariance: None,
            returns: None,
            covariance_model: CovarianceModel::LedoitWolf,
            risk_aversion: 1.0,
            capital_usd: 1_000_000.0,
            gross_leverage: 2.0,
            min_weight: -0.10,
            max_weight: 0.10,
            max_sector_net_weight: 0.15,
            max_sector_gross_weight: 0.50,
            min_portfolio_beta: None,
            max_portfolio_beta: None,
            turnover_penalty: 0.0,
            max_adv_pct: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EquityBasketOptimizeResult {
    pub mandate: EquityMandateMode,
    pub weights: BTreeMap<String, f64>,
    pub sector_net_exposures: BTreeMap<String, f64>,
    pub sector_gross_exposures: BTreeMap<String, f64>,
    pub gross_exposure: f64,
    pub net_exposure: f64,
    pub long_exposure: f64,
    pub short_exposure: f64,
    pub portfolio_beta: f64,
    pub expected_alpha: f64,
    pub estimated_turnover: f64,
    pub estimated_tracking_error: f64,
    pub iterations: usize,
    pub converged: bool,
    pub warnings: Vec<String>,
}

fn project_simplex_box(v: &[f64], lo: &[f64], hi: &[f64], target: f64) -> Vec<f64> {
    let n = v.len();
    if n == 0 {
        return Vec::new();
    }
    let sum_lo: f64 = lo.iter().sum();
    let sum_hi: f64 = hi.iter().sum();
    if sum_lo >= target {
        return lo.to_vec();
    }
    if sum_hi <= target {
        return hi.to_vec();
    }
    let mut lam_lo = f64::INFINITY;
    let mut lam_hi = f64::NEG_INFINITY;
    for i in 0..n {
        lam_lo = lam_lo.min(v[i] - hi[i]);
        lam_hi = lam_hi.max(v[i] - lo[i]);
    }
    lam_lo -= 1.0;
    lam_hi += 1.0;
    for _ in 0..64 {
        let mid = 0.5 * (lam_lo + lam_hi);
        let s: f64 = (0..n).map(|i| (v[i] - mid).clamp(lo[i], hi[i])).sum();
        if s > target {
            lam_lo = mid;
        } else {
            lam_hi = mid;
        }
    }
    let lam = 0.5 * (lam_lo + lam_hi);
    (0..n).map(|i| (v[i] - lam).clamp(lo[i], hi[i])).collect()
}

fn project_long_short_targets(
    w: &mut [f64],
    lo: &[f64],
    hi: &[f64],
    target_long: f64,
    target_short_mag: f64,
) {
    let n = w.len();
    let pos_lo = vec![0.0_f64; n];
    let pos_hi: Vec<f64> = hi.iter().map(|&h| h.max(0.0)).collect();
    let neg_lo = vec![0.0_f64; n];
    let neg_hi: Vec<f64> = lo.iter().map(|&l| (-l).max(0.0)).collect();

    let mut pos_in = vec![0.0_f64; n];
    let mut neg_in = vec![0.0_f64; n];
    for i in 0..n {
        if w[i] >= 0.0 {
            pos_in[i] = w[i];
        } else {
            neg_in[i] = -w[i];
        }
    }
    // Split disjointly by current sign so a single stock is never simultaneously long & short.
    let mut pos_cap = pos_hi.clone();
    let mut neg_cap = neg_hi.clone();
    for i in 0..n {
        if w[i] >= 0.0 && lo[i] <= 0.0 {
            neg_cap[i] = 0.0;
        } else if w[i] < 0.0 && hi[i] >= 0.0 {
            pos_cap[i] = 0.0;
        }
    }
    if pos_cap.iter().sum::<f64>() < target_long {
        pos_cap = pos_hi;
    }
    if neg_cap.iter().sum::<f64>() < target_short_mag {
        neg_cap = neg_hi;
    }
    let pos_out = project_simplex_box(&pos_in, &pos_lo, &pos_cap, target_long);
    let neg_out = project_simplex_box(&neg_in, &neg_lo, &neg_cap, target_short_mag);
    for i in 0..n {
        let p = pos_out[i];
        let m = neg_out[i];
        w[i] = if p >= m { p } else { -m };
        w[i] = w[i].clamp(lo[i], hi[i]);
    }
}

/// Solves a constrained cross-sectional equity basket optimization problem across `LongOnly`,
/// `DollarNeutralLongShort` (e.g. 100/100), `ActiveExtension13030` (+1.30/-0.30), and
/// `BenchmarkRelative` mandates with GICS sector caps, portfolio beta bands, L1 turnover penalty,
/// and per-stock ADV participation bounds.
pub fn optimize_equity_basket(
    req: &EquityBasketOptimizeRequest,
) -> Result<EquityBasketOptimizeResult, String> {
    let n = req.assets.len();
    if n < 2 {
        return Err("Equity basket optimizer requires at least 2 assets".into());
    }
    let mut warnings = Vec::new();
    let cap = req.capital_usd.max(1.0);
    let ra = req.risk_aversion.max(1e-4);
    let gross_target = req.gross_leverage.clamp(0.1, 10.0);
    let to_pen = req.turnover_penalty.max(0.0);
    let max_sec_net = req.max_sector_net_weight.max(0.0);
    let max_sec_gross = req.max_sector_gross_weight.max(0.0);

    // Build per-stock feasible bounds intersecting global box bounds and ADV participation cap.
    let mut lo = Vec::with_capacity(n);
    let mut hi = Vec::with_capacity(n);
    for a in &req.assets {
        let mut l = match req.mandate {
            EquityMandateMode::LongOnly => req.min_weight.max(0.0),
            _ => req.min_weight,
        };
        let mut h = req.max_weight.max(l);
        if let (Some(max_adv), Some(adv)) = (req.max_adv_pct, a.adv_usd) {
            if max_adv.is_finite() && max_adv > 0.0 && adv.is_finite() && adv > 0.0 {
                let max_dw = (max_adv * adv) / cap;
                let adv_lo = a.prev_weight - max_dw;
                let adv_hi = a.prev_weight + max_dw;
                if adv_lo <= h && adv_hi >= l {
                    l = l.max(adv_lo);
                    h = h.min(adv_hi);
                } else {
                    warnings.push(format!(
                        "ADV cap for {} conflicts with box bounds; using global box bounds",
                        a.symbol
                    ));
                }
            }
        }
        lo.push(l);
        hi.push(h);
    }

    // Build variance/covariance matrix (explicit -> rolling returns estimator -> diagonal fallback).
    let cov: Vec<Vec<f64>> = if let Some(ref c) = req.covariance {
        if c.len() == n && c.iter().all(|row| row.len() == n) {
            c.clone()
        } else {
            warnings.push("Provided covariance matrix dimensions did not match asset count; using diagonal volatility covariance".into());
            diag_cov(&req.assets)
        }
    } else if req.covariance_model != CovarianceModel::Diagonal {
        if let Some(ref ret_map) = req.returns {
            let aligned: Vec<Vec<f64>> = req
                .assets
                .iter()
                .map(|a| {
                    ret_map
                        .get(&a.symbol)
                        .or_else(|| ret_map.get(&a.symbol.to_ascii_uppercase()))
                        .cloned()
                        .unwrap_or_default()
                })
                .collect();
            let min_t = aligned.iter().map(Vec::len).min().unwrap_or(0);
            if min_t >= 20 {
                let tail: Vec<Vec<f64>> = aligned
                    .into_iter()
                    .map(|v| {
                        let start = v.len() - min_t;
                        v[start..].to_vec()
                    })
                    .collect();
                match req.covariance_model {
                    CovarianceModel::LedoitWolf => {
                        let (lw, _delta) = estimate_ledoit_wolf_covariance(&tail, 252.0);
                        lw
                    }
                    CovarianceModel::BarraFactor => {
                        let betas: Vec<f64> = req.assets.iter().map(|a| a.beta).collect();
                        let sectors: Vec<GicsSector> =
                            req.assets.iter().map(|a| a.sector).collect();
                        estimate_barra_factor_covariance(&tail, &betas, &sectors, 252.0)
                    }
                    CovarianceModel::Diagonal => diag_cov(&req.assets),
                }
            } else {
                diag_cov(&req.assets)
            }
        } else {
            diag_cov(&req.assets)
        }
    } else {
        diag_cov(&req.assets)
    };
    let max_diag = cov
        .iter()
        .enumerate()
        .map(|(i, r)| r[i].abs())
        .fold(1e-4_f64, f64::max);
    let step = (0.5 / (ra * max_diag.max(1e-4))).clamp(1e-3, 1.0);

    let (target_net, target_long, target_short_mag) = match req.mandate {
        EquityMandateMode::LongOnly => (1.0, 1.0, 0.0),
        EquityMandateMode::DollarNeutralLongShort => (0.0, 0.5 * gross_target, 0.5 * gross_target),
        EquityMandateMode::ActiveExtension13030 => (1.0, 1.30, 0.30),
        EquityMandateMode::BenchmarkRelative => (1.0, 1.0, 0.0),
    };

    // Group indices by GICS sector label.
    let mut sector_groups: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (i, a) in req.assets.iter().enumerate() {
        sector_groups
            .entry(a.sector.as_str().to_string())
            .or_default()
            .push(i);
    }

    // Initialize weights from alpha ranking (or prev/benchmark weights).
    let mut w: Vec<f64> = req
        .assets
        .iter()
        .map(|a| match req.mandate {
            EquityMandateMode::BenchmarkRelative => a.benchmark_weight,
            EquityMandateMode::LongOnly => 1.0 / n as f64,
            _ => a.alpha,
        })
        .collect();
    if matches!(
        req.mandate,
        EquityMandateMode::DollarNeutralLongShort | EquityMandateMode::ActiveExtension13030
    ) {
        let mean_a = w.iter().sum::<f64>() / n as f64;
        for x in &mut w {
            *x -= mean_a;
        }
        project_long_short_targets(&mut w, &lo, &hi, target_long, target_short_mag);
    } else {
        w = project_simplex_box(&w, &lo, &hi, target_net);
    }

    let max_iters = 300usize;
    let mut iters = 0usize;
    let mut converged = false;

    for iter in 0..max_iters {
        iters = iter + 1;
        let prev = w.clone();

        // Gradient of 0.5 * ra * (w - wb)^T Sigma (w - wb) - alpha^T w
        let mut grad = vec![0.0_f64; n];
        for i in 0..n {
            let mut risk_g = 0.0;
            for j in 0..n {
                let ref_w = if req.mandate == EquityMandateMode::BenchmarkRelative {
                    req.assets[j].benchmark_weight
                } else {
                    0.0
                };
                risk_g += cov[i][j] * (w[j] - ref_w);
            }
            grad[i] = ra * risk_g - req.assets[i].alpha;
        }

        // Gradient step + soft-thresholding around prev_weight for L1 turnover penalty
        let mut cand = vec![0.0_f64; n];
        for i in 0..n {
            let raw = w[i] - step * grad[i];
            let pw = req.assets[i].prev_weight;
            let dw = raw - pw;
            let thresh = step * to_pen;
            let shrunk = if dw > thresh {
                pw + (dw - thresh)
            } else if dw < -thresh {
                pw + (dw + thresh)
            } else {
                pw
            };
            cand[i] = shrunk.clamp(lo[i], hi[i]);
        }

        // Sector net & gross exposure projection
        if max_sec_net > 0.0 || max_sec_gross > 0.0 {
            for idxs in sector_groups.values() {
                if max_sec_net > 0.0 {
                    let s_net: f64 = idxs.iter().map(|&i| cand[i]).sum();
                    if s_net.abs() > max_sec_net {
                        let excess = (s_net - s_net.signum() * max_sec_net) / idxs.len() as f64;
                        for &i in idxs {
                            cand[i] = (cand[i] - excess).clamp(lo[i], hi[i]);
                        }
                    }
                }
                if max_sec_gross > 0.0 {
                    let s_gross: f64 = idxs.iter().map(|&i| cand[i].abs()).sum();
                    if s_gross > max_sec_gross && s_gross > 1e-12 {
                        let scale = max_sec_gross / s_gross;
                        for &i in idxs {
                            cand[i] = (cand[i] * scale).clamp(lo[i], hi[i]);
                        }
                    }
                }
            }
        }

        // Mandate projection
        match req.mandate {
            EquityMandateMode::LongOnly | EquityMandateMode::BenchmarkRelative => {
                cand = project_simplex_box(&cand, &lo, &hi, target_net);
            }
            EquityMandateMode::DollarNeutralLongShort | EquityMandateMode::ActiveExtension13030 => {
                project_long_short_targets(&mut cand, &lo, &hi, target_long, target_short_mag);
            }
        }

        // Portfolio beta band adjustment orthogonal to sum(w) = target_net
        if req.min_portfolio_beta.is_some() || req.max_portfolio_beta.is_some() {
            let p_beta: f64 = (0..n).map(|i| cand[i] * req.assets[i].beta).sum();
            let target_b = if let Some(b_min) = req.min_portfolio_beta {
                if p_beta < b_min {
                    Some(b_min)
                } else {
                    req.max_portfolio_beta.filter(|&b_max| p_beta > b_max)
                }
            } else {
                req.max_portfolio_beta.filter(|&b_max| p_beta > b_max)
            };
            if let Some(tb) = target_b {
                let mean_b: f64 = req.assets.iter().map(|a| a.beta).sum::<f64>() / n as f64;
                let dir: Vec<f64> = req.assets.iter().map(|a| a.beta - mean_b).collect();
                let denom: f64 = dir.iter().map(|d| d * d).sum();
                if denom > 1e-9 {
                    let lam = (tb - p_beta) / denom;
                    for i in 0..n {
                        cand[i] = (cand[i] + lam * dir[i]).clamp(lo[i], hi[i]);
                    }
                    match req.mandate {
                        EquityMandateMode::LongOnly | EquityMandateMode::BenchmarkRelative => {
                            cand = project_simplex_box(&cand, &lo, &hi, target_net);
                        }
                        EquityMandateMode::DollarNeutralLongShort
                        | EquityMandateMode::ActiveExtension13030 => {
                            project_long_short_targets(
                                &mut cand,
                                &lo,
                                &hi,
                                target_long,
                                target_short_mag,
                            );
                        }
                    }
                }
            }
        }

        let max_diff = (0..n)
            .map(|i| (cand[i] - prev[i]).abs())
            .fold(0.0_f64, f64::max);
        w = cand;
        if max_diff < 1e-6 && iter >= 5 {
            converged = true;
            break;
        }
    }

    let mut weights = BTreeMap::new();
    let mut sector_net_exposures = BTreeMap::new();
    let mut sector_gross_exposures = BTreeMap::new();
    let mut long_exp = 0.0;
    let mut short_exp = 0.0;
    let mut net_exp = 0.0;
    let mut p_beta = 0.0;
    let mut exp_alpha = 0.0;
    let mut turnover = 0.0;
    for (i, a) in req.assets.iter().enumerate() {
        let sym = a.symbol.trim().to_uppercase();
        let wi = w[i];
        weights.insert(sym, wi);
        if wi >= 0.0 {
            long_exp += wi;
        } else {
            short_exp += -wi;
        }
        net_exp += wi;
        p_beta += wi * a.beta;
        exp_alpha += wi * a.alpha;
        turnover += (wi - a.prev_weight).abs();
        let sec = a.sector.as_str().to_string();
        *sector_net_exposures.entry(sec.clone()).or_insert(0.0) += wi;
        *sector_gross_exposures.entry(sec).or_insert(0.0) += wi.abs();
    }
    let mut te_var = 0.0;
    for i in 0..n {
        for j in 0..n {
            let ai = w[i] - req.assets[i].benchmark_weight;
            let aj = w[j] - req.assets[j].benchmark_weight;
            te_var += ai * cov[i][j] * aj;
        }
    }

    Ok(EquityBasketOptimizeResult {
        mandate: req.mandate,
        weights,
        sector_net_exposures,
        sector_gross_exposures,
        gross_exposure: long_exp + short_exp,
        net_exposure: net_exp,
        long_exposure: long_exp,
        short_exposure: short_exp,
        portfolio_beta: p_beta,
        expected_alpha: exp_alpha,
        estimated_turnover: turnover,
        estimated_tracking_error: te_var.max(0.0).sqrt(),
        iterations: iters,
        converged,
        warnings,
    })
}

fn diag_cov(assets: &[EquityBasketAssetInput]) -> Vec<Vec<f64>> {
    let n = assets.len();
    let mut c = vec![vec![0.0; n]; n];
    for i in 0..n {
        let v = assets[i].volatility.max(0.02);
        c[i][i] = v * v;
    }
    c
}

/// Computes aligned simple return series `(p[t]/p[t-1] - 1)` from equal-or-unequal close price vectors.
pub fn compute_aligned_returns_from_closes(
    closes_by_asset: &[Vec<f64>],
    max_returns: usize,
) -> Vec<Vec<f64>> {
    let min_len = closes_by_asset.iter().map(Vec::len).min().unwrap_or(0);
    if min_len < 2 {
        return vec![Vec::new(); closes_by_asset.len()];
    }
    let ret_len = (min_len - 1).min(max_returns.max(1));
    closes_by_asset
        .iter()
        .map(|prices| {
            let start = prices.len() - (ret_len + 1);
            let mut r = Vec::with_capacity(ret_len);
            for w in prices[start..].windows(2) {
                if w[0].is_finite() && w[1].is_finite() && w[0] > 1e-12 {
                    r.push((w[1] / w[0] - 1.0).clamp(-0.95, 5.0));
                } else {
                    r.push(0.0);
                }
            }
            r
        })
        .collect()
}

fn symmetrize_and_floor_pd(mat: &mut [Vec<f64>], min_var_floor: f64) {
    let n = mat.len();
    for i in 0..n {
        for j in (i + 1)..n {
            let avg = 0.5 * (mat[i][j] + mat[j][i]);
            let clean = if avg.is_finite() { avg } else { 0.0 };
            mat[i][j] = clean;
            mat[j][i] = clean;
        }
        if !mat[i][i].is_finite() || mat[i][i] < min_var_floor {
            mat[i][i] = min_var_floor;
        }
    }
    // Check positive-definiteness via Cholesky probe; add minimal diagonal ridge if needed (e.g. N > T).
    let mut ridge = min_var_floor;
    for _ in 0..12 {
        if is_positive_definite(mat) {
            return;
        }
        for (i, row) in mat.iter_mut().enumerate() {
            row[i] += ridge;
        }
        ridge *= 4.0;
    }
}

fn is_positive_definite(mat: &[Vec<f64>]) -> bool {
    let n = mat.len();
    let mut l = vec![vec![0.0; n]; n];
    for i in 0..n {
        for j in 0..=i {
            let mut s = mat[i][j];
            for k in 0..j {
                s -= l[i][k] * l[j][k];
            }
            if i == j {
                if !s.is_finite() || s <= 1e-12 {
                    return false;
                }
                l[i][j] = s.sqrt();
            } else {
                l[i][j] = s / l[j][j];
            }
        }
    }
    true
}

/// Pure-Rust Ledoit-Wolf (2004) constant-correlation shrinkage covariance estimator.
/// Returns `(annualized_cov, optimal_shrinkage_delta)` where `delta in [0, 1]`.
/// Guaranteed symmetric positive-definite even when asset count `N > T` observations.
pub fn estimate_ledoit_wolf_covariance(
    returns_by_asset: &[Vec<f64>],
    annualization: f64,
) -> (Vec<Vec<f64>>, f64) {
    let n = returns_by_asset.len();
    if n == 0 {
        return (Vec::new(), 1.0);
    }
    let t = returns_by_asset.iter().map(Vec::len).min().unwrap_or(0);
    let ann = annualization.max(1.0);
    let min_floor = 1e-6 * ann;
    if t < 2 {
        let mut id = vec![vec![0.0; n]; n];
        for (i, row) in id.iter_mut().enumerate() {
            row[i] = 0.04 * ann / 252.0;
        }
        return (id, 1.0);
    }

    // Center each asset series over the aligned trailing T observations.
    let mut means = vec![0.0; n];
    let mut centered: Vec<Vec<f64>> = Vec::with_capacity(n);
    for (i, series) in returns_by_asset.iter().enumerate() {
        let start = series.len() - t;
        let slice = &series[start..];
        let m = slice.iter().copied().sum::<f64>() / t as f64;
        means[i] = m;
        centered.push(slice.iter().map(|&x| x - m).collect());
    }

    // Sample covariance S = (1/T) X X^T
    let mut sample = vec![vec![0.0; n]; n];
    let mut vars = vec![0.0; n];
    let mut stds = vec![0.0; n];
    for i in 0..n {
        for j in i..n {
            let mut acc = 0.0;
            for k in 0..t {
                acc += centered[i][k] * centered[j][k];
            }
            let c = acc / t as f64;
            sample[i][j] = c;
            sample[j][i] = c;
        }
        vars[i] = sample[i][i].max(1e-12);
        stds[i] = vars[i].sqrt();
    }

    // Constant-correlation shrinkage target F
    let mut sum_corr = 0.0;
    let mut pair_count = 0usize;
    for i in 0..n {
        for j in (i + 1)..n {
            let r = (sample[i][j] / (stds[i] * stds[j])).clamp(-0.999, 0.999);
            sum_corr += r;
            pair_count += 1;
        }
    }
    let r_bar = if pair_count > 0 {
        (sum_corr / pair_count as f64).clamp(-0.95, 0.95)
    } else {
        0.0
    };
    let mut target = vec![vec![0.0; n]; n];
    for i in 0..n {
        for j in 0..n {
            target[i][j] = if i == j {
                vars[i]
            } else {
                r_bar * stds[i] * stds[j]
            };
        }
    }

    // Ledoit-Wolf asymptotic shrinkage parameters: pi_hat, rho_hat, gamma_hat
    let mut pi_hat = 0.0;
    let mut pi_mat = vec![vec![0.0; n]; n];
    for i in 0..n {
        for j in 0..n {
            let mut acc = 0.0;
            for k in 0..t {
                let d = centered[i][k] * centered[j][k] - sample[i][j];
                acc += d * d;
            }
            let p_ij = acc / t as f64;
            pi_mat[i][j] = p_ij;
            pi_hat += p_ij;
        }
    }

    let mut rho_hat = 0.0;
    for i in 0..n {
        rho_hat += pi_mat[i][i];
        for j in 0..n {
            if i == j {
                continue;
            }
            let mut theta_ii_ij = 0.0;
            let mut theta_jj_ij = 0.0;
            for k in 0..t {
                let xij = centered[i][k] * centered[j][k] - sample[i][j];
                let xii = centered[i][k] * centered[i][k] - sample[i][i];
                let xjj = centered[j][k] * centered[j][k] - sample[j][j];
                theta_ii_ij += xii * xij;
                theta_jj_ij += xjj * xij;
            }
            theta_ii_ij /= t as f64;
            theta_jj_ij /= t as f64;
            let ratio = stds[j] / stds[i];
            let ratio_inv = stds[i] / stds[j];
            rho_hat += 0.5 * r_bar * (ratio * theta_ii_ij + ratio_inv * theta_jj_ij);
        }
    }

    let mut gamma_hat = 0.0;
    for i in 0..n {
        for j in 0..n {
            let d = target[i][j] - sample[i][j];
            gamma_hat += d * d;
        }
    }

    let delta = if t >= 2 && gamma_hat > 1e-18 {
        let kappa = (pi_hat - rho_hat) / gamma_hat;
        (kappa / t as f64).clamp(0.0, 1.0)
    } else {
        1.0
    };
    // Enforce stronger shrinkage when N >= T so matrix stays well-conditioned.
    let delta_eff = if n >= t { delta.max(0.25) } else { delta };

    let mut shrunk = vec![vec![0.0; n]; n];
    for i in 0..n {
        for j in 0..n {
            shrunk[i][j] = (delta_eff * target[i][j] + (1.0 - delta_eff) * sample[i][j]) * ann;
        }
    }
    symmetrize_and_floor_pd(&mut shrunk, min_floor.max(1e-6));
    (shrunk, delta_eff)
}

fn solve_linear_system(a: &[Vec<f64>], b: &[f64]) -> Vec<f64> {
    let n = b.len();
    let mut mat = a.to_vec();
    let mut rhs = b.to_vec();
    for i in 0..n {
        let mut piv = i;
        let mut best = mat[i][i].abs();
        for (r, row) in mat.iter().enumerate().skip(i + 1) {
            if row[i].abs() > best {
                best = row[i].abs();
                piv = r;
            }
        }
        if piv != i {
            mat.swap(i, piv);
            rhs.swap(i, piv);
        }
        let diag = mat[i][i];
        if diag.abs() < 1e-12 {
            continue;
        }
        for r in (i + 1)..n {
            let factor = mat[r][i] / diag;
            mat[r][i] = 0.0;
            for c in (i + 1)..n {
                let v = mat[i][c];
                mat[r][c] -= factor * v;
            }
            rhs[r] -= factor * rhs[i];
        }
    }
    let mut x = vec![0.0; n];
    for i in (0..n).rev() {
        let mut s = rhs[i];
        for c in (i + 1)..n {
            s -= mat[i][c] * x[c];
        }
        let diag = mat[i][i];
        x[i] = if diag.abs() > 1e-12 { s / diag } else { 0.0 };
    }
    x
}

/// Structured Barra-style factor covariance estimator: `Sigma = B F B^T + D`,
/// where `B` contains `[market_beta, GICS_sector_dummies...]`, `F` is shrunk factor covariance,
/// and `D` is strictly positive idiosyncratic diagonal variance.
pub fn estimate_barra_factor_covariance(
    returns_by_asset: &[Vec<f64>],
    asset_betas: &[f64],
    asset_sectors: &[GicsSector],
    annualization: f64,
) -> Vec<Vec<f64>> {
    let n = returns_by_asset.len();
    if n == 0 {
        return Vec::new();
    }
    let t = returns_by_asset.iter().map(Vec::len).min().unwrap_or(0);
    let ann = annualization.max(1.0);
    if t < 3 || n < 2 {
        return estimate_ledoit_wolf_covariance(returns_by_asset, ann).0;
    }

    // Collect distinct active GICS sectors present in the basket.
    let mut sectors_present: Vec<GicsSector> = Vec::new();
    for &s in asset_sectors {
        if s != GicsSector::Unknown && !sectors_present.contains(&s) {
            sectors_present.push(s);
        }
    }
    let k = 1 + sectors_present.len(); // Factor 0: Market Beta; 1..k: Sector dummies
    let mut b_mat = vec![vec![0.0; k]; n];
    for (i, row) in b_mat.iter_mut().enumerate() {
        let beta = asset_betas.get(i).copied().unwrap_or(1.0);
        row[0] = if beta.is_finite() && beta.abs() > 1e-4 {
            beta
        } else {
            1.0
        };
        if let Some(&sec) = asset_sectors.get(i) {
            if let Some(pos) = sectors_present.iter().position(|&s| s == sec) {
                row[1 + pos] = 1.0;
            }
        }
    }

    // Precompute ridge normal matrix (B^T B + lambda I)
    let mut btb = vec![vec![0.0; k]; k];
    for i in 0..k {
        for j in 0..k {
            let mut s = 0.0;
            for row in &b_mat {
                s += row[i] * row[j];
            }
            btb[i][j] = s;
        }
        btb[i][i] += 0.25; // Ridge stabilization when assets < sectors or collinear
    }

    // Estimate cross-sectional factor returns f_t and residuals e_{i,t} for each bar t.
    let mut factor_returns: Vec<Vec<f64>> = vec![Vec::with_capacity(t); k];
    let mut resid_sq = vec![0.0; n];
    let mut resid_sum = vec![0.0; n];
    for step in 0..t {
        let mut btr = vec![0.0; k];
        for f in 0..k {
            let mut s = 0.0;
            for i in 0..n {
                let start = returns_by_asset[i].len() - t;
                s += b_mat[i][f] * returns_by_asset[i][start + step];
            }
            btr[f] = s;
        }
        let ft = solve_linear_system(&btb, &btr);
        for f in 0..k {
            factor_returns[f].push(ft[f]);
        }
        for i in 0..n {
            let start = returns_by_asset[i].len() - t;
            let ret = returns_by_asset[i][start + step];
            let pred: f64 = (0..k).map(|f| b_mat[i][f] * ft[f]).sum();
            let e = ret - pred;
            resid_sum[i] += e;
            resid_sq[i] += e * e;
        }
    }

    // Shrink factor covariance F via Ledoit-Wolf and add idiosyncratic diagonal variance D.
    let (f_cov, _) = estimate_ledoit_wolf_covariance(&factor_returns, ann);
    let mut sigma = vec![vec![0.0; n]; n];
    for i in 0..n {
        for j in 0..n {
            let mut acc = 0.0;
            for p in 0..k {
                for q in 0..k {
                    acc += b_mat[i][p] * f_cov[p][q] * b_mat[j][q];
                }
            }
            sigma[i][j] = acc;
        }
        let mean_e = resid_sum[i] / t as f64;
        let var_e = ((resid_sq[i] / t as f64) - mean_e * mean_e).max(1e-6);
        sigma[i][i] += var_e * ann;
    }
    symmetrize_and_floor_pd(&mut sigma, 1e-6);
    sigma
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dollar_neutral_and_130_30_satisfy_mandates_and_adv_bounds() {
        let assets = vec![
            EquityBasketAssetInput {
                symbol: "A".into(),
                alpha: 0.08,
                beta: 1.4,
                sector: GicsSector::InformationTechnology,
                adv_usd: Some(500_000.0),
                prev_weight: 0.0,
                benchmark_weight: 0.25,
                volatility: 0.25,
            },
            EquityBasketAssetInput {
                symbol: "B".into(),
                alpha: 0.05,
                beta: 1.0,
                sector: GicsSector::HealthCare,
                adv_usd: Some(5_000_000.0),
                prev_weight: 0.0,
                benchmark_weight: 0.25,
                volatility: 0.20,
            },
            EquityBasketAssetInput {
                symbol: "C".into(),
                alpha: -0.04,
                beta: 0.8,
                sector: GicsSector::Utilities,
                adv_usd: Some(5_000_000.0),
                prev_weight: 0.0,
                benchmark_weight: 0.25,
                volatility: 0.15,
            },
            EquityBasketAssetInput {
                symbol: "D".into(),
                alpha: -0.07,
                beta: 1.2,
                sector: GicsSector::Energy,
                adv_usd: Some(5_000_000.0),
                prev_weight: 0.0,
                benchmark_weight: 0.25,
                volatility: 0.28,
            },
        ];
        let dn = optimize_equity_basket(&EquityBasketOptimizeRequest {
            mandate: EquityMandateMode::DollarNeutralLongShort,
            assets: assets.clone(),
            gross_leverage: 2.0,
            min_weight: -0.85,
            max_weight: 0.85,
            max_sector_net_weight: 0.85,
            max_sector_gross_weight: 0.85,
            capital_usd: 1_000_000.0,
            max_adv_pct: Some(0.40), // caps A at |w| <= 0.20!
            ..Default::default()
        })
        .unwrap();
        assert!(dn.net_exposure.abs() < 1e-3);
        assert!((dn.gross_exposure - 2.0).abs() < 1e-2);
        assert!(dn.weights["A"] <= 0.20 + 1e-6);
        assert!(dn.weights["A"] > dn.weights["D"]);

        let ext = optimize_equity_basket(&EquityBasketOptimizeRequest {
            mandate: EquityMandateMode::ActiveExtension13030,
            assets,
            min_weight: -0.40,
            max_weight: 0.90,
            max_sector_net_weight: 1.0,
            max_sector_gross_weight: 1.0,
            ..Default::default()
        })
        .unwrap();
        assert!((ext.net_exposure - 1.0).abs() < 1e-2);
        assert!((ext.long_exposure - 1.30).abs() < 1e-2);
        assert!((ext.short_exposure - 0.30).abs() < 1e-2);
    }

    #[test]
    fn v350_ledoit_wolf_and_barra_covariance_are_pd_even_when_n_exceeds_t() {
        // Construct N = 8 assets over only T = 5 observations (singular sample covariance!).
        let returns: Vec<Vec<f64>> = (0..8)
            .map(|i| {
                (0..5)
                    .map(|t| {
                        let base = 0.01 * ((t as f64) - 2.0);
                        let noise = 0.004 * (((i * 7 + t * 13) % 5) as f64 - 2.0);
                        base + noise
                    })
                    .collect()
            })
            .collect();
        let (lw, delta) = estimate_ledoit_wolf_covariance(&returns, 252.0);
        assert_eq!(lw.len(), 8);
        assert!((0.0..=1.0).contains(&delta));
        assert!(
            is_positive_definite(&lw),
            "Ledoit-Wolf matrix must remain strictly positive-definite when N > T"
        );

        let betas = vec![1.2, 1.1, 0.9, 0.8, 1.3, 1.0, 0.7, 1.15];
        let sectors = vec![
            GicsSector::InformationTechnology,
            GicsSector::InformationTechnology,
            GicsSector::HealthCare,
            GicsSector::HealthCare,
            GicsSector::Financials,
            GicsSector::Energy,
            GicsSector::Utilities,
            GicsSector::Industrials,
        ];
        let barra = estimate_barra_factor_covariance(&returns, &betas, &sectors, 252.0);
        assert_eq!(barra.len(), 8);
        assert!(
            is_positive_definite(&barra),
            "Barra factor covariance matrix must remain strictly positive-definite when N > T"
        );

        // Verify correlated assets get penalized relative to uncorrelated assets.
        let r_a: Vec<f64> = (0..30).map(|t| 0.02 * (t as f64 * 0.4).sin()).collect();
        let r_b: Vec<f64> = r_a.iter().map(|&x| x * 0.98).collect();
        let r_c: Vec<f64> = (0..30).map(|t| 0.02 * (t as f64 * 0.4).cos()).collect();
        let mut ret_map = BTreeMap::new();
        ret_map.insert("A".into(), r_a);
        ret_map.insert("B".into(), r_b);
        ret_map.insert("C".into(), r_c);
        let res = optimize_equity_basket(&EquityBasketOptimizeRequest {
            mandate: EquityMandateMode::LongOnly,
            assets: vec![
                EquityBasketAssetInput {
                    symbol: "A".into(),
                    alpha: 0.05,
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "B".into(),
                    alpha: 0.05,
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "C".into(),
                    alpha: 0.05,
                    ..Default::default()
                },
            ],
            returns: Some(ret_map),
            covariance_model: CovarianceModel::LedoitWolf,
            risk_aversion: 8.0,
            max_weight: 0.80,
            max_sector_net_weight: 1.0,
            max_sector_gross_weight: 1.0,
            ..Default::default()
        })
        .unwrap();
        assert!(
            res.weights["C"] > res.weights["A"] + 0.02,
            "Uncorrelated asset C must receive higher weight than correlated pair (A, B): {:?}",
            res.weights
        );
    }
}
