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
    /// Benchmark constituent weight (used by `BenchmarkRelative` and Black-Litterman fallback).
    pub benchmark_weight: f64,
    /// Annualized asset return volatility (used when full covariance matrix is omitted).
    #[serde(default = "default_vol")]
    pub volatility: f64,
    /// Optional annualized stock-borrow fee rate in basis points applied when `weight < 0.0`.
    #[serde(default)]
    pub borrow_rate_bps: Option<f64>,
    /// Open short-term unrealized gain/loss on existing holding in bps of position value (`< 0` = tax loss).
    #[serde(default)]
    pub unrealized_st_gain_bps: f64,
    /// Open long-term unrealized gain/loss on existing holding in bps of position value (`< 0` = tax loss).
    #[serde(default)]
    pub unrealized_lt_gain_bps: f64,
    /// True when selling at a loss or buying replacement shares would violate the IRS 30-day Wash-Sale rule.
    #[serde(default)]
    pub wash_sale_restricted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BlackLittermanView {
    /// Pick-matrix row `P_k`: `symbol -> weight` (e.g. `{"AAPL": 1.0}` or `{"AAPL": 1.0, "MSFT": -1.0}`).
    pub assets: BTreeMap<String, f64>,
    /// Expected annualized excess return `Q_k` of the view portfolio.
    pub expected_return: f64,
    /// Explicit view error variance `Omega_kk` (`>= 0`; very large / `inf` collapses to equilibrium `Pi`).
    pub variance: Option<f64>,
    /// Optional Idzorek/He-Litterman confidence in `(0.0, 1.0]` used when `variance` is `None`.
    pub confidence: Option<f64>,
}

impl Default for BlackLittermanView {
    fn default() -> Self {
        Self {
            assets: BTreeMap::new(),
            expected_return: 0.0,
            variance: None,
            confidence: None,
        }
    }
}

fn default_bl_tau() -> f64 {
    0.05
}
fn default_bl_delta() -> f64 {
    2.5
}
fn default_st_tax_rate() -> f64 {
    0.37
}
fn default_lt_tax_rate() -> f64 {
    0.20
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BlackLittermanSpec {
    /// Scalar uncertainty on prior equilibrium covariance `tau * Sigma` (default `0.05`).
    #[serde(default = "default_bl_tau")]
    pub tau: f64,
    /// Market risk-aversion coefficient `delta` in `Pi = delta * Sigma * w_mkt` (default `2.5`).
    #[serde(default = "default_bl_delta")]
    pub risk_aversion_delta: f64,
    /// Optional market-capitalization weights `symbol -> weight` (falls back to benchmark or `1/N`).
    #[serde(default)]
    pub market_weights: BTreeMap<String, f64>,
    /// Investor or factor views `(P, Q, Omega)`.
    #[serde(default)]
    pub views: Vec<BlackLittermanView>,
    /// Optional additive weight on raw `asset.alpha` on top of posterior `mu_BL` (default `0.0`).
    #[serde(default)]
    pub alpha_blend_weight: f64,
}

impl Default for BlackLittermanSpec {
    fn default() -> Self {
        Self {
            tau: default_bl_tau(),
            risk_aversion_delta: default_bl_delta(),
            market_weights: BTreeMap::new(),
            views: Vec::new(),
            alpha_blend_weight: 0.0,
        }
    }
}

fn solve_small_dense_linear_system(a_in: &[Vec<f64>], b_in: &[f64]) -> Vec<f64> {
    let m = b_in.len();
    if m == 0 || a_in.len() != m {
        return Vec::new();
    }
    let mut aug = vec![vec![0.0_f64; m + 1]; m];
    let mut diag_scale = 0.0_f64;
    for i in 0..m {
        for j in 0..m {
            aug[i][j] = a_in[i][j];
            if i == j {
                diag_scale = diag_scale.max(a_in[i][j].abs());
            }
        }
        aug[i][m] = b_in[i];
    }
    let ridge = (diag_scale * 1e-14).max(1e-15);
    for col in 0..m {
        let mut piv = col;
        let mut best = aug[col][col].abs();
        for (row, r_vec) in aug.iter().enumerate().take(m).skip(col + 1) {
            if r_vec[col].abs() > best {
                best = r_vec[col].abs();
                piv = row;
            }
        }
        if piv != col {
            aug.swap(col, piv);
        }
        if aug[col][col].abs() < ridge {
            aug[col][col] = if aug[col][col] >= 0.0 { ridge } else { -ridge };
        }
        let inv_p = 1.0 / aug[col][col];
        for cell in &mut aug[col][col..=m] {
            *cell *= inv_p;
        }
        let piv_row = aug[col].clone();
        for (row, r_vec) in aug.iter_mut().enumerate().take(m) {
            if row == col {
                continue;
            }
            let f = r_vec[col];
            if f.abs() > 0.0 {
                for (cell, &pv) in r_vec[col..=m].iter_mut().zip(&piv_row[col..=m]) {
                    *cell -= f * pv;
                }
            }
        }
    }
    (0..m)
        .map(|i| {
            if aug[i][m].is_finite() {
                aug[i][m]
            } else {
                0.0
            }
        })
        .collect()
}

/// Computes the Bayesian Black-Litterman posterior expected excess return vector `mu_BL`:
/// `Pi = delta * Sigma * w_mkt`
/// `mu_BL = [(tau Sigma)^(-1) + P^T Omega^(-1) P]^(-1) [(tau Sigma)^(-1) Pi + P^T Omega^(-1) Q]`
/// evaluated via the numerically stable Sherman-Morrison-Woodbury dual form
/// `mu_BL = Pi + (tau Sigma) P^T (P (tau Sigma) P^T + Omega)^(-1) (Q - P Pi)` so both
/// `Omega -> 0` (exact view confidence) and `Omega -> inf` (zero view confidence -> `Pi`) are non-singular.
pub fn compute_black_litterman_posterior(
    cov: &[Vec<f64>],
    symbols: &[String],
    spec: &BlackLittermanSpec,
) -> Vec<f64> {
    let n = symbols.len();
    if n == 0 || cov.len() != n || cov.iter().any(|r| r.len() != n) {
        return vec![0.0; n];
    }
    let sym_upper: Vec<String> = symbols.iter().map(|s| s.trim().to_uppercase()).collect();
    let mut upper_mkt: BTreeMap<String, f64> = BTreeMap::new();
    for (k, &v) in &spec.market_weights {
        if v.is_finite() && v > 0.0 {
            *upper_mkt.entry(k.trim().to_uppercase()).or_insert(0.0) += v;
        }
    }
    let mut w_mkt: Vec<f64> = sym_upper
        .iter()
        .map(|s| upper_mkt.get(s).copied().unwrap_or(0.0))
        .collect();
    let w_sum: f64 = w_mkt.iter().sum();
    if w_sum > 1e-12 {
        for w in &mut w_mkt {
            *w /= w_sum;
        }
    } else {
        w_mkt.fill(1.0 / n as f64);
    }

    let delta = if spec.risk_aversion_delta.is_finite() && spec.risk_aversion_delta > 0.0 {
        spec.risk_aversion_delta
    } else {
        default_bl_delta()
    };
    let tau = if spec.tau.is_finite() && spec.tau > 0.0 {
        spec.tau
    } else {
        default_bl_tau()
    };

    // Implied equilibrium returns Pi = delta * Sigma * w_mkt
    let mut pi = vec![0.0_f64; n];
    for i in 0..n {
        let mut acc = 0.0;
        for j in 0..n {
            acc += cov[i][j] * w_mkt[j];
        }
        pi[i] = delta * acc;
    }
    if spec.views.is_empty() {
        return pi;
    }

    let mut p_rows: Vec<Vec<f64>> = Vec::new();
    let mut q_vals: Vec<f64> = Vec::new();
    let mut omegas: Vec<f64> = Vec::new();

    for v in &spec.views {
        if !v.expected_return.is_finite() {
            continue;
        }
        let mut row = vec![0.0_f64; n];
        for (ak, &aw) in &v.assets {
            if !aw.is_finite() || aw.abs() <= 1e-15 {
                continue;
            }
            let target = ak.trim().to_uppercase();
            if let Some(idx) = sym_upper.iter().position(|s| s == &target) {
                row[idx] += aw;
            }
        }
        if row.iter().all(|x| x.abs() <= 1e-15) {
            continue;
        }
        // Prior view variance p^T (tau Sigma) p
        let mut prior_var = 0.0_f64;
        for i in 0..n {
            if row[i].abs() <= 1e-15 {
                continue;
            }
            for j in 0..n {
                prior_var += row[i] * (tau * cov[i][j]) * row[j];
            }
        }
        prior_var = prior_var.max(1e-12);

        let omega_k = if let Some(var) = v.variance {
            if !var.is_finite() || var > 1e30 {
                // Zero-precision view (Omega -> inf): contributes zero update over equilibrium Pi.
                continue;
            }
            var.max(0.0)
        } else if let Some(conf) = v.confidence {
            if !conf.is_finite() || conf <= 1e-12 {
                continue;
            }
            let c = conf.clamp(1e-9, 1.0);
            ((1.0 - c) / c) * prior_var
        } else {
            prior_var
        };

        p_rows.push(row);
        q_vals.push(v.expected_return);
        omegas.push(omega_k);
    }

    let k_len = p_rows.len();
    if k_len == 0 {
        return pi;
    }

    // S_PT = (tau * Sigma) * P^T  [N x K]
    let mut s_pt = vec![vec![0.0_f64; k_len]; n];
    for i in 0..n {
        for (k, p_row) in p_rows.iter().enumerate() {
            let mut sum = 0.0;
            for j in 0..n {
                sum += (tau * cov[i][j]) * p_row[j];
            }
            s_pt[i][k] = sum;
        }
    }

    // M = P * S_PT + Omega  [K x K]
    let mut m_mat = vec![vec![0.0_f64; k_len]; k_len];
    for a in 0..k_len {
        for b in 0..k_len {
            let mut sum = 0.0;
            for i in 0..n {
                sum += p_rows[a][i] * s_pt[i][b];
            }
            if a == b {
                sum += omegas[a];
            }
            m_mat[a][b] = sum;
        }
    }

    // rhs = Q - P * Pi
    let mut rhs = vec![0.0_f64; k_len];
    for k in 0..k_len {
        let p_pi: f64 = (0..n).map(|i| p_rows[k][i] * pi[i]).sum();
        rhs[k] = q_vals[k] - p_pi;
    }

    let gain_vec = solve_small_dense_linear_system(&m_mat, &rhs);
    let mut mu_bl = pi;
    for i in 0..n {
        let mut adj = 0.0;
        for (k, &gk) in gain_vec.iter().enumerate() {
            adj += s_pt[i][k] * gk;
        }
        mu_bl[i] += adj;
    }
    mu_bl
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
    /// Optional Bayesian Black-Litterman equilibrium & view specification.
    #[serde(default)]
    pub black_litterman: Option<BlackLittermanSpec>,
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
    /// Almgren square-root market-impact penalty coefficient `c` applied to `c * sigma_i * sqrt(C / ADV_i) * |dw_i|^1.5`.
    #[serde(default)]
    pub impact_coeff: f64,
    /// Fallback annualized stock-borrow rate in bps for short positions (`w_i < 0`) when per-asset `borrow_rate_bps` is omitted.
    #[serde(default)]
    pub default_borrow_rate_bps: f64,
    /// Enables asymmetric short-term / long-term capital-gains tax penalty, tax-loss harvesting credit, and 30-day wash-sale guards.
    #[serde(default)]
    pub tax_aware: bool,
    #[serde(default = "default_st_tax_rate")]
    pub short_term_tax_rate: f64,
    #[serde(default = "default_lt_tax_rate")]
    pub long_term_tax_rate: f64,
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
            black_litterman: None,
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
            impact_coeff: 0.0,
            default_borrow_rate_bps: 0.0,
            tax_aware: false,
            short_term_tax_rate: default_st_tax_rate(),
            long_term_tax_rate: default_lt_tax_rate(),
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
    #[serde(default)]
    pub posterior_alphas: Option<BTreeMap<String, f64>>,
    #[serde(default)]
    pub estimated_impact_bps: f64,
    #[serde(default)]
    pub estimated_borrow_cost_bps: f64,
    #[serde(default)]
    pub estimated_tax_cost_bps: f64,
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
    let imp_coeff = if req.impact_coeff.is_finite() {
        req.impact_coeff.max(0.0)
    } else {
        0.0
    };
    let st_tax = req.short_term_tax_rate.clamp(0.0, 0.90);
    let lt_tax = req.long_term_tax_rate.clamp(0.0, 0.90);
    let max_sec_net = req.max_sector_net_weight.max(0.0);
    let max_sec_gross = req.max_sector_gross_weight.max(0.0);

    // Build per-stock feasible bounds intersecting global box bounds, ADV participation cap, and IRS 30-day Wash-Sale locks.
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
        if a.wash_sale_restricted {
            if a.prev_weight <= 0.0 {
                // Recent 30-day realized loss sale: block replacement buys (`w <= prev_weight.min(0.0)`).
                let cap_rep = a.prev_weight.max(l).min(0.0).max(l);
                h = h.min(cap_rep);
            } else if a.unrealized_st_gain_bps + a.unrealized_lt_gain_bps < 0.0 {
                // Underwater long position with recent 30-day purchase: freeze weight to prevent wash-sale disqualification.
                let locked = a.prev_weight.clamp(l, h);
                l = locked;
                h = locked;
            } else {
                // Profitable remaining lot after partial recent loss sale: block replacement buys above prev_weight.
                h = h.min(a.prev_weight.clamp(l, h));
            }
        }
        lo.push(l);
        hi.push(h.max(l));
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

    // Optional Bayesian Black-Litterman posterior view blending.
    let (eff_alphas, posterior_alphas_map): (Vec<f64>, Option<BTreeMap<String, f64>>) =
        if let Some(ref bl_raw) = req.black_litterman {
            let symbols: Vec<String> = req
                .assets
                .iter()
                .map(|a| a.symbol.trim().to_uppercase())
                .collect();
            let mut bl_spec = bl_raw.clone();
            if bl_spec.market_weights.is_empty() {
                let bm_sum: f64 = req.assets.iter().map(|a| a.benchmark_weight.max(0.0)).sum();
                if bm_sum > 1e-9 {
                    for a in &req.assets {
                        if a.benchmark_weight > 0.0 {
                            bl_spec
                                .market_weights
                                .insert(a.symbol.trim().to_uppercase(), a.benchmark_weight);
                        }
                    }
                }
            }
            let mu_bl = compute_black_litterman_posterior(&cov, &symbols, &bl_spec);
            let blend_w = if bl_spec.alpha_blend_weight.is_finite() {
                bl_spec.alpha_blend_weight
            } else {
                0.0
            };
            let mut post_map = BTreeMap::new();
            let mut combined = Vec::with_capacity(n);
            for (i, sym) in symbols.into_iter().enumerate() {
                post_map.insert(sym, mu_bl[i]);
                combined.push(mu_bl[i] + blend_w * req.assets[i].alpha);
            }
            (combined, Some(post_map))
        } else {
            (req.assets.iter().map(|a| a.alpha).collect(), None)
        };

    // Precompute per-asset square-root impact scale `c * sigma_i * sqrt(C / ADV_i)`, short-borrow APR, and tax rate per unit sold.
    let mut impact_scales = vec![0.0_f64; n];
    let mut borrow_aprs = vec![0.0_f64; n];
    let mut tax_per_unit_sold = vec![0.0_f64; n];
    for (i, a) in req.assets.iter().enumerate() {
        if imp_coeff > 0.0 {
            let sigma_i = cov[i][i].max(1e-8).sqrt();
            let adv_i = a
                .adv_usd
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(10.0 * cap)
                .max(1.0);
            impact_scales[i] = imp_coeff * sigma_i * (cap / adv_i).sqrt();
        }
        let b_bps = a
            .borrow_rate_bps
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or_else(|| req.default_borrow_rate_bps.max(0.0));
        borrow_aprs[i] = b_bps * 1e-4;
        if req.tax_aware && !a.wash_sale_restricted && a.prev_weight > 1e-9 {
            tax_per_unit_sold[i] = st_tax * (a.unrealized_st_gain_bps * 1e-4)
                + lt_tax * (a.unrealized_lt_gain_bps * 1e-4);
        }
    }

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

    // Initialize weights from posterior/effective alpha ranking (or prev/benchmark weights).
    let mut w: Vec<f64> = req
        .assets
        .iter()
        .enumerate()
        .map(|(i, a)| match req.mandate {
            EquityMandateMode::BenchmarkRelative => a.benchmark_weight,
            EquityMandateMode::LongOnly => 1.0 / n as f64,
            _ => eff_alphas[i],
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

        // Gradient of 0.5 * ra * (w - wb)^T Sigma (w - wb) - eff_alpha^T w + impact(|w - w_prev|^1.5)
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
            grad[i] = ra * risk_g - eff_alphas[i];
        }

        // Proximal gradient step combining L1 turnover, Almgren |dw|^1.5 impact, short-borrow fee, and ST/LT tax harvesting/deferral.
        let mut cand = vec![0.0_f64; n];
        for i in 0..n {
            let pw = req.assets[i].prev_weight;
            let mut raw = w[i] - step * grad[i];

            // 1. Tax-aware capital-gains deferral & tax-loss harvesting on existing long lots (`pw > 0`).
            let tax_u = tax_per_unit_sold[i];
            if tax_u > 0.0 && raw < pw {
                // Unrealized capital gain: proximal soft-threshold prevents selling unless alpha/risk gain exceeds tax drag.
                raw = (raw + step * tax_u).min(pw);
            } else if tax_u < 0.0 && raw > 0.0 {
                // Unrealized capital loss (`tax_benefit = -tax_u > 0`): tilt downward toward 0.0 to harvest deductible loss.
                let benefit = -tax_u;
                if raw <= pw {
                    raw = (raw - step * benefit).max(0.0);
                } else if raw - step * benefit < pw {
                    // Only harvest if net after-benefit utility beats holding/adding above pw.
                    raw = (raw - step * benefit).max(0.0);
                }
            }

            // 2. Short stock-borrow fee proximal hurdle at `w_i < 0`.
            let b_apr = borrow_aprs[i];
            if b_apr > 0.0 && raw < 0.0 {
                raw = (raw + step * b_apr).min(0.0);
            }

            // 3. Nonlinear square-root market-impact restoring step (`d/dw [s_i |dw|^1.5] = 1.5 s_i sign(dw) sqrt(|dw|)`),
            //    clamped so it never overshoots `prev_weight`.
            let imp_s = impact_scales[i];
            if imp_s > 0.0 {
                let dw_pre = raw - pw;
                if dw_pre.abs() > 1e-12 {
                    let imp_pull = (step * 1.5 * imp_s * dw_pre.abs().sqrt()).min(dw_pre.abs());
                    raw -= dw_pre.signum() * imp_pull;
                }
            }

            // 4. L1 turnover soft-thresholding around `prev_weight`.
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
    let mut est_impact_dec = 0.0;
    let mut est_borrow_dec = 0.0;
    let mut est_tax_dec = 0.0;
    for (i, a) in req.assets.iter().enumerate() {
        let sym = a.symbol.trim().to_uppercase();
        let wi = w[i];
        weights.insert(sym, wi);
        if wi >= 0.0 {
            long_exp += wi;
        } else {
            short_exp += -wi;
            est_borrow_dec += (-wi) * borrow_aprs[i];
        }
        net_exp += wi;
        p_beta += wi * a.beta;
        exp_alpha += wi * eff_alphas[i];
        let dw_abs = (wi - a.prev_weight).abs();
        turnover += dw_abs;
        if impact_scales[i] > 0.0 && dw_abs > 0.0 {
            est_impact_dec += impact_scales[i] * dw_abs.powf(1.5);
        }
        if req.tax_aware && !a.wash_sale_restricted && a.prev_weight > 0.0 && wi < a.prev_weight {
            let sold_long = (a.prev_weight - wi.max(0.0)).max(0.0);
            est_tax_dec += sold_long * tax_per_unit_sold[i];
        }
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
        posterior_alphas: posterior_alphas_map,
        estimated_impact_bps: est_impact_dec * 1e4,
        estimated_borrow_cost_bps: est_borrow_dec * 1e4,
        estimated_tax_cost_bps: est_tax_dec * 1e4,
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
                ..Default::default()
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
                ..Default::default()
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
                ..Default::default()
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
                ..Default::default()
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

    #[test]
    fn v360_black_litterman_posterior_tilts_on_views_and_collapses_to_pi_as_omega_grows() {
        let cov = vec![
            vec![0.040, 0.012, 0.006],
            vec![0.012, 0.050, 0.010],
            vec![0.006, 0.010, 0.030],
        ];
        let symbols = vec!["AAPL".into(), "MSFT".into(), "JNJ".into()];
        let mut mkt = BTreeMap::new();
        mkt.insert("AAPL".into(), 0.45);
        mkt.insert("MSFT".into(), 0.35);
        mkt.insert("JNJ".into(), 0.20);

        let pi = compute_black_litterman_posterior(
            &cov,
            &symbols,
            &BlackLittermanSpec {
                tau: 0.05,
                risk_aversion_delta: 2.5,
                market_weights: mkt.clone(),
                views: Vec::new(),
                alpha_blend_weight: 0.0,
            },
        );
        assert_eq!(pi.len(), 3);

        // High-confidence relative view: AAPL outperforms MSFT by +12%/yr (Omega = 1e-6).
        let mut rel_assets = BTreeMap::new();
        rel_assets.insert("AAPL".into(), 1.0);
        rel_assets.insert("MSFT".into(), -1.0);
        let mu_tight = compute_black_litterman_posterior(
            &cov,
            &symbols,
            &BlackLittermanSpec {
                tau: 0.05,
                risk_aversion_delta: 2.5,
                market_weights: mkt.clone(),
                views: vec![BlackLittermanView {
                    assets: rel_assets.clone(),
                    expected_return: 0.12,
                    variance: Some(1e-6),
                    confidence: None,
                }],
                alpha_blend_weight: 0.0,
            },
        );
        assert!(
            ((mu_tight[0] - mu_tight[1]) - 0.12).abs() < 1e-3,
            "High-confidence BL view should pull posterior spread to Q=0.12: {:?}",
            mu_tight
        );

        // Huge uncertainty (Omega -> 1e14 and f64::INFINITY) must collapse back to Pi.
        let mu_huge = compute_black_litterman_posterior(
            &cov,
            &symbols,
            &BlackLittermanSpec {
                tau: 0.05,
                risk_aversion_delta: 2.5,
                market_weights: mkt.clone(),
                views: vec![BlackLittermanView {
                    assets: rel_assets.clone(),
                    expected_return: 0.40,
                    variance: Some(1e14),
                    confidence: None,
                }],
                alpha_blend_weight: 0.0,
            },
        );
        let mu_inf = compute_black_litterman_posterior(
            &cov,
            &symbols,
            &BlackLittermanSpec {
                tau: 0.05,
                risk_aversion_delta: 2.5,
                market_weights: mkt.clone(),
                views: vec![BlackLittermanView {
                    assets: rel_assets.clone(),
                    expected_return: 0.40,
                    variance: Some(f64::INFINITY),
                    confidence: None,
                }],
                alpha_blend_weight: 0.0,
            },
        );
        for i in 0..3 {
            assert!((mu_huge[i] - pi[i]).abs() < 1e-10);
            assert!((mu_inf[i] - pi[i]).abs() < 1e-15);
        }

        // Verify optimize_equity_basket tilts weights toward AAPL under the BL view.
        let opt_res = optimize_equity_basket(&EquityBasketOptimizeRequest {
            mandate: EquityMandateMode::LongOnly,
            assets: symbols
                .iter()
                .map(|s| EquityBasketAssetInput {
                    symbol: s.clone(),
                    alpha: 0.0,
                    benchmark_weight: mkt[s],
                    ..Default::default()
                })
                .collect(),
            covariance: Some(cov),
            black_litterman: Some(BlackLittermanSpec {
                tau: 0.05,
                risk_aversion_delta: 2.5,
                market_weights: mkt,
                views: vec![BlackLittermanView {
                    assets: rel_assets,
                    expected_return: 0.14,
                    variance: Some(1e-4),
                    confidence: None,
                }],
                alpha_blend_weight: 0.0,
            }),
            risk_aversion: 2.5,
            max_weight: 0.80,
            max_sector_net_weight: 1.0,
            max_sector_gross_weight: 1.0,
            ..Default::default()
        })
        .unwrap();
        assert!(opt_res.weights["AAPL"] > opt_res.weights["MSFT"] + 0.15);
        assert!(opt_res.posterior_alphas.is_some());
    }

    #[test]
    fn v360_tax_aware_loss_harvesting_wash_sale_guard_and_short_borrow_impact() {
        // 4 LongOnly assets:
        // - LOSS_HARVEST: underwater ST loss (-1500 bps), unrestricted -> should be harvested (reduced)
        // - LOSS_WASH_LOCKED: underwater ST loss (-1500 bps), wash_sale_restricted = true -> frozen at prev_weight (0.25)
        // - FLAT_WASH_LOCKED: flat (prev_weight = 0.0), wash_sale_restricted = true, high alpha -> blocked from replacement buy (w == 0.0)
        // - CLEAN_ALPHA: unrestricted winner candidate -> absorbs reallocated capital
        let tax_res = optimize_equity_basket(&EquityBasketOptimizeRequest {
            mandate: EquityMandateMode::LongOnly,
            assets: vec![
                EquityBasketAssetInput {
                    symbol: "LOSS_HARVEST".into(),
                    alpha: 0.01,
                    prev_weight: 0.30,
                    unrealized_st_gain_bps: -1500.0,
                    wash_sale_restricted: false,
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "LOSS_WASH_LOCKED".into(),
                    alpha: 0.01,
                    prev_weight: 0.25,
                    unrealized_st_gain_bps: -1500.0,
                    wash_sale_restricted: true,
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "FLAT_WASH_LOCKED".into(),
                    alpha: 0.20,
                    prev_weight: 0.0,
                    wash_sale_restricted: true,
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "CLEAN_ALPHA".into(),
                    alpha: 0.03,
                    prev_weight: 0.45,
                    ..Default::default()
                },
            ],
            tax_aware: true,
            risk_aversion: 1.0,
            max_weight: 0.85,
            max_sector_net_weight: 1.0,
            max_sector_gross_weight: 1.0,
            ..Default::default()
        })
        .unwrap();

        assert!(
            (tax_res.weights["LOSS_WASH_LOCKED"] - 0.25).abs() < 1e-6,
            "Wash-sale restricted underwater lot must not be harvested: {:?}",
            tax_res.weights
        );
        assert!(
            tax_res.weights["FLAT_WASH_LOCKED"].abs() < 1e-9,
            "Wash-sale restricted flat symbol must not be repurchased: {:?}",
            tax_res.weights
        );
        assert!(
            tax_res.weights["LOSS_HARVEST"] < 0.15,
            "Unrestricted underwater ST lot should be harvested: {:?}",
            tax_res.weights
        );
        assert!(
            tax_res.estimated_tax_cost_bps < 0.0,
            "Net tax cost should be negative (tax-loss harvesting credit): {}",
            tax_res.estimated_tax_cost_bps
        );

        // Short borrow + square-root market impact: expensive-borrow HTB stock & low-ADV illiquid stock get penalized.
        let ls_res = optimize_equity_basket(&EquityBasketOptimizeRequest {
            mandate: EquityMandateMode::DollarNeutralLongShort,
            assets: vec![
                EquityBasketAssetInput {
                    symbol: "LIQUID_LONG".into(),
                    alpha: 0.08,
                    adv_usd: Some(50_000_000.0),
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "ILLIQUID_LONG".into(),
                    alpha: 0.08,
                    adv_usd: Some(80_000.0),
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "ETB_SHORT".into(),
                    alpha: -0.06,
                    borrow_rate_bps: Some(25.0),
                    adv_usd: Some(40_000_000.0),
                    ..Default::default()
                },
                EquityBasketAssetInput {
                    symbol: "HTB_SHORT".into(),
                    alpha: -0.06,
                    borrow_rate_bps: Some(1200.0),
                    adv_usd: Some(40_000_000.0),
                    ..Default::default()
                },
            ],
            capital_usd: 2_000_000.0,
            gross_leverage: 1.0,
            min_weight: -0.50,
            max_weight: 0.50,
            max_sector_net_weight: 1.0,
            max_sector_gross_weight: 2.0,
            impact_coeff: 0.40,
            ..Default::default()
        })
        .unwrap();
        assert!(
            ls_res.weights["LIQUID_LONG"] > ls_res.weights["ILLIQUID_LONG"] + 0.05,
            "Square-root impact must favor high-ADV long over low-ADV long: {:?}",
            ls_res.weights
        );
        assert!(
            ls_res.weights["ETB_SHORT"] < ls_res.weights["HTB_SHORT"] - 0.05,
            "Short borrow penalty must concentrate short book in ETB over 1200 bps HTB: {:?}",
            ls_res.weights
        );
    }
}
