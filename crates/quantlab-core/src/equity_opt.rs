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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct EquityBasketOptimizeRequest {
    pub mandate: EquityMandateMode,
    pub assets: Vec<EquityBasketAssetInput>,
    /// Optional symmetric N x N annualized covariance matrix aligned with `assets`.
    #[serde(default)]
    pub covariance: Option<Vec<Vec<f64>>>,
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

    // Build variance/covariance matrix.
    let cov: Vec<Vec<f64>> = if let Some(ref c) = req.covariance {
        if c.len() == n && c.iter().all(|row| row.len() == n) {
            c.clone()
        } else {
            warnings.push("Provided covariance matrix dimensions did not match asset count; using diagonal volatility covariance".into());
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
}
