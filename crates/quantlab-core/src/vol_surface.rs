use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::options::{enrich_option_chain, OptionChainSnapshot, OptionRight, DAYS_PER_YEAR};

const IV_MIN: f64 = 1e-4;
const IV_MAX: f64 = 12.0;
const NS_PER_DAY: f64 = 86_400_000_000_000.0;
const BUTTERFLY_SAFETY_CAP: f64 = 3.95;

/// Single calibrated maturity pillar of an Extended Surface SVI (`eSSVI`) volatility surface:
/// `w(k) = 0.5 * (theta + p * k + sqrt(psi^2 * k^2 + 2 * p * theta * k + theta^2))`
/// where `k = ln(K / F)`, `theta > 0` is ATM total variance, `psi = theta * phi > 0`, and `p = rho * psi`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct EssviSlice {
    pub expiry_ymd: u32,
    pub t_years: f64,
    pub forward: f64,
    pub theta: f64,
    pub psi: f64,
    pub rho: f64,
}

impl EssviSlice {
    #[inline]
    pub fn phi(&self) -> f64 {
        if self.theta > 1e-12 {
            self.psi / self.theta
        } else {
            0.0
        }
    }

    #[inline]
    pub fn p(&self) -> f64 {
        self.rho * self.psi
    }

    #[inline]
    pub fn total_variance(&self, k: f64) -> f64 {
        essvi_total_variance(k, self.theta, self.psi, self.p())
    }

    #[inline]
    pub fn implied_vol(&self, k: f64) -> f64 {
        if self.t_years <= 1e-8 {
            return IV_MIN;
        }
        (self.total_variance(k) / self.t_years)
            .max(1e-8)
            .sqrt()
            .clamp(IV_MIN, IV_MAX)
    }
}

#[inline]
fn essvi_total_variance(k: f64, theta: f64, psi: f64, p: f64) -> f64 {
    let th = theta.max(1e-8);
    let ps = psi.max(1e-8);
    let p_clamped = p.clamp(-0.99 * ps, 0.99 * ps);
    let rad = (ps * ps * k * k + 2.0 * p_clamped * th * k + th * th).max(1e-16);
    (0.5 * (th + p_clamped * k + rad.sqrt())).max(1e-8)
}

/// Evaluates `(w(k), w'(k), w''(k))` analytically for exact Durrleman butterfly density `g(k)`.
#[inline]
fn essvi_variance_and_derivatives(k: f64, theta: f64, psi: f64, p: f64) -> (f64, f64, f64) {
    let th = theta.max(1e-8);
    let ps = psi.max(1e-8);
    let pc = p.clamp(-0.99 * ps, 0.99 * ps);
    let rad_sq = (ps * ps * k * k + 2.0 * pc * th * k + th * th).max(1e-16);
    let r = rad_sq.sqrt();
    let w = (0.5 * (th + pc * k + r)).max(1e-8);
    let dr_dk = (ps * ps * k + pc * th) / r;
    let dw = 0.5 * (pc + dr_dk);
    // d^2(r)/dk^2 = (ps^2 * r^2 - (ps^2 * k + pc * th)^2) / r^3 = th^2 * (ps^2 - pc^2) / r^3
    let d2r = (th * th * (ps * ps - pc * pc).max(0.0)) / (rad_sq * r);
    let d2w = 0.5 * d2r;
    (w, dw, d2w)
}

/// Exact Gatheral-Durrleman risk-neutral butterfly density diagnostics `g(k)`.
/// `g(k) >= 0` for all `k` guarantees absence of static butterfly arbitrage.
#[inline]
pub fn durrleman_butterfly_g(k: f64, theta: f64, psi: f64, p: f64) -> f64 {
    let (w, dw, d2w) = essvi_variance_and_derivatives(k, theta, psi, p);
    let term1 = 1.0 - (k * dw) / (2.0 * w);
    let term2 = 0.25 * dw * dw * (1.0 / w + 0.25);
    term1 * term1 - term2 + 0.5 * d2w
}

#[inline]
fn satisfies_butterfly_bounds(theta: f64, psi: f64, p: f64) -> bool {
    if !theta.is_finite() || !psi.is_finite() || !p.is_finite() || theta <= 1e-7 || psi <= 1e-7 {
        return false;
    }
    let abs_p = p.abs();
    if abs_p >= 0.99 * psi {
        return false;
    }
    let wing_sum = psi + abs_p; // psi * (1 + |rho|)
    if wing_sum > BUTTERFLY_SAFETY_CAP {
        return false;
    }
    // psi^2 * (1 + |rho|) / theta = psi * (psi + |p|) / theta <= 4
    if (psi * wing_sum) > BUTTERFLY_SAFETY_CAP * theta {
        return false;
    }
    true
}

/// Checks Hendriks-Martini (2017) calendar monotonicity `d/d(alpha) w(k; alpha) >= 0` between
/// `(th0, ps0, p0)` and `(th1, ps1, p1)` across both asymptotic wings and interior log-moneyness.
fn satisfies_calendar_monotonicity(
    th0: f64,
    ps0: f64,
    p0: f64,
    th1: f64,
    ps1: f64,
    p1: f64,
) -> bool {
    if th1 + 1e-12 < th0 || ps1 + 1e-12 < ps0 {
        return false;
    }
    let d_psi = (ps1 - ps0).max(0.0);
    if (p1 - p0).abs() > d_psi + 1e-12 {
        return false;
    }
    let d_th = th1 - th0;
    let d_p = p1 - p0;
    for alpha in [0.0_f64, 0.25, 0.5, 0.75, 1.0] {
        let th = th0 + alpha * d_th;
        let ps = ps0 + alpha * d_psi;
        let pc = p0 + alpha * d_p;
        for step in -20..=20 {
            let k = step as f64 * 0.2; // k in [-4.0, 4.0]
            let r = (ps * ps * k * k + 2.0 * pc * th * k + th * th)
                .max(1e-16)
                .sqrt();
            let two_dw_da =
                d_th + d_p * k + (ps * d_psi * k * k + (d_p * th + pc * d_th) * k + th * d_th) / r;
            if two_dw_da < -1e-9 {
                return false;
            }
        }
    }
    true
}

/// Arbitrage audit summary across a calibrated `EssviSurface`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VolSurfaceArbitrageReport {
    pub calendar_arbitrage_free: bool,
    pub butterfly_arbitrage_free: bool,
    pub min_calendar_dw_dt: f64,
    pub min_butterfly_g: f64,
}

/// Multi-maturity Extended Surface SVI (`eSSVI`) implied-volatility surface guaranteeing
/// both Gatheral-Jacquier butterfly (`g(k) >= 0`) and Hendriks-Martini calendar (`d_T w(k, T) >= 0`)
/// static arbitrage-free conditions across strikes and expirations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EssviSurface {
    pub underlying: String,
    pub spot: f64,
    pub slices: Vec<EssviSlice>,
}

/// Raw maturity quote slice `(expiry_ymd, t_years, forward, Vec<(strike, iv)>)` for `EssviSurface::fit_slices`.
pub type RawVolSlice = (u32, f64, f64, Vec<(f64, f64)>);
type ExpiryQuoteGroup = (f64, f64, Vec<(f64, f64)>);

impl EssviSurface {
    /// Calibrates an arbitrage-free multi-maturity `EssviSurface` from an `OptionChainSnapshot`.
    pub fn fit(chain: &OptionChainSnapshot) -> Option<Self> {
        if chain.underlying_price <= 0.0 || chain.contracts.is_empty() {
            return None;
        }
        let enriched = enrich_option_chain(chain);
        let mut by_exp: BTreeMap<u32, ExpiryQuoteGroup> = BTreeMap::new();
        for c in &enriched.contracts {
            let dte_days = (c.expiry_ts_ns - enriched.ts_ns) as f64 / NS_PER_DAY;
            if dte_days <= 1e-3 || c.strike <= 0.0 || c.mark_iv <= IV_MIN || !c.mark_iv.is_finite()
            {
                continue;
            }
            let t_years = (dte_days / DAYS_PER_YEAR).max(1e-5);
            let fwd = enriched.underlying_price
                * ((enriched.risk_free_rate - enriched.dividend_yield) * t_years).exp();
            // Prefer OTM/near-ATM quotes to avoid deep-ITM bid-ask distortion.
            let is_otm_or_near = match c.right {
                OptionRight::Call => c.strike >= fwd * 0.92,
                OptionRight::Put => c.strike <= fwd * 1.08,
            };
            if !is_otm_or_near {
                continue;
            }
            let entry = by_exp
                .entry(c.expiry_ymd)
                .or_insert_with(|| (t_years, fwd, Vec::new()));
            entry.2.push((c.strike, c.mark_iv));
        }

        // Fall back to all valid contracts if OTM filter was too restrictive on a synthetic slice.
        if by_exp.is_empty() {
            for c in &enriched.contracts {
                let dte_days = (c.expiry_ts_ns - enriched.ts_ns) as f64 / NS_PER_DAY;
                if dte_days <= 1e-3 || c.strike <= 0.0 || c.mark_iv <= IV_MIN {
                    continue;
                }
                let t_years = (dte_days / DAYS_PER_YEAR).max(1e-5);
                let fwd = enriched.underlying_price
                    * ((enriched.risk_free_rate - enriched.dividend_yield) * t_years).exp();
                let entry = by_exp
                    .entry(c.expiry_ymd)
                    .or_insert_with(|| (t_years, fwd, Vec::new()));
                entry.2.push((c.strike, c.mark_iv));
            }
        }

        let raw_slices: Vec<RawVolSlice> = by_exp
            .into_iter()
            .filter(|(_, (_, _, pts))| pts.len() >= 3)
            .map(|(ymd, (t, f, pts))| (ymd, t, f, pts))
            .collect();
        Self::fit_slices(&enriched.underlying, enriched.underlying_price, &raw_slices)
    }

    /// Calibrates an `EssviSurface` from `(expiry_ymd, t_years, forward, Vec<(strike, iv)>)` pillars.
    pub fn fit_slices(underlying: &str, spot: f64, raw_slices: &[RawVolSlice]) -> Option<Self> {
        if raw_slices.is_empty() || spot <= 0.0 {
            return None;
        }
        let mut sorted: Vec<RawVolSlice> = raw_slices
            .iter()
            .filter(|(_, t, f, pts)| *t > 1e-6 && *f > 0.0 && pts.len() >= 3)
            .cloned()
            .collect();
        if sorted.is_empty() {
            return None;
        }
        sorted.sort_by(|a, b| a.1.total_cmp(&b.1));

        let mut calibrated: Vec<EssviSlice> = Vec::with_capacity(sorted.len());

        for (ymd, t_years, fwd, pts_raw) in sorted {
            let pts: Vec<(f64, f64)> = pts_raw
                .into_iter()
                .filter(|(strike, iv)| {
                    *strike > 0.0 && strike.is_finite() && *iv > IV_MIN && iv.is_finite()
                })
                .map(|(strike, iv)| ((strike / fwd).ln(), iv * iv * t_years))
                .collect();
            if pts.len() < 3 {
                continue;
            }
            // Estimate ATM total variance from closest-to-forward strike.
            let atm_w = pts
                .iter()
                .min_by(|a, b| a.0.abs().total_cmp(&b.0.abs()))
                .map(|p| p.1)
                .unwrap_or(0.04 * t_years)
                .max(1e-6);

            let prev = calibrated.last().copied();
            // Construct a strictly feasible arbitrage-free seed!
            // When `prev` exists, `(max(atm_w, prev.theta + 1e-6), prev.psi, prev.p())` has
            // `d_psi = 0, d_p = 0, d_theta >= 0`, which is guaranteed 100% butterfly- & calendar-free.
            let (mut best_th, mut best_ps, mut best_p) = if let Some(pr) = prev {
                (atm_w.max(pr.theta + 1e-6), pr.psi, pr.p())
            } else {
                let init_th = atm_w;
                let max_ps = (0.65 * (BUTTERFLY_SAFETY_CAP * init_th).sqrt()).clamp(1e-4, 1.8);
                let init_ps = (0.5 * init_th.sqrt()).clamp(1e-4, max_ps);
                (init_th, init_ps, -0.20 * init_ps)
            };

            let eval_loss = |th: f64, ps: f64, pc: f64| -> f64 {
                if !satisfies_butterfly_bounds(th, ps, pc) {
                    return f64::INFINITY;
                }
                if let Some(pr) = prev {
                    if !satisfies_calendar_monotonicity(pr.theta, pr.psi, pr.p(), th, ps, pc) {
                        return f64::INFINITY;
                    }
                }
                pts.iter()
                    .map(|(k, w_mkt)| {
                        let diff = essvi_total_variance(*k, th, ps, pc) - *w_mkt;
                        diff * diff
                    })
                    .sum()
            };

            let mut best_loss = eval_loss(best_th, best_ps, best_p);
            let mut step_th = (best_th * 0.4).max(1e-4);
            let mut step_ps = (best_ps * 0.5).max(1e-3);
            let mut step_p = (best_ps * 0.4).max(1e-3);

            for _ in 0..28 {
                for dir in [-1.0_f64, 1.0_f64] {
                    // 1. Theta step
                    let c_th = (best_th + dir * step_th).max(1e-6);
                    let l1 = eval_loss(c_th, best_ps, best_p);
                    if l1 < best_loss {
                        best_th = c_th;
                        best_loss = l1;
                    }
                    // 2. Psi step (also test moving p proportionally to preserve skew rho)
                    let c_ps = (best_ps + dir * step_ps).max(1e-5);
                    let l2 = eval_loss(best_th, c_ps, best_p);
                    if l2 < best_loss {
                        best_ps = c_ps;
                        best_loss = l2;
                    }
                    let ratio_p = if best_ps > 1e-8 {
                        (best_p / best_ps).clamp(-0.95, 0.95) * c_ps
                    } else {
                        0.0
                    };
                    let l2b = eval_loss(best_th, c_ps, ratio_p);
                    if l2b < best_loss {
                        best_ps = c_ps;
                        best_p = ratio_p;
                        best_loss = l2b;
                    }
                    // 3. Skew p = rho * psi step
                    let c_p = best_p + dir * step_p;
                    let l3 = eval_loss(best_th, best_ps, c_p);
                    if l3 < best_loss {
                        best_p = c_p;
                        best_loss = l3;
                    }
                }
                step_th *= 0.68;
                step_ps *= 0.68;
                step_p *= 0.68;
            }

            let rho = (best_p / best_ps.max(1e-8)).clamp(-0.99, 0.99);
            calibrated.push(EssviSlice {
                expiry_ymd: ymd,
                t_years,
                forward: fwd,
                theta: best_th,
                psi: best_ps,
                rho,
            });
        }

        if calibrated.is_empty() {
            return None;
        }
        Some(Self {
            underlying: underlying.to_uppercase(),
            spot,
            slices: calibrated,
        })
    }

    /// Interpolates `(theta(T), psi(T), p(T))` piecewise-linearly in maturity `T`, preserving
    /// global butterfly and calendar arbitrage-freeness at every `T > 0`.
    pub fn interpolated_params(&self, t_years: f64) -> (f64, f64, f64) {
        let t = t_years.max(1e-6);
        let n = self.slices.len();
        let first = &self.slices[0];
        if t <= first.t_years || n == 1 {
            if t < first.t_years && first.t_years > 1e-8 {
                let alpha = (t / first.t_years).clamp(1e-4, 1.0);
                return (first.theta * alpha, first.psi * alpha, first.p() * alpha);
            }
            return (first.theta, first.psi, first.p());
        }
        let last = &self.slices[n - 1];
        if t >= last.t_years {
            if n >= 2 {
                let prev = &self.slices[n - 2];
                let dt_pillar = (last.t_years - prev.t_years).max(1e-6);
                let extra = t - last.t_years;
                let slope_th = ((last.theta - prev.theta) / dt_pillar).max(0.0);
                // Keep `(psi, p)` constant past `T_last` while growing `theta` linearly:
                // guarantees `dw/dT >= 0` and strengthens `psi*(psi+|p|)/theta <= 4`!
                return (last.theta + slope_th * extra, last.psi, last.p());
            }
            let scale = (t / last.t_years).max(1.0);
            return (last.theta * scale, last.psi, last.p());
        }
        let idx = self
            .slices
            .partition_point(|s| s.t_years < t)
            .saturating_sub(1)
            .min(n - 2);
        let s0 = &self.slices[idx];
        let s1 = &self.slices[idx + 1];
        let alpha = ((t - s0.t_years) / (s1.t_years - s0.t_years).max(1e-9)).clamp(0.0, 1.0);
        let th = s0.theta + alpha * (s1.theta - s0.theta);
        let ps = s0.psi + alpha * (s1.psi - s0.psi);
        let pc = s0.p() + alpha * (s1.p() - s0.p());
        (th, ps, pc)
    }

    #[inline]
    pub fn total_variance(&self, k: f64, t_years: f64) -> f64 {
        let (th, ps, pc) = self.interpolated_params(t_years);
        essvi_total_variance(k, th, ps, pc)
    }

    #[inline]
    pub fn implied_vol_log_moneyness(&self, k: f64, t_years: f64) -> f64 {
        let t = t_years.max(1e-8);
        (self.total_variance(k, t) / t)
            .max(1e-8)
            .sqrt()
            .clamp(IV_MIN, IV_MAX)
    }

    #[inline]
    pub fn implied_vol(&self, strike: f64, forward: f64, t_years: f64) -> f64 {
        let k = (strike.max(1e-9) / forward.max(1e-9)).ln();
        self.implied_vol_log_moneyness(k, t_years)
    }

    #[inline]
    pub fn butterfly_density(&self, k: f64, t_years: f64) -> f64 {
        let (th, ps, pc) = self.interpolated_params(t_years);
        durrleman_butterfly_g(k, th, ps, pc)
    }

    /// Evaluates Durrleman butterfly density `g(k)` and finite-difference calendar derivative
    /// `dw/dT` across `[k_min, k_max]` and all maturity pillars + midpoints.
    pub fn verify_no_arbitrage(
        &self,
        k_min: f64,
        k_max: f64,
        k_steps: usize,
    ) -> VolSurfaceArbitrageReport {
        let steps = k_steps.max(2);
        let mut min_g = f64::INFINITY;
        let mut min_dw_dt = f64::INFINITY;
        let mut ts: Vec<f64> = Vec::with_capacity(self.slices.len() * 2 + 1);
        for i in 0..self.slices.len() {
            ts.push(self.slices[i].t_years);
            if i + 1 < self.slices.len() {
                ts.push(0.5 * (self.slices[i].t_years + self.slices[i + 1].t_years));
            }
        }
        ts.sort_by(|a, b| a.total_cmp(b));

        for si in 0..=steps {
            let k = k_min + (k_max - k_min) * (si as f64 / steps as f64);
            for (ti, &t) in ts.iter().enumerate() {
                let g = self.butterfly_density(k, t);
                if g < min_g {
                    min_g = g;
                }
                if ti + 1 < ts.len() {
                    let dt = (ts[ti + 1] - t).max(1e-9);
                    let dw_dt =
                        (self.total_variance(k, ts[ti + 1]) - self.total_variance(k, t)) / dt;
                    if dw_dt < min_dw_dt {
                        min_dw_dt = dw_dt;
                    }
                }
            }
        }
        if !min_dw_dt.is_finite() {
            min_dw_dt = 0.0;
        }
        if !min_g.is_finite() {
            min_g = 0.0;
        }
        VolSurfaceArbitrageReport {
            calendar_arbitrage_free: min_dw_dt >= -1e-7,
            butterfly_arbitrage_free: min_g >= -1e-7,
            min_calendar_dw_dt: min_dw_dt,
            min_butterfly_g: min_g,
        }
    }
}

/// Hagan et al. (2002) Stochastic Alpha Beta Rho (`SABR`) smile parameters.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SabrParams {
    pub alpha: f64,
    pub beta: f64,
    pub rho: f64,
    pub nu: f64,
}

impl SabrParams {
    /// Evaluates Hagan (2002) lognormal implied volatility `sigma_B(F, K, T)` with exact
    /// Taylor limits at `F == K` and `nu -> 0` (`NaN`-proof across all positive strikes).
    pub fn implied_vol(&self, forward: f64, strike: f64, t_years: f64) -> f64 {
        if forward <= 0.0
            || strike <= 0.0
            || !forward.is_finite()
            || !strike.is_finite()
            || self.alpha <= 0.0
            || !self.alpha.is_finite()
        {
            return IV_MIN;
        }
        let t = t_years.max(0.0);
        let beta = self.beta.clamp(0.0, 1.0);
        let one_m_b = 1.0 - beta;
        let rho = self.rho.clamp(-0.999, 0.999);
        let nu = self.nu.max(0.0);
        let alpha = self.alpha;

        let fk = forward * strike;
        let fk_pow = fk.powf(0.5 * one_m_b).max(1e-12);
        let log_fk = (forward / strike).ln();

        // Time-correction bracket `[1 + (...) * T]`
        let c1 = (one_m_b * one_m_b / 24.0) * (alpha * alpha) / (fk_pow * fk_pow);
        let c2 = 0.25 * (rho * beta * nu * alpha) / fk_pow;
        let c3 = ((2.0 - 3.0 * rho * rho) / 24.0) * (nu * nu);
        let time_mult = (1.0 + (c1 + c2 + c3) * t).max(1e-6);

        // Near-ATM exact limit (`|ln(F/K)| < 1e-7`)
        if log_fk.abs() < 1e-7 {
            let f_pow = forward.powf(one_m_b).max(1e-12);
            return ((alpha / f_pow) * time_mult).clamp(IV_MIN, IV_MAX);
        }

        let log_fk2 = log_fk * log_fk;
        let log_fk4 = log_fk2 * log_fk2;
        let denom_corr =
            1.0 + (one_m_b * one_m_b / 24.0) * log_fk2 + (one_m_b.powi(4) / 1920.0) * log_fk4;
        let base = alpha / (fk_pow * denom_corr.max(1e-12));

        let z = (nu / alpha) * fk_pow * log_fk;
        let z_over_chi = if z.abs() < 1e-7 {
            1.0 - 0.5 * rho * z + ((3.0 * rho * rho - 1.0) / 6.0) * z * z
        } else {
            let disc = (1.0 - 2.0 * rho * z + z * z).max(1e-16).sqrt();
            let num = disc + z - rho;
            let den = (1.0 - rho).max(1e-12);
            if num <= 1e-15 {
                1.0
            } else {
                let chi = (num / den).ln();
                if chi.abs() < 1e-12 {
                    1.0
                } else {
                    z / chi
                }
            }
        };

        (base * z_over_chi * time_mult).clamp(IV_MIN, IV_MAX)
    }

    /// Calibrates `(alpha, rho, nu)` for fixed `beta in [0.0, 1.0]` against `(strike, iv)` market quotes.
    pub fn fit(
        strikes_and_ivs: &[(f64, f64)],
        forward: f64,
        t_years: f64,
        beta: f64,
    ) -> Option<Self> {
        if forward <= 0.0 || t_years < 0.0 || strikes_and_ivs.len() < 3 {
            return None;
        }
        let b = beta.clamp(0.0, 1.0);
        let pts: Vec<(f64, f64)> = strikes_and_ivs
            .iter()
            .copied()
            .filter(|(k, iv)| *k > 0.0 && k.is_finite() && *iv > IV_MIN && iv.is_finite())
            .collect();
        if pts.len() < 3 {
            return None;
        }
        let atm_iv = pts
            .iter()
            .min_by(|x, y| (x.0 - forward).abs().total_cmp(&(y.0 - forward).abs()))
            .map(|p| p.1)
            .unwrap_or(0.25)
            .max(1e-3);
        let seed_alpha = (atm_iv * forward.powf(1.0 - b)).max(1e-4);

        let mut best = SabrParams {
            alpha: seed_alpha,
            beta: b,
            rho: -0.20,
            nu: 0.50,
        };
        let loss = |p: SabrParams| -> f64 {
            if p.alpha <= 1e-6 || p.rho.abs() >= 0.995 || p.nu < 0.0 || p.nu > 10.0 {
                return f64::INFINITY;
            }
            pts.iter()
                .map(|(k, iv)| {
                    let err = p.implied_vol(forward, *k, t_years) - *iv;
                    err * err
                })
                .sum()
        };
        let mut best_loss = loss(best);
        let mut step_a = (seed_alpha * 0.45).max(1e-4);
        let mut step_r = 0.30;
        let mut step_n = 0.35;

        for _ in 0..32 {
            for dir in [-1.0_f64, 1.0_f64] {
                for idx in 0..3 {
                    let mut cand = best;
                    match idx {
                        0 => cand.alpha = (cand.alpha + dir * step_a).max(1e-5),
                        1 => cand.rho = (cand.rho + dir * step_r).clamp(-0.99, 0.99),
                        _ => cand.nu = (cand.nu + dir * step_n).clamp(1e-4, 8.0),
                    }
                    let l = loss(cand);
                    if l < best_loss {
                        best = cand;
                        best_loss = l;
                    }
                }
            }
            step_a *= 0.70;
            step_r *= 0.70;
            step_n *= 0.70;
        }
        Some(best)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn essvi_surface_enforces_butterfly_and_calendar_no_arbitrage_on_crossed_input_slices() {
        // Construct 3 maturities where raw mid-slice quotes intentionally dip below front-slice
        // variance and carry steep skew — EssviSurface::fit_slices must enforce dw/dT >= 0 and g(k) >= 0!
        let fwd = 500.0_f64;
        let strikes = [420.0_f64, 450.0, 480.0, 500.0, 520.0, 550.0, 580.0];
        let s1: Vec<(f64, f64)> = strikes
            .iter()
            .map(|&k| {
                let m = (k / fwd).ln();
                (k, 0.24 - 0.18 * m + 0.30 * m * m)
            })
            .collect();
        // Raw total variance at T=0.12 if IV=0.15 would be < T=0.08 @ IV=0.24 (calendar violation in raw input!)
        let s2: Vec<(f64, f64)> = strikes
            .iter()
            .map(|&k| {
                let m = (k / fwd).ln();
                (k, 0.16 - 0.22 * m + 0.35 * m * m)
            })
            .collect();
        let s3: Vec<(f64, f64)> = strikes
            .iter()
            .map(|&k| {
                let m = (k / fwd).ln();
                (k, 0.22 - 0.15 * m + 0.20 * m * m)
            })
            .collect();

        let surf = EssviSurface::fit_slices(
            "SPY",
            fwd,
            &[
                (20260717, 0.08, fwd, s1),
                (20260821, 0.12, fwd, s2),
                (20261016, 0.30, fwd, s3),
            ],
        )
        .expect("eSSVI fit succeeds");

        let report = surf.verify_no_arbitrage(-1.0, 1.0, 80);
        assert!(
            report.calendar_arbitrage_free,
            "calendar arbitrage detected: min dw/dT = {}",
            report.min_calendar_dw_dt
        );
        assert!(
            report.butterfly_arbitrage_free,
            "butterfly arbitrage detected: min g(k) = {}",
            report.min_butterfly_g
        );
    }

    #[test]
    fn sabr_calibration_recovers_synthetic_smile_within_sub_1e4_tolerance() {
        let true_sabr = SabrParams {
            alpha: 0.95,
            beta: 0.5,
            rho: -0.35,
            nu: 0.55,
        };
        let fwd = 100.0;
        let t = 0.5;
        let quotes: Vec<(f64, f64)> = [75.0, 85.0, 92.0, 100.0, 108.0, 118.0, 130.0]
            .iter()
            .map(|&k| (k, true_sabr.implied_vol(fwd, k, t)))
            .collect();

        let fitted = SabrParams::fit(&quotes, fwd, t, 0.5).expect("SABR fit succeeds");
        for (k, mkt_iv) in &quotes {
            let model_iv = fitted.implied_vol(fwd, *k, t);
            let rel_err = (model_iv - *mkt_iv).abs() / mkt_iv.max(1e-6);
            assert!(
                rel_err < 1e-4,
                "SABR fit error at K={k}: model={model_iv:.6} vs target={mkt_iv:.6} (rel={rel_err:.2e})"
            );
        }
    }
}
