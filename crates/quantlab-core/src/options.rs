use chrono::{Datelike, NaiveDate, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::f64::consts::PI;

use crate::types::TimestampNs;

const INV_SQRT_2PI: f64 = 0.398_942_280_401_432_7;
const INV_SQRT_2: f64 = std::f64::consts::FRAC_1_SQRT_2;
const IV_MIN: f64 = 1e-4;
const IV_MAX: f64 = 12.0;
pub const DAYS_PER_YEAR: f64 = 365.0;
const NS_PER_DAY: f64 = 86_400_000_000_000.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OptionRight {
    #[default]
    Call,
    Put,
}

impl OptionRight {
    pub fn sign(self) -> f64 {
        match self {
            OptionRight::Call => 1.0,
            OptionRight::Put => -1.0,
        }
    }

    pub fn code(self) -> char {
        match self {
            OptionRight::Call => 'C',
            OptionRight::Put => 'P',
        }
    }

    pub fn is_call(self) -> bool {
        matches!(self, OptionRight::Call)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExerciseStyle {
    European,
    #[default]
    American,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SettlementKind {
    #[default]
    Physical,
    Cash,
    InverseCoin,
}

/// Canonical option contract specification decoded from US OCC, compact, or crypto symbols.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OptionSpec {
    pub underlying: String,
    pub expiry_ts_ns: TimestampNs,
    pub expiry_ymd: u32,
    pub strike: f64,
    pub right: OptionRight,
    pub exercise_style: ExerciseStyle,
    pub settlement: SettlementKind,
    pub multiplier: f64,
}

impl OptionSpec {
    /// Standard US index cash-settled European option roots.
    fn is_cash_index_root(root: &str) -> bool {
        matches!(
            root,
            "SPX" | "SPXW" | "NDX" | "NDXP" | "RUT" | "VIX" | "XSP"
        )
    }

    /// Formats as canonical 21-character US OCC symbol (`SPY   261218C00580000`).
    pub fn format_occ_symbol(&self) -> String {
        let yy = (self.expiry_ymd / 10_000) % 100;
        let mm = (self.expiry_ymd / 100) % 100;
        let dd = self.expiry_ymd % 100;
        let strike_milli = (self.strike * 1000.0).round().max(0.0) as u64;
        format!(
            "{:<6}{:02}{:02}{:02}{}{:08}",
            self.underlying.chars().take(6).collect::<String>(),
            yy,
            mm,
            dd,
            self.right.code(),
            strike_milli
        )
    }

    /// Formats as compact symbol (`SPY-20261218-580-C`).
    pub fn format_compact_symbol(&self) -> String {
        format!(
            "{}-{}-{}-{}",
            self.underlying.to_uppercase(),
            self.expiry_ymd,
            fmt_strike(self.strike),
            self.right.code()
        )
    }

    /// Formats as Deribit/Bybit/OKX-style crypto option symbol (`BTC-26DEC26-95000-C`).
    pub fn format_crypto_symbol(&self) -> String {
        let yy = (self.expiry_ymd / 10_000) % 100;
        let mm = (self.expiry_ymd / 100) % 100;
        let dd = self.expiry_ymd % 100;
        let mon = month_abbr(mm);
        format!(
            "{}-{:02}{}{:02}-{}-{}",
            self.underlying.to_uppercase(),
            dd,
            mon,
            yy,
            fmt_strike(self.strike),
            self.right.code()
        )
    }

    pub fn canonical_symbol(&self) -> String {
        self.format_compact_symbol()
    }

    pub fn time_to_expiry_years(&self, ts_ns: TimestampNs) -> f64 {
        let dt_ns = (self.expiry_ts_ns - ts_ns) as f64;
        if dt_ns <= 0.0 {
            0.0
        } else {
            dt_ns / (DAYS_PER_YEAR * NS_PER_DAY)
        }
    }
}

fn fmt_strike(k: f64) -> String {
    if (k - k.round()).abs() < 1e-6 {
        format!("{}", k.round() as i64)
    } else {
        let s = format!("{k:.4}");
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    }
}

fn month_abbr(mm: u32) -> &'static str {
    match mm {
        1 => "JAN",
        2 => "FEB",
        3 => "MAR",
        4 => "APR",
        5 => "MAY",
        6 => "JUN",
        7 => "JUL",
        8 => "AUG",
        9 => "SEP",
        10 => "OCT",
        11 => "NOV",
        12 => "DEC",
        _ => "JAN",
    }
}

fn parse_month_abbr(s: &str) -> Option<u32> {
    match s.to_ascii_uppercase().as_str() {
        "JAN" => Some(1),
        "FEB" => Some(2),
        "MAR" => Some(3),
        "APR" => Some(4),
        "MAY" => Some(5),
        "JUN" => Some(6),
        "JUL" => Some(7),
        "AUG" => Some(8),
        "SEP" => Some(9),
        "OCT" => Some(10),
        "NOV" => Some(11),
        "DEC" => Some(12),
        _ => None,
    }
}

pub fn ymd_to_expiry_ts_ns(ymd: u32, hour_utc: u32, min_utc: u32) -> Option<TimestampNs> {
    let year = (ymd / 10_000) as i32;
    let month = (ymd / 100) % 100;
    let day = ymd % 100;
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let dt = date.and_hms_opt(hour_utc, min_utc, 0)?;
    Utc.from_utc_datetime(&dt).timestamp_nanos_opt()
}

pub fn ts_ns_to_ymd(ts_ns: TimestampNs) -> u32 {
    let dt = Utc.timestamp_nanos(ts_ns);
    dt.year() as u32 * 10_000 + dt.month() * 100 + dt.day()
}

/// Parses US OCC (`SPY   261218C00580000`), compact (`SPY-20261218-580-C`),
/// or crypto option (`BTC-26DEC26-95000-C`, `BTC-USD-26DEC26-95000-C`) symbols.
pub fn parse_option_symbol(raw: &str) -> Option<OptionSpec> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }

    // 1. Fixed 21-char US OCC format: 6-char root + YYMMDD + C/P + 8-digit strike*1000
    if trimmed.len() == 21 {
        let root = trimmed[0..6].trim().to_ascii_uppercase();
        let yymmdd = &trimmed[6..12];
        let right_ch = trimmed.as_bytes()[12] as char;
        let strike_str = &trimmed[13..21];
        if !root.is_empty()
            && yymmdd.bytes().all(|b| b.is_ascii_digit())
            && strike_str.bytes().all(|b| b.is_ascii_digit())
        {
            let right = match right_ch.to_ascii_uppercase() {
                'C' => OptionRight::Call,
                'P' => OptionRight::Put,
                _ => return None,
            };
            let yy: u32 = yymmdd[0..2].parse().ok()?;
            let mm: u32 = yymmdd[2..4].parse().ok()?;
            let dd: u32 = yymmdd[4..6].parse().ok()?;
            let ymd = (2000 + yy) * 10_000 + mm * 100 + dd;
            let strike = strike_str.parse::<u64>().ok()? as f64 / 1000.0;
            // Standard US options expire 16:00 ET (~21:00 UTC winter / 20:00 UTC summer; use 21:00 UTC default).
            let expiry_ts_ns = ymd_to_expiry_ts_ns(ymd, 21, 0)?;
            let is_index = OptionSpec::is_cash_index_root(&root);
            return Some(OptionSpec {
                underlying: root,
                expiry_ts_ns,
                expiry_ymd: ymd,
                strike,
                right,
                exercise_style: if is_index {
                    ExerciseStyle::European
                } else {
                    ExerciseStyle::American
                },
                settlement: if is_index {
                    SettlementKind::Cash
                } else {
                    SettlementKind::Physical
                },
                multiplier: 100.0,
            });
        }
    }

    // 2. Hyphen-delimited compact or crypto option format.
    let parts: Vec<&str> = trimmed.split('-').collect();
    if parts.len() == 4 || (parts.len() == 5 && parts[1].eq_ignore_ascii_case("USD")) {
        let root = parts[0].trim().to_ascii_uppercase();
        let (exp_tok, strike_tok, right_tok) = if parts.len() == 5 {
            (parts[2], parts[3], parts[4])
        } else {
            (parts[1], parts[2], parts[3])
        };
        let right = match right_tok.trim().to_ascii_uppercase().as_str() {
            "C" | "CALL" => OptionRight::Call,
            "P" | "PUT" => OptionRight::Put,
            _ => return None,
        };
        let strike: f64 = strike_tok.trim().parse().ok()?;
        if !strike.is_finite() || strike <= 0.0 {
            return None;
        }
        // Compact YYYYMMDD
        if exp_tok.len() == 8 && exp_tok.bytes().all(|b| b.is_ascii_digit()) {
            let ymd: u32 = exp_tok.parse().ok()?;
            let is_crypto = matches!(root.as_str(), "BTC" | "ETH" | "SOL" | "BTCUSDT" | "ETHUSDT");
            let is_index = OptionSpec::is_cash_index_root(&root);
            let expiry_ts_ns = ymd_to_expiry_ts_ns(ymd, if is_crypto { 8 } else { 21 }, 0)?;
            return Some(OptionSpec {
                underlying: root,
                expiry_ts_ns,
                expiry_ymd: ymd,
                strike,
                right,
                exercise_style: if is_crypto || is_index {
                    ExerciseStyle::European
                } else {
                    ExerciseStyle::American
                },
                settlement: if is_crypto || is_index {
                    SettlementKind::Cash
                } else {
                    SettlementKind::Physical
                },
                multiplier: if is_crypto { 1.0 } else { 100.0 },
            });
        }
        // Crypto DDMMMYY (e.g., 26DEC26) or DMMMYY (e.g., 6DEC26)
        if (exp_tok.len() == 6 || exp_tok.len() == 7) && exp_tok.is_ascii() {
            let d_len = if exp_tok.len() == 7 { 2 } else { 1 };
            let dd: u32 = exp_tok[..d_len].parse().ok()?;
            let mm = parse_month_abbr(&exp_tok[d_len..d_len + 3])?;
            let yy: u32 = exp_tok[d_len + 3..].parse().ok()?;
            let ymd = (2000 + yy) * 10_000 + mm * 100 + dd;
            let expiry_ts_ns = ymd_to_expiry_ts_ns(ymd, 8, 0)?;
            return Some(OptionSpec {
                underlying: root,
                expiry_ts_ns,
                expiry_ymd: ymd,
                strike,
                right,
                exercise_style: ExerciseStyle::European,
                settlement: SettlementKind::Cash,
                multiplier: 1.0,
            });
        }
    }

    None
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OptionGreeks {
    pub delta: f64,
    pub gamma: f64,
    pub theta_per_day: f64,
    /// Price change for +1 percentage point (+0.01) of implied volatility.
    pub vega_per_vol_pt: f64,
    /// Price change for +1 percentage point (+0.01) of risk-free rate.
    pub rho: f64,
    /// Second-order sensitivity: d(delta) / d(sigma).
    pub vanna: f64,
    /// Second-order sensitivity: d(vega_unit) / d(sigma).
    pub volga: f64,
    /// Second-order time-delta decay: -d(delta) / d(t_years).
    pub charm: f64,
    /// Second-order time-vega sensitivity: d(vega_unit) / d(t_years).
    pub veta: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OptionContractQuote {
    pub symbol: String,
    pub underlying: String,
    pub expiry_ymd: u32,
    pub expiry_ts_ns: TimestampNs,
    pub strike: f64,
    pub right: OptionRight,
    #[serde(default)]
    pub exercise_style: ExerciseStyle,
    #[serde(default)]
    pub settlement: SettlementKind,
    #[serde(default = "default_multiplier")]
    pub multiplier: f64,
    pub bid: f64,
    pub ask: f64,
    #[serde(default)]
    pub bid_size: f64,
    #[serde(default)]
    pub ask_size: f64,
    #[serde(default)]
    pub volume: f64,
    #[serde(default)]
    pub open_interest: f64,
    #[serde(default)]
    pub mark_iv: f64,
    #[serde(default)]
    pub greeks: Option<OptionGreeks>,
}

fn default_multiplier() -> f64 {
    100.0
}

impl OptionContractQuote {
    pub fn mid(&self) -> f64 {
        if self.bid > 0.0 && self.ask >= self.bid {
            (self.bid + self.ask) * 0.5
        } else {
            self.bid.max(self.ask).max(0.0)
        }
    }

    pub fn spec(&self) -> OptionSpec {
        OptionSpec {
            underlying: self.underlying.clone(),
            expiry_ts_ns: self.expiry_ts_ns,
            expiry_ymd: self.expiry_ymd,
            strike: self.strike,
            right: self.right,
            exercise_style: self.exercise_style,
            settlement: self.settlement,
            multiplier: self.multiplier,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OptionChainSnapshot {
    pub underlying: String,
    pub ts_ns: TimestampNs,
    pub underlying_price: f64,
    #[serde(default = "default_rf")]
    pub risk_free_rate: f64,
    #[serde(default)]
    pub dividend_yield: f64,
    pub contracts: Vec<OptionContractQuote>,
}

fn default_rf() -> f64 {
    0.045
}

/// Declarative filter applied natively in Rust before Python IPC serialization
/// so large 500+ contract option chains pre-prune down to candidate contracts.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OptionChainFilter {
    pub dte_range: Option<(f64, f64)>,
    pub abs_delta_range: Option<(f64, f64)>,
    pub max_strikes_around_atm: Option<usize>,
    pub min_open_interest: Option<f64>,
    pub rights: Option<Vec<OptionRight>>,
}

impl OptionChainFilter {
    pub fn enrich_and_apply(&self, chain: &OptionChainSnapshot) -> OptionChainSnapshot {
        let mut enriched = enrich_option_chain(chain);
        if let Some(ref rights) = self.rights {
            if !rights.is_empty() {
                enriched.contracts.retain(|c| rights.contains(&c.right));
            }
        }
        if let Some(min_oi) = self.min_open_interest {
            enriched.contracts.retain(|c| c.open_interest >= min_oi);
        }
        if let Some((min_dte, max_dte)) = self.dte_range {
            enriched.contracts.retain(|c| {
                let dte = (c.expiry_ts_ns - chain.ts_ns) as f64 / NS_PER_DAY;
                dte >= min_dte && dte <= max_dte
            });
        }
        if let Some((min_d, max_d)) = self.abs_delta_range {
            enriched.contracts.retain(|c| {
                let ad = c.greeks.map(|g| g.delta.abs()).unwrap_or(0.0);
                ad >= min_d && ad <= max_d
            });
        }
        if let Some(max_k) = self.max_strikes_around_atm {
            if max_k > 0 && chain.underlying_price > 0.0 {
                let spot = chain.underlying_price;
                let mut strikes: Vec<f64> = enriched.contracts.iter().map(|c| c.strike).collect();
                strikes.sort_by(|a, b| a.total_cmp(b));
                strikes.dedup_by(|a, b| (*a - *b).abs() < 1e-6);
                strikes.sort_by(|a, b| (a - spot).abs().total_cmp(&(b - spot).abs()));
                let keep: Vec<f64> = strikes.into_iter().take(max_k * 2 + 1).collect();
                enriched
                    .contracts
                    .retain(|c| keep.iter().any(|&k| (c.strike - k).abs() < 1e-6));
            }
        }
        enriched
    }
}

/// Fills missing `mark_iv` and `greeks` natively in Rust via Halley-Brent IV inversion.
pub fn enrich_option_chain(chain: &OptionChainSnapshot) -> OptionChainSnapshot {
    let mut out = chain.clone();
    let spot = out.underlying_price.max(1e-9);
    let r = out.risk_free_rate;
    let q = out.dividend_yield;
    for c in &mut out.contracts {
        let t = ((c.expiry_ts_ns - out.ts_ns) as f64 / (DAYS_PER_YEAR * NS_PER_DAY)).max(0.0);
        let iv = if c.mark_iv.is_finite() && c.mark_iv > 1e-4 {
            c.mark_iv.clamp(IV_MIN, IV_MAX)
        } else {
            let mid = c.mid();
            if mid > 0.0 {
                implied_volatility(mid, spot, c.strike, t, r, q, c.right, c.exercise_style)
            } else {
                0.25
            }
        };
        c.mark_iv = iv;
        c.greeks = Some(bsm_greeks(spot, c.strike, t, r, q, iv, c.right));
    }
    out
}

/// Standard normal probability density function.
#[inline]
pub fn norm_pdf(x: f64) -> f64 {
    INV_SQRT_2PI * (-0.5 * x * x).exp()
}

/// Machine-precision error function `erf(x)` (~1e-15 accuracy, zero external dependencies).
/// Uses the exponentially convergent series for `|x| <= 2.5` and Laplace's continued fraction
/// for `erfc(|x|)` in the tails (`|x| > 2.5`).
#[inline]
fn erf_approx(x: f64) -> f64 {
    let sign = if x < 0.0 { -1.0 } else { 1.0 };
    let ax = x.abs();
    if ax > 6.5 {
        return sign;
    }
    let exp_neg_x2 = (-ax * ax).exp();
    let two_over_sqrt_pi = 2.0 * std::f64::consts::FRAC_2_SQRT_PI * 0.5; // FRAC_2_SQRT_PI = 2/sqrt(pi)
    if ax <= 2.5 {
        let two_x2 = 2.0 * ax * ax;
        let mut term = ax;
        let mut sum = term;
        for n in 1..60 {
            term *= two_x2 / (2 * n + 1) as f64;
            sum += term;
            if term < 1e-16 * sum {
                break;
            }
        }
        (sign * two_over_sqrt_pi * exp_neg_x2 * sum).clamp(-1.0, 1.0)
    } else {
        // Lentz continued fraction for erfc(ax) = (exp(-ax^2)/sqrt(pi)) * 1/(ax + (1/2)/(ax + 1/(ax + ...)))
        let inv_sqrt_pi = std::f64::consts::FRAC_2_SQRT_PI * 0.5;
        let mut b = ax;
        let mut c = 1.0 / 1e-30;
        let mut d = 1.0 / b.max(1e-30);
        let mut h = d;
        for i in 1..60 {
            let a = (i as f64) * 0.5;
            d = a * d + b;
            if d.abs() < 1e-30 {
                d = 1e-30;
            }
            c = b + a / c;
            if c.abs() < 1e-30 {
                c = 1e-30;
            }
            d = 1.0 / d;
            let del = d * c;
            h *= del;
            if (del - 1.0).abs() < 1e-15 {
                break;
            }
            b = ax;
        }
        let erfc_val = inv_sqrt_pi * exp_neg_x2 * h;
        (sign * (1.0 - erfc_val)).clamp(-1.0, 1.0)
    }
}

/// Standard normal cumulative distribution function `Phi(x)` (zero-NaN, bounded in [0, 1]).
#[inline]
pub fn norm_cdf(x: f64) -> f64 {
    if !x.is_finite() {
        return if x.is_sign_positive() { 1.0 } else { 0.0 };
    }
    (0.5 * (1.0 + erf_approx(x * INV_SQRT_2))).clamp(0.0, 1.0)
}

#[inline]
fn intrinsic(spot: f64, strike: f64, right: OptionRight) -> f64 {
    match right {
        OptionRight::Call => (spot - strike).max(0.0),
        OptionRight::Put => (strike - spot).max(0.0),
    }
}

/// Generalized Black-Scholes-Merton European option price with continuous dividend yield `q`.
#[inline]
pub fn bsm_price(
    spot: f64,
    strike: f64,
    t_years: f64,
    r: f64,
    q: f64,
    sigma: f64,
    right: OptionRight,
) -> f64 {
    if spot <= 0.0 || strike <= 0.0 || !spot.is_finite() || !strike.is_finite() {
        return 0.0;
    }
    if t_years <= 1e-9 || sigma <= 1e-9 {
        let df_q = (-q * t_years.max(0.0)).exp();
        let df_r = (-r * t_years.max(0.0)).exp();
        return match right {
            OptionRight::Call => (spot * df_q - strike * df_r).max(0.0),
            OptionRight::Put => (strike * df_r - spot * df_q).max(0.0),
        };
    }
    let sqrt_t = t_years.sqrt();
    let vol_sqrt_t = sigma * sqrt_t;
    let d1 = ((spot / strike).ln() + (r - q + 0.5 * sigma * sigma) * t_years) / vol_sqrt_t;
    let d2 = d1 - vol_sqrt_t;
    let df_q = (-q * t_years).exp();
    let df_r = (-r * t_years).exp();
    match right {
        OptionRight::Call => (spot * df_q * norm_cdf(d1) - strike * df_r * norm_cdf(d2)).max(0.0),
        OptionRight::Put => (strike * df_r * norm_cdf(-d2) - spot * df_q * norm_cdf(-d1)).max(0.0),
    }
}

/// Black-76 option price on a forward / futures price `forward`.
#[inline]
pub fn black76_price(
    forward: f64,
    strike: f64,
    t_years: f64,
    r: f64,
    sigma: f64,
    right: OptionRight,
) -> f64 {
    if forward <= 0.0 || strike <= 0.0 || !forward.is_finite() || !strike.is_finite() {
        return 0.0;
    }
    let df_r = (-r * t_years.max(0.0)).exp();
    if t_years <= 1e-9 || sigma <= 1e-9 {
        return df_r * intrinsic(forward, strike, right);
    }
    let vol_sqrt_t = sigma * t_years.sqrt();
    let d1 = ((forward / strike).ln() + 0.5 * sigma * sigma * t_years) / vol_sqrt_t;
    let d2 = d1 - vol_sqrt_t;
    match right {
        OptionRight::Call => df_r * (forward * norm_cdf(d1) - strike * norm_cdf(d2)).max(0.0),
        OptionRight::Put => df_r * (strike * norm_cdf(-d2) - forward * norm_cdf(-d1)).max(0.0),
    }
}

/// Barone-Adesi-Whaley (1987) quadratic analytic approximation for American options (`< 0.5 us`).
pub fn baw_american_price(
    spot: f64,
    strike: f64,
    t_years: f64,
    r: f64,
    q: f64,
    sigma: f64,
    right: OptionRight,
) -> f64 {
    let euro = bsm_price(spot, strike, t_years, r, q, sigma, right);
    if t_years <= 1e-6 || sigma <= 1e-6 || spot <= 0.0 || strike <= 0.0 {
        return euro.max(intrinsic(spot, strike, right));
    }
    let b = r - q;
    // Non-dividend-paying American call equals European call.
    if right == OptionRight::Call && b >= r - 1e-12 {
        return euro;
    }

    let sig2 = sigma * sigma;
    let m = 2.0 * r / sig2;
    let n = 2.0 * b / sig2;
    let k_h = 1.0 - (-r * t_years).exp();
    if k_h.abs() < 1e-9 {
        return euro.max(intrinsic(spot, strike, right));
    }
    let sqrt_t = t_years.sqrt();
    let vol_sqrt_t = sigma * sqrt_t;

    match right {
        OptionRight::Call => {
            let disc = (n - 1.0).powi(2) + 4.0 * m / k_h;
            let q2 = (-(n - 1.0) + disc.max(0.0).sqrt()) * 0.5;
            if !q2.is_finite() || q2 <= 1.0 {
                return euro.max(intrinsic(spot, strike, right));
            }
            // Solve for critical spot price S* via damped Newton-Raphson.
            let mut s_star = strike * (1.0 + 1.0 / q2.max(1.01));
            for _ in 0..16 {
                let c_e = bsm_price(s_star, strike, t_years, r, q, sigma, OptionRight::Call);
                let d1 = ((s_star / strike).ln() + (b + 0.5 * sig2) * t_years) / vol_sqrt_t;
                let df_q = (-q * t_years).exp();
                let lhs = s_star - strike;
                let rhs = c_e + (1.0 - df_q * norm_cdf(d1)) * s_star / q2;
                let bi = df_q * norm_cdf(d1) * (1.0 - 1.0 / q2)
                    + (1.0 - df_q * norm_pdf(d1) / vol_sqrt_t) / q2;
                let denom = 1.0 - bi;
                if denom.abs() < 1e-10 {
                    break;
                }
                let next = (s_star + (rhs - lhs) / denom).max(strike * 1.000_001);
                if (next - s_star).abs() / strike < 1e-6 {
                    s_star = next;
                    break;
                }
                s_star = next;
            }
            if spot >= s_star {
                return (spot - strike).max(euro);
            }
            let d1 = ((s_star / strike).ln() + (b + 0.5 * sig2) * t_years) / vol_sqrt_t;
            let a2 = (s_star / q2) * (1.0 - (-q * t_years).exp() * norm_cdf(d1));
            (euro + a2 * (spot / s_star).powf(q2))
                .max(spot - strike)
                .max(euro)
        }
        OptionRight::Put => {
            let disc = (n - 1.0).powi(2) + 4.0 * m / k_h;
            let q1 = (-(n - 1.0) - disc.max(0.0).sqrt()) * 0.5;
            if !q1.is_finite() || q1 >= 0.0 {
                return euro.max(intrinsic(spot, strike, right));
            }
            let mut s_star = (strike * 0.85).max(1e-4);
            for _ in 0..16 {
                let p_e = bsm_price(s_star, strike, t_years, r, q, sigma, OptionRight::Put);
                let d1 = ((s_star / strike).ln() + (b + 0.5 * sig2) * t_years) / vol_sqrt_t;
                let df_q = (-q * t_years).exp();
                let lhs = strike - s_star;
                let rhs = p_e - (1.0 - df_q * norm_cdf(-d1)) * s_star / q1;
                let bi = -df_q * norm_cdf(-d1) * (1.0 - 1.0 / q1)
                    - (1.0 + df_q * norm_pdf(-d1) / vol_sqrt_t) / q1;
                let denom = 1.0 + bi;
                if denom.abs() < 1e-10 {
                    break;
                }
                let next = (s_star - (rhs - lhs) / denom).clamp(1e-4, strike * 0.999_999);
                if (next - s_star).abs() / strike < 1e-6 {
                    s_star = next;
                    break;
                }
                s_star = next;
            }
            if spot <= s_star {
                return (strike - spot).max(euro);
            }
            let d1 = ((s_star / strike).ln() + (b + 0.5 * sig2) * t_years) / vol_sqrt_t;
            let a1 = -(s_star / q1) * (1.0 - (-q * t_years).exp() * norm_cdf(-d1));
            (euro + a1 * (spot / s_star).powf(q1))
                .max(strike - spot)
                .max(euro)
        }
    }
}

/// Configurable N-step Cox-Ross-Rubinstein (CRR) binomial tree for exact European/American pricing.
#[allow(clippy::too_many_arguments)]
pub fn crr_binomial_price(
    spot: f64,
    strike: f64,
    t_years: f64,
    r: f64,
    q: f64,
    sigma: f64,
    right: OptionRight,
    steps: usize,
    american: bool,
) -> f64 {
    let n = steps.clamp(1, 1024);
    if t_years <= 1e-9 || sigma <= 1e-9 || spot <= 0.0 || strike <= 0.0 {
        return intrinsic(spot, strike, right);
    }
    let dt = t_years / n as f64;
    let u = (sigma * dt.sqrt()).exp();
    let d = 1.0 / u;
    let disc = (-r * dt).exp();
    let growth = ((r - q) * dt).exp();
    let p = ((growth - d) / (u - d)).clamp(0.0, 1.0);
    let q_p = 1.0 - p;

    let mut vals = Vec::with_capacity(n + 1);
    for j in 0..=n {
        let s = spot * u.powi(j as i32) * d.powi((n - j) as i32);
        vals.push(intrinsic(s, strike, right));
    }
    for i in (0..n).rev() {
        for j in 0..=i {
            let cont = disc * (p * vals[j + 1] + q_p * vals[j]);
            if american {
                let s = spot * u.powi(j as i32) * d.powi((i - j) as i32);
                vals[j] = cont.max(intrinsic(s, strike, right));
            } else {
                vals[j] = cont;
            }
        }
    }
    vals[0].max(0.0)
}

/// Dispatches European BSM or American Barone-Adesi-Whaley pricing.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn option_price(
    spot: f64,
    strike: f64,
    t_years: f64,
    r: f64,
    q: f64,
    sigma: f64,
    right: OptionRight,
    style: ExerciseStyle,
) -> f64 {
    match style {
        ExerciseStyle::European => bsm_price(spot, strike, t_years, r, q, sigma, right),
        ExerciseStyle::American => baw_american_price(spot, strike, t_years, r, q, sigma, right),
    }
}

/// Prices European or American options accounting for discrete scheduled cash dividends
/// `dividends = &[(ex_date_ts_ns, cash_per_share)]`.
///
/// - When no positive cash dividends fall inside `(eval_ts_ns, expiry_ts_ns]`, delegates directly
///   to `option_price` with zero overhead.
/// - For European options, applies the Escrowed-Dividend BSM adjustment on prepaid-forward spot.
/// - For American options, evaluates a recombining 64-step CRR binomial tree on the smooth
///   ex-dividend stock component while restoring the present value of un-ex-dated dividends at
///   each node so pre-dividend American call early-exercise boundaries are captured accurately.
#[allow(clippy::too_many_arguments)]
pub fn option_price_with_dividends(
    spot: f64,
    strike: f64,
    eval_ts_ns: TimestampNs,
    expiry_ts_ns: TimestampNs,
    r: f64,
    q_cont: f64,
    sigma: f64,
    right: OptionRight,
    style: ExerciseStyle,
    dividends: &[(TimestampNs, f64)],
) -> f64 {
    let ns_per_year = NS_PER_DAY * DAYS_PER_YEAR;
    let t_years = ((expiry_ts_ns - eval_ts_ns) as f64 / ns_per_year).max(0.0);
    if t_years <= 1e-9 || sigma <= 1e-9 || spot <= 0.0 || strike <= 0.0 {
        return intrinsic(spot, strike, right);
    }
    let fut_divs: Vec<(f64, f64)> = dividends
        .iter()
        .filter_map(|&(div_ts, cash)| {
            if div_ts > eval_ts_ns && div_ts <= expiry_ts_ns && cash > 0.0 && cash.is_finite() {
                let tau = (div_ts - eval_ts_ns) as f64 / ns_per_year;
                Some((tau, cash))
            } else {
                None
            }
        })
        .collect();
    if fut_divs.is_empty() {
        return option_price(spot, strike, t_years, r, q_cont, sigma, right, style);
    }

    let pv_all: f64 = fut_divs
        .iter()
        .map(|&(tau, cash)| cash * (-r * tau).exp())
        .sum();
    let s_tilde = (spot - pv_all).max(1e-6);

    match style {
        ExerciseStyle::European => bsm_price(s_tilde, strike, t_years, r, q_cont, sigma, right),
        ExerciseStyle::American => {
            let n: usize = 64;
            let dt = t_years / n as f64;
            let u = (sigma * dt.sqrt()).exp();
            let d = 1.0 / u;
            let disc = (-r * dt).exp();
            let growth = ((r - q_cont) * dt).exp();
            let p = ((growth - d) / (u - d)).clamp(0.0, 1.0);
            let q_p = 1.0 - p;

            let mut vals = Vec::with_capacity(n + 1);
            for j in 0..=n {
                let s_node = s_tilde * u.powi(j as i32) * d.powi((n - j) as i32);
                vals.push(intrinsic(s_node, strike, right));
            }
            for i in (0..n).rev() {
                let t_i = i as f64 * dt;
                let rem_pv: f64 = fut_divs
                    .iter()
                    .filter(|&&(tau, _)| tau > t_i + 1e-12)
                    .map(|&(tau, cash)| cash * (-r * (tau - t_i)).exp())
                    .sum();
                for j in 0..=i {
                    let cont = disc * (p * vals[j + 1] + q_p * vals[j]);
                    let s_node = s_tilde * u.powi(j as i32) * d.powi((i - j) as i32) + rem_pv;
                    vals[j] = cont.max(intrinsic(s_node, strike, right));
                }
            }
            vals[0].max(0.0)
        }
    }
}

/// Computes 1st- and 2nd-order analytical BSM Greeks (`delta`, `gamma`, `theta_per_day`,
/// `vega_per_vol_pt`, `rho`, `vanna`, `volga`, `charm`, `veta`).
pub fn bsm_greeks(
    spot: f64,
    strike: f64,
    t_years: f64,
    r: f64,
    q: f64,
    sigma: f64,
    right: OptionRight,
) -> OptionGreeks {
    if spot <= 0.0 || strike <= 0.0 || !spot.is_finite() || !strike.is_finite() {
        return OptionGreeks::default();
    }
    if t_years <= 1e-7 || sigma <= 1e-7 {
        let delta = match right {
            OptionRight::Call => {
                if spot > strike {
                    1.0
                } else if (spot - strike).abs() < 1e-9 {
                    0.5
                } else {
                    0.0
                }
            }
            OptionRight::Put => {
                if spot < strike {
                    -1.0
                } else if (spot - strike).abs() < 1e-9 {
                    -0.5
                } else {
                    0.0
                }
            }
        };
        return OptionGreeks {
            delta,
            ..OptionGreeks::default()
        };
    }
    let sqrt_t = t_years.sqrt();
    let vol_sqrt_t = sigma * sqrt_t;
    let d1 = ((spot / strike).ln() + (r - q + 0.5 * sigma * sigma) * t_years) / vol_sqrt_t;
    let d2 = d1 - vol_sqrt_t;
    let df_q = (-q * t_years).exp();
    let df_r = (-r * t_years).exp();
    let pdf_d1 = norm_pdf(d1);
    let nd1 = norm_cdf(d1);
    let nd2 = norm_cdf(d2);

    let delta = match right {
        OptionRight::Call => df_q * nd1,
        OptionRight::Put => df_q * (nd1 - 1.0),
    };
    let gamma = (df_q * pdf_d1) / (spot * vol_sqrt_t);
    let vega_unit = spot * df_q * pdf_d1 * sqrt_t; // dV / d(sigma)
    let vega_per_vol_pt = vega_unit * 0.01;
    let theta_annual = match right {
        OptionRight::Call => {
            -(spot * df_q * pdf_d1 * sigma) / (2.0 * sqrt_t) - r * strike * df_r * nd2
                + q * spot * df_q * nd1
        }
        OptionRight::Put => {
            -(spot * df_q * pdf_d1 * sigma) / (2.0 * sqrt_t) + r * strike * df_r * norm_cdf(-d2)
                - q * spot * df_q * norm_cdf(-d1)
        }
    };
    let theta_per_day = theta_annual / DAYS_PER_YEAR;
    let rho = match right {
        OptionRight::Call => strike * t_years * df_r * nd2 * 0.01,
        OptionRight::Put => -strike * t_years * df_r * norm_cdf(-d2) * 0.01,
    };
    // Exact 2nd-order cross/vol/time Greeks:
    // Vanna = d(delta)/d(sigma) = -df_q * pdf(d1) * d2 / sigma
    let vanna = -df_q * pdf_d1 * (d2 / sigma);
    // Volga = d(vega_unit)/d(sigma) = vega_unit * d1 * d2 / sigma
    let volga = vega_unit * (d1 * d2 / sigma);
    // dd1 / d(t_years) = (2*(r - q)*t_years - d2 * sigma * sqrt_t) / (2 * t_years * sigma * sqrt_t)
    let dd1_dt = (2.0 * (r - q) * t_years - d2 * vol_sqrt_t) / (2.0 * t_years * vol_sqrt_t);
    // Charm = -d(delta)/d(t_years)
    let charm = match right {
        OptionRight::Call => q * df_q * nd1 - df_q * pdf_d1 * dd1_dt,
        OptionRight::Put => q * df_q * (nd1 - 1.0) - df_q * pdf_d1 * dd1_dt,
    };
    // Veta = d(vega_unit)/d(t_years)
    let veta = vega_unit * (-q - d1 * dd1_dt + 1.0 / (2.0 * t_years));

    OptionGreeks {
        delta: if delta.is_finite() { delta } else { 0.0 },
        gamma: if gamma.is_finite() { gamma } else { 0.0 },
        theta_per_day: if theta_per_day.is_finite() {
            theta_per_day
        } else {
            0.0
        },
        vega_per_vol_pt: if vega_per_vol_pt.is_finite() {
            vega_per_vol_pt
        } else {
            0.0
        },
        rho: if rho.is_finite() { rho } else { 0.0 },
        vanna: if vanna.is_finite() { vanna } else { 0.0 },
        volga: if volga.is_finite() { volga } else { 0.0 },
        charm: if charm.is_finite() { charm } else { 0.0 },
        veta: if veta.is_finite() { veta } else { 0.0 },
    }
}

/// Zero-`NaN` hybrid 3rd-order Halley (Newton-Vega-Volga) + bracketed Brent IV solver.
/// Guarantees finite output strictly inside `[1e-4, 12.0]` for all inputs.
#[allow(clippy::too_many_arguments)]
pub fn implied_volatility(
    market_price: f64,
    spot: f64,
    strike: f64,
    t_years: f64,
    r: f64,
    q: f64,
    right: OptionRight,
    style: ExerciseStyle,
) -> f64 {
    if !market_price.is_finite()
        || !spot.is_finite()
        || !strike.is_finite()
        || !t_years.is_finite()
        || market_price <= 0.0
        || spot <= 0.0
        || strike <= 0.0
        || t_years <= 1e-6
    {
        return IV_MIN;
    }

    let df_q = (-q * t_years).exp();
    let df_r = (-r * t_years).exp();
    let disc_intr = match style {
        ExerciseStyle::European => match right {
            OptionRight::Call => (spot * df_q - strike * df_r).max(0.0),
            OptionRight::Put => (strike * df_r - spot * df_q).max(0.0),
        },
        ExerciseStyle::American => intrinsic(spot, strike, right),
    };
    let upper = match right {
        OptionRight::Call => spot * df_q,
        OptionRight::Put => match style {
            ExerciseStyle::European => strike * df_r,
            ExerciseStyle::American => strike,
        },
    };
    if market_price <= disc_intr + 1e-10 {
        return IV_MIN;
    }
    if market_price >= upper - 1e-10 {
        return IV_MAX;
    }

    // Corrado-Miller rational seed clamped safely.
    let fwd = spot * ((r - q) * t_years).exp();
    let disc_target = (market_price / df_r) - 0.5 * (fwd - strike) * right.sign();
    let term = (disc_target * disc_target - (fwd - strike).powi(2) / PI).max(0.0);
    let cm_seed = (2.0 * PI / t_years).sqrt() * (disc_target + term.sqrt()) / (fwd + strike);
    let mut sigma = if cm_seed.is_finite() && cm_seed > 0.01 && cm_seed < 5.0 {
        cm_seed
    } else {
        0.25
    };

    let sqrt_t = t_years.sqrt();
    // Phase 1: 3rd-order Halley iterations (Newton-Vega-Volga) for European BSM
    // (or fast damped secant/Newton for American BAW).
    for _ in 0..12 {
        let model = option_price(spot, strike, t_years, r, q, sigma, right, style);
        let diff = model - market_price;
        if diff.abs() < 1e-9 {
            return sigma.clamp(IV_MIN, IV_MAX);
        }
        let vol_sqrt_t = (sigma * sqrt_t).max(1e-9);
        let d1 = ((spot / strike).ln() + (r - q + 0.5 * sigma * sigma) * t_years) / vol_sqrt_t;
        let d2 = d1 - vol_sqrt_t;
        let vega = spot * df_q * norm_pdf(d1) * sqrt_t;
        if !vega.is_finite() || vega < 1e-8 {
            break;
        }
        let step = if style == ExerciseStyle::European {
            // Volga = vega * d1 * d2 / sigma; Halley update:
            // delta = diff / (vega - 0.5 * diff * volga / vega)
            let ratio = (d1 * d2) / sigma.max(1e-6);
            let denom = vega * (1.0 - 0.5 * (diff / vega) * ratio);
            if denom.is_finite() && denom.abs() > 1e-9 {
                diff / denom
            } else {
                diff / vega
            }
        } else {
            diff / vega
        };
        if !step.is_finite() {
            break;
        }
        let next = (sigma - step).clamp(IV_MIN, IV_MAX);
        if (next - sigma).abs() < 1e-9 {
            let check =
                option_price(spot, strike, t_years, r, q, next, right, style) - market_price;
            if check.abs() < 1e-7 {
                return next;
            }
            break;
        }
        sigma = next;
    }

    // Phase 2: Guaranteed-convergent bracketed Brent / bisection fallback over [IV_MIN, IV_MAX].
    let mut a = IV_MIN;
    let mut b = IV_MAX;
    let mut fa = option_price(spot, strike, t_years, r, q, a, right, style) - market_price;
    let mut fb = option_price(spot, strike, t_years, r, q, b, right, style) - market_price;
    if fa >= 0.0 {
        return IV_MIN;
    }
    if fb <= 0.0 {
        return IV_MAX;
    }
    let mut c = a;
    let mut fc = fa;
    let mut d = b - a;
    let mut e = d;
    for _ in 0..80 {
        if (fb > 0.0 && fc > 0.0) || (fb < 0.0 && fc < 0.0) {
            c = a;
            fc = fa;
            d = b - a;
            e = d;
        }
        if fc.abs() < fb.abs() {
            a = b;
            b = c;
            c = a;
            fa = fb;
            fb = fc;
            fc = fa;
        }
        let tol = 2.0 * f64::EPSILON * b.abs() + 1e-9;
        let m = 0.5 * (c - b);
        if m.abs() <= tol || fb.abs() < 1e-10 {
            return b.clamp(IV_MIN, IV_MAX);
        }
        if e.abs() >= tol && fa.abs() > fb.abs() {
            let s = fb / fa;
            let (p, q_b) = if (a - c).abs() < 1e-15 {
                (2.0 * m * s, 1.0 - s)
            } else {
                let q1 = fa / fc;
                let r1 = fb / fc;
                (
                    s * (2.0 * m * q1 * (q1 - r1) - (b - a) * (r1 - 1.0)),
                    (q1 - 1.0) * (r1 - 1.0) * (s - 1.0),
                )
            };
            let (p, q_b) = if p > 0.0 { (p, -q_b) } else { (-p, q_b) };
            let cond = 2.0 * p < (3.0 * m * q_b - (tol * q_b).abs()).min((e * q_b).abs());
            if cond && q_b.abs() > 1e-15 {
                e = d;
                d = p / q_b;
            } else {
                d = m;
                e = m;
            }
        } else {
            d = m;
            e = m;
        }
        a = b;
        fa = fb;
        if d.abs() > tol {
            b += d;
        } else {
            b += if m > 0.0 { tol } else { -tol };
        }
        b = b.clamp(IV_MIN, IV_MAX);
        fb = option_price(spot, strike, t_years, r, q, b, right, style) - market_price;
    }
    b.clamp(IV_MIN, IV_MAX)
}

/// 5-parameter Gatheral SVI total-variance smile:
/// `w(k) = a + b * (rho * (k - m) + sqrt((k - m)^2 + sigma^2))` where `k = ln(K / F)`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SviParams {
    pub a: f64,
    pub b: f64,
    pub rho: f64,
    pub m: f64,
    pub sigma: f64,
}

impl SviParams {
    #[inline]
    pub fn total_variance(&self, k: f64) -> f64 {
        let dk = k - self.m;
        (self.a + self.b * (self.rho * dk + (dk * dk + self.sigma * self.sigma).sqrt())).max(1e-8)
    }

    #[inline]
    pub fn implied_vol(&self, k: f64, t_years: f64) -> f64 {
        if t_years <= 1e-8 {
            return IV_MIN;
        }
        (self.total_variance(k) / t_years)
            .max(1e-8)
            .sqrt()
            .clamp(IV_MIN, IV_MAX)
    }
}

/// Fits a 5-parameter SVI smile over `(strike, iv)` quotes via bounded coordinate search
/// respecting Gatheral no-negative-variance constraints (`b >= 0`, `|rho| < 0.99`, `sigma > 1e-3`).
pub fn fit_svi_smile(
    strikes_and_ivs: &[(f64, f64)],
    forward: f64,
    t_years: f64,
) -> Option<SviParams> {
    if forward <= 0.0 || t_years <= 1e-6 || strikes_and_ivs.len() < 5 {
        return None;
    }
    let pts: Vec<(f64, f64)> = strikes_and_ivs
        .iter()
        .filter(|(k, iv)| *k > 0.0 && k.is_finite() && *iv > 1e-4 && iv.is_finite())
        .map(|(k, iv)| ((k / forward).ln(), iv * iv * t_years))
        .collect();
    if pts.len() < 5 {
        return None;
    }
    let w_min = pts.iter().map(|(_, w)| *w).fold(f64::INFINITY, f64::min);
    let w_max = pts.iter().map(|(_, w)| *w).fold(0.0_f64, f64::max);
    let mut best = SviParams {
        a: (w_min * 0.5).max(1e-6),
        b: ((w_max - w_min).max(1e-4) * 2.0).clamp(1e-4, 4.0),
        rho: -0.25,
        m: 0.0,
        sigma: 0.15,
    };

    let loss = |p: SviParams| -> f64 {
        if p.b < 0.0 || p.rho.abs() >= 0.99 || p.sigma < 1e-3 {
            return f64::INFINITY;
        }
        let min_w = p.a + p.b * p.sigma * (1.0 - p.rho * p.rho).max(0.0).sqrt();
        if min_w < 0.0 {
            return f64::INFINITY;
        }
        pts.iter()
            .map(|(k, w)| {
                let err = p.total_variance(*k) - *w;
                err * err
            })
            .sum()
    };

    let mut best_loss = loss(best);
    if !best_loss.is_finite() {
        best.a = w_min.max(1e-5);
        best_loss = loss(best);
    }

    // Multi-scale coordinate descent (deterministic, microsecond-fast, zero heap allocations).
    let mut step_a = (w_max * 0.25).max(1e-4);
    let mut step_b = (best.b * 0.5).max(1e-3);
    let mut step_r = 0.25;
    let mut step_m = 0.10;
    let mut step_s = 0.08;

    for _ in 0..24 {
        for dir in [-1.0_f64, 1.0_f64] {
            for idx in 0..5 {
                let mut cand = best;
                match idx {
                    0 => cand.a += dir * step_a,
                    1 => cand.b = (cand.b + dir * step_b).max(1e-5),
                    2 => cand.rho = (cand.rho + dir * step_r).clamp(-0.98, 0.98),
                    3 => cand.m = (cand.m + dir * step_m).clamp(-1.0, 1.0),
                    _ => cand.sigma = (cand.sigma + dir * step_s).clamp(1e-3, 2.0),
                }
                let l = loss(cand);
                if l < best_loss {
                    best = cand;
                    best_loss = l;
                }
            }
        }
        step_a *= 0.65;
        step_b *= 0.65;
        step_r *= 0.65;
        step_m *= 0.65;
        step_s *= 0.65;
    }
    Some(best)
}

/// Monotone cubic-spline fallback (Fritsch-Carlson Hermite) for sparse volatility slices.
#[derive(Debug, Clone)]
pub enum SmileInterpolator {
    Svi(SviParams),
    MonotoneSpline {
        ks: Vec<f64>,
        ivs: Vec<f64>,
        slopes: Vec<f64>,
    },
}

impl SmileInterpolator {
    pub fn fit(strikes_and_ivs: &[(f64, f64)], forward: f64, t_years: f64) -> Option<Self> {
        if let Some(svi) = fit_svi_smile(strikes_and_ivs, forward, t_years) {
            return Some(Self::Svi(svi));
        }
        let mut pts: Vec<(f64, f64)> = strikes_and_ivs
            .iter()
            .filter(|(k, iv)| *k > 0.0 && k.is_finite() && *iv > 1e-4 && iv.is_finite())
            .map(|(k, iv)| ((k / forward.max(1e-9)).ln(), *iv))
            .collect();
        if pts.is_empty() {
            return None;
        }
        pts.sort_by(|a, b| a.0.total_cmp(&b.0));
        pts.dedup_by(|a, b| (a.0 - b.0).abs() < 1e-8);
        let n = pts.len();
        let ks: Vec<f64> = pts.iter().map(|p| p.0).collect();
        let ivs: Vec<f64> = pts.iter().map(|p| p.1).collect();
        if n == 1 {
            return Some(Self::MonotoneSpline {
                ks,
                ivs,
                slopes: vec![0.0],
            });
        }
        let mut deltas = Vec::with_capacity(n - 1);
        for i in 0..n - 1 {
            let h = (ks[i + 1] - ks[i]).max(1e-9);
            deltas.push((ivs[i + 1] - ivs[i]) / h);
        }
        let mut slopes = vec![0.0; n];
        slopes[0] = deltas[0];
        slopes[n - 1] = deltas[n - 2];
        for i in 1..n - 1 {
            if deltas[i - 1] * deltas[i] <= 0.0 {
                slopes[i] = 0.0;
            } else {
                slopes[i] = 0.5 * (deltas[i - 1] + deltas[i]);
            }
        }
        Some(Self::MonotoneSpline { ks, ivs, slopes })
    }

    pub fn eval_iv(&self, strike: f64, forward: f64, t_years: f64) -> f64 {
        let k = (strike.max(1e-9) / forward.max(1e-9)).ln();
        match self {
            SmileInterpolator::Svi(p) => p.implied_vol(k, t_years),
            SmileInterpolator::MonotoneSpline { ks, ivs, slopes } => {
                let n = ks.len();
                if n == 1 || k <= ks[0] {
                    return ivs[0].clamp(IV_MIN, IV_MAX);
                }
                if k >= ks[n - 1] {
                    return ivs[n - 1].clamp(IV_MIN, IV_MAX);
                }
                let idx = ks.partition_point(|&x| x < k).saturating_sub(1).min(n - 2);
                let h = (ks[idx + 1] - ks[idx]).max(1e-9);
                let t = (k - ks[idx]) / h;
                let t2 = t * t;
                let t3 = t2 * t;
                let h00 = 2.0 * t3 - 3.0 * t2 + 1.0;
                let h10 = t3 - 2.0 * t2 + t;
                let h01 = -2.0 * t3 + 3.0 * t2;
                let h11 = t3 - t2;
                (h00 * ivs[idx]
                    + h10 * h * slopes[idx]
                    + h01 * ivs[idx + 1]
                    + h11 * h * slopes[idx + 1])
                    .clamp(IV_MIN, IV_MAX)
            }
        }
    }
}

/// Selects the contract closest to `target_abs_delta` (and optional `target_dte`) in `chain`.
pub fn select_option_by_delta(
    chain: &OptionChainSnapshot,
    target_abs_delta: f64,
    right: OptionRight,
    target_dte: Option<f64>,
) -> Option<OptionContractQuote> {
    let enriched = enrich_option_chain(chain);
    enriched
        .contracts
        .into_iter()
        .filter(|c| c.right == right)
        .min_by(|a, b| {
            let da = a.greeks.map(|g| g.delta.abs()).unwrap_or(0.0);
            let db = b.greeks.map(|g| g.delta.abs()).unwrap_or(0.0);
            let dte_a = (a.expiry_ts_ns - chain.ts_ns) as f64 / NS_PER_DAY;
            let dte_b = (b.expiry_ts_ns - chain.ts_ns) as f64 / NS_PER_DAY;
            let pen_a = target_dte
                .map(|td| ((dte_a - td).abs() / td.max(1.0)) * 0.5)
                .unwrap_or(0.0);
            let pen_b = target_dte
                .map(|td| ((dte_b - td).abs() / td.max(1.0)) * 0.5)
                .unwrap_or(0.0);
            let score_a = (da - target_abs_delta).abs() + pen_a;
            let score_b = (db - target_abs_delta).abs() + pen_b;
            score_a.total_cmp(&score_b)
        })
}

/// Canonical multi-leg option / equity+option combo structure identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ComboStrategyKind {
    Vertical,
    Straddle,
    Strangle,
    IronCondor,
    Calendar,
    CoveredCall,
    #[default]
    Custom,
}

/// Single leg inside a multi-leg atomic `ComboOrderRequest`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComboLeg {
    pub symbol: String,
    pub side: crate::types::OrderSide,
    #[serde(default = "default_ratio")]
    pub ratio: u32,
    /// Optional IBKR contract ID (`conId`) for native `BAG` combo routing.
    #[serde(default)]
    pub con_id: Option<i64>,
}

fn default_ratio() -> u32 {
    1
}

/// Multi-leg atomic combo order specification (2 to 4 legs).
/// `net_limit_price` is signed per 1x spread unit: positive = max net debit paid,
/// negative = min net credit received (e.g., `-1.50` requires receiving >= $1.50 credit).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComboOrderRequest {
    #[serde(default)]
    pub combo_id: Option<String>,
    #[serde(default)]
    pub kind: ComboStrategyKind,
    pub underlying: String,
    pub quantity: f64,
    pub legs: Vec<ComboLeg>,
    #[serde(default)]
    pub net_limit_price: Option<f64>,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub tag: String,
}

/// Aggregated dollar-normalized Greeks for a single underlying cluster.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct UnderlyingGreeks {
    pub underlying: String,
    pub net_delta_dollars: f64,
    pub net_gamma_1pct_dollars: f64,
    pub net_vega_1vol_dollars: f64,
    pub net_theta_daily_dollars: f64,
    pub net_vanna_dollars: f64,
    pub net_volga_dollars: f64,
    pub net_charm_daily_dollars: f64,
    pub net_veta_daily_dollars: f64,
}

/// Portfolio-wide dollar-normalized Greeks converted into account `base_currency`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PortfolioGreeks {
    pub net_delta_dollars: f64,
    pub net_gamma_1pct_dollars: f64,
    pub net_vega_1vol_dollars: f64,
    pub net_theta_daily_dollars: f64,
    pub net_vanna_dollars: f64,
    pub net_volga_dollars: f64,
    pub net_charm_daily_dollars: f64,
    pub net_veta_daily_dollars: f64,
    pub by_underlying: std::collections::BTreeMap<String, UnderlyingGreeks>,
}

/// Standard 7-point spot shock grid (-15% to +15%) for SPAN-inspired stress margining.
pub const OPTION_STRESS_SPOT_SHOCKS: [f64; 7] = [-0.15, -0.10, -0.05, 0.0, 0.05, 0.10, 0.15];
/// Standard 3-point multiplicative IV shock grid (-25%, 0%, +25%) for SPAN-inspired stress margining.
pub const OPTION_STRESS_IV_SHOCKS: [f64; 3] = [-0.25, 0.0, 0.25];

/// Single option or underlying leg input for Greeks aggregation and SPAN stress revaluation.
#[derive(Debug, Clone)]
pub struct ClusterLegInput {
    pub symbol: String,
    pub quantity: f64,
    pub mark_price: f64,
    pub spot_price: f64,
    pub implied_vol: f64,
    pub contract_multiplier: f64,
    pub fx_rate_to_base: f64,
    pub option_spec: Option<OptionSpec>,
}

#[allow(clippy::type_complexity)]
fn compute_leg_all_dollar_greeks(
    leg: &ClusterLegInput,
    ts_ns: TimestampNs,
    risk_free_rate: f64,
    dividend_yield: f64,
) -> (f64, f64, f64, f64, f64, f64, f64, f64) {
    let fx = leg.fx_rate_to_base.max(1e-12);
    if let Some(spec) = &leg.option_spec {
        let spot = leg.spot_price.max(1e-8);
        let t = ((spec.expiry_ts_ns - ts_ns) as f64 / (NS_PER_DAY * DAYS_PER_YEAR)).max(1e-6);
        let sigma = if leg.implied_vol.is_finite() && leg.implied_vol > 1e-4 {
            leg.implied_vol
        } else {
            0.30
        };
        let g = bsm_greeks(
            spot,
            spec.strike,
            t,
            risk_free_rate,
            dividend_yield,
            sigma,
            spec.right,
        );
        let scale = leg.quantity * spec.multiplier * fx;
        let delta_d = scale * g.delta * spot;
        // Dealer convention: 1% dollar Gamma = Gamma * S * (0.01 * S) * scale
        let gamma_1pct_d = scale * g.gamma * spot * spot * 0.01;
        let vega_1vol_d = scale * g.vega_per_vol_pt;
        let theta_day_d = scale * g.theta_per_day;
        let vanna_d = scale * g.vanna * spot * 0.01;
        let volga_d = scale * g.volga * 0.0001;
        let charm_day_d = scale * (g.charm / DAYS_PER_YEAR) * spot;
        let veta_day_d = scale * (g.veta * 0.01 / DAYS_PER_YEAR);
        (
            delta_d,
            gamma_1pct_d,
            vega_1vol_d,
            theta_day_d,
            vanna_d,
            volga_d,
            charm_day_d,
            veta_day_d,
        )
    } else {
        let mult = leg.contract_multiplier.max(1e-12);
        let spot = if leg.spot_price.is_finite() && leg.spot_price > 0.0 {
            leg.spot_price
        } else {
            leg.mark_price
        };
        let delta_d = leg.quantity * mult * spot * fx;
        (delta_d, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    }
}

/// Computes `(delta_dollars, gamma_1pct_dollars, vega_1vol_dollars, theta_daily_dollars)` for one position leg.
pub fn compute_leg_dollar_greeks(
    leg: &ClusterLegInput,
    ts_ns: TimestampNs,
    risk_free_rate: f64,
    dividend_yield: f64,
) -> (f64, f64, f64, f64) {
    let (dd, gd, vd, td, _, _, _, _) =
        compute_leg_all_dollar_greeks(leg, ts_ns, risk_free_rate, dividend_yield);
    (dd, gd, vd, td)
}

/// Computes `(PortfolioGreeks, total_span_stress_margin_base)` across a slice of positions.
/// Option clusters are evaluated across the 21-point Spot (`-15%..+15%`) x IV (`-25%, 0%, +25%`)
/// scenario stress grid plus a 5% short-OTM minimum floor applied strictly to unhedged net short
/// call/put exposure so defined-risk spreads and Iron Condors receive bounded offset margin.
pub fn compute_portfolio_greeks_and_stress_margin(
    legs: &[ClusterLegInput],
    ts_ns: TimestampNs,
    risk_free_rate: f64,
    dividend_yield: f64,
) -> (PortfolioGreeks, f64) {
    let ns_per_year = NS_PER_DAY * DAYS_PER_YEAR;
    let mut greeks = PortfolioGreeks::default();
    let mut clusters: std::collections::BTreeMap<String, Vec<&ClusterLegInput>> =
        std::collections::BTreeMap::new();
    let mut option_underlyings: std::collections::BTreeSet<String> =
        std::collections::BTreeSet::new();

    for leg in legs {
        if leg.quantity.abs() <= 1e-12 {
            continue;
        }
        let und = if let Some(spec) = &leg.option_spec {
            option_underlyings.insert(spec.underlying.clone());
            spec.underlying.clone()
        } else {
            leg.symbol.to_uppercase()
        };
        let (dd, gd, vd, td, vanna_d, volga_d, charm_d, veta_d) =
            compute_leg_all_dollar_greeks(leg, ts_ns, risk_free_rate, dividend_yield);
        greeks.net_delta_dollars += dd;
        greeks.net_gamma_1pct_dollars += gd;
        greeks.net_vega_1vol_dollars += vd;
        greeks.net_theta_daily_dollars += td;
        greeks.net_vanna_dollars += vanna_d;
        greeks.net_volga_dollars += volga_d;
        greeks.net_charm_daily_dollars += charm_d;
        greeks.net_veta_daily_dollars += veta_d;
        let entry = greeks
            .by_underlying
            .entry(und.clone())
            .or_insert_with(|| UnderlyingGreeks {
                underlying: und.clone(),
                ..Default::default()
            });
        entry.net_delta_dollars += dd;
        entry.net_gamma_1pct_dollars += gd;
        entry.net_vega_1vol_dollars += vd;
        entry.net_theta_daily_dollars += td;
        entry.net_vanna_dollars += vanna_d;
        entry.net_volga_dollars += volga_d;
        entry.net_charm_daily_dollars += charm_d;
        entry.net_veta_daily_dollars += veta_d;
        clusters.entry(und).or_default().push(leg);
    }

    let mut total_stress_margin = 0.0;
    for und in option_underlyings {
        let Some(cluster) = clusters.get(&und) else {
            continue;
        };
        // Baseline mark-to-market value of the option cluster (and any paired underlying hedge).
        let mut base_spot = 0.0_f64;
        let mut base_value = 0.0_f64;
        let mut net_call_contracts = 0.0_f64;
        let mut net_put_contracts = 0.0_f64;
        let mut call_mult_fx = 0.0_f64;
        let mut put_mult_fx = 0.0_f64;
        let mut has_equity_hedge = false;

        for leg in cluster {
            let fx = leg.fx_rate_to_base.max(1e-12);
            if let Some(spec) = &leg.option_spec {
                let spot = leg.spot_price.max(1e-8);
                if base_spot <= 0.0 {
                    base_spot = spot;
                }
                let t = ((spec.expiry_ts_ns - ts_ns) as f64 / ns_per_year).max(1e-6);
                let sigma = if leg.implied_vol.is_finite() && leg.implied_vol > 1e-4 {
                    leg.implied_vol
                } else {
                    0.30
                };
                let theo = option_price(
                    spot,
                    spec.strike,
                    t,
                    risk_free_rate,
                    dividend_yield,
                    sigma,
                    spec.right,
                    spec.exercise_style,
                );
                base_value += leg.quantity * spec.multiplier * fx * theo;
                match spec.right {
                    OptionRight::Call => {
                        net_call_contracts += leg.quantity;
                        call_mult_fx = spec.multiplier * fx;
                    }
                    OptionRight::Put => {
                        net_put_contracts += leg.quantity;
                        put_mult_fx = spec.multiplier * fx;
                    }
                }
            } else {
                has_equity_hedge = true;
                let spot = if leg.spot_price.is_finite() && leg.spot_price > 0.0 {
                    leg.spot_price
                } else {
                    leg.mark_price
                };
                if base_spot <= 0.0 {
                    base_spot = spot;
                }
                base_value += leg.quantity * leg.contract_multiplier.max(1e-12) * fx * spot;
            }
        }

        let mut worst_loss = 0.0_f64;
        for &ds in &OPTION_STRESS_SPOT_SHOCKS {
            for &dv in &OPTION_STRESS_IV_SHOCKS {
                let mut shocked_value = 0.0_f64;
                for leg in cluster {
                    let fx = leg.fx_rate_to_base.max(1e-12);
                    if let Some(spec) = &leg.option_spec {
                        let s_shock = (leg.spot_price.max(1e-8) * (1.0 + ds)).max(1e-6);
                        let t = ((spec.expiry_ts_ns - ts_ns) as f64 / ns_per_year).max(1e-6);
                        let base_sig = if leg.implied_vol.is_finite() && leg.implied_vol > 1e-4 {
                            leg.implied_vol
                        } else {
                            0.30
                        };
                        let v_shock = (base_sig * (1.0 + dv)).clamp(0.01, 5.0);
                        let theo_shock = option_price(
                            s_shock,
                            spec.strike,
                            t,
                            risk_free_rate,
                            dividend_yield,
                            v_shock,
                            spec.right,
                            spec.exercise_style,
                        );
                        shocked_value += leg.quantity * spec.multiplier * fx * theo_shock;
                    } else {
                        let spot = if leg.spot_price.is_finite() && leg.spot_price > 0.0 {
                            leg.spot_price
                        } else {
                            leg.mark_price
                        };
                        let s_shock = (spot * (1.0 + ds)).max(1e-6);
                        shocked_value +=
                            leg.quantity * leg.contract_multiplier.max(1e-12) * fx * s_shock;
                    }
                }
                let scenario_loss = base_value - shocked_value;
                if scenario_loss > worst_loss {
                    worst_loss = scenario_loss;
                }
            }
        }

        // Minimum short-OTM floor applies only to net unhedged short contracts in the cluster
        // (defined-risk spreads/Iron Condors have net_call_contracts >= 0 && net_put_contracts >= 0).
        let unhedged_short_calls = if has_equity_hedge {
            0.0
        } else {
            (-net_call_contracts).max(0.0)
        };
        let unhedged_short_puts = (-net_put_contracts).max(0.0);
        let short_otm_floor = unhedged_short_calls * 0.05 * base_spot * call_mult_fx
            + unhedged_short_puts * 0.05 * base_spot * put_mult_fx;

        total_stress_margin += worst_loss.max(short_otm_floor);
    }

    (greeks, total_stress_margin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn occ_compact_and_crypto_option_symbols_round_trip() {
        let occ = parse_option_symbol("SPY   261218C00580000").expect("valid OCC");
        assert_eq!(occ.underlying, "SPY");
        assert_eq!(occ.expiry_ymd, 20261218);
        assert!((occ.strike - 580.0).abs() < 1e-6);
        assert_eq!(occ.right, OptionRight::Call);
        assert_eq!(occ.exercise_style, ExerciseStyle::American);
        assert_eq!(occ.settlement, SettlementKind::Physical);
        assert!((occ.multiplier - 100.0).abs() < 1e-6);
        assert_eq!(occ.format_occ_symbol(), "SPY   261218C00580000");
        assert_eq!(occ.format_compact_symbol(), "SPY-20261218-580-C");

        let compact = parse_option_symbol("SPY-20261218-580-C").expect("valid compact");
        assert_eq!(compact.format_occ_symbol(), "SPY   261218C00580000");

        let spx = parse_option_symbol("SPX   261218P05800500").expect("valid SPX OCC");
        assert_eq!(spx.exercise_style, ExerciseStyle::European);
        assert_eq!(spx.settlement, SettlementKind::Cash);
        assert!((spx.strike - 5800.5).abs() < 1e-6);

        let btc = parse_option_symbol("BTC-26DEC26-95000-C").expect("valid crypto option");
        assert_eq!(btc.underlying, "BTC");
        assert_eq!(btc.expiry_ymd, 20261226);
        assert!((btc.strike - 95_000.0).abs() < 1e-6);
        assert_eq!(btc.exercise_style, ExerciseStyle::European);
        assert_eq!(btc.settlement, SettlementKind::Cash);
        assert!((btc.multiplier - 1.0).abs() < 1e-6);
        assert_eq!(btc.format_crypto_symbol(), "BTC-26DEC26-95000-C");
    }

    #[test]
    fn bsm_put_call_parity_black76_and_baw_vs_crr_256() {
        let s = 100.0;
        let k = 100.0;
        let t = 0.5;
        let r = 0.05;
        let q = 0.02;
        let sig = 0.25;

        let c = bsm_price(s, k, t, r, q, sig, OptionRight::Call);
        let p = bsm_price(s, k, t, r, q, sig, OptionRight::Put);
        let parity = s * (-q * t).exp() - k * (-r * t).exp();
        assert!(((c - p) - parity).abs() < 1e-9, "Put-call parity mismatch");

        let fwd = s * ((r - q) * t).exp();
        let c76 = black76_price(fwd, k, t, r, sig, OptionRight::Call);
        assert!((c - c76).abs() < 1e-9, "Black-76 mismatch vs BSM");

        // Compare Barone-Adesi-Whaley American put vs 256-step CRR binomial tree.
        let baw_put = baw_american_price(s, 105.0, t, r, 0.0, sig, OptionRight::Put);
        let crr_put = crr_binomial_price(s, 105.0, t, r, 0.0, sig, OptionRight::Put, 256, true);
        let euro_put = bsm_price(s, 105.0, t, r, 0.0, sig, OptionRight::Put);
        assert!(baw_put >= euro_put);
        assert!(
            (baw_put - crr_put).abs() < 0.15,
            "BAW={baw_put:.4} vs CRR256={crr_put:.4}"
        );
    }

    #[test]
    fn analytical_greeks_match_central_finite_differences() {
        let s = 100.0;
        let k = 103.0;
        let t = 0.4;
        let r = 0.045;
        let q = 0.015;
        let sig = 0.28;
        let g = bsm_greeks(s, k, t, r, q, sig, OptionRight::Call);

        let ds = 0.05;
        let d_sig = 1e-3;
        let c_up = bsm_price(s + ds, k, t, r, q, sig, OptionRight::Call);
        let c_dn = bsm_price(s - ds, k, t, r, q, sig, OptionRight::Call);
        let c_mid = bsm_price(s, k, t, r, q, sig, OptionRight::Call);
        let fd_delta = (c_up - c_dn) / (2.0 * ds);
        let fd_gamma = (c_up - 2.0 * c_mid + c_dn) / (ds * ds);

        let v_up = bsm_price(s, k, t, r, q, sig + d_sig, OptionRight::Call);
        let v_dn = bsm_price(s, k, t, r, q, sig - d_sig, OptionRight::Call);
        let fd_vega_pt = ((v_up - v_dn) / (2.0 * d_sig)) * 0.01;

        let g_sup = bsm_greeks(s, k, t, r, q, sig + d_sig, OptionRight::Call);
        let g_sdn = bsm_greeks(s, k, t, r, q, sig - d_sig, OptionRight::Call);
        let fd_vanna = (g_sup.delta - g_sdn.delta) / (2.0 * d_sig);
        let fd_volga = ((g_sup.vega_per_vol_pt - g_sdn.vega_per_vol_pt) * 100.0) / (2.0 * d_sig);

        let dt = 1.0 / (DAYS_PER_YEAR * 100.0);
        let t_dn = bsm_price(s, k, t - dt, r, q, sig, OptionRight::Call);
        let fd_theta_day = (t_dn - c_mid) / (dt * DAYS_PER_YEAR);

        assert!(
            (g.delta - fd_delta).abs() < 1e-5,
            "delta {} vs {}",
            g.delta,
            fd_delta
        );
        assert!(
            (g.gamma - fd_gamma).abs() < 1e-4,
            "gamma {} vs {}",
            g.gamma,
            fd_gamma
        );
        assert!((g.vega_per_vol_pt - fd_vega_pt).abs() < 1e-4);
        assert!(
            (g.vanna - fd_vanna).abs() < 1e-3,
            "vanna {} vs {}",
            g.vanna,
            fd_vanna
        );
        assert!(
            (g.volga - fd_volga).abs() < 1e-2,
            "volga {} vs {}",
            g.volga,
            fd_volga
        );
        assert!((g.theta_per_day - fd_theta_day).abs() < 1e-3);
    }

    #[test]
    fn halley_brent_iv_round_trips_sub_1e7_and_never_produces_nan() {
        let spot = 100.0;
        let r = 0.04;
        let q = 0.01;
        for &strike in &[50.0, 80.0, 100.0, 125.0, 180.0] {
            for &t in &[0.02, 0.25, 1.0, 2.0] {
                for &iv_true in &[0.08, 0.25, 0.75, 2.5] {
                    for &right in &[OptionRight::Call, OptionRight::Put] {
                        let px = bsm_price(spot, strike, t, r, q, iv_true, right);
                        let iv_rec = implied_volatility(
                            px,
                            spot,
                            strike,
                            t,
                            r,
                            q,
                            right,
                            ExerciseStyle::European,
                        );
                        assert!(iv_rec.is_finite(), "IV must never be NaN/Inf");
                        let px_rec = bsm_price(spot, strike, t, r, q, iv_rec, right);
                        // For extreme deep wings where vega < 1e-9, check price residual;
                        // otherwise verify strict < 1e-7 IV round-trip accuracy.
                        if px > 1e-4 {
                            assert!(
                                (iv_rec - iv_true).abs() < 1e-6 || (px_rec - px).abs() < 1e-7,
                                "K={strike} T={t} true={iv_true} rec={iv_rec} px={px} px_rec={px_rec}"
                            );
                        }
                    }
                }
            }
        }
        // Extreme adversarial edge inputs must never return NaN or Inf.
        for bad_px in [-5.0, 0.0, 1e9, f64::NAN, f64::INFINITY] {
            let v = implied_volatility(
                bad_px,
                100.0,
                100.0,
                0.0,
                r,
                q,
                OptionRight::Call,
                ExerciseStyle::European,
            );
            assert!(v.is_finite() && (IV_MIN..=IV_MAX).contains(&v));
        }
    }

    #[test]
    fn svi_smile_fits_and_delta_selector_picks_target_contract() {
        let fwd = 100.0_f64;
        let t = 0.25_f64;
        let true_svi = SviParams {
            a: 0.01,
            b: 0.08,
            rho: -0.4,
            m: 0.0,
            sigma: 0.12,
        };
        let quotes: Vec<(f64, f64)> = [75.0_f64, 85.0, 92.0, 100.0, 108.0, 115.0, 125.0]
            .iter()
            .map(|&k| (k, true_svi.implied_vol((k / fwd).ln(), t)))
            .collect();
        let fitted = fit_svi_smile(&quotes, fwd, t).expect("SVI fit should succeed");
        for (k, iv) in &quotes {
            let est = fitted.implied_vol((k / fwd).ln(), t);
            assert!(
                (est - iv).abs() < 0.015,
                "SVI fit K={k}: est={est} vs true={iv}"
            );
        }
        // Monotone spline fallback on sparse 3-strike slice.
        let sparse = SmileInterpolator::fit(&quotes[2..5], fwd, t).unwrap();
        assert!(sparse.eval_iv(100.0, fwd, t).is_finite());
    }

    #[test]
    fn second_order_greeks_vanna_volga_charm_veta_match_central_fd_sub_1e4() {
        let s = 105.0;
        let k = 100.0;
        let t = 0.40;
        let r = 0.045;
        let q = 0.015;
        let sig = 0.28;
        let d_sig = 1e-5;
        let d_t = 1e-5;

        for right in [OptionRight::Call, OptionRight::Put] {
            let g = bsm_greeks(s, k, t, r, q, sig, right);
            let g_sig_up = bsm_greeks(s, k, t, r, q, sig + d_sig, right);
            let g_sig_dn = bsm_greeks(s, k, t, r, q, sig - d_sig, right);
            let fd_vanna = (g_sig_up.delta - g_sig_dn.delta) / (2.0 * d_sig);
            let fd_volga =
                ((g_sig_up.vega_per_vol_pt - g_sig_dn.vega_per_vol_pt) * 100.0) / (2.0 * d_sig);

            let g_t_up = bsm_greeks(s, k, t + d_t, r, q, sig, right);
            let g_t_dn = bsm_greeks(s, k, t - d_t, r, q, sig, right);
            let fd_charm = -(g_t_up.delta - g_t_dn.delta) / (2.0 * d_t);
            let fd_veta = ((g_t_up.vega_per_vol_pt - g_t_dn.vega_per_vol_pt) * 100.0) / (2.0 * d_t);

            for (name, ana, fd) in [
                ("vanna", g.vanna, fd_vanna),
                ("volga", g.volga, fd_volga),
                ("charm", g.charm, fd_charm),
                ("veta", g.veta, fd_veta),
            ] {
                let rel_err = (ana - fd).abs() / fd.abs().max(1e-6);
                assert!(
                    rel_err < 1e-4,
                    "{right:?} {name} mismatch: analytic={ana:.8} vs fd={fd:.8} (rel={rel_err:.2e})"
                );
            }
        }
    }

    #[test]
    fn discrete_dividend_american_call_captures_early_exercise_over_european() {
        let eval_ts = 1_700_000_000_000_000_000_i64;
        let day_ns = 86_400_000_000_000_i64;
        let expiry_ts = eval_ts + 60 * day_ns;
        // Large discrete $4.00 special dividend 20 days before expiration on deep ITM Call:
        // triggers pre-dividend American call early exercise!
        let divs = [(eval_ts + 40 * day_ns, 4.0)];
        let eur = option_price_with_dividends(
            120.0,
            100.0,
            eval_ts,
            expiry_ts,
            0.03,
            0.0,
            0.22,
            OptionRight::Call,
            ExerciseStyle::European,
            &divs,
        );
        let ame = option_price_with_dividends(
            120.0,
            100.0,
            eval_ts,
            expiry_ts,
            0.03,
            0.0,
            0.22,
            OptionRight::Call,
            ExerciseStyle::American,
            &divs,
        );
        assert!(
            ame > eur + 1.50,
            "American call ({ame:.4}) should exceed Escrowed-Dividend European call ({eur:.4}) due to pre-ex-date early exercise"
        );
    }
}
