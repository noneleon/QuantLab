use anyhow::{anyhow, bail, Result};
use chrono::{TimeZone, Utc};
use quantlab_core::{Bar, Resolution, Tick};
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

pub const MAX_SYNTHETIC_SYMBOLS: usize = 50;
pub const MAX_SYNTHETIC_TOTAL_BARS: usize = 2_000_000;
pub const MAX_SYNTHETIC_TICKS: usize = 2_000_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyntheticBarSpec {
    pub symbols: Vec<String>,
    pub resolution: Resolution,
    pub count_per_symbol: usize,
    #[serde(default = "default_start_price")]
    pub start_price: f64,
    #[serde(default = "default_volatility")]
    pub annual_volatility: f64,
    #[serde(default = "default_drift")]
    pub annual_drift: f64,
    #[serde(default = "default_seed")]
    pub seed: u64,
}

impl SyntheticBarSpec {
    pub fn validate(&self) -> Result<()> {
        if self.symbols.is_empty() || self.symbols.len() > MAX_SYNTHETIC_SYMBOLS {
            bail!(
                "Synthetic bar symbols count ({}) must be between 1 and {}",
                self.symbols.len(),
                MAX_SYNTHETIC_SYMBOLS
            );
        }
        for raw_sym in &self.symbols {
            let s = raw_sym.trim();
            if s.is_empty() || s.len() > 24 {
                bail!("Invalid synthetic bar symbol '{s}': length must be 1..=24");
            }
        }
        if self.count_per_symbol == 0 {
            bail!("count_per_symbol must be >= 1");
        }
        let total = self
            .symbols
            .len()
            .checked_mul(self.count_per_symbol)
            .ok_or_else(|| anyhow!("Synthetic bar allocation count overflow"))?;
        if total > MAX_SYNTHETIC_TOTAL_BARS {
            bail!(
                "Synthetic bar dataset size ({total} rows) exceeds maximum limit of {MAX_SYNTHETIC_TOTAL_BARS} rows"
            );
        }
        if !self.start_price.is_finite() || self.start_price <= 0.0 || self.start_price > 1e9 {
            bail!("start_price must be a finite number in (0, 1e9]");
        }
        if !self.annual_volatility.is_finite() || !(0.0..=10.0).contains(&self.annual_volatility) {
            bail!("annual_volatility must be finite and within [0.0, 10.0]");
        }
        if !self.annual_drift.is_finite() || !(-5.0..=10.0).contains(&self.annual_drift) {
            bail!("annual_drift must be finite and within [-5.0, 10.0]");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyntheticTickSpec {
    pub symbol: String,
    pub count: usize,
    #[serde(default = "default_tick_interval_ms")]
    pub interval_ms: i64,
    #[serde(default = "default_crypto_price")]
    pub start_price: f64,
    #[serde(default = "default_spread_bps")]
    pub spread_bps: f64,
    #[serde(default = "default_seed")]
    pub seed: u64,
}

impl SyntheticTickSpec {
    pub fn validate(&self) -> Result<()> {
        let s = self.symbol.trim();
        if s.is_empty() || s.len() > 24 {
            bail!("Invalid synthetic tick symbol '{s}': length must be 1..=24");
        }
        if self.count == 0 || self.count > MAX_SYNTHETIC_TICKS {
            bail!(
                "Synthetic tick count ({}) must be between 1 and {}",
                self.count,
                MAX_SYNTHETIC_TICKS
            );
        }
        if !(1..=86_400_000).contains(&self.interval_ms) {
            bail!("interval_ms must be between 1 and 86,400,000");
        }
        if !self.start_price.is_finite() || self.start_price <= 0.0 || self.start_price > 1e9 {
            bail!("start_price must be a finite number in (0, 1e9]");
        }
        if !self.spread_bps.is_finite() || !(0.0..=5_000.0).contains(&self.spread_bps) {
            bail!("spread_bps must be finite and within [0.0, 5000.0]");
        }
        Ok(())
    }
}

fn default_start_price() -> f64 {
    450.0
}
fn default_crypto_price() -> f64 {
    68_500.0
}
fn default_volatility() -> f64 {
    0.22
}
fn default_drift() -> f64 {
    0.09
}
fn default_seed() -> u64 {
    42
}
fn default_tick_interval_ms() -> i64 {
    50
}
fn default_spread_bps() -> f64 {
    1.2
}

fn box_muller(rng: &mut ChaCha8Rng) -> f64 {
    let u1: f64 = rng.gen_range(1e-12..1.0);
    let u2: f64 = rng.gen_range(0.0..1.0);
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
}

pub fn generate_synthetic_bars(spec: &SyntheticBarSpec) -> Vec<Bar> {
    let sym_cap = spec.symbols.len().min(MAX_SYNTHETIC_SYMBOLS);
    let per_sym_cap = MAX_SYNTHETIC_TOTAL_BARS
        .checked_div(sym_cap)
        .map_or(0, |cap| spec.count_per_symbol.min(cap));
    let step_secs: i64 = match spec.resolution {
        Resolution::Daily => 86_400,
        Resolution::Hour => 3_600,
        Resolution::Minute => 60,
        Resolution::Second => 1,
        Resolution::Tick => 1,
    };
    let dt_years = (step_secs as f64) / (252.0 * 6.5 * 3600.0);
    let base_ts = Utc
        .with_ymd_and_hms(2024, 1, 2, 14, 30, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();

    let mut out = Vec::with_capacity(sym_cap.saturating_mul(per_sym_cap));

    for (sym_idx, raw_sym) in spec.symbols.iter().take(sym_cap).enumerate() {
        let symbol = raw_sym.trim().to_uppercase();
        let mut rng =
            ChaCha8Rng::seed_from_u64(spec.seed.wrapping_add((sym_idx as u64 + 1) * 7919));
        let mut price = spec.start_price.clamp(0.01, 1e9) * (1.0 + (sym_idx as f64) * 0.15);
        let mut regime_vol = spec.annual_volatility.clamp(0.0, 10.0);

        for i in 0..per_sym_cap {
            // Subtle cyclical trend + regime volatility so crossover and mean-reversion strategies see realistic dynamics.
            let cycle = ((i as f64) / 48.0).sin() * 0.25;
            if i % 120 == 0 {
                regime_vol = spec.annual_volatility.clamp(0.0, 10.0) * rng.gen_range(0.7..1.45);
            }
            let z = box_muller(&mut rng);
            let drift = (spec.annual_drift.clamp(-5.0, 10.0) + cycle
                - 0.5 * regime_vol * regime_vol)
                * dt_years;
            let shock = regime_vol * dt_years.sqrt() * z;
            let open = price;
            let close = (open * (drift + shock).exp()).max(0.01);
            let wick_up = rng.gen_range(0.0..0.6) * regime_vol * dt_years.sqrt() * open.max(close);
            let wick_dn = rng.gen_range(0.0..0.6) * regime_vol * dt_years.sqrt() * open.min(close);
            let high = open.max(close) + wick_up;
            let low = (open.min(close) - wick_dn).max(0.01);
            let volume = rng.gen_range(5_000.0..85_000.0) * (1.0 + z.abs());

            out.push(Bar {
                symbol: symbol.clone(),
                ts_ns: base_ts + (i as i64) * step_secs * 1_000_000_000,
                open,
                high,
                low,
                close,
                volume,
            });
            price = close;
        }
    }

    out.sort_by(|a, b| a.ts_ns.cmp(&b.ts_ns).then_with(|| a.symbol.cmp(&b.symbol)));
    out
}

pub fn generate_synthetic_ticks(spec: &SyntheticTickSpec) -> Vec<Tick> {
    let count = spec.count.min(MAX_SYNTHETIC_TICKS);
    let mut rng = ChaCha8Rng::seed_from_u64(spec.seed);
    let symbol = spec.symbol.trim().to_uppercase();
    let base_ts = Utc
        .with_ymd_and_hms(2025, 1, 15, 9, 30, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let base_interval_ns = spec.interval_ms.clamp(1, 86_400_000) * 1_000_000;
    let half_spread_frac = (spec.spread_bps.clamp(0.2, 5_000.0) / 10_000.0) * 0.5;
    let mut mid = spec.start_price.clamp(0.01, 1e9);
    let mut cur_ts_ns = base_ts;

    // Latent order-flow state: queue pressure precedes short-horizon mid-price drift,
    // plus periodic Hawkes-style informed flow bursts that elevate VPIN toxicity.
    let mut latent_pressure = 0.0_f64;
    let mut prev_imbalance = 0.0_f64;
    let mut toxic_burst_remaining = 0usize;
    let mut toxic_dir = 1.0_f64;
    let mut base_bid_q = 8.0_f64;
    let mut base_ask_q = 8.0_f64;

    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        // Trigger occasional informed-flow bursts (~every 850 ticks for 45-90 ticks)
        if toxic_burst_remaining == 0 && i > 80 && rng.gen_bool(0.0012) {
            toxic_burst_remaining = rng.gen_range(45..95);
            toxic_dir = if rng.gen_bool(0.5) { 1.0 } else { -1.0 };
        }
        let in_toxic = toxic_burst_remaining > 0;
        if in_toxic {
            toxic_burst_remaining -= 1;
        }

        let z_flow = box_muller(&mut rng);
        let z_noise = box_muller(&mut rng);

        // 1) Realize mid-price impact from PREVIOUS tick's L1/OFI imbalance + noise
        //    (gives Microprice, OBI, OFI, and TFI genuine short-horizon predictive IC and realistic latency decay)
        let alpha_impact = prev_imbalance * half_spread_frac * 0.34;
        let toxic_drift = if in_toxic {
            toxic_dir * half_spread_frac * 0.22
        } else {
            0.0
        };
        let micro_noise = z_noise * half_spread_frac * 0.42;
        mid = (mid * (1.0 + alpha_impact + toxic_drift + micro_noise)).max(0.01);

        // 2) Evolve current tick's order-flow pressure
        let burst_push = if in_toxic { toxic_dir * 0.38 } else { 0.0 };
        latent_pressure = (latent_pressure * 0.84 + z_flow * 0.28 + burst_push).clamp(-1.0, 1.0);

        // Spread widens slightly under toxic informed flow (market makers pulling quotes)
        let spread_mult = if in_toxic {
            rng.gen_range(1.15..1.85)
        } else {
            rng.gen_range(0.75..1.28)
        };
        let half_s = half_spread_frac * spread_mult;
        let bid = mid * (1.0 - half_s);
        let ask = mid * (1.0 + half_s);

        // Evolve L1 queue depth with autocorrelation + asymmetric pressure
        let bid_target = (9.0 * (1.0 + 0.72 * latent_pressure)).max(0.6);
        let ask_target = (9.0 * (1.0 - 0.72 * latent_pressure)).max(0.6);
        base_bid_q = (base_bid_q * 0.55 + bid_target * 0.45 * rng.gen_range(0.75..1.3)).max(0.25);
        base_ask_q = (base_ask_q * 0.55 + ask_target * 0.45 * rng.gen_range(0.75..1.3)).max(0.25);

        let buy_prob = (0.5 + 0.38 * latent_pressure).clamp(0.06, 0.94);
        let side_buy = rng.gen_bool(buy_prob);
        let price = if side_buy { ask } else { bid };
        let size_scale = if in_toxic {
            rng.gen_range(0.8..3.8)
        } else {
            rng.gen_range(0.08..2.2)
        };
        let size = size_scale * (1.0 + 0.5 * latent_pressure.abs());

        prev_imbalance = (base_bid_q - base_ask_q) / (base_bid_q + base_ask_q);

        // Hawkes-like arrival clustering: ticks arrive faster during toxic bursts
        let dt_jitter = if in_toxic {
            rng.gen_range(0.25..0.65)
        } else {
            rng.gen_range(0.65..1.35)
        };
        let step_ns = ((base_interval_ns as f64) * dt_jitter).round().max(1_000.0) as i64;
        if i > 0 {
            cur_ts_ns += step_ns;
        }

        out.push(Tick {
            symbol: symbol.clone(),
            ts_ns: cur_ts_ns,
            price,
            size,
            bid,
            ask,
            bid_size: base_bid_q,
            ask_size: base_ask_q,
        });
    }
    out
}

/// Parametric synthetic option-chain generator producing realistic equity/crypto term-structure
/// volatility skew/smile surfaces across multiple timestamps and expiries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyntheticOptionChainSpec {
    pub underlying: String,
    pub snapshots: usize,
    #[serde(default = "default_opt_start_spot")]
    pub start_spot: f64,
    #[serde(default = "default_atm_iv")]
    pub atm_iv: f64,
    #[serde(default = "default_opt_skew")]
    pub skew_slope: f64,
    #[serde(default = "default_opt_smile")]
    pub smile_curvature: f64,
    #[serde(default = "default_opt_dtes")]
    pub dtes: Vec<u32>,
    #[serde(default = "default_strikes_each_side")]
    pub strikes_each_side: usize,
    #[serde(default = "default_rf")]
    pub risk_free_rate: f64,
    #[serde(default = "default_div")]
    pub dividend_yield: f64,
    #[serde(default = "default_seed")]
    pub seed: u64,
}

fn default_opt_start_spot() -> f64 {
    500.0
}
fn default_atm_iv() -> f64 {
    0.22
}
fn default_opt_skew() -> f64 {
    -0.35
}
fn default_opt_smile() -> f64 {
    0.45
}
fn default_opt_dtes() -> Vec<u32> {
    vec![14, 30, 60]
}
fn default_strikes_each_side() -> usize {
    6
}
fn default_rf() -> f64 {
    0.045
}
fn default_div() -> f64 {
    0.012
}

impl SyntheticOptionChainSpec {
    pub fn validate(&self) -> Result<()> {
        if self.underlying.trim().is_empty() {
            bail!("underlying symbol must not be empty");
        }
        if self.snapshots == 0 || self.snapshots > 500 {
            bail!("snapshots must be between 1 and 500");
        }
        if !self.start_spot.is_finite() || self.start_spot <= 0.0 {
            bail!("start_spot must be positive and finite");
        }
        if self.dtes.is_empty() || self.dtes.len() > 8 {
            bail!("dtes must contain 1..=8 expiries");
        }
        if self.strikes_each_side == 0 || self.strikes_each_side > 25 {
            bail!("strikes_each_side must be between 1 and 25");
        }
        Ok(())
    }
}

pub fn generate_synthetic_option_chains(
    spec: &SyntheticOptionChainSpec,
) -> Vec<quantlab_core::OptionChainSnapshot> {
    let und = spec.underlying.trim().to_uppercase();
    let is_crypto = matches!(und.as_str(), "BTC" | "ETH" | "SOL");
    let is_index = matches!(und.as_str(), "SPX" | "SPXW" | "NDX" | "RUT" | "VIX" | "XSP");
    let style = if is_crypto || is_index {
        quantlab_core::ExerciseStyle::European
    } else {
        quantlab_core::ExerciseStyle::American
    };
    let settlement = if is_crypto || is_index {
        quantlab_core::SettlementKind::Cash
    } else {
        quantlab_core::SettlementKind::Physical
    };
    let mult = if is_crypto { 1.0 } else { 100.0 };
    let strike_step = if spec.start_spot >= 10_000.0 {
        1_000.0
    } else if spec.start_spot >= 1_000.0 {
        25.0
    } else {
        5.0
    };
    let mut rng = ChaCha8Rng::seed_from_u64(spec.seed);
    let base_ts = Utc
        .with_ymd_and_hms(2026, 1, 5, 14, 30, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let day_ns = 86_400_000_000_000i64;
    let mut spot = spec.start_spot;
    let mut out = Vec::with_capacity(spec.snapshots);

    for snap_i in 0..spec.snapshots {
        if snap_i > 0 {
            let shock: f64 = rng.gen_range(-0.018..0.018);
            spot = (spot * (1.0 + shock)).max(strike_step * 2.0);
        }
        let ts_ns = base_ts + snap_i as i64 * day_ns;
        let atm_k = (spot / strike_step).round() * strike_step;
        let mut contracts = Vec::new();
        for &dte in &spec.dtes {
            let exp_ts = base_ts + (dte as i64 + (snap_i as i64 / 30) * 30) * day_ns;
            let eff_exp_ts = if exp_ts <= ts_ns + day_ns {
                ts_ns + dte as i64 * day_ns
            } else {
                exp_ts
            };
            let exp_ymd = quantlab_core::ts_ns_to_ymd(eff_exp_ts);
            let t_yrs = ((eff_exp_ts - ts_ns) as f64 / (365.0 * day_ns as f64)).max(1.0 / 365.0);
            let term_adj = 1.0 + 0.08 * (30.0 / dte.max(1) as f64).ln().clamp(-0.3, 0.5);
            for idx in -(spec.strikes_each_side as i32)..=(spec.strikes_each_side as i32) {
                let k = (atm_k + idx as f64 * strike_step).max(strike_step);
                let log_m = (k / spot).ln();
                let iv = (spec.atm_iv * term_adj
                    + spec.skew_slope * log_m
                    + spec.smile_curvature * log_m * log_m)
                    .clamp(0.06, 2.5);
                for right in [
                    quantlab_core::OptionRight::Call,
                    quantlab_core::OptionRight::Put,
                ] {
                    let theo = quantlab_core::option_price(
                        spot,
                        k,
                        t_yrs,
                        spec.risk_free_rate,
                        spec.dividend_yield,
                        iv,
                        right,
                        style,
                    );
                    let half_spread = (theo * 0.015).max(0.02);
                    let bid = (theo - half_spread).max(0.01);
                    let ask = (theo + half_spread).max(bid + 0.01);
                    let greeks = quantlab_core::bsm_greeks(
                        spot,
                        k,
                        t_yrs,
                        spec.risk_free_rate,
                        spec.dividend_yield,
                        iv,
                        right,
                    );
                    let o_spec = quantlab_core::OptionSpec {
                        underlying: und.clone(),
                        expiry_ts_ns: eff_exp_ts,
                        expiry_ymd: exp_ymd,
                        strike: k,
                        right,
                        exercise_style: style,
                        settlement,
                        multiplier: mult,
                    };
                    contracts.push(quantlab_core::OptionContractQuote {
                        symbol: o_spec.format_compact_symbol(),
                        underlying: und.clone(),
                        expiry_ymd: exp_ymd,
                        expiry_ts_ns: eff_exp_ts,
                        strike: k,
                        right,
                        exercise_style: style,
                        settlement,
                        multiplier: mult,
                        bid,
                        ask,
                        bid_size: rng.gen_range(10.0..80.0),
                        ask_size: rng.gen_range(10.0..80.0),
                        volume: rng.gen_range(5.0..600.0),
                        open_interest: rng.gen_range(100.0..5000.0),
                        mark_iv: iv,
                        greeks: Some(greeks),
                    });
                }
            }
        }
        out.push(quantlab_core::OptionChainSnapshot {
            underlying: und.clone(),
            ts_ns,
            underlying_price: spot,
            risk_free_rate: spec.risk_free_rate,
            dividend_yield: spec.dividend_yield,
            contracts,
        });
    }
    out
}
