use chrono::{TimeZone, Utc};
use quantlab_core::{Bar, Resolution, Tick};
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};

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

    let mut out = Vec::with_capacity(spec.symbols.len() * spec.count_per_symbol);

    for (sym_idx, raw_sym) in spec.symbols.iter().enumerate() {
        let symbol = raw_sym.trim().to_uppercase();
        let mut rng = ChaCha8Rng::seed_from_u64(spec.seed.wrapping_add((sym_idx as u64 + 1) * 7919));
        let mut price = spec.start_price * (1.0 + (sym_idx as f64) * 0.15);
        let mut regime_vol = spec.annual_volatility;

        for i in 0..spec.count_per_symbol {
            // Subtle cyclical trend + regime volatility so crossover and mean-reversion strategies see realistic dynamics.
            let cycle = ((i as f64) / 48.0).sin() * 0.25;
            if i % 120 == 0 {
                regime_vol = spec.annual_volatility * rng.gen_range(0.7..1.45);
            }
            let z = box_muller(&mut rng);
            let drift = (spec.annual_drift + cycle - 0.5 * regime_vol * regime_vol) * dt_years;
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
    let mut rng = ChaCha8Rng::seed_from_u64(spec.seed);
    let symbol = spec.symbol.trim().to_uppercase();
    let base_ts = Utc
        .with_ymd_and_hms(2025, 1, 15, 9, 30, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let interval_ns = spec.interval_ms.max(1) * 1_000_000;
    let half_spread = (spec.spread_bps / 10_000.0) * 0.5;
    let mut mid = spec.start_price;
    let mut momentum = 0.0_f64;

    let mut out = Vec::with_capacity(spec.count);
    for i in 0..spec.count {
        let z = box_muller(&mut rng);
        // Microstructure mean-reverting + short burst momentum
        momentum = momentum * 0.92 + z * 0.00018;
        let ret = momentum + z * 0.00025;
        mid = (mid * (1.0 + ret)).max(0.01);
        let spread_jit = half_spread * rng.gen_range(0.7..1.4);
        let bid = mid * (1.0 - spread_jit);
        let ask = mid * (1.0 + spread_jit);
        let side_buy = rng.gen_bool(0.5 + (momentum * 150.0).clamp(-0.3, 0.3));
        let price = if side_buy { ask } else { bid };
        let size = rng.gen_range(0.05..2.5);
        let bid_size = rng.gen_range(1.0..18.0) * if side_buy { 1.3 } else { 0.8 };
        let ask_size = rng.gen_range(1.0..18.0) * if side_buy { 0.8 } else { 1.3 };

        out.push(Tick {
            symbol: symbol.clone(),
            ts_ns: base_ts + (i as i64) * interval_ns,
            price,
            size,
            bid,
            ask,
            bid_size,
            ask_size,
        });
    }
    out
}
