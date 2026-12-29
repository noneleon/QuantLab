use anyhow::{anyhow, Result};
use quantlab_core::{
    compute_indicator_series, list_supported_indicators, Bar, IndicatorDescriptor, MarketEvent,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

use crate::analytics::downsample_slice;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResearchIndicatorReq {
    pub kind: String,
    #[serde(default = "default_period")]
    pub period: usize,
    #[serde(default)]
    pub param2: f64,
}

fn default_period() -> usize {
    20
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResearchRequest {
    pub dataset: String,
    #[serde(default)]
    pub primary_symbol: Option<String>,
    #[serde(default)]
    pub indicators: Vec<ResearchIndicatorReq>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymbolResearchStats {
    pub symbol: String,
    pub bar_count: usize,
    pub start_price: f64,
    pub end_price: f64,
    pub total_return_pct: f64,
    pub annualized_vol_pct: f64,
    pub sharpe_est: f64,
    pub max_drawdown_pct: f64,
    pub skewness: f64,
    pub kurtosis: f64,
    pub var_95_pct: f64,
    pub autocorr_lag1: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReturnHistogramBin {
    pub center_pct: f64,
    pub label: String,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndicatorSeriesOutput {
    pub label: String,
    pub overlay: bool,
    pub points: Vec<(i64, f64)>,
    pub aux_series: BTreeMap<String, Vec<(i64, f64)>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedSeries {
    pub symbol: String,
    pub points: Vec<(i64, f64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResearchReport {
    pub dataset: String,
    pub primary_symbol: String,
    pub symbols: Vec<String>,
    pub primary_bars: Vec<Bar>,
    pub symbol_stats: Vec<SymbolResearchStats>,
    pub normalized_prices: Vec<NormalizedSeries>,
    pub correlation_matrix: Vec<Vec<f64>>,
    pub return_histogram: Vec<ReturnHistogramBin>,
    pub indicator_outputs: Vec<IndicatorSeriesOutput>,
    pub catalog_indicators: Vec<IndicatorDescriptor>,
}

pub fn run_quantbook_research(
    dataset_name: &str,
    events: &[MarketEvent],
    req: &ResearchRequest,
) -> Result<ResearchReport> {
    if events.is_empty() {
        return Err(anyhow!("Dataset is empty"));
    }

    // Group events into per-symbol bar series (for tick datasets, bucket into 200-tick bars per symbol)
    let mut bars_by_sym: BTreeMap<String, Vec<Bar>> = BTreeMap::new();
    let mut ticks_by_sym: BTreeMap<String, Vec<&quantlab_core::Tick>> = BTreeMap::new();

    for ev in events {
        match ev {
            MarketEvent::Bar(b) => {
                bars_by_sym
                    .entry(b.symbol.to_uppercase())
                    .or_default()
                    .push(b.clone());
            }
            MarketEvent::Tick(t) => {
                ticks_by_sym
                    .entry(t.symbol.to_uppercase())
                    .or_default()
                    .push(t);
            }
            MarketEvent::OrderBook(_)
            | MarketEvent::OptionChain(_)
            | MarketEvent::TradingHalt { .. } => {}
        }
    }

    for (sym, ticks) in ticks_by_sym {
        if bars_by_sym.contains_key(&sym) || ticks.is_empty() {
            continue;
        }
        let chunk_sz = (ticks.len() / 500).max(1);
        let mut agg = Vec::new();
        for ch in ticks.chunks(chunk_sz) {
            let open = ch[0].price;
            let close = ch[ch.len() - 1].price;
            let high = ch.iter().map(|t| t.price).fold(open, f64::max);
            let low = ch.iter().map(|t| t.price).fold(open, f64::min);
            let volume: f64 = ch.iter().map(|t| t.size).sum();
            agg.push(Bar {
                symbol: sym.clone(),
                ts_ns: ch[0].ts_ns,
                open,
                high,
                low,
                close,
                volume,
            });
        }
        bars_by_sym.insert(sym, agg);
    }

    let symbols: Vec<String> = bars_by_sym.keys().cloned().collect();
    if symbols.is_empty() {
        return Err(anyhow!("No symbol series found in dataset"));
    }

    let primary_symbol = req
        .primary_symbol
        .as_ref()
        .map(|s| s.to_uppercase())
        .filter(|s| bars_by_sym.contains_key(s))
        .unwrap_or_else(|| symbols[0].clone());

    let catalog_indicators = list_supported_indicators();
    let overlay_lookup: HashMap<String, bool> = catalog_indicators
        .iter()
        .map(|d| (d.code.clone(), d.overlay))
        .collect();

    let mut symbol_stats = Vec::with_capacity(symbols.len());
    let mut normalized_prices = Vec::with_capacity(symbols.len());
    let mut returns_by_sym: HashMap<String, Vec<f64>> = HashMap::new();

    for sym in &symbols {
        let bars = &bars_by_sym[sym];
        let (stats, rets) = analyze_symbol_bars(sym, bars);
        symbol_stats.push(stats);
        returns_by_sym.insert(sym.clone(), rets);

        let base = bars.first().map(|b| b.close).unwrap_or(1.0).max(1e-9);
        let norm_pts: Vec<(i64, f64)> = bars
            .iter()
            .map(|b| (b.ts_ns, (b.close / base) * 100.0))
            .collect();
        normalized_prices.push(NormalizedSeries {
            symbol: sym.clone(),
            points: downsample_slice(&norm_pts, 800),
        });
    }

    // Correlation matrix across symbols
    let n_sym = symbols.len();
    let mut corr_matrix = vec![vec![1.0; n_sym]; n_sym];
    for i in 0..n_sym {
        for j in (i + 1)..n_sym {
            let ri = &returns_by_sym[&symbols[i]];
            let rj = &returns_by_sym[&symbols[j]];
            let c = pearson_corr(ri, rj);
            corr_matrix[i][j] = c;
            corr_matrix[j][i] = c;
        }
    }

    let primary_rets = &returns_by_sym[&primary_symbol];
    let return_histogram = build_histogram(primary_rets, 20);

    let primary_raw_bars = &bars_by_sym[&primary_symbol];
    let mut indicator_outputs = Vec::new();
    for ind_req in &req.indicators {
        let raw_series = compute_indicator_series(
            primary_raw_bars,
            &ind_req.kind,
            ind_req.period.max(1),
            ind_req.param2,
        );
        let code = ind_req.kind.to_ascii_lowercase();
        let overlay = overlay_lookup.get(&code).copied().unwrap_or(false);
        let sampled = downsample_slice(&raw_series, 900);
        let points: Vec<(i64, f64)> = sampled.iter().map(|(ts, v)| (*ts, v.value)).collect();
        let mut aux_series: BTreeMap<String, Vec<(i64, f64)>> = BTreeMap::new();
        for (ts, v) in &sampled {
            for (ak, av) in &v.auxiliary {
                if overlay && ak != "upper" && ak != "lower" {
                    continue;
                }
                aux_series.entry(ak.clone()).or_default().push((*ts, *av));
            }
        }
        aux_series.retain(|_ak, a_pts| {
            if a_pts.len() != points.len() {
                return true;
            }
            !a_pts
                .iter()
                .zip(points.iter())
                .all(|((_, av), (_, pv))| (av - pv).abs() <= 1e-12)
        });
        indicator_outputs.push(IndicatorSeriesOutput {
            label: format!("{}({})", code.to_uppercase(), ind_req.period),
            overlay,
            points,
            aux_series,
        });
    }

    Ok(ResearchReport {
        dataset: dataset_name.to_string(),
        primary_symbol: primary_symbol.clone(),
        symbols,
        primary_bars: downsample_slice(primary_raw_bars, 900),
        symbol_stats,
        normalized_prices,
        correlation_matrix: corr_matrix,
        return_histogram,
        indicator_outputs,
        catalog_indicators,
    })
}

fn analyze_symbol_bars(symbol: &str, bars: &[Bar]) -> (SymbolResearchStats, Vec<f64>) {
    let start_price = bars.first().map(|b| b.close).unwrap_or(0.0);
    let end_price = bars.last().map(|b| b.close).unwrap_or(0.0);
    let total_return_pct = if start_price > 0.0 {
        ((end_price - start_price) / start_price) * 100.0
    } else {
        0.0
    };

    let mut rets = Vec::with_capacity(bars.len());
    let mut peak = start_price.max(1e-9);
    let mut max_dd = 0.0_f64;

    for i in 0..bars.len() {
        let px = bars[i].close;
        if px > peak {
            peak = px;
        }
        let dd = ((peak - px) / peak) * 100.0;
        if dd > max_dd {
            max_dd = dd;
        }
        if i > 0 && bars[i - 1].close > 0.0 {
            rets.push((px - bars[i - 1].close) / bars[i - 1].close);
        }
    }

    let years = if bars.len() >= 2 {
        let span_ns = (bars.last().unwrap().ts_ns - bars.first().unwrap().ts_ns).max(1) as f64;
        (span_ns / (365.25 * 86_400.0 * 1e9)).max(1.0 / 365.25)
    } else {
        1.0
    };
    let ppy = (rets.len() as f64 / years).clamp(1.0, 252.0 * 390.0);

    let (vol, sharpe, skew, kurt, var95, ac1) = if rets.len() >= 4 {
        let n = rets.len() as f64;
        let mean = rets.iter().sum::<f64>() / n;
        let var = rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
        let std = var.sqrt();
        let scale = ppy.sqrt();
        let vol_ann = std * scale * 100.0;
        let sh = if std > 1e-12 {
            (mean / std) * scale
        } else {
            0.0
        };
        let (sk, ku) = if std > 1e-12 {
            (
                rets.iter().map(|r| ((r - mean) / std).powi(3)).sum::<f64>() / n,
                rets.iter().map(|r| ((r - mean) / std).powi(4)).sum::<f64>() / n - 3.0,
            )
        } else {
            (0.0, 0.0)
        };
        let mut sorted = rets.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let idx5 = ((sorted.len() as f64 - 1.0) * 0.05).round() as usize;
        let v95 = sorted[idx5.min(sorted.len() - 1)] * 100.0;
        let lag1 = pearson_corr(&rets[..rets.len() - 1], &rets[1..]);
        (vol_ann, sh, sk, ku, v95, lag1)
    } else {
        (0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    };

    (
        SymbolResearchStats {
            symbol: symbol.to_string(),
            bar_count: bars.len(),
            start_price,
            end_price,
            total_return_pct,
            annualized_vol_pct: vol,
            sharpe_est: sharpe,
            max_drawdown_pct: max_dd,
            skewness: skew,
            kurtosis: kurt,
            var_95_pct: var95,
            autocorr_lag1: ac1,
        },
        rets,
    )
}

pub fn pearson_corr(a: &[f64], b: &[f64]) -> f64 {
    let n = a.len().min(b.len());
    if n < 3 {
        return 0.0;
    }
    let nf = n as f64;
    let ma = a[..n].iter().sum::<f64>() / nf;
    let mb = b[..n].iter().sum::<f64>() / nf;
    let mut num = 0.0;
    let mut da = 0.0;
    let mut db = 0.0;
    for i in 0..n {
        let xa = a[i] - ma;
        let xb = b[i] - mb;
        num += xa * xb;
        da += xa * xa;
        db += xb * xb;
    }
    let den = (da * db).sqrt();
    if den > 1e-15 {
        (num / den).clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

fn build_histogram(rets: &[f64], bins: usize) -> Vec<ReturnHistogramBin> {
    if rets.is_empty() || bins == 0 {
        return Vec::new();
    }
    let min_r = rets.iter().copied().fold(f64::INFINITY, f64::min);
    let max_r = rets.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if (max_r - min_r).abs() < 1e-12 {
        return vec![ReturnHistogramBin {
            center_pct: min_r * 100.0,
            label: format!("{:+.2}%", min_r * 100.0),
            count: rets.len(),
        }];
    }
    let step = (max_r - min_r) / bins as f64;
    let mut counts = vec![0usize; bins];
    for &r in rets {
        let idx = (((r - min_r) / step).floor() as usize).min(bins - 1);
        counts[idx] += 1;
    }
    counts
        .into_iter()
        .enumerate()
        .map(|(i, count)| {
            let center = (min_r + (i as f64 + 0.5) * step) * 100.0;
            ReturnHistogramBin {
                center_pct: center,
                label: format!("{center:+.2}%"),
                count,
            }
        })
        .collect()
}

// --- Cross-Sectional Factor Tearsheet (Alphalens / python/quantlab/factors.py parity) ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactorPreset {
    MomentumRoc,
    MeanReversionZscore,
    Rsi,
    RealizedVolatility,
    VolumeShock,
    VwapDeviation,
    #[serde(rename = "momentum_12m_1m")]
    Momentum12m1m,
    ShortTermReversal,
    LowBeta,
    IdiosyncraticVolatility,
    ValueEarningsYield,
    ValueBookToMarket,
    QualityRoe,
    FreeCashFlowYield,
    EarningsSurprisePead,
}

impl FactorPreset {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::MomentumRoc => "momentum_roc",
            Self::MeanReversionZscore => "mean_reversion_zscore",
            Self::Rsi => "rsi",
            Self::RealizedVolatility => "realized_volatility",
            Self::VolumeShock => "volume_shock",
            Self::VwapDeviation => "vwap_deviation",
            Self::Momentum12m1m => "momentum_12m_1m",
            Self::ShortTermReversal => "short_term_reversal",
            Self::LowBeta => "low_beta",
            Self::IdiosyncraticVolatility => "idiosyncratic_volatility",
            Self::ValueEarningsYield => "value_earnings_yield",
            Self::ValueBookToMarket => "value_book_to_market",
            Self::QualityRoe => "quality_roe",
            Self::FreeCashFlowYield => "free_cash_flow_yield",
            Self::EarningsSurprisePead => "earnings_surprise_pead",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, Default)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum WinsorizeMode {
    #[default]
    None,
    Mad {
        #[serde(default = "default_mad_k")]
        k: f64,
    },
    Percentile {
        #[serde(default = "default_pct_lo")]
        lo: f64,
        #[serde(default = "default_pct_hi")]
        hi: f64,
    },
}

fn default_mad_k() -> f64 {
    3.5
}
fn default_pct_lo() -> f64 {
    0.025
}
fn default_pct_hi() -> f64 {
    0.975
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CompositeWeightMode {
    #[default]
    EqualWeight,
    RankAverage,
    IcWeighted,
    IcIrWeighted,
    Custom,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct CompositeFactorSpec {
    pub factors: Vec<FactorPreset>,
    pub weight_mode: CompositeWeightMode,
    pub custom_weights: Vec<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorTearsheetRequest {
    /// Single multi-symbol dataset name (e.g. `synth-us-daily`).
    #[serde(default)]
    pub dataset: Option<String>,
    /// Optional basket of datasets merged across symbols.
    #[serde(default)]
    pub datasets: Vec<String>,
    pub factor: FactorPreset,
    #[serde(default = "default_factor_lookback")]
    pub lookback: usize,
    /// Sign multiplier (`+1.0` default; `-1.0` inverts factor ranking).
    #[serde(default = "default_factor_direction")]
    pub direction: f64,
    /// Apply cross-sectional z-score normalization at each timestamp.
    #[serde(default)]
    pub zscore_normalize: bool,
    #[serde(default = "default_factor_periods")]
    pub periods: Vec<usize>,
    #[serde(default = "default_factor_quantiles")]
    pub quantiles: usize,
    #[serde(default)]
    pub composite: Option<CompositeFactorSpec>,
    #[serde(default)]
    pub winsorize: WinsorizeMode,
    #[serde(default)]
    pub neutralize_sector: bool,
    #[serde(default)]
    pub neutralize_log_mcap: bool,
    #[serde(default)]
    pub neutralize_beta: bool,
    #[serde(default = "default_ridge_lambda")]
    pub neutralize_ridge_lambda: f64,
}

fn default_ridge_lambda() -> f64 {
    1e-4
}

fn default_factor_lookback() -> usize {
    14
}
fn default_factor_direction() -> f64 {
    1.0
}
fn default_factor_periods() -> Vec<usize> {
    vec![1, 5, 10, 20]
}
fn default_factor_quantiles() -> usize {
    5
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeriodICStats {
    pub period: usize,
    pub mean_pearson_ic: f64,
    pub mean_rank_ic: f64,
    pub ic_std: f64,
    pub ic_ir: f64,
    pub t_stat: f64,
    pub hit_rate_pct: f64,
    pub rank_ic_series: Vec<(i64, f64)>,
    pub rolling_rank_ic: Vec<(i64, f64)>,
    pub quantile_mean_returns: Vec<f64>,
    pub quantile_cumulative: Vec<Vec<(i64, f64)>>,
    pub long_short_mean_return: f64,
    pub long_short_cumulative: Vec<(i64, f64)>,
    pub mean_turnover: f64,
    pub mean_turnover_pct: f64,
    #[serde(default)]
    pub fama_macbeth_mean_premium: f64,
    #[serde(default)]
    pub fama_macbeth_t_stat: f64,
    #[serde(default)]
    pub fama_macbeth_newey_west_t_stat: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorTearsheetReport {
    pub factor: String,
    pub lookback: usize,
    pub direction: f64,
    pub zscore_normalize: bool,
    pub dataset_names: Vec<String>,
    pub symbols: Vec<String>,
    pub periods: Vec<usize>,
    pub quantiles: usize,
    pub observations: usize,
    pub factor_autocorr_lag1: f64,
    #[serde(default)]
    pub neutralized: bool,
    #[serde(default)]
    pub factor_weights: BTreeMap<String, f64>,
    pub by_period: BTreeMap<usize, PeriodICStats>,
}

fn sample_mean(xs: &[f64]) -> f64 {
    if xs.is_empty() {
        0.0
    } else {
        xs.iter().sum::<f64>() / xs.len() as f64
    }
}

fn sample_std_n1(xs: &[f64]) -> f64 {
    if xs.len() < 2 {
        return 0.0;
    }
    let m = sample_mean(xs);
    let var = xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (xs.len() as f64 - 1.0);
    var.sqrt()
}

/// Computes 1-indexed average-tie ranks matching `python/quantlab/factors.py::_ranks`.
pub fn average_ranks(values: &[f64]) -> Vec<f64> {
    let n = values.len();
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| {
        values[a]
            .partial_cmp(&values[b])
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    let mut ranks = vec![0.0; n];
    let mut i = 0;
    while i < n {
        let mut j = i;
        while j + 1 < n && values[order[j + 1]] == values[order[i]] {
            j += 1;
        }
        let avg = 0.5 * (i as f64 + j as f64) + 1.0;
        for &idx in &order[i..=j] {
            ranks[idx] = avg;
        }
        i = j + 1;
    }
    ranks
}

pub fn spearman_rank_corr(a: &[f64], b: &[f64]) -> f64 {
    let n = a.len().min(b.len());
    if n < 3 {
        return 0.0;
    }
    let ra = average_ranks(&a[..n]);
    let rb = average_ranks(&b[..n]);
    pearson_corr(&ra, &rb)
}

fn extract_bars_by_symbol(events: &[MarketEvent]) -> BTreeMap<String, Vec<Bar>> {
    let mut bars_by_sym: BTreeMap<String, Vec<Bar>> = BTreeMap::new();
    let mut ticks_by_sym: BTreeMap<String, Vec<&quantlab_core::Tick>> = BTreeMap::new();
    for ev in events {
        match ev {
            MarketEvent::Bar(b) => {
                bars_by_sym
                    .entry(b.symbol.trim().to_uppercase())
                    .or_default()
                    .push(b.clone());
            }
            MarketEvent::Tick(t) => {
                ticks_by_sym
                    .entry(t.symbol.trim().to_uppercase())
                    .or_default()
                    .push(t);
            }
            MarketEvent::OrderBook(_)
            | MarketEvent::OptionChain(_)
            | MarketEvent::TradingHalt { .. } => {}
        }
    }
    for (sym, ticks) in ticks_by_sym {
        if bars_by_sym.contains_key(&sym) || ticks.is_empty() {
            continue;
        }
        let chunk_sz = (ticks.len() / 500).max(1);
        let mut agg = Vec::new();
        for ch in ticks.chunks(chunk_sz) {
            let open = ch[0].price;
            let close = ch[ch.len() - 1].price;
            let high = ch.iter().map(|t| t.price).fold(open, f64::max);
            let low = ch.iter().map(|t| t.price).fold(open, f64::min);
            let volume: f64 = ch.iter().map(|t| t.size).sum();
            agg.push(Bar {
                symbol: sym.clone(),
                ts_ns: ch[0].ts_ns,
                open,
                high,
                low,
                close,
                volume,
            });
        }
        bars_by_sym.insert(sym, agg);
    }
    for bars in bars_by_sym.values_mut() {
        bars.sort_by_key(|b| b.ts_ns);
        bars.dedup_by(|a, b| a.ts_ns == b.ts_ns);
    }
    bars_by_sym
}

fn compute_factor_series(
    symbol: &str,
    bars: &[Bar],
    factor: FactorPreset,
    lookback: usize,
    mkt_ret_by_ts: &HashMap<i64, f64>,
    fundamentals: &[quantlab_core::EquityFundamentalRecord],
    earnings: &[quantlab_core::EarningsEvent],
) -> Vec<f64> {
    let n = bars.len();
    let lb = lookback.max(2);
    let mut out = vec![f64::NAN; n];

    match factor {
        FactorPreset::MomentumRoc => {
            for i in lb..n {
                let prev = bars[i - lb].close;
                let cur = bars[i].close;
                if prev > 1e-12 && cur.is_finite() {
                    out[i] = (cur - prev) / prev;
                }
            }
        }
        FactorPreset::Momentum12m1m => {
            let skip = (lb / 12).max(1).min(lb.saturating_sub(1));
            for i in lb..n {
                let prev = bars[i - lb].close;
                let recent = bars[i - skip].close;
                if prev > 1e-12 && recent.is_finite() {
                    out[i] = (recent - prev) / prev;
                }
            }
        }
        FactorPreset::ShortTermReversal => {
            for i in lb..n {
                let prev = bars[i - lb].close;
                let cur = bars[i].close;
                if prev > 1e-12 && cur.is_finite() {
                    out[i] = -((cur - prev) / prev);
                }
            }
        }
        FactorPreset::LowBeta | FactorPreset::IdiosyncraticVolatility => {
            let mut rets = vec![f64::NAN; n];
            for i in 1..n {
                let p0 = bars[i - 1].close;
                let p1 = bars[i].close;
                if p0 > 1e-12 && p1.is_finite() {
                    rets[i] = (p1 - p0) / p0;
                }
            }
            for (i, slot) in out.iter_mut().enumerate().take(n).skip(lb) {
                let mut asset_r = Vec::with_capacity(lb);
                let mut mkt_r = Vec::with_capacity(lb);
                for j in (i + 1 - lb)..=i {
                    if let (true, Some(&mr)) =
                        (rets[j].is_finite(), mkt_ret_by_ts.get(&bars[j].ts_ns))
                    {
                        if mr.is_finite() {
                            asset_r.push(rets[j]);
                            mkt_r.push(mr);
                        }
                    }
                }
                if asset_r.len() >= 3 {
                    let ma = sample_mean(&asset_r);
                    let mm = sample_mean(&mkt_r);
                    let var_m: f64 = mkt_r.iter().map(|x| (x - mm).powi(2)).sum();
                    let cov_am: f64 = asset_r
                        .iter()
                        .zip(&mkt_r)
                        .map(|(a, m)| (a - ma) * (m - mm))
                        .sum();
                    let beta = if var_m > 1e-15 { cov_am / var_m } else { 1.0 };
                    if factor == FactorPreset::LowBeta {
                        *slot = -beta;
                    } else {
                        let intercept = ma - beta * mm;
                        let resid: Vec<f64> = asset_r
                            .iter()
                            .zip(&mkt_r)
                            .map(|(a, m)| a - (intercept + beta * m))
                            .collect();
                        *slot = -sample_std_n1(&resid);
                    }
                }
            }
        }
        FactorPreset::ValueEarningsYield => {
            for (i, b) in bars.iter().enumerate() {
                if let Some(rec) =
                    quantlab_core::latest_pit_fundamental(fundamentals, symbol, b.ts_ns)
                {
                    if let Some(pe) = rec.pe_ratio {
                        if pe.is_finite() && pe.abs() > 1e-6 {
                            out[i] = 1.0 / pe;
                        }
                    }
                }
            }
        }
        FactorPreset::ValueBookToMarket => {
            for (i, b) in bars.iter().enumerate() {
                if let Some(rec) =
                    quantlab_core::latest_pit_fundamental(fundamentals, symbol, b.ts_ns)
                {
                    if let Some(pb) = rec.pb_ratio {
                        if pb.is_finite() && pb.abs() > 1e-6 {
                            out[i] = 1.0 / pb;
                        }
                    }
                }
            }
        }
        FactorPreset::QualityRoe => {
            for (i, b) in bars.iter().enumerate() {
                if let Some(rec) =
                    quantlab_core::latest_pit_fundamental(fundamentals, symbol, b.ts_ns)
                {
                    if let Some(roe) = rec.roe {
                        if roe.is_finite() {
                            out[i] = roe;
                        }
                    }
                }
            }
        }
        FactorPreset::FreeCashFlowYield => {
            for (i, b) in bars.iter().enumerate() {
                if let Some(rec) =
                    quantlab_core::latest_pit_fundamental(fundamentals, symbol, b.ts_ns)
                {
                    if let Some(fcf) = rec.fcf_yield {
                        if fcf.is_finite() {
                            out[i] = fcf;
                        }
                    }
                }
            }
        }
        FactorPreset::EarningsSurprisePead => {
            let sym = symbol.trim().to_uppercase();
            for (i, b) in bars.iter().enumerate() {
                if let Some(ev) = earnings
                    .iter()
                    .filter(|e| {
                        e.announce_ts_ns <= b.ts_ns && e.symbol.trim().eq_ignore_ascii_case(&sym)
                    })
                    .max_by_key(|e| e.announce_ts_ns)
                {
                    let sp = ev
                        .surprise_pct
                        .or_else(|| match (ev.eps_actual, ev.eps_estimate) {
                            (Some(a), Some(est)) if est.abs() > 1e-9 => {
                                Some(((a - est) / est.abs()) * 100.0)
                            }
                            _ => None,
                        });
                    if let Some(val) = sp {
                        if val.is_finite() {
                            out[i] = val;
                        }
                    }
                }
            }
        }
        FactorPreset::MeanReversionZscore => {
            let z_series = compute_indicator_series(bars, "zscore", lb, 0.0);
            let ts_map: HashMap<i64, f64> =
                z_series.into_iter().map(|(t, v)| (t, v.value)).collect();
            for (i, b) in bars.iter().enumerate() {
                if let Some(&zv) = ts_map.get(&b.ts_ns) {
                    if zv.is_finite() {
                        // Negate z-score so higher factor signals oversold mean-reversion candidates.
                        out[i] = -zv;
                    }
                }
            }
        }
        FactorPreset::Rsi => {
            let rsi_series = compute_indicator_series(bars, "rsi", lb, 0.0);
            let ts_map: HashMap<i64, f64> =
                rsi_series.into_iter().map(|(t, v)| (t, v.value)).collect();
            for (i, b) in bars.iter().enumerate() {
                if let Some(&rv) = ts_map.get(&b.ts_ns) {
                    if rv.is_finite() {
                        out[i] = rv;
                    }
                }
            }
        }
        FactorPreset::RealizedVolatility => {
            let mut rets = vec![f64::NAN; n];
            for i in 1..n {
                let p0 = bars[i - 1].close;
                let p1 = bars[i].close;
                if p0 > 1e-12 && p1.is_finite() {
                    rets[i] = (p1 - p0) / p0;
                }
            }
            for i in lb..n {
                let slice: Vec<f64> = rets[(i + 1 - lb)..=i]
                    .iter()
                    .copied()
                    .filter(|x| x.is_finite())
                    .collect();
                if slice.len() >= lb.min(3) {
                    out[i] = sample_std_n1(&slice);
                }
            }
        }
        FactorPreset::VolumeShock => {
            for i in lb..n {
                let avg_vol = sample_mean(
                    &bars[(i - lb)..i]
                        .iter()
                        .map(|b| b.volume)
                        .collect::<Vec<_>>(),
                );
                if avg_vol > 1e-12 && bars[i].volume.is_finite() {
                    out[i] = (bars[i].volume / avg_vol) - 1.0;
                }
            }
        }
        FactorPreset::VwapDeviation => {
            let vwap_series = compute_indicator_series(bars, "vwap", lb, 0.0);
            let ts_map: HashMap<i64, f64> =
                vwap_series.into_iter().map(|(t, v)| (t, v.value)).collect();
            for (i, b) in bars.iter().enumerate() {
                if let Some(&vw) = ts_map.get(&b.ts_ns) {
                    if vw.is_finite() && vw > 1e-12 {
                        out[i] = (b.close - vw) / vw;
                    }
                }
            }
        }
    }
    out
}

fn median_of(xs: &[f64]) -> f64 {
    if xs.is_empty() {
        return 0.0;
    }
    let mut s = xs.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let m = s.len() / 2;
    if s.len() % 2 == 1 {
        s[m]
    } else {
        0.5 * (s[m - 1] + s[m])
    }
}

/// Clips cross-sectional outliers via MAD (`median +/- k * 1.4826 * MAD`) or empirical quantiles.
pub fn winsorize_cross_section(vals: &mut [f64], mode: WinsorizeMode) {
    let valid: Vec<f64> = vals.iter().copied().filter(|x| x.is_finite()).collect();
    if valid.len() < 3 {
        return;
    }
    match mode {
        WinsorizeMode::None => {}
        WinsorizeMode::Mad { k } => {
            let k_eff = k.max(0.5);
            let med = median_of(&valid);
            let abs_devs: Vec<f64> = valid.iter().map(|v| (v - med).abs()).collect();
            let mad = median_of(&abs_devs) * 1.4826;
            if mad > 1e-12 {
                let lo = med - k_eff * mad;
                let hi = med + k_eff * mad;
                for v in vals.iter_mut() {
                    if v.is_finite() {
                        *v = v.clamp(lo, hi);
                    }
                }
            }
        }
        WinsorizeMode::Percentile { lo, hi } => {
            let mut s = valid;
            s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let n = s.len();
            let lo_idx = ((lo.clamp(0.0, 0.49) * (n - 1) as f64).round() as usize).min(n - 1);
            let hi_idx = ((hi.clamp(0.51, 1.0) * (n - 1) as f64).round() as usize).min(n - 1);
            let lo_v = s[lo_idx];
            let hi_v = s[hi_idx];
            for v in vals.iter_mut() {
                if v.is_finite() {
                    *v = v.clamp(lo_v, hi_v);
                }
            }
        }
    }
}

/// Solves cross-sectional ridge/OLS residualization: `f_perp = f - X (X^T X + lambda I)^-1 X^T f`.
pub fn neutralize_cross_section_ols(
    f_vals: &[f64],
    design_rows: &[Vec<f64>],
    ridge_lambda: f64,
) -> Vec<f64> {
    let n = f_vals.len();
    if n < 3 || design_rows.len() != n {
        return f_vals.to_vec();
    }
    let p = design_rows[0].len();
    if p == 0 || n <= p {
        return f_vals.to_vec();
    }
    let mut x = nalgebra::DMatrix::<f64>::zeros(n, p);
    let mut y = nalgebra::DVector::<f64>::zeros(n);
    for i in 0..n {
        y[i] = f_vals[i];
        for j in 0..p {
            x[(i, j)] = design_rows[i][j];
        }
    }
    let xt = x.transpose();
    let mut xtx = &xt * &x;
    let lam = ridge_lambda.max(1e-8);
    for j in 0..p {
        xtx[(j, j)] += lam;
    }
    let xty = &xt * &y;
    let Some(beta) = xtx.lu().solve(&xty) else {
        return f_vals.to_vec();
    };
    let resid = y - x * beta;
    resid.iter().copied().collect()
}

/// Computes Fama-MacBeth cross-sectional risk-premium mean, OLS t-stat, and Newey-West HAC t-stat.
pub fn compute_fama_macbeth(slopes: &[f64], lags: usize) -> (f64, f64, f64) {
    let n = slopes.len();
    if n < 2 {
        return (sample_mean(slopes), 0.0, 0.0);
    }
    let mean = sample_mean(slopes);
    let sd = sample_std_n1(slopes);
    let t_stat = if sd > 1e-12 {
        mean / (sd / (n as f64).sqrt())
    } else {
        0.0
    };
    let max_lag = lags.min(n.saturating_sub(1));
    let gamma0: f64 = slopes.iter().map(|g| (g - mean).powi(2)).sum::<f64>() / n as f64;
    let mut lrv = gamma0;
    for l in 1..=max_lag {
        let mut g_l = 0.0;
        for t in l..n {
            g_l += (slopes[t] - mean) * (slopes[t - l] - mean);
        }
        g_l /= n as f64;
        let w = 1.0 - (l as f64 / (max_lag as f64 + 1.0));
        lrv += 2.0 * w * g_l;
    }
    let nw_se = (lrv.max(0.0) / n as f64).sqrt();
    let nw_t = if nw_se > 1e-12 { mean / nw_se } else { t_stat };
    (mean, t_stat, nw_t)
}

fn compute_market_returns_by_ts(bars_by_sym: &BTreeMap<String, Vec<Bar>>) -> HashMap<i64, f64> {
    let mut sums: HashMap<i64, (f64, usize)> = HashMap::new();
    for bars in bars_by_sym.values() {
        for w in bars.windows(2) {
            if w[0].close > 1e-12 && w[1].close.is_finite() {
                let r = (w[1].close - w[0].close) / w[0].close;
                let entry = sums.entry(w[1].ts_ns).or_insert((0.0, 0));
                entry.0 += r;
                entry.1 += 1;
            }
        }
    }
    sums.into_iter()
        .map(|(ts, (s, c))| (ts, s / c.max(1) as f64))
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn build_factor_panel_for_preset(
    symbols: &[String],
    bars_by_sym: &BTreeMap<String, Vec<Bar>>,
    aligned_ts: &[i64],
    preset: FactorPreset,
    lookback: usize,
    mkt_ret_by_ts: &HashMap<i64, f64>,
    fundamentals: &[quantlab_core::EquityFundamentalRecord],
    earnings: &[quantlab_core::EarningsEvent],
) -> BTreeMap<String, Vec<f64>> {
    let t_len = aligned_ts.len();
    let mut panel: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for sym in symbols {
        let bars = &bars_by_sym[sym];
        let raw_f = compute_factor_series(
            sym,
            bars,
            preset,
            lookback,
            mkt_ret_by_ts,
            fundamentals,
            earnings,
        );
        let fmap: HashMap<i64, f64> = bars
            .iter()
            .enumerate()
            .map(|(i, b)| (b.ts_ns, raw_f[i]))
            .collect();
        let fv: Vec<f64> = aligned_ts
            .iter()
            .map(|&ts| fmap.get(&ts).copied().unwrap_or(f64::NAN))
            .collect();
        panel.insert(sym.clone(), fv);
    }
    // Cross-sectional z-score per factor before composite blending
    for t in 0..t_len {
        let valid: Vec<f64> = symbols
            .iter()
            .map(|s| panel[s][t])
            .filter(|x| x.is_finite())
            .collect();
        if valid.len() >= 2 {
            let m = sample_mean(&valid);
            let sd = sample_std_n1(&valid);
            if sd > 1e-12 {
                for s in symbols {
                    let v = &mut panel.get_mut(s).unwrap()[t];
                    if v.is_finite() {
                        *v = (*v - m) / sd;
                    }
                }
            }
        }
    }
    panel
}

fn quick_mean_rank_ic(
    symbols: &[String],
    panel: &BTreeMap<String, Vec<f64>>,
    price_panel: &BTreeMap<String, Vec<f64>>,
    t_len: usize,
    horizon: usize,
) -> (f64, f64) {
    let mut ics = Vec::new();
    for t in 0..t_len.saturating_sub(horizon) {
        let mut fv = Vec::new();
        let mut rv = Vec::new();
        for s in symbols {
            let f = panel[s][t];
            let p0 = price_panel[s][t];
            let p1 = price_panel[s][t + horizon];
            if f.is_finite() && p0.is_finite() && p1.is_finite() && p0 > 0.0 {
                fv.push(f);
                rv.push((p1 - p0) / p0);
            }
        }
        if fv.len() >= 3 {
            ics.push(spearman_rank_corr(&fv, &rv));
        }
    }
    let m = sample_mean(&ics);
    let sd = sample_std_n1(&ics);
    let ir = if sd > 1e-12 { m / sd } else { 0.0 };
    (m, ir)
}

/// Computes an Alphalens / Barra-style cross-sectional factor tearsheet over one multi-symbol
/// dataset or a basket of datasets (without PIT fundamentals).
pub fn run_factor_tearsheet(
    dataset_names: Vec<String>,
    events: &[MarketEvent],
    req: &FactorTearsheetRequest,
) -> Result<FactorTearsheetReport> {
    run_factor_tearsheet_with_pit(dataset_names, events, &[], &[], req)
}

/// Computes a Barra-style neutralized multi-factor cross-sectional tearsheet with PIT
/// fundamentals/earnings, MAD/percentile winsorization, ridge/OLS neutralization, and Fama-MacBeth.
pub fn run_factor_tearsheet_with_pit(
    dataset_names: Vec<String>,
    events: &[MarketEvent],
    fundamentals: &[quantlab_core::EquityFundamentalRecord],
    earnings: &[quantlab_core::EarningsEvent],
    req: &FactorTearsheetRequest,
) -> Result<FactorTearsheetReport> {
    if events.is_empty() {
        return Err(anyhow!("No market events provided for factor tearsheet"));
    }
    let quantiles = req.quantiles.clamp(3, 10);
    let lookback = req.lookback.max(2);
    let direction = if req.direction < 0.0 { -1.0 } else { 1.0 };
    let mut periods: Vec<usize> = req.periods.iter().copied().filter(|&p| p >= 1).collect();
    if periods.is_empty() {
        periods = default_factor_periods();
    }
    periods.sort_unstable();
    periods.dedup();

    let bars_by_sym = extract_bars_by_symbol(events);
    let symbols: Vec<String> = bars_by_sym.keys().cloned().collect();
    if symbols.len() < quantiles {
        return Err(anyhow!(
            "Need at least {quantiles} distinct symbols for {quantiles}-quantile factor analysis, got {}",
            symbols.len()
        ));
    }
    let mkt_ret_by_ts = compute_market_returns_by_ts(&bars_by_sym);

    let mut ts_counts: BTreeMap<i64, usize> = BTreeMap::new();
    let mut price_maps: BTreeMap<String, HashMap<i64, f64>> = BTreeMap::new();
    for sym in &symbols {
        let bars = &bars_by_sym[sym];
        let mut pmap = HashMap::with_capacity(bars.len());
        for b in bars {
            *ts_counts.entry(b.ts_ns).or_insert(0) += 1;
            pmap.insert(b.ts_ns, b.close);
        }
        price_maps.insert(sym.clone(), pmap);
    }

    let min_cov = quantiles.max(3);
    let aligned_ts: Vec<i64> = ts_counts
        .into_iter()
        .filter_map(|(ts, c)| if c >= min_cov { Some(ts) } else { None })
        .collect();
    if aligned_ts.len() < 4 {
        return Err(anyhow!(
            "Need at least 4 aligned timestamps with >= {min_cov} symbols, got {}",
            aligned_ts.len()
        ));
    }

    let t_len = aligned_ts.len();
    let mut price_panel: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for sym in &symbols {
        let pm = &price_maps[sym];
        price_panel.insert(
            sym.clone(),
            aligned_ts
                .iter()
                .map(|&ts| pm.get(&ts).copied().unwrap_or(f64::NAN))
                .collect(),
        );
    }

    let mut factor_weights: BTreeMap<String, f64> = BTreeMap::new();
    let (factor_label, mut factor_panel) = if let Some(ref comp) = req.composite {
        if comp.factors.is_empty() {
            return Err(anyhow!("Composite factor spec requires at least 1 factor"));
        }
        let mut panels = Vec::with_capacity(comp.factors.len());
        for &fp in &comp.factors {
            panels.push((
                fp,
                build_factor_panel_for_preset(
                    &symbols,
                    &bars_by_sym,
                    &aligned_ts,
                    fp,
                    lookback,
                    &mkt_ret_by_ts,
                    fundamentals,
                    earnings,
                ),
            ));
        }
        let k = panels.len();
        let h_ref = periods[0].min(t_len.saturating_sub(1)).max(1);
        let raw_weights: Vec<f64> = match comp.weight_mode {
            CompositeWeightMode::EqualWeight | CompositeWeightMode::RankAverage => {
                vec![1.0 / k as f64; k]
            }
            CompositeWeightMode::Custom => {
                let mut ws: Vec<f64> = (0..k)
                    .map(|i| comp.custom_weights.get(i).copied().unwrap_or(1.0))
                    .collect();
                let s: f64 = ws.iter().map(|w| w.abs()).sum();
                if s > 1e-12 {
                    for w in &mut ws {
                        *w /= s;
                    }
                }
                ws
            }
            CompositeWeightMode::IcWeighted => {
                let ics: Vec<f64> = panels
                    .iter()
                    .map(|(_, p)| quick_mean_rank_ic(&symbols, p, &price_panel, t_len, h_ref).0)
                    .collect();
                let s: f64 = ics.iter().map(|v| v.abs()).sum();
                if s > 1e-12 {
                    ics.into_iter().map(|v| v / s).collect()
                } else {
                    vec![1.0 / k as f64; k]
                }
            }
            CompositeWeightMode::IcIrWeighted => {
                let irs: Vec<f64> = panels
                    .iter()
                    .map(|(_, p)| quick_mean_rank_ic(&symbols, p, &price_panel, t_len, h_ref).1)
                    .collect();
                let s: f64 = irs.iter().map(|v| v.abs()).sum();
                if s > 1e-12 {
                    irs.into_iter().map(|v| v / s).collect()
                } else {
                    vec![1.0 / k as f64; k]
                }
            }
        };
        for (i, (fp, _)) in panels.iter().enumerate() {
            factor_weights.insert(fp.as_str().to_string(), raw_weights[i]);
        }

        let mut blended: BTreeMap<String, Vec<f64>> = symbols
            .iter()
            .map(|s| (s.clone(), vec![f64::NAN; t_len]))
            .collect();
        for t in 0..t_len {
            let mut per_sym_ranks: Vec<Vec<f64>> = Vec::with_capacity(k);
            if comp.weight_mode == CompositeWeightMode::RankAverage {
                for (_, p) in &panels {
                    let col: Vec<f64> = symbols
                        .iter()
                        .map(|s| if p[s][t].is_finite() { p[s][t] } else { 0.0 })
                        .collect();
                    per_sym_ranks.push(average_ranks(&col));
                }
            }
            for (si, sym) in symbols.iter().enumerate() {
                let mut acc = 0.0;
                let mut w_sum = 0.0;
                for (fi, (_, p)) in panels.iter().enumerate() {
                    let val = if comp.weight_mode == CompositeWeightMode::RankAverage {
                        per_sym_ranks[fi][si]
                    } else {
                        p[sym][t]
                    };
                    if val.is_finite() {
                        acc += raw_weights[fi] * val;
                        w_sum += raw_weights[fi].abs();
                    }
                }
                if w_sum > 1e-12 {
                    blended.get_mut(sym).unwrap()[t] = (acc / w_sum) * direction;
                }
            }
        }
        let label = format!(
            "composite({})",
            comp.factors
                .iter()
                .map(|f| f.as_str())
                .collect::<Vec<_>>()
                .join("+")
        );
        (label, blended)
    } else {
        factor_weights.insert(req.factor.as_str().to_string(), direction);
        let mut single_panel: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        for sym in &symbols {
            let bars = &bars_by_sym[sym];
            let raw_f = compute_factor_series(
                sym,
                bars,
                req.factor,
                lookback,
                &mkt_ret_by_ts,
                fundamentals,
                earnings,
            );
            let fmap: HashMap<i64, f64> = bars
                .iter()
                .enumerate()
                .map(|(i, b)| (b.ts_ns, raw_f[i] * direction))
                .collect();
            single_panel.insert(
                sym.clone(),
                aligned_ts
                    .iter()
                    .map(|&ts| fmap.get(&ts).copied().unwrap_or(f64::NAN))
                    .collect(),
            );
        }
        (req.factor.as_str().to_string(), single_panel)
    };

    // Winsorize cross-sectionally
    if req.winsorize != WinsorizeMode::None {
        for t in 0..t_len {
            let mut col: Vec<f64> = symbols.iter().map(|s| factor_panel[s][t]).collect();
            winsorize_cross_section(&mut col, req.winsorize);
            for (i, s) in symbols.iter().enumerate() {
                factor_panel.get_mut(s).unwrap()[t] = col[i];
            }
        }
    }

    // Optional rolling beta panel for neutralization
    let beta_panel: Option<BTreeMap<String, Vec<f64>>> = if req.neutralize_beta {
        let mut bp = BTreeMap::new();
        for sym in &symbols {
            let bars = &bars_by_sym[sym];
            let lb_s = compute_factor_series(
                sym,
                bars,
                FactorPreset::LowBeta,
                lookback,
                &mkt_ret_by_ts,
                fundamentals,
                earnings,
            );
            let bmap: HashMap<i64, f64> = bars
                .iter()
                .enumerate()
                .map(|(i, b)| (b.ts_ns, -lb_s[i]))
                .collect();
            bp.insert(
                sym.clone(),
                aligned_ts
                    .iter()
                    .map(|&ts| bmap.get(&ts).copied().unwrap_or(1.0))
                    .collect(),
            );
        }
        Some(bp)
    } else {
        None
    };

    // Cross-sectional OLS/ridge neutralization against GICS sector dummies, ln(market_cap), and beta
    let neutralized = req.neutralize_sector || req.neutralize_log_mcap || req.neutralize_beta;
    if neutralized {
        for t in 0..t_len {
            let ts = aligned_ts[t];
            let active_syms: Vec<&String> = symbols
                .iter()
                .filter(|s| factor_panel[*s][t].is_finite())
                .collect();
            if active_syms.len() < 4 {
                continue;
            }
            let mut sector_list: Vec<String> = Vec::new();
            if req.neutralize_sector {
                let mut set = std::collections::BTreeSet::new();
                for s in &active_syms {
                    let sec = quantlab_core::latest_pit_fundamental(fundamentals, s, ts)
                        .map(|r| r.sector.as_str().to_string())
                        .unwrap_or_else(|| "unknown".into());
                    set.insert(sec);
                }
                sector_list = set.into_iter().collect();
            }
            let mut design: Vec<Vec<f64>> = Vec::with_capacity(active_syms.len());
            let f_vals: Vec<f64> = active_syms.iter().map(|s| factor_panel[*s][t]).collect();
            for s in &active_syms {
                let mut row = Vec::new();
                row.push(1.0); // intercept
                if req.neutralize_sector && sector_list.len() > 1 {
                    let sec = quantlab_core::latest_pit_fundamental(fundamentals, s, ts)
                        .map(|r| r.sector.as_str().to_string())
                        .unwrap_or_else(|| "unknown".into());
                    for label in sector_list.iter().skip(1) {
                        row.push(if &sec == label { 1.0 } else { 0.0 });
                    }
                }
                if req.neutralize_log_mcap {
                    let mc = quantlab_core::latest_pit_fundamental(fundamentals, s, ts)
                        .and_then(|r| r.market_cap)
                        .filter(|&m| m > 0.0)
                        .unwrap_or(1.0);
                    row.push(mc.ln());
                }
                if let Some(ref bp) = beta_panel {
                    let bv = bp[*s][t];
                    row.push(if bv.is_finite() { bv } else { 1.0 });
                }
                design.push(row);
            }
            let resid = neutralize_cross_section_ols(&f_vals, &design, req.neutralize_ridge_lambda);
            for (i, s) in active_syms.iter().enumerate() {
                factor_panel.get_mut(*s).unwrap()[t] = resid[i];
            }
        }
    }

    if req.zscore_normalize {
        for t in 0..t_len {
            let valid: Vec<f64> = symbols
                .iter()
                .map(|s| factor_panel[s][t])
                .filter(|x| x.is_finite())
                .collect();
            if valid.len() >= 2 {
                let m = sample_mean(&valid);
                let sd = sample_std_n1(&valid);
                if sd > 1e-12 {
                    for s in &symbols {
                        let v = &mut factor_panel.get_mut(s).unwrap()[t];
                        if v.is_finite() {
                            *v = (*v - m) / sd;
                        }
                    }
                }
            }
        }
    }

    // Factor lag-1 rank autocorrelation across cross-sections.
    let mut autocorrs = Vec::new();
    for t in 1..t_len {
        let mut prev_f = Vec::new();
        let mut cur_f = Vec::new();
        for s in &symbols {
            let a = factor_panel[s][t - 1];
            let b = factor_panel[s][t];
            if a.is_finite() && b.is_finite() {
                prev_f.push(a);
                cur_f.push(b);
            }
        }
        if prev_f.len() >= min_cov {
            autocorrs.push(spearman_rank_corr(&prev_f, &cur_f));
        }
    }

    let mut by_period = BTreeMap::new();
    for h in &periods {
        let h_val = *h;
        if t_len <= h_val {
            continue;
        }
        let mut pearson_ics = Vec::new();
        let mut rank_ics = Vec::new();
        let mut rank_ic_pts = Vec::new();
        let mut fm_slopes = Vec::new();
        let mut q_ret_buckets: Vec<Vec<f64>> = vec![Vec::new(); quantiles];
        let mut q_cum_state = vec![1.0_f64; quantiles];
        let mut q_cum_curves: Vec<Vec<(i64, f64)>> = vec![Vec::new(); quantiles];
        let mut ls_rets = Vec::new();
        let mut ls_cum_state = 1.0_f64;
        let mut ls_cum = Vec::new();
        let mut turnovers = Vec::new();
        let mut prev_top: Option<std::collections::HashSet<String>> = None;
        let mut prev_bot: Option<std::collections::HashSet<String>> = None;

        for t in 0..(t_len - h_val) {
            let mut f_vals = Vec::new();
            let mut r_vals = Vec::new();
            let mut sym_list = Vec::new();
            for s in &symbols {
                let fv = factor_panel[s][t];
                let p0 = price_panel[s][t];
                let p1 = price_panel[s][t + h_val];
                if fv.is_finite() && p0.is_finite() && p1.is_finite() && p0 > 0.0 {
                    f_vals.push(fv);
                    r_vals.push((p1 - p0) / p0);
                    sym_list.push(s.as_str());
                }
            }
            if f_vals.len() < min_cov {
                continue;
            }
            let ts = aligned_ts[t];
            pearson_ics.push(pearson_corr(&f_vals, &r_vals));
            let ric = spearman_rank_corr(&f_vals, &r_vals);
            rank_ics.push(ric);
            rank_ic_pts.push((ts, ric));

            // Fama-MacBeth slope: OLS beta of forward return r_{t+h} on factor exposure f_t
            let mf = sample_mean(&f_vals);
            let mr = sample_mean(&r_vals);
            let vf: f64 = f_vals.iter().map(|x| (x - mf).powi(2)).sum();
            if vf > 1e-12 {
                let cov_fr: f64 = f_vals
                    .iter()
                    .zip(&r_vals)
                    .map(|(f, r)| (f - mf) * (r - mr))
                    .sum();
                fm_slopes.push(cov_fr / vf);
            }

            let mut order: Vec<usize> = (0..f_vals.len()).collect();
            order.sort_by(|&a, &b| {
                f_vals[a]
                    .partial_cmp(&f_vals[b])
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            let n_obs = order.len();
            let mut bucket_means = Vec::with_capacity(quantiles);
            let mut top_set = std::collections::HashSet::new();
            let mut bot_set = std::collections::HashSet::new();

            for q in 0..quantiles {
                let lo = (q * n_obs) / quantiles;
                let hi = ((q + 1) * n_obs) / quantiles;
                let slice = if hi > lo {
                    &order[lo..hi]
                } else {
                    &order[lo.min(n_obs - 1)..=lo.min(n_obs - 1)]
                };
                let m_ret = sample_mean(&slice.iter().map(|&idx| r_vals[idx]).collect::<Vec<_>>());
                q_ret_buckets[q].push(m_ret);
                q_cum_state[q] *= 1.0 + m_ret;
                q_cum_curves[q].push((ts, q_cum_state[q]));
                bucket_means.push(m_ret);
                if q == 0 {
                    bot_set = slice.iter().map(|&idx| sym_list[idx].to_string()).collect();
                }
                if q == quantiles - 1 {
                    top_set = slice.iter().map(|&idx| sym_list[idx].to_string()).collect();
                }
            }

            let ls_r = bucket_means[quantiles - 1] - bucket_means[0];
            ls_rets.push(ls_r);
            ls_cum_state *= 1.0 + ls_r;
            ls_cum.push((ts, ls_cum_state));

            if t % h_val == 0 {
                if let (Some(ptop), Some(pbot)) = (&prev_top, &prev_bot) {
                    let top_inter = top_set.intersection(ptop).count() as f64;
                    let bot_inter = bot_set.intersection(pbot).count() as f64;
                    let top_to = 1.0 - top_inter / (top_set.len().max(1) as f64);
                    let bot_to = 1.0 - bot_inter / (bot_set.len().max(1) as f64);
                    turnovers.push(0.5 * (top_to + bot_to));
                }
                prev_top = Some(top_set);
                prev_bot = Some(bot_set);
            }
        }

        let mean_ric = sample_mean(&rank_ics);
        let std_ric = sample_std_n1(&rank_ics);
        let ic_ir = if std_ric > 1e-12 {
            mean_ric / std_ric
        } else {
            0.0
        };
        let t_stat = if rank_ics.len() > 1 {
            ic_ir * (rank_ics.len() as f64).sqrt()
        } else {
            0.0
        };
        let hit_rate = if rank_ics.is_empty() {
            0.0
        } else {
            100.0 * (rank_ics.iter().filter(|&&x| x > 0.0).count() as f64) / (rank_ics.len() as f64)
        };
        let mean_to = sample_mean(&turnovers);
        let (fm_mean, fm_t, fm_nw_t) = compute_fama_macbeth(&fm_slopes, h_val.clamp(1, 10));

        let roll_win = (rank_ic_pts.len() / 8).clamp(5, 20);
        let mut rolling_rank_ic = Vec::with_capacity(rank_ic_pts.len());
        let mut sum_win = 0.0;
        for i in 0..rank_ic_pts.len() {
            sum_win += rank_ic_pts[i].1;
            if i >= roll_win {
                sum_win -= rank_ic_pts[i - roll_win].1;
            }
            let denom = (i + 1).min(roll_win) as f64;
            rolling_rank_ic.push((rank_ic_pts[i].0, sum_win / denom));
        }

        by_period.insert(
            h_val,
            PeriodICStats {
                period: h_val,
                mean_pearson_ic: sample_mean(&pearson_ics),
                mean_rank_ic: mean_ric,
                ic_std: std_ric,
                ic_ir,
                t_stat,
                hit_rate_pct: hit_rate,
                rank_ic_series: downsample_slice(&rank_ic_pts, 400),
                rolling_rank_ic: downsample_slice(&rolling_rank_ic, 400),
                quantile_mean_returns: q_ret_buckets.iter().map(|b| sample_mean(b)).collect(),
                quantile_cumulative: q_cum_curves
                    .into_iter()
                    .map(|c| downsample_slice(&c, 400))
                    .collect(),
                long_short_mean_return: sample_mean(&ls_rets),
                long_short_cumulative: downsample_slice(&ls_cum, 400),
                mean_turnover: mean_to,
                mean_turnover_pct: mean_to * 100.0,
                fama_macbeth_mean_premium: fm_mean,
                fama_macbeth_t_stat: fm_t,
                fama_macbeth_newey_west_t_stat: fm_nw_t,
            },
        );
    }

    if by_period.is_empty() {
        return Err(anyhow!(
            "Not enough aligned timestamps ({t_len}) for requested forward horizons {periods:?}"
        ));
    }

    Ok(FactorTearsheetReport {
        factor: factor_label,
        lookback,
        direction,
        zscore_normalize: req.zscore_normalize,
        dataset_names,
        symbols,
        periods,
        quantiles,
        observations: t_len,
        factor_autocorr_lag1: sample_mean(&autocorrs),
        neutralized,
        factor_weights,
        by_period,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn average_tie_ranks_and_spearman_match_python_factors_parity() {
        let ranks = average_ranks(&[10.0, 20.0, 20.0, 40.0]);
        assert_eq!(ranks, vec![1.0, 2.5, 2.5, 4.0]);
        let rho = spearman_rank_corr(&[1.0, 2.0, 3.0, 4.0, 5.0], &[10.0, 30.0, 50.0, 70.0, 90.0]);
        assert!((rho - 1.0).abs() < 1e-12);
        let rho_inv = spearman_rank_corr(&[1.0, 2.0, 3.0, 4.0, 5.0], &[9.0, 7.0, 5.0, 3.0, 1.0]);
        assert!((rho_inv + 1.0).abs() < 1e-12);
    }

    #[test]
    fn factor_tearsheet_detects_monotonic_momentum_signal_across_symbols() {
        let mut events = Vec::new();
        let drifts = [
            ("S1", -0.008),
            ("S2", -0.004),
            ("S3", 0.000),
            ("S4", 0.004),
            ("S5", 0.008),
            ("S6", 0.012),
        ];
        for t in 0..80_i64 {
            let ts = (t + 1) * 86_400_000_000_000;
            for &(sym, drift) in &drifts {
                let px = 100.0_f64 * (1.0_f64 + drift).powi(t as i32);
                events.push(MarketEvent::Bar(Bar {
                    symbol: sym.into(),
                    ts_ns: ts,
                    open: px,
                    high: px * 1.005,
                    low: px * 0.995,
                    close: px,
                    volume: 1000.0 + t as f64 * 10.0,
                }));
            }
        }
        let rep = run_factor_tearsheet(
            vec!["synth-panel".into()],
            &events,
            &FactorTearsheetRequest {
                dataset: Some("synth-panel".into()),
                datasets: Vec::new(),
                factor: FactorPreset::MomentumRoc,
                lookback: 5,
                direction: 1.0,
                zscore_normalize: true,
                periods: vec![1, 5],
                quantiles: 3,
                composite: None,
                winsorize: WinsorizeMode::None,
                neutralize_sector: false,
                neutralize_log_mcap: false,
                neutralize_beta: false,
                neutralize_ridge_lambda: 1e-4,
            },
        )
        .unwrap();
        assert_eq!(rep.symbols.len(), 6);
        assert_eq!(rep.quantiles, 3);
        let p1 = &rep.by_period[&1];
        assert!(
            p1.mean_rank_ic > 0.95,
            "expected near +1.0 rank IC on monotonic momentum panel, got {}",
            p1.mean_rank_ic
        );
        assert!(p1.long_short_mean_return > 0.0);
        assert!(p1.quantile_mean_returns[2] > p1.quantile_mean_returns[0]);
        assert!(p1.hit_rate_pct > 99.0);
        assert!(p1.fama_macbeth_mean_premium > 0.0);
    }

    #[test]
    fn barra_winsorize_ols_neutralization_and_composite_work_accurately() {
        let mut vals = vec![1.0, 2.0, 2.5, 3.0, 100.0];
        winsorize_cross_section(&mut vals, WinsorizeMode::Mad { k: 3.0 });
        assert!(
            vals[4] < 20.0,
            "MAD winsorization must clip extreme outlier"
        );

        let (fm_m, fm_t, fm_nw) =
            compute_fama_macbeth(&[0.01, 0.012, 0.009, 0.011, 0.013, 0.008], 2);
        assert!(fm_m > 0.009);
        assert!(fm_t > 5.0);
        assert!(fm_nw > 5.0);

        // Residual must be orthogonal to intercept and sector/size exposure
        let f = vec![2.0, 4.0, 6.0, 8.0, 10.0, 12.0];
        let x: Vec<Vec<f64>> = vec![
            vec![1.0, 0.0, 1.0],
            vec![1.0, 0.0, 2.0],
            vec![1.0, 0.0, 3.0],
            vec![1.0, 1.0, 1.0],
            vec![1.0, 1.0, 2.0],
            vec![1.0, 1.0, 3.0],
        ];
        let resid = neutralize_cross_section_ols(&f, &x, 1e-8);
        let dot_intercept: f64 = resid.iter().sum();
        assert!(dot_intercept.abs() < 1e-5);
        let dot_sector: f64 = resid.iter().zip(&x).map(|(r, row)| r * row[1]).sum();
        assert!(dot_sector.abs() < 1e-5);
        let dot_size: f64 = resid.iter().zip(&x).map(|(r, row)| r * row[2]).sum();
        assert!(dot_size.abs() < 1e-5);

        // Composite factor with PEAD & ValueEarningsYield PIT records (interleaved across sectors)
        let mut events = Vec::new();
        let mut funds = Vec::new();
        let mut earns = Vec::new();
        let syms = [
            ("A", 10.0, 15.0),
            ("B", 20.0, 8.0),
            ("C", 30.0, -5.0),
            ("D", 40.0, -12.0),
            ("E", 50.0, -20.0),
            ("F", 60.0, -30.0),
        ];
        for (idx, &(s, pe, surp)) in syms.iter().enumerate() {
            funds.push(quantlab_core::EquityFundamentalRecord {
                symbol: s.into(),
                report_period: "2026Q1".into(),
                filing_ts_ns: 0,
                market_cap: Some(1e10 * (idx as f64 + 1.0)),
                sector: if idx % 2 == 0 {
                    quantlab_core::GicsSector::InformationTechnology
                } else {
                    quantlab_core::GicsSector::Financials
                },
                pe_ratio: Some(pe),
                ..Default::default()
            });
            earns.push(quantlab_core::EarningsEvent {
                symbol: s.into(),
                announce_ts_ns: 0,
                surprise_pct: Some(surp),
                ..Default::default()
            });
            let drift = 0.008 - idx as f64 * 0.003;
            for t in 0..30i64 {
                let px = 100.0 * (1.0 + drift).powi(t as i32);
                events.push(MarketEvent::Bar(Bar {
                    symbol: s.into(),
                    ts_ns: (t + 1) * 86_400_000_000_000,
                    open: px,
                    high: px * 1.01,
                    low: px * 0.99,
                    close: px,
                    volume: 1000.0,
                }));
            }
        }
        let rep = run_factor_tearsheet_with_pit(
            vec!["pit-panel".into()],
            &events,
            &funds,
            &earns,
            &FactorTearsheetRequest {
                dataset: Some("pit-panel".into()),
                datasets: Vec::new(),
                factor: FactorPreset::ValueEarningsYield,
                lookback: 5,
                direction: 1.0,
                zscore_normalize: true,
                periods: vec![1],
                quantiles: 3,
                composite: Some(CompositeFactorSpec {
                    factors: vec![
                        FactorPreset::ValueEarningsYield,
                        FactorPreset::EarningsSurprisePead,
                    ],
                    weight_mode: CompositeWeightMode::EqualWeight,
                    custom_weights: Vec::new(),
                }),
                winsorize: WinsorizeMode::Percentile { lo: 0.05, hi: 0.95 },
                neutralize_sector: true,
                neutralize_log_mcap: false,
                neutralize_beta: false,
                neutralize_ridge_lambda: 1e-4,
            },
        )
        .unwrap();
        assert!(rep.neutralized);
        assert!(rep.factor.starts_with("composite("));
        assert_eq!(rep.factor_weights.len(), 2);
        assert!(rep.by_period[&1].mean_rank_ic > 0.5);
    }
}
