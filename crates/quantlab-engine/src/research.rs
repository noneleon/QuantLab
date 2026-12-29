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
        }
    }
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

fn compute_factor_series(bars: &[Bar], factor: FactorPreset, lookback: usize) -> Vec<f64> {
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

/// Computes an Alphalens-style cross-sectional factor tearsheet over one multi-symbol dataset
/// or a basket of datasets.
pub fn run_factor_tearsheet(
    dataset_names: Vec<String>,
    events: &[MarketEvent],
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

    // Build per-symbol factor and close maps indexed by timestamp, then align on common timestamps.
    let mut ts_counts: BTreeMap<i64, usize> = BTreeMap::new();
    let mut factor_maps: BTreeMap<String, HashMap<i64, f64>> = BTreeMap::new();
    let mut price_maps: BTreeMap<String, HashMap<i64, f64>> = BTreeMap::new();

    for sym in &symbols {
        let bars = &bars_by_sym[sym];
        let raw_f = compute_factor_series(bars, req.factor, lookback);
        let mut fmap = HashMap::with_capacity(bars.len());
        let mut pmap = HashMap::with_capacity(bars.len());
        for (i, b) in bars.iter().enumerate() {
            *ts_counts.entry(b.ts_ns).or_insert(0) += 1;
            let fv = raw_f[i] * direction;
            fmap.insert(b.ts_ns, fv);
            pmap.insert(b.ts_ns, b.close);
        }
        factor_maps.insert(sym.clone(), fmap);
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
    let mut factor_panel: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    let mut price_panel: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for sym in &symbols {
        let fm = &factor_maps[sym];
        let pm = &price_maps[sym];
        let mut fv = Vec::with_capacity(t_len);
        let mut pv = Vec::with_capacity(t_len);
        for &ts in &aligned_ts {
            fv.push(fm.get(&ts).copied().unwrap_or(f64::NAN));
            pv.push(pm.get(&ts).copied().unwrap_or(f64::NAN));
        }
        factor_panel.insert(sym.clone(), fv);
        price_panel.insert(sym.clone(), pv);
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
            },
        );
    }

    if by_period.is_empty() {
        return Err(anyhow!(
            "Not enough aligned timestamps ({t_len}) for requested forward horizons {periods:?}"
        ));
    }

    Ok(FactorTearsheetReport {
        factor: req.factor.as_str().to_string(),
        lookback,
        direction,
        zscore_normalize: req.zscore_normalize,
        dataset_names,
        symbols,
        periods,
        quantiles,
        observations: t_len,
        factor_autocorr_lag1: sample_mean(&autocorrs),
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
    }
}
