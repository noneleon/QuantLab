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
            MarketEvent::OrderBook(_) => {}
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
