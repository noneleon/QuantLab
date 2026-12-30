use anyhow::{bail, Result};
use quantlab_core::{
    BrokeragePreset, ExecutionConfig, MarketEvent, MicrostructureRegistry, RiskConfig, Tick,
};
use quantlab_data::DataCatalog;
use quantlab_runtime::StrategyProjectStore;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use crate::backtest::{run_backtest, BacktestRequest};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HftAnalyzeRequest {
    pub dataset: String,
    #[serde(default)]
    pub symbol: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HftSignalAlphaRow {
    pub signal_name: String,
    pub ic_1_tick: f64,
    pub ic_5_tick: f64,
    pub ic_20_tick: f64,
    pub ic_100_tick: f64,
    pub hit_rate_5_tick_pct: f64,
    pub top_quantile_edge_5_tick_bps: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HftSeriesPoint {
    pub ts_ns: i64,
    pub mid_price: f64,
    pub microprice: f64,
    pub microprice_div_bps: f64,
    pub spread_bps: f64,
    pub obi_l1: f64,
    pub ofi_zscore: f64,
    pub tfi: f64,
    pub vpin: f64,
    pub tick_rate_hz: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MakerMarkoutPoint {
    pub horizon_secs: f64,
    pub avg_bid_markout_bps: f64,
    pub avg_ask_markout_bps: f64,
    pub avg_combined_markout_bps: f64,
    pub sample_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HftMicrostructureReport {
    pub dataset: String,
    pub symbol: String,
    pub tick_count: usize,
    pub duration_secs: f64,
    pub avg_spread_bps: f64,
    pub p95_spread_bps: f64,
    pub avg_microprice_div_abs_bps: f64,
    pub avg_vpin: f64,
    pub max_vpin: f64,
    pub toxic_flow_pct: f64,
    pub avg_tick_rate_hz: f64,
    pub peak_tick_rate_hz: f64,
    pub avg_realized_vol_bps: f64,
    pub avg_kyle_lambda: f64,
    #[serde(default)]
    pub maker_markout_1s_bps: f64,
    #[serde(default)]
    pub maker_markout_5s_bps: f64,
    #[serde(default)]
    pub maker_markout_30s_bps: f64,
    #[serde(default)]
    pub maker_markout_curve: Vec<MakerMarkoutPoint>,
    pub elapsed_ms: u64,
    pub signal_alpha: Vec<HftSignalAlphaRow>,
    pub series: Vec<HftSeriesPoint>,
}

fn default_hft_latencies_us() -> Vec<u64> {
    vec![0, 25, 100, 500, 2_000, 10_000]
}

fn default_hft_execution_config() -> ExecutionConfig {
    ExecutionConfig {
        brokerage_preset: BrokeragePreset::HftMakerRebate,
        queue_position_model: true,
        ..ExecutionConfig::default()
    }
    .normalized()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HftLatencySweepRequest {
    pub project_id: String,
    pub dataset: String,
    #[serde(default = "default_hft_latencies_us")]
    pub latencies_us: Vec<u64>,
    #[serde(default)]
    pub parameters: HashMap<String, Value>,
    #[serde(default = "default_hft_execution_config")]
    pub execution: ExecutionConfig,
    #[serde(default)]
    pub risk: Option<RiskConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HftLatencyTrial {
    pub latency_us: u64,
    pub net_profit: f64,
    pub total_return_pct: f64,
    pub sharpe_ratio: f64,
    pub max_drawdown_pct: f64,
    pub total_trades: usize,
    pub maker_fills: usize,
    pub taker_fills: usize,
    pub maker_ratio_pct: f64,
    pub total_fees: f64,
    pub order_to_trade_ratio: f64,
    pub engine_p50_us: f64,
    pub engine_p99_us: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HftLatencySweepResult {
    pub project_id: String,
    pub project_name: String,
    pub dataset: String,
    pub elapsed_ms: u64,
    pub alpha_half_life_us: Option<f64>,
    pub trials: Vec<HftLatencyTrial>,
}

/// Runs native $O(N)$ Rust market microstructure profiling and multi-horizon predictive IC evaluation.
pub fn analyze_hft_microstructure(
    req: &HftAnalyzeRequest,
    catalog: &DataCatalog,
) -> Result<HftMicrostructureReport> {
    let t0 = Instant::now();
    let (_, events) = catalog.load_events(&req.dataset)?;
    if events.is_empty() {
        bail!("Dataset '{}' contains 0 events", req.dataset);
    }

    let target_symbol = req
        .symbol
        .as_ref()
        .map(|s| s.trim().to_uppercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| events[0].symbol().to_uppercase());

    let mut target_events = Vec::with_capacity(events.len());
    for ev in events {
        match ev {
            MarketEvent::Tick(t) => {
                if t.symbol.eq_ignore_ascii_case(&target_symbol) {
                    target_events.push(MarketEvent::Tick(t));
                }
            }
            MarketEvent::Bar(b) => {
                if b.symbol.eq_ignore_ascii_case(&target_symbol) {
                    let mid = b.close.max(0.0001);
                    let half_s = ((b.high - b.low).max(mid * 0.0002)) * 0.15;
                    let dir = if b.close >= b.open { 1.0 } else { -1.0 };
                    let base_q = (b.volume.max(10.0)).sqrt();
                    target_events.push(MarketEvent::Tick(Tick {
                        symbol: b.symbol,
                        ts_ns: b.ts_ns,
                        price: if dir > 0.0 {
                            mid + half_s
                        } else {
                            mid - half_s
                        },
                        size: (b.volume * 0.05).max(1.0),
                        bid: (mid - half_s).max(0.0001),
                        ask: mid + half_s,
                        bid_size: base_q * if dir > 0.0 { 1.35 } else { 0.75 },
                        ask_size: base_q * if dir < 0.0 { 1.35 } else { 0.75 },
                    }));
                }
            }
            MarketEvent::OrderBook(ob) => {
                if ob.symbol.eq_ignore_ascii_case(&target_symbol)
                    && (!ob.bids.is_empty() || !ob.asks.is_empty())
                {
                    target_events.push(MarketEvent::OrderBook(ob));
                }
            }
            MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => {}
        }
    }

    if target_events.len() < 5 {
        bail!(
            "Dataset '{}' has fewer than 5 events for symbol '{}'",
            req.dataset,
            target_symbol
        );
    }

    let n = target_events.len();
    let mut reg = MicrostructureRegistry::new();

    let mut mids = Vec::with_capacity(n);
    let mut mid_ts = Vec::with_capacity(n);
    let mut sig_micro_div = Vec::with_capacity(n);
    let mut sig_obi = Vec::with_capacity(n);
    let mut sig_ofi_z = Vec::with_capacity(n);
    let mut sig_tfi = Vec::with_capacity(n);
    let mut spreads = Vec::with_capacity(n);

    let mut sum_spread = 0.0_f64;
    let mut sum_micro_abs = 0.0_f64;
    let mut sum_vpin = 0.0_f64;
    let mut max_vpin = 0.0_f64;
    let mut toxic_ticks = 0usize;
    let mut sum_hz = 0.0_f64;
    let mut peak_hz = 0.0_f64;
    let mut sum_vol = 0.0_f64;
    let mut sum_lambda = 0.0_f64;

    let max_points = 480usize;
    let stride = (n / max_points).max(1);
    let mut series = Vec::with_capacity(max_points + 2);

    for (idx, ev) in target_events.iter().enumerate() {
        let snap = match ev {
            MarketEvent::Tick(tk) => reg.update_tick(tk),
            MarketEvent::OrderBook(ob) => reg.update_orderbook(ob),
            MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => continue,
            MarketEvent::Bar(_) => continue,
        };
        mids.push(snap.mid_price);
        mid_ts.push(snap.ts_ns);
        sig_micro_div.push(snap.microprice_div_bps);
        sig_obi.push(snap.obi_l1);
        sig_ofi_z.push(snap.ofi_zscore);
        sig_tfi.push(snap.tfi);
        spreads.push(snap.spread_bps);

        sum_spread += snap.spread_bps;
        sum_micro_abs += snap.microprice_div_bps.abs();
        sum_vpin += snap.vpin;
        if snap.vpin > max_vpin {
            max_vpin = snap.vpin;
        }
        if snap.vpin >= 0.65 {
            toxic_ticks += 1;
        }
        sum_hz += snap.tick_rate_hz;
        if snap.tick_rate_hz > peak_hz {
            peak_hz = snap.tick_rate_hz;
        }
        sum_vol += snap.realized_vol_bps;
        sum_lambda += snap.kyle_lambda;

        if idx % stride == 0 || idx + 1 == n {
            series.push(HftSeriesPoint {
                ts_ns: snap.ts_ns,
                mid_price: snap.mid_price,
                microprice: snap.microprice,
                microprice_div_bps: snap.microprice_div_bps,
                spread_bps: snap.spread_bps,
                obi_l1: snap.obi_l1,
                ofi_zscore: snap.ofi_zscore,
                tfi: snap.tfi,
                vpin: snap.vpin,
                tick_rate_hz: snap.tick_rate_hz,
            });
        }
    }

    spreads.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let p95_spread_bps = spreads[((n as f64 * 0.95) as usize).min(n - 1)];

    let first_ts = target_events.first().map(MarketEvent::ts_ns).unwrap_or(0);
    let last_ts = target_events.last().map(MarketEvent::ts_ns).unwrap_or(0);
    let duration_secs = ((last_ts - first_ts).max(0) as f64) / 1_000_000_000.0;

    let signal_alpha = vec![
        evaluate_signal_alpha("Stoikov Microprice Divergence", &sig_micro_div, &mids),
        evaluate_signal_alpha("L1 Order Book Imbalance (OBI)", &sig_obi, &mids),
        evaluate_signal_alpha("Cont-Kukanov-Stoikov OFI Z-Score", &sig_ofi_z, &mids),
        evaluate_signal_alpha("Lee-Ready Trade Flow Imbalance (TFI)", &sig_tfi, &mids),
    ];

    let markout_horizons = [1.0_f64, 5.0, 30.0];
    let mut maker_markout_curve = Vec::with_capacity(markout_horizons.len());
    for h_secs in markout_horizons {
        let h_ns = (h_secs * 1_000_000_000.0) as i64;
        let mut bid_sum = 0.0_f64;
        let mut ask_sum = 0.0_f64;
        let mut count = 0usize;
        for (i, &t0_ns) in mid_ts.iter().enumerate() {
            let m0 = mids[i];
            if m0 <= 0.0 {
                continue;
            }
            let target_t = t0_ns.saturating_add(h_ns);
            let j = mid_ts.partition_point(|&t| t < target_t);
            if j >= mids.len() {
                continue;
            }
            let m1 = mids[j];
            let half_sp_bps = spreads.get(i).copied().unwrap_or(0.0) * 0.5;
            // Maker buys at (m0 - half_spread) and sells at (m0 + half_spread); markout vs m1:
            let ret_bps = ((m1 - m0) / m0) * 10_000.0;
            bid_sum += half_sp_bps + ret_bps;
            ask_sum += half_sp_bps - ret_bps;
            count += 1;
        }
        let (avg_bid, avg_ask) = if count > 0 {
            (bid_sum / count as f64, ask_sum / count as f64)
        } else {
            (0.0, 0.0)
        };
        maker_markout_curve.push(MakerMarkoutPoint {
            horizon_secs: h_secs,
            avg_bid_markout_bps: avg_bid,
            avg_ask_markout_bps: avg_ask,
            avg_combined_markout_bps: (avg_bid + avg_ask) * 0.5,
            sample_count: count,
        });
    }
    let maker_markout_1s_bps = maker_markout_curve
        .first()
        .map(|p| p.avg_combined_markout_bps)
        .unwrap_or(0.0);
    let maker_markout_5s_bps = maker_markout_curve
        .get(1)
        .map(|p| p.avg_combined_markout_bps)
        .unwrap_or(0.0);
    let maker_markout_30s_bps = maker_markout_curve
        .get(2)
        .map(|p| p.avg_combined_markout_bps)
        .unwrap_or(0.0);

    let nf = n as f64;
    Ok(HftMicrostructureReport {
        dataset: req.dataset.clone(),
        symbol: target_symbol,
        tick_count: n,
        duration_secs,
        avg_spread_bps: sum_spread / nf,
        p95_spread_bps,
        avg_microprice_div_abs_bps: sum_micro_abs / nf,
        avg_vpin: sum_vpin / nf,
        max_vpin,
        toxic_flow_pct: (toxic_ticks as f64 / nf) * 100.0,
        avg_tick_rate_hz: sum_hz / nf,
        peak_tick_rate_hz: peak_hz,
        avg_realized_vol_bps: sum_vol / nf,
        avg_kyle_lambda: sum_lambda / nf,
        maker_markout_1s_bps,
        maker_markout_5s_bps,
        maker_markout_30s_bps,
        maker_markout_curve,
        elapsed_ms: t0.elapsed().as_millis() as u64,
        signal_alpha,
        series,
    })
}

fn forward_returns_bps(mids: &[f64], horizon: usize) -> Vec<f64> {
    if mids.len() <= horizon {
        return Vec::new();
    }
    let len = mids.len() - horizon;
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let p0 = mids[i];
        let p1 = mids[i + horizon];
        let r_bps = if p0 > 0.0 {
            ((p1 - p0) / p0) * 10_000.0
        } else {
            0.0
        };
        out.push(r_bps);
    }
    out
}

fn pearson_corr(x: &[f64], y: &[f64]) -> f64 {
    let n = x.len().min(y.len());
    if n < 5 {
        return 0.0;
    }
    let nf = n as f64;
    let mx = x[..n].iter().sum::<f64>() / nf;
    let my = y[..n].iter().sum::<f64>() / nf;
    let mut cov = 0.0_f64;
    let mut vx = 0.0_f64;
    let mut vy = 0.0_f64;
    for i in 0..n {
        let dx = x[i] - mx;
        let dy = y[i] - my;
        cov += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    let denom = (vx * vy).sqrt();
    if denom > 1e-15 {
        (cov / denom).clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

fn evaluate_signal_alpha(name: &str, sig: &[f64], mids: &[f64]) -> HftSignalAlphaRow {
    let r1 = forward_returns_bps(mids, 1);
    let r5 = forward_returns_bps(mids, 5);
    let r20 = forward_returns_bps(mids, 20);
    let r100 = forward_returns_bps(mids, 100);

    let ic_1_tick = pearson_corr(sig, &r1);
    let ic_5_tick = pearson_corr(sig, &r5);
    let ic_20_tick = pearson_corr(sig, &r20);
    let ic_100_tick = pearson_corr(sig, &r100);

    // Compute 5-tick directional hit rate & top-15% vs bottom-15% quantile spread edge (bps)
    let n5 = r5.len().min(sig.len());
    let (hit_rate_5_tick_pct, top_quantile_edge_5_tick_bps) = if n5 >= 10 {
        let mut pairs: Vec<(f64, f64)> = (0..n5).map(|i| (sig[i], r5[i])).collect();
        pairs.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));

        let q = ((n5 as f64 * 0.15) as usize).max(1);
        let bot_mean = pairs[..q].iter().map(|p| p.1).sum::<f64>() / (q as f64);
        let top_mean = pairs[n5 - q..].iter().map(|p| p.1).sum::<f64>() / (q as f64);
        let edge_bps = (top_mean - bot_mean) * 0.5;

        let mut active = 0usize;
        let mut hits = 0usize;
        for &(s, r) in &pairs {
            if s.abs() > 1e-9 && r.abs() > 1e-9 {
                active += 1;
                if (s > 0.0 && r > 0.0) || (s < 0.0 && r < 0.0) {
                    hits += 1;
                }
            }
        }
        let hr = if active > 0 {
            (hits as f64 / active as f64) * 100.0
        } else {
            50.0
        };
        (hr, edge_bps)
    } else {
        (50.0, 0.0)
    };

    HftSignalAlphaRow {
        signal_name: name.to_string(),
        ic_1_tick,
        ic_5_tick,
        ic_20_tick,
        ic_100_tick,
        hit_rate_5_tick_pct,
        top_quantile_edge_5_tick_bps,
    }
}

/// Runs multi-core Rayon HFT gateway-latency sensitivity sweep (`0 μs` -> `10,000 μs+`)
/// to quantify alpha decay, adverse selection, and Maker/Taker rebate dynamics.
pub fn run_hft_latency_sweep(
    req: &HftLatencySweepRequest,
    projects: &StrategyProjectStore,
    catalog: &DataCatalog,
    runtime_dir: &Path,
) -> Result<HftLatencySweepResult> {
    let t0 = Instant::now();
    let project = projects.get_project(&req.project_id)?;
    let project_dir = projects.project_dir(&req.project_id)?;
    let (dataset_info, events) = catalog.load_events(&req.dataset)?;

    let mut latencies = if req.latencies_us.is_empty() {
        default_hft_latencies_us()
    } else {
        req.latencies_us.clone()
    };
    latencies.sort_unstable();
    latencies.dedup();
    if latencies.len() > 12 {
        latencies.truncate(12);
    }

    let base_exec = req.execution.clone().normalized();

    let trial_results: Result<Vec<HftLatencyTrial>> = latencies
        .into_par_iter()
        .map(|lat_us| {
            let mut exec = base_exec.clone();
            exec.simulated_latency_us = lat_us;
            let bt_req = BacktestRequest {
                run_id: None,
                project_id: req.project_id.clone(),
                dataset: req.dataset.clone(),
                auxiliary_datasets: Vec::new(),
                parameters: req.parameters.clone(),
                execution: exec,
                risk: req.risk.clone(),
                benchmark_symbol: None,
            };
            let mut obj_store = HashMap::new();
            let run = run_backtest(
                None,
                &project,
                &project_dir,
                runtime_dir,
                &dataset_info,
                &events,
                &bt_req,
                &mut obj_store,
                None,
            )?;
            let m = &run.metrics;
            Ok(HftLatencyTrial {
                latency_us: lat_us,
                net_profit: m.net_profit,
                total_return_pct: m.total_return_pct,
                sharpe_ratio: m.sharpe_ratio,
                max_drawdown_pct: m.max_drawdown_pct,
                total_trades: m.total_trades,
                maker_fills: m.maker_fills,
                taker_fills: m.taker_fills,
                maker_ratio_pct: m.maker_ratio_pct,
                total_fees: m.total_fees,
                order_to_trade_ratio: m.order_to_trade_ratio,
                engine_p50_us: run.latency.p50_us,
                engine_p99_us: run.latency.p99_us,
            })
        })
        .collect();

    let mut trials = trial_results?;
    trials.sort_by_key(|t| t.latency_us);

    // Estimate Alpha Half-Life (latency in μs where net PnL decays below 50% of baseline)
    let alpha_half_life_us = if let Some(first) = trials.first() {
        if first.net_profit > 0.0 {
            let half_pnl = first.net_profit * 0.5;
            let mut found = None;
            for w in trials.windows(2) {
                let a = &w[0];
                let b = &w[1];
                if a.net_profit >= half_pnl && b.net_profit < half_pnl {
                    let span_pnl = (a.net_profit - b.net_profit).max(1e-9);
                    let frac = (a.net_profit - half_pnl) / span_pnl;
                    let interp = a.latency_us as f64
                        + frac * ((b.latency_us.saturating_sub(a.latency_us)) as f64);
                    found = Some(interp);
                    break;
                }
            }
            found
        } else {
            None
        }
    } else {
        None
    };

    Ok(HftLatencySweepResult {
        project_id: project.id,
        project_name: project.manifest.name,
        dataset: req.dataset.clone(),
        elapsed_ms: t0.elapsed().as_millis() as u64,
        alpha_half_life_us,
        trials,
    })
}
