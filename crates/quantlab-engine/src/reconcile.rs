use anyhow::{Context, Result};
use quantlab_core::{
    DataProvenance, DatasetSchemaKind, ExecutionConfig, Fill, LatencyReport, MarketEvent, Order,
    Resolution, RiskConfig, Tick,
};
use quantlab_data::DatasetInfo;
use quantlab_runtime::StrategyProject;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;

use crate::backtest::{run_backtest, BacktestRequest};

pub const MAX_ARCHIVED_TICKS: usize = 50_000;

/// Recorded live/paper execution archive persisted for deterministic 1-click backtest replay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveSessionArchive {
    pub session_id: String,
    pub project_id: String,
    pub project_name: String,
    pub symbol: String,
    pub venue: String,
    pub resolution: Resolution,
    pub parameters: HashMap<String, Value>,
    pub execution: ExecutionConfig,
    pub risk: RiskConfig,
    pub ticks: Vec<Tick>,
    pub orders: Vec<Order>,
    pub fills: Vec<Fill>,
    pub live_pnl: f64,
    pub live_fees: f64,
    pub live_latency: LatencyReport,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchedTradeComparison {
    pub live_ts_ns: i64,
    pub backtest_ts_ns: i64,
    pub symbol: String,
    pub side: String,
    pub quantity: f64,
    pub live_price: f64,
    pub backtest_price: f64,
    pub shortfall_bps: f64,
    pub fee_diff: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationReport {
    pub session_id: String,
    pub project_id: String,
    pub symbol: String,
    pub ticks_replayed: usize,
    pub live_order_count: usize,
    pub backtest_order_count: usize,
    pub live_fill_count: usize,
    pub backtest_fill_count: usize,
    pub matched_fill_count: usize,
    pub signal_match_rate_pct: f64,
    pub avg_implementation_shortfall_bps: f64,
    pub fee_variance_usd: f64,
    pub live_pnl: f64,
    pub backtest_pnl: f64,
    pub pnl_drift_usd: f64,
    pub live_p50_us: f64,
    pub backtest_p50_us: f64,
    pub latency_delta_p50_us: f64,
    pub live_p99_us: f64,
    pub backtest_p99_us: f64,
    pub matched_trades: Vec<MatchedTradeComparison>,
    pub generated_at: String,
}

pub fn save_session_archive(data_root: &Path, archive: &LiveSessionArchive) -> Result<()> {
    let dir = data_root.join("archives");
    fs::create_dir_all(&dir)?;
    let safe_id: String = archive
        .session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    if safe_id.is_empty() {
        anyhow::bail!("Invalid session archive id");
    }
    let path = dir.join(format!("{safe_id}.json"));
    let json = serde_json::to_vec(archive)?;
    fs::write(&path, json).with_context(|| format!("write archive {}", path.display()))?;
    Ok(())
}

pub fn load_session_archive(data_root: &Path, session_id: &str) -> Result<LiveSessionArchive> {
    let safe_id: String = session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    let path = data_root.join("archives").join(format!("{safe_id}.json"));
    let bytes = fs::read(&path).with_context(|| format!("Session archive not found: {safe_id}"))?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn list_session_archives(data_root: &Path) -> Result<Vec<LiveSessionArchive>> {
    let dir = data_root.join("archives");
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        if entry.path().extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if let Ok(bytes) = fs::read(entry.path()) {
            if let Ok(arch) = serde_json::from_slice::<LiveSessionArchive>(&bytes) {
                out.push(arch);
            }
        }
    }
    out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    Ok(out)
}

/// Replays a recorded live/paper session's ticks through the deterministic backtest engine and
/// computes signal match rate, implementation shortfall (bps), fee variance, PnL drift, and latency delta.
pub fn reconcile_live_session_against_backtest(
    archive: &LiveSessionArchive,
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
) -> Result<ReconciliationReport> {
    if archive.ticks.is_empty() {
        anyhow::bail!("Session archive has zero recorded ticks; wait for ticks before reconciling");
    }

    let events: Vec<MarketEvent> = archive
        .ticks
        .iter()
        .cloned()
        .map(MarketEvent::Tick)
        .collect();
    let dataset_info = DatasetInfo {
        id: format!("archive-{}", archive.session_id),
        name: format!("archive-{}", archive.session_id),
        description: format!("Live session archive ({})", archive.venue),
        asset_class: quantlab_core::AssetClass::Custom,
        resolution: archive.resolution,
        provenance: DataProvenance::LiveRecorded,
        is_tick: true,
        schema_kind: DatasetSchemaKind::Ticks,
        symbols: vec![archive.symbol.clone()],
        row_count: events.len(),
        start_ts_ns: archive.ticks.first().map(|t| t.ts_ns),
        end_ts_ns: archive.ticks.last().map(|t| t.ts_ns),
        content_hash: String::new(),
        file_path: String::new(),
        file_size_bytes: 0,
        created_at: archive.created_at.clone(),
        warnings: Vec::new(),
        symbol_properties: BTreeMap::new(),
        corporate_actions: Vec::new(),
        fundamentals: Vec::new(),
        earnings_events: Vec::new(),
        constituent_windows: BTreeMap::new(),
    };

    let mut params = archive.parameters.clone();
    params.insert("symbol".into(), Value::String(archive.symbol.clone()));
    let req = BacktestRequest {
        run_id: Some(format!("reconcile-{}", archive.session_id)),
        project_id: project.id.clone(),
        dataset: dataset_info.name.clone(),
        auxiliary_datasets: Vec::new(),
        parameters: params,
        execution: archive.execution.clone(),
        risk: Some(archive.risk.clone()),
        benchmark_symbol: None,
    };

    let mut obj_store = HashMap::new();
    let bt = run_backtest(
        req.run_id.clone(),
        project,
        project_dir,
        runtime_dir,
        &dataset_info,
        &events,
        &req,
        &mut obj_store,
        None,
    )?;

    let mut used_bt = vec![false; bt.fills.len()];
    let mut matched_trades = Vec::new();
    let mut shortfall_sum = 0.0;
    let match_window_ns = 5_000_000_000_i64; // 5 seconds

    for lf in &archive.fills {
        let mut best_idx: Option<(usize, i64)> = None;
        for (idx, bf) in bt.fills.iter().enumerate() {
            if used_bt[idx] || bf.symbol != lf.symbol || bf.side != lf.side {
                continue;
            }
            let dt = (bf.ts_ns - lf.ts_ns).abs();
            if dt <= match_window_ns && best_idx.map(|(_, prev)| dt < prev).unwrap_or(true) {
                best_idx = Some((idx, dt));
            }
        }
        if let Some((bidx, _)) = best_idx {
            used_bt[bidx] = true;
            let bf = &bt.fills[bidx];
            let shortfall_bps = if bf.price > 0.0 {
                match lf.side {
                    quantlab_core::OrderSide::Buy => (lf.price - bf.price) / bf.price * 10_000.0,
                    quantlab_core::OrderSide::Sell => (bf.price - lf.price) / bf.price * 10_000.0,
                }
            } else {
                0.0
            };
            shortfall_sum += shortfall_bps;
            if matched_trades.len() < 100 {
                matched_trades.push(MatchedTradeComparison {
                    live_ts_ns: lf.ts_ns,
                    backtest_ts_ns: bf.ts_ns,
                    symbol: lf.symbol.clone(),
                    side: format!("{:?}", lf.side).to_lowercase(),
                    quantity: lf.quantity,
                    live_price: lf.price,
                    backtest_price: bf.price,
                    shortfall_bps,
                    fee_diff: lf.fee - bf.fee,
                });
            }
        }
    }

    let matched_count = matched_trades.len();
    let denom = archive.fills.len().max(bt.fills.len());
    let signal_match_rate_pct = if denom == 0 {
        100.0
    } else {
        (matched_count as f64 / denom as f64) * 100.0
    };
    let avg_shortfall_bps = if matched_count == 0 {
        0.0
    } else {
        shortfall_sum / matched_count as f64
    };
    let bt_fees = bt.fills.iter().map(|f| f.fee).sum::<f64>();
    let bt_pnl = bt.metrics.final_equity - bt.metrics.initial_cash;

    Ok(ReconciliationReport {
        session_id: archive.session_id.clone(),
        project_id: project.id.clone(),
        symbol: archive.symbol.clone(),
        ticks_replayed: archive.ticks.len(),
        live_order_count: archive.orders.len(),
        backtest_order_count: bt.orders.len(),
        live_fill_count: archive.fills.len(),
        backtest_fill_count: bt.fills.len(),
        matched_fill_count: matched_count,
        signal_match_rate_pct,
        avg_implementation_shortfall_bps: avg_shortfall_bps,
        fee_variance_usd: archive.live_fees - bt_fees,
        live_pnl: archive.live_pnl,
        backtest_pnl: bt_pnl,
        pnl_drift_usd: archive.live_pnl - bt_pnl,
        live_p50_us: archive.live_latency.p50_us,
        backtest_p50_us: bt.latency.p50_us,
        latency_delta_p50_us: archive.live_latency.p50_us - bt.latency.p50_us,
        live_p99_us: archive.live_latency.p99_us,
        backtest_p99_us: bt.latency.p99_us,
        matched_trades,
        generated_at: chrono::Utc::now().to_rfc3339(),
    })
}
