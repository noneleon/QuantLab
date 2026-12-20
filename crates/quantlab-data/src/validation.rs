use quantlab_core::{Bar, Tick};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationReport {
    pub valid_rows: usize,
    pub dropped_rows: usize,
    pub duplicate_rows: usize,
    pub warnings: Vec<String>,
    pub symbols: Vec<String>,
    pub start_ts_ns: Option<i64>,
    pub end_ts_ns: Option<i64>,
}

pub fn validate_and_sort_bars(raw: Vec<Bar>) -> (Vec<Bar>, ValidationReport) {
    let mut warnings = Vec::new();
    let mut dropped = 0usize;
    let mut cleaned = Vec::with_capacity(raw.len());

    for mut b in raw {
        b.symbol = b.symbol.trim().to_uppercase();
        if b.symbol.is_empty()
            || !b.open.is_finite()
            || !b.high.is_finite()
            || !b.low.is_finite()
            || !b.close.is_finite()
            || !b.volume.is_finite()
            || b.open <= 0.0
            || b.high <= 0.0
            || b.low <= 0.0
            || b.close <= 0.0
            || b.volume < 0.0
        {
            dropped += 1;
            continue;
        }
        if b.high < b.open.max(b.close) || b.low > b.open.min(b.close) || b.high < b.low {
            if warnings.len() < 10 {
                warnings.push(format!(
                    "Normalized OHLC bounds for {} at ts={}",
                    b.symbol, b.ts_ns
                ));
            }
            let max_p = b.open.max(b.close).max(b.high).max(b.low);
            let min_p = b.open.min(b.close).min(b.high).min(b.low);
            b.high = max_p;
            b.low = min_p;
        }
        cleaned.push(b);
    }

    cleaned.sort_by(|a, b| a.ts_ns.cmp(&b.ts_ns).then_with(|| a.symbol.cmp(&b.symbol)));

    let mut deduped: Vec<Bar> = Vec::with_capacity(cleaned.len());
    let mut duplicates = 0usize;
    let mut symbols = BTreeSet::new();
    for bar in cleaned {
        if let Some(last) = deduped.last() {
            if last.ts_ns == bar.ts_ns && last.symbol == bar.symbol {
                duplicates += 1;
                continue;
            }
        }
        symbols.insert(bar.symbol.clone());
        deduped.push(bar);
    }

    if dropped > 0 {
        warnings.push(format!("Dropped {dropped} invalid rows during import."));
    }
    if duplicates > 0 {
        warnings.push(format!("Deduplicated {duplicates} duplicate (timestamp, symbol) rows."));
    }

    let report = ValidationReport {
        valid_rows: deduped.len(),
        dropped_rows: dropped,
        duplicate_rows: duplicates,
        warnings,
        symbols: symbols.into_iter().collect(),
        start_ts_ns: deduped.first().map(|b| b.ts_ns),
        end_ts_ns: deduped.last().map(|b| b.ts_ns),
    };
    (deduped, report)
}

pub fn validate_and_sort_ticks(raw: Vec<Tick>) -> (Vec<Tick>, ValidationReport) {
    let mut warnings = Vec::new();
    let mut dropped = 0usize;
    let mut cleaned = Vec::with_capacity(raw.len());

    for mut t in raw {
        t.symbol = t.symbol.trim().to_uppercase();
        if t.symbol.is_empty()
            || !t.price.is_finite()
            || t.price <= 0.0
            || !t.size.is_finite()
            || t.size < 0.0
        {
            dropped += 1;
            continue;
        }
        if !t.bid.is_finite() || t.bid <= 0.0 {
            t.bid = t.price * 0.9999;
        }
        if !t.ask.is_finite() || t.ask <= 0.0 || t.ask < t.bid {
            t.ask = (t.price * 1.0001).max(t.bid);
        }
        cleaned.push(t);
    }

    cleaned.sort_by(|a, b| a.ts_ns.cmp(&b.ts_ns).then_with(|| a.symbol.cmp(&b.symbol)));
    let mut symbols = BTreeSet::new();
    for t in &cleaned {
        symbols.insert(t.symbol.clone());
    }
    if dropped > 0 {
        warnings.push(format!("Dropped {dropped} invalid tick rows during import."));
    }
    let report = ValidationReport {
        valid_rows: cleaned.len(),
        dropped_rows: dropped,
        duplicate_rows: 0,
        warnings,
        symbols: symbols.into_iter().collect(),
        start_ts_ns: cleaned.first().map(|t| t.ts_ns),
        end_ts_ns: cleaned.last().map(|t| t.ts_ns),
    };
    (cleaned, report)
}
