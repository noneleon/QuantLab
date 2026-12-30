use quantlab_core::{Bar, MarketEvent, OrderBookSnapshot, Tick};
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
        warnings.push(format!(
            "Deduplicated {duplicates} duplicate (timestamp, symbol) rows."
        ));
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
        warnings.push(format!(
            "Dropped {dropped} invalid tick rows during import."
        ));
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

pub fn sanitize_orderbook_snapshot(mut ob: OrderBookSnapshot) -> Option<(OrderBookSnapshot, bool)> {
    ob.symbol = ob.symbol.trim().to_uppercase();
    if ob.symbol.is_empty() {
        return None;
    }
    ob.bids
        .retain(|l| l.price.is_finite() && l.price > 0.0 && l.size.is_finite() && l.size > 0.0);
    ob.asks
        .retain(|l| l.price.is_finite() && l.price > 0.0 && l.size.is_finite() && l.size > 0.0);
    if ob.bids.is_empty() && ob.asks.is_empty() {
        return None;
    }
    ob.bids.sort_by(|a, b| {
        b.price
            .partial_cmp(&a.price)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    ob.asks.sort_by(|a, b| {
        a.price
            .partial_cmp(&b.price)
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    let mut repaired_cross = false;
    if let (Some(b0), Some(a0)) = (
        ob.bids.first().map(|l| l.price),
        ob.asks.first().map(|l| l.price),
    ) {
        if b0 > a0 {
            // Trim crossed levels against mid so top-of-book remains non-inverted
            let mid = (b0 + a0) * 0.5;
            ob.bids.retain(|l| l.price <= mid);
            ob.asks.retain(|l| l.price >= mid);
            if ob.bids.is_empty() && ob.asks.is_empty() {
                return None;
            }
            repaired_cross = true;
        }
    }
    Some((ob, repaired_cross))
}

pub fn validate_and_sort_orderbooks(
    raw: Vec<OrderBookSnapshot>,
) -> (Vec<OrderBookSnapshot>, ValidationReport) {
    let mut warnings = Vec::new();
    let mut dropped = 0usize;
    let mut cleaned = Vec::with_capacity(raw.len());

    for ob in raw {
        let ts_ns = ob.ts_ns;
        let sym_hint = ob.symbol.clone();
        match sanitize_orderbook_snapshot(ob) {
            Some((clean_ob, crossed)) => {
                if crossed && warnings.len() < 10 {
                    warnings.push(format!(
                        "Trimmed crossed L2 order book levels for {sym_hint} at ts={ts_ns}"
                    ));
                }
                cleaned.push(clean_ob);
            }
            None => {
                dropped += 1;
            }
        }
    }

    cleaned.sort_by(|a, b| a.ts_ns.cmp(&b.ts_ns).then_with(|| a.symbol.cmp(&b.symbol)));
    let mut symbols = BTreeSet::new();
    for ob in &cleaned {
        symbols.insert(ob.symbol.clone());
    }
    if dropped > 0 {
        warnings.push(format!(
            "Dropped {dropped} invalid L2 order book rows during import."
        ));
    }
    let report = ValidationReport {
        valid_rows: cleaned.len(),
        dropped_rows: dropped,
        duplicate_rows: 0,
        warnings,
        symbols: symbols.into_iter().collect(),
        start_ts_ns: cleaned.first().map(|o| o.ts_ns),
        end_ts_ns: cleaned.last().map(|o| o.ts_ns),
    };
    (cleaned, report)
}

pub fn validate_and_sort_l2_events(raw: Vec<MarketEvent>) -> (Vec<MarketEvent>, ValidationReport) {
    let mut warnings = Vec::new();
    let mut dropped = 0usize;
    let mut cleaned = Vec::with_capacity(raw.len());

    for ev in raw {
        match ev {
            MarketEvent::OrderBook(ob) => match sanitize_orderbook_snapshot(ob) {
                Some((clean_ob, crossed)) => {
                    if crossed && warnings.len() < 10 {
                        warnings.push(format!(
                            "Trimmed crossed L2 order book levels for {} at ts={}",
                            clean_ob.symbol, clean_ob.ts_ns
                        ));
                    }
                    cleaned.push(MarketEvent::OrderBook(clean_ob));
                }
                None => dropped += 1,
            },
            MarketEvent::Tick(mut t) => {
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
                cleaned.push(MarketEvent::Tick(t));
            }
            MarketEvent::Bar(_) | MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => {
                dropped += 1;
            }
        }
    }

    cleaned.sort_by(|a, b| {
        a.ts_ns()
            .cmp(&b.ts_ns())
            .then_with(|| a.symbol().cmp(b.symbol()))
    });
    let mut symbols = BTreeSet::new();
    for ev in &cleaned {
        symbols.insert(ev.symbol().to_string());
    }
    if dropped > 0 {
        warnings.push(format!(
            "Dropped {dropped} invalid L2/trade rows during import."
        ));
    }
    let report = ValidationReport {
        valid_rows: cleaned.len(),
        dropped_rows: dropped,
        duplicate_rows: 0,
        warnings,
        symbols: symbols.into_iter().collect(),
        start_ts_ns: cleaned.first().map(MarketEvent::ts_ns),
        end_ts_ns: cleaned.last().map(MarketEvent::ts_ns),
    };
    (cleaned, report)
}

pub fn validate_and_sort_option_chains(
    mut chains: Vec<quantlab_core::OptionChainSnapshot>,
) -> (Vec<quantlab_core::OptionChainSnapshot>, ValidationReport) {
    let mut dropped = 0usize;
    let mut symbols = BTreeSet::new();
    chains.retain_mut(|ch| {
        ch.underlying = ch.underlying.trim().to_uppercase();
        if ch.underlying.is_empty()
            || !ch.underlying_price.is_finite()
            || ch.underlying_price <= 0.0
        {
            dropped += ch.contracts.len().max(1);
            return false;
        }
        let before = ch.contracts.len();
        ch.contracts.retain(|c| {
            c.strike.is_finite()
                && c.strike > 0.0
                && c.bid.is_finite()
                && c.bid >= 0.0
                && c.ask.is_finite()
                && c.ask >= c.bid
        });
        dropped += before - ch.contracts.len();
        ch.contracts.sort_by(|a, b| {
            a.expiry_ymd
                .cmp(&b.expiry_ymd)
                .then_with(|| a.strike.total_cmp(&b.strike))
                .then_with(|| a.right.is_call().cmp(&b.right.is_call()))
        });
        if !ch.contracts.is_empty() {
            symbols.insert(ch.underlying.clone());
            true
        } else {
            false
        }
    });
    chains.sort_by(|a, b| {
        a.ts_ns
            .cmp(&b.ts_ns)
            .then_with(|| a.underlying.cmp(&b.underlying))
    });
    let total_rows: usize = chains.iter().map(|c| c.contracts.len()).sum();
    let report = ValidationReport {
        valid_rows: total_rows,
        dropped_rows: dropped,
        duplicate_rows: 0,
        warnings: if dropped > 0 {
            vec![format!("Dropped {dropped} invalid option quote row(s).")]
        } else {
            Vec::new()
        },
        symbols: symbols.into_iter().collect(),
        start_ts_ns: chains.first().map(|c| c.ts_ns),
        end_ts_ns: chains.last().map(|c| c.ts_ns),
    };
    (chains, report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repairs_inverted_ohlc_deduplicates_and_sorts_bars() {
        let raw = vec![
            // Out-of-order later bar
            Bar {
                symbol: " spy ".into(),
                ts_ns: 2_000,
                open: 105.0,
                high: 106.0,
                low: 104.0,
                close: 105.5,
                volume: 500.0,
            },
            // Inverted OHLC (high < low, open > high) at ts=1_000
            Bar {
                symbol: "SPY".into(),
                ts_ns: 1_000,
                open: 110.0,
                high: 95.0,
                low: 108.0,
                close: 100.0,
                volume: 1000.0,
            },
            // Duplicate (ts=1_000, SPY) -> must be deduplicated
            Bar {
                symbol: "spy".into(),
                ts_ns: 1_000,
                open: 101.0,
                high: 102.0,
                low: 100.0,
                close: 101.5,
                volume: 900.0,
            },
            // Different symbol at same ts=1_000 -> must be preserved!
            Bar {
                symbol: "QQQ".into(),
                ts_ns: 1_000,
                open: 400.0,
                high: 402.0,
                low: 399.0,
                close: 401.0,
                volume: 800.0,
            },
            // Invalid bars (negative price, NaN close, negative volume, empty symbol) -> must be dropped
            Bar {
                symbol: "SPY".into(),
                ts_ns: 3_000,
                open: -1.0,
                high: 10.0,
                low: 5.0,
                close: 8.0,
                volume: 100.0,
            },
            Bar {
                symbol: "SPY".into(),
                ts_ns: 4_000,
                open: 10.0,
                high: 12.0,
                low: 9.0,
                close: f64::NAN,
                volume: 100.0,
            },
            Bar {
                symbol: "   ".into(),
                ts_ns: 5_000,
                open: 10.0,
                high: 12.0,
                low: 9.0,
                close: 11.0,
                volume: 100.0,
            },
        ];

        let (cleaned, report) = validate_and_sort_bars(raw);
        assert_eq!(report.valid_rows, 3);
        assert_eq!(report.dropped_rows, 3);
        assert_eq!(report.duplicate_rows, 1);
        assert_eq!(report.symbols, vec!["QQQ".to_string(), "SPY".to_string()]);
        assert_eq!(report.start_ts_ns, Some(1_000));
        assert_eq!(report.end_ts_ns, Some(2_000));

        // Sorted by (ts_ns, symbol): (1_000, QQQ), (1_000, SPY), (2_000, SPY)
        assert_eq!(cleaned[0].symbol, "QQQ");
        assert_eq!(cleaned[1].symbol, "SPY");
        assert_eq!(cleaned[1].ts_ns, 1_000);
        // Repaired inverted OHLC bounds: max(110, 95, 108, 100) = 110, min(...) = 95
        assert!((cleaned[1].high - 110.0).abs() < 1e-9);
        assert!((cleaned[1].low - 95.0).abs() < 1e-9);
        assert_eq!(cleaned[2].ts_ns, 2_000);
    }

    #[test]
    fn normalizes_crossed_quotes_and_sorts_ticks() {
        let raw = vec![
            Tick {
                symbol: "btcusdt".into(),
                ts_ns: 200,
                price: 65_000.0,
                size: 0.5,
                bid: 65_010.0,
                ask: 64_990.0, // Crossed ask < bid -> repaired
                bid_size: 1.0,
                ask_size: 1.0,
            },
            Tick {
                symbol: "BTCUSDT".into(),
                ts_ns: 100,
                price: 64_900.0,
                size: 1.0,
                bid: -5.0, // Non-positive bid -> repaired
                ask: 0.0,  // Non-positive ask -> repaired
                bid_size: 2.0,
                ask_size: 2.0,
            },
            Tick {
                symbol: "BTCUSDT".into(),
                ts_ns: 300,
                price: 0.0, // Invalid price -> dropped
                size: 1.0,
                bid: 0.0,
                ask: 0.0,
                bid_size: 1.0,
                ask_size: 1.0,
            },
        ];

        let (cleaned, report) = validate_and_sort_ticks(raw);
        assert_eq!(report.valid_rows, 2);
        assert_eq!(report.dropped_rows, 1);
        assert_eq!(cleaned[0].ts_ns, 100);
        assert!(cleaned[0].bid > 0.0 && cleaned[0].ask >= cleaned[0].bid);
        assert_eq!(cleaned[1].ts_ns, 200);
        assert!(cleaned[1].ask >= cleaned[1].bid);
    }
}
