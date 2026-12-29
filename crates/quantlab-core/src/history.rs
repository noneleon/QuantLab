use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};

use crate::types::{Bar, MarketEvent, Resolution, TimestampNs};

pub const DEFAULT_HISTORY_CAPACITY: usize = 2_048;

/// Bounded per-symbol OHLCV ring buffer supporting programmatic `history(symbol, bars, resolution)`
/// lookbacks and daily Coarse/Fine universe selection statistics.
#[derive(Debug, Clone)]
pub struct HistoryBuffer {
    capacity: usize,
    bars: BTreeMap<String, VecDeque<Bar>>,
}

impl Default for HistoryBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_HISTORY_CAPACITY)
    }
}

impl HistoryBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.clamp(16, 20_000),
            bars: BTreeMap::new(),
        }
    }

    pub fn push_event(&mut self, event: &MarketEvent) {
        match event {
            MarketEvent::Bar(bar) => self.push_bar(bar.clone()),
            MarketEvent::Tick(tick) => {
                let sym = tick.symbol.to_uppercase();
                let dq = self.bars.entry(sym.clone()).or_default();
                let bucket_ts = tick.ts_ns.div_euclid(60_000_000_000) * 60_000_000_000;
                if let Some(last) = dq.back_mut() {
                    if last.ts_ns == bucket_ts {
                        last.high = last.high.max(tick.price);
                        last.low = last.low.min(tick.price);
                        last.close = tick.price;
                        last.volume += tick.size;
                        return;
                    }
                }
                dq.push_back(Bar {
                    symbol: sym,
                    ts_ns: bucket_ts,
                    open: tick.price,
                    high: tick.price,
                    low: tick.price,
                    close: tick.price,
                    volume: tick.size,
                });
                while dq.len() > self.capacity {
                    dq.pop_front();
                }
            }
            MarketEvent::OrderBook(_)
            | MarketEvent::OptionChain(_)
            | MarketEvent::TradingHalt { .. } => {}
        }
    }

    pub fn push_bar(&mut self, bar: Bar) {
        let sym = bar.symbol.to_uppercase();
        let dq = self.bars.entry(sym.clone()).or_default();
        if let Some(last) = dq.back_mut() {
            if last.ts_ns == bar.ts_ns {
                *last = Bar { symbol: sym, ..bar };
                return;
            }
        }
        dq.push_back(Bar { symbol: sym, ..bar });
        while dq.len() > self.capacity {
            dq.pop_front();
        }
    }

    pub fn symbols(&self) -> Vec<String> {
        self.bars.keys().cloned().collect()
    }

    /// Returns the most recent `count` OHLCV bars for `symbol`, optionally consolidated to a
    /// coarser `Resolution` (`Hour`, `Daily`, etc.).
    pub fn window(&self, symbol: &str, count: usize, resolution: Option<Resolution>) -> Vec<Bar> {
        if count == 0 {
            return Vec::new();
        }
        let sym = symbol.trim().to_uppercase();
        let Some(dq) = self.bars.get(&sym) else {
            return Vec::new();
        };
        if dq.is_empty() {
            return Vec::new();
        }
        let target_period_ns = resolution
            .and_then(|r| r.bar_period_secs())
            .map(|s| s * 1_000_000_000);

        let needs_resample = if let Some(tp) = target_period_ns {
            if dq.len() >= 2 {
                let first_dt = (dq[1].ts_ns - dq[0].ts_ns).max(1);
                tp > first_dt * 2
            } else {
                false
            }
        } else {
            false
        };

        if !needs_resample {
            let take = count.min(dq.len());
            return dq.iter().skip(dq.len() - take).cloned().collect();
        }

        let period_ns = target_period_ns.unwrap();
        let mut out: Vec<Bar> = Vec::new();
        let mut cur_bucket: Option<i64> = None;
        for b in dq {
            let bucket = b.ts_ns.div_euclid(period_ns);
            if cur_bucket == Some(bucket) {
                if let Some(last) = out.last_mut() {
                    last.high = last.high.max(b.high);
                    last.low = last.low.min(b.low);
                    last.close = b.close;
                    last.volume += b.volume;
                }
            } else {
                cur_bucket = Some(bucket);
                out.push(Bar {
                    symbol: sym.clone(),
                    ts_ns: bucket * period_ns,
                    open: b.open,
                    high: b.high,
                    low: b.low,
                    close: b.close,
                    volume: b.volume,
                });
            }
        }
        let take = count.min(out.len());
        out.split_off(out.len() - take)
    }

    /// Computes daily Coarse/Fine universe selection candidates over the trailing `lookback_bars`.
    pub fn build_universe_candidates(
        &self,
        ts_ns: TimestampNs,
        lookback_bars: usize,
    ) -> Vec<UniverseCandidate> {
        let lb = lookback_bars.max(2);
        let mut out = Vec::with_capacity(self.bars.len());
        for (sym, dq) in &self.bars {
            if dq.is_empty() {
                continue;
            }
            let take = lb.min(dq.len());
            let slice: Vec<&Bar> = dq.iter().skip(dq.len() - take).collect();
            let last = slice.last().unwrap();
            let first = slice.first().unwrap();
            let dollar_volume: f64 = slice.iter().map(|b| b.close * b.volume).sum();
            let total_volume: f64 = slice.iter().map(|b| b.volume).sum();
            let momentum_pct = if first.close > 1e-12 {
                ((last.close - first.close) / first.close) * 100.0
            } else {
                0.0
            };
            let mut rets = Vec::with_capacity(slice.len().saturating_sub(1));
            for w in slice.windows(2) {
                if w[0].close > 1e-12 {
                    rets.push((w[1].close - w[0].close) / w[0].close);
                }
            }
            let vol_pct = if rets.len() >= 2 {
                let m = rets.iter().sum::<f64>() / rets.len() as f64;
                let v = rets.iter().map(|r| (r - m).powi(2)).sum::<f64>() / (rets.len() - 1) as f64;
                v.sqrt() * 100.0
            } else {
                0.0
            };
            out.push(UniverseCandidate {
                symbol: sym.clone(),
                ts_ns,
                price: last.close,
                volume: total_volume,
                dollar_volume,
                avg_dollar_volume: dollar_volume / slice.len() as f64,
                volatility_pct: vol_pct,
                momentum_pct,
                bar_count: slice.len(),
            });
        }
        out.sort_by(|a, b| {
            b.avg_dollar_volume
                .partial_cmp(&a.avg_dollar_volume)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        out
    }

    pub fn len_for(&self, symbol: &str) -> usize {
        self.bars
            .get(&symbol.trim().to_uppercase())
            .map(|d| d.len())
            .unwrap_or(0)
    }

    pub fn latest_bar(&self, symbol: &str) -> Option<&Bar> {
        self.bars
            .get(&symbol.trim().to_uppercase())
            .and_then(|d| d.back())
    }
}

/// Summary row passed to daily Coarse/Fine universe selection callbacks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniverseCandidate {
    pub symbol: String,
    pub ts_ns: TimestampNs,
    pub price: f64,
    pub volume: f64,
    pub dollar_volume: f64,
    pub avg_dollar_volume: f64,
    pub volatility_pct: f64,
    pub momentum_pct: f64,
    pub bar_count: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_buffer_caps_window_and_resamples_to_hourly() {
        let mut buf = HistoryBuffer::new(200);
        for i in 0..120i64 {
            buf.push_bar(Bar {
                symbol: "SPY".into(),
                ts_ns: i * 60 * 1_000_000_000,
                open: 100.0 + i as f64,
                high: 101.0 + i as f64,
                low: 99.0 + i as f64,
                close: 100.5 + i as f64,
                volume: 10.0,
            });
        }
        let raw = buf.window("spy", 5, Some(Resolution::Minute));
        assert_eq!(raw.len(), 5);
        assert!((raw.last().unwrap().close - 219.5).abs() < 1e-9);

        let hourly = buf.window("SPY", 5, Some(Resolution::Hour));
        assert_eq!(hourly.len(), 2);
        assert!((hourly[0].volume - 600.0).abs() < 1e-9);
        assert!((hourly[1].open - 160.0).abs() < 1e-9);
    }

    #[test]
    fn builds_ranked_universe_candidates() {
        let mut buf = HistoryBuffer::new(100);
        for i in 0..10i64 {
            buf.push_bar(Bar {
                symbol: "LOW".into(),
                ts_ns: i * 60_000_000_000,
                open: 10.0,
                high: 10.2,
                low: 9.8,
                close: 10.0 + i as f64 * 0.1,
                volume: 100.0,
            });
            buf.push_bar(Bar {
                symbol: "HIGH".into(),
                ts_ns: i * 60_000_000_000,
                open: 500.0,
                high: 505.0,
                low: 495.0,
                close: 500.0 + i as f64 * 2.0,
                volume: 1_000.0,
            });
        }
        let cands = buf.build_universe_candidates(9 * 60_000_000_000, 10);
        assert_eq!(cands.len(), 2);
        assert_eq!(cands[0].symbol, "HIGH");
        assert!(cands[0].avg_dollar_volume > cands[1].avg_dollar_volume * 100.0);
        assert!(cands[0].momentum_pct > 0.0);
    }
}
