use crate::types::{Bar, MarketEvent, Tick, TimestampNs};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsolidatedBarEvent {
    pub period_secs: i64,
    pub bar: Bar,
}

/// Aggregates streaming ticks or fine-grained bars into higher-timeframe UTC-aligned OHLCV bars.
#[derive(Debug, Clone)]
pub struct BarConsolidator {
    pub symbol: String,
    pub period_ns: TimestampNs,
    pub period_secs: i64,
    current_bucket: Option<i64>,
    working: Option<Bar>,
}

impl BarConsolidator {
    pub fn new(symbol: &str, period_secs: i64) -> Self {
        let secs = period_secs.max(1);
        Self {
            symbol: symbol.to_uppercase(),
            period_secs: secs,
            period_ns: secs.saturating_mul(1_000_000_000),
            current_bucket: None,
            working: None,
        }
    }

    pub fn update_bar(&mut self, bar: &Bar) -> Option<Bar> {
        if !bar.symbol.eq_ignore_ascii_case(&self.symbol) {
            return None;
        }
        let bucket = bar.ts_ns.div_euclid(self.period_ns);
        match (self.current_bucket, self.working.as_mut()) {
            (Some(cur), Some(w)) if cur == bucket => {
                if bar.high > w.high {
                    w.high = bar.high;
                }
                if bar.low < w.low {
                    w.low = bar.low;
                }
                w.close = bar.close;
                w.volume += bar.volume;
                None
            }
            _ => {
                let finished = self.working.take();
                self.current_bucket = Some(bucket);
                self.working = Some(Bar {
                    symbol: self.symbol.clone(),
                    ts_ns: bucket.saturating_mul(self.period_ns),
                    open: bar.open,
                    high: bar.high,
                    low: bar.low,
                    close: bar.close,
                    volume: bar.volume,
                });
                finished
            }
        }
    }

    pub fn update_tick(&mut self, tick: &Tick) -> Option<Bar> {
        if !tick.symbol.eq_ignore_ascii_case(&self.symbol) {
            return None;
        }
        let bucket = tick.ts_ns.div_euclid(self.period_ns);
        match (self.current_bucket, self.working.as_mut()) {
            (Some(cur), Some(w)) if cur == bucket => {
                if tick.price > w.high {
                    w.high = tick.price;
                }
                if tick.price < w.low {
                    w.low = tick.price;
                }
                w.close = tick.price;
                w.volume += tick.size;
                None
            }
            _ => {
                let finished = self.working.take();
                self.current_bucket = Some(bucket);
                self.working = Some(Bar {
                    symbol: self.symbol.clone(),
                    ts_ns: bucket.saturating_mul(self.period_ns),
                    open: tick.price,
                    high: tick.price,
                    low: tick.price,
                    close: tick.price,
                    volume: tick.size,
                });
                finished
            }
        }
    }

    pub fn flush(&mut self) -> Option<Bar> {
        self.current_bucket = None;
        self.working.take()
    }
}

#[derive(Debug, Default, Clone)]
pub struct ConsolidatorRegistry {
    slots: HashMap<String, BarConsolidator>,
}

impl ConsolidatorRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, symbol: &str, period_secs: i64) {
        let sym = symbol.to_uppercase();
        let secs = period_secs.max(1);
        let key = format!("{sym}:{secs}");
        self.slots
            .entry(key)
            .or_insert_with(|| BarConsolidator::new(&sym, secs));
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn on_event(&mut self, event: &MarketEvent) -> Vec<ConsolidatedBarEvent> {
        if self.slots.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for c in self.slots.values_mut() {
            let emitted = match event {
                MarketEvent::Bar(b) => c.update_bar(b),
                MarketEvent::Tick(t) => c.update_tick(t),
                MarketEvent::OrderBook(_) => None,
            };
            if let Some(bar) = emitted {
                out.push(ConsolidatedBarEvent {
                    period_secs: c.period_secs,
                    bar,
                });
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consolidates_minute_bars_into_5m() {
        let mut c = BarConsolidator::new("SPY", 300);
        for i in 0..5 {
            let b = Bar {
                symbol: "SPY".into(),
                ts_ns: i * 60 * 1_000_000_000,
                open: 100.0 + i as f64,
                high: 105.0 + i as f64,
                low: 99.0,
                close: 102.0 + i as f64,
                volume: 10.0,
            };
            assert!(c.update_bar(&b).is_none());
        }
        // 6th minute triggers emission of first 5-minute consolidated bar
        let trigger = Bar {
            symbol: "SPY".into(),
            ts_ns: 5 * 60 * 1_000_000_000,
            open: 110.0,
            high: 111.0,
            low: 109.0,
            close: 110.5,
            volume: 20.0,
        };
        let agg = c.update_bar(&trigger).expect("should emit 5m bar");
        assert!((agg.open - 100.0).abs() < 1e-9);
        assert!((agg.high - 109.0).abs() < 1e-9);
        assert!((agg.low - 99.0).abs() < 1e-9);
        assert!((agg.close - 106.0).abs() < 1e-9);
        assert!((agg.volume - 50.0).abs() < 1e-9);
    }
}
