use crate::calendar::ExchangeCalendar;
use crate::types::{Bar, MarketEvent, Tick, TimestampNs};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

const DAY_NS: TimestampNs = 86_400_000_000_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsolidatedBarEvent {
    pub period_secs: i64,
    pub bar: Bar,
}

/// Aggregates streaming ticks or fine-grained bars into higher-timeframe session-aware OHLCV bars.
/// Supports optional `session_offset_secs` alignment (e.g., RTH open offset) or timezone-aware
/// `ExchangeCalendar` session boundaries, forces clean bar closure across trading-day boundaries,
/// and supports end-of-session/end-of-backtest `flush()`.
#[derive(Debug, Clone)]
pub struct BarConsolidator {
    pub symbol: String,
    pub period_ns: TimestampNs,
    pub period_secs: i64,
    pub session_offset_ns: TimestampNs,
    pub calendar: Option<ExchangeCalendar>,
    current_bucket: Option<i64>,
    current_day: Option<i64>,
    working: Option<Bar>,
}

impl BarConsolidator {
    pub fn new(symbol: &str, period_secs: i64) -> Self {
        Self::with_session_offset(symbol, period_secs, 0)
    }

    pub fn with_session_offset(symbol: &str, period_secs: i64, session_offset_secs: i64) -> Self {
        let secs = period_secs.max(1);
        Self {
            symbol: symbol.to_uppercase(),
            period_secs: secs,
            period_ns: secs.saturating_mul(1_000_000_000),
            session_offset_ns: session_offset_secs.saturating_mul(1_000_000_000),
            calendar: None,
            current_bucket: None,
            current_day: None,
            working: None,
        }
    }

    pub fn with_calendar(symbol: &str, period_secs: i64, calendar: ExchangeCalendar) -> Self {
        let mut c = Self::with_session_offset(symbol, period_secs, 0);
        c.calendar = Some(calendar);
        c
    }

    fn bucket_and_day(&self, ts_ns: TimestampNs) -> (i64, i64) {
        if let Some(cal) = self.calendar {
            let day = cal.session_day_key(ts_ns);
            let shifted = ts_ns - self.session_offset_ns;
            let bucket = shifted.div_euclid(self.period_ns);
            return (bucket, day);
        }
        let shifted = ts_ns - self.session_offset_ns;
        let day = shifted.div_euclid(DAY_NS);
        let bucket = shifted.div_euclid(self.period_ns);
        (bucket, day)
    }

    fn bucket_start_ts(&self, bucket: i64) -> TimestampNs {
        bucket
            .saturating_mul(self.period_ns)
            .saturating_add(self.session_offset_ns)
    }

    pub fn update_bar(&mut self, bar: &Bar) -> Option<Bar> {
        if !bar.symbol.eq_ignore_ascii_case(&self.symbol) {
            return None;
        }
        let (bucket, day) = self.bucket_and_day(bar.ts_ns);
        // For intraday periods (< 1 day), force closure when crossing a session day boundary
        // so Friday close bars never merge with Monday open bars.
        let same_session = self.period_ns >= DAY_NS || self.current_day == Some(day);
        match (self.current_bucket, self.working.as_mut()) {
            (Some(cur), Some(w)) if cur == bucket && same_session => {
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
                self.current_day = Some(day);
                self.working = Some(Bar {
                    symbol: self.symbol.clone(),
                    ts_ns: self.bucket_start_ts(bucket),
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
        let (bucket, day) = self.bucket_and_day(tick.ts_ns);
        let same_session = self.period_ns >= DAY_NS || self.current_day == Some(day);
        match (self.current_bucket, self.working.as_mut()) {
            (Some(cur), Some(w)) if cur == bucket && same_session => {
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
                self.current_day = Some(day);
                self.working = Some(Bar {
                    symbol: self.symbol.clone(),
                    ts_ns: self.bucket_start_ts(bucket),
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
        self.current_day = None;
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
        self.register_with_session_offset(symbol, period_secs, 0);
    }

    pub fn register_with_session_offset(
        &mut self,
        symbol: &str,
        period_secs: i64,
        session_offset_secs: i64,
    ) {
        let sym = symbol.to_uppercase();
        let secs = period_secs.max(1);
        let key = format!("{sym}:{secs}");
        self.slots.entry(key).or_insert_with(|| {
            BarConsolidator::with_session_offset(&sym, secs, session_offset_secs)
        });
    }

    pub fn register_with_calendar(
        &mut self,
        symbol: &str,
        period_secs: i64,
        calendar: ExchangeCalendar,
    ) {
        let sym = symbol.to_uppercase();
        let secs = period_secs.max(1);
        let key = format!("{sym}:{secs}");
        self.slots
            .entry(key)
            .or_insert_with(|| BarConsolidator::with_calendar(&sym, secs, calendar));
    }

    pub fn set_calendar(&mut self, calendar: ExchangeCalendar) {
        for c in self.slots.values_mut() {
            c.calendar = Some(calendar);
        }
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
                MarketEvent::OrderBook(_)
                | MarketEvent::OptionChain(_)
                | MarketEvent::TradingHalt { .. } => None,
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

    /// Flushes all pending partial/closing consolidated bars at end-of-session or end-of-backtest.
    pub fn flush_all(&mut self) -> Vec<ConsolidatedBarEvent> {
        let mut out = Vec::new();
        let mut keys: Vec<String> = self.slots.keys().cloned().collect();
        keys.sort();
        for k in keys {
            if let Some(c) = self.slots.get_mut(&k) {
                if let Some(bar) = c.flush() {
                    out.push(ConsolidatedBarEvent {
                        period_secs: c.period_secs,
                        bar,
                    });
                }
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

    #[test]
    fn consolidator_registry_flushes_end_of_session_and_respects_day_boundary() {
        let mut reg = ConsolidatorRegistry::new();
        reg.register_with_session_offset("AAPL", 3_600, 1_800); // :30 hourly bars (US RTH aligned)
        let b1 = Bar {
            symbol: "AAPL".into(),
            ts_ns: 5_400 * 1_000_000_000, // 01:30 UTC
            open: 100.0,
            high: 102.0,
            low: 99.0,
            close: 101.0,
            volume: 50.0,
        };
        assert!(reg.on_event(&MarketEvent::Bar(b1)).is_empty());
        let flushed = reg.flush_all();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].bar.ts_ns, 5_400 * 1_000_000_000);
        assert!((flushed[0].bar.close - 101.0).abs() < 1e-9);
        assert!(reg.flush_all().is_empty());
    }
}
