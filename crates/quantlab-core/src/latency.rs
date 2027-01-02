use serde::{Deserialize, Serialize};
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyBucket {
    pub label: String,
    pub upper_bound_us: f64,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LatencyReport {
    pub sample_count: u64,
    pub total_elapsed_ms: f64,
    pub events_per_sec: f64,
    pub min_us: f64,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub p999_us: f64,
    pub max_us: f64,
    pub sub_ms_pct: f64,
    #[serde(default)]
    pub ws_order_rtt_us: f64,
    #[serde(default)]
    pub order_transport: String,
    pub buckets: Vec<LatencyBucket>,
}

const BUCKET_BOUNDS_NS: &[(u64, &str, f64)] = &[
    (10_000, "< 10 μs", 10.0),
    (50_000, "10–50 μs", 50.0),
    (100_000, "50–100 μs", 100.0),
    (250_000, "100–250 μs", 250.0),
    (500_000, "250–500 μs", 500.0),
    (1_000_000, "0.5–1.0 ms", 1_000.0),
    (5_000_000, "1–5 ms", 5_000.0),
    (u64::MAX, "> 5 ms", f64::INFINITY),
];

/// High-resolution nanosecond latency tracker for sub-millisecond engine telemetry.
#[derive(Debug, Clone)]
pub struct LatencyTracker {
    started_at: Instant,
    samples_ns: Vec<u64>,
    max_reservoir: usize,
    total_count: u64,
    sum_ns: u128,
    min_ns: u64,
    max_ns: u64,
    sub_ms_count: u64,
    bucket_counts: [u64; 8],
}

impl Default for LatencyTracker {
    fn default() -> Self {
        Self::new(200_000)
    }
}

impl LatencyTracker {
    pub fn new(max_reservoir: usize) -> Self {
        Self {
            started_at: Instant::now(),
            samples_ns: Vec::with_capacity(max_reservoir.min(16_384)),
            max_reservoir: max_reservoir.max(1024),
            total_count: 0,
            sum_ns: 0,
            min_ns: u64::MAX,
            max_ns: 0,
            sub_ms_count: 0,
            bucket_counts: [0; 8],
        }
    }

    pub fn reset_clock(&mut self) {
        self.started_at = Instant::now();
    }

    #[inline]
    pub fn record_ns(&mut self, ns: u64) {
        self.total_count += 1;
        self.sum_ns += ns as u128;
        if ns < self.min_ns {
            self.min_ns = ns;
        }
        if ns > self.max_ns {
            self.max_ns = ns;
        }
        if ns < 1_000_000 {
            self.sub_ms_count += 1;
        }
        for (idx, (bound, _, _)) in BUCKET_BOUNDS_NS.iter().enumerate() {
            if ns <= *bound {
                self.bucket_counts[idx] += 1;
                break;
            }
        }
        if self.samples_ns.len() < self.max_reservoir {
            self.samples_ns.push(ns);
        } else {
            // Deterministic stride overwrite keeps recent & representative tail distribution without RNG overhead.
            let idx = (self.total_count as usize) % self.max_reservoir;
            self.samples_ns[idx] = ns;
        }
    }

    pub fn report(&self) -> LatencyReport {
        let elapsed_secs = self.started_at.elapsed().as_secs_f64().max(1e-9);
        if self.total_count == 0 {
            return LatencyReport {
                total_elapsed_ms: elapsed_secs * 1000.0,
                buckets: BUCKET_BOUNDS_NS
                    .iter()
                    .enumerate()
                    .map(|(i, (_, label, ub))| LatencyBucket {
                        label: (*label).to_string(),
                        upper_bound_us: if ub.is_finite() { *ub } else { 10_000.0 },
                        count: self.bucket_counts[i],
                    })
                    .collect(),
                ..Default::default()
            };
        }

        let mut sorted = self.samples_ns.clone();
        sorted.sort_unstable();
        let pct = |q: f64| -> f64 {
            let idx = ((sorted.len() as f64 - 1.0) * q).round() as usize;
            sorted[idx.min(sorted.len() - 1)] as f64 / 1_000.0
        };

        LatencyReport {
            sample_count: self.total_count,
            total_elapsed_ms: elapsed_secs * 1000.0,
            events_per_sec: self.total_count as f64 / elapsed_secs,
            min_us: self.min_ns as f64 / 1_000.0,
            mean_us: (self.sum_ns as f64 / self.total_count as f64) / 1_000.0,
            p50_us: pct(0.50),
            p95_us: pct(0.95),
            p99_us: pct(0.99),
            p999_us: pct(0.999),
            max_us: self.max_ns as f64 / 1_000.0,
            sub_ms_pct: (self.sub_ms_count as f64 / self.total_count as f64) * 100.0,
            buckets: BUCKET_BOUNDS_NS
                .iter()
                .enumerate()
                .map(|(i, (_, label, ub))| LatencyBucket {
                    label: (*label).to_string(),
                    upper_bound_us: if ub.is_finite() { *ub } else { 10_000.0 },
                    count: self.bucket_counts[i],
                })
                .collect(),
            ws_order_rtt_us: 0.0,
            order_transport: String::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_sub_ms_percentiles() {
        let mut tracker = LatencyTracker::new(1024);
        for i in 1..=100 {
            tracker.record_ns(i * 1_000); // 1us .. 100us
        }
        let rep = tracker.report();
        assert_eq!(rep.sample_count, 100);
        assert!((rep.p50_us - 50.0).abs() <= 1.5);
        assert!((rep.p99_us - 99.0).abs() <= 1.5);
        assert!((rep.sub_ms_pct - 100.0).abs() < 1e-6);
    }
}
