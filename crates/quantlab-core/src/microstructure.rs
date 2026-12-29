use crate::types::{MarketEvent, OrderBookSnapshot, Tick, TimestampNs};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

/// Real-time O(1) High-Frequency Market Microstructure snapshot for a symbol.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MicrostructureSnapshot {
    pub symbol: String,
    pub ts_ns: TimestampNs,
    pub bid: f64,
    pub ask: f64,
    pub bid_size: f64,
    pub ask_size: f64,
    pub mid_price: f64,
    /// Stoikov volume-weighted fair price: (bid * ask_sz + ask * bid_sz) / (bid_sz + ask_sz).
    pub microprice: f64,
    /// (microprice - mid_price) / mid_price * 10_000 (bps). Positive signals upward book pressure.
    pub microprice_div_bps: f64,
    /// Current bid-ask spread in basis points.
    pub spread_bps: f64,
    /// Top-of-book L1 Order Book Imbalance in [-1.0, +1.0].
    pub obi_l1: f64,
    /// Exponentially depth-weighted multi-level L2 Order Book Imbalance in [-1.0, +1.0].
    pub obi_l5: f64,
    /// Cont-Kukanov-Stoikov EWMA Order Flow Imbalance (raw queue delta units).
    pub ofi: f64,
    /// Scale-invariant Z-Score of Cont-Kukanov-Stoikov Order Flow Imbalance.
    pub ofi_zscore: f64,
    /// Lee-Ready / Quote-Rule signed aggressor Trade Flow Imbalance in [-1.0, +1.0].
    pub tfi: f64,
    /// Easley-Lopez de Prado-O'Hara Volume-Synchronized Probability of Informed Trading in [0.0, 1.0].
    pub vpin: f64,
    /// High-frequency EWMA tick-to-tick realized volatility in basis points.
    pub realized_vol_bps: f64,
    /// Rolling Kyle's Lambda price-impact estimator (bps move per unit volume).
    pub kyle_lambda: f64,
    /// Instantaneous EWMA event arrival frequency in Hz (ticks/sec).
    pub tick_rate_hz: f64,
    pub ticks_seen: u64,
}

impl Default for MicrostructureSnapshot {
    fn default() -> Self {
        Self {
            symbol: String::new(),
            ts_ns: 0,
            bid: 0.0,
            ask: 0.0,
            bid_size: 0.0,
            ask_size: 0.0,
            mid_price: 0.0,
            microprice: 0.0,
            microprice_div_bps: 0.0,
            spread_bps: 0.0,
            obi_l1: 0.0,
            obi_l5: 0.0,
            ofi: 0.0,
            ofi_zscore: 0.0,
            tfi: 0.0,
            vpin: 0.0,
            realized_vol_bps: 1.0,
            kyle_lambda: 0.0,
            tick_rate_hz: 0.0,
            ticks_seen: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SymbolMicrostructureTracker {
    symbol: String,
    prev_ts_ns: Option<TimestampNs>,
    prev_bid: f64,
    prev_ask: f64,
    prev_bid_size: f64,
    prev_ask_size: f64,
    prev_mid: f64,
    last_obi_l5: Option<f64>,

    ewma_ofi: f64,
    ewma_ofi_mean: f64,
    ewma_ofi_var: f64,

    ewma_buy_vol: f64,
    ewma_sell_vol: f64,

    ewma_ret_sq_bps: f64,
    ewma_kyle_num: f64,
    ewma_kyle_den: f64,
    ewma_dt_sec: f64,

    // VPIN rolling volume buckets
    vpin_bucket_target_vol: f64,
    cur_bucket_buy_vol: f64,
    cur_bucket_sell_vol: f64,
    vpin_buckets: VecDeque<f64>,
    vpin_sum: f64,

    latest: MicrostructureSnapshot,
}

impl SymbolMicrostructureTracker {
    pub fn new(symbol: &str) -> Self {
        let sym = symbol.trim().to_uppercase();
        Self {
            symbol: sym.clone(),
            prev_ts_ns: None,
            prev_bid: 0.0,
            prev_ask: 0.0,
            prev_bid_size: 0.0,
            prev_ask_size: 0.0,
            prev_mid: 0.0,
            last_obi_l5: None,
            ewma_ofi: 0.0,
            ewma_ofi_mean: 0.0,
            ewma_ofi_var: 1.0,
            ewma_buy_vol: 1e-6,
            ewma_sell_vol: 1e-6,
            ewma_ret_sq_bps: 1.0,
            ewma_kyle_num: 0.0,
            ewma_kyle_den: 1.0,
            ewma_dt_sec: 0.05,
            vpin_bucket_target_vol: 0.0,
            cur_bucket_buy_vol: 0.0,
            cur_bucket_sell_vol: 0.0,
            vpin_buckets: VecDeque::with_capacity(24),
            vpin_sum: 0.0,
            latest: MicrostructureSnapshot {
                symbol: sym,
                ..MicrostructureSnapshot::default()
            },
        }
    }

    pub fn update_orderbook(&mut self, ob: &OrderBookSnapshot) -> &MicrostructureSnapshot {
        let l5_weights = [1.0, 0.6065, 0.3679, 0.2231, 0.1353];
        let mut w_bid = 0.0;
        let mut w_ask = 0.0;
        for (i, lvl) in ob.bids.iter().take(5).enumerate() {
            w_bid += l5_weights[i] * lvl.size.max(0.0);
        }
        for (i, lvl) in ob.asks.iter().take(5).enumerate() {
            w_ask += l5_weights[i] * lvl.size.max(0.0);
        }
        let denom = w_bid + w_ask;
        if denom > 1e-12 {
            let obi5 = ((w_bid - w_ask) / denom).clamp(-1.0, 1.0);
            self.last_obi_l5 = Some(obi5);
            self.latest.obi_l5 = obi5;
        }

        if let (Some(b0), Some(a0)) = (ob.bids.first(), ob.asks.first()) {
            if b0.price > 0.0 && a0.price > 0.0 {
                let synth_tick = Tick {
                    symbol: self.symbol.clone(),
                    ts_ns: ob.ts_ns,
                    price: (b0.price + a0.price) * 0.5,
                    size: 0.0,
                    bid: b0.price,
                    ask: a0.price,
                    bid_size: b0.size,
                    ask_size: a0.size,
                };
                return self.update_tick(&synth_tick);
            }
        }
        &self.latest
    }

    pub fn update_tick(&mut self, tick: &Tick) -> &MicrostructureSnapshot {
        let bid = if tick.bid > 0.0 {
            tick.bid
        } else {
            tick.price * 0.99995
        };
        let ask = if tick.ask > 0.0 && tick.ask >= bid {
            tick.ask
        } else {
            bid.max(tick.price) * 1.00005
        };
        let bid_sz = tick.bid_size.max(1e-6);
        let ask_sz = tick.ask_size.max(1e-6);

        let mid = 0.5 * (bid + ask);
        let sz_sum = bid_sz + ask_sz;
        let microprice = (bid * ask_sz + ask * bid_sz) / sz_sum;
        let micro_div_bps = if mid > 0.0 {
            ((microprice - mid) / mid) * 10_000.0
        } else {
            0.0
        };
        let spread_bps = if mid > 0.0 {
            ((ask - bid).max(0.0) / mid) * 10_000.0
        } else {
            0.0
        };
        let obi_l1 = ((bid_sz - ask_sz) / sz_sum).clamp(-1.0, 1.0);
        let obi_l5 = self.last_obi_l5.unwrap_or(obi_l1);

        // Arrival rate (Hz)
        if let Some(prev_ts) = self.prev_ts_ns {
            let dt_ns = (tick.ts_ns - prev_ts).max(1_000); // floor 1 us
            let dt_sec = (dt_ns as f64) * 1e-9;
            self.ewma_dt_sec = 0.92 * self.ewma_dt_sec + 0.08 * dt_sec.min(10.0);
        }
        self.prev_ts_ns = Some(tick.ts_ns);
        let tick_rate_hz = if self.ewma_dt_sec > 1e-9 {
            (1.0 / self.ewma_dt_sec).min(1_000_000.0)
        } else {
            0.0
        };

        // Cont-Kukanov-Stoikov Order Flow Imbalance (OFI)
        let alpha_fast = 0.15;
        let alpha_slow = 0.03;
        if self.prev_bid > 0.0 && self.prev_ask > 0.0 {
            let delta_b = if bid >= self.prev_bid - 1e-12 {
                bid_sz
            } else {
                0.0
            } - if bid <= self.prev_bid + 1e-12 {
                self.prev_bid_size
            } else {
                0.0
            };
            let delta_a = if ask <= self.prev_ask + 1e-12 {
                ask_sz
            } else {
                0.0
            } - if ask >= self.prev_ask - 1e-12 {
                self.prev_ask_size
            } else {
                0.0
            };
            let e_n = delta_b - delta_a;
            self.ewma_ofi = (1.0 - alpha_fast) * self.ewma_ofi + alpha_fast * e_n;
            let diff = self.ewma_ofi - self.ewma_ofi_mean;
            self.ewma_ofi_mean += alpha_slow * diff;
            self.ewma_ofi_var = (1.0 - alpha_slow) * (self.ewma_ofi_var + alpha_slow * diff * diff);
        }
        let ofi_std = self.ewma_ofi_var.max(1e-9).sqrt();
        let ofi_zscore = ((self.ewma_ofi - self.ewma_ofi_mean) / ofi_std).clamp(-6.0, 6.0);

        // Realized high-frequency volatility & Kyle's Lambda
        let mut abs_ret_bps = 0.0;
        if self.prev_mid > 0.0 && mid > 0.0 {
            let ret_bps = ((mid - self.prev_mid) / self.prev_mid) * 10_000.0;
            abs_ret_bps = ret_bps.abs();
            self.ewma_ret_sq_bps = 0.94 * self.ewma_ret_sq_bps + 0.06 * (ret_bps * ret_bps);
        }
        let realized_vol_bps = self.ewma_ret_sq_bps.max(1e-6).sqrt();

        // Lee-Ready / Quote-Rule Trade Sign & VPIN Toxicity
        let trade_sz = tick.size.max(0.0);
        if trade_sz > 0.0 {
            if self.vpin_bucket_target_vol <= 0.0 {
                self.vpin_bucket_target_vol = (trade_sz * 12.0).max(1.0);
            } else {
                // Gently adapt bucket volume target during early stream
                if self.latest.ticks_seen < 100 {
                    self.vpin_bucket_target_vol =
                        0.95 * self.vpin_bucket_target_vol + 0.05 * (trade_sz * 12.0);
                }
            }

            let is_buy = if tick.price >= ask - 1e-12 {
                true
            } else if tick.price <= bid + 1e-12 {
                false
            } else if tick.price > mid {
                true
            } else if tick.price < mid {
                false
            } else {
                mid >= self.prev_mid
            };

            let (b_vol, s_vol) = if is_buy {
                (trade_sz, 0.0)
            } else {
                (0.0, trade_sz)
            };
            self.ewma_buy_vol = 0.90 * self.ewma_buy_vol + 0.10 * b_vol;
            self.ewma_sell_vol = 0.90 * self.ewma_sell_vol + 0.10 * s_vol;

            self.ewma_kyle_num = 0.95 * self.ewma_kyle_num + 0.05 * abs_ret_bps;
            self.ewma_kyle_den = 0.95 * self.ewma_kyle_den + 0.05 * trade_sz;

            self.cur_bucket_buy_vol += b_vol;
            self.cur_bucket_sell_vol += s_vol;
            let cur_tot = self.cur_bucket_buy_vol + self.cur_bucket_sell_vol;
            if cur_tot >= self.vpin_bucket_target_vol.max(1e-6) {
                let imb = (self.cur_bucket_buy_vol - self.cur_bucket_sell_vol).abs() / cur_tot;
                self.vpin_buckets.push_back(imb);
                self.vpin_sum += imb;
                if self.vpin_buckets.len() > 20 {
                    if let Some(old) = self.vpin_buckets.pop_front() {
                        self.vpin_sum = (self.vpin_sum - old).max(0.0);
                    }
                }
                self.cur_bucket_buy_vol = 0.0;
                self.cur_bucket_sell_vol = 0.0;
            }
        }

        let tfi_den = self.ewma_buy_vol + self.ewma_sell_vol;
        let tfi = if tfi_den > 1e-9 {
            ((self.ewma_buy_vol - self.ewma_sell_vol) / tfi_den).clamp(-1.0, 1.0)
        } else {
            0.0
        };

        let vpin = if !self.vpin_buckets.is_empty() {
            (self.vpin_sum / (self.vpin_buckets.len() as f64)).clamp(0.0, 1.0)
        } else {
            let cur_tot = self.cur_bucket_buy_vol + self.cur_bucket_sell_vol;
            if cur_tot > 1e-9 {
                ((self.cur_bucket_buy_vol - self.cur_bucket_sell_vol).abs() / cur_tot)
                    .clamp(0.0, 1.0)
            } else {
                0.0
            }
        };

        let kyle_lambda = if self.ewma_kyle_den > 1e-9 {
            self.ewma_kyle_num / self.ewma_kyle_den
        } else {
            0.0
        };

        self.prev_bid = bid;
        self.prev_ask = ask;
        self.prev_bid_size = bid_sz;
        self.prev_ask_size = ask_sz;
        self.prev_mid = mid;

        let next_ticks = self.latest.ticks_seen + 1;
        self.latest = MicrostructureSnapshot {
            symbol: self.symbol.clone(),
            ts_ns: tick.ts_ns,
            bid,
            ask,
            bid_size: bid_sz,
            ask_size: ask_sz,
            mid_price: mid,
            microprice,
            microprice_div_bps: micro_div_bps,
            spread_bps,
            obi_l1,
            obi_l5,
            ofi: self.ewma_ofi,
            ofi_zscore,
            tfi,
            vpin,
            realized_vol_bps,
            kyle_lambda,
            tick_rate_hz,
            ticks_seen: next_ticks,
        };
        &self.latest
    }

    pub fn snapshot(&self) -> &MicrostructureSnapshot {
        &self.latest
    }
}

#[derive(Debug, Default, Clone)]
pub struct MicrostructureRegistry {
    trackers: HashMap<String, SymbolMicrostructureTracker>,
}

impl MicrostructureRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update_event(&mut self, event: &MarketEvent) -> Option<MicrostructureSnapshot> {
        match event {
            MarketEvent::Tick(t) => Some(self.update_tick(t).clone()),
            MarketEvent::OrderBook(ob) => Some(self.update_orderbook(ob).clone()),
            MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => None,
            MarketEvent::Bar(b) => {
                // Synthesize basic L1 quote from OHLCV bar so hybrid strategies never see zeros
                let half_sp = (b.high - b.low).max(b.close * 0.0001) * 0.05;
                let t = Tick {
                    symbol: b.symbol.clone(),
                    ts_ns: b.ts_ns,
                    price: b.close,
                    size: b.volume.max(1.0),
                    bid: (b.close - half_sp).max(1e-8),
                    ask: b.close + half_sp,
                    bid_size: (b.volume * 0.5).max(1.0),
                    ask_size: (b.volume * 0.5).max(1.0),
                };
                Some(self.update_tick(&t).clone())
            }
        }
    }

    pub fn update_tick(&mut self, tick: &Tick) -> &MicrostructureSnapshot {
        let sym = tick.symbol.to_uppercase();
        self.trackers
            .entry(sym.clone())
            .or_insert_with(|| SymbolMicrostructureTracker::new(&sym))
            .update_tick(tick)
    }

    pub fn update_orderbook(&mut self, ob: &OrderBookSnapshot) -> &MicrostructureSnapshot {
        let sym = ob.symbol.to_uppercase();
        self.trackers
            .entry(sym.clone())
            .or_insert_with(|| SymbolMicrostructureTracker::new(&sym))
            .update_orderbook(ob)
    }

    pub fn get(&self, symbol: &str) -> Option<&MicrostructureSnapshot> {
        self.trackers
            .get(&symbol.to_uppercase())
            .map(|t| t.snapshot())
    }

    pub fn snapshot_all(&self) -> HashMap<String, MicrostructureSnapshot> {
        self.trackers
            .iter()
            .map(|(k, v)| (k.clone(), v.snapshot().clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_microprice_obi_ofi_and_vpin_accurately() {
        let mut reg = MicrostructureRegistry::new();
        // Heavy bid queue (90 vs 10) -> Microprice skews toward ask (100.09), OBI = +0.80
        let t1 = Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_000_000_000,
            price: 100.10,
            size: 5.0,
            bid: 100.00,
            ask: 100.10,
            bid_size: 90.0,
            ask_size: 10.0,
        };
        let s1 = reg.update_tick(&t1).clone();
        assert!((s1.mid_price - 100.05).abs() < 1e-9);
        assert!((s1.microprice - 100.09).abs() < 1e-9);
        assert!((s1.obi_l1 - 0.80).abs() < 1e-9);
        assert!(s1.microprice_div_bps > 3.5);

        // Next tick shifts bid higher and buys lift ask -> positive OFI & positive TFI
        for i in 1..30 {
            let t = Tick {
                symbol: "BTCUSDT".into(),
                ts_ns: 1_000_000_000 + i * 2_000_000, // 2ms cadence -> ~500 Hz
                price: 100.10 + (i as f64) * 0.01,
                size: 8.0,
                bid: 100.00 + (i as f64) * 0.01,
                ask: 100.10 + (i as f64) * 0.01,
                bid_size: 100.0,
                ask_size: 15.0,
            };
            reg.update_tick(&t);
        }
        let s_end = reg.get("BTCUSDT").unwrap();
        assert!(
            s_end.ofi > 0.0,
            "Expected positive OFI on upward bid shifts"
        );
        assert!(
            s_end.tfi > 0.5,
            "Expected positive TFI on ask-lifting trades"
        );
        assert!(
            s_end.vpin > 0.5,
            "Expected elevated VPIN on one-sided toxic flow"
        );
        assert!(s_end.tick_rate_hz > 100.0);
    }
}
