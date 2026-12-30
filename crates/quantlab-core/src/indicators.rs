use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

use crate::types::Bar;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndicatorValue {
    pub value: f64,
    pub ready: bool,
    pub auxiliary: HashMap<String, f64>,
}

impl IndicatorValue {
    pub fn simple(value: f64, ready: bool) -> Self {
        Self {
            value,
            ready,
            auxiliary: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndicatorDescriptor {
    pub code: String,
    pub name: String,
    pub category: String,
    pub overlay: bool,
    pub rhai_call: String,
    pub python_call: String,
    pub description: String,
}

pub fn list_supported_indicators() -> Vec<IndicatorDescriptor> {
    vec![
        IndicatorDescriptor {
            code: "sma".into(),
            name: "Simple Moving Average (SMA)".into(),
            category: "Trend".into(),
            overlay: true,
            rhai_call: "ctx.sma(sym, 20)".into(),
            python_call: "self.sma(sym, 20)".into(),
            description: "O(1) rolling arithmetic mean of price.".into(),
        },
        IndicatorDescriptor {
            code: "ema".into(),
            name: "Exponential Moving Average (EMA)".into(),
            category: "Trend".into(),
            overlay: true,
            rhai_call: "ctx.ema(sym, 20)".into(),
            python_call: "self.ema(sym, 20)".into(),
            description: "Exponentially weighted moving average.".into(),
        },
        IndicatorDescriptor {
            code: "dema".into(),
            name: "Double Exponential MA (DEMA)".into(),
            category: "Trend".into(),
            overlay: true,
            rhai_call: "ctx.dema(sym, 20)".into(),
            python_call: "self.dema(sym, 20)".into(),
            description: "Low-lag 2*EMA - EMA(EMA).".into(),
        },
        IndicatorDescriptor {
            code: "tema".into(),
            name: "Triple Exponential MA (TEMA)".into(),
            category: "Trend".into(),
            overlay: true,
            rhai_call: "ctx.tema(sym, 20)".into(),
            python_call: "self.tema(sym, 20)".into(),
            description: "Ultra-responsive triple smoothed EMA.".into(),
        },
        IndicatorDescriptor {
            code: "wma".into(),
            name: "Weighted Moving Average (WMA)".into(),
            category: "Trend".into(),
            overlay: true,
            rhai_call: "ctx.wma(sym, 20)".into(),
            python_call: "self.wma(sym, 20)".into(),
            description: "Linearly weighted moving average.".into(),
        },
        IndicatorDescriptor {
            code: "rsi".into(),
            name: "Wilder Relative Strength Index (RSI)".into(),
            category: "Momentum".into(),
            overlay: false,
            rhai_call: "ctx.rsi(sym, 14)".into(),
            python_call: "self.rsi(sym, 14)".into(),
            description: "Momentum oscillator [0, 100] with Wilder smoothing.".into(),
        },
        IndicatorDescriptor {
            code: "stoch".into(),
            name: "Stochastic Oscillator (%K / %D)".into(),
            category: "Momentum".into(),
            overlay: false,
            rhai_call: "ctx.stoch(sym, 14, 3)".into(),
            python_call: "self.stoch(sym, 14, 3)".into(),
            description: "Auxiliary fields: `k`, `d`.".into(),
        },
        IndicatorDescriptor {
            code: "willr".into(),
            name: "Williams %R".into(),
            category: "Momentum".into(),
            overlay: false,
            rhai_call: "ctx.willr(sym, 14)".into(),
            python_call: "self.willr(sym, 14)".into(),
            description: "Overbought/oversold oscillator [-100, 0].".into(),
        },
        IndicatorDescriptor {
            code: "cci".into(),
            name: "Commodity Channel Index (CCI)".into(),
            category: "Momentum".into(),
            overlay: false,
            rhai_call: "ctx.cci(sym, 20)".into(),
            python_call: "self.cci(sym, 20)".into(),
            description: "Mean absolute deviation normalized typical price.".into(),
        },
        IndicatorDescriptor {
            code: "roc".into(),
            name: "Rate of Change (ROC %)".into(),
            category: "Momentum".into(),
            overlay: false,
            rhai_call: "ctx.roc(sym, 12)".into(),
            python_call: "self.roc(sym, 12)".into(),
            description: "Percentage change over N bars.".into(),
        },
        IndicatorDescriptor {
            code: "mom".into(),
            name: "Momentum".into(),
            category: "Momentum".into(),
            overlay: false,
            rhai_call: "ctx.mom(sym, 10)".into(),
            python_call: "self.mom(sym, 10)".into(),
            description: "Raw price difference P_t - P_{t-N}.".into(),
        },
        IndicatorDescriptor {
            code: "macd".into(),
            name: "MACD (12, 26, 9)".into(),
            category: "Trend".into(),
            overlay: false,
            rhai_call: "ctx.macd(sym, 12, 26, 9)".into(),
            python_call: "self.macd(sym, 12, 26, 9)".into(),
            description: "Auxiliary fields: `macd`, `signal`, `histogram`.".into(),
        },
        IndicatorDescriptor {
            code: "bb".into(),
            name: "Bollinger Bands".into(),
            category: "Volatility".into(),
            overlay: true,
            rhai_call: "ctx.bb(sym, 20, 2.0)".into(),
            python_call: "self.bb(sym, 20, 2.0)".into(),
            description: "Auxiliary fields: `upper`, `middle`, `lower`, `std`, `percent_b`.".into(),
        },
        IndicatorDescriptor {
            code: "keltner".into(),
            name: "Keltner Channels".into(),
            category: "Volatility".into(),
            overlay: true,
            rhai_call: "ctx.keltner(sym, 20, 1.5)".into(),
            python_call: "self.keltner(sym, 20, 1.5)".into(),
            description: "EMA +/- k*ATR. Aux: `upper`, `middle`, `lower`.".into(),
        },
        IndicatorDescriptor {
            code: "donchian".into(),
            name: "Donchian Channels".into(),
            category: "Volatility".into(),
            overlay: true,
            rhai_call: "ctx.donchian(sym, 20)".into(),
            python_call: "self.donchian(sym, 20)".into(),
            description: "Rolling N-bar high/low channel. Aux: `upper`, `middle`, `lower`.".into(),
        },
        IndicatorDescriptor {
            code: "atr".into(),
            name: "Average True Range (ATR)".into(),
            category: "Volatility".into(),
            overlay: false,
            rhai_call: "ctx.atr(sym, 14)".into(),
            python_call: "self.atr(sym, 14)".into(),
            description: "Wilder smoothed true range volatility.".into(),
        },
        IndicatorDescriptor {
            code: "adx".into(),
            name: "Average Directional Index (ADX)".into(),
            category: "Trend".into(),
            overlay: false,
            rhai_call: "ctx.adx(sym, 14)".into(),
            python_call: "self.adx(sym, 14)".into(),
            description: "Trend strength [0, 100]. Aux: `plus_di`, `minus_di`.".into(),
        },
        IndicatorDescriptor {
            code: "stddev".into(),
            name: "Rolling Standard Deviation".into(),
            category: "Volatility".into(),
            overlay: false,
            rhai_call: "ctx.stddev(sym, 20)".into(),
            python_call: "self.stddev(sym, 20)".into(),
            description: "Rolling N-period price standard deviation.".into(),
        },
        IndicatorDescriptor {
            code: "vwap".into(),
            name: "Volume Weighted Average Price (VWAP)".into(),
            category: "Volume".into(),
            overlay: true,
            rhai_call: "ctx.vwap(sym)".into(),
            python_call: "self.vwap(sym)".into(),
            description:
                "Session-aware volume-weighted price (auto-resets on trading day boundary).".into(),
        },
        IndicatorDescriptor {
            code: "rolling_vwap".into(),
            name: "Rolling VWAP".into(),
            category: "Volume".into(),
            overlay: true,
            rhai_call: "ctx.rolling_vwap(sym, 20)".into(),
            python_call: "self.rolling_vwap(sym, 20)".into(),
            description: "Rolling N-bar volume-weighted average price.".into(),
        },
        IndicatorDescriptor {
            code: "obv".into(),
            name: "On-Balance Volume (OBV)".into(),
            category: "Volume".into(),
            overlay: false,
            rhai_call: "ctx.obv(sym)".into(),
            python_call: "self.obv(sym)".into(),
            description: "Signed cumulative volume flow.".into(),
        },
        IndicatorDescriptor {
            code: "zscore".into(),
            name: "Rolling Z-Score".into(),
            category: "Stat-Arb".into(),
            overlay: false,
            rhai_call: "ctx.zscore(sym, 20)".into(),
            python_call: "self.zscore(sym, 20)".into(),
            description: "(Price - RollingMean) / RollingStd for mean reversion.".into(),
        },
    ]
}

#[derive(Debug, Clone)]
pub struct Sma {
    period: usize,
    window: VecDeque<f64>,
    sum: f64,
}

impl Sma {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            window: VecDeque::with_capacity(p + 1),
            sum: 0.0,
        }
    }

    pub fn update(&mut self, value: f64) -> IndicatorValue {
        self.window.push_back(value);
        self.sum += value;
        if self.window.len() > self.period {
            if let Some(old) = self.window.pop_front() {
                self.sum -= old;
            }
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let ready = self.window.len() >= self.period;
        let avg = if self.window.is_empty() {
            0.0
        } else {
            self.sum / (self.window.len() as f64)
        };
        IndicatorValue::simple(avg, ready)
    }
}

#[derive(Debug, Clone)]
pub struct Ema {
    period: usize,
    alpha: f64,
    count: usize,
    value: f64,
}

impl Ema {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            alpha: 2.0 / (p as f64 + 1.0),
            count: 0,
            value: 0.0,
        }
    }

    pub fn update(&mut self, input: f64) -> IndicatorValue {
        self.count += 1;
        if self.count == 1 {
            self.value = input;
        } else {
            self.value = self.alpha * input + (1.0 - self.alpha) * self.value;
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.count >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct Dema {
    e1: Ema,
    e2: Ema,
    value: f64,
    ready: bool,
}

impl Dema {
    pub fn new(period: usize) -> Self {
        Self {
            e1: Ema::new(period),
            e2: Ema::new(period),
            value: 0.0,
            ready: false,
        }
    }

    pub fn update(&mut self, input: f64) -> IndicatorValue {
        let v1 = self.e1.update(input);
        let v2 = self.e2.update(v1.value);
        self.value = 2.0 * v1.value - v2.value;
        self.ready = v1.ready && v2.ready;
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.ready)
    }
}

#[derive(Debug, Clone)]
pub struct Tema {
    e1: Ema,
    e2: Ema,
    e3: Ema,
    value: f64,
    ready: bool,
}

impl Tema {
    pub fn new(period: usize) -> Self {
        Self {
            e1: Ema::new(period),
            e2: Ema::new(period),
            e3: Ema::new(period),
            value: 0.0,
            ready: false,
        }
    }

    pub fn update(&mut self, input: f64) -> IndicatorValue {
        let v1 = self.e1.update(input);
        let v2 = self.e2.update(v1.value);
        let v3 = self.e3.update(v2.value);
        self.value = 3.0 * (v1.value - v2.value) + v3.value;
        self.ready = v1.ready && v2.ready && v3.ready;
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.ready)
    }
}

#[derive(Debug, Clone)]
pub struct Wma {
    period: usize,
    window: VecDeque<f64>,
}

impl Wma {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            window: VecDeque::with_capacity(p + 1),
        }
    }

    pub fn update(&mut self, input: f64) -> IndicatorValue {
        self.window.push_back(input);
        if self.window.len() > self.period {
            self.window.pop_front();
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let n = self.window.len();
        if n == 0 {
            return IndicatorValue::simple(0.0, false);
        }
        let mut num = 0.0;
        let mut den = 0.0;
        for (i, v) in self.window.iter().enumerate() {
            let w = (i + 1) as f64;
            num += v * w;
            den += w;
        }
        IndicatorValue::simple(num / den, n >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct Rsi {
    period: usize,
    prev: Option<f64>,
    avg_gain: f64,
    avg_loss: f64,
    count: usize,
    value: f64,
}

impl Rsi {
    pub fn new(period: usize) -> Self {
        Self {
            period: period.max(1),
            prev: None,
            avg_gain: 0.0,
            avg_loss: 0.0,
            count: 0,
            value: 50.0,
        }
    }

    pub fn update(&mut self, price: f64) -> IndicatorValue {
        if let Some(prev) = self.prev {
            let delta = price - prev;
            let gain = delta.max(0.0);
            let loss = (-delta).max(0.0);
            self.count += 1;
            let p = self.period as f64;
            if self.count <= self.period {
                self.avg_gain += gain / p;
                self.avg_loss += loss / p;
            } else {
                self.avg_gain = (self.avg_gain * (p - 1.0) + gain) / p;
                self.avg_loss = (self.avg_loss * (p - 1.0) + loss) / p;
            }
            if self.count >= self.period {
                if self.avg_loss <= 1e-12 {
                    self.value = if self.avg_gain <= 1e-12 { 50.0 } else { 100.0 };
                } else {
                    let rs = self.avg_gain / self.avg_loss;
                    self.value = 100.0 - (100.0 / (1.0 + rs));
                }
            }
        }
        self.prev = Some(price);
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.count >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct Stochastic {
    period: usize,
    highs: VecDeque<f64>,
    lows: VecDeque<f64>,
    d_sma: Sma,
    k_val: f64,
    d_val: f64,
    ready: bool,
}

impl Stochastic {
    pub fn new(period: usize, d_period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            highs: VecDeque::with_capacity(p + 1),
            lows: VecDeque::with_capacity(p + 1),
            d_sma: Sma::new(d_period.max(1)),
            k_val: 50.0,
            d_val: 50.0,
            ready: false,
        }
    }

    pub fn update_bar(&mut self, high: f64, low: f64, close: f64) -> IndicatorValue {
        self.highs.push_back(high);
        self.lows.push_back(low);
        if self.highs.len() > self.period {
            self.highs.pop_front();
        }
        if self.lows.len() > self.period {
            self.lows.pop_front();
        }
        let hh = self.highs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let ll = self.lows.iter().copied().fold(f64::INFINITY, f64::min);
        self.k_val = if (hh - ll).abs() > 1e-12 {
            ((close - ll) / (hh - ll)) * 100.0
        } else {
            50.0
        };
        let d = self.d_sma.update(self.k_val);
        self.d_val = d.value;
        self.ready = self.highs.len() >= self.period && d.ready;
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let mut aux = HashMap::with_capacity(2);
        aux.insert("k".into(), self.k_val);
        aux.insert("d".into(), self.d_val);
        IndicatorValue {
            value: self.k_val,
            ready: self.ready,
            auxiliary: aux,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WilliamsR {
    period: usize,
    highs: VecDeque<f64>,
    lows: VecDeque<f64>,
    value: f64,
}

impl WilliamsR {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            highs: VecDeque::with_capacity(p + 1),
            lows: VecDeque::with_capacity(p + 1),
            value: -50.0,
        }
    }

    pub fn update_bar(&mut self, high: f64, low: f64, close: f64) -> IndicatorValue {
        self.highs.push_back(high);
        self.lows.push_back(low);
        if self.highs.len() > self.period {
            self.highs.pop_front();
        }
        if self.lows.len() > self.period {
            self.lows.pop_front();
        }
        let hh = self.highs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let ll = self.lows.iter().copied().fold(f64::INFINITY, f64::min);
        self.value = if (hh - ll).abs() > 1e-12 {
            ((hh - close) / (hh - ll)) * -100.0
        } else {
            -50.0
        };
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.highs.len() >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct Cci {
    period: usize,
    tp_window: VecDeque<f64>,
    value: f64,
}

impl Cci {
    pub fn new(period: usize) -> Self {
        let p = period.max(2);
        Self {
            period: p,
            tp_window: VecDeque::with_capacity(p + 1),
            value: 0.0,
        }
    }

    pub fn update_bar(&mut self, high: f64, low: f64, close: f64) -> IndicatorValue {
        let tp = (high + low + close) / 3.0;
        self.tp_window.push_back(tp);
        if self.tp_window.len() > self.period {
            self.tp_window.pop_front();
        }
        let n = self.tp_window.len() as f64;
        let mean = self.tp_window.iter().sum::<f64>() / n;
        let mad = self.tp_window.iter().map(|x| (x - mean).abs()).sum::<f64>() / n;
        self.value = if mad > 1e-12 {
            (tp - mean) / (0.015 * mad)
        } else {
            0.0
        };
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.tp_window.len() >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct Roc {
    period: usize,
    window: VecDeque<f64>,
    value: f64,
}

impl Roc {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            window: VecDeque::with_capacity(p + 2),
            value: 0.0,
        }
    }

    pub fn update(&mut self, price: f64) -> IndicatorValue {
        if self.window.len() >= self.period {
            if let Some(&old) = self.window.front() {
                if old.abs() > 1e-12 {
                    self.value = ((price - old) / old) * 100.0;
                }
            }
        }
        self.window.push_back(price);
        if self.window.len() > self.period {
            self.window.pop_front();
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.window.len() >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct Momentum {
    period: usize,
    window: VecDeque<f64>,
    value: f64,
}

impl Momentum {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            window: VecDeque::with_capacity(p + 2),
            value: 0.0,
        }
    }

    pub fn update(&mut self, price: f64) -> IndicatorValue {
        if self.window.len() >= self.period {
            if let Some(&old) = self.window.front() {
                self.value = price - old;
            }
        }
        self.window.push_back(price);
        if self.window.len() > self.period {
            self.window.pop_front();
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.window.len() >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct BollingerBands {
    period: usize,
    k: f64,
    window: VecDeque<f64>,
    sum: f64,
    sum_sq: f64,
    last: f64,
}

impl BollingerBands {
    pub fn new(period: usize, k: f64) -> Self {
        let p = period.max(2);
        Self {
            period: p,
            k,
            window: VecDeque::with_capacity(p + 1),
            sum: 0.0,
            sum_sq: 0.0,
            last: 0.0,
        }
    }

    pub fn update(&mut self, value: f64) -> IndicatorValue {
        self.last = value;
        self.window.push_back(value);
        self.sum += value;
        self.sum_sq += value * value;
        if self.window.len() > self.period {
            if let Some(old) = self.window.pop_front() {
                self.sum -= old;
                self.sum_sq -= old * old;
            }
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let n = self.window.len() as f64;
        if n == 0.0 {
            return IndicatorValue::simple(0.0, false);
        }
        let mean = self.sum / n;
        let var = ((self.sum_sq / n) - mean * mean).max(0.0);
        let std = var.sqrt();
        let upper = mean + self.k * std;
        let lower = mean - self.k * std;
        let pct_b = if (upper - lower).abs() > 1e-12 {
            (self.last - lower) / (upper - lower)
        } else {
            0.5
        };
        let mut aux = HashMap::with_capacity(5);
        aux.insert("middle".into(), mean);
        aux.insert("upper".into(), upper);
        aux.insert("lower".into(), lower);
        aux.insert("std".into(), std);
        aux.insert("percent_b".into(), pct_b);
        IndicatorValue {
            value: mean,
            ready: self.window.len() >= self.period,
            auxiliary: aux,
        }
    }
}

#[derive(Debug, Clone)]
pub struct KeltnerChannels {
    ema: Ema,
    atr: Atr,
    mult: f64,
}

impl KeltnerChannels {
    pub fn new(period: usize, mult: f64) -> Self {
        Self {
            ema: Ema::new(period),
            atr: Atr::new(period),
            mult,
        }
    }

    pub fn update_bar(&mut self, high: f64, low: f64, close: f64) -> IndicatorValue {
        self.ema.update(close);
        self.atr.update_bar(high, low, close);
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let e = self.ema.current();
        let a = self.atr.current();
        let upper = e.value + self.mult * a.value;
        let lower = e.value - self.mult * a.value;
        let mut aux = HashMap::with_capacity(3);
        aux.insert("middle".into(), e.value);
        aux.insert("upper".into(), upper);
        aux.insert("lower".into(), lower);
        IndicatorValue {
            value: e.value,
            ready: e.ready && a.ready,
            auxiliary: aux,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DonchianChannels {
    period: usize,
    highs: VecDeque<f64>,
    lows: VecDeque<f64>,
}

impl DonchianChannels {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            highs: VecDeque::with_capacity(p + 1),
            lows: VecDeque::with_capacity(p + 1),
        }
    }

    pub fn update_bar(&mut self, high: f64, low: f64) -> IndicatorValue {
        self.highs.push_back(high);
        self.lows.push_back(low);
        if self.highs.len() > self.period {
            self.highs.pop_front();
        }
        if self.lows.len() > self.period {
            self.lows.pop_front();
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        if self.highs.is_empty() {
            return IndicatorValue::simple(0.0, false);
        }
        let upper = self.highs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let lower = self.lows.iter().copied().fold(f64::INFINITY, f64::min);
        let middle = 0.5 * (upper + lower);
        let mut aux = HashMap::with_capacity(3);
        aux.insert("upper".into(), upper);
        aux.insert("lower".into(), lower);
        aux.insert("middle".into(), middle);
        IndicatorValue {
            value: middle,
            ready: self.highs.len() >= self.period,
            auxiliary: aux,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Macd {
    fast: Ema,
    slow: Ema,
    signal: Ema,
    macd_line: f64,
    signal_line: f64,
    histogram: f64,
    ready: bool,
}

impl Macd {
    pub fn new(fast: usize, slow: usize, signal: usize) -> Self {
        Self {
            fast: Ema::new(fast),
            slow: Ema::new(slow),
            signal: Ema::new(signal),
            macd_line: 0.0,
            signal_line: 0.0,
            histogram: 0.0,
            ready: false,
        }
    }

    pub fn update(&mut self, price: f64) -> IndicatorValue {
        let f = self.fast.update(price);
        let s = self.slow.update(price);
        self.macd_line = f.value - s.value;
        let sig = self.signal.update(self.macd_line);
        self.signal_line = sig.value;
        self.histogram = self.macd_line - self.signal_line;
        self.ready = f.ready && s.ready && sig.ready;
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let mut aux = HashMap::with_capacity(3);
        aux.insert("macd".into(), self.macd_line);
        aux.insert("signal".into(), self.signal_line);
        aux.insert("histogram".into(), self.histogram);
        IndicatorValue {
            value: self.macd_line,
            ready: self.ready,
            auxiliary: aux,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Atr {
    period: usize,
    prev_close: Option<f64>,
    count: usize,
    value: f64,
}

impl Atr {
    pub fn new(period: usize) -> Self {
        Self {
            period: period.max(1),
            prev_close: None,
            count: 0,
            value: 0.0,
        }
    }

    pub fn update_bar(&mut self, high: f64, low: f64, close: f64) -> IndicatorValue {
        let tr = match self.prev_close {
            Some(pc) => (high - low).max((high - pc).abs()).max((low - pc).abs()),
            None => high - low,
        };
        self.prev_close = Some(close);
        self.count += 1;
        let p = self.period as f64;
        if self.count <= self.period {
            self.value += tr / p;
        } else {
            self.value = (self.value * (p - 1.0) + tr) / p;
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.count >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct Adx {
    period: usize,
    prev_high: Option<f64>,
    prev_low: Option<f64>,
    prev_close: Option<f64>,
    sm_tr: f64,
    sm_plus_dm: f64,
    sm_minus_dm: f64,
    adx_val: f64,
    plus_di: f64,
    minus_di: f64,
    count: usize,
}

impl Adx {
    pub fn new(period: usize) -> Self {
        Self {
            period: period.max(2),
            prev_high: None,
            prev_low: None,
            prev_close: None,
            sm_tr: 0.0,
            sm_plus_dm: 0.0,
            sm_minus_dm: 0.0,
            adx_val: 0.0,
            plus_di: 0.0,
            minus_di: 0.0,
            count: 0,
        }
    }

    pub fn update_bar(&mut self, high: f64, low: f64, close: f64) -> IndicatorValue {
        if let (Some(ph), Some(pl), Some(pc)) = (self.prev_high, self.prev_low, self.prev_close) {
            let up = high - ph;
            let dn = pl - low;
            let plus_dm = if up > dn && up > 0.0 { up } else { 0.0 };
            let minus_dm = if dn > up && dn > 0.0 { dn } else { 0.0 };
            let tr = (high - low).max((high - pc).abs()).max((low - pc).abs());
            self.count += 1;
            let p = self.period as f64;
            if self.count <= self.period {
                self.sm_tr += tr;
                self.sm_plus_dm += plus_dm;
                self.sm_minus_dm += minus_dm;
            } else {
                self.sm_tr = self.sm_tr - (self.sm_tr / p) + tr;
                self.sm_plus_dm = self.sm_plus_dm - (self.sm_plus_dm / p) + plus_dm;
                self.sm_minus_dm = self.sm_minus_dm - (self.sm_minus_dm / p) + minus_dm;
            }
            if self.sm_tr > 1e-12 {
                self.plus_di = 100.0 * (self.sm_plus_dm / self.sm_tr);
                self.minus_di = 100.0 * (self.sm_minus_dm / self.sm_tr);
            }
            let di_sum = self.plus_di + self.minus_di;
            let dx = if di_sum > 1e-12 {
                100.0 * ((self.plus_di - self.minus_di).abs() / di_sum)
            } else {
                0.0
            };
            if self.count == self.period {
                self.adx_val = dx;
            } else if self.count > self.period {
                self.adx_val = (self.adx_val * (p - 1.0) + dx) / p;
            }
        }
        self.prev_high = Some(high);
        self.prev_low = Some(low);
        self.prev_close = Some(close);
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let mut aux = HashMap::with_capacity(2);
        aux.insert("plus_di".into(), self.plus_di);
        aux.insert("minus_di".into(), self.minus_di);
        IndicatorValue {
            value: self.adx_val,
            ready: self.count >= self.period * 2,
            auxiliary: aux,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StdDev {
    period: usize,
    window: VecDeque<f64>,
    sum: f64,
    sum_sq: f64,
}

impl StdDev {
    pub fn new(period: usize) -> Self {
        let p = period.max(2);
        Self {
            period: p,
            window: VecDeque::with_capacity(p + 1),
            sum: 0.0,
            sum_sq: 0.0,
        }
    }

    pub fn update(&mut self, value: f64) -> IndicatorValue {
        self.window.push_back(value);
        self.sum += value;
        self.sum_sq += value * value;
        if self.window.len() > self.period {
            if let Some(old) = self.window.pop_front() {
                self.sum -= old;
                self.sum_sq -= old * old;
            }
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let n = self.window.len() as f64;
        if n < 2.0 {
            return IndicatorValue::simple(0.0, false);
        }
        let mean = self.sum / n;
        let var = ((self.sum_sq / n) - mean * mean).max(0.0);
        IndicatorValue::simple(var.sqrt(), self.window.len() >= self.period)
    }
}

#[derive(Debug, Clone)]
pub struct ZScore {
    period: usize,
    window: VecDeque<f64>,
    sum: f64,
    sum_sq: f64,
    last: f64,
}

impl ZScore {
    pub fn new(period: usize) -> Self {
        let p = period.max(2);
        Self {
            period: p,
            window: VecDeque::with_capacity(p + 1),
            sum: 0.0,
            sum_sq: 0.0,
            last: 0.0,
        }
    }

    pub fn update(&mut self, value: f64) -> IndicatorValue {
        self.last = value;
        self.window.push_back(value);
        self.sum += value;
        self.sum_sq += value * value;
        if self.window.len() > self.period {
            if let Some(old) = self.window.pop_front() {
                self.sum -= old;
                self.sum_sq -= old * old;
            }
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let n = self.window.len() as f64;
        if n < 2.0 {
            return IndicatorValue::simple(0.0, false);
        }
        let mean = self.sum / n;
        let std = ((self.sum_sq / n) - mean * mean).max(0.0).sqrt();
        let z = if std > 1e-12 {
            (self.last - mean) / std
        } else {
            0.0
        };
        IndicatorValue::simple(z, self.window.len() >= self.period)
    }
}

const DAY_NS: i64 = 86_400_000_000_000;

/// Session-aware VWAP that resets automatically on each UTC/exchange trading day boundary
/// (with optional `session_offset_secs` or timezone-aware `ExchangeCalendar` alignment).
#[derive(Debug, Clone)]
pub struct Vwap {
    cum_pv: f64,
    cum_vol: f64,
    session_offset_ns: i64,
    calendar: Option<crate::calendar::ExchangeCalendar>,
    current_session_day: Option<i64>,
}

impl Vwap {
    pub fn new() -> Self {
        Self::with_session_offset_secs(0)
    }

    pub fn with_session_offset_secs(offset_secs: i64) -> Self {
        Self {
            cum_pv: 0.0,
            cum_vol: 0.0,
            session_offset_ns: offset_secs.saturating_mul(1_000_000_000),
            calendar: None,
            current_session_day: None,
        }
    }

    pub fn with_calendar(calendar: crate::calendar::ExchangeCalendar) -> Self {
        let mut v = Self::new();
        v.calendar = Some(calendar);
        v
    }

    pub fn reset(&mut self) {
        self.cum_pv = 0.0;
        self.cum_vol = 0.0;
    }

    pub fn update_with_ts(&mut self, ts_ns: i64, price: f64, volume: f64) -> IndicatorValue {
        if ts_ns > 0 {
            let day = match self.calendar {
                Some(cal) => cal.session_day_key(ts_ns),
                None => (ts_ns - self.session_offset_ns).div_euclid(DAY_NS),
            };
            if let Some(cur) = self.current_session_day {
                if day != cur {
                    self.reset();
                }
            }
            self.current_session_day = Some(day);
        }
        self.update(price, volume)
    }

    pub fn update(&mut self, price: f64, volume: f64) -> IndicatorValue {
        let vol = volume.max(0.0);
        self.cum_pv += price * vol;
        self.cum_vol += vol;
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let val = if self.cum_vol > 0.0 {
            self.cum_pv / self.cum_vol
        } else {
            0.0
        };
        IndicatorValue::simple(val, self.cum_vol > 0.0)
    }
}

impl Default for Vwap {
    fn default() -> Self {
        Self::new()
    }
}

/// Rolling fixed-window VWAP over the last `period` bars/observations.
#[derive(Debug, Clone)]
pub struct RollingVwap {
    period: usize,
    window: VecDeque<(f64, f64)>,
    sum_pv: f64,
    sum_vol: f64,
}

impl RollingVwap {
    pub fn new(period: usize) -> Self {
        let p = period.max(1);
        Self {
            period: p,
            window: VecDeque::with_capacity(p + 1),
            sum_pv: 0.0,
            sum_vol: 0.0,
        }
    }

    pub fn update(&mut self, price: f64, volume: f64) -> IndicatorValue {
        let vol = volume.max(0.0);
        let pv = price * vol;
        self.window.push_back((pv, vol));
        self.sum_pv += pv;
        self.sum_vol += vol;
        if self.window.len() > self.period {
            if let Some((old_pv, old_vol)) = self.window.pop_front() {
                self.sum_pv -= old_pv;
                self.sum_vol -= old_vol;
            }
        }
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        let val = if self.sum_vol > 0.0 {
            self.sum_pv / self.sum_vol
        } else {
            0.0
        };
        IndicatorValue::simple(val, self.window.len() >= self.period && self.sum_vol > 0.0)
    }
}

#[derive(Debug, Clone)]
pub struct Obv {
    prev_close: Option<f64>,
    value: f64,
    ready: bool,
}

impl Obv {
    pub fn new() -> Self {
        Self {
            prev_close: None,
            value: 0.0,
            ready: false,
        }
    }

    pub fn update(&mut self, close: f64, volume: f64) -> IndicatorValue {
        if let Some(pc) = self.prev_close {
            if close > pc {
                self.value += volume;
            } else if close < pc {
                self.value -= volume;
            }
            self.ready = true;
        }
        self.prev_close = Some(close);
        self.current()
    }

    pub fn current(&self) -> IndicatorValue {
        IndicatorValue::simple(self.value, self.ready)
    }
}

impl Default for Obv {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
enum IndicatorSlot {
    Sma(Sma),
    Ema(Ema),
    Dema(Dema),
    Tema(Tema),
    Wma(Wma),
    Rsi(Rsi),
    Stoch(Stochastic),
    WillR(WilliamsR),
    Cci(Cci),
    Roc(Roc),
    Mom(Momentum),
    Bb(BollingerBands),
    Keltner(KeltnerChannels),
    Donchian(DonchianChannels),
    Macd(Macd),
    Atr(Atr),
    Adx(Adx),
    StdDev(StdDev),
    ZScore(ZScore),
    Vwap(Vwap),
    RollingVwap(RollingVwap),
    Obv(Obv),
}

impl IndicatorSlot {
    fn update_bar(&mut self, bar: &Bar) {
        match self {
            IndicatorSlot::Sma(s) => {
                s.update(bar.close);
            }
            IndicatorSlot::Ema(e) => {
                e.update(bar.close);
            }
            IndicatorSlot::Dema(d) => {
                d.update(bar.close);
            }
            IndicatorSlot::Tema(t) => {
                t.update(bar.close);
            }
            IndicatorSlot::Wma(w) => {
                w.update(bar.close);
            }
            IndicatorSlot::Rsi(r) => {
                r.update(bar.close);
            }
            IndicatorSlot::Stoch(st) => {
                st.update_bar(bar.high, bar.low, bar.close);
            }
            IndicatorSlot::WillR(wr) => {
                wr.update_bar(bar.high, bar.low, bar.close);
            }
            IndicatorSlot::Cci(c) => {
                c.update_bar(bar.high, bar.low, bar.close);
            }
            IndicatorSlot::Roc(r) => {
                r.update(bar.close);
            }
            IndicatorSlot::Mom(m) => {
                m.update(bar.close);
            }
            IndicatorSlot::Bb(b) => {
                b.update(bar.close);
            }
            IndicatorSlot::Keltner(k) => {
                k.update_bar(bar.high, bar.low, bar.close);
            }
            IndicatorSlot::Donchian(dc) => {
                dc.update_bar(bar.high, bar.low);
            }
            IndicatorSlot::Macd(m) => {
                m.update(bar.close);
            }
            IndicatorSlot::Atr(a) => {
                a.update_bar(bar.high, bar.low, bar.close);
            }
            IndicatorSlot::Adx(adx) => {
                adx.update_bar(bar.high, bar.low, bar.close);
            }
            IndicatorSlot::StdDev(sd) => {
                sd.update(bar.close);
            }
            IndicatorSlot::ZScore(zs) => {
                zs.update(bar.close);
            }
            IndicatorSlot::Vwap(v) => {
                v.update_with_ts(
                    bar.ts_ns,
                    (bar.high + bar.low + bar.close) / 3.0,
                    bar.volume,
                );
            }
            IndicatorSlot::RollingVwap(rv) => {
                rv.update((bar.high + bar.low + bar.close) / 3.0, bar.volume);
            }
            IndicatorSlot::Obv(o) => {
                o.update(bar.close, bar.volume);
            }
        }
    }

    fn update_price(&mut self, price: f64, volume: f64) {
        let synthetic = Bar {
            symbol: String::new(),
            ts_ns: 0,
            open: price,
            high: price,
            low: price,
            close: price,
            volume,
        };
        self.update_bar(&synthetic);
    }

    fn current(&self) -> IndicatorValue {
        match self {
            IndicatorSlot::Sma(s) => s.current(),
            IndicatorSlot::Ema(e) => e.current(),
            IndicatorSlot::Dema(d) => d.current(),
            IndicatorSlot::Tema(t) => t.current(),
            IndicatorSlot::Wma(w) => w.current(),
            IndicatorSlot::Rsi(r) => r.current(),
            IndicatorSlot::Stoch(st) => st.current(),
            IndicatorSlot::WillR(wr) => wr.current(),
            IndicatorSlot::Cci(c) => c.current(),
            IndicatorSlot::Roc(r) => r.current(),
            IndicatorSlot::Mom(m) => m.current(),
            IndicatorSlot::Bb(b) => b.current(),
            IndicatorSlot::Keltner(k) => k.current(),
            IndicatorSlot::Donchian(dc) => dc.current(),
            IndicatorSlot::Macd(m) => m.current(),
            IndicatorSlot::Atr(a) => a.current(),
            IndicatorSlot::Adx(adx) => adx.current(),
            IndicatorSlot::StdDev(sd) => sd.current(),
            IndicatorSlot::ZScore(zs) => zs.current(),
            IndicatorSlot::Vwap(v) => v.current(),
            IndicatorSlot::RollingVwap(rv) => rv.current(),
            IndicatorSlot::Obv(o) => o.current(),
        }
    }
}

/// Manages streaming per-symbol indicators updated natively in Rust in O(1) per market event.
#[derive(Debug, Default, Clone)]
pub struct IndicatorRegistry {
    slots: HashMap<String, (String, IndicatorSlot)>,
    external_values: HashMap<String, IndicatorValue>,
}

impl IndicatorRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty() && self.external_values.is_empty()
    }

    fn insert_slot(&mut self, key: String, symbol: &str, slot: IndicatorSlot) -> String {
        self.slots
            .entry(key.clone())
            .or_insert_with(|| (symbol.to_uppercase(), slot));
        key
    }

    pub fn register_sma(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("sma:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Sma(Sma::new(period)),
        )
    }
    pub fn register_ema(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("ema:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Ema(Ema::new(period)),
        )
    }
    pub fn register_dema(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("dema:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Dema(Dema::new(period)),
        )
    }
    pub fn register_tema(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("tema:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Tema(Tema::new(period)),
        )
    }
    pub fn register_wma(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("wma:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Wma(Wma::new(period)),
        )
    }
    pub fn register_rsi(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("rsi:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Rsi(Rsi::new(period)),
        )
    }
    pub fn register_stoch(&mut self, symbol: &str, period: usize, d_period: usize) -> String {
        self.insert_slot(
            format!("stoch:{}:{}:{}", symbol.to_uppercase(), period, d_period),
            symbol,
            IndicatorSlot::Stoch(Stochastic::new(period, d_period)),
        )
    }
    pub fn register_willr(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("willr:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::WillR(WilliamsR::new(period)),
        )
    }
    pub fn register_cci(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("cci:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Cci(Cci::new(period)),
        )
    }
    pub fn register_roc(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("roc:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Roc(Roc::new(period)),
        )
    }
    pub fn register_mom(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("mom:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Mom(Momentum::new(period)),
        )
    }
    pub fn register_bb(&mut self, symbol: &str, period: usize, k: f64) -> String {
        self.insert_slot(
            format!("bb:{}:{}:{:.2}", symbol.to_uppercase(), period, k),
            symbol,
            IndicatorSlot::Bb(BollingerBands::new(period, k)),
        )
    }
    pub fn register_keltner(&mut self, symbol: &str, period: usize, mult: f64) -> String {
        self.insert_slot(
            format!("keltner:{}:{}:{:.2}", symbol.to_uppercase(), period, mult),
            symbol,
            IndicatorSlot::Keltner(KeltnerChannels::new(period, mult)),
        )
    }
    pub fn register_donchian(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("donchian:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Donchian(DonchianChannels::new(period)),
        )
    }
    pub fn register_macd(
        &mut self,
        symbol: &str,
        fast: usize,
        slow: usize,
        signal: usize,
    ) -> String {
        self.insert_slot(
            format!(
                "macd:{}:{}:{}:{}",
                symbol.to_uppercase(),
                fast,
                slow,
                signal
            ),
            symbol,
            IndicatorSlot::Macd(Macd::new(fast, slow, signal)),
        )
    }
    pub fn register_atr(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("atr:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Atr(Atr::new(period)),
        )
    }
    pub fn register_adx(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("adx:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::Adx(Adx::new(period)),
        )
    }
    pub fn register_stddev(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("stddev:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::StdDev(StdDev::new(period)),
        )
    }
    pub fn register_zscore(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("zscore:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::ZScore(ZScore::new(period)),
        )
    }
    pub fn register_vwap(&mut self, symbol: &str) -> String {
        self.insert_slot(
            format!("vwap:{}", symbol.to_uppercase()),
            symbol,
            IndicatorSlot::Vwap(Vwap::new()),
        )
    }
    pub fn register_vwap_with_session_offset(&mut self, symbol: &str, offset_secs: i64) -> String {
        self.insert_slot(
            format!("vwap:{}", symbol.to_uppercase()),
            symbol,
            IndicatorSlot::Vwap(Vwap::with_session_offset_secs(offset_secs)),
        )
    }
    pub fn register_vwap_with_calendar(
        &mut self,
        symbol: &str,
        calendar: crate::calendar::ExchangeCalendar,
    ) -> String {
        self.insert_slot(
            format!("vwap:{}", symbol.to_uppercase()),
            symbol,
            IndicatorSlot::Vwap(Vwap::with_calendar(calendar)),
        )
    }
    /// Aligns all registered session-resetting VWAP indicators to `calendar`.
    pub fn set_calendar(&mut self, calendar: crate::calendar::ExchangeCalendar) {
        for (_, slot) in self.slots.values_mut() {
            if let IndicatorSlot::Vwap(ref mut v) = slot {
                v.calendar = Some(calendar);
            }
        }
    }
    /// Removes all indicator slots associated with `symbol` (e.g., on dynamic universe eviction or delisting).
    pub fn remove_symbol(&mut self, symbol: &str) -> usize {
        let sym = symbol.trim().to_uppercase();
        let before = self.slots.len();
        self.slots.retain(|_, (s, _)| s != &sym);
        before.saturating_sub(self.slots.len())
    }

    /// Rescales price-denominated indicator state by `factor` (e.g. dividend ex-date adjustment)
    /// without altering volume accumulators.
    pub fn apply_price_factor(&mut self, symbol: &str, factor: f64) {
        if !factor.is_finite() || factor <= 0.0 {
            return;
        }
        let sym = symbol.trim().to_uppercase();
        let scale_dq = |dq: &mut VecDeque<f64>, f: f64| {
            for v in dq.iter_mut() {
                *v *= f;
            }
        };
        let scale_ema = |e: &mut Ema, f: f64| {
            e.value *= f;
        };
        for (slot_sym, slot) in self.slots.values_mut() {
            if *slot_sym != sym {
                continue;
            }
            match slot {
                IndicatorSlot::Sma(s) => {
                    scale_dq(&mut s.window, factor);
                    s.sum *= factor;
                }
                IndicatorSlot::Ema(e) => scale_ema(e, factor),
                IndicatorSlot::Dema(d) => {
                    scale_ema(&mut d.e1, factor);
                    scale_ema(&mut d.e2, factor);
                    d.value *= factor;
                }
                IndicatorSlot::Tema(t) => {
                    scale_ema(&mut t.e1, factor);
                    scale_ema(&mut t.e2, factor);
                    scale_ema(&mut t.e3, factor);
                    t.value *= factor;
                }
                IndicatorSlot::Wma(w) => scale_dq(&mut w.window, factor),
                IndicatorSlot::Rsi(r) => {
                    if let Some(ref mut p) = r.prev {
                        *p *= factor;
                    }
                    r.avg_gain *= factor;
                    r.avg_loss *= factor;
                }
                IndicatorSlot::Stoch(st) => {
                    scale_dq(&mut st.highs, factor);
                    scale_dq(&mut st.lows, factor);
                }
                IndicatorSlot::WillR(wr) => {
                    scale_dq(&mut wr.highs, factor);
                    scale_dq(&mut wr.lows, factor);
                }
                IndicatorSlot::Cci(c) => scale_dq(&mut c.tp_window, factor),
                IndicatorSlot::Roc(r) => scale_dq(&mut r.window, factor),
                IndicatorSlot::Mom(m) => {
                    scale_dq(&mut m.window, factor);
                    m.value *= factor;
                }
                IndicatorSlot::Bb(b) => {
                    scale_dq(&mut b.window, factor);
                    b.sum *= factor;
                    b.sum_sq *= factor * factor;
                    b.last *= factor;
                }
                IndicatorSlot::Keltner(k) => {
                    scale_ema(&mut k.ema, factor);
                    if let Some(ref mut pc) = k.atr.prev_close {
                        *pc *= factor;
                    }
                    k.atr.value *= factor;
                }
                IndicatorSlot::Donchian(dc) => {
                    scale_dq(&mut dc.highs, factor);
                    scale_dq(&mut dc.lows, factor);
                }
                IndicatorSlot::Macd(m) => {
                    scale_ema(&mut m.fast, factor);
                    scale_ema(&mut m.slow, factor);
                    scale_ema(&mut m.signal, factor);
                    m.macd_line *= factor;
                    m.signal_line *= factor;
                    m.histogram *= factor;
                }
                IndicatorSlot::Atr(a) => {
                    if let Some(ref mut pc) = a.prev_close {
                        *pc *= factor;
                    }
                    a.value *= factor;
                }
                IndicatorSlot::Adx(adx) => {
                    if let Some(ref mut ph) = adx.prev_high {
                        *ph *= factor;
                    }
                    if let Some(ref mut pl) = adx.prev_low {
                        *pl *= factor;
                    }
                    if let Some(ref mut pc) = adx.prev_close {
                        *pc *= factor;
                    }
                    adx.sm_tr *= factor;
                    adx.sm_plus_dm *= factor;
                    adx.sm_minus_dm *= factor;
                }
                IndicatorSlot::StdDev(sd) => {
                    scale_dq(&mut sd.window, factor);
                    sd.sum *= factor;
                    sd.sum_sq *= factor * factor;
                }
                IndicatorSlot::ZScore(zs) => {
                    scale_dq(&mut zs.window, factor);
                    zs.sum *= factor;
                    zs.sum_sq *= factor * factor;
                    zs.last *= factor;
                }
                IndicatorSlot::Vwap(v) => {
                    // Price scales by factor while volume stays unchanged, so PV scales by factor.
                    v.cum_pv *= factor;
                }
                IndicatorSlot::RollingVwap(rv) => {
                    for (pv, _) in rv.window.iter_mut() {
                        *pv *= factor;
                    }
                    rv.sum_pv *= factor;
                }
                IndicatorSlot::Obv(o) => {
                    if let Some(ref mut pc) = o.prev_close {
                        *pc *= factor;
                    }
                }
            }
        }
    }

    /// Rescales price-denominated indicator states for `symbol` across a `Split` corporate action
    /// (`ratio = 10.0` for 10-for-1 forward split; `ratio = 0.2` for 1-for-5 reverse split).
    pub fn apply_split(&mut self, symbol: &str, ratio: f64) {
        if !ratio.is_finite() || ratio <= 0.0 {
            return;
        }
        let sym = symbol.trim().to_uppercase();
        let inv = 1.0 / ratio;
        let scale_dq = |dq: &mut VecDeque<f64>, f: f64| {
            for v in dq.iter_mut() {
                *v *= f;
            }
        };
        let scale_ema = |e: &mut Ema, f: f64| {
            e.value *= f;
        };
        for (slot_sym, slot) in self.slots.values_mut() {
            if *slot_sym != sym {
                continue;
            }
            match slot {
                IndicatorSlot::Sma(s) => {
                    scale_dq(&mut s.window, inv);
                    s.sum *= inv;
                }
                IndicatorSlot::Ema(e) => scale_ema(e, inv),
                IndicatorSlot::Dema(d) => {
                    scale_ema(&mut d.e1, inv);
                    scale_ema(&mut d.e2, inv);
                    d.value *= inv;
                }
                IndicatorSlot::Tema(t) => {
                    scale_ema(&mut t.e1, inv);
                    scale_ema(&mut t.e2, inv);
                    scale_ema(&mut t.e3, inv);
                    t.value *= inv;
                }
                IndicatorSlot::Wma(w) => scale_dq(&mut w.window, inv),
                IndicatorSlot::Rsi(r) => {
                    if let Some(ref mut p) = r.prev {
                        *p *= inv;
                    }
                    r.avg_gain *= inv;
                    r.avg_loss *= inv;
                }
                IndicatorSlot::Stoch(st) => {
                    scale_dq(&mut st.highs, inv);
                    scale_dq(&mut st.lows, inv);
                }
                IndicatorSlot::WillR(wr) => {
                    scale_dq(&mut wr.highs, inv);
                    scale_dq(&mut wr.lows, inv);
                }
                IndicatorSlot::Cci(c) => scale_dq(&mut c.tp_window, inv),
                IndicatorSlot::Roc(r) => scale_dq(&mut r.window, inv),
                IndicatorSlot::Mom(m) => {
                    scale_dq(&mut m.window, inv);
                    m.value *= inv;
                }
                IndicatorSlot::Bb(b) => {
                    scale_dq(&mut b.window, inv);
                    b.sum *= inv;
                    b.sum_sq *= inv * inv;
                    b.last *= inv;
                }
                IndicatorSlot::Keltner(k) => {
                    scale_ema(&mut k.ema, inv);
                    if let Some(ref mut pc) = k.atr.prev_close {
                        *pc *= inv;
                    }
                    k.atr.value *= inv;
                }
                IndicatorSlot::Donchian(dc) => {
                    scale_dq(&mut dc.highs, inv);
                    scale_dq(&mut dc.lows, inv);
                }
                IndicatorSlot::Macd(m) => {
                    scale_ema(&mut m.fast, inv);
                    scale_ema(&mut m.slow, inv);
                    scale_ema(&mut m.signal, inv);
                    m.macd_line *= inv;
                    m.signal_line *= inv;
                    m.histogram *= inv;
                }
                IndicatorSlot::Atr(a) => {
                    if let Some(ref mut pc) = a.prev_close {
                        *pc *= inv;
                    }
                    a.value *= inv;
                }
                IndicatorSlot::Adx(adx) => {
                    if let Some(ref mut ph) = adx.prev_high {
                        *ph *= inv;
                    }
                    if let Some(ref mut pl) = adx.prev_low {
                        *pl *= inv;
                    }
                    if let Some(ref mut pc) = adx.prev_close {
                        *pc *= inv;
                    }
                    adx.sm_tr *= inv;
                    adx.sm_plus_dm *= inv;
                    adx.sm_minus_dm *= inv;
                }
                IndicatorSlot::StdDev(sd) => {
                    scale_dq(&mut sd.window, inv);
                    sd.sum *= inv;
                    sd.sum_sq *= inv * inv;
                }
                IndicatorSlot::ZScore(zs) => {
                    scale_dq(&mut zs.window, inv);
                    zs.sum *= inv;
                    zs.sum_sq *= inv * inv;
                    zs.last *= inv;
                }
                IndicatorSlot::Vwap(v) => {
                    // price * inv, volume * ratio => pv invariant, vol *= ratio => vwap *= inv
                    v.cum_vol *= ratio;
                }
                IndicatorSlot::RollingVwap(rv) => {
                    for (_, vol) in rv.window.iter_mut() {
                        *vol *= ratio;
                    }
                    rv.sum_vol *= ratio;
                }
                IndicatorSlot::Obv(o) => {
                    if let Some(ref mut pc) = o.prev_close {
                        *pc *= inv;
                    }
                }
            }
        }
    }

    /// Atomically migrates all indicator slots and keys from `old_symbol` to `new_symbol` (`SymbolRename`).
    pub fn rename_symbol(&mut self, old_symbol: &str, new_symbol: &str) {
        let old_k = old_symbol.trim().to_uppercase();
        let new_k = new_symbol.trim().to_uppercase();
        if old_k.is_empty() || new_k.is_empty() || old_k == new_k {
            return;
        }
        let needle = format!(":{old_k}");
        let repl = format!(":{new_k}");
        let old_entries: Vec<(String, (String, IndicatorSlot))> = self.slots.drain().collect();
        for (k, (s, slot)) in old_entries {
            if s == old_k {
                let new_key = k.replacen(&needle, &repl, 1);
                self.slots.insert(new_key, (new_k.clone(), slot));
            } else {
                self.slots.insert(k, (s, slot));
            }
        }
    }
    pub fn set_external_value(&mut self, key: &str, value: f64) {
        self.external_values.insert(
            key.to_string(),
            IndicatorValue::simple(value, value.is_finite()),
        );
    }
    pub fn register_rolling_vwap(&mut self, symbol: &str, period: usize) -> String {
        self.insert_slot(
            format!("rolling_vwap:{}:{}", symbol.to_uppercase(), period),
            symbol,
            IndicatorSlot::RollingVwap(RollingVwap::new(period)),
        )
    }
    pub fn register_obv(&mut self, symbol: &str) -> String {
        self.insert_slot(
            format!("obv:{}", symbol.to_uppercase()),
            symbol,
            IndicatorSlot::Obv(Obv::new()),
        )
    }

    pub fn update_bar(&mut self, bar: &Bar) {
        let sym = bar.symbol.to_uppercase();
        for (slot_sym, slot) in self.slots.values_mut() {
            if *slot_sym == sym {
                slot.update_bar(bar);
            }
        }
    }

    pub fn update_price(&mut self, symbol: &str, price: f64, volume: f64) {
        let sym = symbol.to_uppercase();
        for (slot_sym, slot) in self.slots.values_mut() {
            if *slot_sym == sym {
                slot.update_price(price, volume);
            }
        }
    }

    pub fn get(&self, key: &str) -> Option<IndicatorValue> {
        self.slots
            .get(key)
            .map(|(_, slot)| slot.current())
            .or_else(|| self.external_values.get(key).cloned())
    }

    pub fn snapshot_all(&self) -> HashMap<String, IndicatorValue> {
        let mut out: HashMap<String, IndicatorValue> = self
            .slots
            .iter()
            .map(|(k, (_, slot))| (k.clone(), slot.current()))
            .collect();
        for (k, v) in &self.external_values {
            out.insert(k.clone(), v.clone());
        }
        out
    }

    pub fn snapshot_for_symbol(&self, symbol: &str) -> HashMap<String, IndicatorValue> {
        let sym = symbol.to_uppercase();
        let mut out: HashMap<String, IndicatorValue> = self
            .slots
            .iter()
            .filter(|(_, (slot_sym, _))| *slot_sym == sym)
            .map(|(k, (_, slot))| (k.clone(), slot.current()))
            .collect();
        for (k, v) in &self.external_values {
            out.insert(k.clone(), v.clone());
        }
        out
    }
}

/// Batch computes an indicator series over a slice of bars for QuantBook research & charting.
pub fn compute_indicator_series(
    bars: &[Bar],
    kind: &str,
    period: usize,
    param2: f64,
) -> Vec<(i64, IndicatorValue)> {
    let mut slot = match kind.to_ascii_lowercase().as_str() {
        "sma" => IndicatorSlot::Sma(Sma::new(period)),
        "ema" => IndicatorSlot::Ema(Ema::new(period)),
        "dema" => IndicatorSlot::Dema(Dema::new(period)),
        "tema" => IndicatorSlot::Tema(Tema::new(period)),
        "wma" => IndicatorSlot::Wma(Wma::new(period)),
        "rsi" => IndicatorSlot::Rsi(Rsi::new(period)),
        "stoch" => IndicatorSlot::Stoch(Stochastic::new(period, (param2 as usize).max(3))),
        "willr" => IndicatorSlot::WillR(WilliamsR::new(period)),
        "cci" => IndicatorSlot::Cci(Cci::new(period)),
        "roc" => IndicatorSlot::Roc(Roc::new(period)),
        "mom" => IndicatorSlot::Mom(Momentum::new(period)),
        "bb" => IndicatorSlot::Bb(BollingerBands::new(
            period,
            if param2 > 0.0 { param2 } else { 2.0 },
        )),
        "keltner" => IndicatorSlot::Keltner(KeltnerChannels::new(
            period,
            if param2 > 0.0 { param2 } else { 1.5 },
        )),
        "donchian" => IndicatorSlot::Donchian(DonchianChannels::new(period)),
        "macd" => IndicatorSlot::Macd(Macd::new(12, 26, 9)),
        "atr" => IndicatorSlot::Atr(Atr::new(period)),
        "adx" => IndicatorSlot::Adx(Adx::new(period)),
        "stddev" => IndicatorSlot::StdDev(StdDev::new(period)),
        "zscore" => IndicatorSlot::ZScore(ZScore::new(period)),
        "vwap" => IndicatorSlot::Vwap(Vwap::new()),
        "rolling_vwap" => IndicatorSlot::RollingVwap(RollingVwap::new(period)),
        "obv" => IndicatorSlot::Obv(Obv::new()),
        _ => IndicatorSlot::Sma(Sma::new(period)),
    };

    let mut out = Vec::with_capacity(bars.len());
    for b in bars {
        slot.update_bar(b);
        let v = slot.current();
        if v.ready {
            out.push((b.ts_ns, v));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sma_and_ema_converge() {
        let mut sma = Sma::new(3);
        assert!(!sma.update(10.0).ready);
        assert!(!sma.update(20.0).ready);
        let v = sma.update(30.0);
        assert!(v.ready);
        assert!((v.value - 20.0).abs() < 1e-9);
    }

    #[test]
    fn rsi_and_zscore_behave_properly() {
        let mut rsi = Rsi::new(5);
        let mut zs = ZScore::new(5);
        for i in 0..10 {
            let p = 100.0 + i as f64;
            rsi.update(p);
            zs.update(p);
        }
        assert!(rsi.current().value > 99.0);
        assert!(zs.current().value > 1.0);
    }

    #[test]
    fn bollinger_and_donchian_compute_channels() {
        let mut bb = BollingerBands::new(4, 2.0);
        let mut dc = DonchianChannels::new(4);
        for p in [10.0, 12.0, 14.0, 16.0] {
            bb.update(p);
            dc.update_bar(p + 1.0, p - 1.0);
        }
        let v = bb.current();
        assert!(v.ready);
        assert!(v.auxiliary["upper"] > v.value);
        let d = dc.current();
        assert!(d.ready);
        assert!((d.auxiliary["upper"] - 17.0).abs() < 1e-9);
        assert!((d.auxiliary["lower"] - 9.0).abs() < 1e-9);
    }

    #[test]
    fn vwap_resets_across_trading_day_boundary() {
        let mut vwap = Vwap::new();
        let day1_t1 = 1_704_110_400_000_000_000i64; // 2024-01-01 12:00 UTC
        let day1_t2 = day1_t1 + 3_600_000_000_000;
        let day2_t1 = day1_t1 + 86_400_000_000_000; // 2024-01-02 12:00 UTC

        let v1 = vwap.update_with_ts(day1_t1, 100.0, 10.0);
        assert!(v1.ready);
        assert!((v1.value - 100.0).abs() < 1e-9);

        let v2 = vwap.update_with_ts(day1_t2, 120.0, 30.0);
        // (100*10 + 120*30) / 40 = 4600 / 40 = 115.0
        assert!((v2.value - 115.0).abs() < 1e-9);

        // Next UTC day: VWAP must reset and ignore Day 1 volume/price
        let v3 = vwap.update_with_ts(day2_t1, 200.0, 5.0);
        assert!((v3.value - 200.0).abs() < 1e-9);
    }

    #[test]
    fn rolling_vwap_expires_old_bars() {
        let mut rv = RollingVwap::new(2);
        assert!(!rv.update(100.0, 10.0).ready);
        let v2 = rv.update(200.0, 10.0);
        assert!(v2.ready);
        assert!((v2.value - 150.0).abs() < 1e-9);

        // 3rd bar drops the 100.0 bar -> window is [(200,10), (300,30)] -> (2000+9000)/40 = 275.0
        let v3 = rv.update(300.0, 30.0);
        assert!((v3.value - 275.0).abs() < 1e-9);
    }

    #[test]
    fn dema_tema_wma_roc_mom_and_macd_match_reference_values() {
        let mut wma = Wma::new(3);
        assert!(!wma.update(10.0).ready);
        assert!(!wma.update(20.0).ready);
        let w = wma.update(30.0);
        assert!(w.ready);
        // (10*1 + 20*2 + 30*3) / 6 = 140 / 6
        assert!((w.value - (140.0 / 6.0)).abs() < 1e-9);

        let mut ema = Ema::new(3);
        let mut dema = Dema::new(3);
        let mut tema = Tema::new(3);
        for p in [10.0, 20.0, 30.0, 40.0, 50.0, 60.0] {
            ema.update(p);
            dema.update(p);
            tema.update(p);
        }
        assert!(ema.current().ready && dema.current().ready && tema.current().ready);
        assert!(
            tema.current().value > dema.current().value
                && dema.current().value > ema.current().value,
            "TEMA and DEMA must reduce lag relative to EMA on linear uptrend"
        );

        let mut roc = Roc::new(2);
        let mut mom = Momentum::new(2);
        roc.update(100.0);
        mom.update(100.0);
        assert!(roc.update(110.0).ready);
        assert!(mom.update(110.0).ready);
        let r3 = roc.update(125.0);
        let m3 = mom.update(125.0);
        assert!((r3.value - 25.0).abs() < 1e-9);
        assert!((m3.value - 25.0).abs() < 1e-9);

        let mut macd = Macd::new(3, 6, 2);
        for i in 0..15 {
            macd.update(100.0 + (i as f64) * 2.0);
        }
        let mv = macd.current();
        assert!(mv.ready);
        assert!(mv.value > 0.0);
        assert!(
            (mv.auxiliary["histogram"] - (mv.auxiliary["macd"] - mv.auxiliary["signal"])).abs()
                < 1e-9
        );
    }

    #[test]
    fn stoch_willr_cci_atr_keltner_adx_stddev_and_obv_match_reference_values() {
        let mut stoch = Stochastic::new(3, 2);
        stoch.update_bar(110.0, 90.0, 100.0);
        stoch.update_bar(120.0, 95.0, 115.0);
        stoch.update_bar(130.0, 100.0, 130.0);
        let sv = stoch.update_bar(130.0, 100.0, 130.0);
        assert!(sv.ready);
        assert!((sv.auxiliary["k"] - 100.0).abs() < 1e-9);
        assert!((sv.auxiliary["d"] - 100.0).abs() < 1e-9);

        let mut willr = WilliamsR::new(3);
        willr.update_bar(110.0, 90.0, 100.0);
        willr.update_bar(120.0, 90.0, 110.0);
        let wr_top = willr.update_bar(130.0, 90.0, 130.0);
        assert!(wr_top.ready && wr_top.value.abs() < 1e-9);
        let wr_bot = willr.update_bar(130.0, 90.0, 90.0);
        assert!((wr_bot.value + 100.0).abs() < 1e-9);

        // CCI(3) with typical prices [100, 110, 120] -> mean=110, MAD=20/3 -> (120-110)/(0.015 * 20/3) = 100.0
        let mut cci = Cci::new(3);
        cci.update_bar(100.0, 100.0, 100.0);
        cci.update_bar(110.0, 110.0, 110.0);
        let cv = cci.update_bar(120.0, 120.0, 120.0);
        assert!(cv.ready);
        assert!((cv.value - 100.0).abs() < 1e-9);

        let mut atr = Atr::new(3);
        for _ in 0..3 {
            atr.update_bar(105.0, 95.0, 100.0);
        }
        assert!(atr.current().ready && (atr.current().value - 10.0).abs() < 1e-9);

        let mut kc = KeltnerChannels::new(3, 1.5);
        for _ in 0..4 {
            kc.update_bar(102.0, 98.0, 100.0);
        }
        let kv = kc.current();
        assert!(kv.ready);
        assert!((kv.auxiliary["middle"] - 100.0).abs() < 1e-9);
        assert!((kv.auxiliary["upper"] - 106.0).abs() < 1e-9);
        assert!((kv.auxiliary["lower"] - 94.0).abs() < 1e-9);

        let mut adx = Adx::new(3);
        for i in 0..10 {
            let base = 100.0 + (i as f64) * 5.0;
            adx.update_bar(base + 2.0, base - 1.0, base + 1.0);
        }
        let av = adx.current();
        assert!(av.ready);
        assert!(av.auxiliary["plus_di"] > av.auxiliary["minus_di"]);
        assert!(av.value > 50.0);

        // StdDev(4) on [10, 20, 10, 20] -> mean=15, population std = 5.0
        let mut sd = StdDev::new(4);
        for p in [10.0, 20.0, 10.0, 20.0] {
            sd.update(p);
        }
        assert!(sd.current().ready && (sd.current().value - 5.0).abs() < 1e-9);

        let mut obv = Obv::new();
        assert!(!obv.update(100.0, 50.0).ready);
        assert!((obv.update(105.0, 100.0).value - 100.0).abs() < 1e-9);
        assert!((obv.update(102.0, 40.0).value - 60.0).abs() < 1e-9);
        assert!((obv.update(102.0, 500.0).value - 60.0).abs() < 1e-9);
    }

    #[test]
    fn flat_price_and_zero_volume_never_produce_nan_and_all_22_registry_codes_work() {
        let mut rsi = Rsi::new(4);
        let mut stoch = Stochastic::new(4, 2);
        let mut willr = WilliamsR::new(4);
        let mut cci = Cci::new(4);
        let mut bb = BollingerBands::new(4, 2.0);
        let mut zs = ZScore::new(4);
        let mut adx = Adx::new(3);
        let mut vwap = Vwap::new();
        let mut rvwap = RollingVwap::new(3);

        for _ in 0..10 {
            rsi.update(100.0);
            stoch.update_bar(100.0, 100.0, 100.0);
            willr.update_bar(100.0, 100.0, 100.0);
            cci.update_bar(100.0, 100.0, 100.0);
            bb.update(100.0);
            zs.update(100.0);
            adx.update_bar(100.0, 100.0, 100.0);
            vwap.update(100.0, 0.0);
            rvwap.update(100.0, 0.0);
        }

        assert!((rsi.current().value - 50.0).abs() < 1e-9);
        assert!((stoch.current().value - 50.0).abs() < 1e-9);
        assert!((willr.current().value + 50.0).abs() < 1e-9);
        assert!(cci.current().value.abs() < 1e-9);
        assert!((bb.current().auxiliary["percent_b"] - 0.5).abs() < 1e-9);
        assert!(zs.current().value.abs() < 1e-9);
        assert!(adx.current().value.is_finite() && adx.current().value.abs() < 1e-9);
        assert!(!vwap.current().ready && vwap.current().value.abs() < 1e-9);
        assert!(!rvwap.current().ready && rvwap.current().value.abs() < 1e-9);

        let catalog = list_supported_indicators();
        assert_eq!(catalog.len(), 22);
        let bars: Vec<Bar> = (0..45)
            .map(|i| {
                let p = 100.0 + (i as f64) * 0.75 + ((i % 4) as f64) * 0.4;
                Bar {
                    symbol: "SPY".into(),
                    ts_ns: 1_700_000_000_000_000_000 + i * 60_000_000_000,
                    open: p - 0.3,
                    high: p + 1.2,
                    low: p - 1.1,
                    close: p,
                    volume: 1_000.0 + (i as f64) * 25.0,
                }
            })
            .collect();

        let mut reg = IndicatorRegistry::new();
        let keys = vec![
            reg.register_sma("SPY", 4),
            reg.register_ema("SPY", 4),
            reg.register_dema("SPY", 4),
            reg.register_tema("SPY", 4),
            reg.register_wma("SPY", 4),
            reg.register_rsi("SPY", 4),
            reg.register_stoch("SPY", 4, 2),
            reg.register_willr("SPY", 4),
            reg.register_cci("SPY", 4),
            reg.register_roc("SPY", 4),
            reg.register_mom("SPY", 4),
            reg.register_bb("SPY", 4, 2.0),
            reg.register_keltner("SPY", 4, 1.5),
            reg.register_donchian("SPY", 4),
            reg.register_macd("SPY", 12, 26, 9),
            reg.register_atr("SPY", 4),
            reg.register_adx("SPY", 4),
            reg.register_stddev("SPY", 4),
            reg.register_zscore("SPY", 4),
            reg.register_vwap("SPY"),
            reg.register_rolling_vwap("SPY", 4),
            reg.register_obv("SPY"),
        ];
        for b in &bars {
            reg.update_bar(b);
        }
        for k in &keys {
            let v = reg
                .get(k)
                .unwrap_or_else(|| panic!("Missing registered indicator {k}"));
            assert!(v.ready, "Indicator {k} should be ready after 45 bars");
            assert!(
                v.value.is_finite(),
                "Indicator {k} produced non-finite value"
            );
        }

        for desc in &catalog {
            let series = compute_indicator_series(&bars, &desc.code, 4, 2.0);
            assert!(
                !series.is_empty(),
                "compute_indicator_series returned empty output for {}",
                desc.code
            );
            assert!(series.iter().all(|(_, iv)| iv.value.is_finite()));
        }
    }
}
