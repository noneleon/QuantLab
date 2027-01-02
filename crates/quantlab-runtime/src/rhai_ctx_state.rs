use parking_lot::Mutex;
use quantlab_core::{
    IndicatorValue, MicrostructureSnapshot, PortfolioSnapshot, Resolution, StrategyAction,
    StrategyActionKind,
};
use rhai::{Array, Dynamic, ImmutableString, Map};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::onnx_runtime::OnnxModelRegistry;
use crate::rhai_runtime::bar_to_map;
use crate::traits::SharedHistory;

#[derive(Default)]
pub(crate) struct SharedState {
    pub(crate) parameters: HashMap<String, Value>,
    pub(crate) user_state: HashMap<String, Dynamic>,
    pub(crate) pending_actions: Vec<StrategyAction>,
    pub(crate) pending_indicators: Vec<PendingIndicator>,
    pub(crate) pending_consolidators: Vec<(String, i64)>,
    pub(crate) pending_schedules: Vec<(usize, String)>,
    pub(crate) indicators: HashMap<String, IndicatorValue>,
    pub(crate) microstructure: HashMap<String, MicrostructureSnapshot>,
    pub(crate) portfolio: Option<PortfolioSnapshot>,
    pub(crate) last_prices: HashMap<String, f64>,
    pub(crate) object_store: HashMap<String, String>,
    pub(crate) history: Option<SharedHistory>,
    pub(crate) onnx: Arc<Mutex<OnnxModelRegistry>>,
    pub(crate) ts_ns: i64,
    pub(crate) is_warming_up: bool,
}

#[derive(Clone)]
pub(crate) enum PendingIndicator {
    Sma(String, usize),
    Ema(String, usize),
    Dema(String, usize),
    Tema(String, usize),
    Wma(String, usize),
    Rsi(String, usize),
    Stoch(String, usize, usize),
    WillR(String, usize),
    Cci(String, usize),
    Roc(String, usize),
    Mom(String, usize),
    Bb(String, usize, f64),
    Keltner(String, usize, f64),
    Donchian(String, usize),
    Macd(String, usize, usize, usize),
    Atr(String, usize),
    Adx(String, usize),
    StdDev(String, usize),
    ZScore(String, usize),
    Vwap(String),
    RollingVwap(String, usize),
    Obv(String),
}

#[derive(Clone)]
pub(crate) struct ScriptContext {
    pub(crate) inner: Arc<Mutex<SharedState>>,
}

impl ScriptContext {
    pub(crate) fn param_str(
        &mut self,
        key: ImmutableString,
        default: ImmutableString,
    ) -> ImmutableString {
        let g = self.inner.lock();
        match g.parameters.get(key.as_str()) {
            Some(Value::String(s)) => s.clone().into(),
            Some(v) if !v.is_null() => v.to_string().into(),
            _ => default,
        }
    }

    pub(crate) fn param_symbol(
        &mut self,
        key: ImmutableString,
        default: ImmutableString,
    ) -> ImmutableString {
        let raw = self.param_str(key, default);
        raw.trim().to_uppercase().into()
    }

    pub(crate) fn param_int(&mut self, key: ImmutableString, default: i64) -> i64 {
        let g = self.inner.lock();
        match g.parameters.get(key.as_str()) {
            Some(Value::Number(n)) => n
                .as_i64()
                .or_else(|| n.as_f64().map(|f| f as i64))
                .unwrap_or(default),
            Some(Value::String(s)) => s.parse::<i64>().unwrap_or(default),
            _ => default,
        }
    }

    pub(crate) fn param_float(&mut self, key: ImmutableString, default: f64) -> f64 {
        let g = self.inner.lock();
        match g.parameters.get(key.as_str()) {
            Some(Value::Number(n)) => n.as_f64().unwrap_or(default),
            Some(Value::String(s)) => s.parse::<f64>().unwrap_or(default),
            _ => default,
        }
    }

    pub(crate) fn state_set(&mut self, key: ImmutableString, val: Dynamic) {
        self.inner.lock().user_state.insert(key.to_string(), val);
    }

    pub(crate) fn state_get(&mut self, key: ImmutableString) -> Dynamic {
        self.inner
            .lock()
            .user_state
            .get(key.as_str())
            .cloned()
            .unwrap_or(Dynamic::UNIT)
    }

    pub(crate) fn state_str(&mut self, key: ImmutableString) -> ImmutableString {
        self.inner
            .lock()
            .user_state
            .get(key.as_str())
            .and_then(|v| v.clone().into_immutable_string().ok())
            .unwrap_or_default()
    }

    pub(crate) fn state_float(&mut self, key: ImmutableString, default: f64) -> f64 {
        self.inner
            .lock()
            .user_state
            .get(key.as_str())
            .and_then(|v| {
                v.as_float()
                    .ok()
                    .or_else(|| v.as_int().ok().map(|i| i as f64))
            })
            .unwrap_or(default)
    }

    pub(crate) fn state_int(&mut self, key: ImmutableString, default: i64) -> i64 {
        self.inner
            .lock()
            .user_state
            .get(key.as_str())
            .and_then(|v| {
                v.as_int()
                    .ok()
                    .or_else(|| v.as_float().ok().map(|f| f as i64))
            })
            .unwrap_or(default)
    }

    pub(crate) fn is_warming_up(&mut self) -> bool {
        self.inner.lock().is_warming_up
    }

    // --- 21 Native Rust Streaming Indicators ---
    pub(crate) fn sma(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Sma(sym.clone(), p));
        format!("sma:{sym}:{p}").into()
    }
    pub(crate) fn ema(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Ema(sym.clone(), p));
        format!("ema:{sym}:{p}").into()
    }
    pub(crate) fn dema(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Dema(sym.clone(), p));
        format!("dema:{sym}:{p}").into()
    }
    pub(crate) fn tema(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Tema(sym.clone(), p));
        format!("tema:{sym}:{p}").into()
    }
    pub(crate) fn wma(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Wma(sym.clone(), p));
        format!("wma:{sym}:{p}").into()
    }
    pub(crate) fn rsi(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Rsi(sym.clone(), p));
        format!("rsi:{sym}:{p}").into()
    }
    pub(crate) fn stoch(&mut self, s: ImmutableString, p: i64, d: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        let d = d.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Stoch(sym.clone(), p, d));
        format!("stoch:{sym}:{p}:{d}").into()
    }
    pub(crate) fn willr(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::WillR(sym.clone(), p));
        format!("willr:{sym}:{p}").into()
    }
    pub(crate) fn cci(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Cci(sym.clone(), p));
        format!("cci:{sym}:{p}").into()
    }
    pub(crate) fn roc(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Roc(sym.clone(), p));
        format!("roc:{sym}:{p}").into()
    }
    pub(crate) fn mom(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Mom(sym.clone(), p));
        format!("mom:{sym}:{p}").into()
    }
    pub(crate) fn bb(&mut self, s: ImmutableString, p: i64, k: f64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Bb(sym.clone(), p, k));
        format!("bb:{sym}:{p}:{k:.2}").into()
    }
    pub(crate) fn keltner(&mut self, s: ImmutableString, p: i64, mult: f64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Keltner(sym.clone(), p, mult));
        format!("keltner:{sym}:{p}:{mult:.2}").into()
    }
    pub(crate) fn donchian(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Donchian(sym.clone(), p));
        format!("donchian:{sym}:{p}").into()
    }
    pub(crate) fn macd(
        &mut self,
        s: ImmutableString,
        f: i64,
        sl: i64,
        sig: i64,
    ) -> ImmutableString {
        let sym = s.to_uppercase();
        let (f, sl, sig) = (f.max(1) as usize, sl.max(1) as usize, sig.max(1) as usize);
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Macd(sym.clone(), f, sl, sig));
        format!("macd:{sym}:{f}:{sl}:{sig}").into()
    }
    pub(crate) fn atr(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Atr(sym.clone(), p));
        format!("atr:{sym}:{p}").into()
    }
    pub(crate) fn adx(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Adx(sym.clone(), p));
        format!("adx:{sym}:{p}").into()
    }
    pub(crate) fn stddev(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::StdDev(sym.clone(), p));
        format!("stddev:{sym}:{p}").into()
    }
    pub(crate) fn zscore(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::ZScore(sym.clone(), p));
        format!("zscore:{sym}:{p}").into()
    }
    pub(crate) fn vwap(&mut self, s: ImmutableString) -> ImmutableString {
        let sym = s.to_uppercase();
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Vwap(sym.clone()));
        format!("vwap:{sym}").into()
    }
    pub(crate) fn rolling_vwap(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::RollingVwap(sym.clone(), p));
        format!("rolling_vwap:{sym}:{p}").into()
    }
    pub(crate) fn obv(&mut self, s: ImmutableString) -> ImmutableString {
        let sym = s.to_uppercase();
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Obv(sym.clone()));
        format!("obv:{sym}").into()
    }

    pub(crate) fn ind_ready(&mut self, key: ImmutableString) -> bool {
        self.inner
            .lock()
            .indicators
            .get(key.as_str())
            .map(|v| v.ready)
            .unwrap_or(false)
    }
    pub(crate) fn ind_value(&mut self, key: ImmutableString) -> f64 {
        self.inner
            .lock()
            .indicators
            .get(key.as_str())
            .map(|v| v.value)
            .unwrap_or(0.0)
    }
    pub(crate) fn ind_aux(&mut self, key: ImmutableString, field: ImmutableString) -> f64 {
        self.inner
            .lock()
            .indicators
            .get(key.as_str())
            .and_then(|v| v.auxiliary.get(field.as_str()).copied())
            .unwrap_or(0.0)
    }

    // --- Consolidators & Scheduled Events ---
    pub(crate) fn consolidate(&mut self, symbol: ImmutableString, period_secs: i64) {
        let sym = symbol.to_uppercase();
        let secs = period_secs.max(1);
        let mut g = self.inner.lock();
        g.pending_consolidators.push((sym.clone(), secs));
        g.pending_actions.push(StrategyAction {
            kind: StrategyActionKind::RegisterConsolidator {
                symbol: sym,
                period_secs: secs,
            },
        });
    }

    pub(crate) fn schedule_every(&mut self, every_n_bars: i64, name: ImmutableString) {
        let n = every_n_bars.max(1) as usize;
        let mut g = self.inner.lock();
        g.pending_schedules.push((n, name.to_string()));
        g.pending_actions.push(StrategyAction {
            kind: StrategyActionKind::ScheduleInterval {
                every_n_bars: n,
                name: name.to_string(),
            },
        });
    }

    pub(crate) fn set_calendar(&mut self, calendar: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SetCalendar {
                calendar: calendar.to_string(),
            },
        });
    }

    pub(crate) fn schedule_rule(
        &mut self,
        name: ImmutableString,
        date_rule: ImmutableString,
        time_rule: ImmutableString,
    ) {
        self.schedule_rule_cal(name, date_rule, time_rule, ImmutableString::new());
    }

    pub(crate) fn schedule_rule_cal(
        &mut self,
        name: ImmutableString,
        date_rule: ImmutableString,
        time_rule: ImmutableString,
        calendar: ImmutableString,
    ) {
        let cal_opt = if calendar.trim().is_empty() {
            None
        } else {
            Some(calendar.to_string())
        };
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::RegisterScheduleRule {
                name: name.to_string(),
                date_rule: date_rule.to_string(),
                time_rule: time_rule.to_string(),
                calendar: cal_opt,
            },
        });
    }

    pub(crate) fn register_universe(
        &mut self,
        lookback_bars: i64,
        top_n: i64,
        min_dollar_volume: f64,
        max_volatility_pct: f64,
    ) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::RegisterUniverse {
                lookback_bars: lookback_bars.max(2) as usize,
                top_n: if top_n > 0 {
                    Some(top_n as usize)
                } else {
                    None
                },
                min_dollar_volume: if min_dollar_volume > 0.0 {
                    Some(min_dollar_volume)
                } else {
                    None
                },
                max_volatility_pct: if max_volatility_pct > 0.0 {
                    Some(max_volatility_pct)
                } else {
                    None
                },
                min_market_cap: None,
                sectors: Vec::new(),
                max_pe: None,
                exclude_upcoming_earnings_days: None,
            },
        });
    }

    pub(crate) fn register_universe_fine(
        &mut self,
        lookback_bars: i64,
        top_n: i64,
        min_dollar_volume: f64,
        max_volatility_pct: f64,
        fine_opts: Map,
    ) {
        let get_num = |m: &Map, k: &str| -> Option<f64> {
            m.get(k)
                .and_then(|v| {
                    v.as_float()
                        .ok()
                        .or_else(|| v.as_int().ok().map(|i| i as f64))
                })
                .filter(|x| x.is_finite() && *x > 0.0)
        };
        let min_market_cap = get_num(&fine_opts, "min_market_cap");
        let max_pe = get_num(&fine_opts, "max_pe");
        let exclude_upcoming_earnings_days = fine_opts
            .get("exclude_upcoming_earnings_days")
            .and_then(|v| {
                v.as_int()
                    .ok()
                    .or_else(|| v.as_float().ok().map(|f| f as i64))
            })
            .filter(|&d| d > 0)
            .map(|d| d as i32);
        let mut sectors = Vec::new();
        if let Some(sec_val) = fine_opts.get("sectors") {
            if let Some(arr) = sec_val.clone().try_cast::<Array>() {
                for item in arr {
                    if let Ok(s) = item.into_immutable_string() {
                        let parsed = quantlab_core::GicsSector::parse(s.as_str());
                        if parsed != quantlab_core::GicsSector::Unknown {
                            sectors.push(parsed.as_str().to_string());
                        }
                    }
                }
            } else if let Ok(s) = sec_val.clone().into_immutable_string() {
                for part in s.split(',') {
                    let parsed = quantlab_core::GicsSector::parse(part);
                    if parsed != quantlab_core::GicsSector::Unknown {
                        sectors.push(parsed.as_str().to_string());
                    }
                }
            }
        }
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::RegisterUniverse {
                lookback_bars: lookback_bars.max(2) as usize,
                top_n: if top_n > 0 {
                    Some(top_n as usize)
                } else {
                    None
                },
                min_dollar_volume: if min_dollar_volume > 0.0 {
                    Some(min_dollar_volume)
                } else {
                    None
                },
                max_volatility_pct: if max_volatility_pct > 0.0 {
                    Some(max_volatility_pct)
                } else {
                    None
                },
                min_market_cap,
                sectors,
                max_pe,
                exclude_upcoming_earnings_days,
            },
        });
    }

    pub(crate) fn history(&mut self, symbol: ImmutableString, count: i64) -> Array {
        self.history_res(symbol, count, ImmutableString::new())
    }

    pub(crate) fn history_res(
        &mut self,
        symbol: ImmutableString,
        count: i64,
        resolution: ImmutableString,
    ) -> Array {
        let hist_opt = self.inner.lock().history.clone();
        let Some(hist) = hist_opt else {
            return Array::new();
        };
        let res = if resolution.trim().is_empty() {
            None
        } else {
            Resolution::parse(resolution.as_str())
        };
        let bars = hist
            .read()
            .window(symbol.as_str(), count.max(0) as usize, res);
        bars.iter().map(|b| Dynamic::from(bar_to_map(b))).collect()
    }

    pub(crate) fn fundamental(
        &mut self,
        symbol: ImmutableString,
        field: ImmutableString,
    ) -> Dynamic {
        let (hist_opt, ts_ns) = {
            let g = self.inner.lock();
            (g.history.clone(), g.ts_ns)
        };
        let Some(hist) = hist_opt else {
            return Dynamic::UNIT;
        };
        let guard = hist.read();
        let Some(rec) = guard.pit_fundamental_record(symbol.as_str(), ts_ns) else {
            return Dynamic::UNIT;
        };
        let key = field.trim().to_lowercase();
        let opt_num = match key.as_str() {
            "market_cap" => rec.market_cap,
            "shares_outstanding" => rec.shares_outstanding,
            "pe_ratio" | "pe" => rec.pe_ratio,
            "pb_ratio" | "pb" => rec.pb_ratio,
            "ps_ratio" | "ps" => rec.ps_ratio,
            "ev_ebitda" => rec.ev_ebitda,
            "roe" => rec.roe,
            "roa" => rec.roa,
            "gross_margin" => rec.gross_margin,
            "operating_margin" => rec.operating_margin,
            "debt_to_equity" => rec.debt_to_equity,
            "fcf_yield" => rec.fcf_yield,
            "revenue_growth_yoy" => rec.revenue_growth_yoy,
            "eps_growth_yoy" => rec.eps_growth_yoy,
            "dividend_yield" => rec.dividend_yield,
            "sector" => return Dynamic::from(rec.sector.as_str().to_string()),
            "industry" => return Dynamic::from(rec.industry.clone()),
            "report_period" => return Dynamic::from(rec.report_period.clone()),
            _ => None,
        };
        opt_num.map(Dynamic::from).unwrap_or(Dynamic::UNIT)
    }

    pub(crate) fn days_to_earnings(&mut self, symbol: ImmutableString) -> i64 {
        let (hist_opt, ts_ns) = {
            let g = self.inner.lock();
            (g.history.clone(), g.ts_ns)
        };
        let Some(hist) = hist_opt else {
            return -1;
        };
        let res = hist
            .read()
            .pit_days_to_earnings(symbol.as_str(), ts_ns)
            .map(|d| d as i64)
            .unwrap_or(-1);
        res
    }

    // --- Portfolio Inspection ---
    pub(crate) fn cash(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.cash)
            .unwrap_or(0.0)
    }
    pub(crate) fn equity(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.equity)
            .unwrap_or(0.0)
    }
    pub(crate) fn position_qty(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .and_then(|p| p.positions.get(&sym))
            .map(|pos| pos.quantity)
            .unwrap_or(0.0)
    }
    pub(crate) fn position_avg_cost(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .and_then(|p| p.positions.get(&sym))
            .map(|pos| pos.avg_cost)
            .unwrap_or(0.0)
    }
    pub(crate) fn is_invested(&mut self, symbol: ImmutableString) -> bool {
        self.position_qty(symbol).abs() > 1e-9
    }
    pub(crate) fn last_price(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .last_prices
            .get(&sym)
            .copied()
            .unwrap_or(0.0)
    }

    // --- High-Frequency Microstructure Signals (O(1) Rust) ---
    pub(crate) fn microprice(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.microprice)
            .unwrap_or(0.0)
    }
    pub(crate) fn micro_div_bps(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.microprice_div_bps)
            .unwrap_or(0.0)
    }
    pub(crate) fn spread_bps(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.spread_bps)
            .unwrap_or(0.0)
    }
    pub(crate) fn obi(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.obi_l1)
            .unwrap_or(0.0)
    }
    pub(crate) fn obi_l5(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.obi_l5)
            .unwrap_or(0.0)
    }
    pub(crate) fn ofi(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.ofi)
            .unwrap_or(0.0)
    }
    pub(crate) fn ofi_zscore(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.ofi_zscore)
            .unwrap_or(0.0)
    }
    pub(crate) fn tfi(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.tfi)
            .unwrap_or(0.0)
    }
    pub(crate) fn vpin(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.vpin)
            .unwrap_or(0.0)
    }
    pub(crate) fn micro_vol_bps(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.realized_vol_bps)
            .unwrap_or(1.0)
    }
    pub(crate) fn kyle_lambda(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.kyle_lambda)
            .unwrap_or(0.0)
    }
    pub(crate) fn tick_rate_hz(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.tick_rate_hz)
            .unwrap_or(0.0)
    }

    // --- Order & Portfolio Management (Market, Limit, Stop, StopLimit, TrailingStop, Bracket/OCO, Rebalance) ---
    pub(crate) fn set_holdings(&mut self, symbol: ImmutableString, weight: f64) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SetHoldings {
                symbol: symbol.to_uppercase(),
                target_weight: weight,
                tag: String::new(),
            },
        });
    }

    pub(crate) fn set_holdings_tag(
        &mut self,
        symbol: ImmutableString,
        weight: f64,
        tag: ImmutableString,
    ) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SetHoldings {
                symbol: symbol.to_uppercase(),
                target_weight: weight,
                tag: tag.to_string(),
            },
        });
    }

    pub(crate) fn rebalance(&mut self, weights: Map) {
        let mut targets = BTreeMap::new();
        for (k, v) in weights {
            if let Ok(w) = v.as_float().or_else(|_| v.as_int().map(|i| i as f64)) {
                targets.insert(k.to_uppercase(), w);
            }
        }
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::RebalancePortfolio {
                targets,
                tag: "rebalance".into(),
            },
        });
    }

    pub(crate) fn optimize_equity_basket(
        &mut self,
        alpha_map: Map,
        mode: ImmutableString,
        gross_leverage: f64,
    ) -> Map {
        self.optimize_equity_basket_opts(alpha_map, mode, gross_leverage, Map::new())
    }

    pub(crate) fn optimize_equity_basket_opts(
        &mut self,
        alpha_map: Map,
        mode: ImmutableString,
        gross_leverage: f64,
        opts: Map,
    ) -> Map {
        let (hist_opt, ts_ns, equity) = {
            let g = self.inner.lock();
            let eq = g
                .portfolio
                .as_ref()
                .map(|p| p.equity)
                .unwrap_or(100_000.0)
                .max(1.0);
            (g.history.clone(), g.ts_ns, eq)
        };
        let get_f64 = |m: &Map, k: &str| -> Option<f64> {
            m.get(k)
                .and_then(|v| {
                    v.as_float()
                        .ok()
                        .or_else(|| v.as_int().ok().map(|i| i as f64))
                })
                .filter(|x| x.is_finite())
        };
        let mut assets = Vec::new();
        let mut known_sectors = std::collections::HashSet::new();
        let sectors_opt = opts
            .get("sectors")
            .and_then(|v| v.clone().try_cast::<Map>());
        let betas_opt = opts.get("betas").and_then(|v| v.clone().try_cast::<Map>());
        let prev_opt = opts
            .get("prev_weights")
            .and_then(|v| v.clone().try_cast::<Map>());
        for (k, v) in alpha_map {
            if let Ok(a) = v.as_float().or_else(|_| v.as_int().map(|i| i as f64)) {
                let sym = k.to_uppercase();
                let mut sector = quantlab_core::GicsSector::Unknown;
                if let Some(ref sm) = sectors_opt {
                    if let Some(sv) = sm.get(sym.as_str()).or_else(|| sm.get(k.as_str())) {
                        if let Ok(s) = sv.clone().into_immutable_string() {
                            sector = quantlab_core::GicsSector::parse(s.as_str());
                        }
                    }
                }
                let mut adv_usd = None;
                if let Some(ref hist_arc) = hist_opt {
                    let h = hist_arc.read();
                    if sector == quantlab_core::GicsSector::Unknown {
                        if let Some(rec) = h.pit_fundamental_record(&sym, ts_ns) {
                            sector = rec.sector;
                        }
                    }
                    let bars = h.window(&sym, 20, None);
                    if !bars.is_empty() {
                        let sum_dv: f64 = bars.iter().map(|b| (b.close * b.volume).max(0.0)).sum();
                        let avg_dv = sum_dv / bars.len() as f64;
                        if avg_dv.is_finite() && avg_dv > 0.0 {
                            adv_usd = Some(avg_dv);
                        }
                    }
                }
                if sector != quantlab_core::GicsSector::Unknown {
                    known_sectors.insert(sector);
                }
                let beta = betas_opt
                    .as_ref()
                    .and_then(|bm| get_f64(bm, sym.as_str()).or_else(|| get_f64(bm, k.as_str())))
                    .unwrap_or(1.0);
                let prev_weight = prev_opt
                    .as_ref()
                    .and_then(|pm| get_f64(pm, sym.as_str()).or_else(|| get_f64(pm, k.as_str())))
                    .unwrap_or(0.0);
                assets.push(quantlab_core::EquityBasketAssetInput {
                    symbol: sym,
                    alpha: a,
                    beta,
                    sector,
                    adv_usd,
                    prev_weight,
                    benchmark_weight: 0.0,
                    volatility: 0.20,
                });
            }
        }
        let mandate = match mode.trim().to_lowercase().as_str() {
            "dollar_neutral_long_short" | "dollar_neutral" | "long_short" => {
                quantlab_core::EquityMandateMode::DollarNeutralLongShort
            }
            "active_extension_13030" | "130_30" | "130/30" => {
                quantlab_core::EquityMandateMode::ActiveExtension13030
            }
            "benchmark_relative" => quantlab_core::EquityMandateMode::BenchmarkRelative,
            _ => quantlab_core::EquityMandateMode::LongOnly,
        };
        let n = assets.len().max(1);
        let default_sec_net = if known_sectors.len() >= 2 { 0.40 } else { 2.0 };
        let max_weight = get_f64(&opts, "max_weight").unwrap_or(
            if mandate == quantlab_core::EquityMandateMode::ActiveExtension13030 {
                1.30
            } else {
                (2.0 / n as f64).max(0.50)
            },
        );
        let min_weight = get_f64(&opts, "min_weight").unwrap_or(
            if mandate == quantlab_core::EquityMandateMode::LongOnly {
                0.0
            } else {
                -max_weight
            },
        );
        let mut returns_map: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        if let Some(ref hist_arc) = hist_opt {
            let h = hist_arc.read();
            let mut close_vecs: Vec<Vec<f64>> = Vec::with_capacity(assets.len());
            for a in &assets {
                let bars = h.window(&a.symbol, 61, None);
                close_vecs.push(bars.into_iter().map(|b| b.close).collect());
            }
            let aligned = quantlab_core::compute_aligned_returns_from_closes(&close_vecs, 60);
            let min_t = aligned.iter().map(Vec::len).min().unwrap_or(0);
            if min_t >= 20 {
                for (a, r) in assets.iter().zip(aligned) {
                    returns_map.insert(a.symbol.clone(), r);
                }
            }
        }
        let cov_model = opts
            .get("covariance_model")
            .and_then(|v| v.clone().into_immutable_string().ok())
            .map(|s| match s.trim().to_ascii_lowercase().as_str() {
                "barra" | "barra_factor" => quantlab_core::CovarianceModel::BarraFactor,
                "diagonal" | "diag" => quantlab_core::CovarianceModel::Diagonal,
                _ => quantlab_core::CovarianceModel::LedoitWolf,
            })
            .unwrap_or(quantlab_core::CovarianceModel::LedoitWolf);
        let req = quantlab_core::EquityBasketOptimizeRequest {
            mandate,
            assets,
            returns: if returns_map.is_empty() {
                None
            } else {
                Some(returns_map)
            },
            covariance_model: cov_model,
            capital_usd: equity,
            gross_leverage: if gross_leverage > 0.0 {
                gross_leverage
            } else {
                2.0
            },
            min_weight,
            max_weight,
            max_sector_net_weight: get_f64(&opts, "max_sector_net_weight")
                .filter(|&x| x > 0.0)
                .unwrap_or(default_sec_net),
            max_sector_gross_weight: get_f64(&opts, "max_sector_gross_weight")
                .filter(|&x| x > 0.0)
                .unwrap_or(4.0),
            turnover_penalty: get_f64(&opts, "turnover_penalty").unwrap_or(0.0).max(0.0),
            max_adv_pct: get_f64(&opts, "max_adv_pct").filter(|&x| x > 0.0),
            ..Default::default()
        };
        let mut out = Map::new();
        if let Ok(res) = quantlab_core::optimize_equity_basket(&req) {
            for (sym, wt) in res.weights {
                out.insert(sym.into(), Dynamic::from(wt));
            }
        }
        out
    }
}
