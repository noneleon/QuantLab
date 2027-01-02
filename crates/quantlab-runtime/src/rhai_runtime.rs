use anyhow::{anyhow, Context, Result};
use parking_lot::Mutex;
use quantlab_core::{
    Bar, ConsolidatorRegistry, IndicatorRegistry, IndicatorValue, MicrostructureSnapshot, Order,
    OrderBookSnapshot, OrderRequest, OrderSide, OrderType, PortfolioSnapshot, Resolution,
    StrategyAction, StrategyActionKind, StrategyLanguage, Tick, TimeInForce, UniverseCandidate,
};
use rhai::{Array, Dynamic, Engine, ImmutableString, Map, Scope, AST};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::onnx_runtime::OnnxModelRegistry;
use crate::traits::{RuntimeContextView, SharedHistory, StrategyInitContext, StrategyRuntime};

#[derive(Default)]
struct SharedState {
    parameters: HashMap<String, Value>,
    user_state: HashMap<String, Dynamic>,
    pending_actions: Vec<StrategyAction>,
    pending_indicators: Vec<PendingIndicator>,
    pending_consolidators: Vec<(String, i64)>,
    pending_schedules: Vec<(usize, String)>,
    indicators: HashMap<String, IndicatorValue>,
    microstructure: HashMap<String, MicrostructureSnapshot>,
    portfolio: Option<PortfolioSnapshot>,
    last_prices: HashMap<String, f64>,
    object_store: HashMap<String, String>,
    history: Option<SharedHistory>,
    onnx: Arc<Mutex<OnnxModelRegistry>>,
    ts_ns: i64,
    is_warming_up: bool,
}

#[derive(Clone)]
enum PendingIndicator {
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
struct ScriptContext {
    inner: Arc<Mutex<SharedState>>,
}

impl ScriptContext {
    fn param_str(&mut self, key: ImmutableString, default: ImmutableString) -> ImmutableString {
        let g = self.inner.lock();
        match g.parameters.get(key.as_str()) {
            Some(Value::String(s)) => s.clone().into(),
            Some(v) if !v.is_null() => v.to_string().into(),
            _ => default,
        }
    }

    fn param_symbol(&mut self, key: ImmutableString, default: ImmutableString) -> ImmutableString {
        let raw = self.param_str(key, default);
        raw.trim().to_uppercase().into()
    }

    fn param_int(&mut self, key: ImmutableString, default: i64) -> i64 {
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

    fn param_float(&mut self, key: ImmutableString, default: f64) -> f64 {
        let g = self.inner.lock();
        match g.parameters.get(key.as_str()) {
            Some(Value::Number(n)) => n.as_f64().unwrap_or(default),
            Some(Value::String(s)) => s.parse::<f64>().unwrap_or(default),
            _ => default,
        }
    }

    fn state_set(&mut self, key: ImmutableString, val: Dynamic) {
        self.inner.lock().user_state.insert(key.to_string(), val);
    }

    fn state_get(&mut self, key: ImmutableString) -> Dynamic {
        self.inner
            .lock()
            .user_state
            .get(key.as_str())
            .cloned()
            .unwrap_or(Dynamic::UNIT)
    }

    fn state_str(&mut self, key: ImmutableString) -> ImmutableString {
        self.inner
            .lock()
            .user_state
            .get(key.as_str())
            .and_then(|v| v.clone().into_immutable_string().ok())
            .unwrap_or_default()
    }

    fn state_float(&mut self, key: ImmutableString, default: f64) -> f64 {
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

    fn state_int(&mut self, key: ImmutableString, default: i64) -> i64 {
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

    fn is_warming_up(&mut self) -> bool {
        self.inner.lock().is_warming_up
    }

    // --- 21 Native Rust Streaming Indicators ---
    fn sma(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Sma(sym.clone(), p));
        format!("sma:{sym}:{p}").into()
    }
    fn ema(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Ema(sym.clone(), p));
        format!("ema:{sym}:{p}").into()
    }
    fn dema(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Dema(sym.clone(), p));
        format!("dema:{sym}:{p}").into()
    }
    fn tema(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Tema(sym.clone(), p));
        format!("tema:{sym}:{p}").into()
    }
    fn wma(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Wma(sym.clone(), p));
        format!("wma:{sym}:{p}").into()
    }
    fn rsi(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Rsi(sym.clone(), p));
        format!("rsi:{sym}:{p}").into()
    }
    fn stoch(&mut self, s: ImmutableString, p: i64, d: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        let d = d.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Stoch(sym.clone(), p, d));
        format!("stoch:{sym}:{p}:{d}").into()
    }
    fn willr(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::WillR(sym.clone(), p));
        format!("willr:{sym}:{p}").into()
    }
    fn cci(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Cci(sym.clone(), p));
        format!("cci:{sym}:{p}").into()
    }
    fn roc(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Roc(sym.clone(), p));
        format!("roc:{sym}:{p}").into()
    }
    fn mom(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Mom(sym.clone(), p));
        format!("mom:{sym}:{p}").into()
    }
    fn bb(&mut self, s: ImmutableString, p: i64, k: f64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Bb(sym.clone(), p, k));
        format!("bb:{sym}:{p}:{k:.2}").into()
    }
    fn keltner(&mut self, s: ImmutableString, p: i64, mult: f64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Keltner(sym.clone(), p, mult));
        format!("keltner:{sym}:{p}:{mult:.2}").into()
    }
    fn donchian(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Donchian(sym.clone(), p));
        format!("donchian:{sym}:{p}").into()
    }
    fn macd(&mut self, s: ImmutableString, f: i64, sl: i64, sig: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let (f, sl, sig) = (f.max(1) as usize, sl.max(1) as usize, sig.max(1) as usize);
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Macd(sym.clone(), f, sl, sig));
        format!("macd:{sym}:{f}:{sl}:{sig}").into()
    }
    fn atr(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Atr(sym.clone(), p));
        format!("atr:{sym}:{p}").into()
    }
    fn adx(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Adx(sym.clone(), p));
        format!("adx:{sym}:{p}").into()
    }
    fn stddev(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::StdDev(sym.clone(), p));
        format!("stddev:{sym}:{p}").into()
    }
    fn zscore(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(2) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::ZScore(sym.clone(), p));
        format!("zscore:{sym}:{p}").into()
    }
    fn vwap(&mut self, s: ImmutableString) -> ImmutableString {
        let sym = s.to_uppercase();
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Vwap(sym.clone()));
        format!("vwap:{sym}").into()
    }
    fn rolling_vwap(&mut self, s: ImmutableString, p: i64) -> ImmutableString {
        let sym = s.to_uppercase();
        let p = p.max(1) as usize;
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::RollingVwap(sym.clone(), p));
        format!("rolling_vwap:{sym}:{p}").into()
    }
    fn obv(&mut self, s: ImmutableString) -> ImmutableString {
        let sym = s.to_uppercase();
        self.inner
            .lock()
            .pending_indicators
            .push(PendingIndicator::Obv(sym.clone()));
        format!("obv:{sym}").into()
    }

    fn ind_ready(&mut self, key: ImmutableString) -> bool {
        self.inner
            .lock()
            .indicators
            .get(key.as_str())
            .map(|v| v.ready)
            .unwrap_or(false)
    }
    fn ind_value(&mut self, key: ImmutableString) -> f64 {
        self.inner
            .lock()
            .indicators
            .get(key.as_str())
            .map(|v| v.value)
            .unwrap_or(0.0)
    }
    fn ind_aux(&mut self, key: ImmutableString, field: ImmutableString) -> f64 {
        self.inner
            .lock()
            .indicators
            .get(key.as_str())
            .and_then(|v| v.auxiliary.get(field.as_str()).copied())
            .unwrap_or(0.0)
    }

    // --- Consolidators & Scheduled Events ---
    fn consolidate(&mut self, symbol: ImmutableString, period_secs: i64) {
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

    fn schedule_every(&mut self, every_n_bars: i64, name: ImmutableString) {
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

    fn set_calendar(&mut self, calendar: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SetCalendar {
                calendar: calendar.to_string(),
            },
        });
    }

    fn schedule_rule(
        &mut self,
        name: ImmutableString,
        date_rule: ImmutableString,
        time_rule: ImmutableString,
    ) {
        self.schedule_rule_cal(name, date_rule, time_rule, ImmutableString::new());
    }

    fn schedule_rule_cal(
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

    fn register_universe(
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

    fn register_universe_fine(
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

    fn history(&mut self, symbol: ImmutableString, count: i64) -> Array {
        self.history_res(symbol, count, ImmutableString::new())
    }

    fn history_res(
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

    fn fundamental(&mut self, symbol: ImmutableString, field: ImmutableString) -> Dynamic {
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

    fn days_to_earnings(&mut self, symbol: ImmutableString) -> i64 {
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
    fn cash(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.cash)
            .unwrap_or(0.0)
    }
    fn equity(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.equity)
            .unwrap_or(0.0)
    }
    fn position_qty(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .and_then(|p| p.positions.get(&sym))
            .map(|pos| pos.quantity)
            .unwrap_or(0.0)
    }
    fn position_avg_cost(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .and_then(|p| p.positions.get(&sym))
            .map(|pos| pos.avg_cost)
            .unwrap_or(0.0)
    }
    fn is_invested(&mut self, symbol: ImmutableString) -> bool {
        self.position_qty(symbol).abs() > 1e-9
    }
    fn last_price(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .last_prices
            .get(&sym)
            .copied()
            .unwrap_or(0.0)
    }

    // --- High-Frequency Microstructure Signals (O(1) Rust) ---
    fn microprice(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.microprice)
            .unwrap_or(0.0)
    }
    fn micro_div_bps(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.microprice_div_bps)
            .unwrap_or(0.0)
    }
    fn spread_bps(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.spread_bps)
            .unwrap_or(0.0)
    }
    fn obi(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.obi_l1)
            .unwrap_or(0.0)
    }
    fn obi_l5(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.obi_l5)
            .unwrap_or(0.0)
    }
    fn ofi(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.ofi)
            .unwrap_or(0.0)
    }
    fn ofi_zscore(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.ofi_zscore)
            .unwrap_or(0.0)
    }
    fn tfi(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.tfi)
            .unwrap_or(0.0)
    }
    fn vpin(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.vpin)
            .unwrap_or(0.0)
    }
    fn micro_vol_bps(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.realized_vol_bps)
            .unwrap_or(1.0)
    }
    fn kyle_lambda(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.kyle_lambda)
            .unwrap_or(0.0)
    }
    fn tick_rate_hz(&mut self, symbol: ImmutableString) -> f64 {
        let sym = symbol.to_uppercase();
        self.inner
            .lock()
            .microstructure
            .get(&sym)
            .map(|m| m.tick_rate_hz)
            .unwrap_or(0.0)
    }

    // --- Order & Portfolio Management (Market, Limit, Stop, StopLimit, TrailingStop, Bracket/OCO, Rebalance) ---
    fn set_holdings(&mut self, symbol: ImmutableString, weight: f64) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SetHoldings {
                symbol: symbol.to_uppercase(),
                target_weight: weight,
                tag: String::new(),
            },
        });
    }

    fn set_holdings_tag(&mut self, symbol: ImmutableString, weight: f64, tag: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SetHoldings {
                symbol: symbol.to_uppercase(),
                target_weight: weight,
                tag: tag.to_string(),
            },
        });
    }

    fn rebalance(&mut self, weights: Map) {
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

    fn optimize_equity_basket(
        &mut self,
        alpha_map: Map,
        mode: ImmutableString,
        gross_leverage: f64,
    ) -> Map {
        self.optimize_equity_basket_opts(alpha_map, mode, gross_leverage, Map::new())
    }

    fn optimize_equity_basket_opts(
        &mut self,
        alpha_map: Map,
        mode: ImmutableString,
        gross_leverage: f64,
        opts: Map,
    ) -> Map {
        let (hist_opt, ts_ns, equity, pf_snap_opt) = {
            let g = self.inner.lock();
            let eq = g
                .portfolio
                .as_ref()
                .map(|p| p.equity)
                .unwrap_or(100_000.0)
                .max(1.0);
            (g.history.clone(), g.ts_ns, eq, g.portfolio.clone())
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
        let tax_aware = opts
            .get("tax_aware")
            .and_then(|v| v.as_bool().ok())
            .unwrap_or_else(|| {
                pf_snap_opt
                    .as_ref()
                    .is_some_and(|p| !p.tax_lot_summaries.is_empty())
            });
        let borrow_map_opt = opts
            .get("borrow_rates_bps")
            .and_then(|v| v.clone().try_cast::<Map>());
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
                    .or_else(|| {
                        pf_snap_opt.as_ref().and_then(|pf| {
                            pf.positions.get(&sym).and_then(|pos| {
                                (pf.equity > 1e-6).then_some(pos.market_value / pf.equity)
                            })
                        })
                    })
                    .unwrap_or(0.0);
                let borrow_rate_bps = borrow_map_opt
                    .as_ref()
                    .and_then(|bm| get_f64(bm, sym.as_str()).or_else(|| get_f64(bm, k.as_str())));
                let tax_sum = pf_snap_opt
                    .as_ref()
                    .and_then(|pf| pf.tax_lot_summaries.get(&sym));
                assets.push(quantlab_core::EquityBasketAssetInput {
                    symbol: sym,
                    alpha: a,
                    beta,
                    sector,
                    adv_usd,
                    prev_weight,
                    benchmark_weight: 0.0,
                    volatility: 0.20,
                    borrow_rate_bps,
                    unrealized_st_gain_bps: tax_sum
                        .map(|t| t.unrealized_st_gain_bps)
                        .unwrap_or(0.0),
                    unrealized_lt_gain_bps: tax_sum
                        .map(|t| t.unrealized_lt_gain_bps)
                        .unwrap_or(0.0),
                    wash_sale_restricted: tax_sum.is_some_and(|t| t.wash_sale_restricted),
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
            impact_coeff: get_f64(&opts, "impact_coeff").unwrap_or(0.0).max(0.0),
            default_borrow_rate_bps: get_f64(&opts, "default_borrow_rate_bps")
                .unwrap_or(0.0)
                .max(0.0),
            tax_aware,
            short_term_tax_rate: get_f64(&opts, "short_term_tax_rate").unwrap_or(0.37),
            long_term_tax_rate: get_f64(&opts, "long_term_tax_rate").unwrap_or(0.20),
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

    fn market_order(&mut self, symbol: ImmutableString, qty: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let req = OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Market, qty.abs());
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn market_on_open(&mut self, symbol: ImmutableString, qty: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Market, qty.abs());
        req.time_in_force = TimeInForce::Opg;
        req.tag = "moo".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn market_on_close(&mut self, symbol: ImmutableString, qty: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Market, qty.abs());
        req.time_in_force = TimeInForce::Cls;
        req.tag = "moc".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn limit_on_open(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.time_in_force = TimeInForce::Opg;
        req.tag = "loo".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn limit_on_close(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.time_in_force = TimeInForce::Cls;
        req.tag = "loc".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn extended_hours_limit(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.extended_hours = true;
        req.tag = "eth-limit".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn market_order_on(&mut self, venue: ImmutableString, symbol: ImmutableString, qty: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Market, qty.abs());
        let v = venue.trim().to_lowercase();
        if !v.is_empty() {
            req.venue = Some(v);
        }
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn buy_on(&mut self, venue: ImmutableString, symbol: ImmutableString, qty: f64) {
        self.market_order_on(venue, symbol, qty.abs());
    }

    fn sell_on(&mut self, venue: ImmutableString, symbol: ImmutableString, qty: f64) {
        self.market_order_on(venue, symbol, -qty.abs());
    }

    fn limit_order(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn post_only_limit(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.post_only = true;
        req.tag = "post-only".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn ioc_limit(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.time_in_force = TimeInForce::Ioc;
        req.tag = "ioc-sniper".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn fok_limit(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.time_in_force = TimeInForce::Fok;
        req.tag = "fok-sniper".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn modify_order(&mut self, order_id: ImmutableString, qty: f64, limit_price: f64) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::UpdateOrder {
                order_id: order_id.to_string(),
                quantity: if qty > 0.0 { Some(qty) } else { None },
                limit_price: if limit_price > 0.0 {
                    Some(limit_price)
                } else {
                    None
                },
                stop_price: None,
            },
        });
    }

    fn amend_order(&mut self, order_id: ImmutableString, new_price: f64, new_qty: f64) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::AmendOrder {
                order_id: order_id.to_string(),
                new_limit_price: (new_price.is_finite() && new_price > 0.0).then_some(new_price),
                new_quantity: (new_qty.is_finite() && new_qty > 0.0).then_some(new_qty),
            },
        });
    }

    fn smart_buy(&mut self, symbol: ImmutableString, qty: f64) {
        if qty <= 1e-12 {
            return;
        }
        let mut req = OrderRequest::simple(
            symbol.to_uppercase(),
            OrderSide::Buy,
            OrderType::Market,
            qty,
        );
        req.venue = Some("SMART".into());
        req.tag = "smart-sor".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn smart_sell(&mut self, symbol: ImmutableString, qty: f64) {
        if qty <= 1e-12 {
            return;
        }
        let mut req = OrderRequest::simple(
            symbol.to_uppercase(),
            OrderSide::Sell,
            OrderType::Market,
            qty,
        );
        req.venue = Some("SMART".into());
        req.tag = "smart-sor".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn smart_limit_order(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty.abs() <= 1e-12 || !limit_price.is_finite() || limit_price <= 0.0 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.venue = Some("SMART".into());
        req.tag = "smart-sor".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn smart_maker_buy(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty <= 1e-12 {
            return;
        }
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), OrderSide::Buy, OrderType::Limit, qty);
        if limit_price.is_finite() && limit_price > 0.0 {
            req.limit_price = Some(limit_price);
        }
        req.post_only = true;
        req.venue = Some("SMART".into());
        req.smart_routing_style = quantlab_core::SmartRoutingStyle::PassiveMakerFirst;
        req.tag = "smart-maker".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn smart_maker_sell(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty <= 1e-12 {
            return;
        }
        let mut req = OrderRequest::simple(
            symbol.to_uppercase(),
            OrderSide::Sell,
            OrderType::Limit,
            qty,
        );
        if limit_price.is_finite() && limit_price > 0.0 {
            req.limit_price = Some(limit_price);
        }
        req.post_only = true;
        req.venue = Some("SMART".into());
        req.smart_routing_style = quantlab_core::SmartRoutingStyle::PassiveMakerFirst;
        req.tag = "smart-maker".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn smart_maker_limit_order(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
        if qty > 1e-12 {
            self.smart_maker_buy(symbol, qty, limit_price);
        } else if qty < -1e-12 {
            self.smart_maker_sell(symbol, qty.abs(), limit_price);
        }
    }

    fn quote_two_sided(
        &mut self,
        symbol: ImmutableString,
        bid_px: f64,
        bid_sz: f64,
        ask_px: f64,
        ask_sz: f64,
        tol_bps: f64,
    ) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::QuoteTwoSided {
                symbol: symbol.to_uppercase(),
                bid_price: if bid_px > 0.0 && bid_sz > 0.0 {
                    Some(bid_px)
                } else {
                    None
                },
                bid_size: bid_sz.max(0.0),
                ask_price: if ask_px > 0.0 && ask_sz > 0.0 {
                    Some(ask_px)
                } else {
                    None
                },
                ask_size: ask_sz.max(0.0),
                price_tolerance_bps: tol_bps.max(0.0),
                tag: "hft-mm".into(),
            },
        });
    }

    fn twap_order(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        duration_secs: i64,
        slice_count: i64,
        jitter_pct: f64,
        urgency: ImmutableString,
    ) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitAlgoOrder {
                spec: quantlab_core::AlgoOrderSpec {
                    parent_id: None,
                    symbol: symbol.to_uppercase(),
                    side,
                    total_quantity: qty.abs(),
                    limit_price: None,
                    params: quantlab_core::AlgoParams::Twap {
                        duration_secs: duration_secs.max(0) as u64,
                        slice_count: slice_count.clamp(1, 500) as usize,
                        jitter_pct: jitter_pct.clamp(0.0, 0.35),
                        urgency: quantlab_core::ChildUrgency::parse(&urgency),
                    },
                    seed: None,
                    venue: None,
                    tag: "rhai-twap".into(),
                },
            },
        });
    }

    fn vwap_order(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        duration_secs: i64,
        bucket_count: i64,
        microstructure_tilt: bool,
    ) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitAlgoOrder {
                spec: quantlab_core::AlgoOrderSpec {
                    parent_id: None,
                    symbol: symbol.to_uppercase(),
                    side,
                    total_quantity: qty.abs(),
                    limit_price: None,
                    params: quantlab_core::AlgoParams::Vwap {
                        duration_secs: duration_secs.max(0) as u64,
                        bucket_count: bucket_count.clamp(1, 500) as usize,
                        profile: quantlab_core::VolumeProfileMode::HistoricalIntradayCurve,
                        microstructure_tilt,
                        max_lag_pct: 0.20,
                    },
                    seed: None,
                    venue: None,
                    tag: "rhai-vwap".into(),
                },
            },
        });
    }

    fn pov_order(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        participation_rate: f64,
        min_child_qty: f64,
        max_child_qty: f64,
    ) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitAlgoOrder {
                spec: quantlab_core::AlgoOrderSpec {
                    parent_id: None,
                    symbol: symbol.to_uppercase(),
                    side,
                    total_quantity: qty.abs(),
                    limit_price: None,
                    params: quantlab_core::AlgoParams::Pov {
                        participation_rate: participation_rate.clamp(0.001, 0.50),
                        min_child_qty: min_child_qty.max(0.0),
                        max_child_qty: max_child_qty.max(0.0),
                    },
                    seed: None,
                    venue: None,
                    tag: "rhai-pov".into(),
                },
            },
        });
    }

    fn iceberg_order(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        display_qty: f64,
        limit_price: f64,
        post_only: bool,
        prefer_venue_native: bool,
    ) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitAlgoOrder {
                spec: quantlab_core::AlgoOrderSpec {
                    parent_id: None,
                    symbol: symbol.to_uppercase(),
                    side,
                    total_quantity: qty.abs(),
                    limit_price: if limit_price > 0.0 {
                        Some(limit_price)
                    } else {
                        None
                    },
                    params: quantlab_core::AlgoParams::Iceberg {
                        display_qty: display_qty.max(0.0),
                        display_variance_pct: 0.10,
                        post_only,
                        replenish_delay_ms: 0,
                        prefer_venue_native,
                    },
                    seed: None,
                    venue: None,
                    tag: "rhai-iceberg".into(),
                },
            },
        });
    }

    fn algo_is(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        duration_secs: i64,
        slice_count: i64,
        risk_aversion: f64,
        temp_impact_bps: f64,
    ) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitAlgoOrder {
                spec: quantlab_core::AlgoOrderSpec {
                    parent_id: None,
                    symbol: symbol.to_uppercase(),
                    side,
                    total_quantity: qty.abs(),
                    limit_price: None,
                    params: quantlab_core::AlgoParams::ImplementationShortfall {
                        duration_secs: duration_secs.max(0) as u64,
                        slice_count: slice_count.clamp(1, 500) as usize,
                        risk_aversion: risk_aversion.max(0.0),
                        temp_impact_bps: temp_impact_bps.max(0.01),
                        perm_impact_bps: 0.0,
                        volatility_ann: None,
                        adaptive_recompute: true,
                    },
                    seed: None,
                    venue: None,
                    tag: "rhai-is".into(),
                },
            },
        });
    }

    fn algo_is_opts(&mut self, symbol: ImmutableString, qty: f64, opts: rhai::Map) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let get_f64 = |k: &str| -> Option<f64> {
            opts.get(k).and_then(|v| {
                v.as_float()
                    .ok()
                    .or_else(|| v.as_int().ok().map(|i| i as f64))
            })
        };
        let duration_secs = opts
            .get("duration_secs")
            .and_then(|v| v.as_int().ok())
            .unwrap_or(60)
            .max(0) as u64;
        let slice_count = opts
            .get("slice_count")
            .and_then(|v| v.as_int().ok())
            .unwrap_or(6)
            .clamp(1, 500) as usize;
        let risk_aversion = get_f64("risk_aversion").unwrap_or(1.0).max(0.0);
        let temp_impact_bps = get_f64("temp_impact_bps").unwrap_or(5.0).max(0.01);
        let perm_impact_bps = get_f64("perm_impact_bps").unwrap_or(0.0).max(0.0);
        let volatility_ann = get_f64("volatility_ann").filter(|v| v.is_finite() && *v > 0.0);
        let adaptive_recompute = opts
            .get("adaptive_recompute")
            .and_then(|v| v.as_bool().ok())
            .unwrap_or(true);
        let limit_price = get_f64("limit_price").filter(|p| p.is_finite() && *p > 0.0);
        let venue = opts
            .get("venue")
            .and_then(|v| v.clone().into_string().ok())
            .filter(|s| !s.trim().is_empty());
        let tag = opts
            .get("tag")
            .and_then(|v| v.clone().into_string().ok())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "rhai-is".into());

        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitAlgoOrder {
                spec: quantlab_core::AlgoOrderSpec {
                    parent_id: None,
                    symbol: symbol.to_uppercase(),
                    side,
                    total_quantity: qty.abs(),
                    limit_price,
                    params: quantlab_core::AlgoParams::ImplementationShortfall {
                        duration_secs,
                        slice_count,
                        risk_aversion,
                        temp_impact_bps,
                        perm_impact_bps,
                        volatility_ann,
                        adaptive_recompute,
                    },
                    seed: None,
                    venue,
                    tag,
                },
            },
        });
    }

    fn cancel_algo(&mut self, parent_id: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::CancelAlgoOrder {
                parent_id: parent_id.to_string(),
            },
        });
    }

    fn set_option_filter(
        &mut self,
        min_dte: f64,
        max_dte: f64,
        min_abs_delta: f64,
        max_abs_delta: f64,
        max_strikes_around_atm: i64,
    ) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SetOptionFilter {
                filter: quantlab_core::OptionChainFilter {
                    dte_range: if max_dte > 0.0 {
                        Some((min_dte.max(0.0), max_dte))
                    } else {
                        None
                    },
                    abs_delta_range: if max_abs_delta > 0.0 {
                        Some((min_abs_delta.max(0.0), max_abs_delta))
                    } else {
                        None
                    },
                    max_strikes_around_atm: if max_strikes_around_atm > 0 {
                        Some(max_strikes_around_atm as usize)
                    } else {
                        None
                    },
                    min_open_interest: None,
                    rights: None,
                },
            },
        });
    }

    fn portfolio_delta(&mut self, underlying: ImmutableString) -> f64 {
        let up = underlying.trim().to_uppercase();
        let st = self.inner.lock();
        let Some(p) = st.portfolio.as_ref() else {
            return 0.0;
        };
        if up.is_empty() {
            p.portfolio_greeks.net_delta_dollars
        } else {
            p.portfolio_greeks
                .by_underlying
                .get(&up)
                .map(|g| g.net_delta_dollars)
                .unwrap_or(0.0)
        }
    }

    fn portfolio_gamma(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_gamma_1pct_dollars)
            .unwrap_or(0.0)
    }

    fn portfolio_vega(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_vega_1vol_dollars)
            .unwrap_or(0.0)
    }

    fn portfolio_theta(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_theta_daily_dollars)
            .unwrap_or(0.0)
    }

    fn portfolio_vanna(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_vanna_dollars)
            .unwrap_or(0.0)
    }

    fn portfolio_volga(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_volga_dollars)
            .unwrap_or(0.0)
    }

    fn portfolio_charm(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_charm_daily_dollars)
            .unwrap_or(0.0)
    }

    fn portfolio_veta(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_veta_daily_dollars)
            .unwrap_or(0.0)
    }

    fn margin_utilization_pct(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.margin_utilization_pct)
            .unwrap_or(0.0)
    }

    fn liquidation_distance_pct(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.liquidation_distance_pct)
            .unwrap_or(100.0)
    }

    #[allow(clippy::too_many_arguments)]
    fn sabr_iv(
        &mut self,
        forward: f64,
        strike: f64,
        t_years: f64,
        alpha: f64,
        beta: f64,
        rho: f64,
        nu: f64,
    ) -> f64 {
        quantlab_core::SabrParams {
            alpha,
            beta,
            rho,
            nu,
        }
        .implied_vol(forward, strike, t_years)
    }

    #[allow(clippy::type_complexity)]
    fn essvi_surface_iv(&mut self, chain_map: Map, strike: f64, t_years: f64) -> f64 {
        let as_f64 = |d: &Dynamic| {
            d.as_float()
                .ok()
                .or_else(|| d.as_int().ok().map(|i| i as f64))
        };
        let spot = chain_map
            .get("underlying_price")
            .and_then(as_f64)
            .unwrap_or(0.0);
        let ts_ns = chain_map
            .get("ts_ns")
            .and_then(|d| d.as_int().ok())
            .unwrap_or(0);
        let Some(arr) = chain_map
            .get("contracts")
            .and_then(|d| d.clone().try_cast::<rhai::Array>())
        else {
            return 0.0;
        };
        let mut by_exp: std::collections::BTreeMap<u32, (f64, Vec<(f64, f64)>)> =
            std::collections::BTreeMap::new();
        for item in arr {
            let Some(cm) = item.try_cast::<Map>() else {
                continue;
            };
            let ymd = cm
                .get("expiry_ymd")
                .and_then(|d| d.as_int().ok())
                .unwrap_or(0) as u32;
            let exp_ts = cm
                .get("expiry_ts_ns")
                .and_then(|d| d.as_int().ok())
                .unwrap_or(0);
            let k = cm.get("strike").and_then(as_f64).unwrap_or(0.0);
            let iv = cm.get("mark_iv").and_then(as_f64).unwrap_or(0.0);
            let dte = (exp_ts - ts_ns) as f64 / 86_400_000_000_000.0;
            if ymd > 0 && dte > 1e-3 && k > 0.0 && iv > 1e-4 {
                let entry = by_exp
                    .entry(ymd)
                    .or_insert_with(|| (dte / quantlab_core::DAYS_PER_YEAR, Vec::new()));
                entry.1.push((k, iv));
            }
        }
        let raw_slices: Vec<quantlab_core::RawVolSlice> = by_exp
            .into_iter()
            .filter(|(_, (_, pts))| pts.len() >= 3)
            .map(|(ymd, (t, pts))| (ymd, t, spot, pts))
            .collect();
        quantlab_core::EssviSurface::fit_slices("UND", spot, &raw_slices)
            .map(|s| s.implied_vol(strike, spot, t_years))
            .unwrap_or(0.0)
    }

    fn submit_combo(
        &mut self,
        underlying: ImmutableString,
        kind: ImmutableString,
        legs: rhai::Array,
        qty: f64,
        net_limit_price: f64,
        tag: ImmutableString,
    ) {
        let parsed_kind = match kind.trim().to_ascii_lowercase().as_str() {
            "vertical" => quantlab_core::ComboStrategyKind::Vertical,
            "straddle" => quantlab_core::ComboStrategyKind::Straddle,
            "strangle" => quantlab_core::ComboStrategyKind::Strangle,
            "iron_condor" => quantlab_core::ComboStrategyKind::IronCondor,
            "calendar" => quantlab_core::ComboStrategyKind::Calendar,
            "covered_call" => quantlab_core::ComboStrategyKind::CoveredCall,
            _ => quantlab_core::ComboStrategyKind::Custom,
        };
        let mut parsed_legs = Vec::with_capacity(legs.len());
        for item in legs {
            if let Some(m) = item.try_cast::<rhai::Map>() {
                let sym = m
                    .get("symbol")
                    .and_then(|v| v.clone().try_cast::<ImmutableString>())
                    .map(|s| s.to_uppercase())
                    .unwrap_or_default();
                if sym.is_empty() {
                    continue;
                }
                let side_str = m
                    .get("side")
                    .and_then(|v| v.clone().try_cast::<ImmutableString>())
                    .map(|s| s.to_ascii_lowercase())
                    .unwrap_or_else(|| "buy".to_string());
                let side = if side_str == "sell" || side_str == "short" {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                let ratio = m
                    .get("ratio")
                    .and_then(|v| v.clone().try_cast::<i64>())
                    .unwrap_or(1)
                    .max(1) as u32;
                let con_id = m
                    .get("con_id")
                    .and_then(|v| v.clone().try_cast::<i64>())
                    .filter(|&id| id > 0);
                parsed_legs.push(quantlab_core::ComboLeg {
                    symbol: sym,
                    side,
                    ratio,
                    con_id,
                });
            }
        }
        if parsed_legs.len() < 2 {
            return;
        }
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitCombo {
                combo: quantlab_core::ComboOrderRequest {
                    combo_id: None,
                    kind: parsed_kind,
                    underlying: underlying.trim().to_uppercase(),
                    quantity: qty.abs(),
                    legs: parsed_legs,
                    net_limit_price: if net_limit_price.is_finite() && net_limit_price.abs() > 1e-12
                    {
                        Some(net_limit_price)
                    } else {
                        None
                    },
                    venue: None,
                    tag: tag.to_string(),
                },
            },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn iron_condor(
        &mut self,
        underlying: ImmutableString,
        long_put_sym: ImmutableString,
        short_put_sym: ImmutableString,
        short_call_sym: ImmutableString,
        long_call_sym: ImmutableString,
        qty: f64,
        min_credit: f64,
        tag: ImmutableString,
    ) {
        let legs = vec![
            quantlab_core::ComboLeg {
                symbol: long_put_sym.to_uppercase(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
            quantlab_core::ComboLeg {
                symbol: short_put_sym.to_uppercase(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
            quantlab_core::ComboLeg {
                symbol: short_call_sym.to_uppercase(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
            quantlab_core::ComboLeg {
                symbol: long_call_sym.to_uppercase(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
        ];
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitCombo {
                combo: quantlab_core::ComboOrderRequest {
                    combo_id: None,
                    kind: quantlab_core::ComboStrategyKind::IronCondor,
                    underlying: underlying.trim().to_uppercase(),
                    quantity: qty.abs(),
                    legs,
                    net_limit_price: if min_credit.is_finite() && min_credit > 0.0 {
                        Some(-min_credit)
                    } else {
                        None
                    },
                    venue: None,
                    tag: tag.to_string(),
                },
            },
        });
    }

    fn vertical_spread(
        &mut self,
        underlying: ImmutableString,
        buy_sym: ImmutableString,
        sell_sym: ImmutableString,
        qty: f64,
        net_limit_price: f64,
        tag: ImmutableString,
    ) {
        let legs = vec![
            quantlab_core::ComboLeg {
                symbol: buy_sym.to_uppercase(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
            quantlab_core::ComboLeg {
                symbol: sell_sym.to_uppercase(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
        ];
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitCombo {
                combo: quantlab_core::ComboOrderRequest {
                    combo_id: None,
                    kind: quantlab_core::ComboStrategyKind::Vertical,
                    underlying: underlying.trim().to_uppercase(),
                    quantity: qty.abs(),
                    legs,
                    net_limit_price: if net_limit_price.is_finite() && net_limit_price.abs() > 1e-12
                    {
                        Some(net_limit_price)
                    } else {
                        None
                    },
                    venue: None,
                    tag: tag.to_string(),
                },
            },
        });
    }

    fn stop_order(&mut self, symbol: ImmutableString, qty: f64, stop_price: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req = OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Stop, qty.abs());
        req.stop_price = Some(stop_price);
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn stop_limit_order(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        stop_price: f64,
        limit_price: f64,
    ) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::StopLimit, qty.abs());
        req.stop_price = Some(stop_price);
        req.limit_price = Some(limit_price);
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn trailing_stop(&mut self, symbol: ImmutableString, qty: f64, trailing_pct: f64) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req = OrderRequest::simple(
            symbol.to_uppercase(),
            side,
            OrderType::TrailingStop,
            qty.abs(),
        );
        req.trailing_pct = Some(trailing_pct.abs());
        req.tag = format!("trail-{trailing_pct:.2}%");
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn bracket_order(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        take_profit_price: f64,
        stop_loss_price: f64,
    ) {
        if qty.abs() <= 1e-12 {
            return;
        }
        let side = if qty > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let mut req =
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Market, qty.abs());
        req.take_profit = Some(take_profit_price);
        req.stop_loss = Some(stop_loss_price);
        req.tag = "bracket-entry".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    fn cancel_order(&mut self, order_id: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::CancelOrder {
                order_id: order_id.to_string(),
            },
        });
    }

    fn liquidate(&mut self, symbol: ImmutableString) {
        let sym = symbol.trim().to_uppercase();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Liquidate {
                symbol: if sym.is_empty() { None } else { Some(sym) },
                tag: String::new(),
            },
        });
    }

    fn liquidate_all(&mut self) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Liquidate {
                symbol: None,
                tag: String::new(),
            },
        });
    }

    fn cancel_all(&mut self, symbol: ImmutableString) {
        let sym = symbol.trim().to_uppercase();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::CancelAll {
                symbol: if sym.is_empty() { None } else { Some(sym) },
            },
        });
    }

    fn log(&mut self, msg: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Log {
                level: "INFO".into(),
                message: msg.to_string(),
            },
        });
    }

    fn warn(&mut self, msg: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Log {
                level: "WARN".into(),
                message: msg.to_string(),
            },
        });
    }

    fn plot(&mut self, chart: ImmutableString, series: ImmutableString, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Plot {
                chart: chart.to_string(),
                series: series.to_string(),
                value,
            },
        });
    }

    fn store_get(&mut self, key: ImmutableString) -> ImmutableString {
        self.inner
            .lock()
            .object_store
            .get(key.as_str())
            .cloned()
            .unwrap_or_default()
            .into()
    }

    fn store_set(&mut self, key: ImmutableString, value: ImmutableString) {
        let mut g = self.inner.lock();
        g.object_store.insert(key.to_string(), value.to_string());
        g.pending_actions.push(StrategyAction {
            kind: StrategyActionKind::StoreSet {
                key: key.to_string(),
                value: value.to_string(),
            },
        });
    }

    fn now_ns(&mut self) -> i64 {
        self.inner.lock().ts_ns
    }

    fn onnx_load(&mut self, alias: ImmutableString, rel_path: ImmutableString) -> bool {
        let onnx = self.inner.lock().onnx.clone();
        let res = onnx.lock().load_file(alias.as_str(), rel_path.as_str());
        if let Err(err) = res {
            self.warn(format!("onnx_load('{alias}') failed: {err}").into());
            return false;
        }
        true
    }

    fn onnx_load_store(&mut self, alias: ImmutableString, key: ImmutableString) -> bool {
        let (onnx, store) = {
            let g = self.inner.lock();
            (g.onnx.clone(), g.object_store.clone())
        };
        let res = onnx
            .lock()
            .load_from_object_store(alias.as_str(), key.as_str(), &store);
        if let Err(err) = res {
            self.warn(format!("onnx_load_store('{alias}') failed: {err}").into());
            return false;
        }
        true
    }

    fn onnx_predict(&mut self, alias: ImmutableString, features: Array) -> f64 {
        let vec: Vec<f64> = features
            .into_iter()
            .map(|v| {
                v.as_float()
                    .ok()
                    .or_else(|| v.as_int().ok().map(|i| i as f64))
                    .unwrap_or(0.0)
            })
            .collect();
        let onnx = self.inner.lock().onnx.clone();
        let mut g = onnx.lock();
        g.predict_scalar(alias.as_str(), &vec).unwrap_or(0.0)
    }

    fn onnx_predict_vec(&mut self, alias: ImmutableString, features: Array) -> Array {
        let vec: Vec<f64> = features
            .into_iter()
            .map(|v| {
                v.as_float()
                    .ok()
                    .or_else(|| v.as_int().ok().map(|i| i as f64))
                    .unwrap_or(0.0)
            })
            .collect();
        let onnx = self.inner.lock().onnx.clone();
        let mut g = onnx.lock();
        match g.predict_vec(alias.as_str(), &vec) {
            Ok(out) => out.into_iter().map(Dynamic::from).collect(),
            Err(_) => Array::new(),
        }
    }

    fn onnx_predict_tensor(&mut self, alias: ImmutableString, shape: Array, data: Array) -> Map {
        let dims: Vec<usize> = shape
            .into_iter()
            .filter_map(|v| {
                v.as_int()
                    .ok()
                    .or_else(|| v.as_float().ok().map(|f| f as i64))
                    .filter(|&d| d > 0)
                    .map(|d| d as usize)
            })
            .collect();
        let flat: Vec<f64> = data
            .into_iter()
            .map(|v| {
                v.as_float()
                    .ok()
                    .or_else(|| v.as_int().ok().map(|i| i as f64))
                    .unwrap_or(0.0)
            })
            .collect();
        let onnx = self.inner.lock().onnx.clone();
        let mut g = onnx.lock();
        let mut out_map = Map::new();
        if let Ok(heads) = g.predict_tensor(alias.as_str(), &dims, &flat) {
            for (h_name, vals) in heads {
                let arr: Array = vals.into_iter().map(Dynamic::from).collect();
                out_map.insert(h_name.into(), Dynamic::from(arr));
            }
        }
        out_map
    }

    fn onnx_predict_seq(
        &mut self,
        alias: ImmutableString,
        symbol: ImmutableString,
        seq_len: i64,
        step_features: Array,
    ) -> Map {
        let vec: Vec<f64> = step_features
            .into_iter()
            .map(|v| {
                v.as_float()
                    .ok()
                    .or_else(|| v.as_int().ok().map(|i| i as f64))
                    .unwrap_or(0.0)
            })
            .collect();
        let onnx = self.inner.lock().onnx.clone();
        let mut g = onnx.lock();
        let primary_name = g
            .primary_output_name(alias.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| "output".into());
        let mut out_map = Map::new();
        match g.push_and_predict_seq(
            alias.as_str(),
            symbol.as_str(),
            seq_len.max(1) as usize,
            &vec,
        ) {
            Ok(Some(heads)) => {
                out_map.insert("ready".into(), Dynamic::from(true));
                let mut primary_val = 0.0_f64;
                let mut primary_set = false;
                for (h_name, vals) in heads {
                    let first = vals.first().copied().unwrap_or(0.0);
                    if h_name == primary_name || !primary_set {
                        primary_val = first;
                        primary_set = true;
                    }
                    out_map.insert(h_name.clone().into(), Dynamic::from(first));
                    let arr: Array = vals.into_iter().map(Dynamic::from).collect();
                    out_map.insert(format!("{h_name}_vec").into(), Dynamic::from(arr));
                }
                out_map.insert("value".into(), Dynamic::from(primary_val));
            }
            Ok(None) => {
                out_map.insert("ready".into(), Dynamic::from(false));
                out_map.insert("value".into(), Dynamic::from(0.0_f64));
            }
            Err(err) => {
                drop(g);
                self.warn(format!("onnx_predict_seq('{alias}') failed: {err}").into());
                out_map.insert("ready".into(), Dynamic::from(false));
                out_map.insert("value".into(), Dynamic::from(0.0_f64));
            }
        }
        out_map
    }

    fn onnx_bind_seq(
        &mut self,
        alias: ImmutableString,
        model_path: ImmutableString,
        seq_len: i64,
        features: Array,
    ) {
        let feats: Vec<String> = features
            .into_iter()
            .filter_map(|v| v.into_string().ok())
            .collect();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::OnnxBind {
                alias: alias.to_string(),
                model_path: model_path.to_string(),
                features: feats,
                seq_len: Some(seq_len.max(1) as usize),
            },
        });
    }

    fn onnx_head(&mut self, alias: ImmutableString, head: ImmutableString) -> f64 {
        let key = format!("onnx:{}:{}", alias.trim().to_lowercase(), head.trim());
        self.inner
            .lock()
            .indicators
            .get(&key)
            .map(|v| v.value)
            .unwrap_or(0.0)
    }
}

pub fn create_rhai_engine() -> Engine {
    let mut engine = Engine::new();
    engine.set_max_operations(5_000_000);
    engine.set_max_call_levels(64);
    engine.set_max_expr_depths(64, 64);

    engine
        .register_type_with_name::<ScriptContext>("AlgoContext")
        .register_fn("param_str", ScriptContext::param_str)
        .register_fn("param_symbol", ScriptContext::param_symbol)
        .register_fn("param_int", ScriptContext::param_int)
        .register_fn("param_float", ScriptContext::param_float)
        .register_fn("state_set", ScriptContext::state_set)
        .register_fn("state_get", ScriptContext::state_get)
        .register_fn("state_str", ScriptContext::state_str)
        .register_fn("state_float", ScriptContext::state_float)
        .register_fn("state_int", ScriptContext::state_int)
        .register_fn("is_warming_up", ScriptContext::is_warming_up)
        // Indicators
        .register_fn("sma", ScriptContext::sma)
        .register_fn("ema", ScriptContext::ema)
        .register_fn("dema", ScriptContext::dema)
        .register_fn("tema", ScriptContext::tema)
        .register_fn("wma", ScriptContext::wma)
        .register_fn("rsi", ScriptContext::rsi)
        .register_fn("stoch", ScriptContext::stoch)
        .register_fn("willr", ScriptContext::willr)
        .register_fn("cci", ScriptContext::cci)
        .register_fn("roc", ScriptContext::roc)
        .register_fn("mom", ScriptContext::mom)
        .register_fn("bb", ScriptContext::bb)
        .register_fn("keltner", ScriptContext::keltner)
        .register_fn("donchian", ScriptContext::donchian)
        .register_fn("macd", ScriptContext::macd)
        .register_fn("atr", ScriptContext::atr)
        .register_fn("adx", ScriptContext::adx)
        .register_fn("stddev", ScriptContext::stddev)
        .register_fn("zscore", ScriptContext::zscore)
        .register_fn("vwap", ScriptContext::vwap)
        .register_fn("rolling_vwap", ScriptContext::rolling_vwap)
        .register_fn("obv", ScriptContext::obv)
        .register_fn("ind_ready", ScriptContext::ind_ready)
        .register_fn("ind_value", ScriptContext::ind_value)
        .register_fn("ind_aux", ScriptContext::ind_aux)
        // Consolidators & Schedules
        .register_fn("consolidate", ScriptContext::consolidate)
        .register_fn("schedule_every", ScriptContext::schedule_every)
        .register_fn("set_calendar", ScriptContext::set_calendar)
        .register_fn("schedule_rule", ScriptContext::schedule_rule)
        .register_fn("schedule_rule", ScriptContext::schedule_rule_cal)
        .register_fn("register_universe", ScriptContext::register_universe)
        .register_fn(
            "register_universe_fine",
            ScriptContext::register_universe_fine,
        )
        .register_fn("history", ScriptContext::history)
        .register_fn("history", ScriptContext::history_res)
        .register_fn("fundamental", ScriptContext::fundamental)
        .register_fn("days_to_earnings", ScriptContext::days_to_earnings)
        // Portfolio
        .register_fn("cash", ScriptContext::cash)
        .register_fn("equity", ScriptContext::equity)
        .register_fn("position_qty", ScriptContext::position_qty)
        .register_fn("position_avg_cost", ScriptContext::position_avg_cost)
        .register_fn("is_invested", ScriptContext::is_invested)
        .register_fn("last_price", ScriptContext::last_price)
        // HFT Microstructure Signals
        .register_fn("microprice", ScriptContext::microprice)
        .register_fn("micro_div_bps", ScriptContext::micro_div_bps)
        .register_fn("spread_bps", ScriptContext::spread_bps)
        .register_fn("obi", ScriptContext::obi)
        .register_fn("obi_l5", ScriptContext::obi_l5)
        .register_fn("ofi", ScriptContext::ofi)
        .register_fn("ofi_zscore", ScriptContext::ofi_zscore)
        .register_fn("tfi", ScriptContext::tfi)
        .register_fn("vpin", ScriptContext::vpin)
        .register_fn("micro_vol_bps", ScriptContext::micro_vol_bps)
        .register_fn("kyle_lambda", ScriptContext::kyle_lambda)
        .register_fn("tick_rate_hz", ScriptContext::tick_rate_hz)
        // Orders
        .register_fn("set_holdings", ScriptContext::set_holdings)
        .register_fn("set_holdings", ScriptContext::set_holdings_tag)
        .register_fn("rebalance", ScriptContext::rebalance)
        .register_fn(
            "optimize_equity_basket",
            ScriptContext::optimize_equity_basket,
        )
        .register_fn(
            "optimize_equity_basket",
            ScriptContext::optimize_equity_basket_opts,
        )
        .register_fn("market_order", ScriptContext::market_order)
        .register_fn("market_on_open", ScriptContext::market_on_open)
        .register_fn("market_on_close", ScriptContext::market_on_close)
        .register_fn("limit_on_open", ScriptContext::limit_on_open)
        .register_fn("limit_on_close", ScriptContext::limit_on_close)
        .register_fn("extended_hours_limit", ScriptContext::extended_hours_limit)
        .register_fn("market_order_on", ScriptContext::market_order_on)
        .register_fn("buy_on", ScriptContext::buy_on)
        .register_fn("sell_on", ScriptContext::sell_on)
        .register_fn("limit_order", ScriptContext::limit_order)
        .register_fn("post_only_limit", ScriptContext::post_only_limit)
        .register_fn("ioc_limit", ScriptContext::ioc_limit)
        .register_fn("fok_limit", ScriptContext::fok_limit)
        .register_fn("modify_order", ScriptContext::modify_order)
        .register_fn("amend_order", ScriptContext::amend_order)
        .register_fn("smart_buy", ScriptContext::smart_buy)
        .register_fn("smart_sell", ScriptContext::smart_sell)
        .register_fn("smart_limit_order", ScriptContext::smart_limit_order)
        .register_fn("smart_maker_buy", ScriptContext::smart_maker_buy)
        .register_fn("smart_maker_sell", ScriptContext::smart_maker_sell)
        .register_fn(
            "smart_maker_limit_order",
            ScriptContext::smart_maker_limit_order,
        )
        .register_fn("quote_two_sided", ScriptContext::quote_two_sided)
        .register_fn("twap_order", ScriptContext::twap_order)
        .register_fn("vwap_order", ScriptContext::vwap_order)
        .register_fn("pov_order", ScriptContext::pov_order)
        .register_fn("iceberg_order", ScriptContext::iceberg_order)
        .register_fn("algo_is", ScriptContext::algo_is)
        .register_fn("algo_is", ScriptContext::algo_is_opts)
        .register_fn("is_order", ScriptContext::algo_is)
        .register_fn("is_order", ScriptContext::algo_is_opts)
        .register_fn("cancel_algo", ScriptContext::cancel_algo)
        .register_fn("set_option_filter", ScriptContext::set_option_filter)
        .register_fn("portfolio_delta", ScriptContext::portfolio_delta)
        .register_fn("portfolio_gamma", ScriptContext::portfolio_gamma)
        .register_fn("portfolio_vega", ScriptContext::portfolio_vega)
        .register_fn("portfolio_theta", ScriptContext::portfolio_theta)
        .register_fn("portfolio_vanna", ScriptContext::portfolio_vanna)
        .register_fn("portfolio_volga", ScriptContext::portfolio_volga)
        .register_fn("portfolio_charm", ScriptContext::portfolio_charm)
        .register_fn("portfolio_veta", ScriptContext::portfolio_veta)
        .register_fn(
            "margin_utilization_pct",
            ScriptContext::margin_utilization_pct,
        )
        .register_fn(
            "liquidation_distance_pct",
            ScriptContext::liquidation_distance_pct,
        )
        .register_fn("sabr_iv", ScriptContext::sabr_iv)
        .register_fn("essvi_surface_iv", ScriptContext::essvi_surface_iv)
        .register_fn("submit_combo", ScriptContext::submit_combo)
        .register_fn("iron_condor", ScriptContext::iron_condor)
        .register_fn("vertical_spread", ScriptContext::vertical_spread)
        .register_fn("stop_order", ScriptContext::stop_order)
        .register_fn("stop_limit_order", ScriptContext::stop_limit_order)
        .register_fn("trailing_stop", ScriptContext::trailing_stop)
        .register_fn("bracket_order", ScriptContext::bracket_order)
        .register_fn("cancel_order", ScriptContext::cancel_order)
        .register_fn("liquidate", ScriptContext::liquidate)
        .register_fn("liquidate", ScriptContext::liquidate_all)
        .register_fn("cancel_all", ScriptContext::cancel_all)
        // Telemetry & Object Store
        .register_fn("log", ScriptContext::log)
        .register_fn("warn", ScriptContext::warn)
        .register_fn("plot", ScriptContext::plot)
        .register_fn("store_get", ScriptContext::store_get)
        .register_fn("store_set", ScriptContext::store_set)
        .register_fn("now_ns", ScriptContext::now_ns)
        // In-Process ONNX Runtime Microsecond ML Inference
        .register_fn("onnx_load", ScriptContext::onnx_load)
        .register_fn("onnx_load_store", ScriptContext::onnx_load_store)
        .register_fn("onnx_predict", ScriptContext::onnx_predict)
        .register_fn("onnx_predict_vec", ScriptContext::onnx_predict_vec)
        .register_fn("onnx_predict_tensor", ScriptContext::onnx_predict_tensor)
        .register_fn("onnx_predict_seq", ScriptContext::onnx_predict_seq)
        .register_fn("onnx_bind_seq", ScriptContext::onnx_bind_seq)
        .register_fn("onnx_head", ScriptContext::onnx_head);

    engine
}

pub fn compile_rhai_project(project_dir: &Path, entry_file: &str) -> Result<AST> {
    let engine = create_rhai_engine();
    let combined = assemble_rhai_source(project_dir, entry_file)?;
    engine
        .compile(&combined)
        .map_err(|e| anyhow!("Rhai compile error: {e}"))
}

fn assemble_rhai_source(project_dir: &Path, entry_file: &str) -> Result<String> {
    let entry_path = project_dir.join(entry_file);
    let main_src = fs::read_to_string(&entry_path)
        .with_context(|| format!("read rhai entry file {}", entry_path.display()))?;

    let mut helpers = Vec::new();
    if let Ok(entries) = fs::read_dir(project_dir) {
        for ent in entries.flatten() {
            let p = ent.path();
            if p.is_file()
                && p.extension().and_then(|e| e.to_str()) == Some("rhai")
                && p.file_name().and_then(|n| n.to_str()) != Some(entry_file)
            {
                helpers.push(p);
            }
        }
    }
    helpers.sort();

    let mut combined = String::new();
    for h in helpers {
        let txt = fs::read_to_string(&h)?;
        combined.push_str(&txt);
        combined.push('\n');
    }
    combined.push_str(&main_src);
    Ok(combined)
}

pub struct RhaiStrategyRuntime {
    engine: Engine,
    ast: AST,
    scope: Scope<'static>,
    ctx: ScriptContext,
    has_initialize: bool,
    has_on_bar: bool,
    has_on_tick: bool,
    has_on_orderbook: bool,
    has_on_option_chain: bool,
    option_filter: Option<quantlab_core::OptionChainFilter>,
    has_on_consolidated_bar: bool,
    has_on_schedule: bool,
    has_on_universe_selection: bool,
    has_on_securities_changed: bool,
    has_on_order_event: bool,
    has_on_end: bool,
}

impl RhaiStrategyRuntime {
    pub fn load(
        project_dir: &Path,
        entry_file: &str,
        parameters: HashMap<String, Value>,
    ) -> Result<Self> {
        let engine = create_rhai_engine();
        let source = assemble_rhai_source(project_dir, entry_file)?;
        let ast = engine
            .compile(&source)
            .map_err(|e| anyhow!("Rhai syntax/compile error: {e}"))?;

        let mut has_initialize = false;
        let mut has_on_bar = false;
        let mut has_on_tick = false;
        let mut has_on_orderbook = false;
        let mut has_on_option_chain = false;
        let mut has_on_consolidated_bar = false;
        let mut has_on_schedule = false;
        let mut has_on_universe_selection = false;
        let mut has_on_securities_changed = false;
        let mut has_on_order_event = false;
        let mut has_on_end = false;
        for f in ast.iter_functions() {
            match (f.name, f.params.len()) {
                ("initialize", 1) => has_initialize = true,
                ("on_bar", 2) => has_on_bar = true,
                ("on_tick", 2) => has_on_tick = true,
                ("on_orderbook", 2) => has_on_orderbook = true,
                ("on_option_chain", 2) => has_on_option_chain = true,
                ("on_consolidated_bar", 3) => has_on_consolidated_bar = true,
                ("on_schedule", 2) => has_on_schedule = true,
                ("on_universe_selection", 2) => has_on_universe_selection = true,
                ("on_securities_changed", 3) => has_on_securities_changed = true,
                ("on_order_event", 2) => has_on_order_event = true,
                ("on_end_of_algorithm", 1) => has_on_end = true,
                _ => {}
            }
        }

        let mut scope = Scope::new();
        engine.run_ast_with_scope(&mut scope, &ast)?;

        let shared = Arc::new(Mutex::new(SharedState {
            parameters,
            onnx: Arc::new(Mutex::new(OnnxModelRegistry::new(Some(
                project_dir.to_path_buf(),
            )))),
            ..Default::default()
        }));

        Ok(Self {
            engine,
            ast,
            scope,
            ctx: ScriptContext { inner: shared },
            has_initialize,
            has_on_bar,
            has_on_tick,
            has_on_orderbook,
            has_on_option_chain,
            option_filter: None,
            has_on_consolidated_bar,
            has_on_schedule,
            has_on_universe_selection,
            has_on_securities_changed,
            has_on_order_event,
            has_on_end,
        })
    }

    fn sync_view(&self, view: &RuntimeContextView<'_>) {
        let mut g = self.ctx.inner.lock();
        g.ts_ns = view.ts_ns;
        g.is_warming_up = view.is_warming_up;
        g.portfolio = Some(view.portfolio.clone());
        g.indicators = view.indicators.snapshot_all();
        g.microstructure = view.microstructure.snapshot_all();
        g.last_prices = view.last_prices.clone();
        g.object_store = view.object_store.clone();
        g.history = view.history.cloned();
    }

    fn drain_actions(&self) -> Vec<StrategyAction> {
        let mut g = self.ctx.inner.lock();
        std::mem::take(&mut g.pending_actions)
    }

    fn flush_pending_registrations(
        &self,
        registry: &mut IndicatorRegistry,
        consolidators: &mut ConsolidatorRegistry,
        schedules: &mut Vec<(usize, String)>,
    ) {
        let (inds, cons, scheds) = {
            let mut g = self.ctx.inner.lock();
            (
                std::mem::take(&mut g.pending_indicators),
                std::mem::take(&mut g.pending_consolidators),
                std::mem::take(&mut g.pending_schedules),
            )
        };
        for ind in inds {
            match ind {
                PendingIndicator::Sma(s, p) => {
                    registry.register_sma(&s, p);
                }
                PendingIndicator::Ema(s, p) => {
                    registry.register_ema(&s, p);
                }
                PendingIndicator::Dema(s, p) => {
                    registry.register_dema(&s, p);
                }
                PendingIndicator::Tema(s, p) => {
                    registry.register_tema(&s, p);
                }
                PendingIndicator::Wma(s, p) => {
                    registry.register_wma(&s, p);
                }
                PendingIndicator::Rsi(s, p) => {
                    registry.register_rsi(&s, p);
                }
                PendingIndicator::Stoch(s, p, d) => {
                    registry.register_stoch(&s, p, d);
                }
                PendingIndicator::WillR(s, p) => {
                    registry.register_willr(&s, p);
                }
                PendingIndicator::Cci(s, p) => {
                    registry.register_cci(&s, p);
                }
                PendingIndicator::Roc(s, p) => {
                    registry.register_roc(&s, p);
                }
                PendingIndicator::Mom(s, p) => {
                    registry.register_mom(&s, p);
                }
                PendingIndicator::Bb(s, p, k) => {
                    registry.register_bb(&s, p, k);
                }
                PendingIndicator::Keltner(s, p, m) => {
                    registry.register_keltner(&s, p, m);
                }
                PendingIndicator::Donchian(s, p) => {
                    registry.register_donchian(&s, p);
                }
                PendingIndicator::Macd(s, f, sl, sig) => {
                    registry.register_macd(&s, f, sl, sig);
                }
                PendingIndicator::Atr(s, p) => {
                    registry.register_atr(&s, p);
                }
                PendingIndicator::Adx(s, p) => {
                    registry.register_adx(&s, p);
                }
                PendingIndicator::StdDev(s, p) => {
                    registry.register_stddev(&s, p);
                }
                PendingIndicator::ZScore(s, p) => {
                    registry.register_zscore(&s, p);
                }
                PendingIndicator::Vwap(s) => {
                    registry.register_vwap(&s);
                }
                PendingIndicator::RollingVwap(s, p) => {
                    registry.register_rolling_vwap(&s, p);
                }
                PendingIndicator::Obv(s) => {
                    registry.register_obv(&s);
                }
            }
        }
        for (sym, secs) in cons {
            consolidators.register(&sym, secs);
        }
        schedules.extend(scheds);
    }
}

fn bar_to_map(bar: &Bar) -> Map {
    let mut m = Map::new();
    m.insert("symbol".into(), Dynamic::from(bar.symbol.clone()));
    m.insert("ts_ns".into(), Dynamic::from(bar.ts_ns));
    m.insert("open".into(), Dynamic::from(bar.open));
    m.insert("high".into(), Dynamic::from(bar.high));
    m.insert("low".into(), Dynamic::from(bar.low));
    m.insert("close".into(), Dynamic::from(bar.close));
    m.insert("volume".into(), Dynamic::from(bar.volume));
    m
}

impl StrategyRuntime for RhaiStrategyRuntime {
    fn language(&self) -> StrategyLanguage {
        StrategyLanguage::Rhai
    }

    fn initialize(
        &mut self,
        init_ctx: &mut StrategyInitContext<'_>,
    ) -> Result<Vec<StrategyAction>> {
        {
            let mut g = self.ctx.inner.lock();
            g.parameters = init_ctx.parameters.clone();
            g.object_store = init_ctx.object_store.clone();
        }
        if self.has_initialize {
            let _ = self
                .engine
                .call_fn::<Dynamic>(
                    &mut self.scope,
                    &self.ast,
                    "initialize",
                    (self.ctx.clone(),),
                )
                .map_err(|e| anyhow!("Rhai initialize() error: {e}"))?;
        }
        self.flush_pending_registrations(
            init_ctx.indicators,
            init_ctx.consolidators,
            init_ctx.schedules,
        );
        let acts = self.drain_actions();
        for a in &acts {
            if let StrategyActionKind::SetOptionFilter { filter } = &a.kind {
                self.option_filter = Some(filter.clone());
            }
        }
        Ok(acts)
    }

    fn on_bar(&mut self, bar: &Bar, view: &RuntimeContextView<'_>) -> Result<Vec<StrategyAction>> {
        if !self.has_on_bar {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_bar",
                (self.ctx.clone(), bar_to_map(bar)),
            )
            .map_err(|e| anyhow!("Rhai on_bar() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_tick(
        &mut self,
        tick: &Tick,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_tick {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let mut m = Map::new();
        m.insert("symbol".into(), Dynamic::from(tick.symbol.clone()));
        m.insert("ts_ns".into(), Dynamic::from(tick.ts_ns));
        m.insert("price".into(), Dynamic::from(tick.price));
        m.insert("size".into(), Dynamic::from(tick.size));
        m.insert("bid".into(), Dynamic::from(tick.bid));
        m.insert("ask".into(), Dynamic::from(tick.ask));
        m.insert("bid_size".into(), Dynamic::from(tick.bid_size));
        m.insert("ask_size".into(), Dynamic::from(tick.ask_size));
        m.insert("spread".into(), Dynamic::from(tick.ask - tick.bid));
        let _ = self
            .engine
            .call_fn::<Dynamic>(&mut self.scope, &self.ast, "on_tick", (self.ctx.clone(), m))
            .map_err(|e| anyhow!("Rhai on_tick() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_orderbook(
        &mut self,
        book: &OrderBookSnapshot,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_orderbook {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let mut m = Map::new();
        m.insert("symbol".into(), Dynamic::from(book.symbol.clone()));
        m.insert("ts_ns".into(), Dynamic::from(book.ts_ns));
        let bids: rhai::Array = book
            .bids
            .iter()
            .map(|l| {
                let mut lm = Map::new();
                lm.insert("price".into(), Dynamic::from(l.price));
                lm.insert("size".into(), Dynamic::from(l.size));
                Dynamic::from(lm)
            })
            .collect();
        let asks: rhai::Array = book
            .asks
            .iter()
            .map(|l| {
                let mut lm = Map::new();
                lm.insert("price".into(), Dynamic::from(l.price));
                lm.insert("size".into(), Dynamic::from(l.size));
                Dynamic::from(lm)
            })
            .collect();
        let best_bid = book.bids.first().map(|l| l.price).unwrap_or(0.0);
        let best_ask = book.asks.first().map(|l| l.price).unwrap_or(best_bid);
        let mid = if best_bid > 0.0 && best_ask > 0.0 {
            (best_bid + best_ask) * 0.5
        } else {
            best_bid.max(best_ask)
        };
        m.insert("best_bid".into(), Dynamic::from(best_bid));
        m.insert("best_ask".into(), Dynamic::from(best_ask));
        m.insert("mid".into(), Dynamic::from(mid));
        m.insert("bids".into(), Dynamic::from(bids));
        m.insert("asks".into(), Dynamic::from(asks));
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_orderbook",
                (self.ctx.clone(), m),
            )
            .map_err(|e| anyhow!("Rhai on_orderbook() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_option_chain(
        &mut self,
        chain: &quantlab_core::OptionChainSnapshot,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_option_chain {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let enriched = match &self.option_filter {
            Some(f) => f.enrich_and_apply(chain),
            None => quantlab_core::enrich_option_chain(chain),
        };
        let mut m = Map::new();
        m.insert("underlying".into(), Dynamic::from(enriched.underlying));
        m.insert("ts_ns".into(), Dynamic::from(enriched.ts_ns));
        m.insert(
            "underlying_price".into(),
            Dynamic::from(enriched.underlying_price),
        );
        let contracts: rhai::Array = enriched
            .contracts
            .into_iter()
            .map(|c| {
                let mut cm = Map::new();
                cm.insert("symbol".into(), Dynamic::from(c.symbol));
                cm.insert("underlying".into(), Dynamic::from(c.underlying));
                cm.insert("expiry_ymd".into(), Dynamic::from(c.expiry_ymd as i64));
                cm.insert("expiry_ts_ns".into(), Dynamic::from(c.expiry_ts_ns));
                cm.insert("strike".into(), Dynamic::from(c.strike));
                cm.insert(
                    "right".into(),
                    Dynamic::from(if c.right.is_call() { "call" } else { "put" }),
                );
                cm.insert("multiplier".into(), Dynamic::from(c.multiplier));
                cm.insert("bid".into(), Dynamic::from(c.bid));
                cm.insert("ask".into(), Dynamic::from(c.ask));
                cm.insert("mark_iv".into(), Dynamic::from(c.mark_iv));
                if let Some(g) = c.greeks {
                    cm.insert("delta".into(), Dynamic::from(g.delta));
                    cm.insert("gamma".into(), Dynamic::from(g.gamma));
                    cm.insert("theta".into(), Dynamic::from(g.theta_per_day));
                    cm.insert("vega".into(), Dynamic::from(g.vega_per_vol_pt));
                    cm.insert("vanna".into(), Dynamic::from(g.vanna));
                    cm.insert("volga".into(), Dynamic::from(g.volga));
                    cm.insert("charm".into(), Dynamic::from(g.charm));
                    cm.insert("veta".into(), Dynamic::from(g.veta));
                }
                Dynamic::from(cm)
            })
            .collect();
        m.insert("contracts".into(), Dynamic::from(contracts));
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_option_chain",
                (self.ctx.clone(), m),
            )
            .map_err(|e| anyhow!("Rhai on_option_chain() error: {e}"))?;
        let actions = self.drain_actions();
        for a in &actions {
            if let StrategyActionKind::SetOptionFilter { filter } = &a.kind {
                self.option_filter = Some(filter.clone());
            }
        }
        Ok(actions)
    }

    fn on_consolidated_bar(
        &mut self,
        period_secs: i64,
        bar: &Bar,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_consolidated_bar {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_consolidated_bar",
                (self.ctx.clone(), period_secs, bar_to_map(bar)),
            )
            .map_err(|e| anyhow!("Rhai on_consolidated_bar() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_schedule(
        &mut self,
        name: &str,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_schedule {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_schedule",
                (self.ctx.clone(), ImmutableString::from(name)),
            )
            .map_err(|e| anyhow!("Rhai on_schedule() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_universe_selection(
        &mut self,
        candidates: &[UniverseCandidate],
        view: &RuntimeContextView<'_>,
    ) -> Result<Option<Vec<String>>> {
        if !self.has_on_universe_selection {
            return Ok(None);
        }
        self.sync_view(view);
        let arr: Array = candidates
            .iter()
            .map(|c| {
                let mut m = Map::new();
                m.insert("symbol".into(), Dynamic::from(c.symbol.clone()));
                m.insert("ts_ns".into(), Dynamic::from(c.ts_ns));
                m.insert("price".into(), Dynamic::from(c.price));
                m.insert("volume".into(), Dynamic::from(c.volume));
                m.insert("dollar_volume".into(), Dynamic::from(c.dollar_volume));
                m.insert(
                    "avg_dollar_volume".into(),
                    Dynamic::from(c.avg_dollar_volume),
                );
                m.insert("volatility_pct".into(), Dynamic::from(c.volatility_pct));
                m.insert("momentum_pct".into(), Dynamic::from(c.momentum_pct));
                m.insert("bar_count".into(), Dynamic::from(c.bar_count as i64));
                Dynamic::from(m)
            })
            .collect();
        let ret = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_universe_selection",
                (self.ctx.clone(), arr),
            )
            .map_err(|e| anyhow!("Rhai on_universe_selection() error: {e}"))?;
        if let Ok(list) = ret.into_array() {
            let syms: Vec<String> = list
                .into_iter()
                .filter_map(|v| v.into_string().ok())
                .map(|s| s.trim().to_uppercase())
                .filter(|s| !s.is_empty())
                .collect();
            return Ok(Some(syms));
        }
        Ok(None)
    }

    fn on_securities_changed(
        &mut self,
        added: &[String],
        removed: &[String],
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_securities_changed {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let a_arr: Array = added.iter().map(|s| Dynamic::from(s.clone())).collect();
        let r_arr: Array = removed.iter().map(|s| Dynamic::from(s.clone())).collect();
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_securities_changed",
                (self.ctx.clone(), a_arr, r_arr),
            )
            .map_err(|e| anyhow!("Rhai on_securities_changed() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_order_event(
        &mut self,
        order: &Order,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_order_event {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let mut m = Map::new();
        m.insert("id".into(), Dynamic::from(order.id.clone()));
        m.insert("symbol".into(), Dynamic::from(order.symbol.clone()));
        m.insert(
            "side".into(),
            Dynamic::from(format!("{:?}", order.side).to_lowercase()),
        );
        m.insert(
            "status".into(),
            Dynamic::from(format!("{:?}", order.status).to_lowercase()),
        );
        m.insert("quantity".into(), Dynamic::from(order.quantity));
        m.insert("filled_qty".into(), Dynamic::from(order.filled_qty));
        m.insert("avg_fill_price".into(), Dynamic::from(order.avg_fill_price));
        m.insert("fee".into(), Dynamic::from(order.fee));
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_order_event",
                (self.ctx.clone(), m),
            )
            .map_err(|e| anyhow!("Rhai on_order_event() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_end_of_algorithm(
        &mut self,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_end {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_end_of_algorithm",
                (self.ctx.clone(),),
            )
            .map_err(|e| anyhow!("Rhai on_end_of_algorithm() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn flush_dynamic_indicators(&mut self, indicators: &mut IndicatorRegistry) {
        let mut dummy_cons = ConsolidatorRegistry::new();
        let mut dummy_sched = Vec::new();
        self.flush_pending_registrations(indicators, &mut dummy_cons, &mut dummy_sched);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rhai_max_operations_sandbox_terminates_infinite_loop() {
        let tmp = std::env::temp_dir().join(format!(
            "ql_rhai_loop_{}_{}",
            std::process::id(),
            quantlab_core::now_ns()
        ));
        fs::create_dir_all(&tmp).unwrap();
        fs::write(
            tmp.join("main.rhai"),
            r#"
            fn initialize(ctx) {
                let x = 0;
                loop {
                    x += 1;
                }
            }
            "#,
        )
        .unwrap();

        let mut rt = RhaiStrategyRuntime::load(&tmp, "main.rhai", HashMap::new()).unwrap();
        let params = HashMap::new();
        let mut inds = IndicatorRegistry::new();
        let mut cons = ConsolidatorRegistry::new();
        let mut sched = Vec::new();
        let obj = HashMap::new();
        let mut init_ctx = StrategyInitContext {
            parameters: &params,
            indicators: &mut inds,
            consolidators: &mut cons,
            schedules: &mut sched,
            object_store: &obj,
        };
        let err = rt
            .initialize(&mut init_ctx)
            .expect_err("Infinite loop must be terminated by max_operations");
        assert!(
            err.to_string().to_lowercase().contains("operations")
                || err.to_string().to_lowercase().contains("too many"),
            "Unexpected sandbox error message: {err}"
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn rhai_multi_file_helpers_assemble_and_syntax_errors_report_line_numbers() {
        let tmp = std::env::temp_dir().join(format!(
            "ql_rhai_multi_{}_{}",
            std::process::id(),
            quantlab_core::now_ns()
        ));
        fs::create_dir_all(&tmp).unwrap();
        fs::write(
            tmp.join("alpha_helper.rhai"),
            "fn compute_target_qty(base) { base * 3.0 }\n",
        )
        .unwrap();
        fs::write(
            tmp.join("main.rhai"),
            r#"
            fn initialize(ctx) {
                let q = compute_target_qty(2.0);
                ctx.market_order("SPY", q);
            }
            "#,
        )
        .unwrap();

        let mut rt = RhaiStrategyRuntime::load(&tmp, "main.rhai", HashMap::new()).unwrap();
        let params = HashMap::new();
        let mut inds = IndicatorRegistry::new();
        let mut cons = ConsolidatorRegistry::new();
        let mut sched = Vec::new();
        let obj = HashMap::new();
        let mut init_ctx = StrategyInitContext {
            parameters: &params,
            indicators: &mut inds,
            consolidators: &mut cons,
            schedules: &mut sched,
            object_store: &obj,
        };
        let actions = rt.initialize(&mut init_ctx).unwrap();
        assert_eq!(actions.len(), 1);
        match &actions[0].kind {
            StrategyActionKind::SubmitOrder { request } => {
                assert_eq!(request.symbol, "SPY");
                assert!((request.quantity - 6.0).abs() < 1e-9);
            }
            other => panic!("Expected SubmitOrder from helper call, got {other:?}"),
        }

        // Introduce syntax error on a known line and verify line diagnostic is present
        fs::write(
            tmp.join("main.rhai"),
            "fn initialize(ctx) {\n    let broken = ;\n}\n",
        )
        .unwrap();
        let compile_err = compile_rhai_project(&tmp, "main.rhai").unwrap_err();
        assert!(
            compile_err.to_string().contains("line"),
            "Expected line number in Rhai compile error: {compile_err}"
        );
        let _ = fs::remove_dir_all(&tmp);
    }
}
