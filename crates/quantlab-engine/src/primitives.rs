use anyhow::Result;
use quantlab_core::{
    ConsolidatorRegistry, ConstituentWindow, DateRule, EarningsEvent, EquityFundamentalRecord,
    ExchangeCalendar, HistoryBuffer, IndicatorRegistry, LogEntry, MarketEvent,
    MicrostructureRegistry, PortfolioSnapshot, ScheduledRule, StrategyAction, StrategyActionKind,
    TimeRule, TimestampNs, UniverseCandidate,
};
use quantlab_runtime::{
    OnnxFeatureBinding, OnnxModelRegistry, RuntimeContextView, SharedHistory, StrategyRuntime,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct UniverseRuleConfig {
    pub lookback_bars: usize,
    pub top_n: Option<usize>,
    pub min_dollar_volume: Option<f64>,
    pub max_volatility_pct: Option<f64>,
    pub min_market_cap: Option<f64>,
    pub sectors: Vec<String>,
    pub max_pe: Option<f64>,
    pub exclude_upcoming_earnings_days: Option<i32>,
}

/// Shared v2.8 / v3.0 / v3.3 strategy-primitive controller used identically by both
/// `backtest::run_backtest` and every live/paper execution runner in `paper.rs`:
/// - `SharedHistory` rolling OHLCV / tick window (`ctx.history()` / `self.history()`)
/// - Timezone-aware `ExchangeCalendar` alignment for `BarConsolidator` & `Vwap`
/// - `ScheduledRule` (`DateRule` × `TimeRule`) dispatch -> `on_schedule`
/// - Dynamic `Coarse` / `Fine` daily universe selection -> `on_universe_selection` / `on_securities_changed`
/// - Point-in-time `EquityFundamentalRecord`, `EarningsEvent`, and index `ConstituentWindow` gating
/// - In-process Rust `OnnxModelRegistry` + `OnnxFeatureBinding` scoring (`onnx:<alias>`)
pub struct SessionPrimitives {
    pub shared_history: SharedHistory,
    pub active_calendar: ExchangeCalendar,
    pub schedule_rules: Vec<ScheduledRule>,
    pub universe_cfg: Option<UniverseRuleConfig>,
    pub active_universe: HashSet<String>,
    pub last_universe_day: Option<i64>,
    pub fundamentals: Vec<EquityFundamentalRecord>,
    pub earnings_events: Vec<EarningsEvent>,
    pub constituent_windows: BTreeMap<String, ConstituentWindow>,
    pub onnx_registry: OnnxModelRegistry,
    pub onnx_bindings: Vec<OnnxFeatureBinding>,
    onnx_feat_scratch: Vec<f64>,
}

impl SessionPrimitives {
    pub fn new(project_dir: Option<PathBuf>, calendar: ExchangeCalendar) -> Self {
        Self {
            shared_history: Arc::new(parking_lot::RwLock::new(HistoryBuffer::default())),
            active_calendar: calendar,
            schedule_rules: Vec::new(),
            universe_cfg: None,
            active_universe: HashSet::new(),
            last_universe_day: None,
            fundamentals: Vec::new(),
            earnings_events: Vec::new(),
            constituent_windows: BTreeMap::new(),
            onnx_registry: OnnxModelRegistry::new(project_dir),
            onnx_bindings: Vec::new(),
            onnx_feat_scratch: Vec::with_capacity(16),
        }
    }

    pub fn attach_pit_metadata(
        &mut self,
        fundamentals: Vec<EquityFundamentalRecord>,
        earnings_events: Vec<EarningsEvent>,
        constituent_windows: BTreeMap<String, ConstituentWindow>,
    ) {
        self.shared_history
            .write()
            .set_pit_metadata(fundamentals.clone(), earnings_events.clone());
        self.fundamentals = fundamentals;
        self.earnings_events = earnings_events;
        self.constituent_windows = constituent_windows;
    }

    pub fn push_event(&self, event: &MarketEvent) {
        self.shared_history.write().push_event(event);
    }

    pub fn apply_config_action(
        &mut self,
        action: &StrategyAction,
        indicators: &mut IndicatorRegistry,
        consolidators: &mut ConsolidatorRegistry,
        object_store: &HashMap<String, String>,
    ) -> bool {
        match &action.kind {
            StrategyActionKind::SetCalendar { calendar } => {
                if let Some(cal) = ExchangeCalendar::parse(calendar) {
                    self.active_calendar = cal;
                    consolidators.set_calendar(cal);
                    indicators.set_calendar(cal);
                }
                true
            }
            StrategyActionKind::RegisterScheduleRule {
                name,
                date_rule,
                time_rule,
                calendar,
            } => {
                let cal = calendar
                    .as_deref()
                    .and_then(ExchangeCalendar::parse)
                    .unwrap_or(self.active_calendar);
                if let (Some(dr), Some(tr)) =
                    (DateRule::parse(date_rule), TimeRule::parse(time_rule))
                {
                    self.schedule_rules
                        .push(ScheduledRule::new(name.clone(), cal, dr, tr));
                }
                true
            }
            StrategyActionKind::RegisterUniverse {
                lookback_bars,
                top_n,
                min_dollar_volume,
                max_volatility_pct,
                min_market_cap,
                sectors,
                max_pe,
                exclude_upcoming_earnings_days,
            } => {
                self.universe_cfg = Some(UniverseRuleConfig {
                    lookback_bars: (*lookback_bars).max(2),
                    top_n: *top_n,
                    min_dollar_volume: *min_dollar_volume,
                    max_volatility_pct: *max_volatility_pct,
                    min_market_cap: *min_market_cap,
                    sectors: sectors.clone(),
                    max_pe: *max_pe,
                    exclude_upcoming_earnings_days: *exclude_upcoming_earnings_days,
                });
                true
            }
            StrategyActionKind::OnnxBind {
                alias,
                model_path,
                features,
                seq_len,
            } => {
                let loaded = self
                    .onnx_registry
                    .load_file(alias, model_path)
                    .or_else(|_| {
                        self.onnx_registry
                            .load_from_object_store(alias, model_path, object_store)
                    });
                if loaded.is_ok() {
                    let normalized = alias.trim().to_lowercase();
                    self.onnx_bindings.retain(|b| b.alias != normalized);
                    self.onnx_bindings.push(OnnxFeatureBinding {
                        alias: normalized,
                        feature_names: features.clone(),
                        seq_len: seq_len.filter(|&n| n >= 2),
                    });
                }
                true
            }
            _ => false,
        }
    }

    pub fn is_in_universe(&self, symbol: &str) -> bool {
        let up = symbol.to_uppercase();
        self.universe_cfg.is_none()
            || self.active_universe.is_empty()
            || self.active_universe.contains(&up)
    }

    /// Evaluates every registered `OnnxFeatureBinding` natively in Rust (both flat `[1, F]` and
    /// rolling `[1, T, F]` sequence bindings) and stores primary & named multi-head outputs under
    /// `onnx:<alias>`, `onnx:<alias>:<head>`, and `onnx:<alias>:<SYMBOL>:<head>` in `indicators`.
    pub fn evaluate_onnx_bindings(
        &mut self,
        symbol: &str,
        px: f64,
        microstructure: &MicrostructureRegistry,
        indicators: &mut IndicatorRegistry,
    ) {
        if self.onnx_bindings.is_empty() {
            return;
        }
        let sym_up = symbol.trim().to_uppercase();
        let micro_snap = microstructure.get(&sym_up);
        for b in &self.onnx_bindings {
            self.onnx_feat_scratch.clear();
            for fname in &b.feature_names {
                let fv = match fname.as_str() {
                    "price" | "close" => px,
                    "ofi" => micro_snap.map(|m| m.ofi).unwrap_or(0.0),
                    "ofi_zscore" | "ofi_z" => micro_snap.map(|m| m.ofi_zscore).unwrap_or(0.0),
                    "microprice" => micro_snap.map(|m| m.microprice).unwrap_or(px),
                    "microprice_div_bps" | "micro_div_bps" => {
                        micro_snap.map(|m| m.microprice_div_bps).unwrap_or(0.0)
                    }
                    "spread_bps" => micro_snap.map(|m| m.spread_bps).unwrap_or(0.0),
                    "obi" | "obi_l1" => micro_snap.map(|m| m.obi_l1).unwrap_or(0.0),
                    "obi_l5" => micro_snap.map(|m| m.obi_l5).unwrap_or(0.0),
                    "tfi" => micro_snap.map(|m| m.tfi).unwrap_or(0.0),
                    "vpin" => micro_snap.map(|m| m.vpin).unwrap_or(0.0),
                    "realized_vol_bps" | "vol_bps" => {
                        micro_snap.map(|m| m.realized_vol_bps).unwrap_or(1.0)
                    }
                    "kyle_lambda" => micro_snap.map(|m| m.kyle_lambda).unwrap_or(0.0),
                    "tick_rate_hz" => micro_snap.map(|m| m.tick_rate_hz).unwrap_or(0.0),
                    other => indicators.get(other).map(|v| v.value).unwrap_or(0.0),
                };
                self.onnx_feat_scratch.push(fv);
            }
            let primary_head = self
                .onnx_registry
                .primary_output_name(&b.alias)
                .map(str::to_string)
                .unwrap_or_else(|| "output".to_string());
            let heads_opt = if let Some(t) = b.seq_len {
                self.onnx_registry
                    .push_and_predict_seq(&b.alias, &sym_up, t, &self.onnx_feat_scratch)
                    .ok()
                    .flatten()
            } else {
                self.onnx_registry
                    .predict_tensor(
                        &b.alias,
                        &[1usize, self.onnx_feat_scratch.len()],
                        &self.onnx_feat_scratch,
                    )
                    .ok()
            };
            if let Some(heads) = heads_opt {
                let mut primary_val: Option<f64> = None;
                for (head_name, vals) in &heads {
                    let scalar = vals.first().copied().unwrap_or(0.0);
                    if head_name == &primary_head || primary_val.is_none() {
                        primary_val = Some(scalar);
                    }
                    indicators
                        .set_external_value(&format!("onnx:{}:{}", b.alias, head_name), scalar);
                    indicators.set_external_value(
                        &format!("onnx:{}:{}:{}", b.alias, sym_up, head_name),
                        scalar,
                    );
                }
                if let Some(score) = primary_val {
                    indicators.set_external_value(&format!("onnx:{}", b.alias), score);
                    indicators.set_external_value(&format!("onnx:{}:{}", b.alias, sym_up), score);
                }
            }
        }
    }

    /// Evaluates daily Coarse/Fine universe selection once per exchange session day
    /// when `universe_cfg` is registered and returns any actions emitted by `on_securities_changed`.
    #[allow(clippy::too_many_arguments)]
    pub fn maybe_run_universe_selection(
        &mut self,
        ts_ns: TimestampNs,
        is_warming_up: bool,
        snap: &PortfolioSnapshot,
        indicators: &mut IndicatorRegistry,
        microstructure: &MicrostructureRegistry,
        consolidators: &mut ConsolidatorRegistry,
        last_prices: &HashMap<String, f64>,
        object_store: &HashMap<String, String>,
        runtime: &mut dyn StrategyRuntime,
        logs: Option<&mut Vec<LogEntry>>,
    ) -> Result<Vec<StrategyAction>> {
        let Some(ucfg) = self.universe_cfg.clone() else {
            return Ok(Vec::new());
        };
        let ex_day = self.active_calendar.session_day_key(ts_ns);
        if self.last_universe_day == Some(ex_day) {
            return Ok(Vec::new());
        }
        let candidates = self
            .shared_history
            .read()
            .build_universe_candidates_with_pit(
                ts_ns,
                ucfg.lookback_bars,
                &self.fundamentals,
                &self.earnings_events,
                if self.constituent_windows.is_empty() {
                    None
                } else {
                    Some(&self.constituent_windows)
                },
            );
        let has_min_bars = candidates
            .iter()
            .any(|c| c.bar_count >= ucfg.lookback_bars.min(2));
        if candidates.is_empty() || !has_min_bars {
            return Ok(Vec::new());
        }

        self.last_universe_day = Some(ex_day);
        let selected_opt = {
            let view_u = RuntimeContextView {
                ts_ns,
                is_warming_up,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&self.shared_history),
            };
            match runtime.on_universe_selection(&candidates, &view_u) {
                Ok(res) => res,
                Err(err) => {
                    if let Some(l) = logs {
                        l.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!("on_universe_selection error: {err}"),
                        });
                    }
                    return Err(err);
                }
            }
        };

        let desired_vec: Vec<String> = selected_opt.unwrap_or_else(|| {
            let mut filtered: Vec<&UniverseCandidate> = candidates
                .iter()
                .filter(|c| {
                    let coarse_ok = ucfg
                        .min_dollar_volume
                        .map(|m| c.avg_dollar_volume >= m)
                        .unwrap_or(true)
                        && ucfg
                            .max_volatility_pct
                            .map(|mv| c.volatility_pct <= mv)
                            .unwrap_or(true);
                    if !coarse_ok {
                        return false;
                    }
                    if let Some(mc) = ucfg.min_market_cap {
                        if c.fundamentals
                            .as_ref()
                            .and_then(|f| f.market_cap)
                            .map(|v| v < mc)
                            .unwrap_or(true)
                        {
                            return false;
                        }
                    }
                    if !ucfg.sectors.is_empty() {
                        let sec_ok = c
                            .fundamentals
                            .as_ref()
                            .map(|f| {
                                let label = f.sector.as_str();
                                ucfg.sectors
                                    .iter()
                                    .any(|s| s.trim().eq_ignore_ascii_case(label))
                            })
                            .unwrap_or(false);
                        if !sec_ok {
                            return false;
                        }
                    }
                    if let Some(max_pe) = ucfg.max_pe {
                        if c.fundamentals
                            .as_ref()
                            .and_then(|f| f.pe_ratio)
                            .map(|v| v <= 0.0 || v > max_pe)
                            .unwrap_or(true)
                        {
                            return false;
                        }
                    }
                    if let Some(excl_days) = ucfg.exclude_upcoming_earnings_days {
                        if let Some(d) = c
                            .fundamentals
                            .as_ref()
                            .and_then(|f| f.days_to_next_earnings)
                        {
                            if d >= 0 && d <= excl_days {
                                return false;
                            }
                        }
                    }
                    true
                })
                .collect();
            if let Some(n) = ucfg.top_n {
                filtered.truncate(n);
            }
            filtered.into_iter().map(|c| c.symbol.clone()).collect()
        });
        let desired_set: HashSet<String> = desired_vec
            .into_iter()
            .map(|s| s.trim().to_uppercase())
            .collect();
        let added: Vec<String> = desired_set
            .difference(&self.active_universe)
            .cloned()
            .collect();
        let removed: Vec<String> = self
            .active_universe
            .difference(&desired_set)
            .cloned()
            .collect();
        if added.is_empty() && removed.is_empty() {
            return Ok(Vec::new());
        }
        for rem in &removed {
            indicators.remove_symbol(rem);
        }
        self.active_universe = desired_set;

        let sc_actions = {
            let view_c = RuntimeContextView {
                ts_ns,
                is_warming_up,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&self.shared_history),
            };
            runtime.on_securities_changed(&added, &removed, &view_c)?
        };
        runtime.flush_dynamic_indicators(indicators);
        for act in &sc_actions {
            self.apply_config_action(act, indicators, consolidators, object_store);
        }
        Ok(sc_actions)
    }

    pub fn fire_due_schedule_rules(
        &mut self,
        ts_ns: TimestampNs,
        view: &RuntimeContextView<'_>,
        runtime: &mut dyn StrategyRuntime,
        mut logs: Option<&mut Vec<LogEntry>>,
    ) -> Result<Vec<StrategyAction>> {
        let mut actions = Vec::new();
        for rule in &mut self.schedule_rules {
            if rule.check_and_fire(ts_ns) {
                match runtime.on_schedule(&rule.name, view) {
                    Ok(acts) => actions.extend(acts),
                    Err(err) => {
                        if let Some(ref mut l) = logs {
                            l.push(LogEntry {
                                ts_ns,
                                level: "ERROR".into(),
                                message: format!("on_schedule('{}') error: {err}", rule.name),
                            });
                        } else {
                            return Err(err);
                        }
                    }
                }
            }
        }
        Ok(actions)
    }
}
