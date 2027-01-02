use quantlab_core::{
    BarConsolidator, ConsolidatorRegistry, IndicatorRegistry, LogEntry, MarketEvent,
    MicrostructureRegistry, OptionChainSnapshot, Order, PortfolioSnapshot, Resolution,
    StrategyAction, StrategyActionKind, Tick,
};
use quantlab_runtime::{RuntimeContextView, SharedHistory, StrategyRuntime};
use std::collections::HashMap;

use crate::paper::types::ObjectStorePersistFn;
use crate::primitives::SessionPrimitives;

#[allow(clippy::too_many_arguments)]
pub fn dispatch_live_order_event(
    runtime: &mut dyn StrategyRuntime,
    ord: &Order,
    ts_ns: i64,
    snap: &PortfolioSnapshot,
    indicators: &IndicatorRegistry,
    microstructure: &MicrostructureRegistry,
    last_prices: &HashMap<String, f64>,
    object_store: &mut HashMap<String, String>,
    persist_store: Option<&ObjectStorePersistFn>,
    shared_history: &SharedHistory,
    logs: &mut Vec<LogEntry>,
) -> Vec<StrategyAction> {
    let view = RuntimeContextView {
        ts_ns,
        is_warming_up: false,
        portfolio: snap,
        indicators,
        microstructure,
        last_prices,
        object_store,
        history: Some(shared_history),
    };
    let mut order_actions = Vec::new();
    match runtime.on_order_event(ord, &view) {
        Ok(acts) => {
            for a in acts {
                match a.kind {
                    StrategyActionKind::Log { level, message } => {
                        logs.push(LogEntry {
                            ts_ns,
                            level,
                            message,
                        });
                    }
                    StrategyActionKind::StoreSet { key, value } => {
                        if let Some(sink) = persist_store {
                            sink(&key, &value);
                        }
                        object_store.insert(key, value);
                    }
                    _ => order_actions.push(a),
                }
            }
        }
        Err(err) => {
            logs.push(LogEntry {
                ts_ns,
                level: "ERROR".into(),
                message: format!("on_order_event runtime error: {err}"),
            });
        }
    }
    order_actions
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_strategy_on_option_chain(
    runtime: &mut dyn StrategyRuntime,
    chain: &OptionChainSnapshot,
    snap: &PortfolioSnapshot,
    indicators: &mut IndicatorRegistry,
    microstructure: &MicrostructureRegistry,
    primitives: &SessionPrimitives,
    last_prices: &HashMap<String, f64>,
    object_store: &HashMap<String, String>,
    logs: &mut Vec<LogEntry>,
) -> Vec<StrategyAction> {
    let hist_arc = primitives.shared_history.clone();
    let view = RuntimeContextView {
        ts_ns: chain.ts_ns,
        is_warming_up: false,
        portfolio: snap,
        indicators,
        microstructure,
        last_prices,
        object_store,
        history: Some(&hist_arc),
    };
    let acts = match runtime.on_option_chain(chain, &view) {
        Ok(a) => a,
        Err(e) => {
            logs.push(LogEntry {
                ts_ns: chain.ts_ns,
                level: "ERROR".into(),
                message: format!("on_option_chain runtime error: {e}"),
            });
            Vec::new()
        }
    };
    runtime.flush_dynamic_indicators(indicators);
    acts
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_strategy_on_tick(
    runtime: &mut dyn StrategyRuntime,
    resolution: Resolution,
    tick: &Tick,
    snap: &PortfolioSnapshot,
    indicators: &mut IndicatorRegistry,
    microstructure: &MicrostructureRegistry,
    consolidators: &mut ConsolidatorRegistry,
    primary_consolidators: &mut HashMap<String, BarConsolidator>,
    schedules: &[(usize, String)],
    primitives: &mut SessionPrimitives,
    primary_event_count: &mut usize,
    last_prices: &HashMap<String, f64>,
    object_store: &HashMap<String, String>,
    logs: &mut Vec<LogEntry>,
) -> Vec<StrategyAction> {
    let ts_ns = tick.ts_ns;
    let hist_arc = primitives.shared_history.clone();
    let in_universe = primitives.is_in_universe(&tick.symbol);

    // Only update indicators per tick when bound to Tick resolution to preserve backtest-to-live parity.
    if resolution == Resolution::Tick && in_universe {
        indicators.update_price(&tick.symbol, tick.price, tick.size);
    }

    let mut all_actions = if in_universe {
        let view = RuntimeContextView {
            ts_ns,
            is_warming_up: false,
            portfolio: snap,
            indicators,
            microstructure,
            last_prices,
            object_store,
            history: Some(&hist_arc),
        };
        match runtime.on_tick(tick, &view) {
            Ok(acts) => acts,
            Err(e) => {
                logs.push(LogEntry {
                    ts_ns,
                    level: "ERROR".into(),
                    message: e.to_string(),
                });
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };

    let tick_event = MarketEvent::Tick(tick.clone());
    if !consolidators.is_empty() {
        for c_evt in consolidators.on_event(&tick_event) {
            let view = RuntimeContextView {
                ts_ns,
                is_warming_up: false,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&hist_arc),
            };
            match runtime.on_consolidated_bar(c_evt.period_secs, &c_evt.bar, &view) {
                Ok(acts) => all_actions.extend(acts),
                Err(e) => logs.push(LogEntry {
                    ts_ns,
                    level: "ERROR".into(),
                    message: e.to_string(),
                }),
            }
        }
    }

    if let Some(period_secs) = resolution.bar_period_secs() {
        let sym = tick.symbol.to_uppercase();
        let cal = primitives.active_calendar;
        let cons = primary_consolidators
            .entry(sym.clone())
            .or_insert_with(|| BarConsolidator::with_calendar(&sym, period_secs, cal));
        if let Some(finished_bar) = cons.update_tick(tick) {
            if in_universe {
                indicators.update_bar(&finished_bar);
            }
            let view = RuntimeContextView {
                ts_ns: finished_bar.ts_ns,
                is_warming_up: false,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&hist_arc),
            };
            if in_universe {
                match runtime.on_bar(&finished_bar, &view) {
                    Ok(acts) => all_actions.extend(acts),
                    Err(e) => logs.push(LogEntry {
                        ts_ns,
                        level: "ERROR".into(),
                        message: e.to_string(),
                    }),
                }
            }

            *primary_event_count += 1;
            for (every_n, sched_name) in schedules {
                #[allow(clippy::manual_is_multiple_of)]
                if *every_n > 0 && (*primary_event_count) % *every_n == 0 {
                    match runtime.on_schedule(sched_name, &view) {
                        Ok(acts) => all_actions.extend(acts),
                        Err(e) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!("on_schedule('{sched_name}') error: {e}"),
                        }),
                    }
                }
            }
        }
    } else {
        *primary_event_count += 1;
        if !schedules.is_empty() {
            let view = RuntimeContextView {
                ts_ns,
                is_warming_up: false,
                portfolio: snap,
                indicators,
                microstructure,
                last_prices,
                object_store,
                history: Some(&hist_arc),
            };
            for (every_n, sched_name) in schedules {
                #[allow(clippy::manual_is_multiple_of)]
                if *every_n > 0 && (*primary_event_count) % *every_n == 0 {
                    match runtime.on_schedule(sched_name, &view) {
                        Ok(acts) => all_actions.extend(acts),
                        Err(e) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!("on_schedule('{sched_name}') error: {e}"),
                        }),
                    }
                }
            }
        }
    }

    if !primitives.schedule_rules.is_empty() {
        let view = RuntimeContextView {
            ts_ns,
            is_warming_up: false,
            portfolio: snap,
            indicators,
            microstructure,
            last_prices,
            object_store,
            history: Some(&hist_arc),
        };
        if let Ok(acts) = primitives.fire_due_schedule_rules(ts_ns, &view, runtime, Some(logs)) {
            all_actions.extend(acts);
        }
    }

    runtime.flush_dynamic_indicators(indicators);
    all_actions
}
