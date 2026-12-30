use quantlab_core::{
    BarConsolidator, ConsolidatorRegistry, ExecutionConfig, IndicatorRegistry, LogEntry,
    MarketEvent, MicrostructureRegistry, OptionChainSnapshot, Order, OrderRequest, OrderSide,
    OrderType, PortfolioSnapshot, Resolution, StrategyAction, StrategyActionKind, Tick,
};
use quantlab_runtime::{RuntimeContextView, SharedHistory, StrategyRuntime};
use std::collections::{BTreeMap, HashMap};

use crate::alerting::AlertDispatcher;
use crate::brokers::BrokerAdapter;
use crate::exec_algos::ExecAlgoScheduler;
use crate::matching::MatchingEngine;
use crate::paper::reconciler::{emit_throttle_alert, push_broker_order_ring};
use crate::paper::ObjectStorePersistFn;
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;
use crate::risk::RiskGate;

pub(crate) fn resolve_venue_symbol(
    symbol: &str,
    venue: Option<&str>,
    last_prices: &HashMap<String, f64>,
    portfolio: &PortfolioAccountant,
) -> String {
    let trimmed = symbol.trim().to_uppercase();
    if !trimmed.contains('@') {
        if let Some(v) = venue.map(str::trim).filter(|s| !s.is_empty()) {
            let qual = format!("{trimmed}@{}", v.to_uppercase());
            if last_prices.contains_key(&qual) || portfolio.positions.contains_key(&qual) {
                return qual;
            }
        }
    }
    trimmed
}

pub(crate) fn record_audit_event(
    journal: Option<&dyn crate::paper::journal::LiveSessionJournal>,
    session_id: &str,
    ts_ns: i64,
    event_kind: &str,
    payload: serde_json::Value,
) {
    if let Some(j) = journal {
        let ts = if ts_ns > 0 {
            ts_ns
        } else {
            quantlab_core::now_ns()
        };
        let _ = j.append_audit_event(session_id, ts, event_kind, &payload.to_string());
    }
}

#[allow(clippy::too_many_arguments)]
pub fn route_broker_order(
    session_id: &str,
    req: OrderRequest,
    ref_price: f64,
    ts_ns: i64,
    risk: &RiskGate,
    portfolio: &PortfolioAccountant,
    open_orders: &BTreeMap<String, Order>,
    exec_cfg: &ExecutionConfig,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) -> Option<OrderRequest> {
    route_broker_order_with_journal(
        session_id,
        req,
        ref_price,
        ts_ns,
        risk,
        portfolio,
        open_orders,
        exec_cfg,
        logs,
        alerts,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn route_broker_order_with_journal(
    session_id: &str,
    mut req: OrderRequest,
    ref_price: f64,
    ts_ns: i64,
    risk: &RiskGate,
    portfolio: &PortfolioAccountant,
    open_orders: &BTreeMap<String, Order>,
    exec_cfg: &ExecutionConfig,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
    journal: Option<&dyn crate::paper::journal::LiveSessionJournal>,
) -> Option<OrderRequest> {
    let props = portfolio.symbols.resolve(&req.symbol);
    if let Some(lp) = req.limit_price {
        req.limit_price = Some(props.quantize_passive_quote_price(lp, req.side));
    }
    req.quantity = props.quantize_qty_toward_zero(req.quantity);
    let snap = portfolio.snapshot(ts_ns);
    let open_vec: Vec<Order> = open_orders.values().cloned().collect();
    let dec = risk.check_order_with_specs_at(
        &req,
        ref_price,
        &snap,
        exec_cfg,
        &open_vec,
        &portfolio.symbols,
        ts_ns,
    );
    if !dec.approved {
        let reason = dec.reason.unwrap_or_else(|| "rejected".into());
        emit_throttle_alert(alerts, session_id, &reason);
        record_audit_event(
            journal,
            session_id,
            ts_ns,
            "risk_rejected",
            serde_json::json!({
                "symbol": req.symbol,
                "side": req.side,
                "order_type": req.order_type,
                "quantity": req.quantity,
                "reason": reason,
            }),
        );
        logs.push(LogEntry {
            ts_ns,
            level: "RISK".into(),
            message: format!(
                "Blocked {} {:?} {:.4}: {}",
                req.symbol, req.side, req.quantity, reason
            ),
        });
        return None;
    }
    Some(req)
}

pub fn build_combo_cluster_inputs(
    combo: &quantlab_core::ComboOrderRequest,
    portfolio: &PortfolioAccountant,
    last_prices: &HashMap<String, f64>,
    fallback_ref_price: f64,
) -> Vec<quantlab_core::ClusterLegInput> {
    let und = combo.underlying.trim().to_uppercase();
    let und_spot = last_prices
        .get(&und)
        .copied()
        .filter(|p| p.is_finite() && *p > 0.0)
        .unwrap_or(fallback_ref_price);
    combo
        .legs
        .iter()
        .map(|leg| {
            let sym = leg.symbol.trim().to_uppercase();
            let opt_spec = quantlab_core::parse_option_symbol(&sym);
            let props = portfolio.symbols.resolve(&sym);
            let mark_price = last_prices
                .get(&sym)
                .copied()
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or_else(|| {
                    combo
                        .net_limit_price
                        .map(|p| p.abs())
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .unwrap_or(fallback_ref_price)
                });
            let spot_price = opt_spec
                .as_ref()
                .and_then(|s| last_prices.get(&s.underlying).copied())
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(und_spot);
            let iv = portfolio
                .option_vols
                .get(&sym)
                .copied()
                .or_else(|| {
                    opt_spec.as_ref().and_then(|s| {
                        portfolio
                            .option_vols
                            .get(&s.format_compact_symbol())
                            .or_else(|| portfolio.option_vols.get(&s.format_occ_symbol()))
                            .copied()
                    })
                })
                .unwrap_or(0.30);
            let signed_ratio = match leg.side {
                OrderSide::Buy => leg.ratio.max(1) as f64,
                OrderSide::Sell => -(leg.ratio.max(1) as f64),
            };
            quantlab_core::ClusterLegInput {
                symbol: sym,
                quantity: signed_ratio * combo.quantity,
                mark_price,
                spot_price,
                implied_vol: iv,
                contract_multiplier: opt_spec
                    .as_ref()
                    .map(|s| s.multiplier)
                    .unwrap_or(props.contract_multiplier),
                fx_rate_to_base: props.fx_rate_to_base,
                option_spec: opt_spec,
            }
        })
        .collect()
}

/// Single unified pre-trade `RiskGate` + `StrategyAction` dispatcher shared across
/// `LocalPaper`, `IBKR`, `Binance`, `Bybit`, `OKX`, `Alpaca`, and `Meta-Portfolio`.
#[allow(clippy::too_many_arguments)]
pub async fn execute_broker_action_queue(
    session_id: &str,
    actions: Vec<StrategyAction>,
    default_ref_price: f64,
    ts_ns: i64,
    allow_orders: bool,
    adapter: &mut dyn BrokerAdapter,
    risk: &RiskGate,
    portfolio: &PortfolioAccountant,
    exec_cfg: &ExecutionConfig,
    last_prices: &HashMap<String, f64>,
    bid_asks: &HashMap<String, (f64, f64)>,
    algo_scheduler: &mut ExecAlgoScheduler,
    indicators: &mut IndicatorRegistry,
    consolidators: &mut ConsolidatorRegistry,
    primary_consolidators: &mut HashMap<String, BarConsolidator>,
    schedules: &mut Vec<(usize, String)>,
    primitives: &mut SessionPrimitives,
    object_store: &mut HashMap<String, String>,
    persist_store: Option<&ObjectStorePersistFn>,
    open_orders: &mut BTreeMap<String, Order>,
    recent_orders: &mut Vec<Order>,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
) {
    execute_broker_action_queue_with_journal(
        session_id,
        actions,
        default_ref_price,
        ts_ns,
        allow_orders,
        adapter,
        risk,
        portfolio,
        exec_cfg,
        last_prices,
        bid_asks,
        algo_scheduler,
        indicators,
        consolidators,
        primary_consolidators,
        schedules,
        primitives,
        object_store,
        persist_store,
        open_orders,
        recent_orders,
        logs,
        alerts,
        None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_broker_action_queue_with_journal(
    session_id: &str,
    actions: Vec<StrategyAction>,
    default_ref_price: f64,
    ts_ns: i64,
    allow_orders: bool,
    adapter: &mut dyn BrokerAdapter,
    risk: &RiskGate,
    portfolio: &PortfolioAccountant,
    exec_cfg: &ExecutionConfig,
    last_prices: &HashMap<String, f64>,
    bid_asks: &HashMap<String, (f64, f64)>,
    algo_scheduler: &mut ExecAlgoScheduler,
    indicators: &mut IndicatorRegistry,
    consolidators: &mut ConsolidatorRegistry,
    primary_consolidators: &mut HashMap<String, BarConsolidator>,
    schedules: &mut Vec<(usize, String)>,
    primitives: &mut SessionPrimitives,
    object_store: &mut HashMap<String, String>,
    persist_store: Option<&ObjectStorePersistFn>,
    open_orders: &mut BTreeMap<String, Order>,
    recent_orders: &mut Vec<Order>,
    logs: &mut Vec<LogEntry>,
    alerts: Option<&AlertDispatcher>,
    journal: Option<&dyn crate::paper::journal::LiveSessionJournal>,
) {
    let snap = portfolio.snapshot(ts_ns);
    for act in actions {
        let is_set_cal = matches!(act.kind, StrategyActionKind::SetCalendar { .. });
        if primitives.apply_config_action(&act, indicators, consolidators, object_store) {
            if is_set_cal {
                primary_consolidators.clear();
            }
            continue;
        }
        match act.kind {
            StrategyActionKind::SubmitOrder { mut request } if allow_orders => {
                let is_smart = request
                    .venue
                    .as_deref()
                    .map(|v| v.trim().eq_ignore_ascii_case("SMART"))
                    .unwrap_or(false);
                if !is_smart {
                    request.symbol = resolve_venue_symbol(
                        &request.symbol,
                        request.venue.as_deref(),
                        last_prices,
                        portfolio,
                    );
                }
                let rpx = last_prices
                    .get(&request.symbol)
                    .copied()
                    .or_else(|| {
                        if is_smart {
                            let (base, _) = quantlab_core::parse_qualified_symbol(&request.symbol);
                            last_prices
                                .iter()
                                .find(|(k, _)| quantlab_core::parse_qualified_symbol(k).0 == base)
                                .map(|(_, p)| *p)
                        } else {
                            None
                        }
                    })
                    .unwrap_or(default_ref_price);
                if let Some(approved) = route_broker_order_with_journal(
                    session_id,
                    request,
                    rpx,
                    ts_ns,
                    risk,
                    portfolio,
                    open_orders,
                    exec_cfg,
                    logs,
                    alerts,
                    journal,
                ) {
                    let parent_hint = approved.parent_algo_id.clone();
                    let submit_res = if is_smart {
                        adapter.submit_smart_order(&approved, rpx).await
                    } else {
                        adapter.submit_order(&approved, rpx).await.map(|o| vec![o])
                    };
                    match submit_res {
                        Ok(ords) => {
                            for ord in ords {
                                if let Some(ref reason) = ord.reject_reason {
                                    emit_throttle_alert(alerts, session_id, reason);
                                }
                                let kind = if ord.status == quantlab_core::OrderStatus::RiskRejected
                                {
                                    "risk_rejected"
                                } else {
                                    "order_submitted"
                                };
                                record_audit_event(
                                    journal,
                                    session_id,
                                    ts_ns,
                                    kind,
                                    serde_json::json!({
                                        "order_id": ord.id,
                                        "symbol": ord.symbol,
                                        "side": ord.side,
                                        "order_type": ord.order_type,
                                        "quantity": ord.quantity,
                                        "limit_price": ord.limit_price,
                                        "status": ord.status,
                                        "reject_reason": ord.reject_reason,
                                    }),
                                );
                                if let Some(pid) = parent_hint.as_deref() {
                                    algo_scheduler.register_child_order(pid, &ord.id);
                                }
                                algo_scheduler.on_child_order_update(&ord, ts_ns);
                                push_broker_order_ring(ord, open_orders, recent_orders);
                            }
                        }
                        Err(err) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!(
                                "Broker order error ({}): {err}",
                                adapter.venue().label()
                            ),
                        }),
                    }
                }
            }
            StrategyActionKind::SubmitAlgoOrder { mut spec } if allow_orders => {
                spec.symbol = resolve_venue_symbol(
                    &spec.symbol,
                    spec.venue.as_deref(),
                    last_prices,
                    portfolio,
                );
                let sym_u = spec.symbol.clone();
                let rpx = last_prices
                    .get(&sym_u)
                    .copied()
                    .unwrap_or(default_ref_price);
                let ba = bid_asks.get(&sym_u).copied();
                let open_vec: Vec<Order> = open_orders.values().cloned().collect();
                let (parent, init_children, warn_opt) = {
                    let hist_guard = primitives.shared_history.read();
                    algo_scheduler.submit(
                        spec,
                        ts_ns,
                        rpx,
                        ba,
                        &snap,
                        risk,
                        exec_cfg,
                        &portfolio.symbols,
                        adapter.venue(),
                        Some(&hist_guard),
                        &open_vec,
                    )
                };
                if let Some(w) = warn_opt {
                    logs.push(LogEntry {
                        ts_ns,
                        level: "WARN".into(),
                        message: w,
                    });
                }
                if parent.status == quantlab_core::ParentAlgoStatus::RiskHalted {
                    record_audit_event(
                        journal,
                        session_id,
                        ts_ns,
                        "risk_rejected",
                        serde_json::json!({
                            "parent_algo_id": parent.parent_id,
                            "symbol": sym_u,
                            "reason": parent.reject_reason,
                        }),
                    );
                    logs.push(LogEntry {
                        ts_ns,
                        level: "WARN".into(),
                        message: format!(
                            "Algo order {} rejected: {}",
                            parent.parent_id,
                            parent.reject_reason.as_deref().unwrap_or("unknown")
                        ),
                    });
                }
                for child_req in init_children {
                    if let Some(approved) = route_broker_order_with_journal(
                        session_id,
                        child_req,
                        rpx,
                        ts_ns,
                        risk,
                        portfolio,
                        open_orders,
                        exec_cfg,
                        logs,
                        alerts,
                        journal,
                    ) {
                        match adapter.submit_order(&approved, rpx).await {
                            Ok(ord) => {
                                record_audit_event(
                                    journal,
                                    session_id,
                                    ts_ns,
                                    "order_submitted",
                                    serde_json::json!({
                                        "order_id": ord.id,
                                        "parent_algo_id": parent.parent_id,
                                        "symbol": ord.symbol,
                                        "side": ord.side,
                                        "quantity": ord.quantity,
                                        "limit_price": ord.limit_price,
                                    }),
                                );
                                algo_scheduler.register_child_order(&parent.parent_id, &ord.id);
                                algo_scheduler.on_child_order_update(&ord, ts_ns);
                                push_broker_order_ring(ord, open_orders, recent_orders);
                            }
                            Err(err) => logs.push(LogEntry {
                                ts_ns,
                                level: "ERROR".into(),
                                message: format!(
                                    "Broker algo child error ({}): {err}",
                                    adapter.venue().label()
                                ),
                            }),
                        }
                    }
                }
            }
            StrategyActionKind::CancelAlgoOrder { parent_id } => {
                for cid in algo_scheduler.cancel_algo(&parent_id, ts_ns) {
                    if adapter.cancel_order(&cid).await.is_ok() {
                        risk.record_cancel();
                        record_audit_event(
                            journal,
                            session_id,
                            ts_ns,
                            "order_cancelled",
                            serde_json::json!({
                                "order_id": cid,
                                "parent_algo_id": parent_id,
                            }),
                        );
                    }
                    open_orders.remove(&cid);
                }
            }
            StrategyActionKind::SubmitCombo { combo } if allow_orders => {
                let ref_px = last_prices
                    .get(&combo.underlying.to_uppercase())
                    .copied()
                    .unwrap_or(default_ref_price);
                let leg_inputs = build_combo_cluster_inputs(&combo, portfolio, last_prices, ref_px);
                let dec = risk.check_combo_order(&leg_inputs, &snap, &combo.tag, ts_ns);
                if !dec.approved {
                    let reason = dec
                        .reason
                        .unwrap_or_else(|| "Combo order rejected by RiskGate".into());
                    record_audit_event(
                        journal,
                        session_id,
                        ts_ns,
                        "risk_rejected",
                        serde_json::json!({
                            "underlying": combo.underlying,
                            "quantity": combo.quantity,
                            "combo": true,
                            "reason": reason,
                        }),
                    );
                    logs.push(LogEntry {
                        ts_ns,
                        level: "WARN".into(),
                        message: format!(
                            "Broker combo rejected by RiskGate ({}): {reason}",
                            adapter.venue().label()
                        ),
                    });
                    emit_throttle_alert(alerts, session_id, &reason);
                } else {
                    match adapter.submit_combo(&combo, ref_px).await {
                        Ok((placed, warns)) => {
                            for w in warns {
                                logs.push(LogEntry {
                                    ts_ns,
                                    level: "WARN".into(),
                                    message: w,
                                });
                            }
                            for o in placed {
                                record_audit_event(
                                    journal,
                                    session_id,
                                    ts_ns,
                                    "order_submitted",
                                    serde_json::json!({
                                        "order_id": o.id,
                                        "symbol": o.symbol,
                                        "side": o.side,
                                        "quantity": o.quantity,
                                        "combo": true,
                                    }),
                                );
                                push_broker_order_ring(o, open_orders, recent_orders);
                            }
                        }
                        Err(err) => {
                            logs.push(LogEntry {
                                ts_ns,
                                level: "WARN".into(),
                                message: format!(
                                    "Broker combo error ({}): {err}",
                                    adapter.venue().label()
                                ),
                            });
                        }
                    }
                }
            }
            StrategyActionKind::QuoteTwoSided {
                symbol: qsym,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                tag,
                ..
            } if allow_orders => {
                if !risk.config.kill_switch_active {
                    let qsym = resolve_venue_symbol(&qsym, None, last_prices, portfolio);
                    let props = portfolio.symbols.resolve(&qsym);
                    let q_bid_px =
                        bid_price.map(|p| props.quantize_passive_quote_price(p, OrderSide::Buy));
                    let q_bid_sz = props.quantize_qty_toward_zero(bid_size);
                    let q_ask_px =
                        ask_price.map(|p| props.quantize_passive_quote_price(p, OrderSide::Sell));
                    let q_ask_sz = props.quantize_qty_toward_zero(ask_size);
                    match adapter
                        .replace_quotes(&qsym, q_bid_px, q_bid_sz, q_ask_px, q_ask_sz, &tag)
                        .await
                    {
                        Ok(placed) => {
                            for o in placed {
                                record_audit_event(
                                    journal,
                                    session_id,
                                    ts_ns,
                                    "order_submitted",
                                    serde_json::json!({
                                        "order_id": o.id,
                                        "symbol": o.symbol,
                                        "side": o.side,
                                        "quantity": o.quantity,
                                        "limit_price": o.limit_price,
                                        "quote": true,
                                    }),
                                );
                                push_broker_order_ring(o, open_orders, recent_orders);
                            }
                        }
                        Err(err) => logs.push(LogEntry {
                            ts_ns,
                            level: "ERROR".into(),
                            message: format!(
                                "Broker quote replace error ({}): {err}",
                                adapter.venue().label()
                            ),
                        }),
                    }
                }
            }
            StrategyActionKind::CancelOrder { order_id } => {
                if adapter.cancel_order(&order_id).await.is_ok() {
                    risk.record_cancel();
                    record_audit_event(
                        journal,
                        session_id,
                        ts_ns,
                        "order_cancelled",
                        serde_json::json!({ "order_id": order_id }),
                    );
                }
                open_orders.remove(&order_id);
            }
            StrategyActionKind::AmendOrder {
                order_id,
                new_limit_price,
                new_quantity,
            } if allow_orders => {
                let existing = open_orders.get(&order_id).cloned();
                let mut approved = true;
                if let Some(ref ord) = existing {
                    let eff_qty = new_quantity.unwrap_or(ord.quantity);
                    let eff_px = new_limit_price.or(ord.limit_price);
                    let mut check_req =
                        OrderRequest::simple(ord.symbol.clone(), ord.side, ord.order_type, eff_qty);
                    check_req.limit_price = eff_px;
                    check_req.post_only = ord.post_only;
                    check_req.time_in_force = ord.time_in_force;
                    let rpx = eff_px
                        .or_else(|| last_prices.get(&ord.symbol).copied())
                        .unwrap_or(default_ref_price);
                    let other_open: Vec<Order> = open_orders
                        .values()
                        .filter(|o| o.id != order_id)
                        .cloned()
                        .collect();
                    let dec = risk.check_order_with_specs_at(
                        &check_req,
                        rpx,
                        &snap,
                        exec_cfg,
                        &other_open,
                        &portfolio.symbols,
                        ts_ns,
                    );
                    if !dec.approved {
                        approved = false;
                        let reason = dec.reason.unwrap_or_else(|| "rejected".into());
                        emit_throttle_alert(alerts, session_id, &reason);
                        record_audit_event(
                            journal,
                            session_id,
                            ts_ns,
                            "risk_rejected",
                            serde_json::json!({
                                "order_id": order_id,
                                "symbol": ord.symbol,
                                "new_limit_price": eff_px,
                                "new_quantity": eff_qty,
                                "reason": reason,
                            }),
                        );
                        logs.push(LogEntry {
                            ts_ns,
                            level: "RISK".into(),
                            message: format!("Blocked amend {order_id}: {reason}"),
                        });
                    }
                }
                if approved {
                    match adapter
                        .amend_order(&order_id, new_limit_price, new_quantity)
                        .await
                    {
                        Ok(amended) => {
                            record_audit_event(
                                journal,
                                session_id,
                                ts_ns,
                                "order_amended",
                                serde_json::json!({
                                    "order_id": amended.id,
                                    "prev_order_id": order_id,
                                    "symbol": amended.symbol,
                                    "quantity": amended.quantity,
                                    "limit_price": amended.limit_price,
                                }),
                            );
                            if amended.id != order_id {
                                open_orders.remove(&order_id);
                            }
                            if !amended.status.is_open() {
                                open_orders.remove(&amended.id);
                            }
                            push_broker_order_ring(amended, open_orders, recent_orders);
                        }
                        Err(err) => logs.push(LogEntry {
                            ts_ns,
                            level: "WARN".into(),
                            message: format!(
                                "Broker amend_order error ({}) for {order_id}: {err}",
                                adapter.venue().label()
                            ),
                        }),
                    }
                }
            }
            StrategyActionKind::CancelAll { symbol: s } => {
                let mut cancelled_cnt = 0usize;
                if s.is_none() {
                    for cid in algo_scheduler.abort_all(ts_ns, "CancelAll invoked") {
                        if adapter.cancel_order(&cid).await.is_ok() {
                            risk.record_cancel();
                            cancelled_cnt += 1;
                        }
                        open_orders.remove(&cid);
                    }
                }
                if let Ok(n) = adapter.cancel_all(s.as_deref()).await {
                    for _ in 0..n {
                        risk.record_cancel();
                    }
                    cancelled_cnt += n;
                }
                if cancelled_cnt > 0 {
                    record_audit_event(
                        journal,
                        session_id,
                        ts_ns,
                        "order_cancelled",
                        serde_json::json!({
                            "cancel_all": true,
                            "symbol": s,
                            "count": cancelled_cnt,
                        }),
                    );
                }
                if let Some(ref sym_u) = s {
                    let su = sym_u.to_uppercase();
                    open_orders.retain(|_, o| o.symbol != su);
                } else {
                    open_orders.clear();
                }
            }
            StrategyActionKind::Liquidate { symbol: s, .. } => {
                match adapter.flatten_all(s.as_deref()).await {
                    Ok(ords) => {
                        for o in ords {
                            record_audit_event(
                                journal,
                                session_id,
                                ts_ns,
                                "order_submitted",
                                serde_json::json!({
                                    "order_id": o.id,
                                    "symbol": o.symbol,
                                    "side": o.side,
                                    "quantity": o.quantity,
                                    "liquidate": true,
                                }),
                            );
                            push_broker_order_ring(o, open_orders, recent_orders);
                        }
                    }
                    Err(err) => logs.push(LogEntry {
                        ts_ns,
                        level: "ERROR".into(),
                        message: format!(
                            "Broker liquidate error ({}): {err}",
                            adapter.venue().label()
                        ),
                    }),
                }
            }
            StrategyActionKind::SetHoldings {
                symbol: s,
                target_weight,
                tag,
            } if allow_orders => {
                let su = s.to_uppercase();
                let px = last_prices.get(&su).copied().unwrap_or(default_ref_price);
                if px > 0.0 && snap.equity > 0.0 {
                    let cur_qty = portfolio
                        .positions
                        .get(&su)
                        .map(|p| p.quantity)
                        .unwrap_or(0.0);
                    let mult = portfolio.symbols.unit_scale(&su).max(1e-9);
                    let delta = (snap.equity * target_weight) / (px * mult) - cur_qty;
                    if delta.abs() > 1e-6 {
                        let mut oreq = OrderRequest::simple(
                            su,
                            if delta > 0.0 {
                                OrderSide::Buy
                            } else {
                                OrderSide::Sell
                            },
                            OrderType::Market,
                            delta.abs(),
                        );
                        oreq.tag = tag;
                        if let Some(approved) = route_broker_order_with_journal(
                            session_id,
                            oreq,
                            px,
                            ts_ns,
                            risk,
                            portfolio,
                            open_orders,
                            exec_cfg,
                            logs,
                            alerts,
                            journal,
                        ) {
                            match adapter.submit_order(&approved, px).await {
                                Ok(ord) => {
                                    record_audit_event(
                                        journal,
                                        session_id,
                                        ts_ns,
                                        "order_submitted",
                                        serde_json::json!({
                                            "order_id": ord.id,
                                            "symbol": ord.symbol,
                                            "side": ord.side,
                                            "quantity": ord.quantity,
                                        }),
                                    );
                                    push_broker_order_ring(ord, open_orders, recent_orders);
                                }
                                Err(err) => logs.push(LogEntry {
                                    ts_ns,
                                    level: "ERROR".into(),
                                    message: format!(
                                        "Broker SetHoldings error ({}): {err}",
                                        adapter.venue().label()
                                    ),
                                }),
                            }
                        }
                    }
                }
            }
            StrategyActionKind::RebalancePortfolio { targets, tag } if allow_orders => {
                for oreq in MatchingEngine::build_portfolio_rebalance_orders(
                    &targets,
                    &tag,
                    portfolio,
                    last_prices,
                ) {
                    let rpx = last_prices
                        .get(&oreq.symbol.to_uppercase())
                        .copied()
                        .unwrap_or(default_ref_price);
                    if let Some(approved) = route_broker_order_with_journal(
                        session_id,
                        oreq,
                        rpx,
                        ts_ns,
                        risk,
                        portfolio,
                        open_orders,
                        exec_cfg,
                        logs,
                        alerts,
                        journal,
                    ) {
                        match adapter.submit_order(&approved, rpx).await {
                            Ok(ord) => {
                                record_audit_event(
                                    journal,
                                    session_id,
                                    ts_ns,
                                    "order_submitted",
                                    serde_json::json!({
                                        "order_id": ord.id,
                                        "symbol": ord.symbol,
                                        "side": ord.side,
                                        "quantity": ord.quantity,
                                    }),
                                );
                                push_broker_order_ring(ord, open_orders, recent_orders);
                            }
                            Err(err) => logs.push(LogEntry {
                                ts_ns,
                                level: "ERROR".into(),
                                message: format!(
                                    "Broker Rebalance error ({}): {err}",
                                    adapter.venue().label()
                                ),
                            }),
                        }
                    }
                }
            }
            StrategyActionKind::RegisterConsolidator {
                symbol: csym,
                period_secs,
            } => {
                consolidators.register(&csym, period_secs);
            }
            StrategyActionKind::ScheduleInterval { every_n_bars, name } => {
                if !schedules
                    .iter()
                    .any(|(n, s)| *n == every_n_bars && s == &name)
                {
                    schedules.push((every_n_bars, name));
                }
            }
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
            _ => {}
        }
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{AccountType, AssetClass, Position, RiskConfig, SymbolPropertiesRegistry};

    #[test]
    fn venue_alias_resolution_approves_risk_reducing_close_against_qualified_position() {
        let mut syms = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Crypto));
        syms.set_fx_rate_to_base("USD", 1.0);
        let mut portfolio = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, syms);
        portfolio.positions.insert(
            "BTCUSDT@SPOT".into(),
            Position {
                symbol: "BTCUSDT@SPOT".into(),
                quantity: 0.5,
                avg_cost: 60_000.0,
                market_price: 62_000.0,
                market_value: 31_000.0,
                unrealized_pnl: 1_000.0,
                realized_pnl: 0.0,
            },
        );
        // Intentionally verify position-based resolution works even when last_prices lacks BTCUSDT@SPOT
        // and price-based resolution works when last_prices holds BTCUSDT@PERP.
        let mut last_prices = HashMap::new();
        last_prices.insert("BTCUSDT@PERP".into(), 62_100.0);

        let resolved_spot = resolve_venue_symbol("BTCUSDT", Some("spot"), &last_prices, &portfolio);
        assert_eq!(resolved_spot, "BTCUSDT@SPOT");
        let resolved_perp = resolve_venue_symbol("BTCUSDT", Some("perp"), &last_prices, &portfolio);
        assert_eq!(resolved_perp, "BTCUSDT@PERP");

        // Tight RiskGate (`max_position_weight` = 10%, below $31k / $131k = 23.7% weight)
        // must still approve a risk-reducing sell close submitted with unqualified
        // `symbol: "BTCUSDT"` and `venue: Some("spot")`, while rejecting the same order on `@PERP`
        // (where no long position exists).
        let risk = RiskGate::new(
            RiskConfig {
                max_order_notional: 50_000.0,
                max_position_weight: 0.1,
                ..RiskConfig::default()
            },
            100_000.0,
        );
        let mut req =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Sell, OrderType::Market, 0.5);
        req.venue = Some("spot".into());
        req.symbol =
            resolve_venue_symbol(&req.symbol, req.venue.as_deref(), &last_prices, &portfolio);

        let open_orders = BTreeMap::new();
        let mut logs = Vec::new();
        let approved = route_broker_order(
            "sess-alias-test",
            req,
            62_000.0,
            1_735_689_600_000_000_000,
            &risk,
            &portfolio,
            &open_orders,
            &ExecutionConfig::default(),
            &mut logs,
            None,
        );
        assert!(
            approved.is_some(),
            "expected RiskGate to approve risk-reducing close against BTCUSDT@SPOT, logs: {logs:?}"
        );
        assert_eq!(approved.unwrap().symbol, "BTCUSDT@SPOT");

        let mut perp_req =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Sell, OrderType::Market, 0.5);
        perp_req.venue = Some("perp".into());
        perp_req.symbol = resolve_venue_symbol(
            &perp_req.symbol,
            perp_req.venue.as_deref(),
            &last_prices,
            &portfolio,
        );
        let rejected = route_broker_order(
            "sess-alias-test",
            perp_req,
            62_100.0,
            1_735_689_600_000_000_000,
            &risk,
            &portfolio,
            &open_orders,
            &ExecutionConfig::default(),
            &mut logs,
            None,
        );
        assert!(
            rejected.is_none(),
            "expected RiskGate to reject non-reducing sell on BTCUSDT@PERP"
        );
    }
}
