use quantlab_core::{now_ns, LogEntry, MarketEvent, OrderStatus};
use std::time::Duration;

use crate::alerting::{AlertEvent, AlertSeverity};
use crate::brokers::BrokerEvent;
use crate::paper::dispatcher::{
    dispatch_live_order_event, evaluate_strategy_on_option_chain, evaluate_strategy_on_tick,
    execute_broker_action_queue_with_journal, record_audit_event,
};
use crate::paper::engine_loop::SessionLoopState;
use crate::paper::market_mux::scale_meta_actions;
use crate::paper::reconciler::{
    check_fill_slippage_guard, is_new_broker_fill, push_archived_tick, push_broker_order_ring,
    synthesize_or_update_order_from_fill, MAX_LIVE_EVENT_CHAIN_DEPTH,
};

impl SessionLoopState {
    pub(super) async fn drain_broker_events(&mut self) -> (bool, bool) {
        let mut force_broadcast = false;
        let mut force_checkpoint = false;

        while let Ok(Some(ev)) = self.adapter.poll_event(Duration::ZERO).await {
            let maybe_cb_ord = match ev {
                BrokerEvent::Tick(tick) => {
                    // For IBKR TWS sessions, market ticks arrive directly from adapter.poll_event.
                    self.ticks_processed += 1;
                    push_archived_tick(&self.archived_ticks, &tick);
                    self.primitives.push_event(&MarketEvent::Tick(tick.clone()));
                    self.last_prices.insert(tick.symbol.clone(), tick.price);
                    if tick.bid > 0.0 && tick.ask > 0.0 {
                        self.bid_asks
                            .insert(tick.symbol.clone(), (tick.bid, tick.ask));
                    }
                    self.microstructure.update_tick(&tick);
                    self.portfolio.mark_to_market(&self.last_prices);
                    let snap = self.portfolio.snapshot(tick.ts_ns);
                    self.risk.update_equity_at(snap.equity, tick.ts_ns);
                    if !self.risk.daily_loss_triggered {
                        if let Some(reason) = self.risk.check_daily_loss_breach(snap.equity) {
                            record_audit_event(
                                self.journal.as_deref(),
                                &self.session_id,
                                tick.ts_ns,
                                "kill_switch_triggered",
                                serde_json::json!({
                                    "trigger": "daily_loss_limit",
                                    "reason": reason,
                                    "equity": snap.equity,
                                    "auto_flatten": self.risk.config.auto_flatten_on_daily_loss,
                                }),
                            );
                            self.logs.push(LogEntry {
                                ts_ns: tick.ts_ns,
                                level: "RISK".into(),
                                message: reason.clone(),
                            });
                            if self.risk.config.auto_flatten_on_daily_loss {
                                self.risk.config.kill_switch_active = true;
                                self.adapter.set_risk_config(&self.risk.config);
                                let _ = self
                                    .algo_scheduler
                                    .abort_all(tick.ts_ns, "Daily loss limit breached");
                                let _ = self.adapter.flatten_all(None).await;
                                self.open_orders.clear();
                                force_checkpoint = true;
                            }
                        }
                    }
                    if self.meta_sleeves.is_empty() {
                        let acts = evaluate_strategy_on_tick(
                            self.runtime.as_mut(),
                            self.resolution,
                            &tick,
                            &snap,
                            &mut self.indicators,
                            &self.microstructure,
                            &mut self.consolidators,
                            &mut self.primary_consolidators,
                            &self.schedules,
                            &mut self.primitives,
                            &mut self.primary_event_count,
                            &self.last_prices,
                            &self.object_store,
                            &mut self.logs,
                        );
                        if !acts.is_empty() {
                            execute_broker_action_queue_with_journal(
                                &self.session_id,
                                acts,
                                tick.price,
                                tick.ts_ns,
                                true,
                                self.adapter.as_mut(),
                                &self.risk,
                                &self.portfolio,
                                &self.exec_cfg,
                                &self.last_prices,
                                &self.bid_asks,
                                &mut self.algo_scheduler,
                                &mut self.indicators,
                                &mut self.consolidators,
                                &mut self.primary_consolidators,
                                &mut self.schedules,
                                &mut self.primitives,
                                &mut self.object_store,
                                self.persist_store.as_ref(),
                                &mut self.open_orders,
                                &mut self.recent_orders,
                                &mut self.logs,
                                self.alerts.as_ref(),
                                self.journal.as_deref(),
                            )
                            .await;
                        }
                    } else {
                        let (tick_base, _) = quantlab_core::parse_qualified_symbol(&tick.symbol);
                        for sleeve in &mut self.meta_sleeves {
                            if !sleeve.symbol.eq_ignore_ascii_case(&tick.symbol)
                                && !sleeve.symbol.eq_ignore_ascii_case(&tick_base)
                            {
                                continue;
                            }
                            sleeve
                                .primitives
                                .push_event(&MarketEvent::Tick(tick.clone()));
                            let raw_acts = evaluate_strategy_on_tick(
                                sleeve.runtime.as_mut(),
                                sleeve.resolution,
                                &tick,
                                &snap,
                                &mut sleeve.indicators,
                                &self.microstructure,
                                &mut sleeve.consolidators,
                                &mut sleeve.primary_consolidators,
                                &sleeve.schedules,
                                &mut sleeve.primitives,
                                &mut sleeve.primary_event_count,
                                &self.last_prices,
                                &self.object_store,
                                &mut self.logs,
                            );
                            let acts = scale_meta_actions(
                                raw_acts,
                                &sleeve.name,
                                sleeve.weight,
                                &self.portfolio,
                                &self.last_prices,
                            );
                            if !acts.is_empty() {
                                execute_broker_action_queue_with_journal(
                                    &self.session_id,
                                    acts,
                                    tick.price,
                                    tick.ts_ns,
                                    true,
                                    self.adapter.as_mut(),
                                    &self.risk,
                                    &self.portfolio,
                                    &self.exec_cfg,
                                    &self.last_prices,
                                    &self.bid_asks,
                                    &mut self.algo_scheduler,
                                    &mut sleeve.indicators,
                                    &mut sleeve.consolidators,
                                    &mut sleeve.primary_consolidators,
                                    &mut sleeve.schedules,
                                    &mut sleeve.primitives,
                                    &mut self.object_store,
                                    self.persist_store.as_ref(),
                                    &mut self.open_orders,
                                    &mut self.recent_orders,
                                    &mut self.logs,
                                    self.alerts.as_ref(),
                                    self.journal.as_deref(),
                                )
                                .await;
                            }
                        }
                    }
                    self.last_tick = Some(tick);
                    force_broadcast = true;
                    None
                }
                BrokerEvent::OrderBook(book) => {
                    self.microstructure.update_orderbook(&book);
                    self.last_book = Some(book);
                    None
                }
                BrokerEvent::OptionChain(chain) => {
                    self.portfolio.mark_to_market(&self.last_prices);
                    let c_snap = self.portfolio.snapshot(chain.ts_ns);
                    if self.meta_sleeves.is_empty() {
                        let acts = evaluate_strategy_on_option_chain(
                            self.runtime.as_mut(),
                            chain.as_ref(),
                            &c_snap,
                            &mut self.indicators,
                            &self.microstructure,
                            &self.primitives,
                            &self.last_prices,
                            &self.object_store,
                            &mut self.logs,
                        );
                        if !acts.is_empty() {
                            execute_broker_action_queue_with_journal(
                                &self.session_id,
                                acts,
                                chain.underlying_price.max(self.start_price),
                                chain.ts_ns,
                                true,
                                self.adapter.as_mut(),
                                &self.risk,
                                &self.portfolio,
                                &self.exec_cfg,
                                &self.last_prices,
                                &self.bid_asks,
                                &mut self.algo_scheduler,
                                &mut self.indicators,
                                &mut self.consolidators,
                                &mut self.primary_consolidators,
                                &mut self.schedules,
                                &mut self.primitives,
                                &mut self.object_store,
                                self.persist_store.as_ref(),
                                &mut self.open_orders,
                                &mut self.recent_orders,
                                &mut self.logs,
                                self.alerts.as_ref(),
                                self.journal.as_deref(),
                            )
                            .await;
                        }
                    } else {
                        for sleeve in &mut self.meta_sleeves {
                            let raw_acts = evaluate_strategy_on_option_chain(
                                sleeve.runtime.as_mut(),
                                chain.as_ref(),
                                &c_snap,
                                &mut sleeve.indicators,
                                &self.microstructure,
                                &sleeve.primitives,
                                &self.last_prices,
                                &self.object_store,
                                &mut self.logs,
                            );
                            let acts = scale_meta_actions(
                                raw_acts,
                                &sleeve.name,
                                sleeve.weight,
                                &self.portfolio,
                                &self.last_prices,
                            );
                            if !acts.is_empty() {
                                execute_broker_action_queue_with_journal(
                                    &self.session_id,
                                    acts,
                                    chain.underlying_price.max(self.start_price),
                                    chain.ts_ns,
                                    true,
                                    self.adapter.as_mut(),
                                    &self.risk,
                                    &self.portfolio,
                                    &self.exec_cfg,
                                    &self.last_prices,
                                    &self.bid_asks,
                                    &mut self.algo_scheduler,
                                    &mut sleeve.indicators,
                                    &mut sleeve.consolidators,
                                    &mut sleeve.primary_consolidators,
                                    &mut sleeve.schedules,
                                    &mut sleeve.primitives,
                                    &mut self.object_store,
                                    self.persist_store.as_ref(),
                                    &mut self.open_orders,
                                    &mut self.recent_orders,
                                    &mut self.logs,
                                    self.alerts.as_ref(),
                                    self.journal.as_deref(),
                                )
                                .await;
                            }
                        }
                    }
                    None
                }
                BrokerEvent::Account(acct) => {
                    if !acct.cash_balances.is_empty() {
                        self.portfolio.reset_cash_balances(acct.cash_balances);
                    } else if acct.cash.is_finite() {
                        self.portfolio.set_base_cash(acct.cash);
                    }
                    if !acct.positions.is_empty() {
                        self.portfolio.positions = acct.positions;
                    }
                    force_broadcast = true;
                    None
                }
                BrokerEvent::OrderUpdate(ord) => {
                    let prev_status =
                        self.open_orders.get(&ord.id).map(|o| o.status).or_else(|| {
                            self.recent_orders
                                .iter()
                                .rev()
                                .find(|o| o.id == ord.id)
                                .map(|o| o.status)
                        });
                    let ord_cb = ord.clone();
                    self.algo_scheduler
                        .on_child_order_update(&ord_cb, ord_cb.updated_ts_ns);
                    push_broker_order_ring(ord, &mut self.open_orders, &mut self.recent_orders);
                    force_broadcast = true;
                    force_checkpoint = true;
                    (prev_status != Some(ord_cb.status)
                        && matches!(
                            ord_cb.status,
                            OrderStatus::Filled
                                | OrderStatus::PartiallyFilled
                                | OrderStatus::Cancelled
                                | OrderStatus::RiskRejected
                        ))
                    .then_some(ord_cb)
                }
                BrokerEvent::Fill(mut fill) => {
                    if is_new_broker_fill(
                        &fill,
                        &mut self.seen_fill_ids,
                        &mut self.seen_fallback_keys,
                        &mut self.seen_all_fill_keys,
                    ) {
                        let arrival_px = self
                            .last_prices
                            .get(&fill.symbol)
                            .copied()
                            .unwrap_or(fill.price);
                        self.risk.record_fill();
                        check_fill_slippage_guard(
                            &self.risk,
                            &fill,
                            arrival_px,
                            &self.session_id,
                            &mut self.logs,
                            self.alerts.as_ref(),
                        );
                        if self.is_local_sim {
                            self.adapter.sync_local_portfolio(&mut self.portfolio);
                        } else {
                            self.portfolio.apply_fill(&mut fill);
                        }
                        let fill_ts = if fill.ts_ns > 0 { fill.ts_ns } else { now_ns() };
                        record_audit_event(
                            self.journal.as_deref(),
                            &self.session_id,
                            fill_ts,
                            "order_filled",
                            serde_json::json!({
                                "fill_id": fill.fill_id,
                                "order_id": fill.order_id,
                                "symbol": fill.symbol,
                                "side": fill.side,
                                "quantity": fill.quantity,
                                "price": fill.price,
                                "fee": fill.fee,
                            }),
                        );
                        let ord_snap = synthesize_or_update_order_from_fill(
                            &fill,
                            &mut self.open_orders,
                            &mut self.recent_orders,
                        );
                        if !self.meta_sleeves.is_empty() {
                            if let Some(rest) = ord_snap.tag.strip_prefix("meta:") {
                                let s_name = rest.split(':').next().unwrap_or(rest);
                                if let Some(slv) =
                                    self.meta_sleeves.iter_mut().find(|s| s.name == s_name)
                                {
                                    slv.record_fill(&fill, &self.portfolio.symbols);
                                }
                            }
                        }
                        self.algo_scheduler.on_child_fill(
                            &fill.order_id,
                            ord_snap.parent_algo_id.as_deref(),
                            fill.quantity,
                            fill.price,
                            fill.fee,
                            fill.ts_ns,
                        );
                        self.algo_scheduler
                            .on_child_order_update(&ord_snap, fill.ts_ns);
                        self.recent_fills.push(fill);
                        if self.recent_fills.len() > 200 {
                            self.recent_fills.remove(0);
                        }
                        force_broadcast = true;
                        force_checkpoint = true;
                        Some(ord_snap)
                    } else {
                        None
                    }
                }
                BrokerEvent::CommissionUpdate {
                    fill_id,
                    fee,
                    realized_pnl,
                } => {
                    if let Some(f) = self
                        .recent_fills
                        .iter_mut()
                        .find(|rf| rf.fill_id == fill_id)
                    {
                        let delta = fee - f.fee;
                        f.fee = fee;
                        if realized_pnl != 0.0 {
                            f.realized_pnl = realized_pnl;
                        }
                        if delta.abs() > 1e-12 && !self.is_local_sim {
                            self.portfolio.total_fees += delta;
                            self.portfolio.set_base_cash(self.portfolio.cash - delta);
                        }
                        let oid = f.order_id.clone();
                        if let Some(o) = self.open_orders.get_mut(&oid) {
                            o.fee += delta;
                        }
                        if let Some(o) = self.recent_orders.iter_mut().rev().find(|ro| ro.id == oid)
                        {
                            o.fee += delta;
                        }
                        force_broadcast = true;
                        force_checkpoint = true;
                    }
                    None
                }
                BrokerEvent::Warning(msg) => {
                    if msg.to_ascii_lowercase().contains("reconnect") {
                        self.ws_reconnect_count = self.ws_reconnect_count.saturating_add(1);
                    }
                    self.logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "WARN".into(),
                        message: msg,
                    });
                    None
                }
                BrokerEvent::Disconnected(msg) => {
                    self.ws_reconnect_count = self.ws_reconnect_count.saturating_add(1);
                    let full_msg = format!("{} disconnected: {msg}", self.adapter.venue().label());
                    self.logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "ERROR".into(),
                        message: full_msg.clone(),
                    });
                    if let Some(disp) = &self.alerts {
                        disp.emit(AlertEvent::new(
                            format!("disconnect:{}", self.session_id),
                            "broker_disconnect",
                            AlertSeverity::Critical,
                            "Broker Disconnected",
                            full_msg,
                            Some(self.session_id.clone()),
                        ));
                    }
                    force_broadcast = true;
                    None
                }
            };
            if let Some(cb_ord) = maybe_cb_ord {
                let cb_ts = if cb_ord.updated_ts_ns > 0 {
                    cb_ord.updated_ts_ns
                } else {
                    now_ns()
                };
                self.portfolio.mark_to_market(&self.last_prices);
                let cb_snap = self.portfolio.snapshot(cb_ts);
                let default_px = self
                    .last_prices
                    .get(&cb_ord.symbol.to_uppercase())
                    .copied()
                    .unwrap_or(cb_ord.avg_fill_price.max(self.start_price));
                self.dispatch_order_callback(&cb_ord, cb_ts, &cb_snap, default_px)
                    .await;
            }
        }

        (force_broadcast, force_checkpoint)
    }

    pub(super) async fn run_reconcile(&mut self) -> (bool, bool) {
        let mut force_broadcast = false;
        let mut force_checkpoint = false;

        match self.adapter.reconcile().await {
            Ok(rec) => {
                for w in rec.warnings {
                    self.logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "WARN".into(),
                        message: w,
                    });
                }
                // Authoritative remote cash & positions overwrite without double-applying fills.
                if !rec.account.cash_balances.is_empty() {
                    self.portfolio
                        .reset_cash_balances(rec.account.cash_balances.clone());
                } else if rec.account.cash.is_finite() {
                    self.portfolio.set_base_cash(rec.account.cash);
                }
                self.portfolio.positions = rec.account.positions;
                for o in rec.open_orders {
                    self.open_orders.insert(o.id.clone(), o);
                }
                self.portfolio.mark_to_market(&self.last_prices);
                for fill in rec.recent_fills {
                    if fill.ts_ns < self.session_start_ts_ns {
                        continue;
                    }
                    if is_new_broker_fill(
                        &fill,
                        &mut self.seen_fill_ids,
                        &mut self.seen_fallback_keys,
                        &mut self.seen_all_fill_keys,
                    ) {
                        let arrival_px = self
                            .last_prices
                            .get(&fill.symbol)
                            .copied()
                            .unwrap_or(fill.price);
                        self.risk.record_fill();
                        check_fill_slippage_guard(
                            &self.risk,
                            &fill,
                            arrival_px,
                            &self.session_id,
                            &mut self.logs,
                            self.alerts.as_ref(),
                        );
                        let cb_ts = if fill.ts_ns > 0 { fill.ts_ns } else { now_ns() };
                        record_audit_event(
                            self.journal.as_deref(),
                            &self.session_id,
                            cb_ts,
                            "order_filled",
                            serde_json::json!({
                                "fill_id": fill.fill_id,
                                "order_id": fill.order_id,
                                "symbol": fill.symbol,
                                "side": fill.side,
                                "quantity": fill.quantity,
                                "price": fill.price,
                                "fee": fill.fee,
                                "reconciled": true,
                            }),
                        );
                        let ord_snap = synthesize_or_update_order_from_fill(
                            &fill,
                            &mut self.open_orders,
                            &mut self.recent_orders,
                        );
                        self.algo_scheduler.on_child_fill(
                            &fill.order_id,
                            ord_snap.parent_algo_id.as_deref(),
                            fill.quantity,
                            fill.price,
                            fill.fee,
                            fill.ts_ns,
                        );
                        self.algo_scheduler
                            .on_child_order_update(&ord_snap, fill.ts_ns);
                        let cb_snap = self.portfolio.snapshot(cb_ts);
                        self.recent_fills.push(fill);
                        if self.recent_fills.len() > 200 {
                            self.recent_fills.remove(0);
                        }
                        self.dispatch_order_callback(&ord_snap, cb_ts, &cb_snap, arrival_px)
                            .await;
                        force_broadcast = true;
                    }
                }
                force_checkpoint = true;
            }
            Err(err) => {
                self.logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "WARN".into(),
                    message: format!(
                        "Broker reconcile failed ({}): {err}",
                        self.adapter.venue().label()
                    ),
                });
            }
        }

        (force_broadcast, force_checkpoint)
    }

    async fn dispatch_order_callback(
        &mut self,
        cb_ord: &quantlab_core::Order,
        cb_ts: i64,
        cb_snap: &quantlab_core::PortfolioSnapshot,
        default_px: f64,
    ) {
        if self.meta_sleeves.is_empty() {
            let follow_acts = dispatch_live_order_event(
                self.runtime.as_mut(),
                cb_ord,
                cb_ts,
                cb_snap,
                &self.indicators,
                &self.microstructure,
                &self.last_prices,
                &mut self.object_store,
                self.persist_store.as_ref(),
                &self.primitives.shared_history,
                &mut self.logs,
            );
            self.runtime.flush_dynamic_indicators(&mut self.indicators);
            execute_broker_action_queue_with_journal(
                &self.session_id,
                follow_acts,
                default_px,
                cb_ts,
                1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                self.adapter.as_mut(),
                &self.risk,
                &self.portfolio,
                &self.exec_cfg,
                &self.last_prices,
                &self.bid_asks,
                &mut self.algo_scheduler,
                &mut self.indicators,
                &mut self.consolidators,
                &mut self.primary_consolidators,
                &mut self.schedules,
                &mut self.primitives,
                &mut self.object_store,
                self.persist_store.as_ref(),
                &mut self.open_orders,
                &mut self.recent_orders,
                &mut self.logs,
                self.alerts.as_ref(),
                self.journal.as_deref(),
            )
            .await;
            if self.is_local_sim {
                self.adapter.sync_local_portfolio(&mut self.portfolio);
            }
        } else {
            let (cb_base, _) = quantlab_core::parse_qualified_symbol(&cb_ord.symbol);
            let tag_matched = self
                .meta_sleeves
                .iter()
                .any(|s| cb_ord.tag.starts_with(&format!("meta:{}:", s.name)));
            for sleeve in &mut self.meta_sleeves {
                let hit = if tag_matched {
                    cb_ord.tag.starts_with(&format!("meta:{}:", sleeve.name))
                } else {
                    sleeve.symbol.eq_ignore_ascii_case(&cb_ord.symbol)
                        || sleeve.symbol.eq_ignore_ascii_case(&cb_base)
                };
                if !hit {
                    continue;
                }
                let raw_follow = dispatch_live_order_event(
                    sleeve.runtime.as_mut(),
                    cb_ord,
                    cb_ts,
                    cb_snap,
                    &sleeve.indicators,
                    &self.microstructure,
                    &self.last_prices,
                    &mut self.object_store,
                    self.persist_store.as_ref(),
                    &sleeve.primitives.shared_history,
                    &mut self.logs,
                );
                sleeve
                    .runtime
                    .flush_dynamic_indicators(&mut sleeve.indicators);
                let follow_acts = scale_meta_actions(
                    raw_follow,
                    &sleeve.name,
                    sleeve.weight,
                    &self.portfolio,
                    &self.last_prices,
                );
                execute_broker_action_queue_with_journal(
                    &self.session_id,
                    follow_acts,
                    default_px,
                    cb_ts,
                    1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                    self.adapter.as_mut(),
                    &self.risk,
                    &self.portfolio,
                    &self.exec_cfg,
                    &self.last_prices,
                    &self.bid_asks,
                    &mut self.algo_scheduler,
                    &mut sleeve.indicators,
                    &mut sleeve.consolidators,
                    &mut sleeve.primary_consolidators,
                    &mut sleeve.schedules,
                    &mut sleeve.primitives,
                    &mut self.object_store,
                    self.persist_store.as_ref(),
                    &mut self.open_orders,
                    &mut self.recent_orders,
                    &mut self.logs,
                    self.alerts.as_ref(),
                    self.journal.as_deref(),
                )
                .await;
                if self.is_local_sim {
                    self.adapter.sync_local_portfolio(&mut self.portfolio);
                }
            }
        }
    }
}
