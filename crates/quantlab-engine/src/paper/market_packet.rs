use quantlab_core::{LogEntry, MarketEvent, Order};
use std::time::{Duration, Instant};

use crate::adapters::LiveMarketPacket;
use crate::alerting::{AlertEvent, AlertSeverity};
use crate::paper::dispatcher::{
    evaluate_strategy_on_option_chain, evaluate_strategy_on_tick,
    execute_broker_action_queue_with_journal, record_audit_event, route_broker_order_with_journal,
};
use crate::paper::engine_loop::SessionLoopState;
use crate::paper::market_mux::{scale_meta_actions, synthesize_l2_book};
use crate::paper::reconciler::{push_archived_tick, push_broker_order_ring};

impl SessionLoopState {
    pub(super) async fn process_market_packet(&mut self, pkt: LiveMarketPacket) -> (bool, bool) {
        let mut force_broadcast = false;
        let mut force_checkpoint = false;
        let t0 = Instant::now();

        let mut opt_chain_ts: Option<i64> = None;
        if let Some(chain) = pkt.option_chain {
            opt_chain_ts = Some(chain.ts_ns);
            self.portfolio.update_option_chain(chain.as_ref());
            for c in &chain.contracts {
                let mid = c.mid();
                if mid > 0.0 {
                    self.last_prices.insert(c.symbol.to_uppercase(), mid);
                }
            }
            let und_up = chain.underlying.to_uppercase();
            if chain.underlying_price > 0.0 {
                self.last_prices
                    .insert(und_up.clone(), chain.underlying_price);
            }
            let cluster_key = quantlab_core::canonical_margin_cluster(&und_up, None);
            self.latest_option_chains.insert(und_up, chain.clone());
            self.latest_option_chains.insert(cluster_key, chain.clone());

            self.portfolio.mark_to_market(&self.last_prices);
            let c_snap = self.portfolio.snapshot(chain.ts_ns);
            let ref_px = if chain.underlying_price > 0.0 {
                chain.underlying_price
            } else {
                self.start_price
            };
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
                        ref_px,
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
                    if self.is_local_sim {
                        self.adapter.sync_local_portfolio(&mut self.portfolio);
                    }
                    force_broadcast = true;
                    force_checkpoint = true;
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
                            ref_px,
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
                        if self.is_local_sim {
                            self.adapter.sync_local_portfolio(&mut self.portfolio);
                        }
                        force_broadcast = true;
                        force_checkpoint = true;
                    }
                }
            }
        }

        let tick = pkt.tick;
        if tick.price <= 0.0 {
            if let Some(c_ts) = opt_chain_ts {
                self.portfolio.mark_to_market(&self.last_prices);
                let (hb, hc) = self.evaluate_auto_hedge(c_ts).await;
                force_broadcast |= hb;
                force_checkpoint |= hc;
            }
            return (force_broadcast, force_checkpoint);
        }
        let ob_opt = if self.is_local_sim {
            Some(pkt.orderbook.unwrap_or_else(|| synthesize_l2_book(&tick)))
        } else {
            pkt.orderbook
        };
        if let Some(ref book) = ob_opt {
            self.microstructure.update_orderbook(book);
            self.last_book = Some(book.clone());
        }
        self.ticks_processed += 1;
        self.portfolio.settle_due_cash(tick.ts_ns);
        if self.exec_cfg.enforce_reg_t_eod {
            let cal = self.primitives.active_calendar;
            let s_date = cal.session_date(tick.ts_ns);
            let s_kind = cal.classify_session(tick.ts_ns);
            if let Some(prev_dt) = self.prev_rth_date {
                if s_date > prev_dt && self.last_reg_t_date != Some(prev_dt) {
                    if let Some(msg) = self.portfolio.check_reg_t_eod(tick.ts_ns) {
                        self.logs.push(LogEntry {
                            ts_ns: tick.ts_ns,
                            level: "RISK".into(),
                            message: msg,
                        });
                    }
                    self.last_reg_t_date = Some(prev_dt);
                }
            }
            if matches!(
                s_kind,
                quantlab_core::TradingSessionKind::PostMarket
                    | quantlab_core::TradingSessionKind::Closed
            ) && self.last_reg_t_date != Some(s_date)
            {
                if let Some(msg) = self.portfolio.check_reg_t_eod(tick.ts_ns) {
                    self.logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "RISK".into(),
                        message: msg,
                    });
                }
                self.last_reg_t_date = Some(s_date);
            }
            if s_kind == quantlab_core::TradingSessionKind::Regular {
                self.prev_rth_date = Some(s_date);
            }
        }
        push_archived_tick(&self.archived_ticks, &tick);
        self.primitives.push_event(&MarketEvent::Tick(tick.clone()));
        self.last_prices.insert(tick.symbol.clone(), tick.price);
        if tick.bid > 0.0 && tick.ask > 0.0 {
            self.bid_asks
                .insert(tick.symbol.clone(), (tick.bid, tick.ask));
        }
        self.microstructure.update_tick(&tick);

        if self.is_local_sim {
            self.adapter.on_market_packet(&tick, ob_opt.as_ref());
            let (exp_warns, exp_infos) = self
                .adapter
                .settle_local_options(tick.ts_ns, &self.last_prices);
            for w in exp_warns {
                self.logs.push(LogEntry {
                    ts_ns: tick.ts_ns,
                    level: "WARN".into(),
                    message: w,
                });
            }
            for info in exp_infos {
                self.logs.push(LogEntry {
                    ts_ns: tick.ts_ns,
                    level: "INFO".into(),
                    message: info,
                });
            }
            self.adapter.sync_local_portfolio(&mut self.portfolio);
        }

        if self.algo_scheduler.has_active() {
            let (a_children, a_cancels) = self.algo_scheduler.on_market_event(
                tick.ts_ns,
                &tick.symbol,
                tick.price,
                self.bid_asks.get(&tick.symbol).copied(),
                tick.size,
                self.microstructure.get(&tick.symbol),
                &self.risk,
                &self.portfolio.symbols,
            );
            for cid in a_cancels {
                if self.adapter.cancel_order(&cid).await.is_ok() {
                    self.risk.record_cancel();
                    record_audit_event(
                        self.journal.as_deref(),
                        &self.session_id,
                        tick.ts_ns,
                        "order_cancelled",
                        serde_json::json!({ "order_id": cid, "algo_market_event": true }),
                    );
                }
                self.open_orders.remove(&cid);
            }
            for (pid, child_req) in a_children {
                if let Some(approved) = route_broker_order_with_journal(
                    &self.session_id,
                    child_req,
                    tick.price,
                    tick.ts_ns,
                    &self.risk,
                    &self.portfolio,
                    &self.open_orders,
                    &self.exec_cfg,
                    &mut self.logs,
                    self.alerts.as_ref(),
                    self.journal.as_deref(),
                ) {
                    if let Ok(ord) = self.adapter.submit_order(&approved, tick.price).await {
                        record_audit_event(
                            self.journal.as_deref(),
                            &self.session_id,
                            tick.ts_ns,
                            "order_submitted",
                            serde_json::json!({
                                "order_id": ord.id,
                                "parent_algo_id": pid,
                                "symbol": ord.symbol,
                                "side": ord.side,
                                "quantity": ord.quantity,
                            }),
                        );
                        self.algo_scheduler.register_child_order(&pid, &ord.id);
                        self.algo_scheduler.on_child_order_update(&ord, tick.ts_ns);
                        push_broker_order_ring(ord, &mut self.open_orders, &mut self.recent_orders);
                        force_broadcast = true;
                        force_checkpoint = true;
                    }
                }
            }
        }

        if self.last_factor_refresh.elapsed() >= Duration::from_secs(5) {
            self.last_factor_refresh = Instant::now();
            for sleeve in &self.meta_sleeves {
                let hg = sleeve.primitives.shared_history.read();
                self.risk
                    .refresh_factor_context_from_history(&hg, tick.ts_ns, None);
            }
            let hg = self.primitives.shared_history.read();
            self.risk
                .refresh_factor_context_from_history(&hg, tick.ts_ns, None);
        }

        let (hb, hc) = self.evaluate_auto_hedge(tick.ts_ns).await;
        force_broadcast |= hb;
        force_checkpoint |= hc;

        if self.is_local_sim {
            if let Some(rate_bps) = self.funding_tracker.crossed_rate_bps(
                &tick.symbol,
                tick.ts_ns,
                pkt.funding_rate_bps,
                pkt.next_funding_ts_ns,
                self.adapter.venue(),
            ) {
                if let Some(msg) =
                    self.adapter
                        .apply_local_funding(&tick.symbol, rate_bps, tick.price)
                {
                    self.logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "INFO".into(),
                        message: msg,
                    });
                }
                self.adapter.sync_local_portfolio(&mut self.portfolio);
            }
        } else {
            self.portfolio.mark_to_market(&self.last_prices);
            for bp_warn in self.portfolio.check_expiring_option_buying_power(
                tick.ts_ns,
                &self.last_prices,
                0.01,
            ) {
                self.logs.push(LogEntry {
                    ts_ns: tick.ts_ns,
                    level: "WARN".into(),
                    message: bp_warn,
                });
            }
            if let Some(msg) = self.funding_tracker.on_market_packet(
                &tick.symbol,
                tick.ts_ns,
                tick.price,
                pkt.funding_rate_bps,
                pkt.next_funding_ts_ns,
                self.adapter.venue(),
                &mut self.portfolio,
                false,
            ) {
                self.logs.push(LogEntry {
                    ts_ns: tick.ts_ns,
                    level: "INFO".into(),
                    message: msg,
                });
            }
        }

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
                if let Some(disp) = &self.alerts {
                    disp.emit(AlertEvent::new(
                        format!("daily_loss:{}", self.session_id),
                        "daily_loss_limit",
                        AlertSeverity::Critical,
                        "Daily Loss Limit Breached",
                        reason,
                        Some(self.session_id.clone()),
                    ));
                }
                if self.risk.config.auto_flatten_on_daily_loss {
                    self.risk.config.kill_switch_active = true;
                    self.adapter.set_risk_config(&self.risk.config);
                    let _ = self
                        .algo_scheduler
                        .abort_all(tick.ts_ns, "Daily loss limit breached");
                    let prev_open = self.open_orders.len();
                    if let Ok(ords) = self.adapter.flatten_all(None).await {
                        for _ in 0..prev_open {
                            self.risk.record_cancel();
                        }
                        self.open_orders.clear();
                        for o in ords {
                            push_broker_order_ring(
                                o,
                                &mut self.open_orders,
                                &mut self.recent_orders,
                            );
                        }
                    }
                    if self.is_local_sim {
                        self.adapter.sync_local_portfolio(&mut self.portfolio);
                    }
                    force_checkpoint = true;
                }
            }
        }

        if self.meta_sleeves.is_empty() {
            let mut actions = self
                .primitives
                .maybe_run_universe_selection(
                    tick.ts_ns,
                    false,
                    &snap,
                    &mut self.indicators,
                    &self.microstructure,
                    &mut self.consolidators,
                    &self.last_prices,
                    &self.object_store,
                    self.runtime.as_mut(),
                    Some(&mut self.logs),
                )
                .unwrap_or_default();
            self.primitives.evaluate_onnx_bindings(
                &tick.symbol,
                tick.price,
                &self.microstructure,
                &mut self.indicators,
            );
            actions.extend(evaluate_strategy_on_tick(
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
            ));
            if !actions.is_empty() {
                execute_broker_action_queue_with_journal(
                    &self.session_id,
                    actions,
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
                if self.is_local_sim {
                    self.adapter.sync_local_portfolio(&mut self.portfolio);
                }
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
                let mut raw_actions = sleeve
                    .primitives
                    .maybe_run_universe_selection(
                        tick.ts_ns,
                        false,
                        &snap,
                        &mut sleeve.indicators,
                        &self.microstructure,
                        &mut sleeve.consolidators,
                        &self.last_prices,
                        &self.object_store,
                        sleeve.runtime.as_mut(),
                        Some(&mut self.logs),
                    )
                    .unwrap_or_default();
                sleeve.primitives.evaluate_onnx_bindings(
                    &tick.symbol,
                    tick.price,
                    &self.microstructure,
                    &mut sleeve.indicators,
                );
                raw_actions.extend(evaluate_strategy_on_tick(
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
                ));
                let actions = scale_meta_actions(
                    raw_actions,
                    &sleeve.name,
                    sleeve.weight,
                    &self.portfolio,
                    &self.last_prices,
                );
                if !actions.is_empty() {
                    execute_broker_action_queue_with_journal(
                        &self.session_id,
                        actions,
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
                    if self.is_local_sim {
                        self.adapter.sync_local_portfolio(&mut self.portfolio);
                    }
                }
            }
        }
        self.last_tick = Some(tick);
        self.tracker.record_ns(t0.elapsed().as_nanos() as u64);
        (force_broadcast, force_checkpoint)
    }

    async fn evaluate_auto_hedge(&mut self, ts_ns: i64) -> (bool, bool) {
        if !self.auto_hedger.is_enabled() {
            return (false, false);
        }
        let h_sym = self.auto_hedger.config.hedge_symbol.trim().to_uppercase();
        let Some(&h_px) = self.last_prices.get(&h_sym) else {
            return (false, false);
        };
        let pf_snap_h = self.portfolio.snapshot(ts_ns);
        let h_props = self.portfolio.symbols.resolve(&h_sym);
        let h_beta = self.risk.asset_beta(&h_sym);
        let (_, _, _, p_beta) = self
            .risk
            .estimate_portfolio_tail_risk(&pf_snap_h, &self.portfolio.symbols);
        let mut pending_by_sym: std::collections::HashMap<String, f64> =
            std::collections::HashMap::new();
        for o in self.open_orders.values() {
            if o.tag == crate::auto_hedger::AUTO_HEDGE_TAG {
                let rem = (o.quantity - o.filled_qty).max(0.0);
                let signed = match o.side {
                    quantlab_core::OrderSide::Buy => rem,
                    quantlab_core::OrderSide::Sell => -rem,
                };
                *pending_by_sym.entry(o.symbol.to_uppercase()).or_insert(0.0) += signed;
            }
        }
        let chain_arc = self
            .latest_option_chains
            .get(&h_sym)
            .or_else(|| {
                let ck = quantlab_core::canonical_margin_cluster(&h_sym, None);
                self.latest_option_chains.get(&ck)
            })
            .cloned();
        let Some(h_act) = self.auto_hedger.evaluate_with_chain(
            ts_ns,
            &pf_snap_h,
            h_px,
            h_props.contract_multiplier,
            h_beta,
            p_beta,
            h_props.lot_size,
            h_props.min_order_qty,
            &pending_by_sym,
            chain_arc.as_deref(),
            &self.portfolio.symbols,
        ) else {
            return (false, false);
        };
        let mut force_broadcast = false;
        let mut force_checkpoint = false;
        match h_act {
            crate::auto_hedger::AutoHedgeAction::MarketOrder(h_req) => {
                let leg_px = self
                    .last_prices
                    .get(&h_req.symbol.to_uppercase())
                    .copied()
                    .unwrap_or(h_px);
                if let Some(approved) = route_broker_order_with_journal(
                    &self.session_id,
                    h_req,
                    leg_px,
                    ts_ns,
                    &self.risk,
                    &self.portfolio,
                    &self.open_orders,
                    &self.exec_cfg,
                    &mut self.logs,
                    self.alerts.as_ref(),
                    self.journal.as_deref(),
                ) {
                    if let Ok(ord) = self.adapter.submit_order(&approved, leg_px).await {
                        record_audit_event(
                            self.journal.as_deref(),
                            &self.session_id,
                            ts_ns,
                            "order_submitted",
                            serde_json::json!({
                                "order_id": ord.id,
                                "symbol": ord.symbol,
                                "side": ord.side,
                                "quantity": ord.quantity,
                                "auto_hedge": true,
                            }),
                        );
                        push_broker_order_ring(ord, &mut self.open_orders, &mut self.recent_orders);
                        force_broadcast = true;
                        force_checkpoint = true;
                    }
                }
            }
            crate::auto_hedger::AutoHedgeAction::MultiLegOrders(reqs) => {
                for h_req in reqs {
                    let leg_px = self
                        .last_prices
                        .get(&h_req.symbol.to_uppercase())
                        .copied()
                        .unwrap_or(h_px);
                    if let Some(approved) = route_broker_order_with_journal(
                        &self.session_id,
                        h_req,
                        leg_px,
                        ts_ns,
                        &self.risk,
                        &self.portfolio,
                        &self.open_orders,
                        &self.exec_cfg,
                        &mut self.logs,
                        self.alerts.as_ref(),
                        self.journal.as_deref(),
                    ) {
                        if let Ok(ord) = self.adapter.submit_order(&approved, leg_px).await {
                            record_audit_event(
                                self.journal.as_deref(),
                                &self.session_id,
                                ts_ns,
                                "order_submitted",
                                serde_json::json!({
                                    "order_id": ord.id,
                                    "symbol": ord.symbol,
                                    "side": ord.side,
                                    "quantity": ord.quantity,
                                    "auto_hedge": true,
                                    "multi_leg": true,
                                }),
                            );
                            push_broker_order_ring(
                                ord,
                                &mut self.open_orders,
                                &mut self.recent_orders,
                            );
                            force_broadcast = true;
                            force_checkpoint = true;
                        }
                    }
                }
            }
            crate::auto_hedger::AutoHedgeAction::TwapAlgo(spec) => {
                let specs = vec![spec];
                self.submit_auto_hedge_twap_specs(specs, ts_ns, h_px, &pf_snap_h)
                    .await;
                force_broadcast = true;
                force_checkpoint = true;
            }
            crate::auto_hedger::AutoHedgeAction::MultiLegTwap(specs) => {
                self.submit_auto_hedge_twap_specs(specs, ts_ns, h_px, &pf_snap_h)
                    .await;
                force_broadcast = true;
                force_checkpoint = true;
            }
        }
        if self.is_local_sim && force_broadcast {
            self.adapter.sync_local_portfolio(&mut self.portfolio);
        }
        (force_broadcast, force_checkpoint)
    }

    async fn submit_auto_hedge_twap_specs(
        &mut self,
        specs: Vec<quantlab_core::AlgoOrderSpec>,
        ts_ns: i64,
        fallback_px: f64,
        pf_snap_h: &quantlab_core::PortfolioSnapshot,
    ) {
        for spec in specs {
            let leg_sym = spec.symbol.to_uppercase();
            let leg_px = self
                .last_prices
                .get(&leg_sym)
                .copied()
                .unwrap_or(fallback_px);
            let open_vec: Vec<Order> = self.open_orders.values().cloned().collect();
            let (parent, init_children, warn_opt) = self.algo_scheduler.submit(
                spec,
                ts_ns,
                leg_px,
                self.bid_asks.get(&leg_sym).copied(),
                pf_snap_h,
                &self.risk,
                &self.exec_cfg,
                &self.portfolio.symbols,
                self.adapter.venue(),
                None,
                &open_vec,
            );
            if let Some(w) = warn_opt {
                self.logs.push(LogEntry {
                    ts_ns,
                    level: "WARN".into(),
                    message: w,
                });
            }
            for child_req in init_children {
                if let Some(approved) = route_broker_order_with_journal(
                    &self.session_id,
                    child_req,
                    leg_px,
                    ts_ns,
                    &self.risk,
                    &self.portfolio,
                    &self.open_orders,
                    &self.exec_cfg,
                    &mut self.logs,
                    self.alerts.as_ref(),
                    self.journal.as_deref(),
                ) {
                    if let Ok(ord) = self.adapter.submit_order(&approved, leg_px).await {
                        record_audit_event(
                            self.journal.as_deref(),
                            &self.session_id,
                            ts_ns,
                            "order_submitted",
                            serde_json::json!({
                                "order_id": ord.id,
                                "parent_algo_id": parent.parent_id,
                                "symbol": ord.symbol,
                                "side": ord.side,
                                "quantity": ord.quantity,
                                "auto_hedge": true,
                            }),
                        );
                        self.algo_scheduler
                            .register_child_order(&parent.parent_id, &ord.id);
                        self.algo_scheduler.on_child_order_update(&ord, ts_ns);
                        push_broker_order_ring(ord, &mut self.open_orders, &mut self.recent_orders);
                    }
                }
            }
        }
    }
}
