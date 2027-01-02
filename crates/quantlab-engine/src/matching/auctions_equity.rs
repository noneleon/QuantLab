use super::*;

impl MatchingEngine {
    pub fn is_ssr_active(&self, symbol: &str, ts_ns: TimestampNs) -> bool {
        let sym = symbol.trim().to_uppercase();
        let Some(&until_dt) = self.ssr_active_until_date.get(&sym) else {
            return false;
        };
        let today = self.exchange_calendar.session_date(ts_ns);
        today <= until_dt
    }

    /// Returns `true` when `ts_ns` is a daily bar, in `PostMarket`/`Closed`, or is an intraday
    /// RTH bar whose end timestamp (`ts_ns + bar_period_secs`) reaches RTH close (`16:00 ET`, or
    /// `13:00 ET` on early-close days).
    pub fn is_session_close_bar(&self, ts_ns: TimestampNs) -> bool {
        if self.active_resolution == Some(quantlab_core::Resolution::Daily) {
            return true;
        }
        let kind = self.exchange_calendar.classify_session(ts_ns);
        if matches!(
            kind,
            quantlab_core::TradingSessionKind::PostMarket
                | quantlab_core::TradingSessionKind::Closed
        ) {
            return true;
        }
        kind == quantlab_core::TradingSessionKind::Regular
            && self
                .active_resolution
                .and_then(|r| r.bar_period_secs())
                .is_some_and(|secs| {
                    let bar_end_ns = ts_ns.saturating_add(secs.saturating_mul(1_000_000_000));
                    matches!(
                        self.exchange_calendar.classify_session(bar_end_ns),
                        quantlab_core::TradingSessionKind::PostMarket
                            | quantlab_core::TradingSessionKind::Closed
                    )
                })
    }

    pub fn apply_corporate_action(&mut self, action: &CorporateAction) {
        let sym = action.symbol.trim().to_uppercase();
        let props = self.symbols.resolve(&sym);
        let mut synced = Vec::new();

        match &action.kind {
            CorporateActionKind::Split { ratio } if ratio.is_finite() && *ratio > 0.0 => {
                let r = *ratio;
                self.open_orders.retain_mut(|ord| {
                    if ord.symbol != sym {
                        return true;
                    }
                    let new_qty = props.quantize_qty_toward_zero(ord.quantity * r);
                    let new_filled = props.quantize_qty_toward_zero(ord.filled_qty * r);
                    if new_qty <= new_filled + 1e-12 {
                        ord.status = OrderStatus::Cancelled;
                        ord.updated_ts_ns = action.ts_ns;
                        synced.push(ord.clone());
                        return false;
                    }
                    ord.quantity = new_qty;
                    ord.filled_qty = new_filled;
                    if ord.avg_fill_price > 0.0 {
                        ord.avg_fill_price /= r;
                    }
                    ord.limit_price = ord
                        .limit_price
                        .map(|p| props.quantize_passive_quote_price(p / r, ord.side));
                    ord.stop_price = ord.stop_price.map(|p| props.quantize_price_nearest(p / r));
                    ord.trailing_amount = ord.trailing_amount.map(|a| a / r);
                    let exit_side = match ord.side {
                        OrderSide::Buy => OrderSide::Sell,
                        OrderSide::Sell => OrderSide::Buy,
                    };
                    ord.take_profit = ord
                        .take_profit
                        .map(|p| props.quantize_passive_quote_price(p / r, exit_side));
                    ord.stop_loss = ord.stop_loss.map(|p| props.quantize_price_nearest(p / r));
                    if ord.queue_ahead_qty > 0.0 {
                        ord.queue_ahead_qty *= r;
                    }
                    ord.updated_ts_ns = action.ts_ns;
                    synced.push(ord.clone());
                    true
                });
            }
            CorporateActionKind::FuturesRoll { price_offset, .. } if price_offset.is_finite() => {
                let off = *price_offset;
                let min_px = props.tick_size.max(1e-8);
                for ord in &mut self.open_orders {
                    if ord.symbol != sym {
                        continue;
                    }
                    ord.limit_price = ord.limit_price.map(|p| {
                        props.quantize_passive_quote_price((p + off).max(min_px), ord.side)
                    });
                    ord.stop_price = ord
                        .stop_price
                        .map(|p| props.quantize_price_nearest((p + off).max(min_px)));
                    let exit_side = match ord.side {
                        OrderSide::Buy => OrderSide::Sell,
                        OrderSide::Sell => OrderSide::Buy,
                    };
                    ord.take_profit = ord.take_profit.map(|p| {
                        props.quantize_passive_quote_price((p + off).max(min_px), exit_side)
                    });
                    ord.stop_loss = ord
                        .stop_loss
                        .map(|p| props.quantize_price_nearest((p + off).max(min_px)));
                    ord.updated_ts_ns = action.ts_ns;
                    synced.push(ord.clone());
                }
            }
            CorporateActionKind::Delisting { .. } => {
                self.delisted_symbols.insert(sym.clone());
                self.open_orders.retain_mut(|ord| {
                    if ord.symbol != sym {
                        return true;
                    }
                    ord.status = OrderStatus::Cancelled;
                    ord.reject_reason = Some(format!("[DELISTED_GUARD] {} delisted", sym));
                    ord.updated_ts_ns = action.ts_ns;
                    synced.push(ord.clone());
                    false
                });
            }
            CorporateActionKind::SymbolRename { new_symbol } => {
                let target = new_symbol.trim().to_uppercase();
                if !target.is_empty() && target != sym {
                    for ord in &mut self.open_orders {
                        if ord.symbol == sym {
                            ord.symbol = target.clone();
                            ord.updated_ts_ns = action.ts_ns;
                            synced.push(ord.clone());
                        }
                    }
                    if let Some(book) = self.last_books.remove(&sym) {
                        self.last_books.insert(target.clone(), book);
                    }
                    if let Some(px) = self.prior_rth_close.remove(&sym) {
                        self.prior_rth_close.insert(target.clone(), px);
                    }
                    if let Some(dt) = self.ssr_active_until_date.remove(&sym) {
                        self.ssr_active_until_date.insert(target.clone(), dt);
                    }
                    if let Some(cand) = self.last_rth_close_candidate.remove(&sym) {
                        self.last_rth_close_candidate.insert(target.clone(), cand);
                    }
                    if let Some(stats) = self.bar_stats.remove(&sym) {
                        self.bar_stats.insert(target.clone(), stats);
                    }
                    if let Some(reason) = self.halted_symbols.remove(&sym) {
                        self.halted_symbols.insert(target, reason);
                    }
                }
            }
            _ => {}
        }

        for s in &synced {
            self.sync_recorded_order(s);
        }
    }

    pub fn match_resting_orders(
        &mut self,
        event: &MarketEvent,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) -> Vec<(Order, Fill)> {
        let evt_sym = event.symbol().to_uppercase();
        if let MarketEvent::TradingHalt {
            symbol,
            halted,
            reason,
            ..
        } = event
        {
            let sym = symbol.trim().to_uppercase();
            if *halted {
                self.halted_symbols.insert(
                    sym,
                    if reason.is_empty() {
                        "Exchange halt".into()
                    } else {
                        reason.clone()
                    },
                );
            } else {
                self.halted_symbols.remove(&sym);
            }
            return Vec::new();
        }
        self.symbols
            .update_fx_from_market_price(&evt_sym, event.last_price());

        if let MarketEvent::OptionChain(chain) = event {
            self.update_option_chain(chain);
        }

        let ts_ns = event.ts_ns();
        let sym_props = self.symbols.resolve(&evt_sym);
        let today = self.exchange_calendar.session_date(ts_ns);
        let session_kind = if sym_props.asset_class == quantlab_core::AssetClass::Equity {
            self.exchange_calendar.classify_session(ts_ns)
        } else {
            quantlab_core::TradingSessionKind::Regular
        };
        let is_daily = self.active_resolution == Some(quantlab_core::Resolution::Daily);

        if let MarketEvent::Tick(t) = event {
            if self.config.strict_trade_queue_depletion && t.size > 0.0 && t.price > 0.0 {
                let buf = self
                    .recent_trades_since_l2
                    .entry(evt_sym.clone())
                    .or_default();
                if buf.len() < 4_096 {
                    buf.push((t.price, t.size));
                }
            }
        }

        // Track prior RTH closing price, SEC Rule 201 (-10% intraday SSR circuit breaker),
        // and settle/expire any lingering prior-session `Cls` orders on rollover.
        let mut rollover_executed: Vec<(Order, Fill)> = Vec::new();
        if sym_props.asset_class == quantlab_core::AssetClass::Equity {
            if let Some((prev_dt, prev_c)) = self.last_rth_close_candidate.get(&evt_sym).copied() {
                if today > prev_dt && prev_c.is_finite() && prev_c > 0.0 {
                    self.prior_rth_close.insert(evt_sym.clone(), prev_c);
                    if !is_daily && self.last_closing_auction_date.get(&evt_sym) != Some(&prev_dt) {
                        self.last_closing_auction_date
                            .insert(evt_sym.clone(), prev_dt);
                        let mut kept = Vec::with_capacity(self.open_orders.len());
                        let old_open = std::mem::take(&mut self.open_orders);
                        for mut ord in old_open {
                            let ord_dt = self.exchange_calendar.session_date(ord.created_ts_ns);
                            if ord.symbol == evt_sym
                                && ord.time_in_force == TimeInForce::Cls
                                && ord_dt <= prev_dt
                            {
                                let rem = (ord.quantity - ord.filled_qty).max(0.0);
                                let lim_ok = match (ord.order_type, ord.side, ord.limit_price) {
                                    (OrderType::Limit, OrderSide::Buy, Some(lim)) => {
                                        prev_c <= lim + 1e-12
                                    }
                                    (OrderType::Limit, OrderSide::Sell, Some(lim)) => {
                                        prev_c >= lim - 1e-12
                                    }
                                    _ => true,
                                };
                                if rem > 1e-12 && lim_ok {
                                    let fill = self.execute_fill_qty(
                                        &mut ord, rem, prev_c, false, ts_ns, portfolio,
                                    );
                                    self.sync_recorded_order(&ord);
                                    self.fills.push(fill.clone());
                                    risk.record_fill();
                                    rollover_executed.push((ord, fill));
                                } else {
                                    ord.status = OrderStatus::Expired;
                                    ord.reject_reason =
                                        Some("Closing auction expired at session rollover".into());
                                    ord.updated_ts_ns = ts_ns;
                                    self.sync_recorded_order(&ord);
                                }
                            } else {
                                kept.push(ord);
                            }
                        }
                        self.open_orders = kept;
                    }
                }
            }
            let evt_low = match event {
                MarketEvent::Bar(b) => b.low,
                MarketEvent::Tick(t) => t.price,
                _ => event.last_price(),
            };
            if self.config.enforce_ssr && evt_low.is_finite() && evt_low > 0.0 {
                if let Some(&prior_c) = self.prior_rth_close.get(&evt_sym) {
                    if prior_c > 0.0 && evt_low <= 0.90 * prior_c + 1e-12 {
                        let until = self.exchange_calendar.next_trading_day(today);
                        self.ssr_active_until_date
                            .entry(evt_sym.clone())
                            .and_modify(|d| {
                                if until > *d {
                                    *d = until;
                                }
                            })
                            .or_insert(until);
                    }
                }
            }
            if is_daily || session_kind == quantlab_core::TradingSessionKind::Regular {
                let c = event.last_price();
                if c.is_finite() && c > 0.0 {
                    self.last_rth_close_candidate
                        .insert(evt_sym.clone(), (today, c));
                }
            }
        }

        let is_opening_print = is_daily
            || (session_kind == quantlab_core::TradingSessionKind::Regular
                && self.last_opening_auction_date.get(&evt_sym) != Some(&today));
        if is_opening_print && !is_daily {
            self.last_opening_auction_date
                .insert(evt_sym.clone(), today);
        }
        let in_lunch = !is_daily && self.exchange_calendar.is_in_lunch_break(ts_ns);
        let bar_reaches_rth_close = matches!(event, MarketEvent::Bar(_))
            && !in_lunch
            && session_kind == quantlab_core::TradingSessionKind::Regular
            && self
                .active_resolution
                .and_then(|r| r.bar_period_secs())
                .is_some_and(|secs| {
                    let bar_end_ns = ts_ns.saturating_add(secs.saturating_mul(1_000_000_000));
                    matches!(
                        self.exchange_calendar.classify_session(bar_end_ns),
                        quantlab_core::TradingSessionKind::PostMarket
                            | quantlab_core::TradingSessionKind::Closed
                    )
                });
        let is_closing_print = is_daily
            || (!in_lunch
                && (matches!(
                    session_kind,
                    quantlab_core::TradingSessionKind::PostMarket
                        | quantlab_core::TradingSessionKind::Closed
                ) || bar_reaches_rth_close)
                && self.last_closing_auction_date.get(&evt_sym) != Some(&today));
        if is_closing_print && !is_daily {
            self.last_closing_auction_date
                .insert(evt_sym.clone(), today);
        }

        if self.open_orders.is_empty() {
            match event {
                MarketEvent::OrderBook(ob) => {
                    self.recent_trades_since_l2.remove(&evt_sym);
                    self.last_books.insert(evt_sym, ob.clone());
                }
                MarketEvent::Bar(bar) => {
                    self.recent_trades_since_l2.remove(&evt_sym);
                    self.last_books.remove(&evt_sym);
                    self.record_bar_stat(&evt_sym, bar.close, bar.volume);
                }
                MarketEvent::Tick(_)
                | MarketEvent::OptionChain(_)
                | MarketEvent::TradingHalt { .. } => {}
            }
            return rollover_executed;
        }

        let prev_book = if matches!(event, MarketEvent::OrderBook(_)) {
            self.last_books.get(&evt_sym).cloned()
        } else {
            None
        };
        let mut working_book = match event {
            MarketEvent::OrderBook(ob) => Some(ob.clone()),
            MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => None,
            _ => None,
        };

        let bar_participation_budget = match (event, &self.config.slippage_model) {
            (
                MarketEvent::Bar(bar),
                quantlab_core::SlippageModel::SquareRootAdv {
                    max_bar_participation_pct: Some(pct),
                    ..
                },
            ) if bar.volume.is_finite() && bar.volume > 0.0 && pct.is_finite() && *pct > 0.0 => {
                let raw_cap = bar.volume * pct.clamp(0.001, 1.0);
                Some(raw_cap)
            }
            _ => None,
        };
        let mut bar_volume_used = 0.0_f64;

        let mut executed = rollover_executed;
        let mut cancelled_oco_groups: Vec<String> = Vec::new();
        let mut bracket_spawns: Vec<(Order, f64, f64)> = Vec::new();
        let mut remaining = Vec::with_capacity(self.open_orders.len());
        let mut open = std::mem::take(&mut self.open_orders);

        // On Bar events, evaluate protective Stop / TrailingStop / StopLimit orders BEFORE
        // Limit (Take-Profit) orders so if a single bar touches both OCO TP and SL, the
        // pessimistic Stop-Loss-First rule deterministically triggers instead of optimistic TP!
        if matches!(event, MarketEvent::Bar(_)) {
            open.sort_by_key(|o| match o.order_type {
                OrderType::Market => 0u8,
                OrderType::Stop | OrderType::TrailingStop | OrderType::StopLimit => 1u8,
                OrderType::Limit => 2u8,
            });
        }

        // Daily limit-up / limit-down lock detection for China A-Shares & capped markets.
        let (limit_up_locked, limit_down_locked) =
            if let Some(lim_pct) = sym_props.daily_price_limit_pct {
                if let Some(&prior_c) = self.prior_rth_close.get(&evt_sym) {
                    if prior_c > 0.0 && lim_pct > 0.0 {
                        let upper = (prior_c * (1.0 + lim_pct) * 100.0).round() / 100.0;
                        let lower = (prior_c * (1.0 - lim_pct) * 100.0).round() / 100.0;
                        let mkt_px = event.last_price();
                        let (no_ask, no_bid) = match event {
                            MarketEvent::Tick(t) => (t.ask <= 0.0, t.bid <= 0.0),
                            MarketEvent::OrderBook(ob) => (ob.asks.is_empty(), ob.bids.is_empty()),
                            MarketEvent::Bar(b) => (
                                (b.high - b.low).abs() < 1e-6 && mkt_px >= upper - 1e-6,
                                (b.high - b.low).abs() < 1e-6 && mkt_px <= lower + 1e-6,
                            ),
                            _ => (false, false),
                        };
                        (
                            mkt_px >= upper - 1e-6 && no_ask,
                            mkt_px <= lower + 1e-6 && no_bid,
                        )
                    } else {
                        (false, false)
                    }
                } else {
                    (false, false)
                }
            } else {
                (false, false)
            };

        for mut ord in open {
            // Complete in-flight cancels whose wire latency has elapsed before matching.
            if let Some(cancel_ts) = ord.pending_cancel_ts_ns {
                if ts_ns >= cancel_ts {
                    ord.status = OrderStatus::Cancelled;
                    ord.updated_ts_ns = cancel_ts;
                    self.sync_recorded_order(&ord);
                    continue;
                }
            }

            if let Some(ref gid) = ord.oco_group {
                if cancelled_oco_groups.contains(gid) {
                    ord.status = OrderStatus::Cancelled;
                    ord.updated_ts_ns = ts_ns;
                    self.sync_recorded_order(&ord);
                    continue;
                }
            }
            let opt_quote = match event {
                MarketEvent::OptionChain(ch) => ch
                    .contracts
                    .iter()
                    .find(|c| c.symbol.eq_ignore_ascii_case(&ord.symbol)),
                _ => None,
            };
            if (ord.symbol != evt_sym && opt_quote.is_none()) || ts_ns < ord.effective_ts_ns {
                remaining.push(ord);
                continue;
            }
            if self.halted_symbols.contains_key(&ord.symbol) || in_lunch {
                remaining.push(ord);
                continue;
            }
            if (ord.side == OrderSide::Buy && limit_up_locked)
                || (ord.side == OrderSide::Sell && limit_down_locked)
            {
                remaining.push(ord);
                continue;
            }

            let rem_qty = (ord.quantity - ord.filled_qty).max(0.0);
            if rem_qty <= 1e-12 {
                continue;
            }

            let outcome = if matches!(ord.time_in_force, TimeInForce::Opg | TimeInForce::Cls) {
                let is_opg = ord.time_in_force == TimeInForce::Opg;
                let triggered = if is_opg {
                    is_opening_print
                } else {
                    is_closing_print
                };
                if !triggered {
                    MatchOutcome::Resting
                } else {
                    let auction_px = match event {
                        MarketEvent::Bar(bar) => {
                            if is_opg {
                                bar.open
                            } else {
                                bar.close
                            }
                        }
                        MarketEvent::Tick(t) => t.price,
                        _ => event.last_price(),
                    };
                    let lim_ok = match (ord.order_type, ord.side, ord.limit_price) {
                        (OrderType::Limit, OrderSide::Buy, Some(lim)) => auction_px <= lim + 1e-12,
                        (OrderType::Limit, OrderSide::Sell, Some(lim)) => auction_px >= lim - 1e-12,
                        _ => true,
                    };
                    if auction_px > 0.0 && lim_ok {
                        MatchOutcome::Fill {
                            price: auction_px,
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        }
                    } else {
                        MatchOutcome::ExpireOrReject {
                            status: OrderStatus::Expired,
                            reason: Some(format!(
                                "{} auction print {:.4} did not satisfy order limit",
                                if is_opg { "Opening" } else { "Closing" },
                                auction_px
                            )),
                        }
                    }
                }
            } else if !is_daily
                && self.config.allow_extended_hours
                && matches!(
                    session_kind,
                    quantlab_core::TradingSessionKind::PreMarket
                        | quantlab_core::TradingSessionKind::PostMarket
                )
                && !ord.extended_hours
            {
                // Hold RTH-only orders inactive during PreMarket/PostMarket sessions.
                MatchOutcome::Resting
            } else {
                match event {
                    MarketEvent::Bar(bar) => check_and_ratchet_bar(&mut ord, bar, rem_qty),
                    MarketEvent::Tick(tick) => {
                        if self.last_books.contains_key(&evt_sym)
                            && self.config.strict_trade_queue_depletion
                            && ord.order_type == OrderType::Limit
                            && ord.queue_ahead_qty >= 0.0
                        {
                            // Trade volume is buffered in `recent_trades_since_l2` and reconciled on L2 snapshots.
                            MatchOutcome::Resting
                        } else {
                            check_and_ratchet_tick(
                                &mut ord,
                                tick,
                                rem_qty,
                                self.config.queue_position_model,
                            )
                        }
                    }
                    MarketEvent::OptionChain(_) => {
                        if let Some(cq) = opt_quote {
                            let mid = cq.mid();
                            let synth_tick = quantlab_core::Tick {
                                symbol: ord.symbol.clone(),
                                ts_ns,
                                price: mid,
                                size: cq.volume.max(100.0),
                                bid: if cq.bid > 0.0 { cq.bid } else { mid },
                                ask: if cq.ask > 0.0 { cq.ask } else { mid },
                                bid_size: cq.bid_size.max(10.0),
                                ask_size: cq.ask_size.max(10.0),
                            };
                            check_and_ratchet_tick(&mut ord, &synth_tick, rem_qty, false)
                        } else {
                            MatchOutcome::Resting
                        }
                    }
                    MarketEvent::TradingHalt { .. } => MatchOutcome::Resting,
                    MarketEvent::OrderBook(_) => {
                        if let Some(ref mut wb) = working_book {
                            let ref_px = wb
                                .bids
                                .first()
                                .map(|l| l.price)
                                .or_else(|| wb.asks.first().map(|l| l.price))
                                .or(ord.limit_price)
                                .unwrap_or(0.0);
                            let eff_tick = sym_props.effective_tick_size(ref_px);
                            let (obs_vol, has_trade_through) = match (
                                ord.limit_price,
                                self.recent_trades_since_l2.get(&ord.symbol.to_uppercase()),
                            ) {
                                (Some(lim), Some(prints)) => {
                                    let tol = eff_tick.max(1e-6) * 0.49;
                                    let mut sum = 0.0;
                                    let mut through = false;
                                    for &(px, sz) in prints {
                                        match ord.side {
                                            OrderSide::Buy => {
                                                if px <= lim + 1e-9 {
                                                    sum += sz;
                                                }
                                                if px < lim - tol {
                                                    through = true;
                                                }
                                            }
                                            OrderSide::Sell => {
                                                if px >= lim - 1e-9 {
                                                    sum += sz;
                                                }
                                                if px > lim + tol {
                                                    through = true;
                                                }
                                            }
                                        }
                                    }
                                    (sum, through)
                                }
                                _ => (0.0, false),
                            };
                            check_and_ratchet_orderbook(
                                &mut ord,
                                wb,
                                prev_book.as_ref(),
                                rem_qty,
                                self.config.queue_position_model,
                                self.config.strict_trade_queue_depletion,
                                self.config.cancel_queue_position_ratio,
                                obs_vol,
                                has_trade_through,
                                sym_props.effective_lot_size(),
                                eff_tick,
                            )
                        } else {
                            MatchOutcome::Resting
                        }
                    }
                }
            };

            match outcome {
                MatchOutcome::Fill {
                    price,
                    qty,
                    is_maker,
                    l2_impact_per_unit,
                } => {
                    let eff_price = if is_maker && self.config.maker_adverse_selection_bps > 0.0 {
                        let adv = self.config.maker_adverse_selection_bps * 1e-4;
                        match ord.side {
                            OrderSide::Buy => price * (1.0 + adv),
                            OrderSide::Sell => price * (1.0 - adv),
                        }
                    } else {
                        price
                    };
                    let eff_qty = if let Some(budget) = bar_participation_budget {
                        let avail = (budget - bar_volume_used).max(0.0);
                        let capped = sym_props.quantize_qty_toward_zero(qty.min(avail));
                        if capped <= 1e-12 {
                            if matches!(ord.time_in_force, TimeInForce::Ioc | TimeInForce::Fok) {
                                ord.status = OrderStatus::Expired;
                                ord.updated_ts_ns = ts_ns;
                                self.sync_recorded_order(&ord);
                            } else {
                                remaining.push(ord);
                            }
                            continue;
                        }
                        bar_volume_used += capped;
                        capped
                    } else {
                        qty
                    };
                    let fill = self.execute_fill_qty_with_impact(
                        &mut ord,
                        eff_qty,
                        eff_price,
                        is_maker,
                        l2_impact_per_unit,
                        ts_ns,
                        portfolio,
                    );
                    let fully_filled = ord.status == OrderStatus::Filled;
                    if fully_filled {
                        if let Some(ref gid) = ord.oco_group {
                            cancelled_oco_groups.push(gid.clone());
                        }
                    } else if matches!(ord.time_in_force, TimeInForce::Ioc) {
                        ord.status = OrderStatus::Cancelled;
                    }
                    if ord.take_profit.is_some() || ord.stop_loss.is_some() {
                        bracket_spawns.push((ord.clone(), fill.quantity, fill.price));
                    }
                    self.sync_recorded_order(&ord);
                    self.fills.push(fill.clone());
                    risk.record_fill();
                    executed.push((ord.clone(), fill));
                    if ord.status.is_open() {
                        remaining.push(ord);
                    }
                }
                MatchOutcome::ExpireOrReject { status, reason } => {
                    ord.status = status;
                    ord.reject_reason = reason;
                    ord.updated_ts_ns = ts_ns;
                    self.sync_recorded_order(&ord);
                }
                MatchOutcome::Resting => {
                    if matches!(ord.time_in_force, TimeInForce::Ioc | TimeInForce::Fok) {
                        ord.status = OrderStatus::Expired;
                        ord.updated_ts_ns = ts_ns;
                        self.sync_recorded_order(&ord);
                    } else {
                        if let Some(&idx) = self.order_idx_by_id.get(&ord.id) {
                            self.all_orders[idx].order_type = ord.order_type;
                            self.all_orders[idx].stop_price = ord.stop_price;
                            self.all_orders[idx].queue_ahead_qty = ord.queue_ahead_qty;
                        }
                        remaining.push(ord);
                    }
                }
            }
        }

        if let Some(wb) = working_book {
            self.recent_trades_since_l2.remove(&evt_sym);
            self.last_books.insert(evt_sym, wb);
        } else if let MarketEvent::Bar(bar) = event {
            self.recent_trades_since_l2.remove(&evt_sym);
            self.last_books.remove(&evt_sym);
            self.record_bar_stat(&evt_sym, bar.close, bar.volume);
        }

        if !cancelled_oco_groups.is_empty() {
            let mut oco_cancelled = Vec::new();
            remaining.retain(|ord| {
                if let Some(ref gid) = ord.oco_group {
                    if cancelled_oco_groups.contains(gid) {
                        oco_cancelled.push(ord.id.clone());
                        return false;
                    }
                }
                true
            });
            for cid in oco_cancelled {
                // Automatic exchange-side OCO sibling expiration on fill must NOT inflate
                // the strategy's explicit cancel-to-fill ratio.
                self.cancel_recorded_by_id(&cid, ts_ns);
            }
        }

        self.open_orders = remaining;

        // Spawn persistent Bracket TP/SL children for any resting/delayed parent orders that filled.
        for (parent, filled_qty, fill_px) in bracket_spawns {
            self.spawn_bracket_children(&parent, filled_qty, fill_px, ts_ns, risk, portfolio);
        }

        executed
    }

    pub(super) fn record_bar_stat(&mut self, sym: &str, close: f64, volume: f64) {
        if !close.is_finite() || close <= 0.0 || !volume.is_finite() || volume < 0.0 {
            return;
        }
        let dq = self
            .bar_stats
            .entry(sym.to_uppercase())
            .or_insert_with(|| std::collections::VecDeque::with_capacity(64));
        dq.push_back((close, volume));
        while dq.len() > 256 {
            dq.pop_front();
        }
    }
}

pub(crate) fn check_and_ratchet_bar(ord: &mut Order, bar: &Bar, rem_qty: f64) -> MatchOutcome {
    match ord.order_type {
        OrderType::Limit => {
            let Some(lim) = ord.limit_price else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if bar.low <= lim => MatchOutcome::Fill {
                    price: lim.min(bar.open),
                    qty: rem_qty,
                    is_maker: bar.open > lim,
                    l2_impact_per_unit: None,
                },
                OrderSide::Sell if bar.high >= lim => MatchOutcome::Fill {
                    price: lim.max(bar.open),
                    qty: rem_qty,
                    is_maker: bar.open < lim,
                    l2_impact_per_unit: None,
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::Stop => {
            let Some(stp) = ord.stop_price else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if bar.high >= stp => MatchOutcome::Fill {
                    price: stp.max(bar.open),
                    qty: rem_qty,
                    is_maker: false,
                    l2_impact_per_unit: None,
                },
                OrderSide::Sell if bar.low <= stp => MatchOutcome::Fill {
                    price: stp.min(bar.open),
                    qty: rem_qty,
                    is_maker: false,
                    l2_impact_per_unit: None,
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::StopLimit => {
            // Causal intrabar OHLC path:
            // - Bullish bar (close >= open): Open -> Low -> High -> Close
            // - Bearish bar (close < open):  Open -> High -> Low -> Close
            // Once the stop price is triggered, the order converts to a resting Limit order
            // so it can only fill on price excursions AFTER the stop trigger!
            let (Some(stp), Some(lim)) = (ord.stop_price, ord.limit_price) else {
                return MatchOutcome::Resting;
            };
            let bullish = bar.close >= bar.open;
            match ord.side {
                OrderSide::Buy => {
                    if bar.high < stp {
                        return MatchOutcome::Resting;
                    }
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let trigger_px = stp.max(bar.open);
                    if trigger_px <= lim + 1e-12 {
                        return MatchOutcome::Fill {
                            price: trigger_px.min(lim),
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        };
                    }
                    let post_trigger_low = if bullish { bar.close } else { bar.low };
                    if post_trigger_low <= lim + 1e-12 {
                        MatchOutcome::Fill {
                            price: lim,
                            qty: rem_qty,
                            is_maker: true,
                            l2_impact_per_unit: None,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
                OrderSide::Sell => {
                    if bar.low > stp {
                        return MatchOutcome::Resting;
                    }
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let trigger_px = stp.min(bar.open);
                    if trigger_px >= lim - 1e-12 {
                        return MatchOutcome::Fill {
                            price: trigger_px.max(lim),
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        };
                    }
                    let post_trigger_high = if bullish { bar.high } else { bar.close };
                    if post_trigger_high >= lim - 1e-12 {
                        MatchOutcome::Fill {
                            price: lim,
                            qty: rem_qty,
                            is_maker: true,
                            l2_impact_per_unit: None,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(bar.open);
            match ord.side {
                OrderSide::Sell => {
                    if bar.low <= cur_stop {
                        return MatchOutcome::Fill {
                            price: cur_stop.min(bar.open),
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| bar.high * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = bar.high - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
                OrderSide::Buy => {
                    if bar.high >= cur_stop {
                        return MatchOutcome::Fill {
                            price: cur_stop.max(bar.open),
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| bar.low * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = bar.low + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
            }
        }
        OrderType::Market => MatchOutcome::Fill {
            price: bar.open,
            qty: rem_qty,
            is_maker: false,
            l2_impact_per_unit: None,
        },
    }
}

pub(crate) fn check_and_ratchet_tick(
    ord: &mut Order,
    tick: &Tick,
    rem_qty: f64,
    queue_model: bool,
) -> MatchOutcome {
    match ord.order_type {
        OrderType::Market => {
            let px = match ord.side {
                OrderSide::Buy if tick.ask > 0.0 => tick.ask,
                OrderSide::Sell if tick.bid > 0.0 => tick.bid,
                _ => tick.price,
            };
            MatchOutcome::Fill {
                price: px,
                qty: rem_qty,
                is_maker: false,
                l2_impact_per_unit: None,
            }
        }
        OrderType::Limit => {
            let Some(lim) = ord.limit_price else {
                return MatchOutcome::Resting;
            };

            // First time reaching book after simulated_latency_us: check Post-Only or initialize FIFO queue
            if ord.queue_ahead_qty < 0.0 {
                let crosses = match ord.side {
                    OrderSide::Buy => tick.ask > 0.0 && lim >= tick.ask - 1e-12,
                    OrderSide::Sell => tick.bid > 0.0 && lim <= tick.bid + 1e-12,
                };
                if crosses {
                    if ord.post_only {
                        return MatchOutcome::ExpireOrReject {
                            status: OrderStatus::Cancelled,
                            reason: Some(
                                "Post-Only order cancelled on arrival: quote crossed".into(),
                            ),
                        };
                    }
                    let taker_px = match ord.side {
                        OrderSide::Buy => tick.ask.min(lim),
                        OrderSide::Sell => tick.bid.max(lim),
                    };
                    ord.queue_ahead_qty = 0.0;
                    return MatchOutcome::Fill {
                        price: taker_px,
                        qty: rem_qty,
                        is_maker: false,
                        l2_impact_per_unit: None,
                    };
                }
                ord.queue_ahead_qty = if queue_model {
                    match ord.side {
                        OrderSide::Buy => {
                            if tick.bid > 0.0 && ((lim - tick.bid).abs() / tick.bid) <= 0.0003 {
                                tick.bid_size.max(0.0)
                            } else if lim > tick.bid {
                                0.0 // Price-improved inside the spread -> front of queue!
                            } else {
                                (tick.bid_size * 0.5).max(0.0)
                            }
                        }
                        OrderSide::Sell => {
                            if tick.ask > 0.0 && ((lim - tick.ask).abs() / tick.ask) <= 0.0003 {
                                tick.ask_size.max(0.0)
                            } else if lim < tick.ask {
                                0.0 // Price-improved inside the spread -> front of queue!
                            } else {
                                (tick.ask_size * 0.5).max(0.0)
                            }
                        }
                    }
                } else {
                    0.0
                };
            }

            // 1. Price Trade-Through (opposing quote crossed strictly past or onto our passive limit)
            let trade_through = match ord.side {
                OrderSide::Buy => tick.ask > 0.0 && tick.ask <= lim - 1e-12,
                OrderSide::Sell => tick.bid > 0.0 && tick.bid >= lim + 1e-12,
            };
            if trade_through {
                ord.queue_ahead_qty = 0.0;
                return MatchOutcome::Fill {
                    price: lim,
                    qty: rem_qty,
                    is_maker: true,
                    l2_impact_per_unit: None,
                };
            }

            // 2. Trade-At-Touch (aggressor trade printed at or through our limit price)
            let touched = match ord.side {
                OrderSide::Buy => {
                    (tick.price > 0.0 && tick.price <= lim + 1e-12)
                        || (tick.ask > 0.0 && tick.ask <= lim + 1e-12)
                }
                OrderSide::Sell => {
                    (tick.price > 0.0 && tick.price >= lim - 1e-12)
                        || (tick.bid > 0.0 && tick.bid >= lim - 1e-12)
                }
            };

            if touched {
                if !queue_model {
                    return MatchOutcome::Fill {
                        price: lim,
                        qty: rem_qty,
                        is_maker: true,
                        l2_impact_per_unit: None,
                    };
                }
                let vol = tick.size.max(0.0);
                if vol <= 0.0 {
                    return MatchOutcome::Resting;
                }
                if vol <= ord.queue_ahead_qty {
                    ord.queue_ahead_qty -= vol;
                    return MatchOutcome::Resting;
                }
                let avail = vol - ord.queue_ahead_qty;
                ord.queue_ahead_qty = 0.0;
                let fill_q = avail.min(rem_qty);
                if matches!(ord.time_in_force, TimeInForce::Fok) && fill_q + 1e-9 < rem_qty {
                    return MatchOutcome::ExpireOrReject {
                        status: OrderStatus::Expired,
                        reason: Some("FOK insufficient liquidity".into()),
                    };
                }
                if fill_q > 1e-12 {
                    return MatchOutcome::Fill {
                        price: lim,
                        qty: fill_q,
                        is_maker: true,
                        l2_impact_per_unit: None,
                    };
                }
            }

            MatchOutcome::Resting
        }
        OrderType::Stop => {
            let Some(stp) = ord.stop_price else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if tick.price >= stp => MatchOutcome::Fill {
                    price: if tick.ask > 0.0 { tick.ask } else { tick.price },
                    qty: rem_qty,
                    is_maker: false,
                    l2_impact_per_unit: None,
                },
                OrderSide::Sell if tick.price <= stp => MatchOutcome::Fill {
                    price: if tick.bid > 0.0 { tick.bid } else { tick.price },
                    qty: rem_qty,
                    is_maker: false,
                    l2_impact_per_unit: None,
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::StopLimit => {
            let (Some(stp), Some(lim)) = (ord.stop_price, ord.limit_price) else {
                return MatchOutcome::Resting;
            };
            match ord.side {
                OrderSide::Buy if tick.price >= stp => {
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let ask = if tick.ask > 0.0 { tick.ask } else { tick.price };
                    if ask <= lim + 1e-12 {
                        MatchOutcome::Fill {
                            price: ask,
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
                OrderSide::Sell if tick.price <= stp => {
                    ord.order_type = OrderType::Limit;
                    ord.stop_price = None;
                    let bid = if tick.bid > 0.0 { tick.bid } else { tick.price };
                    if bid >= lim - 1e-12 {
                        MatchOutcome::Fill {
                            price: bid,
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        }
                    } else {
                        MatchOutcome::Resting
                    }
                }
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(tick.price);
            match ord.side {
                OrderSide::Sell => {
                    if tick.bid <= cur_stop {
                        return MatchOutcome::Fill {
                            price: tick.bid,
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| tick.bid * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = tick.bid - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
                OrderSide::Buy => {
                    if tick.ask >= cur_stop {
                        return MatchOutcome::Fill {
                            price: tick.ask,
                            qty: rem_qty,
                            is_maker: false,
                            l2_impact_per_unit: None,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| tick.ask * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = tick.ask + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
            }
        }
    }
}
