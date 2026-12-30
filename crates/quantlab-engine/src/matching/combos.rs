use super::*;

impl MatchingEngine {
    pub fn update_option_chain(&mut self, chain: &quantlab_core::OptionChainSnapshot) {
        for c in &chain.contracts {
            let sym = c.symbol.to_uppercase();
            let mid = c.mid();
            let quote = (c.bid, c.ask, mid);
            self.last_option_quotes.insert(sym.clone(), quote);
            if let Some(spec) = quantlab_core::parse_option_symbol(&sym) {
                self.last_option_quotes
                    .insert(spec.format_occ_symbol(), quote);
                self.last_option_quotes
                    .insert(spec.format_compact_symbol(), quote);
                if c.mark_iv.is_finite() && c.mark_iv > 1e-4 {
                    self.last_option_vols.insert(sym.clone(), c.mark_iv);
                    self.last_option_vols
                        .insert(spec.format_occ_symbol(), c.mark_iv);
                    self.last_option_vols
                        .insert(spec.format_compact_symbol(), c.mark_iv);
                }
            } else if c.mark_iv.is_finite() && c.mark_iv > 1e-4 {
                self.last_option_vols.insert(sym, c.mark_iv);
            }
        }
    }

    /// Directly injects an executable `(bid, ask, last)` quote for an option or underlying symbol.
    pub fn set_option_quote(&mut self, symbol: &str, bid: f64, ask: f64, last: f64) {
        let sym = symbol.trim().to_uppercase();
        let q = (bid, ask, last);
        self.last_option_quotes.insert(sym.clone(), q);
        if let Some(spec) = quantlab_core::parse_option_symbol(&sym) {
            self.last_option_quotes.insert(spec.format_occ_symbol(), q);
            self.last_option_quotes
                .insert(spec.format_compact_symbol(), q);
        }
    }

    fn resolve_leg_bid_ask(
        &self,
        symbol: &str,
        last_prices: &HashMap<String, f64>,
    ) -> Option<(f64, f64)> {
        let sym = symbol.trim().to_uppercase();
        if let Some(&(b, a, last)) = self.last_option_quotes.get(&sym).or_else(|| {
            quantlab_core::parse_option_symbol(&sym).and_then(|s| {
                self.last_option_quotes
                    .get(&s.format_compact_symbol())
                    .or_else(|| self.last_option_quotes.get(&s.format_occ_symbol()))
            })
        }) {
            if b > 0.0 && a > 0.0 {
                return Some((b, a));
            }
            if last > 0.0 {
                let half = last * (self.config.spread_bps / 10_000.0) * 0.5;
                return Some(((last - half).max(1e-6), last + half));
            }
        }
        if let Some(ob) = self.last_books.get(&sym) {
            let b = ob.bids.first().map(|l| l.price).unwrap_or(0.0);
            let a = ob.asks.first().map(|l| l.price).unwrap_or(0.0);
            if b > 0.0 && a > 0.0 {
                return Some((b, a));
            }
        }
        if let Some(&px) = last_prices.get(&sym) {
            if px.is_finite() && px > 0.0 {
                let half = px * (self.config.spread_bps / 10_000.0) * 0.5;
                return Some(((px - half).max(1e-6), px + half));
            }
        }
        None
    }

    /// Executes a 2-to-4-leg option / equity+option combo order atomically.
    /// Zero single-leg orphan fills are ever produced when any leg lacks a quote, fails risk checks,
    /// or when the combined executable net debit/credit violates `net_limit_price`.
    pub fn submit_combo(
        &mut self,
        combo: &quantlab_core::ComboOrderRequest,
        ts_ns: TimestampNs,
        last_prices: &HashMap<String, f64>,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) -> (Vec<Order>, Vec<Fill>, Option<String>) {
        let combo_id = combo
            .combo_id
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("cmb-{}", &Uuid::new_v4().to_string()[..8]));
        if combo.legs.len() < 2 || combo.legs.len() > 4 {
            return (
                Vec::new(),
                Vec::new(),
                Some(format!(
                    "Combo {combo_id} rejected: requires 2 to 4 legs (got {})",
                    combo.legs.len()
                )),
            );
        }
        if !combo.quantity.is_finite() || combo.quantity <= 0.0 {
            return (
                Vec::new(),
                Vec::new(),
                Some(format!(
                    "Combo {combo_id} rejected: quantity must be positive"
                )),
            );
        }
        for leg in &combo.legs {
            if leg.ratio == 0 {
                return (
                    Vec::new(),
                    Vec::new(),
                    Some(format!(
                        "Combo {combo_id} rejected: leg {} ratio must be >= 1",
                        leg.symbol
                    )),
                );
            }
        }

        // Resolve executable bid/ask for every leg up front (all-or-nothing!).
        let mut leg_exec: Vec<(String, OrderSide, f64, f64, quantlab_core::ClusterLegInput)> =
            Vec::with_capacity(combo.legs.len());
        let mut net_exec_price = 0.0_f64;
        for leg in &combo.legs {
            let sym = leg.symbol.trim().to_uppercase();
            let Some((bid, ask)) = self.resolve_leg_bid_ask(&sym, last_prices) else {
                return (
                    Vec::new(),
                    Vec::new(),
                    Some(format!(
                        "Combo {combo_id} rejected: missing executable quote for leg {sym}"
                    )),
                );
            };
            let fill_px = match leg.side {
                OrderSide::Buy => ask,
                OrderSide::Sell => bid,
            };
            let signed_ratio = match leg.side {
                OrderSide::Buy => leg.ratio as f64,
                OrderSide::Sell => -(leg.ratio as f64),
            };
            net_exec_price += signed_ratio * fill_px;
            let qty = combo.quantity * (leg.ratio as f64);
            let props = self.symbols.resolve(&sym);
            let opt_spec = quantlab_core::parse_option_symbol(&sym);
            let spot_price = opt_spec
                .as_ref()
                .and_then(|s| last_prices.get(&s.underlying).copied())
                .or_else(|| last_prices.get(&combo.underlying.to_uppercase()).copied())
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(fill_px);
            let iv = self
                .last_option_vols
                .get(&sym)
                .copied()
                .or_else(|| {
                    opt_spec.as_ref().and_then(|s| {
                        self.last_option_vols
                            .get(&s.format_compact_symbol())
                            .or_else(|| self.last_option_vols.get(&s.format_occ_symbol()))
                            .copied()
                    })
                })
                .unwrap_or(0.30);
            let cluster_in = quantlab_core::ClusterLegInput {
                symbol: sym.clone(),
                quantity: signed_ratio * combo.quantity,
                mark_price: fill_px,
                spot_price,
                implied_vol: iv,
                contract_multiplier: opt_spec
                    .as_ref()
                    .map(|s| s.multiplier)
                    .unwrap_or(props.contract_multiplier),
                fx_rate_to_base: props.fx_rate_to_base,
                option_spec: opt_spec,
            };
            leg_exec.push((sym, leg.side, qty, fill_px, cluster_in));
        }

        // Enforce signed net limit price (positive = max debit, negative = min credit).
        if let Some(lim) = combo.net_limit_price {
            if net_exec_price > lim + 1e-9 {
                let reason = format!(
                    "Combo {combo_id} uncrossed: net executable price {net_exec_price:+.4} worse than limit {lim:+.4} (zero legs filled)"
                );
                let mut cancelled_orders = Vec::with_capacity(leg_exec.len());
                for (i, (sym, side, qty, fill_px, _)) in leg_exec.into_iter().enumerate() {
                    let id = Uuid::new_v4().to_string();
                    let ord = Order {
                        id: id.clone(),
                        client_order_id: format!("CMB-{}-{}", combo_id, i + 1),
                        symbol: sym,
                        side,
                        order_type: OrderType::Limit,
                        quantity: qty,
                        filled_qty: 0.0,
                        avg_fill_price: 0.0,
                        limit_price: Some(fill_px),
                        stop_price: None,
                        trailing_amount: None,
                        trailing_pct: None,
                        take_profit: None,
                        stop_loss: None,
                        oco_group: Some(combo_id.clone()),
                        time_in_force: TimeInForce::Ioc,
                        post_only: false,
                        queue_ahead_qty: 0.0,
                        effective_ts_ns: ts_ns,
                        pending_cancel_ts_ns: None,
                        parent_algo_id: None,
                        extended_hours: false,
                        status: OrderStatus::Cancelled,
                        fee: 0.0,
                        slippage: 0.0,
                        created_ts_ns: ts_ns,
                        updated_ts_ns: ts_ns,
                        reject_reason: Some(reason.clone()),
                        tag: if combo.tag.is_empty() {
                            format!("combo:{combo_id}:leg{}", i + 1)
                        } else {
                            combo.tag.clone()
                        },
                    };
                    self.record_order(ord.clone());
                    cancelled_orders.push(ord);
                }
                return (cancelled_orders, Vec::new(), Some(reason));
            }
        }

        // Pre-flight atomic combo RiskGate (kill switch, daily loss, Greeks caps, rate limit).
        let snap = portfolio.snapshot(ts_ns);
        let leg_cluster_inputs: Vec<quantlab_core::ClusterLegInput> =
            leg_exec.iter().map(|(_, _, _, _, c)| c.clone()).collect();
        let dec = risk.check_combo_order(&leg_cluster_inputs, &snap, &combo.tag, ts_ns);
        if !dec.approved {
            let reason = dec
                .reason
                .unwrap_or_else(|| "Combo order rejected by RiskGate".into());
            let mut rejected_orders = Vec::with_capacity(leg_exec.len());
            for (i, (sym, side, qty, fill_px, _)) in leg_exec.into_iter().enumerate() {
                let id = Uuid::new_v4().to_string();
                let ord = Order {
                    id,
                    client_order_id: format!("CMB-{}-{}", combo_id, i + 1),
                    symbol: sym,
                    side,
                    order_type: OrderType::Limit,
                    quantity: qty,
                    filled_qty: 0.0,
                    avg_fill_price: 0.0,
                    limit_price: Some(fill_px),
                    stop_price: None,
                    trailing_amount: None,
                    trailing_pct: None,
                    take_profit: None,
                    stop_loss: None,
                    oco_group: Some(combo_id.clone()),
                    time_in_force: TimeInForce::Ioc,
                    post_only: false,
                    queue_ahead_qty: 0.0,
                    effective_ts_ns: ts_ns,
                    pending_cancel_ts_ns: None,
                    parent_algo_id: None,
                    extended_hours: false,
                    status: OrderStatus::RiskRejected,
                    fee: 0.0,
                    slippage: 0.0,
                    created_ts_ns: ts_ns,
                    updated_ts_ns: ts_ns,
                    reject_reason: Some(reason.clone()),
                    tag: if combo.tag.is_empty() {
                        format!("combo:{combo_id}:leg{}", i + 1)
                    } else {
                        combo.tag.clone()
                    },
                };
                self.record_order(ord.clone());
                rejected_orders.push(ord);
            }
            return (rejected_orders, Vec::new(), Some(reason));
        }

        // Execute every leg atomically now that all preconditions succeeded.
        let mut out_orders = Vec::with_capacity(leg_exec.len());
        let mut out_fills = Vec::with_capacity(leg_exec.len());
        for (i, (sym, side, qty, fill_px, c_in)) in leg_exec.into_iter().enumerate() {
            if c_in.option_spec.is_some() {
                portfolio.set_option_iv(&sym, c_in.implied_vol);
                portfolio.set_spot_price(&combo.underlying, c_in.spot_price);
            }
            let id = Uuid::new_v4().to_string();
            let mut order = Order {
                id,
                client_order_id: format!("CMB-{}-{}", combo_id, i + 1),
                symbol: sym,
                side,
                order_type: if combo.net_limit_price.is_some() {
                    OrderType::Limit
                } else {
                    OrderType::Market
                },
                quantity: qty,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
                limit_price: combo.net_limit_price.map(|_| fill_px),
                stop_price: None,
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: Some(combo_id.clone()),
                time_in_force: TimeInForce::Ioc,
                post_only: false,
                queue_ahead_qty: 0.0,
                effective_ts_ns: ts_ns,
                pending_cancel_ts_ns: None,
                parent_algo_id: None,
                extended_hours: false,
                status: OrderStatus::Accepted,
                fee: 0.0,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: None,
                tag: if combo.tag.is_empty() {
                    format!("combo:{combo_id}:leg{}", i + 1)
                } else {
                    combo.tag.clone()
                },
            };
            let fill = self.execute_fill_qty(&mut order, qty, fill_px, false, ts_ns, portfolio);
            self.record_order(order.clone());
            self.fills.push(fill.clone());
            risk.record_fill();
            out_orders.push(order);
            out_fills.push(fill);
        }

        (out_orders, out_fills, None)
    }
}
