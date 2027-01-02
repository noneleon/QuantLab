use quantlab_core::{
    OrderRequest, OrderSide, OrderType, StrategyAction, StrategyActionKind, TimeInForce,
};
use rhai::{Array, Dynamic, ImmutableString};

use crate::rhai_ctx_state::ScriptContext;

impl ScriptContext {
    pub(crate) fn market_order(&mut self, symbol: ImmutableString, qty: f64) {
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

    pub(crate) fn market_on_open(&mut self, symbol: ImmutableString, qty: f64) {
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

    pub(crate) fn market_on_close(&mut self, symbol: ImmutableString, qty: f64) {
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

    pub(crate) fn limit_on_open(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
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

    pub(crate) fn limit_on_close(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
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

    pub(crate) fn extended_hours_limit(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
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
            OrderRequest::simple(symbol.to_uppercase(), side, OrderType::Limit, qty.abs());
        req.limit_price = Some(limit_price);
        req.extended_hours = true;
        req.tag = "eth-limit".into();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    pub(crate) fn market_order_on(
        &mut self,
        venue: ImmutableString,
        symbol: ImmutableString,
        qty: f64,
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
        let v = venue.trim().to_lowercase();
        if !v.is_empty() {
            req.venue = Some(v);
        }
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::SubmitOrder { request: req },
        });
    }

    pub(crate) fn buy_on(&mut self, venue: ImmutableString, symbol: ImmutableString, qty: f64) {
        self.market_order_on(venue, symbol, qty.abs());
    }

    pub(crate) fn sell_on(&mut self, venue: ImmutableString, symbol: ImmutableString, qty: f64) {
        self.market_order_on(venue, symbol, -qty.abs());
    }

    pub(crate) fn limit_order(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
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

    pub(crate) fn post_only_limit(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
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

    pub(crate) fn ioc_limit(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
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

    pub(crate) fn fok_limit(&mut self, symbol: ImmutableString, qty: f64, limit_price: f64) {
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

    pub(crate) fn modify_order(&mut self, order_id: ImmutableString, qty: f64, limit_price: f64) {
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

    pub(crate) fn amend_order(&mut self, order_id: ImmutableString, new_price: f64, new_qty: f64) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::AmendOrder {
                order_id: order_id.to_string(),
                new_limit_price: (new_price.is_finite() && new_price > 0.0).then_some(new_price),
                new_quantity: (new_qty.is_finite() && new_qty > 0.0).then_some(new_qty),
            },
        });
    }

    pub(crate) fn smart_buy(&mut self, symbol: ImmutableString, qty: f64) {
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

    pub(crate) fn smart_sell(&mut self, symbol: ImmutableString, qty: f64) {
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

    pub(crate) fn smart_limit_order(
        &mut self,
        symbol: ImmutableString,
        qty: f64,
        limit_price: f64,
    ) {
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

    pub(crate) fn quote_two_sided(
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

    pub(crate) fn twap_order(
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

    pub(crate) fn vwap_order(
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

    pub(crate) fn pov_order(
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

    pub(crate) fn iceberg_order(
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

    pub(crate) fn cancel_algo(&mut self, parent_id: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::CancelAlgoOrder {
                parent_id: parent_id.to_string(),
            },
        });
    }

    pub(crate) fn set_option_filter(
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

    pub(crate) fn portfolio_delta(&mut self, underlying: ImmutableString) -> f64 {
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

    pub(crate) fn portfolio_gamma(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_gamma_1pct_dollars)
            .unwrap_or(0.0)
    }

    pub(crate) fn portfolio_vega(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_vega_1vol_dollars)
            .unwrap_or(0.0)
    }

    pub(crate) fn portfolio_theta(&mut self) -> f64 {
        self.inner
            .lock()
            .portfolio
            .as_ref()
            .map(|p| p.portfolio_greeks.net_theta_daily_dollars)
            .unwrap_or(0.0)
    }

    pub(crate) fn submit_combo(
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
    pub(crate) fn iron_condor(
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

    pub(crate) fn vertical_spread(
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

    pub(crate) fn stop_order(&mut self, symbol: ImmutableString, qty: f64, stop_price: f64) {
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

    pub(crate) fn stop_limit_order(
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

    pub(crate) fn trailing_stop(&mut self, symbol: ImmutableString, qty: f64, trailing_pct: f64) {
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

    pub(crate) fn bracket_order(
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

    pub(crate) fn cancel_order(&mut self, order_id: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::CancelOrder {
                order_id: order_id.to_string(),
            },
        });
    }

    pub(crate) fn liquidate(&mut self, symbol: ImmutableString) {
        let sym = symbol.trim().to_uppercase();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Liquidate {
                symbol: if sym.is_empty() { None } else { Some(sym) },
                tag: String::new(),
            },
        });
    }

    pub(crate) fn liquidate_all(&mut self) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Liquidate {
                symbol: None,
                tag: String::new(),
            },
        });
    }

    pub(crate) fn cancel_all(&mut self, symbol: ImmutableString) {
        let sym = symbol.trim().to_uppercase();
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::CancelAll {
                symbol: if sym.is_empty() { None } else { Some(sym) },
            },
        });
    }

    pub(crate) fn log(&mut self, msg: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Log {
                level: "INFO".into(),
                message: msg.to_string(),
            },
        });
    }

    pub(crate) fn warn(&mut self, msg: ImmutableString) {
        self.inner.lock().pending_actions.push(StrategyAction {
            kind: StrategyActionKind::Log {
                level: "WARN".into(),
                message: msg.to_string(),
            },
        });
    }

    pub(crate) fn plot(&mut self, chart: ImmutableString, series: ImmutableString, value: f64) {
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

    pub(crate) fn store_get(&mut self, key: ImmutableString) -> ImmutableString {
        self.inner
            .lock()
            .object_store
            .get(key.as_str())
            .cloned()
            .unwrap_or_default()
            .into()
    }

    pub(crate) fn store_set(&mut self, key: ImmutableString, value: ImmutableString) {
        let mut g = self.inner.lock();
        g.object_store.insert(key.to_string(), value.to_string());
        g.pending_actions.push(StrategyAction {
            kind: StrategyActionKind::StoreSet {
                key: key.to_string(),
                value: value.to_string(),
            },
        });
    }

    pub(crate) fn now_ns(&mut self) -> i64 {
        self.inner.lock().ts_ns
    }

    pub(crate) fn onnx_load(&mut self, alias: ImmutableString, rel_path: ImmutableString) -> bool {
        let onnx = self.inner.lock().onnx.clone();
        let res = onnx.lock().load_file(alias.as_str(), rel_path.as_str());
        if let Err(err) = res {
            self.warn(format!("onnx_load('{alias}') failed: {err}").into());
            return false;
        }
        true
    }

    pub(crate) fn onnx_load_store(&mut self, alias: ImmutableString, key: ImmutableString) -> bool {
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

    pub(crate) fn onnx_predict(&mut self, alias: ImmutableString, features: Array) -> f64 {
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

    pub(crate) fn onnx_predict_vec(&mut self, alias: ImmutableString, features: Array) -> Array {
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
}
