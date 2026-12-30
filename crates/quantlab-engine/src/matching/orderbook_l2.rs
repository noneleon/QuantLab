use super::fees::quantize_lot_floor;
use super::*;

impl MatchingEngine {
    /// Atomic HFT Market-Maker two-sided quote updater:
    /// Quantizes passive bid (floor) and passive ask (ceil) to `tick_size`, quantizes quote sizes
    /// toward zero to `lot_size`, and preserves existing resting quotes (and FIFO queue priority!)
    /// whenever the quantized quote lies within `price_tolerance_bps`.
    #[allow(clippy::too_many_arguments)]
    pub fn sync_two_sided_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        price_tolerance_bps: f64,
        tag_prefix: &str,
        ts_ns: TimestampNs,
        ref_price: f64,
        bid_ask: Option<(f64, f64)>,
        is_bar_event: bool,
        risk: &RiskGate,
        portfolio: &mut PortfolioAccountant,
    ) {
        let sym = symbol.to_uppercase();
        let props = self.symbols.resolve(&sym);
        let q_bid_size = props.quantize_qty_toward_zero(bid_size.max(0.0));
        let q_ask_size = props.quantize_qty_toward_zero(ask_size.max(0.0));
        let q_bid_price = bid_price
            .filter(|p| p.is_finite() && *p > 0.0)
            .map(|p| props.quantize_passive_quote_price(p, OrderSide::Buy));
        let q_ask_price = ask_price
            .filter(|p| p.is_finite() && *p > 0.0)
            .map(|p| props.quantize_passive_quote_price(p, OrderSide::Sell));

        let tol = price_tolerance_bps.max(0.0);
        let bid_tag = if tag_prefix.is_empty() {
            "hft-mm-bid".to_string()
        } else {
            format!("{tag_prefix}-bid")
        };
        let ask_tag = if tag_prefix.is_empty() {
            "hft-mm-ask".to_string()
        } else {
            format!("{tag_prefix}-ask")
        };

        // --- BID SIDE ---
        let existing_bid = self
            .open_orders
            .iter()
            .find(|o| {
                o.symbol == sym
                    && o.side == OrderSide::Buy
                    && o.tag == bid_tag
                    && o.pending_cancel_ts_ns.is_none()
            })
            .map(|o| {
                (
                    o.id.clone(),
                    o.limit_price.unwrap_or(0.0),
                    o.quantity - o.filled_qty,
                )
            });

        match q_bid_price.filter(|p| *p > 0.0 && q_bid_size > 1e-12) {
            Some(target_bp) => {
                let keep = existing_bid
                    .as_ref()
                    .map(|(_, cur_px, rem_q)| {
                        let diff_bps = ((cur_px - target_bp).abs() / target_bp) * 10_000.0;
                        diff_bps <= tol && (*rem_q - q_bid_size).abs() <= q_bid_size * 0.25
                    })
                    .unwrap_or(false);
                if !keep {
                    if let Some((old_id, _, _)) = existing_bid {
                        self.cancel_order_tracked(&old_id, ts_ns, risk);
                    }
                    let mut req = OrderRequest::simple(
                        sym.clone(),
                        OrderSide::Buy,
                        OrderType::Limit,
                        q_bid_size,
                    );
                    req.limit_price = Some(target_bp);
                    req.post_only = true;
                    req.tag = bid_tag;
                    let _ = self.submit_order(
                        req,
                        ts_ns,
                        ref_price,
                        bid_ask,
                        is_bar_event,
                        risk,
                        portfolio,
                    );
                }
            }
            None => {
                if let Some((old_id, _, _)) = existing_bid {
                    self.cancel_order_tracked(&old_id, ts_ns, risk);
                }
            }
        }

        // --- ASK SIDE ---
        let existing_ask = self
            .open_orders
            .iter()
            .find(|o| {
                o.symbol == sym
                    && o.side == OrderSide::Sell
                    && o.tag == ask_tag
                    && o.pending_cancel_ts_ns.is_none()
            })
            .map(|o| {
                (
                    o.id.clone(),
                    o.limit_price.unwrap_or(0.0),
                    o.quantity - o.filled_qty,
                )
            });

        match q_ask_price.filter(|p| *p > 0.0 && q_ask_size > 1e-12) {
            Some(target_ap) => {
                let keep = existing_ask
                    .as_ref()
                    .map(|(_, cur_px, rem_q)| {
                        let diff_bps = ((cur_px - target_ap).abs() / target_ap) * 10_000.0;
                        diff_bps <= tol && (*rem_q - q_ask_size).abs() <= q_ask_size * 0.25
                    })
                    .unwrap_or(false);
                if !keep {
                    if let Some((old_id, _, _)) = existing_ask {
                        self.cancel_order_tracked(&old_id, ts_ns, risk);
                    }
                    let mut req =
                        OrderRequest::simple(sym, OrderSide::Sell, OrderType::Limit, q_ask_size);
                    req.limit_price = Some(target_ap);
                    req.post_only = true;
                    req.tag = ask_tag;
                    let _ = self.submit_order(
                        req,
                        ts_ns,
                        ref_price,
                        bid_ask,
                        is_bar_event,
                        risk,
                        portfolio,
                    );
                }
            }
            None => {
                if let Some((old_id, _, _)) = existing_ask {
                    self.cancel_order_tracked(&old_id, ts_ns, risk);
                }
            }
        }
    }
}

pub(crate) enum L2SweepResult {
    NoFill,
    FokInsufficient,
    Filled {
        qty: f64,
        vwap_price: f64,
        impact_per_unit: f64,
    },
}

/// Sweeps an aggressive `Market` or marketable `Limit` order across available multi-level L2 depth,
/// computing volume-weighted average fill price (`VWAP`), partial fills when requested size exceeds
/// visible book liquidity, and strict `FOK` all-or-none validation without mutating book state on abort.
pub(crate) fn sweep_l2_depth(
    side: OrderSide,
    req_qty: f64,
    limit_price: Option<f64>,
    tif: TimeInForce,
    book: &mut OrderBookSnapshot,
    lot_size: f64,
) -> L2SweepResult {
    let levels: &mut Vec<OrderBookLevel> = match side {
        OrderSide::Buy => &mut book.asks,
        OrderSide::Sell => &mut book.bids,
    };
    if levels.is_empty() || req_qty <= 1e-12 {
        return L2SweepResult::NoFill;
    }

    let is_marketable = |px: f64| -> bool {
        match (side, limit_price) {
            (_, None) => px > 0.0,
            (OrderSide::Buy, Some(lim)) => px > 0.0 && px <= lim + 1e-12,
            (OrderSide::Sell, Some(lim)) => px > 0.0 && px >= lim - 1e-12,
        }
    };

    let mut avail_total = 0.0;
    let mut best_top_px = 0.0;
    for lvl in levels.iter() {
        if !is_marketable(lvl.price) {
            break;
        }
        if best_top_px <= 0.0 {
            best_top_px = lvl.price;
        }
        avail_total += lvl.size.max(0.0);
        if avail_total >= req_qty {
            break;
        }
    }

    if avail_total <= 1e-12 {
        return L2SweepResult::NoFill;
    }
    if matches!(tif, TimeInForce::Fok) && avail_total + 1e-9 < req_qty {
        return L2SweepResult::FokInsufficient;
    }

    let target_fill = if avail_total + 1e-9 >= req_qty {
        req_qty
    } else {
        quantize_lot_floor(avail_total, lot_size)
    };
    if target_fill <= 1e-12 {
        return if matches!(tif, TimeInForce::Fok) {
            L2SweepResult::FokInsufficient
        } else {
            L2SweepResult::NoFill
        };
    }

    let mut filled = 0.0;
    let mut cost = 0.0;
    for lvl in levels.iter_mut() {
        if !is_marketable(lvl.price) || filled + 1e-12 >= target_fill {
            break;
        }
        let take = (target_fill - filled).min(lvl.size.max(0.0));
        if take > 1e-12 {
            cost += take * lvl.price;
            filled += take;
            lvl.size = (lvl.size - take).max(0.0);
        }
    }
    levels.retain(|l| l.size > 1e-12);

    if filled <= 1e-12 {
        return L2SweepResult::NoFill;
    }
    let vwap = cost / filled;
    let impact_per_unit = if best_top_px > 0.0 {
        (vwap - best_top_px).abs()
    } else {
        0.0
    };
    L2SweepResult::Filled {
        qty: filled,
        vwap_price: vwap,
        impact_per_unit,
    }
}

pub(crate) fn find_l2_level_size(
    book: &OrderBookSnapshot,
    side: OrderSide,
    price: f64,
    tol: f64,
) -> Option<f64> {
    let levels = match side {
        OrderSide::Buy => &book.bids,
        OrderSide::Sell => &book.asks,
    };
    let eps = tol.max(1e-9);
    levels
        .iter()
        .find(|l| (l.price - price).abs() <= eps)
        .map(|l| l.size.max(0.0))
}

pub(crate) enum MatchOutcome {
    Resting,
    Fill {
        price: f64,
        qty: f64,
        is_maker: bool,
        l2_impact_per_unit: Option<f64>,
    },
    ExpireOrReject {
        status: OrderStatus,
        reason: Option<String>,
    },
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn check_and_ratchet_orderbook(
    ord: &mut Order,
    book: &mut OrderBookSnapshot,
    prev_book: Option<&OrderBookSnapshot>,
    rem_qty: f64,
    queue_model: bool,
    strict_trade_depletion: bool,
    cancel_ratio: f64,
    observed_trade_vol: f64,
    has_trade_through: bool,
    lot_size: f64,
    tick_size: f64,
) -> MatchOutcome {
    let best_bid = book.bids.first().map(|l| l.price).unwrap_or(0.0);
    let best_ask = book.asks.first().map(|l| l.price).unwrap_or(0.0);
    if best_bid <= 0.0 && best_ask <= 0.0 {
        return MatchOutcome::Resting;
    }
    let mid = if best_bid > 0.0 && best_ask > 0.0 {
        (best_bid + best_ask) * 0.5
    } else {
        best_bid.max(best_ask)
    };
    let px_tol = if tick_size > 0.0 {
        tick_size * 0.49
    } else {
        1e-6
    };

    match ord.order_type {
        OrderType::Market => {
            match sweep_l2_depth(ord.side, rem_qty, None, ord.time_in_force, book, lot_size) {
                L2SweepResult::Filled {
                    qty,
                    vwap_price,
                    impact_per_unit,
                } => MatchOutcome::Fill {
                    price: vwap_price,
                    qty,
                    is_maker: false,
                    l2_impact_per_unit: Some(impact_per_unit),
                },
                L2SweepResult::FokInsufficient => MatchOutcome::ExpireOrReject {
                    status: OrderStatus::Expired,
                    reason: Some("FOK order expired: insufficient L2 depth".into()),
                },
                L2SweepResult::NoFill => MatchOutcome::Resting,
            }
        }
        OrderType::Limit => {
            let Some(lim) = ord.limit_price else {
                return MatchOutcome::Resting;
            };

            // First arrival onto L2 book after simulated_latency_us
            if ord.queue_ahead_qty < 0.0 {
                let crosses = match ord.side {
                    OrderSide::Buy => best_ask > 0.0 && lim >= best_ask - 1e-12,
                    OrderSide::Sell => best_bid > 0.0 && lim <= best_bid + 1e-12,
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
                    ord.queue_ahead_qty = 0.0;
                    return match sweep_l2_depth(
                        ord.side,
                        rem_qty,
                        Some(lim),
                        ord.time_in_force,
                        book,
                        lot_size,
                    ) {
                        L2SweepResult::Filled {
                            qty,
                            vwap_price,
                            impact_per_unit,
                        } => MatchOutcome::Fill {
                            price: vwap_price,
                            qty,
                            is_maker: false,
                            l2_impact_per_unit: Some(impact_per_unit),
                        },
                        L2SweepResult::FokInsufficient => MatchOutcome::ExpireOrReject {
                            status: OrderStatus::Expired,
                            reason: Some("FOK order expired: insufficient L2 depth".into()),
                        },
                        L2SweepResult::NoFill => MatchOutcome::Resting,
                    };
                }

                ord.queue_ahead_qty = if queue_model {
                    if let Some(lvl_sz) = find_l2_level_size(book, ord.side, lim, px_tol) {
                        lvl_sz
                    } else {
                        match ord.side {
                            OrderSide::Buy if best_bid > 0.0 && lim > best_bid => 0.0,
                            OrderSide::Sell if best_ask > 0.0 && lim < best_ask => 0.0,
                            OrderSide::Buy => book.bids.last().map(|l| l.size * 0.5).unwrap_or(0.0),
                            OrderSide::Sell => {
                                book.asks.last().map(|l| l.size * 0.5).unwrap_or(0.0)
                            }
                        }
                    }
                } else {
                    0.0
                };
                return MatchOutcome::Resting;
            }

            // 1. Price Trade-Through (opposing best quote or aggressive Tick print crossed strictly past our passive limit)
            let trade_through = match ord.side {
                OrderSide::Buy => best_ask > 0.0 && best_ask <= lim - 1e-12,
                OrderSide::Sell => best_bid > 0.0 && best_bid >= lim + 1e-12,
            } || (strict_trade_depletion && has_trade_through);
            if trade_through {
                ord.queue_ahead_qty = 0.0;
                return MatchOutcome::Fill {
                    price: lim,
                    qty: rem_qty,
                    is_maker: true,
                    l2_impact_per_unit: Some(0.0),
                };
            }

            // 2. Resting level wiped out or shrunk in visible L2 book since `prev_book`
            if let Some(prev) = prev_book {
                let prev_best_bid = prev.bids.first().map(|l| l.price).unwrap_or(0.0);
                let prev_best_ask = prev.asks.first().map(|l| l.price).unwrap_or(0.0);

                // Entire resting price level was consumed by aggressive flow moving top-of-book past `lim`
                let level_wiped = match ord.side {
                    OrderSide::Buy => {
                        prev_best_bid >= lim - 1e-12 && best_bid > 0.0 && best_bid < lim - 1e-12
                    }
                    OrderSide::Sell => {
                        prev_best_ask <= lim + 1e-12 && best_ask > 0.0 && best_ask > lim + 1e-12
                    }
                };
                let opposite_crossed = match ord.side {
                    OrderSide::Buy => best_ask > 0.0 && best_ask <= lim + 1e-12,
                    OrderSide::Sell => best_bid > 0.0 && best_bid >= lim - 1e-12,
                };
                if level_wiped {
                    if opposite_crossed || !strict_trade_depletion {
                        ord.queue_ahead_qty = 0.0;
                        return MatchOutcome::Fill {
                            price: lim,
                            qty: rem_qty,
                            is_maker: true,
                            l2_impact_per_unit: Some(0.0),
                        };
                    }
                    if observed_trade_vol > 1e-12 {
                        if !queue_model || observed_trade_vol > ord.queue_ahead_qty {
                            let avail = if queue_model {
                                observed_trade_vol - ord.queue_ahead_qty
                            } else {
                                rem_qty
                            };
                            ord.queue_ahead_qty = 0.0;
                            let raw_fill = avail.min(rem_qty);
                            let fill_q = if raw_fill + 1e-9 >= rem_qty {
                                rem_qty
                            } else {
                                quantize_lot_floor(raw_fill, lot_size)
                            };
                            if fill_q > 1e-12 {
                                return MatchOutcome::Fill {
                                    price: lim,
                                    qty: fill_q,
                                    is_maker: true,
                                    l2_impact_per_unit: Some(0.0),
                                };
                            }
                        } else {
                            ord.queue_ahead_qty -= observed_trade_vol;
                        }
                    }
                    // Pure quote-cancellation flicker: do not fabricate a fill without trade prints or crossing touch.
                    return MatchOutcome::Resting;
                }

                // Queue shrinkage / trade-print depletion at our active top-of-book level (or inside/flickered level)
                let at_active_touch = match ord.side {
                    OrderSide::Buy => best_bid > 0.0 && (best_bid - lim).abs() <= px_tol,
                    OrderSide::Sell => best_ask > 0.0 && (best_ask - lim).abs() <= px_tol,
                };
                if at_active_touch && queue_model {
                    let prev_sz = find_l2_level_size(prev, ord.side, lim, px_tol).unwrap_or(0.0);
                    let cur_sz = find_l2_level_size(book, ord.side, lim, px_tol).unwrap_or(0.0);
                    if prev_sz > cur_sz + 1e-12
                        || (strict_trade_depletion && observed_trade_vol > 1e-12)
                    {
                        let raw_drop = (prev_sz - cur_sz).max(0.0);
                        let depleted = if strict_trade_depletion {
                            let traded = observed_trade_vol.max(0.0);
                            let untraded_cancel = (raw_drop - traded).max(0.0);
                            traded + untraded_cancel * cancel_ratio.clamp(0.0, 1.0)
                        } else {
                            raw_drop
                        };
                        if depleted <= 1e-12 {
                            return MatchOutcome::Resting;
                        }
                        if depleted <= ord.queue_ahead_qty {
                            ord.queue_ahead_qty -= depleted;
                            return MatchOutcome::Resting;
                        }
                        let avail = depleted - ord.queue_ahead_qty;
                        ord.queue_ahead_qty = 0.0;
                        let raw_fill = avail.min(rem_qty);
                        let fill_q = if raw_fill + 1e-9 >= rem_qty {
                            rem_qty
                        } else {
                            quantize_lot_floor(raw_fill, lot_size)
                        };
                        if matches!(ord.time_in_force, TimeInForce::Fok) && fill_q + 1e-9 < rem_qty
                        {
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
                                l2_impact_per_unit: Some(0.0),
                            };
                        }
                    }
                } else if strict_trade_depletion && observed_trade_vol > 1e-12 {
                    if !queue_model || observed_trade_vol > ord.queue_ahead_qty {
                        let avail = if queue_model {
                            observed_trade_vol - ord.queue_ahead_qty
                        } else {
                            rem_qty
                        };
                        ord.queue_ahead_qty = 0.0;
                        let raw_fill = avail.min(rem_qty);
                        let fill_q = if raw_fill + 1e-9 >= rem_qty {
                            rem_qty
                        } else {
                            quantize_lot_floor(raw_fill, lot_size)
                        };
                        if fill_q > 1e-12 {
                            return MatchOutcome::Fill {
                                price: lim,
                                qty: fill_q,
                                is_maker: true,
                                l2_impact_per_unit: Some(0.0),
                            };
                        }
                    } else {
                        ord.queue_ahead_qty -= observed_trade_vol;
                    }
                }
            }

            // 3. Locked/crossed touch when queue is already cleared or queue model is disabled
            let touched = match ord.side {
                OrderSide::Buy => best_ask > 0.0 && best_ask <= lim + 1e-12,
                OrderSide::Sell => best_bid > 0.0 && best_bid >= lim - 1e-12,
            };
            if touched && (!queue_model || ord.queue_ahead_qty <= 1e-12) {
                return MatchOutcome::Fill {
                    price: lim,
                    qty: rem_qty,
                    is_maker: true,
                    l2_impact_per_unit: Some(0.0),
                };
            }

            MatchOutcome::Resting
        }
        OrderType::Stop => {
            let Some(stp) = ord.stop_price else {
                return MatchOutcome::Resting;
            };
            let triggered = match ord.side {
                OrderSide::Buy => (best_ask > 0.0 && best_ask >= stp) || mid >= stp,
                OrderSide::Sell => (best_bid > 0.0 && best_bid <= stp) || mid <= stp,
            };
            if !triggered {
                return MatchOutcome::Resting;
            }
            match sweep_l2_depth(ord.side, rem_qty, None, ord.time_in_force, book, lot_size) {
                L2SweepResult::Filled {
                    qty,
                    vwap_price,
                    impact_per_unit,
                } => MatchOutcome::Fill {
                    price: vwap_price,
                    qty,
                    is_maker: false,
                    l2_impact_per_unit: Some(impact_per_unit),
                },
                _ => MatchOutcome::Resting,
            }
        }
        OrderType::StopLimit => {
            let (Some(stp), Some(lim)) = (ord.stop_price, ord.limit_price) else {
                return MatchOutcome::Resting;
            };
            let triggered = match ord.side {
                OrderSide::Buy => (best_ask > 0.0 && best_ask >= stp) || mid >= stp,
                OrderSide::Sell => (best_bid > 0.0 && best_bid <= stp) || mid <= stp,
            };
            if !triggered {
                return MatchOutcome::Resting;
            }
            ord.order_type = OrderType::Limit;
            ord.stop_price = None;
            match sweep_l2_depth(
                ord.side,
                rem_qty,
                Some(lim),
                ord.time_in_force,
                book,
                lot_size,
            ) {
                L2SweepResult::Filled {
                    qty,
                    vwap_price,
                    impact_per_unit,
                } => MatchOutcome::Fill {
                    price: vwap_price,
                    qty,
                    is_maker: false,
                    l2_impact_per_unit: Some(impact_per_unit),
                },
                L2SweepResult::FokInsufficient => MatchOutcome::ExpireOrReject {
                    status: OrderStatus::Expired,
                    reason: Some("FOK order expired: insufficient L2 depth".into()),
                },
                L2SweepResult::NoFill => MatchOutcome::Resting,
            }
        }
        OrderType::TrailingStop => {
            let cur_stop = ord.stop_price.unwrap_or(mid);
            match ord.side {
                OrderSide::Sell => {
                    let ref_bid = if best_bid > 0.0 { best_bid } else { mid };
                    if ref_bid <= cur_stop {
                        return match sweep_l2_depth(
                            ord.side,
                            rem_qty,
                            None,
                            ord.time_in_force,
                            book,
                            lot_size,
                        ) {
                            L2SweepResult::Filled {
                                qty,
                                vwap_price,
                                impact_per_unit,
                            } => MatchOutcome::Fill {
                                price: vwap_price,
                                qty,
                                is_maker: false,
                                l2_impact_per_unit: Some(impact_per_unit),
                            },
                            _ => MatchOutcome::Resting,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| ref_bid * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = ref_bid - dist.abs();
                    if candidate > cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
                OrderSide::Buy => {
                    let ref_ask = if best_ask > 0.0 { best_ask } else { mid };
                    if ref_ask >= cur_stop {
                        return match sweep_l2_depth(
                            ord.side,
                            rem_qty,
                            None,
                            ord.time_in_force,
                            book,
                            lot_size,
                        ) {
                            L2SweepResult::Filled {
                                qty,
                                vwap_price,
                                impact_per_unit,
                            } => MatchOutcome::Fill {
                                price: vwap_price,
                                qty,
                                is_maker: false,
                                l2_impact_per_unit: Some(impact_per_unit),
                            },
                            _ => MatchOutcome::Resting,
                        };
                    }
                    let dist = ord
                        .trailing_amount
                        .unwrap_or_else(|| ref_ask * (ord.trailing_pct.unwrap_or(2.0) / 100.0));
                    let candidate = ref_ask + dist.abs();
                    if candidate < cur_stop {
                        ord.stop_price = Some(candidate);
                    }
                    MatchOutcome::Resting
                }
            }
        }
    }
}
