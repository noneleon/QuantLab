use super::*;

impl MatchingEngine {
    pub(super) fn compute_fill_fee(
        &self,
        symbol: &str,
        side: OrderSide,
        fill_qty: f64,
        notional: f64,
        is_maker: bool,
    ) -> f64 {
        let props = self.symbols.resolve(symbol);
        let eff_model = if self.config.fee_model != quantlab_core::FeeModel::Standard {
            self.config.fee_model
        } else if self.config.enable_us_reg_fees
            && props.asset_class == quantlab_core::AssetClass::Equity
        {
            quantlab_core::FeeModel::UsEquityReg
        } else {
            quantlab_core::FeeModel::Standard
        };
        match eff_model {
            quantlab_core::FeeModel::UsEquityReg => {
                let comm = if self.config.commission_per_share > 0.0 {
                    (fill_qty * self.config.commission_per_share).max(self.config.min_fee)
                } else if self.config.fee_bps > 0.0 {
                    (notional * (self.config.fee_bps / 10_000.0)).max(self.config.min_fee)
                } else {
                    self.config.min_fee
                };
                let reg_sell = if side == OrderSide::Sell {
                    let sec_raw =
                        (notional / 1_000_000.0) * self.config.sec_fee_rate_per_million.max(0.0);
                    let sec_fee = if sec_raw > 0.0 {
                        (sec_raw * 100.0).ceil() / 100.0
                    } else {
                        0.0
                    };
                    let taf_fee = (fill_qty * self.config.taf_fee_per_share.max(0.0))
                        .min(self.config.taf_fee_cap_usd.max(0.0));
                    sec_fee + taf_fee
                } else {
                    0.0
                };
                return comm + reg_sell;
            }
            quantlab_core::FeeModel::ChinaAShare => {
                let fx = props.fx_rate_to_base.max(1e-12);
                let notional_quote = notional / fx;
                let comm_rate = (self.config.fee_bps.max(0.0)) / 10_000.0;
                // Broker commission minimum 5.0 CNY per executed trade.
                let min_comm_quote = self.config.min_fee.max(5.0);
                let comm_quote = (notional_quote * comm_rate).max(min_comm_quote);
                // CSI transfer fee 0.1 bps bilateral (0.00001).
                let transfer_quote = notional_quote * 0.000_01;
                // Sell-only stamp duty (default 5 bps = 0.05%).
                let stamp_quote = if side == OrderSide::Sell {
                    notional_quote * (self.config.china_ashare_stamp_duty_bps.max(0.0) / 10_000.0)
                } else {
                    0.0
                };
                return (comm_quote + transfer_quote + stamp_quote) * fx;
            }
            quantlab_core::FeeModel::HkexEquity => {
                let fx = props.fx_rate_to_base.max(1e-12);
                let notional_quote = notional / fx;
                let comm_quote = (notional_quote * (self.config.fee_bps.max(0.0) / 10_000.0))
                    .max(self.config.min_fee);
                // Bilateral HK Stamp Duty: 0.1% rounded UP to the nearest 1 HKD.
                let stamp_quote = (notional_quote * 0.001).ceil();
                // SFC levy (0.0027%) + AFRC levy (0.00015%) + HKEX trading fee (0.00565%) = 0.0085%.
                let levies_quote = notional_quote * 0.000_085;
                return (comm_quote + stamp_quote + levies_quote) * fx;
            }
            quantlab_core::FeeModel::Standard => {}
        }
        let fee_bps = if is_maker {
            self.config.maker_fee_bps.unwrap_or(self.config.fee_bps)
        } else {
            self.config.taker_fee_bps.unwrap_or(self.config.fee_bps)
        };
        let raw_fee = notional * (fee_bps / 10_000.0);
        if fee_bps < 0.0 {
            raw_fee
        } else {
            raw_fee.max(self.config.min_fee)
        }
    }

    /// Computes temporary slippage rate (fractional price impact) under the active `SlippageModel`.
    #[inline]
    pub(super) fn compute_slippage_rate(
        &self,
        symbol: &str,
        fill_qty: f64,
        is_maker: bool,
        order_type: OrderType,
    ) -> f64 {
        if is_maker || order_type == OrderType::Limit {
            return 0.0;
        }
        match self.config.slippage_model {
            quantlab_core::SlippageModel::FixedBps => self.config.slippage_bps / 10_000.0,
            quantlab_core::SlippageModel::SquareRootAdv {
                impact_coeff,
                adv_lookback_bars,
                ..
            } => {
                let sym = symbol.trim().to_uppercase();
                let lookback = adv_lookback_bars.clamp(2, 256);
                let Some(dq) = self.bar_stats.get(&sym) else {
                    return self.config.slippage_bps / 10_000.0;
                };
                if dq.is_empty() {
                    return self.config.slippage_bps / 10_000.0;
                }
                let start = dq.len().saturating_sub(lookback);
                let mut vol_sum = 0.0;
                let mut n = 0usize;
                let mut rets = Vec::with_capacity(lookback);
                let mut prev_close: Option<f64> = None;
                for &(c, v) in dq.iter().skip(start) {
                    vol_sum += v.max(0.0);
                    n += 1;
                    if let Some(pc) = prev_close {
                        if pc > 0.0 && c > 0.0 {
                            rets.push((c / pc) - 1.0);
                        }
                    }
                    prev_close = Some(c);
                }
                let adv = (vol_sum / n.max(1) as f64).max(1.0);
                let sigma = if rets.len() >= 2 {
                    let mean = rets.iter().sum::<f64>() / rets.len() as f64;
                    let var = rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>()
                        / (rets.len() - 1) as f64;
                    var.sqrt().clamp(0.001, 0.20)
                } else {
                    0.01
                };
                let ratio = (fill_qty.max(0.0) / adv).sqrt();
                (impact_coeff.max(0.0) * sigma * ratio).clamp(0.0, 0.10)
            }
        }
    }

    pub(super) fn execute_fill_qty(
        &self,
        order: &mut Order,
        fill_qty: f64,
        base_price: f64,
        is_maker: bool,
        ts_ns: TimestampNs,
        portfolio: &mut PortfolioAccountant,
    ) -> Fill {
        self.execute_fill_qty_with_impact(
            order, fill_qty, base_price, is_maker, None, ts_ns, portfolio,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_fill_qty_with_impact(
        &self,
        order: &mut Order,
        fill_qty: f64,
        base_price: f64,
        is_maker: bool,
        l2_impact_per_unit: Option<f64>,
        ts_ns: TimestampNs,
        portfolio: &mut PortfolioAccountant,
    ) -> Fill {
        let unit_scale = self.symbols.unit_scale(&order.symbol);
        let (fill_price, slippage_cost) = if let Some(impact_unit) = l2_impact_per_unit {
            // Multi-level L2 book sweep: `base_price` is already the exact swept VWAP!
            (base_price, impact_unit.abs() * fill_qty * unit_scale)
        } else {
            let slip_rate =
                self.compute_slippage_rate(&order.symbol, fill_qty, is_maker, order.order_type);
            let fp = match order.side {
                OrderSide::Buy => base_price * (1.0 + slip_rate),
                OrderSide::Sell => (base_price * (1.0 - slip_rate)).max(1e-8),
            };
            (fp, (fp - base_price).abs() * fill_qty * unit_scale)
        };

        let notional = fill_price * fill_qty * unit_scale;
        let fee = self.compute_fill_fee(&order.symbol, order.side, fill_qty, notional, is_maker);

        let prev_filled = order.filled_qty;
        let new_filled = (prev_filled + fill_qty).min(order.quantity);
        order.avg_fill_price = if new_filled > 1e-12 {
            (prev_filled * order.avg_fill_price + fill_qty * fill_price) / new_filled
        } else {
            fill_price
        };
        order.filled_qty = new_filled;
        order.fee += fee;
        order.slippage += slippage_cost;
        order.status = if order.filled_qty + 1e-9 >= order.quantity {
            OrderStatus::Filled
        } else {
            OrderStatus::PartiallyFilled
        };
        order.updated_ts_ns = ts_ns;

        let mut fill = Fill {
            fill_id: Uuid::new_v4().to_string(),
            order_id: order.id.clone(),
            symbol: order.symbol.clone(),
            side: order.side,
            quantity: fill_qty,
            price: fill_price,
            fee,
            slippage: slippage_cost,
            ts_ns,
            realized_pnl: 0.0,
            is_maker,
        };
        portfolio.apply_fill(&mut fill);
        fill
    }

    pub fn build_target_weight_order(
        symbol: &str,
        target_weight: f64,
        tag: String,
        portfolio: &PortfolioAccountant,
        prices: &HashMap<String, f64>,
    ) -> Option<OrderRequest> {
        let sym = symbol.to_uppercase();
        let px = *prices.get(&sym)?;
        if !px.is_finite() || px <= 0.0 {
            return None;
        }
        let props = portfolio.symbols.resolve(&sym);
        let unit_scale = props.contract_multiplier * props.fx_rate_to_base;
        let unit_notional = px * unit_scale;
        if unit_notional <= 0.0 {
            return None;
        }

        let snap = portfolio.snapshot(0);
        let target_value = snap.equity * target_weight;
        let current_qty = snap.positions.get(&sym).map(|p| p.quantity).unwrap_or(0.0);
        let target_qty = target_value / unit_notional;
        let raw_delta = target_qty - current_qty;
        let is_full_exit = target_weight.abs() <= 1e-12 && current_qty.abs() > 1e-12;

        let mut quantized_delta = props.quantize_qty_toward_zero(raw_delta);
        if is_full_exit && quantized_delta.abs() <= 1e-12 {
            // Allow closing residual sub-lot dust left over from fractional reverse splits
            quantized_delta = -current_qty;
        }
        if quantized_delta.abs() <= 1e-12 {
            return None;
        }

        let is_reducing = current_qty.abs() > 1e-12
            && quantized_delta.signum() != current_qty.signum()
            && quantized_delta.abs() <= current_qty.abs() + 1e-6;

        let order_notional = quantized_delta.abs() * unit_notional;
        if !is_reducing {
            if props.min_order_qty > 0.0 && quantized_delta.abs() + 1e-9 < props.min_order_qty {
                return None;
            }
            if order_notional + 1e-6 < props.min_notional.max(1.0) {
                return None;
            }
        } else if order_notional < 1e-6 {
            return None;
        }

        let mut req = OrderRequest::simple(
            sym,
            if quantized_delta > 0.0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            OrderType::Market,
            quantized_delta.abs(),
        );
        req.tag = tag;
        Some(req)
    }

    /// QuantConnect-style Portfolio Construction / Rebalancing:
    /// Generates sells first (to free cash/margin) then buys to match target weights.
    pub fn build_portfolio_rebalance_orders(
        targets: &BTreeMap<String, f64>,
        tag: &str,
        portfolio: &PortfolioAccountant,
        prices: &HashMap<String, f64>,
    ) -> Vec<OrderRequest> {
        let mut sells = Vec::new();
        let mut buys = Vec::new();
        let upper_targets: BTreeMap<String, f64> = targets
            .iter()
            .map(|(k, &v)| (k.trim().to_uppercase(), v))
            .collect();

        // Liquidate positions not present in target map
        for (sym, pos) in &portfolio.positions {
            if !upper_targets.contains_key(sym) && pos.quantity.abs() > 1e-12 {
                if let Some(req) =
                    Self::build_target_weight_order(sym, 0.0, tag.to_string(), portfolio, prices)
                {
                    sells.push(req);
                }
            }
        }

        for (sym, &weight) in &upper_targets {
            if let Some(req) =
                Self::build_target_weight_order(sym, weight, tag.to_string(), portfolio, prices)
            {
                if req.side == OrderSide::Sell {
                    sells.push(req);
                } else {
                    buys.push(req);
                }
            }
        }
        sells.extend(buys);
        sells
    }
}

pub(super) fn quantize_lot_floor(qty: f64, lot_size: f64) -> f64 {
    if !qty.is_finite() || qty <= 0.0 {
        return 0.0;
    }
    if !lot_size.is_finite() || lot_size <= 0.0 {
        return qty;
    }
    let steps = ((qty / lot_size) + 1e-9).floor();
    ((steps * lot_size) * 1e10).round() / 1e10
}
