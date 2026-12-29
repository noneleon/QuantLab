use quantlab_core::{
    AccountType, AssetClass, CorporateAction, CorporateActionKind, Fill, OrderSide,
    PortfolioSnapshot, Position, SymbolPropertiesRegistry, TimestampNs,
};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone)]
pub struct PortfolioAccountant {
    pub initial_cash: f64,
    pub cash: f64,
    pub account_type: AccountType,
    pub symbols: SymbolPropertiesRegistry,
    pub total_fees: f64,
    pub total_slippage: f64,
    pub total_carry_cost: f64,
    pub total_dividend_cash: f64,
    pub total_funding_cash: f64,
    pub realized_pnl: f64,
    pub positions: BTreeMap<String, Position>,
    pub total_traded_notional: f64,
    /// Unamortized opening fees per open position so realized PnL matches FIFO round-trips
    /// even across partial closes and position flips.
    open_fee_cost: HashMap<String, f64>,
    /// Signed base-currency cost basis (`quantity * avg_cost * entry_unit_scale`) so equity,
    /// unrealized PnL, and realized PnL remain exact across contract multipliers and FX moves.
    open_base_cost: HashMap<String, f64>,
}

impl PortfolioAccountant {
    pub fn new(initial_cash: f64) -> Self {
        Self::with_config(
            initial_cash,
            AccountType::Margin,
            SymbolPropertiesRegistry::default(),
        )
    }

    pub fn with_config(
        initial_cash: f64,
        account_type: AccountType,
        symbols: SymbolPropertiesRegistry,
    ) -> Self {
        Self {
            initial_cash,
            cash: initial_cash,
            account_type,
            symbols,
            total_fees: 0.0,
            total_slippage: 0.0,
            total_carry_cost: 0.0,
            total_dividend_cash: 0.0,
            total_funding_cash: 0.0,
            realized_pnl: 0.0,
            positions: BTreeMap::new(),
            total_traded_notional: 0.0,
            open_fee_cost: HashMap::new(),
            open_base_cost: HashMap::new(),
        }
    }

    pub fn apply_fill(&mut self, fill: &mut Fill) {
        let sym = fill.symbol.to_uppercase();
        self.symbols.update_fx_from_market_price(&sym, fill.price);
        let unit_scale = self.symbols.unit_scale(&sym);

        let signed_qty = match fill.side {
            OrderSide::Buy => fill.quantity,
            OrderSide::Sell => -fill.quantity,
        };
        let notional = fill.quantity * fill.price * unit_scale;
        let signed_fill_base = signed_qty * fill.price * unit_scale;
        self.total_traded_notional += notional;
        self.total_fees += fill.fee;
        self.total_slippage += fill.slippage;

        // Cash impact in base currency: buying spends cash, selling adds cash; fee always deducted.
        self.cash -= signed_fill_base + fill.fee;

        let pos = self
            .positions
            .entry(sym.clone())
            .or_insert_with(|| Position {
                symbol: sym.clone(),
                quantity: 0.0,
                avg_cost: 0.0,
                market_price: fill.price,
                unrealized_pnl: 0.0,
                realized_pnl: 0.0,
                market_value: 0.0,
            });

        let old_qty = pos.quantity;
        let new_qty = old_qty + signed_qty;
        let mut trade_realized = 0.0;

        if old_qty.abs() < 1e-12 {
            pos.quantity = new_qty;
            pos.avg_cost = fill.price;
            self.open_fee_cost.insert(sym.clone(), fill.fee);
            self.open_base_cost.insert(sym.clone(), signed_fill_base);
        } else if old_qty.signum() == signed_qty.signum() {
            // Adding to existing position
            let total_cost = old_qty.abs() * pos.avg_cost + fill.quantity * fill.price;
            pos.quantity = new_qty;
            pos.avg_cost = total_cost / new_qty.abs();
            *self.open_fee_cost.entry(sym.clone()).or_insert(0.0) += fill.fee;
            *self.open_base_cost.entry(sym.clone()).or_insert(0.0) += signed_fill_base;
        } else {
            // Reducing or flipping position: split fees and base cost proportionally by closed / old_qty.
            let closed = old_qty.abs().min(fill.quantity);
            let close_ratio = if old_qty.abs() > 1e-12 {
                (closed / old_qty.abs()).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let prev_base_cost = self
                .open_base_cost
                .get(&sym)
                .copied()
                .unwrap_or_else(|| old_qty * pos.avg_cost * unit_scale);
            let closed_base_cost = prev_base_cost * close_ratio;
            let closed_proceeds_base = if old_qty > 0.0 {
                closed * fill.price * unit_scale
            } else {
                -closed * fill.price * unit_scale
            };

            let close_fee_share = if fill.quantity > 1e-12 {
                fill.fee * (closed / fill.quantity)
            } else {
                0.0
            };
            let prev_open_fee = self.open_fee_cost.get(&sym).copied().unwrap_or(0.0);
            let entry_fee_share = prev_open_fee * close_ratio;

            trade_realized =
                (closed_proceeds_base - closed_base_cost) - close_fee_share - entry_fee_share;
            pos.realized_pnl += trade_realized;
            self.realized_pnl += trade_realized;

            if new_qty.abs() < 1e-12 {
                pos.quantity = 0.0;
                pos.avg_cost = 0.0;
                self.open_fee_cost.remove(&sym);
                self.open_base_cost.remove(&sym);
            } else if new_qty.signum() == old_qty.signum() {
                pos.quantity = new_qty;
                self.open_fee_cost
                    .insert(sym.clone(), prev_open_fee - entry_fee_share);
                self.open_base_cost
                    .insert(sym.clone(), prev_base_cost - closed_base_cost);
            } else {
                // Flipped across zero: carry the remaining opening portion into the new position.
                pos.quantity = new_qty;
                pos.avg_cost = fill.price;
                self.open_fee_cost
                    .insert(sym.clone(), fill.fee - close_fee_share);
                self.open_base_cost
                    .insert(sym.clone(), new_qty * fill.price * unit_scale);
            }
        }

        fill.realized_pnl = trade_realized;
        pos.market_price = fill.price;
        pos.market_value = pos.quantity * fill.price * unit_scale;
        let cur_base_cost = self.open_base_cost.get(&sym).copied().unwrap_or(0.0);
        pos.unrealized_pnl = if pos.quantity.abs() > 1e-12 {
            pos.market_value - cur_base_cost
        } else {
            0.0
        };

        if pos.quantity.abs() < 1e-12 {
            self.positions.remove(&sym);
            self.open_fee_cost.remove(&sym);
            self.open_base_cost.remove(&sym);
        }
    }

    pub fn mark_to_market(&mut self, prices: &HashMap<String, f64>) {
        for (sym, &px) in prices {
            self.symbols.update_fx_from_market_price(sym, px);
        }
        for (sym, pos) in self.positions.iter_mut() {
            if let Some(&px) = prices.get(sym) {
                pos.market_price = px;
            }
            let unit_scale = self.symbols.unit_scale(sym);
            pos.market_value = pos.quantity * pos.market_price * unit_scale;
            let cur_base_cost = self
                .open_base_cost
                .get(sym)
                .copied()
                .unwrap_or(pos.quantity * pos.avg_cost * unit_scale);
            pos.unrealized_pnl = pos.market_value - cur_base_cost;
        }
    }

    /// Applies a chronological `CorporateAction` (`Split`, `Dividend`, `FundingRate`, `FuturesRoll`)
    /// to any open position on `action.symbol` without introducing artificial equity/drawdown jumps.
    pub fn apply_corporate_action(&mut self, action: &CorporateAction) -> Option<String> {
        let sym = action.symbol.trim().to_uppercase();
        let unit_scale = self.symbols.unit_scale(&sym);
        let pos = self.positions.get_mut(&sym)?;
        if pos.quantity.abs() <= 1e-12 {
            return None;
        }

        match &action.kind {
            CorporateActionKind::Split { ratio } => {
                if !ratio.is_finite() || *ratio <= 0.0 {
                    return None;
                }
                let old_qty = pos.quantity;
                let old_avg = pos.avg_cost;
                pos.quantity *= *ratio;
                pos.avg_cost /= *ratio;
                pos.market_price /= *ratio;
                pos.market_value = pos.quantity * pos.market_price * unit_scale;
                let cur_base_cost = self
                    .open_base_cost
                    .get(&sym)
                    .copied()
                    .unwrap_or(pos.quantity * pos.avg_cost * unit_scale);
                pos.unrealized_pnl = pos.market_value - cur_base_cost;
                Some(format!(
                    "CorporateAction Split ({sym} {ratio}x): qty {old_qty:.4} -> {:.4}, avg_cost {old_avg:.4} -> {:.4}",
                    pos.quantity, pos.avg_cost
                ))
            }
            CorporateActionKind::Dividend { cash_per_share } => {
                if !cash_per_share.is_finite() || cash_per_share.abs() <= 1e-12 {
                    return None;
                }
                let div_cash = pos.quantity * (*cash_per_share) * unit_scale;
                self.cash += div_cash;
                self.realized_pnl += div_cash;
                pos.realized_pnl += div_cash;
                self.total_dividend_cash += div_cash;
                Some(format!(
                    "CorporateAction Dividend ({sym} ${cash_per_share:.4}/unit on qty {:.4}): cash {:+.2}",
                    pos.quantity, div_cash
                ))
            }
            CorporateActionKind::FundingRate { rate_bps } => {
                if !rate_bps.is_finite() || rate_bps.abs() <= 1e-12 {
                    return None;
                }
                let signed_notional = pos.quantity * pos.market_price * unit_scale;
                let funding_cash = -signed_notional * (*rate_bps / 10_000.0);
                self.cash += funding_cash;
                self.realized_pnl += funding_cash;
                pos.realized_pnl += funding_cash;
                self.total_funding_cash += funding_cash;
                Some(format!(
                    "CorporateAction FundingRate ({sym} {rate_bps:+.2} bps on notional {:+.2}): cash {:+.2}",
                    signed_notional, funding_cash
                ))
            }
            CorporateActionKind::FuturesRoll {
                price_offset,
                next_contract,
            } => {
                if !price_offset.is_finite() {
                    return None;
                }
                let basis_shift = pos.quantity * (*price_offset) * unit_scale;
                pos.avg_cost += *price_offset;
                pos.market_price += *price_offset;
                pos.market_value += basis_shift;
                *self.open_base_cost.entry(sym.clone()).or_insert(0.0) += basis_shift;
                self.cash -= basis_shift;
                let cur_base_cost = self.open_base_cost.get(&sym).copied().unwrap_or(0.0);
                pos.unrealized_pnl = pos.market_value - cur_base_cost;
                Some(format!(
                    "CorporateAction FuturesRoll ({sym} -> {}, offset {:+.4}): basis adjusted cleanly",
                    if next_contract.is_empty() { "NEXT" } else { next_contract },
                    price_offset
                ))
            }
        }
    }

    /// Accrues daily margin-loan interest (`annual_margin_rate`) on borrowed spot cash and
    /// short-borrow fees (`annual_short_borrow_rate`) on open short spot/equity positions.
    pub fn accrue_daily_carry(
        &mut self,
        days_elapsed: u64,
        annual_margin_rate: f64,
        annual_short_borrow_rate: f64,
    ) -> f64 {
        if days_elapsed == 0 || (annual_margin_rate <= 0.0 && annual_short_borrow_rate <= 0.0) {
            return 0.0;
        }

        // Reconstruct true settled cash (excluding unfunded futures contract offsets and
        // segregating short-sale proceeds so short credits do not mask a long margin loan).
        let mut free_settled_cash = self.cash;
        let mut short_spot_notional = 0.0;

        for (sym, pos) in &self.positions {
            if pos.quantity.abs() <= 1e-12 {
                continue;
            }
            let props = self.symbols.resolve(sym);
            let base_cost = self.open_base_cost.get(sym).copied().unwrap_or(0.0);
            if props.asset_class == AssetClass::Futures {
                // Variation-margin futures do not spend/borrow upfront notional principal;
                // add back the synthetic notional cash offset plus current variation margin.
                free_settled_cash += base_cost + pos.unrealized_pnl;
            } else if pos.quantity < 0.0 {
                // Short sale proceeds are held as short collateral and accrue short-borrow carry.
                free_settled_cash -= base_cost.abs();
                short_spot_notional += pos.market_value.abs();
            }
        }

        let borrowed_margin_loan = (-free_settled_cash).max(0.0);
        let days = days_elapsed as f64;
        let margin_interest = if annual_margin_rate.is_finite() && annual_margin_rate > 0.0 {
            borrowed_margin_loan * (annual_margin_rate / 365.0) * days
        } else {
            0.0
        };
        let borrow_fee = if annual_short_borrow_rate.is_finite() && annual_short_borrow_rate > 0.0 {
            short_spot_notional * (annual_short_borrow_rate / 365.0) * days
        } else {
            0.0
        };

        let carry_cost = margin_interest + borrow_fee;
        if carry_cost > 1e-12 {
            self.cash -= carry_cost;
            self.realized_pnl -= carry_cost;
            self.total_carry_cost += carry_cost;
        }
        carry_cost
    }

    pub fn snapshot(&self, ts_ns: TimestampNs) -> PortfolioSnapshot {
        let mut holdings_value = 0.0;
        let mut unrealized_pnl = 0.0;
        let mut initial_margin_req = 0.0;
        let mut maintenance_margin_req = 0.0;

        for (sym, pos) in &self.positions {
            holdings_value += pos.market_value;
            unrealized_pnl += pos.unrealized_pnl;
            let abs_notional = pos.market_value.abs();
            if self.account_type == AccountType::Cash {
                initial_margin_req += abs_notional;
                maintenance_margin_req += abs_notional;
            } else {
                let props = self.symbols.resolve(sym);
                initial_margin_req += abs_notional * props.initial_margin_rate;
                maintenance_margin_req += abs_notional * props.maintenance_margin_rate;
            }
        }

        let equity = self.cash + holdings_value;
        let free_margin = equity - initial_margin_req;
        let margin_call = self.account_type == AccountType::Margin
            && maintenance_margin_req > 0.0
            && equity + 1e-6 < maintenance_margin_req;

        PortfolioSnapshot {
            ts_ns,
            cash: self.cash,
            equity,
            holdings_value,
            unrealized_pnl,
            realized_pnl: self.realized_pnl,
            total_fees: self.total_fees,
            positions: self.positions.clone(),
            initial_margin_req,
            maintenance_margin_req,
            free_margin,
            margin_call,
            total_carry_cost: self.total_carry_cost,
            total_dividend_cash: self.total_dividend_cash,
            total_funding_cash: self.total_funding_cash,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::extract_round_trips;
    use quantlab_core::SymbolProperties;

    #[test]
    fn position_flip_splits_fee_proportionally_and_matches_round_trips() {
        let mut acct = PortfolioAccountant::new(100_000.0);
        let mut fills = vec![
            Fill {
                fill_id: "f1".into(),
                order_id: "o1".into(),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                quantity: 10.0,
                price: 100.0,
                fee: 1.0,
                slippage: 0.0,
                ts_ns: 1_000,
                realized_pnl: 0.0,
                is_maker: false,
            },
            // Flip from +10 to -10 with 20 qty and $2.00 fee ($1.00 close, $1.00 open)
            Fill {
                fill_id: "f2".into(),
                order_id: "o2".into(),
                symbol: "AAPL".into(),
                side: OrderSide::Sell,
                quantity: 20.0,
                price: 110.0,
                fee: 2.0,
                slippage: 0.0,
                ts_ns: 2_000,
                realized_pnl: 0.0,
                is_maker: false,
            },
            // Close -10 at 105 with $1.00 fee
            Fill {
                fill_id: "f3".into(),
                order_id: "o3".into(),
                symbol: "AAPL".into(),
                side: OrderSide::Buy,
                quantity: 10.0,
                price: 105.0,
                fee: 1.0,
                slippage: 0.0,
                ts_ns: 3_000,
                realized_pnl: 0.0,
                is_maker: false,
            },
        ];

        for f in &mut fills {
            acct.apply_fill(f);
        }

        // Trade 1: +10 * (110 - 100) - 1.0 (entry) - 1.0 (half flip fee) = 98.0
        assert!((fills[1].realized_pnl - 98.0).abs() < 1e-9);
        // Trade 2: +10 * (110 - 105) - 1.0 (half flip fee) - 1.0 (exit) = 48.0
        assert!((fills[2].realized_pnl - 48.0).abs() < 1e-9);

        let rts = extract_round_trips(&fills);
        assert_eq!(rts.len(), 2);
        let rt_sum: f64 = rts.iter().map(|t| t.net_pnl).sum();
        assert!((acct.realized_pnl - rt_sum).abs() < 1e-9);
        assert!((acct.snapshot(3_000).equity - 100_000.0 - acct.realized_pnl).abs() < 1e-9);
    }

    #[test]
    fn futures_multiplier_corporate_actions_and_daily_carry_preserve_accounting_identities() {
        let reg = SymbolPropertiesRegistry::new("USD", None);
        let mut acct = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, reg);

        // 1. CME E-mini S&P 500 (ES: multiplier = 50, init_margin = 5%, maint_margin = 4.5%)
        let mut buy_es = Fill {
            fill_id: "es1".into(),
            order_id: "oes1".into(),
            symbol: "ES".into(),
            side: OrderSide::Buy,
            quantity: 1.0,
            price: 5_800.0,
            fee: 2.50,
            slippage: 0.0,
            ts_ns: 1_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct.apply_fill(&mut buy_es);
        assert!((acct.total_traded_notional - 290_000.0).abs() < 1e-6);
        let snap1 = acct.snapshot(1_000);
        assert!((snap1.initial_margin_req - 14_500.0).abs() < 1e-6);
        assert!((snap1.maintenance_margin_req - 13_050.0).abs() < 1e-6);
        assert!((snap1.equity - 99_997.50).abs() < 1e-6);
        assert!(!snap1.margin_call);

        // Futures do NOT borrow spot cash principal, so margin interest on 1 ES with $100k cash is 0!
        assert!((acct.accrue_daily_carry(5, 0.06, 0.02)).abs() < 1e-9);

        // Continuous futures roll (+25.00 pts contango into ESM26) must not create artificial PnL!
        acct.apply_corporate_action(&CorporateAction {
            symbol: "ES".into(),
            ts_ns: 2_000,
            kind: CorporateActionKind::FuturesRoll {
                price_offset: 25.0,
                next_contract: "ESM26".into(),
            },
        });
        let snap_roll = acct.snapshot(2_000);
        assert!((snap_roll.equity - 99_997.50).abs() < 1e-6);
        assert!(snap_roll.unrealized_pnl.abs() < 1e-6);

        // Mark ES +10 pts above rolled price (5835.0) => +$500.00 unrealized gain!
        let mut marks = HashMap::new();
        marks.insert("ES".into(), 5_835.0);
        acct.mark_to_market(&marks);
        let snap_m2m = acct.snapshot(3_000);
        assert!((snap_m2m.unrealized_pnl - 500.0).abs() < 1e-6);
        assert!((snap_m2m.equity - 100_497.50).abs() < 1e-6);

        // Close ES at 5835.0 => realized_pnl = +500 - 2.50 - 2.50 = +495.00
        let mut sell_es = Fill {
            fill_id: "es2".into(),
            order_id: "oes2".into(),
            symbol: "ES".into(),
            side: OrderSide::Sell,
            quantity: 1.0,
            price: 5_835.0,
            fee: 2.50,
            slippage: 0.0,
            ts_ns: 4_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct.apply_fill(&mut sell_es);
        assert!((acct.realized_pnl - 495.0).abs() < 1e-6);
        assert!((acct.snapshot(4_000).equity - 100_495.0).abs() < 1e-6);

        // 2. Equity 10-for-1 Split + Dividend + Margin Loan Carry
        let mut acct_eq = PortfolioAccountant::new(100_000.0);
        let mut buy_nvda = Fill {
            fill_id: "nv1".into(),
            order_id: "onv1".into(),
            symbol: "NVDA".into(),
            side: OrderSide::Buy,
            quantity: 150.0,
            price: 1_000.0, // $150,000 purchase on $100,000 cash => $50,000 margin loan
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 10_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct_eq.apply_fill(&mut buy_nvda);
        let pre_split = acct_eq.snapshot(10_000);
        assert!((pre_split.equity - 100_000.0).abs() < 1e-6);

        // 10-for-1 forward split: 150 shares @ $1000 -> 1500 shares @ $100, equity unchanged!
        acct_eq.apply_corporate_action(&CorporateAction {
            symbol: "NVDA".into(),
            ts_ns: 20_000,
            kind: CorporateActionKind::Split { ratio: 10.0 },
        });
        let post_split = acct_eq.snapshot(20_000);
        let nvda_pos = post_split.positions.get("NVDA").unwrap();
        assert!((nvda_pos.quantity - 1_500.0).abs() < 1e-6);
        assert!((nvda_pos.avg_cost - 100.0).abs() < 1e-6);
        assert!((post_split.equity - 100_000.0).abs() < 1e-6);

        // $0.10/share dividend on 1,500 split-adjusted shares => +$150.00 cash
        acct_eq.apply_corporate_action(&CorporateAction {
            symbol: "NVDA".into(),
            ts_ns: 30_000,
            kind: CorporateActionKind::Dividend {
                cash_per_share: 0.10,
            },
        });
        assert!((acct_eq.total_dividend_cash - 150.0).abs() < 1e-6);
        assert!((acct_eq.snapshot(30_000).equity - 100_150.0).abs() < 1e-6);

        // Margin loan is now $49,850 (-$50,000 + $150 div); accrue 365 days at 10% => $4,985.00 carry
        let carry = acct_eq.accrue_daily_carry(365, 0.10, 0.0);
        assert!((carry - 4_985.0).abs() < 1e-6);
        assert!((acct_eq.snapshot(40_000).equity - (100_150.0 - 4_985.0)).abs() < 1e-6);

        // 3. Crypto Perpetual Funding Rate (+1.00 bps paid by longs)
        let mut reg_perp = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Crypto));
        reg_perp.upsert(SymbolProperties::preset_for("BTCUSDT"));
        let mut acct_perp =
            PortfolioAccountant::with_config(50_000.0, AccountType::Margin, reg_perp);
        let mut buy_btc = Fill {
            fill_id: "b1".into(),
            order_id: "ob1".into(),
            symbol: "BTCUSDT".into(),
            side: OrderSide::Buy,
            quantity: 1.0,
            price: 60_000.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 50_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct_perp.apply_fill(&mut buy_btc);
        acct_perp.apply_corporate_action(&CorporateAction {
            symbol: "BTCUSDT".into(),
            ts_ns: 60_000,
            kind: CorporateActionKind::FundingRate { rate_bps: 1.0 },
        });
        assert!((acct_perp.total_funding_cash - (-6.0)).abs() < 1e-6);
        assert!((acct_perp.snapshot(60_000).equity - 49_994.0).abs() < 1e-6);
    }
}
