use quantlab_core::{Fill, OrderSide, PortfolioSnapshot, Position, TimestampNs};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone)]
pub struct PortfolioAccountant {
    pub initial_cash: f64,
    pub cash: f64,
    pub total_fees: f64,
    pub total_slippage: f64,
    pub realized_pnl: f64,
    pub positions: BTreeMap<String, Position>,
    pub total_traded_notional: f64,
    /// Unamortized opening fees per open position so realized PnL matches FIFO round-trips
    /// even across partial closes and position flips.
    open_fee_cost: HashMap<String, f64>,
}

impl PortfolioAccountant {
    pub fn new(initial_cash: f64) -> Self {
        Self {
            initial_cash,
            cash: initial_cash,
            total_fees: 0.0,
            total_slippage: 0.0,
            realized_pnl: 0.0,
            positions: BTreeMap::new(),
            total_traded_notional: 0.0,
            open_fee_cost: HashMap::new(),
        }
    }

    pub fn apply_fill(&mut self, fill: &mut Fill) {
        let sym = fill.symbol.to_uppercase();
        let signed_qty = match fill.side {
            OrderSide::Buy => fill.quantity,
            OrderSide::Sell => -fill.quantity,
        };
        let notional = fill.quantity * fill.price;
        self.total_traded_notional += notional;
        self.total_fees += fill.fee;
        self.total_slippage += fill.slippage;

        // Cash impact: buying spends cash, selling adds cash; fee always deducted.
        self.cash -= signed_qty * fill.price + fill.fee;

        let pos = self.positions.entry(sym.clone()).or_insert_with(|| Position {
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
        } else if old_qty.signum() == signed_qty.signum() {
            // Adding to existing position
            let total_cost = old_qty.abs() * pos.avg_cost + fill.quantity * fill.price;
            pos.quantity = new_qty;
            pos.avg_cost = total_cost / new_qty.abs();
            *self.open_fee_cost.entry(sym.clone()).or_insert(0.0) += fill.fee;
        } else {
            // Reducing or flipping position: split fees proportionally by closed / fill.quantity.
            let closed = old_qty.abs().min(fill.quantity);
            let pnl_per_unit = if old_qty > 0.0 {
                fill.price - pos.avg_cost
            } else {
                pos.avg_cost - fill.price
            };
            let close_fee_share = if fill.quantity > 1e-12 {
                fill.fee * (closed / fill.quantity)
            } else {
                0.0
            };
            let prev_open_fee = self.open_fee_cost.get(&sym).copied().unwrap_or(0.0);
            let entry_fee_share = if old_qty.abs() > 1e-12 {
                prev_open_fee * (closed / old_qty.abs())
            } else {
                0.0
            };
            trade_realized = closed * pnl_per_unit - close_fee_share - entry_fee_share;
            pos.realized_pnl += trade_realized;
            self.realized_pnl += trade_realized;

            if new_qty.abs() < 1e-12 {
                pos.quantity = 0.0;
                pos.avg_cost = 0.0;
                self.open_fee_cost.remove(&sym);
            } else if new_qty.signum() == old_qty.signum() {
                pos.quantity = new_qty;
                self.open_fee_cost
                    .insert(sym.clone(), prev_open_fee - entry_fee_share);
            } else {
                // Flipped across zero: carry the remaining opening portion of fill.fee into the new position.
                pos.quantity = new_qty;
                pos.avg_cost = fill.price;
                self.open_fee_cost
                    .insert(sym.clone(), fill.fee - close_fee_share);
            }
        }

        fill.realized_pnl = trade_realized;
        pos.market_price = fill.price;
        pos.market_value = pos.quantity * fill.price;
        pos.unrealized_pnl = if pos.quantity.abs() > 1e-12 {
            (fill.price - pos.avg_cost) * pos.quantity
        } else {
            0.0
        };

        if pos.quantity.abs() < 1e-12 {
            self.positions.remove(&sym);
            self.open_fee_cost.remove(&sym);
        }
    }

    pub fn mark_to_market(&mut self, prices: &HashMap<String, f64>) {
        for (sym, pos) in self.positions.iter_mut() {
            if let Some(&px) = prices.get(sym) {
                pos.market_price = px;
                pos.market_value = pos.quantity * px;
                pos.unrealized_pnl = (px - pos.avg_cost) * pos.quantity;
            }
        }
    }

    pub fn snapshot(&self, ts_ns: TimestampNs) -> PortfolioSnapshot {
        let mut holdings_value = 0.0;
        let mut unrealized_pnl = 0.0;
        for pos in self.positions.values() {
            holdings_value += pos.market_value;
            unrealized_pnl += pos.unrealized_pnl;
        }
        PortfolioSnapshot {
            ts_ns,
            cash: self.cash,
            equity: self.cash + holdings_value,
            holdings_value,
            unrealized_pnl,
            realized_pnl: self.realized_pnl,
            total_fees: self.total_fees,
            positions: self.positions.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analytics::extract_round_trips;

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
}
