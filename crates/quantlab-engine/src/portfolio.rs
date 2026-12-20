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
        } else if old_qty.signum() == signed_qty.signum() {
            // Adding to existing position
            let total_cost = old_qty.abs() * pos.avg_cost + fill.quantity * fill.price;
            pos.quantity = new_qty;
            pos.avg_cost = total_cost / new_qty.abs();
        } else {
            // Reducing or flipping position
            let closed = old_qty.abs().min(fill.quantity);
            let pnl_per_unit = if old_qty > 0.0 {
                fill.price - pos.avg_cost
            } else {
                pos.avg_cost - fill.price
            };
            trade_realized = closed * pnl_per_unit - fill.fee;
            pos.realized_pnl += trade_realized;
            self.realized_pnl += trade_realized;

            if new_qty.abs() < 1e-12 {
                pos.quantity = 0.0;
                pos.avg_cost = 0.0;
            } else if new_qty.signum() == old_qty.signum() {
                pos.quantity = new_qty;
            } else {
                // Flipped across zero
                pos.quantity = new_qty;
                pos.avg_cost = fill.price;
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
