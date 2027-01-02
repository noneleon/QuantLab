use chrono::NaiveDate;
use quantlab_core::{
    AccountType, AssetClass, CorporateAction, CorporateActionKind, ExchangeCalendar, Fill,
    MarginModel, OrderSide, PortfolioSnapshot, Position, SymbolPropertiesRegistry, TaxLot,
    TaxLotMethod, TimestampNs,
};
use std::collections::{BTreeMap, HashMap, VecDeque};

const NS_PER_DAY_I64: i64 = 86_400_000_000_000;

#[derive(Debug, Clone)]
struct PendingDividend {
    symbol: String,
    quote_ccy: String,
    pay_ts_ns: TimestampNs,
    net_amount_quote: f64,
}

#[derive(Debug, Clone)]
pub struct PortfolioAccountant {
    pub initial_cash: f64,
    pub base_currency: String,
    /// Total base-currency-equivalent cash (`sum_c cash_balances[c] * fx_rate_to_base(c)`).
    /// Always kept synchronized with `cash_balances` for full backward compatibility.
    pub cash: f64,
    /// Native per-currency settled cash ledger (e.g. `{"USD": 100000.0, "EUR": -1000.0}`).
    pub cash_balances: BTreeMap<String, f64>,
    pub auto_fx_sweep: bool,
    pub fx_spread_bps: f64,
    pub fx_borrow_apr_bps: f64,
    pub account_type: AccountType,
    pub margin_model: MarginModel,
    pub collateral_haircuts: BTreeMap<String, f64>,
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
    /// Latest implied volatility per option contract symbol (fallback 0.30 if unavailable).
    pub option_vols: HashMap<String, f64>,
    /// Latest underlying spot price per symbol for option Greeks and SPAN stress revaluation.
    pub spot_prices: HashMap<String, f64>,
    /// Scheduled discrete cash dividends per underlying symbol (`[(ex_date_ts_ns, cash_per_share)]`).
    pub scheduled_dividends: HashMap<String, Vec<(TimestampNs, f64)>>,
    /// Annualized risk-free rate used for BSM/BAW Greeks and stress revaluation (default 0.045).
    pub risk_free_rate: f64,
    /// Exchange calendar used for settlement, lunch breaks, PDT 5-business-day windows, and Reg-T EOD checks.
    pub exchange_calendar: ExchangeCalendar,
    pub enforce_t1_settlement: bool,
    pub allow_unsettled_buys: bool,
    pub enforce_gfv_block: bool,
    pub enforce_pdt: bool,
    /// Pending T+1 unsettled equity sale proceeds: `(settlement_date, amount_in_base)`.
    pub unsettled_cash_queue: Vec<(NaiveDate, f64)>,
    /// Equity lots funded by unsettled T+1 proceeds: `symbol -> Vec<(settlement_date, qty)>`.
    unsettled_bought_lots: HashMap<String, Vec<(NaiveDate, f64)>>,
    /// Intraday equity openings tracked per symbol for FINRA PDT round-trip detection.
    intraday_opened_today: HashMap<String, (NaiveDate, f64)>,
    /// Dates of US equity/option day trades executed within the rolling 5-business-day window.
    pub day_trade_dates: Vec<NaiveDate>,
    pub prior_close_equity: f64,
    last_marked_equity: f64,
    last_equity_date: Option<NaiveDate>,
    pub pdt_flagged: bool,
    pub reg_t_margin_call: bool,
    /// Tax-lot cost-basis method (`AverageCost` default keeps existing blended behavior).
    pub tax_lot_method: TaxLotMethod,
    pub enable_wash_sale_tracking: bool,
    pub enable_drip: bool,
    pub dividend_withholding_tax_rate: f64,
    pub tax_lots: HashMap<String, VecDeque<TaxLot>>,
    next_lot_id: u64,
    pub short_term_realized_gains: f64,
    pub long_term_realized_gains: f64,
    pub disallowed_wash_sale_loss: f64,
    /// Recent realized tax losses eligible for 30-day Wash-Sale matching:
    /// `(loss_ts_ns, remaining_qty, loss_per_unit_base, original_holding_start_ts_ns)`.
    recent_loss_sales: HashMap<String, Vec<(TimestampNs, f64, f64, TimestampNs)>>,
    /// China A-Share (`SseSzse`) same-day buy lock: `symbol -> (trade_date, locked_qty)`.
    t1_locked_buy_qty: HashMap<String, (NaiveDate, f64)>,
    /// Accrued net dividend receivables by quote currency pending Pay-Date settlement.
    pub dividend_receivable: BTreeMap<String, f64>,
    pending_dividends: Vec<PendingDividend>,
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
        let base_currency = if symbols.base_currency.trim().is_empty() {
            "USD".to_string()
        } else {
            symbols.base_currency.trim().to_uppercase()
        };
        let mut cash_balances = BTreeMap::new();
        cash_balances.insert(base_currency.clone(), initial_cash);
        Self {
            initial_cash,
            base_currency,
            cash: initial_cash,
            cash_balances,
            auto_fx_sweep: account_type == AccountType::Cash,
            fx_spread_bps: 2.0,
            fx_borrow_apr_bps: 0.0,
            account_type,
            margin_model: MarginModel::RegTStandard,
            collateral_haircuts: BTreeMap::new(),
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
            option_vols: HashMap::new(),
            spot_prices: HashMap::new(),
            scheduled_dividends: HashMap::new(),
            risk_free_rate: 0.045,
            exchange_calendar: ExchangeCalendar::Nyse,
            enforce_t1_settlement: false,
            allow_unsettled_buys: true,
            enforce_gfv_block: false,
            enforce_pdt: false,
            unsettled_cash_queue: Vec::new(),
            unsettled_bought_lots: HashMap::new(),
            intraday_opened_today: HashMap::new(),
            day_trade_dates: Vec::new(),
            prior_close_equity: initial_cash,
            last_marked_equity: initial_cash,
            last_equity_date: None,
            pdt_flagged: false,
            reg_t_margin_call: false,
            tax_lot_method: TaxLotMethod::AverageCost,
            enable_wash_sale_tracking: false,
            enable_drip: false,
            dividend_withholding_tax_rate: 0.0,
            tax_lots: HashMap::new(),
            next_lot_id: 1,
            short_term_realized_gains: 0.0,
            long_term_realized_gains: 0.0,
            disallowed_wash_sale_loss: 0.0,
            recent_loss_sales: HashMap::new(),
            t1_locked_buy_qty: HashMap::new(),
            dividend_receivable: BTreeMap::new(),
            pending_dividends: Vec::new(),
        }
    }

    pub fn with_equity_rules(
        mut self,
        calendar: ExchangeCalendar,
        enforce_t1_settlement: bool,
        allow_unsettled_buys: bool,
        enforce_gfv_block: bool,
        enforce_pdt: bool,
    ) -> Self {
        self.exchange_calendar = calendar;
        self.enforce_t1_settlement = enforce_t1_settlement;
        self.allow_unsettled_buys = allow_unsettled_buys;
        self.enforce_gfv_block = enforce_gfv_block;
        self.enforce_pdt = enforce_pdt;
        self
    }

    pub fn with_margin_model(
        mut self,
        margin_model: MarginModel,
        collateral_haircuts: BTreeMap<String, f64>,
    ) -> Self {
        self.margin_model = margin_model;
        self.collateral_haircuts = collateral_haircuts;
        self
    }

    pub fn set_scheduled_dividends_from_actions(&mut self, actions: &[CorporateAction]) {
        self.scheduled_dividends.clear();
        for act in actions {
            if let CorporateActionKind::Dividend { cash_per_share, .. } = &act.kind {
                if *cash_per_share > 0.0 && cash_per_share.is_finite() {
                    self.scheduled_dividends
                        .entry(act.symbol.trim().to_uppercase())
                        .or_default()
                        .push((act.ts_ns, *cash_per_share));
                }
            }
        }
    }

    /// Re-prices an option contract accounting for any scheduled discrete cash dividends on its underlying.
    pub fn theoretical_option_price(
        &self,
        spec: &quantlab_core::OptionSpec,
        spot: f64,
        eval_ts_ns: TimestampNs,
        sigma: f64,
        dividend_yield: f64,
    ) -> f64 {
        let divs = self
            .scheduled_dividends
            .get(&spec.underlying.to_uppercase())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        quantlab_core::option_price_with_dividends(
            spot,
            spec.strike,
            eval_ts_ns,
            spec.expiry_ts_ns,
            self.risk_free_rate,
            dividend_yield,
            sigma,
            spec.right,
            spec.exercise_style,
            divs,
        )
    }

    pub fn with_tax_and_dividend_options(
        mut self,
        tax_lot_method: TaxLotMethod,
        enable_wash_sale_tracking: bool,
        enable_drip: bool,
        dividend_withholding_tax_rate: f64,
    ) -> Self {
        self.tax_lot_method = tax_lot_method;
        self.enable_wash_sale_tracking = enable_wash_sale_tracking;
        self.enable_drip = enable_drip;
        self.dividend_withholding_tax_rate = dividend_withholding_tax_rate.clamp(0.0, 0.99);
        self
    }

    pub fn with_fx_options(
        mut self,
        auto_fx_sweep: bool,
        fx_spread_bps: f64,
        fx_borrow_apr_bps: f64,
    ) -> Self {
        self.auto_fx_sweep = auto_fx_sweep || self.account_type == AccountType::Cash;
        self.fx_spread_bps = if fx_spread_bps.is_finite() && fx_spread_bps >= 0.0 {
            fx_spread_bps
        } else {
            2.0
        };
        self.fx_borrow_apr_bps = if fx_borrow_apr_bps.is_finite() && fx_borrow_apr_bps >= 0.0 {
            fx_borrow_apr_bps
        } else {
            0.0
        };
        self
    }

    pub fn unsettled_cash_total(&self) -> f64 {
        self.unsettled_cash_queue.iter().map(|(_, amt)| *amt).sum()
    }

    pub fn total_dividend_receivable_in_base(&self) -> f64 {
        let mut sum = 0.0;
        for (ccy, &amt) in &self.dividend_receivable {
            sum += amt * self.fx_rate_for_ccy(ccy);
        }
        sum
    }

    /// Returns shares of `symbol` locked by China A-Share (`SseSzse`) T+1 same-day buy rules.
    pub fn a_share_t1_locked_qty(&self, symbol: &str, ts_ns: TimestampNs) -> f64 {
        if self.exchange_calendar != ExchangeCalendar::SseSzse || ts_ns <= 0 {
            return 0.0;
        }
        let today = self.exchange_calendar.session_date(ts_ns);
        let sym = symbol.trim().to_uppercase();
        self.t1_locked_buy_qty
            .get(&sym)
            .filter(|(d, q)| *d == today && *q > 1e-9)
            .map(|(_, q)| *q)
            .unwrap_or(0.0)
    }

    pub fn available_to_sell_qty(&self, symbol: &str, ts_ns: TimestampNs) -> f64 {
        let sym = symbol.trim().to_uppercase();
        let pos_qty = self
            .positions
            .get(&sym)
            .map(|p| p.quantity.max(0.0))
            .unwrap_or(0.0);
        let locked = self.a_share_t1_locked_qty(&sym, ts_ns);
        (pos_qty - locked).max(0.0)
    }

    fn execute_drip_reinvestment(
        &mut self,
        symbol: &str,
        quote_ccy: &str,
        net_amount_quote: f64,
        mark_price: f64,
        ts_ns: TimestampNs,
    ) -> Option<String> {
        if !self.enable_drip || net_amount_quote <= 1e-9 || mark_price <= 1e-9 {
            self.apply_cash_delta_in_ccy(quote_ccy, net_amount_quote);
            return None;
        }
        let props = self.symbols.resolve(symbol);
        let mult = props.contract_multiplier.max(1e-12);
        let raw_shares = net_amount_quote / (mark_price * mult);
        let buy_shares = if props.allow_fractional {
            ((raw_shares * 10_000.0).floor()) / 10_000.0
        } else {
            props.quantize_qty_toward_zero(raw_shares)
        };
        if buy_shares <= 1e-9 {
            self.apply_cash_delta_in_ccy(quote_ccy, net_amount_quote);
            return None;
        }
        let cost_quote = buy_shares * mark_price * mult;
        let leftover_quote = (net_amount_quote - cost_quote).max(0.0);
        let fx = self.fx_rate_for_ccy(quote_ccy).max(1e-12);
        let cost_base = cost_quote * fx;
        if leftover_quote > 1e-9 {
            self.apply_cash_delta_in_ccy(quote_ccy, leftover_quote);
        }
        if let Some(pos) = self.positions.get_mut(symbol) {
            let new_qty = pos.quantity + buy_shares;
            let total_notional = pos.quantity * pos.avg_cost + buy_shares * mark_price;
            pos.quantity = new_qty;
            pos.avg_cost = total_notional / new_qty.max(1e-12);
            pos.market_price = mark_price;
            pos.market_value = new_qty * mark_price * mult * fx;
            *self.open_base_cost.entry(symbol.to_string()).or_insert(0.0) += cost_base;
            pos.unrealized_pnl = pos.market_value
                - self
                    .open_base_cost
                    .get(symbol)
                    .copied()
                    .unwrap_or(cost_base);
        }
        if self.tax_lot_method != TaxLotMethod::AverageCost || self.enable_wash_sale_tracking {
            let lot_id = self.next_lot_id;
            self.next_lot_id += 1;
            self.tax_lots
                .entry(symbol.to_string())
                .or_default()
                .push_back(TaxLot {
                    lot_id,
                    open_ts_ns: ts_ns,
                    holding_period_start_ts_ns: ts_ns,
                    quantity: buy_shares,
                    unit_cost: mark_price,
                    unit_cost_base: mark_price * mult * fx,
                    open_fee: 0.0,
                    wash_sale_basis_adj: 0.0,
                });
        }
        Some(format!(
            "[DRIP] {symbol} reinvested {cost_quote:.2} {quote_ccy} -> +{buy_shares:.4} shares @ {mark_price:.4} (cash residual {leftover_quote:.2} {quote_ccy})"
        ))
    }

    /// Settles matured Pay-Date dividends into cash balances or automatic `DRIP` shares.
    pub fn settle_due_dividends(
        &mut self,
        ts_ns: TimestampNs,
        prices: Option<&HashMap<String, f64>>,
    ) -> Vec<String> {
        let mut logs = Vec::new();
        if self.pending_dividends.is_empty() {
            return logs;
        }
        let mut remaining = Vec::new();
        let mut due = Vec::new();
        for pd in self.pending_dividends.drain(..) {
            if pd.pay_ts_ns <= ts_ns {
                due.push(pd);
            } else {
                remaining.push(pd);
            }
        }
        self.pending_dividends = remaining;

        for pd in due {
            if let Some(entry) = self.dividend_receivable.get_mut(&pd.quote_ccy) {
                *entry -= pd.net_amount_quote;
                if entry.abs() <= 1e-9 {
                    self.dividend_receivable.remove(&pd.quote_ccy);
                }
            }
            let mark_px = prices
                .and_then(|p| p.get(&pd.symbol).copied())
                .or_else(|| self.positions.get(&pd.symbol).map(|p| p.market_price))
                .unwrap_or(0.0);
            if let Some(msg) = self.execute_drip_reinvestment(
                &pd.symbol,
                &pd.quote_ccy,
                pd.net_amount_quote,
                mark_px,
                ts_ns,
            ) {
                logs.push(msg);
            } else {
                logs.push(format!(
                    "[DIVIDEND_PAY] {} settled net {:.2} {} from receivable to cash",
                    pd.symbol, pd.net_amount_quote, pd.quote_ccy
                ));
            }
        }
        logs
    }

    /// Rolls the exchange trade date forward, settles matured T+1 cash proceeds and Pay-Date
    /// dividends, clears prior-day A-share T+1 sell locks, and prunes the rolling 5-day PDT window.
    pub fn settle_due_cash(&mut self, ts_ns: TimestampNs) {
        if ts_ns <= 0 {
            return;
        }
        let today = self.exchange_calendar.session_date(ts_ns);
        if let Some(prev) = self.last_equity_date {
            if today > prev {
                self.prior_close_equity = self.last_marked_equity;
                self.intraday_opened_today.clear();
                self.t1_locked_buy_qty.retain(|_, (d, _)| *d >= today);
            }
        }
        self.last_equity_date = Some(today);
        let _ = self.settle_due_dividends(ts_ns, None);
        if !self.unsettled_cash_queue.is_empty() {
            self.unsettled_cash_queue
                .retain(|(settle_dt, amt)| *settle_dt > today && *amt > 1e-9);
        }
        if !self.unsettled_bought_lots.is_empty() {
            self.unsettled_bought_lots.retain(|_, lots| {
                lots.retain(|(settle_dt, q)| *settle_dt > today && *q > 1e-9);
                !lots.is_empty()
            });
        }
        if !self.day_trade_dates.is_empty() {
            let mut cutoff = today;
            for _ in 0..4 {
                cutoff = self.exchange_calendar.prev_trading_day(cutoff);
            }
            self.day_trade_dates.retain(|&d| d >= cutoff);
        }
        // Prune wash-sale loss records older than 30 calendar days.
        if !self.recent_loss_sales.is_empty() {
            let cutoff_ns = ts_ns.saturating_sub(30 * NS_PER_DAY_I64);
            self.recent_loss_sales.retain(|_, v| {
                v.retain(|(lts, q, _, _)| *lts >= cutoff_ns && *q > 1e-9);
                !v.is_empty()
            });
        }
    }

    /// Returns `true` if selling `sell_qty` of `symbol` at `ts_ns` would liquidate shares
    /// purchased with unsettled T+1 proceeds before cash settlement (Good-Faith Violation).
    pub fn would_cause_gfv(&self, symbol: &str, sell_qty: f64, ts_ns: TimestampNs) -> bool {
        if !self.enforce_t1_settlement || self.account_type != AccountType::Cash {
            return false;
        }
        let sym = symbol.trim().to_uppercase();
        let today = self.exchange_calendar.session_date(ts_ns);
        let Some(lots) = self.unsettled_bought_lots.get(&sym) else {
            return false;
        };
        let unsettled_qty: f64 = lots
            .iter()
            .filter(|(d, _)| *d > today)
            .map(|(_, q)| *q)
            .sum();
        if unsettled_qty <= 1e-9 {
            return false;
        }
        let cur_qty = self
            .positions
            .get(&sym)
            .map(|p| p.quantity.max(0.0))
            .unwrap_or(0.0);
        let settled_qty = (cur_qty - unsettled_qty).max(0.0);
        sell_qty > settled_qty + 1e-9
    }

    pub fn day_trades_in_5d(&self, ts_ns: TimestampNs) -> u32 {
        if self.day_trade_dates.is_empty() {
            return 0;
        }
        let today = self.exchange_calendar.session_date(ts_ns);
        let mut cutoff = today;
        for _ in 0..4 {
            cutoff = self.exchange_calendar.prev_trading_day(cutoff);
        }
        self.day_trade_dates
            .iter()
            .filter(|&&d| d >= cutoff && d <= today)
            .count() as u32
    }

    /// Checks Reg-T 2x overnight maintenance requirement across equities/options at RTH close.
    pub fn check_reg_t_eod(&mut self, _ts_ns: TimestampNs) -> Option<String> {
        if self.account_type != AccountType::Margin {
            self.reg_t_margin_call = false;
            return None;
        }
        let mut gross_equity_notional = 0.0;
        let mut holdings_val = 0.0;
        for (sym, pos) in &self.positions {
            holdings_val += pos.market_value;
            let props = self.symbols.resolve(sym);
            if matches!(
                props.asset_class,
                AssetClass::Equity | AssetClass::OptionContract
            ) {
                gross_equity_notional += pos.market_value.abs();
            }
        }
        let equity = self.total_cash_in_base() + holdings_val;
        if equity > 0.0 && gross_equity_notional > 2.0 * equity + 1e-6 {
            self.reg_t_margin_call = true;
            Some(format!(
                "[REG_T_CALL] Overnight equity exposure ${gross_equity_notional:.2} exceeds 2x Reg-T limit (${:.2})",
                2.0 * equity
            ))
        } else {
            self.reg_t_margin_call = false;
            None
        }
    }

    pub fn fx_rate_for_ccy(&self, currency: &str) -> f64 {
        let cur = currency.trim().to_uppercase();
        if cur.is_empty()
            || cur == self.base_currency
            || (self.base_currency == "USD" && matches!(cur.as_str(), "USDT" | "USDC"))
        {
            return 1.0;
        }
        self.symbols
            .fx_rates_to_base
            .get(&cur)
            .copied()
            .filter(|r| r.is_finite() && *r > 0.0)
            .unwrap_or(1.0)
    }

    pub fn total_cash_in_base(&self) -> f64 {
        let mut total = 0.0;
        for (ccy, &bal) in &self.cash_balances {
            total += bal * self.fx_rate_for_ccy(ccy);
        }
        total
    }

    pub fn sync_base_cash_cache(&mut self) {
        self.cash = self.total_cash_in_base();
    }

    pub fn set_fx_rate(&mut self, currency: &str, rate_to_base: f64) {
        self.symbols.set_fx_rate_to_base(currency, rate_to_base);
        self.sync_base_cash_cache();
    }

    pub fn set_base_cash(&mut self, amount: f64) {
        self.cash_balances.clear();
        self.cash_balances
            .insert(self.base_currency.clone(), amount);
        self.cash = amount;
    }

    pub fn reset_cash_balances(&mut self, balances: BTreeMap<String, f64>) {
        if balances.is_empty() {
            return;
        }
        self.cash_balances.clear();
        for (ccy, bal) in balances {
            let norm = ccy.trim().to_uppercase();
            if !norm.is_empty() && bal.is_finite() {
                *self.cash_balances.entry(norm).or_insert(0.0) += bal;
            }
        }
        self.sync_base_cash_cache();
    }

    /// Settles a cash delta directly into `currency`'s bucket. When `currency != base_currency`
    /// and a negative balance arises in `AccountType::Cash` or when `auto_fx_sweep` is enabled,
    /// the deficit is automatically swept against `base_currency` at `fx_rate_to_base` with
    /// `fx_spread_bps` friction.
    pub fn apply_cash_delta_in_ccy(&mut self, currency: &str, delta_ccy: f64) {
        if !delta_ccy.is_finite() || delta_ccy == 0.0 {
            return;
        }
        let ccy = {
            let raw = currency.trim().to_uppercase();
            if raw.is_empty() {
                self.base_currency.clone()
            } else {
                raw
            }
        };
        let entry = self.cash_balances.entry(ccy.clone()).or_insert(0.0);
        *entry += delta_ccy;
        let bal_after = *entry;

        let should_sweep = (self.account_type == AccountType::Cash || self.auto_fx_sweep)
            && ccy != self.base_currency
            && bal_after < -1e-12;
        if should_sweep {
            let deficit = -bal_after;
            let fx = self.fx_rate_for_ccy(&ccy);
            let base_cost = deficit * fx;
            let sweep_fee = base_cost * (self.fx_spread_bps.max(0.0) / 10_000.0);
            self.cash_balances.remove(&ccy);
            *self
                .cash_balances
                .entry(self.base_currency.clone())
                .or_insert(0.0) -= base_cost + sweep_fee;
            self.total_fees += sweep_fee;
            self.realized_pnl -= sweep_fee;
        } else if ccy != self.base_currency && bal_after.abs() <= 1e-12 {
            self.cash_balances.remove(&ccy);
        }

        self.sync_base_cash_cache();
    }

    pub fn apply_fill(&mut self, fill: &mut Fill) {
        self.settle_due_cash(fill.ts_ns);
        let cash_before = self.total_cash_in_base();
        let unsettled_before = self.unsettled_cash_total();
        let sym = fill.symbol.to_uppercase();
        self.symbols.update_fx_from_market_price(&sym, fill.price);
        let props = self.symbols.resolve(&sym);
        let quote_ccy = props.quote_currency.clone();
        let fx = self.fx_rate_for_ccy(&quote_ccy).max(1e-12);
        let mult = props.contract_multiplier;
        let unit_scale = mult * fx;

        let signed_qty = match fill.side {
            OrderSide::Buy => fill.quantity,
            OrderSide::Sell => -fill.quantity,
        };
        let notional = fill.quantity * fill.price * unit_scale;
        let signed_fill_base = signed_qty * fill.price * unit_scale;
        let signed_fill_quote = signed_qty * fill.price * mult;
        let fee_quote = if fx > 1e-12 { fill.fee / fx } else { fill.fee };
        self.total_traded_notional += notional;
        self.total_fees += fill.fee;
        self.total_slippage += fill.slippage;

        // Settle notional and fee directly in the instrument's quote currency.
        self.apply_cash_delta_in_ccy(&quote_ccy, -(signed_fill_quote + fee_quote));

        if self.enforce_t1_settlement
            && self.account_type == AccountType::Cash
            && props.asset_class == AssetClass::Equity
            && fill.ts_ns > 0
        {
            let trade_date = self.exchange_calendar.session_date(fill.ts_ns);
            match fill.side {
                OrderSide::Sell => {
                    let settle_date = self.exchange_calendar.next_trading_day(trade_date);
                    let net_proceeds = (notional - fill.fee).max(0.0);
                    if net_proceeds > 1e-9 {
                        self.unsettled_cash_queue.push((settle_date, net_proceeds));
                    }
                }
                OrderSide::Buy if self.allow_unsettled_buys => {
                    let settled_before = (cash_before - unsettled_before).max(0.0);
                    let buy_cost = notional + fill.fee;
                    if buy_cost > settled_before + 1e-6 && unsettled_before > 1e-9 {
                        let earliest = self
                            .unsettled_cash_queue
                            .iter()
                            .filter(|(d, _)| *d > trade_date)
                            .map(|(d, _)| *d)
                            .min()
                            .unwrap_or_else(|| self.exchange_calendar.next_trading_day(trade_date));
                        let unfunded_ratio =
                            ((buy_cost - settled_before) / buy_cost.max(1e-9)).clamp(0.0, 1.0);
                        let u_qty = (fill.quantity * unfunded_ratio).max(0.0);
                        if u_qty > 1e-9 {
                            self.unsettled_bought_lots
                                .entry(sym.clone())
                                .or_default()
                                .push((earliest, u_qty));
                        }
                    }
                }
                _ => {}
            }
        }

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

        // Track China A-Share (SSE/SZSE) same-day buy lock (T+1 sellable starting next trading day).
        if self.exchange_calendar == ExchangeCalendar::SseSzse
            && props.asset_class == AssetClass::Equity
            && fill.side == OrderSide::Buy
            && fill.ts_ns > 0
        {
            let today = self.exchange_calendar.session_date(fill.ts_ns);
            let entry = self
                .t1_locked_buy_qty
                .entry(sym.clone())
                .or_insert((today, 0.0));
            if entry.0 != today {
                *entry = (today, fill.quantity);
            } else {
                entry.1 += fill.quantity;
            }
        }

        let old_qty = pos.quantity;
        let new_qty = old_qty + signed_qty;
        let mut trade_realized = 0.0;
        let use_tax_lots =
            self.tax_lot_method != TaxLotMethod::AverageCost || self.enable_wash_sale_tracking;

        // Helper: allocate any recent 30-day realized loss into an incoming replacement lot.
        let mut ws_adj_total = 0.0_f64;
        let mut ws_holding_start = fill.ts_ns;
        if self.enable_wash_sale_tracking
            && fill.side == OrderSide::Buy
            && fill.quantity > 1e-12
            && fill.ts_ns > 0
        {
            let cutoff_ns = fill.ts_ns.saturating_sub(30 * NS_PER_DAY_I64);
            let mut rem_buy = fill.quantity;
            if let Some(losses) = self.recent_loss_sales.get_mut(&sym) {
                for (loss_ts, rem_loss_qty, loss_per_unit, orig_hold_ts) in losses.iter_mut() {
                    if *loss_ts < cutoff_ns || *rem_loss_qty <= 1e-12 || rem_buy <= 1e-12 {
                        continue;
                    }
                    let matched = rem_buy.min(*rem_loss_qty);
                    *rem_loss_qty -= matched;
                    rem_buy -= matched;
                    ws_adj_total += matched * (*loss_per_unit);
                    if *orig_hold_ts < ws_holding_start {
                        ws_holding_start = *orig_hold_ts;
                    }
                }
                losses.retain(|(lts, q, _, _)| *lts >= cutoff_ns && *q > 1e-9);
            }
            if ws_adj_total > 1e-9 {
                self.disallowed_wash_sale_loss += ws_adj_total;
            }
        }

        if old_qty.abs() < 1e-12 {
            pos.quantity = new_qty;
            pos.avg_cost = fill.price;
            self.open_fee_cost.insert(sym.clone(), fill.fee);
            self.open_base_cost.insert(sym.clone(), signed_fill_base);
            if use_tax_lots {
                let lot_id = self.next_lot_id;
                self.next_lot_id += 1;
                let ws_per_unit = if fill.quantity > 1e-12 {
                    ws_adj_total / fill.quantity
                } else {
                    0.0
                };
                let q = self.tax_lots.entry(sym.clone()).or_default();
                q.clear();
                q.push_back(TaxLot {
                    lot_id,
                    open_ts_ns: fill.ts_ns,
                    holding_period_start_ts_ns: ws_holding_start,
                    quantity: fill.quantity,
                    unit_cost: fill.price,
                    unit_cost_base: fill.price * unit_scale,
                    open_fee: fill.fee,
                    wash_sale_basis_adj: ws_per_unit,
                });
            }
        } else if old_qty.signum() == signed_qty.signum() {
            // Adding to existing position
            let total_cost = old_qty.abs() * pos.avg_cost + fill.quantity * fill.price;
            pos.quantity = new_qty;
            pos.avg_cost = total_cost / new_qty.abs();
            *self.open_fee_cost.entry(sym.clone()).or_insert(0.0) += fill.fee;
            *self.open_base_cost.entry(sym.clone()).or_insert(0.0) += signed_fill_base;
            if use_tax_lots {
                let lot_id = self.next_lot_id;
                self.next_lot_id += 1;
                let ws_per_unit = if fill.quantity > 1e-12 {
                    ws_adj_total / fill.quantity
                } else {
                    0.0
                };
                self.tax_lots
                    .entry(sym.clone())
                    .or_default()
                    .push_back(TaxLot {
                        lot_id,
                        open_ts_ns: fill.ts_ns,
                        holding_period_start_ts_ns: ws_holding_start,
                        quantity: fill.quantity,
                        unit_cost: fill.price,
                        unit_cost_base: fill.price * unit_scale,
                        open_fee: fill.fee,
                        wash_sale_basis_adj: ws_per_unit,
                    });
            }
        } else if use_tax_lots {
            // Lot-specific FIFO / LIFO / HIFO depletion with ST/LT classification and Wash-Sale tracking.
            let closed = old_qty.abs().min(fill.quantity);
            let close_fee_share = if fill.quantity > 1e-12 {
                fill.fee * (closed / fill.quantity)
            } else {
                0.0
            };
            let mut rem_close = closed;
            let mut total_closed_base_cost = 0.0;
            let mut total_entry_fee = 0.0;
            let lots = self.tax_lots.entry(sym.clone()).or_default();
            while rem_close > 1e-12 && !lots.is_empty() {
                let pick_idx = match self.tax_lot_method {
                    TaxLotMethod::Lifo => lots.len() - 1,
                    TaxLotMethod::Hifo => {
                        let cmp = |a: &TaxLot, b: &TaxLot| {
                            let ca = a.unit_cost_base + a.wash_sale_basis_adj;
                            let cb = b.unit_cost_base + b.wash_sale_basis_adj;
                            ca.partial_cmp(&cb).unwrap_or(std::cmp::Ordering::Equal)
                        };
                        if old_qty > 0.0 {
                            lots.iter()
                                .enumerate()
                                .max_by(|(_, a), (_, b)| cmp(a, b))
                                .map(|(i, _)| i)
                                .unwrap_or(0)
                        } else {
                            lots.iter()
                                .enumerate()
                                .min_by(|(_, a), (_, b)| cmp(a, b))
                                .map(|(i, _)| i)
                                .unwrap_or(0)
                        }
                    }
                    _ => 0, // Fifo
                };
                let (take, lot_cost_base, lot_fee_share, lot_ws_adj, hold_start, remove_lot) = {
                    let lot = &mut lots[pick_idx];
                    let take = rem_close.min(lot.quantity);
                    let frac = if lot.quantity > 1e-12 {
                        take / lot.quantity
                    } else {
                        1.0
                    };
                    let l_cost = if old_qty > 0.0 {
                        take * lot.unit_cost_base
                    } else {
                        -take * lot.unit_cost_base
                    };
                    let l_fee = lot.open_fee * frac;
                    let l_ws = take * lot.wash_sale_basis_adj;
                    let h_start = lot.holding_period_start_ts_ns;
                    lot.quantity -= take;
                    lot.open_fee -= l_fee;
                    let rem_empty = lot.quantity <= 1e-12;
                    (take, l_cost, l_fee, l_ws, h_start, rem_empty)
                };
                if remove_lot {
                    lots.remove(pick_idx);
                }
                rem_close -= take;
                total_closed_base_cost += lot_cost_base;
                total_entry_fee += lot_fee_share;
                let lot_proceeds = if old_qty > 0.0 {
                    take * fill.price * unit_scale
                } else {
                    -take * fill.price * unit_scale
                };
                let lot_close_fee = if closed > 1e-12 {
                    close_fee_share * (take / closed)
                } else {
                    0.0
                };
                let lot_realized = (lot_proceeds - lot_cost_base) - lot_close_fee - lot_fee_share;
                let lot_tax_gain = lot_realized - lot_ws_adj;
                trade_realized += lot_realized;
                if fill.ts_ns.saturating_sub(hold_start) > 365 * NS_PER_DAY_I64 {
                    self.long_term_realized_gains += lot_tax_gain;
                } else {
                    self.short_term_realized_gains += lot_tax_gain;
                }
                if self.enable_wash_sale_tracking && old_qty > 0.0 && lot_tax_gain < -1e-9 {
                    let loss_per_u = (-lot_tax_gain) / take.max(1e-12);
                    // First match against any replacement lots opened within the preceding 30 days.
                    let mut rem_loss_q = take;
                    let back_cutoff = fill.ts_ns.saturating_sub(30 * NS_PER_DAY_I64);
                    for rep_lot in lots.iter_mut() {
                        if rem_loss_q <= 1e-12 {
                            break;
                        }
                        if rep_lot.open_ts_ns >= back_cutoff && rep_lot.quantity > 1e-12 {
                            let m = rem_loss_q.min(rep_lot.quantity);
                            let dis = m * loss_per_u;
                            rep_lot.wash_sale_basis_adj += dis / rep_lot.quantity;
                            if hold_start < rep_lot.holding_period_start_ts_ns {
                                rep_lot.holding_period_start_ts_ns = hold_start;
                            }
                            self.disallowed_wash_sale_loss += dis;
                            rem_loss_q -= m;
                        }
                    }
                    if rem_loss_q > 1e-9 {
                        self.recent_loss_sales
                            .entry(sym.clone())
                            .or_default()
                            .push((fill.ts_ns, rem_loss_q, loss_per_u, hold_start));
                    }
                }
            }

            // Fallback if any residual quantity existed before switching to tax-lot mode.
            if rem_close > 1e-12 {
                let rem_ratio = (rem_close / old_qty.abs()).clamp(0.0, 1.0);
                let prev_bc = self
                    .open_base_cost
                    .get(&sym)
                    .copied()
                    .unwrap_or(old_qty * pos.avg_cost * unit_scale);
                let fb_cost = prev_bc * rem_ratio;
                let fb_proc = if old_qty > 0.0 {
                    rem_close * fill.price * unit_scale
                } else {
                    -rem_close * fill.price * unit_scale
                };
                let fb_fee = if closed > 1e-12 {
                    close_fee_share * (rem_close / closed)
                } else {
                    0.0
                };
                let fb_r = (fb_proc - fb_cost) - fb_fee;
                trade_realized += fb_r;
                self.short_term_realized_gains += fb_r;
                total_closed_base_cost += fb_cost;
            }

            pos.realized_pnl += trade_realized;
            self.realized_pnl += trade_realized;

            if new_qty.abs() < 1e-12 {
                pos.quantity = 0.0;
                pos.avg_cost = 0.0;
                self.open_fee_cost.remove(&sym);
                self.open_base_cost.remove(&sym);
                self.tax_lots.remove(&sym);
            } else if new_qty.signum() == old_qty.signum() {
                pos.quantity = new_qty;
                let prev_open_fee = self.open_fee_cost.get(&sym).copied().unwrap_or(0.0);
                self.open_fee_cost
                    .insert(sym.clone(), (prev_open_fee - total_entry_fee).max(0.0));
                let rem_bc =
                    self.open_base_cost.get(&sym).copied().unwrap_or(0.0) - total_closed_base_cost;
                self.open_base_cost.insert(sym.clone(), rem_bc);
                let w_sum: f64 = lots.iter().map(|l| l.quantity * l.unit_cost).sum();
                let q_sum: f64 = lots.iter().map(|l| l.quantity).sum();
                if q_sum > 1e-12 {
                    pos.avg_cost = w_sum / q_sum;
                }
            } else {
                pos.quantity = new_qty;
                pos.avg_cost = fill.price;
                self.open_fee_cost
                    .insert(sym.clone(), fill.fee - close_fee_share);
                self.open_base_cost
                    .insert(sym.clone(), new_qty * fill.price * unit_scale);
                lots.clear();
                let lot_id = self.next_lot_id;
                self.next_lot_id += 1;
                lots.push_back(TaxLot {
                    lot_id,
                    open_ts_ns: fill.ts_ns,
                    holding_period_start_ts_ns: fill.ts_ns,
                    quantity: new_qty.abs(),
                    unit_cost: fill.price,
                    unit_cost_base: fill.price * unit_scale,
                    open_fee: fill.fee - close_fee_share,
                    wash_sale_basis_adj: 0.0,
                });
            }
        } else {
            // Reducing or flipping position (AverageCost): split fees and base cost proportionally.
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
                .unwrap_or(old_qty * pos.avg_cost * unit_scale);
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

        // Track same-day equity/option round-trip day trades for FINRA PDT rule (Margin accounts).
        let mut check_pdt_after = false;
        if self.account_type == AccountType::Margin
            && matches!(
                props.asset_class,
                AssetClass::Equity | AssetClass::OptionContract
            )
            && fill.ts_ns > 0
        {
            let today = self.exchange_calendar.session_date(fill.ts_ns);
            if old_qty.abs() < 1e-12 || old_qty.signum() == signed_qty.signum() {
                let entry = self
                    .intraday_opened_today
                    .entry(sym.clone())
                    .or_insert((today, 0.0));
                if entry.0 != today {
                    *entry = (today, fill.quantity);
                } else {
                    entry.1 += fill.quantity;
                }
            } else {
                let closed = old_qty.abs().min(fill.quantity);
                if let Some((open_dt, open_q)) = self.intraday_opened_today.get_mut(&sym) {
                    if *open_dt == today && *open_q > 1e-9 && closed > 1e-9 {
                        *open_q = (*open_q - closed).max(0.0);
                        self.day_trade_dates.push(today);
                        check_pdt_after = true;
                    }
                }
                if new_qty.abs() > 1e-12 && new_qty.signum() != old_qty.signum() {
                    self.intraday_opened_today
                        .insert(sym.clone(), (today, new_qty.abs()));
                }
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
        if check_pdt_after
            && self.enforce_pdt
            && self.prior_close_equity < 25_000.0
            && self.day_trades_in_5d(fill.ts_ns) >= 4
        {
            self.pdt_flagged = true;
        }
    }

    pub fn mark_to_market(&mut self, prices: &HashMap<String, f64>) {
        for (sym, &px) in prices {
            self.symbols.update_fx_from_market_price(sym, px);
        }
        self.sync_base_cash_cache();
        let mut holdings_val = 0.0;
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
            holdings_val += pos.market_value;
        }
        self.last_marked_equity =
            self.cash + self.total_dividend_receivable_in_base() + holdings_val;
    }

    /// Reinvests cash dividend credited for `symbol` into additional shares at `ref_price`
    /// when `DataNormalizationMode::TotalReturn` is active, preserving total portfolio equity
    /// and realized/unrealized PnL separation while eliminating idle cash drag.
    pub fn reinvest_dividend_shares(
        &mut self,
        symbol: &str,
        cash_per_share: f64,
        ref_price: f64,
    ) -> Option<String> {
        if !cash_per_share.is_finite()
            || cash_per_share <= 0.0
            || !ref_price.is_finite()
            || ref_price <= 0.0
        {
            return None;
        }
        let sym = symbol.trim().to_uppercase();
        let props = self.symbols.resolve(&sym);
        let quote_ccy = props.quote_currency.clone();
        let mult = props.contract_multiplier;
        let fx = self.fx_rate_for_ccy(&quote_ccy).max(1e-12);
        let qty = self.positions.get(&sym)?.quantity;
        if qty.abs() <= 1e-12 {
            return None;
        }
        let div_quote = qty * cash_per_share * mult;
        let div_base = div_quote * fx;
        let add_shares = (div_quote / (ref_price * mult)).max(0.0);
        if qty > 0.0 && add_shares > 1e-12 {
            self.apply_cash_delta_in_ccy(&quote_ccy, -div_quote);
            let new_base_cost = {
                let entry = self.open_base_cost.entry(sym.clone()).or_insert_with(|| {
                    self.positions
                        .get(&sym)
                        .map(|p| p.quantity * p.avg_cost * mult * fx)
                        .unwrap_or(0.0)
                });
                *entry += div_base;
                *entry
            };
            if let Some(pos) = self.positions.get_mut(&sym) {
                let prev_cost_notional = pos.quantity * pos.avg_cost;
                pos.quantity += add_shares;
                pos.avg_cost = (prev_cost_notional + add_shares * ref_price) / pos.quantity;
                pos.market_price = ref_price;
                pos.market_value = pos.quantity * ref_price * mult * fx;
                pos.unrealized_pnl = pos.market_value - new_base_cost;
            }
            return Some(format!(
                "[TOTAL_RETURN_DRIP] Reinvested {div_quote:.2} {quote_ccy} dividend into +{add_shares:.6} {sym} @ {ref_price:.4}"
            ));
        }
        None
    }

    /// Applies a chronological `CorporateAction` (`Split`, `Dividend`, `FundingRate`, `FuturesRoll`,
    /// `Delisting`, `SymbolRename`) to any open position on `action.symbol`.
    pub fn apply_corporate_action(&mut self, action: &CorporateAction) -> Option<String> {
        let sym = action.symbol.trim().to_uppercase();
        let props = self.symbols.resolve(&sym);
        let quote_ccy = props.quote_currency.clone();
        let mult = props.contract_multiplier;
        let fx = self.fx_rate_for_ccy(&quote_ccy).max(1e-12);
        let unit_scale = mult * fx;

        let (qty, avg_cost, mkt_px) = {
            let pos = self.positions.get(&sym)?;
            if pos.quantity.abs() <= 1e-12 {
                return None;
            }
            (pos.quantity, pos.avg_cost, pos.market_price)
        };

        match &action.kind {
            CorporateActionKind::Split { ratio } => {
                if !ratio.is_finite() || *ratio <= 0.0 {
                    return None;
                }
                if let Some(lots) = self.tax_lots.get_mut(&sym) {
                    for lot in lots.iter_mut() {
                        lot.quantity *= *ratio;
                        lot.unit_cost /= *ratio;
                        lot.unit_cost_base /= *ratio;
                        lot.wash_sale_basis_adj /= *ratio;
                    }
                }
                if let Some((_, q)) = self.t1_locked_buy_qty.get_mut(&sym) {
                    *q *= *ratio;
                }
                let pos = self.positions.get_mut(&sym)?;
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
                    "CorporateAction Split ({sym} {ratio}x): qty {qty:.4} -> {:.4}, avg_cost {avg_cost:.4} -> {:.4}",
                    pos.quantity, pos.avg_cost
                ))
            }
            CorporateActionKind::Dividend {
                cash_per_share,
                pay_ts_ns,
                withholding_tax_rate,
            } => {
                if !cash_per_share.is_finite() || cash_per_share.abs() <= 1e-12 {
                    return None;
                }
                let gross_quote = qty * (*cash_per_share) * mult;
                let eff_wht = if *withholding_tax_rate > 0.0 {
                    *withholding_tax_rate
                } else {
                    self.dividend_withholding_tax_rate
                }
                .clamp(0.0, 0.99);
                let net_quote = if qty > 0.0 {
                    gross_quote * (1.0 - eff_wht)
                } else {
                    gross_quote
                };
                let net_base = net_quote * fx;
                self.realized_pnl += net_base;
                self.total_dividend_cash += net_base;
                if let Some(pos) = self.positions.get_mut(&sym) {
                    pos.realized_pnl += net_base;
                }
                if let Some(pay_ts) = pay_ts_ns.filter(|&pt| pt > action.ts_ns && net_quote > 0.0) {
                    *self
                        .dividend_receivable
                        .entry(quote_ccy.clone())
                        .or_insert(0.0) += net_quote;
                    self.pending_dividends.push(PendingDividend {
                        symbol: sym.clone(),
                        quote_ccy: quote_ccy.clone(),
                        pay_ts_ns: pay_ts,
                        net_amount_quote: net_quote,
                    });
                    Some(format!(
                        "[DIVIDEND_EX] {sym} accrued net {net_quote:.2} {quote_ccy} (wht={:.1}%, pay_ts={pay_ts}) into dividend_receivable",
                        eff_wht * 100.0
                    ))
                } else if self.enable_drip && qty > 0.0 && mkt_px > 0.0 {
                    let drip_msg = self.execute_drip_reinvestment(
                        &sym,
                        &quote_ccy,
                        net_quote,
                        mkt_px,
                        action.ts_ns,
                    );
                    drip_msg.or_else(|| {
                        Some(format!(
                            "CorporateAction Dividend ({sym} {cash_per_share:.4} {quote_ccy}/unit net {net_base:+.2} {})",
                            self.base_currency
                        ))
                    })
                } else {
                    self.apply_cash_delta_in_ccy(&quote_ccy, net_quote);
                    Some(format!(
                        "CorporateAction Dividend ({sym} {cash_per_share:.4} {quote_ccy}/unit on qty {qty:.4}, wht={:.1}%): cash {net_base:+.2} {}",
                        eff_wht * 100.0,
                        self.base_currency
                    ))
                }
            }
            CorporateActionKind::FundingRate { rate_bps } => {
                if !rate_bps.is_finite() || rate_bps.abs() <= 1e-12 {
                    return None;
                }
                let signed_notional_quote = qty * mkt_px * mult;
                let funding_quote = -signed_notional_quote * (*rate_bps / 10_000.0);
                let funding_base = funding_quote * fx;
                self.apply_cash_delta_in_ccy(&quote_ccy, funding_quote);
                self.realized_pnl += funding_base;
                self.total_funding_cash += funding_base;
                if let Some(pos) = self.positions.get_mut(&sym) {
                    pos.realized_pnl += funding_base;
                }
                Some(format!(
                    "CorporateAction FundingRate ({sym} {rate_bps:+.2} bps on notional {:+.2}): cash {funding_base:+.2} {}",
                    signed_notional_quote * fx,
                    self.base_currency
                ))
            }
            CorporateActionKind::FuturesRoll {
                price_offset,
                next_contract,
            } => {
                if !price_offset.is_finite() {
                    return None;
                }
                let basis_shift_quote = qty * (*price_offset) * mult;
                let basis_shift_base = basis_shift_quote * fx;
                self.apply_cash_delta_in_ccy(&quote_ccy, -basis_shift_quote);
                *self.open_base_cost.entry(sym.clone()).or_insert(0.0) += basis_shift_base;
                if let Some(pos) = self.positions.get_mut(&sym) {
                    pos.avg_cost += *price_offset;
                    pos.market_price += *price_offset;
                    pos.market_value += basis_shift_base;
                    let cur_base_cost = self.open_base_cost.get(&sym).copied().unwrap_or(0.0);
                    pos.unrealized_pnl = pos.market_value - cur_base_cost;
                }
                Some(format!(
                    "CorporateAction FuturesRoll ({sym} -> {}, offset {:+.4}): basis adjusted cleanly",
                    if next_contract.is_empty() { "NEXT" } else { next_contract },
                    price_offset
                ))
            }
            CorporateActionKind::Delisting {
                settlement_price,
                reason,
            } => {
                let settle_px = settlement_price
                    .filter(|p| p.is_finite() && *p >= 0.0)
                    .unwrap_or(mkt_px);
                let _ = self.positions.remove(&sym)?;
                self.tax_lots.remove(&sym);
                self.t1_locked_buy_qty.remove(&sym);
                let prev_base_cost = self
                    .open_base_cost
                    .remove(&sym)
                    .unwrap_or(qty * avg_cost * unit_scale);
                let prev_open_fee = self.open_fee_cost.remove(&sym).unwrap_or(0.0);
                let proceeds_quote = qty * settle_px * mult;
                let proceeds_base = proceeds_quote * fx;
                self.apply_cash_delta_in_ccy(&quote_ccy, proceeds_quote);
                let trade_realized = (proceeds_base - prev_base_cost) - prev_open_fee;
                self.realized_pnl += trade_realized;
                Some(format!(
                    "[DELISTING] {sym} settled qty={qty:+.4} @ {settle_px:.4} realized={trade_realized:+.2} {} ({})",
                    self.base_currency,
                    if reason.is_empty() { "delisted" } else { reason }
                ))
            }
            CorporateActionKind::SymbolRename { new_symbol } => {
                let new_sym = new_symbol.trim().to_uppercase();
                if new_sym.is_empty() || new_sym == sym {
                    return None;
                }
                if let Some(mut pos) = self.positions.remove(&sym) {
                    pos.symbol = new_sym.clone();
                    if let Some(existing) = self.positions.get_mut(&new_sym) {
                        let total_qty = existing.quantity + pos.quantity;
                        existing.quantity = total_qty;
                        existing.market_value += pos.market_value;
                        existing.realized_pnl += pos.realized_pnl;
                        existing.unrealized_pnl += pos.unrealized_pnl;
                    } else {
                        self.positions.insert(new_sym.clone(), pos);
                    }
                }
                if let Some(bc) = self.open_base_cost.remove(&sym) {
                    *self.open_base_cost.entry(new_sym.clone()).or_insert(0.0) += bc;
                }
                if let Some(fc) = self.open_fee_cost.remove(&sym) {
                    *self.open_fee_cost.entry(new_sym.clone()).or_insert(0.0) += fc;
                }
                if let Some(lots) = self.tax_lots.remove(&sym) {
                    self.tax_lots
                        .entry(new_sym.clone())
                        .or_default()
                        .extend(lots);
                }
                if let Some(t1) = self.t1_locked_buy_qty.remove(&sym) {
                    self.t1_locked_buy_qty.insert(new_sym.clone(), t1);
                }
                Some(format!(
                    "[SYMBOL_RENAME] Migrated position and cost basis from {sym} -> {new_sym}"
                ))
            }
        }
    }

    /// Settles a live/paper perpetual futures funding boundary (`00:00`, `08:00`, `16:00 UTC`
    /// or venue `nextFundingTime`).
    /// When `apply_cash == false` (remote broker venues whose authoritative cash is overwritten
    /// by periodic `adapter.reconcile()`), tracks `total_funding_cash` and returns the
    /// structured `[FUNDING]` log entry without double-counting against `rec.account`.
    pub fn settle_live_funding(
        &mut self,
        symbol: &str,
        rate_bps: f64,
        mark_price: f64,
        apply_cash: bool,
    ) -> Option<String> {
        if !rate_bps.is_finite()
            || rate_bps.abs() <= 1e-12
            || !mark_price.is_finite()
            || mark_price <= 0.0
        {
            return None;
        }
        let sym = symbol.trim().to_uppercase();
        let props = self.symbols.resolve(&sym);
        let quote_ccy = props.quote_currency.clone();
        let mult = props.contract_multiplier;
        let fx = self.fx_rate_for_ccy(&quote_ccy).max(1e-12);
        let qty = self.positions.get(&sym).map(|p| p.quantity).unwrap_or(0.0);
        if qty.abs() <= 1e-12 {
            return None;
        }
        let signed_notional_quote = qty * mark_price * mult;
        let funding_quote = -signed_notional_quote * (rate_bps / 10_000.0);
        let funding_base = funding_quote * fx;
        if apply_cash {
            self.apply_cash_delta_in_ccy(&quote_ccy, funding_quote);
            self.realized_pnl += funding_base;
            if let Some(pos) = self.positions.get_mut(&sym) {
                pos.realized_pnl += funding_base;
            }
        }
        self.total_funding_cash += funding_base;
        let mode = if apply_cash {
            "settled"
        } else {
            "tracked (exchange-reconciled)"
        };
        Some(format!(
            "[FUNDING] {sym} rate={rate_bps:+.3}bps mark={mark_price:.2} qty={qty:+.4} cash={funding_base:+.4} {} ({mode})",
            self.base_currency
        ))
    }

    /// Accrues daily margin-loan interest (`annual_margin_rate`) on borrowed spot cash,
    /// foreign-currency debit borrow carry (`fx_borrow_apr_bps`) on negative non-base currency
    /// balances in `AccountType::Margin`, and short-borrow fees (`annual_short_borrow_rate`)
    /// on open short spot/equity positions.
    pub fn accrue_daily_carry(
        &mut self,
        days_elapsed: u64,
        annual_margin_rate: f64,
        annual_short_borrow_rate: f64,
    ) -> f64 {
        if days_elapsed == 0 {
            return 0.0;
        }
        let has_short = self.positions.values().any(|p| p.quantity < -1e-12);
        if annual_margin_rate <= 0.0
            && annual_short_borrow_rate <= 0.0
            && self.fx_borrow_apr_bps <= 0.0
            && !has_short
        {
            return 0.0;
        }

        let days = days_elapsed as f64;
        let mut total_cost_base = 0.0;

        // 1. Foreign-currency debit balance borrow carry (settled directly in each negative currency).
        if self.account_type == AccountType::Margin && self.fx_borrow_apr_bps > 0.0 {
            let fx_apr = self.fx_borrow_apr_bps / 10_000.0;
            let debits: Vec<(String, f64)> = self
                .cash_balances
                .iter()
                .filter(|(c, &b)| c.as_str() != self.base_currency.as_str() && b < -1e-12)
                .map(|(c, &b)| (c.clone(), -b))
                .collect();
            for (ccy, debit_amt) in debits {
                let interest_ccy = debit_amt * (fx_apr / 365.0) * days;
                if interest_ccy > 1e-12 {
                    let fx = self.fx_rate_for_ccy(&ccy);
                    self.apply_cash_delta_in_ccy(&ccy, -interest_ccy);
                    let cost_base = interest_ccy * fx;
                    self.realized_pnl -= cost_base;
                    self.total_carry_cost += cost_base;
                    total_cost_base += cost_base;
                }
            }
        }

        // 2. Reconstruct true settled cash (excluding unfunded futures contract offsets and
        //    segregating short-sale proceeds so short credits do not mask a long margin loan).
        let mut free_settled_cash = self.cash;
        let mut borrow_fee = 0.0;

        for (sym, pos) in &self.positions {
            if pos.quantity.abs() <= 1e-12 {
                continue;
            }
            let props = self.symbols.resolve(sym);
            let base_cost = self.open_base_cost.get(sym).copied().unwrap_or(0.0);
            if props.asset_class == AssetClass::Futures {
                free_settled_cash += base_cost + pos.unrealized_pnl;
            } else if pos.quantity < 0.0 {
                free_settled_cash -= base_cost.abs();
                let sym_rate = props.effective_short_borrow_apr(annual_short_borrow_rate);
                if sym_rate.is_finite() && sym_rate > 0.0 {
                    borrow_fee += pos.market_value.abs() * (sym_rate / 365.0) * days;
                }
            }
        }

        let borrowed_margin_loan = if self.fx_borrow_apr_bps > 0.0 {
            // Avoid double-charging foreign currency debits already accrued above.
            let non_base_debit_base: f64 = self
                .cash_balances
                .iter()
                .filter(|(c, &b)| c.as_str() != self.base_currency.as_str() && b < -1e-12)
                .map(|(c, &b)| (-b) * self.fx_rate_for_ccy(c))
                .sum();
            (-free_settled_cash - non_base_debit_base).max(0.0)
        } else {
            (-free_settled_cash).max(0.0)
        };
        let margin_interest = if annual_margin_rate.is_finite() && annual_margin_rate > 0.0 {
            borrowed_margin_loan * (annual_margin_rate / 365.0) * days
        } else {
            0.0
        };

        let carry_cost = margin_interest + borrow_fee;
        if carry_cost > 1e-12 {
            let base_ccy = self.base_currency.clone();
            self.apply_cash_delta_in_ccy(&base_ccy, -carry_cost);
            self.realized_pnl -= carry_cost;
            self.total_carry_cost += carry_cost;
            total_cost_base += carry_cost;
        }
        total_cost_base
    }

    pub fn sync_tax_state_from(&mut self, other: &Self) {
        self.tax_lot_method = other.tax_lot_method;
        self.enable_wash_sale_tracking = other.enable_wash_sale_tracking;
        self.tax_lots = other.tax_lots.clone();
        self.short_term_realized_gains = other.short_term_realized_gains;
        self.long_term_realized_gains = other.long_term_realized_gains;
        self.disallowed_wash_sale_loss = other.disallowed_wash_sale_loss;
        self.recent_loss_sales = other.recent_loss_sales.clone();
    }

    fn build_tax_lot_summaries(
        &self,
        ts_ns: TimestampNs,
    ) -> BTreeMap<String, quantlab_core::SymbolTaxLotSummary> {
        let mut out = BTreeMap::new();
        if self.tax_lots.is_empty() && self.recent_loss_sales.is_empty() {
            return out;
        }
        let cutoff_30d = ts_ns.saturating_sub(30 * NS_PER_DAY_I64);
        for (sym, lots) in &self.tax_lots {
            if lots.is_empty() {
                continue;
            }
            let Some(pos) = self.positions.get(sym) else {
                continue;
            };
            if pos.quantity <= 1e-12 {
                continue;
            }
            let props = self.symbols.resolve(sym);
            let unit_scale = props.contract_multiplier * props.fx_rate_to_base;
            let mkt_unit_base = pos.market_price * unit_scale;
            let mut st_gain = 0.0_f64;
            let mut lt_gain = 0.0_f64;
            let mut basis_sum = 0.0_f64;
            let mut recent_open = false;
            let mut has_wash_adj = false;
            for lot in lots {
                if lot.quantity <= 1e-12 {
                    continue;
                }
                if lot.wash_sale_basis_adj > 1e-9 {
                    has_wash_adj = true;
                }
                let eff_unit_basis = (lot.unit_cost_base + lot.wash_sale_basis_adj).max(1e-9);
                let g = lot.quantity * (mkt_unit_base - eff_unit_basis);
                basis_sum += lot.quantity * eff_unit_basis;
                if ts_ns.saturating_sub(lot.holding_period_start_ts_ns) > 365 * NS_PER_DAY_I64 {
                    lt_gain += g;
                } else {
                    st_gain += g;
                }
                if lot.open_ts_ns >= cutoff_30d {
                    recent_open = true;
                }
            }
            if basis_sum <= 1e-9 {
                continue;
            }
            let has_recent_loss_sale = self.recent_loss_sales.get(sym).is_some_and(|v| {
                v.iter()
                    .any(|(lts, q, _, _)| *lts >= cutoff_30d && *q > 1e-9)
            });
            let has_wash_conflict = self.enable_wash_sale_tracking
                && (has_recent_loss_sale
                    || has_wash_adj
                    || (recent_open && (st_gain + lt_gain) < -1e-6));
            out.insert(
                sym.clone(),
                quantlab_core::SymbolTaxLotSummary {
                    unrealized_st_gain_bps: (st_gain / basis_sum) * 1e4,
                    unrealized_lt_gain_bps: (lt_gain / basis_sum) * 1e4,
                    wash_sale_restricted: has_wash_conflict,
                },
            );
        }
        if self.enable_wash_sale_tracking {
            for (sym, losses) in &self.recent_loss_sales {
                if out.contains_key(sym) {
                    continue;
                }
                if losses
                    .iter()
                    .any(|(lts, q, _, _)| *lts >= cutoff_30d && *q > 1e-9)
                {
                    out.insert(
                        sym.clone(),
                        quantlab_core::SymbolTaxLotSummary {
                            unrealized_st_gain_bps: 0.0,
                            unrealized_lt_gain_bps: 0.0,
                            wash_sale_restricted: true,
                        },
                    );
                }
            }
        }
        out
    }

    /// Caches underlying spot price and per-contract implied volatilities from an incoming OptionChain snapshot.
    pub fn update_option_chain(&mut self, chain: &quantlab_core::OptionChainSnapshot) {
        if chain.underlying_price.is_finite() && chain.underlying_price > 0.0 {
            self.spot_prices
                .insert(chain.underlying.to_uppercase(), chain.underlying_price);
        }
        if chain.risk_free_rate.is_finite() {
            self.risk_free_rate = chain.risk_free_rate;
        }
        for c in &chain.contracts {
            if c.mark_iv.is_finite() && c.mark_iv > 1e-4 {
                self.option_vols.insert(c.symbol.to_uppercase(), c.mark_iv);
                if let Some(spec) = quantlab_core::parse_option_symbol(&c.symbol) {
                    self.option_vols.insert(spec.format_occ_symbol(), c.mark_iv);
                    self.option_vols
                        .insert(spec.format_compact_symbol(), c.mark_iv);
                }
            }
        }
    }

    pub fn set_option_iv(&mut self, symbol: &str, iv: f64) {
        if iv.is_finite() && iv > 1e-4 {
            let sym = symbol.trim().to_uppercase();
            self.option_vols.insert(sym.clone(), iv);
            if let Some(spec) = quantlab_core::parse_option_symbol(&sym) {
                self.option_vols.insert(spec.format_occ_symbol(), iv);
                self.option_vols.insert(spec.format_compact_symbol(), iv);
            }
        }
    }

    pub fn set_spot_price(&mut self, symbol: &str, spot: f64) {
        if spot.is_finite() && spot > 0.0 {
            self.spot_prices.insert(symbol.trim().to_uppercase(), spot);
        }
    }

    pub fn snapshot(&self, ts_ns: TimestampNs) -> PortfolioSnapshot {
        let mut holdings_value = 0.0;
        let mut unrealized_pnl = 0.0;
        let mut initial_margin_req = 0.0;
        let mut maintenance_margin_req = 0.0;

        let mut option_underlyings = std::collections::HashSet::new();
        let mut parsed_specs: HashMap<String, quantlab_core::OptionSpec> = HashMap::new();
        for (sym, pos) in &self.positions {
            if pos.quantity.abs() <= 1e-12 {
                continue;
            }
            if let Some(spec) = quantlab_core::parse_option_symbol(sym) {
                option_underlyings.insert(spec.underlying.clone());
                parsed_specs.insert(sym.clone(), spec);
            }
        }

        let mut legs = Vec::with_capacity(self.positions.len());
        for (sym, pos) in &self.positions {
            holdings_value += pos.market_value;
            unrealized_pnl += pos.unrealized_pnl;
            let props = self.symbols.resolve(sym);
            let spec_opt = parsed_specs.get(sym).cloned();
            let in_option_cluster =
                spec_opt.is_some() || option_underlyings.contains(&sym.to_uppercase());
            if !in_option_cluster {
                let abs_notional = pos.market_value.abs();
                if self.account_type == AccountType::Cash {
                    initial_margin_req += abs_notional;
                    maintenance_margin_req += abs_notional;
                } else {
                    initial_margin_req += abs_notional * props.initial_margin_rate;
                    maintenance_margin_req += abs_notional * props.maintenance_margin_rate;
                }
            }
            let und_key = spec_opt
                .as_ref()
                .map(|s| s.underlying.as_str())
                .unwrap_or(sym.as_str());
            let spot_price = self
                .spot_prices
                .get(&und_key.to_uppercase())
                .copied()
                .or_else(|| {
                    self.positions
                        .get(&und_key.to_uppercase())
                        .map(|p| p.market_price)
                })
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(pos.market_price.max(1e-6));
            let iv = self
                .option_vols
                .get(&sym.to_uppercase())
                .copied()
                .or_else(|| {
                    spec_opt.as_ref().and_then(|s| {
                        self.option_vols
                            .get(&s.format_compact_symbol())
                            .or_else(|| self.option_vols.get(&s.format_occ_symbol()))
                            .copied()
                    })
                })
                .unwrap_or(0.30);
            legs.push(quantlab_core::ClusterLegInput {
                symbol: sym.clone(),
                quantity: pos.quantity,
                mark_price: pos.market_price,
                spot_price,
                implied_vol: iv,
                contract_multiplier: spec_opt
                    .as_ref()
                    .map(|s| s.multiplier)
                    .unwrap_or(props.contract_multiplier),
                fx_rate_to_base: self.fx_rate_for_ccy(&props.quote_currency),
                option_spec: spec_opt,
            });
        }

        let (portfolio_greeks, stress_margin_req) = if legs.is_empty() {
            (quantlab_core::PortfolioGreeks::default(), 0.0)
        } else {
            quantlab_core::compute_portfolio_greeks_and_stress_margin(
                &legs,
                ts_ns,
                self.risk_free_rate,
                0.0,
            )
        };

        if self.account_type == AccountType::Margin
            && self.margin_model != MarginModel::RegTStandard
            && !legs.is_empty()
        {
            let um = quantlab_core::compute_unified_portfolio_margin(
                self.margin_model,
                &legs,
                ts_ns,
                self.risk_free_rate,
                0.0,
            );
            initial_margin_req = um.initial_margin_req;
            maintenance_margin_req = um.maintenance_margin_req;
        } else if !option_underlyings.is_empty() {
            if self.account_type == AccountType::Cash {
                for (sym, pos) in &self.positions {
                    if parsed_specs.contains_key(sym)
                        || option_underlyings.contains(&sym.to_uppercase())
                    {
                        let abs_notional = pos.market_value.abs();
                        initial_margin_req += abs_notional;
                        maintenance_margin_req += abs_notional;
                    }
                }
            } else {
                initial_margin_req += stress_margin_req;
                maintenance_margin_req += stress_margin_req;
            }
        }

        let cash_base = self.total_cash_in_base();
        let div_recv_base = self.total_dividend_receivable_in_base();
        let equity = cash_base + div_recv_base + holdings_value;
        let gross_exposure_base: f64 = self.positions.values().map(|p| p.market_value.abs()).sum();

        let effective_collateral = if self.margin_model == MarginModel::RegTStandard
            && self.collateral_haircuts.is_empty()
        {
            equity
        } else {
            let mut eff_cash = 0.0_f64;
            for (ccy, &bal) in &self.cash_balances {
                let fx = self.fx_rate_for_ccy(ccy);
                let val_base = bal * fx;
                if val_base > 0.0 {
                    eff_cash += val_base
                        * quantlab_core::resolve_collateral_haircut(
                            ccy,
                            None,
                            &self.collateral_haircuts,
                        );
                } else {
                    eff_cash += val_base;
                }
            }
            let mut eff_holdings = 0.0_f64;
            for (sym, pos) in &self.positions {
                if pos.market_value > 0.0 && !parsed_specs.contains_key(sym) {
                    let props = self.symbols.resolve(sym);
                    let hc = if props.asset_class == AssetClass::Futures {
                        1.0
                    } else {
                        quantlab_core::resolve_collateral_haircut(
                            sym,
                            Some(props.asset_class),
                            &self.collateral_haircuts,
                        )
                    };
                    eff_holdings += pos.market_value * hc;
                } else {
                    eff_holdings += pos.market_value;
                }
            }
            eff_cash + div_recv_base + eff_holdings
        };

        let free_margin = effective_collateral - initial_margin_req;
        let margin_call = self.account_type == AccountType::Margin
            && maintenance_margin_req > 0.0
            && effective_collateral + 1e-6 < maintenance_margin_req;
        let (margin_utilization_pct, liquidation_distance_pct) =
            quantlab_core::compute_margin_health_ratios(
                effective_collateral,
                initial_margin_req,
                maintenance_margin_req,
                gross_exposure_base,
            );

        PortfolioSnapshot {
            ts_ns,
            cash: cash_base,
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
            base_currency: self.base_currency.clone(),
            cash_balances: self.cash_balances.clone(),
            portfolio_greeks,
            stress_margin_req,
            unsettled_cash: self.unsettled_cash_total(),
            day_trades_5d: self.day_trades_in_5d(ts_ns),
            pdt_flagged: self.pdt_flagged,
            reg_t_margin_call: self.reg_t_margin_call,
            dividend_receivable: div_recv_base,
            short_term_realized_gains: self.short_term_realized_gains,
            long_term_realized_gains: self.long_term_realized_gains,
            disallowed_wash_sale_loss: self.disallowed_wash_sale_loss,
            tax_lot_method: self.tax_lot_method,
            var_95_pct: 0.0,
            var_99_pct: 0.0,
            cvar_99_pct: 0.0,
            portfolio_beta: 0.0,
            margin_model: self.margin_model,
            effective_collateral,
            margin_utilization_pct,
            liquidation_distance_pct,
            tax_lot_summaries: self.build_tax_lot_summaries(ts_ns),
        }
    }

    /// `BeforeMarketClose(15m)` buying-power pre-check on `AccountType::Cash` accounts
    /// holding ITM long physical-settled calls approaching expiration.
    pub fn check_expiring_option_buying_power(
        &self,
        ts_ns: TimestampNs,
        last_prices: &HashMap<String, f64>,
        itm_threshold: f64,
    ) -> Vec<String> {
        let mut warnings = Vec::new();
        if self.account_type != AccountType::Cash {
            return warnings;
        }
        let window_ns = 15 * 60 * 1_000_000_000i64;
        for (sym, pos) in &self.positions {
            if pos.quantity <= 1e-9 {
                continue;
            }
            let Some(spec) = quantlab_core::parse_option_symbol(sym) else {
                continue;
            };
            if spec.settlement != quantlab_core::SettlementKind::Physical
                || spec.right != quantlab_core::OptionRight::Call
            {
                continue;
            }
            let dt = spec.expiry_ts_ns - ts_ns;
            if dt > 0 && dt <= window_ns {
                let spot = last_prices.get(&spec.underlying).copied().unwrap_or(0.0);
                if spot - spec.strike >= itm_threshold {
                    let props = self.symbols.resolve(&spec.underlying);
                    let required_ccy = pos.quantity * spec.multiplier * spec.strike;
                    let avail_ccy = self
                        .cash_balances
                        .get(&props.quote_currency)
                        .copied()
                        .unwrap_or(0.0);
                    if avail_ccy + 1e-6 < required_ccy {
                        warnings.push(format!(
                            "[OPTION_BP_GUARD] {} expires in {:.1}m ITM (S={spot:.2} vs K={:.2}): cash account holds {:.2} {} but exercise requires {:.2} {}",
                            sym,
                            dt as f64 / 60_000_000_000.0,
                            spec.strike,
                            avail_ccy,
                            props.quote_currency,
                            required_ccy,
                            props.quote_currency
                        ));
                    }
                }
            }
        }
        warnings
    }

    /// `OptionExpiryEngine`: settles any open option positions where `ts_ns >= expiry_ts_ns`.
    /// - `SettlementKind::Cash` / `InverseCoin`: credits/debits intrinsic payoff directly into `cash_balances[quote_currency]`.
    /// - `SettlementKind::Physical`: auto-exercises ITM long options (`>= itm_threshold`, default `$0.01`)
    ///   and assigns ITM short options into `Q * multiplier` shares of the underlying symbol at strike `K`.
    pub fn settle_expiring_options(
        &mut self,
        ts_ns: TimestampNs,
        last_prices: &HashMap<String, f64>,
        itm_threshold: f64,
    ) -> Vec<String> {
        let mut logs = Vec::new();
        let expiring: Vec<(String, quantlab_core::OptionSpec, Position)> = self
            .positions
            .iter()
            .filter_map(|(sym, pos)| {
                if pos.quantity.abs() <= 1e-12 {
                    return None;
                }
                let spec = quantlab_core::parse_option_symbol(sym)?;
                if ts_ns >= spec.expiry_ts_ns {
                    Some((sym.clone(), spec, pos.clone()))
                } else {
                    None
                }
            })
            .collect();

        for (opt_sym, spec, pos) in expiring {
            let spot = last_prices
                .get(&spec.underlying)
                .copied()
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(pos.market_price);
            let intrinsic_per_share = match spec.right {
                quantlab_core::OptionRight::Call => (spot - spec.strike).max(0.0),
                quantlab_core::OptionRight::Put => (spec.strike - spot).max(0.0),
            };
            let und_props = self.symbols.resolve(&spec.underlying);
            let opt_props = self.symbols.resolve(&opt_sym);
            let fx = self.fx_rate_for_ccy(&opt_props.quote_currency);
            let cost_basis_base = self.open_base_cost.remove(&opt_sym).unwrap_or(0.0);
            let open_fee = self.open_fee_cost.remove(&opt_sym).unwrap_or(0.0);
            self.positions.remove(&opt_sym);

            match spec.settlement {
                quantlab_core::SettlementKind::Cash
                | quantlab_core::SettlementKind::InverseCoin => {
                    let payoff_ccy = pos.quantity * spec.multiplier * intrinsic_per_share;
                    if payoff_ccy.abs() > 1e-9 {
                        self.apply_cash_delta_in_ccy(&opt_props.quote_currency, payoff_ccy);
                    }
                    let payoff_base = payoff_ccy * fx;
                    let pnl = payoff_base - cost_basis_base - open_fee;
                    self.realized_pnl += pnl;
                    self.sync_base_cash_cache();
                    logs.push(format!(
                        "[OPTION_EXPIRY] Cash-settled {opt_sym} qty={} at S={spot:.2} (K={:.2}) payoff={payoff_ccy:+.2} {} (PnL={pnl:+.2})",
                        pos.quantity, spec.strike, opt_props.quote_currency
                    ));
                }
                quantlab_core::SettlementKind::Physical => {
                    if intrinsic_per_share + 1e-12 >= itm_threshold {
                        // Long Call -> +shares @ K (pay cash); Long Put -> -shares @ K (receive cash)
                        // Short Call -> -shares @ K (receive cash); Short Put -> +shares @ K (pay cash)
                        let dir = match spec.right {
                            quantlab_core::OptionRight::Call => 1.0,
                            quantlab_core::OptionRight::Put => -1.0,
                        };
                        let share_qty = pos.quantity * spec.multiplier * dir;
                        let cash_delta_ccy = -share_qty * spec.strike;
                        self.apply_cash_delta_in_ccy(&und_props.quote_currency, cash_delta_ccy);

                        // Merge assigned/exercised shares into the underlying position at strike K.
                        let und_fx = self.fx_rate_for_ccy(&und_props.quote_currency);
                        let und_scale = und_props.contract_multiplier * und_fx;
                        let entry =
                            self.positions
                                .entry(spec.underlying.clone())
                                .or_insert(Position {
                                    symbol: spec.underlying.clone(),
                                    quantity: 0.0,
                                    avg_cost: spec.strike,
                                    market_price: spot,
                                    unrealized_pnl: 0.0,
                                    realized_pnl: 0.0,
                                    market_value: 0.0,
                                });
                        let new_qty = entry.quantity + share_qty;
                        let base_cost_entry = self
                            .open_base_cost
                            .entry(spec.underlying.clone())
                            .or_insert(0.0);
                        if entry.quantity.abs() <= 1e-12
                            || (entry.quantity > 0.0) == (share_qty > 0.0)
                        {
                            let total_abs = entry.quantity.abs() + share_qty.abs();
                            entry.avg_cost = (entry.avg_cost * entry.quantity.abs()
                                + spec.strike * share_qty.abs())
                                / total_abs.max(1e-12);
                            *base_cost_entry += share_qty * spec.strike * und_scale;
                        } else {
                            let closed_abs = entry.quantity.abs().min(share_qty.abs());
                            let closed_sign = if entry.quantity > 0.0 { 1.0 } else { -1.0 };
                            let pnl_close = closed_sign
                                * closed_abs
                                * (spec.strike - entry.avg_cost)
                                * und_scale;
                            entry.realized_pnl += pnl_close;
                            self.realized_pnl += pnl_close;
                            *base_cost_entry = new_qty
                                * if new_qty.abs() > entry.quantity.abs() {
                                    spec.strike
                                } else {
                                    entry.avg_cost
                                }
                                * und_scale;
                            if new_qty.abs() > 1e-12 && (new_qty > 0.0) != (entry.quantity > 0.0) {
                                entry.avg_cost = spec.strike;
                            }
                        }
                        entry.quantity = new_qty;
                        entry.market_price = spot;
                        entry.market_value = new_qty * spot * und_scale;
                        entry.unrealized_pnl = entry.market_value - *base_cost_entry;
                        if entry.quantity.abs() <= 1e-12 {
                            self.positions.remove(&spec.underlying);
                            self.open_base_cost.remove(&spec.underlying);
                        }
                        // Realize expired option premium basis
                        self.realized_pnl -= cost_basis_base + open_fee;
                        self.sync_base_cash_cache();
                        let tag = if pos.quantity > 0.0 {
                            "[OPTION_EXPIRY]"
                        } else {
                            "[OPTION_ASSIGNMENT]"
                        };
                        logs.push(format!(
                            "{tag} {} {opt_sym} qty={} -> {:+.0} {} @ K={:.2} (S={spot:.2}, cash={cash_delta_ccy:+.2} {})",
                            if pos.quantity > 0.0 { "Auto-exercised" } else { "Assigned" },
                            pos.quantity,
                            share_qty,
                            spec.underlying,
                            spec.strike,
                            und_props.quote_currency
                        ));
                    } else {
                        // Expired worthless: realize opening premium basis.
                        let pnl = -cost_basis_base - open_fee;
                        self.realized_pnl += pnl;
                        self.sync_base_cash_cache();
                        logs.push(format!(
                            "[OPTION_EXPIRY] Expired worthless {opt_sym} qty={} at S={spot:.2} (K={:.2}, PnL={pnl:+.2})",
                            pos.quantity, spec.strike
                        ));
                    }
                }
            }
        }
        logs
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
                pay_ts_ns: None,
                withholding_tax_rate: 0.0,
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

    #[test]
    fn multi_currency_cash_book_fx_moves_sweep_and_margin_borrow_carry() {
        // 1. Margin account with auto_fx_sweep = false keeps EUR deficit separate & accrues FX borrow carry
        let mut reg = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
        let mut sap = SymbolProperties::preset_for("SAP");
        sap.symbol = "SAP".into();
        sap.quote_currency = "EUR".into();
        sap.contract_multiplier = 1.0;
        reg.upsert(sap);
        reg.set_fx_rate_to_base("EUR", 1.10);

        let mut acct = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, reg)
            .with_fx_options(false, 2.0, 500.0); // 5% APR EUR debit carry

        // Buy 100 SAP @ 100 EUR (EUR notional = 10,000, USD notional = 11,000)
        let mut buy_sap = Fill {
            fill_id: "eur1".into(),
            order_id: "oeur1".into(),
            symbol: "SAP".into(),
            side: OrderSide::Buy,
            quantity: 100.0,
            price: 100.0,
            fee: 11.0, // $11 = 10 EUR fee
            slippage: 0.0,
            ts_ns: 1_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct.apply_fill(&mut buy_sap);
        let snap1 = acct.snapshot(1_000);
        assert_eq!(snap1.base_currency, "USD");
        assert!((snap1.cash_balances["USD"] - 100_000.0).abs() < 1e-6);
        assert!((snap1.cash_balances["EUR"] - (-10_010.0)).abs() < 1e-6);
        assert!((snap1.cash - (100_000.0 - 10_010.0 * 1.10)).abs() < 1e-6);
        assert!((snap1.equity - (100_000.0 - 11.0)).abs() < 1e-6);

        // Dividend of 2.00 EUR/share settles into EUR bucket (+200 EUR -> -9,810 EUR)
        acct.apply_corporate_action(&CorporateAction {
            symbol: "SAP".into(),
            ts_ns: 2_000,
            kind: CorporateActionKind::Dividend {
                cash_per_share: 2.0,
                pay_ts_ns: None,
                withholding_tax_rate: 0.0,
            },
        });
        assert!((acct.cash_balances["EUR"] - (-9_810.0)).abs() < 1e-6);
        assert!((acct.total_dividend_cash - 220.0).abs() < 1e-6);

        // FX move: EUR/USD moves 1.10 -> 1.20; total USD cash & mark-to-market reflect new FX
        acct.set_fx_rate("EUR", 1.20);
        let mut marks = HashMap::new();
        marks.insert("SAP".to_string(), 100.0);
        acct.mark_to_market(&marks);
        let snap_fx = acct.snapshot(3_000);
        assert!((snap_fx.cash - (100_000.0 - 9_810.0 * 1.20)).abs() < 1e-6);
        assert!((snap_fx.equity - (100_000.0 - 10.0 * 1.20 + 200.0 * 1.20)).abs() < 1e-5);

        // 365 days carry at 5% EUR borrow APR & 10% USD margin rate:
        // free_settled_cash is positive, so only EUR borrow carry (9,810 * 5% = 490.50 EUR) accrues!
        let carry_usd = acct.accrue_daily_carry(365, 0.10, 0.0);
        assert!((carry_usd - (9_810.0 * 0.05 * 1.20)).abs() < 1e-4);
        assert!((acct.cash_balances["EUR"] - (-9_810.0 * 1.05)).abs() < 1e-6);
        assert!((acct.cash_balances["USD"] - 100_000.0).abs() < 1e-6);

        // 2. Cash / auto_fx_sweep = true sweeps EUR deficit immediately against USD with spread bps
        let mut reg_sweep = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
        let mut sap2 = SymbolProperties::preset_for("SAP");
        sap2.symbol = "SAP".into();
        sap2.quote_currency = "EUR".into();
        sap2.contract_multiplier = 1.0;
        reg_sweep.upsert(sap2);
        reg_sweep.set_fx_rate_to_base("EUR", 1.10);
        let mut acct_sweep =
            PortfolioAccountant::with_config(50_000.0, AccountType::Cash, reg_sweep)
                .with_fx_options(true, 10.0, 0.0); // 10 bps FX spread

        let mut buy_sap2 = Fill {
            fill_id: "eur2".into(),
            order_id: "oeur2".into(),
            symbol: "SAP".into(),
            side: OrderSide::Buy,
            quantity: 100.0,
            price: 100.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 4_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct_sweep.apply_fill(&mut buy_sap2);
        let snap_sw = acct_sweep.snapshot(4_000);
        assert!(
            !snap_sw.cash_balances.contains_key("EUR"),
            "EUR deficit must be swept into USD"
        );
        let expected_sweep_fee = 11_000.0 * 0.0010;
        assert!((snap_sw.cash - (50_000.0 - 11_000.0 - expected_sweep_fee)).abs() < 1e-6);
        assert!((acct_sweep.total_fees - expected_sweep_fee).abs() < 1e-6);

        // 3. Margin account with both USD and EUR deficits must NOT double-charge foreign debit
        let mut reg_dbl = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
        reg_dbl.set_fx_rate_to_base("EUR", 1.00);
        let mut acct_dbl = PortfolioAccountant::with_config(0.0, AccountType::Margin, reg_dbl)
            .with_fx_options(false, 0.0, 500.0); // 5% EUR debit carry
        acct_dbl.apply_cash_delta_in_ccy("USD", -10_000.0);
        acct_dbl.apply_cash_delta_in_ccy("EUR", -20_000.0);
        let carry_dbl = acct_dbl.accrue_daily_carry(365, 0.10, 0.0);
        // Expected: EUR 20,000 * 5% = 1,000 + USD 10,000 * 10% = 1,000 => 2,000 total (not 4,000!)
        assert!(
            (carry_dbl - 2_000.0).abs() < 1e-4,
            "expected 2000.0 without double-charging EUR debit, got {carry_dbl}"
        );

        // 4. Reconcile-safe live funding tracking (`apply_cash = false`)
        let mut reg_perp = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Crypto));
        reg_perp.upsert(SymbolProperties::preset_for("BTCUSDT"));
        let mut acct_perp =
            PortfolioAccountant::with_config(50_000.0, AccountType::Margin, reg_perp);
        let mut buy_btc = Fill {
            fill_id: "bf1".into(),
            order_id: "obf1".into(),
            symbol: "BTCUSDT".into(),
            side: OrderSide::Buy,
            quantity: 1.0,
            price: 60_000.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 1,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct_perp.apply_fill(&mut buy_btc);
        let cash_before = acct_perp.cash;
        let msg = acct_perp
            .settle_live_funding("BTCUSDT", 2.0, 60_000.0, false)
            .expect("funding message");
        assert!(msg.contains("[FUNDING]") && msg.contains("exchange-reconciled"));
        assert!((acct_perp.total_funding_cash - (-12.0)).abs() < 1e-6);
        assert!((acct_perp.cash - cash_before).abs() < 1e-6);
    }

    #[test]
    fn option_expiry_cash_settlement_physical_exercise_assignment_and_bp_guard() {
        let exp_ts = quantlab_core::ymd_to_expiry_ts_ns(20261218, 21, 0).unwrap();
        let mut reg = SymbolPropertiesRegistry::new("USD", Some(AssetClass::OptionContract));
        reg.upsert(quantlab_core::SymbolProperties {
            symbol: "SPX-20261218-5000-C".into(),
            asset_class: AssetClass::OptionContract,
            contract_multiplier: 100.0,
            ..Default::default()
        });
        reg.upsert(quantlab_core::SymbolProperties {
            symbol: "AAPL-20261218-100-C".into(),
            asset_class: AssetClass::OptionContract,
            contract_multiplier: 100.0,
            ..Default::default()
        });
        reg.upsert(quantlab_core::SymbolProperties {
            symbol: "AAPL-20261218-105-P".into(),
            asset_class: AssetClass::OptionContract,
            contract_multiplier: 100.0,
            ..Default::default()
        });
        reg.upsert(quantlab_core::SymbolProperties {
            symbol: "AAPL".into(),
            asset_class: AssetClass::Equity,
            contract_multiplier: 1.0,
            ..Default::default()
        });

        // 1. Cash-settled index option payoff credited directly to cash_balances["USD"].
        let mut acct_cash =
            PortfolioAccountant::with_config(10_000.0, AccountType::Cash, reg.clone());
        let mut buy_spx = Fill {
            fill_id: "f1".into(),
            order_id: "o1".into(),
            symbol: "SPX-20261218-5000-C".into(),
            side: OrderSide::Buy,
            quantity: 1.0,
            price: 10.0, // $1,000 premium
            fee: 0.0,
            slippage: 0.0,
            ts_ns: exp_ts - 10_000_000_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct_cash.apply_fill(&mut buy_spx);
        assert!((acct_cash.cash_balances["USD"] - 9_000.0).abs() < 1e-6);
        let logs = acct_cash.settle_expiring_options(
            exp_ts,
            &HashMap::from([("SPX".into(), 5025.0)]),
            0.01,
        );
        assert!(logs.iter().any(|l| l.contains("[OPTION_EXPIRY]")));
        // Payoff = (5025 - 5000) * 100 * 1 = $2,500 -> cash = 9,000 + 2,500 = 11,500
        assert!((acct_cash.cash_balances["USD"] - 11_500.0).abs() < 1e-6);
        assert!(acct_cash.positions.is_empty());

        // 2. Physical long Call auto-exercise + Cash-account 15m BP warning + short Put assignment.
        let mut buy_call = Fill {
            fill_id: "f2".into(),
            order_id: "o2".into(),
            symbol: "AAPL-20261218-100-C".into(),
            side: OrderSide::Buy,
            quantity: 2.0,
            price: 2.0, // $400 premium; exercise requires 200 * $100 = $20,000 > $11,100 cash!
            fee: 0.0,
            slippage: 0.0,
            ts_ns: exp_ts - 600_000_000_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct_cash.apply_fill(&mut buy_call);
        let bp_warns = acct_cash.check_expiring_option_buying_power(
            exp_ts - 10 * 60 * 1_000_000_000,
            &HashMap::from([("AAPL".into(), 102.0)]),
            0.01,
        );
        assert!(
            bp_warns.iter().any(|w| w.contains("[OPTION_BP_GUARD]")),
            "Expected 15m cash-account buying power warning"
        );

        let mut acct_m = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, reg);
        let mut buy_c = buy_call;
        buy_c.fill_id = "f3".into();
        buy_c.quantity = 1.0;
        let mut sell_p = Fill {
            fill_id: "f4".into(),
            order_id: "o4".into(),
            symbol: "AAPL-20261218-105-P".into(),
            side: OrderSide::Sell,
            quantity: 1.0,
            price: 4.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: exp_ts - 600_000_000_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct_m.apply_fill(&mut buy_c);
        acct_m.apply_fill(&mut sell_p);
        let exp_logs =
            acct_m.settle_expiring_options(exp_ts, &HashMap::from([("AAPL".into(), 102.0)]), 0.01);
        // 100C ITM long -> +100 AAPL @ 100; 105P ITM short -> assigned +100 AAPL @ 105 => +200 AAPL @ 102.5 avg
        assert!(exp_logs.iter().any(|l| l.contains("[OPTION_EXPIRY]")));
        assert!(exp_logs.iter().any(|l| l.contains("[OPTION_ASSIGNMENT]")));
        let aapl = acct_m.positions.get("AAPL").expect("underlying shares");
        assert!((aapl.quantity - 200.0).abs() < 1e-6);
        assert!((aapl.avg_cost - 102.5).abs() < 1e-6);
        // Cash: 100,000 - 200 + 400 - 10,000 - 10,500 = 79,700
        assert!((acct_m.cash_balances["USD"] - 79_700.0).abs() < 1e-4);
    }

    #[test]
    fn v340_tax_lots_fifo_lifo_hifo_and_wash_sale_and_st_lt_splits() {
        let day = 86_400_000_000_000_i64;
        let t0 = 1_704_067_200_000_000_000_i64;

        let mk_fill = |id: &str, side: OrderSide, qty: f64, px: f64, ts_ns: i64| Fill {
            fill_id: id.into(),
            order_id: id.into(),
            symbol: "AAPL".into(),
            side,
            quantity: qty,
            price: px,
            fee: 0.0,
            slippage: 0.0,
            ts_ns,
            realized_pnl: 0.0,
            is_maker: false,
        };

        // Lot 1: 10 @ $100 (t=0, >365d old when sold at day 400), Lot 2: 10 @ $150 (t=day 380).
        // Sell 10 @ $120 on day 400:
        // - FIFO closes Lot 1 ($100) => +$200 LONG-TERM
        // - LIFO closes Lot 2 ($150) => -$300 SHORT-TERM
        // - HIFO closes Lot 2 ($150) => -$300 SHORT-TERM
        for (method, exp_pnl, exp_st, exp_lt) in [
            (TaxLotMethod::Fifo, 200.0, 0.0, 200.0),
            (TaxLotMethod::Lifo, -300.0, -300.0, 0.0),
            (TaxLotMethod::Hifo, -300.0, -300.0, 0.0),
        ] {
            let mut acct = PortfolioAccountant::with_config(
                100_000.0,
                AccountType::Margin,
                SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity)),
            )
            .with_tax_and_dividend_options(method, false, false, 0.0);
            acct.apply_fill(&mut mk_fill("b1", OrderSide::Buy, 10.0, 100.0, t0));
            acct.apply_fill(&mut mk_fill(
                "b2",
                OrderSide::Buy,
                10.0,
                150.0,
                t0 + 380 * day,
            ));
            let mut sell = mk_fill("s1", OrderSide::Sell, 10.0, 120.0, t0 + 400 * day);
            acct.apply_fill(&mut sell);
            assert!((sell.realized_pnl - exp_pnl).abs() < 1e-6, "{method:?}");
            assert!(
                (acct.short_term_realized_gains - exp_st).abs() < 1e-6,
                "{method:?}"
            );
            assert!(
                (acct.long_term_realized_gains - exp_lt).abs() < 1e-6,
                "{method:?}"
            );
        }

        // Wash-Sale: buy 10 @ $100, sell 10 @ $80 (-$200 loss on day 10), rebuy 10 @ $82 on day 20.
        // Disallowed loss = $200 carried into replacement lot; selling replacement @ $110 yields
        // economic gain +$280 minus $200 basis adj = +$80 taxable ST gain!
        let mut ws = PortfolioAccountant::with_config(
            100_000.0,
            AccountType::Margin,
            SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity)),
        )
        .with_tax_and_dividend_options(TaxLotMethod::Fifo, true, false, 0.0);
        ws.apply_fill(&mut mk_fill("w1", OrderSide::Buy, 10.0, 100.0, t0));
        ws.apply_fill(&mut mk_fill(
            "w2",
            OrderSide::Sell,
            10.0,
            80.0,
            t0 + 10 * day,
        ));
        ws.apply_fill(&mut mk_fill(
            "w3",
            OrderSide::Buy,
            10.0,
            82.0,
            t0 + 20 * day,
        ));
        assert!((ws.disallowed_wash_sale_loss - 200.0).abs() < 1e-6);
        let lot = ws.tax_lots["AAPL"].front().unwrap();
        assert!((lot.wash_sale_basis_adj - 20.0).abs() < 1e-6);
        assert_eq!(lot.holding_period_start_ts_ns, t0);
        ws.apply_fill(&mut mk_fill(
            "w4",
            OrderSide::Sell,
            10.0,
            110.0,
            t0 + 30 * day,
        ));
        // Net ST tax gain = -200 (loss sale) + (280 - 200) (adjusted replacement sale) = -120
        assert!((ws.short_term_realized_gains - (-120.0)).abs() < 1e-6);
    }

    #[test]
    fn v340_ex_pay_date_dividend_receivable_withholding_tax_and_drip() {
        let day = 86_400_000_000_000_i64;
        let t_ex = 1_704_067_200_000_000_000_i64;
        let t_pay = t_ex + 14 * day;

        let mut reg = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
        let mut aapl = SymbolProperties::preset_for("AAPL");
        aapl.allow_fractional = true;
        reg.upsert(aapl);

        let mut acct = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, reg)
            .with_tax_and_dividend_options(TaxLotMethod::Fifo, false, true, 0.15);
        acct.apply_fill(&mut Fill {
            fill_id: "d1".into(),
            order_id: "od1".into(),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            quantity: 100.0,
            price: 100.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: t_ex - day,
            realized_pnl: 0.0,
            is_maker: false,
        });

        // Ex-Date: $2.00/sh * 100 = $200 gross; 15% WHT => $170 net accrued into dividend_receivable.
        let msg_ex = acct
            .apply_corporate_action(&CorporateAction {
                symbol: "AAPL".into(),
                ts_ns: t_ex,
                kind: CorporateActionKind::Dividend {
                    cash_per_share: 2.0,
                    pay_ts_ns: Some(t_pay),
                    withholding_tax_rate: 0.15,
                },
            })
            .unwrap();
        assert!(msg_ex.contains("[DIVIDEND_EX]"));
        let snap_ex = acct.snapshot(t_ex);
        assert!((snap_ex.cash - 90_000.0).abs() < 1e-6);
        assert!((snap_ex.dividend_receivable - 170.0).abs() < 1e-6);
        assert!((snap_ex.equity - 100_170.0).abs() < 1e-6);

        // Pay-Date: DRIP reinvests $170 at $100/sh => +1.7 shares (zero residual cash).
        let pay_logs =
            acct.settle_due_dividends(t_pay, Some(&HashMap::from([("AAPL".into(), 100.0)])));
        assert!(pay_logs.iter().any(|l| l.contains("[DRIP]")));
        let snap_pay = acct.snapshot(t_pay);
        assert!(snap_pay.dividend_receivable.abs() < 1e-9);
        assert!((snap_pay.positions["AAPL"].quantity - 101.7).abs() < 1e-6);
        assert!((snap_pay.equity - 100_170.0).abs() < 1e-6);
    }

    #[test]
    fn v340_wash_sale_under_average_cost_and_hifo_short_cover() {
        let day = 86_400_000_000_000_i64;
        let t0 = 1_735_689_600_000_000_000_i64;

        // 1. Wash-sale tracking under default TaxLotMethod::AverageCost (uses FIFO lot depletion).
        let mut ws_acct = PortfolioAccountant::with_config(
            100_000.0,
            AccountType::Margin,
            SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity)),
        )
        .with_tax_and_dividend_options(TaxLotMethod::AverageCost, true, false, 0.0);

        let mut f_buy1 = Fill {
            fill_id: "b1".into(),
            order_id: "ob1".into(),
            symbol: "AMD".into(),
            side: OrderSide::Buy,
            quantity: 10.0,
            price: 100.0,
            fee: 0.0,
            slippage: 0.0,
            realized_pnl: 0.0,
            is_maker: false,
            ts_ns: t0,
        };
        ws_acct.apply_fill(&mut f_buy1);
        let mut f_sell_loss = Fill {
            fill_id: "s1".into(),
            order_id: "os1".into(),
            symbol: "AMD".into(),
            side: OrderSide::Sell,
            quantity: 10.0,
            price: 80.0,
            fee: 0.0,
            slippage: 0.0,
            realized_pnl: 0.0,
            is_maker: false,
            ts_ns: t0 + 2 * day,
        };
        ws_acct.apply_fill(&mut f_sell_loss);
        // Repurchase within 30 days triggers wash-sale loss disallowance & basis carryforward.
        let mut f_repurchase = Fill {
            fill_id: "b2".into(),
            order_id: "ob2".into(),
            symbol: "AMD".into(),
            side: OrderSide::Buy,
            quantity: 10.0,
            price: 85.0,
            fee: 0.0,
            slippage: 0.0,
            realized_pnl: 0.0,
            is_maker: false,
            ts_ns: t0 + 5 * day,
        };
        ws_acct.apply_fill(&mut f_repurchase);
        assert!(
            (ws_acct.disallowed_wash_sale_loss - 200.0).abs() < 1e-6,
            "expected $200 wash-sale disallowance under AverageCost, got {}",
            ws_acct.disallowed_wash_sale_loss
        );
        let repl_lot = ws_acct.tax_lots["AMD"].front().unwrap();
        assert!((repl_lot.unit_cost_base + repl_lot.wash_sale_basis_adj - 105.0).abs() < 1e-6);

        // 2. TaxLotMethod::Hifo short cover closes lowest-cost short lot first to minimize taxable gain.
        let mut hifo_acct = PortfolioAccountant::with_config(
            100_000.0,
            AccountType::Margin,
            SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity)),
        )
        .with_tax_and_dividend_options(TaxLotMethod::Hifo, false, false, 0.0);

        let mut s_high = Fill {
            fill_id: "sh".into(),
            order_id: "osh".into(),
            symbol: "NVDA".into(),
            side: OrderSide::Sell,
            quantity: 10.0,
            price: 120.0,
            fee: 0.0,
            slippage: 0.0,
            realized_pnl: 0.0,
            is_maker: false,
            ts_ns: t0,
        };
        hifo_acct.apply_fill(&mut s_high);
        let mut s_low = Fill {
            fill_id: "sl".into(),
            order_id: "osl".into(),
            symbol: "NVDA".into(),
            side: OrderSide::Sell,
            quantity: 10.0,
            price: 90.0,
            fee: 0.0,
            slippage: 0.0,
            realized_pnl: 0.0,
            is_maker: false,
            ts_ns: t0 + day,
        };
        hifo_acct.apply_fill(&mut s_low);
        // Cover 10 shares at $80: covering the $90 short lot yields +$100 taxable gain
        // instead of +$400 (from covering the $120 short lot).
        let mut cover = Fill {
            fill_id: "cv".into(),
            order_id: "ocv".into(),
            symbol: "NVDA".into(),
            side: OrderSide::Buy,
            quantity: 10.0,
            price: 80.0,
            fee: 0.0,
            slippage: 0.0,
            realized_pnl: 0.0,
            is_maker: false,
            ts_ns: t0 + 2 * day,
        };
        hifo_acct.apply_fill(&mut cover);
        assert!(
            (hifo_acct.short_term_realized_gains - 100.0).abs() < 1e-6,
            "expected HIFO short cover to realize +$100 (lowest-entry lot), got {}",
            hifo_acct.short_term_realized_gains
        );
        let rem = hifo_acct.tax_lots["NVDA"].front().unwrap();
        assert!((rem.unit_cost_base - 120.0).abs() < 1e-6);
    }

    #[test]
    fn v360_short_borrow_bps_ann_accrual_and_tax_lot_summaries() {
        let day = 86_400_000_000_000_i64;
        let t0 = 1_760_000_000_000_000_000_i64;
        let mut reg = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
        reg.upsert(SymbolProperties {
            symbol: "GME".into(),
            asset_class: AssetClass::Equity,
            short_borrow_bps_ann: Some(1_825.0), // 18.25% APR = 5 bps/day on 365-day basis
            ..Default::default()
        });

        let mut acct = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, reg)
            .with_tax_and_dividend_options(TaxLotMethod::Hifo, true, false, 0.0);

        // 1. Short 100 GME @ $200 ($20,000 short notional). Even with global borrow rate = 0.0,
        //    per-symbol short_borrow_bps_ann (1,825 bps = 18.25%) must accrue $10.00/day.
        let mut short_gme = Fill {
            fill_id: "sg1".into(),
            order_id: "osg1".into(),
            symbol: "GME".into(),
            side: OrderSide::Sell,
            quantity: 100.0,
            price: 200.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: t0,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct.apply_fill(&mut short_gme);
        acct.mark_to_market(&HashMap::from([("GME".into(), 200.0)]));
        let daily_fee = acct.accrue_daily_carry(1, 0.0, 0.0);
        let expected_fee = 20_000.0 * 0.1825 / 365.0; // $10.00
        assert!(
            (daily_fee - expected_fee).abs() < 1e-4,
            "expected $10.00 daily short borrow carry from short_borrow_bps_ann, got {daily_fee}"
        );
        assert!((acct.total_carry_cost - expected_fee).abs() < 1e-4);

        // 2. Long AAPL lot held > 365 days -> Long-Term unrealized gain in tax_lot_summaries.
        let mut buy_aapl = Fill {
            fill_id: "ba1".into(),
            order_id: "oba1".into(),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            quantity: 50.0,
            price: 100.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: t0,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct.apply_fill(&mut buy_aapl);
        acct.mark_to_market(&HashMap::from([("AAPL".into(), 120.0)])); // +20% (+2,000 bps)

        // 3. Buy & realize a loss on TSLA within 30 days -> wash_sale_restricted = true!
        let mut buy_tsla = Fill {
            fill_id: "bt1".into(),
            order_id: "obt1".into(),
            symbol: "TSLA".into(),
            side: OrderSide::Buy,
            quantity: 20.0,
            price: 300.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: t0 + 370 * day,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct.apply_fill(&mut buy_tsla);
        let mut sell_tsla_loss = Fill {
            fill_id: "st1".into(),
            order_id: "ost1".into(),
            symbol: "TSLA".into(),
            side: OrderSide::Sell,
            quantity: 10.0,
            price: 250.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: t0 + 375 * day,
            realized_pnl: 0.0,
            is_maker: false,
        };
        acct.apply_fill(&mut sell_tsla_loss);
        acct.mark_to_market(&HashMap::from([("TSLA".into(), 250.0)]));

        let snap = acct.snapshot(t0 + 380 * day);
        let aapl_tax = snap
            .tax_lot_summaries
            .get("AAPL")
            .expect("AAPL tax summary");
        assert!(
            aapl_tax.unrealized_lt_gain_bps > 1_500.0,
            "AAPL held >365d should classify as LT gain bps, got {:?}",
            aapl_tax
        );
        assert!(!aapl_tax.wash_sale_restricted);

        let tsla_tax = snap
            .tax_lot_summaries
            .get("TSLA")
            .expect("TSLA tax summary");
        assert!(
            tsla_tax.wash_sale_restricted,
            "TSLA with recent realized loss within 30 days must mark wash_sale_restricted=true"
        );
        assert!(
            tsla_tax.unrealized_st_gain_bps < -1_500.0,
            "Remaining TSLA lot should show ST unrealized loss bps, got {:?}",
            tsla_tax
        );
    }
}
