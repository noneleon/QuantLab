use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::types::{AssetClass, OrderSide, TimestampNs};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum DatasetSchemaKind {
    #[default]
    Bars,
    Ticks,
    OrderBookL2,
    OptionChain,
}

fn default_quote_currency() -> String {
    "USD".to_string()
}
fn default_one() -> f64 {
    1.0
}
fn default_tick_size() -> f64 {
    0.01
}
fn default_init_margin() -> f64 {
    0.25
}
fn default_maint_margin() -> f64 {
    0.20
}

#[inline]
fn round_decimal(val: f64) -> f64 {
    if !val.is_finite() {
        return 0.0;
    }
    if val.abs() < 1e7 {
        (val * 1e10).round() / 1e10
    } else {
        val
    }
}

fn default_true() -> bool {
    true
}

/// Multi-asset exchange contract specification governing notional valuation, margin collateral,
/// FX conversion to account base currency, US equity short-locate/borrow rules, and exchange
/// lot/tick order quantization.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SymbolProperties {
    pub symbol: String,
    pub asset_class: AssetClass,
    #[serde(default = "default_quote_currency")]
    pub quote_currency: String,
    /// Conversion multiplier from `quote_currency` into the account base currency (default `1.0`).
    #[serde(default = "default_one")]
    pub fx_rate_to_base: f64,
    #[serde(default = "default_one")]
    pub contract_multiplier: f64,
    #[serde(default = "default_tick_size")]
    pub tick_size: f64,
    #[serde(default = "default_one")]
    pub lot_size: f64,
    #[serde(default = "default_one")]
    pub min_order_qty: f64,
    #[serde(default = "default_one")]
    pub min_notional: f64,
    #[serde(default = "default_init_margin")]
    pub initial_margin_rate: f64,
    #[serde(default = "default_maint_margin")]
    pub maintenance_margin_rate: f64,
    #[serde(default = "default_true")]
    pub shortable: bool,
    #[serde(default = "default_true")]
    pub easy_to_borrow: bool,
    /// Optional locate share inventory ceiling for hard-to-borrow short sales.
    #[serde(default)]
    pub locate_max_qty: Option<f64>,
    /// Optional per-symbol annualized stock-loan fee override (e.g. `0.15` = 15%/yr HTB).
    #[serde(default)]
    pub short_borrow_apr: Option<f64>,
    /// Allows sub-share fractional US equity orders (e.g. Alpaca fractional trading).
    #[serde(default)]
    pub allow_fractional: bool,
}

impl Default for SymbolProperties {
    fn default() -> Self {
        Self {
            symbol: "DEFAULT".to_string(),
            asset_class: AssetClass::Equity,
            quote_currency: default_quote_currency(),
            fx_rate_to_base: 1.0,
            contract_multiplier: 1.0,
            tick_size: 0.01,
            lot_size: 1.0,
            min_order_qty: 1.0,
            min_notional: 1.0,
            initial_margin_rate: 0.25,
            maintenance_margin_rate: 0.20,
            shortable: true,
            easy_to_borrow: true,
            locate_max_qty: None,
            short_borrow_apr: None,
            allow_fractional: false,
        }
    }
}

impl SymbolProperties {
    pub fn normalized(&self) -> Self {
        let mut out = self.clone();
        out.symbol = out.symbol.trim().to_uppercase();
        out.quote_currency = {
            let c = out.quote_currency.trim().to_uppercase();
            if c.is_empty() {
                "USD".to_string()
            } else {
                c
            }
        };
        if !out.fx_rate_to_base.is_finite() || out.fx_rate_to_base <= 0.0 {
            out.fx_rate_to_base = 1.0;
        }
        if !out.contract_multiplier.is_finite() || out.contract_multiplier <= 0.0 {
            out.contract_multiplier = 1.0;
        }
        if !out.tick_size.is_finite() || out.tick_size < 0.0 {
            out.tick_size = 0.0;
        }
        if !out.lot_size.is_finite() || out.lot_size < 0.0 {
            out.lot_size = 0.0;
        }
        if !out.min_order_qty.is_finite() || out.min_order_qty < 0.0 {
            out.min_order_qty = 0.0;
        }
        if !out.min_notional.is_finite() || out.min_notional < 0.0 {
            out.min_notional = 0.0;
        }
        if !out.initial_margin_rate.is_finite() || out.initial_margin_rate <= 0.0 {
            out.initial_margin_rate = 0.25;
        }
        if !out.maintenance_margin_rate.is_finite() || out.maintenance_margin_rate <= 0.0 {
            out.maintenance_margin_rate =
                (out.initial_margin_rate * 0.8).min(out.initial_margin_rate);
        }
        if let Some(cap) = out.locate_max_qty {
            if !cap.is_finite() || cap < 0.0 {
                out.locate_max_qty = None;
            }
        }
        if let Some(apr) = out.short_borrow_apr {
            if !apr.is_finite() || apr < 0.0 {
                out.short_borrow_apr = None;
            }
        }
        out
    }

    pub fn effective_lot_size(&self) -> f64 {
        if self.allow_fractional && self.asset_class == AssetClass::Equity && self.lot_size >= 1.0 {
            0.0001
        } else {
            self.lot_size
        }
    }

    /// Rounds a signed or unsigned order quantity toward zero to the nearest `lot_size` multiple
    /// (supporting sub-share lots when `allow_fractional` is enabled for US equities).
    pub fn quantize_qty_toward_zero(&self, qty: f64) -> f64 {
        if !qty.is_finite() || qty == 0.0 {
            return 0.0;
        }
        let lot = self.effective_lot_size();
        if lot <= 0.0 || !lot.is_finite() {
            return qty;
        }
        let steps = ((qty.abs() / lot) + 1e-9).floor();
        round_decimal(qty.signum() * steps * lot)
    }

    /// Rounds a trigger/stop price to the nearest valid `tick_size` increment.
    pub fn quantize_price_nearest(&self, price: f64) -> f64 {
        if !price.is_finite()
            || price <= 0.0
            || self.tick_size <= 0.0
            || !self.tick_size.is_finite()
        {
            return price;
        }
        let steps = (price / self.tick_size).round().max(1.0);
        round_decimal(steps * self.tick_size)
    }

    /// Side-conservative tick quantization for passive maker quotes and limit prices:
    /// - `OrderSide::Buy` (Bid): floors to `tick_size` so rounding never pays above limit or crosses ask.
    /// - `OrderSide::Sell` (Ask): ceils to `tick_size` so rounding never sells below limit or crosses bid.
    pub fn quantize_passive_quote_price(&self, price: f64, side: OrderSide) -> f64 {
        if !price.is_finite()
            || price <= 0.0
            || self.tick_size <= 0.0
            || !self.tick_size.is_finite()
        {
            return price;
        }
        let steps = match side {
            OrderSide::Buy => ((price / self.tick_size) + 1e-9).floor().max(1.0),
            OrderSide::Sell => ((price / self.tick_size) - 1e-9).ceil().max(1.0),
        };
        round_decimal(steps * self.tick_size)
    }

    pub fn unit_scale(&self, fx_override: Option<f64>) -> f64 {
        let fx = fx_override
            .filter(|r| r.is_finite() && *r > 0.0)
            .unwrap_or(self.fx_rate_to_base);
        let mult = if self.contract_multiplier.is_finite() && self.contract_multiplier > 0.0 {
            self.contract_multiplier
        } else {
            1.0
        };
        mult * fx
    }

    pub fn notional_in_base(&self, qty: f64, price: f64, fx_override: Option<f64>) -> f64 {
        qty.abs() * price * self.unit_scale(fx_override)
    }

    /// Returns built-in institutional contract specifications across US Equities, CME Futures,
    /// G10 Forex pairs, and major Crypto spot/perpetual pairs.
    pub fn list_builtin_presets() -> Vec<Self> {
        let equity = |sym: &str| Self {
            symbol: sym.to_string(),
            asset_class: AssetClass::Equity,
            quote_currency: "USD".to_string(),
            fx_rate_to_base: 1.0,
            contract_multiplier: 1.0,
            tick_size: 0.01,
            lot_size: 1.0,
            min_order_qty: 1.0,
            min_notional: 1.0,
            initial_margin_rate: 0.25,
            maintenance_margin_rate: 0.20,
            ..Self::default()
        };
        let future = |sym: &str, mult: f64, tick: f64, init_m: f64, maint_m: f64| Self {
            symbol: sym.to_string(),
            asset_class: AssetClass::Futures,
            quote_currency: "USD".to_string(),
            fx_rate_to_base: 1.0,
            contract_multiplier: mult,
            tick_size: tick,
            lot_size: 1.0,
            min_order_qty: 1.0,
            min_notional: 1.0,
            initial_margin_rate: init_m,
            maintenance_margin_rate: maint_m,
            ..Self::default()
        };
        let fx = |sym: &str, quote: &str, fx_to_usd: f64, tick: f64| Self {
            symbol: sym.to_string(),
            asset_class: AssetClass::Forex,
            quote_currency: quote.to_string(),
            fx_rate_to_base: fx_to_usd,
            contract_multiplier: 1.0,
            tick_size: tick,
            lot_size: 1_000.0,
            min_order_qty: 1_000.0,
            min_notional: 100.0,
            initial_margin_rate: 0.02,
            maintenance_margin_rate: 0.01,
            ..Self::default()
        };
        let crypto = |sym: &str, quote: &str, tick: f64, lot: f64| Self {
            symbol: sym.to_string(),
            asset_class: AssetClass::Crypto,
            quote_currency: quote.to_string(),
            fx_rate_to_base: 1.0,
            contract_multiplier: 1.0,
            tick_size: tick,
            lot_size: lot,
            min_order_qty: lot,
            min_notional: 5.0,
            initial_margin_rate: 0.10,
            maintenance_margin_rate: 0.05,
            ..Self::default()
        };

        vec![
            // US Equities & Index ETFs
            equity("SPY"),
            equity("QQQ"),
            equity("IWM"),
            equity("DIA"),
            equity("AAPL"),
            equity("MSFT"),
            equity("NVDA"),
            equity("AMZN"),
            equity("GOOGL"),
            equity("META"),
            equity("TSLA"),
            // CME / NYMEX / COMEX / CBOT Futures
            future("ES", 50.0, 0.25, 0.05, 0.045),
            future("MES", 5.0, 0.25, 0.05, 0.045),
            future("NQ", 20.0, 0.25, 0.06, 0.054),
            future("MNQ", 2.0, 0.25, 0.06, 0.054),
            future("YM", 5.0, 1.0, 0.05, 0.045),
            future("RTY", 50.0, 0.10, 0.055, 0.05),
            future("CL", 1_000.0, 0.01, 0.07, 0.06),
            future("GC", 100.0, 0.10, 0.06, 0.055),
            future("ZN", 1_000.0, 0.015625, 0.025, 0.02),
            // G10 Forex Pairs
            fx("EURUSD", "USD", 1.0, 0.00001),
            fx("GBPUSD", "USD", 1.0, 0.00001),
            fx("AUDUSD", "USD", 1.0, 0.00001),
            fx("NZDUSD", "USD", 1.0, 0.00001),
            fx("USDJPY", "JPY", 1.0 / 150.0, 0.001),
            fx("EURJPY", "JPY", 1.0 / 150.0, 0.001),
            fx("GBPJPY", "JPY", 1.0 / 150.0, 0.001),
            fx("USDCAD", "CAD", 1.0 / 1.36, 0.00001),
            fx("USDCHF", "CHF", 1.12, 0.00001),
            fx("EURGBP", "GBP", 1.27, 0.00001),
            // Crypto Spot & Perpetual Pairs
            crypto("BTCUSDT", "USDT", 0.01, 0.0001),
            crypto("BTCUSD", "USD", 0.01, 0.0001),
            crypto("ETHUSDT", "USDT", 0.01, 0.001),
            crypto("ETHUSD", "USD", 0.01, 0.001),
            crypto("SOLUSDT", "USDT", 0.01, 0.01),
            crypto("SOLUSD", "USD", 0.01, 0.01),
            crypto("BNBUSDT", "USDT", 0.01, 0.01),
            crypto("XRPUSDT", "USDT", 0.0001, 1.0),
            crypto("DOGEUSDT", "USDT", 0.00001, 1.0),
        ]
    }

    pub fn preset_for(symbol: &str) -> Self {
        Self::preset_for_with_asset_hint(symbol, None)
    }

    pub fn preset_for_with_asset_hint(symbol: &str, hint: Option<AssetClass>) -> Self {
        let raw_upper = symbol.trim().to_uppercase();
        let compact: String = raw_upper
            .chars()
            .filter(|c| !matches!(c, '/' | '-' | '_'))
            .collect();

        for mut p in Self::list_builtin_presets() {
            if p.symbol == raw_upper || p.symbol == compact {
                p.symbol = raw_upper;
                return p;
            }
        }

        // Match CME futures contract codes with delivery month/year suffix (e.g. ESH6, ESM26, NQZ25, ES=F)
        let fut_root = extract_futures_root(&raw_upper);
        if let Some(root) = fut_root {
            for mut p in Self::list_builtin_presets() {
                if p.asset_class == AssetClass::Futures && p.symbol == root {
                    p.symbol = raw_upper;
                    return p;
                }
            }
        }

        // Heuristic fallback for unlisted Crypto pairs (*USDT, *USDC, *-USD)
        if compact.ends_with("USDT")
            || compact.ends_with("USDC")
            || raw_upper.ends_with("-USD")
            || hint == Some(AssetClass::Crypto)
        {
            let quote = if compact.ends_with("USDT") {
                "USDT"
            } else if compact.ends_with("USDC") {
                "USDC"
            } else {
                "USD"
            };
            return Self {
                symbol: raw_upper,
                asset_class: AssetClass::Crypto,
                quote_currency: quote.to_string(),
                fx_rate_to_base: 1.0,
                contract_multiplier: 1.0,
                tick_size: 0.01,
                lot_size: 0.0001,
                min_order_qty: 0.0001,
                min_notional: 5.0,
                initial_margin_rate: 0.10,
                maintenance_margin_rate: 0.05,
                ..Self::default()
            };
        }

        if hint == Some(AssetClass::Forex) {
            let is_jpy = compact.ends_with("JPY");
            return Self {
                symbol: raw_upper,
                asset_class: AssetClass::Forex,
                quote_currency: if is_jpy {
                    "JPY".to_string()
                } else if compact.len() == 6 {
                    compact[3..6].to_string()
                } else {
                    "USD".to_string()
                },
                fx_rate_to_base: if is_jpy { 1.0 / 150.0 } else { 1.0 },
                contract_multiplier: 1.0,
                tick_size: if is_jpy { 0.001 } else { 0.00001 },
                lot_size: 1_000.0,
                min_order_qty: 1_000.0,
                min_notional: 100.0,
                initial_margin_rate: 0.02,
                maintenance_margin_rate: 0.01,
                ..Self::default()
            };
        }

        if hint == Some(AssetClass::Futures) {
            return Self {
                symbol: raw_upper,
                asset_class: AssetClass::Futures,
                quote_currency: "USD".to_string(),
                fx_rate_to_base: 1.0,
                contract_multiplier: 1.0,
                tick_size: 0.01,
                lot_size: 1.0,
                min_order_qty: 1.0,
                min_notional: 1.0,
                initial_margin_rate: 0.05,
                maintenance_margin_rate: 0.045,
                ..Self::default()
            };
        }

        Self {
            symbol: raw_upper,
            asset_class: hint.unwrap_or(AssetClass::Equity),
            ..Self::default()
        }
    }
}

fn extract_futures_root(sym: &str) -> Option<&str> {
    if let Some(root) = sym.strip_suffix("=F") {
        return Some(root);
    }
    const ROOTS: &[&str] = &["MES", "MNQ", "RTY", "ES", "NQ", "YM", "CL", "GC", "ZN"];
    const MONTH_CODES: &[u8] = b"FGHJKMNQUVXZ";
    for &root in ROOTS {
        if let Some(rest) = sym.strip_prefix(root) {
            let bytes = rest.as_bytes();
            if (bytes.len() == 2 || bytes.len() == 3)
                && MONTH_CODES.contains(&bytes[0])
                && bytes[1..].iter().all(|b| b.is_ascii_digit())
            {
                return Some(root);
            }
        }
    }
    None
}

/// Resolved registry of contract specifications and live FX conversion rates to `base_currency`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SymbolPropertiesRegistry {
    pub base_currency: String,
    pub default_asset_class: Option<AssetClass>,
    pub overrides: BTreeMap<String, SymbolProperties>,
    pub fx_rates_to_base: BTreeMap<String, f64>,
}

impl Default for SymbolPropertiesRegistry {
    fn default() -> Self {
        Self::new("USD", None)
    }
}

impl SymbolPropertiesRegistry {
    pub fn new(base_currency: &str, default_asset_class: Option<AssetClass>) -> Self {
        let base = {
            let b = base_currency.trim().to_uppercase();
            if b.is_empty() {
                "USD".to_string()
            } else {
                b
            }
        };
        let mut fx_rates_to_base = BTreeMap::new();
        fx_rates_to_base.insert(base.clone(), 1.0);
        if base == "USD" {
            fx_rates_to_base.insert("USDT".to_string(), 1.0);
            fx_rates_to_base.insert("USDC".to_string(), 1.0);
        }
        Self {
            base_currency: base,
            default_asset_class,
            overrides: BTreeMap::new(),
            fx_rates_to_base,
        }
    }

    pub fn upsert(&mut self, mut props: SymbolProperties) {
        props = props.normalized();
        if !props.symbol.is_empty() {
            if props.quote_currency != self.base_currency && props.fx_rate_to_base > 0.0 {
                self.fx_rates_to_base
                    .insert(props.quote_currency.clone(), props.fx_rate_to_base);
            }
            self.overrides.insert(props.symbol.clone(), props);
        }
    }

    pub fn extend_overrides(&mut self, map: &BTreeMap<String, SymbolProperties>) {
        for (k, v) in map {
            let mut p = v.clone();
            if p.symbol.trim().is_empty() || p.symbol == "DEFAULT" {
                p.symbol = k.clone();
            }
            self.upsert(p);
        }
    }

    pub fn set_fx_rate_to_base(&mut self, currency: &str, rate: f64) {
        let cur = currency.trim().to_uppercase();
        if !cur.is_empty() && rate.is_finite() && rate > 0.0 {
            self.fx_rates_to_base.insert(cur, rate);
        }
    }

    /// Updates live FX conversion table whenever a direct FX pair involving `base_currency`
    /// prints a market price (e.g. `USDJPY = 152.0` -> `JPY -> 1/152`, `EURUSD = 1.08` -> `EUR -> 1.08`).
    pub fn update_fx_from_market_price(&mut self, symbol: &str, price: f64) {
        if !price.is_finite() || price <= 0.0 {
            return;
        }
        let compact: String = symbol
            .trim()
            .to_uppercase()
            .chars()
            .filter(|c| c.is_ascii_alphabetic())
            .collect();
        if compact.len() != 6 {
            return;
        }
        let base_ccy = &compact[0..3];
        let quote_ccy = &compact[3..6];
        if quote_ccy == self.base_currency && base_ccy != self.base_currency {
            self.fx_rates_to_base.insert(base_ccy.to_string(), price);
        } else if base_ccy == self.base_currency && quote_ccy != self.base_currency {
            self.fx_rates_to_base
                .insert(quote_ccy.to_string(), 1.0 / price);
        }
    }

    pub fn resolve(&self, symbol: &str) -> SymbolProperties {
        let key = symbol.trim().to_uppercase();
        if let Some(ov) = self.overrides.get(&key) {
            let mut p = ov.clone();
            p.fx_rate_to_base = self.fx_rate_for(&p);
            return p;
        }
        if let Some(spec) = crate::options::parse_option_symbol(&key) {
            let mut opt_props = SymbolProperties {
                symbol: key,
                asset_class: AssetClass::OptionContract,
                quote_currency: "USD".to_string(),
                fx_rate_to_base: 1.0,
                contract_multiplier: spec.multiplier,
                tick_size: 0.01,
                lot_size: 1.0,
                min_order_qty: 1.0,
                min_notional: 0.0,
                initial_margin_rate: 1.0,
                maintenance_margin_rate: 1.0,
                ..SymbolProperties::default()
            };
            opt_props.fx_rate_to_base = self.fx_rate_for(&opt_props);
            return opt_props;
        }
        let mut preset =
            SymbolProperties::preset_for_with_asset_hint(&key, self.default_asset_class);
        preset.fx_rate_to_base = self.fx_rate_for(&preset);
        preset
    }

    pub fn fx_rate_for(&self, props: &SymbolProperties) -> f64 {
        let q = props.quote_currency.trim().to_uppercase();
        if q == self.base_currency || (self.base_currency == "USD" && (q == "USDT" || q == "USDC"))
        {
            return 1.0;
        }
        self.fx_rates_to_base
            .get(&q)
            .copied()
            .filter(|r| r.is_finite() && *r > 0.0)
            .unwrap_or_else(|| {
                if props.fx_rate_to_base.is_finite() && props.fx_rate_to_base > 0.0 {
                    props.fx_rate_to_base
                } else {
                    1.0
                }
            })
    }

    pub fn unit_scale(&self, symbol: &str) -> f64 {
        let props = self.resolve(symbol);
        props.contract_multiplier * props.fx_rate_to_base
    }

    pub fn notional_in_base(&self, symbol: &str, qty: f64, price: f64) -> f64 {
        let props = self.resolve(symbol);
        props.notional_in_base(qty, price, Some(props.fx_rate_to_base))
    }
}

/// Scheduled corporate action or derivative carry/roll event applied chronologically during replay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorporateAction {
    pub symbol: String,
    pub ts_ns: TimestampNs,
    #[serde(flatten)]
    pub kind: CorporateActionKind,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action_type", rename_all = "snake_case")]
pub enum CorporateActionKind {
    /// Stock/token split (`ratio = 10.0` for 10-for-1 forward split; `ratio = 0.1` for 1-for-10 reverse split).
    Split { ratio: f64 },
    /// Cash dividend per unit held on ex-date (`longs` receive cash; `shorts` pay dividend in lieu).
    Dividend { cash_per_share: f64 },
    /// Perpetual swap funding settlement in basis points (`rate_bps > 0` => longs pay shorts).
    FundingRate { rate_bps: f64 },
    /// Continuous futures contract roll (`price_offset = next_contract_price - expiring_contract_price`).
    FuturesRoll {
        price_offset: f64,
        #[serde(default)]
        next_contract: String,
    },
    /// Delisting liquidation: cancels open orders, settles open long/short positions into cash, and blocks zombie trading.
    Delisting {
        #[serde(default)]
        settlement_price: Option<f64>,
        #[serde(default)]
        reason: String,
    },
    /// Atomic ticker rename (`FB -> META`) migrating positions, cost basis, orders, history, and indicators.
    SymbolRename { new_symbol: String },
}

/// Canonical deduplication key matching `(ts_ns, symbol, action_type)`.
pub fn corporate_action_dedup_key(ca: &CorporateAction) -> (i64, String, &'static str) {
    let kind_tag = match ca.kind {
        CorporateActionKind::Split { .. } => "split",
        CorporateActionKind::Dividend { .. } => "dividend",
        CorporateActionKind::FundingRate { .. } => "funding_rate",
        CorporateActionKind::FuturesRoll { .. } => "futures_roll",
        CorporateActionKind::Delisting { .. } => "delisting",
        CorporateActionKind::SymbolRename { .. } => "symbol_rename",
    };
    (ca.ts_ns, ca.symbol.trim().to_uppercase(), kind_tag)
}

/// Standard 11 GICS equity sectors plus `Unknown`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "snake_case")]
pub enum GicsSector {
    CommunicationServices,
    ConsumerDiscretionary,
    ConsumerStaples,
    Energy,
    Financials,
    HealthCare,
    Industrials,
    InformationTechnology,
    Materials,
    RealEstate,
    Utilities,
    #[default]
    Unknown,
}

impl GicsSector {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CommunicationServices => "communication_services",
            Self::ConsumerDiscretionary => "consumer_discretionary",
            Self::ConsumerStaples => "consumer_staples",
            Self::Energy => "energy",
            Self::Financials => "financials",
            Self::HealthCare => "health_care",
            Self::Industrials => "industrials",
            Self::InformationTechnology => "information_technology",
            Self::Materials => "materials",
            Self::RealEstate => "real_estate",
            Self::Utilities => "utilities",
            Self::Unknown => "unknown",
        }
    }

    pub fn parse(raw: &str) -> Self {
        let s = raw
            .trim()
            .to_ascii_lowercase()
            .replace(['-', ' ', '/'], "_");
        match s.as_str() {
            "communication_services" | "communications" | "telecom" => Self::CommunicationServices,
            "consumer_discretionary" | "consumer_cyclical" => Self::ConsumerDiscretionary,
            "consumer_staples" | "consumer_defensive" => Self::ConsumerStaples,
            "energy" => Self::Energy,
            "financials" | "financial_services" | "financial" => Self::Financials,
            "health_care" | "healthcare" => Self::HealthCare,
            "industrials" | "industrial" => Self::Industrials,
            "information_technology" | "technology" | "tech" | "it" => Self::InformationTechnology,
            "materials" | "basic_materials" => Self::Materials,
            "real_estate" | "reits" => Self::RealEstate,
            "utilities" | "utility" => Self::Utilities,
            _ => Self::Unknown,
        }
    }
}

/// Point-in-time (PIT) corporate fundamental snapshot. Strictly invisible until `current_ts_ns >= filing_ts_ns`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct EquityFundamentalRecord {
    pub symbol: String,
    pub report_period: String,
    /// Filing/publication UTC timestamp enforcing strict point-in-time visibility.
    pub filing_ts_ns: TimestampNs,
    pub market_cap: Option<f64>,
    pub shares_outstanding: Option<f64>,
    pub sector: GicsSector,
    pub industry: String,
    pub pe_ratio: Option<f64>,
    pub pb_ratio: Option<f64>,
    pub ps_ratio: Option<f64>,
    pub ev_ebitda: Option<f64>,
    pub roe: Option<f64>,
    pub roa: Option<f64>,
    pub gross_margin: Option<f64>,
    pub operating_margin: Option<f64>,
    pub debt_to_equity: Option<f64>,
    pub fcf_yield: Option<f64>,
    pub revenue_growth_yoy: Option<f64>,
    pub eps_growth_yoy: Option<f64>,
    pub dividend_yield: Option<f64>,
}

/// Lightweight PIT fundamental + earnings summary attached to `UniverseCandidate`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct EquityFundamentalSummary {
    pub report_period: String,
    pub filing_ts_ns: TimestampNs,
    pub market_cap: Option<f64>,
    pub sector: GicsSector,
    pub pe_ratio: Option<f64>,
    pub pb_ratio: Option<f64>,
    pub roe: Option<f64>,
    pub fcf_yield: Option<f64>,
    pub dividend_yield: Option<f64>,
    pub days_to_next_earnings: Option<i32>,
    pub last_earnings_surprise_pct: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum EarningsSession {
    BeforeMarketOpen,
    #[default]
    AfterMarketClose,
    Intraday,
}

/// Scheduled or reported corporate earnings release event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct EarningsEvent {
    pub symbol: String,
    pub announce_ts_ns: TimestampNs,
    pub session: EarningsSession,
    pub eps_estimate: Option<f64>,
    pub eps_actual: Option<f64>,
    pub surprise_pct: Option<f64>,
    pub revenue_surprise_pct: Option<f64>,
}

/// Historical index constituent membership window preventing survivorship bias in universe panels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ConstituentWindow {
    pub start_ts_ns: TimestampNs,
    pub end_ts_ns: Option<TimestampNs>,
}

impl ConstituentWindow {
    pub fn is_active_at(&self, ts_ns: TimestampNs) -> bool {
        ts_ns >= self.start_ts_ns && self.end_ts_ns.map(|e| ts_ns <= e).unwrap_or(true)
    }
}

/// Returns the latest point-in-time `EquityFundamentalRecord` for `symbol` with `filing_ts_ns <= ts_ns`.
pub fn latest_pit_fundamental<'a>(
    records: &'a [EquityFundamentalRecord],
    symbol: &str,
    ts_ns: TimestampNs,
) -> Option<&'a EquityFundamentalRecord> {
    let sym = symbol.trim().to_uppercase();
    records
        .iter()
        .filter(|r| r.filing_ts_ns <= ts_ns && r.symbol.trim().eq_ignore_ascii_case(&sym))
        .max_by_key(|r| r.filing_ts_ns)
}

/// Summarizes PIT fundamental + earnings proximity/surprise for a symbol at `ts_ns`.
pub fn build_pit_fundamental_summary(
    fundamentals: &[EquityFundamentalRecord],
    earnings: &[EarningsEvent],
    symbol: &str,
    ts_ns: TimestampNs,
) -> Option<EquityFundamentalSummary> {
    let sym = symbol.trim().to_uppercase();
    let rec = latest_pit_fundamental(fundamentals, &sym, ts_ns);
    let next_earn_days = earnings
        .iter()
        .filter(|e| e.announce_ts_ns >= ts_ns && e.symbol.trim().eq_ignore_ascii_case(&sym))
        .map(|e| ((e.announce_ts_ns - ts_ns) as f64 / 86_400_000_000_000.0).ceil() as i32)
        .min();
    let last_surprise = earnings
        .iter()
        .filter(|e| e.announce_ts_ns <= ts_ns && e.symbol.trim().eq_ignore_ascii_case(&sym))
        .max_by_key(|e| e.announce_ts_ns)
        .and_then(|e| {
            e.surprise_pct
                .or_else(|| match (e.eps_actual, e.eps_estimate) {
                    (Some(act), Some(est)) if est.abs() > 1e-9 => {
                        Some(((act - est) / est.abs()) * 100.0)
                    }
                    _ => None,
                })
        });
    if rec.is_none() && next_earn_days.is_none() && last_surprise.is_none() {
        return None;
    }
    Some(EquityFundamentalSummary {
        report_period: rec.map(|r| r.report_period.clone()).unwrap_or_default(),
        filing_ts_ns: rec.map(|r| r.filing_ts_ns).unwrap_or(0),
        market_cap: rec.and_then(|r| r.market_cap),
        sector: rec.map(|r| r.sector).unwrap_or(GicsSector::Unknown),
        pe_ratio: rec.and_then(|r| r.pe_ratio),
        pb_ratio: rec.and_then(|r| r.pb_ratio),
        roe: rec.and_then(|r| r.roe),
        fcf_yield: rec.and_then(|r| r.fcf_yield),
        dividend_yield: rec.and_then(|r| r.dividend_yield),
        days_to_next_earnings: next_earn_days,
        last_earnings_surprise_pct: last_surprise,
    })
}

/// Normalizes symbols to uppercase, sorts chronologically by `(ts_ns, symbol)`, and deduplicates
/// by `(ts_ns, symbol, action_type)` (keeping the last entry for identical keys so refetches update values).
pub fn dedup_sort_corporate_actions(actions: &mut Vec<CorporateAction>) {
    for ca in actions.iter_mut() {
        ca.symbol = ca.symbol.trim().to_uppercase();
    }
    let mut map: BTreeMap<(i64, String, &'static str), CorporateAction> = BTreeMap::new();
    for ca in actions.drain(..) {
        map.insert(corporate_action_dedup_key(&ca), ca);
    }
    actions.extend(map.into_values());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presets_cover_equities_cme_futures_forex_and_crypto_and_quantize_cleanly() {
        let es = SymbolProperties::preset_for("ESH26");
        assert_eq!(es.asset_class, AssetClass::Futures);
        assert!((es.contract_multiplier - 50.0).abs() < 1e-9);
        assert!((es.tick_size - 0.25).abs() < 1e-9);
        assert!((es.lot_size - 1.0).abs() < 1e-9);
        assert!((es.notional_in_base(1.0, 5_800.0, None) - 290_000.0).abs() < 1e-6);

        // Passive bid floors to 0.25, passive ask ceils to 0.25 so spread is never crossed
        assert!((es.quantize_passive_quote_price(5800.19, OrderSide::Buy) - 5800.00).abs() < 1e-9);
        assert!((es.quantize_passive_quote_price(5800.06, OrderSide::Sell) - 5800.25).abs() < 1e-9);
        assert!((es.quantize_passive_quote_price(5800.25, OrderSide::Buy) - 5800.25).abs() < 1e-9);
        assert!((es.quantize_passive_quote_price(5800.50, OrderSide::Sell) - 5800.50).abs() < 1e-9);

        let btc = SymbolProperties::preset_for("BTCUSDT");
        assert_eq!(btc.asset_class, AssetClass::Crypto);
        assert!((btc.lot_size - 0.0001).abs() < 1e-12);
        assert!((btc.quantize_qty_toward_zero(0.20009) - 0.2).abs() < 1e-9);
        assert!((btc.quantize_qty_toward_zero(-0.12349) - (-0.1234)).abs() < 1e-9);

        let spy = SymbolProperties::preset_for("SPY");
        assert_eq!(spy.asset_class, AssetClass::Equity);
        assert!((spy.quantize_qty_toward_zero(14.89) - 14.0).abs() < 1e-9);
        assert!((spy.quantize_qty_toward_zero(-14.89) - (-14.0)).abs() < 1e-9);

        let mut reg = SymbolPropertiesRegistry::new("USD", None);
        reg.update_fx_from_market_price("USDJPY", 150.0);
        let usdjpy = reg.resolve("USDJPY");
        assert_eq!(usdjpy.quote_currency, "JPY");
        // 100,000 USD/JPY units at 150.0 JPY/USD => 15,000,000 JPY * (1/150) = $100,000 USD notional
        assert!((reg.notional_in_base("USDJPY", 100_000.0, 150.0) - 100_000.0).abs() < 1e-6);
    }
}
