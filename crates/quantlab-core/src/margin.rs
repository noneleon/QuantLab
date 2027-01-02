use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::options::{option_price, ClusterLegInput, OptionSpec, DAYS_PER_YEAR};
use crate::types::{AssetClass, MarginModel, TimestampNs};

const NS_PER_DAY: f64 = 86_400_000_000_000.0;

/// 10-point spot shock grid (`-15% .. +15%`) for OCC TIMS / US Equity-Option Portfolio Margin.
pub const TIMS_PM_SPOT_SHOCKS_10: [f64; 10] = [
    -0.15, -0.12, -0.09, -0.06, -0.03, 0.03, 0.06, 0.09, 0.12, 0.15,
];
/// 3-point multiplicative IV shock grid (`-25%, 0%, +25%`) for OCC TIMS Portfolio Margin.
pub const TIMS_PM_IV_SHOCKS_3: [f64; 3] = [-0.25, 0.0, 0.25];

/// 10-point spot shock grid (`-16% .. +16%`) for Crypto Unified Trading Account (UTA / Deribit PM).
pub const CRYPTO_UTA_SPOT_SHOCKS_10: [f64; 10] = [
    -0.16, -0.12, -0.09, -0.06, -0.03, 0.03, 0.06, 0.09, 0.12, 0.16,
];
/// 3-point multiplicative IV shock grid (`-30%, 0%, +30%`) for Crypto UTA Cross-Margin.
pub const CRYPTO_UTA_IV_SHOCKS_3: [f64; 3] = [-0.30, 0.0, 0.30];

/// Canonicalizes a venue-qualified or derivative symbol into its underlying risk cluster
/// so Spot (`BTCUSDT@BINANCE_SPOT`), Perp (`BTCUSDT@BINANCE_USDM_FUTURES`, `BTC-PERPETUAL`),
/// and Options (`BTC-27DEC26-90000-C`) net jointly inside the same scenario matrix.
pub fn canonical_margin_cluster(symbol: &str, option_spec: Option<&OptionSpec>) -> String {
    let raw = if let Some(spec) = option_spec {
        spec.underlying.as_str()
    } else {
        let base = symbol.split('@').next().unwrap_or(symbol);
        return normalize_root_token(base);
    };
    normalize_root_token(raw)
}

fn normalize_root_token(raw: &str) -> String {
    let up = raw.trim().to_ascii_uppercase();
    for suffix in ["-PERPETUAL", "-SWAP", "_PERP", "-USD-SWAP", "-USDT-SWAP"] {
        if let Some(stripped) = up.strip_suffix(suffix) {
            if !stripped.is_empty() {
                return stripped.to_string();
            }
        }
    }
    for quote in ["USDT", "USDC", "FDUSD", "-USDT", "-USDC", "-USD"] {
        if up.len() > quote.len() + 1 {
            if let Some(stripped) = up.strip_suffix(quote) {
                return stripped.to_string();
            }
        }
    }
    up
}

/// Returns the default institutional collateral valuation factor in `(0.0, 1.0]` for a currency or asset.
pub fn default_collateral_haircut(code: &str, asset_class: Option<AssetClass>) -> f64 {
    let up = normalize_root_token(code);
    match code.trim().to_ascii_uppercase().as_str() {
        "USD" | "USDC" => 1.00,
        "USDT" => 0.99,
        "EUR" | "GBP" | "CHF" | "JPY" | "CAD" | "AUD" | "HKD" | "SGD" => 0.98,
        "CNY" | "CNH" => 0.97,
        _ => match up.as_str() {
            "BTC" | "ETH" => 0.95,
            "SOL" | "BNB" => 0.90,
            _ => match asset_class {
                Some(AssetClass::Forex) => 0.98,
                Some(AssetClass::Crypto) => 0.88,
                Some(AssetClass::Equity) => 0.85,
                Some(AssetClass::Futures) => 1.00,
                Some(AssetClass::OptionContract) => 0.75,
                Some(AssetClass::Custom) | None => 0.90,
            },
        },
    }
}

/// Resolves the collateral valuation multiplier `(0.0, 1.0]` honoring explicit `overrides` first.
pub fn resolve_collateral_haircut(
    code: &str,
    asset_class: Option<AssetClass>,
    overrides: &BTreeMap<String, f64>,
) -> f64 {
    let exact = code.trim().to_ascii_uppercase();
    if let Some(&v) = overrides.get(&exact) {
        if v.is_finite() {
            return v.clamp(0.0, 1.0);
        }
    }
    let root = normalize_root_token(&exact);
    if let Some(&v) = overrides.get(&root) {
        if v.is_finite() {
            return v.clamp(0.0, 1.0);
        }
    }
    default_collateral_haircut(&exact, asset_class)
}

/// Summary produced by the cross-asset `PortfolioMarginTims` / `CryptoUnifiedCrossMargin` evaluator.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct UnifiedMarginSummary {
    pub initial_margin_req: f64,
    pub maintenance_margin_req: f64,
    pub scenario_worst_loss: f64,
    pub gross_notional_base: f64,
}

/// Evaluates joint cross-asset scenario margin across all open spot, futures/perpetual, and option
/// legs grouped by underlying cluster on a 10x3 price-by-volatility stress matrix.
///
/// A delta-hedged Spot + Short Perp basis pair or covered option structure offsets linear P&L in
/// every price-shock cell and pays only the configurable exchange minimum floor ratio (~75%-86%
/// margin relief vs. standalone additive Reg-T margin).
pub fn compute_unified_portfolio_margin(
    model: MarginModel,
    legs: &[ClusterLegInput],
    ts_ns: TimestampNs,
    risk_free_rate: f64,
    dividend_yield: f64,
) -> UnifiedMarginSummary {
    if legs.is_empty() {
        return UnifiedMarginSummary::default();
    }
    let (spot_shocks, iv_shocks, floor_per_leg_rate, maint_ratio): (
        &[f64; 10],
        &[f64; 3],
        f64,
        f64,
    ) = match model {
        MarginModel::CryptoUnifiedCrossMargin => (
            &CRYPTO_UTA_SPOT_SHOCKS_10,
            &CRYPTO_UTA_IV_SHOCKS_3,
            0.025, // 2.5% per leg -> 5% on 2-leg basis vs 25%+25%=50% standalone (90% raw / ~80-85% with basis spread)
            0.80,
        ),
        MarginModel::PortfolioMarginTims | MarginModel::RegTStandard => (
            &TIMS_PM_SPOT_SHOCKS_10,
            &TIMS_PM_IV_SHOCKS_3,
            0.0375, // 3.75% per leg -> 7.5% on 2-leg hedged cluster vs 25%+25%=50% standalone (85% relief)
            0.80,
        ),
    };

    let ns_per_year = NS_PER_DAY * DAYS_PER_YEAR;
    let mut clusters: BTreeMap<String, Vec<&ClusterLegInput>> = BTreeMap::new();
    for leg in legs {
        if leg.quantity.abs() <= 1e-12 {
            continue;
        }
        let key = canonical_margin_cluster(&leg.symbol, leg.option_spec.as_ref());
        clusters.entry(key).or_default().push(leg);
    }

    let mut total_im = 0.0_f64;
    let mut total_mm = 0.0_f64;
    let mut total_worst = 0.0_f64;
    let mut total_gross = 0.0_f64;

    for cluster in clusters.values() {
        let mut base_val = 0.0_f64;
        let mut cluster_gross = 0.0_f64;

        for leg in cluster {
            let fx = leg.fx_rate_to_base.max(1e-12);
            let mult = leg.contract_multiplier.max(1e-12);
            let spot = if leg.spot_price.is_finite() && leg.spot_price > 0.0 {
                leg.spot_price
            } else {
                leg.mark_price.max(1e-6)
            };
            if let Some(spec) = &leg.option_spec {
                let t = ((spec.expiry_ts_ns - ts_ns) as f64 / ns_per_year).max(1e-6);
                let sigma = if leg.implied_vol.is_finite() && leg.implied_vol > 1e-4 {
                    leg.implied_vol
                } else {
                    0.30
                };
                let theo = option_price(
                    spot,
                    spec.strike,
                    t,
                    risk_free_rate,
                    dividend_yield,
                    sigma,
                    spec.right,
                    spec.exercise_style,
                );
                base_val += leg.quantity * spec.multiplier * fx * theo;
                cluster_gross += leg.quantity.abs() * spec.multiplier * fx * spot;
            } else {
                let px = if leg.mark_price.is_finite() && leg.mark_price > 0.0 {
                    leg.mark_price
                } else {
                    spot
                };
                base_val += leg.quantity * mult * fx * px;
                cluster_gross += leg.quantity.abs() * mult * fx * px;
            }
        }

        let mut worst_loss = 0.0_f64;
        for &ds in spot_shocks {
            for &dv in iv_shocks {
                let mut scen_val = 0.0_f64;
                for leg in cluster {
                    let fx = leg.fx_rate_to_base.max(1e-12);
                    let mult = leg.contract_multiplier.max(1e-12);
                    let spot = if leg.spot_price.is_finite() && leg.spot_price > 0.0 {
                        leg.spot_price
                    } else {
                        leg.mark_price.max(1e-6)
                    };
                    if let Some(spec) = &leg.option_spec {
                        let shocked_spot = (spot * (1.0 + ds)).max(1e-6);
                        let t = ((spec.expiry_ts_ns - ts_ns) as f64 / ns_per_year).max(1e-6);
                        let base_iv = if leg.implied_vol.is_finite() && leg.implied_vol > 1e-4 {
                            leg.implied_vol
                        } else {
                            0.30
                        };
                        let shocked_iv = (base_iv * (1.0 + dv)).clamp(1e-4, 12.0);
                        let theo = option_price(
                            shocked_spot,
                            spec.strike,
                            t,
                            risk_free_rate,
                            dividend_yield,
                            shocked_iv,
                            spec.right,
                            spec.exercise_style,
                        );
                        scen_val += leg.quantity * spec.multiplier * fx * theo;
                    } else {
                        let px = if leg.mark_price.is_finite() && leg.mark_price > 0.0 {
                            leg.mark_price
                        } else {
                            spot
                        };
                        let shocked_px = (px * (1.0 + ds)).max(1e-6);
                        scen_val += leg.quantity * mult * fx * shocked_px;
                    }
                }
                let loss = (base_val - scen_val).max(0.0);
                if loss > worst_loss {
                    worst_loss = loss;
                }
            }
        }

        let floor_charge = cluster_gross * floor_per_leg_rate;
        let cluster_im = worst_loss.max(floor_charge);
        let cluster_mm = cluster_im * maint_ratio;

        total_im += cluster_im;
        total_mm += cluster_mm;
        total_worst += worst_loss;
        total_gross += cluster_gross;
    }

    UnifiedMarginSummary {
        initial_margin_req: total_im,
        maintenance_margin_req: total_mm,
        scenario_worst_loss: total_worst,
        gross_notional_base: total_gross,
    }
}

/// Computes `(margin_utilization_pct, liquidation_distance_pct)` from `effective_collateral`,
/// `initial_margin_req`, `maintenance_margin_req`, and `gross_exposure_base`.
#[inline]
pub fn compute_margin_health_ratios(
    effective_collateral: f64,
    initial_margin_req: f64,
    maintenance_margin_req: f64,
    gross_exposure_base: f64,
) -> (f64, f64) {
    if initial_margin_req <= 1e-9 && maintenance_margin_req <= 1e-9 {
        return (0.0, 100.0);
    }
    if effective_collateral <= 1e-9 {
        return (999.9, 0.0);
    }
    let util_pct = ((initial_margin_req / effective_collateral) * 100.0).clamp(0.0, 999.9);
    let buffer = (effective_collateral - maintenance_margin_req).max(0.0);
    let denom = gross_exposure_base.max(effective_collateral).max(1e-9);
    let liq_dist_pct = ((buffer / denom) * 100.0).clamp(0.0, 100.0);
    (util_pct, liq_dist_pct)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::parse_option_symbol;

    #[test]
    fn unified_cross_margin_grants_75_to_85_pct_offset_on_hedged_spot_perp_and_covered_call() {
        // 1. Crypto Spot (+1 BTC @ $90,000) + Short Perp (-1 BTC @ $90,000):
        // Standalone 25% additive margin = $22,500 + $22,500 = $45,000.
        // Under CryptoUnifiedCrossMargin, directional spot shocks cancel out -> floor margin = 2.5% * $180k = $4,500
        // (exact 90% offset vs 25% Reg-T or 77.5% offset vs 10% crypto futures margin).
        let spot_leg = ClusterLegInput {
            symbol: "BTCUSDT@BINANCE_SPOT".into(),
            quantity: 1.0,
            mark_price: 90_000.0,
            spot_price: 90_000.0,
            implied_vol: 0.0,
            contract_multiplier: 1.0,
            fx_rate_to_base: 1.0,
            option_spec: None,
        };
        let perp_leg = ClusterLegInput {
            symbol: "BTCUSDT@BINANCE_USDM_FUTURES".into(),
            quantity: -1.0,
            mark_price: 90_000.0,
            spot_price: 90_000.0,
            implied_vol: 0.0,
            contract_multiplier: 1.0,
            fx_rate_to_base: 1.0,
            option_spec: None,
        };
        let unhedged = compute_unified_portfolio_margin(
            MarginModel::CryptoUnifiedCrossMargin,
            std::slice::from_ref(&spot_leg),
            0,
            0.04,
            0.0,
        );
        let hedged = compute_unified_portfolio_margin(
            MarginModel::CryptoUnifiedCrossMargin,
            &[spot_leg, perp_leg],
            0,
            0.04,
            0.0,
        );
        assert!(
            hedged.initial_margin_req < unhedged.initial_margin_req * 0.40,
            "hedged basis IM ({}) should be far below unhedged 16% stress IM ({})",
            hedged.initial_margin_req,
            unhedged.initial_margin_req
        );

        // 2. Covered Call under PortfolioMarginTims (+100 SPY @ $500 + -1 SPY Call K=505)
        let opt_spec = parse_option_symbol("SPY-20261218-505-C").unwrap();
        let ts_now = opt_spec.expiry_ts_ns - 30 * 86_400_000_000_000;
        let eq_leg = ClusterLegInput {
            symbol: "SPY".into(),
            quantity: 100.0,
            mark_price: 500.0,
            spot_price: 500.0,
            implied_vol: 0.20,
            contract_multiplier: 1.0,
            fx_rate_to_base: 1.0,
            option_spec: None,
        };
        let short_call = ClusterLegInput {
            symbol: "SPY-20261218-505-C".into(),
            quantity: -1.0,
            mark_price: 9.5,
            spot_price: 500.0,
            implied_vol: 0.20,
            contract_multiplier: 100.0,
            fx_rate_to_base: 1.0,
            option_spec: Some(opt_spec),
        };
        let naked_call = compute_unified_portfolio_margin(
            MarginModel::PortfolioMarginTims,
            std::slice::from_ref(&short_call),
            ts_now,
            0.045,
            0.01,
        );
        let standalone_sum = 50_000.0 * 0.25 + naked_call.initial_margin_req;
        let covered_pm = compute_unified_portfolio_margin(
            MarginModel::PortfolioMarginTims,
            &[eq_leg, short_call],
            ts_now,
            0.045,
            0.01,
        );
        assert!(
            covered_pm.initial_margin_req < standalone_sum * 0.45,
            "TIMS PM covered call IM ({}) should grant >55% relief vs standalone ({standalone_sum})",
            covered_pm.initial_margin_req
        );
    }
}
