use anyhow::{bail, Result};
use quantlab_core::{
    AssetClass, Bar, CorporateAction, CorporateActionKind, DataProvenance, MarketEvent, Resolution,
    TimestampNs,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

use crate::catalog::{DataCatalog, DatasetInfo};

const NS_PER_DAY: i64 = 86_400_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum RollRule {
    CalendarDaysBeforeExpiry {
        days: u32,
    },
    VolumeCrossover {
        #[serde(default = "default_one_usize")]
        consecutive_bars: usize,
    },
    OpenInterestCrossover {
        #[serde(default = "default_one_usize")]
        consecutive_bars: usize,
    },
}

fn default_one_usize() -> usize {
    1
}

impl Default for RollRule {
    fn default() -> Self {
        Self::CalendarDaysBeforeExpiry { days: 5 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AdjustmentMethod {
    #[default]
    PanamaAdditive,
    RatioMultiplicative,
    Unadjusted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContinuousContractInput {
    pub symbol: String,
    pub dataset: String,
    pub expiry_ts_ns: TimestampNs,
    #[serde(default)]
    pub open_interest: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContinuousFuturesRequest {
    pub output_dataset: String,
    pub continuous_symbol: String,
    pub contracts: Vec<ContinuousContractInput>,
    #[serde(default)]
    pub roll_rule: RollRule,
    #[serde(default)]
    pub adjustment: AdjustmentMethod,
    #[serde(default = "default_futures_ac")]
    pub asset_class: AssetClass,
    #[serde(default)]
    pub resolution: Option<Resolution>,
}

fn default_futures_ac() -> AssetClass {
    AssetClass::Futures
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContinuousRollEvent {
    pub ts_ns: TimestampNs,
    pub from_contract: String,
    pub to_contract: String,
    pub from_price: f64,
    pub to_price: f64,
    pub price_offset: f64,
    pub ratio: f64,
}

fn extract_bars(events: Vec<MarketEvent>, expected_symbol: &str) -> Vec<Bar> {
    let mut bars: Vec<Bar> = events
        .into_iter()
        .filter_map(|e| match e {
            MarketEvent::Bar(mut b) => {
                if expected_symbol.is_empty() || b.symbol.eq_ignore_ascii_case(expected_symbol) {
                    b.symbol = expected_symbol.to_uppercase();
                    Some(b)
                } else {
                    None
                }
            }
            _ => None,
        })
        .collect();
    if bars.is_empty() {
        return bars;
    }
    bars.sort_by_key(|b| b.ts_ns);
    bars.dedup_by_key(|b| b.ts_ns);
    bars
}

/// Core pure-Rust continuous futures stitching algorithm operating on chronologically ordered
/// contract bar series. Returns `(stitched_bars, roll_events, corporate_actions)`.
pub fn stitch_contract_bars(
    continuous_symbol: &str,
    contracts: &[(ContinuousContractInput, Vec<Bar>)],
    roll_rule: RollRule,
    adjustment: AdjustmentMethod,
) -> Result<(Vec<Bar>, Vec<ContinuousRollEvent>, Vec<CorporateAction>)> {
    if contracts.len() < 2 {
        bail!("Continuous futures stitcher requires at least 2 dated contracts");
    }
    let cont_sym = continuous_symbol.trim().to_uppercase();
    if cont_sym.is_empty() {
        bail!("continuous_symbol cannot be empty");
    }

    let mut ordered: Vec<(ContinuousContractInput, Vec<Bar>)> = contracts.to_vec();
    ordered.sort_by_key(|(c, _)| c.expiry_ts_ns);

    // Index bars by timestamp across every contract for O(log N) / O(1) crossover lookups.
    let mut ts_union: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    let mut bar_maps: Vec<HashMap<i64, Bar>> = Vec::with_capacity(ordered.len());
    for (idx, (_, bars)) in ordered.iter().enumerate() {
        if bars.is_empty() {
            bail!(
                "Contract {} has zero bars; cannot stitch continuous series",
                ordered[idx].0.symbol
            );
        }
        let mut bm = HashMap::with_capacity(bars.len());
        for b in bars {
            bm.insert(b.ts_ns, b.clone());
            ts_union.entry(b.ts_ns).or_default().push(idx);
        }
        bar_maps.push(bm);
    }

    let mut active_idx = 0usize;
    let mut cross_streak = 0usize;
    let mut raw_stitched: Vec<(Bar, usize)> = Vec::new();
    let mut rolls: Vec<ContinuousRollEvent> = Vec::new();

    for ts_ns in ts_union.keys() {
        let Some(front_bar) = bar_maps[active_idx].get(ts_ns).cloned() else {
            // If front contract ended, advance to next contract that has a bar at ts_ns.
            if active_idx + 1 < ordered.len() {
                let mut next_idx = active_idx + 1;
                while next_idx < ordered.len() && !bar_maps[next_idx].contains_key(ts_ns) {
                    next_idx += 1;
                }
                if next_idx < ordered.len() {
                    let prev_close = raw_stitched
                        .last()
                        .map(|(b, _)| b.close)
                        .unwrap_or_else(|| bar_maps[next_idx][ts_ns].close);
                    let to_bar = bar_maps[next_idx][ts_ns].clone();
                    let offset = to_bar.close - prev_close;
                    let ratio = if prev_close.abs() > 1e-12 {
                        to_bar.close / prev_close
                    } else {
                        1.0
                    };
                    rolls.push(ContinuousRollEvent {
                        ts_ns: *ts_ns,
                        from_contract: ordered[active_idx].0.symbol.to_uppercase(),
                        to_contract: ordered[next_idx].0.symbol.to_uppercase(),
                        from_price: prev_close,
                        to_price: to_bar.close,
                        price_offset: offset,
                        ratio,
                    });
                    active_idx = next_idx;
                    cross_streak = 0;
                    raw_stitched.push((to_bar, active_idx));
                }
            }
            continue;
        };

        // Check forward-only roll trigger into `active_idx + 1` (never rolls backward).
        let mut rolled_now = false;
        if active_idx + 1 < ordered.len() {
            let next_idx = active_idx + 1;
            if let Some(next_bar) = bar_maps[next_idx].get(ts_ns).cloned() {
                let trigger = match roll_rule {
                    RollRule::CalendarDaysBeforeExpiry { days } => {
                        let roll_ts = ordered[active_idx]
                            .0
                            .expiry_ts_ns
                            .saturating_sub((days as i64).saturating_mul(NS_PER_DAY));
                        *ts_ns >= roll_ts
                    }
                    RollRule::VolumeCrossover { consecutive_bars } => {
                        let req_n = consecutive_bars.max(1);
                        if next_bar.volume > front_bar.volume {
                            cross_streak += 1;
                        } else {
                            cross_streak = 0;
                        }
                        cross_streak >= req_n
                    }
                    RollRule::OpenInterestCrossover { consecutive_bars } => {
                        let req_n = consecutive_bars.max(1);
                        let front_oi = ordered[active_idx]
                            .0
                            .open_interest
                            .unwrap_or(front_bar.volume);
                        let next_oi = ordered[next_idx].0.open_interest.unwrap_or(next_bar.volume);
                        if next_oi > front_oi {
                            cross_streak += 1;
                        } else {
                            cross_streak = 0;
                        }
                        cross_streak >= req_n
                    }
                };
                if trigger {
                    let offset = next_bar.close - front_bar.close;
                    let ratio = if front_bar.close.abs() > 1e-12 {
                        next_bar.close / front_bar.close
                    } else {
                        1.0
                    };
                    rolls.push(ContinuousRollEvent {
                        ts_ns: *ts_ns,
                        from_contract: ordered[active_idx].0.symbol.to_uppercase(),
                        to_contract: ordered[next_idx].0.symbol.to_uppercase(),
                        from_price: front_bar.close,
                        to_price: next_bar.close,
                        price_offset: offset,
                        ratio,
                    });
                    active_idx = next_idx;
                    cross_streak = 0;
                    raw_stitched.push((next_bar, active_idx));
                    rolled_now = true;
                }
            }
        }
        if !rolled_now {
            raw_stitched.push((front_bar, active_idx));
        }
    }

    if raw_stitched.is_empty() {
        bail!("Continuous stitch produced zero overlapping bars");
    }

    // Apply backward Panama additive or ratio multiplicative adjustment so historical
    // continuous series have zero artificial jump on roll dates while preserving current price.
    let n_contracts = ordered.len();
    let mut cum_add_shift = vec![0.0_f64; n_contracts];
    let mut cum_mul_ratio = vec![1.0_f64; n_contracts];
    for r in rolls.iter().rev() {
        if let Some(pos) = ordered
            .iter()
            .position(|(c, _)| c.symbol.eq_ignore_ascii_case(&r.from_contract))
        {
            for s in 0..=pos {
                cum_add_shift[s] += r.price_offset;
                if r.ratio.is_finite() && r.ratio > 0.0 {
                    cum_mul_ratio[s] *= r.ratio;
                }
            }
        }
    }

    let mut out_bars = Vec::with_capacity(raw_stitched.len());
    for (mut bar, c_idx) in raw_stitched {
        match adjustment {
            AdjustmentMethod::PanamaAdditive => {
                let d = cum_add_shift[c_idx];
                bar.open += d;
                bar.high += d;
                bar.low += d;
                bar.close += d;
            }
            AdjustmentMethod::RatioMultiplicative => {
                let m = cum_mul_ratio[c_idx];
                bar.open *= m;
                bar.high *= m;
                bar.low *= m;
                bar.close *= m;
            }
            AdjustmentMethod::Unadjusted => {}
        }
        bar.symbol = cont_sym.clone();
        out_bars.push(bar);
    }

    let corp_actions = match adjustment {
        AdjustmentMethod::Unadjusted => rolls
            .iter()
            .map(|r| CorporateAction {
                ts_ns: r.ts_ns,
                symbol: cont_sym.clone(),
                kind: CorporateActionKind::FuturesRoll {
                    price_offset: r.price_offset,
                    next_contract: r.to_contract.clone(),
                },
            })
            .collect(),
        _ => Vec::new(),
    };

    Ok((out_bars, rolls, corp_actions))
}

/// Builds and persists a continuous futures Parquet dataset in `DataCatalog`.
pub fn build_continuous_futures_dataset(
    catalog: &DataCatalog,
    req: &ContinuousFuturesRequest,
) -> Result<(DatasetInfo, Vec<ContinuousRollEvent>)> {
    let mut loaded: Vec<(ContinuousContractInput, Vec<Bar>)> =
        Vec::with_capacity(req.contracts.len());
    let mut resolution = req.resolution;
    let mut all_real = true;
    for spec in &req.contracts {
        let (info, evs) = catalog.load_events(&spec.dataset)?;
        if info.provenance == DataProvenance::Synthetic {
            all_real = false;
        }
        if resolution.is_none() {
            resolution = Some(info.resolution);
        }
        let expected = if info.symbols.len() == 1 {
            info.symbols[0].clone()
        } else {
            spec.symbol.clone()
        };
        let bars = extract_bars(evs, &expected);
        loaded.push((spec.clone(), bars));
    }

    let (stitched, rolls, corp_actions) = stitch_contract_bars(
        &req.continuous_symbol,
        &loaded,
        req.roll_rule,
        req.adjustment,
    )?;
    let provenance = if all_real {
        DataProvenance::RealHistorical
    } else {
        DataProvenance::Synthetic
    };
    let desc = format!(
        "Continuous futures '{}' stitched from {} contracts ({:?}, {:?}, {} roll(s))",
        req.continuous_symbol.to_uppercase(),
        req.contracts.len(),
        req.roll_rule,
        req.adjustment,
        rolls.len()
    );
    let mut info = catalog.store_bars(
        &req.output_dataset,
        &desc,
        req.asset_class,
        resolution.unwrap_or(Resolution::Daily),
        provenance,
        stitched,
    )?;
    if !corp_actions.is_empty() {
        info = catalog.merge_corporate_actions(&info.name, corp_actions)?;
    }
    Ok((info, rolls))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_bar(sym: &str, day: i64, close: f64, vol: f64) -> Bar {
        let ts_ns = 1_704_067_200_000_000_000_i64 + day * NS_PER_DAY;
        Bar {
            symbol: sym.into(),
            ts_ns,
            open: close,
            high: close + 1.0,
            low: close - 1.0,
            close,
            volume: vol,
        }
    }

    #[test]
    fn continuous_stitcher_panama_ratio_and_unadjusted_preserve_roll_continuity() {
        let t0 = 1_704_067_200_000_000_000_i64;
        let c1 = ContinuousContractInput {
            symbol: "ESH26".into(),
            dataset: "es_h26".into(),
            expiry_ts_ns: t0 + 10 * NS_PER_DAY,
            open_interest: Some(1000.0),
        };
        let c2 = ContinuousContractInput {
            symbol: "ESM26".into(),
            dataset: "es_m26".into(),
            expiry_ts_ns: t0 + 100 * NS_PER_DAY,
            open_interest: Some(2000.0),
        };
        // Day 0..5: ESH26 trades 5000..5005, ESM26 trades +50 contango spread (5050..5055).
        let b1: Vec<Bar> = (0..8)
            .map(|d| {
                mk_bar(
                    "ESH26",
                    d,
                    5000.0 + d as f64,
                    if d < 5 { 1000.0 } else { 300.0 },
                )
            })
            .collect();
        let b2: Vec<Bar> = (0..8)
            .map(|d| {
                mk_bar(
                    "ESM26",
                    d,
                    5050.0 + d as f64,
                    if d < 5 { 400.0 } else { 1500.0 },
                )
            })
            .collect();
        let input = vec![(c1.clone(), b1.clone()), (c2.clone(), b2.clone())];

        // 1. VolumeCrossover + PanamaAdditive => day 4->5 step is +1.0 (NOT +51.0!)
        let (bars_pan, rolls_pan, ca_pan) = stitch_contract_bars(
            "ES1!",
            &input,
            RollRule::VolumeCrossover {
                consecutive_bars: 1,
            },
            AdjustmentMethod::PanamaAdditive,
        )
        .unwrap();
        assert_eq!(rolls_pan.len(), 1);
        assert!((rolls_pan[0].price_offset - 50.0).abs() < 1e-6);
        assert!(((bars_pan[5].close - bars_pan[4].close) - 1.0).abs() < 1e-6);
        assert!(ca_pan.is_empty());

        // 2. CalendarDaysBeforeExpiry(5) + RatioMultiplicative => ratio preserves return continuity
        let (bars_rat, rolls_rat, _) = stitch_contract_bars(
            "ES1!",
            &input,
            RollRule::CalendarDaysBeforeExpiry { days: 5 },
            AdjustmentMethod::RatioMultiplicative,
        )
        .unwrap();
        assert_eq!(rolls_rat.len(), 1);
        // Day 4->5 holds front contract through the roll timestamp (5005/5004 - 1),
        // then day 5->6 holds the new back contract (5056/5055 - 1).
        let ret_roll = bars_rat[5].close / bars_rat[4].close - 1.0;
        let ret_front = 5005.0 / 5004.0 - 1.0;
        assert!((ret_roll - ret_front).abs() < 1e-6);
        let ret_post = bars_rat[6].close / bars_rat[5].close - 1.0;
        let ret_back = 5056.0 / 5055.0 - 1.0;
        assert!((ret_post - ret_back).abs() < 1e-6);

        // 3. Unadjusted emits CorporateActionKind::FuturesRoll with exact +50 offset
        let (bars_unadj, _, ca_unadj) = stitch_contract_bars(
            "ES1!",
            &input,
            RollRule::VolumeCrossover {
                consecutive_bars: 1,
            },
            AdjustmentMethod::Unadjusted,
        )
        .unwrap();
        assert!((bars_unadj[4].close - 5004.0).abs() < 1e-6);
        assert!((bars_unadj[5].close - 5055.0).abs() < 1e-6);
        assert_eq!(ca_unadj.len(), 1);
        match &ca_unadj[0].kind {
            CorporateActionKind::FuturesRoll {
                price_offset,
                next_contract,
            } => {
                assert!((price_offset - 50.0).abs() < 1e-6);
                assert_eq!(next_contract, "ESM26");
            }
            other => panic!("Expected FuturesRoll, got {other:?}"),
        }
    }
}
