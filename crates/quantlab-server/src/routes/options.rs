use axum::{extract::State, Json};
use quantlab_core::{
    enrich_option_chain, EssviSlice, EssviSurface, OptionChainSnapshot, SabrParams,
    VolSurfaceArbitrageReport, DAYS_PER_YEAR,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

use super::{run_blocking, ApiResult, AppState};

const NS_PER_DAY: f64 = 86_400_000_000_000.0;

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct CalibrateVolSurfaceRequest {
    pub dataset: Option<String>,
    pub chain: Option<OptionChainSnapshot>,
    pub sabr_beta: f64,
    pub grid_strike_steps: usize,
}

impl Default for CalibrateVolSurfaceRequest {
    fn default() -> Self {
        Self {
            dataset: None,
            chain: None,
            sabr_beta: 0.5,
            grid_strike_steps: 21,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SabrExpirySlice {
    pub expiry_ymd: u32,
    pub t_years: f64,
    pub forward: f64,
    pub params: SabrParams,
    pub rmse_iv: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SurfaceGridRow {
    pub expiry_ymd: u32,
    pub t_years: f64,
    pub essvi_ivs: Vec<f64>,
    pub sabr_ivs: Vec<f64>,
    pub butterfly_g: Vec<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CalibrateVolSurfaceResponse {
    pub underlying: String,
    pub spot: f64,
    pub ts_ns: i64,
    pub essvi_slices: Vec<EssviSlice>,
    pub sabr_slices: Vec<SabrExpirySlice>,
    pub arbitrage_report: VolSurfaceArbitrageReport,
    pub grid_strikes: Vec<f64>,
    pub grid_rows: Vec<SurfaceGridRow>,
}

pub(super) async fn calibrate_options_surface(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CalibrateVolSurfaceRequest>,
) -> ApiResult<CalibrateVolSurfaceResponse> {
    let catalog = state.catalog.clone();
    let res = run_blocking(move || {
        let chain = if let Some(ch) = req.chain {
            ch
        } else if let Some(ds_name) = req.dataset.as_deref() {
            let (base_name, _) = quantlab_data::parse_dataset_spec(ds_name);
            let info = catalog.get(base_name)?;
            if info.schema_kind != quantlab_core::DatasetSchemaKind::OptionChain {
                anyhow::bail!("Dataset '{}' is not an option_chain dataset", info.name);
            }
            let mut chains = quantlab_data::io::read_option_chains_parquet(std::path::Path::new(
                &info.file_path,
            ))?;
            chains
                .pop()
                .ok_or_else(|| anyhow::anyhow!("Option chain dataset '{}' is empty", info.name))?
        } else {
            anyhow::bail!("Provide either `dataset` or `chain` in /api/options/surface-calibrate");
        };

        let enriched = enrich_option_chain(&chain);
        let essvi = EssviSurface::fit(&enriched).ok_or_else(|| {
            anyhow::anyhow!("Insufficient valid option quotes to calibrate eSSVI surface")
        })?;
        let arb = essvi.verify_no_arbitrage(-1.0, 1.0, 60);

        type ExpirySliceQuotes = (f64, f64, Vec<(f64, f64)>);
        let mut by_exp: BTreeMap<u32, ExpirySliceQuotes> = BTreeMap::new();
        for c in &enriched.contracts {
            let dte = (c.expiry_ts_ns - enriched.ts_ns) as f64 / NS_PER_DAY;
            if dte <= 1e-3 || c.strike <= 0.0 || c.mark_iv <= 1e-4 {
                continue;
            }
            let t_yr = (dte / DAYS_PER_YEAR).max(1e-5);
            let fwd = enriched.underlying_price
                * ((enriched.risk_free_rate - enriched.dividend_yield) * t_yr).exp();
            by_exp
                .entry(c.expiry_ymd)
                .or_insert_with(|| (t_yr, fwd, Vec::new()))
                .2
                .push((c.strike, c.mark_iv));
        }

        let beta = req.sabr_beta.clamp(0.0, 1.0);
        let mut sabr_slices = Vec::new();
        let mut sabr_map: BTreeMap<u32, (f64, SabrParams)> = BTreeMap::new();
        for (ymd, (t_yr, fwd, quotes)) in &by_exp {
            if let Some(params) = SabrParams::fit(quotes, *fwd, *t_yr, beta) {
                let mse: f64 = quotes
                    .iter()
                    .map(|(k, iv)| {
                        let e = params.implied_vol(*fwd, *k, *t_yr) - *iv;
                        e * e
                    })
                    .sum::<f64>()
                    / (quotes.len().max(1) as f64);
                sabr_map.insert(*ymd, (*fwd, params));
                sabr_slices.push(SabrExpirySlice {
                    expiry_ymd: *ymd,
                    t_years: *t_yr,
                    forward: *fwd,
                    params,
                    rmse_iv: mse.sqrt(),
                });
            }
        }

        let steps = req.grid_strike_steps.clamp(5, 81);
        let k_lo = (essvi.spot * 0.75).max(0.01);
        let k_hi = (essvi.spot * 1.25).max(k_lo + 0.01);
        let grid_strikes: Vec<f64> = (0..steps)
            .map(|i| k_lo + (k_hi - k_lo) * (i as f64 / (steps - 1) as f64))
            .collect();

        let mut grid_rows = Vec::with_capacity(essvi.slices.len());
        for sl in &essvi.slices {
            let mut essvi_ivs = Vec::with_capacity(grid_strikes.len());
            let mut sabr_ivs = Vec::with_capacity(grid_strikes.len());
            let mut butterfly_g = Vec::with_capacity(grid_strikes.len());
            let sabr_opt = sabr_map.get(&sl.expiry_ymd).copied();
            for &strike in &grid_strikes {
                let k_log = (strike / sl.forward.max(1e-9)).ln();
                essvi_ivs.push(sl.implied_vol(k_log));
                butterfly_g.push(essvi.butterfly_density(k_log, sl.t_years));
                if let Some((fwd, sp)) = sabr_opt {
                    sabr_ivs.push(sp.implied_vol(fwd, strike, sl.t_years));
                } else {
                    sabr_ivs.push(sl.implied_vol(k_log));
                }
            }
            grid_rows.push(SurfaceGridRow {
                expiry_ymd: sl.expiry_ymd,
                t_years: sl.t_years,
                essvi_ivs,
                sabr_ivs,
                butterfly_g,
            });
        }

        Ok(CalibrateVolSurfaceResponse {
            underlying: essvi.underlying,
            spot: essvi.spot,
            ts_ns: enriched.ts_ns,
            essvi_slices: essvi.slices,
            sabr_slices,
            arbitrage_report: arb,
            grid_strikes,
            grid_rows,
        })
    })
    .await?;

    Ok(Json(res))
}
