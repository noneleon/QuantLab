use parking_lot::Mutex;
use quantlab_core::{
    now_ns, AccountType, ExecutionConfig, Fill, Order, OrderRequest, OrderSide, OrderType,
    PortfolioSnapshot, RiskConfig, SymbolPropertiesRegistry,
};
use std::collections::{HashMap, HashSet, VecDeque};

const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
const NS_PER_DAY: i64 = 86_400 * NS_PER_SEC;
const SLIPPAGE_BREACH_STREAK_LIMIT: u32 = 3;

#[derive(Debug, Default)]
struct OrderRateState {
    order_timestamps_ns: VecDeque<i64>,
    total_orders_submitted: u64,
    total_cancels: u64,
    total_fills: u64,
    consecutive_slippage_breaches: u32,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct RiskGateState {
    #[serde(default)]
    pub peak_equity: f64,
    #[serde(default)]
    pub daily_start_equity: f64,
    #[serde(default)]
    pub current_utc_day: i64,
    #[serde(default)]
    pub daily_loss_triggered: bool,
    #[serde(default)]
    pub total_orders_submitted: u64,
    #[serde(default)]
    pub total_cancels: u64,
    #[serde(default)]
    pub total_fills: u64,
    #[serde(default)]
    pub consecutive_slippage_breaches: u32,
}

#[derive(Debug, Clone)]
pub struct RiskDecision {
    pub approved: bool,
    pub reason: Option<String>,
}

impl RiskDecision {
    pub fn allow() -> Self {
        Self {
            approved: true,
            reason: None,
        }
    }

    pub fn reject(reason: impl Into<String>) -> Self {
        Self {
            approved: false,
            reason: Some(reason.into()),
        }
    }
}

pub fn is_flatten_order_tag(tag: &str) -> bool {
    matches!(
        tag,
        "kill-switch-flatten" | "daily-loss-flatten" | "flatten" | "liquidate"
    )
}

#[derive(Default)]
struct OpenSideAgg {
    non_oco_qty: f64,
    oco_max_qty: HashMap<String, f64>,
}

impl OpenSideAgg {
    fn add(&mut self, qty: f64, oco_group: Option<&str>) {
        if qty <= 1e-12 {
            return;
        }
        if let Some(gid) = oco_group.filter(|g| !g.is_empty()) {
            let entry = self.oco_max_qty.entry(gid.to_string()).or_insert(0.0);
            if qty > *entry {
                *entry = qty;
            }
        } else {
            self.non_oco_qty += qty;
        }
    }

    fn total(&self) -> f64 {
        self.non_oco_qty + self.oco_max_qty.values().sum::<f64>()
    }
}

fn estimate_order_fee(notional: f64, cfg: &ExecutionConfig, is_maker: bool) -> f64 {
    let fee_bps = if is_maker {
        cfg.maker_fee_bps.unwrap_or(cfg.fee_bps)
    } else {
        cfg.taker_fee_bps.unwrap_or(cfg.fee_bps)
    };
    if fee_bps < 0.0 {
        0.0
    } else {
        (notional * (fee_bps / 10_000.0)).max(cfg.min_fee)
    }
}

#[derive(Debug, Clone, Default)]
struct RiskModelContext {
    asset_betas: std::collections::HashMap<String, f64>,
    asset_sectors: std::collections::HashMap<String, quantlab_core::GicsSector>,
    asset_vols: std::collections::HashMap<String, f64>,
    cov_symbols: Vec<String>,
    cov_matrix: Vec<Vec<f64>>,
}

/// Centralized pre-trade & intraday risk gate enforced outside strategy code.
pub struct RiskGate {
    pub config: RiskConfig,
    pub peak_equity: f64,
    pub daily_start_equity: f64,
    pub current_utc_day: i64,
    pub daily_loss_triggered: bool,
    rate_state: Mutex<OrderRateState>,
    risk_model: Mutex<RiskModelContext>,
}

impl RiskGate {
    pub fn new(config: RiskConfig, initial_equity: f64) -> Self {
        let eq = initial_equity.max(1.0);
        Self {
            config,
            peak_equity: eq,
            daily_start_equity: eq,
            current_utc_day: now_ns().div_euclid(NS_PER_DAY),
            daily_loss_triggered: false,
            rate_state: Mutex::new(OrderRateState::default()),
            risk_model: Mutex::new(RiskModelContext::default()),
        }
    }

    /// Configures live factor betas, GICS sectors, annualized vols, and optional covariance matrix.
    pub fn set_factor_context(
        &self,
        betas: std::collections::HashMap<String, f64>,
        sectors: std::collections::HashMap<String, quantlab_core::GicsSector>,
        vols: std::collections::HashMap<String, f64>,
        cov_symbols: Vec<String>,
        cov_matrix: Vec<Vec<f64>>,
    ) {
        let mut ctx = self.risk_model.lock();
        ctx.asset_betas = betas
            .into_iter()
            .map(|(k, v)| (k.trim().to_uppercase(), v))
            .collect();
        ctx.asset_sectors = sectors
            .into_iter()
            .map(|(k, v)| (k.trim().to_uppercase(), v))
            .collect();
        ctx.asset_vols = vols
            .into_iter()
            .map(|(k, v)| (k.trim().to_uppercase(), v.max(0.01)))
            .collect();
        ctx.cov_symbols = cov_symbols
            .into_iter()
            .map(|s| s.trim().to_uppercase())
            .collect();
        ctx.cov_matrix = cov_matrix;
    }

    /// Updates a single symbol's beta, sector, or annualized volatility metadata on the live risk gate.
    pub fn set_symbol_risk_meta(
        &self,
        symbol: &str,
        beta: Option<f64>,
        sector: Option<quantlab_core::GicsSector>,
        ann_vol: Option<f64>,
    ) {
        let up = symbol.trim().to_uppercase();
        let mut ctx = self.risk_model.lock();
        if let Some(b) = beta.filter(|v| v.is_finite()) {
            ctx.asset_betas.insert(up.clone(), b);
        }
        if let Some(s) = sector {
            ctx.asset_sectors.insert(up.clone(), s);
        }
        if let Some(v) = ann_vol.filter(|v| v.is_finite() && *v > 0.0) {
            ctx.asset_vols.insert(up, v.max(0.01));
        }
    }

    fn asset_beta_in_ctx(ctx: &RiskModelContext, sym: &str) -> f64 {
        let up = sym.trim().to_uppercase();
        ctx.asset_betas.get(&up).copied().unwrap_or(1.0)
    }

    fn asset_vol_in_ctx(ctx: &RiskModelContext, sym: &str) -> f64 {
        let up = sym.trim().to_uppercase();
        ctx.asset_vols.get(&up).copied().unwrap_or(0.20)
    }

    fn compute_tail_risk_for_exposures(
        ctx: &RiskModelContext,
        dollar_exposures: &std::collections::BTreeMap<String, f64>,
        equity: f64,
        gamma_1pct_dollars: f64,
    ) -> (f64, f64, f64, f64) {
        let eq = equity.max(1.0);
        let mut port_beta = 0.0;
        let mut weights: Vec<(String, f64)> = Vec::new();
        for (sym, &exp_usd) in dollar_exposures {
            if exp_usd.abs() < 1e-6 {
                continue;
            }
            let w = exp_usd / eq;
            let b = Self::asset_beta_in_ctx(ctx, sym);
            port_beta += w * b;
            weights.push((sym.clone(), w));
        }
        if weights.is_empty() {
            return (0.0, 0.0, 0.0, 0.0);
        }

        let mut ann_var = 0.0;
        let use_cov = !ctx.cov_symbols.is_empty()
            && ctx.cov_matrix.len() == ctx.cov_symbols.len()
            && ctx
                .cov_matrix
                .iter()
                .all(|r| r.len() == ctx.cov_symbols.len());

        if use_cov {
            let idx_map: std::collections::HashMap<&str, usize> = ctx
                .cov_symbols
                .iter()
                .enumerate()
                .map(|(i, s)| (s.as_str(), i))
                .collect();
            let mut in_cov: Vec<(usize, f64)> = Vec::new();
            for (s, w) in &weights {
                if let Some(&idx) = idx_map.get(s.as_str()) {
                    in_cov.push((idx, *w));
                } else {
                    let v = Self::asset_vol_in_ctx(ctx, s);
                    ann_var += w * w * v * v;
                }
            }
            for &(i, wi) in &in_cov {
                for &(j, wj) in &in_cov {
                    ann_var += wi * ctx.cov_matrix[i][j] * wj;
                }
            }
        } else {
            // Diagonal fallback plus conservative beta-driven market co-movement term.
            let mut sys_beta = 0.0;
            let mut idio_var = 0.0;
            for (s, w) in &weights {
                let v = Self::asset_vol_in_ctx(ctx, s);
                let b = Self::asset_beta_in_ctx(ctx, s);
                sys_beta += w * b;
                // Split variance into ~40% idiosyncratic + systematic market factor (~16% ann vol).
                idio_var += w * w * (0.40 * v * v);
            }
            ann_var = idio_var + (sys_beta * 0.16).powi(2);
        }

        let daily_sigma = (ann_var.max(0.0) / 252.0).sqrt();
        // Delta-gamma convexity tail adjustment for net short gamma options.
        let gamma_loss_frac = if gamma_1pct_dollars < 0.0 {
            (0.5 * gamma_1pct_dollars.abs() * (2.3263_f64 / 1.0)) / eq
        } else {
            0.0
        };
        let var_95_pct = (1.6448536 * daily_sigma + 0.5 * gamma_loss_frac) * 100.0;
        let var_99_pct = (2.3263479 * daily_sigma + gamma_loss_frac) * 100.0;
        // Normal Expected Shortfall ES_99 = phi(z_0.99) / 0.01 = 2.6652142.
        let cvar_99_pct = (2.6652142 * daily_sigma + 1.2 * gamma_loss_frac) * 100.0;
        (var_95_pct, var_99_pct, cvar_99_pct, port_beta)
    }

    /// Returns `true` when any factor, sector, or parametric VaR/CVaR limit is active on `RiskConfig`.
    pub fn has_factor_or_tail_limits(&self) -> bool {
        self.config
            .max_portfolio_var_99_pct
            .is_some_and(|v| v > 0.0)
            || self
                .config
                .max_portfolio_cvar_99_pct
                .is_some_and(|v| v > 0.0)
            || self.config.max_portfolio_abs_beta.is_some_and(|v| v > 0.0)
            || self
                .config
                .max_sector_net_exposure_pct
                .is_some_and(|v| v > 0.0)
    }

    /// Rebuilds rolling asset betas, GICS sectors (PIT-gated at `ts_ns`), annualized realized
    /// volatilities, and Ledoit-Wolf shrunk covariance from `HistoryBuffer` (`>= 20` bars).
    pub fn refresh_factor_context_from_history(
        &self,
        history: &quantlab_core::HistoryBuffer,
        ts_ns: i64,
        benchmark_symbol: Option<&str>,
    ) {
        let mut sectors: std::collections::HashMap<String, quantlab_core::GicsSector> =
            std::collections::HashMap::new();
        let mut candidate_syms: std::collections::BTreeSet<String> =
            history.symbols().into_iter().collect();
        for rec in history.pit_fundamentals() {
            candidate_syms.insert(rec.symbol.trim().to_uppercase());
        }
        for sym in &candidate_syms {
            if let Some(rec) = history.pit_fundamental_record(sym, ts_ns) {
                if rec.sector != quantlab_core::GicsSector::Unknown {
                    sectors.insert(sym.clone(), rec.sector);
                }
            }
        }

        let mut active_series: Vec<(String, Vec<f64>, f64)> = Vec::new();
        for sym in history.symbols() {
            let bars = history.window(&sym, 61, None);
            if bars.len() >= 20 {
                let dt_secs = ((bars[bars.len() - 1].ts_ns - bars[0].ts_ns).abs()
                    / ((bars.len() - 1) as i64 * 1_000_000_000))
                    .max(1);
                let ann = if dt_secs >= 43_200 {
                    252.0
                } else if dt_secs >= 1_800 {
                    252.0 * 6.5
                } else {
                    (252.0 * 6.5 * 3600.0 / (dt_secs as f64)).clamp(252.0, 252.0 * 390.0)
                };
                let closes: Vec<f64> = bars.iter().map(|b| b.close).collect();
                active_series.push((sym, closes, ann));
            }
        }

        let mut betas: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
        let mut vols: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
        let mut cov_symbols: Vec<String> = Vec::new();
        let mut cov_matrix: Vec<Vec<f64>> = Vec::new();

        if !active_series.is_empty() {
            let ann = active_series[0].2;
            let syms: Vec<String> = active_series.iter().map(|x| x.0.clone()).collect();
            let closes_vec: Vec<Vec<f64>> = active_series.iter().map(|x| x.1.clone()).collect();
            let aligned = quantlab_core::compute_aligned_returns_from_closes(&closes_vec, 60);
            let t_len = aligned.first().map(Vec::len).unwrap_or(0);
            if t_len >= 19 {
                for (sym, rets) in syms.iter().zip(aligned.iter()) {
                    let m = rets.iter().copied().sum::<f64>() / (t_len as f64);
                    let var = rets.iter().map(|&r| (r - m) * (r - m)).sum::<f64>()
                        / ((t_len.saturating_sub(1)).max(1) as f64);
                    let ann_vol = (var.max(0.0).sqrt() * ann.sqrt()).clamp(0.01, 5.0);
                    vols.insert(sym.clone(), ann_vol);
                }

                let bm_upper = benchmark_symbol.map(|b| b.trim().to_uppercase());
                let bm_idx = bm_upper
                    .as_deref()
                    .and_then(|bm| syms.iter().position(|s| s == bm));
                let mut mkt = vec![0.0_f64; t_len];
                if let Some(bi) = bm_idx {
                    mkt.copy_from_slice(&aligned[bi]);
                } else {
                    let inv_n = 1.0 / (aligned.len() as f64);
                    for series in &aligned {
                        for (t, &r) in series.iter().enumerate() {
                            mkt[t] += r * inv_n;
                        }
                    }
                }
                let m_mkt = mkt.iter().copied().sum::<f64>() / (t_len as f64);
                let var_mkt =
                    mkt.iter().map(|&r| (r - m_mkt) * (r - m_mkt)).sum::<f64>() / (t_len as f64);
                for (sym, rets) in syms.iter().zip(aligned.iter()) {
                    let b_est = if syms.len() >= 2 && var_mkt > 1e-14 {
                        let m_i = rets.iter().copied().sum::<f64>() / (t_len as f64);
                        let cov_im = rets
                            .iter()
                            .zip(mkt.iter())
                            .map(|(&ri, &rm)| (ri - m_i) * (rm - m_mkt))
                            .sum::<f64>()
                            / (t_len as f64);
                        (cov_im / var_mkt).clamp(-5.0, 5.0)
                    } else {
                        1.0
                    };
                    betas.insert(sym.clone(), b_est);
                }

                let (lw_cov, _) = quantlab_core::estimate_ledoit_wolf_covariance(&aligned, ann);
                cov_symbols = syms;
                cov_matrix = lw_cov;
            }
        }

        // Preserve any previously registered per-symbol overrides not present in `history`
        {
            let mut ctx = self.risk_model.lock();
            for (k, v) in sectors {
                ctx.asset_sectors.insert(k, v);
            }
            for (k, v) in vols {
                ctx.asset_vols.insert(k, v);
            }
            for (k, v) in betas {
                ctx.asset_betas.insert(k, v);
            }
            if !cov_symbols.is_empty() {
                ctx.cov_symbols = cov_symbols;
                ctx.cov_matrix = cov_matrix;
            }
        }
    }

    /// Aggregates directional underlying dollar exposures across spot/futures/FX positions and
    /// option contracts (mapping options by delta-adjusted underlying spot dollars so short puts
    /// register positive underlying delta exposure and long puts register negative underlying delta).
    fn build_underlying_dollar_exposures(
        portfolio: &PortfolioSnapshot,
        symbol_specs: &SymbolPropertiesRegistry,
        eval_ts_ns: i64,
    ) -> std::collections::BTreeMap<String, f64> {
        let mut exps: std::collections::BTreeMap<String, f64> = std::collections::BTreeMap::new();
        let mut non_opt_by_und: std::collections::BTreeMap<String, f64> =
            std::collections::BTreeMap::new();
        let mut opt_by_und: std::collections::BTreeMap<
            String,
            Vec<(quantlab_core::OptionSpec, &quantlab_core::Position, String)>,
        > = std::collections::BTreeMap::new();

        for (sym, pos) in &portfolio.positions {
            if pos.quantity.abs() < 1e-12 {
                continue;
            }
            if let Some(opt_spec) = quantlab_core::parse_option_symbol(sym) {
                opt_by_und
                    .entry(opt_spec.underlying.to_uppercase())
                    .or_default()
                    .push((opt_spec, pos, sym.clone()));
            } else {
                let key = sym.to_uppercase();
                let px = if pos.market_price > 0.0 {
                    pos.market_price
                } else {
                    pos.avg_cost
                };
                let usd = pos.quantity * px * symbol_specs.unit_scale(sym);
                *exps.entry(key.clone()).or_insert(0.0) += usd;
                *non_opt_by_und.entry(key).or_insert(0.0) += usd;
            }
        }

        let total_non_opt_usd: f64 = non_opt_by_und.values().sum();
        let single_opt_und = opt_by_und.len() == 1;
        for (und, legs) in &opt_by_und {
            if let Some(ug) = portfolio.portfolio_greeks.by_underlying.get(und) {
                let non_opt = non_opt_by_und.get(und).copied().unwrap_or(0.0);
                let opt_delta_usd = ug.net_delta_dollars - non_opt;
                *exps.entry(und.clone()).or_insert(0.0) += opt_delta_usd;
            } else if single_opt_und && portfolio.portfolio_greeks.net_delta_dollars.abs() > 1e-6 {
                let opt_delta_usd =
                    portfolio.portfolio_greeks.net_delta_dollars - total_non_opt_usd;
                *exps.entry(und.clone()).or_insert(0.0) += opt_delta_usd;
            } else {
                let und_spot = portfolio
                    .positions
                    .get(und)
                    .map(|p| {
                        if p.market_price > 0.0 {
                            p.market_price
                        } else {
                            p.avg_cost
                        }
                    })
                    .filter(|&p| p > 0.0);
                for (spec, pos, raw_sym) in legs {
                    let spot = und_spot.unwrap_or_else(|| spec.strike.max(1.0));
                    let mark_px = if pos.market_price > 0.0 {
                        pos.market_price
                    } else {
                        pos.avg_cost.max(0.01)
                    };
                    let props = symbol_specs.resolve(raw_sym);
                    let leg_in = quantlab_core::ClusterLegInput {
                        symbol: raw_sym.clone(),
                        quantity: pos.quantity,
                        mark_price: mark_px,
                        spot_price: spot,
                        implied_vol: 0.30,
                        contract_multiplier: spec.multiplier,
                        fx_rate_to_base: props.fx_rate_to_base,
                        option_spec: Some(spec.clone()),
                    };
                    let eff_ts = if eval_ts_ns > 0 {
                        eval_ts_ns
                    } else {
                        spec.expiry_ts_ns.saturating_sub(30 * 86_400_000_000_000)
                    };
                    let (dd, _, _, _) =
                        quantlab_core::compute_leg_dollar_greeks(&leg_in, eff_ts, 0.045, 0.0);
                    *exps.entry(und.clone()).or_insert(0.0) += dd;
                }
            }
        }

        if opt_by_und.is_empty()
            && exps.is_empty()
            && portfolio.portfolio_greeks.net_delta_dollars.abs() > 1e-6
        {
            exps.insert(
                "PORTFOLIO".into(),
                portfolio.portfolio_greeks.net_delta_dollars,
            );
        }
        exps
    }

    /// Computes live rolling 1-day parametric `VaR_95`, `VaR_99`, `CVaR_99` (%), and `portfolio_beta`.
    pub fn estimate_portfolio_tail_risk(
        &self,
        portfolio: &PortfolioSnapshot,
        symbol_specs: &SymbolPropertiesRegistry,
    ) -> (f64, f64, f64, f64) {
        let exps =
            Self::build_underlying_dollar_exposures(portfolio, symbol_specs, portfolio.ts_ns);
        let ctx = self.risk_model.lock();
        Self::compute_tail_risk_for_exposures(
            &ctx,
            &exps,
            portfolio.equity,
            portfolio.portfolio_greeks.net_gamma_1pct_dollars,
        )
    }

    /// Returns the asset beta currently registered on `RiskGate` (defaults to `1.0`).
    pub fn asset_beta(&self, symbol: &str) -> f64 {
        let ctx = self.risk_model.lock();
        Self::asset_beta_in_ctx(&ctx, symbol)
    }

    fn check_tail_factor_sector_limits(
        &self,
        dollar_deltas: &[(String, f64)],
        d_gamma_1pct: f64,
        portfolio: &PortfolioSnapshot,
        symbol_specs: &SymbolPropertiesRegistry,
        is_flatten_tag: bool,
        eval_ts_ns: i64,
    ) -> RiskDecision {
        if is_flatten_tag {
            return RiskDecision::allow();
        }
        let has_any = self.config.max_portfolio_var_99_pct.is_some()
            || self.config.max_portfolio_cvar_99_pct.is_some()
            || self.config.max_portfolio_abs_beta.is_some()
            || self.config.max_sector_net_exposure_pct.is_some();
        if !has_any {
            return RiskDecision::allow();
        }
        let eq = portfolio.equity.max(1.0);
        let cur_exps = Self::build_underlying_dollar_exposures(portfolio, symbol_specs, eval_ts_ns);
        let mut proj_exps = cur_exps.clone();
        for (s, d_usd) in dollar_deltas {
            *proj_exps.entry(s.to_uppercase()).or_insert(0.0) += *d_usd;
        }

        let ctx = self.risk_model.lock();
        let (_, cur_var99, cur_cvar99, cur_beta) = Self::compute_tail_risk_for_exposures(
            &ctx,
            &cur_exps,
            eq,
            portfolio.portfolio_greeks.net_gamma_1pct_dollars,
        );
        let (_, proj_var99, proj_cvar99, proj_beta) = Self::compute_tail_risk_for_exposures(
            &ctx,
            &proj_exps,
            eq,
            portfolio.portfolio_greeks.net_gamma_1pct_dollars + d_gamma_1pct,
        );

        if let Some(cap) = self.config.max_portfolio_var_99_pct.filter(|&c| c > 0.0) {
            if proj_var99 > cap + 1e-6 && proj_var99 > cur_var99 + 1e-6 {
                return RiskDecision::reject(format!(
                    "Portfolio VaR 99% cap breached: projected {proj_var99:.2}% > max_portfolio_var_99_pct {cap:.2}% (current {cur_var99:.2}%)"
                ));
            }
        }
        if let Some(cap) = self.config.max_portfolio_cvar_99_pct.filter(|&c| c > 0.0) {
            if proj_cvar99 > cap + 1e-6 && proj_cvar99 > cur_cvar99 + 1e-6 {
                return RiskDecision::reject(format!(
                    "Portfolio CVaR 99% cap breached: projected {proj_cvar99:.2}% > max_portfolio_cvar_99_pct {cap:.2}% (current {cur_cvar99:.2}%)"
                ));
            }
        }
        if let Some(cap) = self.config.max_portfolio_abs_beta.filter(|&c| c > 0.0) {
            if proj_beta.abs() > cap + 1e-6 && proj_beta.abs() > cur_beta.abs() + 1e-6 {
                return RiskDecision::reject(format!(
                    "Portfolio Beta cap breached: projected |{proj_beta:.3}| > max_portfolio_abs_beta {cap:.3} (current |{cur_beta:.3}|)"
                ));
            }
        }
        if let Some(cap_pct) = self.config.max_sector_net_exposure_pct.filter(|&c| c > 0.0) {
            let mut cur_sec: std::collections::BTreeMap<&'static str, f64> =
                std::collections::BTreeMap::new();
            let mut proj_sec: std::collections::BTreeMap<&'static str, f64> =
                std::collections::BTreeMap::new();
            for (s, usd) in &cur_exps {
                if let Some(sec) = ctx.asset_sectors.get(s) {
                    if *sec != quantlab_core::GicsSector::Unknown {
                        *cur_sec.entry(sec.as_str()).or_insert(0.0) += *usd;
                    }
                }
            }
            for (s, usd) in &proj_exps {
                if let Some(sec) = ctx.asset_sectors.get(s) {
                    if *sec != quantlab_core::GicsSector::Unknown {
                        *proj_sec.entry(sec.as_str()).or_insert(0.0) += *usd;
                    }
                }
            }
            for (sec_name, p_usd) in proj_sec {
                let c_usd = cur_sec.get(sec_name).copied().unwrap_or(0.0);
                let p_pct = (p_usd.abs() / eq) * 100.0;
                let c_pct = (c_usd.abs() / eq) * 100.0;
                if p_pct > cap_pct + 1e-6 && p_pct > c_pct + 1e-6 {
                    return RiskDecision::reject(format!(
                        "GICS sector '{sec_name}' net exposure cap breached: projected {p_pct:.2}% > max_sector_net_exposure_pct {cap_pct:.2}%"
                    ));
                }
            }
        }
        RiskDecision::allow()
    }

    pub fn update_equity(&mut self, equity: f64) {
        self.update_equity_at(equity, now_ns());
    }

    /// Updates peak equity and rolls intraday counters cleanly on UTC-day boundaries.
    pub fn update_equity_at(&mut self, equity: f64, ts_ns: i64) {
        if equity > self.peak_equity {
            self.peak_equity = equity;
        }
        let day = ts_ns.div_euclid(NS_PER_DAY);
        if day > self.current_utc_day {
            self.reset_intraday_counters(equity, ts_ns);
        }
    }

    pub fn reset_intraday_counters(&mut self, equity: f64, ts_ns: i64) {
        self.current_utc_day = ts_ns.div_euclid(NS_PER_DAY);
        self.daily_start_equity = equity.max(1.0);
        self.daily_loss_triggered = false;
        let mut st = self.rate_state.lock();
        st.order_timestamps_ns.clear();
        st.total_orders_submitted = 0;
        st.total_cancels = 0;
        st.total_fills = 0;
        st.consecutive_slippage_breaches = 0;
    }

    pub fn daily_loss_usd(&self, equity: f64) -> f64 {
        (self.daily_start_equity - equity).max(0.0)
    }

    pub fn daily_loss_pct(&self, equity: f64) -> f64 {
        if self.daily_start_equity <= 0.0 {
            return 0.0;
        }
        (self.daily_loss_usd(equity) / self.daily_start_equity * 100.0).max(0.0)
    }

    /// Returns a breach description when intraday daily loss exceeds configured USD or % limits.
    pub fn check_daily_loss_breach(&mut self, equity: f64) -> Option<String> {
        let loss_usd = self.daily_loss_usd(equity);
        let loss_pct = self.daily_loss_pct(equity);
        if self.config.max_daily_loss_usd > 0.0 && loss_usd >= self.config.max_daily_loss_usd {
            self.daily_loss_triggered = true;
            return Some(format!(
                "Daily loss limit USD breached (${loss_usd:.2} >= ${:.2})",
                self.config.max_daily_loss_usd
            ));
        }
        if self.config.max_daily_loss_pct > 0.0 && loss_pct >= self.config.max_daily_loss_pct {
            self.daily_loss_triggered = true;
            return Some(format!(
                "Daily loss limit % breached ({loss_pct:.2}% >= {:.2}%)",
                self.config.max_daily_loss_pct
            ));
        }
        None
    }

    /// Sliding-window token-bucket rate limiter guarding against runaway order/cancel loops.
    pub fn check_and_record_order_rate(&self, ts_ns: i64) -> RiskDecision {
        let mut st = self.rate_state.lock();
        while let Some(&oldest) = st.order_timestamps_ns.front() {
            if ts_ns.saturating_sub(oldest) > NS_PER_MIN {
                st.order_timestamps_ns.pop_front();
            } else {
                break;
            }
        }
        if self.config.max_orders_per_min > 0
            && st.order_timestamps_ns.len() >= self.config.max_orders_per_min as usize
        {
            return RiskDecision::reject(format!(
                "Order rate throttle: {} orders/min limit exceeded",
                self.config.max_orders_per_min
            ));
        }
        if self.config.max_orders_per_sec > 0 {
            let in_last_sec = st
                .order_timestamps_ns
                .iter()
                .rev()
                .take_while(|&&t| ts_ns.saturating_sub(t) <= NS_PER_SEC)
                .count();
            if in_last_sec >= self.config.max_orders_per_sec as usize {
                return RiskDecision::reject(format!(
                    "Order rate throttle: {} orders/sec limit exceeded",
                    self.config.max_orders_per_sec
                ));
            }
        }
        if self.config.max_cancel_to_fill_ratio > 0.0
            && st.total_orders_submitted >= self.config.cancel_ratio_min_orders as u64
        {
            let ratio = st.total_cancels as f64 / st.total_fills.max(1) as f64;
            if ratio > self.config.max_cancel_to_fill_ratio {
                return RiskDecision::reject(format!(
                    "Cancel-to-fill throttle: ratio {ratio:.2} exceeds max {:.2} after {} orders",
                    self.config.max_cancel_to_fill_ratio, st.total_orders_submitted
                ));
            }
        }
        st.order_timestamps_ns.push_back(ts_ns);
        st.total_orders_submitted += 1;
        RiskDecision::allow()
    }

    pub fn record_cancel(&self) {
        self.rate_state.lock().total_cancels += 1;
    }

    pub fn record_fill(&self) {
        self.rate_state.lock().total_fills += 1;
    }

    /// Returns `(total_orders_submitted, total_cancels, total_fills)`.
    pub fn order_rate_stats(&self) -> (u64, u64, u64) {
        let st = self.rate_state.lock();
        (st.total_orders_submitted, st.total_cancels, st.total_fills)
    }

    /// Exports mutable runtime risk counters and intraday high-water marks for crash recovery.
    pub fn export_state(&self) -> RiskGateState {
        let st = self.rate_state.lock();
        RiskGateState {
            peak_equity: self.peak_equity,
            daily_start_equity: self.daily_start_equity,
            current_utc_day: self.current_utc_day,
            daily_loss_triggered: self.daily_loss_triggered,
            total_orders_submitted: st.total_orders_submitted,
            total_cancels: st.total_cancels,
            total_fills: st.total_fills,
            consecutive_slippage_breaches: st.consecutive_slippage_breaches,
        }
    }

    /// Restores persisted intraday risk state (high-water marks, daily loss flag, rate counters).
    pub fn restore_state(&mut self, state: &RiskGateState) {
        if state.peak_equity.is_finite() && state.peak_equity > 0.0 {
            self.peak_equity = state.peak_equity;
        }
        if state.daily_start_equity.is_finite() && state.daily_start_equity > 0.0 {
            self.daily_start_equity = state.daily_start_equity;
        }
        if state.current_utc_day > 0 {
            self.current_utc_day = state.current_utc_day;
        }
        self.daily_loss_triggered = state.daily_loss_triggered;
        let mut st = self.rate_state.lock();
        st.total_orders_submitted = state.total_orders_submitted;
        st.total_cancels = state.total_cancels;
        st.total_fills = state.total_fills;
        st.consecutive_slippage_breaches = state.consecutive_slippage_breaches;
    }

    /// Checks realized adverse arrival slippage (bps) on a fill and returns an anomaly message
    /// when `max_realized_slippage_bps` is breached consecutively.
    pub fn record_arrival_slippage(&self, fill: &Fill, arrival_price: f64) -> Option<String> {
        if self.config.max_realized_slippage_bps <= 0.0
            || arrival_price <= 0.0
            || !arrival_price.is_finite()
        {
            return None;
        }
        let adverse_bps = match fill.side {
            OrderSide::Buy => (fill.price - arrival_price) / arrival_price * 10_000.0,
            OrderSide::Sell => (arrival_price - fill.price) / arrival_price * 10_000.0,
        };
        let mut st = self.rate_state.lock();
        if adverse_bps > self.config.max_realized_slippage_bps {
            st.consecutive_slippage_breaches += 1;
            if st.consecutive_slippage_breaches >= SLIPPAGE_BREACH_STREAK_LIMIT {
                return Some(format!(
                    "Slippage anomaly: {} consecutive fills exceeded {:.1} bps adverse arrival slippage (latest {:.2} bps on {})",
                    st.consecutive_slippage_breaches,
                    self.config.max_realized_slippage_bps,
                    adverse_bps,
                    fill.symbol
                ));
            }
        } else {
            st.consecutive_slippage_breaches = 0;
        }
        None
    }

    pub fn current_drawdown_pct(&self, equity: f64) -> f64 {
        if self.peak_equity <= 0.0 {
            return 0.0;
        }
        ((self.peak_equity - equity) / self.peak_equity * 100.0).max(0.0)
    }

    pub fn check_order(
        &self,
        req: &OrderRequest,
        ref_price: f64,
        portfolio: &PortfolioSnapshot,
        exec_cfg: &ExecutionConfig,
        open_orders: &[Order],
    ) -> RiskDecision {
        let default_specs = SymbolPropertiesRegistry::default();
        self.check_order_with_specs(
            req,
            ref_price,
            portfolio,
            exec_cfg,
            open_orders,
            &default_specs,
        )
    }

    pub fn check_order_with_specs(
        &self,
        req: &OrderRequest,
        ref_price: f64,
        portfolio: &PortfolioSnapshot,
        exec_cfg: &ExecutionConfig,
        open_orders: &[Order],
        symbol_specs: &SymbolPropertiesRegistry,
    ) -> RiskDecision {
        self.check_order_with_specs_inner(
            req,
            ref_price,
            portfolio,
            exec_cfg,
            open_orders,
            symbol_specs,
            None,
        )
    }

    /// Full pre-trade risk check that also enforces sliding-window order-rate and cancel-to-fill
    /// throttling at `ts_ns` for every non-risk-reducing, non-flatten order.
    #[allow(clippy::too_many_arguments)]
    pub fn check_order_with_specs_at(
        &self,
        req: &OrderRequest,
        ref_price: f64,
        portfolio: &PortfolioSnapshot,
        exec_cfg: &ExecutionConfig,
        open_orders: &[Order],
        symbol_specs: &SymbolPropertiesRegistry,
        ts_ns: i64,
    ) -> RiskDecision {
        self.check_order_with_specs_inner(
            req,
            ref_price,
            portfolio,
            exec_cfg,
            open_orders,
            symbol_specs,
            Some(ts_ns),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn check_order_with_specs_inner(
        &self,
        req: &OrderRequest,
        ref_price: f64,
        portfolio: &PortfolioSnapshot,
        exec_cfg: &ExecutionConfig,
        open_orders: &[Order],
        symbol_specs: &SymbolPropertiesRegistry,
        rate_ts_ns: Option<i64>,
    ) -> RiskDecision {
        let is_flatten_tag = is_flatten_order_tag(&req.tag);
        if self.config.kill_switch_active && !is_flatten_tag {
            return RiskDecision::reject("KILL SWITCH ACTIVE — all new orders blocked");
        }
        if !req.quantity.is_finite() || req.quantity <= 0.0 {
            return RiskDecision::reject("Order quantity must be positive and finite");
        }
        if req.quantity > self.config.max_order_qty {
            return RiskDecision::reject(format!(
                "Order qty {:.4} exceeds max_order_qty {:.4}",
                req.quantity, self.config.max_order_qty
            ));
        }

        let price = req.limit_price.or(req.stop_price).unwrap_or(ref_price);
        if !price.is_finite() || price <= 0.0 {
            return RiskDecision::reject("Reference/order price unavailable or invalid");
        }

        let sym = req.symbol.to_uppercase();
        let props = symbol_specs.resolve(&sym);
        let unit_scale = props.contract_multiplier * props.fx_rate_to_base;
        let current_qty = portfolio
            .positions
            .get(&sym)
            .map(|p| p.quantity)
            .unwrap_or(0.0);
        let is_reducing = match req.side {
            OrderSide::Buy => current_qty < -1e-9 && req.quantity <= current_qty.abs() + 1e-6,
            OrderSide::Sell => current_qty > 1e-9 && req.quantity <= current_qty + 1e-6,
        };

        let notional = req.quantity * price * unit_scale;
        if !is_reducing {
            if props.min_order_qty > 0.0 && req.quantity + 1e-9 < props.min_order_qty {
                return RiskDecision::reject(format!(
                    "Order qty {:.6} for {sym} is below exchange min_order_qty {:.6}",
                    req.quantity, props.min_order_qty
                ));
            }
            if props.min_notional > 0.0 && notional + 1e-6 < props.min_notional {
                return RiskDecision::reject(format!(
                    "Order notional ${notional:.2} for {sym} is below exchange min_notional ${:.2}",
                    props.min_notional
                ));
            }
        }

        if notional > self.config.max_order_notional {
            return RiskDecision::reject(format!(
                "Order notional ${notional:.2} exceeds max_order_notional ${:.2}",
                self.config.max_order_notional
            ));
        }

        if let Some(limit) = req.limit_price {
            if ref_price > 0.0 {
                let bps = ((limit - ref_price).abs() / ref_price) * 10_000.0;
                if bps > self.config.fat_finger_bps {
                    return RiskDecision::reject(format!(
                        "Limit price {limit:.4} deviates {bps:.1} bps from ref {ref_price:.4} (max {:.1} bps)",
                        self.config.fat_finger_bps
                    ));
                }
            }
        }

        let cfg = exec_cfg.normalized();

        let dd = self.current_drawdown_pct(portfolio.equity);
        if dd >= self.config.max_drawdown_pct && !is_reducing {
            return RiskDecision::reject(format!(
                "Max drawdown circuit breaker triggered ({dd:.2}% >= {:.2}%)",
                self.config.max_drawdown_pct
            ));
        }

        if !is_reducing {
            if self.daily_loss_triggered {
                return RiskDecision::reject(
                    "Daily loss limit circuit breaker active — only risk-reducing orders permitted",
                );
            }
            let d_usd = self.daily_loss_usd(portfolio.equity);
            let d_pct = self.daily_loss_pct(portfolio.equity);
            if self.config.max_daily_loss_usd > 0.0 && d_usd >= self.config.max_daily_loss_usd {
                return RiskDecision::reject(format!(
                    "Daily loss limit USD breached (${d_usd:.2} >= ${:.2})",
                    self.config.max_daily_loss_usd
                ));
            }
            if self.config.max_daily_loss_pct > 0.0 && d_pct >= self.config.max_daily_loss_pct {
                return RiskDecision::reject(format!(
                    "Daily loss limit % breached ({d_pct:.2}% >= {:.2}%)",
                    self.config.max_daily_loss_pct
                ));
            }
        }

        // Aggregate open orders per symbol (with OCO-group deduplication so TP/SL pairs
        // do not double-count worst-case exposure or short quantity).
        let mut symbols: HashSet<String> = HashSet::new();
        symbols.insert(sym.clone());
        for s in portfolio.positions.keys() {
            symbols.insert(s.to_uppercase());
        }

        let mut open_buy_before: HashMap<String, OpenSideAgg> = HashMap::new();
        let mut open_sell_before: HashMap<String, OpenSideAgg> = HashMap::new();
        let mut fallback_prices: HashMap<String, f64> = HashMap::new();
        fallback_prices.insert(sym.clone(), if ref_price > 0.0 { ref_price } else { price });

        // Track open buy cash freeze (non-OCO summed, OCO groups take max).
        let mut non_oco_buy_cash = 0.0;
        let mut oco_buy_cash: HashMap<String, f64> = HashMap::new();

        for ord in open_orders {
            if !ord.status.is_open() {
                continue;
            }
            let rem = (ord.quantity - ord.filled_qty).max(0.0);
            if rem <= 1e-12 {
                continue;
            }
            let osym = ord.symbol.to_uppercase();
            symbols.insert(osym.clone());

            let ord_px = ord
                .limit_price
                .or(ord.stop_price)
                .filter(|p| p.is_finite() && *p > 0.0)
                .or_else(|| {
                    portfolio
                        .positions
                        .get(&osym)
                        .map(|p| p.market_price)
                        .filter(|p| p.is_finite() && *p > 0.0)
                })
                .or_else(|| fallback_prices.get(&osym).copied())
                .unwrap_or(0.0);
            if ord_px > 0.0 {
                fallback_prices.entry(osym.clone()).or_insert(ord_px);
            }
            let osym_scale = symbol_specs.unit_scale(&osym);

            match ord.side {
                OrderSide::Buy => {
                    open_buy_before
                        .entry(osym)
                        .or_default()
                        .add(rem, ord.oco_group.as_deref());
                    let ord_notional = rem * ord_px * osym_scale;
                    let ord_fee = estimate_order_fee(
                        ord_notional,
                        &cfg,
                        ord.order_type == OrderType::Limit && ord.post_only,
                    );
                    let ord_cost = ord_notional + ord_fee;
                    if let Some(gid) = ord.oco_group.as_deref().filter(|g| !g.is_empty()) {
                        let entry = oco_buy_cash.entry(gid.to_string()).or_insert(0.0);
                        if ord_cost > *entry {
                            *entry = ord_cost;
                        }
                    } else {
                        non_oco_buy_cash += ord_cost;
                    }
                }
                OrderSide::Sell => {
                    open_sell_before
                        .entry(osym)
                        .or_default()
                        .add(rem, ord.oco_group.as_deref());
                }
            }
        }

        // Compute before vs after open-order quantities on the target symbol.
        let sym_open_buy_before = open_buy_before
            .get(&sym)
            .map(OpenSideAgg::total)
            .unwrap_or(0.0);
        let sym_open_sell_before = open_sell_before
            .get(&sym)
            .map(OpenSideAgg::total)
            .unwrap_or(0.0);

        let mut sym_buy_after_agg = OpenSideAgg::default();
        if let Some(agg) = open_buy_before.get(&sym) {
            sym_buy_after_agg.non_oco_qty = agg.non_oco_qty;
            sym_buy_after_agg.oco_max_qty = agg.oco_max_qty.clone();
        }
        let mut sym_sell_after_agg = OpenSideAgg::default();
        if let Some(agg) = open_sell_before.get(&sym) {
            sym_sell_after_agg.non_oco_qty = agg.non_oco_qty;
            sym_sell_after_agg.oco_max_qty = agg.oco_max_qty.clone();
        }
        match req.side {
            OrderSide::Buy => sym_buy_after_agg.add(req.quantity, req.oco_group.as_deref()),
            OrderSide::Sell => sym_sell_after_agg.add(req.quantity, req.oco_group.as_deref()),
        }
        let sym_open_buy_after = sym_buy_after_agg.total();
        let sym_open_sell_after = sym_sell_after_agg.total();

        // Enforce short-selling prohibition (including open resting sell orders) and per-symbol locate limits.
        if req.side == OrderSide::Sell && sym_open_sell_after > current_qty.max(0.0) + 1e-9 {
            if !cfg.allow_short {
                return RiskDecision::reject(
                    "Short selling disabled by account/brokerage model (including open sell orders)",
                );
            }
            if !props.shortable && props.asset_class == quantlab_core::AssetClass::Equity {
                return RiskDecision::reject(format!(
                    "Short sale rejected: {} is marked non-shortable (no borrow locate)",
                    sym
                ));
            }
            let projected_short_qty = (sym_open_sell_after - current_qty.max(0.0)).max(0.0);
            if let Some(locate_cap) = props.locate_max_qty {
                if projected_short_qty > locate_cap + 1e-9 {
                    return RiskDecision::reject(format!(
                        "Short locate cap exceeded for {}: projected short qty {projected_short_qty:.4} > locate_max_qty {locate_cap:.4}",
                        sym
                    ));
                }
            }
        }

        // Enforce FINRA Pattern Day Trader (PDT) rule for margin accounts under $25,000.
        if cfg.enforce_pdt
            && cfg.account_type == AccountType::Margin
            && matches!(
                props.asset_class,
                quantlab_core::AssetClass::Equity | quantlab_core::AssetClass::OptionContract
            )
            && !is_flatten_tag
            && portfolio.equity < 25_000.0
        {
            let increases_or_opens = req.side == OrderSide::Buy && current_qty >= -1e-9
                || req.side == OrderSide::Sell && current_qty <= 1e-9;
            if increases_or_opens && (portfolio.pdt_flagged || portfolio.day_trades_5d >= 3) {
                return RiskDecision::reject(format!(
                    "[PDT_GUARD] Opening order blocked: equity ${:.2} < $25,000 with {} day trades in 5 business days (flagged={})",
                    portfolio.equity, portfolio.day_trades_5d, portfolio.pdt_flagged
                ));
            }
        }

        // Enforce AccountType::Cash buying power constraint (available settled cash >= frozen open buys + new buy + est fee).
        if cfg.account_type == AccountType::Cash && req.side == OrderSide::Buy {
            let new_fee = estimate_order_fee(
                notional,
                &cfg,
                req.order_type == OrderType::Limit && req.post_only,
            );
            let new_cost = notional + new_fee;
            let total_required_cash =
                if let Some(gid) = req.oco_group.as_deref().filter(|g| !g.is_empty()) {
                    let mut oco_after = oco_buy_cash.clone();
                    let entry = oco_after.entry(gid.to_string()).or_insert(0.0);
                    if new_cost > *entry {
                        *entry = new_cost;
                    }
                    non_oco_buy_cash + oco_after.values().sum::<f64>()
                } else {
                    non_oco_buy_cash + oco_buy_cash.values().sum::<f64>() + new_cost
                };
            let frozen_before = non_oco_buy_cash + oco_buy_cash.values().sum::<f64>();
            let avail_cash = if cfg.enforce_t1_settlement && !cfg.allow_unsettled_buys {
                (portfolio.cash - portfolio.unsettled_cash).max(0.0)
            } else {
                portfolio.cash
            };
            if total_required_cash > avail_cash + 1e-6 {
                return RiskDecision::reject(format!(
                    "Cash account buying power exceeded: required ${total_required_cash:.2} (order ${notional:.2} + est fee ${new_fee:.2} + open buy freeze ${frozen_before:.2}) > available cash ${avail_cash:.2}"
                ));
            }
        }

        // Helper to resolve valuation price for any symbol in exposure calculations.
        let symbol_price = |s: &str| -> f64 {
            if s == sym && ref_price.is_finite() && ref_price > 0.0 {
                return ref_price;
            }
            if let Some(pos) = portfolio.positions.get(s) {
                if pos.market_price.is_finite() && pos.market_price > 0.0 {
                    return pos.market_price;
                }
            }
            fallback_prices.get(s).copied().unwrap_or(0.0)
        };

        // Single-symbol worst-case projected exposure (including resting orders).
        let worst_sym_qty_before = (current_qty + sym_open_buy_before)
            .abs()
            .max((current_qty - sym_open_sell_before).abs());
        let worst_sym_qty_after = (current_qty + sym_open_buy_after)
            .abs()
            .max((current_qty - sym_open_sell_after).abs());

        // Strictly risk-reducing check (exempt from position-weight & gross-leverage ceilings).
        let increases_sym_worst =
            worst_sym_qty_after > worst_sym_qty_before.max(current_qty.abs()) + 1e-6;

        if increases_sym_worst {
            if portfolio.equity <= 0.0 {
                return RiskDecision::reject(format!(
                    "Insufficient equity (${:.2}) to increase position exposure",
                    portfolio.equity
                ));
            }
            let px = symbol_price(&sym);
            let projected_weight = (worst_sym_qty_after * px * unit_scale) / portfolio.equity;
            if projected_weight > self.config.max_position_weight + 1e-6 {
                return RiskDecision::reject(format!(
                    "Projected position weight {projected_weight:.2}x (including open orders) exceeds max_position_weight {:.2}x",
                    self.config.max_position_weight
                ));
            }
        }

        // Cross-symbol worst-case gross exposure, initial/maintenance margin & max_leverage enforcement.
        let mut gross_before = 0.0;
        let mut gross_after = 0.0;
        let mut init_margin_before = 0.0;
        let mut init_margin_after = 0.0;
        let mut maint_margin_cur = 0.0;

        for s in &symbols {
            let pos_q = portfolio
                .positions
                .get(s)
                .map(|p| p.quantity)
                .unwrap_or(0.0);
            let px = symbol_price(s);
            let s_props = symbol_specs.resolve(s);
            let s_scale = s_props.contract_multiplier * s_props.fx_rate_to_base;

            maint_margin_cur += pos_q.abs() * px * s_scale * s_props.maintenance_margin_rate;

            let ob_b = open_buy_before
                .get(s)
                .map(OpenSideAgg::total)
                .unwrap_or(0.0);
            let os_b = open_sell_before
                .get(s)
                .map(OpenSideAgg::total)
                .unwrap_or(0.0);
            let worst_b = (pos_q + ob_b).abs().max((pos_q - os_b).abs());
            let exp_b = worst_b * px * s_scale;
            gross_before += exp_b;
            init_margin_before += exp_b * s_props.initial_margin_rate;

            let (ob_a, os_a) = if s == &sym {
                (sym_open_buy_after, sym_open_sell_after)
            } else {
                (ob_b, os_b)
            };
            let worst_a = (pos_q + ob_a).abs().max((pos_q - os_a).abs());
            let exp_a = worst_a * px * s_scale;
            gross_after += exp_a;
            init_margin_after += exp_a * s_props.initial_margin_rate;
        }

        let eff_collateral = if portfolio.effective_collateral > 0.0 {
            portfolio.effective_collateral
        } else {
            portfolio.equity
        };

        let (eff_im_before, eff_im_after, eff_mm_cur, eff_mm_after) = if cfg.account_type
            == AccountType::Margin
            && cfg.margin_model != quantlab_core::MarginModel::RegTStandard
        {
            let ts_eval = rate_ts_ns.unwrap_or(portfolio.ts_ns);
            let signed_req = match req.side {
                OrderSide::Buy => req.quantity,
                OrderSide::Sell => -req.quantity,
            };
            let build_cluster_legs = |add_order: bool| -> Vec<quantlab_core::ClusterLegInput> {
                let mut out = Vec::with_capacity(symbols.len());
                for s in &symbols {
                    let base_q = portfolio
                        .positions
                        .get(s)
                        .map(|p| p.quantity)
                        .unwrap_or(0.0);
                    let q = if add_order && s == &sym {
                        base_q + signed_req
                    } else {
                        base_q
                    };
                    if q.abs() <= 1e-12 {
                        continue;
                    }
                    let px = symbol_price(s);
                    let s_props = symbol_specs.resolve(s);
                    let opt_spec = quantlab_core::parse_option_symbol(s);
                    let spot_px = if let Some(sp) = &opt_spec {
                        let u_key = sp.underlying.to_uppercase();
                        let p_u = symbol_price(&u_key);
                        if p_u > 0.0 {
                            p_u
                        } else {
                            sp.strike.max(1.0)
                        }
                    } else {
                        px
                    };
                    out.push(quantlab_core::ClusterLegInput {
                        symbol: s.clone(),
                        quantity: q,
                        mark_price: px,
                        spot_price: spot_px,
                        implied_vol: 0.30,
                        contract_multiplier: opt_spec
                            .as_ref()
                            .map(|sp| sp.multiplier)
                            .unwrap_or(s_props.contract_multiplier),
                        fx_rate_to_base: s_props.fx_rate_to_base,
                        option_spec: opt_spec,
                    });
                }
                out
            };
            let um_b = quantlab_core::compute_unified_portfolio_margin(
                cfg.margin_model,
                &build_cluster_legs(false),
                ts_eval,
                0.045,
                0.0,
            );
            let um_a = quantlab_core::compute_unified_portfolio_margin(
                cfg.margin_model,
                &build_cluster_legs(true),
                ts_eval,
                0.045,
                0.0,
            );
            (
                um_b.initial_margin_req,
                um_a.initial_margin_req,
                um_b.maintenance_margin_req,
                um_a.maintenance_margin_req,
            )
        } else {
            (
                init_margin_before,
                init_margin_after,
                maint_margin_cur,
                init_margin_after * 0.80,
            )
        };

        if gross_after > gross_before + 1e-6 {
            if portfolio.equity <= 0.0 {
                return RiskDecision::reject(format!(
                    "Insufficient equity (${:.2}) to increase gross portfolio exposure",
                    portfolio.equity
                ));
            }
            if cfg.account_type == AccountType::Margin {
                if eff_mm_cur > 0.0
                    && eff_collateral + 1e-6 < eff_mm_cur
                    && eff_im_after > eff_im_before + 1e-6
                {
                    return RiskDecision::reject(format!(
                        "Maintenance margin deficit (margin call): effective collateral ${eff_collateral:.2} < maintenance margin ${eff_mm_cur:.2}"
                    ));
                }
                if eff_im_after > eff_im_before + 1e-6 && eff_im_after > eff_collateral + 1e-6 {
                    return RiskDecision::reject(format!(
                        "Initial margin requirement exceeded: projected initial margin ${eff_im_after:.2} > effective collateral ${eff_collateral:.2}"
                    ));
                }
            }
            let max_lev = cfg.max_leverage;
            if max_lev > 0.0 {
                let projected_leverage = gross_after / portfolio.equity;
                if projected_leverage > max_lev + 1e-6 {
                    return RiskDecision::reject(format!(
                        "Projected gross leverage {projected_leverage:.2}x (exposure ${gross_after:.2} / equity ${:.2}) exceeds max_leverage {max_lev:.2}x",
                        portfolio.equity
                    ));
                }
            }
        }

        if cfg.account_type == AccountType::Margin
            && !is_flatten_tag
            && !is_reducing
            && eff_im_after > eff_im_before + 1e-6
            && (self.config.max_margin_utilization_pct.is_some()
                || self.config.min_liquidation_distance_pct.is_some())
        {
            let (proj_util_pct, proj_liq_dist_pct) = quantlab_core::compute_margin_health_ratios(
                eff_collateral,
                eff_im_after,
                eff_mm_after,
                gross_after,
            );
            if let Some(max_util) = self
                .config
                .max_margin_utilization_pct
                .filter(|&v| v > 0.0 && v.is_finite())
            {
                if proj_util_pct > max_util + 1e-6 {
                    return RiskDecision::reject(format!(
                        "[MARGIN_UTIL_GUARD] Projected margin utilization {proj_util_pct:.2}% exceeds max_margin_utilization_pct {max_util:.2}% (IM ${eff_im_after:.2} / collateral ${eff_collateral:.2})"
                    ));
                }
            }
            if let Some(min_liq) = self
                .config
                .min_liquidation_distance_pct
                .filter(|&v| v > 0.0 && v.is_finite())
            {
                if proj_liq_dist_pct + 1e-6 < min_liq {
                    return RiskDecision::reject(format!(
                        "[LIQ_DIST_GUARD] Projected liquidation distance {proj_liq_dist_pct:.2}% falls below min_liquidation_distance_pct {min_liq:.2}%"
                    ));
                }
            }
        }

        // Portfolio Greeks pre-trade caps (always exempt risk-reducing hedges/closes).
        if !is_flatten_tag
            && (self.config.max_abs_delta_dollars > 0.0
                || self.config.max_abs_gamma_dollars > 0.0
                || self.config.max_abs_vega_dollars > 0.0)
        {
            let ts_eval = rate_ts_ns.unwrap_or(portfolio.ts_ns);
            let cur_g = &portfolio.portfolio_greeks;
            let opt_spec = quantlab_core::parse_option_symbol(&sym);
            let signed_q = match req.side {
                OrderSide::Buy => req.quantity,
                OrderSide::Sell => -req.quantity,
            };
            let und_spot = opt_spec
                .as_ref()
                .and_then(|s| {
                    portfolio
                        .positions
                        .get(&s.underlying)
                        .map(|p| p.market_price)
                })
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(ref_price.max(price));
            let leg_in = quantlab_core::ClusterLegInput {
                symbol: sym.clone(),
                quantity: signed_q,
                mark_price: price,
                spot_price: und_spot,
                implied_vol: 0.30,
                contract_multiplier: opt_spec
                    .as_ref()
                    .map(|s| s.multiplier)
                    .unwrap_or(props.contract_multiplier),
                fx_rate_to_base: props.fx_rate_to_base,
                option_spec: opt_spec,
            };
            let (d_delta, d_gamma, d_vega, _) =
                quantlab_core::compute_leg_dollar_greeks(&leg_in, ts_eval, 0.045, 0.0);

            let proj_d = cur_g.net_delta_dollars + d_delta;
            if self.config.max_abs_delta_dollars > 0.0
                && proj_d.abs() > self.config.max_abs_delta_dollars + 1e-6
                && proj_d.abs() > cur_g.net_delta_dollars.abs() + 1e-6
            {
                return RiskDecision::reject(format!(
                    "Portfolio Delta cap breached: projected |${proj_d:.2}| > max_abs_delta_dollars ${:.2}",
                    self.config.max_abs_delta_dollars
                ));
            }
            let proj_g = cur_g.net_gamma_1pct_dollars + d_gamma;
            if self.config.max_abs_gamma_dollars > 0.0
                && proj_g.abs() > self.config.max_abs_gamma_dollars + 1e-6
                && proj_g.abs() > cur_g.net_gamma_1pct_dollars.abs() + 1e-6
            {
                return RiskDecision::reject(format!(
                    "Portfolio Gamma cap breached: projected |${proj_g:.2}| > max_abs_gamma_dollars ${:.2}",
                    self.config.max_abs_gamma_dollars
                ));
            }
            let proj_v = cur_g.net_vega_1vol_dollars + d_vega;
            if self.config.max_abs_vega_dollars > 0.0
                && proj_v.abs() > self.config.max_abs_vega_dollars + 1e-6
                && proj_v.abs() > cur_g.net_vega_1vol_dollars.abs() + 1e-6
            {
                return RiskDecision::reject(format!(
                    "Portfolio Vega cap breached: projected |${proj_v:.2}| > max_abs_vega_dollars ${:.2}",
                    self.config.max_abs_vega_dollars
                ));
            }
        }

        let eval_ts_ns = rate_ts_ns.unwrap_or(portfolio.ts_ns);
        let (tail_key, d_delta_tail, d_gamma_1pct_tail) =
            if let Some(opt_spec) = quantlab_core::parse_option_symbol(&sym) {
                let signed_q = match req.side {
                    OrderSide::Buy => req.quantity,
                    OrderSide::Sell => -req.quantity,
                };
                let und_spot = portfolio
                    .positions
                    .get(&opt_spec.underlying)
                    .map(|p| p.market_price)
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .unwrap_or_else(|| {
                        if ref_price > opt_spec.strike * 0.25 {
                            ref_price
                        } else {
                            opt_spec.strike.max(1.0)
                        }
                    });
                let leg_in = quantlab_core::ClusterLegInput {
                    symbol: sym.clone(),
                    quantity: signed_q,
                    mark_price: price,
                    spot_price: und_spot,
                    implied_vol: 0.30,
                    contract_multiplier: opt_spec.multiplier,
                    fx_rate_to_base: props.fx_rate_to_base,
                    option_spec: Some(opt_spec.clone()),
                };
                let eff_ts = if eval_ts_ns > 0 {
                    eval_ts_ns
                } else {
                    opt_spec
                        .expiry_ts_ns
                        .saturating_sub(30 * 86_400_000_000_000)
                };
                let (dd, dg, _, _) =
                    quantlab_core::compute_leg_dollar_greeks(&leg_in, eff_ts, 0.045, 0.0);
                (opt_spec.underlying, dd, dg)
            } else {
                let signed_notional = match req.side {
                    OrderSide::Buy => notional,
                    OrderSide::Sell => -notional,
                };
                (sym.clone(), signed_notional, 0.0)
            };
        let tail_dec = self.check_tail_factor_sector_limits(
            &[(tail_key, d_delta_tail)],
            d_gamma_1pct_tail,
            portfolio,
            symbol_specs,
            is_flatten_tag,
            eval_ts_ns,
        );
        if !tail_dec.approved {
            return tail_dec;
        }

        if let Some(ts_ns) = rate_ts_ns {
            if !is_reducing && !is_flatten_tag {
                let rate_dec = self.check_and_record_order_rate(ts_ns);
                if !rate_dec.approved {
                    return rate_dec;
                }
            }
        }

        RiskDecision::allow()
    }

    /// Atomic pre-trade risk check for a multi-leg option / stock+option combo order.
    pub fn check_combo_order(
        &self,
        leg_inputs: &[quantlab_core::ClusterLegInput],
        portfolio: &PortfolioSnapshot,
        tag: &str,
        ts_ns: i64,
    ) -> RiskDecision {
        let is_flatten_tag = is_flatten_order_tag(tag);
        if self.config.kill_switch_active && !is_flatten_tag {
            return RiskDecision::reject("KILL SWITCH ACTIVE — all new combo orders blocked");
        }
        if !is_flatten_tag && self.daily_loss_triggered {
            return RiskDecision::reject(
                "Daily loss limit circuit breaker active — new combo orders blocked",
            );
        }
        let mut d_gamma_combo = 0.0;
        if !is_flatten_tag
            && (self.config.max_abs_delta_dollars > 0.0
                || self.config.max_abs_gamma_dollars > 0.0
                || self.config.max_abs_vega_dollars > 0.0
                || self.config.max_portfolio_var_99_pct.is_some()
                || self.config.max_portfolio_cvar_99_pct.is_some())
        {
            let cur_g = &portfolio.portfolio_greeks;
            let (mut d_delta, mut d_gamma, mut d_vega) = (0.0, 0.0, 0.0);
            for leg in leg_inputs {
                let (dd, dg, dv, _) =
                    quantlab_core::compute_leg_dollar_greeks(leg, ts_ns, 0.045, 0.0);
                d_delta += dd;
                d_gamma += dg;
                d_vega += dv;
            }
            d_gamma_combo = d_gamma;
            let proj_d = cur_g.net_delta_dollars + d_delta;
            if self.config.max_abs_delta_dollars > 0.0
                && proj_d.abs() > self.config.max_abs_delta_dollars + 1e-6
                && proj_d.abs() > cur_g.net_delta_dollars.abs() + 1e-6
            {
                return RiskDecision::reject(format!(
                    "Combo Delta cap breached: projected |${proj_d:.2}| > max_abs_delta_dollars ${:.2}",
                    self.config.max_abs_delta_dollars
                ));
            }
            let proj_g = cur_g.net_gamma_1pct_dollars + d_gamma;
            if self.config.max_abs_gamma_dollars > 0.0
                && proj_g.abs() > self.config.max_abs_gamma_dollars + 1e-6
                && proj_g.abs() > cur_g.net_gamma_1pct_dollars.abs() + 1e-6
            {
                return RiskDecision::reject(format!(
                    "Combo Gamma cap breached: projected |${proj_g:.2}| > max_abs_gamma_dollars ${:.2}",
                    self.config.max_abs_gamma_dollars
                ));
            }
            let proj_v = cur_g.net_vega_1vol_dollars + d_vega;
            if self.config.max_abs_vega_dollars > 0.0
                && proj_v.abs() > self.config.max_abs_vega_dollars + 1e-6
                && proj_v.abs() > cur_g.net_vega_1vol_dollars.abs() + 1e-6
            {
                return RiskDecision::reject(format!(
                    "Combo Vega cap breached: projected |${proj_v:.2}| > max_abs_vega_dollars ${:.2}",
                    self.config.max_abs_vega_dollars
                ));
            }
        }
        let combo_deltas: Vec<(String, f64)> = leg_inputs
            .iter()
            .map(|leg| {
                let key = leg
                    .option_spec
                    .as_ref()
                    .map(|s| s.underlying.clone())
                    .unwrap_or_else(|| leg.symbol.to_uppercase());
                let (dd, _, _, _) =
                    quantlab_core::compute_leg_dollar_greeks(leg, ts_ns, 0.045, 0.0);
                (key, dd)
            })
            .collect();
        let default_specs = SymbolPropertiesRegistry::new("USD", None);
        let tail_dec = self.check_tail_factor_sector_limits(
            &combo_deltas,
            d_gamma_combo,
            portfolio,
            &default_specs,
            is_flatten_tag,
            ts_ns,
        );
        if !tail_dec.approved {
            return tail_dec;
        }
        if !is_flatten_tag {
            let rate_dec = self.check_and_record_order_rate(ts_ns);
            if !rate_dec.approved {
                return rate_dec;
            }
        }
        RiskDecision::allow()
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    use quantlab_core::{OrderStatus, Position, TimeInForce};
    use std::collections::BTreeMap;

    fn snap_with(cash: f64, positions: Vec<(&str, f64, f64)>) -> PortfolioSnapshot {
        let mut map = BTreeMap::new();
        let mut holdings = 0.0;
        for (sym, qty, px) in positions {
            let mv = qty * px;
            holdings += mv;
            map.insert(
                sym.to_string(),
                Position {
                    symbol: sym.to_string(),
                    quantity: qty,
                    avg_cost: px,
                    market_price: px,
                    unrealized_pnl: 0.0,
                    realized_pnl: 0.0,
                    market_value: mv,
                },
            );
        }
        PortfolioSnapshot {
            ts_ns: 0,
            cash,
            equity: cash + holdings,
            holdings_value: holdings,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
            total_fees: 0.0,
            positions: map,
            ..Default::default()
        }
    }

    fn resting_order(
        symbol: &str,
        side: OrderSide,
        qty: f64,
        limit_px: f64,
        oco: Option<&str>,
    ) -> Order {
        Order {
            id: format!("ord-{symbol}-{qty}"),
            client_order_id: "c1".into(),
            symbol: symbol.into(),
            side,
            order_type: OrderType::Limit,
            quantity: qty,
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: Some(limit_px),
            stop_price: None,
            trailing_amount: None,
            trailing_pct: None,
            take_profit: None,
            stop_loss: None,
            oco_group: oco.map(str::to_string),
            time_in_force: TimeInForce::Gtc,
            post_only: false,
            queue_ahead_qty: 0.0,
            effective_ts_ns: 0,
            pending_cancel_ts_ns: None,
            parent_algo_id: None,
            extended_hours: false,
            status: OrderStatus::Accepted,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: 0,
            updated_ts_ns: 0,
            reject_reason: None,
            tag: String::new(),
        }
    }

    #[test]
    fn enforces_cross_symbol_max_leverage_and_exempts_reducing_orders() {
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_position_weight = 1.0;
        let risk = RiskGate::new(risk_cfg, 100_000.0);

        let mut exec_cfg = ExecutionConfig::default();
        exec_cfg.account_type = AccountType::Margin;
        exec_cfg.max_leverage = 2.0;

        // Already 1.0x AAPL and 1.0x MSFT => gross = 200k on 100k equity (2.0x)
        let snap = snap_with(
            -100_000.0,
            vec![("AAPL", 1000.0, 100.0), ("MSFT", 1000.0, 100.0)],
        );
        let buy_nvda =
            OrderRequest::simple("NVDA".into(), OrderSide::Buy, OrderType::Market, 100.0);
        let dec = risk.check_order(&buy_nvda, 100.0, &snap, &exec_cfg, &[]);
        assert!(
            !dec.approved,
            "2.1x gross exposure must exceed 2.0x max_leverage"
        );
        assert!(dec.reason.unwrap_or_default().contains("max_leverage"));

        // Reducing AAPL position must be allowed even at max leverage
        let sell_aapl =
            OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Market, 500.0);
        let dec_red = risk.check_order(&sell_aapl, 100.0, &snap, &exec_cfg, &[]);
        assert!(
            dec_red.approved,
            "Reducing exposure must be exempt from leverage cap"
        );
    }

    #[test]
    fn enforces_cash_account_buying_power_with_open_buy_freeze() {
        let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
        let mut exec_cfg = ExecutionConfig::default();
        exec_cfg.account_type = AccountType::Cash;
        exec_cfg.fee_bps = 10.0; // 0.10%
        exec_cfg.min_fee = 0.0;

        let snap = snap_with(100_000.0, vec![]);
        // Existing open buy order freezing 60,000 + 60 = 60,060
        let open = vec![resting_order("AAPL", OrderSide::Buy, 600.0, 100.0, None)];

        // New buy for 40,000 + 40 = 40,040 => total 100,100 > 100,000 => rejected
        let mut req_too_big =
            OrderRequest::simple("MSFT".into(), OrderSide::Buy, OrderType::Limit, 400.0);
        req_too_big.limit_price = Some(100.0);
        let dec = risk.check_order(&req_too_big, 100.0, &snap, &exec_cfg, &open);
        assert!(
            !dec.approved,
            "Cash account must reject when open buys + new buy + fees exceed cash"
        );
        assert!(dec.reason.unwrap_or_default().contains("buying power"));

        // New buy for 390 shares => 39,039 + 60,060 = 99,099 <= 100,000 => allowed
        let mut req_ok =
            OrderRequest::simple("MSFT".into(), OrderSide::Buy, OrderType::Limit, 390.0);
        req_ok.limit_price = Some(100.0);
        let dec_ok = risk.check_order(&req_ok, 100.0, &snap, &exec_cfg, &open);
        assert!(
            dec_ok.approved,
            "Cash account should allow within remaining cash"
        );
    }

    #[test]
    fn open_orders_count_toward_single_symbol_weight_and_oco_does_not_double_count() {
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_position_weight = 1.0;
        let risk = RiskGate::new(risk_cfg, 100_000.0);
        let exec_cfg = ExecutionConfig::default();

        let snap = snap_with(100_000.0, vec![]);
        let open = vec![resting_order("AAPL", OrderSide::Buy, 800.0, 100.0, None)];
        let mut req = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Limit, 300.0);
        req.limit_price = Some(100.0);
        let dec = risk.check_order(&req, 100.0, &snap, &exec_cfg, &open);
        assert!(
            !dec.approved,
            "800 open + 300 new = 1.1x should breach 1.0x max_position_weight"
        );

        // OCO bracket TP + SL on Cash account with +100 AAPL must not double-count as shorting!
        let mut cash_cfg = ExecutionConfig::default();
        cash_cfg.account_type = AccountType::Cash;
        let snap_long = snap_with(90_000.0, vec![("AAPL", 100.0, 100.0)]);
        let tp_open = vec![resting_order(
            "AAPL",
            OrderSide::Sell,
            100.0,
            110.0,
            Some("oco-1"),
        )];
        let mut sl_req =
            OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Stop, 100.0);
        sl_req.stop_price = Some(95.0);
        sl_req.oco_group = Some("oco-1".into());
        let dec_sl = risk.check_order(&sl_req, 100.0, &snap_long, &cash_cfg, &tp_open);
        assert!(
            dec_sl.approved,
            "OCO sibling exit leg should not double-count against long position"
        );
    }

    #[test]
    fn enforces_futures_contract_multiplier_initial_margin_and_min_lot_notional() {
        let mut risk_cfg = RiskConfig::default();
        risk_cfg.max_position_weight = 30.0;
        let risk = RiskGate::new(risk_cfg, 100_000.0);
        let mut exec_cfg = ExecutionConfig::default();
        exec_cfg.max_leverage = 30.0;
        let specs = SymbolPropertiesRegistry::default();
        let snap = snap_with(100_000.0, vec![]);

        // ES multiplier = 50, initial_margin_rate = 0.05 => 1 ES @ 5800 = $290,000 notional, $14,500 margin
        // 6 contracts => $1,740,000 notional, $87,000 initial margin <= $100,000 => allowed!
        let buy_6_es = OrderRequest::simple("ES".into(), OrderSide::Buy, OrderType::Market, 6.0);
        assert!(
            risk.check_order_with_specs(&buy_6_es, 5_800.0, &snap, &exec_cfg, &[], &specs)
                .approved
        );

        // 8 contracts => $2,320,000 notional, $116,000 initial margin > $100,000 => rejected!
        let buy_8_es = OrderRequest::simple("ES".into(), OrderSide::Buy, OrderType::Market, 8.0);
        let dec_8 = risk.check_order_with_specs(&buy_8_es, 5_800.0, &snap, &exec_cfg, &[], &specs);
        assert!(!dec_8.approved);
        assert!(dec_8
            .reason
            .unwrap_or_default()
            .contains("Initial margin requirement exceeded"));

        // Sub-minimum order notional on BTCUSDT ($5.00 min_notional)
        let dust_btc =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 0.0001);
        let dec_dust =
            risk.check_order_with_specs(&dust_btc, 10_000.0, &snap, &exec_cfg, &[], &specs);
        assert!(!dec_dust.approved);
        assert!(dec_dust.reason.unwrap_or_default().contains("min_notional"));
    }

    #[test]
    fn enforces_daily_loss_limit_utc_rollover_rate_throttle_and_slippage_guard() {
        let mut cfg = RiskConfig::default();
        cfg.max_daily_loss_usd = 2_000.0;
        cfg.max_daily_loss_pct = 5.0;
        cfg.max_orders_per_sec = 2;
        cfg.max_orders_per_min = 3;
        cfg.max_cancel_to_fill_ratio = 2.0;
        cfg.cancel_ratio_min_orders = 2;
        cfg.max_realized_slippage_bps = 10.0;

        let mut gate = RiskGate::new(cfg, 100_000.0);
        let t0 = 1_700_000_000 * NS_PER_SEC;
        gate.reset_intraday_counters(100_000.0, t0);

        // 1. Daily loss limit blocks risk-increasing order while allowing risk-reducing sell
        let snap_loss = snap_with(97_500.0, vec![("AAPL", 10.0, 100.0)]); // equity = 98,500; loss = 1,500
        assert!(gate.check_daily_loss_breach(98_500.0).is_none());
        let snap_breach = snap_with(96_500.0, vec![("AAPL", 10.0, 100.0)]); // equity = 97,500; loss = 2,500 >= 2,000
        let breach_msg = gate
            .check_daily_loss_breach(97_500.0)
            .expect("daily loss breach");
        assert!(breach_msg.contains("Daily loss limit USD"));

        let buy = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 5.0);
        let exec = ExecutionConfig::default();
        assert!(
            !gate
                .check_order(&buy, 100.0, &snap_breach, &exec, &[])
                .approved
        );
        let sell_red = OrderRequest::simple("AAPL".into(), OrderSide::Sell, OrderType::Market, 5.0);
        assert!(
            gate.check_order(&sell_red, 100.0, &snap_loss, &exec, &[])
                .approved
                || gate.daily_loss_triggered
        );

        // UTC day rollover clears daily loss lock & counters
        gate.update_equity_at(97_500.0, t0 + NS_PER_DAY);
        assert!(!gate.daily_loss_triggered);
        assert!((gate.daily_start_equity - 97_500.0).abs() < 1e-6);

        // 2. Sliding-window per-second and per-minute order throttling
        assert!(
            gate.check_and_record_order_rate(t0 + NS_PER_DAY + 100)
                .approved
        );
        assert!(
            gate.check_and_record_order_rate(t0 + NS_PER_DAY + 200)
                .approved
        );
        let sec_blk = gate.check_and_record_order_rate(t0 + NS_PER_DAY + 300);
        assert!(!sec_blk.approved);
        assert!(sec_blk.reason.unwrap_or_default().contains("orders/sec"));

        // 2 seconds later: per-sec allows 3rd order, 4th hits per-min
        assert!(
            gate.check_and_record_order_rate(t0 + NS_PER_DAY + 2 * NS_PER_SEC)
                .approved
        );
        let min_blk = gate.check_and_record_order_rate(t0 + NS_PER_DAY + 4 * NS_PER_SEC);
        assert!(!min_blk.approved);
        assert!(min_blk.reason.unwrap_or_default().contains("orders/min"));

        // 3. Cancel-to-fill throttle after warmup
        gate.reset_intraday_counters(100_000.0, t0 + 2 * NS_PER_DAY);
        assert!(
            gate.check_and_record_order_rate(t0 + 2 * NS_PER_DAY + 10)
                .approved
        );
        assert!(
            gate.check_and_record_order_rate(t0 + 2 * NS_PER_DAY + 20)
                .approved
        );
        gate.record_cancel();
        gate.record_cancel();
        gate.record_cancel(); // 3 cancels / 0 fills => ratio 3.0 > 2.0
        let ctf = gate.check_and_record_order_rate(t0 + 2 * NS_PER_DAY + 3 * NS_PER_SEC);
        assert!(!ctf.approved);
        assert!(ctf.reason.unwrap_or_default().contains("Cancel-to-fill"));

        // 4. Realized arrival slippage anomaly guard triggers on 3rd consecutive breach
        let bad_fill = Fill {
            fill_id: "f1".into(),
            order_id: "o1".into(),
            symbol: "AAPL".into(),
            side: OrderSide::Buy,
            quantity: 10.0,
            price: 100.20, // +20 bps adverse vs 100.00 arrival
            fee: 0.0,
            slippage: 0.0,
            ts_ns: t0,
            realized_pnl: 0.0,
            is_maker: false,
        };
        assert!(gate.record_arrival_slippage(&bad_fill, 100.0).is_none());
        assert!(gate.record_arrival_slippage(&bad_fill, 100.0).is_none());
        let anom = gate
            .record_arrival_slippage(&bad_fill, 100.0)
            .expect("3rd fill triggers anomaly");
        assert!(anom.contains("Slippage anomaly"));
        let good_fill = Fill {
            price: 100.02,
            ..bad_fill
        };
        assert!(gate.record_arrival_slippage(&good_fill, 100.0).is_none());
    }

    #[test]
    fn span_stress_margin_bounded_for_iron_condor_vs_naked_short_and_greeks_caps_exempt_hedges() {
        use quantlab_core::{
            compute_portfolio_greeks_and_stress_margin, parse_option_symbol, ymd_to_expiry_ts_ns,
            ClusterLegInput,
        };

        let ts_ns = ymd_to_expiry_ts_ns(20261118, 21, 0).expect("valid date"); // ~30 days before 2026-12-18
        let spot = 500.0;
        let mk_leg = |sym: &str, qty: f64| ClusterLegInput {
            symbol: sym.to_string(),
            quantity: qty,
            mark_price: 2.0,
            spot_price: spot,
            implied_vol: 0.25,
            contract_multiplier: 100.0,
            fx_rate_to_base: 1.0,
            option_spec: parse_option_symbol(sym),
        };

        // 1. Defined-risk $5-wide Iron Condor (480/485 P, 515/520 C)
        let ic_legs = vec![
            mk_leg("SPY-20261218-480-P", 1.0),
            mk_leg("SPY-20261218-485-P", -1.0),
            mk_leg("SPY-20261218-515-C", -1.0),
            mk_leg("SPY-20261218-520-C", 1.0),
        ];
        let (ic_greeks, ic_margin) =
            compute_portfolio_greeks_and_stress_margin(&ic_legs, ts_ns, 0.045, 0.0);
        assert!(
            ic_margin > 0.0 && ic_margin <= 500.0 + 1e-3,
            "Defined-risk $5-wide Iron Condor stress margin must be bounded <= $500, got {ic_margin}"
        );

        // 2. Unhedged naked short 485 Put triggers full -15% / +25% IV stress margin (> 10x IC margin!)
        let naked_legs = vec![mk_leg("SPY-20261218-485-P", -1.0)];
        let (naked_greeks, naked_margin) =
            compute_portfolio_greeks_and_stress_margin(&naked_legs, ts_ns, 0.045, 0.0);
        assert!(
            naked_margin > 4_000.0 && naked_margin > ic_margin * 8.0,
            "Naked short put stress margin ({naked_margin}) must dominate Iron Condor margin ({ic_margin})"
        );
        assert!(
            naked_greeks.net_vega_1vol_dollars < ic_greeks.net_vega_1vol_dollars,
            "Naked short put carries much larger negative Vega exposure"
        );

        // 3. Greeks-aware RiskGate enforces max_abs_delta_dollars, max_abs_gamma_dollars, max_abs_vega_dollars
        //    while exempting risk-reducing Delta hedge orders.
        let mut rcfg = RiskConfig::default();
        rcfg.max_abs_delta_dollars = 5_000.0;
        rcfg.max_abs_gamma_dollars = 100.0;
        rcfg.max_abs_vega_dollars = 20.0;
        let gate = RiskGate::new(rcfg, 100_000.0);
        let mut snap = snap_with(100_000.0, vec![("SPY", 40.0, 500.0)]);
        snap.ts_ns = ts_ns;
        snap.portfolio_greeks.net_delta_dollars = 20_000.0; // already above $5k cap!

        // Adding MORE positive Delta must be rejected
        let add_long = OrderRequest::simple("SPY".into(), OrderSide::Buy, OrderType::Market, 10.0);
        let dec_bad = gate.check_order(&add_long, 500.0, &snap, &ExecutionConfig::default(), &[]);
        assert!(
            !dec_bad.approved && dec_bad.reason.unwrap_or_default().contains("Delta cap"),
            "Increasing Delta above cap must reject"
        );

        // Selling SPY to hedge Delta back toward zero MUST be approved!
        let hedge_sell =
            OrderRequest::simple("SPY".into(), OrderSide::Sell, OrderType::Market, 20.0);
        let dec_ok = gate.check_order(&hedge_sell, 500.0, &snap, &ExecutionConfig::default(), &[]);
        assert!(
            dec_ok.approved,
            "Risk-reducing Delta hedge must be exempt from Delta cap: {:?}",
            dec_ok.reason
        );

        // Selling a naked short option exceeding Vega/Gamma caps must be rejected
        let short_opt = OrderRequest::simple(
            "SPY-20261218-500-C".into(),
            OrderSide::Sell,
            OrderType::Market,
            5.0,
        );
        let dec_vega = gate.check_order(&short_opt, 10.0, &snap, &ExecutionConfig::default(), &[]);
        assert!(
            !dec_vega.approved,
            "Opening short option breaching Vega/Gamma cap must reject"
        );
    }

    #[test]
    fn v350_var_cvar_beta_sector_risk_gate_blocks_entries_and_permits_hedges() {
        let mut cfg = RiskConfig::default();
        cfg.max_portfolio_var_99_pct = Some(3.0);
        cfg.max_portfolio_cvar_99_pct = Some(3.5);
        cfg.max_portfolio_abs_beta = Some(1.1);
        cfg.max_sector_net_exposure_pct = Some(60.0);
        let gate = RiskGate::new(cfg, 100_000.0);

        let mut betas = std::collections::HashMap::new();
        betas.insert("NVDA".into(), 1.8);
        betas.insert("SPY".into(), 1.0);
        let mut sectors = std::collections::HashMap::new();
        sectors.insert(
            "NVDA".into(),
            quantlab_core::GicsSector::InformationTechnology,
        );
        let mut vols = std::collections::HashMap::new();
        vols.insert("NVDA".into(), 0.45);
        vols.insert("SPY".into(), 0.16);
        gate.set_factor_context(betas, sectors, vols, Vec::new(), Vec::new());

        let snap = snap_with(50_000.0, vec![("NVDA", 500.0, 100.0)]); // $50k = 50% tech, beta = 0.9
        let specs = SymbolPropertiesRegistry::new("USD", None);
        let (v95, v99, cv99, p_beta) = gate.estimate_portfolio_tail_risk(&snap, &specs);
        assert!(v99 > v95 && cv99 > v99);
        assert!((p_beta - 0.9).abs() < 1e-6);

        // Adding another $30k NVDA pushes beta to 1.44, VaR > 3%, and Tech > 60% -> rejected!
        let add_nvda =
            OrderRequest::simple("NVDA".into(), OrderSide::Buy, OrderType::Market, 300.0);
        let dec_bad = gate.check_order(&add_nvda, 100.0, &snap, &ExecutionConfig::default(), &[]);
        assert!(
            !dec_bad.approved,
            "Expected tail-risk/beta/sector rejection"
        );

        // Selling $30k SPY hedges Beta & VaR down -> MUST be approved!
        let hedge_spy =
            OrderRequest::simple("SPY".into(), OrderSide::Sell, OrderType::Market, 60.0);
        let dec_hedge =
            gate.check_order(&hedge_spy, 500.0, &snap, &ExecutionConfig::default(), &[]);
        assert!(
            dec_hedge.approved,
            "Risk-reducing Beta/VaR hedge must be approved: {:?}",
            dec_hedge.reason
        );

        // Short SPY put (`quantity < 0`) must register POSITIVE underlying SPY delta exposure (positive beta),
        // whereas long SPY put (`quantity > 0`) must register NEGATIVE underlying SPY delta exposure (negative beta).
        let short_put_snap = snap_with(100_000.0, vec![("SPY-20261218-500-P", -2.0, 12.0)]);
        let (_, sp_v99, _, sp_beta) = gate.estimate_portfolio_tail_risk(&short_put_snap, &specs);
        assert!(
            sp_beta > 0.15 && sp_v99 > 0.0,
            "Short put must register positive underlying delta/beta exposure, got beta={sp_beta}, var99={sp_v99}"
        );
        let long_put_snap = snap_with(100_000.0, vec![("SPY-20261218-500-P", 2.0, 12.0)]);
        let (_, _, _, lp_beta) = gate.estimate_portfolio_tail_risk(&long_put_snap, &specs);
        assert!(
            lp_beta < -0.15,
            "Long put must register negative underlying delta/beta exposure, got beta={lp_beta}"
        );
    }

    #[test]
    fn unified_cross_margin_utilization_gate_blocks_unhedged_expansion_and_allows_basis_hedge() {
        let gate = RiskGate::new(
            RiskConfig {
                max_order_qty: 100.0,
                max_order_notional: 5_000_000.0,
                max_position_weight: 5.0,
                max_margin_utilization_pct: Some(50.0),
                ..RiskConfig::default()
            },
            40_000.0,
        );
        let exec_cfg = ExecutionConfig {
            account_type: AccountType::Margin,
            margin_model: quantlab_core::MarginModel::CryptoUnifiedCrossMargin,
            max_leverage: 10.0,
            ..ExecutionConfig::default()
        };
        // Account has $40k cash + 1 BTC Spot ($90k) -> equity $130k? Wait: cash = -50k + 90k = $40k equity!
        // Under CryptoUnifiedCrossMargin (16% worst shock), 1 BTC ($90k) has IM = $14,400 -> 36% of $40k equity.
        let snap = snap_with(-50_000.0, vec![("BTCUSDT@BINANCE_SPOT", 1.0, 90_000.0)]);
        assert!((snap.equity - 40_000.0).abs() < 1e-6);

        // Adding +1 more unhedged BTC Spot would double IM to $28,800 (72% > 50% max_margin_utilization_pct) -> BLOCKED!
        let expand_req = OrderRequest::simple(
            "BTCUSDT@BINANCE_SPOT".into(),
            OrderSide::Buy,
            OrderType::Market,
            1.0,
        );
        let dec_expand = gate.check_order(&expand_req, 90_000.0, &snap, &exec_cfg, &[]);
        assert!(
            !dec_expand.approved,
            "Unhedged BTC expansion should exceed 50% margin utilization cap"
        );
        assert!(dec_expand
            .reason
            .unwrap_or_default()
            .contains("[MARGIN_UTIL_GUARD]"));

        // Selling -1 BTC Perp delta-hedges the BTC cluster, REDUCING unified IM from $14,400 to $4,500 floor -> APPROVED!
        let hedge_req = OrderRequest::simple(
            "BTCUSDT@BINANCE_USDM_FUTURES".into(),
            OrderSide::Sell,
            OrderType::Market,
            1.0,
        );
        let dec_hedge = gate.check_order(&hedge_req, 90_000.0, &snap, &exec_cfg, &[]);
        assert!(
            dec_hedge.approved,
            "Cross-asset basis hedge reducing unified IM must be approved: {:?}",
            dec_hedge.reason
        );
    }
}
