use anyhow::{anyhow, Context, Result};
use parking_lot::Mutex;
use quantlab_core::{
    Bar, ConsolidatorRegistry, IndicatorRegistry, Order, OrderBookSnapshot, StrategyAction,
    StrategyActionKind, StrategyLanguage, Tick, UniverseCandidate,
};
use rhai::{Array, Dynamic, Engine, ImmutableString, Map, Scope, AST};
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::onnx_runtime::OnnxModelRegistry;
use crate::rhai_ctx_state::{PendingIndicator, ScriptContext, SharedState};
use crate::traits::{RuntimeContextView, StrategyInitContext, StrategyRuntime};

pub fn create_rhai_engine() -> Engine {
    let mut engine = Engine::new();
    engine.set_max_operations(5_000_000);
    // Cap recursion depth at 24 so unbounded recursive scripts return a clean sandbox error
    // without overflowing 1 MiB (Windows) or 2 MiB (Linux) worker thread stacks in debug/dev builds.
    engine.set_max_call_levels(24);
    engine.set_max_expr_depths(32, 32);

    engine
        .register_type_with_name::<ScriptContext>("AlgoContext")
        .register_fn("param_str", ScriptContext::param_str)
        .register_fn("param_symbol", ScriptContext::param_symbol)
        .register_fn("param_int", ScriptContext::param_int)
        .register_fn("param_float", ScriptContext::param_float)
        .register_fn("state_set", ScriptContext::state_set)
        .register_fn("state_get", ScriptContext::state_get)
        .register_fn("state_str", ScriptContext::state_str)
        .register_fn("state_float", ScriptContext::state_float)
        .register_fn("state_int", ScriptContext::state_int)
        .register_fn("is_warming_up", ScriptContext::is_warming_up)
        // Indicators
        .register_fn("sma", ScriptContext::sma)
        .register_fn("ema", ScriptContext::ema)
        .register_fn("dema", ScriptContext::dema)
        .register_fn("tema", ScriptContext::tema)
        .register_fn("wma", ScriptContext::wma)
        .register_fn("rsi", ScriptContext::rsi)
        .register_fn("stoch", ScriptContext::stoch)
        .register_fn("willr", ScriptContext::willr)
        .register_fn("cci", ScriptContext::cci)
        .register_fn("roc", ScriptContext::roc)
        .register_fn("mom", ScriptContext::mom)
        .register_fn("bb", ScriptContext::bb)
        .register_fn("keltner", ScriptContext::keltner)
        .register_fn("donchian", ScriptContext::donchian)
        .register_fn("macd", ScriptContext::macd)
        .register_fn("atr", ScriptContext::atr)
        .register_fn("adx", ScriptContext::adx)
        .register_fn("stddev", ScriptContext::stddev)
        .register_fn("zscore", ScriptContext::zscore)
        .register_fn("vwap", ScriptContext::vwap)
        .register_fn("rolling_vwap", ScriptContext::rolling_vwap)
        .register_fn("obv", ScriptContext::obv)
        .register_fn("ind_ready", ScriptContext::ind_ready)
        .register_fn("ind_value", ScriptContext::ind_value)
        .register_fn("ind_aux", ScriptContext::ind_aux)
        // Consolidators & Schedules
        .register_fn("consolidate", ScriptContext::consolidate)
        .register_fn("schedule_every", ScriptContext::schedule_every)
        .register_fn("set_calendar", ScriptContext::set_calendar)
        .register_fn("schedule_rule", ScriptContext::schedule_rule)
        .register_fn("schedule_rule", ScriptContext::schedule_rule_cal)
        .register_fn("register_universe", ScriptContext::register_universe)
        .register_fn(
            "register_universe_fine",
            ScriptContext::register_universe_fine,
        )
        .register_fn("history", ScriptContext::history)
        .register_fn("history", ScriptContext::history_res)
        .register_fn("fundamental", ScriptContext::fundamental)
        .register_fn("days_to_earnings", ScriptContext::days_to_earnings)
        // Portfolio
        .register_fn("cash", ScriptContext::cash)
        .register_fn("equity", ScriptContext::equity)
        .register_fn("position_qty", ScriptContext::position_qty)
        .register_fn("position_avg_cost", ScriptContext::position_avg_cost)
        .register_fn("is_invested", ScriptContext::is_invested)
        .register_fn("last_price", ScriptContext::last_price)
        // HFT Microstructure Signals
        .register_fn("microprice", ScriptContext::microprice)
        .register_fn("micro_div_bps", ScriptContext::micro_div_bps)
        .register_fn("spread_bps", ScriptContext::spread_bps)
        .register_fn("obi", ScriptContext::obi)
        .register_fn("obi_l5", ScriptContext::obi_l5)
        .register_fn("ofi", ScriptContext::ofi)
        .register_fn("ofi_zscore", ScriptContext::ofi_zscore)
        .register_fn("tfi", ScriptContext::tfi)
        .register_fn("vpin", ScriptContext::vpin)
        .register_fn("micro_vol_bps", ScriptContext::micro_vol_bps)
        .register_fn("kyle_lambda", ScriptContext::kyle_lambda)
        .register_fn("tick_rate_hz", ScriptContext::tick_rate_hz)
        // Orders
        .register_fn("set_holdings", ScriptContext::set_holdings)
        .register_fn("set_holdings", ScriptContext::set_holdings_tag)
        .register_fn("rebalance", ScriptContext::rebalance)
        .register_fn(
            "optimize_equity_basket",
            ScriptContext::optimize_equity_basket,
        )
        .register_fn(
            "optimize_equity_basket",
            ScriptContext::optimize_equity_basket_opts,
        )
        .register_fn("market_order", ScriptContext::market_order)
        .register_fn("market_on_open", ScriptContext::market_on_open)
        .register_fn("market_on_close", ScriptContext::market_on_close)
        .register_fn("limit_on_open", ScriptContext::limit_on_open)
        .register_fn("limit_on_close", ScriptContext::limit_on_close)
        .register_fn("extended_hours_limit", ScriptContext::extended_hours_limit)
        .register_fn("market_order_on", ScriptContext::market_order_on)
        .register_fn("buy_on", ScriptContext::buy_on)
        .register_fn("sell_on", ScriptContext::sell_on)
        .register_fn("limit_order", ScriptContext::limit_order)
        .register_fn("post_only_limit", ScriptContext::post_only_limit)
        .register_fn("ioc_limit", ScriptContext::ioc_limit)
        .register_fn("fok_limit", ScriptContext::fok_limit)
        .register_fn("modify_order", ScriptContext::modify_order)
        .register_fn("amend_order", ScriptContext::amend_order)
        .register_fn("smart_buy", ScriptContext::smart_buy)
        .register_fn("smart_sell", ScriptContext::smart_sell)
        .register_fn("smart_limit_order", ScriptContext::smart_limit_order)
        .register_fn("quote_two_sided", ScriptContext::quote_two_sided)
        .register_fn("twap_order", ScriptContext::twap_order)
        .register_fn("vwap_order", ScriptContext::vwap_order)
        .register_fn("pov_order", ScriptContext::pov_order)
        .register_fn("iceberg_order", ScriptContext::iceberg_order)
        .register_fn("cancel_algo", ScriptContext::cancel_algo)
        .register_fn("set_option_filter", ScriptContext::set_option_filter)
        .register_fn("portfolio_delta", ScriptContext::portfolio_delta)
        .register_fn("portfolio_gamma", ScriptContext::portfolio_gamma)
        .register_fn("portfolio_vega", ScriptContext::portfolio_vega)
        .register_fn("portfolio_theta", ScriptContext::portfolio_theta)
        .register_fn("submit_combo", ScriptContext::submit_combo)
        .register_fn("iron_condor", ScriptContext::iron_condor)
        .register_fn("vertical_spread", ScriptContext::vertical_spread)
        .register_fn("stop_order", ScriptContext::stop_order)
        .register_fn("stop_limit_order", ScriptContext::stop_limit_order)
        .register_fn("trailing_stop", ScriptContext::trailing_stop)
        .register_fn("bracket_order", ScriptContext::bracket_order)
        .register_fn("cancel_order", ScriptContext::cancel_order)
        .register_fn("liquidate", ScriptContext::liquidate)
        .register_fn("liquidate", ScriptContext::liquidate_all)
        .register_fn("cancel_all", ScriptContext::cancel_all)
        // Telemetry & Object Store
        .register_fn("log", ScriptContext::log)
        .register_fn("warn", ScriptContext::warn)
        .register_fn("plot", ScriptContext::plot)
        .register_fn("store_get", ScriptContext::store_get)
        .register_fn("store_set", ScriptContext::store_set)
        .register_fn("now_ns", ScriptContext::now_ns)
        // In-Process ONNX Runtime Microsecond ML Inference
        .register_fn("onnx_load", ScriptContext::onnx_load)
        .register_fn("onnx_load_store", ScriptContext::onnx_load_store)
        .register_fn("onnx_predict", ScriptContext::onnx_predict)
        .register_fn("onnx_predict_vec", ScriptContext::onnx_predict_vec);

    engine
}

pub fn compile_rhai_project(project_dir: &Path, entry_file: &str) -> Result<AST> {
    let engine = create_rhai_engine();
    let combined = assemble_rhai_source(project_dir, entry_file)?;
    engine
        .compile(&combined)
        .map_err(|e| anyhow!("Rhai compile error: {e}"))
}

fn assemble_rhai_source(project_dir: &Path, entry_file: &str) -> Result<String> {
    let entry_path = project_dir.join(entry_file);
    let main_src = fs::read_to_string(&entry_path)
        .with_context(|| format!("read rhai entry file {}", entry_path.display()))?;

    let mut helpers = Vec::new();
    if let Ok(entries) = fs::read_dir(project_dir) {
        for ent in entries.flatten() {
            let p = ent.path();
            if p.is_file()
                && p.extension().and_then(|e| e.to_str()) == Some("rhai")
                && p.file_name().and_then(|n| n.to_str()) != Some(entry_file)
            {
                helpers.push(p);
            }
        }
    }
    helpers.sort();

    let mut combined = String::new();
    for h in helpers {
        let txt = fs::read_to_string(&h)?;
        combined.push_str(&txt);
        combined.push('\n');
    }
    combined.push_str(&main_src);
    Ok(combined)
}

pub struct RhaiStrategyRuntime {
    engine: Engine,
    ast: AST,
    scope: Scope<'static>,
    ctx: ScriptContext,
    has_initialize: bool,
    has_on_bar: bool,
    has_on_tick: bool,
    has_on_orderbook: bool,
    has_on_option_chain: bool,
    option_filter: Option<quantlab_core::OptionChainFilter>,
    has_on_consolidated_bar: bool,
    has_on_schedule: bool,
    has_on_universe_selection: bool,
    has_on_securities_changed: bool,
    has_on_order_event: bool,
    has_on_end: bool,
}

impl RhaiStrategyRuntime {
    pub fn load(
        project_dir: &Path,
        entry_file: &str,
        parameters: HashMap<String, Value>,
    ) -> Result<Self> {
        let engine = create_rhai_engine();
        let source = assemble_rhai_source(project_dir, entry_file)?;
        let ast = engine
            .compile(&source)
            .map_err(|e| anyhow!("Rhai syntax/compile error: {e}"))?;

        let mut has_initialize = false;
        let mut has_on_bar = false;
        let mut has_on_tick = false;
        let mut has_on_orderbook = false;
        let mut has_on_option_chain = false;
        let mut has_on_consolidated_bar = false;
        let mut has_on_schedule = false;
        let mut has_on_universe_selection = false;
        let mut has_on_securities_changed = false;
        let mut has_on_order_event = false;
        let mut has_on_end = false;
        for f in ast.iter_functions() {
            match (f.name, f.params.len()) {
                ("initialize", 1) => has_initialize = true,
                ("on_bar", 2) => has_on_bar = true,
                ("on_tick", 2) => has_on_tick = true,
                ("on_orderbook", 2) => has_on_orderbook = true,
                ("on_option_chain", 2) => has_on_option_chain = true,
                ("on_consolidated_bar", 3) => has_on_consolidated_bar = true,
                ("on_schedule", 2) => has_on_schedule = true,
                ("on_universe_selection", 2) => has_on_universe_selection = true,
                ("on_securities_changed", 3) => has_on_securities_changed = true,
                ("on_order_event", 2) => has_on_order_event = true,
                ("on_end_of_algorithm", 1) => has_on_end = true,
                _ => {}
            }
        }

        let mut scope = Scope::new();
        engine.run_ast_with_scope(&mut scope, &ast)?;

        let shared = Arc::new(Mutex::new(SharedState {
            parameters,
            onnx: Arc::new(Mutex::new(OnnxModelRegistry::new(Some(
                project_dir.to_path_buf(),
            )))),
            ..Default::default()
        }));

        Ok(Self {
            engine,
            ast,
            scope,
            ctx: ScriptContext { inner: shared },
            has_initialize,
            has_on_bar,
            has_on_tick,
            has_on_orderbook,
            has_on_option_chain,
            option_filter: None,
            has_on_consolidated_bar,
            has_on_schedule,
            has_on_universe_selection,
            has_on_securities_changed,
            has_on_order_event,
            has_on_end,
        })
    }

    fn sync_view(&self, view: &RuntimeContextView<'_>) {
        let mut g = self.ctx.inner.lock();
        g.ts_ns = view.ts_ns;
        g.is_warming_up = view.is_warming_up;
        g.portfolio = Some(view.portfolio.clone());
        g.indicators = view.indicators.snapshot_all();
        g.microstructure = view.microstructure.snapshot_all();
        g.last_prices = view.last_prices.clone();
        g.object_store = view.object_store.clone();
        g.history = view.history.cloned();
    }

    fn drain_actions(&self) -> Vec<StrategyAction> {
        let mut g = self.ctx.inner.lock();
        std::mem::take(&mut g.pending_actions)
    }

    fn flush_pending_registrations(
        &self,
        registry: &mut IndicatorRegistry,
        consolidators: &mut ConsolidatorRegistry,
        schedules: &mut Vec<(usize, String)>,
    ) {
        let (inds, cons, scheds) = {
            let mut g = self.ctx.inner.lock();
            (
                std::mem::take(&mut g.pending_indicators),
                std::mem::take(&mut g.pending_consolidators),
                std::mem::take(&mut g.pending_schedules),
            )
        };
        for ind in inds {
            match ind {
                PendingIndicator::Sma(s, p) => {
                    registry.register_sma(&s, p);
                }
                PendingIndicator::Ema(s, p) => {
                    registry.register_ema(&s, p);
                }
                PendingIndicator::Dema(s, p) => {
                    registry.register_dema(&s, p);
                }
                PendingIndicator::Tema(s, p) => {
                    registry.register_tema(&s, p);
                }
                PendingIndicator::Wma(s, p) => {
                    registry.register_wma(&s, p);
                }
                PendingIndicator::Rsi(s, p) => {
                    registry.register_rsi(&s, p);
                }
                PendingIndicator::Stoch(s, p, d) => {
                    registry.register_stoch(&s, p, d);
                }
                PendingIndicator::WillR(s, p) => {
                    registry.register_willr(&s, p);
                }
                PendingIndicator::Cci(s, p) => {
                    registry.register_cci(&s, p);
                }
                PendingIndicator::Roc(s, p) => {
                    registry.register_roc(&s, p);
                }
                PendingIndicator::Mom(s, p) => {
                    registry.register_mom(&s, p);
                }
                PendingIndicator::Bb(s, p, k) => {
                    registry.register_bb(&s, p, k);
                }
                PendingIndicator::Keltner(s, p, m) => {
                    registry.register_keltner(&s, p, m);
                }
                PendingIndicator::Donchian(s, p) => {
                    registry.register_donchian(&s, p);
                }
                PendingIndicator::Macd(s, f, sl, sig) => {
                    registry.register_macd(&s, f, sl, sig);
                }
                PendingIndicator::Atr(s, p) => {
                    registry.register_atr(&s, p);
                }
                PendingIndicator::Adx(s, p) => {
                    registry.register_adx(&s, p);
                }
                PendingIndicator::StdDev(s, p) => {
                    registry.register_stddev(&s, p);
                }
                PendingIndicator::ZScore(s, p) => {
                    registry.register_zscore(&s, p);
                }
                PendingIndicator::Vwap(s) => {
                    registry.register_vwap(&s);
                }
                PendingIndicator::RollingVwap(s, p) => {
                    registry.register_rolling_vwap(&s, p);
                }
                PendingIndicator::Obv(s) => {
                    registry.register_obv(&s);
                }
            }
        }
        for (sym, secs) in cons {
            consolidators.register(&sym, secs);
        }
        schedules.extend(scheds);
    }
}

pub(crate) fn bar_to_map(bar: &Bar) -> Map {
    let mut m = Map::new();
    m.insert("symbol".into(), Dynamic::from(bar.symbol.clone()));
    m.insert("ts_ns".into(), Dynamic::from(bar.ts_ns));
    m.insert("open".into(), Dynamic::from(bar.open));
    m.insert("high".into(), Dynamic::from(bar.high));
    m.insert("low".into(), Dynamic::from(bar.low));
    m.insert("close".into(), Dynamic::from(bar.close));
    m.insert("volume".into(), Dynamic::from(bar.volume));
    m
}

impl StrategyRuntime for RhaiStrategyRuntime {
    fn language(&self) -> StrategyLanguage {
        StrategyLanguage::Rhai
    }

    fn initialize(
        &mut self,
        init_ctx: &mut StrategyInitContext<'_>,
    ) -> Result<Vec<StrategyAction>> {
        {
            let mut g = self.ctx.inner.lock();
            g.parameters = init_ctx.parameters.clone();
            g.object_store = init_ctx.object_store.clone();
        }
        if self.has_initialize {
            let _ = self
                .engine
                .call_fn::<Dynamic>(
                    &mut self.scope,
                    &self.ast,
                    "initialize",
                    (self.ctx.clone(),),
                )
                .map_err(|e| anyhow!("Rhai initialize() error: {e}"))?;
        }
        self.flush_pending_registrations(
            init_ctx.indicators,
            init_ctx.consolidators,
            init_ctx.schedules,
        );
        let acts = self.drain_actions();
        for a in &acts {
            if let StrategyActionKind::SetOptionFilter { filter } = &a.kind {
                self.option_filter = Some(filter.clone());
            }
        }
        Ok(acts)
    }

    fn on_bar(&mut self, bar: &Bar, view: &RuntimeContextView<'_>) -> Result<Vec<StrategyAction>> {
        if !self.has_on_bar {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_bar",
                (self.ctx.clone(), bar_to_map(bar)),
            )
            .map_err(|e| anyhow!("Rhai on_bar() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_tick(
        &mut self,
        tick: &Tick,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_tick {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let mut m = Map::new();
        m.insert("symbol".into(), Dynamic::from(tick.symbol.clone()));
        m.insert("ts_ns".into(), Dynamic::from(tick.ts_ns));
        m.insert("price".into(), Dynamic::from(tick.price));
        m.insert("size".into(), Dynamic::from(tick.size));
        m.insert("bid".into(), Dynamic::from(tick.bid));
        m.insert("ask".into(), Dynamic::from(tick.ask));
        m.insert("bid_size".into(), Dynamic::from(tick.bid_size));
        m.insert("ask_size".into(), Dynamic::from(tick.ask_size));
        m.insert("spread".into(), Dynamic::from(tick.ask - tick.bid));
        let _ = self
            .engine
            .call_fn::<Dynamic>(&mut self.scope, &self.ast, "on_tick", (self.ctx.clone(), m))
            .map_err(|e| anyhow!("Rhai on_tick() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_orderbook(
        &mut self,
        book: &OrderBookSnapshot,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_orderbook {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let mut m = Map::new();
        m.insert("symbol".into(), Dynamic::from(book.symbol.clone()));
        m.insert("ts_ns".into(), Dynamic::from(book.ts_ns));
        let bids: rhai::Array = book
            .bids
            .iter()
            .map(|l| {
                let mut lm = Map::new();
                lm.insert("price".into(), Dynamic::from(l.price));
                lm.insert("size".into(), Dynamic::from(l.size));
                Dynamic::from(lm)
            })
            .collect();
        let asks: rhai::Array = book
            .asks
            .iter()
            .map(|l| {
                let mut lm = Map::new();
                lm.insert("price".into(), Dynamic::from(l.price));
                lm.insert("size".into(), Dynamic::from(l.size));
                Dynamic::from(lm)
            })
            .collect();
        let best_bid = book.bids.first().map(|l| l.price).unwrap_or(0.0);
        let best_ask = book.asks.first().map(|l| l.price).unwrap_or(best_bid);
        let mid = if best_bid > 0.0 && best_ask > 0.0 {
            (best_bid + best_ask) * 0.5
        } else {
            best_bid.max(best_ask)
        };
        m.insert("best_bid".into(), Dynamic::from(best_bid));
        m.insert("best_ask".into(), Dynamic::from(best_ask));
        m.insert("mid".into(), Dynamic::from(mid));
        m.insert("bids".into(), Dynamic::from(bids));
        m.insert("asks".into(), Dynamic::from(asks));
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_orderbook",
                (self.ctx.clone(), m),
            )
            .map_err(|e| anyhow!("Rhai on_orderbook() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_option_chain(
        &mut self,
        chain: &quantlab_core::OptionChainSnapshot,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_option_chain {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let enriched = match &self.option_filter {
            Some(f) => f.enrich_and_apply(chain),
            None => quantlab_core::enrich_option_chain(chain),
        };
        let mut m = Map::new();
        m.insert("underlying".into(), Dynamic::from(enriched.underlying));
        m.insert("ts_ns".into(), Dynamic::from(enriched.ts_ns));
        m.insert(
            "underlying_price".into(),
            Dynamic::from(enriched.underlying_price),
        );
        let contracts: rhai::Array = enriched
            .contracts
            .into_iter()
            .map(|c| {
                let mut cm = Map::new();
                cm.insert("symbol".into(), Dynamic::from(c.symbol));
                cm.insert("underlying".into(), Dynamic::from(c.underlying));
                cm.insert("expiry_ymd".into(), Dynamic::from(c.expiry_ymd as i64));
                cm.insert("expiry_ts_ns".into(), Dynamic::from(c.expiry_ts_ns));
                cm.insert("strike".into(), Dynamic::from(c.strike));
                cm.insert(
                    "right".into(),
                    Dynamic::from(if c.right.is_call() { "call" } else { "put" }),
                );
                cm.insert("multiplier".into(), Dynamic::from(c.multiplier));
                cm.insert("bid".into(), Dynamic::from(c.bid));
                cm.insert("ask".into(), Dynamic::from(c.ask));
                cm.insert("mark_iv".into(), Dynamic::from(c.mark_iv));
                if let Some(g) = c.greeks {
                    cm.insert("delta".into(), Dynamic::from(g.delta));
                    cm.insert("gamma".into(), Dynamic::from(g.gamma));
                    cm.insert("theta".into(), Dynamic::from(g.theta_per_day));
                    cm.insert("vega".into(), Dynamic::from(g.vega_per_vol_pt));
                    cm.insert("vanna".into(), Dynamic::from(g.vanna));
                    cm.insert("volga".into(), Dynamic::from(g.volga));
                }
                Dynamic::from(cm)
            })
            .collect();
        m.insert("contracts".into(), Dynamic::from(contracts));
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_option_chain",
                (self.ctx.clone(), m),
            )
            .map_err(|e| anyhow!("Rhai on_option_chain() error: {e}"))?;
        let actions = self.drain_actions();
        for a in &actions {
            if let StrategyActionKind::SetOptionFilter { filter } = &a.kind {
                self.option_filter = Some(filter.clone());
            }
        }
        Ok(actions)
    }

    fn on_consolidated_bar(
        &mut self,
        period_secs: i64,
        bar: &Bar,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_consolidated_bar {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_consolidated_bar",
                (self.ctx.clone(), period_secs, bar_to_map(bar)),
            )
            .map_err(|e| anyhow!("Rhai on_consolidated_bar() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_schedule(
        &mut self,
        name: &str,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_schedule {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_schedule",
                (self.ctx.clone(), ImmutableString::from(name)),
            )
            .map_err(|e| anyhow!("Rhai on_schedule() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_universe_selection(
        &mut self,
        candidates: &[UniverseCandidate],
        view: &RuntimeContextView<'_>,
    ) -> Result<Option<Vec<String>>> {
        if !self.has_on_universe_selection {
            return Ok(None);
        }
        self.sync_view(view);
        let arr: Array = candidates
            .iter()
            .map(|c| {
                let mut m = Map::new();
                m.insert("symbol".into(), Dynamic::from(c.symbol.clone()));
                m.insert("ts_ns".into(), Dynamic::from(c.ts_ns));
                m.insert("price".into(), Dynamic::from(c.price));
                m.insert("volume".into(), Dynamic::from(c.volume));
                m.insert("dollar_volume".into(), Dynamic::from(c.dollar_volume));
                m.insert(
                    "avg_dollar_volume".into(),
                    Dynamic::from(c.avg_dollar_volume),
                );
                m.insert("volatility_pct".into(), Dynamic::from(c.volatility_pct));
                m.insert("momentum_pct".into(), Dynamic::from(c.momentum_pct));
                m.insert("bar_count".into(), Dynamic::from(c.bar_count as i64));
                Dynamic::from(m)
            })
            .collect();
        let ret = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_universe_selection",
                (self.ctx.clone(), arr),
            )
            .map_err(|e| anyhow!("Rhai on_universe_selection() error: {e}"))?;
        if let Ok(list) = ret.into_array() {
            let syms: Vec<String> = list
                .into_iter()
                .filter_map(|v| v.into_string().ok())
                .map(|s| s.trim().to_uppercase())
                .filter(|s| !s.is_empty())
                .collect();
            return Ok(Some(syms));
        }
        Ok(None)
    }

    fn on_securities_changed(
        &mut self,
        added: &[String],
        removed: &[String],
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_securities_changed {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let a_arr: Array = added.iter().map(|s| Dynamic::from(s.clone())).collect();
        let r_arr: Array = removed.iter().map(|s| Dynamic::from(s.clone())).collect();
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_securities_changed",
                (self.ctx.clone(), a_arr, r_arr),
            )
            .map_err(|e| anyhow!("Rhai on_securities_changed() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_order_event(
        &mut self,
        order: &Order,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_order_event {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let mut m = Map::new();
        m.insert("id".into(), Dynamic::from(order.id.clone()));
        m.insert("symbol".into(), Dynamic::from(order.symbol.clone()));
        m.insert(
            "side".into(),
            Dynamic::from(format!("{:?}", order.side).to_lowercase()),
        );
        m.insert(
            "status".into(),
            Dynamic::from(format!("{:?}", order.status).to_lowercase()),
        );
        m.insert("quantity".into(), Dynamic::from(order.quantity));
        m.insert("filled_qty".into(), Dynamic::from(order.filled_qty));
        m.insert("avg_fill_price".into(), Dynamic::from(order.avg_fill_price));
        m.insert("fee".into(), Dynamic::from(order.fee));
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_order_event",
                (self.ctx.clone(), m),
            )
            .map_err(|e| anyhow!("Rhai on_order_event() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn on_end_of_algorithm(
        &mut self,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        if !self.has_on_end {
            return Ok(Vec::new());
        }
        self.sync_view(view);
        let _ = self
            .engine
            .call_fn::<Dynamic>(
                &mut self.scope,
                &self.ast,
                "on_end_of_algorithm",
                (self.ctx.clone(),),
            )
            .map_err(|e| anyhow!("Rhai on_end_of_algorithm() error: {e}"))?;
        Ok(self.drain_actions())
    }

    fn flush_dynamic_indicators(&mut self, indicators: &mut IndicatorRegistry) {
        let mut dummy_cons = ConsolidatorRegistry::new();
        let mut dummy_sched = Vec::new();
        self.flush_pending_registrations(indicators, &mut dummy_cons, &mut dummy_sched);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rhai_max_operations_sandbox_terminates_infinite_loop() {
        let tmp = std::env::temp_dir().join(format!(
            "ql_rhai_loop_{}_{}",
            std::process::id(),
            quantlab_core::now_ns()
        ));
        fs::create_dir_all(&tmp).unwrap();
        fs::write(
            tmp.join("main.rhai"),
            r#"
            fn initialize(ctx) {
                let x = 0;
                loop {
                    x += 1;
                }
            }
            "#,
        )
        .unwrap();

        let mut rt = RhaiStrategyRuntime::load(&tmp, "main.rhai", HashMap::new()).unwrap();
        let params = HashMap::new();
        let mut inds = IndicatorRegistry::new();
        let mut cons = ConsolidatorRegistry::new();
        let mut sched = Vec::new();
        let obj = HashMap::new();
        let mut init_ctx = StrategyInitContext {
            parameters: &params,
            indicators: &mut inds,
            consolidators: &mut cons,
            schedules: &mut sched,
            object_store: &obj,
        };
        let err = rt
            .initialize(&mut init_ctx)
            .expect_err("Infinite loop must be terminated by max_operations");
        assert!(
            err.to_string().to_lowercase().contains("operations")
                || err.to_string().to_lowercase().contains("too many"),
            "Unexpected sandbox error message: {err}"
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn rhai_multi_file_helpers_assemble_and_syntax_errors_report_line_numbers() {
        let tmp = std::env::temp_dir().join(format!(
            "ql_rhai_multi_{}_{}",
            std::process::id(),
            quantlab_core::now_ns()
        ));
        fs::create_dir_all(&tmp).unwrap();
        fs::write(
            tmp.join("alpha_helper.rhai"),
            "fn compute_target_qty(base) { base * 3.0 }\n",
        )
        .unwrap();
        fs::write(
            tmp.join("main.rhai"),
            r#"
            fn initialize(ctx) {
                let q = compute_target_qty(2.0);
                ctx.market_order("SPY", q);
            }
            "#,
        )
        .unwrap();

        let mut rt = RhaiStrategyRuntime::load(&tmp, "main.rhai", HashMap::new()).unwrap();
        let params = HashMap::new();
        let mut inds = IndicatorRegistry::new();
        let mut cons = ConsolidatorRegistry::new();
        let mut sched = Vec::new();
        let obj = HashMap::new();
        let mut init_ctx = StrategyInitContext {
            parameters: &params,
            indicators: &mut inds,
            consolidators: &mut cons,
            schedules: &mut sched,
            object_store: &obj,
        };
        let actions = rt.initialize(&mut init_ctx).unwrap();
        assert_eq!(actions.len(), 1);
        match &actions[0].kind {
            StrategyActionKind::SubmitOrder { request } => {
                assert_eq!(request.symbol, "SPY");
                assert!((request.quantity - 6.0).abs() < 1e-9);
            }
            other => panic!("Expected SubmitOrder from helper call, got {other:?}"),
        }

        // Introduce syntax error on a known line and verify line diagnostic is present
        fs::write(
            tmp.join("main.rhai"),
            "fn initialize(ctx) {\n    let broken = ;\n}\n",
        )
        .unwrap();
        let compile_err = compile_rhai_project(&tmp, "main.rhai").unwrap_err();
        assert!(
            compile_err.to_string().contains("line"),
            "Expected line number in Rhai compile error: {compile_err}"
        );
        let _ = fs::remove_dir_all(&tmp);
    }
}
