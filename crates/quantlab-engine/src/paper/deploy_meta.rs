use anyhow::{anyhow, Result};
use parking_lot::RwLock;
use quantlab_core::{
    now_ns, Bar, ConsolidatorRegistry, ExchangeCalendar, IndicatorRegistry, LatencyReport,
    LogEntry, Order, Resolution, RiskConfig, StrategyAction, StrategyLanguage,
    SymbolPropertiesRegistry, Tick,
};
use quantlab_runtime::{RuntimeContextView, StrategyInitContext, StrategyProject, StrategyRuntime};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::adapters::MarketFeedSource;
use crate::brokers::{
    build_api_broker_adapter_with_ws, BrokerAdapter, BrokerCredentials, IbkrTwsAdapter,
    LocalPaperAdapter,
};
use crate::ibkr::{ExecutionVenue, IbkrTradingMode};
use crate::paper::engine_loop::{run_unified_session, UnifiedSessionInputs};
use crate::paper::journal::{
    load_recovered_state, LiveSessionJournal, LiveSessionRecord, LiveSessionStatus,
    PersistedLiveConfig, PersistedMetaPortfolioConfig,
};
use crate::paper::market_mux::{resolve_effective_feed, MetaSleeveRuntime};
use crate::paper::types::{PaperSessionSnapshot, PaperWsEvent, SessionCommand};
use crate::paper::{LiveSessionHandle, PaperEngineManager};
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;

pub(super) struct NoopMetaRuntime;

impl StrategyRuntime for NoopMetaRuntime {
    fn language(&self) -> StrategyLanguage {
        StrategyLanguage::Rhai
    }
    fn initialize(&mut self, _ctx: &mut StrategyInitContext<'_>) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_bar(
        &mut self,
        _bar: &Bar,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_tick(
        &mut self,
        _tick: &Tick,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_order_event(
        &mut self,
        _order: &Order,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
}

impl PaperEngineManager {
    /// Resumes a crashed or stopped Meta-Portfolio session from SQLite WAL via `run_unified_session`.
    pub async fn resume_meta_portfolio_session(
        &self,
        session_id: &str,
        components: Vec<(StrategyProject, PathBuf)>,
        runtime_dir: PathBuf,
        initial_object_store: HashMap<String, String>,
    ) -> Result<PaperSessionSnapshot> {
        let j = self
            .journal
            .as_ref()
            .ok_or_else(|| anyhow!("No durable session journal configured"))?;
        let rec = j
            .get_session(session_id)?
            .ok_or_else(|| anyhow!("Persisted session not found: {session_id}"))?;
        let mcfg = match PersistedLiveConfig::from_json_compat(&rec.config_json)? {
            PersistedLiveConfig::MetaPortfolio(m) => m,
            PersistedLiveConfig::Single(_) => {
                return Err(anyhow!(
                    "Session {session_id} is a single-strategy session; call resume_session"
                ));
            }
        };
        let mut spec = mcfg.spec;
        spec.execution = mcfg.effective_execution;
        spec.risk = Some(mcfg.effective_risk.clone());
        self.deploy_meta_portfolio_internal(
            Some((rec, j.clone())),
            spec,
            components,
            runtime_dir,
            initial_object_store,
            mcfg.effective_risk,
            true,
        )
        .await
    }

    pub async fn deploy_meta_portfolio(
        &self,
        spec: crate::portfolio_lab::MetaPortfolioSpec,
        components: Vec<(StrategyProject, PathBuf)>,
        runtime_dir: PathBuf,
        initial_object_store: HashMap<String, String>,
        default_risk: RiskConfig,
    ) -> Result<PaperSessionSnapshot> {
        self.deploy_meta_portfolio_internal(
            None,
            spec,
            components,
            runtime_dir,
            initial_object_store,
            default_risk,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn deploy_meta_portfolio_internal(
        &self,
        recovery: Option<(LiveSessionRecord, Arc<dyn LiveSessionJournal>)>,
        spec: crate::portfolio_lab::MetaPortfolioSpec,
        components: Vec<(StrategyProject, PathBuf)>,
        runtime_dir: PathBuf,
        initial_object_store: HashMap<String, String>,
        default_risk: RiskConfig,
        is_recovery: bool,
    ) -> Result<PaperSessionSnapshot> {
        if spec.components.is_empty() || components.len() != spec.components.len() {
            return Err(anyhow!(
                "Meta-portfolio requires matching component specs and loaded projects"
            ));
        }
        let existing_id = recovery.as_ref().map(|(r, _)| r.session_id.clone());
        let active_count = self
            .sessions
            .iter()
            .filter(|e| {
                e.value().snapshot.read().running
                    && existing_id.as_deref() != Some(e.key().as_str())
            })
            .count();
        if active_count >= self.max_active_sessions {
            return Err(anyhow!(
                "Active paper/live session limit reached ({}/{}). Stop an existing session before deploying a meta-portfolio.",
                active_count,
                self.max_active_sessions
            ));
        }

        let venue = spec.execution_venue;
        let explicit_feed = spec.feed_source != MarketFeedSource::SimulatedTick
            || (!venue.is_live()
                && self.allow_loopback_overrides
                && (spec.broker_endpoint_override.is_some()
                    || spec.ws_endpoint_override.is_some()));
        let effective_feed = resolve_effective_feed(venue, spec.feed_source, explicit_feed)?;

        let mut ibkr_cfg = spec.ibkr.clone();
        if venue.is_ibkr() {
            match venue {
                ExecutionVenue::IbkrPaper => {
                    ibkr_cfg.mode = IbkrTradingMode::Paper;
                    ibkr_cfg.arm_live_trading = false;
                }
                ExecutionVenue::IbkrLive => {
                    ibkr_cfg.mode = IbkrTradingMode::Live;
                    ibkr_cfg.arm_live_trading = spec.arm_live_trading;
                }
                _ => {}
            }
            crate::ibkr::validate_pre_connect_safety(&ibkr_cfg)?;
            for comp_spec in &spec.components {
                let s = comp_spec.symbol.trim();
                if !s.is_empty() {
                    crate::ibkr::validate_ibkr_symbol_spec(s)?;
                }
            }
        }

        let mut unique_symbols_pre: Vec<String> = Vec::new();
        for comp_spec in &spec.components {
            let sym = comp_spec.symbol.trim().to_uppercase();
            let sym = if sym.is_empty() {
                "SPY".to_string()
            } else {
                sym
            };
            if !unique_symbols_pre.contains(&sym) {
                unique_symbols_pre.push(sym);
            }
        }

        let mut exec_cfg = spec.execution.normalized();
        exec_cfg.initial_cash = spec.initial_capital.max(100.0);
        let dms_secs = exec_cfg.cancel_on_disconnect_timeout_secs;
        let risk_cfg = spec.risk.clone().unwrap_or(default_risk);
        let symbol_specs = SymbolPropertiesRegistry::new(&exec_cfg.base_currency, None);
        let default_cal = match venue {
            ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => ExchangeCalendar::Nyse,
            _ => ExchangeCalendar::Crypto24x7,
        };

        let mut alpaca_creds: Option<BrokerCredentials> = None;
        let (mut adapter, broker_connected, broker_account, broker_endpoint, acct_opt) =
            if venue.is_ibkr() {
                let mut ib = IbkrTwsAdapter::new(venue, ibkr_cfg.clone());
                let mut acct = ib.connect().await?;
                if let Ok(rec) = ib.reconcile().await {
                    acct = rec.account;
                }
                ib.subscribe_market_data(&unique_symbols_pre, false).await?;
                let ep = ib.endpoint();
                let aid = acct.account_id.clone();
                (
                    Box::new(ib) as Box<dyn BrokerAdapter>,
                    true,
                    Some(aid),
                    Some(ep),
                    Some(acct),
                )
            } else if venue.requires_credentials() {
                if matches!(
                    venue,
                    ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive
                ) {
                    if let Some(pid) = spec
                        .credential_profile
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        alpaca_creds = self.vault.load_broker_credentials(pid).ok();
                    }
                }
                let mut api = build_api_broker_adapter_with_ws(
                    venue,
                    spec.credential_profile.as_deref(),
                    spec.arm_live_trading,
                    spec.broker_endpoint_override.as_deref(),
                    spec.ws_endpoint_override.as_deref(),
                    self.allow_loopback_overrides,
                    &self.vault,
                )?;
                api.set_cancel_on_disconnect(dms_secs);
                let acct = api.connect().await?;
                let ep = api.endpoint();
                let aid = acct.account_id.clone();
                (api, true, Some(aid), Some(ep), Some(acct))
            } else {
                let local = LocalPaperAdapter::with_symbol_properties(
                    exec_cfg.clone(),
                    risk_cfg.clone(),
                    symbol_specs.clone(),
                );
                (
                    Box::new(local) as Box<dyn BrokerAdapter>,
                    false,
                    Some(format!("META-{}", &spec.id[..spec.id.len().min(8)])),
                    None,
                    None,
                )
            };

        if let Some(ref acct) = acct_opt {
            if acct.equity > 0.0 {
                exec_cfg.initial_cash = acct.equity;
            }
        }

        let id = existing_id.unwrap_or_else(|| Uuid::new_v4().to_string());
        let mut unique_symbols: Vec<String> = Vec::new();
        let mut sleeves: Vec<MetaSleeveRuntime> = Vec::with_capacity(components.len());

        for (comp_spec, (project, project_dir)) in spec.components.iter().zip(components) {
            let mut merged_params: HashMap<String, Value> = project
                .manifest
                .parameters
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for (k, v) in &comp_spec.parameters {
                merged_params.insert(k.clone(), v.clone());
            }
            let sym = comp_spec.symbol.trim().to_uppercase();
            let sym = if sym.is_empty() {
                "SPY".to_string()
            } else {
                sym
            };
            if !unique_symbols.contains(&sym) {
                unique_symbols.push(sym.clone());
            }
            merged_params
                .entry("symbol".into())
                .or_insert_with(|| Value::String(sym.clone()));
            let mut runtime = quantlab_runtime::build_runtime_with_ipc_format(
                &project,
                &project_dir,
                &runtime_dir,
                merged_params.clone(),
                exec_cfg.ipc_wire_format,
            )?;
            let mut indicators = IndicatorRegistry::new();
            let mut consolidators = ConsolidatorRegistry::new();
            let mut schedules = Vec::new();
            let mut primitives = SessionPrimitives::new(Some(project_dir), default_cal);
            let init_actions = runtime.initialize(&mut StrategyInitContext {
                parameters: &merged_params,
                indicators: &mut indicators,
                consolidators: &mut consolidators,
                schedules: &mut schedules,
                object_store: &initial_object_store,
            })?;
            for act in init_actions {
                primitives.apply_config_action(
                    &act,
                    &mut indicators,
                    &mut consolidators,
                    &initial_object_store,
                );
            }
            consolidators.set_calendar(primitives.active_calendar);
            indicators.set_calendar(primitives.active_calendar);
            let w_init = comp_spec.weight.max(0.0);
            let s_cap = (exec_cfg.initial_cash * w_init.max(0.01)).max(1.0);
            sleeves.push(MetaSleeveRuntime {
                name: project.manifest.name.clone(),
                symbol: sym,
                weight: w_init,
                base_weight: w_init,
                initial_capital: s_cap,
                virtual_positions: HashMap::new(),
                realized_pnl: 0.0,
                hwm_equity: s_cap,
                last_eval_equity: s_cap,
                return_series: Vec::new(),
                quarantined: false,
                resolution: project.manifest.resolution,
                runtime,
                indicators,
                consolidators,
                primary_consolidators: HashMap::new(),
                schedules,
                primitives,
                primary_event_count: 0,
            });
        }

        let mut portfolio = PortfolioAccountant::with_config(
            exec_cfg.initial_cash,
            exec_cfg.account_type,
            symbol_specs,
        )
        .with_fx_options(
            exec_cfg.auto_fx_sweep,
            exec_cfg.fx_spread_bps,
            exec_cfg.fx_borrow_apr_bps,
        )
        .with_tax_and_dividend_options(
            exec_cfg.tax_lot_method,
            exec_cfg.enable_wash_sale_tracking,
            exec_cfg.enable_drip,
            exec_cfg.dividend_withholding_tax_rate,
        )
        .with_equity_rules(
            default_cal,
            exec_cfg.enforce_t1_settlement,
            exec_cfg.allow_unsettled_buys,
            exec_cfg.enforce_gfv_block,
            exec_cfg.enforce_pdt,
        )
        .with_margin_model(exec_cfg.margin_model, exec_cfg.collateral_haircuts.clone());
        if let Some(ref acct) = acct_opt {
            if !acct.cash_balances.is_empty() {
                portfolio.reset_cash_balances(acct.cash_balances.clone());
            } else if acct.cash.is_finite() {
                portfolio.set_base_cash(acct.cash);
            }
            portfolio.positions = acct.positions.clone();
        }

        let mut logs = vec![LogEntry {
            ts_ns: now_ns(),
            level: "INFO".into(),
            message: format!(
                "Deployed Meta-Portfolio '{}' with {} sleeve(s) on {:?} ({:?}), capital=${:.2}",
                spec.name,
                sleeves.len(),
                venue,
                effective_feed,
                exec_cfg.initial_cash
            ),
        }];
        let mut algo_scheduler = crate::exec_algos::ExecAlgoScheduler::new();
        let mut initial_risk_state = None;
        let mut initial_open_orders = Vec::new();
        let mut initial_session_start_ts_ns = None;
        let mut initial_seen_fill_ids = HashSet::new();
        let mut initial_seen_fallback_keys = HashSet::new();
        let mut started_at = chrono::Utc::now().to_rfc3339();

        if let Some((ref rec, ref j)) = recovery {
            started_at = rec.started_at.clone();
            let rec_st = load_recovered_state(j.as_ref(), rec);
            if let Some(ref ps) = rec_st.portfolio_snapshot {
                if !ps.cash_balances.is_empty() {
                    portfolio.reset_cash_balances(ps.cash_balances.clone());
                } else {
                    portfolio.set_base_cash(ps.cash);
                }
                portfolio.positions = ps.positions.clone();
            }
            if let Some(ref acct) = rec_st.account_snapshot {
                adapter.restore_account_state(acct, &rec_st.open_orders);
            }
            if !rec_st.deferred_brackets.is_empty() {
                let _ = adapter.restore_deferred_brackets(&rec_st.deferred_brackets);
            }
            initial_risk_state = rec_st.risk_state;
            initial_open_orders = rec_st.open_orders;
            initial_session_start_ts_ns =
                (rec_st.session_start_ts_ns > 0).then_some(rec_st.session_start_ts_ns);
            initial_seen_fill_ids = rec_st.seen_fill_ids;
            initial_seen_fallback_keys = rec_st.seen_fallback_keys;
            algo_scheduler.restore_state(rec_st.algo_state);
            logs.push(LogEntry {
                ts_ns: now_ns(),
                level: "INFO".into(),
                message: format!(
                    "Recovered Meta-Portfolio {id} from WAL ({} open order(s), {} algo schedule(s), {} seen fill(s)).",
                    initial_open_orders.len(),
                    algo_scheduler.snapshot().len(),
                    initial_seen_fill_ids.len()
                ),
            });
        }

        let persisted_cfg = PersistedLiveConfig::MetaPortfolio(PersistedMetaPortfolioConfig {
            spec: spec.clone(),
            effective_execution: exec_cfg.clone(),
            effective_risk: risk_cfg.clone(),
            venue,
        });
        let journal_config_json =
            serde_json::to_string(&persisted_cfg).unwrap_or_else(|_| "{}".into());

        let symbol_label = unique_symbols.join(",");
        let primary_symbol = unique_symbols
            .first()
            .cloned()
            .unwrap_or_else(|| "SPY".into());
        let extra_symbols: Vec<String> = unique_symbols.into_iter().skip(1).collect();

        let order_transport = adapter.order_transport_mode().to_string();
        let ws_order_rtt_us = adapter.ws_order_rtt_us();
        let init_lat = LatencyReport {
            order_transport: order_transport.clone(),
            ws_order_rtt_us,
            ..Default::default()
        };
        let init_sleeve_weights: std::collections::BTreeMap<String, f64> =
            sleeves.iter().map(|s| (s.name.clone(), s.weight)).collect();

        let meta_tick_ms = spec.tick_interval_ms.unwrap_or(150).max(10);
        let init_snap = PaperSessionSnapshot {
            id: id.clone(),
            project_id: spec.id.clone(),
            project_name: format!("Meta: {}", spec.name),
            language: StrategyLanguage::Rhai,
            symbol: symbol_label,
            execution_venue: venue,
            feed_source: effective_feed,
            resolution: Resolution::Minute,
            tick_interval_ms: meta_tick_ms,
            running: true,
            kill_switch_active: risk_cfg.kill_switch_active,
            broker_connected,
            broker_account,
            broker_endpoint,
            broker_server_version: None,
            order_transport,
            ws_order_rtt_us,
            cancel_on_disconnect_timeout_secs: dms_secs,
            recovered_from_crash: is_recovery,
            persisted_status: Some(LiveSessionStatus::Running),
            risk_config: risk_cfg.clone(),
            portfolio: portfolio.snapshot(now_ns()),
            last_tick: None,
            orderbook: None,
            microstructure: None,
            open_orders: initial_open_orders.clone(),
            recent_orders: Vec::new(),
            recent_fills: Vec::new(),
            algo_orders: algo_scheduler.snapshot(),
            logs: logs.clone(),
            latency: init_lat,
            drawdown_pct: 0.0,
            ws_reconnect_count: 0,
            sleeve_weights: init_sleeve_weights,
            vol_regime: quantlab_core::MarketVolRegime::Calm,
            ticks_processed: 0,
            created_at: started_at.clone(),
        };

        let snap_arc = Arc::new(RwLock::new(init_snap.clone()));
        let archived_ticks = Arc::new(RwLock::new(Vec::new()));
        let (ws_tx, _) = broadcast::channel::<PaperWsEvent>(256);
        let (cmd_tx, cmd_rx) = mpsc::channel::<SessionCommand>(128);
        let (stop_tx, stop_rx) = watch::channel(false);

        self.sessions.insert(
            id.clone(),
            LiveSessionHandle {
                snapshot: snap_arc.clone(),
                archived_ticks: archived_ticks.clone(),
                deploy_exec: exec_cfg.clone(),
                deploy_params: HashMap::new(),
                cmd_tx,
                stop_tx: stop_tx.clone(),
                ws_tx: ws_tx.clone(),
            },
        );

        let persist_store = self.persist_store.clone();
        let alerts = self.alert_dispatcher.clone();
        let journal = self.journal.clone();
        let reconcile_interval = self.reconcile_interval;
        let allow_loopback_overrides = self.allow_loopback_overrides;

        tokio::spawn(run_unified_session(UnifiedSessionInputs {
            session_id: id,
            symbol: primary_symbol,
            extra_symbols,
            primary_alias: None,
            extra_feed_specs: Vec::new(),
            feed_source: effective_feed,
            resolution: Resolution::Minute,
            schedules: Vec::new(),
            tick_interval_ms: meta_tick_ms,
            start_price: 100.0,
            adapter,
            alpaca_creds,
            ibkr_opt_cfg: None,
            capture_option_chain: false,
            option_chain_provider: None,
            option_chain_interval_secs: 5,
            option_chain_endpoint_override: None,
            allow_loopback_overrides,
            runtime: Box::new(NoopMetaRuntime),
            meta_sleeves: sleeves,
            dynamic_sleeve_policy: spec.dynamic_policy.clone(),
            indicators: IndicatorRegistry::new(),
            consolidators: ConsolidatorRegistry::new(),
            primitives: SessionPrimitives::new(None, default_cal),
            object_store: initial_object_store,
            persist_store,
            portfolio,
            exec_cfg,
            risk_cfg,
            initial_risk_state,
            initial_open_orders,
            initial_session_start_ts_ns,
            initial_seen_fill_ids,
            initial_seen_fallback_keys,
            algo_scheduler,
            logs,
            shared_snap: snap_arc,
            archived_ticks,
            alerts,
            journal,
            journal_config_json,
            started_at,
            cmd_rx,
            stop_tx,
            stop_rx,
            ws_tx,
            reconcile_interval,
            run_startup_reconcile: is_recovery,
            extra_pkt_rx: None,
        }));

        Ok(init_snap)
    }
}
