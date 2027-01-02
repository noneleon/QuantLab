use anyhow::{anyhow, Result};
use parking_lot::RwLock;
use quantlab_core::{
    now_ns, AssetClass, ConsolidatorRegistry, ExchangeCalendar, IndicatorRegistry, LatencyReport,
    LogEntry, StrategyActionKind, StrategyLanguage, SymbolPropertiesRegistry, Tick,
};
use quantlab_runtime::{StrategyInitContext, StrategyProject};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::adapters::MarketFeedSource;
use crate::brokers::{
    build_api_broker_adapter_with_ws, BrokerAdapter, BrokerCredentials, IbkrTwsAdapter,
    LocalPaperAdapter, MultiVenueAdapter,
};
use crate::exec_algos::ExecAlgoScheduler;
use crate::ibkr::{ExecutionVenue, IbkrTradingMode};
use crate::paper::engine_loop::{run_unified_session, UnifiedSessionInputs};
use crate::paper::journal::{
    load_recovered_state, LiveSessionJournal, LiveSessionRecord, LiveSessionStatus,
    PersistedLiveConfig, PersistedSessionConfig,
};
use crate::paper::market_mux::{resolve_effective_feed, ExtraVenueFeedSpec};
use crate::paper::reconciler::{FallbackFillKey, SESSION_CLOCK_SKEW_NS};
use crate::paper::types::{PaperDeployRequest, PaperSessionSnapshot, PaperWsEvent, SessionCommand};
use crate::paper::{LiveSessionHandle, PaperEngineManager};
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;

impl PaperEngineManager {
    pub async fn deploy(
        &self,
        project: StrategyProject,
        project_dir: PathBuf,
        runtime_dir: PathBuf,
        req: PaperDeployRequest,
        initial_object_store: HashMap<String, String>,
    ) -> Result<PaperSessionSnapshot> {
        self.deploy_internal(
            None,
            project,
            project_dir,
            runtime_dir,
            req,
            initial_object_store,
            false,
        )
        .await
    }

    /// Resumes an interrupted/crashed live session from durable WAL state, restoring
    /// `PortfolioAccountant`, `RiskGateState` (daily HWM & counters), open OMS orders,
    /// `PendingBinanceBracket`s, and active `ExecAlgoScheduler` parent schedules, then running
    /// a startup `adapter.reconcile()` handshake to recover downtime fills without double-counting.
    pub async fn resume_session(
        &self,
        session_id: &str,
        project: StrategyProject,
        project_dir: PathBuf,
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
        let cfg = match PersistedLiveConfig::from_json_compat(&rec.config_json)? {
            PersistedLiveConfig::Single(c) => c,
            PersistedLiveConfig::MetaPortfolio(_) => {
                return Err(anyhow!(
                    "Session {session_id} is a Meta-Portfolio; call resume_meta_portfolio_session"
                ));
            }
        };
        let mut req = cfg.deploy;
        req.execution = cfg.effective_execution;
        req.risk = Some(cfg.effective_risk);
        self.deploy_internal(
            Some((rec, j.clone())),
            project,
            project_dir,
            runtime_dir,
            req,
            initial_object_store,
            true,
        )
        .await
    }

    /// Connects to the persisted session's venue, cancels all orphan open orders, flattens open
    /// positions, and marks the session cleanly `Stopped`.
    pub async fn flatten_orphan_session(&self, session_id: &str) -> Result<PaperSessionSnapshot> {
        let j = self
            .journal
            .as_ref()
            .ok_or_else(|| anyhow!("No durable session journal configured"))?;
        let rec = j
            .get_session(session_id)?
            .ok_or_else(|| anyhow!("Persisted session not found: {session_id}"))?;
        let (venue, ibkr_cfg, cred_profile, arm_live, rest_override, ws_override) =
            match PersistedLiveConfig::from_json_compat(&rec.config_json)? {
                PersistedLiveConfig::Single(cfg) => (
                    cfg.venue,
                    cfg.deploy.ibkr,
                    cfg.deploy.credential_profile,
                    cfg.deploy.arm_live_trading,
                    cfg.deploy.broker_endpoint_override,
                    cfg.deploy.ws_endpoint_override,
                ),
                PersistedLiveConfig::MetaPortfolio(mcfg) => (
                    mcfg.venue,
                    mcfg.spec.ibkr,
                    mcfg.spec.credential_profile,
                    mcfg.spec.arm_live_trading,
                    mcfg.spec.broker_endpoint_override,
                    mcfg.spec.ws_endpoint_override,
                ),
            };
        let recovered = load_recovered_state(j.as_ref(), &rec);
        let mut logs = vec![LogEntry {
            ts_ns: now_ns(),
            level: "WARN".into(),
            message: format!("Executing orphan cleanup & flatten on session {session_id}."),
        }];
        let mut portfolio_snap = recovered.portfolio_snapshot;

        if venue.is_ibkr() {
            let mut adapter = IbkrTwsAdapter::new(venue, ibkr_cfg);
            adapter.connect().await?;
            if let Some(ref acct) = recovered.account_snapshot {
                adapter.restore_account_state(acct, &recovered.open_orders);
            }
            let _ = adapter.flatten_all(None).await?;
            if let Ok(r) = adapter.reconcile().await {
                if let Some(ref mut ps) = portfolio_snap {
                    ps.cash = r.account.cash;
                    ps.positions = r.account.positions;
                }
            }
            let _ = adapter.disconnect().await;
        } else if venue.requires_credentials() {
            let mut adapter = build_api_broker_adapter_with_ws(
                venue,
                cred_profile.as_deref(),
                arm_live,
                rest_override.as_deref(),
                ws_override.as_deref(),
                self.allow_loopback_overrides,
                &self.vault,
            )?;
            adapter.connect().await?;
            if !recovered.deferred_brackets.is_empty() {
                let _ = adapter.restore_deferred_brackets(&recovered.deferred_brackets);
            }
            let _ = adapter.flatten_all(None).await?;
            if let Ok(r) = adapter.reconcile().await {
                if let Some(ref mut ps) = portfolio_snap {
                    ps.cash = r.account.cash;
                    ps.positions = r.account.positions;
                }
            }
            let _ = adapter.disconnect().await;
        } else if let Some(ref mut ps) = portfolio_snap {
            ps.positions.clear();
        }
        let _ = j.delete_oms_orders(session_id);
        let _ = j.delete_algo_snapshots(session_id);
        let _ = j.mark_session_status(session_id, LiveSessionStatus::Stopped);
        logs.push(LogEntry {
            ts_ns: now_ns(),
            level: "INFO".into(),
            message: "Orphan orders cancelled, positions flattened, session marked stopped.".into(),
        });

        let final_snap = if let Some(entry) = self.sessions.get(session_id) {
            let mut w = entry.value().snapshot.write();
            w.running = false;
            w.broker_connected = false;
            w.open_orders.clear();
            w.persisted_status = Some(LiveSessionStatus::Stopped);
            if let Some(ps) = portfolio_snap {
                w.portfolio = ps;
            }
            w.logs.extend(logs);
            w.clone()
        } else {
            return Err(anyhow!("Session {session_id} snapshot not loaded"));
        };
        Ok(final_snap)
    }

    #[allow(clippy::too_many_arguments)]
    async fn deploy_internal(
        &self,
        recovery: Option<(LiveSessionRecord, Arc<dyn LiveSessionJournal>)>,
        project: StrategyProject,
        project_dir: PathBuf,
        runtime_dir: PathBuf,
        req: PaperDeployRequest,
        initial_object_store: HashMap<String, String>,
        is_recovery: bool,
    ) -> Result<PaperSessionSnapshot> {
        self.prune_stopped_history();
        let active_count = self
            .sessions
            .iter()
            .filter(|e| e.value().snapshot.read().running)
            .count();
        if active_count >= self.max_active_sessions {
            return Err(anyhow!(
                "Maximum concurrent active paper/live sessions ({}) reached; stop an existing session before deploying a new one",
                self.max_active_sessions
            ));
        }

        let id = recovery
            .as_ref()
            .map(|(r, _)| r.session_id.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let started_at = recovery
            .as_ref()
            .map(|(r, _)| r.started_at.clone())
            .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
        let recovered_state = recovery
            .as_ref()
            .map(|(rec, j)| load_recovered_state(j.as_ref(), rec));

        let symbol = req.symbol.trim().to_uppercase();
        if symbol.is_empty() {
            return Err(anyhow!("Target symbol cannot be empty"));
        }
        let venue = req.execution_venue;
        let mut ibkr_cfg = req.ibkr.clone();
        for part in symbol.split(',') {
            let token = part.trim();
            if token.is_empty() {
                continue;
            }
            match venue {
                ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                    crate::ibkr::validate_ibkr_symbol_spec(token)?;
                }
                _ => {
                    crate::adapters::validate_market_symbol(token)?;
                }
            }
        }

        match venue {
            ExecutionVenue::IbkrPaper => {
                ibkr_cfg.mode = IbkrTradingMode::Paper;
                ibkr_cfg.arm_live_trading = false;
            }
            ExecutionVenue::IbkrLive => {
                ibkr_cfg.mode = IbkrTradingMode::Live;
                if req.arm_live_trading {
                    ibkr_cfg.arm_live_trading = true;
                }
            }
            _ => {}
        }

        let explicit_feed = req.feed_source != MarketFeedSource::SimulatedTick
            || (!venue.is_live()
                && self.allow_loopback_overrides
                && (req.broker_endpoint_override.is_some() || req.ws_endpoint_override.is_some()));
        let effective_feed = resolve_effective_feed(venue, req.feed_source, explicit_feed)?;

        let mut merged_params: HashMap<String, Value> = project
            .manifest
            .parameters
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, v) in &req.parameters {
            merged_params.insert(k.clone(), v.clone());
        }
        merged_params.insert("symbol".into(), Value::String(symbol.clone()));

        let asset_hint = match venue {
            ExecutionVenue::LocalPaper => None,
            ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                match ibkr_cfg.sec_type.trim().to_uppercase().as_str() {
                    "FUT" => Some(AssetClass::Futures),
                    "CASH" => Some(AssetClass::Forex),
                    "CRYPTO" => Some(AssetClass::Crypto),
                    _ => Some(AssetClass::Equity),
                }
            }
            ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => Some(AssetClass::Equity),
            _ => Some(AssetClass::Crypto),
        };
        let default_calendar = req.execution.exchange_calendar.unwrap_or_else(|| {
            ExchangeCalendar::default_for_asset_class(asset_hint.unwrap_or(AssetClass::Crypto))
        });

        let mut runtime = quantlab_runtime::build_runtime_with_ipc_format(
            &project,
            &project_dir,
            &runtime_dir,
            merged_params.clone(),
            req.execution.ipc_wire_format,
        )?;
        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::new();
        let mut schedules: Vec<(usize, String)> = Vec::new();
        let mut primitives = SessionPrimitives::new(Some(project_dir.clone()), default_calendar);
        let mut object_store = initial_object_store;
        let init_actions = {
            let mut init_ctx = StrategyInitContext {
                parameters: &merged_params,
                indicators: &mut indicators,
                consolidators: &mut consolidators,
                schedules: &mut schedules,
                object_store: &object_store,
            };
            runtime.initialize(&mut init_ctx)?
        };

        let resolution = req.resolution.unwrap_or(project.manifest.resolution);
        let mut logs = Vec::new();
        for a in init_actions {
            if primitives.apply_config_action(
                &a,
                &mut indicators,
                &mut consolidators,
                &object_store,
            ) {
                continue;
            }
            match a.kind {
                StrategyActionKind::Log { level, message } => {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level,
                        message,
                    });
                }
                StrategyActionKind::RegisterConsolidator {
                    symbol: csym,
                    period_secs,
                } => {
                    consolidators.register(&csym, period_secs);
                }
                StrategyActionKind::ScheduleInterval { every_n_bars, name } => {
                    if !schedules
                        .iter()
                        .any(|(n, s)| *n == every_n_bars && s == &name)
                    {
                        schedules.push((every_n_bars, name));
                    }
                }
                StrategyActionKind::StoreSet { key, value } => {
                    if let Some(sink) = &self.persist_store {
                        sink(&key, &value);
                    }
                    object_store.insert(key, value);
                }
                _ => {}
            }
        }
        consolidators.set_calendar(primitives.active_calendar);
        indicators.set_calendar(primitives.active_calendar);

        let mut universe_symbols: Vec<String> = Vec::new();
        for part in symbol.split(',') {
            let s = part.trim().to_uppercase();
            if !s.is_empty() && !universe_symbols.contains(&s) {
                universe_symbols.push(s);
            }
        }
        if let Some(tickers_val) = merged_params.get("tickers") {
            if let Some(csv) = tickers_val.as_str() {
                for part in csv.split(',') {
                    let s = part.trim().to_uppercase();
                    if !s.is_empty() && !universe_symbols.contains(&s) {
                        universe_symbols.push(s);
                    }
                }
            } else if let Some(arr) = tickers_val.as_array() {
                for item in arr {
                    if let Some(s_raw) = item.as_str() {
                        let s = s_raw.trim().to_uppercase();
                        if !s.is_empty() && !universe_symbols.contains(&s) {
                            universe_symbols.push(s);
                        }
                    }
                }
            }
        }
        let primary_symbol = universe_symbols
            .first()
            .cloned()
            .unwrap_or_else(|| symbol.clone());

        let min_tick_ms = match project.manifest.language {
            StrategyLanguage::Python => 5,
            StrategyLanguage::Rhai => 1,
        };
        let effective_tick_ms = req.tick_interval_ms.clamp(min_tick_ms, 5_000);
        let risk_cfg = req.risk.clone().unwrap_or_default();
        let mut exec_cfg = req.execution.normalized();
        let dms_secs = req
            .cancel_on_disconnect_timeout_secs
            .or(exec_cfg.cancel_on_disconnect_timeout_secs);
        exec_cfg.cancel_on_disconnect_timeout_secs = dms_secs;

        let mut symbol_specs = SymbolPropertiesRegistry::new(&exec_cfg.base_currency, asset_hint);
        symbol_specs.extend_overrides(&project.manifest.symbol_properties);
        symbol_specs.extend_overrides(&exec_cfg.symbol_properties);

        let mut alpaca_creds: Option<BrokerCredentials> = None;
        type ConnectedAdapterInit = (
            Box<dyn BrokerAdapter>,
            bool,
            Option<String>,
            Option<String>,
            Option<i32>,
        );
        let (adapter, broker_connected, broker_account, broker_endpoint, broker_server_version): ConnectedAdapterInit = match venue {
            ExecutionVenue::LocalPaper => {
                let mut local = LocalPaperAdapter::with_symbol_properties(
                    exec_cfg.clone(),
                    risk_cfg.clone(),
                    symbol_specs.clone(),
                );
                if let Some(ref rec_st) = recovered_state {
                    if let Some(ref acct) = rec_st.account_snapshot {
                        local.restore_account_state(acct, &rec_st.open_orders);
                    }
                }
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!(
                        "Deployed '{}' ({}) on {} [venue=local_paper, feed={:?}, resolution={:?}, cadence={}ms]",
                        project.manifest.name,
                        project.manifest.language.as_str(),
                        symbol,
                        effective_feed,
                        resolution,
                        req.tick_interval_ms
                    ),
                });
                (Box::new(local), false, None, None, None)
            }
            ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                let mut ib = IbkrTwsAdapter::new(venue, ibkr_cfg.clone());
                let acct = ib.connect().await?;
                let sv = ib.server_version();
                for warn in ib.startup_warnings() {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "INFO".into(),
                        message: format!("IBKR Gateway notice: {warn}"),
                    });
                }
                ib.subscribe_market_data(&universe_symbols, false).await?;
                if let Some(ref rec_st) = recovered_state {
                    if let Some(ref a) = rec_st.account_snapshot {
                        ib.restore_account_state(a, &rec_st.open_orders);
                    }
                }
                let ep = ib.endpoint();
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!(
                        "Connected to IBKR TWS/Gateway ({:?}) at {} [serverVer={:?}, verifiedAccount={}, resolution={:?}]",
                        ibkr_cfg.mode, ep, sv, acct.account_id, resolution
                    ),
                });
                (Box::new(ib), true, Some(acct.account_id), Some(ep), sv)
            }
            other if other.requires_credentials() => {
                if matches!(
                    other,
                    ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive
                ) {
                    if let Some(pid) = req
                        .credential_profile
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        alpaca_creds = self.vault.load_broker_credentials(pid).ok();
                    }
                }
                let mut api = build_api_broker_adapter_with_ws(
                    other,
                    req.credential_profile.as_deref(),
                    req.arm_live_trading,
                    req.broker_endpoint_override.as_deref(),
                    req.ws_endpoint_override.as_deref(),
                    self.allow_loopback_overrides,
                    &self.vault,
                )?;
                api.set_cancel_on_disconnect(dms_secs);
                let acct = api.connect().await?;
                if acct.equity > 0.0 && !is_recovery {
                    exec_cfg.initial_cash = acct.equity;
                }
                if let Some(ref rec_st) = recovered_state {
                    if !rec_st.deferred_brackets.is_empty() {
                        let _ = api.restore_deferred_brackets(&rec_st.deferred_brackets);
                    }
                }
                let ep = api.endpoint();
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!(
                        "Connected to {} at {} [account={}, equity={:.2}, cash={:.2}, resolution={:?}]",
                        venue.label(),
                        ep,
                        acct.account_id,
                        acct.equity,
                        acct.cash,
                        resolution
                    ),
                });
                (api, true, Some(acct.account_id), Some(ep), None)
            }
            _ => {
                let local = LocalPaperAdapter::with_symbol_properties(
                    exec_cfg.clone(),
                    risk_cfg.clone(),
                    symbol_specs.clone(),
                );
                (Box::new(local), false, None, None, None)
            }
        };

        let mut extra_feed_specs: Vec<ExtraVenueFeedSpec> = Vec::new();
        let (adapter, broker_connected, broker_account, broker_endpoint, broker_server_version): ConnectedAdapterInit = if !req.extra_venues.is_empty() {
            let mut mv = MultiVenueAdapter::new(venue.provider_id(), adapter);
            let mut extra_connected = broker_connected;
            for b in &req.extra_venues {
                let b_alias = b.alias.trim().to_lowercase();
                if b_alias.is_empty() {
                    return Err(anyhow!("VenueBinding alias cannot be empty"));
                }
                let mut b_alpaca_creds = None;
                let extra_adapter: Box<dyn BrokerAdapter> = match b.venue {
                    ExecutionVenue::LocalPaper => Box::new(LocalPaperAdapter::with_symbol_properties(
                        exec_cfg.clone(),
                        risk_cfg.clone(),
                        symbol_specs.clone(),
                    )),
                    ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => {
                        let mut ib_c = b.ibkr.clone();
                        if b.venue == ExecutionVenue::IbkrPaper {
                            ib_c.mode = IbkrTradingMode::Paper;
                            ib_c.arm_live_trading = false;
                        } else {
                            ib_c.mode = IbkrTradingMode::Live;
                            if b.arm_live_trading {
                                ib_c.arm_live_trading = true;
                            }
                        }
                        let mut ib = IbkrTwsAdapter::new(b.venue, ib_c);
                        let _ = ib.connect().await?;
                        let _ = ib.subscribe_market_data(&universe_symbols, false).await;
                        extra_connected = true;
                        Box::new(ib)
                    }
                    other if other.requires_credentials() => {
                        if matches!(
                            other,
                            ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive
                        ) {
                            if let Some(pid) = b
                                .credential_profile
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                b_alpaca_creds = self.vault.load_broker_credentials(pid).ok();
                            }
                        }
                        let mut api = build_api_broker_adapter_with_ws(
                            other,
                            b.credential_profile.as_deref(),
                            b.arm_live_trading,
                            b.broker_endpoint_override.as_deref(),
                            b.ws_endpoint_override.as_deref(),
                            self.allow_loopback_overrides,
                            &self.vault,
                        )?;
                        api.set_cancel_on_disconnect(dms_secs);
                        let _ = api.connect().await?;
                        extra_connected = true;
                        api
                    }
                    _ => Box::new(LocalPaperAdapter::with_symbol_properties(
                        exec_cfg.clone(),
                        risk_cfg.clone(),
                        symbol_specs.clone(),
                    )),
                };
                let b_explicit_feed = explicit_feed
                    || (!b.venue.is_live()
                        && self.allow_loopback_overrides
                        && (b.broker_endpoint_override.is_some()
                            || b.ws_endpoint_override.is_some()));
                if let Ok(b_feed) =
                    resolve_effective_feed(b.venue, effective_feed, b_explicit_feed)
                {
                    if !b.venue.is_ibkr() {
                        extra_feed_specs.push(ExtraVenueFeedSpec {
                            alias: b_alias.clone(),
                            venue: b.venue,
                            feed_source: b_feed,
                            symbol: primary_symbol.clone(),
                            start_price: req.start_price.max(0.01),
                            alpaca_creds: b_alpaca_creds,
                        });
                    }
                }
                mv.add_venue(b_alias, extra_adapter);
            }
            let merged_ep = mv.endpoint();
            let merged_acct = mv.account_id().or(broker_account);
            logs.push(LogEntry {
                ts_ns: now_ns(),
                level: "INFO".into(),
                message: format!(
                    "MultiVenueRouter bound {} venue(s): {:?} [{}]",
                    mv.venue_aliases().len(),
                    mv.venue_aliases(),
                    merged_ep
                ),
            });
            (
                Box::new(mv),
                extra_connected,
                merged_acct,
                Some(merged_ep),
                broker_server_version,
            )
        } else {
            (
                adapter,
                broker_connected,
                broker_account,
                broker_endpoint,
                broker_server_version,
            )
        };

        if !req.pit_fundamentals.is_empty()
            || !req.pit_earnings.is_empty()
            || !req.pit_constituent_windows.is_empty()
        {
            primitives.attach_pit_metadata(
                req.pit_fundamentals.clone(),
                req.pit_earnings.clone(),
                req.pit_constituent_windows.clone(),
            );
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
            primitives.active_calendar,
            exec_cfg.enforce_t1_settlement,
            exec_cfg.allow_unsettled_buys,
            exec_cfg.enforce_gfv_block,
            exec_cfg.enforce_pdt,
        )
        .with_margin_model(exec_cfg.margin_model, exec_cfg.collateral_haircuts.clone());

        let mut algo_scheduler = ExecAlgoScheduler::new();
        let mut initial_risk_state = None;
        let mut initial_open_orders = Vec::new();
        let mut initial_session_start_ts_ns: Option<i64> = None;
        let mut initial_seen_fill_ids: HashSet<String> = HashSet::new();
        let mut initial_seen_fallback_keys: HashSet<FallbackFillKey> = HashSet::new();
        if let Some(rec_st) = recovered_state {
            if let Some(ref acct) = rec_st.account_snapshot {
                if !acct.cash_balances.is_empty() {
                    portfolio.reset_cash_balances(acct.cash_balances.clone());
                } else if acct.cash.is_finite() {
                    portfolio.set_base_cash(acct.cash);
                }
                portfolio.positions = acct.positions.clone();
            }
            initial_risk_state = rec_st.risk_state;
            initial_open_orders = rec_st.open_orders;
            initial_session_start_ts_ns = Some(if rec_st.session_start_ts_ns > 0 {
                rec_st.session_start_ts_ns
            } else {
                chrono::DateTime::parse_from_rfc3339(&started_at)
                    .ok()
                    .and_then(|dt| dt.timestamp_nanos_opt())
                    .map(|ns| ns.saturating_sub(SESSION_CLOCK_SKEW_NS))
                    .unwrap_or_else(|| now_ns().saturating_sub(SESSION_CLOCK_SKEW_NS))
            });
            initial_seen_fill_ids = rec_st.seen_fill_ids;
            initial_seen_fallback_keys = rec_st.seen_fallback_keys;
            algo_scheduler.restore_state(rec_st.algo_state);
            logs.push(LogEntry {
                ts_ns: now_ns(),
                level: "INFO".into(),
                message: format!(
                    "Recovered session {id} from WAL ({} open order(s), {} algo schedule(s), {} seen fill(s)).",
                    initial_open_orders.len(),
                    algo_scheduler.snapshot().len(),
                    initial_seen_fill_ids.len()
                ),
            });
        }

        let persisted_cfg = PersistedLiveConfig::Single(PersistedSessionConfig {
            deploy: req.clone(),
            effective_execution: exec_cfg.clone(),
            effective_risk: risk_cfg.clone(),
            effective_parameters: merged_params.clone(),
            venue,
            project_name: project.manifest.name.clone(),
            language: project.manifest.language.as_str().to_string(),
        });
        let journal_config_json =
            serde_json::to_string(&persisted_cfg).unwrap_or_else(|_| "{}".into());

        let order_transport = adapter.order_transport_mode().to_string();
        let ws_order_rtt_us = adapter.ws_order_rtt_us();
        let init_lat = LatencyReport {
            order_transport: order_transport.clone(),
            ws_order_rtt_us,
            ..Default::default()
        };

        let init_snap = PaperSessionSnapshot {
            id: id.clone(),
            project_id: project.id.clone(),
            project_name: project.manifest.name.clone(),
            language: project.manifest.language,
            symbol: symbol.clone(),
            execution_venue: venue,
            feed_source: effective_feed,
            resolution,
            tick_interval_ms: effective_tick_ms,
            running: true,
            kill_switch_active: risk_cfg.kill_switch_active,
            broker_connected,
            broker_account,
            broker_endpoint,
            broker_server_version,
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
            sleeve_weights: std::collections::BTreeMap::new(),
            vol_regime: quantlab_core::MarketVolRegime::Calm,
            ticks_processed: 0,
            created_at: started_at.clone(),
        };

        let shared_snap = Arc::new(RwLock::new(init_snap.clone()));
        let archived_ticks = Arc::new(RwLock::new(Vec::<Tick>::new()));
        let (cmd_tx, cmd_rx) = mpsc::channel::<SessionCommand>(64);
        let (stop_tx, stop_rx) = watch::channel(false);
        let (ws_tx, _) = broadcast::channel::<PaperWsEvent>(128);

        self.sessions.insert(
            id.clone(),
            LiveSessionHandle {
                snapshot: shared_snap.clone(),
                archived_ticks: archived_ticks.clone(),
                deploy_exec: exec_cfg.clone(),
                deploy_params: merged_params,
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
        let primary_alias_opt =
            (!extra_feed_specs.is_empty()).then(|| venue.provider_id().to_string());

        tokio::spawn(run_unified_session(UnifiedSessionInputs {
            session_id: id,
            symbol: primary_symbol,
            extra_symbols: Vec::new(),
            primary_alias: primary_alias_opt,
            extra_feed_specs,
            feed_source: effective_feed,
            resolution,
            schedules,
            tick_interval_ms: effective_tick_ms,
            start_price: req.start_price.max(0.01),
            adapter,
            alpaca_creds,
            ibkr_opt_cfg: (venue.is_ibkr() && req.capture_option_chain).then_some(ibkr_cfg),
            capture_option_chain: req.capture_option_chain,
            option_chain_provider: req.option_chain_provider.clone(),
            option_chain_interval_secs: req.option_chain_interval_secs,
            option_chain_endpoint_override: req.option_chain_endpoint_override.clone(),
            allow_loopback_overrides,
            runtime,
            meta_sleeves: Vec::new(),
            dynamic_sleeve_policy: quantlab_core::DynamicSleevePolicy::default(),
            indicators,
            consolidators,
            primitives,
            object_store,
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
            shared_snap,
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
