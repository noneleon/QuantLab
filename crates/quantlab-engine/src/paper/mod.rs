pub mod broker_events;
pub mod deploy;
pub mod deploy_meta;
pub mod dispatcher;
pub mod engine_loop;
pub mod journal;
pub mod market_mux;
pub mod market_packet;
pub mod reconciler;
pub mod strategy_eval;
pub mod types;

pub mod engine {
    pub use super::engine_loop::*;
    pub use super::market_mux::*;
}

#[cfg(test)]
mod tests;

use anyhow::{anyhow, Result};
use dashmap::DashMap;
use parking_lot::RwLock;
use quantlab_core::{
    now_ns, ExecutionConfig, LatencyReport, LogEntry, Resolution, RiskConfig, StrategyLanguage,
    SymbolPropertiesRegistry, Tick,
};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};

use crate::alerting::{AlertDispatcher, AlertEvent, AlertSeverity};
use crate::brokers::{OsKeyringVault, SecretVault};
use crate::portfolio::PortfolioAccountant;
use crate::reconcile::{save_session_archive, LiveSessionArchive};

pub use dispatcher::{
    dispatch_live_order_event, evaluate_strategy_on_option_chain, evaluate_strategy_on_tick,
    execute_broker_action_queue, route_broker_order,
};
pub use engine_loop::{run_unified_session, UnifiedSessionInputs};
pub use journal::{
    checkpoint_session, checkpoint_session_with_dedup, load_recovered_state,
    AlgoParentSnapshotEntry, InMemorySessionJournal, LiveSessionJournal, LiveSessionRecord,
    LiveSessionStatus, OmsOrderJournalEntry, PersistedLiveConfig, PersistedMetaPortfolioConfig,
    PersistedSessionConfig,
};
pub use market_mux::{
    resolve_effective_feed, spawn_public_market_feed, spawn_public_market_feed_tagged,
    ExtraVenueFeedSpec, MetaSleeveRuntime,
};
pub(crate) use market_mux::{run_sim_tick_feed, synthesize_l2_book};
pub use reconciler::{
    check_fill_slippage_guard, emit_throttle_alert, funding_bucket_8h, is_new_broker_fill,
    is_perp_venue_or_symbol, push_archived_tick, push_broker_order_ring,
    synthesize_or_update_order_from_fill, trim_logs, FallbackFillKey, LiveFundingTracker,
    MAX_LIVE_EVENT_CHAIN_DEPTH, SESSION_CLOCK_SKEW_NS,
};
pub use types::{
    ManualOrderRequest, ObjectStorePersistFn, PaperDeployRequest, PaperSessionSnapshot,
    PaperWsEvent, SessionCommand, DEFAULT_MAX_ACTIVE_PAPER_SESSIONS,
    DEFAULT_MAX_RETAINED_STOPPED_SESSIONS,
};

pub(super) struct LiveSessionHandle {
    pub snapshot: Arc<RwLock<PaperSessionSnapshot>>,
    pub archived_ticks: Arc<RwLock<Vec<Tick>>>,
    pub deploy_exec: ExecutionConfig,
    pub deploy_params: HashMap<String, Value>,
    pub cmd_tx: mpsc::Sender<SessionCommand>,
    pub stop_tx: watch::Sender<bool>,
    pub ws_tx: broadcast::Sender<PaperWsEvent>,
}

pub struct PaperEngineManager {
    pub(super) sessions: DashMap<String, LiveSessionHandle>,
    pub(super) persist_store: Option<ObjectStorePersistFn>,
    pub(super) journal: Option<Arc<dyn LiveSessionJournal>>,
    pub(super) vault: Arc<dyn SecretVault>,
    pub(super) alert_dispatcher: Option<AlertDispatcher>,
    pub(super) archive_data_root: Option<PathBuf>,
    pub(super) allow_loopback_overrides: bool,
    pub(super) max_active_sessions: usize,
    pub(super) max_retained_stopped: usize,
    pub(super) reconcile_interval: Duration,
}

impl Default for PaperEngineManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PaperEngineManager {
    pub fn new() -> Self {
        let max_active = std::env::var("QUANTLAB_MAX_PAPER_SESSIONS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| (1..=64).contains(&n))
            .unwrap_or(DEFAULT_MAX_ACTIVE_PAPER_SESSIONS);
        Self {
            sessions: DashMap::new(),
            persist_store: None,
            journal: None,
            vault: Arc::new(OsKeyringVault::new()),
            alert_dispatcher: None,
            archive_data_root: None,
            allow_loopback_overrides: false,
            max_active_sessions: max_active,
            max_retained_stopped: DEFAULT_MAX_RETAINED_STOPPED_SESSIONS,
            reconcile_interval: Duration::from_secs(15),
        }
    }

    pub fn with_object_store_sink(mut self, sink: ObjectStorePersistFn) -> Self {
        self.persist_store = Some(sink);
        self
    }

    pub fn with_session_journal(mut self, journal: Arc<dyn LiveSessionJournal>) -> Self {
        self.journal = Some(journal);
        self
    }

    pub fn with_secret_vault(mut self, vault: Arc<dyn SecretVault>) -> Self {
        self.vault = vault;
        self
    }

    pub fn with_alert_dispatcher(mut self, dispatcher: AlertDispatcher) -> Self {
        self.alert_dispatcher = Some(dispatcher);
        self
    }

    pub fn with_archive_data_root(mut self, data_root: PathBuf) -> Self {
        self.archive_data_root = Some(data_root);
        self
    }

    pub fn with_loopback_overrides(mut self, allowed: bool) -> Self {
        self.allow_loopback_overrides = allowed;
        self
    }

    pub fn with_max_active_sessions(mut self, max_active: usize) -> Self {
        self.max_active_sessions = max_active.max(1);
        self
    }

    pub fn with_reconcile_interval(mut self, interval: Duration) -> Self {
        self.reconcile_interval = interval.max(Duration::from_millis(20));
        self
    }

    /// Scans the durable journal on server startup, transitions orphaned `Running` sessions to
    /// `Crashed`, and mounts them into memory so the UI surfaces `Recover & Resume` / `Flatten Orphans`.
    pub fn recover_on_startup(&self) -> Vec<LiveSessionRecord> {
        let Some(ref j) = self.journal else {
            return Vec::new();
        };
        let Ok(rows) = j.list_sessions(64) else {
            return Vec::new();
        };
        let mut crashed = Vec::new();
        for mut rec in rows {
            if matches!(
                rec.status,
                LiveSessionStatus::Running | LiveSessionStatus::Crashed
            ) {
                let _ = j.mark_session_status(&rec.session_id, LiveSessionStatus::Crashed);
                rec.status = LiveSessionStatus::Crashed;
                let recovered = load_recovered_state(j.as_ref(), &rec);
                if let Ok(live_cfg) = PersistedLiveConfig::from_json_compat(&rec.config_json) {
                    let (
                        project_id,
                        project_name,
                        lang,
                        symbol,
                        venue,
                        feed_source,
                        resolution,
                        tick_interval_ms,
                        effective_exec,
                        effective_risk,
                        effective_params,
                        dms_secs,
                    ) = match live_cfg {
                        PersistedLiveConfig::Single(cfg) => {
                            let dms = cfg
                                .deploy
                                .cancel_on_disconnect_timeout_secs
                                .or(cfg.effective_execution.cancel_on_disconnect_timeout_secs);
                            (
                                cfg.deploy.project_id.clone(),
                                cfg.project_name.clone(),
                                match cfg.language.as_str() {
                                    "python" => StrategyLanguage::Python,
                                    _ => StrategyLanguage::Rhai,
                                },
                                cfg.deploy.symbol.clone(),
                                cfg.venue,
                                cfg.deploy.feed_source,
                                cfg.deploy.resolution.unwrap_or(Resolution::Minute),
                                cfg.deploy.tick_interval_ms,
                                cfg.effective_execution,
                                cfg.effective_risk,
                                cfg.effective_parameters,
                                dms,
                            )
                        }
                        PersistedLiveConfig::MetaPortfolio(mcfg) => {
                            let syms: Vec<String> = mcfg
                                .spec
                                .components
                                .iter()
                                .map(|c| {
                                    let s = c.symbol.trim().to_uppercase();
                                    if s.is_empty() {
                                        "SPY".into()
                                    } else {
                                        s
                                    }
                                })
                                .collect();
                            let dms = mcfg.effective_execution.cancel_on_disconnect_timeout_secs;
                            (
                                mcfg.spec.id.clone(),
                                format!("Meta: {}", mcfg.spec.name),
                                StrategyLanguage::Rhai,
                                syms.join(","),
                                mcfg.venue,
                                mcfg.spec.feed_source,
                                Resolution::Minute,
                                150,
                                mcfg.effective_execution,
                                mcfg.effective_risk,
                                HashMap::new(),
                                dms,
                            )
                        }
                    };
                    let portfolio_snap = recovered.portfolio_snapshot.unwrap_or_else(|| {
                        let syms =
                            SymbolPropertiesRegistry::new(&effective_exec.base_currency, None);
                        PortfolioAccountant::with_config(
                            effective_exec.initial_cash,
                            effective_exec.account_type,
                            syms,
                        )
                        .with_margin_model(
                            effective_exec.margin_model,
                            effective_exec.collateral_haircuts.clone(),
                        )
                        .snapshot(now_ns())
                    });
                    let init_snap = PaperSessionSnapshot {
                        id: rec.session_id.clone(),
                        project_id,
                        project_name,
                        language: lang,
                        symbol,
                        execution_venue: venue,
                        feed_source,
                        resolution,
                        tick_interval_ms,
                        running: false,
                        kill_switch_active: effective_risk.kill_switch_active,
                        broker_connected: false,
                        broker_account: None,
                        broker_endpoint: None,
                        broker_server_version: None,
                        order_transport: String::new(),
                        ws_order_rtt_us: 0.0,
                        cancel_on_disconnect_timeout_secs: dms_secs,
                        recovered_from_crash: true,
                        persisted_status: Some(LiveSessionStatus::Crashed),
                        risk_config: effective_risk,
                        portfolio: portfolio_snap,
                        last_tick: None,
                        orderbook: None,
                        microstructure: None,
                        open_orders: recovered.open_orders,
                        recent_orders: Vec::new(),
                        recent_fills: Vec::new(),
                        algo_orders: recovered
                            .algo_state
                            .algos
                            .values()
                            .map(|s| s.order.clone())
                            .collect(),
                        logs: vec![LogEntry {
                            ts_ns: now_ns(),
                            level: "WARN".into(),
                            message: format!(
                                "Session {} detected as interrupted on startup; choose Recover & Resume or Cancel Orphans & Flatten.",
                                rec.session_id
                            ),
                        }],
                        latency: LatencyReport::default(),
                        drawdown_pct: 0.0,
                        ws_reconnect_count: 0,
                        sleeve_weights: std::collections::BTreeMap::new(),
                        vol_regime: quantlab_core::MarketVolRegime::Calm,
                        ticks_processed: 0,
                        created_at: rec.started_at.clone(),
                    };
                    let (cmd_tx, _cmd_rx) = mpsc::channel(4);
                    let (stop_tx, _stop_rx) = watch::channel(true);
                    let (ws_tx, _) = broadcast::channel(16);
                    self.sessions.insert(
                        rec.session_id.clone(),
                        LiveSessionHandle {
                            snapshot: Arc::new(RwLock::new(init_snap)),
                            archived_ticks: Arc::new(RwLock::new(Vec::new())),
                            deploy_exec: effective_exec,
                            deploy_params: effective_params,
                            cmd_tx,
                            stop_tx,
                            ws_tx,
                        },
                    );
                }
                crashed.push(rec);
            }
        }
        crashed
    }

    pub fn list_persisted_sessions(&self) -> Vec<LiveSessionRecord> {
        self.journal
            .as_ref()
            .and_then(|j| j.list_sessions(64).ok())
            .unwrap_or_default()
    }

    pub fn build_session_archive(&self, id: &str) -> Result<LiveSessionArchive> {
        let handle = self
            .sessions
            .get(id)
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        let snap = handle.snapshot.read().clone();
        let ticks = handle.archived_ticks.read().clone();
        let live_pnl = snap.portfolio.equity - handle.deploy_exec.initial_cash;
        Ok(LiveSessionArchive {
            session_id: snap.id,
            project_id: snap.project_id,
            project_name: snap.project_name,
            symbol: snap.symbol,
            venue: snap.execution_venue.label().to_string(),
            resolution: snap.resolution,
            parameters: handle.deploy_params.clone(),
            execution: handle.deploy_exec.clone(),
            risk: snap.risk_config,
            ticks,
            orders: snap.recent_orders,
            fills: snap.recent_fills,
            live_pnl,
            live_fees: snap.portfolio.total_fees,
            live_latency: snap.latency,
            created_at: snap.created_at,
        })
    }

    pub(super) fn prune_stopped_history(&self) {
        let mut stopped: Vec<(String, String)> = self
            .sessions
            .iter()
            .filter_map(|e| {
                let snap = e.value().snapshot.read();
                if !snap.running {
                    Some((e.key().clone(), snap.created_at.clone()))
                } else {
                    None
                }
            })
            .collect();
        if stopped.len() <= self.max_retained_stopped {
            return;
        }
        stopped.sort_by(|a, b| a.1.cmp(&b.1));
        let excess = stopped.len() - self.max_retained_stopped;
        for (old_id, _) in stopped.into_iter().take(excess) {
            self.sessions.remove(&old_id);
        }
    }

    pub fn list(&self) -> Vec<PaperSessionSnapshot> {
        let mut out: Vec<PaperSessionSnapshot> = self
            .sessions
            .iter()
            .map(|e| e.value().snapshot.read().clone())
            .collect();
        out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        out
    }

    pub fn get(&self, id: &str) -> Result<PaperSessionSnapshot> {
        self.sessions
            .get(id)
            .map(|e| e.value().snapshot.read().clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))
    }

    pub fn subscribe(&self, id: &str) -> Result<broadcast::Receiver<PaperWsEvent>> {
        self.sessions
            .get(id)
            .map(|e| e.value().ws_tx.subscribe())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))
    }

    pub async fn submit_manual_order(&self, id: &str, req: ManualOrderRequest) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::ManualOrder(req))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn submit_manual_algo(
        &self,
        id: &str,
        spec: quantlab_core::AlgoOrderSpec,
    ) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::ManualAlgoOrder(spec))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn cancel_order(&self, id: &str, order_id: String) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::CancelOrder(order_id))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn cancel_algo(&self, id: &str, parent_id: String) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::CancelAlgo(parent_id))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn set_kill_switch(&self, id: &str, active: bool) -> Result<()> {
        let (tx, sym) = self
            .sessions
            .get(id)
            .map(|e| {
                (
                    e.value().cmd_tx.clone(),
                    e.value().snapshot.read().symbol.clone(),
                )
            })
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::SetKillSwitch(active))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))?;
        if active {
            if let Some(disp) = &self.alert_dispatcher {
                disp.emit(AlertEvent::new(
                    format!("kill:{id}"),
                    "kill_switch",
                    AlertSeverity::Critical,
                    "Kill Switch Activated",
                    format!(
                        "Kill switch engaged on session {id} ({sym}); cancelling orders and flattening positions."
                    ),
                    Some(id.to_string()),
                ));
            }
        }
        Ok(())
    }

    pub async fn update_risk(&self, id: &str, cfg: RiskConfig) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::UpdateRisk(cfg))
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn cancel_all(&self, id: &str) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::CancelAll)
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn force_reconcile(&self, id: &str) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
        tx.send(SessionCommand::ForceReconcile)
            .await
            .map_err(|_| anyhow!("Execution session is no longer active"))
    }

    pub async fn force_reconcile_all_running(&self) -> usize {
        let senders: Vec<mpsc::Sender<SessionCommand>> = self
            .sessions
            .iter()
            .filter_map(|e| {
                let running = e.value().snapshot.read().running;
                running.then(|| e.value().cmd_tx.clone())
            })
            .collect();
        let mut count = 0usize;
        for tx in senders {
            if tx.send(SessionCommand::ForceReconcile).await.is_ok() {
                count += 1;
            }
        }
        count
    }

    pub async fn stop(&self, id: &str) -> Result<()> {
        let (stop_tx, cmd_tx, snap_arc) = {
            let entry = self
                .sessions
                .get(id)
                .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
            (
                entry.value().stop_tx.clone(),
                entry.value().cmd_tx.clone(),
                entry.value().snapshot.clone(),
            )
        };
        let _ = stop_tx.send(true);
        let _ = cmd_tx.send(SessionCommand::Stop).await;
        for _ in 0..25 {
            if !snap_arc.read().running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if let Some(ref j) = self.journal {
            let _ = j.mark_session_status(id, LiveSessionStatus::Stopped);
        }
        if let Some(root) = &self.archive_data_root {
            if let Ok(arch) = self.build_session_archive(id) {
                let _ = save_session_archive(root, &arch);
            }
        }
        Ok(())
    }

    pub fn delete_stopped(&self, id: &str) -> Result<()> {
        {
            let entry = self
                .sessions
                .get(id)
                .ok_or_else(|| anyhow!("Execution session not found: {id}"))?;
            if entry.value().snapshot.read().running {
                return Err(anyhow!(
                    "Cannot delete active execution session {id}; stop the session first"
                ));
            }
        }
        self.sessions.remove(id);
        Ok(())
    }
}
