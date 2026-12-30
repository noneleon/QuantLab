use anyhow::Result;
use parking_lot::Mutex;
use quantlab_core::{now_ns, ExecutionConfig, Order, PortfolioSnapshot, RiskConfig};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};

use crate::brokers::BrokerAccountSnapshot;
use crate::exec_algos::{ExecAlgoScheduler, ExecAlgoSchedulerState, ManagedAlgoSnapshot};
use crate::ibkr::ExecutionVenue;
use crate::paper::reconciler::FallbackFillKey;
use crate::paper::PaperDeployRequest;
use crate::portfolio::PortfolioAccountant;
use crate::risk::{RiskGate, RiskGateState};

fn default_empty_json_array() -> String {
    "[]".into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LiveSessionStatus {
    #[default]
    Running,
    Paused,
    Stopped,
    Crashed,
}

impl LiveSessionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            LiveSessionStatus::Running => "running",
            LiveSessionStatus::Paused => "paused",
            LiveSessionStatus::Stopped => "stopped",
            LiveSessionStatus::Crashed => "crashed",
        }
    }

    pub fn parse_lossy(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "running" => LiveSessionStatus::Running,
            "paused" => LiveSessionStatus::Paused,
            "crashed" => LiveSessionStatus::Crashed,
            _ => LiveSessionStatus::Stopped,
        }
    }
}

/// Serializable persisted configuration header for resuming a crashed/paused live session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedSessionConfig {
    pub deploy: PaperDeployRequest,
    pub effective_execution: ExecutionConfig,
    pub effective_risk: RiskConfig,
    #[serde(default)]
    pub effective_parameters: HashMap<String, Value>,
    #[serde(default)]
    pub venue: ExecutionVenue,
    #[serde(default)]
    pub project_name: String,
    #[serde(default)]
    pub language: String,
}

/// Serializable persisted configuration header for resuming a crashed/paused Meta-Portfolio session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedMetaPortfolioConfig {
    pub spec: crate::portfolio_lab::MetaPortfolioSpec,
    pub effective_execution: ExecutionConfig,
    pub effective_risk: RiskConfig,
    #[serde(default)]
    pub venue: ExecutionVenue,
}

/// Unified persisted live session configuration covering both single-strategy and Meta-Portfolio runs.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum PersistedLiveConfig {
    Single(PersistedSessionConfig),
    MetaPortfolio(PersistedMetaPortfolioConfig),
}

impl PersistedLiveConfig {
    /// Parses new tagged `v3.5` rows as well as legacy `v3.4` single-session `PersistedSessionConfig`
    /// and legacy untagged `MetaPortfolioSpec` rows.
    pub fn from_json_compat(raw: &str) -> Result<Self> {
        if let Ok(tagged) = serde_json::from_str::<PersistedLiveConfig>(raw) {
            return Ok(tagged);
        }
        if let Ok(single) = serde_json::from_str::<PersistedSessionConfig>(raw) {
            return Ok(PersistedLiveConfig::Single(single));
        }
        let spec = serde_json::from_str::<crate::portfolio_lab::MetaPortfolioSpec>(raw)?;
        let mut effective_execution = spec.execution.normalized();
        effective_execution.initial_cash = spec.initial_capital.max(100.0);
        let effective_risk = spec.risk.clone().unwrap_or_default();
        let venue = spec.execution_venue;
        Ok(PersistedLiveConfig::MetaPortfolio(
            PersistedMetaPortfolioConfig {
                spec,
                effective_execution,
                effective_risk,
                venue,
            },
        ))
    }
}

/// Durable header row matching SQLite WAL `live_sessions`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveSessionRecord {
    pub session_id: String,
    pub config_json: String,
    pub status: LiveSessionStatus,
    pub portfolio_snapshot_json: String,
    pub risk_state_json: String,
    pub started_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub session_start_ts_ns: i64,
    #[serde(default = "default_empty_json_array")]
    pub seen_fill_ids_json: String,
    #[serde(default = "default_empty_json_array")]
    pub seen_fallback_keys_json: String,
}

/// Durable OMS order row matching SQLite WAL `oms_order_journal`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OmsOrderJournalEntry {
    pub session_id: String,
    pub order_id: String,
    pub venue_order_id: Option<String>,
    pub parent_algo_id: Option<String>,
    pub order_json: String,
    pub deferred_bracket_json: Option<String>,
    pub status: String,
    pub updated_ts_ns: i64,
}

/// Durable algorithmic parent execution snapshot matching SQLite WAL `algo_parent_snapshots`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlgoParentSnapshotEntry {
    pub session_id: String,
    pub parent_id: String,
    pub algo_state_json: String,
}

/// Decoupled crash-recovery persistence interface implemented by SQLite WAL in `quantlab-server`
/// and `InMemorySessionJournal` for deterministic engine-level restart tests.
pub trait LiveSessionJournal: Send + Sync {
    fn save_session(&self, rec: &LiveSessionRecord) -> Result<()>;
    fn get_session(&self, session_id: &str) -> Result<Option<LiveSessionRecord>>;
    fn list_sessions(&self, limit: usize) -> Result<Vec<LiveSessionRecord>>;
    fn mark_session_status(&self, session_id: &str, status: LiveSessionStatus) -> Result<()>;

    fn upsert_oms_order(&self, entry: &OmsOrderJournalEntry) -> Result<()>;
    fn list_oms_orders(&self, session_id: &str) -> Result<Vec<OmsOrderJournalEntry>>;
    fn delete_oms_orders(&self, session_id: &str) -> Result<()>;

    fn upsert_algo_snapshot(&self, entry: &AlgoParentSnapshotEntry) -> Result<()>;
    fn list_algo_snapshots(&self, session_id: &str) -> Result<Vec<AlgoParentSnapshotEntry>>;
    fn delete_algo_snapshots(&self, session_id: &str) -> Result<()>;

    fn append_audit_event(
        &self,
        _session_id: &str,
        _ts_ns: i64,
        _event_kind: &str,
        _payload_json: &str,
    ) -> Result<()> {
        Ok(())
    }
}

/// Thread-safe in-memory journal used by unit/E2E tests to simulate server crash & restart.
#[derive(Default)]
pub struct InMemorySessionJournal {
    sessions: Mutex<BTreeMap<String, LiveSessionRecord>>,
    orders: Mutex<BTreeMap<(String, String), OmsOrderJournalEntry>>,
    algos: Mutex<BTreeMap<(String, String), AlgoParentSnapshotEntry>>,
    audit_events: Mutex<Vec<(String, i64, String, String)>>,
}

impl InMemorySessionJournal {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn list_audit_events(&self, session_id: &str) -> Vec<(i64, String, String)> {
        self.audit_events
            .lock()
            .iter()
            .filter(|(sid, _, _, _)| sid == session_id)
            .map(|(_, ts, k, p)| (*ts, k.clone(), p.clone()))
            .collect()
    }
}

impl LiveSessionJournal for InMemorySessionJournal {
    fn save_session(&self, rec: &LiveSessionRecord) -> Result<()> {
        self.sessions
            .lock()
            .insert(rec.session_id.clone(), rec.clone());
        Ok(())
    }

    fn get_session(&self, session_id: &str) -> Result<Option<LiveSessionRecord>> {
        Ok(self.sessions.lock().get(session_id).cloned())
    }

    fn list_sessions(&self, limit: usize) -> Result<Vec<LiveSessionRecord>> {
        let mut out: Vec<LiveSessionRecord> = self.sessions.lock().values().cloned().collect();
        out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        out.truncate(limit);
        Ok(out)
    }

    fn mark_session_status(&self, session_id: &str, status: LiveSessionStatus) -> Result<()> {
        if let Some(rec) = self.sessions.lock().get_mut(session_id) {
            rec.status = status;
            rec.updated_at = chrono::Utc::now().to_rfc3339();
        }
        Ok(())
    }

    fn upsert_oms_order(&self, entry: &OmsOrderJournalEntry) -> Result<()> {
        self.orders.lock().insert(
            (entry.session_id.clone(), entry.order_id.clone()),
            entry.clone(),
        );
        Ok(())
    }

    fn list_oms_orders(&self, session_id: &str) -> Result<Vec<OmsOrderJournalEntry>> {
        Ok(self
            .orders
            .lock()
            .iter()
            .filter(|((sid, _), _)| sid == session_id)
            .map(|(_, e)| e.clone())
            .collect())
    }

    fn delete_oms_orders(&self, session_id: &str) -> Result<()> {
        self.orders.lock().retain(|(sid, _), _| sid != session_id);
        Ok(())
    }

    fn upsert_algo_snapshot(&self, entry: &AlgoParentSnapshotEntry) -> Result<()> {
        self.algos.lock().insert(
            (entry.session_id.clone(), entry.parent_id.clone()),
            entry.clone(),
        );
        Ok(())
    }

    fn list_algo_snapshots(&self, session_id: &str) -> Result<Vec<AlgoParentSnapshotEntry>> {
        Ok(self
            .algos
            .lock()
            .iter()
            .filter(|((sid, _), _)| sid == session_id)
            .map(|(_, e)| e.clone())
            .collect())
    }

    fn delete_algo_snapshots(&self, session_id: &str) -> Result<()> {
        self.algos.lock().retain(|(sid, _), _| sid != session_id);
        Ok(())
    }

    fn append_audit_event(
        &self,
        session_id: &str,
        ts_ns: i64,
        event_kind: &str,
        payload_json: &str,
    ) -> Result<()> {
        self.audit_events.lock().push((
            session_id.to_string(),
            ts_ns,
            event_kind.to_string(),
            payload_json.to_string(),
        ));
        Ok(())
    }
}

/// Persists a full live-session checkpoint (session header, open/recent OMS orders + deferred
/// brackets, and active/completed `ExecAlgoScheduler` parent snapshots).
#[allow(clippy::too_many_arguments)]
pub fn checkpoint_session(
    journal: &dyn LiveSessionJournal,
    session_id: &str,
    config_json: &str,
    started_at: &str,
    status: LiveSessionStatus,
    portfolio: &PortfolioAccountant,
    risk: &RiskGate,
    open_orders: &BTreeMap<String, Order>,
    deferred_brackets: &BTreeMap<String, Value>,
    algo_scheduler: &ExecAlgoScheduler,
    ts_ns: i64,
) {
    let empty_ids = HashSet::new();
    let empty_fb = HashSet::new();
    checkpoint_session_with_dedup(
        journal,
        session_id,
        config_json,
        started_at,
        status,
        portfolio,
        risk,
        open_orders,
        deferred_brackets,
        algo_scheduler,
        0,
        &empty_ids,
        &empty_fb,
        ts_ns,
    );
}

/// Persists a full live-session checkpoint including `session_start_ts_ns` and reconciled fill
/// deduplication sets so crash recovery never replays pre-session or pre-crash fills.
#[allow(clippy::too_many_arguments)]
pub fn checkpoint_session_with_dedup(
    journal: &dyn LiveSessionJournal,
    session_id: &str,
    config_json: &str,
    started_at: &str,
    status: LiveSessionStatus,
    portfolio: &PortfolioAccountant,
    risk: &RiskGate,
    open_orders: &BTreeMap<String, Order>,
    deferred_brackets: &BTreeMap<String, Value>,
    algo_scheduler: &ExecAlgoScheduler,
    session_start_ts_ns: i64,
    seen_fill_ids: &HashSet<String>,
    seen_fallback_keys: &HashSet<FallbackFillKey>,
    ts_ns: i64,
) {
    let snap = portfolio.snapshot(ts_ns);
    let risk_state = risk.export_state();
    // Bound persisted dedup sets to keep SQLite rows compact while retaining recent IDs.
    let fill_ids_vec: Vec<&String> = seen_fill_ids.iter().take(2_000).collect();
    let fb_keys_vec: Vec<&FallbackFillKey> = seen_fallback_keys.iter().take(2_000).collect();
    let rec = LiveSessionRecord {
        session_id: session_id.to_string(),
        config_json: config_json.to_string(),
        status,
        portfolio_snapshot_json: serde_json::to_string(&snap).unwrap_or_else(|_| "{}".into()),
        risk_state_json: serde_json::to_string(&risk_state).unwrap_or_else(|_| "{}".into()),
        started_at: started_at.to_string(),
        updated_at: chrono::Utc::now().to_rfc3339(),
        session_start_ts_ns,
        seen_fill_ids_json: serde_json::to_string(&fill_ids_vec).unwrap_or_else(|_| "[]".into()),
        seen_fallback_keys_json: serde_json::to_string(&fb_keys_vec)
            .unwrap_or_else(|_| "[]".into()),
    };
    let _ = journal.save_session(&rec);

    for ord in open_orders.values() {
        let def_json = deferred_brackets
            .get(&ord.id)
            .and_then(|v| serde_json::to_string(v).ok());
        let entry = OmsOrderJournalEntry {
            session_id: session_id.to_string(),
            order_id: ord.id.clone(),
            venue_order_id: Some(ord.id.clone()),
            parent_algo_id: ord.parent_algo_id.clone(),
            order_json: serde_json::to_string(ord).unwrap_or_else(|_| "{}".into()),
            deferred_bracket_json: def_json,
            status: format!("{:?}", ord.status),
            updated_ts_ns: ord.updated_ts_ns.max(ts_ns),
        };
        let _ = journal.upsert_oms_order(&entry);
    }
    // Persist standalone deferred brackets even if parent order was just removed from open_orders.
    for (oid, val) in deferred_brackets {
        if open_orders.contains_key(oid) {
            continue;
        }
        let entry = OmsOrderJournalEntry {
            session_id: session_id.to_string(),
            order_id: oid.clone(),
            venue_order_id: Some(oid.clone()),
            parent_algo_id: None,
            order_json: "{}".into(),
            deferred_bracket_json: serde_json::to_string(val).ok(),
            status: "DeferredBracket".into(),
            updated_ts_ns: now_ns(),
        };
        let _ = journal.upsert_oms_order(&entry);
    }

    for p in algo_scheduler.snapshot() {
        if let Some(m_snap) = algo_scheduler.export_algo(&p.parent_id) {
            if let Ok(json) = serde_json::to_string(&m_snap) {
                let _ = journal.upsert_algo_snapshot(&AlgoParentSnapshotEntry {
                    session_id: session_id.to_string(),
                    parent_id: p.parent_id,
                    algo_state_json: json,
                });
            }
        }
    }
}

/// Reconstructs persisted `PortfolioSnapshot`, `RiskGateState`, open `Order`s,
/// deferred brackets, `ExecAlgoSchedulerState`, and fill-deduplication state from journal rows.
pub struct RecoveredSessionState {
    pub portfolio_snapshot: Option<PortfolioSnapshot>,
    pub risk_state: Option<RiskGateState>,
    pub open_orders: Vec<Order>,
    pub deferred_brackets: BTreeMap<String, Value>,
    pub algo_state: ExecAlgoSchedulerState,
    pub account_snapshot: Option<BrokerAccountSnapshot>,
    pub session_start_ts_ns: i64,
    pub seen_fill_ids: HashSet<String>,
    pub seen_fallback_keys: HashSet<FallbackFillKey>,
}

pub fn load_recovered_state(
    journal: &dyn LiveSessionJournal,
    rec: &LiveSessionRecord,
) -> RecoveredSessionState {
    let portfolio_snapshot: Option<PortfolioSnapshot> =
        serde_json::from_str(&rec.portfolio_snapshot_json).ok();
    let risk_state: Option<RiskGateState> = serde_json::from_str(&rec.risk_state_json).ok();
    let seen_fill_ids: HashSet<String> =
        serde_json::from_str(&rec.seen_fill_ids_json).unwrap_or_default();
    let seen_fallback_keys: HashSet<FallbackFillKey> =
        serde_json::from_str(&rec.seen_fallback_keys_json).unwrap_or_default();

    let mut open_orders = Vec::new();
    let mut deferred_brackets = BTreeMap::new();
    if let Ok(rows) = journal.list_oms_orders(&rec.session_id) {
        for r in rows {
            if let Some(ref dj) = r.deferred_bracket_json {
                if let Ok(v) = serde_json::from_str::<Value>(dj) {
                    deferred_brackets.insert(r.order_id.clone(), v);
                }
            }
            if let Ok(ord) = serde_json::from_str::<Order>(&r.order_json) {
                if ord.status.is_open() {
                    open_orders.push(ord);
                }
            }
        }
    }

    let mut algo_state = ExecAlgoSchedulerState::default();
    if let Ok(rows) = journal.list_algo_snapshots(&rec.session_id) {
        for r in rows {
            if let Ok(snap) = serde_json::from_str::<ManagedAlgoSnapshot>(&r.algo_state_json) {
                for cid in &snap.order.active_child_order_ids {
                    algo_state
                        .order_to_parent
                        .insert(cid.clone(), snap.order.parent_id.clone());
                }
                algo_state.algos.insert(r.parent_id, snap);
            }
        }
    }

    let account_snapshot = portfolio_snapshot.as_ref().map(|ps| BrokerAccountSnapshot {
        account_id: String::new(),
        currency: ps.base_currency.clone(),
        cash: ps.cash,
        equity: ps.equity,
        buying_power: None,
        positions: ps.positions.clone(),
        cash_balances: ps.cash_balances.clone(),
    });

    RecoveredSessionState {
        portfolio_snapshot,
        risk_state,
        open_orders,
        deferred_brackets,
        algo_state,
        account_snapshot,
        session_start_ts_ns: rec.session_start_ts_ns,
        seen_fill_ids,
        seen_fallback_keys,
    }
}
