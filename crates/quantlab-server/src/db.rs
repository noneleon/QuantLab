use anyhow::{anyhow, Context, Result};
use parking_lot::Mutex;
use quantlab_core::RiskConfig;
use quantlab_engine::{BacktestRunRecord, IbkrConfig, OptimizationResult};
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestSummaryItem {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub language: String,
    pub dataset_name: String,
    pub provenance: String,
    pub status: String,
    pub created_at: String,
    pub total_return_pct: f64,
    pub sharpe_ratio: f64,
    pub max_drawdown_pct: f64,
    pub total_trades: usize,
    pub p50_us: f64,
    pub p99_us: f64,
    pub events_per_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectStoreItem {
    pub key: String,
    pub value: String,
    pub updated_at: String,
}

const READ_POOL_SIZE: usize = 4;

/// WAL-backed SQLite platform database with a single writer connection and a
/// round-robin pool of read-only connections so concurrent reads never contend
/// with backtest/optimization/object-store writes.
pub struct PlatformDb {
    write_conn: Mutex<Connection>,
    read_pool: Vec<Mutex<Connection>>,
    read_idx: AtomicUsize,
}

impl PlatformDb {
    pub fn open(data_root: &Path) -> Result<Self> {
        fs::create_dir_all(data_root)?;
        let db_path = data_root.join("quantlab.sqlite");
        let conn = Connection::open(&db_path)
            .with_context(|| format!("open platform db {}", db_path.display()))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA busy_timeout=5000;
             CREATE TABLE IF NOT EXISTS backtests (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                project_name TEXT NOT NULL,
                language TEXT NOT NULL,
                dataset_name TEXT NOT NULL,
                provenance TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                total_return_pct REAL NOT NULL,
                sharpe_ratio REAL NOT NULL,
                max_drawdown_pct REAL NOT NULL,
                total_trades INTEGER NOT NULL,
                p50_us REAL NOT NULL,
                p99_us REAL NOT NULL,
                events_per_sec REAL NOT NULL,
                payload_json TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_backtests_created_at ON backtests(created_at DESC);
             CREATE TABLE IF NOT EXISTS optimizations (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                payload_json TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_optimizations_created_at ON optimizations(created_at DESC);
             CREATE TABLE IF NOT EXISTS object_store (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS credential_profiles (
                id TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                provider TEXT NOT NULL,
                is_testnet INTEGER NOT NULL DEFAULT 1,
                account_hint TEXT NOT NULL DEFAULT '',
                has_api_key INTEGER NOT NULL DEFAULT 0,
                has_api_secret INTEGER NOT NULL DEFAULT 0,
                has_passphrase INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS meta_portfolios (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                created_at TEXT NOT NULL,
                payload_json TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_meta_portfolios_created_at ON meta_portfolios(created_at DESC);
             CREATE TABLE IF NOT EXISTS live_sessions (
                session_id TEXT PRIMARY KEY,
                config_json TEXT NOT NULL,
                status TEXT NOT NULL,
                portfolio_snapshot_json TEXT NOT NULL,
                risk_state_json TEXT NOT NULL,
                started_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                session_start_ts_ns INTEGER NOT NULL DEFAULT 0,
                seen_fill_ids_json TEXT NOT NULL DEFAULT '[]',
                seen_fallback_keys_json TEXT NOT NULL DEFAULT '[]'
             );
             CREATE INDEX IF NOT EXISTS idx_live_sessions_status ON live_sessions(status, updated_at DESC);
             CREATE TABLE IF NOT EXISTS oms_order_journal (
                session_id TEXT NOT NULL,
                order_id TEXT NOT NULL,
                venue_order_id TEXT,
                parent_algo_id TEXT,
                order_json TEXT NOT NULL,
                deferred_bracket_json TEXT,
                status TEXT NOT NULL,
                updated_ts_ns INTEGER NOT NULL,
                PRIMARY KEY (session_id, order_id)
             );
             CREATE TABLE IF NOT EXISTS algo_parent_snapshots (
                session_id TEXT NOT NULL,
                parent_id TEXT NOT NULL,
                algo_state_json TEXT NOT NULL,
                PRIMARY KEY (session_id, parent_id)
             );
             CREATE TABLE IF NOT EXISTS oms_audit_chain (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                ts_ns INTEGER NOT NULL,
                event_kind TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                prev_hash TEXT NOT NULL,
                sha256_hash TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_audit_session_seq ON oms_audit_chain (session_id, seq);",
        )?;
        // Seamless idempotent migration for pre-v3.4.0.1 SQLite WAL databases.
        for ddl in [
            "ALTER TABLE live_sessions ADD COLUMN session_start_ts_ns INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE live_sessions ADD COLUMN seen_fill_ids_json TEXT NOT NULL DEFAULT '[]'",
            "ALTER TABLE live_sessions ADD COLUMN seen_fallback_keys_json TEXT NOT NULL DEFAULT '[]'",
        ] {
            let _ = conn.execute(ddl, []);
        }

        let mut read_pool = Vec::with_capacity(READ_POOL_SIZE);
        for _ in 0..READ_POOL_SIZE {
            let rconn = Connection::open_with_flags(
                &db_path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .with_context(|| format!("open platform read db {}", db_path.display()))?;
            let _ = rconn.execute_batch("PRAGMA query_only=ON; PRAGMA busy_timeout=5000;");
            read_pool.push(Mutex::new(rconn));
        }

        Ok(Self {
            write_conn: Mutex::new(conn),
            read_pool,
            read_idx: AtomicUsize::new(0),
        })
    }

    fn read_conn(&self) -> parking_lot::MutexGuard<'_, Connection> {
        let idx = self.read_idx.fetch_add(1, Ordering::Relaxed) % self.read_pool.len();
        self.read_pool[idx].lock()
    }

    pub fn save_backtest(&self, rec: &BacktestRunRecord) -> Result<()> {
        let payload = serde_json::to_string(rec)?;
        let lang = rec.language.as_str();
        let prov = serde_json::to_string(&rec.provenance)?
            .trim_matches('"')
            .to_string();
        let status = serde_json::to_string(&rec.status)?
            .trim_matches('"')
            .to_string();
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO backtests (
                id, project_id, project_name, language, dataset_name, provenance, status,
                created_at, total_return_pct, sharpe_ratio, max_drawdown_pct, total_trades,
                p50_us, p99_us, events_per_sec, payload_json
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
            params![
                rec.id,
                rec.project_id,
                rec.project_name,
                lang,
                rec.dataset_name,
                prov,
                status,
                rec.created_at,
                rec.metrics.total_return_pct,
                rec.metrics.sharpe_ratio,
                rec.metrics.max_drawdown_pct,
                rec.metrics.total_trades as i64,
                rec.latency.p50_us,
                rec.latency.p99_us,
                rec.latency.events_per_sec,
                payload,
            ],
        )?;
        Ok(())
    }

    pub fn list_backtests(&self, limit: usize) -> Result<Vec<BacktestSummaryItem>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT id, project_id, project_name, language, dataset_name, provenance, status,
                    created_at, total_return_pct, sharpe_ratio, max_drawdown_pct, total_trades,
                    p50_us, p99_us, events_per_sec
             FROM backtests ORDER BY created_at DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], |r| {
            Ok(BacktestSummaryItem {
                id: r.get(0)?,
                project_id: r.get(1)?,
                project_name: r.get(2)?,
                language: r.get(3)?,
                dataset_name: r.get(4)?,
                provenance: r.get(5)?,
                status: r.get(6)?,
                created_at: r.get(7)?,
                total_return_pct: r.get(8)?,
                sharpe_ratio: r.get(9)?,
                max_drawdown_pct: r.get(10)?,
                total_trades: r.get::<_, i64>(11)? as usize,
                p50_us: r.get(12)?,
                p99_us: r.get(13)?,
                events_per_sec: r.get(14)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn get_backtest(&self, id: &str) -> Result<BacktestRunRecord> {
        let payload: String = {
            let conn = self.read_conn();
            conn.query_row(
                "SELECT payload_json FROM backtests WHERE id = ?1",
                params![id],
                |r| r.get(0),
            )
            .map_err(|_| anyhow!("Backtest not found: {id}"))?
        };
        let mut rec: BacktestRunRecord = serde_json::from_str(&payload)?;
        // Auto-backfill derived analytics on legacy backtest records from earlier schema versions
        if rec.round_trips.is_empty() && !rec.fills.is_empty() {
            rec.round_trips = quantlab_engine::analytics::extract_round_trips(&rec.fills);
            rec.metrics.closed_trades = rec.round_trips.len();
        }
        if rec.monthly_returns.is_empty() && rec.equity_curve.len() >= 2 {
            rec.monthly_returns =
                quantlab_engine::analytics::compute_monthly_returns(&rec.equity_curve);
        }
        if rec.rolling_metrics.is_empty() && rec.equity_curve.len() > 45 {
            rec.rolling_metrics =
                quantlab_engine::analytics::compute_rolling_metrics(&rec.equity_curve, 40);
        }
        Ok(rec)
    }

    pub fn delete_backtest(&self, id: &str) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute("DELETE FROM backtests WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn save_optimization(&self, res: &OptimizationResult) -> Result<()> {
        let payload = serde_json::to_string(res)?;
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO optimizations (id, project_id, created_at, payload_json)
             VALUES (?1, ?2, ?3, ?4)",
            params![res.id, res.project_id, res.created_at, payload],
        )?;
        Ok(())
    }

    pub fn list_optimizations(&self) -> Result<Vec<OptimizationResult>> {
        let raw_payloads: Vec<String> = {
            let conn = self.read_conn();
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM optimizations ORDER BY created_at DESC LIMIT 50",
            )?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            out
        };
        let mut out = Vec::with_capacity(raw_payloads.len());
        for raw in raw_payloads {
            if let Ok(parsed) = serde_json::from_str::<OptimizationResult>(&raw) {
                out.push(parsed);
            }
        }
        Ok(out)
    }

    pub fn load_object_store_map(&self) -> Result<HashMap<String, String>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare("SELECT key, value FROM object_store")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut map = HashMap::new();
        for r in rows {
            let (k, v) = r?;
            map.insert(k, v);
        }
        Ok(map)
    }

    pub fn list_object_store(&self) -> Result<Vec<ObjectStoreItem>> {
        let conn = self.read_conn();
        let mut stmt = conn
            .prepare("SELECT key, value, updated_at FROM object_store ORDER BY updated_at DESC")?;
        let rows = stmt.query_map([], |r| {
            Ok(ObjectStoreItem {
                key: r.get(0)?,
                value: r.get(1)?,
                updated_at: r.get(2)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn set_object_store(&self, key: &str, value: &str) -> Result<ObjectStoreItem> {
        let updated_at = chrono::Utc::now().to_rfc3339();
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT INTO object_store (key, value, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            params![key, value, updated_at],
        )?;
        Ok(ObjectStoreItem {
            key: key.to_string(),
            value: value.to_string(),
            updated_at,
        })
    }

    /// Atomically upserts only the dirty keys modified by a backtest/session inside a single
    /// transaction, leaving all untouched keys unaffected by concurrent runs.
    pub fn upsert_object_store_keys(&self, entries: &[(String, String)]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let updated_at = chrono::Utc::now().to_rfc3339();
        let mut conn = self.write_conn.lock();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO object_store (key, value, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            )?;
            for (k, v) in entries {
                stmt.execute(params![k, v, updated_at])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn delete_object_store(&self, key: &str) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute("DELETE FROM object_store WHERE key = ?1", params![key])?;
        Ok(())
    }

    pub fn get_default_risk(&self) -> RiskConfig {
        let conn = self.read_conn();
        conn.query_row(
            "SELECT value_json FROM settings WHERE key = 'default_risk'",
            [],
            |r| r.get::<_, String>(0),
        )
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
    }

    pub fn set_default_risk(&self, cfg: &RiskConfig) -> Result<()> {
        let json = serde_json::to_string(cfg)?;
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value_json) VALUES ('default_risk', ?1)",
            params![json],
        )?;
        Ok(())
    }

    pub fn get_default_ibkr(&self) -> IbkrConfig {
        let conn = self.read_conn();
        let mut cfg: IbkrConfig = conn
            .query_row(
                "SELECT value_json FROM settings WHERE key = 'default_ibkr'",
                [],
                |r| r.get::<_, String>(0),
            )
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        // Safety invariant: never leave live real-money execution passively armed across restarts.
        cfg.arm_live_trading = false;
        cfg
    }

    pub fn set_default_ibkr(&self, cfg: &IbkrConfig) -> Result<IbkrConfig> {
        let mut sanitized = cfg.clone();
        sanitized.arm_live_trading = false;
        let json = serde_json::to_string(&sanitized)?;
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value_json) VALUES ('default_ibkr', ?1)",
            params![json],
        )?;
        Ok(sanitized)
    }

    pub fn upsert_credential_profile(
        &self,
        meta: &quantlab_engine::brokers::CredentialProfileMeta,
    ) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT INTO credential_profiles (
                id, label, provider, is_testnet, account_hint,
                has_api_key, has_api_secret, has_passphrase, updated_at
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(id) DO UPDATE SET
                label=excluded.label,
                provider=excluded.provider,
                is_testnet=excluded.is_testnet,
                account_hint=excluded.account_hint,
                has_api_key=excluded.has_api_key,
                has_api_secret=excluded.has_api_secret,
                has_passphrase=excluded.has_passphrase,
                updated_at=excluded.updated_at",
            params![
                meta.id,
                meta.label,
                meta.provider,
                if meta.is_testnet { 1i64 } else { 0i64 },
                meta.account_hint,
                if meta.has_api_key { 1i64 } else { 0i64 },
                if meta.has_api_secret { 1i64 } else { 0i64 },
                if meta.has_passphrase { 1i64 } else { 0i64 },
                meta.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn list_credential_profiles(
        &self,
    ) -> Result<Vec<quantlab_engine::brokers::CredentialProfileMeta>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT id, label, provider, is_testnet, account_hint,
                    has_api_key, has_api_secret, has_passphrase, updated_at
             FROM credential_profiles ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(quantlab_engine::brokers::CredentialProfileMeta {
                id: r.get(0)?,
                label: r.get(1)?,
                provider: r.get(2)?,
                is_testnet: r.get::<_, i64>(3)? != 0,
                account_hint: r.get(4)?,
                has_api_key: r.get::<_, i64>(5)? != 0,
                has_api_secret: r.get::<_, i64>(6)? != 0,
                has_passphrase: r.get::<_, i64>(7)? != 0,
                updated_at: r.get(8)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn delete_credential_profile(&self, id: &str) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute("DELETE FROM credential_profiles WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn get_alert_config(&self) -> quantlab_engine::alerting::AlertConfig {
        let conn = self.read_conn();
        conn.query_row(
            "SELECT value_json FROM settings WHERE key = 'alert_config'",
            [],
            |r| r.get::<_, String>(0),
        )
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
    }

    pub fn set_alert_config(&self, cfg: &quantlab_engine::alerting::AlertConfig) -> Result<()> {
        let json = serde_json::to_string(cfg)?;
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value_json) VALUES ('alert_config', ?1)",
            params![json],
        )?;
        Ok(())
    }

    pub fn save_meta_portfolio(&self, spec: &quantlab_engine::MetaPortfolioSpec) -> Result<()> {
        let payload = serde_json::to_string(spec)?;
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO meta_portfolios (id, name, created_at, payload_json)
             VALUES (?1, ?2, ?3, ?4)",
            params![spec.id, spec.name, spec.created_at, payload],
        )?;
        Ok(())
    }

    pub fn list_meta_portfolios(&self) -> Result<Vec<quantlab_engine::MetaPortfolioSpec>> {
        let conn = self.read_conn();
        let mut stmt =
            conn.prepare("SELECT payload_json FROM meta_portfolios ORDER BY created_at DESC")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            let s = row?;
            if let Ok(spec) = serde_json::from_str::<quantlab_engine::MetaPortfolioSpec>(&s) {
                out.push(spec);
            }
        }
        Ok(out)
    }

    pub fn get_meta_portfolio(&self, id: &str) -> Result<quantlab_engine::MetaPortfolioSpec> {
        let conn = self.read_conn();
        let payload: String = conn
            .query_row(
                "SELECT payload_json FROM meta_portfolios WHERE id = ?1",
                params![id],
                |r| r.get(0),
            )
            .map_err(|_| anyhow!("Meta-portfolio not found: {id}"))?;
        Ok(serde_json::from_str(&payload)?)
    }

    pub fn delete_meta_portfolio(&self, id: &str) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute("DELETE FROM meta_portfolios WHERE id = ?1", params![id])?;
        Ok(())
    }
}

impl quantlab_engine::LiveSessionJournal for PlatformDb {
    fn save_session(&self, rec: &quantlab_engine::LiveSessionRecord) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO live_sessions (
                session_id, config_json, status, portfolio_snapshot_json,
                risk_state_json, started_at, updated_at,
                session_start_ts_ns, seen_fill_ids_json, seen_fallback_keys_json
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                rec.session_id,
                rec.config_json,
                rec.status.as_str(),
                rec.portfolio_snapshot_json,
                rec.risk_state_json,
                rec.started_at,
                rec.updated_at,
                rec.session_start_ts_ns,
                rec.seen_fill_ids_json,
                rec.seen_fallback_keys_json,
            ],
        )?;
        Ok(())
    }

    fn get_session(&self, session_id: &str) -> Result<Option<quantlab_engine::LiveSessionRecord>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT session_id, config_json, status, portfolio_snapshot_json,
                    risk_state_json, started_at, updated_at,
                    session_start_ts_ns, seen_fill_ids_json, seen_fallback_keys_json
             FROM live_sessions WHERE session_id = ?1",
        )?;
        let mut rows = stmt.query_map(params![session_id], |r| {
            let status_raw: String = r.get(2)?;
            Ok(quantlab_engine::LiveSessionRecord {
                session_id: r.get(0)?,
                config_json: r.get(1)?,
                status: quantlab_engine::LiveSessionStatus::parse_lossy(&status_raw),
                portfolio_snapshot_json: r.get(3)?,
                risk_state_json: r.get(4)?,
                started_at: r.get(5)?,
                updated_at: r.get(6)?,
                session_start_ts_ns: r.get(7)?,
                seen_fill_ids_json: r.get(8)?,
                seen_fallback_keys_json: r.get(9)?,
            })
        })?;
        match rows.next() {
            Some(row) => Ok(Some(row?)),
            None => Ok(None),
        }
    }

    fn list_sessions(&self, limit: usize) -> Result<Vec<quantlab_engine::LiveSessionRecord>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT session_id, config_json, status, portfolio_snapshot_json,
                    risk_state_json, started_at, updated_at,
                    session_start_ts_ns, seen_fill_ids_json, seen_fallback_keys_json
             FROM live_sessions ORDER BY updated_at DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], |r| {
            let status_raw: String = r.get(2)?;
            Ok(quantlab_engine::LiveSessionRecord {
                session_id: r.get(0)?,
                config_json: r.get(1)?,
                status: quantlab_engine::LiveSessionStatus::parse_lossy(&status_raw),
                portfolio_snapshot_json: r.get(3)?,
                risk_state_json: r.get(4)?,
                started_at: r.get(5)?,
                updated_at: r.get(6)?,
                session_start_ts_ns: r.get(7)?,
                seen_fill_ids_json: r.get(8)?,
                seen_fallback_keys_json: r.get(9)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn mark_session_status(
        &self,
        session_id: &str,
        status: quantlab_engine::LiveSessionStatus,
    ) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let conn = self.write_conn.lock();
        conn.execute(
            "UPDATE live_sessions SET status = ?1, updated_at = ?2 WHERE session_id = ?3",
            params![status.as_str(), now, session_id],
        )?;
        Ok(())
    }

    fn upsert_oms_order(&self, entry: &quantlab_engine::OmsOrderJournalEntry) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO oms_order_journal (
                session_id, order_id, venue_order_id, parent_algo_id,
                order_json, deferred_bracket_json, status, updated_ts_ns
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                entry.session_id,
                entry.order_id,
                entry.venue_order_id,
                entry.parent_algo_id,
                entry.order_json,
                entry.deferred_bracket_json,
                entry.status,
                entry.updated_ts_ns,
            ],
        )?;
        Ok(())
    }

    fn list_oms_orders(
        &self,
        session_id: &str,
    ) -> Result<Vec<quantlab_engine::OmsOrderJournalEntry>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT session_id, order_id, venue_order_id, parent_algo_id,
                    order_json, deferred_bracket_json, status, updated_ts_ns
             FROM oms_order_journal WHERE session_id = ?1 ORDER BY updated_ts_ns ASC",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            Ok(quantlab_engine::OmsOrderJournalEntry {
                session_id: r.get(0)?,
                order_id: r.get(1)?,
                venue_order_id: r.get(2)?,
                parent_algo_id: r.get(3)?,
                order_json: r.get(4)?,
                deferred_bracket_json: r.get(5)?,
                status: r.get(6)?,
                updated_ts_ns: r.get(7)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn delete_oms_orders(&self, session_id: &str) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute(
            "DELETE FROM oms_order_journal WHERE session_id = ?1",
            params![session_id],
        )?;
        Ok(())
    }

    fn upsert_algo_snapshot(&self, entry: &quantlab_engine::AlgoParentSnapshotEntry) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT OR REPLACE INTO algo_parent_snapshots (
                session_id, parent_id, algo_state_json
             ) VALUES (?1,?2,?3)",
            params![entry.session_id, entry.parent_id, entry.algo_state_json],
        )?;
        Ok(())
    }

    fn list_algo_snapshots(
        &self,
        session_id: &str,
    ) -> Result<Vec<quantlab_engine::AlgoParentSnapshotEntry>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT session_id, parent_id, algo_state_json
             FROM algo_parent_snapshots WHERE session_id = ?1",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            Ok(quantlab_engine::AlgoParentSnapshotEntry {
                session_id: r.get(0)?,
                parent_id: r.get(1)?,
                algo_state_json: r.get(2)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn delete_algo_snapshots(&self, session_id: &str) -> Result<()> {
        let conn = self.write_conn.lock();
        conn.execute(
            "DELETE FROM algo_parent_snapshots WHERE session_id = ?1",
            params![session_id],
        )?;
        Ok(())
    }

    fn append_audit_event(
        &self,
        session_id: &str,
        ts_ns: i64,
        event_kind: &str,
        payload_json: &str,
    ) -> Result<()> {
        let _ = PlatformDb::append_audit_event(self, session_id, ts_ns, event_kind, payload_json)?;
        Ok(())
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AuditChainEntry {
    pub seq: i64,
    pub session_id: String,
    pub ts_ns: i64,
    pub event_kind: String,
    pub payload_json: String,
    pub prev_hash: String,
    pub sha256_hash: String,
}

fn compute_audit_sha256(
    prev_hash: &str,
    session_id: &str,
    ts_ns: i64,
    event_kind: &str,
    payload_json: &str,
) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher
        .update(format!("{prev_hash}|{session_id}|{ts_ns}|{event_kind}|{payload_json}").as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

impl PlatformDb {
    pub fn get_setting_str(&self, key: &str) -> Option<String> {
        let conn = self.read_conn();
        conn.query_row(
            "SELECT value_json FROM settings WHERE key = ?1",
            params![key],
            |row| row.get::<_, String>(0),
        )
        .ok()
        .and_then(|raw| serde_json::from_str::<String>(&raw).ok().or(Some(raw)))
    }

    pub fn set_setting_str(&self, key: &str, value: &str) -> Result<()> {
        let json_val = serde_json::to_string(value)?;
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT INTO settings (key, value_json) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
            params![key, json_val],
        )?;
        Ok(())
    }

    pub fn get_last_eod_summary_date(&self) -> Option<String> {
        self.get_setting_str("last_eod_summary_date")
    }

    pub fn set_last_eod_summary_date(&self, ymd: &str) -> Result<()> {
        self.set_setting_str("last_eod_summary_date", ymd)
    }

    pub fn get_session_schedule_policy(&self) -> crate::live_ops::SessionSchedulePolicy {
        let conn = self.read_conn();
        conn.query_row(
            "SELECT value_json FROM settings WHERE key = 'session_schedule_policy'",
            [],
            |row| row.get::<_, String>(0),
        )
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
    }

    pub fn set_session_schedule_policy(
        &self,
        policy: &crate::live_ops::SessionSchedulePolicy,
    ) -> Result<()> {
        let json_val = serde_json::to_string(policy)?;
        let conn = self.write_conn.lock();
        conn.execute(
            "INSERT INTO settings (key, value_json) VALUES ('session_schedule_policy', ?1)
             ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
            params![json_val],
        )?;
        Ok(())
    }

    /// Appends an immutable event to the per-session SHA-256 tamper-evident `oms_audit_chain`.
    pub fn append_audit_event(
        &self,
        session_id: &str,
        ts_ns: i64,
        event_kind: &str,
        payload_json: &str,
    ) -> Result<AuditChainEntry> {
        let conn = self.write_conn.lock();
        let prev_hash: String = conn
            .query_row(
                "SELECT sha256_hash FROM oms_audit_chain WHERE session_id = ?1 ORDER BY seq DESC LIMIT 1",
                params![session_id],
                |row| row.get(0),
            )
            .unwrap_or_else(|_| "GENESIS".to_string());
        let sha256_hash =
            compute_audit_sha256(&prev_hash, session_id, ts_ns, event_kind, payload_json);
        conn.execute(
            "INSERT INTO oms_audit_chain (session_id, ts_ns, event_kind, payload_json, prev_hash, sha256_hash)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                session_id,
                ts_ns,
                event_kind,
                payload_json,
                prev_hash,
                sha256_hash
            ],
        )?;
        let seq = conn.last_insert_rowid();
        Ok(AuditChainEntry {
            seq,
            session_id: session_id.to_string(),
            ts_ns,
            event_kind: event_kind.to_string(),
            payload_json: payload_json.to_string(),
            prev_hash,
            sha256_hash,
        })
    }

    /// Exports the per-session audit chain and cryptographically verifies every SHA-256 link.
    pub fn export_audit_chain(&self, session_id: &str) -> Result<(Vec<AuditChainEntry>, bool)> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT seq, session_id, ts_ns, event_kind, payload_json, prev_hash, sha256_hash
             FROM oms_audit_chain WHERE session_id = ?1 ORDER BY seq ASC",
        )?;
        let rows = stmt.query_map(params![session_id], |row| {
            Ok(AuditChainEntry {
                seq: row.get(0)?,
                session_id: row.get(1)?,
                ts_ns: row.get(2)?,
                event_kind: row.get(3)?,
                payload_json: row.get(4)?,
                prev_hash: row.get(5)?,
                sha256_hash: row.get(6)?,
            })
        })?;
        let mut entries = Vec::new();
        let mut expected_prev = "GENESIS".to_string();
        let mut valid = true;
        for row in rows {
            let e = row?;
            let recomputed = compute_audit_sha256(
                &e.prev_hash,
                &e.session_id,
                e.ts_ns,
                &e.event_kind,
                &e.payload_json,
            );
            if e.prev_hash != expected_prev || e.sha256_hash != recomputed {
                valid = false;
            }
            expected_prev = e.sha256_hash.clone();
            entries.push(e);
        }
        Ok((entries, valid))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dirty_key_upsert_preserves_concurrent_unrelated_keys() {
        let tmp = std::env::temp_dir().join(format!("ql_db_test_{}", uuid::Uuid::new_v4()));
        let db = PlatformDb::open(&tmp).unwrap();
        db.set_object_store("k_a", "v0").unwrap();
        db.set_object_store("k_b", "v0").unwrap();

        // Simulate concurrent run B updating k_b after run A read the initial snapshot.
        db.set_object_store("k_b", "v_from_b").unwrap();

        // Run A only mutated k_a, so it upserts only k_a (no lost update on k_b!).
        db.upsert_object_store_keys(&[("k_a".into(), "v_from_a".into())])
            .unwrap();

        let final_map = db.load_object_store_map().unwrap();
        assert_eq!(final_map.get("k_a").map(|s| s.as_str()), Some("v_from_a"));
        assert_eq!(final_map.get("k_b").map(|s| s.as_str()), Some("v_from_b"));

        let _ = fs::remove_dir_all(&tmp);
    }
}
