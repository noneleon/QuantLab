use anyhow::{anyhow, Context, Result};
use parking_lot::Mutex;
use quantlab_core::RiskConfig;
use quantlab_engine::{BacktestRunRecord, IbkrConfig, OptimizationResult};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;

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

pub struct PlatformDb {
    conn: Mutex<Connection>,
}

impl PlatformDb {
    pub fn open(data_root: &Path) -> Result<Self> {
        fs::create_dir_all(data_root)?;
        let db_path = data_root.join("quantlab.sqlite");
        let conn = Connection::open(&db_path)
            .with_context(|| format!("open platform db {}", db_path.display()))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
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
             CREATE TABLE IF NOT EXISTS optimizations (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                payload_json TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS object_store (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL
             );",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn save_backtest(&self, rec: &BacktestRunRecord) -> Result<()> {
        let conn = self.conn.lock();
        let payload = serde_json::to_string(rec)?;
        let lang = rec.language.as_str();
        let prov = serde_json::to_string(&rec.provenance)?
            .trim_matches('"')
            .to_string();
        let status = serde_json::to_string(&rec.status)?
            .trim_matches('"')
            .to_string();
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
        let conn = self.conn.lock();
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
        let conn = self.conn.lock();
        let payload: String = conn
            .query_row(
                "SELECT payload_json FROM backtests WHERE id = ?1",
                params![id],
                |r| r.get(0),
            )
            .map_err(|_| anyhow!("Backtest not found: {id}"))?;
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
        let conn = self.conn.lock();
        conn.execute("DELETE FROM backtests WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn save_optimization(&self, res: &OptimizationResult) -> Result<()> {
        let conn = self.conn.lock();
        let payload = serde_json::to_string(res)?;
        conn.execute(
            "INSERT OR REPLACE INTO optimizations (id, project_id, created_at, payload_json)
             VALUES (?1, ?2, ?3, ?4)",
            params![res.id, res.project_id, res.created_at, payload],
        )?;
        Ok(())
    }

    pub fn list_optimizations(&self) -> Result<Vec<OptimizationResult>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT payload_json FROM optimizations ORDER BY created_at DESC LIMIT 50",
        )?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            if let Ok(parsed) = serde_json::from_str::<OptimizationResult>(&row?) {
                out.push(parsed);
            }
        }
        Ok(out)
    }

    pub fn load_object_store_map(&self) -> Result<HashMap<String, String>> {
        let conn = self.conn.lock();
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
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT key, value, updated_at FROM object_store ORDER BY updated_at DESC",
        )?;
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
        let conn = self.conn.lock();
        let updated_at = chrono::Utc::now().to_rfc3339();
        conn.execute(
            "INSERT OR REPLACE INTO object_store (key, value, updated_at) VALUES (?1, ?2, ?3)",
            params![key, value, updated_at],
        )?;
        Ok(ObjectStoreItem {
            key: key.to_string(),
            value: value.to_string(),
            updated_at,
        })
    }

    pub fn delete_object_store(&self, key: &str) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute("DELETE FROM object_store WHERE key = ?1", params![key])?;
        Ok(())
    }

    pub fn get_default_risk(&self) -> RiskConfig {
        let conn = self.conn.lock();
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
        let conn = self.conn.lock();
        let json = serde_json::to_string(cfg)?;
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value_json) VALUES ('default_risk', ?1)",
            params![json],
        )?;
        Ok(())
    }

    pub fn get_default_ibkr(&self) -> IbkrConfig {
        let conn = self.conn.lock();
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
        let conn = self.conn.lock();
        let json = serde_json::to_string(&sanitized)?;
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value_json) VALUES ('default_ibkr', ?1)",
            params![json],
        )?;
        Ok(sanitized)
    }
}
