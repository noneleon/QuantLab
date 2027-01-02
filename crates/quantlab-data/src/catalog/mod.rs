mod crud;
mod partitions;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use parking_lot::Mutex;
use quantlab_core::{
    AssetClass, Bar, CorporateAction, DataProvenance, DatasetSchemaKind, OrderBookSnapshot,
    Resolution, SymbolProperties, Tick,
};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::io::count_dataset_partitions;
use crate::synthetic::{SyntheticBarSpec, SyntheticTickSpec};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DatasetInfo {
    pub id: String,
    pub name: String,
    pub description: String,
    pub asset_class: AssetClass,
    pub resolution: Resolution,
    pub provenance: DataProvenance,
    pub is_tick: bool,
    #[serde(default)]
    pub schema_kind: DatasetSchemaKind,
    pub symbols: Vec<String>,
    pub row_count: usize,
    pub start_ts_ns: Option<i64>,
    pub end_ts_ns: Option<i64>,
    pub content_hash: String,
    pub file_path: String,
    #[serde(default)]
    pub file_size_bytes: u64,
    pub created_at: String,
    pub warnings: Vec<String>,
    #[serde(default)]
    pub symbol_properties: BTreeMap<String, SymbolProperties>,
    #[serde(default)]
    pub corporate_actions: Vec<CorporateAction>,
    #[serde(default)]
    pub fundamentals: Vec<quantlab_core::EquityFundamentalRecord>,
    #[serde(default)]
    pub earnings_events: Vec<quantlab_core::EarningsEvent>,
    #[serde(default)]
    pub constituent_windows: BTreeMap<String, quantlab_core::ConstituentWindow>,
}

impl DatasetInfo {
    pub fn is_partitioned(&self) -> bool {
        Path::new(&self.file_path).is_dir()
    }

    pub fn partition_count(&self) -> usize {
        count_dataset_partitions(Path::new(&self.file_path))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatasetSummary {
    pub info: DatasetInfo,
    pub preview_bars: Vec<Bar>,
    pub preview_ticks: Vec<Tick>,
    #[serde(default)]
    pub preview_orderbooks: Vec<OrderBookSnapshot>,
}

const READ_POOL_SIZE: usize = 4;

pub struct DataCatalog {
    pub(super) root_dir: PathBuf,
    pub(super) write_conn: Mutex<Connection>,
    pub(super) read_pool: Vec<Mutex<Connection>>,
    pub(super) read_idx: AtomicUsize,
}

impl DataCatalog {
    pub fn open(data_root: &Path) -> Result<Self> {
        fs::create_dir_all(data_root.join("datasets"))?;
        let db_path = data_root.join("catalog.sqlite");
        let conn = Connection::open(&db_path)
            .with_context(|| format!("open catalog sqlite {}", db_path.display()))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA busy_timeout=5000;
             CREATE TABLE IF NOT EXISTS datasets (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL UNIQUE,
                description TEXT NOT NULL,
                asset_class TEXT NOT NULL,
                resolution TEXT NOT NULL,
                provenance TEXT NOT NULL,
                is_tick INTEGER NOT NULL,
                symbols_json TEXT NOT NULL,
                row_count INTEGER NOT NULL,
                start_ts_ns INTEGER,
                end_ts_ns INTEGER,
                content_hash TEXT NOT NULL,
                file_path TEXT NOT NULL,
                created_at TEXT NOT NULL,
                warnings_json TEXT NOT NULL,
                schema_kind TEXT NOT NULL DEFAULT '',
                symbol_props_json TEXT NOT NULL DEFAULT '{}',
                corporate_actions_json TEXT NOT NULL DEFAULT '[]',
                fundamentals_json TEXT NOT NULL DEFAULT '[]',
                earnings_json TEXT NOT NULL DEFAULT '[]',
                constituent_windows_json TEXT NOT NULL DEFAULT '{}'
             );",
        )?;
        let _ = conn.execute(
            "ALTER TABLE datasets ADD COLUMN schema_kind TEXT NOT NULL DEFAULT ''",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE datasets ADD COLUMN symbol_props_json TEXT NOT NULL DEFAULT '{}'",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE datasets ADD COLUMN corporate_actions_json TEXT NOT NULL DEFAULT '[]'",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE datasets ADD COLUMN fundamentals_json TEXT NOT NULL DEFAULT '[]'",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE datasets ADD COLUMN earnings_json TEXT NOT NULL DEFAULT '[]'",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE datasets ADD COLUMN constituent_windows_json TEXT NOT NULL DEFAULT '{}'",
            [],
        );

        let mut read_pool = Vec::with_capacity(READ_POOL_SIZE);
        for _ in 0..READ_POOL_SIZE {
            let rconn = Connection::open_with_flags(
                &db_path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .with_context(|| format!("open catalog read conn {}", db_path.display()))?;
            let _ = rconn.execute_batch("PRAGMA query_only=ON; PRAGMA busy_timeout=5000;");
            read_pool.push(Mutex::new(rconn));
        }
        let catalog = Self {
            root_dir: data_root.to_path_buf(),
            write_conn: Mutex::new(conn),
            read_pool,
            read_idx: AtomicUsize::new(0),
        };
        catalog.seed_defaults()?;
        Ok(catalog)
    }

    pub(super) fn read_conn(&self) -> parking_lot::MutexGuard<'_, Connection> {
        let idx = self.read_idx.fetch_add(1, Ordering::Relaxed) % self.read_pool.len();
        self.read_pool[idx].lock()
    }

    fn seed_defaults(&self) -> Result<()> {
        if !self.list()?.is_empty() {
            return Ok(());
        }
        self.create_synthetic_bars(
            "synth-spy-1m",
            "Synthetic SPY & QQQ 1-Minute Bars (GBM + regime volatility, for instant backtesting)",
            AssetClass::Equity,
            SyntheticBarSpec {
                symbols: vec!["SPY".into(), "QQQ".into()],
                resolution: Resolution::Minute,
                count_per_symbol: 3_000,
                start_price: 485.0,
                annual_volatility: 0.20,
                annual_drift: 0.10,
                seed: 202601,
            },
        )?;

        self.create_synthetic_bars(
            "synth-us-daily",
            "Synthetic SPY, AAPL, MSFT Daily Bars (4 years)",
            AssetClass::Equity,
            SyntheticBarSpec {
                symbols: vec!["SPY".into(), "AAPL".into(), "MSFT".into()],
                resolution: Resolution::Daily,
                count_per_symbol: 1_000,
                start_price: 210.0,
                annual_volatility: 0.24,
                annual_drift: 0.11,
                seed: 202602,
            },
        )?;

        self.create_synthetic_ticks(
            "synth-btcusdt-ticks",
            "Synthetic BTCUSDT 50ms Millisecond Ticks (20,000 ticks for sub-ms latency benchmarking)",
            AssetClass::Crypto,
            SyntheticTickSpec {
                symbol: "BTCUSDT".into(),
                count: 20_000,
                interval_ms: 50,
                start_price: 68_500.0,
                spread_bps: 1.2,
                seed: 202603,
            },
        )?;

        self.generate_synthetic_options_dataset(
            "synth-spy-options",
            &crate::synthetic::SyntheticOptionChainSpec {
                underlying: "SPY".into(),
                snapshots: 24,
                start_spot: 500.0,
                atm_iv: 0.22,
                skew_slope: -0.25,
                smile_curvature: 0.45,
                dtes: vec![14, 30, 60],
                strikes_each_side: 5,
                risk_free_rate: 0.045,
                dividend_yield: 0.013,
                seed: 202604,
            },
        )?;
        Ok(())
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }
}

/// RAII temporary file guard that removes the underlying file when dropped,
/// preventing orphaned upload/parquet staging files on early return or panic.
pub struct TempFileGuard {
    path: PathBuf,
}

impl TempFileGuard {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.path.exists() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(super) fn sha256_file_hex(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut file = fs::File::open(path).with_context(|| format!("hash open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Merges metadata from primary + auxiliary datasets for synchronized K-way replay:
/// unions symbols, deduplicates & sorts `corporate_actions` chronologically, merges
/// `symbol_properties` (primary wins on conflicts), and concatenates PIT equity metadata.
pub fn merge_dataset_metadata(primary: &DatasetInfo, aux: &[DatasetInfo]) -> DatasetInfo {
    let mut merged = primary.clone();
    if aux.is_empty() {
        return merged;
    }
    let mut row_count = merged.row_count;
    let mut seen_syms: std::collections::BTreeSet<String> =
        merged.symbols.iter().cloned().collect();
    let mut action_keys: std::collections::HashSet<String> = merged
        .corporate_actions
        .iter()
        .filter_map(|a| serde_json::to_string(a).ok())
        .collect();
    for ds in aux {
        row_count = row_count.saturating_add(ds.row_count);
        for s in &ds.symbols {
            if seen_syms.insert(s.clone()) {
                merged.symbols.push(s.clone());
            }
        }
        if let Some(st) = ds.start_ts_ns {
            merged.start_ts_ns = Some(merged.start_ts_ns.map_or(st, |cur| cur.min(st)));
        }
        if let Some(et) = ds.end_ts_ns {
            merged.end_ts_ns = Some(merged.end_ts_ns.map_or(et, |cur| cur.max(et)));
        }
        for (k, v) in &ds.symbol_properties {
            merged
                .symbol_properties
                .entry(k.clone())
                .or_insert_with(|| v.clone());
        }
        for act in &ds.corporate_actions {
            if let Ok(key) = serde_json::to_string(act) {
                if action_keys.insert(key) {
                    merged.corporate_actions.push(act.clone());
                }
            }
        }
        merged.fundamentals.extend(ds.fundamentals.iter().cloned());
        merged
            .earnings_events
            .extend(ds.earnings_events.iter().cloned());
        for (sym, win) in &ds.constituent_windows {
            merged
                .constituent_windows
                .entry(sym.clone())
                .or_insert_with(|| win.clone());
        }
        if ds.provenance == DataProvenance::Synthetic {
            merged.provenance = DataProvenance::Synthetic;
        }
    }
    merged.row_count = row_count;
    merged
        .corporate_actions
        .sort_by(|a, b| a.ts_ns.cmp(&b.ts_ns).then_with(|| a.symbol.cmp(&b.symbol)));
    merged.fundamentals.sort_by(|a, b| {
        a.filing_ts_ns
            .cmp(&b.filing_ts_ns)
            .then_with(|| a.report_period.cmp(&b.report_period))
    });
    merged.earnings_events.sort_by_key(|e| e.announce_ts_ns);
    merged
}

pub fn sanitize_dataset_filename(name: &str) -> String {
    sanitize_name(name)
}

pub(super) fn sanitize_name(name: &str) -> String {
    let cleaned: String = name
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('-');
    if trimmed.is_empty() {
        format!("dataset-{}", &uuid::Uuid::new_v4().to_string()[..8])
    } else {
        trimmed.to_string()
    }
}
