use anyhow::{anyhow, Context, Result};
use parking_lot::Mutex;
use quantlab_core::{AssetClass, Bar, DataProvenance, MarketEvent, Resolution, Tick};
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::io::{
    bars_to_csv, parse_bars_csv, parse_bars_csv_file, parse_ticks_csv, parse_ticks_csv_file,
    read_bars_parquet, read_ticks_parquet, sanitize_csv_cell, write_bars_parquet,
    write_ticks_parquet,
};
use crate::synthetic::{
    generate_synthetic_bars, generate_synthetic_ticks, SyntheticBarSpec, SyntheticTickSpec,
};
use crate::validation::{validate_and_sort_bars, validate_and_sort_ticks, ValidationReport};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatasetInfo {
    pub id: String,
    pub name: String,
    pub description: String,
    pub asset_class: AssetClass,
    pub resolution: Resolution,
    pub provenance: DataProvenance,
    pub is_tick: bool,
    pub symbols: Vec<String>,
    pub row_count: usize,
    pub start_ts_ns: Option<i64>,
    pub end_ts_ns: Option<i64>,
    pub content_hash: String,
    pub file_path: String,
    pub created_at: String,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatasetSummary {
    pub info: DatasetInfo,
    pub preview_bars: Vec<Bar>,
    pub preview_ticks: Vec<Tick>,
}

const READ_POOL_SIZE: usize = 4;

pub struct DataCatalog {
    root_dir: PathBuf,
    write_conn: Mutex<Connection>,
    read_pool: Vec<Mutex<Connection>>,
    read_idx: AtomicUsize,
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
                warnings_json TEXT NOT NULL
             );",
        )?;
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

    fn read_conn(&self) -> parking_lot::MutexGuard<'_, Connection> {
        let idx = self.read_idx.fetch_add(1, Ordering::Relaxed) % self.read_pool.len();
        self.read_pool[idx].lock()
    }

    fn seed_defaults(&self) -> Result<()> {
        if !self.list()?.is_empty() {
            return Ok(());
        }
        // Seed realistic synthetic multi-market datasets clearly labeled `synthetic`.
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
        Ok(())
    }

    pub fn list(&self) -> Result<Vec<DatasetInfo>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT id, name, description, asset_class, resolution, provenance, is_tick,
                    symbols_json, row_count, start_ts_ns, end_ts_ns, content_hash,
                    file_path, created_at, warnings_json
             FROM datasets ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            let asset_s: String = r.get(3)?;
            let res_s: String = r.get(4)?;
            let prov_s: String = r.get(5)?;
            let syms_s: String = r.get(7)?;
            let warns_s: String = r.get(14)?;
            Ok(DatasetInfo {
                id: r.get(0)?,
                name: r.get(1)?,
                description: r.get(2)?,
                asset_class: serde_json::from_str(&format!("\"{asset_s}\""))
                    .unwrap_or(AssetClass::Equity),
                resolution: serde_json::from_str(&format!("\"{res_s}\""))
                    .unwrap_or(Resolution::Minute),
                provenance: serde_json::from_str(&format!("\"{prov_s}\""))
                    .unwrap_or(DataProvenance::Synthetic),
                is_tick: r.get::<_, i64>(6)? != 0,
                symbols: serde_json::from_str(&syms_s).unwrap_or_default(),
                row_count: r.get::<_, i64>(8)? as usize,
                start_ts_ns: r.get(9)?,
                end_ts_ns: r.get(10)?,
                content_hash: r.get(11)?,
                file_path: r.get(12)?,
                created_at: r.get(13)?,
                warnings: serde_json::from_str(&warns_s).unwrap_or_default(),
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn get(&self, id_or_name: &str) -> Result<DatasetInfo> {
        let all = self.list()?;
        all.into_iter()
            .find(|d| d.id == id_or_name || d.name == id_or_name)
            .ok_or_else(|| anyhow!("Dataset not found: {id_or_name}"))
    }

    pub fn delete(&self, id_or_name: &str) -> Result<()> {
        let info = self.get(id_or_name)?;
        let path = PathBuf::from(&info.file_path);
        if path.exists() {
            let _ = fs::remove_file(&path);
        }
        let conn = self.write_conn.lock();
        conn.execute("DELETE FROM datasets WHERE id = ?1", params![info.id])?;
        Ok(())
    }

    pub fn create_synthetic_bars(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        spec: SyntheticBarSpec,
    ) -> Result<DatasetInfo> {
        spec.validate()?;
        let raw = generate_synthetic_bars(&spec);
        self.store_bars(
            name,
            description,
            asset_class,
            spec.resolution,
            DataProvenance::Synthetic,
            raw,
        )
    }

    pub fn create_synthetic_ticks(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        spec: SyntheticTickSpec,
    ) -> Result<DatasetInfo> {
        spec.validate()?;
        let raw = generate_synthetic_ticks(&spec);
        self.store_ticks(
            name,
            description,
            asset_class,
            DataProvenance::Synthetic,
            raw,
        )
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    /// Imports a CSV or Parquet dataset directly from an on-disk file path without buffering
    /// the uploaded file payload into a duplicate in-memory byte vector.
    #[allow(clippy::too_many_arguments)]
    pub fn import_file(
        &self,
        name: &str,
        description: &str,
        filename: &str,
        default_symbol: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        is_tick: bool,
        src_path: &Path,
    ) -> Result<(DatasetInfo, ValidationReport)> {
        let lower = filename.to_ascii_lowercase();
        let is_parquet = lower.ends_with(".parquet") || lower.ends_with(".pq");
        if is_tick {
            let raw = if is_parquet {
                read_ticks_parquet(src_path)?
            } else {
                parse_ticks_csv_file(src_path, default_symbol)?
            };
            let (cleaned, report) = validate_and_sort_ticks(raw);
            if cleaned.is_empty() {
                return Err(anyhow!("No valid tick rows found in uploaded file"));
            }
            let info = self.persist_ticks_internal(
                name,
                description,
                asset_class,
                provenance,
                &cleaned,
                &report,
            )?;
            Ok((info, report))
        } else {
            let raw = if is_parquet {
                read_bars_parquet(src_path)?
            } else {
                parse_bars_csv_file(src_path, default_symbol)?
            };
            let (cleaned, report) = validate_and_sort_bars(raw);
            if cleaned.is_empty() {
                return Err(anyhow!("No valid OHLCV bar rows found in uploaded file"));
            }
            let info = self.persist_bars_internal(
                name,
                description,
                asset_class,
                resolution,
                provenance,
                &cleaned,
                &report,
            )?;
            Ok((info, report))
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn import_bytes(
        &self,
        name: &str,
        description: &str,
        filename: &str,
        default_symbol: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        is_tick: bool,
        bytes: &[u8],
    ) -> Result<(DatasetInfo, ValidationReport)> {
        let lower = filename.to_ascii_lowercase();
        let is_parquet = lower.ends_with(".parquet") || lower.ends_with(".pq");
        if is_parquet {
            let tmp_guard = TempFileGuard::new(
                self.root_dir
                    .join(format!("tmp_{}.parquet", uuid::Uuid::new_v4())),
            );
            fs::write(tmp_guard.path(), bytes)?;
            return self.import_file(
                name,
                description,
                filename,
                default_symbol,
                asset_class,
                resolution,
                provenance,
                is_tick,
                tmp_guard.path(),
            );
        }
        if is_tick {
            let raw = parse_ticks_csv(bytes, default_symbol)?;
            let (cleaned, report) = validate_and_sort_ticks(raw);
            if cleaned.is_empty() {
                return Err(anyhow!("No valid tick rows found in uploaded file"));
            }
            let info = self.persist_ticks_internal(
                name,
                description,
                asset_class,
                provenance,
                &cleaned,
                &report,
            )?;
            Ok((info, report))
        } else {
            let raw = parse_bars_csv(bytes, default_symbol)?;
            let (cleaned, report) = validate_and_sort_bars(raw);
            if cleaned.is_empty() {
                return Err(anyhow!("No valid OHLCV bar rows found in uploaded file"));
            }
            let info = self.persist_bars_internal(
                name,
                description,
                asset_class,
                resolution,
                provenance,
                &cleaned,
                &report,
            )?;
            Ok((info, report))
        }
    }

    pub fn store_bars(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        raw: Vec<Bar>,
    ) -> Result<DatasetInfo> {
        let (cleaned, report) = validate_and_sort_bars(raw);
        if cleaned.is_empty() {
            return Err(anyhow!("Cannot create empty bar dataset"));
        }
        self.persist_bars_internal(
            name,
            description,
            asset_class,
            resolution,
            provenance,
            &cleaned,
            &report,
        )
    }

    pub fn store_ticks(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        raw: Vec<Tick>,
    ) -> Result<DatasetInfo> {
        let (cleaned, report) = validate_and_sort_ticks(raw);
        if cleaned.is_empty() {
            return Err(anyhow!("Cannot create empty tick dataset"));
        }
        self.persist_ticks_internal(
            name,
            description,
            asset_class,
            provenance,
            &cleaned,
            &report,
        )
    }

    fn persist_bars_internal(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        bars: &[Bar],
        report: &ValidationReport,
    ) -> Result<DatasetInfo> {
        let id = uuid::Uuid::new_v4().to_string();
        let safe_name = sanitize_name(name);
        let file_path = self.root_dir.join("datasets").join(format!("{safe_name}.parquet"));
        write_bars_parquet(&file_path, bars)?;
        let content_hash = sha256_file_hex(&file_path)?;
        let info = DatasetInfo {
            id,
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution,
            provenance,
            is_tick: false,
            symbols: report.symbols.clone(),
            row_count: bars.len(),
            start_ts_ns: report.start_ts_ns,
            end_ts_ns: report.end_ts_ns,
            content_hash,
            file_path: file_path.to_string_lossy().to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings.clone(),
        };
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    fn persist_ticks_internal(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        ticks: &[Tick],
        report: &ValidationReport,
    ) -> Result<DatasetInfo> {
        let id = uuid::Uuid::new_v4().to_string();
        let safe_name = sanitize_name(name);
        let file_path = self.root_dir.join("datasets").join(format!("{safe_name}.parquet"));
        write_ticks_parquet(&file_path, ticks)?;
        let content_hash = sha256_file_hex(&file_path)?;
        let info = DatasetInfo {
            id,
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution: Resolution::Tick,
            provenance,
            is_tick: true,
            symbols: report.symbols.clone(),
            row_count: ticks.len(),
            start_ts_ns: report.start_ts_ns,
            end_ts_ns: report.end_ts_ns,
            content_hash,
            file_path: file_path.to_string_lossy().to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings.clone(),
        };
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    fn upsert_metadata(&self, info: &DatasetInfo) -> Result<()> {
        let conn = self.write_conn.lock();
        let asset_s = serde_json::to_string(&info.asset_class)?.trim_matches('"').to_string();
        let res_s = serde_json::to_string(&info.resolution)?.trim_matches('"').to_string();
        let prov_s = serde_json::to_string(&info.provenance)?.trim_matches('"').to_string();
        let syms_json = serde_json::to_string(&info.symbols)?;
        let warns_json = serde_json::to_string(&info.warnings)?;
        conn.execute(
            "INSERT INTO datasets (
                id, name, description, asset_class, resolution, provenance, is_tick,
                symbols_json, row_count, start_ts_ns, end_ts_ns, content_hash,
                file_path, created_at, warnings_json
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)
             ON CONFLICT(name) DO UPDATE SET
                description=excluded.description,
                asset_class=excluded.asset_class,
                resolution=excluded.resolution,
                provenance=excluded.provenance,
                is_tick=excluded.is_tick,
                symbols_json=excluded.symbols_json,
                row_count=excluded.row_count,
                start_ts_ns=excluded.start_ts_ns,
                end_ts_ns=excluded.end_ts_ns,
                content_hash=excluded.content_hash,
                file_path=excluded.file_path,
                created_at=excluded.created_at,
                warnings_json=excluded.warnings_json",
            params![
                info.id,
                info.name,
                info.description,
                asset_s,
                res_s,
                prov_s,
                if info.is_tick { 1 } else { 0 },
                syms_json,
                info.row_count as i64,
                info.start_ts_ns,
                info.end_ts_ns,
                info.content_hash,
                info.file_path,
                info.created_at,
                warns_json,
            ],
        )?;
        Ok(())
    }

    pub fn load_events(&self, id_or_name: &str) -> Result<(DatasetInfo, Vec<MarketEvent>)> {
        let info = self.get(id_or_name)?;
        let path = PathBuf::from(&info.file_path);
        let events = if info.is_tick {
            read_ticks_parquet(&path)?
                .into_iter()
                .map(MarketEvent::Tick)
                .collect()
        } else {
            read_bars_parquet(&path)?
                .into_iter()
                .map(MarketEvent::Bar)
                .collect()
        };
        Ok((info, events))
    }

    pub fn load_bars(&self, id_or_name: &str, limit: Option<usize>) -> Result<Vec<Bar>> {
        let info = self.get(id_or_name)?;
        if info.is_tick {
            return Ok(Vec::new());
        }
        let mut bars = read_bars_parquet(Path::new(&info.file_path))?;
        if let Some(lim) = limit {
            bars.truncate(lim);
        }
        Ok(bars)
    }

    pub fn summary(&self, id_or_name: &str, preview_limit: usize) -> Result<DatasetSummary> {
        let info = self.get(id_or_name)?;
        let path = PathBuf::from(&info.file_path);
        if info.is_tick {
            let mut ticks = read_ticks_parquet(&path)?;
            ticks.truncate(preview_limit);
            Ok(DatasetSummary {
                info,
                preview_bars: Vec::new(),
                preview_ticks: ticks,
            })
        } else {
            let mut bars = read_bars_parquet(&path)?;
            bars.truncate(preview_limit);
            Ok(DatasetSummary {
                info,
                preview_bars: bars,
                preview_ticks: Vec::new(),
            })
        }
    }

    pub fn export_csv(&self, id_or_name: &str) -> Result<String> {
        let info = self.get(id_or_name)?;
        if info.is_tick {
            let ticks = read_ticks_parquet(Path::new(&info.file_path))?;
            let mut wtr = csv::Writer::from_writer(Vec::new());
            wtr.write_record(["timestamp", "symbol", "price", "size", "bid", "ask", "bid_size", "ask_size"])?;
            for t in ticks {
                wtr.write_record([
                    t.ts_ns.to_string(),
                    sanitize_csv_cell(&t.symbol),
                    format!("{:.6}", t.price),
                    format!("{:.6}", t.size),
                    format!("{:.6}", t.bid),
                    format!("{:.6}", t.ask),
                    format!("{:.6}", t.bid_size),
                    format!("{:.6}", t.ask_size),
                ])?;
            }
            Ok(String::from_utf8(wtr.into_inner()?)?)
        } else {
            let bars = read_bars_parquet(Path::new(&info.file_path))?;
            bars_to_csv(&bars)
        }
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

fn sha256_file_hex(path: &Path) -> Result<String> {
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

pub fn sanitize_dataset_filename(name: &str) -> String {
    sanitize_name(name)
}

fn sanitize_name(name: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_csv_and_parquet() {
        let tmp = std::env::temp_dir().join(format!("quantlab_data_test_{}", uuid::Uuid::new_v4()));
        let catalog = DataCatalog::open(&tmp).unwrap();
        let csv_data = b"timestamp,symbol,open,high,low,close,volume\n2025-01-02T09:30:00Z,TEST,100,105,99,104,1200\n2025-01-02T09:31:00Z,TEST,104,106,103,105.5,1500\n";
        let (info, rep) = catalog
            .import_bytes(
                "unit-test-csv",
                "desc",
                "test.csv",
                "TEST",
                AssetClass::Equity,
                Resolution::Minute,
                DataProvenance::RealHistorical,
                false,
                csv_data,
            )
            .unwrap();
        assert_eq!(info.row_count, 2);
        assert_eq!(rep.valid_rows, 2);
        let (_, events) = catalog.load_events("unit-test-csv").unwrap();
        assert_eq!(events.len(), 2);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn enforces_synthetic_bounds_and_tempfile_raii_cleanup() {
        // 1. Overflow & row-cap protection on SyntheticBarSpec
        let mut bad_bars = SyntheticBarSpec {
            symbols: vec!["SPY".into()],
            resolution: Resolution::Minute,
            count_per_symbol: 3_000_000,
            start_price: 100.0,
            annual_volatility: 0.2,
            annual_drift: 0.05,
            seed: 1,
        };
        assert!(bad_bars.validate().is_err());

        bad_bars.symbols = (0..51).map(|i| format!("SYM{i}")).collect();
        bad_bars.count_per_symbol = 100;
        assert!(bad_bars.validate().is_err());

        bad_bars.symbols = vec!["SPY".into(), "QQQ".into()];
        bad_bars.count_per_symbol = usize::MAX;
        assert!(bad_bars.validate().is_err());

        bad_bars.count_per_symbol = 100;
        bad_bars.start_price = f64::NAN;
        assert!(bad_bars.validate().is_err());

        // 2. Tick count & finite parameter validation on SyntheticTickSpec
        let mut bad_ticks = SyntheticTickSpec {
            symbol: "BTCUSDT".into(),
            count: 2_500_000,
            interval_ms: 10,
            start_price: 50_000.0,
            spread_bps: 1.0,
            seed: 1,
        };
        assert!(bad_ticks.validate().is_err());
        bad_ticks.count = 100;
        bad_ticks.start_price = -10.0;
        assert!(bad_ticks.validate().is_err());

        // 3. TempFileGuard deletes staging file automatically on drop and import_file works from disk
        let tmp = std::env::temp_dir().join(format!("quantlab_raii_test_{}", uuid::Uuid::new_v4()));
        let catalog = DataCatalog::open(&tmp).unwrap();
        let stage_path = tmp.join("staged_upload.csv");
        {
            let guard = TempFileGuard::new(stage_path.clone());
            fs::write(
                guard.path(),
                b"timestamp,symbol,open,high,low,close,volume\n2025-01-02T09:30:00Z,SPY,500,502,499,501,1000\n",
            )
            .unwrap();
            assert!(stage_path.exists());
            let (info, _) = catalog
                .import_file(
                    "disk-import-test",
                    "streamed disk import",
                    "staged_upload.csv",
                    "SPY",
                    AssetClass::Equity,
                    Resolution::Minute,
                    DataProvenance::RealHistorical,
                    false,
                    guard.path(),
                )
                .unwrap();
            assert_eq!(info.row_count, 1);
        }
        assert!(
            !stage_path.exists(),
            "TempFileGuard must delete staged upload file on drop"
        );
        let _ = fs::remove_dir_all(&tmp);
    }
}
