use anyhow::{anyhow, bail, Context, Result};
use parking_lot::Mutex;
use quantlab_core::{
    AssetClass, Bar, CorporateAction, DataProvenance, DatasetSchemaKind, MarketEvent,
    OrderBookSnapshot, Resolution, SymbolProperties, Tick,
};
use rusqlite::{params, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::io::{
    bars_to_csv, orderbooks_to_csv, orderbooks_to_jsonl, parse_bars_csv, parse_bars_csv_file,
    parse_orderbooks_csv, parse_orderbooks_csv_file, parse_orderbooks_jsonl,
    parse_orderbooks_jsonl_file, parse_ticks_csv, parse_ticks_csv_file, read_bars_parquet,
    read_l2_events_parquet, read_option_chains_parquet, read_orderbooks_parquet,
    read_ticks_parquet, sanitize_csv_cell, write_bars_parquet, write_l2_events_parquet,
    write_option_chains_parquet, write_orderbooks_parquet, write_ticks_parquet,
    StreamingParquetEventIter, DEFAULT_STREAMING_BATCH_SIZE,
};
use crate::synthetic::{
    generate_synthetic_bars, generate_synthetic_ticks, SyntheticBarSpec, SyntheticTickSpec,
};
use crate::validation::{
    validate_and_sort_bars, validate_and_sort_l2_events, validate_and_sort_orderbooks,
    validate_and_sort_ticks, ValidationReport,
};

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
                warnings_json TEXT NOT NULL,
                schema_kind TEXT NOT NULL DEFAULT '',
                symbol_props_json TEXT NOT NULL DEFAULT '{}',
                corporate_actions_json TEXT NOT NULL DEFAULT '[]',
                fundamentals_json TEXT NOT NULL DEFAULT '[]',
                earnings_json TEXT NOT NULL DEFAULT '[]',
                constituent_windows_json TEXT NOT NULL DEFAULT '{}'
             );",
        )?;
        // Seamless in-place schema migration for pre-v2.6 and pre-v3.3 catalog.sqlite files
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

    pub fn list(&self) -> Result<Vec<DatasetInfo>> {
        let conn = self.read_conn();
        let mut stmt = conn.prepare(
            "SELECT id, name, description, asset_class, resolution, provenance, is_tick,
                    symbols_json, row_count, start_ts_ns, end_ts_ns, content_hash,
                    file_path, created_at, warnings_json, schema_kind,
                    symbol_props_json, corporate_actions_json,
                    fundamentals_json, earnings_json, constituent_windows_json
             FROM datasets ORDER BY created_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            let asset_s: String = r.get(3)?;
            let res_s: String = r.get(4)?;
            let prov_s: String = r.get(5)?;
            let is_tick = r.get::<_, i64>(6)? != 0;
            let syms_s: String = r.get(7)?;
            let file_path: String = r.get(12)?;
            let warns_s: String = r.get(14)?;
            let schema_s: String = r.get::<_, String>(15).unwrap_or_default();
            let props_s: String = r.get::<_, String>(16).unwrap_or_default();
            let ca_s: String = r.get::<_, String>(17).unwrap_or_default();
            let fund_s: String = r.get::<_, String>(18).unwrap_or_default();
            let earn_s: String = r.get::<_, String>(19).unwrap_or_default();
            let cw_s: String = r.get::<_, String>(20).unwrap_or_default();

            let schema_kind = if schema_s.trim().is_empty() {
                if is_tick {
                    DatasetSchemaKind::Ticks
                } else {
                    DatasetSchemaKind::Bars
                }
            } else {
                serde_json::from_str(&format!("\"{schema_s}\"")).unwrap_or(if is_tick {
                    DatasetSchemaKind::Ticks
                } else {
                    DatasetSchemaKind::Bars
                })
            };
            let file_size_bytes = fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);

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
                is_tick,
                schema_kind,
                symbols: serde_json::from_str(&syms_s).unwrap_or_default(),
                row_count: r.get::<_, i64>(8)? as usize,
                start_ts_ns: r.get(9)?,
                end_ts_ns: r.get(10)?,
                content_hash: r.get(11)?,
                file_path,
                file_size_bytes,
                created_at: r.get(13)?,
                warnings: serde_json::from_str(&warns_s).unwrap_or_default(),
                symbol_properties: serde_json::from_str(&props_s).unwrap_or_default(),
                corporate_actions: serde_json::from_str(&ca_s).unwrap_or_default(),
                fundamentals: serde_json::from_str(&fund_s).unwrap_or_default(),
                earnings_events: serde_json::from_str(&earn_s).unwrap_or_default(),
                constituent_windows: serde_json::from_str(&cw_s).unwrap_or_default(),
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

    /// Updates per-dataset `SymbolProperties` contract overrides and `CorporateAction` events.
    pub fn update_contract_metadata(
        &self,
        id_or_name: &str,
        symbol_properties: BTreeMap<String, SymbolProperties>,
        mut corporate_actions: Vec<CorporateAction>,
    ) -> Result<DatasetInfo> {
        let mut info = self.get(id_or_name)?;
        let mut normalized_props = BTreeMap::new();
        for (k, mut v) in symbol_properties {
            if v.symbol.trim().is_empty() || v.symbol == "DEFAULT" {
                v.symbol = k.clone();
            }
            let norm = v.normalized();
            if !norm.symbol.is_empty() {
                normalized_props.insert(norm.symbol.clone(), norm);
            }
        }
        for ca in &mut corporate_actions {
            ca.symbol = ca.symbol.trim().to_uppercase();
        }
        corporate_actions.sort_by_key(|a| a.ts_ns);

        info.symbol_properties = normalized_props;
        info.corporate_actions = corporate_actions;
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    /// Merges newly fetched splits, dividends, or perpetual funding-rate events into an existing
    /// dataset's sidecar metadata, deduplicating and sorting chronologically by `(ts_ns, symbol)`.
    pub fn merge_corporate_actions(
        &self,
        id_or_name: &str,
        incoming: Vec<CorporateAction>,
    ) -> Result<DatasetInfo> {
        let mut info = self.get(id_or_name)?;
        if incoming.is_empty() {
            return Ok(info);
        }
        let mut merged = std::mem::take(&mut info.corporate_actions);
        merged.extend(incoming);
        quantlab_core::dedup_sort_corporate_actions(&mut merged);
        info.corporate_actions = merged;
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    /// Updates per-dataset point-in-time fundamentals, earnings calendar events,
    /// and index constituent membership windows (normalized and sorted chronologically).
    pub fn update_equity_metadata(
        &self,
        id_or_name: &str,
        mut fundamentals: Vec<quantlab_core::EquityFundamentalRecord>,
        mut earnings_events: Vec<quantlab_core::EarningsEvent>,
        constituent_windows: BTreeMap<String, quantlab_core::ConstituentWindow>,
    ) -> Result<DatasetInfo> {
        let mut info = self.get(id_or_name)?;
        for rec in &mut fundamentals {
            rec.symbol = rec.symbol.trim().to_uppercase();
        }
        fundamentals.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then(a.filing_ts_ns.cmp(&b.filing_ts_ns))
        });
        fundamentals.dedup_by(|a, b| {
            a.symbol == b.symbol
                && a.report_period == b.report_period
                && a.filing_ts_ns == b.filing_ts_ns
        });

        for ev in &mut earnings_events {
            ev.symbol = ev.symbol.trim().to_uppercase();
        }
        earnings_events.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then(a.announce_ts_ns.cmp(&b.announce_ts_ns))
        });
        earnings_events
            .dedup_by(|a, b| a.symbol == b.symbol && a.announce_ts_ns == b.announce_ts_ns);

        let mut norm_windows = BTreeMap::new();
        for (sym, cw) in constituent_windows {
            let up = sym.trim().to_uppercase();
            if !up.is_empty() {
                norm_windows.insert(up, cw);
            }
        }

        info.fundamentals = fundamentals;
        info.earnings_events = earnings_events;
        info.constituent_windows = norm_windows;
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    /// Appends a non-fatal warning message to an existing dataset's persisted metadata.
    pub fn append_warning(&self, id_or_name: &str, warning: String) -> Result<DatasetInfo> {
        let mut info = self.get(id_or_name)?;
        if !warning.trim().is_empty() && !info.warnings.contains(&warning) {
            info.warnings.push(warning);
            self.upsert_metadata(&info)?;
        }
        Ok(info)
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

    /// Imports a CSV, JSONL, or Parquet dataset directly from an on-disk file path without buffering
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
        self.import_file_with_schema(
            name,
            description,
            filename,
            default_symbol,
            asset_class,
            resolution,
            provenance,
            if is_tick {
                Some(DatasetSchemaKind::Ticks)
            } else {
                None
            },
            src_path,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn import_file_with_schema(
        &self,
        name: &str,
        description: &str,
        filename: &str,
        default_symbol: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        explicit_schema: Option<DatasetSchemaKind>,
        src_path: &Path,
    ) -> Result<(DatasetInfo, ValidationReport)> {
        let lower = filename.to_ascii_lowercase();
        let is_parquet = lower.ends_with(".parquet") || lower.ends_with(".pq");
        let is_jsonl = lower.ends_with(".jsonl") || lower.ends_with(".ndjson");

        let effective_schema = if let Some(kind) = explicit_schema {
            kind
        } else if is_jsonl {
            DatasetSchemaKind::OrderBookL2
        } else {
            DatasetSchemaKind::Bars
        };

        match effective_schema {
            DatasetSchemaKind::OrderBookL2 => {
                let raw_events: Vec<MarketEvent> = if is_parquet {
                    read_l2_events_parquet(src_path)?
                } else if is_jsonl {
                    parse_orderbooks_jsonl_file(src_path, default_symbol)?
                } else {
                    parse_orderbooks_csv_file(src_path, default_symbol)?
                        .into_iter()
                        .map(MarketEvent::OrderBook)
                        .collect()
                };
                let (cleaned, report) = validate_and_sort_l2_events(raw_events);
                if cleaned.is_empty() {
                    return Err(anyhow!(
                        "No valid L2 order book / trade rows found in uploaded file"
                    ));
                }
                let info = self.persist_l2_events_internal(
                    name,
                    description,
                    asset_class,
                    provenance,
                    &cleaned,
                    None,
                    &report,
                )?;
                Ok((info, report))
            }
            DatasetSchemaKind::Ticks => {
                if is_jsonl {
                    let raw_events = parse_orderbooks_jsonl_file(src_path, default_symbol)?;
                    let (cleaned, report) = validate_and_sort_l2_events(raw_events);
                    if cleaned.is_empty() {
                        return Err(anyhow!("No valid L2 rows found in uploaded JSONL file"));
                    }
                    let info = self.persist_l2_events_internal(
                        name,
                        description,
                        asset_class,
                        provenance,
                        &cleaned,
                        None,
                        &report,
                    )?;
                    return Ok((info, report));
                }
                // Auto-detect L2 Parquet if `read_ticks_parquet` fails because `bid_prices` is present
                if is_parquet {
                    match read_ticks_parquet(src_path) {
                        Ok(raw) => {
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
                            return Ok((info, report));
                        }
                        Err(_) => {
                            if let Ok(raw_l2) = read_l2_events_parquet(src_path) {
                                let (cleaned, report) = validate_and_sort_l2_events(raw_l2);
                                if !cleaned.is_empty() {
                                    let info = self.persist_l2_events_internal(
                                        name,
                                        description,
                                        asset_class,
                                        provenance,
                                        &cleaned,
                                        None,
                                        &report,
                                    )?;
                                    return Ok((info, report));
                                }
                            }
                        }
                    }
                }
                let raw = if is_parquet {
                    read_ticks_parquet(src_path)?
                } else {
                    match parse_ticks_csv_file(src_path, default_symbol) {
                        Ok(t) => t,
                        Err(tick_err) => {
                            if let Ok(obs) = parse_orderbooks_csv_file(src_path, default_symbol) {
                                let events: Vec<MarketEvent> =
                                    obs.into_iter().map(MarketEvent::OrderBook).collect();
                                let (cleaned, report) = validate_and_sort_l2_events(events);
                                if !cleaned.is_empty() {
                                    let info = self.persist_l2_events_internal(
                                        name,
                                        description,
                                        asset_class,
                                        provenance,
                                        &cleaned,
                                        None,
                                        &report,
                                    )?;
                                    return Ok((info, report));
                                }
                            }
                            return Err(tick_err);
                        }
                    }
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
            }
            DatasetSchemaKind::Bars => {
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
                    None,
                    None,
                )?;
                Ok((info, report))
            }
            DatasetSchemaKind::OptionChain => {
                bail!("OptionChain datasets must be imported via save_option_chains_dataset or synthetic option generator")
            }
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
        self.import_bytes_with_schema(
            name,
            description,
            filename,
            default_symbol,
            asset_class,
            resolution,
            provenance,
            if is_tick {
                Some(DatasetSchemaKind::Ticks)
            } else {
                None
            },
            bytes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn import_bytes_with_schema(
        &self,
        name: &str,
        description: &str,
        filename: &str,
        default_symbol: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        explicit_schema: Option<DatasetSchemaKind>,
        bytes: &[u8],
    ) -> Result<(DatasetInfo, ValidationReport)> {
        let lower = filename.to_ascii_lowercase();
        let is_parquet = lower.ends_with(".parquet") || lower.ends_with(".pq");
        let is_jsonl = lower.ends_with(".jsonl") || lower.ends_with(".ndjson");
        if is_parquet {
            let tmp_guard = TempFileGuard::new(
                self.root_dir
                    .join(format!("tmp_{}.parquet", uuid::Uuid::new_v4())),
            );
            fs::write(tmp_guard.path(), bytes)?;
            return self.import_file_with_schema(
                name,
                description,
                filename,
                default_symbol,
                asset_class,
                resolution,
                provenance,
                explicit_schema,
                tmp_guard.path(),
            );
        }

        let effective_schema = explicit_schema.unwrap_or(if is_jsonl {
            DatasetSchemaKind::OrderBookL2
        } else {
            DatasetSchemaKind::Bars
        });

        match effective_schema {
            DatasetSchemaKind::OrderBookL2 => {
                let raw_events: Vec<MarketEvent> = if is_jsonl {
                    parse_orderbooks_jsonl(bytes, default_symbol)?
                } else {
                    parse_orderbooks_csv(bytes, default_symbol)?
                        .into_iter()
                        .map(MarketEvent::OrderBook)
                        .collect()
                };
                let (cleaned, report) = validate_and_sort_l2_events(raw_events);
                if cleaned.is_empty() {
                    return Err(anyhow!(
                        "No valid L2 order book / trade rows found in uploaded file"
                    ));
                }
                let info = self.persist_l2_events_internal(
                    name,
                    description,
                    asset_class,
                    provenance,
                    &cleaned,
                    None,
                    &report,
                )?;
                Ok((info, report))
            }
            DatasetSchemaKind::Ticks => {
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
            }
            DatasetSchemaKind::Bars => {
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
                    None,
                    None,
                )?;
                Ok((info, report))
            }
            DatasetSchemaKind::OptionChain => {
                bail!("OptionChain datasets must be imported via save_option_chains_dataset or synthetic option generator")
            }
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
        self.store_or_append_bars(
            name,
            description,
            asset_class,
            resolution,
            provenance,
            raw,
            false,
        )
    }

    /// Stores OHLCV bars or performs a deduplicated incremental append onto an existing
    /// bar dataset while enforcing strict data provenance isolation (`synthetic` vs `real_historical`).
    #[allow(clippy::too_many_arguments)]
    pub fn store_or_append_bars(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        new_bars: Vec<Bar>,
        append_to_existing: bool,
    ) -> Result<DatasetInfo> {
        let safe_name = sanitize_name(name);
        let mut preserved_props = None;
        let mut preserved_ca = None;

        let combined = if append_to_existing {
            if let Ok(existing) = self.get(&safe_name) {
                if existing.schema_kind != DatasetSchemaKind::Bars || existing.is_tick {
                    return Err(anyhow!(
                        "Cannot append OHLCV bars onto non-bar dataset '{}'",
                        existing.name
                    ));
                }
                if (existing.provenance == DataProvenance::Synthetic)
                    != (provenance == DataProvenance::Synthetic)
                {
                    return Err(anyhow!(
                        "Provenance mismatch: cannot merge {:?} bars into {:?} dataset '{}'",
                        provenance,
                        existing.provenance,
                        existing.name
                    ));
                }
                preserved_props = Some(existing.symbol_properties.clone());
                preserved_ca = Some(existing.corporate_actions.clone());
                let old_bars = read_bars_parquet(Path::new(&existing.file_path))?;
                // Place `new_bars` first before stable sort+dedup so refetched boundary candles update cleanly
                let mut merged = Vec::with_capacity(new_bars.len() + old_bars.len());
                merged.extend(new_bars);
                merged.extend(old_bars);
                merged
            } else {
                new_bars
            }
        } else {
            new_bars
        };

        let (cleaned, report) = validate_and_sort_bars(combined);
        if cleaned.is_empty() {
            return Err(anyhow!("Cannot create empty bar dataset"));
        }
        self.persist_bars_internal(
            &safe_name,
            description,
            asset_class,
            resolution,
            provenance,
            &cleaned,
            &report,
            preserved_props,
            preserved_ca,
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

    pub fn store_orderbooks(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        raw: Vec<OrderBookSnapshot>,
        extra_warnings: Vec<String>,
    ) -> Result<DatasetInfo> {
        let (cleaned, mut report) = validate_and_sort_orderbooks(raw);
        if cleaned.is_empty() {
            return Err(anyhow!("Cannot create empty L2 order book dataset"));
        }
        report.warnings.extend(extra_warnings);
        let id = uuid::Uuid::new_v4().to_string();
        let safe_name = sanitize_name(name);
        let final_path = self
            .root_dir
            .join("datasets")
            .join(format!("{safe_name}.parquet"));
        let tmp_guard = TempFileGuard::new(
            self.root_dir
                .join("datasets")
                .join(format!(".{safe_name}.{}.tmp.parquet", uuid::Uuid::new_v4())),
        );
        write_orderbooks_parquet(tmp_guard.path(), &cleaned)?;
        fs::rename(tmp_guard.path(), &final_path)?;
        let content_hash = sha256_file_hex(&final_path)?;
        let file_size_bytes = fs::metadata(&final_path).map(|m| m.len()).unwrap_or(0);
        let info = DatasetInfo {
            id,
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution: Resolution::Tick,
            provenance,
            is_tick: true,
            schema_kind: DatasetSchemaKind::OrderBookL2,
            symbols: report.symbols,
            row_count: cleaned.len(),
            start_ts_ns: report.start_ts_ns,
            end_ts_ns: report.end_ts_ns,
            content_hash,
            file_path: final_path.to_string_lossy().to_string(),
            file_size_bytes,
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings,
            symbol_properties: BTreeMap::new(),
            corporate_actions: Vec::new(),
            fundamentals: Vec::new(),
            earnings_events: Vec::new(),
            constituent_windows: BTreeMap::new(),
        };
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn store_l2_events(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        raw: Vec<MarketEvent>,
        seq_ids: Option<&[Option<i64>]>,
        extra_warnings: Vec<String>,
    ) -> Result<DatasetInfo> {
        let (cleaned, mut report) = validate_and_sort_l2_events(raw);
        if cleaned.is_empty() {
            return Err(anyhow!("Cannot create empty L2 event dataset"));
        }
        report.warnings.extend(extra_warnings);
        self.persist_l2_events_internal(
            name,
            description,
            asset_class,
            provenance,
            &cleaned,
            seq_ids,
            &report,
        )
    }

    /// Atomically appends buffered live ticks onto a daily-rotated recorder partition dataset.
    pub fn append_recorded_ticks(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        new_ticks: Vec<Tick>,
        extra_warnings: Vec<String>,
    ) -> Result<DatasetInfo> {
        let safe_name = sanitize_name(name);
        let mut combined = if let Ok(existing) = self.get(&safe_name) {
            if (existing.provenance == DataProvenance::Synthetic)
                != (provenance == DataProvenance::Synthetic)
            {
                return Err(anyhow!(
                    "Provenance mismatch when appending recorded ticks to '{}'",
                    existing.name
                ));
            }
            read_ticks_parquet(Path::new(&existing.file_path)).unwrap_or_default()
        } else {
            Vec::new()
        };
        combined.extend(new_ticks);
        let (cleaned, mut report) = validate_and_sort_ticks(combined);
        if cleaned.is_empty() {
            return Err(anyhow!("No valid ticks to persist"));
        }
        report.warnings.extend(extra_warnings);
        self.persist_ticks_internal(
            &safe_name,
            description,
            asset_class,
            provenance,
            &cleaned,
            &report,
        )
    }

    /// Atomically appends buffered live L2 snapshots + trades onto a daily-rotated recorder partition dataset.
    pub fn append_recorded_l2_events(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        new_events: Vec<MarketEvent>,
        extra_warnings: Vec<String>,
    ) -> Result<DatasetInfo> {
        let safe_name = sanitize_name(name);
        let mut combined = if let Ok(existing) = self.get(&safe_name) {
            if (existing.provenance == DataProvenance::Synthetic)
                != (provenance == DataProvenance::Synthetic)
            {
                return Err(anyhow!(
                    "Provenance mismatch when appending recorded L2 events to '{}'",
                    existing.name
                ));
            }
            read_l2_events_parquet(Path::new(&existing.file_path)).unwrap_or_default()
        } else {
            Vec::new()
        };
        combined.extend(new_events);
        let (cleaned, mut report) = validate_and_sort_l2_events(combined);
        if cleaned.is_empty() {
            return Err(anyhow!("No valid L2 events to persist"));
        }
        report.warnings.extend(extra_warnings);
        self.persist_l2_events_internal(
            &safe_name,
            description,
            asset_class,
            provenance,
            &cleaned,
            None,
            &report,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn persist_bars_internal(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        resolution: Resolution,
        provenance: DataProvenance,
        bars: &[Bar],
        report: &ValidationReport,
        symbol_properties: Option<BTreeMap<String, SymbolProperties>>,
        corporate_actions: Option<Vec<CorporateAction>>,
    ) -> Result<DatasetInfo> {
        let id = uuid::Uuid::new_v4().to_string();
        let safe_name = sanitize_name(name);
        let file_path = self
            .root_dir
            .join("datasets")
            .join(format!("{safe_name}.parquet"));
        let tmp_guard = TempFileGuard::new(
            self.root_dir
                .join("datasets")
                .join(format!(".{safe_name}.{}.tmp.parquet", uuid::Uuid::new_v4())),
        );
        write_bars_parquet(tmp_guard.path(), bars)?;
        fs::rename(tmp_guard.path(), &file_path)?;
        let content_hash = sha256_file_hex(&file_path)?;
        let file_size_bytes = fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
        let info = DatasetInfo {
            id,
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution,
            provenance,
            is_tick: false,
            schema_kind: DatasetSchemaKind::Bars,
            symbols: report.symbols.clone(),
            row_count: bars.len(),
            start_ts_ns: report.start_ts_ns,
            end_ts_ns: report.end_ts_ns,
            content_hash,
            file_path: file_path.to_string_lossy().to_string(),
            file_size_bytes,
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings.clone(),
            symbol_properties: symbol_properties.unwrap_or_default(),
            corporate_actions: corporate_actions.unwrap_or_default(),
            fundamentals: Vec::new(),
            earnings_events: Vec::new(),
            constituent_windows: BTreeMap::new(),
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
        let file_path = self
            .root_dir
            .join("datasets")
            .join(format!("{safe_name}.parquet"));
        let tmp_guard = TempFileGuard::new(
            self.root_dir
                .join("datasets")
                .join(format!(".{safe_name}.{}.tmp.parquet", uuid::Uuid::new_v4())),
        );
        write_ticks_parquet(tmp_guard.path(), ticks)?;
        fs::rename(tmp_guard.path(), &file_path)?;
        let content_hash = sha256_file_hex(&file_path)?;
        let file_size_bytes = fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
        let info = DatasetInfo {
            id,
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution: Resolution::Tick,
            provenance,
            is_tick: true,
            schema_kind: DatasetSchemaKind::Ticks,
            symbols: report.symbols.clone(),
            row_count: ticks.len(),
            start_ts_ns: report.start_ts_ns,
            end_ts_ns: report.end_ts_ns,
            content_hash,
            file_path: file_path.to_string_lossy().to_string(),
            file_size_bytes,
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings.clone(),
            symbol_properties: BTreeMap::new(),
            corporate_actions: Vec::new(),
            fundamentals: Vec::new(),
            earnings_events: Vec::new(),
            constituent_windows: BTreeMap::new(),
        };
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    #[allow(clippy::too_many_arguments)]
    fn persist_l2_events_internal(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        events: &[MarketEvent],
        seq_ids: Option<&[Option<i64>]>,
        report: &ValidationReport,
    ) -> Result<DatasetInfo> {
        let id = uuid::Uuid::new_v4().to_string();
        let safe_name = sanitize_name(name);
        let file_path = self
            .root_dir
            .join("datasets")
            .join(format!("{safe_name}.parquet"));
        let tmp_guard = TempFileGuard::new(
            self.root_dir
                .join("datasets")
                .join(format!(".{safe_name}.{}.tmp.parquet", uuid::Uuid::new_v4())),
        );
        write_l2_events_parquet(tmp_guard.path(), events, seq_ids)?;
        fs::rename(tmp_guard.path(), &file_path)?;
        let content_hash = sha256_file_hex(&file_path)?;
        let file_size_bytes = fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
        let info = DatasetInfo {
            id,
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution: Resolution::Tick,
            provenance,
            is_tick: true,
            schema_kind: DatasetSchemaKind::OrderBookL2,
            symbols: report.symbols.clone(),
            row_count: events.len(),
            start_ts_ns: report.start_ts_ns,
            end_ts_ns: report.end_ts_ns,
            content_hash,
            file_path: file_path.to_string_lossy().to_string(),
            file_size_bytes,
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings.clone(),
            symbol_properties: BTreeMap::new(),
            corporate_actions: Vec::new(),
            fundamentals: Vec::new(),
            earnings_events: Vec::new(),
            constituent_windows: BTreeMap::new(),
        };
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    fn upsert_metadata(&self, info: &DatasetInfo) -> Result<()> {
        let conn = self.write_conn.lock();
        let asset_s = serde_json::to_string(&info.asset_class)?
            .trim_matches('"')
            .to_string();
        let res_s = serde_json::to_string(&info.resolution)?
            .trim_matches('"')
            .to_string();
        let prov_s = serde_json::to_string(&info.provenance)?
            .trim_matches('"')
            .to_string();
        let schema_s = serde_json::to_string(&info.schema_kind)?
            .trim_matches('"')
            .to_string();
        let syms_json = serde_json::to_string(&info.symbols)?;
        let warns_json = serde_json::to_string(&info.warnings)?;
        let props_json = serde_json::to_string(&info.symbol_properties)?;
        let ca_json = serde_json::to_string(&info.corporate_actions)?;
        let fund_json = serde_json::to_string(&info.fundamentals)?;
        let earn_json = serde_json::to_string(&info.earnings_events)?;
        let cw_json = serde_json::to_string(&info.constituent_windows)?;
        conn.execute(
            "INSERT INTO datasets (
                id, name, description, asset_class, resolution, provenance, is_tick,
                symbols_json, row_count, start_ts_ns, end_ts_ns, content_hash,
                file_path, created_at, warnings_json, schema_kind,
                symbol_props_json, corporate_actions_json,
                fundamentals_json, earnings_json, constituent_windows_json
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)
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
                warnings_json=excluded.warnings_json,
                schema_kind=excluded.schema_kind,
                symbol_props_json=excluded.symbol_props_json,
                corporate_actions_json=excluded.corporate_actions_json,
                fundamentals_json=excluded.fundamentals_json,
                earnings_json=excluded.earnings_json,
                constituent_windows_json=excluded.constituent_windows_json",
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
                schema_s,
                props_json,
                ca_json,
                fund_json,
                earn_json,
                cw_json,
            ],
        )?;
        Ok(())
    }

    pub fn load_events(&self, id_or_name: &str) -> Result<(DatasetInfo, Vec<MarketEvent>)> {
        let info = self.get(id_or_name)?;
        let path = PathBuf::from(&info.file_path);
        let events = match info.schema_kind {
            DatasetSchemaKind::OrderBookL2 => read_l2_events_parquet(&path)?,
            DatasetSchemaKind::OptionChain => read_option_chains_parquet(&path)?
                .into_iter()
                .map(|ch| MarketEvent::OptionChain(std::sync::Arc::new(ch)))
                .collect(),
            DatasetSchemaKind::Ticks => read_ticks_parquet(&path)?
                .into_iter()
                .map(MarketEvent::Tick)
                .collect(),
            DatasetSchemaKind::Bars => read_bars_parquet(&path)?
                .into_iter()
                .map(MarketEvent::Bar)
                .collect(),
        };
        Ok((info, events))
    }

    /// Opens an out-of-core bounded-memory Parquet event stream backed by a 2-batch prefetch buffer.
    pub fn open_event_stream(
        &self,
        id_or_name: &str,
    ) -> Result<(DatasetInfo, StreamingParquetEventIter)> {
        self.open_event_stream_with_batch_size(id_or_name, DEFAULT_STREAMING_BATCH_SIZE)
    }

    /// Opens an out-of-core Parquet event stream with an explicit Arrow `RecordBatch` row size.
    pub fn open_event_stream_with_batch_size(
        &self,
        id_or_name: &str,
        batch_size: usize,
    ) -> Result<(DatasetInfo, StreamingParquetEventIter)> {
        let info = self.get(id_or_name)?;
        let path = PathBuf::from(&info.file_path);
        let iter = StreamingParquetEventIter::open(&path, info.schema_kind, batch_size)?;
        Ok((info, iter))
    }

    pub fn save_option_chains_dataset(
        &self,
        name: &str,
        description: &str,
        provenance: DataProvenance,
        raw_chains: Vec<quantlab_core::OptionChainSnapshot>,
    ) -> Result<DatasetInfo> {
        let (chains, report) = crate::validation::validate_and_sort_option_chains(raw_chains);
        if chains.is_empty() {
            bail!("No valid option chain snapshots remained after validation");
        }
        let id = uuid::Uuid::new_v4().to_string();
        let safe_name = sanitize_name(name);
        let file_path = self
            .root_dir
            .join("datasets")
            .join(format!("{safe_name}.parquet"));
        let tmp_guard = TempFileGuard::new(
            self.root_dir
                .join("datasets")
                .join(format!(".{safe_name}.{}.tmp.parquet", uuid::Uuid::new_v4())),
        );
        write_option_chains_parquet(tmp_guard.path(), &chains)?;
        fs::rename(tmp_guard.path(), &file_path)?;
        let content_hash = sha256_file_hex(&file_path)?;
        let file_size_bytes = fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
        let info = DatasetInfo {
            id,
            name: safe_name,
            description: description.to_string(),
            asset_class: AssetClass::OptionContract,
            resolution: Resolution::Daily,
            provenance,
            is_tick: false,
            schema_kind: DatasetSchemaKind::OptionChain,
            symbols: report.symbols.clone(),
            row_count: report.valid_rows,
            start_ts_ns: report.start_ts_ns,
            end_ts_ns: report.end_ts_ns,
            content_hash,
            file_path: file_path.to_string_lossy().to_string(),
            file_size_bytes,
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings.clone(),
            symbol_properties: BTreeMap::new(),
            corporate_actions: Vec::new(),
            fundamentals: Vec::new(),
            earnings_events: Vec::new(),
            constituent_windows: BTreeMap::new(),
        };
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    pub fn generate_synthetic_options_dataset(
        &self,
        name: &str,
        spec: &crate::synthetic::SyntheticOptionChainSpec,
    ) -> Result<DatasetInfo> {
        spec.validate()?;
        let chains = crate::synthetic::generate_synthetic_option_chains(spec);
        self.save_option_chains_dataset(
            name,
            &format!(
                "Synthetic {} option chain ({} snapshots, {} expiries)",
                spec.underlying.to_uppercase(),
                spec.snapshots,
                spec.dtes.len()
            ),
            DataProvenance::Synthetic,
            chains,
        )
    }

    pub fn load_bars(&self, id_or_name: &str, limit: Option<usize>) -> Result<Vec<Bar>> {
        let info = self.get(id_or_name)?;
        if info.is_tick || info.schema_kind != DatasetSchemaKind::Bars {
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
        match info.schema_kind {
            DatasetSchemaKind::OrderBookL2 => {
                let events = read_l2_events_parquet(&path)?;
                let mut preview_orderbooks = Vec::new();
                let mut preview_ticks = Vec::new();
                for ev in events {
                    match ev {
                        MarketEvent::OrderBook(ob) => {
                            if preview_ticks.len() < preview_limit {
                                if let (Some(b0), Some(a0)) = (ob.bids.first(), ob.asks.first()) {
                                    preview_ticks.push(Tick {
                                        symbol: ob.symbol.clone(),
                                        ts_ns: ob.ts_ns,
                                        price: (b0.price + a0.price) * 0.5,
                                        size: 0.0,
                                        bid: b0.price,
                                        ask: a0.price,
                                        bid_size: b0.size,
                                        ask_size: a0.size,
                                    });
                                }
                            }
                            if preview_orderbooks.len() < preview_limit {
                                preview_orderbooks.push(ob);
                            }
                        }
                        MarketEvent::Tick(t) => {
                            if preview_ticks.len() < preview_limit {
                                preview_ticks.push(t);
                            }
                        }
                        MarketEvent::Bar(_)
                        | MarketEvent::OptionChain(_)
                        | MarketEvent::TradingHalt { .. } => {}
                    }
                    if preview_orderbooks.len() >= preview_limit
                        && preview_ticks.len() >= preview_limit
                    {
                        break;
                    }
                }
                Ok(DatasetSummary {
                    info,
                    preview_bars: Vec::new(),
                    preview_ticks,
                    preview_orderbooks,
                })
            }
            DatasetSchemaKind::OptionChain => {
                let chains = read_option_chains_parquet(&path)?;
                let preview_bars = chains
                    .into_iter()
                    .take(preview_limit)
                    .map(|ch| Bar {
                        symbol: ch.underlying,
                        ts_ns: ch.ts_ns,
                        open: ch.underlying_price,
                        high: ch.underlying_price,
                        low: ch.underlying_price,
                        close: ch.underlying_price,
                        volume: ch.contracts.len() as f64,
                    })
                    .collect();
                Ok(DatasetSummary {
                    info,
                    preview_bars,
                    preview_ticks: Vec::new(),
                    preview_orderbooks: Vec::new(),
                })
            }
            DatasetSchemaKind::Ticks => {
                let mut ticks = read_ticks_parquet(&path)?;
                ticks.truncate(preview_limit);
                Ok(DatasetSummary {
                    info,
                    preview_bars: Vec::new(),
                    preview_ticks: ticks,
                    preview_orderbooks: Vec::new(),
                })
            }
            DatasetSchemaKind::Bars => {
                let mut bars = read_bars_parquet(&path)?;
                bars.truncate(preview_limit);
                Ok(DatasetSummary {
                    info,
                    preview_bars: bars,
                    preview_ticks: Vec::new(),
                    preview_orderbooks: Vec::new(),
                })
            }
        }
    }

    pub fn export_csv(&self, id_or_name: &str) -> Result<String> {
        let info = self.get(id_or_name)?;
        match info.schema_kind {
            DatasetSchemaKind::OrderBookL2 => {
                let books = read_orderbooks_parquet(Path::new(&info.file_path))?;
                orderbooks_to_csv(&books)
            }
            DatasetSchemaKind::OptionChain => {
                let chains = read_option_chains_parquet(Path::new(&info.file_path))?;
                let mut wtr = csv::Writer::from_writer(Vec::new());
                wtr.write_record([
                    "ts_ns",
                    "underlying",
                    "underlying_px",
                    "expiry_ymd",
                    "strike",
                    "is_call",
                    "bid",
                    "ask",
                    "bid_sz",
                    "ask_sz",
                    "volume",
                    "open_interest",
                    "mark_iv",
                ])?;
                for ch in chains {
                    for c in ch.contracts {
                        wtr.write_record([
                            ch.ts_ns.to_string(),
                            sanitize_csv_cell(&ch.underlying),
                            format!("{:.4}", ch.underlying_price),
                            c.expiry_ymd.to_string(),
                            format!("{:.4}", c.strike),
                            if c.right.is_call() { "1" } else { "0" }.to_string(),
                            format!("{:.4}", c.bid),
                            format!("{:.4}", c.ask),
                            format!("{:.4}", c.bid_size),
                            format!("{:.4}", c.ask_size),
                            format!("{:.4}", c.volume),
                            format!("{:.4}", c.open_interest),
                            format!("{:.6}", c.mark_iv),
                        ])?;
                    }
                }
                Ok(String::from_utf8(wtr.into_inner()?)?)
            }
            DatasetSchemaKind::Ticks => {
                let ticks = read_ticks_parquet(Path::new(&info.file_path))?;
                let mut wtr = csv::Writer::from_writer(Vec::new());
                wtr.write_record([
                    "timestamp",
                    "symbol",
                    "price",
                    "size",
                    "bid",
                    "ask",
                    "bid_size",
                    "ask_size",
                ])?;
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
            }
            DatasetSchemaKind::Bars => {
                let bars = read_bars_parquet(Path::new(&info.file_path))?;
                bars_to_csv(&bars)
            }
        }
    }

    pub fn export_jsonl(&self, id_or_name: &str) -> Result<String> {
        let info = self.get(id_or_name)?;
        if info.schema_kind != DatasetSchemaKind::OrderBookL2 {
            return Err(anyhow!(
                "JSONL export is supported for L2 OrderBook datasets (found {:?})",
                info.schema_kind
            ));
        }
        let books = read_orderbooks_parquet(Path::new(&info.file_path))?;
        orderbooks_to_jsonl(&books)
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
    use quantlab_core::{CorporateActionKind, OrderBookLevel};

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
    fn l2_orderbook_catalog_storage_incremental_append_provenance_and_contract_metadata_work() {
        let tmp = std::env::temp_dir().join(format!("quantlab_v26_cat_{}", uuid::Uuid::new_v4()));
        let catalog = DataCatalog::open(&tmp).unwrap();

        // 1. L2 OrderBook store, summary, CSV/JSONL export, and event replay
        let ob = OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_700_000_000_000_000_000,
            bids: vec![
                OrderBookLevel {
                    price: 68_500.0,
                    size: 1.5,
                },
                OrderBookLevel {
                    price: 68_499.0,
                    size: 3.0,
                },
            ],
            asks: vec![
                OrderBookLevel {
                    price: 68_501.0,
                    size: 0.8,
                },
                OrderBookLevel {
                    price: 68_502.0,
                    size: 2.2,
                },
            ],
        };
        let l2_info = catalog
            .store_orderbooks(
                "live-btcusdt-l2",
                "Recorded L2 depth",
                AssetClass::Crypto,
                DataProvenance::LiveRecorded,
                vec![ob],
                vec!["seq_gaps=0".into()],
            )
            .unwrap();
        assert_eq!(l2_info.schema_kind, DatasetSchemaKind::OrderBookL2);
        assert_eq!(l2_info.provenance, DataProvenance::LiveRecorded);
        let summary = catalog.summary("live-btcusdt-l2", 10).unwrap();
        assert_eq!(summary.preview_orderbooks.len(), 1);
        assert_eq!(summary.preview_orderbooks[0].bids.len(), 2);
        assert!(catalog
            .export_csv("live-btcusdt-l2")
            .unwrap()
            .contains("bid_px_2"));
        assert!(catalog
            .export_jsonl("live-btcusdt-l2")
            .unwrap()
            .contains("68500.0"));

        // 2. Deduplicated incremental append + strict provenance isolation
        let b1 = Bar {
            symbol: "SPY".into(),
            ts_ns: 1_000,
            open: 500.0,
            high: 501.0,
            low: 499.0,
            close: 500.5,
            volume: 100.0,
        };
        let b2_partial = Bar {
            symbol: "SPY".into(),
            ts_ns: 2_000,
            open: 500.5,
            high: 501.0,
            low: 500.0,
            close: 500.8,
            volume: 50.0,
        };
        catalog
            .store_or_append_bars(
                "spy-inc",
                "SPY bars",
                AssetClass::Equity,
                Resolution::Minute,
                DataProvenance::RealHistorical,
                vec![b1, b2_partial],
                false,
            )
            .unwrap();

        // Persist contract specs + split corporate action and verify append preserves them
        let mut props = BTreeMap::new();
        props.insert("SPY".into(), SymbolProperties::preset_for("SPY"));
        catalog
            .update_contract_metadata(
                "spy-inc",
                props,
                vec![CorporateAction {
                    symbol: "SPY".into(),
                    ts_ns: 2_500,
                    kind: CorporateActionKind::Dividend {
                        cash_per_share: 1.50,
                        pay_ts_ns: None,
                        withholding_tax_rate: 0.0,
                    },
                }],
            )
            .unwrap();

        // Refuse mixing Synthetic into RealHistorical
        assert!(catalog
            .store_or_append_bars(
                "spy-inc",
                "bad synth merge",
                AssetClass::Equity,
                Resolution::Minute,
                DataProvenance::Synthetic,
                vec![Bar {
                    symbol: "SPY".into(),
                    ts_ns: 3_000,
                    open: 501.0,
                    high: 502.0,
                    low: 500.0,
                    close: 501.5,
                    volume: 100.0,
                }],
                true,
            )
            .is_err());

        // Valid RealHistorical append overlapping ts=2_000 (updated close=502.0) + new ts=3_000
        let updated = catalog
            .store_or_append_bars(
                "spy-inc",
                "SPY bars updated",
                AssetClass::Equity,
                Resolution::Minute,
                DataProvenance::RealHistorical,
                vec![
                    Bar {
                        symbol: "SPY".into(),
                        ts_ns: 2_000,
                        open: 500.5,
                        high: 503.0,
                        low: 500.0,
                        close: 502.0,
                        volume: 250.0,
                    },
                    Bar {
                        symbol: "SPY".into(),
                        ts_ns: 3_000,
                        open: 502.0,
                        high: 504.0,
                        low: 501.5,
                        close: 503.5,
                        volume: 300.0,
                    },
                ],
                true,
            )
            .unwrap();
        assert_eq!(updated.row_count, 3);
        assert_eq!(updated.corporate_actions.len(), 1);
        assert!(updated.symbol_properties.contains_key("SPY"));
        let bars = catalog.load_bars("spy-inc", None).unwrap();
        assert!((bars[1].close - 502.0).abs() < 1e-6);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn enforces_synthetic_bounds_and_tempfile_raii_cleanup() {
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
