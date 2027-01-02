use anyhow::{anyhow, bail, Result};
use quantlab_core::{
    AssetClass, Bar, CorporateAction, DataProvenance, DatasetSchemaKind, MarketEvent, Resolution,
    SymbolProperties, Tick,
};
use rusqlite::params;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use super::{
    sanitize_name, sha256_file_hex, DataCatalog, DatasetInfo, DatasetSummary, TempFileGuard,
};
use crate::io::{
    bars_to_csv, compute_dataset_size_bytes, orderbooks_to_csv, orderbooks_to_jsonl,
    parse_bars_csv, parse_bars_csv_file, parse_orderbooks_csv, parse_orderbooks_csv_file,
    parse_orderbooks_jsonl, parse_orderbooks_jsonl_file, parse_ticks_csv, parse_ticks_csv_file,
    read_bars_parquet, read_l2_events_parquet, read_option_chains_parquet, read_orderbooks_parquet,
    read_ticks_parquet, sanitize_csv_cell, write_option_chains_parquet, PartitionPruneStats,
    StreamingParquetEventIter, DEFAULT_STREAMING_BATCH_SIZE,
};
use crate::synthetic::{
    generate_synthetic_bars, generate_synthetic_ticks, SyntheticBarSpec, SyntheticTickSpec,
};
use crate::validation::{
    validate_and_sort_bars, validate_and_sort_l2_events, validate_and_sort_ticks, ValidationReport,
};

impl DataCatalog {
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
            let file_size_bytes = compute_dataset_size_bytes(Path::new(&file_path));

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
        if path.is_dir() {
            let _ = fs::remove_dir_all(&path);
        } else if path.exists() {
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
        let is_parquet = lower.ends_with(".parquet") || lower.ends_with(".pq") || src_path.is_dir();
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

    pub(super) fn upsert_metadata(&self, info: &DatasetInfo) -> Result<()> {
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

    /// Opens a bounded `[start_ts_ns, end_ts_ns]` streaming iterator with Hive `(year, month)`
    /// partition pruning, returning partition scan statistics alongside the stream.
    pub fn open_event_stream_with_range(
        &self,
        id_or_name: &str,
        start_ts_ns: Option<i64>,
        end_ts_ns: Option<i64>,
    ) -> Result<(DatasetInfo, StreamingParquetEventIter, PartitionPruneStats)> {
        let info = self.get(id_or_name)?;
        let path = PathBuf::from(&info.file_path);
        let (iter, stats) = StreamingParquetEventIter::open_with_time_range(
            &path,
            info.schema_kind,
            DEFAULT_STREAMING_BATCH_SIZE,
            start_ts_ns,
            end_ts_ns,
        )?;
        Ok((info, iter, stats))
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
