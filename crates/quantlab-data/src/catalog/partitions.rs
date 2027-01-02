use anyhow::{anyhow, Result};
use quantlab_core::{
    AssetClass, Bar, CorporateAction, DataProvenance, DatasetSchemaKind, MarketEvent,
    OrderBookSnapshot, Resolution, SymbolProperties, Tick,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::{sanitize_name, sha256_file_hex, DataCatalog, DatasetInfo, TempFileGuard};
use crate::io::{
    read_bars_parquet, read_l2_events_parquet, read_ticks_parquet, write_bars_parquet,
    write_l2_events_parquet, write_or_append_partitioned_bars, write_or_append_partitioned_ticks,
    write_orderbooks_parquet, write_ticks_parquet,
};
use crate::validation::{
    validate_and_sort_bars, validate_and_sort_l2_events, validate_and_sort_orderbooks,
    validate_and_sort_ticks, ValidationReport,
};

impl DataCatalog {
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
    /// If the target dataset is already Hive-partitioned on disk, delegates automatically to
    /// O(1) `store_or_append_bars_partitioned`.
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
        if append_to_existing {
            if let Ok(existing) = self.get(&safe_name) {
                if existing.is_partitioned() {
                    return self.store_or_append_bars_partitioned(
                        name,
                        description,
                        asset_class,
                        resolution,
                        provenance,
                        new_bars,
                        true,
                    );
                }
            }
        }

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

    /// Stores or incrementally appends OHLCV `Bar`s into a Hive-partitioned Parquet directory
    /// (`data/datasets/<name>/year=YYYY/month=MM/part-00000.parquet`), rewriting ONLY touched
    /// `(year, month)` partitions on append while preserving contract & PIT metadata.
    #[allow(clippy::too_many_arguments)]
    pub fn store_or_append_bars_partitioned(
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
        let dir_path = self.root_dir.join("datasets").join(&safe_name);
        let legacy_file = self
            .root_dir
            .join("datasets")
            .join(format!("{safe_name}.parquet"));

        let mut preserved_id = None;
        let mut preserved_props = BTreeMap::new();
        let mut preserved_ca = Vec::new();
        let mut preserved_fund = Vec::new();
        let mut preserved_earn = Vec::new();
        let mut preserved_cw = BTreeMap::new();
        let mut seed_bars = new_bars;

        if let Ok(existing) = self.get(&safe_name) {
            if append_to_existing {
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
                preserved_id = Some(existing.id.clone());
                preserved_props = existing.symbol_properties.clone();
                preserved_ca = existing.corporate_actions.clone();
                preserved_fund = existing.fundamentals.clone();
                preserved_earn = existing.earnings_events.clone();
                preserved_cw = existing.constituent_windows.clone();
                // Transparent migration if converting a legacy single-file dataset to Hive partitions on append.
                if !existing.is_partitioned() && legacy_file.is_file() {
                    let old_bars = read_bars_parquet(&legacy_file)?;
                    seed_bars.extend(old_bars);
                    let _ = fs::remove_file(&legacy_file);
                }
            } else if legacy_file.is_file() {
                let _ = fs::remove_file(&legacy_file);
            }
        }

        let (manifest, mut report) =
            write_or_append_partitioned_bars(&dir_path, seed_bars, append_to_existing)?;
        let part_tag = format!("hive_partitions={}", manifest.partitions.len());
        report
            .warnings
            .retain(|w| !w.starts_with("hive_partitions="));
        report.warnings.push(part_tag);

        let info = DatasetInfo {
            id: preserved_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution,
            provenance,
            is_tick: false,
            schema_kind: DatasetSchemaKind::Bars,
            symbols: manifest.symbols,
            row_count: manifest.total_rows,
            start_ts_ns: manifest.min_ts_ns,
            end_ts_ns: manifest.max_ts_ns,
            content_hash: manifest.content_hash,
            file_path: dir_path.to_string_lossy().to_string(),
            file_size_bytes: manifest.total_bytes,
            created_at: chrono::Utc::now().to_rfc3339(),
            warnings: report.warnings,
            symbol_properties: preserved_props,
            corporate_actions: preserved_ca,
            fundamentals: preserved_fund,
            earnings_events: preserved_earn,
            constituent_windows: preserved_cw,
        };
        self.upsert_metadata(&info)?;
        Ok(info)
    }

    /// Stores or incrementally appends L1 `Tick`s into a Hive-partitioned Parquet directory
    /// (`data/datasets/<name>/year=YYYY/month=MM/part-00000.parquet`), rewriting ONLY touched months.
    pub fn store_or_append_ticks_partitioned(
        &self,
        name: &str,
        description: &str,
        asset_class: AssetClass,
        provenance: DataProvenance,
        new_ticks: Vec<Tick>,
        append_to_existing: bool,
    ) -> Result<DatasetInfo> {
        let safe_name = sanitize_name(name);
        let dir_path = self.root_dir.join("datasets").join(&safe_name);
        let legacy_file = self
            .root_dir
            .join("datasets")
            .join(format!("{safe_name}.parquet"));

        let mut preserved_id = None;
        let mut seed_ticks = new_ticks;
        if let Ok(existing) = self.get(&safe_name) {
            if append_to_existing {
                if (existing.provenance == DataProvenance::Synthetic)
                    != (provenance == DataProvenance::Synthetic)
                {
                    return Err(anyhow!(
                        "Provenance mismatch when appending partitioned ticks to '{}'",
                        existing.name
                    ));
                }
                preserved_id = Some(existing.id.clone());
                if !existing.is_partitioned() && legacy_file.is_file() {
                    let old_ticks = read_ticks_parquet(&legacy_file)?;
                    seed_ticks.extend(old_ticks);
                    let _ = fs::remove_file(&legacy_file);
                }
            } else if legacy_file.is_file() {
                let _ = fs::remove_file(&legacy_file);
            }
        }

        let (manifest, mut report) =
            write_or_append_partitioned_ticks(&dir_path, seed_ticks, append_to_existing)?;
        report
            .warnings
            .retain(|w| !w.starts_with("hive_partitions="));
        report
            .warnings
            .push(format!("hive_partitions={}", manifest.partitions.len()));

        let info = DatasetInfo {
            id: preserved_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            name: safe_name,
            description: description.to_string(),
            asset_class,
            resolution: Resolution::Tick,
            provenance,
            is_tick: true,
            schema_kind: DatasetSchemaKind::Ticks,
            symbols: manifest.symbols,
            row_count: manifest.total_rows,
            start_ts_ns: manifest.min_ts_ns,
            end_ts_ns: manifest.max_ts_ns,
            content_hash: manifest.content_hash,
            file_path: dir_path.to_string_lossy().to_string(),
            file_size_bytes: manifest.total_bytes,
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
        if let Ok(existing) = self.get(&safe_name) {
            if existing.is_partitioned() {
                let mut info = self.store_or_append_ticks_partitioned(
                    &safe_name,
                    description,
                    asset_class,
                    provenance,
                    new_ticks,
                    true,
                )?;
                for w in extra_warnings {
                    if !info.warnings.contains(&w) {
                        info.warnings.push(w);
                    }
                }
                self.upsert_metadata(&info)?;
                return Ok(info);
            }
        }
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
    pub(super) fn persist_bars_internal(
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

    pub(super) fn persist_ticks_internal(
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
    pub(super) fn persist_l2_events_internal(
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
}
