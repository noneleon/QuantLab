use anyhow::{anyhow, bail, Context, Result};
use chrono::{Datelike, TimeZone, Utc};
use quantlab_core::{Bar, DatasetSchemaKind, Tick};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use super::bars_ticks::{
    read_bars_parquet_single_file, read_ticks_parquet_single_file, write_bars_parquet,
    write_ticks_parquet,
};
use crate::validation::{validate_and_sort_bars, validate_and_sort_ticks, ValidationReport};

pub const PARTITION_MANIFEST_FILENAME: &str = "_partitions.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionEntry {
    pub year: i32,
    pub month: u32,
    pub rel_path: String,
    pub row_count: usize,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub size_bytes: u64,
    pub sha256: String,
    #[serde(default)]
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionManifest {
    pub version: u32,
    pub schema_kind: DatasetSchemaKind,
    pub total_rows: usize,
    pub total_bytes: u64,
    pub min_ts_ns: Option<i64>,
    pub max_ts_ns: Option<i64>,
    pub symbols: Vec<String>,
    pub content_hash: String,
    pub partitions: Vec<PartitionEntry>,
}

#[derive(Debug, Clone)]
pub struct PartitionPruneStats {
    pub is_partitioned: bool,
    pub partitions_total: usize,
    pub partitions_scanned: usize,
    pub files: Vec<PathBuf>,
}

/// Maps a nanosecond UTC epoch timestamp to `(year, month)` (`month` in `1..=12`).
pub fn ts_ns_to_year_month(ts_ns: i64) -> (i32, u32) {
    let dt = Utc.timestamp_nanos(ts_ns);
    (dt.year(), dt.month())
}

fn month_bounds_ns(year: i32, month: u32) -> (i64, i64) {
    let start = Utc
        .with_ymd_and_hms(year, month.clamp(1, 12), 1, 0, 0, 0)
        .single()
        .and_then(|d| d.timestamp_nanos_opt())
        .unwrap_or(i64::MIN);
    let (ny, nm) = if month >= 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let end = Utc
        .with_ymd_and_hms(ny, nm, 1, 0, 0, 0)
        .single()
        .and_then(|d| d.timestamp_nanos_opt())
        .map(|ns| ns.saturating_sub(1))
        .unwrap_or(i64::MAX);
    (start, end)
}

fn sha256_file_hex(path: &Path) -> Result<String> {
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

fn compute_manifest_hash(parts: &[PartitionEntry]) -> String {
    let mut hasher = Sha256::new();
    for p in parts {
        hasher.update(format!(
            "{:04}-{:02}:{}:{}\n",
            p.year, p.month, p.row_count, p.sha256
        ));
    }
    hex::encode(hasher.finalize())
}

fn partition_rel_path(year: i32, month: u32) -> String {
    format!("year={year:04}/month={month:02}/part-00000.parquet")
}

pub fn load_partition_manifest(dir: &Path) -> Result<Option<PartitionManifest>> {
    let p = dir.join(PARTITION_MANIFEST_FILENAME);
    if !p.is_file() {
        return Ok(None);
    }
    let bytes = fs::read(&p).with_context(|| format!("read {}", p.display()))?;
    let m: PartitionManifest =
        serde_json::from_slice(&bytes).with_context(|| format!("parse {}", p.display()))?;
    Ok(Some(m))
}

fn save_partition_manifest_atomic(dir: &Path, manifest: &PartitionManifest) -> Result<()> {
    fs::create_dir_all(dir)?;
    let tmp = dir.join(format!(".partitions.{}.tmp.json", uuid::Uuid::new_v4()));
    let payload = serde_json::to_vec_pretty(manifest)?;
    fs::write(&tmp, payload)?;
    let dst = dir.join(PARTITION_MANIFEST_FILENAME);
    fs::rename(&tmp, &dst)?;
    Ok(())
}

/// Discovers Hive `year=YYYY/month=MM/*.parquet` files on disk when `_partitions.json` is absent.
fn discover_hive_partitions_on_disk(dir: &Path) -> Result<Vec<(i32, u32, PathBuf)>> {
    let mut found = Vec::new();
    if !dir.is_dir() {
        return Ok(found);
    }
    for y_ent in fs::read_dir(dir)? {
        let y_ent = y_ent?;
        let y_path = y_ent.path();
        if !y_path.is_dir() {
            continue;
        }
        let Some(y_name) = y_path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(year) = y_name
            .strip_prefix("year=")
            .and_then(|s| s.parse::<i32>().ok())
        else {
            continue;
        };
        for m_ent in fs::read_dir(&y_path)? {
            let m_ent = m_ent?;
            let m_path = m_ent.path();
            if !m_path.is_dir() {
                continue;
            }
            let Some(m_name) = m_path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let Some(month) = m_name
                .strip_prefix("month=")
                .and_then(|s| s.parse::<u32>().ok())
                .filter(|&m| (1..=12).contains(&m))
            else {
                continue;
            };
            let mut pfiles: Vec<PathBuf> = fs::read_dir(&m_path)?
                .filter_map(|e| e.ok().map(|x| x.path()))
                .filter(|p| {
                    p.is_file()
                        && p.file_name()
                            .and_then(|n| n.to_str())
                            .map(|n| !n.starts_with('.') && n.ends_with(".parquet"))
                            .unwrap_or(false)
                })
                .collect();
            pfiles.sort();
            for pf in pfiles {
                found.push((year, month, pf));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
    Ok(found)
}

/// Resolves the ordered list of `.parquet` files overlapping `[start_ts_ns, end_ts_ns]`,
/// pruning untouched `(year, month)` Hive partitions using `_partitions.json` min/max bounds.
pub fn resolve_pruned_parquet_files(
    path: &Path,
    start_ts_ns: Option<i64>,
    end_ts_ns: Option<i64>,
) -> Result<PartitionPruneStats> {
    if path.is_file() {
        return Ok(PartitionPruneStats {
            is_partitioned: false,
            partitions_total: 1,
            partitions_scanned: 1,
            files: vec![path.to_path_buf()],
        });
    }
    if !path.exists() {
        bail!("Parquet dataset path does not exist: {}", path.display());
    }
    let lo = start_ts_ns.unwrap_or(i64::MIN);
    let hi = end_ts_ns.unwrap_or(i64::MAX);

    if let Some(manifest) = load_partition_manifest(path)? {
        let total = manifest.partitions.len();
        let mut files = Vec::new();
        for p in &manifest.partitions {
            if p.max_ts_ns >= lo && p.min_ts_ns <= hi {
                files.push(path.join(&p.rel_path));
            }
        }
        return Ok(PartitionPruneStats {
            is_partitioned: true,
            partitions_total: total,
            partitions_scanned: files.len(),
            files,
        });
    }

    let discovered = discover_hive_partitions_on_disk(path)?;
    let total = discovered.len();
    let mut files = Vec::new();
    for (year, month, pf) in discovered {
        let (m_lo, m_hi) = month_bounds_ns(year, month);
        if m_hi >= lo && m_lo <= hi {
            files.push(pf);
        }
    }
    Ok(PartitionPruneStats {
        is_partitioned: true,
        partitions_total: total,
        partitions_scanned: files.len(),
        files,
    })
}

pub fn compute_dataset_size_bytes(path: &Path) -> u64 {
    if path.is_file() {
        return fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    }
    if path.is_dir() {
        if let Ok(Some(m)) = load_partition_manifest(path) {
            return m.total_bytes;
        }
        if let Ok(list) = discover_hive_partitions_on_disk(path) {
            return list
                .iter()
                .map(|(_, _, p)| fs::metadata(p).map(|m| m.len()).unwrap_or(0))
                .sum();
        }
    }
    0
}

pub fn count_dataset_partitions(path: &Path) -> usize {
    if path.is_dir() {
        if let Ok(Some(m)) = load_partition_manifest(path) {
            return m.partitions.len();
        }
        if let Ok(list) = discover_hive_partitions_on_disk(path) {
            return list.len();
        }
    }
    1
}

/// Writes or incrementally appends OHLCV `Bar`s into a Hive-partitioned directory
/// (`<dataset_dir>/year=YYYY/month=MM/part-00000.parquet`).
///
/// **O(1) Incremental Append Guarantee**: When `append_to_existing == true`, ONLY the
/// `(year, month)` partition directories present in `incoming_bars` are read and rewritten;
/// untouched historical partitions are never opened or rewritten on disk.
pub fn write_or_append_partitioned_bars(
    dataset_dir: &Path,
    incoming_bars: Vec<Bar>,
    append_to_existing: bool,
) -> Result<(PartitionManifest, ValidationReport)> {
    let (cleaned_incoming, mut incoming_report) = validate_and_sort_bars(incoming_bars);
    if cleaned_incoming.is_empty() {
        return Err(anyhow!("Cannot write empty partitioned bar batch"));
    }

    if !append_to_existing && dataset_dir.exists() {
        if dataset_dir.is_dir() {
            fs::remove_dir_all(dataset_dir)?;
        } else {
            fs::remove_file(dataset_dir)?;
        }
    }
    fs::create_dir_all(dataset_dir)?;

    let mut part_map: BTreeMap<(i32, u32), PartitionEntry> = BTreeMap::new();
    if append_to_existing {
        if let Some(existing) = load_partition_manifest(dataset_dir)? {
            for p in existing.partitions {
                part_map.insert((p.year, p.month), p);
            }
        } else {
            for (y, m, pf) in discover_hive_partitions_on_disk(dataset_dir)? {
                let old = read_bars_parquet_single_file(&pf)?;
                if let (Some(first), Some(last)) = (old.first(), old.last()) {
                    let syms: BTreeSet<String> = old.iter().map(|b| b.symbol.clone()).collect();
                    let rel = pf
                        .strip_prefix(dataset_dir)
                        .unwrap_or(&pf)
                        .to_string_lossy()
                        .replace('\\', "/");
                    part_map.insert(
                        (y, m),
                        PartitionEntry {
                            year: y,
                            month: m,
                            rel_path: rel,
                            row_count: old.len(),
                            min_ts_ns: first.ts_ns,
                            max_ts_ns: last.ts_ns,
                            size_bytes: fs::metadata(&pf).map(|md| md.len()).unwrap_or(0),
                            sha256: sha256_file_hex(&pf).unwrap_or_default(),
                            symbols: syms.into_iter().collect(),
                        },
                    );
                }
            }
        }
    }

    let mut grouped_incoming: BTreeMap<(i32, u32), Vec<Bar>> = BTreeMap::new();
    for bar in cleaned_incoming {
        let ym = ts_ns_to_year_month(bar.ts_ns);
        grouped_incoming.entry(ym).or_default().push(bar);
    }

    // Rewrite ONLY touched (year, month) partitions!
    for ((year, month), new_slice) in grouped_incoming {
        let rel = partition_rel_path(year, month);
        let target = dataset_dir.join(&rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let merged_bars = if append_to_existing && target.is_file() {
            let old_slice = read_bars_parquet_single_file(&target)?;
            // Place `new_slice` first so refetched boundary candles supersede older duplicates.
            let mut combined = Vec::with_capacity(new_slice.len() + old_slice.len());
            combined.extend(new_slice);
            combined.extend(old_slice);
            let (deduped, sub_rep) = validate_and_sort_bars(combined);
            incoming_report.duplicate_rows += sub_rep.duplicate_rows;
            deduped
        } else {
            new_slice
        };
        if merged_bars.is_empty() {
            continue;
        }
        let tmp_file =
            target.with_file_name(format!(".part-00000.{}.tmp.parquet", uuid::Uuid::new_v4()));
        write_bars_parquet(&tmp_file, &merged_bars)?;
        fs::rename(&tmp_file, &target)?;

        let size_bytes = fs::metadata(&target).map(|m| m.len()).unwrap_or(0);
        let sha256 = sha256_file_hex(&target)?;
        let min_ts_ns = merged_bars.iter().map(|b| b.ts_ns).min().unwrap_or(0);
        let max_ts_ns = merged_bars.iter().map(|b| b.ts_ns).max().unwrap_or(0);
        let syms: BTreeSet<String> = merged_bars.iter().map(|b| b.symbol.clone()).collect();

        part_map.insert(
            (year, month),
            PartitionEntry {
                year,
                month,
                rel_path: rel,
                row_count: merged_bars.len(),
                min_ts_ns,
                max_ts_ns,
                size_bytes,
                sha256,
                symbols: syms.into_iter().collect(),
            },
        );
    }

    let partitions: Vec<PartitionEntry> = part_map.into_values().collect();
    let total_rows: usize = partitions.iter().map(|p| p.row_count).sum();
    let total_bytes: u64 = partitions.iter().map(|p| p.size_bytes).sum();
    let min_ts_ns = partitions.iter().map(|p| p.min_ts_ns).min();
    let max_ts_ns = partitions.iter().map(|p| p.max_ts_ns).max();
    let mut all_syms = BTreeSet::new();
    for p in &partitions {
        for s in &p.symbols {
            all_syms.insert(s.clone());
        }
    }
    let symbols: Vec<String> = all_syms.into_iter().collect();
    let content_hash = compute_manifest_hash(&partitions);

    let manifest = PartitionManifest {
        version: 1,
        schema_kind: DatasetSchemaKind::Bars,
        total_rows,
        total_bytes,
        min_ts_ns,
        max_ts_ns,
        symbols: symbols.clone(),
        content_hash,
        partitions,
    };
    save_partition_manifest_atomic(dataset_dir, &manifest)?;

    incoming_report.valid_rows = total_rows;
    incoming_report.start_ts_ns = min_ts_ns;
    incoming_report.end_ts_ns = max_ts_ns;
    incoming_report.symbols = symbols;
    Ok((manifest, incoming_report))
}

/// Writes or incrementally appends L1 `Tick`s into a Hive-partitioned directory
/// (`<dataset_dir>/year=YYYY/month=MM/part-00000.parquet`), rewriting ONLY touched months.
pub fn write_or_append_partitioned_ticks(
    dataset_dir: &Path,
    incoming_ticks: Vec<Tick>,
    append_to_existing: bool,
) -> Result<(PartitionManifest, ValidationReport)> {
    let (cleaned_incoming, mut incoming_report) = validate_and_sort_ticks(incoming_ticks);
    if cleaned_incoming.is_empty() {
        return Err(anyhow!("Cannot write empty partitioned tick batch"));
    }

    if !append_to_existing && dataset_dir.exists() {
        if dataset_dir.is_dir() {
            fs::remove_dir_all(dataset_dir)?;
        } else {
            fs::remove_file(dataset_dir)?;
        }
    }
    fs::create_dir_all(dataset_dir)?;

    let mut part_map: BTreeMap<(i32, u32), PartitionEntry> = BTreeMap::new();
    if append_to_existing {
        if let Some(existing) = load_partition_manifest(dataset_dir)? {
            for p in existing.partitions {
                part_map.insert((p.year, p.month), p);
            }
        }
    }

    let mut grouped_incoming: BTreeMap<(i32, u32), Vec<Tick>> = BTreeMap::new();
    for tick in cleaned_incoming {
        let ym = ts_ns_to_year_month(tick.ts_ns);
        grouped_incoming.entry(ym).or_default().push(tick);
    }

    for ((year, month), new_slice) in grouped_incoming {
        let rel = partition_rel_path(year, month);
        let target = dataset_dir.join(&rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let merged_ticks = if append_to_existing && target.is_file() {
            let old_slice = read_ticks_parquet_single_file(&target)?;
            let mut combined = Vec::with_capacity(new_slice.len() + old_slice.len());
            combined.extend(new_slice);
            combined.extend(old_slice);
            let (deduped, sub_rep) = validate_and_sort_ticks(combined);
            incoming_report.duplicate_rows += sub_rep.duplicate_rows;
            deduped
        } else {
            new_slice
        };
        if merged_ticks.is_empty() {
            continue;
        }
        let tmp_file =
            target.with_file_name(format!(".part-00000.{}.tmp.parquet", uuid::Uuid::new_v4()));
        write_ticks_parquet(&tmp_file, &merged_ticks)?;
        fs::rename(&tmp_file, &target)?;

        let size_bytes = fs::metadata(&target).map(|m| m.len()).unwrap_or(0);
        let sha256 = sha256_file_hex(&target)?;
        let min_ts_ns = merged_ticks.iter().map(|t| t.ts_ns).min().unwrap_or(0);
        let max_ts_ns = merged_ticks.iter().map(|t| t.ts_ns).max().unwrap_or(0);
        let syms: BTreeSet<String> = merged_ticks.iter().map(|t| t.symbol.clone()).collect();

        part_map.insert(
            (year, month),
            PartitionEntry {
                year,
                month,
                rel_path: rel,
                row_count: merged_ticks.len(),
                min_ts_ns,
                max_ts_ns,
                size_bytes,
                sha256,
                symbols: syms.into_iter().collect(),
            },
        );
    }

    let partitions: Vec<PartitionEntry> = part_map.into_values().collect();
    let total_rows: usize = partitions.iter().map(|p| p.row_count).sum();
    let total_bytes: u64 = partitions.iter().map(|p| p.size_bytes).sum();
    let min_ts_ns = partitions.iter().map(|p| p.min_ts_ns).min();
    let max_ts_ns = partitions.iter().map(|p| p.max_ts_ns).max();
    let mut all_syms = BTreeSet::new();
    for p in &partitions {
        for s in &p.symbols {
            all_syms.insert(s.clone());
        }
    }
    let symbols: Vec<String> = all_syms.into_iter().collect();
    let content_hash = compute_manifest_hash(&partitions);

    let manifest = PartitionManifest {
        version: 1,
        schema_kind: DatasetSchemaKind::Ticks,
        total_rows,
        total_bytes,
        min_ts_ns,
        max_ts_ns,
        symbols: symbols.clone(),
        content_hash,
        partitions,
    };
    save_partition_manifest_atomic(dataset_dir, &manifest)?;

    incoming_report.valid_rows = total_rows;
    incoming_report.start_ts_ns = min_ts_ns;
    incoming_report.end_ts_ns = max_ts_ns;
    incoming_report.symbols = symbols;
    Ok((manifest, incoming_report))
}
