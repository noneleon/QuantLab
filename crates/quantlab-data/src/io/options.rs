use anyhow::{anyhow, Context, Result};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use quantlab_core::MarketEvent;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use super::{option_chain_schema, partitions::resolve_pruned_parquet_files};

/// Writes columnar Snappy Parquet option chain quotes sorted by `(ts_ns, expiry_ymd, strike, is_call)`.
pub fn write_option_chains_parquet(
    path: &Path,
    chains: &[quantlab_core::OptionChainSnapshot],
) -> Result<()> {
    type OptionChainRow = (
        i64,
        String,
        f64,
        u32,
        f64,
        bool,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
    );
    let mut rows: Vec<OptionChainRow> = Vec::new();
    for ch in chains {
        let und = ch.underlying.trim().to_uppercase();
        for c in &ch.contracts {
            rows.push((
                ch.ts_ns,
                und.clone(),
                ch.underlying_price,
                c.expiry_ymd,
                c.strike,
                c.right.is_call(),
                c.bid,
                c.ask,
                c.bid_size,
                c.ask_size,
                c.volume,
                c.open_interest,
                c.mark_iv,
            ));
        }
    }
    rows.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.3.cmp(&b.3))
            .then_with(|| a.4.total_cmp(&b.4))
            .then_with(|| a.5.cmp(&b.5))
    });

    let schema = option_chain_schema();
    let ts_ns: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let underlying: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
    let underlying_px: Vec<f64> = rows.iter().map(|r| r.2).collect();
    let expiry_ymd: Vec<i64> = rows.iter().map(|r| r.3 as i64).collect();
    let strike: Vec<f64> = rows.iter().map(|r| r.4).collect();
    let is_call: Vec<i64> = rows.iter().map(|r| if r.5 { 1 } else { 0 }).collect();
    let bid: Vec<f64> = rows.iter().map(|r| r.6).collect();
    let ask: Vec<f64> = rows.iter().map(|r| r.7).collect();
    let bid_sz: Vec<f64> = rows.iter().map(|r| r.8).collect();
    let ask_sz: Vec<f64> = rows.iter().map(|r| r.9).collect();
    let volume: Vec<f64> = rows.iter().map(|r| r.10).collect();
    let open_interest: Vec<f64> = rows.iter().map(|r| r.11).collect();
    let mark_iv: Vec<f64> = rows.iter().map(|r| r.12).collect();

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ts_ns)),
            Arc::new(StringArray::from(underlying)),
            Arc::new(Float64Array::from(underlying_px)),
            Arc::new(Int64Array::from(expiry_ymd)),
            Arc::new(Float64Array::from(strike)),
            Arc::new(Int64Array::from(is_call)),
            Arc::new(Float64Array::from(bid)),
            Arc::new(Float64Array::from(ask)),
            Arc::new(Float64Array::from(bid_sz)),
            Arc::new(Float64Array::from(ask_sz)),
            Arc::new(Float64Array::from(volume)),
            Arc::new(Float64Array::from(open_interest)),
            Arc::new(Float64Array::from(mark_iv)),
        ],
    )?;

    let file = File::create(path).with_context(|| format!("create parquet {}", path.display()))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn read_option_chains_single_file(
    path: &Path,
    grouped: &mut std::collections::BTreeMap<(i64, String), quantlab_core::OptionChainSnapshot>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("open parquet {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    for batch_res in reader {
        let batch = batch_res?;
        let ts_col = batch
            .column_by_name("ts_ns")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing ts_ns"))?;
        let und_col = batch
            .column_by_name("underlying")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing underlying"))?;
        let und_px_col = batch
            .column_by_name("underlying_px")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing underlying_px"))?;
        let exp_col = batch
            .column_by_name("expiry_ymd")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing expiry_ymd"))?;
        let strike_col = batch
            .column_by_name("strike")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing strike"))?;
        let is_call_col = batch
            .column_by_name("is_call")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing is_call"))?;
        let bid_col = batch
            .column_by_name("bid")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing bid"))?;
        let ask_col = batch
            .column_by_name("ask")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("OptionChain parquet missing ask"))?;
        let bid_sz_col = batch
            .column_by_name("bid_sz")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let ask_sz_col = batch
            .column_by_name("ask_sz")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let vol_col = batch
            .column_by_name("volume")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let oi_col = batch
            .column_by_name("open_interest")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let iv_col = batch
            .column_by_name("mark_iv")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());

        for i in 0..batch.num_rows() {
            let ts_ns = ts_col.value(i);
            let underlying = und_col.value(i).trim().to_uppercase();
            let underlying_price = und_px_col.value(i);
            let expiry_ymd = exp_col.value(i).max(0) as u32;
            let strike = strike_col.value(i);
            let right = if is_call_col.value(i) != 0 {
                quantlab_core::OptionRight::Call
            } else {
                quantlab_core::OptionRight::Put
            };
            let is_crypto = matches!(underlying.as_str(), "BTC" | "ETH" | "SOL");
            let is_index = matches!(
                underlying.as_str(),
                "SPX" | "SPXW" | "NDX" | "RUT" | "VIX" | "XSP"
            );
            let spec = quantlab_core::OptionSpec {
                underlying: underlying.clone(),
                expiry_ts_ns: quantlab_core::ymd_to_expiry_ts_ns(
                    expiry_ymd,
                    if is_crypto { 8 } else { 21 },
                    0,
                )
                .unwrap_or(ts_ns),
                expiry_ymd,
                strike,
                right,
                exercise_style: if is_crypto || is_index {
                    quantlab_core::ExerciseStyle::European
                } else {
                    quantlab_core::ExerciseStyle::American
                },
                settlement: if is_crypto || is_index {
                    quantlab_core::SettlementKind::Cash
                } else {
                    quantlab_core::SettlementKind::Physical
                },
                multiplier: if is_crypto { 1.0 } else { 100.0 },
            };
            let entry = grouped
                .entry((ts_ns, underlying.clone()))
                .or_insert_with(|| quantlab_core::OptionChainSnapshot {
                    underlying: underlying.clone(),
                    ts_ns,
                    underlying_price,
                    risk_free_rate: 0.045,
                    dividend_yield: 0.0,
                    contracts: Vec::new(),
                });
            entry.contracts.push(quantlab_core::OptionContractQuote {
                symbol: spec.format_compact_symbol(),
                underlying,
                expiry_ymd,
                expiry_ts_ns: spec.expiry_ts_ns,
                strike,
                right,
                exercise_style: spec.exercise_style,
                settlement: spec.settlement,
                multiplier: spec.multiplier,
                bid: bid_col.value(i),
                ask: ask_col.value(i),
                bid_size: bid_sz_col.map(|c| c.value(i)).unwrap_or(0.0),
                ask_size: ask_sz_col.map(|c| c.value(i)).unwrap_or(0.0),
                volume: vol_col.map(|c| c.value(i)).unwrap_or(0.0),
                open_interest: oi_col.map(|c| c.value(i)).unwrap_or(0.0),
                mark_iv: iv_col.map(|c| c.value(i)).unwrap_or(0.0),
                greeks: None,
            });
        }
    }
    Ok(())
}

/// Reads columnar Snappy Parquet option chain quotes into grouped chronological `OptionChainSnapshot`s.
pub fn read_option_chains_parquet(path: &Path) -> Result<Vec<quantlab_core::OptionChainSnapshot>> {
    let mut grouped: std::collections::BTreeMap<(i64, String), quantlab_core::OptionChainSnapshot> =
        std::collections::BTreeMap::new();
    if path.is_dir() {
        let stats = resolve_pruned_parquet_files(path, None, None)?;
        for f in &stats.files {
            read_option_chains_single_file(f, &mut grouped)?;
        }
    } else {
        read_option_chains_single_file(path, &mut grouped)?;
    }
    let mut out: Vec<quantlab_core::OptionChainSnapshot> = grouped.into_values().collect();
    for ch in &mut out {
        ch.contracts.sort_by(|a, b| {
            a.expiry_ymd
                .cmp(&b.expiry_ymd)
                .then_with(|| a.strike.total_cmp(&b.strike))
                .then_with(|| a.right.is_call().cmp(&b.right.is_call()))
        });
    }
    Ok(out)
}

pub(super) fn finalize_option_snapshot(mut ch: quantlab_core::OptionChainSnapshot) -> MarketEvent {
    ch.contracts.sort_by(|a, b| {
        a.expiry_ymd
            .cmp(&b.expiry_ymd)
            .then_with(|| a.strike.total_cmp(&b.strike))
            .then_with(|| a.right.is_call().cmp(&b.right.is_call()))
    });
    MarketEvent::OptionChain(Arc::new(ch))
}

pub(super) fn decode_option_chain_batch_streaming(
    batch: &RecordBatch,
    current: &mut Option<quantlab_core::OptionChainSnapshot>,
    out: &mut Vec<MarketEvent>,
) -> Result<()> {
    let ts_col = batch
        .column_by_name("ts_ns")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing ts_ns"))?;
    let und_col = batch
        .column_by_name("underlying")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing underlying"))?;
    let und_px_col = batch
        .column_by_name("underlying_px")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing underlying_px"))?;
    let exp_col = batch
        .column_by_name("expiry_ymd")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing expiry_ymd"))?;
    let strike_col = batch
        .column_by_name("strike")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing strike"))?;
    let is_call_col = batch
        .column_by_name("is_call")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing is_call"))?;
    let bid_col = batch
        .column_by_name("bid")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing bid"))?;
    let ask_col = batch
        .column_by_name("ask")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("OptionChain parquet missing ask"))?;
    let bid_sz_col = batch
        .column_by_name("bid_sz")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let ask_sz_col = batch
        .column_by_name("ask_sz")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let vol_col = batch
        .column_by_name("volume")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let oi_col = batch
        .column_by_name("open_interest")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let iv_col = batch
        .column_by_name("mark_iv")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());

    for i in 0..batch.num_rows() {
        let ts_ns = ts_col.value(i);
        let underlying = und_col.value(i).trim().to_uppercase();
        let underlying_price = und_px_col.value(i);
        let expiry_ymd = exp_col.value(i).max(0) as u32;
        let strike = strike_col.value(i);
        let right = if is_call_col.value(i) != 0 {
            quantlab_core::OptionRight::Call
        } else {
            quantlab_core::OptionRight::Put
        };
        let is_crypto = matches!(underlying.as_str(), "BTC" | "ETH" | "SOL");
        let is_index = matches!(
            underlying.as_str(),
            "SPX" | "SPXW" | "NDX" | "RUT" | "VIX" | "XSP"
        );
        let spec = quantlab_core::OptionSpec {
            underlying: underlying.clone(),
            expiry_ts_ns: quantlab_core::ymd_to_expiry_ts_ns(
                expiry_ymd,
                if is_crypto { 8 } else { 21 },
                0,
            )
            .unwrap_or(ts_ns),
            expiry_ymd,
            strike,
            right,
            exercise_style: if is_crypto || is_index {
                quantlab_core::ExerciseStyle::European
            } else {
                quantlab_core::ExerciseStyle::American
            },
            settlement: if is_crypto || is_index {
                quantlab_core::SettlementKind::Cash
            } else {
                quantlab_core::SettlementKind::Physical
            },
            multiplier: if is_crypto { 1.0 } else { 100.0 },
        };

        let boundary = match current.as_ref() {
            Some(c) => c.ts_ns != ts_ns || c.underlying != underlying,
            None => true,
        };
        if boundary {
            if let Some(prev) = current.take() {
                out.push(finalize_option_snapshot(prev));
            }
            *current = Some(quantlab_core::OptionChainSnapshot {
                underlying: underlying.clone(),
                ts_ns,
                underlying_price,
                risk_free_rate: 0.045,
                dividend_yield: 0.0,
                contracts: Vec::new(),
            });
        }
        if let Some(entry) = current.as_mut() {
            entry.contracts.push(quantlab_core::OptionContractQuote {
                symbol: spec.format_compact_symbol(),
                underlying,
                expiry_ymd,
                expiry_ts_ns: spec.expiry_ts_ns,
                strike,
                right,
                exercise_style: spec.exercise_style,
                settlement: spec.settlement,
                multiplier: spec.multiplier,
                bid: bid_col.value(i),
                ask: ask_col.value(i),
                bid_size: bid_sz_col.map(|c| c.value(i)).unwrap_or(0.0),
                ask_size: ask_sz_col.map(|c| c.value(i)).unwrap_or(0.0),
                volume: vol_col.map(|c| c.value(i)).unwrap_or(0.0),
                open_interest: oi_col.map(|c| c.value(i)).unwrap_or(0.0),
                mark_iv: iv_col.map(|c| c.value(i)).unwrap_or(0.0),
                greeks: None,
            });
        }
    }
    Ok(())
}
