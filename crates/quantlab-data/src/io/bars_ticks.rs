use anyhow::{anyhow, Context, Result};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use quantlab_core::{parse_timestamp_ns, Bar, MarketEvent, Tick};
use std::fs::File;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;

use super::{bar_schema, partitions::resolve_pruned_parquet_files, tick_schema};

pub fn write_bars_parquet(path: &Path, bars: &[Bar]) -> Result<()> {
    let schema = bar_schema();
    let symbols: Vec<&str> = bars.iter().map(|b| b.symbol.as_str()).collect();
    let ts: Vec<i64> = bars.iter().map(|b| b.ts_ns).collect();
    let opens: Vec<f64> = bars.iter().map(|b| b.open).collect();
    let highs: Vec<f64> = bars.iter().map(|b| b.high).collect();
    let lows: Vec<f64> = bars.iter().map(|b| b.low).collect();
    let closes: Vec<f64> = bars.iter().map(|b| b.close).collect();
    let volumes: Vec<f64> = bars.iter().map(|b| b.volume).collect();

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(symbols)),
            Arc::new(Int64Array::from(ts)),
            Arc::new(Float64Array::from(opens)),
            Arc::new(Float64Array::from(highs)),
            Arc::new(Float64Array::from(lows)),
            Arc::new(Float64Array::from(closes)),
            Arc::new(Float64Array::from(volumes)),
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

pub fn read_bars_parquet_single_file(path: &Path) -> Result<Vec<Bar>> {
    let file = File::open(path).with_context(|| format!("open parquet {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut bars = Vec::new();
    for batch_res in reader {
        let batch = batch_res?;
        let sym_col = batch
            .column_by_name("symbol")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        let ts_col = batch
            .column_by_name("ts_ns")
            .or_else(|| batch.column_by_name("timestamp"))
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| anyhow!("Parquet missing Int64 ts_ns/timestamp column"))?;
        let open_col = batch
            .column_by_name("open")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("Parquet missing Float64 open column"))?;
        let high_col = batch
            .column_by_name("high")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("Parquet missing Float64 high column"))?;
        let low_col = batch
            .column_by_name("low")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("Parquet missing Float64 low column"))?;
        let close_col = batch
            .column_by_name("close")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("Parquet missing Float64 close column"))?;
        let vol_col = batch
            .column_by_name("volume")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());

        for i in 0..batch.num_rows() {
            bars.push(Bar {
                symbol: sym_col
                    .map(|c| c.value(i).to_string())
                    .unwrap_or_else(|| "UNKNOWN".to_string()),
                ts_ns: ts_col.value(i),
                open: open_col.value(i),
                high: high_col.value(i),
                low: low_col.value(i),
                close: close_col.value(i),
                volume: vol_col.map(|c| c.value(i)).unwrap_or(0.0),
            });
        }
    }
    Ok(bars)
}

/// Reads OHLCV bars from either a single `.parquet` file or a Hive-partitioned
/// (`year=YYYY/month=MM/part-*.parquet`) dataset directory.
pub fn read_bars_parquet(path: &Path) -> Result<Vec<Bar>> {
    if path.is_dir() {
        let stats = resolve_pruned_parquet_files(path, None, None)?;
        let mut all = Vec::new();
        for f in &stats.files {
            all.extend(read_bars_parquet_single_file(f)?);
        }
        return Ok(all);
    }
    read_bars_parquet_single_file(path)
}

pub fn write_ticks_parquet(path: &Path, ticks: &[Tick]) -> Result<()> {
    let schema = tick_schema();
    let symbols: Vec<&str> = ticks.iter().map(|t| t.symbol.as_str()).collect();
    let ts: Vec<i64> = ticks.iter().map(|t| t.ts_ns).collect();
    let prices: Vec<f64> = ticks.iter().map(|t| t.price).collect();
    let sizes: Vec<f64> = ticks.iter().map(|t| t.size).collect();
    let bids: Vec<f64> = ticks.iter().map(|t| t.bid).collect();
    let asks: Vec<f64> = ticks.iter().map(|t| t.ask).collect();
    let bid_sizes: Vec<f64> = ticks.iter().map(|t| t.bid_size).collect();
    let ask_sizes: Vec<f64> = ticks.iter().map(|t| t.ask_size).collect();

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(symbols)),
            Arc::new(Int64Array::from(ts)),
            Arc::new(Float64Array::from(prices)),
            Arc::new(Float64Array::from(sizes)),
            Arc::new(Float64Array::from(bids)),
            Arc::new(Float64Array::from(asks)),
            Arc::new(Float64Array::from(bid_sizes)),
            Arc::new(Float64Array::from(ask_sizes)),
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

pub fn read_ticks_parquet_single_file(path: &Path) -> Result<Vec<Tick>> {
    let file = File::open(path).with_context(|| format!("open parquet {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut ticks = Vec::new();
    for batch_res in reader {
        let batch = batch_res?;
        let sym_col = batch
            .column_by_name("symbol")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        let ts_col = batch
            .column_by_name("ts_ns")
            .or_else(|| batch.column_by_name("timestamp"))
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| anyhow!("Parquet missing Int64 ts_ns column"))?;
        let price_col = batch
            .column_by_name("price")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or_else(|| anyhow!("Parquet missing Float64 price column"))?;
        let size_col = batch
            .column_by_name("size")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let bid_col = batch
            .column_by_name("bid")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let ask_col = batch
            .column_by_name("ask")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let bid_size_col = batch
            .column_by_name("bid_size")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
        let ask_size_col = batch
            .column_by_name("ask_size")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>());

        for i in 0..batch.num_rows() {
            let p = price_col.value(i);
            ticks.push(Tick {
                symbol: sym_col
                    .map(|c| c.value(i).to_string())
                    .unwrap_or_else(|| "UNKNOWN".to_string()),
                ts_ns: ts_col.value(i),
                price: p,
                size: size_col.map(|c| c.value(i)).unwrap_or(1.0),
                bid: bid_col.map(|c| c.value(i)).unwrap_or(p * 0.9999),
                ask: ask_col.map(|c| c.value(i)).unwrap_or(p * 1.0001),
                bid_size: bid_size_col.map(|c| c.value(i)).unwrap_or(10.0),
                ask_size: ask_size_col.map(|c| c.value(i)).unwrap_or(10.0),
            });
        }
    }
    Ok(ticks)
}

/// Reads L1 ticks from either a single `.parquet` file or a Hive-partitioned
/// (`year=YYYY/month=MM/part-*.parquet`) dataset directory.
pub fn read_ticks_parquet(path: &Path) -> Result<Vec<Tick>> {
    if path.is_dir() {
        let stats = resolve_pruned_parquet_files(path, None, None)?;
        let mut all = Vec::new();
        for f in &stats.files {
            all.extend(read_ticks_parquet_single_file(f)?);
        }
        return Ok(all);
    }
    read_ticks_parquet_single_file(path)
}

pub fn parse_bars_csv(bytes: &[u8], default_symbol: &str) -> Result<Vec<Bar>> {
    parse_bars_csv_reader(Cursor::new(bytes), default_symbol)
}

pub fn parse_bars_csv_file(path: &Path, default_symbol: &str) -> Result<Vec<Bar>> {
    let file = File::open(path).with_context(|| format!("open bar CSV {}", path.display()))?;
    parse_bars_csv_reader(std::io::BufReader::new(file), default_symbol)
}

pub fn parse_bars_csv_reader<R: std::io::Read>(
    reader: R,
    default_symbol: &str,
) -> Result<Vec<Bar>> {
    let mut rdr = csv::ReaderBuilder::new().flexible(true).from_reader(reader);
    let headers: Vec<String> = rdr
        .headers()?
        .iter()
        .map(|h| h.trim().to_ascii_lowercase())
        .collect();

    let find_col = |names: &[&str]| -> Option<usize> {
        names
            .iter()
            .find_map(|n| headers.iter().position(|h| h == n))
    };

    let ts_idx = find_col(&["ts_ns", "timestamp", "time", "datetime", "date"])
        .ok_or_else(|| anyhow!("CSV missing timestamp/date column (found headers: {headers:?})"))?;
    let sym_idx = find_col(&["symbol", "ticker", "asset"]);
    let open_idx = find_col(&["open", "o"]).ok_or_else(|| anyhow!("CSV missing open column"))?;
    let high_idx = find_col(&["high", "h"]).ok_or_else(|| anyhow!("CSV missing high column"))?;
    let low_idx = find_col(&["low", "l"]).ok_or_else(|| anyhow!("CSV missing low column"))?;
    let close_idx = find_col(&["close", "c", "adj close", "adj_close"])
        .ok_or_else(|| anyhow!("CSV missing close column"))?;
    let vol_idx = find_col(&["volume", "vol", "v"]);

    let mut bars = Vec::new();
    for rec in rdr.records() {
        let rec = rec?;
        let Some(ts_raw) = rec.get(ts_idx) else {
            continue;
        };
        let Some(ts_ns) = parse_timestamp_ns(ts_raw) else {
            continue;
        };
        let symbol = sym_idx
            .and_then(|i| rec.get(i))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or(default_symbol)
            .to_uppercase();
        let parse_f = |idx: usize| rec.get(idx).and_then(|s| s.trim().parse::<f64>().ok());
        let (Some(open), Some(high), Some(low), Some(close)) = (
            parse_f(open_idx),
            parse_f(high_idx),
            parse_f(low_idx),
            parse_f(close_idx),
        ) else {
            continue;
        };
        let volume = vol_idx.and_then(parse_f).unwrap_or(0.0);
        bars.push(Bar {
            symbol,
            ts_ns,
            open,
            high,
            low,
            close,
            volume,
        });
    }
    Ok(bars)
}

pub fn parse_ticks_csv(bytes: &[u8], default_symbol: &str) -> Result<Vec<Tick>> {
    parse_ticks_csv_reader(Cursor::new(bytes), default_symbol)
}

pub fn parse_ticks_csv_file(path: &Path, default_symbol: &str) -> Result<Vec<Tick>> {
    let file = File::open(path).with_context(|| format!("open tick CSV {}", path.display()))?;
    parse_ticks_csv_reader(std::io::BufReader::new(file), default_symbol)
}

pub fn parse_ticks_csv_reader<R: std::io::Read>(
    reader: R,
    default_symbol: &str,
) -> Result<Vec<Tick>> {
    let mut rdr = csv::ReaderBuilder::new().flexible(true).from_reader(reader);
    let headers: Vec<String> = rdr
        .headers()?
        .iter()
        .map(|h| h.trim().to_ascii_lowercase())
        .collect();

    let find_col = |names: &[&str]| -> Option<usize> {
        names
            .iter()
            .find_map(|n| headers.iter().position(|h| h == n))
    };

    let ts_idx = find_col(&["ts_ns", "timestamp", "time", "datetime"])
        .ok_or_else(|| anyhow!("Tick CSV missing timestamp column"))?;
    let sym_idx = find_col(&["symbol", "ticker"]);
    let price_idx = find_col(&["price", "last", "close"])
        .ok_or_else(|| anyhow!("Tick CSV missing price column"))?;
    let size_idx = find_col(&["size", "qty", "quantity", "volume"]);
    let bid_idx = find_col(&["bid", "bid_price"]);
    let ask_idx = find_col(&["ask", "ask_price"]);
    let bid_sz_idx = find_col(&["bid_size", "bid_qty"]);
    let ask_sz_idx = find_col(&["ask_size", "ask_qty"]);

    let mut ticks = Vec::new();
    for rec in rdr.records() {
        let rec = rec?;
        let Some(ts_ns) = rec.get(ts_idx).and_then(parse_timestamp_ns) else {
            continue;
        };
        let parse_f = |idx: usize| rec.get(idx).and_then(|s| s.trim().parse::<f64>().ok());
        let Some(price) = parse_f(price_idx) else {
            continue;
        };
        let symbol = sym_idx
            .and_then(|i| rec.get(i))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or(default_symbol)
            .to_uppercase();
        ticks.push(Tick {
            symbol,
            ts_ns,
            price,
            size: size_idx.and_then(parse_f).unwrap_or(1.0),
            bid: bid_idx.and_then(parse_f).unwrap_or(price * 0.9999),
            ask: ask_idx.and_then(parse_f).unwrap_or(price * 1.0001),
            bid_size: bid_sz_idx.and_then(parse_f).unwrap_or(10.0),
            ask_size: ask_sz_idx.and_then(parse_f).unwrap_or(10.0),
        });
    }
    Ok(ticks)
}

/// Neutralizes spreadsheet formula execution (CSV Injection / DDE) on string cells
/// starting with `=`, `+`, `-`, `@`, `\t`, or `\r`.
pub fn sanitize_csv_cell(val: &str) -> String {
    let trimmed_start = val.trim_start_matches(' ');
    if val.starts_with(['=', '+', '-', '@', '\t', '\r'])
        || trimmed_start.starts_with(['=', '+', '-', '@', '\t', '\r'])
    {
        format!("'{val}")
    } else {
        val.to_string()
    }
}

pub fn bars_to_csv(bars: &[Bar]) -> Result<String> {
    let mut wtr = csv::Writer::from_writer(Vec::new());
    wtr.write_record([
        "timestamp",
        "symbol",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ])?;
    for b in bars {
        wtr.write_record([
            b.ts_ns.to_string(),
            sanitize_csv_cell(&b.symbol),
            format!("{:.6}", b.open),
            format!("{:.6}", b.high),
            format!("{:.6}", b.low),
            format!("{:.6}", b.close),
            format!("{:.4}", b.volume),
        ])?;
    }
    let bytes = wtr.into_inner()?;
    Ok(String::from_utf8(bytes)?)
}

pub(super) fn decode_bars_batch(batch: &RecordBatch, out: &mut Vec<MarketEvent>) -> Result<()> {
    let sym_col = batch
        .column_by_name("symbol")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let ts_col = batch
        .column_by_name("ts_ns")
        .or_else(|| batch.column_by_name("timestamp"))
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| anyhow!("Parquet missing Int64 ts_ns/timestamp column"))?;
    let open_col = batch
        .column_by_name("open")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("Parquet missing Float64 open column"))?;
    let high_col = batch
        .column_by_name("high")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("Parquet missing Float64 high column"))?;
    let low_col = batch
        .column_by_name("low")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("Parquet missing Float64 low column"))?;
    let close_col = batch
        .column_by_name("close")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("Parquet missing Float64 close column"))?;
    let vol_col = batch
        .column_by_name("volume")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());

    out.reserve(batch.num_rows());
    for i in 0..batch.num_rows() {
        out.push(MarketEvent::Bar(Bar {
            symbol: sym_col
                .map(|c| c.value(i).to_string())
                .unwrap_or_else(|| "UNKNOWN".to_string()),
            ts_ns: ts_col.value(i),
            open: open_col.value(i),
            high: high_col.value(i),
            low: low_col.value(i),
            close: close_col.value(i),
            volume: vol_col.map(|c| c.value(i)).unwrap_or(0.0),
        }));
    }
    Ok(())
}

pub(super) fn decode_ticks_batch(batch: &RecordBatch, out: &mut Vec<MarketEvent>) -> Result<()> {
    let sym_col = batch
        .column_by_name("symbol")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let ts_col = batch
        .column_by_name("ts_ns")
        .or_else(|| batch.column_by_name("timestamp"))
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| anyhow!("Parquet missing Int64 ts_ns column"))?;
    let price_col = batch
        .column_by_name("price")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| anyhow!("Parquet missing Float64 price column"))?;
    let size_col = batch
        .column_by_name("size")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let bid_col = batch
        .column_by_name("bid")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let ask_col = batch
        .column_by_name("ask")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let bid_size_col = batch
        .column_by_name("bid_size")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let ask_size_col = batch
        .column_by_name("ask_size")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());

    out.reserve(batch.num_rows());
    for i in 0..batch.num_rows() {
        let p = price_col.value(i);
        out.push(MarketEvent::Tick(Tick {
            symbol: sym_col
                .map(|c| c.value(i).to_string())
                .unwrap_or_else(|| "UNKNOWN".to_string()),
            ts_ns: ts_col.value(i),
            price: p,
            size: size_col.map(|c| c.value(i)).unwrap_or(1.0),
            bid: bid_col.map(|c| c.value(i)).unwrap_or(p * 0.9999),
            ask: ask_col.map(|c| c.value(i)).unwrap_or(p * 1.0001),
            bid_size: bid_size_col.map(|c| c.value(i)).unwrap_or(10.0),
            ask_size: ask_size_col.map(|c| c.value(i)).unwrap_or(10.0),
        }));
    }
    Ok(())
}
