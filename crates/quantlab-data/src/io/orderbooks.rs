use anyhow::{anyhow, Context, Result};
use arrow_array::builder::{Float64Builder, Int64Builder, ListBuilder, StringBuilder};
use arrow_array::{Array, Float64Array, Int64Array, ListArray, RecordBatch, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use quantlab_core::{parse_timestamp_ns, MarketEvent, OrderBookLevel, OrderBookSnapshot, Tick};
use serde_json::{json, Value};
use std::fs::File;
use std::io::{BufRead, BufReader, Cursor};
use std::path::Path;
use std::sync::Arc;

use super::{
    bars_ticks::sanitize_csv_cell, orderbook_l2_schema, partitions::resolve_pruned_parquet_files,
};

/// Writes multi-level L2 `OrderBookSnapshot` rows to Snappy-compressed columnar Parquet.
pub fn write_orderbooks_parquet(path: &Path, books: &[OrderBookSnapshot]) -> Result<()> {
    let events: Vec<MarketEvent> = books.iter().cloned().map(MarketEvent::OrderBook).collect();
    write_l2_events_parquet(path, &events, None)
}

/// Writes multi-level L2 `OrderBookSnapshot` snapshots plus optional interleaved aggressor
/// `MarketEvent::Tick` trades and exchange sequence IDs to Snappy-compressed columnar Parquet.
pub fn write_l2_events_parquet(
    path: &Path,
    events: &[MarketEvent],
    seq_ids: Option<&[Option<i64>]>,
) -> Result<()> {
    let schema = orderbook_l2_schema();
    let n = events.len();
    let mut sym_b = StringBuilder::with_capacity(n, n * 8);
    let mut ts_b = Int64Builder::with_capacity(n);
    let mut kind_b = StringBuilder::with_capacity(n, n * 5);
    let mut seq_b = Int64Builder::with_capacity(n);
    let mut tr_px_b = Float64Builder::with_capacity(n);
    let mut tr_sz_b = Float64Builder::with_capacity(n);
    let mut tr_bid_b = Float64Builder::with_capacity(n);
    let mut tr_ask_b = Float64Builder::with_capacity(n);
    let mut bid_px_list = ListBuilder::new(Float64Builder::new());
    let mut bid_sz_list = ListBuilder::new(Float64Builder::new());
    let mut ask_px_list = ListBuilder::new(Float64Builder::new());
    let mut ask_sz_list = ListBuilder::new(Float64Builder::new());

    for (idx, ev) in events.iter().enumerate() {
        let seq = seq_ids.and_then(|s| s.get(idx).copied()).flatten();
        match ev {
            MarketEvent::OrderBook(ob) => {
                sym_b.append_value(&ob.symbol);
                ts_b.append_value(ob.ts_ns);
                kind_b.append_value("book");
                seq_b.append_option(seq);
                tr_px_b.append_null();
                tr_sz_b.append_null();
                tr_bid_b.append_null();
                tr_ask_b.append_null();
                for l in &ob.bids {
                    bid_px_list.values().append_value(l.price);
                    bid_sz_list.values().append_value(l.size);
                }
                bid_px_list.append(true);
                bid_sz_list.append(true);
                for l in &ob.asks {
                    ask_px_list.values().append_value(l.price);
                    ask_sz_list.values().append_value(l.size);
                }
                ask_px_list.append(true);
                ask_sz_list.append(true);
            }
            MarketEvent::Tick(t) => {
                sym_b.append_value(&t.symbol);
                ts_b.append_value(t.ts_ns);
                kind_b.append_value("trade");
                seq_b.append_option(seq);
                tr_px_b.append_value(t.price);
                tr_sz_b.append_value(t.size);
                tr_bid_b.append_value(t.bid);
                tr_ask_b.append_value(t.ask);
                if t.bid > 0.0 && t.bid_size > 0.0 {
                    bid_px_list.values().append_value(t.bid);
                    bid_sz_list.values().append_value(t.bid_size);
                }
                bid_px_list.append(true);
                bid_sz_list.append(true);
                if t.ask > 0.0 && t.ask_size > 0.0 {
                    ask_px_list.values().append_value(t.ask);
                    ask_sz_list.values().append_value(t.ask_size);
                }
                ask_px_list.append(true);
                ask_sz_list.append(true);
            }
            MarketEvent::Bar(_) | MarketEvent::OptionChain(_) | MarketEvent::TradingHalt { .. } => {
                return Err(anyhow!(
                    "Bar events cannot be written to L2 OrderBook Parquet"
                ));
            }
        }
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(sym_b.finish()),
            Arc::new(ts_b.finish()),
            Arc::new(kind_b.finish()),
            Arc::new(seq_b.finish()),
            Arc::new(tr_px_b.finish()),
            Arc::new(tr_sz_b.finish()),
            Arc::new(tr_bid_b.finish()),
            Arc::new(tr_ask_b.finish()),
            Arc::new(bid_px_list.finish()),
            Arc::new(bid_sz_list.finish()),
            Arc::new(ask_px_list.finish()),
            Arc::new(ask_sz_list.finish()),
        ],
    )?;

    let file =
        File::create(path).with_context(|| format!("create L2 parquet {}", path.display()))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn decode_f64_list_row(col: Option<&ListArray>, row: usize) -> Vec<f64> {
    let Some(list) = col else {
        return Vec::new();
    };
    if list.is_null(row) {
        return Vec::new();
    }
    let arr = list.value(row);
    let Some(f_arr) = arr.as_any().downcast_ref::<Float64Array>() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(f_arr.len());
    for i in 0..f_arr.len() {
        if !f_arr.is_null(i) {
            out.push(f_arr.value(i));
        }
    }
    out
}

pub(super) fn decode_l2_batch(batch: &RecordBatch, out: &mut Vec<MarketEvent>) -> Result<()> {
    let sym_col = batch
        .column_by_name("symbol")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let ts_col = batch
        .column_by_name("ts_ns")
        .or_else(|| batch.column_by_name("timestamp"))
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| anyhow!("L2 Parquet missing Int64 ts_ns/timestamp column"))?;
    let kind_col = batch
        .column_by_name("event_kind")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let tr_px_col = batch
        .column_by_name("trade_price")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let tr_sz_col = batch
        .column_by_name("trade_size")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let tr_bid_col = batch
        .column_by_name("trade_bid")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
    let tr_ask_col = batch
        .column_by_name("trade_ask")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>());

    let bid_px_list = batch
        .column_by_name("bid_prices")
        .and_then(|c| c.as_any().downcast_ref::<ListArray>());
    let bid_sz_list = batch
        .column_by_name("bid_sizes")
        .and_then(|c| c.as_any().downcast_ref::<ListArray>());
    let ask_px_list = batch
        .column_by_name("ask_prices")
        .and_then(|c| c.as_any().downcast_ref::<ListArray>());
    let ask_sz_list = batch
        .column_by_name("ask_sizes")
        .and_then(|c| c.as_any().downcast_ref::<ListArray>());

    let has_lists = bid_px_list.is_some() || ask_px_list.is_some();
    let mut flat_levels = Vec::new();
    if !has_lists {
        for idx in 0..=25 {
            let bp = batch
                .column_by_name(&format!("bid_px_{idx}"))
                .or_else(|| batch.column_by_name(&format!("bid_price_{idx}")))
                .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
            let bs = batch
                .column_by_name(&format!("bid_sz_{idx}"))
                .or_else(|| batch.column_by_name(&format!("bid_size_{idx}")))
                .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
            let ap = batch
                .column_by_name(&format!("ask_px_{idx}"))
                .or_else(|| batch.column_by_name(&format!("ask_price_{idx}")))
                .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
            let asz = batch
                .column_by_name(&format!("ask_sz_{idx}"))
                .or_else(|| batch.column_by_name(&format!("ask_size_{idx}")))
                .and_then(|c| c.as_any().downcast_ref::<Float64Array>());
            if bp.is_some() || ap.is_some() {
                flat_levels.push((bp, bs, ap, asz));
            }
        }
        if flat_levels.is_empty() {
            return Err(anyhow!(
                "L2 Parquet missing bid_prices/ask_prices list columns or bid_px_N/ask_px_N columns"
            ));
        }
    }

    for row in 0..batch.num_rows() {
        let symbol = sym_col
            .filter(|c| !c.is_null(row))
            .map(|c| c.value(row).to_string())
            .unwrap_or_else(|| "UNKNOWN".to_string());
        let ts_ns = ts_col.value(row);
        let kind = kind_col
            .filter(|c| !c.is_null(row))
            .map(|c| c.value(row))
            .unwrap_or("book");

        let (bids, asks) = if has_lists {
            let bps = decode_f64_list_row(bid_px_list, row);
            let bss = decode_f64_list_row(bid_sz_list, row);
            let aps = decode_f64_list_row(ask_px_list, row);
            let ass = decode_f64_list_row(ask_sz_list, row);
            let bids: Vec<OrderBookLevel> = bps
                .into_iter()
                .enumerate()
                .filter_map(|(j, px)| {
                    let sz = bss.get(j).copied().unwrap_or(0.0);
                    if px > 0.0 && sz > 0.0 {
                        Some(OrderBookLevel {
                            price: px,
                            size: sz,
                        })
                    } else {
                        None
                    }
                })
                .collect();
            let asks: Vec<OrderBookLevel> = aps
                .into_iter()
                .enumerate()
                .filter_map(|(j, px)| {
                    let sz = ass.get(j).copied().unwrap_or(0.0);
                    if px > 0.0 && sz > 0.0 {
                        Some(OrderBookLevel {
                            price: px,
                            size: sz,
                        })
                    } else {
                        None
                    }
                })
                .collect();
            (bids, asks)
        } else {
            let mut bids = Vec::new();
            let mut asks = Vec::new();
            for &(bp, bs, ap, asz) in &flat_levels {
                if let (Some(p_col), Some(s_col)) = (bp, bs) {
                    if !p_col.is_null(row) && !s_col.is_null(row) {
                        let px = p_col.value(row);
                        let sz = s_col.value(row);
                        if px > 0.0 && sz > 0.0 {
                            bids.push(OrderBookLevel {
                                price: px,
                                size: sz,
                            });
                        }
                    }
                }
                if let (Some(p_col), Some(s_col)) = (ap, asz) {
                    if !p_col.is_null(row) && !s_col.is_null(row) {
                        let px = p_col.value(row);
                        let sz = s_col.value(row);
                        if px > 0.0 && sz > 0.0 {
                            asks.push(OrderBookLevel {
                                price: px,
                                size: sz,
                            });
                        }
                    }
                }
            }
            (bids, asks)
        };

        if kind.eq_ignore_ascii_case("trade") {
            let px = tr_px_col
                .filter(|c| !c.is_null(row))
                .map(|c| c.value(row))
                .unwrap_or(0.0);
            let sz = tr_sz_col
                .filter(|c| !c.is_null(row))
                .map(|c| c.value(row))
                .unwrap_or(0.0);
            if px > 0.0 {
                let bid = tr_bid_col
                    .filter(|c| !c.is_null(row))
                    .map(|c| c.value(row))
                    .or_else(|| bids.first().map(|l| l.price))
                    .unwrap_or(px * 0.9999);
                let ask = tr_ask_col
                    .filter(|c| !c.is_null(row))
                    .map(|c| c.value(row))
                    .or_else(|| asks.first().map(|l| l.price))
                    .unwrap_or(px * 1.0001);
                let bid_size = bids.first().map(|l| l.size).unwrap_or(1.0);
                let ask_size = asks.first().map(|l| l.size).unwrap_or(1.0);
                out.push(MarketEvent::Tick(Tick {
                    symbol,
                    ts_ns,
                    price: px,
                    size: sz.max(0.0),
                    bid,
                    ask,
                    bid_size,
                    ask_size,
                }));
            }
        } else if !bids.is_empty() || !asks.is_empty() {
            out.push(MarketEvent::OrderBook(OrderBookSnapshot {
                symbol,
                ts_ns,
                bids,
                asks,
            }));
        }
    }
    Ok(())
}

fn read_l2_events_parquet_single_file(path: &Path) -> Result<Vec<MarketEvent>> {
    let file = File::open(path).with_context(|| format!("open L2 parquet {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut events = Vec::new();
    for batch_res in reader {
        let batch = batch_res?;
        decode_l2_batch(&batch, &mut events)?;
    }
    Ok(events)
}

/// Reads an L2 Snappy Parquet archive (or Hive-partitioned directory) into a chronological stream
/// of `MarketEvent::OrderBook` (and any interleaved `MarketEvent::Tick` aggressor trades).
pub fn read_l2_events_parquet(path: &Path) -> Result<Vec<MarketEvent>> {
    if path.is_dir() {
        let stats = resolve_pruned_parquet_files(path, None, None)?;
        let mut all = Vec::new();
        for f in &stats.files {
            all.extend(read_l2_events_parquet_single_file(f)?);
        }
        return Ok(all);
    }
    read_l2_events_parquet_single_file(path)
}

pub fn read_orderbooks_parquet(path: &Path) -> Result<Vec<OrderBookSnapshot>> {
    let events = read_l2_events_parquet(path)?;
    Ok(events
        .into_iter()
        .filter_map(|e| match e {
            MarketEvent::OrderBook(ob) => Some(ob),
            _ => None,
        })
        .collect())
}

fn parse_level_array_json(val: &Value) -> Vec<OrderBookLevel> {
    let Some(arr) = val.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Some(pair) = item.as_array() {
            let px = pair
                .first()
                .and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0.0);
            let sz = pair
                .get(1)
                .and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0.0);
            if px > 0.0 && sz > 0.0 {
                out.push(OrderBookLevel {
                    price: px,
                    size: sz,
                });
            }
        } else if let Some(obj) = item.as_object() {
            let px = obj
                .get("price")
                .or_else(|| obj.get("px"))
                .and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0.0);
            let sz = obj
                .get("size")
                .or_else(|| obj.get("qty"))
                .and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0.0);
            if px > 0.0 && sz > 0.0 {
                out.push(OrderBookLevel {
                    price: px,
                    size: sz,
                });
            }
        }
    }
    out
}

pub fn parse_orderbooks_jsonl(bytes: &[u8], default_symbol: &str) -> Result<Vec<MarketEvent>> {
    parse_orderbooks_jsonl_reader(Cursor::new(bytes), default_symbol)
}

pub fn parse_orderbooks_jsonl_file(path: &Path, default_symbol: &str) -> Result<Vec<MarketEvent>> {
    let file = File::open(path).with_context(|| format!("open L2 JSONL {}", path.display()))?;
    parse_orderbooks_jsonl_reader(BufReader::new(file), default_symbol)
}

pub fn parse_orderbooks_jsonl_reader<R: BufRead>(
    reader: R,
    default_symbol: &str,
) -> Result<Vec<MarketEvent>> {
    let mut events = Vec::new();
    for line_res in reader.lines() {
        let line = line_res?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let v: Value =
            serde_json::from_str(trimmed).with_context(|| "Invalid JSON line in L2 JSONL file")?;
        let ts_ns = v
            .get("ts_ns")
            .or_else(|| v.get("timestamp"))
            .or_else(|| v.get("time"))
            .and_then(|t| {
                t.as_i64()
                    .map(|n| parse_timestamp_ns(&n.to_string()).unwrap_or(n))
                    .or_else(|| t.as_str().and_then(parse_timestamp_ns))
            });
        let Some(ts_ns) = ts_ns else {
            continue;
        };
        let symbol = v
            .get("symbol")
            .and_then(|s| s.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_symbol)
            .to_uppercase();

        let kind = v
            .get("kind")
            .or_else(|| v.get("event_kind"))
            .or_else(|| v.get("type"))
            .and_then(|k| k.as_str())
            .unwrap_or("book");
        if kind.eq_ignore_ascii_case("trade") || kind.eq_ignore_ascii_case("tick") {
            let price = v
                .get("price")
                .or_else(|| v.get("trade_price"))
                .and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0.0);
            let size = v
                .get("size")
                .or_else(|| v.get("trade_size"))
                .and_then(|x| {
                    x.as_f64()
                        .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0.0);
            if price > 0.0 {
                let bid = v
                    .get("bid")
                    .and_then(|x| x.as_f64())
                    .unwrap_or(price * 0.9999);
                let ask = v
                    .get("ask")
                    .and_then(|x| x.as_f64())
                    .unwrap_or(price * 1.0001);
                events.push(MarketEvent::Tick(Tick {
                    symbol,
                    ts_ns,
                    price,
                    size,
                    bid,
                    ask,
                    bid_size: v.get("bid_size").and_then(|x| x.as_f64()).unwrap_or(1.0),
                    ask_size: v.get("ask_size").and_then(|x| x.as_f64()).unwrap_or(1.0),
                }));
            }
            continue;
        }

        let bids = v
            .get("bids")
            .map(parse_level_array_json)
            .unwrap_or_default();
        let asks = v
            .get("asks")
            .map(parse_level_array_json)
            .unwrap_or_default();
        if !bids.is_empty() || !asks.is_empty() {
            events.push(MarketEvent::OrderBook(OrderBookSnapshot {
                symbol,
                ts_ns,
                bids,
                asks,
            }));
        }
    }
    Ok(events)
}

pub fn orderbooks_to_jsonl(books: &[OrderBookSnapshot]) -> Result<String> {
    let mut out = String::new();
    for ob in books {
        let bids: Vec<[f64; 2]> = ob.bids.iter().map(|l| [l.price, l.size]).collect();
        let asks: Vec<[f64; 2]> = ob.asks.iter().map(|l| [l.price, l.size]).collect();
        let line = serde_json::to_string(&json!({
            "symbol": ob.symbol,
            "ts_ns": ob.ts_ns,
            "bids": bids,
            "asks": asks,
        }))?;
        out.push_str(&line);
        out.push('\n');
    }
    Ok(out)
}

pub fn parse_orderbooks_csv(bytes: &[u8], default_symbol: &str) -> Result<Vec<OrderBookSnapshot>> {
    parse_orderbooks_csv_reader(Cursor::new(bytes), default_symbol)
}

pub fn parse_orderbooks_csv_file(
    path: &Path,
    default_symbol: &str,
) -> Result<Vec<OrderBookSnapshot>> {
    let file = File::open(path).with_context(|| format!("open L2 CSV {}", path.display()))?;
    parse_orderbooks_csv_reader(BufReader::new(file), default_symbol)
}

pub fn parse_orderbooks_csv_reader<R: std::io::Read>(
    reader: R,
    default_symbol: &str,
) -> Result<Vec<OrderBookSnapshot>> {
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
        .ok_or_else(|| anyhow!("L2 CSV missing timestamp column"))?;
    let sym_idx = find_col(&["symbol", "ticker"]);
    let json_bids_idx = find_col(&["bids", "bids_json"]);
    let json_asks_idx = find_col(&["asks", "asks_json"]);

    type LevelColGroup = (Option<usize>, Option<usize>, Option<usize>, Option<usize>);
    let mut level_cols: Vec<LevelColGroup> = Vec::new();
    for lvl in 0..=25 {
        let bp = find_col(&[
            &format!("bid_px_{lvl}"),
            &format!("bid_price_{lvl}"),
            &format!("bid{lvl}_px"),
        ]);
        let bs = find_col(&[
            &format!("bid_sz_{lvl}"),
            &format!("bid_size_{lvl}"),
            &format!("bid_qty_{lvl}"),
            &format!("bid{lvl}_sz"),
        ]);
        let ap = find_col(&[
            &format!("ask_px_{lvl}"),
            &format!("ask_price_{lvl}"),
            &format!("ask{lvl}_px"),
        ]);
        let asz = find_col(&[
            &format!("ask_sz_{lvl}"),
            &format!("ask_size_{lvl}"),
            &format!("ask_qty_{lvl}"),
            &format!("ask{lvl}_sz"),
        ]);
        if bp.is_some() || ap.is_some() {
            level_cols.push((bp, bs, ap, asz));
        }
    }

    if json_bids_idx.is_none() && json_asks_idx.is_none() && level_cols.is_empty() {
        return Err(anyhow!(
            "L2 CSV missing depth columns (expected bid_px_1/bid_sz_1/ask_px_1/ask_sz_1 or bids/asks JSON)"
        ));
    }

    let mut out = Vec::new();
    for rec in rdr.records() {
        let rec = rec?;
        let Some(ts_ns) = rec.get(ts_idx).and_then(parse_timestamp_ns) else {
            continue;
        };
        let symbol = sym_idx
            .and_then(|i| rec.get(i))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_symbol)
            .to_uppercase();

        let mut bids = Vec::new();
        let mut asks = Vec::new();

        if let Some(bi) = json_bids_idx {
            if let Some(raw_b) = rec.get(bi) {
                if let Ok(v) = serde_json::from_str::<Value>(raw_b) {
                    bids.extend(parse_level_array_json(&v));
                }
            }
        }
        if let Some(ai) = json_asks_idx {
            if let Some(raw_a) = rec.get(ai) {
                if let Ok(v) = serde_json::from_str::<Value>(raw_a) {
                    asks.extend(parse_level_array_json(&v));
                }
            }
        }

        let parse_f = |idx: usize| rec.get(idx).and_then(|s| s.trim().parse::<f64>().ok());
        for &(bp, bs, ap, asz) in &level_cols {
            if let (Some(p_i), Some(s_i)) = (bp, bs) {
                if let (Some(px), Some(sz)) = (parse_f(p_i), parse_f(s_i)) {
                    if px > 0.0 && sz > 0.0 {
                        bids.push(OrderBookLevel {
                            price: px,
                            size: sz,
                        });
                    }
                }
            }
            if let (Some(p_i), Some(s_i)) = (ap, asz) {
                if let (Some(px), Some(sz)) = (parse_f(p_i), parse_f(s_i)) {
                    if px > 0.0 && sz > 0.0 {
                        asks.push(OrderBookLevel {
                            price: px,
                            size: sz,
                        });
                    }
                }
            }
        }

        if !bids.is_empty() || !asks.is_empty() {
            out.push(OrderBookSnapshot {
                symbol,
                ts_ns,
                bids,
                asks,
            });
        }
    }
    Ok(out)
}

pub fn orderbooks_to_csv(books: &[OrderBookSnapshot]) -> Result<String> {
    let max_depth = books
        .iter()
        .map(|b| b.bids.len().max(b.asks.len()))
        .max()
        .unwrap_or(5)
        .clamp(1, 20);
    let mut wtr = csv::Writer::from_writer(Vec::new());
    let mut headers = vec![
        "timestamp".to_string(),
        "symbol".to_string(),
        "depth_levels".to_string(),
    ];
    for lvl in 1..=max_depth {
        headers.push(format!("bid_px_{lvl}"));
        headers.push(format!("bid_sz_{lvl}"));
        headers.push(format!("ask_px_{lvl}"));
        headers.push(format!("ask_sz_{lvl}"));
    }
    wtr.write_record(&headers)?;

    for ob in books {
        let mut row = Vec::with_capacity(3 + max_depth * 4);
        row.push(ob.ts_ns.to_string());
        row.push(sanitize_csv_cell(&ob.symbol));
        row.push(ob.bids.len().max(ob.asks.len()).to_string());
        for i in 0..max_depth {
            if let Some(b) = ob.bids.get(i) {
                row.push(format!("{:.6}", b.price));
                row.push(format!("{:.6}", b.size));
            } else {
                row.push(String::new());
                row.push(String::new());
            }
            if let Some(a) = ob.asks.get(i) {
                row.push(format!("{:.6}", a.price));
                row.push(format!("{:.6}", a.size));
            } else {
                row.push(String::new());
                row.push(String::new());
            }
        }
        wtr.write_record(&row)?;
    }
    Ok(String::from_utf8(wtr.into_inner()?)?)
}
