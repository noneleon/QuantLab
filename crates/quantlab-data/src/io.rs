use anyhow::{anyhow, Context, Result};
use arrow_array::builder::{Float64Builder, Int64Builder, ListBuilder, StringBuilder};
use arrow_array::{Array, Float64Array, Int64Array, ListArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use quantlab_core::{
    parse_timestamp_ns, Bar, DatasetSchemaKind, MarketEvent, OrderBookLevel, OrderBookSnapshot,
    Tick,
};
use serde_json::{json, Value};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufRead, BufReader, Cursor};
use std::path::Path;
use std::sync::Arc;

use crate::DatasetInfo;

fn market_event_priority(ev: &MarketEvent) -> u8 {
    match ev {
        MarketEvent::TradingHalt { .. } => 0,
        MarketEvent::Bar(_) => 1,
        MarketEvent::Tick(_) => 2,
        MarketEvent::OrderBook(_) => 3,
        MarketEvent::OptionChain(_) => 4,
    }
}

/// Deterministically merges heterogeneous `MarketEvent` streams (`Bar`, `Tick`, `OrderBook`,
/// `OptionChain`) using a K-way min-heap ordered by `(ts_ns, event_priority, dataset_rank, row_seq)`.
pub fn merge_event_streams_kway(streams: Vec<Vec<MarketEvent>>) -> Vec<MarketEvent> {
    if streams.is_empty() {
        return Vec::new();
    }
    if streams.len() == 1 {
        return streams.into_iter().next().unwrap_or_default();
    }
    let total: usize = streams.iter().map(Vec::len).sum();
    let mut iters: Vec<std::vec::IntoIter<MarketEvent>> =
        streams.into_iter().map(IntoIterator::into_iter).collect();
    let mut heap: BinaryHeap<Reverse<(i64, u8, usize, usize)>> =
        BinaryHeap::with_capacity(iters.len());
    let mut heads: Vec<Option<MarketEvent>> = vec![None; iters.len()];
    let mut seqs: Vec<usize> = vec![0; iters.len()];

    for (rank, iter) in iters.iter_mut().enumerate() {
        if let Some(ev) = iter.next() {
            heap.push(Reverse((ev.ts_ns(), market_event_priority(&ev), rank, 0)));
            heads[rank] = Some(ev);
        }
    }

    let mut out = Vec::with_capacity(total);
    while let Some(Reverse((_, _, rank, _))) = heap.pop() {
        if let Some(ev) = heads[rank].take() {
            out.push(ev);
        }
        if let Some(next_ev) = iters[rank].next() {
            seqs[rank] += 1;
            heap.push(Reverse((
                next_ev.ts_ns(),
                market_event_priority(&next_ev),
                rank,
                seqs[rank],
            )));
            heads[rank] = Some(next_ev);
        }
    }
    out
}

fn bar_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("ts_ns", DataType::Int64, false),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

fn tick_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("ts_ns", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
        Field::new("size", DataType::Float64, false),
        Field::new("bid", DataType::Float64, false),
        Field::new("ask", DataType::Float64, false),
        Field::new("bid_size", DataType::Float64, false),
        Field::new("ask_size", DataType::Float64, false),
    ]))
}

fn orderbook_l2_schema() -> Arc<Schema> {
    let list_item = Arc::new(Field::new("item", DataType::Float64, true));
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("ts_ns", DataType::Int64, false),
        Field::new("event_kind", DataType::Utf8, false), // "book" | "trade"
        Field::new("seq_id", DataType::Int64, true),
        Field::new("trade_price", DataType::Float64, true),
        Field::new("trade_size", DataType::Float64, true),
        Field::new("trade_bid", DataType::Float64, true),
        Field::new("trade_ask", DataType::Float64, true),
        Field::new("bid_prices", DataType::List(list_item.clone()), true),
        Field::new("bid_sizes", DataType::List(list_item.clone()), true),
        Field::new("ask_prices", DataType::List(list_item.clone()), true),
        Field::new("ask_sizes", DataType::List(list_item), true),
    ]))
}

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

pub fn read_bars_parquet(path: &Path) -> Result<Vec<Bar>> {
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

pub fn read_ticks_parquet(path: &Path) -> Result<Vec<Tick>> {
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

/// Reads an L2 Snappy Parquet archive into a chronological stream of `MarketEvent::OrderBook`
/// (and any interleaved `MarketEvent::Tick` aggressor trades). Also supports flat-column
/// `bid_px_1`/`bid_sz_1`..`ask_px_N`/`ask_sz_N` external L2 Parquet layouts.
pub fn read_l2_events_parquet(path: &Path) -> Result<Vec<MarketEvent>> {
    let file = File::open(path).with_context(|| format!("open L2 parquet {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut events = Vec::new();

    for batch_res in reader {
        let batch = batch_res?;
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

        // Discover flat fallback columns (`bid_px_0..` or `bid_px_1..`) if list columns are absent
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
                    events.push(MarketEvent::Tick(Tick {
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
                events.push(MarketEvent::OrderBook(OrderBookSnapshot {
                    symbol,
                    ts_ns,
                    bids,
                    asks,
                }));
            }
        }
    }

    Ok(events)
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

fn option_chain_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("ts_ns", DataType::Int64, false),
        Field::new("underlying", DataType::Utf8, false),
        Field::new("underlying_px", DataType::Float64, false),
        Field::new("expiry_ymd", DataType::Int64, false),
        Field::new("strike", DataType::Float64, false),
        Field::new("is_call", DataType::Int64, false),
        Field::new("bid", DataType::Float64, false),
        Field::new("ask", DataType::Float64, false),
        Field::new("bid_sz", DataType::Float64, false),
        Field::new("ask_sz", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("open_interest", DataType::Float64, false),
        Field::new("mark_iv", DataType::Float64, false),
    ]))
}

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

/// Reads columnar Snappy Parquet option chain quotes into grouped chronological `OptionChainSnapshot`s.
pub fn read_option_chains_parquet(path: &Path) -> Result<Vec<quantlab_core::OptionChainSnapshot>> {
    let file = File::open(path).with_context(|| format!("open parquet {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut grouped: std::collections::BTreeMap<(i64, String), quantlab_core::OptionChainSnapshot> =
        std::collections::BTreeMap::new();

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

/// Default Arrow `RecordBatch` size for out-of-core Parquet streaming replay.
/// Combined with a 2-batch prefetch buffer, peak decoded memory stays well under 256 MB.
pub const DEFAULT_STREAMING_BATCH_SIZE: usize = 16_384;

fn decode_bars_batch(batch: &RecordBatch, out: &mut Vec<MarketEvent>) -> Result<()> {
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

fn decode_ticks_batch(batch: &RecordBatch, out: &mut Vec<MarketEvent>) -> Result<()> {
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

fn decode_l2_batch(batch: &RecordBatch, out: &mut Vec<MarketEvent>) -> Result<()> {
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

fn finalize_option_snapshot(mut ch: quantlab_core::OptionChainSnapshot) -> MarketEvent {
    ch.contracts.sort_by(|a, b| {
        a.expiry_ymd
            .cmp(&b.expiry_ymd)
            .then_with(|| a.strike.total_cmp(&b.strike))
            .then_with(|| a.right.is_call().cmp(&b.right.is_call()))
    });
    MarketEvent::OptionChain(Arc::new(ch))
}

fn decode_option_chain_batch_streaming(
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

/// Out-of-core bounded-memory Parquet iterator backed by a dedicated prefetch thread
/// and a 2-batch bounded channel (`sync_channel(2)`), keeping peak decoded memory bounded
/// regardless of total file row count across `Bars`, `Ticks`, `OrderBookL2`, and `OptionChain`.
pub struct StreamingParquetEventIter {
    rx: std::sync::mpsc::Receiver<Result<Vec<MarketEvent>>>,
    buf: std::vec::IntoIter<MarketEvent>,
    done: bool,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl StreamingParquetEventIter {
    pub fn open(path: &Path, kind: DatasetSchemaKind, batch_size: usize) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("open parquet {}", path.display()))?;
        let eff_batch = batch_size.max(1);
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?
            .with_batch_size(eff_batch)
            .build()?;
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<Vec<MarketEvent>>>(2);
        let worker = std::thread::Builder::new()
            .name("ql-parquet-stream".to_string())
            .spawn(move || {
                let mut current_chain: Option<quantlab_core::OptionChainSnapshot> = None;
                for batch_res in reader {
                    let batch = match batch_res {
                        Ok(b) => b,
                        Err(e) => {
                            let _ = tx.send(Err(anyhow!("parquet batch read error: {e}")));
                            return;
                        }
                    };
                    let mut events = Vec::new();
                    let res = match kind {
                        DatasetSchemaKind::Bars => decode_bars_batch(&batch, &mut events),
                        DatasetSchemaKind::Ticks => decode_ticks_batch(&batch, &mut events),
                        DatasetSchemaKind::OrderBookL2 => decode_l2_batch(&batch, &mut events),
                        DatasetSchemaKind::OptionChain => decode_option_chain_batch_streaming(
                            &batch,
                            &mut current_chain,
                            &mut events,
                        ),
                    };
                    if let Err(e) = res {
                        let _ = tx.send(Err(e));
                        return;
                    }
                    if !events.is_empty() && tx.send(Ok(events)).is_err() {
                        return;
                    }
                }
                if let Some(last_ch) = current_chain.take() {
                    let _ = tx.send(Ok(vec![finalize_option_snapshot(last_ch)]));
                }
            })
            .context("spawn parquet streaming prefetch thread")?;

        Ok(Self {
            rx,
            buf: Vec::new().into_iter(),
            done: false,
            worker: Some(worker),
        })
    }
}

impl Iterator for StreamingParquetEventIter {
    type Item = Result<MarketEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(ev) = self.buf.next() {
                return Some(Ok(ev));
            }
            if self.done {
                return None;
            }
            match self.rx.recv() {
                Ok(Ok(batch)) => {
                    self.buf = batch.into_iter();
                }
                Ok(Err(e)) => {
                    self.done = true;
                    return Some(Err(e));
                }
                Err(_) => {
                    self.done = true;
                    return None;
                }
            }
        }
    }
}

impl Drop for StreamingParquetEventIter {
    fn drop(&mut self) {
        self.done = true;
        // Drop receiver first so the prefetch thread wakes up and exits promptly if blocked on send.
        let (_, dummy_rx) = std::sync::mpsc::sync_channel(0);
        let old_rx = std::mem::replace(&mut self.rx, dummy_rx);
        drop(old_rx);
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

/// Out-of-core K-way timestamp min-heap merger over multiple `StreamingParquetEventIter` streams.
/// Matches `merge_event_streams_kway` ordering `(ts_ns, event_priority, dataset_rank, row_seq)`
/// while keeping at most one head event per stream in memory.
pub struct KWayStreamingEventIter {
    streams: Vec<StreamingParquetEventIter>,
    aliases: Vec<Option<String>>,
    heads: Vec<Option<MarketEvent>>,
    seqs: Vec<usize>,
    heap: BinaryHeap<Reverse<(i64, u8, usize, usize)>>,
    pending_err: Option<anyhow::Error>,
    initialized: bool,
}

impl KWayStreamingEventIter {
    pub fn new(streams: Vec<StreamingParquetEventIter>) -> Self {
        let n = streams.len();
        Self::new_with_aliases(streams, vec![None; n])
    }

    pub fn new_with_aliases(
        streams: Vec<StreamingParquetEventIter>,
        mut aliases: Vec<Option<String>>,
    ) -> Self {
        let n = streams.len();
        aliases.resize(n, None);
        Self {
            streams,
            aliases,
            heads: vec![None; n],
            seqs: vec![0; n],
            heap: BinaryHeap::with_capacity(n),
            pending_err: None,
            initialized: false,
        }
    }

    fn init(&mut self) {
        if self.initialized {
            return;
        }
        self.initialized = true;
        for rank in 0..self.streams.len() {
            match self.streams[rank].next() {
                Some(Ok(ev)) => {
                    let ev = match self.aliases[rank].as_deref() {
                        Some(a) => qualify_event(ev, a),
                        None => ev,
                    };
                    self.heap
                        .push(Reverse((ev.ts_ns(), market_event_priority(&ev), rank, 0)));
                    self.heads[rank] = Some(ev);
                }
                Some(Err(e)) => {
                    self.pending_err = Some(e);
                    break;
                }
                None => {}
            }
        }
    }
}

impl Iterator for KWayStreamingEventIter {
    type Item = Result<MarketEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        if !self.initialized {
            self.init();
        }
        if let Some(e) = self.pending_err.take() {
            return Some(Err(e));
        }
        let Reverse((_, _, rank, _)) = self.heap.pop()?;
        let ev = self.heads[rank].take()?;
        match self.streams[rank].next() {
            Some(Ok(next_ev)) => {
                let next_ev = match self.aliases[rank].as_deref() {
                    Some(a) => qualify_event(next_ev, a),
                    None => next_ev,
                };
                self.seqs[rank] += 1;
                self.heap.push(Reverse((
                    next_ev.ts_ns(),
                    market_event_priority(&next_ev),
                    rank,
                    self.seqs[rank],
                )));
                self.heads[rank] = Some(next_ev);
            }
            Some(Err(e)) => {
                self.pending_err = Some(e);
            }
            None => {}
        }
        Some(Ok(ev))
    }
}

/// Parses `"dataset_name@ALIAS"` into `("dataset_name", Some("ALIAS"))` (or `("dataset_name", None)`).
pub fn parse_dataset_spec(raw: &str) -> (&str, Option<&str>) {
    let trimmed = raw.trim();
    if let Some((name, alias)) = trimmed.split_once('@') {
        let n = name.trim();
        let a = alias.trim();
        if !n.is_empty() && !a.is_empty() {
            return (n, Some(a));
        }
    }
    (trimmed, None)
}

/// Qualifies `symbol` as uppercase `BASE@ALIAS`, stripping any pre-existing `@` suffix first.
pub fn qualify_symbol_with_alias(symbol: &str, alias: &str) -> String {
    let (base, _) = quantlab_core::parse_qualified_symbol(symbol);
    let a = alias.trim().to_uppercase();
    if a.is_empty() {
        base
    } else {
        format!("{base}@{a}")
    }
}

/// Tags a single `MarketEvent`'s symbol/underlying with `@ALIAS` for collision-free multi-dataset replay.
pub fn qualify_event(ev: MarketEvent, alias: &str) -> MarketEvent {
    let a = alias.trim().to_uppercase();
    if a.is_empty() {
        return ev;
    }
    match ev {
        MarketEvent::Bar(mut b) => {
            b.symbol = qualify_symbol_with_alias(&b.symbol, &a);
            MarketEvent::Bar(b)
        }
        MarketEvent::Tick(mut t) => {
            t.symbol = qualify_symbol_with_alias(&t.symbol, &a);
            MarketEvent::Tick(t)
        }
        MarketEvent::OrderBook(mut ob) => {
            ob.symbol = qualify_symbol_with_alias(&ob.symbol, &a);
            MarketEvent::OrderBook(ob)
        }
        MarketEvent::OptionChain(ch) => {
            let mut cloned = (*ch).clone();
            cloned.underlying = qualify_symbol_with_alias(&cloned.underlying, &a);
            MarketEvent::OptionChain(std::sync::Arc::new(cloned))
        }
        MarketEvent::TradingHalt {
            symbol,
            ts_ns,
            halted,
            reason,
        } => MarketEvent::TradingHalt {
            symbol: qualify_symbol_with_alias(&symbol, &a),
            ts_ns,
            halted,
            reason,
        },
    }
}

/// Qualifies a `DatasetInfo`'s symbols, `symbol_properties`, `corporate_actions`, `fundamentals`,
/// `earnings_events`, and `constituent_windows` with `@ALIAS`.
pub fn qualify_dataset_meta(mut info: DatasetInfo, alias: &str) -> DatasetInfo {
    let a = alias.trim().to_uppercase();
    if a.is_empty() {
        return info;
    }
    info.symbols = info
        .symbols
        .into_iter()
        .map(|s| qualify_symbol_with_alias(&s, &a))
        .collect();
    info.symbol_properties = info
        .symbol_properties
        .into_iter()
        .map(|(k, mut p)| {
            let qk = qualify_symbol_with_alias(&k, &a);
            p.symbol = qk.clone();
            (qk, p)
        })
        .collect();
    for ca in &mut info.corporate_actions {
        ca.symbol = qualify_symbol_with_alias(&ca.symbol, &a);
    }
    for f in &mut info.fundamentals {
        f.symbol = qualify_symbol_with_alias(&f.symbol, &a);
    }
    for e in &mut info.earnings_events {
        e.symbol = qualify_symbol_with_alias(&e.symbol, &a);
    }
    info.constituent_windows = info
        .constituent_windows
        .into_iter()
        .map(|(k, w)| (qualify_symbol_with_alias(&k, &a), w))
        .collect();
    info
}

/// Qualifies both metadata and in-memory events of a dataset with `@ALIAS`.
pub fn qualify_dataset_events_and_meta(
    info: DatasetInfo,
    events: Vec<MarketEvent>,
    alias: &str,
) -> (DatasetInfo, Vec<MarketEvent>) {
    let q_info = qualify_dataset_meta(info, alias);
    let q_events = events
        .into_iter()
        .map(|ev| qualify_event(ev, alias))
        .collect();
    (q_info, q_events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_malformed_csv_missing_required_headers_and_skips_bad_rows() {
        let missing_open = b"timestamp,high,low,close\n2024-01-01,10,9,9.5\n";
        assert!(parse_bars_csv(missing_open, "SPY").is_err());

        let missing_ts = b"open,high,low,close\n10,11,9,10.5\n";
        assert!(parse_bars_csv(missing_ts, "SPY").is_err());

        let missing_tick_px = b"timestamp,size\n1700000000,5\n";
        assert!(parse_ticks_csv(missing_tick_px, "BTCUSDT").is_err());

        let mixed_rows = b"timestamp,symbol,open,high,low,close,volume\n\
            2024-01-02 09:30:00,spy,100,102,99,101,1500\n\
            not-a-date,spy,100,102,99,101,1500\n\
            2024-01-02 09:31:00,,101,bad_num,100,102,900\n\
            2024-01-02 09:32:00,  ,101,103,100,102.5,2500\n";
        let bars = parse_bars_csv(mixed_rows, "QQQ").unwrap();
        assert_eq!(bars.len(), 2);
        assert_eq!(bars[0].symbol, "SPY");
        assert_eq!(bars[1].symbol, "QQQ");
        assert!((bars[1].close - 102.5).abs() < 1e-9);
    }

    #[test]
    fn rejects_corrupt_parquet_files_gracefully() {
        let tmp_path =
            std::env::temp_dir().join(format!("ql_corrupt_pq_{}.parquet", uuid::Uuid::new_v4()));
        std::fs::write(&tmp_path, b"NOT_A_VALID_PARQUET_MAGIC_PAYLOAD").unwrap();
        assert!(read_bars_parquet(&tmp_path).is_err());
        assert!(read_ticks_parquet(&tmp_path).is_err());
        assert!(read_orderbooks_parquet(&tmp_path).is_err());
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[test]
    fn sanitizes_csv_formula_injection_prefixes() {
        for dangerous in [
            "=CMD|' /C calc'!A0",
            "+SUM(A1:A2)",
            "-2+3",
            "@IMPORTXML()",
            "  =HYPERLINK(\"http://evil\")",
            "\t=1+1",
            "\r=1+1",
        ] {
            let safe = sanitize_csv_cell(dangerous);
            assert!(
                safe.starts_with('\''),
                "Expected leading apostrophe escape for {dangerous:?}, got {safe:?}"
            );
        }
        assert_eq!(sanitize_csv_cell("BTCUSDT"), "BTCUSDT");

        let csv_out = bars_to_csv(&[Bar {
            symbol: "=EVIL()".into(),
            ts_ns: 1_700_000_000_000_000_000,
            open: 10.0,
            high: 11.0,
            low: 9.0,
            close: 10.5,
            volume: 100.0,
        }])
        .unwrap();
        assert!(csv_out.contains("'=EVIL()"));
    }

    #[test]
    fn roundtrips_l2_orderbook_snappy_parquet_csv_jsonl_and_interleaved_trades() {
        let tmp_path =
            std::env::temp_dir().join(format!("ql_l2_pq_{}.parquet", uuid::Uuid::new_v4()));
        let ob = OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_700_000_000_100_000_000,
            bids: vec![
                OrderBookLevel {
                    price: 68_500.0,
                    size: 1.25,
                },
                OrderBookLevel {
                    price: 68_499.5,
                    size: 2.50,
                },
                OrderBookLevel {
                    price: 68_499.0,
                    size: 4.00,
                },
            ],
            asks: vec![
                OrderBookLevel {
                    price: 68_500.5,
                    size: 0.75,
                },
                OrderBookLevel {
                    price: 68_501.0,
                    size: 1.80,
                },
            ],
        };
        let tr = Tick {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_700_000_000_120_000_000,
            price: 68_500.5,
            size: 0.4,
            bid: 68_500.0,
            ask: 68_500.5,
            bid_size: 1.25,
            ask_size: 0.35,
        };
        let stream = vec![MarketEvent::OrderBook(ob.clone()), MarketEvent::Tick(tr)];
        write_l2_events_parquet(&tmp_path, &stream, Some(&[Some(101), Some(102)])).unwrap();

        let loaded_events = read_l2_events_parquet(&tmp_path).unwrap();
        assert_eq!(loaded_events.len(), 2);
        match &loaded_events[0] {
            MarketEvent::OrderBook(b) => {
                assert_eq!(b.bids.len(), 3);
                assert_eq!(b.asks.len(), 2);
                assert!((b.bids[1].price - 68_499.5).abs() < 1e-6);
            }
            _ => panic!("Expected OrderBook at index 0"),
        }
        assert!(matches!(loaded_events[1], MarketEvent::Tick(_)));

        // CSV & JSONL L2 round-trip
        let csv_str = orderbooks_to_csv(std::slice::from_ref(&ob)).unwrap();
        let parsed_csv = parse_orderbooks_csv(csv_str.as_bytes(), "BTCUSDT").unwrap();
        assert_eq!(parsed_csv.len(), 1);
        assert_eq!(parsed_csv[0].bids.len(), 3);
        assert_eq!(parsed_csv[0].asks.len(), 2);

        let jsonl_str = orderbooks_to_jsonl(std::slice::from_ref(&ob)).unwrap();
        let parsed_jsonl = parse_orderbooks_jsonl(jsonl_str.as_bytes(), "BTCUSDT").unwrap();
        assert_eq!(parsed_jsonl.len(), 1);

        let _ = std::fs::remove_file(&tmp_path);
    }

    #[test]
    fn option_chain_parquet_round_trip_preserves_sorted_quotes() {
        let tmp_path =
            std::env::temp_dir().join(format!("ql_opt_chain_io_{}.parquet", uuid::Uuid::new_v4()));
        let exp_ts = quantlab_core::ymd_to_expiry_ts_ns(20261218, 21, 0).unwrap();
        let ch = quantlab_core::OptionChainSnapshot {
            underlying: "SPY".into(),
            ts_ns: 1_704_067_200_000_000_000,
            underlying_price: 500.0,
            risk_free_rate: 0.045,
            dividend_yield: 0.012,
            contracts: vec![
                quantlab_core::OptionContractQuote {
                    symbol: "SPY-20261218-505-P".into(),
                    underlying: "SPY".into(),
                    expiry_ymd: 20261218,
                    expiry_ts_ns: exp_ts,
                    strike: 505.0,
                    right: quantlab_core::OptionRight::Put,
                    exercise_style: quantlab_core::ExerciseStyle::American,
                    settlement: quantlab_core::SettlementKind::Physical,
                    multiplier: 100.0,
                    bid: 12.1,
                    ask: 12.5,
                    bid_size: 25.0,
                    ask_size: 20.0,
                    volume: 140.0,
                    open_interest: 1200.0,
                    mark_iv: 0.21,
                    greeks: None,
                },
                quantlab_core::OptionContractQuote {
                    symbol: "SPY-20261218-500-C".into(),
                    underlying: "SPY".into(),
                    expiry_ymd: 20261218,
                    expiry_ts_ns: exp_ts,
                    strike: 500.0,
                    right: quantlab_core::OptionRight::Call,
                    exercise_style: quantlab_core::ExerciseStyle::American,
                    settlement: quantlab_core::SettlementKind::Physical,
                    multiplier: 100.0,
                    bid: 15.0,
                    ask: 15.4,
                    bid_size: 30.0,
                    ask_size: 30.0,
                    volume: 520.0,
                    open_interest: 3400.0,
                    mark_iv: 0.20,
                    greeks: None,
                },
            ],
        };
        write_option_chains_parquet(&tmp_path, &[ch]).unwrap();
        let back = read_option_chains_parquet(&tmp_path).unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].underlying, "SPY");
        assert_eq!(back[0].contracts.len(), 2);
        // Sorted by (ts_ns, expiry_ymd, strike, is_call) -> 500 call before 505 put.
        assert!((back[0].contracts[0].strike - 500.0).abs() < 1e-6);
        assert_eq!(back[0].contracts[0].right, quantlab_core::OptionRight::Call);
        assert!((back[0].contracts[1].strike - 505.0).abs() < 1e-6);
        assert_eq!(back[0].contracts[1].right, quantlab_core::OptionRight::Put);
        let _ = std::fs::remove_file(&tmp_path);
    }

    #[test]
    fn kway_merger_orders_heterogeneous_events_deterministically() {
        let s_bar = vec![MarketEvent::Bar(Bar {
            symbol: "BTCUSDT@SPOT".into(),
            ts_ns: 200,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.5,
            volume: 10.0,
        })];
        let s_tick = vec![
            MarketEvent::Tick(Tick {
                symbol: "BTCUSDT@PERP".into(),
                ts_ns: 100,
                price: 100.0,
                size: 1.0,
                bid: 99.9,
                ask: 100.1,
                bid_size: 5.0,
                ask_size: 5.0,
            }),
            MarketEvent::Tick(Tick {
                symbol: "BTCUSDT@PERP".into(),
                ts_ns: 200,
                price: 100.6,
                size: 2.0,
                bid: 100.5,
                ask: 100.7,
                bid_size: 5.0,
                ask_size: 5.0,
            }),
        ];
        let s_book = vec![MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT@SPOT".into(),
            ts_ns: 200,
            bids: vec![OrderBookLevel {
                price: 100.4,
                size: 10.0,
            }],
            asks: vec![OrderBookLevel {
                price: 100.6,
                size: 10.0,
            }],
        })];
        let merged = merge_event_streams_kway(vec![s_tick, s_bar, s_book]);
        assert_eq!(merged.len(), 4);
        assert_eq!(merged[0].ts_ns(), 100);
        // At ts=200: Bar (priority 1) < Tick (priority 2) < OrderBook (priority 3)
        assert!(matches!(merged[1], MarketEvent::Bar(_)));
        assert!(matches!(merged[2], MarketEvent::Tick(_)));
        assert!(matches!(merged[3], MarketEvent::OrderBook(_)));
    }

    #[test]
    fn streaming_parquet_and_kway_match_in_memory_loaders() {
        let uid = uuid::Uuid::new_v4();
        let bars_p = std::env::temp_dir().join(format!("ql_stream_bars_{uid}.parquet"));
        let ticks_p = std::env::temp_dir().join(format!("ql_stream_ticks_{uid}.parquet"));
        let l2_p = std::env::temp_dir().join(format!("ql_stream_l2_{uid}.parquet"));
        let opt_p = std::env::temp_dir().join(format!("ql_stream_opt_{uid}.parquet"));

        let bars: Vec<Bar> = (0..7)
            .map(|i| Bar {
                symbol: "SPY".into(),
                ts_ns: 1_000 + i * 100,
                open: 500.0 + i as f64,
                high: 501.0 + i as f64,
                low: 499.0 + i as f64,
                close: 500.5 + i as f64,
                volume: 100.0 + i as f64,
            })
            .collect();
        write_bars_parquet(&bars_p, &bars).unwrap();

        let ticks: Vec<Tick> = (0..6)
            .map(|i| Tick {
                symbol: "QQQ".into(),
                ts_ns: 1_000 + i * 100,
                price: 400.0 + i as f64,
                size: 5.0,
                bid: 399.9 + i as f64,
                ask: 400.1 + i as f64,
                bid_size: 10.0,
                ask_size: 10.0,
            })
            .collect();
        write_ticks_parquet(&ticks_p, &ticks).unwrap();

        let l2_events = vec![
            MarketEvent::OrderBook(OrderBookSnapshot {
                symbol: "BTCUSDT".into(),
                ts_ns: 1_050,
                bids: vec![OrderBookLevel {
                    price: 60_000.0,
                    size: 2.0,
                }],
                asks: vec![OrderBookLevel {
                    price: 60_001.0,
                    size: 1.5,
                }],
            }),
            MarketEvent::OrderBook(OrderBookSnapshot {
                symbol: "BTCUSDT".into(),
                ts_ns: 1_250,
                bids: vec![OrderBookLevel {
                    price: 60_002.0,
                    size: 3.0,
                }],
                asks: vec![OrderBookLevel {
                    price: 60_003.0,
                    size: 2.5,
                }],
            }),
        ];
        write_l2_events_parquet(&l2_p, &l2_events, None).unwrap();

        let exp_ts = quantlab_core::ymd_to_expiry_ts_ns(20261218, 21, 0).unwrap();
        let chains = vec![
            quantlab_core::OptionChainSnapshot {
                underlying: "SPY".into(),
                ts_ns: 1_000,
                underlying_price: 500.0,
                risk_free_rate: 0.045,
                dividend_yield: 0.0,
                contracts: vec![
                    quantlab_core::OptionContractQuote {
                        symbol: "SPY-20261218-500-C".into(),
                        underlying: "SPY".into(),
                        expiry_ymd: 20261218,
                        expiry_ts_ns: exp_ts,
                        strike: 500.0,
                        right: quantlab_core::OptionRight::Call,
                        exercise_style: quantlab_core::ExerciseStyle::American,
                        settlement: quantlab_core::SettlementKind::Physical,
                        multiplier: 100.0,
                        bid: 10.0,
                        ask: 10.5,
                        bid_size: 10.0,
                        ask_size: 10.0,
                        volume: 50.0,
                        open_interest: 500.0,
                        mark_iv: 0.2,
                        greeks: None,
                    },
                    quantlab_core::OptionContractQuote {
                        symbol: "SPY-20261218-500-P".into(),
                        underlying: "SPY".into(),
                        expiry_ymd: 20261218,
                        expiry_ts_ns: exp_ts,
                        strike: 500.0,
                        right: quantlab_core::OptionRight::Put,
                        exercise_style: quantlab_core::ExerciseStyle::American,
                        settlement: quantlab_core::SettlementKind::Physical,
                        multiplier: 100.0,
                        bid: 9.0,
                        ask: 9.5,
                        bid_size: 10.0,
                        ask_size: 10.0,
                        volume: 40.0,
                        open_interest: 400.0,
                        mark_iv: 0.21,
                        greeks: None,
                    },
                ],
            },
            quantlab_core::OptionChainSnapshot {
                underlying: "SPY".into(),
                ts_ns: 1_300,
                underlying_price: 503.0,
                risk_free_rate: 0.045,
                dividend_yield: 0.0,
                contracts: vec![quantlab_core::OptionContractQuote {
                    symbol: "SPY-20261218-505-C".into(),
                    underlying: "SPY".into(),
                    expiry_ymd: 20261218,
                    expiry_ts_ns: exp_ts,
                    strike: 505.0,
                    right: quantlab_core::OptionRight::Call,
                    exercise_style: quantlab_core::ExerciseStyle::American,
                    settlement: quantlab_core::SettlementKind::Physical,
                    multiplier: 100.0,
                    bid: 8.0,
                    ask: 8.4,
                    bid_size: 15.0,
                    ask_size: 15.0,
                    volume: 60.0,
                    open_interest: 600.0,
                    mark_iv: 0.19,
                    greeks: None,
                }],
            },
        ];
        write_option_chains_parquet(&opt_p, &chains).unwrap();

        // Use tiny batch_size = 2 to exercise multi-batch prefetching and cross-batch option snapshots.
        let s_bars: Vec<MarketEvent> =
            StreamingParquetEventIter::open(&bars_p, DatasetSchemaKind::Bars, 2)
                .unwrap()
                .collect::<Result<_>>()
                .unwrap();
        let mem_bars: Vec<MarketEvent> = read_bars_parquet(&bars_p)
            .unwrap()
            .into_iter()
            .map(MarketEvent::Bar)
            .collect();
        assert_eq!(s_bars.len(), mem_bars.len());
        assert_eq!(
            serde_json::to_string(&s_bars).unwrap(),
            serde_json::to_string(&mem_bars).unwrap()
        );

        let s_ticks: Vec<MarketEvent> =
            StreamingParquetEventIter::open(&ticks_p, DatasetSchemaKind::Ticks, 2)
                .unwrap()
                .collect::<Result<_>>()
                .unwrap();
        let mem_ticks: Vec<MarketEvent> = read_ticks_parquet(&ticks_p)
            .unwrap()
            .into_iter()
            .map(MarketEvent::Tick)
            .collect();
        assert_eq!(
            serde_json::to_string(&s_ticks).unwrap(),
            serde_json::to_string(&mem_ticks).unwrap()
        );

        let s_l2: Vec<MarketEvent> =
            StreamingParquetEventIter::open(&l2_p, DatasetSchemaKind::OrderBookL2, 1)
                .unwrap()
                .collect::<Result<_>>()
                .unwrap();
        let mem_l2 = read_l2_events_parquet(&l2_p).unwrap();
        assert_eq!(
            serde_json::to_string(&s_l2).unwrap(),
            serde_json::to_string(&mem_l2).unwrap()
        );

        let s_opt: Vec<MarketEvent> =
            StreamingParquetEventIter::open(&opt_p, DatasetSchemaKind::OptionChain, 1)
                .unwrap()
                .collect::<Result<_>>()
                .unwrap();
        let mem_opt: Vec<MarketEvent> = read_option_chains_parquet(&opt_p)
            .unwrap()
            .into_iter()
            .map(|c| MarketEvent::OptionChain(Arc::new(c)))
            .collect();
        assert_eq!(s_opt.len(), 2);
        assert_eq!(
            serde_json::to_string(&s_opt).unwrap(),
            serde_json::to_string(&mem_opt).unwrap()
        );

        let kway_stream: Vec<MarketEvent> = KWayStreamingEventIter::new(vec![
            StreamingParquetEventIter::open(&bars_p, DatasetSchemaKind::Bars, 2).unwrap(),
            StreamingParquetEventIter::open(&ticks_p, DatasetSchemaKind::Ticks, 2).unwrap(),
            StreamingParquetEventIter::open(&l2_p, DatasetSchemaKind::OrderBookL2, 1).unwrap(),
            StreamingParquetEventIter::open(&opt_p, DatasetSchemaKind::OptionChain, 1).unwrap(),
        ])
        .collect::<Result<_>>()
        .unwrap();
        let kway_mem = merge_event_streams_kway(vec![mem_bars, mem_ticks, mem_l2, mem_opt]);
        assert_eq!(
            serde_json::to_string(&kway_stream).unwrap(),
            serde_json::to_string(&kway_mem).unwrap()
        );

        for p in [bars_p, ticks_p, l2_p, opt_p] {
            let _ = std::fs::remove_file(p);
        }
    }
}
