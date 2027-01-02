mod bars_ticks;
mod options;
mod orderbooks;
pub mod partitions;
mod streaming;
#[cfg(test)]
mod tests;

use arrow_schema::{DataType, Field, Schema};
use quantlab_core::MarketEvent;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use crate::DatasetInfo;

pub use bars_ticks::{
    bars_to_csv, parse_bars_csv, parse_bars_csv_file, parse_bars_csv_reader, parse_ticks_csv,
    parse_ticks_csv_file, parse_ticks_csv_reader, read_bars_parquet, read_bars_parquet_single_file,
    read_ticks_parquet, read_ticks_parquet_single_file, sanitize_csv_cell, write_bars_parquet,
    write_ticks_parquet,
};
pub use options::{read_option_chains_parquet, write_option_chains_parquet};
pub use orderbooks::{
    orderbooks_to_csv, orderbooks_to_jsonl, parse_orderbooks_csv, parse_orderbooks_csv_file,
    parse_orderbooks_csv_reader, parse_orderbooks_jsonl, parse_orderbooks_jsonl_file,
    parse_orderbooks_jsonl_reader, read_l2_events_parquet, read_orderbooks_parquet,
    write_l2_events_parquet, write_orderbooks_parquet,
};
pub use partitions::{
    compute_dataset_size_bytes, count_dataset_partitions, resolve_pruned_parquet_files,
    ts_ns_to_year_month, write_or_append_partitioned_bars, write_or_append_partitioned_ticks,
    PartitionEntry, PartitionManifest, PartitionPruneStats,
};
pub use streaming::{
    KWayStreamingEventIter, StreamingParquetEventIter, DEFAULT_STREAMING_BATCH_SIZE,
};

pub(crate) fn market_event_priority(ev: &MarketEvent) -> u8 {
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

pub(crate) fn bar_schema() -> Arc<Schema> {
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

pub(crate) fn tick_schema() -> Arc<Schema> {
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

pub(crate) fn orderbook_l2_schema() -> Arc<Schema> {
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

pub(crate) fn option_chain_schema() -> Arc<Schema> {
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
