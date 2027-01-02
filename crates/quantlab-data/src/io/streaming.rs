use anyhow::{anyhow, Context, Result};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use quantlab_core::{DatasetSchemaKind, MarketEvent};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::path::Path;

use super::{
    bars_ticks::{decode_bars_batch, decode_ticks_batch},
    market_event_priority,
    options::{decode_option_chain_batch_streaming, finalize_option_snapshot},
    orderbooks::decode_l2_batch,
    partitions::{resolve_pruned_parquet_files, PartitionPruneStats},
    qualify_event,
};

/// Default Arrow `RecordBatch` size for out-of-core Parquet streaming replay.
/// Combined with a 2-batch prefetch buffer, peak decoded memory stays well under 256 MB.
pub const DEFAULT_STREAMING_BATCH_SIZE: usize = 16_384;

/// Out-of-core bounded-memory Parquet iterator backed by a dedicated prefetch thread
/// and a 2-batch bounded channel (`sync_channel(2)`), keeping peak decoded memory bounded
/// across both single `.parquet` files and Hive-partitioned `year=YYYY/month=MM` directories.
pub struct StreamingParquetEventIter {
    rx: std::sync::mpsc::Receiver<Result<Vec<MarketEvent>>>,
    buf: std::vec::IntoIter<MarketEvent>,
    done: bool,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl StreamingParquetEventIter {
    pub fn open(path: &Path, kind: DatasetSchemaKind, batch_size: usize) -> Result<Self> {
        let (iter, _) = Self::open_with_time_range(path, kind, batch_size, None, None)?;
        Ok(iter)
    }

    /// Opens an out-of-core streaming iterator bounded to `[start_ts_ns, end_ts_ns]`,
    /// pruning untouched `(year, month)` Hive partition files before touching disk readers.
    pub fn open_with_time_range(
        path: &Path,
        kind: DatasetSchemaKind,
        batch_size: usize,
        start_ts_ns: Option<i64>,
        end_ts_ns: Option<i64>,
    ) -> Result<(Self, PartitionPruneStats)> {
        let stats = resolve_pruned_parquet_files(path, start_ts_ns, end_ts_ns)?;
        let eff_batch = batch_size.max(1);

        // Validate single-file Parquet header eagerly so corrupt single-file calls fail immediately on `open`.
        if !stats.is_partitioned {
            if let Some(first_file) = stats.files.first() {
                let f = File::open(first_file)
                    .with_context(|| format!("open parquet {}", first_file.display()))?;
                let _ = ParquetRecordBatchReaderBuilder::try_new(f)?;
            }
        }

        let files = stats.files.clone();
        let lo = start_ts_ns;
        let hi = end_ts_ns;
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<Vec<MarketEvent>>>(2);
        let worker = std::thread::Builder::new()
            .name("ql-parquet-stream".to_string())
            .spawn(move || {
                let mut current_chain: Option<quantlab_core::OptionChainSnapshot> = None;
                for file_path in files {
                    let file = match File::open(&file_path) {
                        Ok(f) => f,
                        Err(e) => {
                            let _ =
                                tx.send(Err(anyhow!("open parquet {}: {e}", file_path.display())));
                            return;
                        }
                    };
                    let reader = match ParquetRecordBatchReaderBuilder::try_new(file)
                        .and_then(|b| b.with_batch_size(eff_batch).build())
                    {
                        Ok(r) => r,
                        Err(e) => {
                            let _ = tx.send(Err(anyhow!(
                                "parquet reader init {}: {e}",
                                file_path.display()
                            )));
                            return;
                        }
                    };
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
                        if lo.is_some() || hi.is_some() {
                            let min_bound = lo.unwrap_or(i64::MIN);
                            let max_bound = hi.unwrap_or(i64::MAX);
                            events.retain(|ev| {
                                let t = ev.ts_ns();
                                t >= min_bound && t <= max_bound
                            });
                        }
                        if !events.is_empty() && tx.send(Ok(events)).is_err() {
                            return;
                        }
                    }
                }
                if let Some(last_ch) = current_chain.take() {
                    let ev = finalize_option_snapshot(last_ch);
                    let keep = ev.ts_ns() >= lo.unwrap_or(i64::MIN)
                        && ev.ts_ns() <= hi.unwrap_or(i64::MAX);
                    if keep {
                        let _ = tx.send(Ok(vec![ev]));
                    }
                }
            })
            .context("spawn parquet streaming prefetch thread")?;

        Ok((
            Self {
                rx,
                buf: Vec::new().into_iter(),
                done: false,
                worker: Some(worker),
            },
            stats,
        ))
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
