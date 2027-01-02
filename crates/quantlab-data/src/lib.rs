pub mod catalog;
pub mod continuous;
pub mod io;
pub mod synthetic;
pub mod validation;

pub use catalog::{
    merge_dataset_metadata, sanitize_dataset_filename, DataCatalog, DatasetInfo, DatasetSummary,
    TempFileGuard,
};
pub use continuous::{
    build_continuous_futures_dataset, stitch_contract_bars, AdjustmentMethod,
    ContinuousContractInput, ContinuousFuturesRequest, ContinuousRollEvent, RollRule,
};
pub use io::{
    merge_event_streams_kway, parse_dataset_spec, qualify_dataset_events_and_meta,
    qualify_dataset_meta, qualify_event, qualify_symbol_with_alias, resolve_pruned_parquet_files,
    write_or_append_partitioned_bars, write_or_append_partitioned_ticks, KWayStreamingEventIter,
    PartitionEntry, PartitionManifest, PartitionPruneStats, StreamingParquetEventIter,
    DEFAULT_STREAMING_BATCH_SIZE,
};
pub use synthetic::{
    generate_synthetic_option_chains, SyntheticBarSpec, SyntheticOptionChainSpec,
    SyntheticTickSpec, MAX_SYNTHETIC_SYMBOLS, MAX_SYNTHETIC_TICKS, MAX_SYNTHETIC_TOTAL_BARS,
};
pub use validation::ValidationReport;
