pub mod catalog;
pub mod io;
pub mod synthetic;
pub mod validation;

pub use catalog::{
    sanitize_dataset_filename, DataCatalog, DatasetInfo, DatasetSummary, TempFileGuard,
};
pub use synthetic::{
    SyntheticBarSpec, SyntheticTickSpec, MAX_SYNTHETIC_SYMBOLS, MAX_SYNTHETIC_TICKS,
    MAX_SYNTHETIC_TOTAL_BARS,
};
pub use validation::ValidationReport;
