use anyhow::Result;
use parking_lot::RwLock;
use quantlab_core::{
    Bar, ConsolidatorRegistry, HistoryBuffer, IndicatorRegistry, MicrostructureRegistry, Order,
    OrderBookSnapshot, PortfolioSnapshot, StrategyAction, StrategyLanguage, Tick, TimestampNs,
    UniverseCandidate,
};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use crate::project_store::StrategyProject;
use crate::python_runtime::PythonStrategyRuntime;
use crate::rhai_runtime::RhaiStrategyRuntime;

pub type SharedHistory = Arc<RwLock<HistoryBuffer>>;

pub struct StrategyInitContext<'a> {
    pub parameters: &'a HashMap<String, Value>,
    pub indicators: &'a mut IndicatorRegistry,
    pub consolidators: &'a mut ConsolidatorRegistry,
    pub schedules: &'a mut Vec<(usize, String)>,
    pub object_store: &'a HashMap<String, String>,
}

pub struct RuntimeContextView<'a> {
    pub ts_ns: TimestampNs,
    pub is_warming_up: bool,
    pub portfolio: &'a PortfolioSnapshot,
    pub indicators: &'a IndicatorRegistry,
    pub microstructure: &'a MicrostructureRegistry,
    pub last_prices: &'a HashMap<String, f64>,
    pub object_store: &'a HashMap<String, String>,
    pub history: Option<&'a SharedHistory>,
}

pub trait StrategyRuntime: Send {
    fn language(&self) -> StrategyLanguage;
    fn initialize(&mut self, ctx: &mut StrategyInitContext<'_>) -> Result<Vec<StrategyAction>>;
    fn on_bar(&mut self, bar: &Bar, view: &RuntimeContextView<'_>) -> Result<Vec<StrategyAction>>;
    fn on_tick(
        &mut self,
        tick: &Tick,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>>;
    fn on_orderbook(
        &mut self,
        _book: &OrderBookSnapshot,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_option_chain(
        &mut self,
        _chain: &quantlab_core::OptionChainSnapshot,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_consolidated_bar(
        &mut self,
        _period_secs: i64,
        _bar: &Bar,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_schedule(
        &mut self,
        _name: &str,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    /// Optional dynamic Coarse/Fine universe selector callback. Returning `Some(symbols)` replaces
    /// the active subscribed universe; returning `None` falls back to default quantitative filters.
    fn on_universe_selection(
        &mut self,
        _candidates: &[UniverseCandidate],
        _view: &RuntimeContextView<'_>,
    ) -> Result<Option<Vec<String>>> {
        Ok(None)
    }
    fn on_securities_changed(
        &mut self,
        _added: &[String],
        _removed: &[String],
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    fn on_order_event(
        &mut self,
        order: &Order,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>>;
    fn on_end_of_algorithm(
        &mut self,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        Ok(Vec::new())
    }
    /// Flushes any indicators dynamically registered during runtime callbacks (outside `initialize`).
    fn flush_dynamic_indicators(&mut self, _indicators: &mut IndicatorRegistry) {}
    /// Returns true when the runtime supports causal micro-batched event dispatch.
    fn supports_batch_events(&self) -> bool {
        false
    }
    /// Serializes a single `Bar`/`Tick`/`OrderBook` event into a micro-batch frame using
    /// the runtime's delta sync state. Returns `None` if unsupported for this event variant.
    fn build_event_frame(
        &mut self,
        _event: &quantlab_core::MarketEvent,
        _view: &RuntimeContextView<'_>,
    ) -> Result<Option<Value>> {
        Ok(None)
    }
    /// Sends a prepared micro-batch of event frames and returns `(actions, flushed_at)`.
    /// When `flushed_at` is `Some(idx)`, the worker stopped after processing event `idx`,
    /// and the caller must commit only `0..=idx` and replay any subsequent events causally.
    /// Any dynamic indicators returned by the worker remain queued until
    /// `flush_dynamic_indicators` is called after processing event `idx`.
    fn send_batch_event_frames(
        &mut self,
        _events: &[Value],
    ) -> Result<(Vec<StrategyAction>, Option<usize>)> {
        Ok((Vec::new(), None))
    }
    fn shutdown(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Factory creating a dynamic strategy runtime from an arbitrary user project on disk.
pub fn build_runtime(
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    parameters: HashMap<String, Value>,
) -> Result<Box<dyn StrategyRuntime>> {
    build_runtime_with_ipc_format(
        project,
        project_dir,
        runtime_dir,
        parameters,
        quantlab_core::IpcWireFormat::default(),
    )
}

/// Factory creating a dynamic strategy runtime with an explicit Python IPC wire format.
pub fn build_runtime_with_ipc_format(
    project: &StrategyProject,
    project_dir: &Path,
    runtime_dir: &Path,
    parameters: HashMap<String, Value>,
    wire_format: quantlab_core::IpcWireFormat,
) -> Result<Box<dyn StrategyRuntime>> {
    match project.manifest.language {
        StrategyLanguage::Rhai => {
            let rt =
                RhaiStrategyRuntime::load(project_dir, &project.manifest.entry_file, parameters)?;
            Ok(Box::new(rt))
        }
        StrategyLanguage::Python => {
            let rt = PythonStrategyRuntime::spawn_with_format(
                project_dir,
                &project.manifest.entry_file,
                runtime_dir,
                parameters,
                wire_format,
            )?;
            Ok(Box::new(rt))
        }
    }
}
