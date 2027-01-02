use anyhow::{anyhow, Context, Result};
use parking_lot::Mutex;
use quantlab_core::{
    Bar, ConsolidatorRegistry, IndicatorRegistry, IndicatorValue, IpcWireFormat,
    MicrostructureSnapshot, Order, OrderBookSnapshot, PortfolioSnapshot, StrategyAction,
    StrategyActionKind, StrategyLanguage, Tick, UniverseCandidate,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::msgpack_wire::{
    decode_msgpack_value, read_length_prefixed_frame, write_columnar_bars_mmap_file,
    write_length_prefixed_msgpack,
};
use crate::traits::{RuntimeContextView, StrategyInitContext, StrategyRuntime};

static NEXT_MMAP_WORKER_ID: AtomicU64 = AtomicU64::new(1);
const MMAP_HISTORY_MIN_BARS: usize = 8;
const DEFAULT_INIT_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_STEP_TIMEOUT_MS: u64 = 2_000;
const STDERR_RING_MAX_LINES: usize = 200;
const STDERR_RING_MAX_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize)]
struct HistoryMmapDescriptor {
    path: String,
    rows: usize,
    byte_len: usize,
    seq: u64,
}

enum WorkerRawReply {
    Ndjson(String),
    MsgPack(Vec<u8>),
}

#[derive(Debug, Deserialize)]
struct IndicatorRegistration {
    kind: String,
    symbol: String,
    period: Option<usize>,
    d_period: Option<usize>,
    fast: Option<usize>,
    slow: Option<usize>,
    signal: Option<usize>,
    k: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct WorkerResponse {
    ok: bool,
    error: Option<String>,
    #[serde(default)]
    actions: Vec<StrategyAction>,
    #[serde(default)]
    indicators: Vec<IndicatorRegistration>,
    #[serde(default)]
    selected_symbols: Option<Vec<String>>,
    #[serde(default)]
    flushed_at: Option<usize>,
}

#[derive(Serialize)]
struct BatchEventsRequest<'a> {
    op: &'static str,
    events: &'a [Value],
}

#[derive(Serialize)]
struct InitRequest<'a> {
    op: &'static str,
    parameters: &'a HashMap<String, Value>,
    object_store: &'a HashMap<String, String>,
}

#[derive(Serialize)]
struct ShutdownRequest {
    op: &'static str,
}

#[derive(Serialize)]
struct EventRequest<'a, P: Serialize> {
    op: &'static str,
    ts_ns: i64,
    is_warming_up: bool,
    #[serde(flatten)]
    payload: P,
    portfolio: &'a PortfolioSnapshot,
    #[serde(skip_serializing_if = "Option::is_none")]
    indicators_delta: Option<&'a HashMap<String, IndicatorValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    microstructure_delta: Option<&'a HashMap<String, MicrostructureSnapshot>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_prices_delta: Option<&'a HashMap<String, f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object_store_delta: Option<&'a HashMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object_store_removed: Option<&'a [String]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history_delta: Option<&'a [Bar]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history_mmap: Option<&'a HistoryMmapDescriptor>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    history_reset: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pit_fundamentals: Option<&'a [quantlab_core::EquityFundamentalRecord]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pit_earnings: Option<&'a [quantlab_core::EarningsEvent]>,
}

#[derive(Serialize)]
struct BarPayload<'a> {
    bar: &'a Bar,
}

#[derive(Serialize)]
struct TickPayload<'a> {
    tick: &'a Tick,
}

#[derive(Serialize)]
struct OrderBookPayload<'a> {
    orderbook: &'a OrderBookSnapshot,
}

#[derive(Serialize)]
struct OptionChainPayload<'a> {
    chain: &'a quantlab_core::OptionChainSnapshot,
}

#[derive(Serialize)]
struct ConsolidatedBarPayload<'a> {
    period_secs: i64,
    bar: &'a Bar,
}

#[derive(Serialize)]
struct SchedulePayload<'a> {
    name: &'a str,
}

#[derive(Serialize)]
struct UniversePayload<'a> {
    candidates: &'a [UniverseCandidate],
}

#[derive(Serialize)]
struct SecuritiesChangedPayload<'a> {
    added: &'a [String],
    removed: &'a [String],
}

#[derive(Serialize)]
struct OrderEventPayload<'a> {
    order: &'a Order,
}

#[derive(Serialize)]
struct EmptyPayload {}

#[derive(Default)]
struct StderrRing {
    lines: VecDeque<String>,
    total_bytes: usize,
}

impl StderrRing {
    fn push(&mut self, line: String) {
        self.total_bytes += line.len();
        self.lines.push_back(line);
        while self.lines.len() > STDERR_RING_MAX_LINES || self.total_bytes > STDERR_RING_MAX_BYTES {
            if let Some(old) = self.lines.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(old.len());
            } else {
                break;
            }
        }
    }

    fn dump(&self) -> String {
        self.lines.iter().cloned().collect::<Vec<_>>().join("\n")
    }
}

pub fn find_python_executable(repo_root: Option<&Path>) -> Option<PathBuf> {
    if let Ok(env_py) = std::env::var("QUANTLAB_PYTHON") {
        let p = PathBuf::from(env_py);
        if p.exists() {
            return Some(p);
        }
    }
    if let Some(root) = repo_root {
        for rel in [".venv/Scripts/python.exe", ".venv/bin/python"] {
            let p = root.join(rel);
            if p.exists() {
                return Some(p);
            }
        }
    }
    for rel in [".venv/Scripts/python.exe", ".venv/bin/python"] {
        let p = PathBuf::from(rel);
        if p.exists() {
            return Some(p);
        }
    }
    for candidate in ["python3", "python"] {
        if let Ok(out) = Command::new(candidate).arg("--version").output() {
            if out.status.success() {
                return Some(PathBuf::from(candidate));
            }
        }
    }
    None
}

pub fn validate_python_file(path: &Path, repo_root: Option<&Path>) -> Result<Option<String>> {
    let Some(python) = find_python_executable(repo_root) else {
        return Ok(Some(
            "No local Python interpreter found (set QUANTLAB_PYTHON or install Python 3)".into(),
        ));
    };
    let output = Command::new(python)
        .arg("-c")
        .arg("import ast, sys; ast.parse(open(sys.argv[1], 'r', encoding='utf-8').read(), filename=sys.argv[1])")
        .arg(path)
        .output()
        .context("run python ast check")?;
    if output.status.success() {
        Ok(None)
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        Ok(Some(stderr))
    }
}

pub struct PythonStrategyRuntime {
    child: Child,
    stdin: BufWriter<ChildStdin>,
    resp_rx: Receiver<std::io::Result<Option<WorkerRawReply>>>,
    stderr_ring: Arc<Mutex<StderrRing>>,
    init_timeout: Duration,
    step_timeout: Duration,
    wire_format: IpcWireFormat,
    history_mmap_path: PathBuf,
    history_mmap_seq: u64,
    mmap_used_in_batch: bool,
    ipc_bytes_sent: u64,
    /// Tracks ObjectStore state already synchronized to the worker to send deltas only.
    synced_object_store: HashMap<String, String>,
    /// Tracks last-sent prices to send only changed prices per event.
    synced_last_prices: HashMap<String, f64>,
    /// Tracks whether an initial full indicator/microstructure sync has been sent.
    full_sync_done: bool,
    /// Tracks latest bar timestamp already sent per symbol so Python maintains a bounded history ring buffer via deltas.
    synced_history_ts: HashMap<String, i64>,
    synced_history_epoch: u64,
    synced_pit_revision: u64,
    /// Dynamic indicators registered during runtime callbacks (flushed into engine registry).
    pending_dynamic_indicators: Vec<IndicatorRegistration>,
    /// Optional Rust-side option chain filter applied before IPC serialization.
    option_filter: Option<quantlab_core::OptionChainFilter>,
}

impl PythonStrategyRuntime {
    pub fn spawn(
        project_dir: &Path,
        entry_file: &str,
        runtime_dir: &Path,
        parameters: HashMap<String, Value>,
    ) -> Result<Self> {
        let fmt = match std::env::var("QUANTLAB_PY_IPC_FORMAT")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "ndjson" | "json" => IpcWireFormat::Ndjson,
            _ => IpcWireFormat::MsgPackBinary,
        };
        Self::spawn_with_format(project_dir, entry_file, runtime_dir, parameters, fmt)
    }

    pub fn spawn_with_format(
        project_dir: &Path,
        entry_file: &str,
        runtime_dir: &Path,
        _parameters: HashMap<String, Value>,
        wire_format: IpcWireFormat,
    ) -> Result<Self> {
        let repo_root = runtime_dir.parent();
        let python = find_python_executable(repo_root).ok_or_else(|| {
            anyhow!("Python interpreter not found. Set QUANTLAB_PYTHON or install Python 3.")
        })?;
        let worker_script = runtime_dir.join("python_worker.py");
        if !worker_script.exists() {
            return Err(anyhow!(
                "Python worker bridge script missing at {}",
                worker_script.display()
            ));
        }

        let mut cmd = Command::new(&python);
        cmd.arg("-u")
            .arg(&worker_script)
            .arg(project_dir)
            .arg(entry_file);
        if wire_format == IpcWireFormat::MsgPackBinary {
            cmd.arg("--wire-format").arg("msgpack");
        } else {
            cmd.arg("--wire-format").arg("ndjson");
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("spawn python worker via {}", python.display()))?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("missing worker stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("missing worker stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| anyhow!("missing worker stderr"))?;

        // Background thread continuously drains stderr into a bounded ring buffer so the
        // 64KB OS pipe buffer can NEVER fill and deadlock the worker!
        let stderr_ring = Arc::new(Mutex::new(StderrRing::default()));
        let stderr_ring_bg = Arc::clone(&stderr_ring);
        thread::spawn(move || {
            let mut reader = BufReader::with_capacity(16 * 1024, stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim_end_matches(&['\r', '\n'][..]).to_string();
                        if !trimmed.is_empty() {
                            stderr_ring_bg.lock().push(trimmed);
                        }
                    }
                }
            }
        });

        // Dedicated stdout reader thread enables exact per-RPC watchdog timeouts via recv_timeout.
        let (resp_tx, resp_rx) = mpsc::sync_channel::<std::io::Result<Option<WorkerRawReply>>>(4);
        thread::spawn(move || {
            let mut reader = BufReader::with_capacity(64 * 1024, stdout);
            if wire_format == IpcWireFormat::MsgPackBinary {
                loop {
                    match read_length_prefixed_frame(&mut reader) {
                        Ok(None) => {
                            let _ = resp_tx.send(Ok(None));
                            break;
                        }
                        Ok(Some(frame)) => {
                            if resp_tx
                                .send(Ok(Some(WorkerRawReply::MsgPack(frame))))
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = resp_tx.send(Err(e));
                            break;
                        }
                    }
                }
            } else {
                loop {
                    let mut line = String::with_capacity(1024);
                    match reader.read_line(&mut line) {
                        Ok(0) => {
                            let _ = resp_tx.send(Ok(None));
                            break;
                        }
                        Ok(_) => {
                            if resp_tx
                                .send(Ok(Some(WorkerRawReply::Ndjson(line))))
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = resp_tx.send(Err(e));
                            break;
                        }
                    }
                }
            }
        });

        let init_ms = std::env::var("QUANTLAB_PY_INIT_TIMEOUT_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_INIT_TIMEOUT_MS);
        let step_ms = std::env::var("QUANTLAB_PY_STEP_TIMEOUT_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_STEP_TIMEOUT_MS);
        let mmap_id = NEXT_MMAP_WORKER_ID.fetch_add(1, Ordering::Relaxed);
        let history_mmap_path = std::env::temp_dir().join(format!(
            "ql_py_hist_{}_{}.qlarw",
            std::process::id(),
            mmap_id
        ));

        Ok(Self {
            child,
            stdin: BufWriter::with_capacity(64 * 1024, stdin),
            resp_rx,
            stderr_ring,
            init_timeout: Duration::from_millis(init_ms),
            step_timeout: Duration::from_millis(step_ms),
            wire_format,
            history_mmap_path,
            history_mmap_seq: 0,
            mmap_used_in_batch: false,
            ipc_bytes_sent: 0,
            synced_object_store: HashMap::new(),
            synced_last_prices: HashMap::new(),
            full_sync_done: false,
            synced_history_ts: HashMap::new(),
            synced_history_epoch: 0,
            synced_pit_revision: 0,
            pending_dynamic_indicators: Vec::new(),
            option_filter: None,
        })
    }

    pub fn wire_format(&self) -> IpcWireFormat {
        self.wire_format
    }

    pub fn ipc_bytes_sent(&self) -> u64 {
        self.ipc_bytes_sent
    }

    pub fn set_timeouts(&mut self, init_timeout: Duration, step_timeout: Duration) {
        self.init_timeout = init_timeout;
        self.step_timeout = step_timeout;
    }

    pub fn stderr_tail(&self) -> String {
        self.stderr_ring.lock().dump()
    }

    fn kill_worker(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.history_mmap_path);
    }

    fn maybe_export_history_mmap(
        &mut self,
        bars: &[Bar],
        in_deferred_batch: bool,
    ) -> Option<HistoryMmapDescriptor> {
        if self.wire_format != IpcWireFormat::MsgPackBinary || bars.len() < MMAP_HISTORY_MIN_BARS {
            return None;
        }
        if in_deferred_batch && self.mmap_used_in_batch {
            return None;
        }
        let next_seq = self.history_mmap_seq.wrapping_add(1);
        match write_columnar_bars_mmap_file(&self.history_mmap_path, bars, next_seq) {
            Ok(byte_len) => {
                self.history_mmap_seq = next_seq;
                if in_deferred_batch {
                    self.mmap_used_in_batch = true;
                }
                Some(HistoryMmapDescriptor {
                    path: self.history_mmap_path.to_string_lossy().to_string(),
                    rows: bars.len(),
                    byte_len,
                    seq: next_seq,
                })
            }
            Err(_) => None,
        }
    }

    fn rpc_with_timeout<T: Serialize>(
        &mut self,
        payload: &T,
        timeout: Duration,
    ) -> Result<WorkerResponse> {
        let write_res: Result<usize> = if self.wire_format == IpcWireFormat::MsgPackBinary {
            write_length_prefixed_msgpack(&mut self.stdin, payload)
        } else {
            serde_json::to_vec(payload)
                .map_err(anyhow::Error::from)
                .and_then(|bytes| {
                    let n = bytes.len() + 1;
                    self.stdin.write_all(&bytes)?;
                    self.stdin.write_all(b"\n")?;
                    self.stdin.flush()?;
                    Ok(n)
                })
        };
        match write_res {
            Ok(sent) => {
                self.ipc_bytes_sent = self.ipc_bytes_sent.saturating_add(sent as u64);
            }
            Err(err) => {
                let tail = self.stderr_tail();
                return Err(anyhow!(
                    "Failed writing RPC to Python worker ({err}). stderr: {}",
                    tail.trim()
                ));
            }
        }

        let raw_reply = match self.resp_rx.recv_timeout(timeout) {
            Ok(Ok(Some(reply))) => reply,
            Ok(Ok(None)) | Err(RecvTimeoutError::Disconnected) => {
                // Give stderr drain thread a tiny moment to flush final traceback bytes.
                thread::sleep(Duration::from_millis(15));
                let tail = self.stderr_tail();
                return Err(anyhow!(
                    "Python strategy worker terminated unexpectedly: {}",
                    tail.trim()
                ));
            }
            Ok(Err(io_err)) => {
                let tail = self.stderr_tail();
                return Err(anyhow!(
                    "Python strategy worker stdout read error ({io_err}): {}",
                    tail.trim()
                ));
            }
            Err(RecvTimeoutError::Timeout) => {
                self.kill_worker();
                let tail = self.stderr_tail();
                return Err(anyhow!(
                    "Python strategy RPC timed out after {}ms — worker killed (possible infinite loop or blocking call).{}",
                    timeout.as_millis(),
                    if tail.trim().is_empty() {
                        String::new()
                    } else {
                        format!(" stderr tail:\n{}", tail.trim())
                    }
                ));
            }
        };

        let resp: WorkerResponse = match raw_reply {
            WorkerRawReply::Ndjson(line) => serde_json::from_str(&line)
                .with_context(|| format!("decode python worker response: {}", line.trim()))?,
            WorkerRawReply::MsgPack(bytes) => {
                let val =
                    decode_msgpack_value(&bytes).context("decode python worker MsgPack frame")?;
                serde_json::from_value(val).context("deserialize python worker MsgPack response")?
            }
        };
        if !resp.ok {
            return Err(anyhow!(
                "{}",
                resp.error
                    .unwrap_or_else(|| "Unknown Python strategy error".into())
            ));
        }
        Ok(resp)
    }

    fn compute_object_store_delta(
        &mut self,
        current: &HashMap<String, String>,
    ) -> (Option<HashMap<String, String>>, Option<Vec<String>>) {
        let mut delta = HashMap::new();
        for (k, v) in current {
            if self.synced_object_store.get(k) != Some(v) {
                delta.insert(k.clone(), v.clone());
            }
        }
        let mut removed = Vec::new();
        for k in self.synced_object_store.keys() {
            if !current.contains_key(k) {
                removed.push(k.clone());
            }
        }
        for (k, v) in &delta {
            self.synced_object_store.insert(k.clone(), v.clone());
        }
        for k in &removed {
            self.synced_object_store.remove(k);
        }
        (
            if delta.is_empty() { None } else { Some(delta) },
            if removed.is_empty() {
                None
            } else {
                Some(removed)
            },
        )
    }

    fn compute_last_prices_delta(
        &mut self,
        current: &HashMap<String, f64>,
        focus_symbol: Option<&str>,
    ) -> Option<HashMap<String, f64>> {
        let mut delta = HashMap::new();
        if self.full_sync_done {
            if let Some(sym) = focus_symbol {
                let up = sym.to_uppercase();
                if let Some(&px) = current.get(&up) {
                    let unchanged = self
                        .synced_last_prices
                        .get(&up)
                        .map(|&old| (old - px).abs() <= 1e-12)
                        .unwrap_or(false);
                    if !unchanged {
                        self.synced_last_prices.insert(up.clone(), px);
                        delta.insert(up, px);
                    }
                }
                // Also sync any newly added symbols not yet seen
                if current.len() > self.synced_last_prices.len() {
                    for (k, &px) in current {
                        if !self.synced_last_prices.contains_key(k) {
                            self.synced_last_prices.insert(k.clone(), px);
                            delta.insert(k.clone(), px);
                        }
                    }
                }
            } else {
                for (k, &px) in current {
                    let unchanged = self
                        .synced_last_prices
                        .get(k)
                        .map(|&old| (old - px).abs() <= 1e-12)
                        .unwrap_or(false);
                    if !unchanged {
                        self.synced_last_prices.insert(k.clone(), px);
                        delta.insert(k.clone(), px);
                    }
                }
            }
        } else {
            for (k, &px) in current {
                self.synced_last_prices.insert(k.clone(), px);
                delta.insert(k.clone(), px);
            }
        }
        if delta.is_empty() {
            None
        } else {
            Some(delta)
        }
    }

    fn build_event_value<P: Serialize>(
        &mut self,
        op: &'static str,
        payload: P,
        view: &RuntimeContextView<'_>,
        focus_symbol: Option<&str>,
    ) -> Result<(Value, Option<u64>)> {
        let ind_map = if let Some(sym) = focus_symbol.filter(|_| self.full_sync_done) {
            view.indicators.snapshot_for_symbol(sym)
        } else {
            view.indicators.snapshot_all()
        };
        let ind_delta = if ind_map.is_empty() {
            None
        } else {
            Some(ind_map)
        };

        let micro_map = if let Some(sym) = focus_symbol.filter(|_| self.full_sync_done) {
            let mut m = HashMap::new();
            let up = sym.to_uppercase();
            if let Some(snap) = view.microstructure.get(&up) {
                m.insert(up, snap.clone());
            }
            m
        } else {
            view.microstructure.snapshot_all()
        };
        let micro_delta = if micro_map.is_empty() {
            None
        } else {
            Some(micro_map)
        };

        let lp_delta = self.compute_last_prices_delta(view.last_prices, focus_symbol);
        let (os_delta, os_removed) = self.compute_object_store_delta(view.object_store);
        let (hist_delta, history_reset) = self.compute_history_delta(view.history, focus_symbol);
        let mmap_desc = self.maybe_export_history_mmap(&hist_delta, true);
        let (pit_funds, pit_earns, new_pit_rev) = self.compute_pit_delta(view.history);
        self.full_sync_done = true;

        let req = EventRequest {
            op,
            ts_ns: view.ts_ns,
            is_warming_up: view.is_warming_up,
            payload,
            portfolio: view.portfolio,
            indicators_delta: ind_delta.as_ref(),
            microstructure_delta: micro_delta.as_ref(),
            last_prices_delta: lp_delta.as_ref(),
            object_store_delta: os_delta.as_ref(),
            object_store_removed: os_removed.as_deref(),
            history_delta: if mmap_desc.is_some() || hist_delta.is_empty() {
                None
            } else {
                Some(&hist_delta)
            },
            history_mmap: mmap_desc.as_ref(),
            history_reset,
            pit_fundamentals: pit_funds.as_deref(),
            pit_earnings: pit_earns.as_deref(),
        };
        let val = serde_json::to_value(&req).context("serialize python event frame")?;
        if let Some(rev) = new_pit_rev {
            self.synced_pit_revision = rev;
        }
        Ok((val, new_pit_rev))
    }

    fn send_event<P: Serialize>(
        &mut self,
        op: &'static str,
        payload: P,
        view: &RuntimeContextView<'_>,
        focus_symbol: Option<&str>,
    ) -> Result<Vec<StrategyAction>> {
        let ind_map = if let Some(sym) = focus_symbol.filter(|_| self.full_sync_done) {
            view.indicators.snapshot_for_symbol(sym)
        } else {
            view.indicators.snapshot_all()
        };
        let ind_delta = if ind_map.is_empty() {
            None
        } else {
            Some(ind_map)
        };

        let micro_map = if let Some(sym) = focus_symbol.filter(|_| self.full_sync_done) {
            let mut m = HashMap::new();
            let up = sym.to_uppercase();
            if let Some(snap) = view.microstructure.get(&up) {
                m.insert(up, snap.clone());
            }
            m
        } else {
            view.microstructure.snapshot_all()
        };
        let micro_delta = if micro_map.is_empty() {
            None
        } else {
            Some(micro_map)
        };

        let lp_delta = self.compute_last_prices_delta(view.last_prices, focus_symbol);
        let (os_delta, os_removed) = self.compute_object_store_delta(view.object_store);
        let (hist_delta, history_reset) = self.compute_history_delta(view.history, focus_symbol);
        let mmap_desc = self.maybe_export_history_mmap(&hist_delta, false);
        let (pit_funds, pit_earns, new_pit_rev) = self.compute_pit_delta(view.history);
        self.full_sync_done = true;

        let req = EventRequest {
            op,
            ts_ns: view.ts_ns,
            is_warming_up: view.is_warming_up,
            payload,
            portfolio: view.portfolio,
            indicators_delta: ind_delta.as_ref(),
            microstructure_delta: micro_delta.as_ref(),
            last_prices_delta: lp_delta.as_ref(),
            object_store_delta: os_delta.as_ref(),
            object_store_removed: os_removed.as_deref(),
            history_delta: if mmap_desc.is_some() || hist_delta.is_empty() {
                None
            } else {
                Some(&hist_delta)
            },
            history_mmap: mmap_desc.as_ref(),
            history_reset,
            pit_fundamentals: pit_funds.as_deref(),
            pit_earnings: pit_earns.as_deref(),
        };

        let resp = self.rpc_with_timeout(&req, self.step_timeout)?;
        if let Some(rev) = new_pit_rev {
            self.synced_pit_revision = rev;
        }
        if !resp.indicators.is_empty() {
            self.pending_dynamic_indicators.extend(resp.indicators);
        }
        // Keep synced_object_store aligned with any StoreSet the worker itself just emitted.
        for act in &resp.actions {
            match &act.kind {
                StrategyActionKind::StoreSet { key, value } => {
                    self.synced_object_store.insert(key.clone(), value.clone());
                }
                StrategyActionKind::SetOptionFilter { filter } => {
                    self.option_filter = Some(filter.clone());
                }
                _ => {}
            }
        }
        Ok(resp.actions)
    }

    fn compute_pit_delta(
        &self,
        history: Option<&crate::traits::SharedHistory>,
    ) -> (
        Option<Vec<quantlab_core::EquityFundamentalRecord>>,
        Option<Vec<quantlab_core::EarningsEvent>>,
        Option<u64>,
    ) {
        let Some(hist_arc) = history else {
            return (None, None, None);
        };
        let hist = hist_arc.read();
        let rev = hist.pit_revision();
        if rev == self.synced_pit_revision {
            return (None, None, None);
        }
        (
            Some(hist.pit_fundamentals().to_vec()),
            Some(hist.pit_earnings().to_vec()),
            Some(rev),
        )
    }

    fn compute_history_delta(
        &mut self,
        history: Option<&crate::traits::SharedHistory>,
        focus_symbol: Option<&str>,
    ) -> (Vec<Bar>, bool) {
        let Some(hist_arc) = history else {
            return (Vec::new(), false);
        };
        let hist = hist_arc.read();
        let epoch = hist.history_epoch();
        let reset = epoch != self.synced_history_epoch;
        if reset || !self.full_sync_done {
            self.synced_history_epoch = epoch;
            self.synced_history_ts.clear();
            let mut out = Vec::new();
            for sym in hist.symbols() {
                let bars = hist.window(&sym, 2048, None);
                if let Some(last) = bars.last() {
                    self.synced_history_ts.insert(sym, last.ts_ns);
                }
                out.extend(bars);
            }
            return (out, reset);
        }
        let symbols: Vec<String> = match focus_symbol {
            Some(s) if self.full_sync_done => vec![s.trim().to_uppercase()],
            _ => hist.symbols(),
        };
        let mut out = Vec::new();
        for sym in symbols {
            if let Some(latest) = hist.latest_bar(&sym) {
                let prev_ts = self
                    .synced_history_ts
                    .get(&sym)
                    .copied()
                    .unwrap_or(i64::MIN);
                if latest.ts_ns > prev_ts {
                    out.push(latest.clone());
                    self.synced_history_ts.insert(sym, latest.ts_ns);
                }
            }
        }
        (out, false)
    }

    fn apply_indicators(reg: &mut IndicatorRegistry, items: Vec<IndicatorRegistration>) {
        for item in items {
            let p = item.period.unwrap_or(14);
            match item.kind.as_str() {
                "sma" => {
                    reg.register_sma(&item.symbol, p);
                }
                "ema" => {
                    reg.register_ema(&item.symbol, p);
                }
                "dema" => {
                    reg.register_dema(&item.symbol, p);
                }
                "tema" => {
                    reg.register_tema(&item.symbol, p);
                }
                "wma" => {
                    reg.register_wma(&item.symbol, p);
                }
                "rsi" => {
                    reg.register_rsi(&item.symbol, p);
                }
                "stoch" => {
                    reg.register_stoch(&item.symbol, p, item.d_period.unwrap_or(3));
                }
                "willr" => {
                    reg.register_willr(&item.symbol, p);
                }
                "cci" => {
                    reg.register_cci(&item.symbol, p);
                }
                "roc" => {
                    reg.register_roc(&item.symbol, p);
                }
                "mom" => {
                    reg.register_mom(&item.symbol, p);
                }
                "bb" => {
                    reg.register_bb(&item.symbol, p, item.k.unwrap_or(2.0));
                }
                "keltner" => {
                    reg.register_keltner(&item.symbol, p, item.k.unwrap_or(1.5));
                }
                "donchian" => {
                    reg.register_donchian(&item.symbol, p);
                }
                "macd" => {
                    reg.register_macd(
                        &item.symbol,
                        item.fast.unwrap_or(12),
                        item.slow.unwrap_or(26),
                        item.signal.unwrap_or(9),
                    );
                }
                "atr" => {
                    reg.register_atr(&item.symbol, p);
                }
                "adx" => {
                    reg.register_adx(&item.symbol, p);
                }
                "stddev" => {
                    reg.register_stddev(&item.symbol, p);
                }
                "zscore" => {
                    reg.register_zscore(&item.symbol, p);
                }
                "vwap" => {
                    reg.register_vwap(&item.symbol);
                }
                "rolling_vwap" => {
                    reg.register_rolling_vwap(&item.symbol, p);
                }
                "obv" => {
                    reg.register_obv(&item.symbol);
                }
                _ => {}
            }
        }
    }

    fn apply_init_actions(
        actions: &[StrategyAction],
        consolidators: &mut ConsolidatorRegistry,
        schedules: &mut Vec<(usize, String)>,
        option_filter: &mut Option<quantlab_core::OptionChainFilter>,
    ) {
        for act in actions {
            match &act.kind {
                StrategyActionKind::RegisterConsolidator {
                    symbol,
                    period_secs,
                } => {
                    consolidators.register(symbol, *period_secs);
                }
                StrategyActionKind::ScheduleInterval { every_n_bars, name } => {
                    schedules.push((*every_n_bars, name.clone()));
                }
                StrategyActionKind::SetOptionFilter { filter } => {
                    *option_filter = Some(filter.clone());
                }
                _ => {}
            }
        }
    }
}

impl StrategyRuntime for PythonStrategyRuntime {
    fn language(&self) -> StrategyLanguage {
        StrategyLanguage::Python
    }

    fn initialize(&mut self, ctx: &mut StrategyInitContext<'_>) -> Result<Vec<StrategyAction>> {
        let req = InitRequest {
            op: "initialize",
            parameters: ctx.parameters,
            object_store: ctx.object_store,
        };
        let resp = self.rpc_with_timeout(&req, self.init_timeout)?;
        self.synced_object_store = ctx.object_store.clone();
        for act in &resp.actions {
            if let StrategyActionKind::StoreSet { key, value } = &act.kind {
                self.synced_object_store.insert(key.clone(), value.clone());
            }
        }
        Self::apply_indicators(ctx.indicators, resp.indicators);
        Self::apply_init_actions(
            &resp.actions,
            ctx.consolidators,
            ctx.schedules,
            &mut self.option_filter,
        );
        Ok(resp.actions)
    }

    fn on_bar(&mut self, bar: &Bar, view: &RuntimeContextView<'_>) -> Result<Vec<StrategyAction>> {
        self.send_event("on_bar", BarPayload { bar }, view, Some(&bar.symbol))
    }

    fn on_tick(
        &mut self,
        tick: &Tick,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.send_event("on_tick", TickPayload { tick }, view, Some(&tick.symbol))
    }

    fn on_orderbook(
        &mut self,
        book: &OrderBookSnapshot,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.send_event(
            "on_orderbook",
            OrderBookPayload { orderbook: book },
            view,
            Some(&book.symbol),
        )
    }

    fn on_option_chain(
        &mut self,
        chain: &quantlab_core::OptionChainSnapshot,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        // Enrich IV/Greeks and pre-prune natively in Rust BEFORE NDJSON serialization.
        let filtered = match &self.option_filter {
            Some(f) => f.enrich_and_apply(chain),
            None => quantlab_core::enrich_option_chain(chain),
        };
        self.send_event(
            "on_option_chain",
            OptionChainPayload { chain: &filtered },
            view,
            Some(&chain.underlying),
        )
    }

    fn on_consolidated_bar(
        &mut self,
        period_secs: i64,
        bar: &Bar,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.send_event(
            "on_consolidated_bar",
            ConsolidatedBarPayload { period_secs, bar },
            view,
            Some(&bar.symbol),
        )
    }

    fn on_schedule(
        &mut self,
        name: &str,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.send_event("on_schedule", SchedulePayload { name }, view, None)
    }

    fn on_universe_selection(
        &mut self,
        candidates: &[UniverseCandidate],
        view: &RuntimeContextView<'_>,
    ) -> Result<Option<Vec<String>>> {
        let (hist_delta, history_reset) = self.compute_history_delta(view.history, None);
        let mmap_desc = self.maybe_export_history_mmap(&hist_delta, false);
        let (pit_funds, pit_earns, new_pit_rev) = self.compute_pit_delta(view.history);
        let req = EventRequest {
            op: "on_universe_selection",
            ts_ns: view.ts_ns,
            is_warming_up: view.is_warming_up,
            payload: UniversePayload { candidates },
            portfolio: view.portfolio,
            indicators_delta: None,
            microstructure_delta: None,
            last_prices_delta: None,
            object_store_delta: None,
            object_store_removed: None,
            history_delta: if mmap_desc.is_some() || hist_delta.is_empty() {
                None
            } else {
                Some(&hist_delta)
            },
            history_mmap: mmap_desc.as_ref(),
            history_reset,
            pit_fundamentals: pit_funds.as_deref(),
            pit_earnings: pit_earns.as_deref(),
        };
        let resp = self.rpc_with_timeout(&req, self.step_timeout)?;
        if let Some(rev) = new_pit_rev {
            self.synced_pit_revision = rev;
        }
        Ok(resp.selected_symbols)
    }

    fn on_securities_changed(
        &mut self,
        added: &[String],
        removed: &[String],
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.send_event(
            "on_securities_changed",
            SecuritiesChangedPayload { added, removed },
            view,
            None,
        )
    }

    fn on_order_event(
        &mut self,
        order: &Order,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.send_event(
            "on_order_event",
            OrderEventPayload { order },
            view,
            Some(&order.symbol),
        )
    }

    fn on_end_of_algorithm(
        &mut self,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.send_event("on_end", EmptyPayload {}, view, None)
    }

    fn flush_dynamic_indicators(&mut self, indicators: &mut IndicatorRegistry) {
        if !self.pending_dynamic_indicators.is_empty() {
            let items = std::mem::take(&mut self.pending_dynamic_indicators);
            Self::apply_indicators(indicators, items);
            // Force a fresh sync on the next event so newly registered indicators appear immediately.
            self.full_sync_done = false;
        }
    }

    fn supports_batch_events(&self) -> bool {
        true
    }

    fn build_event_frame(
        &mut self,
        event: &quantlab_core::MarketEvent,
        view: &RuntimeContextView<'_>,
    ) -> Result<Option<Value>> {
        let (val, _) = match event {
            quantlab_core::MarketEvent::Bar(bar) => {
                self.build_event_value("on_bar", BarPayload { bar }, view, Some(&bar.symbol))?
            }
            quantlab_core::MarketEvent::Tick(tick) => {
                self.build_event_value("on_tick", TickPayload { tick }, view, Some(&tick.symbol))?
            }
            quantlab_core::MarketEvent::OrderBook(book) => self.build_event_value(
                "on_orderbook",
                OrderBookPayload { orderbook: book },
                view,
                Some(&book.symbol),
            )?,
            _ => return Ok(None),
        };
        Ok(Some(val))
    }

    fn send_batch_event_frames(
        &mut self,
        events: &[Value],
    ) -> Result<(Vec<StrategyAction>, Option<usize>)> {
        let (actions, flushed_at) = self.send_batch_events_inner(events)?;
        if flushed_at.is_some() {
            // Reset mutable per-event delta caches so the next callback resynchronizes exactly
            // from committed engine state. Keep `synced_object_store` intact so any `StoreRemove`
            // emitted on the flushing event still produces an `object_store_removed` delta.
            self.full_sync_done = false;
            self.synced_last_prices.clear();
            self.synced_history_ts.clear();
            self.synced_history_epoch = u64::MAX;
        }
        Ok((actions, flushed_at))
    }

    fn shutdown(&mut self) -> Result<()> {
        let _ = self.rpc_with_timeout(
            &ShutdownRequest { op: "shutdown" },
            Duration::from_millis(500),
        );
        self.kill_worker();
        Ok(())
    }
}

impl PythonStrategyRuntime {
    /// Returns true if the underlying Python child process is still running.
    pub fn check_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    /// Resets the resident worker by re-instantiating the `QCAlgorithm` subclass in-process
    /// and calling `initialize()` without paying OS process spawn or import overhead.
    pub fn reset_for_trial(
        &mut self,
        ctx: &mut StrategyInitContext<'_>,
    ) -> Result<Vec<StrategyAction>> {
        self.synced_object_store.clear();
        self.synced_last_prices.clear();
        self.full_sync_done = false;
        self.mmap_used_in_batch = false;
        self.synced_history_ts.clear();
        self.synced_history_epoch = 0;
        self.synced_pit_revision = 0;
        self.pending_dynamic_indicators.clear();
        self.option_filter = None;

        let req = InitRequest {
            op: "reset",
            parameters: ctx.parameters,
            object_store: ctx.object_store,
        };
        let resp = self.rpc_with_timeout(&req, self.init_timeout)?;
        self.synced_object_store = ctx.object_store.clone();
        for act in &resp.actions {
            if let StrategyActionKind::StoreSet { key, value } = &act.kind {
                self.synced_object_store.insert(key.clone(), value.clone());
            }
        }
        Self::apply_indicators(ctx.indicators, resp.indicators);
        Self::apply_init_actions(
            &resp.actions,
            ctx.consolidators,
            ctx.schedules,
            &mut self.option_filter,
        );
        Ok(resp.actions)
    }

    fn send_batch_events_inner(
        &mut self,
        events: &[Value],
    ) -> Result<(Vec<StrategyAction>, Option<usize>)> {
        self.mmap_used_in_batch = false;
        if events.is_empty() {
            return Ok((Vec::new(), None));
        }
        let req = BatchEventsRequest {
            op: "batch_events",
            events,
        };
        let resp = self.rpc_with_timeout(&req, self.step_timeout)?;
        if !resp.indicators.is_empty() {
            self.pending_dynamic_indicators.extend(resp.indicators);
        }
        for act in &resp.actions {
            match &act.kind {
                StrategyActionKind::StoreSet { key, value } => {
                    self.synced_object_store.insert(key.clone(), value.clone());
                }
                StrategyActionKind::SetOptionFilter { filter } => {
                    self.option_filter = Some(filter.clone());
                }
                _ => {}
            }
        }
        Ok((resp.actions, resp.flushed_at))
    }

    /// Sends a micro-batch of serialized event frames in a single IPC round-trip.
    /// Returns `(actions, flushed_at)` where `flushed_at` is the 0-based index of the event
    /// that triggered an early flush (or `None` when every event completed with no actions).
    pub fn send_batch_events(
        &mut self,
        events: &[Value],
        indicators: &mut IndicatorRegistry,
    ) -> Result<(Vec<StrategyAction>, Option<usize>)> {
        let (actions, flushed_at) = self.send_batch_events_inner(events)?;
        self.flush_dynamic_indicators(indicators);
        Ok((actions, flushed_at))
    }

    /// Returns the OS process ID of the resident Python worker (useful for pool reuse verification).
    pub fn pid(&self) -> u32 {
        self.child.id()
    }
}

impl Drop for PythonStrategyRuntime {
    fn drop(&mut self) {
        self.kill_worker();
    }
}

/// Thread-safe pool of resident `PythonStrategyRuntime` workers shared across parallel
/// Rayon optimization trials. Reuses workers via `op: "reset"` and recycles any worker
/// that errors, times out, exits, or exceeds `max_reuses_per_worker`.
pub struct PythonWorkerPool {
    project_dir: PathBuf,
    entry_file: String,
    runtime_dir: PathBuf,
    max_workers: usize,
    max_reuses_per_worker: usize,
    wire_format: IpcWireFormat,
    idle: Mutex<Vec<(PythonStrategyRuntime, usize)>>,
}

impl PythonWorkerPool {
    pub fn new(
        project_dir: PathBuf,
        entry_file: String,
        runtime_dir: PathBuf,
        max_workers: usize,
    ) -> Self {
        Self {
            project_dir,
            entry_file,
            runtime_dir,
            max_workers: max_workers.max(1),
            max_reuses_per_worker: 250,
            wire_format: IpcWireFormat::default(),
            idle: Mutex::new(Vec::new()),
        }
    }

    pub fn with_max_reuses(mut self, max_reuses: usize) -> Self {
        self.max_reuses_per_worker = max_reuses.max(1);
        self
    }

    pub fn with_wire_format(mut self, wire_format: IpcWireFormat) -> Self {
        self.wire_format = wire_format;
        self
    }

    pub fn acquire(&self) -> Result<PooledPythonWorker<'_>> {
        loop {
            let candidate = self.idle.lock().pop();
            match candidate {
                Some((mut worker, reuses)) => {
                    if reuses < self.max_reuses_per_worker && worker.check_alive() {
                        return Ok(PooledPythonWorker {
                            pool: self,
                            worker: Some(worker),
                            reuses,
                            is_reused: true,
                            tainted: false,
                        });
                    }
                    let _ = worker.shutdown();
                }
                None => {
                    let worker = PythonStrategyRuntime::spawn_with_format(
                        &self.project_dir,
                        &self.entry_file,
                        &self.runtime_dir,
                        HashMap::new(),
                        self.wire_format,
                    )?;
                    return Ok(PooledPythonWorker {
                        pool: self,
                        worker: Some(worker),
                        reuses: 0,
                        is_reused: false,
                        tainted: false,
                    });
                }
            }
        }
    }

    pub fn idle_count(&self) -> usize {
        self.idle.lock().len()
    }
}

/// RAII lease for a pooled `PythonStrategyRuntime` worker.
pub struct PooledPythonWorker<'a> {
    pool: &'a PythonWorkerPool,
    worker: Option<PythonStrategyRuntime>,
    reuses: usize,
    is_reused: bool,
    tainted: bool,
}

impl<'a> PooledPythonWorker<'a> {
    pub fn is_reused(&self) -> bool {
        self.is_reused
    }

    pub fn reuses(&self) -> usize {
        self.reuses
    }

    pub fn pid(&self) -> Option<u32> {
        self.worker.as_ref().map(|w| w.pid())
    }

    /// Marks this worker tainted so it will be terminated instead of returned to the pool.
    pub fn mark_tainted(&mut self) {
        self.tainted = true;
    }

    pub fn as_runtime_mut(&mut self) -> &mut PythonStrategyRuntime {
        self.worker.as_mut().expect("pooled worker missing")
    }

    /// Initializes a freshly spawned worker or fast-resets a reused worker via `op: "reset"`.
    pub fn initialize_or_reset(
        &mut self,
        ctx: &mut StrategyInitContext<'_>,
    ) -> Result<Vec<StrategyAction>> {
        let reused = self.is_reused;
        let res = {
            let w = self.as_runtime_mut();
            if reused {
                w.reset_for_trial(ctx)
            } else {
                w.initialize(ctx)
            }
        };
        if res.is_err() {
            self.tainted = true;
        }
        res
    }
}

impl<'a> Drop for PooledPythonWorker<'a> {
    fn drop(&mut self) {
        let Some(mut worker) = self.worker.take() else {
            return;
        };
        if !self.tainted && self.reuses < self.pool.max_reuses_per_worker && worker.check_alive() {
            let mut idle = self.pool.idle.lock();
            if idle.len() < self.pool.max_workers {
                idle.push((worker, self.reuses + 1));
                return;
            }
        }
        let _ = worker.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{MicrostructureRegistry, PortfolioSnapshot};
    use std::collections::BTreeMap;

    fn repo_runtime_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("runtime")
    }

    fn empty_snap() -> PortfolioSnapshot {
        PortfolioSnapshot {
            ts_ns: 0,
            cash: 100_000.0,
            equity: 100_000.0,
            holdings_value: 0.0,
            unrealized_pnl: 0.0,
            realized_pnl: 0.0,
            total_fees: 0.0,
            positions: BTreeMap::new(),
            ..Default::default()
        }
    }

    fn make_bar(ts_ns: i64, close: f64) -> Bar {
        Bar {
            symbol: "AAPL".into(),
            ts_ns,
            open: close,
            high: close,
            low: close,
            close,
            volume: 100.0,
        }
    }

    fn unique_tmp(prefix: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}_{}_{nanos}", std::process::id()))
    }

    #[test]
    fn python_worker_survives_stderr_flood_captures_print_dedups_callbacks_and_registers_dynamic_indicators(
    ) {
        let tmp = unique_tmp("ql_py_ipc");
        std::fs::create_dir_all(&tmp).unwrap();
        let code = r#"
import sys
from quantlab import QCAlgorithm

class StressAlgo(QCAlgorithm):
    def initialize(self):
        self.bar_calls = 0
        self.data_calls = 0
        self.dyn_sma = None
        # Emit > 128 KB to stderr (> OS 64KB pipe buffer) to verify background drain prevents deadlock!
        sys.stderr.write(("W" * 1024 + "\n") * 150)
        sys.stderr.flush()
        print("hello from print() during initialize")

    def on_bar(self, bar):
        self.bar_calls += 1
        print(f"bar #{self.bar_calls} close={bar.close}")
        if self.bar_calls == 1:
            # Dynamically register an indicator at runtime!
            self.dyn_sma = self.sma("AAPL", 2)
        if self.dyn_sma is not None and self.dyn_sma.is_ready:
            self.log(f"dyn_sma_ready={self.dyn_sma.value:.2f}")

    def on_data(self, data):
        # Must NOT be called when on_bar is overridden!
        self.data_calls += 1
        self.log("DUPLICATE_ON_DATA_FIRED")
"#;
        std::fs::write(tmp.join("main.py"), code).unwrap();

        let mut rt =
            PythonStrategyRuntime::spawn(&tmp, "main.py", &repo_runtime_dir(), HashMap::new())
                .expect("spawn python worker");
        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::new();
        let mut schedules = Vec::new();
        let object_store = HashMap::new();
        let params = HashMap::new();

        let init_acts = rt
            .initialize(&mut StrategyInitContext {
                parameters: &params,
                indicators: &mut indicators,
                consolidators: &mut consolidators,
                schedules: &mut schedules,
                object_store: &object_store,
            })
            .expect("initialize must not deadlock on >128KB stderr or fail on print()");

        assert!(
            init_acts.iter().any(|a| matches!(
                &a.kind,
                StrategyActionKind::Log { message, .. } if message.contains("hello from print()")
            )),
            "print() must be captured as Log action without breaking NDJSON"
        );

        let snap = empty_snap();
        let micro = MicrostructureRegistry::new();
        let last_prices = HashMap::from([("AAPL".to_string(), 100.0)]);

        let mut saw_dyn_ready = false;
        let mut saw_dup_on_data = false;

        for (i, px) in [100.0, 110.0, 130.0].into_iter().enumerate() {
            let bar = make_bar((i as i64 + 1) * 60_000_000_000, px);
            indicators.update_bar(&bar);
            let view = RuntimeContextView {
                ts_ns: bar.ts_ns,
                is_warming_up: false,
                portfolio: &snap,
                indicators: &indicators,
                microstructure: &micro,
                last_prices: &last_prices,
                object_store: &object_store,
                history: None,
            };
            let acts = rt.on_bar(&bar, &view).expect("on_bar succeeded");
            rt.flush_dynamic_indicators(&mut indicators);
            for a in acts {
                if let StrategyActionKind::Log { message, .. } = a.kind {
                    if message.contains("dyn_sma_ready=120.00") {
                        saw_dyn_ready = true;
                    }
                    if message.contains("DUPLICATE_ON_DATA_FIRED") {
                        saw_dup_on_data = true;
                    }
                }
            }
        }

        assert!(
            saw_dyn_ready,
            "Dynamically registered runtime SMA(2) must become ready with (110+130)/2 = 120.00"
        );
        assert!(
            !saw_dup_on_data,
            "on_data() must not duplicate-fire when on_bar() is overridden"
        );

        let _ = rt.shutdown();
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn python_worker_rpc_watchdog_kills_infinite_loop_on_timeout() {
        let tmp = unique_tmp("ql_py_timeout");
        std::fs::create_dir_all(&tmp).unwrap();
        let code = r#"
from quantlab import QCAlgorithm

class HangAlgo(QCAlgorithm):
    def on_bar(self, bar):
        while True:
            pass
"#;
        std::fs::write(tmp.join("main.py"), code).unwrap();

        let mut rt =
            PythonStrategyRuntime::spawn(&tmp, "main.py", &repo_runtime_dir(), HashMap::new())
                .expect("spawn python worker");
        rt.set_timeouts(Duration::from_secs(5), Duration::from_millis(250));

        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::new();
        let mut schedules = Vec::new();
        let object_store = HashMap::new();
        let params = HashMap::new();
        rt.initialize(&mut StrategyInitContext {
            parameters: &params,
            indicators: &mut indicators,
            consolidators: &mut consolidators,
            schedules: &mut schedules,
            object_store: &object_store,
        })
        .unwrap();

        let snap = empty_snap();
        let micro = MicrostructureRegistry::new();
        let last_prices = HashMap::from([("AAPL".to_string(), 100.0)]);
        let bar = make_bar(60_000_000_000, 100.0);
        let view = RuntimeContextView {
            ts_ns: bar.ts_ns,
            is_warming_up: false,
            portfolio: &snap,
            indicators: &indicators,
            microstructure: &micro,
            last_prices: &last_prices,
            object_store: &object_store,
            history: None,
        };
        let err = rt.on_bar(&bar, &view).unwrap_err();
        assert!(
            err.to_string().contains("timed out"),
            "Expected timeout error, got: {err}"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn option_chain_filter_pre_prunes_500_contracts_before_python_ipc() {
        let tmp = std::env::temp_dir().join(format!(
            "ql_py_opt_{}_{}",
            std::process::id(),
            quantlab_core::now_ns()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        let script = r#"
from AlgorithmImports import QCAlgorithm

class OptFilterAlgo(QCAlgorithm):
    def initialize(self):
        self.set_option_filter(
            dte_range=(15.0, 45.0),
            abs_delta_range=(0.15, 0.35),
            max_strikes_around_atm=10,
            rights=["put"],
        )
    def on_option_chain(self, chain):
        n = len(chain.get("contracts", []))
        self.log(f"FILTERED_COUNT={n}")
        if n > 0:
            c = chain["contracts"][0]
            self.log(f"FIRST_DELTA={c['greeks']['delta']:.3f}")
"#;
        std::fs::write(tmp.join("main.py"), script).unwrap();
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let mut rt = PythonStrategyRuntime::spawn(
            &tmp,
            "main.py",
            &repo_root.join("runtime"),
            HashMap::new(),
        )
        .unwrap();
        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::new();
        let mut schedules = Vec::new();
        let object_store = HashMap::new();
        let params = HashMap::new();
        rt.initialize(&mut StrategyInitContext {
            parameters: &params,
            indicators: &mut indicators,
            consolidators: &mut consolidators,
            schedules: &mut schedules,
            object_store: &object_store,
        })
        .unwrap();

        // Construct a 500-contract option chain (250 strikes x Call/Put) at 30 DTE.
        let t0 = 1_704_067_200_000_000_000i64;
        let exp_ts = t0 + 30 * 86_400_000_000_000i64;
        let mut contracts = Vec::with_capacity(500);
        for i in 0..250 {
            let strike = 375.0 + i as f64 * 1.0;
            for right in [
                quantlab_core::OptionRight::Call,
                quantlab_core::OptionRight::Put,
            ] {
                let theo = quantlab_core::bsm_price(
                    500.0,
                    strike,
                    30.0 / 365.0,
                    0.045,
                    0.012,
                    0.22,
                    right,
                );
                contracts.push(quantlab_core::OptionContractQuote {
                    symbol: format!("SPY-20240203-{strike:.0}-{}", right.code()),
                    underlying: "SPY".into(),
                    expiry_ymd: 20240203,
                    expiry_ts_ns: exp_ts,
                    strike,
                    right,
                    exercise_style: quantlab_core::ExerciseStyle::European,
                    settlement: quantlab_core::SettlementKind::Physical,
                    multiplier: 100.0,
                    bid: (theo - 0.05).max(0.01),
                    ask: (theo + 0.05).max(0.02),
                    bid_size: 10.0,
                    ask_size: 10.0,
                    volume: 100.0,
                    open_interest: 1000.0,
                    mark_iv: 0.22,
                    greeks: None,
                });
            }
        }
        assert_eq!(contracts.len(), 500);
        let chain = quantlab_core::OptionChainSnapshot {
            underlying: "SPY".into(),
            ts_ns: t0,
            underlying_price: 500.0,
            risk_free_rate: 0.045,
            dividend_yield: 0.012,
            contracts,
        };
        let snap = empty_snap();
        let micro = MicrostructureRegistry::new();
        let last_prices = HashMap::from([("SPY".to_string(), 500.0)]);
        let view = RuntimeContextView {
            ts_ns: t0,
            is_warming_up: false,
            portfolio: &snap,
            indicators: &indicators,
            microstructure: &micro,
            last_prices: &last_prices,
            object_store: &object_store,
            history: None,
        };
        let acts = rt.on_option_chain(&chain, &view).unwrap();
        let mut saw_filtered = None;
        for a in acts {
            if let StrategyActionKind::Log { message, .. } = a.kind {
                if let Some(rest) = message.strip_prefix("FILTERED_COUNT=") {
                    saw_filtered = rest.parse::<usize>().ok();
                }
            }
        }
        let n = saw_filtered.expect("expected FILTERED_COUNT log");
        assert!(
            n > 0 && n <= 25,
            "Expected 500-contract chain pre-pruned to <= 25 puts in Rust before Python IPC, got {n}"
        );
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn python_worker_pool_reuses_resets_respawns_and_flushes_batch_events_causally() {
        let tmp = unique_tmp("ql_py_pool");
        std::fs::create_dir_all(&tmp).unwrap();
        let code = r#"
from quantlab import QCAlgorithm

class PoolAlgo(QCAlgorithm):
    def initialize(self):
        self.counter = 0
        self.tag = str(self.get_parameter("tag", "default"))
        self.log(f"INIT_TAG={self.tag}")

    def on_bar(self, bar):
        self.counter += 1
        if bar.close >= 105.0:
            self.log(f"TRIGGER_{self.tag}_{self.counter}_{bar.close:.1f}")
"#;
        std::fs::write(tmp.join("main.py"), code).unwrap();
        let pool = PythonWorkerPool::new(tmp.clone(), "main.py".into(), repo_runtime_dir(), 1)
            .with_max_reuses(5);

        let run_init = |worker: &mut PooledPythonWorker<'_>, tag: &str| {
            let mut indicators = IndicatorRegistry::new();
            let mut consolidators = ConsolidatorRegistry::new();
            let mut schedules = Vec::new();
            let object_store = HashMap::new();
            let params = HashMap::from([("tag".to_string(), serde_json::json!(tag))]);
            worker
                .initialize_or_reset(&mut StrategyInitContext {
                    parameters: &params,
                    indicators: &mut indicators,
                    consolidators: &mut consolidators,
                    schedules: &mut schedules,
                    object_store: &object_store,
                })
                .unwrap()
        };

        let pid1 = {
            let mut w1 = pool.acquire().unwrap();
            assert!(!w1.is_reused());
            let pid = w1.pid().unwrap();
            let acts = run_init(&mut w1, "A");
            assert!(acts.iter().any(|a| matches!(
                &a.kind,
                StrategyActionKind::Log { message, .. } if message.contains("INIT_TAG=A")
            )));
            pid
        };
        assert_eq!(pool.idle_count(), 1);

        // Second acquire must reuse the exact same OS PID and cleanly reset state/parameters.
        {
            let mut w2 = pool.acquire().unwrap();
            assert!(w2.is_reused());
            assert_eq!(w2.pid().unwrap(), pid1);
            let acts = run_init(&mut w2, "B");
            assert!(acts.iter().any(|a| matches!(
                &a.kind,
                StrategyActionKind::Log { message, .. } if message.contains("INIT_TAG=B")
            )));

            // Micro-batched events: index 0 & 1 emit nothing; index 2 crosses 105 and flushes immediately.
            let snap = empty_snap();
            let mk_evt = |i: i64, close: f64| {
                serde_json::json!({
                    "op": "on_bar",
                    "ts_ns": i * 60_000_000_000i64,
                    "is_warming_up": false,
                    "bar": { "symbol": "AAPL", "ts_ns": i * 60_000_000_000i64, "open": close, "high": close, "low": close, "close": close, "volume": 100.0 },
                    "portfolio": snap,
                })
            };
            let batch = vec![
                mk_evt(1, 100.0),
                mk_evt(2, 101.0),
                mk_evt(3, 106.0),
                mk_evt(4, 107.0),
            ];
            let mut inds = IndicatorRegistry::new();
            let (b_acts, flushed_at) = w2
                .as_runtime_mut()
                .send_batch_events(&batch, &mut inds)
                .unwrap();
            assert_eq!(flushed_at, Some(2));
            assert!(b_acts.iter().any(|a| matches!(
                &a.kind,
                StrategyActionKind::Log { message, .. } if message == "TRIGGER_B_3_106.0"
            )));

            // Taint worker to verify pool discards and respawns cleanly on next acquire.
            w2.mark_tainted();
        }
        assert_eq!(pool.idle_count(), 0);

        {
            let mut w3 = pool.acquire().unwrap();
            assert!(!w3.is_reused());
            let _ = run_init(&mut w3, "C");
        }
        assert_eq!(pool.idle_count(), 1);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn v360_binary_msgpack_ipc_and_mmap_history_match_ndjson_with_lower_wire_bytes() {
        use parking_lot::RwLock;
        use quantlab_core::{HistoryBuffer, MarketEvent, MicrostructureRegistry};

        let tmp = std::env::temp_dir().join(format!(
            "ql_py_msgpack_mmap_{}_{}",
            std::process::id(),
            NEXT_MMAP_WORKER_ID.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::write(
            tmp.join("main.py"),
            r#"
from quantlab import QCAlgorithm

class BinaryParityAlgo(QCAlgorithm):
    def on_bar(self, bar):
        cols = self.history_columnar(["AAPL", "MSFT", "NVDA"], 20)
        mean_sum = sum(sum(cols[s]["close"]) for s in ("AAPL", "MSFT", "NVDA"))
        if mean_sum > 0:
            self.market_order(bar.symbol, round(mean_sum * 0.0001, 4))
            self.log(f"DIGEST={mean_sum:.6f}")
"#,
        )
        .unwrap();

        let runtime_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("runtime");

        // Pre-populate 90 bars across 3 symbols (>= MMAP_HISTORY_MIN_BARS) so initial sync uses QLARW01 mmap.
        let mut hbuf = HistoryBuffer::default();
        for i in 0..30 {
            let ts = 1_760_000_000_000_000_000_i64 + i * 60_000_000_000;
            for (idx, sym) in ["AAPL", "MSFT", "NVDA"].iter().enumerate() {
                let px = 100.0 + (idx as f64) * 50.0 + (i as f64) * 0.375;
                hbuf.push_event(&MarketEvent::Bar(Bar {
                    symbol: (*sym).to_string(),
                    ts_ns: ts,
                    open: px - 0.1,
                    high: px + 0.4,
                    low: px - 0.3,
                    close: px,
                    volume: 1_000.0 + (i as f64) * 10.0,
                }));
            }
        }
        let shared_hist = Arc::new(RwLock::new(hbuf));

        let run_with_format = |fmt: IpcWireFormat| -> (Vec<StrategyAction>, u64) {
            let mut rt = PythonStrategyRuntime::spawn_with_format(
                &tmp,
                "main.py",
                &runtime_dir,
                HashMap::new(),
                fmt,
            )
            .unwrap();
            let params = HashMap::new();
            let mut inds = IndicatorRegistry::new();
            let mut cons = ConsolidatorRegistry::new();
            let mut sched = Vec::new();
            let store = HashMap::new();
            let mut init_ctx = StrategyInitContext {
                parameters: &params,
                indicators: &mut inds,
                consolidators: &mut cons,
                schedules: &mut sched,
                object_store: &store,
            };
            rt.initialize(&mut init_ctx).unwrap();

            let snap = empty_snap();
            let micro = MicrostructureRegistry::new();
            let prices = HashMap::from([
                ("AAPL".to_string(), 111.25),
                ("MSFT".to_string(), 161.25),
                ("NVDA".to_string(), 211.25),
            ]);
            let trigger_bar = Bar {
                symbol: "AAPL".into(),
                ts_ns: 1_760_000_000_000_000_000_i64 + 30 * 60_000_000_000,
                open: 111.0,
                high: 111.5,
                low: 110.8,
                close: 111.25,
                volume: 1500.0,
            };
            let view = RuntimeContextView {
                ts_ns: trigger_bar.ts_ns,
                is_warming_up: false,
                portfolio: &snap,
                indicators: &inds,
                microstructure: &micro,
                last_prices: &prices,
                object_store: &store,
                history: Some(&shared_hist),
            };
            let acts = rt.on_bar(&trigger_bar, &view).unwrap();
            let sent = rt.ipc_bytes_sent();
            rt.shutdown().unwrap();
            (acts, sent)
        };

        let (acts_ndjson, bytes_ndjson) = run_with_format(IpcWireFormat::Ndjson);
        let (acts_msgpack, bytes_msgpack) = run_with_format(IpcWireFormat::MsgPackBinary);

        assert_eq!(
            serde_json::to_string(&acts_msgpack).unwrap(),
            serde_json::to_string(&acts_ndjson).unwrap(),
            "MsgPackBinary + mmap history actions must be bit-identical to Ndjson"
        );
        assert!(
            bytes_msgpack * 2 < bytes_ndjson,
            "Expected MsgPackBinary + mmap history pipe bytes ({bytes_msgpack}) to be <50% of Ndjson ({bytes_ndjson})"
        );

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
