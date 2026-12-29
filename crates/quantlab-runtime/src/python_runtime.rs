use anyhow::{anyhow, Context, Result};
use quantlab_core::{
    Bar, ConsolidatorRegistry, IndicatorRegistry, Order, OrderBookSnapshot, StrategyAction,
    StrategyActionKind, StrategyLanguage, Tick,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use crate::traits::{RuntimeContextView, StrategyInitContext, StrategyRuntime};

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
    stdout: BufReader<ChildStdout>,
    line_buf: String,
}

impl PythonStrategyRuntime {
    pub fn spawn(
        project_dir: &Path,
        entry_file: &str,
        runtime_dir: &Path,
        _parameters: HashMap<String, Value>,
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

        let mut child = Command::new(&python)
            .arg("-u")
            .arg(&worker_script)
            .arg(project_dir)
            .arg(entry_file)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("spawn python worker via {}", python.display()))?;

        let stdin = child.stdin.take().ok_or_else(|| anyhow!("missing worker stdin"))?;
        let stdout = child.stdout.take().ok_or_else(|| anyhow!("missing worker stdout"))?;

        Ok(Self {
            child,
            stdin: BufWriter::with_capacity(64 * 1024, stdin),
            stdout: BufReader::with_capacity(64 * 1024, stdout),
            line_buf: String::with_capacity(8192),
        })
    }

    fn rpc<T: Serialize>(&mut self, payload: &T) -> Result<WorkerResponse> {
        serde_json::to_writer(&mut self.stdin, payload)?;
        self.stdin.write_all(b"\n")?;
        self.stdin.flush()?;

        self.line_buf.clear();
        let n = self.stdout.read_line(&mut self.line_buf)?;
        if n == 0 {
            let mut err_msg = String::new();
            if let Some(mut stderr) = self.child.stderr.take() {
                let _ = std::io::Read::read_to_string(&mut stderr, &mut err_msg);
            }
            return Err(anyhow!(
                "Python strategy worker terminated unexpectedly: {}",
                err_msg.trim()
            ));
        }
        let resp: WorkerResponse = serde_json::from_str(&self.line_buf)
            .with_context(|| format!("decode python worker response: {}", self.line_buf.trim()))?;
        if !resp.ok {
            return Err(anyhow!(
                "{}",
                resp.error
                    .unwrap_or_else(|| "Unknown Python strategy error".into())
            ));
        }
        Ok(resp)
    }

    fn apply_indicators(reg: &mut IndicatorRegistry, items: Vec<IndicatorRegistration>) {
        for item in items {
            let p = item.period.unwrap_or(14);
            match item.kind.as_str() {
                "sma" => { reg.register_sma(&item.symbol, p); }
                "ema" => { reg.register_ema(&item.symbol, p); }
                "dema" => { reg.register_dema(&item.symbol, p); }
                "tema" => { reg.register_tema(&item.symbol, p); }
                "wma" => { reg.register_wma(&item.symbol, p); }
                "rsi" => { reg.register_rsi(&item.symbol, p); }
                "stoch" => { reg.register_stoch(&item.symbol, p, item.d_period.unwrap_or(3)); }
                "willr" => { reg.register_willr(&item.symbol, p); }
                "cci" => { reg.register_cci(&item.symbol, p); }
                "roc" => { reg.register_roc(&item.symbol, p); }
                "mom" => { reg.register_mom(&item.symbol, p); }
                "bb" => { reg.register_bb(&item.symbol, p, item.k.unwrap_or(2.0)); }
                "keltner" => { reg.register_keltner(&item.symbol, p, item.k.unwrap_or(1.5)); }
                "donchian" => { reg.register_donchian(&item.symbol, p); }
                "macd" => {
                    reg.register_macd(
                        &item.symbol,
                        item.fast.unwrap_or(12),
                        item.slow.unwrap_or(26),
                        item.signal.unwrap_or(9),
                    );
                }
                "atr" => { reg.register_atr(&item.symbol, p); }
                "adx" => { reg.register_adx(&item.symbol, p); }
                "stddev" => { reg.register_stddev(&item.symbol, p); }
                "zscore" => { reg.register_zscore(&item.symbol, p); }
                "vwap" => { reg.register_vwap(&item.symbol); }
                "obv" => { reg.register_obv(&item.symbol); }
                _ => {}
            }
        }
    }

    fn apply_init_actions(
        actions: &[StrategyAction],
        consolidators: &mut ConsolidatorRegistry,
        schedules: &mut Vec<(usize, String)>,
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
        let req = json!({
            "op": "initialize",
            "parameters": ctx.parameters,
            "object_store": ctx.object_store,
        });
        let resp = self.rpc(&req)?;
        Self::apply_indicators(ctx.indicators, resp.indicators);
        Self::apply_init_actions(&resp.actions, ctx.consolidators, ctx.schedules);
        Ok(resp.actions)
    }

    fn on_bar(&mut self, bar: &Bar, view: &RuntimeContextView<'_>) -> Result<Vec<StrategyAction>> {
        let req = json!({
            "op": "on_bar",
            "ts_ns": view.ts_ns,
            "is_warming_up": view.is_warming_up,
            "bar": bar,
            "portfolio": view.portfolio,
            "indicators": view.indicators.snapshot_all(),
            "microstructure": view.microstructure.snapshot_all(),
            "last_prices": view.last_prices,
            "object_store": view.object_store,
        });
        Ok(self.rpc(&req)?.actions)
    }

    fn on_tick(
        &mut self,
        tick: &Tick,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        let req = json!({
            "op": "on_tick",
            "ts_ns": view.ts_ns,
            "is_warming_up": view.is_warming_up,
            "tick": tick,
            "portfolio": view.portfolio,
            "indicators": view.indicators.snapshot_all(),
            "microstructure": view.microstructure.snapshot_all(),
            "last_prices": view.last_prices,
            "object_store": view.object_store,
        });
        Ok(self.rpc(&req)?.actions)
    }

    fn on_orderbook(
        &mut self,
        book: &OrderBookSnapshot,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        let req = json!({
            "op": "on_orderbook",
            "ts_ns": view.ts_ns,
            "is_warming_up": view.is_warming_up,
            "orderbook": book,
            "portfolio": view.portfolio,
            "indicators": view.indicators.snapshot_all(),
            "microstructure": view.microstructure.snapshot_all(),
            "last_prices": view.last_prices,
            "object_store": view.object_store,
        });
        Ok(self.rpc(&req)?.actions)
    }

    fn on_consolidated_bar(
        &mut self,
        period_secs: i64,
        bar: &Bar,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        let req = json!({
            "op": "on_consolidated_bar",
            "ts_ns": view.ts_ns,
            "is_warming_up": view.is_warming_up,
            "period_secs": period_secs,
            "bar": bar,
            "portfolio": view.portfolio,
            "indicators": view.indicators.snapshot_all(),
            "microstructure": view.microstructure.snapshot_all(),
            "last_prices": view.last_prices,
            "object_store": view.object_store,
        });
        Ok(self.rpc(&req)?.actions)
    }

    fn on_schedule(
        &mut self,
        name: &str,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        let req = json!({
            "op": "on_schedule",
            "ts_ns": view.ts_ns,
            "is_warming_up": view.is_warming_up,
            "name": name,
            "portfolio": view.portfolio,
            "indicators": view.indicators.snapshot_all(),
            "microstructure": view.microstructure.snapshot_all(),
            "last_prices": view.last_prices,
            "object_store": view.object_store,
        });
        Ok(self.rpc(&req)?.actions)
    }

    fn on_order_event(
        &mut self,
        order: &Order,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        let req = json!({
            "op": "on_order_event",
            "ts_ns": view.ts_ns,
            "order": order,
            "portfolio": view.portfolio,
            "indicators": view.indicators.snapshot_all(),
            "microstructure": view.microstructure.snapshot_all(),
            "last_prices": view.last_prices,
            "object_store": view.object_store,
        });
        Ok(self.rpc(&req)?.actions)
    }

    fn on_end_of_algorithm(
        &mut self,
        view: &RuntimeContextView<'_>,
    ) -> Result<Vec<StrategyAction>> {
        let req = json!({
            "op": "on_end",
            "ts_ns": view.ts_ns,
            "portfolio": view.portfolio,
            "indicators": view.indicators.snapshot_all(),
            "last_prices": view.last_prices,
            "object_store": view.object_store,
        });
        Ok(self.rpc(&req)?.actions)
    }

    fn shutdown(&mut self) -> Result<()> {
        let _ = self.rpc(&json!({ "op": "shutdown" }));
        let _ = self.child.kill();
        let _ = self.child.wait();
        Ok(())
    }
}

impl Drop for PythonStrategyRuntime {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
