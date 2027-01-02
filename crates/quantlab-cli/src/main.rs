use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use quantlab_core::{
    AssetClass, BarConsolidator, BarFillMode, DataProvenance, ExecutionConfig, MarketEvent,
    Resolution, StrategyLanguage,
};
use quantlab_data::DataCatalog;
use quantlab_engine::{
    render_backtest_html_report, run_backtest, run_optimization, BacktestRequest,
    OptimizationRequest,
};
use quantlab_runtime::StrategyProjectStore;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use tokio::net::TcpStream;

#[derive(Parser)]
#[command(
    name = "quantlab",
    version,
    about = "QuantLab v3.6.0 headless quantitative trading CLI"
)]
struct Cli {
    /// Repository root containing `strategies/` and `runtime/`.
    #[arg(long, env = "QUANTLAB_ROOT")]
    root: Option<PathBuf>,
    /// Data directory containing Parquet datasets and `.api_token`.
    #[arg(long, env = "QUANTLAB_DATA_DIR")]
    data_dir: Option<PathBuf>,
    /// QuantLab HTTP server URL for live paper session control.
    #[arg(
        long,
        env = "QUANTLAB_SERVER_URL",
        default_value = "http://127.0.0.1:8765"
    )]
    server_url: String,
    /// Emit machine-readable JSON output for scripts and CI gates.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Manage Parquet market datasets.
    Data {
        #[command(subcommand)]
        action: DataAction,
    },
    /// Manage strategy workspace projects.
    Project {
        #[command(subcommand)]
        action: ProjectAction,
    },
    /// Execute headless strategy backtests.
    Backtest {
        #[command(subcommand)]
        action: BacktestAction,
    },
    /// Execute parallel parameter optimization & walk-forward matrix.
    Optimize {
        #[command(subcommand)]
        action: OptimizeAction,
    },
    /// Control running paper/live execution sessions via local daemon.
    Paper {
        #[command(subcommand)]
        action: PaperAction,
    },
}

#[derive(Subcommand)]
enum DataAction {
    /// List available Parquet datasets.
    List,
    /// Import a CSV, JSONL, or Parquet dataset into the catalog.
    Import {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        name: String,
        /// Explicit ticker symbol fallback when source rows omit a `symbol` column.
        #[arg(long)]
        symbol: Option<String>,
        #[arg(long, default_value = "equity")]
        asset_class: String,
        #[arg(long, default_value = "minute")]
        resolution: String,
    },
    /// Fetch historical bars via configured public/IBKR source via daemon or local spec.
    Fetch {
        #[arg(long)]
        symbol: String,
        #[arg(long, default_value = "yahoo")]
        provider: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value = "1d")]
        interval: String,
        #[arg(long, default_value = "1y")]
        range: String,
        /// Automatically ingest splits, dividends, or perpetual 8h funding-rate schedules.
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        include_actions: bool,
    },
    /// Sync 10-year point-in-time SEC EDGAR XBRL fundamentals into an existing equity dataset.
    SyncEdgar {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        symbol: String,
        #[arg(long)]
        sector: Option<String>,
        #[arg(long, default_value_t = 10)]
        max_years: usize,
        #[arg(long)]
        user_agent: Option<String>,
    },
    /// Resample an existing bar/tick dataset into a higher bar resolution.
    Resample {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        out: String,
        #[arg(long, default_value_t = 300)]
        period_secs: i64,
    },
    /// Generate a synthetic option-chain Snappy Parquet dataset with term-structure skew/smile.
    GenerateOptions {
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "SPY")]
        underlying: String,
        #[arg(long, default_value_t = 20)]
        snapshots: usize,
        #[arg(long, default_value_t = 500.0)]
        spot: f64,
        #[arg(long, default_value_t = 0.22)]
        atm_iv: f64,
    },
    /// Stitch dated futures contract datasets into a continuous front-month Parquet dataset.
    StitchFutures {
        /// Output continuous dataset name.
        #[arg(long)]
        out: String,
        /// Output continuous ticker symbol (e.g. `ES1!`).
        #[arg(long)]
        symbol: String,
        /// Path to a JSON file containing `ContinuousFuturesRequest` (`contracts`, `roll_rule`, `adjustment`).
        #[arg(long)]
        config: PathBuf,
    },
    /// Start a background LiveFeedRecorder session via the local QuantLab server.
    Record {
        #[arg(long)]
        symbol: String,
        #[arg(long, default_value = "binance_hft_l2")]
        source: String,
        #[arg(long)]
        name: Option<String>,
    },
}

#[derive(Subcommand)]
enum ProjectAction {
    /// List strategy projects in workspace.
    List,
    /// Create a new blank or template-backed strategy project.
    Create {
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "rhai")]
        language: String,
        #[arg(long)]
        template: Option<String>,
    },
    /// Validate syntax/entry point of a strategy project.
    Validate {
        #[arg(long)]
        project: String,
    },
}

#[derive(Subcommand)]
enum BacktestAction {
    /// Run a strategy backtest headlessly with optional CI threshold gates.
    Run {
        #[arg(long)]
        project: String,
        #[arg(long)]
        dataset: String,
        /// Repeatable auxiliary dataset names merged via deterministic K-way timestamp min-heap.
        #[arg(long = "auxiliary-dataset")]
        auxiliary_datasets: Vec<String>,
        /// Repeatable `key=value` strategy parameter overrides.
        #[arg(long = "params", value_name = "KEY=VAL")]
        params: Vec<String>,
        /// Optional JSON object of parameter overrides.
        #[arg(long)]
        params_json: Option<String>,
        /// Override starting portfolio cash ($).
        #[arg(long)]
        initial_cash: Option<f64>,
        /// Override taker/default commission fee in bps.
        #[arg(long)]
        fee_bps: Option<f64>,
        /// Override market/stop slippage in bps.
        #[arg(long)]
        slippage_bps: Option<f64>,
        /// Override fill model (`next_open` or `close`).
        #[arg(long)]
        fill_mode: Option<String>,
        /// Optional path to write standalone HTML tearsheet report.
        #[arg(long)]
        html_out: Option<PathBuf>,
        /// Force out-of-core Parquet streaming replay (auto-enabled when rows > threshold).
        #[arg(long)]
        streaming: bool,
        /// CI gate: exit with code 2 if Sharpe ratio is below this threshold.
        #[arg(long)]
        min_sharpe: Option<f64>,
        /// CI gate: exit with code 2 if Max Drawdown (%) exceeds this threshold.
        #[arg(long)]
        max_drawdown: Option<f64>,
    },
    /// Evaluate strategy AUM Capacity Decay frontier ($100k -> $100M) on a stored backtest run.
    Capacity {
        /// Stored backtest run ID on the QuantLab daemon.
        #[arg(long)]
        id: String,
        #[arg(long, default_value_t = 100_000.0)]
        min_aum_usd: f64,
        #[arg(long, default_value_t = 100_000_000.0)]
        max_aum_usd: f64,
        #[arg(long, default_value_t = 13)]
        steps: usize,
        #[arg(long, default_value_t = 0.10)]
        impact_coeff: f64,
    },
}

#[derive(Subcommand)]
enum OptimizeAction {
    /// Run a Rayon parallel parameter optimization (including NSGA-II Pareto) from a TOML config file.
    Run {
        #[arg(long)]
        project: String,
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        config: PathBuf,
        /// Optional optimization method override (`grid`, `random`, `latin_hypercube`, `bayesian_tpe`, `nsga2`).
        #[arg(long)]
        method: Option<String>,
        /// Optional secondary objective for `nsga2` multi-objective Pareto optimization (e.g. `max_drawdown_pct`).
        #[arg(long)]
        secondary_objective: Option<String>,
    },
}

#[derive(Subcommand)]
enum PaperAction {
    /// Deploy a paper/live execution session on the running QuantLab server.
    Start {
        #[arg(long)]
        project: String,
        #[arg(long)]
        symbol: String,
        #[arg(long, default_value = "local_paper")]
        venue: String,
        #[arg(long, default_value = "simulated_tick")]
        feed: String,
        /// OS Keyring credential profile name for API-based broker venues.
        #[arg(long)]
        credential_profile: Option<String>,
        /// Explicitly arm live real-capital trading (required for live venues).
        #[arg(long, default_value_t = false)]
        arm_live: bool,
    },
    /// Inspect running paper/live sessions.
    Status {
        #[arg(long)]
        id: Option<String>,
    },
    /// Stop a running paper/live session.
    Stop {
        #[arg(long)]
        id: String,
    },
    /// Engage kill switch (cancel all orders and flatten positions) on a session.
    Flatten {
        #[arg(long)]
        id: String,
    },
}

fn resolve_root(opt: Option<PathBuf>) -> PathBuf {
    if let Some(p) = opt {
        return p;
    }
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    if cwd.join("strategies").exists() || cwd.join("Cargo.toml").exists() {
        return cwd;
    }
    if let Ok(exe) = std::env::current_exe() {
        for anc in exe.ancestors() {
            if anc.join("Cargo.toml").exists() {
                return anc.to_path_buf();
            }
        }
    }
    cwd
}

fn parse_asset_class(s: &str) -> AssetClass {
    match s.trim().to_ascii_lowercase().as_str() {
        "crypto" => AssetClass::Crypto,
        "futures" => AssetClass::Futures,
        "forex" | "fx" => AssetClass::Forex,
        "option" | "options" | "option_contract" => AssetClass::OptionContract,
        "custom" => AssetClass::Custom,
        _ => AssetClass::Equity,
    }
}

fn parse_language(s: &str) -> StrategyLanguage {
    if s.trim().eq_ignore_ascii_case("python") || s.trim().eq_ignore_ascii_case("py") {
        StrategyLanguage::Python
    } else {
        StrategyLanguage::Rhai
    }
}

fn parse_param_overrides(kvs: &[String], raw_json: Option<&str>) -> Result<HashMap<String, Value>> {
    let mut out = HashMap::new();
    if let Some(j) = raw_json {
        let map: HashMap<String, Value> =
            serde_json::from_str(j).context("parse --params-json as JSON object")?;
        out.extend(map);
    }
    for kv in kvs {
        let Some((k, v)) = kv.split_once('=') else {
            return Err(anyhow!("Invalid --params entry '{kv}', expected KEY=VAL"));
        };
        let parsed: Value =
            serde_json::from_str(v).unwrap_or_else(|_| Value::String(v.to_string()));
        out.insert(k.trim().to_string(), parsed);
    }
    Ok(out)
}

fn emit_output(json_mode: bool, val: &Value, human: String) {
    if json_mode {
        println!(
            "{}",
            serde_json::to_string_pretty(val).unwrap_or_else(|_| "{}".into())
        );
    } else {
        println!("{human}");
    }
}

fn read_api_token(data_dir: &Path) -> Result<String> {
    if let Ok(tok) = std::env::var("QUANTLAB_API_TOKEN") {
        if !tok.trim().is_empty() {
            return Ok(tok.trim().to_string());
        }
    }
    let tok_path = data_dir.join(".api_token");
    fs::read_to_string(&tok_path)
        .map(|s| s.trim().to_string())
        .with_context(|| {
            format!(
                "read daemon token from {} (start quantlab-server or set QUANTLAB_API_TOKEN)",
                tok_path.display()
            )
        })
}

async fn daemon_request(
    server_url: &str,
    data_dir: &Path,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> Result<Value> {
    let base = server_url.trim_end_matches('/');
    let full = format!("{base}{path}");
    let uri: hyper::Uri = full
        .parse()
        .with_context(|| format!("invalid URL {full}"))?;
    let host = uri.host().unwrap_or("127.0.0.1");
    let port = uri.port_u16().unwrap_or(8765);
    let addr = format!("{host}:{port}");
    let token = read_api_token(data_dir)?;

    let stream = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("connect to QuantLab daemon at {addr}"))?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let bytes = match body {
        Some(v) => Bytes::from(serde_json::to_vec(&v)?),
        None => Bytes::new(),
    };
    let req_path = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or(path);
    let mut builder = Request::builder()
        .method(method)
        .uri(req_path)
        .header("host", format!("{host}:{port}"))
        .header("authorization", format!("Bearer {token}"))
        .header("x-requested-with", "QuantLab-CLI");
    if !bytes.is_empty() {
        builder = builder.header("content-type", "application/json");
    }
    let req = builder.body(Full::new(bytes))?;
    let resp = sender.send_request(req).await?;
    let status = resp.status();
    let body_bytes = resp.into_body().collect().await?.to_bytes();
    let text = String::from_utf8_lossy(&body_bytes);
    if !status.is_success() {
        return Err(anyhow!(
            "Daemon returned HTTP {}: {}",
            status.as_u16(),
            text.trim()
        ));
    }
    Ok(serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text })))
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("Error: {err:#}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    let repo_root = resolve_root(cli.root);
    let data_dir = cli.data_dir.unwrap_or_else(|| repo_root.join("data"));
    let runtime_dir = repo_root.join("runtime");

    match cli.command {
        Commands::Data { action } => match action {
            DataAction::List => {
                let catalog = DataCatalog::open(&data_dir)?;
                let list = catalog.list()?;
                let human = if list.is_empty() {
                    "No datasets in catalog.".to_string()
                } else {
                    list.iter()
                        .map(|d| {
                            format!(
                                "{}  ({:?}, {:?}, {} rows, {:?})",
                                d.name, d.asset_class, d.resolution, d.row_count, d.provenance
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                };
                emit_output(cli.json, &json!(list), human);
            }
            DataAction::Import {
                file,
                name,
                symbol,
                asset_class,
                resolution,
            } => {
                let catalog = DataCatalog::open(&data_dir)?;
                let ac = parse_asset_class(&asset_class);
                let res = Resolution::parse(&resolution).unwrap_or(Resolution::Minute);
                let fname = file
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("data.csv");
                let default_sym = symbol
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_uppercase())
                    .unwrap_or_else(|| {
                        name.split(['-', '_'])
                            .next()
                            .filter(|s| !s.is_empty())
                            .unwrap_or(&name)
                            .to_uppercase()
                    });
                let (info, report) = catalog.import_file(
                    &name,
                    "Imported via quantlab-cli",
                    fname,
                    &default_sym,
                    ac,
                    res,
                    DataProvenance::RealHistorical,
                    false,
                    &file,
                )?;
                emit_output(
                    cli.json,
                    &json!({ "dataset": info, "validation": report }),
                    format!(
                        "Imported '{}' (default symbol {}, {} rows)",
                        info.name, default_sym, info.row_count
                    ),
                );
            }
            DataAction::Fetch {
                symbol,
                provider,
                name,
                interval,
                range,
                include_actions,
            } => {
                let payload = json!({
                    "provider": provider,
                    "symbol": symbol,
                    "dataset_name": name.unwrap_or_else(|| format!("{}-{}-{}", provider.to_lowercase(), symbol.to_lowercase(), interval)),
                    "interval": interval,
                    "range": range,
                    "include_actions": include_actions,
                });
                let resp = daemon_request(
                    &cli.server_url,
                    &data_dir,
                    Method::POST,
                    "/api/datasets/fetch",
                    Some(payload),
                )
                .await?;
                emit_output(cli.json, &resp, format!("Fetched dataset for {symbol}"));
            }
            DataAction::SyncEdgar {
                dataset,
                symbol,
                sector,
                max_years,
                user_agent,
            } => {
                let local_bars: Vec<(i64, f64)> = DataCatalog::open(&data_dir)
                    .and_then(|cat| cat.load_bars(dataset.trim(), None))
                    .map(|bars| {
                        let target = symbol.trim().to_ascii_uppercase();
                        let mut pairs: Vec<(i64, f64)> = bars
                            .iter()
                            .filter(|b| {
                                b.close.is_finite()
                                    && b.close > 0.0
                                    && (b.symbol.trim().eq_ignore_ascii_case(&target)
                                        || quantlab_core::parse_qualified_symbol(&b.symbol).0
                                            == target)
                            })
                            .map(|b| (b.ts_ns, b.close))
                            .collect();
                        if pairs.is_empty() {
                            pairs = bars
                                .iter()
                                .filter(|b| b.close.is_finite() && b.close > 0.0)
                                .map(|b| (b.ts_ns, b.close))
                                .collect();
                        }
                        pairs.sort_by_key(|&(ts, _)| ts);
                        pairs
                    })
                    .unwrap_or_default();
                let path = format!("/api/datasets/{}/fundamentals/sync-edgar", dataset.trim());
                let payload = json!({
                    "ticker": symbol,
                    "sector": sector,
                    "max_years": max_years,
                    "user_agent": user_agent,
                    "historical_bars": local_bars,
                });
                let resp = daemon_request(
                    &cli.server_url,
                    &data_dir,
                    Method::POST,
                    &path,
                    Some(payload),
                )
                .await?;
                emit_output(
                    cli.json,
                    &resp,
                    format!("Synced SEC EDGAR PIT fundamentals for {symbol} into {dataset}"),
                );
            }
            DataAction::Resample {
                dataset,
                out,
                period_secs,
            } => {
                let catalog = DataCatalog::open(&data_dir)?;
                let (info, events) = catalog.load_events(&dataset)?;
                let mut consolidators: HashMap<String, BarConsolidator> = HashMap::new();
                let mut bars = Vec::new();
                for ev in &events {
                    let sym = ev.symbol().to_uppercase();
                    let cons = consolidators
                        .entry(sym.clone())
                        .or_insert_with(|| BarConsolidator::new(&sym, period_secs.max(1)));
                    let emitted = match ev {
                        MarketEvent::Bar(b) => cons.update_bar(b),
                        MarketEvent::Tick(t) => cons.update_tick(t),
                        MarketEvent::OrderBook(_)
                        | MarketEvent::OptionChain(_)
                        | MarketEvent::TradingHalt { .. } => None,
                    };
                    if let Some(b) = emitted {
                        bars.push(b);
                    }
                }
                for cons in consolidators.values_mut() {
                    if let Some(b) = cons.flush() {
                        bars.push(b);
                    }
                }
                bars.sort_by_key(|b| b.ts_ns);
                let out_res = if period_secs >= 86_400 {
                    Resolution::Daily
                } else if period_secs >= 3_600 {
                    Resolution::Hour
                } else if period_secs >= 60 {
                    Resolution::Minute
                } else {
                    Resolution::Second
                };
                let saved = catalog.store_bars(
                    &out,
                    &format!("Resampled from {} ({}s)", info.name, period_secs),
                    info.asset_class,
                    out_res,
                    if info.provenance == DataProvenance::Synthetic {
                        DataProvenance::Synthetic
                    } else {
                        DataProvenance::RealHistorical
                    },
                    bars,
                )?;
                emit_output(
                    cli.json,
                    &json!(saved),
                    format!(
                        "Resampled '{}' -> '{}' ({} bars)",
                        dataset, saved.name, saved.row_count
                    ),
                );
            }
            DataAction::GenerateOptions {
                name,
                underlying,
                snapshots,
                spot,
                atm_iv,
            } => {
                let catalog = DataCatalog::open(&data_dir)?;
                let spec = quantlab_data::SyntheticOptionChainSpec {
                    underlying,
                    snapshots,
                    start_spot: spot,
                    atm_iv,
                    skew_slope: -0.35,
                    smile_curvature: 0.45,
                    dtes: vec![14, 30, 60],
                    strikes_each_side: 6,
                    risk_free_rate: 0.045,
                    dividend_yield: 0.012,
                    seed: 42,
                };
                let saved = catalog.generate_synthetic_options_dataset(&name, &spec)?;
                emit_output(
                    cli.json,
                    &json!(saved),
                    format!(
                        "Generated synthetic option chain '{}' ({} quotes, Synthetic Sim)",
                        saved.name, saved.row_count
                    ),
                );
            }
            DataAction::StitchFutures {
                out,
                symbol,
                config,
            } => {
                let raw = fs::read_to_string(&config)
                    .with_context(|| format!("read stitch config {}", config.display()))?;
                let mut req: quantlab_data::ContinuousFuturesRequest =
                    serde_json::from_str(&raw).context("parse ContinuousFuturesRequest JSON")?;
                req.output_dataset = out;
                req.continuous_symbol = symbol;
                let catalog = DataCatalog::open(&data_dir)?;
                let (info, rolls) =
                    quantlab_data::build_continuous_futures_dataset(&catalog, &req)?;
                emit_output(
                    cli.json,
                    &json!({ "dataset": info, "rolls": rolls }),
                    format!(
                        "Stitched continuous futures '{}' -> '{}' ({} bars, {} roll(s))",
                        info.symbols.join(","),
                        info.name,
                        info.row_count,
                        rolls.len()
                    ),
                );
            }
            DataAction::Record {
                symbol,
                source,
                name,
            } => {
                let resp = daemon_request(
                    &cli.server_url,
                    &data_dir,
                    Method::POST,
                    "/api/recorder/start",
                    Some(json!({
                        "symbol": symbol,
                        "source": source,
                        "dataset_prefix": name.unwrap_or_else(|| symbol.to_lowercase()),
                    })),
                )
                .await?;
                emit_output(cli.json, &resp, format!("Started recorder for {symbol}"));
            }
        },
        Commands::Project { action } => {
            let store = StrategyProjectStore::open(&repo_root)?;
            match action {
                ProjectAction::List => {
                    let list = store.list_projects()?;
                    let human = list
                        .iter()
                        .map(|p| {
                            format!(
                                "{}  [{}]  {:?}  entry={}",
                                p.id, p.manifest.name, p.manifest.language, p.manifest.entry_file
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    emit_output(cli.json, &json!(list), human);
                }
                ProjectAction::Create {
                    name,
                    language,
                    template,
                } => {
                    let lang = parse_language(&language);
                    let proj = store.create_project(
                        &name,
                        "Created via quantlab-cli",
                        lang,
                        template.as_deref(),
                    )?;
                    emit_output(
                        cli.json,
                        &json!(proj),
                        format!("Created project '{}' ({})", proj.manifest.name, proj.id),
                    );
                }
                ProjectAction::Validate { project } => {
                    let out = store.validate_project(&project)?;
                    emit_output(
                        cli.json,
                        &json!(out),
                        format!("Project '{project}' valid={}", out.ok),
                    );
                    if !out.ok {
                        std::process::exit(2);
                    }
                }
            }
        }
        Commands::Backtest { action } => match action {
            BacktestAction::Run {
                project,
                dataset,
                auxiliary_datasets,
                params,
                params_json,
                initial_cash,
                fee_bps,
                slippage_bps,
                fill_mode,
                html_out,
                streaming,
                min_sharpe,
                max_drawdown,
            } => {
                let store = StrategyProjectStore::open(&repo_root)?;
                let proj = store.get_project(&project)?;
                let proj_dir = store.project_dir(&project)?;
                let catalog = DataCatalog::open(&data_dir)?;
                let parameters = parse_param_overrides(&params, params_json.as_deref())?;
                let mut execution = ExecutionConfig::default();
                if let Some(cash) = initial_cash {
                    execution.initial_cash = cash.max(1.0);
                }
                if let Some(fee) = fee_bps {
                    execution.fee_bps = fee;
                }
                if let Some(slip) = slippage_bps {
                    execution.slippage_bps = slip.max(0.0);
                }
                if let Some(fm) = fill_mode {
                    execution.bar_fill_mode = match fm.trim().to_ascii_lowercase().as_str() {
                        "same_bar_close" | "samebarclose" | "close" => BarFillMode::SameBarClose,
                        "next_bar_open" | "nextbaropen" | "next_open" | "open" => {
                            BarFillMode::NextBarOpen
                        }
                        other => {
                            return Err(anyhow!(
                                "Unsupported --fill-mode '{other}' (expected next_open or close)"
                            ));
                        }
                    };
                }
                let (primary_name, primary_alias) = quantlab_data::parse_dataset_spec(&dataset);
                let primary_meta = catalog.get(primary_name)?;
                let mut aux_specs: Vec<(String, Option<String>)> =
                    Vec::with_capacity(auxiliary_datasets.len());
                let mut aux_metas = Vec::with_capacity(auxiliary_datasets.len());
                let mut total_rows = primary_meta.row_count;
                for aux in &auxiliary_datasets {
                    let (aux_name, alias_opt) = quantlab_data::parse_dataset_spec(aux);
                    let m = catalog.get(aux_name)?;
                    total_rows = total_rows.saturating_add(m.row_count);
                    let m = if let Some(alias) = alias_opt {
                        quantlab_data::qualify_dataset_meta(m, alias)
                    } else {
                        m
                    };
                    aux_specs.push((aux_name.to_string(), alias_opt.map(|s| s.to_string())));
                    aux_metas.push(m);
                }
                let use_streaming = streaming || total_rows > execution.streaming_threshold_rows;
                let mut object_store = HashMap::new();
                let rec = if use_streaming {
                    let (p_info, p_stream) = catalog.open_event_stream(primary_name)?;
                    let p_info = if let Some(alias) = primary_alias {
                        quantlab_data::qualify_dataset_meta(p_info, alias)
                    } else {
                        p_info
                    };
                    let info = if aux_specs.is_empty() {
                        p_info
                    } else {
                        quantlab_data::merge_dataset_metadata(&p_info, &aux_metas)
                    };
                    let req = BacktestRequest {
                        run_id: None,
                        project_id: proj.id.clone(),
                        dataset: info.name.clone(),
                        auxiliary_datasets: auxiliary_datasets.clone(),
                        parameters,
                        execution,
                        risk: None,
                        benchmark_symbol: None,
                    };
                    if aux_specs.is_empty() {
                        if let Some(alias) = primary_alias {
                            let aliased = quantlab_data::KWayStreamingEventIter::new_with_aliases(
                                vec![p_stream],
                                vec![Some(alias.to_string())],
                            );
                            quantlab_engine::run_backtest_stream(
                                None,
                                &proj,
                                &proj_dir,
                                &runtime_dir,
                                &info,
                                aliased,
                                Some(total_rows),
                                &req,
                                &mut object_store,
                                None,
                            )?
                        } else {
                            quantlab_engine::run_backtest_stream(
                                None,
                                &proj,
                                &proj_dir,
                                &runtime_dir,
                                &info,
                                p_stream,
                                Some(total_rows),
                                &req,
                                &mut object_store,
                                None,
                            )?
                        }
                    } else {
                        let mut streams = Vec::with_capacity(aux_specs.len() + 1);
                        let mut aliases = Vec::with_capacity(aux_specs.len() + 1);
                        streams.push(p_stream);
                        aliases.push(primary_alias.map(str::to_string));
                        for (aux_name, alias_opt) in &aux_specs {
                            let (_, s) = catalog.open_event_stream(aux_name)?;
                            streams.push(s);
                            aliases.push(alias_opt.clone());
                        }
                        let merged = quantlab_data::KWayStreamingEventIter::new_with_aliases(
                            streams, aliases,
                        );
                        quantlab_engine::run_backtest_stream(
                            None,
                            &proj,
                            &proj_dir,
                            &runtime_dir,
                            &info,
                            merged,
                            Some(total_rows),
                            &req,
                            &mut object_store,
                            None,
                        )?
                    }
                } else {
                    let (primary_info, primary_events) = catalog.load_events(primary_name)?;
                    let (primary_info, primary_events) = if let Some(alias) = primary_alias {
                        quantlab_data::qualify_dataset_events_and_meta(
                            primary_info,
                            primary_events,
                            alias,
                        )
                    } else {
                        (primary_info, primary_events)
                    };
                    let (info, events) = if aux_specs.is_empty() {
                        (primary_info, primary_events)
                    } else {
                        let mut aux_infos = Vec::with_capacity(aux_specs.len());
                        let mut streams = Vec::with_capacity(aux_specs.len() + 1);
                        streams.push(primary_events);
                        for (aux_name, alias_opt) in &aux_specs {
                            let (a_info, a_events) = catalog.load_events(aux_name)?;
                            let (a_info, a_events) = if let Some(alias) = alias_opt {
                                quantlab_data::qualify_dataset_events_and_meta(
                                    a_info, a_events, alias,
                                )
                            } else {
                                (a_info, a_events)
                            };
                            aux_infos.push(a_info);
                            streams.push(a_events);
                        }
                        (
                            quantlab_data::merge_dataset_metadata(&primary_info, &aux_infos),
                            quantlab_data::merge_event_streams_kway(streams),
                        )
                    };
                    let req = BacktestRequest {
                        run_id: None,
                        project_id: proj.id.clone(),
                        dataset: info.name.clone(),
                        auxiliary_datasets,
                        parameters,
                        execution,
                        risk: None,
                        benchmark_symbol: None,
                    };
                    run_backtest(
                        None,
                        &proj,
                        &proj_dir,
                        &runtime_dir,
                        &info,
                        &events,
                        &req,
                        &mut object_store,
                        None,
                    )?
                };
                if let Some(out_path) = html_out {
                    let html = render_backtest_html_report(&rec);
                    fs::write(&out_path, html)
                        .with_context(|| format!("write HTML report {}", out_path.display()))?;
                }
                let gate_failed = min_sharpe
                    .map(|m| rec.metrics.sharpe_ratio < m)
                    .unwrap_or(false)
                    || max_drawdown
                        .map(|m| rec.metrics.max_drawdown_pct > m)
                        .unwrap_or(false);
                emit_output(
                    cli.json,
                    &json!({
                        "id": rec.id,
                        "project_id": rec.project_id,
                        "dataset": rec.dataset_name,
                        "metrics": rec.metrics,
                        "latency": rec.latency,
                        "gate_failed": gate_failed,
                    }),
                    format!(
                        "Backtest {} | Return: {:+.2}% | Sharpe: {:.2} | MaxDD: -{:.2}% | Trades: {} | P50: {:.1}us",
                        rec.project_name,
                        rec.metrics.total_return_pct,
                        rec.metrics.sharpe_ratio,
                        rec.metrics.max_drawdown_pct,
                        rec.metrics.total_trades,
                        rec.latency.p50_us
                    ),
                );
                if gate_failed {
                    eprintln!("CI gate breached (min_sharpe={min_sharpe:?}, max_drawdown={max_drawdown:?})");
                    std::process::exit(2);
                }
            }
            BacktestAction::Capacity {
                id,
                min_aum_usd,
                max_aum_usd,
                steps,
                impact_coeff,
            } => {
                let path = format!("/api/backtests/{id}/capacity-curve");
                let resp = daemon_request(
                    &cli.server_url,
                    &data_dir,
                    Method::POST,
                    &path,
                    Some(json!({
                        "min_aum_usd": min_aum_usd,
                        "max_aum_usd": max_aum_usd,
                        "steps": steps,
                        "impact_coeff": impact_coeff,
                    })),
                )
                .await?;
                let hl = resp["capacity_half_life_aum_usd"]
                    .as_f64()
                    .map(|v| format!("${v:.0}"))
                    .unwrap_or_else(|| "unbounded".into());
                let be = resp["breakeven_aum_usd"]
                    .as_f64()
                    .map(|v| format!("${v:.0}"))
                    .unwrap_or_else(|| "unbounded".into());
                emit_output(
                    cli.json,
                    &resp,
                    format!(
                        "Capacity Frontier {id} | Base Sharpe: {:.2} | Half-Life AUM: {hl} | Breakeven AUM: {be}",
                        resp["base_sharpe_ratio"].as_f64().unwrap_or(0.0)
                    ),
                );
            }
        },
        Commands::Optimize { action } => match action {
            OptimizeAction::Run {
                project,
                dataset,
                config,
                method,
                secondary_objective,
            } => {
                let raw = fs::read_to_string(&config)
                    .with_context(|| format!("read optimize config {}", config.display()))?;
                let mut req: OptimizationRequest =
                    toml::from_str(&raw).context("parse optimize TOML config")?;
                req.project_id = project.clone();
                req.dataset = dataset.clone();
                if let Some(m) = method {
                    req.method = serde_json::from_value(json!(m.trim().to_lowercase()))
                        .with_context(|| format!("invalid --method '{m}'"))?;
                }
                if let Some(sec) = secondary_objective {
                    let trimmed = sec.trim().to_string();
                    if !trimmed.is_empty() {
                        req.secondary_objective = Some(trimmed);
                    }
                }
                let store = StrategyProjectStore::open(&repo_root)?;
                let proj = store.get_project(&project)?;
                let proj_dir = store.project_dir(&project)?;
                let catalog = DataCatalog::open(&data_dir)?;
                let (info, events) = catalog.load_events(&dataset)?;
                let res = run_optimization(&proj, &proj_dir, &runtime_dir, &info, &events, &req)?;
                emit_output(
                    cli.json,
                    &json!(res),
                    format!(
                        "Optimized {} ({:?}, {} trials, Pareto={}, DSR={:.1}%) in {:.1}ms",
                        res.project_name,
                        res.method,
                        res.trial_count,
                        res.pareto_frontier.len(),
                        res.deflated_sharpe_ratio * 100.0,
                        res.elapsed_ms
                    ),
                );
            }
        },
        Commands::Paper { action } => match action {
            PaperAction::Start {
                project,
                symbol,
                venue,
                feed,
                credential_profile,
                arm_live,
            } => {
                let mut body = json!({
                    "project_id": project,
                    "symbol": symbol,
                    "execution_venue": venue,
                    "feed_source": feed,
                    "arm_live_trading": arm_live,
                });
                if let Some(prof) = credential_profile {
                    body["credential_profile"] = json!(prof);
                }
                let resp = daemon_request(
                    &cli.server_url,
                    &data_dir,
                    Method::POST,
                    "/api/paper",
                    Some(body),
                )
                .await?;
                emit_output(
                    cli.json,
                    &resp,
                    format!("Started paper session: {}", resp["id"]),
                );
            }
            PaperAction::Status { id } => {
                let path = match id {
                    Some(sid) => format!("/api/paper/{sid}"),
                    None => "/api/paper".to_string(),
                };
                let resp =
                    daemon_request(&cli.server_url, &data_dir, Method::GET, &path, None).await?;
                emit_output(cli.json, &resp, serde_json::to_string_pretty(&resp)?);
            }
            PaperAction::Stop { id } => {
                let resp = daemon_request(
                    &cli.server_url,
                    &data_dir,
                    Method::POST,
                    &format!("/api/paper/{id}/stop"),
                    None,
                )
                .await?;
                emit_output(cli.json, &resp, format!("Stopped session {id}"));
            }
            PaperAction::Flatten { id } => {
                let resp = daemon_request(
                    &cli.server_url,
                    &data_dir,
                    Method::POST,
                    &format!("/api/paper/{id}/kill-switch"),
                    Some(json!({ "active": true })),
                )
                .await?;
                emit_output(
                    cli.json,
                    &resp,
                    format!("Activated kill switch / flatten on session {id}"),
                );
            }
        },
    }
    Ok(())
}
