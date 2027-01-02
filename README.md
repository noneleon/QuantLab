# QuantLab v3.6.0

**Local-First Rust Sub-Millisecond Quantitative Research, Algorithmic Execution, Options & Arbitrage-Free Volatility Surface, Unified Cross-Margin, HFT Microstructure, Sequence ONNX ML Inference & Multi-Broker WS Execution Workstation**

[![Version](https://img.shields.io/badge/version-3.6.0-0284c7)](Cargo.toml)
[![Rust](https://img.shields.io/badge/rust-2021_edition-f97316)](Cargo.toml)
[![Python SDK](https://img.shields.io/badge/python_sdk-3.6.0-3b82f6)](python/pyproject.toml)
[![License](https://img.shields.io/badge/license-MITNC--1.0-10b981)](LICENSE)

QuantLab is a self-hosted, local-first quantitative trading platform engineered in **Rust** (`Axum` + `Tokio` + `Rayon` + Apache `Parquet` + `SQLite WAL` + `ort` ONNX Runtime) paired with a **13-page React 19 + TypeScript + CodeMirror 6 + Lightweight Charts v5 Web Workstation** (featuring the **Options Lab & Volatility Surface** page), a **headless `quantlab` CLI**, and an offline **Python `quantlab-sdk` (`QuantBook`)**.

It combines **QuantConnect LEAN (`QCAlgorithm`) developer ergonomics** with **microsecond-class native Rust execution**, **multiplexed WebSocket order entry & Dead-Man's-Switch (`DMS`), Almgren-Chriss Implementation Shortfall (`IS`) & TWAP/VWAP/POV/Iceberg execution algos with TCA**, **arbitrage-free `eSSVI` & `SABR` volatility surfaces, 2nd-order Greeks (`Vanna`/`Volga`/`Charm`/`Veta`), multi-leg `DeltaGamma`/`DeltaVega` `AutoHedger`, OCC TIMS Portfolio Margin & Crypto Unified Cross-Margin**, **online regime/drawdown Meta-Portfolio sleeve allocation, Black-Litterman & tax/borrow-aware basket optimization, `NSGA-II` Pareto optimization & AUM capacity decay frontiers**, and **binary MsgPack + `QLARW01` `mmap` Python IPC, rolling `[1, T, F]` sequence ONNX inference, and Hive-partitioned (`year=YYYY/month=MM`) Parquet data lakes**—without cloud lock-in, telemetry leakage, or per-node subscription fees.

---

## Key Capabilities (v3.6.0)

### 1. Dual Low-Latency Strategy Runtimes, Binary `mmap` IPC & Sequence ONNX Inference
- **Embedded Rhai AST Runtime (`~5–35 μs` P50/event)**: Zero-IPC in-process Rust scripting sandboxed with `max_operations` loop protection, multi-file helper module assembly, and direct zero-copy access to indicators, microstructure signals, and history buffers.
- **Persistent Python `QCAlgorithm` Worker (`~20–110 μs` P50/event)**: Negotiated length-prefixed **Binary MsgPack** (`IpcWireFormat::MsgPackBinary`) or `Ndjson` worker (`runtime/python_worker.py`) with 8-byte-aligned **`QLARW01` `mmap` columnar history export** supporting `from AlgorithmImports import QCAlgorithm` with zero required pip dependencies on bare runners.
- **In-Process Rust `[1, F]` & `[1, T, F]` Sequence ONNX Runtime (`ort 2.0`)**: Load `.onnx` models (`f32`/`f64`, multi-output heads) with `RollingFeatureWindow` ring buffers (`ctx.onnx_bind_seq` / `self.onnx_bind(..., seq_len=T)`) executing temporal TCN/LSTM/GRU/Transformer tensors natively inside the Rust event loop.

### 2. Full Backtest-to-Live Strategy Primitive Parity
- **22 Native $O(1)$ Streaming Indicators**: `SMA`, `EMA`, `DEMA`, `TEMA`, `WMA`, `RSI`, `Stochastic (%K/%D)`, `Williams %R`, `CCI`, `ROC`, `Momentum`, `MACD`, `Bollinger Bands`, `Keltner Channels`, `Donchian Channels`, `ATR`, `ADX (+DI/-DI)`, `StdDev`, `Rolling Z-Score`, calendar-session `VWAP`, `Rolling VWAP`, and `OBV`—all NaN-hardened on flat prices and zero volume.
- **Bounded Multi-Resolution `history()`**: Per-symbol ring buffers (`HistoryBuffer`, up to `20,000` bars/symbol) with on-the-fly timeframe resampling in both historical backtests and live/paper broker sessions.
- **Timezone- & DST-Aware Exchange Calendars (`chrono-tz`)**: Built-in `NYSE` (US holidays, observed rules, and `13:00 ET` early closes), `CME`, `FX 24x5`, and `Crypto 24x7` session calendars powering `DateRule` (`EveryTradingDay`, `WeekStart`, `WeekEnd`, `MonthStart`, `MonthEnd`) + `TimeRule` (`AfterMarketOpen`, `BeforeMarketClose`, `At`) scheduled callbacks and calendar-aligned `BarConsolidator` windows.
- **Multi-Asset Contracts & Dynamic Universe Selection**: Per-symbol lot size, tick size, contract multiplier, margin requirement, quote-currency FX conversion (`SymbolPropertiesRegistry`), corporate-action accounting (`Split`, `CashDividend`, `FundingRate`, `FuturesRoll`), and daily Coarse/Fine universe selection (`on_securities_changed`).

### 3. Sub-Millisecond HFT Order-Book & Microstructure Engine
- **L2 Matching & FIFO Queue Depletion**: 5-level `OrderBookL2` depth replay, configurable gateway arrival latency (`simulated_latency_us`), FIFO top-of-book queue-ahead tracking (`queue_position_model`), `Post-Only` (`GTX`) crossing rejection, maker rebates / taker fees (e.g., `-0.20 bps` maker / `+0.30 bps` taker), and `quote_two_sided` tolerance deadbands.
- **Streaming Microstructure Signals**: Stoikov Microprice & divergence (bps), L1 & 5-level Order-Book Imbalance (`OBI`), Cont-Kukanov-Stoikov Order-Flow Imbalance (`OFI` & `OFI Z-Score`), Lee-Ready Trade-Flow Imbalance (`TFI`), `VPIN` order-flow toxicity, Kyle's $\lambda$ price impact, realized volatility, and tick arrival rate (Hz).
- **Rayon Parallel Latency-Decay Sweep**: Quantifies alpha degradation across injected gateway latencies (`0 μs` to `50,000 μs`) across all CPU cores.

### 4. Multi-Broker OMS, OS Keyring Vault & Live Parquet Recorder
- **13 Execution Venues (`BrokerAdapter`)**:
  - **Local Simulation**: `LocalPaper` (in-memory Rust matching engine).
  - **Interactive Brokers**: `IbkrPaper` (`7497`/`4002`, `DU*`/`DF*` enforced) and armed `IbkrLive` (`7496`/`4001`, native async TCP wire protocol `v157..176` with zero external IB dependencies).
  - **Crypto Spot & Perpetuals**: `BinanceSpotTestnet`, `BinanceSpotLive`, `BinanceFuturesTestnet`, `BinanceFuturesLive`, `BybitTestnet`, `BybitLive` (V5), `OkxDemo`, and `OkxLive` (V5).
  - **US Equities**: `AlpacaPaper` and `AlpacaLive` (Trading v2 + Market Data v2 IEX).
- **Private User-Data WebSockets & Self-Healing Reconciliation**: Real-time private order/fill WebSocket streams (with automatic 25-minute Binance `listenKey` keepalive, deferred Spot OCO & USD-M Futures `reduceOnly` TP/SL bracket exits on parent fill, OKX `tdMode` / `attachAlgoOrds`, and live `on_order_event` strategy callbacks) backed by a 15-second authoritative REST `reconcile()` timer with canonical WS/REST fill deduplication.
- **OS Keyring Credential Vault**: API keys, secrets, and passphrases are stored in the native OS credential manager (`Windows Credential Manager`, `macOS Keychain`, `Linux Secret Service`) via `keyring`—never written in plaintext to SQLite or frontend bundles.
- **7 Market Feeds & Background Live Recorder**: `SimulatedTick` (hard-blocked on live venues), `BinanceWs`, `BinanceHftL2`, `BybitWs`, `OkxWs`, `AlpacaWs`, and `IbkrTws`, plus `LiveFeedRecorderManager` capturing live ticks and L2 snapshots directly into rotating Snappy Parquet datasets tagged `LiveRecorded`.

### 5. Institutional Optimizer, Portfolio Lab & Risk Governance
- **Overfitting-Aware Optimizer**: Rayon parallel `Grid` (with uniform strided sampling on large grids), `Random`, `LatinHypercube`, and `BayesianTpe` (Tree-structured Parzen Estimator) search; `Single`, `Rolling`, and `Anchored` Walk-Forward validation with stitched OOS equity curves; Bailey & López de Prado **Deflated Sharpe Ratio (`DSR`)**; and **Probability of Backtest Overfitting (`PBO`)**.
- **7-Solver Portfolio Lab & Executable Meta-Portfolios**: Combine backtest sleeves via `EqualWeight`, `InverseVolatility`, `Custom`, `MinVariance`, `MaxSharpe`, `MinCvar` (95% Rockafellar-Uryasev), or `Hrp` (Hierarchical Risk Parity) with Ledoit-Wolf covariance shrinkage, box-simplex weight bounds, and turnover friction modeling—then deploy the weighted ensemble as a single live/paper **Meta-Portfolio** sharing one capital, margin, and risk pool.
- **Hardware-Grade `RiskGate`, Webhook Alerting & Shadow Reconciliation**: Max order quantity/notional, position weight, drawdown circuit breaker, fat-finger guard, sliding-window order-rate (`orders/sec`, `orders/min`) & cancel-to-fill throttling (exempting risk-reducing flatten orders and automatic OCO sibling expiration), consecutive adverse arrival-slippage anomaly breaker, intraday daily-loss auto-flatten, emergency Kill Switch, outbound alerts (Slack / Discord / Telegram / PagerDuty), and 1-click **Live-vs-Backtest Shadow Reconciliation**.

---

## Workspace Architecture

```text
QuantLab/
├── crates/
│   ├── quantlab-core/      # Core event types, 22 O(1) indicators, microstructure, calendars, contracts, history
│   ├── quantlab-data/      # Snappy Parquet + CSV/JSONL catalog, SHA-256 hashing, validation, public downloaders
│   ├── quantlab-runtime/   # Embedded Rhai AST engine, stdio Python QCAlgorithm worker, in-process ONNX (ort)
│   ├── quantlab-engine/    # Backtester, L2 matcher, 13-venue BrokerAdapter OMS, RiskGate, Optimizer, Portfolio Lab
│   ├── quantlab-server/    # Axum REST + WebSocket daemon, SQLite WAL persistence, 4-layer localhost security gate
│   └── quantlab-cli/       # Headless `quantlab` CLI for datasets, projects, CI backtest gates, optimization & paper
├── python/
│   ├── quantlab/           # `quantlab-sdk` v3.6.0: QuantBook Arrow/QLARW01 mmap/Hive loader, factor IC/quantiles, Purged CV
│   └── tests/              # Python SDK unit test suite
├── runtime/
│   └── python_worker.py    # Persistent resident QCAlgorithm Python execution bridge
├── strategies/
│   ├── _templates/         # 10 contract-tested Rhai & Python starter strategies (trend, stat-arb, HFT MM, ONNX)
│   └── workspace/          # User editable multi-file strategy projects (git-ignored runtime edits)
├── web/                    # 12-page React 19 + TypeScript + CodeMirror 6 + Lightweight Charts v5 SPA
└── docs/                   # User Manual, System Architecture, and QuantConnect Parity reference
```

### Included Validated Starter Templates (`strategies/_templates/`)
| Template ID | Runtime | Style & Key Primitives Exercised |
| :--- | :--- | :--- |
| `sma_crossover_rhai` | Rhai (`μs`) | Dual SMA trend crossover on 1-minute bars |
| `sma_crossover_python` | Python `QCAlgorithm` | QuantConnect-compatible `QCAlgorithm` backed by native Rust `SMA` |
| `rsi_reversion_rhai` | Rhai (`μs`) | RSI mean reversion with ATR panic-volatility filter & ATR trailing stop |
| `bollinger_breakout_python` | Python `QCAlgorithm` | Bollinger Bands + RSI momentum breakout with dynamic position sizing |
| `pairs_stat_arb_rhai` | Rhai (`μs`) | Timestamp-synchronized OLS log-spread Z-Score stat-arb + 5m Consolidator |
| `tick_microstructure_rhai` | Rhai (`μs`) | Sub-second tick EMA + order-book imbalance momentum with `on_order_event` |
| `avellaneda_stoikov_mm_rhai` | Rhai (`μs`) | Inventory-skewed Stoikov Microprice HFT market maker + VPIN circuit breaker |
| `ofi_stat_arb_hft_python` | Python `QCAlgorithm` | Cont-Kukanov-Stoikov `OFI` + L1/L5 `OBI` passive maker harvesting rebates |
| `dynamic_universe_calendar_python` | Python `QCAlgorithm` | NYSE calendar `DateRule`/`TimeRule` rebalance + dynamic Coarse/Fine universe |
| `onnx_microstructure_alpha_rhai` | Rhai + Rust `ort` | In-process ONNX Runtime microstructure signal scoring at microsecond latency |

---

## Quick Start

### Prerequisites
- **Rust Toolchain**: `1.82+` (`cargo`, `rustfmt`, `clippy`)
- **Node.js**: `22+` (`npm`) for building the React 19 Web Workstation
- **Python** *(optional)*: `3.10+` for running Python `QCAlgorithm` strategies and `quantlab-sdk` (`pyarrow`, `numpy`, `pandas` optional for zero-copy Arrow DataFrames)

### Option A: One-Command Launch on Windows (PowerShell)
```powershell
.\start.ps1
```
Builds the frontend (if `web/dist` is absent), compiles the release Rust server, seeds sample Snappy Parquet datasets on first boot, and opens `http://127.0.0.1:8765`.

### Option B: Manual Build & Launch (Linux / macOS / Windows)
```bash
# 1. Build the Web Workstation static bundle
cd web
npm ci
npm run build
cd ..

# 2. Compile and start the local QuantLab server (binds strictly to 127.0.0.1:8765)
cargo run --release -p quantlab-server
```
Open `http://127.0.0.1:8765` in your browser. For hot-reload frontend development (`http://127.0.0.1:5173`), run `npm run dev` inside `web/` while `quantlab-server` is running; Vite's local proxy automatically reads `data/.api_token` and injects `X-QuantLab-Token`.

---

## Headless CLI (`quantlab`) & CI Regression Gates

Build or run the `quantlab` CLI binary (`crates/quantlab-cli`) for terminal research, automated cron pipelines, and CI/CD strategy quality gates:

```bash
# List seeded & imported Parquet datasets as JSON
cargo run --release -p quantlab-cli -- --json data list

# Import a local CSV or Parquet file with explicit symbol, asset class, and resolution
cargo run --release -p quantlab-cli -- data import \
  --file ./my_bars.csv --name spy-1m --symbol SPY --asset-class equity --resolution minute

# Run a headless backtest with execution overrides, HTML tearsheet export, and CI pass/fail gates
# (Exits with code 2 if Sharpe < 1.20 or Max Drawdown > 15.0%)
cargo run --release -p quantlab-cli -- --json backtest run \
  --project sma_crossover_rhai \
  --dataset synth-spy-1m \
  --initial-cash 100000 \
  --fee-bps 1.0 \
  --slippage-bps 1.5 \
  --fill-mode next_open \
  --min-sharpe 1.20 \
  --max-drawdown 15.0 \
  --html-out ./tearsheet.html

# Deploy a paper/testnet session using an OS Keyring credential profile
cargo run --release -p quantlab-cli -- paper start \
  --project avellaneda_stoikov_mm_rhai \
  --symbol BTCUSDT \
  --venue binance_spot_testnet \
  --feed binance_hft_l2 \
  --credential-profile my-binance-testnet
```

---

## Python `quantlab-sdk` (`QuantBook` Research API)

Install the local zero-dependency research SDK (with optional `pyarrow`/`pandas` extras) for Jupyter notebooks, cross-sectional alpha research, and leakage-free cross-validation:

```bash
pip install -e "./python[arrow]"
```

```python
import quantlab as ql

# 1. Zero-copy Parquet / Arrow dataset loading & headless CLI bridge
qb = ql.QuantBook(data_dir="./data")
datasets = qb.list_datasets()
table = qb.load_parquet("./data/datasets/synth-us-daily.parquet")

# 2. Alphalens-style cross-sectional factor IC, IC_IR, quantile returns & turnover tearsheet
tearsheet = ql.analyze_factor(
    factor_panel,
    price_panel,
    periods=(1, 5, 10, 20),
    quantiles=5,
)
for row in tearsheet.summary_table():
    print(row)

# 3. Leakage-free Purged K-Fold & Combinatorial Purged Cross-Validation (Lopez de Prado)
cv = ql.PurgedKFold(n_splits=5, embargo_pct=0.02)
for train_idx, test_idx in cv.split(n_samples=1000, t0=label_starts, t1=label_ends):
    pass
```

---

## Security Architecture

Because QuantLab executes user code and connects to live brokerage sockets and exchange API keys, `quantlab-server` enforces a strict **4-layer localhost defense-in-depth model**:

1. **Loopback-Only Socket Binding & Host Whitelist**: Binds exclusively to `127.0.0.1` by default and rejects non-loopback `Host` headers to defeat DNS rebinding attacks.
2. **Fetch Metadata, Origin & CSRF/CSWSH Guards**: Blocks `Sec-Fetch-Site: cross-site` requests, rejects untrusted `Origin` headers on REST and WebSocket upgrades, disallows URL query-string tokens (`?token=`), and requires `X-Requested-With: QuantLabWorkstation` on cookie-authenticated mutations.
3. **Owner-Only Per-Boot 256-Bit Capability Token**: Generates a 256-bit capability token per boot written to `data/.api_token` with `0600` POSIX permissions (or current-user SID `icacls` ACLs on Windows), verified in constant time.
4. **OS Keyring Secret Isolation, Hash-Locked CSP & SSRF Guards**: Broker API secrets live strictly in the OS Keyring (`keyring`); HTTP responses enforce `frame-ancestors 'none'`, `object-src 'none'`, and SHA-256 script-hash CSP; outbound public downloaders block private/loopback/link-local IPs; and IBKR TCP sockets default exclusively to loopback unless explicitly whitelisted via `QUANTLAB_ALLOWED_IBKR_HOSTS`.

---

## Subsystem Completeness & Future Roadmap

QuantLab `v3.6.0` completes the single-machine institutional quantitative research, multiplexed WS order entry & DMS, Almgren-Chriss `IS` execution, `eSSVI`/`SABR` arbitrage-free volatility surfaces, 2nd-order Greeks & multi-leg `AutoHedger`, OCC TIMS Portfolio Margin & Crypto Unified Cross-Margin, online regime/drawdown Meta-Portfolio allocation, Black-Litterman & tax/borrow-aware basket optimization, `NSGA-II` Pareto & AUM capacity decay frontiers, binary MsgPack/`mmap` Python IPC, `[1, T, F]` sequence ONNX inference, Hive-partitioned Parquet data lakes, and 15-venue execution stack:

| Subsystem | Maturity | Current Scope (`v3.6.0`) & Future Extensions |
| :--- | :---: | :--- |
| **Core Event Engine, Primitives & ONNX** | **100%** | 22 $O(1)$ indicators, microstructure, `history()`, `ExchangeCalendar`, `ScheduledRule`, consolidators, universe selection, in-process `ort` ONNX. |
| **Algorithmic Execution Layer & TCA** | **100%** | Shared `ExecAlgoScheduler` (`TWAP`, `VWAP` + VPIN/OFI tilt, self-volume-excluded `POV`, hybrid native/synthetic `Iceberg`), two-tier `RiskGate`, atomic kill-switch `abort_all()`, TCA Implementation Shortfall metrics & cancel UI. |
| **Options Pricing, IV, SVI & Combos** | **100%** | `OptionChain` Snappy Parquet catalog, BSM/Black-76/BAW/CRR-64, zero-NaN Halley-Brent IV, SVI smile fitting, Rust-side IPC pre-pruning, expiry/assignment engine, atomic 2-to-4-leg combos, IBKR `BAG` & Bybit/OKX options routing, 21-point SPAN stress margin & Greeks caps. |
| **Data Catalog & Live Parquet Recorder** | **100%** | Snappy Parquet/CSV/JSONL, L1/L2/OptionChain schemas, SHA-256 provenance, SSRF-guarded Binance Spot/Futures, Bybit V5, OKX V5, Yahoo `div,split`, Coinbase, Stooq, IBKR fetchers, auto 8h perp funding sync, vaulted live WS recorder. |
| **Multi-Currency Cash Book & FX Ledger** | **100%** | Backward-compatible `cash_balances` map (`cash == sum_c bal_c * fx`), `auto_fx_sweep` with spread bps, Margin FX debit borrow carry, reconcile-safe live perp funding settlement. |
| **HFT L2 Matching & Latency Lab** | **95%** | 5-level L2 replay, FIFO queue-ahead depletion, `Post-Only` (`GTX`), maker rebates, Rayon latency-decay sweep. *(Future: Level-3 order-by-order MBO PCAP replay.)* |
| **Multi-Broker OMS, Vault & Risk Gate** | **100%** | 13 venues, private user-data WS, quiet-market 25 ms drain + 15 s REST `reconcile()`, deferred Spot/Futures brackets, OS Keyring vault, full pre-trade/intraday `RiskGate` (incl. Greeks caps) & webhooks. |
| **Optimizer & 7-Solver Portfolio Lab** | **100%** | Async cancelable `OptimizationJobManager` up to 5,000 trials (10 Hz `/ws/engine`), Grid/Random/LHS/Bayesian TPE, Rolling/Anchored WFO, `DSR`/`PBO`, 7 solvers incl. `MinCVaR` & `HRP`, executable Meta-Portfolios incl. IBKR Paper & Armed Live. |
| **Web Workstation, CLI & Python SDK** | **100%** | 13-page React 19 IDE (incl. **Options Lab**, `GreeksStrip`, `AlgoOrdersPanel`, **Cross-Sectional Factor Tearsheet** & currency pills), headless `quantlab` CLI & CI gates, Python `QuantBook` + factor/Purged-CV SDK. |

---

## Testing & Verification

All checks run automatically in GitHub Actions across `ubuntu-latest` and `windows-latest` (`.github/workflows/ci.yml`):

```bash
# 1. Rust formatting, Clippy lints, and full unit + E2E integration test suite
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# 2. Python QuantBook / Factor / Purged-CV SDK unit tests
python -m unittest discover -s python/tests -v

# 3. Web Workstation TypeScript check, Vitest unit/component tests, and production bundle
cd web
npm run typecheck
npm test
npm run build
```

---

## Documentation & License

- **Interactive & Markdown Documentation**:
  - [User Manual & Strategy API Reference](docs/USER_MANUAL.md) *(also accessible in-app at `/manual`)*
  - [System Architecture](docs/ARCHITECTURE.md)
  - [QuantConnect Feature Parity Matrix](docs/QUANTCONNECT_PARITY.md)
- **License**: `SPDX-License-Identifier: LicenseRef-MITNC-1.0` (**MIT + NO CLAUDE License**). Free for personal, academic, and commercial quantitative use under MIT terms, subject to the automated system restriction in [`LICENSE`](LICENSE).
