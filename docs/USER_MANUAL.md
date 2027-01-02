# QuantLab v3.6.0 User Manual & Developer Guide

**QuantLab v3.6.0** is a 100% self-hosted, local-first quantitative research, algorithmic execution, options/derivatives pricing & arbitrage-free `eSSVI`/`SABR` volatility surface analytics, OCC TIMS Portfolio Margin & Crypto Unified Cross-Margin, cross-sectional factor research, Black-Litterman & `NSGA-II` optimization, online regime/drawdown Meta-Portfolio allocation, binary MsgPack/`mmap` Python IPC, `[1, T, F]` sequence ONNX inference, Hive-partitioned Parquet lake, and live multi-broker WebSocket execution workstation. It delivers QuantConnect-inspired workflows powered by a **native Rust sub-millisecond engine** (`quantlab-server`) and a full **Light & Dark Mode Web Workstation**.

---

## Table of Contents

1. [Quick Start & System Requirements](#1-quick-start--system-requirements)
2. [Architecture Overview](#2-architecture-overview)
3. [Web Workstation Navigation, Light/Dark Modes & Shortcuts](#3-web-workstation-navigation-lightdark-modes--shortcuts)
4. [Dynamic Strategy IDE & Project Manifest (`strategy.toml`)](#4-dynamic-strategy-ide--project-manifest-strategytoml)
5. [Rhai Microsecond Scripting API Reference](#5-rhai-microsecond-scripting-api-reference)
6. [Python `QCAlgorithm` API Reference](#6-python-qcalgorithm-api-reference)
7. [21 Native Rust Streaming Indicators & `BarConsolidator`](#7-21-native-rust-streaming-indicators--barconsolidator)
8. [Order Management System (OMS) & Brokerage Models](#8-order-management-system-oms--brokerage-models)
9. [Multi-Market Data Center & Parquet Timeframe Resampler](#9-multi-market-data-center--parquet-timeframe-resampler)
10. [QuantBook Exploratory Research Lab](#10-quantbook-exploratory-research-lab)
11. [Institutional Tearsheets, Monte Carlo & Standalone HTML Reports](#11-institutional-tearsheets-monte-carlo--standalone-html-reports)
12. [Rayon Parallel Optimizer & Multi-Strategy Portfolio Lab](#12-rayon-parallel-optimizer--multi-strategy-portfolio-lab)
13. [Live Millisecond Paper Trading, Pre-Trade Risk Gate & Kill Switch](#13-live-millisecond-paper-trading-pre-trade-risk-gate--kill-switch)
14. [Persistent Object Store](#14-persistent-object-store)
15. [Troubleshooting & Best Practices](#15-troubleshooting--best-practices)

---

## 1. Quick Start & System Requirements

### Prerequisites
- **Rust Toolchain**: `rustc` / `cargo` (`x86_64-pc-windows-msvc` on Windows, or standard Linux/macOS target)
- **Node.js**: v20+ and `npm` (for building `web/dist`)
- **Python 3.10+ (Optional)**: Required only if executing Python `QCAlgorithm` strategies (`.venv\Scripts\python.exe` is auto-detected; Rhai strategies run 100% embedded in Rust with zero external dependencies)

### One-Command Launch (Windows PowerShell)
```powershell
.\start.ps1
```
`start.ps1` automatically:
1. Rebuilds `web/dist` whenever any file in `web/src` is newer than `web/dist/index.html`.
2. Compiles `quantlab-server` in `--release` profile (activating Visual Studio `vcvars64.bat` automatically if present).
3. Starts the unified HTTP + WebSocket workstation at **`http://127.0.0.1:8765`**.

Custom options:
```powershell
.\start.ps1 -Port 9000   # Bind to custom port
.\start.ps1 -Debug       # Fast debug build for engine development
```

---

## 2. Architecture Overview

| Crate / Directory | Role | Performance / Storage |
| :--- | :--- | :--- |
| `crates/quantlab-core` | Core domain types, 21 $O(1)$ streaming technical indicators, `BarConsolidator`, and nanosecond HDR latency percentile tracker | Nanosecond timestamp precision |
| `crates/quantlab-data` | CSV & Snappy Apache Parquet columnar storage, SHA-256 content hashing, monotonic/OHLC schema validator, and synthetic GBM/Tick benchmark generator | `data/datasets/*.parquet` + `data/catalog.sqlite` |
| `crates/quantlab-runtime` | Zero-hardcoded disk `StrategyProjectStore`, embedded Rhai AST script engine, and persistent Python `QCAlgorithm` worker over stdio NDJSON (`runtime/python_worker.py`) | P50 ~5 μs (Rhai) / ~35 μs (Python) |
| `crates/quantlab-engine` | Event-driven backtest engine, simulated L1/L2 matching engine, centralized pre-trade `RiskGate`, Rayon parallel optimizer, `QuantBook` analyzer, 1,000x Bootstrap Monte Carlo, Portfolio Lab, and standalone HTML report renderer | 100,000+ events/sec |
| `crates/quantlab-server` | Axum HTTP REST + WebSocket server (`/ws/engine`, `/ws/paper/{id}`), SQLite backtest/object-store persistence, and SPA `HTTP 200` static host | `data/quantlab.sqlite` |
| `web/` | React 19 + TypeScript + Vite + CodeMirror 6 + TradingView Lightweight Charts institutional UI | `web/dist` |

---

## 3. Web Workstation Navigation, Light/Dark Modes & Shortcuts

### Pages & Routes
- **`/dashboard` (Overview)**: Platform telemetry, QuantConnect parity matrix, strategy library quick launch, and recent backtest archive.
- **`/` (Strategy IDE)**: Resizable 3-pane development workspace (Project/File/Parameter Explorer, CodeMirror 6 Editor, and 8-tab Tearsheet Results Dock).
- **`/research` (QuantBook Lab)**: Pure Rust multi-asset statistics, Pearson correlation matrix, return distributions, 21-indicator custom overlays, and **Promote Setup to Strategy IDE**.
- **`/data` (Data Center)**: Local CSV/Parquet importer, keyless historical fetcher (Binance Vision, Yahoo Finance, Coinbase Exchange), Rust Parquet Timeframe Resampler, and HFT synthetic generator.
- **`/backtests` (Backtests & Reports)**: Full tearsheet archive, Normalized (`%`) vs Calendar (`$`) multi-run comparison, 1,000x Monte Carlo, JSON export, and standalone HTML Tearsheet reports.
- **`/optimizer` (Optimizer)**: Auto-detected parameter grids, Rayon multi-core Grid/Random sweeps, 2D objective heatmaps, and Walk-Forward In-Sample / Out-of-Sample validation.
- **`/portfolio` (Portfolio Lab)**: Multi-strategy combiner supporting Inverse-Volatility (Risk-Parity), Equal-Weight, and Custom allocations.
- **`/paper` (Live Paper & Risk)**: Real-time millisecond simulation or live Binance Vision WebSocket feed, dual-axis streaming Price/Equity chart, 5-level L2 OrderBook, manual Trailing/Bracket OCO ticket, 1-click position `Flatten`, and emergency `KILL SWITCH`.
- **`/object-store` (Object Store)**: Persistent key-value storage shared across strategy runs.
- **`/settings` (Engine & Settings)**: Runtime status, pluggable adapter descriptors, and global default Pre-Trade Risk Gate thresholds.
- **`/manual` (User Manual)**: Interactive searchable in-app documentation with 1-click copyable code examples.

### Light & Dark Color Themes
- Toggle between **Light Mode** and **Dark Mode** at any time using:
  1. The segmented **`[ Light | Dark ]`** pill in the top header bar,
  2. The theme toggle button at the bottom of the left navigation rail, or
  3. **`Ctrl+K`** → *Toggle Light / Dark Color Theme*.
- Theme state is persisted in `localStorage` (`quantlab-theme`), applied before first paint (zero FOUC), and dynamically updates all panels, TradingView charts, CodeMirror 6 syntax highlighting, heatmaps, and standalone exported HTML reports.

### Keyboard Shortcuts
| Shortcut | Action |
| :--- | :--- |
| `Ctrl + K` / `Cmd + K` | Open Global Command Palette (jump to any page, strategy, dataset, or toggle theme) |
| `Ctrl + S` / `Cmd + S` | Save all modified strategy files in Strategy IDE |
| `F5` or `Ctrl + Enter` | Validate syntax and execute backtest in Strategy IDE |
| `Esc` | Close active modal or Command Palette |

---

## 4. Dynamic Strategy IDE & Project Manifest (`strategy.toml`)

All strategies live on disk under `strategies/workspace/<project_id>/` (seeded initially from `strategies/_templates/`). No strategy logic is compiled into the Rust binary.

### `strategy.toml` Schema
```toml
name = "Bollinger Breakout (Python QCAlgorithm)"
description = "Upper band momentum breakout with middle band exit"
language = "python" # "rhai" or "python"
entry_file = "main.py"
default_dataset = "synth-us-daily"
tags = ["breakout", "python"]

[parameters]
symbol = "AAPL"
bb_period = 20
bb_std = 2.0
rsi_period = 14
allocation = 0.95
```

### Key IDE Capabilities
- **Inline Diagnostic Highlighting**: Syntax or indentation errors highlight the offending line directly inside CodeMirror 6 (`.cm-error-line`). Click the bottom diagnostic bar to jump the cursor directly to that file and line.
- **Starter Template Reset**: If you modify one of the built-in starter projects, click **`Reset`** in the Strategy Explorer to restore it cleanly from `strategies/_templates/`.
- **Execution Configuration Drawer**: Click the `$100k · 2bps` button in the IDE toolbar to configure:
  - **Brokerage Preset**: `Custom`, `Interactive Brokers (IBKR)`, `Binance Spot`, `Binance Futures`, or `Zero Commission`
  - **Account Type**: `Margin` (shorting & leverage permitted) or `Cash` (long-only, $1.0\times$ max leverage enforced)
  - **Warmup (Bars)**: Number of leading events where indicators update normally while order placement is suppressed
  - **Start Date / End Date / Max Events**: Slice a specific historical window or cap event count for rapid iteration

---

## 5. Rhai Microsecond Scripting API Reference

Rhai strategies execute directly inside the Rust thread with ~5 μs P50 per-event latency.

### Lifecycle Callbacks
```rust
fn initialize(ctx) { /* Register parameters, indicators, consolidators, schedules */ }
fn on_bar(ctx, bar) { /* Called on each OHLCV bar */ }
fn on_tick(ctx, tick) { /* Called on each L1 trade/quote tick */ }
fn on_consolidated_bar(ctx, period_secs, bar) { /* Called when a BarConsolidator bucket completes */ }
fn on_schedule(ctx, name) { /* Called every N events via ctx.schedule_every(N, name) */ }
fn on_order_event(ctx, order) { /* Called on fills / status updates */ }
fn on_end_of_algorithm(ctx) { /* Final summary hook at end of backtest */ }
```

### Core `ctx` Methods
- **Parameters & Persistent Script State**:
  - `ctx.param_str(key, default)`, `ctx.param_int(key, default)`, `ctx.param_float(key, default)`
  - `ctx.state_set(key, val)`, `ctx.state_str(key)`, `ctx.state_int(key, default)`, `ctx.state_float(key, default)`
- **Portfolio & Market Queries**:
  - `ctx.cash()`, `ctx.equity()`, `ctx.position_qty(sym)`, `ctx.position_avg_cost(sym)`, `ctx.is_invested(sym)`, `ctx.price(sym)`, `ctx.is_warming_up()`
- **Indicators & Multi-Timeframe**:
  - `let handle = ctx.ema(sym, 20);` → `ctx.ind_ready(handle)`, `ctx.ind_value(handle)`, `ctx.ind_aux(handle, "upper")`
  - `ctx.consolidate(sym, 300)` (aggregates 5-minute bars), `ctx.schedule_every(60, "rebalance_check")`
- **Orders, Plotting, Logging & Object Store**:
  - `ctx.set_holdings(sym, weight)`, `ctx.rebalance(weights_map)`, `ctx.liquidate(sym)`, `ctx.liquidate_all()`
  - `ctx.market_order(sym, qty)`, `ctx.limit_order(sym, qty, limit_px)`, `ctx.stop_order(sym, qty, stop_px)`
  - `ctx.trailing_stop(sym, qty, trail_pct)`, `ctx.bracket_order(sym, qty, tp_px, sl_px)`, `ctx.cancel_all(sym)`
  - `ctx.plot(chart, series, val)`, `ctx.log(msg)`, `ctx.warn(msg)`, `ctx.store_get(key)`, `ctx.store_set(key, val)`

---

## 6. Python `QCAlgorithm` API Reference

Python strategies subclass `QCAlgorithm` (`from AlgorithmImports import QCAlgorithm` or `from quantlab import QCAlgorithm`).

### Core `self` Methods
- **Lifecycle**: `initialize(self)`, `on_data(self, data)`, `on_consolidated_bar(self, period_secs, bar)`, `on_schedule(self, name)`, `on_order_event(self, order)`, `on_end_of_algorithm(self)`
- **Parameters**: `self.get_parameter("fast", 10)`
- **Indicators**: `ind = self.sma(sym, 20)` / `self.ema` / `self.dema` / `self.tema` / `self.wma` / `self.rsi` / `self.stoch` / `self.willr` / `self.cci` / `self.roc` / `self.mom` / `self.bb` / `self.keltner` / `self.donchian` / `self.macd` / `self.atr` / `self.adx` / `self.stddev` / `self.zscore` / `self.vwap` / `self.obv`
  - Properties: `ind.is_ready`, `ind.value` (or `ind.current.value`), `ind.upper_band.value`, `ind.middle_band.value`, `ind.lower_band.value`, `ind.signal.value`, `ind.histogram.value`, `ind.plus_di.value`, `ind.minus_di.value`
- **Orders**:
  - `self.set_holdings(sym, weight, tag="")`
  - `self.rebalance_portfolio({"SPY": 0.5, "QQQ": 0.45}, tag="")`
  - `self.market_order(sym, qty)`, `self.limit_order(sym, qty, limit_price)`, `self.stop_order(sym, qty, stop_price)`
  - `self.trailing_stop_order(sym, qty, trailing_pct)`
  - `self.bracket_order(sym, qty, take_profit, stop_loss)`
  - `self.liquidate(symbol=None)`
- **Telemetry & Storage**:
  - `self.plot(chart, series, value)`, `self.log(msg)`, `self.debug(msg)`, `self.object_store.read(key)`, `self.object_store.save(key, value)`

---

## 7. 21 Native Rust Streaming Indicators & `BarConsolidator`

| Code | Indicator | Overlay | Auxiliary Fields (`ind_aux` / Python properties) |
| :--- | :--- | :---: | :--- |
| `sma` | Simple Moving Average | Yes | — |
| `ema` | Exponential Moving Average | Yes | — |
| `dema` | Double Exponential Moving Average | Yes | — |
| `tema` | Triple Exponential Moving Average | Yes | — |
| `wma` | Weighted Moving Average | Yes | — |
| `bb` | Bollinger Bands (`period, std_k`) | Yes | `upper`, `middle`, `lower`, `std`, `percent_b` |
| `keltner` | Keltner Channels (`period, mult`) | Yes | `upper`, `middle`, `lower` |
| `donchian` | Donchian Channels (`period`) | Yes | `upper`, `middle`, `lower` |
| `vwap` | Volume-Weighted Average Price | Yes | — |
| `rsi` | Wilder Relative Strength Index | No | — |
| `stoch` | Stochastic Oscillator (`k_p, d_p`) | No | `k`, `d` |
| `willr` | Williams %R | No | — |
| `cci` | Commodity Channel Index | No | — |
| `roc` | Rate of Change (%) | No | — |
| `mom` | Price Momentum | No | — |
| `macd` | MACD (`12, 26, 9`) | No | `macd`, `signal`, `histogram` |
| `atr` | Average True Range | No | — |
| `adx` | Average Directional Index | No | `adx`, `plus_di`, `minus_di` |
| `stddev` | Rolling Standard Deviation | No | — |
| `zscore` | Rolling Statistical Z-Score | No | — |
| `obv` | On-Balance Volume | No | — |

---

## 8. Order Management System (OMS) & Brokerage Models

- **Simulated Matching Realism**:
  - Market orders fill against best bid/ask (when L1/L2 quotes exist) or reference price $\pm$ configurable spread (`spread_bps`) and market-impact slippage (`slippage_bps`).
  - Resting `Limit`, `Stop`, `StopLimit`, and `TrailingStop` orders are evaluated at the top of every market event before strategy signal generation.
  - **OCO (One-Cancels-the-Other) Bracket Groups**: When `bracket_order` fills its entry leg, two OCO-linked resting child orders (Take-Profit Limit + Stop-Loss) are registered; the instant either exit fills, its sibling is cancelled atomically.
- **Brokerage Presets**:
  - `Interactive Brokers`: `1.2 bps` fee (`$1.00` min fee), `1.0 bps` slippage, up to `4x` margin leverage (`1x` in Cash mode).
  - `Binance Spot`: `7.5 bps` fee, long-only Cash mode (`1x`).
  - `Binance Futures`: `4.0 bps` fee, long/short enabled, up to `10x` leverage.
  - `Zero Commission`: `0 bps` commission with realistic spread/slippage modeling.

---

## 9. Multi-Market Data Center & Parquet Timeframe Resampler

1. **Local CSV / Parquet Upload (`/data`)**:
   - Accepts OHLCV bar CSVs (`timestamp,symbol,open,high,low,close,volume`) or L1 tick CSVs (`timestamp,symbol,price,size,bid,ask`), validates monotonic ordering and non-negative prices, and writes Snappy-compressed `.parquet` files with SHA-256 content hashes.
2. **Keyless Public Historical Fetcher (`/data`)**:
   - **Binance Vision**: Global unrestricted crypto klines (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, etc.) across `1m / 5m / 15m / 1h / 4h / 1d`.
   - **Yahoo Finance**: US Equities & ETFs (`SPY`, `QQQ`, `AAPL`, `NVDA`, etc.) across `1m / 5m / 15m / 1h / 1d`.
   - **Coinbase Exchange**: Spot USD pairs (`BTC-USD`, `ETH-USD`, etc.).
3. **Native Rust Parquet Timeframe Resampler**:
   - Select any dataset in `/data`, choose `Resample → 1m / 5m / 15m / 1h / 4h / 1d`, and click **`Build Parquet`**. Rust `BarConsolidator` aggregates all symbols into a new Parquet dataset while preserving the source dataset's exact provenance (`Real Historical` vs `Synthetic Sim`).

---

## 10. QuantBook Exploratory Research Lab

Navigate to `/research` to run interactive multi-asset quantitative analysis without spinning up external Jupyter servers:
- **Multi-Symbol Statistical Summary**: Sample count, period return, annualized volatility, Sharpe estimate, max drawdown, skewness, excess kurtosis, 95% historical VaR, and lag-1 return autocorrelation.
- **Custom 21-Indicator Builder**: Overlay moving averages and volatility channels directly onto the candlestick chart or add oscillator sub-panes with custom lookback periods.
- **Promote Setup to Strategy IDE**: Click **`Promote Setup to Strategy IDE`** to auto-generate a ready-to-run dynamic strategy project wired with your exact dataset, primary symbol, and selected indicators.

---

## 11. Institutional Tearsheets, Monte Carlo & Standalone HTML Reports

- **Core Metrics**: Total Return, CAGR (annualization guarded for $<30$-day intraday windows), Sharpe, Sortino, Calmar, Annualized Volatility, **Alpha, Beta, Information Ratio**, **95% VaR & CVaR (Expected Shortfall)**, Ulcer Index, Tail Ratio, Win Rate, Profit Factor, Payoff Ratio, Dollar Expectancy, Max Win/Loss Streaks, and FIFO Round-Trip Attribution (Gross PnL vs Commissions vs Slippage vs Net Profit).
- **Multi-Run Comparison (`/backtests`)**: Select 2–4 backtest runs and toggle between **`Normalized (%)`** (0%–100% progress alignment across different calendar years/timeframes) and **`Calendar ($)`** equity curves.
- **1,000x Rust Bootstrap Monte Carlo**: Generates P5 / P25 / P50 / P75 / P95 confidence fan charts, probability of profit, and P95 tail drawdown estimates in milliseconds.
- **Standalone Printable HTML Tearsheet**: Click **`Export HTML Report`** (`/api/backtests/{id}/report.html`) to open a self-contained HTML report with built-in **Light / Dark theme toggle** and print/PDF stylesheet.

---

## 12. Rayon Parallel Optimizer & Multi-Strategy Portfolio Lab

- **Parallel Optimizer (`/optimizer`)**:
  - Selecting a strategy automatically inspects `strategy.toml` and populates numeric scan ranges around default values.
  - Executes Grid or Random parameter sweeps across all CPU cores using Rust `Rayon`, renders a **2D Parameter Objective Heatmap**, and computes **Walk-Forward Out-of-Sample (OOS)** returns/Sharpe to guard against curve-fitting.
  - Click **`Write Best Params to TOML`** to persist optimal parameters directly back to the strategy project.
- **Multi-Strategy Portfolio Lab (`/portfolio`)**:
  - Select 2 or more backtest runs and combine them using **Inverse-Volatility (`Risk-Parity`)**, **Equal-Weight (`1/N`)**, or **Custom** weights to inspect combined Sharpe, underwater drawdown, cross-strategy return correlation, and percentage drawdown reduction.

---

## 13. Live Broker (IBKR TWS / IB Gateway) & Millisecond Paper Execution

- **Three Execution Venues (`/paper`)**:
  1. **`Local Rust Paper Matcher`**: In-process microsecond simulated L1/L2 matching engine driven by `Local Millisecond Sim Tick/L2` or `Binance Vision Live WebSocket`.
  2. **`IBKR TWS / Gateway — Paper (7497 / 4002 · DU* Safe)`**: Speaks IBKR's native binary v157..176 TCP wire protocol directly from Rust to your locally logged-in Trader Workstation (`127.0.0.1:7497`) or IB Gateway (`127.0.0.1:4002`). Automatically verifies that all managed accounts start with `DU*` / `DF*` and refuses live ports (`7496` / `4001`).
  3. **`IBKR TWS / Gateway — LIVE Real-Money (7496 / 4001)`**: Connects to live TWS (`127.0.0.1:7496`) or IB Gateway (`127.0.0.1:4001`) behind four independent safety locks:
     - Refuses standard paper ports (`7497` / `4002`) and rejects any `DU*` / `DF*` paper account.
     - Requires an explicit matching Live Account ID (e.g., `U1234567`).
     - Requires per-session operator arming (`ARM LIVE REAL-MONEY EXECUTION`, never persisted as `true` on disk).
     - Routes every strategy and manual order through QuantLab's centralized Pre-Trade `RiskGate` before transmitting `PLACE_ORDER` over the socket.
- **TWS / IB Gateway API Configuration**:
  - In Trader Workstation or IB Gateway, navigate to `File -> Global Configuration -> API -> Settings`.
  - Check **Enable ActiveX and Socket Clients** and confirm the **Socket Port** (`7497` TWS Paper, `4002` Gateway Paper, `7496` TWS Live, `4001` Gateway Live).
  - Uncheck **Read-Only API** when order execution is desired, and click **`Test TWS / Gateway Connection`** in `/paper` or `/settings` to verify handshake latency, `NetLiquidation`, `TotalCashValue`, positions, and open orders.
- **Own-Order Isolation & Native OCO Brackets**:
  - Outbound orders carry `orderRef = ql:<session_short>:<seq>` (including linked parent + Take-Profit / Stop-Loss OCO child orders). Clicking **`Cancel Own`** cancels only QuantLab-placed orders while leaving manual TWS orders untouched.
- **Centralized Pre-Trade `RiskGate` & `EMERGENCY KILL SWITCH`**:
  - Every strategy and manual order is checked against `max_order_qty`, `max_order_notional`, `max_position_weight`, `max_drawdown_pct`, and `fat_finger_bps`.
  - Clicking **`EMERGENCY KILL SWITCH`** immediately cancels open QuantLab orders (plus optional IBKR `GlobalCancel`), transmits opposing market flatten orders for open positions, and blocks all new order submissions until explicitly disarmed.
- **Direct IBKR Historical Bar Import (`/data`)**:
  - Choose **`IBKR TWS / Gateway (Socket Bars)`** in Data Center to import `1 min`, `5 mins`, `15 mins`, `1 hour`, or `1 day` historical OHLCV bars (`TRADES`, `MIDPOINT`, `BID_ASK`) straight into Snappy Apache Parquet (`Real Historical` provenance).

---

## 13.5 High-Frequency Trading (HFT) & Market Microstructure Lab (`/hft`)

QuantLab v2.5 adds a complete native Rust HFT research, queue-position matching, and live L2 order-flow suite:

1. **Native Rust $O(1)$ Microstructure Signals (`quantlab-core/src/microstructure.rs`)**:
   - **Stoikov Microprice & Divergence (bps)**: `(bid * ask_sz + ask * bid_sz) / (bid_sz + ask_sz)` and `(microprice - mid) / mid * 10_000`.
   - **Order Book Imbalance (`OBI L1` & `OBI L5`)**: Top-of-book and exponentially depth-weighted 5-level L2 book imbalance in `[-1, +1]`.
   - **Cont-Kukanov-Stoikov Order Flow Imbalance (`OFI` & `OFI Z-Score`)**: Queue delta pressure across bid/ask price and size transitions.
   - **Lee-Ready Trade Flow Imbalance (`TFI`)**: Rolling aggressor-signed volume imbalance in `[-1, +1]`.
   - **Order-Flow Toxicity (`VPIN`)**: Volume-Synchronized Probability of Informed Trading in `[0, 1]` for adverse-selection protection.
   - **EWMA Realized Tick Volatility (bps)**, **Kyle's $\lambda$** price impact, and **Tick Arrival Frequency (Hz)**.
2. **HFT Microstructure Matching Engine (`quantlab-engine/src/matching.rs`)**:
   - **`HftMakerRebate` Brokerage Preset**: Credits `-0.20 bps` Maker Rebates directly to cash on passive resting fills and charges `+0.30 bps` Taker Fees on liquidity-removing fills.
   - **FIFO Queue-Position Fill Modeling (`queue_position_model`)**: Passive resting limit orders record `queue_ahead_qty` at top-of-book arrival; trades at touch drain the ahead queue before partial/full Maker fills occur, while trade-throughs clear the level immediately.
   - **Microsecond Gateway Latency (`simulated_latency_us`)**: Simulates co-located vs remote order arrival (`0 μs` -> `10,000 μs`).
   - **HFT Order Semantics**: `post_only_limit` (`GTX` spread-crossing rejection), `ioc_limit`, `fok_limit`, `modify_order`, and `quote_two_sided(sym, bid_px, bid_sz, ask_px, ask_sz, tol_bps)` (preserves FIFO queue priority whenever target quotes move less than `tol_bps`).
3. **HFT Microstructure Profiler & Rayon Latency-Decay Simulator (`/hft`)**:
   - Click **`Generate 50,000-Tick 1ms HFT Benchmark`**, run the **Multi-Horizon Predictive Alpha IC Matrix** (`+1`, `+5`, `+20`, `+100` ticks), and execute a multi-core **Rayon Gateway-Latency Sweep** (`0 μs`, `25 μs`, `100 μs`, `500 μs`, `2 ms`, `10 ms`) on editable HFT starter strategies (`Avellaneda-Stoikov HFT Market Maker` in Rhai and `OFI + Microprice HFT Alpha Sniper` in Python).
4. **Live HFT Market Streams (`/paper`)**:
   - **`Binance Vision HFT L2`**: Multiplexed `@depth5@100ms` + `@aggTrade` WebSocket stream feeding real 5-level L2 order books and aggressive trade flow.
   - **`IBKR Tick-by-Tick HFT`**: Optional unfiltered `reqTickByTickData("BidAsk")` (`msg 97 / 99`) stream on TWS / IB Gateway sessions.

---

## 14. Persistent Object Store

Use `/object-store` (or `ctx.store_get(key)` / `ctx.store_set(key, val)` in Rhai and `self.object_store.read(key)` / `self.object_store.save(key, val)` in Python) to persist regime flags, calibrated model parameters, or state JSON across backtests and paper trading sessions in `data/quantlab.sqlite`.

---

## 15. Troubleshooting & Best Practices

1. **Windows Linker Conflict (`link.exe` from MSYS2/Git)**:
   - If MSYS2 `/usr/bin/link.exe` is on your global `PATH`, always launch builds via `.\start.ps1` (which automatically activates Visual Studio `vcvars64.bat` so MSVC's linker is used).
2. **Python Strategy Validation Error**:
   - Ensure Python 3.10+ is installed (`.venv\Scripts\python.exe` or `python` in `PATH`). Check `/settings` to confirm `Python QCAlgorithm Worker: ONLINE`.
3. **Synthetic vs Historical Data**:
   - Built-in `synth-*` datasets are deterministic Geometric Brownian Motion / microstructure simulations intended for instant functional verification and latency benchmarking. Use `/data` to import your own CSV/Parquet files or fetch real historical bars from Binance Spot/Futures, Bybit V5, OKX V5, Yahoo Finance, Coinbase Exchange, or Stooq for empirical strategy research.

---

## 16. What's New in QuantLab v3.1.0

1. **Auto Corporate Actions & Perpetual Funding Sync (`/data` & CLI)**:
   - Yahoo Finance downloads (`events=div,split`) automatically extract splits and cash dividends into `DatasetInfo.corporate_actions`.
   - Perpetual swap downloads across `binance_futures`, `bybit`, and `okx` automatically sync historical 8h funding-rate schedules while enforcing strict outbound SSRF IP guards (`validate_outbound_ip`).
   - CLI `quantlab data fetch` supports `--provider` (default `yahoo`) and `--include-actions` (default `true`).
   - Live and paper sessions track 8h UTC (`00:00`, `08:00`, `16:00 UTC`) and venue-reported `nextFundingTime` settlements via `LiveFundingTracker`—settling cash in `LocalPaper` and tracking `total_funding_cash` safely without double-counting remote `adapter.reconcile()` cash.
2. **Multi-Currency Cash Book & FX Auto-Sweep**:
   - `PortfolioAccountant` and `PortfolioSnapshot` track `base_currency` (default `USD`) and per-currency `cash_balances` while preserving the backward-compatible invariant `cash == sum_c cash_balances[c] * fx_rate_to_base(c)`.
   - `ExecutionConfig` adds `auto_fx_sweep`, `fx_spread_bps` (default `2.0`), and `fx_borrow_apr_bps` (default `0.0`). Multi-currency cash pill breakdowns display automatically in Strategy IDE, Backtests, and Live Paper Trading views.
3. **Web Cross-Sectional Factor Tearsheet (`/research`)**:
   - Compute Alphalens-style cross-sectional factor analytics (`POST /api/research/factor-tearsheet`) natively in Rust across `momentum_roc`, `mean_reversion_zscore`, `rsi`, `realized_volatility`, `volume_shock`, and `vwap_deviation`—supporting multi-symbol datasets or custom dataset baskets with Pearson IC, average-tie Spearman Rank IC, `IC_IR`, t-stat, hit rate, `Q1..QN` cumulative & mean returns, `QN - Q1` long-short equity, turnover %, and CSV/JSON export.
4. **Async Cancelable Optimization Queue (`/optimizer`)**:
   - `OptimizationJobManager` supports bounded concurrent background jobs up to `5,000` trials (`POST /api/optimizations/jobs`, `GET /api/optimizations/jobs`, `GET /api/optimizations/jobs/{id}`, `POST /api/optimizations/jobs/{id}/cancel`), cooperative Rayon cancellation, throttled (`<= 10 Hz`) `/ws/engine` `optimization_progress` updates, and SQLite WAL persistence. Synchronous `POST /api/optimizations` remains preserved for CLI compatibility.
5. **Meta-Portfolio Quiet-Market Reconcile & IBKR Multi-Sleeve Routing (`/portfolio`)**:
   - `deploy_meta_portfolio` polls private WS/TWS events every `25 ms` and runs authoritative REST `reconcile()` every `15 s` even when zero market ticks arrive, enforcing all `v3.0.2` deduplication, pre-session filtering, and non-double-application invariants.
   - `IbkrPaper` and explicitly armed `IbkrLive` are enabled for multi-sleeve Meta-Portfolios via `IbkrTwsAdapter` with multi-symbol `req_mkt_data` subscriptions, safety locks (`validate_pre_connect_safety`), and weight-scaled order routing.

---

## 17. What's New in QuantLab v3.2.0

1. **Parent-to-Child Algorithmic Execution Layer (`TWAP`, `VWAP`, `POV`, `Iceberg`) & TCA**:
   - Shared `ExecAlgoScheduler` wired across both backtesting and live/paper engines (`LocalPaper`, `IbkrTws`, `BrokerAdapter`, and `Meta-Portfolio`).
   - Supports deterministic jittered `TWAP`, U-curve / `HistoryBuffer`-learned `VWAP` with `VPIN`/`OFI` microstructure tilt, self-volume-excluded `POV`, and hybrid native/synthetic `Iceberg` (`icebergQty`, `displaySize`, OKX/Bybit iceberg, synthetic Alpaca fallback).
   - Enforces two-tier `RiskGate` (full-parent notional/margin on admission, quantized child checks, atomic `abort_all()` before emergency flatten) and computes `arrival_mid_price`, `exec_vwap`, `market_interval_vwap`, `implementation_shortfall_bps`, and `vwap_slippage_bps`.
   - New starter template: `vpin_vwap_execution_rhai`.
2. **Option Chain Parquet Schema, Pure-Rust Pricing, Halley-Brent IV, SVI Smiles & Expiry Engine**:
   - Full US OCC / compact / crypto option symbol parsing (`OptionSpec`), `DatasetSchemaKind::OptionChain` Snappy Parquet catalog, synthetic smile/term-structure generator (`synth-spy-options` seeded out of the box), and CLI `quantlab data generate-options`.
   - Sub-microsecond generalized BSM, Black-76, Barone-Adesi-Whaley (1987) American quadratic approximation, 64-step CRR Binomial tree, zero-`NaN` hybrid Halley + Brent IV solver (`[1e-4, 12.0]`), 1st/2nd-order Greeks (`vanna`, `volga`), and 5-parameter SVI volatility smile fitting.
   - Rust-side `OptionChainFilter` enrichment & pruning before Python NDJSON IPC serialization, plus `OptionExpiryEngine` (cash settlement into `cash_balances`, physical ITM auto-exercise/assignment, and `BeforeMarketClose(15m)` Cash-account buying-power guard).
3. **Atomic Multi-Leg Combo OMS, IBKR `BAG` / Crypto Options Routing & SPAN Stress Margin**:
   - 2-to-4-leg `ComboOrderRequest` helpers (`submit_combo`, `iron_condor`, `vertical_spread`) in both Rhai and Python `QCAlgorithm`.
   - Atomic net-debit/credit matching in `MatchingEngine` (zero single-leg orphan fills when uncrossed), native IBKR `BAG` (`ComboLeg`) wire encoding, and Bybit V5 (`category=option`) / OKX V5 (`tdMode=cross`) sequential option routing with rollback warnings.
   - Real-time `PortfolioGreeks` (`net_delta_dollars`, `net_gamma_1pct_dollars`, `net_vega_1vol_dollars`, `net_theta_daily_dollars`), Delta/Gamma/Vega `RiskGate` caps (exempting risk-reducing hedges/closes), and a **21-point Spot (`-15%..+15%`) × IV (`-25%, 0%, +25%`) SPAN Stress Margin Grid**.
4. **Options Lab & Volatility Surface Web UI (`/options`) & Starter Templates**:
   - New dedicated **Options Lab** page featuring an Option Chain ladder, interactive SVG multi-leg expiration payoff diagram, SVI volatility smile curve, and ATM term structure, plus live `GreeksStrip` telemetry in Live & Paper Trading.
   - Two new contract-tested options starter templates: `iron_condor_delta_hedge_python` and `vol_surface_mm_rhai`.

### v3.2.1 Patch Notes
- **IBKR `BAG` Combo Safety & OMS Tracking**: Rejects multi-leg `BAG` combo submissions missing a verified `con_id > 0` across both `IbkrTwsAdapter::submit_combo` and `dispatch_ibkr_strategy_actions` (eliminating fabricated placeholder contract IDs), and registers placed `BAG` orders in `IbkrSessionOmsState`.
- **Live/Paper Broker Combo `RiskGate`**: Enforces `RiskGate::check_combo_order` (kill switch, daily loss limit, Delta/Gamma/Vega caps, and order rate limit) before submitting combos in both `execute_broker_action_queue` and `dispatch_ibkr_strategy_actions`.
- **Bybit Option `cancel_all` & Combo Rollback Surfacing**: `BybitAdapter::cancel_all` now cancels both default and `"option"` categories whenever option orders are targeted or open, and both `BybitAdapter::submit_combo` and `OkxAdapter::submit_combo` surface rollback cancel failures directly in the returned abort error.
- **Backtest Combo Recursion Guard & Live Expiring-Option BP Warnings**: Adds `SubmitCombo` to `MAX_EVENT_CHAIN_DEPTH` guarding in `backtest.rs` and emits expiring-option buying-power warnings in `run_broker_adapter_session` without mutating remote-reconciled cash balances.
- **Backtest Portfolio Greeks Persistence & Options Lab Scrubber**: Persists `portfolio_greeks` and `stress_margin_req` on `BacktestMetrics`, renders a `Portfolio Greeks & SPAN Stress Margin` card in HTML tearsheets and `<GreeksStrip>` in `IdeWorkspace`, and adds Prev/Next snapshot pagination to `OptionsLabPage`.

## 18. What's New in QuantLab v3.4.0 (Institutional Equity Engine)
- **Auction Orders & Extended-Hours Sessions (#39):** Added `TimeInForce::{Opg, Cls}` (`MOO/MOC/LOO/LOC` with NYSE cutoffs), `PreMarket`/`PostMarket` limit-only rules, `T+1` settlement & GFV guard, rolling 5-day FINRA `PDT`, Reg-T `4x/2x` margin checks, SEC Rule 201 `SSR`, `TradingHalt` events, fractional lots, and `UsEquityZeroCommReg` (`SEC Section 31 + FINRA TAF`) fees.
- **Normalization, PIT Fundamentals, Survivorship & Impact (#41):** Added `DataNormalizationMode`, split-safe `HistoryBuffer` & `IndicatorRegistry` rescaling, strict `filing_ts_ns`-gated PIT fundamentals and `EarningsEvent` calendars across REST/Rhai/Python, `Delisting` liquidation, `SymbolRename` migration, `ConstituentWindow` universe gating, and Almgren-Chriss `SlippageModel::SquareRootAdv`.
- **Barra Multi-Factor Engine, L/S Basket Optimizer & Brinson Attribution (#42):** Added 9 equity factors (`Momentum 12M-1M`, `Short-Term Reversal`, `Low Beta`, `Idiosyncratic Vol`, `E/P`, `B/M`, `ROE`, `FCF Yield`, `PEAD`), MAD/percentile winsorization, `nalgebra` OLS `Sector + ln(MCap) + Beta` neutralization, composite synthesis, Fama-MacBeth t-stats, constrained `LongOnly`/`DollarNeutralLongShort`/`ActiveExtension13030`/`BenchmarkRelative` basket optimizer (`POST /api/portfolio/equity-optimize`, Rhai, Python), Long/Short & Brinson-Fachler sector attribution in metrics/HTML/UI, and 2 equity starter templates.

## 19. What's New in QuantLab v3.4.0 (Hardening, Multi-Venue, Global Markets & High-Throughput Scaling)
- **Unified `LiveSessionEngine`, SQLite WAL Crash Recovery & Real Option Chain Fetchers (#43):** Decomposed `paper.rs` into `paper/{mod,engine,dispatcher,reconciler,journal}.rs` with SQLite WAL persistence (`live_sessions`, `oms_order_journal`, `algo_parent_snapshots`), startup reconciliation recovery routes (`GET /api/paper/persisted`, `POST /api/paper/{id}/resume`, `POST /api/paper/{id}/flatten-orphans`), real option chain fetchers (`bybit_options`, `okx_options`, `deribit_options`, `alpaca_options`, `ibkr_options`), and live `OptionChain` Parquet recording in `LiveFeedRecorderManager`.
- **Multi-Venue Router, K-Way `auxiliary_datasets` & Continuous Futures Stitcher (#44):** Added deterministic K-way timestamp min-heap replay across primary and `auxiliary_datasets`, `MultiVenueAdapter` routing (`symbol@VENUE` / `extra_venues`) under one shared `PortfolioAccountant` and `RiskGate`, the `spot_perp_funding_arb_rhai` starter template, and `POST /api/datasets/futures/continuous` / `quantlab data stitch-futures` supporting `CalendarDaysBeforeExpiry`, `VolumeCrossover`, and `OpenInterestCrossover` rolls with `PanamaAdditive`, `RatioMultiplicative`, and `Unadjusted` adjustments.
- **Global Equity Microstructure, Tax-Lots/Wash-Sale, DRIP & Live FX Oracle (#45):** Extended `ExchangeCalendar` with `Hkex`, `SseSzse`, `Lse`, and `Tse` (including intraday lunch breaks), China A-Share `T+1` sell lock, 100-share buy board lots, daily price-limit cages & stamp-duty fees, HKEX Part A tick table & fee schedule, `TaxLotMethod::{AverageCost, Fifo, Lifo, Hifo}` with ST/LT tracking and 30-day Wash-Sale carryforward, Ex-Date to Pay-Date `dividend_receivable`, withholding tax & `enable_drip`, and live dynamic FX cross oracle updates.
- **Out-of-Core Parquet Streaming, Resident `PythonWorkerPool` & v3.4 Workstation UI (#46):** Added bounded-memory `StreamingParquetEventIter` (2-batch prefetch channel) + `KWayStreamingEventIter` + `run_backtest_stream` (`--streaming` CLI flag & `streaming_threshold_rows` auto-enable, bit-identical to in-memory `run_backtest`), reusable `PythonWorkerPool` (`op: "reset"`) + causal micro-batched `batch_events` IPC wired into `optimizer.rs`, and full Web UI integration across `PaperTradingPage`, `DataCatalogPage`, `IdeWorkspace`, and `SettingsPage`.

## 20. What's New in QuantLab v3.5.0 (Institutional Parity, PIT Data, Tail Risk, CPCV & Live Ops)
- **Meta-Portfolio WAL Recovery, `amend_order`, SOR & Deribit/IBKR Live Options (#49):** Folded multi-sleeve Meta-Portfolios into `run_unified_session` with unified `PersistedLiveConfig` WAL recovery; added queue-preserving `amend_order` (Rhai, Python, native brokers) with per-venue `429`/`418` rate limiting; added fee- & L2-depth-aware `SmartOrderRouter` (`venue="SMART"`, `cross_exchange_sor_execution_rhai` template); and added `DeribitTestnet`/`DeribitLive` execution plus live IBKR option-chain polling.
- **10Y PIT SEC EDGAR, Polygon/Databento, Bounded Parquet Query & L2 Realism (#50):** Decomposed `matching.rs` and `routes.rs`; added `quantlab data sync-edgar` and `POST /api/datasets/{name}/fundamentals/sync-edgar` (strict SEC `filed`-date PIT gating); added Polygon.io & Databento fetch/import connectors and `POST /api/datasets/{name}/query`; and added `L2DiffDepthSynchronizer`, `strict_trade_queue_depletion`, `cancel_queue_position_ratio`, `maker_adverse_selection_bps`, and 1s/5s/30s maker markout curves in `HftLabPage`.
- **Ledoit-Wolf / Barra Covariance, Tail-Risk `RiskGate` & `AutoHedger` (#51):** Added `CovarianceModel::{Diagonal, LedoitWolf, BarraFactor}` across Rust, Rhai, Python, and REST; added parametric covariance + delta-gamma `VaR_99`/`CVaR_99`, portfolio beta, and sector net exposure `RiskGate` limits (configurable in `SettingsPage`); and added `AutoHedger` (`DeltaNeutral`, `BetaNeutral`, `DeltaAndBeta`) with `pending_hedge_qty` deduplication.
- **Causal Python Micro-Batching, CPCV, Streaming Optimizer & Tamper-Evident Audit (#52):** Upgraded Python micro-batching with exact trigger-boundary prediction (5x+ fewer IPC round-trips with resting orders and schedules); added `CombinatorialPurgedCv` (CPCV with `purge_bars`, `embargo_pct`, P10/Median/P90) and `run_optimization_streaming`; added SQLite-persisted EOD alert dedup, `SessionSchedulePolicy` (`GET/PUT /api/settings/schedule`), `GET /api/metrics` (Prometheus/OpenMetrics), and SHA-256 `oms_audit_chain` export (`GET /api/paper/{id}/audit-export`).

## 21. What's New in QuantLab v3.6.0 (WS Order Entry, eSSVI/SABR & Cross-Margin, Dynamic Portfolio, Binary IPC, Sequence ONNX & Hive Lake)
- **Multiplexed WebSocket Order Entry, Dead-Man's-Switch (`DMS`), Deribit Public L2/Combo & Almgren-Chriss `IS` Algo (#54):** Added persistent outbound WS order channels across Binance (`ws-api`), Bybit V5 (`/v5/trade`), OKX V5 (`order`/`amend-order`/`cancel-order`), and Deribit JSON-RPC (`private/buy|sell|edit|cancel`) with transparent REST fallback and RTT telemetry; wired exchange `cancel_on_disconnect` (`DMS`) heartbeats; added `DeribitWs` public L2/trades streaming + `DeribitAdapter::submit_combo`; unified Binance, OKX, Deribit, and Bybit L2 streams onto `L2DiffDepthSynchronizer`; added RTT-latency-aware `SmartOrderRouter` scoring; implemented Almgren-Chriss `AlgoParams::ImplementationShortfall` (`ctx.is_order` / `self.is_order` + `POST /api/paper/{id}/algos`); and decomposed `paper/*` and `adapters/*` below `1,200` LOC.
- **Arbitrage-Free `eSSVI` & `SABR` Volatility Surface, 2nd-Order Greeks, Multi-Leg `AutoHedger` & Unified Cross-Margin (#55):** Added Gatheral-Jacquier `EssviSurface` and Hagan `SabrParams` calibration (`POST /api/options/surface-calibrate`) verifying calendar monotonicity and Breeden-Litzenberger butterfly density $g(k) \ge 0$; extended `OptionGreeks` and `PortfolioGreeks` with `Vanna`, `Volga`, `Charm`, and `Veta`; upgraded `AutoHedger` with 2x2 Cramers-rule `DeltaGamma`, `DeltaVega`, and `DeltaGammaVega` option + underlying hedging; and added `MarginModel::{RegTStandard, PortfolioMarginTims, CryptoUnifiedCrossMargin}` with collateral haircuts and `RiskGate` utilization / liquidation-distance limits.
- **Online Regime/Drawdown Meta-Portfolio Sleeve Allocator, Black-Litterman & Tax/Borrow Basket Optimizer, `NSGA-II` & AUM Capacity (#56):** Added causal `DynamicSleeveAllocator` (`RollingHrp`, `RollingInverseVol`, `FractionalKelly`, sleeve drawdown throttle/halt, and calm/stressed volatility regime scaling); extended `optimize_equity_basket` with He-Litterman `BlackLittermanView` posterior alphas, short-borrow carry penalties, and STCG/LTCG/wash-sale tax-aware penalties; added `OptimizationMethod::Nsga2` 2D Pareto frontier optimization (`secondary_objective`, `pareto_frontier`); and added Almgren square-root AUM capacity decay estimation (`POST /api/backtests/{id}/capacity-curve`, `$100k -> $100M`).
- **Binary MsgPack + `QLARW01` `mmap` Python IPC, `[1, T, F]` Sequence ONNX, Hive Parquet Lake & Modular Web Workstation (#57):** Added negotiated length-prefixed `IpcWireFormat::MsgPackBinary` + 8-byte-aligned `QLARW01` `mmap` columnar history export (zero third-party pip packages required on bare runners, plus `QuantBook.load_qlarw_mmap`); extended `OnnxModelRegistry` with `predict_tensor`, `RollingFeatureWindow` `[1, T, F]` sequence inference, multi-output heads, and starter template `onnx_sequence_alpha_rhai`; added Hive `year=YYYY/month=MM` partitioned Parquet datasets with O(1) partition append and `[start_ts_ns, end_ts_ns]` partition pruning while decomposing `quantlab-data/src/{io,catalog}/*` below `1,200` LOC; and modularized the entire `web/src/` workstation below `1,200` LOC with interactive `v3.6` UI panels and `V36Institutional.test.tsx`.


