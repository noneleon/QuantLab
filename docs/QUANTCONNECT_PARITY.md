# QuantConnect Cloud / LEAN vs. QuantLab v2.4 (Native Rust Local Edition)

This matrix compares **QuantConnect (Cloud + LEAN Engine)** against **QuantLab v2.4 (100% Self-Hosted Native Rust Edition)**.

| Capability Area | QuantConnect Cloud / LEAN | QuantLab v2.4 Local Rust Implementation | Status |
|---|---|---|---|
| **Core Event Engine** | C# / .NET LEAN Event Loop | **Native Rust Nanosecond-Clock Event Engine** (Tick / Second / Minute / Hour / Daily resolutions, >100k events/sec) | Active |
| **Dynamic Strategy Runtimes** | Python (`pythonnet`) + C# | **Zero-Hardcoded Dual Runtimes**:<br>1. **Rhai** embedded Rust AST scripting (~5 μs P50)<br>2. **Python `QCAlgorithm`** persistent stdio IPC worker (~35 μs P50) | Active |
| **Streaming Indicators** | Built-in streaming indicators | **21 Native Rust $O(1)$ Indicators**: SMA, EMA, DEMA, TEMA, WMA, RSI, Stochastic, Williams %R, CCI, ROC, Momentum, MACD, Bollinger, Keltner, Donchian, ATR, ADX (+DI/-DI), StdDev, VWAP, OBV, Rolling Z-Score | Active |
| **Multi-Timeframe Consolidators** | `Consolidate()` higher-timeframe bars | **Rust `BarConsolidator`** (`ctx.consolidate` / `self.consolidate`) + **Native Rust Parquet Timeframe Resampler** (`1m`..`1d`) | Active |
| **Advanced OMS & Order Types** | Market, Limit, Stop, Trailing, Combo | **Full OMS**: Market, Limit, Stop, StopLimit, **Ratcheting TrailingStop**, **Linked Bracket / OCO**, per-position `Flatten`, and `rebalance_portfolio` | Active |
| **Brokerage Fee & Margin Models** | `SetBrokerageModel` | **Built-in Brokerage Presets**: `InteractiveBrokers`, `BinanceSpot`, `BinanceFutures`, `ZeroCommission`, `Custom` (`Margin` & `Cash` accounts) | Active |
| **Institutional Tearsheet & Reports** | Sharpe, Alpha/Beta, HTML Report | **Time-Slice Synchronized Tearsheet**: CAGR, Sharpe, Sortino, Calmar, Alpha, Beta, IR, 95% VaR/CVaR, Ulcer Index, FIFO Round-Trips, Monthly Heatmap, Multi-Run Overlay, **1,000x Bootstrap Monte Carlo**, & **Light/Dark HTML Export** | Active |
| **Parallel Parameter Optimizer** | Cloud Grid / Euler Optimizer | **Rust `Rayon` Multi-Core Optimizer**: Auto-detected TOML parameter ranges, Grid & Random sweeps, 2D Heatmap, & Walk-Forward IS/OOS validation | Active |
| **QuantBook Research & Portfolio Lab** | Cloud Jupyter `QuantBook` | **Pure Rust `QuantBook` Lab** (correlation matrix, return distribution, skew/kurtosis, 21-indicator overlays, 1-click Promote to IDE) + **Risk-Parity Portfolio Combiner** | Active |
| **Market Data Center** | Cloud Data Store + Local Upload | **Snappy Apache Parquet & CSV Catalog** + Keyless Global Fetchers (**Binance Vision**, **Yahoo Finance**, **Coinbase**) + **Direct IBKR TWS Historical Bar Import** + HFT Synthetic Generator (`Synthetic Sim` tagged) | Active |
| **Live & Paper Brokerage Execution** | Cloud Live / Paper Nodes | **Unified Live & Paper Console**:<br>1. Local Rust L1/L2 Paper Matcher (Sim / Binance WS)<br>2. **Native Rust IBKR TWS / IB Gateway v157..176 Binary Socket** (`7497`/`4002` `DU*` Paper & Armed `7496`/`4001` Live) + Pre-Trade `RiskGate` + `orderRef` isolation + `EMERGENCY KILL SWITCH` | Active |
| **Persistent Object Store & Web UI** | Cloud Object Store & Web IDE | **Local SQLite Object Store** + **English Light & Dark Mode Web Workstation** (`Ctrl+K` Command Palette, CodeMirror 6 inline diagnostics, interactive `/manual`) | Active |
