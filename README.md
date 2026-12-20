# QuantLab v2.3 — Local Rust Millisecond Quant Workstation (QuantConnect Parity Edition)

A 100% self-hosted, local-first quantitative research, backtesting, multi-core optimization, portfolio construction, and live paper trading workstation powered by a **native Rust microsecond/millisecond engine** and an **institutional English Web IDE with full Light & Dark Mode support**.

- **User Manual & API Reference**: [docs/USER_MANUAL.md](docs/USER_MANUAL.md) (also built into the Web Workstation at `http://127.0.0.1:8765/manual`)
- **Architecture Deep Dive**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **QuantConnect Feature Parity Matrix**: [docs/QUANTCONNECT_PARITY.md](docs/QUANTCONNECT_PARITY.md)

## Key Capabilities

- **Zero-Hardcoded Dual Dynamic Strategy Runtimes (`quantlab-runtime`)**:
  - **Rhai Embedded Script Runtime**: In-process Rust scripting (~5 μs P50 latency, >120,000 ticks/sec), instant AST validation, inline error-line highlighting, and 1-click template reset.
  - **Python `QCAlgorithm` Runtime**: QuantConnect-compatible Python class API (`from AlgorithmImports import QCAlgorithm`) over a persistent resident stdio NDJSON bridge (~35 μs P50 latency).
- **21 Native Rust $O(1)$ Streaming Indicators & Multi-Timeframe Consolidators (`quantlab-core`)**:
  - `SMA`, `EMA`, `DEMA`, `TEMA`, `WMA`, `RSI`, `Stochastic`, `Williams %R`, `CCI`, `ROC`, `Momentum`, `MACD`, `Bollinger Bands`, `Keltner Channels`, `Donchian Channels`, `ATR`, `ADX (+DI/-DI)`, `StdDev`, `VWAP`, `OBV`, `Rolling Z-Score`.
  - `BarConsolidator` for streaming higher-timeframe aggregation + native Parquet timeframe resampling (`1m / 5m / 15m / 1h / 4h / 1d`).
- **Advanced OMS & Brokerage Models (`quantlab-engine`)**:
  - `Market`, `Limit`, `Stop`, `StopLimit`, **`TrailingStop`**, and **`Bracket / OCO`**, multi-asset `rebalance`, brokerage fee/margin presets (`InteractiveBrokers`, `BinanceSpot`, `BinanceFutures`, `ZeroCommission`, `Custom`), `Margin` / `Cash` accounts, warm-up periods, and date-range slicing.
- **Institutional Tearsheet, Monte Carlo & Standalone Light/Dark HTML Reports**:
  - Time-slice synchronized CAGR, Sharpe, Sortino, Calmar, **Alpha, Beta, Information Ratio**, **95% VaR & CVaR**, Ulcer Index, Expectancy, Payoff Ratio, **FIFO Round-Trips with Gross/Fee/Slippage attribution**, **Monthly Returns Heatmap**, Normalized vs Calendar Multi-Run Comparison, **1,000x Rust Bootstrap Monte Carlo**, and printable **HTML Tearsheet Export**.
- **Pure Rust `QuantBook` Research Lab & Multi-Strategy Portfolio Lab**:
  - Multi-symbol correlation matrices, return distributions, custom 21-indicator builder, 1-click **Promote to Strategy IDE**, Rayon multi-core optimizer with 2D heatmaps & Walk-Forward OOS checks, and **Inverse-Volatility (Risk-Parity) Portfolio Combiner**.
- **Multi-Market Data Center & Live Millisecond Paper Trading**:
  - Local CSV & Snappy Apache Parquet import/export, keyless global historical data downloaders (**Binance Vision**, **Yahoo Finance**, **Coinbase Exchange**), live dual-axis Price/Equity streaming, 5-level L2 OrderBook, per-position `Flatten`, centralized pre-trade `RiskGate`, and emergency `KILL SWITCH`.

## Quick Start

```powershell
.\start.ps1
```

Open **`http://127.0.0.1:8765`** in your browser (`http://127.0.0.1:8765/manual` for the interactive User Manual).

## License

Licensed under the **MIT + NO CLAUDE License (`MITNC-1.0`)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`). See [LICENSE](LICENSE) for full terms.

