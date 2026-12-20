# QuantLab v2.5 — Local Rust Sub-Millisecond HFT & Quant Workstation (QuantConnect Parity + IBKR Live)

A 100% self-hosted, local-first quantitative research, **High-Frequency Trading (HFT) market microstructure**, backtesting, multi-core optimization, portfolio construction, and **native Rust Interactive Brokers (IBKR TWS / IB Gateway) Live & Paper trading** workstation powered by a **native Rust microsecond/millisecond engine** and an **institutional English Web IDE with full Light & Dark Mode support**.

- **User Manual & API Reference**: [docs/USER_MANUAL.md](docs/USER_MANUAL.md) (also built into the Web Workstation at `http://127.0.0.1:8765/manual`)
- **Architecture Deep Dive**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **QuantConnect Feature Parity Matrix**: [docs/QUANTCONNECT_PARITY.md](docs/QUANTCONNECT_PARITY.md)

## Key Capabilities

- **Zero-Hardcoded Dual Dynamic Strategy Runtimes (`quantlab-runtime`)**:
  - **Rhai Embedded Script Runtime**: In-process Rust scripting (~5 μs P50 latency, >120,000 ticks/sec), instant AST validation, inline error-line highlighting, and 1-click template reset.
  - **Python `QCAlgorithm` Runtime**: QuantConnect-compatible Python class API (`from AlgorithmImports import QCAlgorithm`) over a persistent resident stdio NDJSON bridge (~35 μs P50 latency).
- **Native Rust $O(1)$ HFT Market Microstructure & Latency Decay Lab (`/hft`)**:
  - Streaming **Stoikov Microprice & Divergence (bps)**, **L1 & L5 Order Book Imbalance (`OBI`)**, **Cont-Kukanov-Stoikov Order Flow Imbalance (`OFI` & `OFI Z-Score`)**, **Lee-Ready Trade Flow Imbalance (`TFI`)**, **Order-Flow Toxicity (`VPIN`)**, **Kyle's $\lambda$**, and **Tick Arrival Rate (Hz)**.
  - **HFT Queue-Position & Maker-Rebate Matching Engine**: `-0.20 bps` Maker Rebates credited directly to cash / `+0.30 bps` Taker Fees, FIFO top-of-book `queue_ahead_qty` depletion on trade-at-touch, microsecond gateway latency simulation (`0 μs` → `10 ms`), `Post-Only` (`GTX`), `IOC`, `FOK`, and queue-preserving atomic two-sided quoting (`quote_two_sided`).
  - Editable disk-based HFT starter strategies (**Avellaneda-Stoikov HFT Market Maker** in Rhai and **OFI + Microprice HFT Alpha Sniper** in Python), Multi-Horizon Predictive Alpha IC Matrix, and Rayon parallel gateway-latency decay sweeps.
- **21 Native Rust $O(1)$ Streaming Indicators & Multi-Timeframe Consolidators (`quantlab-core`)**:
  - `SMA`, `EMA`, `DEMA`, `TEMA`, `WMA`, `RSI`, `Stochastic`, `Williams %R`, `CCI`, `ROC`, `Momentum`, `MACD`, `Bollinger Bands`, `Keltner Channels`, `Donchian Channels`, `ATR`, `ADX (+DI/-DI)`, `StdDev`, `VWAP`, `OBV`, `Rolling Z-Score`.
  - `BarConsolidator` for streaming higher-timeframe aggregation + native Parquet timeframe resampling (`1m / 5m / 15m / 1h / 4h / 1d`).
- **Advanced OMS & Brokerage Models (`quantlab-engine`)**:
  - `Market`, `Limit`, `Stop`, `StopLimit`, **`TrailingStop`**, and **`Bracket / OCO`**, multi-asset `rebalance`, brokerage fee/margin presets (`InteractiveBrokers`, `BinanceSpot`, `BinanceFutures`, `ZeroCommission`, `Custom`), `Margin` / `Cash` accounts, warm-up periods, and date-range slicing.
- **Institutional Tearsheet, Monte Carlo & Standalone Light/Dark HTML Reports**:
  - Time-slice synchronized CAGR, Sharpe, Sortino, Calmar, **Alpha, Beta, Information Ratio**, **95% VaR & CVaR**, Ulcer Index, Expectancy, Payoff Ratio, **FIFO Round-Trips with Gross/Fee/Slippage attribution**, **Monthly Returns Heatmap**, Normalized vs Calendar Multi-Run Comparison, **1,000x Rust Bootstrap Monte Carlo**, and printable **HTML Tearsheet Export**.
- **Pure Rust `QuantBook` Research Lab & Multi-Strategy Portfolio Lab**:
  - Multi-symbol correlation matrices, return distributions, custom 21-indicator builder, 1-click **Promote to Strategy IDE**, Rayon multi-core optimizer with 2D heatmaps & Walk-Forward OOS checks, and **Inverse-Volatility (Risk-Parity) Portfolio Combiner**.
- **Native Pure-Rust IBKR TWS / IB Gateway Live & Paper Execution + Data Center**:
  - Speaks IBKR's binary v157..176 length-prefixed TCP wire protocol natively in Rust (`127.0.0.1:7497` / `4002` Paper with strict `DU*` account isolation, and `7496` / `4001` Live behind explicit account verification + per-session arming lock + pre-trade `RiskGate`), with real-time L1 quote streaming, native parent/child OCO brackets, `orderRef` own-order isolation, historical bar import into Snappy Parquet, keyless global historical downloaders (**Binance Vision**, **Yahoo Finance**, **Coinbase Exchange**), and emergency `KILL SWITCH`.

## Quick Start

```powershell
.\start.ps1
```

Open **`http://127.0.0.1:8765`** in your browser (`http://127.0.0.1:8765/manual` for the interactive User Manual).

## License

Licensed under the **MIT + NO CLAUDE License (`MITNC-1.0`)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`). See [LICENSE](LICENSE) for full terms.

