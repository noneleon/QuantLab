# QuantLab v3.2.1 Architecture Specification

QuantLab v3.2.1 is a **single-binary native Rust sub-millisecond quantitative engine** paired with a **13-page React 19 + TypeScript Web Workstation** (including the dedicated **Options Lab & Volatility Surface** page), a **headless `quantlab` CLI**, and an offline **Python `quantlab-sdk` (`QuantBook`)**.

## 1. System Topology

```text
Browser (React 19 + TypeScript + CodeMirror 6 + Lightweight Charts v5 · Light & Dark Modes)
   │  REST (/api/*) + WebSocket (/ws/engine, /ws/paper/:id)
   ▼
quantlab-server (Rust · Axum + Tokio, http://127.0.0.1:8765)
   ├── StrategyProjectStore (strategies/workspace/*, 10 contract-tested starter templates)
   │     ├── Rhai Runtime   (in-process Rust embedded AST script · ~5-35 μs P50/event)
   │     ├── Python Runtime (resident QCAlgorithm stdio NDJSON worker · ~30-150 μs P50/event)
   │     └── In-Process ONNX Runtime (`ort 2.0`, zero-copy TensorRef inference in Rust)
   ├── DataCatalog (Snappy Apache Parquet + CSV/JSONL + L1/L2 + Auto Div/Split/Funding Sync + Live Recorder)
   │     ├── Public Fetchers (Binance Spot/Futures, Bybit V5, OKX V5, Yahoo Finance, Coinbase, Stooq)
   │     ├── Outbound SSRF Guard (blocks private/link-local/CGNAT/loopback IPs across redirects)
   │     └── LiveFeedRecorderManager (Vaulted Alpaca/Crypto WS -> rotating `LiveRecorded` Parquet)
   ├── Sub-Millisecond Event Engine (quantlab-engine)
   │     ├── IndicatorRegistry (22 O(1) Rust streaming indicators + BarConsolidator + ExchangeCalendar)
   │     ├── HistoryBuffer (per-symbol ring buffers up to 20k bars) & Dynamic Universe Selection
   │     ├── Multi-Currency PortfolioAccountant (base_currency, cash_balances, auto_fx_sweep, FX borrow carry)
   │     ├── MatchingEngine (Market/Limit/Stop/StopLimit/Trailing/Bracket-OCO, L2 VWAP walk, FIFO queue, Post-Only)
   │     ├── RiskGate & AlertDispatcher (daily loss, order-rate/cancel-ratio throttle, slippage guard, Kill Switch)
   │     ├── QuantBook Research + Cross-Sectional Factor Tearsheet (Pearson/Spearman IC, quantiles, turnover)
   │     ├── OptimizationJobManager (Rayon up to 5,000 trials, cooperative cancel, 10 Hz /ws/engine, DSR/PBO)
   │     ├── 7-Solver Portfolio Lab (EW, InvVol, Custom, MinVar, MaxSharpe, MinCVaR, HRP + Meta-Portfolio)
   │     └── 13-Venue Live & Paper Execution Manager (BrokerAdapter + 25ms WS drain + 15s REST reconcile)
   │           ├── LocalPaper (in-process L1/L2 matcher + reconcile-safe live perp funding settlement)
   │           ├── IBKR TWS / Gateway v157..176 Binary Socket (Single-Strategy & Multi-Sleeve Meta-Portfolio)
   │           └── Crypto & Equities (Binance Spot/USD-M Futures, Bybit V5, OKX V5, Alpaca Paper/Live)
   └── Persistence (SQLite WAL: backtests, optimizations, meta_portfolios, object_store, settings)
       + OS Keyring SecretVault (never writes API keys/secrets in plaintext to SQLite or frontend)
```

## 2. How Python `QCAlgorithm` Strategies Drive the Rust Engine

When you write a strategy in Python (`main.py`), **Python only expresses high-level signal and decision logic**, while **all heavy computation, data I/O, matching, optimization, ONNX inference, and live execution run natively in Rust**:

1. **Parquet Data & Event Loop (Rust)**: `quantlab-data` streams Snappy Parquet bars, ticks, and 5-level `OrderBookSnapshot` records with nanosecond timestamps, plus automatically synced splits, dividends, and 8h perpetual funding rates.
2. **22 Streaming Technical Indicators & ONNX (Rust)**: Calls such as `self.bb(...)`, `self.rsi(...)`, `self.macd(...)`, `self.vwap(...)`, or `self.onnx_bind(...)` register native Rust indicators and `ort` models inside `quantlab-core` / `quantlab-runtime`.
3. **OMS, Multi-Currency Accounting & Live Reconciliation (Rust)**: Order requests flow through centralized `RiskGate` checks, settle in each symbol's `quote_currency` (`PortfolioAccountant.cash_balances` with base-currency cache invariance `cash == sum_c cash_balances[c] * fx`), and route over `BrokerAdapter` venues with private WebSocket user-data streams, quiet-market 25 ms polling, and 15-second authoritative REST `reconcile()` recovery (including multi-sleeve IBKR Meta-Portfolios).

## 3. Async Optimization Queue & Cross-Sectional Factor Tearsheet

- **Cross-Sectional Factor Tearsheet (`POST /api/research/factor-tearsheet`)**: Mirrors `python/quantlab/factors.py` in native Rust across 6 built-in presets (`momentum_roc`, `mean_reversion_zscore`, `rsi`, `realized_volatility`, `volume_shock`, `vwap_deviation`), supporting single multi-symbol datasets or merged dataset baskets, average-tie Spearman Rank IC, `IC_IR`, t-stat, hit rate, `Q1..QN` cumulative & mean return curves, `QN - Q1` long-short equity, and turnover %.
- **Async Cancelable Optimization Queue (`/api/optimizations/jobs*`)**: `OptimizationJobManager` bounds concurrent background jobs (`2` workers), raises the async trial ceiling to `5,000` (keeping synchronous `POST /api/optimizations` at `200` for CLI compatibility), supports cooperative Rayon cancellation via `AtomicBool`, streams throttled (`<= 10 Hz`) `optimization_progress` frames over `/ws/engine`, and persists completed `OptimizationResult` payloads to SQLite WAL.

## 4. Security Architecture

QuantLab enforces a **4-layer localhost defense-in-depth model**:
1. Loopback-only binding (`127.0.0.1`) with strict `Host` validation against DNS rebinding.
2. Fetch Metadata, `Origin`, CSRF (`X-Requested-With`), and CSWSH guards; one-time startup bootstrap ticket (`GET /api/auth/bootstrap?ticket=...`).
3. Per-boot 256-bit capability token stored owner-only (`0600` / Windows SID ACL) in `data/.api_token`.
4. OS Keyring secret isolation, SHA-256 hash-locked CSP, SSRF IP blocking (`validate_outbound_ip`) across redirects, loopback-only IBKR sockets unless allowlisted, and explicit per-session live-trading arming (`arm_live_trading`).
