# QuantLab v3.5.0 Architecture Specification

QuantLab v3.5.0 is a **single-binary native Rust sub-millisecond quantitative engine** paired with a **13-page React 19 + TypeScript Web Workstation** (including the dedicated **Options Lab & Volatility Surface** page), a **headless `quantlab` CLI**, and an offline **Python `quantlab-sdk` (`QuantBook`)**.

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

## 5. v3.4.0 Hardening, Multi-Venue, Global Markets & Scaling

- **Unified `LiveSessionEngine` & SQLite WAL Recovery (`crates/quantlab-engine/src/paper/`, `crates/quantlab-server/src/db.rs`)**: Single canonical async session loop and pre-trade dispatcher across `LocalPaper`, `IBKR`, `Alpaca`, `Binance`, `Bybit`, `OKX`, and `Meta-Portfolio`, persisting `live_sessions`, `oms_order_journal`, and `algo_parent_snapshots` in SQLite WAL for crash-safe startup reconciliation (`GET /api/paper/persisted`, `POST /api/paper/{id}/resume`, `POST /api/paper/{id}/flatten-orphans`).
- **Multi-Venue Execution & Continuous Futures (`brokers/multi_venue.rs`, `quantlab-data/src/continuous.rs`)**: `MultiVenueAdapter` routes `symbol@VENUE` / `extra_venues` under one shared `PortfolioAccountant` and `RiskGate`. K-way min-heap merging (`merge_event_streams_kway` / `KWayStreamingEventIter`) synchronizes primary + `auxiliary_datasets` deterministically. `build_continuous_futures_dataset` stitches contracts with `PanamaAdditive`, `RatioMultiplicative`, or `Unadjusted + FuturesRoll` continuity.
- **Global Microstructure, Tax-Lots & DRIP (`calendar.rs`, `contracts.rs`, `portfolio.rs`, `matching.rs`)**: Adds `Hkex`, `SseSzse`, `Lse`, and `Tse` calendars with intraday lunch breaks, China A-Share `T+1` sell lock, 100-share buy board lots & price-limit cages, HKEX dynamic tick table & fees, `TaxLotMethod::{AverageCost, Fifo, Lifo, Hifo}` with ST/LT tracking and 30-day Wash-Sale carryforward, Ex/Pay-Date `dividend_receivable` + withholding tax + `enable_drip`, and live FX cross oracle updates.
- **Out-of-Core Streaming Parquet Replay & `PythonWorkerPool` (`quantlab-data/src/io.rs`, `quantlab-runtime/src/python_runtime.rs`, `runtime/python_worker.py`)**: `StreamingParquetEventIter` reads one Arrow `RecordBatch` at a time via a bounded 2-batch prefetch channel (`sync_channel(2)`) and composes with `KWayStreamingEventIter` and `run_backtest_stream` for bounded-memory replay (`--streaming` or `> streaming_threshold_rows`). `PythonWorkerPool` reuses resident workers across Rayon optimization trials via fast `op: "reset"` and supports causal early-flushing `op: "batch_events"` micro-batching.

## 6. v3.5.0 Institutional Parity, PIT Data, Tail Risk, CPCV & Live Ops

- **Unified Meta-Portfolio WAL Recovery, `amend_order`, SOR & Deribit/IBKR Options (`paper/`, `brokers/{deribit,multi_venue,ibkr_adapter}.rs`, `http.rs`)**: `PersistedLiveConfig` (`Single`/`MetaPortfolio`) folds multi-sleeve Meta-Portfolios into `run_unified_session` with full SQLite WAL recovery. Adds queue-preserving `amend_order`, per-venue `VenueRateLimiter` with `HTTP 429`/`418` backoff, fee- & depth-aware `SmartOrderRouter` (`venue="SMART"`), `DeribitTestnet`/`DeribitLive` execution adapter, and live `fetch_ibkr_option_chain` polling.
- **Monolith Decomposition, 10Y PIT SEC EDGAR, Polygon/Databento & L2 Realism (`matching/`, `routes/`, `edgar.rs`, `adapters.rs`, `hft_lab.rs`)**: Splits `matching.rs` and `routes.rs` into focused submodules. Adds `POST /api/datasets/{name}/fundamentals/sync-edgar`, `POST /api/datasets/{name}/query` (`StreamingParquetEventIter`-backed), Polygon & Databento connectors, `L2DiffDepthSynchronizer`, `strict_trade_queue_depletion`, `cancel_queue_position_ratio`, `maker_adverse_selection_bps`, and 1s/5s/30s maker markout curves.
- **Covariance Optimization, Tail-Risk Gating & `AutoHedger` (`equity_opt.rs`, `risk.rs`, `analytics.rs`, `auto_hedger.rs`)**: Adds `CovarianceModel::{Diagonal, LedoitWolf, BarraFactor}`, parametric covariance + delta-gamma `VaR_99`/`CVaR_99`, beta & sector net exposure `RiskGate` limits, and `AutoHedger` (`DeltaNeutral`, `BetaNeutral`, `DeltaAndBeta`) with `pending_hedge_qty` deduplication across backtest and live sessions.
- **Causal Python Micro-Batching, CPCV, Streaming Optimizer & Tamper-Evident Audit (`backtest.rs`, `optimizer.rs`, `optimizer_jobs.rs`, `live_ops.rs`, `db.rs`)**: Replaces coarse micro-batch bailouts with causal trigger-boundary prediction, adds `WalkForwardMode::CombinatorialPurgedCv` (`purge_bars`, `embargo_pct`, P10/Median/P90) and `run_optimization_streaming`, persists `last_eod_summary_date` & `SessionSchedulePolicy`, exposes `GET /api/metrics` (OpenMetrics/Prometheus), and records an append-only SHA-256 `oms_audit_chain` (`GET /api/paper/{id}/audit-export`).

