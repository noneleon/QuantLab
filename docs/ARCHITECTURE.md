# QuantLab v3.6.0 Architecture Specification

QuantLab v3.6.0 is a **single-binary native Rust sub-millisecond quantitative engine** paired with a **13-page React 19 + TypeScript Web Workstation** (including the dedicated **Options Lab & Volatility Surface** page), a **headless `quantlab` CLI**, and an offline **Python `quantlab-sdk` (`QuantBook`)**.

## 1. System Topology

```text
Browser (React 19 + TypeScript + CodeMirror 6 + Lightweight Charts v5 · Light & Dark Modes)
   │  REST (/api/*) + WebSocket (/ws/engine, /ws/paper/:id)
   ▼
quantlab-server (Rust · Axum + Tokio, http://127.0.0.1:8765)
   ├── StrategyProjectStore (strategies/workspace/*, 14 contract-tested starter templates)
   │     ├── Rhai Runtime   (in-process Rust embedded AST script · ~5-35 μs P50/event)
   │     ├── Python Runtime (resident QCAlgorithm Binary MsgPack / NDJSON + QLARW01 mmap worker)
   │     └── In-Process ONNX Runtime (`ort 2.0`, [1,F] & [1,T,F] RollingFeatureWindow multi-head inference)
   ├── DataCatalog (Single-File & Hive year=YYYY/month=MM Snappy Parquet Lake + CSV/JSONL + Live Recorder)
   │     ├── Public Fetchers (Binance, Bybit, OKX, Deribit, Yahoo, Polygon, Databento, Coinbase, IBKR)
   │     ├── Outbound SSRF Guard (blocks private/link-local/CGNAT/loopback IPs across redirects)
   │     └── LiveFeedRecorderManager (Vaulted Alpaca/Crypto WS -> rotating `LiveRecorded` Parquet)
   ├── Sub-Millisecond Event Engine (quantlab-engine)
   │     ├── IndicatorRegistry (22 O(1) Rust streaming indicators + BarConsolidator + ExchangeCalendar)
   │     ├── HistoryBuffer (per-symbol ring buffers up to 20k bars) & Dynamic Universe Selection
   │     ├── Multi-Currency PortfolioAccountant (OCC TIMS Portfolio Margin & Crypto Unified Cross-Margin)
   │     ├── MatchingEngine & ExecAlgoScheduler (TWAP/VWAP/POV/Iceberg/Almgren-Chriss IS, L2 VWAP, FIFO)
   │     ├── Options Kernel & AutoHedger (BSM/BAW/Halley-Brent, eSSVI/SABR surface, 2nd-order Greeks, Multi-Leg)
   │     ├── RiskGate & AlertDispatcher (VaR/CVaR, margin utilization/liq-distance, daily loss, Kill Switch)
   │     ├── QuantBook Research + Factor Tearsheet + Black-Litterman & Tax/Borrow Equity Basket Optimizer
   │     ├── OptimizationJobManager (Grid/Random/LHS/TPE/NSGA-II Pareto, CPCV, DSR/PBO, AUM Capacity Curve)
   │     ├── 7-Solver Portfolio Lab & Online Regime/Drawdown Meta-Portfolio Sleeve Allocator
   │     └── 15-Venue Live & Paper Execution Manager (Multiplexed WS Order Entry + DMS + 15s REST reconcile)
   └── Persistence (SQLite WAL: backtests, optimizations, meta_portfolios, live_sessions, oms_audit_chain)
       + OS Keyring SecretVault (never writes API keys/secrets in plaintext to SQLite or frontend)
```

## 2. How Python `QCAlgorithm` Strategies Drive the Rust Engine

When you write a strategy in Python (`main.py`), **Python only expresses high-level signal and decision logic**, while **all heavy computation, data I/O, matching, optimization, ONNX inference, and live execution run natively in Rust**:

1. **Parquet Data & Event Loop (Rust)**: `quantlab-data` streams single-file or Hive-partitioned (`year=YYYY/month=MM`) Snappy Parquet bars, ticks, and `OrderBookSnapshot` records with nanosecond timestamps, plus automatically synced splits, dividends, SEC EDGAR PIT fundamentals, and 8h perpetual funding rates.
2. **22 Streaming Technical Indicators & `[1, T, F]` ONNX (Rust)**: Calls such as `self.bb(...)`, `self.rsi(...)`, `self.macd(...)`, `self.vwap(...)`, or `self.onnx_bind(..., seq_len=4)` register native Rust indicators and `ort` sequence models inside `quantlab-core` / `quantlab-runtime`, while historical windows export via zero-text-formatting `QLARW01` `mmap` buffers.
3. **OMS, Unified Cross-Margin & Multiplexed WS Order Routing (Rust)**: Order requests flow through centralized `RiskGate` checks, compute margin under `RegTStandard`, `PortfolioMarginTims`, or `CryptoUnifiedCrossMargin`, and route over multiplexed WebSocket order-entry channels (with transparent REST fallback, `cancel_on_disconnect` Dead-Man's-Switch heartbeats, and 15-second authoritative REST `reconcile()` recovery).

## 3. Async Optimization Queue & Cross-Sectional Factor Tearsheet

- **Cross-Sectional Factor Tearsheet (`POST /api/research/factor-tearsheet`)**: Evaluates 15 built-in streaming & Barra equity factors with winsorization, OLS `Sector + ln(MarketCap) + Beta` neutralization, composite synthesis, Fama-MacBeth Newey-West t-stats, Spearman Rank IC, `Q1..QN` cumulative curves, and turnover %.
- **Async Cancelable Optimization Queue (`/api/optimizations/jobs*`)**: Supports `Grid`, `Random`, `LatinHypercube`, `BayesianTpe`, and `Nsga2` (Deb et al. 2002 fast non-dominated sorting + crowding distance 2D Pareto frontier), `CombinatorialPurgedCv` (CPCV), cooperative Rayon cancellation up to `5,000` trials, and 10 Hz `/ws/engine` progress streaming.

## 4. Security Architecture

QuantLab enforces a **4-layer localhost defense-in-depth model**:
1. Loopback-only binding (`127.0.0.1`) with strict `Host` validation against DNS rebinding.
2. Fetch Metadata, `Origin`, CSRF (`X-Requested-With`), and CSWSH guards; one-time startup bootstrap ticket (`GET /api/auth/bootstrap?ticket=...`).
3. Per-boot 256-bit capability token stored owner-only (`0600` / Windows SID ACL) in `data/.api_token`.
4. OS Keyring secret isolation, SHA-256 hash-locked CSP, SSRF IP blocking (`validate_outbound_ip`) across redirects, loopback-only IBKR sockets unless allowlisted, and explicit per-session live-trading arming (`arm_live_trading`).

## 5. v3.4.0 Hardening, Multi-Venue, Global Markets & Scaling

- **Unified `LiveSessionEngine` & SQLite WAL Recovery (`crates/quantlab-engine/src/paper/`, `crates/quantlab-server/src/db.rs`)**: Single canonical async session loop and pre-trade dispatcher persisting `live_sessions`, `oms_order_journal`, and `algo_parent_snapshots` in SQLite WAL for crash-safe startup reconciliation.
- **Multi-Venue Execution & Continuous Futures (`brokers/multi_venue.rs`, `quantlab-data/src/continuous.rs`)**: `MultiVenueAdapter` routes `symbol@VENUE` / `extra_venues` under one shared `PortfolioAccountant` and `RiskGate`; K-way min-heap merging synchronizes `auxiliary_datasets`; `build_continuous_futures_dataset` stitches contracts cleanly.
- **Global Microstructure, Tax-Lots & DRIP (`calendar.rs`, `contracts.rs`, `portfolio.rs`, `matching/`)**: `Hkex`, `SseSzse`, `Lse`, and `Tse` calendars, China A-Share & HKEX rules, `FIFO`/`LIFO`/`HIFO` tax-lots + 30-day Wash-Sale carryforward, Ex/Pay-Date `DRIP`, and live FX cross oracle updates.
- **Out-of-Core Streaming Parquet Replay & `PythonWorkerPool` (`quantlab-data/src/io/`, `quantlab-runtime/src/python_runtime.rs`)**: Bounded-memory `StreamingParquetEventIter` + `KWayStreamingEventIter` and reusable `PythonWorkerPool` (`op: "reset"`).

## 6. v3.5.0 Institutional Parity, PIT Data, Tail Risk, CPCV & Live Ops

- **Unified Meta-Portfolio WAL Recovery, `amend_order`, SOR & Deribit/IBKR Options**: `PersistedLiveConfig` (`Single`/`MetaPortfolio`), queue-preserving `amend_order`, `VenueRateLimiter`, `SmartOrderRouter` (`venue="SMART"`), `DeribitAdapter`, and live IBKR option-chain polling.
- **10Y PIT SEC EDGAR, Polygon/Databento & L2 Realism**: `POST /api/datasets/{name}/fundamentals/sync-edgar`, Polygon & Databento connectors, `strict_trade_queue_depletion`, `maker_adverse_selection_bps`, and maker markout curves.
- **Covariance Optimization, Tail-Risk Gating, CPCV & Tamper-Evident Audit**: `LedoitWolf`/`BarraFactor` covariance, `VaR_99`/`CVaR_99` & sector caps, `CombinatorialPurgedCv`, OpenMetrics `/api/metrics`, and SHA-256 `oms_audit_chain`.

## 7. v3.6.0 WS Order Entry, eSSVI/SABR & Cross-Margin, Dynamic Portfolio, Binary IPC, Sequence ONNX & Hive Lake

- **Multiplexed WS Order Entry, DMS, Deribit L2/Combo, Almgren-Chriss `IS` & `< 1,200` LOC Decomposition (#54)**: Persistent outbound WS order channels across Binance, Bybit V5, OKX V5, and Deribit JSON-RPC with transparent REST fallback, exchange `cancel_on_disconnect` (`DMS`) heartbeats, native Deribit public L2/combo routing, unified `L2DiffDepthSynchronizer` across Binance/OKX/Deribit/Bybit, latency-aware `SmartOrderRouter`, Almgren-Chriss `ImplementationShortfall` (`sinh` trajectory + adaptive realized-vol/VPIN recompute), and modular `paper/*` + `adapters/*` decomposition.
- **Arbitrage-Free `eSSVI`/`SABR` Surface, 2nd-Order Greeks, Multi-Leg `AutoHedger` & Unified Cross-Margin (#55)**: Gatheral-Jacquier `eSSVI` + Hagan `SABR` calibration (`POST /api/options/surface-calibrate`) with calendar/Breeden-Litzenberger butterfly arbitrage verification, `Vanna`/`Volga`/`Charm`/`Veta` aggregation, 2x2 Cramers-rule `DeltaGamma`/`DeltaVega`/`DeltaGammaVega` `AutoHedger`, and `MarginModel::{RegTStandard, PortfolioMarginTims, CryptoUnifiedCrossMargin}` with `RiskGate` utilization and liquidation-distance caps.
- **Online Meta-Portfolio Sleeve Allocator, Black-Litterman & Tax/Borrow Basket Optimizer, `NSGA-II` & AUM Capacity (#56)**: `DynamicSleeveAllocator` (`RollingHrp`, `RollingInverseVol`, `FractionalKelly`, sleeve drawdown throttle/halt, calm/stressed volatility regime scaling), He-Litterman `BlackLittermanView` posterior blending + short-borrow/STCG/LTCG/wash-sale penalties in `optimize_equity_basket`, `OptimizationMethod::Nsga2` 2D Pareto frontier, and Almgren square-root AUM capacity decay (`POST /api/backtests/{id}/capacity-curve`).
- **Binary MsgPack + `QLARW01` `mmap` Python IPC, `[1, T, F]` Sequence ONNX, Hive Parquet Lake & Modular Web UI (#57)**: Length-prefixed binary `MsgPack` wire codec (`msgpack_wire.rs`) + 8-byte-aligned `QLARW01` `mmap` columnar `HistoryBuffer` export, `OnnxModelRegistry::predict_tensor` + `RollingFeatureWindow` `[1, seq_len, features]` multi-head inference (`onnx_sequence_alpha_rhai`), `year=YYYY/month=MM` Hive-partitioned Parquet datasets with O(1) partition append and `[start_ts_ns, end_ts_ns]` partition pruning (`quantlab-data/src/{io,catalog}/*`), and `< 1,200` LOC modularization across the entire `web/src/` workstation.


