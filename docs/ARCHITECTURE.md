# QuantLab v2.4 Architecture Specification

QuantLab v2.4 is a **single-binary native Rust microsecond/millisecond quantitative engine** paired with a **QuantConnect-style English Web Workstation** (supporting Light & Dark themes).

## 1. System Topology

```text
Browser (React 19 + TypeScript + CodeMirror 6 + Lightweight Charts v5 · Light & Dark Modes)
   │  REST (/api/*) + WebSocket (/ws/engine, /ws/paper/:id)
   ▼
quantlab-server (Rust · Axum + Tokio, http://127.0.0.1:8765)
   ├── StrategyProjectStore (strategies/workspace/*, zero hardcoded strategies)
   │     ├── Rhai Runtime   (in-process Rust embedded AST script · ~5 μs P50 latency)
   │     └── Python Runtime (resident QCAlgorithm stdio NDJSON worker · ~35 μs P50 latency)
   ├── DataCatalog (Snappy Apache Parquet + CSV I/O + Public Fetchers + IBKR Historical + Resampler)
   ├── Millisecond Event Engine (quantlab-engine)
   │     ├── IndicatorRegistry (21 O(1) Rust streaming indicators + BarConsolidator)
   │     ├── RiskGate & Emergency Kill Switch (centralized outside strategy code)
   │     ├── MatchingEngine (Market/Limit/Stop/StopLimit/TrailingStop/Bracket-OCO, L1/L2 fills)
   │     ├── BacktestRunner + LatencyTracker (nanosecond Instant::now(), P50/P95/P99/P99.9 histograms)
   │     ├── QuantBook Research + Monte Carlo (1,000x bootstrap) + Portfolio Lab (Risk-Parity)
   │     ├── Parallel Optimizer (Rayon multi-core Grid/Random + 2D Heatmap + Walk-Forward IS/OOS)
   │     └── Live & Paper Execution Manager
   │           ├── LocalPaper (in-process L1/L2 matcher + Sim Tick or Binance Vision WS)
   │           └── Native Rust IBKR TWS / IB Gateway v157..176 Binary TCP Socket (Paper 7497/4002 & Armed Live 7496/4001)
   └── Persistence (SQLite WAL: backtests, optimizations, object_store, risk & IBKR defaults)
```

## 2. How Python `QCAlgorithm` Strategies Drive the Rust Engine

When you write a strategy in Python (`main.py`), **Python only expresses your high-level signal/decision logic (`initialize` and `on_data` / `on_bar` / `on_tick`)**, while **100% of the heavy computation, technical indicators, data I/O, order matching, analytics, optimization, and live IBKR execution run natively in Rust**:

1. **Parquet Data & Event Loop (Rust)**: `quantlab-data` streams Snappy Parquet bars/ticks in Rust with nanosecond timestamps.
2. **21 Streaming Technical Indicators (Rust $O(1)$)**: Calling `self.bb(sym, 20, 2.0)`, `self.rsi(sym, 14)`, `self.macd(...)`, or `self.adx(...)` inside Python registers a native Rust indicator in `quantlab-core::IndicatorRegistry`. Rust updates every indicator in $O(1)$ time on every tick/bar and hydrates the ready values into your Python handle (`self.bb_ind.upper_band.value`).
3. **Order Matching, Risk Gate & Tearsheet Analytics (Rust)**: Calling `self.set_holdings(...)`, `self.bracket_order(...)`, or `self.trailing_stop_order(...)` emits compact action structs over the persistent stdio NDJSON pipe back to `quantlab-engine`, where Rust enforces `RiskGate`, simulates slippage/fees (or routes real binary `PLACE_ORDER` frames to IBKR TWS/Gateway!), computes Sharpe/Sortino/Alpha/Beta/VaR/CVaR/Round-Trips/Monte Carlo, and runs multi-process Rayon parameter optimization across CPU cores.
