# QuantLab v2 Architecture Specification

QuantLab v2 replaces the legacy Python/LEAN (.NET/Docker) architecture with a **single-binary native Rust millisecond/sub-millisecond engine** and a **QuantConnect-style Web Workstation**.

## 1. System Topology

```
Browser (React 19 + CodeMirror 6 + Lightweight Charts v5)
   │  REST (/api/*) + WebSocket (/ws/engine, /ws/paper/:id)
   ▼
quantlab-server (Rust · Axum + Tokio, 127.0.0.1:8765)
   ├── StrategyProjectStore (strategies/workspace/*, zero hardcoded strategies)
   │     ├── Rhai Runtime   (in-process Rust embedded script · microsecond latency)
   │     └── Python Runtime (resident QCAlgorithm stdio IPC worker · sub-ms latency)
   ├── DataCatalog (Apache Parquet Snappy + CSV import/export + SQLite catalog + Synthetic Tick/Bar Generator)
   ├── Millisecond Event Engine (quantlab-engine)
   │     ├── IndicatorRegistry (O(1) Rust SMA/EMA/RSI/MACD/BB/ATR/VWAP)
   │     ├── RiskGate & Emergency Kill Switch (centralized outside strategy code)
   │     ├── MatchingEngine (Market/Limit/Stop/StopLimit, L1/L2 fills, slippage, commissions)
   │     ├── BacktestRunner + LatencyTracker (nanosecond Instant::now(), P50/P95/P99/P99.9 histograms)
   │     ├── Parallel Optimizer (Rayon multi-core Grid/Random + Walk-Forward IS/OOS)
   │     └── Live PaperEngineManager (configurable ms tick cadence + L2 book + pluggable Binance WS / IBKR adapters)
   └── Persistence (SQLite WAL: backtests, optimizations, object_store, risk defaults)
```

## 2. Dynamic Strategy Contract (Zero Hardcoding)

Every strategy lives as a multi-file folder in `strategies/workspace/<id>/`:
- `strategy.toml` — manifest (`name`, `language = "rhai" | "python"`, `entry_file`, `default_dataset`, `[parameters]`).
- `main.rhai` or `main.py` — plus arbitrary helper modules in the same folder.

### Rhai API (Microsecond Embedded Runtime)
Entrypoints: `initialize(ctx)`, `on_bar(ctx, bar)`, `on_tick(ctx, tick)`, `on_order_event(ctx, order)`.
Context methods: `param_str/int/float`, `state_set/get/str/int/float`, `sma/ema/rsi/bb/macd/atr/vwap`, `ind_ready/ind_value/ind_aux`, `set_holdings`, `market_order`, `limit_order`, `stop_order`, `liquidate`, `cancel_all`, `position_qty`, `is_invested`, `equity`, `cash`, `plot`, `log`, `store_get/set`.

### Python API (QuantConnect `QCAlgorithm` Style)
Subclass `QCAlgorithm` from `quantlab` (or `AlgorithmImports`):
Methods: `initialize()`, `on_data(data)`, `on_bar(bar)`, `on_tick(tick)`, `on_order_event(order)`, `self.get_parameter()`, `self.sma/ema/rsi/bb/macd/atr/vwap()`, `self.set_holdings()`, `self.market_order/limit_order/stop_order()`, `self.liquidate()`, `self.cancel_all()`, `self.portfolio[sym]`, `self.object_store.read/save()`, `self.plot()`, `self.log()`.
