# AGENTS.md — QuantLab v3.6.0 Engineering & Safety Rules

QuantLab v3.6.0 is a **100% self-hosted, local-first quantitative trading workstation** powered by a
**native Rust microsecond/millisecond engine** (`crates/`), a **headless CLI** (`quantlab-cli`), an **offline Python SDK** (`python/quantlab`), and an **institutional English Web IDE & Workstation** (`web/`) with full Light & Dark Mode support.

## Core Principles
1. **Zero hardcoded strategies.** Every strategy is a user-editable multi-file project stored under `strategies/workspace/<project_id>/` (starter templates in `strategies/_templates/`), dynamically executed via:
   - **Rhai** embedded Rust scripting runtime (in-process, ~5 us P50 latency)
   - **Python `QCAlgorithm`** runtime (`runtime/python_worker.py`, persistent binary MsgPack / NDJSON IPC bridge with `QLARW01` `mmap` history and causal micro-batching, ~25 us P50 latency — full access to all Rust indicators, sequence `[1, T, F]` ONNX, backtester, Rayon/CPCV/NSGA-II optimizer, portfolio combiner, and multi-broker live execution)
2. **Strict data provenance & Point-in-Time (PIT) honesty.** Synthetic benchmark datasets must remain tagged `provenance = "synthetic"` (`Synthetic Sim`) end to end and are never conflated with `Real Historical` market data; SEC EDGAR XBRL fundamentals and historical market prices must remain strictly causal (`ts_ns <= filing_ts_ns`) with zero lookahead bias.
3. **Centralized pre-trade risk gate, tamper-evident audit & live trading locks.** Strategy code and manual order tickets never bypass `quantlab_engine::risk::RiskGate` (including covariance/delta-gamma `VaR_99`/`CVaR_99`, portfolio beta, PIT GICS sector caps, and `PortfolioMarginTims` / `CryptoUnifiedCrossMargin` utilization & liquidation-distance limits) or the append-only SHA-256 `oms_audit_chain`. Local Paper is the safe default venue; `IBKR Paper` enforces `DU*`/`DF*` paper account isolation, and live real-money venues (`IBKR Live`, `Binance Live`, `Bybit Live`, `OKX Live`, `Deribit Live`, `Alpaca Live`) enforce per-session operator arming (`arm_live_trading`).
4. **Pure-English repository policy.** All GitHub repository content — source code, comments, commit messages, Issues, Pull Requests, and Markdown documentation — must be written strictly in pure English with zero CJK characters.
5. **Git safety.** Never run destructive git commands (`git reset --hard`, `git clean -fd`, force-push) without explicit owner approval.

## Repository Layout
- `Cargo.toml` / `crates/` — 6-crate Rust workspace (`quantlab-core`, `quantlab-data`, `quantlab-runtime`, `quantlab-engine`, `quantlab-server`, `quantlab-cli`)
- `runtime/python_worker.py` — Resident QuantConnect-compatible Python `QCAlgorithm` worker bridged to the Rust engine
- `python/` — Offline `quantlab` Python SDK (`QuantBook`, `QLARW01` `mmap` / Hive Parquet reader, factor analytics, and portfolio helpers, version `3.6.0`)
- `strategies/_templates/` — Disk-based Rhai & Python starter templates
- `strategies/workspace/` — Active user strategy projects (gitignored local workspace)
- `web/` — React 19 + TypeScript + Vite + CodeMirror 6 + TradingView Lightweight Charts v5 Web Workstation
- `docs/` — `USER_MANUAL.md`, `ARCHITECTURE.md`, and `QUANTCONNECT_PARITY.md`
- `data/` — Local runtime SQLite WAL databases and single-file / Hive-partitioned (`year=YYYY/month=MM`) Snappy Apache Parquet datasets (gitignored)

## Common Commands
- Full Rust test suite (including E2E broker, EDGAR PIT, RiskGate, and Mock IBKR TWS v176 protocol tests): `cargo test --workspace`
- Python SDK test suite: `python3 -m unittest discover -s python/tests -v`
- Build & test Web UI: `npm --prefix web run typecheck && npm --prefix web test && npm --prefix web run build`
- One-click launch (Windows PowerShell): `.\start.ps1` -> serves API + Web UI on `http://127.0.0.1:8765`
