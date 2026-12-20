# AGENTS.md — QuantLab v2.4 Engineering & Safety Rules

QuantLab v2.4 is a **100% self-hosted, local-first quantitative trading workstation** powered by a
**native Rust microsecond/millisecond engine** (`crates/`) and an **institutional English Web IDE & Workstation** (`web/`) with full Light & Dark Mode support.

## Core Principles
1. **Zero hardcoded strategies.** Every strategy is a user-editable multi-file project stored under `strategies/workspace/<project_id>/` (starter templates in `strategies/_templates/`), dynamically executed via:
   - **Rhai** embedded Rust scripting runtime (in-process, ~5 μs P50 latency)
   - **Python `QCAlgorithm`** runtime (`runtime/python_worker.py`, persistent stdio NDJSON IPC bridge, ~35 μs P50 latency — full access to all Rust indicators, backtester, Rayon optimizer, portfolio combiner, and IBKR live execution!)
2. **Strict data provenance honesty.** Synthetic benchmark datasets must remain tagged `provenance = "synthetic"` (`Synthetic Sim`) end to end and are never conflated with `Real Historical` market data.
3. **Centralized pre-trade risk gate & live trading locks.** Strategy code and manual order tickets never bypass `quantlab_engine::risk::RiskGate`. Local Paper is the safe default venue; `IBKR Paper` enforces `DU*`/`DF*` paper account isolation, and `IBKR Live` enforces non-paper ports, explicit `U*` live account verification, and per-session operator arming (`arm_live_trading`).
4. **Git safety.** Never run destructive git commands (`git reset --hard`, `git clean -fd`, force-push) without explicit owner approval.

## Repository Layout
- `Cargo.toml` / `crates/` — Rust workspace (`quantlab-core`, `quantlab-data`, `quantlab-runtime`, `quantlab-engine`, `quantlab-server`)
- `runtime/python_worker.py` — Resident QuantConnect-compatible Python `QCAlgorithm` worker bridged to the Rust engine
- `strategies/_templates/` — Disk-based Rhai & Python starter templates
- `strategies/workspace/` — Active user strategy projects (gitignored local workspace)
- `web/` — React 19 + TypeScript + Vite + CodeMirror 6 + TradingView Lightweight Charts v5 Web Workstation
- `docs/` — `USER_MANUAL.md`, `ARCHITECTURE.md`, and `QUANTCONNECT_PARITY.md`
- `data/` — Local runtime SQLite databases and Snappy Apache Parquet datasets (gitignored)

## Common Commands
- Full Rust test suite (including Mock IBKR TWS v176 protocol tests): `cargo test --workspace`
- Build & test Web UI: `cd web && npm test && npm run build`
- One-click launch (Windows PowerShell): `.\start.ps1` → serves API + Web UI on `http://127.0.0.1:8765`
