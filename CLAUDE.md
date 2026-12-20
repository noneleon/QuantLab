# CLAUDE.md — QuantLab v2 Operating Rules

QuantLab v2 is a **self-hosted, local-first quantitative trading platform** powered by a
**native Rust millisecond/sub-millisecond engine** (`crates/`) and a **QuantConnect-style Web IDE & Workstation** (`web/`).

## Core Principles
1. **Zero hardcoded strategies.** All strategies are user-editable multi-file projects stored under `strategies/workspace/` (templates in `strategies/_templates/`), dynamically executed via:
   - **Rhai** embedded Rust scripting runtime (in-process, microsecond latency)
   - **Python** `QCAlgorithm`-compatible runtime (`runtime/python_worker.py`, persistent stdio NDJSON worker)
2. **No fabricated market performance.** Any synthetic benchmark dataset must remain tagged `provenance = "synthetic"` end to end.
3. **Centralized pre-trade risk gate & Kill Switch.** Strategy code never bypasses `quantlab_engine::risk::RiskGate`. Paper mode is always the default.
4. **Git safety.** Never run `git reset --hard`, `git clean -fd`, or force-push without explicit owner approval.

## Repository Layout
- `Cargo.toml` / `crates/` — Rust workspace (`quantlab-core`, `quantlab-data`, `quantlab-runtime`, `quantlab-engine`, `quantlab-server`)
- `runtime/python_worker.py` — Resident QuantConnect-style Python strategy bridge
- `strategies/_templates/` — Disk-based Rhai & Python starter templates
- `strategies/workspace/` — Active user strategy projects
- `web/` — React 19 + TypeScript + Vite + CodeMirror 6 + Lightweight Charts v5 Web Workstation
- `data/` — Local runtime SQLite databases and Snappy Parquet datasets (gitignored)

## Commands
- Full Rust tests: `cargo test --workspace`
- Build Web UI: `cd web && npm run build` (tests: `npm test`)
- One-click launch (Windows): `.\start.ps1` → serves API + Web UI on `http://127.0.0.1:8765`
