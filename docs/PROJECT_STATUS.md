# Project Status

**Current phase:** Platform core through Phase 8 implemented; QuantConnect local parity expanded (Object Store, IDE ops, backtest logs, research indicators); Phase 9 hardening & real-gateway IBKR paper verification in progress.
**Last change:** CHANGE-0077 (2026-12-05)
**Overall health:** Native and Docker LEAN launchers both verified on the owner's Windows 11 PC (CHANGE-0053, CHANGE-0063). First real TWS 10.39 paper-login check passed (CHANGE-0070); IBKR minute history + quote-bars support implemented (CHANGE-0071, CHANGE-0072), Python SDK extended with optimization and backtest evaluation (CHANGE-0073), split-aware jump validation and interrupted backtest recovery added (CHANGE-0074), QuantConnect-parity Object Store (`OBJ-001`), IDE delete/rename/clone/diff, parsed backtest logs (`KI-0016`) and QuantBook-style research indicators (`RES-002`) added (CHANGE-0075), strictly read-only Live Trading Console (`/live`, `/live/orders/:id`, `GET /api/live/*`) plus read-only live CLI inspection added (CHANGE-0076), and the Web UI redesigned into a modern QuantConnect-style dark-first workstation with light theme toggle, grouped icon nav rail, `Ctrl+K` top command bar, and dark-themed charts/CodeMirror IDE (CHANGE-0077). Live trading remains off by default and unverified against a real gateway (KI-0095).

## Phase progress
| Phase | Name | Status |
|---|---|---|
| 0 | Repository & architecture audit | DONE — approved by owner 2026-11-06 |
| 1 | Core infrastructure + M1 | DONE — core, engine (Docker + native verified), strategies, backtests (incl. interrupted recovery), analytics, CLI, API/WS |
| 2 | Market data & research | DONE (except RES-003 blocked) — catalog, validation (incl. split-aware jump check & quote bars), corporate actions, Tiingo (verified), LEAN export (trade + quote bars), research API, JupyterLab, web UI |
| 2f | Market-data migration (Tiingo → IBKR) | IN PROGRESS — slices A + B done (IBKR minute history verified on TWS paper login, CHANGE-0071; quote bars golden/unit-tested, real gateway quote fetch pending KI-0109); C in Phase 5 |
| 3 | Backtesting depth | DONE — charts, benchmark, HTML report, `quantlab_lean` + execution models (verified on Docker), templates, editor, golden suite, native launcher & C# (verified) |
| 4 | Optimization | DONE — grid/random/Optuna TPE, walk-forward, robustness, DSR/PBO, UI views, lifecycle gates, notebook promotion, Python SDK (`lab.optimize`, CHANGE-0073) |
| 5 | Portfolio & paper | IN PROGRESS — OMS (incl. modify/trailing/bracket/OCO), central risk gate (incl. stop policy, T+1 settlement, reference limits), kill switch, paper broker, IBKR paper adapter (partly verified on TWS paper login, CHANGE-0070), supervisor, LEAN gateway brokerage (verified on real LEAN), web console; remaining: fuller IBKR paper order-type/reconcile checks (KI-0075) |
| 6 | Live | IMPLEMENTED on a fake client only, off by default (DEC-0042); read-only Live Trading Console & CLI inspection added (CHANGE-0076). Do not activate before a paper-login run (KI-0095) |
| 7 | Advanced | IN PROGRESS — BT-009, PORT-005, RISK-007, ML-001..007 (PyTorch, open feature sets/labels/models), EXT-001 (plugins), SDK-001 (Python SDK incl. optimization), DATA-023 done; DATA-014/015 and BRK-006 need external data or accounts |
| 8 | AI | IN PROGRESS — AI-001..005, SEC-005 done; real providers unverified (KI-0086) |
| 9 | Hardening | IN PROGRESS — OPS-004/005, SEC-004 implemented; per-run performance history & security audit pending |

## What exists
- Project memory: `CLAUDE.md`, `docs/*`, `.claude/commands`, `.claude/agents`.
- `src/quantlab/core/`: `paths.py` (CORE-005), `config.py` (CORE-002), `logging.py` (CORE-003), `db.py` + `migrations/`
  (CORE-004), `audit.py` (CORE-010), `ids.py`/`clock.py` (CORE-006 partial), `secret_store.py` (SEC-001).
- `src/quantlab/engine/`: EngineAdapter protocol (ENG-001), LEAN config builder (ENG-004), result parser (ENG-005),
  Docker launcher + probe (ENG-002/006) — **not yet run against real LEAN** (KI-0002).
- `src/quantlab/strategies/` (STR-001..003), `src/quantlab/backtest/` (BT-001..003), `src/quantlab/analytics/` (AN-001
  partial), `src/quantlab/migrations/` (0001 audit, 0002 strategies/backtests). Example: `strategies/examples/sma_crossover`.
- `quantlab` CLI (`src/quantlab/cli/`), local read-only API (`src/quantlab/api/`), composition root `src/quantlab/bootstrap.py`.
- `src/quantlab/data/` (DATA-001..007, 016): `quantlab data create/import/list/show/head/export`, `GET /api/datasets`; LEAN export (DATA-009) and `quantlab backtest run --dataset`.
- `src/quantlab/research/` (RES-001/002) + `analytics/statistics.py` (RES-004): `quantlab research`, notebook API.
- `web/` (UI-001/002/004/008): React UI served by `quantlab serve` (token URL printed at start).
- Packaging: `pyproject.toml` + `uv.lock`, Python 3.11 (CORE-001). CI: `.github/workflows/ci.yml` (MEM-004, green on ubuntu + windows).
- `tools/env_check.py` environment probe.
- Tests: last full suite 1149 Python (CHANGE-0067); CHANGE-0072..0074 verified 598 Python tests across all affected suites + 45 web tests + `ruff` / `mypy --strict` / 7 import-linter contracts + `vite build`.
- PR noneleon/Quantlab#1 open from this branch (opened by owner).

## Decisions
All DEC-0002..0012 ACCEPTED (DEC-0007 = Option A gateway brokerage; can be revisited before Phase 5).

## Environment notes
Dev container: Linux, Python 3.11.15 via uv, Docker client without daemon, no .NET — LEAN cannot run here.
Owner's Windows 11 PC probed 2026-11-09 (CHANGE-0053): real LEAN runs natively there; Docker launcher verified 2026-11-10 (CHANGE-0063). IB Gateway has never been reachable, so all IBKR paths remain unverified.
