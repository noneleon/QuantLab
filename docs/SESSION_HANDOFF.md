# Session Handoff

**Last session:** 2026-12-05 · local branch `claude/local-development` (git initialised locally, no remote) · CHANGE-0077

## Latest session (owner's Windows PC)
- **CHANGE-0077 (Modern QuantConnect-style Web UI redesign, `UI-001`, strict CSP preserved):**
  - Replaced bare wireframe CSS with a self-hosted dark-first institutional obsidian/slate design system (`web/src/styles.css`, `web/src/theme.ts`) with Dark/Light switcher (`localStorage`), grouped 5-section sidebar with inline geometric SVG icons (`web/src/components/Icons.tsx`), sticky frosted top command bar (`Ctrl+K` search, mode pill, `+ New Run`, theme toggle), redesigned Dashboard hero & 2-column grid, and theme-synced TradingView Lightweight Charts + CodeMirror 6 dark syntax highlighting inside the Shadow DOM.
  - Verified: `tsc --noEmit` clean, `vitest run` 47 passed (7 files), `vite build` OK (`web/dist` rebuilt), `test_repo_hygiene.py` 1 passed.
- **CHANGE-0076 (Read-only Live Trading Console & live CLI inspection, `LIVE-003`, `LIVE-004`, `UI-006`, `DEC-0042` unchanged):**
  - **Read-only Live Service & Bootstrap facades:** `LiveService.preflight()` (offline gates + unacknowledged anomalies, zero broker contact), `LiveService.events()`, `recent_events()`, `unacknowledged_anomalies()`, plus brokerless `AppContext` read-only methods (`live_preflight`, `live_limits_status`, `live_portfolio`, `live_orders`, `live_order`, `live_events`, `live_anomalies`, `live_working_orders_count`, `read_live_heartbeat`).
  - **Read-only Live API (`GET /api/live/*`):** Added `/api/live/{overview,preflight,portfolio,orders,orders/{order_id},events,supervisor}` with recursive `_scrub_live_account` masking and cross-account isolation; zero live write endpoints added (`DEC-0042` preserved).
  - **Read-only Live CLI:** Added `quantlab live preflight [--json]`, `quantlab live orders [--limit N] [--json]`, `quantlab live events [--limit N] [--json]`, and `quantlab live check --json`.
  - **Live Trading Console UI (`web/src/pages/Live.tsx`):** Upgraded `/live` + added `/live/orders/:id` with active/inactive real-money banner, engage-only kill switch, live supervisor heartbeat, anomaly alerts, offline pre-flight checklist, confirmed live portfolio & positions, live orders/detail, live risk limits, append-only events timeline, and CLI reference.
  - **Trading-safety review (2 passes):** Fixed 2 MAJOR (recursive account masking across all `/api/live/*` responses) + 1 MINOR (`working_orders_count` counting all `WORKING | {PENDING_SUBMIT}` orders regardless of `order_limit`) with regression tests; Pass 2 cleared with 0 findings across all 7 criteria.
- **CHANGE-0075 (QuantConnect local parity, DEC-0046):**
  - **Persistent Object Store (`OBJ-001`):** `src/quantlab/core/object_store.py`, `QUANTLAB_HOME/object_store/` mounted/wired as LEAN's `object-store-root` (Docker + native), `quantlab object-store list|put|get|delete`, `lab.object_store`, `qr.object_store`, read-only `GET /api/object-store[/{key}]`.
  - **IDE & Strategy Management (`UI-003`, `STR-001/002`, `KI-0054`):** file `delete` & `rename` (sha256 conflict-checked, `entry_file` protected, audited), strategy `clone` (`quantlab strategy clone`, `POST /api/strategies/{name}/clone`, `lab.strategies.clone`, Strategy Library Clone button), snapshot `diff` (`quantlab strategy diff`), Editor Rename/Delete buttons.
  - **Backtest Logs (`KI-0016`, `ENG-005`, `UI-002`):** `src/quantlab/engine/logs.py` (`parse_engine_log`), `BacktestService.logs`, `quantlab backtest logs`, `GET /api/backtests/{id}/logs`, `run.logs()`, tabbed Logs viewer on `BacktestDetailPage`.
  - **Research Indicators (`RES-002`):** `src/quantlab/analytics/indicators.py` (11 causal built-in indicators) exposed on `Research.indicator()` / `Research.indicators()`.
- **CHANGE-0072..0074 (earlier this session):**
  - `CHANGE-0072` (Quote bars, `DEC-0045`, `KI-0109`): `_quotes.parquet`, IBKR BID/ASK 1-minute `--quotes`, LEAN `_quote.zip` export, `DataCatalog.export` `_quotes`, backtest manifest `quote_bars`, CLI/API/SDK/UI wiring.
  - `CHANGE-0073` (`SDK-001`): `lab.optimize` (`sweep`, `walk_forward`, `list`, `get`), `run.robustness()`, `lab.backtests.compare()` / `portfolio()`.
  - `CHANGE-0074`: split-aware `price_jump` validation (`KI-0039`) and `BacktestService.recover_interrupted` / `quantlab backtest recover` (`KI-0018`).
- **Tests actually executed (CHANGE-0076):**
  - `ruff check .`, `ruff format --check .` (277 files), `mypy --strict` (156 files), `lint-imports` (7/7 contracts kept, 145 files, 478 dependencies).
  - Python pytest: `tests/unit/trading/test_live.py`, `tests/unit/test_bootstrap.py`, `tests/unit/test_repo_hygiene.py`, `tests/unit/cli/test_cli.py` → 140 passed; `tests/unit/api/test_app.py` → 61 passed (201 Python tests passed; plus 356 passed in CHANGE-0075 and 598 passed in CHANGE-0072..0074).
  - Web: `tsc --noEmit`, `vitest run` → 46 passed (7 files), `vite build` succeeded (`web/dist` rebuilt).
  - Note: Backtest/data/ML/AI/C#/real-LEAN integration suites were untouched in CHANGE-0076 and not re-run; live port has never been contacted (`KI-0095` remains OPEN).
- **Working tree state:** All changes for CHANGE-0072..0076 are uncommitted in `claude/local-development` (review & commit when ready). `quantlab serve` needs to be restarted to serve the newly rebuilt `web/dist` and new `/api/live/*` routes.

## Earlier Windows PC sessions (CHANGE-0053..0071)
- Added: Windows fixes, backup/restore, portfolio analytics, ML pipeline, AI assistants, console pages (CHANGE-0053..0065).
- CHANGE-0066: plugins (EXT-001), open ML with PyTorch and regression (ML-007), Python SDK (SDK-001), plugin data providers
  (DATA-023), `ml_signal` template, `docs/USER_MANUAL.md` (Chinese). PyTorch 2.15 CPU was installed into `.venv` with `uv pip install`
  (extra `dl`; `uv sync` without `--extra dl` may remove it).
- CHANGE-0067..0068: web console runs strategies & sets up research (UI-009, DEC-0044); `serve` port check, QuickEdit fix, browser auto-open.
- CHANGE-0069..0071: `quantlab paper ibkr-check` verified on TWS 10.39 paper login (cash & commission fixes; KI-0108); IBKR minute history fetched in 20-session windows.
- Owner's home (`%LOCALAPPDATA%\QuantLab\quantlab.toml`): backed up to `quantlab.toml.bak-before-paper-fix` and reverted to `trading.mode = "paper"` / `live.enabled = false` at the owner's request (2026-11-26).

## Next recommended task
1. **Verify quote bars & Object Store on real native LEAN (KI-0109, OBJ-001):** Fetch IBKR minute bars with `--quotes` against TWS paper login, run a real LEAN backtest reading `_quote.zip` and persisting/reading a key in `self.object_store`.
2. **Before any real-money activation (KI-0075, KI-0095, KI-0108):** Run `paper order`, `paper modify`, `paper reconcile` with `[paper] broker = "ibkr"` on TWS paper login.
3. **Next QuantConnect parity & hardening items:**
   - Web Object Store browser panel (wiring `GET /api/object-store` into the console UI), Backtest Compare / Snapshot Diff UI tab, per-run performance history (`OPS-005`), security audit (Phase 9).
   - Needs owner setup/keys/hardware: real AI provider (`KI-0086`), GPU PyTorch training (`KI-0099`), deep models in Docker LEAN (`KI-0087`).
   - Blocked / needs licensed data or accounts: `RES-003` (QuantBook research image), `DATA-014`, `DATA-015`, `BRK-006`.

---

## Earlier sessions
## What was done (cumulative this session)
- Phase 1 complete in code (CHANGE-0002..0008). M1 acceptance on real LEAN still pending.
- CHANGE-0009 (2a): data foundation — providers, CSV import, calendars, validation/quarantine, versioned Parquet catalog.
- CHANGE-0010 (2b): deterministic LEAN-format export (golden-tested against LEAN's own sample bytes), backtests on pinned
  dataset versions (`--dataset`), provenance carried into runs/manifests/CLI, sample prices removed inside the container
  for dataset runs (DEC-0016).
- CHANGE-0011 (2c): `quantlab.research.Research` notebook API (catalog-only, provenance in attrs, NonRealDataWarning),
  `analytics.statistics` (distribution/VaR/ES/correlation/rolling vol), `quantlab research` JupyterLab launcher
  (optional extra), starter notebook verified by real headless execution.
- CHANGE-0012 (2d): `web/` React UI (dashboard, market data browser with chart/validation, backtest list/detail, strategy
  list, honest "planned" pages for all other modules), served same-origin by `quantlab serve` with strict CSP; token via
  `#token=` fragment (DEC-0018). Verified in real Chromium with Playwright.
- CHANGE-0013 (2e part 1): corporate actions (splits/dividends) stored in dataset versions, LEAN factor files and
  read-time adjustment from one golden-tested factor computation; calendar history fix (pre-2006 data was rejected).
- CHANGE-0014 (2e part 2): Tiingo EOD provider (`quantlab data fetch`), `quantlab secret` CLI; verified against the real
  API; Tiingo AAPL history reproduces LEAN's AAPL factor file.
- CHANGE-0015 (migration slice A, DEC-0021): `MarketDataProvider` + DataState/QuoteGuard, Tiingo 1-minute bars, mock
  SIMULATED streaming (`quantlab md`), `[market_data]` provider switch, `data compare` / `backtest compare`,
  minute-coverage validation.
- CHANGE-0016 (slice B): `IBKRProvider` (historical + Level I, read-only connection, client id 18) via `ib_async`;
  fake-client tests only — **not yet run against a real IB Gateway** (KI-0043/0044).
- CHANGE-0017 (Phase 3a, DEC-0022): chart datasets (`analytics/charts.py`), benchmark comparison, self-contained HTML
  report + bundle (`quantlab backtest report`), `/api/backtests/{id}/charts|report`, run-detail charts in the UI.
- CHANGE-0018 (Phase 3b, DEC-0023): `[backtest.models]` + `-m key=value`, opt-in `quantlab_lean.configure(self)`
  (mounted read-only, marker-confirmed), 3 strategy templates. Stub/fake-engine tested only (KI-0050/0051).
- CHANGE-0019 (Phase 3c part 1, DEC-0024): no QuantConnect subscription ever; in-browser editor (CodeMirror, shadow
  root, strict CSP) + strategy library with create-from-template; `backtest golden record|list|check`; vitest 4.1.12.
- CHANGE-0020: Windows CI fix (tests wrote CRLF) + editor preserves CRLF/LF.
- CHANGE-0021 (Phase 4a, DEC-0025): `quantlab optimize sweep|walk-forward|list|show`, `backtest robustness`;
  objectives/constraints, DSR, PBO (CSCV), sensitivity, stationary bootstrap, trade Monte Carlo; migration 0004.
- CHANGE-0022: fix race on strategy_versions under parallel trials (CI #59).
- CHANGE-0023 (Phase 4b): Optuna TPE (`--tpe N`, `--extra-objective` → Pareto), optimization pages, run comparison
  (`/compare`), robustness panel.
- CHANGE-0024 (Phase 4c, DEC-0026): lifecycle stages with evidence gates (`strategy status|promote|demote|retire`),
  append-only history (migration 0005), `strategy from-notebook` (outputs stripped).
- CHANGE-0025 (Phase 5a, DEC-0027): OMS + central risk gate + kill switch + paper broker + confirmed book +
  reconciliation (migration 0006); `quantlab risk …`, `quantlab paper …` (paper only, CLI-only writes).
- CHANGE-0026/0027: second and third trading-safety reviews fixed (market-mark equity, persisted anomalies, TTY-only
  disengage, OS-level paper-broker lock, event ack by sequence, snapshot reconcile, fills never hidden as replays,
  untracked broker orders block new orders). A fourth review found no BLOCKER/MAJOR; open minors are KI-0068..0071.
- CHANGE-0028 (5b-1): drawdown limit, cash-account buying power, rejection cooldown (new required limit keys —
  **existing limits files must add them**, see `quantlab risk template`); kill-switch engage cancels working orders.
- CHANGE-0029 (5b-2, DEC-0028): web console — Portfolio, Orders (+detail), Risk; engage-only kill switch in the UI.
- CHANGE-0030 (5b-3, DEC-0029): IBKR paper broker adapter (`[paper] broker = "ibkr"`, `ibkr_account = "DU…"`,
  `ibkr_starting_cash`); paper logins only; **fake-client tested only — needs a real IB Gateway paper check (KI-0075)**.
  CHANGE-0031 fixed its safety-review findings (rejections reported as Cancelled; manual TWS orders refreshed).
- CHANGE-0032 (5b-4, DEC-0030): `quantlab paper supervise` — events, reconcile (engages the kill switch on position
  differences), equity samples / start-of-day at the open, DAY expiry; heartbeat in CLI/API/console. Migration 0007.
  CHANGE-0033 fixed its safety-review findings (missed-close DAY expiry, checked quotes for equity, health status).
- CHANGE-0034 (5c-1, DEC-0031): LEAN → OMS gateway service (`quantlab paper gateway --deployment`); the C# plugin
  (5c-2) is next. A .NET 10 SDK lives in the session scratchpad only (`dotnet-install.sh`, host allowed in the env).
- CHANGE-0036 (5c-2): C# `lean/QuantLabBrokerage` plugin + xUnit tests against the real Python gateway
  (`dotnet test lean/QuantLabBrokerage.Tests`, needs `uv sync`; 14 tests); CI job `lean-plugin`. CHANGE-0037 fixed its
  review (no updates via the brokerage model, auto-reconnect, unknown vs not-placed). Next: 5c-3 native launcher.
- CHANGE-0038 (5c-3a, DEC-0032): **first real LEAN runs** — native launcher (`quantlab engine native-install`,
  `[engine.lean] launcher = "native"`), C# strategies, LEAN's published statistics reproduced exactly; metrics fixed
  (full-resolution total return / CAGR / drawdown).
- CHANGE-0039 (5c-3b): **a real LEAN engine (live mode) placed a paper order through the gateway, OMS and risk gate**
  and received the fill (synthetic prices).
- CHANGE-0041 (5c-4, DEC-0033): `quantlab paper deploy <strategy> --deployment <name>` — C# strategy promoted to
  `paper`, LEAN live mode on QuantLab's quotes (QuantLabDataQueue), orders via gateway/OMS/risk gate; real LEAN verified.
- CHANGE-0042/0043: deployment review fixes; Paper Trading console page (status, data states, logs); IBKR quotes from
  kept subscriptions with a lock around the shared client.
- CHANGE-0044: quote safety-review fixes — frozen IBKR tickers / IB 1100 flag quotes `stale`; the paper broker never
  fills on flagged or old real-time quotes; the risk gate rejects flagged quotes; no reconnect under the quote lock
  (back-off instead); the order's quote is fetched before the OMS write transaction; log token redaction.
- CHANGE-0045: Python strategies on the native LEAN launcher (no Docker): pythonnet uses QuantLab's Python 3.11;
  golden Python run reproduces LEAN's published statistics and order hash; custom execution models work natively.
- CHANGE-0046: `quantlab paper deploy` accepts Python strategies (real LEAN: QuantLab price → order through gateway
  and risk gate → fill, synthetic quotes).
- CHANGE-0047 (DEC-0034): `quantlab paper pause|resume <deployment>` — new orders refused at the gateway while
  paused (audited state, typed phrase to resume); console shows "paused".
- CHANGE-0048 (DEC-0035): deployments run without network on Linux/WSL2 (network namespace, gateway over a Unix
  socket, probe before every deployment); `[paper] deployment_isolation`; console shows isolated / not isolated.
- CHANGE-0049: health checks (`quantlab health`, `/api/health/checks`, dashboard) and alerts on changes (supervisor
  loop + `quantlab health --alert` for Task Scheduler / cron; logs/alerts.jsonl + optional https webhook).
- CHANGE-0050 (RISK-006): cash accounts buy only with settled cash (sale proceeds T+1); `settlement_days` in
  risk_limits.toml (optional, default 1; 0 disables).
- CHANGE-0051 (DEC-0036): web Jobs page — run backtests, sweeps and walk-forward studies from the console,
  follow and cancel them (`core/jobs.py`, `/api/jobs/*`).
- CHANGE-0052 (DEC-0037): order modification (risk-gated, append-only amendments, `quantlab paper modify`, LEAN
  `UpdateOrder`) and trailing stops (paper broker, IBKR TRAIL, LEAN TrailingStopOrder); migration 0008.

## Tests (actually executed)
Python: `uv run pytest` → 674 passed, 8 skipped (CHANGE-0052); C# plugin 20 passed; real-LEAN integration 7 passed; web 34 passed; ruff, mypy --strict, lint-imports (5 contracts) clean.
Web: `npm test` → 29 passed; typecheck and build clean; console checked in real Chromium (CHANGE-0029). Trading tests: synthetic SIMULATED quotes on the local paper broker only.

## Critical honesty note
Real LEAN has run natively (C#, LEAN sample data) and matches LEAN's published statistics. Not yet: a real run of
the Docker launcher, Python algorithms, or a dataset run on real LEAN. KI-0002/0014/0028 list what is unverified.

## Owner verification (Windows PC with Docker) — now covers datasets too
```
uv run quantlab data create spy-daily --asset-class equity --market usa --resolution daily \
    --provenance real_historical --adjustment raw --source "<your source>"
uv run quantlab data import spy-daily SPY.csv --symbol SPY
uv run quantlab strategy add sma-daily strategies/examples/sma_daily
uv run quantlab backtest run sma-daily --dataset spy-daily -p start=2020-01-02 -p end=2024-12-31
uv run quantlab backtest rerun <run-id>
```

## Environment
Cloud sessions for this repo should use the personal environment **Quantlab** (allows api/www/apimedia.tiingo.com; the
Tiingo key is a proxy-injected network secret — code sends a placeholder, e.g. `QUANTLAB_SECRET__TIINGO__API_KEY=proxy-injected`).
Real Tiingo data must never be committed (licence: personal use, no redistribution).

## Key design facts to remember
- Push procedure: fresh clone → `uv sync --locked` → ruff check/format, mypy, lint-imports, pytest → `git push`, all chained
  with `&&` (CHANGE-0004 and CHANGE-0011 incidents).
- `BacktestService.run(name, params, dataset=..., dataset_version=...)`; `DataBinding` describes the data of a run.
- LEAN export: `data/lean/<dataset>/<hash[:20]>/`, created once, verified on every use; equities only.
- Example strategies: `sma_crossover` (sample minute data), `sma_daily` (dataset, RAW normalization, own benchmark).

## Next recommended task (superseded, see the top of this file)
Phase 5 remaining: a LEAN paper deployment on a real-time LIVE feed (owner's IB Gateway, KI-0077/0080/0081), deployment
Windows network isolation / file sandbox (KI-0082). Phase 6 (live gates, LIVE-003) only with explicit owner approval.
Owner actions: `quantlab risk init` + review limits; first real LEAN run (KI-0002); IBKR paper check — market data (KI-0043/0044) and the paper broker adapter (KI-0075).
