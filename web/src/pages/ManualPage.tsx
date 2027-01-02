import { useMemo, useState } from "react";
import { useNavigate } from "react-router-dom";

import { IconCheck, IconCode, IconCompass, IconSearch } from "../components/Icons";
import { useToast } from "../components/Toast";

interface ManualSection {
  id: string;
  badge: string;
  title: string;
  summary: string;
  keywords: string;
  bullets: string[];
  codeBlocks?: { label: string; code: string }[];
  table?: { headers: string[]; rows: string[][] };
  route?: { label: string; to: string };
}

const MANUAL_SECTIONS: ManualSection[] = [
  {
    id: "quickstart",
    badge: "01 · GETTING STARTED",
    title: "Quick Start, Architecture & Theme Modes",
    summary:
      "QuantLab v3.6.0 is a 100% self-hosted quantitative research, backtesting, multiplexed WS order entry & DMS, eSSVI/SABR volatility surface, Portfolio/Unified Cross-Margin, dynamic Meta-Portfolio sleeve allocation, Black-Litterman & NSGA-II optimization, binary MsgPack/mmap Python IPC, [1, T, F] sequence ONNX, and Hive-partitioned Parquet lake workstation powered by a single native Rust server binary (quantlab-server) on http://127.0.0.1:8765.",
    keywords: "quickstart start.ps1 rust architecture light dark theme shortcuts ctrl+k f5 port 8765",
    bullets: [
      "Zero Cloud Lock-In: All strategies, Snappy Apache Parquet datasets, SQLite backtest archives, and persistent Object Store keys remain strictly on your local disk.",
      "First-Class Light & Dark Modes: Switch instantly using the segmented [Light | Dark] pill in the top header bar, the sidebar toggle, or Ctrl+K -> Toggle Light / Dark Color Theme. Your preference is saved in localStorage and syncs across panels, CodeMirror 6, TradingView charts, and exported standalone HTML reports.",
      "Keyboard Shortcuts: Ctrl+K opens the global Command Palette; Ctrl+S saves dirty editor tabs; F5 (or Ctrl+Enter) validates and runs a backtest in the Strategy IDE.",
    ],
    codeBlocks: [
      {
        label: "Windows PowerShell — One-Command Build & Launch",
        code: `.\\start.ps1          # Builds web UI (if changed), compiles --release Rust server, starts on :8765\n.\\start.ps1 -Port 9000 # Custom port override`,
      },
    ],
    table: {
      headers: ["Rust Crate / Module", "Responsibility", "Latency / Storage"],
      rows: [
        ["quantlab-core", "21 O(1) streaming indicators, BarConsolidator, Order/Fill/Metrics types, HDR latency tracker", "Nanosecond clock"],
        ["quantlab-data", "CSV & Snappy Apache Parquet I/O, SHA-256 content hashing, schema validation, synthetic GBM/Tick generator", "data/datasets/*.parquet"],
        ["quantlab-runtime", "Zero-hardcoded multi-file StrategyProjectStore, embedded Rhai AST engine, persistent Python QCAlgorithm worker", "P50 ~5 μs (Rhai) / ~35 μs (Py)"],
        ["quantlab-engine", "Event-driven backtester, L1/L2 matching engine, RiskGate, Rayon optimizer, QuantBook, Monte Carlo, Portfolio Lab", "100k+ events/sec"],
        ["quantlab-server", "Axum REST + WebSocket streaming server + SPA HTTP 200 host + SQLite persistence", "http://127.0.0.1:8765"],
      ],
    },
    route: { label: "Open Overview Dashboard", to: "/dashboard" },
  },
  {
    id: "ide",
    badge: "02 · STRATEGY IDE",
    title: "Dynamic Strategy Workspace & Project Structure",
    summary:
      "Nothing is hardcoded inside the Rust binary. Every strategy is a self-contained folder under strategies/workspace/<project_id>/ containing strategy.toml plus one or more .rhai or .py source files.",
    keywords: "ide strategy.toml manifest parameters clone reset template rename diagnostic error line",
    bullets: [
      "Multi-File Projects: Create helper scripts or modules (+ File), rename files (✎), clone projects, or click Reset on any starter project to restore its clean template from strategies/_templates/.",
      "Inline Error Highlighting: Clicking Validate or Backtest compiles Rhai AST / Python bytecode first. Syntax errors highlight the exact offending line in CodeMirror and clicking the bottom diagnostic bar scrolls straight to that line.",
      "Execution Drawer ($100k · 2bps): Configure Brokerage Presets (Interactive Brokers, Binance Spot, Binance Futures, Zero Commission, Custom), Margin vs Cash (long-only) accounts, Warm-up bars, Start/End Date filters, and Max Events caps.",
    ],
    codeBlocks: [
      {
        label: "strategy.toml — Dynamic Strategy Manifest",
        code: `name = "Dual SMA Crossover (Rhai)"
description = "Fast/slow moving average trend strategy"
language = "rhai"
entry_file = "main.rhai"
default_dataset = "synth-spy-1m"
tags = ["trend", "rhai"]

[parameters]
symbol = "SPY"
fast = 12
slow = 36
allocation = 0.95`,
      },
    ],
    route: { label: "Open Strategy Web IDE", to: "/" },
  },
  {
    id: "rhai-api",
    badge: "03 · RHAI MICROSECOND API",
    title: "Rhai Embedded Scripting Reference (~5 μs P50 Latency)",
    summary:
      "Rhai runs directly inside the Rust engine process with zero IPC serialization overhead, making it ideal for high-frequency tick replay, orderbook microstructure strategies, and massive multi-core parameter sweeps.",
    keywords: "rhai initialize on_bar on_tick on_order_event on_consolidated_bar on_schedule ctx.set_holdings",
    bullets: [
      "Lifecycle Hooks: fn initialize(ctx), fn on_bar(ctx, bar), fn on_tick(ctx, tick), fn on_consolidated_bar(ctx, period_secs, bar), fn on_schedule(ctx, name), fn on_order_event(ctx, order), and fn on_end_of_algorithm(ctx).",
      "Stateful Memory: Persist indicator handles and custom counters across bars with ctx.state_set(key, val), ctx.state_str(key), ctx.state_int(key, default), and ctx.state_float(key, default).",
      "Bar & Tick Fields: bar.symbol, bar.open, bar.high, bar.low, bar.close, bar.volume, bar.ts_ns; tick.symbol, tick.price, tick.size, tick.bid, tick.ask, tick.bid_size, tick.ask_size.",
    ],
    codeBlocks: [
      {
        label: "Complete Rhai Strategy Example (main.rhai)",
        code: `fn initialize(ctx) {
    let sym = ctx.param_str("symbol", "SPY");
    let fast = ctx.param_int("fast", 12);
    let slow = ctx.param_int("slow", 36);
    ctx.state_set("sym", sym);
    ctx.state_set("fast_k", ctx.ema(sym, fast));
    ctx.state_set("slow_k", ctx.sma(sym, slow));
    ctx.consolidate(sym, 300); // Emit 5-minute bars to on_consolidated_bar
}

fn on_bar(ctx, bar) {
    let sym = ctx.state_str("sym");
    if bar.symbol != sym { return; }
    let fk = ctx.state_str("fast_k");
    let sk = ctx.state_str("slow_k");
    if !ctx.ind_ready(sk) { return; }

    let f = ctx.ind_value(fk);
    let s = ctx.ind_value(sk);
    ctx.plot("Signals", "FastEMA", f);
    ctx.plot("Signals", "SlowSMA", s);

    if f > s && !ctx.is_invested(sym) {
        ctx.set_holdings(sym, 0.95);
    } else if f < s && ctx.is_invested(sym) {
        ctx.liquidate(sym);
    }
}`,
      },
    ],
  },
  {
    id: "python-api",
    badge: "04 · PYTHON QCALGORITHM API",
    title: "Python QCAlgorithm Reference (QuantConnect Compatible)",
    summary:
      "Write familiar QuantConnect-style Python classes inheriting from QCAlgorithm. A persistent resident Python worker communicates with the Rust matching & indicator core over a low-latency stdio NDJSON pipe (~35 μs P50).",
    keywords: "python qcalgorithm AlgorithmImports initialize on_data set_holdings liquidate portfolio",
    bullets: [
      "Imports: Supports both `from AlgorithmImports import QCAlgorithm` and `from quantlab import QCAlgorithm`.",
      "Native Rust Indicators in Python: Indicator handles returned by `self.bb(...)`, `self.rsi(...)`, `self.macd(...)`, etc. are computed in Rust in O(1) time and hydrated onto `handle.is_ready`, `handle.value`, `handle.upper_band.value`, `handle.lower_band.value`, `handle.signal.value`, and `handle.histogram.value`.",
      "Portfolio Inspection: Query `self.portfolio.cash`, `self.portfolio.total_portfolio_value`, `self.portfolio[sym].quantity`, `self.portfolio[sym].is_long`, `self.portfolio[sym].unrealized_profit`.",
    ],
    codeBlocks: [
      {
        label: "Complete Python QCAlgorithm Example (main.py)",
        code: `from AlgorithmImports import QCAlgorithm

class BollingerBreakout(QCAlgorithm):
    def initialize(self):
        self.symbol = str(self.get_parameter("symbol", "AAPL"))
        period = int(self.get_parameter("bb_period", 20))
        self.bb_ind = self.bb(self.symbol, period, 2.0)
        self.rsi_ind = self.rsi(self.symbol, 14)

    def on_data(self, data):
        if not data.contains_key(self.symbol):
            return
        if not self.bb_ind.is_ready or not self.rsi_ind.is_ready:
            return

        bar = data[self.symbol]
        upper = self.bb_ind.upper_band.value
        middle = self.bb_ind.middle_band.value
        pos = self.portfolio[self.symbol]

        if bar.close > upper and self.rsi_ind.value > 55.0 and not pos.is_long:
            self.set_holdings(self.symbol, 0.95, tag="bb-breakout")
        elif bar.close < middle and pos.is_long:
            self.liquidate(self.symbol, tag="bb-mean-exit")`,
      },
    ],
  },
  {
    id: "indicators-oms",
    badge: "05 · INDICATORS & ADVANCED OMS",
    title: "21 Streaming Rust Indicators, Consolidators & Advanced Orders",
    summary:
      "Every indicator updates in O(1) amortized time inside Rust. Strategies can combine multi-timeframe BarConsolidators with institutional order types including Trailing Stops and OCO Bracket orders.",
    keywords: "sma ema dema tema wma rsi stoch willr cci roc mom bb keltner donchian macd atr adx stddev zscore vwap obv trailing_stop bracket_order oco",
    bullets: [
      "Trend & Moving Averages (5): sma, ema, dema, tema, wma.",
      "Momentum & Oscillators (7): rsi, stoch (aux: k, d), willr, cci, roc, mom, macd (aux: signal, histogram).",
      "Volatility, Channels & Volume (9): bb (aux: upper, middle, lower, percent_b), keltner (aux: upper, lower), donchian (aux: upper, lower), atr, adx (aux: plus_di, minus_di), stddev, zscore, vwap, obv.",
      "Advanced Order Types: Market, Limit, Stop, StopLimit, Ratcheting TrailingStop (`ctx.trailing_stop(sym, qty, pct)`), and Linked Bracket / OCO (`ctx.bracket_order(sym, qty, tp_px, sl_px)` — filling TP automatically cancels SL and vice versa).",
    ],
    table: {
      headers: ["Order / Execution Feature", "Rhai Call", "Python QCAlgorithm Call"],
      rows: [
        ["Target Weight Allocation", 'ctx.set_holdings("SPY", 0.95)', 'self.set_holdings("SPY", 0.95)'],
        ["Multi-Asset Rebalance", "ctx.rebalance(weights_map)", 'self.rebalance_portfolio({"SPY": 0.5, "QQQ": 0.5})'],
        ["Market / Limit / Stop", 'ctx.limit_order("SPY", 10.0, 480.0)', 'self.limit_order("SPY", 10.0, 480.0)'],
        ["Ratcheting Trailing Stop", 'ctx.trailing_stop("SPY", -10.0, 1.5)', 'self.trailing_stop_order("SPY", -10.0, 1.5)'],
        ["Bracket Entry + OCO Exits", 'ctx.bracket_order("SPY", 10.0, 500.0, 472.0)', 'self.bracket_order("SPY", 10.0, 500.0, 472.0)'],
        ["Multi-Timeframe Consolidator", 'ctx.consolidate("SPY", 300)', 'self.consolidate("SPY", 300)'],
      ],
    },
  },
  {
    id: "data-research",
    badge: "06 · DATA CENTER & QUANTBOOK",
    title: "Multi-Market Data Center, Parquet Resampler & QuantBook Lab",
    summary:
      "Import local CSV/Parquet files, pull keyless historical market data from global public APIs, resample ticks/bars into higher timeframes in milliseconds, and explore factor distributions in QuantBook.",
    keywords: "data center csv parquet binance vision yahoo finance coinbase resampler synthetic provenance quantbook correlation promote",
    bullets: [
      "Keyless Public Historical Fetcher (/data): Pull real OHLCV history from Binance Vision (global unrestricted crypto klines), Yahoo Finance (US equities & ETFs across 1m/5m/15m/1h/1d), or Coinbase Exchange spot candles — automatically compressed to Snappy Parquet with SHA-256 content hashes.",
      "Native Rust Timeframe Resampler (/data): Select any Tick or 1m dataset, pick a target timeframe (1m / 5m / 15m / 1h / 4h / 1d), and click Build Parquet to generate a consolidated dataset while strictly preserving data provenance.",
      "Strict Provenance Honesty: Synthetic benchmark datasets are permanently tagged `Synthetic Sim` across tearsheets and standalone HTML reports so simulated benchmarks are never confused with `Real Historical` market data.",
      "QuantBook Research Lab (/research): Inspect multi-symbol Pearson correlation matrices, skewness/kurtosis, VaR 95%, lag-1 autocorrelation, overlay any of the 21 indicators with custom periods, and click `Promote Setup to Strategy IDE` to generate a runnable strategy project in one click.",
    ],
    route: { label: "Open Data Center", to: "/data" },
  },
  {
    id: "analytics-portfolio",
    badge: "07 · TEARSHEETS, OPTIMIZER & PORTFOLIO",
    title: "Institutional Analytics, Parallel Optimizer & Portfolio Lab",
    summary:
      "Evaluate strategies with institutional risk-adjusted metrics, 1,000x Bootstrap Monte Carlo simulations, Walk-Forward parameter optimization, and Inverse-Volatility multi-strategy portfolio construction.",
    keywords: "tearsheet cagr sharpe sortino alpha beta var cvar ulcer monte carlo optimizer rayon walk-forward portfolio risk parity",
    bullets: [
      "Time-Slice Synchronized Analytics: Multi-symbol datasets record one portfolio equity mark per unique timestamp, and sub-minute tick streams are uniformly time-bucketed before computing Sharpe, Sortino, Volatility, Alpha/Beta, and VaR/CVaR (with short <30-day horizons protected against extreme CAGR compounding distortion).",
      "Normalized Multi-Run Comparison (/backtests): Check 2–4 backtests to overlay them in either `Normalized (%)` progress mode (aligning runs across different years or resolutions from 0% to 100% progress) or `Calendar ($)` equity mode.",
      "Rayon Multi-Core Optimizer (/optimizer): Automatically detects numeric parameters from `strategy.toml`, sweeps Grid or Random trials across all CPU threads, plots 2D parameter objective heatmaps, and evaluates Out-of-Sample (Walk-Forward) degradation.",
      "Multi-Strategy Portfolio Lab (/portfolio): Combine 2+ backtest runs using Inverse-Volatility (Risk-Parity), Equal-Weight, or Custom weights to measure diversification drawdown reduction.",
    ],
    route: { label: "Open Backtests & Reports", to: "/backtests" },
  },
  {
    id: "paper-risk",
    badge: "08 · LIVE PAPER & RISK GATE",
    title: "Live Millisecond Paper Trading, Pre-Trade Risk Gate & Kill Switch",
    summary:
      "Paper trading is the safe default execution mode. Every strategy and manual order must pass through a centralized Rust Pre-Trade RiskGate before reaching the matching engine.",
    keywords: "paper trading live binance websocket orderbook flatten risk gate fat finger drawdown kill switch object store",
    bullets: [
      "Dual Real-Time Feeds (/paper): Run strategies against either the local millisecond synthetic Tick/L2 OrderBook generator or live crypto best-bid/ask ticks via `wss://data-stream.binance.vision`.",
      "Live Dual-Axis Chart & 1-Click Flatten: Monitor streaming Mid-Price (left axis) vs Portfolio Equity (right axis), inspect 5-level L2 depth, submit manual Trailing/Bracket OCO tickets, or click `Flatten` on any open position row.",
      "Pre-Trade Risk Gate & Emergency Kill Switch: Hot-reload limits for Max Order Quantity, Max Notional ($), Max Leverage (x), Max Drawdown Circuit Breaker (%), and Fat-Finger Price Deviation (bps). Triggering `EMERGENCY KILL SWITCH` atomically cancels all resting orders, flattens all open positions, and blocks all subsequent order flow until disarmed.",
    ],
    route: { label: "Open Live & Paper Console", to: "/paper" },
  },
  {
    id: "ibkr-live",
    badge: "09 · IBKR TWS / GATEWAY LIVE",
    title: "Interactive Brokers (IBKR TWS & IB Gateway) Live & Paper Execution",
    summary:
      "QuantLab speaks IBKR's binary v157..176 length-prefixed TCP socket protocol natively in pure Rust — zero external Python broker wrappers or cloud relays required.",
    keywords: "ibkr interactive brokers tws ib gateway 7497 7496 4002 4001 live trading paper account DU arm_live_trading orderRef kill switch historical",
    bullets: [
      "TWS / IB Gateway Setup: Open File -> Global Configuration -> API -> Settings in Trader Workstation or IB Gateway. Check 'Enable ActiveX and Socket Clients', set the Socket Port (7497 TWS Paper, 4002 Gateway Paper, 7496 TWS Live, 4001 Gateway Live), and uncheck 'Read-Only API' when order routing is desired.",
      "Hardware-Grade Port & Account Isolation: IBKR Paper venue refuses live ports (7496/4001) and disconnects immediately if any non-DU*/DF* real account is returned in managedAccounts. Conversely, IBKR Live venue refuses paper ports (7497/4002), rejects DU*/DF* paper accounts, requires an explicit matching Live Account ID (e.g. U1234567), and requires the per-session 'ARM LIVE REAL-MONEY EXECUTION' lock (never persisted as true on disk).",
      "Own-Order Isolation via orderRef: Every order routed by QuantLab is tagged with `orderRef = ql:<session>:<seq>` (including native parent/child OCO Take-Profit & Stop-Loss bracket legs). Clicking `Cancel Own` cancels only QuantLab-submitted orders while leaving your manual TWS orders untouched.",
      "Direct IBKR Historical Bar Import (/data): Select 'IBKR TWS / Gateway (Socket Bars)' in Data Center to pull 1m/5m/15m/1h/1d TRADES, MIDPOINT, or BID_ASK bars straight from your logged-in TWS/Gateway into Snappy Parquet.",
    ],
    table: {
      headers: ["Venue / Application", "Default Socket Port", "Account Prefix & Safety Rule"],
      rows: [
        ["TWS Paper Trading", "127.0.0.1:7497", "DU* / DF* only (auto-detected; blocks U* live accounts)"],
        ["IB Gateway Paper", "127.0.0.1:4002", "DU* / DF* only (auto-detected; blocks U* live accounts)"],
        ["TWS Live Real-Money", "127.0.0.1:7496", "Explicit U* live account + arm_live_trading required"],
        ["IB Gateway Live", "127.0.0.1:4001", "Explicit U* live account + arm_live_trading required"],
      ],
    },
    route: { label: "Configure & Probe IBKR Socket", to: "/settings" },
  },
  {
    id: "hft-microstructure",
    badge: "10 · HFT MICROSTRUCTURE LAB",
    title: "High-Frequency Trading (HFT) Microstructure, FIFO Queue Position & Maker Rebates",
    summary:
      "QuantLab v3.6.0 includes a dedicated O(1) Rust market microstructure engine, FIFO queue-ahead fill modeling, Maker Rebate / Taker Fee tiers, microsecond gateway latency simulation, and Rayon parallel latency-decay sweeps.",
    keywords: "hft high frequency trading microprice stoikov obi ofi cont kukanov vpin toxicity kyle lambda fifo queue position maker rebate post only ioc fok quote_two_sided latency sweep avellaneda",
    bullets: [
      "O(1) Streaming Microstructure Indicators (quantlab-core): Computes Stoikov volume-weighted Microprice & divergence (bps), L1 & exponentially weighted L5 Order Book Imbalance (OBI), Cont-Kukanov-Stoikov Order Flow Imbalance (OFI) & Z-Score, Lee-Ready signed Trade Flow Imbalance (TFI), Easley-Lopez de Prado-O'Hara Order-Flow Toxicity (VPIN), EWMA Tick Realized Volatility (bps), Kyle's Lambda price impact, and Tick Arrival Rate (Hz).",
      "Realistic HFT Matching Engine: Supports HFT Maker Rebate (-0.20 bps credited directly to cash / +0.30 bps Taker fee), microsecond gateway latency delay (simulated_latency_us), Post-Only (spread-crossing rejection), IOC / FOK semantics, FIFO queue-ahead depletion on trade-at-touch vs instant clear on trade-through, and atomic queue-preserving two-sided quoting (quote_two_sided).",
      "HFT Microstructure Lab (/hft): Generate a 50,000-tick 1ms Hawkes-style HFT benchmark in one click, run the Multi-Horizon Predictive Alpha IC Matrix (+1 / +5 / +20 / +100 ticks), and run Rayon parallel gateway-latency sweeps (0 μs -> 10 ms) to measure alpha half-life and Maker fill ratios.",
      "Live HFT Streams (/paper): Connect directly to Binance Vision multiplexed HFT L2 (`@depth5@100ms` + `@aggTrade`) or enable IBKR unfiltered Tick-by-Tick BidAsk HFT (`reqTickByTickData` msg 97 / 99) with live microstructure telemetry.",
    ],
    codeBlocks: [
      {
        label: "Rhai HFT Market Maker (Avellaneda-Stoikov + VPIN Guard + Queue-Preserving Quotes)",
        code: `fn on_tick(ctx, tick) {\n    let sym = tick.symbol;\n    if ctx.vpin(sym) > 0.68 {\n        ctx.cancel_all(sym); // Pull passive liquidity under toxic informed flow\n        return;\n    }\n    let mp = ctx.microprice(sym);\n    let half_s = mp * (1.8 / 10000.0);\n    // Preserves FIFO queue priority whenever quote moves < 0.35 bps:\n    ctx.quote_two_sided(sym, mp - half_s, 0.25, mp + half_s, 0.25, 0.35);\n}`,
      },
      {
        label: "Python QCAlgorithm HFT OFI + Microprice IOC Alpha Sniper",
        code: `def on_tick(self, tick):\n    ms = self.microstructure(tick.symbol)\n    if ms.vpin < 0.72 and ms.ofi_zscore > 2.2 and ms.microprice_div_bps > 0.3:\n        self.ioc_limit(tick.symbol, 0.25, tick.ask)`,
      },
    ],
    route: { label: "Open HFT Microstructure Lab", to: "/hft" },
  },
];

export function ManualPage() {
  const navigate = useNavigate();
  const { notify } = useToast();
  const [query, setQuery] = useState("");
  const [copiedKey, setCopiedKey] = useState<string | null>(null);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return MANUAL_SECTIONS;
    return MANUAL_SECTIONS.filter(
      (s) =>
        s.title.toLowerCase().includes(q) ||
        s.summary.toLowerCase().includes(q) ||
        s.keywords.toLowerCase().includes(q) ||
        s.bullets.some((b) => b.toLowerCase().includes(q)) ||
        (s.codeBlocks?.some((c) => c.code.toLowerCase().includes(q)) ?? false)
    );
  }, [query]);

  const copyCode = async (key: string, text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      setCopiedKey(key);
      notify("Code snippet copied to clipboard", "ok");
      window.setTimeout(() => setCopiedKey((cur) => (cur === key ? null : cur)), 1800);
    } catch {
      notify("Clipboard copy unavailable in this browser context", "info");
    }
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>QuantLab v3.6.0 User Manual &amp; Developer Guide</h1>
          <div className="muted">
            Complete operational reference for Strategy IDE, HFT Microstructure Lab, Rhai &amp; Python QCAlgorithm APIs, 21 Rust Indicators, Data Center, Portfolio Lab, and IBKR Live / Paper Risk Controls (also saved at <code className="mono">docs/USER_MANUAL.md</code>)
          </div>
        </div>
        <div style={{ display: "flex", gap: 8 }}>
          <button className="btn-primary" onClick={() => navigate("/")}>
            <IconCode size={13} /> Open Strategy IDE
          </button>
          <button className="btn-accent" onClick={() => navigate("/research")}>
            <IconCompass size={13} /> QuantBook Lab
          </button>
        </div>
      </div>

      {/* Instant Filter Bar */}
      <div className="card" style={{ marginBottom: 16, padding: "10px 14px" }}>
        <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
          <IconSearch size={15} />
          <input
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Filter manual sections, Rhai/Python API methods, indicators, order types, or shortcuts..."
            style={{ flex: 1, border: "none", background: "transparent", padding: "4px 2px", fontSize: 13 }}
          />
          {query && (
            <button className="btn-sm" onClick={() => setQuery("")}>
              Clear ({filtered.length}/{MANUAL_SECTIONS.length})
            </button>
          )}
        </div>
      </div>

      <div className="manual-layout">
        {/* Sticky Chapter Navigation */}
        <aside className="manual-toc">
          <div className="card-title" style={{ marginBottom: 6 }}>
            <span>Chapters ({filtered.length})</span>
          </div>
          {filtered.map((sec) => (
            <a
              key={sec.id}
              href={`#${sec.id}`}
              className="tree-item"
              style={{ textDecoration: "none" }}
            >
              <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                {sec.title}
              </span>
            </a>
          ))}
          <div
            style={{
              marginTop: 10,
              paddingTop: 10,
              borderTop: "1px solid var(--border)",
              fontSize: 11,
            }}
            className="muted"
          >
            <div><strong>Shortcuts</strong></div>
            <div className="mono" style={{ marginTop: 4 }}>Ctrl+K · Command Palette</div>
            <div className="mono">Ctrl+S · Save Strategy</div>
            <div className="mono">F5 · Validate &amp; Backtest</div>
          </div>
        </aside>

        {/* Manual Content Chapters */}
        <div style={{ display: "flex", flexDirection: "column", gap: 14, minWidth: 0 }}>
          {filtered.length === 0 ? (
            <div className="card muted" style={{ textAlign: "center", padding: 36 }}>
              No manual chapters matched &ldquo;{query}&rdquo;.
            </div>
          ) : (
            filtered.map((sec) => (
              <section key={sec.id} id={sec.id} className="card manual-section">
                <div
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    gap: 8,
                    marginBottom: 6,
                    flexWrap: "wrap",
                  }}
                >
                  <span className="badge badge-rhai">{sec.badge}</span>
                  {sec.route && (
                    <button className="btn-sm btn-accent" onClick={() => navigate(sec.route!.to)}>
                      {sec.route.label} →
                    </button>
                  )}
                </div>

                <h2>{sec.title}</h2>
                <p style={{ margin: "0 0 10px" }}>{sec.summary}</p>

                <ul style={{ margin: "0 0 10px", paddingLeft: 18, display: "flex", flexDirection: "column", gap: 5 }}>
                  {sec.bullets.map((b, i) => (
                    <li key={i}>{b}</li>
                  ))}
                </ul>

                {sec.table && (
                  <div style={{ overflowX: "auto", marginTop: 10 }}>
                    <table className="data-table">
                      <thead>
                        <tr>
                          {sec.table.headers.map((h) => (
                            <th key={h}>{h}</th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {sec.table.rows.map((row, rIdx) => (
                          <tr key={rIdx}>
                            {row.map((cell, cIdx) => (
                              <td
                                key={cIdx}
                                className={cIdx === 0 || cIdx === 2 ? "mono" : ""}
                                style={{ fontSize: cIdx === 0 ? 11.5 : 12 }}
                              >
                                {cell}
                              </td>
                            ))}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}

                {sec.codeBlocks?.map((cb, idx) => {
                  const copyId = `${sec.id}-${idx}`;
                  return (
                    <div key={copyId} style={{ marginTop: 12 }}>
                      <div
                        style={{
                          display: "flex",
                          justifyContent: "space-between",
                          alignItems: "center",
                        }}
                      >
                        <span className="muted mono" style={{ fontSize: 11, fontWeight: 600 }}>
                          {cb.label}
                        </span>
                        <button
                          className="btn-sm"
                          onClick={() => void copyCode(copyId, cb.code)}
                        >
                          {copiedKey === copyId ? (
                            <>
                              <IconCheck size={11} /> Copied
                            </>
                          ) : (
                            "Copy Snippet"
                          )}
                        </button>
                      </div>
                      <pre className="manual-pre">{cb.code}</pre>
                    </div>
                  );
                })}
              </section>
            ))
          )}
        </div>
      </div>
    </div>
  );
}
