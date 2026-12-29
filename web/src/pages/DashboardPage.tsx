import { useEffect, useState } from "react";
import { Link, useNavigate } from "react-router-dom";

import {
  api,
  fmtLatencyUs,
  fmtPct,
  type BacktestSummaryItem,
  type DatasetInfo,
  type HealthInfo,
  type StrategyProject,
} from "../api";
import {
  IconActivity,
  IconBook,
  IconCode,
  IconCompass,
  IconExternal,
  IconLayers,
  IconPlay,
  IconSliders,
  IconZap,
} from "../components/Icons";

const PARITY_MODULES = [
  { name: "Sub-Millisecond Event Loop", qc: "LEAN C# Event Loop", local: "Rust nanosecond clock · Rhai P50 ~5μs / Python ~35μs", tag: "RUST CORE" },
  { name: "Dual Dynamic Strategy Runtimes", qc: "Python + C#", local: "Embedded Rhai hot-scripts + Python QCAlgorithm (zero hardcoding)", tag: "DYNAMIC" },
  { name: "21+ Streaming Indicators & Consolidators", qc: "Indicators & Consolidators", local: "Native Rust O(1) 21 indicators + multi-timeframe BarConsolidator", tag: "O(1) RUST" },
  { name: "Advanced OMS & Brokerage Presets", qc: "Trailing / Combo / BrokerageModel", local: "TrailingStop + Bracket/OCO + IBKR / Binance fee & margin presets", tag: "OMS" },
  { name: "QuantBook Research Lab", qc: "Cloud Jupyter QuantBook", local: "Pure Rust correlation matrix, return distribution, skew/kurtosis & overlays", tag: "RESEARCH" },
  { name: "Institutional Tearsheet & Monte Carlo", qc: "Alpha/Beta & HTML Report", local: "Alpha/Beta/VaR/Monthly Matrix/Round-Trips/1,000x MC/HTML Export", tag: "ANALYTICS" },
  { name: "Portfolio Lab & Parallel Optimizer", qc: "Grid Optimizer & Alpha Streams", local: "Rayon multi-core Grid/Random + 2D Heatmap + Risk-Parity Combiner", tag: "PORTFOLIO" },
  { name: "IBKR Live & Millisecond Paper OMS", qc: "Cloud Live & Paper Brokerages", local: "Native Rust IBKR TWS/Gateway Socket (7497/4002 Paper & Armed 7496/4001 Live) + RiskGate + Kill Switch", tag: "IBKR LIVE" },
];

export function DashboardPage() {
  const navigate = useNavigate();
  const [health, setHealth] = useState<HealthInfo | null>(null);
  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [backtests, setBacktests] = useState<BacktestSummaryItem[]>([]);
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);

  useEffect(() => {
    Promise.all([
      api.health(),
      api.listProjects(),
      api.listBacktests(),
      api.listDatasets(),
    ])
      .then(([h, p, b, d]) => {
        setHealth(h);
        setProjects(p);
        setBacktests(b);
        setDatasets(d);
      })
      .catch(() => {});
  }, []);

  return (
    <div className="page-pad">
      {/* Theme-Aware Hero Banner */}
      <div className="hero-banner">
        <div>
          <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 6 }}>
            <span className="badge badge-rhai">
              <IconZap size={11} /> RUST MILLISECOND ENGINE v2.4
            </span>
            <span className="badge badge-python">QUANTCONNECT PARITY + IBKR LIVE</span>
          </div>
          <h1 style={{ margin: "0 0 5px", fontSize: 21 }}>
            QuantLab Local Institutional Quantitative Workstation
          </h1>
          <div className="muted" style={{ maxWidth: 760 }}>
            100% self-hosted with zero cloud lock-in. Every strategy lives as editable files on disk (supporting both microsecond Rhai scripts and Python{" "}
            <code className="mono">QCAlgorithm</code>), spanning Strategy IDE, QuantBook factor research, Rayon parallel optimization, multi-strategy portfolio construction, and live paper execution.
          </div>
        </div>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
          <button className="btn-primary" onClick={() => navigate("/")}>
            <IconCode size={14} /> Open Strategy IDE
          </button>
          <button className="btn-accent" onClick={() => navigate("/research")}>
            <IconCompass size={14} /> QuantBook Lab
          </button>
          <button onClick={() => navigate("/manual")}>
            <IconBook size={14} /> User Manual
          </button>
        </div>
      </div>

      {/* System Telemetry Strip */}
      <div className="kpi-grid" style={{ marginBottom: 16 }}>
        <div className="kpi-box">
          <div className="kpi-label">Dynamic Strategies</div>
          <div className="kpi-val">{projects.length}</div>
          <div className="kpi-sub">Rhai + Python dual runtimes</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Parquet Datasets</div>
          <div className="kpi-val">{datasets.length}</div>
          <div className="kpi-sub">
            {datasets.reduce((a, d) => a + d.row_count, 0).toLocaleString()} total market events
          </div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Native Rust Indicators</div>
          <div className="kpi-val" style={{ color: "var(--accent)" }}>
            {health?.counts.indicators ?? 21}
          </div>
          <div className="kpi-sub">O(1) updates + BarConsolidator</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Backtest Archive</div>
          <div className="kpi-val">{backtests.length}</div>
          <div className="kpi-sub">SHA-256 reproducible runs</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Compute Threads</div>
          <div className="kpi-val num-pos">{health?.cpu_cores ?? "—"} Cores</div>
          <div className="kpi-sub">Rayon parallel pool ready</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Active Paper Sessions</div>
          <div className="kpi-val">{health?.counts.active_paper_sessions ?? 0}</div>
          <div className="kpi-sub">Protected by Pre-Trade Risk Gate</div>
        </div>
      </div>

      {/* Quick Launch Cards */}
      <div className="grid-4" style={{ marginBottom: 16 }}>
        <Link to="/" className="card" style={{ textDecoration: "none", color: "inherit" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 8, fontWeight: 700, marginBottom: 5 }}>
            <IconCode size={16} /> Strategy Web IDE
          </div>
          <div className="muted" style={{ fontSize: 12 }}>
            Resizable 3-pane workspace, 21-indicator API reference, inline error highlighting &amp; 1-click backtests
          </div>
        </Link>
        <Link to="/optimizer" className="card" style={{ textDecoration: "none", color: "inherit" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 8, fontWeight: 700, marginBottom: 5 }}>
            <IconSliders size={16} /> Parallel Optimizer &amp; 2D Heatmap
          </div>
          <div className="muted" style={{ fontSize: 12 }}>
            Auto-inferred parameter grids, multi-core Rayon sweeps, 2D objective heatmaps &amp; Walk-Forward OOS checks
          </div>
        </Link>
        <Link to="/portfolio" className="card" style={{ textDecoration: "none", color: "inherit" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 8, fontWeight: 700, marginBottom: 5 }}>
            <IconLayers size={16} /> Multi-Strategy Portfolio Lab
          </div>
          <div className="muted" style={{ fontSize: 12 }}>
            Combine multiple strategy equity curves via Inverse-Volatility Risk-Parity &amp; inspect cross-correlations
          </div>
        </Link>
        <Link to="/paper" className="card" style={{ textDecoration: "none", color: "inherit" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 8, fontWeight: 700, marginBottom: 5 }}>
            <IconActivity size={16} /> Live Paper &amp; Kill Switch
          </div>
          <div className="muted" style={{ fontSize: 12 }}>
            Real-time L2 depth, live dual-axis stream, Binance Vision WebSocket feed &amp; emergency Kill Switch
          </div>
        </Link>
      </div>

      <div className="grid-2">
        {/* QuantConnect vs Local Rust Parity Matrix */}
        <div className="card">
          <div className="card-title">
            <span>QuantConnect vs Local Rust Feature Matrix</span>
            <span className="badge badge-ok">LOCAL EDITION READY</span>
          </div>
          <div className="table-scroll">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Capability</th>
                  <th>QuantConnect</th>
                  <th>Local Rust Implementation</th>
                </tr>
              </thead>
              <tbody>
                {PARITY_MODULES.map((m) => (
                  <tr key={m.name}>
                    <td>
                      <div style={{ fontWeight: 600 }}>{m.name}</div>
                      <span className="badge badge-muted">{m.tag}</span>
                    </td>
                    <td className="muted" style={{ fontSize: 11.5 }}>{m.qc}</td>
                    <td style={{ fontSize: 11.5 }}>{m.local}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        {/* Strategy Library & Recent Backtests */}
        <div style={{ display: "flex", flexDirection: "column", gap: 12, minWidth: 0 }}>
          <div className="card">
            <div className="card-title">
              <span>Dynamic Strategy Workspace</span>
              <Link to="/" className="btn-sm">Open IDE</Link>
            </div>
            <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
              {projects.slice(0, 6).map((p) => (
                <div
                  key={p.id}
                  className="tree-item"
                  style={{ background: "var(--panel)", padding: "7px 10px" }}
                  onClick={() => navigate(`/?project=${encodeURIComponent(p.id)}`)}
                >
                  <div>
                    <div style={{ fontWeight: 600 }}>{p.manifest.name}</div>
                    <div className="muted" style={{ fontSize: 11 }}>{p.manifest.description}</div>
                  </div>
                  <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                    <span className={`badge badge-${p.manifest.language}`}>
                      {p.manifest.language.toUpperCase()}
                    </span>
                    <IconPlay size={12} />
                  </div>
                </div>
              ))}
            </div>
          </div>

          <div className="card" style={{ padding: 0, overflow: "hidden" }}>
            <div style={{ padding: "12px 14px 6px" }} className="card-title">
              <span>Recent Backtest Runs</span>
              <Link to="/backtests" className="btn-sm">View All</Link>
            </div>
            <div className="table-scroll">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Strategy</th>
                    <th>Return</th>
                    <th>Sharpe</th>
                    <th>P50 Latency</th>
                    <th>Report</th>
                  </tr>
                </thead>
                <tbody>
                  {backtests.length === 0 ? (
                    <tr>
                      <td colSpan={5} className="muted" style={{ textAlign: "center", padding: 18 }}>
                        No backtest runs recorded yet
                      </td>
                    </tr>
                  ) : (
                    backtests.slice(0, 5).map((b) => (
                      <tr key={b.id}>
                        <td>
                          <span style={{ fontWeight: 600 }}>{b.project_name}</span>
                        </td>
                        <td className={b.total_return_pct >= 0 ? "num-pos" : "num-neg"}>
                          {fmtPct(b.total_return_pct)}
                        </td>
                        <td className="mono">{b.sharpe_ratio.toFixed(2)}</td>
                        <td className="mono num-pos">{fmtLatencyUs(b.p50_us)}</td>
                        <td>
                          <a
                            href={`/api/backtests/${encodeURIComponent(b.id)}/report.html`}
                            target="_blank"
                            rel="noreferrer"
                            className="btn-sm"
                          >
                            <IconExternal size={11} /> HTML
                          </a>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
