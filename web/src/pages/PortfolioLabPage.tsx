import { useEffect, useState } from "react";

import {
  api,
  fmtPct,
  fmtUsd,
  type BacktestSummaryItem,
  type PortfolioCombineResult,
} from "../api";
import {
  CorrelationMatrixGrid,
  DrawdownChart,
  EquityDrawdownChart,
} from "../components/Charts";
import { IconPlay } from "../components/Icons";
import { useToast } from "../components/Toast";

export function PortfolioLabPage() {
  const { notify } = useToast();
  const [runs, setRuns] = useState<BacktestSummaryItem[]>([]);
  const [selectedIds, setSelectedIds] = useState<string[]>([]);
  const [mode, setMode] = useState<"equal_weight" | "inverse_volatility" | "custom">(
    "inverse_volatility"
  );
  const [weights, setWeights] = useState<Record<string, number>>({});
  const [capital, setCapital] = useState(100000);
  const [result, setResult] = useState<PortfolioCombineResult | null>(null);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    api
      .listBacktests()
      .then((list) => {
        setRuns(list);
        const initIds = list.slice(0, 3).map((x) => x.id);
        setSelectedIds(initIds);
        const wMap: Record<string, number> = {};
        list.forEach((x) => {
          wMap[x.id] = 1;
        });
        setWeights(wMap);
      })
      .catch((e: Error) => notify(e.message, "err"));
  }, [notify]);

  const toggleRun = (id: string) => {
    setSelectedIds((prev) =>
      prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]
    );
  };

  const handleCombine = async () => {
    if (selectedIds.length < 2) {
      notify("Select at least 2 backtest runs to combine into a portfolio", "err");
      return;
    }
    setLoading(true);
    try {
      const res = await api.combinePortfolios({
        run_ids: selectedIds,
        mode,
        custom_weights: selectedIds.map((id) => weights[id] ?? 1),
        initial_capital: capital,
      });
      setResult(res);
      notify("Combined multi-strategy portfolio equity & correlation matrix", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Multi-Strategy Portfolio Construction Lab</h1>
          <div className="muted">
            Synthesize multiple uncorrelated strategy runs into a unified portfolio ledger using Inverse-Volatility Risk-Parity, Equal-Weight, or Custom allocations
          </div>
        </div>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "minmax(320px, 360px) minmax(0, 1fr)", gap: 14 }}>
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <div className="card-title">Select Component Backtests ({selectedIds.length} selected)</div>
          <div style={{ maxHeight: 340, overflowY: "auto", display: "flex", flexDirection: "column", gap: 5 }}>
            {runs.length < 2 ? (
              <div className="muted" style={{ padding: 14 }}>
                Execute at least 2 strategy backtests in Strategy IDE first to construct a multi-strategy portfolio.
              </div>
            ) : (
              runs.map((r) => {
                const checked = selectedIds.includes(r.id);
                return (
                  <div
                    key={r.id}
                    className={`tree-item ${checked ? "active" : ""}`}
                    onClick={() => toggleRun(r.id)}
                  >
                    <div style={{ display: "flex", alignItems: "center", gap: 7, minWidth: 0 }}>
                      <input type="checkbox" checked={checked} readOnly />
                      <div style={{ overflow: "hidden" }}>
                        <div style={{ fontWeight: 600, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                          {r.project_name}
                        </div>
                        <div className="muted mono" style={{ fontSize: 10.5 }}>
                          {r.dataset_name} · {fmtPct(r.total_return_pct)} · Sharpe{" "}
                          {r.sharpe_ratio.toFixed(2)}
                        </div>
                      </div>
                    </div>
                    {mode === "custom" && checked && (
                      <input
                        type="number"
                        step="0.1"
                        min="0"
                        value={weights[r.id] ?? 1}
                        onClick={(e) => e.stopPropagation()}
                        onChange={(e) =>
                          setWeights((prev) => ({ ...prev, [r.id]: Number(e.target.value) }))
                        }
                        style={{ width: 58 }}
                      />
                    )}
                  </div>
                );
              })
            )}
          </div>

          <div className="grid-2">
            <div className="form-row">
              <label>Allocation Model</label>
              <select
                value={mode}
                onChange={(e) =>
                  setMode(
                    e.target.value as "equal_weight" | "inverse_volatility" | "custom"
                  )
                }
              >
                <option value="inverse_volatility">Inverse-Volatility (Risk-Parity)</option>
                <option value="equal_weight">Equal Weight (1/N)</option>
                <option value="custom">Custom Weights</option>
              </select>
            </div>
            <div className="form-row">
              <label>Portfolio Capital ($)</label>
              <input
                type="number"
                value={capital}
                onChange={(e) => setCapital(Number(e.target.value))}
              />
            </div>
          </div>

          <button
            className="btn-primary"
            onClick={handleCombine}
            disabled={loading || selectedIds.length < 2}
          >
            <IconPlay size={13} /> {loading ? "Synthesizing..." : "Synthesize Portfolio"}
          </button>
        </div>

        <div style={{ display: "flex", flexDirection: "column", gap: 12, minWidth: 0 }}>
          {!result ? (
            <div className="card muted" style={{ textAlign: "center", padding: 48 }}>
              Check 2 or more backtest records on the left and click &ldquo;Synthesize Portfolio&rdquo; to compute Risk-Parity weights and diversification metrics
            </div>
          ) : (
            <>
              <div className="kpi-grid">
                <div className="kpi-box">
                  <div className="kpi-label">Combined Return</div>
                  <div
                    className={`kpi-val ${
                      result.metrics.total_return_pct >= 0 ? "num-pos" : "num-neg"
                    }`}
                  >
                    {fmtPct(result.metrics.total_return_pct)}
                  </div>
                  <div className="kpi-sub">{fmtUsd(result.metrics.final_equity)}</div>
                </div>
                <div className="kpi-box">
                  <div className="kpi-label">Portfolio Sharpe / Sortino</div>
                  <div className="kpi-val">{result.metrics.sharpe_ratio.toFixed(2)}</div>
                  <div className="kpi-sub">Sortino {result.metrics.sortino_ratio.toFixed(2)}</div>
                </div>
                <div className="kpi-box">
                  <div className="kpi-label">Portfolio Max DD</div>
                  <div className="kpi-val num-neg">
                    -{result.metrics.max_drawdown_pct.toFixed(2)}%
                  </div>
                  <div className="kpi-sub">
                    Avg Standalone DD -{result.avg_standalone_dd_pct.toFixed(2)}%
                  </div>
                </div>
                <div className="kpi-box">
                  <div className="kpi-label">Drawdown Reduction</div>
                  <div className="kpi-val num-pos">
                    {result.drawdown_reduction_pct.toFixed(1)}%
                  </div>
                  <div className="kpi-sub">Diversification Benefit</div>
                </div>
              </div>

              <div className="card">
                <div className="card-title">Combined Portfolio Equity &amp; Underwater Drawdown</div>
                <EquityDrawdownChart points={result.combined_equity} height={220} />
                <div style={{ marginTop: 10 }}>
                  <DrawdownChart points={result.combined_equity} height={105} />
                </div>
              </div>

              <div
                style={{
                  display: "grid",
                  gridTemplateColumns: "repeat(auto-fit, minmax(300px, 1fr))",
                  gap: 12,
                }}
              >
                <div className="card" style={{ padding: 0, overflow: "auto" }}>
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Component Strategy</th>
                        <th>Weight</th>
                        <th>Standalone Ret</th>
                        <th>Sharpe</th>
                        <th>Max DD</th>
                      </tr>
                    </thead>
                    <tbody>
                      {result.allocations.map((a, idx) => (
                        <tr key={a.run_id}>
                          <td style={{ fontWeight: 600 }}>
                            #{idx + 1} {a.project_name}
                          </td>
                          <td className="mono" style={{ color: "var(--brand)", fontWeight: 700 }}>
                            {(a.weight * 100).toFixed(1)}%
                          </td>
                          <td className={a.standalone_return_pct >= 0 ? "num-pos" : "num-neg"}>
                            {fmtPct(a.standalone_return_pct)}
                          </td>
                          <td className="mono">{a.standalone_sharpe.toFixed(2)}</td>
                          <td className="num-neg">-{a.standalone_max_dd_pct.toFixed(2)}%</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>

                <div className="card">
                  <div className="card-title">Strategy Return Correlation Matrix (Hover for Full Name)</div>
                  <CorrelationMatrixGrid
                    labels={result.allocations.map(
                      (a, idx) => `#${idx + 1} ${a.project_name}`
                    )}
                    matrix={result.correlation_matrix}
                  />
                </div>
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
