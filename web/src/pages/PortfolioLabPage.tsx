import { useEffect, useState } from "react";

import {
  api,
  fmtPct,
  fmtUsd,
  type AllocationMode,
  type BacktestSummaryItem,
  type MetaPortfolioSpec,
  type PortfolioCombineResult,
} from "../api";
import {
  CorrelationMatrixGrid,
  DrawdownChart,
  EquityDrawdownChart,
} from "../components/Charts";
import { IconPlay, IconTrash } from "../components/Icons";
import { useToast } from "../components/Toast";

export function PortfolioLabPage() {
  const { notify } = useToast();
  const [runs, setRuns] = useState<BacktestSummaryItem[]>([]);
  const [selectedIds, setSelectedIds] = useState<string[]>([]);
  const [mode, setMode] = useState<AllocationMode>("hrp");
  const [weights, setWeights] = useState<Record<string, number>>({});
  const [capital, setCapital] = useState(100000);
  const [minWeight, setMinWeight] = useState(0);
  const [maxWeight, setMaxWeight] = useState(1);
  const [rebalSteps, setRebalSteps] = useState(21);
  const [rebalCostBps, setRebalCostBps] = useState(5);
  const [metaName, setMetaName] = useState("Core Multi-Strategy");
  const [metaSymbol, setMetaSymbol] = useState("SPY");
  const [metas, setMetas] = useState<MetaPortfolioSpec[]>([]);
  const [result, setResult] = useState<PortfolioCombineResult | null>(null);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    Promise.all([api.listBacktests(), api.listMetaPortfolios()])
      .then(([list, metaList]) => {
        setRuns(list);
        setMetas(metaList);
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
        min_weight: minWeight,
        max_weight: maxWeight,
        rebalance_every_steps: rebalSteps,
        rebalance_cost_bps: rebalCostBps,
      });
      setResult(res);
      notify(`Synthesized ${mode.toUpperCase()} multi-strategy portfolio`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setLoading(false);
    }
  };

  const handleSaveMeta = async () => {
    if (!result || result.allocations.length === 0) return;
    try {
      const runMap = new Map(runs.map((r) => [r.id, r]));
      const spec = await api.createMetaPortfolio({
        id: "",
        name: metaName.trim() || "Meta-Portfolio",
        mode: result.mode,
        initial_capital: capital,
        rebalance_every_steps: rebalSteps,
        rebalance_cost_bps: rebalCostBps,
        components: result.allocations.map((a) => ({
          project_id: a.project_id || runMap.get(a.run_id)?.project_id || "",
          project_name: a.project_name,
          symbol: metaSymbol.trim().toUpperCase() || "SPY",
          weight: a.weight,
        })),
        created_at: "",
      });
      setMetas((prev) => [spec, ...prev]);
      notify(`Saved Meta-Portfolio "${spec.name}"`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleDeployMeta = async (id: string, name: string) => {
    try {
      const snap = await api.deployMetaPortfolio(id);
      notify(
        `Deployed "${name}" unified-capital session (${snap.id.slice(0, 8)}) — view in Paper/Live Console`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleDeleteMeta = async (id: string) => {
    try {
      await api.deleteMetaPortfolio(id);
      setMetas((prev) => prev.filter((m) => m.id !== id));
      notify("Deleted Meta-Portfolio blueprint", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Multi-Strategy Portfolio Construction Lab</h1>
          <div className="muted">
            Synthesize uncorrelated strategy runs using Max-Sharpe, Min-Variance, Min-CVaR (95%), Hierarchical Risk Parity (HRP), or Risk-Parity with box constraints, rebalance friction costs, and unified-capital Meta-Portfolio deployment
          </div>
        </div>
      </div>

      <div className="split-workspace">
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <div className="card-title">Select Component Backtests ({selectedIds.length} selected)</div>
          <div style={{ maxHeight: 280, overflowY: "auto", display: "flex", flexDirection: "column", gap: 5 }}>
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
                onChange={(e) => setMode(e.target.value as AllocationMode)}
              >
                <option value="hrp">Hierarchical Risk Parity (HRP)</option>
                <option value="max_sharpe">Mean-Variance Max-Sharpe</option>
                <option value="min_variance">Mean-Variance Min-Variance</option>
                <option value="min_cvar">Minimum CVaR (95% Tail)</option>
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

          <div className="grid-2">
            <div className="form-row">
              <label>Min Weight (0–0.5)</label>
              <input
                type="number"
                step="0.05"
                min={0}
                max={0.5}
                value={minWeight}
                onChange={(e) => setMinWeight(Number(e.target.value))}
              />
            </div>
            <div className="form-row">
              <label>Max Weight (0.2–1.0)</label>
              <input
                type="number"
                step="0.05"
                min={0.1}
                max={1}
                value={maxWeight}
                onChange={(e) => setMaxWeight(Number(e.target.value))}
              />
            </div>
          </div>

          <div className="grid-2">
            <div className="form-row">
              <label>Rebalance Every (steps, 0=drift)</label>
              <input
                type="number"
                min={0}
                value={rebalSteps}
                onChange={(e) => setRebalSteps(Number(e.target.value))}
              />
            </div>
            <div className="form-row">
              <label>Rebalance Cost (bps)</label>
              <input
                type="number"
                step="0.5"
                min={0}
                value={rebalCostBps}
                onChange={(e) => setRebalCostBps(Number(e.target.value))}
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

          {metas.length > 0 && (
            <div style={{ marginTop: 8 }}>
              <div className="card-title">Saved Executable Meta-Portfolios</div>
              <div style={{ display: "flex", flexDirection: "column", gap: 5 }}>
                {metas.map((m) => (
                  <div
                    key={m.id}
                    className="tree-item"
                    style={{ justifyContent: "space-between", gap: 6 }}
                  >
                    <div style={{ minWidth: 0 }}>
                      <div style={{ fontWeight: 600 }}>{m.name}</div>
                      <div className="muted mono" style={{ fontSize: 10.5 }}>
                        {m.mode} · {m.components.length} sleeves · {fmtUsd(m.initial_capital)}
                      </div>
                    </div>
                    <div style={{ display: "flex", gap: 4 }}>
                      <button
                        className="btn-ok btn-sm"
                        onClick={() => handleDeployMeta(m.id, m.name)}
                      >
                        Deploy
                      </button>
                      <button
                        className="btn-ghost btn-sm"
                        aria-label={`Delete ${m.name}`}
                        onClick={() => handleDeleteMeta(m.id)}
                      >
                        <IconTrash size={11} />
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>

        <div style={{ display: "flex", flexDirection: "column", gap: 12, minWidth: 0 }}>
          {!result ? (
            <div className="card muted" style={{ textAlign: "center", padding: 48 }}>
              Check 2 or more backtest records on the left and click &ldquo;Synthesize Portfolio&rdquo; to solve institutional allocations, model turnover costs, and export an executable Meta-Portfolio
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
                    DD Reduction {result.drawdown_reduction_pct.toFixed(1)}%
                  </div>
                </div>
                <div className="kpi-box">
                  <div className="kpi-label">Turnover / Rebal Cost</div>
                  <div className="kpi-val">
                    {(result.total_turnover_pct ?? 0).toFixed(1)}%
                  </div>
                  <div className="kpi-sub">
                    {result.rebalance_count ?? 0} rebal · {fmtUsd(result.total_rebalance_cost_usd ?? 0)}
                  </div>
                </div>
              </div>

              <div className="card" style={{ display: "flex", gap: 8, alignItems: "flex-end", flexWrap: "wrap" }}>
                <div className="form-row" style={{ flex: 1, minWidth: 160, margin: 0 }}>
                  <label>Meta-Portfolio Name</label>
                  <input value={metaName} onChange={(e) => setMetaName(e.target.value)} />
                </div>
                <div className="form-row" style={{ width: 110, margin: 0 }}>
                  <label>Default Symbol</label>
                  <input value={metaSymbol} onChange={(e) => setMetaSymbol(e.target.value)} />
                </div>
                <button className="btn-ok" onClick={handleSaveMeta}>
                  Save as Executable Meta-Portfolio
                </button>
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
