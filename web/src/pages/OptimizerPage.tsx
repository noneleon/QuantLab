import { useCallback, useEffect, useMemo, useState } from "react";

import {
  api,
  DEFAULT_EXECUTION,
  fmtLatencyUs,
  fmtPct,
  type DatasetInfo,
  type OptimizationResult,
  type ParamRange,
  type StrategyProject,
} from "../api";
import { IconPlay, IconPlus, IconTrash } from "../components/Icons";
import { useToast } from "../components/Toast";

function inferParamRanges(parameters: Record<string, unknown>): ParamRange[] {
  const numericEntries: { name: string; val: number }[] = [];
  for (const [k, raw] of Object.entries(parameters ?? {})) {
    const num =
      typeof raw === "number"
        ? raw
        : typeof raw === "string" && raw.trim() !== "" && !Number.isNaN(Number(raw))
          ? Number(raw)
          : NaN;
    if (Number.isFinite(num) && num > 0) {
      numericEntries.push({ name: k, val: num });
    }
  }

  const nonAlloc = numericEntries.filter((e) => e.name !== "allocation");
  const chosen = (nonAlloc.length >= 2 ? nonAlloc : numericEntries).slice(0, 3);

  if (chosen.length === 0) {
    return [
      { name: "fast", min: 5, max: 20, step: 5, is_int: true },
      { name: "slow", min: 25, max: 55, step: 10, is_int: true },
    ];
  }

  return chosen.map(({ name, val }) => {
    const lower = name.toLowerCase();
    const looksFloat =
      !Number.isInteger(val) ||
      val < 2 ||
      lower.includes("std") ||
      lower.includes("_z") ||
      lower.includes("pct") ||
      lower.includes("mult") ||
      lower.includes("allocation") ||
      lower.includes("threshold") ||
      lower.includes("bps");

    if (!looksFloat) {
      const step = Math.max(1, Math.round(val * 0.25));
      const min = Math.max(2, val - step * 2);
      const max = Math.max(min + step, val + step * 2);
      return { name, min, max, step, is_int: true };
    }
    const step = Number(Math.max(0.05, Number((val * 0.25).toFixed(2))));
    const min = Number(Math.max(0.05, Number((val - step * 2).toFixed(2))));
    const max = Number((val + step * 2).toFixed(2));
    return { name, min, max, step, is_int: false };
  });
}

export function OptimizerPage() {
  const { notify } = useToast();
  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [history, setHistory] = useState<OptimizationResult[]>([]);
  const [activeResult, setActiveResult] = useState<OptimizationResult | null>(null);

  const [projectId, setProjectId] = useState("");
  const [dataset, setDataset] = useState("synth-spy-1m");
  const [method, setMethod] = useState<"grid" | "random">("grid");
  const [objective, setObjective] = useState("sharpe_ratio");
  const [maxTrials, setMaxTrials] = useState(27);
  const [wfEnabled, setWfEnabled] = useState(true);
  const [wfSplit, setWfSplit] = useState(0.7);
  const [ranges, setRanges] = useState<ParamRange[]>([
    { name: "fast", min: 5, max: 20, step: 5, is_int: true },
    { name: "slow", min: 25, max: 55, step: 10, is_int: true },
  ]);
  const [running, setRunning] = useState(false);

  const syncProjectDefaults = useCallback(
    (proj: StrategyProject | undefined, dsList: DatasetInfo[]) => {
      if (!proj) return;
      setRanges(inferParamRanges(proj.manifest.parameters ?? {}));
      const defDs = proj.manifest.default_dataset;
      if (defDs && (dsList.length === 0 || dsList.some((d) => d.name === defDs))) {
        setDataset(defDs);
      }
    },
    []
  );

  useEffect(() => {
    Promise.all([api.listProjects(), api.listDatasets(), api.listOptimizations()])
      .then(([p, d, h]) => {
        setProjects(p);
        setDatasets(d);
        setHistory(h);
        if (p[0]) {
          setProjectId(p[0].id);
          syncProjectDefaults(p[0], d);
        }
        if (h[0]) setActiveResult(h[0]);
      })
      .catch((e: Error) => notify(e.message, "err"));
  }, [notify, syncProjectDefaults]);

  const handleSelectProject = (nextId: string) => {
    setProjectId(nextId);
    const proj = projects.find((x) => x.id === nextId);
    syncProjectDefaults(proj, datasets);
  };

  const handleRun = async () => {
    if (!projectId || running) return;
    if (ranges.length === 0) {
      notify("Configure at least one numeric parameter range", "err");
      return;
    }
    setRunning(true);
    try {
      const proj = projects.find((x) => x.id === projectId);
      const res = await api.runOptimization({
        project_id: projectId,
        dataset,
        method,
        param_ranges: ranges,
        max_trials: maxTrials,
        objective,
        walk_forward_split: wfEnabled ? wfSplit : null,
        base_parameters: proj?.manifest.parameters ?? {},
        execution: DEFAULT_EXECUTION,
      });
      setActiveResult(res);
      setHistory((prev) => [res, ...prev]);
      notify(
        `Rayon completed ${res.trial_count} parallel trials in ${res.elapsed_ms.toFixed(1)} ms`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setRunning(false);
    }
  };

  const applyBestParams = async () => {
    if (!activeResult?.best_trial) return;
    try {
      const proj = await api.getProject(activeResult.project_id);
      await api.updateManifest(proj.id, {
        ...proj.manifest,
        parameters: activeResult.best_trial.parameters,
      });
      notify(`Applied optimal parameters to ${proj.manifest.name} (strategy.toml)`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const heatmap2D = useMemo(() => {
    if (!activeResult || activeResult.trials.length < 4) return null;
    const keys = Object.keys(activeResult.trials[0]?.parameters ?? {}).filter((k) => {
      const vals = new Set(activeResult.trials.map((t) => String(t.parameters[k])));
      return vals.size >= 2 && vals.size <= 14;
    });
    if (keys.length < 2) return null;
    const [kx, ky] = [keys[0]!, keys[1]!];
    const xVals = Array.from(
      new Set(activeResult.trials.map((t) => String(t.parameters[kx])))
    ).sort((a, b) => Number(a) - Number(b));
    const yVals = Array.from(
      new Set(activeResult.trials.map((t) => String(t.parameters[ky])))
    ).sort((a, b) => Number(a) - Number(b));

    const lookup = new Map<string, number>();
    let minObj = Infinity;
    let maxObj = -Infinity;
    for (const t of activeResult.trials) {
      const key = `${String(t.parameters[kx])}::${String(t.parameters[ky])}`;
      const prev = lookup.get(key);
      if (prev === undefined || t.objective_value > prev) {
        lookup.set(key, t.objective_value);
      }
      if (t.objective_value < minObj) minObj = t.objective_value;
      if (t.objective_value > maxObj) maxObj = t.objective_value;
    }
    return { kx, ky, xVals, yVals, lookup, minObj, maxObj };
  }, [activeResult]);

  const activeProj = projects.find((p) => p.id === projectId);

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Multi-Core Parallel Parameter Optimizer &amp; 2D Heatmap (Rayon + Walk-Forward)</h1>
          <div className="muted">
            Automatically detects numeric parameters from <code className="mono">strategy.toml</code>, sweeps parameter space across all CPU cores via Rayon, and validates In-Sample vs Out-of-Sample stability
          </div>
        </div>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "minmax(340px, 380px) minmax(0, 1fr)", gap: 14 }}>
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <div className="card-title">Optimization Job Setup</div>
          <div className="form-row">
            <label>Dynamic Strategy (Auto-Detects Parameters)</label>
            <select value={projectId} onChange={(e) => handleSelectProject(e.target.value)}>
              {projects.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.manifest.name} ({p.manifest.language.toUpperCase()})
                </option>
              ))}
            </select>
          </div>
          <div className="form-row">
            <label>Dataset</label>
            <select value={dataset} onChange={(e) => setDataset(e.target.value)}>
              {datasets.map((d) => (
                <option key={d.name} value={d.name}>
                  {d.name} ({d.row_count.toLocaleString()})
                </option>
              ))}
            </select>
          </div>
          <div className="grid-2">
            <div className="form-row">
              <label>Search Method</label>
              <select
                value={method}
                onChange={(e) => setMethod(e.target.value as "grid" | "random")}
              >
                <option value="grid">Grid Search</option>
                <option value="random">Random Search</option>
              </select>
            </div>
            <div className="form-row">
              <label>Objective Metric</label>
              <select value={objective} onChange={(e) => setObjective(e.target.value)}>
                <option value="sharpe_ratio">Sharpe Ratio</option>
                <option value="total_return_pct">Total Return (%)</option>
                <option value="sortino_ratio">Sortino Ratio</option>
                <option value="calmar_ratio">Calmar Ratio</option>
                <option value="profit_factor">Profit Factor</option>
              </select>
            </div>
          </div>
          <div className="grid-2">
            <div className="form-row">
              <label>Max Trials</label>
              <input
                type="number"
                value={maxTrials}
                min={2}
                max={200}
                onChange={(e) => setMaxTrials(Number(e.target.value))}
              />
            </div>
            <div className="form-row">
              <label>
                <input
                  type="checkbox"
                  checked={wfEnabled}
                  onChange={(e) => setWfEnabled(e.target.checked)}
                  style={{ marginRight: 5 }}
                />
                Walk-Forward IS ({Math.round(wfSplit * 100)}%)
              </label>
              <input
                type="range"
                min={0.5}
                max={0.85}
                step={0.05}
                value={wfSplit}
                disabled={!wfEnabled}
                onChange={(e) => setWfSplit(Number(e.target.value))}
              />
            </div>
          </div>

          <div className="card-title" style={{ marginTop: 6, marginBottom: 2 }}>
            <span>Parameter Space (Name / Min / Max / Step)</span>
            <div style={{ display: "flex", gap: 4 }}>
              {activeProj && (
                <button
                  className="btn-ghost btn-sm"
                  onClick={() => syncProjectDefaults(activeProj, datasets)}
                  title="Re-detect parameter ranges from strategy.toml"
                >
                  Auto-Detect
                </button>
              )}
              <button
                className="btn-sm"
                onClick={() =>
                  setRanges((r) => [
                    ...r,
                    { name: "param", min: 1, max: 10, step: 1, is_int: true },
                  ])
                }
              >
                <IconPlus size={12} /> Add
              </button>
            </div>
          </div>
          {ranges.map((r, idx) => (
            <div
              key={`${r.name}-${idx}`}
              style={{
                display: "grid",
                gridTemplateColumns: "86px 54px 54px 52px auto auto",
                gap: 4,
                alignItems: "center",
              }}
            >
              <input
                value={r.name}
                onChange={(e) =>
                  setRanges((prev) =>
                    prev.map((x, i) => (i === idx ? { ...x, name: e.target.value } : x))
                  )
                }
                placeholder="param"
                className="mono"
                style={{ fontSize: 11 }}
              />
              <input
                type="number"
                step={r.is_int ? 1 : 0.1}
                value={r.min}
                onChange={(e) =>
                  setRanges((prev) =>
                    prev.map((x, i) => (i === idx ? { ...x, min: Number(e.target.value) } : x))
                  )
                }
              />
              <input
                type="number"
                step={r.is_int ? 1 : 0.1}
                value={r.max}
                onChange={(e) =>
                  setRanges((prev) =>
                    prev.map((x, i) => (i === idx ? { ...x, max: Number(e.target.value) } : x))
                  )
                }
              />
              <input
                type="number"
                step={r.is_int ? 1 : 0.05}
                value={r.step}
                onChange={(e) =>
                  setRanges((prev) =>
                    prev.map((x, i) => (i === idx ? { ...x, step: Number(e.target.value) } : x))
                  )
                }
              />
              <label style={{ fontSize: 10, whiteSpace: "nowrap" }}>
                <input
                  type="checkbox"
                  checked={r.is_int}
                  onChange={(e) =>
                    setRanges((prev) =>
                      prev.map((x, i) =>
                        i === idx ? { ...x, is_int: e.target.checked } : x
                      )
                    )
                  }
                />
                int
              </label>
              <button
                className="btn-ghost btn-sm"
                onClick={() => setRanges((prev) => prev.filter((_, i) => i !== idx))}
              >
                <IconTrash size={11} />
              </button>
            </div>
          ))}

          <button className="btn-primary" onClick={handleRun} disabled={running}>
            <IconPlay size={13} /> {running ? "Running Parallel Sweep..." : "Launch Parallel Optimization"}
          </button>

          {history.length > 0 && (
            <div style={{ marginTop: 8 }}>
              <div className="card-title">Optimization History</div>
              <div
                style={{
                  display: "flex",
                  flexDirection: "column",
                  gap: 4,
                  maxHeight: 190,
                  overflowY: "auto",
                }}
              >
                {history.map((h) => (
                  <div
                    key={h.id}
                    className={`tree-item ${activeResult?.id === h.id ? "active" : ""}`}
                    onClick={() => setActiveResult(h)}
                  >
                    <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                      {h.project_name} ({h.trial_count} trials)
                    </span>
                    <span className="mono muted" style={{ flexShrink: 0 }}>
                      {h.elapsed_ms.toFixed(0)} ms
                    </span>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>

        <div style={{ display: "flex", flexDirection: "column", gap: 12, minWidth: 0 }}>
          {!activeResult ? (
            <div className="card muted" style={{ textAlign: "center", padding: 40 }}>
              Select a dynamic strategy on the left and launch a Rayon multi-core parameter sweep
            </div>
          ) : (
            <>
              <div className="card">
                <div
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    flexWrap: "wrap",
                    gap: 8,
                    marginBottom: 10,
                  }}
                >
                  <div>
                    <div style={{ fontWeight: 700, fontSize: 15 }}>
                      {activeResult.project_name} · {activeResult.trial_count} Parallel Trials
                    </div>
                    <div className="muted mono" style={{ fontSize: 11 }}>
                      Dataset: {activeResult.dataset_name} · Objective: {activeResult.objective} · Elapsed{" "}
                      {activeResult.elapsed_ms.toFixed(1)} ms
                    </div>
                  </div>
                  {activeResult.best_trial && (
                    <button className="btn-ok" onClick={applyBestParams}>
                      Write Best Params to TOML
                    </button>
                  )}
                </div>

                {activeResult.best_trial && (
                  <div className="kpi-grid">
                    <div className="kpi-box">
                      <div className="kpi-label">Best Objective</div>
                      <div className="kpi-val num-pos">
                        {activeResult.best_trial.objective_value.toFixed(3)}
                      </div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">In-Sample Return</div>
                      <div
                        className={`kpi-val ${
                          activeResult.best_trial.total_return_pct >= 0
                            ? "num-pos"
                            : "num-neg"
                        }`}
                      >
                        {fmtPct(activeResult.best_trial.total_return_pct)}
                      </div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">Out-of-Sample Return</div>
                      <div
                        className={`kpi-val ${
                          (activeResult.best_trial.oos_return_pct ?? 0) >= 0
                            ? "num-pos"
                            : "num-neg"
                        }`}
                      >
                        {activeResult.best_trial.oos_return_pct !== null
                          ? fmtPct(activeResult.best_trial.oos_return_pct)
                          : "—"}
                      </div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">Max Drawdown</div>
                      <div className="kpi-val num-neg">
                        -{activeResult.best_trial.max_drawdown_pct.toFixed(2)}%
                      </div>
                    </div>
                  </div>
                )}
              </div>

              {heatmap2D && (
                <div className="card">
                  <div className="card-title">
                    <span>
                      2D Parameter Objective Heatmap ({heatmap2D.ky} × {heatmap2D.kx})
                    </span>
                    <span className="mono muted">{activeResult.objective}</span>
                  </div>
                  <div style={{ overflowX: "auto" }}>
                    <table className="heatmap-table">
                      <thead>
                        <tr>
                          <th>
                            {heatmap2D.ky} \ {heatmap2D.kx}
                          </th>
                          {heatmap2D.xVals.map((xv) => (
                            <th key={xv}>{xv}</th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {heatmap2D.yVals.map((yv) => (
                          <tr key={yv}>
                            <td
                              className="heatmap-cell"
                              style={{ background: "var(--panel)" }}
                            >
                              {yv}
                            </td>
                            {heatmap2D.xVals.map((xv) => {
                              const val = heatmap2D.lookup.get(`${xv}::${yv}`);
                              const span = Math.max(
                                1e-6,
                                heatmap2D.maxObj - heatmap2D.minObj
                              );
                              const norm =
                                val === undefined
                                  ? 0
                                  : (val - heatmap2D.minObj) / span;
                              const bg =
                                val === undefined
                                  ? "var(--bg-subtle)"
                                  : `rgba(16, 185, 129, ${(0.1 + norm * 0.5).toFixed(2)})`;
                              return (
                                <td
                                  key={xv}
                                  className="heatmap-cell"
                                  style={{ background: bg }}
                                >
                                  {val === undefined ? "—" : val.toFixed(2)}
                                </td>
                              );
                            })}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              <div className="card" style={{ padding: 0, overflow: "auto", maxHeight: 440 }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>#</th>
                      <th>Parameters</th>
                      <th>IS Return</th>
                      <th>IS Sharpe</th>
                      <th>OOS Return</th>
                      <th>OOS Sharpe</th>
                      <th>Max DD</th>
                      <th>Trades</th>
                      <th>P99</th>
                    </tr>
                  </thead>
                  <tbody>
                    {activeResult.trials.map((t, i) => (
                      <tr key={t.trial_index}>
                        <td className="mono">{i + 1}</td>
                        <td className="mono" style={{ fontSize: 11 }}>
                          {Object.entries(t.parameters)
                            .map(([k, v]) => `${k}=${String(v)}`)
                            .join(" · ")}
                        </td>
                        <td className={t.total_return_pct >= 0 ? "num-pos" : "num-neg"}>
                          {fmtPct(t.total_return_pct)}
                        </td>
                        <td className="mono">{t.sharpe_ratio.toFixed(2)}</td>
                        <td
                          className={
                            t.oos_return_pct !== null && t.oos_return_pct >= 0
                              ? "num-pos"
                              : "num-neg"
                          }
                        >
                          {t.oos_return_pct !== null ? fmtPct(t.oos_return_pct) : "—"}
                        </td>
                        <td className="mono">
                          {t.oos_sharpe !== null ? t.oos_sharpe.toFixed(2) : "—"}
                        </td>
                        <td className="num-neg">-{t.max_drawdown_pct.toFixed(2)}%</td>
                        <td className="mono">{t.total_trades}</td>
                        <td className="mono">{fmtLatencyUs(t.p99_us)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
