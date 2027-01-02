import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import {
  api,
  DEFAULT_EXECUTION,
  fmtLatencyUs,
  fmtPct,
  type DatasetInfo,
  type OptimizationJobSnapshot,
  type OptimizationMethod,
  type OptimizationResult,
  type ParamRange,
  type StrategyProject,
} from "../api";
import { EquityDrawdownChart, heatmapCellStyle } from "../components/Charts";
import { IconPlay, IconPlus, IconTrash } from "../components/Icons";
import { ParetoFrontierChart } from "../components/ParetoFrontierChart";
import { useToast } from "../components/Toast";
import { useReconnectingWebSocket } from "../hooks/useReconnectingWebSocket";
import { useTheme } from "../theme";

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
  const { theme } = useTheme();
  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [history, setHistory] = useState<OptimizationResult[]>([]);
  const [activeResult, setActiveResult] = useState<OptimizationResult | null>(null);
  const [activeJob, setActiveJob] = useState<OptimizationJobSnapshot | null>(null);

  const [projectId, setProjectId] = useState("");
  const [dataset, setDataset] = useState("synth-spy-1m");
  const [method, setMethod] = useState<OptimizationMethod>("grid");
  const [objective, setObjective] = useState("sharpe_ratio");
  const [secondaryObjective, setSecondaryObjective] = useState("max_drawdown_pct");
  const [maxTrials, setMaxTrials] = useState(27);
  const [wfEnabled, setWfEnabled] = useState(true);
  const [wfMode, setWfMode] = useState<
    "single" | "rolling" | "anchored" | "combinatorial_purged_cv"
  >("single");
  const [wfWindows, setWfWindows] = useState(4);
  const [wfSplit, setWfSplit] = useState(0.7);
  const [cpcvGroups, setCpcvGroups] = useState(6);
  const [cpcvTestGroups, setCpcvTestGroups] = useState(2);
  const [purgeBars, setPurgeBars] = useState(10);
  const [embargoPct, setEmbargoPct] = useState(0.01);
  const [ranges, setRanges] = useState<ParamRange[]>([
    { name: "fast", min: 5, max: 20, step: 5, is_int: true },
    { name: "slow", min: 25, max: 55, step: 10, is_int: true },
  ]);
  const [running, setRunning] = useState(false);
  const activeJobIdRef = useRef<string | null>(null);
  const handledTerminalRef = useRef<Set<string>>(new Set());

  const finalizeJob = useCallback(
    async (jobId: string, statusHint?: string) => {
      if (handledTerminalRef.current.has(jobId)) return;
      handledTerminalRef.current.add(jobId);
      try {
        const snap = await api.getOptimizationJob(jobId);
        if (activeJobIdRef.current === jobId) {
          setActiveJob(snap);
          setRunning(false);
        }
        if (snap.status === "completed" && snap.result) {
          setActiveResult(snap.result);
          setHistory((prev) => [
            snap.result!,
            ...prev.filter((item) => item.id !== snap.result!.id),
          ]);
          notify(
            `Rayon completed ${snap.result.trial_count} parallel trials in ${snap.result.elapsed_ms.toFixed(1)} ms`,
            "ok"
          );
        } else if (snap.status === "cancelled" || statusHint === "cancelled") {
          notify("Optimization job cancelled", "info");
        } else if (snap.status === "failed") {
          notify(snap.error || "Optimization job failed", "err");
        }
      } catch (e) {
        if (activeJobIdRef.current === jobId) {
          setRunning(false);
        }
        notify((e as Error).message, "err");
      }
    },
    [notify]
  );

  useReconnectingWebSocket("/ws/engine", (raw) => {
    try {
      const msg = JSON.parse(raw) as Record<string, unknown>;
      if (msg.type !== "optimization_progress") return;
      const jid = String(msg.job_id ?? "");
      if (!jid || jid !== activeJobIdRef.current) return;
      const st = String(msg.status ?? "running") as OptimizationJobSnapshot["status"];
      setActiveJob((prev) =>
        prev && prev.job_id === jid
          ? {
              ...prev,
              status: st,
              completed: Number(msg.completed ?? prev.completed),
              total: Number(msg.total ?? prev.total),
              pct: Number(msg.pct ?? prev.pct),
              best_objective:
                typeof msg.best_objective === "number"
                  ? msg.best_objective
                  : prev.best_objective,
              elapsed_ms: Number(msg.elapsed_ms ?? prev.elapsed_ms),
            }
          : prev
      );
      if (st === "completed" || st === "cancelled" || st === "failed") {
        void finalizeJob(jid, st);
      }
    } catch {
      // Ignore unrelated malformed frames.
    }
  });

  // HTTP poll fallback when WebSocket updates are delayed or unavailable.
  useEffect(() => {
    if (!running || !activeJob?.job_id) return;
    const jid = activeJob.job_id;
    const id = window.setInterval(() => {
      if (handledTerminalRef.current.has(jid)) return;
      void api
        .getOptimizationJob(jid)
        .then((snap) => {
          if (activeJobIdRef.current !== jid) return;
          if (snap.status === "running") {
            setActiveJob(snap);
          } else {
            void finalizeJob(jid, snap.status);
          }
        })
        .catch(() => {
          // Ignore transient poll errors while WS may still be active.
        });
    }, 1000);
    return () => window.clearInterval(id);
  }, [running, activeJob?.job_id, finalizeJob]);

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
      const job = await api.startOptimizationJob({
        project_id: projectId,
        dataset,
        method,
        param_ranges: ranges,
        max_trials: maxTrials,
        objective,
        secondary_objective: method === "nsga2" ? secondaryObjective : null,
        walk_forward_split: wfEnabled ? wfSplit : null,
        walk_forward_mode: wfEnabled ? wfMode : "single",
        walk_forward_windows:
          wfEnabled && (wfMode === "rolling" || wfMode === "anchored") ? wfWindows : null,
        cpcv_groups: wfEnabled && wfMode === "combinatorial_purged_cv" ? cpcvGroups : null,
        cpcv_test_groups:
          wfEnabled && wfMode === "combinatorial_purged_cv" ? cpcvTestGroups : null,
        purge_bars: wfEnabled && wfMode === "combinatorial_purged_cv" ? purgeBars : null,
        embargo_pct: wfEnabled && wfMode === "combinatorial_purged_cv" ? embargoPct : null,
        base_parameters: proj?.manifest.parameters ?? {},
        execution: DEFAULT_EXECUTION,
      });
      activeJobIdRef.current = job.job_id;
      setActiveJob(job);
      if (job.status !== "running") {
        void finalizeJob(job.job_id, job.status);
      }
    } catch (e) {
      setRunning(false);
      notify((e as Error).message, "err");
    }
  };

  const handleCancelJob = async () => {
    if (!activeJob || activeJob.status !== "running") return;
    try {
      const cancelled = await api.cancelOptimizationJob(activeJob.job_id);
      handledTerminalRef.current.add(activeJob.job_id);
      setActiveJob(cancelled);
      setRunning(false);
      notify("Optimization job cancelled", "info");
    } catch (e) {
      notify((e as Error).message, "err");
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

      <div className="split-workspace">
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
                aria-label="Search Method"
                value={method}
                onChange={(e) => setMethod(e.target.value as OptimizationMethod)}
              >
                <option value="grid">Grid Search</option>
                <option value="random">Random Search</option>
                <option value="latin_hypercube">Latin Hypercube (LHS)</option>
                <option value="bayesian_tpe">Bayesian (TPE)</option>
                <option value="nsga2">NSGA-II Multi-Objective Pareto</option>
              </select>
            </div>
            <div className="form-row">
              <label>Objective Metric</label>
              <select aria-label="Objective Metric" value={objective} onChange={(e) => setObjective(e.target.value)}>
                <option value="sharpe_ratio">Sharpe Ratio</option>
                <option value="total_return_pct">Total Return (%)</option>
                <option value="sortino_ratio">Sortino Ratio</option>
                <option value="calmar_ratio">Calmar Ratio</option>
                <option value="profit_factor">Profit Factor</option>
              </select>
            </div>
          </div>
          {method === "nsga2" && (
            <div className="form-row">
              <label>Secondary Objective (Pareto Axis 2)</label>
              <select
                aria-label="Secondary Objective"
                value={secondaryObjective}
                onChange={(e) => setSecondaryObjective(e.target.value)}
              >
                <option value="max_drawdown_pct">Minimize Max Drawdown (%)</option>
                <option value="sortino_ratio">Sortino Ratio</option>
                <option value="calmar_ratio">Calmar Ratio</option>
                <option value="total_return_pct">Total Return (%)</option>
                <option value="sharpe_ratio">Sharpe Ratio</option>
              </select>
            </div>
          )}
          <div className="grid-2">
            <div className="form-row">
              <label>Max Trials</label>
              <input
                type="number"
                value={maxTrials}
                min={2}
                max={5000}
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
          {wfEnabled && (
            <div className="grid-2">
              <div className="form-row">
                <label>Walk-Forward Mode</label>
                <select
                  aria-label="Walk-Forward Mode"
                  value={wfMode}
                  onChange={(e) =>
                    setWfMode(
                      e.target.value as
                        | "single"
                        | "rolling"
                        | "anchored"
                        | "combinatorial_purged_cv"
                    )
                  }
                >
                  <option value="single">Single Split (IS / OOS)</option>
                  <option value="rolling">Rolling Matrix (Multi-Fold)</option>
                  <option value="anchored">Anchored Matrix (Expanding IS)</option>
                  <option value="combinatorial_purged_cv">
                    Combinatorial Purged CV (CPCV)
                  </option>
                </select>
              </div>
              <div className="form-row">
                <label>Matrix Folds</label>
                <input
                  type="number"
                  min={2}
                  max={10}
                  disabled={wfMode === "single" || wfMode === "combinatorial_purged_cv"}
                  value={wfWindows}
                  onChange={(e) => setWfWindows(Number(e.target.value))}
                />
              </div>
            </div>
          )}
          {wfEnabled && wfMode === "combinatorial_purged_cv" && (
            <div className="grid-2" data-testid="cpcv-controls">
              <div className="form-row">
                <label>CPCV Groups (N)</label>
                <input
                  aria-label="CPCV Groups (N)"
                  type="number"
                  min={4}
                  max={12}
                  value={cpcvGroups}
                  onChange={(e) => setCpcvGroups(Number(e.target.value) || 6)}
                />
              </div>
              <div className="form-row">
                <label>Test Groups (k)</label>
                <input
                  aria-label="CPCV Test Groups (k)"
                  type="number"
                  min={1}
                  max={4}
                  value={cpcvTestGroups}
                  onChange={(e) => setCpcvTestGroups(Number(e.target.value) || 2)}
                />
              </div>
              <div className="form-row">
                <label>Purge Bars</label>
                <input
                  aria-label="CPCV Purge Bars"
                  type="number"
                  min={0}
                  max={500}
                  value={purgeBars}
                  onChange={(e) => setPurgeBars(Number(e.target.value) || 0)}
                />
              </div>
              <div className="form-row">
                <label>Embargo Fraction</label>
                <input
                  aria-label="CPCV Embargo Fraction"
                  type="number"
                  step="0.005"
                  min={0}
                  max={0.25}
                  value={embargoPct}
                  onChange={(e) => setEmbargoPct(Number(e.target.value) || 0)}
                />
              </div>
            </div>
          )}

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
            <div key={`${r.name}-${idx}`} className="param-range-row">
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
                aria-label={`Remove parameter ${r.name}`}
              >
                <IconTrash size={11} />
              </button>
            </div>
          ))}

          <div style={{ display: "flex", gap: 6 }}>
            <button
              className="btn-primary"
              style={{ flex: 1 }}
              onClick={handleRun}
              disabled={running}
            >
              <IconPlay size={13} />{" "}
              {running ? "Running Parallel Sweep..." : "Launch Parallel Optimization"}
            </button>
            {running && activeJob && (
              <button
                className="btn-bad"
                onClick={handleCancelJob}
                title="Cooperatively cancel the running optimization job"
              >
                Cancel Optimization
              </button>
            )}
          </div>

          {activeJob && (
            <div
              className="card"
              style={{
                padding: 10,
                background: "var(--panel-2)",
                display: "flex",
                flexDirection: "column",
                gap: 6,
              }}
              data-testid="optimizer-job-progress"
            >
              <div
                style={{
                  display: "flex",
                  justifyContent: "space-between",
                  alignItems: "center",
                  fontSize: 11.5,
                }}
              >
                <span style={{ fontWeight: 700, textTransform: "uppercase" }}>
                  Job Status: {activeJob.status}
                </span>
                <span className="mono muted">
                  {activeJob.completed} / {activeJob.total} ({activeJob.pct.toFixed(1)}%)
                </span>
              </div>
              <div className="lat-bar-track" style={{ height: 8 }}>
                <div
                  className="lat-bar-fill"
                  style={{
                    width: `${Math.min(100, Math.max(0, activeJob.pct))}%`,
                    background:
                      activeJob.status === "cancelled"
                        ? "var(--warn)"
                        : activeJob.status === "failed"
                          ? "var(--bad)"
                          : "var(--accent)",
                  }}
                />
              </div>
              <div
                className="mono muted"
                style={{ display: "flex", justifyContent: "space-between", fontSize: 10.5 }}
              >
                <span>
                  Best: {activeJob.best_objective !== null ? activeJob.best_objective.toFixed(3) : "—"}
                </span>
                <span>{activeJob.elapsed_ms.toFixed(0)} ms</span>
              </div>
            </div>
          )}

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
                    <div className="kpi-box">
                      <div className="kpi-label">Deflated Sharpe (DSR)</div>
                      <div
                        className={`kpi-val ${
                          (activeResult.deflated_sharpe_ratio ?? 0) >= 0.5
                            ? "num-pos"
                            : "num-neg"
                        }`}
                      >
                        {((activeResult.deflated_sharpe_ratio ?? 0) * 100).toFixed(1)}%
                      </div>
                      <div className="kpi-sub">
                        E[max SR] {(activeResult.expected_max_sharpe ?? 0).toFixed(2)}
                        {activeResult.pbo_estimate !== undefined &&
                        (activeResult.walk_forward_folds?.length ?? 0) > 0
                          ? ` · PBO ${(activeResult.pbo_estimate * 100).toFixed(0)}%`
                          : ""}
                      </div>
                    </div>
                  </div>
                )}
              </div>

              {(activeResult.method === "nsga2" ||
                (activeResult.pareto_frontier?.length ?? 0) > 0) && (
                <ParetoFrontierChart result={activeResult} />
              )}

              {(activeResult.cpcv_path_count ?? 0) > 0 && (
                <div
                  className="card"
                  data-testid="cpcv-summary"
                  style={{
                    display: "flex",
                    flexWrap: "wrap",
                    gap: 16,
                    alignItems: "center",
                    fontSize: 12,
                  }}
                >
                  <strong>
                    CPCV ({activeResult.cpcv_path_count} paths)
                  </strong>
                  <span className="mono">
                    P10 {(activeResult.cpcv_oos_sharpe_p10 ?? 0).toFixed(2)}
                  </span>
                  <span className="mono">
                    Median {(activeResult.cpcv_oos_sharpe_median ?? 0).toFixed(2)}
                  </span>
                  <span className="mono">
                    P90 {(activeResult.cpcv_oos_sharpe_p90 ?? 0).toFixed(2)}
                  </span>
                  <span className="mono">
                    PBO {((activeResult.pbo_estimate ?? 0) * 100).toFixed(1)}%
                  </span>
                  {activeResult.used_streaming && (
                    <span className="badge badge-python">STREAMING PARQUET</span>
                  )}
                </div>
              )}

              {activeResult.walk_forward_folds &&
                activeResult.walk_forward_folds.length > 0 && (
                  <div className="card">
                    <div className="card-title">
                      <span>
                        Walk-Forward Matrix ({activeResult.walk_forward_mode?.toUpperCase()} ·{" "}
                        {activeResult.walk_forward_folds.length} Folds)
                      </span>
                      {activeResult.stitched_oos_metrics && (
                        <span className="mono muted">
                          Composite OOS Return{" "}
                          {fmtPct(activeResult.stitched_oos_metrics.total_return_pct)} · Sharpe{" "}
                          {activeResult.stitched_oos_metrics.sharpe_ratio.toFixed(2)}
                        </span>
                      )}
                    </div>
                    {activeResult.stitched_oos_equity &&
                      activeResult.stitched_oos_equity.length > 1 && (
                        <div style={{ marginBottom: 12 }}>
                          <EquityDrawdownChart
                            points={activeResult.stitched_oos_equity}
                            height={180}
                          />
                        </div>
                      )}
                    <div className="table-scroll">
                      <table className="data-table">
                        <thead>
                          <tr>
                            <th>Fold</th>
                            <th>Best Params</th>
                            <th>IS Sharpe</th>
                            <th>OOS Sharpe</th>
                            <th>OOS Return</th>
                            <th>OOS Max DD</th>
                            <th>Efficiency</th>
                          </tr>
                        </thead>
                        <tbody>
                          {activeResult.walk_forward_folds.map((f) => (
                            <tr key={f.fold_index}>
                              <td className="mono">#{f.fold_index}</td>
                              <td className="mono" style={{ fontSize: 10.5 }}>
                                {Object.entries(f.best_parameters)
                                  .map(([k, v]) => `${k}=${String(v)}`)
                                  .join(", ")}
                              </td>
                              <td className="mono">{f.is_sharpe.toFixed(2)}</td>
                              <td
                                className={
                                  f.oos_sharpe >= 0 ? "num-pos mono" : "num-neg mono"
                                }
                              >
                                {f.oos_sharpe.toFixed(2)}
                              </td>
                              <td
                                className={
                                  f.oos_return_pct >= 0 ? "num-pos" : "num-neg"
                                }
                              >
                                {fmtPct(f.oos_return_pct)}
                              </td>
                              <td className="num-neg">
                                -{f.oos_max_dd_pct.toFixed(2)}%
                              </td>
                              <td className="mono">{f.efficiency_ratio.toFixed(2)}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                )}

              {heatmap2D && (
                <div className="card">
                  <div className="card-title">
                    <span>
                      2D Parameter Objective Heatmap ({heatmap2D.ky} × {heatmap2D.kx})
                    </span>
                    <span className="mono muted">{activeResult.objective}</span>
                  </div>
                  <div className="table-scroll">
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
                              const cellStyle =
                                val === undefined
                                  ? heatmapCellStyle("neutral", 0, theme)
                                  : heatmapCellStyle("pos", norm, theme);
                              return (
                                <td
                                  key={xv}
                                  className="heatmap-cell"
                                  style={cellStyle}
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

              <div className="card table-scroll" style={{ padding: 0, overflowY: "auto", maxHeight: 440 }}>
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
