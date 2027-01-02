import type { EditorState } from "@codemirror/state";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";

import {
  api,
  DEFAULT_EXECUTION,
  fmtLatencyUs,
  fmtPct,
  parseDiagnosticLine,
  type BacktestRunRecord,
  type DatasetInfo,
  type ExecutionConfig,
  type IndicatorDescriptor,
  type LogEntry,
  type MonteCarloResult,
  type RiskConfig,
  type StrategyLanguage,
  type StrategyProject,
  type ValidationOutcome,
} from "../api";
import { CodeEditor } from "../components/CodeEditor";
import { IconBook, IconCheck, IconPlay, IconZap } from "../components/Icons";
import { useToast } from "../components/Toast";
import { setIdeHasDirtyTabs } from "../dirtyGuard";
import { useReconnectingWebSocket } from "../hooks/useReconnectingWebSocket";
import {
  IdeApiDocsDrawer,
  IdeExecutionDrawer,
} from "./ide/IdeExecutionAndApiDrawers";
import { IdeExplorerSidebar } from "./ide/IdeExplorerSidebar";
import { IdeProjectModals, type IdeDialogState } from "./ide/IdeProjectModals";
import { IdeResultsDock, type ResultTab } from "./ide/IdeResultsDock";

interface OpenTab {
  path: string;
  content: string;
  savedContent: string;
}

const FALLBACK_RISK: RiskConfig = {
  max_order_qty: 10000,
  max_order_notional: 500000,
  max_position_weight: 1.5,
  max_drawdown_pct: 35,
  fat_finger_bps: 500,
  kill_switch_active: false,
};

export function IdeWorkspace() {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const { notify } = useToast();

  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [templates, setTemplates] = useState<StrategyProject[]>([]);
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [indicatorsCatalog, setIndicatorsCatalog] = useState<IndicatorDescriptor[]>([]);
  const [activeProjectId, setActiveProjectId] = useState<string>(
    searchParams.get("project") ?? ""
  );
  const [activeProject, setActiveProject] = useState<StrategyProject | null>(null);

  const [sidebarWidth, setSidebarWidth] = useState(() =>
    typeof window !== "undefined" && window.innerWidth <= 1380 ? 216 : 244
  );
  const [resultsWidth, setResultsWidth] = useState(() =>
    typeof window !== "undefined" && window.innerWidth <= 1380 ? 454 : 492
  );
  const [hideSidebar, setHideSidebar] = useState(false);
  const [showApiDocs, setShowApiDocs] = useState(false);
  const [isCompactIde, setIsCompactIde] = useState(() =>
    typeof window !== "undefined" ? window.innerWidth <= 1100 : false
  );
  const [compactPane, setCompactPane] = useState<"explorer" | "editor" | "results">("editor");
  const [draggingSide, setDraggingSide] = useState<"left" | "right" | null>(null);
  const dragOriginRef = useRef<{ startX: number; startW: number } | null>(null);

  useEffect(() => {
    const onResize = () => {
      setIsCompactIde(window.innerWidth <= 1100);
    };
    window.addEventListener("resize", onResize);
    return () => window.removeEventListener("resize", onResize);
  }, []);

  const [tabs, setTabs] = useState<OpenTab[]>([]);
  const [activeTabPath, setActiveTabPath] = useState<string>("");
  const [jumpToLine, setJumpToLine] = useState<{ line: number; seq: number } | null>(null);
  const editorStateCacheRef = useRef<Map<string, EditorState>>(new Map());
  const [cacheEpoch, setCacheEpoch] = useState(0);

  const [selectedDataset, setSelectedDataset] = useState<string>("synth-spy-1m");
  const [auxiliaryDatasets, setAuxiliaryDatasets] = useState<string[]>([]);
  const [benchmarkSymbol, setBenchmarkSymbol] = useState<string>("");
  const [overrideRisk, setOverrideRisk] = useState<boolean>(false);
  const [riskCfg, setRiskCfg] = useState<RiskConfig>(FALLBACK_RISK);
  const [params, setParams] = useState<Record<string, string>>({});
  const [execCfg, setExecCfg] = useState<ExecutionConfig>(() => {
    try {
      const raw = localStorage.getItem("quantlab.v34.exec_defaults");
      if (raw) {
        const d = JSON.parse(raw);
        return {
          ...DEFAULT_EXECUTION,
          exchange_calendar: d.exchange_calendar || null,
          fee_model: d.fee_model || "standard",
          tax_lot_method: d.tax_lot_method || "average_cost",
          margin_model: d.margin_model || "reg_t_standard",
          enable_wash_sale_tracking: Boolean(d.enable_wash_sale_tracking),
          enable_drip: Boolean(d.enable_drip),
        };
      }
    } catch {
      // ignore storage errors
    }
    return DEFAULT_EXECUTION;
  });
  const [startDateInput, setStartDateInput] = useState<string>("");
  const [endDateInput, setEndDateInput] = useState<string>("");
  const [maxEventsInput, setMaxEventsInput] = useState<string>("");
  const [showExecPopover, setShowExecPopover] = useState(false);

  const [validation, setValidation] = useState<ValidationOutcome | null>(null);
  const [statusMsg, setStatusMsg] = useState<string>("");
  const [errorMsg, setErrorMsg] = useState<string>("");

  const [running, setRunning] = useState(false);
  const [progress, setProgress] = useState<{ pct: number; p99_us: number; equity: number } | null>(
    null
  );
  const [liveLogs, setLiveLogs] = useState<LogEntry[]>([]);
  const [result, setResult] = useState<BacktestRunRecord | null>(null);
  const [mcResult, setMcResult] = useState<MonteCarloResult | null>(null);
  const [mcLoading, setMcLoading] = useState(false);
  const [resultTab, setResultTab] = useState<ResultTab>("tearsheet");

  const [showNewModal, setShowNewModal] = useState(false);
  const [dialog, setDialog] = useState<IdeDialogState | null>(null);

  const runningRef = useRef(false);
  runningRef.current = running;
  const activeRunIdRef = useRef<string | null>(null);

  const hasDirtyTabs = useMemo(
    () => tabs.some((t) => t.content !== t.savedContent),
    [tabs]
  );

  useEffect(() => {
    setIdeHasDirtyTabs(hasDirtyTabs);
  }, [hasDirtyTabs]);

  useEffect(() => {
    return () => {
      setIdeHasDirtyTabs(false);
    };
  }, []);

  useEffect(() => {
    if (!hasDirtyTabs) return;
    const onBeforeUnload = (e: BeforeUnloadEvent) => {
      e.preventDefault();
      e.returnValue = "";
    };
    window.addEventListener("beforeunload", onBeforeUnload);
    return () => window.removeEventListener("beforeunload", onBeforeUnload);
  }, [hasDirtyTabs]);

  const requestSwitchProject = useCallback(
    (nextId: string) => {
      if (!nextId || nextId === activeProjectId) return;
      if (hasDirtyTabs) {
        setDialog({ kind: "switch_project", targetProjectId: nextId });
        return;
      }
      setActiveProjectId(nextId);
    },
    [activeProjectId, hasDirtyTabs]
  );

  useEffect(() => {
    const qp = searchParams.get("project");
    if (qp && qp !== activeProjectId) {
      if (activeProjectId && hasDirtyTabs) {
        setDialog({ kind: "switch_project", targetProjectId: qp });
      } else {
        setActiveProjectId(qp);
      }
    }
  }, [searchParams, activeProjectId, hasDirtyTabs]);

  const refreshCatalog = useCallback(async () => {
    const [projs, tmpls, dsets, inds, savedRisk] = await Promise.all([
      api.listProjects(),
      api.listTemplates(),
      api.listDatasets(),
      api.indicators(),
      api.getRiskDefaults().catch(() => FALLBACK_RISK),
    ]);
    setProjects(projs);
    setTemplates(tmpls);
    setDatasets(dsets);
    setIndicatorsCatalog(inds);
    setRiskCfg((prev) => (prev === FALLBACK_RISK ? savedRisk : prev));
    if (!activeProjectId && projs[0]) {
      setActiveProjectId(projs[0].id);
    }
  }, [activeProjectId]);

  useEffect(() => {
    refreshCatalog().catch((e: Error) => setErrorMsg(e.message));
  }, [refreshCatalog]);

  const handleLeftPointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    e.preventDefault();
    e.currentTarget.setPointerCapture(e.pointerId);
    setDraggingSide("left");
    dragOriginRef.current = { startX: e.clientX, startW: sidebarWidth };
  };

  const handleLeftPointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    if (draggingSide !== "left" || !dragOriginRef.current) return;
    const { startX, startW } = dragOriginRef.current;
    setSidebarWidth(Math.max(195, Math.min(390, startW + (e.clientX - startX))));
  };

  const handleRightPointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    e.preventDefault();
    e.currentTarget.setPointerCapture(e.pointerId);
    setDraggingSide("right");
    dragOriginRef.current = { startX: e.clientX, startW: resultsWidth };
  };

  const handleRightPointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    if (draggingSide !== "right" || !dragOriginRef.current) return;
    const { startX, startW } = dragOriginRef.current;
    setResultsWidth(Math.max(340, Math.min(860, startW - (e.clientX - startX))));
  };

  const handlePointerEnd = (e: React.PointerEvent<HTMLDivElement>) => {
    if (e.currentTarget.hasPointerCapture(e.pointerId)) {
      e.currentTarget.releasePointerCapture(e.pointerId);
    }
    setDraggingSide(null);
    dragOriginRef.current = null;
  };

  const handleLeftKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    const step = e.shiftKey ? 48 : 16;
    if (e.key === "ArrowLeft") {
      e.preventDefault();
      setSidebarWidth((w) => Math.max(195, w - step));
    } else if (e.key === "ArrowRight") {
      e.preventDefault();
      setSidebarWidth((w) => Math.min(390, w + step));
    }
  };

  const handleRightKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    const step = e.shiftKey ? 48 : 16;
    if (e.key === "ArrowLeft") {
      e.preventDefault();
      setResultsWidth((w) => Math.min(860, w + step));
    } else if (e.key === "ArrowRight") {
      e.preventDefault();
      setResultsWidth((w) => Math.max(340, w - step));
    }
  };

  const handleEngineWsMessage = useCallback((rawData: string) => {
    try {
      const msg = JSON.parse(rawData) as
        | { type: "progress"; run_id?: string; pct: number; p99_us: number; equity: number }
        | { type: "log"; run_id?: string; entry: LogEntry };
      if (!activeRunIdRef.current || msg.run_id !== activeRunIdRef.current) {
        return;
      }
      if (msg.type === "progress") {
        setProgress({ pct: msg.pct, p99_us: msg.p99_us, equity: msg.equity });
      } else if (msg.type === "log") {
        setLiveLogs((prev) => [...prev.slice(-300), msg.entry]);
      }
    } catch {
      // ignore malformed frames
    }
  }, []);

  const { status: engineWsStatus } = useReconnectingWebSocket(
    "/ws/engine",
    handleEngineWsMessage
  );

  const openFile = useCallback(async (projectId: string, path: string) => {
    let foundExisting = false;
    setTabs((prev) => {
      if (prev.some((t) => t.path === path)) {
        foundExisting = true;
        return prev;
      }
      return prev;
    });
    if (foundExisting) {
      setActiveTabPath(path);
      return;
    }
    const f = await api.readFile(projectId, path);
    setTabs((prev) => {
      if (prev.some((t) => t.path === f.path)) return prev;
      return [...prev, { path: f.path, content: f.content, savedContent: f.content }];
    });
    setActiveTabPath(f.path);
  }, []);

  useEffect(() => {
    if (!activeProjectId) return;
    let cancelled = false;
    setErrorMsg("");
    setStatusMsg("");
    setValidation(null);
    setProgress(null);
    setJumpToLine(null);
    api
      .getProject(activeProjectId)
      .then(async (proj) => {
        if (cancelled) return;
        setActiveProject(proj);
        if (proj.manifest.default_dataset) {
          setSelectedDataset(proj.manifest.default_dataset);
        }
        setBenchmarkSymbol("");
        const isHft = proj.manifest.tags?.some((t) => t.toLowerCase() === "hft") ?? false;
        setExecCfg((prev) =>
          isHft
            ? {
                ...prev,
                brokerage_preset: "hft_maker_rebate",
                queue_position_model: true,
                simulated_latency_us: 25,
              }
            : prev.brokerage_preset === "hft_maker_rebate"
              ? {
                  ...prev,
                  brokerage_preset: "custom",
                  queue_position_model: false,
                  simulated_latency_us: 0,
                }
              : prev
        );
        const pMap: Record<string, string> = {};
        for (const [k, v] of Object.entries(proj.manifest.parameters ?? {})) {
          pMap[k] = String(v);
        }
        setParams(pMap);
        setTabs([]);
        const entry = await api.readFile(proj.id, proj.manifest.entry_file);
        if (!cancelled) {
          setTabs([{ path: entry.path, content: entry.content, savedContent: entry.content }]);
          setActiveTabPath(entry.path);
        }
      })
      .catch((e: Error) => {
        if (!cancelled) setErrorMsg(e.message);
      });
    return () => {
      cancelled = true;
    };
  }, [activeProjectId]);

  const activeTab = useMemo(
    () => tabs.find((t) => t.path === activeTabPath) ?? null,
    [tabs, activeTabPath]
  );

  const selectedDatasetInfo = useMemo(
    () => datasets.find((d) => d.name === selectedDataset) ?? null,
    [datasets, selectedDataset]
  );

  const isDirty = (t: OpenTab) => t.content !== t.savedContent;

  const closeTabImmediate = useCallback(
    (path: string) => {
      if (activeProject) {
        editorStateCacheRef.current.delete(`${activeProject.id}:${path}:${cacheEpoch}`);
      }
      setTabs((prev) => {
        const rest = prev.filter((x) => x.path !== path);
        if (activeTabPath === path && rest[0]) {
          setActiveTabPath(rest[0].path);
        }
        return rest;
      });
    },
    [activeProject, activeTabPath, cacheEpoch]
  );

  const handleRequestCloseTab = (tab: OpenTab) => {
    if (isDirty(tab)) {
      setDialog({ kind: "close_tab", path: tab.path });
      return;
    }
    closeTabImmediate(tab.path);
  };

  const updateActiveContent = useCallback(
    (next: string) => {
      setTabs((prev) =>
        prev.map((t) => (t.path === activeTabPath ? { ...t, content: next } : t))
      );
    },
    [activeTabPath]
  );

  const insertSnippet = (code: string) => {
    if (!activeTab) return;
    updateActiveContent(`${activeTab.content}\n${code}\n`);
    notify("Snippet appended to editor", "ok");
  };

  const saveAllDirty = useCallback(async () => {
    if (!activeProject) return;
    const dirtyTabs = tabs.filter((t) => t.content !== t.savedContent);
    for (const tab of dirtyTabs) {
      await api.writeFile(activeProject.id, tab.path, tab.content);
    }
    if (dirtyTabs.length > 0) {
      setTabs((prev) => prev.map((t) => ({ ...t, savedContent: t.content })));
      const refreshed = await api.getProject(activeProject.id);
      setActiveProject(refreshed);
      setStatusMsg(`Saved ${dirtyTabs.length} file(s)`);
      notify(`Saved ${dirtyTabs.length} file(s)`, "ok");
    }
  }, [activeProject, notify, tabs]);

  const focusDiagnostic = useCallback(
    async (outcome: ValidationOutcome) => {
      const first = outcome.diagnostics[0];
      if (!first || !activeProject) return;
      if (first.file && first.file !== activeTabPath) {
        await openFile(activeProject.id, first.file);
      }
      const ln = parseDiagnosticLine(first.message);
      if (ln) {
        setJumpToLine({ line: ln, seq: Date.now() });
      }
    },
    [activeProject, activeTabPath, openFile]
  );

  const handleValidate = useCallback(async () => {
    if (!activeProject) return;
    setErrorMsg("");
    try {
      await saveAllDirty();
      const res = await api.validateProject(activeProject.id);
      setValidation(res);
      if (res.ok) {
        const msg = `Build & syntax validation passed (${res.compile_ms.toFixed(2)} ms)`;
        setStatusMsg(msg);
        notify(msg, "ok");
      } else {
        setStatusMsg("");
        await focusDiagnostic(res);
        notify(`Found ${res.diagnostics.length} syntax diagnostic(s)`, "err");
      }
    } catch (e) {
      setStatusMsg("");
      setErrorMsg((e as Error).message);
      notify((e as Error).message, "err");
    }
  }, [activeProject, focusDiagnostic, notify, saveAllDirty]);

  const parsedParams = useCallback((): Record<string, unknown> => {
    const out: Record<string, unknown> = {};
    for (const [k, raw] of Object.entries(params)) {
      const trimmed = raw.trim();
      if (trimmed === "true") out[k] = true;
      else if (trimmed === "false") out[k] = false;
      else if (trimmed !== "" && !Number.isNaN(Number(trimmed))) out[k] = Number(trimmed);
      else out[k] = trimmed;
    }
    return out;
  }, [params]);

  const buildEffectiveExecCfg = useCallback((): ExecutionConfig => {
    const startMs = startDateInput ? Date.parse(`${startDateInput}T00:00:00Z`) : NaN;
    const endMs = endDateInput ? Date.parse(`${endDateInput}T23:59:59.999Z`) : NaN;
    const maxEv = maxEventsInput.trim() ? Number(maxEventsInput.trim()) : NaN;
    return {
      ...execCfg,
      start_ts_ns: Number.isFinite(startMs) ? Math.floor(startMs * 1_000_000) : null,
      end_ts_ns: Number.isFinite(endMs) ? Math.floor(endMs * 1_000_000) : null,
      max_events: Number.isFinite(maxEv) && maxEv > 0 ? Math.floor(maxEv) : null,
    };
  }, [endDateInput, execCfg, maxEventsInput, startDateInput]);

  const handleRunBacktest = useCallback(async () => {
    if (!activeProject || runningRef.current) return;
    const runId =
      typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
        ? crypto.randomUUID()
        : `run-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    activeRunIdRef.current = runId;
    setErrorMsg("");
    setStatusMsg("");
    setRunning(true);
    setMcResult(null);
    setLiveLogs([]);
    setProgress({ pct: 2, p99_us: 0, equity: execCfg.initial_cash });
    try {
      await saveAllDirty();
      const v = await api.validateProject(activeProject.id);
      setValidation(v);
      if (!v.ok) {
        const msg = v.diagnostics[0]?.message ?? "Strategy compilation failed";
        setProgress(null);
        setErrorMsg(msg);
        await focusDiagnostic(v);
        notify(msg, "err");
        return;
      }
      const rec = await api.runBacktest({
        run_id: runId,
        project_id: activeProject.id,
        dataset: selectedDataset,
        auxiliary_datasets: auxiliaryDatasets.length > 0 ? auxiliaryDatasets : undefined,
        parameters: parsedParams(),
        execution: buildEffectiveExecCfg(),
        risk: overrideRisk ? riskCfg : undefined,
        benchmark_symbol: benchmarkSymbol.trim() ? benchmarkSymbol.trim().toUpperCase() : null,
      });
      setResult(rec);
      setLiveLogs(rec.logs);
      setProgress(null);
      const summary = `Backtest completed · Return ${fmtPct(rec.metrics.total_return_pct)} · P50 ${fmtLatencyUs(rec.latency.p50_us)}`;
      setStatusMsg(summary);
      notify(summary, "ok");
    } catch (e) {
      setProgress(null);
      setErrorMsg((e as Error).message);
      notify((e as Error).message, "err");
    } finally {
      activeRunIdRef.current = null;
      setProgress(null);
      setRunning(false);
    }
  }, [
    activeProject,
    auxiliaryDatasets,
    benchmarkSymbol,
    buildEffectiveExecCfg,
    execCfg.initial_cash,
    focusDiagnostic,
    notify,
    overrideRisk,
    parsedParams,
    riskCfg,
    saveAllDirty,
    selectedDataset,
  ]);

  const handleRunMonteCarlo = async () => {
    if (!result || mcLoading) return;
    setMcLoading(true);
    try {
      const mc = await api.runMonteCarlo(result.id, 1000);
      setMcResult(mc);
      notify("Completed 1,000x Rust Monte Carlo Bootstrap simulation", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setMcLoading(false);
    }
  };

  const handleDeployPaper = async () => {
    if (!activeProject) return;
    try {
      await saveAllDirty();
      const v = await api.validateProject(activeProject.id);
      setValidation(v);
      if (!v.ok) {
        setStatusMsg("");
        const msg = v.diagnostics[0]?.message ?? "Strategy validation failed; cannot deploy";
        setErrorMsg(msg);
        await focusDiagnostic(v);
        notify(msg, "err");
        return;
      }
      const p = parsedParams();
      const sym =
        typeof p.symbol === "string" && p.symbol
          ? p.symbol
          : typeof p.leg_a === "string" && p.leg_a
            ? p.leg_a
            : "BTCUSDT";
      const snap = await api.deployPaper({
        project_id: activeProject.id,
        symbol: sym,
        feed_source: "simulated_tick",
        tick_interval_ms: 80,
        start_price: sym.includes("BTC") ? 68500 : 485,
        parameters: p,
        execution: execCfg,
        risk: overrideRisk ? riskCfg : undefined,
      });
      notify(`Deployed ${activeProject.manifest.name} to Live Paper Engine`, "ok");
      navigate(`/paper?session=${encodeURIComponent(snap.id)}`);
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleCreateProject = async (body: {
    name: string;
    description: string;
    language: StrategyLanguage;
    template_id: string | null;
  }) => {
    try {
      const created = await api.createProject(body);
      setShowNewModal(false);
      await refreshCatalog();
      setActiveProjectId(created.id);
      notify(`Created strategy project ${created.manifest.name}`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const executeCloneProject = async (nextName: string) => {
    if (!activeProject || !nextName.trim()) return;
    try {
      const cloned = await api.cloneProject(activeProject.id, nextName.trim());
      await refreshCatalog();
      setActiveProjectId(cloned.id);
      notify(`Cloned strategy as ${cloned.manifest.name}`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const executeDeleteProject = async () => {
    if (!activeProject) return;
    try {
      await api.deleteProject(activeProject.id);
      const list = await api.listProjects();
      setProjects(list);
      setTabs([]);
      setActiveProjectId(list[0]?.id ?? "");
      notify("Strategy project deleted", "info");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleAddFile = async (fname: string): Promise<boolean> => {
    if (!activeProject || !fname) return false;
    try {
      await api.writeFile(
        activeProject.id,
        fname,
        fname.endsWith(".py") ? "# Helper module\n" : "// Helper script\n"
      );
      const refreshed = await api.getProject(activeProject.id);
      setActiveProject(refreshed);
      await openFile(activeProject.id, fname);
      return true;
    } catch (e) {
      notify((e as Error).message, "err");
      return false;
    }
  };

  const hasMatchingTemplate = useMemo(
    () => Boolean(activeProject && templates.some((t) => t.id === activeProject.id)),
    [activeProject, templates]
  );

  const executeResetTemplate = async () => {
    if (!activeProject || !hasMatchingTemplate) return;
    try {
      const restored = await api.resetProject(activeProject.id, activeProject.id);
      editorStateCacheRef.current.clear();
      setCacheEpoch((n) => n + 1);
      setActiveProject(restored);
      setErrorMsg("");
      setValidation(null);
      setStatusMsg("Restored to starter template");
      const pMap: Record<string, string> = {};
      for (const [k, v] of Object.entries(restored.manifest.parameters ?? {})) {
        pMap[k] = String(v);
      }
      setParams(pMap);
      const entry = await api.readFile(restored.id, restored.manifest.entry_file);
      setTabs([{ path: entry.path, content: entry.content, savedContent: entry.content }]);
      setActiveTabPath(entry.path);
      notify(`Restored ${restored.manifest.name} to starter template`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const executeRenameFile = async (oldPath: string, nextPath: string) => {
    if (!activeProject || !nextPath.trim() || nextPath.trim() === oldPath) return;
    try {
      await saveAllDirty();
      const info = await api.renameFile(activeProject.id, oldPath, nextPath.trim());
      const oldCacheKey = `${activeProject.id}:${oldPath}:${cacheEpoch}`;
      const newCacheKey = `${activeProject.id}:${info.path}:${cacheEpoch}`;
      const cachedState = editorStateCacheRef.current.get(oldCacheKey);
      if (cachedState) {
        editorStateCacheRef.current.delete(oldCacheKey);
        editorStateCacheRef.current.set(newCacheKey, cachedState);
      }
      let nextManifest = activeProject.manifest;
      if (activeProject.manifest.entry_file === oldPath) {
        const updatedProj = await api.updateManifest(activeProject.id, {
          ...activeProject.manifest,
          entry_file: info.path,
        });
        nextManifest = updatedProj.manifest;
      }
      const refreshed = await api.getProject(activeProject.id);
      setActiveProject({ ...refreshed, manifest: nextManifest });
      setTabs((prev) => prev.map((t) => (t.path === oldPath ? { ...t, path: info.path } : t)));
      if (activeTabPath === oldPath) setActiveTabPath(info.path);
      notify(`Renamed file to ${info.path}`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const executeDeleteFile = async (path: string) => {
    if (!activeProject || path === "strategy.toml") return;
    try {
      await api.deleteFile(activeProject.id, path);
      editorStateCacheRef.current.delete(`${activeProject.id}:${path}:${cacheEpoch}`);
      setTabs((prev) => prev.filter((t) => t.path !== path));
      const refreshed = await api.getProject(activeProject.id);
      setActiveProject(refreshed);
      if (activeTabPath === path) setActiveTabPath(refreshed.manifest.entry_file);
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleSaveParamsToManifest = async () => {
    if (!activeProject) return;
    try {
      const updated = await api.updateManifest(activeProject.id, {
        ...activeProject.manifest,
        default_dataset: selectedDataset,
        parameters: parsedParams(),
      });
      setActiveProject(updated);
      notify("Default parameters saved to strategy.toml", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const isPython = activeProject?.manifest.language === "python";

  const activeErrorLine = useMemo(() => {
    if (validation && !validation.ok) {
      const matchDiag =
        validation.diagnostics.find((d) => d.file === activeTabPath) ?? validation.diagnostics[0];
      if (matchDiag && (!matchDiag.file || matchDiag.file === activeTabPath)) {
        return parseDiagnosticLine(matchDiag.message);
      }
    }
    if (errorMsg) {
      return parseDiagnosticLine(errorMsg);
    }
    return null;
  }, [activeTabPath, errorMsg, validation]);

  const showExplorerPane = isCompactIde ? compactPane === "explorer" : !hideSidebar;
  const showEditorPane = !isCompactIde || compactPane === "editor";
  const showResultsPane = !isCompactIde || compactPane === "results";

  return (
    <div className={`ide-root ${isCompactIde ? "ide-compact" : ""}`}>
      {isCompactIde && (
        <div className="ide-compact-switcher" role="tablist" aria-label="Compact IDE Workspace Panes">
          <button
            type="button"
            role="tab"
            aria-selected={compactPane === "explorer"}
            className={`ide-compact-tab ${compactPane === "explorer" ? "active" : ""}`}
            onClick={() => setCompactPane("explorer")}
          >
            Explorer &amp; Params
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={compactPane === "editor"}
            className={`ide-compact-tab ${compactPane === "editor" ? "active" : ""}`}
            onClick={() => setCompactPane("editor")}
          >
            Code Editor{hasDirtyTabs ? " •" : ""}
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={compactPane === "results"}
            className={`ide-compact-tab ${compactPane === "results" ? "active" : ""}`}
            onClick={() => setCompactPane("results")}
          >
            {running
              ? `Running${progress ? ` ${progress.pct.toFixed(0)}%` : "..."}`
              : result
                ? `Tearsheet (${fmtPct(result.metrics.total_return_pct)})`
                : "Results & Tearsheet"}
          </button>
        </div>
      )}

      {showExplorerPane && (
        <>
          <IdeExplorerSidebar
            sidebarWidth={sidebarWidth}
            projects={projects}
            activeProjectId={activeProjectId}
            activeProject={activeProject}
            activeTabPath={activeTabPath}
            hasMatchingTemplate={hasMatchingTemplate}
            isCompactIde={isCompactIde}
            params={params}
            setParams={setParams}
            onShowNewProject={() => setShowNewModal(true)}
            onRequestSwitchProject={requestSwitchProject}
            onCloneProject={() =>
              activeProject && setDialog({ kind: "clone", defaultName: `${activeProject.id}-copy` })
            }
            onResetTemplate={() =>
              activeProject && hasMatchingTemplate && setDialog({ kind: "reset_template" })
            }
            onDeleteProject={() => activeProject && setDialog({ kind: "delete_project" })}
            onAddFile={handleAddFile}
            onOpenFile={openFile}
            onRenameFile={(p) =>
              activeProject && p !== "strategy.toml" && setDialog({ kind: "rename_file", oldPath: p })
            }
            onDeleteFile={(p) =>
              activeProject && p !== "strategy.toml" && setDialog({ kind: "delete_file", path: p })
            }
            onSaveParamsToManifest={handleSaveParamsToManifest}
            onSwitchToEditorPane={() => setCompactPane("editor")}
          />
          {!isCompactIde && (
            <div
              role="separator"
              tabIndex={0}
              aria-orientation="vertical"
              aria-label="Resize explorer pane"
              aria-valuemin={195}
              aria-valuemax={390}
              aria-valuenow={sidebarWidth}
              className={`pane-resizer ${draggingSide === "left" ? "dragging" : ""}`}
              onPointerDown={handleLeftPointerDown}
              onPointerMove={handleLeftPointerMove}
              onPointerUp={handlePointerEnd}
              onPointerCancel={handlePointerEnd}
              onKeyDown={handleLeftKeyDown}
              title="Drag or use Left/Right arrows to resize explorer"
            />
          )}
        </>
      )}

      {showEditorPane && (
        <section className="ide-editor-col">
          <div className="ide-toolbar">
            <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
              {!isCompactIde && (
                <button
                  className="btn-sm"
                  onClick={() => setHideSidebar((v) => !v)}
                  title="Toggle Explorer (Focus Mode)"
                >
                  {hideSidebar ? "Explorer" : "Focus"}
                </button>
              )}
              <select
                value={selectedDataset}
                onChange={(e) => setSelectedDataset(e.target.value)}
                style={{ maxWidth: 205 }}
                aria-label="Backtest dataset"
              >
                {datasets.map((d) => (
                  <option key={d.name} value={d.name}>
                    {d.name} ({d.is_tick ? "TICK" : d.resolution.toUpperCase()} ·{" "}
                    {d.row_count.toLocaleString()})
                  </option>
                ))}
              </select>
              <button
                className="btn-sm"
                onClick={() => setShowExecPopover((v) => !v)}
                title="Configure brokerage preset, margin model, AutoHedger, Python IPC, warm-up, benchmark, risk override, and date range"
              >
                {execCfg.brokerage_preset === "custom"
                  ? `$${Math.round(execCfg.initial_cash / 1000)}k · ${execCfg.fee_bps}bps`
                  : execCfg.brokerage_preset.toUpperCase()}
                {overrideRisk ? " · RISK*" : ""}
              </button>
              <button
                className={`btn-sm ${showApiDocs ? "btn-accent" : ""}`}
                onClick={() => setShowApiDocs((v) => !v)}
              >
                <IconBook size={12} /> API Docs
              </button>
            </div>
            <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
              <button className="btn-sm" onClick={saveAllDirty} title="Ctrl+S">
                Save
              </button>
              <button className="btn-sm btn-accent" onClick={handleValidate}>
                <IconCheck size={12} /> Validate
              </button>
              <button
                className="btn-sm btn-primary"
                onClick={async () => {
                  await handleRunBacktest();
                  if (isCompactIde) setCompactPane("results");
                }}
                disabled={running || !activeProject}
                title="F5 or Ctrl+Enter"
              >
                <IconPlay size={12} /> {running ? "Running..." : "Backtest"}
              </button>
              <button className="btn-sm btn-ok" onClick={handleDeployPaper} disabled={!activeProject}>
                <IconZap size={12} /> Paper
              </button>
            </div>
          </div>

          {showExecPopover && (
            <IdeExecutionDrawer
              execCfg={execCfg}
              setExecCfg={setExecCfg}
              datasets={datasets}
              selectedDataset={selectedDataset}
              selectedDatasetInfo={selectedDatasetInfo}
              auxiliaryDatasets={auxiliaryDatasets}
              setAuxiliaryDatasets={setAuxiliaryDatasets}
              benchmarkSymbol={benchmarkSymbol}
              setBenchmarkSymbol={setBenchmarkSymbol}
              startDateInput={startDateInput}
              setStartDateInput={setStartDateInput}
              endDateInput={endDateInput}
              setEndDateInput={setEndDateInput}
              maxEventsInput={maxEventsInput}
              setMaxEventsInput={setMaxEventsInput}
              overrideRisk={overrideRisk}
              setOverrideRisk={setOverrideRisk}
              riskCfg={riskCfg}
              setRiskCfg={setRiskCfg}
            />
          )}

          {showApiDocs && (
            <IdeApiDocsDrawer
              isPython={isPython}
              indicatorsCatalog={indicatorsCatalog}
              onInsertSnippet={insertSnippet}
              onClose={() => setShowApiDocs(false)}
            />
          )}

          <div className="ide-tabs">
            {tabs.map((t) => (
              <div
                key={t.path}
                className={`ide-tab ${t.path === activeTabPath ? "active" : ""}`}
                onClick={() => setActiveTabPath(t.path)}
              >
                <span>
                  {t.path}
                  {isDirty(t) ? " •" : ""}
                </span>
                {tabs.length > 1 && (
                  <button
                    type="button"
                    className="btn-ghost"
                    style={{ opacity: 0.7, padding: "0 3px", lineHeight: 1 }}
                    aria-label={`Close tab ${t.path}`}
                    onClick={(e) => {
                      e.stopPropagation();
                      handleRequestCloseTab(t);
                    }}
                  >
                    ×
                  </button>
                )}
              </div>
            ))}
          </div>

          {activeTab ? (
            <CodeEditor
              value={activeTab.content}
              filename={activeTab.path}
              docKey={`${activeProject?.id ?? ""}:${activeTab.path}:${cacheEpoch}`}
              stateCacheRef={editorStateCacheRef}
              onChange={updateActiveContent}
              onSave={saveAllDirty}
              onRun={handleRunBacktest}
              errorLine={activeErrorLine}
              jumpToLine={jumpToLine}
            />
          ) : (
            <div
              style={{ flex: 1, display: "flex", alignItems: "center", justifyContent: "center" }}
              className="muted"
            >
              Select a file from the explorer to start coding
            </div>
          )}

          <div className="ide-diag-bar">
            <div
              style={{
                overflow: "hidden",
                textOverflow: "ellipsis",
                whiteSpace: "nowrap",
                minWidth: 0,
              }}
            >
              {errorMsg ? (
                <span
                  style={{ color: "var(--bad)", cursor: activeErrorLine ? "pointer" : "default" }}
                  onClick={() =>
                    activeErrorLine && setJumpToLine({ line: activeErrorLine, seq: Date.now() })
                  }
                  title={activeErrorLine ? `Click to jump to line ${activeErrorLine}` : errorMsg}
                >
                  ✖ {errorMsg}
                </span>
              ) : validation && !validation.ok ? (
                <span
                  style={{ color: "var(--bad)", cursor: "pointer" }}
                  onClick={() => void focusDiagnostic(validation)}
                  title="Click to jump to diagnostic line"
                >
                  ✖ {validation.diagnostics[0]?.file}: {validation.diagnostics[0]?.message}
                </span>
              ) : statusMsg ? (
                <span style={{ color: "var(--ok)" }}>● {statusMsg}</span>
              ) : (
                <span className="muted">Ctrl+S Save · F5 Backtest · Ctrl+K Command Palette</span>
              )}
            </div>
            <div style={{ display: "inline-flex", alignItems: "center", gap: 10, flexShrink: 0 }}>
              <span
                className="muted mono"
                style={{
                  fontSize: 10.5,
                  color:
                    engineWsStatus === "connected"
                      ? "var(--ok)"
                      : engineWsStatus === "reconnecting"
                        ? "var(--warn)"
                        : undefined,
                }}
                title="Engine telemetry WebSocket status"
              >
                {engineWsStatus === "connected"
                  ? "● WS LIVE"
                  : engineWsStatus === "reconnecting"
                    ? "↻ WS RECONNECTING"
                    : "○ WS CONNECTING"}
              </span>
              {activeProject && (
                <span className="muted ide-diag-sha">SHA {activeProject.tree_hash.slice(0, 8)}</span>
              )}
            </div>
          </div>
        </section>
      )}

      {!isCompactIde && (
        <div
          role="separator"
          tabIndex={0}
          aria-orientation="vertical"
          aria-label="Resize results dock"
          aria-valuemin={340}
          aria-valuemax={860}
          aria-valuenow={resultsWidth}
          className={`pane-resizer ${draggingSide === "right" ? "dragging" : ""}`}
          onPointerDown={handleRightPointerDown}
          onPointerMove={handleRightPointerMove}
          onPointerUp={handlePointerEnd}
          onPointerCancel={handlePointerEnd}
          onKeyDown={handleRightKeyDown}
          title="Drag or use Left/Right arrows to resize results dock"
        />
      )}

      {showResultsPane && (
        <IdeResultsDock
          resultsWidth={resultsWidth}
          progress={progress}
          result={result}
          resultTab={resultTab}
          setResultTab={setResultTab}
          liveLogs={liveLogs}
          running={running}
          hasActiveProject={Boolean(activeProject)}
          mcResult={mcResult}
          mcLoading={mcLoading}
          onRunBacktest={handleRunBacktest}
          onRunMonteCarlo={handleRunMonteCarlo}
        />
      )}

      <IdeProjectModals
        showNewModal={showNewModal}
        onCloseNewModal={() => setShowNewModal(false)}
        templates={templates}
        onCreateProject={handleCreateProject}
        dialog={dialog}
        activeProjectName={activeProject?.manifest.name ?? ""}
        onConfirmDialog={(cur, val) => {
          setDialog(null);
          if (cur.kind === "clone") void executeCloneProject(val);
          else if (cur.kind === "delete_project") void executeDeleteProject();
          else if (cur.kind === "reset_template") void executeResetTemplate();
          else if (cur.kind === "rename_file") void executeRenameFile(cur.oldPath, val);
          else if (cur.kind === "delete_file") void executeDeleteFile(cur.path);
          else if (cur.kind === "switch_project") {
            setIdeHasDirtyTabs(false);
            setActiveProjectId(cur.targetProjectId);
          } else if (cur.kind === "close_tab") {
            closeTabImmediate(cur.path);
          }
        }}
        onCancelDialog={() => setDialog(null)}
      />
    </div>
  );
}
