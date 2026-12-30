import type { EditorState } from "@codemirror/state";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { CurrencyBreakdown } from "../components/CurrencyBreakdown";
import { AlgoOrdersPanel } from "../components/AlgoOrdersPanel";
import { GreeksStrip } from "../components/GreeksStrip";

import {
  api,
  DEFAULT_EXECUTION,
  fmtLatencyUs,
  fmtPct,
  fmtProvenance,
  fmtTimeShort,
  fmtUsd,
  parseDiagnosticLine,
  type AccountType,
  type BacktestRunRecord,
  type BrokeragePreset,
  type DatasetInfo,
  type ExchangeCalendar,
  type ExecutionConfig,
  type FeeModel,
  type IndicatorDescriptor,
  type LogEntry,
  type MonteCarloResult,
  type PlotPoint,
  type RiskConfig,
  type StrategyLanguage,
  type StrategyProject,
  type TaxLotMethod,
  type ValidationOutcome,
} from "../api";
import {
  CandlestickTradesChart,
  CustomPlotChart,
  DrawdownChart,
  EquityDrawdownChart,
  LatencyTelemetryPanel,
  MonthlyReturnsHeatmap,
  MonteCarloFanChart,
  RollingSharpeChart,
  TradePnlDistributionChart,
} from "../components/Charts";
import { CodeEditor } from "../components/CodeEditor";
import {
  IconBook,
  IconCheck,
  IconExternal,
  IconFile,
  IconPlay,
  IconPlus,
  IconTrash,
  IconZap,
} from "../components/Icons";
import { ModalDialog } from "../components/ModalDialog";
import { useToast } from "../components/Toast";
import { setIdeHasDirtyTabs } from "../dirtyGuard";
import { useReconnectingWebSocket } from "../hooks/useReconnectingWebSocket";

interface OpenTab {
  path: string;
  content: string;
  savedContent: string;
}

type ResultTab =
  | "tearsheet"
  | "equity"
  | "chart"
  | "montecarlo"
  | "trades"
  | "latency"
  | "plots"
  | "logs";

type IdeDialogState =
  | { kind: "clone"; defaultName: string }
  | { kind: "delete_project" }
  | { kind: "reset_template" }
  | { kind: "rename_file"; oldPath: string }
  | { kind: "delete_file"; path: string }
  | { kind: "switch_project"; targetProjectId: string }
  | { kind: "close_tab"; path: string };

const FALLBACK_RISK: RiskConfig = {
  max_order_qty: 10000,
  max_order_notional: 500000,
  max_position_weight: 1.5,
  max_drawdown_pct: 35,
  fat_finger_bps: 500,
  kill_switch_active: false,
};

const ORDER_SNIPPETS: { title: string; rhai: string; py: string; desc: string }[] = [
  {
    title: "HFT Queue-Preserving Two-Sided Quote",
    rhai: `ctx.quote_two_sided(sym, bid_px, 0.25, ask_px, 0.25, 0.35); // 0.35 bps tolerance`,
    py: `self.quote_two_sided(sym, bid_px, 0.25, ask_px, 0.25, 0.35)`,
    desc: "Atomically syncs passive Post-Only Bid/Ask quotes while preserving FIFO queue priority inside tolerance",
  },
  {
    title: "HFT Microstructure (Microprice / OFI / VPIN)",
    rhai: `let mp_div = ctx.micro_div_bps(sym);\nlet ofi_z = ctx.ofi_zscore(sym);\nlet vpin = ctx.vpin(sym);\nif vpin < 0.65 && ofi_z > 2.0 { ctx.ioc_limit(sym, 0.5, tick.ask); }`,
    py: `ms = self.microstructure(sym)\nif ms.vpin < 0.65 and ms.ofi_zscore > 2.0:\n    self.ioc_limit(sym, 0.5, tick.ask)`,
    desc: "Streaming O(1) Stoikov Microprice, Cont-Kukanov-Stoikov OFI Z-Score, and VPIN toxicity guard",
  },
  {
    title: "Ratcheting Trailing Stop",
    rhai: `ctx.trailing_stop(sym, -qty, 1.5); // 1.5% dynamic trailing stop`,
    py: `self.trailing_stop_order(self.symbol, -qty, 1.5)`,
    desc: "Automatically ratchets stop price with favorable moves and exits on pullback",
  },
  {
    title: "Bracket Order (OCO TP + SL)",
    rhai: `ctx.bracket_order(sym, 10.0, bar.close * 1.03, bar.close * 0.985);`,
    py: `self.bracket_order(self.symbol, 10.0, bar.close * 1.03, bar.close * 0.985)`,
    desc: "Submits market entry plus OCO-linked limit take-profit & stop-loss exits",
  },
  {
    title: "Multi-Timeframe BarConsolidator",
    rhai: `// In initialize:\nctx.consolidate(sym, 300); // Aggregate 5-minute bars\n\n// Callback:\nfn on_consolidated_bar(ctx, period_secs, bar) {\n    ctx.plot("5m", "Close", bar.close);\n}`,
    py: `# In initialize:\nself.consolidate(self.symbol, 300)\n\ndef on_consolidated_bar(self, period_secs, bar):\n    self.plot("5m", "Close", bar.close)`,
    desc: "Aggregates higher-timeframe UTC bars in native Rust during Tick or 1m replay",
  },
  {
    title: "Multi-Asset Portfolio Rebalance",
    rhai: `let weights = #{};\nweights["SPY"] = 0.5;\nweights["QQQ"] = 0.45;\nctx.rebalance(weights);`,
    py: `self.rebalance_portfolio({"SPY": 0.5, "QQQ": 0.45})`,
    desc: "Executes sell-first multi-asset rebalancing toward target portfolio weights",
  },
];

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
  const [newParamKey, setNewParamKey] = useState("");
  const [newParamVal, setNewParamVal] = useState("");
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
  const [newProjName, setNewProjName] = useState("");
  const [newProjDesc, setNewProjDesc] = useState("");
  const [newProjLang, setNewProjLang] = useState<StrategyLanguage>("rhai");
  const [newProjTemplate, setNewProjTemplate] = useState<string>("");

  const [newFileName, setNewFileName] = useState("");
  const [showNewFile, setShowNewFile] = useState(false);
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
        const isHft =
          proj.manifest.tags?.some((t) => t.toLowerCase() === "hft") ?? false;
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
        auxiliary_datasets:
          auxiliaryDatasets.length > 0 ? auxiliaryDatasets : undefined,
        parameters: parsedParams(),
        execution: buildEffectiveExecCfg(),
        risk: overrideRisk ? riskCfg : undefined,
        benchmark_symbol: benchmarkSymbol.trim()
          ? benchmarkSymbol.trim().toUpperCase()
          : null,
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

  const handleCreateProject = async () => {
    if (!newProjName.trim()) return;
    try {
      const created = await api.createProject({
        name: newProjName.trim(),
        description: newProjDesc.trim(),
        language: newProjLang,
        template_id: newProjTemplate || null,
      });
      setShowNewModal(false);
      setNewProjName("");
      setNewProjDesc("");
      setNewProjTemplate("");
      await refreshCatalog();
      setActiveProjectId(created.id);
      notify(`Created strategy project ${created.manifest.name}`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleCloneProject = () => {
    if (!activeProject) return;
    setDialog({ kind: "clone", defaultName: `${activeProject.id}-copy` });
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

  const handleDeleteProject = () => {
    if (!activeProject) return;
    setDialog({ kind: "delete_project" });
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

  const handleAddFile = async () => {
    if (!activeProject || !newFileName.trim()) return;
    const fname = newFileName.trim();
    try {
      await api.writeFile(
        activeProject.id,
        fname,
        fname.endsWith(".py") ? "# Helper module\n" : "// Helper script\n"
      );
      setNewFileName("");
      setShowNewFile(false);
      const refreshed = await api.getProject(activeProject.id);
      setActiveProject(refreshed);
      await openFile(activeProject.id, fname);
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const hasMatchingTemplate = useMemo(
    () => Boolean(activeProject && templates.some((t) => t.id === activeProject.id)),
    [activeProject, templates]
  );

  const handleResetTemplate = () => {
    if (!activeProject || !hasMatchingTemplate) return;
    setDialog({ kind: "reset_template" });
  };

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

  const handleRenameFile = (oldPath: string) => {
    if (!activeProject || oldPath === "strategy.toml") return;
    setDialog({ kind: "rename_file", oldPath });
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
      setTabs((prev) =>
        prev.map((t) => (t.path === oldPath ? { ...t, path: info.path } : t))
      );
      if (activeTabPath === oldPath) setActiveTabPath(info.path);
      notify(`Renamed file to ${info.path}`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleDeleteFile = (path: string) => {
    if (!activeProject || path === "strategy.toml") return;
    setDialog({ kind: "delete_file", path });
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

  const groupedPlots = useMemo(() => {
    const map = new Map<string, PlotPoint[]>();
    if (!result) return map;
    for (const pt of result.plots) {
      const arr = map.get(pt.chart) ?? [];
      arr.push(pt);
      map.set(pt.chart, arr);
    }
    return map;
  }, [result]);

  const isPython = activeProject?.manifest.language === "python";

  const activeErrorLine = useMemo(() => {
    if (validation && !validation.ok) {
      const matchDiag =
        validation.diagnostics.find((d) => d.file === activeTabPath) ??
        validation.diagnostics[0];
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

      {/* Left Resizable Explorer */}
      {showExplorerPane && (
        <>
          <aside className="ide-sidebar" style={{ width: sidebarWidth }}>
            <div
              className="ide-section"
              style={{ flex: "0 1 38%", display: "flex", flexDirection: "column", minHeight: 150 }}
            >
              <div className="ide-section-head">
                <span>Strategies ({projects.length})</span>
                <button className="btn-sm btn-primary" onClick={() => setShowNewModal(true)}>
                  <IconPlus size={12} /> New
                </button>
              </div>
              <div className="project-list">
                {projects.map((p) => (
                  <div
                    key={p.id}
                    role="button"
                    tabIndex={0}
                    className={`tree-item ${p.id === activeProjectId ? "active" : ""}`}
                    onClick={() => requestSwitchProject(p.id)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        requestSwitchProject(p.id);
                      }
                    }}
                  >
                    <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                      {p.manifest.name}
                    </span>
                    <span
                      className={`badge ${
                        p.manifest.language === "rhai" ? "badge-rhai" : "badge-python"
                      }`}
                    >
                      {p.manifest.language === "rhai" ? "RHAI" : "PY"}
                    </span>
                  </div>
                ))}
              </div>
              {activeProject && (
                <div style={{ display: "flex", gap: 5, marginTop: 8 }}>
                  <button className="btn-sm" style={{ flex: 1 }} onClick={handleCloneProject}>
                    Clone
                  </button>
                  {hasMatchingTemplate && (
                    <button
                      className="btn-sm"
                      onClick={handleResetTemplate}
                      title="Restore original starter template code"
                    >
                      Reset
                    </button>
                  )}
                  <button
                    className="btn-sm"
                    onClick={handleDeleteProject}
                    title="Delete Project"
                    aria-label="Delete Project"
                  >
                    <IconTrash size={12} />
                  </button>
                </div>
              )}
            </div>

            <div
              className="ide-section"
              style={{ flex: "0 1 28%", display: "flex", flexDirection: "column", minHeight: 120 }}
            >
              <div className="ide-section-head">
                <span>Project Files</span>
                <button className="btn-ghost btn-sm" onClick={() => setShowNewFile((v) => !v)}>
                  <IconPlus size={12} /> File
                </button>
              </div>
              {showNewFile && (
                <div style={{ display: "flex", gap: 4, marginBottom: 6 }}>
                  <input
                    value={newFileName}
                    onChange={(e) => setNewFileName(e.target.value)}
                    placeholder="alpha.rhai / utils.py"
                    style={{ flex: 1, minWidth: 0 }}
                    onKeyDown={(e) => e.key === "Enter" && handleAddFile()}
                  />
                  <button className="btn-sm btn-accent" onClick={handleAddFile}>
                    Add
                  </button>
                </div>
              )}
              <div className="file-list">
                {activeProject?.files.map((f) => (
                  <div
                    key={f.path}
                    role="button"
                    tabIndex={0}
                    className={`tree-item ${f.path === activeTabPath ? "active" : ""}`}
                    onClick={() => {
                      void openFile(activeProject.id, f.path);
                      if (isCompactIde) setCompactPane("editor");
                    }}
                    onKeyDown={(e) => {
                      if (e.target !== e.currentTarget) return;
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        void openFile(activeProject.id, f.path);
                        if (isCompactIde) setCompactPane("editor");
                      }
                    }}
                  >
                    <span style={{ display: "inline-flex", alignItems: "center", gap: 6, minWidth: 0 }}>
                      <IconFile size={12} />
                      <span
                        className="mono"
                        style={{ fontSize: 11, overflow: "hidden", textOverflow: "ellipsis" }}
                      >
                        {f.path}
                      </span>
                    </span>
                    {f.path !== "strategy.toml" && (
                      <span style={{ display: "inline-flex", gap: 2 }}>
                        <button
                          className="btn-ghost btn-sm"
                          title="Rename file"
                          aria-label={`Rename ${f.path}`}
                          onClick={(e) => {
                            e.stopPropagation();
                            handleRenameFile(f.path);
                          }}
                        >
                          ✎
                        </button>
                        {f.path !== activeProject.manifest.entry_file && (
                          <button
                            className="btn-ghost btn-sm"
                            title="Delete file"
                            aria-label={`Delete ${f.path}`}
                            onClick={(e) => {
                              e.stopPropagation();
                              handleDeleteFile(f.path);
                            }}
                          >
                            <IconTrash size={11} />
                          </button>
                        )}
                      </span>
                    )}
                  </div>
                ))}
              </div>
            </div>

            <div
              className="ide-section"
              style={{ flex: 1, display: "flex", flexDirection: "column", minHeight: 0, overflow: "hidden" }}
            >
              <div className="ide-section-head">
                <span>Parameters</span>
                <button className="btn-ghost btn-sm" onClick={handleSaveParamsToManifest}>
                  Save TOML
                </button>
              </div>
              <div style={{ overflowY: "auto", display: "flex", flexDirection: "column", gap: 5, flex: 1 }}>
                {Object.entries(params).map(([k, v]) => (
                  <div
                    key={k}
                    style={{
                      display: "grid",
                      gridTemplateColumns: "82px 1fr 20px",
                      gap: 4,
                      alignItems: "center",
                    }}
                  >
                    <span
                      className="mono muted"
                      style={{ fontSize: 11, overflow: "hidden", textOverflow: "ellipsis" }}
                      title={k}
                    >
                      {k}
                    </span>
                    <input
                      value={v}
                      onChange={(e) => setParams((prev) => ({ ...prev, [k]: e.target.value }))}
                      className="mono"
                      style={{ padding: "3px 6px", fontSize: 11, minWidth: 0 }}
                    />
                    <button
                      className="btn-ghost btn-sm"
                      style={{ padding: 1 }}
                      aria-label={`Remove parameter ${k}`}
                      onClick={() =>
                        setParams((prev) => {
                          const cp = { ...prev };
                          delete cp[k];
                          return cp;
                        })
                      }
                    >
                      ×
                    </button>
                  </div>
                ))}
                <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr auto", gap: 4, marginTop: 4 }}>
                  <input
                    placeholder="key"
                    value={newParamKey}
                    onChange={(e) => setNewParamKey(e.target.value)}
                    style={{ padding: "3px 6px", fontSize: 11, minWidth: 0 }}
                  />
                  <input
                    placeholder="value"
                    value={newParamVal}
                    onChange={(e) => setNewParamVal(e.target.value)}
                    style={{ padding: "3px 6px", fontSize: 11, minWidth: 0 }}
                  />
                  <button
                    className="btn-sm"
                    aria-label="Add parameter"
                    onClick={() => {
                      if (!newParamKey.trim()) return;
                      setParams((p) => ({ ...p, [newParamKey.trim()]: newParamVal.trim() }));
                      setNewParamKey("");
                      setNewParamVal("");
                    }}
                  >
                    +
                  </button>
                </div>
              </div>
            </div>
          </aside>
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

      {/* Center Code Editor */}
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
                    {d.name} ({d.is_tick ? "TICK" : d.resolution.toUpperCase()} · {d.row_count.toLocaleString()})
                  </option>
                ))}
              </select>
              <button
                className="btn-sm"
                onClick={() => setShowExecPopover((v) => !v)}
                title="Configure brokerage preset, account type, warm-up, benchmark, risk override, and date range"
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

          {/* QuantConnect-style Brokerage Model, Warmup, Benchmark, Risk & Date Range Drawer */}
          {showExecPopover && (
            <div
              style={{
                padding: "9px 12px",
                background: "var(--panel)",
                borderBottom: "1px solid var(--border)",
                display: "flex",
                gap: 10,
                flexWrap: "wrap",
                alignItems: "center",
              }}
            >
              <label style={{ fontSize: 11 }}>
                Brokerage
                <select
                  value={execCfg.brokerage_preset}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      brokerage_preset: e.target.value as BrokeragePreset,
                    })
                  }
                  style={{ marginLeft: 5 }}
                >
                  <option value="custom">Custom Fee Model</option>
                  <option value="hft_maker_rebate">HFT Maker Rebate (-0.20 / +0.30 bps)</option>
                  <option value="interactive_brokers">Interactive Brokers (IBKR)</option>
                  <option value="binance_spot">Binance Spot</option>
                  <option value="binance_futures">Binance Futures</option>
                  <option value="zero_commission">Zero Commission</option>
                  <option value="us_equity_zero_comm_reg">US Equity Zero-Comm + SEC/TAF</option>
                </select>
              </label>
              <label style={{ fontSize: 11 }}>
                Latency(μs)
                <input
                  type="number"
                  min={0}
                  step={25}
                  value={execCfg.simulated_latency_us ?? 0}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      simulated_latency_us: Math.max(0, Math.round(Number(e.target.value))),
                    })
                  }
                  style={{ width: 66, marginLeft: 4 }}
                  title="Simulated gateway order-arrival latency in microseconds"
                />
              </label>
              <label
                style={{
                  fontSize: 11,
                  display: "inline-flex",
                  alignItems: "center",
                  gap: 4,
                  cursor: "pointer",
                }}
                title="Enable FIFO top-of-book queue-ahead depletion modeling for passive limit orders"
              >
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.queue_position_model)}
                  onChange={(e) =>
                    setExecCfg({ ...execCfg, queue_position_model: e.target.checked })
                  }
                />
                FIFO Queue
              </label>
              <label style={{ fontSize: 11 }}>
                Account
                <select
                  value={execCfg.account_type}
                  onChange={(e) =>
                    setExecCfg({ ...execCfg, account_type: e.target.value as AccountType })
                  }
                  style={{ marginLeft: 5 }}
                >
                  <option value="margin">Margin</option>
                  <option value="cash">Cash (Long-Only)</option>
                </select>
              </label>
              <label style={{ fontSize: 11 }}>
                Capital($)
                <input
                  type="number"
                  value={execCfg.initial_cash}
                  onChange={(e) => setExecCfg({ ...execCfg, initial_cash: Number(e.target.value) })}
                  style={{ width: 88, marginLeft: 5 }}
                />
              </label>
              {execCfg.brokerage_preset === "custom" && (
                <>
                  <label style={{ fontSize: 11 }}>
                    Fee(bps)
                    <input
                      type="number"
                      step="0.5"
                      value={execCfg.fee_bps}
                      onChange={(e) => setExecCfg({ ...execCfg, fee_bps: Number(e.target.value) })}
                      style={{ width: 58, marginLeft: 4 }}
                    />
                  </label>
                  <label style={{ fontSize: 11 }}>
                    Slippage(bps)
                    <input
                      type="number"
                      step="0.5"
                      value={execCfg.slippage_bps}
                      onChange={(e) =>
                        setExecCfg({ ...execCfg, slippage_bps: Number(e.target.value) })
                      }
                      style={{ width: 58, marginLeft: 4 }}
                    />
                  </label>
                </>
              )}
              <label style={{ fontSize: 11 }}>
                Warmup(Bars)
                <input
                  type="number"
                  min={0}
                  value={execCfg.warmup_bars}
                  onChange={(e) =>
                    setExecCfg({ ...execCfg, warmup_bars: Math.max(0, Number(e.target.value)) })
                  }
                  style={{ width: 62, marginLeft: 5 }}
                />
              </label>
              <label
                style={{ fontSize: 11 }}
                title="Annualized margin loan interest rate (% APY) accrued daily on borrowed spot cash"
              >
                Margin APY(%)
                <input
                  type="number"
                  min={0}
                  max={200}
                  step="0.25"
                  value={Number(((execCfg.annual_margin_rate ?? 0) * 100).toFixed(2))}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      annual_margin_rate: Math.max(0, Number(e.target.value) / 100),
                    })
                  }
                  style={{ width: 58, marginLeft: 5 }}
                />
              </label>
              <label
                style={{ fontSize: 11 }}
                title="Annualized short-borrow carry fee (% APY) accrued daily on open short spot/equity positions"
              >
                Borrow APY(%)
                <input
                  type="number"
                  min={0}
                  max={200}
                  step="0.25"
                  value={Number(((execCfg.annual_short_borrow_rate ?? 0) * 100).toFixed(2))}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      annual_short_borrow_rate: Math.max(0, Number(e.target.value) / 100),
                    })
                  }
                  style={{ width: 58, marginLeft: 5 }}
                />
              </label>
              <label
                style={{ fontSize: 11 }}
                title="Historical bar price normalization mode across splits and dividends"
              >
                Norm
                <select
                  aria-label="Data normalization mode"
                  value={execCfg.data_normalization ?? "raw"}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      data_normalization: e.target.value as
                        | "raw"
                        | "split_adjusted"
                        | "adjusted"
                        | "total_return",
                    })
                  }
                  style={{ marginLeft: 4 }}
                >
                  <option value="raw">Raw</option>
                  <option value="split_adjusted">Split Adjusted</option>
                  <option value="adjusted">Adjusted</option>
                  <option value="total_return">Total Return</option>
                </select>
              </label>
              <label
                style={{ fontSize: 11 }}
                title="Market impact model: fixed bps or Almgren-Chriss square-root ADV"
              >
                Impact
                <select
                  aria-label="Slippage model"
                  value={execCfg.slippage_model?.mode ?? "fixed_bps"}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      slippage_model:
                        e.target.value === "square_root_adv"
                          ? {
                              mode: "square_root_adv",
                              impact_coeff: 0.5,
                              adv_lookback_bars: 20,
                              max_bar_participation_pct: 0.1,
                            }
                          : { mode: "fixed_bps" },
                    })
                  }
                  style={{ marginLeft: 4 }}
                >
                  <option value="fixed_bps">Fixed Bps</option>
                  <option value="square_root_adv">Sqrt(Q/ADV)</option>
                </select>
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.allow_extended_hours)}
                  onChange={(e) =>
                    setExecCfg({ ...execCfg, allow_extended_hours: e.target.checked })
                  }
                />
                ETH
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.enforce_t1_settlement)}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      enforce_t1_settlement: e.target.checked,
                      enforce_gfv_block: e.target.checked,
                    })
                  }
                />
                T+1/GFV
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.enforce_pdt)}
                  onChange={(e) => setExecCfg({ ...execCfg, enforce_pdt: e.target.checked })}
                />
                PDT
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.enforce_reg_t_eod)}
                  onChange={(e) => setExecCfg({ ...execCfg, enforce_reg_t_eod: e.target.checked })}
                />
                Reg-T
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.enforce_ssr)}
                  onChange={(e) => setExecCfg({ ...execCfg, enforce_ssr: e.target.checked })}
                />
                SSR
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.enable_us_reg_fees)}
                  onChange={(e) =>
                    setExecCfg({ ...execCfg, enable_us_reg_fees: e.target.checked })
                  }
                />
                SEC/TAF
              </label>
              <label
                style={{ fontSize: 11 }}
                title="Exchange trading hours & lunch-break calendar override"
              >
                Calendar
                <select
                  aria-label="Exchange calendar"
                  value={execCfg.exchange_calendar ?? ""}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      exchange_calendar: (e.target.value || null) as ExchangeCalendar | null,
                    })
                  }
                  style={{ marginLeft: 4 }}
                >
                  <option value="">Auto</option>
                  <option value="nyse">NYSE</option>
                  <option value="hkex">HKEX</option>
                  <option value="sse_szse">SSE/SZSE</option>
                  <option value="lse">LSE</option>
                  <option value="tse">TSE</option>
                  <option value="cme">CME</option>
                  <option value="fx24x5">FX 24x5</option>
                  <option value="crypto24x7">Crypto 24x7</option>
                </select>
              </label>
              <label style={{ fontSize: 11 }} title="Fee model preset">
                Fees
                <select
                  aria-label="Fee model"
                  value={execCfg.fee_model ?? "standard"}
                  onChange={(e) =>
                    setExecCfg({ ...execCfg, fee_model: e.target.value as FeeModel })
                  }
                  style={{ marginLeft: 4 }}
                >
                  <option value="standard">Standard</option>
                  <option value="us_equity_reg">US Reg</option>
                  <option value="china_ashare">A-Share</option>
                  <option value="hkex_equity">HKEX</option>
                </select>
              </label>
              <label style={{ fontSize: 11 }} title="Tax-lot cost-basis accounting method">
                TaxLot
                <select
                  aria-label="Tax lot method"
                  value={execCfg.tax_lot_method ?? "average_cost"}
                  onChange={(e) =>
                    setExecCfg({
                      ...execCfg,
                      tax_lot_method: e.target.value as TaxLotMethod,
                    })
                  }
                  style={{ marginLeft: 4 }}
                >
                  <option value="average_cost">Avg Cost</option>
                  <option value="fifo">FIFO</option>
                  <option value="lifo">LIFO</option>
                  <option value="hifo">HIFO</option>
                </select>
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.enable_wash_sale_tracking)}
                  onChange={(e) =>
                    setExecCfg({ ...execCfg, enable_wash_sale_tracking: e.target.checked })
                  }
                />
                Wash-Sale
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
                <input
                  type="checkbox"
                  checked={Boolean(execCfg.enable_drip)}
                  onChange={(e) => setExecCfg({ ...execCfg, enable_drip: e.target.checked })}
                />
                DRIP
              </label>
              <label style={{ fontSize: 11 }} title="Synchronized auxiliary datasets merged via K-way timestamp min-heap">
                Aux Data
                <select
                  aria-label="Auxiliary datasets"
                  multiple
                  size={2}
                  value={auxiliaryDatasets}
                  onChange={(e) => {
                    const picked = Array.from(e.target.selectedOptions).map((o) => o.value);
                    setAuxiliaryDatasets(picked);
                  }}
                  style={{ marginLeft: 4, verticalAlign: "middle", minWidth: 110, fontSize: 10 }}
                >
                  {datasets
                    .filter((d) => d.name !== selectedDataset)
                    .map((d) => (
                      <option key={d.name} value={d.name}>
                        {d.name}
                      </option>
                    ))}
                </select>
              </label>
              <label style={{ fontSize: 11 }}>
                Benchmark
                <input
                  list="ide-benchmark-symbols"
                  value={benchmarkSymbol}
                  onChange={(e) => setBenchmarkSymbol(e.target.value.toUpperCase())}
                  placeholder={selectedDatasetInfo?.symbols[0] ?? "Auto"}
                  style={{ width: 82, marginLeft: 5 }}
                  title="Benchmark symbol for Alpha, Beta, and Information Ratio"
                />
                <datalist id="ide-benchmark-symbols">
                  {(selectedDatasetInfo?.symbols ?? []).map((sym) => (
                    <option key={sym} value={sym} />
                  ))}
                </datalist>
              </label>
              <label style={{ fontSize: 11 }}>
                Start Date
                <input
                  type="date"
                  value={startDateInput}
                  onChange={(e) => setStartDateInput(e.target.value)}
                  style={{ marginLeft: 5 }}
                />
              </label>
              <label style={{ fontSize: 11 }}>
                End Date
                <input
                  type="date"
                  value={endDateInput}
                  onChange={(e) => setEndDateInput(e.target.value)}
                  style={{ marginLeft: 5 }}
                />
              </label>
              <label style={{ fontSize: 11 }}>
                Max Events
                <input
                  type="number"
                  min={0}
                  placeholder="All"
                  value={maxEventsInput}
                  onChange={(e) => setMaxEventsInput(e.target.value)}
                  style={{ width: 74, marginLeft: 5 }}
                />
              </label>
              {(startDateInput || endDateInput || maxEventsInput) && (
                <button
                  className="btn-ghost btn-sm"
                  onClick={() => {
                    setStartDateInput("");
                    setEndDateInput("");
                    setMaxEventsInput("");
                  }}
                >
                  Clear Range
                </button>
              )}
              <label
                style={{
                  fontSize: 11,
                  display: "inline-flex",
                  alignItems: "center",
                  gap: 4,
                  cursor: "pointer",
                }}
                title="Override global Pre-Trade Risk Gate defaults from Engine & Settings for this run"
              >
                <input
                  type="checkbox"
                  checked={overrideRisk}
                  onChange={(e) => setOverrideRisk(e.target.checked)}
                />
                Override Risk Gate
              </label>
              {overrideRisk && (
                <>
                  <label style={{ fontSize: 11 }}>
                    Max Qty
                    <input
                      type="number"
                      min={0.001}
                      value={riskCfg.max_order_qty}
                      onChange={(e) =>
                        setRiskCfg({ ...riskCfg, max_order_qty: Number(e.target.value) })
                      }
                      style={{ width: 72, marginLeft: 4 }}
                    />
                  </label>
                  <label style={{ fontSize: 11 }}>
                    Max Notional($)
                    <input
                      type="number"
                      min={1}
                      value={riskCfg.max_order_notional}
                      onChange={(e) =>
                        setRiskCfg({ ...riskCfg, max_order_notional: Number(e.target.value) })
                      }
                      style={{ width: 88, marginLeft: 4 }}
                    />
                  </label>
                  <label style={{ fontSize: 11 }}>
                    Max Lev(x)
                    <input
                      type="number"
                      step="0.1"
                      min={0.1}
                      value={riskCfg.max_position_weight}
                      onChange={(e) =>
                        setRiskCfg({ ...riskCfg, max_position_weight: Number(e.target.value) })
                      }
                      style={{ width: 58, marginLeft: 4 }}
                    />
                  </label>
                  <label style={{ fontSize: 11 }}>
                    Max DD(%)
                    <input
                      type="number"
                      min={0.5}
                      max={100}
                      value={riskCfg.max_drawdown_pct}
                      onChange={(e) =>
                        setRiskCfg({ ...riskCfg, max_drawdown_pct: Number(e.target.value) })
                      }
                      style={{ width: 56, marginLeft: 4 }}
                    />
                  </label>
                </>
              )}
            </div>
          )}

          {/* Built-in API & 21 Indicators Quick-Insert Drawer */}
          {showApiDocs && (
            <div
              style={{
                maxHeight: 240,
                overflowY: "auto",
                background: "var(--panel)",
                borderBottom: "1px solid var(--border-strong)",
                padding: "10px 12px",
              }}
            >
              <div className="card-title">
                <span>
                  Advanced Orders, Consolidators &amp; Native Rust Indicators ({isPython ? "Python QCAlgorithm" : "Rhai"})
                </span>
                <button className="btn-ghost btn-sm" onClick={() => setShowApiDocs(false)}>
                  Close
                </button>
              </div>
              <div
                style={{
                  display: "grid",
                  gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 220px), 1fr))",
                  gap: 8,
                  marginBottom: 10,
                }}
              >
                {ORDER_SNIPPETS.map((sn) => (
                  <div
                    key={sn.title}
                    style={{
                      padding: 8,
                      borderRadius: 7,
                      border: "1px solid var(--border)",
                      background: "var(--bg-elevated)",
                    }}
                  >
                    <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 4 }}>
                      <strong style={{ fontSize: 11.5 }}>{sn.title}</strong>
                      <button
                        className="btn-sm btn-accent"
                        onClick={() => insertSnippet(isPython ? sn.py : sn.rhai)}
                      >
                        Insert
                      </button>
                    </div>
                    <div className="muted" style={{ fontSize: 11 }}>{sn.desc}</div>
                  </div>
                ))}
              </div>
              <div className="table-scroll">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Indicator</th>
                      <th>Category</th>
                      <th>Call Syntax</th>
                      <th>Description</th>
                      <th></th>
                    </tr>
                  </thead>
                  <tbody>
                    {indicatorsCatalog.map((ind) => {
                      const call = isPython ? ind.python_call : ind.rhai_call;
                      return (
                        <tr key={ind.code}>
                          <td style={{ fontWeight: 600 }}>{ind.name}</td>
                          <td><span className="badge badge-muted">{ind.category}</span></td>
                          <td className="mono" style={{ fontSize: 11, color: "var(--accent)" }}>{call}</td>
                          <td className="muted" style={{ fontSize: 11 }}>{ind.description}</td>
                          <td>
                            <button className="btn-sm" onClick={() => insertSnippet(call)}>
                              Insert
                            </button>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>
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
            <div style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap", minWidth: 0 }}>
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

      {/* Right Institutional Results Dock */}
      {showResultsPane && (
      <section className="ide-results-col" style={{ width: resultsWidth }}>
        {progress && (
          <div
            style={{
              padding: "8px 12px",
              background: "var(--panel)",
              borderBottom: "1px solid var(--border)",
            }}
          >
            <div
              style={{ display: "flex", justifyContent: "space-between", fontSize: 11, marginBottom: 4 }}
              className="mono"
            >
              <span>Rust Engine Executing... {progress.pct.toFixed(0)}%</span>
              <span>
                P99 {fmtLatencyUs(progress.p99_us)} · {fmtUsd(progress.equity)}
              </span>
            </div>
            <div className="progress-track">
              <div className="progress-fill" style={{ width: `${progress.pct}%` }} />
            </div>
          </div>
        )}

        <div className="sub-tabs">
          {(
            [
              ["tearsheet", "Tearsheet"],
              ["equity", "Equity"],
              ["chart", "Chart"],
              ["montecarlo", "Monte Carlo"],
              ["trades", `Trades(${result?.round_trips?.length ?? 0})`],
              ["latency", "Latency"],
              ["plots", "Plots"],
              ["logs", `Logs(${liveLogs.length})`],
            ] as [ResultTab, string][]
          ).map(([id, label]) => (
            <button
              key={id}
              className={`sub-tab ${resultTab === id ? "active" : ""}`}
              onClick={() => setResultTab(id)}
            >
              {label}
            </button>
          ))}
        </div>

        <div className="results-body">
          {!result ? (
            <div className="card" style={{ textAlign: "center", padding: "40px 20px" }}>
              <div style={{ fontSize: 15, fontWeight: 700, marginBottom: 6 }}>
                QuantLab Rust Millisecond Backtest &amp; Tearsheet Dock
              </div>
              <p className="muted" style={{ margin: "0 0 14px" }}>
                Edit any dynamic Rhai or Python <code className="mono">QCAlgorithm</code> strategy on the left and press{" "}
                <code className="mono">F5</code> to compute Alpha/Beta, VaR/CVaR, Monthly Returns, FIFO Round-Trips, 1,000x Monte Carlo bands, and standalone HTML reports.
              </p>
              <button
                className="btn-primary"
                onClick={handleRunBacktest}
                disabled={running || !activeProject}
              >
                <IconPlay size={13} /> Run Active Strategy
              </button>
            </div>
          ) : (
            <>
              <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
                <span
                  className={`badge ${
                    result.provenance === "real_historical" || result.provenance === "live_recorded"
                      ? "badge-ok"
                      : "badge-muted"
                  }`}
                >
                  {result.dataset_name} · {fmtProvenance(result.provenance)}
                </span>
                <a
                  href={`/api/backtests/${encodeURIComponent(result.id)}/report.html`}
                  target="_blank"
                  rel="noreferrer"
                  className="btn-sm btn-accent"
                >
                  <IconExternal size={11} /> Export HTML Report
                </a>
              </div>

              {resultTab === "tearsheet" && (
                <>
                  <div className="kpi-grid">
                    <div className="kpi-box">
                      <div className="kpi-label">Total Return</div>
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
                      <div className="kpi-label">CAGR / Ann. Vol</div>
                      <div className="kpi-val">{fmtPct(result.metrics.cagr_pct)}</div>
                      <div className="kpi-sub">
                        Vol {result.metrics.annualized_volatility_pct.toFixed(1)}%
                      </div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">Sharpe / Sortino</div>
                      <div className="kpi-val">{result.metrics.sharpe_ratio.toFixed(2)}</div>
                      <div className="kpi-sub">Sortino {result.metrics.sortino_ratio.toFixed(2)}</div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">Max DD / Ulcer</div>
                      <div className="kpi-val num-neg">
                        -{result.metrics.max_drawdown_pct.toFixed(2)}%
                      </div>
                      <div className="kpi-sub">Ulcer {result.metrics.ulcer_index.toFixed(2)}</div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">Alpha / Beta</div>
                      <div className="kpi-val">{fmtPct(result.metrics.alpha_pct, 1)}</div>
                      <div className="kpi-sub">
                        Beta {result.metrics.beta.toFixed(2)} · IR{" "}
                        {result.metrics.information_ratio.toFixed(2)}
                      </div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">VaR 95% / CVaR</div>
                      <div className="kpi-val">{fmtPct(result.metrics.var_95_pct)}</div>
                      <div className="kpi-sub">CVaR {fmtPct(result.metrics.cvar_95_pct)}</div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">Win Rate / Payoff</div>
                      <div className="kpi-val">{result.metrics.win_rate_pct.toFixed(1)}%</div>
                      <div className="kpi-sub">
                        Payoff {result.metrics.payoff_ratio.toFixed(2)} · PF{" "}
                        {result.metrics.profit_factor.toFixed(2)}
                      </div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">Expectancy / Streak</div>
                      <div
                        className={`kpi-val ${
                          result.metrics.expectancy >= 0 ? "num-pos" : "num-neg"
                        }`}
                      >
                        {fmtUsd(result.metrics.expectancy)}
                      </div>
                      <div className="kpi-sub">
                        W {result.metrics.max_consecutive_wins} / L{" "}
                        {result.metrics.max_consecutive_losses}
                      </div>
                    </div>
                    <div className="kpi-box">
                      <div className="kpi-label">P50 / P99 Latency</div>
                      <div className="kpi-val num-pos" style={{ fontSize: 14 }}>
                        {fmtLatencyUs(result.latency.p50_us)}
                      </div>
                      <div className="kpi-sub">P99 {fmtLatencyUs(result.latency.p99_us)}</div>
                    </div>
                    {((result.metrics.maker_fills ?? 0) > 0 ||
                      (result.metrics.taker_fills ?? 0) > 0 ||
                      result.execution.brokerage_preset === "hft_maker_rebate") && (
                      <div className="kpi-box">
                        <div className="kpi-label">HFT Maker / Rebate</div>
                        <div className="kpi-val num-pos" style={{ fontSize: 14 }}>
                          {(result.metrics.maker_ratio_pct ?? 0).toFixed(1)}% Maker
                        </div>
                        <div className="kpi-sub">
                          {result.metrics.total_fees < 0
                            ? `+${fmtUsd(Math.abs(result.metrics.total_fees))} Rebate`
                            : `OTR ${(result.metrics.order_to_trade_ratio ?? 0).toFixed(1)}x`}
                        </div>
                      </div>
                    )}
                    {(Math.abs(result.metrics.total_carry_cost ?? 0) > 0.005 ||
                      Math.abs(result.metrics.total_dividend_cash ?? 0) > 0.005 ||
                      Math.abs(result.metrics.total_funding_cash ?? 0) > 0.005) && (
                      <div className="kpi-box">
                        <div className="kpi-label">Carry / Div / Funding</div>
                        <div
                          className={`kpi-val ${
                            (result.metrics.total_dividend_cash ?? 0) +
                              (result.metrics.total_funding_cash ?? 0) -
                              (result.metrics.total_carry_cost ?? 0) >=
                            0
                              ? "num-pos"
                              : "num-neg"
                          }`}
                          style={{ fontSize: 14 }}
                        >
                          {fmtUsd(
                            (result.metrics.total_dividend_cash ?? 0) +
                              (result.metrics.total_funding_cash ?? 0) -
                              (result.metrics.total_carry_cost ?? 0)
                          )}
                        </div>
                        <div className="kpi-sub">
                          Carry -{fmtUsd(result.metrics.total_carry_cost ?? 0)} · Div{" "}
                          {fmtUsd(result.metrics.total_dividend_cash ?? 0)}
                        </div>
                      </div>
                    )}
                  </div>

                  <CurrencyBreakdown
                    baseCurrency={result.metrics.base_currency}
                    cashBalances={result.metrics.cash_balances}
                    equity={result.metrics.final_equity}
                    dividendCash={result.metrics.total_dividend_cash}
                    fundingCash={result.metrics.total_funding_cash}
                    carryCost={result.metrics.total_carry_cost}
                  />

                  <AlgoOrdersPanel
                    algos={result.algo_orders}
                    title="Algorithmic Execution & TCA Summary"
                  />

                  <GreeksStrip
                    greeks={result.metrics.portfolio_greeks}
                    stressMarginReq={result.metrics.stress_margin_req}
                  />

                  <div className="card" style={{ padding: 10 }}>
                    <div className="card-title">Equity Curve vs Benchmark</div>
                    <EquityDrawdownChart points={result.equity_curve} height={190} />
                  </div>

                  <div className="card" style={{ padding: 10 }}>
                    <div className="card-title">Monthly Returns Heatmap (%)</div>
                    <MonthlyReturnsHeatmap cells={result.monthly_returns ?? []} />
                  </div>
                </>
              )}

              {resultTab === "equity" && (
                <>
                  <div className="card" style={{ padding: 10 }}>
                    <div className="card-title">
                      <span>Strategy Equity vs Benchmark</span>
                      <span className="mono muted">
                        Fees {fmtUsd(result.metrics.total_fees)} · Slippage{" "}
                        {fmtUsd(result.metrics.total_slippage)}
                      </span>
                    </div>
                    <EquityDrawdownChart points={result.equity_curve} height={210} />
                  </div>
                  <div className="card" style={{ padding: 10 }}>
                    <div className="card-title">Underwater Drawdown (%)</div>
                    <DrawdownChart points={result.equity_curve} height={115} />
                  </div>
                  {(result.rolling_metrics?.length ?? 0) > 0 && (
                    <div className="card" style={{ padding: 10 }}>
                      <div className="card-title">Rolling Sharpe Ratio</div>
                      <RollingSharpeChart points={result.rolling_metrics} height={130} />
                    </div>
                  )}
                </>
              )}

              {resultTab === "chart" && (
                <div className="card" style={{ padding: 10 }}>
                  <div className="card-title">
                    <span>OHLCV Candlesticks &amp; Trade Execution Markers</span>
                    <span className="mono muted">
                      {result.chart_bars.length} bars · {result.fills.length} fills
                    </span>
                  </div>
                  {result.chart_bars.length > 0 ? (
                    <CandlestickTradesChart
                      bars={result.chart_bars}
                      fills={result.fills}
                      height={360}
                    />
                  ) : (
                    <div className="muted">No OHLCV bars available for current dataset</div>
                  )}
                </div>
              )}

              {resultTab === "montecarlo" && (
                <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                  <div className="card" style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 10 }}>
                    <div>
                      <strong>Monte Carlo Robustness Test (Rust Bootstrap)</strong>
                      <div className="muted" style={{ fontSize: 11.5 }}>
                        Runs 1,000x random return resamples to quantify terminal equity bands and P95 tail drawdown risk
                      </div>
                    </div>
                    <button
                      className="btn-primary btn-sm"
                      onClick={handleRunMonteCarlo}
                      disabled={mcLoading}
                    >
                      {mcLoading ? "Simulating..." : "Run 1,000x Sim"}
                    </button>
                  </div>
                  {mcResult && <MonteCarloFanChart mc={mcResult} />}
                </div>
              )}

              {resultTab === "trades" && (
                <>
                  <TradePnlDistributionChart
                    roundTrips={result.round_trips ?? []}
                    totalFees={result.metrics.total_fees}
                    totalSlippage={result.metrics.total_slippage}
                    netProfit={result.metrics.net_profit}
                    avgDurationSecs={result.metrics.avg_trade_duration_secs}
                  />
                  <div className="card" style={{ padding: 0, overflow: "auto", maxHeight: 440 }}>
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Symbol</th>
                          <th>Side</th>
                          <th>Qty</th>
                          <th>Entry</th>
                          <th>Exit</th>
                          <th>Net PnL</th>
                          <th>Return</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(result.round_trips ?? []).length === 0 ? (
                          <tr>
                            <td colSpan={7} className="muted" style={{ textAlign: "center", padding: 20 }}>
                              No closed round-trips yet ({result.fills.length} total fills)
                            </td>
                          </tr>
                        ) : (
                          result.round_trips.slice(0, 200).map((rt, i) => (
                            <tr key={i}>
                              <td className="mono">{rt.symbol}</td>
                              <td>
                                <span
                                  className={`badge ${
                                    rt.direction === "Long" ? "badge-ok" : "badge-bad"
                                  }`}
                                >
                                  {rt.direction}
                                </span>
                              </td>
                              <td className="mono">{rt.quantity.toFixed(3)}</td>
                              <td className="mono">{rt.entry_price.toFixed(3)}</td>
                              <td className="mono">{rt.exit_price.toFixed(3)}</td>
                              <td className={rt.net_pnl >= 0 ? "num-pos" : "num-neg"}>
                                {fmtUsd(rt.net_pnl)}
                              </td>
                              <td className={rt.return_pct >= 0 ? "num-pos" : "num-neg"}>
                                {fmtPct(rt.return_pct)}
                              </td>
                            </tr>
                          ))
                        )}
                      </tbody>
                    </table>
                  </div>
                </>
              )}

              {resultTab === "latency" && <LatencyTelemetryPanel report={result.latency} />}

              {resultTab === "plots" && (
                <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                  {groupedPlots.size === 0 ? (
                    <div className="card muted">
                      Strategy did not emit custom series via <code className="mono">ctx.plot(...)</code> or{" "}
                      <code className="mono">self.plot(...)</code>.
                    </div>
                  ) : (
                    Array.from(groupedPlots.entries()).map(([chartName, pts]) => (
                      <CustomPlotChart key={chartName} title={chartName} points={pts} height={190} />
                    ))
                  )}
                </div>
              )}

              {resultTab === "logs" && (
                <div className="console-box">
                  {liveLogs.length === 0 ? (
                    <div className="muted">No console logs emitted</div>
                  ) : (
                    liveLogs.map((l, idx) => (
                      <div className="log-line" key={idx}>
                        <span className="muted">{fmtTimeShort(l.ts_ns)}</span>
                        <span className={`log-${l.level}`}>{l.level}</span>
                        <span>{l.message}</span>
                      </div>
                    ))
                  )}
                </div>
              )}
            </>
          )}
        </div>
      </section>
      )}

      {/* New Dynamic Strategy Project Modal */}
      {showNewModal && (
        <div
          className="modal-backdrop"
          onClick={() => setShowNewModal(false)}
          onKeyDown={(e) => {
            if (e.key === "Escape") {
              e.preventDefault();
              setShowNewModal(false);
            }
          }}
        >
          <div
            className="modal-card"
            role="dialog"
            aria-modal="true"
            aria-labelledby="ide-new-proj-title"
            onClick={(e) => e.stopPropagation()}
          >
            <h3 id="ide-new-proj-title" style={{ margin: "0 0 12px" }}>
              Create Dynamic Strategy Project
            </h3>
            <div className="form-grid">
              <div className="form-row">
                <label>Project Name</label>
                <input
                  value={newProjName}
                  onChange={(e) => setNewProjName(e.target.value)}
                  placeholder="e.g., my-donchian-trend"
                  autoFocus
                />
              </div>
              <div className="form-row">
                <label>Strategy Runtime</label>
                <select
                  value={newProjLang}
                  onChange={(e) => {
                    setNewProjLang(e.target.value as StrategyLanguage);
                    setNewProjTemplate("");
                  }}
                >
                  <option value="rhai">Rhai Script (Embedded Rust · Microsecond Latency · Zero Deps)</option>
                  <option value="python">Python (QuantConnect QCAlgorithm Compatible)</option>
                </select>
              </div>
              <div className="form-row">
                <label>Starter Template on Disk (Optional)</label>
                <select
                  value={newProjTemplate}
                  onChange={(e) => setNewProjTemplate(e.target.value)}
                >
                  <option value="">Blank Strategy Skeleton</option>
                  {templates
                    .filter((t) => t.manifest.language === newProjLang)
                    .map((t) => (
                      <option key={t.id} value={t.id}>
                        {t.manifest.name} — {t.manifest.description}
                      </option>
                    ))}
                </select>
              </div>
              <div className="form-row">
                <label>Description</label>
                <input
                  value={newProjDesc}
                  onChange={(e) => setNewProjDesc(e.target.value)}
                  placeholder="Signal hypothesis & target timeframe"
                />
              </div>
              <div style={{ display: "flex", justifyContent: "flex-end", gap: 8, marginTop: 6 }}>
                <button onClick={() => setShowNewModal(false)}>Cancel</button>
                <button className="btn-primary" onClick={handleCreateProject}>
                  Create &amp; Open in IDE
                </button>
              </div>
            </div>
          </div>
        </div>
      )}

      <ModalDialog
        open={dialog !== null}
        mode={
          dialog?.kind === "clone" || dialog?.kind === "rename_file"
            ? "prompt"
            : "confirm"
        }
        title={
          dialog?.kind === "clone"
            ? "Clone strategy project"
            : dialog?.kind === "delete_project"
              ? "Delete strategy project?"
              : dialog?.kind === "reset_template"
                ? "Reset to starter template?"
                : dialog?.kind === "rename_file"
                  ? "Rename project file"
                  : dialog?.kind === "delete_file"
                    ? "Delete project file?"
                    : dialog?.kind === "switch_project"
                      ? "Discard unsaved edits?"
                      : dialog?.kind === "close_tab"
                        ? "Close unsaved file tab?"
                        : ""
        }
        description={
          dialog?.kind === "clone"
            ? "Enter a name for the cloned strategy project:"
            : dialog?.kind === "delete_project"
              ? `Permanently delete strategy project "${activeProject?.manifest.name ?? ""}" and all of its workspace files?`
              : dialog?.kind === "reset_template"
                ? `Restore "${activeProject?.manifest.name ?? ""}" back to its original starter template? Unsaved changes will be overwritten.`
                : dialog?.kind === "rename_file"
                  ? `Enter the new filename for "${dialog.oldPath}":`
                  : dialog?.kind === "delete_file"
                    ? `Delete file "${dialog.path}" from "${activeProject?.manifest.name ?? ""}"?`
                    : dialog?.kind === "switch_project"
                      ? "You have unsaved edits in open tabs. Switching projects will discard unsaved file changes."
                      : dialog?.kind === "close_tab"
                        ? `Tab "${dialog.path}" has unsaved edits. Close and discard changes?`
                        : undefined
        }
        defaultValue={
          dialog?.kind === "clone"
            ? dialog.defaultName
            : dialog?.kind === "rename_file"
              ? dialog.oldPath
              : ""
        }
        confirmLabel={
          dialog?.kind === "clone"
            ? "Clone Project"
            : dialog?.kind === "delete_project"
              ? "Delete Project"
              : dialog?.kind === "reset_template"
                ? "Reset Template"
                : dialog?.kind === "rename_file"
                  ? "Rename File"
                  : dialog?.kind === "delete_file"
                    ? "Delete File"
                    : dialog?.kind === "switch_project"
                      ? "Discard & Switch"
                      : "Discard & Close"
        }
        danger={dialog?.kind !== "clone" && dialog?.kind !== "rename_file"}
        onConfirm={(val) => {
          const cur = dialog;
          setDialog(null);
          if (!cur) return;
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
        onCancel={() => setDialog(null)}
      />
    </div>
  );
}
