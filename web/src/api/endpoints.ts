import type {
  AdapterDescriptor,
  AlertConfig,
  AlertDeliveryResult,
  AlgoOrderSpecDto,
  AssetClass,
  BacktestRunRecord,
  BrokerVenueDescriptor,
  CorporateAction,
  CredentialProfileMeta,
  DatasetInfo,
  DatasetSummary,
  ExecutionConfig,
  ExecutionVenue,
  HealthInfo,
  IbkrConfig,
  IbkrConnectionStatus,
  IndicatorDescriptor,
  MarketFeedSource,
  OptionChainResponse,
  ProjectFileContent,
  ProjectFileInfo,
  ProjectManifest,
  ReconciliationReport,
  Resolution,
  RiskConfig,
  StrategyLanguage,
  StrategyProject,
  SymbolProperties,
  ValidationOutcome,
} from "./typesCore";
import type {
  AllocationMode,
  BacktestSummaryItem,
  CalibrateVolSurfaceResponseDto,
  CapacityFrontierReportDto,
  CompositeFactorSpec,
  ContinuousFuturesRequest,
  ContinuousRollEvent,
  EquityBasketOptimizeRequest,
  EquityBasketOptimizeResult,
  FactorPreset,
  FactorTearsheetReport,
  HftLatencySweepResult,
  HftMicrostructureReport,
  LiveSessionRecord,
  MetaPortfolioSpec,
  MonteCarloResult,
  ObjectStoreItem,
  OptimizationJobSnapshot,
  OptimizationMethod,
  OptimizationResult,
  PaperSessionSnapshot,
  ParamRange,
  PortfolioCombineResult,
  RecorderSessionSnapshot,
  RecorderStartRequest,
  ResearchReport,
  VenueBinding,
  WinsorizeMode,
} from "./typesWorkstation";

let cachedSessionToken = "";
let bootstrapPromise: Promise<string> | null = null;
const authRequiredListeners = new Set<(required: boolean) => void>();

export function onAuthRequired(listener: (required: boolean) => void): () => void {
  authRequiredListeners.add(listener);
  return () => {
    authRequiredListeners.delete(listener);
  };
}

function notifyAuthRequired(required: boolean): void {
  for (const fn of authRequiredListeners) {
    fn(required);
  }
}

export function resetSessionTokenCache(): void {
  cachedSessionToken = "";
  bootstrapPromise = null;
}

export function setSessionToken(token: string): void {
  cachedSessionToken = token.trim();
  if (cachedSessionToken) {
    notifyAuthRequired(false);
  }
}

function getLocalSessionToken(): string {
  if (cachedSessionToken) return cachedSessionToken;
  if (typeof document === "undefined") return "";
  const el = document.querySelector('meta[name="quantlab-csrf-token"]');
  const tok = el?.getAttribute("content")?.trim() ?? "";
  if (tok) cachedSessionToken = tok;
  return tok;
}

async function ensureLocalSessionToken(): Promise<string> {
  const existing = getLocalSessionToken();
  if (existing || typeof window === "undefined") return existing;
  if (!bootstrapPromise) {
    bootstrapPromise = fetch("/api/auth/session", {
      method: "GET",
      credentials: "same-origin",
      headers: { "X-Requested-With": "QuantLabWorkstation" },
    })
      .then(async (r) => {
        if (!r.ok) return "";
        const data = (await r.json()) as { token?: string };
        cachedSessionToken = data.token?.trim() ?? "";
        if (cachedSessionToken) notifyAuthRequired(false);
        return cachedSessionToken;
      })
      .catch(() => "")
      .finally(() => {
        bootstrapPromise = null;
      });
  }
  return bootstrapPromise;
}

async function exchangeSessionToken(rawToken: string): Promise<string> {
  const trimmed = rawToken.trim();
  if (!trimmed) {
    throw new Error("Please enter the session token from data/.api_token.");
  }
  const res = await fetch("/api/auth/session", {
    method: "POST",
    credentials: "same-origin",
    headers: {
      "X-QuantLab-Token": trimmed,
      "X-Requested-With": "QuantLabWorkstation",
    },
  });
  if (!res.ok) {
    let msg = `Authentication failed (HTTP ${res.status})`;
    try {
      const data = (await res.json()) as { error?: string };
      if (data.error) msg = data.error;
    } catch {
      // keep default message
    }
    throw new Error(msg);
  }
  const data = (await res.json()) as { token?: string };
  const verified = data.token?.trim() || trimmed;
  cachedSessionToken = verified;
  notifyAuthRequired(false);
  return verified;
}

async function req<T>(url: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  const token = getLocalSessionToken() || (await ensureLocalSessionToken());
  if (token && !headers.has("X-QuantLab-Token")) {
    headers.set("X-QuantLab-Token", token);
  }
  headers.set("X-Requested-With", "QuantLabWorkstation");

  const res = await fetch(url, {
    ...init,
    credentials: "same-origin",
    headers,
  });
  if (!res.ok) {
    if (res.status === 401) {
      notifyAuthRequired(true);
    }
    let msg = `HTTP ${res.status}`;
    try {
      const data = (await res.json()) as { error?: string };
      if (data.error) msg = data.error;
    } catch {
      const txt = await res.text();
      if (txt) msg = txt;
    }
    throw new Error(msg);
  }
  return (await res.json()) as T;
}

async function downloadAuthenticatedFile(url: string, fallbackName: string): Promise<string> {
  const headers = new Headers();
  const token = getLocalSessionToken() || (await ensureLocalSessionToken());
  if (token) {
    headers.set("X-QuantLab-Token", token);
  }
  headers.set("X-Requested-With", "QuantLabWorkstation");
  const res = await fetch(url, {
    method: "GET",
    credentials: "same-origin",
    headers,
  });
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    try {
      const data = (await res.json()) as { error?: string };
      if (data.error) msg = data.error;
    } catch {
      const txt = await res.text();
      if (txt) msg = txt;
    }
    throw new Error(msg);
  }
  const disp = res.headers.get("Content-Disposition") ?? "";
  const match = disp.match(/filename="?([^";]+)"?/i);
  const filename = match?.[1]?.trim() || fallbackName;
  const blob = await res.blob();
  if (
    typeof document !== "undefined" &&
    typeof URL !== "undefined" &&
    typeof URL.createObjectURL === "function"
  ) {
    const blobUrl = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = blobUrl;
    link.download = filename;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    window.setTimeout(() => URL.revokeObjectURL(blobUrl), 1000);
  }
  return filename;
}

export const api = {
  exchangeSessionToken,
  health: () => req<HealthInfo>("/api/health"),
  adapters: () => req<{ adapters: AdapterDescriptor[] }>("/api/adapters"),
  indicators: () => req<IndicatorDescriptor[]>("/api/indicators"),
  listSymbolPresets: () => req<SymbolProperties[]>("/api/symbols/presets"),
  getRiskDefaults: () => req<RiskConfig>("/api/settings/risk"),
  putRiskDefaults: (cfg: RiskConfig) =>
    req<RiskConfig>("/api/settings/risk", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  getIbkrDefaults: () => req<IbkrConfig>("/api/settings/ibkr"),
  putIbkrDefaults: (cfg: IbkrConfig) =>
    req<IbkrConfig>("/api/settings/ibkr", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  checkIbkrConnection: (cfg?: IbkrConfig) =>
    req<IbkrConnectionStatus>("/api/ibkr/check", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: cfg ? JSON.stringify(cfg) : undefined,
    }),
  listBrokerVenues: () => req<{ venues: BrokerVenueDescriptor[] }>("/api/brokers/venues"),
  listCredentials: () => req<{ profiles: CredentialProfileMeta[] }>("/api/credentials"),
  upsertCredential: (body: {
    id: string;
    label: string;
    provider: string;
    is_testnet: boolean;
    account_hint?: string;
    api_key?: string;
    api_secret?: string;
    passphrase?: string;
    webhook_url?: string;
    bot_token?: string;
  }) =>
    req<CredentialProfileMeta>("/api/credentials", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteCredential: (id: string) =>
    req<{ deleted: string }>(`/api/credentials/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  getAlertSettings: () => req<AlertConfig>("/api/settings/alerts"),
  putAlertSettings: (cfg: AlertConfig) =>
    req<AlertConfig>("/api/settings/alerts", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  sendTestAlert: () =>
    req<{ results: AlertDeliveryResult[] }>("/api/alerts/test", {
      method: "POST",
    }),
  reconcilePaperSession: (id: string) =>
    req<ReconciliationReport>(`/api/paper/${encodeURIComponent(id)}/reconcile`, {
      method: "POST",
    }),

  listTemplates: () => req<StrategyProject[]>("/api/templates"),
  listProjects: () => req<StrategyProject[]>("/api/projects"),
  getProject: (id: string) => req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}`),
  createProject: (body: {
    name: string;
    description: string;
    language: StrategyLanguage;
    template_id?: string | null;
  }) =>
    req<StrategyProject>("/api/projects", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  cloneProject: (id: string, new_name: string) =>
    req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}/clone`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ new_name }),
    }),
  resetProject: (id: string, template_id?: string | null) =>
    req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}/reset`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ template_id: template_id ?? null }),
    }),
  deleteProject: (id: string) =>
    req<{ deleted: string }>(`/api/projects/${encodeURIComponent(id)}`, { method: "DELETE" }),
  updateManifest: (id: string, manifest: ProjectManifest) =>
    req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}/manifest`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(manifest),
    }),
  validateProject: (id: string) =>
    req<ValidationOutcome>(`/api/projects/${encodeURIComponent(id)}/validate`, {
      method: "POST",
    }),
  readFile: (id: string, path: string) =>
    req<ProjectFileContent>(
      `/api/projects/${encodeURIComponent(id)}/files?path=${encodeURIComponent(path)}`
    ),
  writeFile: (id: string, path: string, content: string) =>
    req<ProjectFileContent>(`/api/projects/${encodeURIComponent(id)}/files`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ path, content }),
    }),
  renameFile: (id: string, old_path: string, new_path: string) =>
    req<ProjectFileInfo>(`/api/projects/${encodeURIComponent(id)}/files/rename`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ old_path, new_path }),
    }),
  deleteFile: (id: string, path: string) =>
    req<{ deleted: string }>(
      `/api/projects/${encodeURIComponent(id)}/files?path=${encodeURIComponent(path)}`,
      { method: "DELETE" }
    ),

  listDatasets: () => req<DatasetInfo[]>("/api/datasets"),
  getDatasetSummary: (name: string) =>
    req<DatasetSummary>(`/api/datasets/${encodeURIComponent(name)}`),
  deleteDataset: (name: string) =>
    req<{ deleted: string }>(`/api/datasets/${encodeURIComponent(name)}`, { method: "DELETE" }),
  updateDatasetMetadata: (
    name: string,
    body: {
      symbol_properties?: Record<string, SymbolProperties>;
      corporate_actions?: CorporateAction[];
    }
  ) =>
    req<DatasetInfo>(`/api/datasets/${encodeURIComponent(name)}/metadata`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  getDatasetFundamentals: (name: string) =>
    req<{
      dataset: string;
      fundamentals: Record<string, unknown>[];
      earnings_events: Record<string, unknown>[];
      constituent_windows: Record<string, { start_ts_ns: number; end_ts_ns?: number | null }>;
    }>(`/api/datasets/${encodeURIComponent(name)}/fundamentals`),
  updateDatasetFundamentals: (
    name: string,
    body: {
      fundamentals: Record<string, unknown>[];
      earnings_events: Record<string, unknown>[];
      constituent_windows?: Record<string, { start_ts_ns: number; end_ts_ns?: number | null }>;
    }
  ) =>
    req<DatasetInfo>(`/api/datasets/${encodeURIComponent(name)}/fundamentals`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  downloadDatasetCsv: async (name: string): Promise<string> =>
    downloadAuthenticatedFile(`/api/datasets/${encodeURIComponent(name)}/export`, `${name}.csv`),
  downloadDatasetJsonl: async (name: string): Promise<string> =>
    downloadAuthenticatedFile(
      `/api/datasets/${encodeURIComponent(name)}/export.jsonl`,
      `${name}.jsonl`
    ),
  uploadDataset: (form: FormData) =>
    req<{ dataset: DatasetInfo; validation: unknown }>("/api/datasets/upload", {
      method: "POST",
      body: form,
    }),
  fetchPublicDataset: (body: {
    provider:
      | "binance"
      | "binance_futures"
      | "bybit"
      | "okx"
      | "yahoo"
      | "coinbase"
      | "stooq"
      | "bybit_options"
      | "okx_options"
      | "deribit_options"
      | "alpaca_options"
      | "polygon"
      | "databento";
    symbol: string;
    interval: string;
    limit: number;
    dataset_name?: string;
    start_ts?: string;
    end_ts?: string;
    append_to_existing?: boolean;
    include_actions?: boolean;
    sync_edgar_pit?: boolean;
    partitioned?: boolean;
    schema?: string;
    credential_profile?: string;
    run_id?: string;
    max_pages?: number;
    pacing_ms?: number;
  }) =>
    req<DatasetInfo>("/api/datasets/fetch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  syncDatasetEdgar: (
    name: string,
    body: {
      ticker: string;
      sector?: string;
      user_agent?: string;
      max_years?: number;
    }
  ) =>
    req<{
      cik: string;
      ticker: string;
      synced_count: number;
      dataset: DatasetInfo;
    }>(`/api/datasets/${encodeURIComponent(name)}/fundamentals/sync-edgar`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  queryDataset: (
    name: string,
    body: {
      start_ts_ns?: number;
      end_ts_ns?: number;
      symbol?: string;
      min_volume?: number;
      max_spread_bps?: number;
      offset?: number;
      limit?: number;
    }
  ) =>
    req<{
      dataset: string;
      schema_kind: string;
      partitioned?: boolean;
      partitions_total?: number;
      partitions_scanned?: number;
      scanned_rows: number;
      matched_rows: number;
      offset: number;
      limit: number;
      summary: {
        min_price: number | null;
        max_price: number | null;
        p50_price: number | null;
        p95_price: number | null;
        min_spread_bps: number | null;
        max_spread_bps: number | null;
        p50_spread_bps: number | null;
        p95_spread_bps: number | null;
        stats_sampled: number;
      };
      rows: Record<string, unknown>[];
    }>(`/api/datasets/${encodeURIComponent(name)}/query`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  importDatabentoLocal: (body: {
    name: string;
    symbol: string;
    description?: string;
    asset_class?: AssetClass;
    schema_kind?: "bars" | "ticks" | "orderbook_l2";
    resolution?: Resolution;
    content: string;
  }) =>
    req<DatasetInfo>("/api/datasets/import/databento", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  stitchContinuousFutures: (body: ContinuousFuturesRequest) =>
    req<{ dataset: DatasetInfo; rolls: ContinuousRollEvent[] }>(
      "/api/datasets/futures/continuous",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      }
    ),
  fetchIbkrDataset: (body: {
    symbol: string;
    duration_str: string;
    bar_size: string;
    what_to_show?: string;
    use_rth?: boolean;
    dataset_name?: string;
    ibkr?: IbkrConfig;
    start_ts?: string;
    end_ts?: string;
    append_to_existing?: boolean;
    run_id?: string;
    max_pages?: number;
    pacing_ms?: number;
  }) =>
    req<DatasetInfo>("/api/datasets/ibkr", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  resampleDataset: (name: string, body: { period_secs: number; new_name?: string }) =>
    req<DatasetInfo>(`/api/datasets/${encodeURIComponent(name)}/resample`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  generateSynthBars: (body: {
    name: string;
    description: string;
    asset_class: AssetClass;
    spec: {
      symbols: string[];
      resolution: Resolution;
      count_per_symbol: number;
      start_price: number;
      annual_volatility: number;
      annual_drift: number;
      seed: number;
    };
  }) =>
    req<DatasetInfo>("/api/datasets/synthetic/bars", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  generateSynthTicks: (body: {
    name: string;
    description: string;
    asset_class: AssetClass;
    spec: {
      symbol: string;
      count: number;
      interval_ms: number;
      start_price: number;
      spread_bps: number;
      seed: number;
    };
  }) =>
    req<DatasetInfo>("/api/datasets/synthetic/ticks", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  generateSynthOptions: (body: {
    name: string;
    spec: {
      underlying: string;
      snapshots: number;
      start_spot: number;
      atm_iv: number;
      skew_slope?: number;
      smile_curvature?: number;
      dtes?: number[];
      strikes_each_side?: number;
      seed?: number;
    };
  }) =>
    req<DatasetInfo>("/api/datasets/synthetic/options", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  getDatasetOptionChain: (name: string, snapshot = -1) =>
    req<OptionChainResponse>(
      `/api/datasets/${encodeURIComponent(name)}/option-chain?snapshot=${encodeURIComponent(String(snapshot))}`
    ),
  calibrateOptionsSurface: (body: {
    dataset?: string;
    sabr_beta?: number;
    grid_strike_steps?: number;
  }) =>
    req<CalibrateVolSurfaceResponseDto>("/api/options/surface-calibrate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  listRecorders: () => req<RecorderSessionSnapshot[]>("/api/recorder"),
  getRecorder: (id: string) =>
    req<RecorderSessionSnapshot>(`/api/recorder/${encodeURIComponent(id)}`),
  startRecorder: (body: RecorderStartRequest) =>
    req<RecorderSessionSnapshot>("/api/recorder/start", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  stopRecorder: (id: string) =>
    req<RecorderSessionSnapshot>(`/api/recorder/${encodeURIComponent(id)}/stop`, {
      method: "POST",
    }),
  deleteRecorder: (id: string) =>
    req<{ deleted: string }>(`/api/recorder/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),

  listBacktests: () => req<BacktestSummaryItem[]>("/api/backtests"),
  getBacktest: (id: string) => req<BacktestRunRecord>(`/api/backtests/${encodeURIComponent(id)}`),
  deleteBacktest: (id: string) =>
    req<{ deleted: string }>(`/api/backtests/${encodeURIComponent(id)}`, { method: "DELETE" }),
  runBacktest: (body: {
    run_id?: string | null;
    project_id: string;
    dataset: string;
    auxiliary_datasets?: string[];
    parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
    benchmark_symbol?: string | null;
  }) =>
    req<BacktestRunRecord>("/api/backtests", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  runMonteCarlo: (id: string, iterations = 1000) =>
    req<MonteCarloResult>(`/api/backtests/${encodeURIComponent(id)}/montecarlo`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ iterations, seed: 42 }),
    }),
  getBacktestCapacityCurve: (
    id: string,
    body?: {
      min_aum_usd?: number;
      max_aum_usd?: number;
      steps?: number;
      impact_coeff?: number;
      default_adv_usd?: number;
      max_adv_participation_pct?: number;
    }
  ) =>
    req<CapacityFrontierReportDto>(`/api/backtests/${encodeURIComponent(id)}/capacity-curve`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body ?? {}),
    }),

  runResearch: (body: {
    dataset: string;
    primary_symbol?: string;
    indicators: { kind: string; period: number; param2: number }[];
  }) =>
    req<ResearchReport>("/api/research/analyze", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  runFactorTearsheet: (body: {
    dataset?: string;
    datasets?: string[];
    factor: FactorPreset;
    lookback: number;
    direction?: number;
    zscore_normalize?: boolean;
    periods: number[];
    quantiles: number;
    composite?: CompositeFactorSpec;
    winsorize?: WinsorizeMode;
    neutralize_sector?: boolean;
    neutralize_log_mcap?: boolean;
    neutralize_beta?: boolean;
    neutralize_ridge_lambda?: number;
  }) =>
    req<FactorTearsheetReport>("/api/research/factor-tearsheet", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  analyzeHft: (body: { dataset: string; symbol?: string }) =>
    req<HftMicrostructureReport>("/api/hft/analyze", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  runHftLatencySweep: (body: {
    project_id: string;
    dataset: string;
    latencies_us?: number[];
    parameters?: Record<string, unknown>;
    execution?: ExecutionConfig;
    risk?: RiskConfig | null;
  }) =>
    req<HftLatencySweepResult>("/api/hft/latency-sweep", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  combinePortfolios: (body: {
    run_ids: string[];
    mode: AllocationMode;
    custom_weights: number[];
    initial_capital: number;
    min_weight?: number;
    max_weight?: number;
    rebalance_every_steps?: number;
    rebalance_cost_bps?: number;
    risk_free_rate_ann?: number;
  }) =>
    req<PortfolioCombineResult>("/api/portfolio/combine", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  optimizeEquityBasket: (body: EquityBasketOptimizeRequest) =>
    req<EquityBasketOptimizeResult>("/api/portfolio/equity-optimize", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  listMetaPortfolios: () => req<MetaPortfolioSpec[]>("/api/portfolio/meta"),
  createMetaPortfolio: (spec: MetaPortfolioSpec) =>
    req<MetaPortfolioSpec>("/api/portfolio/meta", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(spec),
    }),
  deleteMetaPortfolio: (id: string) =>
    req<{ ok: boolean }>(`/api/portfolio/meta/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  deployMetaPortfolio: (id: string) =>
    req<PaperSessionSnapshot>(`/api/portfolio/meta/${encodeURIComponent(id)}/deploy`, {
      method: "POST",
    }),

  listOptimizations: () => req<OptimizationResult[]>("/api/optimizations"),
  runOptimization: (body: {
    project_id: string;
    dataset: string;
    method: OptimizationMethod;
    param_ranges: ParamRange[];
    max_trials: number;
    objective: string;
    secondary_objective?: string | null;
    walk_forward_split: number | null;
    walk_forward_mode?: "single" | "rolling" | "anchored" | "combinatorial_purged_cv";
    walk_forward_windows?: number | null;
    cpcv_groups?: number | null;
    cpcv_test_groups?: number | null;
    purge_bars?: number | null;
    embargo_pct?: number | null;
    base_parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
  }) =>
    req<OptimizationResult>("/api/optimizations", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  listOptimizationJobs: () => req<OptimizationJobSnapshot[]>("/api/optimizations/jobs"),
  getOptimizationJob: (jobId: string) =>
    req<OptimizationJobSnapshot>(`/api/optimizations/jobs/${encodeURIComponent(jobId)}`),
  startOptimizationJob: (body: {
    project_id: string;
    dataset: string;
    method: OptimizationMethod;
    param_ranges: ParamRange[];
    max_trials: number;
    objective: string;
    secondary_objective?: string | null;
    walk_forward_split: number | null;
    walk_forward_mode?: "single" | "rolling" | "anchored" | "combinatorial_purged_cv";
    walk_forward_windows?: number | null;
    cpcv_groups?: number | null;
    cpcv_test_groups?: number | null;
    purge_bars?: number | null;
    embargo_pct?: number | null;
    base_parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
  }) =>
    req<OptimizationJobSnapshot>("/api/optimizations/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  cancelOptimizationJob: (jobId: string) =>
    req<OptimizationJobSnapshot>(`/api/optimizations/jobs/${encodeURIComponent(jobId)}/cancel`, {
      method: "POST",
    }),

  listPaperSessions: () => req<PaperSessionSnapshot[]>("/api/paper"),
  listPersistedPaperSessions: () => req<LiveSessionRecord[]>("/api/paper/persisted"),
  resumePaperSession: (id: string) =>
    req<PaperSessionSnapshot>(`/api/paper/${encodeURIComponent(id)}/resume`, {
      method: "POST",
    }),
  flattenOrphansPaperSession: (id: string) =>
    req<{ flattened: boolean; session_id: string }>(
      `/api/paper/${encodeURIComponent(id)}/flatten-orphans`,
      { method: "POST" }
    ),
  deployPaper: (body: {
    project_id: string;
    symbol: string;
    execution_venue?: ExecutionVenue;
    feed_source: MarketFeedSource;
    tick_interval_ms: number;
    start_price: number;
    parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
    ibkr?: IbkrConfig;
    credential_profile?: string | null;
    arm_live_trading?: boolean;
    cancel_on_disconnect_timeout_secs?: number | null;
    extra_venues?: VenueBinding[];
  }) =>
    req<PaperSessionSnapshot>("/api/paper", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  stopPaper: (id: string) =>
    req<{ stopped: string }>(`/api/paper/${encodeURIComponent(id)}/stop`, { method: "POST" }),
  deletePaper: (id: string) =>
    req<{ deleted: string }>(`/api/paper/${encodeURIComponent(id)}`, { method: "DELETE" }),
  paperManualOrder: (
    id: string,
    body: {
      symbol: string;
      side: "buy" | "sell";
      order_type: "market" | "limit" | "stop" | "stop_limit" | "trailing_stop";
      quantity: number;
      limit_price?: number | null;
      stop_price?: number | null;
      trailing_pct?: number | null;
      take_profit?: number | null;
      stop_loss?: number | null;
    }
  ) =>
    req<{ submitted: boolean }>(`/api/paper/${encodeURIComponent(id)}/order`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  paperSubmitAlgo: (id: string, spec: AlgoOrderSpecDto) =>
    req<{ submitted_algo: boolean }>(`/api/paper/${encodeURIComponent(id)}/algos`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(spec),
    }),
  paperCancelOrder: (id: string, orderId: string) =>
    req<{ cancelled: string }>(
      `/api/paper/${encodeURIComponent(id)}/cancel/${encodeURIComponent(orderId)}`,
      { method: "POST" }
    ),
  paperCancelAlgo: (id: string, parentId: string) =>
    req<{ cancelled_algo: string }>(
      `/api/paper/${encodeURIComponent(id)}/algos/${encodeURIComponent(parentId)}/cancel`,
      { method: "POST" }
    ),
  paperCancelAll: (id: string) =>
    req<{ cancelled: boolean }>(`/api/paper/${encodeURIComponent(id)}/cancel-all`, {
      method: "POST",
    }),
  paperKillSwitch: (id: string, active: boolean) =>
    req<{ kill_switch_active: boolean }>(`/api/paper/${encodeURIComponent(id)}/kill-switch`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ active }),
    }),
  paperUpdateRisk: (id: string, cfg: RiskConfig) =>
    req<RiskConfig>(`/api/paper/${encodeURIComponent(id)}/risk`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  exportAuditChain: (id: string) =>
    req<{
      session_id: string;
      chain_valid: boolean;
      entry_count: number;
      entries: {
        seq: number;
        session_id: string;
        ts_ns: number;
        event_kind: string;
        payload_json: string;
        prev_hash: string;
        entry_hash: string;
      }[];
    }>(`/api/paper/${encodeURIComponent(id)}/audit-export`),
  getSchedulePolicy: () =>
    req<{
      enabled: boolean;
      exchange_calendar: string;
      auto_reconcile_at_close: boolean;
      auto_start_minutes_before_open: number;
    }>("/api/settings/schedule"),
  putSchedulePolicy: (body: {
    enabled: boolean;
    exchange_calendar: string;
    auto_reconcile_at_close: boolean;
    auto_start_minutes_before_open: number;
  }) =>
    req<{
      enabled: boolean;
      exchange_calendar: string;
      auto_reconcile_at_close: boolean;
      auto_start_minutes_before_open: number;
    }>("/api/settings/schedule", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  fetchPrometheusMetrics: async (): Promise<string> => {
    const token = getLocalSessionToken() || (await ensureLocalSessionToken());
    const headers = new Headers();
    if (token) headers.set("X-QuantLab-Token", token);
    const res = await fetch("/api/metrics", { headers, credentials: "same-origin" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.text();
  },

  listObjectStore: () => req<ObjectStoreItem[]>("/api/object-store"),
  putObjectStore: (key: string, value: string) =>
    req<ObjectStoreItem>("/api/object-store", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ key, value }),
    }),
  deleteObjectStore: (key: string) =>
    req<{ deleted: string }>(`/api/object-store/${encodeURIComponent(key)}`, {
      method: "DELETE",
    }),
};
