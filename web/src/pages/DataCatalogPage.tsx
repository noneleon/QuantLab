import { useEffect, useMemo, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";

import {
  api,
  fmtBytes,
  fmtDateTime,
  fmtProvenance,
  fmtTimeShort,
  wsUrl,
  type AssetClass,
  type ContinuousAdjustmentMethod,
  type CorporateAction,
  type DataProvenance,
  type DatasetInfo,
  type DatasetSchemaKind,
  type DatasetSummary,
  type MarketFeedSource,
  type RecorderSessionSnapshot,
  type Resolution,
  type SymbolProperties,
} from "../api";
import { CandlestickTradesChart } from "../components/Charts";
import { FundamentalsPanel } from "../components/FundamentalsPanel";
import { IconTrash, IconZap } from "../components/Icons";
import { ModalDialog } from "../components/ModalDialog";
import { useToast } from "../components/Toast";

type PublicProvider =
  | "binance"
  | "binance_futures"
  | "bybit"
  | "okx"
  | "yahoo"
  | "coinbase"
  | "ibkr"
  | "bybit_options"
  | "okx_options"
  | "deribit_options"
  | "alpaca_options"
  | "polygon"
  | "databento";

const PUBLIC_PRESETS: {
  label: string;
  provider: PublicProvider;
  symbol: string;
  interval: string;
}[] = [
  { label: "BTCUSDT 1h", provider: "binance", symbol: "BTCUSDT", interval: "1h" },
  { label: "ETHUSDT 15m", provider: "binance", symbol: "ETHUSDT", interval: "15m" },
  { label: "SPY 1d", provider: "yahoo", symbol: "SPY", interval: "1d" },
  { label: "NVDA 1d", provider: "yahoo", symbol: "NVDA", interval: "1d" },
  { label: "ES=F 1h", provider: "yahoo", symbol: "ES=F", interval: "1h" },
  { label: "BTC-USD 1h", provider: "coinbase", symbol: "BTC-USD", interval: "1h" },
  { label: "BTC Options (Deribit)", provider: "deribit_options", symbol: "BTC", interval: "1d" },
];

interface BackfillProgressState {
  runId: string;
  processed: number;
  total: number;
  pct: number;
  pages: number;
}

function provenanceBadgeClass(p: DataProvenance): string {
  if (p === "real_historical") return "badge-ok";
  if (p === "live_recorded") return "badge-python";
  return "badge-warn";
}

function schemaLabel(d: DatasetInfo): string {
  if (d.schema_kind === "order_book_l2") return "L2 DEPTH";
  if (d.is_tick || d.schema_kind === "ticks") return "TICK";
  return d.resolution.toUpperCase();
}

export function DataCatalogPage() {
  const navigate = useNavigate();
  const { notify } = useToast();
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [selected, setSelected] = useState<DatasetSummary | null>(null);
  const [symbolPresets, setSymbolPresets] = useState<SymbolProperties[]>([]);

  // 1. Upload state
  const [file, setFile] = useState<File | null>(null);
  const [upName, setUpName] = useState("");
  const [upSymbol, setUpSymbol] = useState("SPY");
  const [upAsset, setUpAsset] = useState<AssetClass>("equity");
  const [upRes, setUpRes] = useState<Resolution>("minute");
  const [upProv, setUpProv] = useState<DataProvenance>("real_historical");
  const [upSchema, setUpSchema] = useState<DatasetSchemaKind>("bars");

  // 2. Paginated Historical Backfill state
  const [dlProvider, setDlProvider] = useState<PublicProvider>("binance");
  const [dlSymbol, setDlSymbol] = useState("BTCUSDT");
  const [dlInterval, setDlInterval] = useState("1h");
  const [dlLimit, setDlLimit] = useState(500);
  const [dlStartDate, setDlStartDate] = useState("");
  const [dlEndDate, setDlEndDate] = useState("");
  const [dlDatasetName, setDlDatasetName] = useState("");
  const [dlAppend, setDlAppend] = useState(false);
  const [dlIncludeActions, setDlIncludeActions] = useState(true);
  const [ibkrDuration, setIbkrDuration] = useState("5 D");
  const [ibkrBarSize, setIbkrBarSize] = useState("1 hour");
  const [ibkrWhat, setIbkrWhat] = useState("TRADES");
  const [dlLoading, setDlLoading] = useState(false);
  const [backfillProgress, setBackfillProgress] = useState<BackfillProgressState | null>(null);
  const activeBackfillRunIdRef = useRef<string | null>(null);

  // 3. Synthetic Generator state
  const [genMode, setGenMode] = useState<"bars" | "ticks" | "options">("ticks");
  const [genName, setGenName] = useState("synth-ethusdt-10ms");
  const [genSym, setGenSym] = useState("ETHUSDT");
  const [genCount, setGenCount] = useState(30000);
  const [genIntervalMs, setGenIntervalMs] = useState(10);
  const [genPrice, setGenPrice] = useState(3400);

  // 4. Live Market Data Recorder (`LiveRecorded`) state
  const [recorders, setRecorders] = useState<RecorderSessionSnapshot[]>([]);
  const [recFeed, setRecFeed] = useState<MarketFeedSource>("binance_hft_l2");
  const [recSymbol, setRecSymbol] = useState("BTCUSDT");
  const [recPrefix, setRecPrefix] = useState("");
  const [recRotateDaily, setRecRotateDaily] = useState(true);
  const [recCaptureL2, setRecCaptureL2] = useState(true);
  const [recCaptureOptions, setRecCaptureOptions] = useState(false);
  const [dlCredProfile, setDlCredProfile] = useState("");
  const [stitchOpen, setStitchOpen] = useState(false);
  const [stitchOutput, setStitchOutput] = useState("es-continuous");
  const [stitchSymbol, setStitchSymbol] = useState("ES");
  const [stitchAdj, setStitchAdj] = useState<ContinuousAdjustmentMethod>("panama_additive");
  const [stitchRollMode, setStitchRollMode] = useState<
    "calendar_days_before_expiry" | "volume_crossover" | "open_interest_crossover"
  >("calendar_days_before_expiry");
  const [stitchRollDays, setStitchRollDays] = useState(5);
  const [stitchContractsText, setStitchContractsText] = useState("");
  const [stitchBusy, setStitchBusy] = useState(false);
  const [recCredentials, setRecCredentials] = useState<
    { id: string; label: string; provider: string }[]
  >([]);
  const [recCredProfile, setRecCredProfile] = useState("");
  const [qSymbol, setQSymbol] = useState("");
  const [qMinVol, setQMinVol] = useState("");
  const [qMaxSpread, setQMaxSpread] = useState("");
  const [qBusy, setQBusy] = useState(false);
  const [qResult, setQResult] = useState<{
    scanned_rows: number;
    matched_rows: number;
    summary: {
      min_price: number | null;
      max_price: number | null;
      p50_price: number | null;
      p95_price: number | null;
      p95_spread_bps: number | null;
    };
    rows: Record<string, unknown>[];
  } | null>(null);
  const [recStarting, setRecStarting] = useState(false);
  const [recBusyId, setRecBusyId] = useState<string | null>(null);

  // Resample / Export / Delete / Contract Metadata editor
  const [resampleSecs, setResampleSecs] = useState<number>(300);
  const [resampling, setResampling] = useState(false);
  const [exportingCsv, setExportingCsv] = useState(false);
  const [exportingJsonl, setExportingJsonl] = useState(false);
  const [pendingDeleteName, setPendingDeleteName] = useState<string | null>(null);

  const [showContractsPanel, setShowContractsPanel] = useState(false);
  const [editMultiplier, setEditMultiplier] = useState<number>(1);
  const [editTickSize, setEditTickSize] = useState<number>(0.01);
  const [editLotSize, setEditLotSize] = useState<number>(1);
  const [editInitMargin, setEditInitMargin] = useState<number>(0.25);
  const [editMaintMargin, setEditMaintMargin] = useState<number>(0.2);
  const [editQuoteCcy, setEditQuoteCcy] = useState<string>("USD");
  const [editFxRate, setEditFxRate] = useState<number>(1);
  const [editCorpActions, setEditCorpActions] = useState<CorporateAction[]>([]);
  const [caType, setCaType] = useState<"split" | "dividend" | "funding_rate" | "futures_roll">("split");
  const [caDate, setCaDate] = useState<string>("");
  const [caValue, setCaValue] = useState<number>(2);
  const [caNextContract, setCaNextContract] = useState<string>("");
  const [savingMeta, setSavingMeta] = useState(false);

  const load = async () => {
    const [list, recList, credsRes] = await Promise.all([
      api.listDatasets(),
      api.listRecorders().catch(() => [] as RecorderSessionSnapshot[]),
      api.listCredentials().catch(() => ({ profiles: [] })),
    ]);
    setDatasets(list);
    setRecCredentials(credsRes.profiles);
    setRecorders(recList);
    if (!selected && list[0]) {
      setSelected(await api.getDatasetSummary(list[0].name));
    }
  };

  useEffect(() => {
    load().catch((e: Error) => notify(e.message, "err"));
    api
      .listSymbolPresets()
      .then(setSymbolPresets)
      .catch(() => {});
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Poll active recorders every 1.5s while any session is running
  const hasRunningRecorder = useMemo(() => recorders.some((r) => r.running), [recorders]);
  useEffect(() => {
    if (!hasRunningRecorder) return;
    const timer = window.setInterval(() => {
      api
        .listRecorders()
        .then(setRecorders)
        .catch(() => {});
    }, 1500);
    return () => window.clearInterval(timer);
  }, [hasRunningRecorder]);

  // Subscribe to `/ws/engine` while a historical backfill is in flight so paginated fetches stream progress
  useEffect(() => {
    if (!dlLoading || typeof WebSocket === "undefined") return;
    let sock: WebSocket | null = null;
    try {
      sock = new WebSocket(wsUrl("/ws/engine"));
      sock.onmessage = (ev) => {
        try {
          const msg = JSON.parse(String(ev.data)) as {
            type?: string;
            run_id?: string;
            processed?: number;
            total?: number;
            pct?: number;
            equity?: number;
          };
          if (!msg.run_id || msg.run_id !== activeBackfillRunIdRef.current) return;
          if (msg.type === "progress") {
            setBackfillProgress({
              runId: msg.run_id,
              processed: msg.processed ?? 0,
              total: msg.total ?? 1,
              pct: msg.pct ?? 0,
              pages: Math.max(1, Math.round(msg.equity ?? 1)),
            });
          }
        } catch {
          // ignore malformed telemetry frames
        }
      };
    } catch {
      sock = null;
    }
    return () => {
      sock?.close();
    };
  }, [dlLoading]);

  // Synchronize Contract Specs & Corporate Actions form whenever `selected` dataset changes
  useEffect(() => {
    if (!selected) return;
    const primarySym = (selected.info.symbols[0] ?? "DEFAULT").toUpperCase();
    const override = selected.info.symbol_properties?.[primarySym];
    const preset =
      override ??
      symbolPresets.find((p) => p.symbol === primarySym) ?? {
        symbol: primarySym,
        asset_class: selected.info.asset_class,
        quote_currency: "USD",
        fx_rate_to_base: 1,
        contract_multiplier: 1,
        tick_size: 0.01,
        lot_size: selected.info.asset_class === "crypto" ? 0.0001 : 1,
        min_order_qty: selected.info.asset_class === "crypto" ? 0.0001 : 1,
        min_notional: 1,
        initial_margin_rate: 0.25,
        maintenance_margin_rate: 0.2,
      };
    setEditMultiplier(preset.contract_multiplier);
    setEditTickSize(preset.tick_size);
    setEditLotSize(preset.lot_size);
    setEditInitMargin(preset.initial_margin_rate);
    setEditMaintMargin(preset.maintenance_margin_rate);
    setEditQuoteCcy(preset.quote_currency);
    setEditFxRate(preset.fx_rate_to_base);
    setEditCorpActions(selected.info.corporate_actions ?? []);
  }, [selected, symbolPresets]);

  const handleUpload = async () => {
    if (!file) return;
    try {
      const form = new FormData();
      form.append("file", file);
      form.append(
        "name",
        upName.trim() || file.name.replace(/\.(csv|parquet|pq|jsonl|ndjson)$/i, "")
      );
      form.append("symbol", upSymbol.trim().toUpperCase());
      form.append("asset_class", upAsset);
      form.append("resolution", upSchema === "bars" ? upRes : "tick");
      form.append("provenance", upProv);
      form.append("schema_kind", upSchema);
      form.append("is_tick", String(upSchema !== "bars"));
      const res = await api.uploadDataset(form);
      notify(
        `Imported & compressed to Snappy Parquet: ${res.dataset.name} (${res.dataset.row_count.toLocaleString()} rows)`,
        "ok"
      );
      setFile(null);
      setUpName("");
      await load();
      setSelected(await api.getDatasetSummary(res.dataset.name));
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleDownloadPublic = async (override?: {
    provider: PublicProvider;
    symbol: string;
    interval: string;
  }) => {
    const runId = `backfill-${Date.now()}`;
    activeBackfillRunIdRef.current = runId;
    setBackfillProgress(null);
    setDlLoading(true);
    try {
      const provider = override?.provider ?? dlProvider;
      const symbol = (override?.symbol ?? dlSymbol).trim().toUpperCase();
      const interval = override?.interval ?? dlInterval;
      if (override) {
        setDlProvider(provider);
        setDlSymbol(symbol);
        setDlInterval(interval);
      }
      const startTs = !override && dlStartDate.trim() ? dlStartDate.trim() : undefined;
      const endTs = !override && dlEndDate.trim() ? dlEndDate.trim() : undefined;
      const dsTarget = !override && dlDatasetName.trim() ? dlDatasetName.trim() : undefined;
      const appendFlag = !override ? dlAppend : false;

      const info =
        provider === "ibkr"
          ? await api.fetchIbkrDataset({
              symbol,
              duration_str: ibkrDuration,
              bar_size: ibkrBarSize,
              what_to_show: ibkrWhat,
              dataset_name: dsTarget,
              start_ts: startTs,
              end_ts: endTs,
              append_to_existing: appendFlag,
              run_id: runId,
            })
          : await api.fetchPublicDataset({
              provider,
              symbol,
              interval,
              limit: dlLimit,
              dataset_name: dsTarget,
              start_ts: startTs,
              end_ts: endTs,
              append_to_existing: appendFlag,
              include_actions: dlIncludeActions,
              credential_profile:
                (provider === "alpaca_options" ||
                  provider === "polygon" ||
                  provider === "databento") &&
                dlCredProfile
                  ? dlCredProfile
                  : undefined,
              run_id: runId,
            });
      notify(
        `${appendFlag ? "Incrementally merged" : "Fetched"} historical market data: ${info.name} (${info.row_count.toLocaleString()} total bars)`,
        "ok"
      );
      await load();
      setSelected(await api.getDatasetSummary(info.name));
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setDlLoading(false);
      activeBackfillRunIdRef.current = null;
      setBackfillProgress(null);
    }
  };

  const handleStitchFutures = async () => {
    const lines = stitchContractsText
      .split("\n")
      .map((l) => l.trim())
      .filter(Boolean);
    if (!stitchOutput.trim() || !stitchSymbol.trim() || lines.length < 2) {
      notify("Provide output name, continuous symbol, and at least 2 contract lines (SYMBOL,DATASET,YYYY-MM-DD).", "err");
      return;
    }
    const contracts = lines.map((line) => {
      const [sym = "", ds = "", expStr = ""] = line.split(",").map((p) => p.trim());
      const ms = Date.parse(expStr.includes("T") ? expStr : `${expStr}T21:00:00Z`);
      return {
        symbol: sym.toUpperCase(),
        dataset: ds,
        expiry_ts_ns: Number.isFinite(ms) ? Math.round(ms * 1_000_000) : 0,
      };
    });
    if (contracts.some((c) => !c.symbol || !c.dataset || c.expiry_ts_ns <= 0)) {
      notify("Each line must follow SYMBOL,DATASET,YYYY-MM-DD format.", "err");
      return;
    }
    setStitchBusy(true);
    try {
      const res = await api.stitchContinuousFutures({
        output_dataset: stitchOutput.trim(),
        continuous_symbol: stitchSymbol.trim().toUpperCase(),
        contracts,
        adjustment: stitchAdj,
        roll_rule:
          stitchRollMode === "calendar_days_before_expiry"
            ? { mode: "calendar_days_before_expiry", days: Math.max(0, stitchRollDays) }
            : { mode: stitchRollMode, consecutive_bars: 1 },
      });
      notify(
        `Built continuous futures '${res.dataset.name}' (${res.rolls.length} roll(s), ${res.dataset.row_count} bars)`,
        "ok"
      );
      setStitchOpen(false);
      await load();
      setSelected(await api.getDatasetSummary(res.dataset.name));
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setStitchBusy(false);
    }
  };

  const handleStartRecorder = async () => {
    setRecStarting(true);
    try {
      const snap = await api.startRecorder({
        symbol: recSymbol.trim().toUpperCase(),
        feed_source: recFeed,
        dataset_prefix: recPrefix.trim() || undefined,
        rotate_daily: recRotateDaily,
        capture_l2: recCaptureL2,
        capture_option_chain: recCaptureOptions,
        option_chain_interval_secs: 15,
        credential_profile:
          recFeed === "alpaca_ws" && recCredProfile ? recCredProfile : undefined,
      });
      setRecorders(await api.listRecorders());
      notify(
        `Started live feed recorder on ${snap.symbol} (${fmtProvenance(snap.provenance)} → ${snap.active_partition_dataset})`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setRecStarting(false);
    }
  };

  const handleStopRecorder = async (id: string, openInHftLab = false) => {
    setRecBusyId(id);
    try {
      const snap = await api.stopRecorder(id);
      await load();
      if (snap.events_recorded > 0) {
        try {
          setSelected(await api.getDatasetSummary(snap.active_partition_dataset));
        } catch {
          // dataset may not exist if 0 events were captured prior to stop
        }
      }
      notify(
        `Finalized Snappy Parquet recording '${snap.active_partition_dataset}' (${snap.events_recorded.toLocaleString()} events)`,
        "ok"
      );
      if (openInHftLab && snap.events_recorded > 0) {
        navigate(`/hft?dataset=${encodeURIComponent(snap.active_partition_dataset)}`);
      }
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setRecBusyId(null);
    }
  };

  const handleDeleteRecorderSession = async (id: string) => {
    try {
      await api.deleteRecorder(id);
      setRecorders(await api.listRecorders());
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleResample = async () => {
    if (!selected || resampling) return;
    setResampling(true);
    try {
      const info = await api.resampleDataset(selected.info.name, {
        period_secs: resampleSecs,
      });
      notify(
        `Rust BarConsolidator resampled ${info.name} (${info.row_count.toLocaleString()} bars)`,
        "ok"
      );
      await load();
      setSelected(await api.getDatasetSummary(info.name));
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setResampling(false);
    }
  };

  const handleExportCsv = async (name: string) => {
    if (exportingCsv) return;
    setExportingCsv(true);
    try {
      const filename = await api.downloadDatasetCsv(name);
      notify(`Exported dataset CSV (${filename})`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setExportingCsv(false);
    }
  };

  const handleExportJsonl = async (name: string) => {
    if (exportingJsonl) return;
    setExportingJsonl(true);
    try {
      const filename = await api.downloadDatasetJsonl(name);
      notify(`Exported L2 OrderBook JSONL (${filename})`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setExportingJsonl(false);
    }
  };

  const handleAddCorporateAction = () => {
    if (!selected) return;
    const sym = (selected.info.symbols[0] ?? "SPY").toUpperCase();
    const tsMs = caDate ? Date.parse(`${caDate}T00:00:00Z`) : NaN;
    const tsNs = Number.isFinite(tsMs)
      ? tsMs * 1_000_000
      : selected.info.start_ts_ns ?? Date.now() * 1_000_000;
    let action: CorporateAction;
    if (caType === "split") {
      action = { symbol: sym, ts_ns: tsNs, action_type: "split", ratio: caValue };
    } else if (caType === "dividend") {
      action = { symbol: sym, ts_ns: tsNs, action_type: "dividend", cash_per_share: caValue };
    } else if (caType === "funding_rate") {
      action = { symbol: sym, ts_ns: tsNs, action_type: "funding_rate", rate_bps: caValue };
    } else {
      action = {
        symbol: sym,
        ts_ns: tsNs,
        action_type: "futures_roll",
        price_offset: caValue,
        next_contract: caNextContract.trim().toUpperCase(),
      };
    }
    setEditCorpActions((prev) => [...prev, action].sort((a, b) => a.ts_ns - b.ts_ns));
  };

  const handleSaveContractMetadata = async () => {
    if (!selected || savingMeta) return;
    setSavingMeta(true);
    try {
      const primarySym = (selected.info.symbols[0] ?? "DEFAULT").toUpperCase();
      const props: SymbolProperties = {
        symbol: primarySym,
        asset_class: selected.info.asset_class,
        quote_currency: editQuoteCcy.trim().toUpperCase() || "USD",
        fx_rate_to_base: editFxRate > 0 ? editFxRate : 1,
        contract_multiplier: editMultiplier > 0 ? editMultiplier : 1,
        tick_size: editTickSize >= 0 ? editTickSize : 0.01,
        lot_size: editLotSize >= 0 ? editLotSize : 1,
        min_order_qty: editLotSize > 0 ? editLotSize : 1,
        min_notional: 1,
        initial_margin_rate: editInitMargin > 0 ? editInitMargin : 0.25,
        maintenance_margin_rate: editMaintMargin > 0 ? editMaintMargin : 0.2,
      };
      await api.updateDatasetMetadata(selected.info.name, {
        symbol_properties: {
          ...(selected.info.symbol_properties ?? {}),
          [primarySym]: props,
        },
        corporate_actions: editCorpActions,
      });
      await load();
      setSelected(await api.getDatasetSummary(selected.info.name));
      notify(
        `Saved SymbolProperties (${primarySym} ×${props.contract_multiplier}) & ${editCorpActions.length} corporate action(s)`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setSavingMeta(false);
    }
  };

  const handleGenerate = async () => {
    try {
      const info =
        genMode === "options"
          ? await api.generateSynthOptions({
              name: genName,
              spec: {
                underlying: (genSym.split(",")[0] ?? "").trim().toUpperCase() || "SPY",
                snapshots: Math.min(Math.max(1, genCount), 50),
                start_spot: genPrice,
                atm_iv: 0.22,
                skew_slope: -0.35,
                smile_curvature: 0.45,
                dtes: [14, 30, 60],
                strikes_each_side: 6,
                seed: Date.now() % 1_000_000,
              },
            })
          : genMode === "ticks"
            ? await api.generateSynthTicks({
                name: genName,
                description: `Synthetic ${genSym} ${genIntervalMs}ms high-frequency ticks`,
                asset_class: "crypto",
                spec: {
                  symbol: genSym.toUpperCase(),
                  count: genCount,
                  interval_ms: genIntervalMs,
                  start_price: genPrice,
                  spread_bps: 1.0,
                  seed: Date.now() % 1_000_000,
                },
              })
            : await api.generateSynthBars({
              name: genName,
              description: `Synthetic ${genSym} OHLCV bars`,
              asset_class: "equity",
              spec: {
                symbols: genSym
                  .split(",")
                  .map((s) => s.trim().toUpperCase())
                  .filter(Boolean),
                resolution: "minute",
                count_per_symbol: genCount,
                start_price: genPrice,
                annual_volatility: 0.22,
                annual_drift: 0.08,
                seed: Date.now() % 1_000_000,
              },
            });
      notify(
        `Generated synthetic dataset: ${info.name} (${info.row_count.toLocaleString()} rows, Synthetic Sim)`,
        "ok"
      );
      await load();
      setSelected(await api.getDatasetSummary(info.name));
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const confirmDeleteDataset = async (name: string) => {
    setPendingDeleteName(null);
    try {
      await api.deleteDataset(name);
      if (selected?.info.name === name) setSelected(null);
      await load();
      notify(`Deleted dataset ${name}`, "info");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const firstBook = selected?.preview_orderbooks?.[0] ?? null;

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Multi-Market Data Center (L2 Parquet / Live Recorder / Paginated Backfill)</h1>
          <div className="muted">
            Backed by Snappy Apache Parquet columnar storage &amp; SHA-256 content hashing — import OHLCV, Tick, L2 OrderBook, or Option Chains, stitch continuous futures, record live streams, or run paginated historical backfills
          </div>
        </div>
        <button
          type="button"
          className="btn-accent"
          onClick={() => setStitchOpen(true)}
        >
          Continuous Futures Stitcher
        </button>
      </div>

      <div className="auto-card-grid" style={{ marginBottom: 14 }}>
        {/* 1. Local CSV / Parquet / JSONL Upload */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <div className="card-title">1. Import CSV / Parquet / L2 JSONL</div>
          <div className="grid-2">
            <div className="form-row">
              <label>File (.csv / .parquet / .jsonl)</label>
              <input
                type="file"
                accept=".csv,.parquet,.pq,.jsonl,.ndjson"
                onChange={(e) => {
                  const picked = e.target.files?.[0] ?? null;
                  setFile(picked);
                  if (picked && /\.(jsonl|ndjson)$/i.test(picked.name)) {
                    setUpSchema("order_book_l2");
                  }
                }}
              />
            </div>
            <div className="form-row">
              <label>Dataset Name</label>
              <input
                value={upName}
                onChange={(e) => setUpName(e.target.value)}
                placeholder="my-btcusdt-l2"
              />
            </div>
          </div>
          <div className="grid-3">
            <div className="form-row">
              <label>Default Symbol</label>
              <input value={upSymbol} onChange={(e) => setUpSymbol(e.target.value)} />
            </div>
            <div className="form-row">
              <label>Schema</label>
              <select
                value={upSchema}
                onChange={(e) => setUpSchema(e.target.value as DatasetSchemaKind)}
              >
                <option value="bars">OHLCV Bars</option>
                <option value="ticks">L1 / Trade Ticks</option>
                <option value="order_book_l2">L2 OrderBook Depth</option>
              </select>
            </div>
            <div className="form-row">
              <label>Provenance</label>
              <select
                value={upProv}
                onChange={(e) => setUpProv(e.target.value as DataProvenance)}
              >
                <option value="real_historical">Real Historical</option>
                <option value="live_recorded">Live Recorded</option>
                <option value="synthetic">Synthetic Sim</option>
              </select>
            </div>
          </div>
          <div
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 6,
              marginTop: "auto",
            }}
          >
            {upSchema === "bars" ? (
              <select
                value={upRes}
                onChange={(e) => setUpRes(e.target.value as Resolution)}
                title="Bar Resolution"
              >
                <option value="minute">Minute</option>
                <option value="hour">Hour</option>
                <option value="daily">Daily</option>
              </select>
            ) : (
              <span className="badge badge-python">Sub-ms Arrow Parquet</span>
            )}
            <select
              value={upAsset}
              onChange={(e) => setUpAsset(e.target.value as AssetClass)}
            >
              <option value="equity">Equities</option>
              <option value="crypto">Crypto</option>
              <option value="futures">Futures</option>
              <option value="forex">Forex</option>
            </select>
            <button className="btn-primary" disabled={!file} onClick={() => void handleUpload()}>
              Import &amp; Validate
            </button>
          </div>
        </div>

        {/* 2. Keyless Global & IBKR Paginated Historical Downloader */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <div className="card-title">
            <span>2. Paginated Historical Backfill</span>
            <span className="badge badge-ok">Real Historical</span>
          </div>
          <div className="grid-2">
            <div className="form-row">
              <label>Historical Data Source</label>
              <select
                value={dlProvider}
                onChange={(e) => {
                  const p = e.target.value as PublicProvider;
                  setDlProvider(p);
                  if (p === "binance" || p === "binance_futures" || p === "bybit")
                    setDlSymbol("BTCUSDT");
                  else if (p === "okx") setDlSymbol("BTC-USDT-SWAP");
                  else if (p === "coinbase") setDlSymbol("BTC-USD");
                  else if (p === "ibkr") setDlSymbol("AAPL");
                  else if (
                    p === "bybit_options" ||
                    p === "okx_options" ||
                    p === "deribit_options"
                  ) {
                    setDlSymbol("BTC");
                  } else if (p === "alpaca_options") {
                    setDlSymbol("SPY");
                  } else {
                    setDlSymbol("SPY");
                    setDlInterval("1d");
                  }
                }}
              >
                <option value="binance">Binance Vision (Spot Crypto)</option>
                <option value="binance_futures">Binance USD-M Futures (Perp + Funding)</option>
                <option value="bybit">Bybit V5 Linear Perps (Klines + Funding)</option>
                <option value="okx">OKX V5 Swaps (Candles + Funding)</option>
                <option value="yahoo">Yahoo Finance (Equities + Div/Split)</option>
                <option value="coinbase">Coinbase Exchange (Spot Candles)</option>
                <option value="ibkr">IBKR TWS / Gateway (Socket Bars / Options)</option>
                <option value="bybit_options">Bybit V5 Option Chain (Snapshot)</option>
                <option value="okx_options">OKX V5 Option Chain (Snapshot)</option>
                <option value="deribit_options">Deribit Option Chain (Snapshot)</option>
                <option value="alpaca_options">Alpaca US Option Chain (Snapshot)</option>
                <option value="polygon">Polygon.io (US Equities / Crypto + Div/Split)</option>
                <option value="databento">Databento (Historical API / Local DBN)</option>
              </select>
            </div>
            {(dlProvider === "alpaca_options" ||
              dlProvider === "polygon" ||
              dlProvider === "databento") && (
              <div className="form-row">
                <label>Keyring Profile ({dlProvider})</label>
                <select
                  aria-label="Provider credential profile"
                  value={dlCredProfile}
                  onChange={(e) => setDlCredProfile(e.target.value)}
                >
                  <option value="">Env fallback</option>
                  {recCredentials
                    .filter((c) => {
                      const p = c.provider.toLowerCase();
                      if (dlProvider === "polygon") return p.includes("polygon");
                      if (dlProvider === "databento") return p.includes("databento");
                      return p.includes("alpaca");
                    })
                    .map((c) => (
                      <option key={c.id} value={c.id}>
                        {c.label} ({c.provider})
                      </option>
                    ))}
                </select>
              </div>
            )}
            <div className="form-row">
              <label>Symbol</label>
              <input
                value={dlSymbol}
                onChange={(e) => setDlSymbol(e.target.value)}
                placeholder={
                  dlProvider === "binance"
                    ? "BTCUSDT / ETHUSDT"
                    : dlProvider === "coinbase"
                      ? "BTC-USD / ETH-USD"
                      : "AAPL / SPY / ES=F"
                }
              />
            </div>
          </div>
          {dlProvider === "ibkr" ? (
            <div className="grid-3">
              <div className="form-row">
                <label>Bar Size</label>
                <select
                  value={ibkrBarSize}
                  onChange={(e) => setIbkrBarSize(e.target.value)}
                >
                  <option value="1 min">1 min</option>
                  <option value="5 mins">5 mins</option>
                  <option value="15 mins">15 mins</option>
                  <option value="1 hour">1 hour</option>
                  <option value="1 day">1 day</option>
                </select>
              </div>
              <div className="form-row">
                <label>Page Window</label>
                <select
                  value={ibkrDuration}
                  onChange={(e) => setIbkrDuration(e.target.value)}
                >
                  <option value="1 D">1 Day</option>
                  <option value="5 D">5 Days</option>
                  <option value="1 M">1 Month</option>
                  <option value="6 M">6 Months</option>
                  <option value="1 Y">1 Year</option>
                </select>
              </div>
              <div className="form-row">
                <label>Show</label>
                <select
                  value={ibkrWhat}
                  onChange={(e) => setIbkrWhat(e.target.value)}
                >
                  <option value="TRADES">TRADES</option>
                  <option value="MIDPOINT">MIDPOINT</option>
                  <option value="BID_ASK">BID_ASK</option>
                </select>
              </div>
            </div>
          ) : (
            <div className="grid-2">
              <div className="form-row">
                <label>Interval</label>
                <select
                  value={dlInterval}
                  onChange={(e) => setDlInterval(e.target.value)}
                >
                  <option value="1m">1m (1-Minute)</option>
                  <option value="5m">5m (5-Minute)</option>
                  <option value="15m">15m (15-Minute)</option>
                  <option value="1h">1h (1-Hour)</option>
                  <option value="1d">1d (Daily)</option>
                </select>
              </div>
              <div className="form-row">
                <label>Page / Max Bars</label>
                <input
                  type="number"
                  min={50}
                  max={1000}
                  value={dlLimit}
                  onChange={(e) => setDlLimit(Number(e.target.value))}
                />
              </div>
            </div>
          )}
          <div className="grid-3">
            <div className="form-row">
              <label>Start Date (Opt)</label>
              <input
                type="date"
                value={dlStartDate}
                onChange={(e) => setDlStartDate(e.target.value)}
              />
            </div>
            <div className="form-row">
              <label>End Date (Opt)</label>
              <input
                type="date"
                value={dlEndDate}
                onChange={(e) => setDlEndDate(e.target.value)}
              />
            </div>
            <div className="form-row">
              <label>Target Dataset (Opt)</label>
              <input
                value={dlDatasetName}
                onChange={(e) => setDlDatasetName(e.target.value)}
                placeholder="Auto name"
              />
            </div>
          </div>
          {backfillProgress && (
            <div>
              <div
                className="mono muted"
                style={{ display: "flex", justifyContent: "space-between", fontSize: 10.5 }}
              >
                <span>
                  Page {backfillProgress.pages} · {backfillProgress.processed.toLocaleString()} bars
                </span>
                <span>{backfillProgress.pct.toFixed(0)}%</span>
              </div>
              <div className="progress-track">
                <div
                  className="progress-fill"
                  style={{ width: `${Math.min(100, backfillProgress.pct)}%` }}
                />
              </div>
            </div>
          )}
          <div style={{ display: "flex", gap: 4, flexWrap: "wrap", alignItems: "center" }}>
            <span className="muted" style={{ fontSize: 10.5 }}>1-Click:</span>
            {PUBLIC_PRESETS.map((pr) => (
              <button
                key={pr.label}
                className="btn-sm"
                style={{ padding: "2px 6px", fontSize: 10 }}
                disabled={dlLoading}
                onClick={() => void handleDownloadPublic(pr)}
              >
                {pr.label}
              </button>
            ))}
          </div>
          <div
            style={{
              display: "flex",
              justifyContent: "space-between",
              alignItems: "center",
              marginTop: "auto",
            }}
          >
            <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "center" }}>
              <label
                style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 4 }}
                title="Deduplicate & merge newly fetched candles onto an existing dataset"
              >
                <input
                  type="checkbox"
                  checked={dlAppend}
                  onChange={(e) => setDlAppend(e.target.checked)}
                />
                Incremental Append
              </label>
              <label
                style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 4 }}
                title="Automatically parse and store Yahoo splits/dividends or 8h perpetual funding schedules"
              >
                <input
                  type="checkbox"
                  checked={dlIncludeActions}
                  onChange={(e) => setDlIncludeActions(e.target.checked)}
                />
                Auto-fetch Splits / Dividends / Funding Rates
              </label>
            </div>
            <button
              className="btn-ok"
              disabled={dlLoading}
              onClick={() => void handleDownloadPublic()}
            >
              {dlLoading ? "Backfilling..." : dlAppend ? "Backfill & Append" : "Fetch & Store Parquet"}
            </button>
          </div>
        </div>

        {/* 3. High-Freq Synthetic Generator */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <div className="card-title">
            <span>3. HFT Synthetic Benchmark Generator</span>
            <select
              value={genMode}
              onChange={(e) => setGenMode(e.target.value as "bars" | "ticks" | "options")}
            >
              <option value="ticks">Millisecond Ticks</option>
              <option value="bars">Multi-Asset Bars</option>
              <option value="options">Option Chain (SVI Smile)</option>
            </select>
          </div>
          <div className="grid-2">
            <div className="form-row">
              <label>Dataset Name</label>
              <input value={genName} onChange={(e) => setGenName(e.target.value)} />
            </div>
            <div className="form-row">
              <label>Symbol(s) (Comma-Separated)</label>
              <input value={genSym} onChange={(e) => setGenSym(e.target.value)} />
            </div>
          </div>
          <div className="grid-3">
            <div className="form-row">
              <label>Event Count</label>
              <input
                type="number"
                value={genCount}
                onChange={(e) => setGenCount(Number(e.target.value))}
              />
            </div>
            <div className="form-row">
              <label>{genMode === "ticks" ? "Interval (ms)" : "Vol Model"}</label>
              {genMode === "ticks" ? (
                <input
                  type="number"
                  min={1}
                  value={genIntervalMs}
                  onChange={(e) => setGenIntervalMs(Number(e.target.value))}
                />
              ) : (
                <input type="text" value="22% GBM" disabled />
              )}
            </div>
            <div className="form-row">
              <label>Start Price</label>
              <input
                type="number"
                value={genPrice}
                onChange={(e) => setGenPrice(Number(e.target.value))}
              />
            </div>
          </div>
          <div style={{ display: "flex", justifyContent: "flex-end", marginTop: "auto" }}>
            <button className="btn-accent" onClick={() => void handleGenerate()}>
              Generate Synthetic Dataset
            </button>
          </div>
        </div>
      </div>

      {/* 4. Background Live Market Data Recorder (`LiveRecorded` L1 / L2 Snappy Parquet) */}
      <div className="card" style={{ marginBottom: 14 }}>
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
            <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
              <span style={{ fontWeight: 700, fontSize: 13.5 }}>
                4. Background Live Market Data Recorder (L1 / L2 OrderBook → Snappy Parquet)
              </span>
              <span className="badge badge-python">Live Recorded</span>
            </div>
            <div className="muted" style={{ fontSize: 11.5 }}>
              Captures real-time Binance L2 (@depth5 + @aggTrade) or IBKR TWS streams into daily-rotated Snappy Parquet datasets with sequence-gap tracking
            </div>
          </div>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "flex-end" }}>
            <div className="form-row">
              <label>Live Feed Source</label>
              <select
                value={recFeed}
                onChange={(e) => {
                  const next = e.target.value as MarketFeedSource;
                  setRecFeed(next);
                  if (next === "ibkr_tws" && recSymbol === "BTCUSDT") setRecSymbol("AAPL");
                  if (next !== "ibkr_tws" && recSymbol === "AAPL") setRecSymbol("BTCUSDT");
                }}
              >
                <option value="binance_hft_l2">Binance HFT L2 (@depth5 + @aggTrade)</option>
                <option value="binance_ws">Binance L1 (@bookTicker)</option>
                <option value="bybit_ws">Bybit V5 Public WS (L2 + Ticker)</option>
                <option value="okx_ws">OKX V5 Public WS (books5 + Ticker)</option>
                <option value="alpaca_ws">Alpaca Markets WS (IEX Quotes + Trades)</option>
                <option value="ibkr_tws">IBKR TWS / Gateway (Socket Stream)</option>
                <option value="simulated_tick">Synthetic Sim Stream (Tagged Synthetic)</option>
              </select>
            </div>
            {recFeed === "alpaca_ws" && (
              <div className="form-row" style={{ width: 190 }}>
                <label>Credential Profile</label>
                <select
                  value={recCredProfile}
                  onChange={(e) => setRecCredProfile(e.target.value)}
                >
                  <option value="">Env fallback (APCA_API_KEY_ID)</option>
                  {recCredentials
                    .filter((c) => c.provider.toLowerCase().includes("alpaca"))
                    .map((c) => (
                      <option key={c.id} value={c.id}>
                        {c.label} ({c.provider})
                      </option>
                    ))}
                </select>
              </div>
            )}
            <div className="form-row" style={{ width: 120 }}>
              <label>Symbol</label>
              <input
                value={recSymbol}
                onChange={(e) => setRecSymbol(e.target.value)}
                placeholder="BTCUSDT"
              />
            </div>
            <div className="form-row" style={{ width: 150 }}>
              <label>Dataset Prefix (Opt)</label>
              <input
                value={recPrefix}
                onChange={(e) => setRecPrefix(e.target.value)}
                placeholder="live-l2-btcusdt"
              />
            </div>
            <label
              style={{
                fontSize: 11.5,
                display: "inline-flex",
                alignItems: "center",
                gap: 4,
                paddingBottom: 6,
              }}
              title="Rotate output Parquet partitions daily at 00:00 UTC ({prefix}-{YYYY-MM-DD})"
            >
              <input
                type="checkbox"
                checked={recRotateDaily}
                onChange={(e) => setRecRotateDaily(e.target.checked)}
              />
              Daily UTC Rotation
            </label>
            <label
              style={{
                fontSize: 11.5,
                display: "inline-flex",
                alignItems: "center",
                gap: 4,
                paddingBottom: 6,
              }}
              title="Record periodic OptionChain snapshots into Snappy Parquet partitions"
            >
              <input
                type="checkbox"
                checked={recCaptureOptions}
                onChange={(e) => setRecCaptureOptions(e.target.checked)}
              />
              OptionChain
            </label>
            {recFeed === "simulated_tick" && (
              <label
                style={{
                  fontSize: 11.5,
                  display: "inline-flex",
                  alignItems: "center",
                  gap: 4,
                  paddingBottom: 6,
                }}
              >
                <input
                  type="checkbox"
                  checked={recCaptureL2}
                  onChange={(e) => setRecCaptureL2(e.target.checked)}
                />
                5-Level L2
              </label>
            )}
            <button
              className="btn-primary"
              disabled={recStarting || !recSymbol.trim()}
              onClick={() => void handleStartRecorder()}
            >
              <IconZap size={12} /> {recStarting ? "Starting..." : "Start Recording"}
            </button>
          </div>
        </div>

        {recorders.length > 0 && (
          <div className="table-scroll">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Active Partition</th>
                  <th>Symbol / Feed</th>
                  <th>Schema</th>
                  <th>Provenance</th>
                  <th>Events / Rate</th>
                  <th>Parquet Size</th>
                  <th>Seq Integrity</th>
                  <th>Actions</th>
                </tr>
              </thead>
              <tbody>
                {recorders.map((r) => (
                  <tr key={r.id}>
                    <td className="mono" style={{ fontWeight: 600 }}>
                      {r.active_partition_dataset}
                      {r.running && (
                        <span
                          className="badge badge-ok"
                          style={{ marginLeft: 6, fontSize: 9.5 }}
                        >
                          ● REC
                        </span>
                      )}
                      {r.error && (
                        <div style={{ color: "var(--bad)", fontSize: 10.5 }}>{r.error}</div>
                      )}
                    </td>
                    <td className="mono">
                      {r.symbol}{" "}
                      <span className="muted" style={{ fontSize: 10.5 }}>
                        ({r.feed_source})
                      </span>
                    </td>
                    <td className="mono">
                      {r.schema_kind === "order_book_l2" ? "L2 DEPTH" : "TICK"}
                    </td>
                    <td>
                      <span className={`badge ${provenanceBadgeClass(r.provenance)}`}>
                        {fmtProvenance(r.provenance)}
                      </span>
                    </td>
                    <td className="mono">
                      {r.events_recorded.toLocaleString()}{" "}
                      <span className="muted">({r.events_per_sec.toFixed(1)} Hz)</span>
                    </td>
                    <td className="mono">{fmtBytes(r.bytes_on_disk)}</td>
                    <td className="mono">
                      {r.sequence_gaps === 0 ? (
                        <span className="num-pos">0 gaps</span>
                      ) : (
                        <span className="num-neg" title={`${r.missed_sequences} missed packets`}>
                          {r.sequence_gaps} gaps ({r.missed_sequences} missed)
                        </span>
                      )}
                    </td>
                    <td>
                      <div style={{ display: "flex", gap: 6, flexWrap: "wrap" }}>
                        {r.running ? (
                          <>
                            <button
                              className="btn-sm"
                              disabled={recBusyId === r.id}
                              onClick={() => void handleStopRecorder(r.id, false)}
                            >
                              Stop
                            </button>
                            <button
                              className="btn-sm btn-accent"
                              disabled={recBusyId === r.id}
                              onClick={() => void handleStopRecorder(r.id, true)}
                            >
                              Finalize &amp; Open in HFT Lab
                            </button>
                          </>
                        ) : (
                          <>
                            <button
                              className="btn-sm btn-accent"
                              disabled={r.events_recorded === 0}
                              onClick={() =>
                                navigate(
                                  `/hft?dataset=${encodeURIComponent(r.active_partition_dataset)}`
                                )
                              }
                            >
                              Open in HFT Lab
                            </button>
                            <button
                              className="btn-ghost btn-sm"
                              title="Remove stopped recorder session"
                              onClick={() => void handleDeleteRecorderSession(r.id)}
                            >
                              <IconTrash size={12} />
                            </button>
                          </>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      <div className="split-workspace-balanced">
        <div className="card table-scroll" style={{ padding: 0, overflowY: "auto", maxHeight: 590 }}>
          <table className="data-table">
            <thead>
              <tr>
                <th>Dataset</th>
                <th>Type</th>
                <th>Rows</th>
                <th>Provenance</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              {datasets.map((d) => (
                <tr
                  key={d.name}
                  style={{
                    cursor: "pointer",
                    background:
                      selected?.info.name === d.name ? "var(--accent-soft)" : undefined,
                  }}
                  onClick={() =>
                    api
                      .getDatasetSummary(d.name)
                      .then(setSelected)
                      .catch((e: Error) => notify(e.message, "err"))
                  }
                >
                  <td>
                    <div className="mono" style={{ fontWeight: 600 }}>{d.name}</div>
                    <div className="muted" style={{ fontSize: 11 }}>
                      {d.symbols.join(", ")}
                      {d.file_size_bytes ? ` · ${fmtBytes(d.file_size_bytes)}` : ""}
                    </div>
                  </td>
                  <td className="mono">{schemaLabel(d)}</td>
                  <td className="mono">{d.row_count.toLocaleString()}</td>
                  <td>
                    <span className={`badge ${provenanceBadgeClass(d.provenance)}`}>
                      {fmtProvenance(d.provenance)}
                    </span>
                  </td>
                  <td onClick={(e) => e.stopPropagation()}>
                    <button
                      className="btn-ghost btn-sm"
                      title={`Delete dataset ${d.name}`}
                      aria-label={`Delete dataset ${d.name}`}
                      onClick={() => setPendingDeleteName(d.name)}
                    >
                      <IconTrash size={12} />
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        <div className="card" style={{ minWidth: 0 }}>
          {!selected ? (
            <div className="muted" style={{ padding: 24, textAlign: "center" }}>
              Select a dataset on the left to preview OHLCV / Tick / L2 OrderBook samples, configure contract specs, or resample timeframes
            </div>
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              <div
                style={{
                  display: "flex",
                  justifyContent: "space-between",
                  alignItems: "center",
                  flexWrap: "wrap",
                  gap: 8,
                }}
              >
                <div>
                  <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                    <span style={{ fontWeight: 700, fontSize: 15 }}>{selected.info.name}</span>
                    <span className="badge badge-muted">{schemaLabel(selected.info)}</span>
                    <span className={`badge ${provenanceBadgeClass(selected.info.provenance)}`}>
                      {fmtProvenance(selected.info.provenance)}
                    </span>
                  </div>
                  <div className="muted mono" style={{ fontSize: 11 }}>
                    SHA-256: {selected.info.content_hash.slice(0, 16)} ·{" "}
                    {selected.info.row_count.toLocaleString()} rows
                    {selected.info.file_size_bytes
                      ? ` · ${fmtBytes(selected.info.file_size_bytes)}`
                      : ""}
                  </div>
                </div>

                {/* Native Rust Parquet Timeframe Resampler + Contract Specs + Exports */}
                <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                  <button
                    type="button"
                    className={`btn-sm ${showContractsPanel ? "btn-primary" : ""}`}
                    onClick={() => setShowContractsPanel((v) => !v)}
                  >
                    Contract Specs &amp; Actions
                    {(selected.info.corporate_actions?.length ?? 0) > 0
                      ? ` (${selected.info.corporate_actions?.length})`
                      : ""}
                  </button>
                  <select
                    value={resampleSecs}
                    onChange={(e) => setResampleSecs(Number(e.target.value))}
                    style={{ fontSize: 11.5 }}
                    title="Target timeframe for Rust BarConsolidator"
                  >
                    <option value={60}>Resample → 1m</option>
                    <option value={300}>Resample → 5m</option>
                    <option value={900}>Resample → 15m</option>
                    <option value={3600}>Resample → 1h</option>
                    <option value={14400}>Resample → 4h</option>
                    <option value={86400}>Resample → 1d</option>
                  </select>
                  <button
                    className="btn-sm btn-accent"
                    onClick={() => void handleResample()}
                    disabled={resampling}
                  >
                    {resampling ? "Resampling..." : "Build Parquet"}
                  </button>
                  <button
                    type="button"
                    className="btn-sm"
                    disabled={exportingCsv}
                    onClick={() => void handleExportCsv(selected.info.name)}
                  >
                    {exportingCsv ? "Exporting..." : "Export CSV"}
                  </button>
                  {selected.info.schema_kind === "order_book_l2" && (
                    <button
                      type="button"
                      className="btn-sm"
                      disabled={exportingJsonl}
                      onClick={() => void handleExportJsonl(selected.info.name)}
                    >
                      {exportingJsonl ? "Exporting..." : "Export JSONL"}
                    </button>
                  )}
                </div>
              </div>

              {selected.info.warnings.length > 0 && (
                <div
                  style={{
                    padding: "6px 10px",
                    borderRadius: 6,
                    border: "1px solid var(--border-strong)",
                    background: "var(--bg-elevated)",
                    fontSize: 11,
                  }}
                >
                  <strong>Dataset Integrity Notes ({selected.info.warnings.length}):</strong>{" "}
                  <span className="mono muted">{selected.info.warnings.slice(0, 3).join(" · ")}</span>
                </div>
              )}

              {/* Multi-Asset SymbolProperties & Corporate Actions Editor (#15) */}
              {showContractsPanel && (
                <div
                  style={{
                    padding: 10,
                    borderRadius: 8,
                    border: "1px solid var(--border-strong)",
                    background: "var(--bg-elevated)",
                    display: "flex",
                    flexDirection: "column",
                    gap: 8,
                  }}
                >
                  <div
                    style={{
                      display: "flex",
                      justifyContent: "space-between",
                      alignItems: "center",
                    }}
                  >
                    <strong style={{ fontSize: 12 }}>
                      SymbolProperties ({selected.info.symbols[0] ?? "DEFAULT"}) &amp; Corporate Actions
                    </strong>
                    <button
                      className="btn-sm btn-primary"
                      disabled={savingMeta}
                      onClick={() => void handleSaveContractMetadata()}
                    >
                      {savingMeta ? "Saving..." : "Save Metadata"}
                    </button>
                  </div>
                  <div
                    style={{
                      display: "grid",
                      gridTemplateColumns: "repeat(auto-fit, minmax(105px, 1fr))",
                      gap: 6,
                    }}
                  >
                    <div className="form-row">
                      <label>Multiplier</label>
                      <input
                        type="number"
                        step="any"
                        min={0.0001}
                        value={editMultiplier}
                        onChange={(e) => setEditMultiplier(Number(e.target.value))}
                      />
                    </div>
                    <div className="form-row">
                      <label>Tick Size</label>
                      <input
                        type="number"
                        step="any"
                        min={0}
                        value={editTickSize}
                        onChange={(e) => setEditTickSize(Number(e.target.value))}
                      />
                    </div>
                    <div className="form-row">
                      <label>Lot Size</label>
                      <input
                        type="number"
                        step="any"
                        min={0}
                        value={editLotSize}
                        onChange={(e) => setEditLotSize(Number(e.target.value))}
                      />
                    </div>
                    <div className="form-row">
                      <label>Init Margin</label>
                      <input
                        type="number"
                        step="0.01"
                        min={0.001}
                        max={1}
                        value={editInitMargin}
                        onChange={(e) => setEditInitMargin(Number(e.target.value))}
                      />
                    </div>
                    <div className="form-row">
                      <label>Maint Margin</label>
                      <input
                        type="number"
                        step="0.01"
                        min={0.001}
                        max={1}
                        value={editMaintMargin}
                        onChange={(e) => setEditMaintMargin(Number(e.target.value))}
                      />
                    </div>
                    <div className="form-row">
                      <label>Quote Ccy</label>
                      <input
                        value={editQuoteCcy}
                        onChange={(e) => setEditQuoteCcy(e.target.value.toUpperCase())}
                      />
                    </div>
                    <div className="form-row">
                      <label>FX → Base</label>
                      <input
                        type="number"
                        step="any"
                        min={0.000001}
                        value={editFxRate}
                        onChange={(e) => setEditFxRate(Number(e.target.value))}
                      />
                    </div>
                  </div>

                  <div style={{ display: "flex", gap: 6, flexWrap: "wrap", alignItems: "flex-end" }}>
                    <div className="form-row">
                      <label>Corporate Action</label>
                      <select
                        value={caType}
                        onChange={(e) =>
                          setCaType(
                            e.target.value as
                              | "split"
                              | "dividend"
                              | "funding_rate"
                              | "futures_roll"
                          )
                        }
                      >
                        <option value="split">Stock / Token Split (Ratio)</option>
                        <option value="dividend">Cash Dividend ($/Share)</option>
                        <option value="funding_rate">Perp Funding Rate (bps)</option>
                        <option value="futures_roll">Futures Roll (Basis Offset)</option>
                      </select>
                    </div>
                    <div className="form-row">
                      <label>Effective Date (UTC)</label>
                      <input
                        type="date"
                        value={caDate}
                        onChange={(e) => setCaDate(e.target.value)}
                      />
                    </div>
                    <div className="form-row" style={{ width: 110 }}>
                      <label>
                        {caType === "split"
                          ? "Ratio (e.g. 4)"
                          : caType === "dividend"
                            ? "Cash / Share"
                            : caType === "funding_rate"
                              ? "Rate (bps)"
                              : "Price Offset"}
                      </label>
                      <input
                        type="number"
                        step="any"
                        value={caValue}
                        onChange={(e) => setCaValue(Number(e.target.value))}
                      />
                    </div>
                    {caType === "futures_roll" && (
                      <div className="form-row" style={{ width: 105 }}>
                        <label>Next Contract</label>
                        <input
                          value={caNextContract}
                          onChange={(e) => setCaNextContract(e.target.value)}
                          placeholder="ESM26"
                        />
                      </div>
                    )}
                    <button type="button" className="btn-sm btn-accent" onClick={handleAddCorporateAction}>
                      + Add Event
                    </button>
                  </div>

                  {editCorpActions.length > 0 && (
                    <div style={{ display: "flex", gap: 6, flexWrap: "wrap" }}>
                      {editCorpActions.map((ca, idx) => (
                        <span key={idx} className="badge badge-muted mono">
                          {ca.symbol} · {fmtDateTime(ca.ts_ns).slice(0, 10)} · {ca.action_type}
                          {ca.action_type === "split"
                            ? ` ${ca.ratio}x`
                            : ca.action_type === "dividend"
                              ? ` $${ca.cash_per_share}`
                              : ca.action_type === "funding_rate"
                                ? ` ${ca.rate_bps}bp`
                                : ` ${ca.price_offset >= 0 ? "+" : ""}${ca.price_offset}`}
                          <button
                            type="button"
                            className="btn-ghost"
                            style={{ padding: "0 3px", marginLeft: 4 }}
                            onClick={() =>
                              setEditCorpActions((prev) => prev.filter((_, i) => i !== idx))
                            }
                          >
                            ×
                          </button>
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              )}

              <FundamentalsPanel datasetName={selected.info.name} />

              <div
                className="card"
                data-testid="parquet-query-panel"
                style={{ marginTop: 12 }}
              >
                <div className="card-title">
                  <span>Bounded Streaming Parquet Query</span>
                  <button
                    type="button"
                    className="btn-sm btn-primary"
                    disabled={qBusy}
                    onClick={async () => {
                      setQBusy(true);
                      try {
                        const res = await api.queryDataset(selected.info.name, {
                          symbol: qSymbol.trim() || undefined,
                          min_volume: qMinVol.trim() ? Number(qMinVol) : undefined,
                          max_spread_bps: qMaxSpread.trim() ? Number(qMaxSpread) : undefined,
                          limit: 100,
                        });
                        setQResult(res);
                      } catch (e) {
                        notify((e as Error).message, "err");
                      } finally {
                        setQBusy(false);
                      }
                    }}
                  >
                    {qBusy ? "Scanning..." : "Run Query"}
                  </button>
                </div>
                <div className="grid-3" style={{ gap: 8 }}>
                  <input
                    aria-label="Query symbol filter"
                    placeholder="Symbol (optional)"
                    value={qSymbol}
                    onChange={(e) => setQSymbol(e.target.value)}
                  />
                  <input
                    aria-label="Query min volume"
                    type="number"
                    placeholder="Min volume"
                    value={qMinVol}
                    onChange={(e) => setQMinVol(e.target.value)}
                  />
                  <input
                    aria-label="Query max spread bps"
                    type="number"
                    placeholder="Max spread (bps)"
                    value={qMaxSpread}
                    onChange={(e) => setQMaxSpread(e.target.value)}
                  />
                </div>
                {qResult && (
                  <div style={{ marginTop: 8, fontSize: 11.5 }} className="mono">
                    Matched {qResult.matched_rows.toLocaleString()} /{" "}
                    {qResult.scanned_rows.toLocaleString()} rows · Px P50{" "}
                    {qResult.summary.p50_price?.toFixed(2) ?? "—"} · P95{" "}
                    {qResult.summary.p95_price?.toFixed(2) ?? "—"} · Spread P95{" "}
                    {qResult.summary.p95_spread_bps?.toFixed(2) ?? "—"} bps
                  </div>
                )}
              </div>

              {/* L2 OrderBook Depth Ladder Preview (#14) */}
              {firstBook && (
                <div
                  style={{
                    padding: 10,
                    borderRadius: 8,
                    border: "1px solid var(--border)",
                    background: "var(--bg-elevated)",
                  }}
                >
                  <div
                    style={{
                      display: "flex",
                      justifyContent: "space-between",
                      fontSize: 11.5,
                      marginBottom: 6,
                    }}
                  >
                    <strong>
                      L2 OrderBook Depth Ladder ({firstBook.symbol} ·{" "}
                      {Math.max(firstBook.bids.length, firstBook.asks.length)} levels)
                    </strong>
                    <span className="mono muted">
                      {fmtTimeShort(firstBook.ts_ns)}
                      {firstBook.seq_id != null ? ` · seq #${firstBook.seq_id}` : ""}
                    </span>
                  </div>
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Lvl</th>
                        <th>Bid Size</th>
                        <th>Bid Price</th>
                        <th>Ask Price</th>
                        <th>Ask Size</th>
                        <th>Spread (bps)</th>
                      </tr>
                    </thead>
                    <tbody>
                      {Array.from({
                        length: Math.min(
                          10,
                          Math.max(firstBook.bids.length, firstBook.asks.length)
                        ),
                      }).map((_, lvl) => {
                        const b = firstBook.bids[lvl];
                        const a = firstBook.asks[lvl];
                        const mid = b && a ? (b.price + a.price) * 0.5 : 0;
                        const spBps =
                          b && a && mid > 0 ? ((a.price - b.price) / mid) * 10_000 : null;
                        return (
                          <tr key={lvl}>
                            <td className="mono muted">L{lvl + 1}</td>
                            <td className="mono">{b ? b.size.toFixed(4) : "—"}</td>
                            <td className="mono num-pos">{b ? b.price.toFixed(2) : "—"}</td>
                            <td className="mono num-neg">{a ? a.price.toFixed(2) : "—"}</td>
                            <td className="mono">{a ? a.size.toFixed(4) : "—"}</td>
                            <td className="mono muted">
                              {spBps !== null ? spBps.toFixed(2) : "—"}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}

              {selected.preview_bars.length > 0 && (
                <CandlestickTradesChart
                  bars={selected.preview_bars}
                  fills={[]}
                  height={230}
                />
              )}

              <div style={{ maxHeight: 240, overflow: "auto" }}>
                {selected.info.is_tick ? (
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Time</th>
                        <th>Symbol</th>
                        <th>Mid / Trade</th>
                        <th>Best Bid</th>
                        <th>Best Ask</th>
                        <th>Size</th>
                      </tr>
                    </thead>
                    <tbody>
                      {selected.preview_ticks.slice(0, 40).map((t, i) => (
                        <tr key={i}>
                          <td className="mono muted">{fmtTimeShort(t.ts_ns)}</td>
                          <td className="mono">{t.symbol}</td>
                          <td className="mono">{t.price.toFixed(2)}</td>
                          <td className="num-pos">{t.bid.toFixed(2)}</td>
                          <td className="num-neg">{t.ask.toFixed(2)}</td>
                          <td className="mono">{t.size.toFixed(3)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                ) : (
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Time</th>
                        <th>Symbol</th>
                        <th>Open</th>
                        <th>High</th>
                        <th>Low</th>
                        <th>Close</th>
                        <th>Volume</th>
                      </tr>
                    </thead>
                    <tbody>
                      {selected.preview_bars.slice(0, 40).map((b, i) => (
                        <tr key={i}>
                          <td className="mono muted">{fmtTimeShort(b.ts_ns)}</td>
                          <td className="mono">{b.symbol}</td>
                          <td className="mono">{b.open.toFixed(2)}</td>
                          <td className="mono">{b.high.toFixed(2)}</td>
                          <td className="mono">{b.low.toFixed(2)}</td>
                          <td className="mono">{b.close.toFixed(2)}</td>
                          <td className="mono">{Math.round(b.volume).toLocaleString()}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
              </div>
            </div>
          )}
        </div>
      </div>

      <ModalDialog
        open={pendingDeleteName !== null}
        title="Delete dataset?"
        description={
          pendingDeleteName
            ? `Permanently delete dataset "${pendingDeleteName}" from the Snappy Parquet catalog?`
            : undefined
        }
        confirmLabel="Delete Dataset"
        danger
        onConfirm={() => {
          if (pendingDeleteName) void confirmDeleteDataset(pendingDeleteName);
        }}
        onCancel={() => setPendingDeleteName(null)}
      />

      {stitchOpen && (
        <div
          className="modal-backdrop"
          role="dialog"
          aria-modal="true"
          aria-label="Continuous Futures Stitcher"
          onClick={() => !stitchBusy && setStitchOpen(false)}
        >
          <div
            className="card modal-card"
            style={{ width: 520, maxWidth: "95vw", display: "flex", flexDirection: "column", gap: 10 }}
            onClick={(e) => e.stopPropagation()}
          >
            <div className="card-title">
              <span>Continuous Futures Stitcher</span>
              <button type="button" className="btn-sm btn-ghost" onClick={() => setStitchOpen(false)}>
                Close
              </button>
            </div>
            <div className="grid-2">
              <div className="form-row">
                <label>Output Dataset</label>
                <input value={stitchOutput} onChange={(e) => setStitchOutput(e.target.value)} />
              </div>
              <div className="form-row">
                <label>Continuous Symbol</label>
                <input value={stitchSymbol} onChange={(e) => setStitchSymbol(e.target.value)} />
              </div>
            </div>
            <div className="grid-3">
              <div className="form-row">
                <label>Roll Rule</label>
                <select
                  aria-label="Roll rule"
                  value={stitchRollMode}
                  onChange={(e) =>
                    setStitchRollMode(
                      e.target.value as
                        | "calendar_days_before_expiry"
                        | "volume_crossover"
                        | "open_interest_crossover"
                    )
                  }
                >
                  <option value="calendar_days_before_expiry">Calendar Days Before Expiry</option>
                  <option value="volume_crossover">Volume Crossover</option>
                  <option value="open_interest_crossover">Open Interest Crossover</option>
                </select>
              </div>
              <div className="form-row">
                <label>Lead Days</label>
                <input
                  type="number"
                  min={0}
                  max={60}
                  disabled={stitchRollMode !== "calendar_days_before_expiry"}
                  value={stitchRollDays}
                  onChange={(e) => setStitchRollDays(Number(e.target.value))}
                />
              </div>
              <div className="form-row">
                <label>Adjustment</label>
                <select
                  aria-label="Adjustment method"
                  value={stitchAdj}
                  onChange={(e) => setStitchAdj(e.target.value as ContinuousAdjustmentMethod)}
                >
                  <option value="panama_additive">Panama Additive</option>
                  <option value="ratio_multiplicative">Ratio Multiplicative</option>
                  <option value="unadjusted">Unadjusted (+ Roll Events)</option>
                </select>
              </div>
            </div>
            <div className="form-row">
              <label>Contracts (one per line: SYMBOL,DATASET,YYYY-MM-DD)</label>
              <textarea
                rows={4}
                className="mono"
                style={{ fontSize: 11 }}
                placeholder={"ESH26,es-h26,2026-03-20\nESM26,es-m26,2026-06-19"}
                value={stitchContractsText}
                onChange={(e) => setStitchContractsText(e.target.value)}
              />
            </div>
            <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
              <button type="button" className="btn-ghost" onClick={() => setStitchOpen(false)}>
                Cancel
              </button>
              <button
                type="button"
                className="btn-ok"
                disabled={stitchBusy}
                onClick={() => void handleStitchFutures()}
              >
                {stitchBusy ? "Stitching..." : "Build Continuous Dataset"}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
