import { useEffect, useMemo, useRef, useState } from "react";

import {
  api,
  fmtBytes,
  fmtProvenance,
  wsUrl,
  type AssetClass,
  type DataProvenance,
  type DatasetInfo,
  type DatasetSchemaKind,
  type DatasetSummary,
  type RecorderSessionSnapshot,
  type Resolution,
  type SymbolProperties,
} from "../api";
import { IconTrash } from "../components/Icons";
import { ModalDialog } from "../components/ModalDialog";
import { useToast } from "../components/Toast";
import { ContinuousStitcherModal } from "./catalog/ContinuousStitcherModal";
import {
  DatasetDetailPanel,
  isPartitionedDataset,
  schemaLabel,
} from "./catalog/DatasetDetailPanel";
import { LiveRecorderPanel, provenanceBadgeClass } from "./catalog/LiveRecorderPanel";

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

export function DataCatalogPage() {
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
  const [dlPartitioned, setDlPartitioned] = useState(false);
  const [dlCredProfile, setDlCredProfile] = useState("");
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

  // 4. Live Recorder & Modals
  const [recorders, setRecorders] = useState<RecorderSessionSnapshot[]>([]);
  const [recCredentials, setRecCredentials] = useState<
    { id: string; label: string; provider: string }[]
  >([]);
  const [stitchOpen, setStitchOpen] = useState(false);
  const [pendingDeleteName, setPendingDeleteName] = useState<string | null>(null);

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
              partitioned: dlPartitioned,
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

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Multi-Market Data Center (Hive Parquet Lake / L2 Recorder / Paginated Backfill)</h1>
          <div className="muted">
            Backed by Snappy Apache Parquet columnar storage, Hive year=YYYY/month=MM partitioned lakes &amp; SHA-256 content hashing — import OHLCV, Tick, L2 OrderBook, or Option Chains, stitch continuous futures, record live streams, or run paginated historical backfills
          </div>
        </div>
        <button type="button" className="btn-accent" onClick={() => setStitchOpen(true)}>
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
            <select value={upAsset} onChange={(e) => setUpAsset(e.target.value as AssetClass)}>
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
                <select value={ibkrBarSize} onChange={(e) => setIbkrBarSize(e.target.value)}>
                  <option value="1 min">1 min</option>
                  <option value="5 mins">5 mins</option>
                  <option value="15 mins">15 mins</option>
                  <option value="1 hour">1 hour</option>
                  <option value="1 day">1 day</option>
                </select>
              </div>
              <div className="form-row">
                <label>Page Window</label>
                <select value={ibkrDuration} onChange={(e) => setIbkrDuration(e.target.value)}>
                  <option value="1 D">1 Day</option>
                  <option value="5 D">5 Days</option>
                  <option value="1 M">1 Month</option>
                  <option value="6 M">6 Months</option>
                  <option value="1 Y">1 Year</option>
                </select>
              </div>
              <div className="form-row">
                <label>Show</label>
                <select value={ibkrWhat} onChange={(e) => setIbkrWhat(e.target.value)}>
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
                <select value={dlInterval} onChange={(e) => setDlInterval(e.target.value)}>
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
              <input type="date" value={dlEndDate} onChange={(e) => setDlEndDate(e.target.value)} />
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
            <span className="muted" style={{ fontSize: 10.5 }}>
              1-Click:
            </span>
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
              gap: 8,
              flexWrap: "wrap",
            }}
          >
            <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "center" }}>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 4 }}>
                <input
                  type="checkbox"
                  checked={dlAppend}
                  onChange={(e) => setDlAppend(e.target.checked)}
                />
                Incremental Append
              </label>
              <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 4 }}>
                <input
                  type="checkbox"
                  checked={dlIncludeActions}
                  onChange={(e) => setDlIncludeActions(e.target.checked)}
                />
                Auto-fetch Splits / Dividends / Funding Rates
              </label>
              <label
                style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 4 }}
                title="Store as Hive year=YYYY/month=MM partitioned Parquet directory for O(1) incremental appends and timestamp pruning"
              >
                <input
                  type="checkbox"
                  aria-label="Hive-Partitioned Lake"
                  checked={dlPartitioned}
                  onChange={(e) => setDlPartitioned(e.target.checked)}
                />
                Hive-Partitioned Lake
              </label>
            </div>
            <button
              className="btn-ok"
              disabled={dlLoading}
              onClick={() => void handleDownloadPublic()}
            >
              {dlLoading
                ? "Backfilling..."
                : dlAppend
                  ? "Backfill & Append"
                  : "Fetch & Store Parquet"}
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

      <LiveRecorderPanel
        recorders={recorders}
        setRecorders={setRecorders}
        recCredentials={recCredentials}
        onReloadCatalog={load}
        onSelectSummary={setSelected}
      />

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
                    <div className="mono" style={{ fontWeight: 600 }}>
                      {d.name}
                      {isPartitionedDataset(d) && (
                        <span className="badge badge-rhai" style={{ marginLeft: 6, fontSize: 9 }}>
                          LAKE
                        </span>
                      )}
                    </div>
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

        <DatasetDetailPanel
          selected={selected}
          symbolPresets={symbolPresets}
          onReloadCatalog={load}
          onSelectSummary={setSelected}
        />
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

      <ContinuousStitcherModal
        open={stitchOpen}
        onClose={() => setStitchOpen(false)}
        onReloadCatalog={load}
        onSelectSummary={setSelected}
      />
    </div>
  );
}
