import { useEffect, useState } from "react";

import {
  api,
  fmtProvenance,
  fmtTimeShort,
  type AssetClass,
  type DataProvenance,
  type DatasetInfo,
  type DatasetSummary,
  type Resolution,
} from "../api";
import { CandlestickTradesChart } from "../components/Charts";
import { IconTrash } from "../components/Icons";
import { ModalDialog } from "../components/ModalDialog";
import { useToast } from "../components/Toast";

type PublicProvider = "binance" | "yahoo" | "coinbase" | "ibkr";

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
  { label: "QQQ 1h", provider: "yahoo", symbol: "QQQ", interval: "1h" },
  { label: "BTC-USD 1h", provider: "coinbase", symbol: "BTC-USD", interval: "1h" },
];

export function DataCatalogPage() {
  const { notify } = useToast();
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [selected, setSelected] = useState<DatasetSummary | null>(null);

  const [file, setFile] = useState<File | null>(null);
  const [upName, setUpName] = useState("");
  const [upSymbol, setUpSymbol] = useState("SPY");
  const [upAsset, setUpAsset] = useState<AssetClass>("equity");
  const [upRes, setUpRes] = useState<Resolution>("minute");
  const [upProv, setUpProv] = useState<DataProvenance>("real_historical");
  const [upTick, setUpTick] = useState(false);

  const [dlProvider, setDlProvider] = useState<PublicProvider>("binance");
  const [dlSymbol, setDlSymbol] = useState("BTCUSDT");
  const [dlInterval, setDlInterval] = useState("1h");
  const [dlLimit, setDlLimit] = useState(500);
  const [ibkrDuration, setIbkrDuration] = useState("5 D");
  const [ibkrBarSize, setIbkrBarSize] = useState("1 hour");
  const [ibkrWhat, setIbkrWhat] = useState("TRADES");
  const [dlLoading, setDlLoading] = useState(false);

  const [genMode, setGenMode] = useState<"bars" | "ticks">("ticks");
  const [genName, setGenName] = useState("synth-ethusdt-10ms");
  const [genSym, setGenSym] = useState("ETHUSDT");
  const [genCount, setGenCount] = useState(30000);
  const [genIntervalMs, setGenIntervalMs] = useState(10);
  const [genPrice, setGenPrice] = useState(3400);

  const [resampleSecs, setResampleSecs] = useState<number>(300);
  const [resampling, setResampling] = useState(false);
  const [exportingCsv, setExportingCsv] = useState(false);
  const [pendingDeleteName, setPendingDeleteName] = useState<string | null>(null);

  const load = async () => {
    const list = await api.listDatasets();
    setDatasets(list);
    if (!selected && list[0]) {
      setSelected(await api.getDatasetSummary(list[0].name));
    }
  };

  useEffect(() => {
    load().catch((e: Error) => notify(e.message, "err"));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const handleUpload = async () => {
    if (!file) return;
    try {
      const form = new FormData();
      form.append("file", file);
      form.append("name", upName.trim() || file.name.replace(/\.(csv|parquet|pq)$/i, ""));
      form.append("symbol", upSymbol.trim().toUpperCase());
      form.append("asset_class", upAsset);
      form.append("resolution", upRes);
      form.append("provenance", upProv);
      form.append("is_tick", String(upTick));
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
      const info =
        provider === "ibkr"
          ? await api.fetchIbkrDataset({
              symbol,
              duration_str: ibkrDuration,
              bar_size: ibkrBarSize,
              what_to_show: ibkrWhat,
            })
          : await api.fetchPublicDataset({
              provider,
              symbol,
              interval,
              limit: dlLimit,
            });
      notify(
        `Fetched historical market data: ${info.name} (${info.row_count.toLocaleString()} bars)`,
        "ok"
      );
      await load();
      setSelected(await api.getDatasetSummary(info.name));
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setDlLoading(false);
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

  const handleGenerate = async () => {
    try {
      const info =
        genMode === "ticks"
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
          <h1>Multi-Market Data Center (CSV / Parquet / Keyless Fetch / Resampler)</h1>
          <div className="muted">
            Backed by Snappy Apache Parquet columnar storage &amp; SHA-256 content hashing — import local files, fetch global keyless historical bars, resample timeframes in Rust, or generate HFT ticks
          </div>
        </div>
      </div>

      <div className="auto-card-grid" style={{ marginBottom: 14 }}>
        {/* 1. Local CSV / Parquet Upload */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <div className="card-title">1. Import Local CSV / Parquet</div>
          <div className="grid-2">
            <div className="form-row">
              <label>File (.csv / .parquet)</label>
              <input
                type="file"
                accept=".csv,.parquet,.pq"
                onChange={(e) => setFile(e.target.files?.[0] ?? null)}
              />
            </div>
            <div className="form-row">
              <label>Dataset Name</label>
              <input
                value={upName}
                onChange={(e) => setUpName(e.target.value)}
                placeholder="my-spy-1m"
              />
            </div>
          </div>
          <div className="grid-3">
            <div className="form-row">
              <label>Default Symbol</label>
              <input value={upSymbol} onChange={(e) => setUpSymbol(e.target.value)} />
            </div>
            <div className="form-row">
              <label>Resolution</label>
              <select
                value={upRes}
                onChange={(e) => setUpRes(e.target.value as Resolution)}
              >
                <option value="tick">Tick</option>
                <option value="minute">Minute</option>
                <option value="hour">Hour</option>
                <option value="daily">Daily</option>
              </select>
            </div>
            <div className="form-row">
              <label>Provenance</label>
              <select
                value={upProv}
                onChange={(e) => setUpProv(e.target.value as DataProvenance)}
              >
                <option value="real_historical">Real Historical</option>
                <option value="synthetic">Synthetic Sim</option>
              </select>
            </div>
          </div>
          <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", marginTop: "auto" }}>
            <label style={{ fontSize: 11.5 }}>
              <input
                type="checkbox"
                checked={upTick}
                onChange={(e) => setUpTick(e.target.checked)}
                style={{ marginRight: 5 }}
              />
              Tick Schema
            </label>
            <select
              value={upAsset}
              onChange={(e) => setUpAsset(e.target.value as AssetClass)}
            >
              <option value="equity">Equities</option>
              <option value="crypto">Crypto</option>
              <option value="futures">Futures</option>
            </select>
            <button className="btn-primary" disabled={!file} onClick={() => void handleUpload()}>
              Import &amp; Validate
            </button>
          </div>
        </div>

        {/* 2. Keyless Global & IBKR Historical Downloader */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <div className="card-title">
            <span>2. Public &amp; IBKR Historical Market Data</span>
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
                  if (p === "binance") setDlSymbol("BTCUSDT");
                  else if (p === "coinbase") setDlSymbol("BTC-USD");
                  else if (p === "ibkr") setDlSymbol("AAPL");
                  else {
                    setDlSymbol("SPY");
                    setDlInterval("1d");
                  }
                }}
              >
                <option value="binance">Binance Vision (Global Crypto)</option>
                <option value="yahoo">Yahoo Finance (US Equities &amp; ETFs)</option>
                <option value="coinbase">Coinbase Exchange (Spot Candles)</option>
                <option value="ibkr">IBKR TWS / Gateway (Socket Bars)</option>
              </select>
            </div>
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
                      : "AAPL / SPY / EURUSD"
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
                <label>Duration</label>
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
                <label>Max Bars</label>
                <input
                  type="number"
                  min={50}
                  max={2000}
                  value={dlLimit}
                  onChange={(e) => setDlLimit(Number(e.target.value))}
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
          <div style={{ display: "flex", justifyContent: "flex-end", marginTop: "auto" }}>
            <button
              className="btn-ok"
              disabled={dlLoading}
              onClick={() => void handleDownloadPublic()}
            >
              {dlLoading ? "Fetching..." : "Fetch & Store Parquet"}
            </button>
          </div>
        </div>

        {/* 3. High-Freq Synthetic Generator */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <div className="card-title">
            <span>3. HFT Synthetic Benchmark Generator</span>
            <select
              value={genMode}
              onChange={(e) => setGenMode(e.target.value as "bars" | "ticks")}
            >
              <option value="ticks">Millisecond Ticks</option>
              <option value="bars">Multi-Asset Bars</option>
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

      <div className="split-workspace-balanced">
        <div className="card table-scroll" style={{ padding: 0, overflowY: "auto", maxHeight: 560 }}>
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
                    <div className="muted" style={{ fontSize: 11 }}>{d.symbols.join(", ")}</div>
                  </td>
                  <td className="mono">
                    {d.is_tick ? "TICK" : d.resolution.toUpperCase()}
                  </td>
                  <td className="mono">{d.row_count.toLocaleString()}</td>
                  <td>
                    <span
                      className={`badge ${
                        d.provenance === "real_historical" ? "badge-ok" : "badge-warn"
                      }`}
                    >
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
              Select a dataset on the left to preview OHLCV/Tick samples or resample timeframes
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
                  <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                    <span style={{ fontWeight: 700, fontSize: 15 }}>{selected.info.name}</span>
                    <span
                      className={`badge ${
                        selected.info.provenance === "real_historical" ? "badge-ok" : "badge-warn"
                      }`}
                    >
                      {fmtProvenance(selected.info.provenance)}
                    </span>
                  </div>
                  <div className="muted mono" style={{ fontSize: 11 }}>
                    SHA-256: {selected.info.content_hash.slice(0, 16)} ·{" "}
                    {selected.info.row_count.toLocaleString()} rows
                  </div>
                </div>

                {/* Native Rust Parquet Timeframe Resampler */}
                <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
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
                </div>
              </div>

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
                        <th>Price</th>
                        <th>Bid</th>
                        <th>Ask</th>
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
    </div>
  );
}
