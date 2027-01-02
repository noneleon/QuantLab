import React, { useEffect, useState } from "react";
import {
  api,
  fmtBytes,
  fmtDateTime,
  fmtProvenance,
  fmtTimeShort,
  type CorporateAction,
  type DatasetInfo,
  type DatasetSummary,
  type SymbolProperties,
} from "../../api";
import { CandlestickTradesChart } from "../../components/Charts";
import { FundamentalsPanel } from "../../components/FundamentalsPanel";
import { useToast } from "../../components/Toast";
import { provenanceBadgeClass } from "./LiveRecorderPanel";

export function schemaLabel(d: DatasetInfo): string {
  if (d.schema_kind === "order_book_l2") return "L2 DEPTH";
  if (d.schema_kind === "option_chain") return "OPTIONS";
  if (d.is_tick || d.schema_kind === "ticks") return "TICK";
  return d.resolution.toUpperCase();
}

export function isPartitionedDataset(d: DatasetInfo): boolean {
  const fp = d.file_path ?? "";
  return fp.length > 0 && !/\.parquet$/i.test(fp);
}

interface DatasetDetailPanelProps {
  selected: DatasetSummary | null;
  symbolPresets: SymbolProperties[];
  onReloadCatalog: () => Promise<void>;
  onSelectSummary: (s: DatasetSummary) => void;
}

export const DatasetDetailPanel: React.FC<DatasetDetailPanelProps> = ({
  selected,
  symbolPresets,
  onReloadCatalog,
  onSelectSummary,
}) => {
  const { notify } = useToast();
  const [resampleSecs, setResampleSecs] = useState<number>(300);
  const [resampling, setResampling] = useState(false);
  const [exportingCsv, setExportingCsv] = useState(false);
  const [exportingJsonl, setExportingJsonl] = useState(false);

  const [showContractsPanel, setShowContractsPanel] = useState(false);
  const [editMultiplier, setEditMultiplier] = useState<number>(1);
  const [editTickSize, setEditTickSize] = useState<number>(0.01);
  const [editLotSize, setEditLotSize] = useState<number>(1);
  const [editInitMargin, setEditInitMargin] = useState<number>(0.25);
  const [editMaintMargin, setEditMaintMargin] = useState<number>(0.2);
  const [editQuoteCcy, setEditQuoteCcy] = useState<string>("USD");
  const [editFxRate, setEditFxRate] = useState<number>(1);
  const [editCorpActions, setEditCorpActions] = useState<CorporateAction[]>([]);
  const [caType, setCaType] = useState<"split" | "dividend" | "funding_rate" | "futures_roll">(
    "split"
  );
  const [caDate, setCaDate] = useState<string>("");
  const [caValue, setCaValue] = useState<number>(2);
  const [caNextContract, setCaNextContract] = useState<string>("");
  const [savingMeta, setSavingMeta] = useState(false);

  const [qSymbol, setQSymbol] = useState("");
  const [qMinVol, setQMinVol] = useState("");
  const [qMaxSpread, setQMaxSpread] = useState("");
  const [qStartDate, setQStartDate] = useState("");
  const [qEndDate, setQEndDate] = useState("");
  const [qBusy, setQBusy] = useState(false);
  const [qResult, setQResult] = useState<{
    partitioned?: boolean;
    partitions_total?: number;
    partitions_scanned?: number;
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

  useEffect(() => {
    setQResult(null);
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

  if (!selected) {
    return (
      <div className="card" style={{ minWidth: 0 }}>
        <div className="muted" style={{ padding: 24, textAlign: "center" }}>
          Select a dataset on the left to preview OHLCV / Tick / L2 OrderBook samples, configure contract specs, or resample timeframes
        </div>
      </div>
    );
  }

  const firstBook = selected.preview_orderbooks?.[0] ?? null;

  const handleResample = async () => {
    if (resampling) return;
    setResampling(true);
    try {
      const info = await api.resampleDataset(selected.info.name, {
        period_secs: resampleSecs,
      });
      notify(
        `Rust BarConsolidator resampled ${info.name} (${info.row_count.toLocaleString()} bars)`,
        "ok"
      );
      await onReloadCatalog();
      onSelectSummary(await api.getDatasetSummary(info.name));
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
    if (savingMeta) return;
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
      await onReloadCatalog();
      onSelectSummary(await api.getDatasetSummary(selected.info.name));
      notify(
        `Saved SymbolProperties (${primarySym} x${props.contract_multiplier}) & ${editCorpActions.length} corporate action(s)`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setSavingMeta(false);
    }
  };

  return (
    <div className="card" style={{ minWidth: 0 }}>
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
              {isPartitionedDataset(selected.info) && (
                <span className="badge badge-rhai">HIVE LAKE (year/month)</span>
              )}
              <span className={`badge ${provenanceBadgeClass(selected.info.provenance)}`}>
                {fmtProvenance(selected.info.provenance)}
              </span>
            </div>
            <div className="muted mono" style={{ fontSize: 11 }}>
              SHA-256: {selected.info.content_hash.slice(0, 16)} ·{" "}
              {selected.info.row_count.toLocaleString()} rows
              {selected.info.file_size_bytes ? ` · ${fmtBytes(selected.info.file_size_bytes)}` : ""}
            </div>
          </div>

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
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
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
                      e.target.value as "split" | "dividend" | "funding_rate" | "futures_roll"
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
                <input type="date" value={caDate} onChange={(e) => setCaDate(e.target.value)} />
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

        <div className="card" data-testid="parquet-query-panel" style={{ marginTop: 12 }}>
          <div className="card-title">
            <span>Bounded Streaming Parquet Query &amp; Partition Pruning</span>
            <button
              type="button"
              className="btn-sm btn-primary"
              disabled={qBusy}
              onClick={async () => {
                setQBusy(true);
                try {
                  const startMs = qStartDate ? Date.parse(`${qStartDate}T00:00:00Z`) : NaN;
                  const endMs = qEndDate ? Date.parse(`${qEndDate}T23:59:59Z`) : NaN;
                  const res = await api.queryDataset(selected.info.name, {
                    symbol: qSymbol.trim() || undefined,
                    min_volume: qMinVol.trim() ? Number(qMinVol) : undefined,
                    max_spread_bps: qMaxSpread.trim() ? Number(qMaxSpread) : undefined,
                    start_ts_ns: Number.isFinite(startMs) ? Math.round(startMs * 1_000_000) : undefined,
                    end_ts_ns: Number.isFinite(endMs) ? Math.round(endMs * 1_000_000) : undefined,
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
          <div
            style={{
              display: "grid",
              gridTemplateColumns: "repeat(auto-fit, minmax(120px, 1fr))",
              gap: 8,
            }}
          >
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
            <input
              aria-label="Query start date"
              type="date"
              value={qStartDate}
              onChange={(e) => setQStartDate(e.target.value)}
            />
            <input
              aria-label="Query end date"
              type="date"
              value={qEndDate}
              onChange={(e) => setQEndDate(e.target.value)}
            />
          </div>
          {qResult && (
            <div style={{ marginTop: 8, fontSize: 11.5 }} className="mono">
              Matched {qResult.matched_rows.toLocaleString()} /{" "}
              {qResult.scanned_rows.toLocaleString()} rows
              {qResult.partitioned && qResult.partitions_total != null ? (
                <>
                  {" "}
                  · Partitions Scanned {qResult.partitions_scanned ?? qResult.partitions_total} /{" "}
                  {qResult.partitions_total}
                </>
              ) : null}{" "}
              · Px P50 {qResult.summary.p50_price?.toFixed(2) ?? "—"} · P95{" "}
              {qResult.summary.p95_price?.toFixed(2) ?? "—"} · Spread P95{" "}
              {qResult.summary.p95_spread_bps?.toFixed(2) ?? "—"} bps
            </div>
          )}
        </div>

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
                  length: Math.min(10, Math.max(firstBook.bids.length, firstBook.asks.length)),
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
          <CandlestickTradesChart bars={selected.preview_bars} fills={[]} height={230} />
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
    </div>
  );
};
