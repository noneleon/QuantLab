import React, { useState } from "react";
import { useNavigate } from "react-router-dom";
import {
  api,
  fmtBytes,
  fmtProvenance,
  type DataProvenance,
  type DatasetSummary,
  type MarketFeedSource,
  type RecorderSessionSnapshot,
} from "../../api";
import { IconTrash, IconZap } from "../../components/Icons";
import { useToast } from "../../components/Toast";

export function provenanceBadgeClass(p: DataProvenance): string {
  if (p === "real_historical") return "badge-ok";
  if (p === "live_recorded") return "badge-python";
  return "badge-warn";
}

interface LiveRecorderPanelProps {
  recorders: RecorderSessionSnapshot[];
  setRecorders: React.Dispatch<React.SetStateAction<RecorderSessionSnapshot[]>>;
  recCredentials: { id: string; label: string; provider: string }[];
  onReloadCatalog: () => Promise<void>;
  onSelectSummary: (s: DatasetSummary) => void;
}

export const LiveRecorderPanel: React.FC<LiveRecorderPanelProps> = ({
  recorders,
  setRecorders,
  recCredentials,
  onReloadCatalog,
  onSelectSummary,
}) => {
  const navigate = useNavigate();
  const { notify } = useToast();
  const [recFeed, setRecFeed] = useState<MarketFeedSource>("binance_hft_l2");
  const [recSymbol, setRecSymbol] = useState("BTCUSDT");
  const [recPrefix, setRecPrefix] = useState("");
  const [recRotateDaily, setRecRotateDaily] = useState(true);
  const [recCaptureL2, setRecCaptureL2] = useState(true);
  const [recCaptureOptions, setRecCaptureOptions] = useState(false);
  const [recCredProfile, setRecCredProfile] = useState("");
  const [recStarting, setRecStarting] = useState(false);
  const [recBusyId, setRecBusyId] = useState<string | null>(null);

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
      await onReloadCatalog();
      if (snap.events_recorded > 0) {
        try {
          onSelectSummary(await api.getDatasetSummary(snap.active_partition_dataset));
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

  return (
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
            Captures real-time Binance, Bybit, OKX, Deribit, Alpaca, or IBKR TWS streams into daily-rotated Snappy Parquet datasets with sequence-gap tracking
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
              <option value="binance_hft_l2">Binance HFT L2 (@depth + @aggTrade)</option>
              <option value="binance_ws">Binance L1 (@bookTicker)</option>
              <option value="bybit_ws">Bybit V5 Public WS (L2 + Ticker)</option>
              <option value="okx_ws">OKX V5 Public WS (books + Ticker)</option>
              <option value="deribit_ws">Deribit Public WS (L2 + Trades)</option>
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
                      <span className="badge badge-ok" style={{ marginLeft: 6, fontSize: 9.5 }}>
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
  );
};
