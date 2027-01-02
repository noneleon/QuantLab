import React from "react";
import {
  fmtLatencyUs,
  fmtUsd,
  type ExecutionVenue,
  type IbkrConfig,
  type IbkrConnectionStatus,
  type ReconciliationReport,
} from "../../api";
import { IconCheck } from "../../components/Icons";

interface ReconciliationReportCardProps {
  report: ReconciliationReport;
  onClose: () => void;
}

export const ReconciliationReportCard: React.FC<ReconciliationReportCardProps> = ({
  report,
  onClose,
}) => {
  return (
    <div className="card" style={{ marginBottom: 14, display: "flex", flexDirection: "column", gap: 10 }}>
      <div className="card-title">
        <span>Live-vs-Backtest Reconciliation &amp; Implementation Shortfall</span>
        <button type="button" className="btn-sm btn-ghost" onClick={onClose}>
          Close
        </button>
      </div>
      <div className="kpi-grid">
        <div className="kpi-box">
          <div className="kpi-label">Ticks Replayed</div>
          <div className="kpi-val">{report.ticks_replayed}</div>
          <div className="kpi-sub">
            Live {report.live_fill_count} fills vs BT {report.backtest_fill_count}
          </div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Signal Match Rate</div>
          <div className="kpi-val">{report.signal_match_rate_pct.toFixed(1)}%</div>
          <div className="kpi-sub">{report.matched_fill_count} paired fills</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Avg Implementation Shortfall</div>
          <div className={`kpi-val ${report.avg_implementation_shortfall_bps <= 1 ? "num-pos" : "num-neg"}`}>
            {report.avg_implementation_shortfall_bps.toFixed(2)} bps
          </div>
          <div className="kpi-sub">Fee Delta {fmtUsd(report.fee_variance_usd)}</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">PnL Drift (Live - BT)</div>
          <div className={`kpi-val ${report.pnl_drift_usd >= 0 ? "num-pos" : "num-neg"}`}>
            {fmtUsd(report.pnl_drift_usd)}
          </div>
          <div className="kpi-sub">
            Live {fmtUsd(report.live_pnl)} · BT {fmtUsd(report.backtest_pnl)}
          </div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Latency Delta P50</div>
          <div className="kpi-val">{fmtLatencyUs(Math.abs(report.latency_delta_p50_us))}</div>
          <div className="kpi-sub">
            Live {fmtLatencyUs(report.live_p50_us)} vs BT {fmtLatencyUs(report.backtest_p50_us)}
          </div>
        </div>
      </div>
      {report.matched_trades.length > 0 && (
        <table className="table" style={{ fontSize: 11 }}>
          <thead>
            <tr>
              <th>Symbol</th>
              <th>Side</th>
              <th>Qty</th>
              <th>Live Fill</th>
              <th>BT Fill</th>
              <th>Shortfall (bps)</th>
              <th>Fee Diff</th>
            </tr>
          </thead>
          <tbody>
            {report.matched_trades.slice(0, 12).map((t, idx) => (
              <tr key={idx}>
                <td className="mono">{t.symbol}</td>
                <td className="mono">{t.side.toUpperCase()}</td>
                <td className="mono">{t.quantity.toFixed(4)}</td>
                <td className="mono">{t.live_price.toFixed(4)}</td>
                <td className="mono">{t.backtest_price.toFixed(4)}</td>
                <td className="mono">{t.shortfall_bps.toFixed(2)}</td>
                <td className="mono">{fmtUsd(t.fee_diff)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
};

interface IbkrSocketConfigDrawerProps {
  venue: ExecutionVenue;
  ibkrCfg: IbkrConfig;
  setIbkrCfg: React.Dispatch<React.SetStateAction<IbkrConfig>>;
  probing: boolean;
  onProbe: () => void;
  ibkrProbe: IbkrConnectionStatus | null;
  ibkrProbeErr: string;
}

export const IbkrSocketConfigDrawer: React.FC<IbkrSocketConfigDrawerProps> = ({
  venue,
  ibkrCfg,
  setIbkrCfg,
  probing,
  onProbe,
  ibkrProbe,
  ibkrProbeErr,
}) => {
  return (
    <div
      style={{
        padding: 12,
        borderRadius: 8,
        border: venue === "ibkr_live" ? "1px solid var(--bad)" : "1px solid var(--border)",
        background: "var(--panel)",
        display: "flex",
        flexDirection: "column",
        gap: 10,
      }}
    >
      <div
        style={{
          display: "flex",
          justifyContent: "space-between",
          alignItems: "center",
          flexWrap: "wrap",
          gap: 8,
        }}
      >
        <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
          <span className={`badge ${venue === "ibkr_live" ? "badge-bad" : "badge-python"}`}>
            {venue === "ibkr_live" ? "IBKR LIVE REAL-MONEY" : "IBKR PAPER (DU* ISOLATED)"}
          </span>
          <span style={{ fontWeight: 600, fontSize: 12.5 }}>
            Native Rust TWS / IB Gateway Socket Protocol (v157..176)
          </span>
          <span className="muted" style={{ fontSize: 11.5 }}>
            Port Presets:
          </span>
          {venue === "ibkr_paper" ? (
            <>
              <button
                type="button"
                className="btn-sm"
                onClick={() => setIbkrCfg({ ...ibkrCfg, port: 7497 })}
              >
                7497 (TWS Paper)
              </button>
              <button
                type="button"
                className="btn-sm"
                onClick={() => setIbkrCfg({ ...ibkrCfg, port: 4002 })}
              >
                4002 (Gateway Paper)
              </button>
            </>
          ) : (
            <>
              <button
                type="button"
                className="btn-sm"
                onClick={() => setIbkrCfg({ ...ibkrCfg, port: 7496 })}
              >
                7496 (TWS Live)
              </button>
              <button
                type="button"
                className="btn-sm"
                onClick={() => setIbkrCfg({ ...ibkrCfg, port: 4001 })}
              >
                4001 (Gateway Live)
              </button>
            </>
          )}
        </div>

        <button
          type="button"
          className="btn-sm btn-accent"
          disabled={probing}
          onClick={onProbe}
        >
          {probing ? "Probing TWS Socket..." : "Test TWS / Gateway Connection"}
        </button>
      </div>

      <div
        style={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fit, minmax(125px, 1fr))",
          gap: 8,
        }}
      >
        <div className="form-row">
          <label>Host</label>
          <input
            value={ibkrCfg.host}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, host: e.target.value })}
          />
        </div>
        <div className="form-row">
          <label>Socket Port</label>
          <input
            type="number"
            value={ibkrCfg.port}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, port: Number(e.target.value) })}
          />
        </div>
        <div className="form-row">
          <label>Client ID</label>
          <input
            type="number"
            value={ibkrCfg.client_id}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, client_id: Number(e.target.value) })}
          />
        </div>
        <div className="form-row">
          <label>
            {venue === "ibkr_live" ? "Live Account ID (Required)" : "Paper Account (Optional DU*)"}
          </label>
          <input
            value={ibkrCfg.expected_account}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, expected_account: e.target.value })}
            placeholder={venue === "ibkr_live" ? "U1234567" : "Auto-pick DU*"}
          />
        </div>
        <div className="form-row">
          <label>Security Type</label>
          <select
            value={ibkrCfg.sec_type}
            onChange={(e) => {
              const st = e.target.value;
              const ex =
                st === "CASH"
                  ? "IDEALPRO"
                  : st === "CRYPTO"
                    ? "PAXOS"
                    : st === "FUT"
                      ? "CME"
                      : "SMART";
              setIbkrCfg({ ...ibkrCfg, sec_type: st, exchange: ex });
            }}
          >
            <option value="STK">STK (Equities / ETFs)</option>
            <option value="CASH">CASH (Forex IDEALPRO)</option>
            <option value="FUT">FUT (Futures)</option>
            <option value="CRYPTO">CRYPTO (PAXOS)</option>
            <option value="OPT">OPT (Options)</option>
            <option value="CFD">CFD</option>
          </select>
        </div>
        <div className="form-row">
          <label>Exchange</label>
          <input
            value={ibkrCfg.exchange}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, exchange: e.target.value })}
          />
        </div>
        <div className="form-row">
          <label>Currency</label>
          <input
            value={ibkrCfg.currency}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, currency: e.target.value })}
          />
        </div>
        <div className="form-row">
          <label>Market Data Stream</label>
          <select
            value={ibkrCfg.market_data_type}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, market_data_type: Number(e.target.value) })}
          >
            <option value={3}>Live + Delayed Fallback (3)</option>
            <option value={1}>Real-Time Subscription Only (1)</option>
            <option value={4}>Delayed Frozen (4)</option>
          </select>
        </div>
      </div>

      <div style={{ display: "flex", gap: 18, flexWrap: "wrap", alignItems: "center", fontSize: 12 }}>
        <label style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
          <input
            type="checkbox"
            checked={ibkrCfg.outside_rth}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, outside_rth: e.target.checked })}
          />
          Allow trading outside Regular Trading Hours (Outside RTH)
        </label>
        <label style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
          <input
            type="checkbox"
            checked={ibkrCfg.global_cancel_on_kill_switch}
            onChange={(e) =>
              setIbkrCfg({ ...ibkrCfg, global_cancel_on_kill_switch: e.target.checked })
            }
          />
          Include IBKR Global Cancel on Emergency Kill Switch (also cancels manual TWS orders)
        </label>
        <label style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
          <input
            type="checkbox"
            checked={Boolean(ibkrCfg.tick_by_tick_hft)}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, tick_by_tick_hft: e.target.checked })}
          />
          Enable IBKR Unfiltered Tick-by-Tick BidAsk HFT Stream (msg 97 / 99)
        </label>
      </div>

      {venue === "ibkr_live" && (
        <div
          style={{
            padding: "8px 10px",
            borderRadius: 6,
            border: "1px solid var(--bad)",
            background: "var(--bg-elevated)",
            display: "flex",
            alignItems: "center",
            gap: 8,
            fontSize: 12,
          }}
        >
          <input
            type="checkbox"
            id="arm-ibkr-live-checkbox"
            checked={ibkrCfg.arm_live_trading}
            onChange={(e) => setIbkrCfg({ ...ibkrCfg, arm_live_trading: e.target.checked })}
          />
          <label htmlFor="arm-ibkr-live-checkbox" style={{ fontWeight: 600, cursor: "pointer" }}>
            ARM LIVE REAL-MONEY EXECUTION: I confirm TWS/IB Gateway is logged into live account{" "}
            <code className="mono">{ibkrCfg.expected_account.trim() || "UXXXXXXX"}</code> and Pre-Trade Risk Gate limits are verified.
          </label>
        </div>
      )}

      {ibkrProbe && (
        <div
          style={{
            padding: "8px 10px",
            borderRadius: 6,
            border: "1px solid var(--ok)",
            background: "var(--bg-elevated)",
            fontSize: 12,
          }}
        >
          <span className="num-pos" style={{ fontWeight: 700 }}>
            <IconCheck size={13} /> TWS Socket Verified:
          </span>{" "}
          Account <code className="mono">{ibkrProbe.verified_account}</code> · Server v
          {ibkrProbe.server_version} · NextOrderId{" "}
          <code className="mono">{ibkrProbe.next_valid_order_id}</code> · Handshake{" "}
          {ibkrProbe.latency_ms.toFixed(1)} ms
          {ibkrProbe.net_liquidation != null && (
            <> · NetLiq <strong>{fmtUsd(ibkrProbe.net_liquidation)}</strong></>
          )}
          {ibkrProbe.total_cash != null && (
            <> · Cash <strong>{fmtUsd(ibkrProbe.total_cash)}</strong></>
          )}
          {" · "}Positions: {ibkrProbe.positions.length} · Open Orders:{" "}
          {ibkrProbe.open_orders.length}
        </div>
      )}

      {ibkrProbeErr && (
        <div
          style={{
            padding: "8px 10px",
            borderRadius: 6,
            border: "1px solid var(--warn)",
            background: "var(--bg-elevated)",
            fontSize: 12,
          }}
        >
          <strong>Socket Diagnostic:</strong> {ibkrProbeErr}
        </div>
      )}
    </div>
  );
};
