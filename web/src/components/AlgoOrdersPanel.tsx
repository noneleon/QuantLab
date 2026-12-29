import React from "react";
import type { ParentAlgoOrder } from "../api";

interface AlgoOrdersPanelProps {
  algos?: ParentAlgoOrder[] | null;
  onCancel?: (parentId: string) => void;
  title?: string;
}

export const AlgoOrdersPanel: React.FC<AlgoOrdersPanelProps> = ({
  algos,
  onCancel,
  title = "Algorithmic Parent Orders & TCA",
}) => {
  if (!algos || algos.length === 0) {
    return null;
  }

  return (
    <div className="card" style={{ marginTop: 12 }}>
      <div className="card-title">{title}</div>
      <div style={{ overflowX: "auto" }}>
        <table>
          <thead>
            <tr>
              <th>Parent ID</th>
              <th>Algo</th>
              <th>Symbol</th>
              <th>Side</th>
              <th>Status</th>
              <th>Progress</th>
              <th>Slices</th>
              <th>Arrival Mid</th>
              <th>Exec VWAP</th>
              <th>IS (bps)</th>
              <th>VWAP Slip</th>
              {onCancel && <th>Action</th>}
            </tr>
          </thead>
          <tbody>
            {algos.map((ao) => {
              const pct =
                ao.total_quantity > 1e-12
                  ? Math.min(100, Math.max(0, (ao.filled_qty / ao.total_quantity) * 100))
                  : 0;
              const active = ao.status === "active" || ao.status === "paused";
              const statusBadge =
                ao.status === "completed"
                  ? "badge-ok"
                  : ao.status === "risk_halted" || ao.status === "cancelled"
                    ? "badge-bad"
                    : "badge-info";
              return (
                <tr key={ao.parent_id}>
                  <td className="mono">{ao.parent_id}</td>
                  <td className="mono">
                    {ao.params.algo.toUpperCase()}
                    {ao.native_routed ? " (Native)" : ""}
                  </td>
                  <td className="mono">{ao.symbol}</td>
                  <td>
                    <span
                      className={`badge ${ao.side === "buy" ? "badge-ok" : "badge-bad"}`}
                    >
                      {ao.side.toUpperCase()}
                    </span>
                  </td>
                  <td>
                    <span className={`badge ${statusBadge}`}>{ao.status}</span>
                  </td>
                  <td style={{ minWidth: 140 }}>
                    <div className="mono" style={{ fontSize: 11, marginBottom: 3 }}>
                      {ao.filled_qty.toFixed(4)} / {ao.total_quantity.toFixed(4)} ({pct.toFixed(1)}%)
                    </div>
                    <div
                      style={{
                        height: 5,
                        background: "var(--border)",
                        borderRadius: 3,
                        overflow: "hidden",
                      }}
                    >
                      <div
                        style={{
                          width: `${pct}%`,
                          height: "100%",
                          background: "var(--accent)",
                        }}
                      />
                    </div>
                  </td>
                  <td className="mono">{ao.child_orders_submitted}</td>
                  <td className="mono">{ao.arrival_mid_price.toFixed(4)}</td>
                  <td className="mono">
                    {ao.exec_vwap > 0 ? ao.exec_vwap.toFixed(4) : "—"}
                  </td>
                  <td
                    className={`mono ${
                      ao.implementation_shortfall_bps <= 0 ? "num-pos" : "num-neg"
                    }`}
                  >
                    {ao.filled_qty > 0
                      ? `${ao.implementation_shortfall_bps >= 0 ? "+" : ""}${ao.implementation_shortfall_bps.toFixed(2)}`
                      : "—"}
                  </td>
                  <td
                    className={`mono ${
                      ao.vwap_slippage_bps <= 0 ? "num-pos" : "num-neg"
                    }`}
                  >
                    {ao.filled_qty > 0
                      ? `${ao.vwap_slippage_bps >= 0 ? "+" : ""}${ao.vwap_slippage_bps.toFixed(2)}`
                      : "—"}
                  </td>
                  {onCancel && (
                    <td>
                      {active ? (
                        <button
                          type="button"
                          className="btn btn-sm btn-danger"
                          onClick={() => onCancel(ao.parent_id)}
                        >
                          Cancel Algo
                        </button>
                      ) : (
                        <span className="muted">—</span>
                      )}
                    </td>
                  )}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
};
