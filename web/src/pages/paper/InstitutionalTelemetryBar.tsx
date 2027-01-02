import React from "react";
import { fmtLatencyUs, fmtUsd, type MarginModel, type PaperSessionSnapshot } from "../../api";
import { IconZap } from "../../components/Icons";

interface InstitutionalTelemetryBarProps {
  live: PaperSessionSnapshot;
}

const fmtMarginModelLabel = (m?: MarginModel) => {
  if (m === "portfolio_margin_tims") return "PORTFOLIO MARGIN (OCC TIMS)";
  if (m === "crypto_unified_cross_margin") return "UNIFIED CROSS-MARGIN";
  return "REG-T STANDARD";
};

export const InstitutionalTelemetryBar: React.FC<InstitutionalTelemetryBarProps> = ({ live }) => {
  const transport = live.order_transport || live.latency.order_transport || "in_memory";
  const wsRttUs = live.ws_order_rtt_us ?? live.latency.ws_order_rtt_us ?? 0;
  const dmsSecs = live.cancel_on_disconnect_timeout_secs ?? null;
  const marginModel = live.portfolio.margin_model ?? "reg_t_standard";
  const marginUtil = live.portfolio.margin_utilization_pct ?? 0;
  const liqDist = live.portfolio.liquidation_distance_pct ?? 100;
  const effColl = live.portfolio.effective_collateral ?? live.portfolio.equity;
  const sleeveEntries = Object.entries(live.sleeve_weights ?? {});
  const volRegime = live.vol_regime;

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 10, marginBottom: 12 }}>
      <div
        data-testid="live-tail-risk-strip"
        style={{
          display: "flex",
          gap: 8,
          flexWrap: "wrap",
          alignItems: "center",
          fontSize: 11.5,
        }}
      >
        <span
          className={`badge ${transport.includes("ws") ? "badge-ok" : "badge-muted"} mono`}
          data-testid="ws-order-transport-badge"
        >
          OMS Transport: {transport.toUpperCase()}
          {wsRttUs > 0 ? ` (${fmtLatencyUs(wsRttUs)} RTT)` : ""}
        </span>
        {dmsSecs != null && dmsSecs > 0 && (
          <span className="badge badge-python mono" data-testid="dms-badge">
            DMS Cancel-on-Disconnect: {dmsSecs}s
          </span>
        )}
        <span className="badge badge-muted mono">
          VaR 95%: {(live.portfolio.var_95_pct ?? 0).toFixed(2)}%
        </span>
        <span className="badge badge-warn mono">
          VaR 99%: {(live.portfolio.var_99_pct ?? 0).toFixed(2)}%
        </span>
        <span className="badge badge-bad mono">
          CVaR 99%: {(live.portfolio.cvar_99_pct ?? 0).toFixed(2)}%
        </span>
        <span className="badge badge-python mono">
          Portfolio β: {(live.portfolio.portfolio_beta ?? 0).toFixed(2)}
        </span>
      </div>

      <div
        className="card"
        data-testid="cross-margin-gauges"
        style={{
          padding: "10px 14px",
          display: "grid",
          gridTemplateColumns: "repeat(auto-fit, minmax(210px, 1fr))",
          gap: 14,
          alignItems: "center",
        }}
      >
        <div>
          <div className="muted" style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase" }}>
            Margin Engine
          </div>
          <div className="mono" style={{ fontSize: 12.5, fontWeight: 700 }}>
            {fmtMarginModelLabel(marginModel)}
          </div>
          <div className="muted mono" style={{ fontSize: 11 }}>
            Effective Collateral {fmtUsd(effColl)}
          </div>
        </div>

        <div>
          <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11.5, marginBottom: 4 }}>
            <span className="muted">Margin Utilization</span>
            <span className={`mono ${marginUtil >= 80 ? "num-neg" : "num-pos"}`}>
              {marginUtil.toFixed(1)}%
            </span>
          </div>
          <div className="lat-bar-track" style={{ height: 7 }}>
            <div
              className="lat-bar-fill"
              style={{
                width: `${Math.min(100, Math.max(0, marginUtil))}%`,
                background: marginUtil >= 80 ? "var(--bad)" : marginUtil >= 55 ? "var(--warn)" : "var(--ok, #16a34a)",
              }}
            />
          </div>
        </div>

        <div>
          <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11.5, marginBottom: 4 }}>
            <span className="muted">Liquidation Distance</span>
            <span className={`mono ${liqDist <= 15 ? "num-neg" : "num-pos"}`}>
              {liqDist.toFixed(1)}%
            </span>
          </div>
          <div className="lat-bar-track" style={{ height: 7 }}>
            <div
              className="lat-bar-fill"
              style={{
                width: `${Math.min(100, Math.max(0, liqDist))}%`,
                background: liqDist <= 15 ? "var(--bad)" : liqDist <= 30 ? "var(--warn)" : "var(--accent)",
              }}
            />
          </div>
        </div>
      </div>

      {(sleeveEntries.length > 0 || volRegime) && (
        <div
          className="card"
          data-testid="dynamic-sleeve-monitor"
          style={{
            padding: "9px 14px",
            display: "flex",
            flexWrap: "wrap",
            gap: 12,
            alignItems: "center",
            fontSize: 12,
          }}
        >
          <strong style={{ fontSize: 11.5, textTransform: "uppercase" }}>
            Dynamic Meta-Portfolio Sleeve Allocator
          </strong>
          {volRegime && (
            <span
              className={`badge ${volRegime === "stressed" ? "badge-bad" : "badge-ok"} mono`}
              data-testid="vol-regime-badge"
            >
              Regime: {volRegime.toUpperCase()}
            </span>
          )}
          {sleeveEntries.map(([sleeveId, wt]) => (
            <span key={sleeveId} className="badge badge-rhai mono">
              {sleeveId}: {(wt * 100).toFixed(1)}%
            </span>
          ))}
        </div>
      )}

      {live.microstructure && (
        <div
          className="card"
          style={{
            padding: "9px 12px",
            display: "flex",
            flexWrap: "wrap",
            gap: 16,
            alignItems: "center",
            justifyContent: "space-between",
            fontSize: 12,
          }}
        >
          <span style={{ fontWeight: 700, display: "inline-flex", alignItems: "center", gap: 6 }}>
            <IconZap size={13} /> Live HFT Microstructure Telemetry
          </span>
          <span className="mono">
            Microprice <strong>{live.microstructure.microprice.toFixed(2)}</strong> (
            <span className={live.microstructure.microprice_div_bps >= 0 ? "num-pos" : "num-neg"}>
              {live.microstructure.microprice_div_bps >= 0 ? "+" : ""}
              {live.microstructure.microprice_div_bps.toFixed(3)} bps
            </span>
            )
          </span>
          <span className="mono">
            OBI L1/L5{" "}
            <strong className={live.microstructure.obi_l1 >= 0 ? "num-pos" : "num-neg"}>
              {live.microstructure.obi_l1 >= 0 ? "+" : ""}
              {live.microstructure.obi_l1.toFixed(2)}
            </strong>{" "}
            / {live.microstructure.obi_l5.toFixed(2)}
          </span>
          <span className="mono">
            OFI Z{" "}
            <strong className={live.microstructure.ofi_zscore >= 0 ? "num-pos" : "num-neg"}>
              {live.microstructure.ofi_zscore >= 0 ? "+" : ""}
              {live.microstructure.ofi_zscore.toFixed(2)}
            </strong>
          </span>
          <span className="mono">
            VPIN{" "}
            <strong className={live.microstructure.vpin >= 0.65 ? "num-neg" : "num-pos"}>
              {live.microstructure.vpin.toFixed(3)}
            </strong>
          </span>
          <span className="mono muted">
            Rate {live.microstructure.tick_rate_hz.toFixed(1)} Hz · Vol{" "}
            {live.microstructure.realized_vol_bps.toFixed(2)} bps
          </span>
        </div>
      )}
    </div>
  );
};
