import React from "react";
import type { PortfolioGreeks } from "../api";

interface GreeksStripProps {
  greeks?: PortfolioGreeks | null;
  stressMarginReq?: number;
  alwaysShow?: boolean;
}

const fmtSignedUsd = (v: number) => {
  const abs = Math.abs(v);
  const formatted = abs.toLocaleString("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  });
  return v > 0 ? `+${formatted}` : v < 0 ? `-${formatted}` : formatted;
};

export const GreeksStrip: React.FC<GreeksStripProps> = ({
  greeks,
  stressMarginReq = 0,
  alwaysShow = false,
}) => {
  if (!greeks && !alwaysShow) {
    return null;
  }
  const d = greeks?.net_delta_dollars ?? 0;
  const g = greeks?.net_gamma_1pct_dollars ?? 0;
  const v = greeks?.net_vega_1vol_dollars ?? 0;
  const t = greeks?.net_theta_daily_dollars ?? 0;
  const hasAny =
    Math.abs(d) > 1e-6 ||
    Math.abs(g) > 1e-6 ||
    Math.abs(v) > 1e-6 ||
    Math.abs(t) > 1e-6 ||
    stressMarginReq > 1e-6;

  if (!hasAny && !alwaysShow) {
    return null;
  }

  return (
    <div
      className="card"
      data-testid="greeks-strip"
      style={{
        marginTop: 10,
        marginBottom: 10,
        padding: "10px 14px",
        display: "flex",
        flexWrap: "wrap",
        gap: 18,
        alignItems: "center",
      }}
    >
      <div style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", letterSpacing: 0.6 }} className="muted">
        Portfolio Greeks &amp; Stress Margin
      </div>
      <div style={{ display: "flex", gap: 16, flexWrap: "wrap" }}>
        <div>
          <span className="muted" style={{ fontSize: 11, marginRight: 6 }}>Net Delta ($)</span>
          <span className={`mono ${d >= 0 ? "num-pos" : "num-neg"}`}>{fmtSignedUsd(d)}</span>
        </div>
        <div>
          <span className="muted" style={{ fontSize: 11, marginRight: 6 }}>Gamma 1% ($)</span>
          <span className={`mono ${g >= 0 ? "num-pos" : "num-neg"}`}>{fmtSignedUsd(g)}</span>
        </div>
        <div>
          <span className="muted" style={{ fontSize: 11, marginRight: 6 }}>Vega 1v ($)</span>
          <span className={`mono ${v >= 0 ? "num-pos" : "num-neg"}`}>{fmtSignedUsd(v)}</span>
        </div>
        <div>
          <span className="muted" style={{ fontSize: 11, marginRight: 6 }}>Theta / Day ($)</span>
          <span className={`mono ${t >= 0 ? "num-pos" : "num-neg"}`}>{fmtSignedUsd(t)}</span>
        </div>
        <div>
          <span className="muted" style={{ fontSize: 11, marginRight: 6 }}>SPAN Stress Margin</span>
          <span className="mono" style={{ fontWeight: 600 }}>
            {stressMarginReq.toLocaleString("en-US", {
              style: "currency",
              currency: "USD",
              maximumFractionDigits: 2,
            })}
          </span>
        </div>
      </div>
    </div>
  );
};
