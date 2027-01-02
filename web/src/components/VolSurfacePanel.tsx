import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  api,
  type CalibrateVolSurfaceResponseDto,
  type OptionContractQuoteDto,
} from "../api";
import { useToast } from "./Toast";

interface VolSurfacePanelProps {
  dataset: string;
  spot: number;
  selectedExpiry: number;
  contracts: OptionContractQuoteDto[];
}

export const VolSurfacePanel: React.FC<VolSurfacePanelProps> = ({
  dataset,
  spot,
  selectedExpiry,
  contracts,
}) => {
  const { notify } = useToast();
  const [surface, setSurface] = useState<CalibrateVolSurfaceResponseDto | null>(null);
  const [sabrBeta, setSabrBeta] = useState<number>(0.7);
  const [modelMode, setModelMode] = useState<"essvi" | "sabr">("essvi");
  const [calibrating, setCalibrating] = useState(false);

  const runCalibration = useCallback(
    async (dsName: string, beta: number, silent = false) => {
      if (typeof api.calibrateOptionsSurface !== "function") return;
      setCalibrating(true);
      try {
        const res = await api.calibrateOptionsSurface({
          dataset: dsName || undefined,
          sabr_beta: beta,
          grid_strike_steps: 9,
        });
        setSurface(res);
      } catch (err) {
        if (!silent) {
          notify(err instanceof Error ? err.message : String(err), "err");
        }
      } finally {
        setCalibrating(false);
      }
    },
    [notify]
  );

  useEffect(() => {
    if (dataset && typeof api.calibrateOptionsSurface === "function") {
      void runCalibration(dataset, sabrBeta, true);
    }
  }, [dataset, sabrBeta, runCalibration]);

  const atmSecondOrder = useMemo(() => {
    const expiryContracts = contracts.filter(
      (c) => (!selectedExpiry || c.expiry_ymd === selectedExpiry) && c.greeks != null
    );
    if (expiryContracts.length === 0) return null;
    const sorted = [...expiryContracts].sort(
      (a, b) => Math.abs(a.strike - spot) - Math.abs(b.strike - spot)
    );
    const atm = sorted[0]!;
    const g = atm.greeks!;
    return {
      symbol: atm.symbol,
      strike: atm.strike,
      right: atm.right,
      vanna: g.vanna ?? 0,
      volga: g.volga ?? 0,
      charm: g.charm_per_day ?? 0,
      veta: g.veta_per_year ?? 0,
    };
  }, [contracts, selectedExpiry, spot]);

  const ivRange = useMemo(() => {
    if (!surface || surface.grid_rows.length === 0) return { min: 10, max: 40 };
    const vals: number[] = [];
    for (const row of surface.grid_rows) {
      const arr = modelMode === "essvi" ? row.essvi_ivs : row.sabr_ivs;
      for (const v of arr) {
        if (Number.isFinite(v) && v > 0) vals.push(v * 100);
      }
    }
    if (vals.length === 0) return { min: 10, max: 40 };
    return { min: Math.min(...vals), max: Math.max(...vals) };
  }, [surface, modelMode]);

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
      {atmSecondOrder && (
        <div
          className="card"
          data-testid="second-order-greeks-strip"
          style={{
            padding: "10px 14px",
            display: "flex",
            flexWrap: "wrap",
            gap: 18,
            alignItems: "center",
          }}
        >
          <div
            className="muted"
            style={{ fontSize: 11, fontWeight: 700, textTransform: "uppercase", letterSpacing: 0.6 }}
          >
            ATM 2nd-Order Greeks ({atmSecondOrder.symbol})
          </div>
          <div style={{ display: "flex", gap: 16, flexWrap: "wrap", fontSize: 12 }}>
            <div>
              <span className="muted" style={{ marginRight: 6 }}>Vanna</span>
              <span className="mono">{atmSecondOrder.vanna.toFixed(4)}</span>
            </div>
            <div>
              <span className="muted" style={{ marginRight: 6 }}>Volga</span>
              <span className="mono">{atmSecondOrder.volga.toFixed(4)}</span>
            </div>
            <div>
              <span className="muted" style={{ marginRight: 6 }}>Charm / Day</span>
              <span className="mono">{atmSecondOrder.charm.toFixed(5)}</span>
            </div>
            <div>
              <span className="muted" style={{ marginRight: 6 }}>Veta / Yr</span>
              <span className="mono">{atmSecondOrder.veta.toFixed(4)}</span>
            </div>
          </div>
        </div>
      )}

      <div className="card" data-testid="vol-surface-panel">
        <div
          className="card-title"
          style={{ display: "flex", flexWrap: "wrap", gap: 10, justifyContent: "space-between", alignItems: "center" }}
        >
          <span>Arbitrage-Free eSSVI &amp; Hagan SABR Volatility Surface</span>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "center" }}>
            <select
              aria-label="Surface Model"
              className="input"
              value={modelMode}
              onChange={(e) => setModelMode(e.target.value as "essvi" | "sabr")}
              style={{ width: 145 }}
            >
              <option value="essvi">eSSVI Surface</option>
              <option value="sabr">Hagan SABR</option>
            </select>
            <select
              aria-label="SABR Beta"
              className="input"
              value={String(sabrBeta)}
              onChange={(e) => setSabrBeta(Number(e.target.value))}
              style={{ width: 120 }}
            >
              <option value="0.5">Beta 0.5 (CIR)</option>
              <option value="0.7">Beta 0.7 (Eq)</option>
              <option value="1">Beta 1.0 (LN)</option>
            </select>
            <button
              type="button"
              className="btn btn-sm btn-accent"
              disabled={calibrating}
              onClick={() => void runCalibration(dataset, sabrBeta, false)}
            >
              {calibrating ? "Calibrating..." : "Calibrate eSSVI / SABR"}
            </button>
          </div>
        </div>

        {surface ? (
          <>
            <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "center", marginBottom: 10, fontSize: 12 }}>
              <span
                className={`badge ${surface.arbitrage_report.calendar_arbitrage_free ? "badge-ok" : "badge-bad"}`}
              >
                Calendar {surface.arbitrage_report.calendar_arbitrage_free ? "Arb-Free" : `${surface.arbitrage_report.calendar_violations} Violations`}
              </span>
              <span
                className={`badge ${surface.arbitrage_report.butterfly_arbitrage_free ? "badge-ok" : "badge-bad"}`}
              >
                Butterfly g(k) {surface.arbitrage_report.butterfly_arbitrage_free ? "Arb-Free" : `${surface.arbitrage_report.butterfly_violations} Violations`}
              </span>
              <span className="mono muted">
                min dTheta={surface.arbitrage_report.min_calendar_dtheta.toFixed(5)} · min g(k)=
                {surface.arbitrage_report.min_butterfly_density.toFixed(4)}
              </span>
            </div>

            <div className="table-scroll">
              <table className="heatmap-table" data-testid="vol-surface-heatmap">
                <thead>
                  <tr>
                    <th>Expiry \ Strike</th>
                    {surface.grid_strikes.map((k) => (
                      <th key={k} className="mono">
                        {k.toFixed(0)}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {surface.grid_rows.map((row) => {
                    const ivs = modelMode === "essvi" ? row.essvi_ivs : row.sabr_ivs;
                    const span = Math.max(0.5, ivRange.max - ivRange.min);
                    return (
                      <tr key={row.expiry_ymd}>
                        <td className="mono" style={{ fontWeight: 600 }}>
                          {row.expiry_ymd} ({Math.round(row.t_years * 365)}d)
                        </td>
                        {ivs.map((iv, idx) => {
                          const ivPct = iv * 100;
                          const norm = Math.min(1, Math.max(0, (ivPct - ivRange.min) / span));
                          const gVal = row.butterfly_g[idx] ?? 0;
                          return (
                            <td
                              key={`${row.expiry_ymd}-${idx}`}
                              className="heatmap-cell mono"
                              title={`IV ${ivPct.toFixed(2)}% | Butterfly g(k)=${gVal.toFixed(4)}`}
                              style={{
                                background: `rgba(59, 130, 246, ${(0.08 + norm * 0.38).toFixed(2)})`,
                              }}
                            >
                              {ivPct.toFixed(1)}%
                            </td>
                          );
                        })}
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>

            {surface.sabr_slices.length > 0 && (
              <div style={{ display: "flex", gap: 14, flexWrap: "wrap", marginTop: 10, fontSize: 11.5 }}>
                {surface.sabr_slices.map((sl) => (
                  <span key={sl.expiry_ymd} className="mono muted">
                    <strong>{sl.expiry_ymd}</strong>: alpha={sl.params.alpha.toFixed(3)} rho=
                    {sl.params.rho.toFixed(2)} nu={sl.params.nu.toFixed(2)} (RMSE{" "}
                    {(sl.rmse_iv * 100).toFixed(2)}%)
                  </span>
                ))}
              </div>
            )}
          </>
        ) : (
          <div className="muted" style={{ fontSize: 12 }}>
            Click &ldquo;Calibrate eSSVI / SABR&rdquo; to fit arbitrage-free total-variance slices and inspect butterfly density g(k).
          </div>
        )}
      </div>
    </div>
  );
};
