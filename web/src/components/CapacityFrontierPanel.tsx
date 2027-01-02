import React, { useEffect, useState } from "react";
import { api, fmtPct, fmtUsd, type CapacityFrontierReportDto } from "../api";
import { useToast } from "./Toast";

interface CapacityFrontierPanelProps {
  runId: string;
}

const fmtCompactUsd = (v: number | null | undefined) => {
  if (v == null || !Number.isFinite(v)) return "Unbounded (> $100M)";
  if (v >= 1_000_000_000) return `$${(v / 1_000_000_000).toFixed(2)}B`;
  if (v >= 1_000_000) return `$${(v / 1_000_000).toFixed(2)}M`;
  if (v >= 1_000) return `$${(v / 1_000).toFixed(0)}k`;
  return fmtUsd(v);
};

export const CapacityFrontierPanel: React.FC<CapacityFrontierPanelProps> = ({ runId }) => {
  const { notify } = useToast();
  const [report, setReport] = useState<CapacityFrontierReportDto | null>(null);
  const [impactCoeff, setImpactCoeff] = useState<number>(0.1);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    setReport(null);
  }, [runId]);

  const handleCompute = async () => {
    if (typeof api.getBacktestCapacityCurve !== "function") return;
    setLoading(true);
    try {
      const res = await api.getBacktestCapacityCurve(runId, {
        min_aum_usd: 100_000,
        max_aum_usd: 100_000_000,
        steps: 9,
        impact_coeff: impactCoeff,
      });
      setReport(res);
    } catch (err) {
      notify(err instanceof Error ? err.message : String(err), "err");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="card" data-testid="capacity-frontier-panel">
      <div
        className="card-title"
        style={{ display: "flex", flexWrap: "wrap", gap: 10, justifyContent: "space-between", alignItems: "center" }}
      >
        <span>Almgren Square-Root AUM Capacity Frontier ($100k → $100M)</span>
        <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
          <label className="muted" style={{ fontSize: 11.5 }}>
            Impact Eta
            <input
              aria-label="Impact Eta"
              type="number"
              step="0.02"
              min="0.01"
              max="2"
              value={impactCoeff}
              onChange={(e) => setImpactCoeff(Number(e.target.value) || 0.1)}
              style={{ width: 68, marginLeft: 6 }}
            />
          </label>
          <button
            type="button"
            className="btn-sm btn-accent"
            disabled={loading}
            onClick={() => void handleCompute()}
          >
            {loading ? "Computing..." : "Estimate AUM Capacity"}
          </button>
        </div>
      </div>

      {report ? (
        <>
          <div className="kpi-grid" style={{ marginBottom: 10 }}>
            <div className="kpi-box">
              <div className="kpi-label">Base Sharpe ({fmtCompactUsd(report.base_aum_usd)})</div>
              <div className="kpi-val mono">{report.base_sharpe_ratio.toFixed(2)}</div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Alpha Half-Life AUM (50% SR)</div>
              <div className="kpi-val mono num-pos">{fmtCompactUsd(report.half_life_aum_usd)}</div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Breakeven AUM (SR = 0)</div>
              <div className="kpi-val mono">{fmtCompactUsd(report.breakeven_aum_usd)}</div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">ADV Participation Ceiling</div>
              <div className="kpi-val mono">{fmtCompactUsd(report.adv_constrained_aum_usd)}</div>
            </div>
          </div>

          {report.points.length > 1 && (
            <svg viewBox="0 0 500 175" style={{ width: "100%", height: 175 }} data-testid="capacity-decay-svg">
              {(() => {
                const W = 435;
                const H = 130;
                const ox = 42;
                const oy = 14;
                const logs = report.points.map((p) => Math.log10(Math.max(1, p.aum_usd)));
                const minL = Math.min(...logs);
                const maxL = Math.max(...logs);
                const spanL = Math.max(1e-6, maxL - minL);
                const sharpes = report.points.map((p) => p.net_sharpe_ratio);
                const minS = Math.min(0, ...sharpes);
                const maxS = Math.max(0.5, ...sharpes);
                const spanS = Math.max(1e-6, maxS - minS);
                const xOf = (aum: number) => ox + ((Math.log10(Math.max(1, aum)) - minL) / spanL) * W;
                const yOf = (sr: number) => oy + H - ((sr - minS) / spanS) * H;
                const path = report.points
                  .map(
                    (pt, idx) =>
                      `${idx === 0 ? "M" : "L"} ${xOf(pt.aum_usd).toFixed(1)} ${yOf(pt.net_sharpe_ratio).toFixed(1)}`
                  )
                  .join(" ");
                const zeroY = yOf(0);
                return (
                  <>
                    <line x1={ox} y1={zeroY} x2={ox + W} y2={zeroY} stroke="var(--border)" strokeDasharray="4 3" />
                    <path d={path} fill="none" stroke="var(--accent)" strokeWidth={2.2} />
                    {report.points.map((pt) => (
                      <circle
                        key={pt.aum_usd}
                        cx={xOf(pt.aum_usd)}
                        cy={yOf(pt.net_sharpe_ratio)}
                        r={3.5}
                        fill="var(--accent)"
                      >
                        <title>
                          {`${fmtCompactUsd(pt.aum_usd)}: Net SR ${pt.net_sharpe_ratio.toFixed(2)} | Net Ann ${fmtPct(pt.net_annual_return_pct)} | Drag -${pt.impact_drag_ann_pct.toFixed(2)}%`}
                        </title>
                      </circle>
                    ))}
                    <text x={4} y={oy + 10} fontSize={10} fill="var(--muted)">
                      SR {maxS.toFixed(2)}
                    </text>
                    <text x={4} y={oy + H} fontSize={10} fill="var(--muted)">
                      SR {minS.toFixed(2)}
                    </text>
                    <text x={ox} y={oy + H + 18} fontSize={10} fill="var(--muted)">
                      {fmtCompactUsd(report.points[0]!.aum_usd)}
                    </text>
                    <text x={ox + W - 48} y={oy + H + 18} fontSize={10} fill="var(--muted)">
                      {fmtCompactUsd(report.points[report.points.length - 1]!.aum_usd)}
                    </text>
                  </>
                );
              })()}
            </svg>
          )}
        </>
      ) : (
        <div className="muted" style={{ fontSize: 12 }}>
          Click &ldquo;Estimate AUM Capacity&rdquo; to model square-root market-impact Sharpe decay across $100k – $100M capital scales.
        </div>
      )}
    </div>
  );
};
