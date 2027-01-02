import React from "react";
import type { OptimizationResult, OptimizationTrial } from "../api";

interface ParetoFrontierChartProps {
  result: OptimizationResult;
}

export const ParetoFrontierChart: React.FC<ParetoFrontierChartProps> = ({ result }) => {
  const frontier: OptimizationTrial[] =
    result.pareto_frontier && result.pareto_frontier.length > 0
      ? result.pareto_frontier
      : result.trials.filter((t) => t.pareto_rank === 1);

  const validTrials = result.trials.filter(
    (t) =>
      Number.isFinite(t.objective_value) &&
      typeof t.secondary_objective_value === "number" &&
      Number.isFinite(t.secondary_objective_value)
  );

  if (frontier.length === 0 && validTrials.length === 0) {
    return null;
  }

  const pts = validTrials.length > 0 ? validTrials : frontier;
  const xs = pts.map((t) => t.objective_value);
  const ys = pts.map((t) => t.secondary_objective_value ?? -t.max_drawdown_pct);
  const minX = Math.min(...xs);
  const maxX = Math.max(...xs);
  const minY = Math.min(...ys);
  const maxY = Math.max(...ys);
  const spanX = Math.max(1e-6, maxX - minX);
  const spanY = Math.max(1e-6, maxY - minY);

  const W = 440;
  const H = 160;
  const ox = 42;
  const oy = 18;
  const xOf = (v: number) => ox + ((v - minX) / spanX) * W;
  const yOf = (v: number) => oy + H - ((v - minY) / spanY) * H;

  const sortedFrontier = [...frontier].sort((a, b) => a.objective_value - b.objective_value);
  const frontierIds = new Set(sortedFrontier.map((t) => t.trial_index));
  const frontierPath = sortedFrontier
    .map((t, idx) => {
      const yVal = t.secondary_objective_value ?? -t.max_drawdown_pct;
      return `${idx === 0 ? "M" : "L"} ${xOf(t.objective_value).toFixed(1)} ${yOf(yVal).toFixed(1)}`;
    })
    .join(" ");

  const secLabel = result.secondary_objective ?? "max_drawdown_pct";

  return (
    <div className="card" data-testid="pareto-frontier-chart">
      <div className="card-title" style={{ display: "flex", justifyContent: "space-between", flexWrap: "wrap" }}>
        <span>
          NSGA-II 2D Pareto Frontier ({sortedFrontier.length} Rank-1 Non-Dominated Solutions)
        </span>
        <span className="mono muted">
          {result.objective} vs. {secLabel}
        </span>
      </div>
      <svg viewBox="0 0 510 205" style={{ width: "100%", height: 205 }}>
        <rect x={ox} y={oy} width={W} height={H} fill="none" stroke="var(--border)" />
        {pts
          .filter((t) => !frontierIds.has(t.trial_index))
          .map((t) => {
            const yVal = t.secondary_objective_value ?? -t.max_drawdown_pct;
            return (
              <circle
                key={`dom-${t.trial_index}`}
                cx={xOf(t.objective_value)}
                cy={yOf(yVal)}
                r={3}
                fill="var(--muted)"
                opacity={0.45}
              />
            );
          })}
        {frontierPath && (
          <path d={frontierPath} fill="none" stroke="var(--good, #16a34a)" strokeWidth={2} />
        )}
        {sortedFrontier.map((t) => {
          const yVal = t.secondary_objective_value ?? -t.max_drawdown_pct;
          return (
            <circle
              key={`nd-${t.trial_index}`}
              cx={xOf(t.objective_value)}
              cy={yOf(yVal)}
              r={4.5}
              fill="var(--good, #16a34a)"
            >
              <title>
                {`#${t.trial_index}: ${result.objective}=${t.objective_value.toFixed(3)}, ${secLabel}=${yVal.toFixed(3)}`}
              </title>
            </circle>
          );
        })}
        <text x={ox} y={oy + H + 16} fontSize={10} fill="var(--muted)">
          {result.objective}: {minX.toFixed(2)}
        </text>
        <text x={ox + W - 75} y={oy + H + 16} fontSize={10} fill="var(--muted)">
          {maxX.toFixed(2)}
        </text>
        <text x={4} y={oy + 10} fontSize={10} fill="var(--muted)">
          {maxY.toFixed(2)}
        </text>
        <text x={4} y={oy + H} fontSize={10} fill="var(--muted)">
          {minY.toFixed(2)}
        </text>
      </svg>
      {sortedFrontier.length > 0 && (
        <div className="table-scroll" style={{ maxHeight: 165, overflowY: "auto", marginTop: 6 }}>
          <table className="data-table">
            <thead>
              <tr>
                <th>Rank-1 Trial</th>
                <th>Parameters</th>
                <th>{result.objective}</th>
                <th>{secLabel}</th>
                <th>Crowding Dist</th>
              </tr>
            </thead>
            <tbody>
              {sortedFrontier.map((t) => (
                <tr key={t.trial_index}>
                  <td className="mono">#{t.trial_index}</td>
                  <td className="mono" style={{ fontSize: 11 }}>
                    {Object.entries(t.parameters)
                      .map(([k, v]) => `${k}=${String(v)}`)
                      .join(" · ")}
                  </td>
                  <td className="mono num-pos">{t.objective_value.toFixed(3)}</td>
                  <td className="mono">
                    {(t.secondary_objective_value ?? -t.max_drawdown_pct).toFixed(3)}
                  </td>
                  <td className="mono muted">
                    {t.crowding_distance != null && Number.isFinite(t.crowding_distance)
                      ? t.crowding_distance > 1e8
                        ? "Boundary"
                        : t.crowding_distance.toFixed(3)
                      : "—"}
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
