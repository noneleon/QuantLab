import { useMemo, type CSSProperties } from "react";

import {
  fmtLatencyUs,
  fmtPct,
  fmtUsd,
  type LatencyReport,
  type MonthlyReturnCell,
  type MonteCarloResult,
} from "../api";
import { useTheme, type ThemeMode } from "../theme";

export function heatmapCellStyle(
  tone: "pos" | "neg" | "accent" | "neutral",
  intensity01: number,
  theme: ThemeMode
): CSSProperties {
  if (tone === "neutral") {
    return {
      background: "var(--bg-subtle)",
      color: "var(--muted)",
    };
  }
  const clamped = Math.max(0, Math.min(1, Number.isFinite(intensity01) ? intensity01 : 0));
  const isLight = theme === "light";
  if (isLight) {
    const alpha = (0.1 + clamped * 0.26).toFixed(3);
    const bg =
      tone === "pos"
        ? `rgba(16, 185, 129, ${alpha})`
        : tone === "neg"
          ? `rgba(244, 63, 94, ${alpha})`
          : `rgba(14, 165, 233, ${alpha})`;
    return { background: bg, color: "#0f172a" };
  }
  const alpha = (0.12 + clamped * 0.3).toFixed(3);
  const bg =
    tone === "pos"
      ? `rgba(5, 150, 105, ${alpha})`
      : tone === "neg"
        ? `rgba(225, 29, 72, ${alpha})`
        : `rgba(2, 132, 199, ${alpha})`;
  return { background: bg, color: "#f8fafc" };
}

export function MonthlyReturnsHeatmap({ cells }: { cells: MonthlyReturnCell[] }) {
  const { theme } = useTheme();
  const years = useMemo(() => {
    const map = new Map<number, (number | null)[]>();
    for (const c of cells) {
      if (c.month >= 1 && c.month <= 12) {
        const row = map.get(c.year) ?? Array<number | null>(12).fill(null);
        row[c.month - 1] = c.return_pct;
        map.set(c.year, row);
      }
    }
    return Array.from(map.entries()).sort((a, b) => b[0] - a[0]);
  }, [cells]);

  if (years.length === 0) {
    return (
      <div className="muted" style={{ fontSize: 12 }}>
        Intraday or single-month backtest horizon — monthly return matrix not applicable.
      </div>
    );
  }

  const cellStyle = (val: number | null): CSSProperties => {
    if (val === null) return heatmapCellStyle("neutral", 0, theme);
    const intensity = Math.min(1, Math.abs(val) / 14);
    return heatmapCellStyle(val >= 0 ? "pos" : "neg", intensity, theme);
  };

  return (
    <div className="table-scroll">
      <table className="heatmap-table">
        <thead>
          <tr>
            <th>Year</th>
            {["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"].map(
              (m) => (
                <th key={m}>{m}</th>
              )
            )}
            <th>YTD</th>
          </tr>
        </thead>
        <tbody>
          {years.map(([yr, months]) => {
            let ytd = 1.0;
            for (const v of months) {
              if (v !== null) ytd *= 1 + v / 100;
            }
            const ytdPct = (ytd - 1) * 100;
            return (
              <tr key={yr}>
                <td className="heatmap-cell" style={{ background: "var(--panel)" }}>
                  {yr}
                </td>
                {months.map((v, idx) => (
                  <td
                    key={idx}
                    className="heatmap-cell"
                    style={cellStyle(v)}
                  >
                    {v === null ? "—" : `${v >= 0 ? "+" : ""}${v.toFixed(1)}%`}
                  </td>
                ))}
                <td
                  className="heatmap-cell"
                  style={{
                    ...cellStyle(ytdPct),
                    fontWeight: 800,
                  }}
                >
                  {fmtPct(ytdPct, 1)}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

export function MonteCarloFanChart({ mc }: { mc: MonteCarloResult }) {
  const { theme } = useTheme();
  if (mc.fan_chart.length < 2) {
    return <div className="muted">Insufficient sample points for Monte Carlo fan chart.</div>;
  }

  const w = 780;
  const h = 230;
  const minV = Math.min(...mc.fan_chart.map((p) => p.p5));
  const maxV = Math.max(...mc.fan_chart.map((p) => p.p95));
  const span = Math.max(1, maxV - minV);
  const n = mc.fan_chart.length - 1;

  const xOf = (i: number) => (i / n) * (w - 20) + 10;
  const yOf = (val: number) => h - 14 - ((val - minV) / span) * (h - 28);

  const areaPoly = (upperKey: "p95" | "p75", lowerKey: "p5" | "p25") => {
    const top = mc.fan_chart.map((p, i) => `${xOf(i).toFixed(1)},${yOf(p[upperKey]).toFixed(1)}`);
    const bot = [...mc.fan_chart]
      .reverse()
      .map((p, idx) => `${xOf(n - idx).toFixed(1)},${yOf(p[lowerKey]).toFixed(1)}`);
    return `${top.join(" ")} ${bot.join(" ")}`;
  };

  const medianLine = mc.fan_chart
    .map((p, i) => `${i === 0 ? "M" : "L"} ${xOf(i).toFixed(1)} ${yOf(p.p50).toFixed(1)}`)
    .join(" ");

  const isLight = theme === "light";

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
      <div className="kpi-grid">
        <div className="kpi-box">
          <div className="kpi-label">Prob. of Profit</div>
          <div className="kpi-val num-pos">{mc.prob_profit_pct.toFixed(1)}%</div>
          <div className="kpi-sub">{mc.iterations.toLocaleString()} resamples</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">P5 Terminal Equity</div>
          <div className="kpi-val">{fmtUsd(mc.p5_final_equity)}</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">P50 Median Equity</div>
          <div className="kpi-val" style={{ color: "var(--accent)" }}>
            {fmtUsd(mc.p50_final_equity)}
          </div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">P95 Bullish Equity</div>
          <div className="kpi-val num-pos">{fmtUsd(mc.p95_final_equity)}</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">P95 Tail Drawdown</div>
          <div className="kpi-val num-neg">-{mc.p95_max_drawdown_pct.toFixed(1)}%</div>
          <div className="kpi-sub">P(DD &gt; 20%): {mc.prob_drawdown_gt_20_pct.toFixed(1)}%</div>
        </div>
      </div>

      <div className="card" style={{ padding: 10 }}>
        <div className="card-title">
          <span>Bootstrap Monte Carlo Equity Fan Chart (P5 / P25 / P50 / P75 / P95)</span>
        </div>
        <svg
          viewBox={`0 0 ${w} ${h}`}
          width="100%"
          height={h}
          style={{
            background: isLight ? "#ffffff" : "#090e19",
            borderRadius: 6,
          }}
        >
          <polygon
            points={areaPoly("p95", "p5")}
            fill={isLight ? "rgba(2, 132, 199, 0.14)" : "rgba(56, 189, 248, 0.14)"}
          />
          <polygon
            points={areaPoly("p75", "p25")}
            fill={isLight ? "rgba(2, 132, 199, 0.28)" : "rgba(56, 189, 248, 0.28)"}
          />
          <path
            d={medianLine}
            fill="none"
            stroke={isLight ? "#d97706" : "#f59e0b"}
            strokeWidth="2.3"
          />
        </svg>
      </div>
    </div>
  );
}

export function CorrelationMatrixGrid({
  labels,
  matrix,
}: {
  labels: string[];
  matrix: number[][];
}) {
  const { theme } = useTheme();
  if (labels.length === 0) return null;
  const cellStyle = (c: number) =>
    heatmapCellStyle(c >= 0 ? "accent" : "neg", Math.min(1, Math.abs(c)), theme);
  const shortLabel = (s: string) => (s.length > 16 ? `${s.slice(0, 15)}…` : s);

  return (
    <div className="table-scroll">
      <table className="heatmap-table">
        <thead>
          <tr>
            <th></th>
            {labels.map((l, idx) => (
              <th key={`${l}-${idx}`} title={l} style={{ whiteSpace: "nowrap" }}>
                {shortLabel(l)}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {labels.map((rowLabel, r) => (
            <tr key={`${rowLabel}-${r}`}>
              <td
                className="heatmap-cell"
                title={rowLabel}
                style={{
                  background: "var(--panel)",
                  textAlign: "left",
                  whiteSpace: "nowrap",
                  padding: "5px 8px",
                }}
              >
                {shortLabel(rowLabel)}
              </td>
              {labels.map((_, c) => {
                const val = matrix[r]?.[c] ?? 0;
                return (
                  <td
                    key={c}
                    className="heatmap-cell"
                    style={cellStyle(val)}
                  >
                    {val.toFixed(2)}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function LatencyTelemetryPanel({ report }: { report: LatencyReport }) {
  const maxCount = Math.max(1, ...report.buckets.map((b) => b.count));
  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
      <div className="kpi-grid">
        <div className="kpi-box">
          <div className="kpi-label">P50 Median Latency</div>
          <div className="kpi-val num-pos">{fmtLatencyUs(report.p50_us)}</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">P95 Latency</div>
          <div className="kpi-val">{fmtLatencyUs(report.p95_us)}</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">P99 Tail Latency</div>
          <div
            className="kpi-val"
            style={{ color: report.p99_us < 1000 ? "var(--ok)" : "var(--warn)" }}
          >
            {fmtLatencyUs(report.p99_us)}
          </div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">P99.9 / Max</div>
          <div className="kpi-val" style={{ fontSize: 13 }}>
            {fmtLatencyUs(report.p999_us)} / {fmtLatencyUs(report.max_us)}
          </div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">&lt; 1ms SLA Rate</div>
          <div className="kpi-val num-pos">{report.sub_ms_pct.toFixed(2)}%</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Throughput</div>
          <div className="kpi-val" style={{ color: "var(--accent)" }}>
            {Math.round(report.events_per_sec).toLocaleString()} evt/s
          </div>
          <div className="kpi-sub">Elapsed {report.total_elapsed_ms.toFixed(1)} ms</div>
        </div>
      </div>

      <div className="card" style={{ padding: 12 }}>
        <div className="card-title">
          <span>Per-Event Processing Latency Distribution (Rust Engine)</span>
          <span className="mono muted">{report.sample_count.toLocaleString()} events</span>
        </div>
        {report.buckets.map((b) => {
          const pct = (b.count / maxCount) * 100;
          return (
            <div className="lat-row" key={b.label}>
              <span className="muted">{b.label}</span>
              <div className="lat-bar-track">
                <div className="lat-bar-fill" style={{ width: `${pct}%` }} />
              </div>
              <span style={{ textAlign: "right" }}>{b.count.toLocaleString()}</span>
            </div>
          );
        })}
      </div>
    </div>
  );
}
