import {
  AreaSeries,
  CandlestickSeries,
  ColorType,
  createChart,
  createSeriesMarkers,
  LineSeries,
  type IChartApi,
  type SeriesMarker,
  type UTCTimestamp,
} from "lightweight-charts";
import { useEffect, useMemo, useRef } from "react";

import {
  fmtLatencyUs,
  fmtPct,
  fmtUsd,
  type Bar,
  type EquityPoint,
  type Fill,
  type LatencyReport,
  type MonthlyReturnCell,
  type MonteCarloResult,
  type PlotPoint,
  type RollingMetricPoint,
  type RoundTripTrade,
} from "../api";
import { useTheme, type ThemeMode } from "../theme";

function toUniqueSecSeries<T extends { ts_ns: number }>(
  points: T[]
): (T & { sec: UTCTimestamp })[] {
  const map = new Map<number, T>();
  for (const pt of points) {
    const sec = Math.floor(pt.ts_ns / 1_000_000_000);
    map.set(sec, pt);
  }
  return Array.from(map.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([sec, pt]) => ({ ...pt, sec: sec as UTCTimestamp }));
}

function toTupleSecSeries(pts: [number, number][]): { time: UTCTimestamp; value: number }[] {
  const map = new Map<number, number>();
  for (const [ts, val] of pts) {
    if (Number.isFinite(val)) {
      map.set(Math.floor(ts / 1_000_000_000), val);
    }
  }
  return Array.from(map.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([sec, value]) => ({ time: sec as UTCTimestamp, value }));
}

function makeBaseChart(
  el: HTMLElement,
  height: number,
  theme: ThemeMode = "dark"
): IChartApi {
  const isLight = theme === "light";
  return createChart(el, {
    width: el.clientWidth || 500,
    height,
    layout: {
      background: {
        type: ColorType.Solid,
        color: isLight ? "#ffffff" : "#090e19",
      },
      textColor: isLight ? "#475569" : "#8b9bb4",
      fontFamily: "JetBrains Mono, Consolas, monospace",
      fontSize: 11,
    },
    grid: {
      vertLines: { color: isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(148, 163, 184, 0.07)" },
      horzLines: { color: isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(148, 163, 184, 0.07)" },
    },
    rightPriceScale: {
      borderColor: isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(148, 163, 184, 0.16)",
    },
    timeScale: {
      borderColor: isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(148, 163, 184, 0.16)",
      timeVisible: true,
      secondsVisible: false,
    },
    crosshair: { mode: 0 },
  });
}

const SERIES_COLORS = [
  "#0284c7",
  "#f59e0b",
  "#10b981",
  "#8b5cf6",
  "#e11d48",
  "#14b8a6",
  "#ec4899",
];

export function EquityDrawdownChart({
  points,
  height = 230,
}: {
  points: EquityPoint[];
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || points.length === 0) return;

    const lineCol = theme === "light" ? "#0284c7" : "#38bdf8";
    const chart = makeBaseChart(el, height, theme);
    const eqSeries = chart.addSeries(AreaSeries, {
      lineColor: lineCol,
      topColor: theme === "light" ? "rgba(2, 132, 199, 0.22)" : "rgba(56, 189, 248, 0.28)",
      bottomColor: "rgba(56, 189, 248, 0.01)",
      lineWidth: 2,
      title: "Equity",
    });

    const normalized = toUniqueSecSeries(points);
    eqSeries.setData(normalized.map((p) => ({ time: p.sec, value: p.equity })));

    const benchPoints = normalized.filter((p) => p.benchmark !== null);
    if (benchPoints.length > 1) {
      const bench = chart.addSeries(LineSeries, {
        color: theme === "light" ? "#d97706" : "#f59e0b",
        lineWidth: 1,
        lineStyle: 2,
        title: "Benchmark",
      });
      bench.setData(
        benchPoints.map((p) => ({ time: p.sec, value: p.benchmark as number }))
      );
    }

    chart.timeScale().fitContent();
    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [points, height, theme]);

  return (
    <div
      ref={ref}
      style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
    />
  );
}

export function DrawdownChart({
  points,
  height = 120,
}: {
  points: EquityPoint[];
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || points.length === 0) return;
    const chart = makeBaseChart(el, height, theme);
    const ddSeries = chart.addSeries(AreaSeries, {
      lineColor: theme === "light" ? "#dc2626" : "#fb7185",
      topColor: "rgba(251, 113, 133, 0.03)",
      bottomColor: "rgba(251, 113, 133, 0.25)",
      lineWidth: 1,
      title: "Drawdown %",
    });
    const normalized = toUniqueSecSeries(points);
    ddSeries.setData(
      normalized.map((p) => ({ time: p.sec, value: -p.drawdown_pct }))
    );
    chart.timeScale().fitContent();
    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [points, height, theme]);

  return (
    <div
      ref={ref}
      style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
    />
  );
}

export function RollingSharpeChart({
  points,
  height = 135,
}: {
  points: RollingMetricPoint[];
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || points.length === 0) return;
    const chart = makeBaseChart(el, height, theme);
    const sh = chart.addSeries(LineSeries, {
      color: theme === "light" ? "#7c3aed" : "#a78bfa",
      lineWidth: 2,
      title: "Rolling Sharpe",
    });
    const norm = toUniqueSecSeries(points);
    sh.setData(norm.map((p) => ({ time: p.sec, value: p.rolling_sharpe })));
    chart.timeScale().fitContent();
    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [points, height, theme]);

  return (
    <div
      ref={ref}
      style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
    />
  );
}

export function CandlestickTradesChart({
  bars,
  fills,
  overlays = [],
  height = 290,
}: {
  bars: Bar[];
  fills: Fill[];
  overlays?: { label: string; points: [number, number][] }[];
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || bars.length === 0) return;

    const upCol = theme === "light" ? "#059669" : "#10b981";
    const dnCol = theme === "light" ? "#dc2626" : "#fb7185";
    const chart = makeBaseChart(el, height, theme);
    const candle = chart.addSeries(CandlestickSeries, {
      upColor: upCol,
      downColor: dnCol,
      borderVisible: false,
      wickUpColor: upCol,
      wickDownColor: dnCol,
    });

    const normalized = toUniqueSecSeries(bars);
    candle.setData(
      normalized.map((b) => ({
        time: b.sec,
        open: b.open,
        high: b.high,
        low: b.low,
        close: b.close,
      }))
    );

    overlays.forEach((ov, idx) => {
      const s = chart.addSeries(LineSeries, {
        color: SERIES_COLORS[idx % SERIES_COLORS.length],
        lineWidth: 2,
        title: ov.label,
      });
      s.setData(toTupleSecSeries(ov.points));
    });

    if (fills.length > 0 && normalized.length > 0) {
      const barTimes = normalized.map((b) => Number(b.sec));
      const nearestBarTime = (sec: number): UTCTimestamp => {
        let best = barTimes[0] ?? sec;
        let lo = 0;
        let hi = barTimes.length - 1;
        while (lo <= hi) {
          const mid = (lo + hi) >> 1;
          const v = barTimes[mid] ?? best;
          if (Math.abs(v - sec) < Math.abs(best - sec)) best = v;
          if (v < sec) lo = mid + 1;
          else hi = mid - 1;
        }
        return best as UTCTimestamp;
      };

      const markers: SeriesMarker<UTCTimestamp>[] = fills
        .slice(0, 250)
        .map(
          (f): SeriesMarker<UTCTimestamp> => ({
            time: nearestBarTime(Math.floor(f.ts_ns / 1_000_000_000)),
            position: f.side === "buy" ? "belowBar" : "aboveBar",
            color: f.side === "buy" ? upCol : dnCol,
            shape: f.side === "buy" ? "arrowUp" : "arrowDown",
            text: f.side === "buy" ? "B" : "S",
          })
        )
        .sort((a, b) => Number(a.time) - Number(b.time));

      createSeriesMarkers(candle, markers);
    }

    chart.timeScale().fitContent();
    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [bars, fills, overlays, height, theme]);

  return (
    <div
      ref={ref}
      style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
    />
  );
}

export function TupleLineChart({
  seriesList,
  height = 200,
}: {
  seriesList: { label: string; points: [number, number][] }[];
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || seriesList.length === 0) return;
    const chart = makeBaseChart(el, height, theme);
    seriesList.forEach((item, idx) => {
      const s = chart.addSeries(LineSeries, {
        color: SERIES_COLORS[idx % SERIES_COLORS.length],
        lineWidth: 2,
        title: item.label,
      });
      s.setData(toTupleSecSeries(item.points));
    });
    chart.timeScale().fitContent();
    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [seriesList, height, theme]);

  return (
    <div
      ref={ref}
      style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
    />
  );
}

export function CustomPlotChart({
  title,
  points,
  height = 190,
}: {
  title: string;
  points: PlotPoint[];
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || points.length === 0) return;

    const chart = makeBaseChart(el, height, theme);
    const bySeries = new Map<string, PlotPoint[]>();
    for (const pt of points) {
      const arr = bySeries.get(pt.series) ?? [];
      arr.push(pt);
      bySeries.set(pt.series, arr);
    }

    let colorIdx = 0;
    for (const [seriesName, pts] of bySeries.entries()) {
      const s = chart.addSeries(LineSeries, {
        color: SERIES_COLORS[colorIdx % SERIES_COLORS.length],
        lineWidth: 2,
        title: seriesName,
      });
      const norm = toUniqueSecSeries(pts);
      s.setData(norm.map((p) => ({ time: p.sec, value: p.value })));
      colorIdx += 1;
    }

    chart.timeScale().fitContent();
    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [points, height, theme]);

  return (
    <div className="card" style={{ padding: 10 }}>
      <div className="card-title" style={{ marginBottom: 6 }}>
        <span>{title}</span>
      </div>
      <div
        ref={ref}
        style={{ width: "100%", height, borderRadius: 6, overflow: "hidden" }}
      />
    </div>
  );
}

export function MultiEquityCompareChart({
  seriesList,
  mode = "normalized",
  height = 250,
}: {
  seriesList: { label: string; points: EquityPoint[] }[];
  mode?: "normalized" | "calendar";
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || seriesList.length === 0) return;

    if (mode === "calendar") {
      const chart = makeBaseChart(el, height, theme);
      seriesList.forEach((item, idx) => {
        const s = chart.addSeries(LineSeries, {
          color: SERIES_COLORS[idx % SERIES_COLORS.length],
          lineWidth: 2,
          title: item.label,
        });
        const norm = toUniqueSecSeries(item.points);
        s.setData(norm.map((p) => ({ time: p.sec, value: p.equity })));
      });
      chart.timeScale().fitContent();
      const ro = new ResizeObserver(() => {
        if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
      });
      ro.observe(el);
      return () => {
        ro.disconnect();
        chart.remove();
      };
    }

    // Normalized progress mode (0%..100% progress, cumulative return %):
    // Aligns strategies tested on different datasets, years, or resolutions (Daily vs 1m vs Tick)
    const STEPS = 200;
    const BASE_SEC = 1704067200; // 2024-01-01 UTC anchor
    const chart = makeBaseChart(el, height, theme);
    chart.applyOptions({
      timeScale: {
        timeVisible: false,
        tickMarkFormatter: (time: unknown) => {
          const pct = Math.round(((Number(time) - BASE_SEC) / (STEPS * 86400)) * 100);
          return `${Math.max(0, Math.min(100, pct))}%`;
        },
      },
    });

    seriesList.forEach((item, idx) => {
      if (item.points.length === 0) return;
      const baseEq = item.points[0]?.equity || 100000;
      const s = chart.addSeries(LineSeries, {
        color: SERIES_COLORS[idx % SERIES_COLORS.length],
        lineWidth: 2,
        title: `${item.label} (%)`,
      });
      const n = item.points.length;
      const data: { time: UTCTimestamp; value: number }[] = [];
      for (let step = 0; step <= STEPS; step++) {
        const srcIdx = Math.min(n - 1, Math.round((step / STEPS) * (n - 1)));
        const eq = item.points[srcIdx]?.equity ?? baseEq;
        const retPct = baseEq > 0 ? ((eq - baseEq) / baseEq) * 100 : 0;
        data.push({
          time: (BASE_SEC + step * 86400) as UTCTimestamp,
          value: retPct,
        });
      }
      s.setData(data);
    });

    chart.timeScale().fitContent();
    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [seriesList, mode, height, theme]);

  return (
    <div
      ref={ref}
      style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
    />
  );
}

export function LivePaperMiniChart({
  history,
  height = 175,
}: {
  history: { ts_sec: number; price: number; equity: number }[];
  height?: number;
}) {
  const { theme } = useTheme();
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const el = ref.current;
    if (!el || history.length < 2) return;
    const chart = makeBaseChart(el, height, theme);
    chart.applyOptions({
      timeScale: { timeVisible: true, secondsVisible: true },
      leftPriceScale: {
        visible: true,
        borderColor: theme === "light" ? "rgba(15, 23, 42, 0.14)" : "rgba(148, 163, 184, 0.16)",
      },
    });

    const pxSeries = chart.addSeries(LineSeries, {
      color: theme === "light" ? "#d97706" : "#f59e0b",
      lineWidth: 2,
      priceScaleId: "left",
      title: "Price",
    });
    const eqSeries = chart.addSeries(AreaSeries, {
      lineColor: theme === "light" ? "#0284c7" : "#38bdf8",
      topColor: "rgba(56, 189, 248, 0.22)",
      bottomColor: "rgba(56, 189, 248, 0.01)",
      lineWidth: 2,
      priceScaleId: "right",
      title: "Equity",
    });

    const dedup = new Map<number, { price: number; equity: number }>();
    for (const h of history) {
      dedup.set(h.ts_sec, { price: h.price, equity: h.equity });
    }
    const sorted = Array.from(dedup.entries()).sort((a, b) => a[0] - b[0]);
    pxSeries.setData(sorted.map(([t, v]) => ({ time: t as UTCTimestamp, value: v.price })));
    eqSeries.setData(sorted.map(([t, v]) => ({ time: t as UTCTimestamp, value: v.equity })));
    chart.timeScale().fitContent();

    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [history, height, theme]);

  if (history.length < 2) {
    return (
      <div
        className="muted"
        style={{
          height,
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          fontSize: 12,
        }}
      >
        Waiting for live market ticks to plot dual-axis Price &amp; Equity stream...
      </div>
    );
  }

  return (
    <div
      ref={ref}
      style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
    />
  );
}

export function TradePnlDistributionChart({
  roundTrips,
  totalFees,
  totalSlippage,
  netProfit,
  avgDurationSecs,
}: {
  roundTrips: RoundTripTrade[];
  totalFees: number;
  totalSlippage: number;
  netProfit: number;
  avgDurationSecs: number;
}) {
  const bins = useMemo(() => {
    if (roundTrips.length < 2) return [];
    const vals = roundTrips.map((r) => r.return_pct);
    const minV = Math.min(...vals);
    const maxV = Math.max(...vals);
    if (Math.abs(maxV - minV) < 1e-9) {
      return [{ label: fmtPct(minV, 2), center: minV, count: vals.length }];
    }
    const B = Math.min(14, Math.max(6, Math.round(Math.sqrt(vals.length) * 1.6)));
    const step = (maxV - minV) / B;
    const counts = Array<number>(B).fill(0);
    for (const v of vals) {
      const idx = Math.min(B - 1, Math.max(0, Math.floor((v - minV) / step)));
      counts[idx] = (counts[idx] ?? 0) + 1;
    }
    return counts.map((count, i) => {
      const center = minV + (i + 0.5) * step;
      return { label: fmtPct(center, 1), center, count };
    });
  }, [roundTrips]);

  const grossClosedPnl = useMemo(
    () => roundTrips.reduce((acc, r) => acc + r.gross_pnl, 0),
    [roundTrips]
  );

  const fmtDur = (s: number) => {
    if (!s || s <= 0) return "—";
    if (s < 60) return `${s.toFixed(1)}s`;
    if (s < 3600) return `${(s / 60).toFixed(1)}m`;
    if (s < 86400) return `${(s / 3600).toFixed(1)}h`;
    return `${(s / 86400).toFixed(1)}d`;
  };

  const maxCount = Math.max(1, ...bins.map((b) => b.count));

  return (
    <div className="card" style={{ padding: 10 }}>
      <div className="card-title" style={{ marginBottom: 8 }}>
        <span>Round-Trip Attribution &amp; Return Distribution (Gross vs Friction vs Net)</span>
        <span className="mono muted">Avg Holding {fmtDur(avgDurationSecs)}</span>
      </div>
      <div className="kpi-grid" style={{ marginBottom: bins.length > 0 ? 10 : 0 }}>
        <div className="kpi-box">
          <div className="kpi-label">Closed Gross PnL</div>
          <div className={`kpi-val ${grossClosedPnl >= 0 ? "num-pos" : "num-neg"}`}>
            {fmtUsd(grossClosedPnl)}
          </div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Total Commissions</div>
          <div className="kpi-val num-neg">-{fmtUsd(totalFees)}</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Slippage &amp; Spread</div>
          <div className="kpi-val num-neg">-{fmtUsd(totalSlippage)}</div>
        </div>
        <div className="kpi-box">
          <div className="kpi-label">Total Net Profit</div>
          <div className={`kpi-val ${netProfit >= 0 ? "num-pos" : "num-neg"}`}>
            {fmtUsd(netProfit)}
          </div>
        </div>
      </div>

      {bins.length > 1 && (
        <div
          style={{
            display: "flex",
            alignItems: "flex-end",
            gap: 4,
            height: 76,
            padding: "8px 4px 0",
            borderTop: "1px solid var(--border)",
          }}
        >
          {bins.map((b, idx) => {
            const hPct = Math.max(5, (b.count / maxCount) * 100);
            return (
              <div
                key={idx}
                title={`${b.label}: ${b.count} round-trips`}
                style={{
                  flex: 1,
                  display: "flex",
                  flexDirection: "column",
                  alignItems: "center",
                  height: "100%",
                  justifyContent: "flex-end",
                  gap: 3,
                }}
              >
                <div
                  style={{
                    width: "100%",
                    height: `${hPct}%`,
                    borderRadius: "3px 3px 0 0",
                    background: b.center >= 0 ? "var(--ok)" : "var(--bad)",
                    opacity: 0.85,
                  }}
                />
                <span className="mono muted" style={{ fontSize: 9, whiteSpace: "nowrap" }}>
                  {b.label}
                </span>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

export function MonthlyReturnsHeatmap({ cells }: { cells: MonthlyReturnCell[] }) {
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

  const cellBg = (val: number | null) => {
    if (val === null) return "var(--bg-subtle)";
    const intensity = Math.min(0.48, Math.abs(val) / 14);
    return val >= 0
      ? `rgba(16, 185, 129, ${0.12 + intensity})`
      : `rgba(244, 63, 94, ${0.12 + intensity})`;
  };

  return (
    <div style={{ overflowX: "auto" }}>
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
                    style={{
                      background: cellBg(v),
                      color: v === null ? "var(--muted)" : "var(--text)",
                    }}
                  >
                    {v === null ? "—" : `${v >= 0 ? "+" : ""}${v.toFixed(1)}%`}
                  </td>
                ))}
                <td
                  className="heatmap-cell"
                  style={{
                    background: cellBg(ytdPct),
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
  if (labels.length === 0) return null;
  const bg = (c: number) => {
    const a = Math.min(0.55, Math.abs(c) * 0.55);
    return c >= 0
      ? `rgba(2, 132, 199, ${a})`
      : `rgba(244, 63, 94, ${a})`;
  };
  const shortLabel = (s: string) => (s.length > 16 ? `${s.slice(0, 15)}…` : s);

  return (
    <div style={{ overflowX: "auto" }}>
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
                    style={{ background: bg(val) }}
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
