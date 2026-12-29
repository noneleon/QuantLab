import {
  AreaSeries,
  CandlestickSeries,
  ColorType,
  createChart,
  createSeriesMarkers,
  LineSeries,
  type IChartApi,
  type ISeriesApi,
  type SeriesMarker,
  type UTCTimestamp,
} from "lightweight-charts";
import { useEffect, useMemo, useRef, type CSSProperties } from "react";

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

export const MAX_DISPLAYED_TRADE_MARKERS = 250;

/**
 * Normalizes nanosecond-timestamped series into strictly ascending `UTCTimestamp` seconds.
 * - For >= 1-second bar datasets, timestamps map cleanly to integer Unix seconds.
 * - For sub-second HFT millisecond/microsecond datasets, fractional `UTCTimestamp` seconds
 *   (with a 1-microsecond monotonic epsilon on exact timestamp collisions) preserve every
 *   intra-second equity swing, drawdown peak, and microstructure plot point without overwriting.
 */
export function toUniqueSecSeries<T extends { ts_ns: number }>(
  points: T[]
): (T & { sec: UTCTimestamp })[] {
  if (points.length === 0) return [];

  const valid = points.filter((pt) => Number.isFinite(pt.ts_ns));
  if (valid.length === 0) return [];

  const sorted = [...valid].sort((a, b) => a.ts_ns - b.ts_ns);

  let hasSubSecond = false;
  for (let i = 0; i < sorted.length; i++) {
    const ts = sorted[i]!.ts_ns;
    if (ts % 1_000_000_000 !== 0) {
      hasSubSecond = true;
      break;
    }
    if (
      i > 0 &&
      Math.floor(ts / 1_000_000_000) === Math.floor(sorted[i - 1]!.ts_ns / 1_000_000_000)
    ) {
      hasSubSecond = true;
      break;
    }
  }

  if (!hasSubSecond) {
    const map = new Map<number, T>();
    for (const pt of sorted) {
      map.set(Math.floor(pt.ts_ns / 1_000_000_000), pt);
    }
    return Array.from(map.entries()).map(([sec, pt]) => ({
      ...pt,
      sec: sec as UTCTimestamp,
    }));
  }

  const out: (T & { sec: UTCTimestamp })[] = [];
  let prevSec = -Infinity;
  for (const pt of sorted) {
    let sec = pt.ts_ns / 1_000_000_000;
    if (sec <= prevSec) {
      sec = prevSec + 1e-6;
    }
    prevSec = sec;
    out.push({ ...pt, sec: sec as UTCTimestamp });
  }
  return out;
}

export function toTupleSecSeries(
  pts: [number, number][]
): { time: UTCTimestamp; value: number }[] {
  const valid = pts.filter(([ts, val]) => Number.isFinite(ts) && Number.isFinite(val));
  if (valid.length === 0) return [];
  const wrapped = valid.map(([ts_ns, value]) => ({ ts_ns, value }));
  return toUniqueSecSeries(wrapped).map((p) => ({ time: p.sec, value: p.value }));
}

function hasFractionalSeconds(times: readonly UTCTimestamp[]): boolean {
  for (let i = 0; i < times.length; i++) {
    const t = Number(times[i]);
    if (!Number.isInteger(t)) return true;
    if (i > 0 && t - Number(times[i - 1]) < 1) return true;
  }
  return false;
}

function formatUtcSubSecondTimestamp(time: unknown): string {
  const sec = Number(time);
  if (!Number.isFinite(sec)) return "";
  const ms = Math.round(sec * 1000);
  const d = new Date(ms);
  const iso = d.toISOString();
  return Number.isInteger(sec)
    ? `${iso.slice(0, 10)} ${iso.slice(11, 19)} UTC`
    : `${iso.slice(0, 10)} ${iso.slice(11, 23)} UTC`;
}

/**
 * Returns theme-aware background and foreground colors for heatmap cells that guarantee
 * WCAG AA (>= 4.5:1, typically >= 7:1) text contrast across all intensity buckets [0, 1].
 */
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
    // Composited over #ffffff with #0f172a foreground (>= 8.5:1 contrast across 0..0.36 alpha)
    const alpha = (0.1 + clamped * 0.26).toFixed(3);
    const bg =
      tone === "pos"
        ? `rgba(16, 185, 129, ${alpha})`
        : tone === "neg"
          ? `rgba(244, 63, 94, ${alpha})`
          : `rgba(14, 165, 233, ${alpha})`;
    return { background: bg, color: "#0f172a" };
  }
  // Composited over #0c1220 with #f8fafc foreground (>= 7.0:1 contrast across 0..0.42 alpha)
  const alpha = (0.12 + clamped * 0.3).toFixed(3);
  const bg =
    tone === "pos"
      ? `rgba(5, 150, 105, ${alpha})`
      : tone === "neg"
        ? `rgba(225, 29, 72, ${alpha})`
        : `rgba(2, 132, 199, ${alpha})`;
  return { background: bg, color: "#f8fafc" };
}

function makeBaseChart(
  el: HTMLElement,
  height: number,
  theme: ThemeMode = "dark",
  subSecond = false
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
    localization: subSecond
      ? {
          timeFormatter: formatUtcSubSecondTimestamp,
        }
      : undefined,
    timeScale: {
      borderColor: isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(148, 163, 184, 0.16)",
      timeVisible: true,
      secondsVisible: subSecond,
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

    const isLight = theme === "light";
    const normalized = toUniqueSecSeries(points);
    const subSec = hasFractionalSeconds(normalized.map((p) => p.sec));
    const chart = makeBaseChart(el, height, theme, subSec);
    const eqSeries = chart.addSeries(AreaSeries, {
      lineColor: isLight ? "#0284c7" : "#38bdf8",
      topColor: isLight ? "rgba(2, 132, 199, 0.22)" : "rgba(56, 189, 248, 0.28)",
      bottomColor: isLight ? "rgba(2, 132, 199, 0.02)" : "rgba(56, 189, 248, 0.01)",
      lineWidth: 2,
      title: "Equity",
    });

    eqSeries.setData(normalized.map((p) => ({ time: p.sec, value: p.equity })));

    const benchPoints = normalized.filter((p) => p.benchmark !== null);
    if (benchPoints.length > 1) {
      const bench = chart.addSeries(LineSeries, {
        color: isLight ? "#d97706" : "#f59e0b",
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
    const isLight = theme === "light";
    const normalized = toUniqueSecSeries(points);
    const subSec = hasFractionalSeconds(normalized.map((p) => p.sec));
    const chart = makeBaseChart(el, height, theme, subSec);
    const ddSeries = chart.addSeries(AreaSeries, {
      lineColor: isLight ? "#dc2626" : "#fb7185",
      topColor: isLight ? "rgba(220, 38, 38, 0.03)" : "rgba(251, 113, 133, 0.03)",
      bottomColor: isLight ? "rgba(220, 38, 38, 0.22)" : "rgba(251, 113, 133, 0.25)",
      lineWidth: 1,
      title: "Drawdown %",
    });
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
    const norm = toUniqueSecSeries(points);
    const subSec = hasFractionalSeconds(norm.map((p) => p.sec));
    const chart = makeBaseChart(el, height, theme, subSec);
    const sh = chart.addSeries(LineSeries, {
      color: theme === "light" ? "#7c3aed" : "#a78bfa",
      lineWidth: 2,
      title: "Rolling Sharpe",
    });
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
  const cappedNotice =
    fills.length > MAX_DISPLAYED_TRADE_MARKERS
      ? `Showing latest ${MAX_DISPLAYED_TRADE_MARKERS} of ${fills.length.toLocaleString()} fill markers`
      : null;

  useEffect(() => {
    const el = ref.current;
    if (!el || bars.length === 0) return;

    const upCol = theme === "light" ? "#059669" : "#10b981";
    const dnCol = theme === "light" ? "#dc2626" : "#fb7185";
    const normalized = toUniqueSecSeries(bars);
    const subSec = hasFractionalSeconds(normalized.map((b) => b.sec));
    const chart = makeBaseChart(el, height, theme, subSec);
    const candle = chart.addSeries(CandlestickSeries, {
      upColor: upCol,
      downColor: dnCol,
      borderVisible: false,
      wickUpColor: upCol,
      wickDownColor: dnCol,
    });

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

      const displayedFills =
        fills.length > MAX_DISPLAYED_TRADE_MARKERS
          ? fills.slice(-MAX_DISPLAYED_TRADE_MARKERS)
          : fills;

      const markers: SeriesMarker<UTCTimestamp>[] = displayedFills
        .map(
          (f): SeriesMarker<UTCTimestamp> => ({
            time: nearestBarTime(f.ts_ns / 1_000_000_000),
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
    <div style={{ width: "100%" }}>
      {cappedNotice && (
        <div
          style={{
            display: "flex",
            justifyContent: "flex-end",
            marginBottom: 4,
          }}
        >
          <span className="badge badge-warn">{cappedNotice}</span>
        </div>
      )}
      <div
        ref={ref}
        style={{ width: "100%", height, borderRadius: 8, overflow: "hidden" }}
      />
    </div>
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
    const prepared = seriesList.map((item) => ({
      label: item.label,
      data: toTupleSecSeries(item.points),
    }));
    const subSec = prepared.some((s) => hasFractionalSeconds(s.data.map((d) => d.time)));
    const chart = makeBaseChart(el, height, theme, subSec);
    prepared.forEach((item, idx) => {
      const s = chart.addSeries(LineSeries, {
        color: SERIES_COLORS[idx % SERIES_COLORS.length],
        lineWidth: 2,
        title: item.label,
      });
      s.setData(item.data);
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

    const bySeries = new Map<string, PlotPoint[]>();
    for (const pt of points) {
      const arr = bySeries.get(pt.series) ?? [];
      arr.push(pt);
      bySeries.set(pt.series, arr);
    }

    const prepared = Array.from(bySeries.entries()).map(([seriesName, pts]) => ({
      seriesName,
      norm: toUniqueSecSeries(pts),
    }));
    const subSec = prepared.some((s) => hasFractionalSeconds(s.norm.map((p) => p.sec)));
    const chart = makeBaseChart(el, height, theme, subSec);

    let colorIdx = 0;
    for (const { seriesName, norm } of prepared) {
      const s = chart.addSeries(LineSeries, {
        color: SERIES_COLORS[colorIdx % SERIES_COLORS.length],
        lineWidth: 2,
        title: seriesName,
      });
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
      const prepared = seriesList.map((item) => ({
        label: item.label,
        norm: toUniqueSecSeries(item.points),
      }));
      const subSec = prepared.some((s) => hasFractionalSeconds(s.norm.map((p) => p.sec)));
      const chart = makeBaseChart(el, height, theme, subSec);
      prepared.forEach((item, idx) => {
        const s = chart.addSeries(LineSeries, {
          color: SERIES_COLORS[idx % SERIES_COLORS.length],
          lineWidth: 2,
          title: item.label,
        });
        s.setData(item.norm.map((p) => ({ time: p.sec, value: p.equity })));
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
  const bundleRef = useRef<{
    chart: IChartApi;
    pxSeries: ISeriesApi<"Line">;
    eqSeries: ISeriesApi<"Area">;
  } | null>(null);
  const streamStateRef = useRef<{
    firstTs: number;
    lastTs: number;
    count: number;
    initialized: boolean;
  }>({
    firstTs: -Infinity,
    lastTs: -Infinity,
    count: 0,
    initialized: false,
  });

  // Mount chart instance ONCE per [height, theme]; never destroy/recreate on 1 Hz history ticks.
  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const isLight = theme === "light";
    const chart = makeBaseChart(el, height, theme, true);
    chart.applyOptions({
      timeScale: { timeVisible: true, secondsVisible: true },
      leftPriceScale: {
        visible: true,
        borderColor: isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(148, 163, 184, 0.16)",
      },
    });

    const pxSeries = chart.addSeries(LineSeries, {
      color: isLight ? "#d97706" : "#f59e0b",
      lineWidth: 2,
      priceScaleId: "left",
      title: "Price",
    });
    const eqSeries = chart.addSeries(AreaSeries, {
      lineColor: isLight ? "#0284c7" : "#38bdf8",
      topColor: isLight ? "rgba(2, 132, 199, 0.22)" : "rgba(56, 189, 248, 0.24)",
      bottomColor: isLight ? "rgba(2, 132, 199, 0.02)" : "rgba(56, 189, 248, 0.01)",
      lineWidth: 2,
      priceScaleId: "right",
      title: "Equity",
    });

    bundleRef.current = { chart, pxSeries, eqSeries };
    streamStateRef.current = {
      firstTs: -Infinity,
      lastTs: -Infinity,
      count: 0,
      initialized: false,
    };

    const ro = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      bundleRef.current = null;
      chart.remove();
    };
  }, [height, theme]);

  // Incrementally push incoming ticks via series.update(...) while preserving user zoom/pan.
  useEffect(() => {
    const bundle = bundleRef.current;
    if (!bundle) return;
    const { chart, pxSeries, eqSeries } = bundle;

    if (history.length < 2) {
      if (streamStateRef.current.initialized) {
        pxSeries.setData([]);
        eqSeries.setData([]);
        streamStateRef.current = {
          firstTs: -Infinity,
          lastTs: -Infinity,
          count: 0,
          initialized: false,
        };
      }
      return;
    }

    const dedup = new Map<number, { price: number; equity: number }>();
    for (const h of history) {
      if (Number.isFinite(h.ts_sec) && Number.isFinite(h.price) && Number.isFinite(h.equity)) {
        dedup.set(h.ts_sec, { price: h.price, equity: h.equity });
      }
    }
    const sorted = Array.from(dedup.entries()).sort((a, b) => a[0] - b[0]);
    if (sorted.length < 2) return;

    const firstTs = sorted[0]![0];
    const lastTs = sorted[sorted.length - 1]![0];
    const st = streamStateRef.current;

    const canIncrementalUpdate =
      st.initialized &&
      sorted.length >= st.count &&
      firstTs >= st.firstTs &&
      lastTs >= st.lastTs;

    if (canIncrementalUpdate) {
      for (let i = Math.max(0, st.count - 1); i < sorted.length; i++) {
        const [t, v] = sorted[i]!;
        if (t >= st.lastTs) {
          pxSeries.update({ time: t as UTCTimestamp, value: v.price });
          eqSeries.update({ time: t as UTCTimestamp, value: v.equity });
        }
      }
      streamStateRef.current = {
        firstTs,
        lastTs,
        count: sorted.length,
        initialized: true,
      };
    } else {
      pxSeries.setData(sorted.map(([t, v]) => ({ time: t as UTCTimestamp, value: v.price })));
      eqSeries.setData(sorted.map(([t, v]) => ({ time: t as UTCTimestamp, value: v.equity })));
      chart.timeScale().fitContent();
      streamStateRef.current = {
        firstTs,
        lastTs,
        count: sorted.length,
        initialized: true,
      };
    }
  }, [history, height, theme]);

  return (
    <div style={{ position: "relative", width: "100%", height }}>
      <div
        ref={ref}
        style={{
          width: "100%",
          height,
          borderRadius: 8,
          overflow: "hidden",
          visibility: history.length < 2 ? "hidden" : "visible",
        }}
      />
      {history.length < 2 && (
        <div
          className="muted"
          style={{
            position: "absolute",
            inset: 0,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            fontSize: 12,
            textAlign: "center",
            padding: "0 12px",
          }}
        >
          Waiting for live market ticks to plot dual-axis Price &amp; Equity stream...
        </div>
      )}
    </div>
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
