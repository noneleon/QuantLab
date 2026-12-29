import { describe, expect, it } from "vitest";

import { heatmapCellStyle, toTupleSecSeries, toUniqueSecSeries } from "./Charts";

function parseRgba(raw: string): [number, number, number, number] {
  const m = raw.match(
    /rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)(?:\s*,\s*([0-9.]+))?\s*\)/i
  );
  if (!m) throw new Error(`Unable to parse color: ${raw}`);
  return [
    Number(m[1]),
    Number(m[2]),
    Number(m[3]),
    m[4] !== undefined ? Number(m[4]) : 1,
  ];
}

function parseHex(hex: string): [number, number, number] {
  const clean = hex.replace("#", "");
  return [
    parseInt(clean.slice(0, 2), 16),
    parseInt(clean.slice(2, 4), 16),
    parseInt(clean.slice(4, 6), 16),
  ];
}

function compositeOver(
  fgRgba: [number, number, number, number],
  bgRgb: [number, number, number]
): [number, number, number] {
  const a = fgRgba[3];
  return [
    fgRgba[0] * a + bgRgb[0] * (1 - a),
    fgRgba[1] * a + bgRgb[1] * (1 - a),
    fgRgba[2] * a + bgRgb[2] * (1 - a),
  ];
}

function relativeLuminance([r, g, b]: [number, number, number]): number {
  const chan = (c: number) => {
    const s = c / 255;
    return s <= 0.03928 ? s / 12.92 : Math.pow((s + 0.055) / 1.055, 2.4);
  };
  return 0.2126 * chan(r) + 0.7152 * chan(g) + 0.0722 * chan(b);
}

function contrastRatio(rgb1: [number, number, number], rgb2: [number, number, number]): number {
  const l1 = relativeLuminance(rgb1);
  const l2 = relativeLuminance(rgb2);
  const lighter = Math.max(l1, l2);
  const darker = Math.min(l1, l2);
  return (lighter + 0.05) / (darker + 0.05);
}

describe("Charts sub-second HFT timestamp preservation & WCAG contrast", () => {
  it("maps >=1s bar datasets to integer Unix seconds", () => {
    const pts = [
      { ts_ns: 1_700_000_060_000_000_000, equity: 101_000 },
      { ts_ns: 1_700_000_000_000_000_000, equity: 100_000 },
      { ts_ns: 1_700_000_120_000_000_000, equity: 102_500 },
    ];
    const out = toUniqueSecSeries(pts);
    expect(out.map((p) => Number(p.sec))).toEqual([
      1_700_000_000,
      1_700_000_060,
      1_700_000_120,
    ]);
    expect(out.map((p) => p.equity)).toEqual([100_000, 101_000, 102_500]);
  });

  it("preserves intra-second millisecond/microsecond HFT spikes without integer-second overwriting", () => {
    const baseNs = 1_700_000_000_000_000_000;
    const hftPoints = [
      { ts_ns: baseNs + 10_000_000, equity: 100_000, drawdown_pct: 0.0 },
      { ts_ns: baseNs + 35_000_000, equity: 96_200, drawdown_pct: 3.8 }, // Intra-second flash drawdown spike!
      { ts_ns: baseNs + 35_000_000, equity: 96_500, drawdown_pct: 3.5 }, // Exact nanosecond collision
      { ts_ns: baseNs + 80_000_000, equity: 100_400, drawdown_pct: 0.0 },
    ];

    const series = toUniqueSecSeries(hftPoints);
    expect(series).toHaveLength(4);
    for (let i = 1; i < series.length; i++) {
      expect(Number(series[i]!.sec)).toBeGreaterThan(Number(series[i - 1]!.sec));
    }
    // Flash drawdown spike at +35ms is preserved instead of overwritten by +80ms recovery
    expect(Math.max(...series.map((p) => p.drawdown_pct))).toBe(3.8);
  });

  it("filters non-finite tuples in toTupleSecSeries", () => {
    const res = toTupleSecSeries([
      [1_700_000_000_000_000_000, 1.25],
      [1_700_000_001_000_000_000, Number.NaN],
      [1_700_000_002_000_000_000, 2.5],
    ]);
    expect(res).toHaveLength(2);
    expect(res[0]?.value).toBe(1.25);
    expect(res[1]?.value).toBe(2.5);
  });

  it("guarantees WCAG AA (>= 4.5:1) contrast across all heatmap tones and intensities in Light and Dark themes", () => {
    const tones = ["pos", "neg", "accent"] as const;
    const intensities = [0, 0.25, 0.5, 0.75, 1];
    const lightSurface = parseHex("#ffffff");
    const darkSurface = parseHex("#0c1220");

    for (const tone of tones) {
      for (const intensity of intensities) {
        const lightStyle = heatmapCellStyle(tone, intensity, "light");
        const lightBg = compositeOver(parseRgba(String(lightStyle.background)), lightSurface);
        const lightFg = parseHex(String(lightStyle.color));
        expect(contrastRatio(lightFg, lightBg)).toBeGreaterThanOrEqual(4.5);

        const darkStyle = heatmapCellStyle(tone, intensity, "dark");
        const darkBg = compositeOver(parseRgba(String(darkStyle.background)), darkSurface);
        const darkFg = parseHex(String(darkStyle.color));
        expect(contrastRatio(darkFg, darkBg)).toBeGreaterThanOrEqual(4.5);
      }
    }
  });
});
