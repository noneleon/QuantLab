import { useCallback, useEffect, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";

import {
  api,
  fmtPct,
  type DatasetInfo,
  type IndicatorDescriptor,
  type ResearchReport,
} from "../api";
import {
  CandlestickTradesChart,
  CorrelationMatrixGrid,
  TupleLineChart,
} from "../components/Charts";
import { IconCode, IconPlay, IconPlus } from "../components/Icons";
import { useToast } from "../components/Toast";

interface ResearchIndSpec {
  id: string;
  code: string;
  label: string;
  period: number;
  param2: number;
}

const PRESET_INDICATORS: ResearchIndSpec[] = [
  { id: "bb:20:2", code: "bb", label: "Bollinger(20, 2.0)", period: 20, param2: 2.0 },
  { id: "ema:20:0", code: "ema", label: "EMA(20)", period: 20, param2: 0 },
  { id: "dema:14:0", code: "dema", label: "DEMA(14)", period: 14, param2: 0 },
  { id: "donchian:20:0", code: "donchian", label: "Donchian(20)", period: 20, param2: 0 },
  { id: "keltner:20:1.5", code: "keltner", label: "Keltner(20, 1.5)", period: 20, param2: 1.5 },
  { id: "rsi:14:0", code: "rsi", label: "RSI(14)", period: 14, param2: 0 },
  { id: "macd:12:0", code: "macd", label: "MACD(12,26,9)", period: 12, param2: 0 },
  { id: "adx:14:0", code: "adx", label: "ADX(14)", period: 14, param2: 0 },
  { id: "zscore:30:0", code: "zscore", label: "Z-Score(30)", period: 30, param2: 0 },
  { id: "atr:14:0", code: "atr", label: "ATR(14)", period: 14, param2: 0 },
];

function buildRhaiCallForSpec(spec: ResearchIndSpec): string {
  switch (spec.code) {
    case "bb":
      return `ctx.bb(sym, ${spec.period}, ${spec.param2 || 2.0})`;
    case "keltner":
      return `ctx.keltner(sym, ${spec.period}, ${spec.param2 || 1.5})`;
    case "stoch":
      return `ctx.stoch(sym, ${spec.period}, ${Math.max(1, Math.round(spec.param2 || 3))})`;
    case "macd":
      return `ctx.macd(sym, ${spec.period}, 26, 9)`;
    case "vwap":
      return `ctx.vwap(sym)`;
    case "obv":
      return `ctx.obv(sym)`;
    default:
      return `ctx.${spec.code}(sym, ${spec.period})`;
  }
}

export function ResearchPage() {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const { notify } = useToast();

  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [catalogInds, setCatalogInds] = useState<IndicatorDescriptor[]>([]);
  const [dataset, setDataset] = useState(searchParams.get("dataset") ?? "synth-spy-1m");
  const [symbol, setSymbol] = useState("");
  const [activeSpecs, setActiveSpecs] = useState<ResearchIndSpec[]>([
    PRESET_INDICATORS[0]!,
    PRESET_INDICATORS[5]!,
    PRESET_INDICATORS[8]!,
  ]);
  const [report, setReport] = useState<ResearchReport | null>(null);
  const [loading, setLoading] = useState(false);

  const [customKind, setCustomKind] = useState("sma");
  const [customPeriod, setCustomPeriod] = useState(50);
  const [customParam2, setCustomParam2] = useState(2.0);

  const reqSeqRef = useRef(0);

  const runAnalysis = useCallback(
    async (dsName: string, sym: string | undefined, specs: ResearchIndSpec[]) => {
      const seq = ++reqSeqRef.current;
      setLoading(true);
      try {
        const rep = await api.runResearch({
          dataset: dsName,
          primary_symbol: sym || undefined,
          indicators: specs.map((s) => ({
            kind: s.code,
            period: s.period,
            param2: s.param2,
          })),
        });
        if (seq !== reqSeqRef.current) return;
        setReport(rep);
        setSymbol(rep.primary_symbol);
        if (rep.catalog_indicators?.length > 0) {
          setCatalogInds(rep.catalog_indicators);
        }
      } catch (e) {
        if (seq === reqSeqRef.current) {
          notify((e as Error).message, "err");
        }
      } finally {
        if (seq === reqSeqRef.current) {
          setLoading(false);
        }
      }
    },
    [notify]
  );

  useEffect(() => {
    Promise.all([api.listDatasets(), api.indicators()])
      .then(([list, inds]) => {
        setDatasets(list);
        setCatalogInds(inds);
        const initial = searchParams.get("dataset") ?? list[0]?.name ?? "synth-spy-1m";
        setDataset(initial);
        void runAnalysis(initial, undefined, activeSpecs);
      })
      .catch((e: Error) => notify(e.message, "err"));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const togglePreset = (preset: ResearchIndSpec) => {
    const exists = activeSpecs.some((s) => s.id === preset.id);
    const next = exists
      ? activeSpecs.filter((s) => s.id !== preset.id)
      : [...activeSpecs, preset];
    setActiveSpecs(next);
    void runAnalysis(dataset, symbol, next);
  };

  const handleAddCustomInd = () => {
    const p = Math.max(1, Math.round(customPeriod));
    const p2 = Number.isFinite(customParam2) ? customParam2 : 0;
    const id = `${customKind}:${p}:${p2}`;
    if (activeSpecs.some((s) => s.id === id)) {
      notify("Indicator specification is already active", "info");
      return;
    }
    const label =
      customKind === "bb" || customKind === "keltner" || customKind === "stoch"
        ? `${customKind.toUpperCase()}(${p}, ${p2})`
        : `${customKind.toUpperCase()}(${p})`;
    const next = [...activeSpecs, { id, code: customKind, label, period: p, param2: p2 }];
    setActiveSpecs(next);
    void runAnalysis(dataset, symbol, next);
  };

  const removeCustomSpec = (id: string) => {
    const next = activeSpecs.filter((s) => s.id !== id);
    setActiveSpecs(next);
    void runAnalysis(dataset, symbol, next);
  };

  const handlePromoteToIde = async () => {
    const targetSym = report?.primary_symbol || symbol || "SPY";
    const suffix = String(Date.now()).slice(-4);
    const projName = `research-${targetSym.toLowerCase()}-${suffix}`;
    try {
      const created = await api.createProject({
        name: projName,
        description: `Promoted from QuantBook Research (${dataset} · ${targetSym})`,
        language: "rhai",
        template_id: null,
      });

      const specsToWire = activeSpecs.length > 0 ? activeSpecs : [PRESET_INDICATORS[0]!];
      const initLines = specsToWire
        .map(
          (s, idx) =>
            `    ctx.state_set("ind_${idx}", ${buildRhaiCallForSpec(s)});`
        )
        .join("\n");
      const readyGuard = `    let k0 = ctx.state_str("ind_0");\n    if !ctx.ind_ready(k0) { return; }`;
      const plotLines = specsToWire
        .map(
          (s, idx) =>
            `    let v_${idx} = ctx.ind_value(ctx.state_str("ind_${idx}"));\n    ctx.plot("Research", "${s.label}", v_${idx});`
        )
        .join("\n");

      const script = `// Dynamic strategy scaffold promoted from QuantBook Research (${dataset} · ${targetSym})
fn initialize(ctx) {
    let sym = ctx.param_str("symbol", "${targetSym}");
    ctx.state_set("symbol", sym);
${initLines}
    ctx.log("Initialized research strategy on " + sym);
}

fn on_bar(ctx, bar) {
    let sym = ctx.state_str("symbol");
    if bar.symbol != sym { return; }
${readyGuard}
${plotLines}

    // Example entry/exit rule — customize freely based on your research signals:
    let signal_val = v_0;
    if !ctx.is_invested(sym) && bar.close > signal_val {
        ctx.set_holdings(sym, 0.95);
    } else if ctx.is_invested(sym) && bar.close < signal_val {
        ctx.liquidate(sym);
    }
}
`;
      await api.writeFile(created.id, created.manifest.entry_file, script);
      await api.updateManifest(created.id, {
        ...created.manifest,
        default_dataset: dataset,
        parameters: { symbol: targetSym },
      });
      notify(`Created strategy ${created.id} — opening Strategy IDE`, "ok");
      navigate(`/?project=${encodeURIComponent(created.id)}`);
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const candleOverlays: { label: string; points: [number, number][] }[] = [];
  const subCharts: { title: string; series: { label: string; points: [number, number][] }[] }[] = [];

  if (report) {
    for (const out of report.indicator_outputs) {
      if (out.overlay) {
        candleOverlays.push({ label: out.label, points: out.points });
        for (const [ak, pts] of Object.entries(out.aux_series)) {
          if (ak === "upper" || ak === "lower") {
            candleOverlays.push({ label: `${out.label}.${ak}`, points: pts });
          }
        }
      } else {
        const series: { label: string; points: [number, number][] }[] = [
          { label: out.label, points: out.points },
        ];
        for (const [ak, pts] of Object.entries(out.aux_series)) {
          series.push({ label: ak, points: pts });
        }
        subCharts.push({ title: out.label, series });
      }
    }
  }

  const presetIds = new Set(PRESET_INDICATORS.map((p) => p.id));
  const customActiveSpecs = activeSpecs.filter((s) => !presetIds.has(s.id));
  const maxHistCount = Math.max(1, ...(report?.return_histogram.map((b) => b.count) ?? [1]));

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>QuantBook Exploratory Research Lab (Pure Rust Engine)</h1>
          <div className="muted">
            Zero Jupyter dependency — compute multi-asset correlation matrices, return moments (skewness, kurtosis, autocorrelation), and all 21 streaming indicators in milliseconds
          </div>
        </div>
        <button className="btn-primary" onClick={handlePromoteToIde}>
          <IconCode size={14} /> Promote Setup to Strategy IDE
        </button>
      </div>

      {/* Control Bar */}
      <div className="card" style={{ marginBottom: 14, display: "flex", flexDirection: "column", gap: 10 }}>
        <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "flex-end" }}>
          <div className="form-row" style={{ minWidth: 220 }}>
            <label>Dataset</label>
            <select
              value={dataset}
              onChange={(e) => {
                setDataset(e.target.value);
                void runAnalysis(e.target.value, "", activeSpecs);
              }}
            >
              {datasets.map((d) => (
                <option key={d.name} value={d.name}>
                  {d.name} ({d.symbols.join(", ")} · {d.row_count.toLocaleString()})
                </option>
              ))}
            </select>
          </div>
          {report && report.symbols.length > 1 && (
            <div className="form-row" style={{ minWidth: 120 }}>
              <label>Primary Symbol</label>
              <select
                value={symbol}
                onChange={(e) => {
                  setSymbol(e.target.value);
                  void runAnalysis(dataset, e.target.value, activeSpecs);
                }}
              >
                {report.symbols.map((s) => (
                  <option key={s} value={s}>
                    {s}
                  </option>
                ))}
              </select>
            </div>
          )}
          <button
            className="btn-accent"
            onClick={() => void runAnalysis(dataset, symbol, activeSpecs)}
            disabled={loading}
          >
            <IconPlay size={12} /> {loading ? "Computing..." : "Refresh Analysis"}
          </button>

          {/* Custom 21-Indicator Builder */}
          <div
            style={{
              marginLeft: "auto",
              display: "flex",
              gap: 6,
              alignItems: "flex-end",
              flexWrap: "wrap",
            }}
          >
            <div className="form-row">
              <label>Custom Indicator (All 21)</label>
              <select value={customKind} onChange={(e) => setCustomKind(e.target.value)}>
                {catalogInds.map((ind) => (
                  <option key={ind.code} value={ind.code}>
                    {ind.code.toUpperCase()} — {ind.name}
                  </option>
                ))}
              </select>
            </div>
            <div className="form-row" style={{ width: 72 }}>
              <label>Period</label>
              <input
                type="number"
                min={1}
                max={500}
                value={customPeriod}
                onChange={(e) => setCustomPeriod(Number(e.target.value))}
              />
            </div>
            {(customKind === "bb" || customKind === "keltner" || customKind === "stoch") && (
              <div className="form-row" style={{ width: 72 }}>
                <label>Param 2</label>
                <input
                  type="number"
                  step="0.1"
                  value={customParam2}
                  onChange={(e) => setCustomParam2(Number(e.target.value))}
                />
              </div>
            )}
            <button className="btn-sm btn-ok" style={{ height: 30 }} onClick={handleAddCustomInd}>
              <IconPlus size={12} /> Add Indicator
            </button>
          </div>
        </div>

        <div style={{ display: "flex", gap: 6, flexWrap: "wrap", alignItems: "center" }}>
          <span className="muted" style={{ fontSize: 11, fontWeight: 600 }}>
            Presets:
          </span>
          {PRESET_INDICATORS.map((ind) => {
            const active = activeSpecs.some((s) => s.id === ind.id);
            return (
              <button
                key={ind.id}
                className={`btn-sm ${active ? "btn-accent" : ""}`}
                onClick={() => togglePreset(ind)}
              >
                {ind.label}
              </button>
            );
          })}
          {customActiveSpecs.map((cs) => (
            <button
              key={cs.id}
              className="btn-sm btn-accent"
              onClick={() => removeCustomSpec(cs.id)}
              title="Click to remove custom indicator"
            >
              {cs.label} ×
            </button>
          ))}
        </div>
      </div>

      {report && (
        <>
          <div className="card" style={{ marginBottom: 14, padding: 0, overflow: "auto" }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Symbol</th>
                  <th>Samples</th>
                  <th>Start → End Price</th>
                  <th>Period Return</th>
                  <th>Ann. Vol</th>
                  <th>Sharpe Est.</th>
                  <th>Max Drawdown</th>
                  <th>Skewness</th>
                  <th>Kurtosis</th>
                  <th>VaR (95%)</th>
                  <th>Lag-1 Autocorr</th>
                </tr>
              </thead>
              <tbody>
                {report.symbol_stats.map((st) => (
                  <tr key={st.symbol}>
                    <td className="mono" style={{ fontWeight: 700 }}>{st.symbol}</td>
                    <td className="mono">{st.bar_count.toLocaleString()}</td>
                    <td className="mono">
                      {st.start_price.toFixed(2)} → {st.end_price.toFixed(2)}
                    </td>
                    <td className={st.total_return_pct >= 0 ? "num-pos" : "num-neg"}>
                      {fmtPct(st.total_return_pct)}
                    </td>
                    <td className="mono">{st.annualized_vol_pct.toFixed(2)}%</td>
                    <td className="mono">{st.sharpe_est.toFixed(2)}</td>
                    <td className="num-neg">-{st.max_drawdown_pct.toFixed(2)}%</td>
                    <td className="mono">{st.skewness.toFixed(2)}</td>
                    <td className="mono">{st.kurtosis.toFixed(2)}</td>
                    <td className="num-neg">{fmtPct(st.var_95_pct)}</td>
                    <td className="mono">{st.autocorr_lag1.toFixed(3)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="card" style={{ marginBottom: 14 }}>
            <div className="card-title">
              <span>{report.primary_symbol} OHLCV Candlesticks &amp; Indicator Overlays</span>
              <span className="mono muted">{candleOverlays.length} overlay line(s)</span>
            </div>
            <CandlestickTradesChart
              bars={report.primary_bars}
              fills={[]}
              overlays={candleOverlays}
              height={310}
            />
          </div>

          {subCharts.length > 0 && (
            <div className="grid-2" style={{ marginBottom: 14 }}>
              {subCharts.map((sc) => (
                <div className="card" key={sc.title}>
                  <div className="card-title">
                    <span>{sc.title}</span>
                    <span className="mono muted" style={{ fontSize: 10.5 }}>
                      {sc.series.map((s) => s.label).join(" · ")}
                    </span>
                  </div>
                  <TupleLineChart seriesList={sc.series} height={175} />
                </div>
              ))}
            </div>
          )}

          <div
            style={{
              display: "grid",
              gridTemplateColumns: "repeat(auto-fit, minmax(290px, 1fr))",
              gap: 12,
            }}
          >
            <div className="card">
              <div className="card-title">Normalized Multi-Asset Performance (Base = 100)</div>
              <TupleLineChart
                seriesList={report.normalized_prices.map((np) => ({
                  label: np.symbol,
                  points: np.points,
                }))}
                height={215}
              />
            </div>

            <div className="card">
              <div className="card-title">Asset Return Correlation Matrix (Pearson)</div>
              <CorrelationMatrixGrid
                labels={report.symbols}
                matrix={report.correlation_matrix}
              />
            </div>

            <div className="card">
              <div className="card-title">
                <span>{report.primary_symbol} Return Distribution Histogram</span>
              </div>
              <div style={{ display: "flex", flexDirection: "column", gap: 3 }}>
                {report.return_histogram.map((b, i) => (
                  <div className="lat-row" key={i} style={{ marginBottom: 1 }}>
                    <span className={b.center_pct >= 0 ? "num-pos" : "num-neg"}>
                      {b.label}
                    </span>
                    <div className="lat-bar-track" style={{ height: 9 }}>
                      <div
                        className="lat-bar-fill"
                        style={{
                          width: `${(b.count / maxHistCount) * 100}%`,
                          background: b.center_pct >= 0 ? "var(--ok)" : "var(--bad)",
                        }}
                      />
                    </div>
                    <span style={{ textAlign: "right" }}>{b.count}</span>
                  </div>
                ))}
              </div>
            </div>
          </div>
        </>
      )}
    </div>
  );
}
