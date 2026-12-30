import { useCallback, useEffect, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";

import {
  api,
  fmtPct,
  type DatasetInfo,
  type FactorPreset,
  type FactorTearsheetReport,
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

const FACTOR_PRESET_OPTIONS: { value: FactorPreset; label: string }[] = [
  { value: "momentum_roc", label: "Momentum ROC" },
  { value: "momentum_12m_1m", label: "Momentum 12M-1M" },
  { value: "short_term_reversal", label: "Short-Term Reversal" },
  { value: "mean_reversion_zscore", label: "Mean Reversion (-Z-Score)" },
  { value: "rsi", label: "Wilder RSI" },
  { value: "realized_volatility", label: "Realized Volatility" },
  { value: "low_beta", label: "Low Beta (-Beta)" },
  { value: "idiosyncratic_volatility", label: "Low Idiosyncratic Vol" },
  { value: "volume_shock", label: "Volume Shock" },
  { value: "vwap_deviation", label: "VWAP Deviation" },
  { value: "value_earnings_yield", label: "Value: Earnings Yield (1/PE)" },
  { value: "value_book_to_market", label: "Value: Book/Market (1/PB)" },
  { value: "quality_roe", label: "Quality: ROE" },
  { value: "free_cash_flow_yield", label: "Quality: FCF Yield" },
  { value: "earnings_surprise_pead", label: "PEAD: Earnings Surprise" },
];

function downloadBlob(filename: string, content: string, mime: string) {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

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

  const [activeTab, setActiveTab] = useState<"explore" | "factors">("explore");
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

  const [factorPreset, setFactorPreset] = useState<FactorPreset>("momentum_roc");
  const [factorLookback, setFactorLookback] = useState(14);
  const [factorDirection, setFactorDirection] = useState<1 | -1>(1);
  const [factorZscore, setFactorZscore] = useState(true);
  const [factorPeriodsText, setFactorPeriodsText] = useState("1, 5, 10, 20");
  const [factorQuantiles, setFactorQuantiles] = useState(5);
  const [factorMode, setFactorMode] = useState<"single" | "basket">("single");
  const [factorDataset, setFactorDataset] = useState("synth-us-daily");
  const [factorBasket, setFactorBasket] = useState<string[]>([]);
  const [factorWinsorize, setFactorWinsorize] = useState<"none" | "mad" | "percentile">("none");
  const [neutralizeSector, setNeutralizeSector] = useState(false);
  const [neutralizeLogMcap, setNeutralizeLogMcap] = useState(false);
  const [neutralizeBeta, setNeutralizeBeta] = useState(false);
  const [compositeEnabled, setCompositeEnabled] = useState(false);
  const [compositeWeightMode, setCompositeWeightMode] = useState<
    "equal_weight" | "rank_average" | "ic_weighted" | "ic_ir_weighted"
  >("equal_weight");
  const [compositeFactors, setCompositeFactors] = useState<FactorPreset[]>([
    "momentum_12m_1m",
    "value_earnings_yield",
    "quality_roe",
  ]);
  const [factorReport, setFactorReport] = useState<FactorTearsheetReport | null>(null);
  const [factorLoading, setFactorLoading] = useState(false);
  const [selectedHorizon, setSelectedHorizon] = useState<number>(1);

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

  const runFactorAnalysis = useCallback(async () => {
    const parsedPeriods = factorPeriodsText
      .split(",")
      .map((s) => Number(s.trim()))
      .filter((n) => Number.isFinite(n) && n >= 1)
      .map((n) => Math.round(n));
    const periods = parsedPeriods.length > 0 ? parsedPeriods : [1, 5, 10, 20];
    if (factorMode === "basket" && factorBasket.length === 0) {
      notify("Select at least one dataset for the basket", "err");
      return;
    }
    setFactorLoading(true);
    try {
      const rep = await api.runFactorTearsheet({
        dataset: factorMode === "single" ? factorDataset : undefined,
        datasets: factorMode === "basket" ? factorBasket : undefined,
        factor: factorPreset,
        lookback: Math.max(2, Math.round(factorLookback)),
        direction: factorDirection,
        zscore_normalize: factorZscore,
        periods,
        quantiles: Math.max(3, Math.min(10, Math.round(factorQuantiles))),
        winsorize:
          factorWinsorize === "mad"
            ? { mode: "mad", k: 3.5 }
            : factorWinsorize === "percentile"
              ? { mode: "percentile", lo: 0.025, hi: 0.975 }
              : { mode: "none" },
        neutralize_sector: neutralizeSector,
        neutralize_log_mcap: neutralizeLogMcap,
        neutralize_beta: neutralizeBeta,
        composite:
          compositeEnabled && compositeFactors.length > 0
            ? { factors: compositeFactors, weight_mode: compositeWeightMode }
            : undefined,
      });
      setFactorReport(rep);
      const firstKey = Object.keys(rep.by_period)[0];
      if (firstKey) {
        setSelectedHorizon(Number(firstKey));
      }
      notify(
        `Factor tearsheet computed across ${rep.symbols.length} symbols (${rep.observations} timestamps)`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setFactorLoading(false);
    }
  }, [
    compositeEnabled,
    compositeFactors,
    compositeWeightMode,
    factorBasket,
    factorDataset,
    factorDirection,
    factorLookback,
    factorMode,
    factorPeriodsText,
    factorPreset,
    factorQuantiles,
    factorWinsorize,
    factorZscore,
    neutralizeBeta,
    neutralizeLogMcap,
    neutralizeSector,
    notify,
  ]);

  const exportFactorJson = () => {
    if (!factorReport) return;
    downloadBlob(
      `factor-tearsheet-${factorReport.factor}.json`,
      JSON.stringify(factorReport, null, 2),
      "application/json"
    );
  };

  const exportFactorCsv = () => {
    if (!factorReport) return;
    const header =
      "period,mean_pearson_ic,mean_rank_ic,ic_std,ic_ir,t_stat,hit_rate_pct,long_short_mean_return,mean_turnover_pct";
    const rows = Object.values(factorReport.by_period).map((p) =>
      [
        p.period,
        p.mean_pearson_ic.toFixed(6),
        p.mean_rank_ic.toFixed(6),
        p.ic_std.toFixed(6),
        p.ic_ir.toFixed(4),
        p.t_stat.toFixed(4),
        p.hit_rate_pct.toFixed(2),
        p.long_short_mean_return.toFixed(6),
        p.mean_turnover_pct.toFixed(2),
      ].join(",")
    );
    downloadBlob(
      `factor-tearsheet-${factorReport.factor}.csv`,
      `${header}\n${rows.join("\n")}\n`,
      "text/csv"
    );
  };

  useEffect(() => {
    Promise.all([api.listDatasets(), api.indicators()])
      .then(([list, inds]) => {
        setDatasets(list);
        setCatalogInds(inds);
        const initial = searchParams.get("dataset") ?? list[0]?.name ?? "synth-spy-1m";
        setDataset(initial);
        const multiDs = list.find((d) => d.symbols.length >= 3)?.name ?? initial;
        setFactorDataset(multiDs);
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

  const activePeriodStats =
    factorReport?.by_period[String(selectedHorizon)] ??
    (factorReport ? Object.values(factorReport.by_period)[0] : undefined);
  const maxQuantileAbs = Math.max(
    1e-6,
    ...(activePeriodStats?.quantile_mean_returns.map((v) => Math.abs(v)) ?? [1e-6])
  );

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>QuantBook Exploratory Research Lab (Pure Rust Engine)</h1>
          <div className="muted">
            Zero Jupyter dependency — compute multi-asset correlation matrices, return moments, 22 streaming indicators, and Alphalens-style Cross-Sectional Factor Tearsheets in milliseconds
          </div>
        </div>
        <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
          <div className="segmented" role="tablist" aria-label="Research view">
            <button
              role="tab"
              aria-selected={activeTab === "explore"}
              className={activeTab === "explore" ? "active" : ""}
              onClick={() => setActiveTab("explore")}
            >
              Exploratory Analytics
            </button>
            <button
              role="tab"
              aria-selected={activeTab === "factors"}
              className={activeTab === "factors" ? "active" : ""}
              onClick={() => setActiveTab("factors")}
            >
              Cross-Sectional Factor Tearsheet
            </button>
          </div>
          {activeTab === "explore" && (
            <button className="btn-primary" onClick={handlePromoteToIde}>
              <IconCode size={14} /> Promote Setup to Strategy IDE
            </button>
          )}
        </div>
      </div>

      {activeTab === "factors" ? (
        <div style={{ display: "flex", flexDirection: "column", gap: 14 }}>
          <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
            <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "flex-end" }}>
              <div className="form-row" style={{ minWidth: 180 }}>
                <label>Factor Preset</label>
                <select
                  value={factorPreset}
                  onChange={(e) => setFactorPreset(e.target.value as FactorPreset)}
                >
                  {FACTOR_PRESET_OPTIONS.map((opt) => (
                    <option key={opt.value} value={opt.value}>
                      {opt.label}
                    </option>
                  ))}
                </select>
              </div>
              <div className="form-row" style={{ width: 84 }}>
                <label>Lookback</label>
                <input
                  type="number"
                  min={2}
                  max={250}
                  value={factorLookback}
                  onChange={(e) => setFactorLookback(Number(e.target.value))}
                />
              </div>
              <div className="form-row" style={{ minWidth: 135 }}>
                <label>Direction</label>
                <select
                  value={factorDirection}
                  onChange={(e) => setFactorDirection(Number(e.target.value) < 0 ? -1 : 1)}
                >
                  <option value={1}>+1 (Long High)</option>
                  <option value={-1}>-1 (Inverse)</option>
                </select>
              </div>
              <div className="form-row" style={{ width: 120 }}>
                <label>Horizons (bars)</label>
                <input
                  className="mono"
                  value={factorPeriodsText}
                  onChange={(e) => setFactorPeriodsText(e.target.value)}
                  placeholder="1, 5, 10, 20"
                />
              </div>
              <div className="form-row" style={{ width: 80 }}>
                <label>Quantiles</label>
                <select
                  value={factorQuantiles}
                  onChange={(e) => setFactorQuantiles(Number(e.target.value))}
                >
                  {[3, 4, 5, 6, 7, 8, 9, 10].map((q) => (
                    <option key={q} value={q}>
                      {q}
                    </option>
                  ))}
                </select>
              </div>
              <label style={{ display: "flex", alignItems: "center", gap: 5, fontSize: 12, paddingBottom: 6 }}>
                <input
                  type="checkbox"
                  checked={factorZscore}
                  onChange={(e) => setFactorZscore(e.target.checked)}
                />
                Cross-sectional Z-score
              </label>
              <button
                className="btn-primary"
                onClick={() => void runFactorAnalysis()}
                disabled={factorLoading}
              >
                <IconPlay size={12} />{" "}
                {factorLoading ? "Computing..." : "Run Factor Tearsheet"}
              </button>
              {factorReport && (
                <>
                  <button className="btn-sm" onClick={exportFactorCsv}>
                    Export CSV
                  </button>
                  <button className="btn-sm" onClick={exportFactorJson}>
                    Export JSON
                  </button>
                </>
              )}
            </div>

            <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap", fontSize: 12 }}>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 5 }}>
                Winsorize
                <select
                  aria-label="Winsorize mode"
                  value={factorWinsorize}
                  onChange={(e) =>
                    setFactorWinsorize(e.target.value as "none" | "mad" | "percentile")
                  }
                >
                  <option value="none">None</option>
                  <option value="mad">MAD (3.5σ)</option>
                  <option value="percentile">Percentile (2.5–97.5%)</option>
                </select>
              </label>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                <input
                  type="checkbox"
                  checked={neutralizeSector}
                  onChange={(e) => setNeutralizeSector(e.target.checked)}
                />
                Sector Neutral
              </label>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                <input
                  type="checkbox"
                  checked={neutralizeLogMcap}
                  onChange={(e) => setNeutralizeLogMcap(e.target.checked)}
                />
                ln(MCap) Neutral
              </label>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                <input
                  type="checkbox"
                  checked={neutralizeBeta}
                  onChange={(e) => setNeutralizeBeta(e.target.checked)}
                />
                Beta Neutral
              </label>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                <input
                  type="checkbox"
                  checked={compositeEnabled}
                  onChange={(e) => setCompositeEnabled(e.target.checked)}
                />
                Multi-Factor Composite
              </label>
              {compositeEnabled && (
                <>
                  <select
                    aria-label="Composite weighting mode"
                    value={compositeWeightMode}
                    onChange={(e) =>
                      setCompositeWeightMode(
                        e.target.value as
                          | "equal_weight"
                          | "rank_average"
                          | "ic_weighted"
                          | "ic_ir_weighted"
                      )
                    }
                  >
                    <option value="equal_weight">Equal Weight</option>
                    <option value="rank_average">Rank Average</option>
                    <option value="ic_weighted">IC Weighted</option>
                    <option value="ic_ir_weighted">IC-IR Weighted</option>
                  </select>
                  <div style={{ display: "inline-flex", gap: 4, flexWrap: "wrap" }}>
                    {(
                      [
                        "momentum_12m_1m",
                        "value_earnings_yield",
                        "quality_roe",
                        "earnings_surprise_pead",
                      ] as FactorPreset[]
                    ).map((fp) => {
                      const active = compositeFactors.includes(fp);
                      return (
                        <button
                          key={fp}
                          type="button"
                          className={`btn-sm ${active ? "btn-accent" : ""}`}
                          onClick={() =>
                            setCompositeFactors((prev) =>
                              prev.includes(fp) ? prev.filter((x) => x !== fp) : [...prev, fp]
                            )
                          }
                        >
                          {fp}
                        </button>
                      );
                    })}
                  </div>
                </>
              )}
            </div>

            <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap" }}>
              <div className="segmented">
                <button
                  className={factorMode === "single" ? "active" : ""}
                  onClick={() => setFactorMode("single")}
                >
                  Multi-Symbol Dataset
                </button>
                <button
                  className={factorMode === "basket" ? "active" : ""}
                  onClick={() => setFactorMode("basket")}
                >
                  Dataset Basket ({factorBasket.length})
                </button>
              </div>
              {factorMode === "single" ? (
                <select
                  value={factorDataset}
                  onChange={(e) => setFactorDataset(e.target.value)}
                  style={{ minWidth: 260 }}
                >
                  {datasets.map((d) => (
                    <option key={d.name} value={d.name}>
                      {d.name} ({d.symbols.length} sym: {d.symbols.slice(0, 4).join(", ")})
                    </option>
                  ))}
                </select>
              ) : (
                <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
                  {datasets.map((d) => {
                    const checked = factorBasket.includes(d.name);
                    return (
                      <label
                        key={d.name}
                        className="chip"
                        style={{ cursor: "pointer", display: "flex", gap: 4, alignItems: "center" }}
                      >
                        <input
                          type="checkbox"
                          checked={checked}
                          onChange={() =>
                            setFactorBasket((prev) =>
                              checked ? prev.filter((x) => x !== d.name) : [...prev, d.name]
                            )
                          }
                        />
                        {d.name}
                      </label>
                    );
                  })}
                </div>
              )}
            </div>
          </div>

          {!factorReport ? (
            <div className="card muted" style={{ textAlign: "center", padding: 40 }}>
              Choose a multi-symbol dataset (e.g., <code className="mono">synth-us-daily</code>) or select a basket of datasets and run the Cross-Sectional Factor Tearsheet
            </div>
          ) : (
            <>
              <div className="kpi-grid">
                <div className="kpi-box">
                  <div className="kpi-label">Factor / Lookback</div>
                  <div className="kpi-val" style={{ fontSize: 16 }}>
                    {factorReport.factor} ({factorReport.lookback})
                  </div>
                </div>
                <div className="kpi-box">
                  <div className="kpi-label">Symbols Evaluated</div>
                  <div className="kpi-val">{factorReport.symbols.length}</div>
                  <div className="kpi-sub">{factorReport.symbols.join(", ")}</div>
                </div>
                <div className="kpi-box">
                  <div className="kpi-label">Aligned Timestamps</div>
                  <div className="kpi-val">{factorReport.observations}</div>
                </div>
                <div className="kpi-box">
                  <div className="kpi-label">Lag-1 Rank Autocorr</div>
                  <div className="kpi-val">{factorReport.factor_autocorr_lag1.toFixed(3)}</div>
                </div>
              </div>

              <div className="card" style={{ padding: 0, overflow: "auto" }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Horizon</th>
                      <th>Mean Pearson IC</th>
                      <th>Mean Rank IC</th>
                      <th>IC Std</th>
                      <th>IC IR</th>
                      <th>t-stat</th>
                      <th>Hit Rate</th>
                      <th>L/S Mean Ret</th>
                      <th>Mean Turnover</th>
                      <th>FM Prem (t / NW)</th>
                    </tr>
                  </thead>
                  <tbody>
                    {factorReport.periods.map((p) => {
                      const row = factorReport.by_period[String(p)];
                      if (!row) return null;
                      const selected = activePeriodStats?.period === row.period;
                      return (
                        <tr
                          key={row.period}
                          onClick={() => setSelectedHorizon(row.period)}
                          style={{
                            cursor: "pointer",
                            background: selected ? "var(--accent-bg)" : undefined,
                          }}
                        >
                          <td className="mono" style={{ fontWeight: 700 }}>
                            {row.period} bar{row.period > 1 ? "s" : ""}
                          </td>
                          <td className={row.mean_pearson_ic >= 0 ? "num-pos mono" : "num-neg mono"}>
                            {row.mean_pearson_ic.toFixed(4)}
                          </td>
                          <td className={row.mean_rank_ic >= 0 ? "num-pos mono" : "num-neg mono"}>
                            {row.mean_rank_ic.toFixed(4)}
                          </td>
                          <td className="mono">{row.ic_std.toFixed(4)}</td>
                          <td className="mono">{row.ic_ir.toFixed(3)}</td>
                          <td className="mono">{row.t_stat.toFixed(2)}</td>
                          <td className="mono">{row.hit_rate_pct.toFixed(1)}%</td>
                          <td
                            className={
                              row.long_short_mean_return >= 0 ? "num-pos mono" : "num-neg mono"
                            }
                          >
                            {fmtPct(row.long_short_mean_return * 100)}
                          </td>
                          <td className="mono">{row.mean_turnover_pct.toFixed(1)}%</td>
                          <td className="mono">
                            {((row.fama_macbeth_mean_premium ?? 0) * 100).toFixed(3)}% (
                            {(row.fama_macbeth_t_stat ?? 0).toFixed(2)} /{" "}
                            {(row.fama_macbeth_newey_west_t_stat ?? 0).toFixed(2)})
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>

              {activePeriodStats && (
                <div className="grid-2">
                  <div className="card">
                    <div className="card-title">
                      <span>
                        Quantile Cumulative Returns (H={activePeriodStats.period}, Q1..Q
                        {factorReport.quantiles} + L/S)
                      </span>
                    </div>
                    <TupleLineChart
                      seriesList={[
                        ...activePeriodStats.quantile_cumulative.map((pts, i) => ({
                          label: `Q${i + 1}`,
                          points: pts,
                        })),
                        {
                          label: `LS (Q${factorReport.quantiles}-Q1)`,
                          points: activePeriodStats.long_short_cumulative,
                        },
                      ]}
                      height={240}
                    />
                  </div>
                  <div className="card">
                    <div className="card-title">
                      <span>Rolling Rank IC (H={activePeriodStats.period})</span>
                    </div>
                    <TupleLineChart
                      seriesList={[
                        { label: "Rolling Rank IC", points: activePeriodStats.rolling_rank_ic },
                        { label: "Raw Rank IC", points: activePeriodStats.rank_ic_series },
                      ]}
                      height={240}
                    />
                  </div>
                  <div className="card" style={{ gridColumn: "1 / -1" }}>
                    <div className="card-title">
                      <span>Quantile Mean Forward Return (H={activePeriodStats.period})</span>
                    </div>
                    <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                      {activePeriodStats.quantile_mean_returns.map((val, qi) => (
                        <div className="lat-row" key={qi}>
                          <span className="mono" style={{ fontWeight: 700 }}>
                            Q{qi + 1}
                          </span>
                          <div className="lat-bar-track" style={{ height: 11 }}>
                            <div
                              className="lat-bar-fill"
                              style={{
                                width: `${(Math.abs(val) / maxQuantileAbs) * 100}%`,
                                background: val >= 0 ? "var(--ok)" : "var(--bad)",
                              }}
                            />
                          </div>
                          <span
                            className={val >= 0 ? "num-pos mono" : "num-neg mono"}
                            style={{ textAlign: "right" }}
                          >
                            {fmtPct(val * 100)}
                          </span>
                        </div>
                      ))}
                    </div>
                  </div>
                </div>
              )}
            </>
          )}
        </div>
      ) : (
        <>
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
        </>
      )}
    </div>
  );
}
