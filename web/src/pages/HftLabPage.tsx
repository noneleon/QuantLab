import { useEffect, useMemo, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";

import {
  api,
  DEFAULT_EXECUTION,
  fmtLatencyUs,
  fmtPct,
  fmtUsd,
  type BrokeragePreset,
  type DatasetInfo,
  type HftLatencySweepResult,
  type HftMicrostructureReport,
  type HftSeriesPoint,
  type StrategyProject,
} from "../api";
import { IconActivity, IconCode, IconPlay, IconPlus, IconZap } from "../components/Icons";
import { useToast } from "../components/Toast";

function HftSignalSvgChart({
  points,
  mode,
}: {
  points: HftSeriesPoint[];
  mode: "alpha" | "toxicity";
}) {
  if (points.length < 2) {
    return (
      <div className="muted" style={{ padding: 24, textAlign: "center" }}>
        Insufficient tick series points
      </div>
    );
  }

  const w = 620;
  const h = 165;
  const padL = 44;
  const padR = 14;
  const padT = 14;
  const padB = 22;
  const innerW = w - padL - padR;
  const innerH = h - padT - padB;

  if (mode === "alpha") {
    const vals = points.flatMap((p) => [p.microprice_div_bps, p.ofi_zscore * 0.35]);
    const maxAbs = Math.max(0.25, ...vals.map((v) => Math.abs(v)));
    const yOf = (v: number) => padT + ((maxAbs - v) / (2 * maxAbs)) * innerH;
    const xOf = (i: number) => padL + (i / (points.length - 1)) * innerW;

    const microPath = points
      .map((p, i) => `${i === 0 ? "M" : "L"}${xOf(i).toFixed(1)},${yOf(p.microprice_div_bps).toFixed(1)}`)
      .join(" ");
    const ofiPath = points
      .map((p, i) => `${i === 0 ? "M" : "L"}${xOf(i).toFixed(1)},${yOf(p.ofi_zscore * 0.35).toFixed(1)}`)
      .join(" ");
    const zeroY = yOf(0);

    return (
      <svg viewBox={`0 0 ${w} ${h}`} style={{ width: "100%", height: 170, display: "block" }}>
        <line
          x1={padL}
          y1={zeroY}
          x2={w - padR}
          y2={zeroY}
          stroke="var(--border-strong)"
          strokeDasharray="3 3"
        />
        <text x={4} y={padT + 8} fill="var(--muted)" fontSize="10" fontFamily="monospace">
          +{maxAbs.toFixed(2)}bp
        </text>
        <text x={4} y={zeroY + 3} fill="var(--muted)" fontSize="10" fontFamily="monospace">
          0.00
        </text>
        <text x={4} y={h - padB} fill="var(--muted)" fontSize="10" fontFamily="monospace">
          -{maxAbs.toFixed(2)}bp
        </text>
        <path d={ofiPath} fill="none" stroke="var(--warn)" strokeWidth="1.3" opacity={0.78} />
        <path d={microPath} fill="none" stroke="var(--accent)" strokeWidth="1.7" />
        <text x={padL + 6} y={h - 5} fill="var(--accent)" fontSize="10" fontFamily="monospace">
          ● Stoikov Microprice Div (bps)
        </text>
        <text x={padL + 210} y={h - 5} fill="var(--warn)" fontSize="10" fontFamily="monospace">
          ● Cont-Kukanov-Stoikov OFI Z (scaled)
        </text>
      </svg>
    );
  }

  // VPIN toxicity [0..1] + normalized spread
  const yOf = (v: number) => padT + (1 - Math.max(0, Math.min(1, v))) * innerH;
  const xOf = (i: number) => padL + (i / (points.length - 1)) * innerW;
  const maxSpread = Math.max(1, ...points.map((p) => p.spread_bps));

  const vpinPath = points
    .map((p, i) => `${i === 0 ? "M" : "L"}${xOf(i).toFixed(1)},${yOf(p.vpin).toFixed(1)}`)
    .join(" ");
  const spreadPath = points
    .map(
      (p, i) =>
        `${i === 0 ? "M" : "L"}${xOf(i).toFixed(1)},${yOf((p.spread_bps / maxSpread) * 0.85).toFixed(1)}`
    )
    .join(" ");
  const guardY = yOf(0.65);

  return (
    <svg viewBox={`0 0 ${w} ${h}`} style={{ width: "100%", height: 170, display: "block" }}>
      <line
        x1={padL}
        y1={guardY}
        x2={w - padR}
        y2={guardY}
        stroke="var(--bad)"
        strokeDasharray="4 3"
        opacity={0.75}
      />
      <text x={4} y={padT + 8} fill="var(--muted)" fontSize="10" fontFamily="monospace">
        1.00
      </text>
      <text x={4} y={guardY + 3} fill="var(--bad)" fontSize="10" fontFamily="monospace">
        0.65
      </text>
      <text x={4} y={h - padB} fill="var(--muted)" fontSize="10" fontFamily="monospace">
        0.00
      </text>
      <path d={spreadPath} fill="none" stroke="var(--muted)" strokeWidth="1.2" opacity={0.55} />
      <path d={vpinPath} fill="none" stroke="var(--bad)" strokeWidth="1.8" />
      <text x={padL + 6} y={h - 5} fill="var(--bad)" fontSize="10" fontFamily="monospace">
        ● VPIN Flow Toxicity (0.65 Guard Dashed)
      </text>
      <text x={padL + 255} y={h - 5} fill="var(--muted)" fontSize="10" fontFamily="monospace">
        ● Bid-Ask Spread (max {maxSpread.toFixed(2)} bps)
      </text>
    </svg>
  );
}

export function HftLabPage() {
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const { notify } = useToast();

  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [templates, setTemplates] = useState<StrategyProject[]>([]);

  const [dataset, setDataset] = useState<string>("");
  const [projectId, setProjectId] = useState<string>("");
  const [latenciesInput, setLatenciesInput] = useState<string>("0, 25, 100, 500, 2000, 10000");
  const [preset, setPreset] = useState<BrokeragePreset>("hft_maker_rebate");
  const [queueModel, setQueueModel] = useState<boolean>(true);
  const [initialCash, setInitialCash] = useState<number>(100000);

  const [analyzing, setAnalyzing] = useState(false);
  const [sweeping, setSweeping] = useState(false);
  const [generating, setGenerating] = useState(false);
  const [seedingTemplates, setSeedingTemplates] = useState(false);

  const [report, setReport] = useState<HftMicrostructureReport | null>(null);
  const [sweep, setSweep] = useState<HftLatencySweepResult | null>(null);

  const loadWorkspace = async () => {
    const [dsList, projList, tmplList] = await Promise.all([
      api.listDatasets(),
      api.listProjects(),
      api.listTemplates(),
    ]);
    setDatasets(dsList);
    setProjects(projList);
    setTemplates(tmplList);

    const requestedDs = searchParams.get("dataset")?.trim() ?? "";
    const matchedRequested = requestedDs
      ? dsList.find((d) => d.name === requestedDs)?.name
      : undefined;

    const bestDs =
      matchedRequested ??
      dsList.find((d) => d.schema_kind === "order_book_l2")?.name ??
      dsList.find((d) => d.is_tick && d.row_count >= 10000)?.name ??
      dsList.find((d) => d.is_tick)?.name ??
      dsList[0]?.name ??
      "";
    if ((!dataset || matchedRequested) && bestDs) {
      setDataset(bestDs);
    }

    const bestProj =
      projList.find((p) => p.manifest.tags.some((t) => t.toLowerCase().includes("hft")))?.id ??
      projList.find((p) => p.id.includes("avellaneda") || p.id.includes("ofi"))?.id ??
      projList[0]?.id ??
      "";
    if (!projectId && bestProj) {
      setProjectId(bestProj);
    }
    return { bestDs, bestProj, projList, tmplList };
  };

  useEffect(() => {
    loadWorkspace()
      .then(({ bestDs }) => {
        if (bestDs) {
          setAnalyzing(true);
          api
            .analyzeHft({ dataset: bestDs })
            .then(setReport)
            .catch(() => {})
            .finally(() => setAnalyzing(false));
        }
      })
      .catch((e: Error) => notify(e.message, "err"));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [searchParams]);

  const missingHftTemplates = useMemo(() => {
    const hftTmpls = templates.filter(
      (t) =>
        t.id === "avellaneda_stoikov_mm_rhai" ||
        t.id === "ofi_stat_arb_hft_python" ||
        t.manifest.tags.some((tag) => tag.toLowerCase() === "hft")
    );
    return hftTmpls.filter(
      (t) => !projects.some((p) => p.manifest.name === t.manifest.name || p.id === t.id)
    );
  }, [projects, templates]);

  const handleSeedHftTemplates = async () => {
    if (missingHftTemplates.length === 0) return;
    setSeedingTemplates(true);
    try {
      let firstCreatedId = "";
      for (const tmpl of missingHftTemplates) {
        const created = await api.createProject({
          name: tmpl.manifest.name,
          description: tmpl.manifest.description,
          language: tmpl.manifest.language,
          template_id: tmpl.id,
        });
        if (!firstCreatedId) firstCreatedId = created.id;
      }
      const next = await api.listProjects();
      setProjects(next);
      if (firstCreatedId) setProjectId(firstCreatedId);
      notify(
        `Added ${missingHftTemplates.length} editable HFT starter strategy project(s) to workspace`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setSeedingTemplates(false);
    }
  };

  const handleGenerate50kHftTicks = async () => {
    setGenerating(true);
    try {
      const ds = await api.generateSynthTicks({
        name: "synth-hft-btcusdt-50k-1ms",
        description:
          "50,000-tick 1ms Hawkes-style HFT L1/OFI order-flow benchmark with informed VPIN bursts",
        asset_class: "crypto",
        spec: {
          symbol: "BTCUSDT",
          count: 50000,
          interval_ms: 1,
          start_price: 68500,
          spread_bps: 1.4,
          seed: 2026,
        },
      });
      const dsList = await api.listDatasets();
      setDatasets(dsList);
      setDataset(ds.name);
      notify(`Generated 50,000-tick 1ms HFT dataset '${ds.name}' in Snappy Parquet`, "ok");
      setAnalyzing(true);
      const rep = await api.analyzeHft({ dataset: ds.name });
      setReport(rep);
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setGenerating(false);
      setAnalyzing(false);
    }
  };

  const handleRunProfiler = async () => {
    if (!dataset) return;
    setAnalyzing(true);
    try {
      const rep = await api.analyzeHft({ dataset });
      setReport(rep);
      notify(
        `Profiled ${rep.tick_count.toLocaleString()} events on ${rep.symbol} in ${rep.elapsed_ms} ms`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setAnalyzing(false);
    }
  };

  const handleRunLatencySweep = async () => {
    if (!projectId || !dataset) return;
    setSweeping(true);
    try {
      const parsedLats = latenciesInput
        .split(",")
        .map((s) => Number(s.trim()))
        .filter((n) => Number.isFinite(n) && n >= 0)
        .map((n) => Math.round(n));
      const proj = projects.find((p) => p.id === projectId);
      const res = await api.runHftLatencySweep({
        project_id: projectId,
        dataset,
        latencies_us: parsedLats.length > 0 ? parsedLats : [0, 25, 100, 500, 2000, 10000],
        parameters: proj?.manifest.parameters ?? {},
        execution: {
          ...DEFAULT_EXECUTION,
          initial_cash: initialCash,
          brokerage_preset: preset,
          queue_position_model: queueModel,
        },
      });
      setSweep(res);
      notify(
        `Completed ${res.trials.length}-point Rayon HFT latency sweep in ${res.elapsed_ms} ms`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setSweeping(false);
    }
  };

  const icVerdict = (ic5: number): { label: string; cls: string } => {
    const a = Math.abs(ic5);
    if (a >= 0.05) return { label: "STRONG HFT ALPHA", cls: "badge-ok" };
    if (a >= 0.02) return { label: "TRADABLE EDGE", cls: "badge-python" };
    return { label: "LOW / NOISE", cls: "badge-muted" };
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>HFT Microstructure &amp; Latency Decay Lab</h1>
          <div className="muted">
            O(1) Rust Stoikov Microprice, L1/L5 OBI, Cont-Kukanov-Stoikov OFI, VPIN Order-Flow Toxicity, FIFO Queue-Position Matching, Maker Rebates (-0.20 bps), and Rayon Gateway-Latency Sweeps
          </div>
        </div>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
          {missingHftTemplates.length > 0 && (
            <button
              className="btn-accent"
              disabled={seedingTemplates}
              onClick={() => void handleSeedHftTemplates()}
            >
              <IconPlus size={13} />{" "}
              {seedingTemplates
                ? "Adding HFT Templates..."
                : `Add ${missingHftTemplates.length} HFT Starter Strategies`}
            </button>
          )}
          <button
            className="btn-ok"
            disabled={generating}
            onClick={() => void handleGenerate50kHftTicks()}
          >
            <IconZap size={13} />{" "}
            {generating ? "Generating 50k Ticks..." : "Generate 50,000-Tick 1ms HFT Benchmark"}
          </button>
        </div>
      </div>

      {/* Section 1: Microstructure Alpha Profiler Controls & Report */}
      <div className="card" style={{ marginBottom: 14 }}>
        <div
          style={{
            display: "flex",
            gap: 10,
            flexWrap: "wrap",
            alignItems: "flex-end",
            marginBottom: report ? 14 : 0,
          }}
        >
          <div className="form-row" style={{ minWidth: 270 }}>
            <label>Tick / L2 Order-Book Dataset</label>
            <select value={dataset} onChange={(e) => setDataset(e.target.value)}>
              {datasets.map((d) => (
                <option key={d.name} value={d.name}>
                  {d.name} (
                  {d.schema_kind === "order_book_l2"
                    ? "L2 DEPTH"
                    : d.is_tick
                      ? "TICK"
                      : d.resolution.toUpperCase()}{" "}
                  · {d.row_count.toLocaleString()} rows · {d.symbols.join(",")})
                </option>
              ))}
            </select>
          </div>
          <button
            className="btn-primary"
            disabled={analyzing || !dataset}
            onClick={() => void handleRunProfiler()}
          >
            <IconPlay size={13} />{" "}
            {analyzing ? "Profiling in Rust..." : "Run Microstructure Alpha Profiler"}
          </button>
          {report && (
            <span className="mono muted" style={{ fontSize: 12, marginLeft: "auto" }}>
              Rust O(N) Scan: <strong>{report.tick_count.toLocaleString()}</strong> ticks on{" "}
              <strong>{report.symbol}</strong> in <strong>{report.elapsed_ms} ms</strong>
            </span>
          )}
        </div>

        {report && (
          <>
            <div className="kpi-grid" style={{ marginBottom: 14 }}>
              <div className="kpi-box">
                <div className="kpi-label">Ticks / Horizon</div>
                <div className="kpi-val">{report.tick_count.toLocaleString()}</div>
                <div className="kpi-sub">
                  Span {report.duration_secs.toFixed(1)}s · {report.symbol}
                </div>
              </div>
              <div className="kpi-box">
                <div className="kpi-label">Avg / P95 Spread</div>
                <div className="kpi-val">{report.avg_spread_bps.toFixed(2)} bps</div>
                <div className="kpi-sub">P95 {report.p95_spread_bps.toFixed(2)} bps</div>
              </div>
              <div className="kpi-box">
                <div className="kpi-label">Stoikov |Micro - Mid|</div>
                <div className="kpi-val num-pos">
                  {report.avg_microprice_div_abs_bps.toFixed(3)} bps
                </div>
                <div className="kpi-sub">Volume-weighted BBO lead</div>
              </div>
              <div className="kpi-box">
                <div className="kpi-label">VPIN Flow Toxicity</div>
                <div
                  className={`kpi-val ${
                    report.avg_vpin >= 0.65 ? "num-neg" : "num-pos"
                  }`}
                >
                  {report.avg_vpin.toFixed(3)}
                </div>
                <div className="kpi-sub">
                  Peak {report.max_vpin.toFixed(3)} · Toxic {report.toxic_flow_pct.toFixed(1)}%
                </div>
              </div>
              <div className="kpi-box">
                <div className="kpi-label">Tick Arrival Rate</div>
                <div className="kpi-val">{report.avg_tick_rate_hz.toFixed(1)} Hz</div>
                <div className="kpi-sub">Peak {report.peak_tick_rate_hz.toFixed(0)} Hz</div>
              </div>
              <div className="kpi-box">
                <div className="kpi-label">Tick Vol / Kyle&apos;s λ</div>
                <div className="kpi-val">{report.avg_realized_vol_bps.toFixed(2)} bps</div>
                <div className="kpi-sub">λ = {report.avg_kyle_lambda.toFixed(4)} bp/unit</div>
              </div>
              <div className="kpi-box" data-testid="hft-markout-kpi">
                <div className="kpi-label">Maker Markout (1s / 5s / 30s)</div>
                <div
                  className={`kpi-val ${
                    (report.maker_markout_5s_bps ?? 0) >= 0 ? "num-pos" : "num-neg"
                  }`}
                >
                  {(report.maker_markout_5s_bps ?? 0) >= 0 ? "+" : ""}
                  {(report.maker_markout_5s_bps ?? 0).toFixed(2)} bps
                </div>
                <div className="kpi-sub">
                  1s {(report.maker_markout_1s_bps ?? 0).toFixed(2)} · 30s{" "}
                  {(report.maker_markout_30s_bps ?? 0).toFixed(2)} bps
                </div>
              </div>
            </div>

            {report.maker_markout_curve && report.maker_markout_curve.length > 0 && (
              <div
                style={{
                  marginBottom: 12,
                  padding: "8px 12px",
                  borderRadius: 8,
                  border: "1px solid var(--border)",
                  background: "var(--bg-elevated)",
                  fontSize: 11.5,
                  display: "flex",
                  flexWrap: "wrap",
                  gap: 14,
                  alignItems: "center",
                }}
                data-testid="hft-markout-curve"
              >
                <strong>Post-Fill Adverse Selection Markout Curve:</strong>
                {report.maker_markout_curve.map((pt) => (
                  <span key={pt.horizon_secs} className="mono">
                    +{pt.horizon_secs}s:{" "}
                    <span
                      className={
                        pt.avg_combined_markout_bps >= 0 ? "num-pos" : "num-neg"
                      }
                    >
                      {pt.avg_combined_markout_bps >= 0 ? "+" : ""}
                      {pt.avg_combined_markout_bps.toFixed(2)} bps
                    </span>{" "}
                    <span className="muted">(n={pt.sample_count})</span>
                  </span>
                ))}
              </div>
            )}

            <div style={{ marginBottom: 14 }}>
              <div className="card-title">
                <span>Multi-Horizon Predictive Information Coefficient (IC) &amp; Quantile Alpha Matrix</span>
                <span className="muted" style={{ fontSize: 11 }}>
                  Pearson correlation vs forward +1 / +5 / +20 / +100 tick mid-price return (bps)
                </span>
              </div>
              <div style={{ overflowX: "auto" }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Microstructure Signal</th>
                      <th>IC (+1 Tick)</th>
                      <th>IC (+5 Ticks)</th>
                      <th>IC (+20 Ticks)</th>
                      <th>IC (+100 Ticks)</th>
                      <th>5-Tick Hit Rate</th>
                      <th>Top-15% Edge (+5T)</th>
                      <th>Alpha Verdict</th>
                    </tr>
                  </thead>
                  <tbody>
                    {report.signal_alpha.map((row) => {
                      const verd = icVerdict(row.ic_5_tick);
                      return (
                        <tr key={row.signal_name}>
                          <td style={{ fontWeight: 600 }}>{row.signal_name}</td>
                          <td className={`mono ${row.ic_1_tick >= 0 ? "num-pos" : "num-neg"}`}>
                            {row.ic_1_tick >= 0 ? "+" : ""}
                            {row.ic_1_tick.toFixed(4)}
                          </td>
                          <td className={`mono ${row.ic_5_tick >= 0 ? "num-pos" : "num-neg"}`}>
                            {row.ic_5_tick >= 0 ? "+" : ""}
                            {row.ic_5_tick.toFixed(4)}
                          </td>
                          <td className={`mono ${row.ic_20_tick >= 0 ? "num-pos" : "num-neg"}`}>
                            {row.ic_20_tick >= 0 ? "+" : ""}
                            {row.ic_20_tick.toFixed(4)}
                          </td>
                          <td className={`mono ${row.ic_100_tick >= 0 ? "num-pos" : "num-neg"}`}>
                            {row.ic_100_tick >= 0 ? "+" : ""}
                            {row.ic_100_tick.toFixed(4)}
                          </td>
                          <td className="mono">{row.hit_rate_5_tick_pct.toFixed(1)}%</td>
                          <td
                            className={`mono ${
                              row.top_quantile_edge_5_tick_bps >= 0 ? "num-pos" : "num-neg"
                            }`}
                          >
                            {row.top_quantile_edge_5_tick_bps >= 0 ? "+" : ""}
                            {row.top_quantile_edge_5_tick_bps.toFixed(3)} bps
                          </td>
                          <td>
                            <span className={`badge ${verd.cls}`}>{verd.label}</span>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </div>

            <div className="auto-card-grid">
              <div
                style={{
                  padding: 10,
                  borderRadius: 8,
                  border: "1px solid var(--border)",
                  background: "var(--bg-elevated)",
                }}
              >
                <div className="card-title">
                  <span>Stoikov Microprice Divergence (bps) &amp; OFI Z-Score</span>
                </div>
                <HftSignalSvgChart points={report.series} mode="alpha" />
              </div>
              <div
                style={{
                  padding: 10,
                  borderRadius: 8,
                  border: "1px solid var(--border)",
                  background: "var(--bg-elevated)",
                }}
              >
                <div className="card-title">
                  <span>VPIN Order-Flow Toxicity &amp; Bid-Ask Spread Dynamics</span>
                </div>
                <HftSignalSvgChart points={report.series} mode="toxicity" />
              </div>
            </div>
          </>
        )}
      </div>

      {/* Section 2: Rayon Multi-Core Gateway Latency & FIFO Queue Decay Simulator */}
      <div className="card">
        <div className="card-title" style={{ flexWrap: "wrap", gap: 8 }}>
          <span>
            Rayon Parallel Gateway-Latency Sensitivity &amp; FIFO Queue-Position Simulator
          </span>
          <div style={{ display: "flex", gap: 6 }}>
            {projectId && (
              <>
                <button
                  className="btn-sm"
                  onClick={() => navigate(`/?project=${encodeURIComponent(projectId)}`)}
                >
                  <IconCode size={12} /> Open Strategy in IDE
                </button>
                <button
                  className="btn-sm btn-accent"
                  onClick={() => navigate("/paper")}
                >
                  <IconActivity size={12} /> Deploy to Live HFT Paper
                </button>
              </>
            )}
          </div>
        </div>

        <div
          style={{
            display: "flex",
            gap: 10,
            flexWrap: "wrap",
            alignItems: "flex-end",
            marginBottom: 14,
          }}
        >
          <div className="form-row" style={{ minWidth: 250 }}>
            <label>Dynamic HFT Strategy</label>
            <select value={projectId} onChange={(e) => setProjectId(e.target.value)}>
              {projects.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.manifest.name} ({p.manifest.language.toUpperCase()})
                </option>
              ))}
            </select>
          </div>

          <div className="form-row" style={{ minWidth: 225 }}>
            <label>Gateway Latency Grid (μs)</label>
            <input
              className="mono"
              value={latenciesInput}
              onChange={(e) => setLatenciesInput(e.target.value)}
              placeholder="0, 25, 100, 500, 2000, 10000"
            />
          </div>

          <div className="form-row" style={{ minWidth: 190 }}>
            <label>Fee / Rebate Tier</label>
            <select
              value={preset}
              onChange={(e) => setPreset(e.target.value as BrokeragePreset)}
            >
              <option value="hft_maker_rebate">HFT Maker Rebate (-0.20 / +0.30 bps)</option>
              <option value="zero_commission">Zero Commission (0 / 0 bps)</option>
              <option value="binance_futures">Binance VIP / Futures</option>
              <option value="interactive_brokers">Interactive Brokers (IBKR)</option>
            </select>
          </div>

          <div className="form-row" style={{ width: 105 }}>
            <label>Capital ($)</label>
            <input
              type="number"
              value={initialCash}
              onChange={(e) => setInitialCash(Number(e.target.value))}
            />
          </div>

          <label
            style={{
              display: "inline-flex",
              alignItems: "center",
              gap: 6,
              fontSize: 12,
              paddingBottom: 6,
              cursor: "pointer",
            }}
          >
            <input
              type="checkbox"
              checked={queueModel}
              onChange={(e) => setQueueModel(e.target.checked)}
            />
            FIFO Queue-Ahead Fill Model
          </label>

          <button
            className="btn-primary"
            disabled={sweeping || !projectId || !dataset}
            onClick={() => void handleRunLatencySweep()}
          >
            <IconZap size={13} />{" "}
            {sweeping ? "Running Parallel Sweep..." : "Run Rayon Latency Sweep"}
          </button>
        </div>

        {!sweep ? (
          <div
            className="muted"
            style={{
              padding: 26,
              textAlign: "center",
              border: "1px dashed var(--border)",
              borderRadius: 8,
            }}
          >
            Select an HFT strategy (e.g. <strong>Avellaneda-Stoikov HFT Market Maker</strong> or{" "}
            <strong>OFI + Microprice HFT Alpha Sniper</strong>) and click{" "}
            <strong>Run Rayon Latency Sweep</strong> to quantify how gateway latency (0 μs → 10 ms),
            FIFO queue priority, and Maker rebates impact net PnL.
          </div>
        ) : (
          <>
            <div
              style={{
                padding: "9px 12px",
                borderRadius: 8,
                border: "1px solid var(--border)",
                background: "var(--bg-elevated)",
                marginBottom: 12,
                display: "flex",
                justifyContent: "space-between",
                flexWrap: "wrap",
                gap: 10,
                fontSize: 12,
              }}
            >
              <span>
                Strategy: <strong>{sweep.project_name}</strong> on{" "}
                <code className="mono">{sweep.dataset}</code> · Rayon Parallel Wall-Time:{" "}
                <strong>{sweep.elapsed_ms} ms</strong> ({sweep.trials.length} full backtests)
              </span>
              <span>
                Alpha Half-Life:{" "}
                <strong>
                  {sweep.alpha_half_life_us != null
                    ? fmtLatencyUs(sweep.alpha_half_life_us)
                    : "Resilient across tested grid (> 10 ms)"}
                </strong>
              </span>
            </div>

            <div style={{ overflowX: "auto" }}>
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Gateway Latency</th>
                    <th>Net PnL</th>
                    <th>Return %</th>
                    <th>Sharpe</th>
                    <th>Max DD</th>
                    <th>Trades</th>
                    <th>Maker Fills</th>
                    <th>Taker Fills</th>
                    <th>Maker Ratio</th>
                    <th>Net Fees / Rebate</th>
                    <th>Order:Trade</th>
                    <th>Rust Engine P50 / P99</th>
                  </tr>
                </thead>
                <tbody>
                  {sweep.trials.map((t) => (
                    <tr key={t.latency_us}>
                      <td className="mono" style={{ fontWeight: 700 }}>
                        {t.latency_us === 0 ? "0 μs (Co-Located)" : fmtLatencyUs(t.latency_us)}
                      </td>
                      <td className={`mono ${t.net_profit >= 0 ? "num-pos" : "num-neg"}`}>
                        {fmtUsd(t.net_profit)}
                      </td>
                      <td className={`mono ${t.total_return_pct >= 0 ? "num-pos" : "num-neg"}`}>
                        {fmtPct(t.total_return_pct)}
                      </td>
                      <td className="mono">{t.sharpe_ratio.toFixed(2)}</td>
                      <td className="mono num-neg">-{t.max_drawdown_pct.toFixed(2)}%</td>
                      <td className="mono">{t.total_trades.toLocaleString()}</td>
                      <td className="mono num-pos">{t.maker_fills.toLocaleString()}</td>
                      <td className="mono">{t.taker_fills.toLocaleString()}</td>
                      <td className="mono">{t.maker_ratio_pct.toFixed(1)}%</td>
                      <td
                        className={`mono ${t.total_fees <= 0 ? "num-pos" : "num-neg"}`}
                        title={
                          t.total_fees < 0
                            ? "Negative fee = Net Maker Rebate credited to cash!"
                            : "Net exchange commissions paid"
                        }
                      >
                        {t.total_fees < 0
                          ? `+${fmtUsd(Math.abs(t.total_fees))} rebate`
                          : fmtUsd(t.total_fees)}
                      </td>
                      <td className="mono">{t.order_to_trade_ratio.toFixed(2)}x</td>
                      <td className="mono num-pos">
                        {fmtLatencyUs(t.engine_p50_us)} / {fmtLatencyUs(t.engine_p99_us)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        )}
      </div>
    </div>
  );
}
