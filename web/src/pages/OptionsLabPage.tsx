import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  api,
  type DatasetInfo,
  type OptionChainResponse,
  type OptionContractQuoteDto,
  type SviSmileDto,
} from "../api";
import { useToast } from "../components/Toast";
import { VolSurfacePanel } from "../components/VolSurfacePanel";

type PayoffPreset = "iron_condor" | "bull_put" | "bear_call" | "straddle" | "short_strangle";

interface PayoffLeg {
  label: string;
  strike: number;
  right: "call" | "put";
  qty: number; // +1 long, -1 short
  mid: number;
  multiplier: number;
}

function sviTotalVariance(svi: SviSmileDto, k: number): number {
  const dk = k - svi.m;
  return svi.a + svi.b * (svi.rho * dk + Math.sqrt(dk * dk + svi.sigma * svi.sigma));
}

function buildPresetLegs(
  preset: PayoffPreset,
  calls: OptionContractQuoteDto[],
  puts: OptionContractQuoteDto[]
): PayoffLeg[] {
  const sortedC = [...calls].sort((a, b) => a.strike - b.strike);
  const sortedP = [...puts].sort((a, b) => a.strike - b.strike);
  if (sortedC.length < 2 || sortedP.length < 2) return [];
  const midOf = (c: OptionContractQuoteDto) =>
    c.bid > 0 && c.ask >= c.bid ? (c.bid + c.ask) * 0.5 : Math.max(c.bid, c.ask, 0.01);
  const pickAtm = (arr: OptionContractQuoteDto[]) => arr[Math.floor(arr.length / 2)]!;

  if (preset === "straddle") {
    const c = pickAtm(sortedC);
    const p = sortedP.find((x) => Math.abs(x.strike - c.strike) < 1e-6) ?? pickAtm(sortedP);
    return [
      { label: `Long ${c.strike}C`, strike: c.strike, right: "call", qty: 1, mid: midOf(c), multiplier: c.multiplier },
      { label: `Long ${p.strike}P`, strike: p.strike, right: "put", qty: 1, mid: midOf(p), multiplier: p.multiplier },
    ];
  }
  const spIdx = Math.max(1, Math.floor(sortedP.length * 0.35));
  const lpIdx = Math.max(0, spIdx - 1);
  const scIdx = Math.min(sortedC.length - 2, Math.floor(sortedC.length * 0.65));
  const lcIdx = Math.min(sortedC.length - 1, scIdx + 1);
  const lp = sortedP[lpIdx]!;
  const sp = sortedP[spIdx]!;
  const sc = sortedC[scIdx]!;
  const lc = sortedC[lcIdx]!;

  if (preset === "bull_put") {
    return [
      { label: `Long ${lp.strike}P`, strike: lp.strike, right: "put", qty: 1, mid: midOf(lp), multiplier: lp.multiplier },
      { label: `Short ${sp.strike}P`, strike: sp.strike, right: "put", qty: -1, mid: midOf(sp), multiplier: sp.multiplier },
    ];
  }
  if (preset === "bear_call") {
    return [
      { label: `Short ${sc.strike}C`, strike: sc.strike, right: "call", qty: -1, mid: midOf(sc), multiplier: sc.multiplier },
      { label: `Long ${lc.strike}C`, strike: lc.strike, right: "call", qty: 1, mid: midOf(lc), multiplier: lc.multiplier },
    ];
  }
  if (preset === "short_strangle") {
    return [
      { label: `Short ${sp.strike}P`, strike: sp.strike, right: "put", qty: -1, mid: midOf(sp), multiplier: sp.multiplier },
      { label: `Short ${sc.strike}C`, strike: sc.strike, right: "call", qty: -1, mid: midOf(sc), multiplier: sc.multiplier },
    ];
  }
  return [
    { label: `Long ${lp.strike}P`, strike: lp.strike, right: "put", qty: 1, mid: midOf(lp), multiplier: lp.multiplier },
    { label: `Short ${sp.strike}P`, strike: sp.strike, right: "put", qty: -1, mid: midOf(sp), multiplier: sp.multiplier },
    { label: `Short ${sc.strike}C`, strike: sc.strike, right: "call", qty: -1, mid: midOf(sc), multiplier: sc.multiplier },
    { label: `Long ${lc.strike}C`, strike: lc.strike, right: "call", qty: 1, mid: midOf(lc), multiplier: lc.multiplier },
  ];
}

export const OptionsLabPage: React.FC = () => {
  const { notify } = useToast();
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [selectedDs, setSelectedDs] = useState<string>("");
  const [snapshotIdx, setSnapshotIdx] = useState<number>(0);
  const [chain, setChain] = useState<OptionChainResponse | null>(null);
  const [selectedExpiry, setSelectedExpiry] = useState<number>(0);
  const [preset, setPreset] = useState<PayoffPreset>("iron_condor");
  const [loading, setLoading] = useState(false);
  const [generating, setGenerating] = useState(false);

  const loadDatasets = useCallback(async () => {
    try {
      const all = await api.listDatasets();
      const optDs = all.filter((d) => d.schema_kind === "option_chain");
      setDatasets(optDs);
      if (optDs.length > 0 && !optDs.some((d) => d.name === selectedDs)) {
        setSelectedDs(optDs[0]!.name);
        setSnapshotIdx(0);
      }
    } catch (err) {
      notify(err instanceof Error ? err.message : String(err), "err");
    }
  }, [notify, selectedDs]);

  const loadChain = useCallback(
    async (dsName: string, idx: number) => {
      if (!dsName) return;
      setLoading(true);
      try {
        const res = await api.getDatasetOptionChain(dsName, idx);
        setChain(res);
        const exps = Array.from(new Set(res.contracts.map((c) => c.expiry_ymd))).sort((a, b) => a - b);
        if (exps.length > 0) {
          setSelectedExpiry((prev) => (exps.includes(prev) ? prev : exps[0]!));
        }
      } catch (err) {
        notify(err instanceof Error ? err.message : String(err), "err");
      } finally {
        setLoading(false);
      }
    },
    [notify]
  );

  useEffect(() => {
    loadDatasets();
  }, [loadDatasets]);

  useEffect(() => {
    if (selectedDs) {
      loadChain(selectedDs, snapshotIdx);
    }
  }, [selectedDs, snapshotIdx, loadChain]);

  const handleGenerate = async () => {
    setGenerating(true);
    try {
      const name = `synth-spy-options-${Date.now().toString().slice(-4)}`;
      await api.generateSynthOptions({
        name,
        spec: {
          underlying: "SPY",
          snapshots: 24,
          start_spot: 500,
          atm_iv: 0.22,
          skew_slope: -0.25,
          smile_curvature: 0.45,
          dtes: [14, 30, 60],
          strikes_each_side: 5,
        },
      });
      notify(`Generated option chain dataset ${name}`, "ok");
      await loadDatasets();
      setSnapshotIdx(0);
      setSelectedDs(name);
    } catch (err) {
      notify(err instanceof Error ? err.message : String(err), "err");
    } finally {
      setGenerating(false);
    }
  };

  const expiries = useMemo(() => {
    if (!chain) return [];
    return Array.from(new Set(chain.contracts.map((c) => c.expiry_ymd))).sort((a, b) => a - b);
  }, [chain]);

  const { strikes, callsByStrike, putsByStrike, activeSvi } = useMemo(() => {
    const callsMap = new Map<number, OptionContractQuoteDto>();
    const putsMap = new Map<number, OptionContractQuoteDto>();
    if (!chain || !selectedExpiry) {
      return { strikes: [] as number[], callsByStrike: callsMap, putsByStrike: putsMap, activeSvi: undefined as SviSmileDto | undefined };
    }
    for (const c of chain.contracts) {
      if (c.expiry_ymd !== selectedExpiry) continue;
      if (c.right === "call") callsMap.set(c.strike, c);
      else putsMap.set(c.strike, c);
    }
    const allStrikes = Array.from(new Set([...callsMap.keys(), ...putsMap.keys()])).sort((a, b) => a - b);
    const svi = chain.svi_smiles.find((s) => s.expiry_ymd === selectedExpiry);
    return { strikes: allStrikes, callsByStrike: callsMap, putsByStrike: putsMap, activeSvi: svi };
  }, [chain, selectedExpiry]);

  const payoffData = useMemo(() => {
    const spot = chain?.underlying_price ?? 0;
    if (!spot || strikes.length < 2) return null;
    const legs = buildPresetLegs(
      preset,
      Array.from(callsByStrike.values()),
      Array.from(putsByStrike.values())
    );
    if (legs.length === 0) return null;
    const minS = spot * 0.82;
    const maxS = spot * 1.18;
    const steps = 60;
    const pts: Array<{ s: number; pnl: number }> = [];
    for (let i = 0; i <= steps; i++) {
      const s = minS + ((maxS - minS) * i) / steps;
      let pnl = 0;
      for (const leg of legs) {
        const intr = leg.right === "call" ? Math.max(0, s - leg.strike) : Math.max(0, leg.strike - s);
        pnl += (intr - leg.mid) * leg.qty * leg.multiplier;
      }
      pts.push({ s, pnl });
    }
    const pnls = pts.map((p) => p.pnl);
    const maxProfit = Math.max(...pnls);
    const maxLoss = Math.min(...pnls);
    return { legs, pts, minS, maxS, maxProfit, maxLoss, spot };
  }, [chain, strikes, callsByStrike, putsByStrike, preset]);

  const smileData = useMemo(() => {
    const spot = chain?.underlying_price ?? 0;
    if (!spot || strikes.length === 0) return null;
    const pts = strikes
      .map((k) => {
        const c = callsByStrike.get(k);
        const p = putsByStrike.get(k);
        const iv = k >= spot ? (c?.mark_iv ?? p?.mark_iv ?? 0) : (p?.mark_iv ?? c?.mark_iv ?? 0);
        return { k, ivPct: iv * 100 };
      })
      .filter((x) => x.ivPct > 0);
    if (pts.length === 0) return null;
    const sviPts: Array<{ k: number; ivPct: number }> = [];
    if (activeSvi && activeSvi.t_years > 1e-6) {
      const kMin = Math.min(...pts.map((p) => p.k));
      const kMax = Math.max(...pts.map((p) => p.k));
      const fwd =
        spot *
        Math.exp(((chain?.risk_free_rate ?? 0) - (chain?.dividend_yield ?? 0)) * activeSvi.t_years);
      for (let i = 0; i <= 40; i++) {
        const k = kMin + ((kMax - kMin) * i) / 40;
        const logM = Math.log(k / Math.max(fwd, 1e-6));
        const w = Math.max(1e-6, sviTotalVariance(activeSvi, logM));
        sviPts.push({ k, ivPct: Math.sqrt(w / activeSvi.t_years) * 100 });
      }
    }
    const allIv = [...pts.map((p) => p.ivPct), ...sviPts.map((p) => p.ivPct)];
    return { pts, sviPts, minIv: Math.min(...allIv) - 1, maxIv: Math.max(...allIv) + 1 };
  }, [chain, strikes, callsByStrike, putsByStrike, activeSvi]);

  return (
    <div className="page-pad" style={{ display: "flex", flexDirection: "column", gap: 14 }}>
      <div className="card" style={{ display: "flex", flexWrap: "wrap", gap: 12, alignItems: "center", justifyContent: "space-between" }}>
        <div>
          <h2 style={{ margin: 0, fontSize: 18 }}>Options Lab &amp; Volatility Surface</h2>
          <div className="muted" style={{ fontSize: 12 }}>
            BSM / BAW pricing, Halley-Brent IV, SVI smile fitting, multi-leg payoff diagrams &amp; Greeks inspection
          </div>
        </div>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "center" }}>
          <select
            aria-label="Option Chain Dataset"
            className="input"
            value={selectedDs}
            onChange={(e) => {
              setSelectedDs(e.target.value);
              setSnapshotIdx(0);
            }}
            style={{ minWidth: 200 }}
          >
            {datasets.length === 0 && <option value="">No option datasets</option>}
            {datasets.map((d) => (
              <option key={d.name} value={d.name}>
                {d.name}
              </option>
            ))}
          </select>
          {(chain?.snapshot_count ?? 0) > 1 && (
            <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
              <button
                type="button"
                className="btn"
                aria-label="Previous Snapshot"
                disabled={loading || snapshotIdx <= 0}
                onClick={() => setSnapshotIdx((i) => Math.max(0, i - 1))}
              >
                Prev
              </button>
              <span className="mono muted" style={{ fontSize: 12 }}>
                Snapshot {snapshotIdx + 1} / {chain?.snapshot_count ?? 1}
              </span>
              <button
                type="button"
                className="btn"
                aria-label="Next Snapshot"
                disabled={loading || snapshotIdx + 1 >= (chain?.snapshot_count ?? 1)}
                onClick={() =>
                  setSnapshotIdx((i) =>
                    Math.min(Math.max(0, (chain?.snapshot_count ?? 1) - 1), i + 1)
                  )
                }
              >
                Next
              </button>
            </div>
          )}
          {expiries.length > 0 && (
            <select
              aria-label="Expiry Date"
              className="input"
              value={selectedExpiry}
              onChange={(e) => setSelectedExpiry(Number(e.target.value))}
            >
              {expiries.map((exp) => (
                <option key={exp} value={exp}>
                  Expiry {exp}
                </option>
              ))}
            </select>
          )}
          <button
            type="button"
            className="btn btn-primary"
            onClick={handleGenerate}
            disabled={generating}
          >
            {generating ? "Generating..." : "Generate Synthetic Chain"}
          </button>
        </div>
      </div>

      {chain && (
        <div className="kpi-grid" style={{ gridTemplateColumns: "repeat(auto-fit, minmax(170px, 1fr))" }}>
          <div className="card kpi-card">
            <div className="kpi-label">Underlying Spot</div>
            <div className="kpi-value mono">{chain.underlying} ${chain.underlying_price.toFixed(2)}</div>
          </div>
          <div className="card kpi-card">
            <div className="kpi-label">Risk-Free Rate</div>
            <div className="kpi-value mono">{(chain.risk_free_rate * 100).toFixed(2)}%</div>
          </div>
          <div className="card kpi-card">
            <div className="kpi-label">Contracts (Expiry)</div>
            <div className="kpi-value mono">{strikes.length * 2}</div>
          </div>
          {activeSvi && (
            <div className="card kpi-card">
              <div className="kpi-label">SVI Parameters</div>
              <div className="kpi-value mono">
                rho={activeSvi.rho.toFixed(2)} sig={activeSvi.sigma.toFixed(2)}
              </div>
              <div className="kpi-sub mono">
                a={activeSvi.a.toFixed(4)} b={activeSvi.b.toFixed(3)}
              </div>
            </div>
          )}
        </div>
      )}

      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(380px, 1fr))", gap: 14 }}>
        <div className="card">
          <div className="card-title" style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
            <span>Multi-Leg Expiration Payoff</span>
            <select
              aria-label="Payoff Strategy"
              className="input"
              value={preset}
              onChange={(e) => setPreset(e.target.value as PayoffPreset)}
              style={{ width: 170 }}
            >
              <option value="iron_condor">Iron Condor</option>
              <option value="bull_put">Bull Put Vertical</option>
              <option value="bear_call">Bear Call Vertical</option>
              <option value="straddle">Long Straddle</option>
              <option value="short_strangle">Short Strangle</option>
            </select>
          </div>
          {payoffData ? (
            <>
              <svg viewBox="0 0 460 190" style={{ width: "100%", height: 190 }}>
                {(() => {
                  const W = 420;
                  const H = 140;
                  const ox = 28;
                  const oy = 18;
                  const yMin = Math.min(payoffData.maxLoss, -100);
                  const yMax = Math.max(payoffData.maxProfit, 100);
                  const spanY = Math.max(1, yMax - yMin);
                  const xOf = (s: number) => ox + ((s - payoffData.minS) / (payoffData.maxS - payoffData.minS)) * W;
                  const yOf = (p: number) => oy + H - ((p - yMin) / spanY) * H;
                  const path = payoffData.pts
                    .map((pt, i) => `${i === 0 ? "M" : "L"} ${xOf(pt.s).toFixed(1)} ${yOf(pt.pnl).toFixed(1)}`)
                    .join(" ");
                  const zeroY = yOf(0);
                  const spotX = xOf(payoffData.spot);
                  return (
                    <>
                      <line x1={ox} y1={zeroY} x2={ox + W} y2={zeroY} stroke="var(--border)" strokeDasharray="4 3" />
                      <line x1={spotX} y1={oy} x2={spotX} y2={oy + H} stroke="var(--accent)" strokeDasharray="3 3" opacity={0.7} />
                      <path d={path} fill="none" stroke="var(--good, #16a34a)" strokeWidth={2.2} />
                      <text x={spotX + 4} y={oy + 11} fontSize={10} fill="var(--accent)">Spot ${payoffData.spot.toFixed(0)}</text>
                      <text x={ox} y={oy + H + 18} fontSize={10} fill="var(--muted)">${payoffData.minS.toFixed(0)}</text>
                      <text x={ox + W - 36} y={oy + H + 18} fontSize={10} fill="var(--muted)">${payoffData.maxS.toFixed(0)}</text>
                    </>
                  );
                })()}
              </svg>
              <div style={{ display: "flex", gap: 14, flexWrap: "wrap", fontSize: 12, marginTop: 6 }}>
                <span className="num-pos mono">Max P&amp;L: +${payoffData.maxProfit.toFixed(0)}</span>
                <span className="num-neg mono">Min P&amp;L: ${payoffData.maxLoss.toFixed(0)}</span>
                <span className="muted mono">{payoffData.legs.map((l) => l.label).join(" · ")}</span>
              </div>
            </>
          ) : (
            <div className="muted" style={{ fontSize: 12 }}>Select an option chain dataset to render payoff.</div>
          )}
        </div>

        <div className="card">
          <div className="card-title">SVI Volatility Smile (Expiry {selectedExpiry || "—"})</div>
          {smileData ? (
            <svg viewBox="0 0 460 190" style={{ width: "100%", height: 190 }}>
              {(() => {
                const W = 420;
                const H = 140;
                const ox = 28;
                const oy = 18;
                const kMin = Math.min(...smileData.pts.map((p) => p.k));
                const kMax = Math.max(...smileData.pts.map((p) => p.k));
                const spanK = Math.max(1e-6, kMax - kMin);
                const spanV = Math.max(1, smileData.maxIv - smileData.minIv);
                const xOf = (k: number) => ox + ((k - kMin) / spanK) * W;
                const yOf = (v: number) => oy + H - ((v - smileData.minIv) / spanV) * H;
                const sviPath = smileData.sviPts
                  .map((pt, i) => `${i === 0 ? "M" : "L"} ${xOf(pt.k).toFixed(1)} ${yOf(pt.ivPct).toFixed(1)}`)
                  .join(" ");
                return (
                  <>
                    {sviPath && <path d={sviPath} fill="none" stroke="var(--accent)" strokeWidth={2} />}
                    {smileData.pts.map((pt) => (
                      <circle
                        key={pt.k}
                        cx={xOf(pt.k)}
                        cy={yOf(pt.ivPct)}
                        r={3.5}
                        fill="var(--warn, #f59e0b)"
                      />
                    ))}
                    <text x={ox} y={oy + 10} fontSize={10} fill="var(--muted)">{smileData.maxIv.toFixed(1)}%</text>
                    <text x={ox} y={oy + H - 2} fontSize={10} fill="var(--muted)">{smileData.minIv.toFixed(1)}%</text>
                    <text x={ox} y={oy + H + 18} fontSize={10} fill="var(--muted)">K={kMin.toFixed(0)}</text>
                    <text x={ox + W - 44} y={oy + H + 18} fontSize={10} fill="var(--muted)">K={kMax.toFixed(0)}</text>
                  </>
                );
              })()}
            </svg>
          ) : (
            <div className="muted" style={{ fontSize: 12 }}>
              {loading ? "Loading option chain..." : "No implied volatility data available."}
            </div>
          )}
        </div>
      </div>

      {chain && chain.svi_smiles.length > 1 && (
        <div className="card">
          <div className="card-title">ATM Implied Volatility Term Structure</div>
          <div style={{ display: "flex", gap: 18, flexWrap: "wrap" }}>
            {chain.svi_smiles.map((s) => {
              const atmVar = Math.max(1e-6, sviTotalVariance(s, 0));
              const atmIvPct = Math.sqrt(atmVar / Math.max(s.t_years, 1e-6)) * 100;
              return (
                <div key={s.expiry_ymd} className="mono" style={{ fontSize: 12 }}>
                  <span className="muted">{s.expiry_ymd} ({Math.round(s.t_years * 365)}d): </span>
                  <strong>{atmIvPct.toFixed(2)}%</strong>
                </div>
              );
            })}
          </div>
        </div>
      )}

      <VolSurfacePanel
        dataset={selectedDs}
        spot={chain?.underlying_price ?? 0}
        selectedExpiry={selectedExpiry}
        contracts={chain?.contracts ?? []}
      />

      <div className="card">
        <div className="card-title">Option Chain Ladder — Calls | Strike | Puts</div>
        <div style={{ overflowX: "auto" }}>
          <table>
            <thead>
              <tr>
                <th>Bid</th>
                <th>Ask</th>
                <th>IV %</th>
                <th>Delta</th>
                <th>Gamma</th>
                <th>Vega</th>
                <th style={{ textAlign: "center" }}>Strike</th>
                <th>Bid</th>
                <th>Ask</th>
                <th>IV %</th>
                <th>Delta</th>
                <th>Gamma</th>
                <th>Vega</th>
              </tr>
            </thead>
            <tbody>
              {strikes.map((k) => {
                const c = callsByStrike.get(k);
                const p = putsByStrike.get(k);
                return (
                  <tr key={k}>
                    <td className="mono">{c ? c.bid.toFixed(2) : "—"}</td>
                    <td className="mono">{c ? c.ask.toFixed(2) : "—"}</td>
                    <td className="mono">{c ? (c.mark_iv * 100).toFixed(1) : "—"}</td>
                    <td className="mono num-pos">{c?.greeks ? c.greeks.delta.toFixed(2) : "—"}</td>
                    <td className="mono muted">{c?.greeks ? c.greeks.gamma.toFixed(4) : "—"}</td>
                    <td className="mono muted">{c?.greeks ? c.greeks.vega_per_vol_pt.toFixed(3) : "—"}</td>
                    <td className="mono" style={{ textAlign: "center", fontWeight: 700 }}>{k.toFixed(1)}</td>
                    <td className="mono">{p ? p.bid.toFixed(2) : "—"}</td>
                    <td className="mono">{p ? p.ask.toFixed(2) : "—"}</td>
                    <td className="mono">{p ? (p.mark_iv * 100).toFixed(1) : "—"}</td>
                    <td className="mono num-neg">{p?.greeks ? p.greeks.delta.toFixed(2) : "—"}</td>
                    <td className="mono muted">{p?.greeks ? p.greeks.gamma.toFixed(4) : "—"}</td>
                    <td className="mono muted">{p?.greeks ? p.greeks.vega_per_vol_pt.toFixed(3) : "—"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
