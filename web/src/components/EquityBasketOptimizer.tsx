import { useState } from "react";
import {
  api,
  type EquityBasketAssetInput,
  type EquityBasketOptimizeResult,
  type EquityMandateMode,
} from "../api";
import { useToast } from "./Toast";

const DEFAULT_ASSETS: EquityBasketAssetInput[] = [
  { symbol: "AAPL", alpha: 0.08, beta: 1.15, sector: "information_technology", adv_usd: 8_000_000_000, prev_weight: 0.0, benchmark_weight: 0.2, volatility: 0.24 },
  { symbol: "MSFT", alpha: 0.06, beta: 1.05, sector: "information_technology", adv_usd: 6_500_000_000, prev_weight: 0.0, benchmark_weight: 0.2, volatility: 0.22 },
  { symbol: "JPM", alpha: 0.02, beta: 1.1, sector: "financials", adv_usd: 2_500_000_000, prev_weight: 0.0, benchmark_weight: 0.2, volatility: 0.21 },
  { symbol: "XOM", alpha: -0.05, beta: 0.9, sector: "energy", adv_usd: 2_000_000_000, prev_weight: 0.0, benchmark_weight: 0.2, volatility: 0.26 },
  { symbol: "DUK", alpha: -0.07, beta: 0.55, sector: "utilities", adv_usd: 600_000_000, prev_weight: 0.0, benchmark_weight: 0.2, volatility: 0.16 },
];

export function EquityBasketOptimizer() {
  const { notify } = useToast();
  const [mandate, setMandate] = useState<EquityMandateMode>("dollar_neutral_long_short");
  const [grossLeverage, setGrossLeverage] = useState(2.0);
  const [capitalUsd, setCapitalUsd] = useState(1_000_000);
  const [maxWeight, setMaxWeight] = useState(0.6);
  const [maxSectorNet, setMaxSectorNet] = useState(0.6);
  const [turnoverPenalty, setTurnoverPenalty] = useState(0.0);
  const [maxAdvPct, setMaxAdvPct] = useState(0.05);
  const [assetsJson, setAssetsJson] = useState(() => JSON.stringify(DEFAULT_ASSETS, null, 2));
  const [loading, setLoading] = useState(false);
  const [result, setResult] = useState<EquityBasketOptimizeResult | null>(null);

  const runOptimize = async () => {
    let assets: EquityBasketAssetInput[];
    try {
      assets = JSON.parse(assetsJson) as EquityBasketAssetInput[];
      if (!Array.isArray(assets) || assets.length < 2) {
        throw new Error("Provide a JSON array of at least 2 equity assets.");
      }
    } catch (e) {
      notify(`Invalid assets JSON: ${(e as Error).message}`, "err");
      return;
    }
    setLoading(true);
    try {
      const res = await api.optimizeEquityBasket({
        mandate,
        assets,
        gross_leverage: grossLeverage,
        capital_usd: capitalUsd,
        min_weight: mandate === "long_only" ? 0 : -maxWeight,
        max_weight: mandate === "active_extension_13030" ? Math.max(maxWeight, 0.9) : maxWeight,
        max_sector_net_weight: maxSectorNet,
        max_sector_gross_weight: Math.max(maxSectorNet * 2, 1.0),
        turnover_penalty: turnoverPenalty,
        max_adv_pct: maxAdvPct > 0 ? maxAdvPct : null,
      });
      setResult(res);
      notify(
        `Optimized ${Object.keys(res.weights).length} equities (${res.mandate}, net ${(res.net_exposure * 100).toFixed(1)}%)`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="split-workspace" data-testid="equity-basket-optimizer">
      <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
        <div className="card-title">Cross-Sectional Equity Basket Optimizer</div>
        <div className="grid-2">
          <div className="form-row">
            <label>Mandate Mode</label>
            <select
              aria-label="Equity mandate mode"
              value={mandate}
              onChange={(e) => setMandate(e.target.value as EquityMandateMode)}
            >
              <option value="dollar_neutral_long_short">Dollar-Neutral L/S (100/100)</option>
              <option value="active_extension_13030">Active Extension (130/30)</option>
              <option value="long_only">Long-Only</option>
              <option value="benchmark_relative">Benchmark-Relative</option>
            </select>
          </div>
          <div className="form-row">
            <label>Gross Leverage</label>
            <input
              type="number"
              step="0.1"
              min={0.2}
              max={6}
              value={grossLeverage}
              onChange={(e) => setGrossLeverage(Number(e.target.value))}
            />
          </div>
        </div>
        <div className="grid-2">
          <div className="form-row">
            <label>Capital ($)</label>
            <input
              type="number"
              step="10000"
              value={capitalUsd}
              onChange={(e) => setCapitalUsd(Number(e.target.value))}
            />
          </div>
          <div className="form-row">
            <label>Max |Weight|</label>
            <input
              type="number"
              step="0.05"
              min={0.05}
              max={1.5}
              value={maxWeight}
              onChange={(e) => setMaxWeight(Number(e.target.value))}
            />
          </div>
        </div>
        <div className="grid-2">
          <div className="form-row">
            <label>Max Sector Net</label>
            <input
              type="number"
              step="0.05"
              min={0.05}
              max={2}
              value={maxSectorNet}
              onChange={(e) => setMaxSectorNet(Number(e.target.value))}
            />
          </div>
          <div className="form-row">
            <label>L1 Turnover Penalty / Max ADV%</label>
            <div style={{ display: "flex", gap: 6 }}>
              <input
                type="number"
                step="0.005"
                min={0}
                value={turnoverPenalty}
                onChange={(e) => setTurnoverPenalty(Number(e.target.value))}
                placeholder="lambda"
              />
              <input
                type="number"
                step="0.01"
                min={0}
                max={1}
                value={maxAdvPct}
                onChange={(e) => setMaxAdvPct(Number(e.target.value))}
                placeholder="ADV"
              />
            </div>
          </div>
        </div>
        <div className="form-row">
          <label>Asset Inputs (JSON: symbol, alpha, beta, sector, adv_usd, volatility)</label>
          <textarea
            className="mono"
            rows={10}
            value={assetsJson}
            onChange={(e) => setAssetsJson(e.target.value)}
            style={{ fontSize: 11.5 }}
          />
        </div>
        <button className="btn-primary" disabled={loading} onClick={() => void runOptimize()}>
          {loading ? "Solving..." : "Solve Equity Basket Weights"}
        </button>
      </div>

      <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
        <div className="card-title">Target Weights &amp; Risk Exposures</div>
        {!result ? (
          <div className="muted" style={{ padding: 14 }}>
            Configure your mandate, GICS sector caps, and alpha scores, then click &ldquo;Solve Equity Basket Weights&rdquo;.
          </div>
        ) : (
          <>
            <div className="grid-4">
              <div className="kpi-card">
                <div className="kpi-label">Gross / Net</div>
                <div className="kpi-val mono">
                  {(result.gross_exposure * 100).toFixed(1)}% / {(result.net_exposure * 100).toFixed(1)}%
                </div>
                <div className="kpi-sub">
                  L {(result.long_exposure * 100).toFixed(1)}% · S {(result.short_exposure * 100).toFixed(1)}%
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">Portfolio Beta</div>
                <div className="kpi-val mono">{result.portfolio_beta.toFixed(3)}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">Expected Alpha</div>
                <div className="kpi-val mono">{(result.expected_alpha * 100).toFixed(2)}%</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">Turnover / TE</div>
                <div className="kpi-val mono">
                  {(result.estimated_turnover * 100).toFixed(1)}% / {(result.estimated_tracking_error * 100).toFixed(2)}%
                </div>
              </div>
            </div>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Symbol</th>
                  <th>Target Weight</th>
                  <th>Dollar Target</th>
                </tr>
              </thead>
              <tbody>
                {Object.entries(result.weights).map(([sym, wt]) => (
                  <tr key={sym}>
                    <td className="mono">{sym}</td>
                    <td className={`mono ${wt >= 0 ? "text-pos" : "text-neg"}`}>
                      {(wt * 100).toFixed(2)}%
                    </td>
                    <td className="mono">${(wt * capitalUsd).toFixed(0)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            <table className="data-table">
              <thead>
                <tr>
                  <th>GICS Sector</th>
                  <th>Net Exposure</th>
                  <th>Gross Exposure</th>
                </tr>
              </thead>
              <tbody>
                {Object.keys(result.sector_net_exposures).map((sec) => (
                  <tr key={sec}>
                    <td>{sec}</td>
                    <td className="mono">{((result.sector_net_exposures[sec] ?? 0) * 100).toFixed(2)}%</td>
                    <td className="mono">{((result.sector_gross_exposures[sec] ?? 0) * 100).toFixed(2)}%</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </>
        )}
      </div>
    </div>
  );
}
