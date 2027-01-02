import React, { useMemo } from "react";
import {
  fmtLatencyUs,
  fmtPct,
  fmtProvenance,
  fmtTimeShort,
  fmtUsd,
  type BacktestRunRecord,
  type LogEntry,
  type MonteCarloResult,
  type PlotPoint,
} from "../../api";
import { AlgoOrdersPanel } from "../../components/AlgoOrdersPanel";
import {
  CandlestickTradesChart,
  CustomPlotChart,
  DrawdownChart,
  EquityDrawdownChart,
  LatencyTelemetryPanel,
  MonthlyReturnsHeatmap,
  MonteCarloFanChart,
  RollingSharpeChart,
  TradePnlDistributionChart,
} from "../../components/Charts";
import { CurrencyBreakdown } from "../../components/CurrencyBreakdown";
import { GreeksStrip } from "../../components/GreeksStrip";
import { IconExternal, IconPlay } from "../../components/Icons";

export type ResultTab =
  | "tearsheet"
  | "equity"
  | "chart"
  | "montecarlo"
  | "trades"
  | "latency"
  | "plots"
  | "logs";

interface IdeResultsDockProps {
  resultsWidth: number;
  progress: { pct: number; p99_us: number; equity: number } | null;
  result: BacktestRunRecord | null;
  resultTab: ResultTab;
  setResultTab: (t: ResultTab) => void;
  liveLogs: LogEntry[];
  running: boolean;
  hasActiveProject: boolean;
  mcResult: MonteCarloResult | null;
  mcLoading: boolean;
  onRunBacktest: () => void;
  onRunMonteCarlo: () => void;
}

export const IdeResultsDock: React.FC<IdeResultsDockProps> = ({
  resultsWidth,
  progress,
  result,
  resultTab,
  setResultTab,
  liveLogs,
  running,
  hasActiveProject,
  mcResult,
  mcLoading,
  onRunBacktest,
  onRunMonteCarlo,
}) => {
  const groupedPlots = useMemo(() => {
    const map = new Map<string, PlotPoint[]>();
    if (!result) return map;
    for (const pt of result.plots) {
      const arr = map.get(pt.chart) ?? [];
      arr.push(pt);
      map.set(pt.chart, arr);
    }
    return map;
  }, [result]);

  return (
    <section className="ide-results-col" style={{ width: resultsWidth }}>
      {progress && (
        <div
          style={{
            padding: "8px 12px",
            background: "var(--panel)",
            borderBottom: "1px solid var(--border)",
          }}
        >
          <div
            style={{ display: "flex", justifyContent: "space-between", fontSize: 11, marginBottom: 4 }}
            className="mono"
          >
            <span>Rust Engine Executing... {progress.pct.toFixed(0)}%</span>
            <span>
              P99 {fmtLatencyUs(progress.p99_us)} · {fmtUsd(progress.equity)}
            </span>
          </div>
          <div className="progress-track">
            <div className="progress-fill" style={{ width: `${progress.pct}%` }} />
          </div>
        </div>
      )}

      <div className="sub-tabs">
        {(
          [
            ["tearsheet", "Tearsheet"],
            ["equity", "Equity"],
            ["chart", "Chart"],
            ["montecarlo", "Monte Carlo"],
            ["trades", `Trades(${result?.round_trips?.length ?? 0})`],
            ["latency", "Latency"],
            ["plots", "Plots"],
            ["logs", `Logs(${liveLogs.length})`],
          ] as [ResultTab, string][]
        ).map(([id, label]) => (
          <button
            key={id}
            className={`sub-tab ${resultTab === id ? "active" : ""}`}
            onClick={() => setResultTab(id)}
          >
            {label}
          </button>
        ))}
      </div>

      <div className="results-body">
        {!result ? (
          <div className="card" style={{ textAlign: "center", padding: "40px 20px" }}>
            <div style={{ fontSize: 15, fontWeight: 700, marginBottom: 6 }}>
              QuantLab Rust Millisecond Backtest &amp; Tearsheet Dock
            </div>
            <p className="muted" style={{ margin: "0 0 14px" }}>
              Edit any dynamic Rhai or Python <code className="mono">QCAlgorithm</code> strategy on the left and press{" "}
              <code className="mono">F5</code> to compute Alpha/Beta, VaR/CVaR, Monthly Returns, FIFO Round-Trips, 1,000x Monte Carlo bands, and standalone HTML reports.
            </p>
            <button
              className="btn-primary"
              onClick={onRunBacktest}
              disabled={running || !hasActiveProject}
            >
              <IconPlay size={13} /> Run Active Strategy
            </button>
          </div>
        ) : (
          <>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
              <span
                className={`badge ${
                  result.provenance === "real_historical" || result.provenance === "live_recorded"
                    ? "badge-ok"
                    : "badge-muted"
                }`}
              >
                {result.dataset_name} · {fmtProvenance(result.provenance)}
              </span>
              <a
                href={`/api/backtests/${encodeURIComponent(result.id)}/report.html`}
                target="_blank"
                rel="noreferrer"
                className="btn-sm btn-accent"
              >
                <IconExternal size={11} /> Export HTML Report
              </a>
            </div>

            {resultTab === "tearsheet" && (
              <>
                <div className="kpi-grid">
                  <div className="kpi-box">
                    <div className="kpi-label">Total Return</div>
                    <div
                      className={`kpi-val ${
                        result.metrics.total_return_pct >= 0 ? "num-pos" : "num-neg"
                      }`}
                    >
                      {fmtPct(result.metrics.total_return_pct)}
                    </div>
                    <div className="kpi-sub">{fmtUsd(result.metrics.final_equity)}</div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">CAGR / Ann. Vol</div>
                    <div className="kpi-val">{fmtPct(result.metrics.cagr_pct)}</div>
                    <div className="kpi-sub">
                      Vol {result.metrics.annualized_volatility_pct.toFixed(1)}%
                    </div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Sharpe / Sortino</div>
                    <div className="kpi-val">{result.metrics.sharpe_ratio.toFixed(2)}</div>
                    <div className="kpi-sub">Sortino {result.metrics.sortino_ratio.toFixed(2)}</div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Max DD / Ulcer</div>
                    <div className="kpi-val num-neg">
                      -{result.metrics.max_drawdown_pct.toFixed(2)}%
                    </div>
                    <div className="kpi-sub">Ulcer {result.metrics.ulcer_index.toFixed(2)}</div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Alpha / Beta</div>
                    <div className="kpi-val">{fmtPct(result.metrics.alpha_pct, 1)}</div>
                    <div className="kpi-sub">
                      Beta {result.metrics.beta.toFixed(2)} · IR{" "}
                      {result.metrics.information_ratio.toFixed(2)}
                    </div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">VaR 95% / CVaR</div>
                    <div className="kpi-val">{fmtPct(result.metrics.var_95_pct)}</div>
                    <div className="kpi-sub">CVaR {fmtPct(result.metrics.cvar_95_pct)}</div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Win Rate / Payoff</div>
                    <div className="kpi-val">{result.metrics.win_rate_pct.toFixed(1)}%</div>
                    <div className="kpi-sub">
                      Payoff {result.metrics.payoff_ratio.toFixed(2)} · PF{" "}
                      {result.metrics.profit_factor.toFixed(2)}
                    </div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Expectancy / Streak</div>
                    <div
                      className={`kpi-val ${
                        result.metrics.expectancy >= 0 ? "num-pos" : "num-neg"
                      }`}
                    >
                      {fmtUsd(result.metrics.expectancy)}
                    </div>
                    <div className="kpi-sub">
                      W {result.metrics.max_consecutive_wins} / L{" "}
                      {result.metrics.max_consecutive_losses}
                    </div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">P50 / P99 Latency</div>
                    <div className="kpi-val num-pos" style={{ fontSize: 14 }}>
                      {fmtLatencyUs(result.latency.p50_us)}
                    </div>
                    <div className="kpi-sub">P99 {fmtLatencyUs(result.latency.p99_us)}</div>
                  </div>
                  {((result.metrics.maker_fills ?? 0) > 0 ||
                    (result.metrics.taker_fills ?? 0) > 0 ||
                    result.execution.brokerage_preset === "hft_maker_rebate") && (
                    <div className="kpi-box">
                      <div className="kpi-label">HFT Maker / Rebate</div>
                      <div className="kpi-val num-pos" style={{ fontSize: 14 }}>
                        {(result.metrics.maker_ratio_pct ?? 0).toFixed(1)}% Maker
                      </div>
                      <div className="kpi-sub">
                        {result.metrics.total_fees < 0
                          ? `+${fmtUsd(Math.abs(result.metrics.total_fees))} Rebate`
                          : `OTR ${(result.metrics.order_to_trade_ratio ?? 0).toFixed(1)}x`}
                      </div>
                    </div>
                  )}
                  {(Math.abs(result.metrics.total_carry_cost ?? 0) > 0.005 ||
                    Math.abs(result.metrics.total_dividend_cash ?? 0) > 0.005 ||
                    Math.abs(result.metrics.total_funding_cash ?? 0) > 0.005) && (
                    <div className="kpi-box">
                      <div className="kpi-label">Carry / Div / Funding</div>
                      <div
                        className={`kpi-val ${
                          (result.metrics.total_dividend_cash ?? 0) +
                            (result.metrics.total_funding_cash ?? 0) -
                            (result.metrics.total_carry_cost ?? 0) >=
                          0
                            ? "num-pos"
                            : "num-neg"
                        }`}
                        style={{ fontSize: 14 }}
                      >
                        {fmtUsd(
                          (result.metrics.total_dividend_cash ?? 0) +
                            (result.metrics.total_funding_cash ?? 0) -
                            (result.metrics.total_carry_cost ?? 0)
                        )}
                      </div>
                      <div className="kpi-sub">
                        Carry -{fmtUsd(result.metrics.total_carry_cost ?? 0)} · Div{" "}
                        {fmtUsd(result.metrics.total_dividend_cash ?? 0)}
                      </div>
                    </div>
                  )}
                </div>

                <CurrencyBreakdown
                  baseCurrency={result.metrics.base_currency}
                  cashBalances={result.metrics.cash_balances}
                  equity={result.metrics.final_equity}
                  dividendCash={result.metrics.total_dividend_cash}
                  fundingCash={result.metrics.total_funding_cash}
                  carryCost={result.metrics.total_carry_cost}
                />

                <AlgoOrdersPanel
                  algos={result.algo_orders}
                  title="Algorithmic Execution & TCA Summary"
                />

                <GreeksStrip
                  greeks={result.metrics.portfolio_greeks}
                  stressMarginReq={result.metrics.stress_margin_req}
                />

                <div className="card" style={{ padding: 10 }}>
                  <div className="card-title">Equity Curve vs Benchmark</div>
                  <EquityDrawdownChart points={result.equity_curve} height={190} />
                </div>

                <div className="card" style={{ padding: 10 }}>
                  <div className="card-title">Monthly Returns Heatmap (%)</div>
                  <MonthlyReturnsHeatmap cells={result.monthly_returns ?? []} />
                </div>
              </>
            )}

            {resultTab === "equity" && (
              <>
                <div className="card" style={{ padding: 10 }}>
                  <div className="card-title">
                    <span>Strategy Equity vs Benchmark</span>
                    <span className="mono muted">
                      Fees {fmtUsd(result.metrics.total_fees)} · Slippage{" "}
                      {fmtUsd(result.metrics.total_slippage)}
                    </span>
                  </div>
                  <EquityDrawdownChart points={result.equity_curve} height={210} />
                </div>
                <div className="card" style={{ padding: 10 }}>
                  <div className="card-title">Underwater Drawdown (%)</div>
                  <DrawdownChart points={result.equity_curve} height={115} />
                </div>
                {(result.rolling_metrics?.length ?? 0) > 0 && (
                  <div className="card" style={{ padding: 10 }}>
                    <div className="card-title">Rolling Sharpe Ratio</div>
                    <RollingSharpeChart points={result.rolling_metrics} height={130} />
                  </div>
                )}
              </>
            )}

            {resultTab === "chart" && (
              <div className="card" style={{ padding: 10 }}>
                <div className="card-title">
                  <span>OHLCV Candlesticks &amp; Trade Execution Markers</span>
                  <span className="mono muted">
                    {result.chart_bars.length} bars · {result.fills.length} fills
                  </span>
                </div>
                {result.chart_bars.length > 0 ? (
                  <CandlestickTradesChart
                    bars={result.chart_bars}
                    fills={result.fills}
                    height={360}
                  />
                ) : (
                  <div className="muted">No OHLCV bars available for current dataset</div>
                )}
              </div>
            )}

            {resultTab === "montecarlo" && (
              <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                <div
                  className="card"
                  style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 10 }}
                >
                  <div>
                    <strong>Monte Carlo Robustness Test (Rust Bootstrap)</strong>
                    <div className="muted" style={{ fontSize: 11.5 }}>
                      Runs 1,000x random return resamples to quantify terminal equity bands and P95 tail drawdown risk
                    </div>
                  </div>
                  <button
                    className="btn-primary btn-sm"
                    onClick={onRunMonteCarlo}
                    disabled={mcLoading}
                  >
                    {mcLoading ? "Simulating..." : "Run 1,000x Sim"}
                  </button>
                </div>
                {mcResult && <MonteCarloFanChart mc={mcResult} />}
              </div>
            )}

            {resultTab === "trades" && (
              <>
                <TradePnlDistributionChart
                  roundTrips={result.round_trips ?? []}
                  totalFees={result.metrics.total_fees}
                  totalSlippage={result.metrics.total_slippage}
                  netProfit={result.metrics.net_profit}
                  avgDurationSecs={result.metrics.avg_trade_duration_secs}
                />
                <div className="card" style={{ padding: 0, overflow: "auto", maxHeight: 440 }}>
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Symbol</th>
                        <th>Side</th>
                        <th>Qty</th>
                        <th>Entry</th>
                        <th>Exit</th>
                        <th>Net PnL</th>
                        <th>Return</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(result.round_trips ?? []).length === 0 ? (
                        <tr>
                          <td colSpan={7} className="muted" style={{ textAlign: "center", padding: 20 }}>
                            No closed round-trips yet ({result.fills.length} total fills)
                          </td>
                        </tr>
                      ) : (
                        result.round_trips.slice(0, 200).map((rt, i) => (
                          <tr key={i}>
                            <td className="mono">{rt.symbol}</td>
                            <td>
                              <span
                                className={`badge ${
                                  rt.direction === "Long" ? "badge-ok" : "badge-bad"
                                }`}
                              >
                                {rt.direction}
                              </span>
                            </td>
                            <td className="mono">{rt.quantity.toFixed(3)}</td>
                            <td className="mono">{rt.entry_price.toFixed(3)}</td>
                            <td className="mono">{rt.exit_price.toFixed(3)}</td>
                            <td className={rt.net_pnl >= 0 ? "num-pos" : "num-neg"}>
                              {fmtUsd(rt.net_pnl)}
                            </td>
                            <td className={rt.return_pct >= 0 ? "num-pos" : "num-neg"}>
                              {fmtPct(rt.return_pct)}
                            </td>
                          </tr>
                        ))
                      )}
                    </tbody>
                  </table>
                </div>
              </>
            )}

            {resultTab === "latency" && <LatencyTelemetryPanel report={result.latency} />}

            {resultTab === "plots" && (
              <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
                {groupedPlots.size === 0 ? (
                  <div className="card muted">
                    Strategy did not emit custom series via <code className="mono">ctx.plot(...)</code> or{" "}
                    <code className="mono">self.plot(...)</code>.
                  </div>
                ) : (
                  Array.from(groupedPlots.entries()).map(([chartName, pts]) => (
                    <CustomPlotChart key={chartName} title={chartName} points={pts} height={190} />
                  ))
                )}
              </div>
            )}

            {resultTab === "logs" && (
              <div className="console-box">
                {liveLogs.length === 0 ? (
                  <div className="muted">No console logs emitted</div>
                ) : (
                  liveLogs.map((l, idx) => (
                    <div className="log-line" key={idx}>
                      <span className="muted">{fmtTimeShort(l.ts_ns)}</span>
                      <span className={`log-${l.level}`}>{l.level}</span>
                      <span>{l.message}</span>
                    </div>
                  ))
                )}
              </div>
            )}
          </>
        )}
      </div>
    </section>
  );
};
