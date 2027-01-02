import { useEffect, useState } from "react";
import { CurrencyBreakdown } from "../components/CurrencyBreakdown";

import {
  api,
  fmtLatencyUs,
  fmtPct,
  fmtProvenance,
  fmtUsd,
  type BacktestRunRecord,
  type BacktestSummaryItem,
  type MonteCarloResult,
} from "../api";
import {
  CandlestickTradesChart,
  EquityDrawdownChart,
  LatencyTelemetryPanel,
  MonthlyReturnsHeatmap,
  MonteCarloFanChart,
  MultiEquityCompareChart,
  TradePnlDistributionChart,
} from "../components/Charts";
import { CapacityFrontierPanel } from "../components/CapacityFrontierPanel";
import { IconExternal, IconTrash } from "../components/Icons";
import { useToast } from "../components/Toast";

export function BacktestsPage() {
  const { notify } = useToast();
  const [items, setItems] = useState<BacktestSummaryItem[]>([]);
  const [selected, setSelected] = useState<BacktestRunRecord | null>(null);
  const [mc, setMc] = useState<MonteCarloResult | null>(null);
  const [compareIds, setCompareIds] = useState<string[]>([]);
  const [compareRecords, setCompareRecords] = useState<BacktestRunRecord[]>([]);
  const [compareMode, setCompareMode] = useState<"normalized" | "calendar">("normalized");

  const load = async () => {
    const list = await api.listBacktests();
    setItems(list);
    if (!selected && list[0]) {
      setSelected(await api.getBacktest(list[0].id));
    }
  };

  useEffect(() => {
    load().catch((e: Error) => notify(e.message, "err"));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const selectRun = async (id: string) => {
    setMc(null);
    try {
      const rec = await api.getBacktest(id);
      setSelected(rec);
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const toggleCompare = async (id: string) => {
    const next = compareIds.includes(id)
      ? compareIds.filter((x) => x !== id)
      : [...compareIds.slice(-3), id];
    setCompareIds(next);
    if (next.length >= 2) {
      try {
        const recs = await Promise.all(next.map((x) => api.getBacktest(x)));
        setCompareRecords(recs);
      } catch (e) {
        notify((e as Error).message, "err");
      }
    } else {
      setCompareRecords([]);
    }
  };

  const handleDelete = async (id: string) => {
    try {
      await api.deleteBacktest(id);
      if (selected?.id === id) setSelected(null);
      if (compareIds.includes(id)) {
        const rest = compareIds.filter((x) => x !== id);
        setCompareIds(rest);
        setCompareRecords((prev) => prev.filter((r) => r.id !== id));
      }
      await load();
      notify("Backtest record deleted", "info");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const exportJson = (rec: BacktestRunRecord) => {
    const blob = new Blob([JSON.stringify(rec, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `backtest-${rec.project_id}-${rec.id.slice(0, 8)}.json`;
    a.click();
    URL.revokeObjectURL(url);
  };

  const runMc = async (id: string) => {
    try {
      const res = await api.runMonteCarlo(id, 1000);
      setMc(res);
      notify("Completed 1,000x Monte Carlo Bootstrap analysis", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Backtest Archive, Institutional Tearsheets &amp; Reports</h1>
          <div className="muted">
            Every run snapshots strategy SHA-256, dataset hash, Alpha/Beta/VaR, FIFO round-trips, and microsecond latency histograms; select 2–4 runs to compare
          </div>
        </div>
        {selected && (
          <div style={{ display: "flex", gap: 8 }}>
            <a
              className="btn btn-primary"
              href={`/api/backtests/${encodeURIComponent(selected.id)}/report.html`}
              target="_blank"
              rel="noreferrer"
            >
              <IconExternal size={13} /> Open Standalone HTML Report
            </a>
            <button onClick={() => exportJson(selected)}>Export JSON</button>
          </div>
        )}
      </div>

      {compareRecords.length >= 2 && (
        <div className="card" style={{ marginBottom: 14 }}>
          <div className="card-title" style={{ flexWrap: "wrap" }}>
            <span>
              Multi-Run Comparison ({compareRecords.length} runs ·{" "}
              {compareMode === "normalized" ? "Normalized Progress Return %" : "Calendar Equity $"})
            </span>
            <div style={{ display: "flex", gap: 6 }}>
              <button
                className={`btn-sm ${compareMode === "normalized" ? "btn-accent" : ""}`}
                onClick={() => setCompareMode("normalized")}
              >
                Normalized (%)
              </button>
              <button
                className={`btn-sm ${compareMode === "calendar" ? "btn-accent" : ""}`}
                onClick={() => setCompareMode("calendar")}
              >
                Calendar ($)
              </button>
              <button
                className="btn-sm"
                onClick={() => {
                  setCompareIds([]);
                  setCompareRecords([]);
                }}
              >
                Clear
              </button>
            </div>
          </div>
          <MultiEquityCompareChart
            seriesList={compareRecords.map((r) => ({
              label: `${r.project_name} (${r.id.slice(0, 6)})`,
              points: r.equity_curve,
            }))}
            mode={compareMode}
            height={240}
          />
          <div style={{ overflowX: "auto", marginTop: 10 }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Strategy</th>
                  <th>Runtime</th>
                  <th>Dataset</th>
                  <th>Total Return</th>
                  <th>Sharpe</th>
                  <th>Alpha / Beta</th>
                  <th>Max DD</th>
                  <th>Win Rate</th>
                  <th>P50 / P99</th>
                </tr>
              </thead>
              <tbody>
                {compareRecords.map((r) => (
                  <tr key={r.id}>
                    <td>{r.project_name}</td>
                    <td>
                      <span className={`badge badge-${r.language}`}>
                        {r.language.toUpperCase()}
                      </span>
                    </td>
                    <td className="mono">{r.dataset_name}</td>
                    <td className={r.metrics.total_return_pct >= 0 ? "num-pos" : "num-neg"}>
                      {fmtPct(r.metrics.total_return_pct)}
                    </td>
                    <td className="mono">{r.metrics.sharpe_ratio.toFixed(2)}</td>
                    <td className="mono">
                      {fmtPct(r.metrics.alpha_pct, 1)} / {r.metrics.beta.toFixed(2)}
                    </td>
                    <td className="num-neg">-{r.metrics.max_drawdown_pct.toFixed(2)}%</td>
                    <td className="mono">{r.metrics.win_rate_pct.toFixed(1)}%</td>
                    <td className="mono">
                      {fmtLatencyUs(r.latency.p50_us)} / {fmtLatencyUs(r.latency.p99_us)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      <div className="split-workspace-balanced">
        <div className="card table-scroll" style={{ padding: 0, maxHeight: 820, overflowY: "auto" }}>
          <table className="data-table" style={{ tableLayout: "fixed" }}>
            <thead>
              <tr>
                <th style={{ width: 28, padding: "7px 5px" }}>Cmp</th>
                <th style={{ padding: "7px 6px" }}>Strategy / Dataset</th>
                <th style={{ width: 72, padding: "7px 5px" }}>Return</th>
                <th style={{ width: 52, padding: "7px 5px" }}>Sharpe</th>
                <th style={{ width: 62, padding: "7px 5px" }}>P50</th>
                <th style={{ width: 30, padding: "7px 4px" }}></th>
              </tr>
            </thead>
            <tbody>
              {items.length === 0 ? (
                <tr>
                  <td colSpan={6} className="muted" style={{ textAlign: "center", padding: 28 }}>
                    No backtest records yet — execute a strategy in Strategy IDE
                  </td>
                </tr>
              ) : (
                items.map((it) => (
                  <tr
                    key={it.id}
                    style={{
                      cursor: "pointer",
                      background: selected?.id === it.id ? "var(--accent-soft)" : undefined,
                    }}
                    onClick={() => void selectRun(it.id)}
                  >
                    <td style={{ padding: "6px 5px" }} onClick={(e) => e.stopPropagation()}>
                      <input
                        type="checkbox"
                        checked={compareIds.includes(it.id)}
                        onChange={() => void toggleCompare(it.id)}
                      />
                    </td>
                    <td style={{ padding: "6px", overflow: "hidden" }}>
                      <div
                        style={{
                          fontWeight: 600,
                          overflow: "hidden",
                          textOverflow: "ellipsis",
                          whiteSpace: "nowrap",
                        }}
                        title={it.project_name}
                      >
                        {it.project_name}
                      </div>
                      <div
                        style={{
                          display: "flex",
                          alignItems: "center",
                          gap: 5,
                          marginTop: 2,
                          minWidth: 0,
                        }}
                      >
                        <span className={`badge badge-${it.language}`}>
                          {it.language.toUpperCase()}
                        </span>
                        <span
                          className="mono muted"
                          style={{
                            fontSize: 10,
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                          title={it.dataset_name}
                        >
                          {it.dataset_name}
                        </span>
                      </div>
                    </td>
                    <td
                      style={{ padding: "6px 5px", whiteSpace: "nowrap", fontSize: 11.5 }}
                      className={it.total_return_pct >= 0 ? "num-pos" : "num-neg"}
                    >
                      {fmtPct(it.total_return_pct)}
                    </td>
                    <td className="mono" style={{ padding: "6px 5px", fontSize: 11.5 }}>
                      {it.sharpe_ratio.toFixed(2)}
                    </td>
                    <td
                      className="mono num-pos"
                      style={{ padding: "6px 5px", whiteSpace: "nowrap", fontSize: 11 }}
                    >
                      {fmtLatencyUs(it.p50_us)}
                    </td>
                    <td style={{ padding: "6px 4px", textAlign: "center" }} onClick={(e) => e.stopPropagation()}>
                      <button
                        className="btn-ghost btn-sm"
                        style={{ padding: "3px 4px" }}
                        onClick={() => void handleDelete(it.id)}
                        title="Delete backtest record"
                        aria-label={`Delete backtest ${it.project_name}`}
                      >
                        <IconTrash size={12} />
                      </button>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>

        <div style={{ display: "flex", flexDirection: "column", gap: 12, minWidth: 0 }}>
          {selected ? (
            <>
              <div className="card">
                <div className="card-title" style={{ flexWrap: "wrap" }}>
                  <span>
                    {selected.project_name} · Tearsheet ({selected.id.slice(0, 8)})
                  </span>
                  <div style={{ display: "flex", gap: 6, flexWrap: "wrap" }}>
                    <button className="btn-sm btn-accent" onClick={() => void runMc(selected.id)}>
                      1,000x Monte Carlo
                    </button>
                    <span
                      className={`badge ${
                        selected.provenance === "real_historical" ? "badge-ok" : "badge-muted"
                      }`}
                    >
                      {selected.dataset_name} · {fmtProvenance(selected.provenance)}
                    </span>
                  </div>
                </div>
                <div className="kpi-grid">
                  <div className="kpi-box">
                    <div className="kpi-label">Net Equity / Return</div>
                    <div
                      className={`kpi-val ${
                        selected.metrics.total_return_pct >= 0 ? "num-pos" : "num-neg"
                      }`}
                    >
                      {fmtPct(selected.metrics.total_return_pct)}
                    </div>
                    <div className="kpi-sub">{fmtUsd(selected.metrics.final_equity)}</div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">CAGR / Calmar</div>
                    <div className="kpi-val">{fmtPct(selected.metrics.cagr_pct)}</div>
                    <div className="kpi-sub">Calmar {selected.metrics.calmar_ratio.toFixed(2)}</div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Sharpe / Sortino</div>
                    <div className="kpi-val">{selected.metrics.sharpe_ratio.toFixed(2)}</div>
                    <div className="kpi-sub">
                      Sortino {selected.metrics.sortino_ratio.toFixed(2)}
                    </div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Alpha / Beta / IR</div>
                    <div className="kpi-val">{fmtPct(selected.metrics.alpha_pct, 1)}</div>
                    <div className="kpi-sub">
                      β {selected.metrics.beta.toFixed(2)} · IR{" "}
                      {selected.metrics.information_ratio.toFixed(2)}
                    </div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Max DD / VaR 95% / 99%</div>
                    <div className="kpi-val num-neg">
                      -{selected.metrics.max_drawdown_pct.toFixed(2)}%
                    </div>
                    <div className="kpi-sub">
                      VaR95 {fmtPct(selected.metrics.var_95_pct)} · VaR99{" "}
                      {fmtPct(selected.metrics.var_99_pct ?? selected.metrics.var_95_pct)}
                      {(selected.metrics.cvar_99_pct ?? 0) !== 0
                        ? ` · CVaR99 ${fmtPct(selected.metrics.cvar_99_pct ?? 0)}`
                        : ""}
                    </div>
                  </div>
                  <div className="kpi-box">
                    <div className="kpi-label">Win Rate / Expectancy</div>
                    <div className="kpi-val">{selected.metrics.win_rate_pct.toFixed(1)}%</div>
                    <div className="kpi-sub">
                      Exp {fmtUsd(selected.metrics.expectancy)} · PF{" "}
                      {selected.metrics.profit_factor.toFixed(2)}
                    </div>
                  </div>
                  {((selected.metrics.maker_fills ?? 0) > 0 ||
                    selected.metrics.total_fees < 0) && (
                    <div className="kpi-box">
                      <div className="kpi-label">HFT Maker / Rebate</div>
                      <div className="kpi-val num-pos">
                        {(selected.metrics.maker_ratio_pct ?? 0).toFixed(1)}%
                      </div>
                      <div className="kpi-sub">
                        {selected.metrics.total_fees < 0
                          ? `+${fmtUsd(Math.abs(selected.metrics.total_fees))} Rebate`
                          : `OTR ${(selected.metrics.order_to_trade_ratio ?? 0).toFixed(1)}x`}
                      </div>
                    </div>
                  )}
                </div>
                <div style={{ marginTop: 8 }}>
                  <CurrencyBreakdown
                    baseCurrency={selected.metrics.base_currency}
                    cashBalances={selected.metrics.cash_balances}
                    equity={selected.metrics.final_equity}
                    dividendCash={selected.metrics.total_dividend_cash}
                    fundingCash={selected.metrics.total_funding_cash}
                    carryCost={selected.metrics.total_carry_cost}
                  />
                </div>
              </div>

              {selected.metrics.equity_attribution && (
                <div className="card" data-testid="equity-attribution-card">
                  <div className="card-title">
                    Long/Short Leg &amp; Brinson-Fachler Sector Attribution
                  </div>
                  <div className="grid-4" style={{ marginBottom: 10 }}>
                    <div className="kpi-card">
                      <div className="kpi-label">Long PnL</div>
                      <div
                        className={`kpi-val mono ${selected.metrics.equity_attribution.long_realized_pnl >= 0 ? "text-pos" : "text-neg"}`}
                      >
                        ${selected.metrics.equity_attribution.long_realized_pnl.toFixed(2)}
                      </div>
                      <div className="kpi-sub">
                        {selected.metrics.equity_attribution.long_trades} trades · WR{" "}
                        {selected.metrics.equity_attribution.long_win_rate_pct.toFixed(1)}%
                      </div>
                    </div>
                    <div className="kpi-card">
                      <div className="kpi-label">Short PnL</div>
                      <div
                        className={`kpi-val mono ${selected.metrics.equity_attribution.short_realized_pnl >= 0 ? "text-pos" : "text-neg"}`}
                      >
                        ${selected.metrics.equity_attribution.short_realized_pnl.toFixed(2)}
                      </div>
                      <div className="kpi-sub">
                        {selected.metrics.equity_attribution.short_trades} trades · WR{" "}
                        {selected.metrics.equity_attribution.short_win_rate_pct.toFixed(1)}%
                      </div>
                    </div>
                    <div className="kpi-card">
                      <div className="kpi-label">Avg Gross / Net</div>
                      <div className="kpi-val mono">
                        {selected.metrics.equity_attribution.avg_gross_exposure_pct.toFixed(1)}% /{" "}
                        {selected.metrics.equity_attribution.avg_net_exposure_pct.toFixed(1)}%
                      </div>
                      <div className="kpi-sub">
                        Max Gross {selected.metrics.equity_attribution.max_gross_exposure_pct.toFixed(1)}%
                      </div>
                    </div>
                    <div className="kpi-card">
                      <div className="kpi-label">Turnover / TE / Active</div>
                      <div className="kpi-val mono">
                        {selected.metrics.equity_attribution.annualized_turnover_pct.toFixed(0)}%
                      </div>
                      <div className="kpi-sub">
                        TE{" "}
                        {selected.metrics.equity_attribution.tracking_error_pct != null
                          ? `${selected.metrics.equity_attribution.tracking_error_pct.toFixed(2)}%`
                          : "—"}{" "}
                        · AS{" "}
                        {selected.metrics.equity_attribution.active_share_pct != null
                          ? `${selected.metrics.equity_attribution.active_share_pct.toFixed(1)}%`
                          : "—"}
                      </div>
                    </div>
                  </div>
                  {selected.metrics.equity_attribution.brinson_sectors.length > 0 && (
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>GICS Sector</th>
                          <th>Port Wt</th>
                          <th>Bench Wt</th>
                          <th>Port Ret</th>
                          <th>Bench Ret</th>
                          <th>Allocation</th>
                          <th>Selection</th>
                          <th>Interaction</th>
                          <th>Total Active</th>
                        </tr>
                      </thead>
                      <tbody>
                        {selected.metrics.equity_attribution.brinson_sectors.map((row) => (
                          <tr key={row.sector}>
                            <td>{row.sector}</td>
                            <td className="mono">{row.portfolio_weight_pct.toFixed(2)}%</td>
                            <td className="mono">{row.benchmark_weight_pct.toFixed(2)}%</td>
                            <td className="mono">{row.portfolio_return_pct.toFixed(2)}%</td>
                            <td className="mono">{row.benchmark_return_pct.toFixed(2)}%</td>
                            <td className="mono">{row.allocation_effect_pct.toFixed(2)}%</td>
                            <td className="mono">{row.selection_effect_pct.toFixed(2)}%</td>
                            <td className="mono">{row.interaction_effect_pct.toFixed(2)}%</td>
                            <td
                              className={`mono ${row.total_active_effect_pct >= 0 ? "text-pos" : "text-neg"}`}
                            >
                              {row.total_active_effect_pct.toFixed(2)}%
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  )}
                </div>
              )}

              {mc && <MonteCarloFanChart mc={mc} />}

              <CapacityFrontierPanel runId={selected.id} />

              <div className="card">
                <div className="card-title">Equity Curve vs Benchmark</div>
                <EquityDrawdownChart points={selected.equity_curve} height={215} />
              </div>

              <TradePnlDistributionChart
                roundTrips={selected.round_trips ?? []}
                totalFees={selected.metrics.total_fees}
                totalSlippage={selected.metrics.total_slippage}
                netProfit={selected.metrics.net_profit}
                avgDurationSecs={selected.metrics.avg_trade_duration_secs}
              />

              <div className="card">
                <div className="card-title">Monthly Returns Heatmap (%)</div>
                <MonthlyReturnsHeatmap cells={selected.monthly_returns ?? []} />
              </div>

              {selected.chart_bars.length > 0 && (
                <div className="card">
                  <div className="card-title">OHLCV Candlesticks &amp; Trade Markers</div>
                  <CandlestickTradesChart
                    bars={selected.chart_bars}
                    fills={selected.fills}
                    height={230}
                  />
                </div>
              )}

              <LatencyTelemetryPanel report={selected.latency} />
            </>
          ) : (
            <div className="card muted" style={{ padding: 30, textAlign: "center" }}>
              Select a backtest record on the left to inspect its full tearsheet and latency profile
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
