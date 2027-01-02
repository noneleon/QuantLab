import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { api, DEFAULT_EXECUTION, DEFAULT_IBKR_CONFIG } from "../api";
import { GreeksStrip } from "../components/GreeksStrip";
import { BacktestsPage } from "./BacktestsPage";
import { DataCatalogPage } from "./DataCatalogPage";
import { OptimizerPage } from "./OptimizerPage";
import { OptionsLabPage } from "./OptionsLabPage";
import { PaperTradingPage } from "./PaperTradingPage";

vi.mock("../components/Toast", () => ({
  useToast: () => ({ notify: vi.fn() }),
}));

vi.mock("../hooks/useReconnectingWebSocket", () => ({
  useReconnectingWebSocket: () => ({ status: "connected" }),
}));

vi.mock("../components/Charts", () => ({
  CandlestickTradesChart: () => <div data-testid="mock-chart" />,
  EquityDrawdownChart: () => <div data-testid="mock-eq-chart" />,
  LivePaperMiniChart: () => <div data-testid="mock-paper-chart" />,
  MonthlyReturnsHeatmap: () => <div data-testid="mock-heatmap" />,
  MonteCarloFanChart: () => <div data-testid="mock-mc" />,
  MultiEquityCompareChart: () => <div data-testid="mock-cmp" />,
  TradePnlDistributionChart: () => <div data-testid="mock-dist" />,
  LatencyTelemetryPanel: () => <div data-testid="mock-lat" />,
  heatmapCellStyle: () => ({}),
}));

vi.mock("../components/FundamentalsPanel", () => ({
  FundamentalsPanel: () => <div data-testid="mock-fundamentals" />,
}));

describe("v3.6.0 Institutional Workstation UI", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    localStorage.clear();
  });

  afterEach(async () => {
    cleanup();
    await new Promise((resolve) => setTimeout(resolve, 0));
  });

  it("renders 2nd-order Greeks (Vanna, Volga, Charm, Veta) and calibrates arbitrage-free eSSVI & SABR surface in OptionsLabPage", async () => {
    render(
      <GreeksStrip
        greeks={{
          net_delta_dollars: 1800,
          net_gamma_1pct_dollars: -90,
          net_vega_1vol_dollars: -210,
          net_theta_daily_dollars: 44,
          net_vanna_1pct_1vol_dollars: 62.5,
          net_volga_1vol_sq_dollars: 18.25,
          net_charm_daily_delta_dollars: -11.4,
          net_veta_daily_vega_dollars: -4.8,
          by_underlying: {},
        }}
        stressMarginReq={520}
      />
    );
    expect(screen.getByText(/Vanna \(\$\)/)).toBeTruthy();
    expect(screen.getByText(/\+\$62\.50/)).toBeTruthy();
    expect(screen.getByText(/Volga \(\$\)/)).toBeTruthy();
    expect(screen.getByText(/Charm \/ Day \(\$\)/)).toBeTruthy();

    vi.spyOn(api, "listDatasets").mockResolvedValue([
      {
        id: "ds-opt-v36",
        name: "spy-options-v36",
        description: "SPY options",
        asset_class: "option_contract",
        resolution: "daily",
        provenance: "synthetic",
        schema_kind: "option_chain",
        is_tick: false,
        symbols: ["SPY"],
        row_count: 40,
        start_ts_ns: 0,
        end_ts_ns: 0,
        content_hash: "abc",
        file_path: "/tmp/spy-opt.parquet",
        created_at: "2026-12-30T00:00:00Z",
        warnings: [],
      },
    ]);
    vi.spyOn(api, "getDatasetOptionChain").mockResolvedValue({
      ts_ns: 0,
      underlying: "SPY",
      underlying_price: 500,
      risk_free_rate: 0.045,
      dividend_yield: 0.012,
      snapshot_count: 1,
      contracts: [
        {
          symbol: "SPY-20261218-500-C",
          underlying: "SPY",
          expiry_ymd: 20261218,
          expiry_ts_ns: 1,
          strike: 500,
          right: "call",
          multiplier: 100,
          bid: 10.1,
          ask: 10.3,
          volume: 200,
          open_interest: 1200,
          mark_iv: 0.22,
          greeks: {
            delta: 0.51,
            gamma: 0.018,
            theta_per_day: -0.15,
            vega_per_vol_pt: 0.56,
            rho: 0.18,
            vanna: 0.0312,
            volga: 0.0145,
            charm_per_day: -0.0021,
            veta_per_year: 0.088,
          },
        },
      ],
      svi_smiles: [],
    });
    const surfSpy = vi.spyOn(api, "calibrateOptionsSurface").mockResolvedValue({
      underlying: "SPY",
      spot: 500,
      ts_ns: 0,
      essvi_slices: [
        { expiry_ymd: 20261218, t_years: 30 / 365, forward: 501.2, theta: 0.004, rho: -0.35, psi: 0.12 },
      ],
      sabr_slices: [
        {
          expiry_ymd: 20261218,
          t_years: 30 / 365,
          forward: 501.2,
          params: { alpha: 0.21, beta: 0.7, rho: -0.35, nu: 0.55 },
          rmse_iv: 0.0014,
        },
      ],
      arbitrage_report: {
        calendar_arbitrage_free: true,
        butterfly_arbitrage_free: true,
        min_calendar_dtheta: 0.0012,
        min_butterfly_density: 0.045,
        calendar_violations: 0,
        butterfly_violations: 0,
      },
      grid_strikes: [480, 500, 520],
      grid_rows: [
        {
          expiry_ymd: 20261218,
          t_years: 30 / 365,
          essvi_ivs: [0.245, 0.22, 0.208],
          sabr_ivs: [0.244, 0.221, 0.209],
          butterfly_g: [0.12, 0.35, 0.14],
        },
      ],
    });

    render(<OptionsLabPage />);
    expect(await screen.findByTestId("second-order-greeks-strip")).toBeTruthy();
    await waitFor(() => expect(surfSpy).toHaveBeenCalled());
    expect(await screen.findByText(/Calendar Arb-Free/)).toBeTruthy();
    expect(screen.getByText(/Butterfly g\(k\) Arb-Free/)).toBeTruthy();
    expect(screen.getByTestId("vol-surface-heatmap")).toBeTruthy();
  });

  it("launches NSGA-II multi-objective optimization and renders 2D Pareto frontier scatter in OptimizerPage", async () => {
    vi.spyOn(api, "listProjects").mockResolvedValue([
      {
        id: "proj-1",
        tree_hash: "h",
        files: [],
        manifest: {
          name: "Alpha Strategy",
          description: "",
          language: "rhai",
          entry_file: "main.rhai",
          default_dataset: "synth-spy-1m",
          parameters: { fast: 10, slow: 30 },
          tags: [],
          updated_at: "2026-12-30T00:00:00Z",
        },
      },
    ]);
    vi.spyOn(api, "listDatasets").mockResolvedValue([]);
    vi.spyOn(api, "listOptimizations").mockResolvedValue([
      {
        id: "opt-nsga2-1",
        project_id: "proj-1",
        project_name: "Alpha Strategy",
        dataset_name: "synth-spy-1m",
        method: "nsga2",
        objective: "sharpe_ratio",
        secondary_objective: "max_drawdown_pct",
        elapsed_ms: 42,
        trial_count: 3,
        created_at: "2026-12-30T00:00:00Z",
        best_trial: {
          trial_index: 0,
          parameters: { fast: 8, slow: 28 },
          objective_value: 2.15,
          secondary_objective_value: -4.2,
          pareto_rank: 1,
          crowding_distance: 1e9,
          total_return_pct: 18.4,
          sharpe_ratio: 2.15,
          sortino_ratio: 2.9,
          max_drawdown_pct: 4.2,
          win_rate_pct: 58,
          total_trades: 40,
          p99_us: 12,
          oos_return_pct: 7.2,
          oos_sharpe: 1.8,
        },
        pareto_frontier: [
          {
            trial_index: 0,
            parameters: { fast: 8, slow: 28 },
            objective_value: 2.15,
            secondary_objective_value: -4.2,
            pareto_rank: 1,
            crowding_distance: 1e9,
            total_return_pct: 18.4,
            sharpe_ratio: 2.15,
            sortino_ratio: 2.9,
            max_drawdown_pct: 4.2,
            win_rate_pct: 58,
            total_trades: 40,
            p99_us: 12,
            oos_return_pct: 7.2,
            oos_sharpe: 1.8,
          },
          {
            trial_index: 1,
            parameters: { fast: 12, slow: 36 },
            objective_value: 1.75,
            secondary_objective_value: -2.1,
            pareto_rank: 1,
            crowding_distance: 0.85,
            total_return_pct: 12.1,
            sharpe_ratio: 1.75,
            sortino_ratio: 2.4,
            max_drawdown_pct: 2.1,
            win_rate_pct: 61,
            total_trades: 28,
            p99_us: 11,
            oos_return_pct: 5.5,
            oos_sharpe: 1.6,
          },
        ],
        trials: [
          {
            trial_index: 0,
            parameters: { fast: 8, slow: 28 },
            objective_value: 2.15,
            secondary_objective_value: -4.2,
            pareto_rank: 1,
            crowding_distance: 1e9,
            total_return_pct: 18.4,
            sharpe_ratio: 2.15,
            sortino_ratio: 2.9,
            max_drawdown_pct: 4.2,
            win_rate_pct: 58,
            total_trades: 40,
            p99_us: 12,
            oos_return_pct: 7.2,
            oos_sharpe: 1.8,
          },
          {
            trial_index: 2,
            parameters: { fast: 16, slow: 40 },
            objective_value: 1.1,
            secondary_objective_value: -6.8,
            pareto_rank: 2,
            crowding_distance: 0.2,
            total_return_pct: 7.4,
            sharpe_ratio: 1.1,
            sortino_ratio: 1.4,
            max_drawdown_pct: 6.8,
            win_rate_pct: 50,
            total_trades: 22,
            p99_us: 11,
            oos_return_pct: 2.1,
            oos_sharpe: 0.9,
          },
        ],
      },
    ]);

    const runningJob = {
      job_id: "job-nsga2-1",
      project_id: "proj-1",
      dataset: "synth-spy-1m",
      method: "nsga2" as const,
      objective: "sharpe_ratio",
      secondary_objective: "sortino_ratio",
      status: "running" as const,
      completed: 0,
      total: 27,
      pct: 0,
      best_objective: null,
      elapsed_ms: 0,
      created_at: "2026-12-30T00:00:00Z",
      finished_at: null,
      error: null,
      result_id: null,
      result: null,
    };
    const startSpy = vi.spyOn(api, "startOptimizationJob").mockResolvedValue(runningJob);
    vi.spyOn(api, "getOptimizationJob").mockResolvedValue(runningJob);

    render(
      <MemoryRouter>
        <OptimizerPage />
      </MemoryRouter>
    );

    expect(await screen.findByTestId("pareto-frontier-chart")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Search Method"), {
      target: { value: "nsga2" },
    });
    fireEvent.change(await screen.findByLabelText("Secondary Objective"), {
      target: { value: "sortino_ratio" },
    });
    fireEvent.click(screen.getByRole("button", { name: /Launch Parallel Optimization/i }));

    await waitFor(() => expect(startSpy).toHaveBeenCalled());
    expect(await screen.findByRole("button", { name: /Cancel Optimization/i })).toBeTruthy();
    expect(startSpy.mock.calls[0]?.[0]).toMatchObject({
      method: "nsga2",
      secondary_objective: "sortino_ratio",
    });
  });

  it("estimates AUM Capacity Frontier ($100k -> $100M) in BacktestsPage", async () => {
    const runRecord = {
      id: "bt-cap-1",
      project_id: "proj-1",
      project_name: "Momentum Alpha",
      language: "rhai" as const,
      strategy_hash: "h",
      dataset_name: "spy-1d",
      dataset_hash: "dh",
      provenance: "real_historical" as const,
      status: "completed",
      error: null,
      parameters: {},
      execution: DEFAULT_EXECUTION,
      created_at: "2026-12-30T00:00:00Z",
      metrics: {
        initial_cash: 100_000,
        final_equity: 124_000,
        net_profit: 24_000,
        total_return_pct: 24,
        cagr_pct: 24,
        sharpe_ratio: 2.1,
        sortino_ratio: 2.8,
        calmar_ratio: 3.1,
        max_drawdown_pct: 7.7,
        annualized_volatility_pct: 11.4,
        total_trades: 34,
        closed_trades: 17,
        winning_trades: 11,
        losing_trades: 6,
        win_rate_pct: 64.7,
        profit_factor: 2.2,
        avg_win: 3200,
        avg_loss: -1800,
        payoff_ratio: 1.77,
        expectancy: 1411,
        max_consecutive_wins: 5,
        max_consecutive_losses: 2,
        avg_trade_duration_secs: 86400,
        total_fees: 120,
        total_slippage: 180,
        turnover: 4.2,
        exposure_pct: 68,
        events_processed: 252,
        benchmark_return_pct: 11,
        alpha_pct: 12.5,
        beta: 0.72,
        information_ratio: 1.45,
        var_95_pct: 1.4,
        cvar_95_pct: 1.9,
        ulcer_index: 2.1,
        skewness: 0.2,
        kurtosis: 3.1,
        tail_ratio: 1.25,
      },
      latency: {
        sample_count: 252,
        total_elapsed_ms: 4,
        events_per_sec: 63000,
        min_us: 2,
        mean_us: 5,
        p50_us: 5,
        p95_us: 9,
        p99_us: 14,
        p999_us: 20,
        max_us: 25,
        sub_ms_pct: 100,
        buckets: [],
      },
      equity_curve: [],
      chart_bars: [],
      orders: [],
      fills: [],
      round_trips: [],
      monthly_returns: [],
      rolling_metrics: [],
      logs: [],
      plots: [],
    };

    vi.spyOn(api, "listBacktests").mockResolvedValue([
      {
        id: "bt-cap-1",
        project_id: "proj-1",
        project_name: "Momentum Alpha",
        language: "rhai",
        dataset_name: "spy-1d",
        provenance: "real_historical",
        status: "completed",
        created_at: "2026-12-30T00:00:00Z",
        total_return_pct: 24,
        sharpe_ratio: 2.1,
        max_drawdown_pct: 7.7,
        total_trades: 34,
        p50_us: 5,
        p99_us: 14,
        events_per_sec: 63000,
      },
    ]);
    vi.spyOn(api, "getBacktest").mockResolvedValue(runRecord);
    const capSpy = vi.spyOn(api, "getBacktestCapacityCurve").mockResolvedValue({
      run_id: "bt-cap-1",
      base_aum_usd: 100_000,
      base_sharpe_ratio: 2.1,
      half_life_aum_usd: 14_500_000,
      breakeven_aum_usd: 58_000_000,
      adv_constrained_aum_usd: 25_000_000,
      points: [
        {
          aum_usd: 100_000,
          scale_factor: 1,
          annual_return_pct: 24,
          impact_drag_ann_pct: 0.4,
          net_annual_return_pct: 23.6,
          net_sharpe_ratio: 2.06,
          max_adv_participation_pct: 0.1,
        },
        {
          aum_usd: 10_000_000,
          scale_factor: 100,
          annual_return_pct: 24,
          impact_drag_ann_pct: 9.8,
          net_annual_return_pct: 14.2,
          net_sharpe_ratio: 1.24,
          max_adv_participation_pct: 3.5,
        },
        {
          aum_usd: 100_000_000,
          scale_factor: 1000,
          annual_return_pct: 24,
          impact_drag_ann_pct: 31.0,
          net_annual_return_pct: -7.0,
          net_sharpe_ratio: -0.61,
          max_adv_participation_pct: 18.0,
        },
      ],
    });

    render(<BacktestsPage />);
    const btn = await screen.findByRole("button", { name: /Estimate AUM Capacity/i });
    fireEvent.click(btn);
    await waitFor(() => expect(capSpy).toHaveBeenCalledWith("bt-cap-1", expect.any(Object)));
    expect(await screen.findByText("$14.50M")).toBeTruthy();
    expect(screen.getByText("$58.00M")).toBeTruthy();
    expect(screen.getByTestId("capacity-decay-svg")).toBeTruthy();
  });

  it("renders WS order entry RTT, Unified Cross-Margin gauges, dynamic Meta-Portfolio sleeve telemetry, and submits Almgren-Chriss IS algo in PaperTradingPage", async () => {
    vi.spyOn(api, "listProjects").mockResolvedValue([]);
    vi.spyOn(api, "getIbkrDefaults").mockResolvedValue(DEFAULT_IBKR_CONFIG);
    vi.spyOn(api, "listCredentials").mockResolvedValue({ profiles: [] });
    vi.spyOn(api, "listPersistedPaperSessions").mockResolvedValue([]);
    vi.spyOn(api, "listPaperSessions").mockResolvedValue([
      {
        id: "sess-v36-1",
        project_id: "meta-1",
        project_name: "Dynamic HRP Meta",
        language: "rhai",
        symbol: "BTCUSDT",
        execution_venue: "deribit_testnet",
        feed_source: "deribit_ws",
        tick_interval_ms: 50,
        running: true,
        kill_switch_active: false,
        order_transport: "deribit_ws_jsonrpc",
        ws_order_rtt_us: 420,
        cancel_on_disconnect_timeout_secs: 15,
        sleeve_weights: { momentum_btc: 0.62, basis_arb: 0.38 },
        vol_regime: "stressed",
        risk_config: {
          max_order_qty: 100,
          max_order_notional: 500_000,
          max_position_weight: 2,
          max_drawdown_pct: 25,
          fat_finger_bps: 300,
          kill_switch_active: false,
          max_margin_utilization_pct: 85,
          min_liquidation_distance_pct: 15,
        },
        portfolio: {
          ts_ns: 0,
          cash: 80_000,
          equity: 102_500,
          holdings_value: 22_500,
          unrealized_pnl: 2_500,
          realized_pnl: 0,
          total_fees: 12,
          margin_model: "crypto_unified_cross_margin",
          effective_collateral: 98_400,
          margin_utilization_pct: 34.5,
          liquidation_distance_pct: 61.2,
          positions: {},
        },
        last_tick: {
          symbol: "BTCUSDT",
          ts_ns: 1,
          price: 68500,
          size: 0.5,
          bid: 68499,
          ask: 68501,
          bid_size: 2,
          ask_size: 2,
        },
        orderbook: null,
        open_orders: [],
        recent_orders: [],
        recent_fills: [],
        logs: [],
        latency: {
          sample_count: 10,
          total_elapsed_ms: 1,
          events_per_sec: 1000,
          min_us: 4,
          mean_us: 7,
          p50_us: 6,
          p95_us: 12,
          p99_us: 18,
          p999_us: 22,
          max_us: 25,
          sub_ms_pct: 100,
          buckets: [],
        },
        ticks_processed: 10,
        created_at: "2026-12-30T00:00:00Z",
      },
    ]);
    const algoSpy = vi
      .spyOn(api, "paperSubmitAlgo")
      .mockResolvedValue({ submitted_algo: true });

    render(
      <MemoryRouter>
        <PaperTradingPage />
      </MemoryRouter>
    );

    expect(await screen.findByTestId("ws-order-transport-badge")).toBeTruthy();
    expect(screen.getByText(/DERIBIT_WS_JSONRPC/)).toBeTruthy();
    expect(screen.getByTestId("dms-badge").textContent).toContain("15s");
    expect(screen.getByTestId("cross-margin-gauges").textContent).toContain(
      "UNIFIED CROSS-MARGIN"
    );
    expect(screen.getByTestId("cross-margin-gauges").textContent).toContain("34.5%");
    expect(screen.getByTestId("dynamic-sleeve-monitor").textContent).toContain(
      "Regime: STRESSED"
    );
    expect(screen.getByTestId("dynamic-sleeve-monitor").textContent).toContain(
      "momentum_btc: 62.0%"
    );

    fireEvent.change(screen.getByLabelText("Algo Total Qty"), {
      target: { value: "12" },
    });
    fireEvent.click(screen.getByRole("button", { name: /Launch Parent Execution Algo/i }));

    await waitFor(() => expect(algoSpy).toHaveBeenCalledTimes(1));
    expect(algoSpy.mock.calls[0]?.[0]).toBe("sess-v36-1");
    expect(algoSpy.mock.calls[0]?.[1]).toMatchObject({
      symbol: "BTCUSDT",
      total_quantity: 12,
      params: {
        algo: "implementation_shortfall",
      },
    });
  });

  it("forwards Hive-Partitioned Lake flag on public fetch and shows pruned partition count on query in DataCatalogPage", async () => {
    const lakeInfo = {
      id: "ds-lake-1",
      name: "btc-hive-lake",
      description: "Partitioned lake",
      asset_class: "crypto" as const,
      resolution: "hour" as const,
      provenance: "real_historical" as const,
      is_tick: false,
      symbols: ["BTCUSDT"],
      row_count: 1500,
      start_ts_ns: 0,
      end_ts_ns: 0,
      content_hash: "deadbeef12345678",
      file_path: "/data/datasets/btc-hive-lake",
      created_at: "2026-12-30T00:00:00Z",
      warnings: [],
    };
    vi.spyOn(api, "listDatasets").mockResolvedValue([lakeInfo]);
    vi.spyOn(api, "listRecorders").mockResolvedValue([]);
    vi.spyOn(api, "listCredentials").mockResolvedValue({ profiles: [] });
    vi.spyOn(api, "listSymbolPresets").mockResolvedValue([]);
    vi.spyOn(api, "getDatasetSummary").mockResolvedValue({
      info: lakeInfo,
      preview_bars: [],
      preview_ticks: [],
    });
    const fetchSpy = vi.spyOn(api, "fetchPublicDataset").mockResolvedValue(lakeInfo);
    const querySpy = vi.spyOn(api, "queryDataset").mockResolvedValue({
      dataset: "btc-hive-lake",
      schema_kind: "bars",
      partitioned: true,
      partitions_total: 4,
      partitions_scanned: 1,
      scanned_rows: 360,
      matched_rows: 360,
      offset: 0,
      limit: 100,
      summary: {
        min_price: 64000,
        max_price: 71000,
        p50_price: 67500,
        p95_price: 70200,
        min_spread_bps: null,
        max_spread_bps: null,
        p50_spread_bps: null,
        p95_spread_bps: null,
        stats_sampled: 360,
      },
      rows: [],
    });

    render(
      <MemoryRouter>
        <DataCatalogPage />
      </MemoryRouter>
    );

    expect(await screen.findByText(/HIVE LAKE \(year\/month\)/)).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Hive-Partitioned Lake"));
    fireEvent.click(screen.getByRole("button", { name: /Fetch & Store Parquet/i }));

    await waitFor(() => expect(fetchSpy).toHaveBeenCalled());
    expect(await screen.findByRole("button", { name: /Fetch & Store Parquet/i })).toBeTruthy();
    expect(fetchSpy.mock.calls[0]?.[0]).toMatchObject({
      partitioned: true,
    });

    fireEvent.click(screen.getByRole("button", { name: /Run Query/i }));
    await waitFor(() => expect(querySpy).toHaveBeenCalled());
    expect(await screen.findByText(/Partitions Scanned 1 \/ 4/)).toBeTruthy();
  });
});
