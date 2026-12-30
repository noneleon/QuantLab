import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { api, DEFAULT_IBKR_CONFIG, fmtExecutionVenue } from "../api";
import { FundamentalsPanel } from "../components/FundamentalsPanel";
import { DataCatalogPage } from "./DataCatalogPage";
import { OptimizerPage } from "./OptimizerPage";
import { SettingsPage } from "./SettingsPage";

vi.mock("../components/Toast", () => ({
  useToast: () => ({ notify: vi.fn() }),
}));

vi.mock("../hooks/useReconnectingWebSocket", () => ({
  useReconnectingWebSocket: () => ({ status: "closed" }),
}));

vi.mock("../components/Charts", () => ({
  CandlestickTradesChart: () => <div data-testid="mock-chart" />,
  EquityDrawdownChart: () => <div data-testid="mock-eq-chart" />,
  heatmapCellStyle: () => ({}),
}));

describe("v3.5.0 Institutional Workstation UI", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    localStorage.clear();
  });

  it("formats Deribit testnet and live execution venues", () => {
    expect(fmtExecutionVenue("deribit_testnet").label).toBe("DERIBIT TESTNET");
    expect(fmtExecutionVenue("deribit_live").label).toBe("DERIBIT LIVE");
    expect(fmtExecutionVenue("deribit_live").badgeClass).toBe("badge-bad");
  });

  it("triggers SEC EDGAR XBRL PIT sync from FundamentalsPanel", async () => {
    vi.spyOn(api, "getDatasetFundamentals").mockResolvedValue({
      dataset: "aapl-1d",
      fundamentals: [],
      earnings_events: [],
      constituent_windows: {},
    });
    const edgarSpy = vi.spyOn(api, "syncDatasetEdgar").mockResolvedValue({
      cik: "0000320193",
      ticker: "AAPL",
      synced_count: 12,
      dataset: {
        id: "ds-1",
        name: "aapl-1d",
        description: "",
        asset_class: "equity",
        resolution: "daily",
        provenance: "real_historical",
        is_tick: false,
        symbols: ["AAPL"],
        row_count: 252,
        start_ts_ns: null,
        end_ts_ns: null,
        content_hash: "h",
        file_path: "/tmp/aapl.parquet",
        created_at: "2026-12-30T00:00:00Z",
        warnings: [],
        fundamentals: [{ symbol: "AAPL", roe: 1.2 }],
        earnings_events: [],
        constituent_windows: {},
      },
    });

    render(<FundamentalsPanel datasetName="aapl-1d" />);
    const tickerInput = await screen.findByLabelText("SEC EDGAR ticker");
    fireEvent.change(tickerInput, { target: { value: "aapl" } });
    fireEvent.click(screen.getByText("Sync SEC EDGAR XBRL"));

    await waitFor(() => {
      expect(edgarSpy).toHaveBeenCalledWith("aapl-1d", {
        ticker: "AAPL",
        sector: "information_technology",
        max_years: 10,
      });
    });
    expect(await screen.findByText(/1 filings/)).toBeTruthy();
  });

  it("exposes Polygon and Databento fetch options in DataCatalogPage", async () => {
    vi.spyOn(api, "listDatasets").mockResolvedValue([]);
    vi.spyOn(api, "listRecorders").mockResolvedValue([]);
    vi.spyOn(api, "listCredentials").mockResolvedValue({ profiles: [] });

    render(
      <MemoryRouter>
        <DataCatalogPage />
      </MemoryRouter>
    );

    expect(
      await screen.findByText("Polygon.io (US Equities / Crypto + Div/Split)")
    ).toBeTruthy();
    expect(screen.getByText("Databento (Historical API / Local DBN)")).toBeTruthy();
  });

  it("exposes CPCV controls and forwards parameters when launching OptimizerPage job", async () => {
    vi.spyOn(api, "listProjects").mockResolvedValue([
      {
        id: "proj-1",
        tree_hash: "h",
        files: [],
        manifest: {
          name: "Test Strategy",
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
    vi.spyOn(api, "listOptimizations").mockResolvedValue([]);
    vi.spyOn(api, "listOptimizationJobs").mockResolvedValue([]);

    const startSpy = vi.spyOn(api, "startOptimizationJob").mockResolvedValue({
      job_id: "job-cpcv-1",
      project_id: "proj-1",
      dataset: "synth-spy-1m",
      method: "grid",
      objective: "sharpe_ratio",
      status: "running",
      completed: 0,
      total: 10,
      pct: 0,
      best_objective: null,
      elapsed_ms: 0,
      created_at: "2026-12-30T00:00:00Z",
      finished_at: null,
      error: null,
      result_id: null,
      result: null,
    });

    render(
      <MemoryRouter>
        <OptimizerPage />
      </MemoryRouter>
    );

    const wfSelect = await screen.findByLabelText("Walk-Forward Mode");
    fireEvent.change(wfSelect, { target: { value: "combinatorial_purged_cv" } });
    expect(await screen.findByTestId("cpcv-controls")).toBeTruthy();

    fireEvent.change(screen.getByLabelText("CPCV Groups (N)"), {
      target: { value: "6" },
    });
    fireEvent.change(screen.getByLabelText("CPCV Test Groups (k)"), {
      target: { value: "2" },
    });
    fireEvent.change(screen.getByLabelText("CPCV Purge Bars"), {
      target: { value: "8" },
    });
    fireEvent.change(screen.getByLabelText("CPCV Embargo Fraction"), {
      target: { value: "0.02" },
    });

    fireEvent.click(screen.getByRole("button", { name: /Launch Parallel Optimization/i }));
    await waitFor(() => {
      expect(startSpy).toHaveBeenCalled();
    });
    expect(startSpy.mock.calls[0]?.[0]).toMatchObject({
      walk_forward_mode: "combinatorial_purged_cv",
      cpcv_groups: 6,
      cpcv_test_groups: 2,
      purge_bars: 8,
      embargo_pct: 0.02,
    });
  });

  it("saves tail-risk limits and unattended schedule policy in SettingsPage", async () => {
    vi.spyOn(api, "health").mockResolvedValue({
      status: "ok",
      engine: "QuantLab v3.5.0",
      cpu_cores: 8,
      runtimes: {
        rhai: { available: true, latency_class: "~5us" },
        python: { available: true, executable: "/usr/bin/python3", latency_class: "~35us" },
      },
      counts: { projects: 1, datasets: 1, backtests: 1, active_paper_sessions: 0 },
    });
    vi.spyOn(api, "adapters").mockResolvedValue({ adapters: [] });
    vi.spyOn(api, "getRiskDefaults").mockResolvedValue({
      max_order_qty: 1000,
      max_order_notional: 250000,
      max_position_weight: 0.5,
      max_drawdown_pct: 25,
      fat_finger_bps: 500,
      kill_switch_active: false,
      max_portfolio_var_99_pct: 0,
      max_portfolio_cvar_99_pct: 0,
      max_portfolio_abs_beta: 0,
      max_sector_net_exposure_pct: 0,
    });
    vi.spyOn(api, "getIbkrDefaults").mockResolvedValue(DEFAULT_IBKR_CONFIG);
    vi.spyOn(api, "listCredentials").mockResolvedValue({ profiles: [] });
    vi.spyOn(api, "getAlertSettings").mockResolvedValue({
      enabled: false,
      dedup_window_secs: 60,
      eod_summary_hour_utc: 21,
      channels: [],
    });
    vi.spyOn(api, "getSchedulePolicy").mockResolvedValue({
      enabled: false,
      exchange_calendar: "nyse",
      auto_reconcile_at_close: true,
      auto_start_minutes_before_open: 15,
    });
    const putRiskSpy = vi.spyOn(api, "putRiskDefaults").mockResolvedValue({
      max_order_qty: 1000,
      max_order_notional: 250000,
      max_position_weight: 0.5,
      max_drawdown_pct: 25,
      fat_finger_bps: 500,
      kill_switch_active: false,
      max_portfolio_var_99_pct: 5,
      max_portfolio_cvar_99_pct: 7,
      max_portfolio_abs_beta: 1.5,
      max_sector_net_exposure_pct: 30,
    });
    const putSchedSpy = vi.spyOn(api, "putSchedulePolicy").mockResolvedValue({
      enabled: true,
      exchange_calendar: "hkex",
      auto_reconcile_at_close: true,
      auto_start_minutes_before_open: 20,
    });

    render(<SettingsPage />);

    const varInput = await screen.findByLabelText("Max Portfolio VaR 99%");
    fireEvent.change(varInput, { target: { value: "5" } });
    fireEvent.change(screen.getByLabelText("Max Portfolio CVaR 99%"), {
      target: { value: "7" },
    });
    fireEvent.change(screen.getByLabelText("Max Abs Portfolio Beta"), {
      target: { value: "1.5" },
    });
    fireEvent.change(screen.getByLabelText("Max Sector Net Exposure %"), {
      target: { value: "30" },
    });
    fireEvent.click(screen.getByText("Save Global Risk Configuration"));
    await waitFor(() => {
      expect(putRiskSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          max_portfolio_var_99_pct: 5,
          max_portfolio_cvar_99_pct: 7,
          max_portfolio_abs_beta: 1.5,
          max_sector_net_exposure_pct: 30,
        })
      );
    });

    fireEvent.change(screen.getByLabelText("Schedule policy calendar"), {
      target: { value: "hkex" },
    });
    fireEvent.change(screen.getByLabelText("Schedule pre-open lead minutes"), {
      target: { value: "20" },
    });
    fireEvent.click(screen.getByLabelText("Enable Scheduled Ops Pulse"));
    fireEvent.click(screen.getByText("Save Schedule Policy"));
    await waitFor(() => {
      expect(putSchedSpy).toHaveBeenCalledWith({
        enabled: true,
        exchange_calendar: "hkex",
        auto_reconcile_at_close: true,
        auto_start_minutes_before_open: 20,
      });
    });
  });
});
