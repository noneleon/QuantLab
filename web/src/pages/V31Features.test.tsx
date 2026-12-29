import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { api, type DatasetInfo, type FactorTearsheetReport, type OptimizationJobSnapshot } from "../api";
import { ToastProvider } from "../components/Toast";
import { ThemeProvider } from "../theme";
import { OptimizerPage } from "./OptimizerPage";
import { ResearchPage } from "./ResearchPage";

vi.mock("../components/Charts", async () => {
  const actual = await vi.importActual<typeof import("../components/Charts")>(
    "../components/Charts"
  );
  return {
    ...actual,
    TupleLineChart: ({ seriesList }: { seriesList: { label: string }[] }) => (
      <div data-testid="mock-tuple-chart">{seriesList.map((s) => s.label).join(", ")}</div>
    ),
    CandlestickTradesChart: () => <div data-testid="mock-candle-chart" />,
    CorrelationMatrixGrid: () => <div data-testid="mock-corr-grid" />,
    EquityDrawdownChart: () => <div data-testid="mock-eq-chart" />,
  };
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const MOCK_DATASETS: DatasetInfo[] = [
  {
    id: "ds-1",
    name: "synth-us-daily",
    description: "6-symbol daily panel",
    asset_class: "equity",
    resolution: "daily",
    provenance: "synthetic",
    is_tick: false,
    schema_kind: "bars",
    symbols: ["AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "META"],
    row_count: 600,
    start_ts_ns: 1704067200000000000,
    end_ts_ns: 1712000000000000000,
    content_hash: "deadbeef",
    file_path: "synth-us-daily.parquet",
    file_size_bytes: 1024,
    created_at: "2026-12-29T00:00:00Z",
    warnings: [],
  },
];

describe("Issue #31 Web UI: Cross-Sectional Factor Tearsheet & Async Optimizer", () => {
  it("renders Cross-Sectional Factor Tearsheet tab, runs factor analysis, and shows IC table + exports", async () => {
    vi.spyOn(api, "listDatasets").mockResolvedValue(MOCK_DATASETS);
    vi.spyOn(api, "indicators").mockResolvedValue([]);
    vi.spyOn(api, "runResearch").mockResolvedValue({
      dataset: "synth-us-daily",
      primary_symbol: "AAPL",
      symbols: ["AAPL", "MSFT"],
      primary_bars: [],
      symbol_stats: [],
      normalized_prices: [],
      correlation_matrix: [],
      return_histogram: [],
      indicator_outputs: [],
      catalog_indicators: [],
    });

    const mockTearsheet: FactorTearsheetReport = {
      factor: "momentum_roc",
      lookback: 14,
      direction: 1,
      zscore_normalize: true,
      dataset_names: ["synth-us-daily"],
      symbols: ["AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "META"],
      periods: [1, 5],
      quantiles: 3,
      observations: 100,
      factor_autocorr_lag1: 0.85,
      by_period: {
        "1": {
          period: 1,
          mean_pearson_ic: 0.21,
          mean_rank_ic: 0.24,
          ic_std: 0.12,
          ic_ir: 2.0,
          t_stat: 4.5,
          hit_rate_pct: 72.5,
          rank_ic_series: [[1704067200000000000, 0.2]],
          rolling_rank_ic: [[1704067200000000000, 0.2]],
          quantile_mean_returns: [-0.002, 0.001, 0.004],
          quantile_cumulative: [
            [[1704067200000000000, 0.998]],
            [[1704067200000000000, 1.001]],
            [[1704067200000000000, 1.004]],
          ],
          long_short_mean_return: 0.006,
          long_short_cumulative: [[1704067200000000000, 1.006]],
          mean_turnover: 0.18,
          mean_turnover_pct: 18.0,
        },
        "5": {
          period: 5,
          mean_pearson_ic: 0.31,
          mean_rank_ic: 0.34,
          ic_std: 0.14,
          ic_ir: 2.43,
          t_stat: 5.2,
          hit_rate_pct: 78.0,
          rank_ic_series: [[1704067200000000000, 0.3]],
          rolling_rank_ic: [[1704067200000000000, 0.3]],
          quantile_mean_returns: [-0.005, 0.002, 0.009],
          quantile_cumulative: [
            [[1704067200000000000, 0.995]],
            [[1704067200000000000, 1.002]],
            [[1704067200000000000, 1.009]],
          ],
          long_short_mean_return: 0.014,
          long_short_cumulative: [[1704067200000000000, 1.014]],
          mean_turnover: 0.12,
          mean_turnover_pct: 12.0,
        },
      },
    };
    const ftSpy = vi.spyOn(api, "runFactorTearsheet").mockResolvedValue(mockTearsheet);

    render(
      <MemoryRouter>
        <ThemeProvider>
          <ToastProvider>
            <ResearchPage />
          </ToastProvider>
        </ThemeProvider>
      </MemoryRouter>
    );

    fireEvent.click(screen.getByRole("tab", { name: /Cross-Sectional Factor Tearsheet/i }));
    fireEvent.click(screen.getByRole("button", { name: /Run Factor Tearsheet/i }));

    await waitFor(() => {
      expect(ftSpy).toHaveBeenCalledTimes(1);
      expect(screen.getByText("0.2400")).toBeTruthy();
      expect(screen.getByText("Export CSV")).toBeTruthy();
      expect(screen.getByText("Export JSON")).toBeTruthy();
    });
  });

  it("launches an async optimization job, displays progress, and cancels immediately", async () => {
    vi.spyOn(api, "listProjects").mockResolvedValue([
      {
        id: "sma_crossover_rhai",
        manifest: {
          name: "SMA Crossover",
          description: "demo",
          language: "rhai",
          entry_file: "main.rhai",
          default_dataset: "synth-us-daily",
          parameters: { fast: 5, slow: 20 },
          tags: [],
          updated_at: "2026-12-29T00:00:00Z",
        },
        files: [],
        tree_hash: "abc",
      },
    ]);
    vi.spyOn(api, "listDatasets").mockResolvedValue(MOCK_DATASETS);
    vi.spyOn(api, "listOptimizations").mockResolvedValue([]);

    const runningJob: OptimizationJobSnapshot = {
      job_id: "job-123",
      project_id: "sma_crossover_rhai",
      dataset: "synth-us-daily",
      method: "grid",
      objective: "sharpe_ratio",
      status: "running",
      completed: 12,
      total: 100,
      pct: 12.0,
      best_objective: 1.42,
      elapsed_ms: 250,
      created_at: "2026-12-29T00:00:00Z",
      finished_at: null,
      error: null,
      result_id: null,
    };
    const cancelledJob: OptimizationJobSnapshot = {
      ...runningJob,
      status: "cancelled",
      finished_at: "2026-12-29T00:00:01Z",
    };

    const startSpy = vi.spyOn(api, "startOptimizationJob").mockResolvedValue(runningJob);
    const cancelSpy = vi.spyOn(api, "cancelOptimizationJob").mockResolvedValue(cancelledJob);

    render(
      <ThemeProvider>
        <ToastProvider>
          <OptimizerPage />
        </ToastProvider>
      </ThemeProvider>
    );

    await waitFor(() => {
      expect(screen.getByRole("button", { name: /Launch Parallel Optimization/i })).toBeTruthy();
    });

    fireEvent.click(screen.getByRole("button", { name: /Launch Parallel Optimization/i }));

    await waitFor(() => {
      expect(startSpy).toHaveBeenCalledTimes(1);
      expect(screen.getByTestId("optimizer-job-progress")).toBeTruthy();
      expect(screen.getByText(/12 \/ 100/i)).toBeTruthy();
    });

    fireEvent.click(screen.getByRole("button", { name: /Cancel Optimization/i }));

    await waitFor(() => {
      expect(cancelSpy).toHaveBeenCalledWith("job-123");
      expect(screen.getByText(/Job Status: cancelled/i)).toBeTruthy();
    });
  });
});
