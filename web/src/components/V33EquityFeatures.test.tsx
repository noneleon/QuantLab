import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { api } from "../api";
import { EquityBasketOptimizer } from "./EquityBasketOptimizer";
import { FundamentalsPanel } from "./FundamentalsPanel";

vi.mock("./Toast", () => ({
  useToast: () => ({ notify: vi.fn() }),
}));

vi.mock("../api", () => ({
  api: {
    optimizeEquityBasket: vi.fn().mockResolvedValue({
      mandate: "dollar_neutral_long_short",
      weights: { AAPL: 0.6, MSFT: 0.4, XOM: -0.4, DUK: -0.6 },
      sector_net_exposures: { information_technology: 1.0, energy: -0.4, utilities: -0.6 },
      sector_gross_exposures: { information_technology: 1.0, energy: 0.4, utilities: 0.6 },
      gross_exposure: 2.0,
      net_exposure: 0.0,
      long_exposure: 1.0,
      short_exposure: 1.0,
      portfolio_beta: 0.12,
      expected_alpha: 0.13,
      estimated_turnover: 2.0,
      estimated_tracking_error: 0.25,
      iterations: 12,
      converged: true,
      warnings: [],
    }),
    getDatasetFundamentals: vi.fn().mockResolvedValue({
      dataset: "synth-us-daily",
      fundamentals: [{ symbol: "AAPL", report_period: "2026Q3", filing_ts_ns: 100, pe_ratio: 28.0 }],
      earnings_events: [{ symbol: "AAPL", announce_ts_ns: 200, surprise_pct: 8.5 }],
      constituent_windows: { AAPL: { start_ts_ns: 0, end_ts_ns: null } },
    }),
    updateDatasetFundamentals: vi.fn().mockResolvedValue({
      name: "synth-us-daily",
      constituent_windows: { AAPL: { start_ts_ns: 0, end_ts_ns: null } },
    }),
  },
}));

describe("v3.3.0 Equity Workstation Components", () => {
  it("solves dollar-neutral equity basket weights and renders exposures", async () => {
    render(<EquityBasketOptimizer />);
    expect(screen.getByTestId("equity-basket-optimizer")).toBeTruthy();
    fireEvent.click(screen.getByText("Solve Equity Basket Weights"));
    await waitFor(() => {
      expect(api.optimizeEquityBasket).toHaveBeenCalledTimes(1);
    });
    expect(await screen.findByText("AAPL")).toBeTruthy();
    expect(screen.getByText("200.0% / 0.0%")).toBeTruthy();
  });

  it("loads and saves PIT fundamentals & earnings metadata", async () => {
    render(<FundamentalsPanel datasetName="synth-us-daily" />);
    expect(await screen.findByText(/1 filings · 1 earnings · 1 windows/)).toBeTruthy();
    fireEvent.click(screen.getByText("Save PIT Metadata"));
    await waitFor(() => {
      expect(api.updateDatasetFundamentals).toHaveBeenCalledTimes(1);
    });
  });
});
