import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { api } from "../api";
import { GreeksStrip } from "../components/GreeksStrip";
import { OptionsLabPage } from "./OptionsLabPage";

vi.mock("../components/Toast", () => ({
  useToast: () => ({ notify: vi.fn() }),
}));

vi.mock("../api", () => ({
  api: {
    listDatasets: vi.fn().mockResolvedValue([
      {
        id: "ds-opt",
        name: "synth-spy-options",
        description: "Synthetic SPY options",
        asset_class: "option_contract",
        resolution: "daily",
        provenance: "synthetic",
        schema_kind: "option_chain",
        is_tick: false,
        symbols: ["SPY"],
        row_count: 66,
        start_ts_ns: 0,
        end_ts_ns: 0,
        content_hash: "abc",
        created_at: "2026-12-29T00:00:00Z",
        warnings: [],
      },
    ]),
    getDatasetOptionChain: vi.fn().mockResolvedValue({
      dataset: "synth-spy-options",
      ts_ns: 0,
      underlying: "SPY",
      underlying_price: 500,
      risk_free_rate: 0.045,
      dividend_yield: 0.013,
      snapshot_count: 3,
      contracts: [
        { symbol: "SPY-20261218-480-P", underlying: "SPY", expiry_ymd: 20261218, expiry_ts_ns: 1, strike: 480, right: "put", multiplier: 100, bid: 1.0, ask: 1.1, mark_iv: 0.25, greeks: { delta: -0.18, gamma: 0.01, theta_per_day: -0.05, vega_per_vol_pt: 0.3, rho: -0.1, vanna: 0, volga: 0 } },
        { symbol: "SPY-20261218-485-P", underlying: "SPY", expiry_ymd: 20261218, expiry_ts_ns: 1, strike: 485, right: "put", multiplier: 100, bid: 1.8, ask: 1.9, mark_iv: 0.23, greeks: { delta: -0.25, gamma: 0.015, theta_per_day: -0.06, vega_per_vol_pt: 0.35, rho: -0.12, vanna: 0, volga: 0 } },
        { symbol: "SPY-20261218-515-C", underlying: "SPY", expiry_ymd: 20261218, expiry_ts_ns: 1, strike: 515, right: "call", multiplier: 100, bid: 1.7, ask: 1.8, mark_iv: 0.21, greeks: { delta: 0.24, gamma: 0.014, theta_per_day: -0.06, vega_per_vol_pt: 0.34, rho: 0.11, vanna: 0, volga: 0 } },
        { symbol: "SPY-20261218-520-C", underlying: "SPY", expiry_ymd: 20261218, expiry_ts_ns: 1, strike: 520, right: "call", multiplier: 100, bid: 0.9, ask: 1.0, mark_iv: 0.22, greeks: { delta: 0.17, gamma: 0.01, theta_per_day: -0.05, vega_per_vol_pt: 0.29, rho: 0.09, vanna: 0, volga: 0 } },
      ],
      svi_smiles: [
        { expiry_ymd: 20261218, t_years: 30 / 365, a: 0.002, b: 0.03, rho: -0.3, m: 0, sigma: 0.15 },
      ],
    }),
    generateSynthOptions: vi.fn(),
  },
}));

describe("OptionsLabPage & GreeksStrip", () => {
  it("renders portfolio Greeks and SPAN stress margin strip", () => {
    render(
      <GreeksStrip
        greeks={{
          net_delta_dollars: 1250,
          net_gamma_1pct_dollars: -45,
          net_vega_1vol_dollars: -120,
          net_theta_daily_dollars: 38.5,
          by_underlying: {},
        }}
        stressMarginReq={350}
      />
    );
    expect(screen.getByTestId("greeks-strip")).toBeTruthy();
    expect(screen.getByText(/\+\$1,250\.00/)).toBeTruthy();
    expect(screen.getByText(/\$350\.00/)).toBeTruthy();
  });

  it("loads option chain ladder, payoff diagram, SVI smile, and scrubs snapshots", async () => {
    render(<OptionsLabPage />);
    expect(await screen.findByText(/Option Chain Ladder/)).toBeTruthy();
    expect(await screen.findByText(/SPY \$500\.00/)).toBeTruthy();
    expect(screen.getByText(/Multi-Leg Expiration Payoff/)).toBeTruthy();
    expect(screen.getByText(/SVI Volatility Smile/)).toBeTruthy();
    expect(screen.getByText(/Snapshot 1 \/ 3/)).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Next Snapshot"));
    expect(await screen.findByText(/Snapshot 2 \/ 3/)).toBeTruthy();
    expect(api.getDatasetOptionChain).toHaveBeenCalledWith("synth-spy-options", 1);
  });
});
