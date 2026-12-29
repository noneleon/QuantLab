import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { api, DEFAULT_IBKR_CONFIG } from "../api";
import { DataCatalogPage } from "./DataCatalogPage";
import { PaperTradingPage } from "./PaperTradingPage";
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
}));

vi.mock("../components/FundamentalsPanel", () => ({
  FundamentalsPanel: () => <div data-testid="mock-fundamentals" />,
}));

describe("v3.4.0 Workstation UI", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    localStorage.clear();
  });

  it("persists global exchange calendar, fee model, tax-lot, wash-sale, and DRIP defaults in SettingsPage", async () => {
    vi.spyOn(api, "health").mockResolvedValue({
      status: "ok",
      version: "3.4.0",
      engine: "QuantLab Native Rust v3.4.0",
      cpu_cores: 8,
      runtimes: {
        rhai: { available: true, latency_class: "~5us" },
        python: { available: true, latency_class: "~35us" },
      },
      counts: {
        projects: 2,
        datasets: 3,
        backtests: 1,
        optimizations: 0,
        paper_sessions: 0,
      },
    } as never);
    vi.spyOn(api, "adapters").mockResolvedValue({ adapters: [] });
    vi.spyOn(api, "getRiskDefaults").mockResolvedValue({
      max_order_qty: 1000,
      max_order_notional: 250000,
      max_position_weight: 0.5,
      max_drawdown_pct: 25,
      fat_finger_bps: 500,
      kill_switch_active: false,
    });
    vi.spyOn(api, "getIbkrDefaults").mockResolvedValue(DEFAULT_IBKR_CONFIG);
    vi.spyOn(api, "listCredentials").mockResolvedValue({ profiles: [] });
    vi.spyOn(api, "getAlertSettings").mockResolvedValue({
      enabled: false,
      dedup_window_secs: 60,
      eod_summary_hour_utc: 21,
      channels: [],
    });

    render(<SettingsPage />);
    const calSelect = await screen.findByLabelText("Default exchange calendar");
    fireEvent.change(calSelect, { target: { value: "hkex" } });
    fireEvent.change(screen.getByLabelText("Default fee model"), {
      target: { value: "hkex_equity" },
    });
    fireEvent.change(screen.getByLabelText("Default tax-lot method"), {
      target: { value: "hifo" },
    });
    fireEvent.click(screen.getByLabelText("IRS 30-Day Wash-Sale Tracking"));
    fireEvent.click(screen.getByLabelText("Automatic DRIP on Dividend Pay-Date"));
    fireEvent.click(screen.getByText("Save Equity & Tax Defaults"));

    const saved = JSON.parse(localStorage.getItem("quantlab.v34.exec_defaults") ?? "{}");
    expect(saved.exchange_calendar).toBe("hkex");
    expect(saved.fee_model).toBe("hkex_equity");
    expect(saved.tax_lot_method).toBe("hifo");
    expect(saved.enable_wash_sale_tracking).toBe(true);
    expect(saved.enable_drip).toBe(true);
  });

  it("opens Continuous Futures Stitcher modal and exposes real option-chain providers in DataCatalogPage", async () => {
    vi.spyOn(api, "listDatasets").mockResolvedValue([]);
    vi.spyOn(api, "listRecorders").mockResolvedValue([]);
    vi.spyOn(api, "listCredentials").mockResolvedValue({ profiles: [] });
    const stitchSpy = vi.spyOn(api, "stitchContinuousFutures").mockResolvedValue({
      dataset: {
        id: "ds-1",
        name: "es-continuous",
        row_count: 100,
        schema_kind: "bars",
        asset_class: "futures",
        provenance: "synthetic",
        symbols: ["ES"],
        resolution: "daily",
        content_hash: "abc",
        file_path: "/tmp/es.parquet",
        file_size_bytes: 1024,
        created_at: "2026-12-29T00:00:00Z",
        is_tick: false,
        description: "",
        warnings: [],
      } as never,
      rolls: [
        {
          ts_ns: 100,
          from_contract: "ESH26",
          to_contract: "ESM26",
          from_price: 5000,
          to_price: 5050,
          price_offset: 50,
          ratio: 1.01,
        },
      ],
    });
    vi.spyOn(api, "getDatasetSummary").mockRejectedValue(new Error("skip"));

    render(
      <MemoryRouter>
        <DataCatalogPage />
      </MemoryRouter>
    );

    expect(screen.getByText("Bybit V5 Option Chain (Snapshot)")).toBeTruthy();
    expect(screen.getByText("OKX V5 Option Chain (Snapshot)")).toBeTruthy();
    expect(screen.getByText("Deribit Option Chain (Snapshot)")).toBeTruthy();
    expect(screen.getByText("Alpaca US Option Chain (Snapshot)")).toBeTruthy();
    expect(screen.getByLabelText("OptionChain")).toBeTruthy();

    fireEvent.click(screen.getByText("Continuous Futures Stitcher"));
    const textarea = await screen.findByPlaceholderText(/ESH26,es-h26,2026-03-20/);
    fireEvent.change(textarea, {
      target: { value: "ESH26,es-h26,2026-03-20\nESM26,es-m26,2026-06-19" },
    });
    fireEvent.click(screen.getByText("Build Continuous Dataset"));

    await waitFor(() => {
      expect(stitchSpy).toHaveBeenCalledTimes(1);
    });
    expect(stitchSpy.mock.calls[0]?.[0].continuous_symbol).toBe("ES");
  });

  it("renders recoverable crashed session banner and multi-venue route binding in PaperTradingPage", async () => {
    vi.spyOn(api, "listProjects").mockResolvedValue([]);
    vi.spyOn(api, "listPaperSessions").mockResolvedValue([]);
    vi.spyOn(api, "getIbkrDefaults").mockResolvedValue(DEFAULT_IBKR_CONFIG);
    vi.spyOn(api, "listCredentials").mockResolvedValue({ profiles: [] });
    vi.spyOn(api, "listPersistedPaperSessions").mockResolvedValue([
      {
        session_id: "crashed-12345678",
        config_json: "{}",
        status: "crashed",
        portfolio_snapshot_json: "{}",
        risk_state_json: "{}",
        started_at: "2026-12-29T01:00:00Z",
        updated_at: "2026-12-29T02:00:00Z",
      },
    ]);
    const resumeSpy = vi
      .spyOn(api, "resumePaperSession")
      .mockRejectedValue(new Error("stub"));
    const flattenSpy = vi
      .spyOn(api, "flattenOrphansPaperSession")
      .mockResolvedValue({ flattened: true, session_id: "crashed-12345678" });

    render(
      <MemoryRouter>
        <PaperTradingPage />
      </MemoryRouter>
    );

    expect(await screen.findByText(/RECOVERABLE CRASHED SESSION/)).toBeTruthy();
    fireEvent.click(screen.getByText("Recover & Resume"));
    await waitFor(() => expect(resumeSpy).toHaveBeenCalledWith("crashed-12345678"));
    fireEvent.click(screen.getByText("Flatten Orphans"));
    await waitFor(() => expect(flattenSpy).toHaveBeenCalledWith("crashed-12345678"));

    fireEvent.click(screen.getByText("+ Bind Venue"));
    expect(await screen.findByText(/perp → binance_futures_testnet/)).toBeTruthy();
  });
});
