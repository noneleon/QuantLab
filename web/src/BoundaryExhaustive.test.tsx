import { render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  api,
  DEFAULT_EXECUTION,
  DEFAULT_IBKR_CONFIG,
  type ExecutionVenue,
  fmtAdapterStatus,
  fmtBytes,
  fmtDateTime,
  fmtExecutionVenue,
  fmtLatencyUs,
  fmtPct,
  fmtProvenance,
  fmtTimeShort,
  fmtUsd,
  onAuthRequired,
  type ParentAlgoOrder,
  parseDiagnosticLine,
  resetSessionTokenCache,
  setSessionToken,
  wsUrl,
} from "./api";
import { AlgoOrdersPanel } from "./components/AlgoOrdersPanel";
import { heatmapCellStyle, toTupleSecSeries, toUniqueSecSeries } from "./components/Charts";
import { CurrencyBreakdown } from "./components/CurrencyBreakdown";
import { GreeksStrip } from "./components/GreeksStrip";
import {
  getIdeHasDirtyTabs,
  setIdeHasDirtyTabs,
  subscribeIdeDirtyTabs,
} from "./dirtyGuard";

describe("API formatters & diagnostic parser extreme boundaries", () => {
  it("handles zero, negative, sub-microsecond, and multi-second latency values", () => {
    expect(fmtLatencyUs(0)).toBe("0.0 μs");
    expect(fmtLatencyUs(0.04)).toBe("0.0 μs");
    expect(fmtLatencyUs(999.94)).toBe("999.9 μs");
    expect(fmtLatencyUs(1000)).toBe("1.00 ms");
    expect(fmtLatencyUs(2_500_000)).toBe("2500.00 ms");
  });

  it("handles fmtPct, fmtUsd, and fmtBytes across 0, -0, negative, null, undefined, and multi-MB values", () => {
    expect(fmtPct(0)).toBe("0.00%");
    expect(fmtPct(-0)).toBe("0.00%");
    expect(fmtPct(0.005, 4)).toBe("+0.0050%");
    expect(fmtPct(-99.999, 1)).toBe("-100.0%");

    expect(fmtUsd(0)).toBe("$0.00");
    expect(fmtUsd(-1234.567)).toBe("-$1,234.57");

    expect(fmtBytes(null)).toBe("0 B");
    expect(fmtBytes(undefined)).toBe("0 B");
    expect(fmtBytes(0)).toBe("0 B");
    expect(fmtBytes(-1024)).toBe("0 B");
    expect(fmtBytes(Number.NaN)).toBe("0 B");
    expect(fmtBytes(1023)).toBe("1023 B");
    expect(fmtBytes(1024)).toBe("1.0 KB");
    expect(fmtBytes(1024 * 1024)).toBe("1.00 MB");
    expect(fmtBytes(1024 * 1024 * 100)).toBe("100.00 MB");
  });

  it("guards fmtTimeShort and fmtDateTime against 0, NaN, Infinity, and out-of-range Date crashes", () => {
    expect(fmtTimeShort(0)).toBe("--:--:--");
    expect(fmtTimeShort(Number.NaN)).toBe("--:--:--");
    expect(fmtTimeShort(Number.POSITIVE_INFINITY)).toBe("--:--:--");
    expect(fmtTimeShort(Number.NEGATIVE_INFINITY)).toBe("--:--:--");
    expect(fmtTimeShort(1e28)).toBe("--:--:--");

    expect(fmtDateTime(0)).toBe("—");
    expect(fmtDateTime(Number.NaN)).toBe("—");
    expect(fmtDateTime(Number.POSITIVE_INFINITY)).toBe("—");
    expect(fmtDateTime(1e28)).toBe("—");

    const tsNs = 1_700_000_000_000_000_000;
    expect(fmtTimeShort(tsNs)).toBe("22:13:20");
    expect(fmtDateTime(tsNs)).toBe("2023-11-14 22:13:20");
  });

  it("classifies every supported execution venue accurately into live danger vs paper/testnet badges", () => {
    const liveVenues: ExecutionVenue[] = [
      "ibkr_live",
      "binance_spot_live",
      "binance_futures_live",
      "bybit_live",
      "okx_live",
      "alpaca_live",
      "deribit_live",
    ];
    for (const v of liveVenues) {
      const info = fmtExecutionVenue(v);
      expect(info.badgeClass).toBe("badge-bad");
      expect(info.label).toContain("LIVE");
    }

    const safeVenues: ExecutionVenue[] = [
      "local_paper",
      "ibkr_paper",
      "binance_spot_testnet",
      "binance_futures_testnet",
      "bybit_testnet",
      "okx_demo",
      "alpaca_paper",
      "deribit_testnet",
    ];
    for (const v of safeVenues) {
      const info = fmtExecutionVenue(v);
      expect(info.badgeClass).not.toBe("badge-bad");
    }

    expect(fmtExecutionVenue(undefined)).toEqual({
      label: "LOCAL PAPER",
      badgeClass: "badge-ok",
    });
    expect(fmtExecutionVenue("future_unknown_venue" as ExecutionVenue)).toEqual({
      label: "LOCAL PAPER",
      badgeClass: "badge-ok",
    });
  });

  it("handles unknown provenance and adapter statuses without throwing", () => {
    expect(fmtProvenance("sample")).toBe("Sample Data");
    expect(fmtProvenance("custom_vendor_pit")).toBe("custom_vendor_pit");
    expect(fmtAdapterStatus("active")).toEqual({ label: "Active", badgeClass: "badge-ok" });
    expect(fmtAdapterStatus("degraded_custom")).toEqual({
      label: "degraded_custom",
      badgeClass: "badge-muted",
    });
  });

  it("parses diagnostic line numbers across Python, Rhai, Rust-style colons, line 0, and malformed strings", () => {
    expect(parseDiagnosticLine("")).toBeNull();
    expect(parseDiagnosticLine("line 0 is invalid 1-indexed")).toBeNull();
    expect(parseDiagnosticLine("main.rhai:1:4: unexpected token")).toBe(1);
    expect(parseDiagnosticLine("File \"main.py\", line 9999, in on_bar")).toBe(9999);
    expect(parseDiagnosticLine("Error at LINE   42  in expression")).toBe(42);
    expect(parseDiagnosticLine("port 127.0.0.1:8765 refused")).toBeNull();
  });

  it("keeps safe paper defaults in DEFAULT_IBKR_CONFIG and DEFAULT_EXECUTION", () => {
    expect(DEFAULT_IBKR_CONFIG.mode).toBe("paper");
    expect(DEFAULT_IBKR_CONFIG.port).toBe(7497);
    expect(DEFAULT_EXECUTION.initial_cash).toBeGreaterThan(0);
    expect(DEFAULT_EXECUTION.bar_fill_mode).toBe("next_bar_open");
  });
});

describe("Charts time-series deduplication & heatmap clamping boundaries", () => {
  it("handles empty and single-element arrays in toUniqueSecSeries and toTupleSecSeries", () => {
    expect(toUniqueSecSeries([])).toEqual([]);
    const single = toUniqueSecSeries([{ ts_ns: 1_700_000_000_000_000_000, v: 42 }]);
    expect(single).toHaveLength(1);
    expect(Number(single[0]?.sec)).toBe(1_700_000_000);

    expect(toTupleSecSeries([])).toEqual([]);
    expect(
      toTupleSecSeries([
        [1_700_000_000_000_000_000, Number.POSITIVE_INFINITY],
        [1_700_000_001_000_000_000, Number.NEGATIVE_INFINITY],
        [Number.NaN, 100],
      ])
    ).toEqual([]);
  });

  it("maintains strict monotonic timestamps across 25 identical-nanosecond HFT burst collisions", () => {
    const t0 = 1_700_000_500_000_000_000;
    const burst = Array.from({ length: 25 }, (_, idx) => ({
      ts_ns: t0,
      seq: idx,
      equity: 100_000 - idx * 10,
    }));
    const series = toUniqueSecSeries(burst);
    expect(series).toHaveLength(25);
    for (let i = 1; i < series.length; i++) {
      expect(Number(series[i]!.sec)).toBeGreaterThan(Number(series[i - 1]!.sec));
    }
  });

  it("clamps out-of-range and NaN intensities in heatmapCellStyle safely across themes", () => {
    for (const theme of ["light", "dark"] as const) {
      for (const tone of ["pos", "neg", "accent"] as const) {
        for (const badIntensity of [-10, Number.NaN, Number.POSITIVE_INFINITY, 999]) {
          const st = heatmapCellStyle(tone, badIntensity, theme);
          expect(typeof st.background).toBe("string");
          expect(String(st.background)).not.toContain("NaN");
          expect(typeof st.color).toBe("string");
        }
      }
    }
  });
});

describe("API HTTP error handling, auth listener state machine, and URL encoding boundaries", () => {
  const originalFetch = globalThis.fetch;

  beforeEach(() => {
    resetSessionTokenCache();
    document.head.innerHTML = "";
    document.body.innerHTML = "";
  });

  afterEach(() => {
    globalThis.fetch = originalFetch;
    resetSessionTokenCache();
    vi.restoreAllMocks();
  });

  it("notifies onAuthRequired listeners on HTTP 401 and clears after setSessionToken", async () => {
    const events: boolean[] = [];
    const unsub = onAuthRequired((req) => events.push(req));

    globalThis.fetch = vi.fn(async () => {
      return new Response(JSON.stringify({ error: "Missing capability token" }), {
        status: 401,
        headers: { "Content-Type": "application/json" },
      });
    }) as typeof fetch;

    await expect(api.listProjects()).rejects.toThrow(/Missing capability token|401/i);
    expect(events).toContain(true);

    setSessionToken("manual-operator-token-1234567890");
    expect(events[events.length - 1]).toBe(false);
    unsub();
  });

  it("surfaces clean error messages on non-JSON 502/500 plaintext bodies", async () => {
    globalThis.fetch = vi.fn(async () => {
      return new Response("502 Bad Gateway (upstream proxy error)", {
        status: 502,
        headers: { "Content-Type": "text/plain" },
      });
    }) as typeof fetch;

    await expect(api.health()).rejects.toThrow(/502|Bad Gateway/i);
  });

  it("URL-encodes special characters in dataset names", async () => {
    setSessionToken("tok-url-encode-check-123456");
    const seenUrls: string[] = [];
    globalThis.fetch = vi.fn(async (input: RequestInfo | URL) => {
      seenUrls.push(String(input));
      return new Response(
        JSON.stringify({
          dataset: "ok",
          fundamentals: [],
          earnings_events: [],
          constituent_windows: {},
        }),
        {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }
      );
    }) as typeof fetch;

    await api.getDatasetFundamentals("BTC/USD@BINANCE #1");
    expect(seenUrls[0]).toContain(encodeURIComponent("BTC/USD@BINANCE #1"));
  });

  it("normalizes wsUrl paths with or without leading slash", () => {
    expect(wsUrl("ws/paper/sess-1")).toMatch(/^wss?:\/\/.+\/ws\/paper\/sess-1$/);
    expect(wsUrl("/ws/paper/sess-1")).toMatch(/^wss?:\/\/.+\/ws\/paper\/sess-1$/);
  });
});

describe("dirtyGuard & React UI boundary rendering (GreeksStrip, CurrencyBreakdown, AlgoOrdersPanel)", () => {
  afterEach(() => {
    setIdeHasDirtyTabs(false);
  });

  it("deduplicates identical dirty state updates and unsubscribes listeners cleanly", () => {
    const calls: boolean[] = [];
    const unsub = subscribeIdeDirtyTabs((d) => calls.push(d));
    expect(getIdeHasDirtyTabs()).toBe(false);

    setIdeHasDirtyTabs(false);
    expect(calls).toEqual([]);

    setIdeHasDirtyTabs(true);
    setIdeHasDirtyTabs(true);
    expect(calls).toEqual([true]);

    unsub();
    setIdeHasDirtyTabs(false);
    expect(calls).toEqual([true]);
    expect(getIdeHasDirtyTabs()).toBe(false);
  });

  it("hides GreeksStrip on null/near-zero noise unless alwaysShow=true, and formats signed negative Greeks", () => {
    const { rerender, container } = render(<GreeksStrip greeks={null} />);
    expect(container.firstChild).toBeNull();

    rerender(
      <GreeksStrip
        greeks={{
          net_delta_dollars: 1e-9,
          net_gamma_1pct_dollars: -1e-9,
          net_vega_1vol_dollars: 0,
          net_theta_daily_dollars: 0,
          by_underlying: {},
        }}
        stressMarginReq={0}
      />
    );
    expect(container.firstChild).toBeNull();

    rerender(
      <GreeksStrip
        alwaysShow
        stressMarginReq={12500.5}
        greeks={{
          net_delta_dollars: -45200.75,
          net_gamma_1pct_dollars: -1200.0,
          net_vega_1vol_dollars: 840.25,
          net_theta_daily_dollars: -315.4,
          by_underlying: {},
        }}
      />
    );
    expect(screen.getByTestId("greeks-strip")).toBeTruthy();
    expect(screen.getByTestId("greeks-strip").textContent).toContain("-$45,200.75");
  });

  it("hides CurrencyBreakdown on 0 or 1 currency/NaN entries, and renders negative FX margin debt", () => {
    const { rerender, container } = render(
      <CurrencyBreakdown cashBalances={{ USD: 100_000, EUR: Number.NaN, JPY: 1e-11 }} />
    );
    expect(container.firstChild).toBeNull();

    rerender(
      <CurrencyBreakdown
        baseCurrency="USD"
        cashBalances={{ USD: 120_000.5, HKD: -45_000.25, EUR: 8_500 }}
      />
    );
    const strip = screen.getByTestId("currency-breakdown");
    expect(strip.textContent).toContain("USD");
    expect(strip.textContent).toContain("HKD");
    expect(strip.textContent).toContain("EUR");
  });

  it("protects AlgoOrdersPanel progress calculation when total_quantity is 0 or filled_qty exceeds target", () => {
    const algos: ParentAlgoOrder[] = [
      {
        parent_id: "ALG-ZERO",
        symbol: "BTCUSDT",
        side: "buy",
        total_quantity: 0,
        filled_qty: 0,
        remaining_qty: 0,
        status: "risk_halted",
        params: { algo: "twap", duration_secs: 60, slice_count: 4 },
        child_orders_submitted: 0,
        active_child_order_ids: [],
        arrival_mid_price: 65000,
        exec_vwap: 0,
        market_interval_vwap: 65000,
        implementation_shortfall_bps: 0,
        vwap_slippage_bps: 0,
        total_fees: 0,
        reject_reason: "halted",
        created_ts_ns: 1,
        updated_ts_ns: 2,
        tag: "",
      },
      {
        parent_id: "ALG-OVER",
        symbol: "SPY",
        side: "sell",
        total_quantity: 10,
        filled_qty: 12,
        remaining_qty: 0,
        status: "completed",
        params: { algo: "pov", participation_rate: 0.1 },
        child_orders_submitted: 3,
        active_child_order_ids: [],
        arrival_mid_price: 500,
        exec_vwap: 500.2,
        market_interval_vwap: 500.1,
        implementation_shortfall_bps: -4.0,
        vwap_slippage_bps: -2.0,
        total_fees: 1.5,
        created_ts_ns: 1,
        updated_ts_ns: 2,
        tag: "",
      },
    ];
    const cancelSpy = vi.fn();
    const { container } = render(<AlgoOrdersPanel algos={algos} onCancel={cancelSpy} />);
    expect(container.textContent).toContain("ALG-ZERO");
    expect(container.textContent).toContain("ALG-OVER");
    expect(container.textContent).not.toContain("NaN");
    expect(container.textContent).not.toContain("Infinity");
  });
});
