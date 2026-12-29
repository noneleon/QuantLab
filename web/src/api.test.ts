import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  api,
  fmtAdapterStatus,
  fmtBytes,
  fmtExecutionVenue,
  fmtLatencyUs,
  fmtPct,
  fmtProvenance,
  fmtUsd,
  parseDiagnosticLine,
  resetSessionTokenCache,
  wsUrl,
} from "./api";

describe("formatters & diagnostics", () => {
  it("formats microsecond and millisecond latencies", () => {
    expect(fmtLatencyUs(5.42)).toBe("5.4 μs");
    expect(fmtLatencyUs(37.34)).toBe("37.3 μs");
    expect(fmtLatencyUs(1450)).toBe("1.45 ms");
  });

  it("formats signed percentages, byte sizes, and USD", () => {
    expect(fmtPct(12.345)).toBe("+12.35%");
    expect(fmtPct(-4.2)).toBe("-4.20%");
    expect(fmtUsd(105420.5)).toContain("105,420.50");
    expect(fmtBytes(0)).toBe("0 B");
    expect(fmtBytes(512)).toBe("512 B");
    expect(fmtBytes(15_360)).toBe("15.0 KB");
    expect(fmtBytes(2_621_440)).toBe("2.50 MB");
  });

  it("formats provenance (including Live Recorded) and adapter status into human-readable English labels", () => {
    expect(fmtProvenance("real_historical")).toBe("Real Historical");
    expect(fmtProvenance("live_recorded")).toBe("Live Recorded");
    expect(fmtProvenance("synthetic")).toBe("Synthetic Sim");
    expect(fmtAdapterStatus("pluggable_ready").label).toBe("Ready");
    expect(fmtAdapterStatus("pluggable_scaffold").label).toBe("Scaffold");
    expect(fmtExecutionVenue("local_paper").label).toBe("LOCAL PAPER");
    expect(fmtExecutionVenue("ibkr_paper").label).toBe("IBKR PAPER");
    expect(fmtExecutionVenue("ibkr_live").label).toBe("IBKR LIVE");
  });

  it("extracts error line numbers from Python and Rhai diagnostics", () => {
    expect(
      parseDiagnosticLine("IndentationError: expected an indented block (main.py, line 23)")
    ).toBe(23);
    expect(parseDiagnosticLine("Syntax error: Expecting ';' (line 14, position 5)")).toBe(14);
    expect(parseDiagnosticLine("No line info here")).toBeNull();
  });
});

describe("API security headers, CSRF meta token & CSV/JSONL/v2.6 endpoints", () => {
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

  it("builds same-origin WebSocket URLs without leaking session tokens in query strings", () => {
    const meta = document.createElement("meta");
    meta.setAttribute("name", "quantlab-csrf-token");
    meta.setAttribute("content", "secret-csrf-token-123");
    document.head.appendChild(meta);

    const url = wsUrl("/ws/engine");
    expect(url).toMatch(/^wss?:\/\/.+\/ws\/engine$/);
    expect(url).not.toContain("token=");
    expect(url).not.toContain("secret-csrf-token-123");
  });

  it("injects X-QuantLab-Token from meta tag and X-Requested-With on API requests", async () => {
    const meta = document.createElement("meta");
    meta.setAttribute("name", "quantlab-csrf-token");
    meta.setAttribute("content", "meta-capability-token-999");
    document.head.appendChild(meta);

    const fetchMock = vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
      const headers = new Headers(init?.headers);
      expect(headers.get("X-QuantLab-Token")).toBe("meta-capability-token-999");
      expect(headers.get("X-Requested-With")).toBe("QuantLabWorkstation");
      return new Response(JSON.stringify({ status: "ok" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    });
    globalThis.fetch = fetchMock as typeof fetch;

    const res = await api.health();
    expect(res.status).toBe("ok");
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  it("parses dynamic Content-Disposition filename in downloadDatasetCsv and downloadDatasetJsonl", async () => {
    const meta = document.createElement("meta");
    meta.setAttribute("name", "quantlab-csrf-token");
    meta.setAttribute("content", "csv-export-tok");
    document.head.appendChild(meta);

    const clickSpy = vi
      .spyOn(HTMLAnchorElement.prototype, "click")
      .mockImplementation(() => {});

    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.endsWith("/export.jsonl")) {
        return new Response('{"ts_ns":1,"symbol":"BTCUSDT","bids":[],"asks":[]}\n', {
          status: 200,
          headers: {
            "Content-Type": "application/x-ndjson; charset=utf-8",
            "Content-Disposition": 'attachment; filename="live-l2-btcusdt.jsonl"',
          },
        });
      }
      return new Response("timestamp,symbol,open,high,low,close,volume\n", {
        status: 200,
        headers: {
          "Content-Type": "text/csv; charset=utf-8",
          "Content-Disposition": 'attachment; filename="synth-spy-5m.csv"',
        },
      });
    });
    globalThis.fetch = fetchMock as typeof fetch;

    const csvFile = await api.downloadDatasetCsv("synth-spy-5m");
    expect(csvFile).toBe("synth-spy-5m.csv");

    const jsonlFile = await api.downloadDatasetJsonl("live-l2-btcusdt");
    expect(jsonlFile).toBe("live-l2-btcusdt.jsonl");
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(clickSpy).toHaveBeenCalledTimes(2);
  });

  it("sends v2.6 LiveFeedRecorder, SymbolProperties metadata, and paginated backfill payloads", async () => {
    const meta = document.createElement("meta");
    meta.setAttribute("name", "quantlab-csrf-token");
    meta.setAttribute("content", "v26-tok");
    document.head.appendChild(meta);

    const seenCalls: { url: string; method: string; body: unknown }[] = [];
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      seenCalls.push({
        url: String(input),
        method: init?.method ?? "GET",
        body: init?.body ? JSON.parse(String(init.body)) : null,
      });
      return new Response(JSON.stringify({ id: "rec-1", name: "ds-1", ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }) as typeof fetch;

    await api.startRecorder({
      symbol: "BTCUSDT",
      feed_source: "binance_hft_l2",
      rotate_daily: true,
    });
    await api.fetchPublicDataset({
      provider: "binance",
      symbol: "BTCUSDT",
      interval: "1h",
      limit: 500,
      start_ts: "2025-01-01",
      end_ts: "2025-01-15",
      append_to_existing: true,
    });
    await api.updateDatasetMetadata("es-1m", {
      corporate_actions: [
        {
          symbol: "ES",
          ts_ns: 1_735_689_600_000_000_000,
          action_type: "futures_roll",
          price_offset: 12.5,
          next_contract: "ESM25",
        },
      ],
    });

    expect(seenCalls[0]?.url).toBe("/api/recorder/start");
    expect(seenCalls[1]?.url).toBe("/api/datasets/fetch");
    expect((seenCalls[1]?.body as { append_to_existing?: boolean }).append_to_existing).toBe(true);
    expect(seenCalls[2]?.url).toBe("/api/datasets/es-1m/metadata");
  });

  it("triggers onAuthRequired on 401 and exchanges pasted token via POST /api/auth/session", async () => {
    const { onAuthRequired } = await import("./api");
    const states: boolean[] = [];
    const off = onAuthRequired((reqd) => states.push(reqd));

    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/auth/session" && (!init?.method || init.method === "GET")) {
        return new Response(JSON.stringify({ error: "disabled" }), { status: 403 });
      }
      if (url === "/api/auth/session" && init?.method === "POST") {
        const hdrs = new Headers(init.headers);
        expect(hdrs.get("X-QuantLab-Token")).toBe("pasted-boot-token-xyz");
        expect(hdrs.get("X-Requested-With")).toBe("QuantLabWorkstation");
        return new Response(
          JSON.stringify({ authenticated: true, token: "pasted-boot-token-xyz" }),
          { status: 200, headers: { "Content-Type": "application/json" } }
        );
      }
      return new Response(JSON.stringify({ error: "unauthorized" }), { status: 401 });
    }) as typeof fetch;

    await expect(api.listProjects()).rejects.toThrow("unauthorized");
    expect(states).toContain(true);

    const verified = await api.exchangeSessionToken("pasted-boot-token-xyz");
    expect(verified).toBe("pasted-boot-token-xyz");
    expect(states[states.length - 1]).toBe(false);
    off();
  });

  it("formats v2.7 broker venues and calls credentials, alerts, and reconcile endpoints", async () => {
    expect(fmtExecutionVenue("binance_spot_testnet").label).toBe("BINANCE SPOT TESTNET");
    expect(fmtExecutionVenue("binance_futures_live").badgeClass).toBe("badge-bad");
    expect(fmtExecutionVenue("okx_demo").label).toBe("OKX DEMO");
    expect(fmtExecutionVenue("alpaca_paper").label).toBe("ALPACA PAPER");

    const meta = document.createElement("meta");
    meta.setAttribute("name", "quantlab-csrf-token");
    meta.setAttribute("content", "v27-tok");
    document.head.appendChild(meta);

    const urls: string[] = [];
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      urls.push(String(input));
      return new Response(JSON.stringify({ ok: true, results: [], profiles: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }) as typeof fetch;

    await api.listBrokerVenues();
    await api.listCredentials();
    await api.sendTestAlert();
    await api.reconcilePaperSession("sess-42");

    expect(urls).toEqual([
      "/api/brokers/venues",
      "/api/credentials",
      "/api/alerts/test",
      "/api/paper/sess-42/reconcile",
    ]);
  });

  it("calls v2.8 institutional portfolio, meta-portfolio, and optimizer endpoints", async () => {
    const meta = document.createElement("meta");
    meta.setAttribute("name", "quantlab-csrf-token");
    meta.setAttribute("content", "v28-tok");
    document.head.appendChild(meta);

    const calls: { url: string; method: string }[] = [];
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      calls.push({ url: String(input), method: init?.method ?? "GET" });
      return new Response(JSON.stringify({ ok: true, id: "mp-1" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }) as typeof fetch;

    await api.combinePortfolios({
      run_ids: ["r1", "r2"],
      mode: "hrp",
      custom_weights: [],
      initial_capital: 100000,
      min_weight: 0.1,
      max_weight: 0.7,
      rebalance_every_steps: 21,
      rebalance_cost_bps: 5,
    });
    await api.listMetaPortfolios();
    await api.deployMetaPortfolio("mp-1");
    await api.runOptimization({
      project_id: "p1",
      dataset: "ds",
      method: "bayesian_tpe",
      param_ranges: [{ name: "fast", min: 2, max: 10, step: 1, is_int: true }],
      max_trials: 12,
      objective: "sharpe_ratio",
      walk_forward_split: 0.7,
      walk_forward_mode: "rolling",
      walk_forward_windows: 4,
      base_parameters: {},
      execution: (await import("./api")).DEFAULT_EXECUTION,
    });

    expect(calls).toEqual([
      { url: "/api/portfolio/combine", method: "POST" },
      { url: "/api/portfolio/meta", method: "GET" },
      { url: "/api/portfolio/meta/mp-1/deploy", method: "POST" },
      { url: "/api/optimizations", method: "POST" },
    ]);
  });
});


