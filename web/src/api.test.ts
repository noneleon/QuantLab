import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  api,
  fmtAdapterStatus,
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

  it("formats signed percentages and USD", () => {
    expect(fmtPct(12.345)).toBe("+12.35%");
    expect(fmtPct(-4.2)).toBe("-4.20%");
    expect(fmtUsd(105420.5)).toContain("105,420.50");
  });

  it("formats provenance and adapter status into human-readable English labels", () => {
    expect(fmtProvenance("real_historical")).toBe("Real Historical");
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

describe("API security headers, CSRF meta token & CSV export", () => {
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

  it("parses dynamic Content-Disposition filename in downloadDatasetCsv", async () => {
    const meta = document.createElement("meta");
    meta.setAttribute("name", "quantlab-csrf-token");
    meta.setAttribute("content", "csv-export-tok");
    document.head.appendChild(meta);

    const clickSpy = vi
      .spyOn(HTMLAnchorElement.prototype, "click")
      .mockImplementation(() => {});

    const fetchMock = vi.fn(async () => {
      return new Response("timestamp,symbol,open,high,low,close,volume\n", {
        status: 200,
        headers: {
          "Content-Type": "text/csv; charset=utf-8",
          "Content-Disposition": 'attachment; filename="synth-spy-5m.csv"',
        },
      });
    });
    globalThis.fetch = fetchMock as typeof fetch;

    const filename = await api.downloadDatasetCsv("synth-spy-5m");
    expect(filename).toBe("synth-spy-5m.csv");
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(clickSpy).toHaveBeenCalledTimes(1);
  });
});
