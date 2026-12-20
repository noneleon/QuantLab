import { describe, expect, it } from "vitest";

import {
  fmtAdapterStatus,
  fmtExecutionVenue,
  fmtLatencyUs,
  fmtPct,
  fmtProvenance,
  fmtUsd,
  parseDiagnosticLine,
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
