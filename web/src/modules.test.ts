import { describe, expect, it } from "vitest";

import { MODULES } from "./modules";

const ROUTED = new Set(["/", "/jobs", "/data", "/backtests", "/strategies", "/editor", "/optimizations", "/portfolio", "/orders", "/risk", "/deployments", "/ml", "/assistant", "/monitoring", "/settings", "/projects", "/analytics", "/live"]);

describe("workstation modules (UI-008)", () => {
  it("lists the 18 modules from the master prompt and the run page, each once", () => {
    expect(MODULES).toHaveLength(19);
    expect(new Set(MODULES.map((m) => m.id)).size).toBe(19);
  });

  it("running a backtest is in the navigation, right after the dashboard", () => {
    // It was reachable only by typing /jobs: the owner could not find how to run a strategy.
    expect(MODULES[1]).toMatchObject({ id: "run", route: "/jobs", status: "available" });
  });

  it("marks a module available only if it has a real page", () => {
    for (const m of MODULES) {
      if (m.status === "available") expect(ROUTED.has(m.route), m.id).toBe(true);
      else expect(m.route, m.id).toBe(`/modules/${m.id}`);
    }
  });

  it("every non-available module names its phase and features", () => {
    for (const m of MODULES.filter((x) => x.status !== "available")) {
      expect(m.phase, m.id).toMatch(/^\d+$/);
      expect(m.features.length, m.id).toBeGreaterThan(0);
    }
  });

  it("the live module is a status page: its summary says orders happen in a terminal", () => {
    expect(MODULES.find((m) => m.id === "live")?.summary).toContain("terminal");
  });
});
