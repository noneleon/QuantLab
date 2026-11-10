import { describe, expect, it } from "vitest";

import { clampWidth, filterModules } from "./components/Shell";

describe("workstation shell (UI-001)", () => {
  it("finds available pages by title", () => {
    expect(filterModules("machine").map((h) => h.route)).toContain("/ml");
    expect(filterModules("   ")).toEqual([]);
  });

  it("keeps the sidebar a usable width", () => {
    expect(clampWidth(10)).toBe(170);
    expect(clampWidth(9999)).toBe(420);
    expect(clampWidth(300)).toBe(300);
  });
});
