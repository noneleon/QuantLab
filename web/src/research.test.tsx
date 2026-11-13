import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it } from "vitest";

import type { Extensions, Job, MlModel, Strategy } from "./api";
import { BacktestForm, defaultsText, JobsTable, resultLink } from "./pages/Jobs";
import { AttachForm, EngineNotice, FetchForm, ImportForm, namesOf, NewDatasetForm, parseValues, TrainForm } from "./pages/Research";
import { RegisterFolder } from "./pages/Strategies";

const html = (node: React.ReactNode) => renderToStaticMarkup(<MemoryRouter>{node}</MemoryRouter>);

const job = (over: Partial<Job>): Job => ({
  id: "j1", kind: "backtest", title: "t", params: {}, state: "succeeded", created_at: "2026-11-13T10:00:00Z",
  started_at: null, finished_at: null, result_id: "R1", error: null, cancel_requested: false, ...over,
});

const extensions: Extensions = {
  folder: "C:/home/plugins",
  extensions: [
    { kind: "model kind", name: "torch_lstm", origin: "built-in", tasks: ["classification", "regression"], needs: "dl" },
    { kind: "model kind", name: "my-cnn", origin: "quantlab_plugins.my_cnn" },
    { kind: "label", name: "forward_return", origin: "built-in", task: "regression" },
    { kind: "feature set", name: "my-factors", origin: "quantlab_plugins.my_factors" },
    { kind: "data provider", name: "tiingo", origin: "built-in" },
  ],
  plugins: [{ origin: "C:/home/plugins/broken.py", module: "quantlab_plugins.broken", error: "ZeroDivisionError: division by zero" }],
};

const strategy = (name: string, over: Partial<Strategy> = {}): Strategy => ({
  id: name, name, path: `/s/${name}`, entry_file: "main.py", language: "python", description: "", archived: false,
  stage: "research", ...over,
});

const model = (name: string): MlModel => ({
  id: `${name}-id`, name, version: 2, kind: "torch_lstm", dataset: "spy", dataset_version: "v", data_provenance: "synthetic",
  created_at: "2026-11-13T10:00:00Z", metrics: { samples: 10, scope: "out-of-fold" },
});

describe("running from the console (DEC-0044)", () => {
  it("says when the engine cannot run and what to change, and stays quiet when it can", () => {
    const down = html(<EngineNotice status={{ ready: false, launcher: "docker", build: null, detail: "engine.lean.image is not set", hint: 'set launcher = "native"' }} />);
    expect(down).toContain('role="alert"');
    expect(down).toContain("engine.lean.image is not set");
    expect(down).toContain("launcher = &quot;native&quot;");
    const up = html(<EngineNotice status={{ ready: true, launcher: "native", build: "lean-native 1", detail: "", hint: "" }} />);
    expect(up).toContain("Engine ready: lean-native 1 (native)");
    expect(up).not.toContain("alert");
    expect(html(<EngineNotice status={null} />)).toBe("");
  });

  it("opens the backtest form on the chosen strategy with its declared parameters and the datasets", () => {
    expect(defaultsText({ fast: "10", slow: "30" })).toBe("fast=10, slow=30");
    expect(defaultsText(undefined)).toBe("");
    const out = html(
      <BacktestForm strategies={["sma", "my-ml"]} onQueued={() => {}} initial="my-ml" datasets={["spy-daily"]}
        defaults={{ sma: { fast: "10" }, "my-ml": { model: "model", symbol: "SPY" } }} />,
    );
    expect(out).toContain('<option selected="">my-ml</option>');
    expect(out).toContain('value="model=model, symbol=SPY"');
    expect(out).toContain("<option>spy-daily</option>");
    expect(out).toContain("LEAN sample data (labelled sample)");
    const unknown = html(<BacktestForm strategies={["sma"]} onQueued={() => {}} initial="gone" defaults={{ sma: { fast: "10" } }} />);
    expect(unknown).toContain('value="fast=10"');
  });

  it("links every kind of finished job to its result", () => {
    expect(resultLink(job({ kind: "backtest" }))).toBe("/backtests/R1");
    expect(resultLink(job({ kind: "optimization" }))).toBe("/optimizations/R1");
    expect(resultLink(job({ kind: "data", result_id: "spy daily" }))).toBe("/data/spy%20daily");
    expect(resultLink(job({ kind: "ml" }))).toBe("/ml");
    const out = html(<JobsTable jobs={[job({ kind: "ml", title: "train m" }), job({ id: "j2", kind: "data", result_id: "spy" })]} onCancel={() => {}} />);
    expect(out).toMatch(/href="\/ml"[^>]*>model registered/);
    expect(out).toMatch(/href="\/data\/spy"[^>]*>spy/);
  });

  it("parses model parameters as JSON values, keeping lists whole", () => {
    expect(parseValues("epochs=30, hidden=[64, 32], lr=0.001\ndevice=cpu, early=true")).toEqual({
      epochs: 30, hidden: [64, 32], lr: 0.001, device: "cpu", early: true,
    });
    expect(parseValues("")).toEqual({});
    expect(() => parseValues("epochs")).toThrow(/name=value/);
  });

  it("offers the owner's own model kinds, labels and feature sets, and reports plugins that failed", () => {
    expect(namesOf(extensions, "model kind")).toEqual(["torch_lstm", "my-cnn"]);
    expect(namesOf(null, "label")).toEqual([]);
    const out = html(<TrainForm datasets={["spy"]} extensions={extensions} onQueued={() => {}} />);
    expect(out).toContain("<option>my-cnn</option>");
    expect(out).toContain("<option>my-factors</option>");
    expect(out).toContain("<option>forward_return</option>");
    expect(out).toContain("Plugin not loaded: C:/home/plugins/broken.py — ZeroDivisionError");
    expect(out).toContain("Train model");
    const bare = html(<TrainForm datasets={[]} extensions={null} onQueued={() => {}} />);
    expect(bare).toContain("<option selected=\"\">gradient_boosting</option>");
    expect(bare).toMatch(/<button type="submit" disabled="">Train model/);
  });

  it("attaches a model only to an active strategy", () => {
    const out = html(<AttachForm models={[model("spy-lstm")]} strategies={[strategy("my-ml"), strategy("old", { archived: true })]} onDone={() => {}} />);
    expect(out).toContain("<option selected=\"\">spy-lstm:2</option>");
    expect(out).toContain("my-ml");
    expect(out).not.toContain(">old<");
    expect(html(<AttachForm models={[]} strategies={[strategy("my-ml")]} onDone={() => {}} />)).toBe("");
    expect(html(<AttachForm models={[model("m")]} strategies={[strategy("old", { archived: true })]} onDone={() => {}} />)).toBe("");
  });

  it("a new dataset has no default for what the data is", () => {
    const out = html(<NewDatasetForm onDone={() => {}} />);
    expect(out).toContain('<option value="" disabled="" selected="">choose…</option>');
    for (const p of ["real historical", "live recorded", "synthetic", "sample"]) expect(out).toContain(`>${p}</option>`);
  });

  it("import, download and register forms are research set-up only", () => {
    const out = html(
      <>
        <ImportForm dataset="spy" onDone={() => {}} />
        <FetchForm dataset="spy" providers={["tiingo", "my-vendor"]} onQueued={() => {}} />
        <RegisterFolder />
      </>,
    );
    expect(out).toContain('type="file"');
    expect(out).toMatch(/<button type="submit" disabled="">Validate and import/);
    expect(out).toContain("<option>my-vendor</option>");
    expect(out).toContain("configured default");
    expect(out).toContain("Register an existing strategy folder");
    expect(out).not.toMatch(/deploy|order|kill|live/i);
  });
});
