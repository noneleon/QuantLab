// Research set-up from the console (DEC-0044): engine state, datasets (create, import, fetch), model training and
// attaching a model to a strategy. Everything here is research: nothing on these forms can trade or deploy.
import { useContext, useState } from "react";
import { Link } from "react-router-dom";

import { apiSend, type Dataset, type EngineStatus, type Extensions, type Job, type MlModel, type Strategy } from "../api";
import { TokenContext, useApi } from "../hooks";

/** "a=1, b=[8,4]" or one per line → object; values are JSON where they parse (numbers, true, lists), else text. */
export function parseValues(text: string): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  // Commas inside [...] belong to the value, so split on commas outside brackets only.
  for (const raw of text.split(/\n|,(?![^[]*\])/)) {
    const item = raw.trim();
    if (!item) continue;
    const at = item.indexOf("=");
    if (at <= 0) throw new Error(`expected name=value, got "${item}"`);
    const value = item.slice(at + 1).trim();
    try {
      out[item.slice(0, at).trim()] = JSON.parse(value);
    } catch {
      out[item.slice(0, at).trim()] = value;
    }
  }
  return out;
}

function useAction<T>(onDone: (result: T) => void) {
  const token = useContext(TokenContext);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  async function run(path: string, body: () => unknown) {
    setBusy(true);
    setError(null);
    try {
      onDone(await apiSend<T>("POST", path, body(), token));
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }
  return { busy, error, run };
}

/** Says plainly when a backtest cannot run and what to change; shows nothing to do when the engine is ready. */
export function EngineNotice({ status }: { status: EngineStatus | null }) {
  if (status === null) return null;
  if (status.ready) return <p className="muted">Engine ready: {status.build} ({status.launcher}).</p>;
  return (
    <div className="error" role="alert">
      <strong>The backtest engine is not ready, so runs started here will fail.</strong>
      <div>{status.detail}</div>
      {status.hint ? <div>{status.hint}</div> : null}
    </div>
  );
}

export function EngineStatusLine() {
  const { data } = useApi<EngineStatus>("/api/engine");
  return <EngineNotice status={data} />;
}

const PROVENANCES = ["real_historical", "live_recorded", "synthetic", "sample"] as const;

export function NewDatasetForm({ onDone }: { onDone: (d: Dataset) => void }) {
  const [form, setForm] = useState({
    name: "", provenance: "", source: "", asset_class: "equity", market: "usa", resolution: "daily", price_adjustment: "raw",
  });
  const { busy, error, run } = useAction<Dataset>(onDone);
  const set = (key: keyof typeof form) => (e: { target: { value: string } }) => setForm({ ...form, [key]: e.target.value });
  return (
    <form className="card-form" onSubmit={(e) => { e.preventDefault(); void run("/api/datasets", () => form); }}>
      <h2>New dataset</h2>
      <label>Name <input aria-label="dataset name" value={form.name} onChange={set("name")} placeholder="e.g. spy-daily" required /></label>
      <label>What the data is (shown on every result)
        <select aria-label="provenance" value={form.provenance} onChange={set("provenance")} required>
          <option value="" disabled>choose…</option>
          {PROVENANCES.map((p) => <option key={p} value={p}>{p.replace("_", " ")}</option>)}
        </select></label>
      <label>Source <input aria-label="source" value={form.source} onChange={set("source")} placeholder="where it came from, e.g. my broker export" required /></label>
      <div className="row">
        <label>Asset class <select aria-label="asset class" value={form.asset_class} onChange={set("asset_class")}>
          {["equity", "index", "forex", "crypto"].map((v) => <option key={v}>{v}</option>)}</select></label>
        <label>Market <input aria-label="market" value={form.market} onChange={set("market")} /></label>
        <label>Resolution <select aria-label="resolution" value={form.resolution} onChange={set("resolution")}>
          {["daily", "hour", "minute", "second"].map((v) => <option key={v}>{v}</option>)}</select></label>
        <label>Prices <select aria-label="price adjustment" value={form.price_adjustment} onChange={set("price_adjustment")}>
          {["raw", "split_adjusted", "split_dividend_adjusted"].map((v) => <option key={v}>{v}</option>)}</select></label>
      </div>
      <button type="submit" disabled={busy}>{busy ? "Creating…" : "Create dataset"}</button>
      {error ? <div className="error" role="alert">{error}</div> : null}
    </form>
  );
}

interface ImportResult { dataset: string; created: boolean; version: string | null; rows: number; warnings: string[]; notes: string[] }

export function ImportForm({ dataset, onDone }: { dataset: string; onDone: () => void }) {
  const [file, setFile] = useState<File | null>(null);
  const [symbol, setSymbol] = useState("");
  const [timezone, setTimezone] = useState("UTC");
  const [barStart, setBarStart] = useState(false);
  const [replace, setReplace] = useState(false);
  const [result, setResult] = useState<ImportResult | null>(null);
  const { busy, error, run } = useAction<ImportResult>((r) => { setResult(r); onDone(); });
  async function submit() {
    if (!file) return;
    const content = await file.text();
    setResult(null);
    await run(`/api/datasets/${encodeURIComponent(dataset)}/import`, () => ({
      filename: file.name, content, symbol: symbol.trim() || null, timezone: timezone.trim() || "UTC", bar_start: barStart,
      on_conflict: replace ? "replace" : "reject",
    }));
  }
  return (
    <form className="card-form" onSubmit={(e) => { e.preventDefault(); void submit(); }}>
      <h2>Import a CSV file</h2>
      <p className="muted">Columns: date or timestamp, open, high, low, close, optional volume and symbol. The file is validated
        first; a file with errors is refused as a whole.</p>
      <label>File <input aria-label="csv file" type="file" accept=".csv,text/csv" onChange={(e) => setFile(e.target.files?.[0] ?? null)} /></label>
      <div className="row">
        <label>Symbol (if the file has no symbol column) <input aria-label="symbol" value={symbol} onChange={(e) => setSymbol(e.target.value)} placeholder="SPY" /></label>
        <label>Timezone of times without one <input aria-label="timezone" value={timezone} onChange={(e) => setTimezone(e.target.value)} /></label>
      </div>
      <label className="inline"><input type="checkbox" aria-label="bar start" checked={barStart} onChange={(e) => setBarStart(e.target.checked)} /> Times are the start of each bar</label>
      <label className="inline"><input type="checkbox" aria-label="replace" checked={replace} onChange={(e) => setReplace(e.target.checked)} /> Replace stored values that differ</label>
      <button type="submit" disabled={busy || !file}>{busy ? "Importing…" : "Validate and import"}</button>
      {error ? <div className="error" role="alert">{error}</div> : null}
      {result ? (
        <p className="notice" role="status">
          {result.created ? `New version ${result.version} with ${result.rows} rows.` : "Nothing new: the file matches the latest version."}
          {[...result.warnings, ...result.notes].map((n) => <span key={n}> · {n}</span>)}
        </p>
      ) : null}
    </form>
  );
}

export function FetchForm({ dataset, providers, onQueued }: { dataset: string; providers: string[]; onQueued: (job: Job) => void }) {
  const [symbols, setSymbols] = useState("");
  const [provider, setProvider] = useState("");
  const [start, setStart] = useState("");
  const [end, setEnd] = useState("");
  const [queued, setQueued] = useState<Job | null>(null);
  const { busy, error, run } = useAction<Job>((job) => { setQueued(job); onQueued(job); });
  return (
    <form className="card-form" onSubmit={(e) => {
      e.preventDefault();
      void run("/api/jobs/data-fetch", () => ({
        dataset, symbols: symbols.split(/[\s,]+/).map((s) => s.trim().toUpperCase()).filter(Boolean),
        provider: provider || null, start: start || null, end: end || null,
      }));
    }}>
      <h2>Download from a data provider</h2>
      <label>Symbols <input aria-label="symbols" value={symbols} onChange={(e) => setSymbols(e.target.value)} placeholder="SPY, QQQ" required /></label>
      <div className="row">
        <label>Provider <select aria-label="provider" value={provider} onChange={(e) => setProvider(e.target.value)}>
          <option value="">configured default</option>
          {providers.map((p) => <option key={p}>{p}</option>)}</select></label>
        <label>From <input aria-label="start" type="date" value={start} onChange={(e) => setStart(e.target.value)} /></label>
        <label>To <input aria-label="end" type="date" value={end} onChange={(e) => setEnd(e.target.value)} /></label>
      </div>
      <button type="submit" disabled={busy}>{busy ? "Starting…" : "Start download"}</button>
      {error ? <div className="error" role="alert">{error}</div> : null}
      {queued ? <p className="notice" role="status">Started. Follow it under <Link to="/jobs">Run &amp; Jobs</Link>; reload this page when it has finished.</p> : null}
    </form>
  );
}

export function namesOf(ext: Extensions | null, kind: string): string[] {
  return (ext?.extensions ?? []).filter((e) => e.kind === kind).map((e) => e.name);
}

export function TrainForm({ datasets, extensions, onQueued }: { datasets: string[]; extensions: Extensions | null; onQueued: (job: Job) => void }) {
  const [form, setForm] = useState({
    name: "", dataset: datasets[0] ?? "", kind: "gradient_boosting", label: "forward_sign", feature_set: "default",
    horizon: "5", lookback: "1", params: "", label_params: "",
  });
  const [queued, setQueued] = useState<Job | null>(null);
  const { busy, error, run } = useAction<Job>((job) => { setQueued(job); onQueued(job); });
  const set = (key: keyof typeof form) => (e: { target: { value: string } }) => setForm({ ...form, [key]: e.target.value });
  const kinds = namesOf(extensions, "model kind");
  const chosen = extensions?.extensions.find((e) => e.kind === "model kind" && e.name === form.kind);
  const failed = (extensions?.plugins ?? []).filter((p) => p.error);
  return (
    <form className="card-form" onSubmit={(e) => {
      e.preventDefault();
      void run("/api/jobs/ml-train", () => ({
        name: form.name.trim(), dataset: form.dataset, kind: form.kind, label: form.label, feature_set: form.feature_set,
        horizon: Number(form.horizon), lookback: Number(form.lookback), params: parseValues(form.params),
        label_params: parseValues(form.label_params),
      }));
    }}>
      <h2>Train a model</h2>
      <div className="row">
        <label>Model name <input aria-label="model name" value={form.name} onChange={set("name")} placeholder="e.g. spy-lstm" required /></label>
        <label>Dataset <select aria-label="training dataset" value={form.dataset} onChange={set("dataset")} required>
          {datasets.map((d) => <option key={d}>{d}</option>)}</select></label>
      </div>
      <div className="row">
        <label>Model kind <select aria-label="model kind" value={form.kind} onChange={set("kind")}>
          {(kinds.length ? kinds : [form.kind]).map((k) => <option key={k}>{k}</option>)}</select></label>
        <label>Label <select aria-label="label" value={form.label} onChange={set("label")}>
          {(namesOf(extensions, "label").length ? namesOf(extensions, "label") : [form.label]).map((k) => <option key={k}>{k}</option>)}</select></label>
        <label>Feature set <select aria-label="feature set" value={form.feature_set} onChange={set("feature_set")}>
          {(namesOf(extensions, "feature set").length ? namesOf(extensions, "feature set") : [form.feature_set]).map((k) => <option key={k}>{k}</option>)}</select></label>
      </div>
      <div className="row">
        <label>Label horizon (bars) <input aria-label="horizon" type="number" min={1} value={form.horizon} onChange={set("horizon")} /></label>
        <label>Bars per sample (above 1 for LSTM, transformer) <input aria-label="lookback" type="number" min={1} value={form.lookback} onChange={set("lookback")} /></label>
      </div>
      <label>Model parameters <input aria-label="model parameters" value={form.params} onChange={set("params")} placeholder="e.g. epochs=30, hidden=64, lr=0.001" /></label>
      <label>Label parameters <input aria-label="label parameters" value={form.label_params} onChange={set("label_params")} placeholder="e.g. threshold=0.01" /></label>
      {chosen?.needs === "dl" ? <p className="muted">This kind needs PyTorch (<code>uv sync --extra ml --extra dl</code>).</p> : null}
      <button type="submit" disabled={busy || !form.dataset}>{busy ? "Starting…" : "Train model"}</button>
      {error ? <div className="error" role="alert">{error}</div> : null}
      {queued ? <p className="notice" role="status">Training started. Follow it under <Link to="/jobs">Run &amp; Jobs</Link>; the model appears here when it has finished.</p> : null}
      {failed.map((p) => <div key={p.origin} className="error">Plugin not loaded: {p.origin} — {p.error}</div>)}
    </form>
  );
}

export function AttachForm({ models, strategies, onDone }: { models: MlModel[]; strategies: Strategy[]; onDone: () => void }) {
  const active = strategies.filter((s) => !s.archived);
  const [model, setModel] = useState(models[0] ? `${models[0].name}:${models[0].version}` : "");
  const [strategy, setStrategy] = useState(active[0]?.name ?? "");
  const [done, setDone] = useState<{ strategy: string; model: string; path: string } | null>(null);
  const { busy, error, run } = useAction<{ strategy: string; model: string; path: string }>((r) => { setDone(r); onDone(); });
  if (models.length === 0 || active.length === 0) return null;
  return (
    <form className="card-form" onSubmit={(e) => {
      e.preventDefault();
      void run(`/api/strategies/${encodeURIComponent(strategy)}/models`, () => ({ model }));
    }}>
      <h2>Put a model into a strategy</h2>
      <p className="muted">Copies the model, with the feature code it was trained on, into the strategy folder. The strategy then
        loads it with <code>load_ml_model</code> (the <code>ml_signal</code> template does). This changes the strategy&apos;s version.</p>
      <div className="row">
        <label>Model <select aria-label="model to attach" value={model} onChange={(e) => setModel(e.target.value)}>
          {models.map((m) => <option key={m.id}>{m.name}:{m.version}</option>)}</select></label>
        <label>Strategy <select aria-label="strategy to attach to" value={strategy} onChange={(e) => setStrategy(e.target.value)}>
          {active.map((s) => <option key={s.id}>{s.name}</option>)}</select></label>
      </div>
      <button type="submit" disabled={busy}>{busy ? "Copying…" : "Attach model"}</button>
      {error ? <div className="error" role="alert">{error}</div> : null}
      {done ? <p className="notice" role="status">Copied to <code>{done.path}</code>. <Link to={`/jobs?strategy=${encodeURIComponent(done.strategy)}`}>Run a backtest of {done.strategy}</Link> with parameter <code>model={done.model.split(":")[0]}</code>.</p> : null}
    </form>
  );
}
