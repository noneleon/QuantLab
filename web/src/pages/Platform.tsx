// Machine learning, AI assistant, operations and multi-strategy portfolios (UI-007, BT-009).
// Nothing on these pages can trade. AI proposals are shown for review and applied only in a terminal.
import { useContext, useMemo, useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";

import { apiSend, type LiveStatus, type BacktestSummary, type Dataset, type Extensions, type Strategy, type AiAnswer, type AiProposal, type AiStatus, type MlModel, type OpsStatus, type PortfolioResult } from "../api";
import { ProvenanceBadge } from "../components/Badges";
import { ErrorBox, Loading } from "../components/States";
import { TimeSeriesChart, type ChartSeries } from "../components/TimeSeriesChart";
import { num, pct } from "../format";
import { TokenContext, useApi, useEvents } from "../hooks";
import { AttachForm, TrainForm } from "./Research";

export function MlPage() {
  const [version, setVersion] = useState(0);
  const { data, error } = useApi<MlModel[]>("/api/ml/models", version);
  const datasets = useApi<Dataset[]>("/api/datasets");
  const strategies = useApi<Strategy[]>("/api/strategies");
  const extensions = useApi<Extensions>("/api/extensions");
  useEvents((topic) => { if (topic === "job" || topic === "*") setVersion((v) => v + 1); }); // a finished training
  if (error) return <ErrorBox error={error} />;
  if (!data) return <Loading />; // keep the page (and its forms) while a refresh is loading
  return (
    <section>
      <h1>Machine Learning</h1>
      <p className="muted">
        Scores are out-of-fold from purged, embargoed cross-validation, next to a baseline that knows only the training data.
        Model kinds, labels and feature sets are open: files in <code>{extensions.data?.folder ?? "QUANTLAB_HOME/plugins"}</code> appear
        in the lists below (start one with <code>quantlab plugin new</code>). Check drift with <code>quantlab ml drift</code>.
      </p>
      <div className="forms">
        <TrainForm key={datasets.data?.length ?? -1} datasets={(datasets.data ?? []).map((d) => d.name)} extensions={extensions.data} onQueued={() => undefined} />
        <AttachForm key={`${data.length}:${strategies.data?.length ?? 0}`} models={data} strategies={strategies.data ?? []} onDone={() => undefined} />
      </div>
      <h2>Models</h2>
      {data.length === 0 ? <p className="empty muted">No models yet.</p> : (
        <table>
          <thead><tr><th>Model</th><th>Kind</th><th>Data</th><th>Task</th><th className="num">Score</th><th className="num">Baseline</th><th className="num">AUC / rank IC</th><th className="num">Samples</th></tr></thead>
          <tbody>
            {data.map((m) => (
              <tr key={m.id}><td>{m.name}:{m.version}</td><td>{m.kind}</td><td>{m.dataset} <ProvenanceBadge provenance={m.data_provenance} /></td>
                {m.metrics.task === "regression" ? (
                  <><td>regression (RMSE)</td><td className="num">{num(m.metrics.rmse, 5)}</td><td className="num">{num(m.metrics.baseline_rmse, 5)}</td>
                    <td className="num">{num(m.metrics.rank_ic)}</td></>
                ) : (
                  <><td>classification (accuracy)</td><td className="num">{num(m.metrics.accuracy)}</td><td className="num">{num(m.metrics.baseline_accuracy)}</td>
                    <td className="num">{num(m.metrics.roc_auc)}</td></>
                )}
                <td className="num">{m.metrics.samples}</td></tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}

export function AssistantPage() {
  const token = useContext(TokenContext);
  const status = useApi<AiStatus>("/api/ai/status");
  const proposals = useApi<AiProposal[]>("/api/ai/proposals");
  const [question, setQuestion] = useState("");
  const [role, setRole] = useState("general");
  const [busy, setBusy] = useState(false);
  const [answer, setAnswer] = useState<AiAnswer | null>(null);
  const [failure, setFailure] = useState<Error | null>(null);
  if (status.error) return <ErrorBox error={status.error} />;
  if (status.loading || !status.data) return <Loading />;
  const configured = status.data.provider !== "none";
  async function submit() {
    setBusy(true); setFailure(null); setAnswer(null);
    try { setAnswer(await apiSend<AiAnswer>("POST", "/api/ai/ask", { question, role }, token)); }
    catch (e) { setFailure(e as Error); }
    finally { setBusy(false); }
  }
  return (
    <section>
      <h1>AI Assistant</h1>
      <p className="muted">Assistants can read project context and propose strategy changes. They cannot trade, change risk limits, read credentials or delete anything, and every tool call is audited.</p>
      {configured ? (
        <form className="card-form" onSubmit={(e) => { e.preventDefault(); void submit(); }}>
          <p className="muted">Provider: {status.data.provider} ({status.data.model ?? "default model"}). Project files it reads are sent to this provider{status.data.provider === "ollama" ? ", which runs on this computer" : ""}.</p>
          <label>Role <select aria-label="role" value={role} onChange={(e) => setRole(e.target.value)}>{status.data.roles.map((r) => <option key={r}>{r}</option>)}</select></label>
          <label>Question <textarea aria-label="question" rows={4} value={question} onChange={(e) => setQuestion(e.target.value)} /></label>
          <button type="submit" disabled={busy || !question.trim()}>{busy ? "Thinking…" : "Ask"}</button>
        </form>
      ) : <div className="notice">Not configured. Set <code>[ai] provider</code>, <code>api_key_ref</code> and <code>model</code> in <code>quantlab.toml</code>, and store the key with <code>quantlab secret set</code>.</div>}
      {failure ? <ErrorBox error={failure} /> : null}
      {answer ? (
        <>
          <h2>Answer</h2>
          <pre>{answer.text}</pre>
          {answer.stopped_early ? <div className="warning" role="alert">Stopped at the turn limit; the answer may be incomplete.</div> : null}
          {answer.tool_calls.length > 0 ? <p className="muted">Tools used: {answer.tool_calls.join(", ")}</p> : null}
        </>
      ) : null}
      <h2>Proposed changes</h2>
      {proposals.error ? <ErrorBox error={proposals.error} /> : null}
      {!proposals.data || proposals.data.length === 0 ? <p className="empty muted">No proposals.</p> : (
        <table>
          <thead><tr><th>Proposal</th><th>Status</th><th>File</th><th>Author</th></tr></thead>
          <tbody>{proposals.data.map((p) => <tr key={p.id}><td><Link to={`/assistant/${p.id}`}>{p.id}</Link></td><td>{p.status}</td><td>{p.strategy}/{p.path}</td><td>{p.author}</td></tr>)}</tbody>
        </table>
      )}
      <h2>Tools available to assistants</h2>
      <ul>{status.data.tools.map((t) => <li key={t.name}><code>{t.name}</code> <span className="muted">({t.capability})</span></li>)}</ul>
    </section>
  );
}

export function ProposalPage() {
  const { id = "" } = useParams();
  const { data, error, loading } = useApi<AiProposal>(`/api/ai/proposals/${encodeURIComponent(id)}`);
  if (error) return <ErrorBox error={error} />;
  if (loading || !data) return <Loading />;
  return (
    <section>
      <p><Link to="/assistant">← AI Assistant</Link></p>
      <h1>Proposal for {data.strategy}/{data.path}</h1>
      <dl className="facts"><dt>Status</dt><dd>{data.status}</dd><dt>Author</dt><dd>{data.author}</dd><dt>Syntax error</dt><dd>{data.checks.syntax_error ?? "none"}</dd></dl>
      {data.checks.warnings.length > 0 ? <div className="warning" role="alert"><ul>{data.checks.warnings.map((w) => <li key={w}>{w}</li>)}</ul></div> : null}
      <h2>Rationale (written by the AI)</h2>
      <pre>{data.rationale}</pre>
      <h2>Diff</h2>
      <pre>{data.diff}</pre>
      {data.status === "open" ? <div className="notice">Review it, then in a terminal run <code>quantlab ai proposals apply {data.id}</code> or <code>quantlab ai proposals reject {data.id} "reason"</code>. It cannot be applied from this page.</div> : null}
    </section>
  );
}

export function OperationsPage() {
  const { data, error, loading } = useApi<OpsStatus>("/api/ops/status");
  if (error) return <ErrorBox error={error} />;
  if (loading || !data) return <Loading />;
  const mb = (bytes: number) => (bytes / 1e6).toFixed(1);
  return (
    <section>
      <h1>Logs and Monitoring</h1>
      {data.resources.low_disk ? <div className="warning" role="alert">Less than 5% of the disk is free.</div> : null}
      <div className="cards">
        <div className="card"><span className="label">Free disk</span><span className="value">{(data.resources.free_bytes / 1e9).toFixed(0)} GB</span></div>
        <div className="card"><span className="label">Backups</span><span className="value">{data.backups.length}</span></div>
      </div>
      <h2>Storage</h2>
      <table className="narrow"><thead><tr><th>Folder</th><th className="num">MB</th></tr></thead>
        <tbody>{Object.entries(data.resources.sections).sort((a, b) => b[1] - a[1]).map(([k, v]) => <tr key={k}><td>{k}</td><td className="num">{mb(v)}</td></tr>)}</tbody></table>
      <h2>Backups</h2>
      <p className="muted">Create with <code>quantlab ops backup create</code>. Secrets stay in the OS keyring and are not included.</p>
      {data.backups.length === 0 ? <p className="empty muted">No backups yet.</p> : <ul>{data.backups.map((b) => <li key={b.name}>{b.name} <span className="muted">({mb(b.bytes)} MB)</span></li>)}</ul>}
    </section>
  );
}

export function LivePage() {
  const { data, error, loading } = useApi<LiveStatus>("/api/live/status");
  if (error) return <ErrorBox error={error} />;
  if (loading || !data) return <Loading />;
  return (
    <section>
      <h1>Live Trading</h1>
      {data.active ? <div className="error" role="alert"><strong>Live trading is active with real money</strong> until {data.expires_at}.</div> : <div className="notice">Inactive: {data.reason}.</div>}
      <dl className="facts"><dt>Account</dt><dd>{data.account ?? "not configured"}</dd></dl>
      <p className="muted">This page only shows the status. Activating, placing and cancelling single live orders happen in a terminal with <code>quantlab live</code>, each with a typed confirmation. The kill switch on the Risk page also cancels working live orders.</p>
    </section>
  );
}

export function SettingsPage() {
  const { data, error, loading } = useApi<Record<string, unknown>>("/api/settings");
  if (error) return <ErrorBox error={error} />;
  if (loading || !data) return <Loading />;
  return (
    <section>
      <h1>Settings</h1>
      <div className="notice">Read-only. Edit <code>quantlab.toml</code> and restart the server. Risk limits, the kill switch and credentials can only be changed in a terminal. Secrets are never shown.</div>
      {Object.entries(data).map(([section, value]) => <div key={section}><h2>{section}</h2><pre>{JSON.stringify(value, null, 2)}</pre></div>)}
    </section>
  );
}

const STAGES = ["research", "backtested", "validated", "paper", "live_candidate", "retired"];

export function ProjectsPage() {
  const strategies = useApi<Strategy[]>("/api/strategies");
  const runs = useApi<BacktestSummary[]>("/api/backtests?limit=1000");
  if (strategies.error) return <ErrorBox error={strategies.error} />;
  if (runs.error) return <ErrorBox error={runs.error} />;
  if (!strategies.data || !runs.data) return <Loading />;
  const latest = new Map<string, BacktestSummary>();
  const counts = new Map<string, number>();
  for (const r of runs.data) { // newest first
    if (!latest.has(r.strategy_id)) latest.set(r.strategy_id, r);
    counts.set(r.strategy_id, (counts.get(r.strategy_id) ?? 0) + 1);
  }
  return (
    <section>
      <h1>Project Management</h1>
      <div className="cards">{STAGES.map((stage) => <div className="card" key={stage}><span className="label">{stage}</span><span className="value">{strategies.data?.filter((s) => s.stage === stage).length}</span></div>)}</div>
      <p className="muted">Stage changes are made with <code>quantlab strategy promote</code> and need evidence from real data.</p>
      {strategies.data.length === 0 ? <p className="empty muted">No strategies yet.</p> : (
        <table>
          <thead><tr><th>Strategy</th><th>Stage</th><th className="num">Runs</th><th>Latest run</th><th>Data</th><th className="num">Return</th><th className="num">Sharpe</th></tr></thead>
          <tbody>{strategies.data.map((s) => { const r = latest.get(s.id); return (
            <tr key={s.id}><td><Link to={`/editor/${s.name}`}>{s.name}</Link></td><td>{s.stage}</td><td className="num">{counts.get(s.id) ?? 0}</td>
              <td>{r ? <Link to={`/backtests/${r.id}`}>{r.status}</Link> : "–"}</td><td>{r ? <ProvenanceBadge provenance={r.data_provenance} /> : "–"}</td>
              <td className="num">{r ? pct(r.total_return) : "–"}</td><td className="num">{r ? num(r.sharpe) : "–"}</td></tr>
          ); })}</tbody>
        </table>
      )}
    </section>
  );
}

const METHODS = ["equal", "inverse_vol", "min_variance", "risk_parity"];

/** BT-009: /portfolio-lab?runs=a,b,c */
export function PortfolioLabPage() {
  const [params] = useSearchParams();
  const runs = params.get("runs") ?? "";
  const [method, setMethod] = useState("equal");
  const [lookback, setLookback] = useState(false);
  const path = runs ? `/api/portfolio/combine?runs=${encodeURIComponent(runs)}&method=${method}${lookback ? "&lookback=63" : ""}` : null;
  const { data, error, loading } = useApi<PortfolioResult>(path);
  const series = useMemo<ChartSeries[]>(() => (data ? [{ label: "portfolio", color: "#2563eb", points: data.equity }] : []), [data]);
  if (!runs) return <section><h1>Portfolio lab</h1><p className="muted">Select two or more runs in <Link to="/backtests">Backtesting</Link>, then open this page with <code>?runs=id1,id2</code>.</p></section>;
  return (
    <section>
      <p><Link to="/backtests">← Backtesting</Link></p>
      <h1>Portfolio lab</h1>
      <form className="card-form">
        <label>Allocation <select aria-label="allocation" value={method} onChange={(e) => setMethod(e.target.value)}>{METHODS.map((m) => <option key={m}>{m}</option>)}</select></label>
        <label><input type="checkbox" aria-label="point in time" checked={lookback} onChange={(e) => setLookback(e.target.checked)} /> Estimate weights point in time (63-day lookback)</label>
      </form>
      {error ? <ErrorBox error={error} /> : null}
      {loading || !data ? (error ? null : <Loading />) : (
        <>
          {data.warnings.length > 0 ? <div className="warning" role="alert"><ul>{data.warnings.map((w) => <li key={w}>{w}</li>)}</ul></div> : null}
          <TimeSeriesChart series={series} label="combined portfolio equity" />
          <div className="cards">
            <div className="card"><span className="label">Return</span><span className="value">{pct(data.metrics.total_return)}</span></div>
            <div className="card"><span className="label">Sharpe</span><span className="value">{num(data.metrics.sharpe)}</span></div>
            <div className="card"><span className="label">Max drawdown</span><span className="value">{pct(data.metrics.max_drawdown)}</span></div>
            <div className="card"><span className="label">{(data.risk.level * 100).toFixed(0)}% 1-day VaR</span><span className="value">{pct(data.risk.historical_var)}</span></div>
          </div>
          <h2>Allocation ({data.weights_basis})</h2>
          <table><thead><tr><th>Run</th><th className="num">Average weight</th><th className="num">Risk share</th></tr></thead>
            <tbody>{data.runs.map((r, i) => <tr key={r.id}><td><Link to={`/backtests/${r.id}`}>{r.label}</Link></td><td className="num">{pct(data.weights[i] ?? null)}</td><td className="num">{pct(data.risk_contribution[i] ?? null)}</td></tr>)}</tbody></table>
          <h2>Worst 5-day periods</h2>
          <ul>{data.worst_periods.map((w) => <li key={w.start}>{w.start} → {w.end}: {pct(w.return)}</li>)}</ul>
          <h2>Limitations</h2>
          <ul>{data.limitations.map((l) => <li key={l}>{l}</li>)}</ul>
        </>
      )}
    </section>
  );
}
