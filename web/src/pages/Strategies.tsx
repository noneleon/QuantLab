import { useContext, useState } from "react";
import { Link, useNavigate } from "react-router-dom";

import { apiSend, type Strategy, type StrategyTemplate } from "../api";
import { Empty, ErrorBox, Loading } from "../components/States";
import { TokenContext, useApi } from "../hooks";

export function NewFromTemplate({ templates }: { templates: StrategyTemplate[] }) {
  const token = useContext(TokenContext);
  const navigate = useNavigate();
  const [name, setName] = useState("");
  const [template, setTemplate] = useState(templates[0]?.name ?? "");
  const [error, setError] = useState<Error | null>(null);
  if (templates.length === 0) return null;
  async function create() {
    setError(null);
    try {
      const s = await apiSend<Strategy>("POST", "/api/strategies", { name: name.trim(), template }, token);
      navigate(`/editor/${encodeURIComponent(s.name)}`);
    } catch (e) {
      setError(e as Error);
    }
  }
  return (
    <>
      <h2>New strategy from a template</h2>
      <form className="inline-form" onSubmit={(e) => { e.preventDefault(); void create(); }}>
        <label>Template
          <select value={template} onChange={(e) => setTemplate(e.target.value)}>
            {templates.map((t) => <option key={t.name} value={t.name}>{t.name}</option>)}
          </select>
        </label>
        <label>Name <input value={name} onChange={(e) => setName(e.target.value)} placeholder="e.g. my-momentum" pattern="[a-z0-9][a-z0-9_\-]*" required /></label>
        <button type="submit">Create</button>
      </form>
      <p className="muted">{templates.find((t) => t.name === template)?.description}</p>
      {error ? <ErrorBox error={error} /> : null}
    </>
  );
}

/** Register a folder that already exists on this computer; the files stay where they are. */
export function RegisterFolder() {
  const token = useContext(TokenContext);
  const navigate = useNavigate();
  const [name, setName] = useState("");
  const [path, setPath] = useState("");
  const [error, setError] = useState<Error | null>(null);
  async function register() {
    setError(null);
    try {
      const s = await apiSend<Strategy>("POST", "/api/strategies/register", { name: name.trim(), path: path.trim() }, token);
      navigate(`/editor/${encodeURIComponent(s.name)}`);
    } catch (e) {
      setError(e as Error);
    }
  }
  return (
    <>
      <h2>Register an existing strategy folder</h2>
      <form className="inline-form" onSubmit={(e) => { e.preventDefault(); void register(); }}>
        <label>Name <input aria-label="strategy name" value={name} onChange={(e) => setName(e.target.value)} placeholder="e.g. my-strategy" required /></label>
        <label>Folder on this computer <input aria-label="strategy folder" value={path} onChange={(e) => setPath(e.target.value)} placeholder="D:/strategies/my-strategy" size={48} required /></label>
        <button type="submit">Register</button>
      </form>
      <p className="muted">The folder needs an entry file (<code>main.py</code>, or the one named in <code>strategy.toml</code>).</p>
      {error ? <ErrorBox error={error} /> : null}
    </>
  );
}

export function StrategyList() {
  const { data, error, loading } = useApi<Strategy[]>("/api/strategies?include_archived=true");
  const templates = useApi<StrategyTemplate[]>("/api/strategy-templates");
  if (error) return <ErrorBox error={error} />;
  if (loading || !data) return <Loading />;
  return (
    <section>
      <h1>Strategy Library</h1>
      <p className="muted">Create a strategy from a template or register a folder below, edit it in the <Link to="/editor">Algorithm Editor</Link>, and press Run to backtest it.
        Lifecycle stages change only through gated CLI commands (<code>quantlab strategy status|promote|demote|retire</code>).</p>
      {data.length === 0 ? <Empty>No strategies registered.</Empty> : (
        <table>
          <thead><tr><th>Name</th><th>Language</th><th>Entry</th><th>Path</th><th>Description</th><th>Stage</th><th>State</th><th>Backtest</th></tr></thead>
          <tbody>
            {data.map((s) => (
              <tr key={s.id}>
                <td>{s.archived ? s.name : <Link to={`/editor/${encodeURIComponent(s.name)}`}>{s.name}</Link>}</td>
                <td>{s.language}</td><td>{s.entry_file}</td><td><code>{s.path}</code></td>
                <td>{s.description}</td><td><span className="stage">{s.stage.replace("_", " ")}</span></td>
                <td>{s.archived ? "archived (read-only)" : "active"}</td>
                <td>{s.archived ? null : <Link className="run-link" to={`/jobs?strategy=${encodeURIComponent(s.name)}`}>Run</Link>}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {templates.data ? <NewFromTemplate templates={templates.data} /> : null}
      <RegisterFolder />
    </section>
  );
}
