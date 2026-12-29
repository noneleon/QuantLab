import { useEffect, useState } from "react";

import { api, type ObjectStoreItem } from "../api";
import { IconTrash } from "../components/Icons";
import { useToast } from "../components/Toast";

export function ObjectStorePage() {
  const { notify } = useToast();
  const [items, setItems] = useState<ObjectStoreItem[]>([]);
  const [key, setKey] = useState("");
  const [val, setVal] = useState("");
  const [err, setErr] = useState("");

  const load = async () => {
    setItems(await api.listObjectStore());
  };

  useEffect(() => {
    load().catch((e: Error) => setErr(e.message));
  }, []);

  const handleSave = async () => {
    if (!key.trim()) return;
    setErr("");
    try {
      await api.putObjectStore(key.trim(), val);
      setKey("");
      setVal("");
      await load();
      notify("Saved key-value pair to Object Store", "ok");
    } catch (e) {
      setErr((e as Error).message);
      notify((e as Error).message, "err");
    }
  };

  const handleDelete = async (k: string) => {
    try {
      await api.deleteObjectStore(k);
      await load();
      notify(`Deleted Object Store key "${k}"`, "info");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Persistent Object Store</h1>
          <div className="muted">
            QuantConnect-compatible persistent key-value store accessible via{" "}
            <code className="mono">ctx.store_get / ctx.store_set</code> in Rhai and{" "}
            <code className="mono">self.object_store.read / save</code> in Python across backtests and live paper sessions
          </div>
        </div>
      </div>

      {err && <div className="card" style={{ color: "var(--bad)", marginBottom: 10 }}>{err}</div>}

      <div className="grid-2">
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <div className="card-title">Create / Update Key</div>
          <div className="form-row">
            <label>Key</label>
            <input
              value={key}
              onChange={(e) => setKey(e.target.value)}
              placeholder="e.g., alpha/regime_threshold"
              className="mono"
            />
          </div>
          <div className="form-row">
            <label>Value (String / JSON Payload)</label>
            <textarea
              rows={8}
              value={val}
              onChange={(e) => setVal(e.target.value)}
              placeholder='{"vol_regime": "high", "beta": 0.85}'
              className="mono"
            />
          </div>
          <button className="btn-primary" onClick={() => void handleSave()}>
            Save to Object Store
          </button>
        </div>

        <div className="card" style={{ padding: 0, overflow: "auto", maxHeight: 460 }}>
          <table className="data-table">
            <thead>
              <tr>
                <th>Key</th>
                <th>Value Preview</th>
                <th>Updated At</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              {items.length === 0 ? (
                <tr>
                  <td colSpan={4} className="muted" style={{ textAlign: "center", padding: 28 }}>
                    Object Store is currently empty
                  </td>
                </tr>
              ) : (
                items.map((it) => (
                  <tr
                    key={it.key}
                    style={{ cursor: "pointer" }}
                    onClick={() => {
                      setKey(it.key);
                      setVal(it.value);
                    }}
                  >
                    <td className="mono" style={{ fontWeight: 600 }}>{it.key}</td>
                    <td className="mono muted" style={{ maxWidth: 260, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                      {it.value}
                    </td>
                    <td className="mono muted" style={{ fontSize: 11 }}>{it.updated_at.slice(0, 19)}</td>
                    <td onClick={(e) => e.stopPropagation()}>
                      <button
                        className="btn-ghost btn-sm"
                        title={`Delete key ${it.key}`}
                        aria-label={`Delete key ${it.key}`}
                        onClick={() => void handleDelete(it.key)}
                      >
                        <IconTrash size={12} />
                      </button>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
