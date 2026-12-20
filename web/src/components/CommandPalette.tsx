import { useEffect, useMemo, useState } from "react";
import { useNavigate } from "react-router-dom";

import { api, type DatasetInfo, type StrategyProject } from "../api";

interface CmdEntry {
  id: string;
  label: string;
  sub: string;
  badge: string;
  action: () => void;
}

export function CommandPalette({
  open,
  onClose,
  onToggleTheme,
}: {
  open: boolean;
  onClose: () => void;
  onToggleTheme: () => void;
}) {
  const navigate = useNavigate();
  const [query, setQuery] = useState("");
  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [sel, setSel] = useState(0);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setSel(0);
    Promise.all([api.listProjects(), api.listDatasets()])
      .then(([p, d]) => {
        setProjects(p);
        setDatasets(d);
      })
      .catch(() => {});
  }, [open]);

  const entries = useMemo<CmdEntry[]>(() => {
    const navs: CmdEntry[] = [
      { id: "n-dash", label: "Overview Dashboard", sub: "/dashboard", badge: "PAGE", action: () => navigate("/dashboard") },
      { id: "n-ide", label: "Strategy Web IDE (Rhai & Python)", sub: "/", badge: "IDE", action: () => navigate("/") },
      { id: "n-hft", label: "HFT Microstructure & Latency Decay Lab", sub: "/hft", badge: "HFT μs", action: () => navigate("/hft") },
      { id: "n-res", label: "QuantBook Research Lab (Pure Rust)", sub: "/research", badge: "RESEARCH", action: () => navigate("/research") },
      { id: "n-bt", label: "Backtest History, Tearsheets & HTML Reports", sub: "/backtests", badge: "BACKTEST", action: () => navigate("/backtests") },
      { id: "n-opt", label: "Rayon Parallel Parameter Optimizer", sub: "/optimizer", badge: "OPTIMIZE", action: () => navigate("/optimizer") },
      { id: "n-port", label: "Multi-Strategy Portfolio Combiner", sub: "/portfolio", badge: "PORTFOLIO", action: () => navigate("/portfolio") },
      { id: "n-paper", label: "Live Broker (IBKR TWS / Gateway) & Millisecond Paper Execution", sub: "/paper", badge: "IBKR LIVE", action: () => navigate("/paper") },
      { id: "n-data", label: "Multi-Market Data Center (CSV / Parquet / Fetch)", sub: "/data", badge: "DATA", action: () => navigate("/data") },
      { id: "n-obj", label: "Object Store Persistent Key-Value Storage", sub: "/object-store", badge: "STORE", action: () => navigate("/object-store") },
      { id: "n-set", label: "Engine Telemetry, Adapters & Risk Gate Settings", sub: "/settings", badge: "SETTINGS", action: () => navigate("/settings") },
      { id: "n-man", label: "QuantLab User Manual & API Reference", sub: "/manual", badge: "MANUAL", action: () => navigate("/manual") },
      { id: "a-theme", label: "Toggle Light / Dark Color Theme", sub: "Theme Switcher", badge: "ACTION", action: onToggleTheme },
    ];

    const projItems: CmdEntry[] = projects.map((p) => ({
      id: `p-${p.id}`,
      label: `Open Strategy: ${p.manifest.name}`,
      sub: `${p.manifest.language.toUpperCase()} · ${p.manifest.entry_file}`,
      badge: p.manifest.language.toUpperCase(),
      action: () => navigate(`/?project=${encodeURIComponent(p.id)}`),
    }));

    const dsItems: CmdEntry[] = datasets.map((d) => ({
      id: `d-${d.name}`,
      label: `Analyze Dataset: ${d.name}`,
      sub: `${d.symbols.join(", ")} · ${d.row_count.toLocaleString()} rows`,
      badge: "DATASET",
      action: () => navigate(`/research?dataset=${encodeURIComponent(d.name)}`),
    }));

    const all = [...navs, ...projItems, ...dsItems];
    const q = query.trim().toLowerCase();
    if (!q) return all;
    return all.filter(
      (e) =>
        e.label.toLowerCase().includes(q) ||
        e.sub.toLowerCase().includes(q) ||
        e.badge.toLowerCase().includes(q)
    );
  }, [datasets, navigate, onToggleTheme, projects, query]);

  if (!open) return null;

  const runItem = (item?: CmdEntry) => {
    if (!item) return;
    item.action();
    onClose();
  };

  return (
    <div className="modal-backdrop" onClick={onClose} style={{ alignItems: "flex-start", paddingTop: "11vh" }}>
      <div className="cmd-palette" onClick={(e) => e.stopPropagation()}>
        <input
          className="cmd-input"
          placeholder="Search pages, dynamic strategies, datasets, or actions (↑↓ select · Enter run · Esc close)..."
          value={query}
          onChange={(e) => {
            setQuery(e.target.value);
            setSel(0);
          }}
          onKeyDown={(e) => {
            if (e.key === "Escape") onClose();
            else if (e.key === "ArrowDown") {
              e.preventDefault();
              setSel((s) => Math.min(entries.length - 1, s + 1));
            } else if (e.key === "ArrowUp") {
              e.preventDefault();
              setSel((s) => Math.max(0, s - 1));
            } else if (e.key === "Enter") {
              e.preventDefault();
              runItem(entries[sel]);
            }
          }}
          autoFocus
        />
        <div className="cmd-list">
          {entries.length === 0 ? (
            <div className="muted" style={{ padding: 18, textAlign: "center" }}>
              No matching commands found
            </div>
          ) : (
            entries.slice(0, 18).map((item, idx) => (
              <div
                key={item.id}
                className={`cmd-item ${idx === sel ? "selected" : ""}`}
                onMouseEnter={() => setSel(idx)}
                onClick={() => runItem(item)}
              >
                <div>
                  <div style={{ fontWeight: 600 }}>{item.label}</div>
                  <div className="muted mono" style={{ fontSize: 11 }}>{item.sub}</div>
                </div>
                <span className="badge badge-muted">{item.badge}</span>
              </div>
            ))
          )}
        </div>
      </div>
    </div>
  );
}
