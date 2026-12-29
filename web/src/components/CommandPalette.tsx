import { useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";

import { api, type DatasetInfo, type StrategyProject } from "../api";

interface CmdEntry {
  id: string;
  label: string;
  sub: string;
  badge: string;
  action: () => void;
}

const MAX_VISIBLE_COMMANDS = 100;

export function CommandPalette({
  open,
  onClose,
  onToggleTheme,
  onNavigateRequest,
}: {
  open: boolean;
  onClose: () => void;
  onToggleTheme: () => void;
  onNavigateRequest?: (to: string) => void;
}) {
  const navigate = useNavigate();
  const listboxId = useId();
  const inputRef = useRef<HTMLInputElement | null>(null);
  const selectedItemRef = useRef<HTMLDivElement | null>(null);
  const [query, setQuery] = useState("");
  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [sel, setSel] = useState(0);

  const go = useMemo(
    () => (to: string) => {
      if (onNavigateRequest) {
        onNavigateRequest(to);
      } else {
        navigate(to);
      }
    },
    [navigate, onNavigateRequest]
  );

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setSel(0);
    const raf = window.requestAnimationFrame(() => {
      inputRef.current?.focus();
    });
    Promise.all([api.listProjects(), api.listDatasets()])
      .then(([p, d]) => {
        setProjects(p);
        setDatasets(d);
      })
      .catch(() => {});
    return () => window.cancelAnimationFrame(raf);
  }, [open]);

  const entries = useMemo<CmdEntry[]>(() => {
    const navs: CmdEntry[] = [
      { id: "n-dash", label: "Overview Dashboard", sub: "/dashboard", badge: "PAGE", action: () => go("/dashboard") },
      { id: "n-ide", label: "Strategy Web IDE (Rhai & Python)", sub: "/", badge: "IDE", action: () => go("/") },
      { id: "n-hft", label: "HFT Microstructure & Latency Decay Lab", sub: "/hft", badge: "HFT μs", action: () => go("/hft") },
      { id: "n-res", label: "QuantBook Research Lab (Pure Rust)", sub: "/research", badge: "RESEARCH", action: () => go("/research") },
      { id: "n-bt", label: "Backtest History, Tearsheets & HTML Reports", sub: "/backtests", badge: "BACKTEST", action: () => go("/backtests") },
      { id: "n-opt", label: "Rayon Parallel Parameter Optimizer", sub: "/optimizer", badge: "OPTIMIZE", action: () => go("/optimizer") },
      { id: "n-port", label: "Multi-Strategy Portfolio Combiner", sub: "/portfolio", badge: "PORTFOLIO", action: () => go("/portfolio") },
      { id: "n-paper", label: "Live Broker (IBKR TWS / Gateway) & Millisecond Paper Execution", sub: "/paper", badge: "IBKR LIVE", action: () => go("/paper") },
      { id: "n-data", label: "Multi-Market Data Center (CSV / Parquet / Fetch)", sub: "/data", badge: "DATA", action: () => go("/data") },
      { id: "n-obj", label: "Object Store Persistent Key-Value Storage", sub: "/object-store", badge: "STORE", action: () => go("/object-store") },
      { id: "n-set", label: "Engine Telemetry, Adapters & Risk Gate Settings", sub: "/settings", badge: "SETTINGS", action: () => go("/settings") },
      { id: "n-man", label: "QuantLab User Manual & API Reference", sub: "/manual", badge: "MANUAL", action: () => go("/manual") },
      { id: "a-theme", label: "Toggle Light / Dark Color Theme", sub: "Theme Switcher", badge: "ACTION", action: onToggleTheme },
    ];

    const projItems: CmdEntry[] = projects.map((p) => ({
      id: `p-${p.id}`,
      label: `Open Strategy: ${p.manifest.name}`,
      sub: `${p.manifest.language.toUpperCase()} · ${p.manifest.entry_file}`,
      badge: p.manifest.language.toUpperCase(),
      action: () => go(`/?project=${encodeURIComponent(p.id)}`),
    }));

    const dsItems: CmdEntry[] = datasets.map((d) => ({
      id: `d-${d.name}`,
      label: `Analyze Dataset: ${d.name}`,
      sub: `${d.symbols.join(", ")} · ${d.row_count.toLocaleString()} rows`,
      badge: "DATASET",
      action: () => go(`/research?dataset=${encodeURIComponent(d.name)}`),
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
  }, [datasets, go, onToggleTheme, projects, query]);

  const visibleEntries = useMemo(
    () => entries.slice(0, MAX_VISIBLE_COMMANDS),
    [entries]
  );

  useEffect(() => {
    if (!open) return;
    selectedItemRef.current?.scrollIntoView?.({ block: "nearest" });
  }, [open, sel]);

  if (!open) return null;

  const runItem = (item?: CmdEntry) => {
    if (!item) return;
    onClose();
    item.action();
  };

  const activeOptionId = visibleEntries[sel]
    ? `cmd-opt-${visibleEntries[sel].id}`
    : undefined;

  return (
    <div
      className="modal-backdrop"
      onClick={onClose}
      style={{ alignItems: "flex-start", paddingTop: "11vh" }}
    >
      <div
        className="cmd-palette"
        role="dialog"
        aria-modal="true"
        aria-label="Command Palette"
        onClick={(e) => e.stopPropagation()}
      >
        <input
          ref={inputRef}
          className="cmd-input"
          role="combobox"
          aria-label="Search commands, strategies, datasets, and pages"
          aria-expanded="true"
          aria-controls={listboxId}
          aria-activedescendant={activeOptionId}
          placeholder="Search pages, dynamic strategies, datasets, or actions (↑↓ select · Enter run · Esc close)..."
          value={query}
          onChange={(e) => {
            setQuery(e.target.value);
            setSel(0);
          }}
          onKeyDown={(e) => {
            if (e.key === "Escape") {
              e.preventDefault();
              onClose();
            } else if (e.key === "Tab") {
              e.preventDefault();
              inputRef.current?.focus();
            } else if (e.key === "ArrowDown") {
              e.preventDefault();
              setSel((s) =>
                visibleEntries.length === 0
                  ? 0
                  : Math.min(visibleEntries.length - 1, s + 1)
              );
            } else if (e.key === "ArrowUp") {
              e.preventDefault();
              setSel((s) => Math.max(0, s - 1));
            } else if (e.key === "Enter") {
              e.preventDefault();
              runItem(visibleEntries[sel]);
            }
          }}
          autoFocus
        />
        <div className="cmd-list" id={listboxId} role="listbox" aria-label="Command results">
          {visibleEntries.length === 0 ? (
            <div className="muted" style={{ padding: 18, textAlign: "center" }}>
              No matching commands found
            </div>
          ) : (
            visibleEntries.map((item, idx) => (
              <div
                key={item.id}
                id={`cmd-opt-${item.id}`}
                ref={idx === sel ? selectedItemRef : null}
                role="option"
                aria-selected={idx === sel}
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
