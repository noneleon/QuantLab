// UI-001: global search, resizable sidebar and pinned pages (a simple per-browser workspace).
import { useEffect, useRef, useState, type PointerEvent as ReactPointerEvent } from "react";
import { Link, useLocation, useNavigate } from "react-router-dom";

import { useApi } from "../hooks";
import { MODULES } from "../modules";

export interface SearchHit { kind: string; label: string; route: string }

export function filterModules(query: string): SearchHit[] {
  const q = query.trim().toLowerCase();
  if (!q) return [];
  return MODULES.filter((m) => m.status === "available" && `${m.title} ${m.summary}`.toLowerCase().includes(q))
    .map((m) => ({ kind: "page", label: m.title, route: m.route }));
}

function readStored<T>(key: string, fallback: T): T {
  try {
    const raw = window.localStorage.getItem(key);
    return raw === null ? fallback : (JSON.parse(raw) as T);
  } catch {
    return fallback;
  }
}

function writeStored(key: string, value: unknown): void {
  try {
    window.localStorage.setItem(key, JSON.stringify(value));
  } catch {
    // private mode or blocked storage: the layout simply is not remembered
  }
}

export function GlobalSearch() {
  const [query, setQuery] = useState("");
  const navigate = useNavigate();
  const server = useApi<SearchHit[]>(query.trim().length >= 2 ? `/api/search?q=${encodeURIComponent(query.trim())}` : null);
  const hits = [...filterModules(query), ...(server.data ?? [])].slice(0, 12);
  const go = (route: string) => { setQuery(""); navigate(route); };
  return (
    <div className="search">
      <input aria-label="search" placeholder="Search…" value={query} onChange={(e) => setQuery(e.target.value)}
        onKeyDown={(e) => { if (e.key === "Enter" && hits[0]) go(hits[0].route); if (e.key === "Escape") setQuery(""); }} />
      {hits.length > 0 ? (
        <ul className="search-results">
          {hits.map((h) => <li key={`${h.kind}:${h.route}`}><button type="button" onClick={() => go(h.route)}><span className="soon">{h.kind}</span> {h.label}</button></li>)}
        </ul>
      ) : null}
    </div>
  );
}

const WIDTH_KEY = "quantlab.sidebar.width";
const MIN_WIDTH = 170;
const MAX_WIDTH = 420;

export function clampWidth(value: number): number {
  return Math.min(MAX_WIDTH, Math.max(MIN_WIDTH, value));
}

export function SidebarResizer() {
  const dragging = useRef(false);
  useEffect(() => {
    document.documentElement.style.setProperty("--sidebar-width", `${clampWidth(readStored(WIDTH_KEY, 220))}px`);
  }, []);
  const move = (e: ReactPointerEvent) => {
    if (dragging.current) document.documentElement.style.setProperty("--sidebar-width", `${clampWidth(e.clientX)}px`);
  };
  return (
    <div className="resizer" role="separator" aria-orientation="vertical" aria-label="resize sidebar"
      onPointerDown={(e) => { dragging.current = true; e.currentTarget.setPointerCapture(e.pointerId); }}
      onPointerMove={move}
      onPointerUp={(e) => { dragging.current = false; writeStored(WIDTH_KEY, clampWidth(e.clientX)); }} />
  );
}

const PINS_KEY = "quantlab.pins";

export function Pins() {
  const location = useLocation();
  const [pins, setPins] = useState<string[]>(() => readStored<string[]>(PINS_KEY, []));
  const here = location.pathname + location.search;
  const save = (next: string[]) => { setPins(next); writeStored(PINS_KEY, next); };
  return (
    <div className="pins">
      <button type="button" onClick={() => save(pins.includes(here) ? pins.filter((p) => p !== here) : [...pins, here].slice(-8))}>
        {pins.includes(here) ? "Unpin this page" : "Pin this page"}
      </button>
      {pins.length > 0 ? <ul>{pins.map((p) => <li key={p}><Link to={p}>{p}</Link></li>)}</ul> : null}
    </div>
  );
}
