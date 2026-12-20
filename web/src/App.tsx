import { useEffect, useState } from "react";
import { NavLink, Route, Routes, useLocation, useNavigate } from "react-router-dom";

import { api, type HealthInfo } from "./api";
import { CommandPalette } from "./components/CommandPalette";
import {
  IconActivity,
  IconBook,
  IconBox,
  IconChart,
  IconCode,
  IconCompass,
  IconDatabase,
  IconGrid,
  IconLayers,
  IconMoon,
  IconSearch,
  IconSettings,
  IconSidebar,
  IconSliders,
  IconSunMoon,
  IconZap,
} from "./components/Icons";
import { ToastProvider } from "./components/Toast";
import { BacktestsPage } from "./pages/BacktestsPage";
import { DashboardPage } from "./pages/DashboardPage";
import { DataCatalogPage } from "./pages/DataCatalogPage";
import { HftLabPage } from "./pages/HftLabPage";
import { IdeWorkspace } from "./pages/IdeWorkspace";
import { ManualPage } from "./pages/ManualPage";
import { ObjectStorePage } from "./pages/ObjectStorePage";
import { OptimizerPage } from "./pages/OptimizerPage";
import { PaperTradingPage } from "./pages/PaperTradingPage";
import { PortfolioLabPage } from "./pages/PortfolioLabPage";
import { ResearchPage } from "./pages/ResearchPage";
import { SettingsPage } from "./pages/SettingsPage";
import { ThemeProvider, useTheme } from "./theme";

const NAV_GROUPS = [
  {
    section: "Research & Dev",
    items: [
      { to: "/dashboard", title: "Overview", icon: IconGrid },
      { to: "/", title: "Strategy IDE", icon: IconCode },
      { to: "/hft", title: "HFT Lab", icon: IconZap },
      { to: "/research", title: "QuantBook Lab", icon: IconCompass },
      { to: "/data", title: "Data Center", icon: IconDatabase },
    ],
  },
  {
    section: "Backtest & Portfolio",
    items: [
      { to: "/backtests", title: "Backtests & Reports", icon: IconChart },
      { to: "/optimizer", title: "Optimizer", icon: IconSliders },
      { to: "/portfolio", title: "Portfolio Lab", icon: IconLayers },
    ],
  },
  {
    section: "Execution & Docs",
    items: [
      { to: "/paper", title: "Live & Paper", icon: IconActivity },
      { to: "/object-store", title: "Object Store", icon: IconBox },
      { to: "/settings", title: "Engine & Settings", icon: IconSettings },
      { to: "/manual", title: "User Manual", icon: IconBook },
    ],
  },
];

const FLAT_NAV = NAV_GROUPS.flatMap((g) => g.items);

function AppInner() {
  const location = useLocation();
  const navigate = useNavigate();
  const { theme, setTheme, toggleTheme } = useTheme();
  const [health, setHealth] = useState<HealthInfo | null>(null);
  const [expanded, setExpanded] = useState(() =>
    typeof window !== "undefined" ? window.innerWidth >= 1180 : true
  );
  const [cmdOpen, setCmdOpen] = useState(false);

  useEffect(() => {
    const loadHealth = () => {
      api.health().then(setHealth).catch(() => setHealth(null));
    };
    loadHealth();
    const timer = window.setInterval(loadHealth, 8000);
    return () => window.clearInterval(timer);
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setCmdOpen((v) => !v);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const isIde = location.pathname === "/";
  const activeNav = FLAT_NAV.find((n) =>
    n.to === "/" ? location.pathname === "/" : location.pathname.startsWith(n.to)
  );

  return (
    <ToastProvider>
      <div className={`app-shell ${expanded ? "nav-expanded" : ""}`}>
        <nav className="nav-rail" aria-label="Primary Navigation">
          <div className="brand-row">
            <div className="brand-mark" title="QuantLab v2.5 · Sub-Millisecond HFT + IBKR Live">
              Q
            </div>
            {expanded && (
              <div className="brand-text">
                <span className="brand-title">QuantLab</span>
                <span className="brand-caption">Rust HFT v2.5</span>
              </div>
            )}
          </div>

          {NAV_GROUPS.map((grp) => (
            <div key={grp.section}>
              {expanded && <div className="nav-section-label">{grp.section}</div>}
              {grp.items.map((item) => {
                const Icon = item.icon;
                return (
                  <NavLink
                    key={item.to}
                    to={item.to}
                    end={item.to === "/"}
                    className={({ isActive }) => `rail-link ${isActive ? "active" : ""}`}
                    title={item.title}
                  >
                    <Icon size={17} />
                    {expanded && <span>{item.title}</span>}
                  </NavLink>
                );
              })}
            </div>
          ))}

          <div className="rail-spacer" />

          <div
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: expanded ? "space-between" : "center",
              flexDirection: expanded ? "row" : "column",
              gap: 4,
              paddingTop: 6,
              borderTop: "1px solid var(--border)",
            }}
          >
            <button
              className="btn-ghost"
              onClick={() => setExpanded((v) => !v)}
              title={expanded ? "Collapse sidebar" : "Expand sidebar"}
            >
              <IconSidebar size={16} />
            </button>
            <button
              className="btn-ghost"
              onClick={toggleTheme}
              title={`Switch to ${theme === "dark" ? "Light" : "Dark"} theme`}
              style={{ fontSize: 11, gap: 5 }}
            >
              {theme === "dark" ? <IconSunMoon size={15} /> : <IconMoon size={14} />}
              {expanded && <span>{theme === "dark" ? "Light Mode" : "Dark Mode"}</span>}
            </button>
          </div>
        </nav>

        <div className="main-column">
          <header className="topbar">
            <div className="topbar-left">
              <span style={{ fontWeight: 700, fontSize: 14, whiteSpace: "nowrap" }}>
                {activeNav?.title ?? "QuantLab Workstation"}
              </span>
              <span className="badge badge-muted">QUANTCONNECT PARITY</span>
            </div>

            <div className="cmd-trigger" onClick={() => setCmdOpen(true)}>
              <span style={{ display: "inline-flex", alignItems: "center", gap: 7 }}>
                <IconSearch size={13} /> Search strategies, datasets, pages, or actions...
              </span>
              <span className="kbd">Ctrl K</span>
            </div>

            <div className="topbar-right">
              <button
                className="btn-sm"
                onClick={() => navigate("/manual")}
                title="Open Interactive User Manual"
              >
                <IconBook size={13} /> Manual
              </button>

              <div className="theme-switch" role="group" aria-label="Color Theme">
                <button
                  type="button"
                  className={`theme-switch-btn ${theme === "light" ? "active" : ""}`}
                  onClick={() => setTheme("light")}
                  title="Switch to Light Theme"
                >
                  <IconSunMoon size={13} /> Light
                </button>
                <button
                  type="button"
                  className={`theme-switch-btn ${theme === "dark" ? "active" : ""}`}
                  onClick={() => setTheme("dark")}
                  title="Switch to Dark Theme"
                >
                  <IconMoon size={12} /> Dark
                </button>
              </div>

              {health ? (
                <>
                  <span className="badge badge-rhai">
                    <IconZap size={11} /> RHAI μs
                  </span>
                  {health.runtimes.python.available && (
                    <span className="badge badge-python">PYTHON QCAlgorithm</span>
                  )}
                  <span className="badge badge-ok">HFT + IBKR</span>
                </>
              ) : (
                <span className="badge badge-warn">CONNECTING...</span>
              )}
            </div>
          </header>

          <main className={`content-area ${isIde ? "ide-mode" : ""}`}>
            <Routes>
              <Route path="/" element={<IdeWorkspace />} />
              <Route path="/dashboard" element={<DashboardPage />} />
              <Route path="/hft" element={<HftLabPage />} />
              <Route path="/research" element={<ResearchPage />} />
              <Route path="/backtests" element={<BacktestsPage />} />
              <Route path="/optimizer" element={<OptimizerPage />} />
              <Route path="/portfolio" element={<PortfolioLabPage />} />
              <Route path="/paper" element={<PaperTradingPage />} />
              <Route path="/data" element={<DataCatalogPage />} />
              <Route path="/object-store" element={<ObjectStorePage />} />
              <Route path="/settings" element={<SettingsPage />} />
              <Route path="/manual" element={<ManualPage />} />
              <Route path="*" element={<IdeWorkspace />} />
            </Routes>
          </main>

          <footer className="statusbar">
            <div className="statusbar-group">
              <span>
                <span className="status-dot" />
                {health ? "RUST ENGINE ONLINE" : "RECONNECTING"}
              </span>
              <span>{health?.counts.indicators ?? 21} Rust Indicators</span>
              <span>{health?.counts.projects ?? 0} Dynamic Strategies</span>
              <span>{health?.counts.datasets ?? 0} Parquet Datasets</span>
            </div>
            <div className="statusbar-group">
              <span>Theme: {theme.toUpperCase()}</span>
              <span>{health?.cpu_cores ?? "—"} CPU Cores (Rayon)</span>
              <span>127.0.0.1:8765</span>
            </div>
          </footer>
        </div>
      </div>

      <CommandPalette
        open={cmdOpen}
        onClose={() => setCmdOpen(false)}
        onToggleTheme={toggleTheme}
      />
    </ToastProvider>
  );
}

export function App() {
  return (
    <ThemeProvider>
      <AppInner />
    </ThemeProvider>
  );
}
