import { lazy, Suspense, useCallback, useEffect, useState } from "react";
import { NavLink, Route, Routes, useLocation, useNavigate } from "react-router-dom";

import { api, onAuthRequired, type HealthInfo } from "./api";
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
import { ModalDialog } from "./components/ModalDialog";
import { ToastProvider } from "./components/Toast";
import { getIdeHasDirtyTabs, setIdeHasDirtyTabs } from "./dirtyGuard";
import { ThemeProvider, useTheme } from "./theme";

const IdeWorkspace = lazy(() =>
  import("./pages/IdeWorkspace").then((m) => ({ default: m.IdeWorkspace }))
);
const DashboardPage = lazy(() =>
  import("./pages/DashboardPage").then((m) => ({ default: m.DashboardPage }))
);
const HftLabPage = lazy(() =>
  import("./pages/HftLabPage").then((m) => ({ default: m.HftLabPage }))
);
const ResearchPage = lazy(() =>
  import("./pages/ResearchPage").then((m) => ({ default: m.ResearchPage }))
);
const OptionsLabPage = lazy(() =>
  import("./pages/OptionsLabPage").then((m) => ({ default: m.OptionsLabPage }))
);
const BacktestsPage = lazy(() =>
  import("./pages/BacktestsPage").then((m) => ({ default: m.BacktestsPage }))
);
const OptimizerPage = lazy(() =>
  import("./pages/OptimizerPage").then((m) => ({ default: m.OptimizerPage }))
);
const PortfolioLabPage = lazy(() =>
  import("./pages/PortfolioLabPage").then((m) => ({ default: m.PortfolioLabPage }))
);
const PaperTradingPage = lazy(() =>
  import("./pages/PaperTradingPage").then((m) => ({ default: m.PaperTradingPage }))
);
const DataCatalogPage = lazy(() =>
  import("./pages/DataCatalogPage").then((m) => ({ default: m.DataCatalogPage }))
);
const ObjectStorePage = lazy(() =>
  import("./pages/ObjectStorePage").then((m) => ({ default: m.ObjectStorePage }))
);
const SettingsPage = lazy(() =>
  import("./pages/SettingsPage").then((m) => ({ default: m.SettingsPage }))
);
const ManualPage = lazy(() =>
  import("./pages/ManualPage").then((m) => ({ default: m.ManualPage }))
);

const NAV_GROUPS = [
  {
    section: "Research & Dev",
    items: [
      { to: "/dashboard", title: "Overview", icon: IconGrid },
      { to: "/", title: "Strategy IDE", icon: IconCode },
      { to: "/hft", title: "HFT Lab", icon: IconZap },
      { to: "/options", title: "Options Lab", icon: IconSliders },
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
  const [pendingNavTo, setPendingNavTo] = useState<string | null>(null);
  const [authRequired, setAuthRequired] = useState(false);
  const [authTokenInput, setAuthTokenInput] = useState("");
  const [authError, setAuthError] = useState<string | null>(null);
  const [authSubmitting, setAuthSubmitting] = useState(false);

  const requestNavigate = useCallback(
    (to: string) => {
      const currentFull = `${location.pathname}${location.search}`;
      if (to === currentFull) return;
      const leavingIdeWithDirty =
        location.pathname === "/" &&
        to !== "/" &&
        getIdeHasDirtyTabs();
      if (leavingIdeWithDirty) {
        setPendingNavTo(to);
        return;
      }
      navigate(to);
    },
    [location.pathname, location.search, navigate]
  );

  useEffect(() => {
    return onAuthRequired((needed) => {
      setAuthRequired(needed);
      if (!needed) {
        setAuthError(null);
      }
    });
  }, []);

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
            <div className="brand-mark" title="QuantLab v3.2 · Algo Execution + Options Lab + SPAN Stress Margin + IBKR Live">
              Q
            </div>
            {expanded && (
              <div className="brand-text">
                <span className="brand-title">QuantLab</span>
                <span className="brand-caption">Rust HFT v3.2</span>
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
                    aria-label={item.title}
                    onClick={(e) => {
                      if (
                        location.pathname === "/" &&
                        item.to !== "/" &&
                        getIdeHasDirtyTabs()
                      ) {
                        e.preventDefault();
                        setPendingNavTo(item.to);
                      }
                    }}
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
              aria-label={expanded ? "Collapse sidebar" : "Expand sidebar"}
            >
              <IconSidebar size={16} />
            </button>
            <button
              className="btn-ghost"
              onClick={toggleTheme}
              title={`Switch to ${theme === "dark" ? "Light" : "Dark"} theme`}
              aria-label={`Switch to ${theme === "dark" ? "Light" : "Dark"} theme`}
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
              <span className="badge badge-muted topbar-badge-secondary">
                QUANTCONNECT PARITY
              </span>
            </div>

            <button
              type="button"
              className="cmd-trigger"
              onClick={() => setCmdOpen(true)}
              aria-label="Open command palette (Ctrl+K)"
            >
              <span className="cmd-trigger-text">
                <IconSearch size={13} />
                <span>Search strategies, datasets, pages, or actions...</span>
              </span>
              <span className="kbd">Ctrl K</span>
            </button>

            <div className="topbar-right">
              <button
                className="btn-sm topbar-manual-btn"
                onClick={() => requestNavigate("/manual")}
                title="Open Interactive User Manual"
                aria-label="Open Interactive User Manual"
              >
                <IconBook size={13} /> <span className="topbar-btn-label">Manual</span>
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
                  <span className="badge badge-rhai topbar-badge-secondary">
                    <IconZap size={11} /> RHAI μs
                  </span>
                  {health.runtimes.python.available && (
                    <span className="badge badge-python topbar-badge-secondary">
                      PYTHON QCAlgorithm
                    </span>
                  )}
                  <span className="badge badge-ok">HFT + IBKR</span>
                </>
              ) : (
                <span className="badge badge-warn">CONNECTING...</span>
              )}
            </div>
          </header>

          <main className={`content-area ${isIde ? "ide-mode" : ""}`}>
            <Suspense
              fallback={
                <div className="route-loading muted mono">
                  Loading workstation module...
                </div>
              }
            >
              <Routes>
                <Route path="/" element={<IdeWorkspace />} />
                <Route path="/dashboard" element={<DashboardPage />} />
                <Route path="/hft" element={<HftLabPage />} />
                <Route path="/options" element={<OptionsLabPage />} />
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
            </Suspense>
          </main>

          <footer className="statusbar">
            <div className="statusbar-group">
              <span>
                <span className="status-dot" />
                {health ? "RUST ENGINE ONLINE" : "RECONNECTING"}
              </span>
              <span className="statusbar-secondary">
                {health?.counts.indicators ?? 22} Rust Indicators
              </span>
              <span className="statusbar-secondary">
                {health?.counts.projects ?? 0} Dynamic Strategies
              </span>
              <span className="statusbar-secondary">
                {health?.counts.datasets ?? 0} Parquet Datasets
              </span>
            </div>
            <div className="statusbar-group">
              <span className="statusbar-secondary">Theme: {theme.toUpperCase()}</span>
              <span>{health?.cpu_cores ?? "—"} CPU Cores (Rayon)</span>
              <span className="statusbar-secondary">127.0.0.1:8765</span>
            </div>
          </footer>
        </div>
      </div>

      <CommandPalette
        open={cmdOpen}
        onClose={() => setCmdOpen(false)}
        onToggleTheme={toggleTheme}
        onNavigateRequest={requestNavigate}
      />

      <ModalDialog
        open={pendingNavTo !== null}
        title="Discard unsaved strategy changes?"
        description="You have unsaved edits in the Strategy IDE. Leaving or switching projects will discard unsaved file changes."
        confirmLabel="Discard & Continue"
        cancelLabel="Stay in Editor"
        danger
        onConfirm={() => {
          const target = pendingNavTo;
          setPendingNavTo(null);
          if (target) {
            setIdeHasDirtyTabs(false);
            navigate(target);
          }
        }}
        onCancel={() => setPendingNavTo(null)}
      />

      {authRequired && (
        <div
          className="modal-backdrop"
          role="dialog"
          aria-modal="true"
          aria-labelledby="auth-modal-title"
          style={{
            position: "fixed",
            inset: 0,
            background: "rgba(0,0,0,0.62)",
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            zIndex: 1200,
          }}
        >
          <form
            className="card"
            style={{ width: "min(440px, 92vw)", padding: 20, display: "grid", gap: 12 }}
            onSubmit={async (e) => {
              e.preventDefault();
              setAuthSubmitting(true);
              setAuthError(null);
              try {
                await api.exchangeSessionToken(authTokenInput);
                setAuthTokenInput("");
                api.health().then(setHealth).catch(() => setHealth(null));
              } catch (err) {
                setAuthError(err instanceof Error ? err.message : "Invalid session token");
              } finally {
                setAuthSubmitting(false);
              }
            }}
          >
            <h3 id="auth-modal-title" style={{ margin: 0, fontSize: 16 }}>
              Authenticate Local Workstation
            </h3>
            <p className="muted" style={{ margin: 0, fontSize: 12 }}>
              Open the one-time launch URL printed at server startup, or paste the local session token
              from <code>data/.api_token</code>.
            </p>
            <input
              type="password"
              className="input mono"
              placeholder="Paste token from data/.api_token"
              value={authTokenInput}
              onChange={(e) => setAuthTokenInput(e.target.value)}
              autoFocus
            />
            {authError && (
              <div style={{ color: "var(--danger)", fontSize: 12 }}>{authError}</div>
            )}
            <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
              <button
                type="button"
                className="btn-ghost"
                onClick={() => setAuthRequired(false)}
              >
                Dismiss
              </button>
              <button type="submit" className="btn-primary" disabled={authSubmitting}>
                {authSubmitting ? "Verifying..." : "Unlock Session"}
              </button>
            </div>
          </form>
        </div>
      )}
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
