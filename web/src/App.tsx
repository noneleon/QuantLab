import { lazy, Suspense } from "react";
import { NavLink, Route, Routes } from "react-router-dom";

import { GlobalSearch, Pins, SidebarResizer } from "./components/Shell";
import { AuthHelp, Loading } from "./components/States";
import type { LiveStatus } from "./api";
import { TokenContext, useApi } from "./hooks";
import { MODULES } from "./modules";
import { BacktestDetailPage, BacktestList } from "./pages/Backtests";
import { Dashboard } from "./pages/Dashboard";
import { DatasetDetailPage, DatasetList } from "./pages/Datasets";
import { DeploymentsPage } from "./pages/Deployments";
import { JobsPage } from "./pages/Jobs";
import { ModulePage } from "./pages/ModulePage";
import { ComparePage } from "./pages/Compare";
import { OptimizationDetailPage, OptimizationList } from "./pages/Optimizations";
import { AssistantPage, LivePage, MlPage, OperationsPage, PortfolioLabPage, ProjectsPage, ProposalPage, SettingsPage } from "./pages/Platform";
import { StrategyList } from "./pages/Strategies";
import { OrderDetailPage, OrdersPage, PortfolioPage, RiskPage } from "./pages/Trading";

// The editor (CodeMirror) is loaded on demand so the rest of the workstation stays small.
const EditorIndex = lazy(() => import("./pages/Editor").then((m) => ({ default: m.EditorIndex })));
const EditorPage = lazy(() => import("./pages/Editor").then((m) => ({ default: m.EditorPage })));

/** LIVE-003: a persistent indicator. Paper is the default; an active live activation is impossible to miss. */
function ModeBadge() {
  const { data } = useApi<LiveStatus>("/api/live/status");
  if (data?.active) return <div className="mode mode-live" role="alert">LIVE · REAL MONEY</div>;
  return <div className="mode" title="Orders are simulated">PAPER MODE</div>;
}

export function Sidebar() {
  return (
    <nav className="sidebar" aria-label="modules">
      <div className="brand">QuantLab</div>
      <ModeBadge />
      <GlobalSearch />
      <ul>
        {MODULES.map((m) => (
          <li key={m.id}>
            <NavLink to={m.route} end={m.route === "/"} className={m.status === "available" ? "" : "planned"}>
              {m.title}
              {m.status === "planned" ? <span className="soon">planned</span> : null}
              {m.status === "external" ? <span className="soon">CLI</span> : null}
            </NavLink>
          </li>
        ))}
      </ul>
      <Pins />
    </nav>
  );
}

export function App({ token }: { token: string | null }) {
  return (
    <TokenContext.Provider value={token}>
      <div className="layout">
        <Sidebar />
        <SidebarResizer />
        <main>
          {token === null ? <AuthHelp /> : (
            <Routes>
              <Route path="/" element={<Dashboard />} />
              <Route path="/data" element={<DatasetList />} />
              <Route path="/data/:name" element={<DatasetDetailPage />} />
              <Route path="/backtests" element={<BacktestList />} />
              <Route path="/backtests/:id" element={<BacktestDetailPage />} />
              <Route path="/strategies" element={<StrategyList />} />
              <Route path="/editor" element={<Suspense fallback={<Loading />}><EditorIndex /></Suspense>} />
              <Route path="/editor/:name" element={<Suspense fallback={<Loading />}><EditorPage /></Suspense>} />
              <Route path="/optimizations" element={<OptimizationList />} />
              <Route path="/optimizations/:id" element={<OptimizationDetailPage />} />
              <Route path="/compare" element={<ComparePage />} />
              <Route path="/jobs" element={<JobsPage />} />
              <Route path="/ml" element={<MlPage />} />
              <Route path="/live" element={<LivePage />} />
              <Route path="/settings" element={<SettingsPage />} />
              <Route path="/projects" element={<ProjectsPage />} />
              <Route path="/analytics" element={<BacktestList />} />
              <Route path="/assistant" element={<AssistantPage />} />
              <Route path="/assistant/:id" element={<ProposalPage />} />
              <Route path="/monitoring" element={<OperationsPage />} />
              <Route path="/portfolio-lab" element={<PortfolioLabPage />} />
              <Route path="/portfolio" element={<PortfolioPage />} />
              <Route path="/orders" element={<OrdersPage />} />
              <Route path="/orders/:id" element={<OrderDetailPage />} />
              <Route path="/risk" element={<RiskPage />} />
              <Route path="/deployments" element={<DeploymentsPage />} />
              <Route path="/modules/:id" element={<ModulePage />} />
              <Route path="*" element={<p className="muted">Page not found.</p>} />
            </Routes>
          )}
        </main>
      </div>
    </TokenContext.Provider>
  );
}
