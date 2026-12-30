import { useCallback, useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { CurrencyBreakdown } from "../components/CurrencyBreakdown";
import { AlgoOrdersPanel } from "../components/AlgoOrdersPanel";
import { GreeksStrip } from "../components/GreeksStrip";

import {
  api,
  DEFAULT_EXECUTION,
  DEFAULT_IBKR_CONFIG,
  fmtExecutionVenue,
  fmtLatencyUs,
  fmtTimeShort,
  fmtUsd,
  type ExecutionVenue,
  type BrokeragePreset,
  type CredentialProfileMeta,
  type IbkrConfig,
  type IbkrConnectionStatus,
  type PaperSessionSnapshot,
  type Position,
  type ReconciliationReport,
  type RiskConfig,
  type StrategyProject,
} from "../api";
import { LivePaperMiniChart } from "../components/Charts";
import { IconCheck, IconPlay, IconShield, IconTrash, IconZap } from "../components/Icons";
import { ModalDialog } from "../components/ModalDialog";
import { useToast } from "../components/Toast";
import { useReconnectingWebSocket } from "../hooks/useReconnectingWebSocket";

export function PaperTradingPage() {
  const [searchParams] = useSearchParams();
  const { notify } = useToast();
  const [projects, setProjects] = useState<StrategyProject[]>([]);
  const [sessions, setSessions] = useState<PaperSessionSnapshot[]>([]);
  const [activeId, setActiveId] = useState<string>(searchParams.get("session") ?? "");
  const [live, setLive] = useState<PaperSessionSnapshot | null>(null);
  const [liveHistory, setLiveHistory] = useState<
    { ts_sec: number; price: number; equity: number }[]
  >([]);
  const [confirmDeleteOpen, setConfirmDeleteOpen] = useState(false);
  const [reconcileReport, setReconcileReport] = useState<ReconciliationReport | null>(null);
  const [reconciling, setReconciling] = useState(false);

  const handleReconcile = async () => {
    if (!activeId) return;
    setReconciling(true);
    try {
      const rep = await api.reconcilePaperSession(activeId);
      setReconcileReport(rep);
      notify(`Reconciled ${rep.ticks_replayed} live ticks (${rep.signal_match_rate_pct.toFixed(1)}% match).`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setReconciling(false);
    }
  };

  const [projectId, setProjectId] = useState("");
  const [venue, setVenue] = useState<ExecutionVenue>("local_paper");
  const [symbol, setSymbol] = useState("BTCUSDT");
  const [feedSource, setFeedSource] = useState<
    | "simulated_tick"
    | "binance_ws"
    | "binance_hft_l2"
    | "bybit_ws"
    | "okx_ws"
    | "alpaca_ws"
  >("simulated_tick");
  const [tickMs, setTickMs] = useState(50);
  const [startPx, setStartPx] = useState(68500);
  const [paperPreset, setPaperPreset] = useState<BrokeragePreset>("hft_maker_rebate");
  const [fifoQueue, setFifoQueue] = useState<boolean>(true);
  const [credentials, setCredentials] = useState<CredentialProfileMeta[]>([]);
  const [credentialProfile, setCredentialProfile] = useState<string>("");
  const [apiArmLive, setApiArmLive] = useState<boolean>(false);

  const [ibkrCfg, setIbkrCfg] = useState<IbkrConfig>(DEFAULT_IBKR_CONFIG);
  const [ibkrProbe, setIbkrProbe] = useState<IbkrConnectionStatus | null>(null);
  const [ibkrProbeErr, setIbkrProbeErr] = useState<string>("");
  const [probing, setProbing] = useState(false);

  const [ordSymbol, setOrdSymbol] = useState("");
  const [ordSide, setOrdSide] = useState<"buy" | "sell">("buy");
  const [ordType, setOrdType] = useState<
    "market" | "limit" | "stop" | "stop_limit" | "trailing_stop"
  >("market");
  const [ordQty, setOrdQty] = useState(1);
  const [ordPrice, setOrdPrice] = useState("");
  const [ordStopPrice, setOrdStopPrice] = useState("");
  const [trailPct, setTrailPct] = useState("0.5");
  const [bracketTp, setBracketTp] = useState("");
  const [bracketSl, setBracketSl] = useState("");

  const [riskDraft, setRiskDraft] = useState<RiskConfig | null>(null);
  const [persistedSessions, setPersistedSessions] = useState<
    import("../api").LiveSessionRecord[]
  >([]);
  const [extraVenues, setExtraVenues] = useState<import("../api").VenueBinding[]>([]);
  const [evAlias, setEvAlias] = useState("perp");
  const [evVenue, setEvVenue] = useState<ExecutionVenue>("binance_futures_testnet");
  const [evProfile, setEvProfile] = useState("");
  const [recordOptionChain, setRecordOptionChain] = useState(false);

  const handleResumePersisted = async (sessionId: string) => {
    try {
      const snap = await api.resumePaperSession(sessionId);
      setActiveId(snap.id);
      setLive(snap);
      await refreshSessions();
      notify(`Resumed session ${snap.project_name} from SQLite WAL journal.`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleFlattenOrphans = async (sessionId: string) => {
    try {
      await api.flattenOrphansPaperSession(sessionId);
      await refreshSessions();
      notify(`Flattened orphan state for session ${sessionId.slice(0, 8)}.`, "info");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const refreshSessions = async () => {
    const [projs, sess, savedIbkr, credResp, persisted] = await Promise.all([
      api.listProjects(),
      api.listPaperSessions(),
      api.getIbkrDefaults().catch(() => DEFAULT_IBKR_CONFIG),
      api.listCredentials().catch(() => ({ profiles: [] })),
      api.listPersistedPaperSessions().catch(() => []),
    ]);
    setProjects(projs);
    setSessions(sess);
    setCredentials(credResp.profiles);
    setPersistedSessions(persisted);
    setIbkrCfg((prev) =>
      prev === DEFAULT_IBKR_CONFIG ? { ...savedIbkr, arm_live_trading: false } : prev
    );
    if (!projectId && projs[0]) {
      const defProj =
        projs.find((p) => p.manifest.tags?.some((t) => t.toLowerCase() === "hft")) ?? projs[0];
      setProjectId(defProj.id);
      const isHft = defProj.manifest.tags?.some((t) => t.toLowerCase() === "hft") ?? false;
      setPaperPreset(isHft ? "hft_maker_rebate" : "zero_commission");
      setFifoQueue(isHft);
    }
    if (!activeId && sess[0]) {
      setActiveId(sess[0].id);
      setLive(sess[0]);
      setRiskDraft(sess[0].risk_config);
    }
  };

  useEffect(() => {
    refreshSessions().catch((e: Error) => notify(e.message, "err"));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    setLiveHistory([]);
  }, [activeId]);

  useEffect(() => {
    if (!live) return;
    const primarySym =
      live.symbol
        .split(",")
        .map((s) => s.trim())
        .find(Boolean) ?? live.symbol;
    setOrdSymbol((prev) => (prev ? prev : primarySym));
  }, [live?.id, live?.symbol]);

  const handlePaperWsMessage = useCallback((rawData: string) => {
    try {
      const msg = JSON.parse(rawData) as {
        type: "snapshot";
        snapshot: PaperSessionSnapshot;
      };
      if (msg.type === "snapshot") {
        const snap = msg.snapshot;
        setLive(snap);
        setRiskDraft((prev) => prev ?? snap.risk_config);
        if (snap.last_tick && snap.last_tick.price > 0) {
          const sec = Math.floor(snap.last_tick.ts_ns / 1_000_000_000);
          setLiveHistory((prev) => {
            const last = prev[prev.length - 1];
            const ts_sec = last && sec <= last.ts_sec ? last.ts_sec + 1 : sec;
            return [
              ...prev.slice(-179),
              {
                ts_sec,
                price: snap.last_tick!.price,
                equity: snap.portfolio.equity,
              },
            ];
          });
        }
      }
    } catch {
      // ignore malformed frames
    }
  }, []);

  const { status: wsStatus } = useReconnectingWebSocket(
    activeId ? `/ws/paper/${encodeURIComponent(activeId)}` : null,
    handlePaperWsMessage
  );

  const isApiBrokerVenue =
    venue !== "local_paper" && venue !== "ibkr_paper" && venue !== "ibkr_live";
  const isApiLiveVenue =
    venue === "binance_spot_live" ||
    venue === "binance_futures_live" ||
    venue === "bybit_live" ||
    venue === "okx_live" ||
    venue === "alpaca_live" ||
    venue === "deribit_live";

  const handleVenueChange = (nextVenue: ExecutionVenue) => {
    setVenue(nextVenue);
    setIbkrProbe(null);
    setIbkrProbeErr("");
    setApiArmLive(false);
    if (nextVenue === "ibkr_paper") {
      if (symbol === "BTCUSDT" && ibkrCfg.sec_type === "STK") {
        setSymbol("AAPL");
        setStartPx(225);
        setOrdQty(10);
      }
      setIbkrCfg((prev) => ({
        ...prev,
        mode: "paper",
        arm_live_trading: false,
        port: prev.port === 7496 || prev.port === 4001 ? 7497 : prev.port,
      }));
    } else if (nextVenue === "ibkr_live") {
      if (symbol === "BTCUSDT" && ibkrCfg.sec_type === "STK") {
        setSymbol("AAPL");
        setStartPx(225);
        setOrdQty(10);
      }
      setIbkrCfg((prev) => ({
        ...prev,
        mode: "live",
        arm_live_trading: false,
        port: prev.port === 7497 || prev.port === 4002 ? 7496 : prev.port,
      }));
    } else if (nextVenue === "alpaca_paper" || nextVenue === "alpaca_live") {
      if (symbol === "BTCUSDT") {
        setSymbol("SPY");
        setStartPx(590);
      }
    }
  };

  const handleProbeIbkr = async () => {
    setProbing(true);
    setIbkrProbe(null);
    setIbkrProbeErr("");
    try {
      const payload: IbkrConfig = {
        ...ibkrCfg,
        mode: venue === "ibkr_live" ? "live" : "paper",
      };
      const status = await api.checkIbkrConnection(payload);
      setIbkrProbe(status);
      notify(
        `IBKR TWS connected (${status.verified_account}, Server v${status.server_version}, ${status.latency_ms.toFixed(1)}ms)`,
        "ok"
      );
    } catch (e) {
      const msg = (e as Error).message;
      setIbkrProbeErr(msg);
      notify(msg, "err");
    } finally {
      setProbing(false);
    }
  };

  const handleDeploy = async () => {
    if (!projectId) return;
    if (venue === "ibkr_live") {
      if (!ibkrCfg.arm_live_trading) {
        notify("Arm the Live Trading Safety Lock before deploying to an IBKR Live port.", "err");
        return;
      }
      if (!ibkrCfg.expected_account.trim()) {
        notify("Enter your exact IBKR Live Account ID (e.g. U1234567) to prevent mis-routing.", "err");
        return;
      }
    }
    if (isApiBrokerVenue && !credentialProfile.trim()) {
      notify("Select a saved OS Keyring credential profile (create one under Settings).", "err");
      return;
    }
    if (isApiLiveVenue && !apiArmLive) {
      notify("Explicitly arm the Live Trading Safety Lock before deploying to a live exchange.", "err");
      return;
    }
    try {
      const validation = await api.validateProject(projectId);
      if (!validation.ok) {
        const msg = validation.diagnostics[0]?.message ?? "Strategy syntax validation failed";
        notify(`Cannot deploy execution session: ${msg}`, "err");
        return;
      }
      const proj = projects.find((p) => p.id === projectId);
      const effectiveIbkr: IbkrConfig = {
        ...ibkrCfg,
        mode: venue === "ibkr_live" ? "live" : "paper",
      };
      const snap = await api.deployPaper({
        project_id: projectId,
        symbol: symbol.trim().toUpperCase(),
        execution_venue: venue,
        feed_source:
          venue === "ibkr_paper" || venue === "ibkr_live" ? "ibkr_tws" : feedSource,
        tick_interval_ms: tickMs,
        start_price: startPx,
        parameters: proj?.manifest.parameters ?? {},
        execution: {
          ...DEFAULT_EXECUTION,
          brokerage_preset:
            venue === "local_paper" ? paperPreset : "interactive_brokers",
          queue_position_model: venue === "local_paper" ? fifoQueue : false,
          simulated_latency_us:
            venue === "local_paper" && paperPreset === "hft_maker_rebate" ? 25 : 0,
        },
        ibkr: effectiveIbkr,
        credential_profile: isApiBrokerVenue ? credentialProfile.trim() : null,
        arm_live_trading:
          venue === "ibkr_live"
            ? ibkrCfg.arm_live_trading
            : isApiLiveVenue
              ? apiArmLive
              : false,
        extra_venues: extraVenues.length > 0 ? extraVenues : undefined,
      });
      setActiveId(snap.id);
      setLive(snap);
      setLiveHistory([]);
      setRiskDraft(snap.risk_config);
      await refreshSessions();
      const vBadge = fmtExecutionVenue(snap.execution_venue);
      notify(`Deployed ${snap.project_name} to ${vBadge.label}`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleStop = async () => {
    if (!activeId) return;
    try {
      await api.stopPaper(activeId);
      const list = await api.listPaperSessions();
      setSessions(list);
      const updated = list.find((s) => s.id === activeId);
      if (updated) setLive(updated);
      notify("Execution session stopped", "info");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleDeleteSession = async () => {
    if (!activeId) return;
    setConfirmDeleteOpen(false);
    try {
      await api.deletePaper(activeId);
      const list = await api.listPaperSessions();
      setSessions(list);
      const next = list[0] ?? null;
      setActiveId(next?.id ?? "");
      setLive(next);
      setRiskDraft(next?.risk_config ?? null);
      setOrdSymbol("");
      notify("Stopped session deleted", "info");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleKillSwitch = async (next: boolean) => {
    if (!activeId) return;
    try {
      await api.paperKillSwitch(activeId, next);
      notify(
        next
          ? "EMERGENCY KILL SWITCH ARMED: Resting orders cancelled & open positions flattened!"
          : "Kill Switch disarmed — order submission resumed",
        next ? "err" : "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const sessionSymbols = useMemo(() => {
    if (!live) return [];
    const set = new Set<string>();
    for (const part of live.symbol.split(",")) {
      const s = part.trim().toUpperCase();
      if (s) set.add(s);
    }
    for (const sym of Object.keys(live.portfolio.positions)) {
      if (sym.trim()) set.add(sym.trim().toUpperCase());
    }
    for (const ord of live.open_orders) {
      if (ord.symbol.trim()) set.add(ord.symbol.trim().toUpperCase());
    }
    return Array.from(set);
  }, [live]);

  const handleManualOrder = async () => {
    if (!activeId || !live) return;
    try {
      const targetSymbol = (ordSymbol.trim() || live.symbol.split(",")[0] || live.symbol)
        .trim()
        .toUpperCase();
      const limitPx = ordPrice.trim() ? Number(ordPrice) : null;
      const stopPx = ordStopPrice.trim()
        ? Number(ordStopPrice)
        : ordPrice.trim()
          ? Number(ordPrice)
          : null;
      const tp = bracketTp.trim() ? Number(bracketTp) : null;
      const sl = bracketSl.trim() ? Number(bracketSl) : null;
      await api.paperManualOrder(activeId, {
        symbol: targetSymbol,
        side: ordSide,
        order_type: ordType,
        quantity: ordQty,
        limit_price: ordType === "limit" || ordType === "stop_limit" ? limitPx : null,
        stop_price: ordType === "stop" || ordType === "stop_limit" ? stopPx : null,
        trailing_pct: ordType === "trailing_stop" ? Number(trailPct) : null,
        take_profit: tp,
        stop_loss: sl,
      });
      notify(`Order (${targetSymbol}) routed through Pre-Trade Risk Gate to active OMS`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleFlattenPosition = async (pos: Position) => {
    if (!activeId || Math.abs(pos.quantity) <= 1e-12) return;
    try {
      await api.paperManualOrder(activeId, {
        symbol: pos.symbol,
        side: pos.quantity > 0 ? "sell" : "buy",
        order_type: "market",
        quantity: Math.abs(pos.quantity),
      });
      notify(
        `Submitted market flatten order for ${pos.symbol} (${Math.abs(pos.quantity).toFixed(4)})`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleSaveRisk = async () => {
    if (!activeId || !riskDraft) return;
    try {
      await api.paperUpdateRisk(activeId, riskDraft);
      notify("Pre-Trade Risk Gate thresholds hot-updated", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const maxBookSize = Math.max(
    1,
    ...(live?.orderbook?.bids.map((b) => b.size) ?? []),
    ...(live?.orderbook?.asks.map((a) => a.size) ?? [])
  );

  const liveVenueBadge = fmtExecutionVenue(live?.execution_venue);
  const isIbkrVenue = venue === "ibkr_paper" || venue === "ibkr_live";
  const deployDisabled =
    venue === "ibkr_live" &&
    (!ibkrCfg.arm_live_trading || ibkrCfg.expected_account.trim().length === 0);

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Live Broker (IBKR TWS / Gateway) &amp; Millisecond Paper Execution</h1>
          <div className="muted">
            Execute dynamic Rhai or Python QCAlgorithm strategies on the local Rust Paper Matcher, Interactive Brokers TWS/Gateway Paper (7497/4002), or Armed IBKR Live (7496/4001) behind a hardware-grade Pre-Trade Risk Gate &amp; Kill Switch
          </div>
        </div>
        <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap" }}>
          {activeId && (
            <span
              className={`badge ${
                wsStatus === "connected"
                  ? "badge-ok"
                  : wsStatus === "reconnecting"
                    ? "badge-warn"
                    : "badge-muted"
              }`}
              title="Live Paper WebSocket stream status"
            >
              {wsStatus === "connected"
                ? "WS LIVE"
                : wsStatus === "reconnecting"
                  ? "WS RECONNECTING..."
                  : wsStatus === "connecting"
                    ? "WS CONNECTING..."
                    : "WS IDLE"}
            </span>
          )}
          {live?.running && (
            <button
              className={live.kill_switch_active ? "btn-ok" : "btn-danger"}
              onClick={() => void handleKillSwitch(!live.kill_switch_active)}
            >
              <IconShield size={14} />
              {live.kill_switch_active
                ? "Disarm Kill Switch"
                : "EMERGENCY KILL SWITCH (Cancel & Flatten All)"}
            </button>
          )}
          {live?.running && <button onClick={() => void handleStop()}>Stop Session</button>}
          {live && (
            <button
              type="button"
              onClick={() => void handleReconcile()}
              disabled={reconciling}
              aria-label="Reconcile Against Backtest"
            >
              {reconciling ? "Reconciling..." : "Reconcile Against Backtest"}
            </button>
          )}
          {live && (
            <button
              type="button"
              aria-label="Export Tamper-Evident Audit Chain"
              onClick={async () => {
                try {
                  const res = await api.exportAuditChain(live.id);
                  notify(
                    `Audit chain (${res.entry_count} entries): ${res.chain_valid ? "VERIFIED SHA-256" : "INTEGRITY MISMATCH"}`,
                    res.chain_valid ? "ok" : "err"
                  );
                } catch (e) {
                  notify((e as Error).message, "err");
                }
              }}
            >
              Audit Export
            </button>
          )}
          {live && !live.running && (
            <button
              className="btn-danger"
              onClick={() => setConfirmDeleteOpen(true)}
              aria-label={`Delete stopped session ${live.project_name}`}
            >
              <IconTrash size={13} /> Delete Session
            </button>
          )}
        </div>
      </div>

      {reconcileReport && (
        <div className="card" style={{ marginBottom: 14, display: "flex", flexDirection: "column", gap: 10 }}>
          <div className="card-title">
            <span>Live-vs-Backtest Reconciliation &amp; Implementation Shortfall</span>
            <button
              type="button"
              className="btn-sm btn-ghost"
              onClick={() => setReconcileReport(null)}
            >
              Close
            </button>
          </div>
          <div className="kpi-grid">
            <div className="kpi-box">
              <div className="kpi-label">Ticks Replayed</div>
              <div className="kpi-val">{reconcileReport.ticks_replayed}</div>
              <div className="kpi-sub">
                Live {reconcileReport.live_fill_count} fills vs BT {reconcileReport.backtest_fill_count}
              </div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Signal Match Rate</div>
              <div className="kpi-val">{reconcileReport.signal_match_rate_pct.toFixed(1)}%</div>
              <div className="kpi-sub">{reconcileReport.matched_fill_count} paired fills</div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Avg Implementation Shortfall</div>
              <div className={`kpi-val ${reconcileReport.avg_implementation_shortfall_bps <= 1 ? "num-pos" : "num-neg"}`}>
                {reconcileReport.avg_implementation_shortfall_bps.toFixed(2)} bps
              </div>
              <div className="kpi-sub">Fee Δ {fmtUsd(reconcileReport.fee_variance_usd)}</div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">PnL Drift (Live - BT)</div>
              <div className={`kpi-val ${reconcileReport.pnl_drift_usd >= 0 ? "num-pos" : "num-neg"}`}>
                {fmtUsd(reconcileReport.pnl_drift_usd)}
              </div>
              <div className="kpi-sub">
                Live {fmtUsd(reconcileReport.live_pnl)} · BT {fmtUsd(reconcileReport.backtest_pnl)}
              </div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Latency Delta P50</div>
              <div className="kpi-val">{fmtLatencyUs(Math.abs(reconcileReport.latency_delta_p50_us))}</div>
              <div className="kpi-sub">
                Live {fmtLatencyUs(reconcileReport.live_p50_us)} vs BT {fmtLatencyUs(reconcileReport.backtest_p50_us)}
              </div>
            </div>
          </div>
          {reconcileReport.matched_trades.length > 0 && (
            <table className="table" style={{ fontSize: 11 }}>
              <thead>
                <tr>
                  <th>Symbol</th>
                  <th>Side</th>
                  <th>Qty</th>
                  <th>Live Fill</th>
                  <th>BT Fill</th>
                  <th>Shortfall (bps)</th>
                  <th>Fee Diff</th>
                </tr>
              </thead>
              <tbody>
                {reconcileReport.matched_trades.slice(0, 12).map((t, idx) => (
                  <tr key={idx}>
                    <td className="mono">{t.symbol}</td>
                    <td className="mono">{t.side.toUpperCase()}</td>
                    <td className="mono">{t.quantity.toFixed(4)}</td>
                    <td className="mono">{t.live_price.toFixed(4)}</td>
                    <td className="mono">{t.backtest_price.toFixed(4)}</td>
                    <td className="mono">{t.shortfall_bps.toFixed(2)}</td>
                    <td className="mono">{fmtUsd(t.fee_diff)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}

      {persistedSessions
        .filter((p) => (p.status === "crashed" || p.status === "paused") && !sessions.some((s) => s.id === p.session_id && s.running))
        .map((p) => (
          <div
            key={p.session_id}
            className="kill-banner"
            style={{ marginBottom: 10, borderColor: "var(--warn)", background: "rgba(245, 158, 11, 0.12)" }}
          >
            <span>
              RECOVERABLE {p.status.toUpperCase()} SESSION: <span className="mono">{p.session_id.slice(0, 8)}</span> (updated {p.updated_at})
            </span>
            <div style={{ display: "flex", gap: 6 }}>
              <button
                type="button"
                className="btn-sm btn-ok"
                onClick={() => void handleResumePersisted(p.session_id)}
              >
                Recover &amp; Resume
              </button>
              <button
                type="button"
                className="btn-sm btn-danger"
                onClick={() => void handleFlattenOrphans(p.session_id)}
              >
                Flatten Orphans
              </button>
            </div>
          </div>
        ))}

      {live?.kill_switch_active && (
        <div className="kill-banner" style={{ marginBottom: 12 }}>
          <span>
            KILL SWITCH ACTIVE: Resting QuantLab orders cancelled, open positions flattened, and all new order flow blocked!
          </span>
          <button className="btn-sm" onClick={() => void handleKillSwitch(false)}>
            Resume Trading
          </button>
        </div>
      )}

      <div className="card" style={{ marginBottom: 14, display: "flex", flexDirection: "column", gap: 12 }}>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "center", fontSize: 11.5, borderBottom: "1px solid var(--border)", paddingBottom: 8 }}>
          <strong style={{ fontSize: 11.5 }}>Multi-Venue Routes (Spot + Perp / Cross-Exchange):</strong>
          <input
            aria-label="Extra venue alias"
            style={{ width: 72 }}
            value={evAlias}
            onChange={(e) => setEvAlias(e.target.value)}
            placeholder="alias"
          />
          <select
            aria-label="Extra venue selector"
            value={evVenue}
            onChange={(e) => setEvVenue(e.target.value as ExecutionVenue)}
          >
            <option value="binance_futures_testnet">Binance Futures Testnet</option>
            <option value="binance_spot_testnet">Binance Spot Testnet</option>
            <option value="bybit_testnet">Bybit V5 Testnet</option>
            <option value="okx_demo">OKX V5 Demo</option>
            <option value="alpaca_paper">Alpaca Paper</option>
          </select>
          <select
            aria-label="Extra venue profile"
            value={evProfile}
            onChange={(e) => setEvProfile(e.target.value)}
          >
            <option value="">Profile (optional)</option>
            {credentials.map((c) => (
              <option key={c.id} value={c.id}>
                {c.label}
              </option>
            ))}
          </select>
          <button
            type="button"
            className="btn-sm"
            onClick={() => {
              const alias = evAlias.trim().toLowerCase();
              if (!alias) return;
              setExtraVenues((prev) => [
                ...prev.filter((v) => v.alias !== alias),
                {
                  alias,
                  venue: evVenue,
                  credential_profile: evProfile || null,
                  arm_live_trading: false,
                },
              ]);
            }}
          >
            + Bind Venue
          </button>
          {extraVenues.map((ev) => (
            <span key={ev.alias} className="badge badge-rhai" style={{ display: "inline-flex", gap: 4, alignItems: "center" }}>
              {ev.alias} → {ev.venue}
              <button
                type="button"
                className="btn-ghost"
                style={{ padding: "0 2px", fontSize: 10 }}
                onClick={() => setExtraVenues((prev) => prev.filter((x) => x.alias !== ev.alias))}
              >
                ×
              </button>
            </span>
          ))}
          <label style={{ marginLeft: "auto", display: "inline-flex", alignItems: "center", gap: 4, fontSize: 11 }}>
            <input
              type="checkbox"
              checked={recordOptionChain}
              onChange={(e) => {
                const checked = e.target.checked;
                setRecordOptionChain(checked);
                if (checked && symbol.trim()) {
                  void api
                    .startRecorder({
                      symbol: symbol.trim().toUpperCase(),
                      feed_source: feedSource,
                      capture_option_chain: true,
                      option_chain_interval_secs: 15,
                    })
                    .then(() => notify(`Started live OptionChain recorder for ${symbol.toUpperCase()}`, "ok"))
                    .catch((err: Error) => {
                      setRecordOptionChain(false);
                      notify(err.message, "err");
                    });
                }
              }}
            />
            Record Live OptionChain
          </label>
        </div>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "flex-end" }}>
          <div className="form-row" style={{ minWidth: 235 }}>
            <label>Execution Venue</label>
            <select
              value={venue}
              onChange={(e) => handleVenueChange(e.target.value as ExecutionVenue)}
            >
              <option value="local_paper">Local Rust Paper Matcher (Sim / Binance WS)</option>
              <option value="ibkr_paper">IBKR TWS / Gateway — Paper (7497 / 4002 · DU* Safe)</option>
              <option value="ibkr_live">IBKR TWS / Gateway — LIVE Real-Money (7496 / 4001)</option>
              <option value="binance_spot_testnet">Binance Spot — Testnet (Safe Default)</option>
              <option value="binance_spot_live">Binance Spot — LIVE Mainnet</option>
              <option value="binance_futures_testnet">Binance USD-M Futures — Testnet</option>
              <option value="binance_futures_live">Binance USD-M Futures — LIVE Mainnet</option>
              <option value="bybit_testnet">Bybit V5 — Testnet</option>
              <option value="bybit_live">Bybit V5 — LIVE Mainnet</option>
              <option value="okx_demo">OKX V5 — Demo Simulated</option>
              <option value="okx_live">OKX V5 — LIVE Mainnet</option>
              <option value="alpaca_paper">Alpaca US Equities — Paper</option>
              <option value="alpaca_live">Alpaca US Equities — LIVE Real-Money</option>
              <option value="deribit_testnet">Deribit Options &amp; Perps — Testnet</option>
              <option value="deribit_live">Deribit Options &amp; Perps — LIVE Mainnet</option>
            </select>
          </div>

          {isApiBrokerVenue && (
            <>
              <div className="form-row" style={{ minWidth: 190 }}>
                <label>OS Keyring Profile</label>
                <select
                  value={credentialProfile}
                  onChange={(e) => setCredentialProfile(e.target.value)}
                >
                  <option value="">Select saved profile...</option>
                  {credentials.map((c) => (
                    <option key={c.id} value={c.id}>
                      {c.label} ({c.provider} · {c.is_testnet ? "TESTNET" : "LIVE"})
                    </option>
                  ))}
                </select>
              </div>
              {isApiLiveVenue && (
                <label
                  style={{
                    display: "inline-flex",
                    alignItems: "center",
                    gap: 6,
                    fontSize: 12,
                    color: "var(--bad)",
                    paddingBottom: 6,
                    cursor: "pointer",
                  }}
                >
                  <input
                    type="checkbox"
                    checked={apiArmLive}
                    onChange={(e) => setApiArmLive(e.target.checked)}
                  />
                  Arm Live Trading
                </label>
              )}
            </>
          )}

          <div className="form-row" style={{ minWidth: 190 }}>
            <label>Dynamic Strategy</label>
            <select
              value={projectId}
              onChange={(e) => {
                const nextId = e.target.value;
                setProjectId(nextId);
                const found = projects.find((p) => p.id === nextId);
                if (found) {
                  const isHft =
                    found.manifest.tags?.some((t) => t.toLowerCase() === "hft") ?? false;
                  setPaperPreset(isHft ? "hft_maker_rebate" : "interactive_brokers");
                  setFifoQueue(isHft);
                }
              }}
            >
              {projects.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.manifest.name} ({p.manifest.language.toUpperCase()})
                </option>
              ))}
            </select>
          </div>

          <div className="form-row" style={{ width: 110 }}>
            <label>Symbol</label>
            <input value={symbol} onChange={(e) => setSymbol(e.target.value)} />
          </div>

          {!isIbkrVenue && (
            <>
              <div className="form-row" style={{ minWidth: 225 }}>
                <label>Market Data Feed</label>
                <select
                  value={feedSource}
                  onChange={(e) =>
                    setFeedSource(
                      e.target.value as
                        | "simulated_tick"
                        | "binance_ws"
                        | "binance_hft_l2"
                        | "bybit_ws"
                        | "okx_ws"
                        | "alpaca_ws"
                    )
                  }
                >
                  <option value="simulated_tick">Local Sub-ms/ms HFT Sim Tick + L2</option>
                  <option value="binance_hft_l2">
                    Binance Vision HFT L2 (depth5@100ms + aggTrade)
                  </option>
                  <option value="binance_ws">Binance Vision L1 bookTicker WS</option>
                  <option value="bybit_ws">Bybit V5 Public WS (L2 + Ticker)</option>
                  <option value="okx_ws">OKX V5 Public WS (books5 + Ticker)</option>
                  <option value="alpaca_ws">Alpaca Markets WS (IEX Quotes + Trades)</option>
                </select>
              </div>
              <div className="form-row" style={{ width: 84 }}>
                <label>Cadence (ms)</label>
                <input
                  type="number"
                  min={1}
                  max={2000}
                  value={tickMs}
                  onChange={(e) => setTickMs(Number(e.target.value))}
                />
              </div>
              <div className="form-row" style={{ minWidth: 195 }}>
                <label>Fee / Rebate Model</label>
                <select
                  value={paperPreset}
                  onChange={(e) => setPaperPreset(e.target.value as BrokeragePreset)}
                >
                  <option value="hft_maker_rebate">HFT Maker Rebate (-0.20 / +0.30 bps)</option>
                  <option value="zero_commission">Zero Commission (0 / 0 bps)</option>
                  <option value="binance_futures">Binance VIP / Futures</option>
                  <option value="interactive_brokers">Interactive Brokers (IBKR)</option>
                  <option value="custom">Retail Custom (2.0 bps)</option>
                </select>
              </div>
              <label
                style={{
                  display: "inline-flex",
                  alignItems: "center",
                  gap: 5,
                  fontSize: 12,
                  paddingBottom: 6,
                  cursor: "pointer",
                }}
                title="FIFO queue-ahead fill modeling for passive resting limit orders"
              >
                <input
                  type="checkbox"
                  checked={fifoQueue}
                  onChange={(e) => setFifoQueue(e.target.checked)}
                />
                FIFO Queue
              </label>
            </>
          )}

          <div className="form-row" style={{ width: 100 }}>
            <label>Ref Price</label>
            <input
              type="number"
              value={startPx}
              onChange={(e) => setStartPx(Number(e.target.value))}
            />
          </div>

          <button
            className={venue === "ibkr_live" ? "btn-danger" : "btn-primary"}
            disabled={deployDisabled}
            onClick={() => void handleDeploy()}
          >
            <IconPlay size={13} />{" "}
            {venue === "ibkr_live"
              ? "Deploy IBKR LIVE Session"
              : venue === "ibkr_paper"
                ? "Deploy IBKR Paper Session"
                : "Deploy Paper Session"}
          </button>

          {sessions.length > 0 && (
            <div className="form-row" style={{ marginLeft: "auto", minWidth: 220 }}>
              <label>Active Sessions</label>
              <select
                value={activeId}
                onChange={(e) => {
                  setActiveId(e.target.value);
                  const found = sessions.find((s) => s.id === e.target.value);
                  if (found) {
                    setLive(found);
                    setRiskDraft(found.risk_config);
                  }
                }}
              >
                {sessions.map((s) => (
                  <option key={s.id} value={s.id}>
                    {s.running ? "● " : "○ "}
                    [{fmtExecutionVenue(s.execution_venue).label}] {s.project_name} · {s.symbol}
                  </option>
                ))}
              </select>
            </div>
          )}
        </div>

        {/* Native Rust IBKR TWS / IB Gateway Socket Configuration Drawer */}
        {isIbkrVenue && (
          <div
            style={{
              padding: 12,
              borderRadius: 8,
              border:
                venue === "ibkr_live"
                  ? "1px solid var(--bad)"
                  : "1px solid var(--border)",
              background: "var(--panel)",
              display: "flex",
              flexDirection: "column",
              gap: 10,
            }}
          >
            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                alignItems: "center",
                flexWrap: "wrap",
                gap: 8,
              }}
            >
              <div style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                <span className={`badge ${venue === "ibkr_live" ? "badge-bad" : "badge-python"}`}>
                  {venue === "ibkr_live" ? "IBKR LIVE REAL-MONEY" : "IBKR PAPER (DU* ISOLATED)"}
                </span>
                <span style={{ fontWeight: 600, fontSize: 12.5 }}>
                  Native Rust TWS / IB Gateway Socket Protocol (v157..176)
                </span>
                <span className="muted" style={{ fontSize: 11.5 }}>
                  Port Presets:
                </span>
                {venue === "ibkr_paper" ? (
                  <>
                    <button
                      type="button"
                      className="btn-sm"
                      onClick={() => setIbkrCfg({ ...ibkrCfg, port: 7497 })}
                    >
                      7497 (TWS Paper)
                    </button>
                    <button
                      type="button"
                      className="btn-sm"
                      onClick={() => setIbkrCfg({ ...ibkrCfg, port: 4002 })}
                    >
                      4002 (Gateway Paper)
                    </button>
                  </>
                ) : (
                  <>
                    <button
                      type="button"
                      className="btn-sm"
                      onClick={() => setIbkrCfg({ ...ibkrCfg, port: 7496 })}
                    >
                      7496 (TWS Live)
                    </button>
                    <button
                      type="button"
                      className="btn-sm"
                      onClick={() => setIbkrCfg({ ...ibkrCfg, port: 4001 })}
                    >
                      4001 (Gateway Live)
                    </button>
                  </>
                )}
              </div>

              <button
                type="button"
                className="btn-sm btn-accent"
                disabled={probing}
                onClick={() => void handleProbeIbkr()}
              >
                {probing ? "Probing TWS Socket..." : "Test TWS / Gateway Connection"}
              </button>
            </div>

            <div
              style={{
                display: "grid",
                gridTemplateColumns: "repeat(auto-fit, minmax(125px, 1fr))",
                gap: 8,
              }}
            >
              <div className="form-row">
                <label>Host</label>
                <input
                  value={ibkrCfg.host}
                  onChange={(e) => setIbkrCfg({ ...ibkrCfg, host: e.target.value })}
                />
              </div>
              <div className="form-row">
                <label>Socket Port</label>
                <input
                  type="number"
                  value={ibkrCfg.port}
                  onChange={(e) => setIbkrCfg({ ...ibkrCfg, port: Number(e.target.value) })}
                />
              </div>
              <div className="form-row">
                <label>Client ID</label>
                <input
                  type="number"
                  value={ibkrCfg.client_id}
                  onChange={(e) =>
                    setIbkrCfg({ ...ibkrCfg, client_id: Number(e.target.value) })
                  }
                />
              </div>
              <div className="form-row">
                <label>
                  {venue === "ibkr_live"
                    ? "Live Account ID (Required)"
                    : "Paper Account (Optional DU*)"}
                </label>
                <input
                  value={ibkrCfg.expected_account}
                  onChange={(e) =>
                    setIbkrCfg({ ...ibkrCfg, expected_account: e.target.value })
                  }
                  placeholder={venue === "ibkr_live" ? "U1234567" : "Auto-pick DU*"}
                />
              </div>
              <div className="form-row">
                <label>Security Type</label>
                <select
                  value={ibkrCfg.sec_type}
                  onChange={(e) => {
                    const st = e.target.value;
                    const ex =
                      st === "CASH"
                        ? "IDEALPRO"
                        : st === "CRYPTO"
                          ? "PAXOS"
                          : st === "FUT"
                            ? "CME"
                            : "SMART";
                    setIbkrCfg({ ...ibkrCfg, sec_type: st, exchange: ex });
                  }}
                >
                  <option value="STK">STK (Equities / ETFs)</option>
                  <option value="CASH">CASH (Forex IDEALPRO)</option>
                  <option value="FUT">FUT (Futures)</option>
                  <option value="CRYPTO">CRYPTO (PAXOS)</option>
                  <option value="CFD">CFD</option>
                </select>
              </div>
              <div className="form-row">
                <label>Exchange</label>
                <input
                  value={ibkrCfg.exchange}
                  onChange={(e) => setIbkrCfg({ ...ibkrCfg, exchange: e.target.value })}
                />
              </div>
              <div className="form-row">
                <label>Currency</label>
                <input
                  value={ibkrCfg.currency}
                  onChange={(e) => setIbkrCfg({ ...ibkrCfg, currency: e.target.value })}
                />
              </div>
              <div className="form-row">
                <label>Market Data Stream</label>
                <select
                  value={ibkrCfg.market_data_type}
                  onChange={(e) =>
                    setIbkrCfg({ ...ibkrCfg, market_data_type: Number(e.target.value) })
                  }
                >
                  <option value={3}>Live + Delayed Fallback (3)</option>
                  <option value={1}>Real-Time Subscription Only (1)</option>
                  <option value={4}>Delayed Frozen (4)</option>
                </select>
              </div>
            </div>

            <div style={{ display: "flex", gap: 18, flexWrap: "wrap", alignItems: "center", fontSize: 12 }}>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={ibkrCfg.outside_rth}
                  onChange={(e) =>
                    setIbkrCfg({ ...ibkrCfg, outside_rth: e.target.checked })
                  }
                />
                Allow trading outside Regular Trading Hours (Outside RTH)
              </label>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={ibkrCfg.global_cancel_on_kill_switch}
                  onChange={(e) =>
                    setIbkrCfg({
                      ...ibkrCfg,
                      global_cancel_on_kill_switch: e.target.checked,
                    })
                  }
                />
                Include IBKR Global Cancel on Emergency Kill Switch (also cancels manual TWS orders)
              </label>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={Boolean(ibkrCfg.tick_by_tick_hft)}
                  onChange={(e) =>
                    setIbkrCfg({
                      ...ibkrCfg,
                      tick_by_tick_hft: e.target.checked,
                    })
                  }
                />
                Enable IBKR Unfiltered Tick-by-Tick BidAsk HFT Stream (msg 97 / 99)
              </label>
            </div>

            {venue === "ibkr_live" && (
              <div
                style={{
                  padding: "8px 10px",
                  borderRadius: 6,
                  border: "1px solid var(--bad)",
                  background: "var(--bg-elevated)",
                  display: "flex",
                  alignItems: "center",
                  gap: 8,
                  fontSize: 12,
                }}
              >
                <input
                  type="checkbox"
                  id="arm-ibkr-live-checkbox"
                  checked={ibkrCfg.arm_live_trading}
                  onChange={(e) =>
                    setIbkrCfg({ ...ibkrCfg, arm_live_trading: e.target.checked })
                  }
                />
                <label htmlFor="arm-ibkr-live-checkbox" style={{ fontWeight: 600, cursor: "pointer" }}>
                  ARM LIVE REAL-MONEY EXECUTION: I confirm TWS/IB Gateway is logged into live account{" "}
                  <code className="mono">{ibkrCfg.expected_account.trim() || "UXXXXXXX"}</code> and Pre-Trade Risk Gate limits are verified.
                </label>
              </div>
            )}

            {ibkrProbe && (
              <div
                style={{
                  padding: "8px 10px",
                  borderRadius: 6,
                  border: "1px solid var(--ok)",
                  background: "var(--bg-elevated)",
                  fontSize: 12,
                }}
              >
                <span className="num-pos" style={{ fontWeight: 700 }}>
                  <IconCheck size={13} /> TWS Socket Verified:
                </span>{" "}
                Account <code className="mono">{ibkrProbe.verified_account}</code> · Server v
                {ibkrProbe.server_version} · NextOrderId{" "}
                <code className="mono">{ibkrProbe.next_valid_order_id}</code> · Handshake{" "}
                {ibkrProbe.latency_ms.toFixed(1)} ms
                {ibkrProbe.net_liquidation != null && (
                  <> · NetLiq <strong>{fmtUsd(ibkrProbe.net_liquidation)}</strong></>
                )}
                {ibkrProbe.total_cash != null && (
                  <> · Cash <strong>{fmtUsd(ibkrProbe.total_cash)}</strong></>
                )}
                {" · "}Positions: {ibkrProbe.positions.length} · Open Orders:{" "}
                {ibkrProbe.open_orders.length}
              </div>
            )}

            {ibkrProbeErr && (
              <div
                style={{
                  padding: "8px 10px",
                  borderRadius: 6,
                  border: "1px solid var(--warn)",
                  background: "var(--bg-elevated)",
                  fontSize: 12,
                }}
              >
                <strong>Socket Diagnostic:</strong> {ibkrProbeErr}
              </div>
            )}
          </div>
        )}
      </div>

      {!live ? (
        <div className="card muted" style={{ textAlign: "center", padding: 40 }}>
          Choose an Execution Venue above (Local Rust Paper Matcher, IBKR TWS Paper, or Armed IBKR Live) and click Deploy to start real-time execution &amp; pre-trade risk monitoring
        </div>
      ) : (
        <>
          <div className="kpi-grid" style={{ marginBottom: 14 }}>
            <div className="kpi-box">
              <div className="kpi-label">Venue / Symbol</div>
              <div className="kpi-val" style={{ fontSize: 14 }}>
                <span
                  className={`badge ${
                    live.running ? liveVenueBadge.badgeClass : "badge-muted"
                  }`}
                >
                  {live.running ? liveVenueBadge.label : "STOPPED"}
                </span>{" "}
                {live.symbol}
              </div>
              <div className="kpi-sub">
                {live.broker_account
                  ? `${live.broker_account} · ${live.broker_endpoint ?? ""}`
                  : `${live.project_name} (${live.language.toUpperCase()})`}
              </div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Total Equity</div>
              <div className="kpi-val">{fmtUsd(live.portfolio.equity)}</div>
              <div className="kpi-sub">Cash {fmtUsd(live.portfolio.cash)}</div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Unrealized + Realized PnL</div>
              <div
                className={`kpi-val ${
                  live.portfolio.unrealized_pnl + live.portfolio.realized_pnl >= 0
                    ? "num-pos"
                    : "num-neg"
                }`}
              >
                {fmtUsd(live.portfolio.unrealized_pnl + live.portfolio.realized_pnl)}
              </div>
              <div
                className={`kpi-sub ${
                  live.portfolio.total_fees < 0 ? "num-pos" : ""
                }`}
              >
                {live.portfolio.total_fees < 0
                  ? `Rebates +${fmtUsd(Math.abs(live.portfolio.total_fees))}`
                  : `Fees ${fmtUsd(live.portfolio.total_fees)}`}
              </div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">Last Price / Spread</div>
              <div className="kpi-val">
                {live.last_tick ? live.last_tick.price.toFixed(2) : "—"}
              </div>
              <div className="kpi-sub">
                {live.last_tick
                  ? `Spread ${(
                      ((live.last_tick.ask - live.last_tick.bid) / live.last_tick.price) *
                      10000
                    ).toFixed(2)} bps`
                  : "Waiting for market stream..."}
              </div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">
                <IconZap size={11} /> Tick-to-Decision Latency
              </div>
              <div className="kpi-val num-pos">{fmtLatencyUs(live.latency.p50_us)}</div>
              <div className="kpi-sub">
                P99 {fmtLatencyUs(live.latency.p99_us)} ·{" "}
                {live.ticks_processed.toLocaleString()} ticks
              </div>
            </div>
          </div>

          <div style={{ marginBottom: 10 }}>
            <CurrencyBreakdown
              baseCurrency={live.portfolio.base_currency}
              cashBalances={live.portfolio.cash_balances}
              equity={live.portfolio.equity}
              dividendCash={live.portfolio.total_dividend_cash}
              fundingCash={live.portfolio.total_funding_cash}
              carryCost={live.portfolio.total_carry_cost}
            />
          </div>

          <div
            data-testid="live-tail-risk-strip"
            style={{
              display: "flex",
              gap: 10,
              flexWrap: "wrap",
              alignItems: "center",
              marginBottom: 10,
              fontSize: 11.5,
            }}
          >
            <span className="badge badge-muted mono">
              VaR 95%: {(live.portfolio.var_95_pct ?? 0).toFixed(2)}%
            </span>
            <span className="badge badge-warn mono">
              VaR 99%: {(live.portfolio.var_99_pct ?? 0).toFixed(2)}%
            </span>
            <span className="badge badge-bad mono">
              CVaR 99%: {(live.portfolio.cvar_99_pct ?? 0).toFixed(2)}%
            </span>
            <span className="badge badge-python mono">
              Portfolio β: {(live.portfolio.portfolio_beta ?? 0).toFixed(2)}
            </span>
          </div>

          {live.microstructure && (
            <div
              className="card"
              style={{
                marginBottom: 14,
                padding: "9px 12px",
                display: "flex",
                flexWrap: "wrap",
                gap: 16,
                alignItems: "center",
                justifyContent: "space-between",
                fontSize: 12,
              }}
            >
              <span style={{ fontWeight: 700, display: "inline-flex", alignItems: "center", gap: 6 }}>
                <IconZap size={13} /> Live HFT Microstructure Telemetry
              </span>
              <span className="mono">
                Microprice <strong>{live.microstructure.microprice.toFixed(2)}</strong> (
                <span
                  className={
                    live.microstructure.microprice_div_bps >= 0 ? "num-pos" : "num-neg"
                  }
                >
                  {live.microstructure.microprice_div_bps >= 0 ? "+" : ""}
                  {live.microstructure.microprice_div_bps.toFixed(3)} bps
                </span>
                )
              </span>
              <span className="mono">
                OBI L1/L5{" "}
                <strong className={live.microstructure.obi_l1 >= 0 ? "num-pos" : "num-neg"}>
                  {live.microstructure.obi_l1 >= 0 ? "+" : ""}
                  {live.microstructure.obi_l1.toFixed(2)}
                </strong>{" "}
                / {live.microstructure.obi_l5.toFixed(2)}
              </span>
              <span className="mono">
                OFI Z{" "}
                <strong className={live.microstructure.ofi_zscore >= 0 ? "num-pos" : "num-neg"}>
                  {live.microstructure.ofi_zscore >= 0 ? "+" : ""}
                  {live.microstructure.ofi_zscore.toFixed(2)}
                </strong>
              </span>
              <span className="mono">
                VPIN{" "}
                <strong
                  className={live.microstructure.vpin >= 0.65 ? "num-neg" : "num-pos"}
                >
                  {live.microstructure.vpin.toFixed(3)}
                </strong>
              </span>
              <span className="mono muted">
                Rate {live.microstructure.tick_rate_hz.toFixed(1)} Hz · Vol{" "}
                {live.microstructure.realized_vol_bps.toFixed(2)} bps
              </span>
            </div>
          )}

          <div className="card" style={{ marginBottom: 14 }}>
            <div className="card-title">
              <span>Live Streaming Mid-Price (Left Axis) &amp; Portfolio Equity (Right Axis)</span>
              <span className="mono muted">{liveHistory.length} samples</span>
            </div>
            <LivePaperMiniChart history={liveHistory} height={175} />
          </div>

          <div
            style={{
              display: "grid",
              gridTemplateColumns: "repeat(auto-fit, minmax(290px, 1fr))",
              gap: 12,
              marginBottom: 14,
            }}
          >
            <div className="card">
              <div className="card-title">
                <span>OrderBook Depth ({live.symbol})</span>
                <span className="mono muted">
                  {live.feed_source === "ibkr_tws"
                    ? "IBKR TWS L1 Stream"
                    : `${live.tick_interval_ms}ms cadence`}
                </span>
              </div>
              {live.orderbook ? (
                <div>
                  {[...live.orderbook.asks].reverse().map((lvl, idx) => (
                    <div className="ob-row ob-ask" key={`a-${idx}`}>
                      <div
                        className="ob-bar"
                        style={{ width: `${(lvl.size / maxBookSize) * 100}%` }}
                      />
                      <span className="num-neg">{lvl.price.toFixed(2)}</span>
                      <span style={{ textAlign: "right" }}>{lvl.size.toFixed(3)}</span>
                    </div>
                  ))}
                  <div
                    className="mono"
                    style={{
                      textAlign: "center",
                      padding: "4px 0",
                      margin: "4px 0",
                      borderTop: "1px solid var(--border)",
                      borderBottom: "1px solid var(--border)",
                      fontWeight: 700,
                    }}
                  >
                    LAST {live.last_tick?.price.toFixed(2) ?? "—"}
                  </div>
                  {live.orderbook.bids.map((lvl, idx) => (
                    <div className="ob-row ob-bid" key={`b-${idx}`}>
                      <div
                        className="ob-bar"
                        style={{ width: `${(lvl.size / maxBookSize) * 100}%` }}
                      />
                      <span className="num-pos">{lvl.price.toFixed(2)}</span>
                      <span style={{ textAlign: "right" }}>{lvl.size.toFixed(3)}</span>
                    </div>
                  ))}
                </div>
              ) : (
                <div className="muted">Waiting for market quotes...</div>
              )}
            </div>

            {/* Order Ticket */}
            <div className="card" style={{ display: "flex", flexDirection: "column", gap: 7 }}>
              <div className="card-title">Manual Order Ticket (Market / Limit / Stop-Limit / Trailing / Bracket)</div>
              <div className="grid-2">
                <button
                  className={ordSide === "buy" ? "btn-ok" : ""}
                  onClick={() => setOrdSide("buy")}
                >
                  BUY
                </button>
                <button
                  className={ordSide === "sell" ? "btn-danger" : ""}
                  onClick={() => setOrdSide("sell")}
                >
                  SELL
                </button>
              </div>
              <div className="grid-3">
                <div className="form-row">
                  <label>Symbol</label>
                  <input
                    list="paper-session-symbols"
                    value={ordSymbol}
                    onChange={(e) => setOrdSymbol(e.target.value.toUpperCase())}
                    placeholder={live.symbol}
                    aria-label="Order Symbol"
                  />
                  <datalist id="paper-session-symbols">
                    {sessionSymbols.map((sym) => (
                      <option key={sym} value={sym} />
                    ))}
                  </datalist>
                </div>
                <div className="form-row">
                  <label>Order Type</label>
                  <select
                    value={ordType}
                    onChange={(e) =>
                      setOrdType(
                        e.target.value as
                          | "market"
                          | "limit"
                          | "stop"
                          | "stop_limit"
                          | "trailing_stop"
                      )
                    }
                  >
                    <option value="market">Market</option>
                    <option value="limit">Limit</option>
                    <option value="stop">Stop Trigger</option>
                    <option value="stop_limit">Stop-Limit</option>
                    <option value="trailing_stop">Trailing Stop</option>
                  </select>
                </div>
                <div className="form-row">
                  <label>Quantity</label>
                  <input
                    type="number"
                    step="0.05"
                    value={ordQty}
                    onChange={(e) => setOrdQty(Number(e.target.value))}
                  />
                </div>
              </div>
              {ordType === "limit" && (
                <div className="form-row">
                  <label>Limit Price</label>
                  <input
                    type="number"
                    step="0.01"
                    value={ordPrice}
                    onChange={(e) => setOrdPrice(e.target.value)}
                    placeholder={live.last_tick?.price.toFixed(2) ?? ""}
                  />
                </div>
              )}
              {ordType === "stop" && (
                <div className="form-row">
                  <label>Stop Price</label>
                  <input
                    type="number"
                    step="0.01"
                    value={ordStopPrice}
                    onChange={(e) => setOrdStopPrice(e.target.value)}
                    placeholder={live.last_tick?.price.toFixed(2) ?? ""}
                  />
                </div>
              )}
              {ordType === "stop_limit" && (
                <div className="grid-2">
                  <div className="form-row">
                    <label>Stop Trigger Price</label>
                    <input
                      type="number"
                      step="0.01"
                      value={ordStopPrice}
                      onChange={(e) => setOrdStopPrice(e.target.value)}
                      placeholder={live.last_tick?.price.toFixed(2) ?? ""}
                    />
                  </div>
                  <div className="form-row">
                    <label>Limit Execution Price</label>
                    <input
                      type="number"
                      step="0.01"
                      value={ordPrice}
                      onChange={(e) => setOrdPrice(e.target.value)}
                      placeholder={live.last_tick?.price.toFixed(2) ?? ""}
                    />
                  </div>
                </div>
              )}
              {ordType === "trailing_stop" && (
                <div className="form-row">
                  <label>Trailing Distance (%)</label>
                  <input
                    type="number"
                    step="0.1"
                    value={trailPct}
                    onChange={(e) => setTrailPct(e.target.value)}
                  />
                </div>
              )}
              {(ordType === "market" || ordType === "limit") && (
                <div className="grid-2">
                  <div className="form-row">
                    <label>Take-Profit TP (Optional OCO)</label>
                    <input
                      type="number"
                      value={bracketTp}
                      onChange={(e) => setBracketTp(e.target.value)}
                      placeholder="None"
                    />
                  </div>
                  <div className="form-row">
                    <label>Stop-Loss SL (Optional OCO)</label>
                    <input
                      type="number"
                      value={bracketSl}
                      onChange={(e) => setBracketSl(e.target.value)}
                      placeholder="None"
                    />
                  </div>
                </div>
              )}
              <div style={{ display: "flex", gap: 8, marginTop: "auto" }}>
                <button
                  className="btn-primary"
                  style={{ flex: 1 }}
                  onClick={() => void handleManualOrder()}
                >
                  Submit Order
                </button>
                <button
                  onClick={() =>
                    api
                      .paperCancelAll(live.id)
                      .then(() =>
                        notify(
                          live.execution_venue && live.execution_venue !== "local_paper"
                            ? "Cancelled all QuantLab-owned open IBKR orders"
                            : "Cancelled all open resting orders",
                          "info"
                        )
                      )
                      .catch((e: Error) => notify(e.message, "err"))
                  }
                >
                  {live.execution_venue && live.execution_venue !== "local_paper"
                    ? "Cancel Own"
                    : "Cancel All"}
                </button>
              </div>
            </div>

            {/* Pre-Trade Risk Gate */}
            <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
              <div className="card-title">Pre-Trade Risk Gate (Hot-Reload)</div>
              {riskDraft && (
                <>
                  <div className="grid-2">
                    <div className="form-row">
                      <label>Max Order Qty</label>
                      <input
                        type="number"
                        value={riskDraft.max_order_qty}
                        onChange={(e) =>
                          setRiskDraft({
                            ...riskDraft,
                            max_order_qty: Number(e.target.value),
                          })
                        }
                      />
                    </div>
                    <div className="form-row">
                      <label>Max Order Notional ($)</label>
                      <input
                        type="number"
                        value={riskDraft.max_order_notional}
                        onChange={(e) =>
                          setRiskDraft({
                            ...riskDraft,
                            max_order_notional: Number(e.target.value),
                          })
                        }
                      />
                    </div>
                  </div>
                  <div className="grid-2">
                    <div className="form-row">
                      <label>Max Position Leverage (x)</label>
                      <input
                        type="number"
                        step="0.1"
                        value={riskDraft.max_position_weight}
                        onChange={(e) =>
                          setRiskDraft({
                            ...riskDraft,
                            max_position_weight: Number(e.target.value),
                          })
                        }
                      />
                    </div>
                    <div className="form-row">
                      <label>Max Drawdown Limit (%)</label>
                      <input
                        type="number"
                        value={riskDraft.max_drawdown_pct}
                        onChange={(e) =>
                          setRiskDraft({
                            ...riskDraft,
                            max_drawdown_pct: Number(e.target.value),
                          })
                        }
                      />
                    </div>
                  </div>
                  <button
                    className="btn-accent"
                    style={{ marginTop: "auto" }}
                    onClick={() => void handleSaveRisk()}
                  >
                    Apply Risk Thresholds
                  </button>
                </>
              )}
            </div>
          </div>

          <div className="grid-2">
            <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              <div className="card-title">
                <span>
                  Open Positions, Resting Orders ({live.open_orders.length}) &amp; Recent Fills
                </span>
              </div>

              {live.open_orders.length > 0 && (
                <div className="table-scroll">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Order ID</th>
                        <th>Type</th>
                        <th>Side</th>
                        <th>Qty</th>
                        <th>Limit/Stop</th>
                        <th>Tag / OCO</th>
                        <th></th>
                      </tr>
                    </thead>
                    <tbody>
                      {live.open_orders.map((o) => (
                        <tr key={o.id}>
                          <td className="mono">{o.id}</td>
                          <td className="mono">{o.order_type}</td>
                          <td>
                            <span
                              className={`badge ${
                                o.side === "buy" ? "badge-ok" : "badge-bad"
                              }`}
                            >
                              {o.side.toUpperCase()}
                            </span>
                          </td>
                          <td className="mono">{o.quantity.toFixed(4)}</td>
                          <td className="mono">
                            {(o.limit_price ?? o.stop_price ?? 0).toFixed(2)}
                          </td>
                          <td className="mono muted">{o.oco_group ?? o.tag ?? "—"}</td>
                          <td>
                            <button
                              className="btn-sm"
                              onClick={() =>
                                api
                                  .paperCancelOrder(live.id, o.id)
                                  .catch((e: Error) => notify(e.message, "err"))
                              }
                            >
                              Cancel
                            </button>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              <div className="table-scroll">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Symbol</th>
                      <th>Position</th>
                      <th>Avg Cost</th>
                      <th>Mark Price</th>
                      <th>Unrealized PnL</th>
                      <th></th>
                    </tr>
                  </thead>
                  <tbody>
                    {Object.values(live.portfolio.positions).length === 0 ? (
                      <tr>
                        <td colSpan={6} className="muted" style={{ textAlign: "center" }}>
                          Flat — no open positions
                        </td>
                      </tr>
                    ) : (
                      Object.values(live.portfolio.positions).map((pos) => (
                        <tr key={pos.symbol}>
                          <td className="mono">{pos.symbol}</td>
                          <td className="mono">{pos.quantity.toFixed(4)}</td>
                          <td className="mono">{pos.avg_cost.toFixed(2)}</td>
                          <td className="mono">{pos.market_price.toFixed(2)}</td>
                          <td className={pos.unrealized_pnl >= 0 ? "num-pos" : "num-neg"}>
                            {fmtUsd(pos.unrealized_pnl)}
                          </td>
                          <td>
                            <button
                              className="btn-sm btn-danger"
                              onClick={() => void handleFlattenPosition(pos)}
                              disabled={!live.running || live.kill_switch_active}
                            >
                              Flatten
                            </button>
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>

              <div style={{ maxHeight: 190, overflow: "auto" }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Time</th>
                      <th>Side</th>
                      <th>Qty</th>
                      <th>Fill Price</th>
                      <th>Fee</th>
                      <th>Realized PnL</th>
                    </tr>
                  </thead>
                  <tbody>
                    {live.recent_fills.slice(0, 25).map((f) => (
                      <tr key={f.fill_id}>
                        <td className="mono muted">{fmtTimeShort(f.ts_ns)}</td>
                        <td>
                          <span
                            className={`badge ${
                              f.side === "buy" ? "badge-ok" : "badge-bad"
                            }`}
                          >
                            {f.side.toUpperCase()}
                          </span>
                        </td>
                        <td className="mono">{f.quantity.toFixed(4)}</td>
                        <td className="mono">{f.price.toFixed(2)}</td>
                        <td className="mono muted">{fmtUsd(f.fee)}</td>
                        <td className={f.realized_pnl >= 0 ? "num-pos" : "num-neg"}>
                          {f.realized_pnl === 0 ? "—" : fmtUsd(f.realized_pnl)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>

            <GreeksStrip
              greeks={live.portfolio.portfolio_greeks}
              stressMarginReq={live.portfolio.stress_margin_req}
            />

            <AlgoOrdersPanel
              algos={live.algo_orders}
              onCancel={async (parentId) => {
                try {
                  await api.paperCancelAlgo(live.id, parentId);
                } catch (err) {
                  notify(err instanceof Error ? err.message : String(err), "err");
                }
              }}
            />

            <div className="card">
              <div className="card-title">Live Strategy, Broker OMS &amp; Risk Event Console</div>
              <div className="console-box" style={{ maxHeight: 350 }}>
                {live.logs.slice(-80).map((l, idx) => (
                  <div className="log-line" key={idx}>
                    <span className="muted">{fmtTimeShort(l.ts_ns)}</span>
                    <span className={`log-${l.level}`}>{l.level}</span>
                    <span>{l.message}</span>
                  </div>
                ))}
              </div>
            </div>
          </div>
        </>
      )}

      <ModalDialog
        open={confirmDeleteOpen}
        title="Delete stopped session?"
        description={
          live
            ? `Remove stopped session "${live.project_name} (${live.symbol})" from active workstation memory?`
            : undefined
        }
        confirmLabel="Delete Session"
        danger
        onConfirm={() => void handleDeleteSession()}
        onCancel={() => setConfirmDeleteOpen(false)}
      />
    </div>
  );
}
