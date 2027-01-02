import { useCallback, useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { AlgoOrdersPanel } from "../components/AlgoOrdersPanel";
import { LivePaperMiniChart } from "../components/Charts";
import { CurrencyBreakdown } from "../components/CurrencyBreakdown";
import { GreeksStrip } from "../components/GreeksStrip";
import { IconPlay, IconShield, IconTrash, IconZap } from "../components/Icons";
import { ModalDialog } from "../components/ModalDialog";
import { useToast } from "../components/Toast";
import { useReconnectingWebSocket } from "../hooks/useReconnectingWebSocket";

import {
  api,
  DEFAULT_EXECUTION,
  DEFAULT_IBKR_CONFIG,
  fmtExecutionVenue,
  fmtLatencyUs,
  fmtTimeShort,
  fmtUsd,
  type AutoHedgeMode,
  type BrokeragePreset,
  type CredentialProfileMeta,
  type ExecutionVenue,
  type IbkrConfig,
  type IbkrConnectionStatus,
  type LiveSessionRecord,
  type MarginModel,
  type MarketFeedSource,
  type PaperSessionSnapshot,
  type Position,
  type ReconciliationReport,
  type RiskConfig,
  type StrategyProject,
  type VenueBinding,
} from "../api";
import {
  IbkrSocketConfigDrawer,
  ReconciliationReportCard,
} from "./paper/IbkrAndReconcilePanels";
import { InstitutionalTelemetryBar } from "./paper/InstitutionalTelemetryBar";
import { PaperOrderAndAlgoTickets } from "./paper/PaperOrderAndAlgoTickets";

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

  const [projectId, setProjectId] = useState("");
  const [venue, setVenue] = useState<ExecutionVenue>("local_paper");
  const [symbol, setSymbol] = useState("BTCUSDT");
  const [feedSource, setFeedSource] = useState<MarketFeedSource>("simulated_tick");
  const [tickMs, setTickMs] = useState(50);
  const [startPx, setStartPx] = useState(68500);
  const [paperPreset, setPaperPreset] = useState<BrokeragePreset>("hft_maker_rebate");
  const [fifoQueue, setFifoQueue] = useState<boolean>(true);
  const [marginModel, setMarginModel] = useState<MarginModel>("reg_t_standard");
  const [autoHedgeMode, setAutoHedgeMode] = useState<AutoHedgeMode>("disabled");
  const [dmsTimeoutSecs, setDmsTimeoutSecs] = useState<number>(0);
  const [credentials, setCredentials] = useState<CredentialProfileMeta[]>([]);
  const [credentialProfile, setCredentialProfile] = useState<string>("");
  const [apiArmLive, setApiArmLive] = useState<boolean>(false);

  const [ibkrCfg, setIbkrCfg] = useState<IbkrConfig>(DEFAULT_IBKR_CONFIG);
  const [ibkrProbe, setIbkrProbe] = useState<IbkrConnectionStatus | null>(null);
  const [ibkrProbeErr, setIbkrProbeErr] = useState<string>("");
  const [probing, setProbing] = useState(false);

  const [riskDraft, setRiskDraft] = useState<RiskConfig | null>(null);
  const [persistedSessions, setPersistedSessions] = useState<LiveSessionRecord[]>([]);
  const [extraVenues, setExtraVenues] = useState<VenueBinding[]>([]);
  const [evAlias, setEvAlias] = useState("perp");
  const [evVenue, setEvVenue] = useState<ExecutionVenue>("binance_futures_testnet");
  const [evProfile, setEvProfile] = useState("");
  const [recordOptionChain, setRecordOptionChain] = useState(false);

  const handleReconcile = async () => {
    if (!activeId) return;
    setReconciling(true);
    try {
      const rep = await api.reconcilePaperSession(activeId);
      setReconcileReport(rep);
      notify(
        `Reconciled ${rep.ticks_replayed} live ticks (${rep.signal_match_rate_pct.toFixed(1)}% match).`,
        "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setReconciling(false);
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
              { ts_sec, price: snap.last_tick!.price, equity: snap.portfolio.equity },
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
    } else if (nextVenue === "deribit_testnet" || nextVenue === "deribit_live") {
      setMarginModel("crypto_unified_cross_margin");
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
      const primarySym = symbol.trim().toUpperCase();
      const snap = await api.deployPaper({
        project_id: projectId,
        symbol: primarySym,
        execution_venue: venue,
        feed_source: venue === "ibkr_paper" || venue === "ibkr_live" ? "ibkr_tws" : feedSource,
        tick_interval_ms: tickMs,
        start_price: startPx,
        parameters: proj?.manifest.parameters ?? {},
        execution: {
          ...DEFAULT_EXECUTION,
          brokerage_preset: venue === "local_paper" ? paperPreset : "interactive_brokers",
          queue_position_model: venue === "local_paper" ? fifoQueue : false,
          simulated_latency_us:
            venue === "local_paper" && paperPreset === "hft_maker_rebate" ? 25 : 0,
          margin_model: marginModel,
          cancel_on_disconnect_timeout_secs: dmsTimeoutSecs > 0 ? dmsTimeoutSecs : null,
          auto_hedge:
            autoHedgeMode !== "disabled"
              ? {
                  mode: autoHedgeMode,
                  hedge_symbol: primarySym.split(",")[0] ?? primarySym,
                }
              : undefined,
        },
        ibkr: effectiveIbkr,
        credential_profile: isApiBrokerVenue ? credentialProfile.trim() : null,
        arm_live_trading:
          venue === "ibkr_live"
            ? ibkrCfg.arm_live_trading
            : isApiLiveVenue
              ? apiArmLive
              : false,
        cancel_on_disconnect_timeout_secs: dmsTimeoutSecs > 0 ? dmsTimeoutSecs : null,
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

  const liveVenueBadge = fmtExecutionVenue(live?.execution_venue);
  const isIbkrVenue = venue === "ibkr_paper" || venue === "ibkr_live";
  const deployDisabled =
    venue === "ibkr_live" &&
    (!ibkrCfg.arm_live_trading || ibkrCfg.expected_account.trim().length === 0);

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Live Multi-Broker WS Execution, Cross-Margin &amp; Millisecond Paper OMS</h1>
          <div className="muted">
            Execute dynamic Rhai or Python QCAlgorithm strategies across Local Paper, IBKR TWS, Binance, Bybit, OKX, Deribit, and Alpaca with multiplexed WebSocket order entry, Dead-Man&apos;s-Switch, Portfolio/Unified Cross-Margin, and Pre-Trade Risk Gate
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
        <ReconciliationReportCard
          report={reconcileReport}
          onClose={() => setReconcileReport(null)}
        />
      )}

      {persistedSessions
        .filter(
          (p) =>
            (p.status === "crashed" || p.status === "paused") &&
            !sessions.some((s) => s.id === p.session_id && s.running)
        )
        .map((p) => (
          <div
            key={p.session_id}
            className="kill-banner"
            style={{
              marginBottom: 10,
              borderColor: "var(--warn)",
              background: "rgba(245, 158, 11, 0.12)",
            }}
          >
            <span>
              RECOVERABLE {p.status.toUpperCase()} SESSION:{" "}
              <span className="mono">{p.session_id.slice(0, 8)}</span> (updated {p.updated_at})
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
        <div
          style={{
            display: "flex",
            gap: 8,
            flexWrap: "wrap",
            alignItems: "center",
            fontSize: 11.5,
            borderBottom: "1px solid var(--border)",
            paddingBottom: 8,
          }}
        >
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
            <option value="deribit_testnet">Deribit Testnet</option>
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
            <span
              key={ev.alias}
              className="badge badge-rhai"
              style={{ display: "inline-flex", gap: 4, alignItems: "center" }}
            >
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
          <label
            style={{
              marginLeft: "auto",
              display: "inline-flex",
              alignItems: "center",
              gap: 4,
              fontSize: 11,
            }}
          >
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
                    .then(() =>
                      notify(`Started live OptionChain recorder for ${symbol.toUpperCase()}`, "ok")
                    )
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
          <div className="form-row" style={{ minWidth: 225 }}>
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
              <div className="form-row" style={{ minWidth: 180 }}>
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

          <div className="form-row" style={{ minWidth: 180 }}>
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

          <div className="form-row" style={{ width: 105 }}>
            <label>Symbol</label>
            <input value={symbol} onChange={(e) => setSymbol(e.target.value)} />
          </div>

          {!isIbkrVenue && (
            <>
              <div className="form-row" style={{ minWidth: 205 }}>
                <label>Market Data Feed</label>
                <select
                  value={feedSource}
                  onChange={(e) => setFeedSource(e.target.value as MarketFeedSource)}
                >
                  <option value="simulated_tick">Local Sub-ms/ms HFT Sim Tick + L2</option>
                  <option value="binance_hft_l2">Binance Vision HFT L2 (depth@100ms)</option>
                  <option value="binance_ws">Binance Vision L1 bookTicker WS</option>
                  <option value="bybit_ws">Bybit V5 Public WS (L2 + Ticker)</option>
                  <option value="okx_ws">OKX V5 Public WS (books + Ticker)</option>
                  <option value="deribit_ws">Deribit Public WS (L2 + Trades)</option>
                  <option value="alpaca_ws">Alpaca Markets WS (IEX Quotes + Trades)</option>
                </select>
              </div>
              <div className="form-row" style={{ width: 80 }}>
                <label>Cadence (ms)</label>
                <input
                  type="number"
                  min={1}
                  max={2000}
                  value={tickMs}
                  onChange={(e) => setTickMs(Number(e.target.value))}
                />
              </div>
              <div className="form-row" style={{ minWidth: 175 }}>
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

          <div className="form-row" style={{ minWidth: 165 }}>
            <label>Margin Model</label>
            <select
              aria-label="Paper Margin Model"
              value={marginModel}
              onChange={(e) => setMarginModel(e.target.value as MarginModel)}
            >
              <option value="reg_t_standard">Reg-T Standard</option>
              <option value="portfolio_margin_tims">Portfolio Margin (TIMS)</option>
              <option value="crypto_unified_cross_margin">Unified Cross-Margin</option>
            </select>
          </div>

          <div className="form-row" style={{ minWidth: 155 }}>
            <label>AutoHedger</label>
            <select
              aria-label="Paper AutoHedger Mode"
              value={autoHedgeMode}
              onChange={(e) => setAutoHedgeMode(e.target.value as AutoHedgeMode)}
            >
              <option value="disabled">Disabled</option>
              <option value="delta_neutral">Delta-Neutral</option>
              <option value="delta_gamma">Delta + Gamma</option>
              <option value="delta_vega">Delta + Vega</option>
              <option value="delta_gamma_vega">Delta + Gamma + Vega</option>
            </select>
          </div>

          <div className="form-row" style={{ width: 82 }}>
            <label>DMS (s)</label>
            <input
              aria-label="DMS Timeout Secs"
              type="number"
              min={0}
              max={300}
              value={dmsTimeoutSecs}
              onChange={(e) => setDmsTimeoutSecs(Number(e.target.value) || 0)}
            />
          </div>

          <div className="form-row" style={{ width: 92 }}>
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

        {isIbkrVenue && (
          <IbkrSocketConfigDrawer
            venue={venue}
            ibkrCfg={ibkrCfg}
            setIbkrCfg={setIbkrCfg}
            probing={probing}
            onProbe={() => void handleProbeIbkr()}
            ibkrProbe={ibkrProbe}
            ibkrProbeErr={ibkrProbeErr}
          />
        )}
      </div>

      {!live ? (
        <div className="card muted" style={{ textAlign: "center", padding: 40 }}>
          Choose an Execution Venue above and click Deploy to start real-time execution &amp; pre-trade risk monitoring
        </div>
      ) : (
        <>
          <div className="kpi-grid" style={{ marginBottom: 14 }}>
            <div className="kpi-box">
              <div className="kpi-label">Venue / Symbol</div>
              <div className="kpi-val" style={{ fontSize: 14 }}>
                <span className={`badge ${live.running ? liveVenueBadge.badgeClass : "badge-muted"}`}>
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
              <div className={`kpi-sub ${live.portfolio.total_fees < 0 ? "num-pos" : ""}`}>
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

          <InstitutionalTelemetryBar live={live} />

          <div className="card" style={{ marginBottom: 14 }}>
            <div className="card-title">
              <span>Live Streaming Mid-Price (Left Axis) &amp; Portfolio Equity (Right Axis)</span>
              <span className="mono muted">{liveHistory.length} samples</span>
            </div>
            <LivePaperMiniChart history={liveHistory} height={175} />
          </div>

          <PaperOrderAndAlgoTickets
            live={live}
            sessionSymbols={sessionSymbols}
            riskDraft={riskDraft}
            setRiskDraft={setRiskDraft}
            onSaveRisk={handleSaveRisk}
            onFlattenPosition={handleFlattenPosition}
          />

          <div className="grid-2" style={{ marginTop: 12 }}>
            <div>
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
            </div>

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
