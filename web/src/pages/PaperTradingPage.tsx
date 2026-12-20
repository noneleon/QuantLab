import { useEffect, useState } from "react";
import { useSearchParams } from "react-router-dom";

import {
  api,
  DEFAULT_EXECUTION,
  fmtLatencyUs,
  fmtTimeShort,
  fmtUsd,
  wsUrl,
  type PaperSessionSnapshot,
  type Position,
  type RiskConfig,
  type StrategyProject,
} from "../api";
import { LivePaperMiniChart } from "../components/Charts";
import { IconPlay, IconShield, IconZap } from "../components/Icons";
import { useToast } from "../components/Toast";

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

  const [projectId, setProjectId] = useState("");
  const [symbol, setSymbol] = useState("BTCUSDT");
  const [feedSource, setFeedSource] = useState<"simulated_tick" | "binance_ws">("simulated_tick");
  const [tickMs, setTickMs] = useState(50);
  const [startPx, setStartPx] = useState(68500);

  const [ordSide, setOrdSide] = useState<"buy" | "sell">("buy");
  const [ordType, setOrdType] = useState<
    "market" | "limit" | "stop" | "trailing_stop"
  >("market");
  const [ordQty, setOrdQty] = useState(0.2);
  const [ordPrice, setOrdPrice] = useState("");
  const [trailPct, setTrailPct] = useState("0.5");
  const [bracketTp, setBracketTp] = useState("");
  const [bracketSl, setBracketSl] = useState("");

  const [riskDraft, setRiskDraft] = useState<RiskConfig | null>(null);

  const refreshSessions = async () => {
    const [projs, sess] = await Promise.all([api.listProjects(), api.listPaperSessions()]);
    setProjects(projs);
    setSessions(sess);
    if (!projectId && projs[0]) setProjectId(projs[0].id);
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
    if (!activeId) return;
    setLiveHistory([]);
    let ws: WebSocket | null = null;
    try {
      ws = new WebSocket(wsUrl(`/ws/paper/${encodeURIComponent(activeId)}`));
      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(ev.data as string) as {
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
          // ignore
        }
      };
    } catch {
      // ignore
    }
    return () => ws?.close();
  }, [activeId]);

  const handleDeploy = async () => {
    if (!projectId) return;
    try {
      const validation = await api.validateProject(projectId);
      if (!validation.ok) {
        const msg = validation.diagnostics[0]?.message ?? "Strategy syntax validation failed";
        notify(`Cannot deploy paper session: ${msg}`, "err");
        return;
      }
      const proj = projects.find((p) => p.id === projectId);
      const snap = await api.deployPaper({
        project_id: projectId,
        symbol: symbol.trim().toUpperCase(),
        feed_source: feedSource,
        tick_interval_ms: tickMs,
        start_price: startPx,
        parameters: proj?.manifest.parameters ?? {},
        execution: DEFAULT_EXECUTION,
      });
      setActiveId(snap.id);
      setLive(snap);
      setLiveHistory([]);
      setRiskDraft(snap.risk_config);
      await refreshSessions();
      notify(`Deployed ${snap.project_name} to Live Paper Engine`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleStop = async () => {
    if (!activeId) return;
    try {
      await api.stopPaper(activeId);
      await refreshSessions();
      notify("Paper trading session stopped", "info");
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
          ? "EMERGENCY KILL SWITCH ARMED: All orders cancelled & all positions flattened!"
          : "Kill Switch disarmed — order submission resumed",
        next ? "err" : "ok"
      );
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const handleManualOrder = async () => {
    if (!activeId || !live) return;
    try {
      const px = ordPrice.trim() ? Number(ordPrice) : null;
      const tp = bracketTp.trim() ? Number(bracketTp) : null;
      const sl = bracketSl.trim() ? Number(bracketSl) : null;
      await api.paperManualOrder(activeId, {
        symbol: live.symbol,
        side: ordSide,
        order_type: ordType,
        quantity: ordQty,
        limit_price: ordType === "limit" ? px : null,
        stop_price: ordType === "stop" ? px : null,
        trailing_pct: ordType === "trailing_stop" ? Number(trailPct) : null,
        take_profit: tp,
        stop_loss: sl,
      });
      notify("Order routed to Pre-Trade Risk Gate & OMS", "ok");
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
      notify(`Submitted market flatten order for ${pos.symbol} (${Math.abs(pos.quantity).toFixed(4)})`, "ok");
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

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Live Millisecond Paper Trading &amp; Risk Console</h1>
          <div className="muted">
            Stream dynamic Rhai or Python strategies in real time with dual-axis telemetry, 5-level L2 OrderBook, Trailing/Bracket OCO tickets, per-position Flatten, and instant Kill Switch
          </div>
        </div>
        <div style={{ display: "flex", gap: 8 }}>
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
        </div>
      </div>

      {live?.kill_switch_active && (
        <div className="kill-banner" style={{ marginBottom: 12 }}>
          <span>KILL SWITCH ACTIVE: All resting orders cancelled, all positions flattened, and new order flow blocked!</span>
          <button className="btn-sm" onClick={() => void handleKillSwitch(false)}>
            Resume Trading
          </button>
        </div>
      )}

      <div className="card" style={{ marginBottom: 14 }}>
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap", alignItems: "flex-end" }}>
          <div className="form-row" style={{ minWidth: 190 }}>
            <label>Dynamic Strategy</label>
            <select value={projectId} onChange={(e) => setProjectId(e.target.value)}>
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
          <div className="form-row" style={{ minWidth: 210 }}>
            <label>Market Data Feed</label>
            <select
              value={feedSource}
              onChange={(e) =>
                setFeedSource(e.target.value as "simulated_tick" | "binance_ws")
              }
            >
              <option value="simulated_tick">Local Millisecond Sim Tick/L2</option>
              <option value="binance_ws">Binance Vision Live WebSocket</option>
            </select>
          </div>
          <div className="form-row" style={{ width: 96 }}>
            <label>Cadence (ms)</label>
            <input
              type="number"
              min={10}
              max={2000}
              value={tickMs}
              onChange={(e) => setTickMs(Number(e.target.value))}
            />
          </div>
          <div className="form-row" style={{ width: 100 }}>
            <label>Ref Price</label>
            <input
              type="number"
              value={startPx}
              onChange={(e) => setStartPx(Number(e.target.value))}
            />
          </div>
          <button className="btn-primary" onClick={() => void handleDeploy()}>
            <IconPlay size={13} /> Deploy Paper Session
          </button>

          {sessions.length > 0 && (
            <div className="form-row" style={{ marginLeft: "auto", minWidth: 210 }}>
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
                    {s.project_name} · {s.symbol}
                  </option>
                ))}
              </select>
            </div>
          )}
        </div>
      </div>

      {!live ? (
        <div className="card muted" style={{ textAlign: "center", padding: 40 }}>
          Select any dynamic strategy above and click &ldquo;Deploy Paper Session&rdquo; to launch live millisecond matching, L2 depth, and risk monitoring
        </div>
      ) : (
        <>
          <div className="kpi-grid" style={{ marginBottom: 14 }}>
            <div className="kpi-box">
              <div className="kpi-label">Status / Symbol</div>
              <div className="kpi-val" style={{ fontSize: 14 }}>
                <span className={`badge ${live.running ? "badge-ok" : "badge-muted"}`}>
                  {live.running ? "LIVE PAPER" : "STOPPED"}
                </span>{" "}
                {live.symbol}
              </div>
              <div className="kpi-sub">
                {live.project_name} ({live.language.toUpperCase()})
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
              <div className="kpi-sub">Fees {fmtUsd(live.portfolio.total_fees)}</div>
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
                  : "Waiting for feed..."}
              </div>
            </div>
            <div className="kpi-box">
              <div className="kpi-label">
                <IconZap size={11} /> Tick-to-Order Latency
              </div>
              <div className="kpi-val num-pos">{fmtLatencyUs(live.latency.p50_us)}</div>
              <div className="kpi-sub">
                P99 {fmtLatencyUs(live.latency.p99_us)} ·{" "}
                {live.ticks_processed.toLocaleString()} ticks
              </div>
            </div>
          </div>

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
                <span>L2 OrderBook Depth ({live.symbol})</span>
                <span className="mono muted">{live.tick_interval_ms}ms cadence</span>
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
                <div className="muted">Waiting for orderbook depth...</div>
              )}
            </div>

            {/* Order Ticket */}
            <div className="card" style={{ display: "flex", flexDirection: "column", gap: 7 }}>
              <div className="card-title">Manual Order Ticket (Market / Limit / Trailing / Bracket)</div>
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
              <div className="grid-2">
                <div className="form-row">
                  <label>Order Type</label>
                  <select
                    value={ordType}
                    onChange={(e) =>
                      setOrdType(
                        e.target.value as "market" | "limit" | "stop" | "trailing_stop"
                      )
                    }
                  >
                    <option value="market">Market</option>
                    <option value="limit">Limit</option>
                    <option value="stop">Stop Trigger</option>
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
              {(ordType === "limit" || ordType === "stop") && (
                <div className="form-row">
                  <label>{ordType === "limit" ? "Limit Price" : "Stop Price"}</label>
                  <input
                    type="number"
                    step="0.01"
                    value={ordPrice}
                    onChange={(e) => setOrdPrice(e.target.value)}
                    placeholder={live.last_tick?.price.toFixed(2) ?? ""}
                  />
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
                      .then(() => notify("Cancelled all open resting orders", "info"))
                      .catch((e: Error) => notify(e.message, "err"))
                  }
                >
                  Cancel All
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
                <span>Open Positions, Resting Orders ({live.open_orders.length}) &amp; Recent Fills</span>
              </div>

              {live.open_orders.length > 0 && (
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Type</th>
                      <th>Side</th>
                      <th>Qty</th>
                      <th>Limit/Stop</th>
                      <th>OCO Group</th>
                      <th></th>
                    </tr>
                  </thead>
                  <tbody>
                    {live.open_orders.map((o) => (
                      <tr key={o.id}>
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
                        <td className="mono muted">{o.oco_group ?? "—"}</td>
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
              )}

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

              <div style={{ maxHeight: 190, overflow: "auto" }}>
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Time</th>
                      <th>Side</th>
                      <th>Qty</th>
                      <th>Fill Price</th>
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
                        <td className={f.realized_pnl >= 0 ? "num-pos" : "num-neg"}>
                          {f.realized_pnl === 0 ? "—" : fmtUsd(f.realized_pnl)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>

            <div className="card">
              <div className="card-title">Live Strategy &amp; Risk Event Console</div>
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
    </div>
  );
}
