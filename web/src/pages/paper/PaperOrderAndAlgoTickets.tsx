import React, { useState } from "react";
import {
  api,
  fmtTimeShort,
  fmtUsd,
  type AlgoOrderParamsDto,
  type PaperSessionSnapshot,
  type Position,
  type RiskConfig,
} from "../../api";
import { useToast } from "../../components/Toast";

interface PaperOrderAndAlgoTicketsProps {
  live: PaperSessionSnapshot;
  sessionSymbols: string[];
  riskDraft: RiskConfig | null;
  setRiskDraft: React.Dispatch<React.SetStateAction<RiskConfig | null>>;
  onSaveRisk: () => void | Promise<void>;
  onFlattenPosition: (pos: Position) => void | Promise<void>;
}

export const PaperOrderAndAlgoTickets: React.FC<PaperOrderAndAlgoTicketsProps> = ({
  live,
  sessionSymbols,
  riskDraft,
  setRiskDraft,
  onSaveRisk,
  onFlattenPosition,
}) => {
  const { notify } = useToast();
  const primarySym =
    live.symbol
      .split(",")
      .map((s) => s.trim())
      .find(Boolean) ?? live.symbol;

  const [ordSymbol, setOrdSymbol] = useState(primarySym);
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

  // Execution Algo Ticket (Almgren-Chriss IS / TWAP / VWAP / POV / Iceberg)
  const [algoKind, setAlgoKind] = useState<
    "implementation_shortfall" | "twap" | "vwap" | "pov" | "iceberg"
  >("implementation_shortfall");
  const [algoSide, setAlgoSide] = useState<"buy" | "sell">("buy");
  const [algoQty, setAlgoQty] = useState<number>(10);
  const [algoDurationSecs, setAlgoDurationSecs] = useState<number>(120);
  const [algoSlices, setAlgoSlices] = useState<number>(6);
  const [isRiskAversion, setIsRiskAversion] = useState<number>(0.65);
  const [isTempImpactBps, setIsTempImpactBps] = useState<number>(8);
  const [isAdaptive, setIsAdaptive] = useState<boolean>(true);
  const [povRate, setPovRate] = useState<number>(0.1);
  const [icebergDisplayQty, setIcebergDisplayQty] = useState<number>(2);

  const maxBookSize = Math.max(
    1,
    ...(live.orderbook?.bids.map((b) => b.size) ?? []),
    ...(live.orderbook?.asks.map((a) => a.size) ?? [])
  );

  const handleManualOrder = async () => {
    try {
      const targetSymbol = (ordSymbol.trim() || primarySym).toUpperCase();
      const limitPx = ordPrice.trim() ? Number(ordPrice) : null;
      const stopPx = ordStopPrice.trim()
        ? Number(ordStopPrice)
        : ordPrice.trim()
          ? Number(ordPrice)
          : null;
      const tp = bracketTp.trim() ? Number(bracketTp) : null;
      const sl = bracketSl.trim() ? Number(bracketSl) : null;
      await api.paperManualOrder(live.id, {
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

  const handleSubmitAlgo = async () => {
    try {
      const targetSymbol = (ordSymbol.trim() || primarySym).toUpperCase();
      let params: AlgoOrderParamsDto;
      if (algoKind === "implementation_shortfall") {
        params = {
          algo: "implementation_shortfall",
          duration_secs: algoDurationSecs,
          slice_count: algoSlices,
          risk_aversion: isRiskAversion,
          temp_impact_bps: isTempImpactBps,
          perm_impact_bps: Number((isTempImpactBps * 0.35).toFixed(2)),
          adaptive_recompute: isAdaptive,
        };
      } else if (algoKind === "twap") {
        params = {
          algo: "twap",
          duration_secs: algoDurationSecs,
          slice_count: algoSlices,
          urgency: "midpoint_or_touch_peg",
        };
      } else if (algoKind === "vwap") {
        params = {
          algo: "vwap",
          duration_secs: algoDurationSecs,
          bucket_count: algoSlices,
          microstructure_tilt: true,
        };
      } else if (algoKind === "pov") {
        params = {
          algo: "pov",
          participation_rate: povRate,
        };
      } else {
        params = {
          algo: "iceberg",
          display_qty: icebergDisplayQty,
          prefer_venue_native: true,
        };
      }
      await api.paperSubmitAlgo(live.id, {
        symbol: targetSymbol,
        side: algoSide,
        total_quantity: algoQty,
        limit_price: ordPrice.trim() ? Number(ordPrice) : null,
        params,
        tag: "workstation_algo_ticket",
      });
      notify(`Submitted ${algoKind.toUpperCase()} parent execution algo for ${targetSymbol}`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  return (
    <>
      <div
        style={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fit, minmax(280px, 1fr))",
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
                  <div className="ob-bar" style={{ width: `${(lvl.size / maxBookSize) * 100}%` }} />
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
                  <div className="ob-bar" style={{ width: `${(lvl.size / maxBookSize) * 100}%` }} />
                  <span className="num-pos">{lvl.price.toFixed(2)}</span>
                  <span style={{ textAlign: "right" }}>{lvl.size.toFixed(3)}</span>
                </div>
              ))}
            </div>
          ) : (
            <div className="muted">Waiting for market quotes...</div>
          )}
        </div>

        {/* Manual Order Ticket */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 7 }}>
          <div className="card-title">Manual Order Ticket (Market / Limit / Stop / Bracket)</div>
          <div className="grid-2">
            <button className={ordSide === "buy" ? "btn-ok" : ""} onClick={() => setOrdSide("buy")}>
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
                />
              </div>
              <div className="form-row">
                <label>Limit Execution Price</label>
                <input
                  type="number"
                  step="0.01"
                  value={ordPrice}
                  onChange={(e) => setOrdPrice(e.target.value)}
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
                  .then(() => notify("Cancelled all open orders", "info"))
                  .catch((e: Error) => notify(e.message, "err"))
              }
            >
              {live.execution_venue && live.execution_venue !== "local_paper"
                ? "Cancel Own"
                : "Cancel All"}
            </button>
          </div>
        </div>

        {/* Almgren-Chriss IS & Parent Execution Algo Ticket */}
        <div
          className="card"
          data-testid="almgren-chriss-algo-ticket"
          style={{ display: "flex", flexDirection: "column", gap: 7 }}
        >
          <div className="card-title">
            <span>Almgren-Chriss IS &amp; Execution Algo Ticket</span>
          </div>
          <div className="grid-3">
            <div className="form-row">
              <label>Algo Trajectory</label>
              <select
                aria-label="Algo Trajectory"
                value={algoKind}
                onChange={(e) =>
                  setAlgoKind(
                    e.target.value as
                      | "implementation_shortfall"
                      | "twap"
                      | "vwap"
                      | "pov"
                      | "iceberg"
                  )
                }
              >
                <option value="implementation_shortfall">Almgren-Chriss IS (sinh)</option>
                <option value="twap">TWAP Slicer</option>
                <option value="vwap">VWAP Curve</option>
                <option value="pov">POV Participation</option>
                <option value="iceberg">Iceberg Reserve</option>
              </select>
            </div>
            <div className="form-row">
              <label>Side</label>
              <select
                aria-label="Algo Side"
                value={algoSide}
                onChange={(e) => setAlgoSide(e.target.value as "buy" | "sell")}
              >
                <option value="buy">Buy</option>
                <option value="sell">Sell</option>
              </select>
            </div>
            <div className="form-row">
              <label>Total Qty</label>
              <input
                aria-label="Algo Total Qty"
                type="number"
                step="0.1"
                value={algoQty}
                onChange={(e) => setAlgoQty(Number(e.target.value))}
              />
            </div>
          </div>

          {(algoKind === "implementation_shortfall" ||
            algoKind === "twap" ||
            algoKind === "vwap") && (
            <div className="grid-2">
              <div className="form-row">
                <label>Duration (secs)</label>
                <input
                  aria-label="Algo Duration"
                  type="number"
                  min={5}
                  value={algoDurationSecs}
                  onChange={(e) => setAlgoDurationSecs(Number(e.target.value))}
                />
              </div>
              <div className="form-row">
                <label>Child Slices</label>
                <input
                  aria-label="Algo Slices"
                  type="number"
                  min={2}
                  max={100}
                  value={algoSlices}
                  onChange={(e) => setAlgoSlices(Number(e.target.value))}
                />
              </div>
            </div>
          )}

          {algoKind === "implementation_shortfall" && (
            <>
              <div className="grid-2">
                <div className="form-row">
                  <label>Risk Aversion Lambda</label>
                  <input
                    aria-label="IS Risk Aversion"
                    type="number"
                    step="0.05"
                    min={0.01}
                    max={5}
                    value={isRiskAversion}
                    onChange={(e) => setIsRiskAversion(Number(e.target.value))}
                  />
                </div>
                <div className="form-row">
                  <label>Temp Impact (bps)</label>
                  <input
                    aria-label="IS Temp Impact"
                    type="number"
                    step="0.5"
                    min={0.5}
                    value={isTempImpactBps}
                    onChange={(e) => setIsTempImpactBps(Number(e.target.value))}
                  />
                </div>
              </div>
              <label style={{ fontSize: 11.5, display: "inline-flex", gap: 6, alignItems: "center" }}>
                <input
                  type="checkbox"
                  checked={isAdaptive}
                  onChange={(e) => setIsAdaptive(e.target.checked)}
                />
                Adaptive Realized-Vol &amp; VPIN Trajectory Recompute
              </label>
            </>
          )}

          {algoKind === "pov" && (
            <div className="form-row">
              <label>Target Market Participation Rate (0..0.5)</label>
              <input
                type="number"
                step="0.02"
                min={0.01}
                max={0.5}
                value={povRate}
                onChange={(e) => setPovRate(Number(e.target.value))}
              />
            </div>
          )}

          {algoKind === "iceberg" && (
            <div className="form-row">
              <label>Visible Peak Display Qty</label>
              <input
                type="number"
                step="0.1"
                value={icebergDisplayQty}
                onChange={(e) => setIcebergDisplayQty(Number(e.target.value))}
              />
            </div>
          )}

          <button
            type="button"
            className="btn-accent"
            style={{ marginTop: "auto" }}
            onClick={() => void handleSubmitAlgo()}
          >
            Launch Parent Execution Algo
          </button>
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
                      setRiskDraft({ ...riskDraft, max_order_qty: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Order Notional ($)</label>
                  <input
                    type="number"
                    value={riskDraft.max_order_notional}
                    onChange={(e) =>
                      setRiskDraft({ ...riskDraft, max_order_notional: Number(e.target.value) })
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
                      setRiskDraft({ ...riskDraft, max_position_weight: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Drawdown Limit (%)</label>
                  <input
                    type="number"
                    value={riskDraft.max_drawdown_pct}
                    onChange={(e) =>
                      setRiskDraft({ ...riskDraft, max_drawdown_pct: Number(e.target.value) })
                    }
                  />
                </div>
              </div>
              <div className="grid-2">
                <div className="form-row">
                  <label>Max Margin Util %</label>
                  <input
                    type="number"
                    value={riskDraft.max_margin_utilization_pct ?? 0}
                    onChange={(e) =>
                      setRiskDraft({
                        ...riskDraft,
                        max_margin_utilization_pct: Number(e.target.value),
                      })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Min Liq Distance %</label>
                  <input
                    type="number"
                    value={riskDraft.min_liquidation_distance_pct ?? 0}
                    onChange={(e) =>
                      setRiskDraft({
                        ...riskDraft,
                        min_liquidation_distance_pct: Number(e.target.value),
                      })
                    }
                  />
                </div>
              </div>
              <button
                className="btn-accent"
                style={{ marginTop: "auto" }}
                onClick={() => void onSaveRisk()}
              >
                Apply Risk Thresholds
              </button>
            </>
          )}
        </div>
      </div>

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
                      <span className={`badge ${o.side === "buy" ? "badge-ok" : "badge-bad"}`}>
                        {o.side.toUpperCase()}
                      </span>
                    </td>
                    <td className="mono">{o.quantity.toFixed(4)}</td>
                    <td className="mono">{(o.limit_price ?? o.stop_price ?? 0).toFixed(2)}</td>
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
                        onClick={() => void onFlattenPosition(pos)}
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
                    <span className={`badge ${f.side === "buy" ? "badge-ok" : "badge-bad"}`}>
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
    </>
  );
};
