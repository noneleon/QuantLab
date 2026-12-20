import { useEffect, useState } from "react";

import {
  api,
  fmtAdapterStatus,
  type AdapterDescriptor,
  type HealthInfo,
  type RiskConfig,
} from "../api";
import { useToast } from "../components/Toast";

export function SettingsPage() {
  const { notify } = useToast();
  const [health, setHealth] = useState<HealthInfo | null>(null);
  const [adapters, setAdapters] = useState<AdapterDescriptor[]>([]);
  const [risk, setRisk] = useState<RiskConfig | null>(null);
  const [notice, setNotice] = useState("");

  useEffect(() => {
    Promise.all([api.health(), api.adapters(), api.getRiskDefaults()])
      .then(([h, a, r]) => {
        setHealth(h);
        setAdapters(a.adapters);
        setRisk(r);
      })
      .catch((e: Error) => notify(e.message, "err"));
  }, [notify]);

  const saveRisk = async () => {
    if (!risk) return;
    try {
      await api.putRiskDefaults(risk);
      setNotice("Global default pre-trade risk configuration persisted to SQLite.");
      notify("Global Pre-Trade Risk Gate defaults saved", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Engine Telemetry, Pluggable Adapters &amp; Global Risk Gate</h1>
          <div className="muted">
            Inspect Rust millisecond engine health, runtime workers, pluggable market data / broker adapters, and default pre-trade risk limits
          </div>
        </div>
      </div>

      {notice && <div className="card" style={{ color: "var(--ok)", marginBottom: 12 }}>{notice}</div>}

      {health && (
        <div className="kpi-grid" style={{ marginBottom: 14 }}>
          <div className="kpi-box">
            <div className="kpi-label">Engine Build</div>
            <div className="kpi-val" style={{ fontSize: 13 }}>{health.engine}</div>
            <div className="kpi-sub">{health.cpu_cores} CPU Cores (Rayon Ready)</div>
          </div>
          <div className="kpi-box">
            <div className="kpi-label">Rhai Embedded Runtime</div>
            <div className="kpi-val num-pos">ONLINE</div>
            <div className="kpi-sub">{health.runtimes.rhai.latency_class}</div>
          </div>
          <div className="kpi-box">
            <div className="kpi-label">Python QCAlgorithm Worker</div>
            <div className={`kpi-val ${health.runtimes.python.available ? "num-pos" : "num-neg"}`}>
              {health.runtimes.python.available ? "ONLINE" : "NOT DETECTED"}
            </div>
            <div className="kpi-sub">{health.runtimes.python.latency_class}</div>
          </div>
          <div className="kpi-box">
            <div className="kpi-label">Workspace Inventory</div>
            <div className="kpi-val">{health.counts.projects} Strategies</div>
            <div className="kpi-sub">
              {health.counts.datasets} Datasets · {health.counts.backtests} Backtests
            </div>
          </div>
        </div>
      )}

      <div className="grid-2">
        <div className="card">
          <div className="card-title">Pluggable Market Data &amp; Brokerage Adapters</div>
          <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
            {adapters.map((a) => {
              const st = fmtAdapterStatus(a.status);
              return (
                <div
                  key={a.id}
                  style={{
                    padding: 10,
                    borderRadius: 8,
                    border: "1px solid var(--border)",
                    background: "var(--panel)",
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 4 }}>
                    <strong>{a.name}</strong>
                    <span className={`badge ${st.badgeClass}`}>{st.label}</span>
                  </div>
                  <div className="muted" style={{ fontSize: 12, marginBottom: 4 }}>{a.description}</div>
                  <div className="mono muted" style={{ fontSize: 11 }}>
                    Latency: {a.latency_class} · Endpoint: {a.endpoint}
                  </div>
                </div>
              );
            })}
          </div>
        </div>

        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <div className="card-title">Global Default Pre-Trade Risk Gate</div>
          {risk && (
            <>
              <div className="form-row">
                <label>Max Single Order Quantity</label>
                <input
                  type="number"
                  value={risk.max_order_qty}
                  onChange={(e) => setRisk({ ...risk, max_order_qty: Number(e.target.value) })}
                />
              </div>
              <div className="form-row">
                <label>Max Single Order Notional ($)</label>
                <input
                  type="number"
                  value={risk.max_order_notional}
                  onChange={(e) => setRisk({ ...risk, max_order_notional: Number(e.target.value) })}
                />
              </div>
              <div className="form-row">
                <label>Max Position Weight / Leverage (x)</label>
                <input
                  type="number"
                  step="0.1"
                  value={risk.max_position_weight}
                  onChange={(e) => setRisk({ ...risk, max_position_weight: Number(e.target.value) })}
                />
              </div>
              <div className="form-row">
                <label>Max Drawdown Circuit Breaker (%)</label>
                <input
                  type="number"
                  value={risk.max_drawdown_pct}
                  onChange={(e) => setRisk({ ...risk, max_drawdown_pct: Number(e.target.value) })}
                />
              </div>
              <div className="form-row">
                <label>Fat-Finger Price Deviation Limit (bps)</label>
                <input
                  type="number"
                  value={risk.fat_finger_bps}
                  onChange={(e) => setRisk({ ...risk, fat_finger_bps: Number(e.target.value) })}
                />
              </div>
              <button className="btn-primary" onClick={() => void saveRisk()}>
                Save Global Risk Configuration
              </button>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
