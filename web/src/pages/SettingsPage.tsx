import { useEffect, useState } from "react";

import {
  api,
  DEFAULT_IBKR_CONFIG,
  fmtAdapterStatus,
  fmtUsd,
  type AdapterDescriptor,
  type AlertChannelKind,
  type AlertConfig,
  type CredentialProfileMeta,
  type HealthInfo,
  type IbkrConfig,
  type IbkrConnectionStatus,
  type RiskConfig,
} from "../api";
import { IconCheck } from "../components/Icons";
import { useToast } from "../components/Toast";
import {
  SettingsOpsAndDefaultsPanel,
  type GlobalExecDefaultsState,
} from "./settings/SettingsOpsAndDefaultsPanel";

export function SettingsPage() {
  const { notify } = useToast();
  const [health, setHealth] = useState<HealthInfo | null>(null);
  const [adapters, setAdapters] = useState<AdapterDescriptor[]>([]);
  const [risk, setRisk] = useState<RiskConfig | null>(null);
  const [ibkr, setIbkr] = useState<IbkrConfig>(DEFAULT_IBKR_CONFIG);
  const [probe, setProbe] = useState<IbkrConnectionStatus | null>(null);
  const [probeErr, setProbeErr] = useState("");
  const [probing, setProbing] = useState(false);
  const [notice, setNotice] = useState("");
  const [credentials, setCredentials] = useState<CredentialProfileMeta[]>([]);
  const [credId, setCredId] = useState("");
  const [credLabel, setCredLabel] = useState("");
  const [credProvider, setCredProvider] = useState("binance_spot");
  const [credTestnet, setCredTestnet] = useState(true);
  const [credHint, setCredHint] = useState("");
  const [credKey, setCredKey] = useState("");
  const [credSecret, setCredSecret] = useState("");
  const [credPassphrase, setCredPassphrase] = useState("");
  const [alertsCfg, setAlertsCfg] = useState<AlertConfig>({
    enabled: false,
    dedup_window_secs: 60,
    eod_summary_hour_utc: 21,
    channels: [],
  });
  const [alKind, setAlKind] = useState<AlertChannelKind>("webhook");
  const [alLabel, setAlLabel] = useState("");
  const [alProfileId, setAlProfileId] = useState("");
  const [alSecretUrlOrToken, setAlSecretUrlOrToken] = useState("");
  const [alChatId, setAlChatId] = useState("");
  const [execDefaults, setExecDefaults] = useState<GlobalExecDefaultsState>(() => {
    try {
      const raw = localStorage.getItem("quantlab.v34.exec_defaults");
      if (raw) return JSON.parse(raw);
    } catch {
      // ignore storage errors
    }
    return {
      exchange_calendar: "",
      fee_model: "standard",
      tax_lot_method: "average_cost",
      margin_model: "reg_t_standard",
      auto_hedge_mode: "disabled",
      enable_wash_sale_tracking: false,
      enable_drip: false,
    };
  });

  const saveExecDefaults = () => {
    try {
      localStorage.setItem("quantlab.v34.exec_defaults", JSON.stringify(execDefaults));
      notify("Saved global calendar, fee model, and tax-lot defaults for new IDE runs.", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const [schedulePolicy, setSchedulePolicy] = useState<{
    enabled: boolean;
    exchange_calendar: string;
    auto_reconcile_at_close: boolean;
    auto_start_minutes_before_open: number;
  }>({
    enabled: false,
    exchange_calendar: "nyse",
    auto_reconcile_at_close: true,
    auto_start_minutes_before_open: 15,
  });

  const saveSchedulePolicy = async () => {
    try {
      const saved = await api.putSchedulePolicy(schedulePolicy);
      setSchedulePolicy(saved);
      notify("Unattended session schedule policy saved to SQLite.", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  useEffect(() => {
    Promise.all([
      api.health(),
      api.adapters(),
      api.getRiskDefaults(),
      api.getIbkrDefaults().catch(() => DEFAULT_IBKR_CONFIG),
      api.listCredentials().catch(() => ({ profiles: [] })),
      api.getAlertSettings().catch(() => ({
        enabled: false,
        dedup_window_secs: 60,
        eod_summary_hour_utc: 21,
        channels: [],
      })),
      api.getSchedulePolicy().catch(() => null),
    ])
      .then(([h, a, r, ib, creds, al, sched]) => {
        setHealth(h);
        setAdapters(a.adapters);
        setRisk(r);
        setIbkr(ib);
        setCredentials(creds.profiles);
        setAlertsCfg(al);
        if (sched) setSchedulePolicy(sched);
      })
      .catch((e: Error) => notify(e.message, "err"));
  }, [notify]);

  const saveAlerts = async (next: AlertConfig) => {
    try {
      const saved = await api.putAlertSettings(next);
      setAlertsCfg(saved);
      notify("Multi-channel ops alerting configuration saved.", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const addAlertChannel = async () => {
    const pid = alProfileId.trim();
    const label = alLabel.trim() || `${alKind.toUpperCase()} Ops`;
    if (!pid || !alSecretUrlOrToken.trim()) {
      notify("Alert profile ID and webhook URL / bot token are required.", "err");
      return;
    }
    try {
      await api.upsertCredential({
        id: pid,
        label,
        provider: "alerting",
        is_testnet: false,
        webhook_url: alKind === "telegram" ? undefined : alSecretUrlOrToken.trim(),
        bot_token: alKind === "telegram" ? alSecretUrlOrToken.trim() : undefined,
      });
      const next: AlertConfig = {
        ...alertsCfg,
        enabled: true,
        channels: [
          ...alertsCfg.channels,
          {
            id: `${alKind}-${Date.now()}`,
            kind: alKind,
            label,
            enabled: true,
            secret_profile_id: pid,
            telegram_chat_id: alChatId.trim(),
          },
        ],
      };
      await saveAlerts(next);
      setAlSecretUrlOrToken("");
      setAlProfileId("");
      setAlLabel("");
      setAlChatId("");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const triggerTestAlert = async () => {
    try {
      const res = await api.sendTestAlert();
      const okCount = res.results.filter((r) => r.ok).length;
      notify(`Test alert dispatched: ${okCount}/${res.results.length} channel(s) succeeded.`, okCount === res.results.length ? "ok" : "err");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const saveCredentialProfile = async () => {
    if (!credId.trim() || !credLabel.trim()) {
      notify("Profile ID and label are required.", "err");
      return;
    }
    try {
      await api.upsertCredential({
        id: credId.trim(),
        label: credLabel.trim(),
        provider: credProvider,
        is_testnet: credTestnet,
        account_hint: credHint.trim(),
        api_key: credKey,
        api_secret: credSecret,
        passphrase: credPassphrase || undefined,
      });
      setCredKey("");
      setCredSecret("");
      setCredPassphrase("");
      setCredId("");
      setCredLabel("");
      setCredHint("");
      const updated = await api.listCredentials();
      setCredentials(updated.profiles);
      notify("Credentials stored securely in OS Keyring (never persisted in SQLite).", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const removeCredentialProfile = async (id: string) => {
    try {
      await api.deleteCredential(id);
      setCredentials((prev) => prev.filter((c) => c.id !== id));
      notify(`Deleted credential profile '${id}' from OS Keyring.`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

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

  const saveIbkr = async () => {
    try {
      const saved = await api.putIbkrDefaults(ibkr);
      setIbkr(saved);
      setNotice("Default IBKR TWS / IB Gateway socket parameters persisted to SQLite.");
      notify("IBKR TWS / Gateway defaults saved", "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    }
  };

  const runProbe = async () => {
    setProbing(true);
    setProbe(null);
    setProbeErr("");
    try {
      const res = await api.checkIbkrConnection(ibkr);
      setProbe(res);
      notify(
        `IBKR TWS/Gateway connected: ${res.verified_account} (Server v${res.server_version}, ${res.latency_ms.toFixed(1)}ms)`,
        "ok"
      );
    } catch (e) {
      const msg = (e as Error).message;
      setProbeErr(msg);
      notify(msg, "err");
    } finally {
      setProbing(false);
    }
  };

  return (
    <div className="page-pad">
      <div className="page-header">
        <div>
          <h1>Engine Telemetry, IBKR Broker Gateway &amp; Global Risk Gate</h1>
          <div className="muted">
            Inspect Rust millisecond engine health, configure native Interactive Brokers TWS / IB Gateway v157..176 TCP sockets, and enforce default pre-trade risk limits
          </div>
        </div>
      </div>

      {notice && (
        <div className="card" style={{ color: "var(--ok)", marginBottom: 12 }}>
          {notice}
        </div>
      )}

      {health && (
        <div className="kpi-grid" style={{ marginBottom: 14 }}>
          <div className="kpi-box">
            <div className="kpi-label">Engine Build</div>
            <div className="kpi-val" style={{ fontSize: 13 }}>
              {health.engine}
            </div>
            <div className="kpi-sub">{health.cpu_cores} CPU Cores (Rayon Ready)</div>
          </div>
          <div className="kpi-box">
            <div className="kpi-label">Rhai Embedded Runtime</div>
            <div className="kpi-val num-pos">ONLINE</div>
            <div className="kpi-sub">{health.runtimes.rhai.latency_class}</div>
          </div>
          <div className="kpi-box">
            <div className="kpi-label">Python QCAlgorithm Worker</div>
            <div
              className={`kpi-val ${
                health.runtimes.python.available ? "num-pos" : "num-neg"
              }`}
            >
              {health.runtimes.python.available ? "ONLINE" : "NOT DETECTED"}
            </div>
            <div className="kpi-sub">{health.runtimes.python.latency_class}</div>
          </div>
          <div className="kpi-box">
            <div className="kpi-label">Native IBKR Socket</div>
            <div className="kpi-val num-pos">READY</div>
            <div className="kpi-sub">
              {health.runtimes.ibkr_tws_socket?.protocol ?? "v157..176 native Rust TCP"}
            </div>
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

      <div className="card" style={{ marginBottom: 14, display: "flex", flexDirection: "column", gap: 10 }}>
        <div className="card-title">
          <span>Interactive Brokers TWS / IB Gateway Socket Defaults &amp; Live Diagnostic</span>
          <div style={{ display: "flex", gap: 6, flexWrap: "wrap" }}>
            <button
              type="button"
              className="btn-sm"
              onClick={() => setIbkr({ ...ibkr, mode: "paper", port: 7497, arm_live_trading: false })}
            >
              Preset: TWS Paper (7497)
            </button>
            <button
              type="button"
              className="btn-sm"
              onClick={() => setIbkr({ ...ibkr, mode: "paper", port: 4002, arm_live_trading: false })}
            >
              Preset: Gateway Paper (4002)
            </button>
            <button
              type="button"
              className="btn-sm"
              onClick={() => setIbkr({ ...ibkr, mode: "live", port: 7496, arm_live_trading: false })}
            >
              Preset: TWS Live (7496)
            </button>
            <button
              type="button"
              className="btn-sm"
              onClick={() => setIbkr({ ...ibkr, mode: "live", port: 4001, arm_live_trading: false })}
            >
              Preset: Gateway Live (4001)
            </button>
          </div>
        </div>

        <div className="muted" style={{ fontSize: 12 }}>
          QuantLab connects directly to your locally logged-in TWS or IB Gateway via IBKR&apos;s binary TCP wire protocol — no API keys or passwords are ever stored in QuantLab. In TWS/Gateway, open{" "}
          <code className="mono">File → Global Configuration → API → Settings</code>, check{" "}
          <strong>Enable ActiveX and Socket Clients</strong>, and uncheck{" "}
          <strong>Read-Only API</strong> when order execution is desired.
        </div>

        <div
          style={{
            display: "grid",
            gridTemplateColumns: "repeat(auto-fit, minmax(135px, 1fr))",
            gap: 8,
          }}
        >
          <div className="form-row">
            <label>Default Mode</label>
            <select
              value={ibkr.mode}
              onChange={(e) => {
                const mode = e.target.value as "paper" | "live";
                setIbkr({
                  ...ibkr,
                  mode,
                  arm_live_trading: false,
                  port:
                    mode === "paper"
                      ? ibkr.port === 7496 || ibkr.port === 4001
                        ? 7497
                        : ibkr.port
                      : ibkr.port === 7497 || ibkr.port === 4002
                        ? 7496
                        : ibkr.port,
                });
              }}
            >
              <option value="paper">Paper (DU* Isolated)</option>
              <option value="live">Live (Disarmed Default)</option>
            </select>
          </div>
          <div className="form-row">
            <label>Host</label>
            <input
              value={ibkr.host}
              onChange={(e) => setIbkr({ ...ibkr, host: e.target.value })}
            />
          </div>
          <div className="form-row">
            <label>Socket Port</label>
            <input
              type="number"
              value={ibkr.port}
              onChange={(e) => setIbkr({ ...ibkr, port: Number(e.target.value) })}
            />
          </div>
          <div className="form-row">
            <label>Client ID</label>
            <input
              type="number"
              value={ibkr.client_id}
              onChange={(e) => setIbkr({ ...ibkr, client_id: Number(e.target.value) })}
            />
          </div>
          <div className="form-row">
            <label>Expected Account</label>
            <input
              value={ibkr.expected_account}
              onChange={(e) =>
                setIbkr({ ...ibkr, expected_account: e.target.value })
              }
              placeholder={ibkr.mode === "live" ? "U1234567" : "Auto DU*"}
            />
          </div>
          <div className="form-row">
            <label>Default SecType</label>
            <select
              value={ibkr.sec_type}
              onChange={(e) => setIbkr({ ...ibkr, sec_type: e.target.value })}
            >
              <option value="STK">STK</option>
              <option value="CASH">CASH</option>
              <option value="FUT">FUT</option>
              <option value="CRYPTO">CRYPTO</option>
              <option value="CFD">CFD</option>
            </select>
          </div>
          <div className="form-row">
            <label>Exchange</label>
            <input
              value={ibkr.exchange}
              onChange={(e) => setIbkr({ ...ibkr, exchange: e.target.value })}
            />
          </div>
          <div className="form-row">
            <label>Currency</label>
            <input
              value={ibkr.currency}
              onChange={(e) => setIbkr({ ...ibkr, currency: e.target.value })}
            />
          </div>
          <div className="form-row">
            <label>Market Data Type</label>
            <select
              value={ibkr.market_data_type}
              onChange={(e) =>
                setIbkr({ ...ibkr, market_data_type: Number(e.target.value) })
              }
            >
              <option value={3}>3 · Live + Delayed</option>
              <option value={1}>1 · Real-Time Only</option>
              <option value={4}>4 · Delayed Frozen</option>
            </select>
          </div>
        </div>

        <div style={{ display: "flex", gap: 10, flexWrap: "wrap", alignItems: "center" }}>
          <button className="btn-primary" onClick={() => void saveIbkr()}>
            Save IBKR Defaults
          </button>
          <button
            className="btn-accent"
            disabled={probing}
            onClick={() => void runProbe()}
          >
            {probing ? "Probing TWS Socket..." : "Probe TWS / Gateway Socket"}
          </button>
          {ibkr.mode === "live" && (
            <label style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12 }}>
              <input
                type="checkbox"
                checked={ibkr.arm_live_trading}
                onChange={(e) =>
                  setIbkr({ ...ibkr, arm_live_trading: e.target.checked })
                }
              />
              Temporarily arm Live Probe (never persisted to disk)
            </label>
          )}
        </div>

        {probe && (
          <div
            style={{
              padding: 10,
              borderRadius: 8,
              border: "1px solid var(--ok)",
              background: "var(--panel)",
              fontSize: 12,
            }}
          >
            <div style={{ fontWeight: 700, marginBottom: 4 }} className="num-pos">
              <IconCheck size={13} /> Connected to {probe.host}:{probe.port} in{" "}
              {probe.latency_ms.toFixed(1)} ms (Server v{probe.server_version})
            </div>
            <div>
              Verified Account: <code className="mono">{probe.verified_account}</code> ·
              Managed Accounts: <code className="mono">{probe.managed_accounts.join(", ")}</code>{" "}
              · Next Valid Order ID: <code className="mono">{probe.next_valid_order_id}</code>
            </div>
            <div style={{ marginTop: 4 }}>
              Net Liquidation:{" "}
              <strong>
                {probe.net_liquidation != null ? fmtUsd(probe.net_liquidation) : "—"}
              </strong>{" "}
              · Total Cash:{" "}
              <strong>{probe.total_cash != null ? fmtUsd(probe.total_cash) : "—"}</strong>{" "}
              · Buying Power:{" "}
              <strong>
                {probe.buying_power != null ? fmtUsd(probe.buying_power) : "—"}
              </strong>{" "}
              · Open Positions: <strong>{probe.positions.length}</strong> · Open Orders:{" "}
              <strong>{probe.open_orders.length}</strong>
            </div>
          </div>
        )}

        {probeErr && (
          <div
            style={{
              padding: 10,
              borderRadius: 8,
              border: "1px solid var(--warn)",
              background: "var(--panel)",
              fontSize: 12,
            }}
          >
            <strong>Socket Probe Diagnostic:</strong> {probeErr}
          </div>
        )}
      </div>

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
                  <div
                    style={{
                      display: "flex",
                      justifyContent: "space-between",
                      alignItems: "center",
                      marginBottom: 4,
                    }}
                  >
                    <strong>{a.name}</strong>
                    <span className={`badge ${st.badgeClass}`}>{st.label}</span>
                  </div>
                  <div className="muted" style={{ fontSize: 12, marginBottom: 4 }}>
                    {a.description}
                  </div>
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
                  onChange={(e) =>
                    setRisk({ ...risk, max_order_qty: Number(e.target.value) })
                  }
                />
              </div>
              <div className="form-row">
                <label>Max Single Order Notional ($)</label>
                <input
                  type="number"
                  value={risk.max_order_notional}
                  onChange={(e) =>
                    setRisk({ ...risk, max_order_notional: Number(e.target.value) })
                  }
                />
              </div>
              <div className="form-row">
                <label>Max Position Weight / Leverage (x)</label>
                <input
                  type="number"
                  step="0.1"
                  value={risk.max_position_weight}
                  onChange={(e) =>
                    setRisk({ ...risk, max_position_weight: Number(e.target.value) })
                  }
                />
              </div>
              <div className="form-row">
                <label>Max Drawdown Circuit Breaker (%)</label>
                <input
                  type="number"
                  value={risk.max_drawdown_pct}
                  onChange={(e) =>
                    setRisk({ ...risk, max_drawdown_pct: Number(e.target.value) })
                  }
                />
              </div>
              <div className="form-row">
                <label>Fat-Finger Price Deviation Limit (bps)</label>
                <input
                  type="number"
                  value={risk.fat_finger_bps}
                  onChange={(e) =>
                    setRisk({ ...risk, fat_finger_bps: Number(e.target.value) })
                  }
                />
              </div>
              <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 8 }}>
                <div className="form-row">
                  <label>Max Daily Loss ($, 0=off)</label>
                  <input
                    type="number"
                    value={risk.max_daily_loss_usd ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_daily_loss_usd: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Daily Loss (%, 0=off)</label>
                  <input
                    type="number"
                    step="0.1"
                    value={risk.max_daily_loss_pct ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_daily_loss_pct: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Orders / Sec (0=off)</label>
                  <input
                    type="number"
                    value={risk.max_orders_per_sec ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_orders_per_sec: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Orders / Min (0=off)</label>
                  <input
                    type="number"
                    value={risk.max_orders_per_min ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_orders_per_min: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Cancel/Fill Ratio (0=off)</label>
                  <input
                    type="number"
                    step="0.5"
                    value={risk.max_cancel_to_fill_ratio ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_cancel_to_fill_ratio: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Slippage Anomaly Guard (bps)</label>
                  <input
                    type="number"
                    step="0.5"
                    value={risk.max_realized_slippage_bps ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_realized_slippage_bps: Number(e.target.value) })
                    }
                  />
                </div>
              </div>
              <div className="grid-2">
                <div className="form-row">
                  <label>Max Portfolio VaR 99% (0=off)</label>
                  <input
                    aria-label="Max Portfolio VaR 99%"
                    type="number"
                    step="0.5"
                    value={risk.max_portfolio_var_99_pct ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_portfolio_var_99_pct: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Portfolio CVaR 99% (0=off)</label>
                  <input
                    aria-label="Max Portfolio CVaR 99%"
                    type="number"
                    step="0.5"
                    value={risk.max_portfolio_cvar_99_pct ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_portfolio_cvar_99_pct: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Abs Portfolio Beta (0=off)</label>
                  <input
                    aria-label="Max Abs Portfolio Beta"
                    type="number"
                    step="0.1"
                    value={risk.max_portfolio_abs_beta ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_portfolio_abs_beta: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Sector Net Exposure % (0=off)</label>
                  <input
                    aria-label="Max Sector Net Exposure %"
                    type="number"
                    step="1"
                    value={risk.max_sector_net_exposure_pct ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_sector_net_exposure_pct: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Max Margin Utilization % (0=off)</label>
                  <input
                    aria-label="Max Margin Utilization %"
                    type="number"
                    step="1"
                    value={risk.max_margin_utilization_pct ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, max_margin_utilization_pct: Number(e.target.value) })
                    }
                  />
                </div>
                <div className="form-row">
                  <label>Min Liquidation Distance % (0=off)</label>
                  <input
                    aria-label="Min Liquidation Distance %"
                    type="number"
                    step="1"
                    value={risk.min_liquidation_distance_pct ?? 0}
                    onChange={(e) =>
                      setRisk({ ...risk, min_liquidation_distance_pct: Number(e.target.value) })
                    }
                  />
                </div>
              </div>
              <label style={{ display: "inline-flex", alignItems: "center", gap: 6, fontSize: 12 }}>
                <input
                  type="checkbox"
                  checked={risk.auto_flatten_on_daily_loss ?? false}
                  onChange={(e) =>
                    setRisk({ ...risk, auto_flatten_on_daily_loss: e.target.checked })
                  }
                />
                Auto-flatten positions when Daily Loss Limit breaches
              </label>
              <button className="btn-primary" onClick={() => void saveRisk()}>
                Save Global Risk Configuration
              </button>
            </>
          )}
        </div>
      </div>

      <div className="card" style={{ marginTop: 14, display: "flex", flexDirection: "column", gap: 10 }}>
        <div className="card-title">
          <span>OS Keyring Broker &amp; Alert Credential Vault</span>
          <span className="badge badge-ok">ZERO PLAINTEXT SQLITE</span>
        </div>
        <div className="muted" style={{ fontSize: 12 }}>
          API keys, HMAC secrets, and passphrases are written directly to your OS Keyring (Windows Credential Manager, macOS Keychain, or Linux Kernel Keyring) and referenced strictly by opaque profile ID. Secrets are never stored in SQLite or returned by any GET endpoint.
        </div>
        <div
          style={{
            display: "grid",
            gridTemplateColumns: "repeat(auto-fit, minmax(150px, 1fr))",
            gap: 8,
          }}
        >
          <div className="form-row">
            <label>Profile ID</label>
            <input
              value={credId}
              onChange={(e) => setCredId(e.target.value)}
              placeholder="bn-testnet-1"
            />
          </div>
          <div className="form-row">
            <label>Label</label>
            <input
              value={credLabel}
              onChange={(e) => setCredLabel(e.target.value)}
              placeholder="Binance Testnet"
            />
          </div>
          <div className="form-row">
            <label>Provider</label>
            <select value={credProvider} onChange={(e) => setCredProvider(e.target.value)}>
              <option value="binance_spot">Binance Spot</option>
              <option value="binance_futures">Binance USD-M Futures</option>
              <option value="bybit">Bybit V5</option>
              <option value="okx">OKX V5</option>
              <option value="deribit">Deribit Options &amp; Futures</option>
              <option value="alpaca">Alpaca Equities</option>
              <option value="polygon">Polygon.io Market Data</option>
              <option value="databento">Databento Institutional</option>
            </select>
          </div>
          <div className="form-row">
            <label>Environment</label>
            <select
              value={credTestnet ? "testnet" : "live"}
              onChange={(e) => setCredTestnet(e.target.value === "testnet")}
            >
              <option value="testnet">Testnet / Demo / Paper</option>
              <option value="live">Live Mainnet</option>
            </select>
          </div>
          <div className="form-row">
            <label>Account Hint</label>
            <input
              value={credHint}
              onChange={(e) => setCredHint(e.target.value)}
              placeholder="Optional label"
            />
          </div>
          <div className="form-row">
            <label>API Key</label>
            <input
              type="password"
              value={credKey}
              onChange={(e) => setCredKey(e.target.value)}
              placeholder="Stored in Keyring"
            />
          </div>
          <div className="form-row">
            <label>API Secret</label>
            <input
              type="password"
              value={credSecret}
              onChange={(e) => setCredSecret(e.target.value)}
              placeholder="Stored in Keyring"
            />
          </div>
          <div className="form-row">
            <label>Passphrase (OKX)</label>
            <input
              type="password"
              value={credPassphrase}
              onChange={(e) => setCredPassphrase(e.target.value)}
              placeholder="Optional"
            />
          </div>
        </div>
        <div>
          <button type="button" className="btn-primary" onClick={() => void saveCredentialProfile()}>
            Save Credential Profile to OS Keyring
          </button>
        </div>
        {credentials.length > 0 && (
          <table className="table" style={{ fontSize: 12 }}>
            <thead>
              <tr>
                <th>Profile ID</th>
                <th>Label</th>
                <th>Provider</th>
                <th>Mode</th>
                <th>Vault Status</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {credentials.map((c) => (
                <tr key={c.id}>
                  <td className="mono">{c.id}</td>
                  <td>{c.label}</td>
                  <td className="mono">{c.provider}</td>
                  <td>
                    <span className={`badge ${c.is_testnet ? "badge-ok" : "badge-bad"}`}>
                      {c.is_testnet ? "TESTNET/PAPER" : "LIVE"}
                    </span>
                  </td>
                  <td className="muted mono">
                    key:{c.has_api_key ? "yes" : "no"} · secret:{c.has_api_secret ? "yes" : "no"}
                    {c.has_passphrase ? " · pass:yes" : ""}
                  </td>
                  <td>
                    <button
                      type="button"
                      className="btn-sm btn-ghost"
                      onClick={() => void removeCredentialProfile(c.id)}
                    >
                      Delete
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>

      <div className="card" style={{ marginTop: 14, display: "flex", flexDirection: "column", gap: 10 }}>
        <div className="card-title">
          <span>Multi-Channel Unattended Ops Alerting</span>
          <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
            <label style={{ display: "inline-flex", alignItems: "center", gap: 5, fontSize: 12 }}>
              <input
                type="checkbox"
                checked={alertsCfg.enabled}
                onChange={(e) => void saveAlerts({ ...alertsCfg, enabled: e.target.checked })}
              />
              Enabled
            </label>
            <button type="button" className="btn-sm" onClick={() => void triggerTestAlert()}>
              Send Test Alert
            </button>
          </div>
        </div>
        <div className="muted" style={{ fontSize: 12 }}>
          Webhook URLs and Telegram bot tokens are stored exclusively in the OS Keyring. Alerts are rate-deduplicated and dispatched asynchronously on Kill Switch, Daily Loss Limit breaches, broker disconnects, slippage anomalies, and scheduled end-of-day PnL summaries.
        </div>
        <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(150px, 1fr))", gap: 8 }}>
          <div className="form-row">
            <label>Channel</label>
            <select value={alKind} onChange={(e) => setAlKind(e.target.value as AlertChannelKind)}>
              <option value="webhook">JSON Webhook</option>
              <option value="telegram">Telegram Bot</option>
              <option value="discord">Discord Webhook</option>
              <option value="slack">Slack Webhook</option>
            </select>
          </div>
          <div className="form-row">
            <label>Secret Profile ID</label>
            <input value={alProfileId} onChange={(e) => setAlProfileId(e.target.value)} placeholder="ops-tg-1" />
          </div>
          <div className="form-row">
            <label>Label</label>
            <input value={alLabel} onChange={(e) => setAlLabel(e.target.value)} placeholder="Ops Desk" />
          </div>
          <div className="form-row">
            <label>{alKind === "telegram" ? "Bot Token" : "Webhook URL"}</label>
            <input
              type="password"
              value={alSecretUrlOrToken}
              onChange={(e) => setAlSecretUrlOrToken(e.target.value)}
              placeholder="Stored in Keyring"
            />
          </div>
          {alKind === "telegram" && (
            <div className="form-row">
              <label>Telegram Chat ID</label>
              <input value={alChatId} onChange={(e) => setAlChatId(e.target.value)} placeholder="-100123456" />
            </div>
          )}
          <div className="form-row">
            <label>Dedup Window (s)</label>
            <input
              type="number"
              value={alertsCfg.dedup_window_secs}
              onChange={(e) => setAlertsCfg({ ...alertsCfg, dedup_window_secs: Number(e.target.value) })}
            />
          </div>
          <div className="form-row">
            <label>EOD Hour (UTC)</label>
            <input
              type="number"
              min={0}
              max={23}
              value={alertsCfg.eod_summary_hour_utc}
              onChange={(e) => setAlertsCfg({ ...alertsCfg, eod_summary_hour_utc: Number(e.target.value) })}
            />
          </div>
        </div>
        <div style={{ display: "flex", gap: 8 }}>
          <button type="button" className="btn-primary" onClick={() => void addAlertChannel()}>
            Add Alert Channel
          </button>
          <button type="button" onClick={() => void saveAlerts(alertsCfg)}>
            Save Alert Timing
          </button>
        </div>
        {alertsCfg.channels.length > 0 && (
          <table className="table" style={{ fontSize: 12 }}>
            <thead>
              <tr>
                <th>Label</th>
                <th>Kind</th>
                <th>Keyring Profile</th>
                <th>Target</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {alertsCfg.channels.map((ch) => (
                <tr key={ch.id}>
                  <td>{ch.label}</td>
                  <td className="mono">{ch.kind}</td>
                  <td className="mono">{ch.secret_profile_id}</td>
                  <td className="muted mono">{ch.telegram_chat_id || "webhook"}</td>
                  <td>
                    <button
                      type="button"
                      className="btn-sm btn-ghost"
                      onClick={() =>
                        void saveAlerts({
                          ...alertsCfg,
                          channels: alertsCfg.channels.filter((x) => x.id !== ch.id),
                        })
                      }
                    >
                      Remove
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>

      <SettingsOpsAndDefaultsPanel
        execDefaults={execDefaults}
        setExecDefaults={setExecDefaults}
        saveExecDefaults={saveExecDefaults}
        schedulePolicy={schedulePolicy}
        setSchedulePolicy={setSchedulePolicy}
        saveSchedulePolicy={saveSchedulePolicy}
      />
    </div>
  );
}
