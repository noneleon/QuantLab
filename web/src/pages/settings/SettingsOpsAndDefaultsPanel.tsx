import React from "react";
import type { AutoHedgeMode, MarginModel } from "../../api";

export interface GlobalExecDefaultsState {
  exchange_calendar: string;
  fee_model: string;
  tax_lot_method: string;
  margin_model?: MarginModel;
  auto_hedge_mode?: AutoHedgeMode;
  enable_wash_sale_tracking: boolean;
  enable_drip: boolean;
}

export interface SchedulePolicyState {
  enabled: boolean;
  exchange_calendar: string;
  auto_reconcile_at_close: boolean;
  auto_start_minutes_before_open: number;
}

interface SettingsOpsAndDefaultsPanelProps {
  execDefaults: GlobalExecDefaultsState;
  setExecDefaults: React.Dispatch<React.SetStateAction<GlobalExecDefaultsState>>;
  saveExecDefaults: () => void;
  schedulePolicy: SchedulePolicyState;
  setSchedulePolicy: React.Dispatch<React.SetStateAction<SchedulePolicyState>>;
  saveSchedulePolicy: () => void | Promise<void>;
}

export const SettingsOpsAndDefaultsPanel: React.FC<SettingsOpsAndDefaultsPanelProps> = ({
  execDefaults,
  setExecDefaults,
  saveExecDefaults,
  schedulePolicy,
  setSchedulePolicy,
  saveSchedulePolicy,
}) => {
  return (
    <>
      <div className="card" style={{ marginTop: 14, display: "flex", flexDirection: "column", gap: 10 }}>
        <div className="card-title">
          <span>Global Market Calendar, Margin Model, AutoHedger &amp; Tax-Lot Defaults</span>
        </div>
        <div className="muted" style={{ fontSize: 11.5 }}>
          Seeds default settings for new IDE backtests and paper sessions (HKEX, SSE/SZSE, LSE, TSE, NYSE, CME, FX, Crypto, Portfolio Margin TIMS / Unified Cross-Margin, Multi-Leg AutoHedger, FIFO/LIFO/HIFO tax lots, Wash-Sale carryforward, and Pay-Date DRIP).
        </div>
        <div className="grid-3">
          <div className="form-row">
            <label>Exchange Calendar</label>
            <select
              aria-label="Default exchange calendar"
              value={execDefaults.exchange_calendar}
              onChange={(e) =>
                setExecDefaults({ ...execDefaults, exchange_calendar: e.target.value })
              }
            >
              <option value="">Auto (from Dataset Asset Class)</option>
              <option value="nyse">NYSE / US Equities</option>
              <option value="hkex">HKEX (Hong Kong · Lunch Break)</option>
              <option value="sse_szse">SSE / SZSE (China A-Share · Lunch Break)</option>
              <option value="lse">LSE (London)</option>
              <option value="tse">TSE (Tokyo · Lunch Break)</option>
              <option value="cme">CME Futures</option>
              <option value="fx24x5">FX 24x5</option>
              <option value="crypto24x7">Crypto 24x7</option>
            </select>
          </div>
          <div className="form-row">
            <label>Fee Model</label>
            <select
              aria-label="Default fee model"
              value={execDefaults.fee_model}
              onChange={(e) => setExecDefaults({ ...execDefaults, fee_model: e.target.value })}
            >
              <option value="standard">Standard (Bps / Preset)</option>
              <option value="us_equity_reg">US Equity + SEC/TAF Reg Fees</option>
              <option value="china_ashare">China A-Share (Stamp Duty + Transfer)</option>
              <option value="hkex_equity">HKEX Equity (Stamp + SFC/AFR/Exchange)</option>
            </select>
          </div>
          <div className="form-row">
            <label>Tax-Lot Method</label>
            <select
              aria-label="Default tax-lot method"
              value={execDefaults.tax_lot_method}
              onChange={(e) =>
                setExecDefaults({ ...execDefaults, tax_lot_method: e.target.value })
              }
            >
              <option value="average_cost">Average Cost</option>
              <option value="fifo">FIFO (First-In, First-Out)</option>
              <option value="lifo">LIFO (Last-In, First-Out)</option>
              <option value="hifo">HIFO (Highest-In, First-Out)</option>
            </select>
          </div>
        </div>
        <div className="grid-2">
          <div className="form-row">
            <label>Default Margin Model</label>
            <select
              aria-label="Default margin model"
              value={execDefaults.margin_model ?? "reg_t_standard"}
              onChange={(e) =>
                setExecDefaults({
                  ...execDefaults,
                  margin_model: e.target.value as MarginModel,
                })
              }
            >
              <option value="reg_t_standard">Reg-T Standard Margin</option>
              <option value="portfolio_margin_tims">Portfolio Margin (OCC TIMS 10-Point Shock)</option>
              <option value="crypto_unified_cross_margin">Crypto Unified Cross-Margin (Haircuts)</option>
            </select>
          </div>
          <div className="form-row">
            <label>Default AutoHedger Mode</label>
            <select
              aria-label="Default AutoHedger mode"
              value={execDefaults.auto_hedge_mode ?? "disabled"}
              onChange={(e) =>
                setExecDefaults({
                  ...execDefaults,
                  auto_hedge_mode: e.target.value as AutoHedgeMode,
                })
              }
            >
              <option value="disabled">Disabled</option>
              <option value="delta_neutral">Delta-Neutral Underlying</option>
              <option value="beta_neutral">Beta-Neutral Benchmark</option>
              <option value="delta_gamma">Delta + Gamma Multi-Leg</option>
              <option value="delta_vega">Delta + Vega Multi-Leg</option>
              <option value="delta_gamma_vega">Delta + Gamma + Vega Multi-Leg</option>
            </select>
          </div>
        </div>
        <div style={{ display: "flex", gap: 16, alignItems: "center", flexWrap: "wrap" }}>
          <label style={{ fontSize: 12, display: "inline-flex", gap: 6, alignItems: "center" }}>
            <input
              type="checkbox"
              checked={execDefaults.enable_wash_sale_tracking}
              onChange={(e) =>
                setExecDefaults({ ...execDefaults, enable_wash_sale_tracking: e.target.checked })
              }
            />
            IRS 30-Day Wash-Sale Tracking
          </label>
          <label style={{ fontSize: 12, display: "inline-flex", gap: 6, alignItems: "center" }}>
            <input
              type="checkbox"
              checked={execDefaults.enable_drip}
              onChange={(e) => setExecDefaults({ ...execDefaults, enable_drip: e.target.checked })}
            />
            Automatic DRIP on Dividend Pay-Date
          </label>
          <button
            type="button"
            className="btn-primary"
            style={{ marginLeft: "auto" }}
            onClick={saveExecDefaults}
          >
            Save Equity &amp; Tax Defaults
          </button>
        </div>
      </div>

      <div
        className="card"
        data-testid="schedule-policy-card"
        style={{ marginTop: 14, display: "flex", flexDirection: "column", gap: 10 }}
      >
        <div className="card-title">
          <span>Unattended Session Schedule Policy &amp; Close Audit</span>
          <span className="badge badge-muted">SQLite WAL</span>
        </div>
        <div className="grid-3">
          <div className="form-row">
            <label>Exchange Calendar</label>
            <select
              aria-label="Schedule policy calendar"
              value={schedulePolicy.exchange_calendar}
              onChange={(e) =>
                setSchedulePolicy({ ...schedulePolicy, exchange_calendar: e.target.value })
              }
            >
              <option value="nyse">NYSE (US Equities)</option>
              <option value="hkex">HKEX (Hong Kong)</option>
              <option value="sse_szse">SSE / SZSE (China A-Shares)</option>
              <option value="lse">LSE (London)</option>
              <option value="tse">TSE (Tokyo)</option>
              <option value="cme">CME (Futures)</option>
              <option value="crypto24x7">Crypto 24/7</option>
            </select>
          </div>
          <div className="form-row">
            <label>Pre-Open Lead (Minutes)</label>
            <input
              aria-label="Schedule pre-open lead minutes"
              type="number"
              min={0}
              max={120}
              value={schedulePolicy.auto_start_minutes_before_open}
              onChange={(e) =>
                setSchedulePolicy({
                  ...schedulePolicy,
                  auto_start_minutes_before_open: Number(e.target.value) || 0,
                })
              }
            />
          </div>
          <div className="form-row" style={{ justifyContent: "flex-end" }}>
            <label style={{ fontSize: 12, display: "inline-flex", gap: 6, alignItems: "center" }}>
              <input
                type="checkbox"
                checked={schedulePolicy.enabled}
                onChange={(e) =>
                  setSchedulePolicy({ ...schedulePolicy, enabled: e.target.checked })
                }
              />
              Enable Scheduled Ops Pulse
            </label>
          </div>
        </div>
        <div style={{ display: "flex", gap: 16, alignItems: "center", flexWrap: "wrap" }}>
          <label style={{ fontSize: 12, display: "inline-flex", gap: 6, alignItems: "center" }}>
            <input
              type="checkbox"
              checked={schedulePolicy.auto_reconcile_at_close}
              onChange={(e) =>
                setSchedulePolicy({
                  ...schedulePolicy,
                  auto_reconcile_at_close: e.target.checked,
                })
              }
            />
            Record market-close audit &amp; VaR check into SHA-256 chain
          </label>
          <button
            type="button"
            className="btn-primary"
            style={{ marginLeft: "auto" }}
            onClick={() => void saveSchedulePolicy()}
          >
            Save Schedule Policy
          </button>
        </div>
      </div>
    </>
  );
};
