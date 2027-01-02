import React from "react";
import type {
  AccountType,
  AutoHedgeMode,
  BrokeragePreset,
  DatasetInfo,
  ExchangeCalendar,
  ExecutionConfig,
  FeeModel,
  IndicatorDescriptor,
  IpcWireFormat,
  MarginModel,
  RiskConfig,
  TaxLotMethod,
} from "../../api";

const ORDER_SNIPPETS: { title: string; rhai: string; py: string; desc: string }[] = [
  {
    title: "HFT Queue-Preserving Two-Sided Quote",
    rhai: `ctx.quote_two_sided(sym, bid_px, 0.25, ask_px, 0.25, 0.35); // 0.35 bps tolerance`,
    py: `self.quote_two_sided(sym, bid_px, 0.25, ask_px, 0.25, 0.35)`,
    desc: "Atomically syncs passive Post-Only Bid/Ask quotes while preserving FIFO queue priority inside tolerance",
  },
  {
    title: "Almgren-Chriss Implementation Shortfall Algo",
    rhai: `ctx.is_order(sym, 25.0, 120, 6, 0.65, 8.0); // sinh optimal trajectory`,
    py: `self.is_order(self.symbol, 25.0, duration_secs=120, slice_count=6, risk_aversion=0.65, temp_impact_bps=8.0)`,
    desc: "Executes front-loaded sinh(kappa*(T-t)) child slices balancing variance risk vs. temporary market impact",
  },
  {
    title: "Rolling [1, T, F] Sequence ONNX Tensor",
    rhai: `ctx.onnx_bind_seq("seq_alpha", "seq_alpha.onnx", 4, ["rsi:14", "obi"]);\nlet alpha = ctx.onnx_output("seq_alpha", sym, "alpha");`,
    py: `self.onnx_bind("seq_alpha", "seq_alpha.onnx", ["rsi:14", "obi"], seq_len=4)\nalpha = self.onnx_output("seq_alpha", self.symbol, "alpha")`,
    desc: "Evaluates native Rust [1, seq_len, features] temporal ONNX models with multi-output heads",
  },
  {
    title: "HFT Microstructure (Microprice / OFI / VPIN)",
    rhai: `let mp_div = ctx.micro_div_bps(sym);\nlet ofi_z = ctx.ofi_zscore(sym);\nlet vpin = ctx.vpin(sym);\nif vpin < 0.65 && ofi_z > 2.0 { ctx.ioc_limit(sym, 0.5, tick.ask); }`,
    py: `ms = self.microstructure(sym)\nif ms.vpin < 0.65 and ms.ofi_zscore > 2.0:\n    self.ioc_limit(sym, 0.5, tick.ask)`,
    desc: "Streaming O(1) Stoikov Microprice, Cont-Kukanov-Stoikov OFI Z-Score, and VPIN toxicity guard",
  },
  {
    title: "Bracket Order (OCO TP + SL)",
    rhai: `ctx.bracket_order(sym, 10.0, bar.close * 1.03, bar.close * 0.985);`,
    py: `self.bracket_order(self.symbol, 10.0, bar.close * 1.03, bar.close * 0.985)`,
    desc: "Submits market entry plus OCO-linked limit take-profit & stop-loss exits",
  },
  {
    title: "Multi-Asset Portfolio Rebalance",
    rhai: `let weights = #{};\nweights["SPY"] = 0.5;\nweights["QQQ"] = 0.45;\nctx.rebalance(weights);`,
    py: `self.rebalance_portfolio({"SPY": 0.5, "QQQ": 0.45})`,
    desc: "Executes sell-first multi-asset rebalancing toward target portfolio weights",
  },
];

interface IdeExecutionDrawerProps {
  execCfg: ExecutionConfig;
  setExecCfg: React.Dispatch<React.SetStateAction<ExecutionConfig>>;
  datasets: DatasetInfo[];
  selectedDataset: string;
  selectedDatasetInfo: DatasetInfo | null;
  auxiliaryDatasets: string[];
  setAuxiliaryDatasets: React.Dispatch<React.SetStateAction<string[]>>;
  benchmarkSymbol: string;
  setBenchmarkSymbol: React.Dispatch<React.SetStateAction<string>>;
  startDateInput: string;
  setStartDateInput: React.Dispatch<React.SetStateAction<string>>;
  endDateInput: string;
  setEndDateInput: React.Dispatch<React.SetStateAction<string>>;
  maxEventsInput: string;
  setMaxEventsInput: React.Dispatch<React.SetStateAction<string>>;
  overrideRisk: boolean;
  setOverrideRisk: React.Dispatch<React.SetStateAction<boolean>>;
  riskCfg: RiskConfig;
  setRiskCfg: React.Dispatch<React.SetStateAction<RiskConfig>>;
}

export const IdeExecutionDrawer: React.FC<IdeExecutionDrawerProps> = ({
  execCfg,
  setExecCfg,
  datasets,
  selectedDataset,
  selectedDatasetInfo,
  auxiliaryDatasets,
  setAuxiliaryDatasets,
  benchmarkSymbol,
  setBenchmarkSymbol,
  startDateInput,
  setStartDateInput,
  endDateInput,
  setEndDateInput,
  maxEventsInput,
  setMaxEventsInput,
  overrideRisk,
  setOverrideRisk,
  riskCfg,
  setRiskCfg,
}) => {
  return (
    <div
      style={{
        padding: "9px 12px",
        background: "var(--panel)",
        borderBottom: "1px solid var(--border)",
        display: "flex",
        gap: 10,
        flexWrap: "wrap",
        alignItems: "center",
      }}
    >
      <label style={{ fontSize: 11 }}>
        Brokerage
        <select
          value={execCfg.brokerage_preset}
          onChange={(e) =>
            setExecCfg({ ...execCfg, brokerage_preset: e.target.value as BrokeragePreset })
          }
          style={{ marginLeft: 5 }}
        >
          <option value="custom">Custom Fee Model</option>
          <option value="hft_maker_rebate">HFT Maker Rebate (-0.20 / +0.30 bps)</option>
          <option value="interactive_brokers">Interactive Brokers (IBKR)</option>
          <option value="binance_spot">Binance Spot</option>
          <option value="binance_futures">Binance Futures</option>
          <option value="zero_commission">Zero Commission</option>
          <option value="us_equity_zero_comm_reg">US Equity Zero-Comm + SEC/TAF</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        Latency(us)
        <input
          type="number"
          min={0}
          step={25}
          value={execCfg.simulated_latency_us ?? 0}
          onChange={(e) =>
            setExecCfg({
              ...execCfg,
              simulated_latency_us: Math.max(0, Math.round(Number(e.target.value))),
            })
          }
          style={{ width: 66, marginLeft: 4 }}
        />
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 4 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.queue_position_model)}
          onChange={(e) => setExecCfg({ ...execCfg, queue_position_model: e.target.checked })}
        />
        FIFO Queue
      </label>
      <label style={{ fontSize: 11 }}>
        Account
        <select
          value={execCfg.account_type}
          onChange={(e) => setExecCfg({ ...execCfg, account_type: e.target.value as AccountType })}
          style={{ marginLeft: 5 }}
        >
          <option value="margin">Margin</option>
          <option value="cash">Cash (Long-Only)</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        Margin Engine
        <select
          aria-label="IDE Margin Model"
          value={execCfg.margin_model ?? "reg_t_standard"}
          onChange={(e) =>
            setExecCfg({ ...execCfg, margin_model: e.target.value as MarginModel })
          }
          style={{ marginLeft: 5 }}
        >
          <option value="reg_t_standard">Reg-T Standard</option>
          <option value="portfolio_margin_tims">Portfolio Margin (TIMS)</option>
          <option value="crypto_unified_cross_margin">Unified Cross-Margin</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        AutoHedger
        <select
          aria-label="IDE AutoHedger Mode"
          value={execCfg.auto_hedge?.mode ?? "disabled"}
          onChange={(e) => {
            const nextMode = e.target.value as AutoHedgeMode;
            setExecCfg({
              ...execCfg,
              auto_hedge:
                nextMode === "disabled"
                  ? undefined
                  : {
                      mode: nextMode,
                      hedge_symbol: selectedDatasetInfo?.symbols[0] ?? "SPY",
                    },
            });
          }}
          style={{ marginLeft: 5 }}
        >
          <option value="disabled">Off</option>
          <option value="delta_neutral">Delta-Neutral</option>
          <option value="delta_gamma">Delta + Gamma</option>
          <option value="delta_vega">Delta + Vega</option>
          <option value="delta_gamma_vega">Delta + Gamma + Vega</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        Python IPC
        <select
          aria-label="Python IPC Wire Format"
          value={execCfg.ipc_wire_format ?? "msg_pack_binary"}
          onChange={(e) =>
            setExecCfg({ ...execCfg, ipc_wire_format: e.target.value as IpcWireFormat })
          }
          style={{ marginLeft: 5 }}
        >
          <option value="msg_pack_binary">Binary MsgPack + mmap</option>
          <option value="ndjson">UTF-8 NDJSON</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        Capital($)
        <input
          type="number"
          value={execCfg.initial_cash}
          onChange={(e) => setExecCfg({ ...execCfg, initial_cash: Number(e.target.value) })}
          style={{ width: 88, marginLeft: 5 }}
        />
      </label>
      {execCfg.brokerage_preset === "custom" && (
        <>
          <label style={{ fontSize: 11 }}>
            Fee(bps)
            <input
              type="number"
              step="0.5"
              value={execCfg.fee_bps}
              onChange={(e) => setExecCfg({ ...execCfg, fee_bps: Number(e.target.value) })}
              style={{ width: 58, marginLeft: 4 }}
            />
          </label>
          <label style={{ fontSize: 11 }}>
            Slippage(bps)
            <input
              type="number"
              step="0.5"
              value={execCfg.slippage_bps}
              onChange={(e) => setExecCfg({ ...execCfg, slippage_bps: Number(e.target.value) })}
              style={{ width: 58, marginLeft: 4 }}
            />
          </label>
        </>
      )}
      <label style={{ fontSize: 11 }}>
        Warmup(Bars)
        <input
          type="number"
          min={0}
          value={execCfg.warmup_bars}
          onChange={(e) =>
            setExecCfg({ ...execCfg, warmup_bars: Math.max(0, Number(e.target.value)) })
          }
          style={{ width: 62, marginLeft: 5 }}
        />
      </label>
      <label style={{ fontSize: 11 }}>
        Norm
        <select
          aria-label="Data normalization mode"
          value={execCfg.data_normalization ?? "raw"}
          onChange={(e) =>
            setExecCfg({
              ...execCfg,
              data_normalization: e.target.value as
                | "raw"
                | "split_adjusted"
                | "adjusted"
                | "total_return",
            })
          }
          style={{ marginLeft: 4 }}
        >
          <option value="raw">Raw</option>
          <option value="split_adjusted">Split Adjusted</option>
          <option value="adjusted">Adjusted</option>
          <option value="total_return">Total Return</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        Impact
        <select
          aria-label="Slippage model"
          value={execCfg.slippage_model?.mode ?? "fixed_bps"}
          onChange={(e) =>
            setExecCfg({
              ...execCfg,
              slippage_model:
                e.target.value === "square_root_adv"
                  ? {
                      mode: "square_root_adv",
                      impact_coeff: 0.5,
                      adv_lookback_bars: 20,
                      max_bar_participation_pct: 0.1,
                    }
                  : { mode: "fixed_bps" },
            })
          }
          style={{ marginLeft: 4 }}
        >
          <option value="fixed_bps">Fixed Bps</option>
          <option value="square_root_adv">Sqrt(Q/ADV)</option>
        </select>
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.allow_extended_hours)}
          onChange={(e) => setExecCfg({ ...execCfg, allow_extended_hours: e.target.checked })}
        />
        ETH
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.enforce_t1_settlement)}
          onChange={(e) =>
            setExecCfg({
              ...execCfg,
              enforce_t1_settlement: e.target.checked,
              enforce_gfv_block: e.target.checked,
            })
          }
        />
        T+1/GFV
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.enforce_pdt)}
          onChange={(e) => setExecCfg({ ...execCfg, enforce_pdt: e.target.checked })}
        />
        PDT
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.enforce_reg_t_eod)}
          onChange={(e) => setExecCfg({ ...execCfg, enforce_reg_t_eod: e.target.checked })}
        />
        Reg-T
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.enforce_ssr)}
          onChange={(e) => setExecCfg({ ...execCfg, enforce_ssr: e.target.checked })}
        />
        SSR
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.enable_us_reg_fees)}
          onChange={(e) => setExecCfg({ ...execCfg, enable_us_reg_fees: e.target.checked })}
        />
        SEC/TAF
      </label>
      <label style={{ fontSize: 11 }}>
        Calendar
        <select
          aria-label="Exchange calendar"
          value={execCfg.exchange_calendar ?? ""}
          onChange={(e) =>
            setExecCfg({
              ...execCfg,
              exchange_calendar: (e.target.value || null) as ExchangeCalendar | null,
            })
          }
          style={{ marginLeft: 4 }}
        >
          <option value="">Auto</option>
          <option value="nyse">NYSE</option>
          <option value="hkex">HKEX</option>
          <option value="sse_szse">SSE/SZSE</option>
          <option value="lse">LSE</option>
          <option value="tse">TSE</option>
          <option value="cme">CME</option>
          <option value="fx24x5">FX 24x5</option>
          <option value="crypto24x7">Crypto 24x7</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        Fees
        <select
          aria-label="Fee model"
          value={execCfg.fee_model ?? "standard"}
          onChange={(e) => setExecCfg({ ...execCfg, fee_model: e.target.value as FeeModel })}
          style={{ marginLeft: 4 }}
        >
          <option value="standard">Standard</option>
          <option value="us_equity_reg">US Reg</option>
          <option value="china_ashare">A-Share</option>
          <option value="hkex_equity">HKEX</option>
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        TaxLot
        <select
          aria-label="Tax lot method"
          value={execCfg.tax_lot_method ?? "average_cost"}
          onChange={(e) =>
            setExecCfg({ ...execCfg, tax_lot_method: e.target.value as TaxLotMethod })
          }
          style={{ marginLeft: 4 }}
        >
          <option value="average_cost">Avg Cost</option>
          <option value="fifo">FIFO</option>
          <option value="lifo">LIFO</option>
          <option value="hifo">HIFO</option>
        </select>
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.enable_wash_sale_tracking)}
          onChange={(e) =>
            setExecCfg({ ...execCfg, enable_wash_sale_tracking: e.target.checked })
          }
        />
        Wash-Sale
      </label>
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 3 }}>
        <input
          type="checkbox"
          checked={Boolean(execCfg.enable_drip)}
          onChange={(e) => setExecCfg({ ...execCfg, enable_drip: e.target.checked })}
        />
        DRIP
      </label>
      <label style={{ fontSize: 11 }}>
        Aux Data
        <select
          aria-label="Auxiliary datasets"
          multiple
          size={2}
          value={auxiliaryDatasets}
          onChange={(e) => {
            const picked = Array.from(e.target.selectedOptions).map((o) => o.value);
            setAuxiliaryDatasets(picked);
          }}
          style={{ marginLeft: 4, verticalAlign: "middle", minWidth: 110, fontSize: 10 }}
        >
          {datasets
            .filter((d) => d.name !== selectedDataset)
            .map((d) => (
              <option key={d.name} value={d.name}>
                {d.name}
              </option>
            ))}
        </select>
      </label>
      <label style={{ fontSize: 11 }}>
        Benchmark
        <input
          list="ide-benchmark-symbols"
          value={benchmarkSymbol}
          onChange={(e) => setBenchmarkSymbol(e.target.value.toUpperCase())}
          placeholder={selectedDatasetInfo?.symbols[0] ?? "Auto"}
          style={{ width: 82, marginLeft: 5 }}
        />
        <datalist id="ide-benchmark-symbols">
          {(selectedDatasetInfo?.symbols ?? []).map((sym) => (
            <option key={sym} value={sym} />
          ))}
        </datalist>
      </label>
      <label style={{ fontSize: 11 }}>
        Start Date
        <input
          type="date"
          value={startDateInput}
          onChange={(e) => setStartDateInput(e.target.value)}
          style={{ marginLeft: 5 }}
        />
      </label>
      <label style={{ fontSize: 11 }}>
        End Date
        <input
          type="date"
          value={endDateInput}
          onChange={(e) => setEndDateInput(e.target.value)}
          style={{ marginLeft: 5 }}
        />
      </label>
      <label style={{ fontSize: 11 }}>
        Max Events
        <input
          type="number"
          min={0}
          placeholder="All"
          value={maxEventsInput}
          onChange={(e) => setMaxEventsInput(e.target.value)}
          style={{ width: 74, marginLeft: 5 }}
        />
      </label>
      {(startDateInput || endDateInput || maxEventsInput) && (
        <button
          className="btn-ghost btn-sm"
          onClick={() => {
            setStartDateInput("");
            setEndDateInput("");
            setMaxEventsInput("");
          }}
        >
          Clear Range
        </button>
      )}
      <label style={{ fontSize: 11, display: "inline-flex", alignItems: "center", gap: 4 }}>
        <input
          type="checkbox"
          checked={overrideRisk}
          onChange={(e) => setOverrideRisk(e.target.checked)}
        />
        Override Risk Gate
      </label>
      {overrideRisk && (
        <>
          <label style={{ fontSize: 11 }}>
            Max Qty
            <input
              type="number"
              min={0.001}
              value={riskCfg.max_order_qty}
              onChange={(e) => setRiskCfg({ ...riskCfg, max_order_qty: Number(e.target.value) })}
              style={{ width: 72, marginLeft: 4 }}
            />
          </label>
          <label style={{ fontSize: 11 }}>
            Max Notional($)
            <input
              type="number"
              min={1}
              value={riskCfg.max_order_notional}
              onChange={(e) =>
                setRiskCfg({ ...riskCfg, max_order_notional: Number(e.target.value) })
              }
              style={{ width: 88, marginLeft: 4 }}
            />
          </label>
          <label style={{ fontSize: 11 }}>
            Max Lev(x)
            <input
              type="number"
              step="0.1"
              min={0.1}
              value={riskCfg.max_position_weight}
              onChange={(e) =>
                setRiskCfg({ ...riskCfg, max_position_weight: Number(e.target.value) })
              }
              style={{ width: 58, marginLeft: 4 }}
            />
          </label>
          <label style={{ fontSize: 11 }}>
            Max DD(%)
            <input
              type="number"
              min={0.5}
              max={100}
              value={riskCfg.max_drawdown_pct}
              onChange={(e) =>
                setRiskCfg({ ...riskCfg, max_drawdown_pct: Number(e.target.value) })
              }
              style={{ width: 56, marginLeft: 4 }}
            />
          </label>
        </>
      )}
    </div>
  );
};

interface IdeApiDocsDrawerProps {
  isPython: boolean;
  indicatorsCatalog: IndicatorDescriptor[];
  onInsertSnippet: (code: string) => void;
  onClose: () => void;
}

export const IdeApiDocsDrawer: React.FC<IdeApiDocsDrawerProps> = ({
  isPython,
  indicatorsCatalog,
  onInsertSnippet,
  onClose,
}) => {
  return (
    <div
      style={{
        maxHeight: 240,
        overflowY: "auto",
        background: "var(--panel)",
        borderBottom: "1px solid var(--border-strong)",
        padding: "10px 12px",
      }}
    >
      <div className="card-title">
        <span>
          Advanced Orders, ONNX Tensors &amp; Native Rust Indicators ({isPython ? "Python QCAlgorithm" : "Rhai"})
        </span>
        <button className="btn-ghost btn-sm" onClick={onClose}>
          Close
        </button>
      </div>
      <div
        style={{
          display: "grid",
          gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 220px), 1fr))",
          gap: 8,
          marginBottom: 10,
        }}
      >
        {ORDER_SNIPPETS.map((sn) => (
          <div
            key={sn.title}
            style={{
              padding: 8,
              borderRadius: 7,
              border: "1px solid var(--border)",
              background: "var(--bg-elevated)",
            }}
          >
            <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 4 }}>
              <strong style={{ fontSize: 11.5 }}>{sn.title}</strong>
              <button
                className="btn-sm btn-accent"
                onClick={() => onInsertSnippet(isPython ? sn.py : sn.rhai)}
              >
                Insert
              </button>
            </div>
            <div className="muted" style={{ fontSize: 11 }}>
              {sn.desc}
            </div>
          </div>
        ))}
      </div>
      <div className="table-scroll">
        <table className="data-table">
          <thead>
            <tr>
              <th>Indicator</th>
              <th>Category</th>
              <th>Call Syntax</th>
              <th>Description</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            {indicatorsCatalog.map((ind) => {
              const call = isPython ? ind.python_call : ind.rhai_call;
              return (
                <tr key={ind.code}>
                  <td style={{ fontWeight: 600 }}>{ind.name}</td>
                  <td>
                    <span className="badge badge-muted">{ind.category}</span>
                  </td>
                  <td className="mono" style={{ fontSize: 11, color: "var(--accent)" }}>
                    {call}
                  </td>
                  <td className="muted" style={{ fontSize: 11 }}>
                    {ind.description}
                  </td>
                  <td>
                    <button className="btn-sm" onClick={() => onInsertSnippet(call)}>
                      Insert
                    </button>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
};
