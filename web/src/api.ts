import type { ExecutionConfig, ExecutionVenue, IbkrConfig } from "./api/typesCore";

export * from "./api/typesCore";
export * from "./api/typesWorkstation";
export * from "./api/endpoints";

export const DEFAULT_IBKR_CONFIG: IbkrConfig = {
  host: "127.0.0.1",
  port: 7497,
  client_id: 17,
  mode: "paper",
  expected_account: "",
  arm_live_trading: false,
  sec_type: "STK",
  exchange: "SMART",
  primary_exchange: "",
  currency: "USD",
  contract_month: "",
  market_data_type: 3,
  outside_rth: false,
  global_cancel_on_kill_switch: false,
  tick_by_tick_hft: false,
  auto_reconnect: true,
};

export const DEFAULT_EXECUTION: ExecutionConfig = {
  initial_cash: 100000,
  base_currency: "USD",
  fee_bps: 2.0,
  min_fee: 0.0,
  slippage_bps: 1.5,
  spread_bps: 1.0,
  allow_short: true,
  max_leverage: 2.0,
  brokerage_preset: "custom",
  account_type: "margin",
  margin_model: "reg_t_standard",
  warmup_bars: 0,
  bar_fill_mode: "next_bar_open",
  simulated_latency_us: 0,
  queue_position_model: false,
  annual_margin_rate: 0,
  annual_short_borrow_rate: 0,
  ipc_wire_format: "msg_pack_binary",
  start_ts_ns: null,
  end_ts_ns: null,
  max_events: null,
};

export function wsUrl(path: string): string {
  const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
  return `${proto}//${window.location.host}${path}`;
}

export function fmtUsd(v: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  }).format(v);
}

export function fmtPct(v: number, digits = 2): string {
  const sign = v > 0 ? "+" : "";
  return `${sign}${v.toFixed(digits)}%`;
}

export function fmtLatencyUs(us: number): string {
  if (us < 1000) return `${us.toFixed(1)} μs`;
  return `${(us / 1000).toFixed(2)} ms`;
}

export function fmtBytes(bytes?: number | null): string {
  if (!bytes || bytes <= 0) return "0 B";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

export function fmtTimeShort(tsNs: number): string {
  if (!tsNs) return "--:--:--";
  const d = new Date(Math.floor(tsNs / 1_000_000));
  return d.toISOString().slice(11, 19);
}

export function fmtDateTime(tsNs: number): string {
  if (!tsNs) return "—";
  const d = new Date(Math.floor(tsNs / 1_000_000));
  return d.toISOString().replace("T", " ").slice(0, 19);
}

export function fmtProvenance(p: string): string {
  switch (p) {
    case "real_historical":
      return "Real Historical";
    case "live_recorded":
      return "Live Recorded";
    case "synthetic":
      return "Synthetic Sim";
    case "sample":
      return "Sample Data";
    default:
      return p;
  }
}

export function fmtAdapterStatus(status: string): { label: string; badgeClass: string } {
  switch (status) {
    case "active":
      return { label: "Active", badgeClass: "badge-ok" };
    case "pluggable_ready":
      return { label: "Ready", badgeClass: "badge-python" };
    case "pluggable_scaffold":
      return { label: "Scaffold", badgeClass: "badge-warn" };
    default:
      return { label: status, badgeClass: "badge-muted" };
  }
}

export function fmtExecutionVenue(venue?: ExecutionVenue): {
  label: string;
  badgeClass: string;
} {
  switch (venue) {
    case "ibkr_live":
      return { label: "IBKR LIVE", badgeClass: "badge-bad" };
    case "ibkr_paper":
      return { label: "IBKR PAPER", badgeClass: "badge-python" };
    case "binance_spot_testnet":
      return { label: "BINANCE SPOT TESTNET", badgeClass: "badge-rhai" };
    case "binance_spot_live":
      return { label: "BINANCE SPOT LIVE", badgeClass: "badge-bad" };
    case "binance_futures_testnet":
      return { label: "BINANCE FUT TESTNET", badgeClass: "badge-rhai" };
    case "binance_futures_live":
      return { label: "BINANCE FUT LIVE", badgeClass: "badge-bad" };
    case "bybit_testnet":
      return { label: "BYBIT TESTNET", badgeClass: "badge-rhai" };
    case "bybit_live":
      return { label: "BYBIT LIVE", badgeClass: "badge-bad" };
    case "okx_demo":
      return { label: "OKX DEMO", badgeClass: "badge-rhai" };
    case "okx_live":
      return { label: "OKX LIVE", badgeClass: "badge-bad" };
    case "alpaca_paper":
      return { label: "ALPACA PAPER", badgeClass: "badge-python" };
    case "alpaca_live":
      return { label: "ALPACA LIVE", badgeClass: "badge-bad" };
    case "deribit_testnet":
      return { label: "DERIBIT TESTNET", badgeClass: "badge-rhai" };
    case "deribit_live":
      return { label: "DERIBIT LIVE", badgeClass: "badge-bad" };
    default:
      return { label: "LOCAL PAPER", badgeClass: "badge-ok" };
  }
}

export function parseDiagnosticLine(message: string): number | null {
  if (!message) return null;
  const m = message.match(/\bline\s+(\d+)\b/i) ?? message.match(/:(\d+):\d+/);
  if (!m?.[1]) return null;
  const n = Number(m[1]);
  return Number.isFinite(n) && n >= 1 ? n : null;
}
