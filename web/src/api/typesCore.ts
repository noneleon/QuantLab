import type { PortfolioGreeks } from "./typesWorkstation";

export type StrategyLanguage = "rhai" | "python";
export type Resolution = "tick" | "second" | "minute" | "hour" | "daily";
export type AssetClass = "equity" | "crypto" | "futures" | "forex" | "option_contract" | "custom";
export type DataProvenance = "real_historical" | "live_recorded" | "synthetic" | "sample";
export type BrokeragePreset =
  | "custom"
  | "interactive_brokers"
  | "binance_spot"
  | "binance_futures"
  | "hft_maker_rebate"
  | "zero_commission"
  | "us_equity_zero_comm_reg";
export type DataNormalizationMode = "raw" | "split_adjusted" | "adjusted" | "total_return";
export type SlippageModel =
  | { mode: "fixed_bps" }
  | {
      mode: "square_root_adv";
      impact_coeff?: number;
      adv_lookback_bars?: number;
      max_bar_participation_pct?: number | null;
    };
export type AccountType = "margin" | "cash";
export type MarginModel =
  | "reg_t_standard"
  | "portfolio_margin_tims"
  | "crypto_unified_cross_margin";
export type IpcWireFormat = "msg_pack_binary" | "ndjson";
export type BarFillMode = "next_bar_open" | "same_bar_close";
export type ExecutionVenue =
  | "local_paper"
  | "ibkr_paper"
  | "ibkr_live"
  | "binance_spot_testnet"
  | "binance_spot_live"
  | "binance_futures_testnet"
  | "binance_futures_live"
  | "bybit_testnet"
  | "bybit_live"
  | "okx_demo"
  | "okx_live"
  | "alpaca_paper"
  | "alpaca_live"
  | "deribit_testnet"
  | "deribit_live";
export type IbkrTradingMode = "paper" | "live";

export interface BrokerVenueDescriptor {
  venue: ExecutionVenue;
  label: string;
  provider_id: string;
  is_live: boolean;
  requires_credentials: boolean;
  requires_passphrase: boolean;
  default_rest_url: string;
  default_ws_url: string;
}

export interface CredentialProfileMeta {
  id: string;
  label: string;
  provider: string;
  is_testnet: boolean;
  account_hint: string;
  has_api_key: boolean;
  has_api_secret: boolean;
  has_passphrase: boolean;
  updated_at: string;
}

export interface IbkrContractOverride {
  symbol?: string | null;
  sec_type?: string | null;
  exchange?: string | null;
  primary_exchange?: string | null;
  currency?: string | null;
  contract_month?: string | null;
  local_symbol?: string | null;
  trading_class?: string | null;
  multiplier?: string | null;
  con_id?: number | null;
  strike?: number | null;
  right?: string | null;
}

export interface IbkrConfig {
  host: string;
  port: number;
  client_id: number;
  mode: IbkrTradingMode;
  expected_account: string;
  arm_live_trading: boolean;
  sec_type: string;
  exchange: string;
  primary_exchange: string;
  currency: string;
  contract_month: string;
  market_data_type: number;
  outside_rth: boolean;
  global_cancel_on_kill_switch: boolean;
  tick_by_tick_hft?: boolean;
  contracts?: Record<string, IbkrContractOverride>;
  auto_reconnect?: boolean;
  reconnect_initial_backoff_ms?: number;
  reconnect_max_backoff_ms?: number;
  reconnect_max_window_secs?: number;
}

export interface IbkrOpenOrderSummary {
  order_id: number;
  perm_id: number;
  client_id: number;
  account: string;
  symbol: string;
  sec_type: string;
  action: string;
  quantity: number;
  order_type: string;
  limit_price: number | null;
  aux_price: number | null;
  status: string;
  order_ref: string;
}

export interface IbkrPositionSummary {
  account: string;
  symbol: string;
  sec_type: string;
  currency: string;
  quantity: number;
  avg_cost: number;
}

export interface IbkrConnectionStatus {
  connected: boolean;
  host: string;
  port: number;
  client_id: number;
  mode: IbkrTradingMode;
  server_version: number;
  connection_time: string;
  managed_accounts: string[];
  verified_account: string;
  next_valid_order_id: number;
  account_values: Record<string, string>;
  net_liquidation: number | null;
  total_cash: number | null;
  buying_power: number | null;
  unrealized_pnl: number | null;
  realized_pnl: number | null;
  positions: IbkrPositionSummary[];
  open_orders: IbkrOpenOrderSummary[];
  warnings: string[];
  latency_ms: number;
}

export type DatasetSchemaKind = "bars" | "ticks" | "order_book_l2" | "option_chain";
export type MarketFeedSource =
  | "simulated_tick"
  | "binance_ws"
  | "binance_hft_l2"
  | "bybit_ws"
  | "okx_ws"
  | "alpaca_ws"
  | "deribit_ws"
  | "ibkr_tws";

export interface SymbolProperties {
  symbol: string;
  asset_class: AssetClass;
  quote_currency: string;
  fx_rate_to_base: number;
  contract_multiplier: number;
  tick_size: number;
  lot_size: number;
  min_order_qty: number;
  min_notional: number;
  initial_margin_rate: number;
  maintenance_margin_rate: number;
  short_borrow_bps_ann?: number;
}

export type CorporateAction =
  | { symbol: string; ts_ns: number; action_type: "split"; ratio: number }
  | { symbol: string; ts_ns: number; action_type: "dividend"; cash_per_share: number }
  | { symbol: string; ts_ns: number; action_type: "funding_rate"; rate_bps: number }
  | {
      symbol: string;
      ts_ns: number;
      action_type: "futures_roll";
      price_offset: number;
      next_contract?: string;
    };

export interface HealthInfo {
  status: string;
  engine: string;
  runtimes: {
    rhai: { available: boolean; latency_class: string };
    python: { available: boolean; executable: string | null; latency_class: string };
    ibkr_tws_socket?: { available: boolean; protocol: string };
  };
  counts: {
    projects: number;
    datasets: number;
    backtests: number;
    active_paper_sessions: number;
    active_recorders?: number;
    indicators?: number;
  };
  cpu_cores: number;
}

export interface IndicatorDescriptor {
  code: string;
  name: string;
  category: string;
  overlay: boolean;
  rhai_call: string;
  python_call: string;
  description: string;
}

export interface AdapterDescriptor {
  id: string;
  name: string;
  category: string;
  status: string;
  latency_class: string;
  description: string;
  endpoint: string;
}

export interface ProjectManifest {
  name: string;
  description: string;
  language: StrategyLanguage;
  entry_file: string;
  default_dataset: string;
  resolution?: Resolution;
  parameters: Record<string, unknown>;
  symbol_properties?: Record<string, SymbolProperties>;
  tags: string[];
  updated_at: string;
}

export interface ProjectFileInfo {
  path: string;
  size_bytes: number;
  sha256: string;
}

export interface StrategyProject {
  id: string;
  manifest: ProjectManifest;
  files: ProjectFileInfo[];
  tree_hash: string;
}

export interface ProjectFileContent {
  path: string;
  content: string;
  sha256: string;
}

export interface ValidationOutcome {
  ok: boolean;
  language: StrategyLanguage;
  compile_ms: number;
  diagnostics: { file: string; severity: string; message: string }[];
}

export interface DatasetInfo {
  id: string;
  name: string;
  description: string;
  asset_class: AssetClass;
  resolution: Resolution;
  provenance: DataProvenance;
  is_tick: boolean;
  schema_kind?: DatasetSchemaKind;
  symbols: string[];
  row_count: number;
  start_ts_ns: number | null;
  end_ts_ns: number | null;
  content_hash: string;
  file_path: string;
  file_size_bytes?: number;
  created_at: string;
  warnings: string[];
  symbol_properties?: Record<string, SymbolProperties>;
  corporate_actions?: CorporateAction[];
  fundamentals?: Record<string, unknown>[];
  earnings_events?: Record<string, unknown>[];
  constituent_windows?: Record<string, { start_ts_ns: number; end_ts_ns?: number | null }>;
}

export interface Bar {
  symbol: string;
  ts_ns: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

export interface Tick {
  symbol: string;
  ts_ns: number;
  price: number;
  size: number;
  bid: number;
  ask: number;
  bid_size: number;
  ask_size: number;
}

export interface OrderBookLevel {
  price: number;
  size: number;
}

export interface OrderBookSnapshot {
  symbol: string;
  ts_ns: number;
  bids: OrderBookLevel[];
  asks: OrderBookLevel[];
  seq_id?: number | null;
}

export interface DatasetSummary {
  info: DatasetInfo;
  preview_bars: Bar[];
  preview_ticks: Tick[];
  preview_orderbooks?: OrderBookSnapshot[];
}

export type FeeModel = "standard" | "us_equity_reg" | "china_ashare" | "hkex_equity";
export type TaxLotMethod = "average_cost" | "fifo" | "lifo" | "hifo";
export type ExchangeCalendar =
  | "crypto24x7"
  | "nyse"
  | "cme"
  | "fx24x5"
  | "hkex"
  | "sse_szse"
  | "lse"
  | "tse";

export interface ExecutionConfig {
  initial_cash: number;
  base_currency?: string;
  fee_bps: number;
  maker_fee_bps?: number | null;
  taker_fee_bps?: number | null;
  min_fee: number;
  slippage_bps: number;
  spread_bps: number;
  allow_short: boolean;
  max_leverage: number;
  brokerage_preset: BrokeragePreset;
  account_type: AccountType;
  warmup_bars: number;
  bar_fill_mode?: BarFillMode;
  simulated_latency_us?: number;
  queue_position_model?: boolean;
  annual_margin_rate?: number;
  annual_short_borrow_rate?: number;
  default_short_borrow_bps_ann?: number;
  auto_fx_sweep?: boolean;
  fx_spread_bps?: number;
  fx_borrow_apr_bps?: number;
  data_normalization?: DataNormalizationMode;
  slippage_model?: SlippageModel;
  allow_extended_hours?: boolean;
  enforce_t1_settlement?: boolean;
  allow_unsettled_buys?: boolean;
  enforce_gfv_block?: boolean;
  enforce_pdt?: boolean;
  enforce_reg_t_eod?: boolean;
  enforce_ssr?: boolean;
  enable_us_reg_fees?: boolean;
  commission_per_share?: number;
  fee_model?: FeeModel;
  china_ashare_stamp_duty_bps?: number;
  exchange_calendar?: ExchangeCalendar | null;
  tax_lot_method?: TaxLotMethod;
  enable_wash_sale_tracking?: boolean;
  enable_drip?: boolean;
  dividend_withholding_tax_rate?: number;
  streaming_threshold_rows?: number;
  use_streaming_replay?: boolean;
  ipc_wire_format?: IpcWireFormat;
  strict_trade_queue_depletion?: boolean;
  cancel_queue_position_ratio?: number;
  maker_adverse_selection_bps?: number;
  auto_hedge?: AutoHedgeConfig;
  margin_model?: MarginModel;
  collateral_haircuts?: Record<string, number>;
  cancel_on_disconnect_timeout_secs?: number | null;
  symbol_properties?: Record<string, SymbolProperties>;
  corporate_actions?: CorporateAction[];
  start_ts_ns?: number | null;
  end_ts_ns?: number | null;
  max_events?: number | null;
}

export type AutoHedgeMode =
  | "disabled"
  | "delta_neutral"
  | "beta_neutral"
  | "delta_and_beta"
  | "delta_gamma"
  | "delta_vega"
  | "delta_gamma_vega";
export type AutoHedgeExecutionStyle =
  | "market"
  | "twap_slice"
  | { kind: "market" }
  | { kind: "twap_slice"; duration_secs: number; slice_count: number };

export interface AutoHedgeConfig {
  mode: AutoHedgeMode;
  hedge_symbol: string;
  delta_tolerance?: number;
  beta_tolerance?: number;
  gamma_tolerance?: number;
  vega_tolerance?: number;
  target_option_dte_range?: [number, number];
  max_option_spread_pct?: number;
  min_hedge_interval_secs?: number;
  target_delta?: number;
  target_beta?: number;
  deadband_notional_usd?: number;
  deadband_beta?: number;
  cooldown_secs?: number;
  execution_style?: AutoHedgeExecutionStyle;
}

export interface RiskConfig {
  max_order_qty: number;
  max_order_notional: number;
  max_position_weight: number;
  max_drawdown_pct: number;
  fat_finger_bps: number;
  kill_switch_active: boolean;
  max_daily_loss_usd?: number;
  max_daily_loss_pct?: number;
  auto_flatten_on_daily_loss?: boolean;
  max_orders_per_sec?: number;
  max_orders_per_min?: number;
  max_cancel_to_fill_ratio?: number;
  cancel_ratio_min_orders?: number;
  max_realized_slippage_bps?: number;
  max_abs_delta_dollars?: number;
  max_abs_gamma_dollars?: number;
  max_abs_vega_dollars?: number;
  max_portfolio_var_99_pct?: number | null;
  max_portfolio_cvar_99_pct?: number | null;
  max_portfolio_abs_beta?: number | null;
  max_sector_net_exposure_pct?: number | null;
  max_margin_utilization_pct?: number | null;
  min_liquidation_distance_pct?: number | null;
}

export type AlertChannelKind = "webhook" | "telegram" | "discord" | "slack";

export interface AlertChannelConfig {
  id: string;
  kind: AlertChannelKind;
  label: string;
  enabled: boolean;
  secret_profile_id: string;
  telegram_chat_id: string;
}

export interface AlertConfig {
  enabled: boolean;
  dedup_window_secs: number;
  eod_summary_hour_utc: number;
  channels: AlertChannelConfig[];
}

export interface AlertDeliveryResult {
  channel_id: string;
  kind: AlertChannelKind;
  ok: boolean;
  detail: string;
}

export interface MatchedTradeComparison {
  live_ts_ns: number;
  backtest_ts_ns: number;
  symbol: string;
  side: string;
  quantity: number;
  live_price: number;
  backtest_price: number;
  shortfall_bps: number;
  fee_diff: number;
}

export interface ReconciliationReport {
  session_id: string;
  project_id: string;
  symbol: string;
  ticks_replayed: number;
  live_order_count: number;
  backtest_order_count: number;
  live_fill_count: number;
  backtest_fill_count: number;
  matched_fill_count: number;
  signal_match_rate_pct: number;
  avg_implementation_shortfall_bps: number;
  fee_variance_usd: number;
  live_pnl: number;
  backtest_pnl: number;
  pnl_drift_usd: number;
  live_p50_us: number;
  backtest_p50_us: number;
  latency_delta_p50_us: number;
  live_p99_us: number;
  backtest_p99_us: number;
  matched_trades: MatchedTradeComparison[];
  generated_at: string;
}

export interface LatencyBucket {
  label: string;
  upper_bound_us: number;
  count: number;
}

export interface LatencyReport {
  sample_count: number;
  total_elapsed_ms: number;
  events_per_sec: number;
  min_us: number;
  mean_us: number;
  p50_us: number;
  p95_us: number;
  p99_us: number;
  p999_us: number;
  max_us: number;
  sub_ms_pct: number;
  order_transport?: string;
  ws_order_rtt_us?: number;
  buckets: LatencyBucket[];
}

export interface BacktestMetrics {
  initial_cash: number;
  final_equity: number;
  net_profit: number;
  total_return_pct: number;
  cagr_pct: number;
  sharpe_ratio: number;
  sortino_ratio: number;
  calmar_ratio: number;
  max_drawdown_pct: number;
  annualized_volatility_pct: number;
  total_trades: number;
  closed_trades: number;
  winning_trades: number;
  losing_trades: number;
  win_rate_pct: number;
  profit_factor: number;
  avg_win: number;
  avg_loss: number;
  payoff_ratio: number;
  expectancy: number;
  max_consecutive_wins: number;
  max_consecutive_losses: number;
  avg_trade_duration_secs: number;
  total_fees: number;
  total_slippage: number;
  turnover: number;
  exposure_pct: number;
  events_processed: number;
  benchmark_return_pct: number | null;
  alpha_pct: number;
  beta: number;
  information_ratio: number;
  var_95_pct: number;
  cvar_95_pct: number;
  var_99_pct?: number;
  cvar_99_pct?: number;
  portfolio_beta?: number;
  ulcer_index: number;
  skewness: number;
  kurtosis: number;
  tail_ratio: number;
  maker_fills?: number;
  taker_fills?: number;
  maker_ratio_pct?: number;
  order_to_trade_ratio?: number;
  total_carry_cost?: number;
  total_dividend_cash?: number;
  total_funding_cash?: number;
  base_currency?: string;
  cash_balances?: Record<string, number>;
  portfolio_greeks?: PortfolioGreeks | null;
  stress_margin_req?: number;
  equity_attribution?: EquityAttributionReport | null;
}

export interface BrinsonSectorAttributionRow {
  sector: string;
  portfolio_weight_pct: number;
  benchmark_weight_pct: number;
  portfolio_return_pct: number;
  benchmark_return_pct: number;
  allocation_effect_pct: number;
  selection_effect_pct: number;
  interaction_effect_pct: number;
  total_active_effect_pct: number;
}

export interface EquityAttributionReport {
  long_realized_pnl: number;
  short_realized_pnl: number;
  long_trades: number;
  short_trades: number;
  long_win_rate_pct: number;
  short_win_rate_pct: number;
  avg_gross_exposure_pct: number;
  avg_net_exposure_pct: number;
  max_gross_exposure_pct: number;
  annualized_turnover_pct: number;
  tracking_error_pct?: number | null;
  active_share_pct?: number | null;
  total_active_return_pct?: number | null;
  brinson_sectors: BrinsonSectorAttributionRow[];
}

export interface EquityPoint {
  ts_ns: number;
  equity: number;
  cash: number;
  drawdown_pct: number;
  benchmark: number | null;
}

export interface RoundTripTrade {
  symbol: string;
  direction: string;
  entry_ts_ns: number;
  exit_ts_ns: number;
  duration_secs: number;
  quantity: number;
  entry_price: number;
  exit_price: number;
  gross_pnl: number;
  net_pnl: number;
  return_pct: number;
  fees: number;
}

export interface MonthlyReturnCell {
  year: number;
  month: number;
  return_pct: number;
}

export interface RollingMetricPoint {
  ts_ns: number;
  rolling_sharpe: number;
  rolling_vol_pct: number;
}

export interface Order {
  id: string;
  client_order_id: string;
  symbol: string;
  side: "buy" | "sell";
  order_type: "market" | "limit" | "stop" | "stop_limit" | "trailing_stop";
  quantity: number;
  filled_qty: number;
  avg_fill_price: number;
  limit_price: number | null;
  stop_price: number | null;
  trailing_pct?: number | null;
  oco_group?: string | null;
  status: string;
  fee: number;
  slippage: number;
  created_ts_ns: number;
  updated_ts_ns: number;
  reject_reason: string | null;
  tag: string;
}

export interface Fill {
  fill_id: string;
  order_id: string;
  symbol: string;
  side: "buy" | "sell";
  quantity: number;
  price: number;
  fee: number;
  slippage: number;
  ts_ns: number;
  realized_pnl: number;
  is_maker?: boolean;
}

export interface LogEntry {
  ts_ns: number;
  level: string;
  message: string;
}

export interface PlotPoint {
  ts_ns: number;
  chart: string;
  series: string;
  value: number;
}

export type AlgoOrderParamsDto =
  | {
      algo: "twap";
      duration_secs: number;
      slice_count: number;
      jitter_pct?: number;
      urgency?: "passive_post_only" | "midpoint_or_touch_peg" | "aggressive_cross_on_lag";
    }
  | {
      algo: "vwap";
      duration_secs: number;
      bucket_count: number;
      profile?: "historical_intraday_curve" | "uniform_fallback";
      microstructure_tilt?: boolean;
      max_lag_pct?: number;
    }
  | {
      algo: "pov";
      participation_rate: number;
      min_child_qty?: number;
      max_child_qty?: number;
    }
  | {
      algo: "iceberg";
      display_qty: number;
      display_variance_pct?: number;
      post_only?: boolean;
      replenish_delay_ms?: number;
      prefer_venue_native?: boolean;
    }
  | {
      algo: "implementation_shortfall";
      duration_secs: number;
      slice_count: number;
      risk_aversion: number;
      temp_impact_bps: number;
      perm_impact_bps?: number;
      volatility_ann?: number | null;
      adaptive_recompute?: boolean;
    };

export interface AlgoOrderSpecDto {
  parent_id?: string | null;
  symbol: string;
  side: "buy" | "sell";
  total_quantity: number;
  limit_price?: number | null;
  params: AlgoOrderParamsDto;
  venue?: string | null;
  tag?: string;
}

export interface ParentAlgoOrder {
  parent_id: string;
  symbol: string;
  side: "buy" | "sell";
  total_quantity: number;
  filled_qty: number;
  remaining_qty: number;
  status: "active" | "paused" | "completed" | "cancelled" | "risk_halted";
  params: {
    algo: "twap" | "vwap" | "pov" | "iceberg" | "implementation_shortfall";
    [key: string]: unknown;
  };
  limit_price?: number | null;
  native_routed?: boolean;
  child_orders_submitted: number;
  active_child_order_ids: string[];
  arrival_mid_price: number;
  exec_vwap: number;
  market_interval_vwap: number;
  implementation_shortfall_bps: number;
  vwap_slippage_bps: number;
  total_fees: number;
  reject_reason?: string | null;
  created_ts_ns: number;
  updated_ts_ns: number;
  tag: string;
}

export interface BacktestRunRecord {
  id: string;
  project_id: string;
  project_name: string;
  language: StrategyLanguage;
  strategy_hash: string;
  dataset_name: string;
  dataset_hash: string;
  provenance: DataProvenance;
  status: string;
  error: string | null;
  parameters: Record<string, unknown>;
  execution: ExecutionConfig;
  created_at: string;
  metrics: BacktestMetrics;
  latency: LatencyReport;
  equity_curve: EquityPoint[];
  chart_bars: Bar[];
  orders: Order[];
  fills: Fill[];
  round_trips: RoundTripTrade[];
  monthly_returns: MonthlyReturnCell[];
  rolling_metrics: RollingMetricPoint[];
  logs: LogEntry[];
  plots: PlotPoint[];
  algo_orders?: ParentAlgoOrder[];
}

export interface OptionContractQuoteDto {
  symbol: string;
  underlying: string;
  expiry_ymd: number;
  expiry_ts_ns: number;
  strike: number;
  right: "call" | "put";
  multiplier: number;
  bid: number;
  ask: number;
  volume: number;
  open_interest: number;
  mark_iv: number;
  greeks?: {
    delta: number;
    gamma: number;
    theta_per_day: number;
    vega_per_vol_pt: number;
    rho: number;
    vanna: number;
    volga: number;
    charm_per_day?: number;
    veta_per_year?: number;
  } | null;
}

export interface SviSmileDto {
  expiry_ymd: number;
  t_years: number;
  a: number;
  b: number;
  rho: number;
  m: number;
  sigma: number;
}

export interface OptionChainResponse {
  underlying: string;
  ts_ns: number;
  underlying_price: number;
  risk_free_rate: number;
  dividend_yield: number;
  snapshot_count: number;
  contracts: OptionContractQuoteDto[];
  svi_smiles: SviSmileDto[];
}
