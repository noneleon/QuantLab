export type StrategyLanguage = "rhai" | "python";
export type Resolution = "tick" | "second" | "minute" | "hour" | "daily";
export type AssetClass = "equity" | "crypto" | "futures" | "forex" | "custom";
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

export type DatasetSchemaKind = "bars" | "ticks" | "order_book_l2" | "option_chain";
export type MarketFeedSource =
  | "simulated_tick"
  | "binance_ws"
  | "binance_hft_l2"
  | "bybit_ws"
  | "okx_ws"
  | "alpaca_ws"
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
  strict_trade_queue_depletion?: boolean;
  cancel_queue_position_ratio?: number;
  maker_adverse_selection_bps?: number;
  auto_hedge?: AutoHedgeConfig;
  symbol_properties?: Record<string, SymbolProperties>;
  corporate_actions?: CorporateAction[];
  start_ts_ns?: number | null;
  end_ts_ns?: number | null;
  max_events?: number | null;
}

export type AutoHedgeMode = "disabled" | "delta_neutral" | "beta_neutral" | "delta_and_beta";
export type AutoHedgeExecutionStyle = "market" | "twap_slice";

export interface AutoHedgeConfig {
  mode: AutoHedgeMode;
  hedge_symbol: string;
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
  max_portfolio_var_99_pct?: number;
  max_portfolio_cvar_99_pct?: number;
  max_portfolio_abs_beta?: number;
  max_sector_net_exposure_pct?: number;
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

export interface ParentAlgoOrder {
  parent_id: string;
  symbol: string;
  side: "buy" | "sell";
  total_quantity: number;
  filled_qty: number;
  remaining_qty: number;
  status: "active" | "paused" | "completed" | "cancelled" | "risk_halted";
  params: { algo: "twap" | "vwap" | "pov" | "iceberg"; [key: string]: unknown };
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

export interface BacktestSummaryItem {
  id: string;
  project_id: string;
  project_name: string;
  language: string;
  dataset_name: string;
  provenance: string;
  status: string;
  created_at: string;
  total_return_pct: number;
  sharpe_ratio: number;
  max_drawdown_pct: number;
  total_trades: number;
  p50_us: number;
  p99_us: number;
  events_per_sec: number;
}

export interface MonteCarloBandPoint {
  step: number;
  p5: number;
  p25: number;
  p50: number;
  p75: number;
  p95: number;
}

export interface MonteCarloResult {
  iterations: number;
  horizon_steps: number;
  initial_equity: number;
  p5_final_equity: number;
  p50_final_equity: number;
  p95_final_equity: number;
  prob_profit_pct: number;
  prob_drawdown_gt_20_pct: number;
  median_max_drawdown_pct: number;
  p95_max_drawdown_pct: number;
  fan_chart: MonteCarloBandPoint[];
}

export interface SymbolResearchStats {
  symbol: string;
  bar_count: number;
  start_price: number;
  end_price: number;
  total_return_pct: number;
  annualized_vol_pct: number;
  sharpe_est: number;
  max_drawdown_pct: number;
  skewness: number;
  kurtosis: number;
  var_95_pct: number;
  autocorr_lag1: number;
}

export interface ResearchReport {
  dataset: string;
  primary_symbol: string;
  symbols: string[];
  primary_bars: Bar[];
  symbol_stats: SymbolResearchStats[];
  normalized_prices: { symbol: string; points: [number, number][] }[];
  correlation_matrix: number[][];
  return_histogram: { center_pct: number; label: string; count: number }[];
  indicator_outputs: {
    label: string;
    overlay: boolean;
    points: [number, number][];
    aux_series: Record<string, [number, number][]>;
  }[];
  catalog_indicators: IndicatorDescriptor[];
}

export type AllocationMode =
  | "equal_weight"
  | "inverse_volatility"
  | "custom"
  | "max_sharpe"
  | "min_variance"
  | "min_cvar"
  | "hrp";

export interface PortfolioCombineResult {
  initial_capital: number;
  mode: AllocationMode;
  allocations: {
    run_id: string;
    project_id?: string;
    project_name: string;
    primary_symbol?: string;
    weight: number;
    standalone_return_pct: number;
    standalone_sharpe: number;
    standalone_max_dd_pct: number;
  }[];
  combined_equity: EquityPoint[];
  metrics: BacktestMetrics;
  correlation_matrix: number[][];
  avg_standalone_dd_pct: number;
  drawdown_reduction_pct: number;
  total_turnover_pct?: number;
  total_rebalance_cost_usd?: number;
  rebalance_count?: number;
}

export interface MetaPortfolioSpec {
  id: string;
  name: string;
  mode: AllocationMode;
  initial_capital: number;
  rebalance_every_steps: number;
  rebalance_cost_bps: number;
  components: {
    project_id: string;
    project_name: string;
    symbol: string;
    weight: number;
    parameters?: Record<string, unknown>;
  }[];
  execution?: ExecutionConfig;
  risk?: RiskConfig | null;
  execution_venue?: ExecutionVenue;
  feed_source?: MarketFeedSource;
  credential_profile?: string | null;
  arm_live_trading?: boolean;
  broker_endpoint_override?: string | null;
  ws_endpoint_override?: string | null;
  ibkr?: Partial<IbkrConfig>;
  created_at: string;
}

export interface ParamRange {
  name: string;
  min: number;
  max: number;
  step: number;
  is_int: boolean;
}

export interface OptimizationTrial {
  trial_index: number;
  parameters: Record<string, unknown>;
  objective_value: number;
  total_return_pct: number;
  sharpe_ratio: number;
  sortino_ratio: number;
  max_drawdown_pct: number;
  win_rate_pct: number;
  total_trades: number;
  p99_us: number;
  oos_return_pct: number | null;
  oos_sharpe: number | null;
}

export interface WalkForwardFold {
  fold_index: number;
  is_start_ts: number;
  is_end_ts: number;
  oos_start_ts: number;
  oos_end_ts: number;
  best_parameters: Record<string, unknown>;
  is_sharpe: number;
  oos_sharpe: number;
  oos_return_pct: number;
  oos_max_dd_pct: number;
  efficiency_ratio: number;
}

export interface OptimizationResult {
  id: string;
  project_id: string;
  project_name: string;
  dataset_name: string;
  method: "grid" | "random" | "latin_hypercube" | "bayesian_tpe";
  objective: string;
  elapsed_ms: number;
  trial_count: number;
  total_grid_size?: number;
  grid_truncated?: boolean;
  created_at: string;
  best_trial: OptimizationTrial | null;
  trials: OptimizationTrial[];
  walk_forward_mode?: "single" | "rolling" | "anchored" | "combinatorial_purged_cv";
  walk_forward_folds?: WalkForwardFold[];
  stitched_oos_equity?: EquityPoint[];
  stitched_oos_metrics?: BacktestMetrics | null;
  deflated_sharpe_ratio?: number;
  expected_max_sharpe?: number;
  trial_sharpe_std?: number;
  pbo_estimate?: number;
  cpcv_oos_sharpe_p10?: number | null;
  cpcv_oos_sharpe_median?: number | null;
  cpcv_oos_sharpe_p90?: number | null;
  cpcv_path_count?: number;
  cpcv_path_sharpes?: number[];
  used_streaming?: boolean;
}

export type FactorPreset =
  | "momentum_roc"
  | "mean_reversion_zscore"
  | "rsi"
  | "realized_volatility"
  | "volume_shock"
  | "vwap_deviation"
  | "momentum_12m_1m"
  | "short_term_reversal"
  | "low_beta"
  | "idiosyncratic_volatility"
  | "value_earnings_yield"
  | "value_book_to_market"
  | "quality_roe"
  | "free_cash_flow_yield"
  | "earnings_surprise_pead";

export type WinsorizeMode =
  | { mode: "none" }
  | { mode: "mad"; k?: number }
  | { mode: "percentile"; lo?: number; hi?: number };

export type CompositeWeightMode =
  | "equal_weight"
  | "rank_average"
  | "ic_weighted"
  | "ic_ir_weighted"
  | "custom";

export interface CompositeFactorSpec {
  factors: FactorPreset[];
  weight_mode: CompositeWeightMode;
  custom_weights?: number[];
}

export interface PeriodICStats {
  period: number;
  mean_pearson_ic: number;
  mean_rank_ic: number;
  ic_std: number;
  ic_ir: number;
  t_stat: number;
  hit_rate_pct: number;
  rank_ic_series: [number, number][];
  rolling_rank_ic: [number, number][];
  quantile_mean_returns: number[];
  quantile_cumulative: [number, number][][];
  long_short_mean_return: number;
  long_short_cumulative: [number, number][];
  mean_turnover: number;
  mean_turnover_pct: number;
  fama_macbeth_mean_premium?: number;
  fama_macbeth_t_stat?: number;
  fama_macbeth_newey_west_t_stat?: number;
}

export interface FactorTearsheetReport {
  factor: string;
  lookback: number;
  direction: number;
  zscore_normalize: boolean;
  dataset_names: string[];
  symbols: string[];
  periods: number[];
  quantiles: number;
  observations: number;
  factor_autocorr_lag1: number;
  neutralized?: boolean;
  factor_weights?: Record<string, number>;
  by_period: Record<string, PeriodICStats>;
}

export type EquityMandateMode =
  | "long_only"
  | "dollar_neutral_long_short"
  | "active_extension_13030"
  | "benchmark_relative";

export interface EquityBasketAssetInput {
  symbol: string;
  alpha: number;
  beta?: number;
  sector?: string;
  adv_usd?: number | null;
  prev_weight?: number;
  benchmark_weight?: number;
  volatility?: number;
}

export interface EquityBasketOptimizeRequest {
  mandate: EquityMandateMode;
  assets: EquityBasketAssetInput[];
  risk_aversion?: number;
  capital_usd?: number;
  gross_leverage?: number;
  min_weight?: number;
  max_weight?: number;
  max_sector_net_weight?: number;
  max_sector_gross_weight?: number;
  min_portfolio_beta?: number | null;
  max_portfolio_beta?: number | null;
  turnover_penalty?: number;
  max_adv_pct?: number | null;
  covariance_model?: "diagonal" | "ledoit_wolf" | "barra_factor";
  dataset?: string | null;
}

export interface EquityBasketOptimizeResult {
  mandate: EquityMandateMode;
  weights: Record<string, number>;
  sector_net_exposures: Record<string, number>;
  sector_gross_exposures: Record<string, number>;
  gross_exposure: number;
  net_exposure: number;
  long_exposure: number;
  short_exposure: number;
  portfolio_beta: number;
  expected_alpha: number;
  estimated_turnover: number;
  estimated_tracking_error: number;
  iterations: number;
  converged: boolean;
  warnings: string[];
}

export type OptimizationJobStatus =
  | "running"
  | "completed"
  | "cancelled"
  | "failed";

export interface OptimizationJobSnapshot {
  job_id: string;
  project_id: string;
  dataset: string;
  method: "grid" | "random" | "latin_hypercube" | "bayesian_tpe";
  objective: string;
  status: OptimizationJobStatus;
  completed: number;
  total: number;
  pct: number;
  best_objective: number | null;
  elapsed_ms: number;
  created_at: string;
  finished_at: string | null;
  error: string | null;
  result_id: string | null;
  result?: OptimizationResult | null;
}

export interface Position {
  symbol: string;
  quantity: number;
  avg_cost: number;
  market_price: number;
  unrealized_pnl: number;
  realized_pnl: number;
  market_value: number;
}

export interface UnderlyingGreeks {
  underlying: string;
  net_delta_dollars: number;
  net_gamma_1pct_dollars: number;
  net_vega_1vol_dollars: number;
  net_theta_daily_dollars: number;
}

export interface PortfolioGreeks {
  net_delta_dollars: number;
  net_gamma_1pct_dollars: number;
  net_vega_1vol_dollars: number;
  net_theta_daily_dollars: number;
  by_underlying: Record<string, UnderlyingGreeks>;
}

export interface PortfolioSnapshot {
  ts_ns: number;
  cash: number;
  equity: number;
  holdings_value: number;
  unrealized_pnl: number;
  realized_pnl: number;
  total_fees: number;
  initial_margin_req?: number;
  maintenance_margin_req?: number;
  free_margin?: number;
  margin_call?: boolean;
  total_carry_cost?: number;
  total_dividend_cash?: number;
  total_funding_cash?: number;
  base_currency?: string;
  cash_balances?: Record<string, number>;
  portfolio_greeks?: PortfolioGreeks;
  stress_margin_req?: number;
  var_95_pct?: number;
  var_99_pct?: number;
  cvar_99_pct?: number;
  portfolio_beta?: number;
  positions: Record<string, Position>;
}

export interface MicrostructureSnapshot {
  symbol: string;
  ts_ns: number;
  bid: number;
  ask: number;
  bid_size: number;
  ask_size: number;
  mid_price: number;
  microprice: number;
  microprice_div_bps: number;
  spread_bps: number;
  obi_l1: number;
  obi_l5: number;
  ofi: number;
  ofi_zscore: number;
  tfi: number;
  vpin: number;
  realized_vol_bps: number;
  kyle_lambda: number;
  tick_rate_hz: number;
  ticks_seen: number;
}

export interface HftSignalAlphaRow {
  signal_name: string;
  ic_1_tick: number;
  ic_5_tick: number;
  ic_20_tick: number;
  ic_100_tick: number;
  hit_rate_5_tick_pct: number;
  top_quantile_edge_5_tick_bps: number;
}

export interface HftSeriesPoint {
  ts_ns: number;
  mid_price: number;
  microprice: number;
  microprice_div_bps: number;
  spread_bps: number;
  obi_l1: number;
  ofi_zscore: number;
  tfi: number;
  vpin: number;
  tick_rate_hz: number;
}

export interface MakerMarkoutPoint {
  horizon_secs: number;
  avg_bid_markout_bps: number;
  avg_ask_markout_bps: number;
  avg_combined_markout_bps: number;
  sample_count: number;
}

export interface HftMicrostructureReport {
  dataset: string;
  symbol: string;
  tick_count: number;
  duration_secs: number;
  avg_spread_bps: number;
  p95_spread_bps: number;
  avg_microprice_div_abs_bps: number;
  avg_vpin: number;
  max_vpin: number;
  toxic_flow_pct: number;
  avg_tick_rate_hz: number;
  peak_tick_rate_hz: number;
  avg_realized_vol_bps: number;
  avg_kyle_lambda: number;
  maker_markout_1s_bps?: number;
  maker_markout_5s_bps?: number;
  maker_markout_30s_bps?: number;
  maker_markout_curve?: MakerMarkoutPoint[];
  elapsed_ms: number;
  signal_alpha: HftSignalAlphaRow[];
  series: HftSeriesPoint[];
}

export interface HftLatencyTrial {
  latency_us: number;
  net_profit: number;
  total_return_pct: number;
  sharpe_ratio: number;
  max_drawdown_pct: number;
  total_trades: number;
  maker_fills: number;
  taker_fills: number;
  maker_ratio_pct: number;
  total_fees: number;
  order_to_trade_ratio: number;
  engine_p50_us: number;
  engine_p99_us: number;
}

export interface HftLatencySweepResult {
  project_id: string;
  project_name: string;
  dataset: string;
  elapsed_ms: number;
  alpha_half_life_us: number | null;
  trials: HftLatencyTrial[];
}

export interface OrderBookSnapshot {
  symbol: string;
  ts_ns: number;
  bids: OrderBookLevel[];
  asks: OrderBookLevel[];
  seq_id?: number | null;
}

export interface RecorderStartRequest {
  symbol: string;
  feed_source?: MarketFeedSource;
  dataset_prefix?: string;
  asset_class?: AssetClass;
  rotate_daily?: boolean;
  capture_l2?: boolean;
  capture_option_chain?: boolean;
  option_chain_interval_secs?: number;
  flush_every_events?: number;
  sim_interval_ms?: number;
  sim_start_price?: number;
  ibkr?: IbkrConfig;
  credential_profile?: string;
  ws_endpoint_override?: string;
}

export interface VenueBinding {
  alias: string;
  venue: ExecutionVenue;
  credential_profile?: string | null;
  arm_live_trading?: boolean;
}

export type LiveSessionStatus = "running" | "paused" | "stopped" | "crashed";

export interface LiveSessionRecord {
  session_id: string;
  config_json: string;
  status: LiveSessionStatus;
  portfolio_snapshot_json: string;
  risk_state_json: string;
  started_at: string;
  updated_at: string;
}

export type ContinuousRollRule =
  | { mode: "calendar_days_before_expiry"; days: number }
  | { mode: "volume_crossover"; consecutive_bars?: number }
  | { mode: "open_interest_crossover"; consecutive_bars?: number };

export type ContinuousAdjustmentMethod =
  | "panama_additive"
  | "ratio_multiplicative"
  | "unadjusted";

export interface ContinuousContractInput {
  symbol: string;
  dataset: string;
  expiry_ts_ns: number;
  open_interest?: number | null;
}

export interface ContinuousFuturesRequest {
  output_dataset: string;
  continuous_symbol: string;
  contracts: ContinuousContractInput[];
  roll_rule?: ContinuousRollRule;
  adjustment?: ContinuousAdjustmentMethod;
  asset_class?: AssetClass;
  resolution?: Resolution | null;
}

export interface ContinuousRollEvent {
  ts_ns: number;
  from_contract: string;
  to_contract: string;
  from_price: number;
  to_price: number;
  price_offset: number;
  ratio: number;
}

export interface RecorderSessionSnapshot {
  id: string;
  symbol: string;
  feed_source: MarketFeedSource;
  asset_class: AssetClass;
  schema_kind: DatasetSchemaKind;
  provenance: DataProvenance;
  dataset_prefix: string;
  active_partition_dataset: string;
  rotated_datasets: string[];
  rotate_daily: boolean;
  running: boolean;
  events_recorded: number;
  books_recorded: number;
  ticks_recorded: number;
  events_per_sec: number;
  bytes_on_disk: number;
  sequence_gaps: number;
  missed_sequences: number;
  last_seq_id: number | null;
  last_event_ts_ns: number | null;
  started_at: string;
  stopped_at: string | null;
  error: string | null;
}

export interface PaperSessionSnapshot {
  id: string;
  project_id: string;
  project_name: string;
  language: StrategyLanguage;
  symbol: string;
  execution_venue?: ExecutionVenue;
  feed_source: MarketFeedSource;
  resolution?: Resolution;
  tick_interval_ms: number;
  running: boolean;
  kill_switch_active: boolean;
  broker_connected?: boolean;
  broker_account?: string | null;
  broker_endpoint?: string | null;
  broker_server_version?: number | null;
  risk_config: RiskConfig;
  portfolio: PortfolioSnapshot;
  last_tick: Tick | null;
  orderbook: OrderBookSnapshot | null;
  microstructure?: MicrostructureSnapshot | null;
  open_orders: Order[];
  recent_orders: Order[];
  recent_fills: Fill[];
  algo_orders?: ParentAlgoOrder[];
  logs: LogEntry[];
  latency: LatencyReport;
  ticks_processed: number;
  created_at: string;
}

export interface ObjectStoreItem {
  key: string;
  value: string;
  updated_at: string;
}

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
  warmup_bars: 0,
  bar_fill_mode: "next_bar_open",
  simulated_latency_us: 0,
  queue_position_model: false,
  annual_margin_rate: 0,
  annual_short_borrow_rate: 0,
  start_ts_ns: null,
  end_ts_ns: null,
  max_events: null,
};

let cachedSessionToken = "";
let bootstrapPromise: Promise<string> | null = null;
const authRequiredListeners = new Set<(required: boolean) => void>();

export function onAuthRequired(listener: (required: boolean) => void): () => void {
  authRequiredListeners.add(listener);
  return () => {
    authRequiredListeners.delete(listener);
  };
}

function notifyAuthRequired(required: boolean): void {
  for (const fn of authRequiredListeners) {
    fn(required);
  }
}

export function resetSessionTokenCache(): void {
  cachedSessionToken = "";
  bootstrapPromise = null;
}

export function setSessionToken(token: string): void {
  cachedSessionToken = token.trim();
  if (cachedSessionToken) {
    notifyAuthRequired(false);
  }
}

function getLocalSessionToken(): string {
  if (cachedSessionToken) return cachedSessionToken;
  if (typeof document === "undefined") return "";
  const el = document.querySelector('meta[name="quantlab-csrf-token"]');
  const tok = el?.getAttribute("content")?.trim() ?? "";
  if (tok) cachedSessionToken = tok;
  return tok;
}

async function ensureLocalSessionToken(): Promise<string> {
  const existing = getLocalSessionToken();
  if (existing || typeof window === "undefined") return existing;
  if (!bootstrapPromise) {
    bootstrapPromise = fetch("/api/auth/session", {
      method: "GET",
      credentials: "same-origin",
      headers: { "X-Requested-With": "QuantLabWorkstation" },
    })
      .then(async (r) => {
        if (!r.ok) return "";
        const data = (await r.json()) as { token?: string };
        cachedSessionToken = data.token?.trim() ?? "";
        if (cachedSessionToken) notifyAuthRequired(false);
        return cachedSessionToken;
      })
      .catch(() => "")
      .finally(() => {
        bootstrapPromise = null;
      });
  }
  return bootstrapPromise;
}

async function exchangeSessionToken(rawToken: string): Promise<string> {
  const trimmed = rawToken.trim();
  if (!trimmed) {
    throw new Error("Please enter the session token from data/.api_token.");
  }
  const res = await fetch("/api/auth/session", {
    method: "POST",
    credentials: "same-origin",
    headers: {
      "X-QuantLab-Token": trimmed,
      "X-Requested-With": "QuantLabWorkstation",
    },
  });
  if (!res.ok) {
    let msg = `Authentication failed (HTTP ${res.status})`;
    try {
      const data = (await res.json()) as { error?: string };
      if (data.error) msg = data.error;
    } catch {
      // keep default message
    }
    throw new Error(msg);
  }
  const data = (await res.json()) as { token?: string };
  const verified = data.token?.trim() || trimmed;
  cachedSessionToken = verified;
  notifyAuthRequired(false);
  return verified;
}

async function req<T>(url: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  const token = getLocalSessionToken() || (await ensureLocalSessionToken());
  if (token && !headers.has("X-QuantLab-Token")) {
    headers.set("X-QuantLab-Token", token);
  }
  headers.set("X-Requested-With", "QuantLabWorkstation");

  const res = await fetch(url, {
    ...init,
    credentials: "same-origin",
    headers,
  });
  if (!res.ok) {
    if (res.status === 401) {
      notifyAuthRequired(true);
    }
    let msg = `HTTP ${res.status}`;
    const rawText = await res.text();
    if (rawText) {
      try {
        const data = JSON.parse(rawText) as { error?: string };
        if (data.error) msg = data.error;
        else msg = rawText;
      } catch {
        msg = rawText;
      }
    }
    throw new Error(msg);
  }
  return (await res.json()) as T;
}

export const api = {
  exchangeSessionToken,
  health: () => req<HealthInfo>("/api/health"),
  adapters: () => req<{ adapters: AdapterDescriptor[] }>("/api/adapters"),
  indicators: () => req<IndicatorDescriptor[]>("/api/indicators"),
  listSymbolPresets: () => req<SymbolProperties[]>("/api/symbols/presets"),
  getRiskDefaults: () => req<RiskConfig>("/api/settings/risk"),
  putRiskDefaults: (cfg: RiskConfig) =>
    req<RiskConfig>("/api/settings/risk", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  getIbkrDefaults: () => req<IbkrConfig>("/api/settings/ibkr"),
  putIbkrDefaults: (cfg: IbkrConfig) =>
    req<IbkrConfig>("/api/settings/ibkr", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  checkIbkrConnection: (cfg?: IbkrConfig) =>
    req<IbkrConnectionStatus>("/api/ibkr/check", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: cfg ? JSON.stringify(cfg) : undefined,
    }),
  listBrokerVenues: () => req<{ venues: BrokerVenueDescriptor[] }>("/api/brokers/venues"),
  listCredentials: () => req<{ profiles: CredentialProfileMeta[] }>("/api/credentials"),
  upsertCredential: (body: {
    id: string;
    label: string;
    provider: string;
    is_testnet: boolean;
    account_hint?: string;
    api_key?: string;
    api_secret?: string;
    passphrase?: string;
    webhook_url?: string;
    bot_token?: string;
  }) =>
    req<CredentialProfileMeta>("/api/credentials", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteCredential: (id: string) =>
    req<{ deleted: string }>(`/api/credentials/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  getAlertSettings: () => req<AlertConfig>("/api/settings/alerts"),
  putAlertSettings: (cfg: AlertConfig) =>
    req<AlertConfig>("/api/settings/alerts", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  sendTestAlert: () =>
    req<{ results: AlertDeliveryResult[] }>("/api/alerts/test", {
      method: "POST",
    }),
  reconcilePaperSession: (id: string) =>
    req<ReconciliationReport>(`/api/paper/${encodeURIComponent(id)}/reconcile`, {
      method: "POST",
    }),

  listTemplates: () => req<StrategyProject[]>("/api/templates"),
  listProjects: () => req<StrategyProject[]>("/api/projects"),
  getProject: (id: string) => req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}`),
  createProject: (body: {
    name: string;
    description: string;
    language: StrategyLanguage;
    template_id?: string | null;
  }) =>
    req<StrategyProject>("/api/projects", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  cloneProject: (id: string, new_name: string) =>
    req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}/clone`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ new_name }),
    }),
  resetProject: (id: string, template_id?: string | null) =>
    req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}/reset`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ template_id: template_id ?? null }),
    }),
  deleteProject: (id: string) =>
    req<{ deleted: string }>(`/api/projects/${encodeURIComponent(id)}`, { method: "DELETE" }),
  updateManifest: (id: string, manifest: ProjectManifest) =>
    req<StrategyProject>(`/api/projects/${encodeURIComponent(id)}/manifest`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(manifest),
    }),
  validateProject: (id: string) =>
    req<ValidationOutcome>(`/api/projects/${encodeURIComponent(id)}/validate`, {
      method: "POST",
    }),
  readFile: (id: string, path: string) =>
    req<ProjectFileContent>(
      `/api/projects/${encodeURIComponent(id)}/files?path=${encodeURIComponent(path)}`
    ),
  writeFile: (id: string, path: string, content: string) =>
    req<ProjectFileContent>(`/api/projects/${encodeURIComponent(id)}/files`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ path, content }),
    }),
  renameFile: (id: string, old_path: string, new_path: string) =>
    req<ProjectFileInfo>(`/api/projects/${encodeURIComponent(id)}/files/rename`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ old_path, new_path }),
    }),
  deleteFile: (id: string, path: string) =>
    req<{ deleted: string }>(
      `/api/projects/${encodeURIComponent(id)}/files?path=${encodeURIComponent(path)}`,
      { method: "DELETE" }
    ),

  listDatasets: () => req<DatasetInfo[]>("/api/datasets"),
  getDatasetSummary: (name: string) =>
    req<DatasetSummary>(`/api/datasets/${encodeURIComponent(name)}`),
  deleteDataset: (name: string) =>
    req<{ deleted: string }>(`/api/datasets/${encodeURIComponent(name)}`, { method: "DELETE" }),
  updateDatasetMetadata: (
    name: string,
    body: {
      symbol_properties?: Record<string, SymbolProperties>;
      corporate_actions?: CorporateAction[];
    }
  ) =>
    req<DatasetInfo>(`/api/datasets/${encodeURIComponent(name)}/metadata`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  getDatasetFundamentals: (name: string) =>
    req<{
      dataset: string;
      fundamentals: Record<string, unknown>[];
      earnings_events: Record<string, unknown>[];
      constituent_windows: Record<string, { start_ts_ns: number; end_ts_ns?: number | null }>;
    }>(`/api/datasets/${encodeURIComponent(name)}/fundamentals`),
  updateDatasetFundamentals: (
    name: string,
    body: {
      fundamentals: Record<string, unknown>[];
      earnings_events: Record<string, unknown>[];
      constituent_windows?: Record<string, { start_ts_ns: number; end_ts_ns?: number | null }>;
    }
  ) =>
    req<DatasetInfo>(`/api/datasets/${encodeURIComponent(name)}/fundamentals`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  downloadDatasetCsv: async (name: string): Promise<string> => {
    return downloadAuthenticatedFile(
      `/api/datasets/${encodeURIComponent(name)}/export`,
      `${name}.csv`
    );
  },
  downloadDatasetJsonl: async (name: string): Promise<string> => {
    return downloadAuthenticatedFile(
      `/api/datasets/${encodeURIComponent(name)}/export.jsonl`,
      `${name}.jsonl`
    );
  },
  uploadDataset: (form: FormData) =>
    req<{ dataset: DatasetInfo; validation: unknown }>("/api/datasets/upload", {
      method: "POST",
      body: form,
    }),
  fetchPublicDataset: (body: {
    provider:
      | "binance"
      | "binance_futures"
      | "bybit"
      | "okx"
      | "yahoo"
      | "coinbase"
      | "stooq"
      | "bybit_options"
      | "okx_options"
      | "deribit_options"
      | "alpaca_options"
      | "polygon"
      | "databento";
    symbol: string;
    interval: string;
    limit: number;
    dataset_name?: string;
    start_ts?: string;
    end_ts?: string;
    append_to_existing?: boolean;
    include_actions?: boolean;
    sync_edgar_pit?: boolean;
    schema?: string;
    credential_profile?: string;
    run_id?: string;
    max_pages?: number;
    pacing_ms?: number;
  }) =>
    req<DatasetInfo>("/api/datasets/fetch", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  syncDatasetEdgar: (
    name: string,
    body: {
      ticker: string;
      sector?: string;
      user_agent?: string;
      max_years?: number;
    }
  ) =>
    req<{
      cik: string;
      ticker: string;
      synced_count: number;
      dataset: DatasetInfo;
    }>(`/api/datasets/${encodeURIComponent(name)}/fundamentals/sync-edgar`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  queryDataset: (
    name: string,
    body: {
      start_ts_ns?: number;
      end_ts_ns?: number;
      symbol?: string;
      min_volume?: number;
      max_spread_bps?: number;
      offset?: number;
      limit?: number;
    }
  ) =>
    req<{
      dataset: string;
      schema_kind: string;
      scanned_rows: number;
      matched_rows: number;
      offset: number;
      limit: number;
      summary: {
        min_price: number | null;
        max_price: number | null;
        p50_price: number | null;
        p95_price: number | null;
        min_spread_bps: number | null;
        max_spread_bps: number | null;
        p50_spread_bps: number | null;
        p95_spread_bps: number | null;
        stats_sampled: number;
      };
      rows: Record<string, unknown>[];
    }>(`/api/datasets/${encodeURIComponent(name)}/query`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  importDatabentoLocal: (body: {
    name: string;
    symbol: string;
    description?: string;
    asset_class?: AssetClass;
    schema_kind?: "bars" | "ticks" | "orderbook_l2";
    resolution?: Resolution;
    content: string;
  }) =>
    req<DatasetInfo>("/api/datasets/import/databento", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  stitchContinuousFutures: (body: ContinuousFuturesRequest) =>
    req<{ dataset: DatasetInfo; rolls: ContinuousRollEvent[] }>(
      "/api/datasets/futures/continuous",
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      }
    ),
  fetchIbkrDataset: (body: {
    symbol: string;
    duration_str: string;
    bar_size: string;
    what_to_show?: string;
    use_rth?: boolean;
    dataset_name?: string;
    ibkr?: IbkrConfig;
    start_ts?: string;
    end_ts?: string;
    append_to_existing?: boolean;
    run_id?: string;
    max_pages?: number;
    pacing_ms?: number;
  }) =>
    req<DatasetInfo>("/api/datasets/ibkr", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  resampleDataset: (
    name: string,
    body: { period_secs: number; new_name?: string }
  ) =>
    req<DatasetInfo>(`/api/datasets/${encodeURIComponent(name)}/resample`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  generateSynthBars: (body: {
    name: string;
    description: string;
    asset_class: AssetClass;
    spec: {
      symbols: string[];
      resolution: Resolution;
      count_per_symbol: number;
      start_price: number;
      annual_volatility: number;
      annual_drift: number;
      seed: number;
    };
  }) =>
    req<DatasetInfo>("/api/datasets/synthetic/bars", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  generateSynthTicks: (body: {
    name: string;
    description: string;
    asset_class: AssetClass;
    spec: {
      symbol: string;
      count: number;
      interval_ms: number;
      start_price: number;
      spread_bps: number;
      seed: number;
    };
  }) =>
    req<DatasetInfo>("/api/datasets/synthetic/ticks", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  generateSynthOptions: (body: {
    name: string;
    spec: {
      underlying: string;
      snapshots: number;
      start_spot: number;
      atm_iv: number;
      skew_slope?: number;
      smile_curvature?: number;
      dtes?: number[];
      strikes_each_side?: number;
      seed?: number;
    };
  }) =>
    req<DatasetInfo>("/api/datasets/synthetic/options", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  getDatasetOptionChain: (name: string, snapshot = -1) =>
    req<OptionChainResponse>(
      `/api/datasets/${encodeURIComponent(name)}/option-chain?snapshot=${encodeURIComponent(String(snapshot))}`
    ),

  listRecorders: () => req<RecorderSessionSnapshot[]>("/api/recorder"),
  getRecorder: (id: string) =>
    req<RecorderSessionSnapshot>(`/api/recorder/${encodeURIComponent(id)}`),
  startRecorder: (body: RecorderStartRequest) =>
    req<RecorderSessionSnapshot>("/api/recorder/start", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  stopRecorder: (id: string) =>
    req<RecorderSessionSnapshot>(`/api/recorder/${encodeURIComponent(id)}/stop`, {
      method: "POST",
    }),
  deleteRecorder: (id: string) =>
    req<{ deleted: string }>(`/api/recorder/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),

  listBacktests: () => req<BacktestSummaryItem[]>("/api/backtests"),
  getBacktest: (id: string) => req<BacktestRunRecord>(`/api/backtests/${encodeURIComponent(id)}`),
  deleteBacktest: (id: string) =>
    req<{ deleted: string }>(`/api/backtests/${encodeURIComponent(id)}`, { method: "DELETE" }),
  runBacktest: (body: {
    run_id?: string | null;
    project_id: string;
    dataset: string;
    auxiliary_datasets?: string[];
    parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
    benchmark_symbol?: string | null;
  }) =>
    req<BacktestRunRecord>("/api/backtests", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  runMonteCarlo: (id: string, iterations = 1000) =>
    req<MonteCarloResult>(`/api/backtests/${encodeURIComponent(id)}/montecarlo`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ iterations, seed: 42 }),
    }),

  runResearch: (body: {
    dataset: string;
    primary_symbol?: string;
    indicators: { kind: string; period: number; param2: number }[];
  }) =>
    req<ResearchReport>("/api/research/analyze", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  runFactorTearsheet: (body: {
    dataset?: string;
    datasets?: string[];
    factor: FactorPreset;
    lookback: number;
    direction?: number;
    zscore_normalize?: boolean;
    periods: number[];
    quantiles: number;
    composite?: CompositeFactorSpec;
    winsorize?: WinsorizeMode;
    neutralize_sector?: boolean;
    neutralize_log_mcap?: boolean;
    neutralize_beta?: boolean;
    neutralize_ridge_lambda?: number;
  }) =>
    req<FactorTearsheetReport>("/api/research/factor-tearsheet", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  analyzeHft: (body: { dataset: string; symbol?: string }) =>
    req<HftMicrostructureReport>("/api/hft/analyze", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  runHftLatencySweep: (body: {
    project_id: string;
    dataset: string;
    latencies_us?: number[];
    parameters?: Record<string, unknown>;
    execution?: ExecutionConfig;
    risk?: RiskConfig | null;
  }) =>
    req<HftLatencySweepResult>("/api/hft/latency-sweep", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  combinePortfolios: (body: {
    run_ids: string[];
    mode: AllocationMode;
    custom_weights: number[];
    initial_capital: number;
    min_weight?: number;
    max_weight?: number;
    rebalance_every_steps?: number;
    rebalance_cost_bps?: number;
    risk_free_rate_ann?: number;
  }) =>
    req<PortfolioCombineResult>("/api/portfolio/combine", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  optimizeEquityBasket: (body: EquityBasketOptimizeRequest) =>
    req<EquityBasketOptimizeResult>("/api/portfolio/equity-optimize", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),

  listMetaPortfolios: () => req<MetaPortfolioSpec[]>("/api/portfolio/meta"),
  createMetaPortfolio: (spec: MetaPortfolioSpec) =>
    req<MetaPortfolioSpec>("/api/portfolio/meta", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(spec),
    }),
  deleteMetaPortfolio: (id: string) =>
    req<{ ok: boolean }>(`/api/portfolio/meta/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  deployMetaPortfolio: (id: string) =>
    req<PaperSessionSnapshot>(
      `/api/portfolio/meta/${encodeURIComponent(id)}/deploy`,
      { method: "POST" }
    ),

  listOptimizations: () => req<OptimizationResult[]>("/api/optimizations"),
  runOptimization: (body: {
    project_id: string;
    dataset: string;
    method: "grid" | "random" | "latin_hypercube" | "bayesian_tpe";
    param_ranges: ParamRange[];
    max_trials: number;
    objective: string;
    walk_forward_split: number | null;
    walk_forward_mode?: "single" | "rolling" | "anchored" | "combinatorial_purged_cv";
    walk_forward_windows?: number | null;
    cpcv_groups?: number | null;
    cpcv_test_groups?: number | null;
    purge_bars?: number | null;
    embargo_pct?: number | null;
    base_parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
  }) =>
    req<OptimizationResult>("/api/optimizations", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  listOptimizationJobs: () =>
    req<OptimizationJobSnapshot[]>("/api/optimizations/jobs"),
  getOptimizationJob: (jobId: string) =>
    req<OptimizationJobSnapshot>(
      `/api/optimizations/jobs/${encodeURIComponent(jobId)}`
    ),
  startOptimizationJob: (body: {
    project_id: string;
    dataset: string;
    method: "grid" | "random" | "latin_hypercube" | "bayesian_tpe";
    param_ranges: ParamRange[];
    max_trials: number;
    objective: string;
    walk_forward_split: number | null;
    walk_forward_mode?: "single" | "rolling" | "anchored" | "combinatorial_purged_cv";
    walk_forward_windows?: number | null;
    cpcv_groups?: number | null;
    cpcv_test_groups?: number | null;
    purge_bars?: number | null;
    embargo_pct?: number | null;
    base_parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
  }) =>
    req<OptimizationJobSnapshot>("/api/optimizations/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  cancelOptimizationJob: (jobId: string) =>
    req<OptimizationJobSnapshot>(
      `/api/optimizations/jobs/${encodeURIComponent(jobId)}/cancel`,
      { method: "POST" }
    ),

  listPaperSessions: () => req<PaperSessionSnapshot[]>("/api/paper"),
  listPersistedPaperSessions: () => req<LiveSessionRecord[]>("/api/paper/persisted"),
  resumePaperSession: (id: string) =>
    req<PaperSessionSnapshot>(`/api/paper/${encodeURIComponent(id)}/resume`, {
      method: "POST",
    }),
  flattenOrphansPaperSession: (id: string) =>
    req<{ flattened: boolean; session_id: string }>(
      `/api/paper/${encodeURIComponent(id)}/flatten-orphans`,
      { method: "POST" }
    ),
  deployPaper: (body: {
    project_id: string;
    symbol: string;
    execution_venue?: ExecutionVenue;
    feed_source: MarketFeedSource;
    tick_interval_ms: number;
    start_price: number;
    parameters: Record<string, unknown>;
    execution: ExecutionConfig;
    risk?: RiskConfig | null;
    ibkr?: IbkrConfig;
    credential_profile?: string | null;
    arm_live_trading?: boolean;
    extra_venues?: VenueBinding[];
  }) =>
    req<PaperSessionSnapshot>("/api/paper", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  stopPaper: (id: string) =>
    req<{ stopped: string }>(`/api/paper/${encodeURIComponent(id)}/stop`, { method: "POST" }),
  deletePaper: (id: string) =>
    req<{ deleted: string }>(`/api/paper/${encodeURIComponent(id)}`, { method: "DELETE" }),
  paperManualOrder: (
    id: string,
    body: {
      symbol: string;
      side: "buy" | "sell";
      order_type: "market" | "limit" | "stop" | "stop_limit" | "trailing_stop";
      quantity: number;
      limit_price?: number | null;
      stop_price?: number | null;
      trailing_pct?: number | null;
      take_profit?: number | null;
      stop_loss?: number | null;
    }
  ) =>
    req<{ submitted: boolean }>(`/api/paper/${encodeURIComponent(id)}/order`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  paperCancelOrder: (id: string, orderId: string) =>
    req<{ cancelled: string }>(
      `/api/paper/${encodeURIComponent(id)}/cancel/${encodeURIComponent(orderId)}`,
      { method: "POST" }
    ),
  paperCancelAlgo: (id: string, parentId: string) =>
    req<{ cancelled_algo: string }>(
      `/api/paper/${encodeURIComponent(id)}/algos/${encodeURIComponent(parentId)}/cancel`,
      { method: "POST" }
    ),
  paperCancelAll: (id: string) =>
    req<{ cancelled: boolean }>(`/api/paper/${encodeURIComponent(id)}/cancel-all`, {
      method: "POST",
    }),
  paperKillSwitch: (id: string, active: boolean) =>
    req<{ kill_switch_active: boolean }>(`/api/paper/${encodeURIComponent(id)}/kill-switch`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ active }),
    }),
  paperUpdateRisk: (id: string, cfg: RiskConfig) =>
    req<RiskConfig>(`/api/paper/${encodeURIComponent(id)}/risk`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    }),
  exportAuditChain: (id: string) =>
    req<{
      session_id: string;
      chain_valid: boolean;
      entry_count: number;
      entries: {
        seq: number;
        session_id: string;
        ts_ns: number;
        event_kind: string;
        payload_json: string;
        prev_hash: string;
        entry_hash: string;
      }[];
    }>(`/api/paper/${encodeURIComponent(id)}/audit-export`),
  getSchedulePolicy: () =>
    req<{
      enabled: boolean;
      exchange_calendar: string;
      auto_reconcile_at_close: boolean;
      auto_start_minutes_before_open: number;
    }>("/api/settings/schedule"),
  putSchedulePolicy: (body: {
    enabled: boolean;
    exchange_calendar: string;
    auto_reconcile_at_close: boolean;
    auto_start_minutes_before_open: number;
  }) =>
    req<{
      enabled: boolean;
      exchange_calendar: string;
      auto_reconcile_at_close: boolean;
      auto_start_minutes_before_open: number;
    }>("/api/settings/schedule", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  fetchPrometheusMetrics: async (): Promise<string> => {
    const token = getLocalSessionToken() || (await ensureLocalSessionToken());
    const headers = new Headers();
    if (token) headers.set("X-QuantLab-Token", token);
    const res = await fetch("/api/metrics", { headers, credentials: "same-origin" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.text();
  },

  listObjectStore: () => req<ObjectStoreItem[]>("/api/object-store"),
  putObjectStore: (key: string, value: string) =>
    req<ObjectStoreItem>("/api/object-store", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ key, value }),
    }),
  deleteObjectStore: (key: string) =>
    req<{ deleted: string }>(`/api/object-store/${encodeURIComponent(key)}`, {
      method: "DELETE",
    }),
};

async function downloadAuthenticatedFile(url: string, fallbackName: string): Promise<string> {
  const headers = new Headers();
  const token = getLocalSessionToken() || (await ensureLocalSessionToken());
  if (token) {
    headers.set("X-QuantLab-Token", token);
  }
  headers.set("X-Requested-With", "QuantLabWorkstation");
  const res = await fetch(url, {
    method: "GET",
    credentials: "same-origin",
    headers,
  });
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    try {
      const data = (await res.json()) as { error?: string };
      if (data.error) msg = data.error;
    } catch {
      const txt = await res.text();
      if (txt) msg = txt;
    }
    throw new Error(msg);
  }
  const disp = res.headers.get("Content-Disposition") ?? "";
  const match = disp.match(/filename="?([^";]+)"?/i);
  const filename = match?.[1]?.trim() || fallbackName;
  const blob = await res.blob();
  if (
    typeof document !== "undefined" &&
    typeof URL !== "undefined" &&
    typeof URL.createObjectURL === "function"
  ) {
    const blobUrl = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = blobUrl;
    link.download = filename;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    window.setTimeout(() => URL.revokeObjectURL(blobUrl), 1000);
  }
  return filename;
}

export function wsUrl(path: string): string {
  const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
  const norm = path.startsWith("/") ? path : `/${path}`;
  return `${proto}//${window.location.host}${norm}`;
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
  if (!tsNs || !Number.isFinite(tsNs)) return "--:--:--";
  const d = new Date(Math.floor(tsNs / 1_000_000));
  if (Number.isNaN(d.getTime())) return "--:--:--";
  return d.toISOString().slice(11, 19);
}

export function fmtDateTime(tsNs: number): string {
  if (!tsNs || !Number.isFinite(tsNs)) return "—";
  const d = new Date(Math.floor(tsNs / 1_000_000));
  if (Number.isNaN(d.getTime())) return "—";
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
