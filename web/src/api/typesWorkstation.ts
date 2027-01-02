import type {
  AssetClass,
  BacktestMetrics,
  Bar,
  DataProvenance,
  DatasetSchemaKind,
  EquityPoint,
  ExecutionConfig,
  ExecutionVenue,
  Fill,
  IbkrConfig,
  IndicatorDescriptor,
  LatencyReport,
  LogEntry,
  MarginModel,
  MarketFeedSource,
  Order,
  OrderBookSnapshot,
  ParentAlgoOrder,
  Resolution,
  RiskConfig,
  StrategyLanguage,
  Tick,
} from "./typesCore";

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

export interface CapacityCurvePointDto {
  aum_usd: number;
  scale_factor: number;
  annual_return_pct: number;
  impact_drag_ann_pct: number;
  net_annual_return_pct: number;
  net_sharpe_ratio: number;
  max_adv_participation_pct: number;
}

export interface CapacityFrontierReportDto {
  run_id: string;
  base_aum_usd: number;
  base_sharpe_ratio: number;
  half_life_aum_usd: number | null;
  breakeven_aum_usd: number | null;
  adv_constrained_aum_usd: number | null;
  points: CapacityCurvePointDto[];
}

export interface EssviSliceDto {
  expiry_ymd: number;
  t_years: number;
  forward: number;
  theta: number;
  rho: number;
  psi: number;
}

export interface SabrExpirySliceDto {
  expiry_ymd: number;
  t_years: number;
  forward: number;
  params: { alpha: number; beta: number; rho: number; nu: number };
  rmse_iv: number;
}

export interface VolSurfaceArbitrageReportDto {
  calendar_arbitrage_free: boolean;
  butterfly_arbitrage_free: boolean;
  min_calendar_dtheta: number;
  min_butterfly_density: number;
  calendar_violations: number;
  butterfly_violations: number;
}

export interface SurfaceGridRowDto {
  expiry_ymd: number;
  t_years: number;
  essvi_ivs: number[];
  sabr_ivs: number[];
  butterfly_g: number[];
}

export interface CalibrateVolSurfaceResponseDto {
  underlying: string;
  spot: number;
  ts_ns: number;
  essvi_slices: EssviSliceDto[];
  sabr_slices: SabrExpirySliceDto[];
  arbitrage_report: VolSurfaceArbitrageReportDto;
  grid_strikes: number[];
  grid_rows: SurfaceGridRowDto[];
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

export type DynamicAllocationMode =
  | "static"
  | "rolling_hrp"
  | "rolling_inverse_vol"
  | "fractional_kelly";

export type MarketVolRegime = "calm" | "stressed";

export interface DynamicSleevePolicy {
  mode: DynamicAllocationMode;
  lookback_bars?: number;
  rebalance_interval_bars?: number;
  rebalance_interval_secs?: number;
  kelly_fraction?: number;
  sleeve_drawdown_throttle_pct?: number;
  sleeve_drawdown_halt_pct?: number;
  vol_regime_filter?: boolean;
  stressed_vol_quantile?: number;
  stressed_gross_scale?: number;
}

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
  dynamic_policy?: DynamicSleevePolicy;
  tick_interval_ms?: number | null;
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

export type OptimizationMethod =
  | "grid"
  | "random"
  | "latin_hypercube"
  | "bayesian_tpe"
  | "nsga2";

export interface OptimizationTrial {
  trial_index: number;
  parameters: Record<string, unknown>;
  objective_value: number;
  secondary_objective_value?: number | null;
  pareto_rank?: number | null;
  crowding_distance?: number | null;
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
  method: OptimizationMethod;
  objective: string;
  secondary_objective?: string | null;
  pareto_frontier?: OptimizationTrial[];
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

export interface BlackLittermanViewDto {
  weights: Record<string, number>;
  expected_return: number;
  confidence: number;
}

export interface EquityBasketAssetInput {
  symbol: string;
  alpha: number;
  beta?: number;
  sector?: string;
  adv_usd?: number | null;
  prev_weight?: number;
  benchmark_weight?: number;
  volatility?: number;
  market_cap_usd?: number | null;
  short_borrow_bps_ann?: number;
  unrealized_st_gain_bps?: number;
  unrealized_lt_gain_bps?: number;
  wash_sale_restricted?: boolean;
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
  black_litterman_views?: BlackLittermanViewDto[];
  bl_tau?: number;
  tax_penalty_weight?: number;
  stcg_tax_rate?: number;
  ltcg_tax_rate?: number;
  holding_horizon_years?: number;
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
  posterior_alphas?: Record<string, number>;
  estimated_borrow_drag_bps?: number;
  estimated_tax_drag_bps?: number;
  iterations: number;
  converged: boolean;
  warnings: string[];
}

export type OptimizationJobStatus = "running" | "completed" | "cancelled" | "failed";

export interface OptimizationJobSnapshot {
  job_id: string;
  project_id: string;
  dataset: string;
  method: OptimizationMethod;
  objective: string;
  secondary_objective?: string | null;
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
  net_vanna_1pct_1vol_dollars?: number;
  net_volga_1vol_sq_dollars?: number;
  net_charm_daily_delta_dollars?: number;
  net_veta_daily_vega_dollars?: number;
}

export interface PortfolioGreeks {
  net_delta_dollars: number;
  net_gamma_1pct_dollars: number;
  net_vega_1vol_dollars: number;
  net_theta_daily_dollars: number;
  net_vanna_1pct_1vol_dollars?: number;
  net_volga_1vol_sq_dollars?: number;
  net_charm_daily_delta_dollars?: number;
  net_veta_daily_vega_dollars?: number;
  by_underlying: Record<string, UnderlyingGreeks>;
}

export interface SymbolTaxLotSummary {
  unrealized_st_gain_bps: number;
  unrealized_lt_gain_bps: number;
  wash_sale_restricted: boolean;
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
  margin_model?: MarginModel;
  effective_collateral?: number;
  margin_utilization_pct?: number;
  liquidation_distance_pct?: number;
  tax_lot_summaries?: Record<string, SymbolTaxLotSummary>;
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
  order_transport?: string;
  ws_order_rtt_us?: number;
  cancel_on_disconnect_timeout_secs?: number | null;
  recovered_from_crash?: boolean;
  persisted_status?: LiveSessionStatus | null;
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
  drawdown_pct?: number;
  ws_reconnect_count?: number;
  sleeve_weights?: Record<string, number>;
  vol_regime?: MarketVolRegime;
  ticks_processed: number;
  created_at: string;
}

export interface ObjectStoreItem {
  key: string;
  value: string;
  updated_at: string;
}
