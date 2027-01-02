pub mod adapters;
pub mod alerting;
pub mod analytics;
pub mod auto_hedger;
pub mod backtest;
pub mod brokers;
pub mod exec_algos;
pub mod hft_lab;
pub mod http;
pub mod ibkr;
pub mod matching;
pub mod montecarlo;
pub mod optimizer;
pub mod option_chain_feed;
pub mod paper;
pub mod portfolio;
pub mod portfolio_lab;
pub mod primitives;
pub mod reconcile;
pub mod recorder;
pub mod report;
pub mod research;
pub mod risk;

pub use adapters::{AdapterDescriptor, MarketFeedSource};
pub use analytics::{
    compute_brinson_fachler, compute_capacity_frontier, compute_equity_attribution,
    compute_equity_attribution_with_open, CapacityCurvePoint, CapacityFrontierReport,
    CapacityFrontierRequest,
};
pub use backtest::{
    run_backtest, run_backtest_stream, run_backtest_with_pooled_python, BacktestRequest,
    BacktestRunRecord, BacktestStatus, EngineStreamEvent,
};
pub use hft_lab::{
    analyze_hft_microstructure, run_hft_latency_sweep, HftAnalyzeRequest, HftLatencySweepRequest,
    HftLatencySweepResult, HftLatencyTrial, HftMicrostructureReport, HftSeriesPoint,
    HftSignalAlphaRow,
};
pub use ibkr::{
    check_ibkr_connection, fetch_ibkr_historical_bars, fetch_ibkr_historical_bars_paginated,
    fetch_ibkr_option_chain, ExecutionVenue, IbkrConfig, IbkrConnectionStatus,
    IbkrContractOverride, IbkrHistoricalRequest, IbkrTradingMode,
};
pub use montecarlo::{run_monte_carlo, MonteCarloBandPoint, MonteCarloResult};
pub use optimizer::{
    assign_crowding_distances, build_cpcv_folds, compute_deflated_sharpe_ratio,
    fast_non_dominated_sort, run_optimization, run_optimization_streaming,
    run_optimization_with_control, CpcvFoldData, OptimizationMethod, OptimizationProgress,
    OptimizationRequest, OptimizationResult, OptimizationTrial, ParamRange, WalkForwardFold,
    WalkForwardMode, MAX_ASYNC_OPTIMIZATION_TRIALS, MAX_SYNC_OPTIMIZATION_TRIALS,
};
pub use paper::{
    AlgoParentSnapshotEntry, InMemorySessionJournal, LiveSessionJournal, LiveSessionRecord,
    LiveSessionStatus, ManualOrderRequest, ObjectStorePersistFn, OmsOrderJournalEntry,
    PaperDeployRequest, PaperEngineManager, PaperSessionSnapshot, PaperWsEvent,
    PersistedLiveConfig, PersistedMetaPortfolioConfig, PersistedSessionConfig,
};
pub use portfolio_lab::{
    classify_market_vol_regime, combine_backtest_portfolios, evaluate_dynamic_sleeve_weights,
    AllocationMode, MetaPortfolioComponent, MetaPortfolioSpec, PortfolioCombineRequest,
    PortfolioCombineResult,
};
pub use recorder::{LiveFeedRecorderManager, RecorderSessionSnapshot, RecorderStartRequest};
pub use report::{render_backtest_html_report, REPORT_INLINE_SCRIPT};
pub use research::{
    compute_fama_macbeth, neutralize_cross_section_ols, run_factor_tearsheet,
    run_factor_tearsheet_with_pit, run_quantbook_research, winsorize_cross_section,
    CompositeFactorSpec, CompositeWeightMode, FactorPreset, FactorTearsheetReport,
    FactorTearsheetRequest, PeriodICStats, ResearchIndicatorReq, ResearchReport, ResearchRequest,
    WinsorizeMode,
};
