pub mod adapters;
pub mod alerting;
pub mod analytics;
pub mod backtest;
pub mod brokers;
pub mod hft_lab;
pub mod http;
pub mod ibkr;
pub mod matching;
pub mod montecarlo;
pub mod optimizer;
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
pub use backtest::{
    run_backtest, BacktestRequest, BacktestRunRecord, BacktestStatus, EngineStreamEvent,
};
pub use hft_lab::{
    analyze_hft_microstructure, run_hft_latency_sweep, HftAnalyzeRequest, HftLatencySweepRequest,
    HftLatencySweepResult, HftLatencyTrial, HftMicrostructureReport, HftSeriesPoint,
    HftSignalAlphaRow,
};
pub use ibkr::{
    check_ibkr_connection, fetch_ibkr_historical_bars, fetch_ibkr_historical_bars_paginated,
    ExecutionVenue, IbkrConfig, IbkrConnectionStatus, IbkrContractOverride, IbkrHistoricalRequest,
    IbkrTradingMode,
};
pub use montecarlo::{run_monte_carlo, MonteCarloBandPoint, MonteCarloResult};
pub use optimizer::{
    compute_deflated_sharpe_ratio, run_optimization, OptimizationMethod, OptimizationRequest,
    OptimizationResult, OptimizationTrial, ParamRange, WalkForwardFold, WalkForwardMode,
};
pub use paper::{
    ManualOrderRequest, ObjectStorePersistFn, PaperDeployRequest, PaperEngineManager,
    PaperSessionSnapshot, PaperWsEvent,
};
pub use portfolio_lab::{
    combine_backtest_portfolios, AllocationMode, MetaPortfolioComponent, MetaPortfolioSpec,
    PortfolioCombineRequest, PortfolioCombineResult,
};
pub use recorder::{LiveFeedRecorderManager, RecorderSessionSnapshot, RecorderStartRequest};
pub use report::{render_backtest_html_report, REPORT_INLINE_SCRIPT};
pub use research::{run_quantbook_research, ResearchIndicatorReq, ResearchReport, ResearchRequest};
