use anyhow::{anyhow, Result};
use parking_lot::RwLock;
use quantlab_core::{
    now_ns, BarConsolidator, ConsolidatorRegistry, ExecutionConfig, Fill, IndicatorRegistry,
    LatencyTracker, LogEntry, MarketEvent, MicrostructureRegistry, Order, OrderBookLevel,
    OrderBookSnapshot, OrderRequest, OrderStatus, Resolution, RiskConfig, Tick,
};
use quantlab_runtime::StrategyRuntime;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch};

use crate::adapters::{
    stream_alpaca_public_ws, stream_binance_book_ticker, stream_binance_hft_l2,
    stream_bybit_public_ws, stream_okx_public_ws, LiveMarketPacket, MarketFeedSource,
};
use crate::alerting::{AlertDispatcher, AlertEvent, AlertSeverity};
use crate::brokers::{BrokerAdapter, BrokerCredentials, BrokerEvent};
use crate::exec_algos::ExecAlgoScheduler;
use crate::ibkr::ExecutionVenue;
use crate::paper::dispatcher::{
    dispatch_live_order_event, evaluate_strategy_on_option_chain, evaluate_strategy_on_tick,
    execute_broker_action_queue_with_journal, record_audit_event, route_broker_order_with_journal,
};
use crate::paper::journal::{checkpoint_session_with_dedup, LiveSessionJournal, LiveSessionStatus};
use crate::paper::reconciler::{
    check_fill_slippage_guard, emit_throttle_alert, is_new_broker_fill, push_archived_tick,
    push_broker_order_ring, synthesize_or_update_order_from_fill, trim_logs, FallbackFillKey,
    LiveFundingTracker, MAX_LIVE_EVENT_CHAIN_DEPTH, SESSION_CLOCK_SKEW_NS,
};
use crate::paper::{ObjectStorePersistFn, PaperSessionSnapshot, PaperWsEvent, SessionCommand};
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;
use crate::risk::{RiskGate, RiskGateState};

/// Extra bound venue feed descriptor used by multi-venue sessions so every bound leg
/// streams tagged `SYMBOL@ALIAS` quotes into the unified strategy loop.
#[derive(Clone)]
pub struct ExtraVenueFeedSpec {
    pub alias: String,
    pub venue: ExecutionVenue,
    pub feed_source: MarketFeedSource,
    pub symbol: String,
    pub start_price: f64,
    pub alpaca_creds: Option<BrokerCredentials>,
}

fn qualify_live_packet(mut pkt: LiveMarketPacket, alias: &str) -> LiveMarketPacket {
    let a = alias.trim().to_uppercase();
    if a.is_empty() {
        return pkt;
    }
    let (base_t, _) = quantlab_core::parse_qualified_symbol(&pkt.tick.symbol);
    pkt.tick.symbol = format!("{base_t}@{a}");
    if let Some(ref mut ob) = pkt.orderbook {
        let (base_b, _) = quantlab_core::parse_qualified_symbol(&ob.symbol);
        ob.symbol = format!("{base_b}@{a}");
    }
    if let Some(ref ch) = pkt.option_chain {
        let mut cloned = (**ch).clone();
        let (base_u, _) = quantlab_core::parse_qualified_symbol(&cloned.underlying);
        cloned.underlying = format!("{base_u}@{a}");
        pkt.option_chain = Some(Arc::new(cloned));
    }
    pkt
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_public_market_feed_tagged(
    feed_source: MarketFeedSource,
    venue: ExecutionVenue,
    symbol: String,
    alias: Option<String>,
    start_price: f64,
    tick_interval_ms: u64,
    alpaca_creds: Option<BrokerCredentials>,
    pkt_tx: mpsc::Sender<LiveMarketPacket>,
    feed_stop: watch::Receiver<bool>,
) {
    if let Some(tag) = alias.filter(|s| !s.trim().is_empty()) {
        let (inner_tx, mut inner_rx) = mpsc::channel::<LiveMarketPacket>(256);
        let fwd_tx = pkt_tx;
        tokio::spawn(async move {
            while let Some(pkt) = inner_rx.recv().await {
                if fwd_tx.send(qualify_live_packet(pkt, &tag)).await.is_err() {
                    break;
                }
            }
        });
        spawn_public_market_feed(
            feed_source,
            venue,
            symbol,
            start_price,
            tick_interval_ms,
            alpaca_creds,
            inner_tx,
            feed_stop,
        );
    } else {
        spawn_public_market_feed(
            feed_source,
            venue,
            symbol,
            start_price,
            tick_interval_ms,
            alpaca_creds,
            pkt_tx,
            feed_stop,
        );
    }
}

pub fn resolve_effective_feed(
    venue: ExecutionVenue,
    requested: MarketFeedSource,
    explicit_in_request: bool,
) -> Result<MarketFeedSource> {
    let eff = match venue {
        ExecutionVenue::IbkrPaper | ExecutionVenue::IbkrLive => MarketFeedSource::IbkrTws,
        ExecutionVenue::BinanceSpotTestnet
        | ExecutionVenue::BinanceSpotLive
        | ExecutionVenue::BinanceFuturesTestnet
        | ExecutionVenue::BinanceFuturesLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::BinanceWs
            } else {
                requested
            }
        }
        ExecutionVenue::BybitTestnet | ExecutionVenue::BybitLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::BybitWs
            } else {
                requested
            }
        }
        ExecutionVenue::OkxDemo | ExecutionVenue::OkxLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::OkxWs
            } else {
                requested
            }
        }
        ExecutionVenue::AlpacaPaper | ExecutionVenue::AlpacaLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::AlpacaWs
            } else {
                requested
            }
        }
        ExecutionVenue::DeribitTestnet | ExecutionVenue::DeribitLive => requested,
        ExecutionVenue::LocalPaper => match requested {
            MarketFeedSource::IbkrTws => MarketFeedSource::SimulatedTick,
            other => other,
        },
    };
    if venue.is_live() && eff == MarketFeedSource::SimulatedTick {
        return Err(anyhow!(
            "SimulatedTick market feed is prohibited on live venue {}",
            venue.label()
        ));
    }
    Ok(eff)
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_public_market_feed(
    feed_source: MarketFeedSource,
    venue: ExecutionVenue,
    symbol: String,
    start_price: f64,
    tick_interval_ms: u64,
    alpaca_creds: Option<BrokerCredentials>,
    pkt_tx: mpsc::Sender<LiveMarketPacket>,
    feed_stop: watch::Receiver<bool>,
) {
    if venue.is_ibkr() {
        // IBKR TWS/Gateway streams market data directly through `IbkrTwsAdapter::poll_event`.
        return;
    }
    tokio::spawn(async move {
        match feed_source {
            MarketFeedSource::BinanceHftL2 => {
                if let Err(err) =
                    stream_binance_hft_l2(symbol.clone(), pkt_tx.clone(), feed_stop.clone()).await
                {
                    if !venue.is_live() {
                        tracing::warn!(
                            "Binance HFT L2 stream failed ({err}), falling back to simulated feed"
                        );
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Binance HFT L2 stream failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::BinanceWs => {
                if let Err(err) =
                    stream_binance_book_ticker(symbol.clone(), pkt_tx.clone(), feed_stop.clone())
                        .await
                {
                    if !venue.is_live() {
                        tracing::warn!("Binance WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Binance WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::BybitWs => {
                let is_testnet = !venue.is_live();
                if let Err(err) = stream_bybit_public_ws(
                    symbol.clone(),
                    is_testnet,
                    true,
                    pkt_tx.clone(),
                    feed_stop.clone(),
                )
                .await
                {
                    if !venue.is_live() {
                        tracing::warn!("Bybit WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Bybit WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::OkxWs => {
                let is_demo = !venue.is_live();
                if let Err(err) = stream_okx_public_ws(
                    symbol.clone(),
                    is_demo,
                    true,
                    pkt_tx.clone(),
                    feed_stop.clone(),
                )
                .await
                {
                    if !venue.is_live() {
                        tracing::warn!("OKX WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("OKX WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::AlpacaWs => {
                let (api_key, api_secret) = alpaca_creds
                    .map(|c| (c.api_key, c.api_secret))
                    .unwrap_or_default();
                if let Err(err) = stream_alpaca_public_ws(
                    symbol.clone(),
                    api_key,
                    api_secret,
                    venue.is_live(),
                    pkt_tx.clone(),
                    feed_stop.clone(),
                )
                .await
                {
                    if !venue.is_live() {
                        tracing::warn!("Alpaca WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Alpaca WS failed on live venue: {err}");
                    }
                }
            }
            MarketFeedSource::SimulatedTick | MarketFeedSource::IbkrTws => {
                if !venue.is_live() {
                    run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                        .await;
                }
            }
        }
    });
}

pub(crate) async fn run_sim_tick_feed(
    symbol: String,
    start_price: f64,
    interval_ms: u64,
    tx: mpsc::Sender<LiveMarketPacket>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut rng = ChaCha8Rng::seed_from_u64(now_ns() as u64);
    let mut mid = start_price.max(0.01);
    let mut latent_pressure = 0.0_f64;
    let mut prev_imb = 0.0_f64;
    let mut prev_micro_shock = 0.0_f64;
    let mut toxic_burst = 0usize;
    let mut toxic_dir = 1.0_f64;
    let mut base_bid_q = 9.0_f64;
    let mut base_ask_q = 9.0_f64;
    let mut seq_counter = 0_i64;
    let half_spread_frac = 0.000075;
    let dt_scale = ((interval_ms.max(1) as f64) / 25.0).sqrt().clamp(0.35, 2.2);
    let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(1)));

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {
                if toxic_burst == 0 && rng.gen_bool(0.0015) {
                    toxic_burst = rng.gen_range(25..60);
                    toxic_dir = if rng.gen_bool(0.5) { 1.0 } else { -1.0 };
                }
                let in_toxic = toxic_burst > 0;
                if in_toxic {
                    toxic_burst -= 1;
                }

                let u1: f64 = rng.gen_range(1e-12..1.0);
                let u2: f64 = rng.gen_range(0.0..1.0);
                let z_flow = (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
                let u3: f64 = rng.gen_range(1e-12..1.0);
                let u4: f64 = rng.gen_range(0.0..1.0);
                let z_noise = (-2.0 * u3.ln()).sqrt() * (2.0 * std::f64::consts::PI * u4).cos();

                let alpha_impact = prev_imb * half_spread_frac * 0.30;
                let toxic_drift = if in_toxic { toxic_dir * half_spread_frac * 0.22 } else { 0.0 };
                let micro_shock = z_noise * half_spread_frac * 0.32 * dt_scale;
                let bounce = -0.24 * prev_micro_shock;
                prev_micro_shock = micro_shock;
                mid = (mid * (1.0 + alpha_impact + toxic_drift + micro_shock + bounce)).max(0.01);

                let burst_push = if in_toxic { toxic_dir * 0.36 } else { 0.0 };
                latent_pressure = (latent_pressure * 0.84 + z_flow * 0.28 + burst_push).clamp(-1.0, 1.0);

                let spread_mult = if in_toxic {
                    rng.gen_range(1.15..1.75)
                } else {
                    rng.gen_range(0.78..1.25)
                };
                let half_spread = mid * half_spread_frac * spread_mult;
                let bid = mid - half_spread;
                let ask = mid + half_spread;

                let bid_target = (10.0 * (1.0 + 0.70 * latent_pressure)).max(0.6);
                let ask_target = (10.0 * (1.0 - 0.70 * latent_pressure)).max(0.6);
                base_bid_q = (base_bid_q * 0.55 + bid_target * 0.45 * rng.gen_range(0.75..1.28)).max(0.3);
                base_ask_q = (base_ask_q * 0.55 + ask_target * 0.45 * rng.gen_range(0.75..1.28)).max(0.3);
                prev_imb = (base_bid_q - base_ask_q) / (base_bid_q + base_ask_q);

                let buy_hit = rng.gen_bool((0.5 + 0.36 * latent_pressure).clamp(0.07, 0.93));
                let size_base = if in_toxic { rng.gen_range(0.9..3.6) } else { rng.gen_range(0.12..2.4) };
                seq_counter += 1;
                let tick = Tick {
                    symbol: symbol.clone(),
                    ts_ns: now_ns(),
                    price: if buy_hit { ask } else { bid },
                    size: size_base * (1.0 + 0.4 * latent_pressure.abs()),
                    bid,
                    ask,
                    bid_size: base_bid_q,
                    ask_size: base_ask_q,
                };
                if tx
                    .send(LiveMarketPacket {
                        tick,
                        orderbook: None,
                        seq_id: Some(seq_counter),
                        book_update_id: None,
                        funding_rate_bps: None,
                        next_funding_ts_ns: None,
                        option_chain: None,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    }
}

pub(crate) fn synthesize_l2_book(tick: &Tick) -> OrderBookSnapshot {
    let step = (tick.ask - tick.bid).max(tick.price * 0.00005);
    let mut bids = Vec::with_capacity(5);
    let mut asks = Vec::with_capacity(5);
    for i in 0..5 {
        let f = i as f64;
        bids.push(OrderBookLevel {
            price: tick.bid - f * step,
            size: tick.bid_size * (1.0 + f * 0.45),
        });
        asks.push(OrderBookLevel {
            price: tick.ask + f * step,
            size: tick.ask_size * (1.0 + f * 0.45),
        });
    }
    OrderBookSnapshot {
        symbol: tick.symbol.clone(),
        ts_ns: tick.ts_ns,
        bids,
        asks,
    }
}

/// Individual weighted strategy sleeve executed inside `run_unified_session` for Meta-Portfolios.
pub struct MetaSleeveRuntime {
    pub name: String,
    pub symbol: String,
    pub weight: f64,
    pub resolution: Resolution,
    pub runtime: Box<dyn StrategyRuntime>,
    pub indicators: IndicatorRegistry,
    pub consolidators: ConsolidatorRegistry,
    pub primary_consolidators: HashMap<String, BarConsolidator>,
    pub schedules: Vec<(usize, String)>,
    pub primitives: SessionPrimitives,
    pub primary_event_count: usize,
}

fn scale_meta_actions(
    actions: Vec<quantlab_core::StrategyAction>,
    sleeve_name: &str,
    sleeve_weight: f64,
    portfolio: &PortfolioAccountant,
    last_prices: &HashMap<String, f64>,
) -> Vec<quantlab_core::StrategyAction> {
    use quantlab_core::{StrategyAction, StrategyActionKind};
    let w = sleeve_weight.max(0.0);
    let mut out = Vec::with_capacity(actions.len());
    for act in actions {
        match act.kind {
            StrategyActionKind::SubmitOrder { mut request } => {
                request.quantity *= w;
                if !request.tag.starts_with("meta:") {
                    request.tag = format!("meta:{sleeve_name}:{}", request.tag);
                }
                if request.quantity > 1e-9 {
                    out.push(StrategyAction {
                        kind: StrategyActionKind::SubmitOrder { request },
                    });
                }
            }
            StrategyActionKind::SetHoldings {
                symbol,
                target_weight,
                tag,
            } => {
                if let Some(oreq) = crate::matching::MatchingEngine::build_target_weight_order(
                    &symbol,
                    target_weight * w,
                    if tag.starts_with("meta:") {
                        tag
                    } else {
                        format!("meta:{sleeve_name}:{tag}")
                    },
                    portfolio,
                    last_prices,
                ) {
                    out.push(StrategyAction {
                        kind: StrategyActionKind::SubmitOrder { request: oreq },
                    });
                }
            }
            StrategyActionKind::RebalancePortfolio { targets, tag } => {
                let scaled: BTreeMap<String, f64> =
                    targets.into_iter().map(|(k, v)| (k, v * w)).collect();
                let full_tag = if tag.starts_with("meta:") {
                    tag
                } else {
                    format!("meta:{sleeve_name}:{tag}")
                };
                for oreq in crate::matching::MatchingEngine::build_portfolio_rebalance_orders(
                    &scaled,
                    &full_tag,
                    portfolio,
                    last_prices,
                ) {
                    out.push(StrategyAction {
                        kind: StrategyActionKind::SubmitOrder { request: oreq },
                    });
                }
            }
            StrategyActionKind::SubmitAlgoOrder { mut spec } => {
                spec.total_quantity *= w;
                if !spec.tag.starts_with("meta:") {
                    spec.tag = format!("meta:{sleeve_name}:{}", spec.tag);
                }
                if spec.total_quantity > 1e-9 {
                    out.push(StrategyAction {
                        kind: StrategyActionKind::SubmitAlgoOrder { spec },
                    });
                }
            }
            StrategyActionKind::Liquidate { symbol, mut tag } => {
                if !tag.starts_with("meta:") {
                    tag = format!("meta:{sleeve_name}:{tag}");
                }
                out.push(StrategyAction {
                    kind: StrategyActionKind::Liquidate { symbol, tag },
                });
            }
            StrategyActionKind::QuoteTwoSided {
                symbol,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                price_tolerance_bps,
                mut tag,
            } => {
                if !tag.starts_with("meta:") {
                    tag = format!("meta:{sleeve_name}:{tag}");
                }
                out.push(StrategyAction {
                    kind: StrategyActionKind::QuoteTwoSided {
                        symbol,
                        bid_price,
                        bid_size: bid_size * w,
                        ask_price,
                        ask_size: ask_size * w,
                        price_tolerance_bps,
                        tag,
                    },
                });
            }
            other => out.push(StrategyAction { kind: other }),
        }
    }
    out
}

pub struct UnifiedSessionInputs {
    pub session_id: String,
    pub symbol: String,
    pub extra_symbols: Vec<String>,
    pub primary_alias: Option<String>,
    pub extra_feed_specs: Vec<ExtraVenueFeedSpec>,
    pub feed_source: MarketFeedSource,
    pub resolution: Resolution,
    pub schedules: Vec<(usize, String)>,
    pub tick_interval_ms: u64,
    pub start_price: f64,
    pub adapter: Box<dyn BrokerAdapter>,
    pub alpaca_creds: Option<BrokerCredentials>,
    pub ibkr_opt_cfg: Option<crate::ibkr::IbkrConfig>,
    pub capture_option_chain: bool,
    pub option_chain_provider: Option<String>,
    pub option_chain_interval_secs: u64,
    pub option_chain_endpoint_override: Option<String>,
    pub allow_loopback_overrides: bool,
    pub runtime: Box<dyn StrategyRuntime>,
    pub meta_sleeves: Vec<MetaSleeveRuntime>,
    pub indicators: IndicatorRegistry,
    pub consolidators: ConsolidatorRegistry,
    pub primitives: SessionPrimitives,
    pub object_store: HashMap<String, String>,
    pub persist_store: Option<ObjectStorePersistFn>,
    pub portfolio: PortfolioAccountant,
    pub exec_cfg: ExecutionConfig,
    pub risk_cfg: RiskConfig,
    pub initial_risk_state: Option<RiskGateState>,
    pub initial_open_orders: Vec<Order>,
    pub initial_session_start_ts_ns: Option<i64>,
    pub initial_seen_fill_ids: HashSet<String>,
    pub initial_seen_fallback_keys: HashSet<FallbackFillKey>,
    pub algo_scheduler: ExecAlgoScheduler,
    pub logs: Vec<LogEntry>,
    pub shared_snap: Arc<RwLock<PaperSessionSnapshot>>,
    pub archived_ticks: Arc<RwLock<Vec<Tick>>>,
    pub alerts: Option<AlertDispatcher>,
    pub journal: Option<Arc<dyn LiveSessionJournal>>,
    pub journal_config_json: String,
    pub started_at: String,
    pub cmd_rx: mpsc::Receiver<SessionCommand>,
    pub stop_tx: watch::Sender<bool>,
    pub stop_rx: watch::Receiver<bool>,
    pub ws_tx: broadcast::Sender<PaperWsEvent>,
    pub reconcile_interval: Duration,
    pub run_startup_reconcile: bool,
    pub extra_pkt_rx: Option<mpsc::Receiver<LiveMarketPacket>>,
}

/// Single canonical asynchronous execution & strategy event loop covering
/// `LocalPaper`, `IBKR`, `Binance Spot/USD-M`, `Bybit`, `OKX`, and `Alpaca`.
pub async fn run_unified_session(mut input: UnifiedSessionInputs) {
    let session_id = input.session_id;
    let symbol = input.symbol;
    let resolution = input.resolution;
    let start_price = input.start_price;
    let mut adapter = input.adapter;
    let mut runtime = input.runtime;
    let mut meta_sleeves = input.meta_sleeves;
    let mut indicators = input.indicators;
    let mut consolidators = input.consolidators;
    let mut primitives = input.primitives;
    let mut object_store = input.object_store;
    let persist_store = input.persist_store;
    let mut portfolio = input.portfolio;
    let exec_cfg = input.exec_cfg;
    let mut schedules = input.schedules;
    let mut logs = input.logs;
    let shared_snap = input.shared_snap;
    let archived_ticks = input.archived_ticks;
    let alerts = input.alerts;
    let journal = input.journal;
    let journal_config_json = input.journal_config_json;
    let started_at = input.started_at;
    let ws_tx = input.ws_tx;
    let stop_tx = input.stop_tx;
    let stop_rx = input.stop_rx;
    let mut cmd_rx = input.cmd_rx;
    let mut algo_scheduler = input.algo_scheduler;
    let mut auto_hedger = crate::auto_hedger::AutoHedger::new(exec_cfg.auto_hedge.clone());

    let mut risk = RiskGate::new(input.risk_cfg, portfolio.initial_cash);
    if let Some(ref rst) = input.initial_risk_state {
        risk.restore_state(rst);
    }
    adapter.set_risk_config(&risk.config);

    let mut microstructure = MicrostructureRegistry::new();
    let mut tracker = LatencyTracker::new(2048);
    let mut funding_tracker = LiveFundingTracker::default();
    let mut last_prices: HashMap<String, f64> = HashMap::new();
    let mut bid_asks: HashMap<String, (f64, f64)> = HashMap::new();
    let mut primary_consolidators: HashMap<String, BarConsolidator> = HashMap::new();
    let mut primary_event_count = 0usize;
    let mut ticks_processed = 0u64;
    let mut ws_reconnect_count = 0u64;
    let mut recent_orders: Vec<Order> = Vec::new();
    let mut open_orders: BTreeMap<String, Order> = BTreeMap::new();
    for o in input.initial_open_orders {
        if o.status.is_open() {
            open_orders.insert(o.id.clone(), o);
        }
    }
    let mut recent_fills: Vec<Fill> = Vec::new();
    let mut seen_fill_ids: HashSet<String> = input.initial_seen_fill_ids;
    let mut seen_fallback_keys: HashSet<FallbackFillKey> = input.initial_seen_fallback_keys;
    let mut seen_all_fill_keys: HashSet<FallbackFillKey> = seen_fallback_keys.clone();
    let session_start_ts_ns = input
        .initial_session_start_ts_ns
        .filter(|&ts| ts > 0)
        .unwrap_or_else(|| now_ns().saturating_sub(SESSION_CLOCK_SKEW_NS));
    let mut prev_rth_date: Option<chrono::NaiveDate> = None;
    let mut last_reg_t_date: Option<chrono::NaiveDate> = None;
    let mut last_tick: Option<Tick> = None;
    let mut last_book: Option<OrderBookSnapshot> = None;
    let mut last_broadcast = Instant::now();
    let mut last_checkpoint = Instant::now();
    let is_local_sim = adapter.is_local_sim();

    let mut event_poll_timer = tokio::time::interval(Duration::from_millis(25));
    event_poll_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    event_poll_timer.tick().await;

    let mut reconcile_timer =
        tokio::time::interval(input.reconcile_interval.max(Duration::from_millis(20)));
    reconcile_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    reconcile_timer.tick().await;

    let (pkt_tx, mut pkt_rx) = mpsc::channel::<LiveMarketPacket>(256);
    if let Some(ext_rx) = input.extra_pkt_rx.take() {
        pkt_rx = ext_rx;
    } else {
        let primary_tag = if !input.extra_feed_specs.is_empty() {
            input.primary_alias.clone()
        } else {
            None
        };
        let (base_primary, _) = quantlab_core::parse_qualified_symbol(&symbol);
        spawn_public_market_feed_tagged(
            input.feed_source,
            adapter.venue(),
            base_primary.clone(),
            primary_tag,
            start_price,
            input.tick_interval_ms,
            input.alpaca_creds.clone(),
            pkt_tx.clone(),
            stop_rx.clone(),
        );
        if !adapter.venue().is_ibkr() {
            for (i, esym) in input.extra_symbols.iter().enumerate() {
                let (base_es, _) = quantlab_core::parse_qualified_symbol(esym);
                if base_es.eq_ignore_ascii_case(&base_primary) {
                    continue;
                }
                spawn_public_market_feed_tagged(
                    input.feed_source,
                    adapter.venue(),
                    base_es,
                    None,
                    start_price + ((i + 1) as f64) * 50.0,
                    input.tick_interval_ms,
                    input.alpaca_creds.clone(),
                    pkt_tx.clone(),
                    stop_rx.clone(),
                );
            }
        }
        for extra in input.extra_feed_specs {
            let (base_ext, _) = quantlab_core::parse_qualified_symbol(&extra.symbol);
            spawn_public_market_feed_tagged(
                extra.feed_source,
                extra.venue,
                base_ext,
                Some(extra.alias),
                extra.start_price.max(0.01),
                input.tick_interval_ms,
                extra.alpaca_creds,
                pkt_tx.clone(),
                stop_rx.clone(),
            );
        }
        if input.capture_option_chain {
            if let Some(ib_cfg) = input
                .ibkr_opt_cfg
                .clone()
                .filter(|_| adapter.venue().is_ibkr())
            {
                let p_tx = pkt_tx.clone();
                let mut p_stop = stop_rx.clone();
                let p_sym = base_primary.clone();
                let p_int = Duration::from_secs(input.option_chain_interval_secs.clamp(1, 300));
                tokio::spawn(async move {
                    let mut poll_tick = tokio::time::interval(p_int);
                    poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    loop {
                        match crate::ibkr::fetch_ibkr_option_chain(
                            &ib_cfg,
                            &p_sym,
                            0,
                            3,
                            5,
                            start_price,
                        )
                        .await
                        {
                            Ok(chain) => {
                                let ts_ns = chain.ts_ns;
                                let und_px = chain.underlying_price.max(0.01);
                                let pkt = LiveMarketPacket {
                                    tick: Tick {
                                        symbol: p_sym.clone(),
                                        ts_ns,
                                        price: und_px,
                                        size: 0.0,
                                        bid: und_px,
                                        ask: und_px,
                                        bid_size: 0.0,
                                        ask_size: 0.0,
                                    },
                                    orderbook: None,
                                    seq_id: None,
                                    book_update_id: None,
                                    funding_rate_bps: None,
                                    next_funding_ts_ns: None,
                                    option_chain: Some(Arc::new(chain)),
                                };
                                if p_tx.send(pkt).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "Live IBKR option-chain poll failed for {p_sym}: {err}"
                                );
                            }
                        }
                        tokio::select! {
                            _ = poll_tick.tick() => {}
                            _ = p_stop.changed() => {
                                if *p_stop.borrow() {
                                    break;
                                }
                            }
                        }
                    }
                });
            } else {
                let opt_prov = input
                    .option_chain_provider
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .or_else(|| match input.feed_source {
                        MarketFeedSource::BybitWs => Some("bybit_options".into()),
                        MarketFeedSource::OkxWs => Some("okx_options".into()),
                        MarketFeedSource::AlpacaWs => Some("alpaca_options".into()),
                        MarketFeedSource::BinanceWs | MarketFeedSource::BinanceHftL2 => {
                            Some("deribit_options".into())
                        }
                        _ => None,
                    });
                if let Some(prov) = opt_prov {
                    let p_tx = pkt_tx.clone();
                    let mut p_stop = stop_rx.clone();
                    let p_sym = base_primary;
                    let p_creds = input
                        .alpaca_creds
                        .clone()
                        .map(|c| (c.api_key, c.api_secret));
                    let p_ep = input.option_chain_endpoint_override.clone();
                    let allow_lb = input.allow_loopback_overrides;
                    let p_int = Duration::from_secs(input.option_chain_interval_secs.clamp(1, 300));
                    tokio::spawn(async move {
                        let mut poll_tick = tokio::time::interval(p_int);
                        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        loop {
                            let cred_ref = p_creds.as_ref().map(|(k, s)| (k.as_str(), s.as_str()));
                            match crate::option_chain_feed::poll_venue_option_chain(
                                &prov,
                                &p_sym,
                                cred_ref,
                                p_ep.as_deref(),
                                allow_lb,
                            )
                            .await
                            {
                                Ok(chain) => {
                                    let ts_ns = chain.ts_ns;
                                    let und_px = chain.underlying_price.max(0.01);
                                    let pkt = LiveMarketPacket {
                                        tick: Tick {
                                            symbol: p_sym.clone(),
                                            ts_ns,
                                            price: und_px,
                                            size: 0.0,
                                            bid: und_px,
                                            ask: und_px,
                                            bid_size: 0.0,
                                            ask_size: 0.0,
                                        },
                                        orderbook: None,
                                        seq_id: None,
                                        book_update_id: None,
                                        funding_rate_bps: None,
                                        next_funding_ts_ns: None,
                                        option_chain: Some(Arc::new(chain)),
                                    };
                                    if p_tx.send(pkt).await.is_err() {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        "Live option-chain poll failed for {p_sym} on provider {prov}: {err}"
                                    );
                                }
                            }
                            tokio::select! {
                                _ = poll_tick.tick() => {}
                                _ = p_stop.changed() => {
                                    if *p_stop.borrow() {
                                        break;
                                    }
                                }
                            }
                        }
                    });
                }
            }
        }
        drop(pkt_tx);
    }

    if let Some(ref j) = journal {
        checkpoint_session_with_dedup(
            j.as_ref(),
            &session_id,
            &journal_config_json,
            &started_at,
            LiveSessionStatus::Running,
            &portfolio,
            &risk,
            &open_orders,
            &adapter.export_deferred_brackets(),
            &algo_scheduler,
            session_start_ts_ns,
            &seen_fill_ids,
            &seen_fallback_keys,
            now_ns(),
        );
    }

    {
        let init_ts = now_ns();
        for sleeve in &meta_sleeves {
            let hg = sleeve.primitives.shared_history.read();
            risk.refresh_factor_context_from_history(&hg, init_ts, None);
        }
        let hg = primitives.shared_history.read();
        risk.refresh_factor_context_from_history(&hg, init_ts, None);
    }
    let mut last_factor_refresh = Instant::now();
    let mut first_reconcile_pending = input.run_startup_reconcile;

    loop {
        let mut force_broadcast = false;
        let mut force_checkpoint = false;
        let mut stop_now = false;
        let mut do_reconcile = first_reconcile_pending;
        first_reconcile_pending = false;

        let mut incoming_pkts: Vec<LiveMarketPacket> = Vec::new();

        if !do_reconcile {
            tokio::select! {
                Some(cmd) = cmd_rx.recv() => {
                    force_broadcast = true;
                    force_checkpoint = true;
                    match cmd {
                        SessionCommand::ManualOrder(mreq) => {
                            let ts = now_ns();
                            let ms = mreq.symbol.to_uppercase();
                            let rpx = last_prices.get(&ms).copied().unwrap_or(start_price);
                            let mut req = OrderRequest::simple(ms, mreq.side, mreq.order_type, mreq.quantity);
                            req.limit_price = mreq.limit_price;
                            req.stop_price = mreq.stop_price;
                            req.trailing_pct = mreq.trailing_pct;
                            req.take_profit = mreq.take_profit;
                            req.stop_loss = mreq.stop_loss;
                            req.extended_hours = mreq.extended_hours;
                            req.time_in_force = mreq.time_in_force;
                            req.tag = "manual".into();
                            if let Some(approved) = route_broker_order_with_journal(
                                &session_id,
                                req.clone(),
                                rpx,
                                ts,
                                &risk,
                                &portfolio,
                                &open_orders,
                                &exec_cfg,
                                &mut logs,
                                alerts.as_ref(),
                                journal.as_deref(),
                            ) {
                                match adapter.submit_order(&approved, rpx).await {
                                    Ok(ord) => {
                                        if let Some(ref reason) = ord.reject_reason {
                                            emit_throttle_alert(alerts.as_ref(), &session_id, reason);
                                        }
                                        if ord.status == OrderStatus::RiskRejected {
                                            record_audit_event(
                                                journal.as_deref(),
                                                &session_id,
                                                ts,
                                                "risk_rejected",
                                                serde_json::json!({
                                                    "order_id": ord.id,
                                                    "symbol": ord.symbol,
                                                    "reason": ord.reject_reason,
                                                }),
                                            );
                                        }
                                        logs.push(LogEntry {
                                            ts_ns: ts,
                                            level: if ord.reject_reason.is_some() { "WARN".into() } else { "INFO".into() },
                                            message: format!(
                                                "Manual {:?} {:?} {} qty={} -> {:?}{}",
                                                ord.order_type,
                                                ord.side,
                                                ord.symbol,
                                                ord.quantity,
                                                ord.status,
                                                ord.reject_reason.as_ref().map(|r| format!(" ({r})")).unwrap_or_default()
                                            ),
                                        });
                                        push_broker_order_ring(ord, &mut open_orders, &mut recent_orders);
                                    }
                                    Err(err) => logs.push(LogEntry {
                                        ts_ns: ts,
                                        level: "ERROR".into(),
                                        message: format!("Manual order error ({}): {err}", adapter.venue().label()),
                                    }),
                                }
                            } else {
                                let rej_ord = Order {
                                    id: format!("rej-{}", uuid::Uuid::new_v4()),
                                    client_order_id: req.client_order_id.unwrap_or_default(),
                                    symbol: req.symbol,
                                    side: req.side,
                                    order_type: req.order_type,
                                    quantity: req.quantity,
                                    filled_qty: 0.0,
                                    avg_fill_price: 0.0,
                                    limit_price: req.limit_price,
                                    stop_price: req.stop_price,
                                    trailing_amount: req.trailing_amount,
                                    trailing_pct: req.trailing_pct,
                                    take_profit: req.take_profit,
                                    stop_loss: req.stop_loss,
                                    oco_group: req.oco_group,
                                    time_in_force: req.time_in_force,
                                    post_only: req.post_only,
                                    queue_ahead_qty: 0.0,
                                    effective_ts_ns: ts,
                                    pending_cancel_ts_ns: None,
                                    parent_algo_id: req.parent_algo_id,
                                    extended_hours: req.extended_hours,
                                    status: OrderStatus::RiskRejected,
                                    fee: 0.0,
                                    slippage: 0.0,
                                    created_ts_ns: ts,
                                    updated_ts_ns: ts,
                                    reject_reason: logs.last().map(|l| l.message.clone()),
                                    tag: req.tag,
                                };
                                push_broker_order_ring(rej_ord, &mut open_orders, &mut recent_orders);
                            }
                        }
                        SessionCommand::CancelOrder(oid) => {
                            if adapter.cancel_order(&oid).await.is_ok() {
                                risk.record_cancel();
                                logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "INFO".into(),
                                    message: format!("Cancelled order {oid}."),
                                });
                            }
                            open_orders.remove(&oid);
                        }
                        SessionCommand::CancelAlgo(pid) => {
                            let ts = now_ns();
                            let cids = algo_scheduler.cancel_algo(&pid, ts);
                            for cid in &cids {
                                if adapter.cancel_order(cid).await.is_ok() {
                                    risk.record_cancel();
                                }
                                open_orders.remove(cid);
                            }
                            logs.push(LogEntry {
                                ts_ns: ts,
                                level: "INFO".into(),
                                message: format!("Cancelled algo {pid} ({} child order(s)).", cids.len()),
                            });
                        }
                        SessionCommand::CancelAll => {
                            let ts = now_ns();
                            for cid in algo_scheduler.abort_all(ts, "CancelAll invoked") {
                                if adapter.cancel_order(&cid).await.is_ok() {
                                    risk.record_cancel();
                                }
                                open_orders.remove(&cid);
                            }
                            if let Ok(n) = adapter.cancel_all(None).await {
                                for _ in 0..n {
                                    risk.record_cancel();
                                }
                                logs.push(LogEntry {
                                    ts_ns: ts,
                                    level: "INFO".into(),
                                    message: format!("Cancelled {n} open order(s)."),
                                });
                            }
                            open_orders.clear();
                        }
                        SessionCommand::SetKillSwitch(active) => {
                            let ts = now_ns();
                            risk.config.kill_switch_active = active;
                            adapter.set_risk_config(&risk.config);
                            if active {
                                for cid in algo_scheduler.abort_all(ts, "Emergency kill switch activated") {
                                    if adapter.cancel_order(&cid).await.is_ok() {
                                        risk.record_cancel();
                                    }
                                    open_orders.remove(&cid);
                                }
                                let prev_open = open_orders.len();
                                if let Ok(flatten_ords) = adapter.flatten_all(None).await {
                                    for _ in 0..prev_open {
                                        risk.record_cancel();
                                    }
                                    open_orders.clear();
                                    for o in flatten_ords {
                                        push_broker_order_ring(o, &mut open_orders, &mut recent_orders);
                                    }
                                }
                                logs.push(LogEntry {
                                    ts_ns: ts,
                                    level: "ERROR".into(),
                                    message: "EMERGENCY KILL SWITCH ACTIVATED — cancelled all open orders and flattened positions!".into(),
                                });
                            } else {
                                logs.push(LogEntry {
                                    ts_ns: ts,
                                    level: "WARN".into(),
                                    message: "Kill switch reset by operator — order flow re-enabled.".into(),
                                });
                            }
                        }
                        SessionCommand::UpdateRisk(cfg) => {
                            risk.config = cfg;
                            adapter.set_risk_config(&risk.config);
                            logs.push(LogEntry {
                                ts_ns: now_ns(),
                                level: "INFO".into(),
                                message: "Updated live pre-trade risk limits.".into(),
                            });
                        }
                        SessionCommand::ForceReconcile => {
                            do_reconcile = true;
                        }
                        SessionCommand::Stop => {
                            stop_now = true;
                        }
                    }
                }
                maybe_pkt = pkt_rx.recv(), if !adapter.venue().is_ibkr() => {
                    if let Some(pkt) = maybe_pkt {
                        incoming_pkts.push(pkt);
                    } else if !is_local_sim {
                        break;
                    }
                }
                _ = event_poll_timer.tick() => {
                    if algo_scheduler.has_active() {
                        let ts_ns = now_ns();
                        let (a_children, a_cancels) = algo_scheduler.on_timer(
                            ts_ns,
                            &last_prices,
                            &bid_asks,
                            &risk,
                            &portfolio.symbols,
                        );
                        for cid in a_cancels {
                            if adapter.cancel_order(&cid).await.is_ok() {
                                risk.record_cancel();
                                record_audit_event(
                                    journal.as_deref(),
                                    &session_id,
                                    ts_ns,
                                    "order_cancelled",
                                    serde_json::json!({ "order_id": cid, "algo_timer": true }),
                                );
                            }
                            open_orders.remove(&cid);
                            force_checkpoint = true;
                        }
                        for (pid, child_req) in a_children {
                            let rpx = last_prices
                                .get(&child_req.symbol.to_uppercase())
                                .copied()
                                .unwrap_or(start_price);
                            if let Some(approved) = route_broker_order_with_journal(
                                &session_id,
                                child_req,
                                rpx,
                                ts_ns,
                                &risk,
                                &portfolio,
                                &open_orders,
                                &exec_cfg,
                                &mut logs,
                                alerts.as_ref(),
                                journal.as_deref(),
                            ) {
                                if let Ok(ord) = adapter.submit_order(&approved, rpx).await {
                                    record_audit_event(
                                        journal.as_deref(),
                                        &session_id,
                                        ts_ns,
                                        "order_submitted",
                                        serde_json::json!({
                                            "order_id": ord.id,
                                            "parent_algo_id": pid,
                                            "symbol": ord.symbol,
                                            "side": ord.side,
                                            "quantity": ord.quantity,
                                        }),
                                    );
                                    algo_scheduler.register_child_order(&pid, &ord.id);
                                    algo_scheduler.on_child_order_update(&ord, ts_ns);
                                    push_broker_order_ring(ord, &mut open_orders, &mut recent_orders);
                                    force_broadcast = true;
                                    force_checkpoint = true;
                                }
                            }
                        }
                    }
                }
                _ = reconcile_timer.tick() => {
                    do_reconcile = true;
                }
                else => break,
            }
        }

        // Process inbound market packets (from WS/Sim feeds or live OptionChain recorders).
        for pkt in incoming_pkts {
            let t0 = Instant::now();
            if let Some(chain) = pkt.option_chain {
                portfolio.mark_to_market(&last_prices);
                let c_snap = portfolio.snapshot(chain.ts_ns);
                let ref_px = if chain.underlying_price > 0.0 {
                    chain.underlying_price
                } else {
                    start_price
                };
                if meta_sleeves.is_empty() {
                    let acts = evaluate_strategy_on_option_chain(
                        runtime.as_mut(),
                        chain.as_ref(),
                        &c_snap,
                        &mut indicators,
                        &microstructure,
                        &primitives,
                        &last_prices,
                        &object_store,
                        &mut logs,
                    );
                    if !acts.is_empty() {
                        execute_broker_action_queue_with_journal(
                            &session_id,
                            acts,
                            ref_px,
                            chain.ts_ns,
                            true,
                            adapter.as_mut(),
                            &risk,
                            &portfolio,
                            &exec_cfg,
                            &last_prices,
                            &bid_asks,
                            &mut algo_scheduler,
                            &mut indicators,
                            &mut consolidators,
                            &mut primary_consolidators,
                            &mut schedules,
                            &mut primitives,
                            &mut object_store,
                            persist_store.as_ref(),
                            &mut open_orders,
                            &mut recent_orders,
                            &mut logs,
                            alerts.as_ref(),
                            journal.as_deref(),
                        )
                        .await;
                        force_broadcast = true;
                        force_checkpoint = true;
                    }
                } else {
                    for sleeve in &mut meta_sleeves {
                        let raw_acts = evaluate_strategy_on_option_chain(
                            sleeve.runtime.as_mut(),
                            chain.as_ref(),
                            &c_snap,
                            &mut sleeve.indicators,
                            &microstructure,
                            &sleeve.primitives,
                            &last_prices,
                            &object_store,
                            &mut logs,
                        );
                        let acts = scale_meta_actions(
                            raw_acts,
                            &sleeve.name,
                            sleeve.weight,
                            &portfolio,
                            &last_prices,
                        );
                        if !acts.is_empty() {
                            execute_broker_action_queue_with_journal(
                                &session_id,
                                acts,
                                ref_px,
                                chain.ts_ns,
                                true,
                                adapter.as_mut(),
                                &risk,
                                &portfolio,
                                &exec_cfg,
                                &last_prices,
                                &bid_asks,
                                &mut algo_scheduler,
                                &mut sleeve.indicators,
                                &mut sleeve.consolidators,
                                &mut sleeve.primary_consolidators,
                                &mut sleeve.schedules,
                                &mut sleeve.primitives,
                                &mut object_store,
                                persist_store.as_ref(),
                                &mut open_orders,
                                &mut recent_orders,
                                &mut logs,
                                alerts.as_ref(),
                                journal.as_deref(),
                            )
                            .await;
                            force_broadcast = true;
                            force_checkpoint = true;
                        }
                    }
                }
            }

            let tick = pkt.tick;
            if tick.price <= 0.0 {
                continue;
            }
            let ob_opt = if is_local_sim {
                Some(pkt.orderbook.unwrap_or_else(|| synthesize_l2_book(&tick)))
            } else {
                pkt.orderbook
            };
            if let Some(ref book) = ob_opt {
                microstructure.update_orderbook(book);
                last_book = Some(book.clone());
            }
            ticks_processed += 1;
            portfolio.settle_due_cash(tick.ts_ns);
            if exec_cfg.enforce_reg_t_eod {
                let cal = primitives.active_calendar;
                let s_date = cal.session_date(tick.ts_ns);
                let s_kind = cal.classify_session(tick.ts_ns);
                if let Some(prev_dt) = prev_rth_date {
                    if s_date > prev_dt && last_reg_t_date != Some(prev_dt) {
                        if let Some(msg) = portfolio.check_reg_t_eod(tick.ts_ns) {
                            logs.push(LogEntry {
                                ts_ns: tick.ts_ns,
                                level: "RISK".into(),
                                message: msg,
                            });
                        }
                        last_reg_t_date = Some(prev_dt);
                    }
                }
                if matches!(
                    s_kind,
                    quantlab_core::TradingSessionKind::PostMarket
                        | quantlab_core::TradingSessionKind::Closed
                ) && last_reg_t_date != Some(s_date)
                {
                    if let Some(msg) = portfolio.check_reg_t_eod(tick.ts_ns) {
                        logs.push(LogEntry {
                            ts_ns: tick.ts_ns,
                            level: "RISK".into(),
                            message: msg,
                        });
                    }
                    last_reg_t_date = Some(s_date);
                }
                if s_kind == quantlab_core::TradingSessionKind::Regular {
                    prev_rth_date = Some(s_date);
                }
            }
            push_archived_tick(&archived_ticks, &tick);
            primitives.push_event(&MarketEvent::Tick(tick.clone()));
            last_prices.insert(tick.symbol.clone(), tick.price);
            if tick.bid > 0.0 && tick.ask > 0.0 {
                bid_asks.insert(tick.symbol.clone(), (tick.bid, tick.ask));
            }
            microstructure.update_tick(&tick);

            if is_local_sim {
                adapter.on_market_packet(&tick, ob_opt.as_ref());
                let (exp_warns, exp_infos) = adapter.settle_local_options(tick.ts_ns, &last_prices);
                for w in exp_warns {
                    logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "WARN".into(),
                        message: w,
                    });
                }
                for info in exp_infos {
                    logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "INFO".into(),
                        message: info,
                    });
                }
                adapter.sync_local_portfolio(&mut portfolio);
            }

            if algo_scheduler.has_active() {
                let (a_children, a_cancels) = algo_scheduler.on_market_event(
                    tick.ts_ns,
                    &tick.symbol,
                    tick.price,
                    bid_asks.get(&tick.symbol).copied(),
                    tick.size,
                    microstructure.get(&tick.symbol),
                    &risk,
                    &portfolio.symbols,
                );
                for cid in a_cancels {
                    if adapter.cancel_order(&cid).await.is_ok() {
                        risk.record_cancel();
                        record_audit_event(
                            journal.as_deref(),
                            &session_id,
                            tick.ts_ns,
                            "order_cancelled",
                            serde_json::json!({ "order_id": cid, "algo_market_event": true }),
                        );
                    }
                    open_orders.remove(&cid);
                }
                for (pid, child_req) in a_children {
                    if let Some(approved) = route_broker_order_with_journal(
                        &session_id,
                        child_req,
                        tick.price,
                        tick.ts_ns,
                        &risk,
                        &portfolio,
                        &open_orders,
                        &exec_cfg,
                        &mut logs,
                        alerts.as_ref(),
                        journal.as_deref(),
                    ) {
                        if let Ok(ord) = adapter.submit_order(&approved, tick.price).await {
                            record_audit_event(
                                journal.as_deref(),
                                &session_id,
                                tick.ts_ns,
                                "order_submitted",
                                serde_json::json!({
                                    "order_id": ord.id,
                                    "parent_algo_id": pid,
                                    "symbol": ord.symbol,
                                    "side": ord.side,
                                    "quantity": ord.quantity,
                                }),
                            );
                            algo_scheduler.register_child_order(&pid, &ord.id);
                            algo_scheduler.on_child_order_update(&ord, tick.ts_ns);
                            push_broker_order_ring(ord, &mut open_orders, &mut recent_orders);
                            force_broadcast = true;
                            force_checkpoint = true;
                        }
                    }
                }
            }

            if last_factor_refresh.elapsed() >= Duration::from_secs(5) {
                last_factor_refresh = Instant::now();
                for sleeve in &meta_sleeves {
                    let hg = sleeve.primitives.shared_history.read();
                    risk.refresh_factor_context_from_history(&hg, tick.ts_ns, None);
                }
                let hg = primitives.shared_history.read();
                risk.refresh_factor_context_from_history(&hg, tick.ts_ns, None);
            }

            if auto_hedger.is_enabled() {
                let h_sym = auto_hedger.config.hedge_symbol.trim().to_uppercase();
                if let Some(&h_px) = last_prices.get(&h_sym) {
                    let pf_snap_h = portfolio.snapshot(tick.ts_ns);
                    let h_props = portfolio.symbols.resolve(&h_sym);
                    let h_beta = risk.asset_beta(&h_sym);
                    let (_, _, _, p_beta) =
                        risk.estimate_portfolio_tail_risk(&pf_snap_h, &portfolio.symbols);
                    let pending_hedge_qty: f64 = open_orders
                        .values()
                        .filter(|o| {
                            o.symbol == h_sym && o.tag == crate::auto_hedger::AUTO_HEDGE_TAG
                        })
                        .map(|o| {
                            let rem = (o.quantity - o.filled_qty).max(0.0);
                            match o.side {
                                quantlab_core::OrderSide::Buy => rem,
                                quantlab_core::OrderSide::Sell => -rem,
                            }
                        })
                        .sum();
                    if let Some(h_act) = auto_hedger.evaluate(
                        tick.ts_ns,
                        &pf_snap_h,
                        h_px,
                        h_props.contract_multiplier,
                        h_beta,
                        p_beta,
                        h_props.lot_size,
                        h_props.min_order_qty,
                        pending_hedge_qty,
                    ) {
                        match h_act {
                            crate::auto_hedger::AutoHedgeAction::MarketOrder(h_req) => {
                                if let Some(approved) = route_broker_order_with_journal(
                                    &session_id,
                                    h_req,
                                    h_px,
                                    tick.ts_ns,
                                    &risk,
                                    &portfolio,
                                    &open_orders,
                                    &exec_cfg,
                                    &mut logs,
                                    alerts.as_ref(),
                                    journal.as_deref(),
                                ) {
                                    if let Ok(ord) = adapter.submit_order(&approved, h_px).await {
                                        record_audit_event(
                                            journal.as_deref(),
                                            &session_id,
                                            tick.ts_ns,
                                            "order_submitted",
                                            serde_json::json!({
                                                "order_id": ord.id,
                                                "symbol": ord.symbol,
                                                "side": ord.side,
                                                "quantity": ord.quantity,
                                                "auto_hedge": true,
                                            }),
                                        );
                                        push_broker_order_ring(
                                            ord,
                                            &mut open_orders,
                                            &mut recent_orders,
                                        );
                                        force_broadcast = true;
                                        force_checkpoint = true;
                                    }
                                }
                            }
                            crate::auto_hedger::AutoHedgeAction::TwapAlgo(spec) => {
                                let open_vec: Vec<Order> = open_orders.values().cloned().collect();
                                let (parent, init_children, warn_opt) = algo_scheduler.submit(
                                    spec,
                                    tick.ts_ns,
                                    h_px,
                                    bid_asks.get(&h_sym).copied(),
                                    &pf_snap_h,
                                    &risk,
                                    &exec_cfg,
                                    &portfolio.symbols,
                                    adapter.venue(),
                                    None,
                                    &open_vec,
                                );
                                if let Some(w) = warn_opt {
                                    logs.push(LogEntry {
                                        ts_ns: tick.ts_ns,
                                        level: "WARN".into(),
                                        message: w,
                                    });
                                }
                                for child_req in init_children {
                                    if let Some(approved) = route_broker_order_with_journal(
                                        &session_id,
                                        child_req,
                                        h_px,
                                        tick.ts_ns,
                                        &risk,
                                        &portfolio,
                                        &open_orders,
                                        &exec_cfg,
                                        &mut logs,
                                        alerts.as_ref(),
                                        journal.as_deref(),
                                    ) {
                                        if let Ok(ord) = adapter.submit_order(&approved, h_px).await
                                        {
                                            record_audit_event(
                                                journal.as_deref(),
                                                &session_id,
                                                tick.ts_ns,
                                                "order_submitted",
                                                serde_json::json!({
                                                    "order_id": ord.id,
                                                    "parent_algo_id": parent.parent_id,
                                                    "symbol": ord.symbol,
                                                    "side": ord.side,
                                                    "quantity": ord.quantity,
                                                    "auto_hedge": true,
                                                }),
                                            );
                                            algo_scheduler
                                                .register_child_order(&parent.parent_id, &ord.id);
                                            algo_scheduler.on_child_order_update(&ord, tick.ts_ns);
                                            push_broker_order_ring(
                                                ord,
                                                &mut open_orders,
                                                &mut recent_orders,
                                            );
                                        }
                                    }
                                }
                                force_broadcast = true;
                                force_checkpoint = true;
                            }
                        }
                    }
                }
            }

            if is_local_sim {
                if let Some(rate_bps) = funding_tracker.crossed_rate_bps(
                    &tick.symbol,
                    tick.ts_ns,
                    pkt.funding_rate_bps,
                    pkt.next_funding_ts_ns,
                    adapter.venue(),
                ) {
                    if let Some(msg) =
                        adapter.apply_local_funding(&tick.symbol, rate_bps, tick.price)
                    {
                        logs.push(LogEntry {
                            ts_ns: tick.ts_ns,
                            level: "INFO".into(),
                            message: msg,
                        });
                    }
                    adapter.sync_local_portfolio(&mut portfolio);
                }
            } else {
                portfolio.mark_to_market(&last_prices);
                for bp_warn in
                    portfolio.check_expiring_option_buying_power(tick.ts_ns, &last_prices, 0.01)
                {
                    logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "WARN".into(),
                        message: bp_warn,
                    });
                }
                if let Some(msg) = funding_tracker.on_market_packet(
                    &tick.symbol,
                    tick.ts_ns,
                    tick.price,
                    pkt.funding_rate_bps,
                    pkt.next_funding_ts_ns,
                    adapter.venue(),
                    &mut portfolio,
                    false,
                ) {
                    logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "INFO".into(),
                        message: msg,
                    });
                }
            }

            let snap = portfolio.snapshot(tick.ts_ns);
            risk.update_equity_at(snap.equity, tick.ts_ns);
            if !risk.daily_loss_triggered {
                if let Some(reason) = risk.check_daily_loss_breach(snap.equity) {
                    record_audit_event(
                        journal.as_deref(),
                        &session_id,
                        tick.ts_ns,
                        "kill_switch_triggered",
                        serde_json::json!({
                            "trigger": "daily_loss_limit",
                            "reason": reason,
                            "equity": snap.equity,
                            "auto_flatten": risk.config.auto_flatten_on_daily_loss,
                        }),
                    );
                    logs.push(LogEntry {
                        ts_ns: tick.ts_ns,
                        level: "RISK".into(),
                        message: reason.clone(),
                    });
                    if let Some(disp) = &alerts {
                        disp.emit(AlertEvent::new(
                            format!("daily_loss:{session_id}"),
                            "daily_loss_limit",
                            AlertSeverity::Critical,
                            "Daily Loss Limit Breached",
                            reason,
                            Some(session_id.clone()),
                        ));
                    }
                    if risk.config.auto_flatten_on_daily_loss {
                        risk.config.kill_switch_active = true;
                        adapter.set_risk_config(&risk.config);
                        let _ = algo_scheduler.abort_all(tick.ts_ns, "Daily loss limit breached");
                        let prev_open = open_orders.len();
                        if let Ok(ords) = adapter.flatten_all(None).await {
                            for _ in 0..prev_open {
                                risk.record_cancel();
                            }
                            open_orders.clear();
                            for o in ords {
                                push_broker_order_ring(o, &mut open_orders, &mut recent_orders);
                            }
                        }
                        if is_local_sim {
                            adapter.sync_local_portfolio(&mut portfolio);
                        }
                        force_checkpoint = true;
                    }
                }
            }

            if meta_sleeves.is_empty() {
                let mut actions = primitives
                    .maybe_run_universe_selection(
                        tick.ts_ns,
                        false,
                        &snap,
                        &mut indicators,
                        &microstructure,
                        &mut consolidators,
                        &last_prices,
                        &object_store,
                        runtime.as_mut(),
                        Some(&mut logs),
                    )
                    .unwrap_or_default();
                primitives.evaluate_onnx_bindings(
                    &tick.symbol,
                    tick.price,
                    &microstructure,
                    &mut indicators,
                );
                actions.extend(evaluate_strategy_on_tick(
                    runtime.as_mut(),
                    resolution,
                    &tick,
                    &snap,
                    &mut indicators,
                    &microstructure,
                    &mut consolidators,
                    &mut primary_consolidators,
                    &schedules,
                    &mut primitives,
                    &mut primary_event_count,
                    &last_prices,
                    &object_store,
                    &mut logs,
                ));
                if !actions.is_empty() {
                    execute_broker_action_queue_with_journal(
                        &session_id,
                        actions,
                        tick.price,
                        tick.ts_ns,
                        true,
                        adapter.as_mut(),
                        &risk,
                        &portfolio,
                        &exec_cfg,
                        &last_prices,
                        &bid_asks,
                        &mut algo_scheduler,
                        &mut indicators,
                        &mut consolidators,
                        &mut primary_consolidators,
                        &mut schedules,
                        &mut primitives,
                        &mut object_store,
                        persist_store.as_ref(),
                        &mut open_orders,
                        &mut recent_orders,
                        &mut logs,
                        alerts.as_ref(),
                        journal.as_deref(),
                    )
                    .await;
                    if is_local_sim {
                        adapter.sync_local_portfolio(&mut portfolio);
                    }
                }
            } else {
                let (tick_base, _) = quantlab_core::parse_qualified_symbol(&tick.symbol);
                for sleeve in &mut meta_sleeves {
                    if !sleeve.symbol.eq_ignore_ascii_case(&tick.symbol)
                        && !sleeve.symbol.eq_ignore_ascii_case(&tick_base)
                    {
                        continue;
                    }
                    sleeve
                        .primitives
                        .push_event(&MarketEvent::Tick(tick.clone()));
                    let mut raw_actions = sleeve
                        .primitives
                        .maybe_run_universe_selection(
                            tick.ts_ns,
                            false,
                            &snap,
                            &mut sleeve.indicators,
                            &microstructure,
                            &mut sleeve.consolidators,
                            &last_prices,
                            &object_store,
                            sleeve.runtime.as_mut(),
                            Some(&mut logs),
                        )
                        .unwrap_or_default();
                    sleeve.primitives.evaluate_onnx_bindings(
                        &tick.symbol,
                        tick.price,
                        &microstructure,
                        &mut sleeve.indicators,
                    );
                    raw_actions.extend(evaluate_strategy_on_tick(
                        sleeve.runtime.as_mut(),
                        sleeve.resolution,
                        &tick,
                        &snap,
                        &mut sleeve.indicators,
                        &microstructure,
                        &mut sleeve.consolidators,
                        &mut sleeve.primary_consolidators,
                        &sleeve.schedules,
                        &mut sleeve.primitives,
                        &mut sleeve.primary_event_count,
                        &last_prices,
                        &object_store,
                        &mut logs,
                    ));
                    let actions = scale_meta_actions(
                        raw_actions,
                        &sleeve.name,
                        sleeve.weight,
                        &portfolio,
                        &last_prices,
                    );
                    if !actions.is_empty() {
                        execute_broker_action_queue_with_journal(
                            &session_id,
                            actions,
                            tick.price,
                            tick.ts_ns,
                            true,
                            adapter.as_mut(),
                            &risk,
                            &portfolio,
                            &exec_cfg,
                            &last_prices,
                            &bid_asks,
                            &mut algo_scheduler,
                            &mut sleeve.indicators,
                            &mut sleeve.consolidators,
                            &mut sleeve.primary_consolidators,
                            &mut sleeve.schedules,
                            &mut sleeve.primitives,
                            &mut object_store,
                            persist_store.as_ref(),
                            &mut open_orders,
                            &mut recent_orders,
                            &mut logs,
                            alerts.as_ref(),
                            journal.as_deref(),
                        )
                        .await;
                        if is_local_sim {
                            adapter.sync_local_portfolio(&mut portfolio);
                        }
                    }
                }
            }
            last_tick = Some(tick);
            tracker.record_ns(t0.elapsed().as_nanos() as u64);
        }

        // Drain adapter private WS / TWS / LocalPaper event stream.
        while let Ok(Some(ev)) = adapter.poll_event(Duration::ZERO).await {
            let maybe_cb_ord = match ev {
                BrokerEvent::Tick(tick) => {
                    // For IBKR TWS sessions, market ticks arrive directly from adapter.poll_event.
                    ticks_processed += 1;
                    push_archived_tick(&archived_ticks, &tick);
                    primitives.push_event(&MarketEvent::Tick(tick.clone()));
                    last_prices.insert(tick.symbol.clone(), tick.price);
                    if tick.bid > 0.0 && tick.ask > 0.0 {
                        bid_asks.insert(tick.symbol.clone(), (tick.bid, tick.ask));
                    }
                    microstructure.update_tick(&tick);
                    portfolio.mark_to_market(&last_prices);
                    let snap = portfolio.snapshot(tick.ts_ns);
                    risk.update_equity_at(snap.equity, tick.ts_ns);
                    if !risk.daily_loss_triggered {
                        if let Some(reason) = risk.check_daily_loss_breach(snap.equity) {
                            record_audit_event(
                                journal.as_deref(),
                                &session_id,
                                tick.ts_ns,
                                "kill_switch_triggered",
                                serde_json::json!({
                                    "trigger": "daily_loss_limit",
                                    "reason": reason,
                                    "equity": snap.equity,
                                    "auto_flatten": risk.config.auto_flatten_on_daily_loss,
                                }),
                            );
                            logs.push(LogEntry {
                                ts_ns: tick.ts_ns,
                                level: "RISK".into(),
                                message: reason.clone(),
                            });
                            if risk.config.auto_flatten_on_daily_loss {
                                risk.config.kill_switch_active = true;
                                adapter.set_risk_config(&risk.config);
                                let _ = algo_scheduler
                                    .abort_all(tick.ts_ns, "Daily loss limit breached");
                                let _ = adapter.flatten_all(None).await;
                                open_orders.clear();
                                force_checkpoint = true;
                            }
                        }
                    }
                    if meta_sleeves.is_empty() {
                        let acts = evaluate_strategy_on_tick(
                            runtime.as_mut(),
                            resolution,
                            &tick,
                            &snap,
                            &mut indicators,
                            &microstructure,
                            &mut consolidators,
                            &mut primary_consolidators,
                            &schedules,
                            &mut primitives,
                            &mut primary_event_count,
                            &last_prices,
                            &object_store,
                            &mut logs,
                        );
                        if !acts.is_empty() {
                            execute_broker_action_queue_with_journal(
                                &session_id,
                                acts,
                                tick.price,
                                tick.ts_ns,
                                true,
                                adapter.as_mut(),
                                &risk,
                                &portfolio,
                                &exec_cfg,
                                &last_prices,
                                &bid_asks,
                                &mut algo_scheduler,
                                &mut indicators,
                                &mut consolidators,
                                &mut primary_consolidators,
                                &mut schedules,
                                &mut primitives,
                                &mut object_store,
                                persist_store.as_ref(),
                                &mut open_orders,
                                &mut recent_orders,
                                &mut logs,
                                alerts.as_ref(),
                                journal.as_deref(),
                            )
                            .await;
                        }
                    } else {
                        let (tick_base, _) = quantlab_core::parse_qualified_symbol(&tick.symbol);
                        for sleeve in &mut meta_sleeves {
                            if !sleeve.symbol.eq_ignore_ascii_case(&tick.symbol)
                                && !sleeve.symbol.eq_ignore_ascii_case(&tick_base)
                            {
                                continue;
                            }
                            sleeve
                                .primitives
                                .push_event(&MarketEvent::Tick(tick.clone()));
                            let raw_acts = evaluate_strategy_on_tick(
                                sleeve.runtime.as_mut(),
                                sleeve.resolution,
                                &tick,
                                &snap,
                                &mut sleeve.indicators,
                                &microstructure,
                                &mut sleeve.consolidators,
                                &mut sleeve.primary_consolidators,
                                &sleeve.schedules,
                                &mut sleeve.primitives,
                                &mut sleeve.primary_event_count,
                                &last_prices,
                                &object_store,
                                &mut logs,
                            );
                            let acts = scale_meta_actions(
                                raw_acts,
                                &sleeve.name,
                                sleeve.weight,
                                &portfolio,
                                &last_prices,
                            );
                            if !acts.is_empty() {
                                execute_broker_action_queue_with_journal(
                                    &session_id,
                                    acts,
                                    tick.price,
                                    tick.ts_ns,
                                    true,
                                    adapter.as_mut(),
                                    &risk,
                                    &portfolio,
                                    &exec_cfg,
                                    &last_prices,
                                    &bid_asks,
                                    &mut algo_scheduler,
                                    &mut sleeve.indicators,
                                    &mut sleeve.consolidators,
                                    &mut sleeve.primary_consolidators,
                                    &mut sleeve.schedules,
                                    &mut sleeve.primitives,
                                    &mut object_store,
                                    persist_store.as_ref(),
                                    &mut open_orders,
                                    &mut recent_orders,
                                    &mut logs,
                                    alerts.as_ref(),
                                    journal.as_deref(),
                                )
                                .await;
                            }
                        }
                    }
                    last_tick = Some(tick);
                    force_broadcast = true;
                    None
                }
                BrokerEvent::OrderBook(book) => {
                    microstructure.update_orderbook(&book);
                    last_book = Some(book);
                    None
                }
                BrokerEvent::OptionChain(chain) => {
                    portfolio.mark_to_market(&last_prices);
                    let c_snap = portfolio.snapshot(chain.ts_ns);
                    if meta_sleeves.is_empty() {
                        let acts = evaluate_strategy_on_option_chain(
                            runtime.as_mut(),
                            chain.as_ref(),
                            &c_snap,
                            &mut indicators,
                            &microstructure,
                            &primitives,
                            &last_prices,
                            &object_store,
                            &mut logs,
                        );
                        if !acts.is_empty() {
                            execute_broker_action_queue_with_journal(
                                &session_id,
                                acts,
                                chain.underlying_price.max(start_price),
                                chain.ts_ns,
                                true,
                                adapter.as_mut(),
                                &risk,
                                &portfolio,
                                &exec_cfg,
                                &last_prices,
                                &bid_asks,
                                &mut algo_scheduler,
                                &mut indicators,
                                &mut consolidators,
                                &mut primary_consolidators,
                                &mut schedules,
                                &mut primitives,
                                &mut object_store,
                                persist_store.as_ref(),
                                &mut open_orders,
                                &mut recent_orders,
                                &mut logs,
                                alerts.as_ref(),
                                journal.as_deref(),
                            )
                            .await;
                        }
                    } else {
                        for sleeve in &mut meta_sleeves {
                            let raw_acts = evaluate_strategy_on_option_chain(
                                sleeve.runtime.as_mut(),
                                chain.as_ref(),
                                &c_snap,
                                &mut sleeve.indicators,
                                &microstructure,
                                &sleeve.primitives,
                                &last_prices,
                                &object_store,
                                &mut logs,
                            );
                            let acts = scale_meta_actions(
                                raw_acts,
                                &sleeve.name,
                                sleeve.weight,
                                &portfolio,
                                &last_prices,
                            );
                            if !acts.is_empty() {
                                execute_broker_action_queue_with_journal(
                                    &session_id,
                                    acts,
                                    chain.underlying_price.max(start_price),
                                    chain.ts_ns,
                                    true,
                                    adapter.as_mut(),
                                    &risk,
                                    &portfolio,
                                    &exec_cfg,
                                    &last_prices,
                                    &bid_asks,
                                    &mut algo_scheduler,
                                    &mut sleeve.indicators,
                                    &mut sleeve.consolidators,
                                    &mut sleeve.primary_consolidators,
                                    &mut sleeve.schedules,
                                    &mut sleeve.primitives,
                                    &mut object_store,
                                    persist_store.as_ref(),
                                    &mut open_orders,
                                    &mut recent_orders,
                                    &mut logs,
                                    alerts.as_ref(),
                                    journal.as_deref(),
                                )
                                .await;
                            }
                        }
                    }
                    None
                }
                BrokerEvent::Account(acct) => {
                    if !acct.cash_balances.is_empty() {
                        portfolio.reset_cash_balances(acct.cash_balances);
                    } else if acct.cash.is_finite() {
                        portfolio.set_base_cash(acct.cash);
                    }
                    if !acct.positions.is_empty() {
                        portfolio.positions = acct.positions;
                    }
                    force_broadcast = true;
                    None
                }
                BrokerEvent::OrderUpdate(ord) => {
                    let prev_status = open_orders.get(&ord.id).map(|o| o.status).or_else(|| {
                        recent_orders
                            .iter()
                            .rev()
                            .find(|o| o.id == ord.id)
                            .map(|o| o.status)
                    });
                    let ord_cb = ord.clone();
                    algo_scheduler.on_child_order_update(&ord_cb, ord_cb.updated_ts_ns);
                    push_broker_order_ring(ord, &mut open_orders, &mut recent_orders);
                    force_broadcast = true;
                    force_checkpoint = true;
                    (prev_status != Some(ord_cb.status)
                        && matches!(
                            ord_cb.status,
                            OrderStatus::Filled
                                | OrderStatus::PartiallyFilled
                                | OrderStatus::Cancelled
                                | OrderStatus::RiskRejected
                        ))
                    .then_some(ord_cb)
                }
                BrokerEvent::Fill(mut fill) => {
                    if is_new_broker_fill(
                        &fill,
                        &mut seen_fill_ids,
                        &mut seen_fallback_keys,
                        &mut seen_all_fill_keys,
                    ) {
                        let arrival_px =
                            last_prices.get(&fill.symbol).copied().unwrap_or(fill.price);
                        risk.record_fill();
                        check_fill_slippage_guard(
                            &risk,
                            &fill,
                            arrival_px,
                            &session_id,
                            &mut logs,
                            alerts.as_ref(),
                        );
                        if is_local_sim {
                            adapter.sync_local_portfolio(&mut portfolio);
                        } else {
                            portfolio.apply_fill(&mut fill);
                        }
                        let fill_ts = if fill.ts_ns > 0 { fill.ts_ns } else { now_ns() };
                        record_audit_event(
                            journal.as_deref(),
                            &session_id,
                            fill_ts,
                            "order_filled",
                            serde_json::json!({
                                "fill_id": fill.fill_id,
                                "order_id": fill.order_id,
                                "symbol": fill.symbol,
                                "side": fill.side,
                                "quantity": fill.quantity,
                                "price": fill.price,
                                "fee": fill.fee,
                            }),
                        );
                        let ord_snap = synthesize_or_update_order_from_fill(
                            &fill,
                            &mut open_orders,
                            &mut recent_orders,
                        );
                        algo_scheduler.on_child_fill(
                            &fill.order_id,
                            ord_snap.parent_algo_id.as_deref(),
                            fill.quantity,
                            fill.price,
                            fill.fee,
                            fill.ts_ns,
                        );
                        algo_scheduler.on_child_order_update(&ord_snap, fill.ts_ns);
                        recent_fills.push(fill);
                        if recent_fills.len() > 200 {
                            recent_fills.remove(0);
                        }
                        force_broadcast = true;
                        force_checkpoint = true;
                        Some(ord_snap)
                    } else {
                        None
                    }
                }
                BrokerEvent::CommissionUpdate {
                    fill_id,
                    fee,
                    realized_pnl,
                } => {
                    if let Some(f) = recent_fills.iter_mut().find(|rf| rf.fill_id == fill_id) {
                        let delta = fee - f.fee;
                        f.fee = fee;
                        if realized_pnl != 0.0 {
                            f.realized_pnl = realized_pnl;
                        }
                        if delta.abs() > 1e-12 && !is_local_sim {
                            portfolio.total_fees += delta;
                            portfolio.set_base_cash(portfolio.cash - delta);
                        }
                        let oid = f.order_id.clone();
                        if let Some(o) = open_orders.get_mut(&oid) {
                            o.fee += delta;
                        }
                        if let Some(o) = recent_orders.iter_mut().rev().find(|ro| ro.id == oid) {
                            o.fee += delta;
                        }
                        force_broadcast = true;
                        force_checkpoint = true;
                    }
                    None
                }
                BrokerEvent::Warning(msg) => {
                    if msg.to_ascii_lowercase().contains("reconnect") {
                        ws_reconnect_count = ws_reconnect_count.saturating_add(1);
                    }
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "WARN".into(),
                        message: msg,
                    });
                    None
                }
                BrokerEvent::Disconnected(msg) => {
                    ws_reconnect_count = ws_reconnect_count.saturating_add(1);
                    let full_msg = format!("{} disconnected: {msg}", adapter.venue().label());
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "ERROR".into(),
                        message: full_msg.clone(),
                    });
                    if let Some(disp) = &alerts {
                        disp.emit(AlertEvent::new(
                            format!("disconnect:{session_id}"),
                            "broker_disconnect",
                            AlertSeverity::Critical,
                            "Broker Disconnected",
                            full_msg,
                            Some(session_id.clone()),
                        ));
                    }
                    force_broadcast = true;
                    None
                }
            };
            if let Some(cb_ord) = maybe_cb_ord {
                let cb_ts = if cb_ord.updated_ts_ns > 0 {
                    cb_ord.updated_ts_ns
                } else {
                    now_ns()
                };
                portfolio.mark_to_market(&last_prices);
                let cb_snap = portfolio.snapshot(cb_ts);
                let default_px = last_prices
                    .get(&cb_ord.symbol.to_uppercase())
                    .copied()
                    .unwrap_or(cb_ord.avg_fill_price.max(start_price));
                if meta_sleeves.is_empty() {
                    let follow_acts = dispatch_live_order_event(
                        runtime.as_mut(),
                        &cb_ord,
                        cb_ts,
                        &cb_snap,
                        &indicators,
                        &microstructure,
                        &last_prices,
                        &mut object_store,
                        persist_store.as_ref(),
                        &primitives.shared_history,
                        &mut logs,
                    );
                    runtime.flush_dynamic_indicators(&mut indicators);
                    execute_broker_action_queue_with_journal(
                        &session_id,
                        follow_acts,
                        default_px,
                        cb_ts,
                        1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                        adapter.as_mut(),
                        &risk,
                        &portfolio,
                        &exec_cfg,
                        &last_prices,
                        &bid_asks,
                        &mut algo_scheduler,
                        &mut indicators,
                        &mut consolidators,
                        &mut primary_consolidators,
                        &mut schedules,
                        &mut primitives,
                        &mut object_store,
                        persist_store.as_ref(),
                        &mut open_orders,
                        &mut recent_orders,
                        &mut logs,
                        alerts.as_ref(),
                        journal.as_deref(),
                    )
                    .await;
                    if is_local_sim {
                        adapter.sync_local_portfolio(&mut portfolio);
                    }
                } else {
                    let (cb_base, _) = quantlab_core::parse_qualified_symbol(&cb_ord.symbol);
                    let tag_matched = meta_sleeves
                        .iter()
                        .any(|s| cb_ord.tag.starts_with(&format!("meta:{}:", s.name)));
                    for sleeve in &mut meta_sleeves {
                        let hit = if tag_matched {
                            cb_ord.tag.starts_with(&format!("meta:{}:", sleeve.name))
                        } else {
                            sleeve.symbol.eq_ignore_ascii_case(&cb_ord.symbol)
                                || sleeve.symbol.eq_ignore_ascii_case(&cb_base)
                        };
                        if !hit {
                            continue;
                        }
                        let raw_follow = dispatch_live_order_event(
                            sleeve.runtime.as_mut(),
                            &cb_ord,
                            cb_ts,
                            &cb_snap,
                            &sleeve.indicators,
                            &microstructure,
                            &last_prices,
                            &mut object_store,
                            persist_store.as_ref(),
                            &sleeve.primitives.shared_history,
                            &mut logs,
                        );
                        sleeve
                            .runtime
                            .flush_dynamic_indicators(&mut sleeve.indicators);
                        let follow_acts = scale_meta_actions(
                            raw_follow,
                            &sleeve.name,
                            sleeve.weight,
                            &portfolio,
                            &last_prices,
                        );
                        execute_broker_action_queue_with_journal(
                            &session_id,
                            follow_acts,
                            default_px,
                            cb_ts,
                            1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                            adapter.as_mut(),
                            &risk,
                            &portfolio,
                            &exec_cfg,
                            &last_prices,
                            &bid_asks,
                            &mut algo_scheduler,
                            &mut sleeve.indicators,
                            &mut sleeve.consolidators,
                            &mut sleeve.primary_consolidators,
                            &mut sleeve.schedules,
                            &mut sleeve.primitives,
                            &mut object_store,
                            persist_store.as_ref(),
                            &mut open_orders,
                            &mut recent_orders,
                            &mut logs,
                            alerts.as_ref(),
                            journal.as_deref(),
                        )
                        .await;
                        if is_local_sim {
                            adapter.sync_local_portfolio(&mut portfolio);
                        }
                    }
                }
            }
        }

        if do_reconcile {
            match adapter.reconcile().await {
                Ok(rec) => {
                    for w in rec.warnings {
                        logs.push(LogEntry {
                            ts_ns: now_ns(),
                            level: "WARN".into(),
                            message: w,
                        });
                    }
                    // Authoritative remote cash & positions overwrite without double-applying fills.
                    if !rec.account.cash_balances.is_empty() {
                        portfolio.reset_cash_balances(rec.account.cash_balances.clone());
                    } else if rec.account.cash.is_finite() {
                        portfolio.set_base_cash(rec.account.cash);
                    }
                    portfolio.positions = rec.account.positions;
                    for o in rec.open_orders {
                        open_orders.insert(o.id.clone(), o);
                    }
                    portfolio.mark_to_market(&last_prices);
                    for fill in rec.recent_fills {
                        if fill.ts_ns < session_start_ts_ns {
                            continue;
                        }
                        if is_new_broker_fill(
                            &fill,
                            &mut seen_fill_ids,
                            &mut seen_fallback_keys,
                            &mut seen_all_fill_keys,
                        ) {
                            let arrival_px =
                                last_prices.get(&fill.symbol).copied().unwrap_or(fill.price);
                            risk.record_fill();
                            check_fill_slippage_guard(
                                &risk,
                                &fill,
                                arrival_px,
                                &session_id,
                                &mut logs,
                                alerts.as_ref(),
                            );
                            let cb_ts = if fill.ts_ns > 0 { fill.ts_ns } else { now_ns() };
                            record_audit_event(
                                journal.as_deref(),
                                &session_id,
                                cb_ts,
                                "order_filled",
                                serde_json::json!({
                                    "fill_id": fill.fill_id,
                                    "order_id": fill.order_id,
                                    "symbol": fill.symbol,
                                    "side": fill.side,
                                    "quantity": fill.quantity,
                                    "price": fill.price,
                                    "fee": fill.fee,
                                    "reconciled": true,
                                }),
                            );
                            let ord_snap = synthesize_or_update_order_from_fill(
                                &fill,
                                &mut open_orders,
                                &mut recent_orders,
                            );
                            algo_scheduler.on_child_fill(
                                &fill.order_id,
                                ord_snap.parent_algo_id.as_deref(),
                                fill.quantity,
                                fill.price,
                                fill.fee,
                                fill.ts_ns,
                            );
                            algo_scheduler.on_child_order_update(&ord_snap, fill.ts_ns);
                            let cb_snap = portfolio.snapshot(cb_ts);
                            recent_fills.push(fill);
                            if recent_fills.len() > 200 {
                                recent_fills.remove(0);
                            }
                            if meta_sleeves.is_empty() {
                                let follow_acts = dispatch_live_order_event(
                                    runtime.as_mut(),
                                    &ord_snap,
                                    cb_ts,
                                    &cb_snap,
                                    &indicators,
                                    &microstructure,
                                    &last_prices,
                                    &mut object_store,
                                    persist_store.as_ref(),
                                    &primitives.shared_history,
                                    &mut logs,
                                );
                                runtime.flush_dynamic_indicators(&mut indicators);
                                execute_broker_action_queue_with_journal(
                                    &session_id,
                                    follow_acts,
                                    arrival_px,
                                    cb_ts,
                                    1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                                    adapter.as_mut(),
                                    &risk,
                                    &portfolio,
                                    &exec_cfg,
                                    &last_prices,
                                    &bid_asks,
                                    &mut algo_scheduler,
                                    &mut indicators,
                                    &mut consolidators,
                                    &mut primary_consolidators,
                                    &mut schedules,
                                    &mut primitives,
                                    &mut object_store,
                                    persist_store.as_ref(),
                                    &mut open_orders,
                                    &mut recent_orders,
                                    &mut logs,
                                    alerts.as_ref(),
                                    journal.as_deref(),
                                )
                                .await;
                            } else {
                                let (cb_base, _) =
                                    quantlab_core::parse_qualified_symbol(&ord_snap.symbol);
                                let tag_matched = meta_sleeves.iter().any(|s| {
                                    ord_snap.tag.starts_with(&format!("meta:{}:", s.name))
                                });
                                for sleeve in &mut meta_sleeves {
                                    let hit = if tag_matched {
                                        ord_snap.tag.starts_with(&format!("meta:{}:", sleeve.name))
                                    } else {
                                        sleeve.symbol.eq_ignore_ascii_case(&ord_snap.symbol)
                                            || sleeve.symbol.eq_ignore_ascii_case(&cb_base)
                                    };
                                    if !hit {
                                        continue;
                                    }
                                    let raw_follow = dispatch_live_order_event(
                                        sleeve.runtime.as_mut(),
                                        &ord_snap,
                                        cb_ts,
                                        &cb_snap,
                                        &sleeve.indicators,
                                        &microstructure,
                                        &last_prices,
                                        &mut object_store,
                                        persist_store.as_ref(),
                                        &sleeve.primitives.shared_history,
                                        &mut logs,
                                    );
                                    sleeve
                                        .runtime
                                        .flush_dynamic_indicators(&mut sleeve.indicators);
                                    let follow_acts = scale_meta_actions(
                                        raw_follow,
                                        &sleeve.name,
                                        sleeve.weight,
                                        &portfolio,
                                        &last_prices,
                                    );
                                    execute_broker_action_queue_with_journal(
                                        &session_id,
                                        follow_acts,
                                        arrival_px,
                                        cb_ts,
                                        1 <= MAX_LIVE_EVENT_CHAIN_DEPTH,
                                        adapter.as_mut(),
                                        &risk,
                                        &portfolio,
                                        &exec_cfg,
                                        &last_prices,
                                        &bid_asks,
                                        &mut algo_scheduler,
                                        &mut sleeve.indicators,
                                        &mut sleeve.consolidators,
                                        &mut sleeve.primary_consolidators,
                                        &mut sleeve.schedules,
                                        &mut sleeve.primitives,
                                        &mut object_store,
                                        persist_store.as_ref(),
                                        &mut open_orders,
                                        &mut recent_orders,
                                        &mut logs,
                                        alerts.as_ref(),
                                        journal.as_deref(),
                                    )
                                    .await;
                                }
                            }
                            force_broadcast = true;
                        }
                    }
                    force_checkpoint = true;
                }
                Err(err) => {
                    logs.push(LogEntry {
                        ts_ns: now_ns(),
                        level: "WARN".into(),
                        message: format!(
                            "Broker reconcile failed ({}): {err}",
                            adapter.venue().label()
                        ),
                    });
                }
            }
        }

        trim_logs(&mut logs);

        if force_checkpoint || last_checkpoint.elapsed() >= Duration::from_secs(2) {
            if let Some(ref j) = journal {
                last_checkpoint = Instant::now();
                checkpoint_session_with_dedup(
                    j.as_ref(),
                    &session_id,
                    &journal_config_json,
                    &started_at,
                    LiveSessionStatus::Running,
                    &portfolio,
                    &risk,
                    &open_orders,
                    &adapter.export_deferred_brackets(),
                    &algo_scheduler,
                    session_start_ts_ns,
                    &seen_fill_ids,
                    &seen_fallback_keys,
                    now_ns(),
                );
            }
        }

        if stop_now || *stop_rx.borrow() {
            if let Some(ref j) = journal {
                checkpoint_session_with_dedup(
                    j.as_ref(),
                    &session_id,
                    &journal_config_json,
                    &started_at,
                    LiveSessionStatus::Stopped,
                    &portfolio,
                    &risk,
                    &open_orders,
                    &adapter.export_deferred_brackets(),
                    &algo_scheduler,
                    session_start_ts_ns,
                    &seen_fill_ids,
                    &seen_fallback_keys,
                    now_ns(),
                );
            }
            let _ = adapter.disconnect().await;
            let _ = stop_tx.send(true);
            for sleeve in &mut meta_sleeves {
                let _ = sleeve.runtime.shutdown();
            }
            let mut w = shared_snap.write();
            w.running = false;
            w.broker_connected = false;
            w.open_orders = open_orders.values().cloned().collect();
            w.recent_orders = recent_orders.clone();
            w.recent_fills = recent_fills.clone();
            w.algo_orders = algo_scheduler.snapshot();
            let mut snap_end = portfolio.snapshot(now_ns());
            let (v95, v99, cv99, pb) =
                risk.estimate_portfolio_tail_risk(&snap_end, &portfolio.symbols);
            snap_end.var_95_pct = v95;
            snap_end.var_99_pct = v99;
            snap_end.cvar_99_pct = cv99;
            snap_end.portfolio_beta = pb;
            w.drawdown_pct = risk.current_drawdown_pct(snap_end.equity);
            w.ws_reconnect_count = ws_reconnect_count;
            w.portfolio = snap_end;
            w.logs = logs.clone();
            let _ = ws_tx.send(PaperWsEvent::Snapshot {
                snapshot: w.clone(),
            });
            break;
        }

        if force_broadcast || last_broadcast.elapsed() >= Duration::from_millis(200) {
            last_broadcast = Instant::now();
            let mut snap_now = portfolio.snapshot(now_ns());
            let (v95, v99, cv99, pb) =
                risk.estimate_portfolio_tail_risk(&snap_now, &portfolio.symbols);
            snap_now.var_95_pct = v95;
            snap_now.var_99_pct = v99;
            snap_now.cvar_99_pct = cv99;
            snap_now.portfolio_beta = pb;
            let dd_pct = risk.current_drawdown_pct(snap_now.equity);
            let mut w = shared_snap.write();
            w.portfolio = snap_now;
            w.last_tick = last_tick.clone();
            w.orderbook = last_book.clone();
            w.microstructure = microstructure.get(&symbol).cloned();
            w.open_orders = open_orders.values().cloned().collect();
            w.recent_orders = recent_orders.clone();
            w.recent_fills = recent_fills.clone();
            w.algo_orders = algo_scheduler.snapshot();
            w.logs = logs.clone();
            w.risk_config = risk.config.clone();
            w.kill_switch_active = risk.config.kill_switch_active;
            w.broker_connected = adapter.is_connected();
            w.latency = tracker.report();
            w.drawdown_pct = dd_pct;
            w.ws_reconnect_count = ws_reconnect_count;
            w.ticks_processed = ticks_processed;
            let _ = ws_tx.send(PaperWsEvent::Snapshot {
                snapshot: w.clone(),
            });
        }
    }
}
