use anyhow::{anyhow, Result};
use quantlab_core::{
    now_ns, BarConsolidator, ConsolidatorRegistry, IndicatorRegistry, OrderBookLevel,
    OrderBookSnapshot, Resolution, Tick,
};
use quantlab_runtime::StrategyRuntime;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

use crate::adapters::{
    stream_alpaca_public_ws, stream_binance_book_ticker, stream_binance_hft_l2,
    stream_bybit_public_ws, stream_deribit_public_ws, stream_okx_public_ws, LiveMarketPacket,
    MarketFeedSource,
};
use crate::brokers::BrokerCredentials;
use crate::ibkr::{ExecutionVenue, IbkrConfig};
use crate::portfolio::PortfolioAccountant;
use crate::primitives::SessionPrimitives;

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
        ExecutionVenue::DeribitTestnet | ExecutionVenue::DeribitLive => {
            if !explicit_in_request && requested == MarketFeedSource::SimulatedTick {
                MarketFeedSource::DeribitWs
            } else {
                requested
            }
        }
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
            MarketFeedSource::DeribitWs => {
                let is_testnet = !venue.is_live();
                if let Err(err) = stream_deribit_public_ws(
                    symbol.clone(),
                    is_testnet,
                    true,
                    pkt_tx.clone(),
                    feed_stop.clone(),
                )
                .await
                {
                    if !venue.is_live() {
                        tracing::warn!("Deribit WS failed ({err}), falling back to simulated feed");
                        run_sim_tick_feed(symbol, start_price, tick_interval_ms, pkt_tx, feed_stop)
                            .await;
                    } else {
                        tracing::error!("Deribit WS failed on live venue: {err}");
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

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_session_feeds(
    venue: ExecutionVenue,
    symbol: &str,
    extra_symbols: &[String],
    primary_alias: Option<String>,
    extra_feed_specs: Vec<ExtraVenueFeedSpec>,
    feed_source: MarketFeedSource,
    start_price: f64,
    tick_interval_ms: u64,
    alpaca_creds: Option<BrokerCredentials>,
    ibkr_opt_cfg: Option<IbkrConfig>,
    capture_option_chain: bool,
    option_chain_provider: Option<String>,
    option_chain_interval_secs: u64,
    option_chain_endpoint_override: Option<String>,
    allow_loopback_overrides: bool,
    pkt_tx: mpsc::Sender<LiveMarketPacket>,
    stop_rx: &watch::Receiver<bool>,
) {
    let primary_tag = if !extra_feed_specs.is_empty() {
        primary_alias
    } else {
        None
    };
    let (base_primary, _) = quantlab_core::parse_qualified_symbol(symbol);
    spawn_public_market_feed_tagged(
        feed_source,
        venue,
        base_primary.clone(),
        primary_tag,
        start_price,
        tick_interval_ms,
        alpaca_creds.clone(),
        pkt_tx.clone(),
        stop_rx.clone(),
    );
    if !venue.is_ibkr() {
        for (i, esym) in extra_symbols.iter().enumerate() {
            let (base_es, _) = quantlab_core::parse_qualified_symbol(esym);
            if base_es.eq_ignore_ascii_case(&base_primary) {
                continue;
            }
            spawn_public_market_feed_tagged(
                feed_source,
                venue,
                base_es,
                None,
                start_price + ((i + 1) as f64) * 50.0,
                tick_interval_ms,
                alpaca_creds.clone(),
                pkt_tx.clone(),
                stop_rx.clone(),
            );
        }
    }
    for extra in extra_feed_specs {
        let (base_ext, _) = quantlab_core::parse_qualified_symbol(&extra.symbol);
        spawn_public_market_feed_tagged(
            extra.feed_source,
            extra.venue,
            base_ext,
            Some(extra.alias),
            extra.start_price.max(0.01),
            tick_interval_ms,
            extra.alpaca_creds,
            pkt_tx.clone(),
            stop_rx.clone(),
        );
    }
    if capture_option_chain {
        if let Some(ib_cfg) = ibkr_opt_cfg.filter(|_| venue.is_ibkr()) {
            let p_tx = pkt_tx.clone();
            let mut p_stop = stop_rx.clone();
            let p_sym = base_primary.clone();
            let p_int = Duration::from_secs(option_chain_interval_secs.clamp(1, 300));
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
                            tracing::warn!("Live IBKR option-chain poll failed for {p_sym}: {err}");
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
            let opt_prov = option_chain_provider
                .filter(|s| !s.trim().is_empty())
                .or_else(|| match feed_source {
                    MarketFeedSource::BybitWs => Some("bybit_options".into()),
                    MarketFeedSource::OkxWs => Some("okx_options".into()),
                    MarketFeedSource::AlpacaWs => Some("alpaca_options".into()),
                    MarketFeedSource::DeribitWs
                    | MarketFeedSource::BinanceWs
                    | MarketFeedSource::BinanceHftL2 => Some("deribit_options".into()),
                    _ => None,
                });
            if let Some(prov) = opt_prov {
                let p_tx = pkt_tx;
                let mut p_stop = stop_rx.clone();
                let p_sym = base_primary;
                let p_creds = alpaca_creds.map(|c| (c.api_key, c.api_secret));
                let p_ep = option_chain_endpoint_override;
                let p_int = Duration::from_secs(option_chain_interval_secs.clamp(1, 300));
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
                            allow_loopback_overrides,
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
    pub base_weight: f64,
    pub initial_capital: f64,
    pub virtual_positions: HashMap<String, (f64, f64)>,
    pub realized_pnl: f64,
    pub hwm_equity: f64,
    pub last_eval_equity: f64,
    pub return_series: Vec<f64>,
    pub quarantined: bool,
    pub resolution: Resolution,
    pub runtime: Box<dyn StrategyRuntime>,
    pub indicators: IndicatorRegistry,
    pub consolidators: ConsolidatorRegistry,
    pub primary_consolidators: HashMap<String, BarConsolidator>,
    pub schedules: Vec<(usize, String)>,
    pub primitives: SessionPrimitives,
    pub primary_event_count: usize,
}

impl MetaSleeveRuntime {
    pub fn record_fill(
        &mut self,
        fill: &quantlab_core::Fill,
        symbols: &quantlab_core::SymbolPropertiesRegistry,
    ) {
        let sym = fill.symbol.to_uppercase();
        let props = symbols.resolve(&sym);
        let mult = (props.contract_multiplier * props.fx_rate_to_base).max(1e-9);
        let signed_q = match fill.side {
            quantlab_core::OrderSide::Buy => fill.quantity,
            quantlab_core::OrderSide::Sell => -fill.quantity,
        };
        let (old_q, old_avg) = self
            .virtual_positions
            .get(&sym)
            .copied()
            .unwrap_or((0.0, 0.0));
        let new_q = old_q + signed_q;
        self.realized_pnl -= fill.fee * props.fx_rate_to_base;
        if old_q.abs() <= 1e-12 {
            self.virtual_positions.insert(sym, (new_q, fill.price));
        } else if old_q.signum() == signed_q.signum() {
            let avg = (old_q.abs() * old_avg + fill.quantity * fill.price) / new_q.abs().max(1e-12);
            self.virtual_positions.insert(sym, (new_q, avg));
        } else {
            let closed = old_q.abs().min(fill.quantity);
            let dir = if old_q > 0.0 { 1.0 } else { -1.0 };
            self.realized_pnl += closed * (fill.price - old_avg) * dir * mult;
            if new_q.abs() <= 1e-12 {
                self.virtual_positions.remove(&sym);
            } else if new_q.signum() == old_q.signum() {
                self.virtual_positions.insert(sym, (new_q, old_avg));
            } else {
                self.virtual_positions.insert(sym, (new_q, fill.price));
            }
        }
    }

    pub fn mark_virtual_equity(
        &self,
        last_prices: &HashMap<String, f64>,
        symbols: &quantlab_core::SymbolPropertiesRegistry,
    ) -> f64 {
        let mut unreal = 0.0;
        for (sym, &(qty, avg_px)) in &self.virtual_positions {
            if qty.abs() <= 1e-12 {
                continue;
            }
            if let Some(&px) = last_prices.get(sym) {
                let props = symbols.resolve(sym);
                let mult = (props.contract_multiplier * props.fx_rate_to_base).max(1e-9);
                unreal += qty * (px - avg_px) * mult;
            }
        }
        (self.initial_capital + self.realized_pnl + unreal).max(1e-6)
    }
}

pub(super) fn scale_meta_actions(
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
