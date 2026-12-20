use anyhow::{anyhow, Result};
use dashmap::DashMap;
use parking_lot::RwLock;
use quantlab_core::{
    now_ns, ConsolidatorRegistry, ExecutionConfig, Fill, IndicatorRegistry, LatencyReport,
    LatencyTracker, LogEntry, MarketEvent, Order, OrderBookLevel, OrderBookSnapshot, OrderRequest,
    OrderSide, OrderType, PortfolioSnapshot, RiskConfig, StrategyActionKind, StrategyLanguage,
    Tick, TimeInForce,
};
use quantlab_runtime::{
    build_runtime, RuntimeContextView, StrategyInitContext, StrategyProject,
};
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::adapters::{stream_binance_book_ticker, MarketFeedSource};
use crate::matching::MatchingEngine;
use crate::portfolio::PortfolioAccountant;
use crate::risk::RiskGate;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaperDeployRequest {
    pub project_id: String,
    pub symbol: String,
    #[serde(default)]
    pub feed_source: MarketFeedSource,
    #[serde(default = "default_tick_ms")]
    pub tick_interval_ms: u64,
    #[serde(default = "default_start_px")]
    pub start_price: f64,
    #[serde(default)]
    pub parameters: HashMap<String, Value>,
    #[serde(default)]
    pub execution: ExecutionConfig,
    #[serde(default)]
    pub risk: RiskConfig,
}

fn default_tick_ms() -> u64 {
    100
}
fn default_start_px() -> f64 {
    68_500.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManualOrderRequest {
    pub symbol: String,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity: f64,
    #[serde(default)]
    pub limit_price: Option<f64>,
    #[serde(default)]
    pub stop_price: Option<f64>,
    #[serde(default)]
    pub trailing_pct: Option<f64>,
    #[serde(default)]
    pub take_profit: Option<f64>,
    #[serde(default)]
    pub stop_loss: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaperSessionSnapshot {
    pub id: String,
    pub project_id: String,
    pub project_name: String,
    pub language: StrategyLanguage,
    pub symbol: String,
    pub feed_source: MarketFeedSource,
    pub tick_interval_ms: u64,
    pub running: bool,
    pub kill_switch_active: bool,
    pub risk_config: RiskConfig,
    pub portfolio: PortfolioSnapshot,
    pub last_tick: Option<Tick>,
    pub orderbook: Option<OrderBookSnapshot>,
    pub open_orders: Vec<Order>,
    pub recent_orders: Vec<Order>,
    pub recent_fills: Vec<Fill>,
    pub logs: Vec<LogEntry>,
    pub latency: LatencyReport,
    pub ticks_processed: u64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PaperWsEvent {
    Snapshot { snapshot: PaperSessionSnapshot },
    Log { session_id: String, entry: LogEntry },
}

enum SessionCommand {
    ManualOrder(ManualOrderRequest),
    CancelOrder(String),
    CancelAll,
    SetKillSwitch(bool),
    UpdateRisk(RiskConfig),
    Stop,
}

struct LiveSessionHandle {
    snapshot: Arc<RwLock<PaperSessionSnapshot>>,
    cmd_tx: mpsc::Sender<SessionCommand>,
    stop_tx: watch::Sender<bool>,
    ws_tx: broadcast::Sender<PaperWsEvent>,
}

pub struct PaperEngineManager {
    sessions: DashMap<String, LiveSessionHandle>,
}

impl Default for PaperEngineManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PaperEngineManager {
    pub fn new() -> Self {
        Self {
            sessions: DashMap::new(),
        }
    }

    pub fn list(&self) -> Vec<PaperSessionSnapshot> {
        let mut out: Vec<PaperSessionSnapshot> = self
            .sessions
            .iter()
            .map(|e| e.value().snapshot.read().clone())
            .collect();
        out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        out
    }

    pub fn get(&self, id: &str) -> Result<PaperSessionSnapshot> {
        self.sessions
            .get(id)
            .map(|e| e.value().snapshot.read().clone())
            .ok_or_else(|| anyhow!("Paper session not found: {id}"))
    }

    pub fn subscribe(&self, id: &str) -> Result<broadcast::Receiver<PaperWsEvent>> {
        self.sessions
            .get(id)
            .map(|e| e.value().ws_tx.subscribe())
            .ok_or_else(|| anyhow!("Paper session not found: {id}"))
    }

    pub async fn deploy(
        &self,
        project: StrategyProject,
        project_dir: PathBuf,
        runtime_dir: PathBuf,
        req: PaperDeployRequest,
        initial_object_store: HashMap<String, String>,
    ) -> Result<PaperSessionSnapshot> {
        let id = Uuid::new_v4().to_string();
        let symbol = req.symbol.trim().to_uppercase();
        let mut merged_params: HashMap<String, Value> = project
            .manifest
            .parameters
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, v) in &req.parameters {
            merged_params.insert(k.clone(), v.clone());
        }
        merged_params.insert("symbol".into(), Value::String(symbol.clone()));

        let mut runtime =
            build_runtime(&project, &project_dir, &runtime_dir, merged_params.clone())?;
        let mut indicators = IndicatorRegistry::new();
        let mut consolidators = ConsolidatorRegistry::new();
        let mut schedules: Vec<(usize, String)> = Vec::new();
        let mut object_store = initial_object_store;
        let init_actions = {
            let mut init_ctx = StrategyInitContext {
                parameters: &merged_params,
                indicators: &mut indicators,
                consolidators: &mut consolidators,
                schedules: &mut schedules,
                object_store: &object_store,
            };
            runtime.initialize(&mut init_ctx)?
        };

        let mut logs = Vec::new();
        for a in init_actions {
            if let StrategyActionKind::Log { level, message } = a.kind {
                logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level,
                    message,
                });
            }
        }
        logs.push(LogEntry {
            ts_ns: now_ns(),
            level: "INFO".into(),
            message: format!(
                "Deployed '{}' ({}) on {} [feed={:?}, cadence={}ms]",
                project.manifest.name,
                project.manifest.language.as_str(),
                symbol,
                req.feed_source,
                req.tick_interval_ms
            ),
        });

        let exec_cfg = req.execution.normalized();
        let portfolio = PortfolioAccountant::new(exec_cfg.initial_cash);
        let init_snap = PaperSessionSnapshot {
            id: id.clone(),
            project_id: project.id.clone(),
            project_name: project.manifest.name.clone(),
            language: project.manifest.language,
            symbol: symbol.clone(),
            feed_source: req.feed_source,
            tick_interval_ms: req.tick_interval_ms.clamp(10, 5_000),
            running: true,
            kill_switch_active: req.risk.kill_switch_active,
            risk_config: req.risk.clone(),
            portfolio: portfolio.snapshot(now_ns()),
            last_tick: None,
            orderbook: None,
            open_orders: Vec::new(),
            recent_orders: Vec::new(),
            recent_fills: Vec::new(),
            logs: logs.clone(),
            latency: LatencyReport::default(),
            ticks_processed: 0,
            created_at: chrono::Utc::now().to_rfc3339(),
        };

        let shared_snap = Arc::new(RwLock::new(init_snap.clone()));
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<SessionCommand>(64);
        let (stop_tx, stop_rx) = watch::channel(false);
        let (ws_tx, _) = broadcast::channel::<PaperWsEvent>(128);

        self.sessions.insert(
            id.clone(),
            LiveSessionHandle {
                snapshot: shared_snap.clone(),
                cmd_tx,
                stop_tx: stop_tx.clone(),
                ws_tx: ws_tx.clone(),
            },
        );

        let tick_interval_ms = req.tick_interval_ms.clamp(10, 5_000);
        let feed_source = req.feed_source;
        let start_price = req.start_price.max(0.01);
        let risk_cfg = req.risk.clone();
        let session_id = id.clone();

        tokio::spawn(async move {
            let (tick_tx, mut tick_rx) = mpsc::channel::<Tick>(512);
            let feed_stop = stop_rx.clone();
            let feed_sym = symbol.clone();

            tokio::spawn(async move {
                match feed_source {
                    MarketFeedSource::BinanceWs => {
                        if let Err(err) = stream_binance_book_ticker(
                            feed_sym.clone(),
                            tick_tx.clone(),
                            feed_stop.clone(),
                        )
                        .await
                        {
                            tracing::warn!(
                                "Binance WS failed ({err}), falling back to simulated feed"
                            );
                            run_sim_tick_feed(
                                feed_sym,
                                start_price,
                                tick_interval_ms,
                                tick_tx,
                                feed_stop,
                            )
                            .await;
                        }
                    }
                    MarketFeedSource::SimulatedTick => {
                        run_sim_tick_feed(
                            feed_sym,
                            start_price,
                            tick_interval_ms,
                            tick_tx,
                            feed_stop,
                        )
                        .await;
                    }
                }
            });

            let mut portfolio = portfolio;
            let mut risk = RiskGate::new(risk_cfg, exec_cfg.initial_cash);
            let mut matcher = MatchingEngine::new(exec_cfg);
            let mut last_prices: HashMap<String, f64> = HashMap::new();
            let mut tracker = LatencyTracker::new(20_000);
            let mut ticks_processed = 0u64;
            let mut last_broadcast = Instant::now();

            let mut bar_window_start_sec: i64 = 0;
            let mut cur_bar: Option<quantlab_core::Bar> = None;

            loop {
                tokio::select! {
                    Some(cmd) = cmd_rx.recv() => {
                        match cmd {
                            SessionCommand::Stop => {
                                let _ = stop_tx.send(true);
                                break;
                            }
                            SessionCommand::SetKillSwitch(active) => {
                                risk.config.kill_switch_active = active;
                                let ts = now_ns();
                                if active {
                                    matcher.cancel_all(None, ts);
                                    let open_pos: Vec<(String, f64)> = portfolio.positions.iter().map(|(k, p)| (k.clone(), p.quantity)).collect();
                                    for (psym, qty) in open_pos {
                                        if qty.abs() <= 1e-12 { continue; }
                                        let px = last_prices.get(&psym).copied().unwrap_or(start_price);
                                        let orig = risk.config.kill_switch_active;
                                        risk.config.kill_switch_active = false;
                                        let mut flatten = OrderRequest::simple(
                                            psym,
                                            if qty > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                            OrderType::Market,
                                            qty.abs(),
                                        );
                                        flatten.time_in_force = TimeInForce::Ioc;
                                        flatten.tag = "kill-switch-flatten".into();
                                        matcher.submit_order(flatten, ts, px, None, &risk, &mut portfolio);
                                        risk.config.kill_switch_active = orig;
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
                            SessionCommand::UpdateRisk(new_risk) => {
                                risk.config = new_risk;
                                logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "INFO".into(),
                                    message: "Updated live pre-trade risk limits.".into(),
                                });
                            }
                            SessionCommand::CancelOrder(oid) => {
                                if matcher.cancel_order(&oid, now_ns()).is_some() {
                                    logs.push(LogEntry {
                                        ts_ns: now_ns(),
                                        level: "INFO".into(),
                                        message: format!("Cancelled order {oid}."),
                                    });
                                }
                            }
                            SessionCommand::CancelAll => {
                                let c = matcher.cancel_all(None, now_ns());
                                logs.push(LogEntry {
                                    ts_ns: now_ns(),
                                    level: "INFO".into(),
                                    message: format!("Cancelled {} open order(s).", c.len()),
                                });
                            }
                            SessionCommand::ManualOrder(mreq) => {
                                let ts = now_ns();
                                let ms = mreq.symbol.to_uppercase();
                                let ref_px = last_prices.get(&ms).copied().unwrap_or(start_price);
                                let mut req = OrderRequest::simple(ms, mreq.side, mreq.order_type, mreq.quantity);
                                req.limit_price = mreq.limit_price;
                                req.stop_price = mreq.stop_price;
                                req.trailing_pct = mreq.trailing_pct;
                                req.take_profit = mreq.take_profit;
                                req.stop_loss = mreq.stop_loss;
                                req.tag = "manual".into();
                                let (ord, _) = matcher.submit_order(req, ts, ref_px, None, &risk, &mut portfolio);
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
                            }
                        }
                    }
                    Some(tick) = tick_rx.recv() => {
                        let t0 = Instant::now();
                        ticks_processed += 1;
                        let ts_ns = tick.ts_ns;
                        last_prices.insert(tick.symbol.clone(), tick.price);
                        indicators.update_price(&tick.symbol, tick.price, tick.size);

                        let tick_evt = MarketEvent::Tick(tick.clone());
                        matcher.match_resting_orders(&tick_evt, &mut portfolio);
                        portfolio.mark_to_market(&last_prices);
                        let snap = portfolio.snapshot(ts_ns);
                        risk.update_equity(snap.equity);

                        let mut all_actions = {
                            let view = RuntimeContextView {
                                ts_ns,
                                is_warming_up: false,
                                portfolio: &snap,
                                indicators: &indicators,
                                last_prices: &last_prices,
                                object_store: &object_store,
                            };
                            match runtime.on_tick(&tick, &view) {
                                Ok(acts) => acts,
                                Err(e) => {
                                    logs.push(LogEntry { ts_ns, level: "ERROR".into(), message: e.to_string() });
                                    Vec::new()
                                }
                            }
                        };

                        let sec = ts_ns / 1_000_000_000;
                        if bar_window_start_sec == 0 {
                            bar_window_start_sec = sec;
                            cur_bar = Some(quantlab_core::Bar {
                                symbol: tick.symbol.clone(),
                                ts_ns,
                                open: tick.price,
                                high: tick.price,
                                low: tick.price,
                                close: tick.price,
                                volume: tick.size,
                            });
                        } else if sec > bar_window_start_sec {
                            if let Some(finished_bar) = cur_bar.take() {
                                let view = RuntimeContextView {
                                    ts_ns,
                                    is_warming_up: false,
                                    portfolio: &snap,
                                    indicators: &indicators,
                                    last_prices: &last_prices,
                                    object_store: &object_store,
                                };
                                match runtime.on_bar(&finished_bar, &view) {
                                    Ok(acts) => all_actions.extend(acts),
                                    Err(e) => logs.push(LogEntry { ts_ns, level: "ERROR".into(), message: e.to_string() }),
                                }
                            }
                            bar_window_start_sec = sec;
                            cur_bar = Some(quantlab_core::Bar {
                                symbol: tick.symbol.clone(),
                                ts_ns,
                                open: tick.price,
                                high: tick.price,
                                low: tick.price,
                                close: tick.price,
                                volume: tick.size,
                            });
                        } else if let Some(b) = cur_bar.as_mut() {
                            b.high = b.high.max(tick.price);
                            b.low = b.low.min(tick.price);
                            b.close = tick.price;
                            b.volume += tick.size;
                        }

                        for act in all_actions {
                            match act.kind {
                                StrategyActionKind::SubmitOrder { request } => {
                                    let ref_px = last_prices.get(&request.symbol.to_uppercase()).copied().unwrap_or(tick.price);
                                    let (ord, _) = matcher.submit_order(request, ts_ns, ref_px, Some((tick.bid, tick.ask)), &risk, &mut portfolio);
                                    if let Some(reason) = &ord.reject_reason {
                                        logs.push(LogEntry { ts_ns, level: "WARN".into(), message: format!("Risk rejected {}: {}", ord.symbol, reason) });
                                    }
                                }
                                StrategyActionKind::SetHoldings { symbol: s, target_weight, tag } => {
                                    if let Some(oreq) = MatchingEngine::build_target_weight_order(&s, target_weight, tag, &portfolio, &last_prices) {
                                        let ref_px = last_prices.get(&oreq.symbol).copied().unwrap_or(tick.price);
                                        matcher.submit_order(oreq, ts_ns, ref_px, Some((tick.bid, tick.ask)), &risk, &mut portfolio);
                                    }
                                }
                                StrategyActionKind::RebalancePortfolio { targets, tag } => {
                                    for oreq in MatchingEngine::build_portfolio_rebalance_orders(&targets, &tag, &portfolio, &last_prices) {
                                        let ref_px = last_prices.get(&oreq.symbol).copied().unwrap_or(tick.price);
                                        matcher.submit_order(oreq, ts_ns, ref_px, Some((tick.bid, tick.ask)), &risk, &mut portfolio);
                                    }
                                }
                                StrategyActionKind::Liquidate { symbol: s, tag } => {
                                    let targets: Vec<(String, f64)> = match s {
                                        Some(sym_u) => portfolio.positions.get(&sym_u.to_uppercase()).map(|p| vec![(sym_u.to_uppercase(), p.quantity)]).unwrap_or_default(),
                                        None => portfolio.positions.iter().map(|(k, p)| (k.clone(), p.quantity)).collect(),
                                    };
                                    for (tsym, q) in targets {
                                        if q.abs() <= 1e-12 { continue; }
                                        let mut oreq = OrderRequest::simple(
                                            tsym.clone(),
                                            if q > 0.0 { OrderSide::Sell } else { OrderSide::Buy },
                                            OrderType::Market,
                                            q.abs(),
                                        );
                                        oreq.tag = tag.clone();
                                        let ref_px = last_prices.get(&tsym).copied().unwrap_or(tick.price);
                                        matcher.submit_order(oreq, ts_ns, ref_px, Some((tick.bid, tick.ask)), &risk, &mut portfolio);
                                    }
                                }
                                StrategyActionKind::CancelOrder { order_id } => {
                                    matcher.cancel_order(&order_id, ts_ns);
                                }
                                StrategyActionKind::CancelAll { symbol: s } => {
                                    matcher.cancel_all(s.as_deref(), ts_ns);
                                }
                                StrategyActionKind::Log { level, message } => {
                                    logs.push(LogEntry { ts_ns, level, message });
                                }
                                StrategyActionKind::StoreSet { key, value } => {
                                    object_store.insert(key, value);
                                }
                                _ => {}
                            }
                        }

                        portfolio.mark_to_market(&last_prices);
                        tracker.record_ns(t0.elapsed().as_nanos() as u64);

                        if logs.len() > 250 {
                            let drain_n = logs.len() - 250;
                            logs.drain(0..drain_n);
                        }

                        let ob = synthesize_l2_book(&tick);
                        let snapshot_now = {
                            let mut g = shared_snap.write();
                            g.running = true;
                            g.kill_switch_active = risk.config.kill_switch_active;
                            g.risk_config = risk.config.clone();
                            g.portfolio = portfolio.snapshot(ts_ns);
                            g.last_tick = Some(tick);
                            g.orderbook = Some(ob);
                            g.open_orders = matcher.open_orders.clone();
                            g.recent_orders = matcher.all_orders.iter().rev().take(50).cloned().collect();
                            g.recent_fills = matcher.fills.iter().rev().take(50).cloned().collect();
                            g.logs = logs.clone();
                            g.latency = tracker.report();
                            g.ticks_processed = ticks_processed;
                            g.clone()
                        };

                        if last_broadcast.elapsed() >= Duration::from_millis(100) {
                            let _ = ws_tx.send(PaperWsEvent::Snapshot { snapshot: snapshot_now });
                            last_broadcast = Instant::now();
                        }
                    }
                    else => break,
                }
            }

            let _ = runtime.shutdown();
            {
                let mut g = shared_snap.write();
                g.running = false;
                g.logs.push(LogEntry {
                    ts_ns: now_ns(),
                    level: "INFO".into(),
                    message: format!("Paper session {} stopped.", session_id),
                });
                let _ = ws_tx.send(PaperWsEvent::Snapshot { snapshot: g.clone() });
            }
        });

        Ok(init_snap)
    }

    pub async fn submit_manual_order(&self, id: &str, req: ManualOrderRequest) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Paper session not found: {id}"))?;
        tx.send(SessionCommand::ManualOrder(req))
            .await
            .map_err(|_| anyhow!("Paper session is no longer active"))
    }

    pub async fn cancel_order(&self, id: &str, order_id: String) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Paper session not found: {id}"))?;
        tx.send(SessionCommand::CancelOrder(order_id))
            .await
            .map_err(|_| anyhow!("Paper session is no longer active"))
    }

    pub async fn set_kill_switch(&self, id: &str, active: bool) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Paper session not found: {id}"))?;
        tx.send(SessionCommand::SetKillSwitch(active))
            .await
            .map_err(|_| anyhow!("Paper session is no longer active"))
    }

    pub async fn update_risk(&self, id: &str, cfg: RiskConfig) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Paper session not found: {id}"))?;
        tx.send(SessionCommand::UpdateRisk(cfg))
            .await
            .map_err(|_| anyhow!("Paper session is no longer active"))
    }

    pub async fn cancel_all(&self, id: &str) -> Result<()> {
        let tx = self
            .sessions
            .get(id)
            .map(|e| e.value().cmd_tx.clone())
            .ok_or_else(|| anyhow!("Paper session not found: {id}"))?;
        tx.send(SessionCommand::CancelAll)
            .await
            .map_err(|_| anyhow!("Paper session is no longer active"))
    }

    pub async fn stop(&self, id: &str) -> Result<()> {
        if let Some(entry) = self.sessions.get(id) {
            let _ = entry.value().stop_tx.send(true);
            let _ = entry.value().cmd_tx.send(SessionCommand::Stop).await;
            Ok(())
        } else {
            Err(anyhow!("Paper session not found: {id}"))
        }
    }
}

async fn run_sim_tick_feed(
    symbol: String,
    start_price: f64,
    interval_ms: u64,
    tx: mpsc::Sender<Tick>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut rng = ChaCha8Rng::seed_from_u64(now_ns() as u64);
    let mut mid = start_price;
    let mut momentum = 0.0_f64;
    let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms.max(10)));

    loop {
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {
                let u1: f64 = rng.gen_range(1e-12..1.0);
                let u2: f64 = rng.gen_range(0.0..1.0);
                let z = (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
                momentum = momentum * 0.90 + z * 0.00015;
                mid = (mid * (1.0 + momentum + z * 0.0002)).max(0.01);
                let half_spread = mid * 0.00008 * rng.gen_range(0.7..1.4);
                let bid = mid - half_spread;
                let ask = mid + half_spread;
                let buy_hit = rng.gen_bool(0.5 + (momentum * 150.0).clamp(-0.3, 0.3));
                let tick = Tick {
                    symbol: symbol.clone(),
                    ts_ns: now_ns(),
                    price: if buy_hit { ask } else { bid },
                    size: rng.gen_range(0.1..4.5),
                    bid,
                    ask,
                    bid_size: rng.gen_range(2.0..25.0) * if buy_hit { 1.35 } else { 0.8 },
                    ask_size: rng.gen_range(2.0..25.0) * if buy_hit { 0.8 } else { 1.35 },
                };
                if tx.send(tick).await.is_err() {
                    break;
                }
            }
        }
    }
}

fn synthesize_l2_book(tick: &Tick) -> OrderBookSnapshot {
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
