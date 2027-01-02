use anyhow::{anyhow, Result};
use chrono::{TimeZone, Utc};
use dashmap::DashMap;
use parking_lot::RwLock;
use quantlab_core::{now_ns, AssetClass, DataProvenance, DatasetSchemaKind, MarketEvent, Tick};
use quantlab_data::{sanitize_dataset_filename, DataCatalog};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

use crate::adapters::{
    normalize_binance_stream_symbol, stream_binance_book_ticker_url, stream_binance_hft_l2_url,
    validate_loopback_ws_override, validate_market_symbol, LiveMarketPacket, MarketFeedSource,
};
use crate::brokers::SecretVault;
use crate::ibkr::{stream_ibkr_recorder_packets, validate_ibkr_symbol_spec, IbkrConfig};
use crate::paper::{run_sim_tick_feed, synthesize_l2_book};

pub const DEFAULT_MAX_ACTIVE_RECORDERS: usize = 8;
pub const DEFAULT_MAX_STOPPED_RECORDERS: usize = 24;

fn default_true() -> bool {
    true
}
fn default_flush_events() -> usize {
    250
}
fn default_sim_interval_ms() -> u64 {
    25
}
fn default_sim_start_px() -> f64 {
    68_500.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecorderStartRequest {
    pub symbol: String,
    #[serde(default)]
    pub feed_source: MarketFeedSource,
    #[serde(default)]
    pub dataset_prefix: Option<String>,
    #[serde(default)]
    pub asset_class: Option<AssetClass>,
    /// Daily UTC Parquet partition rotation (`{prefix}-{YYYY-MM-DD}`).
    #[serde(default = "default_true")]
    pub rotate_daily: bool,
    /// When true on `SimulatedTick`, also synthesizes 5-level L2 OrderBook snapshots.
    #[serde(default)]
    pub capture_l2: bool,
    /// When true, captures `MarketEvent::OptionChain` snapshots into `OptionChain` Parquet partitions.
    #[serde(default)]
    pub capture_option_chain: bool,
    /// Snapshot interval in seconds when `capture_option_chain == true` (clamped `5..=300`).
    #[serde(default = "default_option_chain_interval_secs")]
    pub option_chain_interval_secs: u64,
    #[serde(default = "default_flush_events")]
    pub flush_every_events: usize,
    #[serde(default = "default_sim_interval_ms")]
    pub sim_interval_ms: u64,
    #[serde(default = "default_sim_start_px")]
    pub sim_start_price: f64,
    #[serde(default)]
    pub ibkr: Option<IbkrConfig>,
    /// Optional OS Keyring credential profile ID used for authenticated feeds such as `AlpacaWs`.
    #[serde(default)]
    pub credential_profile: Option<String>,
    /// Optional loopback-only (`ws://127.0.0.1:<port>...`) WebSocket endpoint override for local testing.
    #[serde(default)]
    pub ws_endpoint_override: Option<String>,
    /// Optional explicit option-chain REST provider (`bybit_options`, `okx_options`, `deribit_options`, `alpaca_options`).
    #[serde(default)]
    pub option_chain_provider: Option<String>,
    /// Optional loopback-only (`http://127.0.0.1:<port>...`) option-chain REST override for local testing.
    #[serde(default)]
    pub option_chain_endpoint_override: Option<String>,
}

fn default_option_chain_interval_secs() -> u64 {
    15
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecorderSessionSnapshot {
    pub id: String,
    pub symbol: String,
    pub feed_source: MarketFeedSource,
    pub asset_class: AssetClass,
    pub schema_kind: DatasetSchemaKind,
    pub provenance: DataProvenance,
    pub dataset_prefix: String,
    pub active_partition_dataset: String,
    pub rotated_datasets: Vec<String>,
    pub rotate_daily: bool,
    pub running: bool,
    pub events_recorded: u64,
    pub books_recorded: u64,
    pub ticks_recorded: u64,
    #[serde(default)]
    pub option_chains_recorded: u64,
    pub events_per_sec: f64,
    pub bytes_on_disk: u64,
    pub sequence_gaps: u64,
    pub missed_sequences: u64,
    pub last_seq_id: Option<i64>,
    pub last_event_ts_ns: Option<i64>,
    pub started_at: String,
    pub stopped_at: Option<String>,
    pub error: Option<String>,
}

struct RecorderHandle {
    snapshot: Arc<RwLock<RecorderSessionSnapshot>>,
    stop_tx: watch::Sender<bool>,
    done_rx: watch::Receiver<bool>,
}

pub struct LiveFeedRecorderManager {
    sessions: DashMap<String, RecorderHandle>,
    max_active: usize,
    max_stopped: usize,
    allow_loopback_overrides: bool,
    vault: Option<Arc<dyn SecretVault>>,
}

impl Default for LiveFeedRecorderManager {
    fn default() -> Self {
        Self::new()
    }
}

fn utc_date_tag(ts_ns: i64) -> String {
    Utc.timestamp_nanos(ts_ns).format("%Y-%m-%d").to_string()
}

fn partition_name(prefix: &str, rotate_daily: bool, date_tag: &str) -> String {
    if rotate_daily {
        format!("{prefix}-{date_tag}")
    } else {
        prefix.to_string()
    }
}

impl LiveFeedRecorderManager {
    pub fn new() -> Self {
        Self {
            sessions: DashMap::new(),
            max_active: DEFAULT_MAX_ACTIVE_RECORDERS,
            max_stopped: DEFAULT_MAX_STOPPED_RECORDERS,
            allow_loopback_overrides: false,
            vault: None,
        }
    }

    pub fn with_loopback_overrides(mut self, allowed: bool) -> Self {
        self.allow_loopback_overrides = allowed;
        self
    }

    pub fn with_secret_vault(mut self, vault: Arc<dyn SecretVault>) -> Self {
        self.vault = Some(vault);
        self
    }

    fn prune_stopped(&self) {
        let mut stopped: Vec<(String, String)> = self
            .sessions
            .iter()
            .filter_map(|e| {
                let s = e.value().snapshot.read();
                if !s.running {
                    Some((e.key().clone(), s.started_at.clone()))
                } else {
                    None
                }
            })
            .collect();
        if stopped.len() <= self.max_stopped {
            return;
        }
        stopped.sort_by(|a, b| a.1.cmp(&b.1));
        let excess = stopped.len() - self.max_stopped;
        for (old_id, _) in stopped.into_iter().take(excess) {
            self.sessions.remove(&old_id);
        }
    }

    pub fn list(&self) -> Vec<RecorderSessionSnapshot> {
        let mut out: Vec<RecorderSessionSnapshot> = self
            .sessions
            .iter()
            .map(|e| e.value().snapshot.read().clone())
            .collect();
        out.sort_by(|a, b| b.started_at.cmp(&a.started_at));
        out
    }

    pub fn get(&self, id: &str) -> Result<RecorderSessionSnapshot> {
        self.sessions
            .get(id)
            .map(|e| e.value().snapshot.read().clone())
            .ok_or_else(|| anyhow!("Live recorder session not found: {id}"))
    }

    pub fn delete_stopped(&self, id: &str) -> Result<()> {
        if let Some(entry) = self.sessions.get(id) {
            if entry.value().snapshot.read().running {
                return Err(anyhow!(
                    "Cannot delete active recorder session {id}; stop it first"
                ));
            }
        } else {
            return Err(anyhow!("Live recorder session not found: {id}"));
        }
        self.sessions.remove(id);
        Ok(())
    }

    pub async fn start(
        &self,
        req: RecorderStartRequest,
        catalog: Arc<DataCatalog>,
        default_ibkr: IbkrConfig,
    ) -> Result<RecorderSessionSnapshot> {
        self.prune_stopped();
        let active = self
            .sessions
            .iter()
            .filter(|e| e.value().snapshot.read().running)
            .count();
        if active >= self.max_active {
            return Err(anyhow!(
                "Maximum concurrent active live recorders ({}) reached; stop an existing recorder first",
                self.max_active
            ));
        }

        let symbol = match req.feed_source {
            MarketFeedSource::IbkrTws => validate_ibkr_symbol_spec(&req.symbol)?,
            _ => validate_market_symbol(&req.symbol)?,
        };

        let ws_override = match req.ws_endpoint_override.as_deref() {
            Some(raw) if !raw.trim().is_empty() => {
                if !self.allow_loopback_overrides {
                    return Err(anyhow!(
                        "ws_endpoint_override is disabled; set QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1 for local test overrides"
                    ));
                }
                Some(validate_loopback_ws_override(raw)?)
            }
            _ => None,
        };

        // Enforce strict data provenance honesty (AGENTS.md Principle #2):
        // Real external WebSocket/TWS socket streams are tagged `LiveRecorded`;
        // in-process RNG synthetic streams remain tagged `Synthetic`.
        let provenance = match req.feed_source {
            MarketFeedSource::BinanceWs
            | MarketFeedSource::BinanceHftL2
            | MarketFeedSource::BybitWs
            | MarketFeedSource::OkxWs
            | MarketFeedSource::DeribitWs
            | MarketFeedSource::AlpacaWs
            | MarketFeedSource::IbkrTws => DataProvenance::LiveRecorded,
            MarketFeedSource::SimulatedTick => DataProvenance::Synthetic,
        };

        let is_opt_chain = req.capture_option_chain;
        let is_l2 = !is_opt_chain
            && (matches!(
                req.feed_source,
                MarketFeedSource::BinanceHftL2
                    | MarketFeedSource::BybitWs
                    | MarketFeedSource::OkxWs
                    | MarketFeedSource::DeribitWs
            ) || (req.feed_source == MarketFeedSource::SimulatedTick && req.capture_l2));
        let schema_kind = if is_opt_chain {
            DatasetSchemaKind::OptionChain
        } else if is_l2 {
            DatasetSchemaKind::OrderBookL2
        } else {
            DatasetSchemaKind::Ticks
        };

        let ibkr_cfg = req.ibkr.unwrap_or(default_ibkr);
        let asset_class = if is_opt_chain {
            AssetClass::OptionContract
        } else {
            req.asset_class.unwrap_or_else(|| match req.feed_source {
                MarketFeedSource::BinanceWs
                | MarketFeedSource::BinanceHftL2
                | MarketFeedSource::BybitWs
                | MarketFeedSource::OkxWs
                | MarketFeedSource::DeribitWs => {
                    if quantlab_core::parse_option_symbol(&symbol).is_some() {
                        AssetClass::OptionContract
                    } else {
                        AssetClass::Crypto
                    }
                }
                MarketFeedSource::AlpacaWs => AssetClass::Equity,
                MarketFeedSource::IbkrTws => match ibkr_cfg.sec_type.trim().to_uppercase().as_str()
                {
                    "FUT" => AssetClass::Futures,
                    "CASH" => AssetClass::Forex,
                    "CRYPTO" => AssetClass::Crypto,
                    _ => AssetClass::Equity,
                },
                MarketFeedSource::SimulatedTick => AssetClass::Crypto,
            })
        };

        let feed_tag = if is_opt_chain {
            "live-optchain"
        } else {
            match req.feed_source {
                MarketFeedSource::BinanceHftL2 => "live-l2",
                MarketFeedSource::BinanceWs => "live-l1",
                MarketFeedSource::BybitWs => "bybit-l2",
                MarketFeedSource::OkxWs => "okx-l2",
                MarketFeedSource::DeribitWs => "deribit-l2",
                MarketFeedSource::AlpacaWs => "alpaca-l1",
                MarketFeedSource::IbkrTws => "ibkr-live",
                MarketFeedSource::SimulatedTick => "sim-rec",
            }
        };
        let raw_prefix = req
            .dataset_prefix
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("{feed_tag}-{}", symbol.to_lowercase()));
        let dataset_prefix = sanitize_dataset_filename(&raw_prefix);
        let start_ns = now_ns();
        let initial_date = utc_date_tag(start_ns);
        let initial_dataset = partition_name(&dataset_prefix, req.rotate_daily, &initial_date);

        let id = Uuid::new_v4().to_string();
        let init_snap = RecorderSessionSnapshot {
            id: id.clone(),
            symbol: symbol.clone(),
            feed_source: req.feed_source,
            asset_class,
            schema_kind,
            provenance,
            dataset_prefix: dataset_prefix.clone(),
            active_partition_dataset: initial_dataset.clone(),
            rotated_datasets: vec![initial_dataset],
            rotate_daily: req.rotate_daily,
            running: true,
            events_recorded: 0,
            books_recorded: 0,
            ticks_recorded: 0,
            option_chains_recorded: 0,
            events_per_sec: 0.0,
            bytes_on_disk: 0,
            sequence_gaps: 0,
            missed_sequences: 0,
            last_seq_id: None,
            last_event_ts_ns: None,
            started_at: Utc::now().to_rfc3339(),
            stopped_at: None,
            error: None,
        };

        let alpaca_creds: Option<(String, String)> = if req.feed_source
            == MarketFeedSource::AlpacaWs
        {
            if let Some(prof_id) = req
                .credential_profile
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let vault = self.vault.as_ref().ok_or_else(|| {
                    anyhow!(
                        "SecretVault is not configured on LiveFeedRecorderManager; cannot load Alpaca credential profile '{prof_id}'"
                    )
                })?;
                let c = vault.load_broker_credentials(prof_id)?;
                Some((c.api_key, c.api_secret))
            } else {
                Some((
                    std::env::var("APCA_API_KEY_ID").unwrap_or_default(),
                    std::env::var("APCA_API_SECRET_KEY").unwrap_or_default(),
                ))
            }
        } else {
            None
        };

        let opt_chain_provider = req
            .option_chain_provider
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase())
            .or_else(|| match req.feed_source {
                MarketFeedSource::BybitWs => Some("bybit_options".to_string()),
                MarketFeedSource::OkxWs => Some("okx_options".to_string()),
                MarketFeedSource::AlpacaWs => Some("alpaca_options".to_string()),
                MarketFeedSource::BinanceWs
                | MarketFeedSource::BinanceHftL2
                | MarketFeedSource::DeribitWs => Some("deribit_options".to_string()),
                _ => None,
            });
        let opt_chain_endpoint = match req.option_chain_endpoint_override.as_deref() {
            Some(raw) if !raw.trim().is_empty() => {
                if !self.allow_loopback_overrides {
                    return Err(anyhow!(
                        "option_chain_endpoint_override is disabled; set QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1 for local test overrides"
                    ));
                }
                Some(crate::http::validate_loopback_http_override(raw)?)
            }
            _ => None,
        };
        let allow_loopback_opt = self.allow_loopback_overrides;
        let opt_interval = Duration::from_secs(req.option_chain_interval_secs.clamp(1, 3_600));
        let has_opt_endpoint_only =
            is_opt_chain && opt_chain_endpoint.is_some() && ws_override.is_none();

        let shared_snap = Arc::new(RwLock::new(init_snap.clone()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(false);

        self.sessions.insert(
            id.clone(),
            RecorderHandle {
                snapshot: shared_snap.clone(),
                stop_tx,
                done_rx,
            },
        );

        let flush_every = req.flush_every_events.clamp(1, 50_000);
        let rotate_daily = req.rotate_daily;
        let sim_interval_ms = req.sim_interval_ms.clamp(1, 5_000);
        let sim_start_price = req.sim_start_price.max(0.01);
        let feed_source = req.feed_source;

        let req_ibkr_opt = ibkr_cfg.clone();

        tokio::spawn(async move {
            let (pkt_tx, mut pkt_rx) = mpsc::channel::<LiveMarketPacket>(2_048);
            let feed_stop = stop_rx.clone();
            let feed_sym = symbol.clone();
            let feed_err_snap = shared_snap.clone();

            if is_opt_chain && feed_source == MarketFeedSource::IbkrTws {
                let p_tx = pkt_tx.clone();
                let mut p_stop = stop_rx.clone();
                let p_sym = symbol.clone();
                let p_ibkr = req_ibkr_opt;
                let p_snap = shared_snap.clone();
                let p_interval = opt_interval.max(Duration::from_secs(1));
                tokio::spawn(async move {
                    let mut poll_tick = tokio::time::interval(p_interval);
                    poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    loop {
                        match crate::ibkr::fetch_ibkr_option_chain(
                            &p_ibkr,
                            &p_sym,
                            0,
                            3,
                            5,
                            sim_start_price,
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
                                    option_chain: Some(std::sync::Arc::new(chain)),
                                };
                                if p_tx.send(pkt).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                p_snap.write().error =
                                    Some(format!("IBKR option-chain poll failed ({p_sym}): {err}"));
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
            } else if is_opt_chain && feed_source != MarketFeedSource::SimulatedTick {
                if let Some(prov) = opt_chain_provider.clone() {
                    let p_tx = pkt_tx.clone();
                    let mut p_stop = stop_rx.clone();
                    let p_sym = symbol.clone();
                    let p_creds = alpaca_creds.clone();
                    let p_ep = opt_chain_endpoint.clone();
                    let p_snap = shared_snap.clone();
                    let p_interval = opt_interval.max(Duration::from_millis(50));
                    tokio::spawn(async move {
                        let mut poll_tick = tokio::time::interval(p_interval);
                        poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        loop {
                            let cred_pair = p_creds.as_ref().map(|(k, s)| (k.as_str(), s.as_str()));
                            match crate::option_chain_feed::poll_venue_option_chain(
                                &prov,
                                &p_sym,
                                cred_pair,
                                p_ep.as_deref(),
                                allow_loopback_opt,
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
                                        option_chain: Some(std::sync::Arc::new(chain)),
                                    };
                                    if p_tx.send(pkt).await.is_err() {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    p_snap.write().error = Some(format!(
                                        "Real option-chain poll failed ({prov}): {err}"
                                    ));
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

            if !has_opt_endpoint_only {
                tokio::spawn(async move {
                    let res: Result<()> = match feed_source {
                        MarketFeedSource::BinanceWs => {
                            if let Some(url) = ws_override {
                                let (upper, _) = normalize_binance_stream_symbol(&feed_sym)
                                    .unwrap_or_else(|_| {
                                        (feed_sym.clone(), feed_sym.to_lowercase())
                                    });
                                stream_binance_book_ticker_url(upper, &url, pkt_tx, feed_stop).await
                            } else {
                                crate::adapters::stream_binance_book_ticker(
                                    feed_sym, pkt_tx, feed_stop,
                                )
                                .await
                            }
                        }
                        MarketFeedSource::BinanceHftL2 => {
                            if let Some(url) = ws_override {
                                let (upper, _) = normalize_binance_stream_symbol(&feed_sym)
                                    .unwrap_or_else(|_| {
                                        (feed_sym.clone(), feed_sym.to_lowercase())
                                    });
                                stream_binance_hft_l2_url(upper, &url, pkt_tx, feed_stop).await
                            } else {
                                crate::adapters::stream_binance_hft_l2(feed_sym, pkt_tx, feed_stop)
                                    .await
                            }
                        }
                        MarketFeedSource::BybitWs => {
                            if let Some(url) = ws_override {
                                let clean = feed_sym.replace(['-', '/'], "");
                                crate::adapters::stream_bybit_public_ws_url(
                                    clean, &url, true, pkt_tx, feed_stop,
                                )
                                .await
                            } else {
                                crate::adapters::stream_bybit_public_ws(
                                    feed_sym, false, true, pkt_tx, feed_stop,
                                )
                                .await
                            }
                        }
                        MarketFeedSource::OkxWs => {
                            if let Some(url) = ws_override {
                                crate::adapters::stream_okx_public_ws_url(
                                    feed_sym, &url, true, pkt_tx, feed_stop,
                                )
                                .await
                            } else {
                                crate::adapters::stream_okx_public_ws(
                                    feed_sym, false, true, pkt_tx, feed_stop,
                                )
                                .await
                            }
                        }
                        MarketFeedSource::DeribitWs => {
                            if let Some(url) = ws_override {
                                crate::adapters::stream_deribit_public_ws_url(
                                    feed_sym, &url, true, pkt_tx, feed_stop,
                                )
                                .await
                            } else {
                                crate::adapters::stream_deribit_public_ws(
                                    feed_sym, false, true, pkt_tx, feed_stop,
                                )
                                .await
                            }
                        }
                        MarketFeedSource::AlpacaWs => {
                            let (api_key, api_secret) = alpaca_creds.unwrap_or_default();
                            if let Some(url) = ws_override {
                                crate::adapters::stream_alpaca_public_ws_url(
                                    feed_sym,
                                    &url,
                                    &api_key,
                                    &api_secret,
                                    pkt_tx,
                                    feed_stop,
                                )
                                .await
                            } else {
                                crate::adapters::stream_alpaca_public_ws(
                                    feed_sym, api_key, api_secret, false, pkt_tx, feed_stop,
                                )
                                .await
                            }
                        }
                        MarketFeedSource::IbkrTws => {
                            stream_ibkr_recorder_packets(ibkr_cfg, feed_sym, pkt_tx, feed_stop)
                                .await
                        }
                        MarketFeedSource::SimulatedTick => {
                            run_sim_tick_feed(
                                feed_sym,
                                sim_start_price,
                                sim_interval_ms,
                                pkt_tx,
                                feed_stop,
                            )
                            .await;
                            Ok(())
                        }
                    };
                    if let Err(err) = res {
                        feed_err_snap.write().error = Some(err.to_string());
                    }
                });
            } else {
                drop(pkt_tx);
            }

            let started_inst = Instant::now();
            let mut cur_date = initial_date;
            let mut cur_dataset = partition_name(&dataset_prefix, rotate_daily, &cur_date);
            let mut tick_buf: Vec<Tick> = Vec::with_capacity(flush_every);
            let mut l2_buf: Vec<MarketEvent> = Vec::with_capacity(flush_every);
            let mut chain_buf: Vec<quantlab_core::OptionChainSnapshot> = Vec::new();
            let mut gap_warnings: Vec<String> = Vec::new();
            let mut prev_seq_id: Option<i64> = None;
            let mut prev_book_update_id: Option<i64> = None;
            let mut stop_watch = stop_rx;
            let mut flush_timer = tokio::time::interval(Duration::from_secs(5));
            flush_timer.tick().await; // consume initial immediate tick

            let flush_partition =
                |cat: &Arc<DataCatalog>,
                 ds_name: &str,
                 sym: &str,
                 feed: MarketFeedSource,
                 ac: AssetClass,
                 prov: DataProvenance,
                 l2_mode: bool,
                 opt_mode: bool,
                 t_buf: &mut Vec<Tick>,
                 e_buf: &mut Vec<MarketEvent>,
                 c_buf: &mut Vec<quantlab_core::OptionChainSnapshot>,
                 warns: &[String],
                 snap_lock: &Arc<RwLock<RecorderSessionSnapshot>>| {
                    if (opt_mode && c_buf.is_empty())
                        || (l2_mode && e_buf.is_empty())
                        || (!opt_mode && !l2_mode && t_buf.is_empty())
                    {
                        return;
                    }
                    let desc = format!(
                        "LiveFeedRecorder archive for {sym} ({feed:?}, schema={}, seq_gaps={})",
                        if opt_mode {
                            "option_chain"
                        } else if l2_mode {
                            "order_book_l2"
                        } else {
                            "ticks"
                        },
                        snap_lock.read().sequence_gaps
                    );
                    let res = if opt_mode {
                        let mut batch = std::mem::take(c_buf);
                        if let Ok(existing) = cat.get(ds_name) {
                            let existing_path = existing.file_path.clone();
                            if let Ok(mut prev) = quantlab_data::io::read_option_chains_parquet(
                                std::path::Path::new(&existing_path),
                            ) {
                                prev.extend(batch);
                                batch = prev;
                            }
                        }
                        cat.save_option_chains_dataset(ds_name, &desc, prov, batch)
                    } else if l2_mode {
                        let batch = std::mem::take(e_buf);
                        cat.append_recorded_l2_events(
                            ds_name,
                            &desc,
                            ac,
                            prov,
                            batch,
                            warns.to_vec(),
                        )
                    } else {
                        let batch = std::mem::take(t_buf);
                        cat.append_recorded_ticks(ds_name, &desc, ac, prov, batch, warns.to_vec())
                    };
                    match res {
                        Ok(info) => {
                            let mut w = snap_lock.write();
                            let total_bytes: u64 = w
                                .rotated_datasets
                                .iter()
                                .filter_map(|d| cat.get(d).ok().map(|i| i.file_size_bytes))
                                .sum();
                            w.bytes_on_disk = total_bytes.max(info.file_size_bytes);
                        }
                        Err(e) => {
                            snap_lock.write().error = Some(format!("Parquet flush failed: {e}"));
                        }
                    }
                };

            let mut last_opt_snap_at: Option<Instant> = None;
            let opt_interval = Duration::from_secs(req.option_chain_interval_secs.clamp(1, 300));

            loop {
                tokio::select! {
                    _ = stop_watch.changed() => {
                        if *stop_watch.borrow() {
                            while let Ok(pkt) = pkt_rx.try_recv() {
                                Self::ingest_packet(
                                    pkt,
                                    is_l2,
                                    is_opt_chain,
                                    &mut last_opt_snap_at,
                                    opt_interval,
                                    feed_source,
                                    &mut tick_buf,
                                    &mut l2_buf,
                                    &mut chain_buf,
                                    &mut prev_seq_id,
                                    &mut prev_book_update_id,
                                    &mut gap_warnings,
                                    &shared_snap,
                                    &started_inst,
                                );
                            }
                            break;
                        }
                    }
                    _ = flush_timer.tick() => {
                        let cat_cl = catalog.clone();
                        let ds_cl = cur_dataset.clone();
                        let sym_cl = symbol.clone();
                        let warns_cl = gap_warnings.clone();
                        let snap_cl = shared_snap.clone();
                        let mut t_take = std::mem::take(&mut tick_buf);
                        let mut e_take = std::mem::take(&mut l2_buf);
                        let mut c_take = std::mem::take(&mut chain_buf);
                        let _ = tokio::task::spawn_blocking(move || {
                            flush_partition(
                                &cat_cl,
                                &ds_cl,
                                &sym_cl,
                                feed_source,
                                asset_class,
                                provenance,
                                is_l2,
                                is_opt_chain,
                                &mut t_take,
                                &mut e_take,
                                &mut c_take,
                                &warns_cl,
                                &snap_cl,
                            );
                        })
                        .await;
                    }
                    maybe_pkt = pkt_rx.recv() => {
                        let Some(pkt) = maybe_pkt else {
                            break;
                        };
                        let pkt_ts = pkt.tick.ts_ns;
                        if rotate_daily {
                            let pkt_date = utc_date_tag(pkt_ts);
                            if pkt_date != cur_date {
                                let cat_cl = catalog.clone();
                                let ds_cl = cur_dataset.clone();
                                let sym_cl = symbol.clone();
                                let warns_cl = gap_warnings.clone();
                                let snap_cl = shared_snap.clone();
                                let mut t_take = std::mem::take(&mut tick_buf);
                                let mut e_take = std::mem::take(&mut l2_buf);
                                let mut c_take = std::mem::take(&mut chain_buf);
                                let _ = tokio::task::spawn_blocking(move || {
                                    flush_partition(
                                        &cat_cl,
                                        &ds_cl,
                                        &sym_cl,
                                        feed_source,
                                        asset_class,
                                        provenance,
                                        is_l2,
                                        is_opt_chain,
                                        &mut t_take,
                                        &mut e_take,
                                        &mut c_take,
                                        &warns_cl,
                                        &snap_cl,
                                    );
                                })
                                .await;

                                cur_date = pkt_date;
                                cur_dataset = partition_name(&dataset_prefix, true, &cur_date);
                                let mut w = shared_snap.write();
                                w.active_partition_dataset = cur_dataset.clone();
                                if !w.rotated_datasets.contains(&cur_dataset) {
                                    w.rotated_datasets.push(cur_dataset.clone());
                                }
                            }
                        }

                        Self::ingest_packet(
                            pkt,
                            is_l2,
                            is_opt_chain,
                            &mut last_opt_snap_at,
                            opt_interval,
                            feed_source,
                            &mut tick_buf,
                            &mut l2_buf,
                            &mut chain_buf,
                            &mut prev_seq_id,
                            &mut prev_book_update_id,
                            &mut gap_warnings,
                            &shared_snap,
                            &started_inst,
                        );

                        let buffered = if is_opt_chain {
                            chain_buf.len()
                        } else if is_l2 {
                            l2_buf.len()
                        } else {
                            tick_buf.len()
                        };
                        if buffered >= flush_every {
                            let cat_cl = catalog.clone();
                            let ds_cl = cur_dataset.clone();
                            let sym_cl = symbol.clone();
                            let warns_cl = gap_warnings.clone();
                            let snap_cl = shared_snap.clone();
                            let mut t_take = std::mem::take(&mut tick_buf);
                            let mut e_take = std::mem::take(&mut l2_buf);
                            let mut c_take = std::mem::take(&mut chain_buf);
                            let _ = tokio::task::spawn_blocking(move || {
                                flush_partition(
                                    &cat_cl,
                                    &ds_cl,
                                    &sym_cl,
                                    feed_source,
                                    asset_class,
                                    provenance,
                                    is_l2,
                                    is_opt_chain,
                                    &mut t_take,
                                    &mut e_take,
                                    &mut c_take,
                                    &warns_cl,
                                    &snap_cl,
                                );
                            })
                            .await;
                        }
                    }
                }
            }

            let cat_cl = catalog.clone();
            let ds_cl = cur_dataset.clone();
            let sym_cl = symbol.clone();
            let warns_cl = gap_warnings.clone();
            let snap_cl = shared_snap.clone();
            let _ = tokio::task::spawn_blocking(move || {
                flush_partition(
                    &cat_cl,
                    &ds_cl,
                    &sym_cl,
                    feed_source,
                    asset_class,
                    provenance,
                    is_l2,
                    is_opt_chain,
                    &mut tick_buf,
                    &mut l2_buf,
                    &mut chain_buf,
                    &warns_cl,
                    &snap_cl,
                );
            })
            .await;

            {
                let mut w = shared_snap.write();
                w.running = false;
                w.stopped_at = Some(Utc::now().to_rfc3339());
            }
            let _ = done_tx.send(true);
        });

        Ok(init_snap)
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_packet(
        pkt: LiveMarketPacket,
        is_l2: bool,
        is_opt_chain: bool,
        last_opt_snap_at: &mut Option<Instant>,
        opt_interval: Duration,
        feed_source: MarketFeedSource,
        tick_buf: &mut Vec<Tick>,
        l2_buf: &mut Vec<MarketEvent>,
        chain_buf: &mut Vec<quantlab_core::OptionChainSnapshot>,
        prev_seq_id: &mut Option<i64>,
        prev_book_update_id: &mut Option<i64>,
        gap_warnings: &mut Vec<String>,
        shared_snap: &Arc<RwLock<RecorderSessionSnapshot>>,
        started_inst: &Instant,
    ) {
        let mut gaps_delta = 0_u64;
        let mut missed_delta = 0_u64;

        if let Some(seq) = pkt.seq_id {
            if let Some(prev) = *prev_seq_id {
                if seq > prev + 1 {
                    gaps_delta += 1;
                    let missed = (seq - prev - 1) as u64;
                    missed_delta += missed;
                    if gap_warnings.len() < 25 {
                        gap_warnings.push(format!(
                            "Sequence gap detected: expected seq {}, received {} ({missed} missed packets)",
                            prev + 1,
                            seq
                        ));
                    }
                } else if seq < prev {
                    gaps_delta += 1;
                    if gap_warnings.len() < 25 {
                        gap_warnings.push(format!(
                            "Out-of-order sequence detected: prev {prev} -> {seq}"
                        ));
                    }
                }
            }
            *prev_seq_id = Some(seq);
        }

        if let Some(upd) = pkt.book_update_id {
            if let Some(prev_upd) = *prev_book_update_id {
                if upd < prev_upd {
                    gaps_delta += 1;
                    if gap_warnings.len() < 25 {
                        gap_warnings.push(format!(
                            "OrderBook updateId regression detected: prev {prev_upd} -> {upd}"
                        ));
                    }
                }
            }
            *prev_book_update_id = Some(upd);
        }

        let ts_ns = pkt.tick.ts_ns;
        let mut book_inc = 0_u64;
        let mut tick_inc = 0_u64;
        let mut chain_inc = 0_u64;

        if is_opt_chain {
            if let Some(ch) = pkt.option_chain {
                chain_buf.push((*ch).clone());
                chain_inc += 1;
                *last_opt_snap_at = Some(Instant::now());
            } else if feed_source == MarketFeedSource::SimulatedTick {
                let due = last_opt_snap_at
                    .map(|t| t.elapsed() >= opt_interval)
                    .unwrap_or(true);
                if due && pkt.tick.price > 0.0 {
                    let underlying = pkt
                        .tick
                        .symbol
                        .strip_suffix("USDT")
                        .or_else(|| pkt.tick.symbol.strip_suffix("USD"))
                        .unwrap_or(&pkt.tick.symbol)
                        .to_uppercase();
                    let atm = (pkt.tick.price / 5.0).round().max(1.0) * 5.0;
                    let expiry_dt = Utc.timestamp_nanos(ts_ns) + chrono::Duration::days(30);
                    let expiry_ymd = (expiry_dt.format("%Y%m%d").to_string())
                        .parse::<u32>()
                        .unwrap_or(20270129);
                    let expiry_ts_ns = expiry_dt.timestamp_nanos_opt().unwrap_or(ts_ns);
                    let mut contracts = Vec::new();
                    for step in [-1.0_f64, 0.0, 1.0] {
                        let strike = (atm * (1.0 + step * 0.05)).round().max(1.0);
                        let iv = 0.25 + step.abs() * 0.03;
                        for right in [
                            quantlab_core::OptionRight::Call,
                            quantlab_core::OptionRight::Put,
                        ] {
                            let spec = quantlab_core::OptionSpec {
                                underlying: underlying.clone(),
                                expiry_ts_ns,
                                expiry_ymd,
                                strike,
                                right,
                                exercise_style: quantlab_core::ExerciseStyle::European,
                                settlement: quantlab_core::SettlementKind::Cash,
                                multiplier: 100.0,
                            };
                            let px = quantlab_core::bsm_price(
                                pkt.tick.price,
                                strike,
                                30.0 / 365.0,
                                0.045,
                                0.0,
                                iv,
                                right,
                            )
                            .max(0.05);
                            contracts.push(quantlab_core::OptionContractQuote {
                                symbol: spec.format_compact_symbol(),
                                underlying: underlying.clone(),
                                expiry_ymd,
                                expiry_ts_ns,
                                strike,
                                right,
                                exercise_style: spec.exercise_style,
                                settlement: spec.settlement,
                                multiplier: spec.multiplier,
                                bid: (px * 0.98).max(0.01),
                                ask: px * 1.02,
                                bid_size: 10.0,
                                ask_size: 10.0,
                                volume: pkt.tick.size.max(1.0),
                                open_interest: 100.0,
                                mark_iv: iv,
                                greeks: None,
                            });
                        }
                    }
                    chain_buf.push(quantlab_core::OptionChainSnapshot {
                        underlying,
                        ts_ns,
                        underlying_price: pkt.tick.price,
                        risk_free_rate: 0.045,
                        dividend_yield: 0.0,
                        contracts,
                    });
                    chain_inc += 1;
                    *last_opt_snap_at = Some(Instant::now());
                }
            }
        } else if is_l2 {
            if pkt.tick.size > 0.0
                && matches!(
                    feed_source,
                    MarketFeedSource::BinanceHftL2 | MarketFeedSource::DeribitWs
                )
            {
                l2_buf.push(MarketEvent::Tick(pkt.tick));
                tick_inc += 1;
            } else if let Some(ob) = pkt.orderbook {
                l2_buf.push(MarketEvent::OrderBook(ob));
                book_inc += 1;
            } else {
                let synth_ob = synthesize_l2_book(&pkt.tick);
                l2_buf.push(MarketEvent::OrderBook(synth_ob));
                book_inc += 1;
            }
        } else {
            tick_buf.push(pkt.tick);
            tick_inc += 1;
        }

        let elapsed_s = started_inst.elapsed().as_secs_f64().max(0.001);
        let mut w = shared_snap.write();
        w.events_recorded += book_inc + tick_inc + chain_inc;
        w.books_recorded += book_inc;
        w.ticks_recorded += tick_inc;
        w.option_chains_recorded += chain_inc;
        w.sequence_gaps += gaps_delta;
        w.missed_sequences += missed_delta;
        if pkt.seq_id.is_some() {
            w.last_seq_id = pkt.seq_id;
        }
        w.last_event_ts_ns = Some(ts_ns);
        w.events_per_sec = (w.events_recorded as f64) / elapsed_s;
    }

    pub async fn stop(&self, id: &str) -> Result<RecorderSessionSnapshot> {
        let (stop_tx, mut done_rx, snap_arc) = {
            let entry = self
                .sessions
                .get(id)
                .ok_or_else(|| anyhow!("Live recorder session not found: {id}"))?;
            (
                entry.value().stop_tx.clone(),
                entry.value().done_rx.clone(),
                entry.value().snapshot.clone(),
            )
        };
        let _ = stop_tx.send(true);
        if !*done_rx.borrow() {
            let _ = tokio::time::timeout(Duration::from_secs(5), async move {
                while !*done_rx.borrow() {
                    if done_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        }
        let snap = snap_arc.read().clone();
        Ok(snap)
    }
}
