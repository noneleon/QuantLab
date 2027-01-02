use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use quantlab_core::{
    now_ns, Fill, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position, TimeInForce,
};
use serde_json::{json, Value};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::brokers::ws_order::{
    is_loopback_http_url, is_loopback_ws_url, WsOrderChannel, WsRpcError,
};
use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerCredentials, BrokerEvent,
    BrokerReconciliation,
};
use crate::http::http_request_with_retry;
use crate::ibkr::ExecutionVenue;

type HmacSha256 = Hmac<Sha256>;

pub fn spot_capabilities() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_l2_orderbook: true,
        supports_post_only: true,
        supports_ioc_fok: true,
        supports_stop_orders: true,
        supports_trailing_stop: true,
        supports_bracket: true,
        supports_atomic_quote_replace: true,
        supports_user_data_stream: true,
    }
}

pub fn futures_capabilities() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_l2_orderbook: true,
        supports_post_only: true,
        supports_ioc_fok: true,
        supports_stop_orders: true,
        supports_trailing_stop: true,
        supports_bracket: true,
        supports_atomic_quote_replace: true,
        supports_user_data_stream: true,
    }
}

fn timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Computes Binance HMAC-SHA256 hex signature for a query string.
pub fn sign_binance_query(query: &str, api_secret: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(api_secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(query.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn map_binance_status(raw: &str) -> OrderStatus {
    match raw.to_ascii_uppercase().as_str() {
        "NEW" => OrderStatus::Accepted,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" | "CANCELLED" | "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Cancelled,
        "REJECTED" => OrderStatus::RiskRejected,
        _ => OrderStatus::PendingSubmit,
    }
}

fn fmt_num(v: f64) -> String {
    let s = format!("{v:.8}");
    s.trim_end_matches('0').trim_end_matches('.').to_string()
}

fn map_binance_tif(tif: TimeInForce, post_only: bool, is_futures: bool) -> &'static str {
    if post_only && is_futures {
        return "GTX";
    }
    match tif {
        TimeInForce::Gtc => "GTC",
        TimeInForce::Ioc => "IOC",
        TimeInForce::Fok => "FOK",
        TimeInForce::Day | TimeInForce::Opg | TimeInForce::Cls => "GTC",
    }
}

/// Builds Binance Spot or USD-M Futures order query parameters for all supported order types.
pub fn build_binance_order_params(
    req: &OrderRequest,
    is_futures: bool,
    ts_ms: u64,
    client_order_id: &str,
) -> Vec<(String, String)> {
    let side = match req.side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    };
    let mut p = vec![
        ("symbol".to_string(), req.symbol.to_uppercase()),
        ("side".to_string(), side.to_string()),
        ("quantity".to_string(), fmt_num(req.quantity)),
        ("newClientOrderId".to_string(), client_order_id.to_string()),
        ("timestamp".to_string(), ts_ms.to_string()),
    ];
    match req.order_type {
        OrderType::Market => {
            p.push(("type".to_string(), "MARKET".to_string()));
        }
        OrderType::Limit => {
            if req.post_only && !is_futures {
                p.push(("type".to_string(), "LIMIT_MAKER".to_string()));
            } else {
                p.push(("type".to_string(), "LIMIT".to_string()));
                p.push((
                    "timeInForce".to_string(),
                    map_binance_tif(req.time_in_force, req.post_only, is_futures).to_string(),
                ));
            }
            if let Some(px) = req.limit_price {
                p.push(("price".to_string(), fmt_num(px)));
            }
            if !is_futures {
                if let Some(dq) = req.display_qty {
                    if dq.is_finite() && dq > 0.0 && dq < req.quantity {
                        p.push(("icebergQty".to_string(), fmt_num(dq)));
                    }
                }
            }
        }
        OrderType::Stop => {
            p.push((
                "type".to_string(),
                if is_futures {
                    "STOP_MARKET"
                } else {
                    "STOP_LOSS"
                }
                .to_string(),
            ));
            if let Some(sp) = req.stop_price {
                p.push(("stopPrice".to_string(), fmt_num(sp)));
            }
        }
        OrderType::StopLimit => {
            p.push((
                "type".to_string(),
                if is_futures {
                    "STOP"
                } else {
                    "STOP_LOSS_LIMIT"
                }
                .to_string(),
            ));
            p.push((
                "timeInForce".to_string(),
                map_binance_tif(req.time_in_force, req.post_only, is_futures).to_string(),
            ));
            if let Some(px) = req.limit_price {
                p.push(("price".to_string(), fmt_num(px)));
            }
            if let Some(sp) = req.stop_price {
                p.push(("stopPrice".to_string(), fmt_num(sp)));
            }
        }
        OrderType::TrailingStop => {
            if is_futures {
                p.push(("type".to_string(), "TRAILING_STOP_MARKET".to_string()));
                let cb = req.trailing_pct.unwrap_or(1.0).clamp(0.1, 5.0);
                p.push(("callbackRate".to_string(), fmt_num(cb)));
            } else {
                p.push(("type".to_string(), "STOP_LOSS".to_string()));
                let delta_bips = (req.trailing_pct.unwrap_or(1.0) * 100.0).round() as u32;
                p.push(("trailingDelta".to_string(), delta_bips.max(10).to_string()));
            }
        }
    }
    p
}

fn encode_query(params: &[(String, String)]) -> String {
    params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Parses Binance Spot `executionReport` or Futures `ORDER_TRADE_UPDATE` User Data Stream JSON
/// into a normalized `BrokerEvent`.
pub fn parse_binance_user_stream_event(raw_json: &str) -> Option<BrokerEvent> {
    let v: Value = serde_json::from_str(raw_json).ok()?;
    let etype = v.get("e")?.as_str()?;
    match etype {
        "executionReport" => {
            let sym = v.get("s")?.as_str()?.to_uppercase();
            let side = if v.get("S")?.as_str()? == "SELL" {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let oid = v
                .get("i")
                .map(|x| x.to_string())
                .unwrap_or_else(|| "bn-0".into());
            let qty = v.get("q")?.as_str()?.parse::<f64>().unwrap_or(0.0);
            let filled = v.get("z")?.as_str()?.parse::<f64>().unwrap_or(0.0);
            let last_qty = v
                .get("l")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let last_px = v
                .get("L")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let status = map_binance_status(v.get("X")?.as_str()?);
            let fee = v
                .get("n")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let ts_ns = v.get("T").and_then(|x| x.as_i64()).unwrap_or(0) * 1_000_000;
            if v.get("x").and_then(|x| x.as_str()) == Some("TRADE") && last_qty > 0.0 {
                return Some(BrokerEvent::Fill(Fill {
                    fill_id: format!("bn-t-{}", v.get("t").and_then(|x| x.as_i64()).unwrap_or(0)),
                    order_id: format!("bn-{oid}"),
                    symbol: sym,
                    side,
                    quantity: last_qty,
                    price: last_px,
                    fee,
                    slippage: 0.0,
                    ts_ns,
                    realized_pnl: 0.0,
                    is_maker: v.get("m").and_then(|x| x.as_bool()).unwrap_or(false),
                }));
            }
            Some(BrokerEvent::OrderUpdate(Order {
                id: format!("bn-{oid}"),
                client_order_id: v
                    .get("c")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string(),
                symbol: sym,
                side,
                order_type: OrderType::Limit,
                quantity: qty,
                filled_qty: filled,
                avg_fill_price: if last_px > 0.0 { last_px } else { 0.0 },
                limit_price: v
                    .get("p")
                    .and_then(|x| x.as_str())
                    .and_then(|s| s.parse().ok()),
                stop_price: v
                    .get("P")
                    .and_then(|x| x.as_str())
                    .and_then(|s| s.parse().ok()),
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: None,
                time_in_force: TimeInForce::Gtc,
                post_only: v.get("o").and_then(|x| x.as_str()) == Some("LIMIT_MAKER"),
                queue_ahead_qty: 0.0,
                effective_ts_ns: ts_ns,
                pending_cancel_ts_ns: None,
                parent_algo_id: None,
                extended_hours: false,
                status,
                fee,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: None,
                tag: String::new(),
            }))
        }
        "ORDER_TRADE_UPDATE" => {
            let o = v.get("o")?;
            let sym = o.get("s")?.as_str()?.to_uppercase();
            let side = if o.get("S")?.as_str()? == "SELL" {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let oid = o
                .get("i")
                .map(|x| x.to_string())
                .unwrap_or_else(|| "bf-0".into());
            let last_qty = o
                .get("l")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let last_px = o
                .get("L")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let fee = o
                .get("n")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            let ts_ns = o.get("T").and_then(|x| x.as_i64()).unwrap_or(0) * 1_000_000;
            if o.get("x").and_then(|x| x.as_str()) == Some("TRADE") && last_qty > 0.0 {
                return Some(BrokerEvent::Fill(Fill {
                    fill_id: format!("bf-t-{}", o.get("t").and_then(|x| x.as_i64()).unwrap_or(0)),
                    order_id: format!("bf-{oid}"),
                    symbol: sym,
                    side,
                    quantity: last_qty,
                    price: last_px,
                    fee,
                    slippage: 0.0,
                    ts_ns,
                    realized_pnl: o
                        .get("rp")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0),
                    is_maker: o.get("m").and_then(|x| x.as_bool()).unwrap_or(false),
                }));
            }
            Some(BrokerEvent::OrderUpdate(Order {
                id: format!("bf-{oid}"),
                client_order_id: o
                    .get("c")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string(),
                symbol: sym,
                side,
                order_type: OrderType::Limit,
                quantity: o.get("q")?.as_str()?.parse().unwrap_or(0.0),
                filled_qty: o.get("z")?.as_str()?.parse().unwrap_or(0.0),
                avg_fill_price: o
                    .get("ap")
                    .and_then(|x| x.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0),
                limit_price: o
                    .get("p")
                    .and_then(|x| x.as_str())
                    .and_then(|s| s.parse().ok()),
                stop_price: o
                    .get("sp")
                    .and_then(|x| x.as_str())
                    .and_then(|s| s.parse().ok()),
                trailing_amount: None,
                trailing_pct: None,
                take_profit: None,
                stop_loss: None,
                oco_group: None,
                time_in_force: TimeInForce::Gtc,
                post_only: o.get("f").and_then(|x| x.as_str()) == Some("GTX"),
                queue_ahead_qty: 0.0,
                effective_ts_ns: ts_ns,
                pending_cancel_ts_ns: None,
                parent_algo_id: None,
                extended_hours: false,
                status: map_binance_status(o.get("X")?.as_str()?),
                fee,
                slippage: 0.0,
                created_ts_ns: ts_ns,
                updated_ts_ns: ts_ns,
                reject_reason: None,
                tag: String::new(),
            }))
        }
        _ => None,
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PendingBinanceBracket {
    is_futures: bool,
    symbol: String,
    exit_side: OrderSide,
    target_qty: f64,
    filled_qty: f64,
    #[serde(default)]
    seen_fill_ids: std::collections::HashSet<String>,
    take_profit: Option<f64>,
    stop_loss: Option<f64>,
    cid: String,
}

fn parse_binance_rest_trade(is_futures: bool, val: &Value, default_symbol: &str) -> Option<Fill> {
    let tid = val.get("id")?.to_string().trim_matches('"').to_string();
    let oid = val
        .get("orderId")
        .map(|x| x.to_string().trim_matches('"').to_string())
        .unwrap_or_else(|| "0".into());
    let sym = val
        .get("symbol")
        .and_then(|x| x.as_str())
        .unwrap_or(default_symbol)
        .to_uppercase();
    let qty = val
        .get("qty")
        .and_then(|x| {
            x.as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .or_else(|| x.as_f64())
        })
        .unwrap_or(0.0);
    if qty <= 0.0 {
        return None;
    }
    let px = val
        .get("price")
        .and_then(|x| {
            x.as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .or_else(|| x.as_f64())
        })
        .unwrap_or(0.0);
    let side = if is_futures {
        if val.get("side").and_then(|x| x.as_str()) == Some("SELL") {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        }
    } else if val.get("isBuyer").and_then(|x| x.as_bool()) == Some(false) {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let fee = val
        .get("commission")
        .and_then(|x| {
            x.as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .or_else(|| x.as_f64())
        })
        .unwrap_or(0.0);
    let realized_pnl = val
        .get("realizedPnl")
        .and_then(|x| {
            x.as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .or_else(|| x.as_f64())
        })
        .unwrap_or(0.0);
    let is_maker = val
        .get("isMaker")
        .or_else(|| val.get("maker"))
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    let ts_ns = val.get("time").and_then(|x| x.as_i64()).unwrap_or(0) * 1_000_000;
    let prefix = if is_futures { "bf" } else { "bn" };
    Some(Fill {
        fill_id: format!("{prefix}-t-{tid}"),
        order_id: format!("{prefix}-{oid}"),
        symbol: sym,
        side,
        quantity: qty,
        price: px,
        fee,
        slippage: 0.0,
        ts_ns,
        realized_pnl,
        is_maker,
    })
}

fn side_key(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    }
}

fn strip_binance_prefix(order_id: &str) -> &str {
    order_id
        .strip_prefix("bn-")
        .or_else(|| order_id.strip_prefix("bf-"))
        .unwrap_or(order_id)
}

fn url_encode_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

struct BinanceRestCore {
    venue: ExecutionVenue,
    is_futures: bool,
    creds: BrokerCredentials,
    base_url: String,
    ws_url: String,
    trade_ws_url: Option<String>,
    keepalive_interval: Duration,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    listen_key: Option<String>,
    open_orders: BTreeMap<String, Order>,
    tracked_symbols: std::collections::BTreeSet<String>,
    active_quotes: BTreeMap<(String, &'static str, String), String>,
    pending_brackets: BTreeMap<String, PendingBinanceBracket>,
    event_tx: Option<tokio::sync::mpsc::Sender<BrokerEvent>>,
    event_rx: Option<tokio::sync::mpsc::Receiver<BrokerEvent>>,
    ws_stop_tx: Option<tokio::sync::watch::Sender<bool>>,
    ws_task: Option<tokio::task::JoinHandle<()>>,
    trade_ws_task: Option<tokio::task::JoinHandle<()>>,
    keepalive_task: Option<tokio::task::JoinHandle<()>>,
    ws_order: WsOrderChannel,
    cancel_on_disconnect_timeout_secs: Option<u64>,
    seq: u64,
}

impl Drop for BinanceRestCore {
    fn drop(&mut self) {
        self.stop_background_tasks();
    }
}

impl BinanceRestCore {
    fn new(
        venue: ExecutionVenue,
        is_futures: bool,
        creds: BrokerCredentials,
        base_url: String,
        arm_live_trading: bool,
    ) -> Self {
        Self {
            venue,
            is_futures,
            creds,
            base_url: base_url.trim_end_matches('/').to_string(),
            ws_url: venue.default_ws_url().trim_end_matches('/').to_string(),
            trade_ws_url: None,
            keepalive_interval: Duration::from_secs(25 * 60),
            arm_live_trading,
            connected: false,
            account_id: None,
            listen_key: None,
            open_orders: BTreeMap::new(),
            tracked_symbols: std::collections::BTreeSet::new(),
            active_quotes: BTreeMap::new(),
            pending_brackets: BTreeMap::new(),
            event_tx: None,
            event_rx: None,
            ws_stop_tx: None,
            ws_task: None,
            trade_ws_task: None,
            keepalive_task: None,
            ws_order: WsOrderChannel::default(),
            cancel_on_disconnect_timeout_secs: None,
            seq: 0,
        }
    }

    fn default_trade_ws_url(&self) -> &'static str {
        match (self.is_futures, self.venue.is_live()) {
            (false, false) => "wss://ws-api.testnet.binance.vision/ws-api/v3",
            (false, true) => "wss://ws-api.binance.com:443/ws-api/v3",
            (true, false) => "wss://testnet.binancefuture.com/ws-fapi/v1",
            (true, true) => "wss://ws-fapi.binance.com/ws-fapi/v1",
        }
    }

    fn resolve_trade_ws_url(&self) -> Option<String> {
        if let Some(ref explicit) = self.trade_ws_url {
            return Some(explicit.clone());
        }
        if self.ws_url.contains("/ws-api") || self.ws_url.contains("/ws-fapi") {
            return Some(self.ws_url.clone());
        }
        if is_loopback_http_url(&self.base_url) && !is_loopback_ws_url(&self.ws_url) {
            return None;
        }
        if !is_loopback_http_url(&self.base_url) {
            return Some(self.default_trade_ws_url().to_string());
        }
        None
    }

    fn emit_warning(&self, msg: String) {
        if let Some(tx) = &self.event_tx {
            let _ = tx.try_send(BrokerEvent::Warning(msg));
        }
    }

    fn stop_background_tasks(&mut self) {
        if let Some(tx) = self.ws_stop_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(h) = self.ws_task.take() {
            h.abort();
        }
        if let Some(h) = self.trade_ws_task.take() {
            h.abort();
        }
        if let Some(h) = self.keepalive_task.take() {
            h.abort();
        }
        self.ws_order.mark_disconnected("Binance WS tasks stopped");
    }

    fn order_path(&self) -> &'static str {
        if self.is_futures {
            "/fapi/v1/order"
        } else {
            "/api/v3/order"
        }
    }

    fn open_orders_path(&self) -> &'static str {
        if self.is_futures {
            "/fapi/v1/openOrders"
        } else {
            "/api/v3/openOrders"
        }
    }

    fn trades_path(&self) -> &'static str {
        if self.is_futures {
            "/fapi/v1/userTrades"
        } else {
            "/api/v3/myTrades"
        }
    }

    fn account_path(&self) -> &'static str {
        if self.is_futures {
            "/fapi/v2/account"
        } else {
            "/api/v3/account"
        }
    }

    fn listen_key_path(&self) -> &'static str {
        if self.is_futures {
            "/fapi/v1/listenKey"
        } else {
            "/api/v3/userDataStream"
        }
    }

    async fn signed_request(
        &self,
        method: &str,
        path: &str,
        params: &[(String, String)],
    ) -> Result<Value> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Live trading on {} is not armed", self.venue.label());
        }
        let query = encode_query(params);
        let sig = sign_binance_query(&query, &self.creds.api_secret);
        let full_query = if query.is_empty() {
            format!("signature={sig}")
        } else {
            format!("{query}&signature={sig}")
        };
        let url = format!("{}{}?{}", self.base_url, path, full_query);
        let headers = [("X-MBX-APIKEY", self.creds.api_key.as_str())];
        let resp = http_request_with_retry(
            self.venue.provider_id(),
            method,
            &url,
            &headers,
            None,
            Some(Duration::from_secs(10)),
            2,
        )
        .await?;
        let parsed: Value = serde_json::from_slice(&resp.body)
            .unwrap_or_else(|_| serde_json::json!({ "msg": resp.text_lossy() }));
        if !resp.is_success() {
            let msg = parsed
                .get("msg")
                .and_then(|m| m.as_str())
                .unwrap_or("Binance API request failed");
            bail!(
                "Binance {} HTTP {}: {}",
                self.venue.label(),
                resp.status,
                msg
            );
        }
        Ok(parsed)
    }

    async fn fetch_account(&self) -> Result<BrokerAccountSnapshot> {
        let params = vec![("timestamp".to_string(), timestamp_ms().to_string())];
        let val = self
            .signed_request("GET", self.account_path(), &params)
            .await?;
        let mut cash = 0.0;
        let mut equity = 0.0;
        let mut positions = BTreeMap::new();
        let mut cash_balances = BTreeMap::new();

        if self.is_futures {
            cash = val
                .get("availableBalance")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            equity = val
                .get("totalMarginBalance")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(cash);
            cash_balances.insert("USDT".to_string(), cash);
            if let Some(arr) = val.get("positions").and_then(|x| x.as_array()) {
                for p in arr {
                    let qty: f64 = p
                        .get("positionAmt")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    if qty.abs() <= 1e-12 {
                        continue;
                    }
                    let sym = p
                        .get("symbol")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_uppercase();
                    let entry: f64 = p
                        .get("entryPrice")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    let upnl: f64 = p
                        .get("unrealizedProfit")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    positions.insert(
                        sym.clone(),
                        Position {
                            symbol: sym,
                            quantity: qty,
                            avg_cost: entry,
                            market_price: entry,
                            market_value: qty * entry,
                            unrealized_pnl: upnl,
                            realized_pnl: 0.0,
                        },
                    );
                }
            }
        } else if let Some(balances) = val.get("balances").and_then(|x| x.as_array()) {
            for b in balances {
                let asset = b.get("asset").and_then(|x| x.as_str()).unwrap_or("");
                let free: f64 = b
                    .get("free")
                    .and_then(|x| x.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let locked: f64 = b
                    .get("locked")
                    .and_then(|x| x.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                let total = free + locked;
                if matches!(asset, "USDT" | "USDC" | "USD" | "FDUSD") {
                    cash += free;
                    equity += total;
                    if free.abs() > 1e-12 {
                        *cash_balances.entry(asset.to_string()).or_insert(0.0) += free;
                    }
                } else if total > 1e-12 {
                    let sym = format!("{asset}USDT");
                    positions.insert(
                        sym.clone(),
                        Position {
                            symbol: sym,
                            quantity: total,
                            avg_cost: 0.0,
                            market_price: 0.0,
                            market_value: 0.0,
                            unrealized_pnl: 0.0,
                            realized_pnl: 0.0,
                        },
                    );
                }
            }
        }
        if cash_balances.is_empty() && cash.abs() > 1e-12 {
            cash_balances.insert("USDT".to_string(), cash);
        }
        let mode_tag = if self.venue.is_live() {
            "LIVE"
        } else {
            "TESTNET"
        };
        let acct_id = format!(
            "{}-{mode_tag}",
            if self.is_futures {
                "BINANCE-USDM"
            } else {
                "BINANCE-SPOT"
            }
        );
        Ok(BrokerAccountSnapshot {
            account_id: acct_id,
            currency: "USDT".to_string(),
            cash,
            equity,
            buying_power: Some(cash),
            positions,
            cash_balances,
        })
    }

    async fn create_listen_key(&mut self) {
        let url = format!("{}{}", self.base_url, self.listen_key_path());
        let headers = [("X-MBX-APIKEY", self.creds.api_key.as_str())];
        if let Ok(resp) = http_request_with_retry(
            self.venue.provider_id(),
            "POST",
            &url,
            &headers,
            None,
            Some(Duration::from_secs(5)),
            1,
        )
        .await
        {
            if resp.is_success() {
                if let Ok(val) = serde_json::from_slice::<Value>(&resp.body) {
                    self.listen_key = val
                        .get("listenKey")
                        .and_then(|x| x.as_str())
                        .map(ToString::to_string);
                }
            }
        }
    }

    async fn ws_or_rest_signed(
        &self,
        ws_method: &str,
        rest_method: &str,
        rest_path: &str,
        params: &[(String, String)],
    ) -> Result<Value> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Live trading on {} is not armed", self.venue.label());
        }
        if self.ws_order.is_ready() {
            let mut sorted: Vec<(String, String)> = params.to_vec();
            sorted.push(("apiKey".to_string(), self.creds.api_key.clone()));
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            let canonical_qs = encode_query(&sorted);
            let sig = sign_binance_query(&canonical_qs, &self.creds.api_secret);
            let mut ws_params = serde_json::Map::with_capacity(sorted.len() + 1);
            for (k, v) in sorted {
                ws_params.insert(k, Value::String(v));
            }
            ws_params.insert("signature".to_string(), Value::String(sig));
            let req_id = self.ws_order.next_string_id("bnws");
            let frame = json!({
                "id": req_id,
                "method": ws_method,
                "params": Value::Object(ws_params),
            });
            match self.ws_order.request_json(req_id, frame).await {
                Ok(val) => {
                    return Ok(val.get("result").cloned().unwrap_or(val));
                }
                Err(WsRpcError::Rejected(msg)) => bail!("{msg}"),
                Err(WsRpcError::Transport(_)) => {
                    self.ws_order.record_rest_fallback();
                }
            }
        }
        self.signed_request(rest_method, rest_path, params).await
    }

    fn spawn_trade_ws_api(&mut self, mut stop_rx: tokio::sync::watch::Receiver<bool>) {
        let Some(trade_url) = self.resolve_trade_ws_url() else {
            return;
        };
        let ws_order = self.ws_order.clone();
        let dms_secs = self.cancel_on_disconnect_timeout_secs;
        let is_futures = self.is_futures;
        let api_key = self.creds.api_key.clone();
        let api_secret = self.creds.api_secret.clone();
        self.trade_ws_task = Some(tokio::spawn(async move {
            use futures_util::{SinkExt, StreamExt};
            use tokio_tungstenite::tungstenite::Message;

            let mut backoff = Duration::from_millis(250);
            loop {
                if *stop_rx.borrow() {
                    break;
                }
                if let Ok((ws_stream, _)) = tokio_tungstenite::connect_async(&trade_url).await {
                    backoff = Duration::from_millis(250);
                    let (mut write, mut read) = ws_stream.split();
                    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<String>(256);
                    ws_order.attach_outbound(out_tx);
                    ws_order.mark_ready();
                    if let Some(secs) = dms_secs.filter(|&s| s > 0) {
                        let ts_str = timestamp_ms().to_string();
                        let cd_ms = (secs.saturating_mul(1_000)).to_string();
                        let qs = encode_query(&[
                            ("apiKey".to_string(), api_key.clone()),
                            ("countdownTime".to_string(), cd_ms.clone()),
                            ("timestamp".to_string(), ts_str.clone()),
                        ]);
                        let sig = sign_binance_query(&qs, &api_secret);
                        let dms_frame = json!({
                            "id": "bn-dms-init",
                            "method": if is_futures { "order.countdownCancelAll" } else { "session.cancelOnDisconnect" },
                            "params": {
                                "apiKey": api_key,
                                "countdownTime": cd_ms,
                                "timestamp": ts_str,
                                "signature": sig,
                            }
                        });
                        let _ = write
                            .send(Message::Text(dms_frame.to_string().into()))
                            .await;
                        ws_order.set_dms_armed(true);
                    }
                    let mut ping_iv = tokio::time::interval(Duration::from_secs(20));
                    ping_iv.tick().await;
                    loop {
                        tokio::select! {
                            _ = stop_rx.changed() => {
                                if *stop_rx.borrow() {
                                    ws_order.mark_disconnected("Binance WS-API stopped");
                                    return;
                                }
                            }
                            _ = ping_iv.tick() => {
                                if write.send(Message::Ping(Vec::new().into())).await.is_err() {
                                    break;
                                }
                            }
                            Some(out_txt) = out_rx.recv() => {
                                if write.send(Message::Text(out_txt.into())).await.is_err() {
                                    break;
                                }
                            }
                            msg = read.next() => {
                                match msg {
                                    Some(Ok(Message::Text(txt))) => {
                                        if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                            if val.get("id").and_then(|x| x.as_str()) == Some("bn-dms-init") {
                                                ws_order.set_dms_armed(true);
                                                continue;
                                            }
                                            let _ = ws_order.try_resolve_response(&val);
                                        }
                                    }
                                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                    ws_order.mark_disconnected("Binance WS-API closed");
                }
                tokio::select! {
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }));
    }

    fn spawn_user_stream_and_keepalive(&mut self) {
        self.stop_background_tasks();
        let (ev_tx, ev_rx) = tokio::sync::mpsc::channel::<BrokerEvent>(256);
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        self.event_tx = Some(ev_tx.clone());
        self.event_rx = Some(ev_rx);
        self.ws_stop_tx = Some(stop_tx);
        self.spawn_trade_ws_api(stop_rx.clone());

        let Some(listen_key) = self.listen_key.clone() else {
            return;
        };
        if is_loopback_http_url(&self.base_url) && !is_loopback_ws_url(&self.ws_url) {
            return;
        }

        // 1. Background PUT listenKey keepalive task (25-minute default)
        let ka_base = self.base_url.clone();
        let ka_path = self.listen_key_path().to_string();
        let ka_key = self.creds.api_key.clone();
        let ka_lk = listen_key.clone();
        let ka_interval = self.keepalive_interval;
        let ka_tx = ev_tx.clone();
        let mut ka_stop = stop_rx.clone();
        let venue_label = self.venue.label().to_string();
        let venue_key = self.venue.provider_id().to_string();
        self.keepalive_task = Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(ka_interval);
            ticker.tick().await; // skip immediate first tick
            loop {
                tokio::select! {
                    _ = ka_stop.changed() => {
                        if *ka_stop.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let url = format!("{ka_base}{ka_path}?listenKey={ka_lk}");
                        let headers = [("X-MBX-APIKEY", ka_key.as_str())];
                        match http_request_with_retry(&venue_key, "PUT", &url, &headers, None, Some(Duration::from_secs(10)), 1).await {
                            Ok(resp) if resp.is_success() => {}
                            Ok(resp) => {
                                let _ = ka_tx.try_send(BrokerEvent::Warning(format!(
                                    "{venue_label} listenKey keepalive failed HTTP {}: {}",
                                    resp.status,
                                    resp.text_lossy()
                                )));
                            }
                            Err(err) => {
                                let _ = ka_tx.try_send(BrokerEvent::Warning(format!(
                                    "{venue_label} listenKey keepalive error: {err}"
                                )));
                            }
                        }
                    }
                }
            }
        }));

        // 2. Private User Data WebSocket reader with exponential-backoff reconnect
        let ws_endpoint = format!("{}/{listen_key}", self.ws_url.trim_end_matches('/'));
        let ws_label = self.venue.label().to_string();
        let mut ws_stop = stop_rx;
        self.ws_task = Some(tokio::spawn(async move {
            use futures_util::StreamExt;
            use tokio_tungstenite::tungstenite::Message;

            let mut backoff = Duration::from_millis(250);
            loop {
                if *ws_stop.borrow() {
                    break;
                }
                match tokio_tungstenite::connect_async(&ws_endpoint).await {
                    Ok((ws_stream, _)) => {
                        backoff = Duration::from_millis(250);
                        let (_, mut read) = ws_stream.split();
                        loop {
                            tokio::select! {
                                _ = ws_stop.changed() => {
                                    if *ws_stop.borrow() {
                                        return;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(txt))) => {
                                            if let Some(ev) = parse_binance_user_stream_event(&txt) {
                                                let _ = ev_tx.send(ev).await;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | None => {
                                            if !*ws_stop.borrow() {
                                                let _ = ev_tx.try_send(BrokerEvent::Disconnected(format!(
                                                    "{ws_label} user-data stream closed"
                                                )));
                                            }
                                            break;
                                        }
                                        Some(Err(err)) => {
                                            if !*ws_stop.borrow() {
                                                let _ = ev_tx.try_send(BrokerEvent::Warning(format!(
                                                    "{ws_label} user-data stream error: {err}"
                                                )));
                                            }
                                            break;
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        if !*ws_stop.borrow() {
                            let _ = ev_tx.try_send(BrokerEvent::Warning(format!(
                                "{ws_label} user-data WS connect failed: {err}"
                            )));
                        }
                    }
                }
                tokio::select! {
                    _ = ws_stop.changed() => {
                        if *ws_stop.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }));
    }

    fn parse_order_response(&self, req: &OrderRequest, cid: &str, val: &Value) -> Order {
        let ts_ns = now_ns();
        let ex_id = val
            .get("orderId")
            .map(|x| x.to_string().trim_matches('"').to_string())
            .unwrap_or_else(|| cid.to_string());
        let prefix = if self.is_futures { "bf" } else { "bn" };
        let filled = val
            .get("executedQty")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let avg_px = val
            .get("avgPrice")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let status = val
            .get("status")
            .and_then(|x| x.as_str())
            .map(map_binance_status)
            .unwrap_or(OrderStatus::Accepted);

        Order {
            id: format!("{prefix}-{ex_id}"),
            client_order_id: cid.to_string(),
            symbol: req.symbol.to_uppercase(),
            side: req.side,
            order_type: req.order_type,
            quantity: req.quantity,
            filled_qty: filled,
            avg_fill_price: avg_px,
            limit_price: req.limit_price,
            stop_price: req.stop_price,
            trailing_amount: req.trailing_amount,
            trailing_pct: req.trailing_pct,
            take_profit: req.take_profit,
            stop_loss: req.stop_loss,
            oco_group: req.oco_group.clone(),
            time_in_force: req.time_in_force,
            post_only: req.post_only,
            queue_ahead_qty: 0.0,
            effective_ts_ns: ts_ns,
            pending_cancel_ts_ns: None,
            parent_algo_id: req.parent_algo_id.clone(),
            extended_hours: req.extended_hours,
            status,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: ts_ns,
            updated_ts_ns: ts_ns,
            reject_reason: None,
            tag: req.tag.clone(),
        }
    }

    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        let acct = self.fetch_account().await?;
        for sym in acct.positions.keys() {
            self.tracked_symbols.insert(sym.to_uppercase());
        }
        self.account_id = Some(acct.account_id.clone());
        self.create_listen_key().await;
        self.spawn_user_stream_and_keepalive();
        self.connected = true;
        Ok(acct)
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.stop_background_tasks();
        self.event_rx = None;
        self.event_tx = None;
        self.listen_key = None;
        self.connected = false;
        Ok(())
    }

    async fn submit_futures_bracket_legs(
        &self,
        symbol: &str,
        exit_side: OrderSide,
        qty: f64,
        tp: Option<f64>,
        sl: Option<f64>,
        cid: &str,
    ) {
        let side = side_key(exit_side).to_string();
        if let Some(tp_px) = tp {
            let params = vec![
                ("symbol".to_string(), symbol.to_uppercase()),
                ("side".to_string(), side.clone()),
                ("type".to_string(), "TAKE_PROFIT_MARKET".to_string()),
                ("quantity".to_string(), fmt_num(qty)),
                ("stopPrice".to_string(), fmt_num(tp_px)),
                ("reduceOnly".to_string(), "true".to_string()),
                ("newClientOrderId".to_string(), format!("{cid}-tp")),
                ("timestamp".to_string(), timestamp_ms().to_string()),
            ];
            if let Err(err) = self
                .signed_request("POST", self.order_path(), &params)
                .await
            {
                self.emit_warning(format!(
                    "Binance Futures TP bracket leg rejected for {symbol} ({cid}): {err}"
                ));
            }
        }
        if let Some(sl_px) = sl {
            let params = vec![
                ("symbol".to_string(), symbol.to_uppercase()),
                ("side".to_string(), side),
                ("type".to_string(), "STOP_MARKET".to_string()),
                ("quantity".to_string(), fmt_num(qty)),
                ("stopPrice".to_string(), fmt_num(sl_px)),
                ("reduceOnly".to_string(), "true".to_string()),
                ("newClientOrderId".to_string(), format!("{cid}-sl")),
                ("timestamp".to_string(), timestamp_ms().to_string()),
            ];
            if let Err(err) = self
                .signed_request("POST", self.order_path(), &params)
                .await
            {
                self.emit_warning(format!(
                    "Binance Futures SL bracket leg rejected for {symbol} ({cid}): {err}"
                ));
            }
        }
    }

    async fn submit_spot_exit_bracket(&self, pending: &PendingBinanceBracket) {
        let exit_side_str = side_key(pending.exit_side).to_string();
        if let (Some(tp), Some(sl)) = (pending.take_profit, pending.stop_loss) {
            let params = vec![
                ("symbol".to_string(), pending.symbol.to_uppercase()),
                ("side".to_string(), exit_side_str),
                ("quantity".to_string(), fmt_num(pending.target_qty)),
                ("price".to_string(), fmt_num(tp)),
                ("stopPrice".to_string(), fmt_num(sl)),
                ("stopLimitPrice".to_string(), fmt_num(sl)),
                ("stopLimitTimeInForce".to_string(), "GTC".to_string()),
                (
                    "listClientOrderId".to_string(),
                    format!("{}-oco", pending.cid),
                ),
                ("timestamp".to_string(), timestamp_ms().to_string()),
            ];
            if let Err(err) = self
                .signed_request("POST", "/api/v3/orderList/oco", &params)
                .await
            {
                self.emit_warning(format!(
                    "Binance Spot OCO exit bracket rejected for {} ({}): {err}",
                    pending.symbol, pending.cid
                ));
            }
        } else if let Some(tp) = pending.take_profit {
            let mut tp_req = OrderRequest::simple(
                pending.symbol.clone(),
                pending.exit_side,
                OrderType::Limit,
                pending.target_qty,
            );
            tp_req.limit_price = Some(tp);
            let params = build_binance_order_params(
                &tp_req,
                false,
                timestamp_ms(),
                &format!("{}-tp", pending.cid),
            );
            if let Err(err) = self
                .signed_request("POST", self.order_path(), &params)
                .await
            {
                self.emit_warning(format!(
                    "Binance Spot TP exit rejected for {} ({}): {err}",
                    pending.symbol, pending.cid
                ));
            }
        } else if let Some(sl) = pending.stop_loss {
            let mut sl_req = OrderRequest::simple(
                pending.symbol.clone(),
                pending.exit_side,
                OrderType::Stop,
                pending.target_qty,
            );
            sl_req.stop_price = Some(sl);
            let params = build_binance_order_params(
                &sl_req,
                false,
                timestamp_ms(),
                &format!("{}-sl", pending.cid),
            );
            if let Err(err) = self
                .signed_request("POST", self.order_path(), &params)
                .await
            {
                self.emit_warning(format!(
                    "Binance Spot SL exit rejected for {} ({}): {err}",
                    pending.symbol, pending.cid
                ));
            }
        }
    }

    async fn dispatch_pending_bracket(&self, pending: &PendingBinanceBracket) {
        if pending.is_futures {
            self.submit_futures_bracket_legs(
                &pending.symbol,
                pending.exit_side,
                pending.target_qty,
                pending.take_profit,
                pending.stop_loss,
                &pending.cid,
            )
            .await;
        } else {
            self.submit_spot_exit_bracket(pending).await;
        }
    }

    async fn maybe_trigger_pending_bracket(&mut self, ev: &BrokerEvent) {
        if self.pending_brackets.is_empty() {
            return;
        }
        let trigger_id = match ev {
            BrokerEvent::Fill(f) => {
                if let Some(pb) = self.pending_brackets.get_mut(&f.order_id) {
                    if pb.seen_fill_ids.insert(f.fill_id.clone()) {
                        pb.filled_qty += f.quantity;
                    }
                    (pb.filled_qty + 1e-12 >= pb.target_qty).then(|| f.order_id.clone())
                } else {
                    None
                }
            }
            BrokerEvent::OrderUpdate(o) if o.status == OrderStatus::Filled => self
                .pending_brackets
                .contains_key(&o.id)
                .then(|| o.id.clone()),
            BrokerEvent::OrderUpdate(o)
                if matches!(o.status, OrderStatus::Cancelled | OrderStatus::RiskRejected) =>
            {
                self.pending_brackets.remove(&o.id);
                None
            }
            _ => None,
        };
        if let Some(oid) = trigger_id {
            if let Some(pending) = self.pending_brackets.remove(&oid) {
                self.dispatch_pending_bracket(&pending).await;
            }
        }
    }

    async fn submit_order(&mut self, req: &OrderRequest) -> Result<Order> {
        self.seq += 1;
        let sym_u = req.symbol.to_uppercase();
        self.tracked_symbols.insert(sym_u.clone());
        let cid = req
            .client_order_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("ql-{}-{}", timestamp_ms(), self.seq));
        let params = build_binance_order_params(req, self.is_futures, timestamp_ms(), &cid);
        let val = self
            .ws_or_rest_signed("order.place", "POST", self.order_path(), &params)
            .await?;
        let ord = self.parse_order_response(req, &cid, &val);
        if ord.status.is_open() {
            self.open_orders.insert(ord.id.clone(), ord.clone());
        }

        // Attach bracket TP/SL safely across both Spot and USD-M Futures:
        // Only submit exit legs immediately when the parent entry is already `Filled`;
        // otherwise defer until `poll_event()` or `reconcile()` confirms full fill.
        if req.take_profit.is_some() || req.stop_loss.is_some() {
            let exit_side = match req.side {
                OrderSide::Buy => OrderSide::Sell,
                OrderSide::Sell => OrderSide::Buy,
            };
            let pending = PendingBinanceBracket {
                is_futures: self.is_futures,
                symbol: sym_u,
                exit_side,
                target_qty: req.quantity,
                filled_qty: ord.filled_qty,
                seen_fill_ids: std::collections::HashSet::new(),
                take_profit: req.take_profit,
                stop_loss: req.stop_loss,
                cid,
            };
            if ord.status == OrderStatus::Filled {
                self.dispatch_pending_bracket(&pending).await;
            } else {
                self.pending_brackets.insert(ord.id.clone(), pending);
            }
        }
        Ok(ord)
    }

    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
        let existing = self
            .open_orders
            .get(order_id)
            .cloned()
            .ok_or_else(|| anyhow!("Unknown open Binance order '{order_id}' for amend"))?;
        let sym_u = existing.symbol.to_uppercase();
        let target_px = new_limit_price.or(existing.limit_price);
        let target_qty = new_quantity.unwrap_or(existing.quantity);
        let clean_id = strip_binance_prefix(order_id).to_string();
        self.seq += 1;
        let cid = format!("ql-a-{}-{}", timestamp_ms(), self.seq);
        let mut req = OrderRequest::simple(
            sym_u.clone(),
            existing.side,
            existing.order_type,
            target_qty,
        );
        req.limit_price = target_px;
        req.post_only = existing.post_only;
        req.time_in_force = existing.time_in_force;
        req.tag = existing.tag.clone();

        let val = if self.is_futures {
            let mut params = vec![
                ("symbol".to_string(), sym_u.clone()),
                ("orderId".to_string(), clean_id),
                ("side".to_string(), side_key(existing.side).to_string()),
                ("quantity".to_string(), fmt_num(target_qty)),
                ("timestamp".to_string(), timestamp_ms().to_string()),
            ];
            if let Some(px) = target_px {
                params.push(("price".to_string(), fmt_num(px)));
            }
            self.ws_or_rest_signed("order.modify", "PUT", "/fapi/v1/order", &params)
                .await?
        } else {
            let mut params = build_binance_order_params(&req, false, timestamp_ms(), &cid);
            params.push((
                "cancelReplaceMode".to_string(),
                "STOP_ON_FAILURE".to_string(),
            ));
            params.push(("cancelOrderId".to_string(), clean_id));
            let resp = self
                .ws_or_rest_signed(
                    "order.cancelReplace",
                    "POST",
                    "/api/v3/order/cancelReplace",
                    &params,
                )
                .await?;
            resp.get("newOrderResponse").cloned().unwrap_or(resp)
        };

        let ord = self.parse_order_response(&req, &cid, &val);
        if ord.id != order_id {
            self.open_orders.remove(order_id);
        }
        if ord.status.is_open() {
            self.open_orders.insert(ord.id.clone(), ord.clone());
        } else {
            self.open_orders.remove(&ord.id);
        }
        for v in self.active_quotes.values_mut() {
            if v == order_id {
                *v = ord.id.clone();
            }
        }
        Ok(ord)
    }

    async fn replace_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        tag: &str,
    ) -> Result<Vec<Order>> {
        let sym_u = symbol.to_uppercase();
        self.tracked_symbols.insert(sym_u.clone());
        let mut placed = Vec::new();
        let bid_target = bid_price.filter(|p| *p > 0.0 && bid_size > 0.0);
        let ask_target = ask_price.filter(|p| *p > 0.0 && ask_size > 0.0);

        let bid_key = (sym_u.clone(), "BUY", tag.to_string());
        let ask_key = (sym_u.clone(), "SELL", tag.to_string());
        let existing_bid = self.active_quotes.get(&bid_key).cloned();
        let existing_ask = self.active_quotes.get(&ask_key).cloned();

        // Cancel sides that are being pulled
        if bid_target.is_none() {
            if let Some(old_id) = existing_bid.as_deref() {
                let _ = self.cancel_order(old_id).await;
                self.active_quotes.remove(&bid_key);
            }
        }
        if ask_target.is_none() {
            if let Some(old_id) = existing_ask.as_deref() {
                let _ = self.cancel_order(old_id).await;
                self.active_quotes.remove(&ask_key);
            }
        }

        // Futures batch-create path when placing two fresh quotes simultaneously
        if let (true, None, None, Some(bp), Some(ap)) = (
            self.is_futures,
            existing_bid.as_ref(),
            existing_ask.as_ref(),
            bid_target,
            ask_target,
        ) {
            self.seq += 1;
            let bid_cid = format!("ql-q-{}-b", self.seq);
            self.seq += 1;
            let ask_cid = format!("ql-q-{}-a", self.seq);
            let batch = serde_json::json!([
                {
                    "symbol": sym_u,
                    "side": "BUY",
                    "type": "LIMIT",
                    "timeInForce": "GTX",
                    "quantity": fmt_num(bid_size),
                    "price": fmt_num(bp),
                    "newClientOrderId": bid_cid,
                },
                {
                    "symbol": sym_u,
                    "side": "SELL",
                    "type": "LIMIT",
                    "timeInForce": "GTX",
                    "quantity": fmt_num(ask_size),
                    "price": fmt_num(ap),
                    "newClientOrderId": ask_cid,
                }
            ]);
            let params = vec![
                (
                    "batchOrders".to_string(),
                    url_encode_value(&batch.to_string()),
                ),
                ("timestamp".to_string(), timestamp_ms().to_string()),
            ];
            let val = self
                .signed_request("POST", "/fapi/v1/batchOrders", &params)
                .await?;
            if let Some(arr) = val.as_array() {
                for (idx, item) in arr.iter().enumerate() {
                    let (side, px, sz, cid, qkey) = if idx == 0 {
                        (
                            OrderSide::Buy,
                            bp,
                            bid_size,
                            bid_cid.as_str(),
                            bid_key.clone(),
                        )
                    } else {
                        (
                            OrderSide::Sell,
                            ap,
                            ask_size,
                            ask_cid.as_str(),
                            ask_key.clone(),
                        )
                    };
                    let mut req = OrderRequest::simple(sym_u.clone(), side, OrderType::Limit, sz);
                    req.limit_price = Some(px);
                    req.post_only = true;
                    req.tag = tag.to_string();
                    let ord = self.parse_order_response(&req, cid, item);
                    if ord.status.is_open() {
                        self.open_orders.insert(ord.id.clone(), ord.clone());
                    }
                    self.active_quotes.insert(qkey, ord.id.clone());
                    placed.push(ord);
                }
                return Ok(placed);
            }
        }

        for (side, target_px, sz, existing_id, qkey) in [
            (OrderSide::Buy, bid_target, bid_size, existing_bid, bid_key),
            (OrderSide::Sell, ask_target, ask_size, existing_ask, ask_key),
        ] {
            let Some(px) = target_px else {
                continue;
            };
            let mut req = OrderRequest::simple(sym_u.clone(), side, OrderType::Limit, sz);
            req.limit_price = Some(px);
            req.post_only = true;
            req.tag = tag.to_string();

            if let Some(old_id) = existing_id {
                let clean_id = strip_binance_prefix(&old_id).to_string();
                self.seq += 1;
                let cid = format!("ql-q-{}-{}", timestamp_ms(), self.seq);
                if self.is_futures {
                    let params = vec![
                        ("symbol".to_string(), sym_u.clone()),
                        ("orderId".to_string(), clean_id),
                        ("side".to_string(), side_key(side).to_string()),
                        ("quantity".to_string(), fmt_num(sz)),
                        ("price".to_string(), fmt_num(px)),
                        ("timestamp".to_string(), timestamp_ms().to_string()),
                    ];
                    match self.signed_request("PUT", "/fapi/v1/order", &params).await {
                        Ok(val) => {
                            let ord = self.parse_order_response(&req, &cid, &val);
                            self.open_orders.remove(&old_id);
                            if ord.status.is_open() {
                                self.open_orders.insert(ord.id.clone(), ord.clone());
                            }
                            self.active_quotes.insert(qkey, ord.id.clone());
                            placed.push(ord);
                            continue;
                        }
                        Err(err) => {
                            self.emit_warning(format!(
                                "Binance Futures PUT amend failed for {old_id}, falling back to submit: {err}"
                            ));
                        }
                    }
                } else {
                    let mut params = build_binance_order_params(&req, false, timestamp_ms(), &cid);
                    params.push(("cancelReplaceMode".to_string(), "ALLOW_FAILURE".to_string()));
                    params.push(("cancelOrderId".to_string(), clean_id));
                    match self
                        .signed_request("POST", "/api/v3/order/cancelReplace", &params)
                        .await
                    {
                        Ok(val) => {
                            let new_val = val.get("newOrderResponse").unwrap_or(&val);
                            let ord = self.parse_order_response(&req, &cid, new_val);
                            self.open_orders.remove(&old_id);
                            if ord.status.is_open() {
                                self.open_orders.insert(ord.id.clone(), ord.clone());
                            }
                            self.active_quotes.insert(qkey, ord.id.clone());
                            placed.push(ord);
                            continue;
                        }
                        Err(err) => {
                            self.emit_warning(format!(
                                "Binance Spot cancelReplace failed for {old_id}, falling back to submit: {err}"
                            ));
                        }
                    }
                }
            }

            let ord = self.submit_order(&req).await?;
            self.active_quotes.insert(qkey, ord.id.clone());
            placed.push(ord);
        }
        Ok(placed)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let clean_id = strip_binance_prefix(order_id);
        let sym = self
            .open_orders
            .get(order_id)
            .map(|o| o.symbol.clone())
            .ok_or_else(|| anyhow!("Unknown order '{order_id}' for cancel symbol lookup"))?;
        let params = vec![
            ("symbol".to_string(), sym),
            ("orderId".to_string(), clean_id.to_string()),
            ("timestamp".to_string(), timestamp_ms().to_string()),
        ];
        self.ws_or_rest_signed("order.cancel", "DELETE", self.order_path(), &params)
            .await?;
        if let Some(o) = self.open_orders.get_mut(order_id) {
            o.status = OrderStatus::Cancelled;
            o.updated_ts_ns = now_ns();
        }
        self.active_quotes.retain(|_, v| v != order_id);
        self.pending_brackets.remove(order_id);
        Ok(())
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        let mut cancelled = 0usize;
        if let Some(sym) = symbol {
            let params = vec![
                ("symbol".to_string(), sym.to_uppercase()),
                ("timestamp".to_string(), timestamp_ms().to_string()),
            ];
            let res = self
                .signed_request("DELETE", self.open_orders_path(), &params)
                .await?;
            cancelled += res.as_array().map(Vec::len).unwrap_or(1);
            let sym_u = sym.to_uppercase();
            self.open_orders.retain(|_, o| o.symbol != sym_u);
            self.active_quotes.retain(|(s, _, _), _| s != &sym_u);
            self.pending_brackets.retain(|_, pb| pb.symbol != sym_u);
        } else {
            let syms: Vec<String> = self
                .open_orders
                .values()
                .map(|o| o.symbol.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            for s in syms {
                let params = vec![
                    ("symbol".to_string(), s),
                    ("timestamp".to_string(), timestamp_ms().to_string()),
                ];
                if self
                    .signed_request("DELETE", self.open_orders_path(), &params)
                    .await
                    .is_ok()
                {
                    cancelled += 1;
                }
            }
            self.open_orders.clear();
            self.active_quotes.clear();
            self.pending_brackets.clear();
        }
        Ok(cancelled)
    }

    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        let _ = self.cancel_all(symbol).await;
        let acct = self.fetch_account().await?;
        let filter = symbol.map(|s| s.to_uppercase());
        let mut out = Vec::new();
        for (sym, pos) in acct.positions {
            if pos.quantity.abs() <= 1e-12 {
                continue;
            }
            if let Some(ref f) = filter {
                if &sym != f {
                    continue;
                }
            }
            let side = if pos.quantity > 0.0 {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let mut req = OrderRequest::simple(sym, side, OrderType::Market, pos.quantity.abs());
            req.tag = "flatten".into();
            out.push(self.submit_order(&req).await?);
        }
        Ok(out)
    }

    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        let acct = self.fetch_account().await?;
        let params = vec![("timestamp".to_string(), timestamp_ms().to_string())];
        let val = self
            .signed_request("GET", self.open_orders_path(), &params)
            .await?;
        let mut open = Vec::new();
        if let Some(arr) = val.as_array() {
            for item in arr {
                let sym = item
                    .get("symbol")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_uppercase();
                if !sym.is_empty() {
                    self.tracked_symbols.insert(sym.clone());
                }
                let side = if item.get("side").and_then(|x| x.as_str()) == Some("SELL") {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                let req = OrderRequest::simple(
                    sym,
                    side,
                    OrderType::Limit,
                    item.get("origQty")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0),
                );
                let cid = item
                    .get("clientOrderId")
                    .and_then(|x| x.as_str())
                    .unwrap_or("");
                let ord = self.parse_order_response(&req, cid, item);
                self.open_orders.insert(ord.id.clone(), ord.clone());
                open.push(ord);
            }
        }
        for sym in acct.positions.keys() {
            if !sym.is_empty() {
                self.tracked_symbols.insert(sym.to_uppercase());
            }
        }
        let mut query_syms: std::collections::BTreeSet<String> = self.tracked_symbols.clone();
        for pb in self.pending_brackets.values() {
            query_syms.insert(pb.symbol.clone());
        }
        let mut recent_fills = Vec::new();
        let mut seen_trade_ids = std::collections::HashSet::new();
        let mut warnings = Vec::new();
        for sym in query_syms {
            let tparams = vec![
                ("symbol".to_string(), sym.clone()),
                ("limit".to_string(), "50".to_string()),
                ("timestamp".to_string(), timestamp_ms().to_string()),
            ];
            match self
                .signed_request("GET", self.trades_path(), &tparams)
                .await
            {
                Ok(tval) => {
                    if let Some(arr) = tval.as_array() {
                        for item in arr {
                            if let Some(f) = parse_binance_rest_trade(self.is_futures, item, &sym) {
                                if seen_trade_ids.insert(f.fill_id.clone()) {
                                    recent_fills.push(f);
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    warnings.push(format!(
                        "Binance {} trade reconcile failed for {sym}: {err}",
                        self.venue.label()
                    ));
                }
            }
        }
        recent_fills.sort_by_key(|f| f.ts_ns);
        for fill in &recent_fills {
            let ev = BrokerEvent::Fill(fill.clone());
            self.maybe_trigger_pending_bracket(&ev).await;
        }
        Ok(BrokerReconciliation {
            account: acct,
            open_orders: open,
            recent_fills,
            warnings,
        })
    }

    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        let ev = crate::brokers::poll_event_from_rx(&mut self.event_rx, wait).await;
        if let Some(ref e) = ev {
            self.maybe_trigger_pending_bracket(e).await;
        }
        Ok(ev)
    }

    fn export_deferred_brackets(&self) -> BTreeMap<String, Value> {
        self.pending_brackets
            .iter()
            .filter_map(|(k, v)| serde_json::to_value(v).ok().map(|val| (k.clone(), val)))
            .collect()
    }

    fn restore_deferred_brackets(&mut self, brackets: &BTreeMap<String, Value>) -> Result<()> {
        for (oid, val) in brackets {
            let pb: PendingBinanceBracket = serde_json::from_value(val.clone())?;
            self.tracked_symbols.insert(pb.symbol.to_uppercase());
            self.pending_brackets.insert(oid.clone(), pb);
        }
        Ok(())
    }
}

pub struct BinanceSpotAdapter {
    core: BinanceRestCore,
}

impl BinanceSpotAdapter {
    pub fn new(
        venue: ExecutionVenue,
        creds: BrokerCredentials,
        base_url: String,
        arm_live_trading: bool,
    ) -> Self {
        Self {
            core: BinanceRestCore::new(venue, false, creds, base_url, arm_live_trading),
        }
    }

    pub fn with_ws_url(mut self, ws_url: String) -> Self {
        self.core.ws_url = ws_url.trim_end_matches('/').to_string();
        self
    }

    pub fn with_keepalive_interval(mut self, interval: Duration) -> Self {
        self.core.keepalive_interval = interval.max(Duration::from_millis(50));
        self
    }

    pub fn with_trade_ws_url(mut self, trade_ws_url: String) -> Self {
        self.core.trade_ws_url = Some(trade_ws_url.trim_end_matches('/').to_string());
        self
    }

    pub fn with_cancel_on_disconnect(mut self, timeout_secs: Option<u64>) -> Self {
        self.core.cancel_on_disconnect_timeout_secs = timeout_secs;
        self
    }

    pub fn ws_order_channel(&self) -> &WsOrderChannel {
        &self.core.ws_order
    }
}

#[async_trait]
impl BrokerAdapter for BinanceSpotAdapter {
    fn venue(&self) -> ExecutionVenue {
        self.core.venue
    }
    fn capabilities(&self) -> BrokerCapabilities {
        spot_capabilities()
    }
    fn account_id(&self) -> Option<String> {
        self.core.account_id.clone()
    }
    fn endpoint(&self) -> String {
        self.core.base_url.clone()
    }
    fn is_connected(&self) -> bool {
        self.core.connected
    }
    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        self.core.connect().await
    }
    async fn disconnect(&mut self) -> Result<()> {
        self.core.disconnect().await
    }
    async fn subscribe_market_data(&mut self, _symbols: &[String], _depth_l2: bool) -> Result<()> {
        Ok(())
    }
    async fn submit_order(&mut self, req: &OrderRequest, _ref_price: f64) -> Result<Order> {
        self.core.submit_order(req).await
    }
    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
        self.core
            .amend_order(order_id, new_limit_price, new_quantity)
            .await
    }
    fn effective_taker_fee_bps(&self) -> f64 {
        10.0
    }
    fn effective_maker_fee_bps(&self) -> f64 {
        10.0
    }
    async fn replace_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        tag: &str,
    ) -> Result<Vec<Order>> {
        self.core
            .replace_quotes(symbol, bid_price, bid_size, ask_price, ask_size, tag)
            .await
    }
    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        self.core.cancel_order(order_id).await
    }
    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        self.core.cancel_all(symbol).await
    }
    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        self.core.flatten_all(symbol).await
    }
    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        self.core.reconcile().await
    }
    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        self.core.poll_event(wait).await
    }
    fn export_deferred_brackets(&self) -> BTreeMap<String, Value> {
        self.core.export_deferred_brackets()
    }
    fn restore_deferred_brackets(&mut self, brackets: &BTreeMap<String, Value>) -> Result<()> {
        self.core.restore_deferred_brackets(brackets)
    }
    fn order_transport_mode(&self) -> &'static str {
        self.core.ws_order.order_transport_mode()
    }
    fn ws_order_rtt_us(&self) -> f64 {
        self.core.ws_order.ewma_rtt_us()
    }
    fn set_cancel_on_disconnect(&mut self, timeout_secs: Option<u64>) {
        self.core.cancel_on_disconnect_timeout_secs = timeout_secs;
    }
}

pub struct BinanceUsdmFuturesAdapter {
    core: BinanceRestCore,
}

impl BinanceUsdmFuturesAdapter {
    pub fn new(
        venue: ExecutionVenue,
        creds: BrokerCredentials,
        base_url: String,
        arm_live_trading: bool,
    ) -> Self {
        Self {
            core: BinanceRestCore::new(venue, true, creds, base_url, arm_live_trading),
        }
    }

    pub fn with_ws_url(mut self, ws_url: String) -> Self {
        self.core.ws_url = ws_url.trim_end_matches('/').to_string();
        self
    }

    pub fn with_keepalive_interval(mut self, interval: Duration) -> Self {
        self.core.keepalive_interval = interval.max(Duration::from_millis(50));
        self
    }

    pub fn with_trade_ws_url(mut self, trade_ws_url: String) -> Self {
        self.core.trade_ws_url = Some(trade_ws_url.trim_end_matches('/').to_string());
        self
    }

    pub fn with_cancel_on_disconnect(mut self, timeout_secs: Option<u64>) -> Self {
        self.core.cancel_on_disconnect_timeout_secs = timeout_secs;
        self
    }

    pub fn ws_order_channel(&self) -> &WsOrderChannel {
        &self.core.ws_order
    }
}

#[async_trait]
impl BrokerAdapter for BinanceUsdmFuturesAdapter {
    fn venue(&self) -> ExecutionVenue {
        self.core.venue
    }
    fn capabilities(&self) -> BrokerCapabilities {
        futures_capabilities()
    }
    fn account_id(&self) -> Option<String> {
        self.core.account_id.clone()
    }
    fn endpoint(&self) -> String {
        self.core.base_url.clone()
    }
    fn is_connected(&self) -> bool {
        self.core.connected
    }
    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        self.core.connect().await
    }
    async fn disconnect(&mut self) -> Result<()> {
        self.core.disconnect().await
    }
    async fn subscribe_market_data(&mut self, _symbols: &[String], _depth_l2: bool) -> Result<()> {
        Ok(())
    }
    async fn submit_order(&mut self, req: &OrderRequest, _ref_price: f64) -> Result<Order> {
        self.core.submit_order(req).await
    }
    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
        self.core
            .amend_order(order_id, new_limit_price, new_quantity)
            .await
    }
    fn effective_taker_fee_bps(&self) -> f64 {
        5.0
    }
    fn effective_maker_fee_bps(&self) -> f64 {
        2.0
    }
    async fn replace_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        tag: &str,
    ) -> Result<Vec<Order>> {
        self.core
            .replace_quotes(symbol, bid_price, bid_size, ask_price, ask_size, tag)
            .await
    }
    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        self.core.cancel_order(order_id).await
    }
    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        self.core.cancel_all(symbol).await
    }
    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        self.core.flatten_all(symbol).await
    }
    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        self.core.reconcile().await
    }
    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        self.core.poll_event(wait).await
    }
    fn export_deferred_brackets(&self) -> BTreeMap<String, Value> {
        self.core.export_deferred_brackets()
    }
    fn restore_deferred_brackets(&mut self, brackets: &BTreeMap<String, Value>) -> Result<()> {
        self.core.restore_deferred_brackets(brackets)
    }
    fn order_transport_mode(&self) -> &'static str {
        self.core.ws_order.order_transport_mode()
    }
    fn ws_order_rtt_us(&self) -> f64 {
        self.core.ws_order.ewma_rtt_us()
    }
    fn set_cancel_on_disconnect(&mut self, timeout_secs: Option<u64>) {
        self.core.cancel_on_disconnect_timeout_secs = timeout_secs;
    }
}
