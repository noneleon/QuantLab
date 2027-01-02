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
const RECV_WINDOW: &str = "5000";

pub fn capabilities() -> BrokerCapabilities {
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

fn ts_ms() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().to_string())
        .unwrap_or_else(|_| "0".into())
}

fn ts_ms_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn map_bybit_status(raw: &str) -> OrderStatus {
    match raw {
        "New" | "Created" | "Untriggered" => OrderStatus::Accepted,
        "PartiallyFilled" | "PartiallyFilledCanceled" => OrderStatus::PartiallyFilled,
        "Filled" => OrderStatus::Filled,
        "Cancelled" | "Canceled" | "Deactivated" => OrderStatus::Cancelled,
        "Rejected" => OrderStatus::RiskRejected,
        _ => OrderStatus::PendingSubmit,
    }
}

fn side_key(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "Buy",
        OrderSide::Sell => "Sell",
    }
}

/// Infers Bybit V5 order `category`: `"option"` for crypto option contracts, otherwise `default_cat`.
pub fn infer_bybit_category<'a>(symbol: &str, default_cat: &'a str) -> &'a str {
    let up = symbol.trim().to_uppercase();
    if quantlab_core::parse_option_symbol(&up).is_some()
        || ((up.ends_with("-C") || up.ends_with("-P")) && up.matches('-').count() >= 3)
    {
        "option"
    } else {
        default_cat
    }
}

/// Computes Bybit V5 HMAC-SHA256 signature over `timestamp + api_key + recv_window + payload`.
pub fn sign_bybit_v5(timestamp: &str, api_key: &str, payload: &str, api_secret: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes()).expect("HMAC key");
    mac.update(format!("{timestamp}{api_key}{RECV_WINDOW}{payload}").as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Builds a signed Bybit V5 private WebSocket authentication message.
pub fn build_bybit_ws_auth_frame(creds: &BrokerCredentials, expires_ms: u64) -> Value {
    let mut mac = HmacSha256::new_from_slice(creds.api_secret.as_bytes()).expect("HMAC key");
    mac.update(format!("GET/realtime{expires_ms}").as_bytes());
    let sig = hex::encode(mac.finalize().into_bytes());
    json!({
        "op": "auth",
        "args": [creds.api_key, expires_ms, sig]
    })
}

fn parse_bybit_order_item(item: &Value) -> Option<Order> {
    let ex_id = item.get("orderId")?.as_str()?;
    let sym = item.get("symbol")?.as_str()?.to_uppercase();
    let side = if item.get("side").and_then(|x| x.as_str()) == Some("Sell") {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let ts_ns = item
        .get("updatedTime")
        .or_else(|| item.get("createdTime"))
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse::<i64>().ok())
        .map(|ms| ms.saturating_mul(1_000_000))
        .unwrap_or_else(now_ns);
    let otype = match item.get("orderType").and_then(|x| x.as_str()).unwrap_or("") {
        "Market" => OrderType::Market,
        _ => OrderType::Limit,
    };
    Some(Order {
        id: format!("byb-{ex_id}"),
        client_order_id: item
            .get("orderLinkId")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        symbol: sym,
        side,
        order_type: otype,
        quantity: item
            .get("qty")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        filled_qty: item
            .get("cumExecQty")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        avg_fill_price: item
            .get("avgPrice")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        limit_price: item
            .get("price")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        stop_price: item
            .get("triggerPrice")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        trailing_amount: None,
        trailing_pct: None,
        take_profit: item
            .get("takeProfit")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        stop_loss: item
            .get("stopLoss")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        oco_group: None,
        time_in_force: match item
            .get("timeInForce")
            .and_then(|x| x.as_str())
            .unwrap_or("GTC")
        {
            "IOC" => TimeInForce::Ioc,
            "FOK" => TimeInForce::Fok,
            _ => TimeInForce::Gtc,
        },
        post_only: item.get("timeInForce").and_then(|x| x.as_str()) == Some("PostOnly"),
        queue_ahead_qty: 0.0,
        effective_ts_ns: ts_ns,
        pending_cancel_ts_ns: None,
        parent_algo_id: None,
        extended_hours: false,
        status: map_bybit_status(
            item.get("orderStatus")
                .and_then(|x| x.as_str())
                .unwrap_or("New"),
        ),
        fee: item
            .get("cumExecFee")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        slippage: 0.0,
        created_ts_ns: ts_ns,
        updated_ts_ns: ts_ns,
        reject_reason: None,
        tag: String::new(),
    })
}

fn parse_bybit_exec_item(item: &Value) -> Option<Fill> {
    let exec_id = item.get("execId")?.as_str()?;
    let order_id = item
        .get("orderId")
        .and_then(|x| x.as_str())
        .unwrap_or("unknown");
    let sym = item.get("symbol")?.as_str()?.to_uppercase();
    let qty: f64 = item
        .get("execQty")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    if qty <= 0.0 {
        return None;
    }
    let price: f64 = item
        .get("execPrice")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    let side = if item.get("side").and_then(|x| x.as_str()) == Some("Sell") {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let ts_ns = item
        .get("execTime")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse::<i64>().ok())
        .map(|ms| ms.saturating_mul(1_000_000))
        .unwrap_or_else(now_ns);
    Some(Fill {
        fill_id: format!("byb-e-{exec_id}"),
        order_id: format!("byb-{order_id}"),
        symbol: sym,
        side,
        quantity: qty,
        price,
        fee: item
            .get("execFee")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        slippage: 0.0,
        ts_ns,
        realized_pnl: item
            .get("closedPnl")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        is_maker: item
            .get("isMaker")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
    })
}

/// Decodes a Bybit V5 private WebSocket JSON frame (`order` / `execution`) into normalized `BrokerEvent`s.
pub fn parse_bybit_ws_event(raw_json: &str) -> Vec<BrokerEvent> {
    let Ok(v) = serde_json::from_str::<Value>(raw_json) else {
        return Vec::new();
    };
    let topic = v.get("topic").and_then(|x| x.as_str()).unwrap_or("");
    let Some(arr) = v.get("data").and_then(|x| x.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    match topic {
        "order" => {
            for item in arr {
                if let Some(ord) = parse_bybit_order_item(item) {
                    out.push(BrokerEvent::OrderUpdate(ord));
                }
            }
        }
        "execution" => {
            for item in arr {
                if let Some(fill) = parse_bybit_exec_item(item) {
                    out.push(BrokerEvent::Fill(fill));
                }
            }
        }
        _ => {}
    }
    out
}

pub struct BybitAdapter {
    venue: ExecutionVenue,
    creds: BrokerCredentials,
    base_url: String,
    ws_url: String,
    trade_ws_url: Option<String>,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    open_orders: BTreeMap<String, Order>,
    active_quotes: BTreeMap<(String, &'static str, String), String>,
    event_rx: Option<tokio::sync::mpsc::Receiver<BrokerEvent>>,
    ws_stop_tx: Option<tokio::sync::watch::Sender<bool>>,
    ws_task: Option<tokio::task::JoinHandle<()>>,
    trade_ws_task: Option<tokio::task::JoinHandle<()>>,
    ws_order: WsOrderChannel,
    cancel_on_disconnect_timeout_secs: Option<u64>,
    category: &'static str,
}

impl Drop for BybitAdapter {
    fn drop(&mut self) {
        self.stop_ws_task();
    }
}

impl BybitAdapter {
    pub fn new(
        venue: ExecutionVenue,
        creds: BrokerCredentials,
        base_url: String,
        arm_live_trading: bool,
    ) -> Self {
        Self {
            venue,
            creds,
            base_url: base_url.trim_end_matches('/').to_string(),
            ws_url: venue.default_ws_url().to_string(),
            trade_ws_url: None,
            arm_live_trading,
            connected: false,
            account_id: None,
            open_orders: BTreeMap::new(),
            active_quotes: BTreeMap::new(),
            event_rx: None,
            ws_stop_tx: None,
            ws_task: None,
            trade_ws_task: None,
            ws_order: WsOrderChannel::default(),
            cancel_on_disconnect_timeout_secs: None,
            category: "linear",
        }
    }

    pub fn with_ws_url(mut self, ws_url: String) -> Self {
        self.ws_url = ws_url;
        self
    }

    pub fn with_trade_ws_url(mut self, trade_ws_url: String) -> Self {
        self.trade_ws_url = Some(trade_ws_url);
        self
    }

    pub fn with_cancel_on_disconnect(mut self, timeout_secs: Option<u64>) -> Self {
        self.cancel_on_disconnect_timeout_secs = timeout_secs;
        self
    }

    pub fn ws_order_channel(&self) -> &WsOrderChannel {
        &self.ws_order
    }

    fn stop_ws_task(&mut self) {
        if let Some(tx) = self.ws_stop_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(h) = self.ws_task.take() {
            h.abort();
        }
        if let Some(h) = self.trade_ws_task.take() {
            h.abort();
        }
        self.ws_order.mark_disconnected("Bybit WS tasks stopped");
    }

    async fn ws_or_rest_trade(
        &self,
        ws_op: &str,
        rest_path: &str,
        payload: Value,
    ) -> Result<Value> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Live trading on {} is not armed", self.venue.label());
        }
        if self.ws_order.is_ready() {
            let req_id = self.ws_order.next_string_id("byb");
            let frame = json!({
                "reqId": req_id,
                "header": {
                    "X-BAPI-TIMESTAMP": ts_ms(),
                    "X-BAPI-RECV-WINDOW": RECV_WINDOW,
                },
                "op": ws_op,
                "args": [payload.clone()],
            });
            match self.ws_order.request_json(req_id, frame).await {
                Ok(val) => return Ok(val),
                Err(WsRpcError::Rejected(msg)) => bail!("{msg}"),
                Err(WsRpcError::Transport(_)) => {
                    self.ws_order.record_rest_fallback();
                }
            }
        }
        self.signed_call("POST", rest_path, "", Some(payload)).await
    }

    fn spawn_trade_ws_task(
        &mut self,
        trade_url: String,
        mut stop_rx: tokio::sync::watch::Receiver<bool>,
    ) {
        let creds = self.creds.clone();
        let ws_order = self.ws_order.clone();
        let dms_secs = self.cancel_on_disconnect_timeout_secs;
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
                    let auth = build_bybit_ws_auth_frame(&creds, ts_ms_u64() + 10_000);
                    if write
                        .send(Message::Text(auth.to_string().into()))
                        .await
                        .is_ok()
                    {
                        let mut ping_iv = tokio::time::interval(Duration::from_secs(20));
                        ping_iv.tick().await;
                        loop {
                            tokio::select! {
                                _ = stop_rx.changed() => {
                                    if *stop_rx.borrow() {
                                        ws_order.mark_disconnected("Bybit trade WS stopped");
                                        return;
                                    }
                                }
                                _ = ping_iv.tick() => {
                                    if write.send(Message::Text(r#"{"op":"ping"}"#.into())).await.is_err() {
                                        break;
                                    }
                                }
                                Some(out_txt) = out_rx.recv() => {
                                    if write.send(Message::Text(out_txt.into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    let Some(Ok(Message::Text(txt))) = msg else {
                                        if matches!(msg, Some(Ok(Message::Close(_))) | Some(Err(_)) | None) {
                                            break;
                                        }
                                        continue;
                                    };
                                    if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                        let op = val.get("op").and_then(|x| x.as_str()).unwrap_or("");
                                        if op == "auth" {
                                            let ok = val.get("retCode").and_then(|c| c.as_i64()) == Some(0)
                                                || val.get("success").and_then(|b| b.as_bool()) == Some(true);
                                            if ok {
                                                ws_order.mark_ready();
                                                if let Some(secs) = dms_secs.filter(|&s| s > 0) {
                                                    let dcp = json!({
                                                        "reqId": "dcp-init",
                                                        "op": "dcp",
                                                        "args": [secs.clamp(3, 300)]
                                                    });
                                                    let _ = write.send(Message::Text(dcp.to_string().into())).await;
                                                }
                                            }
                                            continue;
                                        } else if op == "dcp" {
                                            if val.get("retCode").and_then(|c| c.as_i64()).unwrap_or(0) == 0 {
                                                ws_order.set_dms_armed(true);
                                            }
                                            continue;
                                        }
                                        let _ = ws_order.try_resolve_response(&val);
                                    }
                                }
                            }
                        }
                    }
                    ws_order.mark_disconnected("Bybit trade WS closed");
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

    fn spawn_private_ws(&mut self) {
        self.stop_ws_task();
        let (ev_tx, ev_rx) = tokio::sync::mpsc::channel::<BrokerEvent>(256);
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        self.event_rx = Some(ev_rx);
        self.ws_stop_tx = Some(stop_tx);

        let base_is_loopback = is_loopback_http_url(&self.base_url);
        let ws_is_loopback = is_loopback_ws_url(&self.ws_url);
        let resolved_trade_ws = self.trade_ws_url.clone().or_else(|| {
            if self.ws_url.contains("/v5/private") && (!base_is_loopback || ws_is_loopback) {
                Some(self.ws_url.replace("/v5/private", "/v5/trade"))
            } else {
                None
            }
        });
        let multiplex_on_private = resolved_trade_ws.is_none();
        if let Some(t_url) = resolved_trade_ws {
            self.spawn_trade_ws_task(t_url, stop_rx.clone());
        }
        if base_is_loopback && !ws_is_loopback {
            return;
        }

        let ws_url = self.ws_url.clone();
        let creds = self.creds.clone();
        let venue_label = self.venue.label().to_string();
        let ws_order = self.ws_order.clone();
        let dms_secs = self.cancel_on_disconnect_timeout_secs;
        self.ws_task = Some(tokio::spawn(async move {
            use futures_util::{SinkExt, StreamExt};
            use tokio_tungstenite::tungstenite::Message;

            let mut backoff = Duration::from_millis(250);
            loop {
                if *stop_rx.borrow() {
                    break;
                }
                match tokio_tungstenite::connect_async(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        backoff = Duration::from_millis(250);
                        let (mut write, mut read) = ws_stream.split();
                        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<String>(256);
                        if multiplex_on_private {
                            ws_order.attach_outbound(out_tx);
                        }
                        let auth = build_bybit_ws_auth_frame(&creds, ts_ms_u64() + 10_000);
                        let _ = write.send(Message::Text(auth.to_string().into())).await;
                        let sub = json!({ "op": "subscribe", "args": ["order", "execution"] });
                        let _ = write.send(Message::Text(sub.to_string().into())).await;
                        let mut ping_iv = tokio::time::interval(Duration::from_secs(20));
                        ping_iv.tick().await;

                        loop {
                            tokio::select! {
                                _ = stop_rx.changed() => {
                                    if *stop_rx.borrow() {
                                        if multiplex_on_private {
                                            ws_order.mark_disconnected("Bybit private WS stopped");
                                        }
                                        return;
                                    }
                                }
                                _ = ping_iv.tick() => {
                                    if write.send(Message::Text(r#"{"op":"ping"}"#.into())).await.is_err() {
                                        break;
                                    }
                                }
                                Some(out_txt) = out_rx.recv(), if multiplex_on_private => {
                                    if write.send(Message::Text(out_txt.into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(txt))) => {
                                            if multiplex_on_private {
                                                if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                                    let op = val.get("op").and_then(|x| x.as_str()).unwrap_or("");
                                                    if op == "auth" {
                                                        let ok = val.get("retCode").and_then(|c| c.as_i64()) == Some(0)
                                                            || val.get("success").and_then(|b| b.as_bool()) == Some(true);
                                                        if ok {
                                                            ws_order.mark_ready();
                                                            if let Some(secs) = dms_secs.filter(|&s| s > 0) {
                                                                let dcp = json!({
                                                                    "reqId": "dcp-init",
                                                                    "op": "dcp",
                                                                    "args": [secs.clamp(3, 300)]
                                                                });
                                                                let _ = write.send(Message::Text(dcp.to_string().into())).await;
                                                            }
                                                        }
                                                        continue;
                                                    } else if op == "dcp" {
                                                        if val.get("retCode").and_then(|c| c.as_i64()).unwrap_or(0) == 0 {
                                                            ws_order.set_dms_armed(true);
                                                        }
                                                        continue;
                                                    }
                                                    if ws_order.try_resolve_response(&val) {
                                                        continue;
                                                    }
                                                }
                                            }
                                            for ev in parse_bybit_ws_event(&txt) {
                                                let _ = ev_tx.send(ev).await;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | None => {
                                            if !*stop_rx.borrow() {
                                                let _ = ev_tx.try_send(BrokerEvent::Disconnected(format!(
                                                    "{venue_label} private WS closed"
                                                )));
                                            }
                                            break;
                                        }
                                        Some(Err(err)) => {
                                            if !*stop_rx.borrow() {
                                                let _ = ev_tx.try_send(BrokerEvent::Warning(format!(
                                                    "{venue_label} private WS error: {err}"
                                                )));
                                            }
                                            break;
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                        if multiplex_on_private {
                            ws_order.mark_disconnected("Bybit private WS closed");
                        }
                    }
                    Err(err) => {
                        if !*stop_rx.borrow() {
                            let _ = ev_tx.try_send(BrokerEvent::Warning(format!(
                                "{venue_label} private WS connect failed: {err}"
                            )));
                        }
                    }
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

    async fn signed_call(
        &self,
        method: &str,
        path: &str,
        query: &str,
        body: Option<Value>,
    ) -> Result<Value> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Live trading on {} is not armed", self.venue.label());
        }
        let ts = ts_ms();
        let body_str = body.map(|b| b.to_string()).unwrap_or_default();
        let sign_payload = if method == "GET" { query } else { &body_str };
        let sig = sign_bybit_v5(
            &ts,
            &self.creds.api_key,
            sign_payload,
            &self.creds.api_secret,
        );
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };
        let headers = [
            ("X-BAPI-API-KEY", self.creds.api_key.as_str()),
            ("X-BAPI-TIMESTAMP", ts.as_str()),
            ("X-BAPI-RECV-WINDOW", RECV_WINDOW),
            ("X-BAPI-SIGN", sig.as_str()),
            ("Content-Type", "application/json"),
        ];
        let body_bytes = if body_str.is_empty() {
            None
        } else {
            Some(body_str.into_bytes())
        };
        let resp = http_request_with_retry(
            self.venue.provider_id(),
            method,
            &url,
            &headers,
            body_bytes,
            Some(Duration::from_secs(10)),
            2,
        )
        .await?;
        let parsed: Value = serde_json::from_slice(&resp.body)
            .unwrap_or_else(|_| json!({ "retMsg": resp.text_lossy() }));
        if !resp.is_success() || parsed.get("retCode").and_then(|c| c.as_i64()).unwrap_or(-1) != 0 {
            let msg = parsed
                .get("retMsg")
                .and_then(|m| m.as_str())
                .unwrap_or("Bybit V5 error");
            bail!("Bybit {} HTTP {}: {}", self.venue.label(), resp.status, msg);
        }
        Ok(parsed)
    }

    async fn fetch_account(&self) -> Result<BrokerAccountSnapshot> {
        let val = self
            .signed_call(
                "GET",
                "/v5/account/wallet-balance",
                "accountType=UNIFIED",
                None,
            )
            .await?;
        let list0 = val.pointer("/result/list/0");
        let equity = list0
            .and_then(|x| x.get("totalEquity"))
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let cash = list0
            .and_then(|x| x.get("totalAvailableBalance"))
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(equity);

        let mut positions = BTreeMap::new();
        if let Ok(pos_val) = self
            .signed_call(
                "GET",
                "/v5/position/list",
                &format!("category={}&settleCoin=USDT", self.category),
                None,
            )
            .await
        {
            if let Some(arr) = pos_val.pointer("/result/list").and_then(|x| x.as_array()) {
                for p in arr {
                    let size: f64 = p
                        .get("size")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    if size.abs() <= 1e-12 {
                        continue;
                    }
                    let sym = p
                        .get("symbol")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_uppercase();
                    let signed = if p.get("side").and_then(|x| x.as_str()) == Some("Sell") {
                        -size
                    } else {
                        size
                    };
                    let entry: f64 = p
                        .get("avgPrice")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    positions.insert(
                        sym.clone(),
                        Position {
                            symbol: sym,
                            quantity: signed,
                            avg_cost: entry,
                            market_price: entry,
                            market_value: signed * entry,
                            unrealized_pnl: p
                                .get("unrealisedPnl")
                                .and_then(|x| x.as_str())
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(0.0),
                            realized_pnl: 0.0,
                        },
                    );
                }
            }
        }
        let mut cash_balances = BTreeMap::new();
        cash_balances.insert("USDT".to_string(), cash);
        Ok(BrokerAccountSnapshot {
            account_id: if self.venue.is_live() {
                "BYBIT-V5-LIVE".into()
            } else {
                "BYBIT-V5-TESTNET".into()
            },
            currency: "USDT".into(),
            cash,
            equity,
            buying_power: Some(cash),
            positions,
            cash_balances,
        })
    }
}

#[async_trait]
impl BrokerAdapter for BybitAdapter {
    fn venue(&self) -> ExecutionVenue {
        self.venue
    }
    fn capabilities(&self) -> BrokerCapabilities {
        capabilities()
    }
    fn account_id(&self) -> Option<String> {
        self.account_id.clone()
    }
    fn endpoint(&self) -> String {
        self.base_url.clone()
    }
    fn is_connected(&self) -> bool {
        self.connected
    }

    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        let acct = self.fetch_account().await?;
        self.account_id = Some(acct.account_id.clone());
        self.spawn_private_ws();
        self.connected = true;
        Ok(acct)
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.stop_ws_task();
        self.event_rx = None;
        self.connected = false;
        Ok(())
    }

    async fn subscribe_market_data(&mut self, _symbols: &[String], _depth_l2: bool) -> Result<()> {
        Ok(())
    }

    async fn submit_order(&mut self, req: &OrderRequest, _ref_price: f64) -> Result<Order> {
        let sym_up = req.symbol.to_uppercase();
        let cat = infer_bybit_category(&sym_up, self.category);
        let tif = if req.post_only {
            "PostOnly"
        } else {
            match req.time_in_force {
                TimeInForce::Ioc => "IOC",
                TimeInForce::Fok => "FOK",
                _ => "GTC",
            }
        };
        let mut payload = json!({
            "category": cat,
            "symbol": sym_up,
            "side": side_key(req.side),
            "orderType": match req.order_type { OrderType::Market => "Market", _ => "Limit" },
            "qty": req.quantity.to_string(),
            "timeInForce": tif,
        });
        if let Some(px) = req.limit_price {
            payload["price"] = json!(px.to_string());
        }
        if let Some(sp) = req.stop_price {
            payload["triggerPrice"] = json!(sp.to_string());
        }
        if let Some(tp) = req.take_profit {
            payload["takeProfit"] = json!(tp.to_string());
        }
        if let Some(sl) = req.stop_loss {
            payload["stopLoss"] = json!(sl.to_string());
        }
        if let Some(dq) = req.display_qty {
            if dq.is_finite() && dq > 0.0 && dq < req.quantity {
                payload["displayQty"] = json!(dq.to_string());
            }
        }
        let val = self
            .ws_or_rest_trade("order.create", "/v5/order/create", payload)
            .await?;
        let ex_id = val
            .pointer("/data/orderId")
            .or_else(|| val.pointer("/result/orderId"))
            .and_then(|x| x.as_str())
            .unwrap_or("unknown");
        let ts = now_ns();
        let ord = Order {
            id: format!("byb-{ex_id}"),
            client_order_id: req.client_order_id.clone().unwrap_or_default(),
            symbol: req.symbol.to_uppercase(),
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
            oco_group: req.oco_group.clone(),
            time_in_force: req.time_in_force,
            post_only: req.post_only,
            queue_ahead_qty: 0.0,
            effective_ts_ns: ts,
            pending_cancel_ts_ns: None,
            parent_algo_id: req.parent_algo_id.clone(),
            extended_hours: req.extended_hours,
            status: OrderStatus::Accepted,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: ts,
            updated_ts_ns: ts,
            reject_reason: None,
            tag: req.tag.clone(),
        };
        self.open_orders.insert(ord.id.clone(), ord.clone());
        Ok(ord)
    }

    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
        let ex_id = order_id.strip_prefix("byb-").unwrap_or(order_id);
        let existing = self
            .open_orders
            .get(order_id)
            .cloned()
            .ok_or_else(|| anyhow!("Bybit order not found in open orders cache: {order_id}"))?;
        let cat = infer_bybit_category(&existing.symbol, self.category);
        let mut payload = json!({
            "category": cat,
            "symbol": existing.symbol,
            "orderId": ex_id,
        });
        if let Some(lp) = new_limit_price.filter(|p| *p > 0.0) {
            payload["price"] = json!(lp.to_string());
        }
        if let Some(qty) = new_quantity.filter(|q| *q > 0.0) {
            payload["qty"] = json!(qty.to_string());
        }
        let val = self
            .ws_or_rest_trade("order.amend", "/v5/order/amend", payload)
            .await?;
        let new_ex = val
            .pointer("/data/orderId")
            .or_else(|| val.pointer("/result/orderId"))
            .and_then(|x| x.as_str())
            .unwrap_or(ex_id);
        let mut updated = existing;
        updated.id = format!("byb-{new_ex}");
        if let Some(lp) = new_limit_price.filter(|p| *p > 0.0) {
            updated.limit_price = Some(lp);
        }
        if let Some(qty) = new_quantity.filter(|q| *q > 0.0) {
            updated.quantity = qty;
        }
        updated.updated_ts_ns = now_ns();
        if updated.id != order_id {
            self.open_orders.remove(order_id);
        }
        self.open_orders.insert(updated.id.clone(), updated.clone());
        Ok(updated)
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
        let bid_target = bid_price.filter(|p| *p > 0.0 && bid_size > 0.0);
        let ask_target = ask_price.filter(|p| *p > 0.0 && ask_size > 0.0);
        let bid_key = (sym_u.clone(), "Buy", tag.to_string());
        let ask_key = (sym_u.clone(), "Sell", tag.to_string());
        let existing_bid = self.active_quotes.get(&bid_key).cloned();
        let existing_ask = self.active_quotes.get(&ask_key).cloned();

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

        let mut amend_reqs = Vec::new();
        let mut amend_meta: Vec<(OrderSide, f64, f64, String, (String, &'static str, String))> =
            Vec::new();
        let mut fresh_reqs = Vec::new();

        for (side, target_px, sz, existing_id, qkey) in [
            (OrderSide::Buy, bid_target, bid_size, existing_bid, bid_key),
            (OrderSide::Sell, ask_target, ask_size, existing_ask, ask_key),
        ] {
            let Some(px) = target_px else {
                continue;
            };
            if let Some(old_id) = existing_id {
                let ex_id = old_id.strip_prefix("byb-").unwrap_or(&old_id).to_string();
                amend_reqs.push(json!({
                    "symbol": sym_u,
                    "orderId": ex_id,
                    "qty": sz.to_string(),
                    "price": px.to_string(),
                }));
                amend_meta.push((side, px, sz, old_id, qkey));
            } else {
                fresh_reqs.push((side, px, sz, qkey));
            }
        }

        let mut out = Vec::new();
        if !amend_reqs.is_empty() {
            let payload = json!({
                "category": self.category,
                "request": amend_reqs,
            });
            match self
                .signed_call("POST", "/v5/order/amend-batch", "", Some(payload))
                .await
            {
                Ok(val) => {
                    let list = val
                        .pointer("/result/list")
                        .and_then(|x| x.as_array())
                        .cloned()
                        .unwrap_or_default();
                    let ts = now_ns();
                    for (idx, (side, px, sz, old_id, qkey)) in amend_meta.into_iter().enumerate() {
                        let new_ex_id = list
                            .get(idx)
                            .and_then(|row| row.get("orderId"))
                            .and_then(|x| x.as_str())
                            .map(|id| format!("byb-{id}"))
                            .unwrap_or_else(|| old_id.clone());
                        if new_ex_id != old_id {
                            self.open_orders.remove(&old_id);
                        }
                        let ord = Order {
                            id: new_ex_id.clone(),
                            client_order_id: String::new(),
                            symbol: sym_u.clone(),
                            side,
                            order_type: OrderType::Limit,
                            quantity: sz,
                            filled_qty: 0.0,
                            avg_fill_price: 0.0,
                            limit_price: Some(px),
                            stop_price: None,
                            trailing_amount: None,
                            trailing_pct: None,
                            take_profit: None,
                            stop_loss: None,
                            oco_group: None,
                            time_in_force: TimeInForce::Gtc,
                            post_only: true,
                            queue_ahead_qty: 0.0,
                            effective_ts_ns: ts,
                            pending_cancel_ts_ns: None,
                            parent_algo_id: None,
                            extended_hours: false,
                            status: OrderStatus::Accepted,
                            fee: 0.0,
                            slippage: 0.0,
                            created_ts_ns: ts,
                            updated_ts_ns: ts,
                            reject_reason: None,
                            tag: tag.to_string(),
                        };
                        self.open_orders.insert(new_ex_id.clone(), ord.clone());
                        self.active_quotes.insert(qkey, new_ex_id);
                        out.push(ord);
                    }
                }
                Err(_) => {
                    for (side, px, sz, _, qkey) in amend_meta {
                        fresh_reqs.push((side, px, sz, qkey));
                    }
                }
            }
        }

        for (side, px, sz, qkey) in fresh_reqs {
            let mut r = OrderRequest::simple(sym_u.clone(), side, OrderType::Limit, sz);
            r.limit_price = Some(px);
            r.post_only = true;
            r.tag = tag.to_string();
            let ord = self.submit_order(&r, px).await?;
            self.active_quotes.insert(qkey, ord.id.clone());
            out.push(ord);
        }
        Ok(out)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let ex_id = order_id.strip_prefix("byb-").unwrap_or(order_id);
        let sym = self
            .open_orders
            .get(order_id)
            .map(|o| o.symbol.clone())
            .ok_or_else(|| anyhow!("Unknown Bybit order id: {order_id}"))?;
        let cat = infer_bybit_category(&sym, self.category);
        let payload = json!({
            "category": cat,
            "symbol": sym,
            "orderId": ex_id,
        });
        self.ws_or_rest_trade("order.cancel", "/v5/order/cancel", payload)
            .await?;
        self.open_orders.remove(order_id);
        self.active_quotes.retain(|_, v| v != order_id);
        Ok(())
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        let mut categories = Vec::new();
        if let Some(s) = symbol {
            categories.push(infer_bybit_category(s, self.category));
        } else {
            categories.push(self.category);
            if self.category != "option"
                && self
                    .open_orders
                    .values()
                    .any(|o| infer_bybit_category(&o.symbol, self.category) == "option")
            {
                categories.push("option");
            }
        }
        let before = self.open_orders.len();
        let mut first_err: Option<anyhow::Error> = None;
        for cat in categories {
            let mut payload = json!({ "category": cat });
            if let Some(s) = symbol {
                payload["symbol"] = json!(s.to_uppercase());
            }
            match self
                .signed_call("POST", "/v5/order/cancel-all", "", Some(payload))
                .await
            {
                Ok(_) => {
                    if let Some(s) = symbol {
                        let su = s.to_uppercase();
                        self.open_orders.retain(|_, o| o.symbol != su);
                        self.active_quotes.retain(|(k, _, _), _| k != &su);
                    } else {
                        self.open_orders
                            .retain(|_, o| infer_bybit_category(&o.symbol, self.category) != cat);
                        self.active_quotes
                            .retain(|(k, _, _), _| infer_bybit_category(k, self.category) != cat);
                    }
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(before.saturating_sub(self.open_orders.len()))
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
            if filter.as_ref().map(|f| f != &sym).unwrap_or(false) {
                continue;
            }
            let side = if pos.quantity > 0.0 {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let req = OrderRequest::simple(sym, side, OrderType::Market, pos.quantity.abs());
            out.push(self.submit_order(&req, pos.market_price).await?);
        }
        Ok(out)
    }

    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        let acct = self.fetch_account().await?;
        let mut warnings = Vec::new();
        let mut open = Vec::new();
        match self
            .signed_call(
                "GET",
                "/v5/order/realtime",
                &format!("category={}&openOnly=0", self.category),
                None,
            )
            .await
        {
            Ok(val) => {
                if let Some(arr) = val.pointer("/result/list").and_then(|x| x.as_array()) {
                    self.open_orders.clear();
                    for item in arr {
                        if let Some(ord) = parse_bybit_order_item(item) {
                            if ord.status.is_open() {
                                self.open_orders.insert(ord.id.clone(), ord.clone());
                                open.push(ord);
                            }
                        }
                    }
                }
            }
            Err(err) => {
                warnings.push(format!("Bybit open orders reconcile failed: {err}"));
                open = self.open_orders.values().cloned().collect();
            }
        }

        let mut recent_fills = Vec::new();
        match self
            .signed_call(
                "GET",
                "/v5/execution/list",
                &format!("category={}&limit=50", self.category),
                None,
            )
            .await
        {
            Ok(val) => {
                if let Some(arr) = val.pointer("/result/list").and_then(|x| x.as_array()) {
                    for item in arr {
                        if let Some(f) = parse_bybit_exec_item(item) {
                            recent_fills.push(f);
                        }
                    }
                }
            }
            Err(err) => {
                warnings.push(format!("Bybit executions reconcile failed: {err}"));
            }
        }

        Ok(BrokerReconciliation {
            account: acct,
            open_orders: open,
            recent_fills,
            warnings,
        })
    }

    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        Ok(crate::brokers::poll_event_from_rx(&mut self.event_rx, wait).await)
    }

    async fn submit_combo(
        &mut self,
        combo: &quantlab_core::ComboOrderRequest,
        ref_price: f64,
    ) -> Result<(Vec<Order>, Vec<String>)> {
        if combo.legs.len() < 2 || combo.legs.len() > 4 {
            bail!(
                "Bybit V5 combo requires 2 to 4 legs (got {})",
                combo.legs.len()
            );
        }
        let warnings = vec![
            "Legged execution warning: Bybit V5 submits multi-leg option combos sequentially with best-effort rollback on leg failure".to_string(),
        ];
        let mut submitted = Vec::with_capacity(combo.legs.len());
        for (idx, leg) in combo.legs.iter().enumerate() {
            let mut req = OrderRequest::simple(
                leg.symbol.to_uppercase(),
                leg.side,
                OrderType::Market,
                combo.quantity * (leg.ratio.max(1) as f64),
            );
            req.tag = if combo.tag.is_empty() {
                format!("combo-byb-leg{}", idx + 1)
            } else {
                combo.tag.clone()
            };
            match self.submit_order(&req, ref_price).await {
                Ok(ord) => submitted.push(ord),
                Err(err) => {
                    let mut rollback_errors = Vec::new();
                    for prev in &submitted {
                        if let Err(ce) = self.cancel_order(&prev.id).await {
                            rollback_errors.push(format!("{} ({}): {ce}", prev.symbol, prev.id));
                        }
                    }
                    let rb_note = if rollback_errors.is_empty() {
                        format!("rolled back {} prior legs", submitted.len())
                    } else {
                        format!(
                            "rollback failures on {}: {}",
                            submitted.len(),
                            rollback_errors.join("; ")
                        )
                    };
                    bail!(
                        "Bybit combo aborted on leg {} ({}): {err} ({rb_note})",
                        idx + 1,
                        leg.symbol
                    );
                }
            }
        }
        Ok((submitted, warnings))
    }

    fn order_transport_mode(&self) -> &'static str {
        self.ws_order.order_transport_mode()
    }

    fn ws_order_rtt_us(&self) -> f64 {
        self.ws_order.ewma_rtt_us()
    }

    fn set_cancel_on_disconnect(&mut self, timeout_secs: Option<u64>) {
        self.cancel_on_disconnect_timeout_secs = timeout_secs;
    }
}
