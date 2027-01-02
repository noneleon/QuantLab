use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use quantlab_core::{
    now_ns, Fill, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position, TimeInForce,
};
use serde_json::{json, Value};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::time::Duration;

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

pub fn capabilities() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_l2_orderbook: true,
        supports_post_only: true,
        supports_ioc_fok: true,
        supports_stop_orders: true,
        supports_trailing_stop: false,
        supports_bracket: true,
        supports_atomic_quote_replace: true,
        supports_user_data_stream: true,
    }
}

/// Computes OKX V5 Base64 HMAC-SHA256 signature over `timestamp + method + request_path + body`.
pub fn sign_okx_v5(
    timestamp_iso: &str,
    method: &str,
    request_path: &str,
    body: &str,
    api_secret: &str,
) -> String {
    let mut mac = HmacSha256::new_from_slice(api_secret.as_bytes()).expect("HMAC key");
    mac.update(format!("{timestamp_iso}{method}{request_path}{body}").as_bytes());
    BASE64.encode(mac.finalize().into_bytes())
}

/// Builds a signed OKX V5 private WebSocket `login` frame.
pub fn build_okx_ws_login_frame(
    creds: &BrokerCredentials,
    passphrase: &str,
    timestamp_sec: i64,
) -> Value {
    let ts_str = timestamp_sec.to_string();
    let sign = sign_okx_v5(&ts_str, "GET", "/users/self/verify", "", &creds.api_secret);
    json!({
        "op": "login",
        "args": [{
            "apiKey": creds.api_key,
            "passphrase": passphrase,
            "timestamp": ts_str,
            "sign": sign,
        }]
    })
}

/// Infers OKX V5 `tdMode`: `"cross"` for `-SWAP`/`-FUTURES`/Options, `"cash"` for Spot (respecting override).
pub fn infer_okx_td_mode(inst_id: &str, explicit_override: Option<&str>) -> String {
    if let Some(m) = explicit_override.map(str::trim).filter(|s| !s.is_empty()) {
        return m.to_ascii_lowercase();
    }
    let up = inst_id.to_uppercase();
    if up.contains("-SWAP")
        || up.contains("-FUTURES")
        || up.ends_with("-PERP")
        || quantlab_core::parse_option_symbol(&up).is_some()
        || ((up.ends_with("-C") || up.ends_with("-P")) && up.matches('-').count() >= 3)
    {
        "cross".to_string()
    } else {
        "cash".to_string()
    }
}

fn map_okx_status(raw: &str) -> OrderStatus {
    match raw {
        "live" => OrderStatus::Accepted,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" | "mmp_canceled" => OrderStatus::Cancelled,
        "rejected" => OrderStatus::RiskRejected,
        _ => OrderStatus::PendingSubmit,
    }
}

fn parse_okx_order_item(item: &Value) -> Option<Order> {
    let ex_id = item.get("ordId").or_else(|| item.get("algoId"))?.as_str()?;
    let sym = item.get("instId")?.as_str()?.to_uppercase();
    let side = if item.get("side").and_then(|x| x.as_str()) == Some("sell") {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let ts_ns = item
        .get("uTime")
        .or_else(|| item.get("cTime"))
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse::<i64>().ok())
        .map(|ms| ms.saturating_mul(1_000_000))
        .unwrap_or_else(now_ns);
    let ord_type_str = item.get("ordType").and_then(|x| x.as_str()).unwrap_or("");
    let otype = match ord_type_str {
        "market" => OrderType::Market,
        "conditional" => OrderType::Stop,
        _ => OrderType::Limit,
    };
    Some(Order {
        id: format!("okx-{ex_id}"),
        client_order_id: item
            .get("clOrdId")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        symbol: sym,
        side,
        order_type: otype,
        quantity: item
            .get("sz")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        filled_qty: item
            .get("accFillSz")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        avg_fill_price: item
            .get("avgPx")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        limit_price: item
            .get("px")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        stop_price: item
            .get("triggerPx")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        trailing_amount: None,
        trailing_pct: None,
        take_profit: item
            .get("tpTriggerPx")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        stop_loss: item
            .get("slTriggerPx")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .filter(|&p| p > 0.0),
        oco_group: None,
        time_in_force: match ord_type_str {
            "ioc" => TimeInForce::Ioc,
            "fok" => TimeInForce::Fok,
            _ => TimeInForce::Gtc,
        },
        post_only: ord_type_str == "post_only",
        queue_ahead_qty: 0.0,
        effective_ts_ns: ts_ns,
        pending_cancel_ts_ns: None,
        parent_algo_id: None,
        extended_hours: false,
        status: map_okx_status(item.get("state").and_then(|x| x.as_str()).unwrap_or("live")),
        fee: item
            .get("fee")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .map(f64::abs)
            .unwrap_or(0.0),
        slippage: 0.0,
        created_ts_ns: ts_ns,
        updated_ts_ns: ts_ns,
        reject_reason: None,
        tag: String::new(),
    })
}

fn parse_okx_fill_item(item: &Value) -> Option<Fill> {
    let trade_id = item
        .get("tradeId")
        .or_else(|| item.get("billId"))
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())?;
    let order_id = item
        .get("ordId")
        .and_then(|x| x.as_str())
        .unwrap_or("unknown");
    let sym = item.get("instId")?.as_str()?.to_uppercase();
    let qty: f64 = item
        .get("fillSz")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    if qty <= 0.0 {
        return None;
    }
    let price: f64 = item
        .get("fillPx")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    let side = if item.get("side").and_then(|x| x.as_str()) == Some("sell") {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let ts_ns = item
        .get("fillTime")
        .or_else(|| item.get("ts"))
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse::<i64>().ok())
        .map(|ms| ms.saturating_mul(1_000_000))
        .unwrap_or_else(now_ns);
    Some(Fill {
        fill_id: format!("okx-t-{trade_id}"),
        order_id: format!("okx-{order_id}"),
        symbol: sym,
        side,
        quantity: qty,
        price,
        fee: item
            .get("fillFee")
            .or_else(|| item.get("fee"))
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .map(f64::abs)
            .unwrap_or(0.0),
        slippage: 0.0,
        ts_ns,
        realized_pnl: item
            .get("fillPnl")
            .or_else(|| item.get("pnl"))
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        is_maker: item.get("execType").and_then(|x| x.as_str()) == Some("M"),
    })
}

/// Decodes an OKX V5 private WebSocket `orders` frame into normalized `BrokerEvent`s.
pub fn parse_okx_ws_event(raw_json: &str) -> Vec<BrokerEvent> {
    let Ok(v) = serde_json::from_str::<Value>(raw_json) else {
        return Vec::new();
    };
    let channel = v
        .pointer("/arg/channel")
        .and_then(|x| x.as_str())
        .unwrap_or("");
    if channel != "orders" {
        return Vec::new();
    }
    let Some(arr) = v.get("data").and_then(|x| x.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        if let Some(fill) = parse_okx_fill_item(item) {
            out.push(BrokerEvent::Fill(fill));
        }
        if let Some(ord) = parse_okx_order_item(item) {
            out.push(BrokerEvent::OrderUpdate(ord));
        }
    }
    out
}

pub struct OkxAdapter {
    venue: ExecutionVenue,
    creds: BrokerCredentials,
    passphrase: String,
    base_url: String,
    ws_url: String,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    open_orders: BTreeMap<String, Order>,
    active_quotes: BTreeMap<(String, &'static str, String), String>,
    event_rx: Option<tokio::sync::mpsc::Receiver<BrokerEvent>>,
    ws_stop_tx: Option<tokio::sync::watch::Sender<bool>>,
    ws_task: Option<tokio::task::JoinHandle<()>>,
    ws_order: WsOrderChannel,
    cancel_on_disconnect_timeout_secs: Option<u64>,
}

impl Drop for OkxAdapter {
    fn drop(&mut self) {
        self.stop_ws_task();
    }
}

impl OkxAdapter {
    pub fn new(
        venue: ExecutionVenue,
        creds: BrokerCredentials,
        base_url: String,
        arm_live_trading: bool,
    ) -> Result<Self> {
        let passphrase = creds
            .passphrase
            .clone()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "{} requires an API passphrase stored in the vault",
                    venue.label()
                )
            })?;
        Ok(Self {
            venue,
            creds,
            passphrase,
            base_url: base_url.trim_end_matches('/').to_string(),
            ws_url: venue.default_ws_url().to_string(),
            arm_live_trading,
            connected: false,
            account_id: None,
            open_orders: BTreeMap::new(),
            active_quotes: BTreeMap::new(),
            event_rx: None,
            ws_stop_tx: None,
            ws_task: None,
            ws_order: WsOrderChannel::default(),
            cancel_on_disconnect_timeout_secs: None,
        })
    }

    pub fn with_ws_url(mut self, ws_url: String) -> Self {
        self.ws_url = ws_url;
        self
    }

    pub fn with_cancel_on_disconnect(mut self, timeout_secs: Option<u64>) -> Self {
        self.cancel_on_disconnect_timeout_secs = timeout_secs;
        self
    }

    pub fn ws_order_channel(&self) -> &WsOrderChannel {
        &self.ws_order
    }

    fn is_demo(&self) -> bool {
        !self.venue.is_live()
    }

    fn stop_ws_task(&mut self) {
        if let Some(tx) = self.ws_stop_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(h) = self.ws_task.take() {
            h.abort();
        }
        self.ws_order.mark_disconnected("OKX private WS stopped");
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
            let req_id = self.ws_order.next_string_id("okx");
            let frame = json!({
                "id": req_id,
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
        self.signed_call("POST", rest_path, Some(payload)).await
    }

    fn spawn_private_ws(&mut self) {
        self.stop_ws_task();
        let (ev_tx, ev_rx) = tokio::sync::mpsc::channel::<BrokerEvent>(256);
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        self.event_rx = Some(ev_rx);
        self.ws_stop_tx = Some(stop_tx);
        if is_loopback_http_url(&self.base_url) && !is_loopback_ws_url(&self.ws_url) {
            return;
        }

        let ws_url = self.ws_url.clone();
        let creds = self.creds.clone();
        let passphrase = self.passphrase.clone();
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
                        ws_order.attach_outbound(out_tx);
                        let login =
                            build_okx_ws_login_frame(&creds, &passphrase, Utc::now().timestamp());
                        let _ = write.send(Message::Text(login.to_string().into())).await;
                        let sub = json!({
                            "op": "subscribe",
                            "args": [{ "channel": "orders", "instType": "ANY" }]
                        });
                        let _ = write.send(Message::Text(sub.to_string().into())).await;
                        let mut ping_iv = tokio::time::interval(Duration::from_secs(20));
                        ping_iv.tick().await;

                        loop {
                            tokio::select! {
                                _ = stop_rx.changed() => {
                                    if *stop_rx.borrow() {
                                        ws_order.mark_disconnected("OKX private WS stopped");
                                        return;
                                    }
                                }
                                _ = ping_iv.tick() => {
                                    if write.send(Message::Text("ping".into())).await.is_err() {
                                        break;
                                    }
                                    if ws_order.is_ready() {
                                        if let Some(secs) = dms_secs.filter(|&s| s > 0) {
                                            let dms = json!({
                                                "id": "dms-hb",
                                                "op": "cancel-all-after",
                                                "args": [{ "timeOut": secs.clamp(10, 120).to_string() }]
                                            });
                                            let _ = write.send(Message::Text(dms.to_string().into())).await;
                                        }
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
                                            if txt == "pong" {
                                                continue;
                                            }
                                            if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                                if val.get("event").and_then(|x| x.as_str()) == Some("login") {
                                                    if val.get("code").and_then(|c| c.as_str()).unwrap_or("0") == "0" {
                                                        ws_order.mark_ready();
                                                        if let Some(secs) = dms_secs.filter(|&s| s > 0) {
                                                            let dms = json!({
                                                                "id": "dms-init",
                                                                "op": "cancel-all-after",
                                                                "args": [{ "timeOut": secs.clamp(10, 120).to_string() }]
                                                            });
                                                            let _ = write.send(Message::Text(dms.to_string().into())).await;
                                                        }
                                                    }
                                                    continue;
                                                }
                                                if val.get("op").and_then(|x| x.as_str()) == Some("cancel-all-after") {
                                                    if val.get("code").and_then(|c| c.as_str()).unwrap_or("0") == "0" {
                                                        ws_order.set_dms_armed(true);
                                                    }
                                                    continue;
                                                }
                                                if ws_order.try_resolve_response(&val) {
                                                    continue;
                                                }
                                            }
                                            for ev in parse_okx_ws_event(&txt) {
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
                        ws_order.mark_disconnected("OKX private WS closed");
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

    async fn signed_call(&self, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Live trading on {} is not armed", self.venue.label());
        }
        let ts = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let body_str = body.map(|b| b.to_string()).unwrap_or_default();
        let sig = sign_okx_v5(&ts, method, path, &body_str, &self.creds.api_secret);
        let url = format!("{}{}", self.base_url, path);
        let mut headers = vec![
            ("OK-ACCESS-KEY", self.creds.api_key.as_str()),
            ("OK-ACCESS-SIGN", sig.as_str()),
            ("OK-ACCESS-TIMESTAMP", ts.as_str()),
            ("OK-ACCESS-PASSPHRASE", self.passphrase.as_str()),
            ("Content-Type", "application/json"),
        ];
        if self.is_demo() {
            headers.push(("x-simulated-trading", "1"));
        }
        let bytes = if body_str.is_empty() {
            None
        } else {
            Some(body_str.into_bytes())
        };
        let resp = http_request_with_retry(
            self.venue.provider_id(),
            method,
            &url,
            &headers,
            bytes,
            Some(Duration::from_secs(10)),
            2,
        )
        .await?;
        let parsed: Value = serde_json::from_slice(&resp.body)
            .unwrap_or_else(|_| json!({ "msg": resp.text_lossy() }));
        if !resp.is_success() || parsed.get("code").and_then(|c| c.as_str()).unwrap_or("-1") != "0"
        {
            let msg = parsed
                .get("msg")
                .and_then(|m| m.as_str())
                .unwrap_or("OKX V5 error");
            bail!("OKX {} HTTP {}: {}", self.venue.label(), resp.status, msg);
        }
        Ok(parsed)
    }

    async fn fetch_account(&self) -> Result<BrokerAccountSnapshot> {
        let val = self
            .signed_call("GET", "/api/v5/account/balance", None)
            .await?;
        let row = val.pointer("/data/0");
        let equity = row
            .and_then(|r| r.get("totalEq"))
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let cash = row
            .and_then(|r| r.pointer("/details/0/availBal"))
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(equity);

        let mut positions = BTreeMap::new();
        if let Ok(pv) = self
            .signed_call("GET", "/api/v5/account/positions", None)
            .await
        {
            if let Some(arr) = pv.get("data").and_then(|x| x.as_array()) {
                for p in arr {
                    let q: f64 = p
                        .get("pos")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    if q.abs() <= 1e-12 {
                        continue;
                    }
                    let inst = p
                        .get("instId")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_uppercase();
                    let avg: f64 = p
                        .get("avgPx")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    positions.insert(
                        inst.clone(),
                        Position {
                            symbol: inst,
                            quantity: q,
                            avg_cost: avg,
                            market_price: avg,
                            market_value: q * avg,
                            unrealized_pnl: p
                                .get("upl")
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
            account_id: if self.is_demo() {
                "OKX-V5-DEMO".into()
            } else {
                "OKX-V5-LIVE".into()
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
impl BrokerAdapter for OkxAdapter {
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
        let inst_id = req.symbol.to_uppercase();
        let td_mode = infer_okx_td_mode(&inst_id, req.td_mode.as_deref());
        let side_str = match req.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        };

        // Route standalone Stop / StopLimit orders to OKX V5 conditional algo endpoint
        let (endpoint_path, id_prefix, id_pointer, payload) =
            if matches!(req.order_type, OrderType::Stop | OrderType::StopLimit) {
                let mut p = json!({
                    "instId": inst_id,
                    "tdMode": td_mode,
                    "side": side_str,
                    "ordType": "conditional",
                    "sz": req.quantity.to_string(),
                });
                if let Some(sp) = req.stop_price {
                    p["triggerPx"] = json!(sp.to_string());
                }
                if req.order_type == OrderType::StopLimit {
                    if let Some(lp) = req.limit_price {
                        p["orderPx"] = json!(lp.to_string());
                    }
                } else {
                    p["orderPx"] = json!("-1");
                }
                ("/api/v5/trade/order-algo", "okx-algo", "/data/0/algoId", p)
            } else {
                let ord_type = if req.post_only {
                    "post_only"
                } else {
                    match req.order_type {
                        OrderType::Market => "market",
                        _ => match req.time_in_force {
                            TimeInForce::Ioc => "ioc",
                            TimeInForce::Fok => "fok",
                            _ => "limit",
                        },
                    }
                };
                let mut p = json!({
                    "instId": inst_id,
                    "tdMode": td_mode,
                    "side": side_str,
                    "ordType": ord_type,
                    "sz": req.quantity.to_string(),
                });
                if let Some(px) = req.limit_price {
                    p["px"] = json!(px.to_string());
                }
                if let Some(dq) = req.display_qty {
                    if dq.is_finite() && dq > 0.0 && dq < req.quantity {
                        p["ordType"] = json!("iceberg");
                        p["szLimit"] = json!(dq.to_string());
                    }
                }
                if req.take_profit.is_some() || req.stop_loss.is_some() {
                    let mut algo = json!({});
                    if let Some(tp) = req.take_profit {
                        algo["tpTriggerPx"] = json!(tp.to_string());
                        algo["tpOrdPx"] = json!("-1");
                    }
                    if let Some(sl) = req.stop_loss {
                        algo["slTriggerPx"] = json!(sl.to_string());
                        algo["slOrdPx"] = json!("-1");
                    }
                    p["attachAlgoOrds"] = json!([algo]);
                }
                let path = if p.get("ordType").and_then(|x| x.as_str()) == Some("iceberg") {
                    ("/api/v5/trade/order-algo", "okx-algo", "/data/0/algoId", p)
                } else {
                    ("/api/v5/trade/order", "okx", "/data/0/ordId", p)
                };
                path
            };

        let val = if endpoint_path == "/api/v5/trade/order" {
            self.ws_or_rest_trade("order", endpoint_path, payload)
                .await?
        } else {
            self.signed_call("POST", endpoint_path, Some(payload))
                .await?
        };
        let ex_id = val
            .pointer(id_pointer)
            .and_then(|x| x.as_str())
            .unwrap_or("unknown");
        let ts = now_ns();
        let ord = Order {
            id: format!("{id_prefix}-{ex_id}"),
            client_order_id: req.client_order_id.clone().unwrap_or_default(),
            symbol: inst_id,
            side: req.side,
            order_type: req.order_type,
            quantity: req.quantity,
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: req.limit_price,
            stop_price: req.stop_price,
            trailing_amount: None,
            trailing_pct: None,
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
        let ex_id = order_id.strip_prefix("okx-").unwrap_or(order_id);
        let existing = self
            .open_orders
            .get(order_id)
            .cloned()
            .ok_or_else(|| anyhow!("OKX order not found in open orders cache: {order_id}"))?;
        let mut payload = json!({
            "instId": existing.symbol,
            "ordId": ex_id,
        });
        if let Some(lp) = new_limit_price.filter(|p| *p > 0.0) {
            payload["newPx"] = json!(lp.to_string());
        }
        if let Some(qty) = new_quantity.filter(|q| *q > 0.0) {
            payload["newSz"] = json!(qty.to_string());
        }
        let val = self
            .ws_or_rest_trade("amend-order", "/api/v5/trade/amend-order", payload)
            .await?;
        let new_ex = val
            .pointer("/data/0/ordId")
            .and_then(|x| x.as_str())
            .unwrap_or(ex_id);
        let mut updated = existing;
        updated.id = format!("okx-{new_ex}");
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
        let bid_key = (sym_u.clone(), "buy", tag.to_string());
        let ask_key = (sym_u.clone(), "sell", tag.to_string());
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
                let ex_id = old_id.strip_prefix("okx-").unwrap_or(&old_id).to_string();
                amend_reqs.push(json!({
                    "instId": sym_u,
                    "ordId": ex_id,
                    "newSz": sz.to_string(),
                    "newPx": px.to_string(),
                }));
                amend_meta.push((side, px, sz, old_id, qkey));
            } else {
                fresh_reqs.push((side, px, sz, qkey));
            }
        }

        let mut out = Vec::new();
        if !amend_reqs.is_empty() {
            match self
                .signed_call(
                    "POST",
                    "/api/v5/trade/amend-batch-orders",
                    Some(Value::Array(amend_reqs)),
                )
                .await
            {
                Ok(val) => {
                    let list = val
                        .get("data")
                        .and_then(|x| x.as_array())
                        .cloned()
                        .unwrap_or_default();
                    let ts = now_ns();
                    for (idx, (side, px, sz, old_id, qkey)) in amend_meta.into_iter().enumerate() {
                        let new_id = list
                            .get(idx)
                            .and_then(|r| r.get("ordId"))
                            .and_then(|x| x.as_str())
                            .map(|id| format!("okx-{id}"))
                            .unwrap_or_else(|| old_id.clone());
                        if new_id != old_id {
                            self.open_orders.remove(&old_id);
                        }
                        let ord = Order {
                            id: new_id.clone(),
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
                        self.open_orders.insert(new_id.clone(), ord.clone());
                        self.active_quotes.insert(qkey, new_id);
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
        let ex_id = order_id
            .strip_prefix("okx-algo-")
            .or_else(|| order_id.strip_prefix("okx-"))
            .unwrap_or(order_id);
        let sym = self
            .open_orders
            .get(order_id)
            .map(|o| o.symbol.clone())
            .ok_or_else(|| anyhow!("Unknown OKX order id: {order_id}"))?;
        if order_id.starts_with("okx-algo-") {
            self.signed_call(
                "POST",
                "/api/v5/trade/cancel-algos",
                Some(json!([{ "instId": sym, "algoId": ex_id }])),
            )
            .await?;
        } else {
            self.ws_or_rest_trade(
                "cancel-order",
                "/api/v5/trade/cancel-order",
                json!({ "instId": sym, "ordId": ex_id }),
            )
            .await?;
        }
        self.open_orders.remove(order_id);
        self.active_quotes.retain(|_, v| v != order_id);
        Ok(())
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        let ids: Vec<String> = self
            .open_orders
            .iter()
            .filter(|(_, o)| symbol.map(|s| o.symbol == s.to_uppercase()).unwrap_or(true))
            .map(|(k, _)| k.clone())
            .collect();
        let mut count = 0;
        for id in ids {
            if self.cancel_order(&id).await.is_ok() {
                count += 1;
            }
        }
        Ok(count)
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
            .signed_call("GET", "/api/v5/trade/orders-pending", None)
            .await
        {
            Ok(val) => {
                if let Some(arr) = val.get("data").and_then(|x| x.as_array()) {
                    self.open_orders.clear();
                    for item in arr {
                        if let Some(ord) = parse_okx_order_item(item) {
                            if ord.status.is_open() {
                                self.open_orders.insert(ord.id.clone(), ord.clone());
                                open.push(ord);
                            }
                        }
                    }
                }
            }
            Err(err) => {
                warnings.push(format!("OKX open orders reconcile failed: {err}"));
                open = self.open_orders.values().cloned().collect();
            }
        }

        let mut recent_fills = Vec::new();
        match self
            .signed_call("GET", "/api/v5/trade/fills?limit=50", None)
            .await
        {
            Ok(val) => {
                if let Some(arr) = val.get("data").and_then(|x| x.as_array()) {
                    for item in arr {
                        if let Some(f) = parse_okx_fill_item(item) {
                            recent_fills.push(f);
                        }
                    }
                }
            }
            Err(err) => {
                warnings.push(format!("OKX fills reconcile failed: {err}"));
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
                "OKX V5 combo requires 2 to 4 legs (got {})",
                combo.legs.len()
            );
        }
        let warnings = vec![
            "Legged execution warning: OKX V5 submits multi-leg option combos sequentially with best-effort rollback on leg failure".to_string(),
        ];
        let mut submitted = Vec::with_capacity(combo.legs.len());
        for (idx, leg) in combo.legs.iter().enumerate() {
            let mut req = OrderRequest::simple(
                leg.symbol.to_uppercase(),
                leg.side,
                OrderType::Market,
                combo.quantity * (leg.ratio.max(1) as f64),
            );
            req.td_mode = Some("cross".to_string());
            req.tag = if combo.tag.is_empty() {
                format!("combo-okx-leg{}", idx + 1)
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
                        "OKX combo aborted on leg {} ({}): {err} ({rb_note})",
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
