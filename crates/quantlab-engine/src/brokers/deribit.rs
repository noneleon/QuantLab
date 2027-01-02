use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use quantlab_core::{
    now_ns, Fill, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position, TimeInForce,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::brokers::vault::BrokerCredentials;
use crate::brokers::ws_order::{
    is_loopback_http_url, is_loopback_ws_url, WsOrderChannel, WsRpcError,
};
use crate::brokers::{
    poll_event_from_rx, BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerEvent,
    BrokerReconciliation,
};
use crate::http::http_request_with_retry;
use crate::ibkr::ExecutionVenue;

pub fn capabilities() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_l2_orderbook: true,
        supports_post_only: true,
        supports_ioc_fok: true,
        supports_stop_orders: true,
        supports_trailing_stop: false,
        supports_bracket: false,
        supports_atomic_quote_replace: true,
        supports_user_data_stream: true,
    }
}

fn infer_deribit_currency(symbol: &str) -> String {
    let s = symbol.trim().to_uppercase();
    if let Some((base, _)) = s.split_once('-') {
        if matches!(base, "BTC" | "ETH" | "SOL" | "USDC" | "USDT") {
            return base.to_string();
        }
    }
    if s.starts_with("ETH") {
        "ETH".into()
    } else if s.starts_with("SOL") {
        "SOL".into()
    } else {
        "BTC".into()
    }
}

fn map_deribit_order_type(ot: OrderType) -> &'static str {
    match ot {
        OrderType::Market => "market",
        OrderType::Limit => "limit",
        OrderType::Stop => "stop_market",
        OrderType::StopLimit | OrderType::TrailingStop => "stop_limit",
    }
}

fn map_deribit_tif(tif: TimeInForce) -> &'static str {
    match tif {
        TimeInForce::Gtc | TimeInForce::Opg | TimeInForce::Cls => "good_til_cancelled",
        TimeInForce::Day => "good_til_day",
        TimeInForce::Ioc => "immediate_or_cancel",
        TimeInForce::Fok => "fill_or_kill",
    }
}

fn map_deribit_state(state: &str, filled: f64, qty: f64) -> OrderStatus {
    match state.to_ascii_lowercase().as_str() {
        "filled" => OrderStatus::Filled,
        "cancelled" | "untriggered" if filled > 1e-12 && filled < qty - 1e-12 => {
            OrderStatus::PartiallyFilled
        }
        "cancelled" => OrderStatus::Cancelled,
        "rejected" => OrderStatus::RiskRejected,
        "open" if filled > 1e-12 && filled < qty - 1e-12 => OrderStatus::PartiallyFilled,
        _ => OrderStatus::Accepted,
    }
}

fn parse_deribit_order(v: &Value, fallback_symbol: &str, fallback_qty: f64) -> Order {
    let id = v
        .get("order_id")
        .and_then(|x| x.as_str())
        .unwrap_or("drb-unknown")
        .to_string();
    let cid = v
        .get("label")
        .and_then(|x| x.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(&id)
        .to_string();
    let symbol = v
        .get("instrument_name")
        .and_then(|x| x.as_str())
        .unwrap_or(fallback_symbol)
        .to_uppercase();
    let side = match v
        .get("direction")
        .and_then(|x| x.as_str())
        .unwrap_or("buy")
        .to_ascii_lowercase()
        .as_str()
    {
        "sell" => OrderSide::Sell,
        _ => OrderSide::Buy,
    };
    let quantity = v
        .get("amount")
        .and_then(|x| x.as_f64())
        .unwrap_or(fallback_qty);
    let filled_qty = v
        .get("filled_amount")
        .and_then(|x| x.as_f64())
        .unwrap_or(0.0);
    let avg_fill_price = v
        .get("average_price")
        .and_then(|x| x.as_f64())
        .unwrap_or(0.0);
    let limit_price = v.get("price").and_then(|x| x.as_f64()).filter(|p| *p > 0.0);
    let state = v
        .get("order_state")
        .and_then(|x| x.as_str())
        .unwrap_or("open");
    let ts_ns = v
        .get("last_update_timestamp")
        .and_then(|x| x.as_i64())
        .map(|ms| ms.saturating_mul(1_000_000))
        .unwrap_or_else(now_ns);
    Order {
        id,
        client_order_id: cid,
        symbol,
        side,
        order_type: match v
            .get("order_type")
            .and_then(|x| x.as_str())
            .unwrap_or("limit")
        {
            "market" => OrderType::Market,
            "stop_market" => OrderType::Stop,
            "stop_limit" => OrderType::StopLimit,
            _ => OrderType::Limit,
        },
        quantity,
        filled_qty,
        avg_fill_price,
        limit_price,
        stop_price: v.get("trigger_price").and_then(|x| x.as_f64()),
        trailing_amount: None,
        trailing_pct: None,
        take_profit: None,
        stop_loss: None,
        oco_group: None,
        time_in_force: TimeInForce::Gtc,
        post_only: v
            .get("post_only")
            .and_then(|x| x.as_bool())
            .unwrap_or(false),
        queue_ahead_qty: 0.0,
        effective_ts_ns: ts_ns,
        pending_cancel_ts_ns: None,
        parent_algo_id: None,
        extended_hours: false,
        status: map_deribit_state(state, filled_qty, quantity),
        fee: v.get("commission").and_then(|x| x.as_f64()).unwrap_or(0.0),
        slippage: 0.0,
        created_ts_ns: ts_ns,
        updated_ts_ns: ts_ns,
        reject_reason: None,
        tag: v
            .get("label")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
    }
}

fn parse_deribit_trade(t: &Value) -> Option<Fill> {
    let tid = t.get("trade_id")?.as_str()?;
    let oid = t
        .get("order_id")
        .and_then(|x| x.as_str())
        .unwrap_or("drb-ord");
    let sym = t.get("instrument_name")?.as_str()?.to_uppercase();
    let side = match t
        .get("direction")
        .and_then(|x| x.as_str())
        .unwrap_or("buy")
        .to_ascii_lowercase()
        .as_str()
    {
        "sell" => OrderSide::Sell,
        _ => OrderSide::Buy,
    };
    let qty = t.get("amount").and_then(|x| x.as_f64()).unwrap_or(0.0);
    let price = t.get("price").and_then(|x| x.as_f64()).unwrap_or(0.0);
    if qty <= 0.0 || price <= 0.0 {
        return None;
    }
    let ts_ns = t
        .get("timestamp")
        .and_then(|x| x.as_i64())
        .map(|ms| ms.saturating_mul(1_000_000))
        .unwrap_or_else(now_ns);
    Some(Fill {
        fill_id: format!("drb-t-{tid}"),
        order_id: oid.to_string(),
        symbol: sym,
        side,
        quantity: qty,
        price,
        fee: t.get("fee").and_then(|x| x.as_f64()).unwrap_or(0.0),
        slippage: 0.0,
        realized_pnl: t.get("profit_loss").and_then(|x| x.as_f64()).unwrap_or(0.0),
        is_maker: t
            .get("liquidity")
            .and_then(|x| x.as_str())
            .map(|l| l.eq_ignore_ascii_case("M"))
            .unwrap_or(false),
        ts_ns,
    })
}

fn encode_qs(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Deribit v2 REST + Private WebSocket execution adapter supporting options and perpetuals.
type ActiveQuotePair = (Option<String>, Option<f64>, Option<String>, Option<f64>);

pub struct DeribitAdapter {
    venue: ExecutionVenue,
    creds: BrokerCredentials,
    base_url: String,
    ws_url: String,
    arm_live_trading: bool,
    connected: bool,
    access_token: Option<String>,
    account_id: Option<String>,
    tracked_currencies: Vec<String>,
    open_orders: BTreeMap<String, Order>,
    active_quotes: HashMap<String, ActiveQuotePair>,
    event_rx: Option<mpsc::Receiver<BrokerEvent>>,
    ws_task: Option<JoinHandle<()>>,
    ws_order: WsOrderChannel,
    cancel_on_disconnect_timeout_secs: Option<u64>,
}

impl DeribitAdapter {
    pub fn new(
        venue: ExecutionVenue,
        creds: BrokerCredentials,
        base_url: String,
        arm_live_trading: bool,
    ) -> Self {
        let ws_url = venue.default_ws_url().to_string();
        Self {
            venue,
            creds,
            base_url: base_url.trim_end_matches('/').to_string(),
            ws_url,
            arm_live_trading,
            connected: false,
            access_token: None,
            account_id: None,
            tracked_currencies: vec!["BTC".into(), "ETH".into()],
            open_orders: BTreeMap::new(),
            active_quotes: HashMap::new(),
            event_rx: None,
            ws_task: None,
            ws_order: WsOrderChannel::default(),
            cancel_on_disconnect_timeout_secs: None,
        }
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

    async fn authenticate(&mut self) -> Result<String> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Deribit Live is locked; explicit arm_live_trading = true is required");
        }
        let url = format!(
            "{}/api/v2/public/auth?grant_type=client_credentials&client_id={}&client_secret={}",
            self.base_url,
            encode_qs(&self.creds.api_key),
            encode_qs(&self.creds.api_secret),
        );
        let resp = http_request_with_retry(
            self.venue.provider_id(),
            "GET",
            &url,
            &[],
            None,
            Some(Duration::from_secs(10)),
            2,
        )
        .await?;
        if !resp.is_success() {
            bail!(
                "Deribit auth failed (HTTP {}): {}",
                resp.status,
                resp.text_lossy()
            );
        }
        let val: Value =
            serde_json::from_slice(&resp.body).context("Invalid Deribit auth JSON response")?;
        if let Some(err) = val.get("error") {
            bail!("Deribit auth error: {err}");
        }
        let token = val
            .pointer("/result/access_token")
            .and_then(|x| x.as_str())
            .ok_or_else(|| anyhow!("Missing result.access_token in Deribit auth response"))?
            .to_string();
        self.access_token = Some(token.clone());
        Ok(token)
    }

    async fn authed_get(&self, path_and_query: &str) -> Result<Value> {
        let token = self
            .access_token
            .as_deref()
            .ok_or_else(|| anyhow!("Deribit adapter is not authenticated"))?;
        let auth_hdr = format!("Bearer {token}");
        let url = format!("{}{}", self.base_url, path_and_query);
        let resp = http_request_with_retry(
            self.venue.provider_id(),
            "GET",
            &url,
            &[("Authorization", &auth_hdr)],
            None,
            Some(Duration::from_secs(10)),
            2,
        )
        .await?;
        if !resp.is_success() {
            bail!(
                "Deribit GET {path_and_query} failed (HTTP {}): {}",
                resp.status,
                resp.text_lossy()
            );
        }
        let val: Value =
            serde_json::from_slice(&resp.body).context("Invalid Deribit JSON response")?;
        if let Some(err) = val.get("error") {
            bail!("Deribit API error on {path_and_query}: {err}");
        }
        Ok(val)
    }

    /// Multiplexes an order-entry RPC over the persistent Deribit JSON-RPC v2 WebSocket when
    /// authenticated, falling back transparently to signed REST when disconnected.
    async fn ws_or_rest_rpc(
        &self,
        method: &str,
        mut params: Value,
        rest_path_and_query: &str,
    ) -> Result<Value> {
        if self.ws_order.is_ready() {
            if let Some(token) = self.access_token.as_deref() {
                if let Some(obj) = params.as_object_mut() {
                    obj.insert("access_token".to_string(), json!(token));
                }
            }
            let id = self.ws_order.next_numeric_id();
            let frame = json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            });
            match self.ws_order.request_json(id.to_string(), frame).await {
                Ok(val) => return Ok(val),
                Err(WsRpcError::Rejected(msg)) => bail!("{msg}"),
                Err(WsRpcError::Transport(_)) => {
                    self.ws_order.record_rest_fallback();
                }
            }
        }
        self.authed_get(rest_path_and_query).await
    }

    fn spawn_private_ws(&mut self, token: String) {
        if let Some(h) = self.ws_task.take() {
            h.abort();
        }
        let (tx, rx) = mpsc::channel(256);
        self.event_rx = Some(rx);
        if is_loopback_http_url(&self.base_url) && !is_loopback_ws_url(&self.ws_url) {
            self.ws_order.mark_disconnected("loopback REST-only mode");
            return;
        }
        let (out_tx, mut out_rx) = mpsc::channel::<String>(256);
        self.ws_order.attach_outbound(out_tx);
        let ws_order = self.ws_order.clone();
        let dms_secs = self.cancel_on_disconnect_timeout_secs;
        let ws_url = self.ws_url.clone();
        let currencies = self.tracked_currencies.clone();
        let task = tokio::spawn(async move {
            let Ok((ws, _)) = connect_async(&ws_url).await else {
                ws_order.mark_disconnected("Deribit private WebSocket connect failed");
                let _ = tx
                    .send(BrokerEvent::Warning(
                        "Deribit private WebSocket connect failed; relying on REST reconcile"
                            .into(),
                    ))
                    .await;
                return;
            };
            let (mut write, mut read) = ws.split();
            let channels: Vec<String> = currencies
                .iter()
                .flat_map(|c| {
                    [
                        format!("user.orders.any.{c}.raw"),
                        format!("user.trades.any.{c}.raw"),
                    ]
                })
                .collect();
            let sub_msg = json!({
                "jsonrpc": "2.0",
                "id": 42,
                "method": "private/subscribe",
                "params": {
                    "access_token": token,
                    "channels": channels
                }
            });
            if write
                .send(Message::Text(sub_msg.to_string().into()))
                .await
                .is_err()
            {
                ws_order.mark_disconnected("Deribit private WebSocket subscribe send failed");
                return;
            }
            loop {
                tokio::select! {
                    Some(out_txt) = out_rx.recv() => {
                        if write.send(Message::Text(out_txt.into())).await.is_err() {
                            break;
                        }
                    }
                    msg_res = read.next() => {
                        let Some(Ok(msg)) = msg_res else {
                            break;
                        };
                        if let Message::Text(txt) = msg {
                            let Ok(val) = serde_json::from_str::<Value>(&txt) else {
                                continue;
                            };
                            if let Some(id_num) = val.get("id").and_then(|x| x.as_u64()) {
                                if id_num == 42 && val.get("error").is_none() {
                                    ws_order.mark_ready();
                                    if let Some(secs) = dms_secs.filter(|&s| s > 0) {
                                        let hb = json!({
                                            "jsonrpc": "2.0",
                                            "id": 43,
                                            "method": "public/set_heartbeat",
                                            "params": { "interval": secs.max(10) }
                                        });
                                        let dms = json!({
                                            "jsonrpc": "2.0",
                                            "id": 44,
                                            "method": "private/enable_cancel_on_disconnect",
                                            "params": {
                                                "access_token": token,
                                                "scope": "connection"
                                            }
                                        });
                                        let _ = write.send(Message::Text(hb.to_string().into())).await;
                                        let _ = write.send(Message::Text(dms.to_string().into())).await;
                                    }
                                    continue;
                                } else if id_num == 44 && val.get("error").is_none() {
                                    ws_order.set_dms_armed(true);
                                    continue;
                                } else if id_num == 43 || id_num == 45 {
                                    continue;
                                }
                            }
                            if ws_order.try_resolve_response(&val) {
                                continue;
                            }
                            let method = val.get("method").and_then(|m| m.as_str()).unwrap_or("");
                            if method == "heartbeat" {
                                if val.pointer("/params/type").and_then(|x| x.as_str())
                                    == Some("test_request")
                                {
                                    let ack = json!({
                                        "jsonrpc": "2.0",
                                        "id": 45,
                                        "method": "public/test",
                                        "params": {}
                                    });
                                    if write
                                        .send(Message::Text(ack.to_string().into()))
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                                continue;
                            }
                            if method != "subscription" {
                                continue;
                            }
                            let ch = val
                                .pointer("/params/channel")
                                .and_then(|x| x.as_str())
                                .unwrap_or("");
                            let Some(data) = val.pointer("/params/data") else {
                                continue;
                            };
                            if ch.starts_with("user.trades.") {
                                if let Some(arr) = data.as_array() {
                                    for item in arr {
                                        if let Some(fill) = parse_deribit_trade(item) {
                                            let _ = tx.send(BrokerEvent::Fill(fill)).await;
                                        }
                                    }
                                } else if let Some(fill) = parse_deribit_trade(data) {
                                    let _ = tx.send(BrokerEvent::Fill(fill)).await;
                                }
                            } else if ch.starts_with("user.orders.") {
                                let ord = parse_deribit_order(data, "", 0.0);
                                let _ = tx.send(BrokerEvent::OrderUpdate(ord)).await;
                            }
                        } else if matches!(msg, Message::Close(_)) {
                            break;
                        }
                    }
                }
            }
            ws_order.mark_disconnected("Deribit private WebSocket closed");
            let _ = tx
                .send(BrokerEvent::Disconnected(
                    "Deribit private WebSocket closed".into(),
                ))
                .await;
        });
        self.ws_task = Some(task);
    }

    async fn fetch_account_summary(&self, currency: &str) -> Result<BrokerAccountSnapshot> {
        let val = self
            .authed_get(&format!(
                "/api/v2/private/get_account_summary?currency={}",
                encode_qs(currency)
            ))
            .await?;
        let r = val.get("result").unwrap_or(&Value::Null);
        let equity = r.get("equity").and_then(|x| x.as_f64()).unwrap_or(0.0);
        let balance = r.get("balance").and_then(|x| x.as_f64()).unwrap_or(equity);
        let avail = r
            .get("available_funds")
            .and_then(|x| x.as_f64())
            .unwrap_or(balance);
        let pos_val = self
            .authed_get(&format!(
                "/api/v2/private/get_positions?currency={}",
                encode_qs(currency)
            ))
            .await
            .unwrap_or_else(|_| json!({ "result": [] }));
        let mut positions = BTreeMap::new();
        if let Some(arr) = pos_val.pointer("/result").and_then(|x| x.as_array()) {
            for p in arr {
                let qty = p.get("size").and_then(|x| x.as_f64()).unwrap_or(0.0);
                if qty.abs() <= 1e-12 {
                    continue;
                }
                let sym = p
                    .get("instrument_name")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_uppercase();
                if sym.is_empty() {
                    continue;
                }
                let avg_cost = p
                    .get("average_price")
                    .and_then(|x| x.as_f64())
                    .unwrap_or(0.0);
                let mark_px = p
                    .get("mark_price")
                    .and_then(|x| x.as_f64())
                    .unwrap_or(avg_cost);
                let upnl = p
                    .get("floating_profit_loss")
                    .and_then(|x| x.as_f64())
                    .unwrap_or(0.0);
                positions.insert(
                    sym.clone(),
                    Position {
                        symbol: sym,
                        quantity: qty,
                        avg_cost,
                        market_price: mark_px,
                        market_value: qty * mark_px,
                        unrealized_pnl: upnl,
                        realized_pnl: p
                            .get("realized_profit_loss")
                            .and_then(|x| x.as_f64())
                            .unwrap_or(0.0),
                    },
                );
            }
        }
        let mut cash_balances = BTreeMap::new();
        cash_balances.insert(currency.to_uppercase(), balance);
        Ok(BrokerAccountSnapshot {
            account_id: self
                .account_id
                .clone()
                .unwrap_or_else(|| format!("deribit-{currency}")),
            currency: currency.to_uppercase(),
            cash: balance,
            equity,
            buying_power: Some(avail),
            positions,
            cash_balances,
        })
    }
}

#[async_trait]
impl BrokerAdapter for DeribitAdapter {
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

    fn effective_taker_fee_bps(&self) -> f64 {
        5.0
    }

    fn effective_maker_fee_bps(&self) -> f64 {
        0.0
    }

    async fn connect(&mut self) -> Result<BrokerAccountSnapshot> {
        let token = self.authenticate().await?;
        let acct = self.fetch_account_summary("BTC").await?;
        self.account_id = Some(acct.account_id.clone());
        self.connected = true;
        self.spawn_private_ws(token);
        Ok(acct)
    }

    async fn disconnect(&mut self) -> Result<()> {
        if let Some(h) = self.ws_task.take() {
            h.abort();
        }
        self.ws_order.mark_disconnected("adapter disconnected");
        self.event_rx = None;
        self.access_token = None;
        self.connected = false;
        Ok(())
    }

    async fn subscribe_market_data(&mut self, symbols: &[String], _depth_l2: bool) -> Result<()> {
        for s in symbols {
            let cur = infer_deribit_currency(s);
            if !self.tracked_currencies.contains(&cur) {
                self.tracked_currencies.push(cur);
            }
        }
        Ok(())
    }

    async fn submit_order(&mut self, req: &OrderRequest, ref_price: f64) -> Result<Order> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Deribit Live is locked; arm_live_trading = true required");
        }
        let sym = req.symbol.trim().to_uppercase();
        let cur = infer_deribit_currency(&sym);
        if !self.tracked_currencies.contains(&cur) {
            self.tracked_currencies.push(cur);
        }
        let (ws_method, method_path) = match req.side {
            OrderSide::Buy => ("private/buy", "/api/v2/private/buy"),
            OrderSide::Sell => ("private/sell", "/api/v2/private/sell"),
        };
        let ord_type_str = map_deribit_order_type(req.order_type);
        let tif_str = map_deribit_tif(req.time_in_force);
        let mut qs = format!(
            "{method_path}?instrument_name={}&amount={}&type={ord_type_str}&time_in_force={tif_str}",
            encode_qs(&sym),
            req.quantity,
        );
        let mut ws_params = json!({
            "instrument_name": sym,
            "amount": req.quantity,
            "type": ord_type_str,
            "time_in_force": tif_str,
        });
        if let Some(lp) = req.limit_price.filter(|p| *p > 0.0) {
            qs.push_str(&format!("&price={lp}"));
            ws_params["price"] = json!(lp);
        } else if req.order_type == OrderType::Limit && ref_price > 0.0 {
            qs.push_str(&format!("&price={ref_price}"));
            ws_params["price"] = json!(ref_price);
        }
        if let Some(sp) = req.stop_price.filter(|p| *p > 0.0) {
            qs.push_str(&format!("&trigger_price={sp}&trigger=mark_price"));
            ws_params["trigger_price"] = json!(sp);
            ws_params["trigger"] = json!("mark_price");
        }
        if req.post_only {
            qs.push_str("&post_only=true");
            ws_params["post_only"] = json!(true);
        }
        if !req.tag.trim().is_empty() {
            qs.push_str(&format!("&label={}", encode_qs(req.tag.trim())));
            ws_params["label"] = json!(req.tag.trim());
        }
        let val = self.ws_or_rest_rpc(ws_method, ws_params, &qs).await?;
        let ord_val = val.pointer("/result/order").unwrap_or(&Value::Null);
        let ord = parse_deribit_order(ord_val, &sym, req.quantity);
        if ord.status.is_open() {
            self.open_orders.insert(ord.id.clone(), ord.clone());
        }
        Ok(ord)
    }

    async fn amend_order(
        &mut self,
        order_id: &str,
        new_limit_price: Option<f64>,
        new_quantity: Option<f64>,
    ) -> Result<Order> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Deribit Live is locked; arm_live_trading = true required");
        }
        let existing = self.open_orders.get(order_id).cloned();
        let amount = new_quantity
            .or_else(|| existing.as_ref().map(|o| o.quantity))
            .ok_or_else(|| anyhow!("Deribit edit requires quantity for order {order_id}"))?;
        let mut qs = format!(
            "/api/v2/private/edit?order_id={}&amount={amount}",
            encode_qs(order_id)
        );
        let mut ws_params = json!({
            "order_id": order_id,
            "amount": amount,
        });
        if let Some(lp) = new_limit_price
            .filter(|p| *p > 0.0)
            .or_else(|| existing.as_ref().and_then(|o| o.limit_price))
        {
            qs.push_str(&format!("&price={lp}"));
            ws_params["price"] = json!(lp);
        }
        let val = self.ws_or_rest_rpc("private/edit", ws_params, &qs).await?;
        let ord_val = val.pointer("/result/order").unwrap_or(&Value::Null);
        let ord = parse_deribit_order(
            ord_val,
            existing.as_ref().map(|o| o.symbol.as_str()).unwrap_or(""),
            amount,
        );
        if ord.status != OrderStatus::RiskRejected && ord.id != order_id {
            self.open_orders.remove(order_id);
        }
        if ord.status.is_open() {
            self.open_orders.insert(ord.id.clone(), ord.clone());
        } else {
            self.open_orders.remove(&ord.id);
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
        let sym = symbol.trim().to_uppercase();
        let prev = self.active_quotes.remove(&sym).unwrap_or_default();
        let mut out = Vec::new();
        let mut next = (None, None, None, None);

        // Bid leg: use in-place Deribit /private/edit when quote id exists.
        if let Some(bp) = bid_price.filter(|p| *p > 0.0 && bid_size > 0.0) {
            let ord = if let Some(ref bid_id) = prev.0 {
                match self.amend_order(bid_id, Some(bp), Some(bid_size)).await {
                    Ok(o) => o,
                    Err(_) => {
                        let _ = self.cancel_order(bid_id).await;
                        let mut r = OrderRequest::simple(
                            sym.clone(),
                            OrderSide::Buy,
                            OrderType::Limit,
                            bid_size,
                        );
                        r.limit_price = Some(bp);
                        r.post_only = true;
                        r.tag = tag.to_string();
                        self.submit_order(&r, bp).await?
                    }
                }
            } else {
                let mut r =
                    OrderRequest::simple(sym.clone(), OrderSide::Buy, OrderType::Limit, bid_size);
                r.limit_price = Some(bp);
                r.post_only = true;
                r.tag = tag.to_string();
                self.submit_order(&r, bp).await?
            };
            next.0 = Some(ord.id.clone());
            next.1 = Some(bp);
            out.push(ord);
        } else if let Some(old_bid) = prev.0 {
            let _ = self.cancel_order(&old_bid).await;
        }

        // Ask leg: use in-place Deribit /private/edit when quote id exists.
        if let Some(ap) = ask_price.filter(|p| *p > 0.0 && ask_size > 0.0) {
            let ord = if let Some(ref ask_id) = prev.2 {
                match self.amend_order(ask_id, Some(ap), Some(ask_size)).await {
                    Ok(o) => o,
                    Err(_) => {
                        let _ = self.cancel_order(ask_id).await;
                        let mut r = OrderRequest::simple(
                            sym.clone(),
                            OrderSide::Sell,
                            OrderType::Limit,
                            ask_size,
                        );
                        r.limit_price = Some(ap);
                        r.post_only = true;
                        r.tag = tag.to_string();
                        self.submit_order(&r, ap).await?
                    }
                }
            } else {
                let mut r =
                    OrderRequest::simple(sym.clone(), OrderSide::Sell, OrderType::Limit, ask_size);
                r.limit_price = Some(ap);
                r.post_only = true;
                r.tag = tag.to_string();
                self.submit_order(&r, ap).await?
            };
            next.2 = Some(ord.id.clone());
            next.3 = Some(ap);
            out.push(ord);
        } else if let Some(old_ask) = prev.2 {
            let _ = self.cancel_order(&old_ask).await;
        }

        self.active_quotes.insert(sym, next);
        Ok(out)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let qs = format!("/api/v2/private/cancel?order_id={}", encode_qs(order_id));
        let _ = self
            .ws_or_rest_rpc("private/cancel", json!({ "order_id": order_id }), &qs)
            .await?;
        self.open_orders.remove(order_id);
        Ok(())
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        let currencies: Vec<String> = match symbol {
            Some(s) => vec![infer_deribit_currency(s)],
            None => self.tracked_currencies.clone(),
        };
        let mut total = 0usize;
        for cur in currencies {
            let qs = format!(
                "/api/v2/private/cancel_all_by_currency?currency={}",
                encode_qs(&cur)
            );
            let val = self
                .ws_or_rest_rpc(
                    "private/cancel_all_by_currency",
                    json!({ "currency": cur }),
                    &qs,
                )
                .await?;
            total += val.get("result").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
        }
        if let Some(s) = symbol {
            let su = s.trim().to_uppercase();
            self.open_orders.retain(|_, o| o.symbol != su);
        } else {
            self.open_orders.clear();
        }
        Ok(total)
    }

    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        let _ = self.cancel_all(symbol).await?;
        let acct = self.fetch_account_summary("BTC").await?;
        let filter = symbol.map(|s| s.trim().to_uppercase());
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
            let mut r = OrderRequest::simple(sym, side, OrderType::Market, pos.quantity.abs());
            r.tag = "kill-switch-flatten".into();
            out.push(self.submit_order(&r, pos.market_price).await?);
        }
        Ok(out)
    }

    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        let mut merged_acct = self.fetch_account_summary("BTC").await?;
        let mut open_orders = Vec::new();
        let mut recent_fills = Vec::new();
        let mut warnings = Vec::new();
        for cur in self.tracked_currencies.clone() {
            if cur != "BTC" {
                if let Ok(extra) = self.fetch_account_summary(&cur).await {
                    merged_acct.cash_balances.extend(extra.cash_balances);
                    merged_acct.positions.extend(extra.positions);
                }
            }
            match self
                .authed_get(&format!(
                    "/api/v2/private/get_open_orders_by_currency?currency={}",
                    encode_qs(&cur)
                ))
                .await
            {
                Ok(val) => {
                    if let Some(arr) = val.pointer("/result").and_then(|x| x.as_array()) {
                        for item in arr {
                            let ord = parse_deribit_order(item, "", 0.0);
                            if ord.status.is_open() {
                                open_orders.push(ord);
                            }
                        }
                    }
                }
                Err(e) => warnings.push(format!("Deribit open orders sync ({cur}): {e}")),
            }
            match self
                .authed_get(&format!(
                    "/api/v2/private/get_user_trades_by_currency?currency={}&count=50",
                    encode_qs(&cur)
                ))
                .await
            {
                Ok(val) => {
                    let trades = val
                        .pointer("/result/trades")
                        .or_else(|| val.get("result"))
                        .and_then(|x| x.as_array());
                    if let Some(arr) = trades {
                        for t in arr {
                            if let Some(fill) = parse_deribit_trade(t) {
                                recent_fills.push(fill);
                            }
                        }
                    }
                }
                Err(e) => warnings.push(format!("Deribit user trades sync ({cur}): {e}")),
            }
        }
        self.open_orders.clear();
        for o in &open_orders {
            self.open_orders.insert(o.id.clone(), o.clone());
        }
        Ok(BrokerReconciliation {
            account: merged_acct,
            open_orders,
            recent_fills,
            warnings,
        })
    }

    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        let ev = poll_event_from_rx(&mut self.event_rx, wait).await;
        if let Some(BrokerEvent::OrderUpdate(ref ord)) = ev {
            if ord.status.is_open() {
                self.open_orders.insert(ord.id.clone(), ord.clone());
            } else {
                self.open_orders.remove(&ord.id);
            }
        }
        Ok(ev)
    }

    async fn submit_combo(
        &mut self,
        combo: &quantlab_core::ComboOrderRequest,
        ref_price: f64,
    ) -> Result<(Vec<Order>, Vec<String>)> {
        if combo.legs.len() < 2 || combo.legs.len() > 4 {
            bail!(
                "Deribit v2 combo requires 2 to 4 legs (got {})",
                combo.legs.len()
            );
        }
        let warnings = vec![
            "Legged execution warning: Deribit v2 submits multi-leg option combos sequentially with atomic cancel/flatten rollback on leg failure".to_string(),
        ];
        let mut submitted: Vec<Order> = Vec::with_capacity(combo.legs.len());
        for (idx, leg) in combo.legs.iter().enumerate() {
            let leg_qty = combo.quantity * (leg.ratio.max(1) as f64);
            let mut req = OrderRequest::simple(
                leg.symbol.trim().to_uppercase(),
                leg.side,
                OrderType::Market,
                leg_qty,
            );
            req.tag = if combo.tag.is_empty() {
                format!("combo-drb-leg{}", idx + 1)
            } else {
                combo.tag.clone()
            };
            match self.submit_order(&req, ref_price).await {
                Ok(ord) => submitted.push(ord),
                Err(err) => {
                    let mut rollback_errors = Vec::new();
                    for prev in &submitted {
                        if prev.status.is_open() {
                            if let Err(ce) = self.cancel_order(&prev.id).await {
                                rollback_errors
                                    .push(format!("cancel {} ({}): {ce}", prev.symbol, prev.id));
                            }
                        }
                        if prev.filled_qty > 1e-12 || prev.status == OrderStatus::Filled {
                            let unwind_qty = if prev.filled_qty > 1e-12 {
                                prev.filled_qty
                            } else {
                                prev.quantity
                            };
                            let rev_side = match prev.side {
                                OrderSide::Buy => OrderSide::Sell,
                                OrderSide::Sell => OrderSide::Buy,
                            };
                            let mut unwind = OrderRequest::simple(
                                prev.symbol.clone(),
                                rev_side,
                                OrderType::Market,
                                unwind_qty,
                            );
                            unwind.tag = "combo-drb-rollback".into();
                            if let Err(ue) = self.submit_order(&unwind, ref_price).await {
                                rollback_errors
                                    .push(format!("flatten {} ({}): {ue}", prev.symbol, prev.id));
                            }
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
                        "Deribit combo aborted on leg {} ({}): {err} ({rb_note})",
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
