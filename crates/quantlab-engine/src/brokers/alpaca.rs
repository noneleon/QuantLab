use anyhow::{bail, Result};
use async_trait::async_trait;
use quantlab_core::{
    now_ns, parse_timestamp_ns, Fill, Order, OrderRequest, OrderSide, OrderStatus, OrderType,
    Position, TimeInForce,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerCredentials, BrokerEvent,
    BrokerReconciliation,
};
use crate::http::http_request_with_retry;
use crate::ibkr::ExecutionVenue;

pub fn capabilities() -> BrokerCapabilities {
    BrokerCapabilities {
        supports_l2_orderbook: false,
        supports_post_only: false,
        supports_ioc_fok: true,
        supports_stop_orders: true,
        supports_trailing_stop: true,
        supports_bracket: true,
        supports_atomic_quote_replace: false,
        supports_user_data_stream: true,
    }
}

fn map_alpaca_status(raw: &str) -> OrderStatus {
    match raw.to_ascii_lowercase().as_str() {
        "new" | "accepted" | "pending_new" => OrderStatus::Accepted,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" | "expired" => OrderStatus::Cancelled,
        "rejected" => OrderStatus::RiskRejected,
        _ => OrderStatus::PendingSubmit,
    }
}

fn parse_alpaca_order(val: &Value) -> Option<Order> {
    let ex_id = val.get("id")?.as_str()?;
    let sym = val.get("symbol")?.as_str()?.to_uppercase();
    let side = if val.get("side").and_then(|x| x.as_str()) == Some("sell") {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let otype = match val.get("type").and_then(|x| x.as_str()).unwrap_or("limit") {
        "market" => OrderType::Market,
        "stop" => OrderType::Stop,
        "stop_limit" => OrderType::StopLimit,
        "trailing_stop" => OrderType::TrailingStop,
        _ => OrderType::Limit,
    };
    let tif = match val
        .get("time_in_force")
        .and_then(|x| x.as_str())
        .unwrap_or("gtc")
    {
        "ioc" => TimeInForce::Ioc,
        "fok" => TimeInForce::Fok,
        "day" => TimeInForce::Day,
        "opg" => TimeInForce::Opg,
        "cls" => TimeInForce::Cls,
        _ => TimeInForce::Gtc,
    };
    let ts_ns = val
        .get("updated_at")
        .or_else(|| val.get("submitted_at"))
        .and_then(|x| x.as_str())
        .and_then(parse_timestamp_ns)
        .unwrap_or_else(now_ns);
    Some(Order {
        id: format!("alp-{ex_id}"),
        client_order_id: val
            .get("client_order_id")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        symbol: sym,
        side,
        order_type: otype,
        quantity: val
            .get("qty")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        filled_qty: val
            .get("filled_qty")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        avg_fill_price: val
            .get("filled_avg_price")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0),
        limit_price: val
            .get("limit_price")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok()),
        stop_price: val
            .get("stop_price")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok()),
        trailing_amount: None,
        trailing_pct: val
            .get("trail_percent")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok()),
        take_profit: None,
        stop_loss: None,
        oco_group: None,
        time_in_force: tif,
        post_only: false,
        queue_ahead_qty: 0.0,
        effective_ts_ns: ts_ns,
        pending_cancel_ts_ns: None,
        parent_algo_id: None,
        extended_hours: false,
        status: map_alpaca_status(val.get("status").and_then(|x| x.as_str()).unwrap_or("new")),
        fee: 0.0,
        slippage: 0.0,
        created_ts_ns: ts_ns,
        updated_ts_ns: ts_ns,
        reject_reason: None,
        tag: String::new(),
    })
}

/// Strips Alpaca's `YYYYMMDDHHMMSSsss::` activity timestamp prefix so REST activity
/// fills and `trade_updates` WebSocket fills converge on the identical execution UUID.
pub fn canonical_alpaca_exec_id(raw_id: &str) -> &str {
    let trimmed = raw_id.trim();
    match trimmed.rsplit_once("::") {
        Some((_, suffix)) if !suffix.trim().is_empty() => suffix.trim(),
        _ => trimmed,
    }
}

pub fn parse_alpaca_activity_fill(val: &Value) -> Option<Fill> {
    let act_id = val.get("id")?.as_str()?;
    let oid = val
        .get("order_id")
        .and_then(|x| x.as_str())
        .unwrap_or("unknown");
    let sym = val.get("symbol")?.as_str()?.to_uppercase();
    let qty: f64 = val
        .get("qty")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    if qty <= 0.0 {
        return None;
    }
    let px: f64 = val
        .get("price")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0);
    let side = if val.get("side").and_then(|x| x.as_str()) == Some("sell") {
        OrderSide::Sell
    } else {
        OrderSide::Buy
    };
    let ts_ns = val
        .get("transaction_time")
        .and_then(|x| x.as_str())
        .and_then(parse_timestamp_ns)
        .unwrap_or_else(now_ns);
    let exec_id = canonical_alpaca_exec_id(act_id);
    Some(Fill {
        fill_id: format!("alp-e-{exec_id}"),
        order_id: format!("alp-{oid}"),
        symbol: sym,
        side,
        quantity: qty,
        price: px,
        fee: 0.0,
        slippage: 0.0,
        ts_ns,
        realized_pnl: 0.0,
        is_maker: false,
    })
}

/// Decodes an Alpaca `trade_updates` private WebSocket frame into a normalized `BrokerEvent`.
pub fn parse_alpaca_ws_event(raw_json: &str) -> Option<BrokerEvent> {
    let v: Value = serde_json::from_str(raw_json).ok()?;
    if v.get("stream").and_then(|x| x.as_str()) != Some("trade_updates") {
        return None;
    }
    let data = v.get("data")?;
    let ev_name = data.get("event")?.as_str()?;
    let order_val = data.get("order")?;
    match ev_name {
        "partial_fill" | "fill" => {
            let ord = parse_alpaca_order(order_val)?;
            let qty: f64 = data
                .get("qty")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(ord.filled_qty);
            let px: f64 = data
                .get("price")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(ord.avg_fill_price);
            let fill_id = match data
                .get("execution_id")
                .and_then(|x| x.as_str())
                .map(canonical_alpaca_exec_id)
                .filter(|s| !s.is_empty())
            {
                Some(exec_id) => format!("alp-e-{exec_id}"),
                None => format!(
                    "alp-e-fb-{}-{}-{qty:.8}-{px:.8}",
                    ord.id,
                    if ord.side == OrderSide::Sell {
                        "S"
                    } else {
                        "B"
                    }
                ),
            };
            let ts_ns = data
                .get("timestamp")
                .and_then(|x| x.as_str())
                .and_then(parse_timestamp_ns)
                .unwrap_or_else(now_ns);
            Some(BrokerEvent::Fill(Fill {
                fill_id,
                order_id: ord.id,
                symbol: ord.symbol,
                side: ord.side,
                quantity: qty,
                price: px,
                fee: 0.0,
                slippage: 0.0,
                ts_ns,
                realized_pnl: 0.0,
                is_maker: false,
            }))
        }
        "new" | "accepted" | "canceled" | "cancelled" | "rejected" | "expired" => {
            let mut ord = parse_alpaca_order(order_val)?;
            ord.status = map_alpaca_status(ev_name);
            Some(BrokerEvent::OrderUpdate(ord))
        }
        _ => None,
    }
}

pub struct AlpacaAdapter {
    venue: ExecutionVenue,
    creds: BrokerCredentials,
    base_url: String,
    ws_url: String,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    open_orders: BTreeMap<String, Order>,
    event_rx: Option<tokio::sync::mpsc::Receiver<BrokerEvent>>,
    ws_stop_tx: Option<tokio::sync::watch::Sender<bool>>,
    ws_task: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for AlpacaAdapter {
    fn drop(&mut self) {
        self.stop_ws_task();
    }
}

impl AlpacaAdapter {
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
            arm_live_trading,
            connected: false,
            account_id: None,
            open_orders: BTreeMap::new(),
            event_rx: None,
            ws_stop_tx: None,
            ws_task: None,
        }
    }

    pub fn with_ws_url(mut self, ws_url: String) -> Self {
        self.ws_url = ws_url;
        self
    }

    fn stop_ws_task(&mut self) {
        if let Some(tx) = self.ws_stop_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(h) = self.ws_task.take() {
            h.abort();
        }
    }

    fn spawn_private_ws(&mut self) {
        self.stop_ws_task();
        let (ev_tx, ev_rx) = tokio::sync::mpsc::channel::<BrokerEvent>(256);
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        self.event_rx = Some(ev_rx);
        self.ws_stop_tx = Some(stop_tx);

        let ws_url = self.ws_url.clone();
        let creds = self.creds.clone();
        let venue_label = self.venue.label().to_string();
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
                        let auth = json!({
                            "action": "authenticate",
                            "data": {
                                "key_id": creds.api_key,
                                "secret_key": creds.api_secret,
                            }
                        });
                        let _ = write.send(Message::Text(auth.to_string().into())).await;
                        let listen = json!({
                            "action": "listen",
                            "data": {
                                "streams": ["trade_updates"]
                            }
                        });
                        let _ = write.send(Message::Text(listen.to_string().into())).await;

                        loop {
                            tokio::select! {
                                _ = stop_rx.changed() => {
                                    if *stop_rx.borrow() {
                                        return;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(txt))) => {
                                            if let Some(ev) = parse_alpaca_ws_event(&txt) {
                                                let _ = ev_tx.send(ev).await;
                                            }
                                        }
                                        Some(Ok(Message::Binary(bin))) => {
                                            if let Ok(txt) = std::str::from_utf8(&bin) {
                                                if let Some(ev) = parse_alpaca_ws_event(txt) {
                                                    let _ = ev_tx.send(ev).await;
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | None => {
                                            if !*stop_rx.borrow() {
                                                let _ = ev_tx.try_send(BrokerEvent::Disconnected(format!(
                                                    "{venue_label} trade_updates WS closed"
                                                )));
                                            }
                                            break;
                                        }
                                        Some(Err(err)) => {
                                            if !*stop_rx.borrow() {
                                                let _ = ev_tx.try_send(BrokerEvent::Warning(format!(
                                                    "{venue_label} trade_updates WS error: {err}"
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
                        if !*stop_rx.borrow() {
                            let _ = ev_tx.try_send(BrokerEvent::Warning(format!(
                                "{venue_label} trade_updates WS connect failed: {err}"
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

    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
        if self.venue.is_live() && !self.arm_live_trading {
            bail!("Live trading on {} is not armed", self.venue.label());
        }
        let url = format!("{}{}", self.base_url, path);
        let headers = [
            ("APCA-API-KEY-ID", self.creds.api_key.as_str()),
            ("APCA-API-SECRET-KEY", self.creds.api_secret.as_str()),
            ("Content-Type", "application/json"),
        ];
        let body_bytes = body.map(|b| b.to_string().into_bytes());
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
        let parsed: Value = if resp.body.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&resp.body)
                .unwrap_or_else(|_| json!({ "message": resp.text_lossy() }))
        };
        if !resp.is_success() {
            let msg = parsed
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("Alpaca API error");
            bail!(
                "Alpaca {} HTTP {}: {}",
                self.venue.label(),
                resp.status,
                msg
            );
        }
        Ok(parsed)
    }

    async fn fetch_account(&self) -> Result<BrokerAccountSnapshot> {
        let acct = self.call("GET", "/v2/account", None).await?;
        let cash: f64 = acct
            .get("cash")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0.0);
        let equity: f64 = acct
            .get("equity")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(cash);
        let bp: Option<f64> = acct
            .get("buying_power")
            .and_then(|x| x.as_str())
            .and_then(|s| s.parse().ok());
        let acct_num = acct
            .get("account_number")
            .and_then(|x| x.as_str())
            .unwrap_or(if self.venue.is_live() {
                "ALPACA-LIVE"
            } else {
                "ALPACA-PAPER"
            })
            .to_string();

        let mut positions = BTreeMap::new();
        if let Ok(pv) = self.call("GET", "/v2/positions", None).await {
            if let Some(arr) = pv.as_array() {
                for p in arr {
                    let qty: f64 = p
                        .get("qty")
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
                    let avg: f64 = p
                        .get("avg_entry_price")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0);
                    let cur: f64 = p
                        .get("current_price")
                        .and_then(|x| x.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(avg);
                    positions.insert(
                        sym.clone(),
                        Position {
                            symbol: sym,
                            quantity: qty,
                            avg_cost: avg,
                            market_price: cur,
                            market_value: qty * cur,
                            unrealized_pnl: p
                                .get("unrealized_pl")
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
        cash_balances.insert("USD".to_string(), cash);
        Ok(BrokerAccountSnapshot {
            account_id: acct_num,
            currency: "USD".into(),
            cash,
            equity,
            buying_power: bp,
            positions,
            cash_balances,
        })
    }
}

#[async_trait]
impl BrokerAdapter for AlpacaAdapter {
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
        let otype = match req.order_type {
            OrderType::Market => "market",
            OrderType::Limit => "limit",
            OrderType::Stop => "stop",
            OrderType::StopLimit => "stop_limit",
            OrderType::TrailingStop => "trailing_stop",
        };
        let tif = match req.time_in_force {
            TimeInForce::Gtc => "gtc",
            TimeInForce::Ioc => "ioc",
            TimeInForce::Fok => "fok",
            TimeInForce::Day => "day",
            TimeInForce::Opg => "opg",
            TimeInForce::Cls => "cls",
        };
        let mut payload = json!({
            "symbol": req.symbol.to_uppercase(),
            "qty": req.quantity.to_string(),
            "side": match req.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "type": otype,
            "time_in_force": tif,
        });
        if req.extended_hours {
            payload["extended_hours"] = json!(true);
        }
        if let Some(px) = req.limit_price {
            payload["limit_price"] = json!(px.to_string());
        }
        if let Some(sp) = req.stop_price {
            payload["stop_price"] = json!(sp.to_string());
        }
        if let Some(tp_pct) = req.trailing_pct {
            payload["trail_percent"] = json!(tp_pct.to_string());
        }
        if let (Some(tp), Some(sl)) = (req.take_profit, req.stop_loss) {
            payload["order_class"] = json!("bracket");
            payload["take_profit"] = json!({ "limit_price": tp.to_string() });
            payload["stop_loss"] = json!({ "stop_price": sl.to_string() });
        }
        let val = self.call("POST", "/v2/orders", Some(payload)).await?;
        let ex_id = val.get("id").and_then(|x| x.as_str()).unwrap_or("unknown");
        let status = val
            .get("status")
            .and_then(|x| x.as_str())
            .map(map_alpaca_status)
            .unwrap_or(OrderStatus::Accepted);
        let ts = now_ns();
        let ord = Order {
            id: format!("alp-{ex_id}"),
            client_order_id: req.client_order_id.clone().unwrap_or_default(),
            symbol: req.symbol.to_uppercase(),
            side: req.side,
            order_type: req.order_type,
            quantity: req.quantity,
            filled_qty: val
                .get("filled_qty")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0),
            avg_fill_price: val
                .get("filled_avg_price")
                .and_then(|x| x.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0),
            limit_price: req.limit_price,
            stop_price: req.stop_price,
            trailing_amount: req.trailing_amount,
            trailing_pct: req.trailing_pct,
            take_profit: req.take_profit,
            stop_loss: req.stop_loss,
            oco_group: req.oco_group.clone(),
            time_in_force: req.time_in_force,
            post_only: false,
            queue_ahead_qty: 0.0,
            effective_ts_ns: ts,
            pending_cancel_ts_ns: None,
            parent_algo_id: req.parent_algo_id.clone(),
            extended_hours: req.extended_hours,
            status,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: ts,
            updated_ts_ns: ts,
            reject_reason: None,
            tag: req.tag.clone(),
        };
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
        let ex_id = order_id.strip_prefix("alp-").unwrap_or(order_id);
        let mut payload = json!({});
        if let Some(qty) = new_quantity.filter(|q| *q > 0.0) {
            payload["qty"] = json!(qty.to_string());
        }
        if let Some(lp) = new_limit_price.filter(|p| *p > 0.0) {
            payload["limit_price"] = json!(lp.to_string());
        }
        let val = self
            .call("PATCH", &format!("/v2/orders/{ex_id}"), Some(payload))
            .await?;
        let existing = self.open_orders.remove(order_id);
        let new_id = val
            .get("id")
            .and_then(|x| x.as_str())
            .map(|id| format!("alp-{id}"))
            .unwrap_or_else(|| order_id.to_string());
        let mut ord = existing.unwrap_or_else(|| Order {
            id: new_id.clone(),
            client_order_id: new_id.clone(),
            symbol: val
                .get("symbol")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_uppercase(),
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: new_quantity.unwrap_or(0.0),
            filled_qty: 0.0,
            avg_fill_price: 0.0,
            limit_price: new_limit_price,
            stop_price: None,
            trailing_amount: None,
            trailing_pct: None,
            take_profit: None,
            stop_loss: None,
            oco_group: None,
            time_in_force: TimeInForce::Gtc,
            post_only: false,
            queue_ahead_qty: 0.0,
            effective_ts_ns: now_ns(),
            pending_cancel_ts_ns: None,
            parent_algo_id: None,
            extended_hours: false,
            status: OrderStatus::Accepted,
            fee: 0.0,
            slippage: 0.0,
            created_ts_ns: now_ns(),
            updated_ts_ns: now_ns(),
            reject_reason: None,
            tag: String::new(),
        });
        ord.id = new_id;
        if let Some(qty) = new_quantity.filter(|q| *q > 0.0) {
            ord.quantity = qty;
        }
        if let Some(lp) = new_limit_price.filter(|p| *p > 0.0) {
            ord.limit_price = Some(lp);
        }
        ord.updated_ts_ns = now_ns();
        self.open_orders.insert(ord.id.clone(), ord.clone());
        Ok(ord)
    }

    fn effective_taker_fee_bps(&self) -> f64 {
        0.3
    }

    fn effective_maker_fee_bps(&self) -> f64 {
        0.0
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
        let existing_bid = self
            .open_orders
            .values()
            .find(|o| o.symbol == sym_u && o.side == OrderSide::Buy && o.tag == tag)
            .cloned();
        let existing_ask = self
            .open_orders
            .values()
            .find(|o| o.symbol == sym_u && o.side == OrderSide::Sell && o.tag == tag)
            .cloned();
        let mut out = Vec::new();
        for (side, target_px, target_sz, ex_opt) in [
            (
                OrderSide::Buy,
                bid_price.filter(|p| *p > 0.0 && bid_size > 0.0),
                bid_size,
                existing_bid,
            ),
            (
                OrderSide::Sell,
                ask_price.filter(|p| *p > 0.0 && ask_size > 0.0),
                ask_size,
                existing_ask,
            ),
        ] {
            match (target_px, ex_opt) {
                (Some(px), Some(ex)) => {
                    let same_px = ex
                        .limit_price
                        .map(|old| (old - px).abs() <= 1e-9)
                        .unwrap_or(false);
                    if same_px && target_sz <= ex.quantity + 1e-12 {
                        if let Ok(o) = self.amend_order(&ex.id, Some(px), Some(target_sz)).await {
                            out.push(o);
                            continue;
                        }
                    }
                    let _ = self.cancel_order(&ex.id).await;
                    let mut r =
                        OrderRequest::simple(sym_u.clone(), side, OrderType::Limit, target_sz);
                    r.limit_price = Some(px);
                    r.tag = tag.to_string();
                    out.push(self.submit_order(&r, px).await?);
                }
                (Some(px), None) => {
                    let mut r =
                        OrderRequest::simple(sym_u.clone(), side, OrderType::Limit, target_sz);
                    r.limit_price = Some(px);
                    r.tag = tag.to_string();
                    out.push(self.submit_order(&r, px).await?);
                }
                (None, Some(ex)) => {
                    let _ = self.cancel_order(&ex.id).await;
                }
                (None, None) => {}
            }
        }
        Ok(out)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let ex_id = order_id.strip_prefix("alp-").unwrap_or(order_id);
        self.call("DELETE", &format!("/v2/orders/{ex_id}"), None)
            .await?;
        self.open_orders.remove(order_id);
        Ok(())
    }

    async fn cancel_all(&mut self, _symbol: Option<&str>) -> Result<usize> {
        let n = self.open_orders.len();
        self.call("DELETE", "/v2/orders", None).await?;
        self.open_orders.clear();
        Ok(n)
    }

    async fn flatten_all(&mut self, symbol: Option<&str>) -> Result<Vec<Order>> {
        if let Some(sym) = symbol {
            self.call(
                "DELETE",
                &format!("/v2/positions/{}", sym.to_uppercase()),
                None,
            )
            .await?;
        } else {
            self.call("DELETE", "/v2/positions?cancel_orders=true", None)
                .await?;
            self.open_orders.clear();
        }
        Ok(Vec::new())
    }

    async fn reconcile(&mut self) -> Result<BrokerReconciliation> {
        let acct = self.fetch_account().await?;
        let mut warnings = Vec::new();
        let mut open = Vec::new();

        match self.call("GET", "/v2/orders?status=open", None).await {
            Ok(val) => {
                if let Some(arr) = val.as_array() {
                    self.open_orders.clear();
                    for item in arr {
                        if let Some(ord) = parse_alpaca_order(item) {
                            if ord.status.is_open() {
                                self.open_orders.insert(ord.id.clone(), ord.clone());
                                open.push(ord);
                            }
                        }
                    }
                }
            }
            Err(err) => {
                warnings.push(format!("Alpaca open orders reconcile failed: {err}"));
                open = self.open_orders.values().cloned().collect();
            }
        }

        let mut recent_fills = Vec::new();
        match self.call("GET", "/v2/account/activities/FILL", None).await {
            Ok(val) => {
                if let Some(arr) = val.as_array() {
                    for item in arr {
                        if let Some(f) = parse_alpaca_activity_fill(item) {
                            recent_fills.push(f);
                        }
                    }
                }
            }
            Err(err) => {
                warnings.push(format!("Alpaca fills reconcile failed: {err}"));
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
}
