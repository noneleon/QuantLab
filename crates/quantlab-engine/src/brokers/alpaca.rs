use anyhow::{bail, Result};
use async_trait::async_trait;
use quantlab_core::{
    now_ns, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position, TimeInForce,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerCredentials, BrokerEvent,
    BrokerReconciliation,
};
use crate::http::http_request;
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

pub struct AlpacaAdapter {
    venue: ExecutionVenue,
    creds: BrokerCredentials,
    base_url: String,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    open_orders: BTreeMap<String, Order>,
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
            arm_live_trading,
            connected: false,
            account_id: None,
            open_orders: BTreeMap::new(),
        }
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
        let resp = http_request(
            method,
            &url,
            &headers,
            body_bytes,
            Some(Duration::from_secs(10)),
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
        Ok(BrokerAccountSnapshot {
            account_id: acct_num,
            currency: "USD".into(),
            cash,
            equity,
            buying_power: bp,
            positions,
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
        self.connected = true;
        Ok(acct)
    }

    async fn disconnect(&mut self) -> Result<()> {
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
        };
        let mut payload = json!({
            "symbol": req.symbol.to_uppercase(),
            "qty": req.quantity.to_string(),
            "side": match req.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "type": otype,
            "time_in_force": tif,
        });
        if let Some(px) = req.limit_price {
            payload["limit_price"] = json!(px.to_string());
        }
        if let Some(sp) = req.stop_price {
            payload["stop_price"] = json!(sp.to_string());
        }
        if let Some(tp_pct) = req.trailing_pct {
            payload["trail_percent"] = json!(tp_pct.to_string());
        }
        if req.take_profit.is_some() && req.stop_loss.is_some() {
            payload["order_class"] = json!("bracket");
            payload["take_profit"] = json!({ "limit_price": req.take_profit.unwrap().to_string() });
            payload["stop_loss"] = json!({ "stop_price": req.stop_loss.unwrap().to_string() });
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

    async fn replace_quotes(
        &mut self,
        symbol: &str,
        bid_price: Option<f64>,
        bid_size: f64,
        ask_price: Option<f64>,
        ask_size: f64,
        tag: &str,
    ) -> Result<Vec<Order>> {
        let _ = self.cancel_all(Some(symbol)).await;
        let mut out = Vec::new();
        if let Some(bp) = bid_price.filter(|p| *p > 0.0 && bid_size > 0.0) {
            let mut r =
                OrderRequest::simple(symbol.into(), OrderSide::Buy, OrderType::Limit, bid_size);
            r.limit_price = Some(bp);
            r.tag = tag.to_string();
            out.push(self.submit_order(&r, bp).await?);
        }
        if let Some(ap) = ask_price.filter(|p| *p > 0.0 && ask_size > 0.0) {
            let mut r =
                OrderRequest::simple(symbol.into(), OrderSide::Sell, OrderType::Limit, ask_size);
            r.limit_price = Some(ap);
            r.tag = tag.to_string();
            out.push(self.submit_order(&r, ap).await?);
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
        Ok(BrokerReconciliation {
            account: acct,
            open_orders: self.open_orders.values().cloned().collect(),
            recent_fills: Vec::new(),
            warnings: Vec::new(),
        })
    }

    async fn poll_event(&mut self, wait: Duration) -> Result<Option<BrokerEvent>> {
        if !wait.is_zero() {
            tokio::time::sleep(wait.min(Duration::from_millis(25))).await;
        }
        Ok(None)
    }
}
