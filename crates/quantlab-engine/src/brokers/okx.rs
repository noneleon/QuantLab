use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use quantlab_core::{now_ns, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position};
use serde_json::{json, Value};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::time::Duration;

use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerCredentials, BrokerEvent,
    BrokerReconciliation,
};
use crate::http::http_request;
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

pub struct OkxAdapter {
    venue: ExecutionVenue,
    creds: BrokerCredentials,
    passphrase: String,
    base_url: String,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    open_orders: BTreeMap<String, Order>,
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
            arm_live_trading,
            connected: false,
            account_id: None,
            open_orders: BTreeMap::new(),
        })
    }

    fn is_demo(&self) -> bool {
        !self.venue.is_live()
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
        let resp =
            http_request(method, &url, &headers, bytes, Some(Duration::from_secs(10))).await?;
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
        let ord_type = if req.post_only {
            "post_only"
        } else {
            match req.order_type {
                OrderType::Market => "market",
                _ => match req.time_in_force {
                    quantlab_core::TimeInForce::Ioc => "ioc",
                    quantlab_core::TimeInForce::Fok => "fok",
                    _ => "limit",
                },
            }
        };
        let mut payload = json!({
            "instId": req.symbol.to_uppercase(),
            "tdMode": "cash",
            "side": match req.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "ordType": ord_type,
            "sz": req.quantity.to_string(),
        });
        if let Some(px) = req.limit_price {
            payload["px"] = json!(px.to_string());
        }
        let val = self
            .signed_call("POST", "/api/v5/trade/order", Some(payload))
            .await?;
        let ex_id = val
            .pointer("/data/0/ordId")
            .and_then(|x| x.as_str())
            .unwrap_or("unknown");
        let ts = now_ns();
        let ord = Order {
            id: format!("okx-{ex_id}"),
            client_order_id: req.client_order_id.clone().unwrap_or_default(),
            symbol: req.symbol.to_uppercase(),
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
            r.post_only = true;
            r.tag = tag.to_string();
            out.push(self.submit_order(&r, bp).await?);
        }
        if let Some(ap) = ask_price.filter(|p| *p > 0.0 && ask_size > 0.0) {
            let mut r =
                OrderRequest::simple(symbol.into(), OrderSide::Sell, OrderType::Limit, ask_size);
            r.limit_price = Some(ap);
            r.post_only = true;
            r.tag = tag.to_string();
            out.push(self.submit_order(&r, ap).await?);
        }
        Ok(out)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let ex_id = order_id.strip_prefix("okx-").unwrap_or(order_id);
        let sym = self
            .open_orders
            .get(order_id)
            .map(|o| o.symbol.clone())
            .ok_or_else(|| anyhow!("Unknown OKX order id: {order_id}"))?;
        let payload = json!({ "instId": sym, "ordId": ex_id });
        self.signed_call("POST", "/api/v5/trade/cancel-order", Some(payload))
            .await?;
        self.open_orders.remove(order_id);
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
