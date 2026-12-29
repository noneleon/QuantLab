use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use quantlab_core::{
    now_ns, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position, TimeInForce,
};
use serde_json::{json, Value};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::brokers::{
    BrokerAccountSnapshot, BrokerAdapter, BrokerCapabilities, BrokerCredentials, BrokerEvent,
    BrokerReconciliation,
};
use crate::http::http_request;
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

pub struct BybitAdapter {
    venue: ExecutionVenue,
    creds: BrokerCredentials,
    base_url: String,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    open_orders: BTreeMap<String, Order>,
    category: &'static str,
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
            arm_live_trading,
            connected: false,
            account_id: None,
            open_orders: BTreeMap::new(),
            category: "linear",
        }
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
        let resp = http_request(
            method,
            &url,
            &headers,
            body_bytes,
            Some(Duration::from_secs(10)),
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
            "category": self.category,
            "symbol": req.symbol.to_uppercase(),
            "side": match req.side { OrderSide::Buy => "Buy", OrderSide::Sell => "Sell" },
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
        let val = self
            .signed_call("POST", "/v5/order/create", "", Some(payload))
            .await?;
        let ex_id = val
            .pointer("/result/orderId")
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
        let ex_id = order_id.strip_prefix("byb-").unwrap_or(order_id);
        let sym = self
            .open_orders
            .get(order_id)
            .map(|o| o.symbol.clone())
            .ok_or_else(|| anyhow!("Unknown Bybit order id: {order_id}"))?;
        let payload = json!({
            "category": self.category,
            "symbol": sym,
            "orderId": ex_id,
        });
        self.signed_call("POST", "/v5/order/cancel", "", Some(payload))
            .await?;
        self.open_orders.remove(order_id);
        Ok(())
    }

    async fn cancel_all(&mut self, symbol: Option<&str>) -> Result<usize> {
        let mut payload = json!({ "category": self.category });
        if let Some(s) = symbol {
            payload["symbol"] = json!(s.to_uppercase());
        }
        self.signed_call("POST", "/v5/order/cancel-all", "", Some(payload))
            .await?;
        let before = self.open_orders.len();
        if let Some(s) = symbol {
            let su = s.to_uppercase();
            self.open_orders.retain(|_, o| o.symbol != su);
        } else {
            self.open_orders.clear();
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
