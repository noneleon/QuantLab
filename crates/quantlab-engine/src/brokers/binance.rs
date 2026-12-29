use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use quantlab_core::{
    now_ns, Fill, Order, OrderRequest, OrderSide, OrderStatus, OrderType, Position, TimeInForce,
};
use serde_json::Value;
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
        TimeInForce::Day => "GTC",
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

struct BinanceRestCore {
    venue: ExecutionVenue,
    is_futures: bool,
    creds: BrokerCredentials,
    base_url: String,
    arm_live_trading: bool,
    connected: bool,
    account_id: Option<String>,
    listen_key: Option<String>,
    open_orders: BTreeMap<String, Order>,
    seq: u64,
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
            arm_live_trading,
            connected: false,
            account_id: None,
            listen_key: None,
            open_orders: BTreeMap::new(),
            seq: 0,
        }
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
        let resp =
            http_request(method, &url, &headers, None, Some(Duration::from_secs(10))).await?;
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
        })
    }

    async fn create_listen_key(&mut self) {
        let url = format!("{}{}", self.base_url, self.listen_key_path());
        let headers = [("X-MBX-APIKEY", self.creds.api_key.as_str())];
        if let Ok(resp) =
            http_request("POST", &url, &headers, None, Some(Duration::from_secs(5))).await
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
        self.account_id = Some(acct.account_id.clone());
        self.create_listen_key().await;
        self.connected = true;
        Ok(acct)
    }

    async fn submit_order(&mut self, req: &OrderRequest) -> Result<Order> {
        self.seq += 1;
        let cid = req
            .client_order_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("ql-{}-{}", timestamp_ms(), self.seq));
        let params = build_binance_order_params(req, self.is_futures, timestamp_ms(), &cid);
        let val = self
            .signed_request("POST", self.order_path(), &params)
            .await?;
        let ord = self.parse_order_response(req, &cid, &val);
        if ord.status.is_open() {
            self.open_orders.insert(ord.id.clone(), ord.clone());
        }

        // Attach bracket TP/SL protective exit legs if requested
        if req.take_profit.is_some() || req.stop_loss.is_some() {
            let exit_side = match req.side {
                OrderSide::Buy => OrderSide::Sell,
                OrderSide::Sell => OrderSide::Buy,
            };
            if let Some(tp) = req.take_profit {
                let mut tp_req = OrderRequest::simple(
                    req.symbol.clone(),
                    exit_side,
                    OrderType::Limit,
                    req.quantity,
                );
                tp_req.limit_price = Some(tp);
                tp_req.tag = format!("{}:tp", req.tag);
                let _ = self
                    .signed_request(
                        "POST",
                        self.order_path(),
                        &build_binance_order_params(
                            &tp_req,
                            self.is_futures,
                            timestamp_ms(),
                            &format!("{cid}-tp"),
                        ),
                    )
                    .await;
            }
            if let Some(sl) = req.stop_loss {
                let mut sl_req = OrderRequest::simple(
                    req.symbol.clone(),
                    exit_side,
                    OrderType::Stop,
                    req.quantity,
                );
                sl_req.stop_price = Some(sl);
                sl_req.tag = format!("{}:sl", req.tag);
                let _ = self
                    .signed_request(
                        "POST",
                        self.order_path(),
                        &build_binance_order_params(
                            &sl_req,
                            self.is_futures,
                            timestamp_ms(),
                            &format!("{cid}-sl"),
                        ),
                    )
                    .await;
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
        let _ = self.cancel_all(Some(symbol)).await;
        let mut placed = Vec::new();
        if let Some(bp) = bid_price.filter(|p| *p > 0.0 && bid_size > 0.0) {
            let mut req =
                OrderRequest::simple(symbol.into(), OrderSide::Buy, OrderType::Limit, bid_size);
            req.limit_price = Some(bp);
            req.post_only = true;
            req.tag = tag.to_string();
            placed.push(self.submit_order(&req).await?);
        }
        if let Some(ap) = ask_price.filter(|p| *p > 0.0 && ask_size > 0.0) {
            let mut req =
                OrderRequest::simple(symbol.into(), OrderSide::Sell, OrderType::Limit, ask_size);
            req.limit_price = Some(ap);
            req.post_only = true;
            req.tag = tag.to_string();
            placed.push(self.submit_order(&req).await?);
        }
        Ok(placed)
    }

    async fn cancel_order(&mut self, order_id: &str) -> Result<()> {
        let clean_id = order_id
            .strip_prefix("bn-")
            .or_else(|| order_id.strip_prefix("bf-"))
            .unwrap_or(order_id);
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
        self.signed_request("DELETE", self.order_path(), &params)
            .await?;
        if let Some(o) = self.open_orders.get_mut(order_id) {
            o.status = OrderStatus::Cancelled;
            o.updated_ts_ns = now_ns();
        }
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
        Ok(BrokerReconciliation {
            account: acct,
            open_orders: open,
            recent_fills: Vec::new(),
            warnings: Vec::new(),
        })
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
        self.core.connected = false;
        self.core.listen_key = None;
        Ok(())
    }
    async fn subscribe_market_data(&mut self, _symbols: &[String], _depth_l2: bool) -> Result<()> {
        Ok(())
    }
    async fn submit_order(&mut self, req: &OrderRequest, _ref_price: f64) -> Result<Order> {
        self.core.submit_order(req).await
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
        if !wait.is_zero() {
            tokio::time::sleep(wait.min(Duration::from_millis(25))).await;
        }
        Ok(None)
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
        self.core.connected = false;
        self.core.listen_key = None;
        Ok(())
    }
    async fn subscribe_market_data(&mut self, _symbols: &[String], _depth_l2: bool) -> Result<()> {
        Ok(())
    }
    async fn submit_order(&mut self, req: &OrderRequest, _ref_price: f64) -> Result<Order> {
        self.core.submit_order(req).await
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
        if !wait.is_zero() {
            tokio::time::sleep(wait.min(Duration::from_millis(25))).await;
        }
        Ok(None)
    }
}
