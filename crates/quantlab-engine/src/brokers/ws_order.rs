use dashmap::DashMap;
use parking_lot::RwLock;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

/// Categorizes WebSocket order-entry failures into recoverable transport errors
/// (eligible for transparent REST fallback) vs. authoritative exchange rejections
/// (must surface immediately without re-submitting over REST).
#[derive(Debug, Clone)]
pub enum WsRpcError {
    Transport(String),
    Rejected(String),
}

impl std::fmt::Display for WsRpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(msg) => write!(f, "WS transport error: {msg}"),
            Self::Rejected(msg) => write!(f, "{msg}"),
        }
    }
}

type PendingSender = oneshot::Sender<std::result::Result<Value, WsRpcError>>;

struct WsOrderChannelInner {
    ready: AtomicBool,
    dms_armed: AtomicBool,
    seq: AtomicU64,
    timeout_ms: AtomicU64,
    last_rtt_bits: AtomicU64,
    ewma_rtt_bits: AtomicU64,
    ws_orders_total: AtomicU64,
    rest_fallbacks_total: AtomicU64,
    outbound_tx: RwLock<Option<mpsc::Sender<String>>>,
    pending: DashMap<String, (Instant, PendingSender)>,
}

/// Persistent request/response correlation multiplexer for exchange WebSocket Trade APIs
/// (Deribit JSON-RPC v2, Bybit V5 `/v5/trade`, OKX V5 Private WS, and Binance WS-API v3).
#[derive(Clone)]
pub struct WsOrderChannel {
    inner: Arc<WsOrderChannelInner>,
}

impl Default for WsOrderChannel {
    fn default() -> Self {
        Self::new(Duration::from_millis(2_500))
    }
}

fn id_value_to_key(v: &Value) -> Option<String> {
    if let Some(s) = v.as_str() {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(n) = v.as_u64() {
        return Some(n.to_string());
    }
    if let Some(i) = v.as_i64() {
        return Some(i.to_string());
    }
    None
}

fn extract_rejection_reason(val: &Value) -> Option<String> {
    // 1. JSON-RPC 2.0 (Deribit)
    if let Some(err) = val.get("error") {
        if !err.is_null() {
            let code = err.get("code").and_then(|c| c.as_i64()).unwrap_or(-1);
            let msg = err
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("JSON-RPC error");
            return Some(format!("Deribit WS RPC error ({code}): {msg}"));
        }
    }
    // 2. Bybit V5 Trade WS (`retCode` != 0)
    if let Some(ret_code) = val.get("retCode").and_then(|c| c.as_i64()) {
        if ret_code != 0 {
            let msg = val
                .get("retMsg")
                .and_then(|m| m.as_str())
                .unwrap_or("Bybit WS trade error");
            return Some(format!("Bybit WS trade rejected ({ret_code}): {msg}"));
        }
    }
    // 3. OKX V5 Private Trade WS (`code` != "0")
    if let Some(code) = val.get("code").and_then(|c| c.as_str()) {
        if code != "0" {
            let sub_msg = val
                .pointer("/data/0/sMsg")
                .and_then(|m| m.as_str())
                .filter(|s| !s.is_empty());
            let msg = sub_msg
                .or_else(|| val.get("msg").and_then(|m| m.as_str()))
                .unwrap_or("OKX WS trade error");
            return Some(format!("OKX WS trade rejected ({code}): {msg}"));
        }
    }
    // 4. Binance WS-API (`status` != 200)
    if let Some(status) = val.get("status").and_then(|s| s.as_i64()) {
        if status != 200 {
            let msg = val
                .pointer("/error/msg")
                .and_then(|m| m.as_str())
                .unwrap_or("Binance WS-API error");
            let code = val
                .pointer("/error/code")
                .and_then(|c| c.as_i64())
                .unwrap_or(status);
            return Some(format!(
                "Binance WS-API rejected (HTTP {status} / {code}): {msg}"
            ));
        }
    }
    None
}

impl WsOrderChannel {
    pub fn new(timeout: Duration) -> Self {
        let ms = (timeout.as_millis() as u64).max(25);
        Self {
            inner: Arc::new(WsOrderChannelInner {
                ready: AtomicBool::new(false),
                dms_armed: AtomicBool::new(false),
                seq: AtomicU64::new(1_000),
                timeout_ms: AtomicU64::new(ms),
                last_rtt_bits: AtomicU64::new(0.0_f64.to_bits()),
                ewma_rtt_bits: AtomicU64::new(0.0_f64.to_bits()),
                ws_orders_total: AtomicU64::new(0),
                rest_fallbacks_total: AtomicU64::new(0),
                outbound_tx: RwLock::new(None),
                pending: DashMap::new(),
            }),
        }
    }

    pub fn set_timeout(&self, timeout: Duration) {
        let ms = (timeout.as_millis() as u64).max(25);
        self.inner.timeout_ms.store(ms, Ordering::Relaxed);
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.inner.timeout_ms.load(Ordering::Relaxed))
    }

    pub fn attach_outbound(&self, tx: mpsc::Sender<String>) {
        *self.inner.outbound_tx.write() = Some(tx);
    }

    pub fn mark_ready(&self) {
        self.inner.ready.store(true, Ordering::Release);
    }

    pub fn set_dms_armed(&self, armed: bool) {
        self.inner.dms_armed.store(armed, Ordering::Release);
    }

    pub fn is_dms_armed(&self) -> bool {
        self.inner.dms_armed.load(Ordering::Acquire)
    }

    pub fn is_ready(&self) -> bool {
        self.inner.ready.load(Ordering::Acquire) && self.inner.outbound_tx.read().is_some()
    }

    pub fn order_transport_mode(&self) -> &'static str {
        if self.is_ready() {
            "ws_trade"
        } else {
            "rest_fallback"
        }
    }

    pub fn next_numeric_id(&self) -> u64 {
        self.inner.seq.fetch_add(1, Ordering::Relaxed)
    }

    pub fn next_string_id(&self, prefix: &str) -> String {
        let n = self.next_numeric_id();
        format!("{prefix}-{n}")
    }

    pub fn last_rtt_us(&self) -> f64 {
        f64::from_bits(self.inner.last_rtt_bits.load(Ordering::Relaxed))
    }

    pub fn ewma_rtt_us(&self) -> f64 {
        f64::from_bits(self.inner.ewma_rtt_bits.load(Ordering::Relaxed))
    }

    pub fn ws_orders_total(&self) -> u64 {
        self.inner.ws_orders_total.load(Ordering::Relaxed)
    }

    pub fn rest_fallbacks_total(&self) -> u64 {
        self.inner.rest_fallbacks_total.load(Ordering::Relaxed)
    }

    pub fn record_rest_fallback(&self) {
        self.inner
            .rest_fallbacks_total
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_rtt_us(&self, rtt_us: f64) {
        if !rtt_us.is_finite() || rtt_us < 0.0 {
            return;
        }
        self.inner
            .last_rtt_bits
            .store(rtt_us.to_bits(), Ordering::Relaxed);
        let prev = self.ewma_rtt_us();
        let next = if prev <= 0.0 {
            rtt_us
        } else {
            0.25 * rtt_us + 0.75 * prev
        };
        self.inner
            .ewma_rtt_bits
            .store(next.to_bits(), Ordering::Relaxed);
    }

    /// Marks the WebSocket trade channel disconnected and immediately fails any pending
    /// requests with `WsRpcError::Transport` so callers fall back to REST without waiting.
    pub fn mark_disconnected(&self, reason: &str) {
        self.inner.ready.store(false, Ordering::Release);
        self.inner.dms_armed.store(false, Ordering::Release);
        *self.inner.outbound_tx.write() = None;
        let keys: Vec<String> = self.inner.pending.iter().map(|e| e.key().clone()).collect();
        for k in keys {
            if let Some((_, (_, tx))) = self.inner.pending.remove(&k) {
                let _ = tx.send(Err(WsRpcError::Transport(reason.to_string())));
            }
        }
    }

    /// Enqueues a fire-and-forget control frame (e.g., Dead-Man's Switch or heartbeat reply).
    pub fn send_control(&self, raw_json: String) -> bool {
        let tx_opt = self.inner.outbound_tx.read().clone();
        if let Some(tx) = tx_opt {
            tx.try_send(raw_json).is_ok()
        } else {
            false
        }
    }

    /// Dispatches a correlated JSON frame over the active WebSocket Trade API and awaits its
    /// matching response by `req_id`.
    pub async fn request_json(
        &self,
        req_id: String,
        frame: Value,
    ) -> std::result::Result<Value, WsRpcError> {
        if !self.inner.ready.load(Ordering::Acquire) {
            return Err(WsRpcError::Transport(
                "WebSocket trade channel is not authenticated/ready".into(),
            ));
        }
        let tx_opt = self.inner.outbound_tx.read().clone();
        let Some(outbound) = tx_opt else {
            return Err(WsRpcError::Transport(
                "WebSocket trade outbound writer is closed".into(),
            ));
        };
        let (tx, rx) = oneshot::channel();
        let started = Instant::now();
        self.inner.pending.insert(req_id.clone(), (started, tx));
        if outbound.send(frame.to_string()).await.is_err() {
            self.inner.pending.remove(&req_id);
            self.inner.ready.store(false, Ordering::Release);
            return Err(WsRpcError::Transport(
                "Failed to write frame to WebSocket trade channel".into(),
            ));
        }
        match tokio::time::timeout(self.timeout(), rx).await {
            Ok(Ok(Ok(val))) => {
                let rtt_us = started.elapsed().as_secs_f64() * 1_000_000.0;
                self.record_rtt_us(rtt_us);
                self.inner.ws_orders_total.fetch_add(1, Ordering::Relaxed);
                Ok(val)
            }
            Ok(Ok(Err(err))) => {
                let rtt_us = started.elapsed().as_secs_f64() * 1_000_000.0;
                self.record_rtt_us(rtt_us);
                Err(err)
            }
            Ok(Err(_)) => {
                self.inner.pending.remove(&req_id);
                Err(WsRpcError::Transport(
                    "WebSocket trade correlation channel closed".into(),
                ))
            }
            Err(_) => {
                self.inner.pending.remove(&req_id);
                Err(WsRpcError::Transport(format!(
                    "WebSocket trade request '{req_id}' timed out after {:?}",
                    self.timeout()
                )))
            }
        }
    }

    /// Attempts to match an inbound WebSocket JSON message to a pending order-entry request.
    /// Returns `true` if the frame resolved an in-flight `request_json` call.
    pub fn try_resolve_response(&self, val: &Value) -> bool {
        let key = val
            .get("reqId")
            .and_then(id_value_to_key)
            .or_else(|| val.get("req_id").and_then(id_value_to_key))
            .or_else(|| val.get("id").and_then(id_value_to_key));
        let Some(k) = key else {
            return false;
        };
        let Some((_, (_, tx))) = self.inner.pending.remove(&k) else {
            return false;
        };
        if let Some(reason) = extract_rejection_reason(val) {
            let _ = tx.send(Err(WsRpcError::Rejected(reason)));
        } else {
            let _ = tx.send(Ok(val.clone()));
        }
        true
    }
}

/// Returns `true` when `url` points to a local `127.0.0.1` or `localhost` mock HTTP endpoint.
pub fn is_loopback_http_url(url: &str) -> bool {
    let t = url.trim();
    t.starts_with("http://127.0.0.1") || t.starts_with("http://localhost")
}

/// Returns `true` when `url` points to a local `ws://127.0.0.1` or `ws://localhost` mock WS endpoint.
pub fn is_loopback_ws_url(url: &str) -> bool {
    let t = url.trim();
    t.starts_with("ws://127.0.0.1") || t.starts_with("ws://localhost")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn correlates_out_of_order_ws_responses_and_distinguishes_rejection_from_disconnect() {
        let ch = WsOrderChannel::new(Duration::from_millis(500));
        let (tx, mut rx) = mpsc::channel::<String>(16);
        ch.attach_outbound(tx);
        ch.mark_ready();
        assert_eq!(ch.order_transport_mode(), "ws_trade");

        let ch_server = ch.clone();
        tokio::spawn(async move {
            let f1: Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
            let f2: Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
            let id1 = f1["reqId"].as_str().unwrap().to_string();
            let id2 = f2["id"].as_u64().unwrap();
            // Reply out of order: id2 first (rejected), then id1 (accepted)
            assert!(ch_server.try_resolve_response(&json!({
                "id": id2,
                "error": { "code": 10009, "message": "not_enough_funds" }
            })));
            assert!(ch_server.try_resolve_response(&json!({
                "reqId": id1,
                "retCode": 0,
                "result": { "orderId": "ord-1" }
            })));
        });

        let id1 = ch.next_string_id("byb");
        let id2 = ch.next_numeric_id();
        let (r1, r2) = tokio::join!(
            ch.request_json(id1.clone(), json!({ "reqId": id1, "op": "order.create" })),
            ch.request_json(
                id2.to_string(),
                json!({ "id": id2, "method": "private/buy" })
            ),
        );
        assert_eq!(r1.unwrap()["result"]["orderId"], "ord-1");
        assert!(matches!(r2, Err(WsRpcError::Rejected(msg)) if msg.contains("not_enough_funds")));
        assert!(ch.ewma_rtt_us() > 0.0);
        assert_eq!(ch.ws_orders_total(), 1);

        ch.mark_disconnected("socket closed");
        assert_eq!(ch.order_transport_mode(), "rest_fallback");
        let r3 = ch.request_json("x-3".into(), json!({ "id": "x-3" })).await;
        assert!(matches!(r3, Err(WsRpcError::Transport(_))));
    }
}
