use anyhow::Result;
use chrono::{Timelike, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

use crate::brokers::SecretVault;
use crate::http::{http_request, validate_loopback_http_override};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertChannelKind {
    Webhook,
    Telegram,
    Discord,
    Slack,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertChannelConfig {
    pub id: String,
    pub kind: AlertChannelKind,
    pub label: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Opaque OS Keyring profile ID holding `webhook_url` (or `bot_token` for Telegram).
    pub secret_profile_id: String,
    /// Non-secret target chat ID required only for Telegram Bot API.
    #[serde(default)]
    pub telegram_chat_id: String,
    /// Optional loopback-only override URL used strictly in tests (`allow_loopback_overrides = true`).
    #[serde(default)]
    pub loopback_override_url: Option<String>,
}

fn default_true() -> bool {
    true
}

fn default_dedup_secs() -> u64 {
    60
}

fn default_eod_hour() -> u8 {
    21
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertConfig {
    pub enabled: bool,
    #[serde(default = "default_dedup_secs")]
    pub dedup_window_secs: u64,
    #[serde(default = "default_eod_hour")]
    pub eod_summary_hour_utc: u8,
    pub channels: Vec<AlertChannelConfig>,
}

impl Default for AlertConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dedup_window_secs: default_dedup_secs(),
            eod_summary_hour_utc: default_eod_hour(),
            channels: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertSeverity {
    Info,
    Warn,
    Critical,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertEvent {
    pub dedup_key: String,
    pub kind: String,
    pub severity: AlertSeverity,
    pub title: String,
    pub message: String,
    #[serde(default)]
    pub session_id: Option<String>,
    pub ts_rfc3339: String,
}

impl AlertEvent {
    pub fn new(
        dedup_key: impl Into<String>,
        kind: impl Into<String>,
        severity: AlertSeverity,
        title: impl Into<String>,
        message: impl Into<String>,
        session_id: Option<String>,
    ) -> Self {
        Self {
            dedup_key: dedup_key.into(),
            kind: kind.into(),
            severity,
            title: title.into(),
            message: message.into(),
            session_id,
            ts_rfc3339: Utc::now().to_rfc3339(),
        }
    }

    pub fn should_send_eod_summary(
        hour_utc: u8,
        configured_hour_utc: u8,
        already_sent_today: bool,
    ) -> bool {
        !already_sent_today && hour_utc == configured_hour_utc
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertDeliveryResult {
    pub channel_id: String,
    pub kind: AlertChannelKind,
    pub ok: bool,
    pub detail: String,
}

/// Non-blocking rate-deduplicated multi-channel ops alerting dispatcher.
/// Never stores webhook URLs or bot tokens in plaintext SQLite — resolves them from `SecretVault`.
#[derive(Clone)]
pub struct AlertDispatcher {
    tx: mpsc::Sender<AlertEvent>,
    config: Arc<parking_lot::RwLock<AlertConfig>>,
    vault: Arc<dyn SecretVault>,
    dedup_cache: Arc<DashMap<String, Instant>>,
    allow_loopback_overrides: bool,
}

impl AlertDispatcher {
    pub fn new(
        initial_cfg: AlertConfig,
        vault: Arc<dyn SecretVault>,
        allow_loopback_overrides: bool,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<AlertEvent>(128);
        let config = Arc::new(parking_lot::RwLock::new(initial_cfg));
        let dedup_cache = Arc::new(DashMap::<String, Instant>::new());

        let cfg_bg = config.clone();
        let vault_bg = vault.clone();
        let dedup_bg = dedup_cache.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                while let Some(ev) = rx.recv().await {
                    let cfg = cfg_bg.read().clone();
                    if !cfg.enabled || cfg.channels.is_empty() {
                        continue;
                    }
                    if should_dedup(
                        &dedup_bg,
                        &ev.dedup_key,
                        Duration::from_secs(cfg.dedup_window_secs),
                    ) {
                        continue;
                    }
                    let _ =
                        dispatch_to_channels(&cfg, &ev, &vault_bg, allow_loopback_overrides).await;
                }
            });
        }

        Self {
            tx,
            config,
            vault,
            dedup_cache,
            allow_loopback_overrides,
        }
    }

    pub fn update_config(&self, cfg: AlertConfig) {
        *self.config.write() = cfg;
    }

    pub fn get_config(&self) -> AlertConfig {
        self.config.read().clone()
    }

    /// Enqueues an alert without blocking hot execution paths.
    pub fn emit(&self, ev: AlertEvent) {
        let _ = self.tx.try_send(ev);
    }

    /// Dispatches a test alert synchronously and returns per-channel delivery outcomes.
    pub async fn send_now(&self, ev: &AlertEvent) -> Vec<AlertDeliveryResult> {
        let cfg = self.config.read().clone();
        dispatch_to_channels(&cfg, ev, &self.vault, self.allow_loopback_overrides).await
    }

    /// Helper for periodic End-of-Day PnL summary checks.
    pub fn is_eod_due(&self, already_sent_today: bool) -> bool {
        let cfg = self.config.read();
        AlertEvent::should_send_eod_summary(
            Utc::now().hour() as u8,
            cfg.eod_summary_hour_utc,
            already_sent_today,
        )
    }

    pub fn clear_dedup(&self) {
        self.dedup_cache.clear();
    }
}

fn should_dedup(cache: &DashMap<String, Instant>, key: &str, window: Duration) -> bool {
    if window.is_zero() {
        return false;
    }
    let now = Instant::now();
    if let Some(prev) = cache.get(key) {
        if now.duration_since(*prev) < window {
            return true;
        }
    }
    cache.insert(key.to_string(), now);
    false
}

fn resolve_target_url(
    ch: &AlertChannelConfig,
    vault: &Arc<dyn SecretVault>,
    allow_loopback_overrides: bool,
) -> Result<(String, serde_json::Value)> {
    let text = |ev: &AlertEvent| format!("[{:?}] {}\n{}", ev.severity, ev.title, ev.message);
    let _ = text;
    if let Some(raw_ovr) = ch
        .loopback_override_url
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        if !allow_loopback_overrides {
            anyhow::bail!("Alert loopback_override_url disabled unless QUANTLAB_ALLOW_LOOPBACK_TEST_OVERRIDES=1");
        }
        let base = validate_loopback_http_override(raw_ovr)?;
        return Ok((base, json!({})));
    }
    match ch.kind {
        AlertChannelKind::Telegram => {
            let token = vault
                .get_secret(&ch.secret_profile_id, "bot_token")?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Missing Telegram bot_token in vault for '{}'",
                        ch.secret_profile_id
                    )
                })?;
            Ok((
                format!("https://api.telegram.org/bot{token}/sendMessage"),
                json!({ "chat_id": ch.telegram_chat_id }),
            ))
        }
        _ => {
            let url = vault
                .get_secret(&ch.secret_profile_id, "webhook_url")?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "Missing webhook_url in vault for '{}'",
                        ch.secret_profile_id
                    )
                })?;
            Ok((url, json!({})))
        }
    }
}

async fn dispatch_to_channels(
    cfg: &AlertConfig,
    ev: &AlertEvent,
    vault: &Arc<dyn SecretVault>,
    allow_loopback_overrides: bool,
) -> Vec<AlertDeliveryResult> {
    let mut results = Vec::new();
    let formatted = format!("[{:?}] {} — {}", ev.severity, ev.title, ev.message);

    for ch in &cfg.channels {
        if !ch.enabled {
            continue;
        }
        let res = match resolve_target_url(ch, vault, allow_loopback_overrides) {
            Err(e) => AlertDeliveryResult {
                channel_id: ch.id.clone(),
                kind: ch.kind,
                ok: false,
                detail: e.to_string(),
            },
            Ok((url, _meta)) => {
                let payload = match ch.kind {
                    AlertChannelKind::Webhook => json!({
                        "event": ev,
                        "text": formatted,
                    }),
                    AlertChannelKind::Discord => json!({
                        "content": formatted,
                    }),
                    AlertChannelKind::Slack => json!({
                        "text": formatted,
                    }),
                    AlertChannelKind::Telegram => json!({
                        "chat_id": ch.telegram_chat_id,
                        "text": formatted,
                    }),
                };
                match http_request(
                    "POST",
                    &url,
                    &[("Content-Type", "application/json")],
                    Some(payload.to_string().into_bytes()),
                    Some(Duration::from_secs(6)),
                )
                .await
                {
                    Ok(resp) if resp.is_success() => AlertDeliveryResult {
                        channel_id: ch.id.clone(),
                        kind: ch.kind,
                        ok: true,
                        detail: format!("HTTP {}", resp.status),
                    },
                    Ok(resp) => AlertDeliveryResult {
                        channel_id: ch.id.clone(),
                        kind: ch.kind,
                        ok: false,
                        detail: format!("HTTP {}", resp.status),
                    },
                    Err(e) => AlertDeliveryResult {
                        channel_id: ch.id.clone(),
                        kind: ch.kind,
                        ok: false,
                        detail: e.to_string(),
                    },
                }
            }
        };
        results.push(res);
    }
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::InMemoryVault;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn alert_dispatcher_delivers_multi_channel_payloads_and_deduplicates() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let seen_bg = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let sb = seen_bg.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    sb.lock()
                        .await
                        .push(String::from_utf8_lossy(&buf[..n]).to_string());
                    let _ = s
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .await;
                });
            }
        });

        let vault: Arc<dyn SecretVault> = Arc::new(InMemoryVault::new());
        let url = format!("http://127.0.0.1:{port}");
        let cfg = AlertConfig {
            enabled: true,
            dedup_window_secs: 60,
            eod_summary_hour_utc: 21,
            channels: vec![
                AlertChannelConfig {
                    id: "wh1".into(),
                    kind: AlertChannelKind::Webhook,
                    label: "Ops Hook".into(),
                    enabled: true,
                    secret_profile_id: "p1".into(),
                    telegram_chat_id: String::new(),
                    loopback_override_url: Some(url.clone()),
                },
                AlertChannelConfig {
                    id: "dc1".into(),
                    kind: AlertChannelKind::Discord,
                    label: "Discord Ops".into(),
                    enabled: true,
                    secret_profile_id: "p2".into(),
                    telegram_chat_id: String::new(),
                    loopback_override_url: Some(url.clone()),
                },
                AlertChannelConfig {
                    id: "sl1".into(),
                    kind: AlertChannelKind::Slack,
                    label: "Slack Ops".into(),
                    enabled: true,
                    secret_profile_id: "p3".into(),
                    telegram_chat_id: String::new(),
                    loopback_override_url: Some(url.clone()),
                },
                AlertChannelConfig {
                    id: "tg1".into(),
                    kind: AlertChannelKind::Telegram,
                    label: "Telegram Ops".into(),
                    enabled: true,
                    secret_profile_id: "p4".into(),
                    telegram_chat_id: "12345".into(),
                    loopback_override_url: Some(url),
                },
            ],
        };
        let disp = AlertDispatcher::new(cfg, vault, true);
        let ev = AlertEvent::new(
            "kill:sess-1",
            "kill_switch",
            AlertSeverity::Critical,
            "Kill Switch Triggered",
            "Flattened all positions",
            Some("sess-1".into()),
        );
        // Emit twice rapidly — dedup window must suppress the second flood!
        disp.emit(ev.clone());
        disp.emit(ev.clone());
        tokio::time::sleep(Duration::from_millis(120)).await;
        let received = seen.lock().await;
        assert_eq!(
            received.len(),
            4,
            "Expected exactly 4 channel deliveries (deduped 2nd emit), got {}",
            received.len()
        );
        assert!(received.iter().any(|r| r.contains("\"content\""))); // Discord
        assert!(received.iter().any(|r| r.contains("\"chat_id\":\"12345\""))); // Telegram
        assert!(AlertEvent::should_send_eod_summary(21, 21, false));
        assert!(!AlertEvent::should_send_eod_summary(21, 21, true));
    }
}
