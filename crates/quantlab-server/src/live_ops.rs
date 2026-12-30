use chrono::{DateTime, Timelike, Utc};
use quantlab_core::ExchangeCalendar;
use quantlab_engine::alerting::{AlertEvent, AlertSeverity};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

use crate::routes::AppState;

/// Optional unattended trading lifecycle policy persisted in SQLite `settings`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionSchedulePolicy {
    pub enabled: bool,
    pub exchange_calendar: ExchangeCalendar,
    pub auto_reconcile_at_close: bool,
    pub auto_start_minutes_before_open: u32,
}

impl Default for SessionSchedulePolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            exchange_calendar: ExchangeCalendar::Nyse,
            auto_reconcile_at_close: true,
            auto_start_minutes_before_open: 15,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct LiveOpsTickOutcome {
    pub eod_summary_sent: bool,
    pub eod_date_ymd: Option<String>,
    pub close_audit_logged: bool,
    pub active_sessions_seen: usize,
}

/// Evaluates one deterministic 1-minute live-ops tick:
/// - Dispatches deduplicated daily EOD PnL / Drawdown / VaR_99 alert digest once per UTC date.
/// - Records market-close reconciliation audit events when `SessionSchedulePolicy` is enabled.
pub fn tick_live_ops_once(state: &AppState, now_utc: DateTime<Utc>) -> LiveOpsTickOutcome {
    let mut outcome = LiveOpsTickOutcome::default();
    let sessions = state.paper.list();
    outcome.active_sessions_seen = sessions.len();
    let today_ymd = now_utc.format("%Y-%m-%d").to_string();

    // 1. Persisted daily EOD alert summary (strictly once per UTC date across restarts).
    let already_sent = state.db.get_last_eod_summary_date().as_deref() == Some(today_ymd.as_str());
    let alert_cfg = state.db.get_alert_config();
    let due_hour = now_utc.hour() == u32::from(alert_cfg.eod_summary_hour_utc);
    if due_hour && !already_sent && alert_cfg.enabled && !sessions.is_empty() {
        let total_eq: f64 = sessions.iter().map(|s| s.portfolio.equity).sum();
        let max_var99: f64 = sessions
            .iter()
            .map(|s| s.portfolio.var_99_pct)
            .fold(0.0_f64, f64::max);
        let running_cnt = sessions.iter().filter(|s| s.running).count();
        state.alerts.emit(AlertEvent::new(
            format!("eod:{today_ymd}"),
            "eod_summary",
            AlertSeverity::Info,
            "End-of-Day PnL & Risk Summary",
            format!(
                "{running_cnt}/{} session(s) active | aggregate equity ${total_eq:.2} | worst VaR_99 {max_var99:.2}%",
                sessions.len()
            ),
            None,
        ));
        let _ = state.db.set_last_eod_summary_date(&today_ymd);
        outcome.eod_summary_sent = true;
        outcome.eod_date_ymd = Some(today_ymd.clone());
    }

    // 2. Optional market-close audit & reconciliation pulse under SessionSchedulePolicy.
    let policy = state.db.get_session_schedule_policy();
    if policy.enabled && policy.auto_reconcile_at_close {
        let ts_ns = now_utc.timestamp_nanos_opt().unwrap_or(0);
        let kind = policy.exchange_calendar.classify_session(ts_ns);
        let last_close_ymd = state.db.get_setting_str("last_close_audit_date");
        if matches!(
            kind,
            quantlab_core::TradingSessionKind::PostMarket
                | quantlab_core::TradingSessionKind::Closed
        ) && last_close_ymd.as_deref() != Some(today_ymd.as_str())
        {
            for s in &sessions {
                if s.running {
                    let payload = serde_json::json!({
                        "event": "scheduled_close_check",
                        "calendar": policy.exchange_calendar,
                        "equity": s.portfolio.equity,
                        "var_99_pct": s.portfolio.var_99_pct,
                        "portfolio_beta": s.portfolio.portfolio_beta,
                    });
                    let _ = state.db.append_audit_event(
                        &s.id,
                        ts_ns,
                        "scheduled_close_check",
                        &payload.to_string(),
                    );
                }
            }
            let _ = state
                .db
                .set_setting_str("last_close_audit_date", &today_ymd);
            outcome.close_audit_logged = true;
        }
    }

    outcome
}

/// Spawns the background 1-minute unattended Live Ops scheduler loop.
pub fn spawn_live_ops_loop(state: Arc<AppState>) {
    let weak_st = Arc::downgrade(&state);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Skip immediate startup tick so tests/boots do not emit premature alerts.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let Some(st) = weak_st.upgrade() else {
                break;
            };
            let _ = tick_live_ops_once(&st, Utc::now());
        }
    });
}
