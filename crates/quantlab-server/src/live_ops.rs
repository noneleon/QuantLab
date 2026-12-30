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
    pub close_reconciled_sessions: usize,
    pub pre_open_resumed_sessions: usize,
    pub active_sessions_seen: usize,
}

/// Evaluates one deterministic 1-minute live-ops tick:
/// - Dispatches deduplicated daily EOD PnL / Drawdown / VaR_99 alert digest once per UTC date.
/// - Automatically resumes persisted interrupted/paused sessions `auto_start_minutes_before_open`
///   ahead of regular market open when `SessionSchedulePolicy` is enabled.
/// - Triggers `SessionCommand::ForceReconcile` and records market-close reconciliation audit events
///   when `SessionSchedulePolicy` is enabled and `auto_reconcile_at_close` is active.
pub async fn tick_live_ops_once(
    state: &Arc<AppState>,
    now_utc: DateTime<Utc>,
) -> LiveOpsTickOutcome {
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
        let max_dd: f64 = sessions
            .iter()
            .map(|s| s.drawdown_pct)
            .fold(0.0_f64, f64::max);
        let running_cnt = sessions.iter().filter(|s| s.running).count();
        state.alerts.emit(AlertEvent::new(
            format!("eod:{today_ymd}"),
            "eod_summary",
            AlertSeverity::Info,
            "End-of-Day PnL & Risk Summary",
            format!(
                "{running_cnt}/{} session(s) active | aggregate equity ${total_eq:.2} | max DD {max_dd:.2}% | worst VaR_99 {max_var99:.2}%",
                sessions.len()
            ),
            None,
        ));
        let _ = state.db.set_last_eod_summary_date(&today_ymd);
        outcome.eod_summary_sent = true;
        outcome.eod_date_ymd = Some(today_ymd.clone());
    }

    let policy = state.db.get_session_schedule_policy();
    let ts_ns = now_utc.timestamp_nanos_opt().unwrap_or(0);

    // 2. Pre-open unattended auto-resume window (`auto_start_minutes_before_open` ahead of RTH open).
    if policy.enabled && policy.auto_start_minutes_before_open > 0 {
        let lead_ns = i64::from(policy.auto_start_minutes_before_open) * 60_000_000_000;
        let cur_kind = policy.exchange_calendar.classify_session(ts_ns);
        let future_ts = ts_ns.saturating_add(lead_ns);
        let future_kind = policy.exchange_calendar.classify_session(future_ts);
        let session_ymd = policy
            .exchange_calendar
            .session_date(future_ts)
            .format("%Y-%m-%d")
            .to_string();
        let last_start_ymd = state.db.get_setting_str("last_pre_open_start_date");
        if cur_kind != quantlab_core::TradingSessionKind::Regular
            && future_kind == quantlab_core::TradingSessionKind::Regular
            && last_start_ymd.as_deref() != Some(session_ymd.as_str())
        {
            let persisted = state.paper.list_persisted_sessions();
            for rec in persisted {
                let eligible = matches!(
                    rec.status,
                    quantlab_engine::LiveSessionStatus::Running
                        | quantlab_engine::LiveSessionStatus::Crashed
                        | quantlab_engine::LiveSessionStatus::Paused
                );
                let already_running = state
                    .paper
                    .get(&rec.session_id)
                    .map(|s| s.running)
                    .unwrap_or(false);
                if eligible && !already_running {
                    if let Ok(resumed) =
                        crate::routes::resume_persisted_session_by_id(state, &rec.session_id).await
                    {
                        outcome.pre_open_resumed_sessions += 1;
                        let payload = serde_json::json!({
                            "event": "scheduled_pre_open_resume",
                            "calendar": policy.exchange_calendar,
                            "lead_minutes": policy.auto_start_minutes_before_open,
                            "symbol": resumed.symbol,
                        });
                        let _ = state.db.append_audit_event(
                            &resumed.id,
                            ts_ns,
                            "scheduled_pre_open_resume",
                            &payload.to_string(),
                        );
                    }
                }
            }
            let _ = state
                .db
                .set_setting_str("last_pre_open_start_date", &session_ymd);
        }
    }

    // 3. Market-close ForceReconcile & audit pulse under SessionSchedulePolicy.
    if policy.enabled && policy.auto_reconcile_at_close {
        let kind = policy.exchange_calendar.classify_session(ts_ns);
        let last_close_ymd = state.db.get_setting_str("last_close_audit_date");
        if matches!(
            kind,
            quantlab_core::TradingSessionKind::PostMarket
                | quantlab_core::TradingSessionKind::Closed
        ) && last_close_ymd.as_deref() != Some(today_ymd.as_str())
        {
            outcome.close_reconciled_sessions = state.paper.force_reconcile_all_running().await;
            for s in &sessions {
                if s.running {
                    let payload = serde_json::json!({
                        "event": "scheduled_close_check",
                        "calendar": policy.exchange_calendar,
                        "reconcile_triggered": true,
                        "equity": s.portfolio.equity,
                        "drawdown_pct": s.drawdown_pct,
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
            let _ = tick_live_ops_once(&st, Utc::now()).await;
        }
    });
}
