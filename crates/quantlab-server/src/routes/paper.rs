use super::*;

pub(super) async fn list_paper_archives(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let root = st.data_root.clone();
    let archives =
        run_blocking(move || quantlab_engine::reconcile::list_session_archives(&root)).await?;
    let summaries: Vec<Value> = archives
        .into_iter()
        .map(|a| {
            json!({
                "session_id": a.session_id,
                "project_id": a.project_id,
                "project_name": a.project_name,
                "symbol": a.symbol,
                "venue": a.venue,
                "ticks": a.ticks.len(),
                "orders": a.orders.len(),
                "fills": a.fills.len(),
                "live_pnl": a.live_pnl,
                "created_at": a.created_at
            })
        })
        .collect();
    Ok(Json(json!({ "archives": summaries })))
}

pub(super) async fn reconcile_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let archive = match st.paper.build_session_archive(&id) {
        Ok(arch) => arch,
        Err(_) => {
            let root = st.data_root.clone();
            let sid = id.clone();
            run_blocking(move || quantlab_engine::reconcile::load_session_archive(&root, &sid))
                .await?
        }
    };
    let st_bg = st.clone();
    let pid = archive.project_id.clone();
    let (project, project_dir) = run_blocking(move || {
        let project = st_bg.projects.get_project(&pid)?;
        let project_dir = st_bg.projects.project_dir(&pid)?;
        Ok((project, project_dir))
    })
    .await?;
    let rt_dir = st.runtime_dir.clone();
    let report = run_blocking(move || {
        quantlab_engine::reconcile::reconcile_live_session_against_backtest(
            &archive,
            &project,
            &project_dir,
            &rt_dir,
        )
    })
    .await?;
    Ok(Json(json!(report)))
}

pub(super) async fn list_paper_sessions(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.paper.list()))
}

pub(super) async fn list_persisted_paper_sessions(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.paper.list_persisted_sessions()))
}

pub(crate) async fn resume_persisted_session_by_id(
    st: &Arc<AppState>,
    id: &str,
) -> anyhow::Result<quantlab_engine::PaperSessionSnapshot> {
    let st_bg = st.clone();
    let sid = id.to_string();
    enum ResumeTarget {
        Single(Box<quantlab_runtime::StrategyProject>, std::path::PathBuf),
        Meta(Vec<(quantlab_runtime::StrategyProject, std::path::PathBuf)>),
    }
    let (target, store_map) = run_blocking(move || {
        let rec = st_bg
            .db
            .get_session(&sid)?
            .ok_or_else(|| anyhow::anyhow!("Persisted session not found: {sid}"))?;
        let store_map = st_bg.db.load_object_store_map()?;
        match quantlab_engine::PersistedLiveConfig::from_json_compat(&rec.config_json)? {
            quantlab_engine::PersistedLiveConfig::Single(cfg) => {
                let project = st_bg.projects.get_project(&cfg.deploy.project_id)?;
                let project_dir = st_bg.projects.project_dir(&cfg.deploy.project_id)?;
                Ok((
                    ResumeTarget::Single(Box::new(project), project_dir),
                    store_map,
                ))
            }
            quantlab_engine::PersistedLiveConfig::MetaPortfolio(mcfg) => {
                let mut comps = Vec::with_capacity(mcfg.spec.components.len());
                for c in &mcfg.spec.components {
                    let project = st_bg.projects.get_project(&c.project_id)?;
                    let project_dir = st_bg.projects.project_dir(&c.project_id)?;
                    comps.push((project, project_dir));
                }
                Ok((ResumeTarget::Meta(comps), store_map))
            }
        }
    })
    .await?;
    match target {
        ResumeTarget::Single(project, project_dir) => {
            st.paper
                .resume_session(id, *project, project_dir, st.runtime_dir.clone(), store_map)
                .await
        }
        ResumeTarget::Meta(components) => {
            st.paper
                .resume_meta_portfolio_session(id, components, st.runtime_dir.clone(), store_map)
                .await
        }
    }
}

pub(super) async fn resume_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = resume_persisted_session_by_id(&st, &id).await?;
    Ok(Json(json!(snap)))
}

pub(super) async fn flatten_orphan_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.paper.flatten_orphan_session(&id).await?;
    Ok(Json(json!(snap)))
}

pub(super) async fn get_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.paper.get(&id)?)))
}

pub(super) async fn delete_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.delete_stopped(&id)?;
    Ok(Json(json!({ "deleted": id })))
}

pub(super) async fn deploy_paper(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<PaperDeployRequest>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let proj_id = req.project_id.clone();
    let (project, project_dir, store_map, default_risk, ds_pit) = run_blocking(move || {
        let project = st_bg.projects.get_project(&proj_id)?;
        let project_dir = st_bg.projects.project_dir(&proj_id)?;
        let store_map = st_bg.db.load_object_store_map()?;
        let default_risk = st_bg.db.get_default_risk();
        let ds_pit = if !project.manifest.default_dataset.trim().is_empty() {
            st_bg
                .catalog
                .get(&project.manifest.default_dataset)
                .ok()
                .map(|m| (m.fundamentals, m.earnings_events, m.constituent_windows))
        } else {
            None
        };
        Ok((project, project_dir, store_map, default_risk, ds_pit))
    })
    .await?;
    if req.risk.is_none() {
        req.risk = Some(default_risk);
    }
    if let Some((funds, earns, wins)) = ds_pit {
        if req.pit_fundamentals.is_empty() {
            req.pit_fundamentals = funds;
        }
        if req.pit_earnings.is_empty() {
            req.pit_earnings = earns;
        }
        if req.pit_constituent_windows.is_empty() {
            req.pit_constituent_windows = wins;
        }
    }
    let snap = st
        .paper
        .deploy(project, project_dir, st.runtime_dir.clone(), req, store_map)
        .await?;
    let _ = st.db.append_audit_event(
        &snap.id,
        quantlab_core::now_ns(),
        "session_deployed",
        &json!({ "symbol": snap.symbol, "venue": snap.execution_venue, "equity": snap.portfolio.equity })
            .to_string(),
    );
    Ok(Json(json!(snap)))
}

pub(super) async fn stop_paper(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.stop(&id).await?;
    let _ = st.db.append_audit_event(
        &id,
        quantlab_core::now_ns(),
        "session_stopped",
        &json!({ "session_id": id }).to_string(),
    );
    Ok(Json(json!({ "stopped": id })))
}

pub(super) async fn paper_manual_order(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<ManualOrderRequest>,
) -> ApiResult<Value> {
    let payload = json!({
        "symbol": req.symbol,
        "side": req.side,
        "order_type": req.order_type,
        "quantity": req.quantity,
        "limit_price": req.limit_price,
    })
    .to_string();
    st.paper.submit_manual_order(&id, req).await?;
    let _ = st.db.append_audit_event(
        &id,
        quantlab_core::now_ns(),
        "manual_order_submitted",
        &payload,
    );
    Ok(Json(json!({ "submitted": true })))
}

pub(super) async fn paper_cancel_one(
    State(st): State<Arc<AppState>>,
    AxumPath((id, order_id)): AxumPath<(String, String)>,
) -> ApiResult<Value> {
    st.paper.cancel_order(&id, order_id.clone()).await?;
    let _ = st.db.append_audit_event(
        &id,
        quantlab_core::now_ns(),
        "order_cancelled",
        &json!({ "order_id": order_id }).to_string(),
    );
    Ok(Json(json!({ "cancelled": order_id })))
}

pub(super) async fn paper_submit_algo(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(spec): Json<quantlab_core::AlgoOrderSpec>,
) -> ApiResult<Value> {
    let payload = json!({
        "symbol": spec.symbol,
        "side": spec.side,
        "total_quantity": spec.total_quantity,
        "algo": spec.params.algo_name(),
    })
    .to_string();
    st.paper.submit_manual_algo(&id, spec).await?;
    let _ = st.db.append_audit_event(
        &id,
        quantlab_core::now_ns(),
        "manual_algo_submitted",
        &payload,
    );
    Ok(Json(json!({ "submitted_algo": true })))
}

pub(super) async fn paper_cancel_algo(
    State(st): State<Arc<AppState>>,
    AxumPath((id, parent_id)): AxumPath<(String, String)>,
) -> ApiResult<Value> {
    st.paper.cancel_algo(&id, parent_id.clone()).await?;
    let _ = st.db.append_audit_event(
        &id,
        quantlab_core::now_ns(),
        "algo_cancelled",
        &json!({ "parent_id": parent_id }).to_string(),
    );
    Ok(Json(json!({ "cancelled_algo": parent_id })))
}

pub(super) async fn paper_cancel_all(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.cancel_all(&id).await?;
    let _ = st.db.append_audit_event(
        &id,
        quantlab_core::now_ns(),
        "cancel_all",
        &json!({ "session_id": id }).to_string(),
    );
    Ok(Json(json!({ "cancelled": true })))
}

#[derive(Deserialize)]
pub(super) struct KillSwitchReq {
    active: bool,
}

pub(super) async fn paper_kill_switch(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<KillSwitchReq>,
) -> ApiResult<Value> {
    st.paper.set_kill_switch(&id, req.active).await?;
    let _ = st.db.append_audit_event(
        &id,
        quantlab_core::now_ns(),
        "kill_switch",
        &json!({ "active": req.active }).to_string(),
    );
    Ok(Json(json!({ "kill_switch_active": req.active })))
}

pub(super) async fn paper_update_risk(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(cfg): Json<RiskConfig>,
) -> ApiResult<Value> {
    let payload = serde_json::to_string(&cfg).unwrap_or_else(|_| "{}".to_string());
    st.paper.update_risk(&id, cfg.clone()).await?;
    let _ = st
        .db
        .append_audit_event(&id, quantlab_core::now_ns(), "risk_updated", &payload);
    Ok(Json(json!(cfg)))
}

pub(super) async fn export_paper_audit_chain(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let sid = id.clone();
    let (entries, chain_valid) = run_blocking(move || db.export_audit_chain(&sid)).await?;
    Ok(Json(json!({
        "session_id": id,
        "chain_valid": chain_valid,
        "entry_count": entries.len(),
        "entries": entries,
    })))
}

pub(super) async fn get_schedule_policy(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let policy =
        run_blocking(move || Ok::<_, anyhow::Error>(db.get_session_schedule_policy())).await?;
    Ok(Json(json!(policy)))
}

pub(super) async fn put_schedule_policy(
    State(st): State<Arc<AppState>>,
    Json(policy): Json<crate::live_ops::SessionSchedulePolicy>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let p_save = policy.clone();
    run_blocking(move || db.set_session_schedule_policy(&p_save)).await?;
    Ok(Json(json!(policy)))
}

pub(super) async fn prometheus_metrics(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let sessions = st.paper.list();
    let mut out = String::with_capacity(1280);
    out.push_str("# HELP quantlab_session_equity Live session equity in account base currency.\n");
    out.push_str("# TYPE quantlab_session_equity gauge\n");
    for s in &sessions {
        out.push_str(&format!(
            "quantlab_session_equity{{session_id=\"{}\",symbol=\"{}\"}} {:.4}\n",
            s.id, s.symbol, s.portfolio.equity
        ));
    }
    out.push_str(
        "# HELP quantlab_session_drawdown_pct Live session high-water-mark drawdown percent.\n",
    );
    out.push_str("# TYPE quantlab_session_drawdown_pct gauge\n");
    for s in &sessions {
        out.push_str(&format!(
            "quantlab_session_drawdown_pct{{session_id=\"{}\"}} {:.4}\n",
            s.id, s.drawdown_pct
        ));
    }
    out.push_str("# HELP quantlab_session_var99_pct Live parametric 1-day 99% VaR percent.\n");
    out.push_str("# TYPE quantlab_session_var99_pct gauge\n");
    for s in &sessions {
        out.push_str(&format!(
            "quantlab_session_var99_pct{{session_id=\"{}\"}} {:.4}\n",
            s.id, s.portfolio.var_99_pct
        ));
    }
    out.push_str("# HELP quantlab_oms_latency_us Session OMS tick-to-decision latency quantiles in microseconds.\n");
    out.push_str("# TYPE quantlab_oms_latency_us gauge\n");
    for s in &sessions {
        out.push_str(&format!(
            "quantlab_oms_latency_us{{session_id=\"{}\",quantile=\"p50\"}} {:.2}\n",
            s.id, s.latency.p50_us
        ));
        out.push_str(&format!(
            "quantlab_oms_latency_us{{session_id=\"{}\",quantile=\"p99\"}} {:.2}\n",
            s.id, s.latency.p99_us
        ));
    }
    out.push_str("# HELP quantlab_ws_order_rtt_us Persistent WebSocket order-entry EWMA round-trip latency in microseconds.\n");
    out.push_str("# TYPE quantlab_ws_order_rtt_us gauge\n");
    for s in &sessions {
        let transport = if s.order_transport.is_empty() {
            "unknown"
        } else {
            s.order_transport.as_str()
        };
        out.push_str(&format!(
            "quantlab_ws_order_rtt_us{{session_id=\"{}\",transport=\"{}\"}} {:.2}\n",
            s.id, transport, s.ws_order_rtt_us
        ));
    }
    out.push_str("# HELP quantlab_ws_reconnects_total Total tracked broker reconnect events.\n");
    out.push_str("# TYPE quantlab_ws_reconnects_total counter\n");
    for s in &sessions {
        out.push_str(&format!(
            "quantlab_ws_reconnects_total{{session_id=\"{}\"}} {}\n",
            s.id, s.ws_reconnect_count
        ));
    }
    let rl_snapshots = quantlab_engine::http::VenueRateLimiter::global().snapshot_metrics();
    out.push_str("# HELP quantlab_broker_ratelimit_utilization Approximate broker API rate-limit utilization ratio [0..1].\n");
    out.push_str("# TYPE quantlab_broker_ratelimit_utilization gauge\n");
    for (venue, util, used_weight, _) in &rl_snapshots {
        out.push_str(&format!(
            "quantlab_broker_ratelimit_utilization{{venue=\"{venue}\",used_weight_1m=\"{used_weight}\"}} {util:.4}\n"
        ));
    }
    out.push_str("# HELP quantlab_broker_ratelimit_429_total Total HTTP 429/418 rate-limit responses observed per broker venue.\n");
    out.push_str("# TYPE quantlab_broker_ratelimit_429_total counter\n");
    for (venue, _, _, throttled_429) in &rl_snapshots {
        out.push_str(&format!(
            "quantlab_broker_ratelimit_429_total{{venue=\"{venue}\"}} {throttled_429}\n"
        ));
    }
    out.push_str(
        "# HELP quantlab_python_pool_workers Configured resident Python worker pool concurrency.\n",
    );
    out.push_str("# TYPE quantlab_python_pool_workers gauge\n");
    out.push_str(&format!(
        "quantlab_python_pool_workers {}\n",
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
    ));
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8".to_string(),
        )],
        out,
    )
}

// --- Object Store ---
