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

pub(super) async fn resume_paper_session(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let sid = id.clone();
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
    let snap = match target {
        ResumeTarget::Single(project, project_dir) => {
            st.paper
                .resume_session(
                    &id,
                    *project,
                    project_dir,
                    st.runtime_dir.clone(),
                    store_map,
                )
                .await?
        }
        ResumeTarget::Meta(components) => {
            st.paper
                .resume_meta_portfolio_session(&id, components, st.runtime_dir.clone(), store_map)
                .await?
        }
    };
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
    Ok(Json(json!(snap)))
}

pub(super) async fn stop_paper(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.stop(&id).await?;
    Ok(Json(json!({ "stopped": id })))
}

pub(super) async fn paper_manual_order(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<ManualOrderRequest>,
) -> ApiResult<Value> {
    st.paper.submit_manual_order(&id, req).await?;
    Ok(Json(json!({ "submitted": true })))
}

pub(super) async fn paper_cancel_one(
    State(st): State<Arc<AppState>>,
    AxumPath((id, order_id)): AxumPath<(String, String)>,
) -> ApiResult<Value> {
    st.paper.cancel_order(&id, order_id.clone()).await?;
    Ok(Json(json!({ "cancelled": order_id })))
}

pub(super) async fn paper_cancel_algo(
    State(st): State<Arc<AppState>>,
    AxumPath((id, parent_id)): AxumPath<(String, String)>,
) -> ApiResult<Value> {
    st.paper.cancel_algo(&id, parent_id.clone()).await?;
    Ok(Json(json!({ "cancelled_algo": parent_id })))
}

pub(super) async fn paper_cancel_all(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.paper.cancel_all(&id).await?;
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
    Ok(Json(json!({ "kill_switch_active": req.active })))
}

pub(super) async fn paper_update_risk(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(cfg): Json<RiskConfig>,
) -> ApiResult<Value> {
    st.paper.update_risk(&id, cfg.clone()).await?;
    Ok(Json(json!(cfg)))
}

// --- Object Store ---
