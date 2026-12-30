use super::*;

pub(super) async fn execute_research(
    State(st): State<Arc<AppState>>,
    Json(req): Json<ResearchRequest>,
) -> ApiResult<Value> {
    let rep = run_blocking(move || {
        let (info, events) = st.catalog.load_events(&req.dataset)?;
        run_quantbook_research(&info.name, &events, &req)
    })
    .await?;
    Ok(Json(json!(rep)))
}

pub(super) async fn execute_factor_tearsheet(
    State(st): State<Arc<AppState>>,
    Json(req): Json<FactorTearsheetRequest>,
) -> ApiResult<Value> {
    let rep = run_blocking(move || {
        let mut names: Vec<String> = Vec::new();
        if !req.datasets.is_empty() {
            for d in &req.datasets {
                let t = d.trim();
                if !t.is_empty() && !names.iter().any(|x| x == t) {
                    names.push(t.to_string());
                }
            }
        } else if let Some(ref single) = req.dataset {
            let t = single.trim();
            if !t.is_empty() {
                names.push(t.to_string());
            }
        }
        if names.is_empty() {
            return Err(anyhow::anyhow!(
                "Select a multi-symbol dataset or a basket of datasets for factor analysis"
            ));
        }
        let mut combined_events: Vec<MarketEvent> = Vec::new();
        let mut combined_funds: Vec<quantlab_core::EquityFundamentalRecord> = Vec::new();
        let mut combined_earns: Vec<quantlab_core::EarningsEvent> = Vec::new();
        let mut resolved_names: Vec<String> = Vec::with_capacity(names.len());
        for name in &names {
            let (info, mut events) = st.catalog.load_events(name)?;
            resolved_names.push(info.name);
            combined_events.append(&mut events);
            combined_funds.extend(info.fundamentals);
            combined_earns.extend(info.earnings_events);
        }
        run_factor_tearsheet_with_pit(
            resolved_names,
            &combined_events,
            &combined_funds,
            &combined_earns,
            &req,
        )
    })
    .await?;
    Ok(Json(json!(rep)))
}

#[derive(Deserialize)]
pub(super) struct EquityOptimizeHttpReq {
    #[serde(default)]
    pub dataset: Option<String>,
    #[serde(flatten)]
    pub opt: quantlab_core::EquityBasketOptimizeRequest,
}

pub(super) async fn execute_equity_optimize(
    State(st): State<Arc<AppState>>,
    Json(mut wrapper): Json<EquityOptimizeHttpReq>,
) -> ApiResult<Value> {
    if wrapper.opt.covariance.is_none() && wrapper.opt.returns.is_none() {
        if let Some(ds_name) = wrapper
            .dataset
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let ds_c = ds_name.to_string();
            let cat = st.catalog.clone();
            let syms: Vec<String> = wrapper
                .opt
                .assets
                .iter()
                .map(|a| a.symbol.to_uppercase())
                .collect();
            let ret_map = run_blocking(move || {
                let bars = cat.load_bars(&ds_c, None)?;
                let mut by_sym: std::collections::HashMap<String, Vec<f64>> =
                    std::collections::HashMap::new();
                for b in bars {
                    by_sym
                        .entry(b.symbol.to_uppercase())
                        .or_default()
                        .push(b.close);
                }
                let close_vecs: Vec<Vec<f64>> = syms
                    .iter()
                    .map(|s| by_sym.get(s).cloned().unwrap_or_default())
                    .collect();
                let aligned = quantlab_core::compute_aligned_returns_from_closes(&close_vecs, 60);
                let mut out: BTreeMap<String, Vec<f64>> = BTreeMap::new();
                for (s, r) in syms.into_iter().zip(aligned) {
                    if !r.is_empty() {
                        out.insert(s, r);
                    }
                }
                Ok::<_, anyhow::Error>(out)
            })
            .await?;
            if !ret_map.is_empty() {
                wrapper.opt.returns = Some(ret_map);
            }
        }
    }
    let res =
        quantlab_core::optimize_equity_basket(&wrapper.opt).map_err(|e| anyhow::anyhow!(e))?;
    Ok(Json(json!(res)))
}

pub(super) async fn execute_portfolio_combine(
    State(st): State<Arc<AppState>>,
    Json(req): Json<PortfolioCombineRequest>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let res = run_blocking(move || {
        let mut runs = Vec::with_capacity(req.run_ids.len());
        for id in &req.run_ids {
            runs.push(db.get_backtest(id)?);
        }
        combine_backtest_portfolios(&runs, &req)
    })
    .await?;
    Ok(Json(json!(res)))
}

pub(super) async fn list_meta_portfolios(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let list = run_blocking(move || db.list_meta_portfolios()).await?;
    Ok(Json(json!(list)))
}

pub(super) async fn create_meta_portfolio(
    State(st): State<Arc<AppState>>,
    Json(mut spec): Json<quantlab_engine::MetaPortfolioSpec>,
) -> ApiResult<Value> {
    if spec.name.trim().is_empty() {
        return Err(anyhow::anyhow!("Meta-portfolio name cannot be empty").into());
    }
    if spec.components.is_empty() {
        return Err(
            anyhow::anyhow!("Meta-portfolio requires at least one component strategy").into(),
        );
    }
    if spec.id.trim().is_empty() {
        spec.id = uuid::Uuid::new_v4().to_string();
    }
    if spec.created_at.trim().is_empty() {
        spec.created_at = chrono::Utc::now().to_rfc3339();
    }
    let db = st.db.clone();
    let saved = spec.clone();
    run_blocking(move || db.save_meta_portfolio(&saved)).await?;
    Ok(Json(json!(spec)))
}

pub(super) async fn delete_meta_portfolio(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    run_blocking(move || db.delete_meta_portfolio(&id)).await?;
    Ok(Json(json!({ "ok": true })))
}

pub(super) async fn deploy_meta_portfolio_route(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let (spec, loaded_components, store_map, default_risk) = run_blocking(move || {
        let spec = st_bg.db.get_meta_portfolio(&id)?;
        let mut loaded = Vec::with_capacity(spec.components.len());
        for c in &spec.components {
            let proj = st_bg.projects.get_project(&c.project_id)?;
            let dir = st_bg.projects.project_dir(&c.project_id)?;
            loaded.push((proj, dir));
        }
        let store_map = st_bg.db.load_object_store_map()?;
        let default_risk = st_bg.db.get_default_risk();
        Ok::<_, anyhow::Error>((spec, loaded, store_map, default_risk))
    })
    .await?;

    let snap = st
        .paper
        .deploy_meta_portfolio(
            spec,
            loaded_components,
            st.runtime_dir.clone(),
            store_map,
            default_risk,
        )
        .await?;
    Ok(Json(json!(snap)))
}

// --- Optimization ---

pub(super) async fn list_optimizations(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let list = run_blocking(move || db.list_optimizations()).await?;
    Ok(Json(json!(list)))
}

pub(super) async fn execute_optimization(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<OptimizationRequest>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let res = run_blocking(move || {
        if req.risk.is_none() {
            req.risk = Some(st_bg.db.get_default_risk());
        }
        let project = st_bg.projects.get_project(&req.project_id)?;
        let project_dir = st_bg.projects.project_dir(&req.project_id)?;
        let runtime_dir = st_bg.runtime_dir.clone();
        let (dataset_info, events) = st_bg.catalog.load_events(&req.dataset)?;

        let res = run_optimization(
            &project,
            &project_dir,
            &runtime_dir,
            &dataset_info,
            &events,
            &req,
        )?;
        st_bg.db.save_optimization(&res)?;
        Ok(res)
    })
    .await?;
    Ok(Json(json!(res)))
}

pub(super) async fn list_optimization_jobs(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    Ok(Json(json!(st.opt_jobs.list())))
}

pub(super) async fn submit_optimization_job(
    State(st): State<Arc<AppState>>,
    Json(req): Json<OptimizationRequest>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let snap = st.opt_jobs.submit(
        req,
        &st.projects,
        st.catalog.clone(),
        st.db.clone(),
        st.runtime_dir.clone(),
        st.stream_tx.clone(),
    )?;
    Ok((StatusCode::ACCEPTED, Json(json!(snap))))
}

pub(super) async fn get_optimization_job(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.opt_jobs.get(&id)?;
    Ok(Json(json!(snap)))
}

pub(super) async fn cancel_optimization_job(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let snap = st.opt_jobs.cancel(&id)?;
    Ok(Json(json!(snap)))
}

// --- HFT Microstructure Profiler & Rayon Gateway-Latency Sweep ---

pub(super) async fn execute_hft_analyze(
    State(st): State<Arc<AppState>>,
    Json(req): Json<HftAnalyzeRequest>,
) -> ApiResult<Value> {
    let rep = run_blocking(move || analyze_hft_microstructure(&req, &st.catalog)).await?;
    Ok(Json(json!(rep)))
}

pub(super) async fn execute_hft_latency_sweep(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<HftLatencySweepRequest>,
) -> ApiResult<Value> {
    let res = run_blocking(move || {
        if req.risk.is_none() {
            req.risk = Some(st.db.get_default_risk());
        }
        run_hft_latency_sweep(&req, &st.projects, &st.catalog, &st.runtime_dir)
    })
    .await?;
    Ok(Json(json!(res)))
}

// --- Paper Trading ---
