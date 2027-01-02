use super::*;

pub(super) async fn list_backtests(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let list = run_blocking(move || db.list_backtests(100)).await?;
    Ok(Json(json!(list)))
}

pub(super) async fn get_backtest(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let rec = run_blocking(move || db.get_backtest(&id)).await?;
    Ok(Json(json!(rec)))
}

pub(super) async fn delete_backtest(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let id_del = id.clone();
    run_blocking(move || db.delete_backtest(&id_del)).await?;
    Ok(Json(json!({ "deleted": id })))
}

pub(super) async fn execute_backtest(
    State(st): State<Arc<AppState>>,
    Json(mut req): Json<BacktestRequest>,
) -> ApiResult<Value> {
    let st_bg = st.clone();
    let rec = run_blocking(move || {
        if req.risk.is_none() {
            req.risk = Some(st_bg.db.get_default_risk());
        }
        let project = st_bg.projects.get_project(&req.project_id)?;
        let project_dir = st_bg.projects.project_dir(&req.project_id)?;
        let runtime_dir = st_bg.runtime_dir.clone();
        let (primary_name, primary_alias) = quantlab_data::parse_dataset_spec(&req.dataset);
        let primary_meta = st_bg.catalog.get(primary_name)?;
        let mut aux_specs: Vec<(String, Option<String>)> =
            Vec::with_capacity(req.auxiliary_datasets.len());
        let mut aux_metas = Vec::with_capacity(req.auxiliary_datasets.len());
        let mut total_rows = primary_meta.row_count;
        for aux_raw in &req.auxiliary_datasets {
            let (aux_name, alias_opt) = quantlab_data::parse_dataset_spec(aux_raw);
            let m = st_bg.catalog.get(aux_name)?;
            total_rows = total_rows.saturating_add(m.row_count);
            let m = if let Some(alias) = alias_opt {
                quantlab_data::qualify_dataset_meta(m, alias)
            } else {
                m
            };
            aux_specs.push((aux_name.to_string(), alias_opt.map(|s| s.to_string())));
            aux_metas.push(m);
        }
        let mut object_store = st_bg.db.load_object_store_map()?;
        let tx = st_bg.stream_tx.clone();
        let use_streaming = total_rows > req.execution.streaming_threshold_rows;

        let rec = if use_streaming {
            let (p_info, p_stream) = st_bg.catalog.open_event_stream(primary_name)?;
            let p_info = if let Some(alias) = primary_alias {
                quantlab_data::qualify_dataset_meta(p_info, alias)
            } else {
                p_info
            };
            if aux_specs.is_empty() {
                if let Some(alias) = primary_alias {
                    let aliased_stream = quantlab_data::KWayStreamingEventIter::new_with_aliases(
                        vec![p_stream],
                        vec![Some(alias.to_string())],
                    );
                    quantlab_engine::run_backtest_stream(
                        req.run_id.clone(),
                        &project,
                        &project_dir,
                        &runtime_dir,
                        &p_info,
                        aliased_stream,
                        Some(total_rows),
                        &req,
                        &mut object_store,
                        Some(&tx),
                    )?
                } else {
                    quantlab_engine::run_backtest_stream(
                        req.run_id.clone(),
                        &project,
                        &project_dir,
                        &runtime_dir,
                        &p_info,
                        p_stream,
                        Some(total_rows),
                        &req,
                        &mut object_store,
                        Some(&tx),
                    )?
                }
            } else {
                let mut streams = Vec::with_capacity(aux_specs.len() + 1);
                let mut aliases = Vec::with_capacity(aux_specs.len() + 1);
                streams.push(p_stream);
                aliases.push(primary_alias.map(str::to_string));
                for (aux_name, alias_opt) in &aux_specs {
                    let (_, s) = st_bg.catalog.open_event_stream(aux_name)?;
                    streams.push(s);
                    aliases.push(alias_opt.clone());
                }
                let merged_info = quantlab_data::merge_dataset_metadata(&p_info, &aux_metas);
                let merged_stream =
                    quantlab_data::KWayStreamingEventIter::new_with_aliases(streams, aliases);
                quantlab_engine::run_backtest_stream(
                    req.run_id.clone(),
                    &project,
                    &project_dir,
                    &runtime_dir,
                    &merged_info,
                    merged_stream,
                    Some(total_rows),
                    &req,
                    &mut object_store,
                    Some(&tx),
                )?
            }
        } else {
            let (primary_info, primary_events) = st_bg.catalog.load_events(primary_name)?;
            let (primary_info, primary_events) = if let Some(alias) = primary_alias {
                quantlab_data::qualify_dataset_events_and_meta(primary_info, primary_events, alias)
            } else {
                (primary_info, primary_events)
            };
            let (dataset_info, events) = if aux_specs.is_empty() {
                (primary_info, primary_events)
            } else {
                let mut aux_infos = Vec::with_capacity(aux_specs.len());
                let mut streams = Vec::with_capacity(aux_specs.len() + 1);
                streams.push(primary_events);
                for (aux_name, alias_opt) in &aux_specs {
                    let (a_info, a_events) = st_bg.catalog.load_events(aux_name)?;
                    let (a_info, a_events) = if let Some(alias) = alias_opt {
                        quantlab_data::qualify_dataset_events_and_meta(a_info, a_events, alias)
                    } else {
                        (a_info, a_events)
                    };
                    aux_infos.push(a_info);
                    streams.push(a_events);
                }
                let merged_info = quantlab_data::merge_dataset_metadata(&primary_info, &aux_infos);
                let merged_events = quantlab_data::merge_event_streams_kway(streams);
                (merged_info, merged_events)
            };
            run_backtest(
                req.run_id.clone(),
                &project,
                &project_dir,
                &runtime_dir,
                &dataset_info,
                &events,
                &req,
                &mut object_store,
                Some(&tx),
            )?
        };

        // Atomically UPSERT only dirty keys mutated via StoreSet during this run,
        // preventing Lost Updates when multiple backtests or live sessions run concurrently.
        if !rec.dirty_object_store_keys.is_empty() {
            let dirty_entries: Vec<(String, String)> = rec
                .dirty_object_store_keys
                .iter()
                .filter_map(|k| object_store.get(k).map(|v| (k.clone(), v.clone())))
                .collect();
            let _ = st_bg.db.upsert_object_store_keys(&dirty_entries);
        }
        st_bg.db.save_backtest(&rec)?;
        Ok(rec)
    })
    .await?;
    Ok(Json(json!(rec)))
}

#[derive(Deserialize)]
pub(super) struct MonteCarloReq {
    #[serde(default = "default_mc_iters")]
    iterations: usize,
    #[serde(default = "default_mc_seed")]
    seed: u64,
}
pub(super) fn default_mc_iters() -> usize {
    1000
}
pub(super) fn default_mc_seed() -> u64 {
    42
}

pub(super) async fn execute_monte_carlo(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<MonteCarloReq>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let mc = run_blocking(move || {
        let rec = db.get_backtest(&id)?;
        Ok(run_monte_carlo(
            rec.metrics.initial_cash,
            &rec.equity_curve,
            req.iterations,
            req.seed,
        ))
    })
    .await?;
    Ok(Json(json!(mc)))
}

pub(super) async fn export_backtest_report_html(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> Result<Html<String>, ApiError> {
    let db = st.db.clone();
    let html = run_blocking(move || {
        let rec = db.get_backtest(&id)?;
        Ok(render_backtest_html_report(&rec))
    })
    .await?;
    Ok(Html(html))
}

pub(super) async fn execute_capacity_curve(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    body: axum::body::Bytes,
) -> ApiResult<Value> {
    let req: quantlab_engine::CapacityFrontierRequest = if body.is_empty() {
        quantlab_engine::CapacityFrontierRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| anyhow::anyhow!("Invalid capacity curve request payload: {e}"))?
    };
    let st_bg = st.clone();
    let report = run_blocking(move || {
        let rec = st_bg.db.get_backtest(&id)?;
        let (primary_name, _) = quantlab_data::parse_dataset_spec(&rec.dataset_name);
        let ds_bars = if !primary_name.is_empty() {
            st_bg
                .catalog
                .load_bars(primary_name, None)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        Ok(quantlab_engine::compute_capacity_frontier(
            &rec, &ds_bars, &req,
        ))
    })
    .await?;
    Ok(Json(json!(report)))
}
