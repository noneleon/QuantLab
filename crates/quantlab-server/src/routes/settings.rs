use super::*;

pub(super) async fn get_broker_venues() -> Json<Value> {
    Json(json!({ "venues": quantlab_engine::brokers::list_broker_venues() }))
}

#[derive(Debug, Deserialize)]
pub(super) struct UpsertCredentialProfileReq {
    pub id: String,
    pub label: String,
    pub provider: String,
    #[serde(default = "default_true_bool")]
    pub is_testnet: bool,
    #[serde(default)]
    pub account_hint: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub api_secret: String,
    #[serde(default)]
    pub passphrase: Option<String>,
    #[serde(default)]
    pub webhook_url: Option<String>,
    #[serde(default)]
    pub bot_token: Option<String>,
}

pub(super) fn default_true_bool() -> bool {
    true
}

pub(super) async fn list_credential_profiles(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let profiles = run_blocking(move || st.db.list_credential_profiles()).await?;
    Ok(Json(json!({ "profiles": profiles })))
}

pub(super) async fn upsert_credential_profile(
    State(st): State<Arc<AppState>>,
    Json(req): Json<UpsertCredentialProfileReq>,
) -> ApiResult<Value> {
    let id = quantlab_engine::brokers::validate_profile_id(&req.id)?;
    let label = req.label.trim().to_string();
    if label.is_empty() {
        return Err(anyhow::anyhow!("Credential profile label cannot be empty").into());
    }
    let provider = req.provider.trim().to_ascii_lowercase();
    if !matches!(
        provider.as_str(),
        "binance_spot" | "binance_futures" | "bybit" | "okx" | "alpaca" | "alerting"
    ) {
        return Err(anyhow::anyhow!("Unsupported credential provider '{provider}'").into());
    }

    let creds = quantlab_engine::brokers::BrokerCredentials {
        api_key: req.api_key.trim().to_string(),
        api_secret: req.api_secret.trim().to_string(),
        passphrase: req
            .passphrase
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty()),
    };
    if let Some(wh) = req
        .webhook_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        st.vault.set_secret(&id, "webhook_url", wh)?;
    }
    if let Some(bt) = req
        .bot_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        st.vault.set_secret(&id, "bot_token", bt)?;
    }

    let has_api_key = !creds.api_key.is_empty()
        || st.vault.get_secret(&id, "api_key")?.is_some()
        || st.vault.get_secret(&id, "webhook_url")?.is_some();
    let has_api_secret = !creds.api_secret.is_empty()
        || st.vault.get_secret(&id, "api_secret")?.is_some()
        || st.vault.get_secret(&id, "bot_token")?.is_some();
    let has_passphrase =
        creds.passphrase.is_some() || st.vault.get_secret(&id, "passphrase")?.is_some();

    st.vault.store_broker_credentials(&id, &creds)?;

    let meta = quantlab_engine::brokers::CredentialProfileMeta {
        id,
        label,
        provider,
        is_testnet: req.is_testnet,
        account_hint: req.account_hint.trim().chars().take(32).collect(),
        has_api_key,
        has_api_secret,
        has_passphrase,
        updated_at: chrono::Utc::now().to_rfc3339(),
    };
    let meta_save = meta.clone();
    run_blocking(move || st.db.upsert_credential_profile(&meta_save)).await?;
    Ok(Json(json!(meta)))
}

pub(super) async fn delete_credential_profile(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    let clean_id = quantlab_engine::brokers::validate_profile_id(&id)?;
    st.vault.delete_profile_secrets(&clean_id)?;
    let id_db = clean_id.clone();
    run_blocking(move || st.db.delete_credential_profile(&id_db)).await?;
    Ok(Json(json!({ "deleted": clean_id })))
}

pub(super) async fn get_alert_settings(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!(st.alerts.get_config()))
}

pub(super) async fn put_alert_settings(
    State(st): State<Arc<AppState>>,
    Json(cfg): Json<quantlab_engine::alerting::AlertConfig>,
) -> ApiResult<Value> {
    let save_cfg = cfg.clone();
    let st_bg = st.clone();
    run_blocking(move || st_bg.db.set_alert_config(&save_cfg)).await?;
    st.alerts.update_config(cfg.clone());
    Ok(Json(json!(cfg)))
}

pub(super) async fn send_test_alert(State(st): State<Arc<AppState>>) -> Json<Value> {
    let ev = quantlab_engine::alerting::AlertEvent::new(
        format!("test:{}", uuid::Uuid::new_v4()),
        "test",
        quantlab_engine::alerting::AlertSeverity::Info,
        "QuantLab Test Alert",
        "Multi-channel ops alerting connectivity verified.",
        None,
    );
    let results = st.alerts.send_now(&ev).await;
    Json(json!({ "results": results }))
}

pub(super) async fn get_indicators() -> Json<Value> {
    Json(json!(list_supported_indicators()))
}

pub(super) async fn get_symbol_presets() -> Json<Value> {
    Json(json!(SymbolProperties::list_builtin_presets()))
}

pub(super) async fn get_risk_defaults(State(st): State<Arc<AppState>>) -> Json<RiskConfig> {
    let db = st.db.clone();
    let cfg = tokio::task::spawn_blocking(move || db.get_default_risk())
        .await
        .unwrap_or_default();
    Json(cfg)
}

pub(super) async fn put_risk_defaults(
    State(st): State<Arc<AppState>>,
    Json(cfg): Json<RiskConfig>,
) -> ApiResult<RiskConfig> {
    let db = st.db.clone();
    let cfg_save = cfg.clone();
    run_blocking(move || db.set_default_risk(&cfg_save)).await?;
    Ok(Json(cfg))
}

pub(super) async fn get_ibkr_defaults(State(st): State<Arc<AppState>>) -> Json<IbkrConfig> {
    let db = st.db.clone();
    let cfg = tokio::task::spawn_blocking(move || db.get_default_ibkr())
        .await
        .unwrap_or_default();
    Json(cfg)
}

pub(super) async fn put_ibkr_defaults(
    State(st): State<Arc<AppState>>,
    Json(cfg): Json<IbkrConfig>,
) -> ApiResult<IbkrConfig> {
    let db = st.db.clone();
    let saved = run_blocking(move || db.set_default_ibkr(&cfg)).await?;
    Ok(Json(saved))
}

pub(super) async fn probe_ibkr_connection(
    State(st): State<Arc<AppState>>,
    body: Option<Json<IbkrConfig>>,
) -> ApiResult<IbkrConnectionStatus> {
    let cfg = match body {
        Some(Json(c)) => c,
        None => {
            let db = st.db.clone();
            tokio::task::spawn_blocking(move || db.get_default_ibkr())
                .await
                .unwrap_or_default()
        }
    };
    let status = check_ibkr_connection(&cfg).await?;
    Ok(Json(status))
}

// --- Strategy Projects ---

pub(super) async fn list_templates(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.list_templates()?)))
}

pub(super) async fn list_projects(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.list_projects()?)))
}

#[derive(Deserialize)]
pub(super) struct CreateProjectReq {
    name: String,
    #[serde(default)]
    description: String,
    language: StrategyLanguage,
    #[serde(default)]
    template_id: Option<String>,
}

pub(super) async fn create_project(
    State(st): State<Arc<AppState>>,
    Json(req): Json<CreateProjectReq>,
) -> ApiResult<Value> {
    let proj = st.projects.create_project(
        &req.name,
        &req.description,
        req.language,
        req.template_id.as_deref(),
    )?;
    Ok(Json(json!(proj)))
}

pub(super) async fn get_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.get_project(&id)?)))
}

pub(super) async fn delete_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    st.projects.delete_project(&id)?;
    Ok(Json(json!({ "deleted": id })))
}

#[derive(Deserialize)]
pub(super) struct CloneProjectReq {
    new_name: String,
}

pub(super) async fn clone_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<CloneProjectReq>,
) -> ApiResult<Value> {
    Ok(Json(json!(st
        .projects
        .clone_project(&id, &req.new_name)?)))
}

#[derive(Deserialize, Default)]
pub(super) struct ResetProjectReq {
    #[serde(default)]
    template_id: Option<String>,
}

pub(super) async fn reset_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<ResetProjectReq>>,
) -> ApiResult<Value> {
    let tid = body.and_then(|Json(b)| b.template_id);
    Ok(Json(json!(st
        .projects
        .reset_to_template(&id, tid.as_deref())?)))
}

pub(super) async fn update_manifest(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(manifest): Json<ProjectManifest>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.update_manifest(&id, manifest)?)))
}

pub(super) async fn validate_project(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.validate_project(&id)?)))
}

#[derive(Deserialize)]
pub(super) struct FilePathQuery {
    path: String,
}

pub(super) async fn read_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<FilePathQuery>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.read_file(&id, &q.path)?)))
}

#[derive(Deserialize)]
pub(super) struct WriteFileReq {
    path: String,
    content: String,
}

pub(super) async fn write_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<WriteFileReq>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.write_file(
        &id,
        &req.path,
        &req.content
    )?)))
}

pub(super) async fn delete_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<FilePathQuery>,
) -> ApiResult<Value> {
    st.projects.delete_file(&id, &q.path)?;
    Ok(Json(json!({ "deleted": q.path })))
}

#[derive(Deserialize)]
pub(super) struct RenameFileReq {
    old_path: String,
    new_path: String,
}

pub(super) async fn rename_project_file(
    State(st): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<RenameFileReq>,
) -> ApiResult<Value> {
    Ok(Json(json!(st.projects.rename_file(
        &id,
        &req.old_path,
        &req.new_path
    )?)))
}

// --- Datasets ---

pub(super) async fn list_object_store(State(st): State<Arc<AppState>>) -> ApiResult<Value> {
    let db = st.db.clone();
    let items = run_blocking(move || db.list_object_store()).await?;
    Ok(Json(json!(items)))
}

#[derive(Deserialize, Serialize)]
pub(super) struct PutObjectStoreReq {
    key: String,
    value: String,
}

pub(super) async fn put_object_store(
    State(st): State<Arc<AppState>>,
    Json(req): Json<PutObjectStoreReq>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let item = run_blocking(move || db.set_object_store(&req.key, &req.value)).await?;
    Ok(Json(json!(item)))
}

pub(super) async fn delete_object_store(
    State(st): State<Arc<AppState>>,
    AxumPath(key): AxumPath<String>,
) -> ApiResult<Value> {
    let db = st.db.clone();
    let k_del = key.clone();
    run_blocking(move || db.delete_object_store(&k_del)).await?;
    Ok(Json(json!({ "deleted": key })))
}

// --- WebSocket Streams ---
