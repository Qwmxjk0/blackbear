use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Extension, Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use blackbear_auth::{
    AuthError, AuthService, AuthenticatedUser, ConnectionRecord, CreatedSession,
    CustomMonitorCredentialRecord, CustomMonitorRecord, ManagedUser, NewConnectionRecord,
    NewCustomMonitorRecord,
};
use blackbear_core_domain::{
    CancellationState, CollectionRunEvidence, CollectorTargetHealth, CustomMonitorDefinition,
    CustomMonitorMeasurement, CustomMonitorRun, CustomMonitorRunKind, CustomMonitorThreshold,
    DatabaseEngine, DatabaseScope, DatabaseSession, EvidenceAvailability, EvidenceCoverage,
    MonitoringSample, QueryCollectionEvidence, QueryObservation, ThresholdState,
};
use blackbear_telemetry_store::{
    QueryDeltaSuppression, QueryDeltaSuppressionReason, QueryFilter, StoreError,
    TelemetryRepository, TopQueryProjection,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::{RwLock, Semaphore};
use tower_http::trace::TraceLayer;

const SESSION_COOKIE: &str = "blackbear_session";

pub type CollectorHealthRegistry = Arc<RwLock<HashMap<String, CollectorTargetHealth>>>;

#[derive(Clone)]
pub struct DatabaseSessionGates {
    global: Arc<Semaphore>,
    per_connection: Arc<Mutex<HashMap<String, Weak<Semaphore>>>>,
}

pub struct DatabaseSessionPermit {
    _global: tokio::sync::OwnedSemaphorePermit,
    _connection: tokio::sync::OwnedSemaphorePermit,
}

#[derive(Clone, Copy, Debug)]
pub struct DatabaseSessionGateError;

impl DatabaseSessionGates {
    #[must_use]
    pub fn new(maximum_concurrent_sessions: usize) -> Self {
        Self {
            global: Arc::new(Semaphore::new(maximum_concurrent_sessions.max(1))),
            per_connection: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn acquire(
        &self,
        connection_id: &str,
    ) -> Result<DatabaseSessionPermit, DatabaseSessionGateError> {
        let connection = {
            let mut gates = self
                .per_connection
                .lock()
                .map_err(|_| DatabaseSessionGateError)?;
            gates.retain(|_, gate| gate.strong_count() > 0);
            if let Some(existing) = gates.get(connection_id).and_then(Weak::upgrade) {
                existing
            } else {
                let gate = Arc::new(Semaphore::new(1));
                gates.insert(connection_id.to_owned(), Arc::downgrade(&gate));
                gate
            }
        };
        let connection = connection
            .acquire_owned()
            .await
            .map_err(|_| DatabaseSessionGateError)?;
        let global = self
            .global
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| DatabaseSessionGateError)?;
        Ok(DatabaseSessionPermit {
            _global: global,
            _connection: connection,
        })
    }

    #[must_use]
    pub fn active_connection_gate_count(&self) -> usize {
        self.per_connection
            .lock()
            .map(|gates| {
                gates
                    .values()
                    .filter(|gate| gate.strong_count() > 0)
                    .count()
            })
            .unwrap_or(usize::MAX)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ConnectionTestReport {
    pub tested_at: DateTime<Utc>,
    pub duration_ms: u64,
    pub engine_version: String,
    pub engine_variant: Option<String>,
    pub engine_edition: Option<String>,
    pub support_state: String,
    pub capabilities: Vec<ConnectionCapabilityReport>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConnectionCapabilityReport {
    pub capability: String,
    pub state: String,
    pub reason_code: Option<String>,
}

#[async_trait]
pub trait ConnectionTester: Send + Sync {
    async fn test(
        &self,
        connection: ConnectionRecord,
        test_generation: i64,
    ) -> Result<ConnectionTestReport, String>;
}

#[derive(Clone, Debug)]
pub struct CountMonitorTestReport {
    pub source_as_of: DateTime<Utc>,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: Option<DateTime<Utc>>,
    pub measurement: CustomMonitorMeasurement,
    pub source_epoch: String,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug)]
pub struct CountMonitorTestError {
    pub reason_code: String,
    pub restricted: bool,
    pub cancellation_state: CancellationState,
}

#[async_trait]
pub trait CountMonitorTester: Send + Sync {
    async fn test(
        &self,
        connection: ConnectionRecord,
        monitor: CustomMonitorRecord,
        credential: CustomMonitorCredentialRecord,
        test_generation: i64,
    ) -> Result<CountMonitorTestReport, CountMonitorTestError>;
}

#[must_use]
pub fn collector_health_registry() -> CollectorHealthRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

#[derive(Clone)]
pub struct ApiState {
    repository: Arc<dyn TelemetryRepository>,
    auth: AuthService,
    secure_cookies: bool,
    started_at: DateTime<Utc>,
    storage: StorageSettings,
    freshness_max_age_seconds: i64,
    collector_health: CollectorHealthRegistry,
    demo_mode: bool,
    connection_tester: Option<Arc<dyn ConnectionTester>>,
    connection_test_slots: Arc<Semaphore>,
    count_monitor_tester: Option<Arc<dyn CountMonitorTester>>,
    count_monitor_test_slots: Arc<Semaphore>,
    database_session_gates: DatabaseSessionGates,
}

#[derive(Clone, Debug, Serialize)]
pub struct StorageSettings {
    pub control_database: String,
    pub outbox_directory: String,
    pub export_directory: String,
    pub telemetry_url: String,
    pub telemetry_database: String,
    pub detail_retention_days: u32,
    pub rollup_retention_days: u32,
    pub rollups_active: bool,
    pub outbox_max_bytes: u64,
}

impl Default for StorageSettings {
    fn default() -> Self {
        Self {
            control_database: "./data/blackbear.db".into(),
            outbox_directory: "./data/outbox".into(),
            export_directory: "./data/exports".into(),
            telemetry_url: "http://clickhouse:8123".into(),
            telemetry_database: "blackbear".into(),
            detail_retention_days: 14,
            rollup_retention_days: 90,
            rollups_active: false,
            outbox_max_bytes: 5 * 1024 * 1024 * 1024,
        }
    }
}

impl ApiState {
    #[must_use]
    pub fn new(
        repository: Arc<dyn TelemetryRepository>,
        auth: AuthService,
        secure_cookies: bool,
    ) -> Self {
        Self {
            repository,
            auth,
            secure_cookies,
            started_at: Utc::now(),
            storage: StorageSettings::default(),
            freshness_max_age_seconds: 180,
            collector_health: collector_health_registry(),
            demo_mode: false,
            connection_tester: None,
            connection_test_slots: Arc::new(Semaphore::new(1)),
            count_monitor_tester: None,
            count_monitor_test_slots: Arc::new(Semaphore::new(1)),
            database_session_gates: DatabaseSessionGates::new(1),
        }
    }

    #[must_use]
    pub fn with_storage_settings(mut self, storage: StorageSettings) -> Self {
        self.storage = storage;
        self
    }

    #[must_use]
    pub fn with_freshness_max_age(mut self, seconds: u64) -> Self {
        self.freshness_max_age_seconds = seconds.clamp(1, 86400) as i64;
        self
    }

    #[must_use]
    pub fn with_collector_health(mut self, collector_health: CollectorHealthRegistry) -> Self {
        self.collector_health = collector_health;
        self
    }

    #[must_use]
    pub fn with_demo_mode(mut self, demo_mode: bool) -> Self {
        self.demo_mode = demo_mode;
        self
    }

    #[must_use]
    pub fn with_connection_tester(mut self, tester: Arc<dyn ConnectionTester>) -> Self {
        self.connection_tester = Some(tester);
        self
    }

    #[must_use]
    pub fn with_connection_test_limit(mut self, maximum_concurrent_tests: usize) -> Self {
        self.connection_test_slots = Arc::new(Semaphore::new(maximum_concurrent_tests.clamp(1, 8)));
        self
    }

    #[must_use]
    pub fn with_count_monitor_tester(mut self, tester: Arc<dyn CountMonitorTester>) -> Self {
        self.count_monitor_tester = Some(tester);
        self
    }

    #[must_use]
    pub fn with_count_monitor_test_limit(mut self, maximum_concurrent_tests: usize) -> Self {
        self.count_monitor_test_slots =
            Arc::new(Semaphore::new(maximum_concurrent_tests.clamp(1, 8)));
        self
    }

    #[must_use]
    pub fn with_database_session_gates(mut self, gates: DatabaseSessionGates) -> Self {
        self.database_session_gates = gates;
        self
    }
}

pub fn router(state: ApiState) -> Router {
    let protected = Router::new()
        .route("/api/v1/auth/me", get(current_user))
        .route("/api/v1/auth/logout", post(logout))
        .route("/api/v1/inventory/scopes", get(database_scopes))
        .route(
            "/api/v1/connections",
            get(list_connections).post(create_connection),
        )
        .route(
            "/api/v1/connections/{connection_id}/test",
            post(test_connection),
        )
        .route(
            "/api/v1/connections/{connection_id}/enabled",
            put(set_connection_enabled),
        )
        .route(
            "/api/v1/connections/{connection_id}/credential",
            put(rotate_connection_credential).delete(delete_connection_credential),
        )
        .route(
            "/api/v1/custom-monitors",
            get(list_custom_monitors).post(create_custom_monitor),
        )
        .route(
            "/api/v1/custom-monitors/targets",
            get(custom_monitor_targets),
        )
        .route(
            "/api/v1/custom-monitors/{monitor_id}/test",
            post(test_custom_monitor),
        )
        .route(
            "/api/v1/custom-monitors/{monitor_id}/enabled",
            put(set_custom_monitor_enabled),
        )
        .route(
            "/api/v1/custom-monitors/{monitor_id}/credential",
            put(rotate_custom_monitor_credential).delete(delete_custom_monitor_credential),
        )
        .route(
            "/api/v1/custom-monitors/{monitor_id}/runs",
            get(custom_monitor_runs),
        )
        .route("/api/v1/users", get(list_users).post(create_user))
        .route("/api/v1/users/{user_id}", put(update_user))
        .route("/api/v1/settings/storage", get(storage_settings))
        .route("/api/v1/monitoring/overview", get(monitoring_overview))
        .route("/api/v1/collector/health", get(collector_health))
        .route("/api/v1/collector/runs", get(collection_runs))
        .route("/api/v1/queries/top", get(top_queries))
        .route("/api/v1/collections/evidence", get(collection_evidence))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_authentication,
        ));

    Router::new()
        .route("/health/live", get(liveness))
        .route("/health/ready", get(readiness))
        .route("/api/v1/capabilities", get(capabilities))
        .route("/api/v1/auth/status", get(auth_status))
        .route(
            "/api/v1/auth/setup",
            post(setup_admin).layer(DefaultBodyLimit::max(4 * 1024)),
        )
        .route(
            "/api/v1/auth/login",
            post(login).layer(DefaultBodyLimit::max(4 * 1024)),
        )
        .merge(protected)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    service: &'static str,
    version: &'static str,
    started_at: DateTime<Utc>,
}

async fn liveness(State(state): State<ApiState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "blackbear-node",
        version: env!("CARGO_PKG_VERSION"),
        started_at: state.started_at,
    })
}

async fn readiness(State(state): State<ApiState>) -> Response {
    let ready = state.repository.is_ready().await;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    (
        status,
        Json(HealthResponse {
            status: if ready { "ready" } else { "not_ready" },
            service: "blackbear-node",
            version: env!("CARGO_PKG_VERSION"),
            started_at: state.started_at,
        }),
    )
        .into_response()
}

#[derive(Serialize)]
struct CapabilityResponse {
    api_version: &'static str,
    local_auth: bool,
    database_scoping: bool,
    demo_mode_supported: bool,
}

async fn capabilities() -> Json<CapabilityResponse> {
    Json(CapabilityResponse {
        api_version: "v1",
        local_auth: true,
        database_scoping: true,
        demo_mode_supported: true,
    })
}

#[derive(Serialize)]
struct AuthStatusResponse {
    needs_setup: bool,
}

async fn auth_status(State(state): State<ApiState>) -> Result<Json<AuthStatusResponse>, ApiError> {
    Ok(Json(AuthStatusResponse {
        needs_setup: state.auth.needs_setup().await?,
    }))
}

#[derive(Deserialize)]
struct Credentials {
    username: String,
    password: String,
}

#[derive(Serialize)]
struct SessionResponse {
    user: AuthenticatedUser,
    expires_at: DateTime<Utc>,
}

async fn setup_admin(
    State(state): State<ApiState>,
    Json(credentials): Json<Credentials>,
) -> Result<Response, ApiError> {
    let session = state
        .auth
        .setup_admin(credentials.username, credentials.password)
        .await?;
    Ok(created_session_response(
        session,
        state.secure_cookies,
        StatusCode::CREATED,
    ))
}

async fn login(
    State(state): State<ApiState>,
    Json(credentials): Json<Credentials>,
) -> Result<Response, ApiError> {
    let session = state
        .auth
        .login(credentials.username, credentials.password)
        .await?;
    Ok(created_session_response(
        session,
        state.secure_cookies,
        StatusCode::OK,
    ))
}

async fn current_user(Extension(user): Extension<AuthenticatedUser>) -> Json<AuthenticatedUser> {
    Json(user)
}

async fn logout(State(state): State<ApiState>, headers: HeaderMap) -> Result<Response, ApiError> {
    if let Some(token) = session_token(&headers) {
        state.auth.logout(token.to_owned()).await?;
    }

    let mut response = StatusCode::NO_CONTENT.into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static("blackbear_session=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0"),
    );
    Ok(response)
}

fn created_session_response(
    session: CreatedSession,
    secure_cookies: bool,
    status: StatusCode,
) -> Response {
    let cookie = format!(
        "{SESSION_COOKIE}={}; HttpOnly; SameSite=Lax; Path=/; Max-Age={}{}",
        session.token,
        8 * 60 * 60,
        if secure_cookies { "; Secure" } else { "" }
    );
    let mut response = (
        status,
        Json(SessionResponse {
            user: session.user,
            expires_at: session.expires_at,
        }),
    )
        .into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&cookie).expect("generated session cookie is a valid header"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn require_authentication(
    State(state): State<ApiState>,
    mut request: Request,
    next: Next,
) -> Response {
    let Some(token) = session_token(request.headers()) else {
        return ApiError::Unauthorized.into_response();
    };

    let mut response = match state.auth.authenticate(token.to_owned()).await {
        Ok(Some(user)) => {
            request.extensions_mut().insert(user);
            next.run(request).await
        }
        Ok(None) => ApiError::Unauthorized.into_response(),
        Err(error) => ApiError::Auth(error).into_response(),
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn session_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .filter_map(|cookie| cookie.trim().split_once('='))
        .find_map(|(name, value)| (name == SESSION_COOKIE).then_some(value))
}

#[derive(Serialize)]
struct DatabaseScopesResponse {
    data: Vec<DatabaseScope>,
}

async fn database_scopes(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> Result<Json<DatabaseScopesResponse>, ApiError> {
    let filter = QueryFilter {
        allowed_project_ids: if user.role == "admin" {
            None
        } else {
            Some(user.project_ids.clone())
        },
        allowed_instance_ids: allowed_database_resources(&user),
        ..QueryFilter::default()
    };
    let data = state.repository.database_scopes(&filter).await?;
    Ok(Json(DatabaseScopesResponse { data }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateConnectionInput {
    project_id: String,
    name: String,
    instance_id: String,
    environment: String,
    engine: DatabaseEngine,
    host: String,
    port: u16,
    bootstrap_database: String,
    username: String,
    tls_mode: String,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    secret_source: Option<String>,
}

#[derive(Serialize)]
struct ConnectionsResponse {
    data: Vec<ConnectionRecord>,
}

async fn list_connections(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> Result<Json<ConnectionsResponse>, ApiError> {
    require_admin(&user)?;
    Ok(Json(ConnectionsResponse {
        data: state.auth.list_connections().await?,
    }))
}

async fn create_connection(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(input): Json<CreateConnectionInput>,
) -> Result<(StatusCode, Json<ConnectionRecord>), ApiError> {
    require_admin(&user)?;
    for (label, value, maximum) in [
        ("project", input.project_id.as_str(), 128),
        ("name", input.name.as_str(), 128),
        ("instance ID", input.instance_id.as_str(), 128),
        ("environment", input.environment.as_str(), 64),
        ("host", input.host.as_str(), 253),
        ("bootstrap database", input.bootstrap_database.as_str(), 128),
        ("username", input.username.as_str(), 128),
        ("TLS mode", input.tls_mode.as_str(), 32),
    ] {
        let value = value.trim();
        if value.is_empty() || value.len() > maximum || value.chars().any(char::is_control) {
            return Err(ApiError::InvalidConnection(format!(
                "Connection {label} must be 1-{maximum} non-control characters"
            )));
        }
    }
    if input.port == 0 {
        return Err(ApiError::InvalidConnection(
            "Connection port must be greater than zero".into(),
        ));
    }
    if !matches!(
        input.engine,
        DatabaseEngine::PostgreSql | DatabaseEngine::MicrosoftSqlServer
    ) {
        return Err(ApiError::InvalidConnection(
            "Only PostgreSQL and Microsoft SQL Server connections are available in M1".into(),
        ));
    }
    if input.engine == DatabaseEngine::PostgreSql
        && !matches!(input.tls_mode.as_str(), "disable" | "verify-full")
    {
        return Err(ApiError::InvalidConnection(
            "PostgreSQL TLS mode must be disable or verify-full".into(),
        ));
    }
    if input.engine == DatabaseEngine::PostgreSql
        && input.tls_mode == "disable"
        && !is_loopback_host(&input.host)
    {
        return Err(ApiError::InvalidConnection(
            "Plaintext PostgreSQL transport is allowed only for loopback development endpoints"
                .into(),
        ));
    }
    if input.engine == DatabaseEngine::MicrosoftSqlServer
        && input.tls_mode != "verify-full"
        && input.tls_mode != "trust-server-certificate"
    {
        return Err(ApiError::InvalidConnection(
            "SQL Server TLS mode must be verify-full or trust-server-certificate for loopback development"
                .into(),
        ));
    }
    if input.engine == DatabaseEngine::MicrosoftSqlServer
        && input.tls_mode == "trust-server-certificate"
        && !is_loopback_host(&input.host)
    {
        return Err(ApiError::InvalidConnection(
            "SQL Server certificate bypass is allowed only for loopback development endpoints"
                .into(),
        ));
    }
    let connection_id = format!("conn-{}", Utc::now().timestamp_millis());
    let (secret_source, password) =
        resolve_new_connection_secret(input.password.as_deref(), input.secret_source.as_deref())?;

    let record = NewConnectionRecord {
        id: connection_id,
        project_id: input.project_id.trim().into(),
        name: input.name.trim().into(),
        instance_id: input.instance_id.trim().into(),
        environment: input.environment.trim().into(),
        engine: input.engine,
        host: input.host.trim().into(),
        port: input.port,
        bootstrap_database: input.bootstrap_database.trim().into(),
        username: input.username.trim().into(),
        tls_mode: input.tls_mode.trim().into(),
        secret_source,
        status: "pending".into(),
    };
    let connection = if let Some(password) = password {
        state
            .auth
            .create_connection_with_password(record, password, user.id)
            .await?
    } else {
        state
            .auth
            .create_connection_with_legacy_secret(record, user.id)
            .await?
    };
    Ok((StatusCode::CREATED, Json(connection)))
}

fn resolve_new_connection_secret(
    password: Option<&str>,
    legacy_source: Option<&str>,
) -> Result<(String, Option<String>), ApiError> {
    match (password, legacy_source) {
        (Some(password), None) => {
            validate_database_credential(password).map_err(ApiError::InvalidConnection)?;
            Ok((String::new(), Some(password.to_owned())))
        }
        (None, Some(source)) => validate_legacy_secret_source(source)
            .map(|source| (source.to_owned(), None))
            .map_err(ApiError::InvalidConnection),
        (Some(_), Some(_)) => Err(ApiError::InvalidConnection(
            "Provide a password or a legacy secret source, not both".into(),
        )),
        (None, None) => Err(ApiError::InvalidConnection(
            "Connection password is required".into(),
        )),
    }
}

fn validate_database_credential(secret: &str) -> Result<(), String> {
    if secret.is_empty() || secret.len() > 16 * 1024 {
        return Err("Database password must be between 1 and 16384 bytes".into());
    }
    Ok(())
}

fn validate_legacy_secret_source(source: &str) -> Result<&str, String> {
    let source = source.trim();
    let variable = source
        .strip_prefix("env:")
        .ok_or_else(|| "Legacy secret source must use the env: scheme".to_owned())?;
    if variable.is_empty()
        || source.len() > 128
        || !variable
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err("Secret environment variable name is invalid".into());
    }
    Ok(source)
}

#[derive(Serialize)]
struct ConnectionTestResponse {
    connection: ConnectionRecord,
    report: ConnectionTestReport,
    eligible_for_enable: bool,
    blocking_reasons: Vec<String>,
}

async fn test_connection(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(connection_id): Path<String>,
) -> Result<Json<ConnectionTestResponse>, ApiError> {
    require_admin(&user)?;
    let connection = state.auth.connection(connection_id.clone()).await?;
    if matches!(
        connection.status.as_str(),
        "enabled" | "connected" | "degraded" | "restricted" | "unsupported"
    ) {
        return Err(ApiError::InvalidConnection(
            "Disable the connection before running a standalone test".into(),
        ));
    }
    let tester = state
        .connection_tester
        .as_ref()
        .ok_or(ApiError::ConnectionTesterUnavailable)?;
    let _test_slot = state
        .connection_test_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::ConnectionTestCapacityExhausted)?;
    // Invalidate any prior successful test before touching the database. A failed
    // re-test must never leave stale authorization to enable collection.
    let expected_status = connection.status.clone();
    let (connection, test_generation) = state
        .auth
        .begin_connection_test(connection_id.clone(), expected_status)
        .await?;
    let report = tester
        .test(connection.clone(), test_generation)
        .await
        .map_err(ApiError::ConnectionTestFailed)?;
    let mut blocking_reasons = connection_test_blocking_reasons(&connection, &report);
    let (connection, committed) = if blocking_reasons.is_empty() {
        state
            .auth
            .record_connection_test(connection_id.clone(), test_generation)
            .await?
    } else {
        (state.auth.connection(connection_id).await?, false)
    };
    if blocking_reasons.is_empty() && !committed {
        blocking_reasons.push("connection_test_superseded_by_state_change".into());
    }
    let eligible_for_enable = blocking_reasons.is_empty() && connection.status == "tested";
    Ok(Json(ConnectionTestResponse {
        connection,
        report,
        eligible_for_enable,
        blocking_reasons,
    }))
}

fn connection_test_blocking_reasons(
    connection: &ConnectionRecord,
    report: &ConnectionTestReport,
) -> Vec<String> {
    let mut reasons = Vec::new();
    if !matches!(report.support_state.as_str(), "supported" | "preview") {
        reasons.push(format!(
            "engine_support_state_{}",
            report.support_state.replace('-', "_")
        ));
    }
    let capability_reason = |capability: &str, fallback: &str| {
        report
            .capabilities
            .iter()
            .find(|status| status.capability == capability)
            .filter(|status| status.state == "available")
            .map(|_| None)
            .unwrap_or_else(|| {
                Some(
                    report
                        .capabilities
                        .iter()
                        .find(|status| status.capability == capability)
                        .and_then(|status| status.reason_code.clone())
                        .unwrap_or_else(|| fallback.to_owned()),
                )
            })
    };
    if let Some(reason) = capability_reason(
        "qan.statement_statistics",
        "query_analytics_capability_not_available",
    ) {
        reasons.push(reason);
    }
    if connection.engine == DatabaseEngine::PostgreSql {
        if let Some(reason) = capability_reason(
            "foundation.least_privilege",
            "least_privilege_capability_not_available",
        ) {
            reasons.push(reason);
        }
    }
    reasons.sort();
    reasons.dedup();
    reasons
}

#[derive(Deserialize)]
struct SetConnectionEnabledInput {
    enabled: bool,
}

async fn set_connection_enabled(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(connection_id): Path<String>,
    Json(input): Json<SetConnectionEnabledInput>,
) -> Result<Json<ConnectionRecord>, ApiError> {
    require_admin(&user)?;
    Ok(Json(
        state
            .auth
            .set_connection_enabled(connection_id, input.enabled)
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RotateConnectionCredentialInput {
    password: String,
}

async fn rotate_connection_credential(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(connection_id): Path<String>,
    Json(input): Json<RotateConnectionCredentialInput>,
) -> Result<Json<ConnectionRecord>, ApiError> {
    require_admin(&user)?;
    validate_database_credential(&input.password).map_err(ApiError::InvalidConnection)?;
    state.auth.connection(connection_id.clone()).await?;
    let _database_session = acquire_credential_mutation_gate(&state, &connection_id).await?;
    Ok(Json(
        state
            .auth
            .rotate_connection_credential(connection_id, input.password, user.id)
            .await?,
    ))
}

async fn delete_connection_credential(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(connection_id): Path<String>,
) -> Result<Json<ConnectionRecord>, ApiError> {
    require_admin(&user)?;
    state.auth.connection(connection_id.clone()).await?;
    let _database_session = acquire_credential_mutation_gate(&state, &connection_id).await?;
    Ok(Json(
        state
            .auth
            .delete_connection_credential(connection_id, user.id)
            .await?,
    ))
}

async fn acquire_credential_mutation_gate(
    state: &ApiState,
    connection_id: &str,
) -> Result<DatabaseSessionPermit, ApiError> {
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        state.database_session_gates.acquire(connection_id),
    )
    .await
    .map_err(|_| ApiError::CredentialMutationUnavailable)?
    .map_err(|_| ApiError::CredentialMutationUnavailable)
}

const CUSTOM_MONITOR_MAX_BATCH_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateCustomMonitorInput {
    connection_id: String,
    name: String,
    schema_name: String,
    table_name: String,
    time_column: String,
    #[serde(default)]
    definition: CustomMonitorDefinition,
    interval_seconds: u64,
    threshold: Option<CustomMonitorThreshold>,
    credential_username: String,
    #[serde(default)]
    credential_password: Option<String>,
    #[serde(default)]
    credential_secret_source: Option<String>,
}

#[derive(Serialize)]
struct CustomMonitorsResponse {
    data: Vec<CustomMonitorRecord>,
}

#[derive(Serialize)]
struct CustomMonitorTarget {
    id: String,
    project_id: String,
    engine: DatabaseEngine,
    name: String,
    environment: String,
    database_name: String,
}

#[derive(Serialize)]
struct CustomMonitorTargetsResponse {
    data: Vec<CustomMonitorTarget>,
}

async fn custom_monitor_targets(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> Result<Json<CustomMonitorTargetsResponse>, ApiError> {
    let data = state
        .auth
        .list_connections_for_access(
            allowed_projects(&user, None)?,
            allowed_database_resources(&user),
            1_000,
        )
        .await?
        .into_iter()
        .filter(|connection| {
            matches!(
                connection.engine,
                DatabaseEngine::PostgreSql | DatabaseEngine::MicrosoftSqlServer
            )
        })
        .map(|connection| CustomMonitorTarget {
            id: connection.id,
            project_id: connection.project_id,
            engine: connection.engine,
            name: connection.name,
            environment: connection.environment,
            database_name: connection.bootstrap_database,
        })
        .collect();
    Ok(Json(CustomMonitorTargetsResponse { data }))
}

async fn list_custom_monitors(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> Result<Json<CustomMonitorsResponse>, ApiError> {
    let monitors = state
        .auth
        .list_custom_monitors_for_access(
            allowed_projects(&user, None)?,
            allowed_database_resources(&user),
            1_000,
        )
        .await?;
    Ok(Json(CustomMonitorsResponse { data: monitors }))
}

async fn create_custom_monitor(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(input): Json<CreateCustomMonitorInput>,
) -> Result<(StatusCode, Json<CustomMonitorRecord>), ApiError> {
    require_monitor_manager(&user)?;
    validate_custom_monitor_input(&input)?;
    let connection = authorized_connection(&state, &user, &input.connection_id).await?;
    if !connection_fields_fit_custom_monitor_budget(&connection) {
        return Err(ApiError::InvalidCustomMonitor(
            "Connection metadata exceeds the bounded custom-monitor evidence budget".into(),
        ));
    }
    if !matches!(
        connection.engine,
        DatabaseEngine::PostgreSql | DatabaseEngine::MicrosoftSqlServer
    ) {
        return Err(ApiError::InvalidCustomMonitor(
            "M2 Preview custom monitors support PostgreSQL and constrained SQL Server targets"
                .into(),
        ));
    }
    if input.credential_username.trim() == connection.username {
        return Err(ApiError::InvalidCustomMonitor(
            "Custom monitor credentials must be separate from the query analytics connection"
                .into(),
        ));
    }
    let unique = Utc::now().timestamp_nanos_opt().unwrap_or_default();
    let credential_id = format!("monitor-credential-{unique}");
    let (credential_secret_source, credential_password) = resolve_new_custom_monitor_secret(
        input.credential_password.as_deref(),
        input.credential_secret_source.as_deref(),
    )?;
    let definition = match input.definition {
        CustomMonitorDefinition::WindowedCount => CustomMonitorDefinition::WindowedCount,
        CustomMonitorDefinition::WindowedSum { value_column, unit } => {
            CustomMonitorDefinition::WindowedSum {
                value_column: value_column.trim().into(),
                unit: unit.trim().into(),
            }
        }
        CustomMonitorDefinition::LatestRecordAge => CustomMonitorDefinition::LatestRecordAge,
        CustomMonitorDefinition::WindowedMissingRecords {
            expected_minimum_count,
        } => CustomMonitorDefinition::WindowedMissingRecords {
            expected_minimum_count,
        },
        CustomMonitorDefinition::WindowedStatusDistribution {
            status_column,
            categories,
        } => CustomMonitorDefinition::WindowedStatusDistribution {
            status_column: status_column.trim().into(),
            categories: categories
                .into_iter()
                .map(|category| blackbear_core_domain::StatusCategoryDefinition {
                    id: category.id.trim().into(),
                    value: category.value.trim().into(),
                })
                .collect(),
        },
    };
    let record = NewCustomMonitorRecord {
        id: format!("monitor-{unique}"),
        project_id: connection.project_id,
        connection_id: connection.id,
        credential_id,
        name: input.name.trim().into(),
        schema_name: input.schema_name.trim().into(),
        table_name: input.table_name.trim().into(),
        time_column: input.time_column.trim().into(),
        definition,
        interval_seconds: input.interval_seconds,
        threshold: input.threshold,
        credential_username: input.credential_username.trim().into(),
        credential_secret_source,
    };
    let monitor = if let Some(password) = credential_password {
        state
            .auth
            .create_custom_monitor_with_password(record, user.id, password)
            .await?
    } else {
        state.auth.create_custom_monitor(record, user.id).await?
    };
    Ok((StatusCode::CREATED, Json(monitor)))
}

fn resolve_new_custom_monitor_secret(
    password: Option<&str>,
    legacy_source: Option<&str>,
) -> Result<(String, Option<String>), ApiError> {
    match (password, legacy_source) {
        (Some(password), None) => {
            validate_database_credential(password).map_err(ApiError::InvalidCustomMonitor)?;
            Ok((String::new(), Some(password.to_owned())))
        }
        (None, Some(source)) => validate_legacy_secret_source(source)
            .map(|source| (source.to_owned(), None))
            .map_err(ApiError::InvalidCustomMonitor),
        (Some(_), Some(_)) => Err(ApiError::InvalidCustomMonitor(
            "Provide a credential password or a legacy secret source, not both".into(),
        )),
        (None, None) => Err(ApiError::InvalidCustomMonitor(
            "Credential password is required".into(),
        )),
    }
}

fn validate_custom_monitor_input(input: &CreateCustomMonitorInput) -> Result<(), ApiError> {
    for (label, value, maximum) in [
        ("name", input.name.as_str(), 128),
        ("schema name", input.schema_name.as_str(), 63),
        ("table name", input.table_name.as_str(), 63),
        ("time column", input.time_column.as_str(), 63),
        (
            "credential username",
            input.credential_username.as_str(),
            63,
        ),
    ] {
        let value = value.trim();
        if value.is_empty() || value.len() > maximum || value.chars().any(char::is_control) {
            return Err(ApiError::InvalidCustomMonitor(format!(
                "Custom monitor {label} must be 1-{maximum} non-control characters"
            )));
        }
    }
    if !(300..=86_400).contains(&input.interval_seconds) {
        return Err(ApiError::InvalidCustomMonitor(
            "Interval must be between 300 and 86400 seconds".into(),
        ));
    }
    input
        .definition
        .validate()
        .map_err(|error| ApiError::InvalidCustomMonitor(error.into()))?;
    if let CustomMonitorDefinition::WindowedSum { value_column, .. } = &input.definition {
        if value_column == input.time_column.trim() {
            return Err(ApiError::InvalidCustomMonitor(
                "Sum value column must be distinct from the time column".into(),
            ));
        }
    }
    if matches!(
        &input.definition,
        CustomMonitorDefinition::WindowedStatusDistribution { status_column, .. }
            if status_column == input.time_column.trim()
    ) {
        return Err(ApiError::InvalidCustomMonitor(
            "Status column must be distinct from the time column".into(),
        ));
    }
    if let Some(threshold) = &input.threshold {
        threshold
            .validate()
            .map_err(|error| ApiError::InvalidCustomMonitor(error.into()))?;
        if !threshold.matches_definition(&input.definition) {
            return Err(ApiError::InvalidCustomMonitor(
                "Threshold target does not match the monitor template".into(),
            ));
        }
    }
    Ok(())
}

fn connection_fields_fit_custom_monitor_budget(connection: &ConnectionRecord) -> bool {
    [
        (&connection.project_id, 128),
        (&connection.name, 128),
        (&connection.instance_id, 128),
        (&connection.environment, 64),
        (&connection.host, 253),
        (&connection.bootstrap_database, 128),
        (&connection.username, 128),
        (&connection.tls_mode, 32),
        (&connection.secret_source, 128),
    ]
    .into_iter()
    .all(|(value, maximum)| {
        !value.is_empty() && value.len() <= maximum && !value.chars().any(char::is_control)
    })
}

#[derive(Serialize)]
struct CustomMonitorTestResponse {
    monitor: CustomMonitorRecord,
    run: CustomMonitorRun,
    eligible_for_enable: bool,
}

async fn test_custom_monitor(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(monitor_id): Path<String>,
) -> Result<Json<CustomMonitorTestResponse>, ApiError> {
    require_monitor_manager(&user)?;
    let current = authorized_monitor(&state, &user, &monitor_id).await?;
    if current.status == "enabled" {
        return Err(ApiError::InvalidCustomMonitor(
            "Disable the custom monitor before running a standalone test".into(),
        ));
    }
    let tester = state
        .count_monitor_tester
        .as_ref()
        .ok_or(ApiError::CustomMonitorTesterUnavailable)?;
    let _slot = state
        .count_monitor_test_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::CustomMonitorTestCapacityExhausted)?;
    let admission = state
        .repository
        .reserve_collection(CUSTOM_MONITOR_MAX_BATCH_BYTES)
        .await?;
    let (monitor, credential, test_generation) = state
        .auth
        .begin_custom_monitor_test(monitor_id.clone(), current.revision, user.id)
        .await?;
    let connection = authorized_connection(&state, &user, &monitor.connection_id).await?;
    let started_at = Utc::now();
    let execution = tester
        .test(
            connection.clone(),
            monitor.clone(),
            credential,
            test_generation,
        )
        .await
        .and_then(|report| {
            if report.measurement.matches_definition(&monitor.definition) {
                Ok(report)
            } else {
                Err(CountMonitorTestError {
                    reason_code: "custom_monitor_measurement_definition_mismatch".into(),
                    restricted: false,
                    cancellation_state: CancellationState::NotRequired,
                })
            }
        });
    let completed_at = Utc::now();
    match execution {
        Ok(report) => {
            let fresh_until = report.window_end.unwrap_or(report.source_as_of)
                + chrono::Duration::seconds(monitor.interval_seconds as i64);
            let mut run = CustomMonitorRun {
                schema_version: monitor.definition.run_schema_version(),
                run_id: format!("test:{monitor_id}:{test_generation}"),
                run_kind: CustomMonitorRunKind::ManualTest,
                monitor_id: monitor_id.clone(),
                config_revision: monitor.revision,
                schedule_generation: monitor.schedule_generation,
                interval_seconds: monitor.interval_seconds,
                scheduled_at: started_at,
                started_at,
                completed_at,
                source_as_of: Some(report.source_as_of),
                fresh_until: Some(fresh_until),
                window_start: report.window_start,
                window_end: report.window_end,
                scope: connection_scope(&connection),
                template: monitor.definition.template(),
                count: None,
                measurement: Some(report.measurement),
                availability: EvidenceAvailability::Available,
                coverage: EvidenceCoverage::Complete,
                reason_code: None,
                threshold_state: ThresholdState::Unknown,
                database_operation_duration_ms: Some(report.database_operation_duration_ms),
                encoded_batch_bytes: None,
                missed_intervals: 0,
                source_epoch: Some(report.source_epoch.clone()),
                cancellation_state: CancellationState::NotRequired,
            };
            run.threshold_state =
                run.threshold_state_at(report.source_as_of, monitor.threshold.as_ref());
            state
                .repository
                .insert_custom_monitor_run_with_admission(admission, run.clone())
                .await?;
            // Durable evidence must exist before this configuration becomes
            // eligible to enable. A superseded test can remain as history but
            // never authorizes the current schedule generation.
            let (committed_monitor, committed) = state
                .auth
                .complete_custom_monitor_test(
                    monitor_id.clone(),
                    test_generation,
                    monitor.schedule_generation,
                    report.source_epoch,
                    user.id,
                )
                .await?;
            if !committed {
                return Err(ApiError::Auth(AuthError::CustomMonitorStateChanged));
            }
            Ok(Json(CustomMonitorTestResponse {
                eligible_for_enable: committed_monitor.status == "tested",
                monitor: committed_monitor,
                run,
            }))
        }
        Err(error) => {
            let run = unavailable_custom_monitor_run(
                &monitor,
                connection_scope(&connection),
                format!("test:{monitor_id}:{test_generation}"),
                CustomMonitorRunKind::ManualTest,
                started_at,
                completed_at,
                error.reason_code.clone(),
                error.restricted,
                error.cancellation_state,
                0,
            );
            state
                .repository
                .insert_custom_monitor_run_with_admission(admission, run)
                .await?;
            state
                .auth
                .record_custom_monitor_test_failure(
                    monitor_id.clone(),
                    test_generation,
                    user.id,
                    error.reason_code.clone(),
                )
                .await?;
            let after = state.auth.custom_monitor(monitor_id.clone()).await?;
            if after.schedule_generation != monitor.schedule_generation || after.status != "pending"
            {
                return Err(ApiError::Auth(AuthError::CustomMonitorStateChanged));
            }
            Err(ApiError::CustomMonitorTestFailed(error.reason_code))
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetCustomMonitorEnabledInput {
    enabled: bool,
    expected_revision: u64,
}

async fn set_custom_monitor_enabled(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(monitor_id): Path<String>,
    Json(input): Json<SetCustomMonitorEnabledInput>,
) -> Result<Json<CustomMonitorRecord>, ApiError> {
    require_monitor_manager(&user)?;
    authorized_monitor(&state, &user, &monitor_id).await?;
    Ok(Json(
        state
            .auth
            .set_custom_monitor_enabled(monitor_id, input.expected_revision, input.enabled, user.id)
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RotateCustomMonitorCredentialInput {
    expected_revision: u64,
    credential_username: String,
    credential_password: String,
}

async fn rotate_custom_monitor_credential(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(monitor_id): Path<String>,
    Json(input): Json<RotateCustomMonitorCredentialInput>,
) -> Result<Json<CustomMonitorRecord>, ApiError> {
    require_monitor_manager(&user)?;
    let monitor = authorized_monitor(&state, &user, &monitor_id).await?;
    let connection = authorized_connection(&state, &user, &monitor.connection_id).await?;
    let username = input.credential_username.trim();
    if username.is_empty()
        || username.len() > 63
        || username.chars().any(char::is_control)
        || username == connection.username
    {
        return Err(ApiError::InvalidCustomMonitor(
            "Dedicated credential username must be 1-63 non-control characters and differ from the connection identity".into(),
        ));
    }
    validate_database_credential(&input.credential_password)
        .map_err(ApiError::InvalidCustomMonitor)?;
    let _database_session =
        acquire_credential_mutation_gate(&state, &monitor.connection_id).await?;
    Ok(Json(
        state
            .auth
            .rotate_custom_monitor_credential(
                monitor_id,
                input.expected_revision,
                username.into(),
                input.credential_password,
                user.id,
            )
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteCustomMonitorCredentialInput {
    expected_revision: u64,
}

async fn delete_custom_monitor_credential(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(monitor_id): Path<String>,
    Json(input): Json<DeleteCustomMonitorCredentialInput>,
) -> Result<Json<CustomMonitorRecord>, ApiError> {
    require_monitor_manager(&user)?;
    let monitor = authorized_monitor(&state, &user, &monitor_id).await?;
    let _database_session =
        acquire_credential_mutation_gate(&state, &monitor.connection_id).await?;
    Ok(Json(
        state
            .auth
            .delete_custom_monitor_credential(monitor_id, input.expected_revision, user.id)
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CustomMonitorRunsQuery {
    limit: Option<usize>,
}

#[derive(Serialize)]
struct CustomMonitorRunsResponse {
    captured_at: DateTime<Utc>,
    data: Vec<CustomMonitorRunView>,
}

#[derive(Serialize)]
struct CustomMonitorRunView {
    #[serde(flatten)]
    run: CustomMonitorRun,
    threshold_state_at_collection: ThresholdState,
    current_threshold_state: ThresholdState,
}

async fn custom_monitor_runs(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Path(monitor_id): Path<String>,
    Query(query): Query<CustomMonitorRunsQuery>,
) -> Result<Json<CustomMonitorRunsResponse>, ApiError> {
    let monitor = authorized_monitor(&state, &user, &monitor_id).await?;
    let connection = authorized_connection(&state, &user, &monitor.connection_id).await?;
    let filter = QueryFilter {
        project_id: Some(monitor.project_id),
        allowed_project_ids: allowed_projects(&user, None)?,
        allowed_instance_ids: allowed_database_resources(&user),
        environment: None,
        engine: Some(connection.engine),
        instance_id: Some(monitor.connection_id),
        database_name: None,
    };
    let runs = state
        .repository
        .custom_monitor_runs(&filter, &monitor_id, None, query.limit.unwrap_or(50))
        .await?;
    let captured_at = Utc::now();
    let data = runs
        .into_iter()
        .map(|run| CustomMonitorRunView {
            threshold_state_at_collection: run.threshold_state,
            current_threshold_state: run
                .threshold_state_at(captured_at, monitor.threshold.as_ref()),
            run,
        })
        .collect();
    Ok(Json(CustomMonitorRunsResponse { captured_at, data }))
}

fn require_monitor_manager(user: &AuthenticatedUser) -> Result<(), ApiError> {
    if matches!(user.role.as_str(), "admin" | "dba") {
        Ok(())
    } else {
        Err(ApiError::Forbidden)
    }
}

async fn authorized_connection(
    state: &ApiState,
    user: &AuthenticatedUser,
    connection_id: &str,
) -> Result<ConnectionRecord, ApiError> {
    let connection = state.auth.connection(connection_id.to_owned()).await?;
    if user_can_access_connection(user, &connection.project_id, &connection.id) {
        Ok(connection)
    } else {
        Err(ApiError::Auth(AuthError::ConnectionNotFound))
    }
}

async fn authorized_monitor(
    state: &ApiState,
    user: &AuthenticatedUser,
    monitor_id: &str,
) -> Result<CustomMonitorRecord, ApiError> {
    let monitor = state.auth.custom_monitor(monitor_id.to_owned()).await?;
    if user_can_access_connection(user, &monitor.project_id, &monitor.connection_id) {
        Ok(monitor)
    } else {
        Err(ApiError::Auth(AuthError::CustomMonitorNotFound))
    }
}

fn user_can_access_connection(
    user: &AuthenticatedUser,
    project_id: &str,
    connection_id: &str,
) -> bool {
    user.role == "admin"
        || (user.project_ids.iter().any(|allowed| allowed == project_id)
            && (user.database_resource_ids.is_empty()
                || user
                    .database_resource_ids
                    .iter()
                    .any(|allowed| allowed == connection_id)))
}

fn connection_scope(connection: &ConnectionRecord) -> DatabaseScope {
    DatabaseScope {
        project_id: connection.project_id.clone(),
        environment: connection.environment.clone(),
        engine: connection.engine.clone(),
        instance_id: connection.id.clone(),
        database_name: connection.bootstrap_database.clone(),
    }
}

#[allow(clippy::too_many_arguments)]
fn unavailable_custom_monitor_run(
    monitor: &CustomMonitorRecord,
    scope: DatabaseScope,
    run_id: String,
    run_kind: CustomMonitorRunKind,
    started_at: DateTime<Utc>,
    completed_at: DateTime<Utc>,
    reason_code: String,
    restricted: bool,
    cancellation_state: CancellationState,
    missed_intervals: u32,
) -> CustomMonitorRun {
    CustomMonitorRun {
        schema_version: monitor.definition.run_schema_version(),
        run_id,
        run_kind,
        monitor_id: monitor.id.clone(),
        config_revision: monitor.revision,
        schedule_generation: monitor.schedule_generation,
        interval_seconds: monitor.interval_seconds,
        scheduled_at: started_at,
        started_at,
        completed_at,
        source_as_of: None,
        fresh_until: None,
        window_start: None,
        window_end: None,
        scope,
        template: monitor.definition.template(),
        count: None,
        measurement: None,
        availability: if restricted {
            EvidenceAvailability::Restricted
        } else {
            EvidenceAvailability::Unavailable
        },
        coverage: EvidenceCoverage::Skipped,
        reason_code: Some(reason_code),
        threshold_state: ThresholdState::Unknown,
        database_operation_duration_ms: None,
        encoded_batch_bytes: None,
        missed_intervals,
        source_epoch: monitor.source_epoch.clone(),
        cancellation_state,
    }
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

#[derive(Deserialize)]
struct CreateUserInput {
    username: String,
    password: String,
    role: String,
    #[serde(default)]
    project_ids: Vec<String>,
    #[serde(default)]
    database_resource_ids: Vec<String>,
}

#[derive(Deserialize)]
struct UpdateUserInput {
    role: String,
    disabled: bool,
    #[serde(default)]
    project_ids: Vec<String>,
    #[serde(default)]
    database_resource_ids: Vec<String>,
}

#[derive(Serialize)]
struct UsersResponse {
    data: Vec<ManagedUser>,
}

async fn list_users(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> Result<Json<UsersResponse>, ApiError> {
    require_admin(&user)?;
    Ok(Json(UsersResponse {
        data: state.auth.list_users().await?,
    }))
}

async fn create_user(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Json(input): Json<CreateUserInput>,
) -> Result<(StatusCode, Json<ManagedUser>), ApiError> {
    require_admin(&user)?;
    let created = state
        .auth
        .create_user(
            input.username,
            input.password,
            input.role,
            input.project_ids,
            input.database_resource_ids,
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn update_user(
    State(state): State<ApiState>,
    Extension(current_user): Extension<AuthenticatedUser>,
    Path(user_id): Path<i64>,
    Json(input): Json<UpdateUserInput>,
) -> Result<Json<ManagedUser>, ApiError> {
    require_admin(&current_user)?;
    if current_user.id == user_id && (input.disabled || input.role != "admin") {
        return Err(ApiError::InvalidUser(
            "You cannot disable or remove the admin role from your own account".into(),
        ));
    }
    Ok(Json(
        state
            .auth
            .update_user(
                user_id,
                input.role,
                input.disabled,
                input.project_ids,
                input.database_resource_ids,
            )
            .await?,
    ))
}

async fn storage_settings(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
) -> Result<Json<StorageSettings>, ApiError> {
    require_admin(&user)?;
    Ok(Json(state.storage))
}

fn require_admin(user: &AuthenticatedUser) -> Result<(), ApiError> {
    if user.role == "admin" {
        Ok(())
    } else {
        Err(ApiError::Forbidden)
    }
}

fn allowed_projects(
    user: &AuthenticatedUser,
    requested: Option<&String>,
) -> Result<Option<Vec<String>>, ApiError> {
    if user.role == "admin" {
        return Ok(None);
    }
    if requested.is_some_and(|project| !user.project_ids.contains(project)) {
        return Err(ApiError::Forbidden);
    }
    Ok(Some(user.project_ids.clone()))
}

fn allowed_database_resources(user: &AuthenticatedUser) -> Option<Vec<String>> {
    if user.role == "admin" || user.database_resource_ids.is_empty() {
        None
    } else {
        Some(user.database_resource_ids.clone())
    }
}

fn configured_scopes(connections: &[ConnectionRecord], filter: &QueryFilter) -> Vec<DatabaseScope> {
    let mut scopes: Vec<_> = connections
        .iter()
        .filter(|connection| {
            connection_is_active(connection)
                && matches!(
                    connection.engine,
                    DatabaseEngine::PostgreSql | DatabaseEngine::MicrosoftSqlServer
                )
        })
        .map(|connection| DatabaseScope {
            project_id: connection.project_id.clone(),
            environment: connection.environment.clone(),
            engine: connection.engine.clone(),
            instance_id: connection.id.clone(),
            database_name: connection.bootstrap_database.clone(),
        })
        .filter(|scope| {
            filter
                .project_id
                .as_ref()
                .is_none_or(|value| value == &scope.project_id)
                && filter
                    .allowed_project_ids
                    .as_ref()
                    .is_none_or(|values| values.contains(&scope.project_id))
                && filter
                    .allowed_instance_ids
                    .as_ref()
                    .is_none_or(|values| values.contains(&scope.instance_id))
                && filter
                    .environment
                    .as_ref()
                    .is_none_or(|value| value == &scope.environment)
                && filter
                    .engine
                    .as_ref()
                    .is_none_or(|value| value == &scope.engine)
                && filter
                    .instance_id
                    .as_ref()
                    .is_none_or(|value| value == &scope.instance_id)
                && filter
                    .database_name
                    .as_ref()
                    .is_none_or(|value| value == &scope.database_name)
        })
        .collect();
    scopes.sort_by(|left, right| {
        (&left.project_id, &left.instance_id, &left.database_name).cmp(&(
            &right.project_id,
            &right.instance_id,
            &right.database_name,
        ))
    });
    scopes.dedup();
    scopes
}

fn connection_is_active(connection: &ConnectionRecord) -> bool {
    matches!(
        connection.status.as_str(),
        "enabled" | "connected" | "degraded" | "restricted" | "unsupported"
    )
}

#[derive(Serialize)]
struct CollectorHealthResponse {
    schema_version: u16,
    generated_at: DateTime<Utc>,
    fresh_until: Option<DateTime<Utc>>,
    total: usize,
    truncated: bool,
    data: Vec<CollectorTargetHealth>,
}

async fn collector_health(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(parameters): Query<TopQueriesParameters>,
) -> Result<Json<CollectorHealthResponse>, ApiError> {
    let allowed_project_ids = allowed_projects(&user, parameters.project.as_ref())?;
    let allowed_instance_ids = allowed_database_resources(&user);
    let connections = state
        .auth
        .list_connections_for_access(
            allowed_project_ids.clone(),
            allowed_instance_ids.clone(),
            10_000,
        )
        .await?;
    let configured_resources: HashSet<_> = connections
        .iter()
        .map(|connection| connection.id.clone())
        .collect();
    let matches_scope = |scope: &DatabaseScope| {
        parameters
            .project
            .as_ref()
            .is_none_or(|value| value == &scope.project_id)
            && allowed_project_ids
                .as_ref()
                .is_none_or(|values| values.contains(&scope.project_id))
            && allowed_instance_ids
                .as_ref()
                .is_none_or(|values| values.contains(&scope.instance_id))
            && parameters
                .environment
                .as_ref()
                .is_none_or(|value| value == &scope.environment)
            && parameters
                .engine
                .as_ref()
                .is_none_or(|value| value == &scope.engine)
            && parameters
                .instance
                .as_ref()
                .is_none_or(|value| value == &scope.instance_id)
            && parameters
                .database
                .as_ref()
                .is_none_or(|value| value == &scope.database_name)
    };
    let mut data: Vec<_> = state
        .collector_health
        .read()
        .await
        .values()
        .filter(|health| {
            configured_resources.contains(&health.scope.instance_id) && matches_scope(&health.scope)
        })
        .cloned()
        .collect();
    let now = Utc::now();
    for health in &mut data {
        if health.next_attempt_at.is_some_and(|next_attempt_at| {
            now.signed_duration_since(next_attempt_at).num_seconds()
                >= state.freshness_max_age_seconds
        }) {
            health.status = "stale".into();
            health.evidence_availability = EvidenceAvailability::Stale;
            health.evidence_coverage = EvidenceCoverage::Partial;
            health.reason_code = Some("collector_health_stale".into());
        }
    }
    let known_resources: HashSet<_> = data
        .iter()
        .map(|health| health.scope.instance_id.clone())
        .collect();
    for connection in connections {
        if known_resources.contains(&connection.id)
            || !matches!(
                connection.engine,
                DatabaseEngine::PostgreSql | DatabaseEngine::MicrosoftSqlServer
            )
        {
            continue;
        }
        let connector = engine_name(&connection.engine).to_owned();
        let scope = DatabaseScope {
            project_id: connection.project_id,
            environment: connection.environment,
            engine: connection.engine,
            instance_id: connection.id,
            database_name: connection.bootstrap_database,
        };
        if !matches_scope(&scope) {
            continue;
        }
        let disabled = connection.status == "disabled";
        data.push(CollectorTargetHealth {
            schema_version: 1,
            observed_at: None,
            scope,
            connector,
            status: if disabled { "disabled" } else { "unknown" }.into(),
            circuit_state: blackbear_core_domain::CollectorCircuitState::Closed,
            evidence_availability: EvidenceAvailability::Unknown,
            evidence_coverage: EvidenceCoverage::Skipped,
            reason_code: Some(
                if disabled {
                    "collector_disabled"
                } else {
                    "collector_not_observed"
                }
                .into(),
            ),
            consecutive_failures: 0,
            last_duration_ms: None,
            last_observation_count: None,
            last_batch_bytes: None,
            last_collection_complete: None,
            effective_interval_seconds: None,
            next_attempt_at: None,
        });
    }
    data.sort_by_key(|health| std::cmp::Reverse(health.observed_at));
    let total = data.len();
    let limit = parameters.limit.unwrap_or(100).clamp(1, 500);
    let truncated = total > limit;
    data.truncate(limit);
    Ok(Json(CollectorHealthResponse {
        schema_version: 1,
        generated_at: now,
        fresh_until: data
            .iter()
            .filter_map(|health| health.next_attempt_at.or(health.observed_at))
            .filter_map(|at| {
                at.checked_add_signed(chrono::Duration::seconds(state.freshness_max_age_seconds))
            })
            .min(),
        total,
        truncated,
        data,
    }))
}

#[derive(Serialize)]
struct CollectionRunsResponse {
    schema_version: u16,
    generated_at: DateTime<Utc>,
    count: usize,
    truncated: bool,
    data: Vec<CollectionRunEvidence>,
}

async fn collection_runs(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(parameters): Query<TopQueriesParameters>,
) -> Result<Json<CollectionRunsResponse>, ApiError> {
    let allowed_project_ids = allowed_projects(&user, parameters.project.as_ref())?;
    let allowed_resource_ids = allowed_database_resources(&user);
    let requested_limit = parameters.limit.unwrap_or(100).clamp(1, 500);
    let connections = state
        .auth
        .list_connections_for_access(allowed_project_ids.clone(), allowed_resource_ids, 10_000)
        .await?;
    let filtered_resource_ids = Some(
        connections
            .into_iter()
            .filter(|connection| {
                parameters
                    .project
                    .as_ref()
                    .is_none_or(|value| value == &connection.project_id)
                    && parameters
                        .environment
                        .as_ref()
                        .is_none_or(|value| value == &connection.environment)
                    && parameters
                        .engine
                        .as_ref()
                        .is_none_or(|value| value == &connection.engine)
                    && parameters
                        .instance
                        .as_ref()
                        .is_none_or(|value| value == &connection.id)
                    && parameters
                        .database
                        .as_ref()
                        .is_none_or(|value| value == &connection.bootstrap_database)
            })
            .map(|connection| connection.id)
            .collect(),
    );
    let mut data = state
        .auth
        .list_collection_runs(
            allowed_project_ids,
            filtered_resource_ids,
            requested_limit.saturating_add(1),
        )
        .await?;
    data.retain(|run| {
        parameters
            .project
            .as_ref()
            .is_none_or(|value| value == &run.scope.project_id)
            && parameters
                .environment
                .as_ref()
                .is_none_or(|value| value == &run.scope.environment)
            && parameters
                .engine
                .as_ref()
                .is_none_or(|value| value == &run.scope.engine)
            && parameters
                .instance
                .as_ref()
                .is_none_or(|value| value == &run.scope.instance_id)
            && parameters
                .database
                .as_ref()
                .is_none_or(|value| value == &run.scope.database_name)
    });
    let truncated = data.len() > requested_limit;
    data.truncate(requested_limit);
    let count = data.len();
    Ok(Json(CollectionRunsResponse {
        schema_version: 1,
        generated_at: Utc::now(),
        count,
        truncated,
        data,
    }))
}

#[derive(Serialize)]
struct MonitoringOverviewResponse {
    captured_at: DateTime<Utc>,
    fresh_until: Option<DateTime<Utc>>,
    status: &'static str,
    evidence: MonitoringEvidenceMeta,
    summary: Option<MonitoringSummary>,
    series: Vec<MonitoringSeriesPoint>,
    waits: Vec<WaitBreakdown>,
    databases: Vec<DatabaseHealth>,
    sessions: Vec<DatabaseSession>,
}

#[derive(Serialize)]
struct MonitoringEvidenceMeta {
    schema_version: u16,
    as_of: Option<DateTime<Utc>>,
    availability: EvidenceAvailability,
    coverage: EvidenceCoverage,
    reason_code: Option<&'static str>,
    results_may_be_stale: bool,
    expected_scope_count: usize,
    observed_scope_count: usize,
    missing_scope_count: usize,
    stale_scope_count: usize,
    points_truncated: bool,
    evidence_source: &'static str,
}

#[derive(Serialize)]
struct MonitoringSummary {
    database_time_ms: f64,
    cpu_percent: f64,
    active_sessions: u32,
    blocked_sessions: u32,
    operations_per_second: f64,
    database_ingress_bytes_per_second: f64,
    database_egress_bytes_per_second: f64,
    telemetry_raw_bytes_per_second: f64,
    telemetry_egress_bytes_per_second: f64,
    cache_hit_percent: f64,
    replication_lag_seconds: f64,
}

#[derive(Serialize)]
struct MonitoringSeriesPoint {
    captured_at: DateTime<Utc>,
    database_time_ms: f64,
    cpu_percent: f64,
    active_sessions: u32,
    database_ingress_bytes_per_second: f64,
    database_egress_bytes_per_second: f64,
    telemetry_egress_bytes_per_second: f64,
}

#[derive(Serialize)]
struct WaitBreakdown {
    class: &'static str,
    total_time_ms: f64,
}

#[derive(Serialize)]
struct DatabaseHealth {
    scope: DatabaseScope,
    status: &'static str,
    cpu_percent: f64,
    memory_percent: f64,
    active_sessions: u32,
    blocked_sessions: u32,
    operations_per_second: f64,
    database_ingress_bytes_per_second: f64,
    database_egress_bytes_per_second: f64,
    telemetry_raw_bytes_per_second: f64,
    telemetry_egress_bytes_per_second: f64,
    cache_hit_percent: f64,
    replication_lag_seconds: f64,
}

#[derive(Default)]
struct SeriesAccumulator {
    database_time_ms: f64,
    cpu_percent: f64,
    active_sessions: u32,
    database_ingress_bytes_per_second: f64,
    database_egress_bytes_per_second: f64,
    telemetry_egress_bytes_per_second: f64,
    count: usize,
}

async fn monitoring_overview(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(parameters): Query<TopQueriesParameters>,
) -> Result<Json<MonitoringOverviewResponse>, ApiError> {
    let allowed_project_ids = allowed_projects(&user, parameters.project.as_ref())?;
    let filter = QueryFilter {
        project_id: parameters.project,
        allowed_project_ids,
        allowed_instance_ids: allowed_database_resources(&user),
        environment: parameters.environment,
        engine: parameters.engine,
        instance_id: parameters.instance,
        database_name: parameters.database,
    };
    let connections = state
        .auth
        .list_connections_for_access(
            filter.allowed_project_ids.clone(),
            filter.allowed_instance_ids.clone(),
            10_000,
        )
        .await?;
    let expected_scopes = configured_scopes(&connections, &filter);
    let expected_scope_set: HashSet<_> = expected_scopes.iter().cloned().collect();
    if !state.demo_mode {
        return Ok(Json(build_monitoring_overview(
            Vec::new(),
            Vec::new(),
            state.freshness_max_age_seconds,
            expected_scopes.len(),
            false,
            false,
        )));
    }
    let window_seconds = parameters.window_seconds.unwrap_or(3_600).clamp(60, 86_400);
    let point_limit = parameters.points.unwrap_or(5_000).clamp(1, 10_000);
    let mut samples = state
        .repository
        .monitoring_samples(
            &filter,
            Utc::now() - chrono::Duration::seconds(window_seconds as i64),
            point_limit.saturating_add(1),
        )
        .await?;
    samples.retain(|sample| expected_scope_set.contains(&sample.scope));
    let points_truncated = samples.len() > point_limit;
    if points_truncated {
        samples = samples.split_off(samples.len() - point_limit);
    }
    let mut sessions = state
        .repository
        .active_sessions(
            &filter,
            parameters.session_limit.unwrap_or(200).clamp(1, 1_000),
        )
        .await?;
    sessions.retain(|session| expected_scope_set.contains(&session.scope));
    let expected_scope_count = expected_scopes.len();
    Ok(Json(build_monitoring_overview(
        samples,
        sessions,
        state.freshness_max_age_seconds,
        expected_scope_count,
        points_truncated,
        true,
    )))
}

fn build_monitoring_overview(
    samples: Vec<MonitoringSample>,
    sessions: Vec<DatabaseSession>,
    freshness_max_age_seconds: i64,
    expected_scope_count: usize,
    points_truncated: bool,
    demo_mode: bool,
) -> MonitoringOverviewResponse {
    let captured_at = Utc::now();
    let mut series = BTreeMap::<DateTime<Utc>, SeriesAccumulator>::new();
    let mut latest = BTreeMap::<String, MonitoringSample>::new();
    for sample in samples {
        let point = series.entry(sample.captured_at).or_default();
        point.database_time_ms += sample.database_time_ms;
        point.cpu_percent += sample.cpu_percent;
        point.active_sessions += sample.active_sessions;
        point.database_ingress_bytes_per_second += sample.database_ingress_bytes_per_second;
        point.database_egress_bytes_per_second += sample.database_egress_bytes_per_second;
        point.telemetry_egress_bytes_per_second += sample.telemetry_egress_bytes_per_second;
        point.count += 1;
        let key = format!(
            "{}:{}:{}:{}:{}",
            sample.scope.project_id,
            sample.scope.environment,
            engine_name(&sample.scope.engine),
            sample.scope.instance_id,
            sample.scope.database_name
        );
        match latest.entry(key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(sample);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if sample.captured_at > entry.get().captured_at {
                    entry.insert(sample);
                }
            }
        }
    }

    let latest_samples: Vec<_> = latest.into_values().collect();
    let as_of = latest_samples.iter().map(|sample| sample.captured_at).min();
    if latest_samples.is_empty() {
        return MonitoringOverviewResponse {
            captured_at,
            fresh_until: None,
            status: "unknown",
            evidence: MonitoringEvidenceMeta {
                schema_version: 1,
                as_of: None,
                availability: if demo_mode {
                    EvidenceAvailability::Unknown
                } else {
                    EvidenceAvailability::Unsupported
                },
                coverage: EvidenceCoverage::Skipped,
                reason_code: Some(if demo_mode {
                    "monitoring_evidence_unavailable"
                } else {
                    "monitoring_collectors_not_implemented"
                }),
                results_may_be_stale: true,
                expected_scope_count,
                observed_scope_count: 0,
                missing_scope_count: expected_scope_count,
                stale_scope_count: 0,
                points_truncated,
                evidence_source: if demo_mode {
                    "synthetic_demo"
                } else {
                    "database_connector"
                },
            },
            summary: None,
            series: Vec::new(),
            waits: Vec::new(),
            databases: Vec::new(),
            sessions,
        };
    }
    let count = latest_samples.len().max(1) as f64;
    let database_time_ms = latest_samples
        .iter()
        .map(|sample| sample.database_time_ms)
        .sum();
    let cpu_percent = latest_samples
        .iter()
        .map(|sample| sample.cpu_percent)
        .sum::<f64>()
        / count;
    let active_sessions = latest_samples
        .iter()
        .map(|sample| sample.active_sessions)
        .sum();
    let blocked_sessions = latest_samples
        .iter()
        .map(|sample| sample.blocked_sessions)
        .sum();
    let operations_per_second = latest_samples
        .iter()
        .map(|sample| sample.operations_per_second)
        .sum();
    let database_ingress_bytes_per_second = latest_samples
        .iter()
        .map(|sample| sample.database_ingress_bytes_per_second)
        .sum();
    let database_egress_bytes_per_second = latest_samples
        .iter()
        .map(|sample| sample.database_egress_bytes_per_second)
        .sum();
    let telemetry_raw_bytes_per_second = latest_samples
        .iter()
        .map(|sample| sample.telemetry_raw_bytes_per_second)
        .sum();
    let telemetry_egress_bytes_per_second = latest_samples
        .iter()
        .map(|sample| sample.telemetry_egress_bytes_per_second)
        .sum();
    let cache_hit_percent = latest_samples
        .iter()
        .map(|sample| sample.cache_hit_percent)
        .sum::<f64>()
        / count;
    let replication_lag_seconds = latest_samples
        .iter()
        .map(|sample| sample.replication_lag_seconds)
        .fold(0.0, f64::max);
    let stale_scope_count = latest_samples
        .iter()
        .filter(|sample| {
            let age = captured_at
                .signed_duration_since(sample.captured_at)
                .num_seconds();
            age < -30 || age >= freshness_max_age_seconds
        })
        .count();
    let observed_scope_count = latest_samples.len();
    let expected_scope_count = expected_scope_count.max(observed_scope_count);
    let missing_scope_count = expected_scope_count.saturating_sub(observed_scope_count);
    let coverage_is_partial = missing_scope_count > 0 || points_truncated;
    let results_may_be_stale = stale_scope_count > 0 || missing_scope_count > 0;
    let status = if coverage_is_partial {
        "unknown"
    } else if results_may_be_stale {
        "stale"
    } else {
        health_status(cpu_percent, blocked_sessions, replication_lag_seconds)
    };

    let waits = vec![
        WaitBreakdown {
            class: "I/O",
            total_time_ms: latest_samples.iter().map(|sample| sample.io_wait_ms).sum(),
        },
        WaitBreakdown {
            class: "Lock",
            total_time_ms: latest_samples
                .iter()
                .map(|sample| sample.lock_wait_ms)
                .sum(),
        },
        WaitBreakdown {
            class: "CPU",
            total_time_ms: latest_samples.iter().map(|sample| sample.cpu_wait_ms).sum(),
        },
        WaitBreakdown {
            class: "Network",
            total_time_ms: latest_samples
                .iter()
                .map(|sample| sample.network_wait_ms)
                .sum(),
        },
    ];
    let databases = latest_samples
        .into_iter()
        .map(|sample| DatabaseHealth {
            status: {
                let age = captured_at
                    .signed_duration_since(sample.captured_at)
                    .num_seconds();
                if age < -30 {
                    "unknown"
                } else if age >= freshness_max_age_seconds {
                    "stale"
                } else {
                    health_status(
                        sample.cpu_percent,
                        sample.blocked_sessions,
                        sample.replication_lag_seconds,
                    )
                }
            },
            scope: sample.scope,
            cpu_percent: sample.cpu_percent,
            memory_percent: sample.memory_percent,
            active_sessions: sample.active_sessions,
            blocked_sessions: sample.blocked_sessions,
            operations_per_second: sample.operations_per_second,
            database_ingress_bytes_per_second: sample.database_ingress_bytes_per_second,
            database_egress_bytes_per_second: sample.database_egress_bytes_per_second,
            telemetry_raw_bytes_per_second: sample.telemetry_raw_bytes_per_second,
            telemetry_egress_bytes_per_second: sample.telemetry_egress_bytes_per_second,
            cache_hit_percent: sample.cache_hit_percent,
            replication_lag_seconds: sample.replication_lag_seconds,
        })
        .collect();

    MonitoringOverviewResponse {
        captured_at,
        fresh_until: as_of.and_then(|time| {
            time.checked_add_signed(chrono::Duration::seconds(
                freshness_max_age_seconds.min(86400),
            ))
        }),
        status,
        evidence: MonitoringEvidenceMeta {
            schema_version: 1,
            as_of,
            availability: if missing_scope_count > 0 {
                EvidenceAvailability::Unknown
            } else if stale_scope_count > 0 {
                EvidenceAvailability::Stale
            } else {
                EvidenceAvailability::Available
            },
            coverage: if coverage_is_partial {
                EvidenceCoverage::Partial
            } else {
                EvidenceCoverage::Complete
            },
            reason_code: if missing_scope_count > 0 {
                Some("monitoring_scope_missing")
            } else if points_truncated {
                Some("monitoring_point_limit")
            } else if stale_scope_count > 0 {
                Some("monitoring_evidence_stale")
            } else {
                None
            },
            results_may_be_stale,
            expected_scope_count,
            observed_scope_count,
            missing_scope_count,
            stale_scope_count,
            points_truncated,
            evidence_source: "synthetic_demo",
        },
        summary: Some(MonitoringSummary {
            database_time_ms,
            cpu_percent,
            active_sessions,
            blocked_sessions,
            operations_per_second,
            database_ingress_bytes_per_second,
            database_egress_bytes_per_second,
            telemetry_raw_bytes_per_second,
            telemetry_egress_bytes_per_second,
            cache_hit_percent,
            replication_lag_seconds,
        }),
        series: series
            .into_iter()
            .map(|(captured_at, point)| MonitoringSeriesPoint {
                captured_at,
                database_time_ms: point.database_time_ms,
                cpu_percent: point.cpu_percent / point.count as f64,
                active_sessions: point.active_sessions,
                database_ingress_bytes_per_second: point.database_ingress_bytes_per_second,
                database_egress_bytes_per_second: point.database_egress_bytes_per_second,
                telemetry_egress_bytes_per_second: point.telemetry_egress_bytes_per_second,
            })
            .collect(),
        waits,
        databases,
        sessions,
    }
}

fn health_status(
    cpu_percent: f64,
    blocked_sessions: u32,
    replication_lag_seconds: f64,
) -> &'static str {
    if cpu_percent >= 90.0 || blocked_sessions >= 5 {
        "critical"
    } else if cpu_percent >= 75.0 || blocked_sessions > 0 || replication_lag_seconds >= 3.0 {
        "warning"
    } else {
        "healthy"
    }
}

fn engine_name(engine: &DatabaseEngine) -> &'static str {
    match engine {
        DatabaseEngine::PostgreSql => "postgresql",
        DatabaseEngine::MicrosoftSqlServer => "mssql",
        DatabaseEngine::ClickHouse => "clickhouse",
    }
}

#[derive(Deserialize)]
struct TopQueriesParameters {
    limit: Option<usize>,
    window_seconds: Option<u64>,
    points: Option<usize>,
    session_limit: Option<usize>,
    project: Option<String>,
    environment: Option<String>,
    engine: Option<DatabaseEngine>,
    instance: Option<String>,
    database: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RankedQueryParameters {
    limit: Option<usize>,
    project: Option<String>,
    environment: Option<String>,
    engine: Option<DatabaseEngine>,
    instance: Option<String>,
    database: Option<String>,
}

#[derive(Serialize)]
struct TopQueryItem {
    #[serde(flatten)]
    observation: QueryObservation,
    mean_duration_ms: Option<f64>,
}

#[derive(Serialize)]
struct TopQueriesMeta {
    generated_at: DateTime<Utc>,
    fresh_until: Option<DateTime<Utc>>,
    data_origin: &'static str,
    as_of: Option<DateTime<Utc>>,
    collection_as_of: Option<DateTime<Utc>>,
    data_as_of: Option<DateTime<Utc>>,
    result_state: &'static str,
    reason_code: Option<&'static str>,
    overall_availability: blackbear_core_domain::EvidenceAvailability,
    overall_coverage: blackbear_core_domain::EvidenceCoverage,
    results_incomplete: bool,
    results_may_be_stale: bool,
    scope_count: usize,
    expected_scope_count: usize,
    missing_scope_count: usize,
    degraded_scope_count: usize,
    expired_scope_count: usize,
    scope_states: Vec<TopQueryScopeState>,
    count: usize,
    scope: QueryScopeResponse,
}

#[derive(Serialize)]
struct TopQueryScopeState {
    scope: DatabaseScope,
    as_of: Option<DateTime<Utc>>,
    collection_as_of: Option<DateTime<Utc>>,
    data_as_of: Option<DateTime<Utc>>,
    collection_id: Option<String>,
    availability: blackbear_core_domain::EvidenceAvailability,
    coverage: blackbear_core_domain::EvidenceCoverage,
    reason_code: Option<String>,
    result_state: &'static str,
    suppressed_delta_count: usize,
    suppression_reasons: Vec<String>,
    suppression_details: Vec<TopQuerySuppressionDetail>,
    suppression_details_truncated: bool,
    window_start: Option<DateTime<Utc>>,
    window_end: Option<DateTime<Utc>>,
    #[serde(skip)]
    temporality: blackbear_core_domain::MetricTemporality,
}

#[derive(Serialize)]
struct TopQuerySuppressionDetail {
    reason: &'static str,
    fingerprint: Option<String>,
    decreased_metrics: Vec<String>,
    previous_observed_at: Option<DateTime<Utc>>,
    current_observed_at: Option<DateTime<Utc>>,
    window_start: Option<DateTime<Utc>>,
}

fn query_scope_states(evidence: &[QueryCollectionEvidence]) -> Vec<TopQueryScopeState> {
    let mut by_scope: HashMap<DatabaseScope, Vec<&QueryCollectionEvidence>> = HashMap::new();
    for run in evidence {
        by_scope.entry(run.scope.clone()).or_default().push(run);
    }
    let mut states = Vec::with_capacity(by_scope.len());
    for (scope, mut runs) in by_scope {
        runs.sort_by(|left, right| {
            query_evidence_preference(right).cmp(&query_evidence_preference(left))
        });
        let latest = runs[0];
        let result_state = if latest.availability
            != blackbear_core_domain::EvidenceAvailability::Available
            || latest.coverage != blackbear_core_domain::EvidenceCoverage::Complete
        {
            "evidence_incomplete"
        } else if latest.temporality == blackbear_core_domain::MetricTemporality::Delta {
            "available"
        } else {
            match runs.get(1).copied() {
                None => "baseline_pending",
                Some(previous)
                    if previous.availability
                        != blackbear_core_domain::EvidenceAvailability::Available
                        || previous.coverage
                            != blackbear_core_domain::EvidenceCoverage::Complete =>
                {
                    "gap_rebaseline"
                }
                Some(previous) if previous.source_epoch != latest.source_epoch => "reset_detected",
                Some(_) => "available",
            }
        };
        states.push(TopQueryScopeState {
            scope,
            as_of: Some(latest.collected_at),
            collection_as_of: Some(latest.collected_at),
            data_as_of: None,
            collection_id: Some(latest.collection_id.clone()),
            availability: latest.availability,
            coverage: latest.coverage.clone(),
            reason_code: latest.reason_code.clone(),
            result_state,
            suppressed_delta_count: 0,
            suppression_reasons: Vec::new(),
            suppression_details: Vec::new(),
            suppression_details_truncated: false,
            window_start: None,
            window_end: None,
            temporality: latest.temporality.clone(),
        });
    }
    states.sort_by(|left, right| {
        (
            &left.scope.project_id,
            &left.scope.instance_id,
            &left.scope.database_name,
        )
            .cmp(&(
                &right.scope.project_id,
                &right.scope.instance_id,
                &right.scope.database_name,
            ))
    });
    states
}

fn query_evidence_preference(
    evidence: &QueryCollectionEvidence,
) -> (DateTime<Utc>, bool, bool, &str) {
    (
        evidence.collected_at,
        evidence.availability == blackbear_core_domain::EvidenceAvailability::Available,
        evidence.coverage == blackbear_core_domain::EvidenceCoverage::Complete,
        evidence.collection_id.as_str(),
    )
}

fn overall_query_availability(
    states: &[TopQueryScopeState],
) -> blackbear_core_domain::EvidenceAvailability {
    let Some(first) = states.first() else {
        return blackbear_core_domain::EvidenceAvailability::Unknown;
    };
    if states
        .iter()
        .all(|state| state.availability == first.availability)
    {
        first.availability
    } else {
        blackbear_core_domain::EvidenceAvailability::Unknown
    }
}

fn overall_query_result_state(states: &[TopQueryScopeState], data_is_empty: bool) -> &'static str {
    if !data_is_empty
        && states.iter().any(|state| {
            state.availability == blackbear_core_domain::EvidenceAvailability::Available
                && matches!(state.result_state, "available" | "partial_available")
        })
        && states.iter().any(|state| {
            state.availability != blackbear_core_domain::EvidenceAvailability::Available
                || state.coverage != blackbear_core_domain::EvidenceCoverage::Complete
                || state.result_state != "available"
        })
    {
        return "partial_available";
    }
    for candidate in [
        "evidence_incomplete",
        "gap_rebaseline",
        "reset_detected",
        "baseline_pending",
    ] {
        if states.iter().any(|state| state.result_state == candidate) {
            return candidate;
        }
    }
    if states.is_empty() {
        "evidence_unavailable"
    } else if data_is_empty {
        "no_interval_activity"
    } else {
        "available"
    }
}

fn query_scope_fresh_until(scope: &TopQueryScopeState, max_age: i64) -> Option<DateTime<Utc>> {
    if scope.availability != EvidenceAvailability::Available {
        return None;
    }
    let collection_end = scope
        .collection_as_of?
        .checked_add_signed(chrono::Duration::seconds(max_age.min(86400)))?;
    let Some(data_at) = scope.data_as_of else {
        return Some(collection_end);
    };
    let allowance = scope
        .window_start
        .map(|start| (data_at - start).num_seconds().clamp(0, 86400))
        .unwrap_or_default();
    let data_end =
        data_at.checked_add_signed(chrono::Duration::seconds(max_age.min(86400) + allowance))?;
    Some(collection_end.min(data_end))
}

fn qualify_query_scope_freshness(
    states: &mut [TopQueryScopeState],
    generated_at: DateTime<Utc>,
    freshness_max_age_seconds: i64,
    require_source_window: bool,
) {
    for scope_state in states {
        let Some(collection_as_of) = scope_state.collection_as_of else {
            continue;
        };
        let collection_age_seconds = generated_at
            .signed_duration_since(collection_as_of)
            .num_seconds();
        if collection_age_seconds < -30 {
            scope_state.availability = blackbear_core_domain::EvidenceAvailability::Unknown;
            scope_state.coverage = blackbear_core_domain::EvidenceCoverage::Partial;
            scope_state.reason_code = Some("query_evidence_clock_skew".into());
            scope_state.result_state = "evidence_incomplete";
        } else if collection_age_seconds >= freshness_max_age_seconds {
            scope_state.availability = blackbear_core_domain::EvidenceAvailability::Stale;
            scope_state.coverage = blackbear_core_domain::EvidenceCoverage::Partial;
            scope_state.reason_code = Some("query_evidence_stale".into());
            scope_state.result_state = "evidence_incomplete";
        }
        let Some(data_as_of) = scope_state.data_as_of else {
            if require_source_window
                && scope_state.temporality == blackbear_core_domain::MetricTemporality::Delta
                && scope_state.availability
                    == blackbear_core_domain::EvidenceAvailability::Available
            {
                scope_state.availability = blackbear_core_domain::EvidenceAvailability::Unknown;
                scope_state.coverage = blackbear_core_domain::EvidenceCoverage::Partial;
                scope_state.reason_code = Some("query_source_window_unavailable".into());
                scope_state.result_state = "evidence_incomplete";
            }
            scope_state.as_of = Some(collection_as_of);
            continue;
        };
        scope_state.as_of = Some(data_as_of);
        let data_age_seconds = generated_at.signed_duration_since(data_as_of).num_seconds();
        const MAX_SOURCE_WINDOW_FRESHNESS_ALLOWANCE_SECONDS: i64 = 24 * 60 * 60;
        let source_window_seconds = scope_state
            .window_start
            .map(|start| data_as_of.signed_duration_since(start).num_seconds().max(0))
            .unwrap_or_default()
            .min(MAX_SOURCE_WINDOW_FRESHNESS_ALLOWANCE_SECONDS);
        // Closed-interval sources such as SQL Server Query Store can legitimately
        // trail collection by one source interval. The allowance is still bounded
        // by that exact interval plus the normal collection freshness budget.
        let data_freshness_max_age_seconds = freshness_max_age_seconds
            .saturating_add(source_window_seconds)
            .max(freshness_max_age_seconds);
        if data_age_seconds < -30 {
            scope_state.availability = blackbear_core_domain::EvidenceAvailability::Unknown;
            scope_state.coverage = blackbear_core_domain::EvidenceCoverage::Partial;
            scope_state.reason_code = Some("query_source_data_clock_skew".into());
            scope_state.result_state = "evidence_incomplete";
        } else if data_age_seconds >= data_freshness_max_age_seconds {
            scope_state.availability = blackbear_core_domain::EvidenceAvailability::Stale;
            scope_state.coverage = blackbear_core_domain::EvidenceCoverage::Partial;
            scope_state.reason_code = Some("query_source_data_stale".into());
            scope_state.result_state = "evidence_incomplete";
        }
    }
}

const MAX_SUPPRESSION_DETAILS_PER_SCOPE: usize = 100;

fn record_suppression_detail(
    scope_state: &mut TopQueryScopeState,
    suppression: &QueryDeltaSuppression,
) {
    if let Some(window_end) = suppression.current_observed_at {
        if scope_state
            .window_end
            .is_none_or(|current| window_end > current)
        {
            scope_state.window_start = suppression
                .window_start
                .or(suppression.previous_observed_at);
            scope_state.window_end = Some(window_end);
            scope_state.data_as_of = Some(window_end);
            scope_state.as_of = Some(window_end);
        }
    }
    if scope_state.suppression_details.len() < MAX_SUPPRESSION_DETAILS_PER_SCOPE {
        scope_state
            .suppression_details
            .push(TopQuerySuppressionDetail {
                reason: suppression.reason.code(),
                fingerprint: suppression.fingerprint.clone(),
                decreased_metrics: suppression.decreased_metrics.clone(),
                previous_observed_at: suppression.previous_observed_at,
                current_observed_at: suppression.current_observed_at,
                window_start: suppression.window_start,
            });
    } else {
        scope_state.suppression_details_truncated = true;
    }
}

#[derive(Serialize)]
struct QueryScopeResponse {
    project: Option<String>,
    environment: Option<String>,
    engine: Option<DatabaseEngine>,
    instance: Option<String>,
    database: Option<String>,
}

#[derive(Serialize)]
struct TopQueriesResponse {
    data: Vec<TopQueryItem>,
    meta: TopQueriesMeta,
}

async fn top_queries(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(parameters): Query<RankedQueryParameters>,
) -> Result<Json<TopQueriesResponse>, ApiError> {
    let limit = parameters.limit.unwrap_or(20).clamp(1, 100);
    let allowed_project_ids = allowed_projects(&user, parameters.project.as_ref())?;
    let filter = QueryFilter {
        project_id: parameters.project.clone(),
        allowed_project_ids,
        allowed_instance_ids: allowed_database_resources(&user),
        environment: parameters.environment.clone(),
        engine: parameters.engine.clone(),
        instance_id: parameters.instance.clone(),
        database_name: parameters.database.clone(),
    };
    let evidence = state
        .repository
        .query_collection_evidence(&filter, 1_000)
        .await?;
    let connections = state
        .auth
        .list_connections_for_access(
            filter.allowed_project_ids.clone(),
            filter.allowed_instance_ids.clone(),
            10_000,
        )
        .await?;
    let expected_scopes = configured_scopes(&connections, &filter);
    let expected_scope_set: HashSet<_> = expected_scopes.iter().cloned().collect();
    // A global top-N projection is not meaningful when more than one database
    // scope is expected. It can also truncate every row from a quieter sibling
    // and falsely make that scope look unknown. Preserve collection evidence
    // only until the caller chooses one exact scope.
    let scope_selection_required = expected_scopes.len() > 1;
    let projection = if scope_selection_required {
        TopQueryProjection::default()
    } else {
        state
            .repository
            .top_query_projection(&filter, limit)
            .await?
    };
    let mut projected_windows: HashMap<DatabaseScope, (Option<DateTime<Utc>>, DateTime<Utc>)> =
        HashMap::new();
    for observation in &projection.observations {
        let candidate = (observation.window_start, observation.observed_at);
        let entry = projected_windows
            .entry(observation.scope.clone())
            .or_insert(candidate);
        if candidate.1 > entry.1 {
            *entry = candidate;
        }
    }
    let mut data: Vec<_> = projection
        .observations
        .into_iter()
        .map(|observation| TopQueryItem {
            mean_duration_ms: observation.mean_duration_ms(),
            observation,
        })
        .collect();
    data.retain(|item| expected_scope_set.contains(&item.observation.scope));
    let mut scope_states = query_scope_states(&evidence);
    scope_states.retain(|state| expected_scope_set.contains(&state.scope));
    let observed_scopes: HashSet<_> = scope_states
        .iter()
        .map(|state| state.scope.clone())
        .collect();
    for scope in expected_scopes
        .iter()
        .filter(|scope| !observed_scopes.contains(*scope))
    {
        scope_states.push(TopQueryScopeState {
            scope: scope.clone(),
            as_of: None,
            collection_as_of: None,
            data_as_of: None,
            collection_id: None,
            availability: blackbear_core_domain::EvidenceAvailability::Unknown,
            coverage: blackbear_core_domain::EvidenceCoverage::Skipped,
            reason_code: Some("collection_not_observed".into()),
            result_state: "evidence_incomplete",
            suppressed_delta_count: 0,
            suppression_reasons: Vec::new(),
            suppression_details: Vec::new(),
            suppression_details_truncated: false,
            window_start: None,
            window_end: None,
            temporality: blackbear_core_domain::MetricTemporality::Cumulative,
        });
    }
    for scope_state in &mut scope_states {
        if let Some((window_start, window_end)) = projected_windows.get(&scope_state.scope) {
            scope_state.window_start = *window_start;
            scope_state.window_end = Some(*window_end);
            scope_state.data_as_of = Some(*window_end);
            scope_state.as_of = Some(*window_end);
            if scope_state.availability == EvidenceAvailability::Available
                && scope_state.coverage == EvidenceCoverage::Partial
                && scope_state.temporality == blackbear_core_domain::MetricTemporality::Delta
                && window_start.is_some_and(|start| start < *window_end)
            {
                scope_state.result_state = "partial_available";
            }
        }
    }
    let mut latest_by_scope: HashMap<DatabaseScope, QueryCollectionEvidence> = HashMap::new();
    for run in evidence
        .into_iter()
        .filter(|run| expected_scope_set.contains(&run.scope))
    {
        let entry = latest_by_scope
            .entry(run.scope.clone())
            .or_insert_with(|| run.clone());
        if query_evidence_preference(&run) > query_evidence_preference(entry) {
            *entry = run;
        }
    }
    let mut suppressions = projection.suppressions;
    suppressions.sort_by(|left, right| {
        (
            &left.scope.project_id,
            &left.scope.instance_id,
            left.current_observed_at,
            &left.fingerprint,
            left.reason.code(),
        )
            .cmp(&(
                &right.scope.project_id,
                &right.scope.instance_id,
                right.current_observed_at,
                &right.fingerprint,
                right.reason.code(),
            ))
    });
    for suppression in suppressions
        .into_iter()
        .filter(|suppression| expected_scope_set.contains(&suppression.scope))
    {
        if let Some(scope_state) = scope_states
            .iter_mut()
            .find(|state| state.scope == suppression.scope)
        {
            let has_rankable_rows = projected_windows.contains_key(&suppression.scope);
            scope_state.suppressed_delta_count =
                scope_state.suppressed_delta_count.saturating_add(1);
            if !scope_state
                .suppression_reasons
                .iter()
                .any(|reason| reason == suppression.reason.code())
            {
                scope_state
                    .suppression_reasons
                    .push(suppression.reason.code().into());
            }
            record_suppression_detail(scope_state, &suppression);
            match suppression.reason {
                QueryDeltaSuppressionReason::BaselinePending => {
                    scope_state.result_state = if has_rankable_rows {
                        "partial_available"
                    } else {
                        "baseline_pending"
                    };
                }
                QueryDeltaSuppressionReason::EpochChanged => {
                    scope_state.result_state = "reset_detected";
                }
                QueryDeltaSuppressionReason::CollectionGap => {
                    scope_state.result_state = "gap_rebaseline";
                }
                _ if matches!(
                    scope_state.availability,
                    EvidenceAvailability::Stale
                        | EvidenceAvailability::Restricted
                        | EvidenceAvailability::Unavailable
                        | EvidenceAvailability::Unsupported
                ) => {}
                _ => {
                    scope_state.reason_code = Some("query_delta_suppressed".into());
                    scope_state.result_state = if has_rankable_rows {
                        "partial_available"
                    } else {
                        "evidence_incomplete"
                    };
                }
            }
            scope_state.coverage = blackbear_core_domain::EvidenceCoverage::Partial;
        }
    }
    let generated_at = Utc::now();
    qualify_query_scope_freshness(
        &mut scope_states,
        generated_at,
        state.freshness_max_age_seconds,
        !scope_selection_required,
    );
    let usable_scopes: HashSet<_> = scope_states
        .iter()
        .filter(|scope_state| {
            scope_state.availability == blackbear_core_domain::EvidenceAvailability::Available
                && matches!(scope_state.result_state, "available" | "partial_available")
        })
        .map(|scope_state| scope_state.scope.clone())
        .collect();
    data.retain(|item| usable_scopes.contains(&item.observation.scope));
    let degraded_scope_count = scope_states
        .iter()
        .filter(|state| {
            state.availability != blackbear_core_domain::EvidenceAvailability::Available
                || state.coverage != blackbear_core_domain::EvidenceCoverage::Complete
        })
        .count();
    let expired_scope_count = scope_states
        .iter()
        .filter(|state| state.availability == blackbear_core_domain::EvidenceAvailability::Stale)
        .count();
    let scope_count = latest_by_scope.len();
    let expected_scope_count = expected_scopes.len();
    let observed_expected_scope_count = observed_scopes.intersection(&expected_scope_set).count();
    let missing_scope_count = expected_scope_count.saturating_sub(observed_expected_scope_count);
    // Interval totals are only comparable inside one database scope. Never
    // emit a fleet-wide ranking that silently mixes different source windows,
    // engines, or unavailable siblings.
    let scope_selection_required = expected_scope_count > 1;
    if scope_selection_required {
        data.clear();
    }
    let result_state = if scope_selection_required {
        "scope_selection_required"
    } else {
        overall_query_result_state(&scope_states, data.is_empty())
    };
    let overall_availability = if scope_selection_required {
        blackbear_core_domain::EvidenceAvailability::Unknown
    } else {
        overall_query_availability(&scope_states)
    };
    let overall_coverage = if scope_selection_required {
        blackbear_core_domain::EvidenceCoverage::Partial
    } else if scope_states.is_empty() {
        blackbear_core_domain::EvidenceCoverage::Skipped
    } else if scope_states.iter().all(|state| {
        state.coverage == blackbear_core_domain::EvidenceCoverage::Complete
            && state.result_state == "available"
    }) {
        blackbear_core_domain::EvidenceCoverage::Complete
    } else {
        blackbear_core_domain::EvidenceCoverage::Partial
    };
    let results_incomplete = scope_count == 0
        || degraded_scope_count > 0
        || !matches!(result_state, "available" | "no_interval_activity");
    let results_may_be_stale = expired_scope_count > 0;

    Ok(Json(TopQueriesResponse {
        meta: TopQueriesMeta {
            generated_at,
            fresh_until: scope_states
                .iter()
                .filter_map(|scope| query_scope_fresh_until(scope, state.freshness_max_age_seconds))
                .min(),
            data_origin: if state.demo_mode {
                "synthetic_demo"
            } else {
                "database_connector"
            },
            as_of: scope_states
                .iter()
                .filter_map(|state| state.data_as_of)
                .min(),
            collection_as_of: latest_by_scope.values().map(|run| run.collected_at).min(),
            data_as_of: scope_states
                .iter()
                .filter_map(|state| state.data_as_of)
                .min(),
            result_state,
            reason_code: scope_selection_required.then_some("query_ranking_requires_single_scope"),
            overall_availability,
            overall_coverage,
            results_incomplete,
            results_may_be_stale,
            scope_count,
            expected_scope_count,
            missing_scope_count,
            degraded_scope_count,
            expired_scope_count,
            scope_states,
            count: data.len(),
            scope: QueryScopeResponse {
                project: parameters.project,
                environment: parameters.environment,
                engine: parameters.engine,
                instance: parameters.instance,
                database: parameters.database,
            },
        },
        data,
    }))
}

async fn collection_evidence(
    State(state): State<ApiState>,
    Extension(user): Extension<AuthenticatedUser>,
    Query(parameters): Query<TopQueriesParameters>,
) -> Result<Json<Vec<QueryCollectionEvidence>>, ApiError> {
    let allowed_project_ids = allowed_projects(&user, parameters.project.as_ref())?;
    let filter = QueryFilter {
        project_id: parameters.project,
        allowed_project_ids,
        allowed_instance_ids: allowed_database_resources(&user),
        environment: parameters.environment,
        engine: parameters.engine,
        instance_id: parameters.instance,
        database_name: parameters.database,
    };
    Ok(Json(
        state
            .repository
            .query_collection_evidence(&filter, parameters.limit.unwrap_or(20).clamp(1, 100))
            .await?,
    ))
}

enum ApiError {
    Auth(AuthError),
    Store(StoreError),
    InvalidConnection(String),
    InvalidUser(String),
    ConnectionTestFailed(String),
    ConnectionTestCapacityExhausted,
    ConnectionTesterUnavailable,
    InvalidCustomMonitor(String),
    CustomMonitorTestFailed(String),
    CustomMonitorTestCapacityExhausted,
    CustomMonitorTesterUnavailable,
    CredentialMutationUnavailable,
    Unauthorized,
    Forbidden,
}

impl From<AuthError> for ApiError {
    fn from(error: AuthError) -> Self {
        Self::Auth(error)
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = match &self {
            Self::Auth(AuthError::AuthenticationBusy) => (
                StatusCode::TOO_MANY_REQUESTS,
                "authentication_busy",
                "Too many authentication attempts; retry later",
            ),
            Self::Unauthorized | Self::Auth(AuthError::InvalidCredentials) => (
                StatusCode::UNAUTHORIZED,
                "authentication_required",
                "Sign in to continue",
            ),
            Self::Auth(AuthError::AlreadyInitialized) => (
                StatusCode::CONFLICT,
                "already_initialized",
                "The local administrator has already been created",
            ),
            Self::Forbidden => (
                StatusCode::FORBIDDEN,
                "permission_denied",
                "You do not have permission to perform this action",
            ),
            Self::Auth(AuthError::UserAlreadyExists) => (
                StatusCode::CONFLICT,
                "user_already_exists",
                "A user with this username already exists",
            ),
            Self::Auth(AuthError::UserNotFound) => (
                StatusCode::NOT_FOUND,
                "user_not_found",
                "The requested user was not found",
            ),
            Self::Auth(AuthError::ConnectionNotFound) => (
                StatusCode::NOT_FOUND,
                "connection_not_found",
                "The requested connection was not found",
            ),
            Self::Auth(AuthError::ConnectionNotTested) => (
                StatusCode::CONFLICT,
                "connection_not_tested",
                "Test the connection before enabling collection",
            ),
            Self::Auth(AuthError::ConnectionStateChanged) => (
                StatusCode::CONFLICT,
                "connection_state_changed",
                "The connection state changed; review it before retrying",
            ),
            Self::Auth(AuthError::CustomMonitorNotFound) => (
                StatusCode::NOT_FOUND,
                "custom_monitor_not_found",
                "The requested custom monitor was not found",
            ),
            Self::Auth(AuthError::CustomMonitorNotTested) => (
                StatusCode::CONFLICT,
                "custom_monitor_not_tested",
                "Test the custom monitor before enabling it",
            ),
            Self::Auth(AuthError::CustomMonitorStateChanged) => (
                StatusCode::CONFLICT,
                "custom_monitor_state_changed",
                "The custom monitor state changed; review it before retrying",
            ),
            Self::Auth(AuthError::CustomMonitorLimitReached) => (
                StatusCode::CONFLICT,
                "custom_monitor_limit_reached",
                "M2 allows at most eight custom monitors per database connection",
            ),
            Self::Auth(AuthError::InvalidUsername)
            | Self::Auth(AuthError::InvalidPassword)
            | Self::Auth(AuthError::InvalidRole) => {
                (StatusCode::BAD_REQUEST, "invalid_user", self.message())
            }
            Self::Auth(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_unavailable",
                "Authentication is temporarily unavailable",
            ),
            Self::Store(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "telemetry_store_unavailable",
                "Telemetry is temporarily unavailable",
            ),
            Self::InvalidConnection(message) => (
                StatusCode::BAD_REQUEST,
                "invalid_connection",
                message.as_str(),
            ),
            Self::InvalidUser(message) => {
                (StatusCode::BAD_REQUEST, "invalid_user", message.as_str())
            }
            Self::ConnectionTestFailed(message) => (
                StatusCode::BAD_GATEWAY,
                "connection_test_failed",
                message.as_str(),
            ),
            Self::ConnectionTestCapacityExhausted => (
                StatusCode::TOO_MANY_REQUESTS,
                "connection_test_capacity_exhausted",
                "Another connection test is already running; retry after it completes",
            ),
            Self::ConnectionTesterUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "connection_tester_unavailable",
                "Connection testing is temporarily unavailable",
            ),
            Self::InvalidCustomMonitor(message) => (
                StatusCode::BAD_REQUEST,
                "invalid_custom_monitor",
                message.as_str(),
            ),
            Self::CustomMonitorTestFailed(message) => (
                StatusCode::BAD_GATEWAY,
                "custom_monitor_test_failed",
                message.as_str(),
            ),
            Self::CustomMonitorTestCapacityExhausted => (
                StatusCode::TOO_MANY_REQUESTS,
                "custom_monitor_test_capacity_exhausted",
                "Another custom monitor test is already running; retry after it completes",
            ),
            Self::CustomMonitorTesterUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "custom_monitor_tester_unavailable",
                "Custom monitor testing is temporarily unavailable",
            ),
            Self::CredentialMutationUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "credential_mutation_unavailable",
                "Database credential mutation is temporarily unavailable",
            ),
        };

        if let Self::Auth(error) = &self {
            if !matches!(
                error,
                AuthError::AuthenticationBusy
                    | AuthError::InvalidCredentials
                    | AuthError::InvalidUsername
                    | AuthError::InvalidPassword
                    | AuthError::AlreadyInitialized
                    | AuthError::InvalidRole
                    | AuthError::UserAlreadyExists
                    | AuthError::UserNotFound
                    | AuthError::ConnectionNotFound
                    | AuthError::ConnectionNotTested
                    | AuthError::ConnectionStateChanged
                    | AuthError::CustomMonitorNotFound
                    | AuthError::CustomMonitorNotTested
                    | AuthError::CustomMonitorStateChanged
                    | AuthError::CustomMonitorLimitReached
            ) {
                tracing::error!(%error, "authentication request failed");
            }
        }
        if let Self::Store(error) = &self {
            tracing::error!(%error, "telemetry API request failed");
        }

        let mut response = (
            status,
            Json(serde_json::json!({ "error": { "code": code, "message": message } })),
        )
            .into_response();
        if status == StatusCode::TOO_MANY_REQUESTS {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("12"));
        }
        response
    }
}

impl ApiError {
    fn message(&self) -> &'static str {
        match self {
            Self::Auth(AuthError::InvalidUsername) => {
                "Username must be 3-64 characters using letters, numbers, '.', '_' or '-'"
            }
            Self::Auth(AuthError::InvalidPassword) => {
                "Password must be between 12 and 128 characters"
            }
            Self::Auth(AuthError::InvalidRole) => "Role must be admin, dba, or viewer",
            _ => "Request failed",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use blackbear_telemetry_store::InMemoryTelemetryRepository;
    use tower::ServiceExt;

    #[tokio::test]
    async fn public_authentication_limits_body_and_returns_retry_after() {
        let auth = AuthService::open_in_memory().unwrap();
        let app = router(ApiState::new(
            Arc::new(InMemoryTelemetryRepository::default()),
            auth,
            false,
        ));
        let oversized = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("x".repeat(4097)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
        for _ in 0..5 {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/auth/login")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            r#"{"username":"unknown-account","password":"synthetic password"}"#,
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/login")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"username":"unknown-account","password":"synthetic password"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::RETRY_AFTER], "12");
        let live = app
            .oneshot(
                Request::builder()
                    .uri("/health/live")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(live.status(), StatusCode::OK);
    }

    struct SuccessfulConnectionTester;

    struct RestrictedPrivilegeConnectionTester;

    struct SuccessfulCountMonitorTester;

    struct RestrictedCountMonitorTester;

    struct BlockingFailingCountMonitorTester {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    struct BlockingConnectionTester {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl CountMonitorTester for SuccessfulCountMonitorTester {
        async fn test(
            &self,
            _connection: ConnectionRecord,
            monitor: CustomMonitorRecord,
            _credential: CustomMonitorCredentialRecord,
            _test_generation: i64,
        ) -> Result<CountMonitorTestReport, CountMonitorTestError> {
            let source_as_of = Utc::now() - chrono::Duration::seconds(2);
            let interval = monitor.interval_seconds as i64;
            let window_end = DateTime::from_timestamp(
                source_as_of.timestamp().div_euclid(interval) * interval,
                0,
            )
            .expect("aligned fixture timestamp should be valid");
            let (measurement, window_start, window_end) = match monitor.definition {
                CustomMonitorDefinition::WindowedCount => (
                    CustomMonitorMeasurement::WindowedCount { count: 0 },
                    Some(window_end - chrono::Duration::seconds(interval)),
                    Some(window_end),
                ),
                CustomMonitorDefinition::WindowedSum { unit, .. } => (
                    CustomMonitorMeasurement::WindowedSum {
                        sum: Some("25".into()),
                        population_count: 2,
                        unit,
                    },
                    Some(window_end - chrono::Duration::seconds(interval)),
                    Some(window_end),
                ),
                CustomMonitorDefinition::LatestRecordAge => (
                    CustomMonitorMeasurement::LatestRecordAge {
                        latest_record_at: Some(source_as_of - chrono::Duration::seconds(45)),
                        age_seconds_at_source: Some(45),
                    },
                    None,
                    None,
                ),
                CustomMonitorDefinition::WindowedMissingRecords {
                    expected_minimum_count,
                } => (
                    CustomMonitorMeasurement::WindowedMissingRecords {
                        observed_count: expected_minimum_count.saturating_sub(1),
                        expected_minimum_count,
                        missing_count: 1,
                    },
                    Some(window_end - chrono::Duration::seconds(interval)),
                    Some(window_end),
                ),
                CustomMonitorDefinition::WindowedStatusDistribution { categories, .. } => (
                    CustomMonitorMeasurement::WindowedStatusDistribution {
                        total_count: categories.len() as u64,
                        buckets: categories
                            .into_iter()
                            .map(|category| blackbear_core_domain::StatusBucketMeasurement {
                                id: category.id,
                                count: 1,
                            })
                            .collect(),
                        other_count: 0,
                    },
                    Some(window_end - chrono::Duration::seconds(interval)),
                    Some(window_end),
                ),
            };
            Ok(CountMonitorTestReport {
                source_as_of,
                window_start,
                window_end,
                measurement,
                source_epoch: "1:2:3:1184:4".into(),
                database_operation_duration_ms: 4,
            })
        }
    }

    #[async_trait]
    impl CountMonitorTester for RestrictedCountMonitorTester {
        async fn test(
            &self,
            _connection: ConnectionRecord,
            _monitor: CustomMonitorRecord,
            _credential: CustomMonitorCredentialRecord,
            _test_generation: i64,
        ) -> Result<CountMonitorTestReport, CountMonitorTestError> {
            Err(CountMonitorTestError {
                reason_code: "column_select_missing".into(),
                restricted: true,
                cancellation_state: CancellationState::NotRequired,
            })
        }
    }

    #[async_trait]
    impl CountMonitorTester for BlockingFailingCountMonitorTester {
        async fn test(
            &self,
            _connection: ConnectionRecord,
            _monitor: CustomMonitorRecord,
            _credential: CustomMonitorCredentialRecord,
            _test_generation: i64,
        ) -> Result<CountMonitorTestReport, CountMonitorTestError> {
            self.entered.notify_one();
            self.release.notified().await;
            Err(CountMonitorTestError {
                reason_code: "object_privilege_missing".into(),
                restricted: true,
                cancellation_state: CancellationState::NotRequired,
            })
        }
    }

    #[async_trait]
    impl ConnectionTester for SuccessfulConnectionTester {
        async fn test(
            &self,
            _connection: ConnectionRecord,
            _test_generation: i64,
        ) -> Result<ConnectionTestReport, String> {
            Ok(ConnectionTestReport {
                tested_at: Utc::now(),
                duration_ms: 5,
                engine_version: "16.4".into(),
                engine_variant: Some("PostgreSQL".into()),
                engine_edition: None,
                support_state: "preview".into(),
                capabilities: vec![
                    ConnectionCapabilityReport {
                        capability: "foundation.least_privilege".into(),
                        state: "available".into(),
                        reason_code: None,
                    },
                    ConnectionCapabilityReport {
                        capability: "qan.statement_statistics".into(),
                        state: "available".into(),
                        reason_code: None,
                    },
                ],
            })
        }
    }

    #[async_trait]
    impl ConnectionTester for RestrictedPrivilegeConnectionTester {
        async fn test(
            &self,
            _connection: ConnectionRecord,
            _test_generation: i64,
        ) -> Result<ConnectionTestReport, String> {
            Ok(ConnectionTestReport {
                tested_at: Utc::now(),
                duration_ms: 5,
                engine_version: "16.4".into(),
                engine_variant: Some("PostgreSQL".into()),
                engine_edition: None,
                support_state: "preview".into(),
                capabilities: vec![
                    ConnectionCapabilityReport {
                        capability: "foundation.least_privilege".into(),
                        state: "restricted".into(),
                        reason_code: Some("collector_role_has_excessive_privileges".into()),
                    },
                    ConnectionCapabilityReport {
                        capability: "qan.statement_statistics".into(),
                        state: "available".into(),
                        reason_code: None,
                    },
                ],
            })
        }
    }

    #[async_trait]
    impl ConnectionTester for BlockingConnectionTester {
        async fn test(
            &self,
            _connection: ConnectionRecord,
            _test_generation: i64,
        ) -> Result<ConnectionTestReport, String> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(ConnectionTestReport {
                tested_at: Utc::now(),
                duration_ms: 5,
                engine_version: "16.4".into(),
                engine_variant: Some("PostgreSQL".into()),
                engine_edition: None,
                support_state: "preview".into(),
                capabilities: vec![
                    ConnectionCapabilityReport {
                        capability: "foundation.least_privilege".into(),
                        state: "available".into(),
                        reason_code: None,
                    },
                    ConnectionCapabilityReport {
                        capability: "qan.statement_statistics".into(),
                        state: "available".into(),
                        reason_code: None,
                    },
                ],
            })
        }
    }

    fn test_app() -> Router {
        router(ApiState::new(
            Arc::new(InMemoryTelemetryRepository::default()),
            AuthService::open_in_memory().expect("auth store should open"),
            false,
        ))
    }

    async fn setup_cookie(app: &Router) -> String {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/setup")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"username":"admin","password":"a secure password"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("setup should succeed");
        assert_eq!(response.status(), StatusCode::CREATED);
        response
            .headers()
            .get(header::SET_COOKIE)
            .expect("session cookie should be present")
            .to_str()
            .expect("cookie should be text")
            .split(';')
            .next()
            .expect("cookie pair should be present")
            .to_owned()
    }

    fn collector_fixture(project_id: &str, instance_id: &str) -> CollectorTargetHealth {
        CollectorTargetHealth {
            schema_version: 1,
            observed_at: Some(Utc::now()),
            scope: DatabaseScope {
                project_id: project_id.into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: instance_id.into(),
                database_name: "app".into(),
            },
            connector: "postgresql".into(),
            status: "healthy".into(),
            circuit_state: blackbear_core_domain::CollectorCircuitState::Closed,
            evidence_availability: EvidenceAvailability::Available,
            evidence_coverage: EvidenceCoverage::Complete,
            reason_code: None,
            consecutive_failures: 0,
            last_duration_ms: Some(10),
            last_observation_count: Some(1),
            last_batch_bytes: Some(100),
            last_collection_complete: Some(true),
            effective_interval_seconds: Some(60),
            next_attempt_at: Some(Utc::now() + chrono::Duration::seconds(60)),
        }
    }

    fn monitoring_fixture(
        instance_id: &str,
        captured_at: DateTime<Utc>,
        cpu_percent: f64,
    ) -> MonitoringSample {
        MonitoringSample {
            captured_at,
            scope: DatabaseScope {
                project_id: "project-a".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: instance_id.into(),
                database_name: "app".into(),
            },
            cpu_percent,
            memory_percent: 20.0,
            active_sessions: 1,
            blocked_sessions: 0,
            operations_per_second: 2.0,
            database_ingress_bytes_per_second: 3.0,
            database_egress_bytes_per_second: 4.0,
            telemetry_raw_bytes_per_second: 5.0,
            telemetry_egress_bytes_per_second: 6.0,
            cache_hit_percent: 99.0,
            replication_lag_seconds: 0.0,
            database_time_ms: 7.0,
            cpu_wait_ms: 1.0,
            io_wait_ms: 2.0,
            lock_wait_ms: 0.0,
            network_wait_ms: 1.0,
        }
    }

    fn query_evidence_fixture(
        instance_id: &str,
        collection_id: &str,
        collected_at: DateTime<Utc>,
        epoch: &str,
    ) -> QueryCollectionEvidence {
        QueryCollectionEvidence {
            collection_id: collection_id.into(),
            collected_at,
            scope: DatabaseScope {
                project_id: "project-a".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: instance_id.into(),
                database_name: "app".into(),
            },
            connector: "postgresql".into(),
            engine_version: "18".into(),
            engine_variant: None,
            engine_edition: None,
            support_state: "preview".into(),
            discovery_schema_version: 1,
            capabilities: Vec::new(),
            source_epoch: Some(epoch.into()),
            temporality: blackbear_core_domain::MetricTemporality::Cumulative,
            availability: EvidenceAvailability::Available,
            coverage: EvidenceCoverage::Complete,
            reason_code: None,
            observation_count: 1,
        }
    }

    #[tokio::test]
    async fn liveness_endpoint_is_public() {
        let response = test_app()
            .oneshot(
                Request::builder()
                    .uri("/health/live")
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn top_queries_requires_authentication() {
        let response = test_app()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top")
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn top_queries_handler_exposes_invalid_delta_window_evidence_without_numbers() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "resource-a".into(),
            project_id: "project-a".into(),
            name: "SQL Server".into(),
            instance_id: "resource-a".into(),
            environment: "production".into(),
            engine: DatabaseEngine::MicrosoftSqlServer,
            host: "127.0.0.1".into(),
            port: 1433,
            bootstrap_database: "app".into(),
            username: "monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:MSSQL_PASSWORD".into(),
            status: "enabled".into(),
        })
        .await
        .expect("connection should be created");
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let now = Utc::now();
        let scope = DatabaseScope {
            project_id: "project-a".into(),
            environment: "production".into(),
            engine: DatabaseEngine::MicrosoftSqlServer,
            instance_id: "resource-a".into(),
            database_name: "app".into(),
        };
        repository
            .insert_query_collection(
                QueryCollectionEvidence {
                    collection_id: "collection-a".into(),
                    collected_at: now,
                    scope: scope.clone(),
                    connector: "mssql".into(),
                    engine_version: "16".into(),
                    engine_variant: Some("linux".into()),
                    engine_edition: Some("developer".into()),
                    support_state: "preview".into(),
                    discovery_schema_version: 1,
                    capabilities: Vec::new(),
                    source_epoch: None,
                    temporality: blackbear_core_domain::MetricTemporality::Delta,
                    availability: EvidenceAvailability::Available,
                    coverage: EvidenceCoverage::Complete,
                    reason_code: None,
                    observation_count: 1,
                },
                vec![QueryObservation {
                    observation_id: "invalid-window".into(),
                    collection_id: Some("collection-a".into()),
                    observed_at: now,
                    window_start: None,
                    scope,
                    series: blackbear_core_domain::QuerySeriesIdentity {
                        source: "mssql.query_store".into(),
                        native_query_id: "query-a".into(),
                        native_statement_id: None,
                        native_user_id: None,
                        native_database_id: None,
                    },
                    source_epoch: None,
                    temporality: blackbear_core_domain::MetricTemporality::Delta,
                    fingerprint: "query-a".into(),
                    normalized_sql: String::new(),
                    calls: 10,
                    total_duration_ms: 100.0,
                    rows: 10,
                }],
            )
            .await
            .expect("fixture collection should insert");
        let app = router(ApiState::new(repository, auth, false));
        let cookie = setup_cookie(&app).await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top")
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");
        assert!(
            payload["data"]
                .as_array()
                .expect("data is an array")
                .is_empty()
        );
        let state = &payload["meta"]["scope_states"][0];
        assert_eq!(state["coverage"], "partial");
        assert_eq!(state["reason_code"], "query_delta_suppressed");
        assert_eq!(
            state["suppression_details"][0]["reason"],
            "invalid_window_order"
        );
        assert_eq!(state["window_end"], serde_json::json!(now));
        assert_eq!(state["data_as_of"], serde_json::json!(now));
        assert_eq!(payload["meta"]["overall_coverage"], "partial");
        assert_eq!(payload["meta"]["results_incomplete"], true);
        assert_eq!(payload["meta"]["results_may_be_stale"], false);
    }

    #[tokio::test]
    async fn top_queries_handler_retains_valid_mssql_partial_delta_evidence() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "resource-a".into(),
            project_id: "project-a".into(),
            name: "SQL Server".into(),
            instance_id: "resource-a".into(),
            environment: "production".into(),
            engine: DatabaseEngine::MicrosoftSqlServer,
            host: "127.0.0.1".into(),
            port: 1433,
            bootstrap_database: "app".into(),
            username: "monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:MSSQL_PASSWORD".into(),
            status: "enabled".into(),
        })
        .await
        .expect("connection should be created");
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let now = Utc::now();
        let window_start = now - chrono::Duration::minutes(5);
        let scope = DatabaseScope {
            project_id: "project-a".into(),
            environment: "production".into(),
            engine: DatabaseEngine::MicrosoftSqlServer,
            instance_id: "resource-a".into(),
            database_name: "app".into(),
        };
        repository
            .insert_query_collection(
                QueryCollectionEvidence {
                    collection_id: "collection-partial".into(),
                    collected_at: now,
                    scope: scope.clone(),
                    connector: "mssql".into(),
                    engine_version: "16".into(),
                    engine_variant: Some("linux".into()),
                    engine_edition: Some("developer".into()),
                    support_state: "preview".into(),
                    discovery_schema_version: 1,
                    capabilities: Vec::new(),
                    source_epoch: None,
                    temporality: blackbear_core_domain::MetricTemporality::Delta,
                    availability: EvidenceAvailability::Available,
                    coverage: EvidenceCoverage::Partial,
                    reason_code: Some("query_store_row_or_batch_limit".into()),
                    observation_count: 1,
                },
                vec![QueryObservation {
                    observation_id: "mssql-partial-window".into(),
                    collection_id: Some("collection-partial".into()),
                    observed_at: now,
                    window_start: Some(window_start),
                    scope,
                    series: blackbear_core_domain::QuerySeriesIdentity {
                        source: "mssql.query_store".into(),
                        native_query_id: "query-a".into(),
                        native_statement_id: None,
                        native_user_id: None,
                        native_database_id: None,
                    },
                    source_epoch: None,
                    temporality: blackbear_core_domain::MetricTemporality::Delta,
                    fingerprint: "mssql-query-a".into(),
                    normalized_sql: String::new(),
                    calls: 10,
                    total_duration_ms: 100.0,
                    rows: 20,
                }],
            )
            .await
            .expect("fixture collection should insert");
        let app = router(ApiState::new(repository, auth, false));
        let cookie = setup_cookie(&app).await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top")
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");

        assert_eq!(payload["meta"]["result_state"], "partial_available");
        assert_eq!(payload["meta"]["overall_availability"], "available");
        assert_eq!(payload["meta"]["overall_coverage"], "partial");
        assert_eq!(payload["meta"]["count"], 1);
        assert_eq!(payload["data"][0]["fingerprint"], "mssql-query-a");
        assert_eq!(payload["data"][0]["calls"], 10);
        let state = &payload["meta"]["scope_states"][0];
        assert_eq!(state["result_state"], "partial_available");
        assert_eq!(state["availability"], "available");
        assert_eq!(state["coverage"], "partial");
        assert_eq!(state["reason_code"], "query_store_row_or_batch_limit");
        assert_eq!(state["window_start"], serde_json::json!(window_start));
        assert_eq!(state["window_end"], serde_json::json!(now));
        assert_eq!(payload["meta"]["results_incomplete"], true);
        assert_eq!(payload["meta"]["results_may_be_stale"], false);
    }

    #[tokio::test]
    async fn top_queries_requires_one_expected_scope_before_returning_ranked_totals() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let now = Utc::now();

        for (index, (connection_id, operator_instance_id)) in
            [("resource-a", "erp-primary"), ("resource-b", "erp-replica")]
                .into_iter()
                .enumerate()
        {
            auth.create_connection(NewConnectionRecord {
                id: connection_id.into(),
                project_id: "project-a".into(),
                name: format!("SQL Server {operator_instance_id}"),
                instance_id: operator_instance_id.into(),
                environment: "production".into(),
                engine: DatabaseEngine::MicrosoftSqlServer,
                host: "127.0.0.1".into(),
                port: 1433,
                bootstrap_database: "app".into(),
                username: "monitor".into(),
                tls_mode: "verify-full".into(),
                secret_source: "env:MSSQL_PASSWORD".into(),
                status: "enabled".into(),
            })
            .await
            .expect("connection should be created");
            let scope = DatabaseScope {
                project_id: "project-a".into(),
                environment: "production".into(),
                engine: DatabaseEngine::MicrosoftSqlServer,
                instance_id: connection_id.into(),
                database_name: "app".into(),
            };
            let collection_id = format!("collection-{index}");
            repository
                .insert_query_collection(
                    QueryCollectionEvidence {
                        collection_id: collection_id.clone(),
                        collected_at: now,
                        scope: scope.clone(),
                        connector: "mssql".into(),
                        engine_version: "16".into(),
                        engine_variant: Some("linux".into()),
                        engine_edition: Some("developer".into()),
                        support_state: "preview".into(),
                        discovery_schema_version: 1,
                        capabilities: Vec::new(),
                        source_epoch: None,
                        temporality: blackbear_core_domain::MetricTemporality::Delta,
                        availability: EvidenceAvailability::Available,
                        coverage: EvidenceCoverage::Partial,
                        reason_code: Some("query_store_recent_window_bounded".into()),
                        observation_count: 1,
                    },
                    vec![QueryObservation {
                        observation_id: format!("observation-{index}"),
                        collection_id: Some(collection_id),
                        observed_at: now,
                        window_start: Some(now - chrono::Duration::minutes((index + 1) as i64)),
                        scope,
                        series: blackbear_core_domain::QuerySeriesIdentity {
                            source: "mssql.query_store".into(),
                            native_query_id: format!("query-{index}"),
                            native_statement_id: None,
                            native_user_id: None,
                            native_database_id: None,
                        },
                        source_epoch: None,
                        temporality: blackbear_core_domain::MetricTemporality::Delta,
                        fingerprint: format!("fingerprint-{index}"),
                        normalized_sql: String::new(),
                        calls: 10,
                        total_duration_ms: 100.0 + index as f64,
                        rows: 20,
                    }],
                )
                .await
                .expect("fixture collection should insert");
        }
        let app = router(ApiState::new(repository, auth, false));
        let cookie = setup_cookie(&app).await;

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top?project=project-a")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");
        assert_eq!(payload["meta"]["result_state"], "scope_selection_required");
        assert_eq!(
            payload["meta"]["reason_code"],
            "query_ranking_requires_single_scope"
        );
        assert_eq!(payload["meta"]["expected_scope_count"], 2);
        assert_eq!(payload["meta"]["count"], 0);
        assert_eq!(
            payload["meta"]["scope_states"].as_array().map(Vec::len),
            Some(2)
        );
        assert!(
            payload["meta"]["scope_states"]
                .as_array()
                .expect("scope states")
                .iter()
                .all(|state| state["availability"] == "available")
        );
        assert!(
            payload["meta"]["scope_states"]
                .as_array()
                .expect("scope states")
                .iter()
                .all(|state| state["reason_code"] == "query_store_recent_window_bounded")
        );
        assert!(payload["data"].as_array().is_some_and(Vec::is_empty));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top?project=project-a&instance=resource-a&database=app")
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");
        assert_eq!(payload["meta"]["result_state"], "partial_available");
        assert_eq!(payload["meta"]["expected_scope_count"], 1);
        assert_eq!(payload["meta"]["count"], 1);
        assert_eq!(payload["data"][0]["scope"]["instance_id"], "resource-a");
    }

    #[tokio::test]
    async fn top_queries_handler_does_not_turn_empty_partial_evidence_into_no_activity() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "resource-a".into(),
            project_id: "project-a".into(),
            name: "SQL Server".into(),
            instance_id: "resource-a".into(),
            environment: "production".into(),
            engine: DatabaseEngine::MicrosoftSqlServer,
            host: "127.0.0.1".into(),
            port: 1433,
            bootstrap_database: "app".into(),
            username: "monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:MSSQL_PASSWORD".into(),
            status: "enabled".into(),
        })
        .await
        .expect("connection should be created");
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let now = Utc::now();
        repository
            .insert_query_collection(
                QueryCollectionEvidence {
                    collection_id: "collection-empty-partial".into(),
                    collected_at: now,
                    scope: DatabaseScope {
                        project_id: "project-a".into(),
                        environment: "production".into(),
                        engine: DatabaseEngine::MicrosoftSqlServer,
                        instance_id: "resource-a".into(),
                        database_name: "app".into(),
                    },
                    connector: "mssql".into(),
                    engine_version: "16".into(),
                    engine_variant: Some("linux".into()),
                    engine_edition: Some("developer".into()),
                    support_state: "preview".into(),
                    discovery_schema_version: 1,
                    capabilities: Vec::new(),
                    source_epoch: None,
                    temporality: blackbear_core_domain::MetricTemporality::Delta,
                    availability: EvidenceAvailability::Unknown,
                    coverage: EvidenceCoverage::Skipped,
                    reason_code: Some("query_store_no_closed_intervals".into()),
                    observation_count: 0,
                },
                Vec::new(),
            )
            .await
            .expect("fixture collection should insert");
        let app = router(ApiState::new(repository, auth, false));
        let cookie = setup_cookie(&app).await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top")
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");

        assert_eq!(payload["meta"]["result_state"], "evidence_incomplete");
        assert_eq!(payload["meta"]["overall_availability"], "unknown");
        assert_eq!(payload["meta"]["overall_coverage"], "partial");
        assert_eq!(payload["meta"]["count"], 0);
        assert!(
            payload["data"]
                .as_array()
                .expect("data is an array")
                .is_empty()
        );
        assert_eq!(
            payload["meta"]["scope_states"][0]["result_state"],
            "evidence_incomplete"
        );
        assert_eq!(
            payload["meta"]["scope_states"][0]["reason_code"],
            "query_store_no_closed_intervals"
        );
        assert_eq!(
            payload["meta"]["scope_states"][0]["availability"],
            "unknown"
        );
        assert_eq!(payload["meta"]["scope_states"][0]["coverage"], "skipped");
    }

    #[test]
    fn delta_scope_preserves_typed_restricted_evidence_without_a_window() {
        let now = Utc::now();
        let mut evidence = query_evidence_fixture("resource-a", "restricted", now, "epoch-a");
        evidence.temporality = blackbear_core_domain::MetricTemporality::Delta;
        evidence.availability = EvidenceAvailability::Restricted;
        evidence.coverage = EvidenceCoverage::Skipped;
        evidence.reason_code = Some("query_store_permission_restricted".into());
        let mut states = query_scope_states(&[evidence]);

        qualify_query_scope_freshness(&mut states, now, 180, true);

        assert_eq!(states[0].availability, EvidenceAvailability::Restricted);
        assert_eq!(states[0].coverage, EvidenceCoverage::Skipped);
        assert_eq!(
            states[0].reason_code.as_deref(),
            Some("query_store_permission_restricted")
        );
        assert_eq!(states[0].result_state, "evidence_incomplete");
    }

    #[test]
    fn same_timestamp_query_evidence_has_a_deterministic_terminal_preference() {
        let now = Utc::now();
        let available = query_evidence_fixture("resource-a", "available", now, "epoch-a");
        let mut restricted = query_evidence_fixture("resource-a", "restricted-z", now, "epoch-a");
        restricted.availability = EvidenceAvailability::Restricted;
        restricted.coverage = EvidenceCoverage::Skipped;
        restricted.reason_code = Some("query_permission_restricted".into());

        let states = query_scope_states(&[restricted, available]);

        assert_eq!(states[0].collection_id.as_deref(), Some("available"));
        assert_eq!(states[0].availability, EvidenceAvailability::Available);
        assert_eq!(states[0].coverage, EvidenceCoverage::Complete);
    }

    #[tokio::test]
    async fn collector_health_enforces_project_and_database_scope_before_returning_rows() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.setup_admin("admin".into(), "a secure password".into())
            .await
            .expect("admin setup should succeed");
        auth.create_user(
            "project_a_dba".into(),
            "another secure password".into(),
            "dba".into(),
            vec!["project-a".into()],
            vec!["resource-a".into()],
        )
        .await
        .expect("scoped user should be created");
        let session = auth
            .login("project_a_dba".into(), "another secure password".into())
            .await
            .expect("scoped login should succeed");
        for (resource_id, project_id) in [("resource-a", "project-a"), ("resource-b", "project-b")]
        {
            auth.create_connection(NewConnectionRecord {
                id: resource_id.into(),
                project_id: project_id.into(),
                name: resource_id.into(),
                instance_id: resource_id.into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                host: "127.0.0.1".into(),
                port: 5432,
                bootstrap_database: "app".into(),
                username: "monitor".into(),
                tls_mode: "disable".into(),
                secret_source: "env:POSTGRES_PASSWORD".into(),
                status: "pending".into(),
            })
            .await
            .expect("connection should be created");
        }
        let registry = collector_health_registry();
        registry.write().await.insert(
            "resource-a".into(),
            collector_fixture("project-a", "resource-a"),
        );
        registry.write().await.insert(
            "resource-b".into(),
            collector_fixture("project-b", "resource-b"),
        );
        let app = router(
            ApiState::new(
                Arc::new(InMemoryTelemetryRepository::default()),
                auth,
                false,
            )
            .with_collector_health(registry),
        );
        let cookie = format!("{SESSION_COOKIE}={}", session.token);

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/collector/health")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");
        let rows = payload["data"].as_array().expect("data should be an array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["scope"]["project_id"], "project-a");
        assert_eq!(rows[0]["scope"]["instance_id"], "resource-a");

        let forbidden = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/collector/health?project=project-b")
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn missing_monitoring_evidence_is_unknown_instead_of_healthy_zeroes() {
        let response = build_monitoring_overview(Vec::new(), Vec::new(), 180, 0, false, true);

        assert_eq!(response.status, "unknown");
        assert!(response.summary.is_none());
        assert_eq!(
            response.evidence.availability,
            EvidenceAvailability::Unknown
        );
        assert_eq!(response.evidence.coverage, EvidenceCoverage::Skipped);
        assert_eq!(
            response.evidence.reason_code,
            Some("monitoring_evidence_unavailable")
        );
        assert!(response.evidence.results_may_be_stale);
        assert!(response.waits.is_empty());
        assert!(response.databases.is_empty());
        assert!(response.fresh_until.is_none());
    }

    #[test]
    fn query_deadline_uses_earlier_collection_or_source_expiry_and_expires_at_boundary() {
        let now = Utc::now();
        let mut states =
            query_scope_states(&[query_evidence_fixture("resource-a", "poll", now, "epoch-a")]);
        states[0].data_as_of = Some(now - chrono::Duration::seconds(100));
        states[0].window_start = Some(now - chrono::Duration::seconds(160));
        assert_eq!(
            query_scope_fresh_until(&states[0], 180),
            Some(now + chrono::Duration::seconds(140))
        );
        states[0].collection_as_of = Some(now - chrono::Duration::seconds(60));
        assert_eq!(
            query_scope_fresh_until(&states[0], 180),
            Some(now + chrono::Duration::seconds(120))
        );
        qualify_query_scope_freshness(&mut states, now + chrono::Duration::seconds(120), 180, true);
        assert_eq!(states[0].availability, EvidenceAvailability::Stale);
        assert!(query_scope_fresh_until(&states[0], 180).is_none());
        states[0].availability = EvidenceAvailability::Available;
        states[0].collection_as_of = None;
        assert!(query_scope_fresh_until(&states[0], 180).is_none());
    }

    #[test]
    fn only_scheduled_connections_are_expected_query_scopes() {
        let connection = |id: &str, status: &str| ConnectionRecord {
            id: id.into(),
            project_id: "project-a".into(),
            name: id.into(),
            instance_id: id.into(),
            environment: "production".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:BLACKBEAR_DATABASE_PASSWORD".into(),
            status: status.into(),
            last_checked_at: None,
        };
        let connections = vec![
            connection("pending", "pending"),
            connection("tested", "tested"),
            connection("disabled", "disabled"),
            connection("enabled", "enabled"),
        ];

        let scopes = configured_scopes(&connections, &QueryFilter::default());

        assert_eq!(scopes.len(), 1);
        assert_eq!(scopes[0].instance_id, "enabled");
    }

    #[test]
    fn non_demo_monitoring_is_explicitly_unsupported_until_m3_collectors_exist() {
        let response = build_monitoring_overview(Vec::new(), Vec::new(), 180, 1, false, false);
        assert_eq!(
            response.evidence.availability,
            EvidenceAvailability::Unsupported
        );
        assert_eq!(response.evidence.coverage, EvidenceCoverage::Skipped);
        assert_eq!(
            response.evidence.reason_code,
            Some("monitoring_collectors_not_implemented")
        );
        assert_eq!(response.evidence.evidence_source, "database_connector");
        assert!(response.summary.is_none());
    }

    #[test]
    fn monitoring_uses_the_newest_sample_even_when_storage_returns_descending_rows() {
        let now = Utc::now();
        let response = build_monitoring_overview(
            vec![
                monitoring_fixture("resource-a", now, 91.0),
                monitoring_fixture("resource-a", now - chrono::Duration::seconds(30), 10.0),
            ],
            Vec::new(),
            180,
            1,
            false,
            true,
        );

        assert_eq!(
            response.summary.expect("summary should exist").cpu_percent,
            91.0
        );
        assert_eq!(response.evidence.coverage, EvidenceCoverage::Complete);
    }

    #[test]
    fn one_fresh_scope_cannot_hide_another_stale_scope() {
        let now = Utc::now();
        let response = build_monitoring_overview(
            vec![
                monitoring_fixture("resource-a", now, 20.0),
                monitoring_fixture("resource-b", now - chrono::Duration::minutes(10), 20.0),
            ],
            Vec::new(),
            180,
            2,
            false,
            true,
        );

        assert_eq!(response.status, "stale");
        assert_eq!(response.evidence.availability, EvidenceAvailability::Stale);
        assert_eq!(response.evidence.stale_scope_count, 1);
        assert!(
            response
                .databases
                .iter()
                .any(|database| database.scope.instance_id == "resource-b"
                    && database.status == "stale")
        );
    }

    #[test]
    fn monitoring_evidence_expires_at_the_exact_freshness_boundary() {
        let now = Utc::now();
        let response = build_monitoring_overview(
            vec![
                monitoring_fixture("still-fresh", now - chrono::Duration::seconds(179), 20.0),
                monitoring_fixture("at-boundary", now - chrono::Duration::seconds(180), 20.0),
            ],
            Vec::new(),
            180,
            2,
            false,
            true,
        );

        assert_eq!(response.status, "stale");
        assert_eq!(response.evidence.availability, EvidenceAvailability::Stale);
        assert_eq!(response.evidence.stale_scope_count, 1);
        assert!(response.databases.iter().any(|database| {
            database.scope.instance_id == "still-fresh" && database.status == "healthy"
        }));
        assert!(response.databases.iter().any(|database| {
            database.scope.instance_id == "at-boundary" && database.status == "stale"
        }));
    }

    #[test]
    fn cumulative_query_projection_exposes_baseline_reset_and_gap_states() {
        let now = Utc::now();
        let baseline = query_scope_states(&[query_evidence_fixture(
            "resource-a",
            "first",
            now,
            "epoch-a",
        )]);
        assert_eq!(baseline[0].result_state, "baseline_pending");

        let reset = query_scope_states(&[
            query_evidence_fixture("resource-a", "new", now, "epoch-b"),
            query_evidence_fixture(
                "resource-a",
                "old",
                now - chrono::Duration::seconds(60),
                "epoch-a",
            ),
        ]);
        assert_eq!(reset[0].result_state, "reset_detected");

        let mut skipped = query_evidence_fixture(
            "resource-a",
            "skipped",
            now - chrono::Duration::seconds(60),
            "epoch-a",
        );
        skipped.availability = EvidenceAvailability::Unknown;
        skipped.coverage = EvidenceCoverage::Skipped;
        let gap = query_scope_states(&[
            query_evidence_fixture("resource-a", "new", now, "epoch-a"),
            skipped,
        ]);
        assert_eq!(gap[0].result_state, "gap_rebaseline");
    }

    #[test]
    fn mixed_query_scope_availability_is_never_reported_as_overall_available() {
        let now = Utc::now();
        let mut restricted = query_evidence_fixture("resource-b", "restricted", now, "epoch-b");
        restricted.availability = EvidenceAvailability::Restricted;
        restricted.coverage = EvidenceCoverage::Skipped;
        let states = query_scope_states(&[
            query_evidence_fixture("resource-a", "available", now, "epoch-a"),
            restricted,
        ]);

        assert_eq!(
            overall_query_availability(&states),
            EvidenceAvailability::Unknown
        );
        assert_eq!(
            overall_query_result_state(&states, true),
            "evidence_incomplete"
        );
    }

    #[test]
    fn stale_and_future_query_evidence_are_not_reported_as_available() {
        let now = Utc::now();
        let mut stale = query_scope_states(&[
            query_evidence_fixture(
                "resource-a",
                "new",
                now - chrono::Duration::minutes(10),
                "epoch-a",
            ),
            query_evidence_fixture(
                "resource-a",
                "old",
                now - chrono::Duration::minutes(11),
                "epoch-a",
            ),
        ]);
        qualify_query_scope_freshness(&mut stale, now, 180, true);
        assert_eq!(stale[0].availability, EvidenceAvailability::Stale);
        assert_eq!(stale[0].coverage, EvidenceCoverage::Partial);
        assert_eq!(
            overall_query_result_state(&stale, false),
            "evidence_incomplete"
        );

        let mut future = query_scope_states(&[
            query_evidence_fixture(
                "resource-b",
                "future",
                now + chrono::Duration::minutes(2),
                "epoch-b",
            ),
            query_evidence_fixture("resource-b", "current", now, "epoch-b"),
        ]);
        qualify_query_scope_freshness(&mut future, now, 180, true);
        assert_eq!(future[0].availability, EvidenceAvailability::Unknown);
        assert_eq!(
            future[0].reason_code.as_deref(),
            Some("query_evidence_clock_skew")
        );
    }

    #[test]
    fn fresh_collection_cannot_mask_a_stale_source_window() {
        let now = Utc::now();
        let mut states = query_scope_states(&[query_evidence_fixture(
            "resource-a",
            "fresh-poll",
            now,
            "epoch-a",
        )]);
        states[0].window_start = Some(now - chrono::Duration::minutes(30));
        states[0].window_end = Some(now - chrono::Duration::minutes(20));
        states[0].data_as_of = states[0].window_end;

        qualify_query_scope_freshness(&mut states, now, 180, true);

        assert_eq!(states[0].collection_as_of, Some(now));
        assert_eq!(states[0].availability, EvidenceAvailability::Stale);
        assert_eq!(states[0].coverage, EvidenceCoverage::Partial);
        assert_eq!(states[0].as_of, states[0].data_as_of);
        assert_eq!(
            states[0].reason_code.as_deref(),
            Some("query_source_data_stale")
        );
    }

    #[test]
    fn delta_scope_without_an_exact_window_is_incomplete() {
        let now = Utc::now();
        let mut evidence = query_evidence_fixture("resource-a", "poll", now, "epoch-a");
        evidence.temporality = blackbear_core_domain::MetricTemporality::Delta;
        let mut states = query_scope_states(&[evidence]);

        qualify_query_scope_freshness(&mut states, now, 180, true);

        assert_eq!(states[0].availability, EvidenceAvailability::Unknown);
        assert_eq!(states[0].coverage, EvidenceCoverage::Partial);
        assert_eq!(
            states[0].reason_code.as_deref(),
            Some("query_source_window_unavailable")
        );
    }

    #[test]
    fn suppression_details_preserve_counter_and_exact_time_evidence() {
        let now = Utc::now();
        let mut states =
            query_scope_states(&[query_evidence_fixture("resource-a", "poll", now, "epoch-a")]);
        let previous = now - chrono::Duration::minutes(1);
        let suppression = QueryDeltaSuppression {
            scope: states[0].scope.clone(),
            fingerprint: Some("query-a".into()),
            previous_collection_id: Some("previous".into()),
            current_collection_id: "current".into(),
            reason: QueryDeltaSuppressionReason::CounterDecreased,
            decreased_metrics: vec!["calls".into(), "rows".into()],
            previous_observed_at: Some(previous),
            current_observed_at: Some(now),
            window_start: None,
        };

        record_suppression_detail(&mut states[0], &suppression);
        let serialized = serde_json::to_value(&states[0]).expect("scope state serializes");

        assert_eq!(states[0].window_start, Some(previous));
        assert_eq!(states[0].window_end, Some(now));
        assert_eq!(serialized["data_as_of"], serde_json::json!(now));
        assert_eq!(
            serialized["suppression_details"][0]["reason"],
            "counter_decreased"
        );
        assert_eq!(
            serialized["suppression_details"][0]["decreased_metrics"],
            serde_json::json!(["calls", "rows"])
        );
    }

    #[tokio::test]
    async fn setup_cookie_grants_access_to_protected_routes() {
        let app = test_app();
        let setup_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/auth/setup")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"username":"admin","password":"a secure password"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("setup should succeed");
        assert_eq!(setup_response.status(), StatusCode::CREATED);
        let cookie = setup_response
            .headers()
            .get(header::SET_COOKIE)
            .expect("session cookie should be present")
            .to_str()
            .expect("cookie should be text")
            .split(';')
            .next()
            .expect("cookie pair should be present")
            .to_owned();
        let set_cookie = setup_response
            .headers()
            .get(header::SET_COOKIE)
            .expect("session cookie should be present")
            .to_str()
            .expect("cookie should be text");
        assert!(set_cookie.contains("HttpOnly"));
        assert!(set_cookie.contains("SameSite=Lax"));

        let mssql_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top?engine=mssql")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("protected request should succeed");

        assert_eq!(mssql_response.status(), StatusCode::OK);

        let clickhouse_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top?engine=clickhouse")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("protected request should succeed");

        assert_eq!(clickhouse_response.status(), StatusCode::OK);

        let connection_response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(
                        r#"{"project_id":"data-platform","name":"PostgreSQL","instance_id":"warehouse-primary","environment":"production","engine":"postgresql","host":"postgres.internal","port":5432,"bootstrap_database":"application","username":"monitor","tls_mode":"verify-full","secret_source":"env:BLACKBEAR_DATABASE_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("connection request should succeed");

        assert_eq!(connection_response.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn database_passwords_enter_through_the_api_without_credential_disclosure() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let app = router(ApiState::new(
            Arc::new(InMemoryTelemetryRepository::default()),
            auth.clone(),
            false,
        ));
        let cookie = setup_cookie(&app).await;
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, &cookie)
                    .body(Body::from(
                        r#"{"project_id":"test","name":"Password input","instance_id":"password-input","environment":"test","engine":"mssql","host":"127.0.0.1","port":1433,"bootstrap_database":"application","username":"blackbear_qan","tls_mode":"trust-server-certificate","password":"parent plaintext password"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("connection creation should return");
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL),
            Some(&HeaderValue::from_static("no-store"))
        );
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should load");
        let body: serde_json::Value =
            serde_json::from_slice(&body).expect("connection response should decode");
        assert_eq!(body["credential_mode"], "encrypted_v1");
        assert_eq!(body["credential_configured"], true);
        assert!(body.get("secret_source").is_none());
        let connection_id = body["id"].as_str().expect("connection ID should exist");
        let connection = auth
            .connection(connection_id.into())
            .await
            .expect("connection should persist");
        assert_eq!(
            auth.resolve_connection_secret(&connection)
                .expect("stored connection password should resolve"),
            "parent plaintext password"
        );

        let monitor_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/custom-monitors")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, &cookie)
                    .body(Body::from(format!(
                        r#"{{"connection_id":"{connection_id}","name":"Direct password monitor","schema_name":"dbo","table_name":"events","time_column":"observed_at","interval_seconds":300,"threshold":null,"credential_username":"blackbear_custom","credential_password":"monitor plaintext password"}}"#
                    )))
                    .expect("request should build"),
            )
            .await
            .expect("monitor creation should return");
        assert_eq!(monitor_response.status(), StatusCode::CREATED);
        let monitor_body = axum::body::to_bytes(monitor_response.into_body(), 1024 * 1024)
            .await
            .expect("response body should load");
        assert!(!String::from_utf8_lossy(&monitor_body).contains("monitor plaintext password"));
        let monitor: serde_json::Value =
            serde_json::from_slice(&monitor_body).expect("monitor response should decode");
        let monitor_id = monitor["id"].as_str().expect("monitor ID should exist");
        let (_, credential) = auth
            .custom_monitor_with_credential(monitor_id.into())
            .await
            .expect("monitor credential should persist");
        assert_eq!(
            auth.resolve_custom_monitor_secret(&credential)
                .expect("stored monitor password should resolve"),
            "monitor plaintext password"
        );
    }

    #[tokio::test]
    async fn m1_rejects_connections_without_a_live_connector() {
        let app = test_app();
        let cookie = setup_cookie(&app).await;

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(
                        r#"{"project_id":"project-a","name":"ClickHouse","instance_id":"clickhouse-a","environment":"staging","engine":"clickhouse","host":"clickhouse.internal","port":9440,"bootstrap_database":"default","username":"monitor","tls_mode":"verify-full","secret_source":"env:BLACKBEAR_DATABASE_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn demo_query_response_declares_synthetic_origin() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let app = router(
            ApiState::new(
                Arc::new(InMemoryTelemetryRepository::default()),
                auth,
                false,
            )
            .with_demo_mode(true),
        );
        let cookie = setup_cookie(&app).await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/queries/top")
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");

        assert_eq!(payload["meta"]["data_origin"], "synthetic_demo");
    }

    #[tokio::test]
    async fn connection_must_be_tested_before_explicit_enable() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let app = router(
            ApiState::new(
                Arc::new(InMemoryTelemetryRepository::default()),
                auth.clone(),
                false,
            )
            .with_connection_tester(Arc::new(SuccessfulConnectionTester)),
        );
        let cookie = setup_cookie(&app).await;
        let create = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(
                        r#"{"project_id":"project-a","name":"PostgreSQL","instance_id":"pg-a","environment":"staging","engine":"postgresql","host":"postgres.internal","port":5432,"bootstrap_database":"app","username":"monitor","tls_mode":"verify-full","secret_source":"env:BLACKBEAR_DATABASE_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("create request should complete");
        assert_eq!(create.status(), StatusCode::CREATED);
        let connection = auth
            .list_connections()
            .await
            .expect("connections should load")
            .pop()
            .expect("connection should exist");
        assert_eq!(connection.status, "pending");

        let early_enable = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/connections/{}/enabled", connection.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(r#"{"enabled":true}"#))
                    .expect("request should build"),
            )
            .await
            .expect("enable request should complete");
        assert_eq!(early_enable.status(), StatusCode::CONFLICT);

        let disabled = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/connections/{}/enabled", connection.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(r#"{"enabled":false}"#))
                    .expect("request should build"),
            )
            .await
            .expect("disable request should complete");
        assert_eq!(disabled.status(), StatusCode::OK);

        let bypass_enable = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/connections/{}/enabled", connection.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(r#"{"enabled":true}"#))
                    .expect("request should build"),
            )
            .await
            .expect("enable request should complete");
        assert_eq!(bypass_enable.status(), StatusCode::CONFLICT);

        let tested = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/connections/{}/test", connection.id))
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("test request should complete");
        assert_eq!(tested.status(), StatusCode::OK);
        assert_eq!(
            auth.connection(connection.id.clone())
                .await
                .expect("connection should load")
                .status,
            "tested"
        );

        let enabled = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/connections/{}/enabled", connection.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(r#"{"enabled":true}"#))
                    .expect("request should build"),
            )
            .await
            .expect("enable request should complete");
        assert_eq!(enabled.status(), StatusCode::OK);
        assert_eq!(
            auth.connection(connection.id)
                .await
                .expect("connection should load")
                .status,
            "enabled"
        );
    }

    #[tokio::test]
    async fn excessive_postgres_privileges_block_enable_but_preserve_the_report() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let app = router(
            ApiState::new(
                Arc::new(InMemoryTelemetryRepository::default()),
                auth.clone(),
                false,
            )
            .with_connection_tester(Arc::new(RestrictedPrivilegeConnectionTester)),
        );
        let cookie = setup_cookie(&app).await;
        let created = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(
                        r#"{"project_id":"project-a","name":"PostgreSQL","instance_id":"pg-a","environment":"staging","engine":"postgresql","host":"postgres.internal","port":5432,"bootstrap_database":"app","username":"monitor","tls_mode":"verify-full","secret_source":"env:BLACKBEAR_DATABASE_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("create request should complete");
        assert_eq!(created.status(), StatusCode::CREATED);
        let connection = auth
            .list_connections()
            .await
            .expect("connections should load")
            .pop()
            .expect("connection should exist");

        let tested = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/connections/{}/test", connection.id))
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("test request should complete");
        assert_eq!(tested.status(), StatusCode::OK);
        let body = axum::body::to_bytes(tested.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");
        assert_eq!(payload["eligible_for_enable"], false);
        assert_eq!(payload["connection"]["status"], "pending");
        assert_eq!(
            payload["blocking_reasons"],
            serde_json::json!(["collector_role_has_excessive_privileges"])
        );
        assert_eq!(
            payload["report"]["capabilities"][0]["reason_code"],
            "collector_role_has_excessive_privileges"
        );

        let enable = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/connections/{}/enabled", connection.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(r#"{"enabled":true}"#))
                    .expect("request should build"),
            )
            .await
            .expect("enable request should complete");
        assert_eq!(enable.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn disable_wins_over_a_late_successful_connection_test() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let app = router(
            ApiState::new(
                Arc::new(InMemoryTelemetryRepository::default()),
                auth.clone(),
                false,
            )
            .with_connection_tester(Arc::new(BlockingConnectionTester {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            })),
        );
        let cookie = setup_cookie(&app).await;
        let created = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(
                        r#"{"project_id":"project-a","name":"PostgreSQL","instance_id":"pg-a","environment":"staging","engine":"postgresql","host":"postgres.internal","port":5432,"bootstrap_database":"app","username":"monitor","tls_mode":"verify-full","secret_source":"env:BLACKBEAR_DATABASE_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("create request should complete");
        assert_eq!(created.status(), StatusCode::CREATED);
        let connection = auth
            .list_connections()
            .await
            .expect("connections should load")
            .pop()
            .expect("connection should exist");

        let test_app = app.clone();
        let test_cookie = cookie.clone();
        let connection_id = connection.id.clone();
        let test_request = tokio::spawn(async move {
            test_app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/api/v1/connections/{connection_id}/test"))
                        .header(header::COOKIE, test_cookie)
                        .body(Body::empty())
                        .expect("request should build"),
                )
                .await
                .expect("test request should complete")
        });
        entered.notified().await;

        let overloaded = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/connections/{}/test", connection.id))
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("overloaded test should complete");
        assert_eq!(overloaded.status(), StatusCode::TOO_MANY_REQUESTS);

        let disabled = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/connections/{}/enabled", connection.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(r#"{"enabled":false}"#))
                    .expect("request should build"),
            )
            .await
            .expect("disable should complete");
        assert_eq!(disabled.status(), StatusCode::OK);
        release.notify_one();

        let tested = test_request.await.expect("test task should join");
        assert_eq!(tested.status(), StatusCode::OK);
        let body = axum::body::to_bytes(tested.into_body(), 1024 * 1024)
            .await
            .expect("response body should be readable");
        let payload: serde_json::Value =
            serde_json::from_slice(&body).expect("response should be JSON");
        assert_eq!(payload["eligible_for_enable"], false);
        assert_eq!(payload["connection"]["status"], "disabled");
        assert_eq!(
            payload["blocking_reasons"],
            serde_json::json!(["connection_test_superseded_by_state_change"])
        );

        let enable = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/connections/{}/enabled", connection.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(r#"{"enabled":true}"#))
                    .expect("request should build"),
            )
            .await
            .expect("enable should complete");
        assert_eq!(enable.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn non_admin_cannot_manage_connections() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.setup_admin("admin".into(), "a secure password".into())
            .await
            .expect("setup should succeed");
        auth.create_user(
            "viewer".into(),
            "viewer secure password".into(),
            "viewer".into(),
            vec!["commerce-platform".into()],
            Vec::new(),
        )
        .await
        .expect("viewer should be created");
        let session = auth
            .login("viewer".into(), "viewer secure password".into())
            .await
            .expect("viewer should login");
        let app = router(ApiState::new(
            Arc::new(InMemoryTelemetryRepository::default()),
            auth,
            false,
        ));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/connections")
                    .header(
                        header::COOKIE,
                        format!("{SESSION_COOKIE}={}", session.token),
                    )
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn custom_monitor_targets_and_creation_include_mssql_but_exclude_clickhouse() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        for (id, name, instance_id, engine, port, username, secret_source) in [
            (
                "conn-target-pg",
                "PostgreSQL",
                "pg-target",
                DatabaseEngine::PostgreSql,
                5432,
                "qan_pg",
                "env:QAN_PG_PASSWORD",
            ),
            (
                "conn-target-mssql",
                "SQL Server",
                "mssql-target",
                DatabaseEngine::MicrosoftSqlServer,
                1433,
                "qan_mssql",
                "env:QAN_MSSQL_PASSWORD",
            ),
            (
                "conn-target-clickhouse",
                "ClickHouse",
                "clickhouse-target",
                DatabaseEngine::ClickHouse,
                8443,
                "qan_clickhouse",
                "env:QAN_CLICKHOUSE_PASSWORD",
            ),
        ] {
            auth.create_connection(NewConnectionRecord {
                id: id.into(),
                project_id: "project-a".into(),
                name: name.into(),
                instance_id: instance_id.into(),
                environment: "staging".into(),
                engine,
                host: "database.internal".into(),
                port,
                bootstrap_database: "app".into(),
                username: username.into(),
                tls_mode: "verify-full".into(),
                secret_source: secret_source.into(),
                status: "pending".into(),
            })
            .await
            .expect("connection should be created");
        }
        let app = router(ApiState::new(
            Arc::new(InMemoryTelemetryRepository::default()),
            auth,
            false,
        ));
        let cookie = setup_cookie(&app).await;

        let targets = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/custom-monitors/targets")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("target request should complete");
        assert_eq!(targets.status(), StatusCode::OK);
        let target_body = axum::body::to_bytes(targets.into_body(), 1024 * 1024)
            .await
            .expect("target body should be readable");
        let target_json: serde_json::Value =
            serde_json::from_slice(&target_body).expect("target response should be JSON");
        assert_eq!(target_json["data"].as_array().map(Vec::len), Some(2));
        assert!(
            target_json["data"]
                .as_array()
                .expect("target data should be an array")
                .iter()
                .any(|target| target["engine"] == "mssql")
        );
        assert!(
            !target_json["data"]
                .as_array()
                .expect("target data should be an array")
                .iter()
                .any(|target| target["engine"] == "clickhouse")
        );

        let mssql_create = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/custom-monitors")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(
                        r#"{"connection_id":"conn-target-mssql","name":"Recent events","schema_name":"dbo","table_name":"events","time_column":"observed_at","interval_seconds":300,"credential_username":"blackbear_custom_count","credential_secret_source":"env:MSSQL_CUSTOM_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("MSSQL create should complete");
        assert_eq!(mssql_create.status(), StatusCode::CREATED);

        let clickhouse_create = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/custom-monitors")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(
                        r#"{"connection_id":"conn-target-clickhouse","name":"Recent events","schema_name":"default","table_name":"events","time_column":"observed_at","interval_seconds":300,"credential_username":"blackbear_custom_count","credential_secret_source":"env:CLICKHOUSE_CUSTOM_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("ClickHouse create should complete");
        assert_eq!(clickhouse_create.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn custom_monitor_requires_current_test_and_preserves_zero_evidence() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "conn-count".into(),
            project_id: "project-a".into(),
            name: "PostgreSQL".into(),
            instance_id: "pg-count".into(),
            environment: "staging".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "qan".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:QAN_PASSWORD".into(),
            status: "pending".into(),
        })
        .await
        .expect("connection should be created");
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let app = router(
            ApiState::new(repository.clone(), auth.clone(), false)
                .with_count_monitor_tester(Arc::new(SuccessfulCountMonitorTester)),
        );
        let cookie = setup_cookie(&app).await;
        let created = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/custom-monitors")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(
                        r#"{"connection_id":"conn-count","name":"Orders","schema_name":"public","table_name":"orders","time_column":"created_at","interval_seconds":600,"threshold":{"comparison":"greater_than","value":10},"credential_username":"blackbear_count","credential_secret_source":"env:COUNT_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("create request should complete");
        assert_eq!(created.status(), StatusCode::CREATED);
        let body = axum::body::to_bytes(created.into_body(), 1024 * 1024)
            .await
            .expect("body should be readable");
        assert!(!String::from_utf8_lossy(&body).contains("COUNT_PASSWORD"));
        let monitor = auth
            .list_custom_monitors_for_access(None, None, 10)
            .await
            .expect("monitors should load")
            .pop()
            .expect("monitor should exist");

        let early_enable = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/custom-monitors/{}/enabled", monitor.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(format!(
                        r#"{{"enabled":true,"expected_revision":{}}}"#,
                        monitor.revision
                    )))
                    .expect("request should build"),
            )
            .await
            .expect("enable request should complete");
        assert_eq!(early_enable.status(), StatusCode::CONFLICT);

        let tested = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/custom-monitors/{}/test", monitor.id))
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("test request should complete");
        assert_eq!(tested.status(), StatusCode::OK);
        let tested_body = axum::body::to_bytes(tested.into_body(), 1024 * 1024)
            .await
            .expect("test body should be readable");
        let tested_json: serde_json::Value =
            serde_json::from_slice(&tested_body).expect("test response should be JSON");
        assert_eq!(tested_json["run"]["measurement"]["type"], "windowed_count");
        assert_eq!(tested_json["run"]["measurement"]["count"], 0);
        assert_eq!(tested_json["run"]["availability"], "available");
        assert_eq!(
            tested_json["run"]["threshold_state"],
            "within_configured_threshold"
        );

        let after_test = auth
            .custom_monitor(monitor.id.clone())
            .await
            .expect("monitor should load");
        let enabled = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/api/v1/custom-monitors/{}/enabled", monitor.id))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(format!(
                        r#"{{"enabled":true,"expected_revision":{}}}"#,
                        after_test.revision
                    )))
                    .expect("request should build"),
            )
            .await
            .expect("enable request should complete");
        assert_eq!(enabled.status(), StatusCode::OK);

        let history = app
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/custom-monitors/{}/runs", monitor.id))
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("history request should complete");
        assert_eq!(history.status(), StatusCode::OK);
        let history_body = axum::body::to_bytes(history.into_body(), 1024 * 1024)
            .await
            .expect("history body should be readable");
        let history_json: serde_json::Value =
            serde_json::from_slice(&history_body).expect("history should be JSON");
        assert!(history_json["captured_at"].is_string());
        assert_eq!(
            history_json["data"][0]["measurement"]["type"],
            "windowed_count"
        );
        assert_eq!(history_json["data"][0]["measurement"]["count"], 0);
        assert_eq!(
            history_json["data"][0]["threshold_state_at_collection"],
            "within_configured_threshold"
        );
        assert_eq!(
            history_json["data"][0]["current_threshold_state"],
            "within_configured_threshold"
        );
    }

    #[tokio::test]
    async fn windowed_sum_uses_typed_exact_evidence_through_api_history() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "conn-sum".into(),
            project_id: "project-a".into(),
            name: "PostgreSQL sum".into(),
            instance_id: "pg-sum".into(),
            environment: "staging".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "qan".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:QAN_PASSWORD".into(),
            status: "pending".into(),
        })
        .await
        .expect("connection should be created");
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let app = router(
            ApiState::new(repository, auth, false)
                .with_count_monitor_tester(Arc::new(SuccessfulCountMonitorTester)),
        );
        let cookie = setup_cookie(&app).await;
        let created = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/custom-monitors")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(
                        r#"{"connection_id":"conn-sum","name":"Order value","schema_name":"public","table_name":"orders","time_column":"created_at","definition":{"type":"windowed_sum","value_column":"amount_cents","unit":"cents"},"interval_seconds":600,"threshold":{"target":"sum","comparison":"greater_than","value":"20","unit":"cents"},"credential_username":"blackbear_sum","credential_secret_source":"env:SUM_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("sum create should complete");
        assert_eq!(created.status(), StatusCode::CREATED);
        let created_body = axum::body::to_bytes(created.into_body(), 1024 * 1024)
            .await
            .expect("created body should be readable");
        let created_json: serde_json::Value =
            serde_json::from_slice(&created_body).expect("created response should be JSON");
        let monitor_id = created_json["id"]
            .as_str()
            .expect("created monitor has an id");
        let tested = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/custom-monitors/{monitor_id}/test"))
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("sum test should complete");
        assert_eq!(tested.status(), StatusCode::OK);
        let tested_body = axum::body::to_bytes(tested.into_body(), 1024 * 1024)
            .await
            .expect("tested body should be readable");
        let tested_json: serde_json::Value =
            serde_json::from_slice(&tested_body).expect("tested response should be JSON");
        assert_eq!(tested_json["run"]["measurement"]["type"], "windowed_sum");
        assert_eq!(tested_json["run"]["measurement"]["sum"], "25");
        assert_eq!(tested_json["run"]["measurement"]["unit"], "cents");
        assert_eq!(tested_json["run"]["threshold_state"], "breached");

        let history = app
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/custom-monitors/{monitor_id}/runs"))
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("sum history should complete");
        assert_eq!(history.status(), StatusCode::OK);
        let history_body = axum::body::to_bytes(history.into_body(), 1024 * 1024)
            .await
            .expect("history body should be readable");
        let history_json: serde_json::Value =
            serde_json::from_slice(&history_body).expect("history should be JSON");
        assert_eq!(history_json["data"][0]["measurement"]["sum"], "25");
        assert_eq!(
            history_json["data"][0]["threshold_state_at_collection"],
            "breached"
        );
    }

    #[tokio::test]
    async fn schema_v3_templates_round_trip_through_test_and_history() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "conn-schema-v3".into(),
            project_id: "project-a".into(),
            name: "PostgreSQL schema v3".into(),
            instance_id: "pg-schema-v3".into(),
            environment: "staging".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "qan".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:QAN_PASSWORD".into(),
            status: "pending".into(),
        })
        .await
        .expect("connection should be created");
        let app = router(
            ApiState::new(
                Arc::new(InMemoryTelemetryRepository::default()),
                auth,
                false,
            )
            .with_count_monitor_tester(Arc::new(SuccessfulCountMonitorTester)),
        );
        let cookie = setup_cookie(&app).await;
        let cases = [
            (
                "age",
                r#"{"type":"latest_record_age"}"#,
                r#"{"target":"age_seconds","comparison":"greater_than","value_seconds":45}"#,
                "latest_record_age",
                "within_configured_threshold",
            ),
            (
                "missing",
                r#"{"type":"windowed_missing_records","expected_minimum_count":3}"#,
                r#"{"target":"missing_count","comparison":"greater_than","value":0}"#,
                "windowed_missing_records",
                "breached",
            ),
            (
                "status",
                r#"{"type":"windowed_status_distribution","status_column":"status","categories":[{"id":"paid","value":"paid"},{"id":"failed","value":"failed"}]}"#,
                r#"{"target":"status_count","comparison":"greater_than","bucket_id":"other","value":0}"#,
                "windowed_status_distribution",
                "within_configured_threshold",
            ),
        ];
        for (name, definition, threshold, measurement_type, threshold_state) in cases {
            let created = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/custom-monitors")
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::COOKIE, cookie.clone())
                        .body(Body::from(format!(
                            r#"{{"connection_id":"conn-schema-v3","name":"{name}","schema_name":"public","table_name":"events","time_column":"created_at","definition":{definition},"interval_seconds":300,"threshold":{threshold},"credential_username":"monitor_{name}","credential_secret_source":"env:MONITOR_{name}_PASSWORD"}}"#
                        )))
                        .expect("request should build"),
                )
                .await
                .expect("create should complete");
            assert_eq!(created.status(), StatusCode::CREATED);
            let created_body = axum::body::to_bytes(created.into_body(), 1024 * 1024)
                .await
                .expect("create body should be readable");
            let created_json: serde_json::Value =
                serde_json::from_slice(&created_body).expect("create response should be JSON");
            let monitor_id = created_json["id"]
                .as_str()
                .expect("created monitor has an id");
            let tested = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/api/v1/custom-monitors/{monitor_id}/test"))
                        .header(header::COOKIE, cookie.clone())
                        .body(Body::empty())
                        .expect("request should build"),
                )
                .await
                .expect("test should complete");
            assert_eq!(tested.status(), StatusCode::OK);
            let tested_body = axum::body::to_bytes(tested.into_body(), 1024 * 1024)
                .await
                .expect("test body should be readable");
            let tested_json: serde_json::Value =
                serde_json::from_slice(&tested_body).expect("test response should be JSON");
            assert_eq!(tested_json["run"]["schema_version"], 3);
            assert_eq!(tested_json["run"]["measurement"]["type"], measurement_type);
            assert_eq!(tested_json["run"]["threshold_state"], threshold_state);
            let history = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/api/v1/custom-monitors/{monitor_id}/runs"))
                        .header(header::COOKIE, cookie.clone())
                        .body(Body::empty())
                        .expect("request should build"),
                )
                .await
                .expect("history should complete");
            assert_eq!(history.status(), StatusCode::OK);
            let history_body = axum::body::to_bytes(history.into_body(), 1024 * 1024)
                .await
                .expect("history body should be readable");
            let history_json: serde_json::Value =
                serde_json::from_slice(&history_body).expect("history should be JSON");
            assert_eq!(history_json["data"][0]["schema_version"], 3);
            assert_eq!(
                history_json["data"][0]["measurement"]["type"],
                measurement_type
            );
            assert_eq!(
                history_json["data"][0]["threshold_state_at_collection"],
                threshold_state
            );
        }
    }

    #[tokio::test]
    async fn schema_v3_manual_failures_persist_null_restricted_evidence() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "conn-schema-v3-failure".into(),
            project_id: "project-a".into(),
            name: "PostgreSQL schema v3 failure".into(),
            instance_id: "pg-schema-v3-failure".into(),
            environment: "staging".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "qan".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:QAN_PASSWORD".into(),
            status: "pending".into(),
        })
        .await
        .expect("connection should be created");
        let app = router(
            ApiState::new(
                Arc::new(InMemoryTelemetryRepository::default()),
                auth,
                false,
            )
            .with_count_monitor_tester(Arc::new(RestrictedCountMonitorTester)),
        );
        let cookie = setup_cookie(&app).await;
        for (name, definition) in [
            ("age_failure", r#"{"type":"latest_record_age"}"#),
            (
                "missing_failure",
                r#"{"type":"windowed_missing_records","expected_minimum_count":3}"#,
            ),
            (
                "status_failure",
                r#"{"type":"windowed_status_distribution","status_column":"status","categories":[{"id":"paid","value":"paid"}]}"#,
            ),
        ] {
            let created = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/custom-monitors")
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::COOKIE, cookie.clone())
                        .body(Body::from(format!(
                            r#"{{"connection_id":"conn-schema-v3-failure","name":"{name}","schema_name":"public","table_name":"events","time_column":"created_at","definition":{definition},"interval_seconds":300,"threshold":null,"credential_username":"role_{name}","credential_secret_source":"env:SECRET_{name}"}}"#
                        )))
                        .expect("request should build"),
                )
                .await
                .expect("create should complete");
            assert_eq!(created.status(), StatusCode::CREATED);
            let body = axum::body::to_bytes(created.into_body(), 1024 * 1024)
                .await
                .expect("create body should read");
            let created_json: serde_json::Value =
                serde_json::from_slice(&body).expect("create response should be JSON");
            let monitor_id = created_json["id"].as_str().expect("monitor id exists");
            let failed = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/api/v1/custom-monitors/{monitor_id}/test"))
                        .header(header::COOKIE, cookie.clone())
                        .body(Body::empty())
                        .expect("request should build"),
                )
                .await
                .expect("failed test should complete");
            assert_eq!(failed.status(), StatusCode::BAD_GATEWAY);
            let history = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/api/v1/custom-monitors/{monitor_id}/runs"))
                        .header(header::COOKIE, cookie.clone())
                        .body(Body::empty())
                        .expect("request should build"),
                )
                .await
                .expect("history should complete");
            assert_eq!(history.status(), StatusCode::OK);
            let body = axum::body::to_bytes(history.into_body(), 1024 * 1024)
                .await
                .expect("history body should read");
            let history_json: serde_json::Value =
                serde_json::from_slice(&body).expect("history should be JSON");
            assert_eq!(history_json["data"][0]["schema_version"], 3);
            assert!(history_json["data"][0]["measurement"].is_null());
            assert_eq!(history_json["data"][0]["availability"], "restricted");
            assert_eq!(history_json["data"][0]["threshold_state"], "unknown");
        }
    }

    #[tokio::test]
    async fn late_failed_custom_monitor_test_persists_evidence_after_disable() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "conn-late-count".into(),
            project_id: "project-a".into(),
            name: "PostgreSQL".into(),
            instance_id: "pg-late-count".into(),
            environment: "staging".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "qan".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:QAN_PASSWORD".into(),
            status: "pending".into(),
        })
        .await
        .expect("connection should persist");
        let monitor = auth
            .create_custom_monitor(
                NewCustomMonitorRecord {
                    id: "monitor-late-failure".into(),
                    project_id: "project-a".into(),
                    connection_id: "conn-late-count".into(),
                    credential_id: "credential-late-failure".into(),
                    name: "Late failure".into(),
                    schema_name: "app".into(),
                    table_name: "orders".into(),
                    time_column: "created_at".into(),
                    definition: CustomMonitorDefinition::WindowedCount,
                    interval_seconds: 300,
                    threshold: None,
                    credential_username: "blackbear_count".into(),
                    credential_secret_source: "env:COUNT_PASSWORD".into(),
                },
                1,
            )
            .await
            .expect("monitor should persist");
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let app = router(
            ApiState::new(repository.clone(), auth.clone(), false).with_count_monitor_tester(
                Arc::new(BlockingFailingCountMonitorTester {
                    entered: Arc::clone(&entered),
                    release: Arc::clone(&release),
                }),
            ),
        );
        let cookie = setup_cookie(&app).await;
        let test_app = app.clone();
        let monitor_id = monitor.id.clone();
        let request = tokio::spawn(async move {
            test_app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/api/v1/custom-monitors/{monitor_id}/test"))
                        .header(header::COOKIE, cookie)
                        .body(Body::empty())
                        .expect("request should build"),
                )
                .await
                .expect("test request should finish")
        });
        entered.notified().await;
        auth.set_custom_monitor_enabled(monitor.id.clone(), monitor.revision, false, 1)
            .await
            .expect("disable should win while the test is blocked");
        release.notify_one();
        assert_eq!(
            request.await.expect("test task should join").status(),
            StatusCode::CONFLICT
        );
        let runs = repository
            .custom_monitor_runs(&QueryFilter::default(), &monitor.id, None, 10)
            .await
            .expect("durable failure evidence should load");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].availability, EvidenceAvailability::Restricted);
        assert_eq!(runs[0].count, None);
        assert_eq!(runs[0].threshold_state, ThresholdState::Unknown);
        assert_eq!(
            auth.custom_monitor(monitor.id)
                .await
                .expect("monitor should load")
                .status,
            "disabled"
        );
    }

    #[tokio::test]
    async fn mssql_certificate_bypass_is_loopback_only() {
        let app = test_app();
        let cookie = setup_cookie(&app).await;
        let remote = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie.clone())
                    .body(Body::from(
                        r#"{"project_id":"test","name":"SQL Server","instance_id":"sql-1","environment":"test","engine":"mssql","host":"database.example.com","port":1433,"bootstrap_database":"app","username":"monitor","tls_mode":"trust-server-certificate","secret_source":"env:MSSQL_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(remote.status(), StatusCode::BAD_REQUEST);

        let loopback = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::COOKIE, cookie)
                    .body(Body::from(
                        r#"{"project_id":"test","name":"SQL Server","instance_id":"sql-1","environment":"test","engine":"mssql","host":"127.0.0.1","port":1433,"bootstrap_database":"app","username":"monitor","tls_mode":"trust-server-certificate","secret_source":"env:MSSQL_PASSWORD"}"#,
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should complete");
        assert_eq!(loopback.status(), StatusCode::CREATED);
    }
}
