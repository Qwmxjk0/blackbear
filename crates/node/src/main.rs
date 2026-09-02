mod durable_repository;
mod safe_observer;

use async_trait::async_trait;
use blackbear_api::{
    ApiState, CollectorHealthRegistry, ConnectionCapabilityReport, ConnectionTestReport,
    ConnectionTester, CountMonitorTestError, CountMonitorTestReport, CountMonitorTester,
    DatabaseSessionGates, StorageSettings, collector_health_registry, router,
};
use blackbear_auth::{
    AuthService, ConnectionRecord, CustomMonitorCredentialRecord, CustomMonitorRecord,
    DueCustomMonitor, NewConnectionRecord,
};
use blackbear_collector::{
    CollectionBudget, CollectionLimits, CollectionOutcome, CollectionPipeline,
};
use blackbear_connector_mssql::{
    MssqlConnectionConfig, MssqlConnector, MssqlCustomMonitorError, MssqlLatestRecordAgeDefinition,
    MssqlStatusCategory, MssqlTlsMode, MssqlWindowedCountDefinition,
    MssqlWindowedMissingRecordsDefinition, MssqlWindowedStatusDistributionDefinition,
    MssqlWindowedSumDefinition,
};
use blackbear_connector_postgres::{
    CountMonitorError, LatestRecordAgeDefinition, PostgresConnectionConfig, PostgresConnector,
    PostgresTlsMode, StatusCategory, WindowedCountDefinition, WindowedMissingRecordsDefinition,
    WindowedStatusDistributionDefinition, WindowedSumDefinition,
};
use blackbear_connector_sdk::{
    CapabilityId, CapabilityState, CapabilityStatus, CollectionBatch, CollectionRequest, Connector,
    ConnectorError, DISCOVERY_SCHEMA_VERSION, DiscoveryReport, EngineIdentity, EngineVersion,
    QueryTextPolicy, RawQueryObservation, SupportState,
};
use blackbear_core_domain::{
    CancellationState, CapabilityEvidence, CollectionAttemptClass, CollectionRunEvidence,
    CollectorCircuitState, CollectorTargetHealth, CustomMonitorDefinition,
    CustomMonitorMeasurement, CustomMonitorRun, CustomMonitorRunKind, DatabaseEngine,
    DatabaseScope, DatabaseSession, EvidenceAvailability, EvidenceCoverage, MetricTemporality,
    MonitoringSample, QueryCollectionEvidence, QuerySeriesIdentity, ThresholdState,
};
use blackbear_outbox::{DurableOutbox, OutboxConfig};
use blackbear_telemetry_store::{
    ClickHouseTelemetryRepository, CollectionAdmissionPermit, InMemoryTelemetryRepository,
    StoreError, TelemetryRepository,
};
use chrono::{Duration, Utc};
use safe_observer::{AttemptResult, ObserverPolicy, TargetObserverState};
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    error::Error,
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{net::TcpListener, task::JoinSet};
use tracing::info;
use tracing_subscriber::EnvFilter;
use zeroize::Zeroize;

const CUSTOM_MONITOR_MAX_BATCH_BYTES: usize = 64 * 1024;
const FILE_CONFIG_MAX_BYTES: u64 = 1024 * 1024;
const CONTROL_SNAPSHOT_MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;
type CredentialKeyring = (String, Vec<(String, [u8; 32])>);

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    match arguments.next().as_deref() {
        Some("--healthcheck") => {
            return healthcheck(([127, 0, 0, 1], 3000).into()).await;
        }
        Some("--check-config") => {
            Config::from_env()?;
            return Ok(());
        }
        Some("--snapshot-control") => {
            let source = arguments
                .next()
                .ok_or("--snapshot-control requires a source path")?;
            let destination = arguments
                .next()
                .ok_or("--snapshot-control requires a destination path")?;
            if arguments.next().is_some() {
                return Err("--snapshot-control accepts exactly two paths".into());
            }
            snapshot_control_store(Path::new(&source), Path::new(&destination))?;
            return Ok(());
        }
        _ => {}
    }
    init_tracing();
    let config = Config::from_env()?;
    ensure_parent_directory(&config.control_database_path)?;
    std::fs::create_dir_all(&config.outbox_directory)?;
    std::fs::create_dir_all(&config.export_directory)?;
    let auth = if config.demo_mode {
        AuthService::open_in_memory()?
    } else if let Some((active_key_id, credential_keys)) = config.credential_keyring.clone() {
        AuthService::open_with_credential_keyring(
            &config.control_database_path,
            active_key_id,
            credential_keys,
        )?
    } else {
        tracing::warn!(
            "credential vault is unavailable; only legacy env-backed credentials can run"
        );
        AuthService::open(&config.control_database_path)?
    };
    if !config.demo_mode
        && config.credential_keyring.is_none()
        && auth.has_sealed_credentials().await?
    {
        return Err(
            "sealed database credentials exist but the credential keyring is unavailable".into(),
        );
    }
    if let Some((active_key_id, _)) = config.credential_keyring.as_ref() {
        for (key_id, references) in auth.credential_key_reference_counts().await? {
            if &key_id != active_key_id {
                tracing::warn!(
                    key_id,
                    references,
                    "credential key remains referenced; keep it installed until every credential is rotated"
                );
            }
        }
    }
    let repository: Arc<dyn TelemetryRepository> = if config.demo_mode {
        info!("demo mode uses isolated in-memory control and telemetry stores");
        Arc::new(InMemoryTelemetryRepository::default())
    } else {
        telemetry_repository(&config).await?
    };
    let collection_limits = config.collection_limits();
    let shared_budget = CollectionBudget::new(collection_limits.clone());
    let session_gates = DatabaseSessionGates::new(collection_limits.max_concurrent_collections);
    let collector_health = collector_health_registry();

    if config.demo_mode {
        seed_demo_connections(&auth).await?;
        let mut collection_limits = config.collection_limits();
        collection_limits.query_text_policy = QueryTextPolicy::Collect;
        let demo_budget = CollectionBudget::new(collection_limits.clone());
        for engine in [
            DatabaseEngine::PostgreSql,
            DatabaseEngine::MicrosoftSqlServer,
            DatabaseEngine::ClickHouse,
        ] {
            let connector: Arc<dyn Connector> = Arc::new(DemoConnector { engine });
            let connector_name = connector.name();
            let discovery = connector.discover().await?;
            let pipeline = CollectionPipeline::with_budget(
                connector,
                Arc::clone(&repository),
                demo_budget.clone(),
            );
            let outcome = pipeline.collect_once().await?;
            info!(
                connector = connector_name,
                collected = outcome.collected,
                complete = outcome.complete,
                source_epoch = ?outcome.source_epoch,
                "loaded demo query evidence"
            );
            tracing::debug!(
                connector = connector_name,
                ?discovery,
                "demo discovery details"
            );
        }
        repository.insert_monitoring(demo_monitoring()).await?;
        repository.replace_sessions(demo_sessions()).await?;
        info!(
            profile = %config.resource_profile,
            max_concurrent_collections = collection_limits.max_concurrent_collections,
            max_cpu_jobs = collection_limits.max_cpu_jobs,
            "loaded demo evidence"
        );
    } else {
        tokio::spawn(run_database_scheduler(
            auth.clone(),
            Arc::clone(&repository),
            shared_budget,
            config.observer_policy(),
            Arc::clone(&collector_health),
            session_gates.clone(),
        ));
        tokio::spawn(run_custom_monitor_scheduler(
            auth.clone(),
            Arc::clone(&repository),
            session_gates.clone(),
        ));
    }

    let api_state = ApiState::new(repository, auth.clone(), config.secure_cookies)
        .with_storage_settings(config.storage_settings())
        .with_freshness_max_age(config.collector_interval_seconds.saturating_mul(3))
        .with_collector_health(collector_health)
        .with_demo_mode(config.demo_mode)
        .with_connection_tester(Arc::new(RuntimeConnectionTester {
            auth: auth.clone(),
            deadline: std::time::Duration::from_secs(config.collector_deadline_seconds),
            session_gates: session_gates.clone(),
        }))
        // M1 serializes standalone tests. This bounds database sessions and also
        // prevents two reports for the same connection from racing each other.
        .with_connection_test_limit(1)
        .with_count_monitor_tester(Arc::new(RuntimeCountMonitorTester {
            auth: auth.clone(),
            session_gates: session_gates.clone(),
        }))
        .with_count_monitor_test_limit(1)
        .with_database_session_gates(session_gates);
    let app = router(api_state);
    let listener = TcpListener::bind(config.bind_address).await?;
    info!(
        api_url = %format!("http://{}", config.bind_address),
        demo_mode = config.demo_mode,
        "Blackbear node listening (API only)"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

fn snapshot_control_store(source: &Path, destination: &Path) -> Result<(), Box<dyn Error>> {
    snapshot_control_store_with_limit(source, destination, CONTROL_SNAPSHOT_MAX_BYTES)
}

fn snapshot_control_store_with_limit(
    source: &Path,
    destination: &Path,
    max_bytes: u64,
) -> Result<(), Box<dyn Error>> {
    use rusqlite::{Connection, OpenFlags, backup::Backup, backup::StepResult};

    let source_metadata = std::fs::symlink_metadata(source)?;
    if source_metadata.file_type().is_symlink() || !source_metadata.is_file() {
        return Err("control snapshot source must be a regular file, not a symlink".into());
    }
    if source_metadata.len() > max_bytes {
        return Err("control snapshot source exceeds the validation size limit".into());
    }
    if destination.exists() {
        return Err("control snapshot destination must not already exist".into());
    }

    let source_connection = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let page_count: i64 = source_connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    let page_size: i64 = source_connection.query_row("PRAGMA page_size", [], |row| row.get(0))?;
    let page_size = u64::try_from(page_size).map_err(|_| "invalid SQLite page size")?;
    let logical_bytes = u64::try_from(page_count)
        .ok()
        .and_then(|count| count.checked_mul(page_size))
        .ok_or("control snapshot logical size is invalid")?;
    if logical_bytes > max_bytes {
        return Err("control snapshot logical size exceeds the validation size limit".into());
    }
    let mut destination_connection = Connection::open(destination)?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(25);
    {
        let backup = Backup::new(&source_connection, &mut destination_connection)?;
        loop {
            if std::time::Instant::now() >= deadline {
                return Err("control snapshot exceeded the 25 second validation limit".into());
            }
            match backup.step(64)? {
                StepResult::Done => break,
                StepResult::More => std::thread::sleep(std::time::Duration::from_millis(5)),
                StepResult::Busy | StepResult::Locked => {
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
                _ => return Err("control snapshot returned an unknown step result".into()),
            }
            let progress_pages = u64::try_from(backup.progress().pagecount)
                .map_err(|_| "control snapshot page count is invalid")?;
            let progress_bytes = progress_pages
                .checked_mul(page_size)
                .ok_or("control snapshot size overflow")?;
            if progress_bytes > max_bytes {
                return Err("control snapshot grew beyond the validation size limit".into());
            }
        }
    }
    let snapshot_metadata = std::fs::symlink_metadata(destination)?;
    if !snapshot_metadata.is_file() || snapshot_metadata.len() > max_bytes {
        return Err("control snapshot output is invalid or exceeds the size limit".into());
    }
    let quick_check: String =
        destination_connection.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
    if quick_check != "ok" {
        return Err("control snapshot failed SQLite quick_check".into());
    }
    let foreign_key_failures: i64 = destination_connection.query_row(
        "SELECT COUNT(*) FROM pragma_foreign_key_check",
        [],
        |row| row.get(0),
    )?;
    if foreign_key_failures != 0 {
        return Err("control snapshot failed SQLite foreign_key_check".into());
    }
    Ok(())
}

// Fixed loopback HTTP only: no proxy, redirect, credentials, config, or storage access.
// Read only the status prefix so a response body cannot consume unbounded memory.
async fn healthcheck(address: SocketAddr) -> Result<(), Box<dyn Error>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let ready = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let mut stream = tokio::net::TcpStream::connect(address).await?;
        stream
            .write_all(
                b"GET /health/ready HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
            )
            .await?;
        let mut status = [0; 13];
        stream.read_exact(&mut status).await?;
        Ok::<_, std::io::Error>(&status == b"HTTP/1.1 200 " || &status == b"HTTP/1.0 200 ")
    })
    .await;
    if matches!(ready, Ok(Ok(true))) {
        Ok(())
    } else {
        Err("Blackbear is not ready".into())
    }
}

async fn run_database_scheduler(
    auth: AuthService,
    repository: Arc<dyn TelemetryRepository>,
    budget: CollectionBudget,
    policy: ObserverPolicy,
    collector_health: CollectorHealthRegistry,
    session_gates: DatabaseSessionGates,
) {
    let max_scheduled_jobs = budget.limits().max_concurrent_collections.max(1);
    let now = tokio::time::Instant::now();
    let now_utc = Utc::now();
    let persisted_health = match auth.list_collector_health().await {
        Ok(health) => health,
        Err(error) => {
            tracing::error!(%error, "collector stopped because safety checkpoints could not be restored");
            return;
        }
    };
    let mut target_states: HashMap<String, TargetObserverState> = persisted_health
        .iter()
        .map(|health| {
            let next_delay = health
                .next_attempt_at
                .and_then(|next| next.signed_duration_since(now_utc).to_std().ok())
                .unwrap_or_default();
            let interval = std::time::Duration::from_secs(
                health
                    .effective_interval_seconds
                    .unwrap_or(policy.base_interval.as_secs()),
            );
            let circuit_state = match health.circuit_state {
                CollectorCircuitState::Closed => safe_observer::CircuitState::Closed,
                CollectorCircuitState::Open => safe_observer::CircuitState::Open,
                CollectorCircuitState::HalfOpen => safe_observer::CircuitState::HalfOpen,
            };
            (
                health.scope.instance_id.clone(),
                TargetObserverState::restore(
                    now,
                    health.consecutive_failures,
                    interval,
                    next_delay,
                    circuit_state,
                    &policy,
                ),
            )
        })
        .collect();
    {
        let mut registry = collector_health.write().await;
        for health in persisted_health {
            registry.insert(health.scope.instance_id.clone(), health);
        }
    }
    loop {
        if let Err(error) = flush_collection_gap_journal(&auth, &repository).await {
            tracing::warn!(%error, "collection gap journal must drain before database work resumes");
            tokio::time::sleep(policy.base_interval.min(std::time::Duration::from_secs(5))).await;
            continue;
        }
        let connections = match auth.list_connections().await {
            Ok(connections) => connections,
            Err(error) => {
                tracing::warn!(%error, "could not load scheduled database targets");
                tokio::time::sleep(policy.base_interval).await;
                continue;
            }
        };
        let active_connection_ids: HashSet<_> = connections
            .iter()
            .filter(|connection| is_scheduled_connection(connection))
            .map(|connection| connection.id.clone())
            .collect();
        target_states.retain(|connection_id, _| active_connection_ids.contains(connection_id));
        collector_health
            .write()
            .await
            .retain(|connection_id, _| active_connection_ids.contains(connection_id));
        let mut jobs = JoinSet::new();
        let mut job_contexts = HashMap::new();
        for connection in connections.into_iter().filter(is_scheduled_connection) {
            let now = tokio::time::Instant::now();
            let target_state = target_states
                .entry(connection.id.clone())
                .or_insert_with(|| {
                    TargetObserverState::new_scheduled(now, &connection.id, &policy)
                });
            if !target_state.is_due(now) {
                continue;
            }
            if jobs.len() >= max_scheduled_jobs {
                if let Some(result) = jobs.join_next_with_id().await {
                    if !record_scheduled_result(
                        result,
                        &policy,
                        &mut target_states,
                        &collector_health,
                        &auth,
                        &mut job_contexts,
                    )
                    .await
                    {
                        return;
                    }
                }
            }
            let auth = auth.clone();
            let repository = Arc::clone(&repository);
            let budget = budget.clone();
            let permit = match session_gates.acquire(&connection.id).await {
                Ok(permit) => permit,
                Err(_) => return,
            };
            let connection = match auth.connection(connection.id.clone()).await {
                Ok(current) if is_scheduled_connection(&current) => current,
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(%error, "could not revalidate scheduled database target");
                    continue;
                }
            };
            let connection_id = connection.id.clone();
            let scope = connection_scope(&connection);
            let connector = connector_name(&connection.engine).to_owned();
            let started_at_utc = Utc::now();
            let context = ScheduledTaskContext {
                connection_id: connection_id.clone(),
                scope: scope.clone(),
                connector: connector.clone(),
                started_at: tokio::time::Instant::now(),
                started_at_utc,
            };
            let handle = jobs.spawn(async move {
                let _permit = permit;
                let started_at = tokio::time::Instant::now();
                let attempt = collect_database_target(&auth, repository, budget, connection).await;
                ScheduledCollectionResult {
                    connection_id,
                    scope,
                    connector,
                    attempt,
                    duration: started_at.elapsed(),
                    started_at_utc,
                }
            });
            job_contexts.insert(handle.id(), context);
        }
        while let Some(result) = jobs.join_next_with_id().await {
            if !record_scheduled_result(
                result,
                &policy,
                &mut target_states,
                &collector_health,
                &auth,
                &mut job_contexts,
            )
            .await
            {
                return;
            }
        }
        tokio::time::sleep(policy.base_interval.min(std::time::Duration::from_secs(5))).await;
    }
}

async fn run_custom_monitor_scheduler(
    auth: AuthService,
    repository: Arc<dyn TelemetryRepository>,
    session_gates: DatabaseSessionGates,
) {
    loop {
        let due = match auth.claim_due_custom_monitors(Utc::now(), 8).await {
            Ok(due) => due,
            Err(error) => {
                tracing::warn!(%error, "custom monitor scheduler could not claim due work");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }
        };
        for due_monitor in due {
            if let Err(error) =
                execute_scheduled_custom_monitor(&auth, &repository, &session_gates, due_monitor)
                    .await
            {
                tracing::warn!(reason = %error, "custom monitor run was not completed");
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

async fn execute_scheduled_custom_monitor(
    auth: &AuthService,
    repository: &Arc<dyn TelemetryRepository>,
    session_gates: &DatabaseSessionGates,
    due: DueCustomMonitor,
) -> Result<(), String> {
    let admission = match repository
        .reserve_collection(CUSTOM_MONITOR_MAX_BATCH_BYTES)
        .await
    {
        Ok(admission) => admission,
        Err(error) => {
            // Preserve the claimed occurrence. Once storage admission recovers,
            // the scheduler emits an explicit skipped gap without touching the DB.
            auth.mark_custom_monitor_run_blocked(
                due.monitor.id,
                due.run_id,
                "storage_backpressure".into(),
            )
            .await
            .map_err(|journal| journal.to_string())?;
            return Err(error.to_string());
        }
    };
    let connection = auth
        .connection(due.monitor.connection_id.clone())
        .await
        .map_err(|error| error.to_string())?;
    let started_at = Utc::now();
    let result_already_journaled = due.journal_state == "result";
    let run = if result_already_journaled {
        due.result
            .clone()
            .ok_or_else(|| "custom_monitor_result_journal_corrupt".to_owned())?
    } else if due.journal_state == "blocked" {
        let reason_code = due
            .blocked_reason
            .clone()
            .unwrap_or_else(|| "storage_backpressure".into());
        unavailable_scheduled_run(
            &due,
            connection_scope(&connection),
            started_at,
            Utc::now(),
            reason_code,
            false,
            CancellationState::NotRequired,
        )
    } else if due.journal_state == "started" {
        unavailable_scheduled_run(
            &due,
            connection_scope(&connection),
            started_at,
            Utc::now(),
            "collection_attempt_interrupted".into(),
            false,
            CancellationState::Unconfirmed,
        )
    } else if due.journal_state == "claimed" {
        let _session = session_gates
            .acquire(&connection.id)
            .await
            .map_err(|_| "database_session_admission_unavailable".to_owned())?;
        if !auth
            .mark_custom_monitor_run_started(
                due.monitor.id.clone(),
                due.run_id.clone(),
                due.monitor.schedule_generation,
            )
            .await
            .map_err(|error| error.to_string())?
        {
            return Ok(());
        }
        let execution = execute_custom_monitor_database(auth, &connection, &due)
            .await
            .and_then(|report| {
                if report
                    .measurement
                    .matches_definition(&due.monitor.definition)
                {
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
                    + chrono::Duration::seconds(due.monitor.interval_seconds as i64);
                let mut run = CustomMonitorRun {
                    schema_version: due.monitor.definition.run_schema_version(),
                    run_id: due.run_id.clone(),
                    run_kind: CustomMonitorRunKind::Scheduled,
                    monitor_id: due.monitor.id.clone(),
                    config_revision: due.monitor.revision,
                    schedule_generation: due.monitor.schedule_generation,
                    interval_seconds: due.monitor.interval_seconds,
                    scheduled_at: due.scheduled_at,
                    started_at,
                    completed_at,
                    source_as_of: Some(report.source_as_of),
                    fresh_until: Some(fresh_until),
                    window_start: report.window_start,
                    window_end: report.window_end,
                    scope: connection_scope(&connection),
                    template: due.monitor.definition.template(),
                    count: None,
                    measurement: Some(report.measurement),
                    availability: EvidenceAvailability::Available,
                    coverage: EvidenceCoverage::Complete,
                    reason_code: None,
                    threshold_state: ThresholdState::Unknown,
                    database_operation_duration_ms: Some(report.database_operation_duration_ms),
                    encoded_batch_bytes: None,
                    missed_intervals: due.missed_intervals,
                    source_epoch: Some(report.source_epoch),
                    cancellation_state: CancellationState::NotRequired,
                };
                run.threshold_state =
                    run.threshold_state_at(report.source_as_of, due.monitor.threshold.as_ref());
                run
            }
            Err(error) => unavailable_scheduled_run(
                &due,
                connection_scope(&connection),
                started_at,
                completed_at,
                error.reason_code,
                error.restricted,
                error.cancellation_state,
            ),
        }
    } else {
        return Err("custom_monitor_journal_state_invalid".into());
    };
    let current = auth
        .custom_monitor_run_is_current(
            due.monitor.id.clone(),
            due.run_id.clone(),
            due.monitor.schedule_generation,
        )
        .await
        .map_err(|error| error.to_string())?;
    if !current {
        return Ok(());
    }
    if !result_already_journaled
        && !auth
            .save_custom_monitor_run_result(run.clone())
            .await
            .map_err(|error| error.to_string())?
    {
        return Ok(());
    }
    let suspend_reason = custom_monitor_suspend_reason(&run).map(str::to_owned);
    repository
        .insert_custom_monitor_run_with_admission(admission, run)
        .await
        .map_err(|error| error.to_string())?;
    auth.complete_custom_monitor_run(
        due.monitor.id,
        due.run_id,
        due.monitor.schedule_generation,
        suspend_reason,
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

fn custom_monitor_suspend_reason(run: &CustomMonitorRun) -> Option<&'static str> {
    custom_monitor_suspend_reason_for(
        run.cancellation_state,
        run.availability,
        run.reason_code.as_deref(),
    )
}

fn custom_monitor_suspend_reason_for(
    cancellation_state: CancellationState,
    availability: EvidenceAvailability,
    reason_code: Option<&str>,
) -> Option<&'static str> {
    if cancellation_state == CancellationState::Unconfirmed {
        return Some("cancellation_unconfirmed");
    }
    if availability == EvidenceAvailability::Restricted {
        return Some("qualification_restricted");
    }
    match reason_code {
        Some(
            "source_identity_changed"
            | "source_object_missing"
            | "relation_kind_unsupported"
            | "row_security_unsupported"
            | "mssql_custom_monitor_variant_unsupported"
            | "row_versioned_snapshot_required"
            | "source_table_shape_unsupported"
            | "time_column_shape_unsupported"
            | "value_column_shape_unsupported"
            | "time_column_nullable_unsupported"
            | "time_column_type_unsupported"
            | "value_column_unsupported"
            | "sum_value_column_type_unsupported"
            | "sum_value_column_nullable_unsupported"
            | "status_column_type_unsupported"
            | "status_column_nullable_unsupported"
            | "count_window_exceeds_row_cap"
            | "sum_window_exceeds_row_cap"
            | "status_window_exceeds_row_cap"
            | "leading_time_index_missing"
            | "qualified_index_plan_unavailable"
            | "unsafe_plan_node"
            | "query_plan_too_large"
            | "plan_row_estimate_excessive"
            | "sum_plan_row_estimate_excessive"
            | "latest_record_index_plan_required"
            | "latest_record_timestamp_nonfinite"
            | "latest_record_timestamp_out_of_range"
            | "custom_monitor_measurement_definition_mismatch"
            | "large_sequential_scan_rejected",
        ) => Some("source_qualification_changed"),
        _ => None,
    }
}

fn unavailable_scheduled_run(
    due: &DueCustomMonitor,
    scope: DatabaseScope,
    started_at: chrono::DateTime<Utc>,
    completed_at: chrono::DateTime<Utc>,
    reason_code: String,
    restricted: bool,
    cancellation_state: CancellationState,
) -> CustomMonitorRun {
    CustomMonitorRun {
        schema_version: due.monitor.definition.run_schema_version(),
        run_id: due.run_id.clone(),
        run_kind: CustomMonitorRunKind::Scheduled,
        monitor_id: due.monitor.id.clone(),
        config_revision: due.monitor.revision,
        schedule_generation: due.monitor.schedule_generation,
        interval_seconds: due.monitor.interval_seconds,
        scheduled_at: due.scheduled_at,
        started_at,
        completed_at,
        source_as_of: None,
        fresh_until: None,
        window_start: None,
        window_end: None,
        scope,
        template: due.monitor.definition.template(),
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
        missed_intervals: due.missed_intervals,
        source_epoch: due.monitor.source_epoch.clone(),
        cancellation_state,
    }
}

async fn execute_custom_monitor_database(
    auth: &AuthService,
    connection: &ConnectionRecord,
    due: &DueCustomMonitor,
) -> Result<CountMonitorTestReport, CountMonitorTestError> {
    let password = auth
        .resolve_custom_monitor_secret(&due.credential)
        .map_err(|_| CountMonitorTestError {
            reason_code: "custom_monitor_secret_unavailable".into(),
            restricted: true,
            cancellation_state: CancellationState::NotRequired,
        })?;
    match connection.engine {
        DatabaseEngine::PostgreSql => {
            let tls_mode = PostgresTlsMode::parse(&connection.tls_mode).map_err(|_| {
                CountMonitorTestError {
                    reason_code: "custom_monitor_tls_mode_invalid".into(),
                    restricted: false,
                    cancellation_state: CancellationState::NotRequired,
                }
            })?;
            let connector = PostgresConnector::connect(
                connection_scope(connection),
                PostgresConnectionConfig {
                    host: connection.host.clone(),
                    port: connection.port,
                    database: connection.bootstrap_database.clone(),
                    username: due.credential.username.clone(),
                    password,
                    tls_mode,
                    connect_timeout: std::time::Duration::from_secs(5),
                },
            )
            .await
            .map_err(|_| custom_monitor_connection_error())?;
            execute_custom_monitor_with_connector(
                &connector,
                &due.monitor,
                due.monitor.source_epoch.as_deref(),
            )
            .await
        }
        DatabaseEngine::MicrosoftSqlServer => {
            let tls_mode =
                MssqlTlsMode::parse(&connection.tls_mode).map_err(|_| CountMonitorTestError {
                    reason_code: "custom_monitor_tls_mode_invalid".into(),
                    restricted: false,
                    cancellation_state: CancellationState::NotRequired,
                })?;
            let connector = MssqlConnector::connect(
                connection_scope(connection),
                MssqlConnectionConfig {
                    host: connection.host.clone(),
                    port: connection.port,
                    database: connection.bootstrap_database.clone(),
                    username: due.credential.username.clone(),
                    password,
                    tls_mode,
                    connect_timeout: std::time::Duration::from_secs(5),
                },
            )
            .await
            .map_err(|_| custom_monitor_connection_error())?;
            execute_mssql_custom_monitor_with_connector(
                &connector,
                &due.monitor,
                due.monitor.source_epoch.as_deref(),
            )
            .await
        }
        _ => Err(CountMonitorTestError {
            reason_code: "custom_monitor_engine_unsupported".into(),
            restricted: false,
            cancellation_state: CancellationState::NotRequired,
        }),
    }
}

fn custom_monitor_connection_error() -> CountMonitorTestError {
    CountMonitorTestError {
        reason_code: "custom_monitor_connection_failed".into(),
        restricted: false,
        cancellation_state: CancellationState::NotRequired,
    }
}

async fn execute_custom_monitor_with_connector(
    connector: &PostgresConnector,
    monitor: &CustomMonitorRecord,
    expected_source_epoch: Option<&str>,
) -> Result<CountMonitorTestReport, CountMonitorTestError> {
    match &monitor.definition {
        CustomMonitorDefinition::WindowedCount => {
            let execution = connector
                .execute_windowed_count(
                    &WindowedCountDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| count_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedCount {
                    count: execution.count,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::WindowedSum { value_column, unit } => {
            let execution = connector
                .execute_windowed_sum(
                    &WindowedSumDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        value_column: value_column.clone(),
                        unit: unit.clone(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| count_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedSum {
                    sum: execution.sum,
                    population_count: execution.population_count,
                    unit: execution.unit,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::LatestRecordAge => {
            let execution = connector
                .execute_latest_record_age(
                    &LatestRecordAgeDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| count_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: None,
                window_end: None,
                measurement: CustomMonitorMeasurement::LatestRecordAge {
                    latest_record_at: execution.latest_record_at,
                    age_seconds_at_source: execution.age_seconds_at_source,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::WindowedMissingRecords {
            expected_minimum_count,
        } => {
            let execution = connector
                .execute_windowed_missing_records(
                    &WindowedMissingRecordsDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        expected_minimum_count: *expected_minimum_count,
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| count_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedMissingRecords {
                    observed_count: execution.observed_count,
                    expected_minimum_count: execution.expected_minimum_count,
                    missing_count: execution.missing_count,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::WindowedStatusDistribution {
            status_column,
            categories,
        } => {
            let execution = connector
                .execute_windowed_status_distribution(
                    &WindowedStatusDistributionDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        status_column: status_column.clone(),
                        categories: categories
                            .iter()
                            .map(|category| StatusCategory {
                                id: category.id.clone(),
                                value: category.value.clone(),
                            })
                            .collect(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| count_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedStatusDistribution {
                    total_count: execution.total_count,
                    buckets: execution
                        .buckets
                        .into_iter()
                        .map(|bucket| blackbear_core_domain::StatusBucketMeasurement {
                            id: bucket.id,
                            count: bucket.count,
                        })
                        .collect(),
                    other_count: execution.other_count,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
    }
}

async fn execute_mssql_custom_monitor_with_connector(
    connector: &MssqlConnector<blackbear_connector_mssql::TdsMssqlProbe>,
    monitor: &CustomMonitorRecord,
    expected_source_epoch: Option<&str>,
) -> Result<CountMonitorTestReport, CountMonitorTestError> {
    match &monitor.definition {
        CustomMonitorDefinition::WindowedCount => {
            let execution = connector
                .execute_windowed_count(
                    &MssqlWindowedCountDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| mssql_custom_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedCount {
                    count: execution.count,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::WindowedSum { value_column, unit } => {
            let execution = connector
                .execute_windowed_sum(
                    &MssqlWindowedSumDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        value_column: value_column.clone(),
                        unit: unit.clone(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| mssql_custom_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedSum {
                    sum: execution.sum,
                    population_count: execution.population_count,
                    unit: execution.unit,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::LatestRecordAge => {
            let execution = connector
                .execute_latest_record_age(
                    &MssqlLatestRecordAgeDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| mssql_custom_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: None,
                window_end: None,
                measurement: CustomMonitorMeasurement::LatestRecordAge {
                    latest_record_at: execution.latest_record_at,
                    age_seconds_at_source: execution.age_seconds_at_source,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::WindowedMissingRecords {
            expected_minimum_count,
        } => {
            let execution = connector
                .execute_windowed_missing_records(
                    &MssqlWindowedMissingRecordsDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        expected_minimum_count: *expected_minimum_count,
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| mssql_custom_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedMissingRecords {
                    observed_count: execution.observed_count,
                    expected_minimum_count: execution.expected_minimum_count,
                    missing_count: execution.missing_count,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
        CustomMonitorDefinition::WindowedStatusDistribution {
            status_column,
            categories,
        } => {
            let execution = connector
                .execute_windowed_status_distribution(
                    &MssqlWindowedStatusDistributionDefinition {
                        monitor_id: monitor.id.clone(),
                        schema_name: monitor.schema_name.clone(),
                        table_name: monitor.table_name.clone(),
                        time_column: monitor.time_column.clone(),
                        status_column: status_column.clone(),
                        categories: categories
                            .iter()
                            .map(|category| MssqlStatusCategory {
                                id: category.id.clone(),
                                value: category.value.clone(),
                            })
                            .collect(),
                        interval_seconds: monitor.interval_seconds,
                    },
                    expected_source_epoch,
                )
                .await
                .map_err(|error| mssql_custom_monitor_test_error(&error))?;
            Ok(CountMonitorTestReport {
                source_as_of: execution.source_as_of,
                window_start: Some(execution.window_start),
                window_end: Some(execution.window_end),
                measurement: CustomMonitorMeasurement::WindowedStatusDistribution {
                    total_count: execution.total_count,
                    buckets: execution
                        .buckets
                        .into_iter()
                        .map(|bucket| blackbear_core_domain::StatusBucketMeasurement {
                            id: bucket.id,
                            count: bucket.count,
                        })
                        .collect(),
                    other_count: execution.other_count,
                },
                source_epoch: execution.binding.source_epoch,
                database_operation_duration_ms: execution.database_operation_duration_ms,
            })
        }
    }
}

fn is_scheduled_connection(connection: &ConnectionRecord) -> bool {
    matches!(
        connection.engine,
        DatabaseEngine::PostgreSql | DatabaseEngine::MicrosoftSqlServer
    ) && matches!(
        connection.status.as_str(),
        "enabled" | "connected" | "degraded" | "restricted" | "unsupported"
    )
}

async fn flush_collection_gap_journal(
    auth: &AuthService,
    repository: &Arc<dyn TelemetryRepository>,
) -> Result<(), String> {
    let gaps = auth
        .list_collection_gaps()
        .await
        .map_err(|error| error.to_string())?;
    for gap in gaps {
        let resource_id = gap.scope.instance_id.clone();
        let collection_id = gap.collection_id.clone();
        repository
            .insert_query_collection_evidence(gap)
            .await
            .map_err(|error| error.to_string())?;
        auth.delete_collection_gap(resource_id, collection_id)
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

struct ScheduledTaskContext {
    connection_id: String,
    scope: DatabaseScope,
    connector: String,
    started_at: tokio::time::Instant,
    started_at_utc: chrono::DateTime<Utc>,
}

struct ScheduledCollectionResult {
    connection_id: String,
    scope: DatabaseScope,
    connector: String,
    attempt: TargetCollectionAttempt,
    duration: std::time::Duration,
    started_at_utc: chrono::DateTime<Utc>,
}

async fn record_scheduled_result(
    result: Result<(tokio::task::Id, ScheduledCollectionResult), tokio::task::JoinError>,
    policy: &ObserverPolicy,
    target_states: &mut HashMap<String, TargetObserverState>,
    collector_health: &CollectorHealthRegistry,
    auth: &AuthService,
    job_contexts: &mut HashMap<tokio::task::Id, ScheduledTaskContext>,
) -> bool {
    let result = match result {
        Ok((task_id, result)) => {
            job_contexts.remove(&task_id);
            result
        }
        Err(error) => {
            let task_id = error.id();
            let Some(context) = job_contexts.remove(&task_id) else {
                tracing::warn!(%error, "unidentified database collection task was interrupted");
                return true;
            };
            tracing::warn!(connection_id = %context.connection_id, %error, "database collection task was interrupted");
            ScheduledCollectionResult {
                connection_id: context.connection_id,
                scope: context.scope,
                connector: context.connector,
                attempt: TargetCollectionAttempt {
                    succeeded: false,
                    collection_id: None,
                    attempt_class: CollectionAttemptClass::Failure,
                    reason_code: Some("collector_task_failed".into()),
                    evidence_availability: EvidenceAvailability::Unknown,
                    evidence_coverage: EvidenceCoverage::Skipped,
                    observation_count: None,
                    encoded_batch_bytes: None,
                    complete: None,
                    admission_wait_ms: 0,
                    pipeline_duration_ms: Some(
                        context
                            .started_at
                            .elapsed()
                            .as_millis()
                            .min(u128::from(u64::MAX)) as u64,
                    ),
                    database_operation_duration_ms: None,
                },
                duration: context.started_at.elapsed(),
                started_at_utc: context.started_at_utc,
            }
        }
    };
    {
        let now = tokio::time::Instant::now();
        let state = target_states
            .entry(result.connection_id.clone())
            .or_insert_with(|| TargetObserverState::new(now));
        state.record_attempt(
            now,
            &result.connection_id,
            AttemptResult {
                class: result.attempt.attempt_class,
                duration: result.duration,
            },
            policy,
        );
        let circuit_state = state.circuit_state(now, policy);
        let delay_seconds = state
            .next_attempt_at()
            .saturating_duration_since(now)
            .as_secs()
            .min(i64::MAX as u64);
        let next_attempt_at = Utc::now() + chrono::Duration::seconds(delay_seconds as i64);
        let status = if circuit_state == safe_observer::CircuitState::Open {
            "circuit_open"
        } else if !result.attempt.succeeded
            || result.attempt.evidence_availability != EvidenceAvailability::Available
            || result.attempt.evidence_coverage != EvidenceCoverage::Complete
        {
            "degraded"
        } else if result.duration >= policy.slow_collection_threshold {
            "backing_off"
        } else {
            "healthy"
        };
        let reason_code = if status == "backing_off" {
            Some("collector_slow".to_owned())
        } else {
            result.attempt.reason_code.clone()
        };
        let persisted_circuit_state = match circuit_state {
            safe_observer::CircuitState::Closed => CollectorCircuitState::Closed,
            safe_observer::CircuitState::Open => CollectorCircuitState::Open,
            safe_observer::CircuitState::HalfOpen => CollectorCircuitState::HalfOpen,
        };
        let completed_at = Utc::now();
        let health = CollectorTargetHealth {
            schema_version: 1,
            observed_at: Some(Utc::now()),
            scope: result.scope.clone(),
            connector: result.connector.clone(),
            status: status.into(),
            circuit_state: persisted_circuit_state.clone(),
            evidence_availability: result.attempt.evidence_availability,
            evidence_coverage: result.attempt.evidence_coverage.clone(),
            reason_code: reason_code.clone(),
            consecutive_failures: state.consecutive_failures(),
            last_duration_ms: Some(result.duration.as_millis().min(u128::from(u64::MAX)) as u64),
            last_observation_count: result.attempt.observation_count,
            last_batch_bytes: result.attempt.encoded_batch_bytes,
            last_collection_complete: result.attempt.complete,
            effective_interval_seconds: Some(state.effective_interval(policy).as_secs()),
            next_attempt_at: Some(next_attempt_at),
        };
        let run = CollectionRunEvidence {
            schema_version: 1,
            run_id: format!(
                "{}:{}:{}",
                result.connector,
                result.connection_id,
                result.started_at_utc.timestamp_micros()
            ),
            collection_id: result.attempt.collection_id,
            started_at: result.started_at_utc,
            completed_at,
            scope: result.scope,
            connector: result.connector,
            attempt_class: result.attempt.attempt_class,
            reason_code,
            attempt_duration_ms: result.duration.as_millis().min(u128::from(u64::MAX)) as u64,
            admission_wait_ms: result.attempt.admission_wait_ms,
            collection_pipeline_duration_ms: result.attempt.pipeline_duration_ms,
            database_operation_duration_ms: result.attempt.database_operation_duration_ms,
            observation_count: result.attempt.observation_count,
            encoded_batch_bytes: result.attempt.encoded_batch_bytes,
            collection_complete: result.attempt.complete,
            evidence_availability: result.attempt.evidence_availability,
            evidence_coverage: result.attempt.evidence_coverage,
            circuit_state: persisted_circuit_state,
            consecutive_failures: state.consecutive_failures(),
            effective_interval_seconds: state.effective_interval(policy).as_secs(),
            next_attempt_at,
            cancellation_state: if result.attempt.reason_code.as_deref()
                == Some("collector_timeout")
            {
                CancellationState::Unconfirmed
            } else {
                CancellationState::NotRequired
            },
        };
        if let Err(error) = commit_and_publish_collector_result(
            auth,
            collector_health,
            &result.connection_id,
            health,
            run,
        )
        .await
        {
            tracing::error!(connection_id = %result.connection_id, %error, "collector stopped because run evidence and safety checkpoint could not commit atomically");
            return false;
        }
        tracing::info!(
            connection_id = %result.connection_id,
            succeeded = result.attempt.succeeded,
            duration_ms = result.duration.as_millis(),
            consecutive_failures = state.consecutive_failures(),
            circuit_state = ?state.circuit_state(now, policy),
            next_interval_seconds = state.effective_interval(policy).as_secs(),
            "database collection safety state updated"
        );
    }
    true
}

async fn commit_and_publish_collector_result(
    auth: &AuthService,
    collector_health: &CollectorHealthRegistry,
    connection_id: &str,
    health: CollectorTargetHealth,
    run: CollectionRunEvidence,
) -> Result<(), blackbear_auth::AuthError> {
    if let Err(error) = auth.save_collector_result(health.clone(), run).await {
        // This commit failure stops the global scheduler. Clear all API-visible
        // checkpoints so no target is presented as healthy after collection stops.
        collector_health.write().await.clear();
        return Err(error);
    }
    collector_health
        .write()
        .await
        .insert(connection_id.to_owned(), health);
    Ok(())
}

async fn collect_database_target(
    auth: &AuthService,
    repository: Arc<dyn TelemetryRepository>,
    budget: CollectionBudget,
    connection: ConnectionRecord,
) -> TargetCollectionAttempt {
    let attempt_started = tokio::time::Instant::now();
    let connection_id = connection.id.clone();
    let failure_scope = connection_scope(&connection);
    let engine = connection.engine.clone();
    let connector_name = connector_name(&engine);
    let temporality = match engine {
        DatabaseEngine::MicrosoftSqlServer => MetricTemporality::Delta,
        _ => MetricTemporality::Cumulative,
    };
    let attempt_deadline = budget.limits().max_collection_duration;
    let planned_at = Utc::now();
    let planned_collection_id = format!(
        "{}:{}:attempt:{}",
        connector_name,
        connection_id,
        planned_at.timestamp_micros()
    );
    let planned_gap = failed_collection_evidence(
        planned_collection_id.clone(),
        planned_at,
        failure_scope.clone(),
        connector_name,
        temporality.clone(),
        "collection_attempt_interrupted",
    );
    let journal_result = auth.save_collection_gap(planned_gap).await;
    let admission_started = tokio::time::Instant::now();
    let (result, failure_admission, admission_wait_ms, pipeline_duration_ms) = if let Err(error) =
        journal_result
    {
        (
            Err(format!("collection journal unavailable: {error}")),
            None,
            0,
            None,
        )
    } else {
        match repository
            .reserve_collection(budget.limits().max_batch_bytes)
            .await
        {
            Ok(admission) => {
                let admission_wait_ms = admission_started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64;
                let failure_admission = admission.clone_box();
                let pipeline_started = tokio::time::Instant::now();
                let result = match tokio::time::timeout(
                    attempt_deadline,
                    collect_database_target_inner(
                        auth.clone(),
                        Arc::clone(&repository),
                        budget,
                        connection,
                        admission,
                        planned_collection_id.clone(),
                    ),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => Err("database target attempt timed out".into()),
                };
                (
                    result,
                    Some(failure_admission),
                    admission_wait_ms,
                    Some(
                        pipeline_started
                            .elapsed()
                            .as_millis()
                            .min(u128::from(u64::MAX)) as u64,
                    ),
                )
            }
            Err(error) => (
                Err(error.to_string()),
                None,
                admission_started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX)) as u64,
                None,
            ),
        }
    };
    let status = match &result {
        Ok(outcome) if outcome.discovery.support == SupportState::Unsupported => "unsupported",
        Ok(outcome) => match outcome
            .discovery
            .capability(&CapabilityId::query_analytics())
            .map(|capability| &capability.state)
        {
            Some(CapabilityState::Available) => "connected",
            Some(CapabilityState::Restricted) => "restricted",
            Some(CapabilityState::Unsupported) => "unsupported",
            _ => "degraded",
        },
        Err(_) => "degraded",
    };
    if let Err(error) = &result {
        tracing::warn!(connection_id = %connection_id, connector = connector_name, reason = %error, "database collection did not complete");
        let failure_reason = collection_failure_reason(error);
        let failed_evidence = failed_collection_evidence(
            planned_collection_id.clone(),
            Utc::now(),
            failure_scope,
            connector_name,
            temporality,
            failure_reason,
        );
        if let Err(journal_error) = auth.save_collection_gap(failed_evidence.clone()).await {
            tracing::warn!(connection_id = %connection_id, %journal_error, "could not finalize failed collection journal evidence");
        }
        let store_result = if let Some(admission) = failure_admission {
            repository
                .insert_query_collection_with_admission(admission, failed_evidence, Vec::new())
                .await
        } else {
            repository
                .insert_query_collection_evidence(failed_evidence)
                .await
        };
        if let Err(store_error) = store_result {
            tracing::warn!(connection_id = %connection_id, %store_error, "could not persist failed collection evidence");
        } else if let Err(delete_error) = auth
            .delete_collection_gap(connection_id.clone(), planned_collection_id.clone())
            .await
        {
            tracing::warn!(connection_id = %connection_id, %delete_error, "failed collection journal cleanup is deferred");
        }
    } else if let Err(delete_error) = auth
        .delete_collection_gap(connection_id.clone(), planned_collection_id.clone())
        .await
    {
        tracing::warn!(connection_id = %connection_id, %delete_error, "successful collection journal cleanup is deferred");
    }
    if let Err(error) = auth
        .record_connection_check(connection_id, status.into())
        .await
    {
        tracing::warn!(connector = connector_name, %error, "could not persist database connection health");
    }
    match result {
        Ok(outcome) => {
            let capability = outcome
                .discovery
                .capability(&CapabilityId::query_analytics());
            let evidence_availability = match capability.map(|value| &value.state) {
                Some(CapabilityState::Available) => EvidenceAvailability::Available,
                Some(CapabilityState::Stale) => EvidenceAvailability::Stale,
                Some(CapabilityState::Restricted) => EvidenceAvailability::Restricted,
                Some(CapabilityState::Unavailable) => EvidenceAvailability::Unavailable,
                Some(CapabilityState::Unsupported) => EvidenceAvailability::Unsupported,
                Some(CapabilityState::Unknown) | None => EvidenceAvailability::Unknown,
            };
            let evidence_coverage = if !matches!(
                evidence_availability,
                EvidenceAvailability::Available | EvidenceAvailability::Stale
            ) {
                EvidenceCoverage::Skipped
            } else if outcome.complete {
                EvidenceCoverage::Complete
            } else {
                EvidenceCoverage::Partial
            };
            let reason_code = capability
                .and_then(|value| value.reason_code.clone())
                .or_else(|| (!outcome.complete).then_some("collection_partial".into()));
            TargetCollectionAttempt {
                succeeded: true,
                collection_id: Some(outcome.collection_id),
                attempt_class: match &evidence_availability {
                    EvidenceAvailability::Restricted => CollectionAttemptClass::Restricted,
                    EvidenceAvailability::Unsupported => CollectionAttemptClass::Unsupported,
                    EvidenceAvailability::Unavailable
                    | EvidenceAvailability::Unknown
                    | EvidenceAvailability::Stale => CollectionAttemptClass::TransientUnavailable,
                    EvidenceAvailability::Available if !outcome.complete => {
                        CollectionAttemptClass::ExpectedPartial
                    }
                    EvidenceAvailability::Available => CollectionAttemptClass::CompleteSuccess,
                },
                reason_code,
                evidence_availability,
                evidence_coverage,
                observation_count: Some(outcome.collected),
                encoded_batch_bytes: Some(outcome.encoded_batch_bytes),
                complete: Some(outcome.complete),
                admission_wait_ms,
                pipeline_duration_ms,
                database_operation_duration_ms: Some(outcome.database_operation_duration_ms),
            }
        }
        Err(error) => {
            let failure_reason = collection_failure_reason(&error);
            TargetCollectionAttempt {
                succeeded: false,
                collection_id: Some(planned_collection_id),
                attempt_class: if matches!(
                    failure_reason,
                    "storage_backpressure" | "collection_journal_unavailable"
                ) {
                    CollectionAttemptClass::StorageBackpressure
                } else {
                    CollectionAttemptClass::Failure
                },
                reason_code: Some(failure_reason.into()),
                evidence_availability: EvidenceAvailability::Unknown,
                evidence_coverage: EvidenceCoverage::Skipped,
                observation_count: None,
                encoded_batch_bytes: None,
                complete: None,
                admission_wait_ms,
                pipeline_duration_ms: pipeline_duration_ms.or_else(|| {
                    Some(
                        attempt_started
                            .elapsed()
                            .as_millis()
                            .min(u128::from(u64::MAX)) as u64,
                    )
                }),
                database_operation_duration_ms: None,
            }
        }
    }
}

struct TargetCollectionAttempt {
    succeeded: bool,
    collection_id: Option<String>,
    attempt_class: CollectionAttemptClass,
    reason_code: Option<String>,
    evidence_availability: EvidenceAvailability,
    evidence_coverage: EvidenceCoverage,
    observation_count: Option<usize>,
    encoded_batch_bytes: Option<usize>,
    complete: Option<bool>,
    admission_wait_ms: u64,
    pipeline_duration_ms: Option<u64>,
    database_operation_duration_ms: Option<u64>,
}

fn failed_collection_evidence(
    collection_id: String,
    collected_at: chrono::DateTime<Utc>,
    scope: DatabaseScope,
    connector: &str,
    temporality: MetricTemporality,
    reason_code: &str,
) -> QueryCollectionEvidence {
    QueryCollectionEvidence {
        collection_id,
        collected_at,
        scope,
        connector: connector.into(),
        engine_version: String::new(),
        engine_variant: None,
        engine_edition: None,
        support_state: "unknown".into(),
        discovery_schema_version: DISCOVERY_SCHEMA_VERSION,
        capabilities: vec![CapabilityEvidence {
            capability: CapabilityId::query_analytics().0,
            state: "unknown".into(),
            reason_code: Some(reason_code.into()),
            evidence_source: Some("blackbear.node.scheduler".into()),
        }],
        source_epoch: None,
        temporality,
        availability: EvidenceAvailability::Unknown,
        coverage: EvidenceCoverage::Skipped,
        reason_code: Some(reason_code.into()),
        observation_count: 0,
    }
}

fn collection_failure_reason(error: &str) -> &'static str {
    let normalized = error.to_ascii_lowercase();
    if normalized.contains("timed out") || normalized.contains("timeout") {
        "collector_timeout"
    } else if normalized.contains("collection journal") {
        "collection_journal_unavailable"
    } else if normalized.contains("outbox") || normalized.contains("storage backpressure") {
        "storage_backpressure"
    } else if normalized.contains("invalid total duration")
        || normalized.contains("non-finite")
        || normalized.contains("negative counter")
    {
        "invalid_source_evidence"
    } else if normalized.contains("secret") || normalized.contains("environment variable") {
        "secret_unavailable"
    } else if normalized.contains("overloaded") || normalized.contains("budget exhausted") {
        "collector_overloaded"
    } else if normalized.contains("scope")
        || normalized.contains("byte budget")
        || normalized.contains("observation")
    {
        "collector_admission_rejected"
    } else if normalized.contains("connection") || normalized.contains("connect") {
        "connection_failed"
    } else {
        "collection_failed"
    }
}

fn connection_scope(connection: &ConnectionRecord) -> DatabaseScope {
    DatabaseScope {
        project_id: connection.project_id.clone(),
        environment: connection.environment.clone(),
        engine: connection.engine.clone(),
        // Telemetry identity uses the immutable control-plane resource ID. The mutable display
        // label remains on ConnectionRecord and must never be an isolation/storage key.
        instance_id: connection.id.clone(),
        database_name: connection.bootstrap_database.clone(),
    }
}

async fn collect_database_target_inner(
    auth: AuthService,
    repository: Arc<dyn TelemetryRepository>,
    budget: CollectionBudget,
    connection: ConnectionRecord,
    admission: CollectionAdmissionPermit,
    collection_id: String,
) -> Result<CollectionOutcome, String> {
    let connector = connect_database_target(&auth, &connection).await?;
    CollectionPipeline::with_budget(connector, repository, budget)
        .collect_once_with_admission_and_id(admission, Some(collection_id))
        .await
        .map_err(|error| error.to_string())
}

async fn connect_database_target(
    auth: &AuthService,
    connection: &ConnectionRecord,
) -> Result<Arc<dyn Connector>, String> {
    let password = auth
        .resolve_connection_secret(connection)
        .map_err(|_| "database credential is unavailable".to_owned())?;
    let scope = connection_scope(connection);
    match connection.engine {
        DatabaseEngine::PostgreSql => {
            let tls_mode =
                PostgresTlsMode::parse(&connection.tls_mode).map_err(|error| error.to_string())?;
            Ok(Arc::new(
                PostgresConnector::connect(
                    scope,
                    PostgresConnectionConfig {
                        host: connection.host.clone(),
                        port: connection.port,
                        database: connection.bootstrap_database.clone(),
                        username: connection.username.clone(),
                        password,
                        tls_mode,
                        connect_timeout: std::time::Duration::from_secs(10),
                    },
                )
                .await
                .map_err(|error| error.to_string())?,
            ))
        }
        DatabaseEngine::MicrosoftSqlServer => {
            let tls_mode =
                MssqlTlsMode::parse(&connection.tls_mode).map_err(|error| error.to_string())?;
            Ok(Arc::new(
                MssqlConnector::connect(
                    scope,
                    MssqlConnectionConfig {
                        host: connection.host.clone(),
                        port: connection.port,
                        database: connection.bootstrap_database.clone(),
                        username: connection.username.clone(),
                        password,
                        tls_mode,
                        connect_timeout: std::time::Duration::from_secs(10),
                    },
                )
                .await
                .map_err(|error| error.to_string())?,
            ))
        }
        _ => Err("database engine is not enabled for connection testing or collection".into()),
    }
}

struct RuntimeConnectionTester {
    auth: AuthService,
    deadline: std::time::Duration,
    session_gates: DatabaseSessionGates,
}

struct RuntimeCountMonitorTester {
    auth: AuthService,
    session_gates: DatabaseSessionGates,
}

#[async_trait]
impl CountMonitorTester for RuntimeCountMonitorTester {
    async fn test(
        &self,
        connection: ConnectionRecord,
        monitor: CustomMonitorRecord,
        credential: CustomMonitorCredentialRecord,
        test_generation: i64,
    ) -> Result<CountMonitorTestReport, CountMonitorTestError> {
        let _session = self
            .session_gates
            .acquire(&connection.id)
            .await
            .map_err(|_| CountMonitorTestError {
                reason_code: "database_session_admission_unavailable".into(),
                restricted: false,
                cancellation_state: CancellationState::NotRequired,
            })?;
        if !self
            .auth
            .custom_monitor_test_is_current(
                monitor.id.clone(),
                test_generation,
                monitor.revision,
                monitor.schedule_generation,
            )
            .await
            .map_err(|_| CountMonitorTestError {
                reason_code: "custom_monitor_state_unavailable".into(),
                restricted: false,
                cancellation_state: CancellationState::NotRequired,
            })?
        {
            return Err(CountMonitorTestError {
                reason_code: "custom_monitor_test_superseded_by_state_change".into(),
                restricted: false,
                cancellation_state: CancellationState::NotRequired,
            });
        }
        let password = self
            .auth
            .resolve_custom_monitor_secret(&credential)
            .map_err(|_| CountMonitorTestError {
                reason_code: "custom_monitor_secret_unavailable".into(),
                restricted: true,
                cancellation_state: CancellationState::NotRequired,
            })?;
        match connection.engine {
            DatabaseEngine::PostgreSql => {
                let tls_mode = PostgresTlsMode::parse(&connection.tls_mode).map_err(|_| {
                    CountMonitorTestError {
                        reason_code: "custom_monitor_tls_mode_invalid".into(),
                        restricted: false,
                        cancellation_state: CancellationState::NotRequired,
                    }
                })?;
                let connector = PostgresConnector::connect(
                    connection_scope(&connection),
                    PostgresConnectionConfig {
                        host: connection.host.clone(),
                        port: connection.port,
                        database: connection.bootstrap_database.clone(),
                        username: credential.username,
                        password,
                        tls_mode,
                        connect_timeout: std::time::Duration::from_secs(5),
                    },
                )
                .await
                .map_err(|_| custom_monitor_connection_error())?;
                execute_custom_monitor_with_connector(&connector, &monitor, None).await
            }
            DatabaseEngine::MicrosoftSqlServer => {
                let tls_mode = MssqlTlsMode::parse(&connection.tls_mode).map_err(|_| {
                    CountMonitorTestError {
                        reason_code: "custom_monitor_tls_mode_invalid".into(),
                        restricted: false,
                        cancellation_state: CancellationState::NotRequired,
                    }
                })?;
                let connector = MssqlConnector::connect(
                    connection_scope(&connection),
                    MssqlConnectionConfig {
                        host: connection.host.clone(),
                        port: connection.port,
                        database: connection.bootstrap_database.clone(),
                        username: credential.username,
                        password,
                        tls_mode,
                        connect_timeout: std::time::Duration::from_secs(5),
                    },
                )
                .await
                .map_err(|_| custom_monitor_connection_error())?;
                execute_mssql_custom_monitor_with_connector(&connector, &monitor, None).await
            }
            _ => Err(CountMonitorTestError {
                reason_code: "custom_monitor_engine_unsupported".into(),
                restricted: false,
                cancellation_state: CancellationState::NotRequired,
            }),
        }
    }
}

fn count_monitor_test_error(error: &CountMonitorError) -> CountMonitorTestError {
    CountMonitorTestError {
        reason_code: error.reason_code().into(),
        restricted: error.is_restricted(),
        cancellation_state: if matches!(error, CountMonitorError::Timeout) {
            CancellationState::Unconfirmed
        } else {
            CancellationState::NotRequired
        },
    }
}

fn mssql_custom_monitor_test_error(error: &MssqlCustomMonitorError) -> CountMonitorTestError {
    CountMonitorTestError {
        reason_code: error.reason_code().into(),
        restricted: error.is_restricted(),
        cancellation_state: if matches!(error, MssqlCustomMonitorError::Timeout) {
            CancellationState::Unconfirmed
        } else {
            CancellationState::NotRequired
        },
    }
}

#[async_trait]
impl ConnectionTester for RuntimeConnectionTester {
    async fn test(
        &self,
        connection: ConnectionRecord,
        test_generation: i64,
    ) -> Result<ConnectionTestReport, String> {
        let _session = self
            .session_gates
            .acquire(&connection.id)
            .await
            .map_err(|_| "database session admission is unavailable".to_owned())?;
        if !self
            .auth
            .connection_test_is_current(connection.id.clone(), test_generation)
            .await
            .map_err(|_| "connection state could not be revalidated".to_owned())?
        {
            return Err("connection test was superseded by a state change".into());
        }
        let started = tokio::time::Instant::now();
        let report = tokio::time::timeout(self.deadline, async {
            let connector = connect_database_target(&self.auth, &connection).await?;
            connector
                .discover()
                .await
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(|_| "connection test timed out".to_owned())??;
        Ok(ConnectionTestReport {
            tested_at: Utc::now(),
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            engine_version: report.identity.version.display,
            engine_variant: report.identity.variant,
            engine_edition: report.identity.edition,
            support_state: support_state_name(&report.support).into(),
            capabilities: report
                .capabilities
                .into_iter()
                .map(|capability| ConnectionCapabilityReport {
                    capability: capability.capability.0,
                    state: capability_state_name(&capability.state).into(),
                    reason_code: capability.reason_code,
                })
                .collect(),
        })
    }
}

fn support_state_name(state: &SupportState) -> &'static str {
    match state {
        SupportState::Supported => "supported",
        SupportState::Preview => "preview",
        SupportState::Untested => "untested",
        SupportState::Unsupported => "unsupported",
    }
}

fn capability_state_name(state: &CapabilityState) -> &'static str {
    match state {
        CapabilityState::Available => "available",
        CapabilityState::Restricted => "restricted",
        CapabilityState::Unavailable => "unavailable",
        CapabilityState::Unsupported => "unsupported",
        CapabilityState::Stale => "stale",
        CapabilityState::Unknown => "unknown",
    }
}

fn connector_name(engine: &DatabaseEngine) -> &'static str {
    match engine {
        DatabaseEngine::PostgreSql => "postgresql",
        DatabaseEngine::MicrosoftSqlServer => "mssql",
        DatabaseEngine::ClickHouse => "clickhouse",
    }
}

async fn telemetry_repository(
    config: &Config,
) -> Result<Arc<dyn TelemetryRepository>, Box<dyn Error>> {
    if config.telemetry_mode == "memory" {
        info!("using in-memory telemetry repository");
        return Ok(Arc::new(InMemoryTelemetryRepository::default()));
    }
    if config.telemetry_mode != "clickhouse" {
        return Err(format!("unsupported telemetry mode: {}", config.telemetry_mode).into());
    }

    let mut clickhouse =
        ClickHouseTelemetryRepository::new(&config.telemetry_url, &config.telemetry_database)?
            .with_detail_retention_days(config.detail_retention_days)?;
    if let Some(username) = &config.telemetry_username {
        let password = config.telemetry_password.as_ref().ok_or(
            "BLACKBEAR_TELEMETRY_PASSWORD is required when BLACKBEAR_TELEMETRY_USERNAME is set",
        )?;
        clickhouse = clickhouse.with_credentials(username, password)?;
    }
    if let Err(error) = clickhouse.initialize().await {
        defer_only_clickhouse_unavailability(error)?;
    }
    let outbox = Arc::new(DurableOutbox::open(OutboxConfig::new(
        &config.outbox_directory,
        config.outbox_max_bytes,
    ))?);
    let durable = Arc::new(durable_repository::DurableTelemetryRepository::new(
        Arc::new(clickhouse),
        outbox,
    ));
    match durable.replay_ready().await {
        Ok(replayed) if replayed > 0 => info!(replayed, "replayed durable telemetry batches"),
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(%error, "could not replay durable telemetry batches at startup")
        }
    }
    let replay_repository = Arc::clone(&durable);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interval.tick().await;
        loop {
            interval.tick().await;
            if let Err(error) = replay_repository.replay_ready().await {
                tracing::warn!(%error, "periodic telemetry replay is deferred");
            }
        }
    });
    Ok(durable)
}

fn defer_only_clickhouse_unavailability(error: StoreError) -> Result<(), StoreError> {
    match error {
        StoreError::Unavailable(error) => {
            tracing::warn!(%error, "ClickHouse is unavailable during startup; writes will remain in the durable outbox");
            Ok(())
        }
        error @ StoreError::IncompatibleSchema(_) => Err(error),
    }
}

fn demo_monitoring() -> Vec<MonitoringSample> {
    let now = Utc::now();
    let profiles = [
        (
            DatabaseScope {
                project_id: "commerce-platform".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "demo-primary".into(),
                database_name: "blackbear_demo".into(),
            },
            78.0,
            64.0,
            87,
            3,
            1_250.0,
            98.7,
            0.4,
            9_600.0,
            2_900_000.0,
            6_800_000.0,
            2_600.0,
            540.0,
        ),
        (
            DatabaseScope {
                project_id: "data-platform".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "demo-reporting".into(),
                database_name: "analytics".into(),
            },
            52.0,
            71.0,
            34,
            0,
            410.0,
            99.1,
            4.8,
            3_900.0,
            8_400_000.0,
            14_200_000.0,
            1_900.0,
            420.0,
        ),
        (
            DatabaseScope {
                project_id: "commerce-platform".into(),
                environment: "staging".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "demo-primary".into(),
                database_name: "blackbear_demo".into(),
            },
            31.0,
            46.0,
            12,
            0,
            95.0,
            97.8,
            0.0,
            1_250.0,
            620_000.0,
            1_100_000.0,
            980.0,
            230.0,
        ),
        (
            DatabaseScope {
                project_id: "business-systems".into(),
                environment: "production".into(),
                engine: DatabaseEngine::MicrosoftSqlServer,
                instance_id: "demo-sqlserver".into(),
                database_name: "erp".into(),
            },
            86.0,
            73.0,
            116,
            2,
            780.0,
            96.4,
            0.0,
            11_800.0,
            4_700_000.0,
            9_600_000.0,
            3_100.0,
            710.0,
        ),
        (
            DatabaseScope {
                project_id: "data-platform".into(),
                environment: "production".into(),
                engine: DatabaseEngine::ClickHouse,
                instance_id: "demo-clickhouse".into(),
                database_name: "analytics".into(),
            },
            72.0,
            68.0,
            24,
            0,
            3_400.0,
            94.8,
            1.2,
            7_400.0,
            18_600_000.0,
            42_800_000.0,
            3_200.0,
            640.0,
        ),
    ];
    let trend = [
        0.68, 0.72, 0.70, 0.77, 0.82, 0.79, 0.88, 0.84, 0.92, 0.89, 0.95, 1.0,
    ];
    let mut samples = Vec::with_capacity(profiles.len() * trend.len());

    for (
        scope,
        cpu,
        memory,
        sessions,
        blocked,
        ops,
        cache_hit,
        lag,
        db_time,
        database_ingress,
        database_egress,
        telemetry_raw,
        telemetry_egress,
    ) in profiles
    {
        for (index, factor) in trend.iter().enumerate() {
            samples.push(MonitoringSample {
                captured_at: now - Duration::minutes(((trend.len() - 1 - index) * 5) as i64),
                scope: scope.clone(),
                cpu_percent: cpu * factor,
                memory_percent: memory * (0.92 + factor * 0.08),
                active_sessions: ((sessions as f64) * factor) as u32,
                blocked_sessions: if index >= 9 { blocked } else { 0 },
                operations_per_second: ops * factor,
                database_ingress_bytes_per_second: database_ingress * factor,
                database_egress_bytes_per_second: database_egress * factor,
                telemetry_raw_bytes_per_second: telemetry_raw * factor,
                telemetry_egress_bytes_per_second: telemetry_egress * factor,
                cache_hit_percent: cache_hit,
                replication_lag_seconds: lag * factor,
                database_time_ms: db_time * factor,
                cpu_wait_ms: db_time * factor * 0.23,
                io_wait_ms: db_time * factor * 0.34,
                lock_wait_ms: db_time * factor * if blocked > 0 { 0.31 } else { 0.05 },
                network_wait_ms: db_time * factor * 0.08,
            });
        }
    }
    samples
}

fn demo_sessions() -> Vec<DatabaseSession> {
    let observed_at = Utc::now();
    let production = DatabaseScope {
        project_id: "commerce-platform".into(),
        environment: "production".into(),
        engine: DatabaseEngine::PostgreSql,
        instance_id: "demo-primary".into(),
        database_name: "blackbear_demo".into(),
    };
    vec![
        DatabaseSession {
            observed_at,
            scope: production.clone(),
            session_id: "8421".into(),
            database_user: "checkout_app".into(),
            application: "checkout-api".into(),
            state: "blocked".into(),
            duration_ms: 128_400,
            wait_event: Some("transactionid".into()),
            query_summary: "update orders set status = ? where id = ?".into(),
        },
        DatabaseSession {
            observed_at,
            scope: production.clone(),
            session_id: "8397".into(),
            database_user: "worker".into(),
            application: "fulfillment-worker".into(),
            state: "active".into(),
            duration_ms: 132_900,
            wait_event: Some("clientread".into()),
            query_summary: "select * from inventory where sku = ? for update".into(),
        },
        DatabaseSession {
            observed_at,
            scope: production,
            session_id: "8460".into(),
            database_user: "checkout_app".into(),
            application: "checkout-api".into(),
            state: "blocked".into(),
            duration_ms: 64_200,
            wait_event: Some("tuple".into()),
            query_summary: "update shipments set status = ? where id = ?".into(),
        },
        DatabaseSession {
            observed_at,
            scope: DatabaseScope {
                project_id: "data-platform".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "demo-reporting".into(),
                database_name: "analytics".into(),
            },
            session_id: "4112".into(),
            database_user: "bi_reader".into(),
            application: "reporting".into(),
            state: "active".into(),
            duration_ms: 18_400,
            wait_event: Some("datafileread".into()),
            query_summary: "select date_trunc(?, created_at), sum(total) from orders".into(),
        },
        DatabaseSession {
            observed_at,
            scope: DatabaseScope {
                project_id: "commerce-platform".into(),
                environment: "staging".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "demo-primary".into(),
                database_name: "blackbear_demo".into(),
            },
            session_id: "2018".into(),
            database_user: "test_runner".into(),
            application: "integration-tests".into(),
            state: "active".into(),
            duration_ms: 2_100,
            wait_event: None,
            query_summary: "insert into test_events values (?, ?)".into(),
        },
        DatabaseSession {
            observed_at,
            scope: DatabaseScope {
                project_id: "business-systems".into(),
                environment: "production".into(),
                engine: DatabaseEngine::MicrosoftSqlServer,
                instance_id: "demo-sqlserver".into(),
                database_name: "erp".into(),
            },
            session_id: "SQL-73".into(),
            database_user: "erp_app".into(),
            application: "ERP API".into(),
            state: "blocked".into(),
            duration_ms: 94_800,
            wait_event: Some("LCK_M_X".into()),
            query_summary: "update dbo.invoices set status = ? where invoice_id = ?".into(),
        },
        DatabaseSession {
            observed_at,
            scope: DatabaseScope {
                project_id: "business-systems".into(),
                environment: "production".into(),
                engine: DatabaseEngine::MicrosoftSqlServer,
                instance_id: "demo-sqlserver".into(),
                database_name: "erp".into(),
            },
            session_id: "SQL-68".into(),
            database_user: "report_reader".into(),
            application: "Power BI".into(),
            state: "active".into(),
            duration_ms: 41_200,
            wait_event: Some("PAGEIOLATCH_SH".into()),
            query_summary: "select top (?) * from dbo.invoice_lines order by created_at desc"
                .into(),
        },
        DatabaseSession {
            observed_at,
            scope: DatabaseScope {
                project_id: "data-platform".into(),
                environment: "production".into(),
                engine: DatabaseEngine::ClickHouse,
                instance_id: "demo-clickhouse".into(),
                database_name: "analytics".into(),
            },
            session_id: "ch-query-9f2a".into(),
            database_user: "analytics_reader".into(),
            application: "event-dashboard".into(),
            state: "active".into(),
            duration_ms: 22_800,
            wait_event: Some("ReadFromMergeTree".into()),
            query_summary:
                "select event_date, count() from events where event_date >= ? group by event_date"
                    .into(),
        },
        DatabaseSession {
            observed_at,
            scope: DatabaseScope {
                project_id: "data-platform".into(),
                environment: "production".into(),
                engine: DatabaseEngine::ClickHouse,
                instance_id: "demo-clickhouse".into(),
                database_name: "analytics".into(),
            },
            session_id: "ch-merge-41".into(),
            database_user: "default".into(),
            application: "background-merge".into(),
            state: "active".into(),
            duration_ms: 8_600,
            wait_event: Some("BackgroundMergesAndMutationsPoolTask".into()),
            query_summary: "merge parts for analytics.events".into(),
        },
    ]
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

async fn shutdown_signal() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::warn!(%error, "failed to install shutdown signal handler");
    }
}

struct Config {
    bind_address: SocketAddr,
    control_database_path: PathBuf,
    outbox_directory: PathBuf,
    export_directory: PathBuf,
    telemetry_mode: String,
    telemetry_url: String,
    telemetry_database: String,
    telemetry_username: Option<String>,
    telemetry_password: Option<String>,
    detail_retention_days: u32,
    rollup_retention_days: u32,
    outbox_max_bytes: u64,
    resource_profile: String,
    collector_max_concurrent: usize,
    collector_max_cpu_jobs: usize,
    collector_max_observations: usize,
    collector_max_sql_bytes: usize,
    collector_max_batch_bytes: usize,
    collector_deadline_seconds: u64,
    collector_interval_seconds: u64,
    collector_max_interval_seconds: u64,
    collector_slow_threshold_seconds: u64,
    collector_failure_threshold: u32,
    collector_circuit_open_seconds: u64,
    demo_mode: bool,
    secure_cookies: bool,
    credential_keyring: Option<CredentialKeyring>,
}

#[derive(Default, Deserialize)]
struct FileConfig {
    server: Option<ServerConfig>,
    storage: Option<StorageConfig>,
    runtime: Option<RuntimeConfig>,
}

#[derive(Default, Deserialize)]
struct ServerConfig {
    bind_address: Option<String>,
    demo_mode: Option<bool>,
    secure_cookies: Option<bool>,
}

#[derive(Default, Deserialize)]
struct StorageConfig {
    control_database: Option<PathBuf>,
    outbox_directory: Option<PathBuf>,
    export_directory: Option<PathBuf>,
    telemetry_mode: Option<String>,
    telemetry_url: Option<String>,
    telemetry_database: Option<String>,
    detail_retention_days: Option<u32>,
    rollup_retention_days: Option<u32>,
    outbox_max_bytes: Option<u64>,
}

#[derive(Default, Deserialize)]
struct RuntimeConfig {
    resource_profile: Option<String>,
    collector_max_concurrent: Option<usize>,
    collector_max_cpu_jobs: Option<usize>,
    collector_max_observations: Option<usize>,
    collector_max_sql_bytes: Option<usize>,
    collector_max_batch_bytes: Option<usize>,
    collector_deadline_seconds: Option<u64>,
    collector_interval_seconds: Option<u64>,
    collector_max_interval_seconds: Option<u64>,
    collector_slow_threshold_seconds: Option<u64>,
    collector_failure_threshold: Option<u32>,
    collector_circuit_open_seconds: Option<u64>,
}

impl Config {
    fn from_env() -> Result<Self, Box<dyn Error>> {
        let file = load_file_config()?;
        let server = file.server.unwrap_or_default();
        let storage = file.storage.unwrap_or_default();
        let runtime = file.runtime.unwrap_or_default();
        let bind_address = std::env::var("BLACKBEAR_BIND_ADDRESS")
            .ok()
            .or(server.bind_address)
            .unwrap_or_else(|| "127.0.0.1:3000".into())
            .parse()?;
        let demo_mode = std::env::var("BLACKBEAR_DEMO")
            .ok()
            .map(|value| parse_bool(&value))
            .or(server.demo_mode)
            .unwrap_or(false);
        let control_database_path = std::env::var("BLACKBEAR_CONTROL_DATABASE")
            .map(PathBuf::from)
            .ok()
            .or(storage.control_database)
            .unwrap_or_else(|| PathBuf::from("data/blackbear.db"));
        let secure_cookies = std::env::var("BLACKBEAR_SECURE_COOKIES")
            .ok()
            .map(|value| parse_bool(&value))
            .or(server.secure_cookies)
            .unwrap_or(false);
        let credential_keyring = if demo_mode
            || (std::env::var_os("BLACKBEAR_CREDENTIAL_KEY_DIRECTORY").is_none()
                && std::env::var_os("BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID").is_none())
        {
            None
        } else {
            Some(load_credential_keyring()?)
        };
        let outbox_directory = env_path("BLACKBEAR_OUTBOX_DIRECTORY")
            .or(storage.outbox_directory)
            .unwrap_or_else(|| PathBuf::from("data/outbox"));
        let export_directory = env_path("BLACKBEAR_EXPORT_DIRECTORY")
            .or(storage.export_directory)
            .unwrap_or_else(|| PathBuf::from("data/exports"));
        let telemetry_url = std::env::var("BLACKBEAR_TELEMETRY_URL")
            .ok()
            .or(storage.telemetry_url)
            .unwrap_or_else(|| "http://127.0.0.1:8123".into());
        let telemetry_mode = std::env::var("BLACKBEAR_TELEMETRY_MODE")
            .ok()
            .or(storage.telemetry_mode)
            .unwrap_or_else(|| "memory".into())
            .trim()
            .to_ascii_lowercase();
        let telemetry_database = std::env::var("BLACKBEAR_TELEMETRY_DATABASE")
            .ok()
            .or(storage.telemetry_database)
            .unwrap_or_else(|| "blackbear".into());
        let telemetry_username = std::env::var("BLACKBEAR_TELEMETRY_USERNAME").ok();
        let telemetry_password = std::env::var("BLACKBEAR_TELEMETRY_PASSWORD").ok();
        let detail_retention_days = env_number("BLACKBEAR_DETAIL_RETENTION_DAYS")?
            .or(storage.detail_retention_days)
            .unwrap_or(14);
        let rollup_retention_days = env_number("BLACKBEAR_ROLLUP_RETENTION_DAYS")?
            .or(storage.rollup_retention_days)
            .unwrap_or(90);
        if detail_retention_days == 0 || detail_retention_days > 3_650 {
            return Err("detail_retention_days must be between 1 and 3650".into());
        }
        if rollup_retention_days == 0 || rollup_retention_days > 3_650 {
            return Err("rollup_retention_days must be between 1 and 3650".into());
        }
        if rollup_retention_days < detail_retention_days {
            return Err("rollup_retention_days must be at least detail_retention_days".into());
        }
        let outbox_max_bytes = env_number("BLACKBEAR_OUTBOX_MAX_BYTES")?
            .or(storage.outbox_max_bytes)
            .unwrap_or(5 * 1024 * 1024 * 1024);
        let resource_profile = std::env::var("BLACKBEAR_RESOURCE_PROFILE")
            .ok()
            .or(runtime.resource_profile)
            .unwrap_or_else(|| "standard".into())
            .trim()
            .to_ascii_lowercase();
        let defaults = profile_limits(&resource_profile)?;
        let collector_max_concurrent = positive(
            "collector_max_concurrent",
            env_number("BLACKBEAR_COLLECTOR_MAX_CONCURRENT")?
                .or(runtime.collector_max_concurrent)
                .unwrap_or(defaults.max_concurrent_collections),
        )?;
        let collector_max_cpu_jobs = positive(
            "collector_max_cpu_jobs",
            env_number("BLACKBEAR_COLLECTOR_MAX_CPU_JOBS")?
                .or(runtime.collector_max_cpu_jobs)
                .unwrap_or(defaults.max_cpu_jobs),
        )?;
        let collector_max_observations = positive(
            "collector_max_observations",
            env_number("BLACKBEAR_COLLECTOR_MAX_OBSERVATIONS")?
                .or(runtime.collector_max_observations)
                .unwrap_or(defaults.max_observations_per_collection),
        )?;
        let collector_max_sql_bytes = positive(
            "collector_max_sql_bytes",
            env_number("BLACKBEAR_COLLECTOR_MAX_SQL_BYTES")?
                .or(runtime.collector_max_sql_bytes)
                .unwrap_or(defaults.max_sql_bytes),
        )?;
        let collector_max_batch_bytes = positive(
            "collector_max_batch_bytes",
            env_number("BLACKBEAR_COLLECTOR_MAX_BATCH_BYTES")?
                .or(runtime.collector_max_batch_bytes)
                .unwrap_or(defaults.max_batch_bytes),
        )?;
        let collector_interval_seconds = env_number("BLACKBEAR_COLLECTOR_INTERVAL_SECONDS")?
            .or(runtime.collector_interval_seconds)
            .unwrap_or(60);
        if collector_interval_seconds == 0 {
            return Err("collector_interval_seconds must be greater than zero".into());
        }
        let collector_deadline_seconds = env_number("BLACKBEAR_COLLECTOR_DEADLINE_SECONDS")?
            .or(runtime.collector_deadline_seconds)
            .unwrap_or(15);
        let collector_max_interval_seconds =
            env_number("BLACKBEAR_COLLECTOR_MAX_INTERVAL_SECONDS")?
                .or(runtime.collector_max_interval_seconds)
                .unwrap_or(15 * 60);
        let collector_slow_threshold_seconds =
            env_number("BLACKBEAR_COLLECTOR_SLOW_THRESHOLD_SECONDS")?
                .or(runtime.collector_slow_threshold_seconds)
                .unwrap_or(12);
        let collector_failure_threshold = env_number("BLACKBEAR_COLLECTOR_FAILURE_THRESHOLD")?
            .or(runtime.collector_failure_threshold)
            .unwrap_or(3);
        let collector_circuit_open_seconds =
            env_number("BLACKBEAR_COLLECTOR_CIRCUIT_OPEN_SECONDS")?
                .or(runtime.collector_circuit_open_seconds)
                .unwrap_or(5 * 60);
        for (name, value) in [
            ("collector_deadline_seconds", collector_deadline_seconds),
            (
                "collector_max_interval_seconds",
                collector_max_interval_seconds,
            ),
            (
                "collector_slow_threshold_seconds",
                collector_slow_threshold_seconds,
            ),
            (
                "collector_circuit_open_seconds",
                collector_circuit_open_seconds,
            ),
        ] {
            if value == 0 {
                return Err(format!("{name} must be greater than zero").into());
            }
        }
        if collector_failure_threshold == 0 {
            return Err("collector_failure_threshold must be greater than zero".into());
        }
        if collector_deadline_seconds > 60 {
            return Err("collector_deadline_seconds must not exceed 60 seconds".into());
        }
        if collector_slow_threshold_seconds >= collector_deadline_seconds {
            return Err(
                "collector_slow_threshold_seconds must be lower than collector_deadline_seconds"
                    .into(),
            );
        }
        if collector_failure_threshold > 20 {
            return Err("collector_failure_threshold must not exceed 20".into());
        }
        if collector_max_interval_seconds < collector_interval_seconds {
            return Err(
                "collector_max_interval_seconds must be at least collector_interval_seconds".into(),
            );
        }
        if outbox_max_bytes
            < (collector_max_batch_bytes as u64)
                .saturating_mul(4)
                .saturating_add(4 * 1024)
        {
            return Err(
                "outbox_max_bytes must reserve the worst-case encoded size of one maximum collection batch"
                    .into(),
            );
        }
        match telemetry_mode.as_str() {
            "memory" => {}
            "clickhouse" => {
                let mut repository =
                    ClickHouseTelemetryRepository::new(&telemetry_url, &telemetry_database)?
                        .with_detail_retention_days(detail_retention_days)?;
                if let Some(username) = &telemetry_username {
                    let password = telemetry_password.as_ref().ok_or(
                        "BLACKBEAR_TELEMETRY_PASSWORD is required when BLACKBEAR_TELEMETRY_USERNAME is set",
                    )?;
                    repository = repository.with_credentials(username, password)?;
                }
                drop(repository);
            }
            other => return Err(format!("unsupported telemetry mode: {other}").into()),
        }

        Ok(Self {
            bind_address,
            control_database_path,
            outbox_directory,
            export_directory,
            telemetry_mode,
            telemetry_url,
            telemetry_database,
            telemetry_username,
            telemetry_password,
            detail_retention_days,
            rollup_retention_days,
            outbox_max_bytes,
            resource_profile,
            collector_max_concurrent,
            collector_max_cpu_jobs,
            collector_max_observations,
            collector_max_sql_bytes,
            collector_max_batch_bytes,
            collector_deadline_seconds,
            collector_interval_seconds,
            collector_max_interval_seconds,
            collector_slow_threshold_seconds,
            collector_failure_threshold,
            collector_circuit_open_seconds,
            demo_mode,
            secure_cookies,
            credential_keyring,
        })
    }

    fn storage_settings(&self) -> StorageSettings {
        StorageSettings {
            control_database: self.control_database_path.display().to_string(),
            outbox_directory: self.outbox_directory.display().to_string(),
            export_directory: self.export_directory.display().to_string(),
            telemetry_url: self.telemetry_url.clone(),
            telemetry_database: self.telemetry_database.clone(),
            detail_retention_days: self.detail_retention_days,
            rollup_retention_days: self.rollup_retention_days,
            rollups_active: false,
            outbox_max_bytes: self.outbox_max_bytes,
        }
    }

    fn collection_limits(&self) -> CollectionLimits {
        CollectionLimits {
            max_concurrent_collections: self.collector_max_concurrent,
            max_cpu_jobs: self.collector_max_cpu_jobs,
            max_observations_per_collection: self.collector_max_observations,
            max_sql_bytes: self.collector_max_sql_bytes,
            max_batch_bytes: self.collector_max_batch_bytes,
            max_collection_duration: std::time::Duration::from_secs(
                self.collector_deadline_seconds,
            ),
            query_text_policy: QueryTextPolicy::Omit,
        }
    }

    fn observer_policy(&self) -> ObserverPolicy {
        ObserverPolicy {
            base_interval: std::time::Duration::from_secs(self.collector_interval_seconds),
            max_interval: std::time::Duration::from_secs(self.collector_max_interval_seconds),
            slow_collection_threshold: std::time::Duration::from_secs(
                self.collector_slow_threshold_seconds,
            ),
            failure_threshold: self.collector_failure_threshold,
            circuit_open_duration: std::time::Duration::from_secs(
                self.collector_circuit_open_seconds,
            ),
        }
        .normalized()
    }
}

fn profile_limits(profile: &str) -> Result<CollectionLimits, Box<dyn Error>> {
    let detected_cpu = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1);
    match profile {
        "edge" => Ok(CollectionLimits {
            max_concurrent_collections: 1,
            max_cpu_jobs: 1,
            max_observations_per_collection: 1_000,
            max_sql_bytes: 16 * 1024,
            max_batch_bytes: 4 * 1024 * 1024,
            max_collection_duration: std::time::Duration::from_secs(15),
            query_text_policy: QueryTextPolicy::Omit,
        }),
        "standard" => Ok(CollectionLimits {
            max_concurrent_collections: detected_cpu.clamp(1, 2),
            max_cpu_jobs: detected_cpu.clamp(1, 2),
            max_observations_per_collection: 5_000,
            max_sql_bytes: 64 * 1024,
            max_batch_bytes: 16 * 1024 * 1024,
            max_collection_duration: std::time::Duration::from_secs(15),
            query_text_policy: QueryTextPolicy::Omit,
        }),
        "large" => Ok(CollectionLimits {
            max_concurrent_collections: detected_cpu.clamp(2, 8),
            max_cpu_jobs: detected_cpu.clamp(2, 8),
            max_observations_per_collection: 10_000,
            max_sql_bytes: 128 * 1024,
            max_batch_bytes: 64 * 1024 * 1024,
            max_collection_duration: std::time::Duration::from_secs(15),
            query_text_policy: QueryTextPolicy::Omit,
        }),
        other => Err(format!(
            "unsupported resource profile: {other}; expected edge, standard, or large"
        )
        .into()),
    }
}

fn load_credential_keyring() -> Result<CredentialKeyring, Box<dyn Error>> {
    let directory = std::env::var("BLACKBEAR_CREDENTIAL_KEY_DIRECTORY")
        .map(PathBuf::from)
        .map_err(|_| "BLACKBEAR_CREDENTIAL_KEY_DIRECTORY is required outside demo mode")?;
    let active_key_id = std::env::var("BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID")
        .map_err(|_| "BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID is required outside demo mode")?;
    let directory_metadata = std::fs::symlink_metadata(&directory)?;
    if !directory_metadata.is_dir() || directory_metadata.file_type().is_symlink() {
        return Err("credential key directory must be a real directory".into());
    }
    #[cfg(unix)]
    validate_credential_path_mode(&directory, &directory_metadata, true)?;
    let mut entries = std::fs::read_dir(&directory)?
        .take(5)
        .collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    if entries.is_empty() || entries.len() > 4 {
        return Err("credential keyring must contain between one and four key files".into());
    }
    let mut keys = Vec::with_capacity(entries.len());
    for entry in entries {
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path)?;
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            return Err("credential keyring may contain only regular files".into());
        }
        #[cfg(unix)]
        validate_credential_path_mode(&path, &metadata, false)?;
        if metadata.len() > 256 {
            return Err("credential key file exceeds the bounded size".into());
        }
        let key_id = path
            .file_stem()
            .and_then(|value| value.to_str())
            .filter(|_| path.extension().and_then(|value| value.to_str()) == Some("key"))
            .ok_or("credential key files must use the <key-id>.key naming format")?
            .to_owned();
        let mut encoded_key = String::new();
        std::fs::File::open(&path)?
            .take(257)
            .read_to_string(&mut encoded_key)?;
        if encoded_key.len() > 256 {
            encoded_key.zeroize();
            return Err("credential key file exceeds the bounded size".into());
        }
        let key = AuthService::credential_key_from_hex(&encoded_key);
        encoded_key.zeroize();
        let key = key?;
        keys.push((key_id, key));
    }
    if !keys.iter().any(|(key_id, _)| key_id == &active_key_id) {
        return Err("active credential key ID does not exist in the keyring".into());
    }
    Ok((active_key_id, keys))
}

#[cfg(unix)]
fn validate_credential_path_mode(
    path: &Path,
    metadata: &std::fs::Metadata,
    is_directory: bool,
) -> Result<(), Box<dyn Error>> {
    use std::os::unix::fs::PermissionsExt;

    let mode = metadata.permissions().mode() & 0o777;
    let valid = if is_directory {
        mode == 0o700
    } else {
        matches!(mode, 0o400 | 0o600)
    };
    if valid {
        Ok(())
    } else {
        let required = if is_directory { "0700" } else { "0400 or 0600" };
        Err(format!(
            "credential key {} must use owner-only mode {required}: {}",
            if is_directory { "directory" } else { "file" },
            path.display()
        )
        .into())
    }
}

fn positive(name: &str, value: usize) -> Result<usize, Box<dyn Error>> {
    if value == 0 {
        return Err(format!("{name} must be greater than zero").into());
    }
    Ok(value)
}

fn load_file_config() -> Result<FileConfig, Box<dyn Error>> {
    let explicit = std::env::var("BLACKBEAR_CONFIG").ok().map(PathBuf::from);
    let path = explicit
        .clone()
        .unwrap_or_else(|| PathBuf::from("config/blackbear.toml"));
    load_file_config_at(&path, explicit.is_some())
}

fn load_file_config_at(path: &Path, required: bool) -> Result<FileConfig, Box<dyn Error>> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !required => {
            return Ok(FileConfig::default());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(format!("configuration file does not exist: {}", path.display()).into());
        }
        Err(error) => return Err(error.into()),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(format!(
            "configuration must be a regular file, not a symlink: {}",
            path.display()
        )
        .into());
    }
    if metadata.len() > FILE_CONFIG_MAX_BYTES {
        return Err(format!("configuration exceeds the 1 MiB limit: {}", path.display()).into());
    }
    let mut contents = String::new();
    std::fs::File::open(path)?
        .take(FILE_CONFIG_MAX_BYTES + 1)
        .read_to_string(&mut contents)?;
    if contents.len() as u64 > FILE_CONFIG_MAX_BYTES {
        return Err(format!("configuration exceeds the 1 MiB limit: {}", path.display()).into());
    }
    Ok(toml::from_str(&contents)?)
}

fn parse_bool(value: &str) -> bool {
    matches!(
        value.to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var(name).ok().map(PathBuf::from)
}

fn env_number<T>(name: &str) -> Result<Option<T>, Box<dyn Error>>
where
    T: std::str::FromStr,
    T::Err: Error + 'static,
{
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .parse()
                .map_err(|error| Box::new(error) as Box<dyn Error>)
        })
        .transpose()
}

fn ensure_parent_directory(path: &Path) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    Ok(())
}

async fn seed_demo_connections(auth: &AuthService) -> Result<(), blackbear_auth::AuthError> {
    if !auth.list_connections().await?.is_empty() {
        return Ok(());
    }
    let connections = [
        (
            "conn-postgres-primary",
            "commerce-platform",
            "Primary PostgreSQL",
            "demo-primary",
            "postgresql",
            "postgres-primary.internal",
            5432,
            "postgres",
            "BLACKBEAR_POSTGRES_PASSWORD",
        ),
        (
            "conn-clickhouse-analytics",
            "data-platform",
            "ClickHouse Analytics",
            "demo-clickhouse",
            "clickhouse",
            "clickhouse-analytics.internal",
            8443,
            "default",
            "BLACKBEAR_CLICKHOUSE_PASSWORD",
        ),
        (
            "conn-mssql-erp",
            "business-systems",
            "ERP SQL Server",
            "demo-sqlserver",
            "mssql",
            "mssql-erp.internal",
            1433,
            "master",
            "BLACKBEAR_MSSQL_PASSWORD",
        ),
    ];
    for (id, project, name, instance, engine, host, port, database, secret) in connections {
        let engine = match engine {
            "postgresql" => DatabaseEngine::PostgreSql,
            "mssql" => DatabaseEngine::MicrosoftSqlServer,
            _ => DatabaseEngine::ClickHouse,
        };
        auth.create_connection(NewConnectionRecord {
            id: id.into(),
            project_id: project.into(),
            name: name.into(),
            instance_id: instance.into(),
            environment: "production".into(),
            engine,
            host: host.into(),
            port,
            bootstrap_database: database.into(),
            username: "blackbear_monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: format!("env:{secret}"),
            status: "connected".into(),
        })
        .await?;
    }
    Ok(())
}

struct DemoConnector {
    engine: DatabaseEngine,
}

#[async_trait]
impl Connector for DemoConnector {
    fn name(&self) -> &'static str {
        match &self.engine {
            DatabaseEngine::PostgreSql => "demo-postgresql",
            DatabaseEngine::MicrosoftSqlServer => "demo-mssql",
            DatabaseEngine::ClickHouse => "demo-clickhouse",
        }
    }

    async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
        Ok(demo_discovery(&self.engine))
    }

    async fn collect_queries(
        &self,
        request: CollectionRequest,
    ) -> Result<CollectionBatch, ConnectorError> {
        let scope = DatabaseScope {
            project_id: "commerce-platform".into(),
            environment: "production".into(),
            engine: DatabaseEngine::PostgreSql,
            instance_id: "demo-primary".into(),
            database_name: "blackbear_demo".into(),
        };
        let observed_at = Utc::now();

        let mut observations = vec![
            RawQueryObservation {
                observation_id: "demo-001".into(),
                observed_at,
                window_start: None,
                scope: scope.clone(),
                series: demo_series("demo-001"),
                sql: "SELECT orders.* FROM orders WHERE customer_id = 4815".into(),
                calls: 1_284,
                total_duration_ms: 84_920.0,
                rows: 12_840,
            },
            RawQueryObservation {
                observation_id: "demo-002".into(),
                observed_at,
                window_start: None,
                scope: DatabaseScope {
                    project_id: "data-platform".into(),
                    environment: "production".into(),
                    engine: DatabaseEngine::PostgreSql,
                    instance_id: "demo-reporting".into(),
                    database_name: "analytics".into(),
                },
                series: demo_series("demo-002"),
                sql: "SELECT * FROM inventory WHERE sku = 'BB-2049'".into(),
                calls: 8_921,
                total_duration_ms: 41_230.5,
                rows: 8_921,
            },
            RawQueryObservation {
                observation_id: "demo-003".into(),
                observed_at,
                window_start: None,
                scope: DatabaseScope {
                    project_id: "commerce-platform".into(),
                    environment: "staging".into(),
                    engine: DatabaseEngine::PostgreSql,
                    instance_id: "demo-primary".into(),
                    database_name: "blackbear_demo".into(),
                },
                series: demo_series("demo-003"),
                sql: "UPDATE shipments SET status = 'ready' WHERE id = 901".into(),
                calls: 604,
                total_duration_ms: 12_880.0,
                rows: 604,
            },
            RawQueryObservation {
                observation_id: "demo-mssql-001".into(),
                observed_at,
                window_start: None,
                scope: DatabaseScope {
                    project_id: "business-systems".into(),
                    environment: "production".into(),
                    engine: DatabaseEngine::MicrosoftSqlServer,
                    instance_id: "demo-sqlserver".into(),
                    database_name: "erp".into(),
                },
                series: demo_series("demo-mssql-001"),
                sql: "SELECT TOP (100) * FROM dbo.invoice_lines ORDER BY created_at DESC".into(),
                calls: 3_420,
                total_duration_ms: 112_450.0,
                rows: 342_000,
            },
            RawQueryObservation {
                observation_id: "demo-mssql-002".into(),
                observed_at,
                window_start: None,
                scope: DatabaseScope {
                    project_id: "business-systems".into(),
                    environment: "production".into(),
                    engine: DatabaseEngine::MicrosoftSqlServer,
                    instance_id: "demo-sqlserver".into(),
                    database_name: "erp".into(),
                },
                series: demo_series("demo-mssql-002"),
                sql: "UPDATE dbo.invoices SET status = 'posted' WHERE invoice_id = 10482".into(),
                calls: 1_180,
                total_duration_ms: 68_300.0,
                rows: 1_180,
            },
            RawQueryObservation {
                observation_id: "demo-clickhouse-001".into(),
                observed_at,
                window_start: None,
                scope: DatabaseScope {
                    project_id: "data-platform".into(),
                    environment: "production".into(),
                    engine: DatabaseEngine::ClickHouse,
                    instance_id: "demo-clickhouse".into(),
                    database_name: "analytics".into(),
                },
                series: demo_series("demo-clickhouse-001"),
                sql: "SELECT event_date, count() FROM events WHERE event_date >= '2026-08-01' GROUP BY event_date ORDER BY event_date".into(),
                calls: 7_840,
                total_duration_ms: 96_420.0,
                rows: 164_640,
            },
            RawQueryObservation {
                observation_id: "demo-clickhouse-002".into(),
                observed_at,
                window_start: None,
                scope: DatabaseScope {
                    project_id: "data-platform".into(),
                    environment: "production".into(),
                    engine: DatabaseEngine::ClickHouse,
                    instance_id: "demo-clickhouse".into(),
                    database_name: "analytics".into(),
                },
                series: demo_series("demo-clickhouse-002"),
                sql: "SELECT customer_id, sum(amount) FROM events WHERE tenant_id = 42 GROUP BY customer_id".into(),
                calls: 2_460,
                total_duration_ms: 71_380.0,
                rows: 492_000,
            },
        ];
        let discovery = demo_discovery(&self.engine);
        observations.retain(|observation| observation.scope == discovery.scope);
        let complete = observations.len() <= request.max_observations;
        observations.truncate(request.max_observations);
        Ok(CollectionBatch {
            observations,
            discovery,
            collected_at: observed_at,
            source_epoch: Some("synthetic-demo-v1".into()),
            temporality: MetricTemporality::Delta,
            complete,
        })
    }
}

fn demo_series(native_query_id: &str) -> QuerySeriesIdentity {
    QuerySeriesIdentity {
        source: "blackbear.demo".into(),
        native_query_id: native_query_id.into(),
        native_statement_id: None,
        native_user_id: None,
        native_database_id: None,
    }
}

fn demo_discovery(engine: &DatabaseEngine) -> DiscoveryReport {
    let scope = match engine {
        DatabaseEngine::PostgreSql => DatabaseScope {
            project_id: "commerce-platform".into(),
            environment: "production".into(),
            engine: engine.clone(),
            instance_id: "demo-primary".into(),
            database_name: "blackbear_demo".into(),
        },
        DatabaseEngine::MicrosoftSqlServer => DatabaseScope {
            project_id: "business-systems".into(),
            environment: "production".into(),
            engine: engine.clone(),
            instance_id: "demo-sqlserver".into(),
            database_name: "erp".into(),
        },
        DatabaseEngine::ClickHouse => DatabaseScope {
            project_id: "data-platform".into(),
            environment: "production".into(),
            engine: engine.clone(),
            instance_id: "demo-clickhouse".into(),
            database_name: "analytics".into(),
        },
    };
    DiscoveryReport {
        schema_version: DISCOVERY_SCHEMA_VERSION,
        discovered_at: Utc::now(),
        scope,
        identity: EngineIdentity {
            engine: engine.clone(),
            version: EngineVersion {
                display: "synthetic".into(),
                major: 0,
                minor: 0,
                patch: None,
            },
            variant: Some("synthetic-demo".into()),
            edition: None,
        },
        support: SupportState::Untested,
        capabilities: vec![
            CapabilityStatus {
                capability: CapabilityId::inventory(),
                state: CapabilityState::Available,
                reason_code: None,
                evidence_source: Some("synthetic.demo".into()),
            },
            CapabilityStatus {
                capability: CapabilityId::query_analytics(),
                state: CapabilityState::Available,
                reason_code: None,
                evidence_source: Some("synthetic.demo".into()),
            },
            CapabilityStatus {
                capability: CapabilityId::current_activity(),
                state: CapabilityState::Unavailable,
                reason_code: Some("not_in_demo_dataset".into()),
                evidence_source: Some("synthetic.demo".into()),
            },
        ],
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn control_snapshot_includes_committed_wal_rows() {
        let root = std::env::temp_dir().join(format!(
            "blackbear-control-snapshot-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).expect("create snapshot test root");
        let source = root.join("source.db");
        let destination = root.join("destination.db");
        let connection = rusqlite::Connection::open(&source).expect("open source");
        connection
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE sealed_fixture (id INTEGER PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO sealed_fixture(value) VALUES ('committed-in-wal');",
            )
            .expect("write WAL fixture");

        super::snapshot_control_store(&source, &destination).expect("online snapshot");
        let snapshot = rusqlite::Connection::open(&destination).expect("open snapshot");
        let value: String = snapshot
            .query_row("SELECT value FROM sealed_fixture WHERE id = 1", [], |row| {
                row.get(0)
            })
            .expect("read snapshotted row");
        assert_eq!(value, "committed-in-wal");

        drop(snapshot);
        drop(connection);
        std::fs::remove_dir_all(root).expect("remove snapshot test root");
    }

    #[test]
    fn control_snapshot_rejects_logical_size_before_creating_destination() {
        let root = std::env::temp_dir().join(format!(
            "blackbear-control-snapshot-limit-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).expect("create snapshot limit root");
        let source = root.join("source.db");
        let destination = root.join("destination.db");
        let connection = rusqlite::Connection::open(&source).expect("open source");
        connection
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE bounded_fixture (value BLOB NOT NULL);
                 INSERT INTO bounded_fixture(value) VALUES (zeroblob(8192));",
            )
            .expect("write logical-size fixture");

        let error = super::snapshot_control_store_with_limit(&source, &destination, 1024)
            .expect_err("logical database over test limit must be rejected");
        assert!(error.to_string().contains("size limit"));
        assert!(!destination.exists());

        drop(connection);
        std::fs::remove_dir_all(root).expect("remove snapshot limit root");
    }

    #[tokio::test]
    async fn healthcheck_accepts_only_ready_status_without_following_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (response, expected) in [
            ("HTTP/1.1 200 OK\r\nContent-Length: 99999999\r\n\r\n", true),
            ("HTTP/1.1 503 Unavailable\r\n\r\n", false),
            (
                "HTTP/1.1 302 Found\r\nLocation: http://example.invalid\r\n\r\n",
                false,
            ),
            ("HTTP/1.1 2000 invalid\r\n\r\n", false),
            ("partial", false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 256];
                let count = stream.read(&mut request).await.unwrap();
                assert!(request[..count].starts_with(b"GET /health/ready HTTP/1.1\r\n"));
                stream.write_all(response.as_bytes()).await.unwrap();
            });
            assert_eq!(super::healthcheck(address).await.is_ok(), expected);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn healthcheck_times_out_a_peer_that_sends_no_status() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let check = tokio::spawn(async move { super::healthcheck(address).await.is_ok() });
        let (_silent_peer, _) = listener.accept().await.unwrap();
        assert!(
            !tokio::time::timeout(std::time::Duration::from_secs(3), check)
                .await
                .unwrap()
                .unwrap()
        );
    }

    use super::*;

    #[test]
    fn file_config_read_is_regular_and_bounded() {
        let root = std::env::temp_dir().join(format!(
            "blackbear-config-bound-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::create_dir(&root).expect("fixture directory should exist");
        let config = root.join("blackbear.toml");
        std::fs::write(&config, "").expect("valid empty config should write");
        load_file_config_at(&config, true).expect("bounded regular config should load");
        std::fs::write(&config, vec![b'#'; FILE_CONFIG_MAX_BYTES as usize + 1])
            .expect("oversized fixture should write");
        let error = load_file_config_at(&config, true)
            .err()
            .expect("oversized config must fail");
        assert!(error.to_string().contains("1 MiB limit"));
        std::fs::remove_file(&config).expect("fixture config should remove");
        std::fs::remove_dir(&root).expect("fixture directory should remove");
    }

    #[cfg(unix)]
    #[test]
    fn file_config_rejects_symlink() {
        use std::os::unix::fs::symlink;

        let root = std::env::temp_dir().join(format!(
            "blackbear-config-symlink-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::create_dir(&root).expect("fixture directory should exist");
        let target = root.join("target.toml");
        let link = root.join("blackbear.toml");
        std::fs::write(&target, "").expect("target should write");
        symlink(&target, &link).expect("symlink fixture should create");
        let error = load_file_config_at(&link, true)
            .err()
            .expect("config symlink must fail");
        assert!(error.to_string().contains("not a symlink"));
        std::fs::remove_file(&link).expect("fixture link should remove");
        std::fs::remove_file(&target).expect("fixture target should remove");
        std::fs::remove_dir(&root).expect("fixture directory should remove");
    }

    #[cfg(unix)]
    #[test]
    fn credential_keyring_permissions_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!(
            "blackbear-keyring-mode-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        std::fs::create_dir(&root).expect("fixture directory should exist");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("directory mode should set");
        let key = root.join("primary.key");
        std::fs::write(&key, "00").expect("fixture key should exist");
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o400))
            .expect("key mode should set");

        assert!(
            validate_credential_path_mode(
                &root,
                &std::fs::symlink_metadata(&root).expect("directory metadata should load"),
                true,
            )
            .is_ok()
        );
        assert!(
            validate_credential_path_mode(
                &key,
                &std::fs::symlink_metadata(&key).expect("key metadata should load"),
                false,
            )
            .is_ok()
        );

        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755))
            .expect("directory mode should change");
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644))
            .expect("key mode should change");
        assert!(
            validate_credential_path_mode(
                &root,
                &std::fs::symlink_metadata(&root).expect("directory metadata should load"),
                true,
            )
            .is_err()
        );
        assert!(
            validate_credential_path_mode(
                &key,
                &std::fs::symlink_metadata(&key).expect("key metadata should load"),
                false,
            )
            .is_err()
        );

        std::fs::remove_file(&key).expect("fixture key should remove");
        std::fs::remove_dir(&root).expect("fixture directory should remove");
    }

    #[tokio::test]
    async fn database_session_gate_registry_evicts_inactive_connection_ids() {
        let gates = DatabaseSessionGates::new(2);
        for index in 0..1_000 {
            let permit = gates
                .acquire(&format!("connection-{index}"))
                .await
                .expect("bounded gate should acquire");
            drop(permit);
        }
        let registry_size = gates.active_connection_gate_count();
        assert!(registry_size <= 1);
    }

    #[test]
    fn persistent_custom_monitor_qualification_failures_require_suspension() {
        assert_eq!(
            custom_monitor_suspend_reason_for(
                CancellationState::NotRequired,
                EvidenceAvailability::Restricted,
                Some("object_privilege_missing"),
            ),
            Some("qualification_restricted")
        );
        assert_eq!(
            custom_monitor_suspend_reason_for(
                CancellationState::NotRequired,
                EvidenceAvailability::Unavailable,
                Some("source_identity_changed"),
            ),
            Some("source_qualification_changed")
        );
        assert_eq!(
            custom_monitor_suspend_reason_for(
                CancellationState::NotRequired,
                EvidenceAvailability::Unavailable,
                Some("custom_monitor_connection_failed"),
            ),
            None
        );
        for reason in [
            "unsafe_plan_node",
            "query_plan_too_large",
            "plan_row_estimate_excessive",
            "sum_plan_row_estimate_excessive",
            "large_sequential_scan_rejected",
            "value_column_unsupported",
            "sum_value_column_type_unsupported",
            "sum_value_column_nullable_unsupported",
            "qualified_index_plan_unavailable",
        ] {
            assert_eq!(
                custom_monitor_suspend_reason_for(
                    CancellationState::NotRequired,
                    EvidenceAvailability::Unavailable,
                    Some(reason),
                ),
                Some("source_qualification_changed")
            );
        }
    }

    #[test]
    fn schema_v3_scheduled_failures_are_valid_null_evidence() {
        for definition in [
            CustomMonitorDefinition::LatestRecordAge,
            CustomMonitorDefinition::WindowedMissingRecords {
                expected_minimum_count: 3,
            },
            CustomMonitorDefinition::WindowedStatusDistribution {
                status_column: "status".into(),
                categories: vec![blackbear_core_domain::StatusCategoryDefinition {
                    id: "paid".into(),
                    value: "paid".into(),
                }],
            },
        ] {
            let now = Utc::now();
            let due = DueCustomMonitor {
                monitor: CustomMonitorRecord {
                    id: "monitor".into(),
                    project_id: "project".into(),
                    connection_id: "connection".into(),
                    credential_id: "credential".into(),
                    name: "Monitor".into(),
                    schema_name: "public".into(),
                    table_name: "events".into(),
                    time_column: "created_at".into(),
                    definition,
                    interval_seconds: 300,
                    threshold: None,
                    status: "enabled".into(),
                    revision: 1,
                    schedule_generation: 1,
                    tested_generation: Some(1),
                    source_epoch: Some("epoch".into()),
                    last_checked_at: Some(now),
                    next_run_at: Some(now),
                },
                credential: CustomMonitorCredentialRecord {
                    id: "credential".into(),
                    connection_id: "connection".into(),
                    username: "monitor_role".into(),
                    secret_source: "env:MONITOR_PASSWORD".into(),
                },
                run_id: "run".into(),
                scheduled_at: now,
                missed_intervals: 0,
                blocked_reason: None,
                journal_state: "started".into(),
                result: None,
            };
            let run = unavailable_scheduled_run(
                &due,
                DatabaseScope {
                    project_id: "project".into(),
                    environment: "production".into(),
                    engine: DatabaseEngine::PostgreSql,
                    instance_id: "connection".into(),
                    database_name: "app".into(),
                },
                now,
                now,
                "collection_attempt_interrupted".into(),
                false,
                CancellationState::Unconfirmed,
            );
            assert_eq!(run.schema_version, 3);
            assert!(run.measurement.is_none());
            assert_eq!(run.threshold_state, ThresholdState::Unknown);
            assert_eq!(run.validate(), Ok(()));
        }
    }

    fn collector_result_fixture(
        resource_id: &str,
    ) -> (CollectorTargetHealth, CollectionRunEvidence) {
        let now = Utc::now();
        let scope = DatabaseScope {
            project_id: "project-a".into(),
            environment: "production".into(),
            engine: DatabaseEngine::PostgreSql,
            instance_id: resource_id.into(),
            database_name: "app".into(),
        };
        let health = CollectorTargetHealth {
            schema_version: 1,
            observed_at: Some(now),
            scope: scope.clone(),
            connector: "postgresql".into(),
            status: "healthy".into(),
            circuit_state: CollectorCircuitState::Closed,
            evidence_availability: EvidenceAvailability::Available,
            evidence_coverage: EvidenceCoverage::Complete,
            reason_code: None,
            consecutive_failures: 0,
            last_duration_ms: Some(10),
            last_observation_count: Some(1),
            last_batch_bytes: Some(100),
            last_collection_complete: Some(true),
            effective_interval_seconds: Some(60),
            next_attempt_at: Some(now + chrono::Duration::seconds(60)),
        };
        let run = CollectionRunEvidence {
            schema_version: 1,
            run_id: "run-a".into(),
            collection_id: Some("collection-a".into()),
            started_at: now - chrono::Duration::milliseconds(10),
            completed_at: now,
            scope,
            connector: "postgresql".into(),
            attempt_class: CollectionAttemptClass::CompleteSuccess,
            reason_code: None,
            attempt_duration_ms: 10,
            admission_wait_ms: 0,
            collection_pipeline_duration_ms: Some(9),
            database_operation_duration_ms: Some(5),
            observation_count: Some(1),
            encoded_batch_bytes: Some(100),
            collection_complete: Some(true),
            evidence_availability: EvidenceAvailability::Available,
            evidence_coverage: EvidenceCoverage::Complete,
            circuit_state: CollectorCircuitState::Closed,
            consecutive_failures: 0,
            effective_interval_seconds: 60,
            next_attempt_at: now + chrono::Duration::seconds(60),
            cancellation_state: CancellationState::NotRequired,
        };
        (health, run)
    }

    fn connection_fixture(status: &str) -> ConnectionRecord {
        ConnectionRecord {
            id: "resource-a".into(),
            project_id: "project-a".into(),
            name: "PostgreSQL".into(),
            instance_id: "pg-a".into(),
            environment: "staging".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:BLACKBEAR_DATABASE_PASSWORD".into(),
            status: status.into(),
            last_checked_at: None,
        }
    }

    #[test]
    fn scheduler_only_runs_explicitly_enabled_or_previously_active_connections() {
        for status in ["pending", "tested", "disabled"] {
            assert!(!is_scheduled_connection(&connection_fixture(status)));
        }
        for status in [
            "enabled",
            "connected",
            "degraded",
            "restricted",
            "unsupported",
        ] {
            assert!(is_scheduled_connection(&connection_fixture(status)));
        }
    }

    #[test]
    fn clickhouse_startup_defers_only_transient_unavailability() {
        assert!(
            defer_only_clickhouse_unavailability(StoreError::Unavailable("offline".into())).is_ok()
        );
        assert!(matches!(
            defer_only_clickhouse_unavailability(StoreError::IncompatibleSchema(
                "legacy layout".into()
            )),
            Err(StoreError::IncompatibleSchema(_))
        ));
    }

    #[tokio::test]
    async fn failed_checkpoint_commit_clears_all_health_when_global_scheduler_stops() {
        let auth = AuthService::open_in_memory().expect("control store opens");
        let registry = collector_health_registry();
        let (health, mut run) = collector_result_fixture("resource-a");
        let (other_health, _) = collector_result_fixture("resource-b");
        {
            let mut visible_health = registry.write().await;
            visible_health.insert("resource-a".into(), health.clone());
            visible_health.insert("resource-b".into(), other_health);
        }

        run.scope.instance_id = "different-resource".into();
        assert!(
            commit_and_publish_collector_result(&auth, &registry, "resource-a", health, run)
                .await
                .is_err()
        );
        assert!(registry.read().await.is_empty());
        assert!(
            auth.list_collector_health()
                .await
                .expect("health can be read")
                .is_empty()
        );
    }
}
