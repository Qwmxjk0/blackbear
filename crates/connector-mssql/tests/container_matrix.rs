use blackbear_collector::{CollectionBudget, CollectionLimits, CollectionPipeline};
use blackbear_connector_mssql::{
    MssqlConnectionConfig, MssqlConnector, MssqlCustomMonitorError, MssqlLatestRecordAgeDefinition,
    MssqlStatusCategory, MssqlTlsMode, MssqlWindowedCountDefinition,
    MssqlWindowedMissingRecordsDefinition, MssqlWindowedStatusDistributionDefinition,
    MssqlWindowedSumDefinition,
};
use blackbear_connector_sdk::{
    CapabilityId, CapabilityState, CollectionRequest, Connector, QueryTextPolicy,
};
use blackbear_core_domain::{DatabaseEngine, DatabaseScope};
use blackbear_telemetry_store::InMemoryTelemetryRepository;
use std::{env, sync::Arc, time::Duration};
use tiberius::{AuthMethod, Client as TdsClient, Config, EncryptionLevel};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

#[tokio::test]
#[ignore = "requires the SQL Server container matrix harness"]
async fn collects_query_store_through_the_real_tds_pipeline() {
    let expected_major = required("BLACKBEAR_EXPECTED_MSSQL_MAJOR")
        .parse::<u32>()
        .expect("expected major must be numeric");
    let scope = DatabaseScope {
        project_id: "container-matrix".into(),
        environment: "test".into(),
        engine: DatabaseEngine::MicrosoftSqlServer,
        instance_id: format!("mssql-{expected_major}-matrix"),
        database_name: "blackbear_test".into(),
    };
    let connector = MssqlConnector::connect(
        scope.clone(),
        MssqlConnectionConfig {
            host: "127.0.0.1".into(),
            port: required("BLACKBEAR_MSSQL_PORT")
                .parse()
                .expect("port must be numeric"),
            database: scope.database_name.clone(),
            username: "blackbear_monitor".into(),
            password: required("BLACKBEAR_MSSQL_PASSWORD"),
            tls_mode: MssqlTlsMode::TrustServerCertificate,
            connect_timeout: Duration::from_secs(10),
        },
    )
    .await
    .expect("real TDS connection should succeed");

    let discovery = connector
        .discover()
        .await
        .expect("discovery should succeed");
    assert_eq!(discovery.identity.version.major, expected_major);
    assert_eq!(discovery.scope, scope);
    assert_eq!(
        discovery
            .capability(&CapabilityId::query_analytics())
            .expect("query analytics capability")
            .state,
        CapabilityState::Available
    );
    assert_eq!(
        discovery
            .capability(&CapabilityId::query_text())
            .expect("query text capability")
            .state,
        CapabilityState::Restricted
    );

    let limits = CollectionLimits {
        query_text_policy: QueryTextPolicy::Omit,
        max_collection_duration: Duration::from_secs(20),
        ..CollectionLimits::default()
    };
    let outcome = CollectionPipeline::with_budget(
        Arc::new(connector),
        Arc::new(InMemoryTelemetryRepository::default()),
        CollectionBudget::new(limits),
    )
    .collect_once()
    .await
    .expect("real Query Store collection should pass through processing and storage");
    assert!(
        outcome.collected > 0,
        "closed Query Store history is required"
    );
    assert_eq!(
        outcome
            .discovery
            .capability(&CapabilityId::query_text())
            .expect("query text capability")
            .state,
        CapabilityState::Restricted
    );
    assert!(
        !outcome.complete,
        "watermark-free overlap must remain Partial"
    );

    let text_connector = MssqlConnector::connect(
        scope.clone(),
        MssqlConnectionConfig {
            host: "127.0.0.1".into(),
            port: required("BLACKBEAR_MSSQL_PORT")
                .parse()
                .expect("port must be numeric"),
            database: "blackbear_test".into(),
            username: "blackbear_text_monitor".into(),
            password: required("BLACKBEAR_MSSQL_TEXT_PASSWORD"),
            tls_mode: MssqlTlsMode::TrustServerCertificate,
            connect_timeout: Duration::from_secs(10),
        },
    )
    .await
    .expect("query-text TDS connection should succeed");
    let omit_connector = MssqlConnector::connect(
        scope.clone(),
        MssqlConnectionConfig {
            host: "127.0.0.1".into(),
            port: required("BLACKBEAR_MSSQL_PORT")
                .parse()
                .expect("port must be numeric"),
            database: "blackbear_test".into(),
            username: "blackbear_monitor".into(),
            password: required("BLACKBEAR_MSSQL_PASSWORD"),
            tls_mode: MssqlTlsMode::TrustServerCertificate,
            connect_timeout: Duration::from_secs(10),
        },
    )
    .await
    .expect("counter-only TDS connection should succeed");
    let omit_batch = omit_connector
        .collect_queries(CollectionRequest {
            max_observations: 100,
            max_query_bytes: 4_096,
            max_batch_bytes: 128 * 1024,
            deadline: Duration::from_secs(20),
            query_text_policy: QueryTextPolicy::Omit,
        })
        .await
        .expect("counter-only strategy should collect");
    let collection_started = std::time::Instant::now();
    let text_batch = text_connector
        .collect_queries(CollectionRequest {
            max_observations: 100,
            max_query_bytes: 4_096,
            max_batch_bytes: 128 * 1024,
            deadline: Duration::from_secs(20),
            query_text_policy: QueryTextPolicy::Collect,
        })
        .await
        .expect("version-correct query-text strategy should collect");
    let collection_duration = collection_started.elapsed();
    println!(
        "{{\"engine\":\"mssql\",\"major\":{expected_major},\"collector_duration_ms\":{},\"max_sessions_per_database\":1,\"read_only\":true,\"cadence_seconds\":60}}",
        collection_duration.as_millis()
    );
    assert!(
        collection_duration <= Duration::from_secs(1),
        "collector database operation exceeded the M1 one-second qualification bound (1.67% duty at the minimum 60-second cadence)"
    );
    assert!(
        text_batch
            .observations
            .iter()
            .any(|observation| !observation.sql.is_empty()),
        "explicitly authorized query text should cross the transport"
    );
    assert!(
        text_batch
            .observations
            .iter()
            .all(|observation| observation.sql.len() <= 4_096)
    );
    assert_eq!(omit_batch.observations.len(), text_batch.observations.len());
    for without_text in &omit_batch.observations {
        assert!(without_text.sql.is_empty());
        let with_text = text_batch
            .observations
            .iter()
            .find(|observation| observation.observation_id == without_text.observation_id)
            .expect("query-text policy must not remove or replace counter identity");
        assert_eq!(with_text.calls, without_text.calls);
        assert_eq!(with_text.rows, without_text.rows);
        assert_eq!(with_text.window_start, without_text.window_start);
        assert_eq!(with_text.observed_at, without_text.observed_at);
        assert!(
            (with_text.total_duration_ms - without_text.total_duration_ms).abs() < f64::EPSILON
        );
        assert!(
            with_text
                .window_start
                .is_some_and(|start| start < with_text.observed_at)
        );
    }
    let marker = text_batch
        .observations
        .iter()
        .find(|observation| observation.sql.contains("blackbear_marker_count"))
        .expect("the controlled marker query should be present");
    assert!(
        marker.calls >= 2,
        "physical runtime rows must be aggregated"
    );
    assert_eq!(marker.rows, marker.calls);

    let count_connector = custom_monitor_connector(&scope, "blackbear_custom_count").await;
    let count_definition = MssqlWindowedCountDefinition {
        monitor_id: "matrix-count".into(),
        schema_name: "dbo".into(),
        table_name: "blackbear_custom_events".into(),
        time_column: "observed_at".into(),
        interval_seconds: 300,
    };
    let count = count_connector
        .execute_windowed_count(&count_definition, None)
        .await
        .expect("least-privilege windowed count should execute");
    assert_eq!(count.count, 4, "the aligned end boundary must be excluded");
    assert!(count.binding.source_epoch.starts_with("mssql_custom:v1:"));
    assert!(count.database_operation_duration_ms <= 1_000);

    let missing = count_connector
        .execute_windowed_missing_records(
            &MssqlWindowedMissingRecordsDefinition {
                monitor_id: "matrix-missing".into(),
                schema_name: "dbo".into(),
                table_name: "blackbear_custom_events".into(),
                time_column: "observed_at".into(),
                expected_minimum_count: 6,
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("least-privilege missing-record monitor should execute");
    assert_eq!(missing.observed_count, 4);
    assert_eq!(missing.missing_count, 2);
    assert!(missing.binding.source_epoch.contains("mssql_custom:v1:"));
    assert!(missing.database_operation_duration_ms <= 1_000);

    let latest = count_connector
        .execute_latest_record_age(
            &MssqlLatestRecordAgeDefinition {
                monitor_id: "matrix-latest".into(),
                schema_name: "dbo".into(),
                table_name: "blackbear_custom_events".into(),
                time_column: "observed_at".into(),
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("least-privilege latest-record monitor should execute");
    assert!(latest.latest_record_at.is_some());
    assert!(latest.age_seconds_at_source.is_some_and(|age| age < 300));
    assert!(latest.binding.source_epoch.starts_with("mssql_custom:v1:"));
    assert!(latest.database_operation_duration_ms <= 1_000);

    let sum_connector = custom_monitor_connector(&scope, "blackbear_custom_sum").await;
    let sum = sum_connector
        .execute_windowed_sum(
            &MssqlWindowedSumDefinition {
                monitor_id: "matrix-sum".into(),
                schema_name: "dbo".into(),
                table_name: "blackbear_custom_events".into(),
                time_column: "observed_at".into(),
                value_column: "amount".into(),
                unit: "events".into(),
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("least-privilege windowed sum should execute");
    assert_eq!(sum.sum.as_deref(), Some("13"));
    assert_eq!(sum.population_count, 4);
    assert_eq!(sum.unit, "events");
    assert!(sum.binding.source_epoch.starts_with("mssql_custom:v1:"));
    assert!(sum.database_operation_duration_ms <= 1_000);

    let status_connector = custom_monitor_connector(&scope, "blackbear_custom_status").await;
    let status = status_connector
        .execute_windowed_status_distribution(
            &MssqlWindowedStatusDistributionDefinition {
                monitor_id: "matrix-status".into(),
                schema_name: "dbo".into(),
                table_name: "blackbear_custom_events".into(),
                time_column: "observed_at".into(),
                status_column: "status".into(),
                categories: vec![
                    MssqlStatusCategory {
                        id: "paid-lower".into(),
                        value: "paid".into(),
                    },
                    MssqlStatusCategory {
                        id: "paid-upper".into(),
                        value: "PAID".into(),
                    },
                ],
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("least-privilege status distribution should execute");
    assert_eq!(status.total_count, 4);
    assert_eq!(status.buckets[0].id, "paid-lower");
    assert_eq!(status.buckets[0].count, 2);
    assert_eq!(status.buckets[1].id, "paid-upper");
    assert_eq!(status.buckets[1].count, 1);
    assert_eq!(
        status.other_count, 1,
        "trailing spaces must remain distinct"
    );
    assert!(status.binding.source_epoch.starts_with("mssql_custom:v1:"));
    assert!(status.database_operation_duration_ms <= 1_000);

    let empty_status_connector =
        custom_monitor_connector(&scope, "blackbear_custom_empty_status").await;
    let empty_status = empty_status_connector
        .execute_windowed_status_distribution(
            &MssqlWindowedStatusDistributionDefinition {
                monitor_id: "matrix-empty-status".into(),
                schema_name: "dbo".into(),
                table_name: "blackbear_custom_empty_events".into(),
                time_column: "observed_at".into(),
                status_column: "status".into(),
                categories: vec![MssqlStatusCategory {
                    id: "paid".into(),
                    value: "paid".into(),
                }],
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("an exact empty status window should remain available");
    assert_eq!(empty_status.total_count, 0);
    assert_eq!(empty_status.buckets[0].count, 0);
    assert_eq!(empty_status.other_count, 0);

    let owner_connector = custom_monitor_connector(&scope, "blackbear_custom_owner").await;
    let owner_result = owner_connector
        .execute_windowed_count(&count_definition, None)
        .await;
    assert_eq!(
        owner_result,
        Err(MssqlCustomMonitorError::Restricted(
            "role_or_ownership_excessive"
        ))
    );
    assert!(owner_connector.discover().await.is_err());

    admin_execute("master", "CREATE DATABASE blackbear_unrelated;").await;
    admin_execute(
        "blackbear_unrelated",
        "CREATE USER blackbear_custom_count FOR LOGIN blackbear_custom_count;
         ALTER ROLE db_owner ADD MEMBER blackbear_custom_count;",
    )
    .await;
    let cross_database_connector = custom_monitor_connector(&scope, "blackbear_custom_count").await;
    let cross_database_result = cross_database_connector
        .execute_windowed_count(&count_definition, None)
        .await;
    assert_eq!(
        cross_database_result,
        Err(MssqlCustomMonitorError::Restricted(
            "cross_database_access_excessive"
        ))
    );
    assert!(cross_database_connector.discover().await.is_err());
    admin_execute("master", "DROP DATABASE blackbear_unrelated;").await;

    admin_execute(
        "blackbear_test",
        "DROP INDEX IX_blackbear_custom_events_observed_at ON dbo.blackbear_custom_events;
         CREATE NONCLUSTERED INDEX IX_blackbear_custom_events_observed_at_v2
             ON dbo.blackbear_custom_events(observed_at) INCLUDE(amount, status);",
    )
    .await;
    let drift_connector = custom_monitor_connector(&scope, "blackbear_custom_count").await;
    let drift = drift_connector
        .execute_windowed_count(&count_definition, Some(&count.binding.source_epoch))
        .await;
    assert_eq!(drift, Err(MssqlCustomMonitorError::SourceIdentityChanged));
    assert!(
        drift_connector.discover().await.is_err(),
        "a source-identity failure must invalidate the session"
    );

    let mut lock_client = admin_client("blackbear_test").await;
    lock_client
        .simple_query(
            "BEGIN TRANSACTION;
             ALTER TABLE dbo.blackbear_custom_events
                 ADD blackbear_lock_probe int NULL;",
        )
        .await
        .expect("schema-lock fixture should start")
        .into_results()
        .await
        .expect("schema-lock fixture should hold its transaction");
    let mut timeout_scope = scope.clone();
    timeout_scope.instance_id = format!("mssql-{expected_major}-custom-timeout");
    let timeout_connector =
        custom_monitor_connector(&timeout_scope, "blackbear_custom_count").await;
    let timeout_result = timeout_connector
        .execute_windowed_count(&count_definition, None)
        .await;
    assert_eq!(timeout_result, Err(MssqlCustomMonitorError::Timeout));
    assert!(timeout_connector.discover().await.is_err());
    lock_client
        .simple_query("ROLLBACK TRANSACTION;")
        .await
        .expect("schema-lock fixture should roll back")
        .into_results()
        .await
        .expect("schema-lock rollback should finish");
    let timeout_application = format!("blackbear-mssql/mssql-{expected_major}-custom-timeout");
    let timeout_cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if admin_session_count(&timeout_application).await == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < timeout_cleanup_deadline,
            "timed-out custom-monitor session remained server-side"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    custom_monitor_connector(&timeout_scope, "blackbear_custom_count")
        .await
        .execute_windowed_count(&count_definition, None)
        .await
        .expect("a fresh custom-monitor connection should recover after timeout");

    admin_execute("blackbear_test", "GRANT VIEW DEFINITION TO public;").await;
    let public_connector = custom_monitor_connector(&scope, "blackbear_custom_count").await;
    let public_result = public_connector
        .execute_windowed_count(&count_definition, None)
        .await;
    assert_eq!(
        public_result,
        Err(MssqlCustomMonitorError::Restricted(
            "public_privilege_baseline_changed"
        ))
    );
    assert!(public_connector.discover().await.is_err());
    admin_execute("blackbear_test", "REVOKE VIEW DEFINITION FROM public;").await;

    admin_execute(
        "master",
        "ALTER DATABASE blackbear_test SET ALLOW_SNAPSHOT_ISOLATION OFF;",
    )
    .await;
    let snapshot_connector = custom_monitor_connector(&scope, "blackbear_custom_count").await;
    let snapshot_result = snapshot_connector
        .execute_windowed_count(&count_definition, None)
        .await;
    assert_eq!(
        snapshot_result,
        Err(MssqlCustomMonitorError::Unsupported(
            "row_versioned_snapshot_required"
        ))
    );
    assert!(snapshot_connector.discover().await.is_err());

    let mut cancellation_scope = scope.clone();
    cancellation_scope.instance_id = format!("mssql-{expected_major}-cancellation");
    let cancellation_connector = MssqlConnector::connect(
        cancellation_scope,
        MssqlConnectionConfig {
            host: "127.0.0.1".into(),
            port: required("BLACKBEAR_MSSQL_PORT")
                .parse()
                .expect("port must be numeric"),
            database: "blackbear_test".into(),
            username: "blackbear_monitor".into(),
            password: required("BLACKBEAR_MSSQL_PASSWORD"),
            tls_mode: MssqlTlsMode::TrustServerCertificate,
            connect_timeout: Duration::from_secs(10),
        },
    )
    .await
    .expect("cancellation fixture should connect");
    let cancellation = cancellation_connector
        .collect_queries(CollectionRequest {
            max_observations: 10_000,
            max_query_bytes: 256 * 1024,
            max_batch_bytes: 64 * 1024 * 1024,
            deadline: Duration::from_millis(1),
            query_text_policy: QueryTextPolicy::Collect,
        })
        .await;
    assert!(
        matches!(
            cancellation,
            Err(blackbear_connector_sdk::ConnectorError::Timeout)
        ),
        "the production connector must surface and invalidate a one-millisecond deadline"
    );
    assert!(
        cancellation_connector.discover().await.is_err(),
        "a timed-out session must never be reused"
    );
    let application_name = format!("blackbear-mssql/mssql-{expected_major}-cancellation");
    let cancellation_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if admin_session_count(&application_name).await == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cancellation_deadline,
            "timed-out SQL Server session remained server-side for more than two seconds"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    MssqlConnector::connect(
        scope,
        MssqlConnectionConfig {
            host: "127.0.0.1".into(),
            port: required("BLACKBEAR_MSSQL_PORT")
                .parse()
                .expect("port must be numeric"),
            database: "blackbear_test".into(),
            username: "blackbear_monitor".into(),
            password: required("BLACKBEAR_MSSQL_PASSWORD"),
            tls_mode: MssqlTlsMode::TrustServerCertificate,
            connect_timeout: Duration::from_secs(10),
        },
    )
    .await
    .expect("a fresh connector should reconnect")
    .discover()
    .await
    .expect("a fresh connector must recover after cancellation");
}

async fn custom_monitor_connector(
    scope: &DatabaseScope,
    username: &str,
) -> MssqlConnector<blackbear_connector_mssql::TdsMssqlProbe> {
    MssqlConnector::connect(
        scope.clone(),
        MssqlConnectionConfig {
            host: "127.0.0.1".into(),
            port: required("BLACKBEAR_MSSQL_PORT")
                .parse()
                .expect("port must be numeric"),
            database: scope.database_name.clone(),
            username: username.into(),
            password: required("BLACKBEAR_MSSQL_CUSTOM_PASSWORD"),
            tls_mode: MssqlTlsMode::TrustServerCertificate,
            connect_timeout: Duration::from_secs(10),
        },
    )
    .await
    .unwrap_or_else(|error| panic!("custom-monitor TDS connection should succeed: {error}"))
}

async fn admin_session_count(application_name: &str) -> i64 {
    let mut client = admin_client("master").await;
    let escaped = application_name.replace('\'', "''");
    client
        .simple_query(format!(
            "SELECT COUNT_BIG(*) AS active_count FROM sys.dm_exec_sessions WHERE program_name = N'{escaped}'"
        ))
        .await
        .expect("session query should execute")
        .into_row()
        .await
        .expect("session query should return a row")
        .expect("session count row")
        .get::<i64, _>("active_count")
        .expect("session count value")
}

async fn admin_execute(database: &str, sql: &str) {
    admin_client(database)
        .await
        .simple_query(sql)
        .await
        .expect("admin fixture query should execute")
        .into_results()
        .await
        .expect("admin fixture query should finish");
}

async fn admin_client(database: &str) -> TdsClient<Compat<TcpStream>> {
    let mut config = Config::new();
    config.host("127.0.0.1");
    config.port(
        required("BLACKBEAR_MSSQL_PORT")
            .parse()
            .expect("port must be numeric"),
    );
    config.database(database);
    config.authentication(AuthMethod::sql_server(
        "sa",
        required("BLACKBEAR_MSSQL_ADMIN_PASSWORD"),
    ));
    config.encryption(EncryptionLevel::Required);
    config.trust_cert();
    config.application_name("blackbear-matrix-admin");
    let tcp = TcpStream::connect(config.get_addr())
        .await
        .expect("admin TCP connection should succeed");
    tcp.set_nodelay(true).expect("TCP_NODELAY should apply");
    TdsClient::connect(config, tcp.compat_write())
        .await
        .expect("admin TDS connection should succeed")
}

fn required(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("{name} must be set by the container harness"))
}
