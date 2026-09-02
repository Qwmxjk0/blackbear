use blackbear_connector_postgres::{
    CountMonitorError, LatestRecordAgeDefinition, PostgresConnectionConfig, PostgresConnector,
    PostgresTlsMode, StatusCategory, WindowedCountDefinition, WindowedMissingRecordsDefinition,
    WindowedStatusDistributionDefinition, WindowedSumDefinition,
};
use blackbear_connector_sdk::{
    CapabilityId, CapabilityState, CollectionRequest, Connector, SupportState,
};
use blackbear_core_domain::{
    DatabaseEngine, DatabaseScope, EvidenceAvailability, EvidenceCoverage, MetricTemporality,
    QueryCollectionEvidence,
};
use blackbear_processor::process_query;
use blackbear_telemetry_store::{InMemoryTelemetryRepository, QueryFilter, TelemetryRepository};
use std::{env, time::Duration};
use tokio_postgres::NoTls;

async fn managed_fixture(username: &str, password: &str, instance: &str) -> PostgresConnector {
    let mut scope = matrix_scope("blackbear_test");
    scope.instance_id = instance.into();
    PostgresConnector::connect(
        scope,
        PostgresConnectionConfig {
            host: "127.0.0.1".into(),
            port: required_env("BLACKBEAR_POSTGRES_PORT").parse().unwrap(),
            database: "blackbear_test".into(),
            username: username.into(),
            password: password.into(),
            tls_mode: PostgresTlsMode::Disable,
            connect_timeout: Duration::from_secs(3),
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires the PostgreSQL container matrix harness"]
async fn caller_cancellation_closes_blocked_session_while_connector_survives() {
    let (mut admin, connection) =
        tokio_postgres::connect(&required_env("BLACKBEAR_POSTGRES_ADMIN_URL"), NoTls)
            .await
            .unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let connector = std::sync::Arc::new(
        managed_fixture("blackbear_count", "blackbear-count-test", "caller-cancel").await,
    );
    let backend_pid: i32 = admin
        .query_one(
            "SELECT pid FROM pg_catalog.pg_stat_activity WHERE application_name='blackbear-node/caller-cancel'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    let blocker = admin.transaction().await.unwrap();
    blocker
        .batch_execute("LOCK TABLE count_monitor.events IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let pending = connector.clone();
    let operation = tokio::spawn(async move {
        pending
            .execute_windowed_count(
                &WindowedCountDefinition {
                    monitor_id: "cancel-fixture".into(),
                    schema_name: "count_monitor".into(),
                    table_name: "events".into(),
                    time_column: "occurred_at".into(),
                    interval_seconds: 300,
                },
                None,
            )
            .await
    });
    let entered_deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        blocker
            .batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()")
            .await
            .unwrap();
        let blocked: bool = blocker.query_one("SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock')", &[&backend_pid]).await.unwrap().get(0);
        if blocked {
            break;
        }
        assert!(
            !operation.is_finished(),
            "operation must be observed blocked before cancellation"
        );
        assert!(tokio::time::Instant::now() < entered_deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    operation.abort();
    assert!(operation.await.unwrap_err().is_cancelled());
    assert!(
        connector.discover().await.is_err(),
        "canceled session must not be reused"
    );
    let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        blocker
            .batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()")
            .await
            .unwrap();
        let remaining: i64 = blocker
            .query_one(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE pid=$1",
                &[&backend_pid],
            )
            .await
            .unwrap()
            .get(0);
        if remaining == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cleanup_deadline,
            "canceled backend remained active while fixture lock was held"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    blocker.rollback().await.unwrap();
    driver.abort();
}

#[tokio::test]
#[ignore = "requires the PostgreSQL container matrix harness"]
async fn runtime_privilege_drift_suppresses_collection_until_restored() {
    let (admin, connection) =
        tokio_postgres::connect(&required_env("BLACKBEAR_POSTGRES_ADMIN_URL"), NoTls)
            .await
            .unwrap();
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    admin.batch_execute("CREATE ROLE blackbear_drift LOGIN PASSWORD 'blackbear-drift-test' CONNECTION LIMIT 1; GRANT pg_read_all_stats TO blackbear_drift").await.unwrap();
    let connector = managed_fixture("blackbear_drift", "blackbear-drift-test", "role-drift").await;
    assert_state(
        &connector.discover().await.unwrap(),
        CapabilityId::query_analytics(),
        CapabilityState::Available,
    );
    for (change, restore) in [
        (
            "ALTER ROLE blackbear_drift SUPERUSER",
            "ALTER ROLE blackbear_drift NOSUPERUSER",
        ),
        (
            "ALTER ROLE blackbear_drift CONNECTION LIMIT 10",
            "ALTER ROLE blackbear_drift CONNECTION LIMIT 1",
        ),
        (
            "GRANT pg_read_server_files TO blackbear_drift",
            "REVOKE pg_read_server_files FROM blackbear_drift",
        ),
        (
            "REVOKE pg_read_all_stats FROM blackbear_drift",
            "GRANT pg_read_all_stats TO blackbear_drift",
        ),
    ] {
        admin.batch_execute(change).await.unwrap();
        let batch = connector
            .collect_queries(CollectionRequest {
                max_observations: 100,
                max_query_bytes: 1024,
                max_batch_bytes: 128 * 1024,
                deadline: Duration::from_secs(1),
                query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Omit,
            })
            .await
            .unwrap();
        assert!(batch.observations.is_empty());
        assert!(!batch.complete);
        assert_state(
            &batch.discovery,
            CapabilityId::query_analytics(),
            CapabilityState::Restricted,
        );
        admin.batch_execute(restore).await.unwrap();
        assert_state(
            &connector.discover().await.unwrap(),
            CapabilityId::query_analytics(),
            CapabilityState::Available,
        );
    }
    driver.abort();
}

#[tokio::test]
#[ignore = "requires the PostgreSQL container matrix harness"]
async fn executes_the_least_privilege_custom_monitor_templates() {
    let connector = PostgresConnector::connect(
        matrix_scope("blackbear_test"),
        PostgresConnectionConfig {
            host: "127.0.0.1".into(),
            port: required_env("BLACKBEAR_POSTGRES_PORT")
                .parse()
                .expect("matrix port must be numeric"),
            database: "blackbear_test".into(),
            username: "blackbear_count".into(),
            password: "blackbear-count-test".into(),
            tls_mode: PostgresTlsMode::Disable,
            connect_timeout: Duration::from_secs(5),
        },
    )
    .await
    .expect("least-privilege count connector should connect");
    let definition = WindowedCountDefinition {
        monitor_id: "matrix-count".into(),
        schema_name: "count_monitor".into(),
        table_name: "events".into(),
        time_column: "occurred_at".into(),
        interval_seconds: 300,
    };
    let result = connector
        .execute_windowed_count(&definition, None)
        .await
        .expect("qualified compiled count should execute");
    assert!(result.count > 0);
    assert_eq!(
        result.window_end - result.window_start,
        chrono::Duration::minutes(5)
    );
    assert!(result.database_operation_duration_ms <= 1_100);

    let latest = connector
        .execute_latest_record_age(
            &LatestRecordAgeDefinition {
                monitor_id: "matrix-age".into(),
                schema_name: "count_monitor".into(),
                table_name: "events".into(),
                time_column: "occurred_at".into(),
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("qualified latest-record age should execute through the backward index");
    assert!(latest.latest_record_at.is_some());
    assert!(latest.age_seconds_at_source.is_some());

    let shortfall = connector
        .execute_windowed_missing_records(
            &WindowedMissingRecordsDefinition {
                monitor_id: "matrix-missing".into(),
                schema_name: "count_monitor".into(),
                table_name: "events".into(),
                time_column: "occurred_at".into(),
                expected_minimum_count: 10_000,
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("qualified expected-record shortfall should execute");
    assert_eq!(
        shortfall.missing_count,
        10_000_u64.saturating_sub(shortfall.observed_count)
    );

    let drift = connector
        .execute_windowed_count(&definition, Some("stale:source:identity"))
        .await
        .expect_err("source identity drift must reject the run");
    assert_eq!(drift, CountMonitorError::SourceIdentityChanged);

    let (admin, admin_connection) =
        tokio_postgres::connect(&required_env("BLACKBEAR_POSTGRES_ADMIN_URL"), NoTls)
            .await
            .expect("fixture DBA connection should succeed");
    tokio::spawn(async move {
        let _result = admin_connection.await;
    });
    admin
        .batch_execute("TRUNCATE count_monitor.events")
        .await
        .expect("fixture should create an empty source window");
    let boundary_definition = WindowedCountDefinition {
        interval_seconds: 86_400,
        ..definition.clone()
    };
    let empty = connector
        .execute_windowed_count(&boundary_definition, None)
        .await
        .expect("an empty qualified window should execute");
    assert_eq!(
        empty.count, 0,
        "an exact empty window is valid zero evidence"
    );
    let empty_latest = connector
        .execute_latest_record_age(
            &LatestRecordAgeDefinition {
                monitor_id: "matrix-age-empty".into(),
                schema_name: "count_monitor".into(),
                table_name: "events".into(),
                time_column: "occurred_at".into(),
                interval_seconds: 300,
            },
            None,
        )
        .await
        .expect("an empty table should remain exact point evidence");
    assert_eq!(empty_latest.latest_record_at, None);
    assert_eq!(empty_latest.age_seconds_at_source, None);
    admin
        .batch_execute(
            "INSERT INTO count_monitor.events (id, occurred_at) VALUES
                 (7, 'infinity'::timestamptz)",
        )
        .await
        .expect("fixture should insert a non-finite timestamp");
    assert_eq!(
        connector
            .execute_latest_record_age(
                &LatestRecordAgeDefinition {
                    monitor_id: "matrix-age-nonfinite".into(),
                    schema_name: "count_monitor".into(),
                    table_name: "events".into(),
                    time_column: "occurred_at".into(),
                    interval_seconds: 300,
                },
                None,
            )
            .await,
        Err(CountMonitorError::Unsupported(
            "latest_record_timestamp_nonfinite"
        ))
    );
    admin
        .batch_execute(
            "TRUNCATE count_monitor.events;
             INSERT INTO count_monitor.events (id, occurred_at) VALUES
                 (8, '294000-01-01 00:00:00+00'::timestamptz)",
        )
        .await
        .expect("fixture should insert a finite timestamp outside the client range");
    assert_eq!(
        connector
            .execute_latest_record_age(
                &LatestRecordAgeDefinition {
                    monitor_id: "matrix-age-out-of-range".into(),
                    schema_name: "count_monitor".into(),
                    table_name: "events".into(),
                    time_column: "occurred_at".into(),
                    interval_seconds: 300,
                },
                None,
            )
            .await,
        Err(CountMonitorError::Unsupported(
            "latest_record_timestamp_out_of_range"
        ))
    );
    admin
        .batch_execute("TRUNCATE count_monitor.events")
        .await
        .expect("fixture should restore the empty source");
    admin
        .execute(
            "INSERT INTO count_monitor.events (id, occurred_at) VALUES (1, $1), (2, $2)",
            &[&empty.window_start, &empty.window_end],
        )
        .await
        .expect("fixture should insert exact half-open boundaries");
    let boundary = connector
        .execute_windowed_count(&boundary_definition, None)
        .await
        .expect("boundary window should execute");
    assert_eq!(boundary.window_start, empty.window_start);
    assert_eq!(boundary.window_end, empty.window_end);
    assert_eq!(boundary.count, 1, "start is included and end is excluded");

    admin
        .batch_execute("GRANT SELECT ON matrix_workload TO blackbear_count")
        .await
        .expect("fixture should add an excessive explicit grant");
    let excessive = connector
        .execute_windowed_count(&definition, None)
        .await
        .expect_err("an explicit grant outside the target column must reject the role");
    admin
        .batch_execute("REVOKE SELECT ON matrix_workload FROM blackbear_count")
        .await
        .expect("fixture should restore least privilege");
    assert_eq!(
        excessive,
        CountMonitorError::Restricted("explicit_privilege_scope_excessive")
    );

    let sum_definition = WindowedSumDefinition {
        monitor_id: "matrix-sum".into(),
        schema_name: "count_monitor".into(),
        table_name: "events".into(),
        time_column: "occurred_at".into(),
        value_column: "amount_cents".into(),
        unit: "cents".into(),
        interval_seconds: 86_400,
    };
    let missing_sum_grant = connector
        .execute_windowed_sum(&sum_definition, None)
        .await
        .expect_err("sum must require its exact value-column grant");
    assert_eq!(
        missing_sum_grant,
        CountMonitorError::Restricted("value_column_select_missing")
    );
    admin
        .batch_execute(
            "GRANT SELECT (amount_cents) ON count_monitor.events TO blackbear_count;
             INSERT INTO count_monitor.events (id, occurred_at, amount_cents)
             VALUES (3, (SELECT MIN(occurred_at) + interval '1 second' FROM count_monitor.events), 25),
                    (4, (SELECT MIN(occurred_at) + interval '2 seconds' FROM count_monitor.events), -50)",
        )
        .await
        .expect("fixture should grant the exact sum column and add a value");
    let sum = connector
        .execute_windowed_sum(&sum_definition, None)
        .await
        .expect("qualified compiled sum should execute");
    assert_eq!(sum.population_count, 3);
    assert_eq!(sum.sum.as_deref(), Some("-25"));
    assert_eq!(sum.unit, "cents");
    let original_sum_epoch = sum.binding.source_epoch;
    admin
        .batch_execute(
            "DROP INDEX count_monitor.events_occurred_at_idx;
             CREATE INDEX events_occurred_at_idx ON count_monitor.events (occurred_at) INCLUDE (amount_cents, status)",
        )
        .await
        .expect("fixture should replace the covering index");
    let sum_drift = connector
        .execute_windowed_sum(&sum_definition, Some(&original_sum_epoch))
        .await
        .expect_err("a replacement covering index must change source identity");
    assert_eq!(sum_drift, CountMonitorError::SourceIdentityChanged);
    admin
        .batch_execute("ALTER TABLE count_monitor.events ALTER COLUMN amount_cents DROP NOT NULL")
        .await
        .expect("fixture should make the sum column unsafe");
    let nullable = connector
        .execute_windowed_sum(&sum_definition, None)
        .await
        .expect_err("nullable sum value columns must fail qualification");
    assert_eq!(
        nullable,
        CountMonitorError::Unsupported("sum_value_column_type_unsupported")
    );
    admin
        .batch_execute(
            "ALTER TABLE count_monitor.events ALTER COLUMN amount_cents SET NOT NULL;
             INSERT INTO count_monitor.events (id, occurred_at, amount_cents)
             VALUES (5, (SELECT MIN(occurred_at) + interval '3 seconds' FROM count_monitor.events), 25)",
        )
        .await
        .expect("fixture should restore the exact sum contract");
    let zero_sum = connector
        .execute_windowed_sum(&sum_definition, None)
        .await
        .expect("a populated numeric-zero sum should remain exact evidence");
    assert_eq!(zero_sum.population_count, 4);
    assert_eq!(zero_sum.sum.as_deref(), Some("0"));
    admin
        .batch_execute("TRUNCATE count_monitor.events")
        .await
        .expect("fixture should create an empty sum population");
    let empty_sum = connector
        .execute_windowed_sum(&sum_definition, None)
        .await
        .expect("an exact empty sum window should remain available evidence");
    assert_eq!(empty_sum.population_count, 0);
    assert_eq!(empty_sum.sum, None, "empty sum must not be coerced to zero");

    admin
        .batch_execute(
            "REVOKE SELECT (amount_cents) ON count_monitor.events FROM blackbear_count;
             GRANT SELECT (status) ON count_monitor.events TO blackbear_count",
        )
        .await
        .expect("fixture should switch to the exact status-column grant");
    admin
        .execute(
            "INSERT INTO count_monitor.events (id, occurred_at, status) VALUES
             (10, $1::timestamptz + interval '1 second', 'paid'),
             (11, $1::timestamptz + interval '2 seconds', 'paid'),
             (12, $1::timestamptz + interval '3 seconds', 'failed'),
             (13, $1::timestamptz + interval '4 seconds', 'new')",
            &[&empty_sum.window_start],
        )
        .await
        .expect("fixture should add bounded status rows");
    let distribution = connector
        .execute_windowed_status_distribution(
            &WindowedStatusDistributionDefinition {
                monitor_id: "matrix-status".into(),
                schema_name: "count_monitor".into(),
                table_name: "events".into(),
                time_column: "occurred_at".into(),
                status_column: "status".into(),
                categories: vec![
                    StatusCategory {
                        id: "paid".into(),
                        value: "paid".into(),
                    },
                    StatusCategory {
                        id: "failed".into(),
                        value: "failed".into(),
                    },
                ],
                interval_seconds: 86_400,
            },
            None,
        )
        .await
        .expect("qualified bounded status distribution should execute");
    assert_eq!(distribution.total_count, 4);
    assert_eq!(distribution.buckets[0].count, 2);
    assert_eq!(distribution.buckets[1].count, 1);
    assert_eq!(distribution.other_count, 1);
}

#[tokio::test]
#[ignore = "requires the PostgreSQL container matrix harness"]
async fn discovers_and_collects_against_a_real_postgres_server() {
    let expected_major = required_env("BLACKBEAR_EXPECTED_POSTGRES_MAJOR")
        .parse::<u32>()
        .expect("expected PostgreSQL major must be numeric");
    let expected_version = required_env("BLACKBEAR_EXPECTED_POSTGRES_VERSION");

    let connector = connect_connector(
        "blackbear_test",
        &required_env("BLACKBEAR_POSTGRES_MATRIX_URL"),
    )
    .await;
    let configured = PostgresConnector::connect(
        matrix_scope("blackbear_test"),
        PostgresConnectionConfig {
            host: "127.0.0.1".into(),
            port: required_env("BLACKBEAR_POSTGRES_PORT")
                .parse()
                .expect("matrix port must be numeric"),
            database: "blackbear_test".into(),
            username: "blackbear_collector".into(),
            password: "blackbear-collector-test".into(),
            tls_mode: PostgresTlsMode::Disable,
            connect_timeout: Duration::from_secs(5),
        },
    )
    .await
    .expect("typed production connection builder should connect");
    configured
        .discover()
        .await
        .expect("configured connector discovery should succeed");
    drop(configured);
    let report = connector
        .discover()
        .await
        .expect("discovery should succeed");
    assert_eq!(report.identity.version.major, expected_major);
    assert!(
        report
            .identity
            .version
            .display
            .starts_with(&expected_version)
    );
    assert_eq!(report.support, SupportState::Preview);
    assert_state(
        &report,
        CapabilityId::inventory(),
        CapabilityState::Available,
    );
    assert_state(
        &report,
        CapabilityId::least_privilege(),
        CapabilityState::Available,
    );
    assert_state(
        &report,
        CapabilityId::query_analytics(),
        CapabilityState::Available,
    );
    assert_state(
        &report,
        CapabilityId::query_text(),
        CapabilityState::Available,
    );
    assert_state(
        &report,
        CapabilityId::current_activity(),
        CapabilityState::Unavailable,
    );
    assert_state(&report, CapabilityId::waits(), CapabilityState::Unavailable);
    assert_state(
        &report,
        CapabilityId::blocking(),
        CapabilityState::Unavailable,
    );
    assert_state(
        &report,
        CapabilityId::io_statistics(),
        if expected_major >= 16 {
            CapabilityState::Unavailable
        } else {
            CapabilityState::Unsupported
        },
    );

    let collection_started = std::time::Instant::now();
    let batch = connector
        .collect_queries(CollectionRequest {
            max_observations: 100,
            max_query_bytes: 4_096,
            max_batch_bytes: 1024 * 1024,
            deadline: Duration::from_secs(5),
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Collect,
        })
        .await
        .expect("bounded query collection should succeed");
    let collection_duration = collection_started.elapsed();
    println!(
        "{{\"engine\":\"postgresql\",\"version\":\"{expected_version}\",\"collector_duration_ms\":{},\"max_sessions_per_database\":1,\"read_only\":true,\"cadence_seconds\":60}}",
        collection_duration.as_millis()
    );
    assert!(
        collection_duration <= Duration::from_secs(1),
        "collector database operation exceeded the M1 one-second qualification bound (1.67% duty at the minimum 60-second cadence)"
    );
    assert!(!batch.observations.is_empty());
    assert!(batch.observations.len() <= 100);
    assert!(
        batch
            .observations
            .iter()
            .all(|observation| observation.sql.len() <= 4_096)
    );
    assert!(batch.source_epoch.is_some());
    assert_eq!(batch.temporality, MetricTemporality::Cumulative);
    assert!(batch.observations.iter().all(|observation| {
        !observation.series.native_query_id.is_empty()
            && observation.series.native_statement_id.is_some()
    }));

    let identity_only = connector
        .collect_queries(CollectionRequest {
            max_observations: 100,
            max_query_bytes: 4_096,
            max_batch_bytes: 1024 * 1024,
            deadline: Duration::from_secs(5),
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Omit,
        })
        .await
        .expect("query text omission should retain counter evidence");
    assert!(!identity_only.observations.is_empty());
    assert!(
        identity_only
            .observations
            .iter()
            .all(|observation| observation.sql.is_empty())
    );
    assert_state(
        &identity_only.discovery,
        CapabilityId::query_analytics(),
        CapabilityState::Available,
    );
    assert_state(
        &identity_only.discovery,
        CapabilityId::query_text(),
        CapabilityState::Unavailable,
    );

    let bounded_batch = connector
        .collect_queries(CollectionRequest {
            max_observations: 100,
            max_query_bytes: 128,
            max_batch_bytes: 3 * (128 + 512),
            deadline: Duration::from_secs(5),
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Collect,
        })
        .await
        .expect("batch-byte admission should bound the materialized result");
    assert!(bounded_batch.observations.len() <= 3);
    assert!(!bounded_batch.complete);
    assert!(
        bounded_batch
            .observations
            .iter()
            .all(|observation| observation.sql.len() <= 128)
    );
    assert!(
        bounded_batch
            .observations
            .iter()
            .any(|observation| observation.sql.len() == 32),
        "the fixture should exercise server-side conservative text truncation"
    );

    let (admin, admin_connection) =
        tokio_postgres::connect(&required_env("BLACKBEAR_POSTGRES_ADMIN_URL"), NoTls)
            .await
            .expect("fixture DBA connection should succeed");
    tokio::spawn(async move {
        let _result = admin_connection.await;
    });
    admin
        .query_one("SELECT count(*) FROM matrix_workload WHERE id % 7 = 0", &[])
        .await
        .expect("fixture workload should execute again");
    let second = connector
        .collect_queries(CollectionRequest {
            max_observations: 100,
            max_query_bytes: 4_096,
            max_batch_bytes: 1024 * 1024,
            deadline: Duration::from_secs(5),
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Collect,
        })
        .await
        .expect("second cumulative snapshot should collect");
    let repository = InMemoryTelemetryRepository::default();
    for source in [&batch, &second] {
        let collection_id = format!(
            "matrix:{}",
            source.discovery.discovered_at.timestamp_micros()
        );
        let mut processed = Vec::new();
        for observation in source.observations.clone() {
            processed.push(
                process_query(
                    observation,
                    source.temporality.clone(),
                    source.source_epoch.as_deref(),
                    &collection_id,
                )
                .expect("real cumulative observation should process"),
            );
        }
        repository
            .insert_query_collection(
                QueryCollectionEvidence {
                    collection_id,
                    collected_at: processed[0].observed_at,
                    scope: source.discovery.scope.clone(),
                    connector: "postgresql".into(),
                    engine_version: source.discovery.identity.version.display.clone(),
                    engine_variant: source.discovery.identity.variant.clone(),
                    engine_edition: source.discovery.identity.edition.clone(),
                    support_state: "supported".into(),
                    discovery_schema_version: source.discovery.schema_version,
                    capabilities: Vec::new(),
                    source_epoch: source.source_epoch.clone(),
                    temporality: source.temporality.clone(),
                    availability: EvidenceAvailability::Available,
                    coverage: if source.complete {
                        EvidenceCoverage::Complete
                    } else {
                        EvidenceCoverage::Partial
                    },
                    reason_code: None,
                    observation_count: processed.len(),
                },
                processed,
            )
            .await
            .expect("committed snapshots should store");
    }
    let deltas = repository
        .top_queries(&QueryFilter::default(), 100)
        .await
        .expect("delta ranking should succeed");
    assert!(
        deltas
            .iter()
            .any(|observation| observation.calls > 0 && observation.window_start.is_some()),
        "same-epoch real snapshots should produce interval evidence"
    );

    let first_epoch = batch
        .source_epoch
        .clone()
        .expect("extension collection should include a source epoch");
    admin
        .query_one("SELECT pg_stat_statements_reset()", &[])
        .await
        .expect("fixture DBA should reset statement statistics");
    let after_reset = connector
        .collect_queries(CollectionRequest {
            max_observations: 100,
            max_query_bytes: 4_096,
            max_batch_bytes: 1024 * 1024,
            deadline: Duration::from_secs(5),
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Collect,
        })
        .await
        .expect("collection after reset should establish a new epoch");
    assert_ne!(
        after_reset.source_epoch.as_deref(),
        Some(first_epoch.as_str())
    );

    let foundation_connector = connect_connector(
        "foundation_only",
        &required_env("BLACKBEAR_POSTGRES_FOUNDATION_URL"),
    )
    .await;
    let foundation = foundation_connector
        .discover()
        .await
        .expect("foundation discovery should succeed without the extension");
    assert_state(
        &foundation,
        CapabilityId::inventory(),
        CapabilityState::Available,
    );
    assert_state(
        &foundation,
        CapabilityId::least_privilege(),
        CapabilityState::Available,
    );
    assert_state(
        &foundation,
        CapabilityId::query_analytics(),
        CapabilityState::Unavailable,
    );
    let foundation_batch = foundation_connector
        .collect_queries(CollectionRequest {
            max_observations: 10,
            max_query_bytes: 1_024,
            max_batch_bytes: 1024 * 1024,
            deadline: Duration::from_secs(5),
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Collect,
        })
        .await
        .expect("missing optional QAN source should degrade rather than fail");
    assert!(foundation_batch.observations.is_empty());
    assert!(!foundation_batch.complete);
    drop(foundation_connector);

    let restricted_connector = connect_connector(
        "blackbear_test",
        &required_env("BLACKBEAR_POSTGRES_RESTRICTED_URL"),
    )
    .await;
    let restricted = restricted_connector
        .discover()
        .await
        .expect("restricted discovery should still succeed");
    assert_state(
        &restricted,
        CapabilityId::query_analytics(),
        CapabilityState::Restricted,
    );
    assert_state(
        &restricted,
        CapabilityId::query_text(),
        CapabilityState::Restricted,
    );
    let restricted_batch = restricted_connector
        .collect_queries(CollectionRequest {
            max_observations: 10,
            max_query_bytes: 1_024,
            max_batch_bytes: 1024 * 1024,
            deadline: Duration::from_secs(5),
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Collect,
        })
        .await
        .expect("restricted query text should safely suppress QAN rows");
    assert!(restricted_batch.observations.is_empty());
    assert!(!restricted_batch.complete);
    drop(restricted_connector);

    let mut cancellation_scope = matrix_scope("blackbear_test");
    cancellation_scope.instance_id = "postgres-cancellation".into();
    let cancellation_connector = PostgresConnector::connect(
        cancellation_scope,
        PostgresConnectionConfig {
            host: "127.0.0.1".into(),
            port: required_env("BLACKBEAR_POSTGRES_PORT")
                .parse()
                .expect("matrix port must be numeric"),
            database: "blackbear_test".into(),
            username: "blackbear_collector".into(),
            password: "blackbear-collector-test".into(),
            tls_mode: PostgresTlsMode::Disable,
            connect_timeout: Duration::from_secs(5),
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
            query_text_policy: blackbear_connector_sdk::QueryTextPolicy::Collect,
        })
        .await;
    assert!(
        matches!(
            cancellation,
            Err(blackbear_connector_sdk::ConnectorError::Timeout)
        ),
        "the production connector must surface and abort a one-millisecond deadline"
    );
    assert!(
        cancellation_connector.discover().await.is_err(),
        "a timed-out session must never be reused"
    );
    let cancellation_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let active: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE application_name = 'blackbear-node/postgres-cancellation' AND pid <> pg_catalog.pg_backend_pid()",
                &[],
            )
            .await
            .expect("DBA session count should load")
            .get(0);
        if active == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cancellation_deadline,
            "timed-out collector session remained server-side for more than two seconds"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    connect_connector(
        "blackbear_test",
        &required_env("BLACKBEAR_POSTGRES_MATRIX_URL"),
    )
    .await
    .discover()
    .await
    .expect("a fresh connector must recover after cancellation");
}

async fn connect_connector(database: &str, url: &str) -> PostgresConnector {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .expect("test database connection should succeed");
    let driver = tokio::spawn(async move {
        let _result = connection.await;
    });
    PostgresConnector::new(matrix_scope(database), client, driver)
        .expect("PostgreSQL scope should be accepted")
}

fn matrix_scope(database: &str) -> DatabaseScope {
    DatabaseScope {
        project_id: "container-matrix".into(),
        environment: "test".into(),
        engine: DatabaseEngine::PostgreSql,
        instance_id: "postgres-matrix".into(),
        database_name: database.into(),
    }
}

fn assert_state(
    report: &blackbear_connector_sdk::DiscoveryReport,
    capability: CapabilityId,
    expected: CapabilityState,
) {
    assert_eq!(
        report
            .capability(&capability)
            .unwrap_or_else(|| panic!("missing capability {}", capability.0))
            .state,
        expected
    );
}

fn required_env(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("{name} must be set by the container matrix harness"))
}
