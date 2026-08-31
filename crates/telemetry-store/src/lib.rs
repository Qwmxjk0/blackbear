use async_trait::async_trait;
use blackbear_core_domain::{
    CustomMonitorRun, DatabaseEngine, DatabaseScope, DatabaseSession, MetricTemporality,
    MonitoringSample, QueryCollectionEvidence, QueryObservation, QuerySeriesIdentity,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use std::{
    any::Any,
    cmp::{Ordering, Reverse},
    collections::{HashMap, HashSet},
};
use thiserror::Error;
use tokio::sync::RwLock;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryDeltaSuppressionReason {
    BaselinePending,
    CollectionGap,
    EpochChanged,
    SeriesReappearedAfterGap,
    InvalidWindowOrder,
    CounterDecreased,
    SeriesMissingOrEvicted,
    AggregationOverflow,
    InvalidNumericEvidence,
}

impl QueryDeltaSuppressionReason {
    #[must_use]
    pub fn code(self) -> &'static str {
        match self {
            Self::BaselinePending => "baseline_pending",
            Self::CollectionGap => "collection_gap",
            Self::EpochChanged => "epoch_changed",
            Self::SeriesReappearedAfterGap => "series_reappeared_after_gap",
            Self::InvalidWindowOrder => "invalid_window_order",
            Self::CounterDecreased => "counter_decreased",
            Self::SeriesMissingOrEvicted => "series_missing_or_evicted",
            Self::AggregationOverflow => "aggregation_overflow",
            Self::InvalidNumericEvidence => "invalid_numeric_evidence",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryDeltaSuppression {
    pub scope: blackbear_core_domain::DatabaseScope,
    pub fingerprint: Option<String>,
    pub previous_collection_id: Option<String>,
    pub current_collection_id: String,
    pub reason: QueryDeltaSuppressionReason,
    pub decreased_metrics: Vec<String>,
    pub previous_observed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub current_observed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub window_start: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TopQueryProjection {
    pub observations: Vec<QueryObservation>,
    pub suppressions: Vec<QueryDeltaSuppression>,
}

/// ClickHouse HTTP-backed telemetry repository.
///
/// The repository deliberately stores the domain payload alongside indexed scope
/// columns.  This keeps reads forward-compatible as the payload grows, while
/// scope filters remain efficient and are never interpolated from untrusted SQL.
pub struct ClickHouseTelemetryRepository {
    endpoint: String,
    database: String,
    client: reqwest::Client,
    credentials: Option<(String, String)>,
    detail_retention_days: u32,
}

impl ClickHouseTelemetryRepository {
    pub fn new(
        endpoint: impl Into<String>,
        database: impl Into<String>,
    ) -> Result<Self, StoreError> {
        let database = database.into();
        if !is_identifier(&database) {
            return Err(StoreError::Unavailable(
                "ClickHouse database name must contain only letters, digits, and underscores"
                    .into(),
            ));
        }
        let endpoint = endpoint.into().trim_end_matches('/').to_owned();
        if endpoint.is_empty() {
            return Err(StoreError::Unavailable(
                "ClickHouse endpoint is required".into(),
            ));
        }
        let parsed_endpoint = reqwest::Url::parse(&endpoint).map_err(|_| {
            StoreError::Unavailable("ClickHouse endpoint must be a valid HTTP(S) URL".into())
        })?;
        if !parsed_endpoint.username().is_empty() || parsed_endpoint.password().is_some() {
            return Err(StoreError::Unavailable(
                "ClickHouse endpoint must not contain embedded credentials".into(),
            ));
        }
        let is_local_transport = parsed_endpoint
            .host_str()
            .is_some_and(is_local_clickhouse_host);
        if parsed_endpoint.scheme() != "https" && !is_local_transport {
            return Err(StoreError::Unavailable(
                "remote ClickHouse endpoints require HTTPS".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|error| {
                StoreError::Unavailable(format!("cannot create ClickHouse client: {error}"))
            })?;
        Ok(Self {
            endpoint,
            database,
            client,
            credentials: None,
            detail_retention_days: 14,
        })
    }

    pub fn with_detail_retention_days(mut self, days: u32) -> Result<Self, StoreError> {
        if !(1..=3_650).contains(&days) {
            return Err(StoreError::Unavailable(
                "ClickHouse detail retention must be between 1 and 3650 days".into(),
            ));
        }
        self.detail_retention_days = days;
        Ok(self)
    }

    pub fn with_credentials(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Result<Self, StoreError> {
        let endpoint = reqwest::Url::parse(&self.endpoint).map_err(|_| {
            StoreError::Unavailable("ClickHouse endpoint must be a valid HTTP(S) URL".into())
        })?;
        let is_https = endpoint.scheme() == "https";
        let is_local_transport = endpoint.host_str().is_some_and(is_local_clickhouse_host);
        if !is_https && !is_local_transport {
            return Err(StoreError::Unavailable(
                "ClickHouse credentials require HTTPS except for loopback development endpoints"
                    .into(),
            ));
        }
        self.credentials = Some((username.into(), password.into()));
        Ok(self)
    }

    /// Creates the small, versioned schema used by this repository.  It is
    /// idempotent and safe to run at every process start.
    pub async fn initialize(&self) -> Result<(), StoreError> {
        let retention_days = self.detail_retention_days;
        self.execute("CREATE TABLE IF NOT EXISTS blackbear_schema_migrations (version UInt32, applied_at DateTime64(3, 'UTC')) ENGINE = ReplacingMergeTree ORDER BY version").await?;
        let incompatible_existing_tables = self
            .execute("SELECT count() FROM system.tables WHERE database = currentDatabase() AND ((name = 'query_observations' AND partition_key != 'toYYYYMM(observed_at)') OR (name = 'query_collection_evidence' AND partition_key != 'toYYYYMM(collected_at)') OR (name = 'monitoring_samples' AND partition_key != 'toYYYYMM(captured_at)') OR (name = 'custom_monitor_runs' AND (partition_key != 'toYYYYMM(scheduled_at)' OR sorting_key != 'project_id, connection_id, monitor_id, run_id'))) ")
            .await?;
        if incompatible_existing_tables.trim() != "0" {
            return Err(StoreError::IncompatibleSchema(
                "legacy ClickHouse detail tables are not monthly partitioned; M1 requires an explicit clean reset before startup"
                    .into(),
            ));
        }
        self.execute(&format!("CREATE TABLE IF NOT EXISTS query_observations (\
            project_id LowCardinality(String), environment LowCardinality(String), engine LowCardinality(String), \
            instance_id String, database_name String, observed_at DateTime64(3, 'UTC'), observation_id String, \
            collection_id String, total_duration_ms Float64, payload String CODEC(ZSTD(3))\
        ) ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(observed_at) ORDER BY (project_id, environment, engine, instance_id, database_name, collection_id, observed_at, observation_id) TTL observed_at + INTERVAL {retention_days} DAY DELETE")).await?;
        self.execute("ALTER TABLE query_observations ADD COLUMN IF NOT EXISTS collection_id String AFTER observation_id").await?;
        self.execute("ALTER TABLE query_observations ADD INDEX IF NOT EXISTS collection_id_idx collection_id TYPE bloom_filter GRANULARITY 1").await?;
        self.execute(&format!("ALTER TABLE query_observations MODIFY TTL observed_at + INTERVAL {retention_days} DAY DELETE")).await?;
        self.execute(&format!("CREATE TABLE IF NOT EXISTS query_collection_evidence (\
            project_id LowCardinality(String), environment LowCardinality(String), engine LowCardinality(String), \
            instance_id String, database_name String, collected_at DateTime64(3, 'UTC'), collection_id String, \
            payload String CODEC(ZSTD(3))\
        ) ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(collected_at) ORDER BY (project_id, environment, engine, instance_id, database_name, collected_at, collection_id) TTL collected_at + INTERVAL {retention_days} DAY DELETE")).await?;
        self.execute(&format!("ALTER TABLE query_collection_evidence MODIFY TTL collected_at + INTERVAL {retention_days} DAY DELETE")).await?;
        self.execute(&format!("CREATE TABLE IF NOT EXISTS monitoring_samples (\
            project_id LowCardinality(String), environment LowCardinality(String), engine LowCardinality(String), \
            instance_id String, database_name String, captured_at DateTime64(3, 'UTC'), payload String CODEC(ZSTD(3))\
        ) ENGINE = MergeTree PARTITION BY toYYYYMM(captured_at) ORDER BY (project_id, environment, engine, instance_id, database_name, captured_at) TTL captured_at + INTERVAL {retention_days} DAY DELETE")).await?;
        self.execute(&format!("ALTER TABLE monitoring_samples MODIFY TTL captured_at + INTERVAL {retention_days} DAY DELETE")).await?;
        self.execute("CREATE TABLE IF NOT EXISTS active_sessions (\
            project_id LowCardinality(String), environment LowCardinality(String), engine LowCardinality(String), \
            instance_id String, database_name String, observed_at DateTime64(3, 'UTC'), session_id String, duration_ms UInt64, \
            payload String CODEC(ZSTD(3))\
        ) ENGINE = ReplacingMergeTree ORDER BY (project_id, environment, engine, instance_id, database_name, session_id)")
        .await
        .map(|_| ())?;
        self.execute(&format!("CREATE TABLE IF NOT EXISTS custom_monitor_runs (\
            project_id LowCardinality(String), environment LowCardinality(String), engine LowCardinality(String), \
            connection_id String, database_name String, monitor_id String, scheduled_at DateTime64(3, 'UTC'), completed_at DateTime64(3, 'UTC'), run_id String, \
            payload String CODEC(ZSTD(3))\
        ) ENGINE = ReplacingMergeTree PARTITION BY toYYYYMM(scheduled_at) ORDER BY (project_id, connection_id, monitor_id, run_id) TTL completed_at + INTERVAL {retention_days} DAY DELETE")).await?;
        self.execute(&format!("ALTER TABLE custom_monitor_runs MODIFY TTL completed_at + INTERVAL {retention_days} DAY DELETE")).await?;
        let partitioned = self
            .execute("SELECT count() FROM system.tables WHERE database = currentDatabase() AND ((name = 'query_observations' AND partition_key = 'toYYYYMM(observed_at)') OR (name = 'query_collection_evidence' AND partition_key = 'toYYYYMM(collected_at)') OR (name = 'monitoring_samples' AND partition_key = 'toYYYYMM(captured_at)') OR (name = 'custom_monitor_runs' AND partition_key = 'toYYYYMM(scheduled_at)' AND sorting_key = 'project_id, connection_id, monitor_id, run_id'))")
            .await?;
        if partitioned.trim() != "4" {
            return Err(StoreError::IncompatibleSchema(
                "ClickHouse detail tables are not monthly partitioned; startup requires an explicit compatible schema"
                    .into(),
            ));
        }
        // Version 2 is written only after the live schema proves its TTL-compatible partitioning.
        self.execute("INSERT INTO blackbear_schema_migrations (version, applied_at) SELECT 2, now64(3) WHERE NOT EXISTS (SELECT 1 FROM blackbear_schema_migrations WHERE version = 2)").await?;
        self.execute("INSERT INTO blackbear_schema_migrations (version, applied_at) SELECT 3, now64(3) WHERE NOT EXISTS (SELECT 1 FROM blackbear_schema_migrations WHERE version = 3)").await?;
        Ok(())
    }

    async fn execute(&self, query: &str) -> Result<String, StoreError> {
        let mut request = self
            .client
            .post(&self.endpoint)
            .query(&[("database", &self.database)])
            .body(query.to_owned());
        if let Some((username, password)) = &self.credentials {
            request = request.basic_auth(username, Some(password));
        }
        let mut response = request.send().await.map_err(|error| {
            StoreError::Unavailable(format!("ClickHouse request failed: {error}"))
        })?;
        let status = response.status();
        const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            StoreError::Unavailable(format!("cannot read ClickHouse response: {error}"))
        })? {
            if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(StoreError::Unavailable(
                    "ClickHouse response exceeded the 64 MiB safety limit".into(),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        let body = String::from_utf8(body).map_err(|_| {
            StoreError::Unavailable("ClickHouse returned a non-UTF-8 response".into())
        })?;
        if !status.is_success() {
            return Err(StoreError::Unavailable(format!(
                "ClickHouse returned {status}: {}",
                truncate_error(&body)
            )));
        }
        Ok(body)
    }

    async fn insert_json_rows(
        &self,
        table: &str,
        rows: Vec<serde_json::Value>,
    ) -> Result<(), StoreError> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut body = format!("INSERT INTO {table} FORMAT JSONEachRow\n");
        for row in rows {
            body.push_str(&serde_json::to_string(&row).map_err(|error| {
                StoreError::Unavailable(format!("cannot serialize telemetry: {error}"))
            })?);
            body.push('\n');
        }
        self.execute(&body).await.map(|_| ())
    }

    async fn json_rows(&self, query: String) -> Result<Vec<serde_json::Value>, StoreError> {
        let body = self.execute(&format!("{query} FORMAT JSONEachRow")).await?;
        body.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                serde_json::from_str(line).map_err(|error| {
                    StoreError::Unavailable(format!("invalid ClickHouse JSON response: {error}"))
                })
            })
            .collect()
    }
}

#[async_trait]
impl TelemetryRepository for ClickHouseTelemetryRepository {
    async fn prepare(&self) -> Result<(), StoreError> {
        ClickHouseTelemetryRepository::initialize(self).await
    }

    async fn insert_queries(&self, observations: Vec<QueryObservation>) -> Result<(), StoreError> {
        self.insert_json_rows(
            "query_observations",
            observations.into_iter().map(query_row).collect(),
        )
        .await
    }

    async fn insert_query_collection_evidence(
        &self,
        evidence: QueryCollectionEvidence,
    ) -> Result<(), StoreError> {
        self.insert_json_rows(
            "query_collection_evidence",
            vec![collection_evidence_row(evidence)],
        )
        .await
    }

    async fn query_collection_evidence(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryCollectionEvidence>, StoreError> {
        let rows = self
            .json_rows(format!(
                "SELECT payload FROM query_collection_evidence {} ORDER BY collected_at DESC, collection_id DESC LIMIT {}",
                sql_filter(filter),
                limit.min(10_000)
            ))
            .await?;
        decode_payloads(rows)
    }

    async fn insert_monitoring(&self, samples: Vec<MonitoringSample>) -> Result<(), StoreError> {
        self.insert_json_rows(
            "monitoring_samples",
            samples.into_iter().map(monitoring_row).collect(),
        )
        .await
    }

    async fn replace_sessions(&self, sessions: Vec<DatabaseSession>) -> Result<(), StoreError> {
        // Sessions are a current-state snapshot.  TRUNCATE followed by one batch
        // matches the repository contract and keeps ended sessions out of Live Activity.
        self.execute("TRUNCATE TABLE active_sessions").await?;
        self.insert_json_rows(
            "active_sessions",
            sessions.into_iter().map(session_row).collect(),
        )
        .await
    }

    async fn insert_custom_monitor_run(&self, run: CustomMonitorRun) -> Result<(), StoreError> {
        run.validate().map_err(|reason| {
            StoreError::Unavailable(format!("invalid custom monitor evidence: {reason}"))
        })?;
        self.insert_json_rows("custom_monitor_runs", vec![custom_monitor_run_row(run)])
            .await
    }

    async fn custom_monitor_runs(
        &self,
        filter: &QueryFilter,
        monitor_id: &str,
        before: Option<chrono::DateTime<chrono::Utc>>,
        limit: usize,
    ) -> Result<Vec<CustomMonitorRun>, StoreError> {
        let where_clause = custom_monitor_sql_filter(filter);
        let join = if where_clause.is_empty() {
            "WHERE"
        } else {
            "AND"
        };
        let before_clause = before.map_or_else(String::new, |value| {
            format!(
                " AND completed_at < {}",
                quote(&clickhouse_timestamp(&value))
            )
        });
        let rows = self
            .json_rows(format!(
                "SELECT payload FROM custom_monitor_runs FINAL {where_clause} {join} monitor_id = {}{before_clause} ORDER BY completed_at DESC, run_id DESC LIMIT {}",
                quote(monitor_id),
                limit.clamp(1, 200)
            ))
            .await?;
        let runs: Vec<CustomMonitorRun> = decode_payloads(rows)?;
        for run in &runs {
            run.validate().map_err(|reason| {
                StoreError::Unavailable(format!(
                    "invalid custom monitor evidence in telemetry history: {reason}"
                ))
            })?;
        }
        Ok(runs)
    }

    async fn top_queries(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryObservation>, StoreError> {
        Ok(self.top_query_projection(filter, limit).await?.observations)
    }

    async fn top_query_projection(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<TopQueryProjection, StoreError> {
        let where_clause = sql_filter(filter);
        let evidence =
            recent_evidence_per_scope(self.query_collection_evidence(filter, 10_000).await?, 3);
        if evidence.is_empty() {
            return Ok(TopQueryProjection::default());
        }
        let collection_ids = evidence
            .iter()
            .map(|run| quote(&run.collection_id))
            .collect::<Vec<_>>()
            .join(", ");
        let collection_clause = if where_clause.is_empty() {
            "WHERE"
        } else {
            "AND"
        };
        const MAX_RANKING_ROWS: usize = 20_000;
        let rows = self
            .json_rows(format!(
                "SELECT payload FROM query_observations FINAL {where_clause} {collection_clause} collection_id IN ({collection_ids}) ORDER BY observed_at DESC LIMIT {}",
                MAX_RANKING_ROWS + 1
            ))
            .await?;
        if rows.len() > MAX_RANKING_ROWS {
            return Err(StoreError::Unavailable(
                "top-query evidence exceeds the bounded ranking window; narrow the database scope"
                    .into(),
            ));
        }
        Ok(project_query_deltas(
            decode_payloads(rows)?,
            evidence,
            limit,
        ))
    }

    async fn database_scopes(
        &self,
        filter: &QueryFilter,
    ) -> Result<Vec<DatabaseScope>, StoreError> {
        let rows = self
            .json_rows(format!(
                "SELECT DISTINCT project_id, environment, engine, instance_id, database_name FROM ( \
                 SELECT project_id, environment, engine, instance_id, database_name FROM query_observations \
                 UNION ALL \
                 SELECT project_id, environment, engine, instance_id, database_name FROM query_collection_evidence \
                 UNION ALL \
                 SELECT project_id, environment, engine, instance_id, database_name FROM monitoring_samples \
                 UNION ALL \
                 SELECT project_id, environment, engine, instance_id, database_name FROM active_sessions \
                 UNION ALL \
                 SELECT project_id, environment, engine, connection_id AS instance_id, database_name FROM custom_monitor_runs \
                 ) {} ORDER BY environment, instance_id, database_name",
                sql_filter(filter)
            ))
            .await?;
        rows.into_iter().map(scope_from_row).collect()
    }

    async fn monitoring_samples(
        &self,
        filter: &QueryFilter,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<MonitoringSample>, StoreError> {
        let where_clause = sql_filter(filter);
        let time_clause = if where_clause.is_empty() {
            "WHERE"
        } else {
            "AND"
        };
        let rows = self
            .json_rows(format!(
                "SELECT payload FROM monitoring_samples {where_clause} {time_clause} captured_at >= {} ORDER BY captured_at DESC LIMIT {}",
                quote(&clickhouse_timestamp(&since)),
                limit.clamp(1, 10_001)
            ))
            .await?;
        let mut samples: Vec<MonitoringSample> = decode_payloads(rows)?;
        samples.sort_by_key(|sample| sample.captured_at);
        Ok(samples)
    }

    async fn active_sessions(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<DatabaseSession>, StoreError> {
        let rows = self
            .json_rows(format!(
                "SELECT payload FROM active_sessions FINAL {} ORDER BY duration_ms DESC LIMIT {}",
                sql_filter(filter),
                limit.clamp(1, 1_000)
            ))
            .await?;
        decode_payloads(rows)
    }

    async fn is_ready(&self) -> bool {
        self.execute("SELECT 1").await.is_ok()
    }
}

fn recent_evidence_per_scope(
    mut evidence: Vec<QueryCollectionEvidence>,
    per_scope: usize,
) -> Vec<QueryCollectionEvidence> {
    evidence.sort_by_key(|run| {
        Reverse((
            run.collected_at,
            matches!(
                run.availability,
                blackbear_core_domain::EvidenceAvailability::Available
            ),
            matches!(
                run.coverage,
                blackbear_core_domain::EvidenceCoverage::Complete
            ),
            run.collection_id.clone(),
        ))
    });
    let mut counts: HashMap<DatabaseScope, usize> = HashMap::new();
    let mut seen = HashSet::new();
    evidence
        .into_iter()
        .filter(|run| {
            if !seen.insert((run.scope.clone(), run.collection_id.clone())) {
                return false;
            }
            let count = counts.entry(run.scope.clone()).or_default();
            if *count >= per_scope {
                return false;
            }
            *count += 1;
            true
        })
        .collect()
}

fn query_row(observation: QueryObservation) -> serde_json::Value {
    let payload = serde_json::to_string(&observation).expect("domain telemetry is serializable");
    serde_json::json!({ "project_id": observation.scope.project_id, "environment": observation.scope.environment, "engine": engine_name(&observation.scope.engine), "instance_id": observation.scope.instance_id, "database_name": observation.scope.database_name, "observed_at": clickhouse_timestamp(&observation.observed_at), "observation_id": observation.observation_id, "collection_id": observation.collection_id.unwrap_or_default(), "total_duration_ms": observation.total_duration_ms, "payload": payload })
}

fn collection_evidence_row(evidence: QueryCollectionEvidence) -> serde_json::Value {
    let payload = serde_json::to_string(&evidence).expect("collection evidence is serializable");
    serde_json::json!({ "project_id": evidence.scope.project_id, "environment": evidence.scope.environment, "engine": engine_name(&evidence.scope.engine), "instance_id": evidence.scope.instance_id, "database_name": evidence.scope.database_name, "collected_at": clickhouse_timestamp(&evidence.collected_at), "collection_id": evidence.collection_id, "payload": payload })
}

fn monitoring_row(sample: MonitoringSample) -> serde_json::Value {
    let payload = serde_json::to_string(&sample).expect("domain telemetry is serializable");
    serde_json::json!({ "project_id": sample.scope.project_id, "environment": sample.scope.environment, "engine": engine_name(&sample.scope.engine), "instance_id": sample.scope.instance_id, "database_name": sample.scope.database_name, "captured_at": clickhouse_timestamp(&sample.captured_at), "payload": payload })
}

fn session_row(session: DatabaseSession) -> serde_json::Value {
    let payload = serde_json::to_string(&session).expect("domain telemetry is serializable");
    serde_json::json!({ "project_id": session.scope.project_id, "environment": session.scope.environment, "engine": engine_name(&session.scope.engine), "instance_id": session.scope.instance_id, "database_name": session.scope.database_name, "observed_at": clickhouse_timestamp(&session.observed_at), "session_id": session.session_id, "duration_ms": session.duration_ms, "payload": payload })
}

fn custom_monitor_run_row(run: CustomMonitorRun) -> serde_json::Value {
    let payload = serde_json::to_string(&run).expect("domain telemetry is serializable");
    serde_json::json!({
        "project_id": run.scope.project_id,
        "environment": run.scope.environment,
        "engine": engine_name(&run.scope.engine),
        "connection_id": run.scope.instance_id,
        "database_name": run.scope.database_name,
        "monitor_id": run.monitor_id,
        "scheduled_at": clickhouse_timestamp(&run.scheduled_at),
        "completed_at": clickhouse_timestamp(&run.completed_at),
        "run_id": run.run_id,
        "payload": payload,
    })
}

fn clickhouse_timestamp(value: &chrono::DateTime<chrono::Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
}

fn decode_payloads<T: serde::de::DeserializeOwned>(
    rows: Vec<serde_json::Value>,
) -> Result<Vec<T>, StoreError> {
    rows.into_iter()
        .map(|row| {
            let payload = row
                .get("payload")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| {
                    StoreError::Unavailable("ClickHouse result did not include payload".into())
                })?;
            serde_json::from_str(payload).map_err(|error| {
                StoreError::Unavailable(format!("cannot deserialize telemetry payload: {error}"))
            })
        })
        .collect()
}

fn scope_from_row(row: serde_json::Value) -> Result<DatabaseScope, StoreError> {
    let value = |name: &str| {
        row.get(name)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| {
                StoreError::Unavailable(format!("ClickHouse scope result missing {name}"))
            })
    };
    let engine = match value("engine")?.as_str() {
        "postgresql" => DatabaseEngine::PostgreSql,
        "mssql" => DatabaseEngine::MicrosoftSqlServer,
        "clickhouse" => DatabaseEngine::ClickHouse,
        other => {
            return Err(StoreError::Unavailable(format!(
                "unknown database engine from ClickHouse: {other}"
            )));
        }
    };
    Ok(DatabaseScope {
        project_id: value("project_id")?,
        environment: value("environment")?,
        engine,
        instance_id: value("instance_id")?,
        database_name: value("database_name")?,
    })
}

fn sql_filter(filter: &QueryFilter) -> String {
    let mut clauses = Vec::new();
    if let Some(value) = &filter.project_id {
        clauses.push(format!("project_id = {}", quote(value)));
    }
    if let Some(values) = &filter.allowed_project_ids {
        if values.is_empty() {
            clauses.push("0".into());
        } else {
            clauses.push(format!(
                "project_id IN ({})",
                values
                    .iter()
                    .map(|value| quote(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    if let Some(values) = &filter.allowed_instance_ids {
        if values.is_empty() {
            clauses.push("0".into());
        } else {
            clauses.push(format!(
                "instance_id IN ({})",
                values
                    .iter()
                    .map(|value| quote(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    if let Some(value) = &filter.environment {
        clauses.push(format!("environment = {}", quote(value)));
    }
    if let Some(value) = &filter.engine {
        clauses.push(format!("engine = {}", quote(engine_name(value))));
    }
    if let Some(value) = &filter.instance_id {
        clauses.push(format!("instance_id = {}", quote(value)));
    }
    if let Some(value) = &filter.database_name {
        clauses.push(format!("database_name = {}", quote(value)));
    }
    if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    }
}

fn custom_monitor_sql_filter(filter: &QueryFilter) -> String {
    let mut clauses = Vec::new();
    if let Some(value) = &filter.project_id {
        clauses.push(format!("project_id = {}", quote(value)));
    }
    if let Some(values) = &filter.allowed_project_ids {
        if values.is_empty() {
            clauses.push("0".into());
        } else {
            clauses.push(format!(
                "project_id IN ({})",
                values
                    .iter()
                    .map(|value| quote(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    if let Some(values) = &filter.allowed_instance_ids {
        if values.is_empty() {
            clauses.push("0".into());
        } else {
            clauses.push(format!(
                "connection_id IN ({})",
                values
                    .iter()
                    .map(|value| quote(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    if let Some(value) = &filter.environment {
        clauses.push(format!("environment = {}", quote(value)));
    }
    if let Some(value) = &filter.engine {
        clauses.push(format!("engine = {}", quote(engine_name(value))));
    }
    if let Some(value) = &filter.instance_id {
        clauses.push(format!("connection_id = {}", quote(value)));
    }
    if let Some(value) = &filter.database_name {
        clauses.push(format!("database_name = {}", quote(value)));
    }
    if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    }
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}
fn engine_name(engine: &DatabaseEngine) -> &'static str {
    match engine {
        DatabaseEngine::PostgreSql => "postgresql",
        DatabaseEngine::MicrosoftSqlServer => "mssql",
        DatabaseEngine::ClickHouse => "clickhouse",
    }
}
fn is_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}
fn is_local_clickhouse_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.eq_ignore_ascii_case("clickhouse")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}
fn truncate_error(body: &str) -> &str {
    if body.len() <= 500 {
        return body;
    }
    let mut end = 500;
    while !body.is_char_boundary(end) {
        end -= 1;
    }
    &body[..end]
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("telemetry store is unavailable: {0}")]
    Unavailable(String),
    #[error("telemetry store schema is incompatible: {0}")]
    IncompatibleSchema(String),
}

#[derive(Clone, Debug, Default)]
pub struct QueryFilter {
    pub project_id: Option<String>,
    pub allowed_project_ids: Option<Vec<String>>,
    pub allowed_instance_ids: Option<Vec<String>>,
    pub environment: Option<String>,
    pub engine: Option<DatabaseEngine>,
    pub instance_id: Option<String>,
    pub database_name: Option<String>,
}

pub trait CollectionAdmission: Send {
    fn clone_box(&self) -> Box<dyn CollectionAdmission>;
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send>;
}

impl<T: Any + Clone + Send> CollectionAdmission for T {
    fn clone_box(&self) -> Box<dyn CollectionAdmission> {
        Box::new(self.clone())
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any + Send> {
        self
    }
}

pub type CollectionAdmissionPermit = Box<dyn CollectionAdmission>;

#[async_trait]
pub trait TelemetryRepository: Send + Sync {
    async fn prepare(&self) -> Result<(), StoreError> {
        Ok(())
    }

    /// Rejects collection before a connector touches the monitored database
    /// when the durable sink cannot safely accept the largest admitted batch.
    async fn reserve_collection(
        &self,
        _max_encoded_bytes: usize,
    ) -> Result<CollectionAdmissionPermit, StoreError> {
        Ok(Box::new(()))
    }

    async fn insert_queries(&self, observations: Vec<QueryObservation>) -> Result<(), StoreError>;

    async fn insert_query_collection_evidence(
        &self,
        evidence: QueryCollectionEvidence,
    ) -> Result<(), StoreError>;

    async fn insert_query_collection(
        &self,
        evidence: QueryCollectionEvidence,
        observations: Vec<QueryObservation>,
    ) -> Result<(), StoreError> {
        self.insert_queries(observations).await?;
        self.insert_query_collection_evidence(evidence).await
    }

    async fn insert_query_collection_with_admission(
        &self,
        admission: CollectionAdmissionPermit,
        evidence: QueryCollectionEvidence,
        observations: Vec<QueryObservation>,
    ) -> Result<(), StoreError> {
        drop(admission);
        self.insert_query_collection(evidence, observations).await
    }

    async fn query_collection_evidence(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryCollectionEvidence>, StoreError>;

    async fn insert_monitoring(&self, samples: Vec<MonitoringSample>) -> Result<(), StoreError>;

    async fn replace_sessions(&self, sessions: Vec<DatabaseSession>) -> Result<(), StoreError>;

    async fn insert_custom_monitor_run(&self, run: CustomMonitorRun) -> Result<(), StoreError> {
        drop(run);
        Err(StoreError::Unavailable(
            "custom monitor storage is not configured".into(),
        ))
    }

    async fn insert_custom_monitor_run_with_admission(
        &self,
        admission: CollectionAdmissionPermit,
        run: CustomMonitorRun,
    ) -> Result<(), StoreError> {
        drop(admission);
        self.insert_custom_monitor_run(run).await
    }

    async fn custom_monitor_runs(
        &self,
        filter: &QueryFilter,
        monitor_id: &str,
        before: Option<chrono::DateTime<chrono::Utc>>,
        limit: usize,
    ) -> Result<Vec<CustomMonitorRun>, StoreError> {
        let _ = (filter, monitor_id, before, limit);
        Ok(Vec::new())
    }

    async fn top_queries(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryObservation>, StoreError>;

    async fn top_query_projection(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<TopQueryProjection, StoreError> {
        Ok(TopQueryProjection {
            observations: self.top_queries(filter, limit).await?,
            suppressions: Vec::new(),
        })
    }

    async fn database_scopes(&self, filter: &QueryFilter)
    -> Result<Vec<DatabaseScope>, StoreError>;

    async fn monitoring_samples(
        &self,
        filter: &QueryFilter,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<MonitoringSample>, StoreError>;

    async fn active_sessions(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<DatabaseSession>, StoreError>;

    async fn is_ready(&self) -> bool;
}

#[derive(Default)]
pub struct InMemoryTelemetryRepository {
    observations: RwLock<Vec<QueryObservation>>,
    collection_evidence: RwLock<Vec<QueryCollectionEvidence>>,
    monitoring: RwLock<Vec<MonitoringSample>>,
    sessions: RwLock<Vec<DatabaseSession>>,
    custom_monitor_runs: RwLock<Vec<CustomMonitorRun>>,
}

#[async_trait]
impl TelemetryRepository for InMemoryTelemetryRepository {
    async fn insert_queries(&self, observations: Vec<QueryObservation>) -> Result<(), StoreError> {
        self.observations.write().await.extend(observations);
        Ok(())
    }

    async fn insert_query_collection_evidence(
        &self,
        evidence: QueryCollectionEvidence,
    ) -> Result<(), StoreError> {
        let mut rows = self.collection_evidence.write().await;
        rows.retain(|row| row.collection_id != evidence.collection_id);
        rows.push(evidence);
        Ok(())
    }

    async fn query_collection_evidence(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryCollectionEvidence>, StoreError> {
        let mut rows: Vec<_> = self
            .collection_evidence
            .read()
            .await
            .iter()
            .filter(|evidence| matches_filter(&evidence.scope, filter))
            .cloned()
            .collect();
        rows.sort_by_key(|evidence| Reverse(evidence.collected_at));
        rows.truncate(limit.min(1_000));
        Ok(rows)
    }

    async fn insert_monitoring(&self, samples: Vec<MonitoringSample>) -> Result<(), StoreError> {
        self.monitoring.write().await.extend(samples);
        Ok(())
    }

    async fn replace_sessions(&self, sessions: Vec<DatabaseSession>) -> Result<(), StoreError> {
        *self.sessions.write().await = sessions;
        Ok(())
    }

    async fn insert_custom_monitor_run(&self, run: CustomMonitorRun) -> Result<(), StoreError> {
        run.validate().map_err(|reason| {
            StoreError::Unavailable(format!("invalid custom monitor evidence: {reason}"))
        })?;
        let mut rows = self.custom_monitor_runs.write().await;
        rows.retain(|existing| existing.run_id != run.run_id);
        rows.push(run);
        Ok(())
    }

    async fn custom_monitor_runs(
        &self,
        filter: &QueryFilter,
        monitor_id: &str,
        before: Option<chrono::DateTime<chrono::Utc>>,
        limit: usize,
    ) -> Result<Vec<CustomMonitorRun>, StoreError> {
        let mut rows: Vec<_> = self
            .custom_monitor_runs
            .read()
            .await
            .iter()
            .filter(|run| {
                run.monitor_id == monitor_id
                    && before.is_none_or(|boundary| run.completed_at < boundary)
                    && matches_filter(&run.scope, filter)
            })
            .cloned()
            .collect();
        rows.sort_by_key(|run| Reverse((run.completed_at, run.run_id.clone())));
        rows.truncate(limit.clamp(1, 200));
        Ok(rows)
    }

    async fn top_queries(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryObservation>, StoreError> {
        Ok(self.top_query_projection(filter, limit).await?.observations)
    }

    async fn top_query_projection(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<TopQueryProjection, StoreError> {
        let observations: Vec<_> = self
            .observations
            .read()
            .await
            .iter()
            .filter(|observation| matches_filter(&observation.scope, filter))
            .cloned()
            .collect();
        let evidence = recent_evidence_per_scope(
            self.collection_evidence
                .read()
                .await
                .iter()
                .filter(|evidence| matches_filter(&evidence.scope, filter))
                .cloned()
                .collect(),
            3,
        );
        Ok(project_query_deltas(observations, evidence, limit))
    }

    async fn database_scopes(
        &self,
        filter: &QueryFilter,
    ) -> Result<Vec<DatabaseScope>, StoreError> {
        let mut scopes = Vec::new();
        for observation in self
            .observations
            .read()
            .await
            .iter()
            .filter(|observation| matches_filter(&observation.scope, filter))
        {
            if !scopes.contains(&observation.scope) {
                scopes.push(observation.scope.clone());
            }
        }
        for evidence in self
            .collection_evidence
            .read()
            .await
            .iter()
            .filter(|evidence| matches_filter(&evidence.scope, filter))
        {
            if !scopes.contains(&evidence.scope) {
                scopes.push(evidence.scope.clone());
            }
        }
        for sample in self
            .monitoring
            .read()
            .await
            .iter()
            .filter(|sample| matches_filter(&sample.scope, filter))
        {
            if !scopes.contains(&sample.scope) {
                scopes.push(sample.scope.clone());
            }
        }
        for session in self
            .sessions
            .read()
            .await
            .iter()
            .filter(|session| matches_filter(&session.scope, filter))
        {
            if !scopes.contains(&session.scope) {
                scopes.push(session.scope.clone());
            }
        }
        for run in self
            .custom_monitor_runs
            .read()
            .await
            .iter()
            .filter(|run| matches_filter(&run.scope, filter))
        {
            if !scopes.contains(&run.scope) {
                scopes.push(run.scope.clone());
            }
        }
        scopes.sort_by(|left, right| {
            (&left.environment, &left.instance_id, &left.database_name).cmp(&(
                &right.environment,
                &right.instance_id,
                &right.database_name,
            ))
        });
        Ok(scopes)
    }

    async fn monitoring_samples(
        &self,
        filter: &QueryFilter,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<MonitoringSample>, StoreError> {
        let mut samples: Vec<_> = self
            .monitoring
            .read()
            .await
            .iter()
            .filter(|sample| sample.captured_at >= since && matches_filter(&sample.scope, filter))
            .cloned()
            .collect();
        samples.sort_by_key(|sample| sample.captured_at);
        if samples.len() > limit.clamp(1, 10_001) {
            samples = samples.split_off(samples.len() - limit.clamp(1, 10_001));
        }
        Ok(samples)
    }

    async fn active_sessions(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<DatabaseSession>, StoreError> {
        let mut sessions: Vec<_> = self
            .sessions
            .read()
            .await
            .iter()
            .filter(|session| matches_filter(&session.scope, filter))
            .cloned()
            .collect();
        sessions.sort_by_key(|session| Reverse(session.duration_ms));
        sessions.truncate(limit.clamp(1, 1_000));
        Ok(sessions)
    }

    async fn is_ready(&self) -> bool {
        true
    }
}

fn matches_filter(scope: &DatabaseScope, filter: &QueryFilter) -> bool {
    filter
        .project_id
        .as_ref()
        .is_none_or(|project| project == &scope.project_id)
        && filter
            .allowed_project_ids
            .as_ref()
            .is_none_or(|projects| projects.contains(&scope.project_id))
        && filter
            .allowed_instance_ids
            .as_ref()
            .is_none_or(|instances| instances.contains(&scope.instance_id))
        && filter
            .environment
            .as_ref()
            .is_none_or(|environment| environment == &scope.environment)
        && filter
            .engine
            .as_ref()
            .is_none_or(|engine| engine == &scope.engine)
        && filter
            .instance_id
            .as_ref()
            .is_none_or(|instance| instance == &scope.instance_id)
        && filter
            .database_name
            .as_ref()
            .is_none_or(|database| database == &scope.database_name)
}

type QueryWindowKey = (
    DatabaseScope,
    String,
    Option<chrono::DateTime<chrono::Utc>>,
    chrono::DateTime<chrono::Utc>,
    Option<String>,
);

/// Converts immutable cumulative snapshots to interval deltas without crossing a reset epoch.
/// The first sample in every epoch is a baseline and is deliberately not represented as zero.
fn project_query_deltas(
    observations: Vec<QueryObservation>,
    evidence: Vec<QueryCollectionEvidence>,
    limit: usize,
) -> TopQueryProjection {
    let mut collections_by_scope: HashMap<DatabaseScope, Vec<QueryCollectionEvidence>> =
        HashMap::new();
    for run in evidence {
        collections_by_scope
            .entry(run.scope.clone())
            .or_default()
            .push(run);
    }
    for runs in collections_by_scope.values_mut() {
        runs.sort_by(|left, right| {
            (left.collected_at, &left.collection_id)
                .cmp(&(right.collected_at, &right.collection_id))
        });
        runs.dedup_by(|left, right| left.collection_id == right.collection_id);
    }
    let admitted_collections: HashSet<_> = collections_by_scope
        .iter()
        .flat_map(|(scope, runs)| {
            runs.iter()
                .map(|run| (scope.clone(), run.collection_id.clone()))
        })
        .collect();
    let mut by_collection_series: HashMap<
        (DatabaseScope, String, QuerySeriesIdentity),
        QueryObservation,
    > = HashMap::new();
    let mut direct_deltas = Vec::new();
    for observation in observations {
        let Some(collection_id) = observation.collection_id.clone() else {
            if observation.temporality == MetricTemporality::Delta {
                direct_deltas.push(observation);
            }
            continue;
        };
        if !admitted_collections.contains(&(observation.scope.clone(), collection_id.clone())) {
            continue;
        }
        let key = (
            observation.scope.clone(),
            collection_id,
            observation.series.clone(),
        );
        let replace = by_collection_series
            .get(&key)
            .is_none_or(|existing| observation.observed_at > existing.observed_at);
        if replace {
            by_collection_series.insert(key, observation);
        }
    }

    let mut deltas = Vec::new();
    let mut suppressions = Vec::new();
    for observation in direct_deltas {
        if observation
            .window_start
            .is_some_and(|start| start < observation.observed_at)
        {
            deltas.push(observation);
        } else {
            suppressions.push(QueryDeltaSuppression {
                scope: observation.scope,
                fingerprint: Some(observation.fingerprint),
                previous_collection_id: None,
                current_collection_id: observation.collection_id.unwrap_or_default(),
                reason: QueryDeltaSuppressionReason::InvalidWindowOrder,
                decreased_metrics: Vec::new(),
                previous_observed_at: observation.window_start,
                current_observed_at: Some(observation.observed_at),
                window_start: observation.window_start,
            });
        }
    }
    for (scope, runs) in &collections_by_scope {
        let Some(current_run) = runs.last() else {
            continue;
        };
        let current: HashMap<_, _> = by_collection_series
            .iter()
            .filter(|((row_scope, collection_id, _), _)| {
                row_scope == scope && collection_id == &current_run.collection_id
            })
            .map(|((_, _, series), row)| (series.clone(), row.clone()))
            .collect();
        if current_run.temporality == MetricTemporality::Delta {
            let mut valid = Vec::new();
            for observation in current.into_values() {
                if observation
                    .window_start
                    .is_some_and(|start| start < observation.observed_at)
                {
                    valid.push(observation);
                } else {
                    suppressions.push(QueryDeltaSuppression {
                        scope: observation.scope,
                        fingerprint: Some(observation.fingerprint),
                        previous_collection_id: None,
                        current_collection_id: current_run.collection_id.clone(),
                        reason: QueryDeltaSuppressionReason::InvalidWindowOrder,
                        decreased_metrics: Vec::new(),
                        previous_observed_at: observation.window_start,
                        current_observed_at: Some(observation.observed_at),
                        window_start: observation.window_start,
                    });
                }
            }
            let latest_window = valid
                .iter()
                .filter_map(|observation| {
                    observation
                        .window_start
                        .map(|start| (start, observation.observed_at))
                })
                .max();
            if let Some(window) = latest_window {
                deltas.extend(valid.into_iter().filter(|observation| {
                    observation.window_start == Some(window.0)
                        && observation.observed_at == window.1
                }));
            }
            continue;
        }
        let previous_run = runs.iter().rev().nth(1);
        let previous: HashMap<_, _> = previous_run
            .map(|run| {
                by_collection_series
                    .iter()
                    .filter(|((row_scope, collection_id, _), _)| {
                        row_scope == scope && collection_id == &run.collection_id
                    })
                    .map(|((_, _, series), row)| (series.clone(), row.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let older_series: HashSet<_> = runs
            .iter()
            .rev()
            .nth(2)
            .map(|run| {
                by_collection_series
                    .keys()
                    .filter(|(row_scope, collection_id, _)| {
                        row_scope == scope && collection_id == &run.collection_id
                    })
                    .map(|(_, _, series)| series.clone())
                    .collect()
            })
            .unwrap_or_default();
        let collection_reason = match previous_run {
            None => Some(QueryDeltaSuppressionReason::BaselinePending),
            Some(previous_run)
                if current_run.availability
                    != blackbear_core_domain::EvidenceAvailability::Available
                    || current_run.coverage
                        != blackbear_core_domain::EvidenceCoverage::Complete
                    || previous_run.availability
                        != blackbear_core_domain::EvidenceAvailability::Available
                    || previous_run.coverage
                        != blackbear_core_domain::EvidenceCoverage::Complete =>
            {
                Some(QueryDeltaSuppressionReason::CollectionGap)
            }
            Some(previous_run) if previous_run.source_epoch != current_run.source_epoch => {
                Some(QueryDeltaSuppressionReason::EpochChanged)
            }
            Some(_) => None,
        };
        for (series, current) in current {
            let previous_collection_id = previous_run.map(|run| run.collection_id.clone());
            let suppress =
                |reason: QueryDeltaSuppressionReason,
                 decreased_metrics: Vec<String>,
                 previous_observed_at: Option<chrono::DateTime<chrono::Utc>>,
                 suppressions: &mut Vec<QueryDeltaSuppression>| {
                    suppressions.push(QueryDeltaSuppression {
                        scope: scope.clone(),
                        fingerprint: Some(current.fingerprint.clone()),
                        previous_collection_id: previous_collection_id.clone(),
                        current_collection_id: current_run.collection_id.clone(),
                        reason,
                        decreased_metrics,
                        previous_observed_at,
                        current_observed_at: Some(current.observed_at),
                        window_start: current.window_start,
                    });
                };
            if let Some(reason) = collection_reason {
                suppress(reason, Vec::new(), None, &mut suppressions);
                continue;
            }
            let Some(previous) = previous.get(&series) else {
                suppress(
                    if older_series.contains(&series) {
                        QueryDeltaSuppressionReason::SeriesReappearedAfterGap
                    } else {
                        QueryDeltaSuppressionReason::BaselinePending
                    },
                    Vec::new(),
                    None,
                    &mut suppressions,
                );
                continue;
            };
            if current.observed_at <= previous.observed_at {
                suppress(
                    QueryDeltaSuppressionReason::InvalidWindowOrder,
                    Vec::new(),
                    Some(previous.observed_at),
                    &mut suppressions,
                );
                continue;
            }
            if current.calls < previous.calls
                || current.total_duration_ms < previous.total_duration_ms
                || current.rows < previous.rows
            {
                let mut decreased_metrics = Vec::new();
                if current.calls < previous.calls {
                    decreased_metrics.push("calls".into());
                }
                if current.total_duration_ms < previous.total_duration_ms {
                    decreased_metrics.push("total_duration_ms".into());
                }
                if current.rows < previous.rows {
                    decreased_metrics.push("rows".into());
                }
                suppress(
                    QueryDeltaSuppressionReason::CounterDecreased,
                    decreased_metrics,
                    Some(previous.observed_at),
                    &mut suppressions,
                );
                continue;
            }
            let mut delta = current;
            delta.observation_id =
                format!("delta:{}:{}", previous.observation_id, delta.observation_id);
            delta.window_start = Some(previous.observed_at);
            delta.temporality = MetricTemporality::Delta;
            delta.calls -= previous.calls;
            delta.total_duration_ms -= previous.total_duration_ms;
            delta.rows -= previous.rows;
            deltas.push(delta);
        }
        if collection_reason.is_none() {
            for (series, previous) in previous {
                let exists_now = by_collection_series.contains_key(&(
                    scope.clone(),
                    current_run.collection_id.clone(),
                    series,
                ));
                if !exists_now {
                    suppressions.push(QueryDeltaSuppression {
                        scope: scope.clone(),
                        fingerprint: Some(previous.fingerprint),
                        previous_collection_id: previous_run.map(|run| run.collection_id.clone()),
                        current_collection_id: current_run.collection_id.clone(),
                        reason: QueryDeltaSuppressionReason::SeriesMissingOrEvicted,
                        decreased_metrics: Vec::new(),
                        previous_observed_at: Some(previous.observed_at),
                        current_observed_at: Some(current_run.collected_at),
                        window_start: previous.window_start,
                    });
                }
            }
        }
    }

    let mut aggregated: HashMap<QueryWindowKey, QueryObservation> = HashMap::new();
    let mut invalid_aggregates = HashSet::new();
    for delta in deltas {
        let key = (
            delta.scope.clone(),
            delta.fingerprint.clone(),
            delta.window_start,
            delta.observed_at,
            delta.source_epoch.clone(),
        );
        if invalid_aggregates.contains(&key) {
            continue;
        }
        if !delta.total_duration_ms.is_finite() || delta.total_duration_ms < 0.0 {
            suppressions.push(QueryDeltaSuppression {
                scope: delta.scope,
                fingerprint: Some(delta.fingerprint),
                previous_collection_id: None,
                current_collection_id: delta.collection_id.unwrap_or_default(),
                reason: QueryDeltaSuppressionReason::InvalidNumericEvidence,
                decreased_metrics: Vec::new(),
                previous_observed_at: delta.window_start,
                current_observed_at: Some(delta.observed_at),
                window_start: delta.window_start,
            });
            continue;
        }
        if let Some(total) = aggregated.get_mut(&key) {
            let calls = total.calls.checked_add(delta.calls);
            let rows = total.rows.checked_add(delta.rows);
            let duration = total.total_duration_ms + delta.total_duration_ms;
            if calls.is_none() || rows.is_none() || !duration.is_finite() {
                aggregated.remove(&key);
                invalid_aggregates.insert(key);
                suppressions.push(QueryDeltaSuppression {
                    scope: delta.scope,
                    fingerprint: Some(delta.fingerprint),
                    previous_collection_id: None,
                    current_collection_id: delta.collection_id.unwrap_or_default(),
                    reason: QueryDeltaSuppressionReason::AggregationOverflow,
                    decreased_metrics: Vec::new(),
                    previous_observed_at: delta.window_start,
                    current_observed_at: Some(delta.observed_at),
                    window_start: delta.window_start,
                });
                continue;
            }
            total.calls = calls.expect("checked above");
            total.total_duration_ms = duration;
            total.rows = rows.expect("checked above");
        } else {
            let mut total = delta;
            total.series = QuerySeriesIdentity {
                source: "blackbear.delta_aggregate".into(),
                native_query_id: total.fingerprint.clone(),
                native_statement_id: None,
                native_user_id: None,
                native_database_id: None,
            };
            aggregated.insert(key, total);
        }
    }

    let mut ranked: Vec<_> = aggregated.into_values().collect();
    ranked.sort_by(|left, right| {
        right
            .total_duration_ms
            .partial_cmp(&left.total_duration_ms)
            .unwrap_or(Ordering::Equal)
    });
    ranked.truncate(limit.min(10_000));
    TopQueryProjection {
        observations: ranked,
        suppressions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use blackbear_core_domain::{
        CancellationState, CustomMonitorRunKind, CustomMonitorTemplate, DatabaseEngine,
        DatabaseScope, EvidenceAvailability, EvidenceCoverage, ThresholdState,
    };
    use chrono::Utc;

    #[test]
    fn clickhouse_credentials_require_encrypted_or_loopback_transport() {
        assert!(
            ClickHouseTelemetryRepository::new("http://clickhouse.internal:8123", "default")
                .is_err()
        );
        assert!(
            ClickHouseTelemetryRepository::new(
                "http://monitor:secret@clickhouse.internal:8123",
                "default"
            )
            .is_err()
        );

        let local = ClickHouseTelemetryRepository::new("http://127.0.0.1:8123", "default")
            .expect("valid endpoint");
        assert!(local.with_credentials("monitor", "secret").is_ok());

        let encrypted =
            ClickHouseTelemetryRepository::new("https://clickhouse.internal:8443", "default")
                .expect("valid endpoint");
        assert!(encrypted.with_credentials("monitor", "secret").is_ok());
    }

    fn observation(id: &str, total_duration_ms: f64) -> QueryObservation {
        let observed_at = Utc::now();
        QueryObservation {
            observation_id: id.into(),
            collection_id: None,
            observed_at,
            window_start: Some(observed_at - chrono::Duration::seconds(1)),
            scope: DatabaseScope {
                project_id: "test-project".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "local".into(),
                database_name: "postgres".into(),
            },
            series: QuerySeriesIdentity {
                source: "fixture".into(),
                native_query_id: id.into(),
                native_statement_id: None,
                native_user_id: None,
                native_database_id: None,
            },
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            fingerprint: id.into(),
            normalized_sql: "select ?".into(),
            calls: 1,
            total_duration_ms,
            rows: 1,
        }
    }

    fn monitoring_sample(captured_at: chrono::DateTime<Utc>) -> MonitoringSample {
        MonitoringSample {
            captured_at,
            scope: observation("scope", 1.0).scope,
            cpu_percent: 10.0,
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

    #[tokio::test]
    async fn monitoring_history_enforces_time_and_point_bounds() {
        let repository = InMemoryTelemetryRepository::default();
        let base = chrono::DateTime::from_timestamp(1_000, 0).expect("valid fixture");
        repository
            .insert_monitoring(vec![
                monitoring_sample(base),
                monitoring_sample(base + chrono::Duration::seconds(1)),
                monitoring_sample(base + chrono::Duration::seconds(2)),
            ])
            .await
            .expect("monitoring fixtures should insert");

        let samples = repository
            .monitoring_samples(
                &QueryFilter::default(),
                base + chrono::Duration::seconds(1),
                1,
            )
            .await
            .expect("bounded monitoring query should succeed");

        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].captured_at, base + chrono::Duration::seconds(2));
    }

    fn cumulative_observation(
        id: &str,
        second: i64,
        epoch: &str,
        calls: u64,
        duration: f64,
        rows: u64,
    ) -> QueryObservation {
        let mut value = observation(id, duration);
        value.observed_at = chrono::DateTime::from_timestamp(second, 0).expect("valid fixture");
        value.window_start = None;
        value.collection_id = Some(id.into());
        value.series.native_query_id = "native-query-1".into();
        value.fingerprint = "same-query".into();
        value.source_epoch = Some(epoch.into());
        value.temporality = MetricTemporality::Cumulative;
        value.calls = calls;
        value.rows = rows;
        value
    }

    async fn insert_committed_cumulative(
        repository: &InMemoryTelemetryRepository,
        observations: Vec<QueryObservation>,
    ) {
        for observation in observations {
            let collection_id = observation
                .collection_id
                .clone()
                .expect("cumulative fixture has a collection ID");
            repository
                .insert_query_collection(
                    QueryCollectionEvidence {
                        collection_id,
                        collected_at: observation.observed_at,
                        scope: observation.scope.clone(),
                        connector: "fixture".into(),
                        engine_version: "fixture".into(),
                        engine_variant: None,
                        engine_edition: None,
                        support_state: "supported".into(),
                        discovery_schema_version: 1,
                        capabilities: Vec::new(),
                        source_epoch: observation.source_epoch.clone(),
                        temporality: MetricTemporality::Cumulative,
                        availability: blackbear_core_domain::EvidenceAvailability::Available,
                        coverage: blackbear_core_domain::EvidenceCoverage::Complete,
                        reason_code: None,
                        observation_count: 1,
                    },
                    vec![observation],
                )
                .await
                .expect("committed fixture should insert");
        }
    }

    #[tokio::test]
    async fn cumulative_first_sample_is_a_baseline_not_zero() {
        let repository = InMemoryTelemetryRepository::default();
        insert_committed_cumulative(
            &repository,
            vec![cumulative_observation(
                "baseline", 1, "epoch-a", 10, 100.0, 20,
            )],
        )
        .await;

        assert!(
            repository
                .top_queries(&QueryFilter::default(), 10)
                .await
                .expect("query should succeed")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn cumulative_samples_produce_exact_same_epoch_delta() {
        let repository = InMemoryTelemetryRepository::default();
        insert_committed_cumulative(
            &repository,
            vec![
                cumulative_observation("first", 1, "epoch-a", 10, 100.0, 20),
                cumulative_observation("second", 2, "epoch-a", 14, 135.5, 29),
            ],
        )
        .await;

        let result = repository
            .top_queries(&QueryFilter::default(), 10)
            .await
            .expect("query should succeed");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].calls, 4);
        assert_eq!(result[0].total_duration_ms, 35.5);
        assert_eq!(result[0].rows, 9);
        assert_eq!(
            result[0].window_start,
            Some(chrono::DateTime::from_timestamp(1, 0).expect("valid fixture"))
        );
    }

    #[tokio::test]
    async fn reset_epoch_never_crosses_and_counter_decrease_rebaselines() {
        let repository = InMemoryTelemetryRepository::default();
        insert_committed_cumulative(
            &repository,
            vec![
                cumulative_observation("old", 1, "epoch-a", 100, 500.0, 100),
                cumulative_observation("reset", 2, "epoch-b", 10, 50.0, 10),
                cumulative_observation("decrease", 3, "epoch-b", 5, 25.0, 5),
                cumulative_observation("after", 4, "epoch-b", 8, 40.0, 9),
            ],
        )
        .await;

        let result = repository
            .top_queries(&QueryFilter::default(), 10)
            .await
            .expect("query should succeed");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].calls, 3);
        assert_eq!(result[0].total_duration_ms, 15.0);
        assert_eq!(result[0].rows, 4);
    }

    #[tokio::test]
    async fn replaying_the_same_snapshot_is_idempotent() {
        let repository = InMemoryTelemetryRepository::default();
        let first = cumulative_observation("first", 1, "epoch-a", 10, 100.0, 20);
        let second = cumulative_observation("second", 2, "epoch-a", 14, 140.0, 30);
        insert_committed_cumulative(&repository, vec![first, second.clone(), second]).await;

        let result = repository
            .top_queries(&QueryFilter::default(), 10)
            .await
            .expect("query should succeed");
        assert_eq!(result[0].calls, 4);
        assert_eq!(result[0].total_duration_ms, 40.0);
    }

    #[test]
    fn overlapping_delta_interval_uses_the_newest_committed_collection() {
        let scope = observation("stable-interval", 1.0).scope;
        let mut older = observation("stable-interval", 10.0);
        older.scope = scope.clone();
        older.collection_id = Some("older".into());
        older.observed_at = chrono::DateTime::from_timestamp(10, 0).expect("valid fixture");
        older.window_start = chrono::DateTime::from_timestamp(5, 0);
        let mut newer = older.clone();
        newer.collection_id = Some("newer".into());
        newer.total_duration_ms = 25.0;
        newer.calls = 3;

        let evidence = [("older", 11), ("newer", 12)]
            .into_iter()
            .map(
                |(collection_id, collected_second)| QueryCollectionEvidence {
                    collection_id: collection_id.into(),
                    collected_at: chrono::DateTime::from_timestamp(collected_second, 0)
                        .expect("valid fixture"),
                    scope: scope.clone(),
                    connector: "mssql".into(),
                    engine_version: "16.0".into(),
                    engine_variant: None,
                    engine_edition: None,
                    support_state: "preview".into(),
                    discovery_schema_version: 1,
                    capabilities: Vec::new(),
                    source_epoch: None,
                    temporality: MetricTemporality::Delta,
                    availability: blackbear_core_domain::EvidenceAvailability::Available,
                    coverage: blackbear_core_domain::EvidenceCoverage::Partial,
                    reason_code: Some("query_store_recent_window_bounded".into()),
                    observation_count: 1,
                },
            )
            .collect();

        let result = project_query_deltas(vec![newer, older], evidence, 10);
        assert_eq!(result.observations.len(), 1);
        assert_eq!(result.observations[0].calls, 3);
        assert_eq!(result.observations[0].total_duration_ms, 25.0);
    }

    #[test]
    fn delta_ranking_uses_only_the_latest_exact_source_interval() {
        let scope = observation("scope", 1.0).scope;
        let mut old = observation("old-heavy", 10_000.0);
        old.scope = scope.clone();
        old.collection_id = Some("current".into());
        old.window_start = chrono::DateTime::from_timestamp(1, 0);
        old.observed_at = chrono::DateTime::from_timestamp(2, 0).expect("valid fixture");
        let mut latest = observation("latest-small", 1.0);
        latest.scope = scope.clone();
        latest.collection_id = Some("current".into());
        latest.window_start = chrono::DateTime::from_timestamp(2, 0);
        latest.observed_at = chrono::DateTime::from_timestamp(3, 0).expect("valid fixture");
        let evidence = QueryCollectionEvidence {
            collection_id: "current".into(),
            collected_at: chrono::DateTime::from_timestamp(4, 0).expect("valid fixture"),
            scope,
            connector: "mssql".into(),
            engine_version: "16".into(),
            engine_variant: None,
            engine_edition: None,
            support_state: "preview".into(),
            discovery_schema_version: 1,
            capabilities: Vec::new(),
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            availability: blackbear_core_domain::EvidenceAvailability::Available,
            coverage: blackbear_core_domain::EvidenceCoverage::Partial,
            reason_code: Some("query_store_recent_window_bounded".into()),
            observation_count: 2,
        };
        let projection = project_query_deltas(vec![old, latest], vec![evidence], 10);
        assert_eq!(projection.observations.len(), 1);
        assert_eq!(projection.observations[0].observation_id, "latest-small");
    }

    #[test]
    fn delta_rows_without_a_valid_exact_window_are_explicitly_suppressed() {
        let scope = observation("scope", 1.0).scope;
        let observed_at = chrono::DateTime::from_timestamp(10, 0).expect("valid fixture");
        let mut missing = observation("missing-window", 10.0);
        missing.scope = scope.clone();
        missing.collection_id = Some("current".into());
        missing.window_start = None;
        missing.observed_at = observed_at;
        let mut reversed = observation("reversed-window", 20.0);
        reversed.scope = scope.clone();
        reversed.collection_id = Some("current".into());
        reversed.window_start = Some(observed_at);
        reversed.observed_at = observed_at;
        let evidence = QueryCollectionEvidence {
            collection_id: "current".into(),
            collected_at: observed_at + chrono::Duration::seconds(1),
            scope,
            connector: "mssql".into(),
            engine_version: "16".into(),
            engine_variant: None,
            engine_edition: None,
            support_state: "preview".into(),
            discovery_schema_version: 1,
            capabilities: Vec::new(),
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            availability: blackbear_core_domain::EvidenceAvailability::Available,
            coverage: blackbear_core_domain::EvidenceCoverage::Complete,
            reason_code: None,
            observation_count: 2,
        };

        let projection = project_query_deltas(vec![missing, reversed], vec![evidence], 10);
        assert!(projection.observations.is_empty());
        assert_eq!(projection.suppressions.len(), 2);
        assert!(projection.suppressions.iter().all(|suppression| {
            suppression.reason == QueryDeltaSuppressionReason::InvalidWindowOrder
                && suppression.current_observed_at == Some(observed_at)
        }));
    }

    #[test]
    fn invalid_delta_rows_do_not_contaminate_a_valid_latest_window() {
        let scope = observation("scope", 1.0).scope;
        let mut valid = observation("valid", 10.0);
        valid.scope = scope.clone();
        valid.collection_id = Some("current".into());
        valid.window_start = chrono::DateTime::from_timestamp(9, 0);
        valid.observed_at = chrono::DateTime::from_timestamp(10, 0).expect("valid fixture");
        let mut invalid = observation("invalid", 20.0);
        invalid.scope = scope.clone();
        invalid.collection_id = Some("current".into());
        invalid.window_start = None;
        invalid.observed_at = valid.observed_at;
        let evidence = QueryCollectionEvidence {
            collection_id: "current".into(),
            collected_at: chrono::DateTime::from_timestamp(11, 0).expect("valid fixture"),
            scope,
            connector: "mssql".into(),
            engine_version: "16".into(),
            engine_variant: None,
            engine_edition: None,
            support_state: "preview".into(),
            discovery_schema_version: 1,
            capabilities: Vec::new(),
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            availability: blackbear_core_domain::EvidenceAvailability::Available,
            coverage: blackbear_core_domain::EvidenceCoverage::Complete,
            reason_code: None,
            observation_count: 2,
        };

        let projection = project_query_deltas(vec![valid, invalid], vec![evidence], 10);
        assert_eq!(projection.observations.len(), 1);
        assert_eq!(projection.observations[0].observation_id, "valid");
        assert_eq!(projection.suppressions.len(), 1);
        assert_eq!(
            projection.suppressions[0].reason,
            QueryDeltaSuppressionReason::InvalidWindowOrder
        );
    }

    fn cumulative_evidence(
        collection_id: &str,
        second: i64,
        scope: &DatabaseScope,
        observation_count: usize,
    ) -> QueryCollectionEvidence {
        QueryCollectionEvidence {
            collection_id: collection_id.into(),
            collected_at: chrono::DateTime::from_timestamp(second, 0).expect("valid fixture"),
            scope: scope.clone(),
            connector: "postgresql".into(),
            engine_version: "16".into(),
            engine_variant: None,
            engine_edition: None,
            support_state: "supported".into(),
            discovery_schema_version: 1,
            capabilities: Vec::new(),
            source_epoch: Some("epoch-a".into()),
            temporality: MetricTemporality::Cumulative,
            availability: blackbear_core_domain::EvidenceAvailability::Available,
            coverage: blackbear_core_domain::EvidenceCoverage::Complete,
            reason_code: None,
            observation_count,
        }
    }

    #[test]
    fn terminal_success_wins_over_replayed_planned_gap_for_the_same_attempt() {
        let scope = observation("scope", 1.0).scope;
        let mut success = cumulative_evidence("attempt-one", 2, &scope, 1);
        let mut planned = success.clone();
        planned.collected_at = chrono::DateTime::from_timestamp(1, 0).expect("valid fixture");
        planned.availability = blackbear_core_domain::EvidenceAvailability::Unknown;
        planned.coverage = blackbear_core_domain::EvidenceCoverage::Skipped;
        planned.reason_code = Some("collection_attempt_interrupted".into());
        planned.observation_count = 0;
        success.reason_code = None;
        let selected = recent_evidence_per_scope(vec![planned, success.clone()], 3);
        assert_eq!(selected, vec![success]);
    }

    #[test]
    fn counter_decrease_is_typed_suppression_not_a_zero_delta() {
        let previous = cumulative_observation("previous", 1, "epoch-a", 10, 100.0, 20);
        let current = cumulative_observation("current", 2, "epoch-a", 9, 90.0, 19);
        let scope = current.scope.clone();
        let projection = project_query_deltas(
            vec![previous, current],
            vec![
                cumulative_evidence("previous", 1, &scope, 1),
                cumulative_evidence("current", 2, &scope, 1),
            ],
            10,
        );
        assert!(projection.observations.is_empty());
        assert_eq!(projection.suppressions.len(), 1);
        assert_eq!(
            projection.suppressions[0].reason,
            QueryDeltaSuppressionReason::CounterDecreased
        );
        assert_eq!(
            projection.suppressions[0].decreased_metrics,
            vec!["calls", "total_duration_ms", "rows"]
        );
    }

    #[test]
    fn disappeared_then_reappeared_series_must_rebaseline() {
        let first = cumulative_observation("first", 1, "epoch-a", 10, 100.0, 20);
        let third = cumulative_observation("third", 3, "epoch-a", 30, 300.0, 60);
        let scope = first.scope.clone();
        let projection = project_query_deltas(
            vec![first, third],
            vec![
                cumulative_evidence("first", 1, &scope, 1),
                cumulative_evidence("missing", 2, &scope, 0),
                cumulative_evidence("third", 3, &scope, 1),
            ],
            10,
        );
        assert!(projection.observations.is_empty());
        assert!(
            projection
                .suppressions
                .iter()
                .any(|item| item.reason == QueryDeltaSuppressionReason::SeriesReappearedAfterGap)
        );
    }

    #[test]
    fn valid_and_suppressed_series_are_reported_together_without_contamination() {
        let mut previous_valid = cumulative_observation("previous", 1, "epoch-a", 10, 100.0, 20);
        previous_valid.series.native_query_id = "valid".into();
        previous_valid.fingerprint = "valid".into();
        let mut current_valid = cumulative_observation("current", 2, "epoch-a", 13, 130.0, 26);
        current_valid.series.native_query_id = "valid".into();
        current_valid.fingerprint = "valid".into();
        let mut previous_reset = previous_valid.clone();
        previous_reset.series.native_query_id = "reset".into();
        previous_reset.fingerprint = "reset".into();
        previous_reset.calls = 50;
        let mut current_reset = current_valid.clone();
        current_reset.series.native_query_id = "reset".into();
        current_reset.fingerprint = "reset".into();
        current_reset.calls = 2;
        let scope = current_valid.scope.clone();
        let projection = project_query_deltas(
            vec![previous_valid, current_valid, previous_reset, current_reset],
            vec![
                cumulative_evidence("previous", 1, &scope, 2),
                cumulative_evidence("current", 2, &scope, 2),
            ],
            10,
        );
        assert_eq!(projection.observations.len(), 1);
        assert_eq!(projection.observations[0].calls, 3);
        assert!(
            projection
                .suppressions
                .iter()
                .any(|item| item.reason == QueryDeltaSuppressionReason::CounterDecreased)
        );
    }

    #[test]
    fn checked_aggregation_suppresses_integer_overflow() {
        let observed_at = chrono::DateTime::from_timestamp(10, 0).expect("valid fixture");
        let mut first = observation("same", 1.0);
        first.observed_at = observed_at;
        first.window_start = chrono::DateTime::from_timestamp(9, 0);
        first.calls = u64::MAX;
        first.rows = u64::MAX;
        let mut second = first.clone();
        second.observation_id = "second".into();
        second.calls = 1;
        second.rows = 1;
        let projection = project_query_deltas(vec![first, second], Vec::new(), 10);
        assert!(projection.observations.is_empty());
        assert!(
            projection
                .suppressions
                .iter()
                .any(|item| item.reason == QueryDeltaSuppressionReason::AggregationOverflow)
        );
    }

    #[test]
    fn single_invalid_numeric_delta_is_suppressed() {
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0] {
            let mut value = observation("invalid", invalid);
            value.observed_at = chrono::DateTime::from_timestamp(10, 0).expect("valid fixture");
            value.window_start = chrono::DateTime::from_timestamp(9, 0);
            let projection = project_query_deltas(vec![value], Vec::new(), 10);
            assert!(projection.observations.is_empty());
            assert!(projection.suppressions.iter().any(|item| {
                item.reason == QueryDeltaSuppressionReason::InvalidNumericEvidence
            }));
        }
    }

    #[tokio::test]
    async fn latest_interval_is_not_ranked_with_an_older_heavier_window() {
        let repository = InMemoryTelemetryRepository::default();
        insert_committed_cumulative(
            &repository,
            vec![
                cumulative_observation("first", 1, "epoch-a", 1, 1.0, 1),
                cumulative_observation("heavy", 2, "epoch-a", 1_001, 10_001.0, 1_001),
                cumulative_observation("latest", 3, "epoch-a", 1_002, 10_002.0, 1_002),
            ],
        )
        .await;
        let projection = repository
            .top_query_projection(&QueryFilter::default(), 10)
            .await
            .expect("projection succeeds");
        assert_eq!(projection.observations.len(), 1);
        assert_eq!(projection.observations[0].calls, 1);
        assert_eq!(projection.observations[0].total_duration_ms, 1.0);
    }

    #[tokio::test]
    async fn an_unavailable_intervening_collection_breaks_delta_adjacency() {
        let repository = InMemoryTelemetryRepository::default();
        let first = cumulative_observation("first", 1, "epoch-a", 10, 100.0, 20);
        let third = cumulative_observation("third", 3, "epoch-a", 30, 300.0, 60);
        insert_committed_cumulative(&repository, vec![first.clone()]).await;
        repository
            .insert_query_collection(
                QueryCollectionEvidence {
                    collection_id: "missing-series".into(),
                    collected_at: chrono::DateTime::from_timestamp(2, 0).expect("valid fixture"),
                    scope: first.scope,
                    connector: "fixture".into(),
                    engine_version: "fixture".into(),
                    engine_variant: None,
                    engine_edition: None,
                    support_state: "supported".into(),
                    discovery_schema_version: 1,
                    capabilities: Vec::new(),
                    source_epoch: Some("epoch-a".into()),
                    temporality: MetricTemporality::Cumulative,
                    availability: blackbear_core_domain::EvidenceAvailability::Unavailable,
                    coverage: blackbear_core_domain::EvidenceCoverage::Skipped,
                    reason_code: Some("source_unavailable".into()),
                    observation_count: 0,
                },
                Vec::new(),
            )
            .await
            .expect("empty committed collection should insert");
        insert_committed_cumulative(&repository, vec![third]).await;

        assert!(
            repository
                .top_queries(&QueryFilter::default(), 10)
                .await
                .expect("query should succeed")
                .is_empty(),
            "reappearing cumulative series must establish a new baseline"
        );
    }

    #[tokio::test]
    async fn top_queries_are_sorted_by_total_duration() {
        let repository = InMemoryTelemetryRepository::default();
        repository
            .insert_queries(vec![observation("fast", 1.0), observation("slow", 20.0)])
            .await
            .expect("insert should succeed");

        let result = repository
            .top_queries(&QueryFilter::default(), 1)
            .await
            .expect("query should succeed");

        assert_eq!(result[0].observation_id, "slow");
    }

    #[tokio::test]
    async fn top_queries_honor_environment_scope() {
        let repository = InMemoryTelemetryRepository::default();
        let mut production = observation("production", 10.0);
        production.scope.environment = "production".into();
        let mut staging = observation("staging", 20.0);
        staging.scope.environment = "staging".into();
        repository
            .insert_queries(vec![production, staging])
            .await
            .expect("insert should succeed");

        let result = repository
            .top_queries(
                &QueryFilter {
                    environment: Some("production".into()),
                    ..QueryFilter::default()
                },
                10,
            )
            .await
            .expect("query should succeed");

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].observation_id, "production");
    }

    #[tokio::test]
    async fn top_queries_honor_project_scope() {
        let repository = InMemoryTelemetryRepository::default();
        let mut commerce = observation("commerce", 10.0);
        commerce.scope.project_id = "commerce-platform".into();
        let mut data = observation("data", 20.0);
        data.scope.project_id = "data-platform".into();
        repository
            .insert_queries(vec![commerce, data])
            .await
            .expect("insert should succeed");

        let result = repository
            .top_queries(
                &QueryFilter {
                    project_id: Some("commerce-platform".into()),
                    ..QueryFilter::default()
                },
                10,
            )
            .await
            .expect("query should succeed");

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].observation_id, "commerce");
    }

    #[tokio::test]
    async fn top_queries_enforce_database_resource_access() {
        let repository = InMemoryTelemetryRepository::default();
        let mut allowed = observation("allowed", 10.0);
        allowed.scope.instance_id = "connection-allowed".into();
        let mut denied = observation("denied", 20.0);
        denied.scope.instance_id = "connection-denied".into();
        repository
            .insert_queries(vec![allowed, denied])
            .await
            .expect("insert should succeed");

        let result = repository
            .top_queries(
                &QueryFilter {
                    allowed_instance_ids: Some(vec!["connection-allowed".into()]),
                    ..QueryFilter::default()
                },
                10,
            )
            .await
            .expect("query should succeed");

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].observation_id, "allowed");
    }

    #[tokio::test]
    async fn top_queries_enforce_allowed_projects() {
        let repository = InMemoryTelemetryRepository::default();
        let mut commerce = observation("commerce", 10.0);
        commerce.scope.project_id = "commerce-platform".into();
        let mut data = observation("data", 20.0);
        data.scope.project_id = "data-platform".into();
        repository
            .insert_queries(vec![commerce, data])
            .await
            .expect("insert should succeed");

        let result = repository
            .top_queries(
                &QueryFilter {
                    allowed_project_ids: Some(vec!["data-platform".into()]),
                    ..QueryFilter::default()
                },
                10,
            )
            .await
            .expect("query should succeed");

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].observation_id, "data");
    }

    #[test]
    fn clickhouse_filter_escapes_values_and_denies_an_empty_project_set() {
        let filter = QueryFilter {
            project_id: Some("project' OR 1=1 --".into()),
            allowed_project_ids: Some(Vec::new()),
            ..QueryFilter::default()
        };
        let sql = sql_filter(&filter);
        assert!(sql.contains("project_id = 'project\\' OR 1=1 --'"));
        assert!(sql.contains("AND 0"));
    }

    #[test]
    fn clickhouse_database_name_is_strictly_validated() {
        assert!(ClickHouseTelemetryRepository::new("http://localhost:8123", "blackbear").is_ok());
        assert!(
            ClickHouseTelemetryRepository::new("http://localhost:8123", "blackbear; DROP TABLE x")
                .is_err()
        );
    }

    #[test]
    fn query_row_keeps_indexed_scope_and_round_trippable_payload() {
        let original = observation("round-trip", 42.0);
        let row = query_row(original.clone());
        assert_eq!(row["project_id"], "test-project");
        let decoded: QueryObservation =
            serde_json::from_str(row["payload"].as_str().expect("payload"))
                .expect("payload should deserialize");
        assert_eq!(decoded, original);
    }

    #[tokio::test]
    async fn custom_monitor_history_is_idempotent_authorized_and_bounded() {
        let repository = InMemoryTelemetryRepository::default();
        let completed_at = chrono::DateTime::from_timestamp(1_800_000_000, 0)
            .expect("fixture timestamp should be valid");
        let run = CustomMonitorRun {
            schema_version: 1,
            run_id: "count:monitor-a:1:1".into(),
            run_kind: CustomMonitorRunKind::Scheduled,
            monitor_id: "monitor-a".into(),
            config_revision: 1,
            schedule_generation: 1,
            interval_seconds: 300,
            scheduled_at: completed_at,
            started_at: completed_at,
            completed_at,
            source_as_of: Some(completed_at),
            fresh_until: Some(completed_at + chrono::Duration::minutes(5)),
            window_start: Some(completed_at - chrono::Duration::minutes(5)),
            window_end: Some(completed_at),
            scope: DatabaseScope {
                project_id: "project-a".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "conn-a".into(),
                database_name: "app".into(),
            },
            template: CustomMonitorTemplate::WindowedCount,
            count: Some(0),
            measurement: None,
            availability: EvidenceAvailability::Available,
            coverage: EvidenceCoverage::Complete,
            reason_code: None,
            threshold_state: ThresholdState::NotConfigured,
            database_operation_duration_ms: Some(1),
            encoded_batch_bytes: None,
            missed_intervals: 0,
            source_epoch: Some("1:2:3:1184:4".into()),
            cancellation_state: CancellationState::NotRequired,
        };
        repository
            .insert_custom_monitor_run(run.clone())
            .await
            .expect("run should insert");
        repository
            .insert_custom_monitor_run(run)
            .await
            .expect("duplicate run should be idempotent");

        let denied = repository
            .custom_monitor_runs(
                &QueryFilter {
                    allowed_project_ids: Some(vec!["project-b".into()]),
                    ..QueryFilter::default()
                },
                "monitor-a",
                None,
                500,
            )
            .await
            .expect("history query should succeed");
        assert!(denied.is_empty());
        let visible = repository
            .custom_monitor_runs(
                &QueryFilter {
                    allowed_project_ids: Some(vec!["project-a".into()]),
                    allowed_instance_ids: Some(vec!["conn-a".into()]),
                    ..QueryFilter::default()
                },
                "monitor-a",
                None,
                500,
            )
            .await
            .expect("authorized history should load");
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].count, Some(0));
        let before = repository
            .custom_monitor_runs(&QueryFilter::default(), "monitor-a", Some(completed_at), 1)
            .await
            .expect("bounded history should load");
        assert!(before.is_empty());
    }
}
