use super::{MssqlConnector, TdsClient, TdsMssqlProbe};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sha2::{Digest, Sha256};
use std::{fmt, time::Duration};
use tiberius::{Query, Row};

pub const MSSQL_CUSTOM_MONITOR_DATABASE_DEADLINE: Duration = Duration::from_secs(1);
const MIN_INTERVAL_SECONDS: u64 = 300;
const MAX_INTERVAL_SECONDS: u64 = 86_400;
const MAX_JSON_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const MAX_SOURCE_CLOCK_SKEW_SECONDS: u64 = 30;
const COUNT_ROW_CAP: i64 = 100_000;
const AGGREGATE_ROW_CAP: i64 = 50_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedCountDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedSumDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub value_column: String,
    pub unit: String,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlLatestRecordAgeDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedMissingRecordsDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub expected_minimum_count: u64,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlStatusCategory {
    pub id: String,
    pub value: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedStatusDistributionDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub status_column: String,
    pub categories: Vec<MssqlStatusCategory>,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlQualifiedMonitorBinding {
    pub source_epoch: String,
    pub database_id: i32,
    pub schema_id: i32,
    pub object_id: i32,
    pub time_column_id: i32,
    pub index_id: i32,
    pub plan_summary: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedCountExecution {
    pub binding: MssqlQualifiedMonitorBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub count: u64,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedSumExecution {
    pub binding: MssqlQualifiedMonitorBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub sum: Option<String>,
    pub population_count: u64,
    pub unit: String,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlLatestRecordAgeExecution {
    pub binding: MssqlQualifiedMonitorBinding,
    pub source_as_of: DateTime<Utc>,
    pub latest_record_at: Option<DateTime<Utc>>,
    pub age_seconds_at_source: Option<u64>,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedMissingRecordsExecution {
    pub binding: MssqlQualifiedMonitorBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub observed_count: u64,
    pub expected_minimum_count: u64,
    pub missing_count: u64,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlStatusBucketCount {
    pub id: String,
    pub count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlWindowedStatusDistributionExecution {
    pub binding: MssqlQualifiedMonitorBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub total_count: u64,
    pub buckets: Vec<MssqlStatusBucketCount>,
    pub other_count: u64,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MssqlCustomMonitorError {
    InvalidDefinition(&'static str),
    Restricted(&'static str),
    Unsupported(&'static str),
    SourceIdentityChanged,
    Timeout,
    Database,
}

impl MssqlCustomMonitorError {
    #[must_use]
    pub fn reason_code(&self) -> &'static str {
        match self {
            Self::InvalidDefinition(reason)
            | Self::Restricted(reason)
            | Self::Unsupported(reason) => reason,
            Self::SourceIdentityChanged => "source_identity_changed",
            Self::Timeout => "custom_monitor_timeout",
            Self::Database => "custom_monitor_database_error",
        }
    }

    #[must_use]
    pub fn is_restricted(&self) -> bool {
        matches!(self, Self::Restricted(_))
    }
}

impl fmt::Display for MssqlCustomMonitorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.reason_code())
    }
}

impl std::error::Error for MssqlCustomMonitorError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TimeColumnKind {
    DateTimeOffset,
}

#[derive(Clone, Copy)]
enum AuxiliaryColumn<'a> {
    Sum(&'a str),
    Status(&'a str),
}

impl AuxiliaryColumn<'_> {
    fn value_name(&self) -> &str {
        match self {
            Self::Sum(name) | Self::Status(name) => name,
        }
    }
}

#[derive(Debug)]
struct ResolvedTarget {
    source_as_of: DateTime<Utc>,
    database_id: i32,
    schema_id: i32,
    object_id: i32,
    time_column_id: i32,
    time_type_name: String,
    time_kind: TimeColumnKind,
    value_column_id: i32,
    value_type_name: String,
    value_collation_name: String,
    index_id: i32,
    index_name: String,
    index_contract: String,
    server_major: i32,
    compatibility_level: i32,
    object_created_micros: i64,
    object_modified_micros: i64,
}

impl MssqlConnector<TdsMssqlProbe> {
    pub async fn execute_windowed_count(
        &self,
        definition: &MssqlWindowedCountDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<MssqlWindowedCountExecution, MssqlCustomMonitorError> {
        let mut guard = self.probe.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(MssqlCustomMonitorError::Database)?;
            tokio::time::timeout(
                MSSQL_CUSTOM_MONITOR_DATABASE_DEADLINE,
                execute_count(client, definition, expected_source_epoch),
            )
            .await
        };
        finish_operation(&mut guard, result)
    }

    pub async fn execute_windowed_sum(
        &self,
        definition: &MssqlWindowedSumDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<MssqlWindowedSumExecution, MssqlCustomMonitorError> {
        let mut guard = self.probe.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(MssqlCustomMonitorError::Database)?;
            tokio::time::timeout(
                MSSQL_CUSTOM_MONITOR_DATABASE_DEADLINE,
                execute_sum(client, definition, expected_source_epoch),
            )
            .await
        };
        finish_operation(&mut guard, result)
    }

    pub async fn execute_latest_record_age(
        &self,
        definition: &MssqlLatestRecordAgeDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<MssqlLatestRecordAgeExecution, MssqlCustomMonitorError> {
        let mut guard = self.probe.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(MssqlCustomMonitorError::Database)?;
            tokio::time::timeout(
                MSSQL_CUSTOM_MONITOR_DATABASE_DEADLINE,
                execute_latest(client, definition, expected_source_epoch),
            )
            .await
        };
        finish_operation(&mut guard, result)
    }

    pub async fn execute_windowed_missing_records(
        &self,
        definition: &MssqlWindowedMissingRecordsDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<MssqlWindowedMissingRecordsExecution, MssqlCustomMonitorError> {
        validate_missing_definition(definition)?;
        let prefix = format!(
            "mssql:windowed_missing_records:{}:",
            definition.expected_minimum_count
        );
        let expected_count_epoch =
            expected_source_epoch.and_then(|value| value.strip_prefix(&prefix));
        if expected_source_epoch.is_some() && expected_count_epoch.is_none() {
            return Err(MssqlCustomMonitorError::SourceIdentityChanged);
        }
        let execution = self
            .execute_windowed_count(
                &MssqlWindowedCountDefinition {
                    monitor_id: definition.monitor_id.clone(),
                    schema_name: definition.schema_name.clone(),
                    table_name: definition.table_name.clone(),
                    time_column: definition.time_column.clone(),
                    interval_seconds: definition.interval_seconds,
                },
                expected_count_epoch,
            )
            .await?;
        Ok(MssqlWindowedMissingRecordsExecution {
            binding: MssqlQualifiedMonitorBinding {
                source_epoch: format!("{prefix}{}", execution.binding.source_epoch),
                ..execution.binding
            },
            source_as_of: execution.source_as_of,
            window_start: execution.window_start,
            window_end: execution.window_end,
            observed_count: execution.count,
            expected_minimum_count: definition.expected_minimum_count,
            missing_count: definition
                .expected_minimum_count
                .saturating_sub(execution.count),
            database_operation_duration_ms: execution.database_operation_duration_ms,
        })
    }

    pub async fn execute_windowed_status_distribution(
        &self,
        definition: &MssqlWindowedStatusDistributionDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<MssqlWindowedStatusDistributionExecution, MssqlCustomMonitorError> {
        let mut guard = self.probe.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(MssqlCustomMonitorError::Database)?;
            tokio::time::timeout(
                MSSQL_CUSTOM_MONITOR_DATABASE_DEADLINE,
                execute_status(client, definition, expected_source_epoch),
            )
            .await
        };
        finish_operation(&mut guard, result)
    }
}

fn finish_operation<T>(
    guard: &mut Option<TdsClient>,
    result: Result<Result<T, MssqlCustomMonitorError>, tokio::time::error::Elapsed>,
) -> Result<T, MssqlCustomMonitorError> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            guard.take();
            Err(error)
        }
        Err(_) => {
            guard.take();
            Err(MssqlCustomMonitorError::Timeout)
        }
    }
}

async fn execute_count(
    client: &mut TdsClient,
    definition: &MssqlWindowedCountDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<MssqlWindowedCountExecution, MssqlCustomMonitorError> {
    validate_count_definition(definition)?;
    let started = tokio::time::Instant::now();
    begin_monitor_transaction(client).await?;
    let target = resolve_target(client, definition, None).await?;
    let source_epoch = source_epoch("windowed_count", &target, "");
    require_source_epoch(expected_source_epoch, &source_epoch)?;
    let source_as_of = target.source_as_of;
    let (window_start, window_end) = aligned_window(source_as_of, definition.interval_seconds)?;
    let sql = compile_count_sql(definition, &target)?;
    let row = query_two_times(client, &sql, window_start, window_end).await?;
    let raw_count = required_i64(&row, "observed_count")?;
    if raw_count > COUNT_ROW_CAP {
        return Err(MssqlCustomMonitorError::Unsupported(
            "count_window_exceeds_row_cap",
        ));
    }
    let count = json_safe_count(raw_count, "count_exceeds_safe_integer")?;
    commit_monitor_transaction(client).await?;
    Ok(MssqlWindowedCountExecution {
        binding: binding(source_epoch, &target, COUNT_ROW_CAP),
        source_as_of,
        window_start,
        window_end,
        count,
        database_operation_duration_ms: elapsed_ms(started),
    })
}

async fn execute_sum(
    client: &mut TdsClient,
    definition: &MssqlWindowedSumDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<MssqlWindowedSumExecution, MssqlCustomMonitorError> {
    validate_sum_definition(definition)?;
    let started = tokio::time::Instant::now();
    begin_monitor_transaction(client).await?;
    let count_definition = count_shape(
        &definition.monitor_id,
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
        definition.interval_seconds,
    );
    let target = resolve_target(
        client,
        &count_definition,
        Some(AuxiliaryColumn::Sum(&definition.value_column)),
    )
    .await?;
    let suffix = format!(
        "{}:{}:{}",
        target.value_column_id, target.value_type_name, definition.unit
    );
    let source_epoch = source_epoch("windowed_sum", &target, &suffix);
    require_source_epoch(expected_source_epoch, &source_epoch)?;
    let source_as_of = target.source_as_of;
    let (window_start, window_end) = aligned_window(source_as_of, definition.interval_seconds)?;
    let sql = compile_sum_sql(definition, &target)?;
    let row = query_two_times(client, &sql, window_start, window_end).await?;
    let raw_count = required_i64(&row, "population_count")?;
    if raw_count > AGGREGATE_ROW_CAP {
        return Err(MssqlCustomMonitorError::Unsupported(
            "sum_window_exceeds_row_cap",
        ));
    }
    let population_count = json_safe_count(raw_count, "sum_population_exceeds_safe_integer")?;
    let sum = row
        .try_get::<i64, _>("sum_value")
        .map_err(|_| MssqlCustomMonitorError::Database)?
        .map(|value| value.to_string());
    if (population_count == 0) != sum.is_none() {
        return Err(MssqlCustomMonitorError::Database);
    }
    commit_monitor_transaction(client).await?;
    Ok(MssqlWindowedSumExecution {
        binding: binding(source_epoch, &target, AGGREGATE_ROW_CAP),
        source_as_of,
        window_start,
        window_end,
        sum,
        population_count,
        unit: definition.unit.clone(),
        database_operation_duration_ms: elapsed_ms(started),
    })
}

async fn execute_latest(
    client: &mut TdsClient,
    definition: &MssqlLatestRecordAgeDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<MssqlLatestRecordAgeExecution, MssqlCustomMonitorError> {
    validate_latest_definition(definition)?;
    let started = tokio::time::Instant::now();
    begin_monitor_transaction(client).await?;
    let count_definition = count_shape(
        &definition.monitor_id,
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
        definition.interval_seconds,
    );
    let target = resolve_target(client, &count_definition, None).await?;
    let source_epoch = source_epoch("latest_record_age", &target, "");
    require_source_epoch(expected_source_epoch, &source_epoch)?;
    let source_as_of = target.source_as_of;
    let sql = compile_latest_sql(definition, &target)?;
    let latest_record_at = client
        .simple_query(sql)
        .await
        .map_err(database_error)?
        .into_row()
        .await
        .map_err(database_error)?
        .map(|row| {
            row.try_get::<DateTime<Utc>, _>("latest_record_at")
                .map_err(|_| {
                    MssqlCustomMonitorError::Unsupported("latest_record_timestamp_out_of_range")
                })?
                .ok_or(MssqlCustomMonitorError::Database)
        })
        .transpose()?;
    if latest_record_at.is_some_and(|latest| latest > source_as_of) {
        return Err(MssqlCustomMonitorError::Unsupported(
            "latest_record_in_future",
        ));
    }
    let age_seconds_at_source = latest_record_at
        .map(|latest| {
            u64::try_from((source_as_of - latest).num_seconds())
                .map_err(|_| MssqlCustomMonitorError::Unsupported("latest_record_in_future"))
        })
        .transpose()?;
    if age_seconds_at_source.is_some_and(|age| age > MAX_JSON_SAFE_INTEGER) {
        return Err(MssqlCustomMonitorError::Unsupported(
            "latest_record_age_exceeds_safe_integer",
        ));
    }
    commit_monitor_transaction(client).await?;
    Ok(MssqlLatestRecordAgeExecution {
        binding: binding(source_epoch, &target, 1),
        source_as_of,
        latest_record_at,
        age_seconds_at_source,
        database_operation_duration_ms: elapsed_ms(started),
    })
}

async fn execute_status(
    client: &mut TdsClient,
    definition: &MssqlWindowedStatusDistributionDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<MssqlWindowedStatusDistributionExecution, MssqlCustomMonitorError> {
    validate_status_definition(definition)?;
    let started = tokio::time::Instant::now();
    begin_monitor_transaction(client).await?;
    let count_definition = count_shape(
        &definition.monitor_id,
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
        definition.interval_seconds,
    );
    let target = resolve_target(
        client,
        &count_definition,
        Some(AuxiliaryColumn::Status(&definition.status_column)),
    )
    .await?;
    let category_contract = definition
        .categories
        .iter()
        .map(|category| format!("{}={}", category.id, category.value))
        .collect::<Vec<_>>()
        .join("|");
    let suffix = format!(
        "{}:{}:{}:{}",
        target.value_column_id,
        target.value_type_name,
        target.value_collation_name,
        category_contract
    );
    let source_epoch = source_epoch("windowed_status_distribution", &target, &suffix);
    require_source_epoch(expected_source_epoch, &source_epoch)?;
    let source_as_of = target.source_as_of;
    let (window_start, window_end) = aligned_window(source_as_of, definition.interval_seconds)?;
    let sql = compile_status_sql(definition, &target)?;
    let mut query = Query::new(sql);
    query.bind(window_start);
    query.bind(window_end);
    for category in &definition.categories {
        query.bind(category.value.clone());
    }
    let row = query
        .query(client)
        .await
        .map_err(database_error)?
        .into_row()
        .await
        .map_err(database_error)?
        .ok_or(MssqlCustomMonitorError::Database)?;
    let raw_total = required_i64(&row, "total_count")?;
    if raw_total > AGGREGATE_ROW_CAP {
        return Err(MssqlCustomMonitorError::Unsupported(
            "status_window_exceeds_row_cap",
        ));
    }
    let total_count = json_safe_count(raw_total, "status_total_exceeds_safe_integer")?;
    let mut bucket_total = 0_u64;
    let mut buckets = Vec::with_capacity(definition.categories.len());
    for (index, category) in definition.categories.iter().enumerate() {
        let alias = format!("bucket_{index}");
        let count = json_safe_count(
            required_i64(&row, &alias)?,
            "status_bucket_exceeds_safe_integer",
        )?;
        bucket_total = bucket_total
            .checked_add(count)
            .ok_or(MssqlCustomMonitorError::Database)?;
        buckets.push(MssqlStatusBucketCount {
            id: category.id.clone(),
            count,
        });
    }
    let other_count = total_count
        .checked_sub(bucket_total)
        .ok_or(MssqlCustomMonitorError::Database)?;
    commit_monitor_transaction(client).await?;
    Ok(MssqlWindowedStatusDistributionExecution {
        binding: binding(source_epoch, &target, AGGREGATE_ROW_CAP),
        source_as_of,
        window_start,
        window_end,
        total_count,
        buckets,
        other_count,
        database_operation_duration_ms: elapsed_ms(started),
    })
}

async fn begin_monitor_transaction(client: &mut TdsClient) -> Result<(), MssqlCustomMonitorError> {
    client
        .simple_query(
            "SET NOCOUNT ON;
             SET XACT_ABORT ON;
             SET DEADLOCK_PRIORITY LOW;
             SET LOCK_TIMEOUT 250;
             SET TRANSACTION ISOLATION LEVEL SNAPSHOT;
             BEGIN TRANSACTION;",
        )
        .await
        .map_err(database_error)?
        .into_results()
        .await
        .map_err(database_error)?;
    Ok(())
}

async fn commit_monitor_transaction(client: &mut TdsClient) -> Result<(), MssqlCustomMonitorError> {
    client
        .simple_query("COMMIT TRANSACTION;")
        .await
        .map_err(database_error)?
        .into_results()
        .await
        .map_err(database_error)?;
    Ok(())
}

async fn resolve_target(
    client: &mut TdsClient,
    definition: &MssqlWindowedCountDefinition,
    auxiliary: Option<AuxiliaryColumn<'_>>,
) -> Result<ResolvedTarget, MssqlCustomMonitorError> {
    const TARGET_QUERY: &str = r#"
SELECT
    TODATETIMEOFFSET(SYSUTCDATETIME(), '+00:00') AS source_as_of,
    CONVERT(int, DB_ID()) AS database_id,
    CONVERT(int, schemas.schema_id) AS schema_id,
    CONVERT(int, tables.object_id) AS object_id,
    CONVERT(int, time_column.column_id) AS time_column_id,
    CONVERT(nvarchar(128), time_type.name) AS time_type_name,
    CONVERT(bit, time_column.is_nullable) AS time_nullable,
    CONVERT(int, COALESCE(value_column.column_id, 0)) AS value_column_id,
    CONVERT(nvarchar(128), COALESCE(value_type.name, N'')) AS value_type_name,
    CONVERT(int, COALESCE(value_column.max_length, 0)) AS value_max_length,
    CONVERT(bit, COALESCE(value_column.is_nullable, 0)) AS value_nullable,
    CONVERT(nvarchar(128), COALESCE(value_column.collation_name, N'')) AS value_collation_name,
    CONVERT(int, COALESCE(selected_index.index_id, 0)) AS index_id,
    CONVERT(nvarchar(128), COALESCE(selected_index.name, N'')) AS index_name,
    CONVERT(nvarchar(4000), COALESCE(selected_index.index_contract, N'')) AS index_contract,
    CONVERT(bit, tables.is_ms_shipped) AS is_ms_shipped,
    CONVERT(bit, CASE WHEN database_principals.type = 'S' THEN 1 ELSE 0 END) AS sql_user,
    CONVERT(bit, CASE WHEN database_principals.sid = SUSER_SID() THEN 1 ELSE 0 END) AS login_sid_matches,
    CONVERT(bit, COALESCE(IS_SRVROLEMEMBER(N'sysadmin'), 0)) AS is_sysadmin,
    CONVERT(int, databases.compatibility_level) AS compatibility_level,
    CONVERT(int, databases.snapshot_isolation_state) AS snapshot_isolation_state,
    CONVERT(nvarchar(128), SERVERPROPERTY('Edition')) AS edition,
    COALESCE(
        CONVERT(nvarchar(128), SERVERPROPERTY('Platform')),
        CASE
            WHEN CONVERT(nvarchar(260), SERVERPROPERTY('InstanceDefaultDataPath')) LIKE N'/%'
                THEN N'Linux'
            ELSE N'unknown'
        END
    ) AS platform,
    CONVERT(int, PARSENAME(CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion')), 4)) AS server_major,
    CONVERT(bigint, DATEDIFF_BIG(MICROSECOND, CONVERT(datetime2, '20000101', 112), tables.create_date)) AS object_created_micros,
    CONVERT(bigint, DATEDIFF_BIG(MICROSECOND, CONVERT(datetime2, '20000101', 112), tables.modify_date)) AS object_modified_micros,
    CONVERT(bit, tables.is_memory_optimized) AS is_memory_optimized,
    CONVERT(int, tables.temporal_type) AS temporal_type,
    CONVERT(bit, tables.is_node) AS is_node,
    CONVERT(bit, tables.is_edge) AS is_edge,
    CONVERT(bit, CASE WHEN EXISTS (
        SELECT 1 FROM sys.security_predicates AS predicates
        INNER JOIN sys.security_policies AS policies
            ON policies.object_id = predicates.object_id
        WHERE predicates.target_object_id = tables.object_id
          AND policies.is_enabled = 1
    ) THEN 1 ELSE 0 END) AS has_row_security,
    CONVERT(bit, CASE WHEN selected_index.data_space_type = N'PS' THEN 1 ELSE 0 END) AS is_partitioned,
    CONVERT(bit, time_column.is_computed) AS time_computed,
    CONVERT(bit, time_column.is_masked) AS time_masked,
    CONVERT(bit, CASE WHEN time_column.encryption_type IS NULL THEN 0 ELSE 1 END) AS time_encrypted,
    CONVERT(bit, COALESCE(value_column.is_computed, 0)) AS value_computed,
    CONVERT(bit, COALESCE(value_column.is_masked, 0)) AS value_masked,
    CONVERT(bit, CASE WHEN value_column.encryption_type IS NULL THEN 0 ELSE 1 END) AS value_encrypted,
    CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM sys.database_role_members AS memberships
        WHERE memberships.member_principal_id = DATABASE_PRINCIPAL_ID()
    )) AS database_role_count,
    CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM sys.server_role_members AS memberships
        WHERE memberships.member_principal_id = SUSER_ID()
    )) AS server_role_count,
    CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM sys.databases AS other_databases
        WHERE other_databases.database_id > 4
          AND other_databases.database_id <> DB_ID()
          AND other_databases.state = 0
          AND HAS_DBACCESS(other_databases.name) = 1
    )) AS other_user_database_access_count,
    CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM sys.server_permissions AS permissions
        INNER JOIN sys.server_principals AS grantee
            ON grantee.principal_id = permissions.grantee_principal_id
        WHERE grantee.name = SUSER_SNAME()
          AND NOT (
              permissions.permission_name = N'CONNECT SQL'
              AND permissions.state = 'G'
          )
    )) AS server_permission_count,
    CONVERT(varchar(64), HASHBYTES('SHA2_256', (
        SELECT STRING_AGG(
            CONVERT(nvarchar(max), CONCAT(
                permissions.class, N':', permissions.major_id, N':',
                permissions.permission_name, N':', permissions.state
            )),
            N'|'
        ) WITHIN GROUP (
            ORDER BY permissions.class, permissions.major_id,
                     permissions.permission_name, permissions.state
        )
        FROM sys.server_permissions AS permissions
        INNER JOIN sys.server_principals AS grantee
            ON grantee.principal_id = permissions.grantee_principal_id
        WHERE grantee.name = N'public'
    )), 2) AS public_server_permission_hash,
    CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM sys.database_permissions AS permissions
        INNER JOIN sys.database_principals AS grantee
            ON grantee.principal_id = permissions.grantee_principal_id
        WHERE grantee.name = USER_NAME()
          AND NOT (
              permissions.class = 0
              AND permissions.permission_name = N'CONNECT'
              AND permissions.state = 'G'
          )
          AND NOT (
              permissions.class = 1
              AND permissions.major_id = tables.object_id
              AND permissions.minor_id IN (
                  time_column.column_id,
                  COALESCE(value_column.column_id, time_column.column_id)
              )
              AND permissions.permission_name = N'SELECT'
              AND permissions.state = 'G'
          )
    )) AS excessive_database_permission_count,
    CONVERT(varchar(64), HASHBYTES('SHA2_256', (
        SELECT STRING_AGG(
            CONVERT(nvarchar(max), CONCAT(
                permissions.class, N':', permissions.major_id, N':',
                permissions.minor_id, N':', permissions.permission_name,
                N':', permissions.state
            )),
            N'|'
        ) WITHIN GROUP (
            ORDER BY permissions.class, permissions.major_id,
                     permissions.minor_id, permissions.permission_name,
                     permissions.state
        )
        FROM sys.database_permissions AS permissions
        INNER JOIN sys.database_principals AS grantee
            ON grantee.principal_id = permissions.grantee_principal_id
        WHERE grantee.name = N'public'
    )), 2) AS public_database_permission_hash,
    CONVERT(bit, CASE WHEN EXISTS (
        SELECT 1 FROM sys.database_permissions AS permissions
        WHERE permissions.grantee_principal_id = DATABASE_PRINCIPAL_ID()
          AND permissions.class = 1
          AND permissions.major_id = tables.object_id
          AND permissions.minor_id = time_column.column_id
          AND permissions.permission_name = N'SELECT'
          AND permissions.state = 'G'
    ) THEN 1 ELSE 0 END) AS time_select_granted,
    CONVERT(bit, CASE WHEN @P4 = N'' OR EXISTS (
        SELECT 1 FROM sys.database_permissions AS permissions
        WHERE permissions.grantee_principal_id = DATABASE_PRINCIPAL_ID()
          AND permissions.class = 1
          AND permissions.major_id = tables.object_id
          AND permissions.minor_id = value_column.column_id
          AND permissions.permission_name = N'SELECT'
          AND permissions.state = 'G'
    ) THEN 1 ELSE 0 END) AS value_select_granted,
    CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM (
            SELECT CONVERT(nvarchar(32), N'schema') AS kind, CONVERT(bigint, schema_id) AS owned_id
            FROM sys.schemas WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'object', CONVERT(bigint, object_id)
            FROM sys.objects WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'principal', CONVERT(bigint, principal_id)
            FROM sys.database_principals WHERE owning_principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'assembly', CONVERT(bigint, assembly_id)
            FROM sys.assemblies WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'asymmetric_key', CONVERT(bigint, asymmetric_key_id)
            FROM sys.asymmetric_keys WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'certificate', CONVERT(bigint, certificate_id)
            FROM sys.certificates WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'fulltext_catalog', CONVERT(bigint, fulltext_catalog_id)
            FROM sys.fulltext_catalogs WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'xml_schema_collection', CONVERT(bigint, xml_collection_id)
            FROM sys.xml_schema_collections WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'service', CONVERT(bigint, service_id)
            FROM sys.services WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'remote_service_binding', CONVERT(bigint, remote_service_binding_id)
            FROM sys.remote_service_bindings WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'route', CONVERT(bigint, route_id)
            FROM sys.routes WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'symmetric_key', CONVERT(bigint, symmetric_key_id)
            FROM sys.symmetric_keys WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'type', CONVERT(bigint, user_type_id)
            FROM sys.types WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'fulltext_stoplist', CONVERT(bigint, stoplist_id)
            FROM sys.fulltext_stoplists WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'search_property_list', CONVERT(bigint, property_list_id)
            FROM sys.registered_search_property_lists
            WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'message_type', CONVERT(bigint, message_type_id)
            FROM sys.service_message_types WHERE principal_id = DATABASE_PRINCIPAL_ID()
            UNION ALL SELECT N'contract', CONVERT(bigint, service_contract_id)
            FROM sys.service_contracts WHERE principal_id = DATABASE_PRINCIPAL_ID()
        ) AS owned_securables
    )) + CONVERT(bigint, CASE WHEN databases.owner_sid = SUSER_SID() THEN 1 ELSE 0 END)
       AS database_ownership_count,
    CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM sys.server_principals
        WHERE owning_principal_id = SUSER_ID()
    )) + CONVERT(bigint, (
        SELECT COUNT_BIG(*)
        FROM sys.endpoints
        WHERE principal_id = SUSER_ID()
    )) AS server_ownership_count
FROM sys.schemas AS schemas
INNER JOIN sys.tables AS tables ON tables.schema_id = schemas.schema_id
INNER JOIN sys.columns AS time_column ON time_column.object_id = tables.object_id
INNER JOIN sys.types AS time_type ON time_type.user_type_id = time_column.user_type_id
INNER JOIN sys.database_principals AS database_principals
    ON database_principals.principal_id = DATABASE_PRINCIPAL_ID()
INNER JOIN sys.databases AS databases ON databases.database_id = DB_ID()
LEFT JOIN sys.columns AS value_column
    ON value_column.object_id = tables.object_id
   AND value_column.name = @P4
LEFT JOIN sys.types AS value_type ON value_type.user_type_id = value_column.user_type_id
OUTER APPLY (
    SELECT TOP (1)
        indexes.index_id,
        indexes.name,
        data_spaces.type AS data_space_type,
        (
            SELECT STRING_AGG(
                CONVERT(nvarchar(max), CONCAT(
                    contract_column.column_id, N':', contract_column.key_ordinal,
                    N':', CONVERT(int, contract_column.is_included_column)
                )),
                N','
            ) WITHIN GROUP (ORDER BY contract_column.index_column_id)
            FROM sys.index_columns AS contract_column
            WHERE contract_column.object_id = indexes.object_id
              AND contract_column.index_id = indexes.index_id
        ) AS index_contract
    FROM sys.indexes AS indexes
    INNER JOIN sys.data_spaces AS data_spaces ON data_spaces.data_space_id = indexes.data_space_id
    INNER JOIN sys.index_columns AS leading_column
        ON leading_column.object_id = indexes.object_id
       AND leading_column.index_id = indexes.index_id
       AND leading_column.key_ordinal = 1
       AND leading_column.column_id = time_column.column_id
    WHERE indexes.object_id = tables.object_id
      AND indexes.type = 2
      AND indexes.is_disabled = 0
      AND indexes.is_hypothetical = 0
      AND indexes.has_filter = 0
      AND (
          @P4 = N''
          OR EXISTS (
              SELECT 1
              FROM sys.index_columns AS covered_column
              WHERE covered_column.object_id = indexes.object_id
                AND covered_column.index_id = indexes.index_id
                AND covered_column.column_id = value_column.column_id
          )
      )
    ORDER BY indexes.index_id
) AS selected_index
WHERE schemas.name = @P1
  AND tables.name = @P2
  AND time_column.name = @P3;
"#;
    let auxiliary_name = auxiliary.as_ref().map_or("", AuxiliaryColumn::value_name);
    let row = client
        .query(
            TARGET_QUERY,
            &[
                &definition.schema_name,
                &definition.table_name,
                &definition.time_column,
                &auxiliary_name,
            ],
        )
        .await
        .map_err(database_error)?
        .into_row()
        .await
        .map_err(database_error)?
        .ok_or(MssqlCustomMonitorError::Unsupported(
            "source_object_missing",
        ))?;
    let major = required_i32(&row, "server_major")?;
    let source_as_of = required_datetime(&row, "source_as_of")?;
    if (Utc::now() - source_as_of).num_seconds().unsigned_abs() > MAX_SOURCE_CLOCK_SKEW_SECONDS {
        return Err(MssqlCustomMonitorError::Unsupported(
            "source_clock_skew_excessive",
        ));
    }
    if !(15..=17).contains(&major)
        || required_i32(&row, "compatibility_level")? < 150
        || required_string(&row, "platform")? != "Linux"
        || !required_string(&row, "edition")?.contains("Developer Edition")
    {
        return Err(MssqlCustomMonitorError::Unsupported(
            "mssql_custom_monitor_variant_unsupported",
        ));
    }
    let (expected_database_public_hash, expected_server_public_hash) =
        expected_public_permission_hashes(major).ok_or(MssqlCustomMonitorError::Unsupported(
            "mssql_custom_monitor_variant_unsupported",
        ))?;
    if required_string(&row, "public_database_permission_hash")? != expected_database_public_hash
        || required_string(&row, "public_server_permission_hash")? != expected_server_public_hash
    {
        return Err(MssqlCustomMonitorError::Restricted(
            "public_privilege_baseline_changed",
        ));
    }
    if required_i32(&row, "snapshot_isolation_state")? != 1 {
        return Err(MssqlCustomMonitorError::Unsupported(
            "row_versioned_snapshot_required",
        ));
    }
    if required_bool(&row, "is_ms_shipped")? {
        return Err(MssqlCustomMonitorError::Unsupported(
            "relation_kind_unsupported",
        ));
    }
    if required_i64(&row, "other_user_database_access_count")? != 0 {
        return Err(MssqlCustomMonitorError::Restricted(
            "cross_database_access_excessive",
        ));
    }
    if !required_bool(&row, "sql_user")?
        || !required_bool(&row, "login_sid_matches")?
        || required_bool(&row, "is_sysadmin")?
        || required_i64(&row, "database_role_count")? != 0
        || required_i64(&row, "server_role_count")? != 0
        || required_i64(&row, "server_permission_count")? != 0
        || required_i64(&row, "database_ownership_count")? != 0
        || required_i64(&row, "server_ownership_count")? != 0
    {
        return Err(MssqlCustomMonitorError::Restricted(
            "role_or_ownership_excessive",
        ));
    }
    if required_i64(&row, "excessive_database_permission_count")? != 0 {
        return Err(MssqlCustomMonitorError::Restricted(
            "explicit_privilege_scope_excessive",
        ));
    }
    if !required_bool(&row, "time_select_granted")? {
        return Err(MssqlCustomMonitorError::Restricted("column_select_missing"));
    }
    if !required_bool(&row, "value_select_granted")? {
        return Err(MssqlCustomMonitorError::Restricted(
            "value_column_select_missing",
        ));
    }
    if required_bool(&row, "time_nullable")? {
        return Err(MssqlCustomMonitorError::Unsupported(
            "time_column_nullable_unsupported",
        ));
    }
    if required_bool(&row, "is_memory_optimized")?
        || required_i32(&row, "temporal_type")? != 0
        || required_bool(&row, "is_node")?
        || required_bool(&row, "is_edge")?
        || required_bool(&row, "has_row_security")?
        || required_bool(&row, "is_partitioned")?
    {
        return Err(MssqlCustomMonitorError::Unsupported(
            "source_table_shape_unsupported",
        ));
    }
    if required_bool(&row, "time_computed")?
        || required_bool(&row, "time_masked")?
        || required_bool(&row, "time_encrypted")?
    {
        return Err(MssqlCustomMonitorError::Unsupported(
            "time_column_shape_unsupported",
        ));
    }
    let time_type_name = required_string(&row, "time_type_name")?;
    let time_kind = match time_type_name.as_str() {
        "datetimeoffset" => TimeColumnKind::DateTimeOffset,
        _ => {
            return Err(MssqlCustomMonitorError::Unsupported(
                "time_column_type_unsupported",
            ));
        }
    };
    let value_column_id = required_i32(&row, "value_column_id")?;
    let value_type_name = required_string(&row, "value_type_name")?;
    if let Some(auxiliary) = auxiliary {
        if value_column_id == 0 || value_column_id == required_i32(&row, "time_column_id")? {
            return Err(MssqlCustomMonitorError::Unsupported(
                "value_column_unsupported",
            ));
        }
        if required_bool(&row, "value_nullable")? {
            return Err(MssqlCustomMonitorError::Unsupported(match auxiliary {
                AuxiliaryColumn::Sum(_) => "sum_value_column_nullable_unsupported",
                AuxiliaryColumn::Status(_) => "status_column_nullable_unsupported",
            }));
        }
        if required_bool(&row, "value_computed")?
            || required_bool(&row, "value_masked")?
            || required_bool(&row, "value_encrypted")?
        {
            return Err(MssqlCustomMonitorError::Unsupported(
                "value_column_shape_unsupported",
            ));
        }
        match auxiliary {
            AuxiliaryColumn::Sum(_)
                if !matches!(value_type_name.as_str(), "tinyint" | "smallint" | "int") =>
            {
                return Err(MssqlCustomMonitorError::Unsupported(
                    "sum_value_column_type_unsupported",
                ));
            }
            AuxiliaryColumn::Status(_)
                if value_type_name != "nvarchar"
                    || !(1..=512).contains(&required_i32(&row, "value_max_length")?) =>
            {
                return Err(MssqlCustomMonitorError::Unsupported(
                    "status_column_type_unsupported",
                ));
            }
            _ => {}
        }
    }
    let index_id = required_i32(&row, "index_id")?;
    if index_id <= 0 {
        return Err(MssqlCustomMonitorError::Unsupported(
            "leading_time_index_missing",
        ));
    }
    Ok(ResolvedTarget {
        source_as_of,
        database_id: required_i32(&row, "database_id")?,
        schema_id: required_i32(&row, "schema_id")?,
        object_id: required_i32(&row, "object_id")?,
        time_column_id: required_i32(&row, "time_column_id")?,
        time_type_name,
        time_kind,
        value_column_id,
        value_type_name,
        value_collation_name: required_string(&row, "value_collation_name")?,
        index_id,
        index_name: required_string(&row, "index_name")?,
        index_contract: required_string(&row, "index_contract")?,
        server_major: major,
        compatibility_level: required_i32(&row, "compatibility_level")?,
        object_created_micros: required_i64(&row, "object_created_micros")?,
        object_modified_micros: required_i64(&row, "object_modified_micros")?,
    })
}

fn expected_public_permission_hashes(major: i32) -> Option<(&'static str, &'static str)> {
    const SERVER_PUBLIC_HASH: &str =
        "B110ACB9F2F169121D7B18AFE689B2542DB0AA5D99FBB1A1DD0C17FFDB403C61";
    let database_hash = match major {
        15 => "E39BE5203D25B51C7AD16A2F7FEDC17391FD391357DC0FAE52D44288D5998660",
        16 => "4599C00881C22951E8D6B93F42897B4908B8440D7AE04BDC4AC7E8CB5A0C9AD8",
        17 => "16941F5209545CE6F53B323CEB4A1388CA8D3452B66ACB1D2DE5D40F9F046452",
        _ => return None,
    };
    Some((database_hash, SERVER_PUBLIC_HASH))
}

async fn query_two_times(
    client: &mut TdsClient,
    sql: &str,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
) -> Result<Row, MssqlCustomMonitorError> {
    client
        .query(sql, &[&window_start, &window_end])
        .await
        .map_err(database_error)?
        .into_row()
        .await
        .map_err(database_error)?
        .ok_or(MssqlCustomMonitorError::Database)
}

fn compile_count_sql(
    definition: &MssqlWindowedCountDefinition,
    target: &ResolvedTarget,
) -> Result<String, MssqlCustomMonitorError> {
    let table = qualified_table(definition)?;
    let time = quote_identifier(&definition.time_column)?;
    let index = quote_identifier(&target.index_name)?;
    let (start, end) = range_parameters(target.time_kind);
    Ok(format!(
        "SELECT COUNT_BIG(bounded_rows.time_value) AS observed_count\n\
         FROM (\n\
             SELECT TOP ({}) {time} AS time_value\n\
             FROM {table} WITH (FORCESEEK, INDEX({index}))\n\
             WHERE {time} >= {start} AND {time} < {end}\n\
             ORDER BY {time}\n\
         ) AS bounded_rows\n\
         OPTION (MAXDOP 1, RECOMPILE);",
        COUNT_ROW_CAP + 1
    ))
}

fn compile_sum_sql(
    definition: &MssqlWindowedSumDefinition,
    target: &ResolvedTarget,
) -> Result<String, MssqlCustomMonitorError> {
    let table = qualified_table_from_parts(&definition.schema_name, &definition.table_name)?;
    let time = quote_identifier(&definition.time_column)?;
    let value = quote_identifier(&definition.value_column)?;
    let index = quote_identifier(&target.index_name)?;
    let (start, end) = range_parameters(target.time_kind);
    Ok(format!(
        "SELECT COUNT_BIG(bounded_rows.value_data) AS population_count,\n\
                SUM(CONVERT(bigint, bounded_rows.value_data)) AS sum_value\n\
         FROM (\n\
             SELECT TOP ({}) {time}, {value} AS value_data\n\
             FROM {table} WITH (FORCESEEK, INDEX({index}))\n\
             WHERE {time} >= {start} AND {time} < {end}\n\
             ORDER BY {time}\n\
         ) AS bounded_rows\n\
         OPTION (MAXDOP 1, RECOMPILE);",
        AGGREGATE_ROW_CAP + 1
    ))
}

fn compile_latest_sql(
    definition: &MssqlLatestRecordAgeDefinition,
    target: &ResolvedTarget,
) -> Result<String, MssqlCustomMonitorError> {
    let table = qualified_table_from_parts(&definition.schema_name, &definition.table_name)?;
    let time = quote_identifier(&definition.time_column)?;
    let index = quote_identifier(&target.index_name)?;
    let latest_expression = match target.time_kind {
        TimeColumnKind::DateTimeOffset => format!("SWITCHOFFSET({time}, '+00:00')"),
    };
    Ok(format!(
        "SELECT TOP (1) {latest_expression} AS latest_record_at\n\
         FROM {table} WITH (FORCESEEK, INDEX({index}))\n\
         WHERE {time} >= CONVERT(datetimeoffset(7), '0001-01-01T00:00:00+00:00')\n\
         ORDER BY {time} DESC\n\
         OPTION (MAXDOP 1, RECOMPILE);"
    ))
}

fn compile_status_sql(
    definition: &MssqlWindowedStatusDistributionDefinition,
    target: &ResolvedTarget,
) -> Result<String, MssqlCustomMonitorError> {
    let table = qualified_table_from_parts(&definition.schema_name, &definition.table_name)?;
    let time = quote_identifier(&definition.time_column)?;
    let status = quote_identifier(&definition.status_column)?;
    let index = quote_identifier(&target.index_name)?;
    let (start, end) = range_parameters(target.time_kind);
    let mut projections = vec!["COUNT_BIG(bounded_rows.status_value) AS total_count".to_owned()];
    for index in 0..definition.categories.len() {
        projections.push(format!(
            "COALESCE(SUM(CASE WHEN bounded_rows.status_value COLLATE Latin1_General_100_BIN2 = @P{} COLLATE Latin1_General_100_BIN2 AND DATALENGTH(bounded_rows.status_value) = DATALENGTH(@P{}) THEN CONVERT(bigint, 1) ELSE CONVERT(bigint, 0) END), CONVERT(bigint, 0)) AS bucket_{index}",
            index + 3,
            index + 3
        ));
    }
    Ok(format!(
        "SELECT {}\n\
         FROM (\n\
             SELECT TOP ({}) {time}, {status} AS status_value\n\
             FROM {table} WITH (FORCESEEK, INDEX({index}))\n\
             WHERE {time} >= {start} AND {time} < {end}\n\
             ORDER BY {time}\n\
         ) AS bounded_rows\n\
         OPTION (MAXDOP 1, RECOMPILE);",
        projections.join(",\n       "),
        AGGREGATE_ROW_CAP + 1
    ))
}

fn range_parameters(kind: TimeColumnKind) -> (&'static str, &'static str) {
    match kind {
        TimeColumnKind::DateTimeOffset => ("@P1", "@P2"),
    }
}

fn qualified_table(
    definition: &MssqlWindowedCountDefinition,
) -> Result<String, MssqlCustomMonitorError> {
    qualified_table_from_parts(&definition.schema_name, &definition.table_name)
}

fn qualified_table_from_parts(
    schema: &str,
    table: &str,
) -> Result<String, MssqlCustomMonitorError> {
    Ok(format!(
        "{}.{}",
        quote_identifier(schema)?,
        quote_identifier(table)?
    ))
}

fn quote_identifier(value: &str) -> Result<String, MssqlCustomMonitorError> {
    validate_identifier(value)?;
    Ok(format!("[{}]", value.replace(']', "]]")))
}

fn validate_identifier(value: &str) -> Result<(), MssqlCustomMonitorError> {
    if value.is_empty()
        || value.encode_utf16().count() > 128
        || value.chars().any(|character| character.is_control())
    {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "identifier_invalid",
        ));
    }
    Ok(())
}

fn validate_count_definition(
    definition: &MssqlWindowedCountDefinition,
) -> Result<(), MssqlCustomMonitorError> {
    validate_identifier(&definition.schema_name)?;
    validate_identifier(&definition.table_name)?;
    validate_identifier(&definition.time_column)?;
    if definition.monitor_id.is_empty()
        || definition.monitor_id.len() > 128
        || definition.monitor_id.chars().any(char::is_control)
    {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "monitor_id_invalid",
        ));
    }
    if !(MIN_INTERVAL_SECONDS..=MAX_INTERVAL_SECONDS).contains(&definition.interval_seconds) {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "interval_seconds_invalid",
        ));
    }
    Ok(())
}

fn validate_sum_definition(
    definition: &MssqlWindowedSumDefinition,
) -> Result<(), MssqlCustomMonitorError> {
    validate_count_definition(&count_shape(
        &definition.monitor_id,
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
        definition.interval_seconds,
    ))?;
    validate_identifier(&definition.value_column)?;
    if definition.value_column == definition.time_column {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "value_column_unsupported",
        ));
    }
    if definition.unit.is_empty()
        || definition.unit.len() > 32
        || definition.unit.chars().any(char::is_control)
    {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "sum_unit_invalid",
        ));
    }
    Ok(())
}

fn validate_latest_definition(
    definition: &MssqlLatestRecordAgeDefinition,
) -> Result<(), MssqlCustomMonitorError> {
    validate_count_definition(&count_shape(
        &definition.monitor_id,
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
        definition.interval_seconds,
    ))
}

fn validate_missing_definition(
    definition: &MssqlWindowedMissingRecordsDefinition,
) -> Result<(), MssqlCustomMonitorError> {
    validate_count_definition(&count_shape(
        &definition.monitor_id,
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
        definition.interval_seconds,
    ))?;
    if definition.expected_minimum_count > MAX_JSON_SAFE_INTEGER {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "expected_minimum_count_invalid",
        ));
    }
    Ok(())
}

fn validate_status_definition(
    definition: &MssqlWindowedStatusDistributionDefinition,
) -> Result<(), MssqlCustomMonitorError> {
    validate_count_definition(&count_shape(
        &definition.monitor_id,
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
        definition.interval_seconds,
    ))?;
    validate_identifier(&definition.status_column)?;
    if definition.status_column == definition.time_column || definition.categories.is_empty() {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "status_definition_invalid",
        ));
    }
    if definition.categories.len() > 16 {
        return Err(MssqlCustomMonitorError::InvalidDefinition(
            "status_category_limit_exceeded",
        ));
    }
    let mut ids = std::collections::HashSet::new();
    let mut values = std::collections::HashSet::new();
    for category in &definition.categories {
        if category.id.is_empty()
            || category.id.len() > 64
            || category.id == "other"
            || category.id.chars().any(char::is_control)
            || category.value.is_empty()
            || category.value.len() > 128
            || category.value.chars().any(char::is_control)
            || !ids.insert(category.id.as_str())
            || !values.insert(category.value.as_str())
        {
            return Err(MssqlCustomMonitorError::InvalidDefinition(
                "status_category_invalid",
            ));
        }
    }
    Ok(())
}

fn count_shape(
    monitor_id: &str,
    schema_name: &str,
    table_name: &str,
    time_column: &str,
    interval_seconds: u64,
) -> MssqlWindowedCountDefinition {
    MssqlWindowedCountDefinition {
        monitor_id: monitor_id.to_owned(),
        schema_name: schema_name.to_owned(),
        table_name: table_name.to_owned(),
        time_column: time_column.to_owned(),
        interval_seconds,
    }
}

fn aligned_window(
    source_as_of: DateTime<Utc>,
    interval_seconds: u64,
) -> Result<(DateTime<Utc>, DateTime<Utc>), MssqlCustomMonitorError> {
    let interval = i64::try_from(interval_seconds)
        .map_err(|_| MssqlCustomMonitorError::InvalidDefinition("interval_seconds_invalid"))?;
    let end_seconds = source_as_of.timestamp().div_euclid(interval) * interval;
    let window_end =
        DateTime::from_timestamp(end_seconds, 0).ok_or(MssqlCustomMonitorError::Database)?;
    let window_start = window_end
        .checked_sub_signed(ChronoDuration::seconds(interval))
        .ok_or(MssqlCustomMonitorError::Database)?;
    Ok((window_start, window_end))
}

fn source_epoch(template: &str, target: &ResolvedTarget, suffix: &str) -> String {
    let contract = format!(
        "{template}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}:{suffix}",
        target.server_major,
        target.compatibility_level,
        target.database_id,
        target.schema_id,
        target.object_id,
        target.object_created_micros,
        target.object_modified_micros,
        target.time_column_id,
        target.time_type_name,
        target.index_id,
        target.index_name,
        target.index_contract,
    );
    let digest = Sha256::digest(contract.as_bytes());
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
    }
    format!("mssql_custom:v1:{encoded}")
}

fn require_source_epoch(
    expected: Option<&str>,
    actual: &str,
) -> Result<(), MssqlCustomMonitorError> {
    if expected.is_some_and(|value| value != actual) {
        Err(MssqlCustomMonitorError::SourceIdentityChanged)
    } else {
        Ok(())
    }
}

fn binding(
    source_epoch: String,
    target: &ResolvedTarget,
    row_cap: i64,
) -> MssqlQualifiedMonitorBinding {
    MssqlQualifiedMonitorBinding {
        source_epoch,
        database_id: target.database_id,
        schema_id: target.schema_id,
        object_id: target.object_id,
        time_column_id: target.time_column_id,
        index_id: target.index_id,
        plan_summary: format!(
            "mssql:forceseek:index_id={}:row_cap={row_cap}",
            target.index_id
        ),
    }
}

fn required_i32(row: &Row, field: &str) -> Result<i32, MssqlCustomMonitorError> {
    row.try_get::<i32, _>(field)
        .map_err(|_| MssqlCustomMonitorError::Database)?
        .ok_or(MssqlCustomMonitorError::Database)
}

fn required_i64(row: &Row, field: &str) -> Result<i64, MssqlCustomMonitorError> {
    row.try_get::<i64, _>(field)
        .map_err(|_| MssqlCustomMonitorError::Database)?
        .ok_or(MssqlCustomMonitorError::Database)
}

fn required_bool(row: &Row, field: &str) -> Result<bool, MssqlCustomMonitorError> {
    row.try_get::<bool, _>(field)
        .map_err(|_| MssqlCustomMonitorError::Database)?
        .ok_or(MssqlCustomMonitorError::Database)
}

fn required_string(row: &Row, field: &str) -> Result<String, MssqlCustomMonitorError> {
    row.try_get::<&str, _>(field)
        .map_err(|_| MssqlCustomMonitorError::Database)?
        .map(str::to_owned)
        .ok_or(MssqlCustomMonitorError::Database)
}

fn required_datetime(row: &Row, field: &str) -> Result<DateTime<Utc>, MssqlCustomMonitorError> {
    row.try_get::<DateTime<Utc>, _>(field)
        .map_err(|_| MssqlCustomMonitorError::Database)?
        .ok_or(MssqlCustomMonitorError::Database)
}

fn json_safe_count(value: i64, reason: &'static str) -> Result<u64, MssqlCustomMonitorError> {
    let value = u64::try_from(value).map_err(|_| MssqlCustomMonitorError::Database)?;
    if value > MAX_JSON_SAFE_INTEGER {
        Err(MssqlCustomMonitorError::Unsupported(reason))
    } else {
        Ok(value)
    }
}

fn elapsed_ms(started: tokio::time::Instant) -> u64 {
    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

fn database_error(error: tiberius::error::Error) -> MssqlCustomMonitorError {
    match error.code() {
        Some(229 | 297 | 300) => {
            MssqlCustomMonitorError::Restricted("custom_monitor_permission_restricted")
        }
        Some(1222) => MssqlCustomMonitorError::Timeout,
        Some(8622) => MssqlCustomMonitorError::Unsupported("qualified_index_plan_unavailable"),
        Some(3952) => MssqlCustomMonitorError::Unsupported("row_versioned_snapshot_required"),
        _ => MssqlCustomMonitorError::Database,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(kind: TimeColumnKind) -> ResolvedTarget {
        ResolvedTarget {
            source_as_of: Utc::now(),
            database_id: 5,
            schema_id: 1,
            object_id: 42,
            time_column_id: 2,
            time_type_name: match kind {
                TimeColumnKind::DateTimeOffset => "datetimeoffset",
            }
            .into(),
            time_kind: kind,
            value_column_id: 3,
            value_type_name: "int".into(),
            value_collation_name: "Latin1_General_100_CI_AS".into(),
            index_id: 7,
            index_name: "IX_events_observed_at".into(),
            index_contract: "2:1:0,3:0:1".into(),
            server_major: 16,
            compatibility_level: 160,
            object_created_micros: 1,
            object_modified_micros: 2,
        }
    }

    fn count_definition() -> MssqlWindowedCountDefinition {
        MssqlWindowedCountDefinition {
            monitor_id: "orders".into(),
            schema_name: "dbo".into(),
            table_name: "events".into(),
            time_column: "observed_at".into(),
            interval_seconds: 300,
        }
    }

    #[test]
    fn compilers_force_the_qualified_index_and_bound_rows() {
        let count = compile_count_sql(&count_definition(), &target(TimeColumnKind::DateTimeOffset))
            .expect("count SQL");
        assert!(count.contains("TOP (100001)"));
        assert!(count.contains("FORCESEEK, INDEX([IX_events_observed_at])"));
        assert!(count.contains("[observed_at] >= @P1"));
        assert!(count.contains("MAXDOP 1, RECOMPILE"));
        assert!(!count.contains("SELECT *"));

        let latest = compile_latest_sql(
            &MssqlLatestRecordAgeDefinition {
                monitor_id: "orders".into(),
                schema_name: "dbo".into(),
                table_name: "events".into(),
                time_column: "observed_at".into(),
                interval_seconds: 300,
            },
            &target(TimeColumnKind::DateTimeOffset),
        )
        .expect("latest SQL");
        assert!(latest.contains("TOP (1)"));
        assert!(latest.contains("SWITCHOFFSET([observed_at], '+00:00')"));
        assert!(latest.contains("[observed_at] >= CONVERT(datetimeoffset(7)"));
        assert!(latest.contains("ORDER BY [observed_at] DESC"));
    }

    #[test]
    fn status_values_are_parameters_not_sql_literals() {
        let definition = MssqlWindowedStatusDistributionDefinition {
            monitor_id: "orders".into(),
            schema_name: "dbo".into(),
            table_name: "events".into(),
            time_column: "observed_at".into(),
            status_column: "status".into(),
            categories: vec![MssqlStatusCategory {
                id: "paid".into(),
                value: "paid'); DROP TABLE dbo.events;--".into(),
            }],
            interval_seconds: 300,
        };
        let mut target = target(TimeColumnKind::DateTimeOffset);
        target.value_type_name = "nvarchar".into();
        let sql = compile_status_sql(&definition, &target).expect("status SQL");
        assert!(sql.contains("TOP (50001)"));
        assert!(sql.contains("@P3 COLLATE Latin1_General_100_BIN2"));
        assert!(sql.contains("DATALENGTH(bounded_rows.status_value) = DATALENGTH(@P3)"));
        assert!(sql.contains("COALESCE(SUM(CASE"));
        assert!(!sql.contains("DROP TABLE"));
    }

    #[test]
    fn identifiers_are_delimited_and_validation_is_bounded() {
        let mut definition = count_definition();
        definition.schema_name = "odd]schema".into();
        let sql = compile_count_sql(&definition, &target(TimeColumnKind::DateTimeOffset))
            .expect("quoted SQL");
        assert!(sql.contains("[odd]]schema].[events]"));
        definition.table_name = "x".repeat(129);
        assert_eq!(
            validate_count_definition(&definition),
            Err(MssqlCustomMonitorError::InvalidDefinition(
                "identifier_invalid"
            ))
        );
    }

    #[test]
    fn aligned_windows_are_half_open_and_exact() {
        let source = DateTime::parse_from_rfc3339("2026-08-28T00:07:59Z")
            .expect("timestamp")
            .with_timezone(&Utc);
        let (start, end) = aligned_window(source, 300).expect("window");
        assert_eq!(start.to_rfc3339(), "2026-08-28T00:00:00+00:00");
        assert_eq!(end.to_rfc3339(), "2026-08-28T00:05:00+00:00");
    }
}
