use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::{fmt, time::Duration};
use tokio_postgres::{Error as PostgresError, Transaction, types::ToSql};

pub const MIN_COUNT_MONITOR_INTERVAL_SECONDS: u64 = 300;
pub const MAX_COUNT_MONITOR_INTERVAL_SECONDS: u64 = 86_400;
pub const COUNT_MONITOR_DATABASE_DEADLINE: Duration = Duration::from_secs(1);
const MAX_JSON_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const MAX_SOURCE_CLOCK_SKEW_SECONDS: u64 = 30;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedCountDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedSumDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub value_column: String,
    pub unit: String,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LatestRecordAgeDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedMissingRecordsDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub expected_minimum_count: u64,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatusCategory {
    pub id: String,
    pub value: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedStatusDistributionDefinition {
    pub monitor_id: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub status_column: String,
    pub categories: Vec<StatusCategory>,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QualifiedCountBinding {
    pub source_epoch: String,
    pub relation_oid: i64,
    pub time_column_attnum: i32,
    pub index_oid: i64,
    pub plan_summary: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedCountExecution {
    pub binding: QualifiedCountBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub count: u64,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedSumExecution {
    pub binding: QualifiedCountBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub sum: Option<String>,
    pub population_count: u64,
    pub unit: String,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LatestRecordAgeExecution {
    pub binding: QualifiedCountBinding,
    pub source_as_of: DateTime<Utc>,
    pub latest_record_at: Option<DateTime<Utc>>,
    pub age_seconds_at_source: Option<u64>,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedMissingRecordsExecution {
    pub binding: QualifiedCountBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub observed_count: u64,
    pub expected_minimum_count: u64,
    pub missing_count: u64,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatusBucketCount {
    pub id: String,
    pub count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowedStatusDistributionExecution {
    pub binding: QualifiedCountBinding,
    pub source_as_of: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub total_count: u64,
    pub buckets: Vec<StatusBucketCount>,
    pub other_count: u64,
    pub database_operation_duration_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CountMonitorError {
    InvalidDefinition(&'static str),
    Restricted(&'static str),
    Unsupported(&'static str),
    UnsafePlan(&'static str),
    SourceIdentityChanged,
    Timeout,
    Database,
}

impl CountMonitorError {
    #[must_use]
    pub fn reason_code(&self) -> &'static str {
        match self {
            Self::InvalidDefinition(reason)
            | Self::Restricted(reason)
            | Self::Unsupported(reason)
            | Self::UnsafePlan(reason) => reason,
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

impl fmt::Display for CountMonitorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.reason_code())
    }
}

impl std::error::Error for CountMonitorError {}

pub(crate) async fn execute_windowed_count(
    transaction: &Transaction<'_>,
    definition: &WindowedCountDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<WindowedCountExecution, CountMonitorError> {
    validate_definition(definition)?;
    let started = tokio::time::Instant::now();
    transaction
        .batch_execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
             SET LOCAL statement_timeout = '1000ms';
             SET LOCAL lock_timeout = '250ms';
             SET LOCAL idle_in_transaction_session_timeout = '2000ms';
             SET LOCAL search_path TO pg_catalog;
             SET LOCAL max_parallel_workers_per_gather = 0;
             SET LOCAL jit = off;
             SET LOCAL application_name = 'blackbear-node/count';",
        )
        .await
        .map_err(count_monitor_database_error)?;

    qualify_server_and_role(transaction).await?;
    let target = resolve_target(transaction, definition, None).await?;
    qualify_explicit_grants(transaction, &target).await?;
    let source_epoch = format!(
        "{}:{}:{}:{}:{}",
        target.schema_oid,
        target.relation_oid,
        target.time_column_attnum,
        target.time_column_type_oid,
        target.index_oid
    );
    if expected_source_epoch.is_some_and(|expected| expected != source_epoch) {
        return Err(CountMonitorError::SourceIdentityChanged);
    }

    let source_as_of: DateTime<Utc> = transaction
        .query_one("SELECT pg_catalog.transaction_timestamp()", &[])
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    if (Utc::now() - source_as_of).num_seconds().unsigned_abs() > MAX_SOURCE_CLOCK_SKEW_SECONDS {
        return Err(CountMonitorError::Unsupported(
            "source_clock_skew_excessive",
        ));
    }
    let (window_start, window_end) = aligned_window(source_as_of, definition.interval_seconds)?;
    let sql = compile_count_sql(definition)?;
    let plan = explain_plan(transaction, &sql, &window_start, &window_end).await?;
    qualify_plan(&plan, target.relation_pages)?;
    let count: i64 = transaction
        .query_one(&sql, &[&window_start, &window_end])
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    let count = u64::try_from(count).map_err(|_| CountMonitorError::Database)?;
    if count > MAX_JSON_SAFE_INTEGER {
        return Err(CountMonitorError::Unsupported("count_exceeds_safe_integer"));
    }
    Ok(WindowedCountExecution {
        binding: QualifiedCountBinding {
            source_epoch,
            relation_oid: target.relation_oid,
            time_column_attnum: target.time_column_attnum,
            index_oid: target.index_oid,
            plan_summary: bounded_plan_summary(&plan),
        },
        source_as_of,
        window_start,
        window_end,
        count,
        database_operation_duration_ms: started.elapsed().as_millis().min(u128::from(u64::MAX))
            as u64,
    })
}

pub(crate) async fn execute_windowed_sum(
    transaction: &Transaction<'_>,
    definition: &WindowedSumDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<WindowedSumExecution, CountMonitorError> {
    validate_sum_definition(definition)?;
    let started = tokio::time::Instant::now();
    transaction
        .batch_execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
             SET LOCAL statement_timeout = '1000ms';
             SET LOCAL lock_timeout = '250ms';
             SET LOCAL idle_in_transaction_session_timeout = '2000ms';
             SET LOCAL search_path TO pg_catalog;
             SET LOCAL max_parallel_workers_per_gather = 0;
             SET LOCAL jit = off;
             SET LOCAL work_mem = '1MB';
             SET LOCAL application_name = 'blackbear-node/sum';",
        )
        .await
        .map_err(count_monitor_database_error)?;

    qualify_server_and_role(transaction).await?;
    let count_shape = WindowedCountDefinition {
        monitor_id: definition.monitor_id.clone(),
        schema_name: definition.schema_name.clone(),
        table_name: definition.table_name.clone(),
        time_column: definition.time_column.clone(),
        interval_seconds: definition.interval_seconds,
    };
    let target = resolve_target(
        transaction,
        &count_shape,
        Some(AuxiliaryColumnKind::SumInteger(&definition.value_column)),
    )
    .await?;
    qualify_explicit_grants(transaction, &target).await?;
    let source_epoch = format!(
        "windowed_sum:{}:{}:{}:{}:{}:{}:{}",
        target.schema_oid,
        target.relation_oid,
        target.time_column_attnum,
        target.time_column_type_oid,
        target.value_column_attnum,
        target.value_column_type_oid,
        target.index_oid
    );
    if expected_source_epoch.is_some_and(|expected| expected != source_epoch) {
        return Err(CountMonitorError::SourceIdentityChanged);
    }
    let source_as_of: DateTime<Utc> = transaction
        .query_one("SELECT pg_catalog.transaction_timestamp()", &[])
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    if (Utc::now() - source_as_of).num_seconds().unsigned_abs() > MAX_SOURCE_CLOCK_SKEW_SECONDS {
        return Err(CountMonitorError::Unsupported(
            "source_clock_skew_excessive",
        ));
    }
    let (window_start, window_end) = aligned_window(source_as_of, definition.interval_seconds)?;
    let sql = compile_sum_sql(definition)?;
    let plan = explain_plan(transaction, &sql, &window_start, &window_end).await?;
    qualify_sum_plan(&plan, target.relation_pages)?;
    let row = transaction
        .query_one(&sql, &[&window_start, &window_end])
        .await
        .map_err(count_monitor_database_error)?;
    let population_count =
        u64::try_from(row.get::<_, i64>(0)).map_err(|_| CountMonitorError::Database)?;
    if population_count > MAX_JSON_SAFE_INTEGER {
        return Err(CountMonitorError::Unsupported(
            "sum_population_exceeds_safe_integer",
        ));
    }
    let sum = row.get::<_, Option<i64>>(1).map(|value| value.to_string());
    if (population_count == 0) != sum.is_none() {
        return Err(CountMonitorError::Database);
    }
    Ok(WindowedSumExecution {
        binding: QualifiedCountBinding {
            source_epoch,
            relation_oid: target.relation_oid,
            time_column_attnum: target.time_column_attnum,
            index_oid: target.index_oid,
            plan_summary: bounded_plan_summary(&plan),
        },
        source_as_of,
        window_start,
        window_end,
        sum,
        population_count,
        unit: definition.unit.clone(),
        database_operation_duration_ms: started.elapsed().as_millis().min(u128::from(u64::MAX))
            as u64,
    })
}

pub(crate) async fn execute_windowed_missing_records(
    transaction: &Transaction<'_>,
    definition: &WindowedMissingRecordsDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<WindowedMissingRecordsExecution, CountMonitorError> {
    validate_missing_definition(definition)?;
    let prefix = format!(
        "windowed_missing_records:{}:",
        definition.expected_minimum_count
    );
    let expected_count_epoch = expected_source_epoch.and_then(|epoch| epoch.strip_prefix(&prefix));
    if expected_source_epoch.is_some() && expected_count_epoch.is_none() {
        return Err(CountMonitorError::SourceIdentityChanged);
    }
    let execution = execute_windowed_count(
        transaction,
        &WindowedCountDefinition {
            monitor_id: definition.monitor_id.clone(),
            schema_name: definition.schema_name.clone(),
            table_name: definition.table_name.clone(),
            time_column: definition.time_column.clone(),
            interval_seconds: definition.interval_seconds,
        },
        expected_count_epoch,
    )
    .await?;
    let missing_count = definition
        .expected_minimum_count
        .saturating_sub(execution.count);
    Ok(WindowedMissingRecordsExecution {
        binding: QualifiedCountBinding {
            source_epoch: format!("{prefix}{}", execution.binding.source_epoch),
            ..execution.binding
        },
        source_as_of: execution.source_as_of,
        window_start: execution.window_start,
        window_end: execution.window_end,
        observed_count: execution.count,
        expected_minimum_count: definition.expected_minimum_count,
        missing_count,
        database_operation_duration_ms: execution.database_operation_duration_ms,
    })
}

pub(crate) async fn execute_latest_record_age(
    transaction: &Transaction<'_>,
    definition: &LatestRecordAgeDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<LatestRecordAgeExecution, CountMonitorError> {
    validate_latest_definition(definition)?;
    let started = tokio::time::Instant::now();
    transaction
        .batch_execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
             SET LOCAL statement_timeout = '1000ms';
             SET LOCAL lock_timeout = '250ms';
             SET LOCAL idle_in_transaction_session_timeout = '2000ms';
             SET LOCAL search_path TO pg_catalog;
             SET LOCAL max_parallel_workers_per_gather = 0;
             SET LOCAL jit = off;
             SET LOCAL enable_seqscan = off;
             SET LOCAL application_name = 'blackbear-node/latest-age';",
        )
        .await
        .map_err(count_monitor_database_error)?;
    qualify_server_and_role(transaction).await?;
    let count_shape = WindowedCountDefinition {
        monitor_id: definition.monitor_id.clone(),
        schema_name: definition.schema_name.clone(),
        table_name: definition.table_name.clone(),
        time_column: definition.time_column.clone(),
        interval_seconds: definition.interval_seconds,
    };
    let target = resolve_target(transaction, &count_shape, None).await?;
    qualify_explicit_grants(transaction, &target).await?;
    let source_epoch = format!(
        "latest_record_age:{}:{}:{}:{}:{}",
        target.schema_oid,
        target.relation_oid,
        target.time_column_attnum,
        target.time_column_type_oid,
        target.index_oid
    );
    if expected_source_epoch.is_some_and(|expected| expected != source_epoch) {
        return Err(CountMonitorError::SourceIdentityChanged);
    }
    let source_as_of: DateTime<Utc> = transaction
        .query_one("SELECT pg_catalog.transaction_timestamp()", &[])
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    if (Utc::now() - source_as_of).num_seconds().unsigned_abs() > MAX_SOURCE_CLOCK_SKEW_SECONDS {
        return Err(CountMonitorError::Unsupported(
            "source_clock_skew_excessive",
        ));
    }
    let sql = compile_latest_record_age_sql(definition)?;
    let plan = explain_plan_with_params(transaction, &sql, &[]).await?;
    qualify_latest_plan(&plan, &target.index_name)?;
    let row = transaction
        .query_opt(&sql, &[])
        .await
        .map_err(count_monitor_database_error)?;
    let latest_record_at = match row {
        None => None,
        Some(row) if row.get::<_, bool>(0) => row
            .try_get::<_, Option<DateTime<Utc>>>(1)
            .map_err(|_| CountMonitorError::Unsupported("latest_record_timestamp_out_of_range"))?,
        Some(_) => {
            return Err(CountMonitorError::Unsupported(
                "latest_record_timestamp_nonfinite",
            ));
        }
    };
    if latest_record_at.is_some_and(|latest| latest > source_as_of) {
        return Err(CountMonitorError::Unsupported("latest_record_in_future"));
    }
    let age_seconds_at_source = latest_record_at
        .map(|latest| {
            u64::try_from((source_as_of - latest).num_seconds())
                .map_err(|_| CountMonitorError::Unsupported("latest_record_in_future"))
        })
        .transpose()?;
    if age_seconds_at_source.is_some_and(|age| age > MAX_JSON_SAFE_INTEGER) {
        return Err(CountMonitorError::Unsupported(
            "latest_record_age_exceeds_safe_integer",
        ));
    }
    Ok(LatestRecordAgeExecution {
        binding: QualifiedCountBinding {
            source_epoch,
            relation_oid: target.relation_oid,
            time_column_attnum: target.time_column_attnum,
            index_oid: target.index_oid,
            plan_summary: bounded_plan_summary(&plan),
        },
        source_as_of,
        latest_record_at,
        age_seconds_at_source,
        database_operation_duration_ms: started.elapsed().as_millis().min(u128::from(u64::MAX))
            as u64,
    })
}

pub(crate) async fn execute_windowed_status_distribution(
    transaction: &Transaction<'_>,
    definition: &WindowedStatusDistributionDefinition,
    expected_source_epoch: Option<&str>,
) -> Result<WindowedStatusDistributionExecution, CountMonitorError> {
    validate_status_definition(definition)?;
    let started = tokio::time::Instant::now();
    transaction
        .batch_execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
             SET LOCAL statement_timeout = '1000ms';
             SET LOCAL lock_timeout = '250ms';
             SET LOCAL idle_in_transaction_session_timeout = '2000ms';
             SET LOCAL search_path TO pg_catalog;
             SET LOCAL max_parallel_workers_per_gather = 0;
             SET LOCAL jit = off;
             SET LOCAL work_mem = '1MB';
             SET LOCAL application_name = 'blackbear-node/status-distribution';",
        )
        .await
        .map_err(count_monitor_database_error)?;
    qualify_server_and_role(transaction).await?;
    let count_shape = WindowedCountDefinition {
        monitor_id: definition.monitor_id.clone(),
        schema_name: definition.schema_name.clone(),
        table_name: definition.table_name.clone(),
        time_column: definition.time_column.clone(),
        interval_seconds: definition.interval_seconds,
    };
    let target = resolve_target(
        transaction,
        &count_shape,
        Some(AuxiliaryColumnKind::StatusText(&definition.status_column)),
    )
    .await?;
    qualify_explicit_grants(transaction, &target).await?;
    let source_epoch = format!(
        "windowed_status_distribution:{}:{}:{}:{}:{}:{}:{}:{}",
        target.schema_oid,
        target.relation_oid,
        target.time_column_attnum,
        target.time_column_type_oid,
        target.value_column_attnum,
        target.value_column_type_oid,
        target.value_column_collation_oid,
        target.index_oid
    );
    if expected_source_epoch.is_some_and(|expected| expected != source_epoch) {
        return Err(CountMonitorError::SourceIdentityChanged);
    }
    let source_as_of: DateTime<Utc> = transaction
        .query_one("SELECT pg_catalog.transaction_timestamp()", &[])
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    if (Utc::now() - source_as_of).num_seconds().unsigned_abs() > MAX_SOURCE_CLOCK_SKEW_SECONDS {
        return Err(CountMonitorError::Unsupported(
            "source_clock_skew_excessive",
        ));
    }
    let (window_start, window_end) = aligned_window(source_as_of, definition.interval_seconds)?;
    let sql = compile_status_distribution_sql(definition)?;
    let mut params: Vec<&(dyn ToSql + Sync)> = vec![&window_start, &window_end];
    params.extend(
        definition
            .categories
            .iter()
            .map(|category| &category.value as &(dyn ToSql + Sync)),
    );
    let plan = explain_plan_with_params(transaction, &sql, &params).await?;
    qualify_sum_plan(&plan, target.relation_pages)?;
    let row = transaction
        .query_one(&sql, &params)
        .await
        .map_err(count_monitor_database_error)?;
    let total_count = safe_count_from_row(&row, 0, "status_total_exceeds_safe_integer")?;
    let mut accounted = 0_u64;
    let mut buckets = Vec::with_capacity(definition.categories.len());
    for (index, category) in definition.categories.iter().enumerate() {
        let count = safe_count_from_row(&row, index + 1, "status_count_exceeds_safe_integer")?;
        accounted = accounted
            .checked_add(count)
            .ok_or(CountMonitorError::Database)?;
        buckets.push(StatusBucketCount {
            id: category.id.clone(),
            count,
        });
    }
    let other_count = total_count
        .checked_sub(accounted)
        .ok_or(CountMonitorError::Database)?;
    Ok(WindowedStatusDistributionExecution {
        binding: QualifiedCountBinding {
            source_epoch,
            relation_oid: target.relation_oid,
            time_column_attnum: target.time_column_attnum,
            index_oid: target.index_oid,
            plan_summary: bounded_plan_summary(&plan),
        },
        source_as_of,
        window_start,
        window_end,
        total_count,
        buckets,
        other_count,
        database_operation_duration_ms: started.elapsed().as_millis().min(u128::from(u64::MAX))
            as u64,
    })
}

#[derive(Clone, Debug)]
struct ResolvedTarget {
    schema_oid: i64,
    relation_oid: i64,
    time_column_attnum: i32,
    time_column_type_oid: i64,
    value_column_attnum: i32,
    value_column_type_oid: i64,
    value_column_collation_oid: i64,
    index_oid: i64,
    index_name: String,
    relation_pages: i64,
}

#[derive(Clone, Copy)]
enum AuxiliaryColumnKind<'a> {
    SumInteger(&'a str),
    StatusText(&'a str),
}

impl<'a> AuxiliaryColumnKind<'a> {
    fn name(self) -> &'a str {
        match self {
            Self::SumInteger(name) | Self::StatusText(name) => name,
        }
    }
}

async fn qualify_server_and_role(transaction: &Transaction<'_>) -> Result<(), CountMonitorError> {
    let version: i32 = transaction
        .query_one(
            "SELECT pg_catalog.current_setting('server_version_num')::pg_catalog.int4",
            &[],
        )
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    if !(140_000..190_000).contains(&version) {
        return Err(CountMonitorError::Unsupported(
            "postgres_version_unsupported",
        ));
    }
    let row = transaction
        .query_one(
            "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolconnlimit,
                    EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members memberships WHERE memberships.member = roles.oid),
                    pg_catalog.has_database_privilege(CURRENT_USER, pg_catalog.current_database(), 'TEMP')
             FROM pg_catalog.pg_roles roles
             WHERE roles.rolname = SESSION_USER",
            &[],
        )
        .await
        .map_err(count_monitor_database_error)?;
    let can_login: bool = row.get(0);
    let excessive = row.get::<_, bool>(1)
        || row.get::<_, bool>(2)
        || row.get::<_, bool>(3)
        || row.get::<_, bool>(4)
        || row.get::<_, bool>(5);
    let connection_limit: i32 = row.get(6);
    let has_memberships: bool = row.get(7);
    let can_create_temporary_tables: bool = row.get(8);
    if !can_login || excessive {
        return Err(CountMonitorError::Restricted("role_attribute_excessive"));
    }
    if connection_limit != 1 {
        return Err(CountMonitorError::Restricted("connection_limit_invalid"));
    }
    if has_memberships {
        return Err(CountMonitorError::Restricted("role_membership_excessive"));
    }
    if can_create_temporary_tables {
        return Err(CountMonitorError::Restricted(
            "effective_database_privilege_excessive",
        ));
    }
    Ok(())
}

async fn resolve_target(
    transaction: &Transaction<'_>,
    definition: &WindowedCountDefinition,
    auxiliary_column: Option<AuxiliaryColumnKind<'_>>,
) -> Result<ResolvedTarget, CountMonitorError> {
    let value_column = auxiliary_column.map_or("", AuxiliaryColumnKind::name);
    let row = transaction
        .query_opt(
            "SELECT namespace.oid::pg_catalog.int8,
                    relation.oid::pg_catalog.int8,
                    attribute.attnum::pg_catalog.int4,
                    attribute.atttypid::pg_catalog.int8,
                    relation.relkind::pg_catalog.text,
                    relation.relpersistence::pg_catalog.text,
                    relation.relrowsecurity,
                    relation.relforcerowsecurity,
                    attribute.attnotnull,
                    relation.relpages::pg_catalog.int8,
                    namespace.nspowner = roles.oid,
                    relation.relowner = roles.oid,
                    database.datdba = roles.oid,
                    pg_catalog.has_schema_privilege(CURRENT_USER, namespace.oid, 'USAGE'),
                    pg_catalog.has_schema_privilege(CURRENT_USER, namespace.oid, 'CREATE'),
                    pg_catalog.has_column_privilege(CURRENT_USER, relation.oid, attribute.attnum, 'SELECT'),
                    pg_catalog.has_table_privilege(CURRENT_USER, relation.oid, 'SELECT'),
                    EXISTS (
                        SELECT 1 FROM pg_catalog.pg_attribute other_attribute
                        WHERE other_attribute.attrelid = relation.oid
                          AND other_attribute.attnum > 0
                          AND NOT other_attribute.attisdropped
                          AND other_attribute.attnum <> attribute.attnum
                          AND ($4 = '' OR other_attribute.attnum <> value_attribute.attnum)
                          AND pg_catalog.has_column_privilege(CURRENT_USER, relation.oid, other_attribute.attnum, 'SELECT')
                    ),
                    pg_catalog.has_table_privilege(CURRENT_USER, relation.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES'),
                    NOT EXISTS (
                        SELECT 1 FROM pg_catalog.pg_inherits inheritance
                        WHERE inheritance.inhrelid = relation.oid OR inheritance.inhparent = relation.oid
                    ),
                    COALESCE((
                        SELECT index_definition.indexrelid::pg_catalog.int8
                        FROM pg_catalog.pg_index index_definition
                        JOIN pg_catalog.pg_class index_relation ON index_relation.oid = index_definition.indexrelid
                        JOIN pg_catalog.pg_am access_method ON access_method.oid = index_relation.relam
                        JOIN pg_catalog.pg_opclass operator_class ON operator_class.oid = index_definition.indclass[0]
                        JOIN pg_catalog.pg_namespace operator_namespace ON operator_namespace.oid = operator_class.opcnamespace
                        WHERE index_definition.indrelid = relation.oid
                          AND index_definition.indisvalid
                          AND index_definition.indisready
                          AND index_definition.indislive
                          AND index_definition.indpred IS NULL
                          AND index_definition.indexprs IS NULL
                          AND index_definition.indnkeyatts >= 1
                          AND index_definition.indkey[0] = attribute.attnum
                          AND ($4 = '' OR value_attribute.attnum = ANY(index_definition.indkey))
                          AND access_method.amname = 'btree'
                          AND operator_class.opcname = 'timestamptz_ops'
                          AND operator_namespace.nspname = 'pg_catalog'
                          AND operator_class.opcintype = 1184
                        ORDER BY index_definition.indexrelid
                        LIMIT 1
                    ), 0)::pg_catalog.int8,
                    COALESCE(value_attribute.attnum, 0)::pg_catalog.int4,
                    COALESCE(value_attribute.atttypid, 0)::pg_catalog.int8,
                    COALESCE(value_attribute.attnotnull, false),
                    CASE WHEN $4 = '' THEN true ELSE pg_catalog.has_column_privilege(CURRENT_USER, relation.oid, value_attribute.attnum, 'SELECT') END,
                    COALESCE(value_attribute.attcollation, 0)::pg_catalog.int8
             FROM pg_catalog.pg_namespace namespace
             JOIN pg_catalog.pg_class relation ON relation.relnamespace = namespace.oid
             JOIN pg_catalog.pg_attribute attribute ON attribute.attrelid = relation.oid
             LEFT JOIN pg_catalog.pg_attribute value_attribute
               ON value_attribute.attrelid = relation.oid
              AND value_attribute.attname = $4
              AND value_attribute.attnum > 0
              AND NOT value_attribute.attisdropped
             JOIN pg_catalog.pg_roles roles ON roles.rolname = SESSION_USER
             JOIN pg_catalog.pg_database database ON database.datname = pg_catalog.current_database()
             WHERE namespace.nspname = $1
               AND relation.relname = $2
               AND attribute.attname = $3
               AND attribute.attnum > 0
               AND NOT attribute.attisdropped",
            &[
                &definition.schema_name,
                &definition.table_name,
                &definition.time_column,
                &value_column,
            ],
        )
        .await
        .map_err(count_monitor_database_error)?
        .ok_or(CountMonitorError::Unsupported("source_object_missing"))?;

    let relation_kind: String = row.get(4);
    let persistence: String = row.get(5);
    if relation_kind != "r" || persistence != "p" || !row.get::<_, bool>(19) {
        return Err(CountMonitorError::Unsupported("relation_kind_unsupported"));
    }
    if row.get::<_, bool>(6) || row.get::<_, bool>(7) {
        return Err(CountMonitorError::Unsupported("row_security_unsupported"));
    }
    if !row.get::<_, bool>(8) || row.get::<_, i64>(3) != 1184 {
        return Err(CountMonitorError::Unsupported(
            "time_column_type_unsupported",
        ));
    }
    if row.get::<_, bool>(10) || row.get::<_, bool>(11) || row.get::<_, bool>(12) {
        return Err(CountMonitorError::Restricted("database_or_object_owner"));
    }
    if !row.get::<_, bool>(13) {
        return Err(CountMonitorError::Restricted("schema_usage_missing"));
    }
    if row.get::<_, bool>(14) {
        return Err(CountMonitorError::Restricted("schema_create_excessive"));
    }
    if !row.get::<_, bool>(15) {
        return Err(CountMonitorError::Restricted("column_select_missing"));
    }
    let value_column_attnum: i32 = row.get(21);
    let value_column_type_oid: i64 = row.get(22);
    if let Some(auxiliary_column) = auxiliary_column {
        if value_column_attnum == 0 || value_column_attnum == row.get::<_, i32>(2) {
            return Err(CountMonitorError::Unsupported("value_column_unsupported"));
        }
        if !row.get::<_, bool>(23) {
            return Err(CountMonitorError::Unsupported(match auxiliary_column {
                AuxiliaryColumnKind::SumInteger(_) => "sum_value_column_type_unsupported",
                AuxiliaryColumnKind::StatusText(_) => "status_column_nullable_unsupported",
            }));
        }
        match auxiliary_column {
            AuxiliaryColumnKind::SumInteger(_) if !matches!(value_column_type_oid, 21 | 23) => {
                return Err(CountMonitorError::Unsupported(
                    "sum_value_column_type_unsupported",
                ));
            }
            AuxiliaryColumnKind::StatusText(_) if !matches!(value_column_type_oid, 25 | 1043) => {
                return Err(CountMonitorError::Unsupported(
                    "status_column_type_unsupported",
                ));
            }
            _ => {}
        }
        if !row.get::<_, bool>(24) {
            return Err(CountMonitorError::Restricted("value_column_select_missing"));
        }
    }
    if row.get::<_, bool>(16) || row.get::<_, bool>(17) || row.get::<_, bool>(18) {
        return Err(CountMonitorError::Restricted(
            "table_or_column_privilege_excessive",
        ));
    }
    let index_oid: i64 = row.get(20);
    if index_oid == 0 {
        return Err(CountMonitorError::Unsupported("leading_time_index_missing"));
    }
    let index_name: String = transaction
        .query_one(
            "SELECT relname::pg_catalog.text FROM pg_catalog.pg_class WHERE oid::pg_catalog.int8 = $1::pg_catalog.int8",
            &[&index_oid],
        )
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    Ok(ResolvedTarget {
        schema_oid: row.get(0),
        relation_oid: row.get(1),
        time_column_attnum: row.get(2),
        time_column_type_oid: row.get(3),
        value_column_attnum,
        value_column_type_oid,
        value_column_collation_oid: row.get(25),
        index_oid,
        index_name,
        relation_pages: row.get(9),
    })
}

async fn qualify_explicit_grants(
    transaction: &Transaction<'_>,
    target: &ResolvedTarget,
) -> Result<(), CountMonitorError> {
    let has_excessive_grant: bool = transaction
        .query_one(
            "SELECT EXISTS (
                SELECT 1
                FROM pg_catalog.pg_namespace object
                WHERE pg_catalog.has_schema_privilege(CURRENT_USER, object.oid, 'CREATE')
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_class object
                JOIN pg_catalog.pg_namespace namespace ON namespace.oid = object.relnamespace
                WHERE object.oid::pg_catalog.int8 <> $2
                  AND object.relkind = 'r'
                  AND namespace.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND namespace.nspname NOT LIKE 'pg_toast%'
                  AND pg_catalog.has_table_privilege(CURRENT_USER, object.oid, 'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_namespace object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.nspacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                  AND NOT (object.oid::pg_catalog.int8 = $1 AND grant_row.privilege_type = 'USAGE' AND NOT grant_row.is_grantable)
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_class object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.relacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_attribute object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.attacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                  AND NOT (object.attrelid::pg_catalog.int8 = $2 AND object.attnum::pg_catalog.int4 IN ($3, $4) AND grant_row.privilege_type = 'SELECT' AND NOT grant_row.is_grantable)
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_database object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.datacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                  AND NOT (object.datname = pg_catalog.current_database() AND grant_row.privilege_type = 'CONNECT' AND NOT grant_row.is_grantable)
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_proc object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.proacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_type object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.typacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_language object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.lanacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_largeobject_metadata object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.lomacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_foreign_data_wrapper object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.fdwacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_foreign_server object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.srvacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_tablespace object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.spcacl) grant_row
                JOIN pg_catalog.pg_roles role ON role.oid = grant_row.grantee
                WHERE role.rolname = SESSION_USER
                UNION ALL
                SELECT 1
                FROM pg_catalog.pg_default_acl object
                CROSS JOIN LATERAL pg_catalog.aclexplode(object.defaclacl) grant_row
                JOIN pg_catalog.pg_roles session_role ON session_role.rolname = SESSION_USER
                WHERE grant_row.grantee = session_role.oid OR object.defaclrole = session_role.oid
            )",
            &[
                &target.schema_oid,
                &target.relation_oid,
                &target.time_column_attnum,
                &target.value_column_attnum,
            ],
        )
        .await
        .map_err(count_monitor_database_error)?
        .get(0);
    if has_excessive_grant {
        return Err(CountMonitorError::Restricted(
            "explicit_privilege_scope_excessive",
        ));
    }
    Ok(())
}

async fn explain_plan(
    transaction: &Transaction<'_>,
    sql: &str,
    window_start: &DateTime<Utc>,
    window_end: &DateTime<Utc>,
) -> Result<String, CountMonitorError> {
    explain_plan_with_params(transaction, sql, &[window_start, window_end]).await
}

async fn explain_plan_with_params(
    transaction: &Transaction<'_>,
    sql: &str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<String, CountMonitorError> {
    let rows = transaction
        .query(&format!("EXPLAIN (FORMAT TEXT, COSTS TRUE) {sql}"), params)
        .await
        .map_err(count_monitor_database_error)?;
    let mut plan = String::new();
    for row in rows {
        let line: String = row.get(0);
        if plan.len().saturating_add(line.len()).saturating_add(1) > 64 * 1024 {
            return Err(CountMonitorError::UnsafePlan("query_plan_too_large"));
        }
        plan.push_str(&line);
        plan.push('\n');
    }
    Ok(plan)
}

fn safe_count_from_row(
    row: &tokio_postgres::Row,
    index: usize,
    excessive_reason: &'static str,
) -> Result<u64, CountMonitorError> {
    let count = u64::try_from(row.get::<_, i64>(index)).map_err(|_| CountMonitorError::Database)?;
    if count > MAX_JSON_SAFE_INTEGER {
        return Err(CountMonitorError::Unsupported(excessive_reason));
    }
    Ok(count)
}

fn qualify_plan(plan: &str, relation_pages: i64) -> Result<(), CountMonitorError> {
    if ["Foreign Scan", "Custom Scan", "Function Scan"]
        .iter()
        .any(|node| plan.contains(node))
    {
        return Err(CountMonitorError::UnsafePlan("unsafe_plan_node"));
    }
    if relation_pages > 128 && plan.contains("Seq Scan") {
        return Err(CountMonitorError::UnsafePlan(
            "large_sequential_scan_rejected",
        ));
    }
    if maximum_plan_rows(plan) > 100_000 {
        return Err(CountMonitorError::UnsafePlan("plan_row_estimate_excessive"));
    }
    Ok(())
}

fn qualify_sum_plan(plan: &str, relation_pages: i64) -> Result<(), CountMonitorError> {
    qualify_plan(plan, relation_pages)?;
    if maximum_plan_rows(plan) > 50_000 {
        return Err(CountMonitorError::UnsafePlan(
            "sum_plan_row_estimate_excessive",
        ));
    }
    Ok(())
}

fn qualify_latest_plan(plan: &str, index_name: &str) -> Result<(), CountMonitorError> {
    let quoted_index = quote_identifier(index_name)?;
    let uses_qualified_index = plan.contains(&format!(" using {index_name} "))
        || plan.contains(&format!(" using {quoted_index} "));
    if [
        "Foreign Scan",
        "Custom Scan",
        "Function Scan",
        "Seq Scan",
        "Sort",
    ]
    .iter()
    .any(|node| plan.contains(node))
        || !(plan.contains("Index Scan Backward") || plan.contains("Index Only Scan Backward"))
        || !uses_qualified_index
    {
        return Err(CountMonitorError::UnsafePlan(
            "latest_record_index_plan_required",
        ));
    }
    Ok(())
}

fn maximum_plan_rows(plan: &str) -> u64 {
    plan.match_indices("rows=")
        .filter_map(|(index, _)| {
            let digits = plan[index + 5..]
                .bytes()
                .take_while(u8::is_ascii_digit)
                .collect::<Vec<_>>();
            std::str::from_utf8(&digits).ok()?.parse().ok()
        })
        .max()
        .unwrap_or_default()
}

fn bounded_plan_summary(plan: &str) -> String {
    plan.lines()
        .next()
        .unwrap_or("qualified plan")
        .chars()
        .take(240)
        .collect()
}

pub fn compile_count_sql(
    definition: &WindowedCountDefinition,
) -> Result<String, CountMonitorError> {
    validate_definition(definition)?;
    Ok(format!(
        "SELECT pg_catalog.count(*)::pg_catalog.int8 FROM ONLY {}.{} WHERE {} >= $1::pg_catalog.timestamptz AND {} < $2::pg_catalog.timestamptz",
        quote_identifier(&definition.schema_name)?,
        quote_identifier(&definition.table_name)?,
        quote_identifier(&definition.time_column)?,
        quote_identifier(&definition.time_column)?,
    ))
}

pub fn compile_sum_sql(definition: &WindowedSumDefinition) -> Result<String, CountMonitorError> {
    validate_sum_definition(definition)?;
    Ok(format!(
        "SELECT pg_catalog.count(*)::pg_catalog.int8, pg_catalog.sum({})::pg_catalog.int8 FROM ONLY {}.{} WHERE {} >= $1::pg_catalog.timestamptz AND {} < $2::pg_catalog.timestamptz",
        quote_identifier(&definition.value_column)?,
        quote_identifier(&definition.schema_name)?,
        quote_identifier(&definition.table_name)?,
        quote_identifier(&definition.time_column)?,
        quote_identifier(&definition.time_column)?,
    ))
}

pub fn compile_latest_record_age_sql(
    definition: &LatestRecordAgeDefinition,
) -> Result<String, CountMonitorError> {
    validate_latest_definition(definition)?;
    let time_column = quote_identifier(&definition.time_column)?;
    Ok(format!(
        "SELECT pg_catalog.isfinite({time_column}), CASE WHEN pg_catalog.isfinite({time_column}) THEN {time_column} ELSE NULL END FROM ONLY {}.{} ORDER BY {time_column} DESC LIMIT 1",
        quote_identifier(&definition.schema_name)?,
        quote_identifier(&definition.table_name)?,
    ))
}

pub fn compile_status_distribution_sql(
    definition: &WindowedStatusDistributionDefinition,
) -> Result<String, CountMonitorError> {
    validate_status_definition(definition)?;
    let status_column = quote_identifier(&definition.status_column)?;
    let bucket_expressions = definition
        .categories
        .iter()
        .enumerate()
        .map(|(index, _)| {
            format!(
                "pg_catalog.count(*) FILTER (WHERE {status_column}::pg_catalog.text COLLATE pg_catalog.\"C\" = ${}::pg_catalog.text COLLATE pg_catalog.\"C\")::pg_catalog.int8",
                index + 3
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "SELECT pg_catalog.count(*)::pg_catalog.int8, {bucket_expressions} FROM ONLY {}.{} WHERE {} >= $1::pg_catalog.timestamptz AND {} < $2::pg_catalog.timestamptz",
        quote_identifier(&definition.schema_name)?,
        quote_identifier(&definition.table_name)?,
        quote_identifier(&definition.time_column)?,
        quote_identifier(&definition.time_column)?,
    ))
}

pub fn aligned_window(
    source_as_of: DateTime<Utc>,
    interval_seconds: u64,
) -> Result<(DateTime<Utc>, DateTime<Utc>), CountMonitorError> {
    validate_interval(interval_seconds)?;
    let interval = i64::try_from(interval_seconds)
        .map_err(|_| CountMonitorError::InvalidDefinition("interval_out_of_range"))?;
    let end_seconds = source_as_of.timestamp().div_euclid(interval) * interval;
    let window_end = DateTime::from_timestamp(end_seconds, 0)
        .ok_or(CountMonitorError::InvalidDefinition("window_out_of_range"))?;
    let window_start = window_end - ChronoDuration::seconds(interval);
    Ok((window_start, window_end))
}

fn validate_definition(definition: &WindowedCountDefinition) -> Result<(), CountMonitorError> {
    if definition.monitor_id.trim().is_empty() || definition.monitor_id.len() > 128 {
        return Err(CountMonitorError::InvalidDefinition("monitor_id_invalid"));
    }
    validate_interval(definition.interval_seconds)?;
    for value in [
        &definition.schema_name,
        &definition.table_name,
        &definition.time_column,
    ] {
        quote_identifier(value)?;
    }
    Ok(())
}

fn validate_sum_definition(definition: &WindowedSumDefinition) -> Result<(), CountMonitorError> {
    validate_definition(&WindowedCountDefinition {
        monitor_id: definition.monitor_id.clone(),
        schema_name: definition.schema_name.clone(),
        table_name: definition.table_name.clone(),
        time_column: definition.time_column.clone(),
        interval_seconds: definition.interval_seconds,
    })?;
    quote_identifier(&definition.value_column)?;
    if definition.value_column == definition.time_column {
        return Err(CountMonitorError::InvalidDefinition(
            "value_column_must_be_distinct",
        ));
    }
    if definition.unit.trim() != definition.unit
        || definition.unit.is_empty()
        || definition.unit.len() > 32
        || definition.unit.chars().any(char::is_control)
    {
        return Err(CountMonitorError::InvalidDefinition("unit_invalid"));
    }
    Ok(())
}

fn validate_latest_definition(
    definition: &LatestRecordAgeDefinition,
) -> Result<(), CountMonitorError> {
    validate_definition(&WindowedCountDefinition {
        monitor_id: definition.monitor_id.clone(),
        schema_name: definition.schema_name.clone(),
        table_name: definition.table_name.clone(),
        time_column: definition.time_column.clone(),
        interval_seconds: definition.interval_seconds,
    })
}

fn validate_missing_definition(
    definition: &WindowedMissingRecordsDefinition,
) -> Result<(), CountMonitorError> {
    validate_definition(&WindowedCountDefinition {
        monitor_id: definition.monitor_id.clone(),
        schema_name: definition.schema_name.clone(),
        table_name: definition.table_name.clone(),
        time_column: definition.time_column.clone(),
        interval_seconds: definition.interval_seconds,
    })?;
    if !(1..=MAX_JSON_SAFE_INTEGER).contains(&definition.expected_minimum_count) {
        return Err(CountMonitorError::InvalidDefinition(
            "expected_minimum_count_invalid",
        ));
    }
    Ok(())
}

fn validate_status_definition(
    definition: &WindowedStatusDistributionDefinition,
) -> Result<(), CountMonitorError> {
    validate_definition(&WindowedCountDefinition {
        monitor_id: definition.monitor_id.clone(),
        schema_name: definition.schema_name.clone(),
        table_name: definition.table_name.clone(),
        time_column: definition.time_column.clone(),
        interval_seconds: definition.interval_seconds,
    })?;
    quote_identifier(&definition.status_column)?;
    if definition.status_column == definition.time_column {
        return Err(CountMonitorError::InvalidDefinition(
            "status_column_must_be_distinct",
        ));
    }
    if definition.categories.is_empty() || definition.categories.len() > 16 {
        return Err(CountMonitorError::InvalidDefinition(
            "status_categories_invalid",
        ));
    }
    let mut ids = std::collections::HashSet::new();
    let mut values = std::collections::HashSet::new();
    for category in &definition.categories {
        quote_identifier(&category.id)?;
        if category.id == "other"
            || category.value.trim() != category.value
            || category.value.is_empty()
            || category.value.len() > 63
            || category.value.contains('\0')
            || !ids.insert(category.id.as_str())
            || !values.insert(category.value.as_str())
        {
            return Err(CountMonitorError::InvalidDefinition(
                "status_categories_invalid",
            ));
        }
    }
    Ok(())
}

fn validate_interval(interval_seconds: u64) -> Result<(), CountMonitorError> {
    if !(MIN_COUNT_MONITOR_INTERVAL_SECONDS..=MAX_COUNT_MONITOR_INTERVAL_SECONDS)
        .contains(&interval_seconds)
    {
        return Err(CountMonitorError::InvalidDefinition(
            "interval_out_of_range",
        ));
    }
    Ok(())
}

fn quote_identifier(value: &str) -> Result<String, CountMonitorError> {
    if value.is_empty()
        || value.len() > 63
        || value
            .chars()
            .any(|character| character == '\0' || character.is_control())
    {
        return Err(CountMonitorError::InvalidDefinition("identifier_invalid"));
    }
    Ok(format!("\"{}\"", value.replace('"', "\"\"")))
}

fn count_monitor_database_error(error: PostgresError) -> CountMonitorError {
    match error.code().map(|code| code.code()) {
        Some("57014") => CountMonitorError::Timeout,
        Some("42501") => CountMonitorError::Restricted("object_privilege_missing"),
        _ => CountMonitorError::Database,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition() -> WindowedCountDefinition {
        WindowedCountDefinition {
            monitor_id: "monitor-1".into(),
            schema_name: "app".into(),
            table_name: "events".into(),
            time_column: "created_at".into(),
            interval_seconds: 300,
        }
    }

    #[test]
    fn compiler_has_one_fixed_shape_and_quotes_identifiers() {
        let mut definition = definition();
        definition.table_name = "order\"events".into();
        assert_eq!(
            compile_count_sql(&definition).expect("definition compiles"),
            "SELECT pg_catalog.count(*)::pg_catalog.int8 FROM ONLY \"app\".\"order\"\"events\" WHERE \"created_at\" >= $1::pg_catalog.timestamptz AND \"created_at\" < $2::pg_catalog.timestamptz"
        );
    }

    #[test]
    fn sum_compiler_is_fixed_exact_and_rejects_ambiguous_configuration() {
        let mut definition = WindowedSumDefinition {
            monitor_id: "monitor-sum".into(),
            schema_name: "app".into(),
            table_name: "events".into(),
            time_column: "created_at".into(),
            value_column: "amount_cents".into(),
            unit: "cents".into(),
            interval_seconds: 300,
        };
        assert_eq!(
            compile_sum_sql(&definition).expect("sum definition compiles"),
            "SELECT pg_catalog.count(*)::pg_catalog.int8, pg_catalog.sum(\"amount_cents\")::pg_catalog.int8 FROM ONLY \"app\".\"events\" WHERE \"created_at\" >= $1::pg_catalog.timestamptz AND \"created_at\" < $2::pg_catalog.timestamptz"
        );
        definition.value_column = definition.time_column.clone();
        assert_eq!(
            compile_sum_sql(&definition),
            Err(CountMonitorError::InvalidDefinition(
                "value_column_must_be_distinct"
            ))
        );
        definition.value_column = "amount_cents".into();
        definition.unit.clear();
        assert_eq!(
            compile_sum_sql(&definition),
            Err(CountMonitorError::InvalidDefinition("unit_invalid"))
        );
    }

    #[test]
    fn latest_and_status_compilers_are_indexed_bounded_and_parameterized() {
        let latest = LatestRecordAgeDefinition {
            monitor_id: "monitor-age".into(),
            schema_name: "app".into(),
            table_name: "events".into(),
            time_column: "created_at".into(),
            interval_seconds: 300,
        };
        assert_eq!(
            compile_latest_record_age_sql(&latest).expect("latest definition compiles"),
            "SELECT pg_catalog.isfinite(\"created_at\"), CASE WHEN pg_catalog.isfinite(\"created_at\") THEN \"created_at\" ELSE NULL END FROM ONLY \"app\".\"events\" ORDER BY \"created_at\" DESC LIMIT 1"
        );
        assert!(
            qualify_latest_plan(
                "Limit (rows=1)\n  -> Index Only Scan Backward using events_occurred_at_idx on events (rows=1000000)",
                "events_occurred_at_idx"
            )
            .is_ok()
        );
        assert_eq!(
            qualify_latest_plan(
                "Limit (rows=1)\n  -> Sort\n    -> Seq Scan on events (rows=10)",
                "events_occurred_at_idx"
            ),
            Err(CountMonitorError::UnsafePlan(
                "latest_record_index_plan_required"
            ))
        );
        assert_eq!(
            qualify_latest_plan(
                "Limit (rows=1)\n  -> Index Only Scan Backward using competing_idx on events (rows=100)",
                "events_occurred_at_idx"
            ),
            Err(CountMonitorError::UnsafePlan(
                "latest_record_index_plan_required"
            ))
        );

        let mut status = WindowedStatusDistributionDefinition {
            monitor_id: "monitor-status".into(),
            schema_name: "app".into(),
            table_name: "events".into(),
            time_column: "created_at".into(),
            status_column: "status".into(),
            categories: vec![
                StatusCategory {
                    id: "paid".into(),
                    value: "paid'; DROP TABLE events; --".into(),
                },
                StatusCategory {
                    id: "failed".into(),
                    value: "failed".into(),
                },
            ],
            interval_seconds: 300,
        };
        let sql = compile_status_distribution_sql(&status).expect("status definition compiles");
        assert!(sql.contains("$3::pg_catalog.text"));
        assert!(sql.contains("$4::pg_catalog.text"));
        assert!(!sql.contains("DROP TABLE"));
        status.categories[1].id = "paid".into();
        assert_eq!(
            compile_status_distribution_sql(&status),
            Err(CountMonitorError::InvalidDefinition(
                "status_categories_invalid"
            ))
        );
    }

    #[test]
    fn invalid_identifiers_and_unsafe_interval_are_rejected() {
        let mut definition = definition();
        definition.schema_name = "public\0drop".into();
        assert_eq!(
            compile_count_sql(&definition),
            Err(CountMonitorError::InvalidDefinition("identifier_invalid"))
        );
        definition.schema_name = "public".into();
        definition.interval_seconds = 299;
        assert_eq!(
            compile_count_sql(&definition),
            Err(CountMonitorError::InvalidDefinition(
                "interval_out_of_range"
            ))
        );
    }

    #[test]
    fn aligned_window_is_half_open_and_deterministic() {
        let source_as_of = DateTime::parse_from_rfc3339("2026-08-25T12:07:14.123Z")
            .expect("fixture parses")
            .with_timezone(&Utc);
        let (start, end) = aligned_window(source_as_of, 300).expect("window aligns");
        assert_eq!(start.to_rfc3339(), "2026-08-25T12:00:00+00:00");
        assert_eq!(end.to_rfc3339(), "2026-08-25T12:05:00+00:00");
    }

    #[test]
    fn plan_row_parser_and_gates_are_bounded() {
        assert_eq!(
            maximum_plan_rows("Aggregate (rows=1)\n  -> Index Scan (rows=345)"),
            345
        );
        assert!(qualify_plan("Seq Scan (rows=5)", 128).is_ok());
        assert_eq!(
            qualify_plan("Seq Scan (rows=5)", 129),
            Err(CountMonitorError::UnsafePlan(
                "large_sequential_scan_rejected"
            ))
        );
        assert!(qualify_sum_plan("Index Scan (rows=50000)", 1).is_ok());
        assert_eq!(
            qualify_sum_plan("Index Scan (rows=50001)", 1),
            Err(CountMonitorError::UnsafePlan(
                "sum_plan_row_estimate_excessive"
            ))
        );
    }
}
