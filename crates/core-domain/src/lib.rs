use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum DatabaseEngine {
    #[serde(rename = "postgresql")]
    PostgreSql,
    #[serde(rename = "mssql")]
    MicrosoftSqlServer,
    #[serde(rename = "clickhouse")]
    ClickHouse,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct DatabaseScope {
    pub project_id: String,
    pub environment: String,
    pub engine: DatabaseEngine,
    pub instance_id: String,
    pub database_name: String,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricTemporality {
    #[default]
    Delta,
    Cumulative,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct QuerySeriesIdentity {
    pub source: String,
    pub native_query_id: String,
    pub native_statement_id: Option<String>,
    pub native_user_id: Option<String>,
    pub native_database_id: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceAvailability {
    Available,
    Stale,
    Restricted,
    Unavailable,
    Unsupported,
    Unknown,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceCoverage {
    Complete,
    Partial,
    Skipped,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct CapabilityEvidence {
    pub capability: String,
    pub state: String,
    pub reason_code: Option<String>,
    pub evidence_source: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct QueryCollectionEvidence {
    pub collection_id: String,
    pub collected_at: DateTime<Utc>,
    pub scope: DatabaseScope,
    pub connector: String,
    pub engine_version: String,
    #[serde(default)]
    pub engine_variant: Option<String>,
    #[serde(default)]
    pub engine_edition: Option<String>,
    #[serde(default)]
    pub support_state: String,
    #[serde(default)]
    pub discovery_schema_version: u16,
    #[serde(default)]
    pub capabilities: Vec<CapabilityEvidence>,
    pub source_epoch: Option<String>,
    pub temporality: MetricTemporality,
    pub availability: EvidenceAvailability,
    pub coverage: EvidenceCoverage,
    pub reason_code: Option<String>,
    pub observation_count: usize,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct QueryObservation {
    pub observation_id: String,
    #[serde(default)]
    pub collection_id: Option<String>,
    pub observed_at: DateTime<Utc>,
    #[serde(default)]
    pub window_start: Option<DateTime<Utc>>,
    pub scope: DatabaseScope,
    #[serde(default)]
    pub series: QuerySeriesIdentity,
    #[serde(default)]
    pub source_epoch: Option<String>,
    #[serde(default)]
    pub temporality: MetricTemporality,
    pub fingerprint: String,
    pub normalized_sql: String,
    pub calls: u64,
    pub total_duration_ms: f64,
    pub rows: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct MonitoringSample {
    pub captured_at: DateTime<Utc>,
    pub scope: DatabaseScope,
    pub cpu_percent: f64,
    pub memory_percent: f64,
    pub active_sessions: u32,
    pub blocked_sessions: u32,
    pub operations_per_second: f64,
    pub database_ingress_bytes_per_second: f64,
    pub database_egress_bytes_per_second: f64,
    pub telemetry_raw_bytes_per_second: f64,
    pub telemetry_egress_bytes_per_second: f64,
    pub cache_hit_percent: f64,
    pub replication_lag_seconds: f64,
    pub database_time_ms: f64,
    pub cpu_wait_ms: f64,
    pub io_wait_ms: f64,
    pub lock_wait_ms: f64,
    pub network_wait_ms: f64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct DatabaseSession {
    pub observed_at: DateTime<Utc>,
    pub scope: DatabaseScope,
    pub session_id: String,
    pub database_user: String,
    pub application: String,
    pub state: String,
    pub duration_ms: u64,
    pub wait_event: Option<String>,
    pub query_summary: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CollectorCircuitState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct CollectorTargetHealth {
    pub schema_version: u16,
    pub observed_at: Option<DateTime<Utc>>,
    pub scope: DatabaseScope,
    pub connector: String,
    pub status: String,
    pub circuit_state: CollectorCircuitState,
    pub evidence_availability: EvidenceAvailability,
    pub evidence_coverage: EvidenceCoverage,
    pub reason_code: Option<String>,
    pub consecutive_failures: u32,
    pub last_duration_ms: Option<u64>,
    pub last_observation_count: Option<usize>,
    pub last_batch_bytes: Option<usize>,
    pub last_collection_complete: Option<bool>,
    pub effective_interval_seconds: Option<u64>,
    pub next_attempt_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CollectionAttemptClass {
    CompleteSuccess,
    ExpectedPartial,
    TransientUnavailable,
    Restricted,
    Unsupported,
    StorageBackpressure,
    Failure,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CancellationState {
    NotRequired,
    Confirmed,
    Unconfirmed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct CollectionRunEvidence {
    pub schema_version: u16,
    pub run_id: String,
    #[serde(default)]
    pub collection_id: Option<String>,
    pub started_at: DateTime<Utc>,
    pub completed_at: DateTime<Utc>,
    pub scope: DatabaseScope,
    pub connector: String,
    pub attempt_class: CollectionAttemptClass,
    pub reason_code: Option<String>,
    pub attempt_duration_ms: u64,
    pub admission_wait_ms: u64,
    pub collection_pipeline_duration_ms: Option<u64>,
    pub database_operation_duration_ms: Option<u64>,
    pub observation_count: Option<usize>,
    pub encoded_batch_bytes: Option<usize>,
    pub collection_complete: Option<bool>,
    pub evidence_availability: EvidenceAvailability,
    pub evidence_coverage: EvidenceCoverage,
    pub circuit_state: CollectorCircuitState,
    pub consecutive_failures: u32,
    pub effective_interval_seconds: u64,
    pub next_attempt_at: DateTime<Utc>,
    pub cancellation_state: CancellationState,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CustomMonitorTemplate {
    WindowedCount,
    WindowedSum,
    LatestRecordAge,
    WindowedMissingRecords,
    WindowedStatusDistribution,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatusCategoryDefinition {
    pub id: String,
    pub value: String,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CustomMonitorDefinition {
    #[default]
    WindowedCount,
    WindowedSum {
        value_column: String,
        unit: String,
    },
    LatestRecordAge,
    WindowedMissingRecords {
        expected_minimum_count: u64,
    },
    WindowedStatusDistribution {
        status_column: String,
        categories: Vec<StatusCategoryDefinition>,
    },
}

impl CustomMonitorDefinition {
    #[must_use]
    pub fn template(&self) -> CustomMonitorTemplate {
        match self {
            Self::WindowedCount => CustomMonitorTemplate::WindowedCount,
            Self::WindowedSum { .. } => CustomMonitorTemplate::WindowedSum,
            Self::LatestRecordAge => CustomMonitorTemplate::LatestRecordAge,
            Self::WindowedMissingRecords { .. } => CustomMonitorTemplate::WindowedMissingRecords,
            Self::WindowedStatusDistribution { .. } => {
                CustomMonitorTemplate::WindowedStatusDistribution
            }
        }
    }

    #[must_use]
    pub fn run_schema_version(&self) -> u16 {
        match self {
            Self::WindowedCount | Self::WindowedSum { .. } => 2,
            Self::LatestRecordAge
            | Self::WindowedMissingRecords { .. }
            | Self::WindowedStatusDistribution { .. } => 3,
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        match self {
            Self::WindowedCount | Self::LatestRecordAge => Ok(()),
            Self::WindowedSum { value_column, unit } => {
                if value_column.trim() != value_column
                    || value_column.is_empty()
                    || value_column.len() > 63
                    || value_column
                        .chars()
                        .any(|character| character == '\0' || character.is_control())
                {
                    return Err("sum value column is outside the bounded policy");
                }
                validate_monitor_unit(unit)
            }
            Self::WindowedMissingRecords {
                expected_minimum_count,
            } if (1..=9_007_199_254_740_991).contains(expected_minimum_count) => Ok(()),
            Self::WindowedMissingRecords { .. } => {
                Err("expected minimum count is outside the bounded policy")
            }
            Self::WindowedStatusDistribution {
                status_column,
                categories,
            } => {
                validate_monitor_identifier(status_column, "status column")?;
                if categories.is_empty() || categories.len() > 16 {
                    return Err("status categories are outside the bounded policy");
                }
                let mut ids = std::collections::HashSet::new();
                let mut values = std::collections::HashSet::new();
                for category in categories {
                    validate_monitor_identifier(&category.id, "status category id")?;
                    validate_status_literal(&category.value)?;
                    if category.id == "other"
                        || !ids.insert(category.id.as_str())
                        || !values.insert(category.value.as_str())
                    {
                        return Err("status categories must be unique and reserve other");
                    }
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CustomMonitorRunKind {
    ManualTest,
    Scheduled,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CountComparison {
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    Equal,
    NotEqual,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CountThreshold {
    pub comparison: CountComparison,
    pub value: u64,
}

impl CountThreshold {
    #[must_use]
    pub fn is_breached(&self, observed: u64) -> bool {
        match self.comparison {
            CountComparison::LessThan => observed < self.value,
            CountComparison::LessThanOrEqual => observed <= self.value,
            CountComparison::GreaterThan => observed > self.value,
            CountComparison::GreaterThanOrEqual => observed >= self.value,
            CountComparison::Equal => observed == self.value,
            CountComparison::NotEqual => observed != self.value,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SumThreshold {
    pub target: SumThresholdTarget,
    pub comparison: CountComparison,
    /// Canonical base-10 signed integer. String transport preserves exactness
    /// across JSON and JavaScript clients.
    pub value: String,
    pub unit: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SumThresholdTarget {
    Sum,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LatestRecordAgeThresholdTarget {
    AgeSeconds,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LatestRecordAgeThreshold {
    pub target: LatestRecordAgeThresholdTarget,
    pub comparison: CountComparison,
    pub value_seconds: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingRecordsThresholdTarget {
    MissingCount,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MissingRecordsThreshold {
    pub target: MissingRecordsThresholdTarget,
    pub comparison: CountComparison,
    pub value: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusCountThresholdTarget {
    StatusCount,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatusCountThreshold {
    pub target: StatusCountThresholdTarget,
    pub comparison: CountComparison,
    pub bucket_id: String,
    pub value: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub enum CustomMonitorThreshold {
    Count(CountThreshold),
    Sum(SumThreshold),
    LatestRecordAge(LatestRecordAgeThreshold),
    MissingRecords(MissingRecordsThreshold),
    StatusCount(StatusCountThreshold),
}

impl CustomMonitorThreshold {
    #[must_use]
    pub fn matches_definition(&self, definition: &CustomMonitorDefinition) -> bool {
        match (self, definition) {
            (Self::Count(_), CustomMonitorDefinition::WindowedCount) => true,
            (
                Self::Sum(SumThreshold { unit, .. }),
                CustomMonitorDefinition::WindowedSum {
                    unit: definition_unit,
                    ..
                },
            ) => unit == definition_unit,
            (Self::LatestRecordAge(_), CustomMonitorDefinition::LatestRecordAge) => true,
            (Self::MissingRecords(_), CustomMonitorDefinition::WindowedMissingRecords { .. }) => {
                true
            }
            (
                Self::StatusCount(threshold),
                CustomMonitorDefinition::WindowedStatusDistribution { categories, .. },
            ) => {
                threshold.bucket_id == "other"
                    || categories
                        .iter()
                        .any(|category| category.id == threshold.bucket_id)
            }
            _ => false,
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        match self {
            Self::Count(threshold) if threshold.value <= 9_007_199_254_740_991 => Ok(()),
            Self::Count(_) => Err("count threshold exceeds the JSON-safe bound"),
            Self::Sum(threshold) => {
                validate_monitor_unit(&threshold.unit)?;
                let parsed = threshold
                    .value
                    .parse::<i64>()
                    .map_err(|_| "sum threshold is not a bounded signed integer")?;
                if parsed.to_string() != threshold.value {
                    return Err("sum threshold is not canonical base-10");
                }
                Ok(())
            }
            Self::LatestRecordAge(threshold)
                if threshold.value_seconds <= 9_007_199_254_740_991 =>
            {
                Ok(())
            }
            Self::LatestRecordAge(_) => Err("age threshold exceeds the JSON-safe bound"),
            Self::MissingRecords(threshold) if threshold.value <= 9_007_199_254_740_991 => Ok(()),
            Self::MissingRecords(_) => Err("missing threshold exceeds the JSON-safe bound"),
            Self::StatusCount(threshold) => {
                validate_monitor_identifier(&threshold.bucket_id, "status threshold bucket")?;
                if threshold.value > 9_007_199_254_740_991 {
                    return Err("status threshold exceeds the JSON-safe bound");
                }
                Ok(())
            }
        }
    }
}

fn validate_monitor_identifier(value: &str, _label: &'static str) -> Result<(), &'static str> {
    if value.trim() != value
        || value.is_empty()
        || value.len() > 63
        || value
            .chars()
            .any(|character| character == '\0' || character.is_control())
    {
        Err("custom monitor identifier is outside the bounded policy")
    } else {
        Ok(())
    }
}

fn validate_status_literal(value: &str) -> Result<(), &'static str> {
    if value.trim() != value
        || value.is_empty()
        || value.len() > 63
        || value.chars().any(|character| character == '\0')
    {
        Err("status literal is outside the bounded policy")
    } else {
        Ok(())
    }
}

fn validate_monitor_unit(unit: &str) -> Result<(), &'static str> {
    if unit.trim() != unit
        || unit.is_empty()
        || unit.len() > 32
        || unit.chars().any(char::is_control)
    {
        Err("sum unit is outside the bounded policy")
    } else {
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CustomMonitorMeasurement {
    WindowedCount {
        count: u64,
    },
    WindowedSum {
        /// `None` is an exact empty population, not numeric zero.
        sum: Option<String>,
        population_count: u64,
        unit: String,
    },
    LatestRecordAge {
        latest_record_at: Option<DateTime<Utc>>,
        age_seconds_at_source: Option<u64>,
    },
    WindowedMissingRecords {
        observed_count: u64,
        expected_minimum_count: u64,
        missing_count: u64,
    },
    WindowedStatusDistribution {
        total_count: u64,
        buckets: Vec<StatusBucketMeasurement>,
        other_count: u64,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StatusBucketMeasurement {
    pub id: String,
    pub count: u64,
}

impl CustomMonitorMeasurement {
    #[must_use]
    pub fn template(&self) -> CustomMonitorTemplate {
        match self {
            Self::WindowedCount { .. } => CustomMonitorTemplate::WindowedCount,
            Self::WindowedSum { .. } => CustomMonitorTemplate::WindowedSum,
            Self::LatestRecordAge { .. } => CustomMonitorTemplate::LatestRecordAge,
            Self::WindowedMissingRecords { .. } => CustomMonitorTemplate::WindowedMissingRecords,
            Self::WindowedStatusDistribution { .. } => {
                CustomMonitorTemplate::WindowedStatusDistribution
            }
        }
    }

    #[must_use]
    pub fn matches_definition(&self, definition: &CustomMonitorDefinition) -> bool {
        match (self, definition) {
            (Self::WindowedCount { .. }, CustomMonitorDefinition::WindowedCount) => true,
            (
                Self::WindowedSum { unit, .. },
                CustomMonitorDefinition::WindowedSum {
                    unit: definition_unit,
                    ..
                },
            ) => unit == definition_unit,
            (Self::LatestRecordAge { .. }, CustomMonitorDefinition::LatestRecordAge) => true,
            (
                Self::WindowedMissingRecords {
                    expected_minimum_count,
                    ..
                },
                CustomMonitorDefinition::WindowedMissingRecords {
                    expected_minimum_count: configured,
                },
            ) => expected_minimum_count == configured,
            (
                Self::WindowedStatusDistribution { buckets, .. },
                CustomMonitorDefinition::WindowedStatusDistribution { categories, .. },
            ) => {
                buckets.len() == categories.len()
                    && buckets
                        .iter()
                        .zip(categories)
                        .all(|(bucket, category)| bucket.id == category.id)
            }
            _ => false,
        }
    }

    fn validate(&self) -> Result<(), &'static str> {
        match self {
            Self::WindowedCount { count } if *count <= 9_007_199_254_740_991 => Ok(()),
            Self::WindowedCount { .. } => Err("count exceeds the JSON-safe evidence bound"),
            Self::WindowedSum {
                sum,
                population_count,
                unit,
            } => {
                if *population_count > 9_007_199_254_740_991 {
                    return Err("sum population exceeds the JSON-safe evidence bound");
                }
                validate_monitor_unit(unit)?;
                if (*population_count == 0) != sum.is_none() {
                    return Err("sum value must be absent exactly for an empty population");
                }
                if let Some(sum) = sum {
                    let parsed = sum
                        .parse::<i64>()
                        .map_err(|_| "sum is not a bounded signed integer")?;
                    if parsed.to_string() != *sum {
                        return Err("sum is not canonical base-10 evidence");
                    }
                }
                Ok(())
            }
            Self::LatestRecordAge {
                latest_record_at,
                age_seconds_at_source,
            } => {
                if latest_record_at.is_some() != age_seconds_at_source.is_some() {
                    return Err("latest record timestamp and age must be present together");
                }
                if age_seconds_at_source.is_some_and(|age| age > 9_007_199_254_740_991) {
                    return Err("latest record age exceeds the JSON-safe bound");
                }
                Ok(())
            }
            Self::WindowedMissingRecords {
                observed_count,
                expected_minimum_count,
                missing_count,
            } => {
                if *observed_count > 9_007_199_254_740_991
                    || !(1..=9_007_199_254_740_991).contains(expected_minimum_count)
                    || *missing_count != expected_minimum_count.saturating_sub(*observed_count)
                {
                    return Err("missing-record measurement is invalid");
                }
                Ok(())
            }
            Self::WindowedStatusDistribution {
                total_count,
                buckets,
                other_count,
            } => {
                if buckets.is_empty()
                    || buckets.len() > 16
                    || *total_count > 9_007_199_254_740_991
                    || *other_count > 9_007_199_254_740_991
                {
                    return Err("status distribution is outside the bounded policy");
                }
                let mut ids = std::collections::HashSet::new();
                let mut accounted = *other_count;
                for bucket in buckets {
                    validate_monitor_identifier(&bucket.id, "status bucket")?;
                    if bucket.id == "other"
                        || bucket.count > 9_007_199_254_740_991
                        || !ids.insert(bucket.id.as_str())
                    {
                        return Err("status distribution bucket is invalid");
                    }
                    accounted = accounted
                        .checked_add(bucket.count)
                        .ok_or("status distribution count overflow")?;
                }
                if accounted != *total_count {
                    return Err("status distribution total does not match its buckets");
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThresholdState {
    Breached,
    WithinConfiguredThreshold,
    Unknown,
    NotConfigured,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CustomMonitorRun {
    pub schema_version: u16,
    pub run_id: String,
    pub run_kind: CustomMonitorRunKind,
    pub monitor_id: String,
    pub config_revision: u64,
    pub schedule_generation: u64,
    pub interval_seconds: u64,
    pub scheduled_at: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub completed_at: DateTime<Utc>,
    pub source_as_of: Option<DateTime<Utc>>,
    pub fresh_until: Option<DateTime<Utc>>,
    pub window_start: Option<DateTime<Utc>>,
    pub window_end: Option<DateTime<Utc>>,
    pub scope: DatabaseScope,
    pub template: CustomMonitorTemplate,
    /// Legacy M2.1 payload field. Schema v2 writes `measurement`; v1 count
    /// payloads remain readable during replay and history migration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measurement: Option<CustomMonitorMeasurement>,
    pub availability: EvidenceAvailability,
    pub coverage: EvidenceCoverage,
    pub reason_code: Option<String>,
    pub threshold_state: ThresholdState,
    pub database_operation_duration_ms: Option<u64>,
    pub encoded_batch_bytes: Option<usize>,
    pub missed_intervals: u32,
    pub source_epoch: Option<String>,
    pub cancellation_state: CancellationState,
}

impl CustomMonitorRun {
    /// Numeric evidence exists only with complete source geometry. A legacy v1
    /// count and a tagged v2/v3 measurement are mutually exclusive.
    pub fn validate(&self) -> Result<(), &'static str> {
        if !(300..=86_400).contains(&self.interval_seconds) {
            return Err("custom monitor interval is outside the bounded policy");
        }
        if self.scheduled_at > self.started_at || self.started_at > self.completed_at {
            return Err("custom monitor run timestamps must be ordered");
        }
        let complete_value = self.availability == EvidenceAvailability::Available
            && self.coverage == EvidenceCoverage::Complete;
        let measurement = match self.schema_version {
            1 if self.template == CustomMonitorTemplate::WindowedCount
                && self.measurement.is_none() =>
            {
                self.count
                    .map(|count| CustomMonitorMeasurement::WindowedCount { count })
            }
            2 if self.count.is_none()
                && matches!(
                    self.template,
                    CustomMonitorTemplate::WindowedCount | CustomMonitorTemplate::WindowedSum
                ) =>
            {
                self.measurement.clone()
            }
            3 if self.count.is_none()
                && matches!(
                    self.template,
                    CustomMonitorTemplate::LatestRecordAge
                        | CustomMonitorTemplate::WindowedMissingRecords
                        | CustomMonitorTemplate::WindowedStatusDistribution
                ) =>
            {
                self.measurement.clone()
            }
            1..=3 => return Err("custom monitor payload schema and measurement disagree"),
            _ => return Err("custom monitor payload schema version is unsupported"),
        };
        if measurement
            .as_ref()
            .is_some_and(|value| value.template() != self.template || value.validate().is_err())
        {
            return Err("custom monitor measurement is invalid for its template");
        }
        let has_complete_value = match self.template {
            CustomMonitorTemplate::LatestRecordAge => {
                measurement.is_some()
                    && self.source_as_of.is_some()
                    && self.fresh_until.is_some()
                    && self.window_start.is_none()
                    && self.window_end.is_none()
            }
            _ => {
                measurement.is_some()
                    && self.source_as_of.is_some()
                    && self.fresh_until.is_some()
                    && self.window_start.is_some()
                    && self.window_end.is_some()
            }
        };
        let has_any_value = measurement.is_some()
            || self.source_as_of.is_some()
            || self.fresh_until.is_some()
            || self.window_start.is_some()
            || self.window_end.is_some();
        if (complete_value && !has_complete_value) || (!complete_value && has_any_value) {
            return Err("measurement and exact window must match available complete evidence");
        }
        if matches!(
            (self.window_start, self.window_end),
            (Some(start), Some(end)) if start >= end
                || (end - start).num_seconds() != self.interval_seconds as i64
                || start.timestamp().rem_euclid(self.interval_seconds as i64) != 0
                || end.timestamp().rem_euclid(self.interval_seconds as i64) != 0
        ) {
            return Err("custom monitor window must be aligned to its exact interval");
        }
        if complete_value {
            if self.reason_code.is_some()
                || self.source_epoch.is_none()
                || self.database_operation_duration_ms.is_none()
            {
                return Err("available custom monitor evidence has invalid provenance");
            }
            let expected_fresh_until = match self.template {
                CustomMonitorTemplate::LatestRecordAge => self.source_as_of.and_then(|as_of| {
                    as_of
                        .checked_add_signed(chrono::Duration::seconds(self.interval_seconds as i64))
                }),
                _ => self.window_end.and_then(|end| {
                    end.checked_add_signed(chrono::Duration::seconds(self.interval_seconds as i64))
                }),
            };
            if self.window_end > self.source_as_of
                || self.fresh_until != expected_fresh_until
                || matches!(
                    &measurement,
                    Some(CustomMonitorMeasurement::LatestRecordAge {
                        latest_record_at: Some(latest),
                        ..
                    }) if Some(*latest) > self.source_as_of
                )
            {
                return Err("available custom monitor evidence has invalid freshness");
            }
            let latest_age_mismatch = match (&measurement, self.source_as_of) {
                (
                    Some(CustomMonitorMeasurement::LatestRecordAge {
                        latest_record_at: Some(latest),
                        age_seconds_at_source: Some(age),
                    }),
                    Some(source_as_of),
                ) => u64::try_from((source_as_of - *latest).num_seconds()).ok() != Some(*age),
                _ => false,
            };
            if latest_age_mismatch {
                return Err("latest record age does not match its source timestamp");
            }
        } else if self.reason_code.is_none() {
            return Err("unavailable custom monitor evidence requires a reason");
        }
        if !complete_value && self.threshold_state != ThresholdState::Unknown {
            return Err("incomplete custom monitor evidence must have unknown threshold state");
        }
        if matches!(
            &measurement,
            Some(CustomMonitorMeasurement::WindowedSum { sum: None, .. })
                | Some(CustomMonitorMeasurement::LatestRecordAge {
                    latest_record_at: None,
                    age_seconds_at_source: None,
                })
        ) && !matches!(
            self.threshold_state,
            ThresholdState::Unknown | ThresholdState::NotConfigured
        ) {
            return Err("empty sum evidence cannot claim a numeric threshold state");
        }
        Ok(())
    }

    #[must_use]
    pub fn threshold_state_at(
        &self,
        now: DateTime<Utc>,
        threshold: Option<&CustomMonitorThreshold>,
    ) -> ThresholdState {
        if self.validate().is_err()
            || self
                .fresh_until
                .is_none_or(|fresh_until| now >= fresh_until)
        {
            return ThresholdState::Unknown;
        }
        let Some(threshold) = threshold else {
            return ThresholdState::NotConfigured;
        };
        let breached = match (threshold, &self.count, &self.measurement) {
            (CustomMonitorThreshold::Count(threshold), Some(count), None) => {
                Some(threshold.is_breached(*count))
            }
            (
                CustomMonitorThreshold::Count(threshold),
                None,
                Some(CustomMonitorMeasurement::WindowedCount { count }),
            ) => Some(threshold.is_breached(*count)),
            (
                CustomMonitorThreshold::Sum(threshold),
                None,
                Some(CustomMonitorMeasurement::WindowedSum {
                    sum: Some(sum),
                    unit,
                    ..
                }),
            ) => {
                if unit != &threshold.unit {
                    return ThresholdState::Unknown;
                }
                let observed = sum.parse::<i64>().ok();
                let configured = threshold.value.parse::<i64>().ok();
                observed.zip(configured).map(|(observed, configured)| {
                    compare_signed(threshold.comparison, observed, configured)
                })
            }
            (
                CustomMonitorThreshold::LatestRecordAge(threshold),
                None,
                Some(CustomMonitorMeasurement::LatestRecordAge {
                    latest_record_at: Some(latest_record_at),
                    ..
                }),
            ) => u64::try_from((now - *latest_record_at).num_seconds())
                .ok()
                .map(|age| {
                    CountThreshold {
                        comparison: threshold.comparison,
                        value: threshold.value_seconds,
                    }
                    .is_breached(age)
                }),
            (
                CustomMonitorThreshold::MissingRecords(threshold),
                None,
                Some(CustomMonitorMeasurement::WindowedMissingRecords { missing_count, .. }),
            ) => Some(
                CountThreshold {
                    comparison: threshold.comparison,
                    value: threshold.value,
                }
                .is_breached(*missing_count),
            ),
            (
                CustomMonitorThreshold::StatusCount(threshold),
                None,
                Some(CustomMonitorMeasurement::WindowedStatusDistribution {
                    buckets,
                    other_count,
                    ..
                }),
            ) => {
                let observed = if threshold.bucket_id == "other" {
                    Some(*other_count)
                } else {
                    buckets
                        .iter()
                        .find(|bucket| bucket.id == threshold.bucket_id)
                        .map(|bucket| bucket.count)
                };
                observed.map(|observed| {
                    CountThreshold {
                        comparison: threshold.comparison,
                        value: threshold.value,
                    }
                    .is_breached(observed)
                })
            }
            _ => None,
        };
        match breached {
            Some(true) => ThresholdState::Breached,
            Some(false) => ThresholdState::WithinConfiguredThreshold,
            None => ThresholdState::Unknown,
        }
    }
}

fn compare_signed(comparison: CountComparison, observed: i64, configured: i64) -> bool {
    match comparison {
        CountComparison::LessThan => observed < configured,
        CountComparison::LessThanOrEqual => observed <= configured,
        CountComparison::GreaterThan => observed > configured,
        CountComparison::GreaterThanOrEqual => observed >= configured,
        CountComparison::Equal => observed == configured,
        CountComparison::NotEqual => observed != configured,
    }
}

impl QueryObservation {
    #[must_use]
    pub fn mean_duration_ms(&self) -> Option<f64> {
        if self.calls == 0 {
            None
        } else {
            Some(self.total_duration_ms / self.calls as f64)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_calls_has_unavailable_mean_duration() {
        let observation = QueryObservation {
            observation_id: "test".into(),
            collection_id: None,
            observed_at: Utc::now(),
            window_start: None,
            scope: DatabaseScope {
                project_id: "test-project".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "local".into(),
                database_name: "postgres".into(),
            },
            series: QuerySeriesIdentity {
                source: "fixture".into(),
                native_query_id: "test".into(),
                native_statement_id: None,
                native_user_id: None,
                native_database_id: None,
            },
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            fingerprint: "fingerprint".into(),
            normalized_sql: "select ?".into(),
            calls: 0,
            total_duration_ms: 10.0,
            rows: 0,
        };

        assert_eq!(observation.mean_duration_ms(), None);
    }

    fn count_run(count: Option<u64>) -> CustomMonitorRun {
        let completed_at =
            DateTime::from_timestamp(1_800_000_000, 0).expect("fixture timestamp should be valid");
        let complete = count.is_some();
        CustomMonitorRun {
            schema_version: 1,
            run_id: "run-1".into(),
            run_kind: CustomMonitorRunKind::ManualTest,
            monitor_id: "monitor-1".into(),
            config_revision: 1,
            schedule_generation: 1,
            interval_seconds: 300,
            scheduled_at: completed_at,
            started_at: completed_at,
            completed_at,
            source_as_of: complete.then_some(completed_at),
            fresh_until: complete.then_some(completed_at + chrono::Duration::minutes(5)),
            window_start: complete.then_some(completed_at - chrono::Duration::minutes(5)),
            window_end: complete.then_some(completed_at),
            scope: DatabaseScope {
                project_id: "test-project".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "connection-1".into(),
                database_name: "postgres".into(),
            },
            template: CustomMonitorTemplate::WindowedCount,
            count,
            measurement: None,
            availability: if complete {
                EvidenceAvailability::Available
            } else {
                EvidenceAvailability::Unavailable
            },
            coverage: if complete {
                EvidenceCoverage::Complete
            } else {
                EvidenceCoverage::Skipped
            },
            reason_code: (!complete).then(|| "test_unavailable".into()),
            threshold_state: ThresholdState::Unknown,
            database_operation_duration_ms: complete.then_some(10),
            encoded_batch_bytes: None,
            missed_intervals: 0,
            source_epoch: complete.then(|| "1:1:1184".into()),
            cancellation_state: CancellationState::NotRequired,
        }
    }

    #[test]
    fn available_count_zero_is_valid_evidence() {
        let run = count_run(Some(0));
        assert_eq!(run.validate(), Ok(()));
        assert_eq!(
            run.threshold_state_at(
                run.completed_at,
                Some(&CustomMonitorThreshold::Count(CountThreshold {
                    comparison: CountComparison::LessThan,
                    value: 1,
                }))
            ),
            ThresholdState::Breached
        );
    }

    #[test]
    fn unavailable_count_cannot_be_coerced_to_zero_or_within_threshold() {
        let mut run = count_run(None);
        assert_eq!(run.validate(), Ok(()));
        assert_eq!(
            run.threshold_state_at(
                run.completed_at,
                Some(&CustomMonitorThreshold::Count(CountThreshold {
                    comparison: CountComparison::LessThan,
                    value: 1,
                }))
            ),
            ThresholdState::Unknown
        );
        run.count = Some(0);
        assert!(run.validate().is_err());
    }

    #[test]
    fn signed_sum_is_exact_and_empty_population_is_unknown() {
        let mut run = count_run(Some(1));
        run.schema_version = 2;
        run.template = CustomMonitorTemplate::WindowedSum;
        run.count = None;
        run.measurement = Some(CustomMonitorMeasurement::WindowedSum {
            sum: Some("-25".into()),
            population_count: 2,
            unit: "cents".into(),
        });
        let threshold = CustomMonitorThreshold::Sum(SumThreshold {
            target: SumThresholdTarget::Sum,
            comparison: CountComparison::LessThan,
            value: "0".into(),
            unit: "cents".into(),
        });
        assert_eq!(run.validate(), Ok(()));
        assert_eq!(
            run.threshold_state_at(run.completed_at, Some(&threshold)),
            ThresholdState::Breached
        );

        run.measurement = Some(CustomMonitorMeasurement::WindowedSum {
            sum: None,
            population_count: 0,
            unit: "cents".into(),
        });
        assert_eq!(run.validate(), Ok(()));
        assert_eq!(
            run.threshold_state_at(run.completed_at, Some(&threshold)),
            ThresholdState::Unknown
        );
        run.threshold_state = ThresholdState::WithinConfiguredThreshold;
        assert!(run.validate().is_err());
        run.threshold_state = ThresholdState::Unknown;
        run.measurement = Some(CustomMonitorMeasurement::WindowedSum {
            sum: Some("-25".into()),
            population_count: 2,
            unit: "cents".into(),
        });
        let mut wrong_unit = threshold.clone();
        if let CustomMonitorThreshold::Sum(threshold) = &mut wrong_unit {
            threshold.unit = "dollars".into();
        }
        assert_eq!(
            run.threshold_state_at(run.completed_at, Some(&wrong_unit)),
            ThresholdState::Unknown
        );
    }

    #[test]
    fn sum_payload_rejects_noncanonical_or_template_mismatched_values() {
        let mut run = count_run(Some(1));
        run.schema_version = 2;
        run.template = CustomMonitorTemplate::WindowedSum;
        run.count = None;
        run.measurement = Some(CustomMonitorMeasurement::WindowedSum {
            sum: Some("01".into()),
            population_count: 1,
            unit: "items".into(),
        });
        assert!(run.validate().is_err());
        run.measurement = Some(CustomMonitorMeasurement::WindowedCount { count: 1 });
        assert!(run.validate().is_err());
    }

    #[test]
    fn schema_v3_point_age_preserves_empty_future_and_stale_semantics() {
        let mut run = count_run(Some(1));
        run.schema_version = 3;
        run.template = CustomMonitorTemplate::LatestRecordAge;
        run.count = None;
        run.window_start = None;
        run.window_end = None;
        run.measurement = Some(CustomMonitorMeasurement::LatestRecordAge {
            latest_record_at: Some(run.completed_at - chrono::Duration::seconds(45)),
            age_seconds_at_source: Some(45),
        });
        let threshold = CustomMonitorThreshold::LatestRecordAge(LatestRecordAgeThreshold {
            target: LatestRecordAgeThresholdTarget::AgeSeconds,
            comparison: CountComparison::GreaterThan,
            value_seconds: 30,
        });
        assert_eq!(run.validate(), Ok(()));
        assert_eq!(
            run.threshold_state_at(run.completed_at, Some(&threshold)),
            ThresholdState::Breached
        );
        assert_eq!(
            run.threshold_state_at(run.fresh_until.expect("freshness exists"), Some(&threshold)),
            ThresholdState::Unknown
        );
        run.measurement = Some(CustomMonitorMeasurement::LatestRecordAge {
            latest_record_at: Some(run.completed_at - chrono::Duration::seconds(45)),
            age_seconds_at_source: Some(44),
        });
        assert!(run.validate().is_err());
        run.measurement = Some(CustomMonitorMeasurement::LatestRecordAge {
            latest_record_at: None,
            age_seconds_at_source: None,
        });
        assert_eq!(run.validate(), Ok(()));
        assert_eq!(
            run.threshold_state_at(run.completed_at, Some(&threshold)),
            ThresholdState::Unknown
        );
        run.measurement = Some(CustomMonitorMeasurement::LatestRecordAge {
            latest_record_at: Some(run.completed_at + chrono::Duration::microseconds(1)),
            age_seconds_at_source: Some(0),
        });
        assert!(run.validate().is_err());
    }

    #[test]
    fn schema_v3_shortfall_and_fixed_status_buckets_have_exact_zeroes() {
        let mut missing = count_run(Some(1));
        missing.schema_version = 3;
        missing.template = CustomMonitorTemplate::WindowedMissingRecords;
        missing.count = None;
        missing.measurement = Some(CustomMonitorMeasurement::WindowedMissingRecords {
            observed_count: 5,
            expected_minimum_count: 3,
            missing_count: 0,
        });
        let missing_threshold = CustomMonitorThreshold::MissingRecords(MissingRecordsThreshold {
            target: MissingRecordsThresholdTarget::MissingCount,
            comparison: CountComparison::GreaterThan,
            value: 0,
        });
        assert_eq!(missing.validate(), Ok(()));
        assert!(
            !missing
                .measurement
                .as_ref()
                .expect("measurement exists")
                .matches_definition(&CustomMonitorDefinition::WindowedMissingRecords {
                    expected_minimum_count: 4,
                })
        );
        assert_eq!(
            missing.threshold_state_at(missing.completed_at, Some(&missing_threshold)),
            ThresholdState::WithinConfiguredThreshold
        );

        let mut distribution = missing.clone();
        distribution.template = CustomMonitorTemplate::WindowedStatusDistribution;
        distribution.measurement = Some(CustomMonitorMeasurement::WindowedStatusDistribution {
            total_count: 4,
            buckets: vec![
                StatusBucketMeasurement {
                    id: "paid".into(),
                    count: 2,
                },
                StatusBucketMeasurement {
                    id: "failed".into(),
                    count: 1,
                },
            ],
            other_count: 1,
        });
        let status_threshold = CustomMonitorThreshold::StatusCount(StatusCountThreshold {
            target: StatusCountThresholdTarget::StatusCount,
            comparison: CountComparison::GreaterThan,
            bucket_id: "other".into(),
            value: 0,
        });
        assert_eq!(distribution.validate(), Ok(()));
        assert!(
            !distribution
                .measurement
                .as_ref()
                .expect("measurement exists")
                .matches_definition(&CustomMonitorDefinition::WindowedStatusDistribution {
                    status_column: "status".into(),
                    categories: vec![
                        StatusCategoryDefinition {
                            id: "failed".into(),
                            value: "failed".into(),
                        },
                        StatusCategoryDefinition {
                            id: "paid".into(),
                            value: "paid".into(),
                        },
                    ],
                })
        );
        assert_eq!(
            distribution.threshold_state_at(distribution.completed_at, Some(&status_threshold)),
            ThresholdState::Breached
        );
        if let Some(CustomMonitorMeasurement::WindowedStatusDistribution { other_count, .. }) =
            &mut distribution.measurement
        {
            *other_count = 2;
        }
        assert!(distribution.validate().is_err());
    }

    #[test]
    fn targeted_thresholds_do_not_deserialize_as_legacy_count_thresholds() {
        let threshold: CustomMonitorThreshold = serde_json::from_str(
            r#"{"target":"missing_count","comparison":"greater_than","value":2}"#,
        )
        .expect("targeted threshold should decode");
        assert!(matches!(
            threshold,
            CustomMonitorThreshold::MissingRecords(MissingRecordsThreshold { value: 2, .. })
        ));
    }

    #[test]
    fn count_evidence_rejects_invalid_time_and_provenance() {
        let mut run = count_run(Some(2));
        run.started_at = run.completed_at + chrono::Duration::seconds(1);
        assert!(run.validate().is_err());

        let mut run = count_run(Some(2));
        run.reason_code = Some("unexpected".into());
        assert!(run.validate().is_err());

        let mut run = count_run(None);
        run.reason_code = None;
        assert!(run.validate().is_err());

        let mut run = count_run(Some(2));
        run.window_start = run
            .window_start
            .map(|start| start + chrono::Duration::seconds(1));
        assert!(run.validate().is_err());

        let mut run = count_run(Some(2));
        run.fresh_until = run
            .fresh_until
            .map(|fresh| fresh + chrono::Duration::seconds(1));
        assert!(run.validate().is_err());

        let mut run = count_run(None);
        run.schema_version = 999;
        assert!(run.validate().is_err());

        let mut run = count_run(None);
        run.template = CustomMonitorTemplate::WindowedSum;
        assert!(run.validate().is_err());
    }

    #[test]
    fn freshness_boundary_is_stale_and_unknown() {
        let run = count_run(Some(2));
        let fresh_until = run.fresh_until.expect("fixture is fresh");
        assert_eq!(
            run.threshold_state_at(
                fresh_until,
                Some(&CustomMonitorThreshold::Count(CountThreshold {
                    comparison: CountComparison::LessThan,
                    value: 1,
                }))
            ),
            ThresholdState::Unknown
        );
    }
}
