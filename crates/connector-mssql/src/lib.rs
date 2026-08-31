//! SQL Server owns its discovery and query-pack rules. Shared collector code only sees the
//! normalized connector contract; it never assumes SQL Server versions behave like PostgreSQL.

mod table_monitor;

pub use table_monitor::{
    MSSQL_CUSTOM_MONITOR_DATABASE_DEADLINE, MssqlCustomMonitorError,
    MssqlLatestRecordAgeDefinition, MssqlLatestRecordAgeExecution, MssqlQualifiedMonitorBinding,
    MssqlStatusBucketCount, MssqlStatusCategory, MssqlWindowedCountDefinition,
    MssqlWindowedCountExecution, MssqlWindowedMissingRecordsDefinition,
    MssqlWindowedMissingRecordsExecution, MssqlWindowedStatusDistributionDefinition,
    MssqlWindowedStatusDistributionExecution, MssqlWindowedSumDefinition,
    MssqlWindowedSumExecution,
};

use async_trait::async_trait;
use blackbear_connector_sdk::{
    CapabilityId, CapabilityState, CapabilityStatus, CollectionBatch, CollectionRequest, Connector,
    ConnectorError, DISCOVERY_SCHEMA_VERSION, DiscoveryReport, EngineIdentity, EngineVersion,
    SupportState,
};
use blackbear_core_domain::{
    DatabaseEngine, DatabaseScope, MetricTemporality, QuerySeriesIdentity,
};
use chrono::{DateTime, Utc};
use std::{net::IpAddr, sync::Arc, time::Duration};
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Query, Row};
use tokio::{net::TcpStream, sync::Mutex};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

/// Read-only identity query for the future transport adapter. It deliberately uses
/// `SERVERPROPERTY` and catalog views and never changes server/database configuration.
pub const IDENTITY_QUERY: &str = r#"
SELECT
    CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion')) AS product_version,
    CONVERT(nvarchar(128), SERVERPROPERTY('ProductLevel')) AS product_level,
    CONVERT(nvarchar(128), SERVERPROPERTY('Edition')) AS edition,
    CONVERT(int, SERVERPROPERTY('EngineEdition')) AS engine_edition,
    COALESCE(CONVERT(nvarchar(128), SERVERPROPERTY('Platform')), N'unknown') AS platform,
    CONVERT(nvarchar(128), DB_NAME()) AS database_name,
    CONVERT(int, DB_ID()) AS database_id,
    CONVERT(int, compatibility_level) AS compatibility_level,
    CONVERT(bit, COALESCE(HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'VIEW DATABASE STATE'), 0))
        AS can_view_database_state,
    CONVERT(bit, COALESCE(HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'VIEW DATABASE PERFORMANCE STATE'), 0))
        AS can_view_database_performance_state,
    CONVERT(bit, COALESCE(HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE'), 0))
        AS can_view_server_state,
    CONVERT(bit, COALESCE(HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER PERFORMANCE STATE'), 0))
        AS can_view_server_performance_state
FROM sys.databases
WHERE database_id = DB_ID()
"#;

/// Query Store state is evidence. The connector must never enable, resize, clear, or repair it.
pub const QUERY_STORE_STATE_QUERY: &str = "SELECT CONVERT(nvarchar(60), actual_state_desc) AS actual_state_desc, CONVERT(bigint, readonly_reason) AS readonly_reason FROM sys.database_query_store_options";

macro_rules! query_store_aggregate {
    () => {
        r#"
WITH recent_intervals AS (
    SELECT TOP (2) runtime_stats_interval_id
    FROM sys.query_store_runtime_stats_interval
    WHERE end_time <= SYSUTCDATETIME()
    ORDER BY end_time DESC, runtime_stats_interval_id DESC
), aggregated AS (
    SELECT
        CONVERT(bigint, rs.runtime_stats_interval_id) AS runtime_stats_interval_id,
        CONVERT(datetimeoffset, rsi.start_time) AS interval_start,
        CONVERT(datetimeoffset, rsi.end_time) AS interval_end,
        CONVERT(int, DB_ID()) AS database_id,
        CONVERT(bigint, q.query_id) AS query_id,
        CONVERT(bigint, q.query_text_id) AS query_text_id,
        CONVERT(varbinary(8), q.query_hash) AS query_hash,
        CONVERT(bigint, p.plan_id) AS plan_id,
        CONVERT(int, rs.execution_type) AS execution_type,
        CONVERT(bigint, SUM(CONVERT(bigint, rs.count_executions))) AS count_executions,
        CONVERT(float, SUM(CONVERT(float, rs.avg_duration) * CONVERT(float, rs.count_executions)))
            AS total_duration_microseconds,
        CONVERT(float, SUM(CONVERT(float, rs.avg_rowcount) * CONVERT(float, rs.count_executions)))
            AS total_rows
    FROM sys.query_store_runtime_stats AS rs
    INNER JOIN recent_intervals AS ri
        ON ri.runtime_stats_interval_id = rs.runtime_stats_interval_id
    INNER JOIN sys.query_store_runtime_stats_interval AS rsi
        ON rsi.runtime_stats_interval_id = rs.runtime_stats_interval_id
    INNER JOIN sys.query_store_plan AS p ON p.plan_id = rs.plan_id
    INNER JOIN sys.query_store_query AS q ON q.query_id = p.query_id
    WHERE rs.execution_type = 0
    GROUP BY rs.runtime_stats_interval_id, rsi.start_time, rsi.end_time,
             q.query_id, q.query_text_id, q.query_hash, p.plan_id, rs.execution_type
)
"#
    };
}

const QUERY_STORE_ROWS_WITHOUT_TEXT: &str = concat!(
    query_store_aggregate!(),
    r#"
SELECT TOP (@P1) aggregated.*, CONVERT(nvarchar(1), NULL) AS query_text
FROM aggregated
ORDER BY interval_end DESC, total_duration_microseconds DESC,
         query_id, plan_id, execution_type
OPTION (MAXDOP 1)
"#
);

const QUERY_STORE_ROWS_WITH_TEXT: &str = concat!(
    query_store_aggregate!(),
    r#"
SELECT TOP (@P1) aggregated.*,
       CONVERT(nvarchar(max), CASE
           WHEN qt.is_part_of_encrypted_module = 0 AND qt.has_restricted_text = 0
           THEN LEFT(qt.query_sql_text, @P2)
           ELSE NULL
       END) AS query_text
FROM aggregated
LEFT JOIN sys.query_store_query_text AS qt
    ON qt.query_text_id = aggregated.query_text_id
ORDER BY interval_end DESC, total_duration_microseconds DESC,
         aggregated.query_id, aggregated.plan_id, aggregated.execution_type
OPTION (MAXDOP 1)
"#
);

type TdsClient = Client<Compat<TcpStream>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MssqlTlsMode {
    VerifyFull,
    /// Intended only for loopback development and container tests.
    TrustServerCertificate,
}

impl MssqlTlsMode {
    pub fn parse(value: &str) -> Result<Self, ConnectorError> {
        match value {
            "verify-full" => Ok(Self::VerifyFull),
            "trust-server-certificate" => Ok(Self::TrustServerCertificate),
            _ => Err(ConnectorError::Connection(
                "unsupported SQL Server TLS mode; use verify-full or trust-server-certificate for loopback development"
                    .into(),
            )),
        }
    }
}

pub struct MssqlConnectionConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    pub tls_mode: MssqlTlsMode,
    pub connect_timeout: Duration,
}

pub struct TdsMssqlProbe {
    client: Arc<Mutex<Option<TdsClient>>>,
    operation_timeout: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryStoreState {
    ReadWrite,
    ReadOnly { readonly_reason: i64 },
    ReadCaptureSecondary,
    Off,
    Error,
    Restricted,
    Unknown(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MssqlDiscoverySnapshot {
    pub product_version: String,
    pub product_level: String,
    pub edition: String,
    pub engine_edition: i32,
    pub platform: String,
    pub database_name: String,
    pub database_id: i32,
    pub compatibility_level: u16,
    pub query_store: QueryStoreState,
    pub can_view_database_performance: bool,
    pub can_view_query_text: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryStoreRuntimeRow {
    pub runtime_stats_interval_id: i64,
    pub interval_start: DateTime<Utc>,
    pub interval_end: DateTime<Utc>,
    pub interval_closed: bool,
    pub database_id: i32,
    pub query_id: i64,
    pub query_hash: String,
    pub plan_id: i64,
    pub execution_type: i32,
    pub count_executions: u64,
    pub total_duration_microseconds: f64,
    pub total_rows: f64,
    pub query_text: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MssqlNativeBatch {
    pub rows: Vec<QueryStoreRuntimeRow>,
    pub query_text_restricted: bool,
}

/// Maps only closed Query Store intervals. The active interval is mutable and must not be added
/// on every poll; a future versioned projector may support provisional replacement explicitly.
pub fn map_closed_query_store_interval(
    scope: &DatabaseScope,
    row: QueryStoreRuntimeRow,
) -> Result<Option<blackbear_connector_sdk::RawQueryObservation>, ConnectorError> {
    if !row.interval_closed {
        return Ok(None);
    }
    if row.interval_end <= row.interval_start
        || !row.total_duration_microseconds.is_finite()
        || row.total_duration_microseconds < 0.0
        || !row.total_rows.is_finite()
        || row.total_rows < 0.0
    {
        return Err(ConnectorError::Collection(
            "SQL Server Query Store returned invalid interval statistics".into(),
        ));
    }
    let total_duration_ms = row.total_duration_microseconds / 1_000.0;
    let total_rows = row.total_rows.round();
    if total_rows > u64::MAX as f64 {
        return Err(ConnectorError::Collection(
            "SQL Server Query Store row counter exceeded the supported range".into(),
        ));
    }
    Ok(Some(blackbear_connector_sdk::RawQueryObservation {
        observation_id: format!(
            "mssql:query_store:{}:{}:{}:{}:{}:{}:{}:{}",
            row.database_id,
            row.interval_start.timestamp_micros(),
            row.interval_end.timestamp_micros(),
            row.runtime_stats_interval_id,
            row.query_id,
            row.query_hash,
            row.plan_id,
            row.execution_type
        ),
        observed_at: row.interval_end,
        window_start: Some(row.interval_start),
        scope: scope.clone(),
        series: QuerySeriesIdentity {
            source: "mssql.query_store_runtime_stats".into(),
            native_query_id: format!("{}:{}", row.query_id, row.query_hash),
            native_statement_id: Some(format!("{}:{}", row.plan_id, row.execution_type)),
            native_user_id: None,
            native_database_id: Some(row.database_id.to_string()),
        },
        sql: row.query_text.unwrap_or_default(),
        calls: row.count_executions,
        total_duration_ms,
        rows: total_rows as u64,
    }))
}

#[async_trait]
pub trait MssqlProbe: Send + Sync {
    async fn discover(&self) -> Result<MssqlDiscoverySnapshot, ConnectorError>;

    /// Makes the current session unusable after an outer deadline. The real probe drops the
    /// transport so a timed-out server request cannot continue outside Blackbear's budget.
    async fn invalidate(&self) {}

    /// Returns already-aggregated, closed Query Store intervals. Implementations must exclude the
    /// mutable active interval before applying the row limit.
    async fn collect_query_store(
        &self,
        request: &CollectionRequest,
    ) -> Result<MssqlNativeBatch, ConnectorError>;
}

impl TdsMssqlProbe {
    async fn connect(
        config: MssqlConnectionConfig,
        application_name: &str,
    ) -> Result<Self, ConnectorError> {
        if config.host.trim().is_empty()
            || config.database.trim().is_empty()
            || config.username.trim().is_empty()
            || config.password.is_empty()
        {
            return Err(ConnectorError::Connection(
                "SQL Server connection fields must not be empty".into(),
            ));
        }
        if config.password.len() > 16 * 1024 {
            return Err(ConnectorError::Connection(
                "SQL Server credential exceeds the supported size".into(),
            ));
        }
        if config.tls_mode == MssqlTlsMode::TrustServerCertificate
            && !is_loopback_host(&config.host)
        {
            return Err(ConnectorError::Connection(
                "trust-server-certificate is allowed only for loopback development targets".into(),
            ));
        }

        let mut tds = Config::new();
        tds.host(&config.host);
        tds.port(config.port);
        tds.database(&config.database);
        tds.application_name(application_name);
        tds.authentication(AuthMethod::sql_server(config.username, config.password));
        tds.encryption(EncryptionLevel::Required);
        tds.readonly(true);
        match config.tls_mode {
            MssqlTlsMode::VerifyFull => {}
            MssqlTlsMode::TrustServerCertificate => tds.trust_cert(),
        }

        let timeout = config.connect_timeout.max(Duration::from_millis(1));
        let started = tokio::time::Instant::now();
        let address = tds.get_addr();
        let tcp = tokio::time::timeout(timeout, TcpStream::connect(address))
            .await
            .map_err(|_| ConnectorError::Timeout)?
            .map_err(|_| {
                ConnectorError::Connection("could not open the SQL Server TCP connection".into())
            })?;
        tcp.set_nodelay(true).map_err(|_| {
            ConnectorError::Connection("could not configure the SQL Server TCP connection".into())
        })?;
        let remaining = timeout
            .checked_sub(started.elapsed())
            .ok_or(ConnectorError::Timeout)?;
        let client = tokio::time::timeout(remaining, Client::connect(tds, tcp.compat_write()))
            .await
            .map_err(|_| ConnectorError::Timeout)?
            .map_err(safe_tds_connection_error)?;
        Ok(Self {
            client: Arc::new(Mutex::new(Some(client))),
            operation_timeout: timeout,
        })
    }
}

#[async_trait]
impl MssqlProbe for TdsMssqlProbe {
    async fn invalidate(&self) {
        self.client.lock().await.take();
    }

    async fn discover(&self) -> Result<MssqlDiscoverySnapshot, ConnectorError> {
        let started = tokio::time::Instant::now();
        let mut client_guard = self.client.lock().await;
        let identity_result = {
            let client = client_guard.as_mut().ok_or_else(|| {
                ConnectorError::Connection("SQL Server connection is no longer usable".into())
            })?;
            tokio::time::timeout(
                self.operation_timeout,
                fetch_discovery_row(client, IDENTITY_QUERY),
            )
            .await
        };
        let identity = match identity_result {
            Ok(Ok(Some(row))) => row,
            Ok(Ok(None)) => {
                return Err(ConnectorError::Discovery(
                    "SQL Server identity query returned no row".into(),
                ));
            }
            Ok(Err(error)) => {
                client_guard.take();
                return Err(safe_tds_discovery_error(error));
            }
            Err(_) => {
                client_guard.take();
                return Err(ConnectorError::Timeout);
            }
        };

        let product_version = required_string(&identity, "product_version")?;
        let major = product_version
            .split('.')
            .next()
            .and_then(|part| part.parse::<u16>().ok())
            .ok_or_else(|| {
                ConnectorError::Discovery("SQL Server ProductVersion is invalid".into())
            })?;
        let can_view_database_state = required_bool(&identity, "can_view_database_state")?;
        let can_view_database_performance_state =
            required_bool(&identity, "can_view_database_performance_state")?;
        let can_view_server_state = required_bool(&identity, "can_view_server_state")?;
        let can_view_server_performance_state =
            required_bool(&identity, "can_view_server_performance_state")?;
        let can_view_database_performance = if major >= 16 {
            can_view_database_performance_state
        } else {
            can_view_database_state
        };

        let query_store = if can_view_database_performance {
            let remaining = self
                .operation_timeout
                .checked_sub(started.elapsed())
                .ok_or_else(|| {
                    client_guard.take();
                    ConnectorError::Timeout
                })?;
            let row_result = {
                let client = client_guard.as_mut().ok_or_else(|| {
                    ConnectorError::Connection("SQL Server connection is no longer usable".into())
                })?;
                tokio::time::timeout(
                    remaining,
                    fetch_discovery_row(client, QUERY_STORE_STATE_QUERY),
                )
                .await
            };
            let row = match row_result {
                Ok(Ok(Some(row))) => row,
                Ok(Ok(None)) => {
                    return Err(ConnectorError::Discovery(
                        "SQL Server Query Store state query returned no row".into(),
                    ));
                }
                Ok(Err(error)) => {
                    client_guard.take();
                    return Err(safe_tds_discovery_error(error));
                }
                Err(_) => {
                    client_guard.take();
                    return Err(ConnectorError::Timeout);
                }
            };
            parse_query_store_state(
                &required_string(&row, "actual_state_desc")?,
                required_i64(&row, "readonly_reason")?,
            )
        } else {
            QueryStoreState::Restricted
        };

        Ok(MssqlDiscoverySnapshot {
            product_version,
            product_level: required_string(&identity, "product_level")?,
            edition: required_string(&identity, "edition")?,
            engine_edition: required_i32(&identity, "engine_edition")?,
            platform: required_string(&identity, "platform")?,
            database_name: required_string(&identity, "database_name")?,
            database_id: required_i32(&identity, "database_id")?,
            compatibility_level: u16::try_from(required_i32(&identity, "compatibility_level")?)
                .map_err(|_| {
                    ConnectorError::Discovery(
                        "SQL Server compatibility level is outside the supported range".into(),
                    )
                })?,
            query_store,
            can_view_database_performance,
            can_view_query_text: if major >= 16 {
                can_view_server_performance_state
            } else {
                can_view_server_state
            },
        })
    }

    async fn collect_query_store(
        &self,
        request: &CollectionRequest,
    ) -> Result<MssqlNativeBatch, ConnectorError> {
        let limit = i32::try_from(request.max_observations.min(10_001)).map_err(|_| {
            ConnectorError::Collection(
                "SQL Server row budget is outside the supported range".into(),
            )
        })?;
        if limit <= 0 {
            return Ok(MssqlNativeBatch {
                rows: Vec::new(),
                query_text_restricted: false,
            });
        }
        let collect_text = matches!(
            request.query_text_policy,
            blackbear_connector_sdk::QueryTextPolicy::Collect
        );
        let max_chars = if collect_text {
            // UTF-8 can require four bytes per character. This bound also shares the batch byte
            // budget evenly across the admitted rows before data is materialized by the driver.
            let per_row_bytes = request
                .max_query_bytes
                .min(request.max_batch_bytes / request.max_observations.max(1));
            Some(
                i32::try_from((per_row_bytes / 4).max(1).min(i32::MAX as usize)).map_err(|_| {
                    ConnectorError::Collection(
                        "SQL Server query text budget is outside the supported range".into(),
                    )
                })?,
            )
        } else {
            None
        };

        let started = tokio::time::Instant::now();
        let deadline = request.deadline.max(Duration::from_millis(1));
        let mut client_guard = self.client.lock().await;
        let client = client_guard.as_mut().ok_or_else(|| {
            ConnectorError::Connection("SQL Server connection is no longer usable".into())
        })?;
        let first =
            tokio::time::timeout(deadline, fetch_query_store_rows(client, limit, max_chars)).await;
        let (rows, query_text_restricted) = match first {
            Err(_) => {
                client_guard.take();
                return Err(ConnectorError::Timeout);
            }
            Ok(Ok(rows)) => (rows, false),
            Ok(Err(error)) if collect_text && is_permission_error(&error) => {
                let remaining = deadline
                    .checked_sub(started.elapsed())
                    .ok_or(ConnectorError::Timeout)?;
                let client = client_guard.as_mut().ok_or_else(|| {
                    ConnectorError::Connection("SQL Server connection is no longer usable".into())
                })?;
                match tokio::time::timeout(remaining, fetch_query_store_rows(client, limit, None))
                    .await
                {
                    Ok(Ok(rows)) => (rows, true),
                    Ok(Err(error)) => {
                        client_guard.take();
                        return Err(safe_tds_collection_error(error));
                    }
                    Err(_) => {
                        client_guard.take();
                        return Err(ConnectorError::Timeout);
                    }
                }
            }
            Ok(Err(error)) => {
                client_guard.take();
                return Err(safe_tds_collection_error(error));
            }
        };
        let rows = rows
            .into_iter()
            .map(map_query_store_row)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(MssqlNativeBatch {
            rows,
            query_text_restricted,
        })
    }
}

async fn fetch_discovery_row(
    client: &mut TdsClient,
    sql: &str,
) -> Result<Option<Row>, tiberius::error::Error> {
    client.simple_query(sql).await?.into_row().await
}

async fn fetch_query_store_rows(
    client: &mut TdsClient,
    limit: i32,
    max_chars: Option<i32>,
) -> Result<Vec<Row>, tiberius::error::Error> {
    let mut query = Query::new(if max_chars.is_some() {
        QUERY_STORE_ROWS_WITH_TEXT
    } else {
        QUERY_STORE_ROWS_WITHOUT_TEXT
    });
    query.bind(limit);
    if let Some(max_chars) = max_chars {
        query.bind(max_chars);
    }
    query.query(client).await?.into_first_result().await
}

fn is_permission_error(error: &tiberius::error::Error) -> bool {
    matches!(error.code(), Some(229 | 297 | 300))
}

impl MssqlConnector<TdsMssqlProbe> {
    pub async fn connect(
        scope: DatabaseScope,
        config: MssqlConnectionConfig,
    ) -> Result<Self, ConnectorError> {
        let discovery_timeout = config
            .connect_timeout
            .max(Duration::from_millis(1))
            .saturating_add(Duration::from_millis(100));
        let application_name = mssql_application_name(&scope.instance_id);
        Ok(Self::new(
            scope,
            TdsMssqlProbe::connect(config, &application_name).await?,
        )?
        .with_discovery_timeout(discovery_timeout))
    }
}

fn mssql_application_name(instance_id: &str) -> String {
    let suffix: String = instance_id
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
        .take(40)
        .collect();
    if suffix.is_empty() {
        "blackbear-connector-mssql".into()
    } else {
        format!("blackbear-mssql/{suffix}")
    }
}

fn is_loopback_host(host: &str) -> bool {
    matches!(host.trim_end_matches('.'), "localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn parse_query_store_state(value: &str, readonly_reason: i64) -> QueryStoreState {
    match value.to_ascii_uppercase().as_str() {
        "READ_WRITE" => QueryStoreState::ReadWrite,
        "READ_ONLY" => QueryStoreState::ReadOnly { readonly_reason },
        "READ_CAPTURE_SECONDARY" => QueryStoreState::ReadCaptureSecondary,
        "OFF" => QueryStoreState::Off,
        "ERROR" => QueryStoreState::Error,
        _ => QueryStoreState::Unknown(value.into()),
    }
}

fn map_query_store_row(row: Row) -> Result<QueryStoreRuntimeRow, ConnectorError> {
    let count_executions = required_i64_collection(&row, "count_executions")?;
    Ok(QueryStoreRuntimeRow {
        runtime_stats_interval_id: required_i64_collection(&row, "runtime_stats_interval_id")?,
        interval_start: required_datetime(&row, "interval_start")?,
        interval_end: required_datetime(&row, "interval_end")?,
        interval_closed: true,
        database_id: required_i32_collection(&row, "database_id")?,
        query_id: required_i64_collection(&row, "query_id")?,
        query_hash: row
            .try_get::<&[u8], _>("query_hash")
            .map_err(|_| invalid_collection_row("query_hash"))?
            .map(hex_bytes)
            .ok_or_else(|| invalid_collection_row("query_hash"))?,
        plan_id: required_i64_collection(&row, "plan_id")?,
        execution_type: required_i32_collection(&row, "execution_type")?,
        count_executions: u64::try_from(count_executions).map_err(|_| {
            ConnectorError::Collection(
                "SQL Server Query Store returned a negative execution count".into(),
            )
        })?,
        total_duration_microseconds: required_f64(&row, "total_duration_microseconds")?,
        total_rows: required_f64(&row, "total_rows")?,
        query_text: row
            .try_get::<&str, _>("query_text")
            .map_err(|_| invalid_collection_row("query_text"))?
            .map(str::to_owned),
    })
}

fn hex_bytes(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
    }
    encoded
}

fn required_string(row: &Row, field: &str) -> Result<String, ConnectorError> {
    row.try_get::<&str, _>(field)
        .map_err(|_| invalid_discovery_row(field))?
        .map(str::to_owned)
        .ok_or_else(|| invalid_discovery_row(field))
}

fn required_bool(row: &Row, field: &str) -> Result<bool, ConnectorError> {
    row.try_get::<bool, _>(field)
        .map_err(|_| invalid_discovery_row(field))?
        .ok_or_else(|| invalid_discovery_row(field))
}

fn required_i32(row: &Row, field: &str) -> Result<i32, ConnectorError> {
    row.try_get::<i32, _>(field)
        .map_err(|_| invalid_discovery_row(field))?
        .ok_or_else(|| invalid_discovery_row(field))
}

fn required_i64(row: &Row, field: &str) -> Result<i64, ConnectorError> {
    row.try_get::<i64, _>(field)
        .map_err(|_| invalid_discovery_row(field))?
        .ok_or_else(|| invalid_discovery_row(field))
}

fn required_i32_collection(row: &Row, field: &str) -> Result<i32, ConnectorError> {
    row.try_get::<i32, _>(field)
        .map_err(|_| invalid_collection_row(field))?
        .ok_or_else(|| invalid_collection_row(field))
}

fn required_i64_collection(row: &Row, field: &str) -> Result<i64, ConnectorError> {
    row.try_get::<i64, _>(field)
        .map_err(|_| invalid_collection_row(field))?
        .ok_or_else(|| invalid_collection_row(field))
}

fn required_f64(row: &Row, field: &str) -> Result<f64, ConnectorError> {
    row.try_get::<f64, _>(field)
        .map_err(|_| invalid_collection_row(field))?
        .ok_or_else(|| invalid_collection_row(field))
}

fn required_datetime(row: &Row, field: &str) -> Result<DateTime<Utc>, ConnectorError> {
    row.try_get::<DateTime<Utc>, _>(field)
        .map_err(|_| invalid_collection_row(field))?
        .ok_or_else(|| invalid_collection_row(field))
}

fn invalid_discovery_row(field: &str) -> ConnectorError {
    ConnectorError::Discovery(format!(
        "SQL Server discovery returned an invalid {field} field"
    ))
}

fn invalid_collection_row(field: &str) -> ConnectorError {
    ConnectorError::Collection(format!(
        "SQL Server Query Store returned an invalid {field} field"
    ))
}

fn safe_tds_connection_error(error: tiberius::error::Error) -> ConnectorError {
    match error.code() {
        Some(18456) => ConnectorError::Connection("SQL Server authentication failed".into()),
        Some(4060) => ConnectorError::Connection("SQL Server database is unavailable".into()),
        _ => ConnectorError::Connection(
            "SQL Server TLS negotiation or login failed; verify the endpoint, certificate, and credentials"
                .into(),
        ),
    }
}

fn safe_tds_discovery_error(error: tiberius::error::Error) -> ConnectorError {
    if matches!(error.code(), Some(229 | 297 | 300)) {
        ConnectorError::Discovery("SQL Server discovery permission is restricted".into())
    } else {
        ConnectorError::Discovery("SQL Server discovery query failed".into())
    }
}

fn safe_tds_collection_error(error: tiberius::error::Error) -> ConnectorError {
    if matches!(error.code(), Some(229 | 297 | 300)) {
        ConnectorError::Collection("SQL Server Query Store permission is restricted".into())
    } else {
        ConnectorError::Collection("SQL Server Query Store query failed".into())
    }
}

pub struct MssqlConnector<P> {
    scope: DatabaseScope,
    probe: P,
    discovery_timeout: std::time::Duration,
}

impl<P> MssqlConnector<P> {
    pub fn new(scope: DatabaseScope, probe: P) -> Result<Self, ConnectorError> {
        if scope.engine != DatabaseEngine::MicrosoftSqlServer {
            return Err(ConnectorError::Discovery(
                "MssqlConnector requires a Microsoft SQL Server database scope".into(),
            ));
        }
        Ok(Self {
            scope,
            probe,
            discovery_timeout: std::time::Duration::from_secs(10),
        })
    }

    #[must_use]
    pub fn with_discovery_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.discovery_timeout = timeout.max(std::time::Duration::from_millis(1));
        self
    }
}

#[async_trait]
impl<P: MssqlProbe> Connector for MssqlConnector<P> {
    fn name(&self) -> &'static str {
        "mssql"
    }

    async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
        let snapshot =
            match tokio::time::timeout(self.discovery_timeout, self.probe.discover()).await {
                Ok(result) => result?,
                Err(_) => {
                    self.probe.invalidate().await;
                    return Err(ConnectorError::Timeout);
                }
            };
        evaluate_discovery(&self.scope, &snapshot)
    }

    async fn collect_queries(
        &self,
        request: CollectionRequest,
    ) -> Result<CollectionBatch, ConnectorError> {
        let whole_deadline = request.deadline.max(std::time::Duration::from_millis(1));
        let started_at = tokio::time::Instant::now();
        let mut discovery = match tokio::time::timeout(whole_deadline, self.discover()).await {
            Ok(result) => result?,
            Err(_) => {
                self.probe.invalidate().await;
                return Err(ConnectorError::Timeout);
            }
        };
        if let Some(query_text) = discovery
            .capabilities
            .iter_mut()
            .find(|status| status.capability == CapabilityId::query_text())
        {
            match &request.query_text_policy {
                blackbear_connector_sdk::QueryTextPolicy::Omit => {
                    query_text.state = CapabilityState::Restricted;
                    query_text.reason_code = Some("query_text_disabled_by_policy".into());
                }
                blackbear_connector_sdk::QueryTextPolicy::Collect => {}
            }
        }
        let available = discovery
            .capability(&CapabilityId::query_analytics())
            .is_some_and(|status| {
                matches!(
                    status.state,
                    CapabilityState::Available | CapabilityState::Stale
                )
            });
        if !available {
            return Ok(CollectionBatch {
                observations: Vec::new(),
                discovery,
                collected_at: Utc::now(),
                source_epoch: None,
                temporality: MetricTemporality::Delta,
                complete: false,
            });
        }
        let requested_limit = request.max_observations.min(10_000);
        let projected_text_bytes = if matches!(
            request.query_text_policy,
            blackbear_connector_sdk::QueryTextPolicy::Collect
        ) {
            request
                .max_query_bytes
                .min(request.max_batch_bytes / requested_limit.max(1))
        } else {
            0
        };
        // This conservative allowance covers the native row, normalized identity, scope, and
        // durable envelope overhead. Query text is accounted separately before materialization.
        let estimated_row_bytes = 1_024_usize.saturating_add(projected_text_bytes);
        let hard_limit = requested_limit.min(request.max_batch_bytes / estimated_row_bytes);
        if hard_limit == 0 {
            if let Some(query_analytics) = discovery
                .capabilities
                .iter_mut()
                .find(|status| status.capability == CapabilityId::query_analytics())
            {
                query_analytics.state = CapabilityState::Unknown;
                query_analytics.reason_code = Some("collection_batch_budget_too_small".into());
            }
            return Ok(CollectionBatch {
                observations: Vec::new(),
                discovery,
                collected_at: Utc::now(),
                source_epoch: None,
                temporality: MetricTemporality::Delta,
                complete: false,
            });
        }
        let mut probe_request = request.clone();
        probe_request.max_observations = hard_limit.saturating_add(1);
        if !discovery
            .capability(&CapabilityId::query_text())
            .is_some_and(|status| status.state == CapabilityState::Available)
        {
            probe_request.query_text_policy = blackbear_connector_sdk::QueryTextPolicy::Omit;
        }
        let Some(remaining) = whole_deadline.checked_sub(started_at.elapsed()) else {
            self.probe.invalidate().await;
            return Err(ConnectorError::Timeout);
        };
        if remaining <= Duration::from_millis(50) {
            self.probe.invalidate().await;
            return Err(ConnectorError::Timeout);
        }
        probe_request.deadline = remaining.saturating_sub(Duration::from_millis(25));
        let native_batch =
            match tokio::time::timeout(remaining, self.probe.collect_query_store(&probe_request))
                .await
            {
                Ok(result) => result?,
                Err(_) => {
                    self.probe.invalidate().await;
                    return Err(ConnectorError::Timeout);
                }
            };
        if native_batch.query_text_restricted {
            if let Some(query_text) = discovery
                .capabilities
                .iter_mut()
                .find(|status| status.capability == CapabilityId::query_text())
            {
                query_text.state = CapabilityState::Restricted;
                query_text.reason_code = Some("query_text_permission_revoked".into());
            }
        }
        if native_batch.rows.len() > probe_request.max_observations {
            return Err(ConnectorError::Collection(
                "SQL Server probe exceeded its row budget".into(),
            ));
        }
        let fetched = native_batch.rows.len();
        let mut observations = Vec::with_capacity(fetched.min(hard_limit));
        for mut row in native_batch.rows {
            if matches!(
                request.query_text_policy,
                blackbear_connector_sdk::QueryTextPolicy::Omit
            ) {
                row.query_text = None;
            }
            if let Some(observation) = map_closed_query_store_interval(&self.scope, row)? {
                observations.push(observation);
            }
        }
        if fetched == 0 {
            if let Some(query_analytics) = discovery
                .capabilities
                .iter_mut()
                .find(|status| status.capability == CapabilityId::query_analytics())
            {
                query_analytics.state = CapabilityState::Unknown;
                query_analytics.reason_code = Some("query_store_no_closed_intervals".into());
            }
        }
        let mut query_bytes = 0_usize;
        for observation in &observations {
            if observation.sql.len() > request.max_query_bytes {
                return Err(ConnectorError::Collection(
                    "SQL Server probe exceeded its per-query byte budget".into(),
                ));
            }
            query_bytes = query_bytes.saturating_add(observation.sql.len());
        }
        if query_bytes > request.max_batch_bytes {
            return Err(ConnectorError::Collection(
                "SQL Server probe exceeded its batch byte budget".into(),
            ));
        }
        if fetched > 0 {
            if let Some(query_analytics) = discovery
                .capabilities
                .iter_mut()
                .find(|status| status.capability == CapabilityId::query_analytics())
            {
                query_analytics.reason_code = Some(
                    if fetched > hard_limit {
                        "query_store_row_or_batch_limit"
                    } else {
                        "query_store_recent_window_bounded"
                    }
                    .into(),
                );
            }
        }
        observations.truncate(hard_limit);
        Ok(CollectionBatch {
            observations,
            discovery,
            collected_at: Utc::now(),
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            // Until a durable per-resource source watermark exists, the two-interval overlap is
            // intentionally Partial: it is idempotent but cannot prove catch-up after an outage.
            complete: false,
        })
    }
}

pub fn evaluate_discovery(
    scope: &DatabaseScope,
    snapshot: &MssqlDiscoverySnapshot,
) -> Result<DiscoveryReport, ConnectorError> {
    if !snapshot
        .database_name
        .eq_ignore_ascii_case(&scope.database_name)
    {
        return Err(ConnectorError::Discovery(
            "connected database does not match the configured database scope".into(),
        ));
    }
    let version = parse_version(&snapshot.product_version)?;
    let support = match version.major {
        15..=17 => SupportState::Preview,
        14 | 18.. => SupportState::Untested,
        _ => SupportState::Unsupported,
    };
    let query_analytics = query_store_capability(snapshot, &support, version.major);
    let waits = if version.major >= 14 && query_analytics.state == CapabilityState::Available {
        status(
            CapabilityId::waits(),
            CapabilityState::Unavailable,
            Some("query_store_waits_collector_not_implemented"),
            "mssql.query_store_wait_stats",
        )
    } else if version.major < 14 {
        status(
            CapabilityId::waits(),
            CapabilityState::Unsupported,
            Some("query_store_waits_require_sql_server_2017"),
            "mssql.query_store_wait_stats",
        )
    } else {
        status(
            CapabilityId::waits(),
            query_analytics.state.clone(),
            query_analytics.reason_code.as_deref(),
            "mssql.query_store_wait_stats",
        )
    };

    Ok(DiscoveryReport {
        schema_version: DISCOVERY_SCHEMA_VERSION,
        discovered_at: Utc::now(),
        scope: scope.clone(),
        identity: EngineIdentity {
            engine: DatabaseEngine::MicrosoftSqlServer,
            version: version.clone(),
            variant: Some(engine_variant(snapshot.engine_edition).into()),
            edition: Some(snapshot.edition.clone()),
        },
        support,
        capabilities: vec![
            status(
                CapabilityId::inventory(),
                CapabilityState::Available,
                None,
                "mssql.serverproperty",
            ),
            query_analytics,
            waits,
            if snapshot.can_view_query_text {
                status(
                    CapabilityId::query_text(),
                    CapabilityState::Available,
                    None,
                    "mssql.query_store_query_text",
                )
            } else {
                status(
                    CapabilityId::query_text(),
                    CapabilityState::Restricted,
                    Some(if version.major >= 16 {
                        "view_server_performance_state_required"
                    } else {
                        "view_server_state_required"
                    }),
                    "mssql.query_store_query_text",
                )
            },
            status(
                CapabilityId::current_activity(),
                CapabilityState::Unavailable,
                Some("live_dmv_adapter_not_implemented"),
                "mssql.dm_exec_requests",
            ),
            status(
                CapabilityId::blocking(),
                CapabilityState::Unavailable,
                Some("live_dmv_adapter_not_implemented"),
                "mssql.dm_exec_requests",
            ),
            status(
                CapabilityId::io_statistics(),
                CapabilityState::Unavailable,
                Some("io_adapter_not_implemented"),
                "mssql.dm_io_virtual_file_stats",
            ),
        ],
    })
}

fn query_store_capability(
    snapshot: &MssqlDiscoverySnapshot,
    support: &SupportState,
    major_version: u32,
) -> CapabilityStatus {
    if *support == SupportState::Unsupported {
        return status(
            CapabilityId::query_analytics(),
            CapabilityState::Unsupported,
            Some("unsupported_version"),
            "mssql.query_store_runtime_stats",
        );
    }
    if *support == SupportState::Untested {
        return status(
            CapabilityId::query_analytics(),
            CapabilityState::Unknown,
            Some("untested_version"),
            "mssql.query_store_runtime_stats",
        );
    }
    if !snapshot.can_view_database_performance
        || snapshot.query_store == QueryStoreState::Restricted
    {
        return status(
            CapabilityId::query_analytics(),
            CapabilityState::Restricted,
            Some(if major_version >= 16 {
                "view_database_performance_state_required"
            } else {
                "view_database_state_required"
            }),
            "mssql.query_store_runtime_stats",
        );
    }
    match &snapshot.query_store {
        QueryStoreState::ReadWrite => status(
            CapabilityId::query_analytics(),
            CapabilityState::Available,
            None,
            "mssql.query_store_runtime_stats",
        ),
        QueryStoreState::ReadCaptureSecondary => status(
            CapabilityId::query_analytics(),
            CapabilityState::Unknown,
            Some("readable_secondary_profile_untested"),
            "mssql.query_store_runtime_stats",
        ),
        QueryStoreState::ReadOnly { readonly_reason } => CapabilityStatus {
            capability: CapabilityId::query_analytics(),
            state: CapabilityState::Stale,
            reason_code: Some(format!("query_store_read_only_reason_{readonly_reason}")),
            evidence_source: Some("mssql.query_store_runtime_stats".into()),
        },
        QueryStoreState::Off => status(
            CapabilityId::query_analytics(),
            CapabilityState::Unavailable,
            Some("query_store_off"),
            "mssql.query_store_runtime_stats",
        ),
        QueryStoreState::Error => status(
            CapabilityId::query_analytics(),
            CapabilityState::Unavailable,
            Some("query_store_error"),
            "mssql.query_store_runtime_stats",
        ),
        QueryStoreState::Unknown(_) => status(
            CapabilityId::query_analytics(),
            CapabilityState::Unknown,
            Some("unknown_query_store_state"),
            "mssql.query_store_runtime_stats",
        ),
        QueryStoreState::Restricted => unreachable!("restricted state handled above"),
    }
}

fn parse_version(display: &str) -> Result<EngineVersion, ConnectorError> {
    let mut components = display.split('.');
    let major = components
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| ConnectorError::Discovery("SQL Server ProductVersion is invalid".into()))?;
    let minor = components
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| ConnectorError::Discovery("SQL Server ProductVersion is invalid".into()))?;
    let patch = components.next().and_then(|value| value.parse().ok());
    Ok(EngineVersion {
        display: display.into(),
        major,
        minor,
        patch,
    })
}

fn engine_variant(engine_edition: i32) -> &'static str {
    match engine_edition {
        5 => "azure_sql_database",
        8 => "azure_sql_managed_instance",
        _ => "boxed_sql_server",
    }
}

fn status(
    capability: CapabilityId,
    state: CapabilityState,
    reason_code: Option<&str>,
    source: &str,
) -> CapabilityStatus {
    CapabilityStatus {
        capability,
        state,
        reason_code: reason_code.map(str::to_owned),
        evidence_source: Some(source.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use blackbear_connector_sdk::QueryTextPolicy;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    fn scope() -> DatabaseScope {
        DatabaseScope {
            project_id: "test-project".into(),
            environment: "test".into(),
            engine: DatabaseEngine::MicrosoftSqlServer,
            instance_id: "sql-test".into(),
            database_name: "app".into(),
        }
    }

    fn snapshot(version: &str, query_store: QueryStoreState) -> MssqlDiscoverySnapshot {
        MssqlDiscoverySnapshot {
            product_version: version.into(),
            product_level: "RTM".into(),
            edition: "Developer Edition".into(),
            engine_edition: 3,
            platform: "Linux".into(),
            database_name: "app".into(),
            database_id: 5,
            compatibility_level: 150,
            query_store,
            can_view_database_performance: true,
            can_view_query_text: true,
        }
    }

    struct FixtureProbe {
        rows: usize,
        query_store: QueryStoreState,
    }

    struct RevokedTextProbe;

    struct SlowProbe {
        invalidated: Arc<AtomicBool>,
    }

    #[async_trait]
    impl MssqlProbe for SlowProbe {
        async fn discover(&self) -> Result<MssqlDiscoverySnapshot, ConnectorError> {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(snapshot("16.0.4175.1", QueryStoreState::ReadWrite))
        }

        async fn invalidate(&self) {
            self.invalidated.store(true, Ordering::SeqCst);
        }

        async fn collect_query_store(
            &self,
            _request: &CollectionRequest,
        ) -> Result<MssqlNativeBatch, ConnectorError> {
            unreachable!("discovery timeout stops before collection")
        }
    }

    #[async_trait]
    impl MssqlProbe for RevokedTextProbe {
        async fn discover(&self) -> Result<MssqlDiscoverySnapshot, ConnectorError> {
            Ok(snapshot("16.0.4175.1", QueryStoreState::ReadWrite))
        }

        async fn collect_query_store(
            &self,
            _request: &CollectionRequest,
        ) -> Result<MssqlNativeBatch, ConnectorError> {
            let interval_end = Utc::now();
            Ok(MssqlNativeBatch {
                rows: vec![QueryStoreRuntimeRow {
                    runtime_stats_interval_id: 1,
                    interval_start: interval_end - chrono::Duration::minutes(15),
                    interval_end,
                    interval_closed: true,
                    database_id: 5,
                    query_id: 1,
                    query_hash: "0102030405060708".into(),
                    plan_id: 1,
                    execution_type: 0,
                    count_executions: 2,
                    total_duration_microseconds: 2_000.0,
                    total_rows: 2.0,
                    query_text: None,
                }],
                query_text_restricted: true,
            })
        }
    }

    #[async_trait]
    impl MssqlProbe for FixtureProbe {
        async fn discover(&self) -> Result<MssqlDiscoverySnapshot, ConnectorError> {
            Ok(snapshot("16.0.4175.1", self.query_store.clone()))
        }

        async fn collect_query_store(
            &self,
            _request: &CollectionRequest,
        ) -> Result<MssqlNativeBatch, ConnectorError> {
            let interval_end = Utc::now();
            Ok(MssqlNativeBatch {
                rows: (0..self.rows)
                    .map(|index| QueryStoreRuntimeRow {
                        runtime_stats_interval_id: index as i64,
                        interval_start: interval_end - chrono::Duration::minutes(15),
                        interval_end,
                        interval_closed: true,
                        database_id: 5,
                        query_id: index as i64,
                        query_hash: format!("hash-{index}"),
                        plan_id: 1,
                        execution_type: 0,
                        count_executions: 1,
                        total_duration_microseconds: 1_000.0,
                        total_rows: 1.0,
                        query_text: Some("sensitive fixture text".into()),
                    })
                    .collect(),
                query_text_restricted: false,
            })
        }
    }

    fn request(max_observations: usize) -> CollectionRequest {
        CollectionRequest {
            max_observations,
            max_query_bytes: 1_024,
            max_batch_bytes: 1024 * 1024,
            deadline: Duration::from_secs(1),
            query_text_policy: QueryTextPolicy::Omit,
        }
    }

    #[test]
    fn popular_supported_major_versions_are_evaluated_independently() {
        for version in ["15.0.4455.2", "16.0.4175.1", "17.0.1000.7"] {
            let report =
                evaluate_discovery(&scope(), &snapshot(version, QueryStoreState::ReadWrite))
                    .expect("valid discovery");
            assert_eq!(report.support, SupportState::Preview);
            assert_eq!(
                report
                    .capability(&CapabilityId::query_analytics())
                    .expect("capability")
                    .state,
                CapabilityState::Available
            );
        }
        for version in ["14.0.1.0", "18.0.1.0"] {
            let report =
                evaluate_discovery(&scope(), &snapshot(version, QueryStoreState::ReadWrite))
                    .expect("valid discovery");
            assert_eq!(report.support, SupportState::Untested);
            let capability = report
                .capability(&CapabilityId::query_analytics())
                .expect("capability");
            assert_eq!(capability.state, CapabilityState::Unknown);
            assert_eq!(capability.reason_code.as_deref(), Some("untested_version"));
        }
    }

    #[test]
    fn database_compatibility_level_does_not_rewrite_engine_version() {
        let mut value = snapshot("16.0.4175.1", QueryStoreState::ReadWrite);
        value.compatibility_level = 120;
        let report = evaluate_discovery(&scope(), &value).expect("valid discovery");
        assert_eq!(report.identity.version.major, 16);
        assert_eq!(report.support, SupportState::Preview);
    }

    #[test]
    fn configured_database_casing_can_follow_a_case_insensitive_server() {
        let mut configured_scope = scope();
        configured_scope.database_name = "APP".into();
        let report = evaluate_discovery(
            &configured_scope,
            &snapshot("16.0.4175.1", QueryStoreState::ReadWrite),
        )
        .expect("the server already resolved the configured database name");
        assert_eq!(report.scope.database_name, "APP");
    }

    #[test]
    fn query_store_off_restricted_and_read_only_are_not_conflated() {
        let off = evaluate_discovery(&scope(), &snapshot("16.0.1.0", QueryStoreState::Off))
            .expect("valid");
        assert_eq!(
            off.capability(&CapabilityId::query_analytics())
                .expect("capability")
                .state,
            CapabilityState::Unavailable
        );

        let restricted =
            evaluate_discovery(&scope(), &snapshot("16.0.1.0", QueryStoreState::Restricted))
                .expect("valid");
        assert_eq!(
            restricted
                .capability(&CapabilityId::query_analytics())
                .expect("capability")
                .state,
            CapabilityState::Restricted
        );

        let read_only = evaluate_discovery(
            &scope(),
            &snapshot(
                "16.0.1.0",
                QueryStoreState::ReadOnly {
                    readonly_reason: 65_536,
                },
            ),
        )
        .expect("valid");
        let capability = read_only
            .capability(&CapabilityId::query_analytics())
            .expect("capability");
        assert_eq!(capability.state, CapabilityState::Stale);
        assert_eq!(
            capability.reason_code.as_deref(),
            Some("query_store_read_only_reason_65536")
        );
    }

    #[test]
    fn restricted_permission_reasons_follow_the_server_release() {
        for (version, database_reason, server_reason) in [
            (
                "15.0.4455.2",
                "view_database_state_required",
                "view_server_state_required",
            ),
            (
                "16.0.4175.1",
                "view_database_performance_state_required",
                "view_server_performance_state_required",
            ),
        ] {
            let mut value = snapshot(version, QueryStoreState::Restricted);
            value.can_view_database_performance = false;
            value.can_view_query_text = false;
            let report = evaluate_discovery(&scope(), &value).expect("valid discovery");
            assert_eq!(
                report
                    .capability(&CapabilityId::query_analytics())
                    .expect("query analytics")
                    .reason_code
                    .as_deref(),
                Some(database_reason)
            );
            assert_eq!(
                report
                    .capability(&CapabilityId::query_text())
                    .expect("query text")
                    .reason_code
                    .as_deref(),
                Some(server_reason)
            );
        }
    }

    #[test]
    fn closed_query_store_interval_maps_as_an_immutable_interval_aggregate() {
        let start = DateTime::from_timestamp(1_000, 0).expect("valid fixture");
        let end = DateTime::from_timestamp(1_900, 0).expect("valid fixture");
        let observation = map_closed_query_store_interval(
            &scope(),
            QueryStoreRuntimeRow {
                runtime_stats_interval_id: 7,
                interval_start: start,
                interval_end: end,
                interval_closed: true,
                database_id: 5,
                query_id: 11,
                query_hash: "0102030405060708".into(),
                plan_id: 13,
                execution_type: 0,
                count_executions: 4,
                total_duration_microseconds: 10_000.0,
                total_rows: 14.0,
                query_text: None,
            },
        )
        .expect("valid interval")
        .expect("closed interval should map");
        assert_eq!(
            observation.observation_id,
            "mssql:query_store:5:1000000000:1900000000:7:11:0102030405060708:13:0"
        );
        assert_eq!(observation.calls, 4);
        assert_eq!(observation.total_duration_ms, 10.0);
        assert_eq!(observation.rows, 14);
        assert_eq!(observation.window_start, Some(start));
        assert!(observation.sql.is_empty());
    }

    #[test]
    fn open_query_store_interval_is_not_double_counted() {
        let start = DateTime::from_timestamp(1_000, 0).expect("valid fixture");
        let end = DateTime::from_timestamp(1_900, 0).expect("valid fixture");
        let result = map_closed_query_store_interval(
            &scope(),
            QueryStoreRuntimeRow {
                runtime_stats_interval_id: 7,
                interval_start: start,
                interval_end: end,
                interval_closed: false,
                database_id: 5,
                query_id: 11,
                query_hash: "0102030405060708".into(),
                plan_id: 13,
                execution_type: 0,
                count_executions: 4,
                total_duration_microseconds: 10_000.0,
                total_rows: 14.0,
                query_text: None,
            },
        )
        .expect("valid provisional interval");
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn query_store_row_caps_never_claim_truncated_results_are_complete() {
        let exact = MssqlConnector::new(
            scope(),
            FixtureProbe {
                rows: 100,
                query_store: QueryStoreState::ReadWrite,
            },
        )
        .expect("valid connector")
        .collect_queries(request(100))
        .await
        .expect("exact result should collect");
        assert!(!exact.complete);
        assert_eq!(exact.observations.len(), 100);
        assert_eq!(
            exact
                .discovery
                .capability(&CapabilityId::query_analytics())
                .expect("query analytics")
                .reason_code
                .as_deref(),
            Some("query_store_recent_window_bounded")
        );
        assert!(exact.observations.iter().all(|row| row.sql.is_empty()));

        let over = MssqlConnector::new(
            scope(),
            FixtureProbe {
                rows: 101,
                query_store: QueryStoreState::ReadWrite,
            },
        )
        .expect("valid connector")
        .collect_queries(request(100))
        .await
        .expect("limit plus one should collect");
        assert!(!over.complete);
        assert_eq!(over.observations.len(), 100);

        let mut byte_limited_request = request(10);
        byte_limited_request.max_batch_bytes = 1_024;
        let byte_limited = MssqlConnector::new(
            scope(),
            FixtureProbe {
                rows: 2,
                query_store: QueryStoreState::ReadWrite,
            },
        )
        .expect("valid connector")
        .collect_queries(byte_limited_request)
        .await
        .expect("the conservative batch row cap should collect one sentinel");
        assert_eq!(byte_limited.observations.len(), 1);
        assert_eq!(
            byte_limited
                .discovery
                .capability(&CapabilityId::query_analytics())
                .expect("query analytics")
                .reason_code
                .as_deref(),
            Some("query_store_row_or_batch_limit")
        );

        let mut hard_request = request(20_000);
        hard_request.max_batch_bytes = 32 * 1024 * 1024;
        let hard_cap = MssqlConnector::new(
            scope(),
            FixtureProbe {
                rows: 10_001,
                query_store: QueryStoreState::ReadWrite,
            },
        )
        .expect("valid connector")
        .collect_queries(hard_request)
        .await
        .expect("hard cap should collect");
        assert!(!hard_cap.complete);
        assert_eq!(hard_cap.observations.len(), 10_000);

        let mut collect_text = request(1);
        collect_text.query_text_policy = QueryTextPolicy::Collect;
        let visible = MssqlConnector::new(
            scope(),
            FixtureProbe {
                rows: 1,
                query_store: QueryStoreState::ReadWrite,
            },
        )
        .expect("valid connector")
        .collect_queries(collect_text)
        .await
        .expect("explicit query text should collect");
        assert_eq!(visible.observations[0].sql, "sensitive fixture text");
        assert_eq!(
            visible
                .discovery
                .capability(&CapabilityId::query_text())
                .expect("query text capability")
                .state,
            CapabilityState::Available
        );

        let stale = MssqlConnector::new(
            scope(),
            FixtureProbe {
                rows: 1,
                query_store: QueryStoreState::ReadOnly {
                    readonly_reason: 65_536,
                },
            },
        )
        .expect("valid connector")
        .collect_queries(request(1))
        .await
        .expect("read-only history should remain collectable");
        assert_eq!(stale.observations.len(), 1);
        assert_eq!(
            stale
                .discovery
                .capability(&CapabilityId::query_analytics())
                .expect("query analytics")
                .state,
            CapabilityState::Stale
        );

        let awaiting_interval = MssqlConnector::new(
            scope(),
            FixtureProbe {
                rows: 0,
                query_store: QueryStoreState::ReadWrite,
            },
        )
        .expect("valid connector")
        .collect_queries(request(1))
        .await
        .expect("an empty first interval is explicit evidence, not an error");
        let capability = awaiting_interval
            .discovery
            .capability(&CapabilityId::query_analytics())
            .expect("query analytics");
        assert_eq!(capability.state, CapabilityState::Unknown);
        assert_eq!(
            capability.reason_code.as_deref(),
            Some("query_store_no_closed_intervals")
        );

        let mut collect_text = request(1);
        collect_text.query_text_policy = QueryTextPolicy::Collect;
        let revoked = MssqlConnector::new(scope(), RevokedTextProbe)
            .expect("valid connector")
            .collect_queries(collect_text)
            .await
            .expect("query-text permission loss must preserve core counters");
        assert_eq!(revoked.observations.len(), 1);
        assert!(revoked.observations[0].sql.is_empty());
        assert_eq!(
            revoked
                .discovery
                .capability(&CapabilityId::query_analytics())
                .expect("query analytics")
                .state,
            CapabilityState::Available
        );
        let query_text = revoked
            .discovery
            .capability(&CapabilityId::query_text())
            .expect("query text");
        assert_eq!(query_text.state, CapabilityState::Restricted);
        assert_eq!(
            query_text.reason_code.as_deref(),
            Some("query_text_permission_revoked")
        );
    }

    #[tokio::test]
    async fn certificate_bypass_is_rejected_before_connecting_to_a_remote_host() {
        let result = MssqlConnector::connect(
            scope(),
            MssqlConnectionConfig {
                host: "database.example.com".into(),
                port: 1433,
                database: "app".into(),
                username: "monitor".into(),
                password: "not-a-real-password".into(),
                tls_mode: MssqlTlsMode::TrustServerCertificate,
                connect_timeout: Duration::from_millis(1),
            },
        )
        .await;
        let error = match result {
            Ok(_) => panic!("remote certificate bypass must fail before network access"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("loopback"));
    }

    #[tokio::test]
    async fn outer_deadline_invalidates_the_probe_session() {
        let invalidated = Arc::new(AtomicBool::new(false));
        let connector = MssqlConnector::new(
            scope(),
            SlowProbe {
                invalidated: Arc::clone(&invalidated),
            },
        )
        .expect("valid connector")
        .with_discovery_timeout(Duration::from_millis(1));
        assert!(matches!(
            connector.discover().await,
            Err(ConnectorError::Timeout)
        ));
        assert!(invalidated.load(Ordering::SeqCst));
    }
}
