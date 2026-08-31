mod collection;
mod compatibility;
mod discovery;
mod table_monitor;

pub use table_monitor::{
    COUNT_MONITOR_DATABASE_DEADLINE, CountMonitorError, LatestRecordAgeDefinition,
    LatestRecordAgeExecution, MAX_COUNT_MONITOR_INTERVAL_SECONDS,
    MIN_COUNT_MONITOR_INTERVAL_SECONDS, QualifiedCountBinding, StatusBucketCount, StatusCategory,
    WindowedCountDefinition, WindowedCountExecution, WindowedMissingRecordsDefinition,
    WindowedMissingRecordsExecution, WindowedStatusDistributionDefinition,
    WindowedStatusDistributionExecution, WindowedSumDefinition, WindowedSumExecution,
    aligned_window, compile_count_sql, compile_latest_record_age_sql,
    compile_status_distribution_sql, compile_sum_sql,
};

use async_trait::async_trait;
use blackbear_connector_sdk::{
    CollectionBatch, CollectionRequest, Connector, ConnectorError, DiscoveryReport,
};
use blackbear_core_domain::{DatabaseEngine, DatabaseScope};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_postgres::{Client, Error as PostgresError};
use tokio_postgres_rustls::MakeRustlsConnect;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PostgresTlsMode {
    Disable,
    VerifyFull,
}

impl PostgresTlsMode {
    pub fn parse(value: &str) -> Result<Self, ConnectorError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "disable" => Ok(Self::Disable),
            "verify-full" => Ok(Self::VerifyFull),
            _ => Err(ConnectorError::Connection(
                "PostgreSQL TLS mode must be disable or verify-full".into(),
            )),
        }
    }
}

#[derive(Clone)]
pub struct PostgresConnectionConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    pub tls_mode: PostgresTlsMode,
    pub connect_timeout: Duration,
}

pub struct PostgresConnector {
    client: Mutex<Option<Client>>,
    scope: DatabaseScope,
    discovery_timeout: Duration,
}

impl PostgresConnector {
    pub async fn connect(
        scope: DatabaseScope,
        settings: PostgresConnectionConfig,
    ) -> Result<Self, ConnectorError> {
        let mut config = tokio_postgres::Config::new();
        let application_name = postgres_application_name(&scope.instance_id);
        if settings.tls_mode == PostgresTlsMode::Disable && !is_loopback_host(&settings.host) {
            return Err(ConnectorError::Connection(
                "plaintext PostgreSQL transport is allowed only for loopback development endpoints"
                    .into(),
            ));
        }
        config
            .host(&settings.host)
            .port(settings.port)
            .dbname(&settings.database)
            .user(&settings.username)
            .password(&settings.password)
            .application_name(&application_name)
            .connect_timeout(settings.connect_timeout.max(Duration::from_millis(1)));
        let client = match settings.tls_mode {
            PostgresTlsMode::Disable => {
                let (client, connection) = tokio::time::timeout(
                    settings.connect_timeout,
                    config.connect(tokio_postgres::NoTls),
                )
                .await
                .map_err(|_| ConnectorError::Timeout)?
                .map_err(|error| ConnectorError::Connection(safe_postgres_error(&error)))?;
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                client
            }
            PostgresTlsMode::VerifyFull => {
                let native = rustls_native_certs::load_native_certs();
                if native.certs.is_empty() {
                    return Err(ConnectorError::Connection(
                        "no native TLS root certificates are available".into(),
                    ));
                }
                let mut roots = rustls::RootCertStore::empty();
                for certificate in native.certs {
                    roots.add(certificate).map_err(|_| {
                        ConnectorError::Connection("invalid native TLS root certificate".into())
                    })?;
                }
                let tls_config = rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth();
                let tls = MakeRustlsConnect::new(tls_config);
                let (client, connection) =
                    tokio::time::timeout(settings.connect_timeout, config.connect(tls))
                        .await
                        .map_err(|_| ConnectorError::Timeout)?
                        .map_err(|error| ConnectorError::Connection(safe_postgres_error(&error)))?;
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                client
            }
        };
        Self::new(scope, client)
    }

    pub fn new(scope: DatabaseScope, client: Client) -> Result<Self, ConnectorError> {
        if scope.engine != DatabaseEngine::PostgreSql {
            return Err(ConnectorError::Discovery(
                "PostgresConnector requires a PostgreSQL database scope".into(),
            ));
        }
        Ok(Self {
            client: Mutex::new(Some(client)),
            scope,
            discovery_timeout: Duration::from_secs(10),
        })
    }

    #[must_use]
    pub fn with_discovery_timeout(mut self, timeout: Duration) -> Self {
        self.discovery_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Executes the M2 PostgreSQL-specific compiled count monitor. This remains a
    /// narrow API rather than an arbitrary-SQL method on the shared Connector trait.
    pub async fn execute_windowed_count(
        &self,
        definition: &WindowedCountDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedCountExecution, CountMonitorError> {
        let mut guard = self.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(CountMonitorError::Database)?;
            tokio::time::timeout(
                COUNT_MONITOR_DATABASE_DEADLINE + Duration::from_millis(100),
                async {
                    let transaction = client
                        .transaction()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    let result = table_monitor::execute_windowed_count(
                        &transaction,
                        definition,
                        expected_source_epoch,
                    )
                    .await?;
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        match result {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(CountMonitorError::Timeout)) | Err(_) => {
                guard.take();
                Err(CountMonitorError::Timeout)
            }
            Ok(Err(error)) => Err(error),
        }
    }

    /// Executes the M2.2 PostgreSQL-specific exact integer sum template.
    pub async fn execute_windowed_sum(
        &self,
        definition: &WindowedSumDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedSumExecution, CountMonitorError> {
        let mut guard = self.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(CountMonitorError::Database)?;
            tokio::time::timeout(
                COUNT_MONITOR_DATABASE_DEADLINE + Duration::from_millis(100),
                async {
                    let transaction = client
                        .transaction()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    let result = table_monitor::execute_windowed_sum(
                        &transaction,
                        definition,
                        expected_source_epoch,
                    )
                    .await?;
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        match result {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(CountMonitorError::Timeout)) | Err(_) => {
                guard.take();
                Err(CountMonitorError::Timeout)
            }
            Ok(Err(error)) => Err(error),
        }
    }

    pub async fn execute_windowed_missing_records(
        &self,
        definition: &WindowedMissingRecordsDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedMissingRecordsExecution, CountMonitorError> {
        let mut guard = self.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(CountMonitorError::Database)?;
            tokio::time::timeout(
                COUNT_MONITOR_DATABASE_DEADLINE + Duration::from_millis(100),
                async {
                    let transaction = client
                        .transaction()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    let result = table_monitor::execute_windowed_missing_records(
                        &transaction,
                        definition,
                        expected_source_epoch,
                    )
                    .await?;
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        finish_custom_monitor_execution(&mut guard, result)
    }

    pub async fn execute_latest_record_age(
        &self,
        definition: &LatestRecordAgeDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<LatestRecordAgeExecution, CountMonitorError> {
        let mut guard = self.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(CountMonitorError::Database)?;
            tokio::time::timeout(
                COUNT_MONITOR_DATABASE_DEADLINE + Duration::from_millis(100),
                async {
                    let transaction = client
                        .transaction()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    let result = table_monitor::execute_latest_record_age(
                        &transaction,
                        definition,
                        expected_source_epoch,
                    )
                    .await?;
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        finish_custom_monitor_execution(&mut guard, result)
    }

    pub async fn execute_windowed_status_distribution(
        &self,
        definition: &WindowedStatusDistributionDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedStatusDistributionExecution, CountMonitorError> {
        let mut guard = self.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or(CountMonitorError::Database)?;
            tokio::time::timeout(
                COUNT_MONITOR_DATABASE_DEADLINE + Duration::from_millis(100),
                async {
                    let transaction = client
                        .transaction()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    let result = table_monitor::execute_windowed_status_distribution(
                        &transaction,
                        definition,
                        expected_source_epoch,
                    )
                    .await?;
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        finish_custom_monitor_execution(&mut guard, result)
    }
}

fn finish_custom_monitor_execution<T>(
    guard: &mut Option<Client>,
    result: Result<Result<T, CountMonitorError>, tokio::time::error::Elapsed>,
) -> Result<T, CountMonitorError> {
    match result {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(CountMonitorError::Timeout)) | Err(_) => {
            guard.take();
            Err(CountMonitorError::Timeout)
        }
        Ok(Err(error)) => Err(error),
    }
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn postgres_application_name(instance_id: &str) -> String {
    let suffix: String = instance_id
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
        .take(40)
        .collect();
    if suffix.is_empty() {
        "blackbear-node".into()
    } else {
        format!("blackbear-node/{suffix}")
    }
}

#[async_trait]
impl Connector for PostgresConnector {
    fn name(&self) -> &'static str {
        "postgresql"
    }

    async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
        let mut guard = self.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or_else(|| {
                ConnectorError::Connection("PostgreSQL connection is no longer usable".into())
            })?;
            tokio::time::timeout(
                self.discovery_timeout,
                discovery::discover(client, &self.scope),
            )
            .await
        };
        match result {
            Ok(Ok(result)) => Ok(result.report),
            Ok(Err(ConnectorError::Timeout)) | Err(_) => {
                guard.take();
                Err(ConnectorError::Timeout)
            }
            Ok(Err(error)) => Err(error),
        }
    }

    async fn collect_queries(
        &self,
        request: CollectionRequest,
    ) -> Result<CollectionBatch, ConnectorError> {
        let deadline = request.deadline.max(Duration::from_millis(1));
        let started = tokio::time::Instant::now();
        let mut guard = self.client.lock().await;
        let result = {
            let client = guard.as_mut().ok_or_else(|| {
                ConnectorError::Connection("PostgreSQL connection is no longer usable".into())
            })?;
            tokio::time::timeout(deadline, async {
                let plan = discovery::discover(client, &self.scope).await?;
                let mut request = request;
                request.deadline = deadline
                    .checked_sub(started.elapsed())
                    .unwrap_or(Duration::from_millis(1))
                    .max(Duration::from_millis(1));
                collection::collect_queries(client, &self.scope, plan, request).await
            })
            .await
        };
        match result {
            Ok(Ok(batch)) => Ok(batch),
            Ok(Err(ConnectorError::Timeout)) | Err(_) => {
                guard.take();
                Err(ConnectorError::Timeout)
            }
            Ok(Err(error)) => Err(error),
        }
    }
}

fn safe_postgres_error(error: &PostgresError) -> String {
    if let Some(code) = error.code() {
        format!("database operation failed with SQLSTATE {}", code.code())
    } else if error.is_closed() {
        "database connection closed during operation".into()
    } else {
        "database operation failed without a server error code".into()
    }
}
