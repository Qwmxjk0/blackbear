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
use tokio::sync::{Mutex, MutexGuard};
use tokio::task::JoinHandle;
use tokio_postgres::config::SslMode;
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

const DATABASE_OPERATION_LIMIT: Duration = Duration::from_secs(1);

pub struct PostgresConnector {
    client: Mutex<Option<OwnedSession>>,
    scope: DatabaseScope,
    discovery_timeout: Duration,
}

// Owning the driver is essential: dropping only Client can leave server work running.
struct OwnedSession {
    client: Client,
    driver: JoinHandle<()>,
}

impl Drop for OwnedSession {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

// A canceled caller drops its checked-out session, even when the connector survives.
// Reuse is allowed only after a completely successful operation.
struct CheckedOutSession<'a> {
    slot: MutexGuard<'a, Option<OwnedSession>>,
    session: Option<OwnedSession>,
}

impl<'a> CheckedOutSession<'a> {
    fn new(mut slot: MutexGuard<'a, Option<OwnedSession>>) -> Self {
        let session = slot.take();
        Self { slot, session }
    }

    fn as_mut(&mut self) -> Option<&mut Client> {
        self.session.as_mut().map(|session| &mut session.client)
    }

    fn take(&mut self) {
        self.session.take();
    }

    fn restore(&mut self) {
        *self.slot = self.session.take();
    }
}

impl PostgresConnector {
    pub async fn connect(
        scope: DatabaseScope,
        settings: PostgresConnectionConfig,
    ) -> Result<Self, ConnectorError> {
        if scope.engine != DatabaseEngine::PostgreSql {
            return Err(ConnectorError::Discovery(
                "PostgresConnector requires a PostgreSQL database scope".into(),
            ));
        }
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
            .options("-c default_transaction_read_only=on -c statement_timeout=1000 -c lock_timeout=250 -c idle_in_transaction_session_timeout=1000 -c search_path=pg_catalog")
            .connect_timeout(settings.connect_timeout.max(Duration::from_millis(1)));
        let connect_timeout = settings.connect_timeout.max(Duration::from_millis(1));
        let (client, driver) = match settings.tls_mode {
            PostgresTlsMode::Disable => {
                config.ssl_mode(SslMode::Disable);
                let (client, connection) =
                    tokio::time::timeout(connect_timeout, config.connect(tokio_postgres::NoTls))
                        .await
                        .map_err(|_| ConnectorError::Timeout)?
                        .map_err(|error| ConnectorError::Connection(safe_postgres_error(&error)))?;
                let driver = tokio::spawn(async move {
                    let _ = connection.await;
                });
                (client, driver)
            }
            PostgresTlsMode::VerifyFull => {
                config.ssl_mode(SslMode::Require);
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
                let tls_config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .map_err(|_| {
                    ConnectorError::Connection("TLS protocol configuration failed".into())
                })?
                .with_root_certificates(roots)
                .with_no_client_auth();
                let tls = MakeRustlsConnect::new(tls_config);
                let (client, connection) =
                    tokio::time::timeout(connect_timeout, config.connect(tls))
                        .await
                        .map_err(|_| ConnectorError::Timeout)?
                        .map_err(|error| ConnectorError::Connection(safe_postgres_error(&error)))?;
                let driver = tokio::spawn(async move {
                    let _ = connection.await;
                });
                (client, driver)
            }
        };
        Self::new(scope, client, driver)
    }

    pub fn new(
        scope: DatabaseScope,
        client: Client,
        driver: JoinHandle<()>,
    ) -> Result<Self, ConnectorError> {
        let session = OwnedSession { client, driver };
        if scope.engine != DatabaseEngine::PostgreSql {
            return Err(ConnectorError::Discovery(
                "PostgresConnector requires a PostgreSQL database scope".into(),
            ));
        }
        Ok(Self {
            client: Mutex::new(Some(session)),
            scope,
            discovery_timeout: DATABASE_OPERATION_LIMIT,
        })
    }

    #[must_use]
    pub fn with_discovery_timeout(mut self, timeout: Duration) -> Self {
        self.discovery_timeout = timeout.clamp(Duration::from_millis(1), DATABASE_OPERATION_LIMIT);
        self
    }

    /// Executes the M2 PostgreSQL-specific compiled count monitor. This remains a
    /// narrow API rather than an arbitrary-SQL method on the shared Connector trait.
    pub async fn execute_windowed_count(
        &self,
        definition: &WindowedCountDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedCountExecution, CountMonitorError> {
        let mut guard = CheckedOutSession::new(
            tokio::time::timeout(DATABASE_OPERATION_LIMIT, self.client.lock())
                .await
                .map_err(|_| CountMonitorError::Timeout)?,
        );
        let mut rolled_back = false;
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
                    .await;
                    let result = match result {
                        Ok(result) => result,
                        Err(error) => {
                            transaction
                                .rollback()
                                .await
                                .map_err(|_| CountMonitorError::Database)?;
                            rolled_back = true;
                            return Err(error);
                        }
                    };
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
            Ok(Ok(result)) => {
                guard.restore();
                Ok(result)
            }
            Ok(Err(CountMonitorError::Timeout)) | Err(_) => {
                guard.take();
                Err(CountMonitorError::Timeout)
            }
            Ok(Err(error)) => {
                if rolled_back {
                    guard.restore();
                }
                Err(error)
            }
        }
    }

    /// Executes the M2.2 PostgreSQL-specific exact integer sum template.
    pub async fn execute_windowed_sum(
        &self,
        definition: &WindowedSumDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedSumExecution, CountMonitorError> {
        let mut guard = CheckedOutSession::new(
            tokio::time::timeout(DATABASE_OPERATION_LIMIT, self.client.lock())
                .await
                .map_err(|_| CountMonitorError::Timeout)?,
        );
        let mut rolled_back = false;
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
                    .await;
                    let result = match result {
                        Ok(result) => result,
                        Err(error) => {
                            transaction
                                .rollback()
                                .await
                                .map_err(|_| CountMonitorError::Database)?;
                            rolled_back = true;
                            return Err(error);
                        }
                    };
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
            Ok(Ok(result)) => {
                guard.restore();
                Ok(result)
            }
            Ok(Err(CountMonitorError::Timeout)) | Err(_) => {
                guard.take();
                Err(CountMonitorError::Timeout)
            }
            Ok(Err(error)) => {
                if rolled_back {
                    guard.restore();
                }
                Err(error)
            }
        }
    }

    pub async fn execute_windowed_missing_records(
        &self,
        definition: &WindowedMissingRecordsDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedMissingRecordsExecution, CountMonitorError> {
        let mut guard = CheckedOutSession::new(
            tokio::time::timeout(DATABASE_OPERATION_LIMIT, self.client.lock())
                .await
                .map_err(|_| CountMonitorError::Timeout)?,
        );
        let mut rolled_back = false;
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
                    .await;
                    let result = match result {
                        Ok(result) => result,
                        Err(error) => {
                            transaction
                                .rollback()
                                .await
                                .map_err(|_| CountMonitorError::Database)?;
                            rolled_back = true;
                            return Err(error);
                        }
                    };
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        finish_custom_monitor_execution(&mut guard, result, rolled_back)
    }

    pub async fn execute_latest_record_age(
        &self,
        definition: &LatestRecordAgeDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<LatestRecordAgeExecution, CountMonitorError> {
        let mut guard = CheckedOutSession::new(
            tokio::time::timeout(DATABASE_OPERATION_LIMIT, self.client.lock())
                .await
                .map_err(|_| CountMonitorError::Timeout)?,
        );
        let mut rolled_back = false;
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
                    .await;
                    let result = match result {
                        Ok(result) => result,
                        Err(error) => {
                            transaction
                                .rollback()
                                .await
                                .map_err(|_| CountMonitorError::Database)?;
                            rolled_back = true;
                            return Err(error);
                        }
                    };
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        finish_custom_monitor_execution(&mut guard, result, rolled_back)
    }

    pub async fn execute_windowed_status_distribution(
        &self,
        definition: &WindowedStatusDistributionDefinition,
        expected_source_epoch: Option<&str>,
    ) -> Result<WindowedStatusDistributionExecution, CountMonitorError> {
        let mut guard = CheckedOutSession::new(
            tokio::time::timeout(DATABASE_OPERATION_LIMIT, self.client.lock())
                .await
                .map_err(|_| CountMonitorError::Timeout)?,
        );
        let mut rolled_back = false;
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
                    .await;
                    let result = match result {
                        Ok(result) => result,
                        Err(error) => {
                            transaction
                                .rollback()
                                .await
                                .map_err(|_| CountMonitorError::Database)?;
                            rolled_back = true;
                            return Err(error);
                        }
                    };
                    transaction
                        .commit()
                        .await
                        .map_err(|_| CountMonitorError::Database)?;
                    Ok::<_, CountMonitorError>(result)
                },
            )
            .await
        };
        finish_custom_monitor_execution(&mut guard, result, rolled_back)
    }
}

fn finish_custom_monitor_execution<T>(
    guard: &mut CheckedOutSession<'_>,
    result: Result<Result<T, CountMonitorError>, tokio::time::error::Elapsed>,
    rolled_back: bool,
) -> Result<T, CountMonitorError> {
    match result {
        Ok(Ok(result)) => {
            guard.restore();
            Ok(result)
        }
        Ok(Err(CountMonitorError::Timeout)) | Err(_) => {
            guard.take();
            Err(CountMonitorError::Timeout)
        }
        Ok(Err(error)) => {
            if rolled_back {
                guard.restore();
            }
            Err(error)
        }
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
        let mut guard = CheckedOutSession::new(
            tokio::time::timeout(self.discovery_timeout, self.client.lock())
                .await
                .map_err(|_| ConnectorError::Timeout)?,
        );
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
            Ok(Ok(result)) => {
                guard.restore();
                Ok(result.report)
            }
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
        let deadline = request
            .deadline
            .clamp(Duration::from_millis(1), DATABASE_OPERATION_LIMIT);
        let started = tokio::time::Instant::now();
        let mut guard = CheckedOutSession::new(
            tokio::time::timeout(deadline, self.client.lock())
                .await
                .map_err(|_| ConnectorError::Timeout)?,
        );
        let remaining = deadline
            .saturating_sub(started.elapsed())
            .max(Duration::from_millis(1));
        let result = {
            let client = guard.as_mut().ok_or_else(|| {
                ConnectorError::Connection("PostgreSQL connection is no longer usable".into())
            })?;
            tokio::time::timeout(remaining, async {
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
            Ok(Ok(batch)) => {
                guard.restore();
                Ok(batch)
            }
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
