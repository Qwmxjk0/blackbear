use blackbear_connector_sdk::{
    CapabilityId, CapabilityState, CollectionRequest, Connector, ConnectorError, DiscoveryReport,
    QueryTextPolicy,
};
use blackbear_core_domain::{
    CapabilityEvidence, EvidenceAvailability, EvidenceCoverage, QueryCollectionEvidence,
};
use blackbear_processor::{ProcessError, process_query};
use blackbear_telemetry_store::{CollectionAdmissionPermit, StoreError, TelemetryRepository};
use serde::Serialize;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Semaphore;

#[derive(Debug, Error)]
pub enum CollectionError {
    #[error(transparent)]
    Connector(#[from] ConnectorError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("collector is overloaded: {0}")]
    Overloaded(&'static str),
    #[error("collection returned {actual} observations, exceeding the limit of {limit}")]
    ObservationLimitExceeded { actual: usize, limit: usize },
    #[error("observation {observation_id} SQL is {actual} bytes, exceeding the limit of {limit}")]
    QueryTooLarge {
        observation_id: String,
        actual: usize,
        limit: usize,
    },
    #[error("collection query text is {actual} bytes, exceeding the batch limit of {limit}")]
    QueryTextBatchLimitExceeded { actual: usize, limit: usize },
    #[error("observation {observation_id} scope does not match the connector discovery scope")]
    ScopeMismatch { observation_id: String },
    #[error("collection evidence alone is {actual} bytes, exceeding the batch limit of {limit}")]
    EvidenceBatchLimitExceeded { actual: usize, limit: usize },
    #[error("CPU processing task failed: {0}")]
    CpuTask(String),
    #[error(transparent)]
    Process(#[from] ProcessError),
}

/// Hard limits shared by all pipelines running in one Node.
///
/// A full queue is rejected instead of being allowed to grow in memory. The
/// scheduler can retry a rejected collection on its next interval.
#[derive(Clone, Debug)]
pub struct CollectionLimits {
    pub max_concurrent_collections: usize,
    pub max_cpu_jobs: usize,
    pub max_observations_per_collection: usize,
    pub max_sql_bytes: usize,
    pub max_batch_bytes: usize,
    pub max_collection_duration: std::time::Duration,
    pub query_text_policy: QueryTextPolicy,
}

impl Default for CollectionLimits {
    fn default() -> Self {
        let cpu_jobs = std::thread::available_parallelism()
            .map(|count| count.get().saturating_sub(1).max(1))
            .unwrap_or(1);
        Self {
            max_concurrent_collections: cpu_jobs,
            max_cpu_jobs: cpu_jobs,
            max_observations_per_collection: 10_000,
            max_sql_bytes: 64 * 1024,
            max_batch_bytes: 16 * 1024 * 1024,
            max_collection_duration: std::time::Duration::from_secs(15),
            query_text_policy: QueryTextPolicy::Omit,
        }
    }
}

#[derive(Clone)]
pub struct CollectionBudget {
    limits: CollectionLimits,
    collection_slots: Arc<Semaphore>,
    cpu_slots: Arc<Semaphore>,
}

impl CollectionBudget {
    #[must_use]
    pub fn new(mut limits: CollectionLimits) -> Self {
        // A zero value must never create a permanently unavailable Node. The
        // configuration layer rejects it; this keeps library consumers safe.
        limits.max_concurrent_collections = limits.max_concurrent_collections.max(1);
        limits.max_cpu_jobs = limits.max_cpu_jobs.max(1);
        limits.max_observations_per_collection = limits.max_observations_per_collection.max(1);
        limits.max_sql_bytes = limits.max_sql_bytes.max(1);
        limits.max_batch_bytes = limits.max_batch_bytes.max(1);
        limits.max_collection_duration = limits
            .max_collection_duration
            .max(std::time::Duration::from_millis(1));
        Self {
            collection_slots: Arc::new(Semaphore::new(limits.max_concurrent_collections)),
            cpu_slots: Arc::new(Semaphore::new(limits.max_cpu_jobs)),
            limits,
        }
    }

    #[must_use]
    pub fn limits(&self) -> &CollectionLimits {
        &self.limits
    }
}

#[derive(Clone, Debug)]
pub struct CollectionOutcome {
    pub collected: usize,
    pub collection_id: String,
    pub discovery: DiscoveryReport,
    pub source_epoch: Option<String>,
    pub complete: bool,
    pub encoded_batch_bytes: usize,
    pub database_operation_duration_ms: u64,
}

pub struct CollectionPipeline {
    connector: Arc<dyn Connector>,
    repository: Arc<dyn TelemetryRepository>,
    budget: CollectionBudget,
}

#[derive(Serialize)]
enum DurableBatchView<'a> {
    QueryCollection {
        evidence: &'a QueryCollectionEvidence,
        observations: &'a [blackbear_core_domain::QueryObservation],
    },
}

fn encoded_collection_size(
    evidence: &QueryCollectionEvidence,
    observations: &[blackbear_core_domain::QueryObservation],
) -> Result<usize, serde_json::Error> {
    serde_json::to_vec(&DurableBatchView::QueryCollection {
        evidence,
        observations,
    })
    .map(|encoded| encoded.len())
}

impl CollectionPipeline {
    #[must_use]
    pub fn new(connector: Arc<dyn Connector>, repository: Arc<dyn TelemetryRepository>) -> Self {
        Self {
            connector,
            repository,
            budget: CollectionBudget::new(CollectionLimits::default()),
        }
    }

    #[must_use]
    pub fn with_budget(
        connector: Arc<dyn Connector>,
        repository: Arc<dyn TelemetryRepository>,
        budget: CollectionBudget,
    ) -> Self {
        Self {
            connector,
            repository,
            budget,
        }
    }

    pub async fn collect_once(&self) -> Result<CollectionOutcome, CollectionError> {
        let admission = self
            .repository
            .reserve_collection(self.budget.limits.max_batch_bytes)
            .await?;
        self.collect_once_with_admission(admission).await
    }

    pub async fn collect_once_with_admission(
        &self,
        admission: CollectionAdmissionPermit,
    ) -> Result<CollectionOutcome, CollectionError> {
        self.collect_once_with_admission_and_id(admission, None)
            .await
    }

    pub async fn collect_once_with_admission_and_id(
        &self,
        admission: CollectionAdmissionPermit,
        collection_id: Option<String>,
    ) -> Result<CollectionOutcome, CollectionError> {
        let _collection_slot = self
            .budget
            .collection_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| CollectionError::Overloaded("collection concurrency budget exhausted"))?;
        let connector_name = self.connector.name();
        let database_started = tokio::time::Instant::now();
        let batch = self
            .connector
            .collect_queries(CollectionRequest {
                max_observations: self.budget.limits.max_observations_per_collection,
                max_query_bytes: self.budget.limits.max_sql_bytes,
                max_batch_bytes: self.budget.limits.max_batch_bytes,
                deadline: self.budget.limits.max_collection_duration,
                query_text_policy: self.budget.limits.query_text_policy.clone(),
            })
            .await?;
        let database_operation_duration_ms = database_started
            .elapsed()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        let discovery_scope = batch.discovery.scope.clone();
        let source_epoch = batch.source_epoch.clone();
        let temporality = batch.temporality.clone();
        let raw_observations = batch.observations;
        let raw_count = raw_observations.len();
        let mut complete = batch.complete;
        let collected_at = batch.collected_at;
        let collection_id = collection_id.unwrap_or_else(|| {
            format!(
                "{}:{}:{}:{}:{}",
                connector_name,
                batch.discovery.scope.instance_id,
                batch.discovery.scope.database_name,
                batch.source_epoch.as_deref().unwrap_or("no-epoch"),
                collected_at.timestamp_micros()
            )
        });
        if raw_count > self.budget.limits.max_observations_per_collection {
            return Err(CollectionError::ObservationLimitExceeded {
                actual: raw_count,
                limit: self.budget.limits.max_observations_per_collection,
            });
        }
        for observation in &raw_observations {
            if observation.scope != discovery_scope {
                return Err(CollectionError::ScopeMismatch {
                    observation_id: observation.observation_id.clone(),
                });
            }
            if observation.sql.len() > self.budget.limits.max_sql_bytes {
                return Err(CollectionError::QueryTooLarge {
                    observation_id: observation.observation_id.clone(),
                    actual: observation.sql.len(),
                    limit: self.budget.limits.max_sql_bytes,
                });
            }
        }
        let query_text_bytes = raw_observations
            .iter()
            .map(|observation| observation.sql.len())
            .sum::<usize>();
        if query_text_bytes > self.budget.limits.max_batch_bytes {
            return Err(CollectionError::QueryTextBatchLimitExceeded {
                actual: query_text_bytes,
                limit: self.budget.limits.max_batch_bytes,
            });
        }

        let mut observations = {
            let _cpu_slot = self
                .budget
                .cpu_slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| CollectionError::Overloaded("collector CPU budget exhausted"))?;
            let observation_collection_id = collection_id.clone();
            tokio::task::spawn_blocking(move || {
                raw_observations
                    .into_iter()
                    .map(|raw| {
                        process_query(
                            raw,
                            temporality.clone(),
                            source_epoch.as_deref(),
                            &observation_collection_id,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .await
            .map_err(|error| CollectionError::CpuTask(error.to_string()))??
        };
        let query_capability = batch.discovery.capability(&CapabilityId::query_analytics());
        let availability = match query_capability.map(|status| &status.state) {
            Some(CapabilityState::Available) => EvidenceAvailability::Available,
            Some(CapabilityState::Stale) => EvidenceAvailability::Stale,
            Some(CapabilityState::Restricted) => EvidenceAvailability::Restricted,
            Some(CapabilityState::Unavailable) => EvidenceAvailability::Unavailable,
            Some(CapabilityState::Unsupported) => EvidenceAvailability::Unsupported,
            Some(CapabilityState::Unknown) | None => EvidenceAvailability::Unknown,
        };
        let coverage = if !matches!(
            availability,
            EvidenceAvailability::Available | EvidenceAvailability::Stale
        ) {
            EvidenceCoverage::Skipped
        } else if batch.complete {
            EvidenceCoverage::Complete
        } else {
            EvidenceCoverage::Partial
        };
        let mut evidence = QueryCollectionEvidence {
            collection_id: collection_id.clone(),
            collected_at,
            scope: batch.discovery.scope.clone(),
            connector: connector_name.into(),
            engine_version: batch.discovery.identity.version.display.clone(),
            engine_variant: batch.discovery.identity.variant.clone(),
            engine_edition: batch.discovery.identity.edition.clone(),
            support_state: serde_json::to_value(&batch.discovery.support)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_else(|| "unknown".into()),
            discovery_schema_version: batch.discovery.schema_version,
            capabilities: batch
                .discovery
                .capabilities
                .iter()
                .map(|status| CapabilityEvidence {
                    capability: status.capability.0.clone(),
                    state: serde_json::to_value(&status.state)
                        .ok()
                        .and_then(|value| value.as_str().map(str::to_owned))
                        .unwrap_or_else(|| "unknown".into()),
                    reason_code: status.reason_code.clone(),
                    evidence_source: status.evidence_source.clone(),
                })
                .collect(),
            source_epoch: batch.source_epoch.clone(),
            temporality: batch.temporality.clone(),
            availability,
            coverage,
            reason_code: query_capability.and_then(|status| status.reason_code.clone()),
            observation_count: raw_count,
        };
        if encoded_collection_size(&evidence, &observations)
            .map_err(|error| CollectionError::CpuTask(error.to_string()))?
            > self.budget.limits.max_batch_bytes
        {
            complete = false;
            evidence.coverage = EvidenceCoverage::Partial;
            evidence.reason_code = Some("encoded_batch_byte_limit".into());
            let mut lower = 0_usize;
            let mut upper = observations.len();
            while lower < upper {
                let candidate = lower + (upper - lower).div_ceil(2);
                evidence.observation_count = candidate;
                let size = encoded_collection_size(&evidence, &observations[..candidate])
                    .map_err(|error| CollectionError::CpuTask(error.to_string()))?;
                if size <= self.budget.limits.max_batch_bytes {
                    lower = candidate;
                } else {
                    upper = candidate - 1;
                }
            }
            observations.truncate(lower);
            evidence.observation_count = lower;
            let minimum = encoded_collection_size(&evidence, &observations)
                .map_err(|error| CollectionError::CpuTask(error.to_string()))?;
            if minimum > self.budget.limits.max_batch_bytes {
                return Err(CollectionError::EvidenceBatchLimitExceeded {
                    actual: minimum,
                    limit: self.budget.limits.max_batch_bytes,
                });
            }
        }
        let count = observations.len();
        let encoded_batch_bytes = encoded_collection_size(&evidence, &observations)
            .map_err(|error| CollectionError::CpuTask(error.to_string()))?;
        self.repository
            .insert_query_collection_with_admission(admission, evidence, observations)
            .await?;
        Ok(CollectionOutcome {
            collected: count,
            collection_id,
            discovery: batch.discovery,
            source_epoch: batch.source_epoch,
            complete,
            encoded_batch_bytes,
            database_operation_duration_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use blackbear_connector_sdk::{
        CapabilityId, CapabilityState, CapabilityStatus, CollectionBatch, CollectionRequest,
        ConnectorError, DISCOVERY_SCHEMA_VERSION, DiscoveryReport, EngineIdentity, EngineVersion,
        QueryTextPolicy, RawQueryObservation, SupportState,
    };
    use blackbear_core_domain::{
        DatabaseEngine, DatabaseScope, MetricTemporality, QuerySeriesIdentity,
    };
    use blackbear_telemetry_store::InMemoryTelemetryRepository;
    use chrono::Utc;

    struct FixtureConnector;

    #[async_trait]
    impl Connector for FixtureConnector {
        fn name(&self) -> &'static str {
            "fixture"
        }

        async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
            Ok(fixture_discovery())
        }

        async fn collect_queries(
            &self,
            _request: CollectionRequest,
        ) -> Result<CollectionBatch, ConnectorError> {
            let observed_at = Utc::now();
            Ok(CollectionBatch {
                observations: vec![RawQueryObservation {
                    observation_id: "fixture-1".into(),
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
                        native_query_id: "fixture-1".into(),
                        native_statement_id: None,
                        native_user_id: None,
                        native_database_id: None,
                    },
                    sql: "SELECT * FROM users WHERE id = 42".into(),
                    calls: 2,
                    total_duration_ms: 10.0,
                    rows: 2,
                }],
                discovery: fixture_discovery(),
                collected_at: observed_at,
                source_epoch: Some("fixture-epoch".into()),
                temporality: MetricTemporality::Delta,
                complete: true,
            })
        }
    }

    fn fixture_discovery() -> DiscoveryReport {
        DiscoveryReport {
            schema_version: DISCOVERY_SCHEMA_VERSION,
            discovered_at: Utc::now(),
            scope: DatabaseScope {
                project_id: "test-project".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "local".into(),
                database_name: "postgres".into(),
            },
            identity: EngineIdentity {
                engine: DatabaseEngine::PostgreSql,
                version: EngineVersion {
                    display: "fixture".into(),
                    major: 16,
                    minor: 0,
                    patch: None,
                },
                variant: Some("fixture".into()),
                edition: None,
            },
            support: SupportState::Preview,
            capabilities: vec![CapabilityStatus {
                capability: CapabilityId::query_analytics(),
                state: CapabilityState::Available,
                reason_code: None,
                evidence_source: Some("fixture".into()),
            }],
        }
    }

    #[tokio::test]
    async fn observations_travel_through_processing_into_the_repository() {
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let pipeline = CollectionPipeline::new(Arc::new(FixtureConnector), repository.clone());

        let collected = pipeline
            .collect_once()
            .await
            .expect("fixture collection should succeed");
        let stored = repository
            .top_queries(&Default::default(), 10)
            .await
            .expect("stored queries should be available");
        let evidence = repository
            .query_collection_evidence(&Default::default(), 1)
            .await
            .expect("collection evidence should be available");

        assert_eq!(collected.collected, 1);
        assert!(collected.complete);
        assert_eq!(collected.source_epoch.as_deref(), Some("fixture-epoch"));
        assert_eq!(stored[0].normalized_sql, "select * from users where id = ?");
        assert_eq!(stored[0].mean_duration_ms(), Some(5.0));
        assert_eq!(evidence[0].support_state, "preview");
        assert_eq!(evidence[0].engine_variant.as_deref(), Some("fixture"));
        assert_eq!(evidence[0].capabilities[0].state, "available");
    }

    #[tokio::test]
    async fn rejects_a_collection_that_exceeds_its_observation_budget() {
        struct TwoRows;
        #[async_trait]
        impl Connector for TwoRows {
            fn name(&self) -> &'static str {
                "two-rows"
            }
            async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
                FixtureConnector.discover().await
            }
            async fn collect_queries(
                &self,
                request: CollectionRequest,
            ) -> Result<CollectionBatch, ConnectorError> {
                let mut batch = FixtureConnector.collect_queries(request).await?;
                batch.observations.push(batch.observations[0].clone());
                Ok(batch)
            }
        }
        let budget = CollectionBudget::new(CollectionLimits {
            max_concurrent_collections: 1,
            max_cpu_jobs: 1,
            max_observations_per_collection: 1,
            max_sql_bytes: 1024,
            max_batch_bytes: 4096,
            max_collection_duration: std::time::Duration::from_secs(1),
            query_text_policy: QueryTextPolicy::Collect,
        });
        let pipeline = CollectionPipeline::with_budget(
            Arc::new(TwoRows),
            Arc::new(InMemoryTelemetryRepository::default()),
            budget,
        );
        assert!(matches!(
            pipeline.collect_once().await,
            Err(CollectionError::ObservationLimitExceeded {
                actual: 2,
                limit: 1
            })
        ));
    }

    #[tokio::test]
    async fn encoded_collection_is_truncated_to_the_durable_batch_budget() {
        struct ByteRows;
        #[async_trait]
        impl Connector for ByteRows {
            fn name(&self) -> &'static str {
                "byte-rows"
            }
            async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
                FixtureConnector.discover().await
            }
            async fn collect_queries(
                &self,
                request: CollectionRequest,
            ) -> Result<CollectionBatch, ConnectorError> {
                let mut batch = FixtureConnector.collect_queries(request).await?;
                let template = batch.observations[0].clone();
                batch.observations = (0..5)
                    .map(|index| {
                        let mut observation = template.clone();
                        observation.observation_id = format!("fixture-{index}");
                        observation.series.native_query_id = format!("native-{index}");
                        observation.sql = format!(
                            "SELECT * FROM users WHERE id = {index} /* {} */",
                            "x".repeat(200)
                        );
                        observation
                    })
                    .collect();
                Ok(batch)
            }
        }

        let max_batch_bytes = 2_500;
        let repository = Arc::new(InMemoryTelemetryRepository::default());
        let pipeline = CollectionPipeline::with_budget(
            Arc::new(ByteRows),
            repository.clone(),
            CollectionBudget::new(CollectionLimits {
                max_concurrent_collections: 1,
                max_cpu_jobs: 1,
                max_observations_per_collection: 10,
                max_sql_bytes: 1_024,
                max_batch_bytes,
                max_collection_duration: std::time::Duration::from_secs(1),
                query_text_policy: QueryTextPolicy::Collect,
            }),
        );
        let outcome = pipeline
            .collect_once()
            .await
            .expect("bounded prefix should remain collectable");
        assert!(!outcome.complete);
        assert!(outcome.collected < 5);

        let observations = repository
            .top_queries(&Default::default(), 10)
            .await
            .expect("stored observations should be available");
        let evidence = repository
            .query_collection_evidence(&Default::default(), 1)
            .await
            .expect("stored evidence should be available")
            .pop()
            .expect("one evidence row");
        assert_eq!(evidence.observation_count, observations.len());
        assert_eq!(evidence.coverage, EvidenceCoverage::Partial);
        assert_eq!(
            evidence.reason_code.as_deref(),
            Some("encoded_batch_byte_limit")
        );
        assert!(outcome.encoded_batch_bytes <= max_batch_bytes);
    }

    #[tokio::test]
    async fn rejects_sql_before_it_enters_the_cpu_lane() {
        struct LargeSql;
        #[async_trait]
        impl Connector for LargeSql {
            fn name(&self) -> &'static str {
                "large-sql"
            }
            async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
                FixtureConnector.discover().await
            }
            async fn collect_queries(
                &self,
                request: CollectionRequest,
            ) -> Result<CollectionBatch, ConnectorError> {
                let mut batch = FixtureConnector.collect_queries(request).await?;
                batch.observations[0].sql = "x".repeat(11);
                Ok(batch)
            }
        }
        let pipeline = CollectionPipeline::with_budget(
            Arc::new(LargeSql),
            Arc::new(InMemoryTelemetryRepository::default()),
            CollectionBudget::new(CollectionLimits {
                max_concurrent_collections: 1,
                max_cpu_jobs: 1,
                max_observations_per_collection: 1,
                max_sql_bytes: 10,
                max_batch_bytes: 1024,
                max_collection_duration: std::time::Duration::from_secs(1),
                query_text_policy: QueryTextPolicy::Collect,
            }),
        );
        assert!(matches!(
            pipeline.collect_once().await,
            Err(CollectionError::QueryTooLarge {
                actual: 11,
                limit: 10,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn rejects_connector_rows_outside_the_discovered_scope() {
        struct WrongScope;
        #[async_trait]
        impl Connector for WrongScope {
            fn name(&self) -> &'static str {
                "wrong-scope"
            }
            async fn discover(&self) -> Result<DiscoveryReport, ConnectorError> {
                FixtureConnector.discover().await
            }
            async fn collect_queries(
                &self,
                request: CollectionRequest,
            ) -> Result<CollectionBatch, ConnectorError> {
                let mut batch = FixtureConnector.collect_queries(request).await?;
                batch.observations[0].scope.project_id = "another-project".into();
                Ok(batch)
            }
        }

        let pipeline = CollectionPipeline::new(
            Arc::new(WrongScope),
            Arc::new(InMemoryTelemetryRepository::default()),
        );
        assert!(matches!(
            pipeline.collect_once().await,
            Err(CollectionError::ScopeMismatch { .. })
        ));
    }
}
