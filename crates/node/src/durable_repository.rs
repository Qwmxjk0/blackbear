use async_trait::async_trait;
use blackbear_core_domain::{
    CustomMonitorRun, DatabaseSession, MonitoringSample, QueryCollectionEvidence, QueryObservation,
};
use blackbear_outbox::{
    DurableOutbox, NewOutboxBatch, OutboxBatch, OutboxError, OutboxReservation,
};
use blackbear_telemetry_store::{
    CollectionAdmissionPermit, QueryFilter, StoreError, TelemetryRepository, TopQueryProjection,
};
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const OUTBOX_SOURCE: &str = "telemetry/clickhouse";
const LEASE_DURATION_MS: u64 = 30_000;
const MAX_REPLAY_PER_PASS: usize = 1_000;

/// Makes telemetry writes durable before the remote repository is contacted.
/// A remote outage therefore degrades freshness without losing accepted batches.
pub struct DurableTelemetryRepository {
    primary: Arc<dyn TelemetryRepository>,
    outbox: Arc<DurableOutbox>,
    prepared: AtomicBool,
    integrity_blocked: AtomicBool,
    replay_gate: tokio::sync::Mutex<()>,
    readiness_probe: tokio::sync::Mutex<()>,
    readiness_cache: std::sync::Mutex<Option<(std::time::Instant, bool)>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum TelemetryBatch {
    Queries(Vec<QueryObservation>),
    QueryCollection {
        evidence: Box<QueryCollectionEvidence>,
        observations: Vec<QueryObservation>,
    },
    Monitoring(Vec<MonitoringSample>),
    Sessions(Vec<DatabaseSession>),
    CustomMonitorRun(Box<CustomMonitorRun>),
}

impl DurableTelemetryRepository {
    pub fn new(primary: Arc<dyn TelemetryRepository>, outbox: Arc<DurableOutbox>) -> Self {
        Self {
            primary,
            outbox,
            prepared: AtomicBool::new(false),
            integrity_blocked: AtomicBool::new(false),
            replay_gate: tokio::sync::Mutex::new(()),
            readiness_probe: tokio::sync::Mutex::new(()),
            readiness_cache: std::sync::Mutex::new(None),
        }
    }

    /// Retries pending batches in creation order. Failed deliveries stay durable with bounded
    /// exponential backoff; callers can run this at startup and before collection cycles.
    pub async fn replay_ready(&self) -> Result<usize, StoreError> {
        // A lease cannot be stolen while its writer is still active, even if the sink is slow.
        let Ok(_replay_guard) = self.replay_gate.try_lock() else {
            return Ok(0);
        };
        // Local verification must still run when the sink cannot prepare, and must be
        // able to restore expired/unknown state without putting filesystem work on HTTP.
        let outbox = Arc::clone(&self.outbox);
        blocking(move || outbox.stats()).await?;
        self.ensure_integrity().await?;
        if !self.prepared.load(Ordering::Acquire) {
            self.primary.prepare().await?;
            self.prepared.store(true, Ordering::Release);
        }
        let mut replayed = 0;
        for _ in 0..MAX_REPLAY_PER_PASS {
            let outbox = Arc::clone(&self.outbox);
            let now = now_ms();
            let leased = blocking(move || outbox.lease_next_ready(now, LEASE_DURATION_MS)).await?;
            let Some(batch) = leased else { break };
            match self.deliver_leased(&batch).await {
                Ok(()) => replayed += 1,
                Err(error) => {
                    self.prepared.store(false, Ordering::Release);
                    if self.integrity_blocked.load(Ordering::Acquire) {
                        return Err(error);
                    }
                    self.defer(&batch, &error).await?;
                    break;
                }
            }
        }
        Ok(replayed)
    }

    async fn accept(&self, batch: TelemetryBatch) -> Result<(), StoreError> {
        if let Err(error) = self.replay_ready().await {
            tracing::warn!(%error, "could not replay pending telemetry before accepting a new batch");
        }
        let encoded = serde_json::to_vec(&batch).map_err(|error| {
            StoreError::Unavailable(format!("cannot encode telemetry outbox batch: {error}"))
        })?;
        let outbox = Arc::clone(&self.outbox);
        blocking(move || {
            outbox.enqueue(NewOutboxBatch {
                source: OUTBOX_SOURCE.into(),
                content_type: "application/vnd.blackbear.telemetry+json;v=3".into(),
                payload: encoded,
                available_at_unix_ms: now_ms(),
            })
        })
        .await?;

        // Delivery always goes through the ordered lease path. This prevents a newer batch from
        // overtaking an older failed collection and prevents concurrent replay from delivering
        // the same unleased batch.
        if let Err(error) = self.replay_ready().await {
            tracing::warn!(%error, "telemetry persisted to outbox; ordered remote delivery deferred");
        }
        Ok(())
    }

    async fn accept_reserved(
        &self,
        reservation: OutboxReservation,
        batch: TelemetryBatch,
    ) -> Result<(), StoreError> {
        let encoded = serde_json::to_vec(&batch).map_err(|error| {
            StoreError::Unavailable(format!("cannot encode telemetry outbox batch: {error}"))
        })?;
        blocking(move || {
            reservation.enqueue(NewOutboxBatch {
                source: OUTBOX_SOURCE.into(),
                content_type: "application/vnd.blackbear.telemetry+json;v=3".into(),
                payload: encoded,
                available_at_unix_ms: now_ms(),
            })
        })
        .await?;
        if let Err(error) = self.replay_ready().await {
            tracing::warn!(%error, "telemetry persisted to outbox; ordered remote delivery deferred");
        }
        Ok(())
    }

    async fn deliver_leased(&self, batch: &OutboxBatch) -> Result<(), StoreError> {
        let decoded = serde_json::from_slice::<TelemetryBatch>(&batch.payload);
        let version_supported = matches!(
            batch.content_type.as_str(),
            "application/vnd.blackbear.telemetry+json;v=1"
                | "application/vnd.blackbear.telemetry+json;v=2"
                | "application/vnd.blackbear.telemetry+json;v=3"
        );
        let valid = version_supported
            && decoded.as_ref().is_ok_and(|payload| match payload {
                TelemetryBatch::CustomMonitorRun(run) => run.validate().is_ok(),
                _ => true,
            });
        if !valid {
            self.integrity_blocked.store(true, Ordering::Release);
            let outbox = Arc::clone(&self.outbox);
            let id = batch.id.clone();
            blocking(move || outbox.quarantine_batch(&id)).await?;
            return Err(StoreError::Unavailable(
                "telemetry integrity failure; retained batch requires operator recovery".into(),
            ));
        }
        let payload =
            decoded.map_err(|_| StoreError::Unavailable("invalid telemetry payload".into()))?;
        match payload {
            TelemetryBatch::Queries(rows) => self.primary.insert_queries(rows).await?,
            TelemetryBatch::QueryCollection {
                evidence,
                observations,
            } => {
                self.primary
                    .insert_query_collection(*evidence, observations)
                    .await?
            }
            TelemetryBatch::Monitoring(rows) => self.primary.insert_monitoring(rows).await?,
            TelemetryBatch::Sessions(rows) => self.primary.replace_sessions(rows).await?,
            TelemetryBatch::CustomMonitorRun(run) => {
                self.primary.insert_custom_monitor_run(*run).await?
            }
        }
        let outbox = Arc::clone(&self.outbox);
        let id = batch.id.clone();
        blocking(move || outbox.ack(&id)).await
    }

    async fn ensure_integrity(&self) -> Result<(), StoreError> {
        if self.integrity_blocked.load(Ordering::Acquire) || !self.outbox.integrity_is_healthy() {
            return Err(StoreError::Unavailable(
                "telemetry integrity is unverified or blocked; inspect outbox health".into(),
            ));
        }
        Ok(())
    }

    async fn defer(&self, batch: &OutboxBatch, error: &StoreError) -> Result<(), StoreError> {
        let retry_at = now_ms().saturating_add(retry_delay_ms(batch.attempts));
        let outbox = Arc::clone(&self.outbox);
        let id = batch.id.clone();
        let _ = error;
        let message = "telemetry destination unavailable; retry deferred";
        blocking(move || outbox.record_failure(&id, retry_at, message))
            .await
            .map(|_| ())
    }
}

#[async_trait]
impl TelemetryRepository for DurableTelemetryRepository {
    async fn reserve_collection(
        &self,
        max_encoded_bytes: usize,
    ) -> Result<CollectionAdmissionPermit, StoreError> {
        if let Err(error) = self.replay_ready().await {
            tracing::warn!(%error, "could not replay pending telemetry before reserving collection capacity");
        }
        self.ensure_integrity().await?;
        let outbox = Arc::clone(&self.outbox);
        let reservation = blocking(move || outbox.reserve_payload(max_encoded_bytes)).await?;
        Ok(Box::new(reservation))
    }

    async fn insert_queries(&self, observations: Vec<QueryObservation>) -> Result<(), StoreError> {
        self.accept(TelemetryBatch::Queries(observations)).await
    }

    async fn insert_query_collection_evidence(
        &self,
        evidence: QueryCollectionEvidence,
    ) -> Result<(), StoreError> {
        self.accept(TelemetryBatch::QueryCollection {
            evidence: Box::new(evidence),
            observations: Vec::new(),
        })
        .await
    }

    async fn insert_query_collection(
        &self,
        evidence: QueryCollectionEvidence,
        observations: Vec<QueryObservation>,
    ) -> Result<(), StoreError> {
        self.accept(TelemetryBatch::QueryCollection {
            evidence: Box::new(evidence),
            observations,
        })
        .await
    }

    async fn insert_query_collection_with_admission(
        &self,
        admission: CollectionAdmissionPermit,
        evidence: QueryCollectionEvidence,
        observations: Vec<QueryObservation>,
    ) -> Result<(), StoreError> {
        let reservation = admission
            .into_any()
            .downcast::<OutboxReservation>()
            .map_err(|_| {
                StoreError::Unavailable("invalid durable collection admission permit".into())
            })?;
        self.accept_reserved(
            *reservation,
            TelemetryBatch::QueryCollection {
                evidence: Box::new(evidence),
                observations,
            },
        )
        .await
    }

    async fn query_collection_evidence(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryCollectionEvidence>, StoreError> {
        self.ensure_integrity().await?;
        self.primary.query_collection_evidence(filter, limit).await
    }

    async fn insert_monitoring(&self, samples: Vec<MonitoringSample>) -> Result<(), StoreError> {
        self.accept(TelemetryBatch::Monitoring(samples)).await
    }

    async fn replace_sessions(&self, sessions: Vec<DatabaseSession>) -> Result<(), StoreError> {
        self.accept(TelemetryBatch::Sessions(sessions)).await
    }

    async fn insert_custom_monitor_run(&self, run: CustomMonitorRun) -> Result<(), StoreError> {
        self.accept(TelemetryBatch::CustomMonitorRun(Box::new(run)))
            .await
    }

    async fn insert_custom_monitor_run_with_admission(
        &self,
        admission: CollectionAdmissionPermit,
        run: CustomMonitorRun,
    ) -> Result<(), StoreError> {
        let reservation = admission
            .into_any()
            .downcast::<OutboxReservation>()
            .map_err(|_| {
                StoreError::Unavailable("invalid durable collection admission permit".into())
            })?;
        self.accept_reserved(
            *reservation,
            TelemetryBatch::CustomMonitorRun(Box::new(run)),
        )
        .await
    }

    async fn custom_monitor_runs(
        &self,
        filter: &QueryFilter,
        monitor_id: &str,
        before: Option<chrono::DateTime<chrono::Utc>>,
        limit: usize,
    ) -> Result<Vec<CustomMonitorRun>, StoreError> {
        self.ensure_integrity().await?;
        self.primary
            .custom_monitor_runs(filter, monitor_id, before, limit)
            .await
    }

    async fn top_queries(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<QueryObservation>, StoreError> {
        self.ensure_integrity().await?;
        self.primary.top_queries(filter, limit).await
    }

    async fn top_query_projection(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<TopQueryProjection, StoreError> {
        self.ensure_integrity().await?;
        self.primary.top_query_projection(filter, limit).await
    }

    async fn database_scopes(
        &self,
        filter: &QueryFilter,
    ) -> Result<Vec<blackbear_core_domain::DatabaseScope>, StoreError> {
        self.ensure_integrity().await?;
        self.primary.database_scopes(filter).await
    }

    async fn monitoring_samples(
        &self,
        filter: &QueryFilter,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<MonitoringSample>, StoreError> {
        self.ensure_integrity().await?;
        self.primary.monitoring_samples(filter, since, limit).await
    }

    async fn active_sessions(
        &self,
        filter: &QueryFilter,
        limit: usize,
    ) -> Result<Vec<DatabaseSession>, StoreError> {
        self.ensure_integrity().await?;
        self.primary.active_sessions(filter, limit).await
    }

    async fn is_ready(&self) -> bool {
        if self.ensure_integrity().await.is_err() {
            return false;
        }
        if let Some((checked, ready)) = *self
            .readiness_cache
            .lock()
            .expect("readiness cache poisoned")
        {
            if checked.elapsed() < std::time::Duration::from_secs(1) {
                return ready;
            }
        }
        let Ok(_probe) = self.readiness_probe.try_lock() else {
            return false;
        };
        let ready =
            tokio::time::timeout(std::time::Duration::from_secs(2), self.primary.is_ready())
                .await
                .unwrap_or(false);
        *self
            .readiness_cache
            .lock()
            .expect("readiness cache poisoned") = Some((std::time::Instant::now(), ready));
        ready && self.ensure_integrity().await.is_ok()
    }
}

async fn blocking<T, F>(operation: F) -> Result<T, StoreError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, OutboxError> + Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|_| StoreError::Unavailable("outbox operation was interrupted".into()))?
        .map_err(|error| StoreError::Unavailable(error.to_string()))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn retry_delay_ms(attempts: u32) -> u64 {
    let exponent = attempts.min(10);
    1_000_u64
        .saturating_mul(1_u64 << exponent)
        .min(15 * 60 * 1_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use blackbear_core_domain::{
        CancellationState, CustomMonitorMeasurement, CustomMonitorRunKind, CustomMonitorTemplate,
        DatabaseEngine, DatabaseScope, EvidenceAvailability, EvidenceCoverage, MetricTemporality,
        QuerySeriesIdentity, StatusBucketMeasurement, ThresholdState,
    };
    use blackbear_outbox::OutboxConfig;
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
        time::{SystemTime, UNIX_EPOCH},
    };

    struct ControlledRepository {
        online: AtomicBool,
        readiness_calls: AtomicU64,
        readiness_hold: AtomicBool,
        readiness_release: tokio::sync::Notify,
        received: Mutex<Vec<QueryObservation>>,
        received_evidence: Mutex<Vec<QueryCollectionEvidence>>,
        received_custom_monitor_runs: Mutex<Vec<CustomMonitorRun>>,
    }

    #[async_trait]
    impl TelemetryRepository for ControlledRepository {
        async fn prepare(&self) -> Result<(), StoreError> {
            if self.online.load(Ordering::Relaxed) {
                Ok(())
            } else {
                Err(StoreError::Unavailable("offline".into()))
            }
        }

        async fn insert_queries(&self, rows: Vec<QueryObservation>) -> Result<(), StoreError> {
            if !self.online.load(Ordering::Relaxed) {
                return Err(StoreError::Unavailable("offline".into()));
            }
            self.received.lock().expect("test mutex").extend(rows);
            Ok(())
        }

        async fn insert_query_collection_evidence(
            &self,
            evidence: QueryCollectionEvidence,
        ) -> Result<(), StoreError> {
            if !self.online.load(Ordering::Relaxed) {
                return Err(StoreError::Unavailable("offline".into()));
            }
            self.received_evidence
                .lock()
                .expect("test mutex")
                .push(evidence);
            Ok(())
        }

        async fn insert_custom_monitor_run(&self, run: CustomMonitorRun) -> Result<(), StoreError> {
            if !self.online.load(Ordering::Relaxed) {
                return Err(StoreError::Unavailable("offline".into()));
            }
            let mut received = self
                .received_custom_monitor_runs
                .lock()
                .expect("test mutex");
            if !received
                .iter()
                .any(|existing| existing.run_id == run.run_id)
            {
                received.push(run);
            }
            Ok(())
        }

        async fn query_collection_evidence(
            &self,
            _filter: &QueryFilter,
            _limit: usize,
        ) -> Result<Vec<QueryCollectionEvidence>, StoreError> {
            Ok(Vec::new())
        }

        async fn insert_monitoring(&self, _rows: Vec<MonitoringSample>) -> Result<(), StoreError> {
            Ok(())
        }
        async fn replace_sessions(&self, _rows: Vec<DatabaseSession>) -> Result<(), StoreError> {
            Ok(())
        }
        async fn top_queries(
            &self,
            _filter: &QueryFilter,
            _limit: usize,
        ) -> Result<Vec<QueryObservation>, StoreError> {
            Ok(Vec::new())
        }
        async fn database_scopes(
            &self,
            _filter: &QueryFilter,
        ) -> Result<Vec<blackbear_core_domain::DatabaseScope>, StoreError> {
            Ok(Vec::new())
        }
        async fn monitoring_samples(
            &self,
            _filter: &QueryFilter,
            _since: chrono::DateTime<chrono::Utc>,
            _limit: usize,
        ) -> Result<Vec<MonitoringSample>, StoreError> {
            Ok(Vec::new())
        }
        async fn active_sessions(
            &self,
            _filter: &QueryFilter,
            _limit: usize,
        ) -> Result<Vec<DatabaseSession>, StoreError> {
            Ok(Vec::new())
        }
        async fn is_ready(&self) -> bool {
            self.readiness_calls.fetch_add(1, Ordering::Relaxed);
            if self.readiness_hold.load(Ordering::Relaxed) {
                self.readiness_release.notified().await;
            }
            self.online.load(Ordering::Relaxed)
        }
    }

    fn observation() -> QueryObservation {
        QueryObservation {
            observation_id: "outbox-test".into(),
            collection_id: None,
            observed_at: chrono::Utc::now(),
            window_start: None,
            scope: DatabaseScope {
                project_id: "test-project".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "test-instance".into(),
                database_name: "postgres".into(),
            },
            series: QuerySeriesIdentity {
                source: "fixture".into(),
                native_query_id: "outbox-test".into(),
                native_statement_id: None,
                native_user_id: None,
                native_database_id: None,
            },
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            fingerprint: "fingerprint".into(),
            normalized_sql: "select ?".into(),
            calls: 1,
            total_duration_ms: 1.0,
            rows: 1,
        }
    }

    fn collection_evidence() -> QueryCollectionEvidence {
        let observation = observation();
        QueryCollectionEvidence {
            collection_id: "collection-test".into(),
            collected_at: observation.observed_at,
            scope: observation.scope,
            connector: "fixture".into(),
            engine_version: "fixture".into(),
            engine_variant: None,
            engine_edition: None,
            support_state: "supported".into(),
            discovery_schema_version: 1,
            capabilities: Vec::new(),
            source_epoch: None,
            temporality: MetricTemporality::Delta,
            availability: blackbear_core_domain::EvidenceAvailability::Available,
            coverage: blackbear_core_domain::EvidenceCoverage::Complete,
            reason_code: None,
            observation_count: 1,
        }
    }

    fn custom_monitor_run() -> CustomMonitorRun {
        let completed_at = chrono::DateTime::from_timestamp(1_800_000_000, 0)
            .expect("fixture timestamp should be valid");
        CustomMonitorRun {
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
            scope: observation().scope,
            template: CustomMonitorTemplate::WindowedCount,
            count: Some(0),
            measurement: None,
            availability: EvidenceAvailability::Available,
            coverage: EvidenceCoverage::Complete,
            reason_code: None,
            threshold_state: ThresholdState::NotConfigured,
            database_operation_duration_ms: Some(2),
            encoded_batch_bytes: None,
            missed_intervals: 0,
            source_epoch: Some("1:2:3:1184:4".into()),
            cancellation_state: CancellationState::NotRequired,
        }
    }

    fn test_directory() -> std::path::PathBuf {
        static NEXT_TEST_DIRECTORY: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "blackbear-durable-repository-{}-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos(),
            NEXT_TEST_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn retry_delay_is_bounded() {
        assert_eq!(retry_delay_ms(0), 1_000);
        assert_eq!(retry_delay_ms(1), 2_000);
        assert_eq!(retry_delay_ms(20), 15 * 60 * 1_000);
    }

    #[tokio::test]
    async fn poison_blocks_all_scopes_and_admission_across_restart_without_losing_bytes() {
        let mut invalid_run = custom_monitor_run();
        invalid_run.schema_version = 255;
        for (payload, content_type) in [
            (
                b"invalid typed data".to_vec(),
                "application/vnd.blackbear.telemetry+json;v=3",
            ),
            (
                serde_json::to_vec(&TelemetryBatch::Queries(vec![])).unwrap(),
                "application/vnd.blackbear.telemetry+json;v=999",
            ),
            (
                serde_json::to_vec(&TelemetryBatch::CustomMonitorRun(Box::new(invalid_run)))
                    .unwrap(),
                "application/vnd.blackbear.telemetry+json;v=3",
            ),
        ] {
            let directory = test_directory();
            let outbox =
                Arc::new(DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).unwrap());
            let primary =
                Arc::new(blackbear_telemetry_store::InMemoryTelemetryRepository::default());
            outbox
                .enqueue(NewOutboxBatch {
                    source: OUTBOX_SOURCE.into(),
                    content_type: content_type.into(),
                    payload,
                    available_at_unix_ms: 0,
                })
                .unwrap();
            let repository = DurableTelemetryRepository::new(primary.clone(), outbox.clone());
            assert!(repository.replay_ready().await.is_err());
            assert!(!repository.is_ready().await);
            assert!(repository.reserve_collection(100).await.is_err());
            let retained = outbox.stats().unwrap();
            assert_eq!(retained.quarantined_batches, 1);
            assert!(retained.quarantined_bytes > 0);
            drop(repository);
            drop(outbox);
            let reopened =
                Arc::new(DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).unwrap());
            let restarted = DurableTelemetryRepository::new(primary, reopened);
            assert!(!restarted.is_ready().await);
            assert!(
                restarted
                    .top_queries(&QueryFilter::default(), 10)
                    .await
                    .is_err()
            );
            assert!(restarted.reserve_collection(100).await.is_err());
            assert!(restarted.replay_ready().await.is_err());
            std::fs::remove_dir_all(directory).unwrap();
        }
    }

    #[tokio::test]
    async fn concurrent_readiness_is_bounded_and_quarantine_overrides_cached_success() {
        let directory = test_directory();
        let outbox =
            Arc::new(DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).unwrap());
        let primary = Arc::new(ControlledRepository {
            online: AtomicBool::new(true),
            readiness_calls: AtomicU64::new(0),
            readiness_hold: AtomicBool::new(true),
            readiness_release: tokio::sync::Notify::new(),
            received: Mutex::new(Vec::new()),
            received_evidence: Mutex::new(Vec::new()),
            received_custom_monitor_runs: Mutex::new(Vec::new()),
        });
        let repository = Arc::new(DurableTelemetryRepository::new(
            primary.clone(),
            outbox.clone(),
        ));
        let first = repository.clone();
        let probe = tokio::spawn(async move { first.is_ready().await });
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while primary.readiness_calls.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..256 {
            let repository = repository.clone();
            callers.spawn(async move { repository.is_ready().await });
        }
        while let Some(result) = callers.join_next().await {
            assert!(!result.unwrap());
        }
        assert_eq!(primary.readiness_calls.load(Ordering::Relaxed), 1);
        primary.readiness_hold.store(false, Ordering::Relaxed);
        primary.readiness_release.notify_one();
        assert!(probe.await.unwrap());
        assert!(repository.is_ready().await);
        assert_eq!(primary.readiness_calls.load(Ordering::Relaxed), 1);
        *repository.readiness_cache.lock().unwrap() = Some((
            std::time::Instant::now() - std::time::Duration::from_secs(2),
            true,
        ));
        primary.online.store(false, Ordering::Relaxed);
        assert!(
            !repository.is_ready().await,
            "expired success cannot hide a failed probe"
        );
        *repository.readiness_cache.lock().unwrap() = Some((std::time::Instant::now(), true));
        let batch = outbox
            .enqueue(NewOutboxBatch {
                source: "fixture".into(),
                content_type: "test".into(),
                payload: vec![],
                available_at_unix_ms: 0,
            })
            .unwrap();
        outbox.quarantine_batch(&batch.id).unwrap();
        assert!(
            !repository.is_ready().await,
            "integrity failure overrides cached success immediately"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn corruption_found_during_reservation_cannot_admit_collection() {
        let directory = test_directory();
        let outbox =
            Arc::new(DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).unwrap());
        let primary = Arc::new(blackbear_telemetry_store::InMemoryTelemetryRepository::default());
        let repository = DurableTelemetryRepository::new(primary, outbox.clone());
        let _replay_busy = repository.replay_gate.lock().await;
        std::fs::write(directory.join("broken.json"), b"broken").unwrap();
        assert!(repository.reserve_collection(100).await.is_err());
        assert_eq!(outbox.stats().unwrap().quarantined_batches, 1);
        assert!(!repository.is_ready().await);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn failed_local_reconciliation_overrides_cached_readiness_and_can_recover() {
        let directory = test_directory();
        let outbox =
            Arc::new(DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).unwrap());
        let primary = Arc::new(blackbear_telemetry_store::InMemoryTelemetryRepository::default());
        let repository = DurableTelemetryRepository::new(primary, outbox.clone());
        assert!(repository.is_ready().await);
        let moved = directory.with_extension("offline");
        std::fs::rename(&directory, &moved).unwrap();
        assert!(repository.replay_ready().await.is_err());
        for _ in 0..256 {
            assert!(!repository.is_ready().await);
            assert!(
                repository
                    .top_queries(&QueryFilter::default(), 10)
                    .await
                    .is_err()
            );
        }
        std::fs::rename(&moved, &directory).unwrap();
        repository.replay_ready().await.unwrap();
        assert!(repository.is_ready().await);
        assert!(
            repository
                .top_queries(&QueryFilter::default(), 10)
                .await
                .is_ok()
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn local_reconciliation_precedes_failed_sink_preparation() {
        let directory = test_directory();
        let outbox = Arc::new(
            DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).expect("outbox opens"),
        );
        let primary = Arc::new(ControlledRepository {
            online: AtomicBool::new(false),
            received: Mutex::new(Vec::new()),
            received_evidence: Mutex::new(Vec::new()),
            received_custom_monitor_runs: Mutex::new(Vec::new()),
            readiness_calls: AtomicU64::new(0),
            readiness_hold: AtomicBool::new(false),
            readiness_release: tokio::sync::Notify::new(),
        });
        let repository = DurableTelemetryRepository::new(primary.clone(), outbox.clone());

        repository
            .insert_queries(vec![observation()])
            .await
            .expect("an unavailable remote should be queued");
        assert_eq!(outbox.stats().expect("stats").pending_batches, 1);

        // Local corruption must be reconciled even if remote preparation fails.
        std::fs::write(directory.join("broken.json"), b"broken").unwrap();
        assert!(repository.replay_ready().await.is_err());
        assert!(!outbox.integrity_is_healthy());
        assert_eq!(outbox.stats().unwrap().quarantined_batches, 1);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn failed_delivery_replays_in_order_after_sink_recovery() {
        let directory = test_directory();
        let outbox =
            Arc::new(DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).unwrap());
        let primary = Arc::new(ControlledRepository {
            online: AtomicBool::new(false),
            received: Mutex::new(Vec::new()),
            received_evidence: Mutex::new(Vec::new()),
            received_custom_monitor_runs: Mutex::new(Vec::new()),
            readiness_calls: AtomicU64::new(0),
            readiness_hold: AtomicBool::new(false),
            readiness_release: tokio::sync::Notify::new(),
        });
        let repository = DurableTelemetryRepository::new(primary.clone(), outbox.clone());
        repository
            .insert_queries(vec![observation()])
            .await
            .unwrap();

        primary.online.store(true, Ordering::Relaxed);
        let payload = serde_json::to_vec(&TelemetryBatch::Queries(vec![observation()]))
            .expect("payload serializes");
        outbox
            .enqueue(NewOutboxBatch {
                source: OUTBOX_SOURCE.into(),
                content_type: "application/vnd.blackbear.telemetry+json;v=1".into(),
                payload,
                available_at_unix_ms: now_ms(),
            })
            .expect("ready batch queues");
        tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
        assert_eq!(repository.replay_ready().await.expect("replay"), 2);
        assert_eq!(primary.received.lock().expect("test mutex").len(), 2);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn collection_evidence_and_samples_replay_as_one_outbox_batch() {
        let directory = test_directory();
        let outbox = Arc::new(
            DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).expect("outbox opens"),
        );
        let primary = Arc::new(ControlledRepository {
            online: AtomicBool::new(false),
            received: Mutex::new(Vec::new()),
            received_evidence: Mutex::new(Vec::new()),
            received_custom_monitor_runs: Mutex::new(Vec::new()),
            readiness_calls: AtomicU64::new(0),
            readiness_hold: AtomicBool::new(false),
            readiness_release: tokio::sync::Notify::new(),
        });
        let repository = DurableTelemetryRepository::new(primary.clone(), outbox.clone());

        repository
            .insert_query_collection(collection_evidence(), vec![observation()])
            .await
            .expect("unavailable remote should retain the complete evidence batch");
        assert_eq!(outbox.stats().expect("stats").pending_batches, 1);

        primary.online.store(true, Ordering::Relaxed);
        let pending = outbox
            .lease_next_ready(u64::MAX, LEASE_DURATION_MS)
            .expect("lease succeeds")
            .expect("queued evidence batch");
        repository
            .deliver_leased(&pending)
            .await
            .expect("combined evidence should replay");
        assert_eq!(primary.received.lock().expect("test mutex").len(), 1);
        assert_eq!(
            primary.received_evidence.lock().expect("test mutex").len(),
            1
        );
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn custom_monitor_run_replays_idempotently_from_the_typed_outbox() {
        let directory = test_directory();
        let outbox = Arc::new(
            DurableOutbox::open(OutboxConfig::new(&directory, 1_000_000)).expect("outbox opens"),
        );
        let primary = Arc::new(ControlledRepository {
            online: AtomicBool::new(false),
            received: Mutex::new(Vec::new()),
            received_evidence: Mutex::new(Vec::new()),
            received_custom_monitor_runs: Mutex::new(Vec::new()),
            readiness_calls: AtomicU64::new(0),
            readiness_hold: AtomicBool::new(false),
            readiness_release: tokio::sync::Notify::new(),
        });
        let repository = DurableTelemetryRepository::new(primary.clone(), outbox.clone());

        let mut bounded_run = custom_monitor_run();
        bounded_run.monitor_id = "m".repeat(128);
        bounded_run.scope.project_id = "p".repeat(128);
        bounded_run.scope.environment = "e".repeat(64);
        bounded_run.scope.instance_id = "i".repeat(128);
        bounded_run.scope.database_name = "d".repeat(128);
        let encoded = serde_json::to_vec(&TelemetryBatch::CustomMonitorRun(Box::new(
            bounded_run.clone(),
        )))
        .expect("bounded run should serialize");
        assert!(encoded.len() < 64 * 1024);

        repository
            .insert_custom_monitor_run(bounded_run.clone())
            .await
            .expect("offline remote should queue the typed run");
        repository
            .insert_custom_monitor_run(bounded_run)
            .await
            .expect("a duplicate offline delivery should also remain durable");
        let mut sum_run = custom_monitor_run();
        sum_run.schema_version = 2;
        sum_run.run_id = "sum:monitor-b:1:1".into();
        sum_run.monitor_id = "monitor-b".into();
        sum_run.template = CustomMonitorTemplate::WindowedSum;
        sum_run.count = None;
        sum_run.measurement = Some(CustomMonitorMeasurement::WindowedSum {
            sum: Some("-25".into()),
            population_count: 2,
            unit: "cents".into(),
        });
        repository
            .insert_custom_monitor_run(sum_run.clone())
            .await
            .expect("schema-v2 sum should queue in the typed outbox");
        repository
            .insert_custom_monitor_run(sum_run)
            .await
            .expect("a duplicate schema-v2 sum should remain durable");
        let mut distribution_run = custom_monitor_run();
        distribution_run.schema_version = 3;
        distribution_run.run_id = "status:monitor-c:1:1".into();
        distribution_run.monitor_id = "monitor-c".into();
        distribution_run.template = CustomMonitorTemplate::WindowedStatusDistribution;
        distribution_run.count = None;
        distribution_run.measurement = Some(CustomMonitorMeasurement::WindowedStatusDistribution {
            total_count: 16,
            buckets: (0..16)
                .map(|index| StatusBucketMeasurement {
                    id: format!("bucket-{index}"),
                    count: 1,
                })
                .collect(),
            other_count: 0,
        });
        let encoded = serde_json::to_vec(&TelemetryBatch::CustomMonitorRun(Box::new(
            distribution_run.clone(),
        )))
        .expect("worst-case schema-v3 distribution should serialize");
        assert!(encoded.len() < 64 * 1024);
        repository
            .insert_custom_monitor_run(distribution_run.clone())
            .await
            .expect("schema-v3 distribution should queue in the typed outbox");
        repository
            .insert_custom_monitor_run(distribution_run)
            .await
            .expect("a duplicate schema-v3 distribution should remain durable");
        assert_eq!(outbox.stats().expect("stats").pending_batches, 6);
        primary.online.store(true, Ordering::Relaxed);
        for _ in 0..6 {
            let pending = outbox
                .lease_next_ready(u64::MAX, LEASE_DURATION_MS)
                .expect("lease succeeds")
                .expect("custom monitor batch should be queued");
            repository
                .deliver_leased(&pending)
                .await
                .expect("custom monitor run should replay");
        }
        assert_eq!(
            primary
                .received_custom_monitor_runs
                .lock()
                .expect("test mutex")
                .len(),
            3
        );
        let _ = std::fs::remove_dir_all(directory);
    }
}
