//! A small, synchronous, disk-backed outbox for telemetry batches.
//!
//! Producers enqueue bytes before attempting remote delivery. A consumer leases a ready batch,
//! acknowledges it after a durable remote write, or records a retry with a caller-supplied
//! backoff deadline. Files are written atomically and corrupt batch files are quarantined rather
//! than preventing replay of healthy work.

use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

const FORMAT_VERSION: u8 = 1;
const BATCH_EXTENSION: &str = "json";
static NEXT_BATCH_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static NEXT_RESERVATION_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboxConfig {
    /// Directory that holds pending batch files and the `corrupt/` quarantine directory.
    pub directory: PathBuf,
    /// Maximum aggregate on-disk size of pending batch files, in bytes.
    pub max_bytes: u64,
    /// Maximum aggregate count of pending, quarantined, temporary, and reserved files.
    pub max_files: usize,
}

impl OutboxConfig {
    #[must_use]
    pub fn new(directory: impl Into<PathBuf>, max_bytes: u64) -> Self {
        Self {
            directory: directory.into(),
            max_bytes,
            max_files: 100_000,
        }
    }

    #[must_use]
    pub fn with_max_files(mut self, max_files: usize) -> Self {
        self.max_files = max_files.max(1);
        self
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewOutboxBatch {
    /// A stable producer identifier, such as `collector/postgresql`.
    pub source: String,
    /// MIME-like descriptor, e.g. `application/json`.
    pub content_type: String,
    /// Opaque encoded payload. Outbox never logs or interprets this data.
    pub payload: Vec<u8>,
    /// Timestamp in Unix milliseconds when this item first becomes eligible for delivery.
    pub available_at_unix_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OutboxBatch {
    pub id: String,
    pub source: String,
    pub content_type: String,
    pub payload: Vec<u8>,
    pub created_at_unix_ms: u64,
    pub available_at_unix_ms: u64,
    pub lease_until_unix_ms: Option<u64>,
    pub attempts: u32,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OutboxStats {
    pub pending_batches: usize,
    pub pending_bytes: u64,
    pub quarantined_batches: usize,
    pub quarantined_bytes: u64,
    pub temporary_bytes: u64,
    pub temporary_files: usize,
}

impl OutboxStats {
    fn occupied_bytes(&self) -> u64 {
        self.pending_bytes
            .saturating_add(self.quarantined_bytes)
            .saturating_add(self.temporary_bytes)
    }

    fn occupied_files(&self) -> usize {
        self.pending_batches
            .saturating_add(self.quarantined_batches)
            .saturating_add(self.temporary_files)
    }
}

#[derive(Debug, Error)]
pub enum OutboxError {
    #[error("unable to access durable outbox: {0}")]
    Io(#[from] io::Error),
    #[error("unable to serialize durable outbox batch: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error(
        "outbox capacity exceeded: requested {requested_bytes} bytes, {available_bytes} bytes available"
    )]
    CapacityExceeded {
        requested_bytes: u64,
        available_bytes: u64,
    },
    #[error("outbox batch `{0}` was not found")]
    BatchNotFound(String),
    #[error("invalid outbox batch id")]
    InvalidBatchId,
    #[error("invalid or expired outbox capacity reservation")]
    InvalidReservation,
}

fn reserved_file_size(payload_bytes: usize) -> u64 {
    const ENVELOPE_RESERVE_BYTES: u64 = 4 * 1024;
    // serde_json represents Vec<u8> as a comma-separated numeric array. Four
    // bytes per input byte covers `255,`; the fixed reserve covers metadata.
    (payload_bytes as u64)
        .saturating_mul(4)
        .saturating_add(ENVELOPE_RESERVE_BYTES)
}

/// The outbox coordinates in-process writers. For multi-process deployments, place one Node
/// process behind each outbox directory; it intentionally does not attempt distributed locking.
pub struct DurableOutbox {
    config: OutboxConfig,
    operation_lock: Mutex<OutboxOperationState>,
}

#[derive(Default)]
struct OutboxOperationState {
    reservations: HashMap<u64, u64>,
}

#[derive(Clone)]
pub struct OutboxReservation {
    inner: Arc<OutboxReservationInner>,
}

struct OutboxReservationInner {
    outbox: Arc<DurableOutbox>,
    id: u64,
    active: AtomicBool,
}

impl OutboxReservation {
    pub fn enqueue(self, batch: NewOutboxBatch) -> Result<OutboxBatch, OutboxError> {
        let result = self.inner.outbox.enqueue_reserved(self.inner.id, batch);
        if result.is_ok() {
            self.inner.active.store(false, Ordering::Release);
        }
        result
    }
}

impl Drop for OutboxReservationInner {
    fn drop(&mut self) {
        if self.active.load(Ordering::Acquire) {
            self.outbox.release_reservation(self.id);
        }
    }
}

impl DurableOutbox {
    pub fn open(config: OutboxConfig) -> Result<Self, OutboxError> {
        fs::create_dir_all(config.directory.join("corrupt"))?;
        sync_directory(&config.directory)?;
        Ok(Self {
            config,
            operation_lock: Mutex::new(OutboxOperationState::default()),
        })
    }

    #[must_use]
    pub fn directory(&self) -> &Path {
        &self.config.directory
    }

    pub fn enqueue(&self, new_batch: NewOutboxBatch) -> Result<OutboxBatch, OutboxError> {
        let guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        let now = unix_ms();
        let batch = OutboxBatch {
            id: next_batch_id(now),
            source: new_batch.source,
            content_type: new_batch.content_type,
            payload: new_batch.payload,
            created_at_unix_ms: now,
            available_at_unix_ms: new_batch.available_at_unix_ms,
            lease_until_unix_ms: None,
            attempts: 0,
            last_error: None,
        };
        let encoded = serde_json::to_vec(&Envelope::new(batch.clone()))?;
        let stats = self.scan_and_quarantine()?;
        if stats
            .occupied_files()
            .saturating_add(guard.reservations.len())
            >= self.config.max_files
        {
            return Err(OutboxError::CapacityExceeded {
                requested_bytes: encoded.len() as u64,
                available_bytes: 0,
            });
        }
        let requested_bytes = encoded.len() as u64;
        let reserved_bytes = guard
            .reservations
            .values()
            .copied()
            .fold(0_u64, u64::saturating_add);
        let available_bytes = self
            .config
            .max_bytes
            .saturating_sub(stats.occupied_bytes())
            .saturating_sub(reserved_bytes);
        if requested_bytes > available_bytes {
            return Err(OutboxError::CapacityExceeded {
                requested_bytes,
                available_bytes,
            });
        }
        write_atomic(&self.batch_path(&batch.id), &encoded)?;
        Ok(batch)
    }

    /// Returns and leases one ready item. A lease expires automatically, allowing replay after
    /// an abrupt process death. Use `ack` only after the destination has durably accepted it.
    pub fn lease_next_ready(
        &self,
        now_unix_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<Option<OutboxBatch>, OutboxError> {
        let _guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        let mut candidates = self.read_pending_and_quarantine()?;
        candidates.sort_by(|left, right| {
            (left.created_at_unix_ms, batch_sequence(&left.id), &left.id).cmp(&(
                right.created_at_unix_ms,
                batch_sequence(&right.id),
                &right.id,
            ))
        });
        let Some(mut batch) = candidates.into_iter().next() else {
            return Ok(None);
        };
        if batch.available_at_unix_ms > now_unix_ms
            || batch
                .lease_until_unix_ms
                .is_some_and(|until| until > now_unix_ms)
        {
            return Ok(None);
        }
        batch.lease_until_unix_ms = Some(now_unix_ms.saturating_add(lease_duration_ms));
        self.write_batch(&batch)?;
        Ok(Some(batch))
    }

    /// Marks a leased item retryable. Backoff policy belongs to the caller, so different sinks
    /// can use different retry budgets. Error messages are truncated to keep disk usage bounded.
    pub fn record_failure(
        &self,
        batch_id: &str,
        next_retry_at_unix_ms: u64,
        error: impl AsRef<str>,
    ) -> Result<OutboxBatch, OutboxError> {
        let _guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        let mut batch = self
            .read_batch(batch_id)?
            .ok_or_else(|| OutboxError::BatchNotFound(batch_id.into()))?;
        batch.attempts = batch.attempts.saturating_add(1);
        batch.available_at_unix_ms = next_retry_at_unix_ms;
        batch.lease_until_unix_ms = None;
        batch.last_error = Some(truncate_error(error.as_ref()));
        self.write_batch(&batch)?;
        Ok(batch)
    }

    pub fn ack(&self, batch_id: &str) -> Result<(), OutboxError> {
        let _guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        validate_id(batch_id)?;
        let path = self.batch_path(batch_id);
        if !path.exists() {
            return Err(OutboxError::BatchNotFound(batch_id.into()));
        }
        fs::remove_file(path)?;
        sync_directory(&self.config.directory)?;
        Ok(())
    }

    /// Inspects all pending batch files. Invalid files are moved into `corrupt/` and counted;
    /// healthy batches remain available for replay.
    pub fn stats(&self) -> Result<OutboxStats, OutboxError> {
        let _guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        self.scan_and_quarantine()
    }

    /// Atomically reserves the worst-case JSON-on-disk size before collection.
    /// The permit releases its reservation on drop and consumes it on enqueue.
    pub fn reserve_payload(
        self: &std::sync::Arc<Self>,
        payload_bytes: usize,
    ) -> Result<OutboxReservation, OutboxError> {
        let mut guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        let stats = self.scan_and_quarantine()?;
        let required = reserved_file_size(payload_bytes);
        if stats
            .occupied_files()
            .saturating_add(guard.reservations.len())
            >= self.config.max_files
        {
            return Err(OutboxError::CapacityExceeded {
                requested_bytes: required,
                available_bytes: 0,
            });
        }
        let already_reserved = guard
            .reservations
            .values()
            .copied()
            .fold(0_u64, u64::saturating_add);
        let available = self
            .config
            .max_bytes
            .saturating_sub(stats.occupied_bytes())
            .saturating_sub(already_reserved);
        if required > available {
            return Err(OutboxError::CapacityExceeded {
                requested_bytes: required,
                available_bytes: available,
            });
        }
        let id = NEXT_RESERVATION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        guard.reservations.insert(id, required);
        Ok(OutboxReservation {
            inner: Arc::new(OutboxReservationInner {
                outbox: Arc::clone(self),
                id,
                active: AtomicBool::new(true),
            }),
        })
    }

    fn enqueue_reserved(
        &self,
        reservation_id: u64,
        new_batch: NewOutboxBatch,
    ) -> Result<OutboxBatch, OutboxError> {
        let mut guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        let own_reservation = guard
            .reservations
            .get(&reservation_id)
            .copied()
            .ok_or(OutboxError::InvalidReservation)?;
        let now = unix_ms();
        let batch = OutboxBatch {
            id: next_batch_id(now),
            source: new_batch.source,
            content_type: new_batch.content_type,
            payload: new_batch.payload,
            created_at_unix_ms: now,
            available_at_unix_ms: new_batch.available_at_unix_ms,
            lease_until_unix_ms: None,
            attempts: 0,
            last_error: None,
        };
        let encoded = serde_json::to_vec(&Envelope::new(batch.clone()))?;
        if encoded.len() as u64 > own_reservation {
            return Err(OutboxError::CapacityExceeded {
                requested_bytes: encoded.len() as u64,
                available_bytes: own_reservation,
            });
        }
        let stats = self.scan_and_quarantine()?;
        if stats
            .occupied_files()
            .saturating_add(guard.reservations.len())
            > self.config.max_files
        {
            return Err(OutboxError::CapacityExceeded {
                requested_bytes: encoded.len() as u64,
                available_bytes: 0,
            });
        }
        let other_reserved = guard
            .reservations
            .values()
            .copied()
            .fold(0_u64, u64::saturating_add)
            .saturating_sub(own_reservation);
        let available = self
            .config
            .max_bytes
            .saturating_sub(stats.occupied_bytes())
            .saturating_sub(other_reserved);
        if encoded.len() as u64 > available {
            return Err(OutboxError::CapacityExceeded {
                requested_bytes: encoded.len() as u64,
                available_bytes: available,
            });
        }
        write_atomic(&self.batch_path(&batch.id), &encoded)?;
        guard.reservations.remove(&reservation_id);
        Ok(batch)
    }

    fn release_reservation(&self, reservation_id: u64) {
        if let Ok(mut guard) = self.operation_lock.lock() {
            guard.reservations.remove(&reservation_id);
        }
    }

    fn scan_and_quarantine(&self) -> Result<OutboxStats, OutboxError> {
        let pending = self.read_pending_and_quarantine()?;
        let pending_bytes = pending.iter().try_fold(0_u64, |total, batch| {
            let bytes = self.batch_path(&batch.id).metadata()?.len();
            Ok::<_, io::Error>(total.saturating_add(bytes))
        })?;
        let root_bytes = regular_file_bytes(&self.config.directory)?;
        let root_files = regular_file_count(&self.config.directory)?;
        let corrupt_directory = self.config.directory.join("corrupt");
        let quarantined_bytes = regular_file_bytes(&corrupt_directory)?;
        let quarantined_files = regular_file_count(&corrupt_directory)?;
        Ok(OutboxStats {
            pending_batches: pending.len(),
            pending_bytes,
            quarantined_batches: quarantined_files,
            quarantined_bytes,
            temporary_bytes: root_bytes.saturating_sub(pending_bytes),
            temporary_files: root_files.saturating_sub(pending.len()),
        })
    }

    fn read_pending_and_quarantine(&self) -> Result<Vec<OutboxBatch>, OutboxError> {
        let mut batches = Vec::new();
        for entry in fs::read_dir(&self.config.directory)? {
            let entry = entry?;
            let path = entry.path();
            if !is_batch_file(&path) {
                continue;
            }
            match read_envelope(&path) {
                Ok(envelope) if batch_filename_matches(&path, &envelope.batch.id) => {
                    batches.push(envelope.batch)
                }
                Err(_) => self.quarantine(&path)?,
                Ok(_) => self.quarantine(&path)?,
            }
        }
        Ok(batches)
    }

    fn quarantine(&self, path: &Path) -> Result<(), OutboxError> {
        let file_name = path.file_name().ok_or(OutboxError::InvalidBatchId)?;
        let target = self.config.directory.join("corrupt").join(format!(
            "{}.{}",
            unix_ms(),
            file_name.to_string_lossy()
        ));
        fs::rename(path, target)?;
        sync_directory(&self.config.directory)?;
        Ok(())
    }

    fn read_batch(&self, batch_id: &str) -> Result<Option<OutboxBatch>, OutboxError> {
        validate_id(batch_id)?;
        let path = self.batch_path(batch_id);
        if !path.exists() {
            return Ok(None);
        }
        match read_envelope(&path) {
            Ok(envelope) if envelope.batch.id == batch_id => Ok(Some(envelope.batch)),
            Err(_) => {
                self.quarantine(&path)?;
                Ok(None)
            }
            Ok(_) => {
                self.quarantine(&path)?;
                Ok(None)
            }
        }
    }

    fn write_batch(&self, batch: &OutboxBatch) -> Result<(), OutboxError> {
        let encoded = serde_json::to_vec(&Envelope::new(batch.clone()))?;
        write_atomic(&self.batch_path(&batch.id), &encoded)?;
        Ok(())
    }

    fn batch_path(&self, batch_id: &str) -> PathBuf {
        self.config
            .directory
            .join(format!("{batch_id}.{BATCH_EXTENSION}"))
    }
}

#[derive(Serialize, Deserialize)]
struct Envelope {
    format_version: u8,
    batch: OutboxBatch,
}
impl Envelope {
    fn new(batch: OutboxBatch) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            batch,
        }
    }
}

fn read_envelope(path: &Path) -> Result<Envelope, OutboxError> {
    let bytes = fs::read(path)?;
    let envelope: Envelope = serde_json::from_slice(&bytes)?;
    if envelope.format_version != FORMAT_VERSION || !is_valid_id(&envelope.batch.id) {
        return Err(OutboxError::InvalidBatchId);
    }
    Ok(envelope)
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), OutboxError> {
    let parent = path.parent().ok_or(OutboxError::InvalidBatchId)?;
    let temp_path = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name().unwrap_or_default().to_string_lossy(),
        NEXT_BATCH_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp_path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temp_path, path)?;
    sync_directory(parent)?;
    Ok(())
}

fn sync_directory(directory: &Path) -> Result<(), OutboxError> {
    File::open(directory)?.sync_all()?;
    Ok(())
}
fn regular_file_bytes(directory: &Path) -> Result<u64, OutboxError> {
    fs::read_dir(directory)?.try_fold(0_u64, |total, entry| {
        let entry = entry?;
        let metadata = entry.metadata()?;
        Ok(if metadata.is_file() {
            total.saturating_add(metadata.len())
        } else {
            total
        })
    })
}
fn regular_file_count(directory: &Path) -> Result<usize, OutboxError> {
    fs::read_dir(directory)?.try_fold(0_usize, |total, entry| {
        let entry = entry?;
        Ok(if entry.metadata()?.is_file() {
            total.saturating_add(1)
        } else {
            total
        })
    })
}
fn is_batch_file(path: &Path) -> bool {
    path.extension()
        .is_some_and(|extension| extension == BATCH_EXTENSION)
}
fn batch_filename_matches(path: &Path, batch_id: &str) -> bool {
    path.file_stem()
        .is_some_and(|stem| stem == std::ffi::OsStr::new(batch_id))
}
fn is_valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}
fn validate_id(id: &str) -> Result<(), OutboxError> {
    if is_valid_id(id) {
        Ok(())
    } else {
        Err(OutboxError::InvalidBatchId)
    }
}
fn next_batch_id(now: u64) -> String {
    format!(
        "{now}-{}-{}",
        std::process::id(),
        NEXT_BATCH_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}
fn batch_sequence(id: &str) -> u64 {
    id.rsplit('-')
        .next()
        .and_then(|value| value.parse().ok())
        .unwrap_or(u64::MAX)
}
fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
fn truncate_error(error: &str) -> String {
    error.chars().take(1_024).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT_TEST_DIRECTORY: AtomicUsize = AtomicUsize::new(0);

    struct TestDirectory(PathBuf);
    impl TestDirectory {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "blackbear-outbox-test-{}-{}",
                std::process::id(),
                NEXT_TEST_DIRECTORY.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&path).expect("create test directory");
            Self(path)
        }
    }
    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn open(max_bytes: u64) -> (TestDirectory, DurableOutbox) {
        let directory = TestDirectory::new();
        let outbox =
            DurableOutbox::open(OutboxConfig::new(&directory.0, max_bytes)).expect("open outbox");
        (directory, outbox)
    }
    fn batch(payload: &[u8]) -> NewOutboxBatch {
        NewOutboxBatch {
            source: "collector/postgresql".into(),
            content_type: "application/json".into(),
            payload: payload.into(),
            available_at_unix_ms: 0,
        }
    }

    #[test]
    fn persists_across_reopen_and_acknowledges() {
        let (directory, outbox) = open(1_000_000);
        let queued = outbox.enqueue(batch(b"one")).expect("enqueue");
        drop(outbox);
        let reopened =
            DurableOutbox::open(OutboxConfig::new(&directory.0, 1_000_000)).expect("reopen");
        let leased = reopened
            .lease_next_ready(1, 100)
            .expect("lease")
            .expect("item");
        assert_eq!(leased.id, queued.id);
        reopened.ack(&leased.id).expect("ack");
        assert_eq!(reopened.stats().expect("stats").pending_batches, 0);
    }

    #[test]
    fn retry_metadata_and_expired_leases_allow_replay() {
        let (_directory, outbox) = open(1_000_000);
        let queued = outbox.enqueue(batch(b"two")).expect("enqueue");
        let leased = outbox
            .lease_next_ready(10, 100)
            .expect("lease")
            .expect("item");
        assert_eq!(leased.id, queued.id);
        assert!(outbox.lease_next_ready(11, 100).expect("lease").is_none());
        let failed = outbox
            .record_failure(&queued.id, 50, "destination unavailable")
            .expect("failure");
        assert_eq!(failed.attempts, 1);
        assert_eq!(
            failed.last_error.as_deref(),
            Some("destination unavailable")
        );
        assert!(outbox.lease_next_ready(49, 100).expect("lease").is_none());
        assert_eq!(
            outbox
                .lease_next_ready(50, 100)
                .expect("lease")
                .expect("item")
                .id,
            queued.id
        );
    }

    #[test]
    fn deferred_oldest_batch_blocks_newer_delivery() {
        let (_directory, outbox) = open(1_000_000);
        let oldest = outbox.enqueue(batch(b"oldest")).expect("enqueue oldest");
        let leased = outbox
            .lease_next_ready(u64::MAX - 1, 1)
            .expect("lease oldest")
            .expect("oldest item");
        assert_eq!(leased.id, oldest.id);
        outbox
            .record_failure(&oldest.id, u64::MAX, "retry later")
            .expect("defer oldest");
        outbox.enqueue(batch(b"newer")).expect("enqueue newer");

        assert!(
            outbox
                .lease_next_ready(u64::MAX - 1, 1)
                .expect("ordered lease")
                .is_none()
        );
        assert_eq!(
            outbox
                .lease_next_ready(u64::MAX, 1)
                .expect("oldest retry")
                .expect("oldest should unblock first")
                .id,
            oldest.id
        );
    }

    #[test]
    fn rejects_batches_when_bounded_capacity_is_reached() {
        let (_directory, outbox) = open(1);
        let error = outbox
            .enqueue(batch(b"too large"))
            .expect_err("must reject oversized item");
        assert!(matches!(error, OutboxError::CapacityExceeded { .. }));
    }

    #[test]
    fn file_count_capacity_includes_pending_items_and_recovers_after_ack() {
        let directory = TestDirectory::new();
        let outbox =
            DurableOutbox::open(OutboxConfig::new(&directory.0, 1_000_000).with_max_files(1))
                .expect("open bounded outbox");
        let first = outbox.enqueue(batch(b"one")).expect("first item fits");
        assert!(matches!(
            outbox.enqueue(batch(b"two")),
            Err(OutboxError::CapacityExceeded { .. })
        ));
        outbox.ack(&first.id).expect("ack releases file capacity");
        outbox.enqueue(batch(b"two")).expect("capacity recovers");
    }

    #[test]
    fn reservations_are_worst_case_bounded_atomic_and_released_on_drop() {
        let (_directory, outbox) = open(10_000);
        let outbox = std::sync::Arc::new(outbox);
        let first = outbox
            .reserve_payload(1_000)
            .expect("first reservation should fit");
        assert!(matches!(
            outbox.reserve_payload(1_000),
            Err(OutboxError::CapacityExceeded { .. })
        ));
        drop(first);
        let replacement = outbox
            .reserve_payload(1_000)
            .expect("dropped reservation should release capacity");
        replacement
            .enqueue(batch(&vec![255; 1_000]))
            .expect("worst-case byte values should fit their reservation");
    }

    #[test]
    fn cloned_reservation_survives_a_failed_collection_path() {
        let (_directory, outbox) = open(10_000);
        let outbox = Arc::new(outbox);
        let collection_permit = outbox
            .reserve_payload(1_000)
            .expect("collection reservation should fit");
        let failure_permit = collection_permit.clone();
        drop(collection_permit);

        assert!(matches!(
            outbox.reserve_payload(1_000),
            Err(OutboxError::CapacityExceeded { .. })
        ));
        failure_permit
            .enqueue(batch(b"skipped collection evidence"))
            .expect("retained permit should durably record the failed attempt");
        assert_eq!(outbox.stats().expect("stats").pending_batches, 1);
    }

    #[test]
    fn reserved_enqueue_cannot_exceed_its_own_capacity() {
        let (_directory, outbox) = open(1_000_000);
        let outbox = Arc::new(outbox);
        let permit = outbox
            .reserve_payload(1)
            .expect("small reservation should fit");
        assert!(matches!(
            permit.enqueue(batch(&vec![255; 5_000])),
            Err(OutboxError::CapacityExceeded { .. })
        ));
        assert_eq!(outbox.stats().expect("stats").pending_batches, 0);
    }

    #[test]
    fn corrupt_files_are_quarantined_without_blocking_replay() {
        let (directory, outbox) = open(1_000_000);
        outbox.enqueue(batch(b"good")).expect("enqueue");
        fs::write(directory.0.join("broken.json"), b"not json").expect("write corruption");
        let stats = outbox.stats().expect("stats");
        assert_eq!(stats.pending_batches, 1);
        assert_eq!(stats.quarantined_batches, 1);
        assert!(stats.quarantined_bytes > 0);
        assert_eq!(
            outbox
                .lease_next_ready(1, 1)
                .expect("lease")
                .expect("item")
                .payload,
            b"good"
        );
    }

    #[test]
    fn corrupt_and_crash_temporary_files_consume_the_disk_budget() {
        let (directory, outbox) = open(10_000);
        fs::write(directory.0.join("broken.json"), vec![b'x'; 3_000]).expect("write corrupt batch");
        fs::write(directory.0.join(".orphan.tmp"), vec![b'x'; 3_000])
            .expect("write orphan temporary file");
        let outbox = Arc::new(outbox);

        let stats = outbox.stats().expect("scan disk usage");
        assert_eq!(stats.quarantined_bytes, 3_000);
        assert_eq!(stats.temporary_bytes, 3_000);
        assert!(matches!(
            outbox.reserve_payload(1),
            Err(OutboxError::CapacityExceeded { .. })
        ));
    }
}
