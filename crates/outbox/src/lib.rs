//! A small, synchronous, disk-backed outbox for telemetry batches.
//!
//! Producers enqueue bytes before attempting remote delivery. A consumer leases a ready batch,
//! acknowledges it after a durable remote write, or records a retry with a caller-supplied
//! backoff deadline. Files are written atomically and corrupt batch files are quarantined rather
//! than discarded. Quarantine blocks ordered replay until recovery so missing evidence cannot be bridged.

use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

const FORMAT_VERSION: u8 = 1;
const MAX_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
const MAX_ENCODED_FILE_BYTES: u64 = (MAX_PAYLOAD_BYTES as u64) * 4 + 4096;
const INTEGRITY_MAX_AGE: Duration = Duration::from_secs(120);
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
    #[error("outbox batch exceeds the bounded payload or metadata limit")]
    BatchTooLarge,
    #[error("quarantined telemetry requires operator recovery before ordered replay can resume")]
    IntegrityBlocked,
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
    metadata_cache: Mutex<HashMap<PathBuf, CachedMetadata>>,
    integrity_blocked: AtomicBool,
    last_verified: Mutex<Option<Instant>>,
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
        let outbox = Self {
            config,
            operation_lock: Mutex::new(OutboxOperationState::default()),
            metadata_cache: Mutex::new(HashMap::new()),
            integrity_blocked: AtomicBool::new(false),
            last_verified: Mutex::new(None),
        };
        outbox.scan_and_quarantine()?;
        Ok(outbox)
    }

    /// Constant-time health latch. Opening the outbox reconciles disk before it can be served.
    /// Replay/stats reconcile subsequently. Failed or expired verification is unavailable;
    /// successful reconciliation can restore it, but never clears retained corruption.
    pub fn integrity_is_healthy(&self) -> bool {
        !self.integrity_blocked.load(Ordering::Acquire)
            && self
                .last_verified
                .lock()
                .expect("outbox verification mutex poisoned")
                .is_some_and(|verified| verified.elapsed() < INTEGRITY_MAX_AGE)
    }

    fn record_reconciliation<T>(&self, result: Result<T, OutboxError>) -> Result<T, OutboxError> {
        *self
            .last_verified
            .lock()
            .expect("outbox verification mutex poisoned") =
            result.as_ref().ok().map(|_| Instant::now());
        result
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
        validate_batch_size(&batch)?;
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
        if encoded.len() as u64 > MAX_ENCODED_FILE_BYTES {
            return Err(OutboxError::BatchTooLarge);
        }
        write_atomic(&self.batch_path(&batch.id), &encoded)?;
        self.metadata_cache
            .lock()
            .expect("outbox cache poisoned")
            .remove(&self.batch_path(&batch.id));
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
        self.record_reconciliation(self.lease_next_ready_locked(now_unix_ms, lease_duration_ms))
    }

    fn lease_next_ready_locked(
        &self,
        now_unix_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<Option<OutboxBatch>, OutboxError> {
        let mut candidates = self.read_pending_and_quarantine()?;
        if regular_file_count(&self.config.directory.join("corrupt"))? > 0 {
            self.integrity_blocked.store(true, Ordering::Release);
            return Err(OutboxError::IntegrityBlocked);
        }
        candidates.sort_by(|left, right| {
            (left.created_at_unix_ms, batch_sequence(&left.id), &left.id).cmp(&(
                right.created_at_unix_ms,
                batch_sequence(&right.id),
                &right.id,
            ))
        });
        let Some(candidate) = candidates.into_iter().next() else {
            return Ok(None);
        };
        if candidate.available_at_unix_ms > now_unix_ms
            || candidate
                .lease_until_unix_ms
                .is_some_and(|until| until > now_unix_ms)
        {
            return Ok(None);
        }
        let mut batch = self
            .read_batch(&candidate.id)?
            .ok_or(OutboxError::IntegrityBlocked)?;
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
        fs::remove_file(&path)?;
        self.metadata_cache
            .lock()
            .expect("outbox cache poisoned")
            .remove(&path);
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
        if payload_bytes > MAX_PAYLOAD_BYTES {
            return Err(OutboxError::BatchTooLarge);
        }
        let mut guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        let stats = self.scan_and_quarantine()?;
        if self.integrity_blocked.load(Ordering::Acquire) {
            return Err(OutboxError::IntegrityBlocked);
        }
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
        validate_batch_size(&batch)?;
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
        if encoded.len() as u64 > MAX_ENCODED_FILE_BYTES {
            return Err(OutboxError::BatchTooLarge);
        }
        write_atomic(&self.batch_path(&batch.id), &encoded)?;
        self.metadata_cache
            .lock()
            .expect("outbox cache poisoned")
            .remove(&self.batch_path(&batch.id));
        guard.reservations.remove(&reservation_id);
        Ok(batch)
    }

    fn release_reservation(&self, reservation_id: u64) {
        if let Ok(mut guard) = self.operation_lock.lock() {
            guard.reservations.remove(&reservation_id);
        }
    }

    fn scan_and_quarantine(&self) -> Result<OutboxStats, OutboxError> {
        self.record_reconciliation(self.scan_and_quarantine_inner())
    }

    fn scan_and_quarantine_inner(&self) -> Result<OutboxStats, OutboxError> {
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
        if quarantined_files > 0 {
            self.integrity_blocked.store(true, Ordering::Release);
        }
        Ok(OutboxStats {
            pending_batches: pending.len(),
            pending_bytes,
            quarantined_batches: quarantined_files,
            quarantined_bytes,
            temporary_bytes: root_bytes.saturating_sub(pending_bytes),
            temporary_files: root_files.saturating_sub(pending.len()),
        })
    }

    fn read_pending_and_quarantine(&self) -> Result<Vec<BatchMetadata>, OutboxError> {
        let mut batches = Vec::new();
        for entry in fs::read_dir(&self.config.directory)? {
            let entry = entry?;
            let path = entry.path();
            if !is_batch_file(&path) {
                continue;
            }
            if batches.len() >= self.config.max_files {
                return Err(OutboxError::CapacityExceeded {
                    requested_bytes: 1,
                    available_bytes: 0,
                });
            }
            let metadata = path.metadata()?;
            let modified = metadata.modified()?;
            let cached = self
                .metadata_cache
                .lock()
                .expect("outbox cache poisoned")
                .get(&path)
                .filter(|cached| cached.bytes == metadata.len() && cached.modified == modified)
                .map(|cached| cached.batch.clone());
            if let Some(batch) = cached {
                batches.push(batch);
                continue;
            }
            match read_metadata(&path) {
                Ok(batch) if batch_filename_matches(&path, &batch.id) => {
                    let mut cache = self.metadata_cache.lock().expect("outbox cache poisoned");
                    if cache.len() >= self.config.max_files {
                        cache.clear();
                    }
                    cache.insert(
                        path,
                        CachedMetadata {
                            bytes: metadata.len(),
                            modified,
                            batch: batch.clone(),
                        },
                    );
                    batches.push(batch);
                }
                _ => self.quarantine(&path)?,
            }
        }
        Ok(batches)
    }

    /// Retains an invalid typed payload and durably blocks replay across restarts.
    pub fn quarantine_batch(&self, batch_id: &str) -> Result<(), OutboxError> {
        let _guard = self.operation_lock.lock().expect("outbox mutex poisoned");
        validate_id(batch_id)?;
        self.quarantine(&self.batch_path(batch_id))
    }

    fn quarantine(&self, path: &Path) -> Result<(), OutboxError> {
        self.integrity_blocked.store(true, Ordering::Release);
        let file_name = path.file_name().ok_or(OutboxError::InvalidBatchId)?;
        let target = self.config.directory.join("corrupt").join(format!(
            "{}.{}",
            unix_ms(),
            file_name.to_string_lossy()
        ));
        fs::rename(path, target)?;
        self.metadata_cache
            .lock()
            .expect("outbox cache poisoned")
            .remove(path);
        sync_directory(&self.config.directory.join("corrupt"))?;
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
        validate_batch_size(batch)?;
        let encoded = serde_json::to_vec(&Envelope::new(batch.clone()))?;
        if encoded.len() as u64 > MAX_ENCODED_FILE_BYTES {
            return Err(OutboxError::BatchTooLarge);
        }
        write_atomic(&self.batch_path(&batch.id), &encoded)?;
        self.metadata_cache
            .lock()
            .expect("outbox cache poisoned")
            .remove(&self.batch_path(&batch.id));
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

#[derive(Clone, Deserialize)]
struct BatchMetadata {
    id: String,
    created_at_unix_ms: u64,
    available_at_unix_ms: u64,
    lease_until_unix_ms: Option<u64>,
    // Deliberately skip opaque bytes during backlog scans. Only a leased item is materialized.
    payload: serde::de::IgnoredAny,
}

struct CachedMetadata {
    bytes: u64,
    modified: SystemTime,
    batch: BatchMetadata,
}

fn read_metadata(path: &Path) -> Result<BatchMetadata, OutboxError> {
    #[derive(Deserialize)]
    struct MetadataEnvelope {
        format_version: u8,
        batch: BatchMetadata,
    }
    let envelope: MetadataEnvelope = read_bounded_json(path)?;
    if envelope.format_version != FORMAT_VERSION || !is_valid_id(&envelope.batch.id) {
        return Err(OutboxError::InvalidBatchId);
    }
    let _ = envelope.batch.payload;
    Ok(envelope.batch)
}

fn read_bounded_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, OutboxError> {
    let file = File::open(path)?;
    if file.metadata()?.len() > MAX_ENCODED_FILE_BYTES {
        return Err(OutboxError::BatchTooLarge);
    }
    let mut reader = BufReader::with_capacity(64 * 1024, file).take(MAX_ENCODED_FILE_BYTES + 1);
    let result = serde_json::from_reader(&mut reader)?;
    if reader.limit() == 0 {
        return Err(OutboxError::BatchTooLarge);
    }
    Ok(result)
}

fn validate_batch_size(batch: &OutboxBatch) -> Result<(), OutboxError> {
    if batch.payload.len() > MAX_PAYLOAD_BYTES
        || batch.source.len() > 256
        || batch.content_type.len() > 256
        || batch
            .last_error
            .as_ref()
            .is_some_and(|error| error.len() > 2048)
    {
        return Err(OutboxError::BatchTooLarge);
    }
    Ok(())
}

fn read_envelope(path: &Path) -> Result<Envelope, OutboxError> {
    let envelope: Envelope = read_bounded_json(path)?;
    validate_batch_size(&envelope.batch)?;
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
    let mut end = error.len().min(1024);
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    error[..end].to_owned()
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
    fn verification_expires_and_scan_failure_is_unknown_until_reconciled() {
        let (directory, outbox) = open(1_000_000);
        assert!(outbox.integrity_is_healthy());
        *outbox.last_verified.lock().unwrap() = Some(Instant::now() - INTEGRITY_MAX_AGE);
        assert!(!outbox.integrity_is_healthy());
        assert!(outbox.lease_next_ready(0, 1).unwrap().is_none());
        assert!(
            outbox.integrity_is_healthy(),
            "lease scans refresh verification"
        );
        let moved = directory.0.with_extension("offline");
        fs::rename(&directory.0, &moved).unwrap();
        assert!(outbox.stats().is_err());
        assert!(!outbox.integrity_is_healthy());
        fs::rename(&moved, &directory.0).unwrap();
        outbox.stats().unwrap();
        assert!(outbox.integrity_is_healthy());
        fs::write(directory.0.join("broken.json"), b"broken").unwrap();
        outbox.stats().unwrap();
        outbox.stats().unwrap();
        assert!(
            !outbox.integrity_is_healthy(),
            "reconciliation never clears quarantine"
        );
    }

    #[test]
    fn corrupt_files_are_retained_and_block_replay_until_recovered() {
        let (directory, outbox) = open(1_000_000);
        outbox.enqueue(batch(b"good")).expect("enqueue");
        fs::write(directory.0.join("broken.json"), b"not json").expect("write corruption");
        let stats = outbox.stats().expect("stats");
        assert_eq!(stats.pending_batches, 1);
        assert_eq!(stats.quarantined_batches, 1);
        assert!(stats.quarantined_bytes > 0);
        assert!(matches!(
            outbox.lease_next_ready(1, 1),
            Err(OutboxError::IntegrityBlocked)
        ));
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
            Err(OutboxError::IntegrityBlocked)
        ));
        assert!(matches!(
            outbox.enqueue(batch(&vec![255; 1_000])),
            Err(OutboxError::CapacityExceeded { .. })
        ));
    }

    #[test]
    fn oversized_disk_files_are_quarantined_without_allocating_their_contents() {
        let (directory, outbox) = open(MAX_ENCODED_FILE_BYTES * 2);
        let file = File::create(directory.0.join("oversized.json")).unwrap();
        file.set_len(MAX_ENCODED_FILE_BYTES + 1).unwrap();
        let stats = outbox.stats().unwrap();
        assert_eq!(stats.pending_batches, 0);
        assert_eq!(stats.quarantined_bytes, MAX_ENCODED_FILE_BYTES + 1);
        assert!(matches!(
            outbox.lease_next_ready(0, 1),
            Err(OutboxError::IntegrityBlocked)
        ));
    }

    #[test]
    fn metadata_cache_detects_external_corruption_and_rebuilds_after_restart() {
        let (directory, outbox) = open(1_000_000);
        let queued = outbox.enqueue(batch(b"valid payload")).unwrap();
        assert_eq!(outbox.stats().unwrap().pending_batches, 1);
        assert_eq!(outbox.metadata_cache.lock().unwrap().len(), 1);
        drop(outbox);
        let reopened = DurableOutbox::open(OutboxConfig::new(&directory.0, 1_000_000)).unwrap();
        assert_eq!(reopened.stats().unwrap().pending_batches, 1);
        fs::write(reopened.batch_path(&queued.id), b"corrupted after indexing").unwrap();
        assert_eq!(reopened.stats().unwrap().quarantined_batches, 1);
        assert!(matches!(
            reopened.lease_next_ready(0, 1),
            Err(OutboxError::IntegrityBlocked)
        ));
    }

    #[test]
    fn multibyte_retry_errors_remain_readable_after_restart() {
        let (directory, outbox) = open(1_000_000);
        let queued = outbox.enqueue(batch(b"fixture")).unwrap();
        let failure = outbox
            .record_failure(&queued.id, 999, "ฐานข้อมูลไม่พร้อม\n".repeat(1_024))
            .unwrap();
        assert!(failure.last_error.unwrap().len() <= 1024);
        drop(outbox);
        let reopened = DurableOutbox::open(OutboxConfig::new(&directory.0, 1_000_000)).unwrap();
        assert!(reopened.lease_next_ready(998, 10).unwrap().is_none());
        assert_eq!(
            reopened.lease_next_ready(999, 10).unwrap().unwrap().payload,
            b"fixture"
        );
    }

    #[test]
    #[ignore = "writes a 4.5 GiB disposable backlog for production memory and replay qualification"]
    fn near_full_production_backlog_keeps_only_metadata_in_memory() {
        let (directory, outbox) = open(5 * 1024 * 1024 * 1024);
        let payload = vec![255; 256 * 1024];
        // Prepare an existing backlog directly; enqueue and reservation admission have separate tests.
        for index in 0..4_608 {
            let batch = OutboxBatch {
                id: format!("load-{index:08}"),
                source: "load-fixture".into(),
                content_type: "test".into(),
                payload: payload.clone(),
                created_at_unix_ms: index,
                available_at_unix_ms: 0,
                lease_until_unix_ms: None,
                attempts: 0,
                last_error: None,
            };
            fs::write(
                directory.0.join(format!("{}.json", batch.id)),
                serde_json::to_vec(&Envelope::new(batch)).unwrap(),
            )
            .unwrap();
        }
        let start = std::time::Instant::now();
        let stats = outbox.stats().unwrap();
        assert!(stats.pending_bytes >= outbox.config.max_bytes * 9 / 10);
        assert_eq!(stats.pending_batches, 4_608);
        let indexed_ms = start.elapsed().as_millis();
        let replay = std::time::Instant::now();
        for _ in 0..100 {
            let leased = outbox.lease_next_ready(1, 100).unwrap().unwrap();
            assert_eq!(leased.payload, payload);
            outbox.ack(&leased.id).unwrap();
        }
        assert_eq!(outbox.stats().unwrap().pending_batches, 4_508);
        println!(
            "outbox_load pending_bytes={} index_ms={} replay_100_ms={}",
            stats.pending_bytes,
            indexed_ms,
            replay.elapsed().as_millis()
        );
    }
}
