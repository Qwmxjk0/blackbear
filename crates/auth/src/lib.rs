mod admission;

use argon2::{
    Argon2, PasswordHash, PasswordHasher, PasswordVerifier,
    password_hash::{SaltString, rand_core::OsRng},
};
use blackbear_core_domain::{
    CollectionRunEvidence, CollectorTargetHealth, CustomMonitorDefinition, CustomMonitorRun,
    CustomMonitorThreshold, DatabaseEngine, QueryCollectionEvidence,
};
use chacha20poly1305::{
    XChaCha20Poly1305, XNonce,
    aead::{Aead, KeyInit, Payload},
};
use chrono::{DateTime, Duration, Utc};
use rand_core::RngCore;
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params, types::Type,
};
use serde::{Serialize, Serializer, ser::SerializeStruct};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex, MutexGuard},
};
use thiserror::Error;
use zeroize::Zeroize;

const SESSION_TTL_HOURS: i64 = 8;
const COLLECTION_RUN_RETENTION_DAYS: i64 = 30;
const COLLECTION_RUNS_PER_RESOURCE: usize = 2_000;
const COLLECTION_GAP_MAX_ROWS: i64 = 10_000;
const CONTROL_AUDIT_MAX_ROWS: i64 = 100_000;
// Once normal control-plane writes reach their cap, enable/create operations
// stop. Reserve one additional safety event per potentially active resource so
// every existing monitor can still be disabled or automatically suspended.
const CONTROL_AUDIT_DISABLE_RESERVE_ROWS: i64 = CONTROL_AUDIT_MAX_ROWS;
const CUSTOM_MONITOR_RUN_JOURNAL_MAX_ROWS: i64 = 10_000;
const CUSTOM_MONITOR_BOUNDARY_GRACE_SECONDS: i64 = 2;
const SEALED_SECRET_MARKER: &str = "sealed:v1";
const CREDENTIAL_KEY_BYTES: usize = 32;
const CREDENTIAL_NONCE_BYTES: usize = 24;
const CREDENTIAL_SECRET_MAX_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AuthenticatedUser {
    pub id: i64,
    pub username: String,
    pub role: String,
    pub project_ids: Vec<String>,
    pub database_resource_ids: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ManagedUser {
    pub id: i64,
    pub username: String,
    pub role: String,
    pub disabled: bool,
    pub project_ids: Vec<String>,
    pub database_resource_ids: Vec<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, PartialEq)]
pub struct ConnectionRecord {
    pub id: String,
    pub project_id: String,
    pub name: String,
    pub instance_id: String,
    pub environment: String,
    pub engine: DatabaseEngine,
    pub host: String,
    pub port: u16,
    pub bootstrap_database: String,
    pub username: String,
    pub tls_mode: String,
    pub secret_source: String,
    pub status: String,
    pub last_checked_at: Option<DateTime<Utc>>,
}

impl Serialize for ConnectionRecord {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let credential_mode = if self.secret_source == SEALED_SECRET_MARKER {
            "encrypted_v1"
        } else if self.secret_source.starts_with("env:") {
            "legacy_env"
        } else if self.secret_source == "missing:v1" {
            "missing"
        } else {
            "unknown"
        };
        let mut record = serializer.serialize_struct("ConnectionRecord", 15)?;
        record.serialize_field("id", &self.id)?;
        record.serialize_field("project_id", &self.project_id)?;
        record.serialize_field("name", &self.name)?;
        record.serialize_field("instance_id", &self.instance_id)?;
        record.serialize_field("environment", &self.environment)?;
        record.serialize_field("engine", &self.engine)?;
        record.serialize_field("host", &self.host)?;
        record.serialize_field("port", &self.port)?;
        record.serialize_field("bootstrap_database", &self.bootstrap_database)?;
        record.serialize_field("username", &self.username)?;
        record.serialize_field("tls_mode", &self.tls_mode)?;
        record.serialize_field("credential_mode", credential_mode)?;
        record.serialize_field("credential_configured", &(credential_mode != "missing"))?;
        record.serialize_field("status", &self.status)?;
        record.serialize_field("last_checked_at", &self.last_checked_at)?;
        record.end()
    }
}

impl std::fmt::Debug for ConnectionRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectionRecord")
            .field("id", &self.id)
            .field("project_id", &self.project_id)
            .field("name", &self.name)
            .field("instance_id", &self.instance_id)
            .field("environment", &self.environment)
            .field("engine", &self.engine)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("bootstrap_database", &self.bootstrap_database)
            .field("username", &self.username)
            .field("tls_mode", &self.tls_mode)
            .field("secret_source", &"[REDACTED]")
            .field("status", &self.status)
            .field("last_checked_at", &self.last_checked_at)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct NewConnectionRecord {
    pub id: String,
    pub project_id: String,
    pub name: String,
    pub instance_id: String,
    pub environment: String,
    pub engine: DatabaseEngine,
    pub host: String,
    pub port: u16,
    pub bootstrap_database: String,
    pub username: String,
    pub tls_mode: String,
    pub secret_source: String,
    pub status: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CustomMonitorRecord {
    pub id: String,
    pub project_id: String,
    pub connection_id: String,
    pub credential_id: String,
    pub name: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub definition: CustomMonitorDefinition,
    pub interval_seconds: u64,
    pub threshold: Option<CustomMonitorThreshold>,
    pub status: String,
    pub revision: u64,
    pub schedule_generation: u64,
    pub tested_generation: Option<u64>,
    pub source_epoch: Option<String>,
    pub last_checked_at: Option<DateTime<Utc>>,
    pub next_run_at: Option<DateTime<Utc>>,
}

#[derive(Clone)]
pub struct CustomMonitorCredentialRecord {
    pub id: String,
    pub connection_id: String,
    pub username: String,
    pub secret_source: String,
}

impl std::fmt::Debug for CustomMonitorCredentialRecord {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CustomMonitorCredentialRecord")
            .field("id", &self.id)
            .field("connection_id", &self.connection_id)
            .field("username", &self.username)
            .field("secret_source", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct NewCustomMonitorRecord {
    pub id: String,
    pub project_id: String,
    pub connection_id: String,
    pub credential_id: String,
    pub name: String,
    pub schema_name: String,
    pub table_name: String,
    pub time_column: String,
    pub definition: CustomMonitorDefinition,
    pub interval_seconds: u64,
    pub threshold: Option<CustomMonitorThreshold>,
    pub credential_username: String,
    pub credential_secret_source: String,
}

#[derive(Clone, Debug)]
pub struct DueCustomMonitor {
    pub monitor: CustomMonitorRecord,
    pub credential: CustomMonitorCredentialRecord,
    pub run_id: String,
    pub scheduled_at: DateTime<Utc>,
    pub missed_intervals: u32,
    pub blocked_reason: Option<String>,
    pub journal_state: String,
    pub result: Option<CustomMonitorRun>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ControlAuditEvent {
    pub id: i64,
    pub occurred_at: DateTime<Utc>,
    pub actor_user_id: Option<i64>,
    pub action: String,
    pub resource_id: String,
    pub revision: u64,
    pub outcome: String,
    pub reason_code: Option<String>,
}

#[derive(Clone, Debug)]
pub struct CreatedSession {
    pub token: String,
    pub expires_at: DateTime<Utc>,
    pub user: AuthenticatedUser,
}

#[derive(Clone)]
pub struct AuthService {
    connection: Arc<Mutex<Connection>>,
    credential_cipher: Option<Arc<CredentialCipher>>,
    hash_capacity: Arc<tokio::sync::Semaphore>,
    login_limiter: Arc<Mutex<admission::LoginLimiter>>,
}

struct CredentialCipher {
    active_key_id: String,
    ciphers: HashMap<String, XChaCha20Poly1305>,
}

struct SealedCredential {
    key_id: String,
    nonce: [u8; CREDENTIAL_NONCE_BYTES],
    ciphertext: Vec<u8>,
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("authentication capacity or rate limit reached; retry later")]
    AuthenticationBusy,
    #[error("local administrator has already been created")]
    AlreadyInitialized,
    #[error("username or password is invalid")]
    InvalidCredentials,
    #[error("username must be 3-64 characters using letters, numbers, '.', '_' or '-'")]
    InvalidUsername,
    #[error("password must be between 12 and 128 characters")]
    InvalidPassword,
    #[error("role must be one of admin, dba, or viewer")]
    InvalidRole,
    #[error("user already exists")]
    UserAlreadyExists,
    #[error("user was not found")]
    UserNotFound,
    #[error("connection was not found")]
    ConnectionNotFound,
    #[error("connection must pass a test before it can be enabled")]
    ConnectionNotTested,
    #[error("connection state changed while the operation was in progress")]
    ConnectionStateChanged,
    #[error("custom monitor was not found")]
    CustomMonitorNotFound,
    #[error("custom monitor must pass a test for its current generation before it can be enabled")]
    CustomMonitorNotTested,
    #[error("custom monitor state changed while the operation was in progress")]
    CustomMonitorStateChanged,
    #[error("the eight custom monitor per database limit has been reached")]
    CustomMonitorLimitReached,
    #[error("authentication database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("password hashing failed")]
    PasswordHash,
    #[error("authentication operation was interrupted")]
    Interrupted,
    #[error("authentication database lock was poisoned")]
    LockPoisoned,
    #[error("collector health serialization failed: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("collection gap journal reached its bounded capacity")]
    JournalSaturated,
    #[error("control audit ledger reached its bounded capacity")]
    AuditSaturated,
    #[error("collector safety checkpoint is corrupt; collection is stopped until repaired")]
    CorruptCollectorCheckpoint,
    #[error("custom monitor journal contains invalid evidence; scheduling is stopped")]
    CorruptCustomMonitorJournal,
    #[error("credential vault is unavailable; configure the external credential keyring")]
    CredentialVaultUnavailable,
    #[error("credential encryption or authentication failed")]
    CredentialCipher,
    #[error("credential key must be exactly 64 hexadecimal characters")]
    InvalidCredentialKey,
    #[error("database credential must be between 1 and 16384 bytes")]
    InvalidDatabaseCredential,
}

impl AuthService {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, AuthError> {
        let connection = Connection::open(path)?;
        Self::initialize(connection, None)
    }

    pub fn open_with_credential_key(
        path: impl AsRef<Path>,
        key: [u8; CREDENTIAL_KEY_BYTES],
    ) -> Result<Self, AuthError> {
        Self::open_with_credential_keyring(path, "primary".into(), vec![("primary".into(), key)])
    }

    pub fn open_with_credential_keyring(
        path: impl AsRef<Path>,
        active_key_id: String,
        keys: Vec<(String, [u8; CREDENTIAL_KEY_BYTES])>,
    ) -> Result<Self, AuthError> {
        let connection = Connection::open(path)?;
        Self::initialize(
            connection,
            Some(CredentialCipher::new(active_key_id, keys)?),
        )
    }

    pub fn open_in_memory() -> Result<Self, AuthError> {
        let mut key = [0_u8; CREDENTIAL_KEY_BYTES];
        rand_core::OsRng.fill_bytes(&mut key);
        Self::initialize(
            Connection::open_in_memory()?,
            Some(CredentialCipher::new(
                "memory".into(),
                vec![("memory".into(), key)],
            )?),
        )
    }

    fn initialize(
        mut connection: Connection,
        credential_cipher: Option<CredentialCipher>,
    ) -> Result<Self, AuthError> {
        connection.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA journal_mode = WAL;",
        )?;
        let connections_schema: Option<String> = connection
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'connections'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        // M1 used a deployment-level uniqueness constraint. Rebuild that table
        // before creating any M2 foreign keys so SQLite cannot rewrite them to
        // the temporary legacy table name during ALTER TABLE RENAME.
        if connections_schema
            .as_deref()
            .is_some_and(|schema| schema.contains("UNIQUE(project_id, environment, instance_id)"))
        {
            connection.execute_batch(
                "BEGIN IMMEDIATE;
                 ALTER TABLE connections RENAME TO connections_legacy;
                 CREATE TABLE connections (
                     id TEXT PRIMARY KEY,
                     project_id TEXT NOT NULL,
                     name TEXT NOT NULL,
                     instance_id TEXT NOT NULL,
                     environment TEXT NOT NULL,
                     engine TEXT NOT NULL,
                     host TEXT NOT NULL,
                     port INTEGER NOT NULL,
                     bootstrap_database TEXT NOT NULL,
                     username TEXT NOT NULL,
                     tls_mode TEXT NOT NULL,
                     secret_source TEXT NOT NULL,
                     status TEXT NOT NULL,
                     last_checked_at INTEGER,
                     created_at INTEGER NOT NULL,
                     UNIQUE(project_id, environment, instance_id, bootstrap_database)
                 );
                 INSERT INTO connections SELECT * FROM connections_legacy;
                 DROP TABLE connections_legacy;
                 COMMIT;",
            )?;
        }
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS users (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 username TEXT NOT NULL UNIQUE,
                 password_hash TEXT NOT NULL,
                 role TEXT NOT NULL,
                 disabled INTEGER NOT NULL DEFAULT 0,
                 created_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS user_project_access (
                 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                 project_id TEXT NOT NULL,
                 PRIMARY KEY (user_id, project_id)
             );
             CREATE TABLE IF NOT EXISTS user_database_access (
                 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                 resource_id TEXT NOT NULL,
                 PRIMARY KEY (user_id, resource_id)
             );
             CREATE TABLE IF NOT EXISTS sessions (
                 token_hash TEXT PRIMARY KEY,
                 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                 expires_at INTEGER NOT NULL,
                 created_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS sessions_expires_at_idx ON sessions(expires_at);
             CREATE TABLE IF NOT EXISTS connections (
                 id TEXT PRIMARY KEY,
                 project_id TEXT NOT NULL,
                 name TEXT NOT NULL,
                 instance_id TEXT NOT NULL,
                 environment TEXT NOT NULL,
                 engine TEXT NOT NULL,
                 host TEXT NOT NULL,
                 port INTEGER NOT NULL,
                 bootstrap_database TEXT NOT NULL,
                 username TEXT NOT NULL,
                 tls_mode TEXT NOT NULL,
                 secret_source TEXT NOT NULL,
                 status TEXT NOT NULL,
                 last_checked_at INTEGER,
                 created_at INTEGER NOT NULL,
                 UNIQUE(project_id, environment, instance_id, bootstrap_database)
             );
             CREATE TABLE IF NOT EXISTS connection_credential_secrets (
                 connection_id TEXT PRIMARY KEY REFERENCES connections(id) ON DELETE CASCADE,
                 format_version INTEGER NOT NULL CHECK(format_version = 1),
                 key_id TEXT NOT NULL CHECK(length(key_id) BETWEEN 1 AND 32),
                 nonce BLOB NOT NULL CHECK(length(nonce) = 24),
                 ciphertext BLOB NOT NULL CHECK(length(ciphertext) BETWEEN 17 AND 16400),
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS collector_target_health (
                 resource_id TEXT PRIMARY KEY,
                 payload TEXT NOT NULL,
                 updated_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS collector_health_quarantine (
                 resource_id TEXT PRIMARY KEY,
                 payload TEXT NOT NULL,
                 quarantined_at INTEGER NOT NULL,
                 reason TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS collection_run_evidence (
                 run_id TEXT PRIMARY KEY,
                 resource_id TEXT NOT NULL,
                 project_id TEXT NOT NULL,
                 completed_at INTEGER NOT NULL,
                 payload TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS collection_run_scope_time_idx
                 ON collection_run_evidence(project_id, resource_id, completed_at DESC);
             CREATE TABLE IF NOT EXISTS collection_gap_journal (
                 resource_id TEXT PRIMARY KEY,
                 collection_id TEXT NOT NULL,
                 payload TEXT NOT NULL,
                 created_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS custom_monitor_credentials (
                 id TEXT PRIMARY KEY,
                 connection_id TEXT NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
                 username TEXT NOT NULL,
                 secret_source TEXT NOT NULL,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL,
                 UNIQUE(connection_id, username)
             );
             CREATE TABLE IF NOT EXISTS custom_monitor_credential_secrets (
                 credential_id TEXT PRIMARY KEY REFERENCES custom_monitor_credentials(id) ON DELETE CASCADE,
                 format_version INTEGER NOT NULL CHECK(format_version = 1),
                 key_id TEXT NOT NULL CHECK(length(key_id) BETWEEN 1 AND 32),
                 nonce BLOB NOT NULL CHECK(length(nonce) = 24),
                 ciphertext BLOB NOT NULL CHECK(length(ciphertext) BETWEEN 17 AND 16400),
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS custom_monitors (
                 id TEXT PRIMARY KEY,
                 project_id TEXT NOT NULL,
                 connection_id TEXT NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
                 credential_id TEXT NOT NULL REFERENCES custom_monitor_credentials(id) ON DELETE RESTRICT,
                 name TEXT NOT NULL,
                 schema_name TEXT NOT NULL,
                 table_name TEXT NOT NULL,
                 time_column TEXT NOT NULL,
                 definition_json TEXT NOT NULL DEFAULT '{\"type\":\"windowed_count\"}',
                 interval_seconds INTEGER NOT NULL,
                 threshold_json TEXT,
                 status TEXT NOT NULL,
                 revision INTEGER NOT NULL DEFAULT 1,
                 schedule_generation INTEGER NOT NULL DEFAULT 1,
                 tested_generation INTEGER,
                 test_generation INTEGER NOT NULL DEFAULT 0,
                 source_epoch TEXT,
                 last_checked_at INTEGER,
                 next_run_at INTEGER,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL,
                 UNIQUE(connection_id, name)
             );
             CREATE INDEX IF NOT EXISTS custom_monitors_scope_status_due_idx
                 ON custom_monitors(project_id, connection_id, status, next_run_at);
             CREATE TABLE IF NOT EXISTS custom_monitor_run_journal (
                 monitor_id TEXT PRIMARY KEY REFERENCES custom_monitors(id) ON DELETE CASCADE,
                 run_id TEXT NOT NULL UNIQUE,
                 schedule_generation INTEGER NOT NULL,
                 scheduled_at INTEGER NOT NULL,
                 missed_intervals INTEGER NOT NULL,
                 blocked_reason TEXT,
                 state TEXT NOT NULL DEFAULT 'claimed',
                 result_payload TEXT,
                 created_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS control_audit_events (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 occurred_at INTEGER NOT NULL,
                 actor_user_id INTEGER,
                 action TEXT NOT NULL,
                 resource_id TEXT NOT NULL,
                 revision INTEGER NOT NULL,
                 outcome TEXT NOT NULL,
                 reason_code TEXT
             );",
        )?;

        let has_disabled = {
            let mut statement = connection.prepare("PRAGMA table_info(users)")?;
            let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
            let names = columns.collect::<Result<Vec<_>, _>>()?;
            names.iter().any(|name| name == "disabled")
        };
        if !has_disabled {
            connection.execute(
                "ALTER TABLE users ADD COLUMN disabled INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }

        let has_test_generation = {
            let mut statement = connection.prepare("PRAGMA table_info(connections)")?;
            let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
            let names = columns.collect::<Result<Vec<_>, _>>()?;
            names.iter().any(|name| name == "test_generation")
        };
        if !has_test_generation {
            connection.execute(
                "ALTER TABLE connections ADD COLUMN test_generation INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }

        let has_custom_monitor_blocked_reason = {
            let mut statement =
                connection.prepare("PRAGMA table_info(custom_monitor_run_journal)")?;
            let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
            columns
                .collect::<Result<Vec<_>, _>>()?
                .iter()
                .any(|name| name == "blocked_reason")
        };
        if !has_custom_monitor_blocked_reason {
            connection.execute(
                "ALTER TABLE custom_monitor_run_journal ADD COLUMN blocked_reason TEXT",
                [],
            )?;
        }
        let has_custom_monitor_definition = {
            let mut statement = connection.prepare("PRAGMA table_info(custom_monitors)")?;
            let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
            columns
                .collect::<Result<Vec<_>, _>>()?
                .iter()
                .any(|name| name == "definition_json")
        };
        if !has_custom_monitor_definition {
            connection.execute(
                "ALTER TABLE custom_monitors ADD COLUMN definition_json TEXT NOT NULL DEFAULT '{\"type\":\"windowed_count\"}'",
                [],
            )?;
        }
        for (column, definition) in [
            ("state", "TEXT NOT NULL DEFAULT 'claimed'"),
            ("result_payload", "TEXT"),
        ] {
            let exists = {
                let mut statement =
                    connection.prepare("PRAGMA table_info(custom_monitor_run_journal)")?;
                statement
                    .query_map([], |row| row.get::<_, String>(1))?
                    .collect::<Result<Vec<_>, _>>()?
                    .iter()
                    .any(|name| name == column)
            };
            if !exists {
                connection.execute(
                    &format!(
                        "ALTER TABLE custom_monitor_run_journal ADD COLUMN {column} {definition}"
                    ),
                    [],
                )?;
            }
        }
        migrate_custom_monitors_to_bounded_multi_monitor(&mut connection)?;
        if let Some(cipher) = credential_cipher.as_ref() {
            validate_credential_keyring(&connection, cipher)?;
        }

        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            credential_cipher: credential_cipher.map(Arc::new),
            hash_capacity: Arc::new(tokio::sync::Semaphore::new(2)),
            login_limiter: Arc::new(Mutex::new(admission::LoginLimiter::new(
                std::time::Instant::now(),
            ))),
        })
    }

    pub fn credential_key_from_hex(value: &str) -> Result<[u8; CREDENTIAL_KEY_BYTES], AuthError> {
        let mut decoded = hex::decode(value.trim()).map_err(|_| AuthError::InvalidCredentialKey)?;
        if decoded.len() != CREDENTIAL_KEY_BYTES {
            decoded.zeroize();
            return Err(AuthError::InvalidCredentialKey);
        }
        let mut key = [0_u8; CREDENTIAL_KEY_BYTES];
        key.copy_from_slice(&decoded);
        decoded.zeroize();
        Ok(key)
    }

    pub fn resolve_connection_secret(
        &self,
        connection: &ConnectionRecord,
    ) -> Result<String, AuthError> {
        if connection.secret_source.starts_with("env:") {
            return self.resolve_legacy_secret_source(&connection.secret_source);
        }
        if connection.secret_source != SEALED_SECRET_MARKER {
            return Err(AuthError::CredentialCipher);
        }
        let envelope = {
            let database = self.lock_connection()?;
            database
                .query_row(
                    "SELECT key_id, nonce, ciphertext FROM connection_credential_secrets WHERE connection_id = ?1 AND format_version = 1",
                    [&connection.id],
                    sealed_credential_from_row,
                )
                .optional()?
                .ok_or(AuthError::CredentialCipher)?
        };
        self.open_secret(
            &connection_secret_aad(&connection.id, &connection.username),
            &envelope,
        )
    }

    pub fn resolve_custom_monitor_secret(
        &self,
        credential: &CustomMonitorCredentialRecord,
    ) -> Result<String, AuthError> {
        if credential.secret_source.starts_with("env:") {
            return self.resolve_legacy_secret_source(&credential.secret_source);
        }
        if credential.secret_source != SEALED_SECRET_MARKER {
            return Err(AuthError::CredentialCipher);
        }
        let envelope = {
            let database = self.lock_connection()?;
            database
                .query_row(
                    "SELECT key_id, nonce, ciphertext FROM custom_monitor_credential_secrets WHERE credential_id = ?1 AND format_version = 1",
                    [&credential.id],
                    sealed_credential_from_row,
                )
                .optional()?
                .ok_or(AuthError::CredentialCipher)?
        };
        self.open_secret(
            &custom_monitor_secret_aad(
                &credential.id,
                &credential.connection_id,
                &credential.username,
            ),
            &envelope,
        )
    }

    fn seal_secret(&self, aad: &[u8], secret: &str) -> Result<SealedCredential, AuthError> {
        if secret.is_empty() || secret.len() > CREDENTIAL_SECRET_MAX_BYTES {
            return Err(AuthError::InvalidDatabaseCredential);
        }
        let cipher = self
            .credential_cipher
            .as_ref()
            .ok_or(AuthError::CredentialVaultUnavailable)?;
        cipher.seal(aad, secret.as_bytes())
    }

    fn open_secret(&self, aad: &[u8], envelope: &SealedCredential) -> Result<String, AuthError> {
        let cipher = self
            .credential_cipher
            .as_ref()
            .ok_or(AuthError::CredentialVaultUnavailable)?;
        cipher.open(aad, envelope)
    }

    fn resolve_legacy_secret_source(&self, source: &str) -> Result<String, AuthError> {
        let variable = source
            .strip_prefix("env:")
            .ok_or(AuthError::CredentialCipher)?;
        if variable.is_empty()
            || !variable
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(AuthError::CredentialCipher);
        }
        let secret = std::env::var(variable).map_err(|_| AuthError::CredentialCipher)?;
        if secret.is_empty() || secret.len() > CREDENTIAL_SECRET_MAX_BYTES {
            return Err(AuthError::InvalidDatabaseCredential);
        }
        Ok(secret)
    }

    pub async fn needs_setup(&self) -> Result<bool, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            let count: i64 =
                connection.query_row("SELECT COUNT(*) FROM users", [], |row| row.get(0))?;
            Ok(count == 0)
        })
        .await
    }

    pub async fn has_sealed_credentials(&self) -> Result<bool, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let database = service.lock_connection()?;
            database
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM connections WHERE secret_source = ?1) OR EXISTS(SELECT 1 FROM custom_monitor_credentials WHERE secret_source = ?1)",
                    [SEALED_SECRET_MARKER],
                    |row| row.get(0),
                )
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn credential_key_reference_counts(&self) -> Result<Vec<(String, u64)>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(
                "SELECT key_id, COUNT(*) FROM (SELECT key_id FROM connection_credential_secrets UNION ALL SELECT key_id FROM custom_monitor_credential_secrets) GROUP BY key_id ORDER BY key_id",
            )?;
            statement
                .query_map([], |row| {
                    let count = nonnegative_u64(row.get(1)?, 1)?;
                    Ok((row.get(0)?, count))
                })?
                .collect::<Result<Vec<_>, _>>()
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn setup_admin(
        &self,
        username: String,
        password: String,
    ) -> Result<CreatedSession, AuthError> {
        let username = validate_credentials(&username, &password)?;
        self.admit_login(&username)?;
        if !self.needs_setup().await? {
            return Err(AuthError::AlreadyInitialized);
        }
        let service = self.clone();
        self.run_hash_job(move || service.setup_admin_blocking(&username, &password))
            .await
    }

    pub async fn login(
        &self,
        username: String,
        password: String,
    ) -> Result<CreatedSession, AuthError> {
        let username = validate_credentials(&username, &password)
            .map_err(|_| AuthError::InvalidCredentials)?;
        self.admit_login(&username)?;
        let service = self.clone();
        self.run_hash_job(move || service.login_blocking(&username, &password))
            .await
    }

    async fn run_hash_job<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> Result<T, AuthError> + Send + 'static,
    ) -> Result<T, AuthError> {
        let permit = self
            .hash_capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| AuthError::AuthenticationBusy)?;
        run_blocking(move || {
            let _permit = permit;
            operation()
        })
        .await
    }

    fn admit_login(&self, username: &str) -> Result<(), AuthError> {
        if self
            .login_limiter
            .lock()
            .map_err(|_| AuthError::LockPoisoned)?
            .admit(username, std::time::Instant::now())
        {
            Ok(())
        } else {
            Err(AuthError::AuthenticationBusy)
        }
    }

    pub async fn authenticate(
        &self,
        token: String,
    ) -> Result<Option<AuthenticatedUser>, AuthError> {
        let service = self.clone();
        run_blocking(move || service.authenticate_blocking(&token)).await
    }

    pub async fn logout(&self, token: String) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection.execute(
                "DELETE FROM sessions WHERE token_hash = ?1",
                [hash_token(&token)],
            )?;
            Ok(())
        })
        .await
    }

    fn setup_admin_blocking(
        &self,
        username: &str,
        password: &str,
    ) -> Result<CreatedSession, AuthError> {
        let username = validate_credentials(username, password)?;
        {
            let connection = self.lock_connection()?;
            let initialized: bool =
                connection.query_row("SELECT EXISTS(SELECT 1 FROM users)", [], |row| row.get(0))?;
            if initialized {
                return Err(AuthError::AlreadyInitialized);
            }
        }
        let password_hash = hash_password(password)?;
        let now = Utc::now();
        let (token, token_hash) = generate_session_token();
        let expires_at = now + Duration::hours(SESSION_TTL_HOURS);

        let mut connection = self.lock_connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let user_count: i64 =
            transaction.query_row("SELECT COUNT(*) FROM users", [], |row| row.get(0))?;
        if user_count != 0 {
            return Err(AuthError::AlreadyInitialized);
        }

        transaction.execute(
            "INSERT INTO users (username, password_hash, role, created_at) VALUES (?1, ?2, 'admin', ?3)",
            params![username, password_hash, now.timestamp()],
        )?;
        let user_id = transaction.last_insert_rowid();
        transaction.execute(
            "INSERT INTO sessions (token_hash, user_id, expires_at, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![token_hash, user_id, expires_at.timestamp(), now.timestamp()],
        )?;
        transaction.commit()?;

        Ok(CreatedSession {
            token,
            expires_at,
            user: AuthenticatedUser {
                id: user_id,
                username,
                role: "admin".into(),
                project_ids: Vec::new(),
                database_resource_ids: Vec::new(),
            },
        })
    }

    fn login_blocking(&self, username: &str, password: &str) -> Result<CreatedSession, AuthError> {
        let username = username.trim().to_ascii_lowercase();
        let connection = self.lock_connection()?;
        let record: Option<(i64, String, String, bool)> = connection
            .query_row(
                "SELECT id, password_hash, role, disabled FROM users WHERE username = ?1",
                [&username],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        drop(connection);
        let Some((user_id, password_hash, _role, disabled)) = record else {
            return Err(AuthError::InvalidCredentials);
        };
        if disabled {
            return Err(AuthError::InvalidCredentials);
        }

        let parsed_hash = PasswordHash::new(&password_hash).map_err(|_| AuthError::PasswordHash)?;
        Argon2::default()
            .verify_password(password.as_bytes(), &parsed_hash)
            .map_err(|_| AuthError::InvalidCredentials)?;

        self.finish_login(user_id, &username, &password_hash)
    }

    fn finish_login(
        &self,
        user_id: i64,
        username: &str,
        verified_hash: &str,
    ) -> Result<CreatedSession, AuthError> {
        let mut connection = self.lock_connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let role: Option<String> = transaction.query_row(
            "SELECT role FROM users WHERE id = ?1 AND username = ?2 AND password_hash = ?3 AND disabled = 0",
            params![user_id, username, verified_hash], |row| row.get(0)
        ).optional()?;
        let role = role.ok_or(AuthError::InvalidCredentials)?;
        let user = AuthenticatedUser {
            id: user_id,
            username: username.to_owned(),
            role,
            project_ids: load_project_ids(&transaction, user_id)?,
            database_resource_ids: load_database_resource_ids(&transaction, user_id)?,
        };
        let now = Utc::now();
        let expires_at = now + Duration::hours(SESSION_TTL_HOURS);
        let (token, token_hash) = generate_session_token();
        transaction.execute(
            "DELETE FROM sessions WHERE expires_at <= ?1",
            [now.timestamp()],
        )?;
        transaction.execute(
            "INSERT INTO sessions (token_hash, user_id, expires_at, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![token_hash, user_id, expires_at.timestamp(), now.timestamp()],
        )?;
        transaction.commit()?;
        Ok(CreatedSession {
            token,
            expires_at,
            user,
        })
    }

    fn authenticate_blocking(&self, token: &str) -> Result<Option<AuthenticatedUser>, AuthError> {
        let connection = self.lock_connection()?;
        let record: Option<(i64, String, String)> = connection
            .query_row(
                "SELECT users.id, users.username, users.role
                 FROM sessions
                 JOIN users ON users.id = sessions.user_id
                 WHERE sessions.token_hash = ?1 AND sessions.expires_at > ?2
                   AND users.disabled = 0",
                params![hash_token(token), Utc::now().timestamp()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        record
            .map(|(id, username, role)| {
                Ok(AuthenticatedUser {
                    id,
                    username,
                    role,
                    project_ids: load_project_ids(&connection, id)?,
                    database_resource_ids: load_database_resource_ids(&connection, id)?,
                })
            })
            .transpose()
    }

    pub async fn list_users(&self) -> Result<Vec<ManagedUser>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(
                "SELECT id, username, role, disabled, created_at FROM users ORDER BY username",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, bool>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })?;
            let mut users = Vec::new();
            for row in rows {
                let (id, username, role, disabled, created_at) = row?;
                users.push(ManagedUser {
                    id,
                    username,
                    role,
                    disabled,
                    project_ids: load_project_ids(&connection, id)?,
                    database_resource_ids: load_database_resource_ids(&connection, id)?,
                    created_at: DateTime::from_timestamp(created_at, 0).unwrap_or_else(Utc::now),
                });
            }
            Ok(users)
        })
        .await
    }

    pub async fn create_user(
        &self,
        username: String,
        password: String,
        role: String,
        project_ids: Vec<String>,
        database_resource_ids: Vec<String>,
    ) -> Result<ManagedUser, AuthError> {
        let service = self.clone();
        self.run_hash_job(move || {
            let username = validate_credentials(&username, &password)?;
            let role = validate_role(&role)?;
            let projects = normalize_projects(project_ids);
            let resources = normalize_resources(database_resource_ids);
            let password_hash = hash_password(&password)?;
            let now = Utc::now();
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let exists: bool = transaction.query_row("SELECT EXISTS(SELECT 1 FROM users WHERE username = ?1)", [&username], |row| row.get(0))?;
            if exists { return Err(AuthError::UserAlreadyExists); }
            transaction.execute(
                "INSERT INTO users (username, password_hash, role, disabled, created_at) VALUES (?1, ?2, ?3, 0, ?4)",
                params![username, password_hash, role, now.timestamp()],
            )?;
            let id = transaction.last_insert_rowid();
            replace_project_access(&transaction, id, &projects)?;
            replace_database_access(&transaction, id, &resources)?;
            transaction.commit()?;
            Ok(ManagedUser { id, username, role, disabled: false, project_ids: projects, database_resource_ids: resources, created_at: now })
        }).await
    }

    pub async fn update_user(
        &self,
        user_id: i64,
        role: String,
        disabled: bool,
        project_ids: Vec<String>,
        database_resource_ids: Vec<String>,
    ) -> Result<ManagedUser, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let role = validate_role(&role)?;
            let projects = normalize_projects(project_ids);
            let resources = normalize_resources(database_resource_ids);
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if transaction.execute(
                "UPDATE users SET role = ?1, disabled = ?2 WHERE id = ?3",
                params![role, disabled, user_id],
            )? == 0
            {
                return Err(AuthError::UserNotFound);
            }
            replace_project_access(&transaction, user_id, &projects)?;
            replace_database_access(&transaction, user_id, &resources)?;
            let (username, created_at): (String, i64) = transaction.query_row(
                "SELECT username, created_at FROM users WHERE id = ?1",
                [user_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if disabled {
                transaction.execute("DELETE FROM sessions WHERE user_id = ?1", [user_id])?;
            }
            transaction.commit()?;
            Ok(ManagedUser {
                id: user_id,
                username,
                role,
                disabled,
                project_ids: projects,
                database_resource_ids: resources,
                created_at: DateTime::from_timestamp(created_at, 0).unwrap_or_else(Utc::now),
            })
        })
        .await
    }

    pub async fn list_connections(&self) -> Result<Vec<ConnectionRecord>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(
                "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at FROM connections ORDER BY project_id, environment, name",
            )?;
            statement.query_map([], connection_record_from_row)?.collect::<Result<Vec<_>, _>>().map_err(AuthError::from)
        }).await
    }

    pub async fn connection(&self, connection_id: String) -> Result<ConnectionRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection
                .query_row(
                    "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at FROM connections WHERE id = ?1",
                    [connection_id],
                    connection_record_from_row,
                )
                .optional()?
                .ok_or(AuthError::ConnectionNotFound)
        })
        .await
    }

    pub async fn list_connections_for_access(
        &self,
        allowed_project_ids: Option<Vec<String>>,
        allowed_resource_ids: Option<Vec<String>>,
        limit: usize,
    ) -> Result<Vec<ConnectionRecord>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            if allowed_project_ids.as_ref().is_some_and(Vec::is_empty)
                || allowed_resource_ids.as_ref().is_some_and(Vec::is_empty)
            {
                return Ok(Vec::new());
            }
            let mut clauses = Vec::new();
            let mut values = Vec::<rusqlite::types::Value>::new();
            if let Some(projects) = allowed_project_ids {
                let placeholders = (0..projects.len()).map(|_| "?").collect::<Vec<_>>().join(",");
                clauses.push(format!("project_id IN ({placeholders})"));
                values.extend(projects.into_iter().map(rusqlite::types::Value::from));
            }
            if let Some(resources) = allowed_resource_ids {
                let placeholders = (0..resources.len()).map(|_| "?").collect::<Vec<_>>().join(",");
                clauses.push(format!("id IN ({placeholders})"));
                values.extend(resources.into_iter().map(rusqlite::types::Value::from));
            }
            let where_clause = if clauses.is_empty() {
                String::new()
            } else {
                format!("WHERE {}", clauses.join(" AND "))
            };
            values.push(rusqlite::types::Value::from(limit.clamp(1, 10_000) as i64));
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(&format!(
                "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at FROM connections {where_clause} ORDER BY project_id, environment, name LIMIT ?"
            ))?;
            statement
                .query_map(rusqlite::params_from_iter(values), connection_record_from_row)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn create_connection(
        &self,
        record: NewConnectionRecord,
    ) -> Result<ConnectionRecord, AuthError> {
        self.create_connection_with_envelope(record, None, None)
            .await
    }

    pub async fn create_connection_with_password(
        &self,
        mut record: NewConnectionRecord,
        mut password: String,
        actor_user_id: i64,
    ) -> Result<ConnectionRecord, AuthError> {
        let envelope = self.seal_secret(
            &connection_secret_aad(&record.id, &record.username),
            &password,
        );
        password.zeroize();
        let envelope = envelope?;
        record.secret_source = SEALED_SECRET_MARKER.into();
        self.create_connection_with_envelope(record, Some(envelope), Some(actor_user_id))
            .await
    }

    pub async fn create_connection_with_legacy_secret(
        &self,
        record: NewConnectionRecord,
        actor_user_id: i64,
    ) -> Result<ConnectionRecord, AuthError> {
        self.create_connection_with_envelope(record, None, Some(actor_user_id))
            .await
    }

    async fn create_connection_with_envelope(
        &self,
        record: NewConnectionRecord,
        envelope: Option<SealedCredential>,
        actor_user_id: Option<i64>,
    ) -> Result<ConnectionRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if actor_user_id.is_some() {
                ensure_audit_capacity(&transaction)?;
            }
            transaction.execute(
                "INSERT INTO connections (id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, NULL, ?14)",
                params![record.id, record.project_id, record.name, record.instance_id, record.environment, engine_name(&record.engine), record.host, record.port, record.bootstrap_database, record.username, record.tls_mode, record.secret_source, record.status, Utc::now().timestamp()],
            )?;
            if let Some(envelope) = envelope {
                let now = Utc::now().timestamp();
                transaction.execute(
                    "INSERT INTO connection_credential_secrets (connection_id, format_version, key_id, nonce, ciphertext, created_at, updated_at) VALUES (?1, 1, ?2, ?3, ?4, ?5, ?5)",
                    params![&record.id, envelope.key_id, envelope.nonce.as_slice(), envelope.ciphertext, now],
                )?;
            }
            if let Some(actor_user_id) = actor_user_id {
                append_audit_event(
                    &transaction,
                    Some(actor_user_id),
                    "connection_created",
                    &record.id,
                    1,
                    "accepted",
                    None,
                )?;
            }
            transaction.commit()?;
            Ok(ConnectionRecord { id: record.id, project_id: record.project_id, name: record.name, instance_id: record.instance_id, environment: record.environment, engine: record.engine, host: record.host, port: record.port, bootstrap_database: record.bootstrap_database, username: record.username, tls_mode: record.tls_mode, secret_source: record.secret_source, status: record.status, last_checked_at: None })
        }).await
    }

    pub async fn rotate_connection_credential(
        &self,
        connection_id: String,
        mut password: String,
        actor_user_id: i64,
    ) -> Result<ConnectionRecord, AuthError> {
        let current = self.connection(connection_id.clone()).await?;
        let envelope = self.seal_secret(
            &connection_secret_aad(&connection_id, &current.username),
            &password,
        );
        password.zeroize();
        let envelope = envelope?;
        let service = self.clone();
        run_blocking(move || {
            let mut database = service.lock_connection()?;
            let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity(&transaction)?;
            let now = Utc::now().timestamp();
            let updated = transaction.execute(
                "UPDATE connections SET secret_source = ?1, status = 'disabled', test_generation = test_generation + 1, last_checked_at = NULL WHERE id = ?2 AND username = ?3",
                params![SEALED_SECRET_MARKER, &connection_id, &current.username],
            )?;
            if updated == 0 {
                return Err(AuthError::ConnectionStateChanged);
            }
            transaction.execute(
                "INSERT INTO connection_credential_secrets (connection_id, format_version, key_id, nonce, ciphertext, created_at, updated_at) VALUES (?1, 1, ?2, ?3, ?4, ?5, ?5) ON CONFLICT(connection_id) DO UPDATE SET format_version = 1, key_id = excluded.key_id, nonce = excluded.nonce, ciphertext = excluded.ciphertext, updated_at = excluded.updated_at",
                params![&connection_id, envelope.key_id, envelope.nonce.as_slice(), envelope.ciphertext, now],
            )?;
            let record = transaction.query_row(
                "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at FROM connections WHERE id = ?1",
                [&connection_id],
                connection_record_from_row,
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "connection_credential_rotated",
                &connection_id,
                1,
                "accepted",
                None,
            )?;
            transaction.commit()?;
            Ok(record)
        })
        .await
    }

    pub async fn delete_connection_credential(
        &self,
        connection_id: String,
        actor_user_id: i64,
    ) -> Result<ConnectionRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut database = service.lock_connection()?;
            let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity_with_limit(
                &transaction,
                CONTROL_AUDIT_MAX_ROWS + CONTROL_AUDIT_DISABLE_RESERVE_ROWS,
            )?;
            let updated = transaction.execute(
                "UPDATE connections SET secret_source = 'missing:v1', status = 'disabled', test_generation = test_generation + 1, last_checked_at = NULL WHERE id = ?1",
                [&connection_id],
            )?;
            if updated == 0 {
                return Err(AuthError::ConnectionNotFound);
            }
            transaction.execute(
                "DELETE FROM connection_credential_secrets WHERE connection_id = ?1",
                [&connection_id],
            )?;
            let record = transaction.query_row(
                "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at FROM connections WHERE id = ?1",
                [&connection_id],
                connection_record_from_row,
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "connection_credential_deleted",
                &connection_id,
                1,
                "accepted",
                None,
            )?;
            transaction.commit()?;
            Ok(record)
        })
        .await
    }

    pub async fn record_connection_check(
        &self,
        connection_id: String,
        status: String,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let status = match status.as_str() {
                "connected" | "degraded" | "restricted" | "unsupported" => status,
                _ => "degraded".into(),
            };
            let connection = service.lock_connection()?;
            connection.execute(
                "UPDATE connections SET status = ?1, last_checked_at = ?2 WHERE id = ?3 AND status IN ('enabled', 'connected', 'degraded', 'restricted', 'unsupported')",
                params![status, Utc::now().timestamp(), connection_id],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn record_connection_test(
        &self,
        connection_id: String,
        test_generation: i64,
    ) -> Result<(ConnectionRecord, bool), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let updated = transaction.execute(
                "UPDATE connections SET status = 'tested', last_checked_at = ?1 WHERE id = ?2 AND status = 'pending' AND test_generation = ?3",
                params![Utc::now().timestamp(), &connection_id, test_generation],
            )?;
            let record = transaction
                .query_row(
                    "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at FROM connections WHERE id = ?1",
                    [&connection_id],
                    connection_record_from_row,
                )
                .map_err(|error| match error {
                    rusqlite::Error::QueryReturnedNoRows => AuthError::ConnectionNotFound,
                    other => AuthError::Database(other),
                })?;
            transaction.commit()?;
            Ok((record, updated == 1))
        })
        .await
    }

    pub async fn begin_connection_test(
        &self,
        connection_id: String,
        expected_status: String,
    ) -> Result<(ConnectionRecord, i64), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let updated = transaction.execute(
                "UPDATE connections SET status = 'pending', last_checked_at = ?1, test_generation = test_generation + 1 WHERE id = ?2 AND status = ?3",
                params![Utc::now().timestamp(), &connection_id, expected_status],
            )?;
            if updated == 0 {
                let exists: bool = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM connections WHERE id = ?1)",
                    [&connection_id],
                    |row| row.get(0),
                )?;
                return Err(if exists {
                    AuthError::ConnectionStateChanged
                } else {
                    AuthError::ConnectionNotFound
                });
            }
            let (record, generation) = transaction.query_row(
                "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at, test_generation FROM connections WHERE id = ?1",
                [&connection_id],
                |row| Ok((connection_record_from_row(row)?, row.get(14)?)),
            )?;
            transaction.commit()?;
            Ok((record, generation))
        })
        .await
    }

    pub async fn connection_test_is_current(
        &self,
        connection_id: String,
        test_generation: i64,
    ) -> Result<bool, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM connections WHERE id = ?1 AND status = 'pending' AND test_generation = ?2)",
                    params![connection_id, test_generation],
                    |row| row.get(0),
                )
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn set_connection_enabled(
        &self,
        connection_id: String,
        enabled: bool,
    ) -> Result<ConnectionRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let updated = if enabled {
                transaction.execute(
                    "UPDATE connections SET status = 'enabled' WHERE id = ?1 AND status IN ('tested', 'enabled', 'connected', 'degraded', 'restricted', 'unsupported')",
                    [&connection_id],
                )?
            } else {
                transaction.execute(
                    "UPDATE connections SET status = 'disabled', test_generation = test_generation + 1 WHERE id = ?1",
                    [&connection_id],
                )?
            };
            if updated == 0 {
                let exists: bool = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM connections WHERE id = ?1)",
                    [&connection_id],
                    |row| row.get(0),
                )?;
                return Err(if exists && enabled {
                    AuthError::ConnectionNotTested
                } else {
                    AuthError::ConnectionNotFound
                });
            }
            let record = transaction
                .query_row(
                    "SELECT id, project_id, name, instance_id, environment, engine, host, port, bootstrap_database, username, tls_mode, secret_source, status, last_checked_at FROM connections WHERE id = ?1",
                    [&connection_id],
                    connection_record_from_row,
                )
                .map_err(AuthError::from)?;
            transaction.commit()?;
            Ok(record)
        })
        .await
    }

    pub async fn create_custom_monitor(
        &self,
        record: NewCustomMonitorRecord,
        actor_user_id: i64,
    ) -> Result<CustomMonitorRecord, AuthError> {
        self.create_custom_monitor_with_envelope(record, actor_user_id, None)
            .await
    }

    pub async fn create_custom_monitor_with_password(
        &self,
        mut record: NewCustomMonitorRecord,
        actor_user_id: i64,
        mut password: String,
    ) -> Result<CustomMonitorRecord, AuthError> {
        let envelope = self.seal_secret(
            &custom_monitor_secret_aad(
                &record.credential_id,
                &record.connection_id,
                &record.credential_username,
            ),
            &password,
        );
        password.zeroize();
        let envelope = envelope?;
        record.credential_secret_source = SEALED_SECRET_MARKER.into();
        self.create_custom_monitor_with_envelope(record, actor_user_id, Some(envelope))
            .await
    }

    async fn create_custom_monitor_with_envelope(
        &self,
        record: NewCustomMonitorRecord,
        actor_user_id: i64,
        envelope: Option<SealedCredential>,
    ) -> Result<CustomMonitorRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity(&transaction)?;
            let parent: Option<(String, String, String)> = transaction
                .query_row(
                    "SELECT project_id, engine, username FROM connections WHERE id = ?1",
                    [&record.connection_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let Some((parent_project, parent_engine, parent_username)) = parent else {
                return Err(AuthError::ConnectionNotFound);
            };
            if parent_project != record.project_id
                || !matches!(parent_engine.as_str(), "postgresql" | "mssql")
                || parent_username == record.credential_username
                || record.definition.validate().is_err()
                || record
                    .threshold
                    .as_ref()
                    .is_some_and(|threshold| {
                        threshold.validate().is_err()
                            || !threshold.matches_definition(&record.definition)
                    })
            {
                return Err(AuthError::CustomMonitorStateChanged);
            }
            let existing: i64 = transaction.query_row(
                "SELECT COUNT(*) FROM custom_monitors WHERE connection_id = ?1",
                [&record.connection_id],
                |row| row.get(0),
            )?;
            if existing >= 8 {
                return Err(AuthError::CustomMonitorLimitReached);
            }
            let now = Utc::now().timestamp();
            transaction.execute(
                "INSERT INTO custom_monitor_credentials (id, connection_id, username, secret_source, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
                params![
                    &record.credential_id,
                    &record.connection_id,
                    &record.credential_username,
                    &record.credential_secret_source,
                    now,
                ],
            )?;
            if let Some(envelope) = envelope {
                transaction.execute(
                    "INSERT INTO custom_monitor_credential_secrets (credential_id, format_version, key_id, nonce, ciphertext, created_at, updated_at) VALUES (?1, 1, ?2, ?3, ?4, ?5, ?5)",
                    params![
                        &record.credential_id,
                        envelope.key_id,
                        envelope.nonce.as_slice(),
                        envelope.ciphertext,
                        now,
                    ],
                )?;
            }
            let threshold_json = record
                .threshold
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            transaction.execute(
                "INSERT INTO custom_monitors (id, project_id, connection_id, credential_id, name, schema_name, table_name, time_column, definition_json, interval_seconds, threshold_json, status, revision, schedule_generation, tested_generation, test_generation, source_epoch, last_checked_at, next_run_at, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'pending', 1, 1, NULL, 0, NULL, NULL, NULL, ?12, ?12)",
                params![
                    &record.id,
                    &record.project_id,
                    &record.connection_id,
                    &record.credential_id,
                    &record.name,
                    &record.schema_name,
                    &record.table_name,
                    &record.time_column,
                    serde_json::to_string(&record.definition)?,
                    record.interval_seconds as i64,
                    threshold_json,
                    now,
                ],
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "custom_monitor_created",
                &record.id,
                1,
                "accepted",
                None,
            )?;
            let created = transaction.query_row(
                &custom_monitor_select("WHERE custom_monitors.id = ?1"),
                [&record.id],
                custom_monitor_record_from_row,
            )?;
            transaction.commit()?;
            Ok(created)
        })
        .await
    }

    pub async fn rotate_custom_monitor_credential(
        &self,
        monitor_id: String,
        expected_revision: u64,
        username: String,
        mut password: String,
        actor_user_id: i64,
    ) -> Result<CustomMonitorRecord, AuthError> {
        let current = self.custom_monitor(monitor_id.clone()).await?;
        let envelope = self.seal_secret(
            &custom_monitor_secret_aad(&current.credential_id, &current.connection_id, &username),
            &password,
        );
        password.zeroize();
        let envelope = envelope?;
        let service = self.clone();
        run_blocking(move || {
            let mut database = service.lock_connection()?;
            let transaction =
                database.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity(&transaction)?;
            let now = Utc::now().timestamp();
            let updated = transaction.execute(
                "UPDATE custom_monitors SET status = 'pending', revision = revision + 1, schedule_generation = schedule_generation + 1, tested_generation = NULL, test_generation = test_generation + 1, source_epoch = NULL, last_checked_at = NULL, next_run_at = NULL, updated_at = ?1 WHERE id = ?2 AND revision = ?3",
                params![now, &monitor_id, expected_revision as i64],
            )?;
            if updated == 0 {
                return Err(custom_monitor_transition_error(&transaction, &monitor_id)?);
            }
            transaction.execute(
                "UPDATE custom_monitor_credentials SET username = ?1, secret_source = ?2, updated_at = ?3 WHERE id = ?4",
                params![&username, SEALED_SECRET_MARKER, now, &current.credential_id],
            )?;
            transaction.execute(
                "INSERT INTO custom_monitor_credential_secrets (credential_id, format_version, key_id, nonce, ciphertext, created_at, updated_at) VALUES (?1, 1, ?2, ?3, ?4, ?5, ?5) ON CONFLICT(credential_id) DO UPDATE SET format_version = 1, key_id = excluded.key_id, nonce = excluded.nonce, ciphertext = excluded.ciphertext, updated_at = excluded.updated_at",
                params![&current.credential_id, envelope.key_id, envelope.nonce.as_slice(), envelope.ciphertext, now],
            )?;
            transaction.execute(
                "DELETE FROM custom_monitor_run_journal WHERE monitor_id = ?1",
                [&monitor_id],
            )?;
            let monitor = transaction.query_row(
                &custom_monitor_select("WHERE custom_monitors.id = ?1"),
                [&monitor_id],
                custom_monitor_record_from_row,
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "custom_monitor_credential_rotated",
                &monitor_id,
                monitor.revision,
                "accepted",
                None,
            )?;
            transaction.commit()?;
            Ok(monitor)
        })
        .await
    }

    pub async fn delete_custom_monitor_credential(
        &self,
        monitor_id: String,
        expected_revision: u64,
        actor_user_id: i64,
    ) -> Result<CustomMonitorRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut database = service.lock_connection()?;
            let transaction =
                database.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity_with_limit(
                &transaction,
                CONTROL_AUDIT_MAX_ROWS + CONTROL_AUDIT_DISABLE_RESERVE_ROWS,
            )?;
            let now = Utc::now().timestamp();
            let credential_id = transaction
                .query_row(
                    "SELECT credential_id FROM custom_monitors WHERE id = ?1 AND revision = ?2",
                    params![&monitor_id, expected_revision as i64],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            let Some(credential_id) = credential_id else {
                return Err(custom_monitor_transition_error(&transaction, &monitor_id)?);
            };
            transaction.execute(
                "UPDATE custom_monitors SET status = 'credential_missing', revision = revision + 1, schedule_generation = schedule_generation + 1, tested_generation = NULL, test_generation = test_generation + 1, source_epoch = NULL, last_checked_at = NULL, next_run_at = NULL, updated_at = ?1 WHERE id = ?2 AND revision = ?3",
                params![now, &monitor_id, expected_revision as i64],
            )?;
            transaction.execute(
                "UPDATE custom_monitor_credentials SET secret_source = 'missing:v1', updated_at = ?1 WHERE id = ?2",
                params![now, &credential_id],
            )?;
            transaction.execute(
                "DELETE FROM custom_monitor_credential_secrets WHERE credential_id = ?1",
                [&credential_id],
            )?;
            transaction.execute(
                "DELETE FROM custom_monitor_run_journal WHERE monitor_id = ?1",
                [&monitor_id],
            )?;
            let monitor = transaction.query_row(
                &custom_monitor_select("WHERE custom_monitors.id = ?1"),
                [&monitor_id],
                custom_monitor_record_from_row,
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "custom_monitor_credential_deleted",
                &monitor_id,
                monitor.revision,
                "accepted",
                None,
            )?;
            transaction.commit()?;
            Ok(monitor)
        })
        .await
    }

    pub async fn custom_monitor(
        &self,
        monitor_id: String,
    ) -> Result<CustomMonitorRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection
                .query_row(
                    &custom_monitor_select("WHERE custom_monitors.id = ?1"),
                    [&monitor_id],
                    custom_monitor_record_from_row,
                )
                .optional()?
                .ok_or(AuthError::CustomMonitorNotFound)
        })
        .await
    }

    pub async fn custom_monitor_with_credential(
        &self,
        monitor_id: String,
    ) -> Result<(CustomMonitorRecord, CustomMonitorCredentialRecord), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            let monitor = connection
                .query_row(
                    &custom_monitor_select("WHERE custom_monitors.id = ?1"),
                    [&monitor_id],
                    custom_monitor_record_from_row,
                )
                .optional()?
                .ok_or(AuthError::CustomMonitorNotFound)?;
            let credential = connection.query_row(
                "SELECT id, connection_id, username, secret_source FROM custom_monitor_credentials WHERE id = ?1",
                [&monitor.credential_id],
                custom_monitor_credential_from_row,
            )?;
            Ok((monitor, credential))
        })
        .await
    }

    pub async fn list_custom_monitors_for_access(
        &self,
        allowed_project_ids: Option<Vec<String>>,
        allowed_resource_ids: Option<Vec<String>>,
        limit: usize,
    ) -> Result<Vec<CustomMonitorRecord>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            if allowed_project_ids.as_ref().is_some_and(Vec::is_empty)
                || allowed_resource_ids.as_ref().is_some_and(Vec::is_empty)
            {
                return Ok(Vec::new());
            }
            let mut clauses = Vec::new();
            let mut values = Vec::<rusqlite::types::Value>::new();
            if let Some(projects) = allowed_project_ids {
                let placeholders = (0..projects.len())
                    .map(|_| "?")
                    .collect::<Vec<_>>()
                    .join(",");
                clauses.push(format!("custom_monitors.project_id IN ({placeholders})"));
                values.extend(projects.into_iter().map(rusqlite::types::Value::from));
            }
            if let Some(resources) = allowed_resource_ids {
                let placeholders = (0..resources.len())
                    .map(|_| "?")
                    .collect::<Vec<_>>()
                    .join(",");
                clauses.push(format!("custom_monitors.connection_id IN ({placeholders})"));
                values.extend(resources.into_iter().map(rusqlite::types::Value::from));
            }
            let where_clause = if clauses.is_empty() {
                String::new()
            } else {
                format!("WHERE {}", clauses.join(" AND "))
            };
            values.push(rusqlite::types::Value::from(limit.clamp(1, 1_000) as i64));
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(&format!(
                "{} ORDER BY custom_monitors.project_id, custom_monitors.name LIMIT ?",
                custom_monitor_select(&where_clause)
            ))?;
            statement
                .query_map(
                    rusqlite::params_from_iter(values),
                    custom_monitor_record_from_row,
                )?
                .collect::<Result<Vec<_>, _>>()
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn begin_custom_monitor_test(
        &self,
        monitor_id: String,
        expected_revision: u64,
        actor_user_id: i64,
    ) -> Result<(CustomMonitorRecord, CustomMonitorCredentialRecord, i64), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity(&transaction)?;
            let updated = transaction.execute(
                "UPDATE custom_monitors SET status = 'pending', tested_generation = NULL, source_epoch = NULL, last_checked_at = ?1, test_generation = test_generation + 1, updated_at = ?1 WHERE id = ?2 AND revision = ?3 AND status IN ('pending', 'tested', 'disabled')",
                params![Utc::now().timestamp(), &monitor_id, expected_revision as i64],
            )?;
            if updated == 0 {
                return Err(custom_monitor_transition_error(&transaction, &monitor_id)?);
            }
            let (monitor, test_generation) = transaction.query_row(
                &format!("SELECT {}, custom_monitors.test_generation FROM custom_monitors WHERE custom_monitors.id = ?1", custom_monitor_columns()),
                [&monitor_id],
                |row| Ok((custom_monitor_record_from_row(row)?, row.get(18)?)),
            )?;
            let credential = transaction.query_row(
                "SELECT id, connection_id, username, secret_source FROM custom_monitor_credentials WHERE id = ?1",
                [&monitor.credential_id],
                custom_monitor_credential_from_row,
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "custom_monitor_test_started",
                &monitor_id,
                monitor.revision,
                "accepted",
                None,
            )?;
            transaction.commit()?;
            Ok((monitor, credential, test_generation))
        })
        .await
    }

    pub async fn custom_monitor_test_is_current(
        &self,
        monitor_id: String,
        test_generation: i64,
        revision: u64,
        schedule_generation: u64,
    ) -> Result<bool, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM custom_monitors WHERE id = ?1 AND status = 'pending' AND test_generation = ?2 AND revision = ?3 AND schedule_generation = ?4)",
                    params![
                        monitor_id,
                        test_generation,
                        revision as i64,
                        schedule_generation as i64
                    ],
                    |row| row.get(0),
                )
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn complete_custom_monitor_test(
        &self,
        monitor_id: String,
        test_generation: i64,
        schedule_generation: u64,
        source_epoch: String,
        actor_user_id: i64,
    ) -> Result<(CustomMonitorRecord, bool), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity(&transaction)?;
            let now = Utc::now().timestamp();
            let updated = transaction.execute(
                "UPDATE custom_monitors SET status = 'tested', tested_generation = schedule_generation, source_epoch = ?1, last_checked_at = ?2, updated_at = ?2 WHERE id = ?3 AND status = 'pending' AND test_generation = ?4 AND schedule_generation = ?5",
                params![source_epoch, now, &monitor_id, test_generation, schedule_generation as i64],
            )?;
            let monitor = transaction
                .query_row(
                    &custom_monitor_select("WHERE custom_monitors.id = ?1"),
                    [&monitor_id],
                    custom_monitor_record_from_row,
                )
                .optional()?
                .ok_or(AuthError::CustomMonitorNotFound)?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "custom_monitor_test_completed",
                &monitor_id,
                monitor.revision,
                if updated == 1 { "accepted" } else { "superseded" },
                (updated == 0).then_some("state_changed"),
            )?;
            transaction.commit()?;
            Ok((monitor, updated == 1))
        })
        .await
    }

    pub async fn record_custom_monitor_test_failure(
        &self,
        monitor_id: String,
        test_generation: i64,
        actor_user_id: i64,
        reason_code: String,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity(&transaction)?;
            let revision: Option<i64> = transaction
                .query_row(
                    "SELECT revision FROM custom_monitors WHERE id = ?1",
                    [&monitor_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(revision) = revision else {
                return Err(AuthError::CustomMonitorNotFound);
            };
            transaction.execute(
                "UPDATE custom_monitors SET last_checked_at = ?1, updated_at = ?1 WHERE id = ?2 AND status = 'pending' AND test_generation = ?3",
                params![Utc::now().timestamp(), &monitor_id, test_generation],
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                "custom_monitor_test_completed",
                &monitor_id,
                nonnegative_u64(revision, 0)?,
                "rejected",
                Some(&reason_code),
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn set_custom_monitor_enabled(
        &self,
        monitor_id: String,
        expected_revision: u64,
        enabled: bool,
        actor_user_id: i64,
    ) -> Result<CustomMonitorRecord, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            ensure_audit_capacity_with_limit(
                &transaction,
                if enabled {
                    CONTROL_AUDIT_MAX_ROWS
                } else {
                    CONTROL_AUDIT_MAX_ROWS + CONTROL_AUDIT_DISABLE_RESERVE_ROWS
                },
            )?;
            let now = Utc::now().timestamp();
            let updated = if enabled {
                transaction.execute(
                    "UPDATE custom_monitors SET status = 'enabled', revision = revision + 1, next_run_at = ?1, updated_at = ?1 WHERE id = ?2 AND revision = ?3 AND tested_generation = schedule_generation AND status IN ('tested', 'disabled')",
                    params![now, &monitor_id, expected_revision as i64],
                )?
            } else {
                transaction.execute(
                    "UPDATE custom_monitors SET status = 'disabled', revision = revision + 1, schedule_generation = schedule_generation + 1, tested_generation = NULL, test_generation = test_generation + 1, next_run_at = NULL, updated_at = ?1 WHERE id = ?2 AND revision = ?3 AND status <> 'disabled'",
                    params![now, &monitor_id, expected_revision as i64],
                )?
            };
            if updated == 0 {
                let exists: Option<(i64, i64, Option<i64>, String)> = transaction
                    .query_row(
                        "SELECT revision, schedule_generation, tested_generation, status FROM custom_monitors WHERE id = ?1",
                        [&monitor_id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                    )
                    .optional()?;
                let Some((revision, generation, tested_generation, status)) = exists else {
                    return Err(AuthError::CustomMonitorNotFound);
                };
                if enabled
                    && revision == expected_revision as i64
                    && (tested_generation != Some(generation)
                        || !matches!(status.as_str(), "tested" | "disabled"))
                {
                    return Err(AuthError::CustomMonitorNotTested);
                }
                return Err(AuthError::CustomMonitorStateChanged);
            }
            if !enabled {
                transaction.execute(
                    "DELETE FROM custom_monitor_run_journal WHERE monitor_id = ?1",
                    [&monitor_id],
                )?;
            }
            let monitor = transaction.query_row(
                &custom_monitor_select("WHERE custom_monitors.id = ?1"),
                [&monitor_id],
                custom_monitor_record_from_row,
            )?;
            append_audit_event(
                &transaction,
                Some(actor_user_id),
                if enabled {
                    "custom_monitor_enabled"
                } else {
                    "custom_monitor_disabled"
                },
                &monitor_id,
                monitor.revision,
                "accepted",
                None,
            )?;
            transaction.commit()?;
            Ok(monitor)
        })
        .await
    }

    pub async fn claim_due_custom_monitors(
        &self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<DueCustomMonitor>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute(
                "DELETE FROM custom_monitor_run_journal WHERE NOT EXISTS (SELECT 1 FROM custom_monitors WHERE custom_monitors.id = custom_monitor_run_journal.monitor_id AND custom_monitors.status = 'enabled' AND custom_monitors.schedule_generation = custom_monitor_run_journal.schedule_generation)",
                [],
            )?;
            let journal_count: i64 = transaction.query_row(
                "SELECT COUNT(*) FROM custom_monitor_run_journal",
                [],
                |row| row.get(0),
            )?;
            let maximum = limit.clamp(1, 100);
            let recovered = {
                let mut statement = transaction.prepare(&format!(
                    "SELECT {}, journal.scheduled_at, journal.missed_intervals, journal.run_id, journal.blocked_reason, journal.state, journal.result_payload FROM custom_monitors JOIN custom_monitor_run_journal journal ON journal.monitor_id = custom_monitors.id WHERE custom_monitors.status = 'enabled' AND custom_monitors.schedule_generation = journal.schedule_generation ORDER BY journal.created_at, journal.monitor_id LIMIT ?1",
                    custom_monitor_columns()
                ))?;
                statement
                    .query_map([maximum as i64], |row| {
                        let scheduled_at: i64 = row.get(18)?;
                        let missed_intervals = nonnegative_u64(row.get(19)?, 19)?;
                        Ok((
                            custom_monitor_record_from_row(row)?,
                            DateTime::from_timestamp(scheduled_at, 0).unwrap_or(now),
                            u32::try_from(missed_intervals).unwrap_or(u32::MAX),
                            row.get::<_, String>(20)?,
                            row.get::<_, Option<String>>(21)?,
                            row.get::<_, String>(22)?,
                            row.get::<_, Option<String>>(23)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut due = Vec::with_capacity(maximum);
            for (
                monitor,
                scheduled_at,
                missed_intervals,
                run_id,
                blocked_reason,
                journal_state,
                result_payload,
            ) in recovered
            {
                let credential = transaction.query_row(
                    "SELECT id, connection_id, username, secret_source FROM custom_monitor_credentials WHERE id = ?1",
                    [&monitor.credential_id],
                    custom_monitor_credential_from_row,
                )?;
                let result = result_payload
                    .map(|payload| serde_json::from_str(&payload))
                    .transpose()?;
                if result
                    .as_ref()
                    .is_some_and(|run: &CustomMonitorRun| run.validate().is_err())
                {
                    return Err(AuthError::CorruptCustomMonitorJournal);
                }
                due.push(DueCustomMonitor {
                    monitor,
                    credential,
                    run_id,
                    scheduled_at,
                    missed_intervals,
                    blocked_reason,
                    journal_state,
                    result,
                });
            }
            let remaining = custom_monitor_claim_capacity(
                journal_count,
                maximum.saturating_sub(due.len()),
            );
            if remaining == 0 {
                transaction.commit()?;
                return Ok(due);
            }
            let mut statement = transaction.prepare(&format!(
                "{} ORDER BY custom_monitors.next_run_at, custom_monitors.id LIMIT ?2",
                custom_monitor_select("WHERE custom_monitors.status = 'enabled' AND custom_monitors.next_run_at <= ?1 AND NOT EXISTS (SELECT 1 FROM custom_monitor_run_journal journal WHERE journal.monitor_id = custom_monitors.id)")
            ))?;
            let monitors = statement
                .query_map(
                    params![now.timestamp(), remaining as i64],
                    custom_monitor_record_from_row,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            drop(statement);
            for monitor in monitors {
                let interval = i64::try_from(monitor.interval_seconds).unwrap_or(i64::MAX);
                let scheduled_at = monitor.next_run_at.unwrap_or(now);
                let delay = now
                    .timestamp()
                    .saturating_sub(scheduled_at.timestamp())
                    .max(0);
                let missed = (delay / interval).min(i64::from(u32::MAX)) as u32;
                let occurrence = scheduled_at
                    .timestamp()
                    .saturating_add(i64::from(missed).saturating_mul(interval));
                let run_id = format!(
                    "count:{}:{}:{}",
                    monitor.id, monitor.schedule_generation, occurrence
                );
                transaction.execute(
                    "INSERT INTO custom_monitor_run_journal (monitor_id, run_id, schedule_generation, scheduled_at, missed_intervals, blocked_reason, state, result_payload, created_at) VALUES (?1, ?2, ?3, ?4, ?5, NULL, 'claimed', NULL, ?6)",
                    params![
                        &monitor.id,
                        &run_id,
                        monitor.schedule_generation as i64,
                        occurrence,
                        i64::from(missed),
                        now.timestamp(),
                    ],
                )?;
                transaction.execute(
                    "UPDATE custom_monitors SET next_run_at = ?1 WHERE id = ?2 AND status = 'enabled' AND schedule_generation = ?3",
                    params![next_aligned_custom_monitor_run(now.timestamp(), interval), &monitor.id, monitor.schedule_generation as i64],
                )?;
                let credential = transaction.query_row(
                    "SELECT id, connection_id, username, secret_source FROM custom_monitor_credentials WHERE id = ?1",
                    [&monitor.credential_id],
                    custom_monitor_credential_from_row,
                )?;
                due.push(DueCustomMonitor {
                    monitor,
                    credential,
                    run_id,
                    scheduled_at: DateTime::from_timestamp(occurrence, 0).unwrap_or(now),
                    missed_intervals: missed,
                    blocked_reason: None,
                    journal_state: "claimed".into(),
                    result: None,
                });
            }
            transaction.commit()?;
            Ok(due)
        })
        .await
    }

    pub async fn custom_monitor_run_is_current(
        &self,
        monitor_id: String,
        run_id: String,
        schedule_generation: u64,
    ) -> Result<bool, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM custom_monitors JOIN custom_monitor_run_journal ON custom_monitor_run_journal.monitor_id = custom_monitors.id WHERE custom_monitors.id = ?1 AND custom_monitors.status = 'enabled' AND custom_monitors.schedule_generation = ?2 AND custom_monitor_run_journal.run_id = ?3 AND custom_monitor_run_journal.schedule_generation = ?2)",
                    params![monitor_id, schedule_generation as i64, run_id],
                    |row| row.get(0),
                )
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn mark_custom_monitor_run_blocked(
        &self,
        monitor_id: String,
        run_id: String,
        reason_code: String,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection.execute(
                "UPDATE custom_monitor_run_journal SET blocked_reason = ?1, state = 'blocked' WHERE monitor_id = ?2 AND run_id = ?3 AND state = 'claimed'",
                params![reason_code, monitor_id, run_id],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn mark_custom_monitor_run_started(
        &self,
        monitor_id: String,
        run_id: String,
        schedule_generation: u64,
    ) -> Result<bool, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            Ok(connection.execute(
                "UPDATE custom_monitor_run_journal SET state = 'started' WHERE monitor_id = ?1 AND run_id = ?2 AND schedule_generation = ?3 AND state = 'claimed' AND EXISTS (SELECT 1 FROM custom_monitors WHERE custom_monitors.id = ?1 AND custom_monitors.status = 'enabled' AND custom_monitors.schedule_generation = ?3)",
                params![monitor_id, run_id, schedule_generation as i64],
            )? == 1)
        })
        .await
    }

    pub async fn save_custom_monitor_run_result(
        &self,
        run: CustomMonitorRun,
    ) -> Result<bool, AuthError> {
        run.validate()
            .map_err(|_| AuthError::CustomMonitorStateChanged)?;
        let service = self.clone();
        run_blocking(move || {
            let payload = serde_json::to_string(&run)?;
            let connection = service.lock_connection()?;
            Ok(connection.execute(
                "UPDATE custom_monitor_run_journal SET state = 'result', result_payload = ?1 WHERE monitor_id = ?2 AND run_id = ?3 AND schedule_generation = ?4 AND state IN ('started', 'blocked') AND EXISTS (SELECT 1 FROM custom_monitors WHERE custom_monitors.id = ?2 AND custom_monitors.status = 'enabled' AND custom_monitors.schedule_generation = ?4)",
                params![payload, run.monitor_id, run.run_id, run.schedule_generation as i64],
            )? == 1)
        })
        .await
    }

    pub async fn complete_custom_monitor_run(
        &self,
        monitor_id: String,
        run_id: String,
        schedule_generation: u64,
        suspend_reason: Option<String>,
    ) -> Result<bool, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let suspended = if let Some(suspend_reason) = suspend_reason {
                ensure_audit_capacity_with_limit(
                    &transaction,
                    CONTROL_AUDIT_MAX_ROWS + CONTROL_AUDIT_DISABLE_RESERVE_ROWS,
                )?;
                let updated = transaction.execute(
                    "UPDATE custom_monitors SET status = 'disabled', revision = revision + 1, schedule_generation = schedule_generation + 1, tested_generation = NULL, test_generation = test_generation + 1, next_run_at = NULL, updated_at = ?1 WHERE id = ?2 AND status = 'enabled' AND schedule_generation = ?3 AND EXISTS (SELECT 1 FROM custom_monitor_run_journal WHERE monitor_id = ?2 AND run_id = ?4 AND state = 'result')",
                    params![Utc::now().timestamp(), &monitor_id, schedule_generation as i64, &run_id],
                )?;
                if updated == 1 {
                    let revision: i64 = transaction.query_row(
                        "SELECT revision FROM custom_monitors WHERE id = ?1",
                        [&monitor_id],
                        |row| row.get(0),
                    )?;
                    append_audit_event(
                        &transaction,
                        None,
                        "custom_monitor_suspended",
                        &monitor_id,
                        nonnegative_u64(revision, 0)?,
                        "accepted",
                        Some(&suspend_reason),
                    )?;
                }
                updated == 1
            } else {
                false
            };
            transaction.execute(
                "DELETE FROM custom_monitor_run_journal WHERE monitor_id = ?1 AND run_id = ?2",
                params![monitor_id, run_id],
            )?;
            transaction.commit()?;
            Ok(suspended)
        })
        .await
    }

    pub async fn list_control_audit_events(
        &self,
        resource_id: String,
        limit: usize,
    ) -> Result<Vec<ControlAuditEvent>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(
                "SELECT id, occurred_at, actor_user_id, action, resource_id, revision, outcome, reason_code FROM control_audit_events WHERE resource_id = ?1 ORDER BY id DESC LIMIT ?2",
            )?;
            statement
                .query_map(
                    params![resource_id, limit.clamp(1, 1_000) as i64],
                    |row| {
                        let occurred_at: i64 = row.get(1)?;
                        let revision: i64 = row.get(5)?;
                        Ok(ControlAuditEvent {
                            id: row.get(0)?,
                            occurred_at: DateTime::from_timestamp(occurred_at, 0)
                                .unwrap_or_else(Utc::now),
                            actor_user_id: row.get(2)?,
                            action: row.get(3)?,
                            resource_id: row.get(4)?,
                            revision: u64::try_from(revision).unwrap_or_default(),
                            outcome: row.get(6)?,
                            reason_code: row.get(7)?,
                        })
                    },
                )?
                .collect::<Result<Vec<_>, _>>()
                .map_err(AuthError::from)
        })
        .await
    }

    pub async fn save_collector_health(
        &self,
        health: CollectorTargetHealth,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let resource_id = health.scope.instance_id.clone();
            let payload = serde_json::to_string(&health)?;
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute(
                "INSERT INTO collector_target_health (resource_id, payload, updated_at) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(resource_id) DO UPDATE SET payload = excluded.payload, updated_at = excluded.updated_at",
                params![&resource_id, payload, Utc::now().timestamp()],
            )?;
            transaction.execute(
                "DELETE FROM collector_health_quarantine WHERE resource_id = ?1",
                params![resource_id],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn list_collector_health(&self) -> Result<Vec<CollectorTargetHealth>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let mut connection = service.lock_connection()?;
            let quarantined: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM collector_health_quarantine)",
                [],
                |row| row.get(0),
            )?;
            if quarantined {
                return Err(AuthError::CorruptCollectorCheckpoint);
            }
            let rows = {
                let mut statement = connection.prepare(
                    "SELECT resource_id, payload FROM collector_target_health ORDER BY resource_id",
                )?;
                statement
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut health = Vec::with_capacity(rows.len());
            let mut corrupt = false;
            for (resource_id, payload) in rows {
                match serde_json::from_str(&payload) {
                    Ok(value) => health.push(value),
                    Err(error) => {
                        transaction.execute(
                            "INSERT INTO collector_health_quarantine (resource_id, payload, quarantined_at, reason) VALUES (?1, ?2, ?3, ?4) \
                             ON CONFLICT(resource_id) DO UPDATE SET payload = excluded.payload, quarantined_at = excluded.quarantined_at, reason = excluded.reason",
                            params![resource_id, payload, Utc::now().timestamp(), error.to_string()],
                        )?;
                        transaction.execute(
                            "DELETE FROM collector_target_health WHERE resource_id = ?1",
                            params![resource_id],
                        )?;
                        corrupt = true;
                    }
                }
            }
            transaction.commit()?;
            if corrupt {
                Err(AuthError::CorruptCollectorCheckpoint)
            } else {
                Ok(health)
            }
        })
        .await
    }

    pub async fn append_collection_run(
        &self,
        evidence: CollectionRunEvidence,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let payload = serde_json::to_string(&evidence)?;
            let resource_id = evidence.scope.instance_id.clone();
            let project_id = evidence.scope.project_id.clone();
            let completed_at = evidence.completed_at.timestamp();
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute(
                "INSERT OR IGNORE INTO collection_run_evidence (run_id, resource_id, project_id, completed_at, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![evidence.run_id, resource_id, project_id, completed_at, payload],
            )?;
            transaction.execute(
                "DELETE FROM collection_run_evidence WHERE completed_at < ?1",
                params![(Utc::now() - Duration::days(COLLECTION_RUN_RETENTION_DAYS)).timestamp()],
            )?;
            transaction.execute(
                "DELETE FROM collection_run_evidence WHERE resource_id = ?1 AND run_id IN (SELECT run_id FROM collection_run_evidence WHERE resource_id = ?1 ORDER BY completed_at DESC, run_id DESC LIMIT -1 OFFSET ?2)",
                params![resource_id, COLLECTION_RUNS_PER_RESOURCE as i64],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn save_collector_result(
        &self,
        health: CollectorTargetHealth,
        evidence: CollectionRunEvidence,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let health_resource_id = health.scope.instance_id.clone();
            if evidence.scope.instance_id != health_resource_id {
                return Err(AuthError::CorruptCollectorCheckpoint);
            }
            let health_payload = serde_json::to_string(&health)?;
            let run_payload = serde_json::to_string(&evidence)?;
            let project_id = evidence.scope.project_id.clone();
            let completed_at = evidence.completed_at.timestamp();
            let run_id = evidence.run_id.clone();
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute(
                "INSERT INTO collector_target_health (resource_id, payload, updated_at) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(resource_id) DO UPDATE SET payload = excluded.payload, updated_at = excluded.updated_at",
                params![&health_resource_id, health_payload, Utc::now().timestamp()],
            )?;
            transaction.execute(
                "DELETE FROM collector_health_quarantine WHERE resource_id = ?1",
                params![&health_resource_id],
            )?;
            transaction.execute(
                "INSERT OR IGNORE INTO collection_run_evidence (run_id, resource_id, project_id, completed_at, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![run_id, &health_resource_id, project_id, completed_at, run_payload],
            )?;
            transaction.execute(
                "DELETE FROM collection_run_evidence WHERE completed_at < ?1",
                params![(Utc::now() - Duration::days(COLLECTION_RUN_RETENTION_DAYS)).timestamp()],
            )?;
            transaction.execute(
                "DELETE FROM collection_run_evidence WHERE resource_id = ?1 AND run_id IN (SELECT run_id FROM collection_run_evidence WHERE resource_id = ?1 ORDER BY completed_at DESC, run_id DESC LIMIT -1 OFFSET ?2)",
                params![health_resource_id, COLLECTION_RUNS_PER_RESOURCE as i64],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn list_collection_runs(
        &self,
        allowed_project_ids: Option<Vec<String>>,
        allowed_resource_ids: Option<Vec<String>>,
        limit: usize,
    ) -> Result<Vec<CollectionRunEvidence>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            if allowed_project_ids.as_ref().is_some_and(Vec::is_empty)
                || allowed_resource_ids.as_ref().is_some_and(Vec::is_empty)
            {
                return Ok(Vec::new());
            }
            let mut clauses = Vec::new();
            let mut values = Vec::<rusqlite::types::Value>::new();
            if let Some(projects) = allowed_project_ids {
                let placeholders = (0..projects.len()).map(|_| "?").collect::<Vec<_>>().join(",");
                clauses.push(format!("project_id IN ({placeholders})"));
                values.extend(projects.into_iter().map(rusqlite::types::Value::from));
            }
            if let Some(resources) = allowed_resource_ids {
                let placeholders = (0..resources.len()).map(|_| "?").collect::<Vec<_>>().join(",");
                clauses.push(format!("resource_id IN ({placeholders})"));
                values.extend(resources.into_iter().map(rusqlite::types::Value::from));
            }
            let where_clause = if clauses.is_empty() {
                String::new()
            } else {
                format!("WHERE {}", clauses.join(" AND "))
            };
            values.push(rusqlite::types::Value::from(limit.clamp(1, 1_000) as i64));
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(&format!(
                "SELECT payload FROM collection_run_evidence {where_clause} ORDER BY completed_at DESC, run_id DESC LIMIT ?"
            ))?;
            let payloads = statement
                .query_map(rusqlite::params_from_iter(values), |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            payloads
                .into_iter()
                .map(|payload| serde_json::from_str(&payload).map_err(AuthError::from))
                .collect()
        })
        .await
    }

    pub async fn save_collection_gap(
        &self,
        evidence: QueryCollectionEvidence,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let payload = serde_json::to_string(&evidence)?;
            let mut connection = service.lock_connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let exists: bool = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM collection_gap_journal WHERE resource_id = ?1)",
                params![evidence.scope.instance_id],
                |row| row.get(0),
            )?;
            let row_count: i64 = transaction.query_row(
                "SELECT COUNT(*) FROM collection_gap_journal",
                [],
                |row| row.get(0),
            )?;
            if !exists && row_count >= COLLECTION_GAP_MAX_ROWS {
                return Err(AuthError::JournalSaturated);
            }
            transaction.execute(
                "INSERT INTO collection_gap_journal (resource_id, collection_id, payload, created_at) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(resource_id) DO UPDATE SET collection_id = excluded.collection_id, payload = excluded.payload, created_at = excluded.created_at",
                params![evidence.scope.instance_id, evidence.collection_id, payload, Utc::now().timestamp()],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn list_collection_gaps(&self) -> Result<Vec<QueryCollectionEvidence>, AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            let mut statement = connection.prepare(
                "SELECT payload FROM collection_gap_journal ORDER BY created_at, resource_id",
            )?;
            let payloads = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            payloads
                .into_iter()
                .map(|payload| serde_json::from_str(&payload).map_err(AuthError::from))
                .collect()
        })
        .await
    }

    pub async fn delete_collection_gap(
        &self,
        resource_id: String,
        collection_id: String,
    ) -> Result<(), AuthError> {
        let service = self.clone();
        run_blocking(move || {
            let connection = service.lock_connection()?;
            connection.execute(
                "DELETE FROM collection_gap_journal WHERE resource_id = ?1 AND collection_id = ?2",
                params![resource_id, collection_id],
            )?;
            Ok(())
        })
        .await
    }

    fn lock_connection(&self) -> Result<MutexGuard<'_, Connection>, AuthError> {
        self.connection.lock().map_err(|_| AuthError::LockPoisoned)
    }
}

impl CredentialCipher {
    fn new(
        active_key_id: String,
        keys: Vec<(String, [u8; CREDENTIAL_KEY_BYTES])>,
    ) -> Result<Self, AuthError> {
        if keys.is_empty() || keys.len() > 4 || !valid_key_id(&active_key_id) {
            return Err(AuthError::InvalidCredentialKey);
        }
        let mut ciphers = HashMap::with_capacity(keys.len());
        for (key_id, mut key) in keys {
            if !valid_key_id(&key_id) {
                key.zeroize();
                return Err(AuthError::InvalidCredentialKey);
            }
            let cipher = XChaCha20Poly1305::new((&key).into());
            key.zeroize();
            if ciphers.insert(key_id, cipher).is_some() {
                return Err(AuthError::InvalidCredentialKey);
            }
        }
        if !ciphers.contains_key(&active_key_id) {
            return Err(AuthError::InvalidCredentialKey);
        }
        Ok(Self {
            active_key_id,
            ciphers,
        })
    }

    fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<SealedCredential, AuthError> {
        let mut nonce_bytes = [0_u8; CREDENTIAL_NONCE_BYTES];
        rand_core::OsRng.fill_bytes(&mut nonce_bytes);
        let cipher = self
            .ciphers
            .get(&self.active_key_id)
            .ok_or(AuthError::CredentialCipher)?;
        let ciphertext = cipher
            .encrypt(
                XNonce::from_slice(&nonce_bytes),
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| AuthError::CredentialCipher)?;
        Ok(SealedCredential {
            key_id: self.active_key_id.clone(),
            nonce: nonce_bytes,
            ciphertext,
        })
    }

    fn open(&self, aad: &[u8], envelope: &SealedCredential) -> Result<String, AuthError> {
        let cipher = self
            .ciphers
            .get(&envelope.key_id)
            .ok_or(AuthError::CredentialCipher)?;
        let plaintext = cipher
            .decrypt(
                XNonce::from_slice(&envelope.nonce),
                Payload {
                    msg: &envelope.ciphertext,
                    aad,
                },
            )
            .map_err(|_| AuthError::CredentialCipher)?;
        if plaintext.is_empty() || plaintext.len() > CREDENTIAL_SECRET_MAX_BYTES {
            return Err(AuthError::InvalidDatabaseCredential);
        }
        String::from_utf8(plaintext).map_err(|_| AuthError::CredentialCipher)
    }
}

fn valid_key_id(value: &str) -> bool {
    (1..=32).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn sealed_credential_from_row(row: &Row<'_>) -> rusqlite::Result<SealedCredential> {
    sealed_credential_from_row_at(row, 0)
}

fn sealed_credential_from_row_at(
    row: &Row<'_>,
    offset: usize,
) -> rusqlite::Result<SealedCredential> {
    let nonce = row.get::<_, Vec<u8>>(offset + 1)?;
    let ciphertext = row.get::<_, Vec<u8>>(offset + 2)?;
    if nonce.len() != CREDENTIAL_NONCE_BYTES
        || ciphertext.len() <= 16
        || ciphertext.len() > CREDENTIAL_SECRET_MAX_BYTES + 16
    {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            offset + 1,
            Type::Blob,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid credential envelope",
            )),
        ));
    }
    Ok(SealedCredential {
        key_id: row.get(offset)?,
        nonce: nonce.try_into().map_err(|_| {
            rusqlite::Error::FromSqlConversionFailure(
                offset + 1,
                Type::Blob,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "invalid credential nonce",
                )),
            )
        })?,
        ciphertext,
    })
}

fn connection_secret_aad(connection_id: &str, username: &str) -> Vec<u8> {
    format!("blackbear:connection:v1:{connection_id}:{username}").into_bytes()
}

fn custom_monitor_secret_aad(credential_id: &str, connection_id: &str, username: &str) -> Vec<u8> {
    format!("blackbear:custom-monitor:v1:{credential_id}:{connection_id}:{username}").into_bytes()
}

fn validate_credential_keyring(
    database: &Connection,
    cipher: &CredentialCipher,
) -> Result<(), AuthError> {
    let mut statement = database.prepare(
        "SELECT key_id FROM connection_credential_secrets UNION SELECT key_id FROM custom_monitor_credential_secrets LIMIT 5",
    )?;
    let key_ids = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    if key_ids.len() > 4 {
        return Err(AuthError::CredentialCipher);
    }
    for key_id in key_ids {
        if !cipher.ciphers.contains_key(&key_id) {
            return Err(AuthError::CredentialCipher);
        }
        let connection_sample = database
            .query_row(
                "SELECT connections.id, connections.username, secrets.key_id, secrets.nonce, secrets.ciphertext FROM connection_credential_secrets secrets JOIN connections ON connections.id = secrets.connection_id WHERE secrets.key_id = ?1 LIMIT 1",
                [&key_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        sealed_credential_from_row_at(row, 2)?,
                    ))
                },
            )
            .optional()?;
        let (aad, envelope) = if let Some((connection_id, username, envelope)) = connection_sample {
            (connection_secret_aad(&connection_id, &username), envelope)
        } else {
            let (credential_id, connection_id, username, envelope) = database.query_row(
                "SELECT credentials.id, credentials.connection_id, credentials.username, secrets.key_id, secrets.nonce, secrets.ciphertext FROM custom_monitor_credential_secrets secrets JOIN custom_monitor_credentials credentials ON credentials.id = secrets.credential_id WHERE secrets.key_id = ?1 LIMIT 1",
                [&key_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        sealed_credential_from_row_at(row, 3)?,
                    ))
                },
            )?;
            (
                custom_monitor_secret_aad(&credential_id, &connection_id, &username),
                envelope,
            )
        };
        let mut plaintext = cipher.open(&aad, &envelope)?;
        plaintext.zeroize();
    }
    Ok(())
}

fn migrate_custom_monitors_to_bounded_multi_monitor(
    connection: &mut Connection,
) -> Result<(), AuthError> {
    let table_sql: String = connection.query_row(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'custom_monitors'",
        [],
        |row| row.get(0),
    )?;
    if !table_sql.contains("connection_id TEXT NOT NULL UNIQUE") {
        return Ok(());
    }
    connection.execute_batch("PRAGMA foreign_keys = OFF;")?;
    let migration = connection.execute_batch(
        "BEGIN IMMEDIATE;
         DROP INDEX IF EXISTS custom_monitors_scope_status_due_idx;
         DROP TABLE IF EXISTS custom_monitor_credential_secrets;
         ALTER TABLE custom_monitor_run_journal RENAME TO custom_monitor_run_journal_single_v2;
         ALTER TABLE custom_monitors RENAME TO custom_monitors_single_v2;
         ALTER TABLE custom_monitor_credentials RENAME TO custom_monitor_credentials_single_v2;
         CREATE TABLE custom_monitor_credentials (
             id TEXT PRIMARY KEY,
             connection_id TEXT NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
             username TEXT NOT NULL,
             secret_source TEXT NOT NULL,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL,
             UNIQUE(connection_id, username)
         );
         CREATE TABLE custom_monitor_credential_secrets (
             credential_id TEXT PRIMARY KEY REFERENCES custom_monitor_credentials(id) ON DELETE CASCADE,
             format_version INTEGER NOT NULL CHECK(format_version = 1),
             key_id TEXT NOT NULL CHECK(length(key_id) BETWEEN 1 AND 32),
             nonce BLOB NOT NULL CHECK(length(nonce) = 24),
             ciphertext BLOB NOT NULL CHECK(length(ciphertext) BETWEEN 17 AND 16400),
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );
         CREATE TABLE custom_monitors (
             id TEXT PRIMARY KEY,
             project_id TEXT NOT NULL,
             connection_id TEXT NOT NULL REFERENCES connections(id) ON DELETE CASCADE,
             credential_id TEXT NOT NULL REFERENCES custom_monitor_credentials(id) ON DELETE RESTRICT,
             name TEXT NOT NULL,
             schema_name TEXT NOT NULL,
             table_name TEXT NOT NULL,
             time_column TEXT NOT NULL,
             definition_json TEXT NOT NULL DEFAULT '{\"type\":\"windowed_count\"}',
             interval_seconds INTEGER NOT NULL,
             threshold_json TEXT,
             status TEXT NOT NULL,
             revision INTEGER NOT NULL DEFAULT 1,
             schedule_generation INTEGER NOT NULL DEFAULT 1,
             tested_generation INTEGER,
             test_generation INTEGER NOT NULL DEFAULT 0,
             source_epoch TEXT,
             last_checked_at INTEGER,
             next_run_at INTEGER,
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL,
             UNIQUE(connection_id, name)
         );
         CREATE TABLE custom_monitor_run_journal (
             monitor_id TEXT PRIMARY KEY REFERENCES custom_monitors(id) ON DELETE CASCADE,
             run_id TEXT NOT NULL UNIQUE,
             schedule_generation INTEGER NOT NULL,
             scheduled_at INTEGER NOT NULL,
             missed_intervals INTEGER NOT NULL,
             blocked_reason TEXT,
             state TEXT NOT NULL DEFAULT 'claimed',
             result_payload TEXT,
             created_at INTEGER NOT NULL
         );
         INSERT INTO custom_monitor_credentials
             SELECT id, connection_id, username, secret_source, created_at, updated_at
             FROM custom_monitor_credentials_single_v2;
         INSERT INTO custom_monitors
             SELECT id, project_id, connection_id, credential_id, name, schema_name, table_name,
                    time_column, definition_json, interval_seconds, threshold_json, status, revision,
                    schedule_generation, tested_generation, test_generation, source_epoch,
                    last_checked_at, next_run_at, created_at, updated_at
             FROM custom_monitors_single_v2;
         INSERT INTO custom_monitor_run_journal
             SELECT monitor_id, run_id, schedule_generation, scheduled_at, missed_intervals,
                    blocked_reason, state, result_payload, created_at
             FROM custom_monitor_run_journal_single_v2;
         DROP TABLE custom_monitor_run_journal_single_v2;
         DROP TABLE custom_monitors_single_v2;
         DROP TABLE custom_monitor_credentials_single_v2;
         CREATE INDEX custom_monitors_scope_status_due_idx
             ON custom_monitors(project_id, connection_id, status, next_run_at);
         COMMIT;",
    );
    if migration.is_err() {
        let _ = connection.execute_batch("ROLLBACK;");
    }
    let foreign_keys = connection.execute_batch("PRAGMA foreign_keys = ON;");
    migration?;
    foreign_keys?;
    let violation: Option<String> = connection
        .query_row(
            "SELECT 'violation' FROM pragma_foreign_key_check LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if violation.is_some() {
        return Err(AuthError::Database(rusqlite::Error::InvalidQuery));
    }
    Ok(())
}

fn next_aligned_custom_monitor_run(now: i64, interval: i64) -> i64 {
    now.div_euclid(interval)
        .saturating_add(1)
        .saturating_mul(interval)
        .saturating_add(CUSTOM_MONITOR_BOUNDARY_GRACE_SECONDS)
}

fn custom_monitor_claim_capacity(journal_count: i64, requested: usize) -> usize {
    CUSTOM_MONITOR_RUN_JOURNAL_MAX_ROWS
        .saturating_sub(journal_count.max(0))
        .max(0)
        .try_into()
        .unwrap_or(usize::MAX)
        .min(requested)
}

async fn run_blocking<T, F>(operation: F) -> Result<T, AuthError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, AuthError> + Send + 'static,
{
    static CAPACITY: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    let permit = CAPACITY
        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(64)))
        .clone()
        .try_acquire_owned()
        .map_err(|_| AuthError::AuthenticationBusy)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        operation()
    })
    .await
    .map_err(|_| AuthError::Interrupted)?
}

fn validate_role(role: &str) -> Result<String, AuthError> {
    let role = role.trim().to_ascii_lowercase();
    if matches!(role.as_str(), "admin" | "dba" | "viewer") {
        Ok(role)
    } else {
        Err(AuthError::InvalidRole)
    }
}

fn normalize_projects(project_ids: Vec<String>) -> Vec<String> {
    let mut projects: Vec<_> = project_ids
        .into_iter()
        .map(|project| project.trim().to_ascii_lowercase())
        .filter(|project| !project.is_empty())
        .collect();
    projects.sort();
    projects.dedup();
    projects
}

fn normalize_resources(resource_ids: Vec<String>) -> Vec<String> {
    let mut resources: Vec<_> = resource_ids
        .into_iter()
        .map(|resource| resource.trim().to_owned())
        .filter(|resource| !resource.is_empty())
        .collect();
    resources.sort();
    resources.dedup();
    resources
}

fn load_project_ids(connection: &Connection, user_id: i64) -> Result<Vec<String>, AuthError> {
    let mut statement = connection.prepare(
        "SELECT project_id FROM user_project_access WHERE user_id = ?1 ORDER BY project_id",
    )?;
    statement
        .query_map([user_id], |row| row.get(0))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(AuthError::from)
}

fn load_database_resource_ids(
    connection: &Connection,
    user_id: i64,
) -> Result<Vec<String>, AuthError> {
    let mut statement = connection.prepare(
        "SELECT resource_id FROM user_database_access WHERE user_id = ?1 ORDER BY resource_id",
    )?;
    statement
        .query_map([user_id], |row| row.get(0))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(AuthError::from)
}

fn replace_project_access(
    transaction: &Transaction<'_>,
    user_id: i64,
    projects: &[String],
) -> Result<(), AuthError> {
    transaction.execute(
        "DELETE FROM user_project_access WHERE user_id = ?1",
        [user_id],
    )?;
    for project in projects {
        transaction.execute(
            "INSERT INTO user_project_access (user_id, project_id) VALUES (?1, ?2)",
            params![user_id, project],
        )?;
    }
    Ok(())
}

fn replace_database_access(
    transaction: &Transaction<'_>,
    user_id: i64,
    resources: &[String],
) -> Result<(), AuthError> {
    transaction.execute(
        "DELETE FROM user_database_access WHERE user_id = ?1",
        [user_id],
    )?;
    for resource in resources {
        transaction.execute(
            "INSERT INTO user_database_access (user_id, resource_id) VALUES (?1, ?2)",
            params![user_id, resource],
        )?;
    }
    Ok(())
}

fn custom_monitor_columns() -> &'static str {
    "custom_monitors.id, custom_monitors.project_id, custom_monitors.connection_id, custom_monitors.credential_id, custom_monitors.name, custom_monitors.schema_name, custom_monitors.table_name, custom_monitors.time_column, custom_monitors.definition_json, custom_monitors.interval_seconds, custom_monitors.threshold_json, custom_monitors.status, custom_monitors.revision, custom_monitors.schedule_generation, custom_monitors.tested_generation, custom_monitors.source_epoch, custom_monitors.last_checked_at, custom_monitors.next_run_at"
}

fn custom_monitor_select(where_clause: &str) -> String {
    format!(
        "SELECT {} FROM custom_monitors {where_clause}",
        custom_monitor_columns()
    )
}

fn custom_monitor_record_from_row(row: &Row<'_>) -> rusqlite::Result<CustomMonitorRecord> {
    let definition_json: String = row.get(8)?;
    let definition = serde_json::from_str(&definition_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(8, Type::Text, Box::new(error))
    })?;
    if CustomMonitorDefinition::validate(&definition).is_err() {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            8,
            Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "custom monitor definition is invalid",
            )),
        ));
    }
    let interval_seconds = nonnegative_u64(row.get(9)?, 9)?;
    let threshold_json: Option<String> = row.get(10)?;
    let threshold: Option<CustomMonitorThreshold> = threshold_json
        .map(|payload| {
            serde_json::from_str(&payload).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(10, Type::Text, Box::new(error))
            })
        })
        .transpose()?;
    if threshold.as_ref().is_some_and(|threshold| {
        threshold.validate().is_err() || !threshold.matches_definition(&definition)
    }) {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            10,
            Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "custom monitor threshold does not match its definition",
            )),
        ));
    }
    let revision = nonnegative_u64(row.get(12)?, 12)?;
    let schedule_generation = nonnegative_u64(row.get(13)?, 13)?;
    let tested_generation = row
        .get::<_, Option<i64>>(14)?
        .map(|value| nonnegative_u64(value, 14))
        .transpose()?;
    Ok(CustomMonitorRecord {
        id: row.get(0)?,
        project_id: row.get(1)?,
        connection_id: row.get(2)?,
        credential_id: row.get(3)?,
        name: row.get(4)?,
        schema_name: row.get(5)?,
        table_name: row.get(6)?,
        time_column: row.get(7)?,
        definition,
        interval_seconds,
        threshold,
        status: row.get(11)?,
        revision,
        schedule_generation,
        tested_generation,
        source_epoch: row.get(15)?,
        last_checked_at: row
            .get::<_, Option<i64>>(16)?
            .and_then(|value| DateTime::from_timestamp(value, 0)),
        next_run_at: row
            .get::<_, Option<i64>>(17)?
            .and_then(|value| DateTime::from_timestamp(value, 0)),
    })
}

fn custom_monitor_credential_from_row(
    row: &Row<'_>,
) -> rusqlite::Result<CustomMonitorCredentialRecord> {
    Ok(CustomMonitorCredentialRecord {
        id: row.get(0)?,
        connection_id: row.get(1)?,
        username: row.get(2)?,
        secret_source: row.get(3)?,
    })
}

fn nonnegative_u64(value: i64, column: usize) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            Type::Integer,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "negative unsigned control value",
            )),
        )
    })
}

fn ensure_audit_capacity(transaction: &Transaction<'_>) -> Result<(), AuthError> {
    ensure_audit_capacity_with_limit(transaction, CONTROL_AUDIT_MAX_ROWS)
}

fn ensure_audit_capacity_with_limit(
    transaction: &Transaction<'_>,
    limit: i64,
) -> Result<(), AuthError> {
    let count: i64 =
        transaction.query_row("SELECT COUNT(*) FROM control_audit_events", [], |row| {
            row.get(0)
        })?;
    if count >= limit {
        Err(AuthError::AuditSaturated)
    } else {
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn append_audit_event(
    transaction: &Transaction<'_>,
    actor_user_id: Option<i64>,
    action: &str,
    resource_id: &str,
    revision: u64,
    outcome: &str,
    reason_code: Option<&str>,
) -> Result<(), AuthError> {
    transaction.execute(
        "INSERT INTO control_audit_events (occurred_at, actor_user_id, action, resource_id, revision, outcome, reason_code) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            Utc::now().timestamp(),
            actor_user_id,
            action,
            resource_id,
            revision as i64,
            outcome,
            reason_code,
        ],
    )?;
    Ok(())
}

fn custom_monitor_transition_error(
    transaction: &Transaction<'_>,
    monitor_id: &str,
) -> Result<AuthError, AuthError> {
    let exists: bool = transaction.query_row(
        "SELECT EXISTS(SELECT 1 FROM custom_monitors WHERE id = ?1)",
        [monitor_id],
        |row| row.get(0),
    )?;
    Ok(if exists {
        AuthError::CustomMonitorStateChanged
    } else {
        AuthError::CustomMonitorNotFound
    })
}

fn engine_name(engine: &DatabaseEngine) -> &'static str {
    match engine {
        DatabaseEngine::PostgreSql => "postgresql",
        DatabaseEngine::MicrosoftSqlServer => "mssql",
        DatabaseEngine::ClickHouse => "clickhouse",
    }
}

fn parse_engine(value: String) -> rusqlite::Result<DatabaseEngine> {
    match value.as_str() {
        "postgresql" => Ok(DatabaseEngine::PostgreSql),
        "mssql" => Ok(DatabaseEngine::MicrosoftSqlServer),
        "clickhouse" => Ok(DatabaseEngine::ClickHouse),
        _ => Err(rusqlite::Error::FromSqlConversionFailure(
            5,
            Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unknown database engine",
            )),
        )),
    }
}

fn connection_record_from_row(row: &Row<'_>) -> rusqlite::Result<ConnectionRecord> {
    let engine = parse_engine(row.get(5)?)?;
    let last_checked_at = row
        .get::<_, Option<i64>>(13)?
        .and_then(|timestamp| DateTime::from_timestamp(timestamp, 0));
    Ok(ConnectionRecord {
        id: row.get(0)?,
        project_id: row.get(1)?,
        name: row.get(2)?,
        instance_id: row.get(3)?,
        environment: row.get(4)?,
        engine,
        host: row.get(6)?,
        port: row.get(7)?,
        bootstrap_database: row.get(8)?,
        username: row.get(9)?,
        tls_mode: row.get(10)?,
        secret_source: row.get(11)?,
        status: row.get(12)?,
        last_checked_at,
    })
}

fn validate_credentials(username: &str, password: &str) -> Result<String, AuthError> {
    let username = username.trim().to_ascii_lowercase();
    if !(3..=64).contains(&username.len())
        || !username.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-')
        })
    {
        return Err(AuthError::InvalidUsername);
    }
    if !(12..=128).contains(&password.chars().count()) {
        return Err(AuthError::InvalidPassword);
    }
    Ok(username)
}

fn hash_password(password: &str) -> Result<String, AuthError> {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .map_err(|_| AuthError::PasswordHash)
}

fn generate_session_token() -> (String, String) {
    let mut bytes = [0_u8; 32];
    OsRng.fill_bytes(&mut bytes);
    let token = hex::encode(bytes);
    let token_hash = hash_token(&token);
    (token, token_hash)
}

fn hash_token(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_monitor_claims_cannot_overshoot_the_journal_cap() {
        assert_eq!(custom_monitor_claim_capacity(9_999, 100), 1);
        assert_eq!(custom_monitor_claim_capacity(10_000, 100), 0);
        assert_eq!(custom_monitor_claim_capacity(10_001, 100), 0);
    }

    #[tokio::test]
    async fn m1_connection_schema_upgrades_before_m2_foreign_keys_are_created() {
        let connection = Connection::open_in_memory().expect("legacy fixture should open");
        connection
            .execute_batch(
                "CREATE TABLE connections (
                    id TEXT PRIMARY KEY, project_id TEXT NOT NULL, name TEXT NOT NULL,
                    instance_id TEXT NOT NULL, environment TEXT NOT NULL, engine TEXT NOT NULL,
                    host TEXT NOT NULL, port INTEGER NOT NULL, bootstrap_database TEXT NOT NULL,
                    username TEXT NOT NULL, tls_mode TEXT NOT NULL, secret_source TEXT NOT NULL,
                    status TEXT NOT NULL, last_checked_at INTEGER, created_at INTEGER NOT NULL,
                    UNIQUE(project_id, environment, instance_id)
                );",
            )
            .expect("legacy M1 schema should be created");
        let auth = AuthService::initialize(connection, None).expect("M1 schema should upgrade");
        {
            let connection = auth.lock_connection().expect("control store should lock");
            let targets = connection
                .prepare("PRAGMA foreign_key_list(custom_monitor_credentials)")
                .expect("foreign key metadata should load")
                .query_map([], |row| row.get::<_, String>(2))
                .expect("foreign keys should query")
                .collect::<Result<Vec<_>, _>>()
                .expect("foreign keys should decode");
            assert_eq!(targets, vec!["connections"]);
            let violations = connection
                .prepare("PRAGMA foreign_key_check")
                .expect("foreign key check should prepare")
                .query_map([], |_| Ok(()))
                .expect("foreign key check should run")
                .collect::<Result<Vec<_>, _>>()
                .expect("foreign key check should decode");
            assert!(violations.is_empty());
        }
        custom_monitor_fixture(&auth, "m1-upgrade").await;
    }

    #[test]
    fn single_monitor_schema_migrates_without_losing_monitor_or_journal() {
        let connection = Connection::open_in_memory().expect("legacy fixture should open");
        connection
            .execute_batch(
                "PRAGMA foreign_keys = ON;
                 CREATE TABLE connections (
                     id TEXT PRIMARY KEY, project_id TEXT NOT NULL, name TEXT NOT NULL,
                     instance_id TEXT NOT NULL, environment TEXT NOT NULL, engine TEXT NOT NULL,
                     host TEXT NOT NULL, port INTEGER NOT NULL, bootstrap_database TEXT NOT NULL,
                     username TEXT NOT NULL, tls_mode TEXT NOT NULL, secret_source TEXT NOT NULL,
                     status TEXT NOT NULL, last_checked_at INTEGER, created_at INTEGER NOT NULL,
                     UNIQUE(project_id, environment, instance_id, bootstrap_database)
                 );
                 CREATE TABLE custom_monitor_credentials (
                     id TEXT PRIMARY KEY,
                     connection_id TEXT NOT NULL UNIQUE REFERENCES connections(id) ON DELETE CASCADE,
                     username TEXT NOT NULL, secret_source TEXT NOT NULL,
                     created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
                 );
                 CREATE TABLE custom_monitors (
                     id TEXT PRIMARY KEY, project_id TEXT NOT NULL,
                     connection_id TEXT NOT NULL UNIQUE REFERENCES connections(id) ON DELETE CASCADE,
                     credential_id TEXT NOT NULL REFERENCES custom_monitor_credentials(id) ON DELETE RESTRICT,
                     name TEXT NOT NULL, schema_name TEXT NOT NULL, table_name TEXT NOT NULL,
                     time_column TEXT NOT NULL,
                     definition_json TEXT NOT NULL DEFAULT '{\"type\":\"windowed_count\"}',
                     interval_seconds INTEGER NOT NULL, threshold_json TEXT, status TEXT NOT NULL,
                     revision INTEGER NOT NULL DEFAULT 1, schedule_generation INTEGER NOT NULL DEFAULT 1,
                     tested_generation INTEGER, test_generation INTEGER NOT NULL DEFAULT 0,
                     source_epoch TEXT, last_checked_at INTEGER, next_run_at INTEGER,
                     created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
                 );
                 CREATE INDEX custom_monitors_scope_status_due_idx
                     ON custom_monitors(project_id, connection_id, status, next_run_at);
                 CREATE TABLE custom_monitor_run_journal (
                     monitor_id TEXT PRIMARY KEY REFERENCES custom_monitors(id) ON DELETE CASCADE,
                     run_id TEXT NOT NULL UNIQUE, schedule_generation INTEGER NOT NULL,
                     scheduled_at INTEGER NOT NULL, missed_intervals INTEGER NOT NULL,
                     blocked_reason TEXT, state TEXT NOT NULL DEFAULT 'claimed',
                     result_payload TEXT, created_at INTEGER NOT NULL
                 );
                 INSERT INTO connections VALUES
                     ('conn','project','Postgres','instance','production','postgresql','localhost',5432,'app','qan','verify-full','env:QAN','enabled',NULL,1);
                 INSERT INTO custom_monitor_credentials VALUES
                     ('credential','conn','monitor_role','env:MONITOR',1,1);
                 INSERT INTO custom_monitors VALUES
                     ('monitor','project','conn','credential','Count','public','events','created_at','{\"type\":\"windowed_count\"}',300,NULL,'enabled',1,1,1,1,'epoch',1,1,1,1);
                 INSERT INTO custom_monitor_run_journal VALUES
                     ('monitor','run',1,1,0,NULL,'claimed',NULL,1);",
            )
            .expect("legacy single-monitor schema should be created");
        let auth = AuthService::initialize(connection, None).expect("legacy schema should migrate");
        let connection = auth.lock_connection().expect("control store should lock");
        let table_sql: String = connection
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'custom_monitors'",
                [],
                |row| row.get(0),
            )
            .expect("monitor schema should load");
        assert!(!table_sql.contains("connection_id TEXT NOT NULL UNIQUE"));
        assert_eq!(
            connection
                .query_row("SELECT COUNT(*) FROM custom_monitors", [], |row| {
                    row.get::<_, i64>(0)
                })
                .expect("monitor count should load"),
            1
        );
        assert_eq!(
            connection
                .query_row(
                    "SELECT COUNT(*) FROM custom_monitor_run_journal",
                    [],
                    |row| { row.get::<_, i64>(0) }
                )
                .expect("journal count should load"),
            1
        );
        let violations = connection
            .prepare("PRAGMA foreign_key_check")
            .expect("foreign key check should prepare")
            .query_map([], |_| Ok(()))
            .expect("foreign key check should execute")
            .collect::<Result<Vec<_>, _>>()
            .expect("foreign key results should decode");
        assert!(violations.is_empty());
    }

    #[tokio::test]
    async fn setup_login_and_session_resolution_work() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        assert!(auth.needs_setup().await.expect("setup status should load"));

        let setup = auth
            .setup_admin("DBA.User".into(), "correct horse battery staple".into())
            .await
            .expect("admin setup should succeed");
        assert_eq!(setup.user.username, "dba.user");
        assert!(!auth.needs_setup().await.expect("setup status should load"));
        assert_eq!(
            auth.authenticate(setup.token)
                .await
                .expect("session should resolve"),
            Some(setup.user)
        );

        let login = auth
            .login("dba.user".into(), "correct horse battery staple".into())
            .await
            .expect("login should succeed");
        auth.logout(login.token.clone())
            .await
            .expect("logout should succeed");
        assert_eq!(
            auth.authenticate(login.token)
                .await
                .expect("lookup should work"),
            None
        );
    }

    #[tokio::test]
    async fn setup_is_single_use() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.setup_admin("admin".into(), "a secure password".into())
            .await
            .expect("first setup should succeed");

        let result = auth
            .setup_admin("second".into(), "another secure password".into())
            .await;
        assert!(matches!(result, Err(AuthError::AlreadyInitialized)));
    }

    #[tokio::test]
    async fn hash_saturation_does_not_block_control_or_reopen_setup() {
        let auth = AuthService::open_in_memory().unwrap();
        let setup = auth
            .setup_admin("admin".into(), "a secure password".into())
            .await
            .unwrap();
        let _busy = auth
            .hash_capacity
            .clone()
            .acquire_many_owned(2)
            .await
            .unwrap();
        assert!(matches!(
            auth.login("admin".into(), "a secure password".into()).await,
            Err(AuthError::AuthenticationBusy)
        ));
        assert!(matches!(
            auth.setup_admin("second".into(), "a secure password".into())
                .await,
            Err(AuthError::AlreadyInitialized)
        ));
        assert!(auth.authenticate(setup.token).await.unwrap().is_some());
        assert_eq!(auth.list_users().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn canceled_hash_caller_retains_capacity_until_blocking_work_finishes() {
        let auth = AuthService::open_in_memory().unwrap();
        let _other_job = auth.hash_capacity.clone().acquire_owned().await.unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let service = auth.clone();
        let caller = tokio::spawn(async move {
            service
                .run_hash_job(move || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .await
        });
        entered_rx.await.unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert!(matches!(
            auth.run_hash_job(|| Ok(())).await,
            Err(AuthError::AuthenticationBusy)
        ));
        release_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while auth.hash_capacity.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        auth.run_hash_job(|| Ok(())).await.unwrap();
    }

    #[tokio::test]
    async fn session_issuance_rechecks_disabled_hash_and_current_access() {
        let auth = AuthService::open_in_memory().unwrap();
        let user = auth
            .setup_admin("admin".into(), "a secure password".into())
            .await
            .unwrap()
            .user;
        let hash: String = auth
            .lock_connection()
            .unwrap()
            .query_row(
                "SELECT password_hash FROM users WHERE id = ?1",
                [user.id],
                |row| row.get(0),
            )
            .unwrap();
        auth.update_user(
            user.id,
            "viewer".into(),
            false,
            vec!["restricted-project".into()],
            vec!["one-database".into()],
        )
        .await
        .unwrap();
        let session = auth.finish_login(user.id, "admin", &hash).unwrap();
        assert_eq!(session.user.role, "viewer");
        assert_eq!(session.user.project_ids, ["restricted-project"]);
        assert_eq!(session.user.database_resource_ids, ["one-database"]);
        auth.update_user(user.id, "viewer".into(), true, vec![], vec![])
            .await
            .unwrap();
        assert!(matches!(
            auth.finish_login(user.id, "admin", &hash),
            Err(AuthError::InvalidCredentials)
        ));
        auth.lock_connection()
            .unwrap()
            .execute(
                "UPDATE users SET disabled = 0, password_hash = 'changed' WHERE id = ?1",
                [user.id],
            )
            .unwrap();
        assert!(matches!(
            auth.finish_login(user.id, "admin", &hash),
            Err(AuthError::InvalidCredentials)
        ));
    }

    #[tokio::test]
    async fn users_are_project_scoped_and_disabling_revokes_sessions() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.setup_admin("admin".into(), "a secure password".into())
            .await
            .expect("setup should succeed");
        let user = auth
            .create_user(
                "reporting.dba".into(),
                "another secure password".into(),
                "DBA".into(),
                vec!["data-platform".into(), "data-platform".into()],
                vec!["connection-reporting".into()],
            )
            .await
            .expect("user should be created");
        assert_eq!(user.role, "dba");
        assert_eq!(user.project_ids, vec!["data-platform"]);
        assert_eq!(user.database_resource_ids, vec!["connection-reporting"]);

        let session = auth
            .login("reporting.dba".into(), "another secure password".into())
            .await
            .expect("login should succeed");
        assert_eq!(session.user.project_ids, vec!["data-platform"]);
        assert_eq!(
            session.user.database_resource_ids,
            vec!["connection-reporting"]
        );
        auth.update_user(
            user.id,
            "viewer".into(),
            true,
            vec!["data-platform".into()],
            vec!["connection-reporting".into()],
        )
        .await
        .expect("user should update");
        assert_eq!(
            auth.authenticate(session.token)
                .await
                .expect("session lookup should succeed"),
            None
        );
    }

    #[tokio::test]
    async fn connection_credentials_are_sealed_redacted_rotatable_and_deletable() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let created = auth
            .create_connection_with_password(
                NewConnectionRecord {
                    id: "sealed-connection".into(),
                    project_id: "commerce-platform".into(),
                    name: "Sealed PostgreSQL".into(),
                    instance_id: "sealed-primary".into(),
                    environment: "test".into(),
                    engine: DatabaseEngine::PostgreSql,
                    host: "127.0.0.1".into(),
                    port: 5432,
                    bootstrap_database: "application".into(),
                    username: "blackbear_qan".into(),
                    tls_mode: "disable".into(),
                    secret_source: String::new(),
                    status: "pending".into(),
                },
                "first database password".into(),
                1,
            )
            .await
            .expect("credential should seal");
        assert_eq!(created.secret_source, SEALED_SECRET_MARKER);
        assert_eq!(
            auth.resolve_connection_secret(&created)
                .expect("credential should decrypt"),
            "first database password"
        );
        let response = serde_json::to_string(&created).expect("response should serialize");
        assert!(!response.contains("secret_source"));
        assert!(!response.contains("first database password"));
        assert!(!format!("{created:?}").contains("first database password"));
        {
            let database = auth.lock_connection().expect("control store should lock");
            let ciphertext: Vec<u8> = database
                .query_row(
                    "SELECT ciphertext FROM connection_credential_secrets WHERE connection_id = ?1",
                    [&created.id],
                    |row| row.get(0),
                )
                .expect("ciphertext should persist");
            assert!(
                !ciphertext
                    .windows("first database password".len())
                    .any(|window| window == b"first database password")
            );
        }

        let rotated = auth
            .rotate_connection_credential(created.id.clone(), "second database password".into(), 1)
            .await
            .expect("credential should rotate");
        assert_eq!(rotated.status, "disabled");
        assert_eq!(
            auth.resolve_connection_secret(&rotated)
                .expect("rotated credential should decrypt"),
            "second database password"
        );
        let missing = auth
            .delete_connection_credential(rotated.id.clone(), 1)
            .await
            .expect("credential should delete");
        assert_eq!(missing.status, "disabled");
        assert!(auth.resolve_connection_secret(&missing).is_err());
    }

    #[tokio::test]
    async fn credential_mutation_invalidates_pending_database_work_before_secret_access() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let connection = auth
            .create_connection_with_password(
                NewConnectionRecord {
                    id: "connection-race".into(),
                    project_id: "commerce-platform".into(),
                    name: "Race target".into(),
                    instance_id: "race-target".into(),
                    environment: "test".into(),
                    engine: DatabaseEngine::PostgreSql,
                    host: "127.0.0.1".into(),
                    port: 5432,
                    bootstrap_database: "application".into(),
                    username: "blackbear_qan".into(),
                    tls_mode: "disable".into(),
                    secret_source: String::new(),
                    status: "pending".into(),
                },
                "first password".into(),
                1,
            )
            .await
            .expect("connection should persist");
        let (_, test_generation) = auth
            .begin_connection_test(connection.id.clone(), "pending".into())
            .await
            .expect("connection test should begin");
        auth.rotate_connection_credential(connection.id.clone(), "second password".into(), 1)
            .await
            .expect("credential rotation should win");
        assert!(
            !auth
                .connection_test_is_current(connection.id, test_generation)
                .await
                .expect("test state should load")
        );

        let monitor = custom_monitor_fixture(&auth, "credential-race").await;
        let (pending, credential, monitor_test_generation) = auth
            .begin_custom_monitor_test(monitor.id.clone(), monitor.revision, 1)
            .await
            .expect("monitor test should begin");
        auth.rotate_custom_monitor_credential(
            pending.id.clone(),
            pending.revision,
            credential.username,
            "rotated monitor password".into(),
            1,
        )
        .await
        .expect("monitor credential rotation should win");
        assert!(
            !auth
                .custom_monitor_test_is_current(
                    pending.id,
                    monitor_test_generation,
                    pending.revision,
                    pending.schedule_generation,
                )
                .await
                .expect("monitor test state should load")
        );
    }

    #[tokio::test]
    async fn scheduled_monitor_claim_cannot_start_after_credential_rotation() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let monitor = custom_monitor_fixture(&auth, "scheduled-credential-race").await;
        let (pending, credential, test_generation) = auth
            .begin_custom_monitor_test(monitor.id.clone(), monitor.revision, 1)
            .await
            .expect("monitor test should begin");
        let (tested, committed) = auth
            .complete_custom_monitor_test(
                pending.id.clone(),
                test_generation,
                pending.schedule_generation,
                "1:2:1184:3".into(),
                1,
            )
            .await
            .expect("monitor test should complete");
        assert!(committed);
        let enabled = auth
            .set_custom_monitor_enabled(tested.id.clone(), tested.revision, true, 1)
            .await
            .expect("monitor should enable");
        let due = auth
            .claim_due_custom_monitors(
                Utc::now() + Duration::seconds(enabled.interval_seconds as i64 + 1),
                1,
            )
            .await
            .expect("due work should claim")
            .pop()
            .expect("one occurrence should be due");
        auth.rotate_custom_monitor_credential(
            enabled.id.clone(),
            enabled.revision,
            credential.username,
            "new monitor password".into(),
            1,
        )
        .await
        .expect("rotation should invalidate claimed work");
        assert!(
            !auth
                .mark_custom_monitor_run_started(
                    due.monitor.id,
                    due.run_id,
                    due.monitor.schedule_generation,
                )
                .await
                .expect("stale claim should be rejected")
        );
    }

    #[tokio::test]
    async fn legacy_connection_creation_is_audited() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let created = auth
            .create_connection_with_legacy_secret(
                NewConnectionRecord {
                    id: "legacy-audited".into(),
                    project_id: "commerce-platform".into(),
                    name: "Legacy audited".into(),
                    instance_id: "legacy-audited".into(),
                    environment: "test".into(),
                    engine: DatabaseEngine::PostgreSql,
                    host: "127.0.0.1".into(),
                    port: 5432,
                    bootstrap_database: "application".into(),
                    username: "blackbear_qan".into(),
                    tls_mode: "disable".into(),
                    secret_source: "env:LEGACY_DATABASE_PASSWORD".into(),
                    status: "pending".into(),
                },
                42,
            )
            .await
            .expect("legacy connection should persist");
        let audit = auth
            .list_control_audit_events(created.id, 10)
            .await
            .expect("audit should load");
        assert!(audit.iter().any(|event| {
            event.actor_user_id == Some(42)
                && event.action == "connection_created"
                && event.outcome == "accepted"
        }));
    }

    #[test]
    fn credential_envelopes_reject_wrong_keys_and_tampering() {
        let first = CredentialCipher::new("key-a".into(), vec![("key-a".into(), [7_u8; 32])])
            .expect("first keyring should load");
        let wrong = CredentialCipher::new("key-a".into(), vec![("key-a".into(), [9_u8; 32])])
            .expect("second keyring should load");
        let aad = b"blackbear:test:v1:credential";
        let envelope = first
            .seal(aad, b"database-password")
            .expect("credential should seal");
        assert!(wrong.open(aad, &envelope).is_err());
        assert!(first.open(b"blackbear:test:v1:other", &envelope).is_err());
        let mut tampered = envelope;
        tampered.ciphertext[0] ^= 1;
        assert!(first.open(aad, &tampered).is_err());
    }

    #[tokio::test]
    async fn credential_key_is_verified_when_the_control_store_reopens() {
        let path = std::env::temp_dir().join(format!(
            "blackbear-credential-reopen-{}-{}.db",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let key = [17_u8; 32];
        let auth = AuthService::open_with_credential_key(&path, key)
            .expect("control store should open with the key");
        auth.create_connection_with_password(
            NewConnectionRecord {
                id: "restart-connection".into(),
                project_id: "test".into(),
                name: "Restart".into(),
                instance_id: "restart".into(),
                environment: "test".into(),
                engine: DatabaseEngine::PostgreSql,
                host: "127.0.0.1".into(),
                port: 5432,
                bootstrap_database: "application".into(),
                username: "restart_user".into(),
                tls_mode: "disable".into(),
                secret_source: String::new(),
                status: "pending".into(),
            },
            "restart password".into(),
            1,
        )
        .await
        .expect("credential should persist");
        drop(auth);

        let reopened = AuthService::open_with_credential_key(&path, key)
            .expect("matching key should reopen the store");
        let connection = reopened
            .connection("restart-connection".into())
            .await
            .expect("connection should reload");
        assert_eq!(
            reopened
                .resolve_connection_secret(&connection)
                .expect("credential should decrypt after restart"),
            "restart password"
        );
        drop(reopened);
        assert!(matches!(
            AuthService::open_with_credential_key(&path, [18_u8; 32]),
            Err(AuthError::CredentialCipher)
        ));

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[tokio::test]
    async fn credential_key_can_be_retired_only_after_every_reference_is_rewrapped() {
        let path = std::env::temp_dir().join(format!(
            "blackbear-credential-retire-{}-{}.db",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let old_key = [21_u8; 32];
        let new_key = [22_u8; 32];
        let auth = AuthService::open_with_credential_keyring(
            &path,
            "old".into(),
            vec![("old".into(), old_key)],
        )
        .expect("old keyring should open");
        let created = auth
            .create_connection_with_password(
                NewConnectionRecord {
                    id: "key-retirement".into(),
                    project_id: "test".into(),
                    name: "Key retirement".into(),
                    instance_id: "key-retirement".into(),
                    environment: "test".into(),
                    engine: DatabaseEngine::PostgreSql,
                    host: "127.0.0.1".into(),
                    port: 5432,
                    bootstrap_database: "application".into(),
                    username: "monitor".into(),
                    tls_mode: "disable".into(),
                    secret_source: String::new(),
                    status: "pending".into(),
                },
                "database password".into(),
                1,
            )
            .await
            .expect("credential should persist under the old key");
        assert_eq!(
            auth.credential_key_reference_counts()
                .await
                .expect("references should load"),
            vec![("old".into(), 1)]
        );
        drop(auth);

        assert!(matches!(
            AuthService::open_with_credential_keyring(
                &path,
                "new".into(),
                vec![("new".into(), new_key)]
            ),
            Err(AuthError::CredentialCipher)
        ));
        let auth = AuthService::open_with_credential_keyring(
            &path,
            "new".into(),
            vec![("old".into(), old_key), ("new".into(), new_key)],
        )
        .expect("overlapping keyring should open");
        auth.rotate_connection_credential(created.id, "database password".into(), 1)
            .await
            .expect("credential should rewrap under the active key");
        assert_eq!(
            auth.credential_key_reference_counts()
                .await
                .expect("references should load"),
            vec![("new".into(), 1)]
        );
        drop(auth);

        AuthService::open_with_credential_keyring(
            &path,
            "new".into(),
            vec![("new".into(), new_key)],
        )
        .expect("old key should be safely retired after rewrap");

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[tokio::test]
    async fn sealed_credentials_authenticate_their_bound_resource_and_monitor_rotation() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let first = auth
            .create_connection_with_password(
                NewConnectionRecord {
                    id: "sealed-a".into(),
                    project_id: "commerce-platform".into(),
                    name: "A".into(),
                    instance_id: "sealed-a".into(),
                    environment: "test".into(),
                    engine: DatabaseEngine::PostgreSql,
                    host: "127.0.0.1".into(),
                    port: 5432,
                    bootstrap_database: "a".into(),
                    username: "qan_a".into(),
                    tls_mode: "disable".into(),
                    secret_source: String::new(),
                    status: "pending".into(),
                },
                "resource-bound-password".into(),
                1,
            )
            .await
            .expect("first credential should seal");
        let second = auth
            .create_connection_with_password(
                NewConnectionRecord {
                    id: "sealed-b".into(),
                    project_id: "commerce-platform".into(),
                    name: "B".into(),
                    instance_id: "sealed-b".into(),
                    environment: "test".into(),
                    engine: DatabaseEngine::PostgreSql,
                    host: "127.0.0.1".into(),
                    port: 5432,
                    bootstrap_database: "b".into(),
                    username: "qan_b".into(),
                    tls_mode: "disable".into(),
                    secret_source: String::new(),
                    status: "pending".into(),
                },
                "other-password".into(),
                1,
            )
            .await
            .expect("second credential should seal");
        {
            let database = auth.lock_connection().expect("control store should lock");
            database
                .execute(
                    "UPDATE connection_credential_secrets SET key_id = (SELECT key_id FROM connection_credential_secrets WHERE connection_id = ?1), nonce = (SELECT nonce FROM connection_credential_secrets WHERE connection_id = ?1), ciphertext = (SELECT ciphertext FROM connection_credential_secrets WHERE connection_id = ?1) WHERE connection_id = ?2",
                    params![&first.id, &second.id],
                )
                .expect("envelope swap fixture should apply");
        }
        assert!(auth.resolve_connection_secret(&second).is_err());

        let monitor = custom_monitor_fixture(&auth, "sealed-rotation").await;
        let rotated = auth
            .rotate_custom_monitor_credential(
                monitor.id.clone(),
                monitor.revision,
                "blackbear_rotated".into(),
                "rotated monitor password".into(),
                1,
            )
            .await
            .expect("monitor credential should rotate");
        assert_eq!(rotated.status, "pending");
        let (_, credential) = auth
            .custom_monitor_with_credential(rotated.id.clone())
            .await
            .expect("rotated credential should load");
        assert_eq!(credential.username, "blackbear_rotated");
        assert_eq!(
            auth.resolve_custom_monitor_secret(&credential)
                .expect("monitor credential should decrypt"),
            "rotated monitor password"
        );
        let missing = auth
            .delete_custom_monitor_credential(rotated.id, rotated.revision, 1)
            .await
            .expect("monitor credential should delete");
        assert_eq!(missing.status, "credential_missing");
    }

    #[tokio::test]
    async fn connections_are_persisted_in_the_control_store() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let created = auth
            .create_connection(NewConnectionRecord {
                id: "connection-one".into(),
                project_id: "commerce-platform".into(),
                name: "Primary".into(),
                instance_id: "primary".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                host: "postgres.internal".into(),
                port: 5432,
                bootstrap_database: "postgres".into(),
                username: "monitor".into(),
                tls_mode: "verify-full".into(),
                secret_source: "env:POSTGRES_PASSWORD".into(),
                status: "pending".into(),
            })
            .await
            .expect("connection should persist");
        let listed = auth
            .list_connections()
            .await
            .expect("connections should load");
        assert_eq!(listed, vec![created]);
    }

    #[tokio::test]
    async fn disabling_an_untested_connection_cannot_bypass_the_test_gate() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.create_connection(NewConnectionRecord {
            id: "connection-one".into(),
            project_id: "commerce-platform".into(),
            name: "Primary".into(),
            instance_id: "primary".into(),
            environment: "production".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "postgres".into(),
            username: "monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:POSTGRES_PASSWORD".into(),
            status: "pending".into(),
        })
        .await
        .expect("connection should persist");

        let disabled = auth
            .set_connection_enabled("connection-one".into(), false)
            .await
            .expect("pending connection can be disabled");
        assert_eq!(disabled.status, "disabled");
        assert!(matches!(
            auth.set_connection_enabled("connection-one".into(), true)
                .await,
            Err(AuthError::ConnectionNotTested)
        ));

        auth.record_connection_check("connection-one".into(), "connected".into())
            .await
            .expect("late collector result should be ignored");
        assert_eq!(
            auth.connection("connection-one".into())
                .await
                .expect("connection should load")
                .status,
            "disabled"
        );
    }

    #[tokio::test]
    async fn disable_invalidates_in_flight_and_superseded_connection_tests() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let new_connection = |id: &str| NewConnectionRecord {
            id: id.into(),
            project_id: "commerce-platform".into(),
            name: id.into(),
            instance_id: id.into(),
            environment: "production".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "postgres".into(),
            username: "monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:POSTGRES_PASSWORD".into(),
            status: "pending".into(),
        };
        auth.create_connection(new_connection("late-result"))
            .await
            .expect("connection should persist");
        let (_, generation) = auth
            .begin_connection_test("late-result".into(), "pending".into())
            .await
            .expect("test should begin");
        auth.set_connection_enabled("late-result".into(), false)
            .await
            .expect("disable should succeed");
        let (after_late_result, committed) = auth
            .record_connection_test("late-result".into(), generation)
            .await
            .expect("late completion should resolve safely");
        assert!(!committed);
        assert_eq!(after_late_result.status, "disabled");
        assert!(matches!(
            auth.set_connection_enabled("late-result".into(), true)
                .await,
            Err(AuthError::ConnectionNotTested)
        ));

        auth.create_connection(new_connection("begin-race"))
            .await
            .expect("connection should persist");
        let expected_status = auth
            .connection("begin-race".into())
            .await
            .expect("connection should load")
            .status;
        auth.set_connection_enabled("begin-race".into(), false)
            .await
            .expect("disable should win");
        assert!(matches!(
            auth.begin_connection_test("begin-race".into(), expected_status)
                .await,
            Err(AuthError::ConnectionStateChanged)
        ));
        assert_eq!(
            auth.connection("begin-race".into())
                .await
                .expect("connection should load")
                .status,
            "disabled"
        );

        auth.create_connection(new_connection("superseded"))
            .await
            .expect("connection should persist");
        let (_, first_generation) = auth
            .begin_connection_test("superseded".into(), "pending".into())
            .await
            .expect("first test should begin");
        let (_, second_generation) = auth
            .begin_connection_test("superseded".into(), "pending".into())
            .await
            .expect("newer test should supersede the first");
        let (after_old_result, old_committed) = auth
            .record_connection_test("superseded".into(), first_generation)
            .await
            .expect("old result should resolve safely");
        assert!(!old_committed);
        assert_eq!(after_old_result.status, "pending");
        let (after_new_result, new_committed) = auth
            .record_connection_test("superseded".into(), second_generation)
            .await
            .expect("new result should commit");
        assert!(new_committed);
        assert_eq!(after_new_result.status, "tested");
    }

    #[tokio::test]
    async fn one_instance_can_monitor_multiple_databases() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        for (id, database) in [("connection-app", "app"), ("connection-audit", "audit")] {
            auth.create_connection(NewConnectionRecord {
                id: id.into(),
                project_id: "commerce-platform".into(),
                name: database.into(),
                instance_id: "shared-sqlserver".into(),
                environment: "production".into(),
                engine: DatabaseEngine::MicrosoftSqlServer,
                host: "sqlserver.internal".into(),
                port: 1433,
                bootstrap_database: database.into(),
                username: "monitor".into(),
                tls_mode: "verify-full".into(),
                secret_source: "env:MSSQL_PASSWORD".into(),
                status: "pending".into(),
            })
            .await
            .expect("database-scoped connection should persist");
        }
        assert_eq!(
            auth.list_connections()
                .await
                .expect("connections should load")
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn collector_safety_checkpoint_round_trips_through_control_store() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let health = CollectorTargetHealth {
            schema_version: 1,
            observed_at: Some(Utc::now()),
            scope: blackbear_core_domain::DatabaseScope {
                project_id: "project-a".into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: "resource-a".into(),
                database_name: "app".into(),
            },
            connector: "postgresql".into(),
            status: "circuit_open".into(),
            circuit_state: blackbear_core_domain::CollectorCircuitState::Open,
            evidence_availability: blackbear_core_domain::EvidenceAvailability::Unknown,
            evidence_coverage: blackbear_core_domain::EvidenceCoverage::Skipped,
            reason_code: Some("collector_timeout".into()),
            consecutive_failures: 3,
            last_duration_ms: Some(15_000),
            last_observation_count: None,
            last_batch_bytes: None,
            last_collection_complete: None,
            effective_interval_seconds: Some(240),
            next_attempt_at: Some(Utc::now() + Duration::minutes(5)),
        };

        auth.save_collector_health(health.clone())
            .await
            .expect("checkpoint should save");
        assert_eq!(
            auth.list_collector_health()
                .await
                .expect("checkpoint should load"),
            vec![health]
        );
    }

    fn run_evidence(run_id: &str, project: &str, resource: &str) -> CollectionRunEvidence {
        let now = Utc::now();
        CollectionRunEvidence {
            schema_version: 1,
            run_id: run_id.into(),
            collection_id: Some(format!("collection-{run_id}")),
            started_at: now - Duration::seconds(1),
            completed_at: now,
            scope: blackbear_core_domain::DatabaseScope {
                project_id: project.into(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: resource.into(),
                database_name: "app".into(),
            },
            connector: "postgresql".into(),
            attempt_class: blackbear_core_domain::CollectionAttemptClass::CompleteSuccess,
            reason_code: None,
            attempt_duration_ms: 100,
            admission_wait_ms: 1,
            collection_pipeline_duration_ms: Some(90),
            database_operation_duration_ms: None,
            observation_count: Some(2),
            encoded_batch_bytes: Some(512),
            collection_complete: Some(true),
            evidence_availability: blackbear_core_domain::EvidenceAvailability::Available,
            evidence_coverage: blackbear_core_domain::EvidenceCoverage::Complete,
            circuit_state: blackbear_core_domain::CollectorCircuitState::Closed,
            consecutive_failures: 0,
            effective_interval_seconds: 60,
            next_attempt_at: now + Duration::minutes(1),
            cancellation_state: blackbear_core_domain::CancellationState::NotRequired,
        }
    }

    #[tokio::test]
    async fn collection_runs_are_filtered_before_deserialization() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        auth.append_collection_run(run_evidence("allowed", "project-a", "resource-a"))
            .await
            .expect("allowed run should save");
        auth.append_collection_run(run_evidence("denied", "project-b", "resource-b"))
            .await
            .expect("denied run should save");

        let runs = auth
            .list_collection_runs(
                Some(vec!["project-a".into()]),
                Some(vec!["resource-a".into()]),
                10,
            )
            .await
            .expect("authorized runs should load");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].run_id, "allowed");
        assert!(
            auth.list_collection_runs(Some(Vec::new()), None, 10)
                .await
                .expect("empty authorization is a deny")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn collection_gap_journal_is_durable_and_resource_bounded() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let scope = run_evidence("run", "project-a", "resource-a").scope;
        let mut evidence = QueryCollectionEvidence {
            collection_id: "planned-one".into(),
            collected_at: Utc::now(),
            scope,
            connector: "postgresql".into(),
            engine_version: "unknown".into(),
            engine_variant: None,
            engine_edition: None,
            support_state: "unknown".into(),
            discovery_schema_version: 1,
            capabilities: Vec::new(),
            source_epoch: None,
            temporality: blackbear_core_domain::MetricTemporality::Cumulative,
            availability: blackbear_core_domain::EvidenceAvailability::Unknown,
            coverage: blackbear_core_domain::EvidenceCoverage::Skipped,
            reason_code: Some("collection_attempt_interrupted".into()),
            observation_count: 0,
        };
        auth.save_collection_gap(evidence.clone())
            .await
            .expect("planned gap should persist");
        evidence.collection_id = "planned-two".into();
        auth.save_collection_gap(evidence.clone())
            .await
            .expect("same resource replaces its pending gap");
        assert_eq!(
            auth.list_collection_gaps().await.expect("gaps load"),
            vec![evidence.clone()]
        );
        auth.delete_collection_gap(
            evidence.scope.instance_id.clone(),
            evidence.collection_id.clone(),
        )
        .await
        .expect("gap should delete after durable delivery");
        assert!(
            auth.list_collection_gaps()
                .await
                .expect("gaps load")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn corrupt_safety_checkpoint_fails_closed_until_replaced() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        {
            let connection = auth.lock_connection().expect("control store lock");
            connection
                .execute(
                    "INSERT INTO collector_target_health (resource_id, payload, updated_at) VALUES (?1, ?2, ?3)",
                    params!["resource-a", "{not-json", Utc::now().timestamp()],
                )
                .expect("corrupt fixture should insert");
        }
        assert!(matches!(
            auth.list_collector_health().await,
            Err(AuthError::CorruptCollectorCheckpoint)
        ));
        assert!(matches!(
            auth.list_collector_health().await,
            Err(AuthError::CorruptCollectorCheckpoint)
        ));

        let replacement = run_evidence("run", "project-a", "resource-a");
        let health = CollectorTargetHealth {
            schema_version: 1,
            observed_at: Some(Utc::now()),
            scope: replacement.scope.clone(),
            connector: "postgresql".into(),
            status: "unknown".into(),
            circuit_state: blackbear_core_domain::CollectorCircuitState::Open,
            evidence_availability: blackbear_core_domain::EvidenceAvailability::Unknown,
            evidence_coverage: blackbear_core_domain::EvidenceCoverage::Skipped,
            reason_code: Some("checkpoint_repaired".into()),
            consecutive_failures: 3,
            last_duration_ms: None,
            last_observation_count: None,
            last_batch_bytes: None,
            last_collection_complete: None,
            effective_interval_seconds: Some(300),
            next_attempt_at: Some(Utc::now() + Duration::minutes(5)),
        };
        auth.save_collector_health(health.clone())
            .await
            .expect("valid replacement clears quarantine");
        assert_eq!(
            auth.list_collector_health().await.expect("health loads"),
            vec![health]
        );
    }

    async fn custom_monitor_fixture(auth: &AuthService, suffix: &str) -> CustomMonitorRecord {
        let connection_id = format!("connection-{suffix}");
        auth.create_connection(NewConnectionRecord {
            id: connection_id.clone(),
            project_id: "commerce-platform".into(),
            name: format!("Primary {suffix}"),
            instance_id: format!("primary-{suffix}"),
            environment: "production".into(),
            engine: DatabaseEngine::PostgreSql,
            host: "postgres.internal".into(),
            port: 5432,
            bootstrap_database: "app".into(),
            username: "qan_monitor".into(),
            tls_mode: "verify-full".into(),
            secret_source: "env:QAN_PASSWORD".into(),
            status: "enabled".into(),
        })
        .await
        .expect("parent connection should persist");
        auth.create_custom_monitor(
            NewCustomMonitorRecord {
                id: format!("monitor-{suffix}"),
                project_id: "commerce-platform".into(),
                connection_id,
                credential_id: format!("credential-{suffix}"),
                name: format!("Recent orders {suffix}"),
                schema_name: "public".into(),
                table_name: "orders".into(),
                time_column: "created_at".into(),
                definition: CustomMonitorDefinition::WindowedCount,
                interval_seconds: 300,
                threshold: Some(CustomMonitorThreshold::Count(
                    blackbear_core_domain::CountThreshold {
                        comparison: blackbear_core_domain::CountComparison::LessThan,
                        value: 1,
                    },
                )),
                credential_username: "count_monitor".into(),
                credential_secret_source: "env:COUNT_MONITOR_PASSWORD".into(),
            },
            1,
        )
        .await
        .expect("monitor should persist")
    }

    #[tokio::test]
    async fn custom_monitors_are_bounded_to_eight_per_database() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let first = custom_monitor_fixture(&auth, "bounded-eight").await;
        for index in 2..=8 {
            auth.create_custom_monitor(
                NewCustomMonitorRecord {
                    id: format!("monitor-bounded-eight-{index}"),
                    project_id: first.project_id.clone(),
                    connection_id: first.connection_id.clone(),
                    credential_id: format!("credential-bounded-eight-{index}"),
                    name: format!("Bounded monitor {index}"),
                    schema_name: "public".into(),
                    table_name: "orders".into(),
                    time_column: "created_at".into(),
                    definition: CustomMonitorDefinition::LatestRecordAge,
                    interval_seconds: 300,
                    threshold: None,
                    credential_username: format!("monitor_role_{index}"),
                    credential_secret_source: format!("env:MONITOR_PASSWORD_{index}"),
                },
                1,
            )
            .await
            .expect("monitor below the per-database cap should persist");
        }
        let ninth = auth
            .create_custom_monitor(
                NewCustomMonitorRecord {
                    id: "monitor-bounded-eight-9".into(),
                    project_id: first.project_id,
                    connection_id: first.connection_id.clone(),
                    credential_id: "credential-bounded-eight-9".into(),
                    name: "Bounded monitor 9".into(),
                    schema_name: "public".into(),
                    table_name: "orders".into(),
                    time_column: "created_at".into(),
                    definition: CustomMonitorDefinition::LatestRecordAge,
                    interval_seconds: 300,
                    threshold: None,
                    credential_username: "monitor_role_9".into(),
                    credential_secret_source: "env:MONITOR_PASSWORD_9".into(),
                },
                1,
            )
            .await;
        assert!(matches!(ninth, Err(AuthError::CustomMonitorLimitReached)));
        assert_eq!(
            auth.list_custom_monitors_for_access(None, None, 100)
                .await
                .expect("monitors should list")
                .iter()
                .filter(|monitor| monitor.connection_id == first.connection_id)
                .count(),
            8
        );
    }

    #[tokio::test]
    async fn custom_monitor_engine_gate_accepts_mssql_and_rejects_clickhouse() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        for (id, instance_id, engine, port) in [
            (
                "connection-mssql-monitor",
                "mssql-monitor",
                DatabaseEngine::MicrosoftSqlServer,
                1433,
            ),
            (
                "connection-clickhouse-monitor",
                "clickhouse-monitor",
                DatabaseEngine::ClickHouse,
                8443,
            ),
        ] {
            auth.create_connection(NewConnectionRecord {
                id: id.into(),
                project_id: "commerce-platform".into(),
                name: instance_id.into(),
                instance_id: instance_id.into(),
                environment: "production".into(),
                engine,
                host: "database.internal".into(),
                port,
                bootstrap_database: "app".into(),
                username: "qan_monitor".into(),
                tls_mode: "verify-full".into(),
                secret_source: "env:QAN_PASSWORD".into(),
                status: "enabled".into(),
            })
            .await
            .expect("parent connection should persist");
        }
        let new_monitor = |connection_id: &str, suffix: &str| NewCustomMonitorRecord {
            id: format!("monitor-{suffix}"),
            project_id: "commerce-platform".into(),
            connection_id: connection_id.into(),
            credential_id: format!("credential-{suffix}"),
            name: format!("Recent events {suffix}"),
            schema_name: "dbo".into(),
            table_name: "events".into(),
            time_column: "observed_at".into(),
            definition: CustomMonitorDefinition::WindowedCount,
            interval_seconds: 300,
            threshold: None,
            credential_username: "blackbear_custom_count".into(),
            credential_secret_source: "env:CUSTOM_MONITOR_PASSWORD".into(),
        };

        auth.create_custom_monitor(new_monitor("connection-mssql-monitor", "mssql"), 1)
            .await
            .expect("MSSQL custom monitor should persist");
        assert!(matches!(
            auth.create_custom_monitor(
                new_monitor("connection-clickhouse-monitor", "clickhouse"),
                1,
            )
            .await,
            Err(AuthError::CustomMonitorStateChanged)
        ));
    }

    #[tokio::test]
    async fn custom_monitor_disable_wins_over_late_test_completion() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let monitor = custom_monitor_fixture(&auth, "late-test").await;
        let (pending, _, test_generation) = auth
            .begin_custom_monitor_test(monitor.id.clone(), monitor.revision, 1)
            .await
            .expect("test should begin");
        let disabled = auth
            .set_custom_monitor_enabled(pending.id.clone(), pending.revision, false, 1)
            .await
            .expect("disable should win");
        assert_eq!(disabled.status, "disabled");
        assert_eq!(disabled.schedule_generation, 2);

        let (after_late_completion, committed) = auth
            .complete_custom_monitor_test(
                pending.id.clone(),
                test_generation,
                pending.schedule_generation,
                "1:2:1184:3".into(),
                1,
            )
            .await
            .expect("late completion should resolve safely");
        assert!(!committed);
        assert_eq!(after_late_completion.status, "disabled");
        assert!(matches!(
            auth.set_custom_monitor_enabled(disabled.id.clone(), disabled.revision, true, 1)
                .await,
            Err(AuthError::CustomMonitorNotTested)
        ));
        let audit = auth
            .list_control_audit_events(disabled.id, 20)
            .await
            .expect("audit should load");
        assert!(
            audit
                .iter()
                .any(|event| event.action == "custom_monitor_disabled")
        );
        assert!(audit.iter().any(|event| event.outcome == "superseded"));
    }

    #[tokio::test]
    async fn m2_1_monitor_and_v1_journal_survive_definition_backfill() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let monitor = custom_monitor_fixture(&auth, "m2-1-upgrade").await;
        let (pending, _, test_generation) = auth
            .begin_custom_monitor_test(monitor.id.clone(), monitor.revision, 1)
            .await
            .expect("test should begin");
        let (tested, committed) = auth
            .complete_custom_monitor_test(
                pending.id.clone(),
                test_generation,
                pending.schedule_generation,
                "1:2:1184:3".into(),
                1,
            )
            .await
            .expect("test should complete");
        assert!(committed);
        let enabled = auth
            .set_custom_monitor_enabled(tested.id.clone(), tested.revision, true, 1)
            .await
            .expect("tested monitor should enable");
        let due = auth
            .claim_due_custom_monitors(Utc::now(), 1)
            .await
            .expect("due monitor should claim")
            .pop()
            .expect("one occurrence should be due");
        auth.mark_custom_monitor_run_blocked(
            enabled.id.clone(),
            due.run_id.clone(),
            "storage_backpressure".into(),
        )
        .await
        .expect("run should enter a durable blocked state");
        let now = Utc::now();
        let legacy_result = CustomMonitorRun {
            schema_version: 1,
            run_id: due.run_id.clone(),
            run_kind: blackbear_core_domain::CustomMonitorRunKind::Scheduled,
            monitor_id: enabled.id.clone(),
            config_revision: enabled.revision,
            schedule_generation: enabled.schedule_generation,
            interval_seconds: enabled.interval_seconds,
            scheduled_at: due.scheduled_at,
            started_at: now,
            completed_at: now,
            source_as_of: None,
            fresh_until: None,
            window_start: None,
            window_end: None,
            scope: blackbear_core_domain::DatabaseScope {
                project_id: enabled.project_id.clone(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: enabled.connection_id.clone(),
                database_name: "app".into(),
            },
            template: blackbear_core_domain::CustomMonitorTemplate::WindowedCount,
            count: None,
            measurement: None,
            availability: blackbear_core_domain::EvidenceAvailability::Unavailable,
            coverage: blackbear_core_domain::EvidenceCoverage::Skipped,
            reason_code: Some("storage_backpressure".into()),
            threshold_state: blackbear_core_domain::ThresholdState::Unknown,
            database_operation_duration_ms: None,
            encoded_batch_bytes: None,
            missed_intervals: due.missed_intervals,
            source_epoch: enabled.source_epoch.clone(),
            cancellation_state: blackbear_core_domain::CancellationState::NotRequired,
        };
        assert!(
            auth.save_custom_monitor_run_result(legacy_result.clone())
                .await
                .expect("legacy result should journal")
        );

        let AuthService { connection, .. } = auth;
        let mutex = Arc::try_unwrap(connection).expect("test owns the control connection");
        let connection = mutex
            .into_inner()
            .expect("control mutex should not be poisoned");
        connection
            .execute(
                "ALTER TABLE custom_monitors DROP COLUMN definition_json",
                [],
            )
            .expect("fixture should reproduce the M2.1 schema");
        let upgraded =
            AuthService::initialize(connection, None).expect("M2.1 schema should upgrade");
        let restored = upgraded
            .custom_monitor(enabled.id.clone())
            .await
            .expect("monitor should remain readable");
        assert_eq!(restored.definition, CustomMonitorDefinition::WindowedCount);
        assert_eq!(restored.threshold, enabled.threshold);
        let recovered = upgraded
            .claim_due_custom_monitors(Utc::now(), 1)
            .await
            .expect("legacy result should recover")
            .pop()
            .expect("journaled result should remain due");
        assert_eq!(recovered.result, Some(legacy_result));
    }

    #[tokio::test]
    async fn custom_monitor_due_run_is_bounded_and_invalidated_by_disable() {
        let auth = AuthService::open_in_memory().expect("auth store should open");
        let monitor = custom_monitor_fixture(&auth, "scheduled").await;
        let (pending, _, test_generation) = auth
            .begin_custom_monitor_test(monitor.id.clone(), monitor.revision, 1)
            .await
            .expect("test should begin");
        let (tested, committed) = auth
            .complete_custom_monitor_test(
                pending.id.clone(),
                test_generation,
                pending.schedule_generation,
                "1:2:1184:3".into(),
                1,
            )
            .await
            .expect("test should complete");
        assert!(committed);
        let enabled = auth
            .set_custom_monitor_enabled(tested.id.clone(), tested.revision, true, 1)
            .await
            .expect("tested monitor should enable");
        let due = auth
            .claim_due_custom_monitors(Utc::now(), 100)
            .await
            .expect("due monitor should claim");
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].monitor.id, enabled.id);
        let aligned_next = auth
            .custom_monitor(enabled.id.clone())
            .await
            .expect("claimed monitor should load")
            .next_run_at
            .expect("enabled monitor should have a next run");
        assert_eq!(
            aligned_next
                .timestamp()
                .rem_euclid(enabled.interval_seconds as i64),
            CUSTOM_MONITOR_BOUNDARY_GRACE_SECONDS
        );
        assert_eq!(
            due[0].credential.secret_source,
            "env:COUNT_MONITOR_PASSWORD"
        );
        assert!(
            auth.custom_monitor_run_is_current(
                enabled.id.clone(),
                due[0].run_id.clone(),
                enabled.schedule_generation,
            )
            .await
            .expect("run currency should load")
        );
        auth.mark_custom_monitor_run_blocked(
            enabled.id.clone(),
            due[0].run_id.clone(),
            "storage_backpressure".into(),
        )
        .await
        .expect("blocked occurrence should remain journaled");
        let recovered = auth
            .claim_due_custom_monitors(Utc::now(), 100)
            .await
            .expect("an interrupted journaled run should be recovered");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].run_id, due[0].run_id);
        assert_eq!(
            recovered[0].blocked_reason.as_deref(),
            Some("storage_backpressure")
        );
        assert_eq!(recovered[0].journal_state, "blocked");
        let started_at = Utc::now();
        let journaled_result = CustomMonitorRun {
            schema_version: 1,
            run_id: due[0].run_id.clone(),
            run_kind: blackbear_core_domain::CustomMonitorRunKind::Scheduled,
            monitor_id: enabled.id.clone(),
            config_revision: enabled.revision,
            schedule_generation: enabled.schedule_generation,
            interval_seconds: enabled.interval_seconds,
            scheduled_at: due[0].scheduled_at,
            started_at,
            completed_at: Utc::now(),
            source_as_of: None,
            fresh_until: None,
            window_start: None,
            window_end: None,
            scope: blackbear_core_domain::DatabaseScope {
                project_id: enabled.project_id.clone(),
                environment: "production".into(),
                engine: DatabaseEngine::PostgreSql,
                instance_id: enabled.connection_id.clone(),
                database_name: "app".into(),
            },
            template: blackbear_core_domain::CustomMonitorTemplate::WindowedCount,
            count: None,
            measurement: None,
            availability: blackbear_core_domain::EvidenceAvailability::Unavailable,
            coverage: blackbear_core_domain::EvidenceCoverage::Skipped,
            reason_code: Some("storage_backpressure".into()),
            threshold_state: blackbear_core_domain::ThresholdState::Unknown,
            database_operation_duration_ms: None,
            encoded_batch_bytes: None,
            missed_intervals: due[0].missed_intervals,
            source_epoch: None,
            cancellation_state: blackbear_core_domain::CancellationState::Unconfirmed,
        };
        assert!(
            auth.save_custom_monitor_run_result(journaled_result.clone())
                .await
                .expect("immutable result should be journaled")
        );
        let recovered_result = auth
            .claim_due_custom_monitors(Utc::now(), 100)
            .await
            .expect("a durable result should be recovered without re-querying");
        assert_eq!(recovered_result[0].journal_state, "result");
        assert_eq!(recovered_result[0].result.as_ref(), Some(&journaled_result));
        assert!(
            auth.complete_custom_monitor_run(
                enabled.id.clone(),
                due[0].run_id.clone(),
                enabled.schedule_generation,
                Some("cancellation_unconfirmed".into()),
            )
            .await
            .expect("durable finalization should atomically suspend the monitor")
        );
        assert!(
            !auth
                .custom_monitor_run_is_current(
                    enabled.id.clone(),
                    due[0].run_id.clone(),
                    enabled.schedule_generation,
                )
                .await
                .expect("late run should fail closed")
        );
        let suspended = auth
            .custom_monitor(enabled.id.clone())
            .await
            .expect("suspended monitor should load");
        assert_eq!(suspended.status, "disabled");
        let audit_before = auth
            .list_control_audit_events(enabled.id.clone(), 100)
            .await
            .expect("audit should load");
        assert!(matches!(
            auth.set_custom_monitor_enabled(enabled.id.clone(), suspended.revision, false, 1,)
                .await,
            Err(AuthError::CustomMonitorStateChanged)
        ));
        assert_eq!(
            auth.list_control_audit_events(enabled.id.clone(), 100)
                .await
                .expect("audit should still load"),
            audit_before
        );
        assert!(
            auth.claim_due_custom_monitors(Utc::now(), 100)
                .await
                .expect("disabled monitor is not due")
                .is_empty()
        );
        assert!(
            auth.list_custom_monitors_for_access(Some(Vec::new()), None, 10)
                .await
                .expect("empty authorization denies")
                .is_empty()
        );
    }
}
