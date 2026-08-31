use async_trait::async_trait;
use blackbear_core_domain::{
    DatabaseEngine, DatabaseScope, MetricTemporality, QuerySeriesIdentity,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

pub const DISCOVERY_SCHEMA_VERSION: u16 = 1;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SupportState {
    Supported,
    Preview,
    Untested,
    Unsupported,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityState {
    Available,
    Restricted,
    Unavailable,
    Unsupported,
    Stale,
    Unknown,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct CapabilityId(pub String);

impl CapabilityId {
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    #[must_use]
    pub fn inventory() -> Self {
        Self::new("foundation.inventory")
    }

    #[must_use]
    pub fn least_privilege() -> Self {
        Self::new("foundation.least_privilege")
    }

    #[must_use]
    pub fn query_analytics() -> Self {
        Self::new("qan.statement_statistics")
    }

    #[must_use]
    pub fn query_text() -> Self {
        Self::new("qan.query_text")
    }

    #[must_use]
    pub fn current_activity() -> Self {
        Self::new("dpa.current_activity")
    }

    #[must_use]
    pub fn waits() -> Self {
        Self::new("dpa.waits")
    }

    #[must_use]
    pub fn blocking() -> Self {
        Self::new("dpa.blocking")
    }

    #[must_use]
    pub fn io_statistics() -> Self {
        Self::new("foundation.io_statistics")
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EngineVersion {
    pub display: String,
    pub major: u32,
    pub minor: u32,
    pub patch: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EngineIdentity {
    pub engine: DatabaseEngine,
    pub version: EngineVersion,
    pub variant: Option<String>,
    pub edition: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CapabilityStatus {
    pub capability: CapabilityId,
    pub state: CapabilityState,
    pub reason_code: Option<String>,
    pub evidence_source: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DiscoveryReport {
    pub schema_version: u16,
    pub discovered_at: DateTime<Utc>,
    pub scope: DatabaseScope,
    pub identity: EngineIdentity,
    pub support: SupportState,
    pub capabilities: Vec<CapabilityStatus>,
}

impl DiscoveryReport {
    #[must_use]
    pub fn capability(&self, capability: &CapabilityId) -> Option<&CapabilityStatus> {
        self.capabilities
            .iter()
            .find(|status| &status.capability == capability)
    }
}

#[derive(Clone, Debug)]
pub enum QueryTextPolicy {
    Omit,
    Collect,
}

#[derive(Clone, Debug)]
pub struct CollectionRequest {
    pub max_observations: usize,
    pub max_query_bytes: usize,
    pub max_batch_bytes: usize,
    pub deadline: Duration,
    pub query_text_policy: QueryTextPolicy,
}

#[derive(Clone, Debug)]
pub struct CollectionBatch {
    pub observations: Vec<RawQueryObservation>,
    pub discovery: DiscoveryReport,
    pub collected_at: DateTime<Utc>,
    pub source_epoch: Option<String>,
    pub temporality: MetricTemporality,
    pub complete: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RawQueryObservation {
    pub observation_id: String,
    pub observed_at: DateTime<Utc>,
    pub window_start: Option<DateTime<Utc>>,
    pub scope: DatabaseScope,
    pub series: QuerySeriesIdentity,
    pub sql: String,
    pub calls: u64,
    pub total_duration_ms: f64,
    pub rows: u64,
}

#[derive(Debug, Error)]
pub enum ConnectorError {
    #[error("connector connection failed: {0}")]
    Connection(String),
    #[error("connector discovery failed: {0}")]
    Discovery(String),
    #[error("connector collection failed: {0}")]
    Collection(String),
    #[error("connector operation timed out")]
    Timeout,
}

#[async_trait]
pub trait Connector: Send + Sync {
    fn name(&self) -> &'static str;

    async fn discover(&self) -> Result<DiscoveryReport, ConnectorError>;

    async fn collect_queries(
        &self,
        request: CollectionRequest,
    ) -> Result<CollectionBatch, ConnectorError>;
}
