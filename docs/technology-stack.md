# Technology Stack

> [!NOTE]
> Hub and edition-specific components below are architectural options retained
> for evaluation. They are not current products. The repository and its modular
> monolith are the source of truth for the one public open-source implementation.

## Status

This document proposes the Blackbear v1 stack. Components marked as validation
spikes must pass Phase 0 acceptance tests before they become support commitments.
Dependency versions will be pinned only when the Rust workspace and lockfile are
created.

The stack describes the destination architecture. The immediate implementation
subset is defined by [the Community MVP scope](mvp-scope.md); unneeded v1 seams
must not delay the first public PostgreSQL vertical slice.

## Architecture Rule

Start as a modular monolith and split only at an existing process boundary:

```text
Tier 1 Databases
       │
       ▼
Blackbear Node (Rust)
       ├── Connectors
       ├── Collector + Durable Outbox
       ├── Normalize / Redact / Lineage
       ├── Ingestion + Query API
       ├── Local Identity / ACL
       └── Embedded Web UI
                  │
                  ▼
              ClickHouse

Enterprise Hub (Rust)
       ├── Global Identity / ACL
       ├── Node Enrollment / Policy
       ├── Fleet Query / Evidence API
       └── Audit / Entitlements
             │              │
             ▼              ▼
        PostgreSQL     Enrolled Nodes
```

Community runs a `blackbear` binary and ClickHouse. Enterprise adds the Hub and
PostgreSQL; it does not replace the Node collection path.

### Stack Design Principles

Blackbear separates product contracts from infrastructure choices:

- Connectors emit versioned domain observations, never storage-specific rows.
- The query service owns QAN, DPA, log-search, plan, and lineage contracts; API
  handlers never issue backend-specific queries directly.
- Control state and telemetry state remain separate because they have different
  consistency, backup, and authorization requirements.
- Every mandatory service must justify its operational cost in Community.
- Optional integrations may export or federate data, but cannot become hidden
  runtime dependencies.
- Storage adapters are replaceable at crate boundaries, but v1 supports one
  primary telemetry backend to keep migrations, backup, ACL, and support paths
  testable.
- Edition limits are enforced in the control and API layers, not by corrupting,
  encrypting, or trapping customer telemetry in a proprietary format.

This gives the project room to change a backend after measured evidence without
pretending that ClickHouse, VictoriaLogs, and a metrics store expose equivalent
semantics.

## Adopt for v1

### Rust Runtime and Services

| Concern | Choice | Reason |
| --- | --- | --- |
| Toolchain | Stable Rust with a declared MSRV | Reproducible builds and controlled upgrades |
| Async runtime | Tokio | Connector scheduling, HTTP, gRPC, and cancellation |
| HTTP server | Axum with Tower middleware | Shared timeout, tracing, auth, limits, and testable services |
| Internal RPC | Tonic with Protocol Buffers | Versioned Node/Hub and ingestion contracts |
| Serialization | Serde | Configuration and external JSON types |
| CLI | Clap | Node, Hub, diagnostics, migration, and support commands |
| Errors | Typed domain errors; anyhow only at binary boundaries | Stable APIs and actionable diagnostics |
| Logging | `tracing` | Structured events and async-aware spans |
| Telemetry export | OpenTelemetry OTLP | Vendor-neutral self-observability |

Axum uses the Tokio, Hyper, and Tower ecosystem, which lets HTTP and gRPC paths
share middleware concepts. OpenTelemetry for Rust remains under active
development, so Blackbear should expose a thin internal telemetry facade and pin
compatible releases rather than exposing SDK types throughout domain crates.

### Database Connectors

Every engine implements the Blackbear Connector SDK and returns normalized domain
types. Drivers do not leak their row, error, or connection types outside the
connector crate.

| Engine | Initial driver direction | Phase 0 requirement |
| --- | --- | --- |
| PostgreSQL | `tokio-postgres` with Rustls where compatible | Privilege, TLS, failover, cancellation, and statistics-reset tests |
| Microsoft SQL Server | Native async Rust TDS (`tiberius`) | SQL auth, TLS, Query Store, version-specific permissions, cancellation, and later AG/enterprise-identity qualification |
| Oracle Database | `rust-oracle` over ODPI-C and Oracle Instant Client | Client packaging, TLS, wallet, service failover, CDB/PDB, and license-safe query tests |

PostgreSQL and the current SQL Server connector use native async drivers on the
Tokio I/O lane. SQL Server ODBC remains only a future evaluation for enterprise
authentication modes that native TDS cannot qualify. Oracle necessarily adds a
client-library and blocking-call boundary; its collector uses a bounded dedicated
worker pool so blocking OCI calls cannot starve Tokio.

Connection behavior:

- One bounded, gated database session per collection operation in the current
  Preview; any future pool remains explicitly bounded per database
- Read-only collector transactions where the engine supports them
- Per-query timeout and cancellation
- Jittered schedules and collection budgets
- Circuit breaker after repeated failures
- Explicit TLS verification; no silent insecure fallback
- Credentials are resolved only after database-session admission, exist
  transiently in in-memory connector configuration, and are never serialized to
  telemetry, outbox, logs, or API responses

### Telemetry and Control Storage

| Data | Store |
| --- | --- |
| Query statistics, waits, samples, health, events, plans, and history | ClickHouse |
| Current local users, sessions, ACL, connectors, jobs, and settings | SQLite in Community |
| Global identity, policy, enrollment, audit index, and entitlements | PostgreSQL in Enterprise Hub |
| Current lineage graph and object catalog | SQLite locally; PostgreSQL globally |
| Historical relationship edges | ClickHouse |
| Long-term evidence and bulk export | Parquet in S3-compatible object storage |

ClickHouse is the v1 analytical store because its TTL supports deletion, rollup,
and movement across storage volumes, while incremental materialized views shift
common aggregation work to ingestion. Blackbear owns all schemas and migrations;
connectors never write directly to storage tables.

VictoriaMetrics was considered as the primary store. It remains an excellent
destination for Blackbear's own numeric metrics, but its metric-name, labels,
numeric-value, and timestamp model is not the best primary representation for
query samples, execution plans, wait events, relationship edges, typed evidence,
and high-churn query identities. The decision and reversal criteria are recorded
in [ADR 0001](adr/0001-clickhouse-primary-telemetry-store.md).

VictoriaLogs is a closer fit for raw database logs, audit messages, alert events,
full-text search, and live tailing. It is not the proposed primary QAN/DPA store:
its log model is a flat event whose field values are strings, while Blackbear
needs strongly typed numeric aggregates, structured plan attributes, versioned
lineage edges, and predictable analytical joins. A future `storage-victorialogs`
or export adapter may make it an optional raw-log backend. Blackbear will not
bundle both ClickHouse and VictoriaLogs in Community v1.

Community uses a bounded local ClickHouse configuration with a 14-day detail
retention default. The configured 90-day rollup retention is reserved;
`rollups_active=false` until a real rollup store is implemented. Larger or
clustered ClickHouse topologies remain future qualification work behind the same
logical query service.

SQLite and PostgreSQL control stores implement one repository contract, but SQL
is allowed to differ behind each implementation. Do not force a lowest-common-
denominator ORM abstraction over authorization transactions.

### Ingestion and Processing

```text
Connector observation
        │
        ▼
Validate → normalize → redact → fingerprint
        │
        ▼
Bounded repository admission
        │
        ▼
Versioned JSON durable local outbox
        │
        ▼
ClickHouse batch writer
```

- Schema-versioned domain JSON is the current durable outbox envelope. A future
  Node/Hub transport may add Protocol Buffers without changing stored semantics.
- Validation and sensitive-data policy run before durable enqueue.
- Batches are bounded by row count, bytes, and time.
- A disk-backed outbox absorbs short outages and applies a fixed storage budget.
- Acknowledgement occurs only after durable acceptance at the configured boundary.
- Duplicate observations carry stable identifiers and are safe to replay.
- Backpressure reduces sampling before exhausting memory or disk.

Use Tokio channels and the durable outbox first. Do not require Kafka, NATS, or
another broker for v1. A future broker adapter must preserve ordering,
deduplication, tenant isolation, and acknowledgement semantics.

All channels, task groups, connection pools, CPU work, blocking-driver work,
caches, and result sets are bounded. Async I/O, ODBC/OCI calls, CPU parsing, and
interactive storage queries use separate admission budgets so one workload cannot
starve the others. The complete concurrency, overload, and memory model is defined
in [runtime performance and resources](runtime-performance.md).

### API

| Surface | Protocol |
| --- | --- |
| Browser and external clients | Versioned HTTP/JSON |
| AI Integration API | HTTP/JSON described by OpenAPI and JSON Schema |
| Live UI updates | Server-Sent Events |
| External event delivery | Signed webhooks with replay identifiers |
| Node-to-Hub control | gRPC with mutual TLS |
| Node-to-Hub evidence federation | gRPC streaming behind the Hub API |

Do not add GraphQL initially. QAN/DPA queries need explicit cost, time-range,
dimension, pagination, and authorization controls that are clearer in dedicated
routes.

API requirements:

- OpenAPI generated or verified in CI
- Stable error codes and request identifiers
- Cursor pagination for high-cardinality lists
- Bounded time ranges and result sizes
- Cancellation and deadlines propagated to storage
- Authorization before storage queries are constructed
- Evidence source, freshness, redaction, and capability state in responses

### Authentication and Authorization

Community:

- Local accounts using Argon2id password hashes
- Opaque, secure, same-site session cookies
- Short-lived personal tokens for local API experiments
- Built-in roles and database-scoped ACL stored in SQLite

Enterprise Hub:

- OIDC as the first federation protocol
- Group synchronization and SCIM after the identity model stabilizes
- Service identities for automation and AI Integration API clients
- Global roles, resource scopes, explicit restrictions, and audit in PostgreSQL
- Signed policy snapshots distributed to Nodes over mutual TLS

Do not copy user passwords between Nodes. Do not place the entire authorization
decision in a browser token. The API resolves current policy for every request,
job, stream, export, and federated Node call.

The initial authorization engine is an internal scoped-RBAC service with an
explicit subject-role-resource-permission model. Add an external policy-engine
adapter only after the resource model and consistency requirements are proven.

### Web Application

| Concern | Choice |
| --- | --- |
| Language | TypeScript |
| UI | React |
| Build | Vite |
| Server state | TanStack Query |
| Routing | TanStack Router or React Router, selected by a short spike |
| Tables | TanStack Table |
| Charts | Apache ECharts |
| Styling | CSS variables and a small internal component system |
| Graph visualization | A focused graph library selected after lineage data exists |

The web build is served as static assets by the Rust API in production. Do not
require a Node.js server at runtime. Generate a typed API client from OpenAPI and
keep authorization and entitlement enforcement on the backend.

Community and Enterprise are separate application compositions over shared
feature packages; Enterprise-only UI must not become `if pro` branches scattered
through Community components. The feature boundaries, investigation experience,
and quality gates are defined in [the web architecture](web-architecture.md).

Avoid adopting a large UI kit before QAN, DPA, timeline, and lineage interaction
patterns are understood. Accessibility, keyboard navigation, timezone handling,
and high-cardinality virtualized tables are release requirements.

### Query Parsing and Lineage

- Define an engine-dialect parser interface.
- Use a Rust SQL parser as a bootstrap, not as the source of truth for every
  dialect construct.
- Resolve names against versioned catalog snapshots at the Node.
- Correlate static results with engine-native runtime plans.
- Cache by engine, database, fingerprint, query hash, and schema version.
- Store current graph edges in the control database and history in ClickHouse.
- Do not introduce a graph database before relational and analytical queries fail
  measured requirements.

### Secrets and Cryptography

- Rustls for service-to-service TLS where protocol compatibility permits
- Mutual TLS for Node enrollment and Hub control
- Envelope-encrypted stored secrets with a pluggable key provider
- Environment or file secrets only for initial bootstrap
- Kubernetes Secret, external secret store, and cloud identity adapters later
- Offline-verifiable signed Enterprise entitlements
- No custom cryptographic algorithms

### Deployment

Blackbear supports agentless, Satellite Node, and hybrid deployment modes. The
default Community path is agentless: one Node connects to databases over their
native read-only protocols and requires no database-host installation. Enterprise
may enroll outbound-only Satellite Nodes near segmented database networks. Both
modes use the same connectors and normalized evidence contracts; see
[deployment modes](deployment-modes.md).

Linux x86_64 is the first production reference platform. Linux ARM64 begins as a
Preview target; Apple Silicon is a first-class development and Docker evaluation
environment; Windows x86_64 begins with native Node Preview plus Docker/WSL2 for
the full local stack. OCI images target `linux/amd64` and `linux/arm64`.
Support levels and promotion gates are defined in
[the platform strategy](platform-support.md).

Community:

```text
Docker Compose
├── blackbear
└── clickhouse
```

The `blackbear` container includes the API, scheduler, processor, embedded SQLite
control store, CLI, and static web assets. Oracle support uses an explicitly
packaged image variant or mounted Instant Client accepted by the operator.

Enterprise:

```text
Helm release
├── blackbear-hub
├── blackbear-node or remote Node enrollment
├── PostgreSQL
├── ClickHouse or external ClickHouse
└── S3-compatible object storage (optional)
```

OCI images, Helm, Kubernetes, and Linux are the primary deployment targets.
Package air-gapped image bundles and configuration schemas before Enterprise GA.

### Engineering and Supply Chain

- Cargo workspace and committed lockfile
- `rustfmt`, Clippy, unit tests, integration tests, and documentation tests
- Faster test runner and test partitioning when the suite justifies them
- Dependency license and advisory checks in CI
- Reproducible OCI builds, SBOM, provenance, and signed release artifacts
- Database compatibility tests against declared Tier 1 versions
- Property and fuzz tests for parsers, redaction, envelopes, and policy inputs
- Load, soak, restart, failover, upgrade, and downgrade tests
- TypeScript lint, type-check, component, accessibility, and end-to-end tests

## Do Not Adopt Yet

- Microservices per domain
- Kafka, NATS, or Redpanda
- Redis as a mandatory cache or job backend
- Elasticsearch or OpenSearch for product search
- A dedicated graph database
- Kubernetes operators
- Temporal or another workflow engine
- GraphQL
- A Blackbear-hosted AI model or AI orchestration runtime
- Dynamically loaded Rust plugins with an unstable ABI

Each addition must have a measured bottleneck, failure requirement, or customer
integration that cannot be met cleanly by the current stack.

## Proposed Workspace

```text
blackbear/
├── Cargo.toml
├── crates/
│   ├── core-domain/
│   ├── telemetry-envelope/
│   ├── connector-sdk/
│   ├── connector-postgres/
│   ├── connector-mssql/
│   ├── connector-oracle/
│   ├── collector/
│   ├── outbox/
│   ├── processor/
│   ├── lineage/
│   ├── storage-clickhouse/
│   ├── control-store/
│   ├── authz/
│   ├── api/
│   ├── node/
│   ├── hub/
│   └── cli/
├── proto/
├── web/
├── deploy/
│   ├── compose/
│   └── helm/
├── tests/
└── docs/
```

Crate boundaries communicate through domain traits and types, not network calls.
The workspace layout preserves future extraction without paying distributed-
system cost during the first releases.

## Phase 0 Validation Spikes

### Storage

- Ingest representative Tier 1 query and wait telemetry into ClickHouse.
- Measure sustained inserts, top-query latency, high-cardinality filters,
  materialized rollups, TTL behavior, backup, restore, and disk pressure.
- Replay the same raw database log corpus through VictoriaLogs and ClickHouse;
  measure ingest cost, full-text/facet latency, live tailing, field typing, and
  the operational cost of a separate log path.
- Keep VictoriaLogs optional unless the benchmark shows that raw-log search is a
  release-critical workload that ClickHouse cannot meet within the published
  resource and latency budgets.
- Test the smallest Community deployment footprint.
- Compare exported Parquet query cost before deciding whether DataFusion is needed
  inside the product.

### Drivers

- PostgreSQL: extension absence, statistics reset, replica, TLS, and failover.
- SQL Server: qualify native TDS for auth, TLS, cancellation, Query Store,
  availability groups, packaging, and maintenance risk; evaluate ODBC only for
  enterprise identity modes not covered by the native path.
- Oracle: Instant Client packaging, blocking isolation, wallet/TLS, CDB/PDB,
  failover, and license-safe sources.

### API and ACL

- Prove database-scope filtering before ClickHouse query construction.
- Prove unauthorized objects cannot leak through counts, errors, caches, or SSE.
- Generate and consume the OpenAPI client from the React application.
- Exercise Community and Pro AI Integration API route boundaries.

### Operations

- Kill and restart each process during collection and ingestion.
- Fill memory, outbox disk, and ClickHouse disk budgets deliberately.
- Upgrade and downgrade schemas with retained data.
- Produce a redacted support bundle without database or service credentials.
- Saturate async, blocking-driver, CPU, ingestion, and API lanes independently;
  verify bounded memory and priority isolation.
- Run native smoke tests on Linux x86_64/ARM64, Apple Silicon, and Windows x86_64
  before promoting any platform support claim.

## Decision Gates

The proposed stack is accepted for v1 only when:

- Community starts reproducibly with one documented command.
- Tier 1 drivers meet authentication, TLS, timeout, and cancellation needs.
- Collection and retention remain within published overhead and disk budgets.
- QAN top-query and DPA investigation queries meet the target latency under the
  benchmark dataset.
- Node continues collecting safely during Hub and network outages.
- ACL tests prove tenant and database isolation end to end.
- Backup, restore, upgrade, downgrade, and support-bundle workflows pass.
