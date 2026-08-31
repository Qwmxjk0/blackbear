# Community MVP Scope

> [!NOTE]
> This is the original sequencing plan and its week estimates are historical.
> M1 and M2 are now complete Preview safety gates. Use
> [product milestones](product-milestones.md) for current delivery status and
> [engine compatibility](engine-compatibility.md) for current support claims.

## Outcome

The first Blackbear release train should let an external user install the product,
connect PostgreSQL without a host agent, and find the SQL workloads consuming
database time. The next Preview adds Microsoft SQL Server using the same product
workflow. Together they form the internal-company MVP. This is a real vertical
slice, not a UI mockup and not an Enterprise foundation release.

Target: PostgreSQL public Preview in 8–10 weeks and SQL Server Preview by weeks
12–14 for a focused small team. With two developers working on connector and core
tracks, SQL Server work may overlap from week 5 and target week 12. Re-estimate
after the first two-week vertical slice; do not hide a schedule change by lowering
the security or data-integrity gates.

PostgreSQL is released first because implementing multiple connectors before one
end-to-end path works would delay real feedback and freeze the common model too
early. SQL Server begins as soon as the vertical contract stabilizes because both
engines are required for internal use. MySQL remains the third Tier 1 connector
after these two paths are reliable.

## The v0.1 User Journey

```text
./scripts/ops/start.sh
        │
        ▼
Create local admin
        │
        ▼
Add PostgreSQL connection and run privilege test
        │
        ▼
Wait for first collection
        │
        ▼
Overview → Top Queries → Query Detail → Evidence / Export
        │
        ▼
Create DBA or Viewer and scope access to selected databases
```

The median target from an empty machine to a useful QAN screen is below 15
minutes, excluding firewall or database change-approval time.

## Shared Product Must Ship

### Installation and Operations

- Signed `linux/amd64` and `linux/arm64` Blackbear images
- Docker Compose with Blackbear and a pinned ClickHouse release
- Apple Silicon Docker evaluation path
- Configuration schema, migrations, health endpoints, and `blackbear doctor`
- A synthetic demo dataset that requires no live database
- Backup, restore, export, upgrade, and clean uninstall documentation

### PostgreSQL Connector

- Agentless TLS connection using a least-privilege account
- Connection/privilege/capability test before enabling collection
- Inventory for server, database, schema, and relevant extension availability
- Bounded `pg_stat_statements` collection with reset detection
- Current activity, waits, blocking, and locks using safe polling budgets
- Query fingerprint, normalized statistics, and optional redacted sample
- Connector freshness, failure, duration, and database-side overhead evidence

If `pg_stat_statements` is unavailable, the UI must explain the limitation and
show supported health/activity evidence. It must not claim full QAN capability.

### SQL Server Connector Preview

- Native async Rust TDS with a published version/authentication matrix; ODBC is
  only a future enterprise-identity evaluation
- TLS, SQL authentication, and the exact enterprise identity mode required by the
  internal environment validated before a public support claim
- Instance, database, availability-group, Query Store, and permission capability
  detection
- Query Store QAN where enabled, with DMV fallback capabilities stated explicitly
- Current requests, waits, sessions, blocking chains, and deadlock evidence where
  safe sources are available
- Statistics reset/eviction, Query Store state, capture mode, and freshness shown
  as evidence metadata
- Generated least-privilege collector account scripts and an explainable
  privilege test
- The same normalized Top Queries and Query Detail API/UI used by PostgreSQL

### Product API and UI

- Local sign-in and secure session handling
- Setup, Overview, Top Queries, Query Detail, Current Activity/Blocking, Users and
  Access, and System Health screens
- Global time range and database scope preserved in the URL
- Query ranking by total time, calls, mean time, rows, and shared/local I/O where
  available
- Time comparison and one query-statistics chart
- Bounded filters, sort, pagination, and CSV/JSON export
- Evidence freshness, reset, sampling, redaction, and missing-capability states
- Light/dark semantic theme foundations; accessibility and keyboard basics

### Security and Data Lifecycle

- Local Admin, DBA, and Viewer roles
- Database-scoped allow rules enforced by the API before storage queries
- Tests against leaks through totals, cache keys, errors, export, and live updates
- Encrypted transport, safe secret storage, redaction, audit of administrative
  changes, and no plaintext credentials in logs/support bundles
- Configurable detail and rollup retention with visible storage impact
- User-owned export and deletion; no telemetry lock-in

### Engineering Gates

- Rust workspace and domain/connector/storage/authz boundaries
- Bounded channels, connection pools, driver work, caches, batches, and result sets
- CI for formatting, linting, unit/integration tests, dependency policy, and OCI
  artifacts
- A reproducible reference workload and benchmark report
- Restart/replay/idempotency, queue saturation, disk pressure, and memory-soak
  tests
- OpenAPI checked in CI and a generated TypeScript client

## Explicitly Not in the First PostgreSQL Preview

- Microsoft SQL Server production support or MySQL connector
- Fleet service, Satellite Node, OIDC, SCIM, or fleet-wide ACL
- Kubernetes, native Windows service, native macOS production package, or HA
- Alerts, anomaly detection, recommendations, AI endpoints, or orchestration
- Column-level lineage, fleet impact analysis, or a graph database
- VictoriaLogs adapter, object-storage tiering, or Parquet query federation
- Kafka, NATS, Redis, a workflow engine, or dynamically loaded plugins
- Fully customizable dashboards or a general-purpose query builder
- Billing, online activation, or enforcement that can make local data unavailable

These remain planned seams or later outcomes. They are not partially implemented
behind unfinished buttons.

SQL Server Preview is the immediate follow-up, not an open-ended later item. It is
allowed to expose capability gaps, but must not ship as placeholder navigation.

## Architecture Seams to Build Now

Only build a seam when v0.1 crosses it:

| Seam | v0.1 implementation | Later implementation |
| --- | --- | --- |
| Connector capability contract | PostgreSQL and SQL Server | MySQL and remaining engines |
| Telemetry repository | ClickHouse | Optional raw-log/archive adapters |
| Control repository | SQLite | PostgreSQL multi-node control state if required |
| Authorization | Local scoped RBAC | Global groups and distributed policy |
| Collection transport | In-process envelope and outbox | Node-to-Hub gRPC stream |
| Web composition | Blackbear console | Optional fleet workflows if demand exists |
| Platform abstraction | Linux containers | Native packages and Kubernetes qualification |

Do not implement placeholder microservices, a generic distributed scheduler, Hub
entitlements, or cross-store federation merely because a trait could exist.

## Delivery Plan

### Week 1: Walking Skeleton

- Rust and web workspaces, CI, Compose, migrations, health, and demo evidence
- One observation travels connector fixture → processor → ClickHouse → API → UI
- Freeze the v0.1 schema and API naming only after this path works

### Week 2: PostgreSQL Collection

- Connection, TLS, privilege/capability report, inventory, and statistics reset
- Bounded scheduler, timeout, cancellation, and connector health
- Run against a version matrix in CI

### Weeks 3–4: QAN Vertical Slice

- Fingerprint, normalized statistics, rollup, top-query API, and query detail
- Overview, Top Queries, Query Detail, time scope, filters, and demo mode
- Reference workload and first overhead/latency measurements

### Weeks 5–6: Trust Boundary

- Local users, Admin/DBA/Viewer, database-scoped ACL, sessions, audit, and export
- Redaction, retention TTL, deletion, freshness, gaps, and reset states
- Adversarial authorization and sensitive-data tests

### Weeks 7–8: Operability

- Activity/waits/blocking, diagnostics, backup/restore, restart/replay, disk pressure
- Apple Silicon Compose and multi-architecture image tests
- Documentation, screenshots, demo walkthrough, and clean-machine install test

### Weeks 9–10: PostgreSQL External Preview Buffer

- Fix installation and evidence-correctness failures from 3–5 design partners
- Run soak, upgrade, performance, security, and release-candidate gates
- Publish compatibility, known gaps, collection overhead, and signed v0.1 artifacts

If the buffer is unused, pull the next PostgreSQL investigation workflow forward;
do not silently expand PostgreSQL scope before the SQL Server internal requirement
is addressed.

### Weeks 5–12/14: Overlapping SQL Server Track

- Weeks 5–6: validate company authentication, native TDS packaging, TLS, Query Store,
  DMV permissions, and supported SQL Server versions
- Weeks 7–9: implement capability discovery, QAN normalization, current waits and
  blocking against the stable connector contract
- Weeks 10–11: dogfood on selected internal non-production databases with query
  samples disabled and strict collection budgets
- Weeks 12–14: fix compatibility/overhead issues, publish the SQL Server Preview,
  and document gaps separately from PostgreSQL

If only one developer is available, protect the PostgreSQL public release and run
this track sequentially. Do not create two unfinished UIs or duplicate ingestion
code to appear parallel.

## Definition of Done

Each Preview is publishable only when:

- A user outside the development team installs it from the public documentation.
- First useful evidence appears without editing source or database tables.
- An unauthorized user cannot infer another database through UI or API behavior.
- A collector restart neither duplicates nor silently loses accepted observations.
- Retention, export, backup, restore, upgrade, and deletion work on retained data.
- The Node remains within its published resource profile during a soak test.
- Known PostgreSQL versions, privileges, limitations, and collection overhead are
  visible and published for PostgreSQL; the SQL Server release must meet the same
  gate for its claimed versions and authentication modes.
- Users can report a problem with a redacted diagnostic bundle.

Downloads alone do not define success. The leading MVP outcome is that external
users keep it running and return to investigate a second database event.

Internal rollout and DBA/DE/DS feedback are defined in
[the internal dogfood plan](internal-dogfood-plan.md).

## Planning Rule

Maintain the two-year architecture and product plans, but time-box additional
design work. During MVP delivery:

- At least 80% of engineering time goes to the working vertical slice, tests,
  packaging, and user feedback.
- A new ADR is written only for an irreversible choice, security boundary,
  persistent data contract, public API, or material operating dependency.
- Every new request is classified as `v0.1`, `next`, or `later` with an explicit
  reason.
- No feature enters `v0.1` unless another item leaves or the schedule is revised.
