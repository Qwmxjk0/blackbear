# Engine Compatibility Architecture

## Decision

Blackbear has one engine-neutral capability and evidence contract. Version
detection, feature probes, privilege interpretation, and SQL strategies remain
inside each engine connector. There is no generic version-engine service.

The normalized result is stable while collection SQL may differ by engine,
version, distribution, edition, configuration, topology, and effective
privilege:

```text
bounded discovery -> engine-owned plan -> bounded collection -> normalized evidence
```

Version is inventory evidence, not proof that a capability works. A connector
uses source-shape and permission probes first, then version gates only where a
catalog or metric contract differs.

## Support States

| State | Meaning |
| --- | --- |
| `supported` | Release-qualified across the declared production matrix |
| `preview` | Real connector path passes the published container matrix but is not GA-qualified |
| `untested` | Safe discovery may run, but no compatibility claim is made |
| `unsupported` | The release deliberately does not collect from this version |

Capabilities independently report `available`, `restricted`, `unavailable`,
`unsupported`, `stale`, or `unknown`. None of these states is converted to a
numeric zero or a healthy diagnosis.

## Connector Boundary

The shared Connector SDK owns:

- Engine identity and non-SemVer version parts
- Namespaced capability IDs
- Capability state, reason code, and sanitized source ID
- Discovery schema version
- Connector-side row, query-text byte, and deadline budgets
- Batch completeness and source epoch evidence
- Native series identity and cumulative-versus-interval temporality
- Durable collection evidence and reset-safe read-time delta semantics

Each engine connector owns:

- Native driver and transport behavior
- Version/distribution/edition parsing
- Static read-only discovery probes
- Privilege and configuration interpretation
- Compiled SQL strategy selection
- Native counter-reset and topology semantics

Collection plans refer to compiled strategy IDs. Arbitrary or discovered SQL is
never persisted as a plan. Collectors never grant privileges, install extensions,
enable Query Store or Performance Schema consumers, or alter monitored settings.

## Qualification Matrix

The first executable matrix is PostgreSQL because it is the current vertical
slice. `scripts/test/postgres-version-matrix.sh` runs the latest patch releases of
upstream-supported PostgreSQL majors 14 through 18 sequentially. It validates:

- Exact server-version discovery
- Foundation mode without `pg_stat_statements`
- QAN mode with the extension preloaded and installed by the fixture DBA
- Full statistics visibility and restricted query-text visibility
- Version-specific source detection for `pg_stat_io`; the normalized I/O job is
  still reported `collector_not_implemented`
- Connector-side row, query-text size, and batch-byte admission
- `pg_stat_statements` reset changes the returned source epoch
- Query-text omission still collects native identity and counters without SQL
- Two real cumulative snapshots produce a delta only inside one reset epoch
- The connector compares epochs before and after the statistics query and rejects a detected
  reset race; deterministic in-query race qualification remains before a support claim
- A one-second collector-cost gate, unique session identity, deadline
  invalidation, server-side disappearance within two seconds, and fresh-session
  recovery

The matrix is Preview evidence only. Database-side cancellation/recovery and a
read-only one-session collector-cost/duty bound are qualified. Production
qualification additionally needs verified-CA TLS, workload A/B regression,
restart/reset, replica/failover, managed-service, and soak testing. Release qualification pins image digests; the local
developer harness pins both exact patch tags and the tested multi-architecture
image digests.

The PostgreSQL executable path now runs from persisted connection records through
the Node scheduler, typed secret/TLS connection builder, shared collection budget,
durable outbox, telemetry store, reset-safe delta ranking, and scoped API. Raw
cumulative samples are committed with collection evidence; the first sample,
epoch change, counter decrease, or reappearance after an intervening collection
starts a baseline and is never reported as numeric zero. Query text collection is
an explicit policy; the runtime default stores identity and counters without SQL.

The initial Microsoft SQL Server matrix covers real Developer containers for SQL
Server 2019 (15.x), 2022 (16.x), and 2025 (17.x). It exercises the encrypted TDS
transport with a loopback-only fixture certificate exception, version-specific
least-privilege Query Store access, discovery, interval aggregation, processing,
and telemetry storage. The production Node scheduler now dispatches PostgreSQL
and SQL Server through one shared collection budget and durable evidence path.

The connector keeps server version, edition/platform, database compatibility
level, and Query Store state separate. It queries only the two most recent closed
intervals, aggregates physical Query Store rows before applying `TOP(limit + 1)`,
and admits successful executions only. Query text is not joined or transported by
default and requires both explicit policy and the version-correct server-level
permission. Stable observation identity includes interval timestamps so Query
Store clear/reuse cannot overwrite unrelated history. Query Store rows are Delta
interval aggregates; future live DMV sources will be cumulative series.

Until a durable per-resource source watermark and bounded catch-up cursor are
implemented, every SQL Server batch is explicitly `Partial` with a recent-window
reason. An outage therefore cannot be mislabeled as complete history. Repeated
overlap rows use stable IDs and the newest committed collection wins
deterministically at read time.

M2 custom monitors extend that native TDS path for a deliberately narrower
SQL Server claim: Developer Edition on Linux for majors 15–17, compatibility
level 150 or later, SQL authentication, `NOT NULL datetimeoffset`, ordinary
rowstore tables, a leading covering nonclustered index, exact direct column
grants, and pre-enabled snapshot isolation. All five compiled
templates pass the pinned 2019/2022/2025 container matrix. This does not extend
the claim to Windows, Azure variants, non-Developer editions, `datetime2`,
partitioned/temporal/memory-optimized tables, or managed-service topology.

This remains Preview rather than a broad production support claim. Verified-CA
TLS, deterministic blocked-request cancellation, restart/clear,
read-only/off/restricted transitions, replica/failover, non-Developer editions,
Azure variants, workload A/B, and soak tests still need explicit production
qualification.

Future connectors use the same conformance suite without sharing engine SQL:

| Connector | Initial version families | Required variants before a support claim |
| --- | --- | --- |
| PostgreSQL | Upstream-supported majors | Extension on/off, least privilege, primary/replica, reset/failover, TLS |
| Microsoft SQL Server | Current supported enterprise releases | Edition/platform, database compatibility level, Query Store on/off/read-only, DMV permission profiles, AG failover |
| MySQL | Current LTS and supported innovation releases | Oracle MySQL distribution, Performance Schema consumers on/off, replica/failover, privilege profiles |
| MariaDB | Qualified separately from MySQL | Native version/distribution rules and source-shape fixtures |
| Oracle Database | Current supported long-term releases | CDB/PDB, license-safe sources, client packaging, wallet/TLS, service failover |
| ClickHouse | Release-pinned supported line | Native query/system-table shape, cluster topology, privilege profiles |

An engine appears in product navigation only after a real connector slice exists.
Container startup alone is never a production support claim.
