# ADR 0001: ClickHouse as the Primary Telemetry Store

- Status: Proposed
- Date: 2026-08-21
- Decision owners: Maintainers

## Context

Blackbear needs to store and query more than numeric infrastructure metrics:

- Query fingerprints, samples, statistics, dimensions, and plan history
- Wait events, locks, blocking chains, and deadlocks
- Configuration, schema, deployment, and incident events
- Typed evidence packages for external automation
- Query-to-object relationships and historical lineage edges
- High-resolution detail, rollups, and tiered retention

The first supported engines have different telemetry shapes. The primary store
must allow versioned typed schemas and engine-native extension fields while still
supporting one common QAN and DPA query model.

ClickHouse, VictoriaMetrics, and VictoriaLogs were considered for the v1
telemetry store.

## Decision

Use ClickHouse as the primary Blackbear telemetry and historical-evidence store.
Use SQLite for Community control state and PostgreSQL for Enterprise Hub control
state.

Do not bundle VictoriaMetrics in v1. Export Blackbear self-observability through
OpenTelemetry/OTLP and Prometheus-compatible metrics so an operator may use
VictoriaMetrics externally if desired.

Do not bundle VictoriaLogs in v1. Keep a future integration boundary for raw
database logs, audit messages, and event search without making it part of the
typed QAN/DPA storage model.

## Comparison

| Requirement | ClickHouse | VictoriaMetrics |
| --- | --- | --- |
| Core data model | Typed columnar tables with numeric, string, array, map, and structured columns | Numeric time-series samples identified by metric name and string labels |
| Query language | SQL over typed tables | MetricsQL over metric series |
| Top queries and arbitrary dimensions | Natural aggregation, filtering, sorting, and windowing | Possible after encoding dimensions as labels, but query identity increases series churn |
| Query samples and plan documents | Store as typed/string columns with separate redaction and TTL | Not a natural metric sample; would require another store or VictoriaLogs |
| Wait and incident events | Event tables plus aggregations | Numeric wait metrics fit; event detail needs a different representation |
| Query lineage and relationships | Current/history edge tables and SQL joins | Not a relationship or graph-oriented model |
| Retention | Table/column TTL, deletion, rollup, and movement across volumes | Retention period for time series; per-series retention filters are an Enterprise feature |
| Pre-aggregation | Incremental materialized views and aggregate states | Recording rules or stream aggregation for metric series |
| Prometheus compatibility | Available through integrations, not the native product model | First-class strength |
| Single-node footprint | Heavier operational dependency | Strong, lightweight single-node deployment |
| Infrastructure metrics only | Capable but broader than necessary | Excellent fit |
| Mixed QAN/DPA evidence | Strong fit | Would require multiple Victoria products or substantial encoding compromises |

VictoriaMetrics documentation describes a metric as a numeric observation with a
name, string labels, value, and timestamp. It also recommends avoiding volatile
labels such as query identifiers because every unique label set creates a new
time series. That guidance conflicts with representing Blackbear query identities
as the primary storage model.

ClickHouse TTL can delete, roll up, or move aged data between storage volumes.
Incremental materialized views can move aggregation cost to ingestion, which
matches Blackbear's detail-plus-rollup direction. The current Community default
retains detail for 14 days. The configured 90-day rollup duration is reserved;
rollups are not active until a real rollup store is implemented.

## VictoriaLogs Assessment

VictoriaLogs is substantially closer to Blackbear's event workload than
VictoriaMetrics. Its strengths include structured wide-event ingestion,
high-cardinality field search, full-text filtering, aggregations, joins, facets,
live tailing, and OpenTelemetry log ingestion. It is a credible optional backend
for raw database logs and audit/event exploration.

It is not the proposed primary store for Blackbear v1 because its stored event
model is flat and field values are strings; numeric, Boolean, and array values
are converted to strings during ingestion. Blackbear's primary model requires:

- Typed counters, durations, percentiles, rates, and aggregate states
- Structured and versioned execution-plan attributes
- Stable table, column, and relationship identifiers
- Historical lineage edges and analytical joins across evidence types
- Materialized rollups with explicit numeric semantics

Those workloads can be encoded as logs, but the encoding would move schema and
type correctness into every query. It would also make the central store less
natural for QAN and DPA merely to improve one raw-log workload.

The v1 boundary is therefore:

| Workload | Primary path |
| --- | --- |
| QAN statistics, waits, plans, incidents, and lineage history | ClickHouse |
| Blackbear process metrics | Prometheus-compatible and OTLP export |
| Raw database and audit logs | Bounded ClickHouse support first; optional VictoriaLogs adapter after Phase 0 evidence |
| Transactional users, ACL, configuration, and entitlements | SQLite or PostgreSQL control store |

## Why Not Use Both

Using VictoriaMetrics for numeric metrics, VictoriaLogs for raw events, and
ClickHouse for query analytics would optimize each narrow workload, but it would
add:

- Two ingestion and retry paths
- Two backup, restore, HA, and upgrade procedures
- Cross-store authorization and tenant-isolation risk
- Timestamp alignment and federated-query complexity
- More containers and memory in every Community deployment
- More support combinations across 20 database connectors

The v1 benefit does not justify that operational and testing cost. Blackbear can
store health metrics in ClickHouse and export a Prometheus-compatible surface for
customers that already operate a metrics backend.

## Consequences

Positive:

- One analytical query path for QAN, DPA, plans, events, and lineage
- Typed schemas and engine-native extension fields
- SQL-based investigation and materialized rollups
- Retention and storage-tier controls align with edition packaging
- Fewer mandatory services than a dual-store design

Negative:

- Community requires a ClickHouse process in addition to the Blackbear binary
- Blackbear must tune schemas, ordering keys, partitions, batching, and merges
- ClickHouse is not the ideal transactional control store
- Prometheus-native users need an export/integration surface
- Small installations may have a larger footprint than a metrics-only store

## Validation Required

This proposal becomes Accepted only after Phase 0 proves:

- Community deployment starts reliably with one documented command
- Resource footprint is acceptable on the minimum supported host
- Tier 1 ingestion meets sustained row and byte targets
- Top-query, time comparison, blocking, plan, and lineage queries meet latency
  targets at representative cardinality
- TTL, rollup, disk pressure, backup, restore, and schema migration behave safely
- Database-scoped ACL filters are applied before queries execute
- Exported Prometheus/OTLP metrics cover Blackbear self-monitoring needs

## Reversal Criteria

Reconsider VictoriaMetrics, VictoriaLogs, or a split store if measured production
evidence shows that:

- Numeric time-series volume dominates cost and cannot be managed efficiently in
  ClickHouse
- Community ClickHouse footprint prevents adoption on target hosts
- Required Prometheus semantics cannot be provided through the export surface
- Raw-log ingest, full-text search, or live tailing cannot meet published targets
  in ClickHouse, and customers require those capabilities in the core product
- A separate metric path materially improves reliability or cost enough to
  justify dual-store operations

Reconsider an embedded DataFusion/Parquet path if Community deployment footprint,
not metric throughput, is the blocking constraint.
