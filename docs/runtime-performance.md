# Runtime Performance and Resource Model

## Goal

Blackbear should use available CPU cores and database/network concurrency without
letting tasks, queues, connections, caches, or result sets grow without a bound.
“Fast” means predictable under load, responsive during collection, and able to
degrade safely—not merely high throughput in an isolated benchmark.

Rust prevents many memory-safety errors, but it does not prevent memory leaks,
unbounded allocation, deadlocks, or overload by itself. These are architectural
and testing responsibilities.

## Execution Lanes

```text
                         Runtime Supervisor
                                  │
          ┌───────────────────────┼───────────────────────┐
          ▼                       ▼                       ▼
   Async I/O lane          Blocking-driver lane      CPU work lane
   Tokio workers           fixed bounded pools       fixed bounded pool
   PG/TDS/network/API      future ODBC/OCI calls     parse/fingerprint
          │                       │                  redact/lineage
          └──────────────┬────────┴──────────────┬────────┘
                         ▼                       ▼
                 bounded processing       bounded API/query
                      pipeline                admission
                         │                       │
                         └──────────┬────────────┘
                                    ▼
                           ClickHouse writers
```

### Async I/O Lane

Tokio runs network, PostgreSQL, native SQL Server TDS, HTTP, gRPC, timers,
cancellation, and lightweight coordination. A future must not perform blocking
driver work or long CPU parsing on a Tokio worker.

### Blocking-Driver Lane

Future ODBC or OCI adapters run in connector-specific bounded worker pools.
Limits exist per Node, engine, and database deployment. Blackbear does not submit
arbitrary work to an effectively unbounded blocking queue. Each driver call has
a database timeout and a Blackbear deadline; shutdown waits only for a
documented grace period. The current PostgreSQL and SQL Server connectors do not
use this lane.

### CPU Work Lane

SQL parsing, fingerprinting, redaction, plan normalization, and lineage extraction
run in a fixed CPU pool sized from an explicit resource profile. Large inputs are
rejected, truncated, or sampled before entering the pool. CPU work returns results
through bounded channels and checks cancellation between stages.

### Storage and API Lanes

Ingestion writers batch by rows, bytes, and elapsed time. Interactive API queries
have a separate admission budget from background rollups and backfills, so a
large retention job cannot make the console unusable. Control-plane heartbeats,
certificate rotation, and cancellation remain available during data-plane
overload.

## Bounded Parallelism

Every concurrency boundary has all of the following:

- A maximum number of in-flight jobs
- A maximum buffered item count and byte budget
- A deadline and cancellation path
- A priority class
- Queue-depth, wait-time, rejection, timeout, and completion metrics
- An overload behavior documented in the API or connector capability

The scheduler applies limits in this order:

1. Whole-Node CPU, memory, connection, and in-flight byte budget
2. Workload class: interactive, scheduled collection, replay, or maintenance
3. Connector/engine budget
4. Database-deployment budget
5. Individual job deadline and cost estimate

Blackbear never creates one operating-system thread per database and never uses
an unbounded channel for telemetry. Adding databases adds scheduled state, not a
permanent thread stack.

## Memory Rules

- Stream database rows and storage results; do not materialize full time ranges.
- Carry owned domain batches between stages and avoid repeated JSON/string copies.
- Cap query text, plan documents, relation counts, dimensions, API page sizes, and
  decompressed payloads before allocation.
- Size caches by bytes and entries with TTL; expose hit rate, eviction, and current
  size. No process-lifetime map keyed by query identity.
- Spill retryable telemetry to the disk-backed outbox rather than retaining it in
  RAM.
- Reserve separate memory budgets for interactive queries and collection.
- Prefer immutable shared catalog snapshots and atomically replace versions;
  avoid a single global write lock.
- Treat allocator changes as a measured optimization, not a default solution.
- Refuse a new expensive operation before the operating system invokes an
  out-of-memory kill.

Secrets and unredacted samples use short-lived buffers where practical. They are
never included in heap profiles or panic dumps produced by support tooling.

## Overload and Degradation

When capacity is exhausted, Blackbear degrades in a fixed order:

1. Delay maintenance, backfill, and optional enrichments.
2. Reduce plan/sample frequency while preserving aggregate statistics.
3. Increase batch interval within the freshness objective.
4. Persist to the bounded outbox and report stale evidence.
5. Reject new expensive API queries with a retryable error and cost metadata.
6. Stop collection for the affected target before risking the monitored database
   or the Node.

It never silently drops data that the UI presents as complete. Freshness, gaps,
sampling, truncation, and statistics resets are evidence metadata.

## Isolation and Correctness

- One failing or slow database cannot occupy the whole connector pool.
- Stable observation identifiers make retries idempotent.
- One active collection lease exists per database deployment.
- Per-target circuit breakers open independently.
- ACL and redaction happen before cache insertion and storage query execution.
- Caches include subject/resource scope or contain only authorization-neutral
  data.
- Panics are isolated at supervised task boundaries and become health events.

## Resource Profiles

Do not ship one hidden set of concurrency constants. Publish profiles such as
`edge`, `standard`, and `large`, each declaring:

- Tokio and CPU worker counts
- Blocking workers by connector
- Maximum open database connections
- In-flight and queue byte budgets
- Outbox disk budget
- API concurrency and maximum query cost
- ClickHouse batch size and flush interval

Automatic defaults derive from detected CPU and memory but are clamped to safe
minimums and maximums. The effective profile appears in diagnostics and support
bundles. Kubernetes requests and limits must agree with the selected profile.

## Provisional Performance Objectives

Phase 0 must replace estimates with reproducible benchmark results. Initial
release gates are:

- Common QAN and DPA views complete within two seconds at p95 on the published
  reference profile and dataset.
- Fresh observations become queryable within ten seconds at p95 under steady
  load.
- Inventory and control requests remain responsive while ingestion is saturated.
- A seven-day soak has no sustained RSS growth after cache and pool warm-up.
- Filling every queue and the outbox produces bounded memory and an actionable
  health state rather than a process crash.
- Doubling unrelated database targets improves throughput until a documented
  CPU, database, or storage limit is reached.
- Collection overhead on every Tier 1 engine is measured and published by
  feature, database version, and collection interval.

These objectives are product benchmarks, not universal promises. Hardware,
database permissions, source statistics, cardinality, and retention remain part
of the published test profile.

## Required Tests

- Criterion-style microbenchmarks for parsing, fingerprinting, redaction, and
  normalization
- End-to-end ingest/query/load tests using a versioned synthetic corpus
- Queue saturation and cancellation tests
- Slow, hung, and partially failing driver tests
- Seven-day memory and file-descriptor soak tests
- CPU and heap profiles with production-like cardinality
- Restart, replay, duplicate, and out-of-order evidence tests
- Cross-platform performance smoke tests on native CI runners
- Database-side overhead measurement rather than Node-only benchmarking
