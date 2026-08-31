# Tier 1 Connector Plan

> [!NOTE]
> This document retains the original three-engine planning rationale. PostgreSQL
> and native-TDS SQL Server now have qualified Preview slices; MySQL remains the
> next connector. Current claims live in
> [engine compatibility](engine-compatibility.md).

## Status

This document defines the engineering target for PostgreSQL, Microsoft SQL
Server, and MySQL. Version claims are declared only by the compatibility matrix.

## Why Three Reference Engines

The connector model should not be designed around one database and generalized
after its assumptions have become permanent. The initial set deliberately spans:

- PostgreSQL as the first implementation and open-source relational reference
- Microsoft SQL Server as an enterprise relational and Query Store reference
- MySQL as the next widely deployed open-source engine and Performance Schema reference

The Connector SDK reaches its first stable internal contract only after all three
engines can implement the same core telemetry without discarding engine-native
information.

## Common Capability Contract

### Foundation

Every Tier 1 connector must provide:

- Engine, edition, version, instance, database, and schema inventory
- Availability, uptime, configuration, and collector health
- Sessions, connections, transactions, and concurrency pressure
- CPU, memory, cache, storage, I/O, and log pressure where safely observable
- Replication, clustering, or availability status exposed by the engine
- Version-aware privilege diagnostics and missing-capability reporting
- Collection duration, rows scanned, payload size, errors, and estimated overhead

### Query Analytics

Every Tier 1 connector must provide or explicitly mark unavailable:

- Stable native query identity plus Blackbear's normalized fingerprint
- Calls, elapsed time, CPU time, rows, reads, writes, and errors when exposed
- Interval deltas with database reset and counter-wrap detection
- Query text or a one-way identity when policy prevents text collection
- Representative samples with literal redaction
- Plan identity, plan changes, and safe plan retrieval when available
- Ranking, filtering, time comparison, and regression detection
- Dimensions for instance, database, schema, user, application, and workload

### Database Performance Analysis

Every Tier 1 connector must provide or explicitly mark unavailable:

- Instance and query-level wait information
- Lock waits, blockers, blocked sessions, and blocking chains
- Deadlock events when a safe source is configured
- Resource saturation correlated with query workload
- Replication or availability degradation
- Configuration, schema, deployment, and plan-change events
- An investigation timeline backed by source observations

## Capability Modes

Connectors expose capabilities rather than pretending that every database has the
same signals:

| Mode | Meaning |
| --- | --- |
| `foundation` | Inventory and safe core health are available |
| `qan` | Workload identity and query statistics are available |
| `dpa` | Wait, blocking, resource, and change correlation are available |
| `engine_native` | Optional engine-specific depth is available |
| `restricted` | A permission, configuration, version, or license choice blocks a capability |

The UI and API must include source, freshness, and capability state with every
diagnostic result. Missing data must never be converted into a healthy value.

## PostgreSQL Baseline

The first connector should use PostgreSQL statistics and catalog views for core
health, sessions, transactions, locks, replication, and I/O. Query Analytics may
use `pg_stat_statements` when the extension is installed and the collector has
the required visibility.

The connector must:

- Detect the server version and extension state without changing configuration
- Work in Foundation mode when `pg_stat_statements` is unavailable
- Treat statistics resets as a new counter epoch
- Separate query identity from query text visibility
- Publish a least-privilege manifest for each supported capability profile
- Test primary, replica, failover, extension upgrade, and restart behavior

PostgreSQL documents that `pg_stat_statements` tracks planning and execution
statistics and that visibility of other users' SQL text and query identifiers is
privilege-sensitive. See the official
[`pg_stat_statements` documentation](https://www.postgresql.org/docs/current/pgstatstatements.html).

## Microsoft SQL Server Baseline

The connector should use version-appropriate Dynamic Management Views for live
state and Query Store for historical queries, runtime statistics, plans, and wait
categories when the customer has enabled it.

The connector must:

- Detect engine version, edition, platform, database state, and Query Store state
- Never enable or reconfigure Query Store automatically
- Operate in a reduced live-statistics mode when Query Store is unavailable
- Map version-specific DMV permissions into declared capability profiles
- Distinguish instance-scoped and database-scoped telemetry and authorization
- Test standalone, availability-group, failover, restart, and Query Store
  read-only or error states

Microsoft documents Query Store as a history of queries, plans, and runtime
statistics, with wait statistics available in supported releases. See the
official [Query Store documentation](https://learn.microsoft.com/en-us/sql/relational-databases/performance/monitoring-performance-by-using-the-query-store).

## MySQL Baseline

The connector should use Performance Schema, the `sys` schema, server status,
InnoDB metrics, and replication sources available for the detected version and
configuration.

The connector must:

- Detect version, distribution, Performance Schema state, and available consumers
- Never enable consumers, change instruments, or modify server configuration
  automatically
- Operate in reduced Foundation mode when statement summaries are unavailable
- Read statement summaries incrementally and detect restart/counter reset epochs
- Cap digest text, rows, collection duration, connection count, and scan overhead
- Distinguish MySQL-compatible distributions rather than assuming full parity
- Test standalone, replica, failover, restart, permission loss, and disabled
  Performance Schema behavior

## Security and Access

- Collectors use read-only, least-privilege accounts per environment.
- Query text, bind data, plan text, object names, and client metadata are treated
  as potentially sensitive.
- Redaction occurs before telemetry leaves the Node's collection boundary.
- Secrets never appear in configuration diagnostics, logs, samples, or support
  bundles.
- Database-scoped Blackbear ACL is applied independently of the collector's broad
  database visibility.
- Capability discovery never grants privileges or changes a database setting.

## Implementation Sequence

1. Define the telemetry envelope, capability model, and test fixtures.
2. Build the PostgreSQL Foundation and QAN vertical slice.
3. Add Microsoft SQL Server through native TDS and revise PostgreSQL-specific
   assumptions.
4. Add MySQL and revise assumptions exposed by the first two connectors.
5. Implement the common DPA timeline for all three engines.
6. Freeze Connector SDK `0.1` only after cross-engine compatibility tests pass.

The teams can work on engine collectors in parallel after the shared envelope and
fixture contract exist, but common abstractions are accepted only when all three
connectors can express them.

## Release Gate

An engine reaches Tier 1 preview only when it has:

- Foundation and QAN end-to-end through Node storage, API, UI, and export
- Explicit capability gaps rather than missing or fabricated values
- Version and privilege compatibility tests
- Bounded collection and backpressure tests under a representative workload
- Restart, disconnect, permission-loss, upgrade, and failover tests
- Query-redaction and tenant/access-isolation tests
- Install, configure, troubleshoot, and uninstall documentation
- A published list of known limitations and collection sources

Tier 1 general availability additionally requires DPA workflows, upgrade
compatibility, production design-partner evidence, and an operational support
runbook.
