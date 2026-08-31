# Query Relationship and Lineage

> [!NOTE]
> Fleet-wide stages are future scale options, not committed Enterprise gates.
> Useful local lineage and explainable database investigation belong in the
> public open-source product.

## Status

This document defines a staged plan for mapping observed SQL to database objects
and relationships. The first milestone is table-level lineage for Tier 1 engines,
not a complete enterprise data catalog.

## Product Outcome

For an observed query, Blackbear should answer:

- What objects does it read?
- What objects does it write?
- What tables or views does it join?
- What result or target receives the data?
- Which application and query fingerprints depend on an object?
- What may be affected if a table, view, column, index, or plan changes?

Example:

```text
checkout-service
        │ executes
        ▼
query:f83a
        ├── READS_FROM ──► sales.orders
        ├── READS_FROM ──► crm.customers
        ├── JOINS ───────► orders.customer_id = customers.id
        └── WRITES_TO ───► analytics.daily_customer_sales
```

A `SELECT` produces a result set but does not create a persisted target unless it
is part of a write, materialization, or export operation. The graph must preserve
that distinction.

## Evidence Sources

Blackbear combines several deterministic sources:

1. **Catalog declarations** — primary keys, foreign keys, views, synonyms,
   dependencies, schemas, and object identity
2. **Static SQL analysis** — parsed statements, CTEs, subqueries, joins, reads,
   writes, and projected columns
3. **Runtime plans** — objects and operators actually selected by the optimizer
4. **Observed execution** — query identity, application, user, database, plan,
   and time range
5. **Configured metadata** — optional ownership, service, domain, and sensitivity
   tags

AI may explain a graph but is not an authoritative source of lineage edges.

## Graph Model

Initial node types:

- Organization, environment, and database instance
- Database and schema
- Table, view, materialized view, synonym, and temporary object
- Column
- Query fingerprint and plan
- Application or workload identity

Initial edge types:

- `EXECUTES`
- `READS_FROM`
- `WRITES_TO`
- `JOINS`
- `PROJECTS`
- `DEPENDS_ON`
- `RESOLVES_TO`
- `PRODUCES`
- `OBSERVED_WITH_PLAN`

Each edge includes:

```text
source
target
relationship_type
evidence_source
confidence
first_observed_at
last_observed_at
schema_version
query_fingerprint
plan_identity
resolution_state
```

## Resolution Pipeline

```text
Representative SQL before final redaction
        │
        ▼
Engine-Dialect Parser
        │
        ▼
Abstract Syntax Tree
        │
        ▼
Catalog-Aware Name Resolver
        │
        ├── schema / search-path / synonym context
        ├── views and dependencies
        └── temporary and cross-database names
        ▼
Lineage Extractor
        │
        ├── reads / writes / joins
        ├── source-to-target flow
        └── unresolved references
        ▼
Runtime Plan Correlator
        │
        ▼
Versioned Relationship Graph
```

Parsing should happen at the Node while the permitted representative query is
available. The Node can emit stable object identities and edges without sending
raw SQL to the Hub. Results are cached by engine, database, query fingerprint,
representative-query hash, and schema version.

## Confidence and Provenance

The UI must not present every edge as equally certain:

| Evidence | Typical confidence treatment |
| --- | --- |
| Declared catalog constraint or dependency | Verified declaration |
| Fully resolved parsed identifier | High-confidence static relationship |
| Runtime-plan object | High-confidence observed relationship |
| Join predicate without a declared key | Observed query relationship, not a schema relation |
| Name resolved through incomplete context | Ambiguous |
| Dynamic SQL not captured after construction | Unresolved |
| Heuristic similarity | Inferred and disabled by default |

Confidence is a product label backed by evidence types, not an unexplained model
score. Users can inspect why an edge exists.

## Tier 1 Dialect Challenges

### PostgreSQL

- Search path and unqualified object names
- CTEs, inherited or partitioned tables, views, and materialized views
- Functions and procedural code that execute SQL
- Temporary schemas and prepared statements

### Microsoft SQL Server

- Database and server-qualified names
- Temporary tables, table variables, CTEs, views, and synonyms
- Stored procedures and dynamically constructed T-SQL
- `MERGE`, cross-database queries, and linked servers

### Oracle Database

- Current schema, private/public synonyms, views, and materialized views
- Container and pluggable-database context
- Database links and cross-schema object resolution
- PL/SQL packages, procedures, and dynamic SQL
- License-safe separation of catalog and performance sources

Every connector owns dialect parsing and catalog resolution behind a common
lineage contract. A generic parser alone is not sufficient for engine-specific
name resolution.

## Staged Scope

### Stage 1 — Table-Level Query Map

- `SELECT`, `INSERT`, `UPDATE`, `DELETE`, and `MERGE`
- Tables and directly referenced views
- Read, write, and join edges
- Local graph for one query fingerprint
- Explicit unresolved references

### Stage 2 — Catalog and Plan Correlation

- Primary and foreign keys
- View and materialized-view dependencies
- Runtime-plan object confirmation
- Schema-version invalidation
- Application-to-query-to-object navigation

### Stage 3 — Column and Procedural Lineage

- Column projection and source-to-target flow
- Nested views, CTEs, and supported stored-program dependencies
- Captured dynamic SQL after construction
- Cross-database and database-link resolution where authorized

### Stage 4 — Enterprise Fleet Graph

- Historical relationship changes
- Cross-Node search and navigation
- Schema-change blast radius
- Dependent query, application, alert, and owner discovery
- Governed graph API and export

## Community and Pro Boundary

Community Node includes:

- Local table-level query relationship map
- Declared catalog relationships
- One-query navigation and read-only API
- Community retention window

Enterprise Hub Pro adds:

- Fleet-wide and historical relationship graph
- Column-level and supported procedural lineage
- Change-impact and blast-radius workflows
- Cross-Node API, bulk export, ownership, and policy integration
- Longer relationship history and supported compatibility commitments

## Security

- A graph response cannot reveal an unauthorized database, schema, object, query,
  application, or relationship count.
- Raw SQL and literals are not required in the Hub graph.
- Object names may be separately restricted from aggregate telemetry.
- Edges inherit the most restrictive ACL of their endpoints and source evidence.
- Cross-database edges are returned only when the principal can see the permitted
  representation of both sides.
- Deletion and retention policy apply to relationship evidence and derived graph
  indexes as well as source telemetry.

## Performance

- Parse one permitted representative statement per fingerprint rather than every
  execution.
- Cache results until the representative query or schema version changes.
- Perform deep view, procedure, and plan analysis asynchronously.
- Bound SQL size, parse time, dependency depth, and graph expansion.
- Preserve partial results and explicit unresolved nodes when limits are reached.
- Keep parsing and graph processing off the database execution path.

## Release Gate

Table-level preview requires:

- Golden SQL fixtures for all Tier 1 dialects
- Correct read/write/join extraction for supported statements
- Catalog-aware resolution and schema-version invalidation
- Redaction and database-ACL isolation tests
- Parse timeout, malformed SQL, and resource-bound tests
- Explicit accuracy and limitation reporting

Column or procedural lineage is not advertised until each supported construct has
engine-specific fixtures and false-edge evaluation. Blackbear should prefer an
honest partial graph over a visually complete but incorrect one.
