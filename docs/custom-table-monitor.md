# M2 Custom Table Monitor (PostgreSQL and SQL Server Preview)

M2 provides five bounded PostgreSQL and constrained SQL Server templates:
windowed count, exact signed integer sum, latest-record age, expected-record
shortfall, and fixed-bucket status distribution. Up to eight monitors are
allowed per configured database, each with its own credential. It does not
accept arbitrary SQL, predicates, expressions, joins, inferred sequence gaps,
or dynamic grouping.

## Prepare the database identity

> [!CAUTION]
> The statements below are examples, not an installation script. Revoking
> privileges from `PUBLIC`, creating indexes, and enabling snapshot isolation
> are operational changes that can affect other users, storage, write
> amplification, version-store/tempdb load, and deployment locking. Inventory
> dependencies, obtain the customer DBA's approval, test in staging, and
> schedule and monitor the change. Prefer an already-qualified index. A DBA may
> evaluate PostgreSQL `CREATE INDEX CONCURRENTLY`, but it adds I/O and requires
> cleanup if it fails; Blackbear never chooses or runs it. If broad defaults
> cannot safely be removed, this constrained Preview monitor is unsupported for
> that database.

### PostgreSQL

The source must be an ordinary permanent table with row-level security and
inheritance disabled. The time column must be `NOT NULL timestamptz` and lead a
valid, ready btree index.

Run only the approved statements as the database owner or another
customer-controlled DBA. Blackbear never runs them and never grants privileges.

```sql
CREATE ROLE blackbear_count
  LOGIN
  PASSWORD 'replace-through-your-secret-manager'
  CONNECTION LIMIT 1
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;

-- PostgreSQL 14 installations can still grant CREATE on public to PUBLIC.
-- Use a controlled application schema or remove that broad default first.
REVOKE CREATE ON SCHEMA app FROM PUBLIC;
REVOKE TEMP ON DATABASE application_database FROM PUBLIC;
REVOKE ALL ON SCHEMA app FROM blackbear_count;
GRANT USAGE ON SCHEMA app TO blackbear_count;

REVOKE ALL ON TABLE app.orders FROM blackbear_count;
GRANT SELECT (created_at) ON TABLE app.orders TO blackbear_count;

-- For a windowed sum, grant only the additional NOT NULL smallint/integer
-- value column and use a covering time index such as:
-- GRANT SELECT (amount_cents) ON TABLE app.orders TO blackbear_count;
-- CREATE INDEX ... ON app.orders (created_at) INCLUDE (amount_cents);

-- For status distribution, grant only a distinct NOT NULL text/varchar column.
-- GRANT SELECT (status) ON TABLE app.orders TO blackbear_status;
-- CREATE INDEX ... ON app.orders (created_at) INCLUDE (status);
```

Do not grant this role membership in another role, ownership of the database,
schema, or table, table-wide `SELECT`, access to other columns, or write
privileges. Explicit grants on other schemas, relations, columns, routines, or
databases are rejected as excessive. Effective temporary-table capability,
effective `CREATE` on any schema, and effective access to another ordinary
application table are also rejected. `PUBLIC` routine/view privileges that are
part of the PostgreSQL installation are outside this Preview's exact-object
claim; revoke them separately if your threat model requires it. Enter the
dedicated role and password in the Blackbear console. The password is sealed
with the installation credential keyring before SQLite is written and is never
returned by the API. The username must differ from the query-analytics
connection identity.

### SQL Server constrained Preview

The qualified target is SQL Server Developer Edition on Linux, major version
15, 16, or 17 (SQL Server 2019, 2022, or 2025), with database compatibility
level 150 or later. The database owner must enable snapshot isolation before
testing a monitor. Blackbear verifies this setting and uses an explicit
`SNAPSHOT` transaction; it never changes the setting.

```sql
ALTER DATABASE application_database
  SET ALLOW_SNAPSHOT_ISOLATION ON;

CREATE LOGIN blackbear_custom_count
  WITH PASSWORD = 'replace-through-your-secret-manager', CHECK_POLICY = ON;

USE application_database;
CREATE USER blackbear_custom_count FOR LOGIN blackbear_custom_count;
GRANT CONNECT TO blackbear_custom_count;
GRANT SELECT ON OBJECT::app.orders(created_at)
  TO blackbear_custom_count;

CREATE NONCLUSTERED INDEX IX_orders_created_at
  ON app.orders(created_at);
```

Use a separate login/user for every monitor. A sum login receives only the
`NOT NULL datetimeoffset` time column and one distinct `NOT NULL`
`tinyint`/`smallint`/`int` value column. A status login receives only the time
column and one distinct bounded `NOT NULL nvarchar` column. The nonclustered,
unfiltered, enabled rowstore index must lead with the time column and cover the
additional value/status column, for example:

```sql
GRANT SELECT ON OBJECT::app.orders(created_at) TO blackbear_custom_sum;
GRANT SELECT ON OBJECT::app.orders(amount_cents) TO blackbear_custom_sum;
CREATE NONCLUSTERED INDEX IX_orders_created_at_amount
  ON app.orders(created_at) INCLUDE (amount_cents);
```

Do not use `datetime` or `datetime2`; the Preview does not infer a timezone.
The table must be ordinary, non-temporal, non-memory-optimized,
non-partitioned, and without row-level security, computed/masked/encrypted
monitor columns, filtered indexes, or graph node/edge semantics. Do not make
the login a role member, owner, or sysadmin and do not grant table-wide,
database-wide, server-wide, cross-database, or unrelated object/column access.
The version-pinned built-in `public` permission set is fingerprinted exactly;
any additional or missing `public` grant is rejected. Access to any other
online user database and ownership of any supported securable in the monitored
database are also rejected. Status matching uses binary exact values and
preserves case and trailing-space distinctions.

SQL Server monitor queries are fixed, parameterized, index-qualified, capped,
single-threaded, and limited to a one-second database operation. A timeout or
contract failure drops the TDS session and produces unavailable/restricted
evidence rather than a numeric result.

## Configure and test

An Admin or an authorized DBA can use **Custom monitors** in the console. The
API equivalent is:

```json
{
  "connection_id": "conn-production",
  "name": "Recent orders",
  "schema_name": "app",
  "table_name": "orders",
  "time_column": "created_at",
  "definition": { "type": "windowed_count" },
  "interval_seconds": 300,
  "threshold": { "comparison": "less_than", "value": 1 },
  "credential_username": "blackbear_count",
  "credential_password": "submitted-once-over-HTTPS"
}
```

The signed-integer sum request uses an exact string threshold so JSON
clients cannot round the value:

```json
{
  "connection_id": "conn-production",
  "name": "Order value",
  "schema_name": "app",
  "table_name": "orders",
  "time_column": "created_at",
  "definition": {
    "type": "windowed_sum",
    "value_column": "amount_cents",
    "unit": "cents"
  },
  "interval_seconds": 300,
  "threshold": {
    "target": "sum",
    "comparison": "less_than",
    "value": "10000",
    "unit": "cents"
  },
  "credential_username": "blackbear_sum",
  "credential_password": "submitted-once-over-HTTPS"
}
```

The remaining compiled definitions and typed thresholds are:

```json
{
  "definition": { "type": "latest_record_age" },
  "threshold": {
    "target": "age_seconds",
    "comparison": "greater_than",
    "value_seconds": 900
  }
}
```

```json
{
  "definition": {
    "type": "windowed_missing_records",
    "expected_minimum_count": 100
  },
  "threshold": {
    "target": "missing_count",
    "comparison": "greater_than",
    "value": 5
  }
}
```

```json
{
  "definition": {
    "type": "windowed_status_distribution",
    "status_column": "status",
    "categories": [
      { "id": "paid", "value": "paid" },
      { "id": "failed", "value": "failed" }
    ]
  },
  "threshold": {
    "target": "status_count",
    "comparison": "greater_than",
    "bucket_id": "other",
    "value": 0
  }
}
```

Status literals are query parameters, never SQL fragments. A definition accepts
1–16 unique buckets; evidence contains only bucket IDs, counts, the total, and
`other_count`, not raw unconfigured source values.

Create it with `POST /api/v1/custom-monitors`, then run
`POST /api/v1/custom-monitors/{id}/test`. A successful test qualifies the role,
object, column, index, bounded plan, and exact evidence scope: a completed UTC
window, or point-in-time `source_as_of` for latest-record age. Enable only the
returned current revision with:

```json
{ "enabled": true, "expected_revision": 1 }
```

sent to `PUT /api/v1/custom-monitors/{id}/enabled`. Disabling increments the
generation and invalidates late tests or scheduled results. History is exposed
at `GET /api/v1/custom-monitors/{id}/runs` and is filtered by project and
database authorization before storage results are read.

Replace a stored monitor credential with
`PUT /api/v1/custom-monitors/{id}/credential`:

```json
{
  "expected_revision": 1,
  "credential_username": "blackbear_sum",
  "credential_password": "submitted-once-over-HTTPS"
}
```

Remove it with `DELETE /api/v1/custom-monitors/{id}/credential` and a JSON body
containing `expected_revision`. Both operations stop the monitor, invalidate
the previous test and schedule generation, and require a fresh Test then Enable.
They do not change or remove the login in the monitored database.

## Evidence semantics

A successful count, including zero, is available and complete only with its
exact `[window_start, window_end)` timestamps. A historical count remains
visible after it becomes stale, but the server-evaluated current projection is
unknown and makes no current numeric claim. Unavailable, restricted, timed-out,
source-drifted, or otherwise incomplete runs have no numeric value and an
unknown threshold state. “Within configured threshold” describes only a fresh
successful evaluation; it is not a database-health claim. History collapses
overdue cadence into one occurrence and records `missed_intervals`; the console
shows how many scheduled windows were skipped before that run.

A successful sum is stored as a canonical signed integer string together with
its unit and exact population count. Negative and numeric-zero sums are valid
when at least one row exists. An exact empty window stores population zero but
no sum and has an unknown threshold state; it is never coerced to numeric zero.

Latest-record age is point-in-time evidence at `source_as_of`, not a fabricated
completed window. The historical age-at-source remains immutable; the current
threshold projection advances from the recorded timestamp only until
`fresh_until`, then becomes unknown. An empty table has no latest timestamp or
age. Future and non-finite timestamps produce unavailable evidence.

Expected-record shortfall stores the exact observed count, configured minimum,
and `max(minimum - observed, 0)` for the completed window. A successful empty
window can therefore have an exact non-zero shortfall. Scheduler gaps and failed
queries are never converted into missing business records.

Status distribution stores exact configured bucket counts plus `other_count`.
An empty successful window has exact zero counts; this is source evidence, not a
claim that the database or application is healthy. A stale successful history
row retains its exact buckets, total, and `other_count`, while its current
threshold projection is unknown. Unavailable, restricted, or incomplete runs
have no measurement and unknown threshold state.

If a database operation times out and cancellation cannot be confirmed, the
run remains unavailable with no numeric value and Blackbear atomically suspends
the monitor after persisting that evidence. A DBA must investigate and run a
new successful test before enabling it again.

Permission loss, source identity drift, a missing/replaced object, or an unsafe
replacement plan also persists one null/unknown run and suspends the monitor.
Restore the intended role/object contract, use **Replace credential** in the
console if the database password changed, then test and explicitly enable the
current revision again. Sealed credential replacement does not require a Node
restart. A legacy `env:` row can be replaced directly in the console without a
restart. Only an operator who keeps legacy environment mode must update the
allowlisted value and run `./scripts/ops/start.sh`.

## Recovery and operations

- On restart, Blackbear recovers `claimed`, `blocked`, `started`, and `result`
  journal states. It never re-runs a database query for a recovered `started`
  or `result` occurrence; interrupted work becomes explicit unavailable
  evidence and an immutable result is replayed to the outbox.
- Back up the SQLite control database and outbox directory together while the
  Node is stopped. Restore them as one generation before starting the Node;
  ClickHouse history alone cannot reconstruct credentials or schedule state.
- Normal control audit writes stop at the bounded ledger cap. A separately
  bounded safety reserve remains for disabling or suspending every resource.
  If the normal cap is reached, preserve the database for audit and migrate to
  a fresh control store rather than deleting individual audit rows.
- If the journal reaches its bounded cap, existing journaled occurrences are
  drained before new work is claimed. Investigate corrupt payload errors before
  re-enabling collection; do not edit the journal while the Node is running.
- New credentials are entered in the console and sealed with XChaCha20-Poly1305
  under a key in the external bounded keyring. The control database and keyring
  must be backed up separately as one recoverable pair. The Node intentionally
  refuses to open a control store when a referenced key is missing or wrong.
  Losing every matching key is not recoverable through the console because the
  Node cannot safely start; restore a matching keyring/control-store backup or
  build a new control store and re-enroll the monitored databases. Evidence in
  ClickHouse remains separate, but it cannot reconstruct control-plane secrets.
- To rotate a vault key, add the new owner-only `<key-id>.key` file while keeping
  the old key, set `BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID` to the new ID, and run
  `./scripts/ops/start.sh`. Re-enter each connection and custom-monitor
  credential in the console so its envelope is written under the new key, then
  Test and Enable it again. Startup warns with a reference count for every
  non-active key. Remove an old key only after no such warning remains, then run
  `start.sh` again. A missed reference makes startup fail closed; restore the old
  key and finish rotating the remaining credentials. Never replace a key file
  in place. Plain `docker compose restart` does not guarantee that the one-shot
  key sync runs again.
- Credential rotation or deletion atomically stops the monitor, invalidates its
  current test/schedule generation, and requires an explicit Test and Enable.
  It does not rotate or remove the database login itself. Legacy `env:` rows
  remain readable until an operator replaces them in the console.
- After restoring a SQL Server database, a recreated login can have a different
  SID. Repair the mapping as the DBA with `ALTER USER blackbear_custom_count
  WITH LOGIN = blackbear_custom_count`, then test before enabling. Blackbear
  never changes or reverts `ALLOW_SNAPSHOT_ISOLATION`.

To uninstall, disable the monitor first and retain the SQLite control database,
outbox, and ClickHouse history required by your audit policy. After the
Blackbear Node is stopped, have the customer DBA revoke the column grants. For
PostgreSQL, drop `blackbear_count` after its remaining grants are removed. For
SQL Server, run `DROP USER blackbear_custom_count` in the monitored database
and then `DROP LOGIN blackbear_custom_count` in `master`. Repeat for each
monitor identity. Blackbear never revokes grants, drops identities, or changes
snapshot settings itself.
