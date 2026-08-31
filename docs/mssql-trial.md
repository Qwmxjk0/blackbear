# SQL Server Query Analytics Trial

This guide runs the bounded SQL Server Query Store path. The qualified matrix is
SQL Server Developer Edition on Linux for majors 15, 16, and 17 (2019, 2022,
and 2025). Other editions, Windows hosts, Azure variants, availability groups,
and managed-service topologies remain unqualified Preview paths.

Blackbear uses native asynchronous TDS; it does not require ODBC. Start with a
non-production database. Use `verify-full` TLS with a trusted certificate.
`trust-server-certificate` is accepted only for loopback development endpoints.

## Prepare Query Store and the monitoring identity

Query Store must already be enabled and readable. Enabling it, changing capture
mode, resizing it, clearing it, or changing its interval can affect database
overhead and evidence continuity. Those are customer-DBA changes subject to
change control; Blackbear only reads and reports the observed state.

Check the current state as a database administrator:

```sql
SELECT actual_state_desc, desired_state_desc, readonly_reason
FROM sys.database_query_store_options;
```

Create a dedicated SQL login through the customer's approved password/secret
workflow. The following grant set matches the real version-pinned test matrix;
it is an example, not an unattended installation script:

```sql
-- Run in the monitored database after the DBA creates the dedicated login.
CREATE USER blackbear_monitor FOR LOGIN blackbear_monitor;
GRANT CONNECT TO blackbear_monitor;

-- SQL Server 2019 (major 15):
GRANT VIEW DATABASE STATE TO blackbear_monitor;

-- SQL Server 2022/2025 (majors 16/17), use this instead:
-- GRANT VIEW DATABASE PERFORMANCE STATE TO blackbear_monitor;
```

Do not make the login `sysadmin`, database owner, or a broad application role.
The current connection test proves the version-specific Query Store permission
and Query Store state; it does not certify the absence of every unrelated grant.
Review effective permissions independently before production evaluation.

The current non-demo Node always omits query text and provides no production
toggle. This still collects native Query Store IDs and performance counters, so
do not grant a server-wide query-text permission for this Preview. Connector
qualification covers a future explicit policy: it would require
`VIEW SERVER STATE` on SQL Server 2019 or
`VIEW SERVER PERFORMANCE STATE` on SQL Server 2022/2025. Those broad permissions
can expose query text and server-wide operational metadata and must not be added
without a future documented policy plus customer DBA/security approval.

## Connect, test, and enable

1. Start Blackbear with `./scripts/ops/start.sh` and open **Connections**.
2. Add a Microsoft SQL Server connection and enter the existing dedicated login
   and password in the console. Fresh installations do not put this password in
   `.env`.
3. Select **Test connection**. Review the detected version, edition, Query Store
   state, permission reason codes, and query-text capability.
4. Select **Enable collection** only after the required Query Analytics
   capability is available.

Blackbear seals the password before SQLite is written and never returns it from
the API. It does not create the login or user and does not enable or reconfigure
Query Store.

The collector reads only the two most recent closed Query Store intervals and
excludes the mutable open interval. Until a durable source watermark and bounded
catch-up cursor exist, each successful batch remains explicitly Partial with a
recent-window reason. An outage is never presented as complete history, and an
unavailable/restricted collection is never converted to numeric zero.
Once a closed interval contains rankable rows, Query Analytics displays those
rows with the **Partial query evidence** banner. Before that first closed
interval, the UI stays unavailable/incomplete rather than showing zero activity.
Select one Instance and Database in the scope bar before using the ranking.
Blackbear does not compare SQL Server interval totals with another database or
with a different source window.
SQL Server rows are query-plan/execution-type series: plan churn can produce
more than one fingerprint row for the same logical query. The Preview does not
claim logical-query aggregation across plans.

Maintainers and evaluators can certify the complete disposable path with:

```bash
./scripts/test/mssql-data-path.sh
```

That test builds the current source images, starts an isolated extracted release
pack, runs SQL Server 2022 with synthetic credentials and workload, verifies the
authenticated API and rendered UI, stops ClickHouse, proves a durable outbox
batch exists, restarts ClickHouse, and verifies replay. It never targets a
user-supplied database. SQL Server runs as `linux/amd64`, so Apple Silicon hosts
use emulation.

The stored credential can be replaced or removed from the connection dialog.
Either operation is serialized against database sessions, disables collection,
invalidates the previous test, and requires Test then Enable. Blackbear does not
rotate or drop the SQL login itself.

For fixed per-table count, sum, latest-age, expected-record shortfall, and status
distribution, use the separate
[custom-monitor guide](custom-table-monitor.md). For support boundaries and
remaining qualification work, see
[engine compatibility](engine-compatibility.md).
