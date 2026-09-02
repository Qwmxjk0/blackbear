# M1 Safe Observer Trial

This guide runs the M1 PostgreSQL Query Analytics path from a clean checkout.
M1 is a safety-qualified Preview, not production support. Use a non-production
database first and keep query-text collection disabled.

The live M1 path is:

```text
pending connection -> bounded test -> explicit enable -> two snapshots
-> reset-safe interval delta -> ClickHouse -> scoped Top Queries
```

Activity, waits, blocking, locks, CPU, memory, replication, and network views
remain M3 work. In non-demo mode they report unsupported instead of presenting
synthetic evidence as database health.

## 1. Prepare PostgreSQL

The target must be reachable from the `blackbear-node` container. M1
`verify-full` uses the Debian container's native CA store and verifies the
hostname. A deployment-wide private CA bundle can be mounted as documented in
the operations runbook; per-connection CA bundles and mutual TLS are not supported. Plaintext is
rejected for non-loopback targets; `127.0.0.1` inside the container is the
container itself, not the Docker host.

`pg_stat_statements` must be preloaded by the database operator and installed
in each monitored database. Blackbear never installs extensions, grants roles,
or changes monitored settings.

Run the following as a PostgreSQL administrator, replacing `application_db`.
Set the password interactively with `\password blackbear_monitor` so it is not
placed in shell history:

```sql
CREATE ROLE blackbear_monitor
  LOGIN
  NOSUPERUSER
  NOCREATEDB
  NOCREATEROLE
  NOREPLICATION
  NOBYPASSRLS
  CONNECTION LIMIT 2;

ALTER ROLE blackbear_monitor SET default_transaction_read_only = on;
ALTER ROLE blackbear_monitor SET statement_timeout = '15s';
ALTER ROLE blackbear_monitor SET lock_timeout = '2s';
ALTER ROLE blackbear_monitor SET idle_in_transaction_session_timeout = '15s';

GRANT CONNECT ON DATABASE application_db TO blackbear_monitor;
GRANT pg_read_all_stats TO blackbear_monitor;
```

`pg_read_all_stats` exposes cluster-wide statistics and query identity to the
role. Blackbear filters collection to the configured database, but the
PostgreSQL grant itself is not database-scoped. Use a dedicated role per
environment and do not add write, superuser, role-management, replication, or
row-security-bypass privileges.

Without `pg_read_all_stats`, Blackbear may still discover the server but must
report restricted workload visibility. If `pg_stat_statements` is absent or
not preloaded, it reports the capability as unavailable; it never converts that
state to zero workload.

## 2. Configure and start Blackbear

```bash
cp .env.example .env
cp config/blackbear.example.toml config/blackbear.toml
mkdir -p secrets/credentials
openssl rand -hex 32 > secrets/credentials/primary.key
chmod 600 .env
chmod 700 secrets secrets/credentials
chmod 400 secrets/credentials/primary.key
```

Set these values in `.env`:

```dotenv
BLACKBEAR_CLICKHOUSE_PASSWORD=<unique ClickHouse password>
BLACKBEAR_CREDENTIAL_KEY_DIRECTORY=./secrets/credentials
BLACKBEAR_CREDENTIAL_ACTIVE_KEY_ID=primary
```

The standard Compose file reads the host-owned configuration and keyring through
a network-disabled one-shot init container, copies them into separate owner-only
Docker-managed volumes for Node UID `10001`, and mounts those derived volumes
read-only into Node. This preserves
`0700`/`0400` host isolation on Linux without making the runtime container root.
Database passwords entered in the UI are authenticated-encrypted before SQLite
is written and are never returned by the API. Back up the host keyring
separately from the control database. Back up `config/blackbear.toml` as well,
and always restore the configuration, keyring, and control database as a matching
pair; the Docker-managed copy is replaceable and is not the backup source. A
missing or wrong referenced key prevents startup by design. Legacy `env:`
references remain supported for migration.

Always use `./scripts/ops/start.sh` after changing configuration or adding,
restoring, or removing a key. It runs a fresh one-shot sync container and
force-recreates Node; plain `docker compose restart` refreshes neither derived
copy.

```bash
./scripts/ops/start.sh
./scripts/ops/smoke-test.sh
```

Open <http://127.0.0.1:5173> and create the first local administrator.

## 3. Test, then enable

Open **Connections**, add a PostgreSQL target, and keep:

- TLS mode: `verify-full`
- Monitored database: the database containing `pg_stat_statements`
- Monitoring user: `blackbear_monitor`
- Database password: the existing password for `blackbear_monitor`

A new connection is `pending` and is not scheduled. Open its configuration,
select **Test connection**, review the detected version and capability states,
then select **Enable collection**. M1 enables PostgreSQL only when engine support
is Supported/Preview, statement statistics are available, and the role passes
the collector-role check (no dangerous role attributes; direct membership only
in `pg_read_all_stats`, without admin option; effective statistics access; and
a connection limit of 1–2). This check is not a complete ACL audit: a DBA must
also review application grants, ownership, PUBLIC, and default privileges. A failed or restricted test remains pending and does not start
background polling. A disabled connection must pass a new test before it can be
enabled again.

After changing deployment settings in `.env` or changing the credential
keyring, use the supported start workflow so the config/key copies and Node are
refreshed. Rotating a database credential in the console does not require a
container restart.

```bash
./scripts/ops/start.sh
```

## 4. Observe the first proven interval

The first cumulative PostgreSQL sample establishes a baseline and is never
shown as zero. Run representative, non-sensitive test workload, wait for the
next collection interval (60 seconds by default), then open **Query Analytics**.
Select one Instance and Database. Multiple database scopes are never combined
into one ranking because their interval totals may use different windows.

The page shows the exact source interval, collection freshness, coverage, and
suppressed-series count. Query text is omitted by default, so rows use a stable
fingerprint identity rather than showing an empty query.

Expected states:

| State | Meaning |
| --- | --- |
| `baseline_pending` | One cumulative snapshot exists; wait for the next poll |
| `available` | An exact same-epoch interval delta is rankable |
| `partial_available` | Valid series are shown; unprovable series are excluded |
| `reset_detected` | Statistics epoch changed; a new baseline is required |
| `gap_rebaseline` | A failed/missing collection broke adjacency |
| `evidence_incomplete` | Scope-level evidence is stale, restricted, or unavailable |
| `scope_selection_required` | More than one enabled database matches; select one scope before ranking |

## 5. Stop or remove the trial

Use **Replace credential** in the connection dialog when the database password
changes. Blackbear serializes that mutation against database sessions, disables
the connection, invalidates the previous test, and requires Test then Enable;
it never changes the database login itself. Before changing database privileges
outside Blackbear, disable collection. Disable prevents new schedules; one
already in-flight, deadline-bounded collection may still finish, but its late
status update cannot re-enable the connection. Stopping the stack without
deleting evidence:

```bash
docker compose down
```

Do not add `-v` unless you intentionally want to delete Blackbear's SQLite,
outbox, export, ClickHouse, and derived credential-copy volumes. The separately
stored host keyring is not deleted.

Database-role cleanup is always DBA-run:

```sql
REVOKE pg_read_all_stats FROM blackbear_monitor;
REVOKE CONNECT ON DATABASE application_db FROM blackbear_monitor;
DROP ROLE blackbear_monitor;
```

These commands do not remove the `pg_stat_statements` extension or any
Blackbear evidence. Rotate the trial credentials after use.
