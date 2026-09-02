# Internal Dogfood Plan

## Purpose

The company is Blackbear's first design partner. Internal use should reveal unsafe
collection, confusing investigation workflows, authentication gaps, and support
cost before external users encounter them. It must not turn the open-source
product into a company-specific monitoring script.

PostgreSQL and Microsoft SQL Server have equal product priority for internal use.
They are sequenced in delivery so the common QAN/DPA model is proven rather than
implemented twice.

## Internal Users

| Group | Primary need | Default product access |
| --- | --- | --- |
| Platform Admin | Install, connectors, retention, users, audit, health | Configuration only unless separately granted database evidence |
| DBA | QAN, waits, blocking, plans, diagnostics | Assigned production and non-production databases |
| Data Engineer | Pipeline-query performance and table relationships | Assigned data-platform databases; no user/connector administration |
| Data Scientist | Analytics-query performance and evidence | Assigned analytics databases; redacted samples by default |
| Viewer / Incident responder | Read-only investigation | Time- and database-scoped read access |

Being a Blackbear administrator does not automatically grant access to SQL text
or evidence from every database. Configuration authority and data authority are
separate assignments.

## Database Collector Accounts

Blackbear application users never authenticate to PostgreSQL or SQL Server using
their personal database credentials. Each monitored target receives a dedicated,
read-only collector identity with:

- No schema/data modification permission
- Only documented metadata, statistics, activity, plan, wait, and lock privileges
- A connection limit, statement timeout, application name, and auditable source
- Separate credentials per environment or security zone
- Rotation without recreating the connector
- An automated privilege report showing granted, missing, and excessive access

PostgreSQL and SQL Server scripts are versioned by engine version and capability.
The connector must continue with a clearly reduced capability set when an optional
privilege is not approved.

## Rollout Rings

### v0.2.0 Ring 1 entry gate — 2026-09-02

The v0.2.0 candidate is a conditional-go only for a closed, non-production
Ring 1 pilot. Before inviting pilot users, the deployment owner must record all
of the following:

- Candidate archive and internal checksums match. Record the resolved Linux
  amd64 IDs/digests for Node, Web, ClickHouse, and credential-init; Node and Web
  match the candidate application-image manifest, and the two supporting images
  match their pinned Compose digests.
- `preflight`, `doctor`, `smoke-test`, stop/start, retained-volume, and exact-image
  checks pass on the pilot host after approved host patching and any required reboot.
- A stable loopback Web port sits behind HTTPS trusted by every pilot browser.
  Access is tested from the actual VPN/user network with secure session cookies;
  VPN reachability alone does not replace TLS trust.
- Security has platform-specific evidence and an image-specific disposition for
  every deployed Linux amd64 runtime image. The root credential-init helper has
  its own assessment and cannot inherit Node's disposition. Any exception is
  named, signed, time-bounded, and limited to this closed non-production scope.
- A DBA approves the effective collector ACL, inherited roles, ownership,
  `PUBLIC` and default grants, connection limit, TLS CA/hostname, collection
  interval, database-side overhead budget, `pg_hba.conf` or managed-service
  equivalent, Node source IP/CIDR, and the approved authentication method. The
  review records that PostgreSQL `pg_read_all_stats` has cluster-wide visibility
  even when Blackbear filters stored evidence to one database.
- Query text is disabled. Retention, CPU, memory, PID, connection, outbox, and
  disk limits have abort thresholds and named daily reviewers.
- A deployment authorization test uses at least two users and two resource
  grants when multiple scopes exist. A restricted user cannot infer another
  database or project through rows, totals, counts, errors, database-monitoring
  status, scope inventory, caches, or exports. Configuration administration does
  not implicitly grant query-evidence access.
- A complete backup, host `config/blackbear.toml`, `.env` or equivalent secret
  source, every keyring key referenced by the backup manifest, and the exact
  images/manifest are copied to encrypted off-host storage. An isolated restore
  is demonstrated, and rollback has a named owner.

The seven-day observation begins after this entry gate. It is Ring 1 work and its
exit criterion, not a prerequisite that prevents the pilot from collecting the
representative pilot-workload evidence it is intended to produce. Measure seven
elapsed days separately for each enrolled target, connector, and capability from
the time it is enabled. Adding SQL Server or a custom monitor starts a separate
clock. Changing an image, collector ACL, collection interval, TLS, retention or
resource budget, or another relevant setting restarts the affected window.
Advancement applies only to slices that completed their own window. Passing the
applicable Ring 1 slices is mandatory before any selected-production, public, or
customer pilot.

### Ring 0: Synthetic and Laboratory

- Seeded demo plus disposable PostgreSQL and SQL Server instances
- Load, lock, blocking, reset, transient reconnect/evidence-gap, permission, and
  malformed-query fixtures; these do not qualify HA or database failover
- No customer or company production data

Exit: normalized QAN results, ACL tests, bounded collection, and uninstall pass.

### Ring 1: Internal Non-Production

- Start with one PostgreSQL environment owned by a cooperating DBA; add one SQL
  Server environment only after PostgreSQL completes at least 24 hours without
  circuit-open, storage backpressure, unexplained evidence gaps, or a resource or
  database-overhead threshold breach
- Query Analytics only by default. SQL Server remains `Partial`; non-demo DPA,
  live activity, waits, blocking, locks, CPU, memory, replication, and network-
  workload database collectors and overview remain unsupported; this does not
  refer to container healthchecks, `doctor`, or collector-status diagnostics
- Do not create or enable a custom monitor unless it receives a separate ACL,
  query-cost, and evidence-semantics review; enabling it starts its own seven-day
  observation window
- Query samples and raw SQL text remain disabled throughout the v0.2.0 Ring 1
  pilot; this release has no supported production query-text toggle
- Short retention and strict resource/connection budgets
- Daily connector-health and database-overhead review

Exit for each target/capability slice: seven elapsed days without unsafe load,
secret or query-text persistence, unexplained gaps, manual data repair, or
sustained RSS or file-descriptor growth after warm-up. ClickHouse, outbox, backup,
and other disk growth follows the declared retention/capacity model, stays below
abort thresholds, and has no unexplained or unbounded growth. Database overhead
stays inside its declared budget; restart, storage-outage replay, and restore
complete without manual evidence repair; every gap has a typed reason. A rate
with zero eligible scheduled runs is undefined, never zero percent.

### Ring 2: Selected Production Read-Only

- Low-risk targets representing real cardinality and workload patterns
- Change approval, named DBA owner, rollback/uninstall procedure, and alert contact
- Fingerprints and aggregates first; samples require separate approval
- Weekly investigation review with DBA, DE, and DS users

Exit: at least two real investigations provide useful evidence and collection
stays inside the published database/Node resource budget.

### Ring 3: Broader Internal Service

- Additional databases enrolled by documented self-service workflow
- Database-scoped users/groups and auditable access review
- Supported-version and authentication matrix enforced during setup
- Upgrade rings keep production one release behind the validation environment

Exit: successful upgrades, retained weekly usage, predictable support load, and
no critical isolation failure.

## Data Handling Defaults

- Store fingerprints and aggregate statistics by default.
- Disable representative SQL samples in the first production ring.
- Redact literals and secrets before durable storage.
- Allow database-specific exclusion rules and immediate deletion.
- Never send internal telemetry to project maintainers unless an administrator
  creates a redacted export explicitly.
- Opt-in usage metrics contain product capability and health only—no query text,
  database/schema/table/host/user names, IP addresses, or company identity.

## Company Requirements to Freeze in Week 1

These are discovery inputs, not reasons to pause the first PostgreSQL slice:

- PostgreSQL and SQL Server versions and deployment shapes
- SQL Server authentication: SQL login, Kerberos/AD, Entra, or another required
  mode
- TLS roots, proxies, firewall direction, and secret-management system
- Query Store availability, capture policy, and allowed DMV permissions
- PostgreSQL extension policy and `pg_stat_statements` availability
- Environments/databases each DBA, DE, and DS group may access
- Retention, SQL-text classification, audit, and export requirements
- Linux, Windows, container, or Kubernetes installation constraints

The answers become an explicit internal compatibility profile checked by CI and
setup diagnostics.

## Feedback Loop

Each internal issue records:

- Engine/version/capability state without credentials or sensitive identifiers
- Whether it blocks installation, trust, investigation, or convenience
- Reproduction using a synthetic fixture where possible
- Product fix, diagnostic fix, documentation fix, or accepted limitation
- Whether the behavior affects Community, Enterprise, or both

Prioritize evidence correctness, monitored-database safety, access isolation,
upgrade reliability, and time to investigation before additional dashboards.

## Success Measures

- PostgreSQL and SQL Server each remain active for four consecutive weeks.
- DBAs use Blackbear in at least two real performance investigations per engine.
- DE/DS users can see assigned databases without learning that restricted ones
  exist through counts, errors, caches, or exports.
- Installation, upgrade, credential rotation, backup, restore, and uninstall are
  performed by someone other than the primary developer.
- The team can publish sanitized compatibility and overhead results derived from
  the same automated tests.
- Internal-specific requests become connector capabilities or documented plugins,
  not hard-coded company branches.
