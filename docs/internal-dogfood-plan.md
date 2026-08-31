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

### Ring 0: Synthetic and Laboratory

- Seeded demo plus disposable PostgreSQL and SQL Server instances
- Load, lock, blocking, reset, failover, permission, and malformed-query fixtures
- No customer or company production data

Exit: normalized QAN results, ACL tests, bounded collection, and uninstall pass.

### Ring 1: Internal Non-Production

- One PostgreSQL and one SQL Server environment owned by cooperating DBAs
- Query samples and raw SQL text disabled initially
- Short retention and strict resource/connection budgets
- Daily connector-health and database-overhead review

Exit: seven days without unsafe load, secret leakage, unexplained gaps, or manual
data repair.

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
