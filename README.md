<p align="center">
  <img src="assets/brand/blackbear-head-detailed.svg" width="128" alt="Blackbear logo">
</p>

<h1 align="center">Blackbear</h1>

<p align="center">
  Open-source database observability for DBAs, data teams, and platform engineers.
</p>

<p align="center">
  <a href="https://github.com/Qwmxjk0/blackbear/actions/workflows/ci.yml"><img src="https://github.com/Qwmxjk0/blackbear/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/Qwmxjk0/blackbear/releases"><img src="https://img.shields.io/github/v/release/Qwmxjk0/blackbear?include_prereleases&label=preview" alt="Latest preview release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0--only-d7a857" alt="AGPL-3.0-only"></a>
  <a href="https://github.com/sponsors/Qwmxjk0"><img src="https://img.shields.io/badge/sponsor-Blackbear-ea4aaa?logo=githubsponsors" alt="Sponsor Blackbear"></a>
</p>

Blackbear helps operators move from “the database is slow” to the query, wait,
lock, resource pressure, or configuration evidence responsible for it. It is
self-hosted first, keeps telemetry inside your environment, and is designed to
avoid expensive per-database licensing.

> [!WARNING]
> Blackbear is an early Preview. The console, authentication, ClickHouse storage,
> encrypted credential vault, and bounded PostgreSQL/SQL Server collector paths
> work, but production qualification is not complete. Do not treat the current
> build as a supported production release.

![Blackbear database overview](docs/images/blackbear-overview.jpg)

## What the app provides

- Fleet and database overview with project, environment, engine, instance, and
  database scope
- Query Analytics for ranked query-series totals inside one selected database
  scope and its exact verified source interval
- Scripted demo views for activity, waits, blocking, resources, and transfer;
  live collectors for these signals are planned for M3
- PostgreSQL 14–18 and constrained Microsoft SQL Server 2019/2022/2025 Preview
  collectors; MySQL remains planned
- Local Admin, DBA, and Viewer roles with project-scoped access
- Connection inventory with authenticated-encrypted credentials and legacy
  external-reference migration support rather than plaintext
  database passwords
- ClickHouse telemetry storage with a bounded durable outbox for storage outages
- Storage, retention, mount, user, permission, and system-health administration
- Docker Compose installation without requiring Kubernetes

The included synthetic demo remains available for investigation screens whose
live M3 evidence collectors are not implemented. PostgreSQL and SQL Server
Query Analytics plus the five compiled custom-monitor templates use real native
connector paths in non-demo mode.

## Choose the installation mode

| Purpose | Command | Data and lifecycle |
| --- | --- | --- |
| Install a service for users | `./scripts/ops/trial.sh` | Docker Compose, persistent volumes, background services |
| Develop the application | `./scripts/dev.sh` | Rust/Node.js on the host, synthetic demo, accounts lost on restart |

**Installing on an Ubuntu server? Start with the [service installation guide](docs/ubuntu-service.md),
not the development commands.** The service uses the Preview build; production
qualification is still incomplete. See [remote access and HTTPS](docs/remote-access.md)
and [uninstall and cleanup](docs/uninstall.md) for its complete lifecycle.
See the [v0.2.0 candidate validation report](docs/validation-v0.2.0.md) for executed
tests and the remaining production gates.

## Run the self-hosted stack

The production-oriented Compose baseline runs Blackbear, ClickHouse, and the web
console with persistent volumes and health checks.

```bash
./scripts/ops/trial.sh
```

`trial.sh` creates only missing local config and owner-only secrets, starts the
stack, waits for health, and runs doctor. It never creates a monitored-database
login or grants permissions. Open <http://127.0.0.1:5173>. The default web listener is local-only; terminate
TLS at a trusted reverse proxy before exposing it to a network and set
`BLACKBEAR_SECURE_COOKIES=true`. Add a connection in the console and enter the
existing least-privilege database login there; Blackbear does not create the
login or grant database permissions.

Persistent state:

| Data | Container path | Purpose |
| --- | --- | --- |
| Control state | `/var/lib/blackbear/control` | Users, sessions, connection/monitor configuration, schedules, audit, and encrypted credential envelopes |
| Credential keyring | `/run/secrets/blackbear-credentials` | Read-only UID-10001 copy derived from the separately backed-up host keyring |
| Durable outbox | `/var/lib/blackbear/outbox` | Telemetry buffered while ClickHouse is unavailable |
| Exports | `/var/lib/blackbear/exports` | User-generated local exports |
| ClickHouse | `/var/lib/clickhouse` | Detailed telemetry; rollups are planned |

Follow the [PostgreSQL trial guide](docs/m1-trial.md), the
[SQL Server Query Analytics trial guide](docs/mssql-trial.md), the
[PostgreSQL/SQL Server custom-monitor guide](docs/custom-table-monitor.md), and
the [operations runbook](docs/operations.md) before using persistent data.
Never run `docker compose down -v` on a deployment whose data must be retained.
Use `./scripts/ops/doctor.sh` for a read-only deployment diagnosis and
`./scripts/test/mssql-data-path.sh` for the disposable real SQL Server path.

For a version-pinned installation without a local source build, download the
Compose pack from [GitHub Releases](https://github.com/Qwmxjk0/blackbear/releases).
The current source version, v0.2.0, is the fresh-install baseline for this
repository; no earlier release is needed. Packs and AMD64/ARM64 images become
available only after the tagged release workflow passes. Until then, use the
source-based trial above. Preview limitations still apply; do not attach older
deployment volumes to a fresh installation.

## Development only: explore the synthetic demo

Requirements for development outside Docker:

- Rust **and Cargo** 1.85 or newer, available in your shell's `PATH`
- Node.js **24 or newer**, with npm (Node.js 18 is not supported)
- Native build tools; see the [Ubuntu setup guide](docs/ubuntu-development.md)

Install these before installing web dependencies. If you use nvm, run
`nvm install` and `nvm use` from the repository root to use the included `.nvmrc`.

```bash
git clone https://github.com/Qwmxjk0/blackbear.git
cd blackbear
./scripts/check-dev-requirements.sh
npm --prefix web ci
./scripts/dev.sh
```

Open <http://127.0.0.1:5173>. On first launch, create the local administrator.
Development mode loads synthetic evidence so every investigation view can be
explored without connecting a real database.

The API listens on <http://127.0.0.1:3000> and exposes liveness at
<http://127.0.0.1:3000/health/live>.

`dev.sh` checks Rust/Cargo, Node.js, and npm before starting either service. npm
also rejects unsupported Node.js versions during dependency installation.
If Ubuntu is a remote development machine, use the
[SSH tunnel instructions](docs/ubuntu-development.md#open-from-another-computer);
`127.0.0.1` in your browser refers to the computer running that browser.

For direct access from other computers, see [remote access and HTTPS](docs/remote-access.md).
For stopping, removing, or cleaning an installation, see
[uninstall and cleanup](docs/uninstall.md). Removing containers and permanently
deleting data are separate operations.

## How it works

```text
Database
   │ read-only engine protocol
   ▼
Blackbear connector
   │ bounded collection and CPU work
   ▼
Normalize · redact · fingerprint · correlate
   │
   ├── durable disk outbox during storage failure
   ▼
ClickHouse telemetry store
   │
   ▼
Rust API ── authentication and project-scoped policy
   │
   ▼
Blackbear console / API integrations
```

The current backend is a Rust modular monolith. SQLite stores local control
state, ClickHouse stores telemetry, and the React console provides DBA-specific
investigation and administration workflows. Generic visualization integrations
can be added without turning Blackbear into another general-purpose dashboard
builder.

## Current status

| Area | Status |
| --- | --- |
| Web console | Live connection, Query Analytics, credential, and custom-monitor workflows; synthetic evidence remains for planned M3 investigation signals |
| Authentication | Local setup/login, Admin/DBA/Viewer, project scope implemented |
| Control state | Persistent SQLite implemented |
| Telemetry | ClickHouse repository and schema implemented |
| Outage handling | Durable disk outbox, retry, and replay implemented |
| Collector safety | CPU/concurrency and payload admission foundations implemented |
| PostgreSQL collector | Persisted Node scheduling, fail-closed TLS modes, durable cumulative evidence, and reset-safe deltas tested on PostgreSQL 14–18, including trusted TLS, refusal, hostname mismatch, unknown CA, expired certificates, caller cancellation, and privilege drift |
| MySQL collector | Planned after the first connector contract stabilizes |
| Microsoft SQL Server collector | Encrypted TDS, least-privilege Query Store, shared Node scheduler/durable pipeline, and real SQL Server 2019/2022/2025 matrix; Preview pending broader TLS, cancellation, topology, and soak qualification |
| Custom table monitors | Five fixed PostgreSQL and constrained SQL Server templates with test-before-enable, exact evidence semantics, encrypted per-monitor credentials, history, RBAC, and audit |
| Alerting and anomaly detection | Planned |
| Multi-service HA certification | Not complete |
| Production support | Not available |

The implemented Query Analytics vertical slice is:

```text
persisted target → capability test → collect → durable evidence → reset-safe delta → API
```

It must include least-privilege guidance, reset detection, bounded collection,
freshness, failure evidence, and measured database overhead before being called
supported.

Query interval totals are not comparable across arbitrary databases or source
windows. When more than one enabled database matches the filters, Query
Analytics asks the user to select one Instance and Database and returns no
fleet-wide ranking.

## Development

Run the complete local quality gate:

```bash
./scripts/test/quality-gate.sh
```

This gate does not start Docker or execute ignored real-database tests. See
[Testing Blackbear](docs/testing.md) for the PostgreSQL and SQL Server matrices,
stack smoke test, live acceptance checklist, and known test gaps.

Substantial changes should start with an issue or discussion. Read
[CONTRIBUTING.md](CONTRIBUTING.md), use synthetic fixtures, and sign commits with
the Developer Certificate of Origin:

```bash
git commit -s
```

## Documentation

| Topic | Document |
| --- | --- |
| Test layers, commands, and known gaps | [docs/testing.md](docs/testing.md) |
| Product milestones and release gate | [docs/product-milestones.md](docs/product-milestones.md) |
| MVP scope | [docs/mvp-scope.md](docs/mvp-scope.md) |
| Connector plan | [docs/tier-one-connectors.md](docs/tier-one-connectors.md) |
| Runtime and CPU budgets | [docs/runtime-performance.md](docs/runtime-performance.md) |
| Operations and recovery | [docs/operations.md](docs/operations.md) |
| Deployment modes | [docs/deployment-modes.md](docs/deployment-modes.md) |
| Architecture and storage | [docs/technology-stack.md](docs/technology-stack.md) |
| OSS and future editions | [docs/edition-strategy.md](docs/edition-strategy.md) |
| Sustainability | [docs/business-model.md](docs/business-model.md) |
| Safe repository publication | [docs/repository-publication-policy.md](docs/repository-publication-policy.md) |

## Sponsor Blackbear

Blackbear is currently developed primarily by one maintainer. Sponsorship funds
database integrations, reproducible compatibility testing, performance analysis,
documentation, security work, and continued open-source development.

<p align="center">
  <a href="https://github.com/sponsors/Qwmxjk0"><strong>♥ Sponsor Blackbear on GitHub</strong></a>
</p>

Sponsorship does not purchase an SLA or guarantee a feature. Organizations that
need scoped implementation, a custom connector, deployment help, or sponsored
development should agree on scope and IP/publication terms separately.

## Security

Do not report vulnerabilities in a public issue. Use the private process in
[SECURITY.md](SECURITY.md). Never attach production credentials, customer query
text, database dumps, or private incident evidence.

## License and trademark

Blackbear is licensed under
[GNU Affero General Public License v3.0 only](LICENSE). Modified versions used by
remote users must offer the corresponding source as required by the license.

The license does not allow modified or commercial distributions to imply that
they are official Blackbear releases. See [TRADEMARK.md](TRADEMARK.md).
