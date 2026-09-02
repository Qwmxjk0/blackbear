# v0.2.0 candidate validation — 2026-09-01

This report covers the local candidate working tree based on
`ba9657d241062411316533d6aa6829186eb06770`, not a published release tag.
The changes close the installation and safety defects found during this review.
They do not change v0.2.0 from Preview to a supported production release.
The 2026-09-02 documentation refresh records the pilot decision and live-host
recheck; it does not represent a new application binary qualification. The Node
and Web image IDs remain the exact images qualified on 2026-09-01.

## Pilot readiness decision — 2026-09-02

- **Closed internal Ring 1 on non-production: conditional go.** The candidate
  may begin the seven-day observation only after the Ring 1 entry controls in
  [the rollout plan](internal-dogfood-plan.md) are complete. The seven-day soak
  is the pilot activity and exit criterion; it is not evidence already obtained.
- **Selected-production, public, or customer pilot: no-go.** Container security,
  trusted user-network HTTPS, immutable publication, the Ring 1 observation,
  host maintenance, and deployment-specific DBA/backup approval remain open.
- The default allowed conditional pilot scope is Query Analytics on Linux amd64
  Compose. Start
  with one non-production PostgreSQL target. SQL Server must remain labeled
  `Partial`. Non-demo activity, waits, blocking, locks, CPU, memory, replication,
  and network-workload views remain unsupported. Query text stays disabled, and
  custom monitors are separately gated slices and require their own DBA review.

A live target-host recheck beginning at 2026-09-02 05:01 UTC found the exact
qualified Node and Web
containers had remained in Docker `healthy` state for approximately 18 hours.
`doctor` and `smoke-test` passed again, the observed outbox backlog was zero, and
configured CPU, memory, and PID limits were active. These observations do not
establish that a real target produced complete evidence during those 18 hours.
The Web boundary remained isolated at `127.0.0.1:32771`; no trusted HTTPS ingress
or real-user VPN/browser acceptance had been configured. PMM remained stopped
without data deletion and port 443 was free. This is a point-in-time operational
check, not a sustained-workload or public-access qualification.

## Reproduced and corrected

- Service installation uses persistent Compose containers. Development checks
  reject missing Rust/Cargo and unsupported Node.js before starting; service
  hosts do not need those build tools. Installation output distinguishes the
  local upstream from the configured HTTPS URL. Ubuntu, remote access, backup,
  and retained-data/destructive uninstall procedures are documented.
- PostgreSQL requires TLS when configured for verified TLS, bounds statements,
  owns/cancels its connection driver, and suppresses collection after unsafe
  privilege drift. Discovery does not grant privileges or alter database settings.
- Authentication has bounded, nonqueued hashing and rate limits, including
  cancellation and concurrent setup/login protections. Authorization is checked
  again after password verification before issuing a session.
- The outbox indexes metadata without retaining every payload in memory. Poison
  is retained, stops replay and new collection, and makes reads unavailable.
  Reconciliation errors or 120-second-old verification cannot remain healthy.
  Public readiness does no disk scan and permits only one bounded sink probe.
- Browser evidence expires independently of polling. Failed/hung requests,
  stale responses, scope changes, and unknown or unavailable server evidence
  cannot be presented as current. Partial coverage cannot be presented as
  complete; fresh SQL Server rows may be ranked only with explicit `Partial`
  coverage and a recent-window reason.
- The production web server sends security headers on the console as well as
  API responses. HTTPS acceptance verifies a trusted certificate and a
  Secure/HttpOnly authenticated session.

## Executed qualification

Tests use disposable synthetic databases, unique Compose projects, and isolated
volumes. No monitored production database was changed. Container tests ran on an
Apple Silicon host using OrbStack; application images were built for Linux
amd64 and first exercised through emulation. The final Compose candidate was
then copied by checksum to an Ubuntu 24.04.4 LTS x86_64 host with Docker 29.5.3
and Compose 5.1.4. It was started on an isolated random loopback port and six
dedicated volumes without changing existing services.

| Gate | Result and scope |
| --- | --- |
| Complete local quality gate | Passed: 184 non-ignored Rust tests, formatting/Clippy, web typecheck/build, nine browser lifecycle regressions, shell and extracted-pack contracts |
| PostgreSQL matrix | Passed: 14.24, 15.19, 16.15, 17.11, 18.6; four database tests and five TLS cases per version |
| PostgreSQL TLS cases | Passed: TLS refusal, trusted CA/hostname, wrong hostname, unknown CA, expired certificate |
| SQL Server matrix | Passed: Linux Developer Edition 2019, 2022, 2025; Query Store and custom-monitor fixtures |
| SQL Server verified TLS | Passed: 21 cases through the Linux Node API; multi-CA trust, wrong hostname, unknown/expired CA, malformed/missing file, and trust restoration on all three versions |
| Final application images | Passed: extracted-pack cold start/rerun, trusted HTTPS/session headers, backup/restore, PostgreSQL full path, SQL Server full path; both paths include ClickHouse outage/replay and rendered Chromium UI |
| Native Ubuntu installation | Passed after correcting GNU/BSD mode detection and owner-only config delivery: checksum/load, cold start, doctor/smoke, stop/start, health, unchanged secrets, and unchanged six-volume inventory |
| Large outbox | 4,608 files occupying at least 90% of a 5 GiB limit; metadata indexing, ordered lease/ack of 100 batches, and retained remainder checked |

The complete image acceptance sequence is:

```bash
bash scripts/test/release-pack-smoke.sh
bash scripts/test/https-service-smoke.sh
bash scripts/test/backup-restore-smoke.sh
bash scripts/test/postgres-data-path.sh
bash scripts/test/mssql-data-path.sh
```

This sequence used the Node and Web image IDs recorded in the
[security report](security-validation-v0.2.0.md). Linux OpenSSL is the qualified
SQL Server client transport. An attempted native macOS matrix failed during TLS
negotiation; native macOS/Windows SQL Server builds are not qualified. The Linux
fixture tests expiration of the CA, not expiration of the server leaf or rotation
of an established connection. OpenSSL also trusts platform certificate directories;
file-error cases only establish rejection of the private-CA fixture.

Both data paths cover collector → outbox → ClickHouse → authenticated API →
rendered Chromium UI, including stopping ClickHouse and replaying after recovery.
Backup acceptance retains control state and encrypted credentials, rejects unsafe
restore inputs, and tests stopped-service recovery. Upgrade mechanics use the
same candidate under two version labels; they do not prove cross-version migration.

The outbox measurement is a local optimized test process, not complete Node RSS,
ClickHouse throughput, or a sustained capacity guarantee. Large-backlog startup
must finish reconciliation before the service can become ready.
The final run occupied 4,832,841,642 bytes, indexed in 46,839 ms, and leased/acked
100 batches in 5,471 ms. Peak test-process RSS was 8,323,072 bytes. A container
image build ran concurrently, so these timings are observations, not a latency SLA.

## Remaining production gates

1. **Container security:** Rust dependency audit and npm audit pass; the Linux
   amd64 Web image has zero High/Critical findings. The Linux amd64 Node image
   retains 30 findings (14 CVEs). The separately scanned cached Linux arm64
   credential-init image has the same count, but that is not an amd64
   qualification; its root helper needs its own assessment. The cached
   ClickHouse scan was also arm64 only. Node has scoped non-applicability
   candidates, but no exceptions were applied and the raw gate still fails.
   See the [security evidence and architecture scope](security-validation-v0.2.0.md).
2. **External access:** native Ubuntu installation and isolated restart now pass.
   Trusted HTTPS and access from a real user/VPN network remain untested. On
   the target, Apache/BookStack owns port 80. PMM previously owned port 443; the
   operator authorized stopping its container without deleting it or its data,
   and the 2026-09-02 recheck found it still stopped and port 443 free. Choose a
   trusted DNS/certificate or a client-trusted internal CA and an
   operator-approved shared ingress before exposing Blackbear. Restarting PMM
   in its prior configuration would conflict on port 443.
3. **Sustained workload:** complete the seven-day non-production observation in
   [the rollout plan](internal-dogfood-plan.md), with real cardinality, database-side
   overhead, memory/file descriptors, disk pressure, retention, and recovery checks.
   Short acceptance tests cannot substitute for seven elapsed days.
4. **Release distribution:** the existing tagged GitHub release workflow failed,
   including GHCR `write_package` authorization. These working-tree fixes have not
   been pushed or published. The package owner must grant this repository Actions
   write access to both images, then run the updated gates on an immutable candidate.
   The current CLI token cannot inspect/manage package permissions. See
   [GitHub's package access instructions](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility).
5. **Deployment-specific safety:** have the DBA review effective privileges,
   ownership, application/PUBLIC/default grants, approved certificates, collection
   interval, storage budgets, backups plus off-host keyring, and rollback ownership.
   Connector checks are not a complete ACL audit.
6. **Target host maintenance:** the 2026-09-02 05:01 UTC login reported 59 immediately
   applicable updates, including 10 standard security updates, plus 2 ESM Apps
   security updates; `apt list --upgradable` listed 58 package entries later in
   the same session. These are separate command observations, not one reconciled
   package count. Apply updates in an
   approved maintenance window, validate the other workloads on this shared
   host, reboot if the package transaction requires it, and rerun Blackbear
   restart/smoke checks. No host-wide package upgrade was performed during this
   qualification.

SQL Server remains explicitly Partial without a durable catch-up watermark.
Live activity/waits/blocking collectors, HA/failover, broad managed-service and
certificate-rotation coverage, and pre-baseline migrations remain outside this
release's qualified scope. Do not make them appear supported by changing labels.

Start with [Ubuntu service installation](ubuntu-service.md), then
[remote HTTPS access](remote-access.md). A local image bundle, when supplied,
avoids private GHCR access for the application images; it does not waive these
production gates or install TLS/firewall configuration automatically.
