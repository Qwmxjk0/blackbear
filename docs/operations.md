# Operations Runbook

This runbook covers the single-node Docker Compose deployment. Node persists
telemetry in ClickHouse and writes a bounded disk outbox before remote delivery.
It replays pending batches at startup and before later writes. This is not a
high-availability deployment; certify backup/restore, capacity, connector, and
failure testing for the intended workload before production use.

## Install and preflight

```bash
./scripts/ops/trial.sh
```

The trial command creates only missing local configuration, a generated
ClickHouse password, and an owner-only credential key. It is safe to rerun and
refuses to invent replacement secrets for existing data volumes. It finishes
with the same read-only diagnosis available independently as
`./scripts/ops/doctor.sh` or `./scripts/ops/doctor.sh --json`.

The Compose file is production-oriented: it requires a password, does not bind
the node API directly to the host, binds Web to localhost by default, uses
persistent named volumes, runs the node as an unprivileged user, sets a
read-only root filesystem for Node and Web, and uses restart policies.
Terminate TLS at a reverse proxy or load balancer in front of Web, set
`BLACKBEAR_SECURE_COOKIES=true`, and do not expose the raw HTTP port publicly.
Preflight refuses a non-loopback Web bind while secure cookies are disabled.

For a database certificate issued by an organization/private CA, place a PEM
bundle of at most 1 MiB in `secrets/ca-certificates/` and set, for example:

```dotenv
BLACKBEAR_TLS_CA_DIRECTORY=./secrets/ca-certificates
BLACKBEAR_TLS_CA_BUNDLE=/etc/blackbear/ca-certificates/company-bundle.pem
```

The directory is mounted read-only and the bundle becomes the Rust TLS root
source for PostgreSQL and SQL Server `verify-full`. Include every public and
private root the Node needs; changing this global bundle affects all database
connections. Preflight validates the file as PEM and rejects symlinks and
paths outside the mount. This is server-authenticated TLS, not mutual TLS.

Compose applies explicit CPU, memory, and PID ceilings to every service. The
default standard profile is 2 CPU/4 GiB for ClickHouse, 2 CPU/2 GiB for Node,
0.5 CPU/256 MiB for Web, and 0.25 CPU/64 MiB for credential initialization.
Tune the `BLACKBEAR_*_CPUS`, `BLACKBEAR_*_MEMORY`, and `BLACKBEAR_*_PIDS`
variables only together with the bounded runtime values in
`config/blackbear.toml`, then rerun the real workload and doctor tests.

Database logins are not configured in `.env` on a fresh installation. An Admin
enters an existing least-privilege username and password in the console. The
password is sealed before SQLite is written and is never returned by the API.
Blackbear never creates logins, grants privileges, or changes monitored database
settings. Legacy `env:` credentials are an upgrade bridge only.

For the pending → test → enable PostgreSQL workflow, follow
[the PostgreSQL trial guide](m1-trial.md). For SQL Server Query Store, follow
[the SQL Server trial guide](mssql-trial.md). For the five bounded PostgreSQL
and constrained SQL Server templates, follow
[the custom-monitor guide](custom-table-monitor.md).

`/health/live` only proves that Node is alive. `/health/ready` probes the active
telemetry repository, which is ClickHouse in the production config. The Compose
health dependency also checks ClickHouse independently. A failed insert is held
in the durable outbox; inspect its backlog before declaring telemetry current.

## Incident response

| Symptom | Immediate check | Recovery |
| --- | --- | --- |
| Web unavailable | `docker compose ps`, `docker compose logs --tail=200 blackbear-web` | `docker compose up -d blackbear-web` |
| Node unhealthy | `docker compose logs --tail=200 blackbear-node` | Check config/keyring/volume permissions, then run `./scripts/ops/start.sh` |
| ClickHouse unhealthy | `docker compose logs --tail=200 clickhouse` | Check disk space and password/config, then `docker compose up -d clickhouse` |
| Whole host restarted | `docker compose ps` | Docker restart policies restore the stack; run smoke test |
| Disk pressure | `docker system df -v` and host filesystem check | Stop writes/collecting, expand storage, then recover services |

Never run `docker compose down -v` on a deployment with data to retain: it
deletes the control, outbox, export, ClickHouse, and derived credential-copy
volumes. It does not delete the separately stored host keyring.

## Backup

Run a backup during a planned maintenance window:

```bash
./scripts/ops/backup.sh /absolute/path/to/blackbear-backups
```

The script first requires healthy, running ClickHouse and Node containers whose
image IDs match the images currently configured by Compose. It also verifies
that the owner-managed host keyring is byte-for-byte synchronized with the
derived runtime key volume. If any of those checks fail, no service is stopped
and no `COMPLETE` backup is emitted. A qualified backup cannot begin during a
ClickHouse incident; treat incident-time copies as unqualified manual salvage.

The script stops the three services, archives the control, outbox, export, and
ClickHouse data volumes, writes a format-3 manifest and SHA-256 checksums, then
atomically adds a `COMPLETE` marker and restarts only the services that were
running. Incomplete attempts retain a hidden `.incomplete` directory and can
never be passed to the restore tool. Copy a complete directory to separate encrypted storage.
This avoids capturing SQLite or ClickHouse during writes. Exercise the restore
procedure regularly.

The manifest binds the backup to the exact configured and running ClickHouse
and Blackbear Node image IDs/references, ClickHouse server/schema version,
Blackbear version, Compose project, active credential key ID, and a sorted
conservative inventory of key IDs present at backup time. It contains no
passwords or key bytes. Restore requires those exact locally available images
and the required host-key inventory before maintenance begins.

The archive intentionally excludes the derived `blackbear_credentials` volume.
Back up the owner-only host keyring separately and protect it as strongly as the
control-store archive. A restore is usable only when the SQLite control store
and every key it still references are restored together. Losing a referenced
key cannot be repaired through the console because Node fails closed when one
or more credential envelopes cannot be authenticated and decrypted. The SQLite
control store itself is not encrypted and must still be protected as sensitive
configuration and audit data.

If the deployment uses `COMPOSE_PROJECT_NAME`, export that same variable before
running the backup script so it resolves the correct named volumes.

## Restore

Restore is destructive and therefore requires the exact Compose project name
plus a separate directory for a mandatory safety backup of the current state:

```bash
./scripts/ops/restore.sh \
  /absolute/backups/blackbear-YYYYMMDDTHHMMSSZ \
  /absolute/pre-restore-safety-backups \
  --confirm-project=blackbear
```

The script verifies the completion marker, manifest project, exact configured
ClickHouse and Node image IDs, key inventory, checksums, and tar paths before
any replacement. It does not trust an older container that happens to exist
when Compose is configured to start different bits. It
resolves only label-matched project volumes, makes the safety backup with
`backup.sh --leave-stopped`, restores the four data volumes, then runs start,
smoke, and doctor. No service is restarted between the safety snapshot and
replacement. A failure after maintenance begins leaves the deployment stopped for
operator recovery; it never silently declares a partial restore healthy.

Restore the matching host keyring before running `start.sh`. The script always
refreshes the UID-10001 Docker-managed key copy and recreates Node, so key
additions and retirements take effect. Plain `docker compose restart` does not
refresh that derived key volume.

The extracted-release acceptance test exercises backup, mutation, restore, and
retained login/control state:

```bash
./scripts/test/backup-restore-smoke.sh
```

## Release baseline and future upgrades

v0.2.0 is the fresh-install baseline for this repository. Use
`./scripts/ops/trial.sh` in a new deployment directory with a separate Compose
project and empty volumes. There is no supported pre-baseline migration in this
release. Do not reuse older deployment volumes or delete them to make startup
succeed; preserve the old deployment and its backups separately.

Downloaded release archives include `SHA256SUMS`. Download both archives and
verify the checksums in the download directory before extraction using
`sha256sum -c SHA256SUMS` or `shasum -a 256 -c SHA256SUMS`.

### Upgrade tooling boundary

The pack retains backup-first upgrade tooling for future qualified releases.
The current acceptance suite tests its mechanics using the same candidate
images under two test version tags; that is not proof of compatibility between
different released schemas. Before a later release advertises upgrade support,
qualify an immutable v0.2.0 (or later supported source) pack and image pair
against that exact candidate, including failure recovery and retained state.

Use only a target version whose release notes qualify the transition. From the
matching release pack, keep the same Compose project identity, named volumes,
configuration, image references, and host keyring. The command format is:

```text
./scripts/ops/upgrade.sh <qualified-target-version> /absolute/path/to/blackbear-backups
```

The command accepts forward-only stable numeric SemVer targets. It rejects
source versions before v0.2.0, prerelease ordering, downgrade attempts, and
extra flags before backup or Docker operations. It does not reset legacy
telemetry or outbox data. An exported `BLACKBEAR_VERSION` must be unset or match
the version recorded in `.env`, so Compose and backup cannot silently use a
different source image version.

It runs preflight, creates a mandatory complete backup, pulls the target
Node/Web images, recreates the services, and runs smoke plus doctor. It updates
`BLACKBEAR_VERSION` in `.env` only after all checks pass. Test every qualified
target against a cloned backup before upgrading important data.

The pre-upgrade backup uses the same leave-stopped maintenance boundary as
restore. If pull, startup, smoke, or doctor fails, the deployment remains pinned
to the previous semantic version and runtime services remain stopped. Do not
start either version against partially migrated data.

For an already-stopped failed upgrade, use the matching pre-upgrade release
configuration, exact locally available images, and host keyring to restore the
complete pre-upgrade backup:

```bash
./scripts/ops/restore.sh \
  /absolute/backups/blackbear-YYYYMMDDTHHMMSSZ \
  /absolute/unused-recovery-safety-directory \
  --confirm-project=blackbear \
  --recover-stopped-upgrade
./scripts/ops/smoke-test.sh
./scripts/ops/doctor.sh
```

Replace the project name with the exact existing deployment identity. The
recovery flag is accepted only when runtime services are stopped. It uses the
complete pre-upgrade backup as the rollback point, without trying to back up
the incomplete target. Recovery starts the restored services but deliberately
leaves schema-specific smoke/doctor checks to the matching source pack; verify
login and retained connections as well before resuming collection.
