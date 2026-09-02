# Testing Blackbear

Blackbear uses several test layers because a passing unit suite does not prove
that a database connector works against a real server. Run the layer that
matches the risk of the change and report exactly which layers passed.

## Where tests belong

| Test or artifact | Repository location | Commit to Git? |
| --- | --- | --- |
| Rust unit tests | Beside the implementation in `crates/<crate>/src/` under `#[cfg(test)]` | Yes |
| Rust integration tests | `crates/<crate>/tests/` | Yes |
| Real-database orchestration | `scripts/test/` | Yes |
| Small synthetic fixtures and expected results | A `tests/fixtures/` directory inside the owning crate | Yes |
| Browser acceptance tests | `web/apps/community-console/tests/` | Yes |
| Logs, coverage, database files, dumps, exports, and credentials | Local generated directories or secret stores | No; these are ignored |

Do not create a generic top-level `test/` directory. Keep each test with the
crate or application that owns its contract. Do not add empty test directories;
add them with the first executable test or fixture.

Fixtures must be deterministic, synthetic, small, and free of credentials,
customer metadata, production query text, execution plans, hostnames, and
database dumps. The existing `.gitignore` excludes generated and sensitive
artifacts while allowing sanitized test code and fixtures to be reviewed.

## Layer 1: local quality gate

Run this before every commit:

```bash
./scripts/test/quality-gate.sh
```

It checks Rust formatting and lints, runs all non-ignored Rust tests, checks and
builds the web console, validates shell syntax, and checks the working diff for
whitespace errors. It also checks release version consistency, upgrade baseline
guards, extracted tar/ZIP and Compose parity, and nine browser evidence-lifecycle
regressions against a temporary production-build preview. Install the locked web
dependencies with `npm --prefix web ci` and Chromium with
`(cd web && npx playwright install chromium)` first; Linux CI also uses
`--with-deps`. Docker Compose must be
installed, but this gate does not start Docker or connect to a database.

To run a smaller feedback loop while developing:

```bash
cargo test -p blackbear-core-domain
cargo test -p blackbear-auth
cargo test -p blackbear-connector-postgres table_monitor
cargo test -p blackbear-connector-mssql table_monitor
npm --prefix web run typecheck
```

`cargo test --workspace` reports ignored container tests but does not execute
them. An ignored test is not evidence that a real connector matrix passed.

## Layer 2: real database connector matrices

Connector SQL, permissions, TLS behavior, cancellation, version compatibility,
or evidence semantics must be tested against a real supported database image.
Docker must be running. The scripts create uniquely named, temporary containers
with synthetic credentials and remove them on exit:

```bash
./scripts/test/postgres-version-matrix.sh
./scripts/test/mssql-version-matrix.sh
```

The PostgreSQL matrix covers the pinned PostgreSQL 14-18 images, including
managed-session cancellation, privilege drift, and trusted, refused, mismatched,
untrusted, and expired TLS certificate fixtures. The SQL Server
matrix covers the pinned SQL Server 2019, 2022, and 2025 images. SQL Server uses
`linux/amd64`; Apple Silicon hosts therefore run it through emulation and should
expect a slower, resource-intensive test.
On macOS the SQL Server harness also builds and runs the Rust client in the
Linux builder image to qualify the deployed OpenSSL transport. Native macOS
SecureTransport is a separate, unqualified boundary. An explicit
`BLACKBEAR_TEST_RUST_IMAGE` must contain this exact checkout and dependencies.

Run `python3 scripts/test/mssql-tls-fixture.py` with the release-image variables
used by release-pack acceptance to test verified TLS through the Linux Node API.
For each SQL Server version it checks a multi-CA file (signing root second),
wrong hostname, unknown CA, expired CA, malformed/missing CA file, and restored
trust. File-error rejection applies to this private-CA server; OpenSSL can still
trust platform certificate directories. It does not test established-session
certificate rotation or native macOS/Windows trust behavior.

Run these only against the disposable containers created by the scripts. Never
point the matrix credentials or administrative setup at a production, staging,
or developer-owned database.

## Layer 3: local stack smoke test

After preparing `.env`, `config/blackbear.toml`, and the credential keyring as
described in [Operations](operations.md), validate Compose and start the stack:

```bash
BLACKBEAR_CLICKHOUSE_PASSWORD='local-test-only' docker compose config --quiet
./scripts/ops/start.sh
./scripts/ops/smoke-test.sh
```

Use the real local ClickHouse password rather than `local-test-only` when the
value must match an already initialized volume. The smoke test checks the proxy,
API, key ownership, ClickHouse authentication, and required telemetry tables.
It does not certify live PostgreSQL or SQL Server collection by itself.

## Layer 4: full data-path acceptance

Both disposable database paths are automated:

```bash
./scripts/test/postgres-data-path.sh
./scripts/test/mssql-data-path.sh
```

They verify PostgreSQL statement statistics or SQL Server Query Store → collector → durable outbox → ClickHouse →
authenticated API → rendered Chromium UI, including ClickHouse outage and
replay. It builds the current images and extracts the release pack, so allow
several minutes and sufficient Docker memory. The test does not accept a target
hostname and cannot be pointed at a user database.

For a connector or credential change not covered by that path, complete this
manual flow using a disposable database and credentials supplied by the tester:

1. Add the connection in the web console and select **Test** before **Enable**.
2. Confirm that an invalid password and insufficient permissions fail closed
   without storing query text or exposing the credential.
3. Enable the connection and wait for collected evidence. PostgreSQL cumulative
   counters require a baseline snapshot before a delta is available. SQL Server
   Query Store has no usable evidence until a closed interval is available; a
   valid closed interval remains explicitly Partial until source-watermark work
   can prove complete catch-up.
4. Create each affected custom monitor, test it, enable it, and verify history
   after a closed window.
5. Verify that a valid measured zero is shown as zero, while missing, stale,
   restricted, or unsupported evidence remains unknown or partial.
6. Rotate the credential. Confirm that pending work is invalidated, the target
   is disabled, and **Test** then **Enable** are required again.

Record the database engine and exact version, commands run, relevant test names,
and pass/fail result in the pull request. Do not paste secrets or production
evidence into the report.

## Required tests by change type

| Change | Minimum evidence |
| --- | --- |
| Metric or domain semantics | Positive, negative, exact-zero, empty, unavailable, and stale cases as applicable |
| Connector SQL or permissions | Unit/integration tests plus the affected real-database version matrix |
| Authentication, authorization, or API | Unauthenticated, unauthorized, authorized, project/database isolation, redaction, and cache behavior |
| Storage, outbox, or retry | Idempotency, replay, bounded retry/queue behavior, authorization, and failure recovery |
| Web UI | Typecheck and production build; complete the affected live acceptance flow |
| Operations or Compose | Shell syntax, `docker compose config --quiet`, isolated startup, and smoke test |

Release operations additionally use:

```bash
./scripts/test/release-pack-structure.sh
./scripts/test/release-pack-smoke.sh
./scripts/test/backup-restore-smoke.sh
bash ./scripts/test/https-service-smoke.sh
bash ./scripts/test/upgrade-contract.sh
./scripts/test/postgres-version-matrix.sh
./scripts/test/mssql-version-matrix.sh
./scripts/test/postgres-data-path.sh
./scripts/test/mssql-data-path.sh
```

v0.2.0 is the fresh-install baseline. No test downloads a deleted pre-baseline
release. The backup/restore suite aliases the same candidate images under the
archive version and its next patch version to test upgrade mechanics; this is
not cross-version compatibility evidence. Future upgrade claims require an
immutable supported-source-to-candidate test with rollback and retained state.

Every telemetry assertion must preserve the distinction between a measured zero
and missing, stale, restricted, or unsupported evidence. Collection time,
result size, retries, memory, CPU, storage, and test data must remain bounded.

## What CI does and does not prove

| Check | Pull request CI |
| --- | --- |
| Rust format, Clippy, and non-ignored workspace tests | Yes |
| Web typecheck and production build | Yes |
| Browser evidence expiry, request failure/recovery, and scope changes | Yes; also release gate |
| Upgrade baseline rejection and argument contract (no Docker) | Yes |
| PostgreSQL and SQL Server container matrices | Release gate; manual for connector pull requests |
| Clean local installation and stack smoke test | No; run manually for runtime changes |
| MSSQL full data path and Chromium Query Analytics acceptance | Release/manual gate; not pull-request CI |
| PostgreSQL full data path and Chromium Query Analytics acceptance | Release/manual gate; not pull-request CI |
| Backup, restore failure cleanup, same-image upgrade mechanics, and stopped-upgrade recovery | Release gate |
| Trusted HTTPS proxy, security headers, and Secure/HttpOnly login | Release gate |
| SQL Server verified TLS through the Linux Node image | Release gate |
| Cargo/npm dependency audits and High/Critical image scan on amd64 and arm64 | Release gate; unresolved findings block promotion |
| Coverage threshold | Not yet enforced |

Real database matrices and both full data paths remain outside pull-request CI
because they are resource-intensive. A pull request must state which manual or
matrix tests were not run instead of treating their absence as a pass.
