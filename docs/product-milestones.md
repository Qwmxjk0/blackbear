# Product Milestones to the First External Release

Blackbear follows these milestones in order. Work does not jump to the external
AI API before the evidence, safety, investigation, and event contracts exist.

## M1 — Safe Observer

**Status: Complete (Preview safety gate, 2026-08-24).** M3 is now the active
milestone after M2 closure. This closes the bounded observer contract; it is not
a GA engine support claim or permission to skip pre-release workload A/B and
soak tests.

- Bounded deadlines, concurrency, rows, bytes, CPU, storage, and connections
- Per-target adaptive polling and closed/open/half-open circuit state
- Storage backpressure before a connector touches the monitored database
- Explicit missing, stale, restricted, partial, skipped, and reset evidence
- Collector-cost evidence plus read-only, one-session, duty-bound, and
  database-side cancellation/recovery qualification
- PostgreSQL and SQL Server version matrices for every claimed version

Closure evidence:

- PostgreSQL 14.24, 15.19, 16.15, 17.11, and 18.6 passed the pinned real
  container matrix; measured collection operations were 4–5 ms.
- SQL Server 2019, 2022, and 2025 passed the pinned real TDS/container matrix;
  measured collection operations were 36–48 ms.
- The ClickHouse 25.8 telemetry-store contract passed a real pinned container:
  fresh detail tables use the required monthly partitions and migration v2,
  while a legacy layout fails startup before partition or TTL mutation. This is
  storage qualification, not a ClickHouse database-connector support claim.
- Every qualified collection uses one read-only session per database, has a
  one-second fixture cost gate (1.67% duty at the tested/default 60-second
  cadence; shorter configured cadences require separate workload qualification),
  invalidates timed-out sessions, verifies server-side disappearance
  within two seconds, and verifies fresh-connection recovery.
- Workspace tests, formatting, warning-free Clippy, Web typecheck, and Web
  production build passed at closure; matrix containers and volumes were
  cleaned up.
- Full workload A/B regression, soak, failover, and managed-service testing
  remain release qualification and cannot be inferred from this Preview gate.

## M2 — Custom Table Monitor

**Status: Complete (PostgreSQL and constrained SQL Server Preview safety gate,
2026-08-28).** This closes the compiled-template and evidence contract for M2;
it is not a broad SQL Server edition/platform claim or permission to skip
workload A/B, soak, and managed-service qualification before an external
release.

M2.1 historical slice evidence, superseded by the eight-monitor M2 closure:

- The initial slice allowed one PostgreSQL monitor per database using a fixed
  `[start, end)` UTC count
  template over one `NOT NULL timestamptz` column with a leading valid btree
  index; arbitrary SQL and predicates are not accepted.
- A separate login with connection limit one, no memberships or elevated role
  attributes, schema usage, and column-only select is required. Blackbear only
  validates existing privileges and never grants or changes database settings.
- Test-before-enable revisions, disable-wins generation checks, bounded
  scheduling, immutable crash-recovery journaling, typed durable outbox replay,
  stable ClickHouse run identity in migration v3, RBAC, and append-only bounded
  control audit are implemented.
- Missing, restricted, timed-out, drifted, or incomplete runs store no numeric
  value and have unknown threshold state. A successful exact count of zero is
  retained as available, complete evidence. An unconfirmed cancellation is
  persisted and atomically suspends the monitor before another occurrence.
- The pinned PostgreSQL 14.24, 15.19, 16.15, 17.11, and 18.6 matrix passes the
  least-privilege count, excessive explicit-grant rejection, and source-identity
  drift contract. Live ClickHouse 25.8 startup and same-run replay checks pass.

M2.2 evidence:

- Schema-versioned tagged definitions and measurements plus
  backward-compatible typed thresholds preserve M2.1 count history while
  preventing template/value/unit mismatches.
- The fixed sum template accepts only a distinct `NOT NULL smallint/integer`
  value column and requires the leading time index to cover that column. The
  role may select exactly the time and value columns; broader access is rejected.
- Exact signed sums and thresholds use canonical decimal strings. An empty
  source window retains population zero with no numeric sum and unknown
  threshold state instead of inventing a healthy zero.

M2.3 closure evidence:

- Schema-v3 point evidence adds indexed latest-record age without fabricating a
  window. Empty tables have no age and unknown threshold state; future or
  non-finite timestamps are unavailable rather than clamped to zero.
- Expected-record shortfall is explicitly `max(expected minimum - observed,
  0)` over an exact completed UTC window. It does not infer sequence gaps or
  prove that business records were lost.
- Status distribution uses 1–16 configured exact-match buckets, one bounded
  parameterized conditional-aggregate row, and an `other` count. Raw
  unconfigured status values never enter telemetry and no unbounded `GROUP BY`
  is accepted.
- Up to eight monitors per database are enforced transactionally. Every monitor
  retains a separate credential and the per-database session gate serializes
  their database work.
- Operators enter existing database credentials in the console. Blackbear seals
  them in separate versioned XChaCha20-Poly1305 envelope tables under an
  external bounded keyring; responses, audit, outbox, and telemetry never carry
  the secret or ciphertext. Legacy `env:` references remain readable.
- Credential rotation and deletion share the database session gate, atomically
  invalidate tests and schedules, and require an explicit least-privilege Test
  and Enable without changing the database login or grants.
- Legacy schema-v1 count and schema-v2 count/sum journal, outbox, and history
  remain readable while all schema-v2/v3 tagged evidence fails closed on
  geometry, template, threshold, bucket-total, or JSON-safe-bound mismatches.

SQL Server Preview extension evidence:

- The same five compiled templates run through encrypted TDS on constrained SQL
  Server Developer/Linux 2019, 2022, and 2025 targets through the shared
  schema-v2/v3 evidence contract, without introducing a parallel storage model.
- Qualification requires a dedicated SQL login/user, exact direct column
  `SELECT`, no memberships/ownership/elevated grants, a `NOT NULL datetimeoffset`
  time column, a leading covering nonclustered rowstore index, and
  pre-enabled snapshot isolation. Blackbear grants nothing and
  changes no monitored database setting.
- Queries use fixed parameterized SQL, `SNAPSHOT` transactions, forced selected
  indexes, `TOP` sentinels, `MAXDOP 1`, a 250 ms lock timeout, a one-second
  database-operation bound, a server timestamp anchored in the first snapshot
  statement, and connection invalidation after any failure.
- The pinned real SQL Server 2019/2022/2025 matrix passes all five templates,
  half-open UTC boundary exclusion, exact signed sum and binary status buckets,
  empty status evidence, real index source-identity drift, exact `public`
  permission, cross-database access, and off-target type ownership rejection,
  snapshot-off rejection, custom-monitor timeout cleanup, and fresh-connection
  recovery. Measured collector operations were 27–51 ms across the final
  version-pinned matrix.

- Per-database compiled templates: count, sum, latest-record age,
  expected-record shortfall, and bounded status distribution
- User-selectable interval with a policy-enforced safe minimum
- Separate least-privilege credential and explicit object/column grants
- Test run, thresholds, history, disable, RBAC, and audit
- No arbitrary SQL in the first release of this milestone

## M3 — DBA Evidence Pack

- Current activity, long transactions, blocking, locks, native waits,
  replication, configuration, version, and capability evidence
- Triggered snapshots with exact time windows, freshness, coverage, and gaps
- Database-native I/O evidence only when the engine exposes it reliably

## M4 — Investigation Workspace

- Before/during/after timeline and cross-signal comparison
- Evidence pinning, annotations, hypotheses, and exports
- DBA remains responsible for the final root-cause conclusion

## M5 — Proactive Alerts

- Durable alert identity and open/update/acknowledge/resolve transitions
- Bounded evaluation, quiet hours, deduplication, replay, and escalation
- Alerts cite immutable evidence and never resolve from missing telemetry

## M6 — External Agent & Evidence API

- Read-only, versioned evidence API for customer-managed AI or automation
- Service identities, resource/field scopes, quotas, redaction, and audit
- Incident/evidence retrieval plus replayable alert event delivery
- No RAG, model hosting, prompt orchestration, or database remediation in
  Blackbear

M6 is the external/GA release gate. A production-support or GA release
candidate is cut only after the acceptance criteria of M1 through M6 pass. An
earlier numbered Preview may package a completed vertical slice for evaluation
only when its release notes name the included milestones, pass that slice's
release workflow, and explicitly exclude production support and unfinished
milestones. The external AI remains customer-owned; Blackbear owns authorized,
bounded, provenance-rich evidence.
