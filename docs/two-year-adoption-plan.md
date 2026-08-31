# Two-Year Adoption Plan

> [!NOTE]
> Commercial fleet milestones are hypotheses and must not drive near-term
> implementation. The current order is useful OSS, easy installation, real
> connectors, adoption, sponsored work, and only then commercial validation.

## Objective

The first two years optimize for trust, repeated use, and learning from real DBA,
data engineering, and data science environments. The target is not to claim 20
connectors quickly. It is to make PostgreSQL, Microsoft SQL Server, and Oracle
useful and safe enough that operators keep Blackbear installed.

Every period must deliver something installable. Architecture work that does not
improve a user workflow, compatibility result, or operational guarantee remains
time-boxed.

The first 8–10 weeks follow the PostgreSQL slice in the narrower
[Community MVP scope](mvp-scope.md), with SQL Server Preview targeted around weeks
12–14 for [internal dogfooding](internal-dogfood-plan.md). This plan must not be
interpreted as a reason to finish Hub, multi-platform production packaging, or
Oracle before publishing useful software.

## Months 0–3: Community MVP and a Credible Foundation

Product:

- Publish the product model, telemetry schema, threat model, and architecture
  decisions.
- Create the Rust modular-monolith workspace and the Community web shell.
- Deliver a seeded demo mode showing the intended QAN investigation without a
  live database.
- Establish repeatable releases, migrations, diagnostics, and anonymous opt-in
  usage reporting that never sends SQL text or identifiers.
- Publish the agentless PostgreSQL v0.1 vertical slice by the end of the MVP
  release buffer when its security and data-integrity gates pass.
- Begin SQL Server connector validation after the common vertical path stabilizes
  and dogfood it internally before its public Preview.

Adoption:

- Make the README, screenshots, five-minute demo, and design discussions useful
  before the first production connector exists.
- Invite DBA reviewers to validate permissions, evidence, and terminology.
- Publish decisions and rejected alternatives so contributors can engage without
  reverse engineering the architecture.

Exit evidence:

- New contributors can build and run demo mode from documented steps.
- UI and API contracts support one complete synthetic investigation.
- The project has a public compatibility-test format and security reporting path.

## Months 4–6: PostgreSQL Beta and SQL Server Preview

Product:

- Ship agentless PostgreSQL inventory and QAN with bounded collection.
- Deliver database-scoped local ACL, redaction controls, retention, export, and
  upgrade-safe storage migrations.
- Provide one-command Community installation, `blackbear doctor`, and a generated
  least-privilege collector role.
- Publish SQL Server capability discovery and QAN after its internal compatibility,
  authorization, and overhead gates pass.

Adoption:

- Work closely with 3–5 design partners rather than maximizing download count.
- Publish collection overhead and supported-version results.
- Turn every repeated support question into diagnostics or documentation.

Exit evidence:

- Median time to first useful QAN view is below 15 minutes.
- At least two external environments keep the product running weekly.
- An upgrade and restore succeeds with retained telemetry.

## Months 7–9: PostgreSQL DPA and SQL Server Beta

Product:

- Add wait analysis, blocking, plan changes, and relationship mapping for
  PostgreSQL.
- Expand agentless Microsoft SQL Server from QAN Preview into waits, blocking,
  plan changes, and availability-group-aware evidence while continuing native
  TDS authentication, TLS, and Query Store qualification. Evaluate ODBC only
  for enterprise identity modes not covered by the native path.
- Stabilize the connector capability contract from two real engines.

Adoption:

- Publish a monthly compatibility report and predictable release notes.
- Provide sanitized evidence bundles that users can attach to issues.
- Maintain a public list of known gaps instead of presenting partial support as
  complete support.

Exit evidence:

- A user can investigate a PostgreSQL regression without leaving Blackbear.
- SQL Server collection passes the published overhead and privilege budgets.
- External weekly-active installations grow without increasing support time per
  installation.

## Months 10–12: Tier 1 Beta

Product:

- Bring SQL Server QAN/DPA to the common Tier 1 workflow.
- Add Oracle in license-safe mode, with explicit capability and pack-use status.
- Deliver table-level lineage across all three engines and show unsupported cases
  honestly.
- Validate ClickHouse versus an optional VictoriaLogs raw-log path using the same
  evidence corpus.

Adoption:

- Recruit Oracle and SQL Server DBAs to review operational safety before broad
  promotion.
- Offer connector sponsorship and compatibility testing without selling feature
  promises that are not implemented.
- Create stable sample environments and short investigation walkthroughs.

Exit evidence:

- PostgreSQL, SQL Server, and Oracle pass one published baseline workflow.
- Each connector exposes privileges, overhead, freshness, and limitations in the
  product UI.
- Community retention and export behavior are trusted and documented.

## Months 13–15: Resilient Collection

Product:

- Preview the Satellite Node with outbound mTLS, local buffering, enrollment,
  rotation, and revocation.
- Add disconnected-state UX, evidence freshness, and ownership transfer between
  Nodes.
- Harden backup, restore, disk pressure, rate limits, and support bundles.

Adoption:

- Test segmented-network deployments with a small group of operators.
- Publish deployment decision guides for agentless, Satellite, and hybrid modes.
- Track activation, retained weekly use, successful upgrades, and investigation
  completion—not raw download totals.

Exit evidence:

- A Satellite survives a 24-hour Hub outage within its configured disk budget.
- Agentless and Satellite modes return equivalent normalized evidence.
- Install and upgrade failure causes are visible through diagnostics.

## Months 16–18: Enterprise Hub Preview

Product:

- Deliver one identity domain, groups, global database-scoped ACL, fleet inventory,
  central audit, and cross-Node investigation.
- Add offline-verifiable entitlements and safe downgrade behavior.
- Preview the full AI Integration API while keeping orchestration customer-owned.

Adoption and business:

- Offer supported design-partner agreements to organizations already obtaining
  value from Community.
- Sell central governance, reliability, and support—not removal of artificial
  local limitations.
- Measure whether global ACL and fleet workflows reduce real operational work.

Exit evidence:

- At least one design partner operates multiple Nodes through one Hub.
- ACL isolation is proven with adversarial integration tests.
- A Community Node remains fully usable if a Hub license expires or disconnects.

## Months 19–21: Production Hardening

Product:

- Complete Tier 1 performance, failover, upgrade, downgrade, backup, restore, and
  disaster-recovery qualification.
- Add HA only at measured failure boundaries.
- Freeze the first supported API and telemetry schema compatibility window.
- Begin the next connector only if Tier 1 support load and reliability are under
  control.

Adoption:

- Publish security, performance, and compatibility results.
- Maintain an LTS candidate and a clear support policy.
- Improve onboarding from observed abandonment points.

Exit evidence:

- Reference installations survive restart, partial network failure, and storage
  pressure tests.
- Upgrade success and weekly retention meet published targets for two releases.
- Maintainers can support the active fleet without pausing core development.

## Months 22–24: Tier 1 GA and Repeatable Growth

Product:

- Release Tier 1 Community GA and Enterprise Hub GA only when the operational
  gates pass.
- Publish a stable connector SDK and compatibility contract.
- Select the fourth connector using observed demand, contributors, and support
  economics rather than the original list order alone.

Adoption and business:

- Convert design partners who need Hub governance, extended retention, LTS, or
  enterprise support into paying customers.
- Keep Community calls to action respectful: sponsor, contribute a compatibility
  result, write a connector, or purchase supported operation.
- Build a repeatable path from demo, to one agentless Node, to retained use, to a
  multi-Node Hub purchase.

Exit evidence:

- Tier 1 support claims are backed by automated compatibility results.
- The project has retained external users, not only release downloads.
- At least one paid use case is clearly attributable to central governance or
  support value.
- The team knows which database and workflow to build next from evidence.

## Metrics That Matter

| Stage | Primary measure |
| --- | --- |
| Discover | Demo completion and documentation-to-install conversion |
| Activate | Time to first useful QAN investigation |
| Retain | Weekly active installations and successful upgrades |
| Trust | Collection overhead, incident rate, and restore success |
| Expand | Databases and Nodes actively managed per organization |
| Convert | Organizations buying Hub governance, retention, LTS, or support |
| Sustain | Maintainer support hours per active installation |

Anonymous product telemetry is opt-in. Public aggregate metrics must never expose
SQL text, schema names, hostnames, users, database names, or customer identity.
Self-hosted customers can disable it completely.
