# Blackbear Edition Strategy

## Current Decision

Blackbear is currently one public, self-hosted open-source product. There is no
Enterprise edition, private product repository, license entitlement, database
count limit, feature expiration, or mandatory call-home.

This decision reflects the current stage of the project: one maintainer must
first make Blackbear technically useful, easy to install, safe to operate, and
credible to database engineers. Commercial packaging must follow demonstrated
demand rather than lead the architecture.

The public implementation uses `AGPL-3.0-only`. This document describes product
policy and does not create a support commitment.

## Open-Source Commitments

The public product should include the capabilities needed to run a useful
database observability deployment:

- Database collectors and the connector SDK
- Query, wait, lock, session, resource, and health monitoring
- Collector CPU, memory, connection, payload, and queue limits
- Authentication, encrypted credential vaults, legacy secret references,
  redaction, and practical access control
- Alerting, backup, restore, export, upgrades, and diagnostics
- A single-node deployment and a documented HA reference architecture
- Useful APIs, dashboards, and basic explainable anomaly/regression detection
- Docker deployment and optional Kubernetes packaging

These are not premium gates. General reliability and security fixes always
return to the public repository.

Blackbear must remain locally useful without an internet connection. Users own
their telemetry and can read and export it. The project should not use retention,
security, or database count restrictions to manufacture a commercial problem.

## Initial Paid Work

The initial commercial offering is human engineering capacity:

- Installation and production configuration
- HA design, implementation, and recovery exercises
- Custom database collectors, dashboards, alert rules, and integrations
- Authentication and Kubernetes integration
- Performance investigations, training, and migration assistance
- Sponsored roadmap work that may return to open source when contracts and
  third-party rights permit
- Bounded best-effort developer support without an implied 24/7 SLA

Customers pay for expertise, prioritization, customization, and implementation;
they do not receive an artificially uncrippled binary.

## Repository Decision

Keep one public repository now. Modular crates, stable APIs, and connector
interfaces should allow future extensions, but the project should not implement
entitlement checks or create a second repository speculatively.

If real demand later justifies commercially licensed source, it must live in a
separately licensed private repository and depend one-way on stable public
interfaces:

```text
Possible private product
          │
          ▼
Stable public interfaces
          │
          ▼
Blackbear open-source core
```

Commercial source must never be committed temporarily to public Git history.
Publication and secret-handling rules are defined in
[the repository publication policy](repository-publication-policy.md).

## Conditions for a Future Commercial Product

A private add-on, fleet service, or managed service should be considered only
when all of these are true:

1. Multiple real organizations repeatedly request the same fleet-scale or
   managed capability.
2. The capability is operational coordination or managed infrastructure, not a
   basic security, reliability, connector, or observability requirement.
3. The public extension interface is stable enough to avoid maintaining a fork.
4. Licensing, contributor rights, trademarks, data handling, and downgrade
   behavior have been reviewed explicitly.
5. Revenue can support the engineering and operational burden.
6. Support promises match actual staffing and incident-response capacity.

Possible future offerings include managed Blackbear, centralized fleet policy,
compliance automation, certified/LTS release programs, and contracted support.
They are hypotheses, not roadmap commitments.

## License Policy

The project selected `AGPL-3.0-only` after evaluating:

- OSS adoption and contributor expectations
- Whether a third party can offer Blackbear as a hosted service without
  contributing back
- Contributor copyright, DCO/CLA requirements, and dual-licensing feasibility
- Dependency and asset license compatibility
- Trademark ownership and acceptable project naming

Contributions use Developer Certificate of Origin sign-off and are submitted
under the repository license. Any future licensing change requires an explicit
maintainer and contributor-rights review.

## Delivery Order

1. Finish a useful Community MVP and real database connectors.
2. Make installation, upgrades, backup, and recovery dependable.
3. Publish resource budgets and validate production overhead.
4. Establish project hygiene, license, security reporting, and contribution
   policy.
5. Gain users and collect reproducible product feedback.
6. Fund customization and reusable sponsored development.
7. Improve explainable anomaly detection and root-cause analysis.
8. Revisit commercial packaging only after demand is measurable.
