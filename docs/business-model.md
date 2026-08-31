# Blackbear Business Model

## Status

This document describes the current sustainability direction. It is not a price
list, license grant, service-level agreement, or promise of a future product.

## Model in One Sentence

Blackbear is free to self-host; organizations pay for engineering help,
prioritization, customization, sponsored development, or eventually managed
operation when there is enough demand to support it.

## Product First

The immediate objective is adoption and technical credibility, not maximum
monetization. Blackbear should be valuable to a DBA without purchasing a license:

- Monitor a generous or unlimited number of database deployments
- Use real PostgreSQL, MySQL, and Microsoft SQL Server collectors as they mature
- Investigate queries, waits, locks, health, workload, and resources
- Configure alerting, backup, restore, export, resource limits, and HA
- Operate entirely inside the user's environment
- Use public APIs and basic explainable anomaly/regression detection

Do not intentionally weaken the free version to create support demand.

## Initial Revenue

| Offering | Example work | Commercial shape |
| --- | --- | --- |
| Custom development | Collector, dashboard, alert, authentication, Kubernetes, analysis feature | Fixed scope or engineering hours |
| Sponsored feature | Several users fund a reusable roadmap item | Funding target with explicit IP/publication terms |
| Installation and implementation | Production setup, HA, onboarding, migration, tuning | Project package |
| Developer support | Configuration, troubleshooting, upgrades, issue prioritization | Bounded monthly hours, best effort |
| Training and review | DBA/SRE workshops, security and architecture review | Session or project |

Support plans must state hours, scope, and exclusions. With one maintainer,
Blackbear must not advertise unlimited help, 24/7 coverage, guaranteed recovery,
or response-time SLAs.

Reusable sponsored work should normally strengthen the public project when the
contract, confidentiality requirements, and third-party rights allow it.

## Pricing Principles

- Keep deployment affordable compared with per-database enterprise monitoring.
- Do not treat developer time as free simply because infrastructure is cheap.
- Prefer fixed-scope packages or prepaid engineering capacity over unlimited
  support.
- Do not charge per human user in a way that discourages correct access control.
- Do not charge per replica in a way that discourages database HA.
- Do not use unpredictable ingested-byte billing as the primary early metric.
- Publish prices only after measuring delivery and support effort.

## Possible Future Revenue

After meaningful adoption, recurring revenue may come from:

- A managed Blackbear service for users who do not want to operate it
- Centralized fleet operations, policy, and compliance automation
- Certified database/version combinations and maintained LTS builds
- Contracted support with staffed escalation paths
- Private integrations whose licensing or maintenance cannot fit the public
  project

These options require real demand, clear repository/license boundaries, and
enough revenue to cover security, backups, HA, on-call work, and compatibility
testing. They should not be built merely because they sound enterprise.

## Guardrails

- Never weaken security, backup, export, or collector safety to create a paid tier.
- Never prevent users from reading or exporting their own telemetry.
- Never require hidden product telemetry or a call-home for self-hosted use.
- Never place customer data, secrets, contracts, or commercial source in the
  public repository.
- Never promise support capacity that the project does not have.
- Label experimental, community-tested, certified, and supported behavior
  accurately.

## Validation Metrics

Product health matters before revenue:

- Time from clone to first useful database dashboard
- Successful database connections and active installations
- Collector overhead, missed collections, and upgrade success
- Issues resolved through documentation without maintainer intervention
- Connector contributions and compatibility reports
- Repeated requests for the same sponsored or managed capability
- Paid work completed within its estimated engineering capacity

Self-hosted usage reporting must be opt-in and privacy-preserving.

## Near-Term Actions

1. Complete the MVP and first real collectors.
2. Make Docker installation, backup, recovery, and resource profiles reliable.
3. Publish licensing, contribution, security, and trademark policies.
4. Invite design partners without promising an SLA.
5. Offer narrowly scoped installation and sponsored-development work.
6. Reassess recurring products only after repeated demand is visible.
