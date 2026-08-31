# Deployment Modes

> [!NOTE]
> Satellite and fleet-control sections describe possible future topology, not a
> committed Enterprise product. The current supported direction is one public
> open-source Node with Docker first and practical HA guidance developed openly.

## Goal

Blackbear must be easy to try without installing software on every database host,
while still working in segmented networks where a central server cannot connect
to production databases. Both paths use the same connector SDK, telemetry model,
ACL model, and product API.

The word **Node** means the Blackbear data-plane process. A Node may run centrally
or near a database. **Enterprise Hub** means the optional central control plane.
Blackbear does not require code injection or a library inside an application.

## Mode A: Agentless

```text
Browser
   │
   ▼
Blackbear Node ── read-only database protocol ──► Databases
   │
   ├── SQLite control state
   └── ClickHouse telemetry
```

This is the default Community quick start. The operator runs Blackbear on one
server and supplies network routes and least-privilege database credentials. No
binary is installed on the database host.

Best for:

- Evaluation, laboratories, and small environments
- Databases reachable from one monitoring network
- Teams that cannot install software on managed database hosts
- Managed database services where host access does not exist

Limitations:

- The Node must be able to reach every database endpoint
- Database credentials exist at the central Node
- Network interruptions create a collection gap unless the database retains the
  source statistics long enough for the connector to recover them
- Host-only signals are unavailable unless another integration exports them

## Mode B: Satellite Node

```text
Databases ◄── read-only protocol ── Satellite Node
                                      │
                                      │ outbound mTLS stream
                                      ▼
                                Enterprise Hub
                                      │
                               central API and UI
```

A Satellite Node is the same Rust data-plane implementation deployed near one or
more databases. It initiates an outbound mutually authenticated connection to the
Hub and keeps a bounded disk-backed outbox during disconnection. The Hub does not
need an inbound route to the database network.

Best for:

- Segmented networks, private subnets, branches, and multiple data centers
- Credentials that must remain inside one security zone
- Environments that require local buffering during WAN outages
- Large fleets that need collection failure isolation

The Satellite is not a second product. It reuses the connector, scheduler,
normalization, redaction, and outbox crates. In satellite mode it does not run a
separate user directory or expose the full product UI.

## Mode C: Hybrid Fleet

One Hub may manage central agentless Nodes and remote Satellites at the same time.
Each database deployment has exactly one active collection owner. A lease and
stable observation identifiers prevent two Nodes from collecting and charging
the same target accidentally. High availability transfers ownership only after
the previous lease expires.

This is the expected Enterprise topology:

```text
                         Enterprise Hub
                    identity / ACL / fleet UI
                         ▲           ▲
                         │           │
              outbound mTLS     outbound mTLS
                         │           │
                 Central Node    Satellite Nodes
                    │                 │
              reachable DBs       isolated DBs
```

## What Is Not Required

Blackbear v1 does not require:

- An agent on every database host
- A sidecar for every database process
- Kernel modules, eBPF, query interception, or application instrumentation
- An inbound management port on a Satellite
- Kubernetes for Community

An optional host-signal collector may be added later, but QAN and DPA must remain
useful using database-native telemetry alone. Host collection is an enrichment,
not a prerequisite.

## Packaging

Use one signed Rust release with explicit runtime roles:

```text
blackbear node run
blackbear satellite enroll
blackbear satellite run
blackbear hub run
blackbear doctor
```

Community packaging:

- Docker Compose for `blackbear node` and ClickHouse
- Standalone Linux package after the container path is reliable
- Configuration validation and a generated least-privilege privilege report

Enterprise packaging:

- The same Node artifact and connector behavior
- Helm packages for Hub and Node
- System packages for Satellite deployment outside Kubernetes
- Offline enrollment and air-gapped release bundles before Enterprise GA

## Enrollment and Security

- Enrollment uses a short-lived, single-use token that becomes a Node identity.
- Every Node receives a rotatable certificate and a stable fleet identifier.
- The outbound stream carries policy, jobs, capability reports, and evidence with
  explicit deadlines and sequence identifiers.
- Secrets remain local by default; the Hub stores references or centrally managed
  encrypted secrets only when an administrator selects that mode.
- Database-scoped ACL is enforced at the Hub API and again when a Node constructs
  a local evidence query.
- A Satellite exposes only loopback health and diagnostics unless explicitly
  configured otherwise.
- Removal revokes the Node certificate without deleting locally retained evidence;
  retention and export rules remain explicit.

## Edition Boundary

| Capability | Community | Enterprise Hub |
| --- | --- | --- |
| Central agentless Node | Yes | Yes |
| Independent Nodes on unlimited hosts | Yes | Yes |
| Local users and database ACL | Yes | Yes |
| Satellite outbound enrollment | No | Yes |
| One identity and ACL across Nodes | No | Yes |
| Fleet-wide search and dashboards | No | Yes |
| Central policy, audit, and certificate lifecycle | No | Yes |

Community users may operate multiple independent Nodes without restriction. The
paid value is coordinated operation, not preventing installation.

## Acceptance Criteria

- Agentless time to first useful QAN view is below 15 minutes on a documented
  supported environment.
- A Satellite needs no inbound firewall rule and continues bounded collection
  through a 24-hour Hub outage.
- Re-enrollment, certificate rotation, upgrade, downgrade, and uninstall are
  documented and tested.
- Moving a database between Nodes does not duplicate, lose, or expose telemetry.
- Agentless and Satellite collection produce the same normalized API response for
  the same database capability set.
