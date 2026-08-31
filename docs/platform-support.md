# Platform Support Strategy

> [!NOTE]
> Edition labels in the platform matrix are historical planning language. The
> current strategy is one public open-source product; Kubernetes and HA are
> prioritized by technical readiness and user demand, not a paid feature gate.

## Support Vocabulary

Blackbear distinguishes four states:

- **GA:** release artifacts, native CI, connector matrix, upgrade tests, and
  production support
- **Preview:** release artifacts and smoke tests, but not yet a production support
  commitment
- **Development:** maintainers can build and run demo/tests; packaging may change
- **Unsupported:** no release or compatibility claim

A Rust target compiling successfully is not sufficient for GA. Vendor client
libraries, ClickHouse packaging, filesystem semantics, TLS stores, service
management, upgrades, and Tier 1 connectors must pass together.

## Proposed Two-Year Matrix

| Platform | Node / Satellite | Full local Community stack | Enterprise Hub | Target state |
| --- | --- | --- | --- | --- |
| Linux x86_64 | Native | Native or Docker Compose | Native/OCI/Kubernetes | First production GA |
| Linux ARM64 | Native | Multi-arch Compose | OCI/Kubernetes | Preview first; promote after full matrix |
| macOS Apple Silicon | Native developer build | Docker Compose or external ClickHouse | Development only | First-class development and evaluation |
| macOS Intel | Native developer build | Docker Compose or external ClickHouse | Development only | Best effort while upstream dependencies remain available |
| Windows x86_64 | Native Node preview | Docker Desktop/WSL2 recommended | Preview later | Evaluation first; native production after demand and tests |
| Windows ARM64 | CLI/core build only initially | Docker/WSL path where available | Unsupported initially | Do not claim Tier 1 connector parity |
| Kubernetes Linux x86_64 | OCI Node/Satellite | External or managed ClickHouse preferred | Helm | Enterprise GA after Phase 3 gates |
| Kubernetes Linux ARM64 | Multi-arch OCI | External ClickHouse | Helm | Preview until connector and storage matrix passes |

The browser console supports current evergreen desktop browsers independently of
the server operating system.

## Why Linux Is the Production Baseline

Linux x86_64 has the clearest combined support path for Rust, ClickHouse, TDS,
Oracle Instant Client, containers, service supervision, and Kubernetes. Blackbear
can still offer an excellent Apple Silicon and Windows evaluation experience
without claiming that a laptop topology is the production reference architecture.

ClickHouse provides additional macOS Apple Silicon and Linux ARM64 builds, but its
formal self-managed support level differs from Linux x86_64. Blackbear must own
and publish the limitations of any platform it promotes beyond upstream's full
support list.

## Connector Packaging

| Connector | Portable part | Platform dependency |
| --- | --- | --- |
| PostgreSQL | Native Rust async client | TLS roots and platform networking |
| SQL Server | Native Rust TDS adapter | TLS roots and platform networking |
| Oracle | Rust/ODPI-C adapter | Oracle Instant Client and its distribution terms |

The current SQL Server connector uses native Rust TDS and does not require an
ODBC driver or driver manager. Oracle publishes Instant Client packages for Linux x86_64, Linux
ARM64, Windows x64, macOS Intel, and macOS ARM64. Availability alone does not make
the combination supported; every Blackbear release pins and tests an explicit
matrix.

Oracle is packaged as an opt-in image variant or uses an operator-mounted client
installation until redistribution terms and image scanning are documented. A
base Blackbear image must start without Oracle client libraries.

## Docker

- Publish Blackbear images for `linux/amd64` and `linux/arm64` from one release.
- Pin base images and external service versions; never use `latest` in supported
  deployment manifests.
- Generate an SBOM, provenance, vulnerability report, and signature per image.
- Run Compose tests on native Linux plus Docker Desktop on Apple Silicon and
  Windows.
- Treat Docker on macOS and Windows as a Linux virtualized deployment, not as a
  native production guarantee.
- Keep persistent volumes and upgrade/restore procedures platform-aware.

## Kubernetes

Kubernetes is an Enterprise deployment target, not a development prerequisite.
The initial Helm package deploys Blackbear Node and Hub while allowing an external
PostgreSQL, ClickHouse, and object store. Bundling stateful databases is convenient
for evaluation; production documentation should prefer an operator or a customer-
managed service with explicit backup ownership.

Requirements before Kubernetes GA:

- Resource requests, limits, disruption budgets, probes, and graceful shutdown
- Restricted security context, read-only root filesystem where drivers permit,
  and no privileged container
- NetworkPolicy examples for database, Hub, storage, identity, and DNS routes
- Secret-store integration and certificate rotation
- Rolling upgrade and schema compatibility tests
- Multi-zone failure and persistent-volume recovery tests
- Air-gapped OCI and Helm bundle

Blackbear should consume the official ClickHouse operator when a customer chooses
in-cluster ClickHouse rather than building a Blackbear-specific database operator.

## Release and CI Matrix

Every merge runs portable unit tests on Linux, macOS Apple Silicon, and Windows
x86_64. Release candidates add:

- Native connector smoke tests for each claimed platform
- Multi-architecture OCI build and startup tests
- Compose install, upgrade, backup, restore, and uninstall tests
- Kubernetes install and rolling-upgrade tests on Linux x86_64
- Dependency presence/absence tests for native connector TLS and Oracle Instant Client
- A generated compatibility manifest embedded in the binary and visible in the
  UI

Cross-compilation may build artifacts, but only native runners qualify them for a
support state.

## Promotion Rules

A platform moves from Preview to GA only after two consecutive release candidates
pass the connector, storage, upgrade, soak, and security matrix. A platform may be
downgraded in a future major release if an upstream vendor stops publishing a
required dependency; the notice period and export path must be documented.
