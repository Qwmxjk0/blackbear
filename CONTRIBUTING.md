# Contributing to Blackbear

Thank you for helping build open-source database observability. Blackbear is an
early-stage project maintained by a small team. Open an issue or discussion
before starting a substantial connector, storage, API, UI, or architecture
change so effort is not duplicated.

## Development

Use stable Rust 1.85 or newer and Node.js 24 or newer. Before submitting a change,
run:

```bash
./scripts/test/quality-gate.sh
```

The local gate does not run ignored real-database tests. Read
[Testing Blackbear](docs/testing.md) to select the PostgreSQL or SQL Server
matrix, local stack smoke test, and live acceptance checks required by the
change. Pull requests must state exactly which layers passed and which were not
run.

Tests and fixtures must use synthetic data. Never submit production query text,
execution plans, credentials, hostnames, customer evidence, or database dumps.
Read the [repository publication policy](docs/repository-publication-policy.md).

## License and Developer Certificate of Origin

Contributions are provided under `AGPL-3.0-only`, the repository license. Every
commit must include a Developer Certificate of Origin sign-off:

```bash
git commit -s
```

The sign-off certifies that you have the right to submit the contribution under
the project's license. Read [Developer Certificate of Origin 1.1](https://developercertificate.org/)
before contributing. Do not submit employer-owned work without authorization.

## Pull Requests

- Keep one logical change per pull request.
- Explain behavior, operational impact, and how the change was tested.
- Name the test layers and database versions that were run; do not describe an
  ignored or unrun matrix as passing.
- Document connector permissions, collection overhead, capability gaps, and
  failure behavior.
- Update user and operations documentation when behavior changes.
- Preserve unrelated work and avoid committing generated artifacts.
- Follow the [Code of Conduct](CODE_OF_CONDUCT.md).

Acceptance is best effort and does not imply a release or support commitment.
