# Repository Publication Policy

## Purpose

The Blackbear repository is intended to become a public open-source repository.
Source code should be safe to clone, inspect, build, and redistribute under the
license that is eventually selected. A public repository is not a secret store,
a telemetry archive, or a place for customer-specific implementation material.

Blackbear currently uses one public repository. Do not create a private
Enterprise repository or entitlement system until real users establish a clear
commercial requirement. General reliability, collector resource controls,
database connectors, security fixes, backup/export, alerting, and a practical HA
reference architecture belong in the open-source product.

## Files That Belong in the Public Repository

- Rust, web, migration, connector, API, and test source
- `Cargo.lock` and `package-lock.json` for reproducible application builds
- Dockerfiles, Compose definitions, Kubernetes examples, and operations scripts
- Sanitized examples such as `.env.example` and
  `config/blackbear.example.toml`
- Product, architecture, security, operating, and contribution documentation
- Brand assets owned by the project and dependencies whose redistribution terms
  have been verified
- Synthetic or explicitly anonymized test fixtures that cannot be traced back to
  a person, company, host, query, or production database

## Files That Must Never Be Pushed

- `.env`, real configuration files, passwords, API tokens, session cookies,
  private keys, certificates containing private keys, or secret-manager exports
- SQLite/ClickHouse data, outbox batches, logs, backups, exports, heap dumps,
  support bundles, packet captures, or database dumps
- Real query text, execution plans, schema names, hostnames, IP addresses,
  usernames, customer identifiers, incident evidence, or screenshots containing
  private operational data
- Customer contracts, pricing negotiations, invoices, contact lists, private
  roadmaps, vulnerability reports, or support conversations
- Third-party code, fonts, icons, dashboards, or datasets unless redistribution
  rights are understood and attribution/license requirements are satisfied
- Future commercially licensed source. If demand later justifies such code, keep
  it in a separately licensed private repository with a one-way dependency on
  public interfaces.

Deleting a secret in a later commit is not sufficient because it remains in Git
history and may already have been copied. If a secret is pushed, revoke or rotate
it first, then remove it from history using a reviewed incident procedure.

## Sanitization Rules

Examples use reserved or clearly fictional values. Credentials are empty or
referenced by name, never embedded. Test SQL must be synthetic and have literals
redacted. Screenshots must use demo data and be checked for browser profiles,
URLs, tokens, usernames, and notifications before publication.

New connection and monitor rows store only a non-secret sealed marker. Separate
versioned envelope tables hold authenticated-encrypted credential material in
the local control store; plaintext, key files, ciphertext, and key IDs must
never appear in fixtures or API captures. Legacy `env:` references can still
reveal internal naming, so customer-specific references are not fixtures.

## Before Every Push

1. Review the exact staged file list with `git diff --cached --name-status`.
2. Review staged content with `git diff --cached`.
3. Confirm local state is ignored with `git status --ignored --short` when adding
   a new tool, storage path, or generated artifact.
4. Run formatting, lint, tests, and the web build documented in the README.
5. Run a secret scanner in CI and locally before release. Treat a finding as a
   security event until reviewed; do not merely suppress it.
6. Verify licenses and attribution for every newly added dependency or asset.

## Public Launch Blockers

The repository now publishes its license, contribution, security, conduct, and
trademark policies. Before the first public release, dependency and asset license
inventory, source-offer behavior for release builds, and the private security
reporting channel must be exercised end to end.
