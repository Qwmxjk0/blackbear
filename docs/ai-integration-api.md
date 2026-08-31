# AI Integration API

> [!NOTE]
> Fleet and commercial API sections in this document are future design options,
> not committed editions. The current product is one public open-source
> repository; local evidence APIs should be useful without an entitlement.

## Status

This document proposes the API boundary for connecting customer-managed AI and
automation to Blackbear. It does not select, host, endorse, or require a model
provider, and it does not make Blackbear responsible for model output.

## Objective

Blackbear should be the trusted, deterministic database evidence source. The
customer should own the AI system that consumes that evidence.

```text
Customer AI Orchestrator
        ├── Customer-selected model and prompt system
        └── Blackbear AI Integration API
                    │
                    ▼
          Identity + Database ACL
                    │
                    ▼
       QAN / DPA Evidence Services
                    │
                    ▼
             Authorized Nodes
```

Blackbear does not receive the customer's model credential, route model traffic,
manage prompts, select a provider, or pay model inference costs. The customer can
use an external service, private endpoint, local model, rules engine, notebook,
workflow platform, or custom agent without changing the Blackbear API.

## Responsibility Boundary

Blackbear is responsible for:

- Correct, fresh, versioned QAN and DPA evidence
- Authentication and database-scoped authorization
- Redaction and field-level response policy
- Deterministic read-only tools
- Evidence identity, source, freshness, and capability metadata
- API rate policy, audit events, compatibility, and support at the licensed tier

The customer is responsible for:

- Model and provider selection
- Prompts, agents, memory, retrieval, and orchestration
- Model credentials, networking, data residency, and provider contracts
- Token or inference cost and budgets
- Validation and use of AI-generated conclusions
- Approval and execution of any database change

The API returns evidence, not a claim that a model will diagnose an incident
correctly.

## Edition Boundary

### Community API — Free Preview Surface

The Community API is real and useful rather than a mock trial. It is local to one
Node, read-only, redacted by default, and constrained to the Community retention
window.

Proposed route groups:

```text
GET /api/v1/capabilities
GET /api/v1/inventory/databases
GET /api/v1/health/snapshot
GET /api/v1/qan/top-queries
GET /api/v1/qan/queries/{fingerprint}
GET /api/v1/qan/queries/{fingerprint}/relationships
GET /api/v1/dpa/waits/summary
```

Community responses include enough structured evidence to build a proof of
concept, test a local model, or validate an automation workflow. Query text and
sensitive dimensions remain subject to local ACL and redaction.

Community does not include:

- Cross-Node or fleet queries
- Bulk historical extraction
- Live event streams
- Complete incident evidence packages
- Full plan history and structured plan diff
- Blocking-chain history and cross-signal timelines
- Enterprise retention windows or support guarantees

### Enterprise Hub Pro API — Full Surface

Pro extends the same schemas and authorization model:

- Fleet-wide inventory and capability discovery
- Cross-Node QAN and DPA queries
- Full authorized history within paid retention policy
- Incident evidence packages with stable observation references
- Query regression and plan-change timelines
- Fleet lineage and schema-change impact evidence
- Blocking chains, deadlock evidence, and wait breakdowns
- Resource, configuration, schema, and deployment correlation
- Bulk and asynchronous evidence jobs
- Server-sent event or webhook delivery for alerts and incident changes
- Organization-wide service identities, scopes, quotas, and audit
- Compatibility commitments and supported SDKs

Community clients should be able to move to Pro without rewriting their existing
route integrations. Pro adds scopes and route groups; it does not redefine the
meaning of Community response fields.

## Evidence Envelope

Every response intended for automation includes:

```text
schema_version
request_id
tenant_id
authorized_scope
source_nodes
database_engine
database_resource_id
observed_at
freshness
capability_state
redaction_state
evidence[]
warnings[]
next_page
```

Evidence items have stable identifiers so a customer's orchestration can cite
the exact observation used in an answer. A missing capability is represented as
`restricted`, `unavailable`, `stale`, or `unsupported`; it is never converted to
zero or healthy.

## Authentication and Authorization

- Human experimentation may use a short-lived personal token.
- Production integrations use a service identity rather than a shared human
  password.
- Tokens carry organization and action scopes but do not embed a permanent list
  of database grants.
- The server resolves current database ACL on every request and background job.
- Raw query text, samples, plans, object names, exports, and sensitive dimensions
  use separate field permissions.
- Pagination, aggregation, caches, errors, counts, and timing must not reveal
  unauthorized database existence.
- Tokens and database credentials never appear in response bodies, URLs, logs,
  or support bundles.

Enterprise Hub applies global identity and ACL before federating a request to
Nodes. Nodes validate the Hub identity and policy context rather than accepting a
client-supplied database scope.

## Read-Only Semantics

The AI Integration API is read-only. It does not:

- Execute SQL supplied by a client or model
- Force or change an execution plan
- Create or drop an index
- Kill a session or transaction
- Change database configuration
- Grant database privileges
- Enable a database extension, Query Store, or licensed management pack

Future remediation must use a separate action API with explicit preview,
approval, risk, rollback, and audit semantics. Read-only integration credentials
must never become valid for that action API automatically.

## Redaction and Untrusted Content

Query text, plans, database logs, object names, application names, and client
metadata can contain secrets or instructions aimed at an AI system. Blackbear
labels them as untrusted evidence and applies configured redaction, but the
customer's orchestrator remains responsible for prompt-injection defenses.

The API should offer structured fields instead of requiring an agent to parse a
prebuilt natural-language prompt. Blackbear may provide optional rendering
examples, but does not combine system prompts with raw database content.

## Performance and Rate Policy

- Bounded page sizes, time ranges, dimensions, and concurrent requests
- Asynchronous jobs for large evidence packages
- Cursor-based pagination with stable snapshot semantics where practical
- Cancellation, timeout, backpressure, and retry guidance
- Per-service-identity and per-tenant quotas
- Request cost estimates for expensive Pro queries
- Idempotency identifiers for job creation and webhook delivery
- No API query may bypass Node collection-overhead safeguards

Community limits protect a local Node from accidental overload. Pro limits
protect fleet reliability and are capacity controls, not a substitute for the
edition entitlement.

## Event Delivery

Pro may expose read-only event streams for:

- Alert opened, updated, acknowledged, and resolved
- Query regression detected
- Plan changed
- Blocking chain or deadlock observed
- Database capability or collector health changed
- Configuration or deployment change observed

Events contain references and summaries; clients retrieve full evidence through
authorized APIs. Delivery supports replay position, deduplication, bounded
retention, and explicit recovery after disconnect.

## SDK and Documentation

The wire contract should be described through OpenAPI and JSON Schema. Generated
or hand-maintained SDKs must remain thin clients so any language can call the API
without depending on a Blackbear AI framework.

Documentation should include:

- Community curl and local-agent examples
- Service identity and scope setup
- Redaction-aware response handling
- Building an evidence-citing prompt in customer code
- Tool-calling examples without a provider-specific dependency
- Local and air-gapped orchestration examples
- Pagination, retry, stream recovery, and audit guidance
- Clear Community versus Pro route and support labels

Reference integrations demonstrate the API but are not positioned as a supported
Blackbear orchestration product.

## Commercial Model

- Community API routes are free, local, and covered by Community support terms.
- Full fleet evidence and event APIs require Enterprise Hub Pro.
- Customers may connect any model, workflow, or agent to the API without a
  per-provider charge from Blackbear.
- Customers contract with and pay their AI provider directly.
- Pro pricing remains based primarily on database deployments managed by the Hub,
  not tokens, prompts, models, or human API users.
- Optional professional services may help customers design orchestration,
  evaluation, security, and incident workflows.

## Release Gate

Before Community preview:

- Stable versioning and error model
- Database ACL and field-permission tests
- Redaction and secret-leak tests
- Query-cost and rate-limit tests
- Examples against all Tier 1 engines
- No write path or database credential exposure

Before Pro general availability:

- Cross-Node authorization and tenant-isolation tests
- History, pagination, bulk-job, and event-replay tests
- Schema compatibility and deprecation policy
- Incident evidence packages for all Tier 1 engines
- Audit, quota, downgrade, and entitlement tests
- Supported SDK and operational runbooks

## Delivery Sequence

1. Define the evidence envelope, versioning, errors, and capability states.
2. Implement Community capability, inventory, health, top-query, query-profile,
   and wait-summary routes.
3. Publish OpenAPI, JSON Schema, curl examples, and one thin reference client.
4. Add Pro service identities, fleet federation, and full historical evidence.
5. Add incident packages, bulk jobs, and event streams.
6. Validate Tier 1 parity, isolation, redaction, performance, and compatibility.
