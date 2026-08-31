# Web Architecture

> [!NOTE]
> The current UI is one public console. References to separate Enterprise
> composition describe a possible future extension only and do not authorize
> private feature branches or entitlement checks in the public application.

## Product Experience

The Blackbear console should feel like an investigation workspace, not a set of
unrelated monitoring charts. A user begins with fleet or database health, moves
to a time window, identifies a workload, and drills into waits, plans, blocking,
relationships, and evidence without losing context.

Initial experience goals:

- Useful first screen with no dashboard configuration
- One global time range, environment, and database scope
- Fast keyboard and command-palette navigation
- Shareable URLs that preserve filters and investigation context
- Dense virtualized tables for query workloads
- Linked charts, timelines, evidence drawers, and compare views
- Light and dark themes using the same semantic design tokens
- Responsive layouts for operations screens, with desktop-first investigation
- Accessibility, timezone clarity, and visible data freshness

## Runtime Shape

Use React and TypeScript, built by Vite into static assets and served by the Rust
API. Production does not require a Node.js server or server-side rendering. The
browser talks only to versioned HTTP/JSON and SSE product APIs.

```text
React feature modules
        │
Generated OpenAPI client + SSE client
        │
Rust API / authorization / query service
```

The browser never decides whether a user is allowed to access data. It may hide
unavailable actions for usability, but every request is authorized by the
backend.

## Maintainable Boundaries

Organize the frontend as a small workspace rather than one application folder:

```text
web/
├── apps/
│   ├── community-console/
│   └── enterprise-console/
├── packages/
│   ├── api-client/
│   ├── design-system/
│   ├── investigation-context/
│   ├── feature-inventory/
│   ├── feature-qan/
│   ├── feature-dpa/
│   ├── feature-lineage/
│   └── test-support/
└── enterprise-packages/       # private distribution, not Community source
    ├── feature-fleet/
    ├── feature-global-policy/
    └── feature-enterprise-audit/
```

The Community and Enterprise consoles share the public shell, design system,
contracts, and core investigation features. Enterprise composition imports
private modules during its own build. Avoid scattering `if pro` branches through
every component.

Backend boundaries follow the same product capabilities:

| Web capability | Backend owner |
| --- | --- |
| Inventory | Inventory API and resource ACL |
| QAN | Workload query service |
| DPA | Evidence and correlation service |
| Lineage | Relationship query service |
| Administration | Identity, connector, retention, and audit APIs |
| Enterprise fleet | Hub federation and global policy APIs |

Each feature package may import the API client, design system, and investigation
context. Features must not import each other through internal files; cross-feature
navigation uses typed routes and stable public exports.

## Frontend Choices

| Concern | Direction |
| --- | --- |
| Build | Vite static production build |
| Server state | TanStack Query |
| Routing | One typed route adapter selected in Phase 0 |
| Tables | TanStack Table plus measured virtualization |
| Charts | Apache ECharts behind Blackbear chart components |
| Forms | Schema-driven validation aligned with API schemas |
| Styling | Semantic CSS variables and accessible headless primitives |
| Component development | Isolated stories/examples and visual regression checks |
| End-to-end testing | Real browser flows against seeded demo evidence |

Do not expose library-specific chart options throughout feature code. Blackbear
components such as `TimeSeries`, `WaitBreakdown`, `QueryTable`, and
`BlockingGraph` own formatting, accessibility, themes, and interaction behavior.
This makes a future chart-library change local rather than a product-wide rewrite.

## API Evolution

- Generate the TypeScript API client from CI-verified OpenAPI.
- Keep view models separate from raw transport responses.
- Version routes and provide capability discovery for older Nodes.
- Treat loading, partial data, reset statistics, disconnected Nodes, redaction,
  and missing database privileges as normal typed states.
- Use SSE for bounded live updates; do not create a second state protocol in the
  browser.
- Record representative API fixtures so UI work can continue without live Tier 1
  databases.

## Quality Gates

- No feature package bypasses the generated API client.
- No entitlement or ACL decision exists only in browser code.
- Primary workflows are usable by keyboard and expose accessible names.
- Large query tables remain responsive on the published reference dataset.
- Navigation preserves scope and time range unless the user resets them.
- Community and Enterprise compositions run the same core contract tests.
- UI screenshots and demo data contain no customer query text or credentials.
